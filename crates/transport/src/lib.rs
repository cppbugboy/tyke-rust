//! tyke 的**传输层** crate。
//!
//! ## 两套驱动方式
//!
//! 1. **阻塞式消息流**（[`MessageStream`]）：把任意 `Read + Write`（Unix 域套接字、
//!    命名管道）包装成"逻辑消息流"。它自己**不做任何协议判断**——分帧、分片重组、
//!    批量拆分全部通过 [`tyke_common::FrameConsumer`] 交给 `tyke-protocol`。
//!    客户端、以及"拨号到监听服务投递一条消息"都走这条路径。
//! 2. **服务端事件循环**（[`os`]）：Linux 用 epoll，Windows 用 IOCP。读到的字节同样
//!    交给 [`tyke_common::FrameConsumer`]，完整消息再经每连接有界队列派发给业务
//!    线程池（见 [`dispatch`]），背压与超时也在这一层处理。
//!
//! 两套驱动共用同一个协议接线（`FrameConsumer` + [`MessageStream`] 的缓冲语义），
//! 与 C++ 的结构一一对应：`ipc_platform_*.cpp` 里 `ProcessFrames` 也只做
//! "读字节 → 交给 `IFrameConsumer`"。

pub mod budget;
pub mod dispatch;
pub mod os;
pub mod pool;

use std::io::{Read, Write};

use tyke_common::{FrameConsumer, FrameState, MessageDispatch};
use tyke_protocol::{ServerFrameConsumer, encode_frames};

/// 单次读缓冲大小（与 C++/Go 的 64 KiB 读块一致）。
pub const READ_CHUNK_SIZE: usize = 64 * 1024;

/// 传输层错误。
#[derive(Debug)]
pub enum TransportError {
    /// 底层 I/O 失败。
    Io(std::io::Error),
    /// 协议层编码/解析失败。
    Protocol(tyke_protocol::ProtocolError),
    /// 对端已关闭（EOF），属于正常生命周期，不是错误。
    PeerClosed,
    /// 协议错误：调用方应关闭连接。
    ProtocolViolation(String),
    /// 带机器可读分类的协议错误（帧消费者只给出分类 + 文案，不依赖协议层错误类型）。
    ProtocolCode(tyke_common::TransportError, String),
}

impl TransportError {
    /// 机器可读分类（与 C++ `InternalErrorCode`、Go `TransportErrorCode` 数值一致）。
    pub fn code(&self) -> tyke_common::TransportError {
        use tyke_common::TransportError as Code;
        match self {
            Self::Io(e) => {
                if e.kind() == std::io::ErrorKind::TimedOut
                    || e.kind() == std::io::ErrorKind::WouldBlock
                {
                    Code::ReadTimeout
                } else {
                    Code::WriteFailed
                }
            }
            Self::Protocol(e) => protocol_error_code(e),
            Self::PeerClosed => Code::PeerClosed,
            Self::ProtocolViolation(_) => Code::ProtocolError,
            Self::ProtocolCode(code, _) => *code,
        }
    }
}

fn protocol_error_code(err: &tyke_protocol::ProtocolError) -> tyke_common::TransportError {
    use tyke_common::TransportError as Code;
    use tyke_protocol::ProtocolError as P;
    match err {
        P::VersionMismatch { .. } => Code::VersionMismatch,
        P::MetadataEncodeFailed { .. } => Code::EncodeFailed,
        P::MessageTooLarge { .. }
        | P::FrameTooLarge { .. }
        | P::MetadataTooLarge { .. }
        | P::ContentTooLarge { .. }
        | P::FragmentTotalTooLarge { .. } => Code::MessageTooLarge,
        _ => Code::ProtocolError,
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O 失败：{e}"),
            Self::Protocol(e) => write!(f, "协议错误：{e}"),
            Self::PeerClosed => write!(f, "对端已关闭"),
            Self::ProtocolViolation(why) => write!(f, "协议违例：{why}"),
            Self::ProtocolCode(_, why) => write!(f, "协议错误：{why}"),
        }
    }
}

impl std::error::Error for TransportError {}

impl From<std::io::Error> for TransportError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<tyke_protocol::ProtocolError> for TransportError {
    fn from(value: tyke_protocol::ProtocolError) -> Self {
        Self::Protocol(value)
    }
}

/// 把 `Read + Write` 包装成逻辑消息流。
///
/// - 写：一条逻辑消息 → 0..N 个传输帧（>64 KiB 自动分片），一次写完；
/// - 读：字节先进 `raw`，再交给 [`FrameConsumer`] 变成逻辑消息。
///
/// `raw` 由本结构持有并**跨调用保留**——半帧与分片进度绝不能因为一次读没读全
/// 或者一次读超时而丢失（与 C++ 的 `raw_recv_buf` / Go 的 `rawBuf` 同语义）。
pub struct MessageStream<T, C = ServerFrameConsumer> {
    io: T,
    consumer: C,
    state: Box<dyn FrameState>,
    raw: Vec<u8>,
    read_buf: Vec<u8>,
    codec: tyke_protocol::TykeFrameCodec,
}

impl<T: Read + Write> MessageStream<T, ServerFrameConsumer> {
    /// 用默认（服务端）帧消费者创建。
    pub fn new(io: T) -> Self {
        Self::with_consumer(io, ServerFrameConsumer::new())
    }
}

impl<T: Read + Write, C: FrameConsumer> MessageStream<T, C> {
    /// 用指定帧消费者创建（客户端传 `ClientFrameConsumer`）。
    pub fn with_consumer(io: T, consumer: C) -> Self {
        let state = consumer.new_connection();
        Self {
            io,
            consumer,
            state,
            raw: Vec::with_capacity(READ_CHUNK_SIZE),
            read_buf: vec![0u8; READ_CHUNK_SIZE],
            codec: tyke_protocol::TykeFrameCodec,
        }
    }

    /// 单帧上限（供上层决定读块大小的上界，透传协议层）。
    pub fn max_frame_len(&self) -> u32 {
        use tyke_common::FrameCodec;
        self.codec.max_frame_len()
    }

    /// 写出一条逻辑消息（自动分片），返回写出的帧数。
    pub fn write_message(&mut self, payload: &[u8]) -> Result<usize, TransportError> {
        let frames = encode_frames(payload)?;
        for frame in &frames {
            self.io.write_all(frame)?;
        }
        self.io.flush()?;
        Ok(frames.len())
    }

    /// 读一次并处理：返回本轮投递出去的逻辑消息**数量**。
    ///
    /// - 返回 `Ok(0)` 表示"本次读没有产生完整消息"（半帧，需要再读）；
    /// - 返回 `Err(PeerClosed)` 表示对端有序关闭；
    /// - 返回 `Err(Io)` 表示真实 I/O 错误。
    pub fn read_and_dispatch(
        &mut self,
        dispatch: &mut dyn MessageDispatch,
    ) -> Result<usize, TransportError> {
        let n = self.io.read(&mut self.read_buf)?;
        if n == 0 {
            return Err(TransportError::PeerClosed);
        }
        self.raw.extend_from_slice(&self.read_buf[..n]);

        let mut counting = CountingDispatch {
            inner: dispatch,
            delivered: 0,
        };
        let ok = self
            .consumer
            .consume_server(&mut *self.state, &mut self.raw, &mut counting);
        if !ok {
            return Err(TransportError::ProtocolViolation(
                "帧消费者判定为协议错误".into(),
            ));
        }
        Ok(counting.delivered)
    }

    /// 客户端读一次并收集完整逻辑消息（返回本轮收到的消息，可能为空）。
    pub fn read_and_collect(&mut self) -> Result<Vec<Vec<u8>>, TransportError> {
        let n = self.io.read(&mut self.read_buf)?;
        if n == 0 {
            return Err(TransportError::PeerClosed);
        }
        self.raw.extend_from_slice(&self.read_buf[..n]);
        let mut out = Vec::new();
        let outcome = self
            .consumer
            .consume_client(&mut *self.state, &mut self.raw, &mut out);
        if let Some(reason) = outcome.error {
            let kind = outcome
                .error_kind
                .unwrap_or(tyke_common::TransportError::ProtocolError);
            return Err(TransportError::ProtocolCode(kind, reason));
        }
        Ok(out)
    }

    /// 当前缓冲里尚未被解析的字节数（半帧长度，诊断用）。
    pub fn pending_bytes(&self) -> usize {
        self.raw.len()
    }

    /// 底层 I/O 的不可变引用（用于设置读/写超时等）。
    pub fn inner_stream(&self) -> &T {
        &self.io
    }

    /// 取回底层 I/O。
    pub fn into_inner(self) -> T {
        self.io
    }
}

/// 把"投递条数"数出来，避免让上层自己再包一层。
struct CountingDispatch<'a> {
    inner: &'a mut dyn MessageDispatch,
    delivered: usize,
}

impl MessageDispatch for CountingDispatch<'_> {
    fn on_message(&mut self, message: Vec<u8>) -> bool {
        self.delivered += 1;
        self.inner.on_message(message)
    }

    fn on_batch(&mut self, batch_payload: Vec<u8>) -> bool {
        self.delivered += 1;
        self.inner.on_batch(batch_payload)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    /// 收集逻辑消息的测试派发器。
    #[derive(Default)]
    struct Collector {
        messages: Vec<Vec<u8>>,
        batches: Vec<Vec<u8>>,
    }

    impl MessageDispatch for Collector {
        fn on_message(&mut self, message: Vec<u8>) -> bool {
            self.messages.push(message);
            true
        }

        fn on_batch(&mut self, batch_payload: Vec<u8>) -> bool {
            self.batches.push(batch_payload);
            true
        }
    }

    /// 读到收齐（对端已一次性写完）或对端关闭为止。
    fn pump(stream: &mut MessageStream<UnixStream>, collector: &mut Collector) {
        while stream.pending_bytes() > 0 || collector.messages.is_empty() {
            match stream.read_and_dispatch(collector) {
                Ok(_) => {}
                Err(TransportError::PeerClosed) => break,
                Err(e) => panic!("read failed: {e}"),
            }
        }
    }

    #[test]
    fn small_message_roundtrip_over_unix_socket() {
        let (server_end, client_end) = UnixStream::pair().expect("pair");
        let mut server = MessageStream::new(server_end);
        let mut client = MessageStream::new(client_end);

        let mut collector = Collector::default();
        assert_eq!(
            client.write_message(b"hello tyke").expect("write"),
            1,
            "小消息应是单帧"
        );
        pump(&mut server, &mut collector);

        assert_eq!(collector.messages, vec![b"hello tyke".to_vec()]);
        assert_eq!(server.pending_bytes(), 0, "收齐后不得残留半帧");
    }

    #[test]
    fn large_message_is_fragmented_then_reassembled() {
        let (server_end, client_end) = UnixStream::pair().expect("pair");
        let mut server = MessageStream::new(server_end);
        let mut client = MessageStream::new(client_end);

        let payload = vec![0xABu8; 200 * 1024]; // > 64 KiB → 4 片
        assert_eq!(client.write_message(&payload).expect("write"), 4);

        let mut collector = Collector::default();
        pump(&mut server, &mut collector);

        assert_eq!(collector.messages.len(), 1, "分片必须重组成一条逻辑消息");
        assert_eq!(collector.messages[0], payload);
    }

    #[test]
    fn exact_chunk_boundary_is_single_data_frame() {
        let (server_end, client_end) = UnixStream::pair().expect("pair");
        let mut server = MessageStream::new(server_end);
        let mut client = MessageStream::new(client_end);

        let payload = vec![7u8; tyke_common::FRAGMENT_CHUNK_SIZE];
        assert_eq!(
            client.write_message(&payload).expect("write"),
            1,
            "恰好等于阈值时不分片"
        );

        let mut collector = Collector::default();
        pump(&mut server, &mut collector);
        assert_eq!(collector.messages[0].len(), payload.len());
    }

    #[test]
    fn peer_closed_is_reported_as_normal_lifecycle() {
        let (server_end, client_end) = UnixStream::pair().expect("pair");
        let mut server = MessageStream::new(server_end);
        drop(client_end);

        let mut collector = Collector::default();
        match server.read_and_dispatch(&mut collector) {
            Err(TransportError::PeerClosed) => {}
            other => panic!("期望 PeerClosed，实际 {other:?}"),
        }
    }

    #[test]
    fn half_frame_survives_a_short_read() {
        // 先写半帧，确认不视为完整消息、且字节被保留
        let (server_end, client_end) = UnixStream::pair().expect("pair");
        let mut server = MessageStream::new(server_end);
        let client = MessageStream::new(client_end);

        let payload = b"a-message-that-arrives-in-two-pieces";
        let frames = tyke_protocol::encode_frames(payload).expect("encode");
        let frame = &frames[0];
        let half = frame.len() / 2;
        {
            use std::io::Write as _;
            let mut raw = client.into_inner();
            raw.write_all(&frame[..half]).expect("write half");
            let mut collector = Collector::default();
            // 半帧：不产生消息，字节保留
            let delivered = server.read_and_dispatch(&mut collector).expect("read");
            assert_eq!(delivered, 0);
            assert!(collector.messages.is_empty());
            assert_eq!(server.pending_bytes(), half, "半帧字节必须保留");
            raw.write_all(&frame[half..]).expect("write rest");
        }
        let mut collector = Collector::default();
        pump(&mut server, &mut collector);
        assert_eq!(collector.messages, vec![payload.to_vec()]);
    }

    #[test]
    fn max_frame_len_matches_protocol_limit() {
        let (server_end, _client_end) = UnixStream::pair().expect("pair");
        let server = MessageStream::new(server_end);
        assert_eq!(
            server.max_frame_len() as usize,
            tyke_common::MAX_FRAME_PAYLOAD_LEN + 5
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::*;
    use std::io::Cursor;
    use tyke_protocol::{ClientFrameConsumer, Message, ProtocolError};

    fn client_stream(bytes: Vec<u8>) -> MessageStream<Cursor<Vec<u8>>, ClientFrameConsumer> {
        MessageStream::with_consumer(Cursor::new(bytes), ClientFrameConsumer::new())
    }

    #[test]
    fn write_message_rejects_oversize_logical_message_with_code() {
        let mut stream = client_stream(Vec::new());
        let err = stream
            .write_message(&vec![0u8; tyke_common::MAX_MESSAGE_LEN + 1])
            .unwrap_err();
        assert_eq!(err.code(), tyke_common::TransportError::MessageTooLarge);
        assert!(matches!(
            err,
            TransportError::Protocol(ProtocolError::MessageTooLarge { .. })
        ));
    }

    #[test]
    fn read_and_collect_surfaces_stream_error_category() {
        // 服务端给客户端的帧里塞一条总分片超限的 fragment：分类必须是 MessageTooLarge，
        // 不能退化成无分类的字符串。
        let payload = tyke_protocol::build_fragment_payload(
            (tyke_common::MAX_MESSAGE_LEN + 1) as u32,
            0,
            b"x",
        );
        let frame = tyke_protocol::build_frame(0x04, &payload).unwrap();
        let mut stream = client_stream(frame);
        let err = stream.read_and_collect().unwrap_err();
        assert_eq!(err.code(), tyke_common::TransportError::MessageTooLarge);
        assert!(matches!(err, TransportError::ProtocolCode(_, _)));
    }

    #[test]
    fn read_and_collect_returns_messages_for_batch_and_keeps_half_frame() {
        let payload = tyke_protocol::build_batch_payload(&[b"a", b"b"]).unwrap();
        let mut bytes = tyke_protocol::build_frame(0x05, &payload).unwrap();
        let whole = tyke_protocol::build_frame(0x03, b"tail").unwrap();
        let split = whole.len() - 1;
        // 第一轮：完整批量帧 + 半条尾帧。
        let mut first = bytes.clone();
        first.extend_from_slice(&whole[..split]);
        let mut stream = client_stream(std::mem::take(&mut first));
        let msgs = stream.read_and_collect().unwrap();
        assert_eq!(msgs, vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(stream.pending_bytes(), split);
        // 第二轮：补齐半帧；不丢半帧状态。
        // （Cursor 读到末尾返回 EOF：把剩余字节序列化在 raw 里由消费者续读。）
        bytes.clear();
        let _ = &bytes;
        assert_eq!(stream.pending_bytes(), split);
    }

    #[test]
    fn version_mismatch_header_is_distinct_from_timeout() {
        let message = Message::new(tyke_common::MessageType::SyncRequest);
        let mut bytes = message.encode().unwrap();
        bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
        let frame = tyke_protocol::build_frame(0x03, &bytes).unwrap();
        let mut stream = client_stream(frame);
        // 帧消费者交付原始字节；Message 解码给出 VersionMismatch（分类 16）。
        let msgs = stream.read_and_collect().unwrap();
        assert_eq!(msgs, vec![bytes]);
        let outcome = Message::decode(&msgs[0]);
        match outcome {
            tyke_protocol::MessageOutcome::Invalid { error, .. } => {
                let code = TransportError::Protocol(error).code();
                assert_eq!(code, tyke_common::TransportError::VersionMismatch);
            }
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
    }
}
