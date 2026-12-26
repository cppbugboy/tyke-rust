//! 协议层对 [`tyke_common::FrameConsumer`] 的实现：分帧 → 分片重组 → 批量拆分 → 交付。
//!
//! 与 C++ `tyke/protocol/frame_consumer.cpp` 同构。传输层只负责搬运字节，本模块是
//! "字节 → 逻辑消息"的唯一实现点。
//!
//! 两条链路：
//!
//! - **服务端**：数据帧整条交付；分片帧进重组状态机；批量帧整帧交给派发器
//!   （由它按整帧判定队列上限，排空时再切分）。
//! - **客户端**：把逻辑消息追加进调用方的缓冲，由读循环决定何时回调。

use tyke_common::{
    ConsumeOutcome, FRAGMENT_CHUNK_SIZE, FrameConsumer, FrameState, MAX_FRAME_PAYLOAD_LEN,
    MAX_MESSAGE_LEN, MessageDispatch,
};

use crate::batch::parse_batch_payload;
use crate::error::ProtocolError;
use crate::fragment::{FragmentReassembler, build_fragment_payload};
use crate::frame::{
    FRAME_TYPE_BATCH, FRAME_TYPE_DATA, FRAME_TYPE_FRAGMENT, FrameOutcome, build_frame,
    extract_frame_at,
};

/// tyke 线格式的帧边界描述：`[4B total_len LE][1B frame_type][payload]`。
///
/// `total_len` = 帧类型(1) + 载荷长度，不含 4 字节长度字段本身。
#[derive(Clone, Copy, Debug, Default)]
pub struct TykeFrameCodec;

impl tyke_common::FrameCodec for TykeFrameCodec {
    fn prefix_size(&self) -> usize {
        4
    }

    fn peek_frame_len(&self, prefix: &[u8]) -> Option<u32> {
        if prefix.len() < 4 {
            return None;
        }
        let total_len = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]);
        if total_len == 0 || total_len as usize > MAX_FRAME_PAYLOAD_LEN + 1 {
            return None;
        }
        Some(total_len + 4)
    }

    fn max_frame_len(&self) -> u32 {
        (MAX_FRAME_PAYLOAD_LEN + 1 + 4) as u32
    }
}

/// 把一条逻辑消息编码成 0..N 个传输帧（超过 64 KiB 自动分片）。
///
/// 放在协议层而不是传输层：分片是**协议语义**（`total_size`/`offset` 的约定），
/// 传输层只该拿到"要写出去的字节"。
pub fn encode_frames(payload: &[u8]) -> Result<Vec<Vec<u8>>, ProtocolError> {
    if payload.len() > MAX_MESSAGE_LEN {
        return Err(ProtocolError::MessageTooLarge {
            len: payload.len(),
            max: MAX_MESSAGE_LEN,
        });
    }
    if payload.len() <= FRAGMENT_CHUNK_SIZE {
        return Ok(vec![build_frame(FRAME_TYPE_DATA, payload)?]);
    }
    let mut out = Vec::with_capacity(payload.len() / FRAGMENT_CHUNK_SIZE + 1);
    let total = payload.len() as u32;
    let mut offset = 0usize;
    while offset < payload.len() {
        let end = (offset + FRAGMENT_CHUNK_SIZE).min(payload.len());
        let chunk = &payload[offset..end];
        let frag = build_fragment_payload(total, offset as u32, chunk);
        out.push(build_frame(FRAME_TYPE_FRAGMENT, &frag)?);
        offset = end;
    }
    Ok(out)
}

/// 每连接的协议私有状态：只有分片重组。
struct ConnState {
    reassembler: FragmentReassembler,
}

impl FrameState for ConnState {
    fn reset(&mut self) {
        self.reassembler.reset();
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

/// 服务端帧消费者（多连接并发使用，状态按连接隔离）。
#[derive(Clone, Copy, Debug, Default)]
pub struct ServerFrameConsumer;

impl ServerFrameConsumer {
    pub fn new() -> Self {
        Self
    }
}

impl FrameConsumer for ServerFrameConsumer {
    fn new_connection(&self) -> Box<dyn FrameState> {
        Box::new(ConnState {
            reassembler: FragmentReassembler::new(),
        })
    }

    fn consume_server(
        &self,
        state: &mut dyn FrameState,
        raw: &mut Vec<u8>,
        dispatch: &mut dyn MessageDispatch,
    ) -> bool {
        let Some(conn) = state.as_any_mut().downcast_mut::<ConnState>() else {
            return false;
        };
        let mut cursor = 0usize;
        loop {
            match extract_frame_at(raw, &mut cursor) {
                FrameOutcome::Ok {
                    frame_type,
                    mut payload,
                    ..
                } => {
                    match frame_type {
                        FRAME_TYPE_DATA => {
                            if !dispatch.on_message(std::mem::take(&mut payload)) {
                                raw.drain(..cursor);
                                return false;
                            }
                        }
                        FRAME_TYPE_FRAGMENT => match conn.reassembler.append(&payload) {
                            Ok(true) => {
                                let whole = conn.reassembler.take_message();
                                if !dispatch.on_message(whole) {
                                    raw.drain(..cursor);
                                    return false;
                                }
                            }
                            Ok(false) => {}
                            Err(_) => {
                                raw.drain(..cursor);
                                return false;
                            }
                        },
                        FRAME_TYPE_BATCH => {
                            // 整帧交给派发器：队列上限只按整帧判定一次，
                            // 若在这里拆开逐条入队，超限时会送出半套批量消息。
                            if !dispatch.on_batch(std::mem::take(&mut payload)) {
                                raw.drain(..cursor);
                                return false;
                            }
                        }
                        _ => {
                            raw.drain(..cursor);
                            return false; // 未知帧类型 = 协议错误
                        }
                    }
                }
                FrameOutcome::Incomplete => break,
                FrameOutcome::Invalid { .. } => continue, // 已只丢 4 字节，继续重新同步
            }
        }
        if cursor > 0 {
            raw.drain(..cursor);
        }
        true
    }

    fn consume_client(
        &self,
        _state: &mut dyn FrameState,
        raw: &mut Vec<u8>,
        _out: &mut Vec<Vec<u8>>,
    ) -> ConsumeOutcome {
        raw.clear();
        ConsumeOutcome::failed("ServerFrameConsumer used on client side")
    }
}

/// 把协议层错误映射到跨语言内部错误分类（数值对齐 C++ `InternalErrorCode`）。
fn error_kind(err: &ProtocolError) -> tyke_common::TransportError {
    use tyke_common::TransportError as Code;
    match err {
        ProtocolError::VersionMismatch { .. } => Code::VersionMismatch,
        ProtocolError::MetadataEncodeFailed { .. } => Code::EncodeFailed,
        ProtocolError::MessageTooLarge { .. }
        | ProtocolError::FrameTooLarge { .. }
        | ProtocolError::MetadataTooLarge { .. }
        | ProtocolError::ContentTooLarge { .. }
        | ProtocolError::FragmentTotalTooLarge { .. } => Code::MessageTooLarge,
        _ => Code::ProtocolError,
    }
}

/// 客户端帧消费者。
#[derive(Clone, Copy, Debug, Default)]
pub struct ClientFrameConsumer;

impl ClientFrameConsumer {
    pub fn new() -> Self {
        Self
    }
}

impl FrameConsumer for ClientFrameConsumer {
    fn new_connection(&self) -> Box<dyn FrameState> {
        Box::new(ConnState {
            reassembler: FragmentReassembler::new(),
        })
    }

    fn consume_server(
        &self,
        _state: &mut dyn FrameState,
        raw: &mut Vec<u8>,
        _dispatch: &mut dyn MessageDispatch,
    ) -> bool {
        raw.clear();
        false
    }

    fn consume_client(
        &self,
        state: &mut dyn FrameState,
        raw: &mut Vec<u8>,
        out: &mut Vec<Vec<u8>>,
    ) -> ConsumeOutcome {
        let Some(conn) = state.as_any_mut().downcast_mut::<ConnState>() else {
            return ConsumeOutcome::failed("client frame consumer: unexpected state type");
        };
        let mut cursor = 0usize;
        let mut got = false;
        let mut error: Option<ProtocolError> = None;
        loop {
            match extract_frame_at(raw, &mut cursor) {
                FrameOutcome::Ok {
                    frame_type,
                    payload,
                    ..
                } => match frame_type {
                    FRAME_TYPE_DATA => {
                        out.push(payload);
                        got = true;
                    }
                    FRAME_TYPE_FRAGMENT => match conn.reassembler.append(&payload) {
                        Ok(true) => {
                            out.push(conn.reassembler.take_message());
                            got = true;
                        }
                        Ok(false) => {}
                        Err(e) => {
                            error = Some(e);
                            break;
                        }
                    },
                    FRAME_TYPE_BATCH => match parse_batch_payload(&payload) {
                        Ok(msgs) if !msgs.is_empty() => {
                            out.extend(msgs.into_iter().map(|m| m.to_vec()));
                            got = true;
                        }
                        Ok(_) => {}
                        Err(e) => {
                            error = Some(e);
                            break;
                        }
                    },
                    _ => {
                        error = Some(ProtocolError::BadFrameLength { total_len: 0 });
                        break;
                    }
                },
                FrameOutcome::Incomplete => break,
                FrameOutcome::Invalid { .. } => continue,
            }
        }
        if cursor > 0 {
            raw.drain(..cursor);
        }
        match error {
            Some(e) => {
                let kind = error_kind(&e);
                let mut outcome = ConsumeOutcome::failed_with(kind, e.to_string());
                outcome.got_message = got;
                outcome
            }
            None => ConsumeOutcome::ok(got),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::{FRAME_TYPE_BATCH, FRAME_TYPE_DATA, build_frame};
    use crate::{build_batch_payload, build_fragment_payload};
    use tyke_common::TransportError as Code;

    fn decode_all(frames: &[Vec<u8>]) -> (Vec<Vec<u8>>, ConsumeOutcome) {
        let consumer = ClientFrameConsumer::new();
        let mut state = consumer.new_connection();
        let mut raw: Vec<u8> = frames.iter().flatten().copied().collect();
        let mut out = Vec::new();
        let outcome = consumer.consume_client(&mut *state, &mut raw, &mut out);
        (out, outcome)
    }

    #[test]
    fn encode_frames_rejects_oversize_logical_message() {
        let err = encode_frames(&vec![0u8; MAX_MESSAGE_LEN + 1]).unwrap_err();
        assert_eq!(
            err,
            ProtocolError::MessageTooLarge {
                len: MAX_MESSAGE_LEN + 1,
                max: MAX_MESSAGE_LEN
            }
        );
        assert_eq!(
            encode_frames(&vec![0u8; MAX_MESSAGE_LEN]).unwrap().len(),
            16
        );
    }

    #[test]
    fn empty_data_frame_is_a_message() {
        let frame = build_frame(FRAME_TYPE_DATA, &[]).unwrap();
        let (out, outcome) = decode_all(&[frame]);
        assert_eq!(out, vec![Vec::<u8>::new()]);
        assert!(outcome.got_message);
        assert!(outcome.error.is_none());
    }

    #[test]
    fn batch_splits_into_sub_messages_in_order() {
        let payload = build_batch_payload(&[
            b"first".as_slice(),
            b"second".as_slice(),
            b"third".as_slice(),
        ])
        .unwrap();
        let frame = build_frame(FRAME_TYPE_BATCH, &payload).unwrap();
        let tail = build_frame(FRAME_TYPE_DATA, b"tail").unwrap();
        let (out, outcome) = decode_all(&[frame, tail]);
        assert_eq!(
            out,
            vec![
                b"first".to_vec(),
                b"second".to_vec(),
                b"third".to_vec(),
                b"tail".to_vec()
            ]
        );
        assert!(outcome.got_message);
        assert!(outcome.error.is_none());
    }

    #[test]
    fn half_frame_and_incomplete_fragment_are_not_messages() {
        let whole = build_frame(FRAME_TYPE_DATA, b"hello").unwrap();
        let half = whole[..whole.len() - 2].to_vec();
        let (out, outcome) = decode_all(&[half]);
        assert!(out.is_empty());
        assert!(!outcome.got_message);
        assert!(outcome.error.is_none());

        let total = 100u32;
        let frag = build_frame(
            FRAME_TYPE_FRAGMENT,
            &build_fragment_payload(total, 0, &[b'x'; 64]),
        )
        .unwrap();
        let (out, outcome) = decode_all(&[frag]);
        assert!(out.is_empty());
        assert!(!outcome.got_message);
        assert!(outcome.error.is_none());
    }

    #[test]
    fn valid_message_before_bad_frame_is_delivered_with_typed_error() {
        let good = build_frame(FRAME_TYPE_DATA, b"ok").unwrap();
        // 未知帧类型 0x7F：协议错误；之前的有效消息仍必须保留。
        let mut bad = build_frame(FRAME_TYPE_DATA, b"x").unwrap();
        bad[4] = 0x7F;
        let (out, outcome) = decode_all(&[good, bad]);
        assert_eq!(out, vec![b"ok".to_vec()]);
        assert!(outcome.got_message);
        assert!(outcome.is_failed());
        assert_eq!(outcome.error_kind, Some(Code::ProtocolError));
    }

    #[test]
    fn version_mismatch_and_oversize_map_to_specific_error_kinds() {
        // 版本 2 的头在 Message 层判定为 VersionMismatch（帧消费者只负责交付字节）。
        let message = crate::Message::new(tyke_common::MessageType::SyncRequest);
        let bytes = message.encode().unwrap();
        let mut wrong = bytes.clone();
        wrong[8..12].copy_from_slice(&2u32.to_le_bytes());
        match crate::Message::decode(&wrong) {
            crate::MessageOutcome::Invalid { discard, error } => {
                assert_eq!(discard as usize, wrong.len());
                assert!(matches!(error, ProtocolError::VersionMismatch { .. }));
            }
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
        let frame = build_frame(FRAME_TYPE_DATA, &wrong).unwrap();

        // 帧头声明 total_len 超过单帧上限：帧层 Invalid 丢弃 4 字节后继续，
        // 不产生消息也不误报成功。
        let mut bad_len = frame.clone();
        bad_len[0..4].copy_from_slice(&((MAX_FRAME_PAYLOAD_LEN + 2) as u32).to_le_bytes());
        let (out, outcome) = decode_all(&[bad_len]);
        assert!(out.is_empty());
        assert!(!outcome.got_message);
        assert!(outcome.error.is_none());

        // 分片 total_size 超限：映射到 MessageTooLarge。
        let frag = build_frame(
            FRAME_TYPE_FRAGMENT,
            &build_fragment_payload((MAX_MESSAGE_LEN + 1) as u32, 0, b"x"),
        )
        .unwrap();
        let (_out, outcome) = decode_all(&[frag]);
        assert_eq!(outcome.error_kind, Some(Code::MessageTooLarge));
    }
}
