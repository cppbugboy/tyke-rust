//! 传输层端到端上限与错误分类测试（Linux / Windows 共用，走公开 `os` 后端）。
//!
//! 覆盖 PROTOCOL.md §8 的四类上限在**真实 socket / 管道**上的表现：
//! - 逻辑消息最长允许值 1 MiB（= 16 个 64 KiB 分片帧）与 +1 拒绝；
//! - 64 KiB 分片转折点（65535 / 65536 单帧、65537 两帧、空 payload 单帧）；
//! - 批量帧合法边界（1 条、1024 条、整批量恰好 1 MiB）按子消息逐条交付，
//!   非法批量帧被丢弃而不影响后续消息；
//! - 半包跨读超时续读（请求路径 + 分片响应路径）；
//! - SDK/传输入口的机器可读错误分类（NotFound / MessageTooLarge / AlreadyStopped /
//!   PeerClosed / InvalidInput）。

#![cfg(any(target_os = "linux", target_os = "windows"))]

use std::io::Write;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tyke_common::{ClientId, MAX_FRAME_PAYLOAD_LEN, MAX_MESSAGE_LEN, TransportError as Code};
use tyke_protocol::{
    ClientFrameConsumer, FRAME_TYPE_BATCH, FRAME_TYPE_DATA, ProtocolError, ServerFrameConsumer,
    build_batch_payload, build_frame, encode_frames,
};
use tyke_transport::MessageStream;
use tyke_transport::os::{ClientStream, ServerHandle, ServerOptions, start};

static CASE: AtomicU32 = AtomicU32::new(0);

fn unique_name(tag: &str) -> String {
    let n = CASE.fetch_add(1, Ordering::Relaxed);
    format!("rslim_{tag}_{}_{}", std::process::id(), n)
}

fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    false
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

/// 服务端：记录每条逻辑消息（批量帧已由派发层拆成逐条），并记录首个连接的 ClientId。
struct Recorder {
    handle: Arc<ServerHandle>,
    messages: Arc<Mutex<Vec<Vec<u8>>>>,
    last_id: Arc<Mutex<Option<ClientId>>>,
}

fn start_recording(name: &str, options: ServerOptions) -> Recorder {
    let messages: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let messages_in_handler = messages.clone();
    let last_id: Arc<Mutex<Option<ClientId>>> = Arc::new(Mutex::new(None));
    let last_id_in_handler = last_id.clone();
    let handle = Arc::new(
        start(
            name,
            ServerFrameConsumer::new(),
            options,
            Box::new(move |id: ClientId, msg: &[u8]| {
                *last_id_in_handler.lock().unwrap() = Some(id);
                messages_in_handler.lock().unwrap().push(msg.to_vec());
            }),
            None,
        )
        .unwrap_or_else(|e| panic!("start('{name}') failed: {e}")),
    );
    Recorder {
        handle,
        messages,
        last_id,
    }
}

fn connect_raw(name: &str) -> ClientStream {
    let stream = ClientStream::connect(name).unwrap_or_else(|e| panic!("connect('{name}'): {e}"));
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    stream
}

fn is_timeout(err: &tyke_transport::TransportError) -> bool {
    matches!(err, tyke_transport::TransportError::Io(e)
        if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut)
}

#[test]
fn max_allowed_logical_message_roundtrips_and_plus_one_rejected() {
    let name = unique_name("max");
    let rec = start_recording(&name, ServerOptions::default());
    let raw = connect_raw(&name);
    let mut client = MessageStream::with_consumer(raw, ClientFrameConsumer::new());
    // 先发一条握手消息，保证服务端已处理连接。
    client.write_message(b"hi").expect("handshake");
    assert!(wait_until(
        || rec.messages.lock().unwrap().len() == 1,
        Duration::from_secs(5)
    ));

    // 最长允许的逻辑消息：1 MiB = 16 个 64 KiB 分片帧。
    let payload = pattern(MAX_MESSAGE_LEN, 7);
    let frames = client.write_message(&payload).expect("write max message");
    assert_eq!(frames, 16, "1 MiB 应按 64 KiB 切成 16 个分片帧");
    assert!(
        wait_until(
            || rec.messages.lock().unwrap().len() == 2,
            Duration::from_secs(10)
        ),
        "服务端没有收到 1 MiB 逻辑消息"
    );
    let got = rec.messages.lock().unwrap()[1].clone();
    assert_eq!(got.len(), MAX_MESSAGE_LEN);
    assert_eq!(got, payload, "1 MiB 逻辑消息经分片重组必须逐字节一致");

    // +1 字节在编码阶段就被拒绝，分类是 MessageTooLarge，不得写上线。
    let err = client
        .write_message(&vec![0u8; MAX_MESSAGE_LEN + 1])
        .unwrap_err();
    assert_eq!(err.code(), Code::MessageTooLarge);
    assert!(matches!(
        err,
        tyke_transport::TransportError::Protocol(ProtocolError::MessageTooLarge { .. })
    ));
    // 连接仍可继续使用，且服务端没有多收消息。
    client
        .write_message(b"still-alive")
        .expect("write after reject");
    assert!(wait_until(
        || rec.messages.lock().unwrap().len() == 3,
        Duration::from_secs(5)
    ));
    assert_eq!(rec.messages.lock().unwrap()[2], b"still-alive".to_vec());
    rec.handle.stop();
}

#[test]
fn fragment_turning_point_is_exact() {
    let name = unique_name("turn");
    let rec = start_recording(&name, ServerOptions::default());
    let raw = connect_raw(&name);
    let mut client = MessageStream::with_consumer(raw, ClientFrameConsumer::new());

    // 空 payload：单条 DATA 帧（载荷长度为 0 不是错误）。
    assert_eq!(client.write_message(&[]).expect("empty"), 1);
    // 恰好 64 KiB：不分片。
    assert_eq!(client.write_message(&pattern(65_536, 1)).expect("64k"), 1);
    // 64 KiB - 1：不分片。
    assert_eq!(client.write_message(&pattern(65_535, 2)).expect("64k-1"), 1);
    // 64 KiB + 1：第一帧 64 KiB，第二帧 1 字节。
    let frames = encode_frames(&pattern(65_537, 3)).expect("encode");
    assert_eq!(frames.len(), 2);
    assert_eq!(client.write_message(&pattern(65_537, 3)).expect("64k+1"), 2);

    assert!(
        wait_until(
            || rec.messages.lock().unwrap().len() == 4,
            Duration::from_secs(10)
        ),
        "服务端应收到 4 条消息"
    );
    let msgs = rec.messages.lock().unwrap().clone();
    assert!(msgs[0].is_empty());
    assert_eq!(msgs[1], pattern(65_536, 1));
    assert_eq!(msgs[2], pattern(65_535, 2));
    assert_eq!(msgs[3], pattern(65_537, 3));
    rec.handle.stop();
}

#[test]
fn batch_legal_boundaries_delivered_per_sub_message() {
    let name = unique_name("batch");
    let rec = start_recording(&name, ServerOptions::default());

    // 构造层：非法批量必须在编码前被拒绝，且错误分类可观测。
    assert!(matches!(
        build_batch_payload(&[]),
        Err(ProtocolError::BatchCountOutOfRange { .. })
    ));
    let subs_1025: Vec<Vec<u8>> = (0..1025).map(|i| vec![i as u8]).collect();
    let refs_1025: Vec<&[u8]> = subs_1025.iter().map(|v| v.as_slice()).collect();
    assert!(matches!(
        build_batch_payload(&refs_1025),
        Err(ProtocolError::BatchCountOutOfRange { .. })
    ));
    assert!(matches!(
        build_batch_payload(&[b"ok".as_slice(), b""]),
        Err(ProtocolError::BatchMalformed { .. })
    ));
    let big = vec![0u8; 600 * 1024];
    assert!(matches!(
        build_batch_payload(&[big.as_slice(), big.as_slice()]),
        Err(ProtocolError::FrameTooLarge { .. })
    ));
    // 单条子消息恰好 1 MiB 本身合法，但放进批量帧后超过单帧上限被拒绝。
    let one_mib = vec![0u8; MAX_MESSAGE_LEN];
    assert!(matches!(
        build_batch_payload(&[b"x".as_slice(), one_mib.as_slice()]),
        Err(ProtocolError::FrameTooLarge { .. })
    ));
    assert!(matches!(
        build_frame(FRAME_TYPE_DATA, &vec![0u8; MAX_FRAME_PAYLOAD_LEN + 1]),
        Err(ProtocolError::FrameTooLarge { .. })
    ));
    assert!(build_frame(FRAME_TYPE_DATA, &vec![0u8; MAX_FRAME_PAYLOAD_LEN]).is_ok());

    // 1 条子消息的批量帧：合法下界。
    let payload1 = build_batch_payload(&[b"only".as_slice()]).expect("1 sub");
    let frame1 = build_frame(FRAME_TYPE_BATCH, &payload1).expect("frame1");

    // 1024 条子消息，每条 (1 MiB / 1024 - 4) = 1020 字节：整条批量载荷恰好 1 MiB。
    let sub_len = MAX_FRAME_PAYLOAD_LEN / 1024 - 4;
    let subs: Vec<Vec<u8>> = (0..1024).map(|i| vec![(i % 251) as u8; sub_len]).collect();
    let refs: Vec<&[u8]> = subs.iter().map(|v| v.as_slice()).collect();
    let payload_max = build_batch_payload(&refs).expect("1024 subs");
    assert_eq!(payload_max.len(), MAX_FRAME_PAYLOAD_LEN);
    let frame_max = build_frame(FRAME_TYPE_BATCH, &payload_max).expect("max frame");

    let mut raw = connect_raw(&name);
    raw.write_all(&frame1).expect("write batch 1");
    raw.write_all(&frame_max).expect("write batch 1024");
    // 非法批量帧（sub_len = 0）被静默丢弃，不影响后续消息。
    let bad_frame = build_frame(FRAME_TYPE_BATCH, &[0u8; 4]).expect("bad frame");
    raw.write_all(&bad_frame).expect("write bad batch");
    let after = build_frame(FRAME_TYPE_DATA, b"after-bad-batch").expect("after");
    raw.write_all(&after).expect("write after");
    raw.flush().ok();

    assert!(
        wait_until(
            || rec.messages.lock().unwrap().len() == 1026,
            Duration::from_secs(15)
        ),
        "应逐条交付 1 + 1024 条子消息加 1 条尾消息，实际 {}",
        rec.messages.lock().unwrap().len()
    );
    // 等一小会儿确认非法批量没有额外交付。
    std::thread::sleep(Duration::from_millis(150));
    let msgs = rec.messages.lock().unwrap().clone();
    assert_eq!(msgs.len(), 1026);
    assert_eq!(msgs[0], b"only".to_vec());
    for (i, m) in msgs[1..1025].iter().enumerate() {
        assert_eq!(m.len(), sub_len);
        assert_eq!(*m, subs[i], "第 {i} 条子消息必须按顺序逐条交付");
    }
    assert_eq!(msgs[1025], b"after-bad-batch".to_vec());
    rec.handle.stop();
}

#[test]
fn half_request_across_timeout_and_fragmented_response() {
    let name = unique_name("half");
    let slot: Arc<Mutex<Option<Arc<ServerHandle>>>> = Arc::new(Mutex::new(None));
    let slot_in_handler = slot.clone();
    let messages: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let messages_in_handler = messages.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            ServerOptions::default(),
            Box::new(move |id: ClientId, msg: &[u8]| {
                messages_in_handler.lock().unwrap().push(msg.to_vec());
                if let Ok(guard) = slot_in_handler.lock() {
                    if let Some(h) = guard.as_ref() {
                        let _ = h.send_to_client(id, pattern(70_000, 9));
                    }
                }
            }),
            None,
        )
        .expect("start"),
    );
    *slot.lock().unwrap() = Some(handle.clone());

    let mut raw = connect_raw(&name);
    // 请求：20000 字节单帧，先写一半。
    let request = pattern(20_000, 3);
    let frame = encode_frames(&request).expect("encode request").remove(0);
    let half = frame.len() / 2;
    raw.write_all(&frame[..half]).expect("write first half");
    raw.flush().ok();
    // 读超时：服务端还没收到完整消息，客户端必须拿到超时分类且不丢缓冲状态。
    let mut stream = MessageStream::with_consumer(raw, ClientFrameConsumer::new());
    let err = stream.read_and_collect().unwrap_err();
    assert!(is_timeout(&err), "期望读超时，实际 {err:?}");
    assert_eq!(err.code(), Code::ReadTimeout);
    assert_eq!(stream.pending_bytes(), 0);
    assert!(messages.lock().unwrap().is_empty(), "半包不得被交付为消息");

    // 补齐后半帧（取回底层流继续写），服务端必须收到完整请求。
    let mut raw = stream.into_inner();
    raw.write_all(&frame[half..]).expect("write second half");
    raw.flush().ok();
    assert!(
        wait_until(
            || messages.lock().unwrap().len() == 1,
            Duration::from_secs(5)
        ),
        "半包补齐后服务端没有收到完整请求"
    );
    assert_eq!(messages.lock().unwrap()[0], request);

    // 响应：服务端回 70000 字节（> 64 KiB，分片成 2 帧），期间经历若干次读超时。
    let mut stream = MessageStream::with_consumer(raw, ClientFrameConsumer::new());
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut got: Vec<Vec<u8>> = Vec::new();
    while Instant::now() < deadline && got.is_empty() {
        match stream.read_and_collect() {
            Ok(msgs) => got.extend(msgs),
            Err(e) if is_timeout(&e) => {}
            Err(e) => panic!("读响应失败：{e}"),
        }
    }
    assert_eq!(got.len(), 1, "分片响应应重组为一条消息");
    assert_eq!(got[0], pattern(70_000, 9));
    handle.stop();
}

#[test]
fn error_codes_are_preserved_at_transport_entry() {
    // 非法服务名：传输入口返回 InvalidInput；经 core 映射后是 InvalidArgument。
    let bad = start(
        "bad name",
        ServerFrameConsumer::new(),
        ServerOptions::default(),
        Box::new(|_id: ClientId, _msg: &[u8]| {}),
        None,
    );
    let err = bad.expect_err("bad name must be rejected");
    assert!(matches!(
        err,
        tyke_transport::TransportError::Io(ref e) if e.kind() == std::io::ErrorKind::InvalidInput
    ));
    // 客户端侧非法服务名同样拒绝。
    let err = ClientStream::connect("bad/name").expect_err("reject");
    assert!(matches!(
        err,
        tyke_transport::TransportError::Io(ref e) if e.kind() == std::io::ErrorKind::InvalidInput
    ));

    let name = unique_name("codes");
    let rec = start_recording(&name, ServerOptions::default());
    let raw = connect_raw(&name);
    let mut client = MessageStream::with_consumer(raw, ClientFrameConsumer::new());
    client.write_message(b"hello").expect("hello");
    assert!(wait_until(
        || rec.last_id.lock().unwrap().is_some(),
        Duration::from_secs(5)
    ));
    let id = rec.last_id.lock().unwrap().unwrap();

    // 未知连接号 → NotFound。
    let err = rec
        .handle
        .send_to_client_checked(ClientId(9_999_999), b"x".to_vec())
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // 超长逻辑消息 → MessageTooLarge（在入队前拒绝）。
    let err = rec
        .handle
        .send_to_client_checked(id, vec![0u8; MAX_MESSAGE_LEN + 1])
        .unwrap_err();
    assert_eq!(err.code(), Code::MessageTooLarge);

    // 合法消息可送达。
    rec.handle
        .send_to_client_checked(id, b"ok".to_vec())
        .expect("send ok");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut got = Vec::new();
    while got.is_empty() && Instant::now() < deadline {
        match client.read_and_collect() {
            Ok(msgs) => got.extend(msgs),
            Err(e) if is_timeout(&e) => {}
            Err(e) => panic!("read: {e}"),
        }
    }
    assert_eq!(got, vec![b"ok".to_vec()]);

    // 对端关闭后调用 send_to_client_checked：NotFound（连接表已移除）、PeerClosed
    // （仍在表内但已关闭）或 WriteFailed（关闭事件尚未被服务端收割、内联 send 已
    // 先收到 EPIPE/ECONNRESET；随后的 close_conn 会移除该连接）都可接受，保证
    // 机器可读分类不退化成通用失败。WriteFailed 与本用例覆盖的 C++ 发送路径
    // （SendToClient: StartWrite failed）一致。
    drop(client);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut closed_code = None;
    while Instant::now() < deadline {
        if let Err(e) = rec.handle.send_to_client_checked(id, b"late".to_vec()) {
            let code = e.code();
            if code == Code::NotFound || code == Code::PeerClosed || code == Code::WriteFailed {
                closed_code = Some(code);
                break;
            }
            panic!("关闭后的错误分类异常：{code:?} ({e})");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        closed_code.is_some() || !rec.handle.send_to_client(id, b"late".to_vec()),
        "对端关闭后必须拒绝发送"
    );

    // 停止后 → AlreadyStopped。
    rec.handle.stop();
    let err = rec
        .handle
        .send_to_client_checked(id, b"x".to_vec())
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyStopped);
}
