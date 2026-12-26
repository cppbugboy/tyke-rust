//! core 层的集成测试：Rust 客户端 ↔ Rust 服务端，走**真实**抽象命名空间 socket。
//!
//! 这层验证业务语义，且按 listener 模型组织：异步响应（6/7/8）都
//! 投递到**调用方自己的监听服务**（请求元数据里的 `async_uuid`，即
//! `@tyke_<async_uuid>`），所以收异步结果的测试必须在本进程另起一个 `Server`。
//!
//! 需要直接观察线上字节（回包类型、版本不兼容、过载回包）的用例用裸
//! `UnixStream` + `MessageStream`，不经过 core 客户端。

#![cfg(target_os = "linux")]

use std::io::Write;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixListener, UnixStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tyke_common::{MessageType, StatusCode};
use tyke_core::{
    Client, Filters, Request, RequestFilter, Response, ResponseFilter, Router, Server, Verdict,
};
use tyke_protocol::{
    ClientFrameConsumer, FRAME_TYPE_BATCH, Message, MessageOutcome, build_batch_payload,
    build_frame,
};
use tyke_transport::os::linux::ServerOptions;
use tyke_transport::{MessageStream, TransportError};

type RawStream = MessageStream<UnixStream, ClientFrameConsumer>;

fn unique_name(tag: &str) -> String {
    format!("rscore{tag}_{}", std::process::id())
}

fn start_server(name: &str) -> Server {
    let mut router = Router::new();
    router.add("/api/demo/echo", |req| {
        Response::ok(&req.meta.msg_uuid, req.content.clone())
    });
    router.add_grouped("/api/demo", "/upper", |req| {
        let upper: Vec<u8> = req.content.iter().map(|b| b.to_ascii_uppercase()).collect();
        Response::ok(&req.meta.msg_uuid, upper)
    });
    Server::start(name, router, ServerOptions::default()).expect("start core server")
}

/// 调用方自己的监听器：只有（可能为空的）路由，没有 filter 表。
fn start_listener(name: &str) -> Server {
    Server::start(name, Router::new(), ServerOptions::default()).expect("start listener")
}

fn connect(name: &str) -> Client {
    for _ in 0..200 {
        if let Ok(client) = Client::connect(name) {
            return client;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("连不上 {name}");
}

fn raw_connect(name: &str) -> RawStream {
    let addr = SocketAddr::from_abstract_name(format!("tyke_{name}").as_bytes()).expect("addr");
    for _ in 0..200 {
        if let Ok(stream) = UnixStream::connect_addr(&addr) {
            return MessageStream::with_consumer(stream, ClientFrameConsumer::new());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("连不上 {name}");
}

/// 在本进程占用 `@tyke_<name>` 作为**裸**监听器（非阻塞 accept，便于超时）。
fn bind_abstract(name: &str) -> UnixListener {
    let addr = SocketAddr::from_abstract_name(format!("tyke_{name}").as_bytes()).expect("addr");
    let listener = UnixListener::bind_addr(&addr).expect("bind abstract listener");
    listener.set_nonblocking(true).expect("nonblocking");
    listener
}

fn accept_within(listener: &UnixListener, timeout: Duration) -> Option<UnixStream> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match listener.accept() {
            Ok((stream, _)) => return Some(stream),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => return None,
        }
    }
    None
}

/// 读到一条满足条件的逻辑消息（对端关闭或超时返回 `Err`）。
fn read_until(
    stream: &mut RawStream,
    timeout: Duration,
    mut want: impl FnMut(&Message) -> bool,
) -> Result<Message, String> {
    stream
        .inner_stream()
        .set_read_timeout(Some(Duration::from_millis(100)))
        .map_err(|e| e.to_string())?;
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match stream.read_and_collect() {
            Ok(messages) => {
                for raw in messages {
                    if let MessageOutcome::Ok { message, .. } = Message::decode(&raw) {
                        if want(&message) {
                            return Ok(message);
                        }
                    }
                }
            }
            Err(TransportError::PeerClosed) => return Err("对端已关闭".into()),
            Err(TransportError::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("等待回包超时".into())
}

// ---------------------------------------------------------------------------
// 同步请求-响应
// ---------------------------------------------------------------------------

#[test]
fn sync_request_response_roundtrip() {
    let name = unique_name("echo");
    let server = start_server(&name);
    let mut client = connect(&name);

    let req = Request::new("/api/demo/echo").with_content(b"hello core".to_vec());
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");

    assert_eq!(resp.meta.status, StatusCode::Success as u32);
    assert_eq!(resp.meta.reason, "ok");
    assert_eq!(
        resp.meta.msg_uuid, req.meta.msg_uuid,
        "响应必须带上请求的 msg_uuid"
    );
    assert_eq!(resp.content, b"hello core");
    server.stop();
}

#[test]
fn grouped_route_matches_and_handler_runs() {
    let name = unique_name("group");
    let server = start_server(&name);
    let mut client = connect(&name);

    let req = Request::new("/api/demo/upper").with_content(b"abc");
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert!(resp.is_success());
    assert_eq!(resp.content, b"ABC", "分组路由的处理器应被调用");
    server.stop();
}

#[test]
fn unknown_route_returns_route_error() {
    let name = unique_name("noroute");
    let server = start_server(&name);
    let mut client = connect(&name);

    let req = Request::new("/api/demo/missing");
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert_eq!(resp.meta.status, StatusCode::RouteError as u32);
    assert!(
        resp.meta.reason.contains("route not found"),
        "实际 reason={}",
        resp.meta.reason
    );
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);
    server.stop();
}

#[test]
fn async_request_does_not_produce_a_stray_response() {
    let name = unique_name("async");
    let server = start_server(&name);
    let mut client = connect(&name);

    // 没有 async_uuid：服务端处理完就丢弃回包（既不回原连接，也无处拨号）。
    let fire = Request::new("/api/demo/echo").with_content(b"fire-and-forget");
    client.send_async(&fire).expect("send_async");
    std::thread::sleep(Duration::from_millis(100));

    // 紧接着的同步请求必须拿到**自己**的响应，而不是 async 的残留
    let req = Request::new("/api/demo/echo").with_content(b"second");
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);
    assert_eq!(resp.content, b"second");
    server.stop();
}

#[test]
fn large_content_survives_core_roundtrip() {
    let name = unique_name("big");
    let server = start_server(&name);
    let mut client = connect(&name);

    let payload: Vec<u8> = (0..200 * 1024).map(|i| (i % 241) as u8).collect();
    let req = Request::new("/api/demo/echo").with_content(payload.clone());
    let resp = client.call(&req, Duration::from_secs(10)).expect("call");
    assert!(resp.is_success());
    assert_eq!(resp.content.len(), payload.len());
    assert_eq!(resp.content, payload);
    server.stop();
}

#[test]
fn connection_count_is_reported() {
    let name = unique_name("count");
    let server = start_server(&name);
    assert_eq!(server.handle().connected_count(), 0);
    let _client = connect(&name);
    for _ in 0..200 {
        if server.handle().connected_count() == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(server.handle().connected_count(), 1);
    server.stop();
}

/// 4 类请求的回包必须拨号到 listener，且类型为 8；2 类 → 6、3 类 → 7。
#[test]
fn reply_message_type_matches_the_request_direction() {
    let target = unique_name("typing");
    let server = start_server(&target);
    let listener_name = unique_name("typing_listener");
    let listener = bind_abstract(&listener_name);

    // 1 类 → 5 类：沿请求连接原路返回
    let mut sync_stream = raw_connect(&target);
    let sync_req = Request::new("/api/demo/echo")
        .with_content(b"sync")
        .prepared_for_send();
    sync_stream
        .write_message(
            &sync_req
                .to_message(MessageType::SyncRequest)
                .encode()
                .unwrap(),
        )
        .expect("write");
    let reply = read_until(&mut sync_stream, Duration::from_secs(5), |_| true).expect("同步回包");
    assert_eq!(reply.msg_type, MessageType::SyncResponse);
    assert_eq!(
        reply.metadata.get_str("msg_uuid"),
        Some(sync_req.meta.msg_uuid.as_str())
    );

    // 2/3/4 类 → 6/7/8 类：服务端新建连接拨号到 @tyke_<async_uuid>
    for (request_type, want_type, content) in [
        (
            MessageType::AsyncRequest,
            MessageType::AsyncResponse,
            b"a".as_slice(),
        ),
        (
            MessageType::AsyncRequestCallback,
            MessageType::AsyncResponseCallback,
            b"b".as_slice(),
        ),
        (
            MessageType::AsyncRequestFuture,
            MessageType::AsyncResponseFuture,
            b"c".as_slice(),
        ),
    ] {
        let mut req = Request::new("/api/demo/echo")
            .with_content(content.to_vec())
            .prepared_for_send();
        req.meta.async_uuid = listener_name.clone();
        let mut asker = raw_connect(&target);
        asker
            .write_message(&req.to_message(request_type).encode().unwrap())
            .expect("write");
        let stream = accept_within(&listener, Duration::from_secs(5)).expect("listener 应收到拨号");
        let mut delivered = MessageStream::with_consumer(stream, ClientFrameConsumer::new());
        let reply = read_until(&mut delivered, Duration::from_secs(5), |_| true)
            .unwrap_or_else(|e| panic!("{request_type:?} 的异步回包：{e}"));
        assert_eq!(reply.msg_type, want_type);
        assert_eq!(reply.content, content);
        assert_eq!(
            reply.metadata.get_str("msg_uuid"),
            Some(req.meta.msg_uuid.as_str()),
            "异步回包必须带请求的 msg_uuid"
        );
    }

    server.stop();
}

#[test]
fn version_mismatch_gets_a_version_incompatible_reply() {
    let target = unique_name("ver");
    let server = start_server(&target);
    let mut stream = raw_connect(&target);

    let req = Request::new("/api/demo/echo").prepared_for_send();
    let mut bytes = req
        .to_message(MessageType::SyncRequest)
        .encode()
        .expect("encode");
    bytes[8..12].copy_from_slice(&2u32.to_le_bytes()); // reserved[0] = 协议版本
    stream.write_message(&bytes).expect("write");

    let reply = read_until(&mut stream, Duration::from_secs(5), |_| true)
        .expect("版本不兼容也必须回包，而不是静默丢帧");
    assert_eq!(reply.msg_type, MessageType::SyncResponse);
    assert_eq!(
        reply.metadata.get_u64("status"),
        Some(StatusCode::VersionIncompatible as u64)
    );
    assert_eq!(
        reply.metadata.get_str("msg_uuid"),
        Some(req.meta.msg_uuid.as_str())
    );
    server.stop();
}

#[test]
fn unknown_content_type_gets_content_error() {
    let target = unique_name("ctype");
    let server = start_server(&target);
    let mut client = connect(&target);

    let mut req = Request::new("/api/demo/echo").with_content(b"<x/>");
    req.meta.content_type = "xml".into();
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert_eq!(resp.meta.status, StatusCode::ContentError as u32);
    assert!(
        resp.meta.reason.contains("expected text/json/binary"),
        "实际 reason={}",
        resp.meta.reason
    );
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);
    server.stop();
}

#[test]
fn metadata_json_values_survive_request_handler_response_roundtrip() {
    let name = unique_name("meta");
    let mut router = Router::new();
    router.add("/mirror", |req| {
        let mut resp = Response::ok(&req.meta.msg_uuid, req.content.clone());
        resp.meta.extras = req.meta.extras.clone();
        resp
    });
    let server = Server::start(&name, router, ServerOptions::default()).expect("start");
    let mut client = connect(&name);

    let mut req = Request::new("/mirror").with_content(b"body");
    req.meta.extras.insert("n".into(), serde_json::json!(42));
    req.meta.extras.insert("b".into(), serde_json::json!(true));
    req.meta
        .extras
        .insert("arr".into(), serde_json::json!([1, "two", null]));
    req.meta
        .extras
        .insert("obj".into(), serde_json::json!({"k": "v"}));

    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert_eq!(resp.meta.extras, req.meta.extras, "JSON 值必须原样往返");
    assert_eq!(resp.content, b"body");
    server.stop();
}

#[test]
fn server_replies_timeout_when_the_handler_overruns_meta_timeout() {
    let target = unique_name("slow");
    let mut router = Router::new();
    router.add("/slow", |req| {
        std::thread::sleep(Duration::from_millis(700));
        Response::ok(&req.meta.msg_uuid, "late")
    });
    let options = ServerOptions::default();
    let server = Server::with_features(&target, router, Filters::new(), options)
        .expect("start");
    let listener = start_listener(&unique_name("slow_listener"));

    // 异步（4 类 → 8 类）：客户端等 3s，元数据超时 100ms 由服务端定时器回包
    let client = listener.async_client(&target);
    let mut req = Request::new("/slow");
    req.meta.timeout = 100;
    let fut = client
        .call_future(&req, Duration::from_secs(3))
        .expect("call_future");
    let resp = fut.get(Duration::from_secs(3)).expect("应拿到超时回包");
    assert_eq!(resp.meta.status, StatusCode::Timeout as u32);
    assert_eq!(resp.meta.reason, "timeout");
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);

    // 同步（1 类 → 5 类）：同一条连接上，由服务端回 Timeout 而不是客户端放弃
    let mut sync_client = connect(&target);
    let mut req = Request::new("/slow");
    req.meta.timeout = 100;
    let started = Instant::now();
    let resp = sync_client
        .call(&req, Duration::from_secs(3))
        .expect("call");
    assert_eq!(resp.meta.status, StatusCode::Timeout as u32);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "应由服务端定时器在 100ms 回包，实际等了 {:?}",
        started.elapsed()
    );

    listener.stop();
    server.stop();
}

// ---------------------------------------------------------------------------
// 过滤器链
// ---------------------------------------------------------------------------

fn start_full_server(name: &str, filters: Filters) -> Server {
    let mut router = Router::new();
    router.add("/api/demo/echo", |req| {
        Response::ok(&req.meta.msg_uuid, req.content.clone())
    });
    router.add("/api/demo/trace", |req| {
        // 把过滤器注入的 trace 回显出来，便于断言"过滤器确实在处理器之前跑过"
        let trace = req
            .meta
            .extras
            .get("x-trace")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .as_bytes()
            .to_vec();
        Response::ok(&req.meta.msg_uuid, trace)
    });
    Server::with_features(name, router, filters, ServerOptions::default())
        .expect("start core server")
}

struct InjectTrace;
impl RequestFilter for InjectTrace {
    fn on_request(&self, req: &mut Request) -> Verdict {
        req.meta.extras.insert("x-trace".into(), "trace-42".into());
        Verdict::Continue
    }
}

struct RejectSecret;
impl RequestFilter for RejectSecret {
    fn on_request(&self, req: &mut Request) -> Verdict {
        if req.meta.route.contains("secret") {
            Verdict::Reject(StatusCode::NoPermission, "denied".into())
        } else {
            Verdict::Continue
        }
    }
}

struct UpperResponse;
impl ResponseFilter for UpperResponse {
    fn on_response(&self, resp: &mut Response) {
        resp.content = resp
            .content
            .iter()
            .map(|b| b.to_ascii_uppercase())
            .collect();
    }
}

#[test]
fn request_filter_runs_before_handler() {
    let name = unique_name("filter_req");
    let mut filters = Filters::new();
    filters.push_request(InjectTrace);
    let server = start_full_server(&name, filters);
    let mut client = connect(&name);

    let req = Request::new("/api/demo/trace");
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert!(resp.is_success());
    assert_eq!(resp.content, b"trace-42", "处理器应看到过滤器注入的元数据");
    server.stop();
}

#[test]
fn filter_rejection_skips_handler() {
    let name = unique_name("filter_reject");
    let mut filters = Filters::new();
    filters.push_request(RejectSecret);
    let server = start_full_server(&name, filters);
    let mut client = connect(&name);

    let req = Request::new("/api/demo/secret");
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert_eq!(resp.meta.status, StatusCode::NoPermission as u32);
    assert_eq!(resp.meta.reason, "denied");
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);
    server.stop();
}

#[test]
fn response_filter_rewrites_payload() {
    let name = unique_name("filter_resp");
    let mut filters = Filters::new();
    filters.push_response(UpperResponse);
    let server = start_full_server(&name, filters);
    let mut client = connect(&name);

    let req = Request::new("/api/demo/echo").with_content(b"abc");
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert_eq!(resp.content, b"ABC", "响应过滤器应改写回包内容");
    server.stop();
}

fn raw_message(msg_type: u32, metadata: &str, content: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0u8; 28];
    bytes[0..4].copy_from_slice(b"TYKE");
    bytes[4..8].copy_from_slice(&msg_type.to_le_bytes());
    bytes[8] = 1;
    bytes[20..24].copy_from_slice(&(metadata.len() as u32).to_le_bytes());
    bytes[24..28].copy_from_slice(&(content.len() as u32).to_le_bytes());
    bytes.extend_from_slice(metadata.as_bytes());
    bytes.extend_from_slice(content);
    bytes
}

fn read_response_without_unexpected(
    stream: &mut RawStream,
    timeout: Duration,
    want_uuid: &str,
) -> (Vec<Message>, Message) {
    stream
        .inner_stream()
        .set_read_timeout(Some(Duration::from_millis(100)))
        .expect("read timeout");
    let deadline = Instant::now() + timeout;
    let mut unexpected = Vec::new();
    while Instant::now() < deadline {
        match stream.read_and_collect() {
            Ok(messages) => {
                for raw in messages {
                    if let MessageOutcome::Ok { message, .. } = Message::decode(&raw) {
                        if message.metadata.get_str("msg_uuid") == Some(want_uuid) {
                            return (unexpected, message);
                        }
                        unexpected.push(message);
                    }
                }
            }
            Err(TransportError::PeerClosed) => break,
            Err(TransportError::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(e) => panic!("读取响应失败：{e}"),
        }
    }
    panic!("未在规定时间内收到目标响应");
}

#[test]
fn unknown_types_are_discarded_and_follow_up_request_still_succeeds() {
    let name = unique_name("unknown");
    let server = start_server(&name);
    let mut stream = raw_connect(&name);

    for msg_type in [13u32, 99u32] {
        let unknown = raw_message(
            msg_type,
            r#"{"route":"/unknown/check","msg_uuid":"unknown","x-id":"r9"}"#,
            b"payload",
        );
        stream.write_message(&unknown).expect("write unknown frame");
    }
    let big = vec![b'x'; 70 * 1024];
    let fragmented = raw_message(
        99,
        r#"{"route":"/unknown/check","msg_uuid":"unknown-big","x-id":"r9"}"#,
        &big,
    );
    assert!(
        stream.write_message(&fragmented).expect("write fragment") > 1,
        "70 KiB 未知消息必须经过分片重组"
    );

    let req = Request::new("/api/demo/echo").with_content(b"still works".to_vec());
    let raw_req = req
        .to_message(MessageType::SyncRequest)
        .encode()
        .expect("encode request");
    stream.write_message(&raw_req).expect("write request");
    let (unexpected, resp) = read_response_without_unexpected(
        &mut stream,
        Duration::from_secs(5),
        &req.meta.msg_uuid,
    );
    assert!(unexpected.is_empty(), "未知消息不得产生回包：{unexpected:?}");
    assert_eq!(resp.content, b"still works");
    server.stop();
}

#[test]
fn unknown_message_in_mixed_batch_does_not_reply() {
    let name = unique_name("unknown_batch");
    let server = start_server(&name);
    let mut conn = loop {
        let addr = SocketAddr::from_abstract_name(format!("tyke_{name}").as_bytes()).expect("addr");
        if let Ok(stream) = UnixStream::connect_addr(&addr) {
            break stream;
        }
        std::thread::sleep(Duration::from_millis(5));
    };

    let unknown = raw_message(
        13,
        r#"{"route":"/unknown/check","msg_uuid":"unknown-batch","x-id":"r9"}"#,
        b"payload",
    );
    let req = Request::new("/api/demo/echo").with_content(b"after unknown".to_vec());
    let raw_req = req
        .to_message(MessageType::SyncRequest)
        .encode()
        .expect("encode request");
    let payload = build_batch_payload(&[&unknown, &raw_req]).expect("batch payload");
    let frame = build_frame(FRAME_TYPE_BATCH, &payload).expect("batch frame");
    conn.write_all(&frame).expect("write batch");
    conn.flush().expect("flush batch");

    let mut stream = MessageStream::with_consumer(conn, ClientFrameConsumer::new());
    let (unexpected, resp) = read_response_without_unexpected(
        &mut stream,
        Duration::from_secs(5),
        &req.meta.msg_uuid,
    );
    assert!(unexpected.is_empty(), "批量中的未知消息不得产生回包：{unexpected:?}");
    assert_eq!(resp.content, b"after unknown");
    server.stop();
}

// ---------------------------------------------------------------------------
// 存根 / Future / callback（listener 模型）
// ---------------------------------------------------------------------------

#[test]
fn futures_demux_concurrent_responses_through_the_listener() {
    let target = unique_name("fut_target");
    let server = start_server(&target);
    let listener = start_listener(&unique_name("fut_listener"));
    let client = listener.async_client(&target);
    assert_eq!(client.listener(), listener.name());

    // 同一监听器上并发 10 个请求
    let mut waiters = Vec::new();
    for i in 0..10u32 {
        let want = format!("f-{i}");
        let req = Request::new("/api/demo/echo").with_content(want.clone().into_bytes());
        let fut = client
            .call_future(&req, Duration::from_secs(5))
            .expect("call_future");
        waiters.push((want, fut));
    }
    for (want, fut) in waiters {
        let resp = fut.get(Duration::from_secs(5)).expect("应拿到响应");
        assert!(resp.is_success());
        assert_eq!(
            resp.content,
            want.clone().into_bytes(),
            "响应必须回到对应请求"
        );
    }
    assert_eq!(client.pending(), 0, "全部完成后不应残留存根");
    listener.stop();
    server.stop();
}

#[test]
fn callback_mode_invokes_once_and_never_uses_the_response_router() {
    let target = unique_name("cb_target");
    let server = start_server(&target);
    let listener = start_listener(&unique_name("cb_listener"));

    // 7 类响应只走存根；若服务端错回 6 类，这里会先命中响应路由。
    let routed = Arc::new(AtomicUsize::new(0));
    let routed_in_router = routed.clone();
    listener
        .handlers()
        .add_response_route("/api/demo/echo", move |_| {
            routed_in_router.fetch_add(1, Ordering::Relaxed);
        });

    let client = listener.async_client(&target);
    let (tx, rx) = std::sync::mpsc::channel();
    let req = Request::new("/api/demo/echo").with_content(b"cb-payload".to_vec());
    client
        .call_callback(&req, Duration::from_secs(5), move |result| {
            let _ = tx.send(result.map(|r| r.content));
        })
        .expect("call_callback");

    let got = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("回调应被调用");
    assert_eq!(got.expect("应成功"), b"cb-payload".to_vec());
    assert_eq!(routed.load(Ordering::Relaxed), 0, "7 类响应不应进响应路由");
    assert_eq!(client.pending(), 0);

    listener.stop();
    server.stop();
}

#[test]
fn future_times_out_locally_and_stub_is_cleaned() {
    let target = unique_name("fut_timeout");
    let mut router = Router::new();
    router.add("/slow", |req| {
        std::thread::sleep(Duration::from_millis(400));
        Response::ok(&req.meta.msg_uuid, "late")
    });
    let options = ServerOptions::default();
    let server = Server::with_features(&target, router, Filters::new(), options)
        .expect("start");
    let listener = start_listener(&unique_name("fut_timeout_listener"));
    let client = listener.async_client(&target);

    // 元数据超时 3s（服务端不会先回包），客户端只等 100ms → 由存根定时器判超时。
    let mut req = Request::new("/slow");
    req.meta.timeout = 3000;
    let fut = client
        .call_future(&req, Duration::from_millis(100))
        .expect("call_future");
    match fut.get(Duration::from_secs(2)) {
        Err(tyke_core::CoreError::Timeout) => {}
        other => panic!("期望 Timeout，实际 {other:?}"),
    }
    assert_eq!(client.pending(), 0, "超时后存根必须被清理");

    listener.stop();
    server.stop();
}

// ---------------------------------------------------------------------------
// 读侧过载回包
// ---------------------------------------------------------------------------

#[test]
fn read_queue_overflow_gets_overloaded_reply_then_connection_closes() {
    let name = unique_name("overload");
    let release = Arc::new(AtomicBool::new(false));
    let gate = release.clone();
    let mut router = Router::new();
    router.add("/block", move |req| {
        // 同连接只有一个 drain 任务，阻塞它就足以让本连接的读侧队列堆起来
        // （最多等 10s，避免测试挂死）。
        let deadline = Instant::now() + Duration::from_secs(10);
        while !gate.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        Response::ok(&req.meta.msg_uuid, "released")
    });
    let options = ServerOptions {
        max_pending_msgs_per_client: 1,
        ..ServerOptions::default()
    };
    let server = Server::with_features(&name, router, Filters::new(), options)
        .expect("start");

    let mut stream = raw_connect(&name);
    let mut uuids = Vec::new();
    for i in 0..16 {
        let req = Request::new("/block").prepared_for_send();
        uuids.push(req.meta.msg_uuid.clone());
        let bytes = req
            .to_message(MessageType::SyncRequest)
            .encode()
            .expect("encode");
        // 服务端回过载包后会关闭连接，后续写入可能 EPIPE；第一条必须写成。
        let written = stream.write_message(&bytes);
        if i == 0 {
            written.expect("第一条必须写入");
        }
    }

    stream
        .inner_stream()
        .set_read_timeout(Some(Duration::from_millis(100)))
        .expect("read timeout");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut overloaded = None;
    while Instant::now() < deadline {
        match stream.read_and_collect() {
            Ok(messages) => {
                for raw in messages {
                    if let MessageOutcome::Ok { message, .. } = Message::decode(&raw) {
                        if message.metadata.get_u64("status") == Some(StatusCode::Overloaded as u64)
                        {
                            overloaded = Some(message);
                        }
                    }
                }
            }
            Err(TransportError::PeerClosed) => break,
            Err(TransportError::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            // 服务端在回过载包后关闭连接；对端关闭与 RST 都表示"连接已结束"。
            Err(TransportError::Io(e))
                if e.kind() == std::io::ErrorKind::ConnectionReset
                    || e.kind() == std::io::ErrorKind::ConnectionAborted =>
            {
                break;
            }
            Err(e) => panic!("读取失败：{e}"),
        }
    }

    let msg = overloaded.expect("应至少收到一条 status=Overloaded 的回包");
    assert_eq!(msg.msg_type, MessageType::SyncResponse);
    let uuid = msg.metadata.get_str("msg_uuid").unwrap_or_default();
    assert!(
        uuids.iter().any(|u| u == uuid),
        "过载回包必须带回某条请求的 msg_uuid，实际 {uuid}"
    );

    release.store(true, Ordering::Release);
    server.stop();
}

// ---------------------------------------------------------------------------
// 并发契约：隐式/显式关联 ID、写失败回滚、关闭竞态、生命周期与等待上限
// ---------------------------------------------------------------------------

#[test]
fn implicit_msg_uuid_is_per_send_so_request_can_be_reused_concurrently() {
    let target = unique_name("reuse_target");
    let server = start_server(&target);
    let listener = start_listener(&unique_name("reuse_listener"));
    let client = listener.async_client(&target);

    let req = Request::new("/api/demo/echo").with_content(b"reuse".to_vec());
    let fut1 = client
        .call_future(&req, Duration::from_secs(5))
        .expect("first send");
    // 首次发送沿用 Request::new 分配的 ID（保持既有观察方式不变）。
    assert_eq!(fut1.msg_uuid(), req.meta.msg_uuid.as_str());

    // 同一个 Request 再并发送一次：隐式 ID 必须换新，不能撞存根。
    let fut2 = client
        .call_future(&req, Duration::from_secs(5))
        .expect("second send with same request");
    assert_ne!(fut2.msg_uuid(), req.meta.msg_uuid.as_str());
    assert_ne!(fut2.msg_uuid(), fut1.msg_uuid());

    // 克隆共享发送计数：克隆体再发也要换新。
    let cloned = req.clone();
    let fut3 = client
        .call_future(&cloned, Duration::from_secs(5))
        .expect("send with clone");
    assert_ne!(fut3.msg_uuid(), fut1.msg_uuid());
    assert_ne!(fut3.msg_uuid(), fut2.msg_uuid());

    // 清空 msg_uuid 也是隐式：每次发送都生成新的非空 ID。
    let mut cleared = Request::new("/api/demo/echo").with_content(b"cleared".to_vec());
    cleared.meta.msg_uuid.clear();
    let fut4 = client
        .call_future(&cleared, Duration::from_secs(5))
        .expect("cleared send 1");
    let fut5 = client
        .call_future(&cleared, Duration::from_secs(5))
        .expect("cleared send 2");
    assert!(!fut4.msg_uuid().is_empty());
    assert!(!fut5.msg_uuid().is_empty());
    assert_ne!(fut4.msg_uuid(), fut5.msg_uuid());

    for (fut, expected) in [
        (fut1, &b"reuse"[..]),
        (fut2, &b"reuse"[..]),
        (fut3, &b"reuse"[..]),
        (fut4, &b"cleared"[..]),
        (fut5, &b"cleared"[..]),
    ] {
        let resp = fut.get(Duration::from_secs(5)).expect("response");
        assert!(resp.is_success());
        assert_eq!(resp.content, expected.to_vec());
    }
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);
    listener.stop();
    server.stop();
}

#[test]
fn explicit_duplicate_msg_uuid_is_rejected_before_send_and_preserves_waiter() {
    let target = unique_name("dup_target");
    let handled = Arc::new(AtomicUsize::new(0));
    let handled_in_handler = handled.clone();
    // 第一笔请求必须在"重复显式 ID"检查期间保持在飞：否则服务端回包会被投递
    // 线程先一步取走存根，第二次注册就会合法地成功（上一笔已结束、ID 可复用），
    // 测试结论取决于线程调度速度（ASan 插桩下主线程变慢时必然触发）。
    // 这里显式让处理器等待放行，使"重复必须被拒绝"的前提确定成立。
    let release = Arc::new(AtomicBool::new(false));
    let gate = release.clone();
    let mut router = Router::new();
    router.add("/count", move |req| {
        handled_in_handler.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !gate.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(2));
        }
        Response::ok(&req.meta.msg_uuid, req.content.clone())
    });
    let server = Server::start(&target, router, ServerOptions::default()).expect("start");
    let listener = start_listener(&unique_name("dup_listener"));
    let client = listener.async_client(&target);

    let explicit = "explicit-dup-uuid-0001";
    let req = Request::new("/count")
        .with_content(b"first".to_vec())
        .with_msg_uuid(explicit);
    assert!(req.has_explicit_uuid());
    let fut = client
        .call_future(&req, Duration::from_secs(5))
        .expect("first explicit send");
    assert_eq!(fut.msg_uuid(), explicit);

    // 重复显式 ID：发送前失败，类型化错误，原存根与定时任务不变。
    match client.call_future(&req, Duration::from_secs(5)) {
        Err(tyke_core::CoreError::Duplicate(id)) => assert_eq!(id, explicit),
        other => panic!("期望 Duplicate，实际 {other:?}"),
    }
    let callback_called = Arc::new(AtomicUsize::new(0));
    let callback_called_in_cb = callback_called.clone();
    match client.call_callback(&req, Duration::from_secs(5), move |_| {
        callback_called_in_cb.fetch_add(1, Ordering::Relaxed);
    }) {
        Err(tyke_core::CoreError::Duplicate(id)) => assert_eq!(id, explicit),
        other => panic!("期望 callback 也返回 Duplicate，实际 {other:?}"),
    }
    assert_eq!(client.pending(), 1, "在飞计数必须仍等于被接受的存根数");
    assert_eq!(listener.handlers().stubs().timer().pending(), 1);

    // 放行服务端处理器：只有被接受的第一笔请求会得到处理并回包。
    release.store(true, Ordering::Release);

    // 原等待方仍能正常收到唯一一份响应。
    let resp = fut.get(Duration::from_secs(5)).expect("original waiter");
    assert_eq!(resp.meta.msg_uuid, explicit);
    assert_eq!(resp.content, b"first".to_vec());
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    // 被拒绝的重复请求没有发到服务端，回调也没有执行。
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(handled.load(Ordering::Relaxed), 1, "重复请求不得被发送");
    assert_eq!(
        callback_called.load(Ordering::Relaxed),
        0,
        "被拒绝的回调不得执行"
    );

    // 上一笔结束后显式 ID 才可安全复用。
    let req2 = Request::new("/count")
        .with_content(b"second".to_vec())
        .with_msg_uuid(explicit);
    let fut2 = client
        .call_future(&req2, Duration::from_secs(5))
        .expect("reuse after completion");
    let resp2 = fut2.get(Duration::from_secs(5)).expect("second waiter");
    assert_eq!(resp2.content, b"second".to_vec());
    assert_eq!(handled.load(Ordering::Relaxed), 2);
    assert_eq!(client.pending(), 0);

    listener.stop();
    server.stop();
}

#[test]
fn stale_response_after_early_cancel_is_dropped_and_does_not_pollute_pending() {
    let target = unique_name("stale_target");
    let mut router = Router::new();
    router.add("/slow", |req| {
        std::thread::sleep(Duration::from_millis(250));
        Response::ok(&req.meta.msg_uuid, "late")
    });
    let server = Server::start(&target, router, ServerOptions::default()).expect("start");
    let listener = start_listener(&unique_name("stale_listener"));
    let client = listener.async_client(&target);

    let req = Request::new("/slow")
        .with_content(b"x".to_vec())
        .with_msg_uuid("explicit-stale-uuid");
    let fut = client
        .call_future(&req, Duration::from_secs(5))
        .expect("send");
    // 等待方提前结束：存根与定时任务立即取消。
    assert_eq!(
        fut.get(Duration::from_millis(40)),
        Err(tyke_core::CoreError::Timeout)
    );
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    // 等服务端迟到响应到达：没有存根可匹配，被静默丢弃，不再产生任何交付。
    std::thread::sleep(Duration::from_millis(450));
    assert_eq!(client.pending(), 0, "迟到响应不得重新制造存根");
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    listener.stop();
    server.stop();
}

#[test]
fn write_failure_rolls_back_stub_and_timer() {
    let listener = start_listener(&unique_name("writefail_listener"));
    let client = listener.async_client(&unique_name("no_such_target"));

    let req = Request::new("/api/demo/echo");
    match client.call_future(&req, Duration::from_secs(30)) {
        Err(tyke_core::CoreError::Connect(_)) => {}
        other => panic!("期望 Connect，实际 {other:?}"),
    }
    assert_eq!(client.pending(), 0, "写失败必须回滚存根");
    assert_eq!(
        listener.handlers().stubs().timer().pending(),
        0,
        "写失败必须取消定时任务"
    );

    let called = Arc::new(AtomicUsize::new(0));
    let called_in_cb = called.clone();
    match client.call_callback(&req, Duration::from_secs(30), move |_| {
        called_in_cb.fetch_add(1, Ordering::Relaxed);
    }) {
        Err(tyke_core::CoreError::Connect(_)) => {}
        other => panic!("期望 Connect，实际 {other:?}"),
    }
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(called.load(Ordering::Relaxed), 0, "写失败不得调用回调");

    listener.stop();
}

#[test]
fn lifecycle_timeout_is_written_to_metadata_and_differs_from_get_deadline() {
    let target = unique_name("lifecycle_target");
    let mut router = Router::new();
    router.add("/timeout-echo", |req| {
        let text = format!("{}", req.meta.timeout);
        Response::ok(&req.meta.msg_uuid, text.into_bytes())
    });
    router.add("/slow200", |req| {
        std::thread::sleep(Duration::from_millis(200));
        Response::ok(&req.meta.msg_uuid, "done")
    });
    let server = Server::start(&target, router, ServerOptions::default()).expect("start");
    let listener = start_listener(&unique_name("lifecycle_listener"));
    let client = listener.async_client(&target);

    // 空 meta.timeout：由 call_future 的生命周期上限补齐并写进请求元数据。
    let req = Request::new("/timeout-echo");
    assert_eq!(req.meta.timeout, 0);
    let fut = client
        .call_future(&req, Duration::from_millis(777))
        .expect("send");
    let resp = fut.get(Duration::from_secs(5)).expect("response");
    assert_eq!(
        resp.content,
        b"777".to_vec(),
        "生命周期上限必须作为缺省元数据超时发出"
    );
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    // 显式 meta.timeout 不被覆盖：服务端 3s 不回，本地存根按 call_future 100ms 超时。
    let mut explicit = Request::new("/slow200");
    explicit.meta.timeout = 3000;
    let fut = client
        .call_future(&explicit, Duration::from_millis(100))
        .expect("send");
    match fut.get(Duration::from_secs(2)) {
        Err(tyke_core::CoreError::Timeout) => {}
        other => panic!("期望生命周期 Timeout，实际 {other:?}"),
    }
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    // 生命周期 3s，但 get 只等 50ms：等待上限先到，立即取消存根与定时任务。
    let req = Request::new("/slow200");
    let fut = client
        .call_future(&req, Duration::from_secs(3))
        .expect("send");
    let started = Instant::now();
    assert_eq!(
        fut.get(Duration::from_millis(50)),
        Err(tyke_core::CoreError::Timeout)
    );
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(client.pending(), 0, "get 等待上限到期后必须立即清理存根");
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    // 让迟到响应/服务端处理器自然结束，确认没有残留。
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);
    listener.stop();
    server.stop();
}

#[test]
fn listener_stop_fails_pending_futures_and_future_sends_promptly() {
    let target = unique_name("stop_target");
    let release = Arc::new(AtomicBool::new(false));
    let gate = release.clone();
    let mut router = Router::new();
    router.add("/block", move |req| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !gate.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        Response::ok(&req.meta.msg_uuid, "released")
    });
    let server = Server::start(&target, router, ServerOptions::default()).expect("start");
    let listener = start_listener(&unique_name("stop_listener"));
    let client = listener.async_client(&target);

    let req = Request::new("/block");
    let fut = client
        .call_future(&req, Duration::from_secs(30))
        .expect("send");
    assert_eq!(client.pending(), 1);

    let started = Instant::now();
    listener.stop();
    match fut.get(Duration::from_secs(2)) {
        Err(tyke_core::CoreError::PeerClosed) => {}
        other => panic!("期望 PeerClosed，实际 {other:?}"),
    }
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "关闭必须立即唤醒等待方"
    );
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    // 监听器关闭后，异步句柄的所有发送都立即失败。
    let started = Instant::now();
    match client.call_future(&req, Duration::from_secs(30)) {
        Err(tyke_core::CoreError::PeerClosed) => {}
        other => panic!("期望 PeerClosed，实际 {other:?}"),
    }
    match client.call_callback(&req, Duration::from_secs(30), |_| {}) {
        Err(tyke_core::CoreError::PeerClosed) => {}
        other => panic!("期望 PeerClosed，实际 {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    release.store(true, Ordering::Release);
    server.stop();
}

#[test]
fn close_vs_register_overlap_is_linearized_and_leaves_no_residue() {
    let target = unique_name("race_target");
    let server = start_server(&target);
    let listener = start_listener(&unique_name("race_listener"));
    let client = Arc::new(listener.async_client(&target));

    let outcome_errors = Arc::new(AtomicUsize::new(0));
    let outcomes = Arc::new(AtomicUsize::new(0));
    let mut threads = Vec::new();
    for _ in 0..6 {
        let client = client.clone();
        let outcome_errors = outcome_errors.clone();
        let outcomes = outcomes.clone();
        threads.push(std::thread::spawn(move || {
            let req = Request::new("/api/demo/echo").with_content(b"race".to_vec());
            for _ in 0..100 {
                match client.call_future(&req, Duration::from_secs(2)) {
                    Ok(fut) => {
                        outcomes.fetch_add(1, Ordering::Relaxed);
                        match fut.get(Duration::from_secs(3)) {
                            Ok(resp) if resp.is_success() => {}
                            Err(tyke_core::CoreError::PeerClosed) => {}
                            other => {
                                outcome_errors.fetch_add(1, Ordering::Relaxed);
                                eprintln!("意外结果：{other:?}");
                            }
                        }
                    }
                    Err(tyke_core::CoreError::PeerClosed) => break,
                    Err(other) => {
                        outcome_errors.fetch_add(1, Ordering::Relaxed);
                        eprintln!("意外发送错误：{other:?}");
                        break;
                    }
                }
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(20));
    listener.stop();
    for t in threads {
        t.join().expect("worker join");
    }
    assert_eq!(outcome_errors.load(Ordering::Relaxed), 0);
    assert!(outcomes.load(Ordering::Relaxed) > 0);
    assert_eq!(client.pending(), 0, "关闭后不得残留存根");
    assert_eq!(
        listener.handlers().stubs().timer().pending(),
        0,
        "关闭后不得残留定时任务"
    );
    server.stop();
}

#[test]
fn server_request_timeout_task_is_cancelled_when_handler_finishes_early() {
    let target = unique_name("reqtimer_target");
    let server = start_server(&target);
    let mut client = connect(&target);

    let req = Request::new("/api/demo/echo").with_content(b"fast".to_vec());
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert!(resp.is_success());
    assert_eq!(
        server.handlers().stubs().timer().pending(),
        0,
        "处理器先完成时必须取消请求超时任务"
    );

    // 处理器超时后回包，等慢处理器真正返回，定时任务同样不残留。
    let slow_target = unique_name("reqtimer_slow");
    let mut router = Router::new();
    router.add("/slow", |req| {
        std::thread::sleep(Duration::from_millis(250));
        Response::ok(&req.meta.msg_uuid, "late")
    });
    let slow_server =
        Server::start(&slow_target, router, ServerOptions::default()).expect("start slow");
    let mut slow_client = connect(&slow_target);
    let mut req = Request::new("/slow");
    req.meta.timeout = 50;
    let resp = slow_client
        .call(&req, Duration::from_secs(5))
        .expect("call");
    assert_eq!(resp.meta.status, StatusCode::Timeout as u32);
    std::thread::sleep(Duration::from_millis(350));
    assert_eq!(slow_server.handlers().stubs().timer().pending(), 0);

    server.stop();
    slow_server.stop();
}

#[test]
fn panicking_callback_is_isolated_from_listener_and_other_callbacks() {
    let target = unique_name("pancb_target");
    let server = start_server(&target);
    let listener = start_listener(&unique_name("pancb_listener"));
    let client = listener.async_client(&target);

    let req = Request::new("/api/demo/echo").with_content(b"boom".to_vec());
    let (panic_tx, panic_rx) = std::sync::mpsc::channel::<()>();
    client
        .call_callback(&req, Duration::from_secs(5), move |_| {
            // 显式同步点：回调真正进入后才 panic，测试据此等待该存根完成交付。
            let _ = panic_tx.send(());
            panic!("callback panic")
        })
        .expect("call_callback");

    // 随后的正常回调必须照常收到响应。
    let (tx, rx) = std::sync::mpsc::channel();
    let req2 = Request::new("/api/demo/echo").with_content(b"ok".to_vec());
    client
        .call_callback(&req2, Duration::from_secs(5), move |result| {
            let _ = tx.send(result.map(|r| r.content));
        })
        .expect("second call_callback");
    let got = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("panic 之后其它回调仍应工作");
    assert_eq!(got.expect("ok"), b"ok".to_vec());
    // 两个响应可能乱序到达：等 panic 回调真正被调用（交付前存根已摘除），
    // 才能断言两条存根与定时任务都已清空，避免把"响应还在路上"误判成泄漏。
    panic_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("panic 回调应被调用一次");
    assert_eq!(client.pending(), 0);
    assert_eq!(listener.handlers().stubs().timer().pending(), 0);

    listener.stop();
    server.stop();
}
