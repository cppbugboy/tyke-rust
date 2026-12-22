//! core 层的 Windows 集成测试：Rust 客户端 ↔ Rust 服务端，走真实传输
//! （本机支持 AF_UNIX 时用文件路径套接字，否则自动回退命名管道）。
//!
//! 语义与 Linux 的 `linux_core.rs` 相同，按 listener 模型组织：异步响应与事件
//! 投递到调用方自己的监听服务。需要直接观察线上字节的用例用裸
//! [`ClientStream`] + [`MessageStream`]。
#![cfg(target_os = "windows")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tyke_common::{MessageType, StatusCode};
use tyke_core::{Client, Filters, PubSub, Request, Response, Router, Server, Verdict};
use tyke_protocol::{ClientFrameConsumer, Message, MessageOutcome};
use tyke_transport::os::windows::{ClientStream, ServerOptions};
use tyke_transport::{MessageStream, TransportError};

type RawStream = MessageStream<ClientStream, ClientFrameConsumer>;

static CASE: AtomicU32 = AtomicU32::new(0);

fn unique_name(tag: &str) -> String {
    let n = CASE.fetch_add(1, Ordering::Relaxed);
    format!("rsc{tag}_{}_{}", std::process::id(), n)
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
    for _ in 0..200 {
        if let Ok(stream) = ClientStream::connect(name) {
            return MessageStream::with_consumer(stream, ClientFrameConsumer::new());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("连不上 {name}");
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
    assert!(resp.meta.reason.contains("route not found"));
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);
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

/// 2/3/4 类请求的回包必须拨号到 listener，类型为 6/7/8。
#[test]
fn reply_message_type_matches_the_request_direction() {
    use std::sync::Mutex;

    use tyke_common::ClientId;
    use tyke_protocol::ServerFrameConsumer;
    use tyke_transport::os::windows::start;

    let target = unique_name("typing");
    let server = start_server(&target);
    let listener_name = unique_name("typing_listener");

    // 裸 listener：只把拨号连接的原始消息收集起来，便于断言回包类型。
    let (tx, rx) = std::sync::mpsc::channel();
    let tx = Mutex::new(tx);
    let listener = Arc::new(
        start(
            &listener_name,
            ServerFrameConsumer::new(),
            ServerOptions::default(),
            Box::new(move |_id: ClientId, msg: &[u8]| {
                let _ = tx.lock().unwrap().send(msg.to_vec());
            }),
            None,
        )
        .expect("start raw listener"),
    );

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

    // 2/3/4 类 → 6/7/8 类：服务端新建连接拨号到 listener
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
        let raw = rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|e| panic!("{request_type:?} 的异步回包：{e}"));
        let MessageOutcome::Ok { message, .. } = Message::decode(&raw) else {
            panic!("{request_type:?} 的回包无法解码");
        };
        assert_eq!(message.msg_type, want_type, "{request_type:?} 的回包类型");
        assert_eq!(message.content, content);
        assert_eq!(
            message.metadata.get_str("msg_uuid"),
            Some(req.meta.msg_uuid.as_str()),
            "异步回包必须带请求的 msg_uuid"
        );
    }

    listener.stop();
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
    bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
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
    assert!(resp.meta.reason.contains("expected text/json/binary"));
    server.stop();
}

#[test]
fn metadata_json_values_survive_roundtrip() {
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
    let server = Server::with_features(&target, router, Filters::new(), PubSub::new(), options)
        .expect("start");
    let listener = start_listener(&unique_name("slow_listener"));

    let client = listener.async_client(&target);
    let mut req = Request::new("/slow");
    req.meta.timeout = 100;
    let fut = client
        .call_future(&req, Duration::from_secs(3))
        .expect("call_future");
    let resp = fut.get(Duration::from_secs(3)).expect("应拿到超时回包");
    assert_eq!(resp.meta.status, StatusCode::Timeout as u32);
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);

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
// 过滤器链 + 发布订阅
// ---------------------------------------------------------------------------

#[test]
fn pubsub_event_reaches_subscriber_listener_and_unsubscribe_stops_it() {
    let target = unique_name("pubtarget");
    let server = Server::start(&target, Router::new(), ServerOptions::default()).expect("start");
    let listener_name = unique_name("publisten");
    let listener = start_listener(&listener_name);

    let (tx, rx) = std::sync::mpsc::channel();
    listener
        .handlers()
        .subscribe_event("/demo/orders", move |topic, event| {
            let _ = tx.send((topic.to_owned(), event.content.clone()));
        });

    let mut control = connect(&target);
    let mut sub = Request::new("/topic/subscribe");
    sub.meta.topic = "/demo/orders".into();
    sub.meta.async_uuid = listener_name.clone();
    let ack = control
        .subscribe(&sub, Duration::from_secs(5))
        .expect("subscribe");
    assert!(ack.is_success(), "订阅失败：{}", ack.meta.reason);
    assert_eq!(server.pubsub().stats().1, 1);

    let mut publisher = connect(&target);
    let mut pub_req = Request::new("/topic/publish");
    pub_req.meta.topic = "/demo/orders".into();
    pub_req.meta.content_type = "text".into();
    pub_req.content = b"order-1".to_vec();
    publisher.publish(&pub_req).expect("publish");
    publisher
        .set_read_timeout(Duration::from_millis(300))
        .expect("read timeout");
    assert!(publisher.read_messages().is_empty(), "发布不应收到回包");

    let (topic, content) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("订阅方应收到事件");
    assert_eq!(topic, "/demo/orders");
    assert_eq!(content, b"order-1");

    let mut unsub = Request::new("/topic/unsubscribe");
    unsub.meta.topic = "/demo/orders".into();
    unsub.meta.async_uuid = listener_name.clone();
    let ack = control
        .unsubscribe(&unsub, Duration::from_secs(5))
        .expect("unsubscribe");
    assert!(ack.is_success());
    assert_eq!(server.pubsub().stats().0, 0);

    pub_req.content = b"order-2".to_vec();
    publisher.publish(&pub_req).expect("publish 2");
    assert!(
        rx.recv_timeout(Duration::from_millis(400)).is_err(),
        "退订后不应再收到事件"
    );

    listener.stop();
    server.stop();
}

#[test]
fn publish_to_missing_listener_drops_the_subscription() {
    let target = unique_name("lazy");
    let server = Server::start(&target, Router::new(), ServerOptions::default()).expect("start");
    let mut control = connect(&target);

    let mut sub = Request::new("/topic/subscribe");
    sub.meta.topic = "/lazy/topic".into();
    sub.meta.async_uuid = unique_name("nolisten");
    control
        .subscribe(&sub, Duration::from_secs(5))
        .expect("subscribe");
    assert_eq!(server.pubsub().stats().1, 1);

    let mut publisher = connect(&target);
    let mut pub_req = Request::new("/topic/publish");
    pub_req.meta.topic = "/lazy/topic".into();
    pub_req.content = b"x".to_vec();
    publisher.publish(&pub_req).expect("publish");

    for _ in 0..200 {
        if server.pubsub().stats().1 == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(server.pubsub().stats().1, 0, "投递失败必须懒退订");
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
        assert_eq!(resp.content, want.into_bytes(), "响应必须回到对应请求");
    }
    assert_eq!(client.pending(), 0);
    listener.stop();
    server.stop();
}

#[test]
fn callback_mode_invokes_once_and_never_uses_the_response_router() {
    let target = unique_name("cb_target");
    let server = start_server(&target);
    let listener = start_listener(&unique_name("cb_listener"));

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
    let server = Server::with_features(&target, router, Filters::new(), PubSub::new(), options)
        .expect("start");
    let listener = start_listener(&unique_name("fut_timeout_listener"));
    let client = listener.async_client(&target);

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
    // 连发 16 条请求后不先读：服务端在队列超限后回过载响应并半关闭；
    // 读侧从连发结束后才开始，此时客户端接收缓冲里应已有回包，
    // 服务端接收缓冲里仍可能残留对端未读字节。
    let name = unique_name("overload");
    let release = Arc::new(AtomicBool::new(false));
    let gate = release.clone();
    let mut router = Router::new();
    router.add("/block", move |req| {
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
    let server = Server::with_features(&name, router, Filters::new(), PubSub::new(), options)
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

/// 过滤器拒绝早于处理器执行（与 Linux 用例同语义的冒烟版）。
#[test]
fn filter_rejection_skips_handler() {
    struct RejectSecret;
    impl tyke_core::RequestFilter for RejectSecret {
        fn on_request(&self, req: &mut Request) -> Verdict {
            if req.meta.route.contains("secret") {
                Verdict::Reject(StatusCode::NoPermission, "denied".into())
            } else {
                Verdict::Continue
            }
        }
    }

    let name = unique_name("filter");
    let mut router = Router::new();
    router.add("/api/demo/secret", |req| {
        Response::ok(&req.meta.msg_uuid, "should not run")
    });
    let mut filters = Filters::new();
    filters.push_request(RejectSecret);
    let server = Server::with_features(
        &name,
        router,
        filters,
        PubSub::new(),
        ServerOptions::default(),
    )
    .expect("start");
    let mut client = connect(&name);

    let req = Request::new("/api/demo/secret");
    let resp = client.call(&req, Duration::from_secs(5)).expect("call");
    assert_eq!(resp.meta.status, StatusCode::NoPermission as u32);
    assert_eq!(resp.meta.reason, "denied");
    assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);
    server.stop();
}
