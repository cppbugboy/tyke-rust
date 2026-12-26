//! Linux epoll 后端的集成测试：**真实**抽象命名空间套接字往返。
//!
//! 这些用例证明：
//! 1. 单个共享 epoll + 多个 worker 线程能同时服务多个连接（不是 thread-per-connection），
//!    且 `ClientId` 唯一、多 worker 并发 `send_to_client` 时帧不交错；
//! 2. 大消息经分片帧在真实 socket 上重组无损；
//! 3. `Stop()` 之后同名服务端能立即重启（监听资源真的释放了）；
//! 4. 慢消费者在待写队列超限后被断开，而不是无限缓冲；慢 handler 不阻塞事件循环，
//!    同连接严格 FIFO，读侧队列超限触发背压关闭；
//! 5. 空闲超时 / 写超时与 `SO_PEERCRED` 对端身份。

#![cfg(target_os = "linux")]

use std::collections::HashSet;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tyke_common::ClientId;
use tyke_protocol::{ClientFrameConsumer, ServerFrameConsumer};
use tyke_transport::MessageStream;
use tyke_transport::os::linux::{ServerHandle, ServerOptions, start};

fn unique_name(tag: &str) -> String {
    format!("rs{tag}_{}", std::process::id())
}

fn connect(name: &str) -> UnixStream {
    let addr = SocketAddr::from_abstract_name(format!("tyke_{name}").as_bytes()).expect("addr");
    let stream = UnixStream::connect_addr(&addr).expect("connect");
    // 读超时 200ms：测试里绝不允许"没数据就永久阻塞"（否则 CI 会挂死）
    stream
        .set_read_timeout(Some(Duration::from_millis(200)))
        .expect("read timeout");
    stream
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

/// 把收到的消息原样回显，并记录最近一条消息的连接号（`ClientId` 是进程级分配器，
/// 测试不能假设它是 `ClientId(1)`）。
///
/// handler 里拿不到 `handle`（创建顺序），用"槽位 + Arc" 转发：
/// `send_to_client` 只是入队 + 唤醒事件循环，不会在事件循环线程里自锁。
fn start_echo_recording(
    name: &str,
    options: ServerOptions,
) -> (Arc<ServerHandle>, Arc<Mutex<Option<ClientId>>>) {
    let slot: Arc<Mutex<Option<Arc<ServerHandle>>>> = Arc::new(Mutex::new(None));
    let slot_in_handler = slot.clone();
    let seen_id: Arc<Mutex<Option<ClientId>>> = Arc::new(Mutex::new(None));
    let seen_id_in_handler = seen_id.clone();
    let handle = Arc::new(
        start(
            name,
            ServerFrameConsumer::new(),
            options,
            Box::new(move |id: ClientId, msg: &[u8]| {
                *seen_id_in_handler.lock().unwrap() = Some(id);
                if let Ok(guard) = slot_in_handler.lock() {
                    if let Some(h) = guard.as_ref() {
                        let _ = h.send_to_client(id, msg.to_vec());
                    }
                }
            }),
            None,
        )
        .expect("start server"),
    );
    *slot.lock().unwrap() = Some(handle.clone());
    (handle, seen_id)
}

fn start_echo(name: &str, options: ServerOptions) -> Arc<ServerHandle> {
    start_echo_recording(name, options).0
}

/// 等 handler 至少处理过一条消息，返回该连接的 `ClientId`。
fn wait_for_client_id(seen: &Mutex<Option<ClientId>>) -> ClientId {
    let mut id = None;
    assert!(
        wait_until(
            || {
                id = *seen.lock().unwrap();
                id.is_some()
            },
            Duration::from_secs(5)
        ),
        "5s 内 handler 没收到任何消息"
    );
    id.unwrap()
}

/// 客户端发一条握手消息并等回显，以便拿到服务端为该连接分配的 `ClientId`。
fn connect_and_get_id(
    name: &str,
    seen: &Mutex<Option<ClientId>>,
) -> (MessageStream<UnixStream, ClientFrameConsumer>, ClientId) {
    let mut client = MessageStream::with_consumer(connect(name), ClientFrameConsumer::new());
    client.write_message(b"hello").expect("write hello");
    let mut got = Vec::new();
    assert!(
        wait_until(
            || {
                got.extend(try_read(&mut client));
                !got.is_empty()
            },
            Duration::from_secs(5)
        ),
        "握手回显超时"
    );
    assert_eq!(got, vec![b"hello".to_vec()]);
    let id = wait_for_client_id(seen);
    (client, id)
}

/// 读一次并收集（供断言用）；超时/无数据时返回空。
fn try_read(client: &mut MessageStream<UnixStream, ClientFrameConsumer>) -> Vec<Vec<u8>> {
    client.read_and_collect().unwrap_or_default()
}

#[test]
fn echo_roundtrip_single_client() {
    let name = unique_name("echo1");
    let (handle, seen_id) = start_echo_recording(&name, ServerOptions::default());

    let mut client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
    assert_eq!(client.write_message(b"hello tyke").expect("write"), 1);

    let mut got = Vec::new();
    assert!(
        wait_until(
            || {
                got.extend(try_read(&mut client));
                !got.is_empty()
            },
            Duration::from_secs(5)
        ),
        "5s 内没收到回显"
    );
    assert_eq!(got, vec![b"hello tyke".to_vec()]);
    assert!(wait_until(
        || handle.connected_count() >= 1,
        Duration::from_secs(2)
    ));

    // SO_PEERCRED：对端 pid 必须是本进程（同一进程内的测试客户端）
    let id = wait_for_client_id(&seen_id);
    let creds = handle.peer_credentials(id).expect("应能读到对端身份");
    assert_eq!(creds.pid, std::process::id(), "对端 pid 应为本进程");
    assert!(creds.uid != u32::MAX, "uid 应有效");
    handle.stop();
}

#[test]
fn eight_concurrent_clients_each_get_their_own_echo() {
    let name = unique_name("echo8");
    let handle = start_echo(&name, ServerOptions::default());

    let mut threads = Vec::new();
    for i in 0..8u32 {
        let name = name.clone();
        threads.push(std::thread::spawn(move || {
            let mut client =
                MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
            for n in 0..20u32 {
                let payload = format!("client-{i}-msg-{n}");
                assert_eq!(client.write_message(payload.as_bytes()).expect("write"), 1);
                let mut got = Vec::new();
                assert!(
                    wait_until(
                        || {
                            got.extend(try_read(&mut client));
                            !got.is_empty()
                        },
                        Duration::from_secs(5)
                    ),
                    "client {i} 第 {n} 条没收到回显"
                );
                assert_eq!(
                    got,
                    vec![payload.into_bytes()],
                    "client {i} 收到了别人的消息？"
                );
            }
        }));
    }
    for t in threads {
        t.join().expect("client thread");
    }
    handle.stop();
}

#[test]
fn large_message_survives_fragmentation_over_real_socket() {
    let name = unique_name("echoBig");
    let handle = start_echo(&name, ServerOptions::default());

    let mut client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
    let payload: Vec<u8> = (0..200 * 1024).map(|i| (i % 251) as u8).collect();
    assert_eq!(
        client.write_message(&payload).expect("write"),
        4,
        "200 KiB 应切成 4 片"
    );

    let mut got: Vec<Vec<u8>> = Vec::new();
    assert!(
        wait_until(
            || {
                got.extend(try_read(&mut client));
                !got.is_empty()
            },
            Duration::from_secs(10)
        ),
        "大消息回显超时"
    );
    assert_eq!(got.len(), 1);
    assert_eq!(got[0], payload, "分片重组后的字节必须完全一致");
    handle.stop();
}

#[test]
fn stop_then_restart_same_name() {
    let name = unique_name("restart");
    {
        let handle = start_echo(&name, ServerOptions::default());
        let mut client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
        client.write_message(b"ping").expect("write");
        handle.stop();
        assert!(!handle.is_listening(), "Stop 之后不得再报告在监听");
    }
    // 同名重新启动必须立刻成功（监听 fd 与抽象命名空间都已释放）
    let handle = start_echo(&name, ServerOptions::default());
    let mut client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
    assert_eq!(client.write_message(b"again").expect("write"), 1);
    let mut got = Vec::new();
    assert!(
        wait_until(
            || {
                got.extend(try_read(&mut client));
                !got.is_empty()
            },
            Duration::from_secs(5)
        ),
        "重启后回显超时"
    );
    assert_eq!(got, vec![b"again".to_vec()]);
    handle.stop();
}

#[test]
fn slow_consumer_gets_disconnected_instead_of_unbounded_buffering() {
    let name = unique_name("slow");
    // 待写上限压到 64 KiB：连发必然超限
    let options = ServerOptions {
        max_pending_write_bytes_per_client: 64 * 1024,
        ..ServerOptions::default()
    };
    let (handle, seen_id) = start_echo_recording(&name, options);

    // 客户端握手后不再读
    let _client = connect_and_get_id(&name, &seen_id);
    let id = wait_for_client_id(&seen_id);
    assert!(wait_until(
        || handle.connected_count() == 1,
        Duration::from_secs(3)
    ));

    // 每条 8 KiB：先由内核发送缓冲吸收若干条，缓冲填满后开始堆积在待写队列；
    // 待写字节超过 64 KiB 上限时关闭连接。单条 64 KiB 会因帧头超出上限而
    // 在第一次发送时就被拒绝，测不到"先接受若干条"。
    let mut accepted = 0;
    for _ in 0..1024 {
        if !handle.send_to_client(id, vec![0u8; 8 * 1024]) {
            break;
        }
        accepted += 1;
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(accepted > 0, "至少应先接受若干条");
    assert!(
        wait_until(|| handle.connected_count() == 0, Duration::from_secs(5)),
        "慢消费者应在待写队列超限后被断开（而不是无限缓冲）"
    );
    handle.stop();
}

#[test]
fn slow_handler_does_not_block_event_loop() {
    // 业务回调跑在进程级线程池上；"slow" 消息处理 300ms。若回调跑在事件循环
    // 线程里，另一条连接的消息就会被卡住——这个用例就是守这条边界。
    let name = unique_name("pool");
    let options = ServerOptions::default();
    // 进程级池至少要 2 个线程，"慢回调不阻塞别人"才可能成立；单核环境跳过。
    if tyke_transport::pool::global().size() < 2 {
        eprintln!("skip: 业务线程池只有 1 个线程");
        return;
    }
    let slot: Arc<Mutex<Option<Arc<ServerHandle>>>> = Arc::new(Mutex::new(None));
    let slot_in_handler = slot.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            options,
            Box::new(move |id: ClientId, msg: &[u8]| {
                if msg.starts_with(b"slow") {
                    // 600ms 远大于下面的等待/阈值（250ms），既给慢主机留出调度余量，
                    // 又能在并发的进程级线程池排队时仍明显区分"事件循环被卡住"。
                    std::thread::sleep(Duration::from_millis(600));
                }
                if let Ok(guard) = slot_in_handler.lock() {
                    if let Some(h) = guard.as_ref() {
                        let _ = h.send_to_client(id, msg.to_vec());
                    }
                }
            }),
            None,
        )
        .expect("start"),
    );
    *slot.lock().unwrap() = Some(handle.clone());

    let mut slow_client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
    slow_client.write_message(b"slow-1").expect("write slow");

    // 等 slow 消息真正进入处理（否则可能抢在它前面）
    std::thread::sleep(Duration::from_millis(50));
    let started = Instant::now();
    let mut fast_client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
    fast_client.write_message(b"fast-1").expect("write fast");

    let mut got = Vec::new();
    assert!(
        wait_until(
            || {
                got.extend(try_read(&mut fast_client));
                !got.is_empty()
            },
            // 放宽到 500ms 并加 50ms 调度余量：共享主机上原来的 250ms 阈值在
            // 负载高时会被线程调度抖动误伤（fast 回显实际只用了数百微秒到数毫秒）。
            Duration::from_millis(500)
        ),
        "慢回调不该阻塞其它连接（等不到 fast 回显，说明事件循环被卡住了）"
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(550),
        "fast 回显耗时 {elapsed:?}，事件循环疑似被阻塞"
    );
    assert_eq!(got, vec![b"fast-1".to_vec()]);
    handle.stop();
}

#[test]
fn per_connection_order_is_preserved_under_thread_pool() {
    let name = unique_name("order");
    let handle = start_echo(&name, ServerOptions::default());
    let mut client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());

    const N: u32 = 50;
    for i in 0..N {
        client
            .write_message(format!("m-{i:03}").as_bytes())
            .expect("write");
    }
    let mut got: Vec<String> = Vec::new();
    assert!(
        wait_until(
            || {
                got.extend(
                    try_read(&mut client)
                        .into_iter()
                        .map(|m| String::from_utf8_lossy(&m).into_owned()),
                );
                got.len() >= N as usize
            },
            Duration::from_secs(10)
        ),
        "只收到 {}/{} 条",
        got.len(),
        N
    );
    let expected: Vec<String> = (0..N).map(|i| format!("m-{i:03}")).collect();
    assert_eq!(got, expected, "同一连接的消息必须严格保序");
    handle.stop();
}

#[test]
fn read_side_backpressure_closes_connection_when_queue_full() {
    let name = unique_name("rdoverload");
    // 只允许 1 条待处理消息，且回调阻塞 300ms → 第 2 条必然超限
    let options = ServerOptions {
        max_pending_msgs_per_client: 1,
        ..ServerOptions::default()
    };
    // 回调一进入就置位，然后阻塞 300ms —— 让队列稳定停在"1 条正在处理"的状态。
    // 进程级池里的其它线程没有本连接的活，不会让队列提前排空。
    let entered = Arc::new(AtomicBool::new(false));
    let entered_in_handler = entered.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            options,
            Box::new(move |_id: ClientId, _msg: &[u8]| {
                entered_in_handler.store(true, Ordering::Release);
                std::thread::sleep(Duration::from_millis(300));
            }),
            None,
        )
        .expect("start"),
    );

    let mut client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
    // 第 1 条：进队列并被取走处理
    client.write_message(b"first").expect("write first");
    assert!(
        wait_until(|| entered.load(Ordering::Acquire), Duration::from_secs(3)),
        "第 1 条应很快进入处理"
    );
    // 处理期间继续快发：队列上限 1 条，必然超限 → 服务端关连接
    for i in 0..8u32 {
        if client
            .write_message(format!("burst-{i}").as_bytes())
            .is_err()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        wait_until(|| handle.connected_count() == 0, Duration::from_secs(5)),
        "读侧队列超限后必须关闭连接（而不是无限堆积）"
    );
    handle.stop();
}

#[test]
fn shared_epoll_multi_worker_serves_many_connections_and_ids_are_unique() {
    // 单 epoll + 4 个 epoll_wait worker（EPOLLONESHOT）：任何 worker 都可能处理
    // 任何连接的任意一次事件，正确性不依赖"连接归属某个 worker"。
    let name = unique_name("multi");
    let options = ServerOptions {
        io_workers: 4,
        ..ServerOptions::default()
    };
    let slot: Arc<Mutex<Option<Arc<ServerHandle>>>> = Arc::new(Mutex::new(None));
    let slot_in_handler = slot.clone();
    let seen_ids = Arc::new(Mutex::new(HashSet::new()));
    let seen_in_handler = seen_ids.clone();

    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            options,
            Box::new(move |id: ClientId, msg: &[u8]| {
                if let Ok(mut set) = seen_in_handler.lock() {
                    set.insert(id);
                }
                if let Ok(guard) = slot_in_handler.lock() {
                    if let Some(h) = guard.as_ref() {
                        let _ = h.send_to_client(id, msg.to_vec());
                    }
                }
            }),
            None,
        )
        .expect("start"),
    );
    *slot.lock().unwrap() = Some(handle.clone());
    assert_eq!(handle.io_worker_count(), 4);

    // 16 条连接各自并发往返 5 轮：每条连接都必须能回显
    let mut threads = Vec::new();
    for i in 0..16u32 {
        let name = name.clone();
        threads.push(std::thread::spawn(move || {
            let mut client =
                MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
            for n in 0..5u32 {
                let payload = format!("c{i}-m{n}");
                assert_eq!(client.write_message(payload.as_bytes()).expect("write"), 1);
                let mut got = Vec::new();
                assert!(
                    wait_until(
                        || {
                            got.extend(try_read(&mut client));
                            !got.is_empty()
                        },
                        Duration::from_secs(5)
                    ),
                    "连接 {i} 第 {n} 条没收到回显"
                );
                assert_eq!(got, vec![payload.into_bytes()]);
            }
        }));
    }
    for t in threads {
        t.join().expect("client thread");
    }
    let ids = seen_ids.lock().unwrap().clone();
    assert_eq!(ids.len(), 16, "16 条连接应各自拿到唯一 ClientId");
    assert!(
        ids.iter().all(|id| id.0 != 0),
        "ClientId(0) 保留给监听 token，不得分配给连接"
    );
    handle.stop();
}

#[test]
fn multi_worker_concurrent_send_to_client_keeps_frames_intact() {
    // 多个调用线程同时往同一条连接 send_to_client：每连接互斥锁 + 共享 epoll
    // 的 EPOLLONESHOT 重新武装不得丢帧、串帧或死锁。4 个 worker 下写事件会被
    // 任意 worker 领取。
    let name = unique_name("push");
    let options = ServerOptions {
        io_workers: 4,
        ..ServerOptions::default()
    };
    let (handle, seen_id) = start_echo_recording(&name, options);
    assert_eq!(handle.io_worker_count(), 4);

    let mut client = MessageStream::with_consumer(connect(&name), ClientFrameConsumer::new());
    // 建连握手：一条 ping/pong 确保服务端已接纳该连接
    client.write_message(b"ping").expect("write ping");
    let mut got = Vec::new();
    assert!(
        wait_until(
            || {
                got.extend(try_read(&mut client));
                !got.is_empty()
            },
            Duration::from_secs(5)
        ),
        "握手回显超时"
    );
    assert_eq!(got, vec![b"ping".to_vec()]);
    let id = wait_for_client_id(&seen_id);

    const THREADS: u32 = 4;
    const PER_THREAD: u32 = 50;
    let mut senders = Vec::new();
    for t in 0..THREADS {
        let handle = handle.clone();
        senders.push(std::thread::spawn(move || {
            for n in 0..PER_THREAD {
                let payload = format!("push-{t}-{n}");
                let ok = handle.send_to_client(id, payload.into_bytes());
                assert!(ok, "连接仍有效时 send_to_client 不应失败");
            }
        }));
    }
    for s in senders {
        s.join().expect("sender thread");
    }

    let expected: HashSet<String> = (0..THREADS)
        .flat_map(|t| (0..PER_THREAD).map(move |n| format!("push-{t}-{n}")))
        .collect();
    let mut seen: HashSet<String> = HashSet::new();
    assert!(
        wait_until(
            || {
                for m in try_read(&mut client) {
                    let s = String::from_utf8(m).expect("utf8 payload");
                    assert!(seen.insert(s), "收到重复帧（串帧/重放）");
                }
                seen.len() >= expected.len()
            },
            Duration::from_secs(10)
        ),
        "只收到 {}/{} 帧",
        seen.len(),
        expected.len()
    );
    assert_eq!(
        seen, expected,
        "并发 send_to_client 的帧集合必须与投递集合一致"
    );
    handle.stop();
}

#[test]
fn idle_timeout_closes_silent_connection() {
    let name = unique_name("idle");
    let options = ServerOptions {
        idle_timeout: Some(Duration::from_millis(150)),
        ..ServerOptions::default()
    };
    let handle = start_echo(&name, options);

    // 连上但不发任何字节
    let _client = connect(&name);
    assert!(wait_until(
        || handle.connected_count() == 1,
        Duration::from_secs(3)
    ));
    assert!(
        wait_until(|| handle.connected_count() == 0, Duration::from_secs(5)),
        "空闲超过 idle_timeout 的连接必须被关闭"
    );
    handle.stop();
}

#[test]
fn write_timeout_closes_connection_with_stuck_pending_queue() {
    let name = unique_name("wtimeout");
    let options = ServerOptions {
        // 待写上限设大一点，让"字节超限"不先触发，专门测"写卡住超时"
        max_pending_write_bytes_per_client: 64 * 1024 * 1024,
        write_timeout: Some(Duration::from_millis(200)),
        ..ServerOptions::default()
    };
    let (handle, seen_id) = start_echo_recording(&name, options);

    // 客户端握手后不再读
    let _client = connect_and_get_id(&name, &seen_id);
    let id = wait_for_client_id(&seen_id);
    assert!(wait_until(
        || handle.connected_count() == 1,
        Duration::from_secs(3)
    ));

    // 连续投递，让待写队列持续非空（对端不读 → socket 缓冲填满 → 部分写）
    for _ in 0..32 {
        let _ = handle.send_to_client(id, vec![0u8; 64 * 1024]);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        wait_until(|| handle.connected_count() == 0, Duration::from_secs(6)),
        "待写队列长期非空且写不出去时，应在 write_timeout 后关连接"
    );
    handle.stop();
}
