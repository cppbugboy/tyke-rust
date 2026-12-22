//! Windows AF_UNIX 传输后端的端到端测试。
//!
//! 服务端起在本进程（真实 IOCP 线程），客户端用阻塞式 [`ClientStream`]；
//! 断言的是"逻辑消息经帧层往返逐字节一致"，与 Linux 的 `linux_echo.rs` 同一语义。
//! 命名管道路径见 `windows_pipe.rs`（传输选择是进程级的，两条路径各自独占一个
//! 测试目标才能并行运行）。
#![cfg(target_os = "windows")]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tyke_common::ClientId;
use tyke_protocol::{ClientFrameConsumer, ServerFrameConsumer};
use tyke_transport::MessageStream;
use tyke_transport::os::af_unix_available;
use tyke_transport::os::windows::{ClientStream, ServerHandle, ServerOptions, start};

static CASE: AtomicU32 = AtomicU32::new(0);

fn unique_name(prefix: &str) -> String {
    let n = CASE.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}_{}_{}", std::process::id(), n)
}

/// 启动一个回显服务端：把收到的逻辑消息原样发回同一条连接。
fn start_echo(name: &str) -> Arc<ServerHandle> {
    start_echo_with(name, ServerOptions::default())
}

fn start_echo_with(name: &str, options: ServerOptions) -> Arc<ServerHandle> {
    let slot: Arc<Mutex<Option<Arc<ServerHandle>>>> = Arc::new(Mutex::new(None));
    let slot_in_handler = slot.clone();
    let handle = start(
        name,
        ServerFrameConsumer::new(),
        options,
        Box::new(move |id: ClientId, msg: &[u8]| {
            if let Ok(guard) = slot_in_handler.lock() {
                if let Some(server) = guard.as_ref() {
                    let _ = server.send_to_client(id, msg.to_vec());
                }
            }
        }),
        None,
    )
    .unwrap_or_else(|e| panic!("start('{name}') failed: {e}"));
    let handle = Arc::new(handle);
    *slot.lock().unwrap() = Some(handle.clone());
    handle
}

type RawStream = MessageStream<ClientStream, ClientFrameConsumer>;

fn connect(name: &str) -> RawStream {
    let stream = ClientStream::connect(name).unwrap_or_else(|e| panic!("connect('{name}'): {e}"));
    stream
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    MessageStream::with_consumer(stream, ClientFrameConsumer::new())
}

/// 发一条消息并收齐回显。
fn roundtrip(stream: &mut RawStream, payload: &[u8], timeout: Duration) -> Vec<u8> {
    stream.write_message(payload).expect("write_message");
    let deadline = Instant::now() + timeout;
    let mut got: Vec<u8> = Vec::new();
    while got.len() < payload.len() {
        assert!(
            Instant::now() < deadline,
            "回显超时：已收 {} / {}",
            got.len(),
            payload.len()
        );
        match stream.read_and_collect() {
            Ok(messages) => {
                for m in messages {
                    got.extend_from_slice(&m);
                }
            }
            Err(tyke_transport::TransportError::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(e) => panic!("读回显失败：{e}"),
        }
    }
    got
}

fn echo_roundtrip_sized(size: usize) {
    let name = unique_name("echo");
    let server = start_echo(&name);
    let mut stream = connect(&name);
    let payload: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    assert_eq!(
        roundtrip(&mut stream, &payload, Duration::from_secs(20)),
        payload
    );
    assert_eq!(server.connected_count(), 1);
    server.stop();
}

#[test]
fn af_unix_echo_roundtrip() {
    if !af_unix_available() {
        eprintln!("skip: 本机不支持 AF_UNIX");
        return;
    }
    for size in [1, 1024, 65535, 65536, 65537, 262_144, 1_048_576] {
        echo_roundtrip_sized(size);
    }
}

#[test]
fn short_lived_connections() {
    if !af_unix_available() {
        eprintln!("skip: 本机不支持 AF_UNIX");
        return;
    }
    let name = unique_name("churn");
    let server = start_echo(&name);
    for i in 0..50 {
        let mut stream = connect(&name);
        let payload = format!("short-{i:03}");
        assert_eq!(
            roundtrip(&mut stream, payload.as_bytes(), Duration::from_secs(5)),
            payload.as_bytes()
        );
    }
    server.stop();
}

#[test]
fn concurrent_connections_af_unix() {
    if !af_unix_available() {
        eprintln!("skip: 本机不支持 AF_UNIX");
        return;
    }
    let name = unique_name("concurrent");
    let server = start_echo(&name);
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let name = name.clone();
            std::thread::spawn(move || {
                let mut stream = connect(&name);
                for i in 0..20 {
                    let payload = format!("t{t}-m{i}");
                    assert_eq!(
                        roundtrip(&mut stream, payload.as_bytes(), Duration::from_secs(10)),
                        payload.as_bytes()
                    );
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    server.stop();
}

#[test]
fn accept_capacity_independent_of_connections() {
    if !af_unix_available() {
        eprintln!("skip: 本机不支持 AF_UNIX");
        return;
    }
    // `listen_backlog` 只约束在途 accept，不随已建立连接数增长：backlog 压到 4，
    // 同时保持 16 条连接存活，全部都能建连并回显。
    let name = unique_name("capacity");
    let server = start_echo_with(
        &name,
        ServerOptions {
            listen_backlog: 4,
            max_connections: 64,
            ..ServerOptions::default()
        },
    );
    let mut streams: Vec<RawStream> = Vec::new();
    for i in 0..16 {
        let mut stream = connect(&name);
        let payload = format!("conn-{i:02}");
        assert_eq!(
            roundtrip(&mut stream, payload.as_bytes(), Duration::from_secs(5)),
            payload.as_bytes(),
            "第 {i} 条连接（listen_backlog=4）未能完成往返"
        );
        // 保持连接存活：已建立连接的读 OVERLAPPED 始终在途，最能暴露 accept 配额
        // 是否被连接的读写占用。
        streams.push(stream);
    }
    assert_eq!(server.connected_count(), 16);
    server.stop();
}

#[test]
fn max_connections_never_exceeded_under_concurrent_connects() {
    if !af_unix_available() {
        eprintln!("skip: 本机不支持 AF_UNIX");
        return;
    }
    // 准入是"检查 + 占位"的原子操作：并发建立远多于上限的连接时，
    // 成功数必须恰好等于上限，多出来的客户端必须被拒绝（连接被关闭），
    // 而不是把计数顶过头——顶过头会让名额永久泄漏，之后再没有连接能被接纳。
    //
    // io_workers=8：多 worker 会并发处理 accept 完成包，只有"检查 + 占位"是
    // 原子操作时，成功建连数才恰好等于上限；单 worker 下 check-then-act 也
    // 恰好串行，掩盖竞态。
    let name = unique_name("admit");
    let server = start_echo_with(
        &name,
        ServerOptions {
            max_connections: 1,
            listen_backlog: 32,
            io_workers: 8,
            ..ServerOptions::default()
        },
    );

    let barrier = std::sync::Barrier::new(16);
    let accepted = std::sync::atomic::AtomicUsize::new(0);
    let held: Mutex<Vec<RawStream>> = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..16 {
            scope.spawn(|| {
                barrier.wait();
                let Ok(stream) = ClientStream::connect(&name) else {
                    return;
                };
                stream
                    .set_read_timeout(Some(Duration::from_millis(500)))
                    .ok();
                let mut stream = MessageStream::with_consumer(stream, ClientFrameConsumer::new());
                // 被拒绝的连接在服务端关闭后写/读会失败；被接纳的连接能完成往返。
                if stream.write_message(b"ping").is_err() {
                    return;
                }
                let deadline = Instant::now() + Duration::from_secs(3);
                while Instant::now() < deadline {
                    match stream.read_and_collect() {
                        Ok(msgs) if msgs.iter().any(|m| m.as_slice() == b"ping") => {
                            accepted.fetch_add(1, Ordering::Relaxed);
                            // 连接存活到测试结束，名额不提前归还。
                            held.lock().unwrap().push(stream);
                            return;
                        }
                        Ok(_) => {}
                        Err(_) => return,
                    }
                }
            });
        }
    });

    assert_eq!(
        accepted.load(Ordering::Relaxed),
        1,
        "max_connections=1 时必须有且只有 1 条连接被接纳"
    );
    assert_eq!(server.connected_count(), 1);
    drop(held);
    server.stop();
}

#[test]
fn stop_is_idempotent_and_clears_socket_file() {
    if !af_unix_available() {
        eprintln!("skip: 本机不支持 AF_UNIX");
        return;
    }
    let name = unique_name("stopsock");
    let server = start_echo(&name);
    {
        let mut stream = connect(&name);
        assert_eq!(
            roundtrip(&mut stream, b"ping", Duration::from_secs(5)),
            b"ping"
        );
    }
    server.stop();
    server.stop();
    assert!(!server.is_listening());
    // 停止后再连必须失败（套接字文件已删除），而不是连到死地址。
    assert!(ClientStream::connect(&name).is_err());
}
