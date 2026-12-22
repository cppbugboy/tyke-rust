//! 强制命名管道路径的端到端测试。
//!
//! 传输选择是**进程级**的，而同一个测试二进制里的用例并行运行，所以管道用例
//! 独占一个测试目标：本进程所有服务端/客户端都走 `\\.\pipe\<name>`。
#![cfg(target_os = "windows")]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tyke_common::ClientId;
use tyke_protocol::{ClientFrameConsumer, ServerFrameConsumer};
use tyke_transport::MessageStream;
use tyke_transport::os::set_af_unix_enabled;
use tyke_transport::os::windows::{ClientStream, ServerHandle, ServerOptions, start};

static CASE: AtomicU32 = AtomicU32::new(0);

fn unique_name(prefix: &str) -> String {
    let n = CASE.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}_{}_{}", std::process::id(), n)
}

fn start_echo(name: &str) -> Arc<ServerHandle> {
    set_af_unix_enabled(false);
    let slot: Arc<Mutex<Option<Arc<ServerHandle>>>> = Arc::new(Mutex::new(None));
    let slot_in_handler = slot.clone();
    let handle = start(
        name,
        ServerFrameConsumer::new(),
        ServerOptions::default(),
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
    set_af_unix_enabled(false);
    let stream = ClientStream::connect(name).unwrap_or_else(|e| panic!("connect('{name}'): {e}"));
    stream
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    MessageStream::with_consumer(stream, ClientFrameConsumer::new())
}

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

#[test]
fn pipe_echo_roundtrip() {
    for size in [1, 1024, 65535, 65536, 65537, 262_144, 1_048_576] {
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
}

#[test]
fn pipe_short_lived_connections() {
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
fn pipe_concurrent_connections() {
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
fn pipe_stop_is_idempotent() {
    let name = unique_name("stop");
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
    assert!(ClientStream::connect(&name).is_err());
}
