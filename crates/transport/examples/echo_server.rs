//! ipc 层回显服务端（与 C++ `tyke_echo_server` / Go `examples/echo_server` 对齐）。
//!
//! 语义是**原始字节回显**：收到一条逻辑消息就把这段字节原样发回，不做协议解码，
//! 因此可以与 C++/Go 的 echo_client 互通。
//!
//! ```text
//! echo_server -addr <name>
//! ```

#[cfg(any(target_os = "linux", target_os = "windows"))]
mod platform_impl {
    use std::sync::{Arc, Mutex};

    use tyke_common::ClientId;
    use tyke_protocol::ServerFrameConsumer;
    use tyke_transport::os::{ServerHandle, ServerOptions, start};

    fn arg(args: &[String], name: &str, default: &str) -> String {
        let mut it = args.iter();
        while let Some(a) = it.next() {
            if a == name {
                if let Some(v) = it.next() {
                    return v.clone();
                }
            }
        }
        default.to_owned()
    }

    #[cfg(target_os = "windows")]
    fn select_transport(choice: &str) -> Result<(), String> {
        match choice {
            "auto" | "" => Ok(()),
            "pipe" => {
                tyke_transport::os::set_af_unix_enabled(false);
                Ok(())
            }
            "afunix" => {
                if tyke_transport::os::af_unix_available() {
                    Ok(())
                } else {
                    Err("AF_UNIX 不可用，无法使用 -transport afunix".to_owned())
                }
            }
            other => Err(format!("未知 transport {other}（期望 auto|afunix|pipe）")),
        }
    }

    #[cfg(target_os = "linux")]
    fn select_transport(choice: &str) -> Result<(), String> {
        match choice {
            "auto" | "afunix" | "" => Ok(()),
            "pipe" => Err("Windows 命名管道仅在 Windows 可用".to_owned()),
            other => Err(format!("未知 transport {other}（期望 auto|afunix|pipe）")),
        }
    }

    fn transport_name() -> &'static str {
        #[cfg(target_os = "windows")]
        {
            if tyke_transport::os::af_unix_available() {
                "AF_UNIX (IOCP)"
            } else {
                "named pipe (IOCP)"
            }
        }
        #[cfg(target_os = "linux")]
        {
            "unix domain socket (epoll)"
        }
    }

    pub fn run() -> std::process::ExitCode {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let addr = arg(&args, "-addr", "tyke_demo_echo");
        let transport = arg(&args, "-transport", "auto");
        if let Err(e) = select_transport(&transport) {
            eprintln!("[echo_server] transport: {e}");
            return std::process::ExitCode::from(2);
        }
        println!("[echo_server] transport={}", transport_name());

        let slot: Arc<Mutex<Option<Arc<ServerHandle>>>> = Arc::new(Mutex::new(None));
        let slot_in_handler = slot.clone();
        let handle = match start(
            &addr,
            ServerFrameConsumer::new(),
            ServerOptions::default(),
            Box::new(move |id: ClientId, msg: &[u8]| {
                println!("[echo_server] from id={} size={}", id.0, msg.len());
                if let Ok(guard) = slot_in_handler.lock() {
                    if let Some(server) = guard.as_ref() {
                        let _ = server.send_to_client(id, msg.to_vec());
                    }
                }
            }),
            None,
        ) {
            Ok(h) => Arc::new(h),
            Err(e) => {
                eprintln!("[echo_server] start failed: {e}");
                return std::process::ExitCode::from(1);
            }
        };
        *slot.lock().unwrap() = Some(handle.clone());
        println!(
            "[echo_server] listening on {addr} (io_workers={})",
            handle.io_worker_count()
        );
        loop {
            std::thread::sleep(std::time::Duration::from_secs(3600));
        }
    }
}

fn main() -> std::process::ExitCode {
    #[cfg(any(target_os = "linux", target_os = "windows"))]
    {
        platform_impl::run()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        eprintln!("echo_server: 当前支持 Linux 与 Windows 传输后端");
        std::process::ExitCode::from(2)
    }
}
