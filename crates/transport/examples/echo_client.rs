//! ipc 层回显客户端（与 C++ `tyke_echo_client` / Go `examples/echo_client` 对齐）。
//!
//! ```text
//! echo_client -addr <name> -mode long|short|large
//! ```

#[cfg(any(target_os = "linux", target_os = "windows"))]
mod platform_impl {
    use std::time::{Duration, Instant};

    use tyke_protocol::ClientFrameConsumer;
    use tyke_transport::MessageStream;
    use tyke_transport::os::ClientStream;

    type Client = MessageStream<ClientStream, ClientFrameConsumer>;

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

    fn connect(addr: &str) -> Result<Client, String> {
        let stream = ClientStream::connect(addr).map_err(|e| format!("connect: {e}"))?;
        stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .map_err(|e| format!("read timeout: {e}"))?;
        Ok(MessageStream::with_consumer(
            stream,
            ClientFrameConsumer::new(),
        ))
    }

    /// 发一条并校验回显逐字节一致。
    fn roundtrip(client: &mut Client, payload: &[u8], timeout: Duration) -> Result<(), String> {
        client
            .write_message(payload)
            .map_err(|e| format!("write: {e}"))?;
        let deadline = Instant::now() + timeout;
        let mut got: Vec<u8> = Vec::new();
        while Instant::now() < deadline && got.len() < payload.len() {
            match client.read_and_collect() {
                Ok(messages) => {
                    for m in messages {
                        got.extend_from_slice(&m);
                    }
                }
                Err(tyke_transport::TransportError::Io(e))
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(e) => return Err(format!("read: {e}")),
            }
        }
        if got.len() != payload.len() {
            return Err(format!("回显长度不符：{} != {}", got.len(), payload.len()));
        }
        if got != payload {
            return Err("回显内容不符".to_owned());
        }
        Ok(())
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
        let mode = arg(&args, "-mode", "long");
        let transport = arg(&args, "-transport", "auto");
        if let Err(e) = select_transport(&transport) {
            eprintln!("[echo_client] transport: {e}");
            return std::process::ExitCode::from(2);
        }
        println!("[echo_client] transport={}", transport_name());

        let result = match mode.as_str() {
            "long" => mode_long(&addr),
            "short" => mode_short(&addr),
            "large" => mode_large(&addr),
            other => Err(format!("未知 mode: {other}")),
        };
        match result {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(e) => {
                println!("[{mode}] failed: {e}");
                std::process::ExitCode::from(1)
            }
        }
    }

    fn mode_long(addr: &str) -> Result<(), String> {
        const N: usize = 20;
        println!("[long] one connection, {N} messages");
        let mut client = connect(addr)?;
        let mut ok = 0;
        for i in 0..N {
            let payload = format!("long-message-{i:03}");
            roundtrip(&mut client, payload.as_bytes(), Duration::from_secs(5))?;
            ok += 1;
        }
        println!("[long] verified {ok}/{N}");
        Ok(())
    }

    fn mode_short(addr: &str) -> Result<(), String> {
        const N: usize = 20;
        println!("[short] one connection per message, {N} messages");
        let mut ok = 0;
        for i in 0..N {
            let payload = format!("short-message-{i:03}");
            let mut client = connect(addr)?;
            roundtrip(&mut client, payload.as_bytes(), Duration::from_secs(5))?;
            ok += 1;
        }
        println!("[short] verified {ok}/{N}");
        Ok(())
    }

    fn mode_large(addr: &str) -> Result<(), String> {
        const SIZES: [usize; 7] = [1, 1024, 65535, 65536, 65537, 262144, 1048576];
        let mut ok = 0;
        for size in SIZES {
            let payload: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            println!("[large] size={size} ...");
            let mut client = connect(addr)?;
            roundtrip(&mut client, &payload, Duration::from_secs(20))?;
            println!("[large] size={size} ok");
            ok += 1;
        }
        println!("[large] verified {ok}/{}", SIZES.len());
        Ok(())
    }
}

fn main() -> std::process::ExitCode {
    #[cfg(any(target_os = "linux", target_os = "windows"))]
    {
        platform_impl::run()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        eprintln!("echo_client: 当前支持 Linux 与 Windows 传输后端");
        std::process::ExitCode::from(2)
    }
}
