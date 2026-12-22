//! 最小 core 客户端：向指定服务名发请求并打印结果。
//!
//! 用途：**跨语言验收**——让 Rust 的 core 层去和 C++/Go 的核心服务端对话
//! （`run_all.py --only rust-cross`）。
//!
//! ```text
//! core_client -addr <name> -mode sync|async|callback|future|pubsub
//!             -route /api/demo/echo -content hello -timeout-ms 5000
//!             [-listener <name>] [-topic /demo/orders]
//! ```
//!
//! 除 `sync` 外的模式都要在**本进程起一个监听服务**（`-listener`）：异步响应与
//! 事件由服务端拨号到 `@tyke_<listener>` 投递（listener 模型，与 C++/Go 一致）。
//!
//! 退出码：0 = 收到 `status=success` 且内容符合预期；1 = 失败/超时/非成功状态；
//! 2 = 平台不支持。
//!
//! 支持 Linux 与 Windows 两个后端；其他平台仍能编译，运行时直接报"不支持"。

#[cfg(any(target_os = "linux", target_os = "windows"))]
mod platform_impl {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use tyke_common::StatusCode;
    use tyke_core::{Client, Request, Response, Router, Server};
    use tyke_transport::os::ServerOptions;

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

    fn print_response(label: &str, resp: &Response, elapsed: Duration) -> bool {
        let status = StatusCode::from_u8(resp.meta.status as u8);
        println!(
            "[core_client] {label} status={status:?} reason={} content={} elapsed={}ms",
            resp.meta.reason,
            String::from_utf8_lossy(&resp.content),
            elapsed.as_millis()
        );
        resp.meta.status == StatusCode::Success as u32
    }

    fn connect(addr: &str) -> Option<Client> {
        match Client::connect(addr) {
            Ok(c) => Some(c),
            Err(e) => {
                println!("[core_client] connect failed: {e}");
                None
            }
        }
    }

    fn run_sync(addr: &str, route: &str, content: &str, timeout: Duration) -> bool {
        let Some(mut client) = connect(addr) else {
            return false;
        };
        let req = Request::new(route).with_content(content.as_bytes().to_vec());
        let started = Instant::now();
        match client.call(&req, timeout) {
            Ok(resp) => print_response("sync", &resp, started.elapsed()),
            Err(e) => {
                println!("[core_client] sync call failed: {e}");
                false
            }
        }
    }

    /// 即发即弃（2 类）：响应由本进程监听器的**响应路由**接收。
    fn run_async(
        addr: &str,
        route: &str,
        content: &str,
        timeout: Duration,
        listener: &Server,
    ) -> bool {
        let (tx, rx) = mpsc::channel();
        listener.handlers().add_response_route(route, move |resp| {
            let _ = tx.send(resp.content.clone());
        });
        let client = listener.async_client(addr);
        let req = Request::new(route).with_content(content.as_bytes().to_vec());
        let started = Instant::now();
        if let Err(e) = client.send_async(&req) {
            println!("[core_client] async send failed: {e}");
            return false;
        }
        match rx.recv_timeout(timeout) {
            Ok(body) => {
                println!(
                    "[core_client] async response content={} elapsed={}ms",
                    String::from_utf8_lossy(&body),
                    started.elapsed().as_millis()
                );
                std::str::from_utf8(&body).ok() == Some(content)
            }
            Err(_) => {
                println!("[core_client] async: no response within {timeout:?}");
                false
            }
        }
    }

    /// 回调（3 类）：响应到达时在监听器线程上执行回调。
    fn run_callback(
        addr: &str,
        route: &str,
        content: &str,
        timeout: Duration,
        listener: &Server,
    ) -> bool {
        let (tx, rx) = mpsc::channel();
        let client = listener.async_client(addr);
        let req = Request::new(route).with_content(content.as_bytes().to_vec());
        let started = Instant::now();
        if let Err(e) = client.call_callback(&req, timeout, move |result| {
            let _ = tx.send(result);
        }) {
            println!("[core_client] callback send failed: {e}");
            return false;
        }
        match rx.recv_timeout(timeout) {
            Ok(Ok(resp)) => print_response("callback", &resp, started.elapsed()),
            Ok(Err(e)) => {
                println!("[core_client] callback failed: {e}");
                false
            }
            Err(_) => {
                println!("[core_client] callback: no response within {timeout:?}");
                false
            }
        }
    }

    /// Future（4 类）：发出后由调用方决定何时等待。
    fn run_future(
        addr: &str,
        route: &str,
        content: &str,
        timeout: Duration,
        listener: &Server,
    ) -> bool {
        let client = listener.async_client(addr);
        let req = Request::new(route).with_content(content.as_bytes().to_vec());
        let started = Instant::now();
        let future = match client.call_future(&req, timeout) {
            Ok(f) => f,
            Err(e) => {
                println!("[core_client] future send failed: {e}");
                return false;
            }
        };
        match future.get(timeout) {
            Ok(resp) => print_response("future", &resp, started.elapsed()),
            Err(e) => {
                println!("[core_client] future failed: {e}");
                false
            }
        }
    }

    /// 发布/订阅：订阅方是本进程监听器；发布方是短命控制连接。
    fn run_pubsub(
        addr: &str,
        topic: &str,
        content: &str,
        timeout: Duration,
        listener: &Server,
    ) -> bool {
        let (tx, rx) = mpsc::channel();
        listener
            .handlers()
            .subscribe_event(topic, move |topic, event| {
                let _ = tx.send((topic.to_owned(), event.content.clone()));
            });

        let Some(mut control) = connect(addr) else {
            return false;
        };
        let started = Instant::now();
        let mut sub = Request::new("/topic/subscribe");
        sub.meta.topic = topic.to_owned();
        sub.meta.async_uuid = listener.name().to_owned();
        match control.subscribe(&sub, timeout) {
            Ok(ack) if ack.is_success() => {
                println!("[core_client] subscribed topic={topic}");
            }
            Ok(ack) => {
                println!(
                    "[core_client] subscribe rejected: status={} reason={}",
                    ack.meta.status, ack.meta.reason
                );
                return false;
            }
            Err(e) => {
                println!("[core_client] subscribe failed: {e}");
                return false;
            }
        }

        // 发布是即发即弃（服务端不回包）。
        let mut publish = Request::new("/topic/publish");
        publish.meta.topic = topic.to_owned();
        publish.meta.content_type = "text".to_owned();
        publish.content = content.as_bytes().to_vec();
        let Ok(mut publisher) = Client::connect(addr) else {
            println!("[core_client] publish connect failed");
            return false;
        };
        if let Err(e) = publisher.publish(&publish) {
            println!("[core_client] publish failed: {e}");
            return false;
        }

        let got = rx.recv_timeout(timeout);
        let mut ok = match got {
            Ok((got_topic, body)) => {
                println!(
                    "[core_client] event topic={got_topic} content={} elapsed={}ms",
                    String::from_utf8_lossy(&body),
                    started.elapsed().as_millis()
                );
                got_topic == topic && body == content.as_bytes()
            }
            Err(_) => {
                println!("[core_client] pubsub: no event within {timeout:?}");
                false
            }
        };

        let mut unsub = Request::new("/topic/unsubscribe");
        unsub.meta.topic = topic.to_owned();
        unsub.meta.async_uuid = listener.name().to_owned();
        match control.unsubscribe(&unsub, timeout) {
            Ok(ack) if ack.is_success() => println!("[core_client] unsubscribed topic={topic}"),
            Ok(ack) => {
                println!("[core_client] unsubscribe rejected: {}", ack.meta.reason);
                ok = false;
            }
            Err(e) => {
                println!("[core_client] unsubscribe failed: {e}");
                ok = false;
            }
        }
        ok
    }

    pub fn run() -> std::process::ExitCode {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let addr = arg(&args, "-addr", "tyke_demo");
        let mode = arg(&args, "-mode", "sync");
        let route = arg(&args, "-route", "/api/demo/echo");
        let content = arg(&args, "-content", "hello from rust");
        let timeout_ms: u64 = arg(&args, "-timeout-ms", "5000").parse().unwrap_or(5000);
        let timeout = Duration::from_millis(timeout_ms);
        let topic = arg(&args, "-topic", "/demo/orders");
        let listener_name = arg(
            &args,
            "-listener",
            &format!("rust_core_client_{}", std::process::id()),
        );

        let ok = match mode.as_str() {
            "sync" => run_sync(&addr, &route, &content, timeout),
            "async" | "callback" | "future" | "pubsub" => {
                // 收异步响应/事件的前提：本进程有一个监听服务。
                let listener =
                    match Server::start(&listener_name, Router::new(), ServerOptions::default()) {
                        Ok(s) => s,
                        Err(e) => {
                            println!("[core_client] listener start failed: {e}");
                            return std::process::ExitCode::from(1);
                        }
                    };
                let ok = match mode.as_str() {
                    "async" => run_async(&addr, &route, &content, timeout, &listener),
                    "callback" => run_callback(&addr, &route, &content, timeout, &listener),
                    "future" => run_future(&addr, &route, &content, timeout, &listener),
                    _ => run_pubsub(&addr, &topic, &content, timeout, &listener),
                };
                listener.stop();
                ok
            }
            other => {
                println!(
                    "[core_client] unknown -mode '{other}'（sync|async|callback|future|pubsub）"
                );
                false
            }
        };
        if ok {
            std::process::ExitCode::SUCCESS
        } else {
            std::process::ExitCode::from(1)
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
        eprintln!("core_client: 当前支持 Linux 与 Windows 传输后端");
        std::process::ExitCode::from(2)
    }
}
