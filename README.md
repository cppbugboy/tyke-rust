# tyke-rust — 本地进程间通信（IPC）框架

Tyke 是一个**同一台机器上多进程之间**的 IPC 框架。协议由三份独立实现共同遵守：
`tyke-cpp`（C++17）、`tyke-go`（Go 1.24）与本仓库 `tyke-rust`，三者可跨语言互通。

- **Linux**：Unix 域**抽象**命名空间套接字（`@tyke_<name>`，不落盘）+ `epoll` 事件循环。
- **Windows**：**AF_UNIX**（Win10 1803+），不可用时回退**命名管道**；`IOCP` 完成包驱动。
- **协议**：`[28B 头][JSON 元数据][二进制内容]`，小端序；超 64 KB 自动分片，另支持批量帧。
  **权威定义是 [`../PROTOCOL.md`](../PROTOCOL.md)**（仓库根目录，三实现共有）。
- **业务层**：同步请求-响应、即发即弃、回调、Future、发布/订阅、请求存根、
  泛型路由 + 过滤器链。

---

## 1. 组成

```
tyke-common    跨层词汇：ClientId / ConsumeResult / 协议上限 / 错误码 / MessageType
tyke-protocol  字节 ↔ 逻辑消息：28B 头、元数据 JSON、帧、分片、批量
tyke-transport 纯字节 I/O：epoll(Linux) / IOCP(Windows) / AF_UNIX / 命名管道
tyke-core      业务语义：framework / router / filter / pubsub / stub
```

单向依赖，`protocol` 不认识 socket，`transport` 不解析协议。设计决策与不变量见
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

## 2. 构建与测试

```bash
cargo build --offline
cargo test  --offline

# 门禁（本机需把构建目录放到项目树之外，原因见 docs/ARCHITECTURE.md §5）
CARGO_TARGET_DIR=/c/Users/<user>/AppData/Local/Temp/tyke-target \
  cargo clippy --offline --workspace --all-targets -D warnings
cargo fmt --all -- --check
# 经统一驱动器跑（自动处理构建目录 / ASan 运行时 PATH / Miri 探测）
python tyke-cpp/tests/run_all.py --only rust-lint   # clippy + rustfmt
python tyke-cpp/tests/run_all.py --only rust-san    # ASan 下 cargo test（含泄漏检测）+ Miri（可用时）
```

每个 `unsafe` 块与 `unsafe impl` 前必须有 `// SAFETY:` 注释说明成立理由，
`[workspace.lints.clippy]` 的 `undocumented_unsafe_blocks = "deny"` 会拦截漏写的。Miri 不在离线环境里时 `rust-san` 明确跳过该步骤（原因写在输出里）。

依赖全部 vendored 在 `vendor/`（30 MB，随源码分发），`.cargo/config.toml` 指向它并
`offline = true`，构建不需要联网。工具链：rustc 1.85+，edition 2024。

集成测试按平台分文件：`linux_core.rs` / `linux_echo.rs`（Linux 后端）与
`windows_core.rs` / `windows_echo.rs` / `windows_pipe.rs`（Windows 后端），
在各自平台之外 `#![cfg]` 掉，因此 `cargo test` 在两个平台都能直接跑。

跨语言对拍由 `tyke-cpp/tests/run_all.py` 编排（`--only rust` / `--only cross` /
`--only rust-cross`），Rust 侧提供以下示例入口（`echo_server`/`echo_client`/`core_client`/
`wire_runner` 由 `run_all.py` 驱动，`core_echo` 是独立的最小业务示例）：

```bash
cargo run --example echo_server -- -addr <name>      # 原始字节回显服务端
cargo run --example echo_client                      # 回显客户端
cargo run --example core_client -- -addr <name> -mode sync|async|callback|future|pubsub
cargo run --example core_echo                        # 最小业务端到端示例（起服务端 + 同步请求）
cargo run --example wire_runner  -- decode --hex <HEX>   # 字节级对拍 runner
```

## 3. 最小示例

```rust
use std::time::Duration;
use tyke_core::{Client, Request, Response, Router, Server};
use tyke_transport::os::ServerOptions;

fn main() {
    let mut router = Router::new();
    router.add("/api/demo/echo", |req| {
        Response::ok(&req.meta.msg_uuid, req.content.clone())
    });

    let _server = Server::start("demo", router, ServerOptions::default()).unwrap();

    let mut client = Client::connect("demo").unwrap();
    let req = Request::new("/api/demo/echo").with_content(b"hello".to_vec());
    let resp = client.call(&req, Duration::from_secs(5)).unwrap();
    assert_eq!(resp.content, b"hello");
}
```

服务名 `"demo"` 对应地址 `@tyke_demo`（Linux 抽象命名空间）或同名 AF_UNIX socket /
命名管道（Windows）。

## 4. 并发模型

- **事件循环只搬字节**：业务回调绝不在 I/O 线程上执行。
- **业务线程池是进程级单例**：`tyke_transport::pool::global()`，默认大小为 CPU 核数，
  宿主可在启动任何服务端之前用 `pool::set_thread_count(n)` 指定；池大小此后不可变，
  也**不随服务端 `stop()` 销毁**。与 C++ `GetGlobalThreadPool()`、
  Go `GetCoroutinePoolInstance()` 对应。
- **每连接一个有界队列 + `draining` 标志**：同一连接内的消息严格 FIFO，跨连接并行；
  队列触顶时读侧停止读取以形成背压，持续超限则回 `Overloaded` 并断开。
- `ServerOptions::io_workers` 只决定事件循环线程数，与业务线程数无关。

## 5. 已知限制

- 仅支持 Linux 与 Windows；其他平台可以编译，但启动服务端会返回"不支持"。
- 本机工具链的 rustdoc 读不了新 build-dir 布局下的 rlib，因此各 crate 设了
  `doctest = false`（见 `docs/ARCHITECTURE.md` §5「构建目录位置（Windows 本机）」）。
- 元数据里不要放 `float`：Go 的 JSON 把 `1.0` 写成 `1`，与 nlohmann/serde_json
  字节不同（语义等价，见 `docs/ARCHITECTURE.md` §4）。

## 6. 许可

MIT，见 [LICENSE](LICENSE)。
