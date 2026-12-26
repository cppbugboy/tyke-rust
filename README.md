# tyke-rust — 本地进程间通信（IPC）框架

Tyke 是一个**同一台机器上多进程之间**的 IPC 框架。协议由三份独立实现共同遵守：
`tyke-cpp`（C++17）、`tyke-go`（Go 1.24）与本仓库 `tyke-rust`，三者可跨语言互通。

- **Linux**：Unix 域**抽象**命名空间套接字（`@tyke_<name>`，不落盘）+ `epoll` 事件循环。
- **Windows**：**AF_UNIX**（Win10 1803+），不可用时回退**命名管道**；`IOCP` 完成包驱动。
- **协议**：`[28B 头][JSON 元数据][二进制内容]`，小端序；超 64 KB 自动分片，另支持批量帧。
  **权威定义是 [`../PROTOCOL.md`](../PROTOCOL.md)**（仓库根目录，三实现共有）。
- **业务层**：同步请求-响应、即发即弃、回调、Future、请求存根、
  泛型路由 + 过滤器链。

---

## 1. 组成

```
tyke-common    跨层词汇：ClientId / ConsumeResult / 协议上限 / 错误码 / MessageType
tyke-protocol  字节 ↔ 逻辑消息：28B 头、元数据 JSON、帧、分片、批量
tyke-transport 纯字节 I/O：epoll(Linux) / IOCP(Windows) / AF_UNIX / 命名管道
tyke-core      业务语义：framework / router / filter / stub
```

单向依赖，`protocol` 不认识 socket，`transport` 不解析协议。设计决策与不变量见
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

## 2. 构建与测试

源码包可**完全离线**构建：`vendor/`（14 个 crate）、隐藏目录 `.cargo/config.toml`
（`vendored-sources` + `offline = true`）、`Cargo.lock` 与 `LICENSE` 均随源码树分发，
`package-source.py` 会在打包前逐项校验 `Cargo.lock` 与 `vendor/*/.cargo-checksum.json`
的包校验和及文件 sha256。

```bash
# 在空 CARGO_HOME、干净 target 下验证（Windows / Linux 均已实测）
CARGO_HOME=<空目录> cargo build --offline --workspace --all-targets --locked
CARGO_HOME=<空目录> cargo test  --offline --workspace --all-targets --locked

# 日常开发（沿用本机 CARGO_HOME 也可）
cargo build --offline
cargo test  --offline

# 重新打源码包（校验 lock/vendor 后生成 tar.gz，保留隐藏目录与 Cargo.lock）
python tools/rust-vendor/package-source.py --out ../tyke-rust-source.tar.gz

# 更新 vendor（需能访问 crates.io / 内网 index 的机器；见 tools/rust-vendor/README.md）
./tools/rust-vendor/generate-vendor.sh ./tools/rust-vendor/out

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

### 2.1 独立内部调用方（离线、path 依赖）

解包 `tyke-rust-source.tar.gz` 后，调用方工程无需访问网络，也不需要安装任何
crate 缓存：在调用方的 `Cargo.toml` 里把 `tyke-core` / `tyke-transport` 指向解包
目录下的 crate，并让 cargo 用包内的 `vendor/` 目录解析依赖（示例见 §3 最小示例）：

```toml
# 调用方 Cargo.toml
[dependencies]
tyke-core = { path = "<解包目录>/tyke-rust/crates/core" }
tyke-transport = { path = "<解包目录>/tyke-rust/crates/transport" }
```

```toml
# 调用方 .cargo/config.toml（路径可写相对调用方或绝对路径，Windows 用正斜杠）
[source.crates-io]
replace-with = "vendored-sources"

[source.vendored-sources]
directory = "<解包目录>/tyke-rust/vendor"

[net]
offline = true
```

然后在调用方工程执行 `CARGO_HOME=<空目录> cargo build --offline` 即可编译；
调用方自己的 `Cargo.lock` 由 cargo 从 vendor 目录离线解析生成（版本锁定仍以解包
目录里的 `Cargo.lock` 为准）。解包目录必须保留隐藏的 `.cargo/config.toml` 与
`Cargo.lock`，否则离线构建会尝试访问 crates.io。

依赖全部 vendored 在 `vendor/`（约 29.6 MB 源码，随源码分发），`.cargo/config.toml` 指向它并
`offline = true`，构建不需要联网。工具链：edition 2024，workspace `rust-version = "1.85"`。

**最低 Rust 版本（MSRV 1.85）说明**：
- workspace 与所有 crate 声明 `rust-version = "1.85"`；
- `vendor/windows-sys`、`vendor/windows-link` 的 `rust-version = "1.85"`（Linux 不编译这两个 crate，但 lockfile 固定其版本）；
- 其余 vendored crate 的 `rust-version` 均 ≤ 1.71（`serde*`/`syn`/`quote`/`proc-macro2`/`unicode-ident`/`zmij`/`itoa` 为 1.71，`libc` 1.65，`memchr` 1.61）；
- 本机与远端验证机只有 Rust 1.100.1（Windows 与 Linux 均为 `rustc 1.100.1 (2026-11-25)`），
  **没有安装 1.85 工具链，且离线环境无法用 rustup 下载**，因此"在 1.85 上实际运行
  `cargo build/test`"这一验证项为 **blocked（未执行）**，不是通过；代码侧只做到静态声明与
  vendored crate 元数据核对。当前内部工具链 1.100.1 上全部 workspace 测试与 `--locked --offline` 已验证通过。

集成测试按平台分文件：`linux_core.rs` / `linux_echo.rs`（Linux 后端）与
`windows_core.rs` / `windows_echo.rs` / `windows_pipe.rs`（Windows 后端），
在各自平台之外 `#![cfg]` 掉，因此 `cargo test` 在两个平台都能直接跑。

跨语言对拍由 `tyke-cpp/tests/run_all.py` 编排（`--only rust` / `--only cross` /
`--only rust-cross`），Rust 侧提供以下示例入口（`echo_server`/`echo_client`/`core_client`/
`wire_runner` 由 `run_all.py` 驱动，`core_echo` 是独立的最小业务示例）：

```bash
cargo run --example echo_server -- -addr <name>      # 原始字节回显服务端（需先启动)
cargo run --example echo_client -- -addr <name>      # 回显客户端（需先启动 echo_server）
cargo run --example core_client -- -addr <name> -mode sync|async|callback|future
cargo run --example core_echo                        # 最小业务端到端示例（起服务端 + 同步请求）
cargo run --example wire_runner  -- decode --hex <HEX>   # 字节级对拍 runner
cargo run --example fuzz_smoke                           # 确定性定长 fuzz 冒烟（默认 2048 输入）
```

**Windows 传输强制**：示例支持 `-transport auto|afunix|pipe`（`pipe` 调用
`tyke_transport::os::set_af_unix_enabled(false)` 强制命名管道，`afunix` 在
`af_unix_available()` 为假时报错退出 2），启动时打印 `[echo_server|echo_client] transport=...`
（`AF_UNIX (IOCP)` / `named pipe (IOCP)`；Linux 为 `unix domain socket (epoll)`）。
`fuzz_smoke` / `echo_*` 由 `run_all.py` 的 `fuzz-smoke` / `matrix` / `win-afunix` /
`win-pipe` / `perf-baseline` 套件驱动；`echo_client` 的 long 模式固定 20 条（无 `-count`）。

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
  单次 drain 连续处理至多 `DRAIN_QUANTUM_MSGS`（16 条）或 `DRAIN_QUANTUM_BYTES`
  （256 KiB）就把剩余条目重新排到线程池队尾，让出 worker（跨连接公平性，FIFO 不变）。
- `ServerOptions::io_workers` 只决定事件循环线程数，与业务线程数无关。

### 4.1 容量预算（服务端级 / 进程级，v1.8）

在每连接限额之外提供两道跨连接阀门（`limit == 0` 表示不限制，保持既有部署行为）：

| 配置 / API | 含义 |
|---|---|
| `ServerOptions::max_pending_bytes` | 服务端级待派发字节上限（默认 0） |
| `ServerOptions::max_pending_write_bytes` | 服务端级待写字节上限（默认 0） |
| `budget::set_process_budget(limit)` | 进程级待派发 + 待写字节上限（全进程共享单例，默认 0） |
| `budget::process_budget_snapshot()` | 进程级计数器快照（`limit/used/high_water/rejected`） |
| `ServerHandle::budget_snapshot()` / `Server::budget_snapshot()` | 本服务端派发/写计数器快照（`ServerBudgetSnapshot`） |
| `ServerHandle::set_connection_exempt(id, bool)` / `Server::set_connection_exempt(id, bool)` | 运行期切换某连接的豁免标志（逃生路径：跳过服务端/进程预算，仍受每连接限额） |
| `pool::set_queue_limit(max_queue)` | 全局业务线程池队列上限（默认 4096） |

计费与释放：待派发在入队时按逻辑消息字节原子占用，出队交付/清空/拒绝回滚时归还；
待写在 `SendToClient` 入队时按整条逻辑消息帧字节原子占用，按实际发送字节归还，
连接关闭归还剩余 `reserved`。写侧先查每连接 `max_pending_write_bytes_per_client`
（超限回 `Overloaded` `"write queue full: <id>"` 并关连接），再查服务端级
（`"server write budget exhausted: <id>"`）与进程级（`"process write budget exhausted: <id>"`），
后两者只回 `Overloaded` 不关连接。读侧每连接/服务端/进程任一预算拒绝都回 `Overloaded`
并按后端优雅关闭（命名管道直接断开，不保证回包送达）。过载回包不占跨连接写预算。

线程池拒绝投递时，`draining` 复位并回滚本次调度账务，条目与其已保留额度原样保留；
后续入队或全局池每完成一个任务时的 `wake_deferred()`（以及 Linux epoll / Windows
IOCP 超时分支）会重新尝试投递，不引入轮询线程或 worker 内无限等待。停机（`stop()`）
清空队列并归还全部剩余额度。测试入口：`cargo test -p tyke-transport --test budget_e2e`
与 `cargo test -p tyke-transport dispatch::tests`。预算矩阵见根目录 `PROTOCOL.md` §8.1。

## 5. 已知限制

- 仅支持 Linux 与 Windows；其他平台可以编译，但启动服务端会返回"不支持"。
- 本机工具链的 rustdoc 读不了新 build-dir 布局下的 rlib，因此各 crate 设了
  `doctest = false`（见 `docs/ARCHITECTURE.md` §5「构建目录位置（Windows 本机）」）。
- 元数据里不要放 `float`：Go 的 JSON 把 `1.0` 写成 `1`，与 nlohmann/serde_json
  字节不同（语义等价，见 `docs/ARCHITECTURE.md` §4）。

## 6. 许可与相关文档

MIT，见 [LICENSE](LICENSE)（源码包随附）。协议与版本关系见仓库根
[`../PROTOCOL.md`](../PROTOCOL.md)、[`../docs/PROTOCOL-SDK-VERSIONS.md`](../docs/PROTOCOL-SDK-VERSIONS.md)、
[`../docs/PROTOCOL-COMPAT-PROCESS.md`](../docs/PROTOCOL-COMPAT-PROCESS.md)。
