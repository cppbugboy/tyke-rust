# tyke-rust 架构说明

本文记录**已定稿的设计决策**与**已知工具链问题**。协议本身的权威定义仍是
仓库根目录的 `PROTOCOL.md`，本文件不重复协议细节。

---

## 1. 分层（与 C++/Go 同构，单向依赖）

```
tyke-common    跨层词汇：ClientId / ConsumeResult / 协议上限 / 两套错误码 / MessageType
     ▲
tyke-protocol  字节 ↔ 逻辑消息：28B 头、元数据 JSON、帧、分片、批量
     ▲
tyke-transport 纯字节 I/O：epoll(Linux) / IOCP(Windows) / AF_UNIX / 命名管道
     ▲
tyke-core      业务语义：framework / router / filter / pubsub / stub
```

规则（由 `tyke-cpp/tests/arch_guard.py` 做三方一致性检查）：

- `protocol` 只依赖 `common`，**不认识** socket、线程、路由 —— 因此可被离线工具
  （日志重放、跨语言对拍）单独使用；
- `transport` 不解析协议：帧边界、分片重组、批量原子性全部经
  `common::FrameConsumer` 交给 `protocol`（与 C++ 改造后的结构一致）；
- `core` 的纯逻辑部分（协议语义、路由、过滤器、订阅）不认识传输层；只有
  `core::net`（`Client` / `Server` / `AsyncClient`）把 `tyke_transport::os` 的
  `ClientStream` / `ServerHandle` / `ServerOptions` 当作字节通道使用——传输层
  不因此认识 core。

**为什么先做 protocol**：它是纯字节逻辑，零 I/O，可以立刻和 C++/Go 的 golden
向量做三方对拍；等 wire 一致被证明之后，再动 epoll/IOCP 才有意义。

## 2. 并发模型（已定：事件循环，对齐 C++）

- **不引入 tokio / mio**。理由：tyke 在 Windows 上必须支持 Unix 域套接字与命名
  管道，mio 两者都不支持（`mio::net` 的 Unix 类型只在 `cfg(unix)`；命名管道不可能，
  AFD 只对 socket 有效）。也就是说 mio 对 Windows 侧节省为 0，却会让两个平台使用
  两套不同的模型（readiness vs completion），公共事件循环代码无法共享。
- **Linux**：`epoll_create1` / `epoll_ctl` / `epoll_wait` + `eventfd` 唤醒 +
  非阻塞 `accept4`/`recv`/`send` + `getsockopt(SO_PEERCRED)`。
- **Windows**：`CreateIoCompletionPort` / `GetQueuedCompletionStatus` +
  `WSARecv`/`WSASend`/`AcceptEx`/`ConnectEx` + 命名管道（overlapped
  `ReadFile`/`WriteFile`）+ `CancelIoEx`。
- **Linux / Windows 同构**：单 epoll（或单 IOCP）+ 多 worker 线程 + 共享连接表 +
  进程级单调不复用的 `ClientId`。Linux 用 `EPOLLONESHOT`，每次事件处理后按需重新武装
  （`EPOLL_CTL_ADD`/`MOD`）；每连接一把互斥锁保护读/写/武装状态，与 C++
  `ServerImplLinux` 逐项对齐。`ClientId` 直接作为 `epoll_event.data.u64` 令牌，
  不存裸指针，查表时顺便规避了 fd 复用与 UAF。
- **必须照搬的 C++ 细节**（否则行为不等价）：
  1. 写队列字节账本 + 超限踢慢消费者（不无限缓冲）；
  2. Windows `OVERLAPPED` 生命周期：`CancelIoEx` 之后完成包仍会到达，
     上下文在完成包被取出前不得释放（C++ 的 `orphaned_` 表要原样移植）；
  3. 读循环的"半帧跨超时保留"（`raw_recv_buf` 不能因一次读超时被丢弃）。

## 2.1 当前进度

| 阶段 | 内容 | 状态 |
|---|---|---|
| phase 1 | `common`（词汇/契约）+ `protocol`（头/元数据/帧/分片/批量/消息）+ `transport::MessageStream`（阻塞读写 + 分片；真实 AF_UNIX 往返 6 个测试） | ✅ 完成 |
| phase 2 | `transport::os::linux`：epoll 事件循环（单 worker）+ 非阻塞 accept/recv/send + 待写队列字节账本 + `SO_PEERCRED`；真实 socket 集成测试 5 个（回显/8 并发/200 KiB 分片/重启/慢消费者） | ✅ 完成 |
| phase 3 | 业务派发队列 + 线程池（每连接有界队列 + draining 保序 + 读侧背压） | ✅ 完成 |
| phase 3b | 多 worker（单 epoll 共享 + `EPOLLONESHOT` + 共享连接表 + 每连接互斥锁，与 C++ 同构）+ 空闲/写超时；集成测试 12 个 | ✅ 完成 |
| phase 4 | **Windows 传输后端**：单 IOCP + 完成包驱动 accept/读写（`AcceptEx`/`ConnectEx`/`WSARecv`/`WSASend`），AF_UNIX 为主、命名管道回退；`ServerOptions`/`ServerHandle` 与 Linux 同形；真实 Windows 集成测试 10 个（AF_UNIX 6 + 强制管道 4） | ✅ 完成 |
| phase 5a | `tyke-core` 最小版：`Request`/`Response`（元数据含未知键透传）、精确+分组路由、`Client`（同步请求-响应 / 即发即弃）、`Server`；Rust↔Rust 6 个集成测试 | ✅ 完成 |
| phase 5b | **core 层跨语言**：Rust `core_client` → C++ `tyke_server` / Go `examples/server`，接入 `run_all.py --only rust-cross` | ✅ 完成 |
| phase 5c-1 | **Rust echo_server/echo_client 接入 cross 矩阵**：C++/Go ↔ Rust 双向各 2 项（长连接 + 大消息），共 8 项 | ✅ 完成 |
| phase 5c-2a | **过滤器链**（请求前置可拒绝 / 响应后置逆序）+ **pubsub**（subscribe/unsubscribe/publish/event、按连接归属回收、投递失败即懒清理）；10 个 core 集成测试（4 个新增） | ✅ 完成 |
| phase 5c-2b | stub/Future（回调、Future、超时清理）+ 指标快照（请求/拒绝/发布/事件/连接数） | ✅ 完成 |
| phase 5c-3 | **core 语义对齐 C++/Go**：listener 模型（异步响应与事件拨号到 `async_uuid`）、5/6/7/8 回包类型、`meta.timeout` 由定时器执行、`ContentError`/`VersionIncompatible`/`Overloaded` 回包、发布不回包、元数据 `extras` 保留 JSON 原值 + `timestamp` | ✅ 完成 |

多 worker 的关键设计（与 C++ 对齐）：一个 epoll fd 被 `io_workers` 个线程共享，
全部调用 `epoll_wait`；listener、wakeup eventfd 与每个客户端 fd 都注册
`EPOLLONESHOT`（listener 与客户端），任一 worker 取到事件后处理完再统一
`arm_fd` 重新武装。`epoll_event.data.u64` 存 `ClientId`（`0`=listener，
`u64::MAX`=wakeup），连接表 `RwLock<HashMap<ClientId, Arc<ConnCtx>>>` 全局共享；
每连接 `Mutex<ConnInner>` 保护 fd 读写状态与 `armed`/`need_write_arm` 标志，
`SendToClient` 从任意线程查表、加锁、入队并按需武装写事件。事件顺序为
读 → 写 → 断开（与 C++ `HandleClientEvent` 一致）。

## 3. 依赖策略（vendor，14 个包）

`vendor/` 目录随源码分发，`.cargo/config.toml` 指向它，`[net] offline = true`。
包清单与原因见 `tyke-rust/tools/rust-vendor/README.md`（生成脚本也放在那里）。要点：

- 真正使用的 9 个：`serde`(家族 6)、`libc`、`windows-sys`、`windows-link`；
- 另有 5 个（`serde_derive`/`proc-macro2`/`quote`/`syn`/`unicode-ident`）会被
  vendor 但**永不编译**：`serde_core 1.0.230` 用 `target = "cfg(any())"` 声明了它们，
  而 Cargo 解析时不评估 cfg；
- **不开 `serde` 的 `derive`**：元数据是"动态 map + 未知键透传"，`serde_json::Value` 足够。

## 4. 跨语言一致性：两个已知差异（不是 bug，但影响字节级对拍）

1. **JSON 的 HTML 转义**：Go 的 `encoding/json` 默认把 `<`/`>`/`&` 转成
   `\u003c`/`\u003e`/`\u0026`；C++（nlohmann）与 Rust（serde_json）不转。
   三方**语义等价**，但字节不同 → 对拍必须比较"解析后的值"。
2. **浮点格式化**：Go 把 `float64(1.0)` 写成 `1`，nlohmann/serde_json 写成 `1.0`。
   当前 `timeout` 是 `u64` 所以安全，但用户自定义 header 允许 `float64`
   （`common/common_json.go` 的 `JsonValue` 约束）→ 建议把 `float` 从元数据契约里移除。

这两个差异说明：多一门语言的真实成本不在写代码，而在**三方语义对齐**。

## 4.1 Linux 后端实现要点（phase 2/3/3b）

- **监听地址**：抽象命名空间 `@tyke_<name>`（`SocketAddrExt::from_abstract_name` +
  `UnixListener::bind_addr`，std 支持，无需手写 `libc::bind`）；不落盘、不残留 `.sock`。
- **唤醒**：`eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC | EFD_SEMAPHORE)` 注册到同一
  epoll。`EFD_SEMAPHORE` 让每次 `read` 只减 1，`stop()` 写 N 次即可唤醒全部 N 个
  worker（普通 eventfd 一次清零，只能唤醒一个）。
- **非阻塞 I/O**：`accept4(O_NONBLOCK|O_CLOEXEC)`（Linux 上与 `SOCK_NONBLOCK|SOCK_CLOEXEC`
  同值）、`recv`/`send(MSG_NOSIGNAL)`，
  遇 `EAGAIN` 等 `EPOLLIN/EPOLLOUT`，**绝不阻塞事件循环**。
- **背压**：每连接待写队列 + 字节账本；超 `max_pending_write_bytes_per_client`
  直接关该连接（与 C++/Go 一致）；部分写用 `write_off` 续写。
- **对端身份**：`getsockopt(SO_PEERCRED)`，通过 `ServerHandle::peer_credentials(id)`
  拉取（等价于 C++ 的 credentials 回调）。
- **fd 枯竭（EMFILE/ENFILE）**：启动时预留一个 `/dev/null` fd；accept 撞到 fd 枯竭时
  先关预留 fd 腾出名额，accept 并立即关掉一条积压连接，再重开预留 fd，避免监听 fd
  永久挂在就绪队列却 accept 不出来。仍枯竭则通过进程级线程池 100ms 后延迟重新 arm
  监听 fd（`listen_rearm_pending` 防任务堆积），与 C++ `AcceptLoop` 一致。
- **优雅停止**：CAS `stopped` 置位、`running = false` → 向 eventfd 写 worker 数量次
  唤醒全部 worker 并 join → 释放 handler/overload 回调 → 对所有连接 `EPOLL_CTL_DEL`
  + `shutdown(SHUT_RDWR)` 并丢弃排队条目 → 关闭 listen/epoll/wakeup/预留 fd；`Stop` 之后
  同名服务端可立即重启（测试 `stop_then_restart_same_name` 守着这条）。
- **连接表**：`RwLock<HashMap<ClientId, Arc<ConnCtx>>>`，`ClientId` 是进程级单调递增
  不复用的序号（与 Windows 后端一致）；关闭时先从表移除（写锁），
  再在每连接锁下 `EPOLL_CTL_DEL` 并关 fd。
  对端关闭时**已完整收到的消息仍会交付**，只丢弃半条帧与未入队字节（C++
  `DropPartial()` 同款语义：`async_uuid` 监听器用"写一条就关"的短连接投递，
  若在关闭时清空队列，异步响应与事件会整批丢失）。为让对端能读到最后一笔回包，
  关闭前会把接收缓冲读空（上限 256 KiB），避免带未读数据关 socket 触发 RST。
  只有服务端自身 `stop()` 才清空排队条目（线程池即将停摆，C++ `Clear()` 同款）。
- **业务回调位置（phase 3）**：绝不在事件循环线程执行。消息先进**每连接有界队列**，
  再投递给线程池；队列条数/字节超限 → 关连接（读侧背压）。
  保序靠"每连接同一时刻只有一个 drain 任务"（`draining` 标志），跨连接并行。
  测试 `slow_handler_does_not_block_event_loop` 守着这条边界。
- **线程池**：`transport::pool`，`Mutex<VecDeque>` + `Condvar`，任务 panic 不会
  带走工作线程（`catch_unwind`），避免"偶发卡死"。**全进程只有一个池**
  （`pool::global()`，对应 C++ `GetGlobalThreadPool()` / Go `GetCoroutinePoolInstance()`），
  大小默认 CPU 核数，宿主可在启动前用 `pool::set_thread_count(n)` 指定；不随服务端
  `stop()` 销毁。`ServerOptions::io_workers` 只决定每个服务端的 epoll 循环线程数，
  与业务线程无关——若每个服务端实例各建一个池，线程数会变成 `服务端数 × 池大小`。
- **超时（phase 3b）**：`idle_timeout`（默认 30s，与 C++ `kIpcDefaultIdleTimeoutMs` 一致）
  与 `write_timeout`（默认 10s，与 Go 的 `SetWriteDeadline` 同目的）。实现为 worker 0
  在每轮 `epoll_wait`（超时 50ms）后做一次 O(连接数) 扫描，其余 worker 无限期阻塞；
  C++ 用分层时间轮完成同样语义，O(连接数) 扫描是当前的简化实现。

## 4.2 core 层（phase 5a/5b/5c-3）

- **`Request`/`Response`**：元数据字段与 C++/Go 同名（`module`/`route`/`msg_uuid`/
  `async_uuid`/`content_type`/`timeout`/`topic`/`timestamp`；响应 `status`/`reason`/…），
  **未知键原样保留**（`extras: BTreeMap<String, serde_json::Value>`，数字/布尔/数组/
  对象不做字符串化）。`timestamp` 只在**发送时**刷新（UTC ISO-8601 毫秒），与
  C++/Go 一致。
- **路由**：精确匹配 + `add_grouped(prefix, suffix)`（与 C++/Go 的
  `AddRouteHandler` 语义一致）；未命中回 `StatusCode::RouteError`。
- **listener 模型（phase 5c-3）**：`async_uuid` 是**监听服务名**，不是发起请求的
  那条连接。服务端对 2/3/4 类请求、以及事件，都**新建一条连接拨号到
  `@tyke_<async_uuid>`** 写一条消息后关闭（与 C++ `Response::SendAsync()` / Go 同构）。
  因此客户端要收异步响应或事件，必须在本进程起一个 `Server`：
  `let listener = Server::start(name, Router::new(), opts)?;` 然后用
  `listener.async_client(target).call_future(..)` / `call_callback(..)`，事件则用
  `listener.handlers().subscribe_event(topic, ..)`。响应/事件到达监听器后由
  `handle_raw` 分派：6 类 → 响应路由（再兜底存根）、7/8 类 → 存根、12 类 → 事件处理器。
- **`Client`**：同步请求-响应（等 `msg_uuid` **精确匹配**的响应；本地等待上限同时
  写进请求元数据的缺省 `timeout`，与 C++/Go `Send(addr, response, timeout_ms)` 一致）、
  `send_async`（2 类，即发即弃）、`subscribe`/`unsubscribe`（9/10 类同步 ACK）、
  `publish`（11 类，**不等回包**——C++/Go 服务端都不回）。
- **`Server`**：`ServerFrameConsumer` → 解码 `Message` → 1/9/10/11/12 分别走
  请求 / 订阅 / 发布 / 事件；回包类型由 `MessageType::reply_type()` 决定
  （1→5、2→6、3→7、4→8）；1 类沿原连接回包，2/3/4 类拨号到 `async_uuid`。
- **请求超时**：每条 1–4 类请求在 `TimerService`（单线程 + 最小堆）上挂一个任务，
  到点以 CAS 抢占"已回包"标记并回 `StatusCode::Timeout`（reason `timeout`）。
  处理器结果返回时再 CAS：失败说明已超时回包，结果丢弃（对齐 C++/Go 的
  `IsSent()` 守卫）。同步处理器本身无法被打断——超时只保证**对端及时拿到回包**。
  超时回包不跑响应过滤器（C++/Go 同）。
- **入站校验**：`content_type` 不在 `""`/`text`/`json`/`binary` 白名单 → 回
  `ContentError`；协议版本不匹配 → 尽力解析元数据后回 `VersionIncompatible(10)`
  （而不是静默丢帧）；读侧队列超限 → 传输层调 core 的过载钩子回 `Overloaded(11)`
  （仅同步请求），随后写空即关闭连接。
- **发布订阅**：订阅键是订阅方的 `async_uuid`；`Publish` **不回包**；事件按订阅者
  拨号投递，失败即懒退订。订阅请求先 `mark_owner_closed`——订阅走的是短命控制连接，
  连接断开时订阅转进程级而不是随连接回收（C++/Go 的 `MarkOwnerClosed` 同款）。
- **跨语言验证（5b/5c-1/5c-3）**：
  - core 层：`run_all.py --only rust-cross` 对 C++ `tyke_server` 与 Go
    `examples/server` 各跑 5 项——`-mode sync`（`/api/demo/echo`）、
    `async`/`callback`/`future`（`/api/demo/async`，Rust 侧同时起本地监听器）
    与 `pubsub`（topic `/demo/orders`），共 10 项全绿。
  - ipc 层：`crates/transport/examples/{echo_server,echo_client}` 已接入
    `run_all.py` 的 cross 套件，**C++/Go ↔ Rust 双向各 2 项共 8 项全绿**
    （长连接 20 条 + 大消息 7 种尺寸 1B…1MiB，含跨 64KiB 分片边界与 1MiB 上限）。
  - 两个平台都可运行：Linux 走抽象命名空间，Windows 走 AF_UNIX 套接字文件或
    命名管道，`run_all.py` 的 cross 套件在两者上都实际执行。

## 5. 构建目录位置（Windows 本机）

`cargo clippy` / `cargo doc` / `rustfmt` 在本机把 `target/` 放在项目树里时会报：

```
error[E0786]: found invalid metadata files for crate `serde_json`
stream did not contain valid UTF-8 / invalid utf-8 at byte 0
```

原因不在 cargo 或 rustfmt，而在本机 `D:\code_space\tyke` 目录树的 NTFS 目录项：
构建产物写完后，目录项里记录的大小比实际文件内容大（实测 `stat` 报 974486 字节、
实际可读 970390 字节）。`rustc` 只按需读取元数据，能正常工作；`rustdoc`、
`clippy-driver`、`rustfmt` 按 `stat` 大小整读，于是判定文件损坏。把同一批产物
`delete` + 重写目录项即刻恢复正常，直到该目录再次被构建写入。

规避（已验证）：把构建目录放到项目树之外。

```bash
CARGO_TARGET_DIR=/c/Users/<user>/AppData/Local/Temp/tyke-target \
  cargo clippy --offline --workspace --all-targets
```

- clippy 零告警，`cargo fmt --all -- --check` 无差异；四个 crate 均设了
  `[lib] doctest = false`（文档里也没有可运行的代码示例），因此 `cargo test` 不受影响；
- 待本机目录项问题排查清楚后可去掉该环境变量。

## 6. 测试策略

- `tyke-common` / `tyke-protocol`：`cargo test`（纯单元测试，零 I/O，毫秒级）；
- 协议层对拍：把 C++/Go 产生的字节喂给 Rust 解码、把 Rust 产生的字节喂给两者解码
  （**比较解析后的值**，见 §4）；
- 传输层：`run_all.py --only rust`（`cargo test`）与 `--only cross` / `--only rust-cross`
  覆盖两个平台；Linux 另有 `linux_echo` / `linux_core` 集成用例；
- 三方一致性：`tyke-cpp/tests/arch_guard.py` 检查三套实现的
  协议上限、`StatusCode`、`MessageType`、`InternalErrorCode`、
  crate/include 依赖方向、`unsafe` 范围与"单进程单线程池"约束。
- Rust 静态门禁：`run_all.py --only rust-lint` 跑 `cargo clippy --workspace --all-targets -D warnings`
  与 `cargo fmt --all -- --check`。`[workspace.lints.clippy]` 里
  `undocumented_unsafe_blocks = "deny"`：每个 `unsafe` 块与 `unsafe impl` 前必须有
  `// SAFETY: <理由>` 注释，否则 clippy 报错（全部 127 处 `unsafe` 块与 6 处
  `unsafe impl` 均已注释）。
- Rust 内存安全：`run_all.py --only rust-san` 以
  `RUSTC_BOOTSTRAP=1 RUSTFLAGS="-Zsanitizer=address" cargo test --workspace --offline`
  在 ASan（含泄漏检测）下跑全部 cargo 测试；**Miri** 用 `cargo miri test -p tyke-common -p tyke-protocol`
  跑零 I/O 的两个纯 Rust crate，环境没有安装 miri 组件时该步骤明确跳过（离线环境无法 `rustup component add miri`）。


---

## 7. Windows 后端实现要点（phase 4）

代码在 `crates/transport/src/os/windows.rs`，对外形状与 Linux 完全一致
（`start` / `ServerOptions` / `ServerHandle` / `ClientStream`），另一端只是把
`epoll` 换成 IOCP、把"就绪即读写"换成"完成包即结果"。

### 7.1 传输选择

- **AF_UNIX 优先**（Win10 1803+），不可用时回退命名管道。判定与 C++ 同款：
  环境变量 `TYKE_DISABLE_AFUNIX`（非空即禁用）→ 真实 `bind` + `listen` 一个
  `%TEMP%/tyke_probe_<pid>.sock` 探测，结果缓存在进程级；测试可用
  `set_af_unix_enabled(false)` 强制走管道（进程级开关，因此管道用例单独成
  测试二进制，避免与 AF_UNIX 用例并行时互相翻转）。
- **AF_UNIX 路径**：套接字文件 `%TEMP%/tyke_<name>.sock`（正斜杠）。Rust std 的
  `std::os::windows::net` 仍不稳定，因此直接用 WinSock：`WSASocketW(AF_UNIX)` +
  `bind`/`listen`/`AcceptEx`/`ConnectEx`。`sun_path` 长度按
  `offsetof(sun_path) + strlen + 1`；客户端 `ConnectEx` 前必须做**只含 family
  的匿名绑定**；成功后 `SO_UPDATE_CONNECT_CONTEXT`，accept 侧
  `SO_UPDATE_ACCEPT_CONTEXT`——缺任一步收发都会失败。
- **命名管道路径**：`\\.\pipe\<name>`，`PIPE_UNLIMITED_INSTANCES`（255），按需
  补齐空闲实例；每个实例 `FILE_FLAG_OVERLAPPED` + `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`，
  `ConnectNamedPipe` 返回 `ERROR_PIPE_CONNECTED` 时手动投一个完成包。字节模式，
  帧边界由 tyke 协议提供。对端 pid 用 `GetNamedPipeClientProcessId` / AF_UNIX 用
  `SIO_AF_UNIX_GETPEERPID`。

### 7.2 完成包的不对称（最容易写错的一处）

- **AF_UNIX 套接字永不设 `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`**：即使 `WSARecv`/
  `WSASend` 同步完成，IOCP 也**一定**入队完成包。因此这类句柄上"同步成功"必须
  当作已排队处理，**不能再手动投递**，否则会双投。
- **命名管道设了 SKIP**：同步成功时内核**不投**完成包，必须由代码手动
  `PostQueuedCompletionStatus`；`ERROR_MORE_DATA` 同样要手动投。两处逻辑分别收敛
  在 `post_read` / `start_write` 一个入口，其他代码不关心差异。

### 7.3 `OVERLAPPED` 生命周期

`OVERLAPPED` 与读写缓冲都由 `Arc<ConnCtx>` 持有：在完成包被 `GetQueuedCompletionStatus`
取出（按 `OVERLAPPED` 地址从 `pending` 表删去）之前，二者不得释放。`close_conn`
只做 `CancelIoEx` + 状态标记，不释放内存；`CancelIoEx` 之后完成包仍会到达，
那时 `pending` 里已无条目，直接丢弃即可。`stop()` 按预算（5s）排空 `pending`，
仍不回包的条目移入 `orphans`（进程内泄漏几个结构体，换绝不 use-after-free）。

**`pending` 不是配额**：在途读、在途写、accept 都登记在里面，长度随连接数与负载
变化。`listen_backlog` 只约束在途 `AcceptEx`，由独立的 `accepts_inflight` 计数
（对齐 C++ 的 `accepts_` 表）。若把 `pending.len()` 当 accept 配额，已建立连接的
读写会长期占满它，监听端就补不进 accept，可接纳连接数被 `listen_backlog` 卡死。

### 7.4 `stop()` 的顺序

1. CAS `stopped`，置 `running = false`；
2. `CancelIoEx` 所有 accept **再**关 listener（先取消后关，完成包才有据可依）；
3. 关闭全部连接并丢弃排队消息；
4. `PostQueuedCompletionStatus` 唤醒每个 IOCP 线程（空 `OVERLAPPED` + key 0 即唤醒包），
   然后 join；
5. 排空 `pending`、释放 handler/overload 回调、清空队列与 creds、`CloseHandle(iocp)`、
   删除 `.sock` 文件。

`stop()` 幂等（CAS 守卫），`ServerHandle` 的 `Drop` 也走同一路径。

### 7.5 客户端

`ClientStream` 是**阻塞 + 事件等待**模型：每次读/写 `ResetEvent` + 栈上
`OVERLAPPED.hEvent` + `WaitForSingleObject`（读写超时以原子量存毫秒，
`set_read_timeout`/`set_write_timeout` 因此只需 `&self`）。超时先 `CancelIoEx`
再 `GetOverlappedResult(..., TRUE)` **收割**这条操作，保证返回后栈上 `OVERLAPPED`
不再被内核改写，然后返回 `WouldBlock`。连接建立：AF_UNIX 走 `ConnectEx`（5s 上限），
命名管道 `WaitNamedPipeW` + `CreateFileW`，`ERROR_PIPE_BUSY` 退避重试。

### 7.6 与 Linux 后端的差异

- **一个进程级 IOCP 被所有 worker 共享**，连接不绑定线程（完成包谁取到谁处理），
  `ClientId` 是进程级单调不复用的序号；这与 Linux 的"单 epoll + 多 worker +
  `EPOLLONESHOT`"在结构上同构，差别只在
  readiness（epoll 就绪事件、需重新武装）与 completion（IOCP 完成包、需重新投递
  I/O）的语义。
- 读写状态、每连接队列、超时清扫、过载钩子、背压都复用 `crate::dispatch` 与相同的
  `ServerOptions` 语义，两个平台的行为差异只在上面这些内核细节里。
- **过载回包后的关闭（AF_UNIX）**：回包写完只 `shutdown(SD_SEND)` 让回包与 FIN 送达，
  接收方向保持开启并继续排空对端写入，直到对端关闭（读完成 `EOF`/错误）或超过
  `LINGER_CLOSE_TIMEOUT`（1s）才 `closesocket`。带未读数据直接关闭套接字会对对端发
  RST，把对端收包缓冲里刚送达的回包一起丢掉。命名管道没有这一语义，仍直接关闭。

### 7.7 验证

- `crates/transport/tests/windows_echo.rs`（AF_UNIX 6 项：回显 1B…1MiB、50 条短连接、
  8×20 并发、accept 容量与已建立连接数无关、并发建连下 `max_connections` 不被突破、
  停止幂等且清理 `.sock`）；
- `crates/transport/tests/windows_pipe.rs`（强制管道 4 项，同上矩阵）；
- `crates/core/tests/windows_core.rs`（17 项，覆盖同步/分组路由/5–8 类回包/版本与内容
  校验/超时/发布订阅/Future 与回调/过载/过滤器）；
- `crates/transport/tests/linux_echo.rs` 与 `linux_core.rs` 在 Windows 上为空壳，
  Linux 上照旧运行。


---

## 8. phase 5c-2a / 5c-3：过滤器、pubsub 与 listener 投递的落地细节

- **过滤器链**：拆成 `RequestFilter`（可返回 `Verdict::Reject(status, reason)` 短路）
  与 `ResponseFilter`（**逆序**执行，洋葱模型）。C++/Go 用一个 `next()` 回调同时
  表达"前后各做一半"，Rust 用两个 trait 达到同样效果且不把控制流交给过滤器。
- **pubsub 契约**（与 C++/Go 对齐）：
  - 订阅者身份是元数据里的 `async_uuid`（字符串，不是连接号）；
  - `Subscribe(9)` / `Unsubscribe(10)` 携带 `topic` + `async_uuid`，ACK 沿控制
    连接以 5 类返回；
  - `Publish(11)` 携带 `topic`，**不回包**；服务端向每个订阅者**拨号**推 `Event(12)`，
    事件带 `async_uuid`（订阅者）、`topic`、`route`、`module` 与发布内容的
    `content_type`；事件**不带发布者的 `msg_uuid`**（C++/Go 的 event 也不带）。
  - 投递失败（监听器已死）→ **立即摘除该订阅**（C++/Go 同款懒清理，避免依赖断开回调）；
  - 退订后若 topic 变空则回收 topic 键，避免名字无界增长。
  - 订阅请求先 `mark_owner_closed(client_id)`：订阅进程通常用一条短命控制连接
    发完就关，若不标记，连接断开时订阅会被当成"随连接回收"而立刻清掉，表现为
    "subscribe 成功、publish 成功、订阅端永远收不到"。标记后断开时订阅转进程级，
    由发布路径的懒清理兜底。
- **未做**：`unsubscribe_owner`（整批回收某连接订阅）已实现且有单测，但传输后端
  不暴露 disconnect 回调，因此生产路径上不会调用；进程级订阅靠懒清理回收。

### 已知待优化

- `tyke-core` 集成测试里直接读裸流（`ClientStream`）的辅助函数 `read_until` 在无数据
  时按 100ms 读超时轮询（`linux_core.rs` / `windows_core.rs` 共享同一模式）。属测试
  效率问题，不影响正确性；可改为"事件到达即返回"（用 `select` 或 `poll`）。
