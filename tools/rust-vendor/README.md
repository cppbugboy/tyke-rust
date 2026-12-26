# tyke-rust 离线依赖（vendor）生成包

目的：在**能上网**的机器上把 tyke-rust 需要的 crate 源码抓下来，生成 `vendor/`，
拷回离线机器后 `cargo build --offline` 全程不访问网络。

**在 Windows 上跑一次就够**：Cargo 解析依赖时**不评估 `cfg`**，`Cargo.lock` 是
平台无关的，而 `cargo vendor` 会把 lockfile 里的每个包都抓下来。所以 Windows 上
vendor 出的目录，Linux 直接用（`.crate` 内是纯源码，与本机平台无关）。
脚本第 3 步会断言 `libc`（Linux）与 `windows-sys`（Windows）**同时**存在。

## 为什么是这 14 个

Rust 侧的设计是 **std + 手写 FFI**（不引 tokio/mio，事件循环自己用 epoll/IOCP 写），
依赖只剩两块：JSON 元数据与平台 API。

### 真正会用到的 9 个

| crate | 用途 |
|---|---|
| `serde`, `serde_core`, `serde_json`, `itoa`, `memchr`, `zmij` | 28B 头之后的 metadata JSON 段编解码 |
| `libc` | Linux：`epoll_*` / `eventfd` / `AF_UNIX` 抽象命名空间 / `SO_PEERCRED` |
| `windows-sys`, `windows-link` | Windows：IOCP / `WSARecv`/`WSASend`/`AcceptEx` / 命名管道 / `CancelIoEx` |

### 会被一起 vendor、但**永不编译**的 5 个

`serde_derive`, `proc-macro2`, `quote`, `syn`, `unicode-ident`

原因：`serde_core 1.0.230` 的清单里有这么一条（从内网索引读到的原值）：

```toml
name = "serde_derive"
req = "=1.0.230"
target = "cfg(any())"      # 恒假，永远不会被编译
optional = false           # 但不是 optional
```

Cargo 解析时**不评估 cfg**，所以它照样进 `Cargo.lock`，`cargo vendor` 就照样下载。
多占约 4–5 MB 源码（`syn` 最大），对离线构建无害。想省掉只能把 serde 降到
`serde_core` 拆分之前的老版本（≈1.0.210），不值得——新版才有 `zmij`（`serde_json 1.0.157`
用它替代了 `ryu`，所以 vendor 里**没有 ryu**）。

### 刻意不用的

- `serde` 的 `derive` feature → 元数据是"动态 map + 未知键透传"，`serde_json::Value` 足够；
- `tokio` / `mio` / `async-std` → 要的是**同步事件循环**，Windows 侧要与 C++ 一样直接用
  IOCP 的 completion 语义（mio 会把它包成 readiness，多一层语义且藏掉 `CancelIoEx` 的真实规则）；
- `log` / `uuid` / `rand` → 日志自己写；UUID 读 `/dev/urandom` / `BCryptGenRandom`。

## 用法

### Windows（PowerShell）

```powershell
cd rust-vendor
.\generate-vendor.ps1 -Out .\out
```

### Linux / macOS / WSL / Git-Bash

```bash
cd rust-vendor
./generate-vendor.sh ./out
```

脚本做的事（6 步，任一步失败立即停）：

1. 检查 `rustc >= 1.85`（`windows-sys 0.101` 的 MSRV）；
2. `cargo generate-lockfile` → 打印精确解析结果；
3. `cargo vendor --locked vendor` → 断言 9 个关键包在，并打印实际 vendor 数量（期望 14）；
4. 组装交付目录（`vendor/` + `.cargo/config.toml` + `Cargo.lock` + 清单）；
5. 用**全新的 `CARGO_HOME`** + `--offline` 编译并运行冒烟程序，证明这套 vendor 在没有
   缓存、没有网络时真能用：
   - JSON：`timeout` 按 u64 解、未知 header 原样保留、不写 `\u003c` 这类 HTML 转义；
   - Linux（`#[cfg(unix)]`）：`epoll_create1/ctl/wait` + `eventfd` + 抽象命名空间 `bind` + `ucred`/`SO_PEERCRED`；
   - Windows（`#[cfg(windows)]`）：`CreateIoCompletionPort` + `GetQueuedCompletionStatus`
     （零超时语义）+ 命名管道 / Winsock 符号；
6. 打包 `out/tyke-rust-vendor.tar.gz` + `VENDOR-MANIFEST.txt`。

> 注意：第 5 步只验证**当前平台**那一段。在 Windows 上跑就只有 windows 段被编译；
> Linux 段会在拿到 vendor 后、在 Linux 上 `cargo build --offline` 时验证（这部分由我补验）。

## 产物

```
out/
├── tyke-rust-vendor.tar.gz     ← 只需要把这个拷回来
├── vendor/                     （tar 里已包含，14 个包）
├── .cargo/config.toml          （tar 里已包含）
├── Cargo.lock                  （tar 里已包含，版本锁定）
├── deps-probe-Cargo.toml
├── deps-probe-src/             （冒烟程序源码，供核对）
└── VENDOR-MANIFEST.txt         （rustc/cargo 版本 + 包清单）
```

## 拷回离线机器后

```bash
mkdir -p tyke-rust && tar xzf tyke-rust-vendor.tar.gz -C tyke-rust
cd tyke-rust
cargo build --offline          # 走 .cargo/config.toml 里的 vendored-sources
```

两点：

1. **`Cargo.lock` 必须一起带回来**——它锁定了 vendor 里的精确版本；
2. workspace 建好后，只要依赖声明与 `deps-probe/Cargo.toml` 一致，cargo 能从
   vendor 目录**离线解析**出新 lock，不需要再联网。

### 打包完整源码包（含 vendor / 隐藏 .cargo / Cargo.lock）

```bash
python package-source.py --source . --out ../tyke-rust-source.tar.gz
```

该脚本先校验 `Cargo.lock` 与 `vendor/*/.cargo-checksum.json`（包校验和 + 每个文件
sha256），确认包含全部 crates/docs/tools 及隐藏 `.cargo/config.toml`、`Cargo.lock`、
`LICENSE`，再生成 POSIX tar.gz；解包后可执行：

```bash
CARGO_HOME=<空目录> cargo build --offline --workspace --all-targets --locked
CARGO_HOME=<空目录> cargo test  --offline --workspace --all-targets --locked
```

### vendor 更新记录（本工作区）

- 更新命令：`bash tyke-rust/tools/rust-vendor/generate-vendor.sh /tmp/vendor-out`
- 结果（Windows，2026-12-22）：**blocked / 失败 (exit 101)**——当前环境无法解析
  `index.crates.io`（`Could not resolve host: index.crates.io`），且内网 Nexus sparse
  index 不提供 `.crate` 下载；`cargo generate-lockfile` 失败，未生成新的 `out/`。
- 因此本次交付沿用仓库中已有的 14 个 vendored crate（`package-source.py` 校验通过），
  未更新 vendor 内容；需要在可访问上游 registry 的机器上执行上述命令后重新打包。

## 版本说明

- 直接依赖全部用 `=` 钉死（见 `deps-probe/Cargo.toml`）；
- 全部 crate 的 MSRV ≤ 1.85，我们的工具链是 1.100.1（Windows 与 Linux 已对齐同版本）。
