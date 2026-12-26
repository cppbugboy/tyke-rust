//! Windows IOCP 后端：AF_UNIX（文件路径套接字）或命名管道。
//!
//! ## 结构
//!
//! ```text
//!  listening socket / N 个管道实例 ──完成包──▶ 一个 IOCP ──▶ io_workers 个线程
//!                                                   │
//!                                      连接上下文（读 OVERLAPPED + 写 OVERLAPPED）
//!                                                   │
//!                                     完整消息 → 每连接有界队列 → 业务线程池
//! ```
//!
//! 与 Linux 后端结构同构：任意 worker 都可能取到任意连接的完成包（IOCP）或
//! 就绪事件（共享 epoll + `EPOLLONESHOT`），因此两边都只有一份连接表，
//! `ClientId` 是进程级单调递增且不复用的序号（从 1 开始，与 Linux 后端一致）。
//!
//! ## 两条传输
//!
//! - **AF_UNIX**：Windows 10 1803+ 支持，但**只支持文件路径**（没有抽象命名
//!   空间）。套接字文件放在 `%TEMP%/tyke_<name>.sock`，路径必须用正斜杠
//!   （反斜杠会让 `bind` 返回 `WSAEINVAL`）；文件不会随进程消失，启动时清残留、
//!   停止时删除。
//! - **命名管道**：`\\.\pipe\<name>`，多实例监听。每个空闲实例先
//!   `ConnectNamedPipe` 挂起，连接建立后同一句柄转为数据通道；空闲实例按
//!   **补差**而非 1:1 补充，短连接 churn 下才追得上消耗。
//!
//! 选择在每次启动/连接时做（进程内缓存）：AF_UNIX 可用就用它，否则回退管道。
//! `TYKE_DISABLE_AFUNIX` 环境变量或 [`set_af_unix_enabled`] 可以强制走管道——
//! 两条路径的测试与故障规避都依赖这个开关。
//!
//! ## 完成包语义（两条传输不同，必须区分）
//!
//! - AF_UNIX 套接字**不设** `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`：同步完成的
//!   操作内核**仍会**排入完成包，代码里绝不手动补投，否则会收到两个完成包。
//! - 命名管道设置 `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`：同步完成不产生完成包，
//!   因此同步成功必须由代码手动 `PostQueuedCompletionStatus`——这是该次操作
//!   **唯一**的完成包。
//!
//! ## 内存安全的两条铁律
//!
//! 1. **在途 I/O 的 `OVERLAPPED` 与缓冲区必须活到完成包被取走**。两者都挂在
//!    `Arc<ConnCtx>` 上，完成包在 `pending` 表里把它取出来；`CancelIoEx` 是异步
//!    的，取消后仍要等完成包，所以关闭连接**不能**直接释放上下文。
//! 2. **停止时未收割的在途 I/O 移入 `orphans`**，随句柄一起活到销毁：内核可能
//!    还在往这些缓冲区里写，提前释放就是 use-after-free。
//!
//! ## 配额表的划分
//!
//! `pending` 只负责完成包路由（在途读、在途写、accept 都登记在里面），**不是**
//! 任何容量上限；`listen_backlog` 只约束在途 `AcceptEx` 的数量，由独立的
//! `accepts_inflight` 计数（对齐 C++ 后端的 `accepts_`）。若拿 `pending.len()`
//! 当 accept 配额，已建立连接的读写会长期占住它，监听端就再也补不进 accept。
//!
//! ## 客户端
//!
//! [`ClientStream`] 是阻塞式的（`Read`/`Write` 每次操作一个事件 + 栈上
//! `OVERLAPPED`），读超时返回 `WouldBlock` 供上层重试。

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tyke_common::{ClientId, FrameConsumer, FrameState};
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_INVALID_HANDLE, ERROR_INVALID_PARAMETER, ERROR_IO_PENDING, ERROR_MORE_DATA,
    ERROR_OPERATION_ABORTED, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED, GetLastError, HANDLE,
    INVALID_HANDLE_VALUE, TRUE, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Networking::WinSock::{
    ADDRESS_FAMILY, AF_UNIX, INVALID_SOCKET, LINGER, LPFN_ACCEPTEX, LPFN_CONNECTEX, SD_BOTH,
    SD_RECEIVE, SD_SEND, SIO_AF_UNIX_GETPEERPID, SIO_GET_EXTENSION_FUNCTION_POINTER,
    SO_UPDATE_ACCEPT_CONTEXT, SO_UPDATE_CONNECT_CONTEXT, SOCK_STREAM, SOCKADDR, SOCKADDR_UN,
    SOCKET, SOCKET_ERROR, SOL_SOCKET, WSA_FLAG_OVERLAPPED, WSA_IO_PENDING, WSABUF, WSAECONNABORTED,
    WSAECONNRESET, WSAETIMEDOUT, WSAGetLastError, WSAID_ACCEPTEX, WSAID_CONNECTEX, WSAIoctl,
    WSARecv, WSASend, WSASocketW, WSAStartup, bind, closesocket, listen, setsockopt, shutdown,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_FLAG_OVERLAPPED, GetTempPathW, OPEN_EXISTING, PIPE_ACCESS_DUPLEX, ReadFile,
    SetFileCompletionNotificationModes, WriteFile,
};
use windows_sys::Win32::System::IO::{
    CancelIoEx, CreateIoCompletionPort, GetOverlappedResult, GetQueuedCompletionStatus, OVERLAPPED,
    PostQueuedCompletionStatus,
};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, GetNamedPipeClientProcessId,
    PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_UNLIMITED_INSTANCES,
    PIPE_WAIT, SetNamedPipeHandleState, WaitNamedPipeW,
};
use windows_sys::Win32::System::Threading::{
    CreateEventW, INFINITE, ResetEvent, WaitForSingleObject,
};
use windows_sys::Win32::System::WindowsProgramming::FILE_SKIP_COMPLETION_PORT_ON_SUCCESS;
use windows_sys::core::{GUID, PCWSTR};

use crate::READ_CHUNK_SIZE;
use crate::TransportError;
use crate::budget::{ServerBudget, ServerBudgetSnapshot, process_budget};
use crate::dispatch::{HandlerDispatch, PerConnQueue, close_queue, release_budget};

use super::validate_server_name;
pub use crate::dispatch::{MessageHandler, OverloadHandler};

/// 服务端默认参数（与 Linux 后端同名字段语义一致）。
pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;
pub const DEFAULT_MAX_PENDING_WRITE_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// 空闲监听实例的默认数量（AF_UNIX 的 accept 与管道的实例共用）。
pub const DEFAULT_LISTEN_BACKLOG: usize = 128;

/// 超时扫描周期（与 Linux 后端一致）。
const SWEEP_INTERVAL_MS: u32 = 50;
/// 停止时收割在途完成包的时间预算。
const REAP_BUDGET: Duration = Duration::from_secs(5);
/// 过载回包写完并发出 FIN 后，等待对端关闭（或继续排空其写入）的最长时间。
const LINGER_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// 单次读块上限（`WSARecv`/`ReadFile` 的 `u32` 长度）。
const MAX_IO_LEN: usize = 0x7fff_ffff;
/// 客户端连接/写操作的默认超时。
const CLIENT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const CLIENT_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// 服务端参数。
#[derive(Clone, Copy, Debug)]
pub struct ServerOptions {
    pub max_connections: usize,
    pub max_pending_write_bytes_per_client: usize,
    pub max_pending_msgs_per_client: usize,
    pub max_pending_bytes_per_client: usize,
    /// 服务端级待派发字节上限（所有连接合计；`0` = 不限，保持每连接限额）。
    pub max_pending_bytes: usize,
    /// 服务端级待写字节上限（所有连接合计；`0` = 不限，保持每连接限额）。
    pub max_pending_write_bytes: usize,
    pub read_chunk_size: usize,
    /// IOCP 完成处理线程数量（`0` 表示按默认值 `1` 处理）。
    ///
    /// 业务回调不在这些线程上执行：它们属于进程级业务线程池
    /// （[`crate::pool::global`]，大小由 [`crate::pool::set_thread_count`] 决定）。
    pub io_workers: usize,
    /// 空闲超时：这么久没收到字节就关闭（`None` = 不超时）。
    pub idle_timeout: Option<Duration>,
    /// 写超时：待写队列持续非空超过它则关闭（`None` = 不超时）。
    pub write_timeout: Option<Duration>,
    /// 空闲监听实例数量（AF_UNIX 的并发 accept；管道的并发实例）。
    ///
    /// 只计**在途 accept/空闲实例**，与已建立连接的读写数量无关。
    pub listen_backlog: usize,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_pending_write_bytes_per_client: DEFAULT_MAX_PENDING_WRITE_BYTES,
            max_pending_msgs_per_client: 4096,
            max_pending_bytes_per_client: 64 * 1024 * 1024,
            max_pending_bytes: 0,
            max_pending_write_bytes: 0,
            read_chunk_size: READ_CHUNK_SIZE,
            io_workers: 1,
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            write_timeout: Some(DEFAULT_WRITE_TIMEOUT),
            listen_backlog: DEFAULT_LISTEN_BACKLOG,
        }
    }
}

/// 对端身份。Windows 没有 uid/gid 概念，只有 pid（AF_UNIX 的
/// `SIO_AF_UNIX_GETPEERPID` / 管道的 `GetNamedPipeClientProcessId`）；
/// `uid`/`gid` 恒为 0，只为与 Linux 后端保持同一形状。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerCredentials {
    pub pid: u32,
    pub uid: u32,
    pub gid: u32,
}

// ---------------------------------------------------------------------------
// AF_UNIX 可用性
// ---------------------------------------------------------------------------

/// AF_UNIX 的可用性决定（进程级缓存）。
static AF_UNIX_DECISION: Mutex<Option<bool>> = Mutex::new(None);

/// 显式开启/关闭 AF_UNIX（`false` 强制走命名管道）。
///
/// 与 Go 的 `SetAFUnixEnabled` 同义：进程内后续的每次启动/连接都按它选择传输。
pub fn set_af_unix_enabled(enabled: bool) {
    if let Ok(mut slot) = AF_UNIX_DECISION.lock() {
        *slot = Some(enabled);
    }
}

/// 当前进程能否使用 AF_UNIX。
///
/// 首次调用做一次真实探测（建 socket、在临时目录 bind + listen、删除探测文件）：
/// 只建 socket 不足以证明支持（部分系统 bind 会失败）。`TYKE_DISABLE_AFUNIX`
/// 非空时直接判定不可用。
pub fn af_unix_available() -> bool {
    let mut slot = match AF_UNIX_DECISION.lock() {
        Ok(slot) => slot,
        Err(_) => return false,
    };
    if let Some(decision) = *slot {
        return decision;
    }
    let decision = if std::env::var_os("TYKE_DISABLE_AFUNIX").is_some_and(|v| !v.is_empty()) {
        false
    } else {
        probe_af_unix()
    };
    *slot = Some(decision);
    decision
}

/// 真的建一次监听来确认系统支持 AF_UNIX。
fn probe_af_unix() -> bool {
    if !ensure_winsock() {
        return false;
    }
    let Ok(path) = af_unix_path(&format!("probe_{}", std::process::id())) else {
        return false;
    };
    let _ = std::fs::remove_file(&path);
    let sock = create_unix_socket();
    if sock == INVALID_SOCKET {
        return false;
    }
    let ok = match build_unix_addr(&path) {
        Ok((addr, len)) => {
            // SAFETY: sock 是刚创建的有效 AF_UNIX 套接字；addr 由 build_unix_addr 构造且长度已校验不越界。
            let bound = unsafe { bind(sock, &addr as *const SOCKADDR_UN as *const SOCKADDR, len) };
            // SAFETY: sock 已成功 bind，处于有效状态。
            let listened = unsafe { listen(sock, 1) } == 0;
            bound == 0 && listened
        }
        Err(_) => false,
    };
    // SAFETY: sock 由 create_unix_socket 创建且未关闭（INVALID_SOCKET 已提前返回）。
    unsafe { closesocket(sock) };
    let _ = std::fs::remove_file(&path);
    ok
}

// ---------------------------------------------------------------------------
// WinSock 初始化与扩展函数
// ---------------------------------------------------------------------------

fn ensure_winsock() -> bool {
    use std::sync::OnceLock;
    static OK: OnceLock<bool> = OnceLock::new();
    *OK.get_or_init(|| {
        let mut data: windows_sys::Win32::Networking::WinSock::WSADATA =
            // SAFETY: WSADATA 是纯 POD 的 C 结构，全零是合法初始值。
            unsafe { std::mem::zeroed() };
        // SAFETY: data 是有效可写的 WSADATA；封装在 OnceLock 里只初始化一次，0x0202 为 Winsock 2.2。
        unsafe { WSAStartup(0x0202, &mut data) == 0 }
    })
}

struct Extensions {
    accept_ex: LPFN_ACCEPTEX,
    connect_ex: LPFN_CONNECTEX,
}

fn extensions() -> &'static Extensions {
    use std::sync::OnceLock;
    static EXT: OnceLock<Extensions> = OnceLock::new();
    EXT.get_or_init(|| {
        let mut ext = Extensions {
            accept_ex: None,
            connect_ex: None,
        };
        if !ensure_winsock() {
            return ext;
        }
        let probe = create_unix_socket();
        if probe == INVALID_SOCKET {
            return ext;
        }
        let mut bytes = 0u32;
        // SAFETY: probe 是有效套接字；输入/输出指针指向本栈帧或 ext 内的有效内存，大小与类型匹配。
        unsafe {
            // `WSAID_*` 是协议提供者的扩展入口标识；AF_UNIX 与 TCP 走同一个
            // 提供者，取一次即可全进程复用。
            let accept_guid: GUID = WSAID_ACCEPTEX;
            let _ = WSAIoctl(
                probe,
                SIO_GET_EXTENSION_FUNCTION_POINTER,
                &accept_guid as *const GUID as *const _,
                std::mem::size_of::<GUID>() as u32,
                &mut ext.accept_ex as *mut _ as *mut _,
                std::mem::size_of::<LPFN_ACCEPTEX>() as u32,
                &mut bytes,
                std::ptr::null_mut(),
                None,
            );
            let connect_guid: GUID = WSAID_CONNECTEX;
            let _ = WSAIoctl(
                probe,
                SIO_GET_EXTENSION_FUNCTION_POINTER,
                &connect_guid as *const GUID as *const _,
                std::mem::size_of::<GUID>() as u32,
                &mut ext.connect_ex as *mut _ as *mut _,
                std::mem::size_of::<LPFN_CONNECTEX>() as u32,
                &mut bytes,
                std::ptr::null_mut(),
                None,
            );
            closesocket(probe);
        }
        ext
    })
}

/// `SOCKADDR_UN` 的固定布局尺寸（路径字段 108 字节 + family）。
const SOCKADDR_UN_LEN: usize = std::mem::size_of::<SOCKADDR_UN>();
/// `AcceptEx` 要求的地址缓冲长度：固定布局 + 16 字节余量。
const ACCEPT_ADDR_LEN: u32 = (SOCKADDR_UN_LEN + 16) as u32;

fn create_unix_socket() -> SOCKET {
    // SAFETY: 只传常量参数与空指针；返回值由调用方检查是否为 INVALID_SOCKET。
    unsafe {
        WSASocketW(
            AF_UNIX as i32,
            SOCK_STREAM,
            0,
            std::ptr::null(),
            0,
            WSA_FLAG_OVERLAPPED,
        )
    }
}

/// 套接字文件路径：`%TEMP%/tyke_<name>.sock`（正斜杠）。
fn af_unix_path(server_name: &str) -> io::Result<String> {
    let mut buf = vec![0u16; 512];
    // SAFETY: buf 长度 512 与传入的容量一致，GetTempPathW 最多写入这个数量的 u16。
    let n = unsafe { GetTempPathW(buf.len() as u32, buf.as_mut_ptr()) };
    if n == 0 || n as usize >= buf.len() {
        return Err(io::Error::last_os_error());
    }
    let dir = String::from_utf16_lossy(&buf[..n as usize]);
    Ok(format!("{dir}tyke_{server_name}.sock").replace('\\', "/"))
}

/// 构造 `sockaddr_un`；路径放不下时返回错误。
///
/// 长度必须是 `offsetof(sun_path) + strlen + 1`：把整个 108 字节路径字段都算进去
/// 会让部分系统返回 `WSAEINVAL`。
fn build_unix_addr(path: &str) -> io::Result<(SOCKADDR_UN, i32)> {
    let bytes = path.as_bytes();
    let mut addr = SOCKADDR_UN::default();
    let limit = std::mem::size_of_val(&addr.sun_path);
    if bytes.len() >= limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("socket path too long: {path}"),
        ));
    }
    addr.sun_family = AF_UNIX as ADDRESS_FAMILY;
    for (slot, byte) in addr.sun_path.iter_mut().zip(bytes.iter()) {
        *slot = *byte as i8;
    }
    let len = std::mem::offset_of!(SOCKADDR_UN, sun_path) + bytes.len() + 1;
    Ok((addr, len as i32))
}

/// 命名管道的完整路径（`\\.\pipe\<name>`，UTF-16 + NUL）。
fn pipe_path(server_name: &str) -> Vec<u16> {
    format!(r"\\.\pipe\{server_name}")
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect()
}

/// 原始句柄的 `Send + Sync` 包装：Win32 句柄本身是线程安全的（内核对象）。
#[derive(Clone, Copy)]
struct RawHandle(HANDLE);
// SAFETY: Win32 句柄只是内核对象引用，内核对象本身线程安全；结构内无内部可变状态。
unsafe impl Send for RawHandle {}
// SAFETY: 同 Send：句柄值可在任意线程使用，不涉及 Rust 侧共享可变状态。
unsafe impl Sync for RawHandle {}
impl RawHandle {
    fn get(self) -> HANDLE {
        self.0
    }
}

#[derive(Clone, Copy)]
enum IoHandle {
    Socket(SOCKET),
    Pipe(RawHandle),
}

impl IoHandle {
    /// 供 `CancelIoEx` / `GetOverlappedResult` 使用的句柄形态。
    fn as_handle(self) -> HANDLE {
        match self {
            IoHandle::Socket(sock) => sock as HANDLE,
            IoHandle::Pipe(handle) => handle.get(),
        }
    }

    fn cancel(self, ov: *const OVERLAPPED) {
        // SAFETY: 句柄归 IoHandle 所有且有效；ov 指向在途 I/O 的 OVERLAPPED（由 Arc 上下文保活）。
        unsafe {
            CancelIoEx(self.as_handle(), ov);
        }
    }

    /// AF_UNIX：只关闭发送方向。已排进内核的数据送达对端后发出 FIN，接收方向
    /// 保持可读（用于过载回包后继续排空对端写入）。非套接字无此操作。
    fn shutdown_send(self) {
        if let IoHandle::Socket(sock) = self {
            // SAFETY: sock 是 IoHandle 持有的有效套接字；重复 shutdown 只返回错误，无副作用。
            unsafe {
                shutdown(sock, SD_SEND);
            }
        }
    }

    /// 关闭底层对象。调用前必须已经 `CancelIoEx` 全部在途 I/O。
    fn close(self, connected: bool) {
        match self {
            // SAFETY: sock 是 IoHandle 持有的有效套接字，调用方已保证没有在途 I/O；只关闭一次。
            IoHandle::Socket(sock) => unsafe {
                // 只关发送方向，让已经排进内核的字节仍能送达对端；再显式
                // linger 1s，避免默认 SO_DONTLINGER 直接丢弃未发完的数据。
                shutdown(sock, SD_SEND);
                let linger = LINGER {
                    l_onoff: 1,
                    l_linger: 1,
                };
                setsockopt(
                    sock,
                    SOL_SOCKET,
                    windows_sys::Win32::Networking::WinSock::SO_LINGER,
                    &linger as *const LINGER as *const u8,
                    std::mem::size_of::<LINGER>() as i32,
                );
                closesocket(sock);
            },
            // SAFETY: handle 是 IoHandle 持有的有效管道句柄；connected 时先断开，只关闭一次。
            IoHandle::Pipe(handle) => unsafe {
                if connected {
                    DisconnectNamedPipe(handle.get());
                }
                CloseHandle(handle.get());
            },
        }
    }
}

// ---------------------------------------------------------------------------
// 每连接上下文
// ---------------------------------------------------------------------------

/// 读侧状态：只有读路径会碰它（读完成、投递新读）。
struct ReadState {
    state: Box<dyn FrameState>,
    raw: Vec<u8>,
    buf: Vec<u8>,
}

/// 写侧状态：只有持锁的写路径会碰它。
struct WriteState {
    buf: Vec<u8>,
    /// 已发出的前缀长度。
    off: usize,
    /// 未发出的字节数。
    unsent: usize,
    writing: bool,
    /// 待写队列变非空的时刻（写超时用）。
    since: Option<Instant>,
    /// 已向服务端/进程写预算占用的字节数（发出或关闭时归还）。
    reserved: usize,
}

impl WriteState {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            off: 0,
            unsent: 0,
            writing: false,
            since: None,
            reserved: 0,
        }
    }

    /// 追加待写字节。
    ///
    /// 在途写期间**不能**搬动底层数组（内核正从它读），因此只在前缀已过半且没有
    /// 在途写时才压缩。
    fn append(&mut self, bytes: &[u8]) {
        if !self.writing && self.off > 0 && self.off >= self.buf.len() / 2 {
            self.buf.drain(..self.off);
            self.off = 0;
        }
        if self.unsent == 0 && !self.writing {
            self.since = Some(Instant::now());
        }
        self.buf.extend_from_slice(bytes);
        self.unsent += bytes.len();
    }

    fn clear(&mut self) {
        if !self.writing {
            // 在途写仍由内核引用这段内存，清空必须等完成包收割之后。
            self.buf.clear();
            self.off = 0;
            self.unsent = 0;
            self.since = None;
        }
    }

    fn pending(&self) -> usize {
        self.unsent
    }
}

struct ConnCtx {
    id: ClientId,
    io: IoHandle,
    read: Mutex<ReadState>,
    write: Mutex<WriteState>,
    read_ov: std::cell::UnsafeCell<OVERLAPPED>,
    write_ov: std::cell::UnsafeCell<OVERLAPPED>,
    connected: AtomicBool,
    closed: AtomicBool,
    /// 过载回包后：不再挂读，待写排空即关。
    closing: AtomicBool,
    /// 过载回包已写完并发出 FIN：进入排空对端写入、等待对端关闭的阶段；
    /// `Some` 为进入该阶段的时刻，用于超过 [`LINGER_CLOSE_TIMEOUT`] 后兜底关闭。
    linger_since: Mutex<Option<Instant>>,
    last_read: Mutex<Instant>,
    /// 是否豁免跨连接预算（运行期可切换）。
    exempt: AtomicBool,
}

// SAFETY: `Overlapped` 内存由内核异步写入，但只有"持有该 OVERLAPPED 的那次操作"
// 的完成处理者才会读它；其余字段全部由互斥量或原子操作保护，`state`/`raw` 只在
// `read` 锁内访问。
unsafe impl Send for ConnCtx {}
// SAFETY: 与 Send 相同：OVERLAPPED 只由持该操作完成包的线程访问，其余字段由锁/原子量保护。
unsafe impl Sync for ConnCtx {}

impl ConnCtx {
    fn new<C: FrameConsumer>(consumer: &C, io: IoHandle, id: ClientId, chunk: usize) -> Self {
        Self {
            id,
            io,
            read: Mutex::new(ReadState {
                state: consumer.new_connection(),
                raw: Vec::with_capacity(chunk),
                buf: vec![0u8; chunk.max(1)],
            }),
            write: Mutex::new(WriteState::new()),
            read_ov: std::cell::UnsafeCell::new(OVERLAPPED::default()),
            write_ov: std::cell::UnsafeCell::new(OVERLAPPED::default()),
            connected: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            linger_since: Mutex::new(None),
            last_read: Mutex::new(Instant::now()),
            exempt: AtomicBool::new(false),
        }
    }

    fn read_ov(&self) -> *mut OVERLAPPED {
        self.read_ov.get()
    }

    fn write_ov(&self) -> *mut OVERLAPPED {
        self.write_ov.get()
    }

    /// 当前是否处于"过载回包已写完、排空对端写入等其关闭"的阶段。
    fn lingering(&self) -> bool {
        self.linger_since
            .lock()
            .map(|slot| slot.is_some())
            .unwrap_or(false)
    }
}

/// 一条在途 accept（AF_UNIX）。
struct AcceptCtx {
    sock: SOCKET,
    addr: Vec<u8>,
    ov: std::cell::UnsafeCell<OVERLAPPED>,
}

// SAFETY: AcceptCtx 只经 Arc 共享；投递后 sock/addr 不再被 Rust 侧改动，ov 只由取出完成包的线程访问。
unsafe impl Send for AcceptCtx {}
// SAFETY: 同 Send：共享引用不会并发访问 ov，sock 与 addr 在在途期间只读。
unsafe impl Sync for AcceptCtx {}

impl AcceptCtx {
    fn ov(&self) -> *mut OVERLAPPED {
        self.ov.get()
    }
}

/// 在途 I/O 的上下文登记项。它同时是"内存必须活到完成包被取走"的保证。
enum InFlight {
    Conn(Arc<ConnCtx>),
    Accept(Arc<AcceptCtx>),
}

// ---------------------------------------------------------------------------
// 服务端
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Shared {
    listening: AtomicBool,
    connected: AtomicUsize,
    stopped: AtomicBool,
    creds: Mutex<HashMap<ClientId, PeerCredentials>>,
}

enum Listener {
    Socket(SOCKET),
    Pipe,
}

/// 管理接口：`ServerHandle` 用它抹掉帧消费者的泛型参数。
trait ServerControl: Send + Sync {
    fn send_to_client_checked(&self, id: ClientId, payload: Vec<u8>) -> Result<(), TransportError>;
    fn connected_count(&self) -> usize;
    fn is_listening(&self) -> bool;
    fn io_worker_count(&self) -> usize;
    fn peer_credentials(&self, id: ClientId) -> Option<PeerCredentials>;
    fn budget_snapshot(&self) -> ServerBudgetSnapshot;
    fn set_exempt(&self, id: ClientId, exempt: bool) -> bool;
    fn stop(&self);
}

/// 服务端句柄（`Send + Sync`）。
pub struct ServerHandle {
    inner: Arc<dyn ServerControl>,
}

impl ServerHandle {
    /// IOCP 完成处理线程数量。
    pub fn io_worker_count(&self) -> usize {
        self.inner.io_worker_count()
    }

    /// 某个连接的对端身份（Windows 只有 pid）。
    pub fn peer_credentials(&self, id: ClientId) -> Option<PeerCredentials> {
        self.inner.peer_credentials(id)
    }

    /// 当前已建立连接数。
    pub fn connected_count(&self) -> usize {
        self.inner.connected_count()
    }

    /// 是否仍在监听。
    pub fn is_listening(&self) -> bool {
        self.inner.is_listening()
    }

    /// 向指定连接发送一条逻辑消息（自动分片）。
    ///
    /// 语义是"**已入队**"（与 C++/Go 的 `SendToClient` 一致）。
    /// 返回 `false` 表示服务端已停止、连接已关闭 / 正在过载收尾，或该连接是
    /// 空闲监听实例、待写队列超限（超限时该连接会被关闭）。
    pub fn send_to_client(&self, id: ClientId, payload: Vec<u8>) -> bool {
        self.inner.send_to_client_checked(id, payload).is_ok()
    }

    /// 同 [`Self::send_to_client`]，但保留机器可读的错误分类。
    pub fn send_to_client_checked(
        &self,
        id: ClientId,
        payload: Vec<u8>,
    ) -> Result<(), TransportError> {
        self.inner.send_to_client_checked(id, payload)
    }

    /// 服务端级容量预算快照（待派发 + 待写的高水位与拒绝计数）。
    pub fn budget_snapshot(&self) -> ServerBudgetSnapshot {
        self.inner.budget_snapshot()
    }

    /// 把连接标记为跨连接预算的例外（逃生路径：跳过服务端/进程预算，仍受每连接
    /// 限额约束）。返回 `false` 表示连接不存在。
    pub fn set_connection_exempt(&self, id: ClientId, exempt: bool) -> bool {
        self.inner.set_exempt(id, exempt)
    }

    /// 停止服务端并等待所有完成处理线程退出。
    pub fn stop(&self) {
        self.inner.stop();
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

impl std::fmt::Debug for ServerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerHandle")
            .field("io_workers", &self.io_worker_count())
            .field("listening", &self.is_listening())
            .field("connected", &self.connected_count())
            .finish()
    }
}

struct Server<C> {
    iocp: RawHandle,
    backend: Backend,
    listener: Mutex<Option<Listener>>,
    /// AF_UNIX 的套接字文件路径（`bind` 时确定，停止时删除）。
    sock_path: Mutex<Option<String>>,
    pipe_name: Vec<u16>,
    options: ServerOptions,
    /// 服务端级待派发 / 待写预算（本实例内所有连接共享）。
    budget: ServerBudget,
    consumer: Arc<C>,
    /// 业务回调与过载钩子。用 `Option` 包一层，是为了在 `stop_impl` join 完
    /// worker 之后释放它们：回调闭包常捕获 `Arc<ServerHandle>`（业务层通过它回包），
    /// 若服务端一直持有回调，就会形成 `Core → ServerHandle → Server → handler → Core`
    /// 的引用环，停止后整棵对象图都不会释放（与 Linux 后端保持一致）。
    handler: Mutex<Option<Arc<MessageHandler>>>,
    overload: Mutex<Option<Arc<OverloadHandler>>>,
    shared: Arc<Shared>,
    conns: Mutex<HashMap<ClientId, Arc<ConnCtx>>>,
    queues: Mutex<HashMap<ClientId, Arc<Mutex<PerConnQueue>>>>,
    /// 完成包路由表：`OVERLAPPED` 地址 → 在途上下文。
    ///
    /// 它只为"完成包到达时找到内存"服务，**不充当任何配额**：建立连接的读、
    /// 在途写都会登记在这里，长度随连接数与负载变化。
    pending: Mutex<HashMap<usize, InFlight>>,
    /// 在途 `AcceptEx` 数量。`listen_backlog` 只约束它，与 `pending` 无关
    /// （对齐 C++ 的 `accepts_` 表；否则已建立连接一多就再也补不进 accept）。
    accepts_inflight: AtomicUsize,
    /// 处于过载回包后排空阶段的套接字数：驱动 `wait_ms` 在未配置超时的情况下也周期扫描。
    lingering: AtomicUsize,
    idle_instances: AtomicUsize,
    running: AtomicBool,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
    /// 配置的 worker 数：停止后 `io_worker_count` 仍返回它（与 Linux 后端一致）。
    worker_count: usize,
    /// 停止时未能按时收割的在途 I/O：内核可能仍在写这些缓冲区，
    /// 必须活到本结构销毁。
    orphans: Mutex<Vec<InFlight>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    AfUnix,
    Pipe,
}

/// 进程级连接号分配器。
static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

fn next_client_id() -> ClientId {
    ClientId(NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed))
}

/// 启动服务端。
///
/// AF_UNIX 可用时监听 `%TEMP%/tyke_<name>.sock`，否则监听 `\\.\pipe\<name>`。
/// `overload` 用于读侧队列超限时的"回包 + 优雅关闭"（见 [`OverloadHandler`]）；
/// 传 `None` 时超限直接关连接。
pub fn start<C>(
    server_name: &str,
    consumer: C,
    options: ServerOptions,
    handler: MessageHandler,
    overload: Option<OverloadHandler>,
) -> Result<ServerHandle, TransportError>
where
    C: FrameConsumer + Clone + 'static,
{
    validate_server_name(server_name)?;
    if !ensure_winsock() {
        return Err(TransportError::Io(io::Error::other("WSAStartup failed")));
    }
    let backend = if af_unix_available() {
        Backend::AfUnix
    } else {
        Backend::Pipe
    };
    if backend == Backend::AfUnix && extensions().accept_ex.is_none() {
        return Err(TransportError::Io(io::Error::other(
            "AcceptEx is not available",
        )));
    }

    // SAFETY: 以 INVALID_HANDLE_VALUE 调用是创建新完成端口的文档化方式；返回句柄由调用方判空。
    let iocp = unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 0) };
    if iocp.is_null() {
        return Err(io_error("CreateIoCompletionPort"));
    }

    let worker_count = options.io_workers.max(1);
    let server = Arc::new(Server {
        iocp: RawHandle(iocp),
        backend,
        listener: Mutex::new(None),
        sock_path: Mutex::new(None),
        pipe_name: if backend == Backend::Pipe {
            pipe_path(server_name)
        } else {
            Vec::new()
        },
        options,
        budget: ServerBudget::new(options.max_pending_bytes, options.max_pending_write_bytes),
        consumer: Arc::new(consumer),
        handler: Mutex::new(Some(Arc::new(handler))),
        overload: Mutex::new(overload.map(Arc::new)),
        shared: Arc::new(Shared::default()),
        conns: Mutex::new(HashMap::new()),
        queues: Mutex::new(HashMap::new()),
        pending: Mutex::new(HashMap::new()),
        accepts_inflight: AtomicUsize::new(0),
        lingering: AtomicUsize::new(0),
        idle_instances: AtomicUsize::new(0),
        running: AtomicBool::new(false),
        workers: Mutex::new(Vec::with_capacity(worker_count)),
        worker_count,
        orphans: Mutex::new(Vec::new()),
    });

    if let Err(e) = server.bind(server_name) {
        // bind 可能已建出 .sock 文件而后续步骤失败；统一走停止路径回收 iocp/监听资源。
        server.stop_impl();
        return Err(e);
    }
    server.shared.listening.store(true, Ordering::Release);
    server.running.store(true, Ordering::Release);

    let mut workers = Vec::with_capacity(worker_count);
    for index in 0..worker_count {
        let worker = server.clone();
        match std::thread::Builder::new()
            .name(format!("tyke-iocp-{server_name}-{index}"))
            .spawn(move || worker.run_worker())
        {
            Ok(join) => workers.push(join),
            Err(e) => {
                // 已启动的 worker 由 stop 统一唤醒、join 并回收监听/iocp 资源。
                *server.workers.lock().unwrap() = workers;
                server.stop_impl();
                return Err(TransportError::Io(e));
            }
        }
    }
    *server.workers.lock().unwrap() = workers;

    let posted = match backend {
        Backend::AfUnix => server.ensure_accepts(),
        Backend::Pipe => server.ensure_listen_instances(),
    };
    if !posted {
        server.stop_impl();
        return Err(TransportError::Io(io::Error::other(format!(
            "no listen instance could be posted for '{server_name}'"
        ))));
    }
    Ok(ServerHandle { inner: server })
}

fn io_error(what: &str) -> TransportError {
    TransportError::Io(io::Error::other(what.to_owned()))
}

/// 连接名额准入：用 CAS 原子地"检查 `< limit` 并 +1"。`limit == 0` 表示不限制。
///
/// 多条传输路径、多个 io worker 会并发处理接受事件，check-then-act
/// （先 load 再 fetch_add）会让计数超过上限，且超出的部分再也减不回来——
/// 每条连接关闭时只归还它自己占的那一个名额。
fn admit_one(count: &AtomicUsize, limit: usize) -> bool {
    if limit == 0 {
        count.fetch_add(1, Ordering::AcqRel);
        return true;
    }
    let mut current = count.load(Ordering::Acquire);
    while current < limit {
        match count.compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => return true,
            Err(actual) => current = actual,
        }
    }
    false
}

/// `WaitForSingleObject`/`GetQueuedCompletionStatus` 的毫秒参数。
fn wait_ms(timeout: Option<Duration>) -> u32 {
    match timeout {
        Some(d) => d.as_millis().min(INFINITE as u128) as u32,
        None => INFINITE,
    }
}

impl<C: FrameConsumer + 'static> ServerControl for Server<C> {
    fn send_to_client_checked(&self, id: ClientId, payload: Vec<u8>) -> Result<(), TransportError> {
        Server::send_to_client_checked(self, id, payload)
    }

    fn connected_count(&self) -> usize {
        self.shared.connected.load(Ordering::Acquire)
    }

    fn is_listening(&self) -> bool {
        self.shared.listening.load(Ordering::Acquire)
    }

    fn io_worker_count(&self) -> usize {
        self.worker_count
    }

    fn peer_credentials(&self, id: ClientId) -> Option<PeerCredentials> {
        self.shared.creds.lock().ok()?.get(&id).copied()
    }

    fn budget_snapshot(&self) -> ServerBudgetSnapshot {
        ServerBudgetSnapshot {
            dispatch: self.budget.dispatch_snapshot(),
            write: self.budget.write_snapshot(),
        }
    }

    fn set_exempt(&self, id: ClientId, exempt: bool) -> bool {
        match self.conns.lock().ok().and_then(|m| m.get(&id).cloned()) {
            Some(ctx) => {
                ctx.exempt.store(exempt, Ordering::Release);
                true
            }
            None => false,
        }
    }

    fn stop(&self) {
        self.stop_impl();
    }
}

impl<C: FrameConsumer + 'static> Server<C> {
    /// 尝试占用一个连接名额（`max_connections == 0` 表示不限制）。
    ///
    /// 占到的名额由 `close_conn` 归还。
    fn try_admit_connection(&self, limit: usize) -> bool {
        admit_one(&self.shared.connected, limit)
    }

    fn listen_target(&self) -> usize {
        self.options.listen_backlog.max(1)
    }

    fn wait_ms(&self) -> u32 {
        if self.options.idle_timeout.is_none()
            && self.options.write_timeout.is_none()
            && self.lingering.load(Ordering::Acquire) == 0
        {
            INFINITE
        } else {
            SWEEP_INTERVAL_MS
        }
    }

    // -----------------------------------------------------------------------
    // 监听面
    // -----------------------------------------------------------------------

    fn bind(&self, server_name: &str) -> Result<(), TransportError> {
        match self.backend {
            Backend::AfUnix => {
                let path = af_unix_path(server_name).map_err(TransportError::Io)?;
                // 套接字文件不会随进程退出消失：先清残留，否则 bind 会撞
                // WSAEADDRINUSE。
                let _ = std::fs::remove_file(&path);
                let (addr, len) = build_unix_addr(&path).map_err(TransportError::Io)?;
                let sock = create_unix_socket();
                if sock == INVALID_SOCKET {
                    return Err(io_error("WSASocketW(AF_UNIX)"));
                }
                // SAFETY: sock 是有效的 AF_UNIX 套接字；addr/len 由 build_unix_addr 根据已校验的路径构造。
                let rc = unsafe { bind(sock, &addr as *const SOCKADDR_UN as *const SOCKADDR, len) };
                if rc != 0 {
                    // SAFETY: 紧跟在失败的 bind 之后调用，读取本线程的 WSA 错误码。
                    let err = unsafe { WSAGetLastError() };
                    // SAFETY: sock 是本函数创建且尚未被接管的有效套接字，此处关闭一次。
                    unsafe { closesocket(sock) };
                    return Err(TransportError::Io(io::Error::other(format!(
                        "bind({path}) failed: WSA error {err}"
                    ))));
                }
                // 成功 bind 即登记路径：后续 listen/IOCP 失败时由 stop_impl 删除该文件。
                *self.sock_path.lock().unwrap() = Some(path.clone());
                // SAFETY: sock 已成功 bind，是有效套接字；listen_target() 至少为 1。
                if unsafe { listen(sock, self.listen_target() as i32) } != 0 {
                    // SAFETY: 紧跟在失败的 listen 之后调用，读取本线程的 WSA 错误码。
                    let err = unsafe { WSAGetLastError() };
                    // SAFETY: listen 失败后 sock 仍归本函数所有，在此关闭一次。
                    unsafe { closesocket(sock) };
                    return Err(TransportError::Io(io::Error::other(format!(
                        "listen failed: WSA error {err}"
                    ))));
                }
                // 完成键 0 专用于 listener：accept 完成包靠它区分于连接完成。
                // SAFETY: sock 是成功监听的有效套接字；iocp 由 Server 持有；完成键 0 专用于监听 socket。
                if unsafe {
                    CreateIoCompletionPort(sock as HANDLE, self.iocp.get(), 0, 0).is_null()
                } {
                    // SAFETY: 紧跟在失败的 CreateIoCompletionPort 之后调用，读取本线程错误码。
                    let err = unsafe { GetLastError() };
                    // SAFETY: 关联失败后 sock 仍归本函数所有，在此关闭一次。
                    unsafe { closesocket(sock) };
                    return Err(TransportError::Io(io::Error::other(format!(
                        "CreateIoCompletionPort(listener) failed: {err}"
                    ))));
                }
                *self.listener.lock().unwrap() = Some(Listener::Socket(sock));
            }
            Backend::Pipe => {
                *self.listener.lock().unwrap() = Some(Listener::Pipe);
            }
        }
        Ok(())
    }

    /// AF_UNIX：把在途 accept 补到目标数量。
    fn ensure_accepts(&self) -> bool {
        let target = self.listen_target();
        let mut any = false;
        while self.running.load(Ordering::Acquire) {
            if !self.post_accept(target) {
                break;
            }
            any = true;
        }
        any
    }

    /// 占一个在途 accept 配额；已满返回 `false`。
    ///
    /// 判定与自增在同一次 CAS 里完成，多个 worker 并发补建也不会超投。
    fn try_reserve_accept(&self, capacity: usize) -> bool {
        let mut cur = self.accepts_inflight.load(Ordering::Acquire);
        loop {
            if cur >= capacity {
                return false;
            }
            match self.accepts_inflight.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => cur = observed,
            }
        }
    }

    /// 投递一个 `AcceptEx`；在途 accept 已有 `capacity` 个时返回 `false`。
    fn post_accept(&self, capacity: usize) -> bool {
        let Some(accept_ex) = extensions().accept_ex else {
            return false;
        };
        let listener = match self.listener.lock().unwrap().as_ref() {
            Some(Listener::Socket(sock)) => *sock,
            _ => return false,
        };
        if !self.try_reserve_accept(capacity) {
            return false;
        }
        let sock = create_unix_socket();
        if sock == INVALID_SOCKET {
            self.accepts_inflight.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        let ctx = Arc::new(AcceptCtx {
            sock,
            addr: vec![0u8; (ACCEPT_ADDR_LEN as usize) * 2],
            ov: std::cell::UnsafeCell::new(OVERLAPPED::default()),
        });
        let ov = ctx.ov();
        // 先登记再投递：连接可能在 AcceptEx 返回前就完成，完成包必须能在表里
        // 找到上下文。配额已在 `try_reserve_accept` 里原子占好，这里只做路由登记。
        self.pending
            .lock()
            .unwrap()
            .insert(ov as usize, InFlight::Accept(ctx.clone()));
        let mut bytes = 0u32;
        // 地址缓冲由内核写入；`Vec` 在在途期间不被 Rust 代码改动，
        // 因此以只读指针取址、按可变指针传给 `AcceptEx` 是安全的。
        let addr_ptr = ctx.addr.as_ptr() as *mut core::ffi::c_void;
        // SAFETY: accept_ex 是 WSAIoctl 取得的有效扩展指针；listener 正在监听，sock 是新 AF_UNIX 套接字；addr_ptr 指向挂进 pending 的 Arc 内的 AcceptCtx.addr（大小足够），ov 已登记。
        let ok = unsafe {
            accept_ex(
                listener,
                sock,
                addr_ptr,
                0,
                ACCEPT_ADDR_LEN,
                ACCEPT_ADDR_LEN,
                &mut bytes,
                ov,
            )
        };
        if ok == 0 {
            // SAFETY: 紧跟在返回失败的 accept_ex 之后调用，读取本线程错误码。
            let err = unsafe { WSAGetLastError() };
            if err != WSA_IO_PENDING {
                self.pending.lock().unwrap().remove(&(ov as usize));
                self.accepts_inflight.fetch_sub(1, Ordering::AcqRel);
                // SAFETY: 非 WSA_IO_PENDING 时没有在途 I/O：取消登记后 sock 归本函数所有，关闭一次。
                unsafe { closesocket(sock) };
                return false;
            }
        }
        true
    }

    /// 命名管道：把空闲监听实例补到目标数量（补差，不是补一）。
    fn ensure_listen_instances(&self) -> bool {
        let target = self.listen_target();
        let mut any = false;
        while self.running.load(Ordering::Acquire)
            && self.idle_instances.load(Ordering::Acquire) < target
        {
            if !self.create_listening_pipe() {
                break;
            }
            any = true;
        }
        any
    }

    fn create_listening_pipe(&self) -> bool {
        const PIPE_BUFFER: u32 = 64 * 1024;
        // PIPE_REJECT_REMOTE_CLIENTS 拒绝 SMB 远程客户端；个别系统组合会对它返回
        // ERROR_INVALID_PARAMETER，此时退化为普通创建（增强项不阻断启动）。
        let mut open_mode = PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED | PIPE_REJECT_REMOTE_CLIENTS;
        // SAFETY: pipe_name 是以 0 结尾的 UTF-16 字符串且调用期间存活；其余参数均为常量。
        let mut handle = unsafe {
            CreateNamedPipeW(
                self.pipe_name.as_ptr() as PCWSTR,
                open_mode,
                PIPE_TYPE_BYTE | PIPE_WAIT,
                PIPE_UNLIMITED_INSTANCES,
                PIPE_BUFFER,
                PIPE_BUFFER,
                0,
                std::ptr::null(),
            )
        };
        // SAFETY: 只在 CreateNamedPipeW 返回 INVALID_HANDLE_VALUE 时读取，中间没有其他 Win32 调用。
        if handle == INVALID_HANDLE_VALUE && unsafe { GetLastError() } == ERROR_INVALID_PARAMETER {
            open_mode = PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED;
            // SAFETY: 与首次创建相同：pipe_name 以 0 结尾且存活；此时句柄尚未成功创建。
            handle = unsafe {
                CreateNamedPipeW(
                    self.pipe_name.as_ptr() as PCWSTR,
                    open_mode,
                    PIPE_TYPE_BYTE | PIPE_WAIT,
                    PIPE_UNLIMITED_INSTANCES,
                    PIPE_BUFFER,
                    PIPE_BUFFER,
                    0,
                    std::ptr::null(),
                )
            };
        }
        if handle == INVALID_HANDLE_VALUE {
            return false;
        }
        let id = next_client_id();
        // SAFETY: handle 是新创建的有效管道句柄；iocp 由 Server 持有；完成键为连接 id。
        if unsafe { CreateIoCompletionPort(handle, self.iocp.get(), id.0 as usize, 0).is_null() } {
            // SAFETY: 关联失败后 handle 归本函数所有，关闭一次。
            unsafe { CloseHandle(handle) };
            return false;
        }
        // 同步完成不产生完成包：所有完成通知都由本文件显式投递，避免同一操作
        // 收到两个完成包。
        // SAFETY: handle 是已关联到 IOCP 的有效管道句柄；参数为合法模式位。
        unsafe {
            SetFileCompletionNotificationModes(handle, FILE_SKIP_COMPLETION_PORT_ON_SUCCESS as u8)
        };

        let ctx = Arc::new(ConnCtx::new(
            &*self.consumer,
            IoHandle::Pipe(RawHandle(handle)),
            id,
            self.options.read_chunk_size,
        ));
        self.idle_instances.fetch_add(1, Ordering::AcqRel);
        self.conns.lock().unwrap().insert(id, ctx.clone());
        self.queues
            .lock()
            .unwrap()
            .insert(id, Arc::new(Mutex::new(PerConnQueue::default())));

        // 空闲实例的第一次"读"就是 ConnectNamedPipe：完成键是实例自己的 id。
        let ov = ctx.read_ov();
        // SAFETY: ov 指向新建 ConnCtx 的 read_ov，此时没有任何 I/O 引用它；ConnectNamedPipe 要求全零 OVERLAPPED。
        unsafe { *ov = OVERLAPPED::default() };
        self.pending
            .lock()
            .unwrap()
            .insert(ov as usize, InFlight::Conn(ctx.clone()));
        // SAFETY: handle 有效；ov 已清零并挂入 pending 保活，ConnectNamedPipe 将异步使用它。
        let ok = unsafe { ConnectNamedPipe(handle, ov) };
        if ok == 0 {
            // SAFETY: 紧跟在返回失败的 ConnectNamedPipe 之后调用，读取本线程错误码。
            match unsafe { GetLastError() } {
                ERROR_PIPE_CONNECTED => {
                    // 客户端在 ConnectNamedPipe 之前就到了：补一个完成包。
                    // SAFETY: ERROR_PIPE_CONNECTED：客户端先到，由代码补投唯一完成包；ov 已登记，iocp 在运行期有效。
                    unsafe { PostQueuedCompletionStatus(self.iocp.get(), 0, id.0 as usize, ov) };
                }
                ERROR_IO_PENDING => {}
                _ => {
                    self.pending.lock().unwrap().remove(&(ov as usize));
                    self.close_conn(&ctx, false);
                    return false;
                }
            }
        }
        true
    }

    // -----------------------------------------------------------------------
    // I/O 投递
    // -----------------------------------------------------------------------

    fn register(&self, ov: *mut OVERLAPPED, ctx: &Arc<ConnCtx>) {
        self.pending
            .lock()
            .unwrap()
            .insert(ov as usize, InFlight::Conn(ctx.clone()));
    }

    fn unregister(&self, ov: *mut OVERLAPPED) {
        self.pending.lock().unwrap().remove(&(ov as usize));
    }

    fn post_read(&self, ctx: &Arc<ConnCtx>) {
        if !self.running.load(Ordering::Acquire) || ctx.closed.load(Ordering::Acquire) {
            return;
        }
        let ov = ctx.read_ov();
        // SAFETY: 上一次读已完成（或首次投递），此时没有在途读引用 read_ov，可安全重置。
        unsafe { *ov = OVERLAPPED::default() };
        let mut read = match ctx.read.lock() {
            Ok(read) => read,
            Err(_) => return,
        };
        let len = read.buf.len().min(MAX_IO_LEN) as u32;
        if len == 0 {
            return;
        }
        self.register(ov, ctx);
        match ctx.io {
            IoHandle::Socket(sock) => {
                let buf = WSABUF {
                    len,
                    buf: read.buf.as_mut_ptr(),
                };
                let mut received = 0u32;
                let mut flags = 0u32;
                // SAFETY: sock 是已建立的有效套接字；buf 指向读锁保护的 read.buf（ConnCtx 保活到完成包），长度已截到 u32；ov 已登记。
                let rc = unsafe { WSARecv(sock, &buf, 1, &mut received, &mut flags, ov, None) };
                if rc == SOCKET_ERROR {
                    // SAFETY: 紧跟在失败的 WSARecv 之后调用，读取本线程错误码。
                    let err = unsafe { WSAGetLastError() };
                    if err != WSA_IO_PENDING {
                        self.unregister(ov);
                        drop(read);
                        self.close_conn(ctx, false);
                    }
                    // 同步完成（rc == 0）时内核同样会排入完成包，不能补投。
                }
            }
            IoHandle::Pipe(handle) => {
                let mut got = 0u32;
                let ok =
                    // SAFETY: handle 是有效管道句柄；read.buf 由读锁保活且长度 ≥ len；ov 已登记。
                    unsafe { ReadFile(handle.get(), read.buf.as_mut_ptr(), len, &mut got, ov) };
                if ok != 0 {
                    // 跳过同步完成通知后，这次操作唯一的完成包由这里补投。
                    // SAFETY: ReadFile 同步成功（已设 SKIP_COMPLETION_PORT_ON_SUCCESS），必须在此补投唯一的完成包。
                    unsafe {
                        PostQueuedCompletionStatus(self.iocp.get(), got, ctx.id.0 as usize, ov)
                    };
                } else {
                    // SAFETY: 紧跟在失败的 ReadFile 之后调用，读取本线程错误码。
                    match unsafe { GetLastError() } {
                        ERROR_IO_PENDING => {}
                        // MORE_DATA：本次读已填满缓冲，按正常完成处理。
                        ERROR_MORE_DATA => {
                            // SAFETY: ERROR_MORE_DATA 表示本次已填满缓冲，按正常完成处理并补投完成包；ov 已登记。
                            unsafe {
                                PostQueuedCompletionStatus(
                                    self.iocp.get(),
                                    got,
                                    ctx.id.0 as usize,
                                    ov,
                                )
                            };
                        }
                        // 取消/句柄已关：完成包由取消路径负责，不再投递。
                        ERROR_OPERATION_ABORTED | ERROR_INVALID_HANDLE => {
                            self.unregister(ov);
                        }
                        _ => {
                            self.unregister(ov);
                            drop(read);
                            self.close_conn(ctx, false);
                        }
                    }
                }
            }
        }
    }

    /// 发起一次写（调用方持有 `ctx.write` 锁）。
    fn start_write(&self, ctx: &Arc<ConnCtx>, ws: &mut WriteState) -> bool {
        if ws.unsent == 0 {
            ws.writing = false;
            return true;
        }
        if ctx.closed.load(Ordering::Acquire) {
            ws.writing = false;
            return false;
        }
        let ov = ctx.write_ov();
        // SAFETY: 调用方持有写锁且 ws.writing 为 false，没有在途写引用 write_ov，可重置 OVERLAPPED。
        unsafe { *ov = OVERLAPPED::default() };
        let start = ws.off.min(ws.buf.len());
        let len = (ws.buf.len() - start).min(ws.unsent).min(MAX_IO_LEN);
        if len == 0 {
            ws.writing = false;
            return false;
        }
        // SAFETY: start ≤ buf.len() 且 len 已截到 buf 剩余长度；写路径持锁直到完成包收割，期间缓冲地址不变。
        let ptr = unsafe { ws.buf.as_ptr().add(start) };
        ws.writing = true;
        self.register(ov, ctx);
        let sent_ok = match ctx.io {
            IoHandle::Socket(sock) => {
                let buf = WSABUF {
                    len: len as u32,
                    buf: ptr as *mut u8,
                };
                let mut sent = 0u32;
                // SAFETY: sock 有效；wsabuf 指向 ws.buf 的合法区间（在途期间持锁不搬动缓冲）；ov 已登记。
                let rc = unsafe { WSASend(sock, &buf, 1, &mut sent, 0, ov, None) };
                if rc == SOCKET_ERROR {
                    // SAFETY: 紧跟在失败的 WSASend 之后调用，读取本线程错误码。
                    let err = unsafe { WSAGetLastError() };
                    err == WSA_IO_PENDING
                } else {
                    true
                }
            }
            IoHandle::Pipe(handle) => {
                let mut written = 0u32;
                // SAFETY: handle 是有效管道句柄；ptr/len 位于 ws.buf 内且写锁保证在途期间地址稳定；ov 已登记。
                let ok = unsafe { WriteFile(handle.get(), ptr, len as u32, &mut written, ov) };
                if ok != 0 {
                    // SAFETY: WriteFile 同步成功（已设 SKIP_COMPLETION_PORT_ON_SUCCESS），在此补投唯一完成包；ov 已登记。
                    unsafe {
                        PostQueuedCompletionStatus(self.iocp.get(), written, ctx.id.0 as usize, ov)
                    };
                    true
                } else {
                    // SAFETY: 紧跟在失败的 WriteFile 之后调用，读取本线程错误码。
                    let err = unsafe { GetLastError() };
                    err == ERROR_IO_PENDING
                }
            }
        };
        if !sent_ok {
            self.unregister(ov);
            ws.writing = false;
        }
        sent_ok
    }

    fn send_to_client_checked(&self, id: ClientId, payload: Vec<u8>) -> Result<(), TransportError> {
        use tyke_common::TransportError as Code;
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(TransportError::ProtocolCode(
                Code::AlreadyStopped,
                "server stopped".into(),
            ));
        }
        let Some(ctx) = self.conns.lock().ok().and_then(|m| m.get(&id).cloned()) else {
            return Err(TransportError::ProtocolCode(
                Code::NotFound,
                format!("client not found: {}", id.0),
            ));
        };
        if !ctx.connected.load(Ordering::Acquire) {
            return Err(TransportError::ProtocolCode(
                Code::NotConnected,
                format!("client not connected: {}", id.0),
            ));
        }
        if ctx.closed.load(Ordering::Acquire) || ctx.closing.load(Ordering::Acquire) {
            return Err(TransportError::ProtocolCode(
                Code::PeerClosed,
                format!("client already closed: {}", id.0),
            ));
        }
        let frames = tyke_protocol::encode_frames(&payload)?;
        let total: usize = frames.iter().map(Vec::len).sum();
        let cap = self.options.max_pending_write_bytes_per_client;
        let mut ws = match ctx.write.lock() {
            Ok(ws) => ws,
            Err(_) => {
                return Err(TransportError::ProtocolCode(
                    Code::WriteFailed,
                    format!("write state poisoned: {}", id.0),
                ));
            }
        };
        if ctx.closed.load(Ordering::Acquire) {
            return Err(TransportError::ProtocolCode(
                Code::PeerClosed,
                format!("client already closed: {}", id.0),
            ));
        }
        if cap != 0 && ws.pending() + total > cap {
            // 慢消费者：超限即关连接，不无限缓冲（与 C++/Go 一致）。
            drop(ws);
            self.close_conn(&ctx, false);
            return Err(TransportError::ProtocolCode(
                Code::Overloaded,
                format!("write queue full: {}", id.0),
            ));
        }
        let exempt = ctx.exempt.load(Ordering::Acquire);
        if !exempt {
            // 跨连接预算（服务端级 + 进程级）：拒绝只回 Overloaded，不关连接
            // （连接本身未必是慢消费者，是全局水位已满）。
            if !self.budget.write.try_reserve(total) {
                return Err(TransportError::ProtocolCode(
                    Code::Overloaded,
                    format!("server write budget exhausted: {}", id.0),
                ));
            }
            if !process_budget().try_reserve(total) {
                self.budget.write.release(total);
                return Err(TransportError::ProtocolCode(
                    Code::Overloaded,
                    format!("process write budget exhausted: {}", id.0),
                ));
            }
            ws.reserved += total;
        }
        for frame in &frames {
            ws.append(frame);
        }
        if ws.writing {
            return Ok(());
        }
        if !self.start_write(&ctx, &mut ws) {
            drop(ws);
            self.close_conn(&ctx, false);
            return Err(TransportError::ProtocolCode(
                Code::WriteFailed,
                format!("start write failed: {}", id.0),
            ));
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // 完成处理
    // -----------------------------------------------------------------------

    fn run_worker(&self) {
        loop {
            let wait = self.wait_ms();
            let mut bytes = 0u32;
            let mut key = 0usize;
            let mut ov: *mut OVERLAPPED = std::ptr::null_mut();
            // SAFETY: iocp 由 Server 持有，stop_impl 等 worker 退出后才关闭；输出参数均为有效栈变量。
            let ok = unsafe {
                GetQueuedCompletionStatus(self.iocp.get(), &mut bytes, &mut key, &mut ov, wait)
            };
            if ov.is_null() {
                // 唤醒包：只有在停止时才退出，运行期的杂散唤醒直接忽略。
                if key == 0 {
                    if !self.running.load(Ordering::Acquire) {
                        return;
                    }
                    continue;
                }
                if ok == 0 {
                    self.sweep_timeouts();
                    crate::dispatch::wake_deferred();
                }
                continue;
            }
            let entry = self
                .pending
                .lock()
                .ok()
                .and_then(|mut m| m.remove(&(ov as usize)));
            let Some(entry) = entry else {
                continue; // 已在本连接关闭/停止时收走
            };
            // accept 配额在取出完成包这一刻归还：成功、失败、取消三条路径都走这里，
            // 之后 `on_accept_complete` 里的 `ensure_accepts` 才能补投。
            if matches!(entry, InFlight::Accept(_)) {
                self.accepts_inflight.fetch_sub(1, Ordering::AcqRel);
            }
            // SAFETY: ok == 0 时 GetLastError 给出该完成包对应操作的错误码。
            if ok == 0 && unsafe { GetLastError() } == ERROR_OPERATION_ABORTED {
                // 被取消的 accept：`AcceptCtx` 没有 `Drop`，套接字必须在这里关掉，
                // 否则每次 `stop()` 泄漏 `listen_backlog` 个句柄。
                if let InFlight::Accept(accept) = &entry {
                    // SAFETY: 被取消的 accept 已从 pending 取出，不再有别的路径使用该套接字，在此关闭一次。
                    unsafe { closesocket(accept.sock) };
                }
                drop(entry);
                continue;
            }
            match entry {
                InFlight::Accept(accept) => self.on_accept_complete(&accept, ok != 0),
                InFlight::Conn(ctx) => {
                    if ctx.closed.load(Ordering::Acquire) {
                        continue; // 只在关闭后收割，不再驱动
                    }
                    if !ctx.connected.load(Ordering::Acquire) {
                        self.on_pipe_accept_complete(&ctx, ok != 0);
                        continue;
                    }
                    if ov == ctx.read_ov() {
                        self.on_read_complete(&ctx, bytes, ok != 0);
                    } else if ov == ctx.write_ov() {
                        self.on_write_complete(&ctx, bytes, ok != 0);
                    }
                }
            }
        }
    }

    fn on_accept_complete(&self, accept: &Arc<AcceptCtx>, ok: bool) {
        let running = self.running.load(Ordering::Acquire);
        if !ok || !running {
            // SAFETY: accept 已从 pending 取出，套接字归这里关闭一次。
            unsafe { closesocket(accept.sock) };
            self.ensure_accepts();
            return;
        }
        // listener 已关闭时不再接受新连接（停止路径另行取消在途 accept）。
        let listening = matches!(
            self.listener.lock().unwrap().as_ref(),
            Some(Listener::Socket(_))
        );
        if !listening {
            // SAFETY: accept 已从 pending 取出，套接字只在这里关闭一次。
            unsafe { closesocket(accept.sock) };
            return;
        }
        // AcceptEx 成功后必须把 accept 上下文交给新套接字，否则收发不可用。
        let mut self_sock = accept.sock;
        // SAFETY: AcceptEx 已成功，accept.sock 是有效新套接字；该选项要求传入 SOCKET 值指针。
        unsafe {
            setsockopt(
                accept.sock,
                SOL_SOCKET,
                SO_UPDATE_ACCEPT_CONTEXT,
                &mut self_sock as *mut SOCKET as *const u8,
                std::mem::size_of::<SOCKET>() as i32,
            )
        };
        let limit = self.options.max_connections;
        if !self.try_admit_connection(limit) {
            // SAFETY: 准入失败，accept 已从 pending 取出，套接字在这里关闭一次。
            unsafe { closesocket(accept.sock) };
            self.ensure_accepts();
            return;
        }
        let id = next_client_id();
        // SAFETY: accept.sock 是 AcceptEx 成功后的有效套接字；关联失败时句柄仍归本函数所有。
        if unsafe {
            CreateIoCompletionPort(accept.sock as HANDLE, self.iocp.get(), id.0 as usize, 0)
        }
        .is_null()
        {
            // SAFETY: 关联失败后关闭该套接字一次，并归还已占用的连接名额。
            unsafe { closesocket(accept.sock) };
            self.shared.connected.fetch_sub(1, Ordering::AcqRel);
            self.ensure_accepts();
            return;
        }
        let ctx = Arc::new(ConnCtx::new(
            &*self.consumer,
            IoHandle::Socket(accept.sock),
            id,
            self.options.read_chunk_size,
        ));
        ctx.connected.store(true, Ordering::Release);
        self.conns.lock().unwrap().insert(id, ctx.clone());
        self.queues
            .lock()
            .unwrap()
            .insert(id, Arc::new(Mutex::new(PerConnQueue::default())));
        if let Some(creds) = query_peer_pid_socket(accept.sock) {
            if let Ok(mut map) = self.shared.creds.lock() {
                map.insert(id, creds);
            }
        }
        self.ensure_accepts();
        self.post_read(&ctx);
    }

    fn on_pipe_accept_complete(&self, ctx: &Arc<ConnCtx>, ok: bool) {
        if !ok || !self.running.load(Ordering::Acquire) {
            self.close_conn(ctx, false);
            self.ensure_listen_instances();
            return;
        }
        // 连接数上限在"接受连接"处判定；超限只踢掉这一条。
        if !self.try_admit_connection(self.options.max_connections) {
            self.close_conn(ctx, false);
            self.ensure_listen_instances();
            return;
        }
        ctx.connected.store(true, Ordering::Release);
        self.idle_instances.fetch_sub(1, Ordering::AcqRel);
        if let Ok(mut read) = ctx.read.lock() {
            if read.buf.len() < self.options.read_chunk_size {
                read.buf.resize(self.options.read_chunk_size, 0);
            }
        }
        self.ensure_listen_instances();
        if let IoHandle::Pipe(handle) = ctx.io {
            let mut pid = 0u32;
            // SAFETY: handle 是有效管道句柄；pid 是有效栈变量，成功时由内核写入。
            if unsafe { GetNamedPipeClientProcessId(handle.get(), &mut pid) } != 0 {
                if let Ok(mut map) = self.shared.creds.lock() {
                    map.insert(
                        ctx.id,
                        PeerCredentials {
                            pid,
                            uid: 0,
                            gid: 0,
                        },
                    );
                }
            }
        }
        self.post_read(ctx);
    }

    fn on_read_complete(&self, ctx: &Arc<ConnCtx>, bytes: u32, ok: bool) {
        if ctx.lingering() {
            // 过载回包已发出并 FIN：对端后续写入直接丢弃，等对端关闭；失败/EOF 都收尾。
            if !ok || bytes == 0 {
                self.close_conn(ctx, true);
            } else {
                self.post_read(ctx);
            }
            return;
        }
        // 任何失败都按断开处理：MORE_DATA 已在投递处转成正常完成包，
        // 其余错误（含取消）交由关闭路径收尾。
        if !ok {
            self.close_conn(ctx, false);
            return;
        }
        if bytes == 0 {
            self.close_conn(ctx, false);
            return;
        }
        let mut read = match ctx.read.lock() {
            Ok(read) => read,
            Err(_) => return,
        };
        if let Ok(mut last) = ctx.last_read.lock() {
            *last = Instant::now();
        }
        let n = (bytes as usize).min(read.buf.len());
        let ReadState { state, raw, buf } = &mut *read;
        raw.extend_from_slice(&buf[..n]);

        let queue = self
            .queues
            .lock()
            .ok()
            .and_then(|m| m.get(&ctx.id).cloned());
        let Some(queue) = queue else {
            drop(read);
            self.close_conn(ctx, false);
            return;
        };
        let Some(handler) = self.handler.lock().ok().and_then(|g| g.clone()) else {
            drop(read);
            self.close_conn(ctx, false);
            return;
        };
        let mut dispatch = HandlerDispatch {
            id: ctx.id,
            queue: &queue,
            handler: &handler,
            max_msgs: self.options.max_pending_msgs_per_client,
            max_bytes: self.options.max_pending_bytes_per_client,
            budget: &self.budget.dispatch,
            exempt: ctx.exempt.load(Ordering::Acquire),
            process: process_budget(),
            overflow: None,
        };
        let consumed = self
            .consumer
            .consume_server(&mut **state, raw, &mut dispatch);
        // 必须在上锁期间之外的 `post_read` 之前释放：`post_read` 会再取同一把锁。
        drop(read);
        if consumed {
            self.post_read(ctx);
            return;
        }
        // 队列超限：先回过载包（若业务层愿意给），再停止读、写完即关。
        if let Some(raw) = dispatch.overflow.take() {
            if self.begin_overload_close(ctx, &raw) {
                return;
            }
        }
        self.close_conn(ctx, false);
    }

    /// 读侧队列超限的收尾：调业务钩子拿回包 → 不再挂读 → 待写排空后关闭。
    fn begin_overload_close(&self, ctx: &Arc<ConnCtx>, raw: &[u8]) -> bool {
        let Some(hook) = self.overload.lock().ok().and_then(|g| g.clone()) else {
            return false;
        };
        let Some(reply) = hook(ctx.id, raw) else {
            return false;
        };
        let Ok(frames) = tyke_protocol::encode_frames(&reply) else {
            return false;
        };
        let mut ws = match ctx.write.lock() {
            Ok(ws) => ws,
            Err(_) => return false,
        };
        for frame in &frames {
            ws.append(frame);
        }
        ctx.closing.store(true, Ordering::Release);
        if ws.writing {
            return true;
        }
        self.start_write(ctx, &mut ws)
    }

    fn on_write_complete(&self, ctx: &Arc<ConnCtx>, bytes: u32, ok: bool) {
        if !ok {
            self.close_conn(ctx, false);
            return;
        }
        let mut ws = match ctx.write.lock() {
            Ok(ws) => ws,
            Err(_) => return,
        };
        let sent = bytes as usize;
        if sent <= ws.off + ws.unsent {
            ws.off += sent;
            ws.unsent -= sent;
        } else {
            ws.off = 0;
            ws.unsent = 0;
        }
        ws.writing = false;
        if ws.unsent == 0 {
            ws.off = 0;
            ws.buf.clear();
            ws.since = None;
        }
        self.release_write_budget(&mut ws, sent);
        let drained = ws.unsent == 0;
        let mut failed = false;
        if !drained {
            failed = !self.start_write(ctx, &mut ws);
        }
        drop(ws);
        if failed {
            self.close_conn(ctx, false);
            return;
        }
        if drained && ctx.closing.load(Ordering::Acquire) {
            if self.begin_linger(ctx) {
                return;
            }
            self.close_conn(ctx, true);
        }
    }

    /// 过载回包写完后的收尾：套接字先关发送方向让回包与 FIN 送达对端，接收方向
    /// 保持开启并继续排空对端写入，直到对端关闭或超时兜底。带未读数据直接关闭
    /// 套接字会对对端发 RST，把已送达对端收包缓冲里的回包一起丢掉，所以这里
    /// 不立即关闭。返回 `false` 表示调用方应直接关闭连接。
    fn begin_linger(&self, ctx: &Arc<ConnCtx>) -> bool {
        if !matches!(ctx.io, IoHandle::Socket(_)) || !self.running.load(Ordering::Acquire) {
            return false;
        }
        let Ok(mut slot) = ctx.linger_since.lock() else {
            return false;
        };
        if slot.is_some() {
            return true;
        }
        // `close_conn` 先置 `closed` 再取这把锁；在锁内复查，保证不会向已关闭的句柄
        // 调用 `shutdown`（`close_conn` 会等锁释放后才 `closesocket`）。
        if ctx.closed.load(Ordering::Acquire) {
            return false;
        }
        *slot = Some(Instant::now());
        self.lingering.fetch_add(1, Ordering::AcqRel);
        // 持锁期间 `close_conn` 无法进入关闭阶段，`shutdown` 不会落在已关闭的句柄上。
        ctx.io.shutdown_send();
        drop(slot);
        self.post_read(ctx);
        true
    }

    // -----------------------------------------------------------------------
    // 关闭与停止
    // -----------------------------------------------------------------------

    /// 归还 `n` 字节写预算（不超过该连接已占用的写额度）。
    fn release_write_budget(&self, ws: &mut WriteState, n: usize) {
        let n = n.min(ws.reserved);
        if n == 0 {
            return;
        }
        ws.reserved -= n;
        release_budget(&self.budget.write, process_budget(), n);
    }

    fn close_conn(&self, ctx: &Arc<ConnCtx>, drop_queued: bool) {
        if ctx.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        // 取消在途 I/O；完成包会稍后到达并释放上下文（上下文仍挂在 `pending` 里）。
        ctx.io.cancel(ctx.read_ov());
        ctx.io.cancel(ctx.write_ov());
        // 写缓冲在途时不清空：内核仍在从它读，释放要等完成包收割之后。
        if let Ok(mut ws) = ctx.write.lock() {
            ws.clear();
            let reserved = std::mem::take(&mut ws.reserved);
            release_budget(&self.budget.write, process_budget(), reserved);
        }
        let connected = ctx.connected.load(Ordering::Acquire);
        let was_lingering = ctx
            .linger_since
            .lock()
            .map(|mut slot| slot.take().is_some())
            .unwrap_or(false);
        if was_lingering {
            self.lingering.fetch_sub(1, Ordering::AcqRel);
        }
        ctx.io.close(connected);

        self.conns.lock().unwrap().remove(&ctx.id);
        if connected {
            self.shared.connected.fetch_sub(1, Ordering::AcqRel);
        } else {
            self.idle_instances.fetch_sub(1, Ordering::AcqRel);
        }
        if let Some(queue) = self.queues.lock().unwrap().remove(&ctx.id) {
            // `closed` 只拒收新消息；关闭前已完整收到的条目仍由排空任务交付
            // （对齐 C++ `DropPartial()`），整体停止时才连队列一起丢弃。
            close_queue(&queue, drop_queued, &self.budget.dispatch, process_budget());
        }
        if let Ok(mut map) = self.shared.creds.lock() {
            map.remove(&ctx.id);
        }
    }

    fn sweep_timeouts(&self) {
        let now = Instant::now();
        let conns: Vec<Arc<ConnCtx>> = match self.conns.lock() {
            Ok(map) => map.values().cloned().collect(),
            Err(_) => return,
        };
        for ctx in conns {
            if ctx.closed.load(Ordering::Acquire) || !ctx.connected.load(Ordering::Acquire) {
                continue;
            }
            let closing = ctx.closing.load(Ordering::Acquire);
            if let Some(since) = ctx.linger_since.lock().ok().and_then(|slot| *slot) {
                if now.duration_since(since) > LINGER_CLOSE_TIMEOUT {
                    self.close_conn(&ctx, true);
                    continue;
                }
            }
            if !closing {
                if let Some(idle) = self.options.idle_timeout {
                    let expired = ctx
                        .last_read
                        .lock()
                        .map(|last| now.duration_since(*last) > idle)
                        .unwrap_or(false);
                    if expired {
                        self.close_conn(&ctx, false);
                        continue;
                    }
                }
            }
            if let Some(limit) = self.options.write_timeout {
                let stuck = ctx
                    .write
                    .lock()
                    .map(|ws| {
                        ws.pending() > 0
                            && ws
                                .since
                                .map(|since| now.duration_since(since) > limit)
                                .unwrap_or(false)
                    })
                    .unwrap_or(false);
                if stuck {
                    self.close_conn(&ctx, false);
                }
            }
        }
    }

    fn stop_impl(&self) {
        if self.shared.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.running.store(false, Ordering::Release);

        // 1) 取消所有在途 accept，再关 listener：先取消后关，完成包才有据可依。
        let accepts: Vec<Arc<AcceptCtx>> = match self.pending.lock() {
            Ok(map) => map
                .values()
                .filter_map(|entry| match entry {
                    InFlight::Accept(accept) => Some(accept.clone()),
                    InFlight::Conn(_) => None,
                })
                .collect(),
            Err(_) => Vec::new(),
        };
        for accept in &accepts {
            // SAFETY: listener 此时尚未关闭（下一步才取出）；accept.ov 是已投递 AcceptEx 的 OVERLAPPED，由 pending 保活。
            unsafe { CancelIoEx(self.listener_handle(), accept.ov()) };
        }
        {
            let mut slot = self.listener.lock().unwrap();
            if let Some(Listener::Socket(sock)) = slot.take() {
                // SAFETY: sock 从 listener 槽中取出，句柄归本函数所有且只关闭一次；在途 accept 已取消。
                unsafe { closesocket(sock) };
            }
        }

        // 2) 拆掉所有连接（含空闲管道实例）。
        let conns: Vec<Arc<ConnCtx>> = match self.conns.lock() {
            Ok(map) => map.values().cloned().collect(),
            Err(_) => Vec::new(),
        };
        for ctx in conns {
            self.close_conn(&ctx, true);
        }

        // 3) 唤醒并等待完成处理线程（只唤醒真正启动了的 worker）。
        let spawned = self.workers.lock().map(|w| w.len()).unwrap_or(0);
        for _ in 0..spawned {
            // SAFETY: iocp 有效；为每个 worker 投递一个 ov 为空的唤醒包（key 0）。
            unsafe {
                PostQueuedCompletionStatus(self.iocp.get(), 0, 0, std::ptr::null());
            }
        }
        let workers = match self.workers.lock() {
            Ok(mut workers) => std::mem::take(&mut *workers),
            Err(_) => Vec::new(),
        };
        for join in workers {
            let _ = join.join();
        }

        // 4) 收割剩余完成包；逾期未收的移入 orphans，绝不提前释放。
        self.reap_outstanding();

        // worker 已全部退出：释放业务回调，断开"回调捕获 ServerHandle"形成的引用环。
        if let Ok(mut slot) = self.handler.lock() {
            slot.take();
        }
        if let Ok(mut slot) = self.overload.lock() {
            slot.take();
        }

        self.shared.listening.store(false, Ordering::Release);
        self.shared.connected.store(0, Ordering::Release);
        for queue in self.queues.lock().unwrap().values() {
            close_queue(queue, true, &self.budget.dispatch, process_budget());
        }
        self.queues.lock().unwrap().clear();
        self.shared.creds.lock().unwrap().clear();

        // SAFETY: 所有 worker 已 join，在途完成包已收割或移入 orphans；iocp 句柄归 Server 所有，在此关闭一次。
        unsafe { CloseHandle(self.iocp.get()) };
        // AF_UNIX 的套接字文件不会自动删除，下一次 bind 会撞 WJSAEADDRINUSE。
        self.remove_socket_file();
    }

    /// listener 的句柄形态（取消 accept 用）。listener 已关闭时返回空句柄。
    fn listener_handle(&self) -> HANDLE {
        match self.listener.lock().unwrap().as_ref() {
            Some(Listener::Socket(sock)) => *sock as HANDLE,
            _ => std::ptr::null_mut(),
        }
    }

    fn remove_socket_file(&self) {
        let path = match self.sock_path.lock() {
            Ok(mut slot) => slot.take(),
            Err(_) => None,
        };
        if let Some(path) = path {
            let _ = std::fs::remove_file(path);
        }
    }

    fn reap_outstanding(&self) {
        let deadline = Instant::now() + REAP_BUDGET;
        loop {
            let outstanding = self.pending.lock().map(|m| m.len()).unwrap_or(0);
            if outstanding == 0 {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline - now;
            let slice = remaining.min(Duration::from_millis(100)).as_millis() as u32;
            let mut bytes = 0u32;
            let mut key = 0usize;
            let mut ov: *mut OVERLAPPED = std::ptr::null_mut();
            // SAFETY: iocp 在 stop_impl 末尾才关闭，此处仍有效；slice 为正毫秒数；输出参数为有效栈变量。
            unsafe {
                GetQueuedCompletionStatus(self.iocp.get(), &mut bytes, &mut key, &mut ov, slice);
            }
            if !ov.is_null() {
                let entry = self.pending.lock().unwrap().remove(&(ov as usize));
                // 停止路径收回的 accept 不会进 `run_worker`，套接字要在这里关。
                if let Some(InFlight::Accept(accept)) = entry {
                    // SAFETY: 从 pending 取出的 accept 不再被 worker 使用，套接字在这里关闭一次。
                    unsafe { closesocket(accept.sock) };
                }
            }
        }
        let leftovers: Vec<InFlight> = match self.pending.lock() {
            Ok(mut map) => map.drain().map(|(_, entry)| entry).collect(),
            Err(_) => Vec::new(),
        };
        if leftovers.is_empty() {
            return;
        }
        let mut orphans = self.orphans.lock().unwrap();
        for entry in leftovers {
            if let InFlight::Accept(accept) = &entry {
                // SAFETY: 逾期未收的 accept 已从 pending 移出；关闭套接字取消残留 AcceptEx，AcceptCtx 随 orphans 保活。
                unsafe { closesocket(accept.sock) };
            }
            orphans.push(entry);
        }
    }
}

/// 通过 `SIO_AF_UNIX_GETPEERPID` 取对端 pid。
fn query_peer_pid_socket(sock: SOCKET) -> Option<PeerCredentials> {
    let mut pid = 0u32;
    let mut returned = 0u32;
    // SAFETY: sock 是已连接的 AF_UNIX 套接字；输入为空，pid/returned 是有效栈变量且大小匹配。
    let rc = unsafe {
        WSAIoctl(
            sock,
            SIO_AF_UNIX_GETPEERPID,
            std::ptr::null(),
            0,
            &mut pid as *mut u32 as *mut _,
            std::mem::size_of::<u32>() as u32,
            &mut returned,
            std::ptr::null_mut(),
            None,
        )
    };
    if rc != 0 {
        return None;
    }
    Some(PeerCredentials {
        pid,
        uid: 0,
        gid: 0,
    })
}

// ---------------------------------------------------------------------------
// 客户端
// ---------------------------------------------------------------------------

/// 客户端的一条阻塞式连接，供 [`crate::MessageStream`] 使用。
///
/// AF_UNIX 与命名管道共用同一形状：每次读/写一个手动复位事件 + 栈上
/// `OVERLAPPED`，等事件带超时；超时先取消并收割该操作，再返回
/// `WouldBlock`——栈上内存绝不会在返回后被内核改写。
pub struct ClientStream {
    kind: Kind,
    event: RawHandle,
    /// 超时以毫秒存进原子量（`NO_TIMEOUT` = 一直阻塞），
    /// `set_read_timeout` 因此可以只借 `&self`（与 Linux 后端签名一致）。
    read_timeout: AtomicU64,
    write_timeout: AtomicU64,
    backend: Backend,
    server_name: String,
}

/// `read_timeout`/`write_timeout` 表示"不超时"的哨兵值。
const NO_TIMEOUT: u64 = u64::MAX;

enum Kind {
    Socket(SOCKET),
    Pipe(RawHandle),
}

impl ClientStream {
    /// 连接 `server_name`：AF_UNIX 可用时连套接字文件，否则连命名管道。
    pub fn connect(server_name: &str) -> Result<Self, TransportError> {
        validate_server_name(server_name)?;
        if !ensure_winsock() {
            return Err(TransportError::Io(io::Error::other("WSAStartup failed")));
        }
        let backend = if af_unix_available() {
            Backend::AfUnix
        } else {
            Backend::Pipe
        };
        // SAFETY: 匿名事件对象创建，参数均为常量或空指针；返回句柄由调用方判空。
        let event = unsafe { CreateEventW(std::ptr::null(), TRUE, 0, std::ptr::null()) };
        if event.is_null() {
            return Err(io_error("CreateEventW"));
        }
        let kind = match backend {
            Backend::AfUnix => match connect_af_unix(server_name) {
                Ok(sock) => Kind::Socket(sock),
                Err(e) => {
                    // SAFETY: event 是本函数刚创建的有效事件句柄，连接失败路径上只关闭一次。
                    unsafe { CloseHandle(event) };
                    return Err(e);
                }
            },
            Backend::Pipe => match connect_pipe(server_name) {
                Ok(handle) => Kind::Pipe(RawHandle(handle)),
                Err(e) => {
                    // SAFETY: 连接失败路径上关闭本函数创建的 event，只关闭一次。
                    unsafe { CloseHandle(event) };
                    return Err(e);
                }
            },
        };
        Ok(Self {
            kind,
            event: RawHandle(event),
            read_timeout: AtomicU64::new(NO_TIMEOUT),
            write_timeout: AtomicU64::new(CLIENT_WRITE_TIMEOUT.as_millis() as u64),
            backend,
            server_name: server_name.to_owned(),
        })
    }

    /// 设置读超时（`None` = 一直阻塞）；超时后 `read` 返回 `WouldBlock`。
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        Self::store_timeout(&self.read_timeout, timeout);
        Ok(())
    }

    /// 设置写超时（默认 10s）；超时后 `write` 返回 `WouldBlock`。
    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        Self::store_timeout(&self.write_timeout, timeout);
        Ok(())
    }

    fn store_timeout(slot: &AtomicU64, timeout: Option<Duration>) {
        let value = match timeout {
            Some(d) => d.as_millis().min(NO_TIMEOUT as u128 - 1) as u64,
            None => NO_TIMEOUT,
        };
        slot.store(value, Ordering::Release);
    }

    fn load_timeout(slot: &AtomicU64) -> Option<Duration> {
        let value = slot.load(Ordering::Acquire);
        if value == NO_TIMEOUT {
            None
        } else {
            Some(Duration::from_millis(value))
        }
    }

    /// 关闭一个方向。命名管道没有半关闭，`Both` 之外的方向是空操作。
    pub fn shutdown(&self, how: std::net::Shutdown) {
        let Kind::Socket(sock) = self.kind else {
            return;
        };
        let flag = match how {
            std::net::Shutdown::Read => SD_RECEIVE,
            std::net::Shutdown::Write => SD_SEND,
            std::net::Shutdown::Both => SD_BOTH,
        };
        // SAFETY: sock 是 self.kind 持有的有效套接字。
        unsafe { shutdown(sock, flag) };
    }

    /// 一次读或写。
    fn overlapped_io(&mut self, buf: &mut [u8], write: bool) -> io::Result<usize> {
        // SAFETY: event 是 ClientStream 持有的有效手动复位事件句柄。
        unsafe { ResetEvent(self.event.get()) };
        let mut ov = OVERLAPPED {
            hEvent: self.event.get(),
            ..Default::default()
        };
        let len = buf.len().min(MAX_IO_LEN) as u32;
        let handle = match self.kind {
            Kind::Socket(sock) => sock as HANDLE,
            Kind::Pipe(handle) => handle.get(),
        };
        let timeout = if write {
            Self::load_timeout(&self.write_timeout)
        } else {
            Self::load_timeout(&self.read_timeout)
        };

        let issued: Result<(), io::Error> = match self.kind {
            Kind::Socket(sock) => {
                let mut transferred = 0u32;
                let rc = if write {
                    let wsabuf = WSABUF {
                        len,
                        buf: buf.as_mut_ptr(),
                    };
                    // SAFETY: sock 是已连接的有效套接字；wsabuf 指向 buf（调用期间有效）；ov 为栈变量，返回前已完成或被取消收割。
                    unsafe { WSASend(sock, &wsabuf, 1, &mut transferred, 0, &mut ov, None) }
                } else {
                    let wsabuf = WSABUF {
                        len,
                        buf: buf.as_mut_ptr(),
                    };
                    let mut flags = 0u32;
                    // SAFETY: 同 WSASend：sock、wsabuf 有效；ov 为栈变量，返回前已完成或被取消收割。
                    unsafe {
                        WSARecv(
                            sock,
                            &wsabuf,
                            1,
                            &mut transferred,
                            &mut flags,
                            &mut ov,
                            None,
                        )
                    }
                };
                if rc == SOCKET_ERROR {
                    // SAFETY: 紧跟在失败的 WSASend/WSARecv 之后调用，读取本线程错误码。
                    let err = unsafe { WSAGetLastError() };
                    if err == WSA_IO_PENDING {
                        Ok(())
                    } else {
                        Err(socket_error(err))
                    }
                } else {
                    // 同步完成：AF_UNIX 不设 SKIP_COMPLETION_PORT_ON_SUCCESS，
                    // 但客户端没挂 IOCP，完成状态以 OVERLAPPED 为准，直接取结果
                    // 即可（GetOverlappedResult 在已完成时立即返回）。
                    Ok(())
                }
            }
            Kind::Pipe(handle) => {
                let mut transferred = 0u32;
                let ok = if write {
                    // SAFETY: handle 是有效管道句柄；buf 在等待期间有效；ov 为栈变量，返回前已完成或被取消收割。
                    unsafe { WriteFile(handle.get(), buf.as_ptr(), len, &mut transferred, &mut ov) }
                } else {
                    // SAFETY: 同 WriteFile：handle 与 buf 有效；ov 为栈变量，返回前已完成或被取消收割。
                    unsafe {
                        ReadFile(
                            handle.get(),
                            buf.as_mut_ptr(),
                            len,
                            &mut transferred,
                            &mut ov,
                        )
                    }
                };
                if ok != 0 {
                    Ok(())
                } else {
                    // SAFETY: 紧跟在失败的 WriteFile/ReadFile 之后调用，读取本线程错误码。
                    let err = unsafe { GetLastError() };
                    if err == ERROR_IO_PENDING || err == ERROR_MORE_DATA {
                        Ok(())
                    } else {
                        Err(io::Error::from_raw_os_error(err as i32))
                    }
                }
            }
        };
        issued?;

        // SAFETY: event 是有效事件句柄；等待超时后下面会取消并收割该操作。
        let wait = unsafe { WaitForSingleObject(self.event.get(), wait_ms(timeout)) };
        if wait != WAIT_OBJECT_0 {
            // 超时/失败：取消并**收割**这条操作，保证栈上的 OVERLAPPED 返回前
            // 不再被内核写。
            // SAFETY: 等待超时或失败时取消该 I/O 并阻塞到它真正结束，保证栈上的 ov 与 buf 返回后不再被内核访问。
            unsafe {
                CancelIoEx(handle, &ov);
                let mut discarded = 0u32;
                GetOverlappedResult(handle, &ov, &mut discarded, TRUE);
            }
            if wait == WAIT_TIMEOUT {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "I/O timeout"));
            }
            return Err(io::Error::last_os_error());
        }

        let mut transferred = 0u32;
        // SAFETY: 事件已 signaled，操作已完成；handle 与 ov 均有效。
        let ok = unsafe { GetOverlappedResult(handle, &ov, &mut transferred, 0) };
        if ok == 0 {
            // SAFETY: 紧跟在失败的 GetOverlappedResult 之后调用，读取本线程错误码。
            let err = unsafe { GetLastError() };
            if err == ERROR_MORE_DATA {
                return Ok(transferred as usize);
            }
            return Err(io::Error::from_raw_os_error(err as i32));
        }
        Ok(transferred as usize)
    }
}

impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.overlapped_io(buf, false)
    }
}

impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // `Write::write` 必须接受不可变切片，但重叠 I/O 需要可写指针；
        // 内核只读这段内存，因此转为 `*mut u8` 是安全的。
        // SAFETY: 只用于写路径：内核只读这段内存，overlapped_io(write=true) 不写切片；长度与 buf 相同。
        let slice = unsafe { std::slice::from_raw_parts_mut(buf.as_ptr() as *mut u8, buf.len()) };
        self.overlapped_io(slice, true)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for ClientStream {
    fn drop(&mut self) {
        match self.kind {
            // SAFETY: sock 是 ClientStream 持有的有效套接字，Drop 只执行一次。
            Kind::Socket(sock) => unsafe {
                // 先只关发送方向，让已排进内核的字节送达；再 linger 1 秒关闭。
                shutdown(sock, SD_SEND);
                let linger = LINGER {
                    l_onoff: 1,
                    l_linger: 1,
                };
                setsockopt(
                    sock,
                    SOL_SOCKET,
                    windows_sys::Win32::Networking::WinSock::SO_LINGER,
                    &linger as *const LINGER as *const u8,
                    std::mem::size_of::<LINGER>() as i32,
                );
                closesocket(sock);
            },
            // SAFETY: handle 是 ClientStream 持有的有效管道句柄，Drop 只执行一次。
            Kind::Pipe(handle) => unsafe {
                CloseHandle(handle.get());
            },
        }
        // SAFETY: event 是 ClientStream 持有的有效事件句柄，Drop 只执行一次。
        unsafe { CloseHandle(self.event.get()) };
    }
}

impl std::fmt::Debug for ClientStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientStream")
            .field(
                "backend",
                &match self.backend {
                    Backend::AfUnix => "af_unix",
                    Backend::Pipe => "pipe",
                },
            )
            .field("server", &self.server_name)
            .finish()
    }
}

fn socket_error(err: i32) -> io::Error {
    match err {
        WSAECONNRESET => io::Error::from(io::ErrorKind::ConnectionReset),
        WSAECONNABORTED => io::Error::from(io::ErrorKind::ConnectionAborted),
        WSAETIMEDOUT => io::Error::new(io::ErrorKind::TimedOut, "connection timed out"),
        _ => io::Error::from_raw_os_error(err),
    }
}

fn connect_af_unix(server_name: &str) -> Result<SOCKET, TransportError> {
    let connect_ex = extensions()
        .connect_ex
        .ok_or_else(|| io_error("ConnectEx is not available"))?;
    let path = af_unix_path(server_name).map_err(TransportError::Io)?;
    let (addr, len) = build_unix_addr(&path).map_err(TransportError::Io)?;
    let sock = create_unix_socket();
    if sock == INVALID_SOCKET {
        return Err(io_error("WSASocketW(AF_UNIX)"));
    }
    // ConnectEx 要求套接字先绑定；只给 family 的匿名绑定不会创建文件。
    let local = SOCKADDR_UN {
        sun_family: AF_UNIX as ADDRESS_FAMILY,
        ..Default::default()
    };
    let local_len = std::mem::offset_of!(SOCKADDR_UN, sun_path) as i32;
    // SAFETY: sock 是新建的有效 AF_UNIX 套接字；local 已初始化（仅 family）；local_len 为 sun_path 偏移。
    let bound = unsafe {
        bind(
            sock,
            &local as *const SOCKADDR_UN as *const SOCKADDR,
            local_len,
        )
    };
    if bound != 0 {
        // SAFETY: 紧跟在失败的 bind 之后调用，读取本线程错误码。
        let err = unsafe { WSAGetLastError() };
        // SAFETY: bind 失败后 sock 归本函数所有，关闭一次。
        unsafe { closesocket(sock) };
        return Err(TransportError::Io(socket_error(err)));
    }

    // SAFETY: 匿名事件对象创建，参数均为常量或空指针；返回句柄由调用方判空。
    let event = unsafe { CreateEventW(std::ptr::null(), TRUE, 0, std::ptr::null()) };
    if event.is_null() {
        // SAFETY: 事件创建失败，sock 归本函数所有，关闭一次。
        unsafe { closesocket(sock) };
        return Err(io_error("CreateEventW"));
    }
    let mut ov = OVERLAPPED {
        hEvent: event,
        ..Default::default()
    };
    // SAFETY: connect_ex 是 WSAIoctl 取得的有效扩展指针；sock 已 bind；addr/len 有效；ov 为栈变量且返回前已完成或被取消收割。
    let ok = unsafe {
        connect_ex(
            sock,
            &addr as *const SOCKADDR_UN as *const SOCKADDR,
            len,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            &mut ov,
        )
    };
    let mut result = Ok(());
    if ok == 0 {
        // SAFETY: 紧跟在返回失败的 connect_ex 之后调用，读取本线程错误码。
        let err = unsafe { WSAGetLastError() };
        if err != WSA_IO_PENDING {
            result = Err(socket_error(err));
        } else {
            let timeout = wait_ms(Some(CLIENT_CONNECT_TIMEOUT));
            // SAFETY: event 是有效事件句柄。
            let wait = unsafe { WaitForSingleObject(event, timeout) };
            if wait != WAIT_OBJECT_0 {
                // SAFETY: 等待超时或失败时取消并收割 ConnectEx，保证栈上的 ov 返回后不再被内核访问。
                unsafe {
                    CancelIoEx(sock as HANDLE, &ov);
                    let mut discarded = 0u32;
                    GetOverlappedResult(sock as HANDLE, &ov, &mut discarded, TRUE);
                }
                result = if wait == WAIT_TIMEOUT {
                    Err(io::Error::new(io::ErrorKind::TimedOut, "connect timeout"))
                } else {
                    Err(io::Error::last_os_error())
                };
            } else {
                let mut transferred = 0u32;
                // SAFETY: 事件已 signaled，连接已完成；sock 与 ov 均有效。
                if unsafe { GetOverlappedResult(sock as HANDLE, &ov, &mut transferred, 0) } == 0 {
                    // SAFETY: 紧跟在失败的 GetOverlappedResult 之后调用，读取本线程错误码。
                    let err = unsafe { GetLastError() };
                    result = Err(io::Error::from_raw_os_error(err as i32));
                }
            }
        }
    }
    // SAFETY: event 是本函数创建的句柄，此处关闭一次。
    unsafe { CloseHandle(event) };
    if let Err(e) = result {
        // SAFETY: 连接失败，sock 归本函数所有，关闭一次。
        unsafe { closesocket(sock) };
        return Err(TransportError::Io(e));
    }
    // ConnectEx 成功后必须把连接上下文交给套接字，否则收发不可用。
    let mut self_sock = sock;
    // SAFETY: ConnectEx 已成功；该选项要求传入 SOCKET 值指针。
    unsafe {
        setsockopt(
            sock,
            SOL_SOCKET,
            SO_UPDATE_CONNECT_CONTEXT,
            &mut self_sock as *mut SOCKET as *const u8,
            std::mem::size_of::<SOCKET>() as i32,
        )
    };
    Ok(sock)
}

fn connect_pipe(server_name: &str) -> Result<HANDLE, TransportError> {
    let name = pipe_path(server_name);
    let deadline = Instant::now() + CLIENT_CONNECT_TIMEOUT;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let wait_ms = remaining.as_millis().min(INFINITE as u128) as u32;
        // SAFETY: name 是以 0 结尾的 UTF-16 管道路径且调用期间存活。
        unsafe { WaitNamedPipeW(name.as_ptr() as PCWSTR, wait_ms) };
        // SAFETY: name 同上；其余参数为常量，返回句柄由调用方检查。
        let handle = unsafe {
            CreateFileW(
                name.as_ptr() as PCWSTR,
                0x8000_0000 | 0x4000_0000, // GENERIC_READ | GENERIC_WRITE
                0,                         // 独占：一个实例服务一条连接
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_OVERLAPPED,
                std::ptr::null_mut(),
            )
        };
        if handle != INVALID_HANDLE_VALUE {
            // 字节模式：消息边界由 tyke 帧提供，管道层不做消息模式分组。
            let mode = PIPE_READMODE_BYTE;
            // SAFETY: handle 是本函数刚打开的有效管道句柄；mode 为有效栈变量。
            unsafe {
                SetNamedPipeHandleState(handle, &mode, std::ptr::null(), std::ptr::null());
            }
            return Ok(handle);
        }
        // SAFETY: 紧跟在失败的 CreateFileW 之后调用，读取本线程错误码。
        let err = unsafe { GetLastError() };
        // 实例在等待与打开之间被抢走：退避后重试，直到截止时间。
        if err == ERROR_PIPE_BUSY && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
            continue;
        }
        return Err(TransportError::Io(io::Error::other(format!(
            "connect to pipe '{server_name}' failed: error {err}"
        ))));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Barrier;

    #[test]
    fn admit_one_respects_limit_under_contention() {
        const THREADS: usize = 16;
        const LIMIT: usize = 4;
        for _ in 0..64 {
            let count = Arc::new(AtomicUsize::new(0));
            let barrier = Arc::new(Barrier::new(THREADS));
            let admitted = Arc::new(AtomicUsize::new(0));
            let threads: Vec<_> = (0..THREADS)
                .map(|_| {
                    let count = count.clone();
                    let barrier = barrier.clone();
                    let admitted = admitted.clone();
                    std::thread::spawn(move || {
                        barrier.wait();
                        if admit_one(&count, LIMIT) {
                            admitted.fetch_add(1, Ordering::Relaxed);
                        }
                    })
                })
                .collect();
            for t in threads {
                t.join().unwrap();
            }
            assert_eq!(admitted.load(Ordering::Relaxed), LIMIT);
            assert_eq!(count.load(Ordering::Acquire), LIMIT);
        }
    }

    #[test]
    fn admit_one_without_limit_always_admits() {
        let count = AtomicUsize::new(0);
        for _ in 0..1000 {
            assert!(admit_one(&count, 0));
        }
        assert_eq!(count.load(Ordering::Acquire), 1000);
    }

    #[test]
    fn admit_one_refuses_when_full_and_reuses_freed_slot() {
        let count = AtomicUsize::new(0);
        assert!(admit_one(&count, 2));
        assert!(admit_one(&count, 2));
        assert!(!admit_one(&count, 2));
        assert_eq!(count.load(Ordering::Acquire), 2);
        // 归还一个名额后可以再准入。
        count.fetch_sub(1, Ordering::AcqRel);
        assert!(admit_one(&count, 2));
        assert_eq!(count.load(Ordering::Acquire), 2);
    }
}
