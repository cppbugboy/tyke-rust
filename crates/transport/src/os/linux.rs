//! Linux epoll 后端：**单 epoll + 多 worker + `EPOLLONESHOT`**（与 C++ `ServerImplLinux` 同构）。
//!
//! ## 整体结构
//!
//! ```text
//!         listener（非阻塞，抽象命名空间 @tyke_<name>）  wakeup eventfd
//!                       │  EPOLLIN|EPOLLONESHOT              │ EPOLLIN
//!                       └──────────────┬──────────────────────┘
//!                                      ▼
//!                           ┌─────────────────────┐
//!                           │   一个共享 epoll fd  │
//!                           └──────────┬──────────┘
//!                  epoll_wait  │  │  │  │ epoll_wait
//!                          worker 0  worker 1 … worker N-1
//!                                      │
//!                 连接事件 token = ClientId（不存指针，避免迟到事件的 UAF）
//!                                      │
//!           连接表 RwLock<HashMap<ClientId, Arc<ConnCtx>>>（查找持读锁，增删持写锁）
//!                                      │
//!           每条连接一个 Mutex<ConnInner>：读/写状态、待写队列、armed 标志
//!                                      │
//!                 解析出的逻辑消息 → 每连接有界队列 → 业务线程池
//! ```
//!
//! ## `EPOLLONESHOT` 纪律
//!
//! 多个 worker 同时 `epoll_wait` 同一个 epoll fd。监听 fd 与每条客户端 fd 都以
//! `EPOLLONESHOT` 注册：事件交付后内核自动把该 fd 从就绪集合摘除，直到有人
//! `EPOLL_CTL_MOD` 重新 arm。因此**同一连接在任意时刻只会有一个 worker 在处理**，
//! 处理完必须重新 arm（收敛在 [`Server::arm_fd`]，由 `arm_normal` / `arm_closing` 包装）。
//!
//! - 监听 fd 也是 oneshot：`accept_all` 排空积压后必须 `EPOLL_CTL_MOD` 重新 arm；
//! - 连接事件里的 `u64` 是 `ClientId`，worker 查连接表拿到 `Arc<ConnCtx>`；
//! - 连接上的所有可变状态都在 `ConnInner` 的互斥锁里：事件处理期间持锁，
//!   `send_to_client` 也走同一把锁（与 C++ 的 `ClientContext::write_mutex` 对应）；
//! - 处理途中（`armed == false`）某个业务线程调用 `send_to_client` 写了一半时，
//!   不直接 arm（否则与仍在处理该连接的 worker 撞车），只登记 `need_write_arm`，
//!   由事件处理收尾的统一 arm 带上 `EPOLLOUT`；
//! - 连接状态为 `armed == true` 时（没有 worker 在处理），`send_to_client` 直接
//!   写入并在需要时 `EPOLL_CTL_MOD` 重新 arm。
//!
//! `ClientId` 是进程级单调递增、永不复用的序号（从 1 开始，跳过监听/唤醒哨兵
//! token），分配器在 `accept_all` 内按连接递增，与 Windows 后端语义一致。
//!
//! ## 唤醒
//!
//! `eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC | EFD_SEMAPHORE)`：停止时写 N 次唤醒
//! 全部 N 个 worker（`EFD_SEMAPHORE` 保证每次 `read` 只减 1，不会一次清零把
//! 别的 worker 永远留在 `epoll_wait` 里）。业务发送直接由调用线程写套接字，
//! 不需要唤醒事件循环。
//!
//! ## 业务回调在哪里跑
//!
//! **绝不在事件循环线程**：消息先进每连接有界队列，再投递给线程池。
//! 队列条数/字节超限即关连接（读侧背压）；同连接同一时刻只有一个 drain 任务，
//! 因此严格 FIFO，跨连接并行。
//!
//! ## 超时
//!
//! - `idle_timeout`：连接在**这么久没有收到任何字节**后关闭（`None` = 关闭该功能）；
//! - `write_timeout`：待写队列**持续**非空超过这么久就关闭（慢消费者兜底，
//!   与 Go 的 `SetWriteDeadline(10s)` 同目的；C++ 用分层时间轮做同样的事）。
//!
//! 实现方式：只由 worker 0 在每轮 `epoll_wait`（默认 50ms 超时）之后做一次
//! O(连接数) 扫描；其余 worker 无限期阻塞（停止时由 eventfd 唤醒）。C++ 用分层
//! 时间轮完成同样语义，O(连接数) 扫描是当前的简化实现。
//!
//! ## 客户端
//!
//! 阻塞式 [`ClientStream`]：`Read`/`Write` 直接落在 `UnixStream` 上，读超时由
//! `SO_RCVTIMEO` 实现（到时返回 `WouldBlock`），供 [`crate::MessageStream`] 使用。

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use tyke_common::{ClientId, FrameConsumer, FrameState};

use super::validate_server_name;
pub use crate::dispatch::{MessageHandler, OverloadHandler};

use crate::budget::{ServerBudget, ServerBudgetSnapshot, process_budget};
use crate::dispatch::{HandlerDispatch, PerConnQueue, close_queue, release_budget};
use crate::pool;
use crate::{READ_CHUNK_SIZE, TransportError};

/// 服务端默认参数（与 C++/Go 的默认值对齐）。
pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;
/// 每连接待写字节上限（4 MiB）。
pub const DEFAULT_MAX_PENDING_WRITE_BYTES: usize = 4 * 1024 * 1024;
/// 空闲超时默认 30s（与 C++ `kIpcDefaultIdleTimeoutMs` 一致）。
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// 写超时默认 10s（与 Go `serverWriteTimeout` 一致）。
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// worker 0 扫描超时的周期。
const SWEEP_INTERVAL_MS: i32 = 50;
/// 单次 `epoll_wait` 最多取出的事件数。
const MAX_EVENTS: usize = 128;
/// fd 枯竭（EMFILE/ENFILE）时延迟重新 arm 监听 fd 的退避时间。
const LISTENER_REARM_DELAY_MS: u64 = 100;

/// epoll token 哨兵：监听 fd 用 0，唤醒 eventfd 用 `u64::MAX`；连接事件直接用 `ClientId`。
const TOKEN_LISTENER: u64 = 0;
const TOKEN_WAKE: u64 = u64::MAX;

/// 服务端参数。
#[derive(Clone, Copy, Debug)]
pub struct ServerOptions {
    pub max_connections: usize,
    /// 待写字节上限（超限关连接，防无限缓冲）。
    pub max_pending_write_bytes_per_client: usize,
    /// 每连接**待处理消息条数**上限（读侧背压）。
    pub max_pending_msgs_per_client: usize,
    /// 每连接**待处理字节**上限（读侧背压）。
    pub max_pending_bytes_per_client: usize,
    /// 服务端级待派发字节上限（所有连接合计；`0` = 不限，保持每连接限额）。
    pub max_pending_bytes: usize,
    /// 服务端级待写字节上限（所有连接合计；`0` = 不限，保持每连接限额）。
    pub max_pending_write_bytes: usize,
    pub read_chunk_size: usize,
    /// 共享同一个 epoll fd 的 I/O worker 线程数（`0` 表示按默认值 `1` 处理）。
    ///
    /// 业务回调不在这些线程上执行：它们属于进程级业务线程池
    /// （[`crate::pool::global`]，大小由 [`crate::pool::set_thread_count`] 决定）。
    pub io_workers: usize,
    /// 空闲超时：这么久没收到字节就关闭（`None` = 不超时）。
    pub idle_timeout: Option<Duration>,
    /// 写超时：待写队列持续非空超过它则关闭（`None` = 不超时）。
    pub write_timeout: Option<Duration>,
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
        }
    }
}

/// 对端身份（Linux 的 `SO_PEERCRED`）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerCredentials {
    pub pid: u32,
    pub uid: u32,
    pub gid: u32,
}

#[derive(Default)]
struct Shared {
    listening: AtomicBool,
    connected: AtomicUsize,
    stopped: AtomicBool,
    creds: Mutex<HashMap<ClientId, PeerCredentials>>,
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn read_lock<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write_lock<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

/// 连接名额准入：CAS 原子地"检查 `< limit` 并 +1"（`limit == 0` 表示不限制）。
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
    /// 共享 epoll 的 I/O worker 线程数量。
    pub fn io_worker_count(&self) -> usize {
        self.inner.io_worker_count()
    }

    /// 某个连接的对端身份（`SO_PEERCRED`）。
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
    /// 返回 `false` 表示服务端已停止、连接已关闭 / 正在过载收尾，或待写队列超限
    /// （超限时该连接会被关闭）。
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

    /// 停止服务端并等待所有 worker 退出。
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

/// 一条连接的内部状态。
///
/// 除了事件处理期间由当前 worker 独占的读/协议状态外，还包括待写队列与
/// `EPOLLONESHOT` 的 arm 状态；全部由外层 `Mutex<ConnInner>` 保护（对应 C++
/// `ClientContext` 的 `write_mutex` 临界区）。
struct ConnInner {
    fd: RawFd,
    stream: Option<UnixStream>,
    state: Box<dyn FrameState>,
    raw: Vec<u8>,
    /// 复用的单次读缓冲（按需增长到 `read_chunk_size`）。
    read_buf: Vec<u8>,
    pending: Vec<u8>,
    write_off: usize,
    /// 最近一次读到字节的时刻（空闲超时用）。
    last_read: Instant,
    /// 待写队列变非空的时刻（写超时用）。
    pending_since: Option<Instant>,
    /// 有待写数据正在排空（或等待 `EPOLLOUT`）。
    writing: bool,
    /// 已进入"只写不读、写完即关"状态（过载回包后）。
    closing: bool,
    closed: bool,
    /// 该 fd 是否已加入 epoll（第一次 arm 必须 `ADD`，之后才是 `MOD`）。
    registered: bool,
    /// 该连接当前是否处于"已 arm、等待事件"状态。
    ///
    /// 等价于"此刻没有 I/O worker 正在处理这条连接"。
    armed: bool,
    /// 处理期间有 `send_to_client` 想写时置位：不能就地 arm，等收尾统一 arm。
    need_write_arm: bool,
    /// 待写队列中已向服务端/进程写预算占用的字节数（发出或关闭时归还）。
    reserved: usize,
}

impl ConnInner {
    fn pending_bytes(&self) -> usize {
        self.pending.len().saturating_sub(self.write_off)
    }
}

struct ConnCtx {
    id: ClientId,
    inner: Mutex<ConnInner>,
    queue: Arc<Mutex<PerConnQueue>>,
    /// 是否豁免跨连接预算（运行期可由 `ServerHandle::set_connection_exempt` 切换）。
    exempt: AtomicBool,
}

struct Server<C> {
    epoll: RawFd,
    listen_fd: RawFd,
    wakeup_fd: RawFd,
    options: ServerOptions,
    /// 服务端级待派发 / 待写预算（本实例内所有连接共享）。
    budget: ServerBudget,
    consumer: Arc<C>,
    /// 业务回调与过载钩子。用 `Option` 包一层，是为了在 `stop_impl` join 完
    /// worker 之后释放它们：回调闭包常捕获 `Arc<ServerHandle>`（业务层通过它回包），
    /// 若服务端一直持有回调，就会形成 `Core → ServerHandle → Server → handler → Core`
    /// 的引用环，停止后整棵对象图都不会释放。
    handler: Mutex<Option<Arc<MessageHandler>>>,
    overload: Mutex<Option<Arc<OverloadHandler>>>,
    shared: Arc<Shared>,
    /// 共享连接表：查找持读锁，插入/删除持写锁（与 C++ `clients_` + `shared_mutex` 对应）。
    conns: RwLock<HashMap<ClientId, Arc<ConnCtx>>>,
    /// 预留 fd（/dev/null）：EMFILE/ENFILE 时先关它腾出一个名额，accept 掉一条
    /// 积压连接再关掉，避免监听 fd 永远挂在就绪队列里却 accept 不出来。`-1` 表示未持有。
    reserve_fd: AtomicI32,
    /// 是否已有一个延迟重 arm 监听 fd 的任务在等待执行，避免 fd 枯竭期间任务堆积。
    listen_rearm_pending: AtomicBool,
    running: AtomicBool,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
    worker_count: usize,
}

/// 启动服务端：绑定抽象命名空间 `@tyke_<name>`，起 `io_workers` 个 worker 共享
/// 同一个 epoll fd。
///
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
    let listener = bind_abstract_listener(server_name)?;
    listener.set_nonblocking(true)?;
    let listen_fd = listener.into_raw_fd();

    // SAFETY: epoll_create1 只传常量标志 EPOLL_CLOEXEC；返回 fd 由 Server 持有并在 stop 时关闭。
    let epoll = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if epoll < 0 {
        let err = io::Error::last_os_error();
        // SAFETY: listen_fd 由本函数独占，此处关闭一次。
        unsafe {
            libc::close(listen_fd);
        }
        return Err(TransportError::Io(err));
    }
    // EFD_SEMAPHORE：每次 read 只减 1，写 N 次才能唤醒 N 个 worker（普通 eventfd
    // 一次 read 会把计数清零，其余 worker 永远醒不过来）。
    // SAFETY: eventfd 只传常量标志；返回 fd 由 Server 持有并在 stop 时关闭。
    let wakeup_fd = unsafe {
        libc::eventfd(
            0,
            libc::EFD_NONBLOCK | libc::EFD_CLOEXEC | libc::EFD_SEMAPHORE,
        )
    };
    if wakeup_fd < 0 {
        let err = io::Error::last_os_error();
        // SAFETY: epoll 与 listen_fd 由本函数独占，各关闭一次。
        unsafe {
            libc::close(epoll);
            libc::close(listen_fd);
        }
        return Err(TransportError::Io(err));
    }

    // 监听 fd：oneshot 注册，事件交付后由 accept_all 负责重新 arm。
    let mut ev = libc::epoll_event {
        events: (libc::EPOLLIN | libc::EPOLLONESHOT) as u32,
        u64: TOKEN_LISTENER,
    };
    // SAFETY: epoll/listen_fd 均有效；ev 是有效栈变量，data.u64 存放哨兵 token。
    let rc = unsafe { libc::epoll_ctl(epoll, libc::EPOLL_CTL_ADD, listen_fd, &mut ev) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        // SAFETY: 三个 fd 由本函数独占，各关闭一次。
        unsafe {
            libc::close(epoll);
            libc::close(wakeup_fd);
            libc::close(listen_fd);
        }
        return Err(TransportError::Io(err));
    }
    // 唤醒 eventfd：水平触发、不带 oneshot（只在停止时写，读一次减 1）。
    let mut ev = libc::epoll_event {
        events: libc::EPOLLIN as u32,
        u64: TOKEN_WAKE,
    };
    // SAFETY: epoll/wakeup_fd 均有效；ev 是有效栈变量，data.u64 存放哨兵 token。
    let rc = unsafe { libc::epoll_ctl(epoll, libc::EPOLL_CTL_ADD, wakeup_fd, &mut ev) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        // SAFETY: 三个 fd 由本函数独占，各关闭一次。
        unsafe {
            libc::close(epoll);
            libc::close(wakeup_fd);
            libc::close(listen_fd);
        }
        return Err(TransportError::Io(err));
    }

    let reserve_fd = open_reserve_fd();
    let worker_count = options.io_workers.max(1);
    let server = Arc::new(Server {
        epoll,
        listen_fd,
        wakeup_fd,
        options,
        budget: ServerBudget::new(options.max_pending_bytes, options.max_pending_write_bytes),
        consumer: Arc::new(consumer),
        handler: Mutex::new(Some(Arc::new(handler))),
        overload: Mutex::new(overload.map(Arc::new)),
        shared: Arc::new(Shared {
            listening: AtomicBool::new(true),
            connected: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
            creds: Mutex::new(HashMap::new()),
        }),
        conns: RwLock::new(HashMap::new()),
        reserve_fd: AtomicI32::new(reserve_fd),
        listen_rearm_pending: AtomicBool::new(false),
        running: AtomicBool::new(true),
        workers: Mutex::new(Vec::with_capacity(worker_count)),
        worker_count,
    });

    let mut joins = Vec::with_capacity(worker_count);
    for index in 0..worker_count {
        let worker = server.clone();
        match std::thread::Builder::new()
            .name(format!("tyke-epoll-{server_name}-{index}"))
            .spawn(move || worker.run_worker(index))
        {
            Ok(join) => joins.push(join),
            Err(e) => {
                // 已启动的 worker 照常退出：让 stop 统一唤醒、join 并释放 fd。
                *lock_mutex(&server.workers) = joins;
                server.stop_impl();
                return Err(TransportError::Io(e));
            }
        }
    }
    *lock_mutex(&server.workers) = joins;
    Ok(ServerHandle { inner: server })
}

/// 绑定 Linux 抽象命名空间 `@tyke_<name>`。
fn bind_abstract_listener(server_name: &str) -> Result<UnixListener, TransportError> {
    use std::os::linux::net::SocketAddrExt;

    let addr = std::os::unix::net::SocketAddr::from_abstract_name(
        format!("tyke_{server_name}").as_bytes(),
    )
    .map_err(TransportError::Io)?;
    UnixListener::bind_addr(&addr).map_err(TransportError::Io)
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
        lock_mutex(&self.shared.creds).get(&id).copied()
    }

    fn budget_snapshot(&self) -> ServerBudgetSnapshot {
        ServerBudgetSnapshot {
            dispatch: self.budget.dispatch_snapshot(),
            write: self.budget.write_snapshot(),
        }
    }

    fn set_exempt(&self, id: ClientId, exempt: bool) -> bool {
        match self.lookup(id) {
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

/// 进程级连接号分配器：跨服务端实例单调递增、永不复用（与 Windows 后端一致）。
static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

/// 分配一个永不复用、且不撞哨兵 token 的连接号。
fn next_client_id() -> ClientId {
    loop {
        let id = NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
        if id != TOKEN_LISTENER && id != TOKEN_WAKE {
            return ClientId(id);
        }
    }
}

/// 打开预留 fd（/dev/null，不占用有意义的资源）；失败返回 `-1`。
fn open_reserve_fd() -> RawFd {
    // SAFETY: 路径是静态 C 字符串；只传常量标志，返回的 fd 由调用方持有并关闭。
    unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) }
}

impl<C: FrameConsumer + 'static> Server<C> {
    fn lookup(&self, id: ClientId) -> Option<Arc<ConnCtx>> {
        read_lock(&self.conns).get(&id).cloned()
    }

    /// 唯一允许修改连接 epoll 关注事件的地方（调用方必须持有 `inner` 锁）。
    ///
    /// 第一次注册用 `EPOLL_CTL_ADD`，之后用 `EPOLL_CTL_MOD`；成功即视为"已 arm"
    /// 并清掉 `need_write_arm`。返回 `false` 表示 epoll_ctl 失败（调用方应关连接）。
    fn arm_fd(&self, id: ClientId, inner: &mut ConnInner, events: u32) -> bool {
        if inner.closed {
            return true;
        }
        let mut ev = libc::epoll_event { events, u64: id.0 };
        let first_time = !inner.registered;
        let op = if first_time {
            inner.registered = true;
            libc::EPOLL_CTL_ADD
        } else {
            libc::EPOLL_CTL_MOD
        };
        // SAFETY: self.epoll 由 Server 持有且有效（停止时先 join worker、关连接，最后才关 epoll）；
        // inner.fd 在未 closed 时是打开的套接字；ev 为有效栈变量。
        let rc = unsafe { libc::epoll_ctl(self.epoll, op, inner.fd, &mut ev) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if first_time {
                inner.registered = false;
                return false;
            }
            // MOD 的 ENOENT/EBADF 说明关闭路径已把它摘除，属正常。
            return matches!(err.raw_os_error(), Some(libc::ENOENT) | Some(libc::EBADF));
        }
        inner.armed = true;
        inner.need_write_arm = false;
        true
    }

    /// 正常状态下的 arm：关注可读 + 对端半关；有待写数据时再关注可写。
    fn arm_normal(&self, id: ClientId, inner: &mut ConnInner, want_write: bool) -> bool {
        if inner.closing {
            return self.arm_closing(id, inner);
        }
        let mut events = (libc::EPOLLIN | libc::EPOLLRDHUP | libc::EPOLLONESHOT) as u32;
        if want_write {
            events |= libc::EPOLLOUT as u32;
        }
        self.arm_fd(id, inner, events)
    }

    /// 过载收尾状态的 arm：只关注可写，写完即关（不再读新数据）。
    fn arm_closing(&self, id: ClientId, inner: &mut ConnInner) -> bool {
        self.arm_fd(id, inner, (libc::EPOLLOUT | libc::EPOLLONESHOT) as u32)
    }

    /// 重新 arm 监听 fd（只允许在 `accept_all` 收尾或延迟重试任务调用）。
    ///
    /// 监听 fd 是 `EPOLLIN | EPOLLONESHOT`：内核报告一次后自动解注册，
    /// 不重新 arm 就再也收不到新连接。
    fn rearm_listener(&self) {
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        let mut ev = libc::epoll_event {
            events: (libc::EPOLLIN | libc::EPOLLONESHOT) as u32,
            u64: TOKEN_LISTENER,
        };
        // SAFETY: epoll/listen_fd 有效（stop 在所有 worker join 之后才关闭）；ev 是有效栈变量。
        let _ =
            unsafe { libc::epoll_ctl(self.epoll, libc::EPOLL_CTL_MOD, self.listen_fd, &mut ev) };
    }

    /// fd 枯竭（EMFILE/ENFILE）时的延迟重新 arm：用进程级业务线程池做退避，
    /// 不引入额外线程。`listen_rearm_pending` 保证同一时刻最多只有一个待执行的重试。
    fn schedule_listener_rearm(self: &Arc<Self>) {
        if self.listen_rearm_pending.swap(true, Ordering::AcqRel) {
            return;
        }
        let server = self.clone();
        let _ = pool::global().submit(Box::new(move || {
            std::thread::sleep(Duration::from_millis(LISTENER_REARM_DELAY_MS));
            server.listen_rearm_pending.store(false, Ordering::Release);
            server.rearm_listener();
        }));
    }

    /// 尝试在 fd 枯竭时腾出一个名额并消费掉一条积压连接：
    /// 关预留 fd → `accept4` → 立即关掉这条超限连接 → 重开预留 fd。
    ///
    /// 被关掉的连接对客户端而言就是"连上即断"，与 `max_connections` 超限一致。
    fn reclaim_one_pending_connection(&self) -> bool {
        let fd = self.reserve_fd.swap(-1, Ordering::AcqRel);
        if fd < 0 {
            return false;
        }
        // SAFETY: fd 是 Server 持有的预留 fd，swap 后归本函数独占，关闭一次。
        unsafe {
            libc::close(fd);
        }
        // SAFETY: listen_fd 是有效监听套接字；addr/socklen 传空指针是 accept4 允许的；
        // 返回的新 fd 归本函数所有（不论结果如何都会在下文关闭）。
        let overflow = unsafe {
            libc::accept4(
                self.listen_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        };
        if overflow >= 0 {
            // SAFETY: overflow 是刚 accept4 返回的新套接字，未被其他对象接管，关闭一次。
            unsafe {
                libc::close(overflow);
            }
            self.reserve_fd.store(open_reserve_fd(), Ordering::Release);
            return true;
        }
        self.reserve_fd.store(open_reserve_fd(), Ordering::Release);
        false
    }

    /// 消费一次 eventfd 唤醒（`EFD_SEMAPHORE`：一次只减 1，只读一次，避免把别的
    /// worker 的唤醒计数一起清零）。
    fn drain_wakeup(&self) {
        let mut value: u64 = 0;
        // SAFETY: wakeup_fd 是 Server 持有的有效 eventfd；value 是有效 u64 栈变量，
        // 读取长度与 eventfd 要求的 8 字节一致。
        let _ = unsafe {
            libc::read(
                self.wakeup_fd,
                &mut value as *mut u64 as *mut libc::c_void,
                std::mem::size_of::<u64>(),
            )
        };
    }

    fn run_worker(self: Arc<Self>, index: usize) {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; MAX_EVENTS];
        let sweep = index == 0
            && (self.options.idle_timeout.is_some() || self.options.write_timeout.is_some());
        let timeout = if sweep { SWEEP_INTERVAL_MS } else { -1 };
        while self.running.load(Ordering::Acquire) {
            // SAFETY: events 是可写数组，长度与数组一致；self.epoll 在 worker 运行期间有效。
            // 返回后按 n 截取已写入的事件。
            let n = unsafe {
                libc::epoll_wait(
                    self.epoll,
                    events.as_mut_ptr(),
                    events.len() as i32,
                    timeout,
                )
            };
            if n == 0 {
                // epoll_wait 超时（worker 0 的周期扫描）：顺手唤醒因线程池满被推迟的
                // drain 队列（没有注册新的 fd 事件也要能重新投递）。
                crate::dispatch::wake_deferred();
                if sweep && self.running.load(Ordering::Acquire) {
                    self.sweep_timeouts();
                }
                continue;
            }
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if !self.running.load(Ordering::Acquire) {
                    break;
                }
                break;
            }
            for ev in events.iter().take(n as usize) {
                let token = ev.u64;
                let flags = ev.events;
                if token == TOKEN_LISTENER {
                    self.accept_all();
                } else if token == TOKEN_WAKE {
                    self.drain_wakeup();
                } else {
                    self.on_conn_event(ClientId(token), flags);
                }
            }
            if sweep && self.running.load(Ordering::Acquire) {
                self.sweep_timeouts();
            }
        }
        if !self.shared.stopped.load(Ordering::Acquire) {
            // worker 因 epoll_wait 异常退出且服务端并未停止：如实反映"不再监听"。
            self.shared.listening.store(false, Ordering::Release);
        }
    }

    fn accept_all(self: &Arc<Self>) {
        let mut fd_exhausted = false;
        while self.running.load(Ordering::Acquire) {
            // SAFETY: listen_fd 是 Server 持有的有效监听套接字（listen + 非阻塞）；
            // addr/socklen 传空指针是 accept4 允许的；返回的新 fd 归本次调用所有。
            // Linux 上 SOCK_NONBLOCK/SOCK_CLOEXEC 与 O_NONBLOCK/O_CLOEXEC 数值相同
            // （内核 include/linux/net.h：SOCK_NONBLOCK = O_NONBLOCK），vendored
            // libc 的 linux-gnu 目标未导出 SOCK_* 版本，这里直接用 O_* 常量。
            let fd = unsafe {
                libc::accept4(
                    self.listen_fd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    libc::O_NONBLOCK | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                let err = io::Error::last_os_error();
                match err.raw_os_error() {
                    Some(libc::EINTR) => continue,
                    Some(libc::EAGAIN) => break,
                    Some(libc::EMFILE) | Some(libc::ENFILE) => {
                        if self.reclaim_one_pending_connection() {
                            continue;
                        }
                        fd_exhausted = true;
                        break;
                    }
                    _ => break,
                }
            }
            // SAFETY: fd 是 accept4 刚返回的新套接字，非阻塞且 CLOEXEC；
            // 包装成 UnixStream 后由其 Drop 负责关闭，且只关闭这一次。
            let stream = unsafe { UnixStream::from_raw_fd(fd) };
            if !admit_one(&self.shared.connected, self.options.max_connections) {
                drop(stream);
                continue;
            }
            let id = next_client_id();
            let cred = peer_credentials(fd);
            let state = self.consumer.new_connection();
            let queue = Arc::new(Mutex::new(PerConnQueue::default()));
            let chunk = self.options.read_chunk_size.max(1);
            let ctx = Arc::new(ConnCtx {
                id,
                inner: Mutex::new(ConnInner {
                    fd,
                    stream: Some(stream),
                    state,
                    raw: Vec::with_capacity(chunk),
                    read_buf: Vec::new(),
                    pending: Vec::new(),
                    write_off: 0,
                    last_read: Instant::now(),
                    pending_since: None,
                    writing: false,
                    closing: false,
                    closed: false,
                    registered: false,
                    armed: false,
                    need_write_arm: false,
                    reserved: 0,
                }),
                queue,
                exempt: AtomicBool::new(false),
            });
            write_lock(&self.conns).insert(id, ctx.clone());
            if let Some(cred) = cred {
                lock_mutex(&self.shared.creds).insert(id, cred);
            }
            // 必须先持 inner 锁再 arm：连接此刻已对并发的 `send_to_client` 可见，
            // 它可能已经追加了待写数据并置位 need_write_arm。
            let arm_ok = {
                let mut inner = lock_mutex(&ctx.inner);
                let want_write = inner.need_write_arm || inner.pending_bytes() > 0;
                self.arm_normal(id, &mut inner, want_write)
            };
            if !arm_ok {
                // 注册失败：这条连接永远收不到事件，立即回收（归还连接名额）。
                self.close_conn(id, false);
            }
        }
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        if fd_exhausted {
            self.schedule_listener_rearm();
        } else {
            self.rearm_listener();
        }
    }

    /// 处理一个连接事件（与 C++ `HandleClientEvent` 同序：先读、再写、最后判断断连）。
    fn on_conn_event(&self, id: ClientId, revents: u32) {
        let Some(ctx) = self.lookup(id) else {
            return; // 已被关闭，忽略这个迟到的事件
        };
        let mut inner = lock_mutex(&ctx.inner);
        if inner.closed {
            return;
        }
        inner.armed = false;

        let mut close_now = false;
        if (revents & libc::EPOLLIN as u32) != 0
            && !inner.closing
            && !self.drain_readable(&ctx, &mut inner)
        {
            close_now = true;
        }
        if !close_now && (revents & libc::EPOLLOUT as u32) != 0 && !inner.closed {
            inner.writing = false;
            if inner.pending_bytes() > 0 && !self.start_write(id, &mut inner) {
                close_now = true;
            }
        }
        if !close_now
            && (revents & (libc::EPOLLERR | libc::EPOLLHUP | libc::EPOLLRDHUP) as u32) != 0
        {
            close_now = true;
        }
        if close_now {
            drop(inner);
            self.close_conn(id, false);
            return;
        }
        if inner.closing {
            if inner.pending_bytes() == 0 {
                drop(inner);
                self.close_conn(id, false);
                return;
            }
            if !self.arm_closing(id, &mut inner) {
                drop(inner);
                self.close_conn(id, false);
            }
            return;
        }
        // EPOLLONESHOT 要求处理完必须重新 arm，否则这条连接再也收不到事件。
        let want_write = inner.need_write_arm || inner.pending_bytes() > 0;
        if !self.arm_normal(id, &mut inner, want_write) {
            drop(inner);
            self.close_conn(id, false);
        }
    }

    /// 把连接的可读数据读空并处理其中的帧。
    ///
    /// 返回 `true` = 读成功（可能读到 EAGAIN，属正常）；`false` = 对端关闭 / 读出错 /
    /// 帧处理失败，调用方应关闭连接。
    fn drain_readable(&self, ctx: &Arc<ConnCtx>, inner: &mut ConnInner) -> bool {
        let Some(handler) = lock_mutex(&self.handler).clone() else {
            return false;
        };
        let chunk = self.options.read_chunk_size.max(1);
        if inner.read_buf.len() < chunk {
            inner.read_buf.resize(chunk, 0);
        }
        loop {
            if inner.closed {
                return false;
            }
            let fd = inner.fd;
            // SAFETY: fd 在 inner 锁内且未 closed，是有效且非阻塞的套接字；
            // inner.read_buf 是有效可写缓冲，长度不小于本次传入的读取长度。
            let n = unsafe {
                libc::recv(
                    fd,
                    inner.read_buf.as_mut_ptr() as *mut libc::c_void,
                    chunk,
                    0,
                )
            };
            if n > 0 {
                inner.last_read = Instant::now();
                inner.raw.extend_from_slice(&inner.read_buf[..n as usize]);
                let queue = ctx.queue.clone();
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
                let ok =
                    self.consumer
                        .consume_server(&mut *inner.state, &mut inner.raw, &mut dispatch);
                if ok {
                    continue;
                }
                let overflow = dispatch.overflow.take();
                // 队列超限：先回过载包（若业务层愿意给），再停止读、写完即关；
                // 协议错误（没有可回包的原始消息）仍然直接关连接。
                if let Some(raw) = overflow {
                    if self.begin_overload_close(ctx.id, inner, &raw) {
                        return true; // 连接进入 closing，由收尾的 arm/关闭处理
                    }
                }
                return false;
            }
            if n == 0 {
                return false; // 对端有序关闭
            }
            let err = io::Error::last_os_error();
            match err.kind() {
                io::ErrorKind::WouldBlock => return true,
                io::ErrorKind::Interrupted => continue,
                _ => return false,
            }
        }
    }

    /// 读侧队列超限的收尾：调业务钩子拿回包 → 停止读 → 待写排空后关闭。
    ///
    /// 返回 `true` 表示连接进入"只写不读"状态、稍后自行关闭（调用方不得立即关闭）。
    fn begin_overload_close(&self, id: ClientId, inner: &mut ConnInner, raw: &[u8]) -> bool {
        let Some(hook) = lock_mutex(&self.overload).clone() else {
            return false; // 没有钩子：直接关连接
        };
        let Some(reply) = hook(id, raw) else {
            return false;
        };
        let Ok(frames) = tyke_protocol::encode_frames(&reply) else {
            return false;
        };
        if inner.pending_bytes() == 0 {
            inner.pending_since = Some(Instant::now());
        }
        for frame in frames {
            inner.pending.extend_from_slice(&frame);
        }
        inner.closing = true;
        // 立即尝试写；写不完的部分由调用方收尾时以 EPOLLOUT 重新 arm。
        self.start_write(id, inner)
    }

    /// 归还 `n` 字节写预算（不超过该连接已占用的写额度）。
    fn release_write_budget(&self, inner: &mut ConnInner, n: usize) {
        let n = n.min(inner.reserved);
        if n == 0 {
            return;
        }
        inner.reserved -= n;
        release_budget(&self.budget.write, process_budget(), n);
    }

    /// 发起/继续一次写（调用方持有 `inner` 锁）。返回 `false` 表示致命写错误。
    fn start_write(&self, id: ClientId, inner: &mut ConnInner) -> bool {
        if inner.pending_bytes() == 0 {
            inner.pending.clear();
            inner.write_off = 0;
            inner.pending_since = None;
            inner.writing = false;
            if !inner.armed {
                inner.need_write_arm = false;
                return true;
            }
            return self.arm_normal(id, inner, false);
        }
        if inner.closed {
            inner.writing = false;
            return false;
        }
        inner.writing = true;
        let mut sent_total = 0usize;
        loop {
            if inner.write_off >= inner.pending.len() {
                inner.pending.clear();
                inner.write_off = 0;
                inner.pending_since = None;
                break;
            }
            let fd = inner.fd;
            let rest = &inner.pending[inner.write_off..];
            // SAFETY: fd 在 inner 锁内且未 closed，是有效套接字；rest 指向 inner.pending
            // 内仍待发送的字节，只在本次非阻塞 send 内使用；MSG_NOSIGNAL 避免 SIGPIPE。
            let n = unsafe {
                libc::send(
                    fd,
                    rest.as_ptr() as *const libc::c_void,
                    rest.len(),
                    libc::MSG_NOSIGNAL,
                )
            };
            if n > 0 {
                inner.write_off += n as usize;
                sent_total += n as usize;
                continue;
            }
            if n < 0 {
                let err = io::Error::last_os_error();
                match err.kind() {
                    io::ErrorKind::WouldBlock => break, // 剩余部分等待 EPOLLOUT
                    io::ErrorKind::Interrupted => continue,
                    _ => {
                        self.release_write_budget(inner, sent_total);
                        inner.writing = false;
                        return false;
                    }
                }
            }
            self.release_write_budget(inner, sent_total);
            inner.writing = false;
            return false;
        }
        self.release_write_budget(inner, sent_total);
        if inner.pending_bytes() == 0 {
            self.release_write_budget(inner, inner.reserved);
        }
        inner.writing = inner.pending_bytes() > 0;
        if !inner.armed {
            // 处理途中（或 accept 初始注册前）：不能就地 arm，登记需求交给收尾。
            inner.need_write_arm = inner.writing;
            return true;
        }
        self.arm_normal(id, inner, inner.writing)
    }

    /// 向指定连接发送一条逻辑消息（自动分片）。
    fn send_to_client_checked(&self, id: ClientId, payload: Vec<u8>) -> Result<(), TransportError> {
        use tyke_common::TransportError as Code;
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(TransportError::ProtocolCode(
                Code::AlreadyStopped,
                "server stopped".into(),
            ));
        }
        let Some(ctx) = self.lookup(id) else {
            return Err(TransportError::ProtocolCode(
                Code::NotFound,
                format!("client not found: {}", id.0),
            ));
        };
        let frames = tyke_protocol::encode_frames(&payload)?;
        let total: usize = frames.iter().map(Vec::len).sum();
        let cap = self.options.max_pending_write_bytes_per_client;
        let mut inner = lock_mutex(&ctx.inner);
        if inner.closed || inner.closing {
            return Err(TransportError::ProtocolCode(
                Code::PeerClosed,
                format!("client already closed: {}", id.0),
            ));
        }
        if cap != 0 && inner.pending_bytes() + total > cap {
            // 慢消费者：超限即关连接，不无限缓冲（与 C++/Go 一致）。
            drop(inner);
            self.close_conn(id, false);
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
            inner.reserved += total;
        }
        let had_pending = inner.pending_bytes() > 0;
        for frame in &frames {
            inner.pending.extend_from_slice(frame);
        }
        if !had_pending {
            inner.pending_since = Some(Instant::now());
        }
        if inner.writing {
            return Ok(());
        }
        // 尚未 arm 的连接（accept 流程中途）不能就地写：登记需求，收尾统一 arm。
        if !inner.armed && !inner.registered {
            inner.need_write_arm = true;
            return Ok(());
        }
        if !self.start_write(id, &mut inner) {
            drop(inner);
            self.close_conn(id, false);
            return Err(TransportError::ProtocolCode(
                Code::WriteFailed,
                format!("start write failed: {}", id.0),
            ));
        }
        if inner.pending_bytes() == 0 {
            let rest = inner.reserved;
            self.release_write_budget(&mut inner, rest);
        }
        Ok(())
    }

    /// 关闭超时连接：空闲太久（收不到字节）或待写队列卡住太久。
    fn sweep_timeouts(&self) {
        let now = Instant::now();
        let conns: Vec<(ClientId, Arc<ConnCtx>)> = read_lock(&self.conns)
            .iter()
            .map(|(id, ctx)| (*id, ctx.clone()))
            .collect();
        for (id, ctx) in conns {
            let expired = {
                let inner = lock_mutex(&ctx.inner);
                if inner.closed {
                    continue;
                }
                // 过载收尾的连接不看空闲超时（它本来就不再读），只由写超时兜底——
                // 否则"回包还没写完"会被误判为"空闲"而提前断开。
                let idle = !inner.closing
                    && self
                        .options
                        .idle_timeout
                        .is_some_and(|limit| now.duration_since(inner.last_read) > limit);
                let stuck = self.options.write_timeout.is_some_and(|limit| {
                    inner.pending_bytes() > 0
                        && inner
                            .pending_since
                            .is_some_and(|since| now.duration_since(since) > limit)
                });
                idle || stuck
            };
            if expired {
                self.close_conn(id, false);
            }
        }
    }

    /// 关闭连接。
    ///
    /// `drop_queued` 为 `false` 时只拒收**新**消息，关闭前已完整收到的消息仍由
    /// 排空任务交付（对齐 C++ `DropPartial()`）；服务端自身停止时传 `true`，
    /// 此时线程池即将停摆，排队条目只延长 `Arc` 生命周期（对齐 C++ `Clear()`）。
    fn close_conn(&self, id: ClientId, drop_queued: bool) {
        let Some(ctx) = write_lock(&self.conns).remove(&id) else {
            return;
        };
        {
            let mut inner = lock_mutex(&ctx.inner);
            if inner.closed {
                return;
            }
            inner.closed = true;
            inner.writing = false;
            inner.armed = false;
            inner.need_write_arm = false;
            inner.pending.clear();
            inner.write_off = 0;
            inner.pending_since = None;
            inner.state.reset();
            let fd = inner.fd;
            // 带未读数据关 socket 会让对端拿到 ECONNRESET，并可能连带丢掉对端
            // 收包缓冲里的回包（过载回包就是这种场景）。先读空（有上限），再关。
            if !drop_queued {
                let chunk = self.options.read_chunk_size.max(1);
                if inner.read_buf.len() < chunk {
                    inner.read_buf.resize(chunk, 0);
                }
                drain_receive(fd, &mut inner.read_buf);
            }
            // EPOLL_CTL_DEL 与 close 放在同一个临界区：保证"从 epoll 摘除"与
            // "关闭 fd"对外是原子动作，不会留下"fd 已关但事件仍在就绪队列"的窗口。
            // SAFETY: fd 仍由 inner.stream 持有且打开，epoll 有效（停止路径先关连接后关 epoll）。
            unsafe {
                libc::epoll_ctl(self.epoll, libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut());
            }
            inner.registered = false;
            // SAFETY: fd 是刚摘除的有效套接字，此处 shutdown(SHUT_RDWR) 一次；
            // 随后 stream.take() 的 Drop 关闭该 fd，此后不再使用它。
            unsafe {
                libc::shutdown(fd, libc::SHUT_RDWR);
            }
            let _stream = inner.stream.take();
            let reserved = std::mem::take(&mut inner.reserved);
            release_budget(&self.budget.write, process_budget(), reserved);
        }
        close_queue(&ctx.queue, drop_queued, &self.budget.dispatch, process_budget());
        lock_mutex(&self.shared.creds).remove(&id);
        self.shared.connected.fetch_sub(1, Ordering::AcqRel);
    }

    fn stop_impl(&self) {
        if self.shared.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.running.store(false, Ordering::Release);
        let joins = std::mem::take(&mut *lock_mutex(&self.workers));
        for _ in 0..joins.len() {
            wake_eventfd(self.wakeup_fd);
        }
        for join in joins {
            let _ = join.join();
        }
        // worker 已全部退出：释放业务回调，断开"回调捕获 ServerHandle"形成的引用环。
        lock_mutex(&self.handler).take();
        lock_mutex(&self.overload).take();
        // 关掉所有连接（清空排队条目：对齐 C++ Stop 的 CloseClientLocked + Clear）。
        let ids: Vec<ClientId> = read_lock(&self.conns).keys().copied().collect();
        for id in ids {
            self.close_conn(id, true);
        }
        // SAFETY: 所有 worker 已 join，连接已全部摘除；listen_fd/epoll/wakeup_fd 由
        // Server 独占且只在首次 stop 关闭一次，此后不再使用。
        unsafe {
            libc::close(self.listen_fd);
            libc::close(self.epoll);
            libc::close(self.wakeup_fd);
        }
        let reserve = self.reserve_fd.swap(-1, Ordering::AcqRel);
        if reserve >= 0 {
            // SAFETY: reserve 是 Server 持有的预留 fd，swap 后归本函数独占，关闭一次。
            unsafe {
                libc::close(reserve);
            }
        }
        self.listen_rearm_pending.store(false, Ordering::Release);
        self.shared.listening.store(false, Ordering::Release);
        self.shared.connected.store(0, Ordering::Release);
        lock_mutex(&self.shared.creds).clear();
    }
}

/// 向 eventfd 写一次（唤醒一个阻塞在 `epoll_wait` 的 worker）。
fn wake_eventfd(fd: RawFd) {
    let one: u64 = 1;
    loop {
        // SAFETY: fd 是 Server 持有的有效 eventfd；one 是有效 u64 栈变量，
        // 写入长度与 eventfd 要求的 8 字节一致。
        let rc = unsafe {
            libc::write(
                fd,
                &one as *const u64 as *const libc::c_void,
                std::mem::size_of::<u64>(),
            )
        };
        if rc >= 0 {
            return;
        }
        if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return;
        }
    }
}

/// 关闭前把接收缓冲尽量读空（最多 `max_bytes`），避免带未读数据关 socket
/// 触发对端 `ECONNRESET`。fd 是非阻塞的，读空后立即返回。
///
/// 复用连接自身的 `read_buf`（调用方保证长度 ≥ 1），不额外分配缓冲。
fn drain_receive(fd: RawFd, buf: &mut [u8]) {
    let mut drained = 0usize;
    while drained < 256 * 1024 {
        // SAFETY: fd 是待关闭连接的有效套接字（非阻塞）；buf 有效且长度与容量一致，MSG_DONTWAIT 不阻塞。
        let n = unsafe {
            libc::recv(
                fd,
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n <= 0 {
            break;
        }
        drained += n as usize;
    }
}

/// 查询对端身份（`SO_PEERCRED`）。
fn peer_credentials(fd: RawFd) -> Option<PeerCredentials> {
    // SAFETY: libc::ucred 是纯 POD 的 C 结构，全零是合法初始值，随后由 getsockopt 覆盖。
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: fd 是有效套接字（调用方持有且未关闭）；cred/len 为有效栈变量，大小与类型匹配，
    // SOL_SOCKET/SO_PEERCRED 是合法选项。
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            &mut cred as *mut libc::ucred as *mut libc::c_void,
            &mut len,
        )
    };
    if rc != 0 {
        return None;
    }
    Some(PeerCredentials {
        pid: cred.pid as u32,
        uid: cred.uid,
        gid: cred.gid,
    })
}

// ---------------------------------------------------------------------------
// 客户端
// ---------------------------------------------------------------------------

/// 客户端的一条连接（阻塞式），供 [`crate::MessageStream`] 使用。
///
/// 读超时由 `SO_RCVTIMEO` 实现：到时 `read` 返回 `WouldBlock`，上层据此区分
/// "暂时没数据"与"对端已关闭"（后者返回 0 字节 → `PeerClosed`）。
pub struct ClientStream {
    stream: UnixStream,
}

impl ClientStream {
    /// 连到 `@tyke_<name>`（抽象命名空间）。
    pub fn connect(server_name: &str) -> Result<Self, TransportError> {
        validate_server_name(server_name)?;
        Ok(Self {
            stream: connect_abstract(server_name)?,
        })
    }

    /// 设置读超时（`None` = 一直阻塞）。
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.stream.set_read_timeout(timeout)
    }

    /// 关闭读/写方向（`Both` 让对端立刻看到 EOF）。
    pub fn shutdown(&self, how: std::net::Shutdown) {
        let _ = self.stream.shutdown(how);
    }
}

impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buf)
    }
}

impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl AsRawFd for ClientStream {
    fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

impl std::fmt::Debug for ClientStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientStream")
            .field("fd", &self.as_raw_fd())
            .finish()
    }
}

/// 连到抽象命名空间 `@tyke_<name>`。
pub(crate) fn connect_abstract(server_name: &str) -> io::Result<UnixStream> {
    use std::os::linux::net::SocketAddrExt;

    let addr = std::os::unix::net::SocketAddr::from_abstract_name(
        format!("tyke_{server_name}").as_bytes(),
    )?;
    UnixStream::connect_addr(&addr)
}
