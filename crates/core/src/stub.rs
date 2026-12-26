//! 请求存根 + 异步响应（callback / Future）与超时。
//!
//! ## 与 C++/Go 的契约
//!
//! 异步响应的地址是**调用方自己的监听服务**（元数据里的 `async_uuid`）：服务端
//! 收到 2/3/4 类请求后拨号到 `@tyke_<async_uuid>` 写回 6/7/8 类响应。因此本进程
//! 必须有一个 [`crate::Server`] 在监听，响应由它的入站分派交给这里的存根。
//!
//! 同一个监听服务上可以同时有**多个在飞请求**：响应靠元数据里的 `msg_uuid` 回到
//! 对应的存根（C++ 的 `request_stub`、Go 的 `RequestStub*` 同一套思路）。
//!
//! ## 关联 ID 规则（[`AsyncClient`]）
//!
//! - **隐式 ID**：请求的 `msg_uuid` 为空，或仍是 `Request::new` 自动生成的那个值
//!   （调用方没有改过）。每次 `call_future` / `call_callback` / `send_async` 都会
//!   生成**全新的** `msg_uuid`，因此同一个 `Request` 可以安全地重复发送、并发发送；
//!   实际发送的 ID 可从 [`ResponseFuture::msg_uuid`] 取。
//! - **显式 ID**：调用方改写了 `request.meta.msg_uuid`（非空）。发送时原样使用；
//!   若该 ID 已有在飞存根，`call_future` / `call_callback` 在**发送前**返回
//!   [`CoreError::Duplicate`]，原有等待方不受影响。
//! - **安全复用**：显式 ID 只有在上一笔请求的等待方已经结束后才可复用；协议只有
//!   `msg_uuid` 一个关联键，客户端本地超时/取消后服务端仍可能回包，若此时复用
//!   同一个显式 ID，迟到的旧响应会被当成新请求的响应。需要可重复发送时请使用
//!   隐式 ID（每次发送自动换新），或等确实收到上一笔响应后再复用。
//!
//! ## 单赢家与生命周期
//!
//! 每笔存根注册时获得一个单调递增的 `generation`（关联令牌），注册、响应配对、
//! 超时、写失败回滚、等待方取消（Future `get` 提前超时或 drop）、监听服务关闭
//! 全部在同一把锁下按令牌竞争：**至多一个**路径移走条目并交付结果，其余路径
//! 都是 no-op。移走条目时同步取消对应的定时任务（[`crate::timer::TimerHandle`]），
//! 旧定时任务即使已到期也会因令牌不匹配而无法影响复用同一 ID 的新存根。
//!
//! 两个时间上限含义不同：
//!
//! - `call_future(req, timeout)` / `call_callback(req, timeout, ..)` 的 `timeout`
//!   是**请求生命周期上限**：既作为存根过期时间，也在 `req.meta.timeout == 0`
//!   时写进请求元数据（服务端据此回 `Timeout`）；
//! - [`ResponseFuture::get`] 的 `timeout` 只是**本次等待上限**：提前到期时调用方
//!   不再接收结果，存根与定时任务被立即取消；若等待超过生命周期，则由存根的
//!   定时任务交付 `CoreError::Timeout`（或服务端早先回的 `Timeout` 响应）。
//!
//! ## 回调隔离
//!
//! 用户 callback 绝不在存根锁内、也绝不在定时器线程上执行：交付时投递到独立
//! 线程并 `catch_unwind`，因此慢回调或 panic 不会卡住/带走定时线程或其他请求。
//! Future 通道发送是非阻塞的，可以安全地在定时线程上完成。

use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::timer::{TimerHandle, TimerService};
use crate::{CoreError, Response};

#[cfg(any(target_os = "linux", target_os = "windows"))]
use crate::Request;

type StubResult = Result<Response, CoreError>;

#[cfg_attr(not(any(target_os = "linux", target_os = "windows")), allow(dead_code))]
pub(crate) enum Entry {
    Callback(Box<dyn FnOnce(StubResult) + Send>),
    Future(Sender<StubResult>),
}

struct Record {
    entry: Option<Entry>,
    generation: u64,
    timer: Option<TimerHandle>,
}

struct RegistryState {
    entries: HashMap<String, Record>,
    next_generation: u64,
    closed: bool,
}

struct Inner {
    state: Mutex<RegistryState>,
    timer: Arc<TimerService>,
}

/// 存根表：`msg_uuid -> 等待方`。
///
/// `Clone` 共享同一张表、同一个定时器和同一个关闭状态（监听服务与本进程的
/// 异步客户端各持一份句柄）。
#[derive(Clone)]
pub struct StubRegistry {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for StubRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StubRegistry")
            .field("pending", &self.pending())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl StubRegistry {
    /// 新建存根表（自带一个定时器线程）。
    pub fn new() -> Self {
        Self::with_timer(Arc::new(TimerService::new()))
    }

    /// 用外部定时器建存根表：监听服务的请求超时与这里共用同一个线程。
    pub fn with_timer(timer: Arc<TimerService>) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(RegistryState {
                    entries: HashMap::new(),
                    next_generation: 0,
                    closed: false,
                }),
                timer,
            }),
        }
    }

    /// 共享的定时器（服务端请求超时也用它）。
    pub fn timer(&self) -> Arc<TimerService> {
        self.inner.timer.clone()
    }

    /// 监听服务是否已关闭（关闭后不再接受新存根）。
    pub fn is_closed(&self) -> bool {
        self.inner
            .state
            .lock()
            .map(|state| state.closed)
            .unwrap_or(true)
    }

    /// 注册存根；`timeout` 后仍未配对则收到 `CoreError::Timeout`。
    ///
    /// 成功返回本次注册的关联令牌（用于精确取消同一笔存根）；重复 ID 返回
    /// [`CoreError::Duplicate`] 且**不影响**原有等待方；已关闭返回
    /// [`CoreError::PeerClosed`]。在飞计数与表内容始终一致（只有注册成功才计入）。
    pub(crate) fn insert(
        &self,
        uuid: String,
        entry: Entry,
        timeout: Duration,
    ) -> Result<u64, CoreError> {
        let generation = {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| CoreError::Io("存根表已损坏".into()))?;
            if state.closed {
                return Err(CoreError::PeerClosed);
            }
            if state.entries.contains_key(&uuid) {
                return Err(CoreError::Duplicate(uuid));
            }
            state.next_generation = state.next_generation.wrapping_add(1).max(1);
            let generation = state.next_generation;
            state.entries.insert(
                uuid.clone(),
                Record {
                    entry: Some(entry),
                    generation,
                    timer: None,
                },
            );
            generation
        };

        let inner = self.inner.clone();
        let task_uuid = uuid.clone();
        let handle = self.inner.timer.schedule(timeout, move || {
            let removed = {
                let Ok(mut state) = inner.state.lock() else {
                    return;
                };
                match state.entries.get(&task_uuid) {
                    Some(record) if record.generation == generation => {
                        state.entries.remove(&task_uuid)
                    }
                    _ => None,
                }
            };
            if let Some(record) = removed {
                cancel_record_timer(record.timer);
                if let Some(entry) = record.entry {
                    deliver(entry, Err(CoreError::Timeout));
                }
            }
        });

        if !handle.accepted() {
            // 定时器已停止：这笔存根无法过期，按监听服务关闭处理并回滚。
            let _ = self.remove_matching(&uuid, generation);
            return Err(CoreError::PeerClosed);
        }

        // 回填取消句柄；若这期间条目已被响应/超时/关闭移走，取消句柄即可
        // （定时任务可能已经触发，cancel 返回 false 是无害的）。
        let mut leftover = None;
        {
            let Ok(mut state) = self.inner.state.lock() else {
                return Err(CoreError::Io("存根表已损坏".into()));
            };
            match state.entries.get_mut(&uuid) {
                Some(record) if record.generation == generation => {
                    record.timer = Some(handle);
                }
                _ => leftover = Some(handle),
            }
        }
        cancel_record_timer(leftover);
        Ok(generation)
    }

    /// 按 uuid 取走存根（不存在的 uuid 返回 `None`，例如响应已超时或重复投递）。
    ///
    /// 同时取消该存根的定时任务。
    pub(crate) fn take(&self, uuid: &str) -> Option<Entry> {
        let removed = {
            let Ok(mut state) = self.inner.state.lock() else {
                return None;
            };
            state.entries.remove(uuid)
        };
        finish_removed(removed)
    }

    /// 仅当 `uuid` 仍属于 `generation` 时移除存根（等待方取消用）。
    ///
    /// 已配对、已超时或已被新存根替换时返回 `false`，不会误删新存根。
    pub(crate) fn cancel(&self, uuid: &str, generation: u64) -> bool {
        let removed = self.remove_matching(uuid, generation);
        let removed_any = removed.is_some();
        if let Some(record) = removed {
            cancel_record_timer(record.timer);
            drop(record.entry);
        }
        removed_any
    }

    fn remove_matching(&self, uuid: &str, generation: u64) -> Option<Record> {
        let Ok(mut state) = self.inner.state.lock() else {
            return None;
        };
        match state.entries.get(uuid) {
            Some(record) if record.generation == generation => state.entries.remove(uuid),
            _ => None,
        }
    }

    /// 监听服务停止：关闭存根表（此后的注册一律返回 `PeerClosed`），所有在飞
    /// 存根收到 `error` 并取消各自定时任务，避免等待方永久阻塞。返回清理数量。
    ///
    /// 关闭与注册在同一把锁下线性化：要么注册先成功随后被这里以 `error`
    /// 唤醒，要么注册看到已关闭直接失败。
    pub(crate) fn fail_all(&self, error: CoreError) -> usize {
        let drained: Vec<Record> = {
            let Ok(mut state) = self.inner.state.lock() else {
                return 0;
            };
            state.closed = true;
            state.entries.drain().map(|(_, record)| record).collect()
        };
        let n = drained.len();
        for record in drained {
            cancel_record_timer(record.timer);
            if let Some(entry) = record.entry {
                deliver(entry, Err(error.clone()));
            }
        }
        n
    }

    /// 当前在飞请求数（与已接受、尚未结束的存根严格一致）。
    pub fn pending(&self) -> usize {
        self.inner
            .state
            .lock()
            .map(|state| state.entries.len())
            .unwrap_or(0)
    }
}

impl Default for StubRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn cancel_record_timer(timer: Option<TimerHandle>) {
    if let Some(handle) = timer {
        handle.cancel();
    }
}

fn finish_removed(removed: Option<Record>) -> Option<Entry> {
    let mut record = removed?;
    cancel_record_timer(record.timer.take());
    record.entry.take()
}

fn run_callback(callback: Box<dyn FnOnce(StubResult) + Send>, result: StubResult) {
    // 用户代码不能把 panic 传播到定时线程或业务线程。
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        callback(result);
    }));
}

pub(crate) fn deliver(entry: Entry, result: StubResult) {
    match entry {
        Entry::Callback(callback) => {
            // 投递到独立线程：慢回调/panic 不阻塞定时线程，也不让用户代码
            // 在存根锁或业务分派线程上执行。
            let slot = Arc::new(Mutex::new(Some((callback, result))));
            let slot_for_thread = slot.clone();
            let spawned = std::thread::Builder::new()
                .name("tyke-stub-callback".to_owned())
                .spawn(move || {
                    let taken = slot_for_thread
                        .lock()
                        .ok()
                        .and_then(|mut guard| guard.take());
                    if let Some((callback, result)) = taken {
                        run_callback(callback, result);
                    }
                });
            if spawned.is_err() {
                // 线程创建失败时退化为当前线程隔离执行（调用点都已释放锁）。
                let taken = slot.lock().ok().and_then(|mut guard| guard.take());
                if let Some((callback, result)) = taken {
                    run_callback(callback, result);
                }
            }
        }
        Entry::Future(tx) => {
            let _ = tx.send(result);
        }
    }
}

/// 异步响应句柄。
///
/// 提前 drop（或 `get` 的等待上限早于请求生命周期到期）会取消对应存根及其
/// 定时任务；同一笔请求至多产生一个结果。
pub struct ResponseFuture {
    rx: Receiver<StubResult>,
    uuid: String,
    generation: u64,
    stubs: StubRegistry,
}

impl ResponseFuture {
    /// 请求实际发送时使用的 `msg_uuid`（便于日志/关联）。
    pub fn msg_uuid(&self) -> &str {
        &self.uuid
    }

    /// 等待响应，最多等 `timeout`（**等待上限**，不是请求生命周期）。
    ///
    /// - 请求生命周期先到（存根定时任务或服务端 `Timeout` 响应）：得到
    ///   `Err(CoreError::Timeout)` 或带 `StatusCode::Timeout` 的响应；
    /// - 本次等待先到：返回 `Err(CoreError::Timeout)`，并立即取消存根与定时任务
    ///   （此 `ResponseFuture` 已消费，不会再接收迟到的响应）；
    /// - 监听服务关闭：返回 `Err(CoreError::PeerClosed)`。
    pub fn get(self, timeout: Duration) -> Result<Response, CoreError> {
        match self.rx.recv_timeout(timeout) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.stubs.cancel(&self.uuid, self.generation);
                Err(CoreError::Timeout)
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                self.stubs.cancel(&self.uuid, self.generation);
                Err(CoreError::PeerClosed)
            }
        }
    }
}

impl Drop for ResponseFuture {
    fn drop(&mut self) {
        // 等待方提前结束（drop，或 get 返回后的重复调用）：取消未配对的存根。
        self.stubs.cancel(&self.uuid, self.generation);
    }
}

impl std::fmt::Debug for ResponseFuture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseFuture")
            .field("msg_uuid", &self.uuid)
            .finish()
    }
}

/// 以本进程监听器为异步响应地址的客户端。
///
/// 由 [`crate::Server::async_client`] 构造：存根表与监听服务共享，响应由入站
/// 分派投递。发送一律是"拨号到目标服务 → 写一条消息 → 关闭"（本阶段不做连接池，
/// 语义与 C++/Go 的 `Response::SendAsync` 等价）。监听服务关闭后所有发送立即
/// 返回 `CoreError::PeerClosed`。
#[cfg(any(target_os = "linux", target_os = "windows"))]
pub struct AsyncClient {
    target: String,
    listener: String,
    stubs: StubRegistry,
}

#[cfg(any(target_os = "linux", target_os = "windows"))]
impl AsyncClient {
    pub(crate) fn new(
        target: impl Into<String>,
        listener: impl Into<String>,
        stubs: StubRegistry,
    ) -> Self {
        Self {
            target: target.into(),
            listener: listener.into(),
            stubs,
        }
    }

    /// 目标服务名（发送目的地）。
    pub fn target(&self) -> &str {
        &self.target
    }

    /// 本地监听服务名（写进请求的 `async_uuid`，响应与事件投递到这里）。
    pub fn listener(&self) -> &str {
        &self.listener
    }

    /// 存根表（与监听服务共享）。
    pub fn stubs(&self) -> &StubRegistry {
        &self.stubs
    }

    /// 在飞请求数。
    pub fn pending(&self) -> usize {
        self.stubs.pending()
    }

    /// 发一条请求并立刻返回 Future。
    ///
    /// `timeout` 是请求生命周期上限（也是缺省元数据超时）；`ResponseFuture::get`
    /// 可另给更短的等待上限。隐式 ID 每次发送自动换新；显式重复 ID 在发送前
    /// 返回 [`CoreError::Duplicate`]。
    pub fn call_future(
        &self,
        request: &Request,
        timeout: Duration,
    ) -> Result<ResponseFuture, CoreError> {
        let (uuid, bytes) = self.prepare(
            request,
            tyke_common::MessageType::AsyncRequestFuture,
            timeout,
        )?;
        let (tx, rx) = mpsc::channel();
        let generation = self
            .stubs
            .insert(uuid.clone(), Entry::Future(tx), timeout)?;
        if let Err(e) = crate::delivery::send_to_listener(&self.target, &bytes) {
            self.stubs.cancel(&uuid, generation);
            return Err(e);
        }
        Ok(ResponseFuture {
            rx,
            uuid,
            generation,
            stubs: self.stubs.clone(),
        })
    }

    /// 发一条请求，响应到达时调用 `callback`（一次）。
    ///
    /// 发送失败时回滚存根，不调用 callback。
    pub fn call_callback(
        &self,
        request: &Request,
        timeout: Duration,
        callback: impl FnOnce(StubResult) + Send + 'static,
    ) -> Result<(), CoreError> {
        let (uuid, bytes) = self.prepare(
            request,
            tyke_common::MessageType::AsyncRequestCallback,
            timeout,
        )?;
        let generation =
            self.stubs
                .insert(uuid.clone(), Entry::Callback(Box::new(callback)), timeout)?;
        if let Err(e) = crate::delivery::send_to_listener(&self.target, &bytes) {
            self.stubs.cancel(&uuid, generation);
            return Err(e);
        }
        Ok(())
    }

    /// 即发即弃：不注册存根，不等响应。
    ///
    /// 响应（6 类）仍会投递到本地监听器；没有匹配的响应路由或存根时被丢弃。
    pub fn send_async(&self, request: &Request) -> Result<(), CoreError> {
        let (_uuid, bytes) = self.prepare(
            request,
            tyke_common::MessageType::AsyncRequest,
            Duration::from_millis(tyke_common::DEFAULT_TIMEOUT_MS),
        )?;
        crate::delivery::send_to_listener(&self.target, &bytes)
    }

    /// 补齐 `async_uuid` / `timeout` / `timestamp`、解析关联 ID 并编码。
    fn prepare(
        &self,
        request: &Request,
        msg_type: tyke_common::MessageType,
        timeout: Duration,
    ) -> Result<(String, Vec<u8>), CoreError> {
        if self.stubs.is_closed() {
            return Err(CoreError::PeerClosed);
        }
        if self.listener.is_empty() {
            return Err(CoreError::InvalidArgument(
                "异步请求需要本地监听器：先启动 Server，用它作为 async_uuid".into(),
            ));
        }
        if self.target.is_empty() {
            return Err(CoreError::InvalidArgument("目标服务名为空".into()));
        }
        // 隐式 ID 属于"这一次发送"，不是 Request 对象：首次用 Request::new 分配
        // 的那一个，复用同一个 Request（含克隆）再发则换新（对齐 C++/Go 的
        // SendAsyncWithFuture 每次预生成 UUID 的语义）；显式 ID 原样保留。
        let (uuid, _explicit) = request.resolve_async_send_uuid();
        let mut request = request.prepared_for_send_with_timeout(timeout.as_millis() as u64);
        request.meta.msg_uuid = uuid;
        if request.meta.async_uuid.is_empty() {
            request.meta.async_uuid = self.listener.clone();
        }
        let bytes = request
            .to_message(msg_type)
            .encode()
            .map_err(|e| CoreError::from_transport(tyke_transport::TransportError::Protocol(e)))?;
        Ok((request.meta.msg_uuid, bytes))
    }
}

#[cfg(any(target_os = "linux", target_os = "windows"))]
impl std::fmt::Debug for AsyncClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncClient")
            .field("target", &self.target)
            .field("listener", &self.listener)
            .field("pending", &self.pending())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Instant;

    fn future_entry() -> (Entry, Receiver<StubResult>) {
        let (tx, rx) = mpsc::channel();
        (Entry::Future(tx), rx)
    }

    #[test]
    fn future_receives_timeout_from_the_timer() {
        let stubs = StubRegistry::new();
        let (entry, rx) = future_entry();
        assert!(
            stubs
                .insert("u-1".into(), entry, Duration::from_millis(30))
                .is_ok()
        );
        match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(Err(CoreError::Timeout)) => {}
            other => panic!("期望 Timeout，实际 {other:?}"),
        }
        assert_eq!(stubs.pending(), 0, "超时后存根必须被摘掉");
        assert_eq!(stubs.timer().pending(), 0, "超时后定时任务必须清空");
    }

    #[test]
    fn response_takes_the_stub_and_the_timer_task_is_cancelled() {
        let stubs = StubRegistry::new();
        let called = Arc::new(AtomicUsize::new(0));
        let called_in_cb = called.clone();
        assert!(
            stubs
                .insert(
                    "u-2".into(),
                    Entry::Callback(Box::new(move |result| {
                        assert!(result.is_ok());
                        called_in_cb.fetch_add(1, Ordering::Relaxed);
                    })),
                    Duration::from_millis(40),
                )
                .is_ok()
        );
        assert_eq!(stubs.timer().pending(), 1);
        let entry = stubs.take("u-2").expect("存根应在");
        assert_eq!(stubs.timer().pending(), 0, "取走存根必须同步取消定时任务");
        deliver(entry, Ok(Response::ok("u-2", "x")));
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(called.load(Ordering::Relaxed), 1, "回调只应触发一次");
        assert_eq!(stubs.pending(), 0);
        assert!(stubs.take("u-2").is_none(), "定时任务不得重复交付");
        assert_eq!(stubs.timer().pending(), 0);
    }

    #[test]
    fn fail_all_delivers_peer_closed_once() {
        let stubs = StubRegistry::new();
        let mut waits = Vec::new();
        for i in 0..3 {
            let (entry, rx) = future_entry();
            stubs
                .insert(format!("u-{i}"), entry, Duration::from_secs(30))
                .expect("insert");
            waits.push(rx);
        }
        assert_eq!(stubs.timer().pending(), 3);
        assert_eq!(stubs.fail_all(CoreError::PeerClosed), 3);
        assert_eq!(stubs.timer().pending(), 0, "关闭必须取消全部存根定时任务");
        for rx in waits {
            assert!(matches!(
                rx.recv_timeout(Duration::from_secs(1)),
                Ok(Err(CoreError::PeerClosed))
            ));
        }
        assert_eq!(stubs.pending(), 0);
        assert!(stubs.is_closed());
        // 关闭后注册必须立即失败，且不改变在飞计数。
        let (entry, _rx) = future_entry();
        assert_eq!(
            stubs.insert("u-new".into(), entry, Duration::from_secs(30)),
            Err(CoreError::PeerClosed)
        );
        assert_eq!(stubs.pending(), 0);
        assert_eq!(stubs.timer().pending(), 0);
    }

    #[test]
    fn duplicate_insert_is_rejected_and_preserves_original_waiter() {
        let stubs = StubRegistry::new();
        let (first, first_rx) = future_entry();
        let first_generation = stubs
            .insert("dup".into(), first, Duration::from_secs(30))
            .expect("first insert");
        let (second, second_rx) = future_entry();
        match stubs.insert("dup".into(), second, Duration::from_secs(30)) {
            Err(CoreError::Duplicate(id)) => assert_eq!(id, "dup"),
            other => panic!("期望 Duplicate，实际 {other:?}"),
        }
        assert_eq!(stubs.pending(), 1, "重复注册不得改变在飞计数");
        assert_eq!(stubs.timer().pending(), 1, "重复注册不得新增定时任务");
        // 新等待方从未被接受：对应通道没有任何结果。
        assert!(second_rx.try_recv().is_err());

        // 响应仍然交付给原等待方，且只交付一次。
        let entry = stubs.take("dup").expect("原存根必须仍在");
        deliver(entry, Ok(Response::ok("dup", "original")));
        let got = first_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("原等待方必须收到响应");
        assert_eq!(got.expect("ok").content, b"original");
        assert_eq!(stubs.pending(), 0);
        assert_eq!(stubs.timer().pending(), 0);

        // 第一笔结束后显式 ID 才可安全复用。
        let (third, third_rx) = future_entry();
        let third_generation = stubs
            .insert("dup".into(), third, Duration::from_secs(30))
            .expect("reuse after completion");
        assert_ne!(third_generation, first_generation);
        let entry = stubs.take("dup").expect("新存根应在");
        deliver(entry, Ok(Response::ok("dup", "second")));
        assert_eq!(
            third_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("新等待方收到响应")
                .expect("ok")
                .content,
            b"second"
        );
        assert_eq!(stubs.pending(), 0);
    }

    #[test]
    fn old_timer_and_cancel_do_not_remove_a_new_stub_with_the_same_uuid() {
        let (timer, clock) = TimerService::fake();
        let stubs = StubRegistry::with_timer(Arc::new(timer));
        let (first, _first_rx) = future_entry();
        let first_gen = stubs
            .insert("reuse".into(), first, Duration::from_millis(100))
            .expect("first");
        let entry = stubs.take("reuse").expect("响应先到");
        deliver(entry, Ok(Response::ok("reuse", "first")));
        assert_eq!(stubs.timer().pending(), 0, "旧定时任务必须被取消");

        let (second, second_rx) = future_entry();
        let second_gen = stubs
            .insert("reuse".into(), second, Duration::from_millis(500))
            .expect("second");
        assert_ne!(first_gen, second_gen);
        assert!(!stubs.cancel("reuse", first_gen), "旧令牌不得取消新存根");
        assert_eq!(stubs.pending(), 1);
        clock.advance(Duration::from_millis(100));
        assert!(second_rx.try_recv().is_err(), "旧截止时刻不得影响新存根");
        assert_eq!(stubs.pending(), 1);
        clock.advance(Duration::from_millis(400));
        match second_rx.recv_timeout(Duration::from_secs(1)) {
            Ok(Err(CoreError::Timeout)) => {}
            other => panic!("期望 Timeout，实际 {other:?}"),
        }
        assert_eq!(stubs.pending(), 0);
        assert_eq!(stubs.timer().pending(), 0);
    }

    #[test]
    fn response_vs_timeout_race_has_exactly_one_winner() {
        // 响应先到：定时器之后推进也不得再交付 Timeout。
        let (timer, clock) = TimerService::fake();
        let stubs = StubRegistry::with_timer(Arc::new(timer));
        let (entry, rx) = future_entry();
        stubs
            .insert("race-r".into(), entry, Duration::from_millis(50))
            .expect("insert");
        let taken = stubs.take("race-r").expect("response wins");
        deliver(taken, Ok(Response::ok("race-r", "ok")));
        clock.advance(Duration::from_millis(100));
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(50))
                .expect("应拿到响应")
                .expect("ok")
                .content,
            b"ok"
        );
        assert!(rx.try_recv().is_err(), "至多一个结果");
        assert_eq!(stubs.pending(), 0);
        assert_eq!(stubs.timer().pending(), 0);

        // 超时先到：之后的响应找不到存根，不得重复交付。
        let (timer2, clock2) = TimerService::fake();
        let stubs2 = StubRegistry::with_timer(Arc::new(timer2));
        let (entry, rx) = future_entry();
        stubs2
            .insert("race-t".into(), entry, Duration::from_millis(50))
            .expect("insert");
        clock2.advance(Duration::from_millis(50));
        assert!(stubs2.take("race-t").is_none(), "超时后响应必须落空");
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(Err(CoreError::Timeout)) => {}
            other => panic!("期望 Timeout，实际 {other:?}"),
        }
        assert!(rx.try_recv().is_err(), "至多一个结果");
        assert_eq!(stubs2.pending(), 0);
        assert_eq!(stubs2.timer().pending(), 0);
    }

    #[test]
    fn future_drop_and_early_get_cancel_stub_and_timer_promptly() {
        let stubs = StubRegistry::new();

        // drop 未结束的 Future。
        let (entry, rx) = future_entry();
        let generation = stubs
            .insert("drop-me".into(), entry, Duration::from_secs(30))
            .expect("insert");
        let future = ResponseFuture {
            rx,
            uuid: "drop-me".into(),
            generation,
            stubs: stubs.clone(),
        };
        assert_eq!(stubs.pending(), 1);
        assert_eq!(stubs.timer().pending(), 1);
        drop(future);
        assert_eq!(stubs.pending(), 0, "drop 必须立即摘除存根");
        assert_eq!(stubs.timer().pending(), 0, "drop 必须立即取消定时任务");

        // get 的等待上限早于生命周期：返回 Timeout 并立即清理。
        let (entry, rx) = future_entry();
        let generation = stubs
            .insert("wait-early".into(), entry, Duration::from_secs(30))
            .expect("insert");
        let future = ResponseFuture {
            rx,
            uuid: "wait-early".into(),
            generation,
            stubs: stubs.clone(),
        };
        let started = Instant::now();
        assert_eq!(
            future.get(Duration::from_millis(30)),
            Err(CoreError::Timeout)
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(stubs.pending(), 0, "get 提前结束后存根必须清理");
        assert_eq!(stubs.timer().pending(), 0, "get 提前结束后定时任务必须清理");
        assert!(stubs.take("wait-early").is_none());
    }

    #[test]
    fn slow_or_panicking_callbacks_do_not_stall_other_timer_work() {
        let stubs = StubRegistry::new();

        // 慢回调：阻塞 400ms。
        let slow_started = Arc::new(AtomicBool::new(false));
        let slow_started_in_cb = slow_started.clone();
        let slow_done = Arc::new(AtomicUsize::new(0));
        let slow_done_in_cb = slow_done.clone();
        stubs
            .insert(
                "slow-cb".into(),
                Entry::Callback(Box::new(move |_result| {
                    slow_started_in_cb.store(true, Ordering::Release);
                    std::thread::sleep(Duration::from_millis(400));
                    slow_done_in_cb.fetch_add(1, Ordering::Relaxed);
                })),
                Duration::from_millis(20),
            )
            .expect("insert slow");

        // panic 回调。
        let panic_called = Arc::new(AtomicUsize::new(0));
        let panic_called_in_cb = panic_called.clone();
        stubs
            .insert(
                "panic-cb".into(),
                Entry::Callback(Box::new(move |_| {
                    panic_called_in_cb.fetch_add(1, Ordering::Relaxed);
                    panic!("user callback panic");
                })),
                Duration::from_millis(20),
            )
            .expect("insert panic");

        // 另一个短超时 Future 必须按时收到 Timeout，不能被慢回调/panic 拖住。
        let (entry, rx) = future_entry();
        stubs
            .insert("fast".into(), entry, Duration::from_millis(40))
            .expect("insert fast");
        let started = Instant::now();
        match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(Err(CoreError::Timeout)) => {}
            other => panic!("期望 Timeout，实际 {other:?}"),
        }
        assert!(
            started.elapsed() < Duration::from_millis(300),
            "定时线程被慢回调/panic 拖住：{:?}",
            started.elapsed()
        );
        // 慢回调与 panic 回调都在独立线程上执行（`deliver` 的投递线程），
        // 它们的调度不保证早于上面 fast 的未来到期；这里用有界等待同步，
        // 避免把线程调度延迟误判成"回调没被调用"。
        let wait_for = |counter: &AtomicUsize, target: usize, limit: Duration| {
            let deadline = Instant::now() + limit;
            while counter.load(Ordering::Relaxed) < target && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            counter.load(Ordering::Relaxed)
        };
        assert_eq!(
            wait_for(&panic_called, 1, Duration::from_secs(2)),
            1,
            "panic 回调仍只调用一次"
        );
        // 慢回调的存根在到期摘除时已离开表，pending 不包含正在运行的回调。
        assert_eq!(stubs.pending(), 0);
        // 等慢回调结束后计数恰好为 1（至多一次交付）。
        assert_eq!(
            wait_for(&slow_done, 1, Duration::from_secs(2)),
            1,
            "慢回调应恰好执行一次"
        );
        // 再留一点时间观察是否出现重复交付。
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            panic_called.load(Ordering::Relaxed),
            1,
            "panic 回调不得重复调用"
        );
        assert_eq!(slow_done.load(Ordering::Relaxed), 1, "慢回调不得重复调用");
        assert_eq!(stubs.pending(), 0);
        assert_eq!(stubs.timer().pending(), 0);
    }
}
