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
//! - **callback 模式**：注册闭包，响应到达时调用一次；
//! - **Future 模式**：注册一个通道，`ResponseFuture::get(timeout)` 阻塞取值；
//! - **超时**：注册时向 [`TimerService`] 排一个一次任务，到点 `take` 存根并把
//!   `CoreError::Timeout` 交给等待方。响应先到时 `take` 成功，定时任务到点
//!   `take` 不到、直接跳过——这就是"取消"的全部实现（见 [`crate::timer`]）。
//!
//! 存根表按监听服务共享（[`crate::Server::async_client`] 从服务端拿到同一份），
//! 所以"谁发的请求"和"谁收到响应"不必是同一条连接。

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::timer::TimerService;
use crate::{CoreError, Response};

#[cfg(any(target_os = "linux", target_os = "windows"))]
use crate::Request;

type StubResult = Result<Response, CoreError>;

#[cfg_attr(not(any(target_os = "linux", target_os = "windows")), allow(dead_code))]
pub(crate) enum Entry {
    Callback(Box<dyn FnOnce(StubResult) + Send>),
    Future(Sender<StubResult>),
}

/// 存根表：`msg_uuid -> 等待方`。
///
/// `Clone` 共享同一张表和同一个定时器（监听服务与本进程的异步客户端各持一份句柄）。
#[derive(Clone)]
pub struct StubRegistry {
    inner: Arc<Mutex<HashMap<String, Entry>>>,
    pending_count: Arc<AtomicUsize>,
    timer: Arc<TimerService>,
}

impl std::fmt::Debug for StubRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StubRegistry")
            .field("pending", &self.pending())
            .finish()
    }
}

#[cfg_attr(not(any(target_os = "linux", target_os = "windows")), allow(dead_code))]
impl StubRegistry {
    /// 新建存根表（自带一个定时器线程）。
    pub fn new() -> Self {
        Self::with_timer(Arc::new(TimerService::new()))
    }

    /// 用外部定时器建存根表：监听服务的请求超时与这里共用同一个线程。
    pub fn with_timer(timer: Arc<TimerService>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            pending_count: Arc::new(AtomicUsize::new(0)),
            timer,
        }
    }

    /// 共享的定时器（服务端请求超时也用它）。
    pub fn timer(&self) -> Arc<TimerService> {
        self.timer.clone()
    }

    /// 注册存根；`timeout` 后仍未配对则收到 `CoreError::Timeout`。
    pub(crate) fn insert(&self, uuid: String, entry: Entry, timeout: Duration) -> bool {
        let Ok(mut map) = self.inner.lock() else {
            return false;
        };
        map.insert(uuid.clone(), entry);
        drop(map);
        self.pending_count.fetch_add(1, Ordering::Relaxed);

        let inner = self.inner.clone();
        let count = self.pending_count.clone();
        self.timer.schedule(timeout, move || {
            let entry = inner.lock().ok().and_then(|mut map| map.remove(&uuid));
            if let Some(entry) = entry {
                count.fetch_sub(1, Ordering::Relaxed);
                deliver(entry, Err(CoreError::Timeout));
            }
        });
        true
    }

    /// 按 uuid 取走存根（不存在的 uuid 返回 `None`，例如响应已超时或重复投递）。
    pub(crate) fn take(&self, uuid: &str) -> Option<Entry> {
        let Ok(mut map) = self.inner.lock() else {
            return None;
        };
        let entry = map.remove(uuid);
        if entry.is_some() {
            self.pending_count.fetch_sub(1, Ordering::Relaxed);
        }
        entry
    }

    /// 监听服务停止：所有在飞存根收到 `error`，避免等待方永久阻塞。返回清理数量。
    pub(crate) fn fail_all(&self, error: CoreError) -> usize {
        let drained: Vec<Entry> = {
            let Ok(mut map) = self.inner.lock() else {
                return 0;
            };
            let items: Vec<Entry> = map.drain().map(|(_, v)| v).collect();
            items
        };
        let n = drained.len();
        if n > 0 {
            self.pending_count.fetch_sub(n, Ordering::Relaxed);
        }
        for entry in drained {
            deliver(entry, Err(error.clone()));
        }
        n
    }

    /// 当前在飞请求数。
    pub fn pending(&self) -> usize {
        self.pending_count.load(Ordering::Relaxed)
    }
}

impl Default for StubRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) fn deliver(entry: Entry, result: StubResult) {
    match entry {
        Entry::Callback(cb) => cb(result),
        Entry::Future(tx) => {
            let _ = tx.send(result);
        }
    }
}

/// 异步响应句柄。
pub struct ResponseFuture {
    rx: Receiver<StubResult>,
    uuid: String,
}

impl ResponseFuture {
    /// 请求的 `msg_uuid`（便于日志/关联）。
    pub fn msg_uuid(&self) -> &str {
        &self.uuid
    }

    /// 等待响应；超时由存根表的定时任务负责（到点会收到 `CoreError::Timeout`）。
    ///
    /// 额外加一个兜底 `timeout`：防止定时器因某种原因没跑时永久阻塞。
    pub fn get(self, timeout: Duration) -> Result<Response, CoreError> {
        match self.rx.recv_timeout(timeout) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(CoreError::Timeout),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(CoreError::PeerClosed),
        }
    }
}

/// 以本进程监听器为异步响应地址的客户端。
///
/// 由 [`crate::Server::async_client`] 构造：存根表与监听服务共享，响应由入站
/// 分派投递。发送一律是"拨号到目标服务 → 写一条消息 → 关闭"（本阶段不做连接池，
/// 语义与 C++/Go 的 `Response::SendAsync` 等价）。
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
    pub fn call_future(
        &self,
        request: &Request,
        timeout: Duration,
    ) -> Result<ResponseFuture, CoreError> {
        let (uuid, bytes) = self.prepare(request, tyke_common::MessageType::AsyncRequestFuture)?;
        let (tx, rx) = mpsc::channel();
        if !self.stubs.insert(uuid.clone(), Entry::Future(tx), timeout) {
            return Err(CoreError::Io("存根注册失败".into()));
        }
        if let Err(e) = crate::delivery::send_to_listener(&self.target, &bytes) {
            self.stubs.take(&uuid);
            return Err(e);
        }
        Ok(ResponseFuture { rx, uuid })
    }

    /// 发一条请求，响应到达时调用 `callback`（一次）。
    pub fn call_callback(
        &self,
        request: &Request,
        timeout: Duration,
        callback: impl FnOnce(StubResult) + Send + 'static,
    ) -> Result<(), CoreError> {
        let (uuid, bytes) =
            self.prepare(request, tyke_common::MessageType::AsyncRequestCallback)?;
        if !self
            .stubs
            .insert(uuid.clone(), Entry::Callback(Box::new(callback)), timeout)
        {
            return Err(CoreError::Io("存根注册失败".into()));
        }
        if let Err(e) = crate::delivery::send_to_listener(&self.target, &bytes) {
            self.stubs.take(&uuid);
            return Err(e);
        }
        Ok(())
    }

    /// 即发即弃：不注册存根，不等响应。
    ///
    /// 响应（6 类）仍会投递到本地监听器；没有匹配的响应路由或存根时被丢弃。
    pub fn send_async(&self, request: &Request) -> Result<(), CoreError> {
        let (_uuid, bytes) = self.prepare(request, tyke_common::MessageType::AsyncRequest)?;
        crate::delivery::send_to_listener(&self.target, &bytes)
    }

    /// 补齐 `async_uuid` / `timeout` / `timestamp` 并编码。
    fn prepare(
        &self,
        request: &Request,
        msg_type: tyke_common::MessageType,
    ) -> Result<(String, Vec<u8>), CoreError> {
        if self.listener.is_empty() {
            return Err(CoreError::InvalidArgument(
                "异步请求需要本地监听器：先启动 Server，用它作为 async_uuid".into(),
            ));
        }
        if self.target.is_empty() {
            return Err(CoreError::InvalidArgument("目标服务名为空".into()));
        }
        let mut request = request.prepared_for_send();
        if request.meta.async_uuid.is_empty() {
            request.meta.async_uuid = self.listener.clone();
        }
        let bytes = request
            .to_message(msg_type)
            .encode()
            .map_err(|e| CoreError::Protocol(e.to_string()))?;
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn future_receives_timeout_from_the_timer() {
        let stubs = StubRegistry::new();
        let (tx, rx) = mpsc::channel();
        assert!(stubs.insert("u-1".into(), Entry::Future(tx), Duration::from_millis(30)));
        match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(Err(CoreError::Timeout)) => {}
            other => panic!("期望 Timeout，实际 {other:?}"),
        }
        assert_eq!(stubs.pending(), 0, "超时后存根必须被摘掉");
    }

    #[test]
    fn response_takes_the_stub_and_the_timer_task_becomes_a_noop() {
        let stubs = StubRegistry::new();
        let called = Arc::new(AtomicUsize::new(0));
        let called_in_cb = called.clone();
        assert!(stubs.insert(
            "u-2".into(),
            Entry::Callback(Box::new(move |result| {
                assert!(result.is_ok());
                called_in_cb.fetch_add(1, Ordering::Relaxed);
            })),
            Duration::from_millis(40),
        ));
        let entry = stubs.take("u-2").expect("存根应在");
        deliver(entry, Ok(Response::ok("u-2", "x")));
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(called.load(Ordering::Relaxed), 1, "回调只应触发一次");
        assert_eq!(stubs.pending(), 0);
        assert!(stubs.take("u-2").is_none(), "定时任务不得重复交付");
    }

    #[test]
    fn fail_all_delivers_peer_closed_once() {
        let stubs = StubRegistry::new();
        let mut waits = Vec::new();
        for i in 0..3 {
            let (tx, rx) = mpsc::channel();
            stubs.insert(format!("u-{i}"), Entry::Future(tx), Duration::from_secs(30));
            waits.push(rx);
        }
        assert_eq!(stubs.fail_all(CoreError::PeerClosed), 3);
        for rx in waits {
            assert!(matches!(
                rx.recv_timeout(Duration::from_secs(1)),
                Ok(Err(CoreError::PeerClosed))
            ));
        }
        assert_eq!(stubs.pending(), 0);
    }
}
