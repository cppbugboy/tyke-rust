//! 指标快照（最小版）。
//!
//! 与 C++ `core::MetricsSnapshot` / Go `core.MetricsSnapshot` 的定位一致：
//! **框架只提供计数与快照，不绑定任何后端**（Prometheus/OTLP 由宿主在回调里转换）。
//!
//! 与另两套实现的差异（诚实标注）：
//! - C++/Go 的快照还包含线程池队列深度与活跃 worker；Rust 的传输层线程池没有
//!   暴露这类计数，快照字段只覆盖"连接 + 请求 + 发布订阅"。异步存根数不在快照里，
//!   由 `ClientHandlers::stubs().pending()` 直接读取（与定时器共享的同一张表）。
//! - 计数用 `AtomicU64` 累加，采集不加锁（与另两套实现的"读原子量"一致）。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// 一次快照。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    /// 已处理的业务请求数（过滤器 → 路由那条路径，含被过滤器拒绝的）。
    pub requests_handled: u64,
    /// 被过滤器拒绝的请求数。
    pub rejects: u64,
    /// 收到的发布请求数。
    pub publishes: u64,
    /// 成功投递给订阅者的事件数。
    pub events_delivered: u64,
    /// 当前连接数。
    pub connections: usize,
    /// 当前 topic 数。
    pub topics: usize,
    /// 当前订阅者数。
    pub subscribers: usize,
}

#[derive(Default)]
struct Counters {
    requests_handled: AtomicU64,
    rejects: AtomicU64,
    publishes: AtomicU64,
    events_delivered: AtomicU64,
}

/// 进程内指标累加器（可克隆，跨线程共享）。
#[derive(Clone, Default)]
pub struct Metrics {
    inner: Arc<Counters>,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Metrics").finish_non_exhaustive()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_request(&self) {
        self.inner.requests_handled.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_reject(&self) {
        self.inner.rejects.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_publish(&self) {
        self.inner.publishes.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_events(&self, n: usize) {
        self.inner
            .events_delivered
            .fetch_add(n as u64, Ordering::Relaxed);
    }

    /// 采集快照；`connections/topics/subscribers` 由调用方（服务端）提供。
    pub fn snapshot(
        &self,
        connections: usize,
        topics: usize,
        subscribers: usize,
    ) -> MetricsSnapshot {
        MetricsSnapshot {
            requests_handled: self.inner.requests_handled.load(Ordering::Relaxed),
            rejects: self.inner.rejects.load(Ordering::Relaxed),
            publishes: self.inner.publishes.load(Ordering::Relaxed),
            events_delivered: self.inner.events_delivered.load(Ordering::Relaxed),
            connections,
            topics,
            subscribers,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_accumulate_and_snapshot_is_consistent() {
        let m = Metrics::new();
        m.record_request();
        m.record_request();
        m.record_reject();
        m.record_publish();
        m.record_events(3);
        let s = m.snapshot(2, 1, 4);
        assert_eq!(s.requests_handled, 2);
        assert_eq!(s.rejects, 1);
        assert_eq!(s.publishes, 1);
        assert_eq!(s.events_delivered, 3);
        assert_eq!(s.connections, 2);
        assert_eq!(s.topics, 1);
        assert_eq!(s.subscribers, 4);
    }

    #[test]
    fn clones_share_the_same_counters() {
        let a = Metrics::new();
        let b = a.clone();
        a.record_request();
        assert_eq!(
            b.snapshot(0, 0, 0).requests_handled,
            1,
            "克隆必须共享同一累加器"
        );
    }
}
