//! 服务端级 / 进程级容量预算（与 C++ `BudgetCounter`、Go `budgetCounter` 对齐）。
//!
//! 每连接限额之外再加两道跨连接阀门：
//! - 服务端级：一个服务端实例内所有连接的待派发 / 待写字节合计；
//! - 进程级：进程内所有服务端实例共享的待派发 + 待写字节合计。
//!
//! 预算用 `try_reserve` 原子占用、`release` 归还；`limit == 0` 表示不限制
//! （保持既有部署的默认行为）。拒绝时计入 `rejected` 审计计数，由传输层走
//! 与每连接超限相同的 Overloaded 反馈路径。标了"豁免"的连接跳过这两道阀门
//! （逃生路径，仍受每连接限额约束）。

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

/// 单个预算计数器的只读快照。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CounterSnapshot {
    pub limit: usize,
    pub used: usize,
    pub high_water: usize,
    /// 因本计数器拒绝的次数。
    pub rejected: u64,
}

struct CounterInner {
    limit: AtomicUsize,
    used: AtomicUsize,
    high_water: AtomicUsize,
    rejected: AtomicU64,
}

impl CounterInner {
    fn new(limit: usize) -> Self {
        Self {
            limit: AtomicUsize::new(limit),
            used: AtomicUsize::new(0),
            high_water: AtomicUsize::new(0),
            rejected: AtomicU64::new(0),
        }
    }

    fn try_reserve(&self, n: usize) -> bool {
        let limit = self.limit.load(Ordering::Acquire);
        if limit == 0 {
            let now = self.used.fetch_add(n, Ordering::AcqRel) + n;
            self.note_high_water(now);
            return true;
        }
        let mut current = self.used.load(Ordering::Acquire);
        loop {
            if n > limit || current > limit - n {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            match self
                .used
                .compare_exchange_weak(current, current + n, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.note_high_water(current + n);
                    return true;
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// 归还 `n` 字节（饱和减法，调用方账本不平衡时不会回绕）。
    fn release(&self, n: usize) {
        let mut current = self.used.load(Ordering::Acquire);
        loop {
            let next = current.saturating_sub(n);
            match self
                .used
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }

    fn note_high_water(&self, now: usize) {
        let mut peak = self.high_water.load(Ordering::Acquire);
        while now > peak {
            match self
                .high_water
                .compare_exchange_weak(peak, now, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return,
                Err(actual) => peak = actual,
            }
        }
    }

    fn snapshot(&self) -> CounterSnapshot {
        CounterSnapshot {
            limit: self.limit.load(Ordering::Acquire),
            used: self.used.load(Ordering::Acquire),
            high_water: self.high_water.load(Ordering::Acquire),
            rejected: self.rejected.load(Ordering::Relaxed),
        }
    }
}

/// 可配置上限的字节计数器（句柄可廉价克隆，共享同一账本）。
#[derive(Clone)]
pub struct Counter {
    inner: Arc<CounterInner>,
}

impl Counter {
    pub fn new(limit: usize) -> Self {
        Self {
            inner: Arc::new(CounterInner::new(limit)),
        }
    }

    pub fn limit(&self) -> usize {
        self.inner.limit.load(Ordering::Acquire)
    }

    /// 原子占用 `n` 字节；`limit == 0` 表示不限制。失败时计入 `rejected`。
    pub fn try_reserve(&self, n: usize) -> bool {
        self.inner.try_reserve(n)
    }

    /// 归还 `n` 字节（饱和减法）。
    pub fn release(&self, n: usize) {
        self.inner.release(n);
    }

    pub fn snapshot(&self) -> CounterSnapshot {
        self.inner.snapshot()
    }
}

/// 服务端级预算：待派发与待写分开计费。
pub struct ServerBudget {
    pub dispatch: Counter,
    pub write: Counter,
}

impl ServerBudget {
    pub fn new(dispatch_limit: usize, write_limit: usize) -> Self {
        Self {
            dispatch: Counter::new(dispatch_limit),
            write: Counter::new(write_limit),
        }
    }

    pub fn dispatch_snapshot(&self) -> CounterSnapshot {
        self.dispatch.snapshot()
    }

    pub fn write_snapshot(&self) -> CounterSnapshot {
        self.write.snapshot()
    }
}

/// 服务端预算快照。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServerBudgetSnapshot {
    pub dispatch: CounterSnapshot,
    pub write: CounterSnapshot,
}

/// 进程级预算：所有服务端实例的待派发 + 待写字节共用。
///
/// 与 [`Counter`] 共享同一套原子账本；句柄可克隆（同一进程账本）。
#[derive(Clone)]
pub struct ProcessBudget {
    inner: Arc<CounterInner>,
}

impl ProcessBudget {
    pub fn new(limit: usize) -> Self {
        Self {
            inner: Arc::new(CounterInner::new(limit)),
        }
    }

    pub fn limit(&self) -> usize {
        self.inner.limit.load(Ordering::Acquire)
    }

    /// 设置进程级上限（字节，`0` = 不限制）。可在任意时刻调用，只影响后续占用。
    pub fn set_limit(&self, limit: usize) {
        self.inner.limit.store(limit, Ordering::Release);
    }

    pub fn try_reserve(&self, n: usize) -> bool {
        self.inner.try_reserve(n)
    }

    pub fn release(&self, n: usize) {
        self.inner.release(n);
    }

    pub fn snapshot(&self) -> CounterSnapshot {
        self.inner.snapshot()
    }
}

static PROCESS_BUDGET: OnceLock<ProcessBudget> = OnceLock::new();

/// 进程级预算单例。
pub fn process_budget() -> &'static ProcessBudget {
    PROCESS_BUDGET.get_or_init(|| ProcessBudget::new(0))
}

/// 设置进程级待派发 + 待写字节上限（`0` = 不限制；默认 0）。
pub fn set_process_budget(limit: usize) {
    process_budget().set_limit(limit);
}

/// 进程级预算快照（审计/诊断用）。
pub fn process_budget_snapshot() -> CounterSnapshot {
    process_budget().snapshot()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counter_rejects_beyond_limit_and_recovers() {
        let c = Counter::new(10);
        assert!(c.try_reserve(6));
        assert!(c.try_reserve(4));
        assert!(!c.try_reserve(1), "超出上限必须拒绝");
        assert_eq!(c.snapshot().used, 10);
        assert_eq!(c.snapshot().high_water, 10);
        assert_eq!(c.snapshot().rejected, 1);
        c.release(4);
        assert!(c.try_reserve(3));
        c.release(100); // 饱和归还
        assert_eq!(c.snapshot().used, 0);
    }

    #[test]
    fn zero_limit_means_unlimited() {
        let c = Counter::new(0);
        assert!(c.try_reserve(usize::MAX / 2));
        c.release(usize::MAX / 2);
        assert_eq!(c.snapshot().used, 0);
    }

    #[test]
    fn process_budget_clones_share_one_ledger() {
        let p = ProcessBudget::new(8);
        let clone = p.clone();
        assert!(p.try_reserve(5));
        assert!(!clone.try_reserve(4));
        clone.release(5);
        assert_eq!(p.snapshot().used, 0);
        assert_eq!(p.snapshot().high_water, 5);
        assert_eq!(p.snapshot().rejected, 1);
    }
}
