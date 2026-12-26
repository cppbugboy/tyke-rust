//! 极简线程池：执行"业务消息处理"任务。
//!
//! ## 为什么自己写而不引第三方
//!
//! 需求只有三点：固定数量的工作线程、**有界**任务队列、停止时 join。`std` 的
//! `Mutex<VecDeque>` + `Condvar` 二十行就能覆盖，不需要 `rayon`/`tokio`——
//! 这与整个项目"不引入 async runtime"的选择一致。
//!
//! ## 队列上限与拒绝语义
//!
//! 队列默认有界（[`DEFAULT_MAX_QUEUE`]，与 C++ `ThreadPoolConfig::initial_queue_capacity`
//! / Go `DefaultQueueSize` 的 4096 对齐；0 表示不限）。[`ThreadPool::submit`] 返回
//! `Result<(), Task>`：队列已满或池已停止时把任务**原样退回**，由调用方回滚它
//! 为该任务预留的额度与状态（例如每连接派发器的 draining 标志），绝不静默丢弃。
//!
//! ## 进程级单例
//!
//! 业务处理只有一个池：[`global()`]。与 C++ 的 `GetGlobalThreadPool()`、Go 的
//! `GetCoroutinePoolInstance()` 对应，无论起了多少个服务端、多少个 io worker，
//! 业务线程总数都等于池大小。若每个服务端实例各建一个池，线程数就是
//! `服务端数 × 池大小`，纯属浪费——事件循环只搬字节，不占业务线程。
//!
//! 池大小在首次 [`global()`] 时固化，默认 CPU 核数；宿主可在启动前用
//! [`set_thread_count()`] 指定（对应 C++ `SetThreadPoolCount` / Go `Init(n)`）。
//!
//! ## 与事件循环的关系
//!
//! 事件循环**只搬字节**：解析出逻辑消息后投递到这里，绝不在循环线程里跑用户回调
//! （否则一个慢回调就会把 N 条连接一起卡住）。每连接的任务串行由
//! `PerConnQueue` 的 draining 标志保证，见 `crate::dispatch`。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::JoinHandle;

type Task = Box<dyn FnOnce() + Send + 'static>;

/// 全局池默认队列上限（与 C++/Go 的 4096 对齐）。
pub const DEFAULT_MAX_QUEUE: usize = 4096;

struct Shared {
    queue: Mutex<VecDeque<Task>>,
    wake: Condvar,
    shutdown: AtomicBool,
    /// 队列上限（0 = 不限）。
    max_queue: AtomicUsize,
    /// 因队列满被拒绝的次数（审计）。
    rejected: AtomicU64,
}

/// 固定大小的线程池。
pub struct ThreadPool {
    shared: Arc<Shared>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    size: usize,
}

impl ThreadPool {
    /// 创建 `size` 个工作线程（`size == 0` 时按 CPU 核数，至少 1）。
    ///
    /// 进程内业务处理只用 [`global()`] 那一个实例；这里不对外，避免多个池
    /// 叠加出成倍的线程数。
    fn new(size: usize, max_queue: usize) -> Self {
        let size = if size == 0 {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .max(1)
        } else {
            size
        };
        let shared = Arc::new(Shared {
            queue: Mutex::new(VecDeque::new()),
            wake: Condvar::new(),
            shutdown: AtomicBool::new(false),
            max_queue: AtomicUsize::new(max_queue),
            rejected: AtomicU64::new(0),
        });
        let mut workers = Vec::with_capacity(size);
        for i in 0..size {
            let shared = shared.clone();
            workers.push(
                std::thread::Builder::new()
                    .name(format!("tyke-biz-{i}"))
                    .spawn(move || worker_loop(&shared))
                    .expect("spawn business worker"),
            );
        }
        Self {
            shared,
            workers: Mutex::new(workers),
            size,
        }
    }

    /// 工作线程数量。
    pub fn size(&self) -> usize {
        self.size
    }

    /// 设置队列上限（0 = 不限）。只影响后续提交。
    pub fn set_queue_limit(&self, max_queue: usize) {
        self.shared.max_queue.store(max_queue, Ordering::Release);
    }

    /// 当前队列上限。
    pub fn queue_limit(&self) -> usize {
        self.shared.max_queue.load(Ordering::Acquire)
    }

    /// 提交一个任务。
    ///
    /// 成功返回 `Ok(())`；池已停止或队列已满时返回 `Err(task)`——任务所有权原样
    /// 退回，由调用方回滚预留的额度与队列状态（不静默丢弃）。
    pub fn submit(&self, task: Task) -> Result<(), Task> {
        if self.shared.shutdown.load(Ordering::Acquire) {
            return Err(task);
        }
        let Ok(mut queue) = self.shared.queue.lock() else {
            return Err(task);
        };
        if self.shared.shutdown.load(Ordering::Acquire) {
            return Err(task);
        }
        let max = self.shared.max_queue.load(Ordering::Acquire);
        if max != 0 && queue.len() >= max {
            self.shared.rejected.fetch_add(1, Ordering::Relaxed);
            return Err(task);
        }
        queue.push_back(task);
        drop(queue);
        self.shared.wake.notify_one();
        Ok(())
    }

    /// 当前排队任务数（诊断用）。
    pub fn queued(&self) -> usize {
        self.shared.queue.lock().map(|q| q.len()).unwrap_or(0)
    }

    /// 因队列满被拒绝的次数（审计用）。
    pub fn rejected(&self) -> u64 {
        self.shared.rejected.load(Ordering::Relaxed)
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        self.shared.shutdown.store(true, Ordering::Release);
        self.shared.wake.notify_all();
        if let Ok(mut workers) = self.workers.lock() {
            for handle in workers.drain(..) {
                let _ = handle.join();
            }
        }
    }
}

/// 进程级业务线程池。
static GLOBAL_POOL: OnceLock<ThreadPool> = OnceLock::new();
/// 宿主指定的池大小；只在 [`global()`] 首次创建时生效。
static CONFIGURED_THREADS: Mutex<Option<usize>> = Mutex::new(None);
/// 宿主指定的队列上限；只在 [`global()`] 首次创建时生效（之后可用 [`set_queue_limit`] 调整）。
static CONFIGURED_QUEUE: Mutex<Option<usize>> = Mutex::new(None);

/// 返回进程级业务线程池（首次调用时创建）。
///
/// 池随进程存活，不随某个服务端 `stop()` 销毁：业务任务可能在事件循环退出后
/// 还在跑（例如已完整收到的消息），中途 join 只会把停止流程拖住。
pub fn global() -> &'static ThreadPool {
    GLOBAL_POOL.get_or_init(|| {
        let configured = CONFIGURED_THREADS.lock().ok().and_then(|c| *c);
        let max_queue = CONFIGURED_QUEUE
            .lock()
            .ok()
            .and_then(|c| *c)
            .unwrap_or(DEFAULT_MAX_QUEUE);
        ThreadPool::new(configured.unwrap_or(0), max_queue)
    })
}

/// 指定业务线程池大小（`0` = CPU 核数）。
///
/// 返回 `false` 表示池已创建，本次设置被忽略——池大小在首次 [`global()`] 之后
/// 不可变，工作线程不会动态增删。宿主应在启动任何服务端之前调用。
pub fn set_thread_count(threads: usize) -> bool {
    if GLOBAL_POOL.get().is_some() {
        return false;
    }
    match CONFIGURED_THREADS.lock() {
        Ok(mut configured) => {
            *configured = Some(threads);
            true
        }
        Err(_) => false,
    }
}

/// 指定全局池队列上限（`0` = 不限；默认 [`DEFAULT_MAX_QUEUE`]）。
///
/// 池创建前调用会在创建时生效；创建后调用立即调整上限（运行期可变）。
pub fn set_queue_limit(max_queue: usize) -> bool {
    match CONFIGURED_QUEUE.lock() {
        Ok(mut configured) => {
            *configured = Some(max_queue);
        }
        Err(_) => return false,
    }
    if let Some(pool) = GLOBAL_POOL.get() {
        pool.set_queue_limit(max_queue);
    }
    true
}

fn worker_loop(shared: &Arc<Shared>) {
    loop {
        let task = {
            let Ok(mut queue) = shared.queue.lock() else {
                return;
            };
            loop {
                if shared.shutdown.load(Ordering::Acquire) && queue.is_empty() {
                    return;
                }
                if let Some(task) = queue.pop_front() {
                    break task;
                }
                let Ok(guard) = shared.wake.wait(queue) else {
                    return;
                };
                queue = guard;
            }
        };
        // 任务里的 panic 不能带走工作线程：否则线程池会静默缩容，
        // 表现为"偶发卡死"。这里捕获并继续服务下一个任务。
        let task = std::panic::AssertUnwindSafe(task);
        let _ = std::panic::catch_unwind(task);
        // 池刚腾出一个 worker/队列位置：尝试重新投递一个因池满而被推迟的 drain 任务。
        crate::dispatch::wake_deferred();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn runs_all_tasks() {
        let pool = ThreadPool::new(4, 0);
        let done = Arc::new(AtomicUsize::new(0));
        for _ in 0..100 {
            let done = done.clone();
            pool.submit(Box::new(move || {
                done.fetch_add(1, Ordering::AcqRel);
            }))
            .unwrap_or_else(|_| panic!("unbounded pool accepts task"));
        }
        for _ in 0..200 {
            if done.load(Ordering::Acquire) == 100 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(done.load(Ordering::Acquire), 100);
    }

    #[test]
    fn panic_in_task_does_not_kill_pool() {
        let pool = ThreadPool::new(1, 0);
        pool.submit(Box::new(|| panic!("boom"))).ok();
        let ran = Arc::new(AtomicBool::new(false));
        let flag = ran.clone();
        pool.submit(Box::new(move || flag.store(true, Ordering::Release)))
            .ok();
        for _ in 0..200 {
            if ran.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(
            ran.load(Ordering::Acquire),
            "一个任务 panic 后线程池必须继续工作"
        );
    }

    #[test]
    fn global_pool_is_a_single_shared_instance() {
        let first = global();
        let second = global();
        assert!(
            std::ptr::eq(first, second),
            "业务线程池必须全进程唯一，否则每个服务端/事件循环都会再起一套线程"
        );
        assert!(first.size() >= 1);
    }

    #[test]
    fn set_thread_count_is_refused_after_pool_exists() {
        let _ = global();
        assert!(
            !set_thread_count(1),
            "池已创建后设置线程数必须被拒绝，而不是静默接受"
        );
    }

    /// 队列满时 submit 必须把任务原样退回（而不是静默丢弃），腾出空间后恢复接受。
    #[test]
    fn bounded_queue_rejects_and_returns_task() {
        let pool = ThreadPool::new(1, 2);
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let release_worker = release.clone();
        // 占住唯一 worker，让后续任务稳定停在队列里。
        pool.submit(Box::new(move || {
            let (lock, cv) = &*release_worker;
            let mut done = lock.lock().unwrap();
            while !*done {
                done = cv.wait(done).unwrap();
            }
        }))
        .unwrap_or_else(|_| panic!("first task occupies the worker"));
        // 等 worker 确实取走第一个任务。
        for _ in 0..200 {
            if pool.queued() == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let ran = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let ran = ran.clone();
            pool.submit(Box::new(move || {
                ran.fetch_add(1, Ordering::AcqRel);
            }))
            .unwrap_or_else(|_| panic!("queue has two slots"));
        }
        let rejected = pool.submit(Box::new(|| {}));
        assert!(rejected.is_err(), "队列满时 submit 必须退回任务而不是静默丢弃");
        drop(rejected);
        assert_eq!(pool.rejected(), 1);
        {
            let (lock, cv) = &*release;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        for _ in 0..200 {
            if ran.load(Ordering::Acquire) == 2 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(ran.load(Ordering::Acquire), 2);
        // 队列腾空后恢复接受。
        let after = Arc::new(AtomicUsize::new(0));
        let flag = after.clone();
        pool.submit(Box::new(move || {
            flag.fetch_add(1, Ordering::AcqRel);
        }))
        .unwrap_or_else(|_| panic!("queue drained: submit must succeed again"));
        for _ in 0..200 {
            if after.load(Ordering::Acquire) == 1 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(after.load(Ordering::Acquire), 1);
    }
}
