//! 极简线程池：执行"业务消息处理"任务。
//!
//! ## 为什么自己写而不引第三方
//!
//! 需求只有三点：固定数量的工作线程、无界任务队列、停止时 join。`std` 的
//! `Mutex<VecDeque>` + `Condvar` 二十行就能覆盖，不需要 `rayon`/`tokio`——
//! 这与整个项目"不引入 async runtime"的选择一致。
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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::JoinHandle;

type Task = Box<dyn FnOnce() + Send + 'static>;

struct Shared {
    queue: Mutex<VecDeque<Task>>,
    wake: Condvar,
    shutdown: AtomicBool,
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
    fn new(size: usize) -> Self {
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

    /// 提交一个任务（无界队列；背压在**入队前**的每连接队列上做，不在这里）。
    pub fn submit(&self, task: Task) {
        if self.shared.shutdown.load(Ordering::Acquire) {
            return;
        }
        if let Ok(mut queue) = self.shared.queue.lock() {
            queue.push_back(task);
        }
        self.shared.wake.notify_one();
    }

    /// 当前排队任务数（诊断用）。
    pub fn queued(&self) -> usize {
        self.shared.queue.lock().map(|q| q.len()).unwrap_or(0)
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

/// 返回进程级业务线程池（首次调用时创建）。
///
/// 池随进程存活，不随某个服务端 `stop()` 销毁：业务任务可能在事件循环退出后
/// 还在跑（例如已完整收到的消息），中途 join 只会把停止流程拖住。
pub fn global() -> &'static ThreadPool {
    GLOBAL_POOL.get_or_init(|| {
        let configured = CONFIGURED_THREADS.lock().ok().and_then(|c| *c);
        ThreadPool::new(configured.unwrap_or(0))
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn runs_all_tasks() {
        let pool = ThreadPool::new(4);
        let done = Arc::new(AtomicUsize::new(0));
        for _ in 0..100 {
            let done = done.clone();
            pool.submit(Box::new(move || {
                done.fetch_add(1, Ordering::AcqRel);
            }));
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
        let pool = ThreadPool::new(1);
        pool.submit(Box::new(|| panic!("boom")));
        let ran = Arc::new(AtomicBool::new(false));
        let flag = ran.clone();
        pool.submit(Box::new(move || flag.store(true, Ordering::Release)));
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
}
