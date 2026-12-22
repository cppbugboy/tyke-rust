//! 单线程定时器：延迟执行一次。
//!
//! 两个使用方：
//!
//! - 服务端**请求超时**：到点回 `StatusCode::Timeout`（C++ `TimerContext` /
//!   Go `context.WithTimeout` 的等价物）；
//! - 客户端存根过期：到点把 `CoreError::Timeout` 交给等待方（不再靠读线程
//!   轮询清扫）。
//!
//! ## 为什么不支持取消
//!
//! 取消需要调用方持有句柄，而"存根表 → 定时器 → 存根表"的互相引用很容易把
//! 生命周期搅成环。这里让任务**幂等**：到点执行时用原子标记 / `StubRegistry::take`
//! 判断"是否还需要执行"，不需要的一方直接跳过。代价是过期任务会占一个堆条目，
//! 对本地 IPC 的量级可以忽略。
//!
//! ## 线程模型
//!
//! 一个后台线程 + 最小堆 + `Condvar`。同一时刻的多个任务按 `schedule` 的调用
//! 顺序执行（堆里用自增序号做次级键），因此同一连接上的超时回包顺序稳定。

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

type Task = Box<dyn FnOnce() + Send + 'static>;

struct State {
    /// `(到点时刻, 序号)`——序号保证同一时刻按插入顺序执行。
    heap: BinaryHeap<Reverse<(Instant, u64)>>,
    tasks: HashMap<u64, Task>,
    next_id: u64,
    stopped: bool,
}

struct Inner {
    state: Mutex<State>,
    condvar: Condvar,
}

/// 单线程定时器（可跨线程共享，`schedule` 线程安全）。
pub struct TimerService {
    inner: Arc<Inner>,
    stopped: AtomicBool,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl TimerService {
    /// 启动定时线程。
    pub fn new() -> Self {
        let inner = Arc::new(Inner {
            state: Mutex::new(State {
                heap: BinaryHeap::new(),
                tasks: HashMap::new(),
                next_id: 1,
                stopped: false,
            }),
            condvar: Condvar::new(),
        });
        let thread_inner = inner.clone();
        let join = std::thread::Builder::new()
            .name("tyke-timer".to_owned())
            .spawn(move || run(thread_inner))
            .ok();
        Self {
            inner,
            stopped: AtomicBool::new(false),
            join: Mutex::new(join),
        }
    }

    /// 在 `delay` 之后执行一次 `task`。
    ///
    /// 服务已停止时任务被直接丢弃（`stop` 之后不再执行任何任务）。
    pub fn schedule(&self, delay: Duration, task: impl FnOnce() + Send + 'static) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let Ok(mut state) = self.inner.state.lock() else {
            return;
        };
        if state.stopped {
            return;
        }
        let id = state.next_id;
        state.next_id += 1;
        state.heap.push(Reverse((Instant::now() + delay, id)));
        state.tasks.insert(id, Box::new(task));
        self.inner.condvar.notify_one();
    }

    /// 停止并等待定时线程退出；未到点的任务不再执行。
    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Ok(mut state) = self.inner.state.lock() {
            state.stopped = true;
            state.heap.clear();
            state.tasks.clear();
        }
        self.inner.condvar.notify_all();
        if let Ok(mut slot) = self.join.lock() {
            if let Some(join) = slot.take() {
                if join.thread().id() != std::thread::current().id() {
                    let _ = join.join();
                }
            }
        }
    }
}

impl Default for TimerService {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TimerService {
    fn drop(&mut self) {
        self.stop();
    }
}

impl std::fmt::Debug for TimerService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TimerService")
            .field("stopped", &self.stopped.load(Ordering::Acquire))
            .finish()
    }
}

fn run(inner: Arc<Inner>) {
    loop {
        let task = {
            let Ok(mut state) = inner.state.lock() else {
                return;
            };
            loop {
                if state.stopped {
                    return;
                }
                let now = Instant::now();
                let wait = match state.heap.peek() {
                    Some(Reverse((at, _))) if *at <= now => None,
                    Some(Reverse((at, _))) => Some(*at - now),
                    None => None,
                };
                match wait {
                    Some(delay) => {
                        let (guard, _timeout) = match inner.condvar.wait_timeout(state, delay) {
                            Ok(pair) => pair,
                            Err(_) => return,
                        };
                        state = guard;
                    }
                    None if state.heap.is_empty() => {
                        state = match inner.condvar.wait(state) {
                            Ok(guard) => guard,
                            Err(_) => return,
                        };
                    }
                    None => break,
                }
            }
            let Reverse((_, id)) = match state.heap.pop() {
                Some(item) => item,
                None => continue,
            };
            state.tasks.remove(&id)
        };
        if let Some(task) = task {
            task();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;

    #[test]
    fn tasks_run_after_their_delay() {
        let timer = TimerService::new();
        let (tx, rx) = mpsc::channel();
        let start = Instant::now();
        timer.schedule(Duration::from_millis(80), move || {
            let _ = tx.send(start.elapsed());
        });
        let elapsed = rx.recv_timeout(Duration::from_secs(2)).expect("应执行");
        assert!(
            elapsed >= Duration::from_millis(70),
            "过早执行：{elapsed:?}"
        );
    }

    #[test]
    fn same_deadline_runs_in_schedule_order() {
        let timer = TimerService::new();
        let order = Arc::new(Mutex::new(Vec::new()));
        for i in 0..8u64 {
            let order = order.clone();
            timer.schedule(Duration::from_millis(30), move || {
                order.lock().unwrap().push(i);
            });
        }
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(*order.lock().unwrap(), (0..8).collect::<Vec<_>>());
    }

    #[test]
    fn stop_prevents_pending_tasks_from_running() {
        let timer = TimerService::new();
        let fired = Arc::new(AtomicBool::new(false));
        let fired_in_task = fired.clone();
        timer.schedule(Duration::from_millis(120), move || {
            fired_in_task.store(true, Ordering::Release);
        });
        timer.stop();
        std::thread::sleep(Duration::from_millis(250));
        assert!(!fired.load(Ordering::Acquire), "stop 之后不得再执行");
        // 停止后再 schedule 也不执行
        let fired2 = Arc::new(AtomicUsize::new(0));
        let fired2_in_task = fired2.clone();
        timer.schedule(Duration::from_millis(10), move || {
            fired2_in_task.fetch_add(1, Ordering::Relaxed);
        });
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(fired2.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn idempotent_task_decides_whether_it_still_applies() {
        // "取消"靠回调自己判断：这里模拟两个任务抢同一个标记。
        let timer = TimerService::new();
        let winner = Arc::new(AtomicUsize::new(0));
        let completions = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let winner = winner.clone();
            let completions = completions.clone();
            timer.schedule(Duration::from_millis(20), move || {
                if winner.fetch_add(1, Ordering::AcqRel) == 0 {
                    completions.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(completions.load(Ordering::Relaxed), 1, "只应有一个生效");
    }
}
