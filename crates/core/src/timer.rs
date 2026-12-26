//! 单线程定时器：延迟执行一次，支持取消与假时钟。
//!
//! 三个使用方：
//!
//! - 服务端**请求超时**：到点回 `StatusCode::Timeout`（C++ `TimerContext` /
//!   Go `context.WithTimeout` 的等价物）；
//! - 客户端存根过期：到点把 `CoreError::Timeout` 交给等待方（不再靠读线程
//!   轮询清扫）；
//! - 诊断/测试：`pending()` 给出仍在排队的任务数，`TimerService::fake()` 提供
//!   可手动推进的确定性时钟。
//!
//! ## 取消
//!
//! [`TimerService::schedule`] 返回 [`TimerHandle`]；[`TimerHandle::cancel`] 会
//! 立即从待执行表里摘掉条目（连同任务闭包一起释放），已触发或已取消的句柄
//! 再次取消是无害的 no-op。调用方（存根表、服务端请求处理）在响应先到、写失败、
//! 等待方取消时都会主动取消，因此不会留下"占着堆条目的过期任务"。
//!
//! ## 隔离
//!
//! 定时线程只做"取任务 → `catch_unwind` 执行 → 继续"，任务 panic 不会带走
//! 定时线程；同一时刻的多个任务按 `schedule` 的调用顺序执行（键为
//! `(到点时刻, 自增序号)`），因此同一连接上的超时回包顺序稳定。
//! 用户回调（存根 callback）不在这里直接运行，见 [`crate::stub`]。
//!
//! ## 线程模型
//!
//! 真实时钟下是一个后台线程 + `BTreeMap` + `Condvar`。假时钟（[`TimerService::fake`]）
//! 不启动线程，只有调用 [`FakeClock::advance`] 时才按到期顺序同步执行。

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

type Task = Box<dyn FnOnce() + Send + 'static>;

struct State {
    /// `(到点时刻, 序号) -> 任务`——有序表保证同一时刻按插入顺序执行，取消可 O(log n) 摘除。
    tasks: BTreeMap<(Instant, u64), Task>,
    next_id: u64,
    stopped: bool,
    /// 假时钟的"当前时刻"；真实时钟不使用。
    now: Instant,
}

struct Inner {
    state: Mutex<State>,
    condvar: Condvar,
}

/// 一次 `schedule` 的取消句柄。
///
/// 丢掉句柄不会自动取消任务；显式调用 [`TimerHandle::cancel`]。
pub struct TimerHandle {
    inner: Arc<Inner>,
    key: Option<(Instant, u64)>,
}

impl TimerHandle {
    /// 取消尚未触发的任务；返回 `true` 表示确实从待执行表里移除了。
    pub fn cancel(&self) -> bool {
        let Some(key) = self.key else {
            return false;
        };
        match self.inner.state.lock() {
            Ok(mut state) => state.tasks.remove(&key).is_some(),
            Err(_) => false,
        }
    }

    /// `schedule` 当时是否被接受（定时器已停止时为 `false`）。
    pub(crate) fn accepted(&self) -> bool {
        self.key.is_some()
    }
}

impl std::fmt::Debug for TimerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TimerHandle")
            .field("accepted", &self.key.is_some())
            .finish()
    }
}

/// 假时钟推进器（`Clone` 共享同一个底层定时器）。
#[derive(Clone)]
pub struct FakeClock {
    inner: Arc<Inner>,
}

impl FakeClock {
    /// 把假时钟向前推进 `duration`，按到期顺序同步执行所有到期任务。
    ///
    /// 执行顺序与真实时钟一致：先到期先执行，同一到期时刻按 `schedule` 顺序。
    /// 任务 panic 被隔离，不影响后续任务。
    pub fn advance(&self, duration: Duration) {
        let due: Vec<Task> = {
            let Ok(mut state) = self.inner.state.lock() else {
                return;
            };
            if state.stopped {
                return;
            }
            state.now += duration;
            let cutoff = state.now;
            let mut due = Vec::new();
            while let Some((&key, _)) = state.tasks.first_key_value() {
                if key.0 > cutoff {
                    break;
                }
                if let Some((_, task)) = state.tasks.pop_first() {
                    due.push(task);
                } else {
                    break;
                }
            }
            due
        };
        for task in due {
            run_task(task);
        }
    }
}

impl std::fmt::Debug for FakeClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeClock").finish()
    }
}

/// 单线程定时器（可跨线程共享，`schedule` 线程安全）。
pub struct TimerService {
    inner: Arc<Inner>,
    join: Mutex<Option<JoinHandle<()>>>,
    fake: bool,
}

impl TimerService {
    /// 启动定时线程（真实时钟）。
    pub fn new() -> Self {
        let inner = Arc::new(Inner {
            state: Mutex::new(State {
                tasks: BTreeMap::new(),
                next_id: 1,
                stopped: false,
                now: Instant::now(),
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
            join: Mutex::new(join),
            fake: false,
        }
    }

    /// 创建一个不启动线程、由 [`FakeClock::advance`] 驱动的确定性定时器。
    pub fn fake() -> (Self, FakeClock) {
        let inner = Arc::new(Inner {
            state: Mutex::new(State {
                tasks: BTreeMap::new(),
                next_id: 1,
                stopped: false,
                now: Instant::now(),
            }),
            condvar: Condvar::new(),
        });
        (
            Self {
                inner: inner.clone(),
                join: Mutex::new(None),
                fake: true,
            },
            FakeClock { inner },
        )
    }

    /// 在 `delay` 之后执行一次 `task`，返回可取消的句柄。
    ///
    /// 服务已停止时任务被直接丢弃（返回的句柄 `accepted() == false`，`cancel()`
    /// 返回 `false`）。
    pub fn schedule(&self, delay: Duration, task: impl FnOnce() + Send + 'static) -> TimerHandle {
        let Ok(mut state) = self.inner.state.lock() else {
            return TimerHandle {
                inner: self.inner.clone(),
                key: None,
            };
        };
        if state.stopped {
            return TimerHandle {
                inner: self.inner.clone(),
                key: None,
            };
        }
        let at = if self.fake {
            state.now + delay
        } else {
            Instant::now() + delay
        };
        let id = state.next_id;
        state.next_id += 1;
        let key = (at, id);
        state.tasks.insert(key, Box::new(task));
        if !self.fake {
            self.inner.condvar.notify_one();
        }
        TimerHandle {
            inner: self.inner.clone(),
            key: Some(key),
        }
    }

    /// 当前仍在排队的任务数（不含已到期/已取消的条目）。
    pub fn pending(&self) -> usize {
        match self.inner.state.lock() {
            Ok(state) => state.tasks.len(),
            Err(_) => 0,
        }
    }

    /// 停止并等待定时线程退出；未到点的任务连同闭包一起清空，不再执行。
    pub fn stop(&self) {
        let already_stopped = match self.inner.state.lock() {
            Ok(mut state) => {
                let was = state.stopped;
                state.stopped = true;
                state.tasks.clear();
                was
            }
            Err(_) => true,
        };
        self.inner.condvar.notify_all();
        if already_stopped {
            return;
        }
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
        let stopped = self.inner.state.lock().map(|s| s.stopped).unwrap_or(true);
        f.debug_struct("TimerService")
            .field("stopped", &stopped)
            .field("pending", &self.pending())
            .finish()
    }
}

fn run_task(task: Task) {
    // panic 不得带走定时线程；定时任务只做短操作（存根摘除、回包派发），
    // 用户回调由存根表离线到独立线程执行。
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task));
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
                let next = state.tasks.first_key_value().map(|(key, _)| key.0);
                match next {
                    Some(at) if at <= now => {
                        if let Some((_, task)) = state.tasks.pop_first() {
                            break Some(task);
                        }
                        continue;
                    }
                    Some(at) => {
                        let delay = at - now;
                        let (guard, _timeout) = match inner.condvar.wait_timeout(state, delay) {
                            Ok(pair) => pair,
                            Err(_) => return,
                        };
                        state = guard;
                    }
                    None => {
                        state = match inner.condvar.wait(state) {
                            Ok(guard) => guard,
                            Err(_) => return,
                        };
                    }
                }
            }
        };
        if let Some(task) = task {
            run_task(task);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
        assert_eq!(timer.pending(), 0, "stop 必须清空待执行条目");
        // 停止后再 schedule 也不执行
        let fired2 = Arc::new(AtomicUsize::new(0));
        let fired2_in_task = fired2.clone();
        let handle = timer.schedule(Duration::from_millis(10), move || {
            fired2_in_task.fetch_add(1, Ordering::Relaxed);
        });
        assert!(!handle.accepted());
        assert!(!handle.cancel());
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

    #[test]
    fn fake_clock_runs_due_tasks_in_order_and_honours_cancel() {
        let (timer, clock) = TimerService::fake();
        let order = Arc::new(Mutex::new(Vec::new()));
        for i in 0..3u64 {
            let order = order.clone();
            timer.schedule(Duration::from_millis(10), move || {
                order.lock().unwrap().push(i);
            });
        }
        let cancelled = Arc::new(AtomicUsize::new(0));
        let cancelled_in_task = cancelled.clone();
        let handle = timer.schedule(Duration::from_millis(10), move || {
            cancelled_in_task.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(timer.pending(), 4);
        assert!(handle.cancel(), "取消应摘除待执行条目");
        assert!(!handle.cancel(), "重复取消是 no-op");
        assert_eq!(timer.pending(), 3);

        clock.advance(Duration::from_millis(9));
        assert!(order.lock().unwrap().is_empty(), "未到点不得执行");
        clock.advance(Duration::from_millis(1));
        assert_eq!(*order.lock().unwrap(), vec![0, 1, 2]);
        assert_eq!(cancelled.load(Ordering::Relaxed), 0);
        assert_eq!(timer.pending(), 0);
    }

    #[test]
    fn handle_expires_after_firing_and_stop_clears_fake_tasks() {
        let (timer, clock) = TimerService::fake();
        let fired = Arc::new(AtomicUsize::new(0));
        let fired_in_task = fired.clone();
        let handle = timer.schedule(Duration::from_millis(5), move || {
            fired_in_task.fetch_add(1, Ordering::Relaxed);
        });
        clock.advance(Duration::from_millis(5));
        assert_eq!(fired.load(Ordering::Relaxed), 1);
        assert!(!handle.cancel(), "已触发的句柄不能取消");

        let pending_fired = Arc::new(AtomicUsize::new(0));
        let pending_fired_in_task = pending_fired.clone();
        timer.schedule(Duration::from_millis(50), move || {
            pending_fired_in_task.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(timer.pending(), 1);
        timer.stop();
        assert_eq!(timer.pending(), 0);
        clock.advance(Duration::from_millis(100));
        assert_eq!(pending_fired.load(Ordering::Relaxed), 0, "stop 后不得执行");
    }

    #[test]
    fn panicking_task_does_not_stop_following_tasks() {
        let timer = TimerService::new();
        timer.schedule(Duration::from_millis(10), || panic!("timer task panic"));
        let (tx, rx) = mpsc::channel();
        timer.schedule(Duration::from_millis(30), move || {
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(2))
            .expect("前一个任务 panic 后，后续任务仍必须执行");
        assert_eq!(timer.pending(), 0);
    }
}
