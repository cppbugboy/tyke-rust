//! 读侧派发队列（所有平台后端共用）。
//!
//! 事件循环只负责把字节变成"完整逻辑消息"，消息先进**每连接有界队列**，再由
//! 业务线程池消费：
//!
//! - 同连接同一时刻只有一个 drain 任务 ⇒ 严格 FIFO；跨连接并行；
//! - 条数/字节超限即返回失败，由事件循环决定是回过载包再关、还是直接关
//!   （读侧背压）；
//! - 跨连接预算（服务端级 + 进程级）在入队时原子占用，在 drain 取出条目时、
//!   派发器关闭/清空时归还——**所有分支**（正常消费、关闭、清空、投递被拒绝）
//!   都必须释放，额度账本不能偏；
//! - `closed` 只拒收**新**消息，关闭前已完整收到的条目仍由 drain 任务交付
//!   （对齐 C++ `DropPartial()`）；服务端整体停止时才连同队列一起丢弃。
//!
//! ## 拒绝后的 draining 与唤醒
//!
//! 入队成功后需要有人排空。若负责投递的线程池拒绝（队列满/已停止），
//! `ensure_draining` 必须把 `draining` 复位并把本次调度失败的账务**原样回滚**：
//! 队列保留已入队条目与已占用额度（"已保留额度"），下一次入队或显式唤醒
//! （[`HandlerDispatch::retry_draining`] / 连接收尾的 `kick_draining`）时重新
//! 尝试投递。`draining` 置位与提交失败之间，其他线程看到的仍是"有人在排空"，
//! 因此不会出现两个并发 drain 任务破坏 FIFO。

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use tyke_common::{ClientId, MessageDispatch};
use tyke_protocol::parse_batch_payload;

use crate::budget::{Counter, ProcessBudget};
use crate::pool;

/// 业务消息处理器：在**业务线程池**上执行（同连接 FIFO、跨连接并行）。
pub type MessageHandler = Box<dyn Fn(ClientId, &[u8]) + Send + Sync>;

/// 读侧队列超限时的回调：`(连接, 原始消息字节) -> 可选回包字节`。
///
/// 在**事件循环线程**上调用，必须快（只做协议头/元数据解析，不做 I/O 等待）。
/// 返回 `Some(bytes)` 时，传输层把字节写进该连接待写队列，停止读新数据，
/// 待写队列排空后关闭连接；返回 `None` 则直接关闭（与没有钩子时相同）。
/// 批量帧不回调——没有单条请求可以对应。
pub type OverloadHandler = Box<dyn Fn(ClientId, &[u8]) -> Option<Vec<u8>> + Send + Sync>;

pub(crate) struct DispatchItem {
    pub(crate) data: Vec<u8>,
    pub(crate) batch: bool,
    /// 入队时是否占用了服务端/进程预算（豁免连接不入账；豁免标志可在运行期
    /// 切换，已入队条目按入队时的决定归还，账本不会因切换而泄漏）。
    pub(crate) charged: bool,
}

/// 跨连接预算的占用凭证：条目入队时占，条目出队/丢弃时还。
///
/// 服务端派发预算与进程预算在同一时刻占用、同一时刻归还，每个已计费条目
/// 携带一个 `charged` 标志；`reserved` 记录已计费条目占用的字节合计。
pub(crate) struct PerConnQueue {
    pub(crate) items: VecDeque<DispatchItem>,
    pub(crate) bytes: usize,
    /// 已向服务端/进程预算占用的字节数（仅 `charged` 条目）。
    pub(crate) reserved: usize,
    pub(crate) draining: bool,
    pub(crate) closed: bool,
}

impl Default for PerConnQueue {
    fn default() -> Self {
        Self {
            items: VecDeque::new(),
            bytes: 0,
            reserved: 0,
            draining: false,
            closed: false,
        }
    }
}

impl PerConnQueue {
    /// 入队；超限或已关闭时把数据**原样退回**（调用方可能还要用它回过载包）。
    ///
    /// 预算检查顺序：先看每连接条数/字节（不占全局额度），再原子占用服务端级
    /// 与进程级预算（任一失败即回滚另一路并退回数据）。
    pub(crate) fn push(
        &mut self,
        data: Vec<u8>,
        batch: bool,
        max_msgs: usize,
        max_bytes: usize,
        server: &Counter,
        exempt: bool,
        process: &ProcessBudget,
    ) -> Result<(), Vec<u8>> {
        if self.closed {
            return Err(data);
        }
        if max_msgs != 0 && self.items.len() >= max_msgs
            || (max_bytes != 0 && self.bytes + data.len() > max_bytes)
        {
            return Err(data);
        }
        let n = data.len();
        let charged = !exempt;
        if charged {
            if !server.try_reserve(n) {
                return Err(data);
            }
            if !process.try_reserve(n) {
                server.release(n);
                return Err(data);
            }
            self.reserved += n;
        }
        self.bytes += n;
        self.items.push_back(DispatchItem {
            data,
            batch,
            charged,
        });
        Ok(())
    }

    /// 从队列取出一个条目并归还其占用的预算额度。
    fn pop(&mut self, server: &Counter, process: &ProcessBudget) -> Option<DispatchItem> {
        let item = self.items.pop_front()?;
        let n = item.data.len();
        self.bytes = self.bytes.saturating_sub(n);
        if item.charged {
            self.reserved = self.reserved.saturating_sub(n);
            release_budget(server, process, n);
        }
        Some(item)
    }

    /// 丢弃全部队列条目并归还额度（服务端停止/拒绝回滚时用）。
    fn clear_and_release(&mut self, server: &Counter, process: &ProcessBudget) {
        self.items.clear();
        self.bytes = 0;
        let n = std::mem::take(&mut self.reserved);
        release_budget(server, process, n);
    }
}

pub(crate) fn release_budget(server: &Counter, process: &ProcessBudget, n: usize) {
    if n == 0 {
        return;
    }
    server.release(n);
    process.release(n);
}

/// 一次 `consume_server` 调用期间使用的派发上下文。
pub(crate) struct HandlerDispatch<'a> {
    pub(crate) id: ClientId,
    pub(crate) queue: &'a Arc<Mutex<PerConnQueue>>,
    pub(crate) handler: &'a Arc<MessageHandler>,
    pub(crate) max_msgs: usize,
    pub(crate) max_bytes: usize,
    /// 服务端级待派发预算（本计数器）。
    pub(crate) budget: &'a Counter,
    /// 连接是否已登记为预算豁免（逃生路径：跳过服务端/进程预算，仍受每连接限额）。
    pub(crate) exempt: bool,
    pub(crate) process: &'a ProcessBudget,
    /// 第一条因队列超限被退回的消息（批量帧不记录：没有单条请求可回包）。
    pub(crate) overflow: Option<Vec<u8>>,
}

impl HandlerDispatch<'_> {
    pub(crate) fn enqueue(&mut self, data: Vec<u8>, batch: bool) -> bool {
        // 队列锁只保护纯数据；即使某次持有者 panic 导致锁中毒，也恢复内部状态继续用，
        // 不能把"没入队"当成成功（那会静默丢消息）。
        let rejected = self
            .queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(
                data,
                batch,
                self.max_msgs,
                self.max_bytes,
                self.budget,
                self.exempt,
                self.process,
            )
            .err();
        let Some(data) = rejected else {
            self.ensure_draining();
            return true;
        };
        if !batch {
            self.overflow = Some(data);
        }
        false // 超限/已关闭 → 由读循环负责"回过载包 + 优雅关闭"
    }

    pub(crate) fn ensure_draining(&self) {
        let _ = kick_queue(
            self.id,
            self.queue,
            self.handler,
            self.budget,
            self.process,
        );
    }

}

impl MessageDispatch for HandlerDispatch<'_> {
    fn on_message(&mut self, message: Vec<u8>) -> bool {
        self.enqueue(message, false)
    }

    fn on_batch(&mut self, batch_payload: Vec<u8>) -> bool {
        self.enqueue(batch_payload, true)
    }
}

/// 连接登记表在传输后端之外的只读视图：运行时可配置的连接级预算参数。
///
/// 各平台后端用同一份结构承载服务端级预算与例外豁免，避免两套账本语义漂移。
#[derive(Clone, Debug, Default)]
pub struct BudgetConfig {
    /// 服务端级待派发字节上限（0 = 由每连接上限约束，不额外限总量）。
    pub max_pending_bytes: usize,
    /// 服务端级待写字节上限（0 = 由每连接上限约束，不额外限总量）。
    pub max_pending_write_bytes: usize,
    /// 命中以下身份条件的连接豁免服务端/进程预算（逃生路径，仍受每连接限额）。
    pub exempt_uids: Vec<u32>,
}

impl BudgetConfig {
    /// 某连接是否豁免跨连接预算（按对端 uid 判定；其他平台由各后端自行决定）。
    pub fn is_exempt_uid(&self, uid: u32) -> bool {
        self.exempt_uids.contains(&uid)
    }
}

/// 单个 drain 任务一次连续处理的条目上限：达到即重新排到线程池队尾让出 worker，
/// 避免一条积压很深的连接长期占住工作线程（跨连接公平性；per-connection FIFO 不变）。
pub(crate) const DRAIN_QUANTUM_MSGS: usize = 16;
/// 单个 drain 任务一次连续处理的字节上限（与条数上限先到为准）。
pub(crate) const DRAIN_QUANTUM_BYTES: usize = 256 * 1024;

/// 线程池拒绝投递后暂存的“待唤醒”队列。
///
/// drain 提交被拒时把队列登记在这里；全局池每完成一个任务就调用一次
/// [`wake_deferred`]，尝试把其中一条重新投递——不需要轮询线程，也不在 worker
/// 线程里无限等待（每个任务结束只做一次 O(1) 尝试）。队列的所有者（后端
/// 关闭/清空与 `Arc` 释放）消失后条目自动失效并被丢弃。
struct Deferred {
    id: ClientId,
    queue: std::sync::Weak<Mutex<PerConnQueue>>,
    handler: std::sync::Weak<MessageHandler>,
    budget: Counter,
    process: ProcessBudget,
}

static DEFERRED: Mutex<Vec<Deferred>> = Mutex::new(Vec::new());

fn defer_retry(entry: Deferred) {
    let mut list = DEFERRED.lock().unwrap_or_else(PoisonError::into_inner);
    // 同一队列只保留一条待唤醒记录（避免反复失败时列表膨胀）。
    let duplicate = entry.queue.upgrade().is_some_and(|q| {
        list.iter()
            .any(|e| e.queue.upgrade().is_some_and(|other| Arc::ptr_eq(&q, &other)))
    });
    if !duplicate {
        list.push(entry);
    }
}

/// 全局池完成一个任务后调用：尝试重新投递一个因池满而被推迟的队列。
///
/// 单次调用只处理一条，避免把 worker 变成调度循环；池仍满时条目放回队尾，
/// 等下一次任务完成再试。
pub(crate) fn wake_deferred() {
    let entry = {
        let mut list = DEFERRED.lock().unwrap_or_else(PoisonError::into_inner);
        if list.is_empty() {
            return;
        }
        list.remove(0)
    };
    let (Some(queue), Some(handler)) = (entry.queue.upgrade(), entry.handler.upgrade()) else {
        return; // 连接已关闭/释放
    };
    if kick_queue(entry.id, &queue, &handler, &entry.budget, &entry.process) {
        return;
    }
    // 仍然被拒：如果队列已空或已关闭就不再保留；否则在 kick_queue 的失败路径里
    // 已经重新登记了一条（defer_retry 去重），这里无需重复处理。
}

/// 尝试为一个仍有待处理条目的队列启动 drain 任务。
///
/// 返回 `true` 表示任务已成功提交（或已有 drain 在跑 / 队列为空）；
/// 返回 `false` 表示线程池拒绝——此时 `draining` 已复位，队列条目与其已保留额度
/// 原样留给下一次入队或后台唤醒（[`wake_deferred`]）。
pub(crate) fn kick_queue(
    id: ClientId,
    queue: &Arc<Mutex<PerConnQueue>>,
    handler: &Arc<MessageHandler>,
    budget: &Counter,
    process: &ProcessBudget,
) -> bool {
    let should_start = {
        let mut q = queue.lock().unwrap_or_else(PoisonError::into_inner);
        if q.draining || q.items.is_empty() {
            false
        } else {
            q.draining = true;
            true
        }
    };
    if !should_start {
        return true;
    }
    let queue = queue.clone();
    let handler = handler.clone();
    let budget = budget.clone();
    let process = process.clone();
    let task: Task = drain_loop(
        id,
        queue.clone(),
        handler.clone(),
        budget.clone(),
        process.clone(),
    );
    if pool::global().submit(task).is_err() {
        // 线程池拒绝：复位 draining，让下一次入队/唤醒重新投递。已入队条目与
        // 其已保留的预算额度保持不动——它们仍归本队列所有，直到被排空或关闭。
        {
            let mut q = queue.lock().unwrap_or_else(PoisonError::into_inner);
            q.draining = false;
        }
        if !queue.lock().unwrap_or_else(PoisonError::into_inner).closed {
            defer_retry(Deferred {
                id,
                queue: Arc::downgrade(&queue),
                handler: Arc::downgrade(&handler),
                budget,
                process,
            });
        }
        return false;
    }
    true
}

/// drain 任务主体：同一连接同一时刻只有一个（`draining` 标志），严格 FIFO；
/// 每处理一个 quantum 就把剩余条目重新排到线程池队尾，让其他连接能拿到 worker。
/// 调用前 `draining` 已置位；退出时（队列空）复位。
type Task = Box<dyn FnOnce() + Send + 'static>;

fn drain_loop(
    id: ClientId,
    queue: Arc<Mutex<PerConnQueue>>,
    handler: Arc<MessageHandler>,
    budget: Counter,
    process: ProcessBudget,
) -> Task {
    let queue_for_task = queue;
    let handler_for_task = handler;
    let budget_for_task = budget;
    let process_for_task = process;
    Box::new(move || {
        let mut processed_msgs = 0usize;
        let mut processed_bytes = 0usize;
        loop {
            let item = {
                let mut q = queue_for_task
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                // `closed` 只拒收新消息：关闭前已完整收到的条目仍必须交付
                // （对齐 C++ `DropPartial()`），因此这里不看 `closed`。
                match q.pop(&budget_for_task, &process_for_task) {
                    Some(item) => item,
                    None => {
                        q.draining = false;
                        return;
                    }
                }
            };
            processed_msgs += 1;
            processed_bytes += item.data.len();
            let quantum_done = processed_msgs >= DRAIN_QUANTUM_MSGS
                || processed_bytes >= DRAIN_QUANTUM_BYTES;
            if item.batch {
                if let Ok(msgs) = parse_batch_payload(&item.data) {
                    for sub in msgs {
                        handler_for_task(id, sub);
                    }
                }
            } else {
                handler_for_task(id, &item.data);
            }
            if quantum_done {
                let more = {
                    let q = queue_for_task
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    !q.items.is_empty()
                };
                if !more {
                    let mut q = queue_for_task
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    q.draining = false;
                    return;
                }
                // 让出 worker：把剩余条目重新排队（仍保持同连接同一时刻只有一个 drain）。
                let next: Task = drain_loop(
                    id,
                    queue_for_task.clone(),
                    handler_for_task.clone(),
                    budget_for_task.clone(),
                    process_for_task.clone(),
                );
                if pool::global().submit(next).is_err() {
                    {
                        let mut q = queue_for_task
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        q.draining = false;
                    }
                    defer_retry(Deferred {
                        id,
                        queue: Arc::downgrade(&queue_for_task),
                        handler: Arc::downgrade(&handler_for_task),
                        budget: budget_for_task,
                        process: process_for_task,
                    });
                }
                return;
            }
        }
    })
}

/// 关闭一条连接对应的读侧队列：拒收新消息、可选丢弃全部条目。
///
/// 无论 `drop_queued` 与否，被丢弃条目已占用的服务端/进程预算都会归还；
/// 已交付但仍留在队列里的条目仍由 drain 任务归还（见 `PerConnQueue::pop`）。
pub(crate) fn close_queue(
    queue: &Arc<Mutex<PerConnQueue>>,
    drop_queued: bool,
    budget: &Counter,
    process: &ProcessBudget,
) {
    let mut q = queue.lock().unwrap_or_else(PoisonError::into_inner);
    q.closed = true;
    if drop_queued {
        q.clear_and_release(budget, process);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::Counter;
        use std::sync::Condvar;
    use std::time::Duration;

    fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
        for _ in 0..600 {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        false
    }

    /// 服务端预算按条目占用、按条目归还：入队占，pop 后释放。
    #[test]
    fn enqueue_reserves_and_pop_releases_server_and_process_budget() {
        let server = Counter::new(10);
        let process = ProcessBudget::new(100);
        let mut q = PerConnQueue::default();
        assert!(q.push(b"1234".to_vec(), false, 8, 100, &server, false, &process).is_ok());
        assert!(q.push(b"567".to_vec(), false, 8, 100, &server, false, &process).is_ok());
        assert_eq!(server.snapshot().used, 7);
        assert_eq!(process.snapshot().used, 7);
        assert_eq!(server.snapshot().high_water, 7);
        // 服务端预算只剩 3 字节：4 字节条目被拒，且不留下任何占用。
        assert!(q.push(b"abcd".to_vec(), false, 8, 100, &server, false, &process).is_err());
        assert_eq!(server.snapshot().used, 7);
        assert_eq!(process.snapshot().used, 7);
        assert_eq!(server.snapshot().rejected, 1);
        // 服务端通过、进程拒绝：服务端占用必须回滚。
        let small_proc = ProcessBudget::new(9);
        assert!(q.push(b"12".to_vec(), false, 8, 100, &server, false, &small_proc).is_ok());
        let err = q.push(b"123".to_vec(), false, 8, 100, &server, false, &small_proc);
        assert!(err.is_err(), "进程预算不足必须拒绝");
        assert_eq!(server.snapshot().used, 9, "进程拒绝后服务端占用必须回滚");
        assert_eq!(small_proc.snapshot().used, 2);
        // 全部取出后两路额度归零。
        while q.pop(&server, &small_proc).is_some() {}
        assert_eq!(server.snapshot().used, 0);
        assert_eq!(small_proc.snapshot().used, 0);
    }

    /// 豁免连接绕开服务端/进程预算，但仍受每连接限额。
    #[test]
    fn exempt_connection_skips_cross_connection_budget_but_keeps_per_conn_limit() {
        let server = Counter::new(1);
        let process = ProcessBudget::new(1);
        let mut q = PerConnQueue::default();
        assert!(q.push(b"1234".to_vec(), false, 1, 100, &server, true, &process).is_ok());
        // 每连接条数仍生效。
        assert!(q.push(b"5".to_vec(), false, 1, 100, &server, true, &process).is_err());
        assert_eq!(server.snapshot().used, 0);
        assert_eq!(process.snapshot().used, 0);
        assert_eq!(server.snapshot().rejected, 0);
        while q.pop(&server, &process).is_some() {}
        assert_eq!(server.snapshot().used, 0);
        let q = Arc::new(Mutex::new(q));
        close_queue(&q, true, &server, &process);
        assert!(q.lock().unwrap().closed);
    }

    /// 关闭时丢弃条目必须归还服务端与进程预算（所有分支释放额度）。
    #[test]
    fn close_queue_drop_queued_releases_budget() {
        let server = Counter::new(100);
        let process = ProcessBudget::new(100);
        let q = Arc::new(Mutex::new(PerConnQueue::default()));
        {
            let mut guard = q.lock().unwrap();
            guard.push(b"12345".to_vec(), false, 8, 100, &server, false, &process).unwrap();
            guard.push(b"678".to_vec(), true, 8, 100, &server, false, &process).unwrap();
        }
        assert_eq!(server.snapshot().used, 8);
        assert_eq!(process.snapshot().used, 8);
        close_queue(&q, true, &server, &process);
        assert!(q.lock().unwrap().closed);
        assert_eq!(server.snapshot().used, 0);
        assert_eq!(process.snapshot().used, 0);
        // 关闭后的 push 一律拒绝。
        assert!(q
            .lock()
            .unwrap()
            .push(b"x".to_vec(), false, 8, 100, &server, false, &process)
            .is_err());
        assert_eq!(server.snapshot().used, 0);
    }

    /// close_queue(drop_queued=false) 只拒收新消息，已入队条目仍由 drain 释放。
    #[test]
    fn close_queue_keep_queued_releases_on_drain() {
        let server = Counter::new(100);
        let process = ProcessBudget::new(100);
        let q = Arc::new(Mutex::new(PerConnQueue::default()));
        q.lock()
            .unwrap()
            .push(b"abc".to_vec(), false, 8, 100, &server, false, &process)
            .unwrap();
        close_queue(&q, false, &server, &process);
        assert_eq!(server.snapshot().used, 3, "保留给已收到的条目");
        let item = q.lock().unwrap().pop(&server, &process).unwrap();
        assert_eq!(item.data, b"abc");
        assert_eq!(server.snapshot().used, 0);
        assert_eq!(process.snapshot().used, 0);
    }

    /// 线程池队列被占满时：drain 提交被拒绝 → draining 复位、已入队条目与其
    /// 已保留额度保留；池腾出空间后显式 kick（唤醒）能把遗留条目全部交付并释放额度。
    #[test]
    fn rejected_drain_keeps_reserved_budget_and_wakes_later() {
        let previous = pool::global().queue_limit();
        // 先恢复无上限并排空，避免并行测试遗留的占位影响本用例。
        pool::set_queue_limit(0);
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        // 占满全部 worker（线程数随机器核数变化，不能写死 2）。
        for _ in 0..pool::global().size() {
            let gate_task = gate.clone();
            pool::global()
                .submit(Box::new(move || {
                    let (lock, cv) = &*gate_task;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                }))
                .unwrap_or_else(|_| panic!("阻塞任务需进入全局池"));
        }
        assert!(wait_until(|| pool::global().queued() == 0));

        let server = Counter::new(100);
        let process = ProcessBudget::new(100);
        let q = Arc::new(Mutex::new(PerConnQueue::default()));
        q.lock()
            .unwrap()
            .push(b"hello".to_vec(), false, 8, 100, &server, false, &process)
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let seen2 = seen.clone();
        let handler: Arc<MessageHandler> = Arc::new(Box::new(move |_id, data| {
            seen2.lock().unwrap().push(data.to_vec());
        }));

        // worker 全部阻塞后：上限压到 1 并占满唯一槽位，确保 kick 被确定性拒绝。
        pool::set_queue_limit(1);
        assert!(pool::global().submit(Box::new(|| {})).is_ok(), "队列空的，占位任务应入队");

        let kicked = kick_queue(ClientId(1), &q, &handler, &server, &process);
        assert!(!kicked, "队列满时 drain 提交必须失败并复位 draining");
        assert!(!q.lock().unwrap().draining, "拒绝后 draining 必须复位");
        assert_eq!(q.lock().unwrap().items.len(), 1, "已入队条目必须保留");
        assert_eq!(server.snapshot().used, 5, "已保留额度必须保留");
        assert_eq!(process.snapshot().used, 5);
        assert!(seen.lock().unwrap().is_empty());

        // 放开阻塞并恢复上限，再显式唤醒。
        {
            let (lock, cv) = &*gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        pool::set_queue_limit(previous);
        assert!(wait_until(|| kick_queue(
            ClientId(1),
            &q,
            &handler,
            &server,
            &process
        )));
        assert!(wait_until(|| seen.lock().unwrap().len() == 1));
        assert_eq!(seen.lock().unwrap()[0], b"hello");
        assert!(wait_until(|| server.snapshot().used == 0 && process.snapshot().used == 0));
        assert!(wait_until(|| !q.lock().unwrap().draining));
        assert!(q.lock().unwrap().items.is_empty());
    }

}
