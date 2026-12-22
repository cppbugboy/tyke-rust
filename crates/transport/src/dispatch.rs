//! 读侧派发队列（所有平台后端共用）。
//!
//! 事件循环只负责把字节变成"完整逻辑消息"，消息先进**每连接有界队列**，再由
//! 业务线程池消费：
//!
//! - 同连接同一时刻只有一个 drain 任务 ⇒ 严格 FIFO；跨连接并行；
//! - 条数/字节超限即返回失败，由事件循环决定是回过载包再关、还是直接关
//!   （读侧背压）；
//! - `closed` 只拒收**新**消息，关闭前已完整收到的条目仍由 drain 任务交付
//!   （对齐 C++ `DropPartial()`）；服务端整体停止时才连同队列一起丢弃。

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use tyke_common::{ClientId, MessageDispatch};
use tyke_protocol::parse_batch_payload;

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
}

#[derive(Default)]
pub(crate) struct PerConnQueue {
    pub(crate) items: VecDeque<DispatchItem>,
    pub(crate) bytes: usize,
    pub(crate) draining: bool,
    pub(crate) closed: bool,
}

impl PerConnQueue {
    /// 入队；超限或已关闭时把数据**原样退回**（调用方可能还要用它回过载包）。
    pub(crate) fn push(
        &mut self,
        data: Vec<u8>,
        batch: bool,
        max_msgs: usize,
        max_bytes: usize,
    ) -> Result<(), Vec<u8>> {
        if self.closed {
            return Err(data);
        }
        if self.items.len() >= max_msgs || self.bytes + data.len() > max_bytes {
            return Err(data);
        }
        self.bytes += data.len();
        self.items.push_back(DispatchItem { data, batch });
        Ok(())
    }
}

pub(crate) struct HandlerDispatch<'a> {
    pub(crate) id: ClientId,
    pub(crate) queue: &'a Arc<Mutex<PerConnQueue>>,
    pub(crate) handler: &'a Arc<MessageHandler>,
    pub(crate) max_msgs: usize,
    pub(crate) max_bytes: usize,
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
            .push(data, batch, self.max_msgs, self.max_bytes)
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
        let should_start = {
            let mut q = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
            if q.draining || q.items.is_empty() {
                false
            } else {
                q.draining = true;
                true
            }
        };
        if !should_start {
            return;
        }
        let queue = self.queue.clone();
        let handler = self.handler.clone();
        let id = self.id;
        pool::global().submit(Box::new(move || {
            loop {
                let item = {
                    let mut q = queue.lock().unwrap_or_else(PoisonError::into_inner);
                    // `closed` 只拒收新消息：关闭前已完整收到的条目仍必须交付
                    // （对齐 C++ `DropPartial()`），因此这里不看 `closed`。
                    match q.items.pop_front() {
                        Some(item) => {
                            q.bytes = q.bytes.saturating_sub(item.data.len());
                            item
                        }
                        None => {
                            q.draining = false;
                            return;
                        }
                    }
                };
                if item.batch {
                    if let Ok(msgs) = parse_batch_payload(&item.data) {
                        for sub in msgs {
                            handler(id, sub);
                        }
                    }
                } else {
                    handler(id, &item.data);
                }
            }
        }));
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
