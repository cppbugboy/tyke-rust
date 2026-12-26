//! "传输层 ↔ 协议层"之间的契约（与 C++ `tyke/common/frame_consumer.h` 同构）。
//!
//! ## 为什么需要这一层
//!
//! 传输层（Linux epoll / Windows IOCP/命名管道）只该搬运字节；帧边界、分片重组、
//! 批量帧的原子性都是**协议语义**。把方向倒过来：
//!
//! ```text
//!   transport(纯字节) ──push 字节──▶ FrameConsumer ◀──impl── protocol(帧/分片/批量)
//!                                        │
//!                                        └──push 逻辑消息──▶ MessageDispatch(派发/背压)
//! ```
//!
//! 于是传输层对"tyke 的 5 字节帧头"一无所知，换一种编码只需换 `protocol` 的实现。
//!
//! ## 每连接状态
//!
//! 分片重组是**每连接**状态，但其内容属于协议私有。传输层只持有
//! `Box<dyn FrameState>` 这个不透明句柄，由 [`FrameConsumer::new_connection`] 创建、
//! 随连接销毁。

/// 帧边界描述：传输层唯一需要的"协议知识"，且由协议层注入。
///
/// 长度前缀是所有"长度分隔帧协议"的共同点；把它抽象成数值，传输层就能为任意
/// 此类协议搬运字节。
pub trait FrameCodec {
    /// 长度前缀的字节数（tyke 为 4）。
    fn prefix_size(&self) -> usize;

    /// 从长度前缀算出**整帧**字节数（含前缀）。
    ///
    /// 返回 `None` 表示前缀非法（调用方按协议错误处理）。
    fn peek_frame_len(&self, prefix: &[u8]) -> Option<u32>;

    /// 单帧允许的最大字节数（超长即断连，防 DoS）。
    fn max_frame_len(&self) -> u32;
}

/// 已完整逻辑消息的投递出口。
///
/// 由传输层实现（它持有每连接的派发队列与背压策略），或由测试直接实现。
/// 返回 `false` 表示"别再喂了"（队列满/停机），传输层应关闭该连接。
pub trait MessageDispatch {
    /// 一条完整逻辑消息（协议字节：28B 头 + 元数据 + 内容）。
    fn on_message(&mut self, message: Vec<u8>) -> bool;

    /// 一整条批量帧载荷（**未拆分**）。
    ///
    /// 批量帧必须整帧交给派发器：队列上限只按整帧判定一次，拆成子消息逐条入队
    /// 会出现"前几条进队、最后一条超限"的半套消息。
    fn on_batch(&mut self, batch_payload: Vec<u8>) -> bool;
}

/// 每连接协议状态的不透明句柄。
pub trait FrameState: Send {
    /// 丢弃未完成的重组状态（连接关闭时调用）。
    fn reset(&mut self);

    /// 供协议层取回自己的具体状态类型。
    ///
    /// 对象安全的下转型入口：传输层只持有 `dyn FrameState`，协议层用它拿回
    /// `ConnState`。不用 trait upcasting，避免绑定到较新的编译器特性。
    fn as_any_mut(&mut self) -> &mut dyn core::any::Any;
}

/// 把"读缓冲里的字节"变成"逻辑消息"的唯一入口。
pub trait FrameConsumer: Send + Sync {
    /// 为一条新连接创建协议私有状态（分片重组等）。
    fn new_connection(&self) -> Box<dyn FrameState>;

    /// 服务端：处理读缓冲里所有完整帧，把逻辑消息交给 `dispatch`。
    ///
    /// `raw` 会被就地消费（已消费前缀被移除，半帧保留）。返回 `false` 表示
    /// 协议错误或投递失败，调用方应关闭连接。
    fn consume_server(
        &self,
        state: &mut dyn FrameState,
        raw: &mut Vec<u8>,
        dispatch: &mut dyn MessageDispatch,
    ) -> bool;

    /// 客户端：处理读缓冲里所有完整帧，逻辑消息**追加**进 `out`。
    ///
    /// 追加而不是覆盖：一次读里可能有多条逻辑消息，由调用方决定何时回调、
    /// 回调后何时清空。
    fn consume_client(
        &self,
        state: &mut dyn FrameState,
        raw: &mut Vec<u8>,
        out: &mut Vec<Vec<u8>>,
    ) -> ConsumeOutcome;
}

/// 客户端一次消费的结果。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConsumeOutcome {
    /// 本轮解析出过完整逻辑消息（空消息也算）。
    pub got_message: bool,
    /// 协议错误原因（`None` 表示成功）。
    pub error: Option<String>,
    /// 协议错误的机器可读分类（与 C++/Go 内部错误码数值一致）。
    pub error_kind: Option<crate::TransportError>,
}

impl ConsumeOutcome {
    pub fn ok(got_message: bool) -> Self {
        Self {
            got_message,
            error: None,
            error_kind: None,
        }
    }

    pub fn failed(reason: impl Into<String>) -> Self {
        Self::failed_with(crate::TransportError::ProtocolError, reason)
    }

    pub fn failed_with(kind: crate::TransportError, reason: impl Into<String>) -> Self {
        Self {
            got_message: false,
            error: Some(reason.into()),
            error_kind: Some(kind),
        }
    }

    pub fn is_failed(&self) -> bool {
        self.error.is_some()
    }
}
