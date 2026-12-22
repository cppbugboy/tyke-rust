//! tyke 的**跨层词汇** crate。
//!
//! 与 C++ 的 `tyke/common/`、Go 的 `common/` 一一对应：这里只放"协议层、传输层、
//! 业务层都要用"的类型与常量，**不放任何 I/O、不放任何业务语义**。
//!
//! 设计原则（沿用 C++/Go 的既有约定）：
//! - 协议常量单点定义在这里，其它 crate 一律引用，不写字面量；
//! - 两套错误码严格分开：`StatusCode`（业务、允许上线路）与
//!   `TransportError`（内部传输、绝不上线路），数值跨语言契约固定；
//! - 枚举显式写数值，`arch_guard` 才能做三方一致性检查。

#![forbid(unsafe_code)]

pub mod frame_consumer;

pub use frame_consumer::{ConsumeOutcome, FrameCodec, FrameConsumer, FrameState, MessageDispatch};

// ---------------------------------------------------------------------------
// 协议常量（PROTOCOL.md 是唯一权威，这里的数值必须与之逐字一致）
// ---------------------------------------------------------------------------

/// 协议头固定 28 字节：`[magic 4][msg_type 4][reserved 12][metadata_len 4][content_len 4]`。
pub const PROTOCOL_HEADER_SIZE: usize = 28;

/// 魔数 `"TYKE"`。
pub const PROTOCOL_MAGIC: [u8; 4] = *b"TYKE";

/// 当前线协议版本，写入 `reserved[0]`（偏移 0x08）。
///
/// 策略与 C++/Go 严格一致：编码写 [`PROTOCOL_VERSION`]，解码要求对端版本
/// **严格等于**它；`0`（未版本化）也拒绝。
pub const PROTOCOL_VERSION: u32 = 1;

// ---- 四个互不相同的长度上限（PROTOCOL.md §8，别混用）----

/// 元数据 JSON 段上限（256 KiB）。
pub const MAX_METADATA_LEN: usize = 256 * 1024;

/// 内容二进制段上限（1 MiB）。
pub const MAX_CONTENT_LEN: usize = 1024 * 1024;

/// 单帧载荷上限（1 MiB）——超出即触发分片。
pub const MAX_FRAME_PAYLOAD_LEN: usize = 1024 * 1024;

/// 分片重组后的整条逻辑消息上限（1 MiB）。
pub const MAX_MESSAGE_LEN: usize = 1024 * 1024;

/// 分片块大小（64 KiB）。
pub const FRAGMENT_CHUNK_SIZE: usize = 64 * 1024;

/// 批量帧里的子消息数量上限（防 DoS 放大）。
pub const MAX_BATCH_COUNT: usize = 1024;

/// 请求的默认超时（毫秒）：元数据里 `timeout == 0` 时生效。
///
/// 与 C++ `kDefaultTimeoutMs`、Go `DefaultTimeoutMs` 同值——服务端按它回
/// `StatusCode::Timeout`，客户端按它设等响应的上限。
pub const DEFAULT_TIMEOUT_MS: u64 = 5000;

/// 内容类型白名单（`""` 视为"未指定"，合法）。
///
/// C++ `IsKnownContentType` / Go `common.IsKnownContentType` 同语义：未知类型是
/// **调用方错误**（回 `StatusCode::ContentError`），不是"按 text 处理"。
pub fn is_known_content_type(value: &str) -> bool {
    matches!(value, "" | "text" | "json" | "binary")
}

/// 发布路径的内容类型：空串/未知值按 `"binary"` 投递。
///
/// 与 C++ `PublishHandler`、Go `PublishHandler` 一致——发布方没声明类型时，
/// 订阅方拿到的是二进制，而不是被猜成文本。
pub fn publish_content_type(value: &str) -> &str {
    if is_known_content_type(value) && !value.is_empty() {
        value
    } else {
        "binary"
    }
}

// ---------------------------------------------------------------------------
// 跨层标识
// ---------------------------------------------------------------------------

/// 一条已建立连接的身份，由服务端在 accept 时分配。
///
/// 用 newtype 而不是裸 `u64`：Rust 里把"连接号"和"随便一个 u64"混用是常见的
/// 静默 bug 来源。C++/Go 侧是 `using ClientId = uint64_t` / `type ClientId uint64`。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(pub u64);

impl From<u64> for ClientId {
    fn from(v: u64) -> Self {
        Self(v)
    }
}

impl From<ClientId> for u64 {
    fn from(v: ClientId) -> Self {
        v.0
    }
}

// ---------------------------------------------------------------------------
// 消费结论（传输层/协议层/业务层之间的"这批字节怎么算"）
// ---------------------------------------------------------------------------

/// 回调处理完一段数据后的三种结果。
///
/// 与 C++ `ConsumeState` / Go 的 `*uint32` 返回值语义一致：只说字节数时，
/// `0` 既可能是"不完整，再等等"也可能是"非法，丢掉"，两种处理完全相反，
/// 所以必须显式区分。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConsumeState {
    /// 数据不完整，保留未消费字节等待更多数据。
    Incomplete,
    /// 数据确认非法，整段丢弃。
    Discard,
    /// 已消费 `consumed` 字节（小于输入长度时保留剩余）。
    Consumed,
}

/// 消费结论：状态 + 字节数。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsumeResult {
    state: ConsumeState,
    consumed: u32,
}

impl ConsumeResult {
    /// 数据不完整，等待更多数据。
    pub const fn incomplete() -> Self {
        Self {
            state: ConsumeState::Incomplete,
            consumed: 0,
        }
    }

    /// 数据确认非法，整段丢弃。
    pub const fn discard() -> Self {
        Self {
            state: ConsumeState::Discard,
            consumed: 0,
        }
    }

    /// 消费 `n` 字节；`n < 输入长度` 时保留剩余字节。
    pub const fn consumed(n: u32) -> Self {
        Self {
            state: ConsumeState::Consumed,
            consumed: n,
        }
    }

    pub const fn state(&self) -> ConsumeState {
        self.state
    }

    pub const fn consumed_bytes(&self) -> u32 {
        self.consumed
    }
}

// ---------------------------------------------------------------------------
// 两套错误码（严格分开：业务码上线路，内部码不上线路）
// ---------------------------------------------------------------------------

/// 业务状态码：**唯一允许序列化进元数据**的错误码。
///
/// 数值是跨语言契约（PROTOCOL.md §3，`arch_guard.py` 校验三方一致）。
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatusCode {
    None = 0,
    Success = 1,
    Failed = 2,
    Timeout = 3,
    ContentError = 4,
    RouteError = 5,
    Internal = 6,
    InvalidArgument = 7,
    PeerDisconnected = 8,
    NoPermission = 9,
    VersionIncompatible = 10,
    Overloaded = 11,
    Unsupported = 12,
}

impl StatusCode {
    /// 数值 → 枚举；未知值一律映射为 [`StatusCode::Failed`]（与 C++/Go 的兜底一致）。
    pub const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::None,
            1 => Self::Success,
            2 => Self::Failed,
            3 => Self::Timeout,
            4 => Self::ContentError,
            5 => Self::RouteError,
            6 => Self::Internal,
            7 => Self::InvalidArgument,
            8 => Self::PeerDisconnected,
            9 => Self::NoPermission,
            10 => Self::VersionIncompatible,
            11 => Self::Overloaded,
            12 => Self::Unsupported,
            _ => Self::Failed,
        }
    }

    /// 是否可重试：`Timeout` / `PeerDisconnected` / `Overloaded` 可重试。
    ///
    /// 其余（尤其 `ContentError` / `InvalidArgument` / `NoPermission` /
    /// `VersionIncompatible` / `Unsupported`）重试无效。
    pub const fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::Timeout | Self::PeerDisconnected | Self::Overloaded
        )
    }
}

/// 传输/解析层的内部错误码——**永不写入元数据、永不上线路**。
///
/// 数值与 C++ `InternalErrorCode`、Go `TransportErrorCode` 的前 8 项一一对应。
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportError {
    None = 0,
    ConnectFailed = 1,
    WriteFailed = 2,
    ReadTimeout = 3,
    PeerClosed = 4,
    ProtocolError = 5,
    PoolExhausted = 6,
    NotConnected = 7,
}

// ---------------------------------------------------------------------------
// 消息类型
// ---------------------------------------------------------------------------

/// 消息类型（PROTOCOL.md §2，编号 0–12 是线上契约）。
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageType {
    None = 0,
    SyncRequest = 1,
    AsyncRequest = 2,
    AsyncRequestCallback = 3,
    AsyncRequestFuture = 4,
    SyncResponse = 5,
    AsyncResponse = 6,
    AsyncResponseCallback = 7,
    AsyncResponseFuture = 8,
    Subscribe = 9,
    Unsubscribe = 10,
    Publish = 11,
    Event = 12,
}

impl MessageType {
    /// 数值 → 枚举；未知值返回 `None`（与 C++/Go 的容忍策略一致）。
    pub const fn from_u32(v: u32) -> Self {
        match v {
            1 => Self::SyncRequest,
            2 => Self::AsyncRequest,
            3 => Self::AsyncRequestCallback,
            4 => Self::AsyncRequestFuture,
            5 => Self::SyncResponse,
            6 => Self::AsyncResponse,
            7 => Self::AsyncResponseCallback,
            8 => Self::AsyncResponseFuture,
            9 => Self::Subscribe,
            10 => Self::Unsubscribe,
            11 => Self::Publish,
            12 => Self::Event,
            _ => Self::None,
        }
    }

    /// 是否属于请求方向（1–4）——分派器据此区分入站请求与响应。
    pub const fn is_request(self) -> bool {
        matches!(
            self,
            Self::SyncRequest
                | Self::AsyncRequest
                | Self::AsyncRequestCallback
                | Self::AsyncRequestFuture
        )
    }

    /// 请求类型 → 配对的响应类型（1→5、2→6、3→7、4→8）；非请求方向返回 `None`。
    ///
    /// 与 C++ `ReplyTypeFor`、Go `replyTypeFor` 逐项一致：**只有请求方向可以回包**，
    /// 响应/订阅/事件返回 `None`，否则会形成回声风暴。
    pub const fn reply_type(self) -> Option<Self> {
        match self {
            Self::SyncRequest => Some(Self::SyncResponse),
            Self::AsyncRequest => Some(Self::AsyncResponse),
            Self::AsyncRequestCallback => Some(Self::AsyncResponseCallback),
            Self::AsyncRequestFuture => Some(Self::AsyncResponseFuture),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 上限数值是跨语言契约，改动必须同时改 PROTOCOL.md 与另两套实现。
    #[test]
    fn limits_match_protocol_md() {
        assert_eq!(PROTOCOL_HEADER_SIZE, 28);
        assert_eq!(PROTOCOL_VERSION, 1);
        assert_eq!(&PROTOCOL_MAGIC, b"TYKE");
        assert_eq!(MAX_METADATA_LEN, 256 * 1024);
        assert_eq!(MAX_CONTENT_LEN, 1024 * 1024);
        assert_eq!(MAX_FRAME_PAYLOAD_LEN, 1024 * 1024);
        assert_eq!(MAX_MESSAGE_LEN, 1024 * 1024);
        assert_eq!(FRAGMENT_CHUNK_SIZE, 64 * 1024);
        assert_eq!(MAX_BATCH_COUNT, 1024);
    }

    /// 状态码必须从 0 起连续、且可重试集合固定。
    #[test]
    fn status_codes_are_contiguous_and_retryable_set_is_stable() {
        for (v, want) in [
            (0u8, StatusCode::None),
            (1, StatusCode::Success),
            (12, StatusCode::Unsupported),
        ] {
            assert_eq!(StatusCode::from_u8(v), want);
        }
        assert_eq!(StatusCode::from_u8(200), StatusCode::Failed);
        let retryable: Vec<u8> = (0u8..=12)
            .filter(|v| StatusCode::from_u8(*v).is_retryable())
            .collect();
        assert_eq!(retryable, vec![3, 8, 11]);
    }

    #[test]
    fn message_types_roundtrip_and_request_direction() {
        for v in 0u32..=12 {
            assert_eq!(MessageType::from_u32(v) as u32, v);
        }
        assert_eq!(MessageType::from_u32(99), MessageType::None);
        assert!(MessageType::SyncRequest.is_request());
        assert!(!MessageType::SyncResponse.is_request());
    }

    #[test]
    fn reply_types_pair_each_request_direction() {
        for (req, want) in [
            (MessageType::SyncRequest, MessageType::SyncResponse),
            (MessageType::AsyncRequest, MessageType::AsyncResponse),
            (
                MessageType::AsyncRequestCallback,
                MessageType::AsyncResponseCallback,
            ),
            (
                MessageType::AsyncRequestFuture,
                MessageType::AsyncResponseFuture,
            ),
        ] {
            assert_eq!(req.reply_type(), Some(want));
        }
        for t in [
            MessageType::None,
            MessageType::SyncResponse,
            MessageType::Subscribe,
            MessageType::Unsubscribe,
            MessageType::Publish,
            MessageType::Event,
        ] {
            assert_eq!(t.reply_type(), None, "{t:?} 不是请求方向，不能回包");
        }
    }

    #[test]
    fn content_type_whitelist_and_publish_fallback() {
        for ok in ["", "text", "json", "binary"] {
            assert!(is_known_content_type(ok), "{ok:?} 应合法");
        }
        for bad in ["xml", "Text", "application/json"] {
            assert!(!is_known_content_type(bad), "{bad:?} 应非法");
        }
        assert_eq!(publish_content_type("text"), "text");
        assert_eq!(publish_content_type("json"), "json");
        assert_eq!(publish_content_type(""), "binary");
        assert_eq!(publish_content_type("xml"), "binary");
        assert_eq!(DEFAULT_TIMEOUT_MS, 5000);
    }

    #[test]
    fn consume_result_constructors() {
        assert_eq!(
            ConsumeResult::incomplete().state(),
            ConsumeState::Incomplete
        );
        assert_eq!(ConsumeResult::discard().state(), ConsumeState::Discard);
        assert_eq!(ConsumeResult::consumed(7).consumed_bytes(), 7);
    }
}
