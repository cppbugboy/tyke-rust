//! 协议层错误。
//!
//! 与 C++ 的 `DecodeResult::Invalid(discard, message)` / Go 的 `(bool, dataSize)`
//! 语义对齐：**"不完整"与"非法"必须是两种不同的结果**，因为调用方对它们的处理
//! 完全相反（等更多数据 vs 丢弃）。这里用 `ProtocolError` 表达"非法"的具体原因，
//! "不完整"由各 `*Outcome` 的 `Incomplete` 变体表达，不用错误类型。

use core::fmt;

/// 协议层解析/编码失败的具体原因。
///
/// 只用于**诊断与断言**：线上行为由 `*Outcome` 里的 `discard` 字节数决定，
/// 与错误文案无关（文案不参与任何跨语言比较）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProtocolError {
    /// 数据不足 28 字节，连协议头都不完整。
    ShortHeader { got: usize },
    /// 魔数不是 `TYKE`。
    MagicMismatch { found: [u8; 4] },
    /// 对端版本与本地不一致（必须整帧拒绝，PROTOCOL.md §1.1）。
    VersionMismatch { peer: u32, local: u32 },
    /// 元数据段超过 256 KiB。
    MetadataTooLarge { len: usize, max: usize },
    /// 内容段超过 1 MiB。
    ContentTooLarge { len: usize, max: usize },
    /// 整条逻辑消息（头 + 元数据 + 内容）超过 1 MiB。
    MessageTooLarge { len: usize, max: usize },
    /// 单帧载荷超过 1 MiB。
    FrameTooLarge { len: usize, max: usize },
    /// 帧长度字段非法（`total_len == 0` 或超出上限）。
    BadFrameLength { total_len: u32 },
    /// 分片载荷不足 8 字节（缺 `[total_size][offset]` 头）。
    FragmentPayloadTooShort { len: usize },
    /// 分片 `total_size` 为 0（空消息不通过分片传输）。
    FragmentTotalZero,
    /// 分片 `total_size` 中途变化。
    FragmentTotalChanged { prev: u32, now: u32 },
    /// 分片 `offset` 与已接收字节数不符（重复/空洞/乱序）。
    FragmentOffsetOutOfOrder {
        offset: u32,
        expected: u32,
        chunk: usize,
    },
    /// 分片越界：`offset + chunk > total_size`。
    FragmentOutOfBounds {
        offset: u32,
        chunk: usize,
        total: u32,
    },
    /// 分片声明的 `total_size` 超过整条消息上限。
    FragmentTotalTooLarge { total: u32, max: u32 },
    /// 批量帧的子消息数量为 0 或超过 1024。
    BatchCountOutOfRange { count: usize, max: usize },
    /// 批量帧载荷结构损坏（长度前缀越界或为 0）。
    BatchMalformed { offset: usize },
    /// 元数据段不是合法 JSON。
    MetadataInvalidJson { detail: String },
    /// 元数据段是合法 JSON 但不是对象。
    MetadataNotObject,
    /// 元数据里的数值不在协议支持域内（整数超出 `int64`/`uint64`、浮点溢出为非有限值）。
    MetadataValueOutOfDomain { detail: String },
    /// 元数据编码失败：值不在协议支持域内（整数越界、非有限浮点等），不产生帧。
    MetadataEncodeFailed { detail: String },
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShortHeader { got } => write!(f, "协议头不完整：{got} < 28 字节"),
            Self::MagicMismatch { found } => {
                write!(
                    f,
                    "魔数不匹配：{:?} != \"TYKE\"",
                    String::from_utf8_lossy(found)
                )
            }
            Self::VersionMismatch { peer, local } => {
                write!(f, "协议版本不匹配：对端 {peer}，本地 {local}")
            }
            Self::MetadataTooLarge { len, max } => write!(f, "元数据过长：{len} > {max}"),
            Self::ContentTooLarge { len, max } => write!(f, "内容过长：{len} > {max}"),
            Self::MessageTooLarge { len, max } => write!(f, "逻辑消息过长：{len} > {max}"),
            Self::FrameTooLarge { len, max } => write!(f, "帧载荷过长：{len} > {max}"),
            Self::BadFrameLength { total_len } => write!(f, "帧长度字段非法：{total_len}"),
            Self::FragmentPayloadTooShort { len } => write!(f, "分片载荷过短：{len} < 8"),
            Self::FragmentTotalZero => write!(f, "分片 total_size 不得为 0"),
            Self::FragmentTotalChanged { prev, now } => {
                write!(f, "分片 total_size 中途变化：{prev} -> {now}")
            }
            Self::FragmentOffsetOutOfOrder {
                offset,
                expected,
                chunk,
            } => {
                write!(
                    f,
                    "分片 offset 不连续：{offset} != 期望 {expected}（chunk={chunk}）"
                )
            }
            Self::FragmentOutOfBounds {
                offset,
                chunk,
                total,
            } => {
                write!(f, "分片越界：{offset}+{chunk} > {total}")
            }
            Self::FragmentTotalTooLarge { total, max } => {
                write!(f, "分片 total_size 超上限：{total} > {max}")
            }
            Self::BatchCountOutOfRange { count, max } => {
                write!(f, "批量帧子消息数量非法：{count}（上限 {max}）")
            }
            Self::BatchMalformed { offset } => write!(f, "批量帧载荷损坏，偏移 {offset}"),
            Self::MetadataInvalidJson { detail } => write!(f, "元数据不是合法 JSON：{detail}"),
            Self::MetadataNotObject => write!(f, "元数据必须是 JSON 对象"),
            Self::MetadataValueOutOfDomain { detail } => {
                write!(f, "元数据数值不在协议支持域内：{detail}")
            }
            Self::MetadataEncodeFailed { detail } => write!(f, "元数据编码失败：{detail}"),
        }
    }
}

impl std::error::Error for ProtocolError {}
