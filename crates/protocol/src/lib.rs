//! tyke 的**协议层** crate：字节 ↔ 逻辑消息。
//!
//! 与 C++ `tyke/protocol/`、Go `protocol/` 一一对应。这一层：
//!
//! - **只管字节**：不持有 socket、不建线程、不做路由；
//! - **单向依赖**：只依赖 `tyke-common`，不认识传输层与业务层，因此可被离线工具
//!   （日志重放、跨语言对拍）单独使用；
//! - **语义与 PROTOCOL.md 逐字对齐**：所有"半帧 / 坏帧 / 超限"的判定都必须与
//!   另两套实现给出相同的结论，否则跨语言就会出现"一边丢弃一边死等"。
//!
//! 三层结构（自内向外）：
//!
//! ```text
//! header   —— 28B 协议头：[magic 4][msg_type 4][reserved 12][meta_len 4][content_len 4]
//! frame    —— 传输帧：[4B total_len LE][1B frame_type][payload]
//! message  —— 逻辑消息：28B 头 + 元数据 JSON + 内容二进制
//! ```
//!
//! `fragment` / `batch` 是帧载荷的两种特殊组织方式（大消息分片、多条合并）。

#![forbid(unsafe_code)]

pub mod batch;
pub mod error;
pub mod fragment;
pub mod frame;
pub mod frame_consumer;
pub mod header;
pub mod message;
pub mod metadata;

pub use batch::{build_batch_payload, parse_batch_payload};
pub use error::ProtocolError;
pub use fragment::{
    FRAGMENT_HEADER_SIZE, FragmentReassembler, build_fragment_payload, parse_fragment_header,
};
pub use frame::{
    FRAME_HEADER_SIZE, FRAME_TYPE_BATCH, FRAME_TYPE_DATA, FRAME_TYPE_FRAGMENT, FrameOutcome,
    build_frame, extract_frame_at, extract_frame_drain,
};
pub use frame_consumer::{ClientFrameConsumer, ServerFrameConsumer, TykeFrameCodec, encode_frames};
pub use header::{HeaderOutcome, ProtocolHeader};
pub use message::{Message, MessageOutcome};
pub use metadata::Metadata;
