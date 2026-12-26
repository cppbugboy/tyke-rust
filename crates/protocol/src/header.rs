//! 28 字节协议头的编解码与校验。
//!
//! 布局（PROTOCOL.md §1，全部小端）：
//!
//! ```text
//! 0x00  4  magic          "TYKE"
//! 0x04  4  msg_type       消息类型（0–8）
//! 0x08  4  reserved[0]    协议版本（必须 == 1）
//! 0x0C  4  reserved[1]    保留（必须为 0，本层不拒收，保持与 C++/Go 一致）
//! 0x10  4  reserved[2]    保留（同上）
//! 0x14  4  metadata_len   元数据 JSON 段长度
//! 0x18  4  content_len    内容二进制段长度
//! ```
//!
//! `reserved[1..3]` 不作为拒收条件：C++ 与 Go 都只校验魔数与版本，
//! 多校验一条就会和它们分歧（客户端能用、Rust 服务端拒收）。

use tyke_common::{
    MAX_CONTENT_LEN, MAX_MESSAGE_LEN, MAX_METADATA_LEN, MessageType, PROTOCOL_HEADER_SIZE,
    PROTOCOL_MAGIC, PROTOCOL_VERSION,
};

use crate::error::ProtocolError;

/// 协议头的逻辑表示（不含魔数与保留字段——它们由 `encode` 固定写入）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtocolHeader {
    pub msg_type: MessageType,
    pub metadata_len: u32,
    pub content_len: u32,
}

impl ProtocolHeader {
    pub const fn new(msg_type: MessageType, metadata_len: u32, content_len: u32) -> Self {
        Self {
            msg_type,
            metadata_len,
            content_len,
        }
    }

    /// 整条逻辑消息的总字节数（头 + 元数据 + 内容）。
    pub fn total_len(&self) -> u64 {
        PROTOCOL_HEADER_SIZE as u64 + self.metadata_len as u64 + self.content_len as u64
    }

    /// 编码成 28 字节。编码侧一律写当前版本，并把两个保留字清零。
    pub fn encode(&self) -> [u8; PROTOCOL_HEADER_SIZE] {
        let mut out = [0u8; PROTOCOL_HEADER_SIZE];
        out[0..4].copy_from_slice(&PROTOCOL_MAGIC);
        out[4..8].copy_from_slice(&(self.msg_type as u32).to_le_bytes());
        out[8..12].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
        // 0x0C..0x14 两个保留字段保持 0（数组初始值）
        out[20..24].copy_from_slice(&self.metadata_len.to_le_bytes());
        out[24..28].copy_from_slice(&self.content_len.to_le_bytes());
        out
    }

    /// 解析 28 字节头，返回三态结论。
    ///
    /// 丢弃字节数的语义与 C++/Go **逐条对齐**（这决定了坏数据之后能否自愈）：
    ///
    /// | 情况 | 结论 | 丢弃 |
    /// |---|---|---|
    /// | 不足 28 字节 | `Incomplete` | 0 |
    /// | 魔数错 | `Invalid` | **28**（只丢头，后面的字节重新当帧头试） |
    /// | 版本不匹配 | `Invalid` | `min(声明总长, 可用字节)`（整帧作废） |
    /// | 元数据/内容超限 | `Invalid` | **28** |
    /// | 声明总长 > 可用字节 | `Incomplete` | 0 |
    pub fn decode(buf: &[u8]) -> HeaderOutcome {
        if buf.len() < PROTOCOL_HEADER_SIZE {
            return HeaderOutcome::Incomplete;
        }

        let mut magic = [0u8; 4];
        magic.copy_from_slice(&buf[0..4]);
        let msg_type = MessageType::from_u32(u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]));
        let peer_version = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
        let metadata_len = u32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);
        let content_len = u32::from_le_bytes([buf[24], buf[25], buf[26], buf[27]]);

        if magic != PROTOCOL_MAGIC {
            return HeaderOutcome::Invalid {
                discard: PROTOCOL_HEADER_SIZE as u32,
                error: ProtocolError::MagicMismatch { found: magic },
            };
        }

        if peer_version != PROTOCOL_VERSION {
            // 声明长度来自不可信输入，可能远大于实际缓冲：按可用字节截断，
            // 绝不返回一个让调用方越界的丢弃长度。
            let declared = PROTOCOL_HEADER_SIZE as u64 + metadata_len as u64 + content_len as u64;
            let discard = declared.min(buf.len() as u64) as u32;
            return HeaderOutcome::Invalid {
                discard,
                error: ProtocolError::VersionMismatch {
                    peer: peer_version,
                    local: PROTOCOL_VERSION,
                },
            };
        }

        if metadata_len as usize > MAX_METADATA_LEN {
            return HeaderOutcome::Invalid {
                discard: PROTOCOL_HEADER_SIZE as u32,
                error: ProtocolError::MetadataTooLarge {
                    len: metadata_len as usize,
                    max: MAX_METADATA_LEN,
                },
            };
        }
        if content_len as usize > MAX_CONTENT_LEN {
            return HeaderOutcome::Invalid {
                discard: PROTOCOL_HEADER_SIZE as u32,
                error: ProtocolError::ContentTooLarge {
                    len: content_len as usize,
                    max: MAX_CONTENT_LEN,
                },
            };
        }

        let header = ProtocolHeader::new(msg_type, metadata_len, content_len);
        let total = header.total_len();
        if total > MAX_MESSAGE_LEN as u64 {
            return HeaderOutcome::Invalid {
                discard: PROTOCOL_HEADER_SIZE as u32,
                error: ProtocolError::MessageTooLarge {
                    len: total as usize,
                    max: MAX_MESSAGE_LEN,
                },
            };
        }
        if (buf.len() as u64) < total {
            return HeaderOutcome::Incomplete;
        }

        HeaderOutcome::Ok {
            header,
            consumed: total as u32,
        }
    }
}

/// `ProtocolHeader::decode` 的三态结果。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeaderOutcome {
    /// 头完整且合法；`consumed` 为整条逻辑消息的字节数。
    Ok {
        header: ProtocolHeader,
        consumed: u32,
    },
    /// 数据不足，等待更多字节（不丢弃任何字节）。
    Incomplete,
    /// 已确认非法：丢弃 `discard` 字节后可以继续尝试。
    Invalid { discard: u32, error: ProtocolError },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> ProtocolHeader {
        ProtocolHeader::new(MessageType::SyncRequest, 17, 2)
    }

    #[test]
    fn encode_layout_is_exact() {
        let bytes = sample().encode();
        assert_eq!(bytes.len(), 28);
        assert_eq!(&bytes[0..4], b"TYKE");
        assert_eq!(
            u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
            1
        ); // SyncRequest
        assert_eq!(
            u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            1
        ); // version
        assert_eq!(&bytes[12..20], &[0u8; 8]); // reserved[1..3]
        assert_eq!(
            u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]),
            17
        );
        assert_eq!(
            u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]),
            2
        );
    }

    #[test]
    fn decode_roundtrip() {
        let mut buf = sample().encode().to_vec();
        buf.extend_from_slice(&[b'a'; 17 + 2]);
        match ProtocolHeader::decode(&buf) {
            HeaderOutcome::Ok { header, consumed } => {
                assert_eq!(header, sample());
                assert_eq!(consumed, 28 + 17 + 2);
            }
            other => panic!("期望 Ok，实际 {other:?}"),
        }
    }

    #[test]
    fn short_header_is_incomplete_and_consumes_nothing() {
        assert_eq!(
            ProtocolHeader::decode(&[0u8; 27]),
            HeaderOutcome::Incomplete
        );
        assert_eq!(ProtocolHeader::decode(&[]), HeaderOutcome::Incomplete);
    }

    #[test]
    fn bad_magic_discards_only_header() {
        let mut buf = sample().encode();
        buf[0] = b'X';
        match ProtocolHeader::decode(&buf) {
            HeaderOutcome::Invalid { discard, error } => {
                assert_eq!(
                    discard, 28,
                    "魔数错只丢 28 字节，好让后续字节重新当帧头解析"
                );
                assert!(matches!(error, ProtocolError::MagicMismatch { .. }));
            }
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
    }

    #[test]
    fn version_mismatch_discards_whole_declared_frame() {
        let mut buf = sample().encode().to_vec();
        buf[8..12].copy_from_slice(&7u32.to_le_bytes());
        match ProtocolHeader::decode(&buf) {
            HeaderOutcome::Invalid { discard, error } => {
                // 声明总长 47 但只有 28 字节可用 → 丢弃可用字节，不越界
                assert_eq!(discard, 28);
                assert!(matches!(
                    error,
                    ProtocolError::VersionMismatch { peer: 7, local: 1 }
                ));
            }
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
        // 数据齐备时丢整帧
        let mut full = buf.clone();
        full.resize(28 + 17 + 2, 0);
        match ProtocolHeader::decode(&full) {
            HeaderOutcome::Invalid { discard, .. } => assert_eq!(discard, 47),
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
    }

    #[test]
    fn over_limit_lengths_are_invalid() {
        let mut buf = sample().encode();
        buf[20..24].copy_from_slice(&((MAX_METADATA_LEN + 1) as u32).to_le_bytes());
        assert!(matches!(
            ProtocolHeader::decode(&buf),
            HeaderOutcome::Invalid {
                discard: 28,
                error: ProtocolError::MetadataTooLarge { .. }
            }
        ));

        let mut buf = sample().encode();
        buf[24..28].copy_from_slice(&((MAX_CONTENT_LEN + 1) as u32).to_le_bytes());
        assert!(matches!(
            ProtocolHeader::decode(&buf),
            HeaderOutcome::Invalid {
                discard: 28,
                error: ProtocolError::ContentTooLarge { .. }
            }
        ));
    }

    #[test]
    fn total_over_limit_is_invalid_before_completeness() {
        // 各段单独合法但总和超过 1 MiB：头本身即可判定非法，不得返回 Incomplete。
        let mut buf = sample().encode();
        buf[20..24].copy_from_slice(&(MAX_METADATA_LEN as u32).to_le_bytes());
        buf[24..28].copy_from_slice(
            &((MAX_MESSAGE_LEN - PROTOCOL_HEADER_SIZE - MAX_METADATA_LEN + 1) as u32).to_le_bytes(),
        );
        assert!(matches!(
            ProtocolHeader::decode(&buf),
            HeaderOutcome::Invalid {
                discard: 28,
                error: ProtocolError::MessageTooLarge { .. }
            }
        ));
        // 精确上限（只有头 + 元数据 + 内容恰好 1 MiB）且缓冲足够时 Ok。
        let mut exact = sample().encode().to_vec();
        let content = MAX_MESSAGE_LEN - PROTOCOL_HEADER_SIZE - MAX_METADATA_LEN;
        exact[20..24].copy_from_slice(&(MAX_METADATA_LEN as u32).to_le_bytes());
        exact[24..28].copy_from_slice(&(content as u32).to_le_bytes());
        exact.resize(MAX_MESSAGE_LEN, 0);
        assert!(matches!(
            ProtocolHeader::decode(&exact),
            HeaderOutcome::Ok { consumed, .. } if consumed as usize == MAX_MESSAGE_LEN
        ));
    }

    #[test]
    fn declared_longer_than_available_is_incomplete() {
        let buf = sample().encode(); // 声明 47，实际只有 28
        assert_eq!(ProtocolHeader::decode(&buf), HeaderOutcome::Incomplete);
    }

    #[test]
    fn reserved_words_are_not_a_rejection_criterion() {
        // 与 C++/Go 保持一致：只校验魔数与版本，保留字不拒收。
        let mut buf = sample().encode().to_vec();
        buf[12..16].copy_from_slice(&0xDEADBEEFu32.to_le_bytes());
        buf.extend_from_slice(&[0u8; 17 + 2]);
        assert!(matches!(
            ProtocolHeader::decode(&buf),
            HeaderOutcome::Ok { .. }
        ));
    }
}
