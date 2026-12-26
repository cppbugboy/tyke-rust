//! 逻辑消息：`[28B 协议头][元数据 JSON][内容二进制]` 的编解码。
//!
//! 这是协议层对外的"最大单位"：一帧（或分片重组 / 批量拆分之后）得到的就是它。
//! 与 C++ `DataProc::Encode/DecodeRequest`、Go `core` 里的 encode/decode 同语义，
//! 但这里**不知道** `module`/`route`/`status` 这些业务字段——那是 `tyke-core` 的事。

use tyke_common::{MAX_MESSAGE_LEN, MessageType, PROTOCOL_HEADER_SIZE};

use crate::error::ProtocolError;
use crate::header::{HeaderOutcome, ProtocolHeader};
use crate::metadata::Metadata;

/// 一条逻辑消息。
#[derive(Clone, Debug, PartialEq)]
pub struct Message {
    pub msg_type: MessageType,
    pub metadata: Metadata,
    pub content: Vec<u8>,
}

impl Message {
    /// 新建一条只有类型的消息（元数据为空、内容为空）。
    pub fn new(msg_type: MessageType) -> Self {
        Self {
            msg_type,
            metadata: Metadata::new(),
            content: Vec::new(),
        }
    }

    /// 编码成字节流。
    ///
    /// 校验顺序与 C++/Go 一致：元数据 ≤ 256 KiB、内容 ≤ 1 MiB、
    /// 整条 ≤ 1 MiB（含 28B 头，所以内容实际可用上限略小于 1 MiB）。
    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        let meta_bytes = self.metadata.encode()?; // 内含 256 KiB 校验
        if self.content.len() > tyke_common::MAX_CONTENT_LEN {
            return Err(ProtocolError::ContentTooLarge {
                len: self.content.len(),
                max: tyke_common::MAX_CONTENT_LEN,
            });
        }
        let total = PROTOCOL_HEADER_SIZE + meta_bytes.len() + self.content.len();
        if total > MAX_MESSAGE_LEN {
            return Err(ProtocolError::MessageTooLarge {
                len: total,
                max: MAX_MESSAGE_LEN,
            });
        }

        let header = ProtocolHeader::new(
            self.msg_type,
            meta_bytes.len() as u32,
            self.content.len() as u32,
        );
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(&meta_bytes);
        out.extend_from_slice(&self.content);
        Ok(out)
    }

    /// 从字节流解码（三态）。
    ///
    /// `Invalid.discard` 的取值规则与 `ProtocolHeader::decode` 一致，
    /// 额外一条：元数据不是合法 JSON 对象时**整条消息作废**。
    pub fn decode(buf: &[u8]) -> MessageOutcome {
        let (header, consumed) = match ProtocolHeader::decode(buf) {
            HeaderOutcome::Ok { header, consumed } => (header, consumed),
            HeaderOutcome::Incomplete => return MessageOutcome::Incomplete,
            HeaderOutcome::Invalid { discard, error } => {
                return MessageOutcome::Invalid { discard, error };
            }
        };

        let meta_start = PROTOCOL_HEADER_SIZE;
        let meta_end = meta_start + header.metadata_len as usize;
        let content_end = meta_end + header.content_len as usize;

        let metadata = match Metadata::decode(&buf[meta_start..meta_end]) {
            Ok(m) => m,
            Err(error) => {
                return MessageOutcome::Invalid {
                    discard: consumed,
                    error,
                };
            }
        };
        // 已知业务字段的类型/范围按消息方向校验（PROTOCOL.md §6.1）：
        // 请求方向（1–4）校验 7 个字符串字段 + timeout；响应方向
        // （5–8）另加 reason 与 status 0..2^32-1。未定义 msg_type 保留原始类型给上层，
        // 不做已知字段校验，由业务层按“消费整条、不回包”处理。
        let known_check = match header.msg_type as u32 {
            1..=4 => metadata.validate_request_fields(),
            5..=8 => metadata.validate_response_fields(),
            _ => Ok(()),
        };
        if let Err(error) = known_check {
            return MessageOutcome::Invalid {
                discard: consumed,
                error,
            };
        }

        MessageOutcome::Ok {
            message: Self {
                msg_type: header.msg_type,
                metadata,
                content: buf[meta_end..content_end].to_vec(),
            },
            consumed,
        }
    }
}

/// `Message::decode` 的三态结果。
#[derive(Clone, Debug, PartialEq)]
pub enum MessageOutcome {
    /// 解码成功；`consumed` 为整条消息字节数。
    Ok { message: Message, consumed: u32 },
    /// 数据不足，等待更多字节（不丢弃任何字节）。
    Incomplete,
    /// 已确认非法：丢弃 `discard` 字节后可继续尝试。
    Invalid { discard: u32, error: ProtocolError },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Message {
        let mut m = Message::new(MessageType::SyncRequest);
        m.metadata
            .insert_str("module", "demo")
            .insert_str("route", "/echo")
            .insert_u64("timeout", 5000)
            .insert_str("content_type", "text");
        m.content = b"hello tyke".to_vec();
        m
    }

    #[test]
    fn roundtrip() {
        let msg = sample();
        let bytes = msg.encode().unwrap();
        // 元数据按字典序，总长 = 28 + meta + content
        let meta_len = msg.metadata.encode().unwrap().len();
        assert_eq!(bytes.len(), 28 + meta_len + msg.content.len());
        match Message::decode(&bytes) {
            MessageOutcome::Ok { message, consumed } => {
                assert_eq!(message, msg);
                assert_eq!(consumed as usize, bytes.len());
            }
            other => panic!("期望 Ok，实际 {other:?}"),
        }
    }

    #[test]
    fn header_layout_of_full_message_is_exact() {
        let msg = sample();
        let bytes = msg.encode().unwrap();
        assert_eq!(&bytes[0..4], b"TYKE");
        assert_eq!(
            u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
            1
        ); // SyncRequest
        assert_eq!(
            u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            1
        ); // version
        let meta_len = u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]) as usize;
        let content_len = u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]) as usize;
        assert_eq!(content_len, msg.content.len());
        assert_eq!(meta_len, msg.metadata.encode().unwrap().len());
        // 元数据段确实是 JSON
        let meta = std::str::from_utf8(&bytes[28..28 + meta_len]).unwrap();
        assert!(meta.starts_with('{') && meta.ends_with('}'), "实际：{meta}");
    }

    #[test]
    fn truncated_body_is_incomplete_not_invalid() {
        let bytes = sample().encode().unwrap();
        assert_eq!(
            Message::decode(&bytes[..bytes.len() - 1]),
            MessageOutcome::Incomplete
        );
        assert_eq!(Message::decode(&bytes[..10]), MessageOutcome::Incomplete);
    }

    #[test]
    fn bad_metadata_json_invalidates_whole_message() {
        let mut bytes = sample().encode().unwrap();
        let meta_len = u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]) as usize;
        // 把元数据首字节改成 '[' → 合法 JSON 但不是对象
        bytes[28] = b'[';
        assert!(matches!(
            Message::decode(&bytes),
            MessageOutcome::Invalid { .. }
        ));
        // 彻底破坏 JSON
        for b in &mut bytes[28..28 + meta_len] {
            *b = b'#';
        }
        match Message::decode(&bytes) {
            MessageOutcome::Invalid { discard, error } => {
                assert_eq!(discard as usize, bytes.len(), "整条消息作废");
                assert!(matches!(error, ProtocolError::MetadataInvalidJson { .. }));
            }
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
    }

    #[test]
    fn empty_metadata_and_content_roundtrip() {
        let msg = Message::new(MessageType::AsyncRequest);
        let bytes = msg.encode().unwrap();
        // 空元数据序列化为 `{}`（2 字节）而不是 0 字节：C++/Go 的元数据也总是
        // 一个 JSON 对象。0 字节的元数据段在解码侧同样被接受（见 Metadata::decode）。
        assert_eq!(bytes.len(), 28 + 2);
        assert_eq!(&bytes[28..], b"{}");
        match Message::decode(&bytes) {
            MessageOutcome::Ok { message, .. } => {
                assert_eq!(message.msg_type, MessageType::AsyncRequest);
                assert!(message.metadata.is_empty());
                assert!(message.content.is_empty());
            }
            other => panic!("期望 Ok，实际 {other:?}"),
        }
    }

    #[test]
    fn known_field_validation_on_decode_uses_message_direction() {
        fn raw_with(msg_type: u32, meta: &str) -> Vec<u8> {
            let mut bytes = vec![0u8; 28];
            bytes[0..4].copy_from_slice(b"TYKE");
            bytes[4..8].copy_from_slice(&msg_type.to_le_bytes());
            bytes[8] = 1;
            bytes[20..24].copy_from_slice(&(meta.len() as u32).to_le_bytes());
            bytes.extend_from_slice(meta.as_bytes());
            bytes
        }
        // 请求方向：module 类型不符 → invalid，整条丢弃
        match Message::decode(&raw_with(1, r#"{"module":123}"#)) {
            MessageOutcome::Invalid { discard, error } => {
                assert_eq!(discard as usize, 28 + 14);
                assert!(matches!(
                    error,
                    ProtocolError::MetadataValueOutOfDomain { .. }
                ));
            }
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
        // 请求方向：status 不是已知字段，不校验
        assert!(matches!(
            Message::decode(&raw_with(1, r#"{"status":"x"}"#)),
            MessageOutcome::Ok { .. }
        ));
        // 响应方向：status 越界 / null → invalid
        assert!(matches!(
            Message::decode(&raw_with(5, r#"{"status":4294967296}"#)),
            MessageOutcome::Invalid { .. }
        ));
        // 未知 msg_type 容忍且不校验已知字段
        assert!(matches!(
            Message::decode(&raw_with(99, r#"{"module":123}"#)),
            MessageOutcome::Ok { .. }
        ));
    }

    #[test]
    fn unknown_type_decodes_as_none_and_keeps_custom_metadata() {
        for msg_type in [13u32, 99u32] {
            let mut bytes = vec![0u8; 28];
            bytes[0..4].copy_from_slice(b"TYKE");
            bytes[4..8].copy_from_slice(&msg_type.to_le_bytes());
            bytes[8] = 1;
            let meta = br#"{"x-id":"r9","x":1}"#;
            bytes[20..24].copy_from_slice(&(meta.len() as u32).to_le_bytes());
            bytes.extend_from_slice(meta);
            match Message::decode(&bytes) {
                MessageOutcome::Ok { message, consumed } => {
                    assert_eq!(message.msg_type, MessageType::None);
                    assert_eq!(message.metadata.get_str("x-id"), Some("r9"));
                    assert_eq!(message.metadata.get_u64("x"), Some(1));
                    assert_eq!(consumed as usize, bytes.len());
                }
                other => panic!("未知类型 {msg_type} 应解码为 Ok/None，实际 {other:?}"),
            }
        }
    }

    #[test]
    fn out_of_domain_message_encode_maps_to_encode_failed() {
        let mut msg = Message::new(MessageType::SyncRequest);
        msg.metadata
            .insert_value("n", serde_json::from_str("1e400").unwrap());
        assert!(matches!(
            msg.encode().unwrap_err(),
            ProtocolError::MetadataEncodeFailed { .. }
        ));
    }

    #[test]
    fn oversize_content_is_rejected_on_encode() {
        let mut msg = Message::new(MessageType::SyncRequest);
        msg.content = vec![0u8; tyke_common::MAX_CONTENT_LEN + 1];
        assert!(matches!(
            msg.encode().unwrap_err(),
            ProtocolError::ContentTooLarge { .. }
        ));
    }

    #[test]
    fn message_total_limit_is_enforced() {
        // 元数据与内容各自都在自己的上限内（256 KiB / 1 MiB），
        // 但"头 + 元数据 + 内容"超过 1 MiB 整条上限。
        let mut msg = Message::new(MessageType::SyncRequest);
        msg.metadata.insert_str("k", "x".repeat(256 * 1024 - 64)); // 编码后仍 ≤ 256 KiB
        msg.content = vec![0u8; 800 * 1024];
        assert!(matches!(
            msg.encode().unwrap_err(),
            ProtocolError::MessageTooLarge { .. }
        ));
    }
}
