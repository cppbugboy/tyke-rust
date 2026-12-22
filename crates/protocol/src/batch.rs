//! 批量帧载荷：把多条**完整逻辑消息**合并成一帧，减少系统调用。
//!
//! 载荷格式（PROTOCOL.md §5）：
//!
//! ```text
//! [4B 子消息长度 LE][子消息 1][4B 长度][子消息 2]...
//! ```
//!
//! 每个子消息是一条完整逻辑消息（28B 头 + 元数据 + 内容），**不是**传输帧。
//!
//! ## 两个容易写漏的上限（与 Go 侧同款注释）
//!
//! 只校验"每条 ≤ 1 MiB"与"条数 ≤ 1024"是不够的：`1024 × 1 MiB = 1 GiB` 的批量帧
//! 会让帧头 `total_len` 远超单帧载荷上限，接收端判为坏帧后**只丢 4 字节**，
//! 剩下的帧体被当成新帧解析 —— 流永久失步。因此本模块额外要求
//! **整条载荷 ≤ 1 MiB**（它最终要放进一帧）。

use tyke_common::{MAX_BATCH_COUNT, MAX_FRAME_PAYLOAD_LEN, MAX_MESSAGE_LEN};

use crate::error::ProtocolError;

/// 拼接批量帧载荷。
pub fn build_batch_payload(msgs: &[&[u8]]) -> Result<Vec<u8>, ProtocolError> {
    if msgs.is_empty() || msgs.len() > MAX_BATCH_COUNT {
        return Err(ProtocolError::BatchCountOutOfRange {
            count: msgs.len(),
            max: MAX_BATCH_COUNT,
        });
    }

    let mut total = 0usize;
    for (i, m) in msgs.iter().enumerate() {
        if m.is_empty() || m.len() > MAX_MESSAGE_LEN {
            return Err(ProtocolError::BatchMalformed { offset: i });
        }
        total += 4 + m.len();
    }
    if total > MAX_FRAME_PAYLOAD_LEN {
        return Err(ProtocolError::FrameTooLarge {
            len: total,
            max: MAX_FRAME_PAYLOAD_LEN,
        });
    }

    let mut out = Vec::with_capacity(total);
    for m in msgs {
        out.extend_from_slice(&(m.len() as u32).to_le_bytes());
        out.extend_from_slice(m);
    }
    Ok(out)
}

/// 解析批量帧载荷，按顺序拆出各子消息（返回切片，不复制）。
pub fn parse_batch_payload(payload: &[u8]) -> Result<Vec<&[u8]>, ProtocolError> {
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset < payload.len() {
        if out.len() >= MAX_BATCH_COUNT {
            return Err(ProtocolError::BatchCountOutOfRange {
                count: out.len() + 1,
                max: MAX_BATCH_COUNT,
            });
        }
        if payload.len() - offset < 4 {
            return Err(ProtocolError::BatchMalformed { offset });
        }
        let sub_len = u32::from_le_bytes([
            payload[offset],
            payload[offset + 1],
            payload[offset + 2],
            payload[offset + 3],
        ]) as usize;
        offset += 4;
        if sub_len == 0 || sub_len > MAX_MESSAGE_LEN {
            return Err(ProtocolError::BatchMalformed { offset: offset - 4 });
        }
        if payload.len() - offset < sub_len {
            return Err(ProtocolError::BatchMalformed { offset: offset - 4 });
        }
        out.push(&payload[offset..offset + sub_len]);
        offset += sub_len;
    }
    if out.is_empty() {
        return Err(ProtocolError::BatchCountOutOfRange {
            count: 0,
            max: MAX_BATCH_COUNT,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_three_messages() {
        let a = b"alpha".to_vec();
        let b = b"bb".to_vec();
        let c = b"gamma".to_vec();
        let payload = build_batch_payload(&[&a, &b, &c]).unwrap();
        assert_eq!(
            payload.len(),
            (4 + 5) + (4 + 2) + (4 + 5),
            "载荷 = 每个子消息的长度前缀 + 内容"
        );
        let parsed = parse_batch_payload(&payload).unwrap();
        assert_eq!(parsed, vec![&a[..], &b[..], &c[..]]);
    }

    #[test]
    fn empty_batch_is_rejected() {
        assert!(matches!(
            build_batch_payload(&[]).unwrap_err(),
            ProtocolError::BatchCountOutOfRange { count: 0, .. }
        ));
        assert!(matches!(
            parse_batch_payload(&[]).unwrap_err(),
            ProtocolError::BatchCountOutOfRange { count: 0, .. }
        ));
    }

    #[test]
    fn zero_length_submessage_is_rejected() {
        let zero = b"".to_vec();
        assert!(matches!(
            build_batch_payload(&[&zero]).unwrap_err(),
            ProtocolError::BatchMalformed { .. }
        ));
        // 解析侧同样拒绝 len=0
        let payload = [0u8, 0, 0, 0];
        assert!(matches!(
            parse_batch_payload(&payload).unwrap_err(),
            ProtocolError::BatchMalformed { .. }
        ));
    }

    #[test]
    fn truncated_payload_is_rejected() {
        let a = b"alpha".to_vec();
        let mut payload = build_batch_payload(&[&a]).unwrap();
        payload.truncate(payload.len() - 1);
        assert!(matches!(
            parse_batch_payload(&payload).unwrap_err(),
            ProtocolError::BatchMalformed { .. }
        ));
        // 长度前缀本身被截断
        assert!(matches!(
            parse_batch_payload(&[1u8, 0]).unwrap_err(),
            ProtocolError::BatchMalformed { offset: 0 }
        ));
    }

    #[test]
    fn whole_payload_must_fit_in_one_frame() {
        // 两条 600 KiB 的子消息：各自合法，但整条载荷 1.2 MiB 超过单帧上限。
        let big = vec![0u8; 600 * 1024];
        assert!(matches!(
            build_batch_payload(&[&big, &big]).unwrap_err(),
            ProtocolError::FrameTooLarge { .. }
        ));
    }

    #[test]
    fn submessage_count_limit() {
        let m = b"x".to_vec();
        let msgs: Vec<&[u8]> = std::iter::repeat_n(&m[..], MAX_BATCH_COUNT + 1).collect();
        assert!(matches!(
            build_batch_payload(&msgs).unwrap_err(),
            ProtocolError::BatchCountOutOfRange { .. }
        ));
    }
}
