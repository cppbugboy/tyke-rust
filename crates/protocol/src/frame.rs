//! 传输帧的构建与提取。
//!
//! 帧格式（PROTOCOL.md §5）：
//!
//! ```text
//! 0x00  4  total_len   小端；等于 1 + 载荷长度（**不含**这 4 字节自身）
//! 0x04  1  frame_type  数据帧 0x03 / 分片帧 0x04 / 批量帧 0x05
//! 0x05  n  payload     载荷（明文）
//! ```
//!
//! ## 坏数据的自愈策略（与 C++/Go 逐条一致）
//!
//! 读循环必须能区分"再来点数据"与"这段是垃圾"：
//!
//! - 可用字节 < 5 → `Incomplete`（**一个字节都不消费**）；
//! - 长度字段非法（0 或超上限）→ `Invalid`，**只丢弃 4 字节**长度字段，
//!   让紧跟其后的字节重新当作帧头尝试，而不是把整段丢光；
//! - 帧体未收齐 → `Incomplete`；
//! - 正常 → `Ok`，`consumed = 4 + total_len`。

use tyke_common::MAX_FRAME_PAYLOAD_LEN;

use crate::error::ProtocolError;

/// 数据帧：载荷就是一条完整逻辑消息。
pub const FRAME_TYPE_DATA: u8 = 0x03;
/// 分片帧：载荷是 `[total_size][offset][chunk]`。
pub const FRAME_TYPE_FRAGMENT: u8 = 0x04;
/// 批量帧：载荷是多个 `[4B len][msg]`。
pub const FRAME_TYPE_BATCH: u8 = 0x05;

/// 帧头长度：4B 长度 + 1B 类型。
///
/// 注意与分片头（8B）区分：后者在**载荷内部**，已经算在 `total_len` 里。
pub const FRAME_HEADER_SIZE: usize = 5;

/// `total_len` 字段允许的最大值（1B 类型 + 1 MiB 载荷）。
const MAX_TOTAL_LEN: u32 = (MAX_FRAME_PAYLOAD_LEN + 1) as u32;

/// 构建一帧。
///
/// 载荷超过 1 MiB 直接拒绝：分片是调用方（协议层分片器）的职责，
/// 本函数不做隐式分片——否则"一帧 = 一条载荷"的语义就失效了。
pub fn build_frame(frame_type: u8, payload: &[u8]) -> Result<Vec<u8>, ProtocolError> {
    if payload.len() > MAX_FRAME_PAYLOAD_LEN {
        return Err(ProtocolError::FrameTooLarge {
            len: payload.len(),
            max: MAX_FRAME_PAYLOAD_LEN,
        });
    }
    let total_len = (payload.len() + 1) as u32; // +1 是 frame_type
    let mut out = Vec::with_capacity(FRAME_HEADER_SIZE + payload.len());
    out.extend_from_slice(&total_len.to_le_bytes());
    out.push(frame_type);
    out.extend_from_slice(payload);
    Ok(out)
}

/// `extract_frame_at` 的三态结果。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameOutcome {
    /// 提取成功；`consumed` 为整帧字节数（调用方推进游标）。
    Ok {
        frame_type: u8,
        payload: Vec<u8>,
        consumed: usize,
    },
    /// 数据不足，等待更多（游标不动）。
    Incomplete,
    /// 坏帧头：游标前进 `consumed`（恒为 4）后可重试。
    Invalid {
        consumed: usize,
        error: ProtocolError,
    },
}

/// 从缓冲区按游标提取一帧（不搬移未消费数据）。
///
/// 与 C++ `FrameParser::ExtractFrameAt` 同语义：调用方持有 `cursor`，
/// 反复调用直到 `Incomplete`，最后统一摘除已消费前缀（`drain`）。
pub fn extract_frame_at(buf: &[u8], cursor: &mut usize) -> FrameOutcome {
    if buf.len() - *cursor < FRAME_HEADER_SIZE {
        return FrameOutcome::Incomplete;
    }

    let head = *cursor;
    let total_len = u32::from_le_bytes([buf[head], buf[head + 1], buf[head + 2], buf[head + 3]]);
    if total_len == 0 || total_len > MAX_TOTAL_LEN {
        *cursor += 4; // 只丢长度字段
        return FrameOutcome::Invalid {
            consumed: 4,
            error: ProtocolError::BadFrameLength { total_len },
        };
    }

    let frame_len = 4 + total_len as usize;
    if buf.len() - head < frame_len {
        return FrameOutcome::Incomplete; // 半帧：游标不动
    }

    let frame_type = buf[head + 4];
    let payload = buf[head + FRAME_HEADER_SIZE..head + frame_len].to_vec();
    *cursor += frame_len;
    FrameOutcome::Ok {
        frame_type,
        payload,
        consumed: frame_len,
    }
}

/// 便捷版：直接从 `Vec` 头部取出完整帧并摘除。
///
/// 语义同 Go 的 `ExtractFrame`：成功时把已消费字节从 `buf` 头部移除。
/// 坏帧头同样只移除 4 字节后返回 `Invalid`。
pub fn extract_frame_drain(buf: &mut Vec<u8>) -> FrameOutcome {
    let mut cursor = 0usize;
    let outcome = extract_frame_at(buf, &mut cursor);
    match &outcome {
        FrameOutcome::Ok { .. } | FrameOutcome::Invalid { .. } if cursor > 0 => {
            buf.drain(..cursor);
        }
        _ => {}
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_layout_is_exact() {
        let frame = build_frame(FRAME_TYPE_DATA, b"hi").unwrap();
        assert_eq!(frame.len(), 7);
        assert_eq!(
            u32::from_le_bytes([frame[0], frame[1], frame[2], frame[3]]),
            3
        ); // 1 + 2
        assert_eq!(frame[4], FRAME_TYPE_DATA);
        assert_eq!(&frame[5..], b"hi");
    }

    #[test]
    fn roundtrip_extract() {
        let frame = build_frame(FRAME_TYPE_BATCH, b"xyz").unwrap();
        let mut buf = frame.clone();
        match extract_frame_drain(&mut buf) {
            FrameOutcome::Ok {
                frame_type,
                payload,
                consumed,
            } => {
                assert_eq!(frame_type, FRAME_TYPE_BATCH);
                assert_eq!(payload, b"xyz");
                assert_eq!(consumed, 8);
            }
            other => panic!("期望 Ok，实际 {other:?}"),
        }
        assert!(buf.is_empty(), "已消费字节必须被摘除");
    }

    #[test]
    fn half_frame_is_incomplete_and_keeps_bytes() {
        let frame = build_frame(FRAME_TYPE_DATA, b"hello").unwrap();
        let mut buf = frame[..frame.len() - 1].to_vec();
        let before = buf.clone();
        assert_eq!(extract_frame_drain(&mut buf), FrameOutcome::Incomplete);
        assert_eq!(buf, before, "半帧不得丢弃任何字节");
    }

    #[test]
    fn bad_length_field_discards_only_four_bytes() {
        let mut buf = u32::MAX.to_le_bytes().to_vec(); // 非法长度
        buf.push(FRAME_TYPE_DATA);
        buf.extend_from_slice(b"tail");
        match extract_frame_drain(&mut buf) {
            FrameOutcome::Invalid { consumed, error } => {
                assert_eq!(consumed, 4);
                assert!(matches!(error, ProtocolError::BadFrameLength { .. }));
            }
            other => panic!("期望 Invalid，实际 {other:?}"),
        }
        assert_eq!(
            buf, b"\x03tail",
            "只丢 4 字节长度字段，类型+后续字节保留以重新同步"
        );
    }

    #[test]
    fn zero_length_field_is_invalid() {
        let mut buf = vec![0u8, 0, 0, 0, FRAME_TYPE_DATA];
        assert!(matches!(
            extract_frame_drain(&mut buf),
            FrameOutcome::Invalid { consumed: 4, .. }
        ));
    }

    #[test]
    fn oversize_payload_is_rejected_on_build() {
        let big = vec![0u8; MAX_FRAME_PAYLOAD_LEN + 1];
        assert!(matches!(
            build_frame(FRAME_TYPE_DATA, &big).unwrap_err(),
            ProtocolError::FrameTooLarge { .. }
        ));
        // 恰好 1 MiB 允许
        let exact = vec![0u8; MAX_FRAME_PAYLOAD_LEN];
        assert!(build_frame(FRAME_TYPE_DATA, &exact).is_ok());
    }

    #[test]
    fn multiple_frames_extract_in_order() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&build_frame(FRAME_TYPE_DATA, b"a").unwrap());
        buf.extend_from_slice(&build_frame(FRAME_TYPE_DATA, b"bb").unwrap());
        let mut got = Vec::new();
        while let FrameOutcome::Ok { payload, .. } = extract_frame_drain(&mut buf) {
            got.push(payload);
        }
        assert_eq!(got, vec![b"a".to_vec(), b"bb".to_vec()]);
        assert!(buf.is_empty());
    }
}
