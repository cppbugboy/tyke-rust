//! 大消息分片与重组。
//!
//! 分片帧的载荷格式（PROTOCOL.md §5）：
//!
//! ```text
//! 0x00  4  total_size  整条逻辑消息的字节数（小端）
//! 0x04  4  offset      本片在整条消息中的偏移（小端）
//! 0x08  n  chunk       本片数据
//! ```
//!
//! ## 四条强制校验（三套实现必须一致，否则会出现"一边收、一边断连"）
//!
//! 1. 同一条消息的所有分片 `total_size` 必须相同；
//! 2. `offset` 必须**精确等于**已接收字节数（拒绝重复、空洞、乱序）；
//! 3. `offset + chunk_len <= total_size`；
//! 4. `total_size <= 1 MiB`（防恶意声明导致 OOM）。
//!
//! `offset == 0` 视为新消息开始（丢弃之前未完成的状态）。

use tyke_common::MAX_MESSAGE_LEN;

use crate::error::ProtocolError;

/// 分片载荷内部前缀长度：`[total_size 4][offset 4]`。
pub const FRAGMENT_HEADER_SIZE: usize = 8;

/// 构建分片载荷。
pub fn build_fragment_payload(total_size: u32, offset: u32, chunk: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(FRAGMENT_HEADER_SIZE + chunk.len());
    out.extend_from_slice(&total_size.to_le_bytes());
    out.extend_from_slice(&offset.to_le_bytes());
    out.extend_from_slice(chunk);
    out
}

/// 解析分片载荷，返回 `(total_size, offset, chunk)`。
pub fn parse_fragment_header(payload: &[u8]) -> Result<(u32, u32, &[u8]), ProtocolError> {
    if payload.len() < FRAGMENT_HEADER_SIZE {
        return Err(ProtocolError::FragmentPayloadTooShort { len: payload.len() });
    }
    let total_size = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let offset = u32::from_le_bytes([payload[4], payload[5], payload[6], payload[7]]);
    Ok((total_size, offset, &payload[FRAGMENT_HEADER_SIZE..]))
}

/// 分片重组状态机。
///
/// 不是线程安全的：同一条连接的分片必须按读循环顺序串行进入（与 C++ 的
/// `FragmentReassembler`、Go 的 `FragmentReassembly` 前提一致）。
#[derive(Debug, Default)]
pub struct FragmentReassembler {
    buffer: Vec<u8>,
    total: u32,
    received: u32,
}

impl FragmentReassembler {
    pub fn new() -> Self {
        Self::default()
    }

    /// 丢弃未完成的重组状态（连接关闭时调用）。
    pub fn reset(&mut self) {
        self.buffer.clear();
        self.total = 0;
        self.received = 0;
    }

    /// 当前是否已收齐一条消息。
    pub fn is_complete(&self) -> bool {
        self.total != 0 && self.received == self.total
    }

    /// 已接收字节数（诊断用）。
    pub fn received(&self) -> u32 {
        self.received
    }

    /// 追加一个分片载荷（含 8 字节前缀）。
    ///
    /// 返回 `Ok(true)` 表示本条消息已收齐，可用 [`Self::take_message`] 取出。
    pub fn append(&mut self, payload: &[u8]) -> Result<bool, ProtocolError> {
        let (total_size, offset, chunk) = parse_fragment_header(payload)?;
        self.append_parts(total_size, offset, chunk)
    }

    /// 追加已解析好的分量（供调用方先解析再做其它判断的场景）。
    pub fn append_parts(
        &mut self,
        total_size: u32,
        offset: u32,
        chunk: &[u8],
    ) -> Result<bool, ProtocolError> {
        if total_size == 0 {
            return Err(ProtocolError::FragmentTotalZero);
        }
        if total_size as usize > MAX_MESSAGE_LEN {
            return Err(ProtocolError::FragmentTotalTooLarge {
                total: total_size,
                max: MAX_MESSAGE_LEN as u32,
            });
        }

        if offset == 0 {
            // 新消息开始：丢掉之前未完成的状态（对端已重新开始传输）。
            self.reset();
            self.total = total_size;
            self.buffer.reserve(total_size as usize);
        } else if self.total != total_size {
            return Err(ProtocolError::FragmentTotalChanged {
                prev: self.total,
                now: total_size,
            });
        }

        if offset != self.received {
            return Err(ProtocolError::FragmentOffsetOutOfOrder {
                offset,
                expected: self.received,
                chunk: chunk.len(),
            });
        }

        let end = offset as u64 + chunk.len() as u64;
        if end > total_size as u64 {
            return Err(ProtocolError::FragmentOutOfBounds {
                offset,
                chunk: chunk.len(),
                total: total_size,
            });
        }

        self.buffer.extend_from_slice(chunk);
        self.received += chunk.len() as u32;
        Ok(self.is_complete())
    }

    /// 取出完整消息并复位。
    pub fn take_message(&mut self) -> Vec<u8> {
        let out = std::mem::take(&mut self.buffer);
        self.total = 0;
        self.received = 0;
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragment_payload_layout() {
        let p = build_fragment_payload(100, 0, b"abc");
        assert_eq!(&p[0..4], &100u32.to_le_bytes());
        assert_eq!(&p[4..8], &0u32.to_le_bytes());
        assert_eq!(&p[8..], b"abc");
    }

    #[test]
    fn parse_rejects_short_payload() {
        assert_eq!(
            parse_fragment_header(&[0u8; 7]).unwrap_err(),
            ProtocolError::FragmentPayloadTooShort { len: 7 }
        );
    }

    #[test]
    fn reassembles_in_order() {
        let mut r = FragmentReassembler::new();
        // 10 字节消息，分 4+4+2
        assert!(!r.append_parts(10, 0, b"aaaa").unwrap());
        assert!(!r.append_parts(10, 4, b"bbbb").unwrap());
        assert!(r.append_parts(10, 8, b"cc").unwrap());
        assert!(r.is_complete());
        assert_eq!(r.take_message(), b"aaaabbbbcc".to_vec());
        assert!(!r.is_complete(), "取走后状态必须复位");
    }

    #[test]
    fn offset_must_be_contiguous() {
        // 空洞：跳过 4..8
        let mut r = FragmentReassembler::new();
        r.append_parts(10, 0, b"aaaa").unwrap();
        assert!(matches!(
            r.append_parts(10, 8, b"cc").unwrap_err(),
            ProtocolError::FragmentOffsetOutOfOrder {
                offset: 8,
                expected: 4,
                ..
            }
        ));

        // 重复分片：offset 必须精确等于已接收字节数
        let mut r = FragmentReassembler::new();
        r.append_parts(10, 0, b"aaaa").unwrap();
        r.append_parts(10, 4, b"bbbb").unwrap();
        assert!(matches!(
            r.append_parts(10, 4, b"bbbb").unwrap_err(),
            ProtocolError::FragmentOffsetOutOfOrder {
                offset: 4,
                expected: 8,
                ..
            }
        ));
    }

    #[test]
    fn total_size_must_not_change_midstream() {
        let mut r = FragmentReassembler::new();
        r.append_parts(10, 0, b"aaaa").unwrap();
        assert_eq!(
            r.append_parts(20, 4, b"bbbb").unwrap_err(),
            ProtocolError::FragmentTotalChanged { prev: 10, now: 20 }
        );
    }

    #[test]
    fn out_of_bounds_chunk_is_rejected() {
        let mut r = FragmentReassembler::new();
        r.append_parts(5, 0, b"aa").unwrap();
        assert!(matches!(
            r.append_parts(5, 2, b"bbbb").unwrap_err(),
            ProtocolError::FragmentOutOfBounds { .. }
        ));
    }

    #[test]
    fn zero_total_is_rejected() {
        let mut r = FragmentReassembler::new();
        assert_eq!(
            r.append_parts(0, 0, b"x").unwrap_err(),
            ProtocolError::FragmentTotalZero
        );
        assert!(!r.is_complete());
    }

    #[test]
    fn oversize_total_is_rejected_before_allocating() {
        let mut r = FragmentReassembler::new();
        assert!(matches!(
            r.append_parts((MAX_MESSAGE_LEN + 1) as u32, 0, b"x")
                .unwrap_err(),
            ProtocolError::FragmentTotalTooLarge { .. }
        ));
    }

    #[test]
    fn offset_zero_starts_a_new_message() {
        let mut r = FragmentReassembler::new();
        r.append_parts(10, 0, b"aaaa").unwrap();
        // 中途重启：offset==0 丢弃旧状态
        assert!(!r.append_parts(6, 0, b"xxxx").unwrap());
        assert!(r.append_parts(6, 4, b"yy").unwrap());
        assert_eq!(r.take_message(), b"xxxxyy".to_vec());
    }

    #[test]
    fn reset_drops_partial_state() {
        let mut r = FragmentReassembler::new();
        r.append_parts(10, 0, b"aaaa").unwrap();
        r.reset();
        assert_eq!(r.received(), 0);
        assert!(!r.is_complete());
    }
}
