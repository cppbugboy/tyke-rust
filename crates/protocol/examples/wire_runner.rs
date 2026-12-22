//! 三方对拍用的 Rust runner（协议层，零 I/O）。
//!
//! ## 为什么要有这个程序
//!
//! 协议契约是三套实现共同遵守的，但"同一段字节三方是否给出相同结论"这件事
//! 没有任何单一语言的测试能证明。本程序提供与 C++/Go runner **完全相同的 CLI**，
//! 由 `tyke-cpp/tests/wire_driver.py` 驱动做差分比对。
//!
//! ## CLI 契约（三方必须逐字一致）
//!
//! ```text
//! wire_runner decode --hex <HEX>
//! ```
//!
//! 输出单行 JSON：
//!
//! ```text
//! {"outcome":"ok","consumed":47,"discard":0,"msg_type":1,
//!  "metadata_len":17,"metadata_fnv":"0x…","content_len":10,"content_fnv":"0x…"}
//! {"outcome":"incomplete","consumed":0,"discard":0}
//! {"outcome":"invalid","consumed":0,"discard":28,"reason":"…"}
//! ```
//!
//! - `consumed`：`ok` 时表示应消费的字节数（其余情况为 0）；
//! - `discard`：`invalid` 时表示应丢弃的字节数（其余情况为 0）；
//! - `metadata_fnv` / `content_fnv`：对**输入缓冲里的原始字节切片**算的
//!   FNV-1a 64。刻意不对"重新序列化后的 JSON"取指纹——那样会把 Go 的
//!   HTML 转义、浮点格式化差异混进来，掩盖真正的行为差异。
//!
//! ## 退出码
//!
//! 0 = 正常输出；2 = 用法错误；3 = hex 非法。

use std::process::ExitCode;

use tyke_common::PROTOCOL_HEADER_SIZE;
use tyke_protocol::{Message, MessageOutcome};

/// FNV-1a 64：三套实现各自 10 行就能算，跨语言一致。
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn hex_to_bytes(hex: &str) -> Option<Vec<u8>> {
    let cleaned: Vec<u8> = hex.bytes().filter(|c| !c.is_ascii_whitespace()).collect();
    if cleaned.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(cleaned.len() / 2);
    let mut i = 0;
    while i < cleaned.len() {
        let hi = (cleaned[i] as char).to_digit(16)?;
        let lo = (cleaned[i + 1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
        i += 2;
    }
    Some(out)
}

fn le_u32(buf: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        buf[offset],
        buf[offset + 1],
        buf[offset + 2],
        buf[offset + 3],
    ])
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 || args[1] != "decode" || args[2] != "--hex" {
        eprintln!("usage: wire_runner decode --hex <HEX>");
        return ExitCode::from(2);
    }
    let Some(bytes) = hex_to_bytes(&args[3]) else {
        eprintln!("invalid hex");
        return ExitCode::from(3);
    };

    match Message::decode(&bytes) {
        MessageOutcome::Ok { consumed, .. } => {
            // 指纹取输入缓冲的原始切片（按 PROTOCOL.md 的布局），不做重新序列化。
            let metadata_len = le_u32(&bytes, 20) as usize;
            let content_len = le_u32(&bytes, 24) as usize;
            let meta_start = PROTOCOL_HEADER_SIZE;
            let meta_end = meta_start + metadata_len;
            let content_end = meta_end + content_len;
            println!(
                concat!(
                    "{{\"outcome\":\"ok\",\"consumed\":{},\"discard\":0,\"msg_type\":{},",
                    "\"metadata_len\":{},\"metadata_fnv\":\"0x{:016x}\",",
                    "\"content_len\":{},\"content_fnv\":\"0x{:016x}\"}}"
                ),
                consumed,
                le_u32(&bytes, 4),
                metadata_len,
                fnv1a64(&bytes[meta_start..meta_end]),
                content_len,
                fnv1a64(&bytes[meta_end..content_end]),
            );
            ExitCode::SUCCESS
        }
        MessageOutcome::Incomplete => {
            println!("{{\"outcome\":\"incomplete\",\"consumed\":0,\"discard\":0}}");
            ExitCode::SUCCESS
        }
        MessageOutcome::Invalid { discard, error } => {
            println!(
                "{{\"outcome\":\"invalid\",\"consumed\":0,\"discard\":{},\"reason\":{}}}",
                discard,
                json_escape(&error.to_string())
            );
            ExitCode::SUCCESS
        }
    }
}

/// 最小 JSON 字符串转义（reason 只用于人读，不参与比对）。
fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
