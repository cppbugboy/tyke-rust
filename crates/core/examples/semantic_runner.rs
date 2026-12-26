//! 三方语义/往返对拍用的 Rust runner（业务层 Request/Response，零 I/O）。
//!
//! ## CLI 契约（与 C++/Go runner 逐字一致）
//!
//! ```text
//! semantic_runner semantic --hex <HEX>
//! ```
//!
//! （C++/Go 侧是 `wire_runner semantic --hex <HEX>`；子命令名与输出结构一致。）
//!
//! 语义（PROTOCOL.md §6）：按线协议头 `msg_type` 选择方向（5–8 为
//! Response，其余为 Request），用真实协议解码器 `Message::decode` 解码，
//! 再经 `Request::try_from_message` / `Response::try_from_message` 业务对象，
//! 最后经 `to_message(...).encode()` 真实编码器再编码。输出单行 JSON：
//!
//! ```text
//! {"outcome":"ok","msg_type":1,"consumed":47,"discard":0,"reencoded_hex":"…"}
//! {"outcome":"encode_failed","msg_type":1,"consumed":47,"discard":0,
//!  "encode_error_code":18,"encode_error_reason":"…"}
//! {"outcome":"invalid","msg_type":1,"consumed":0,"discard":47,"reason":"…"}
//! {"outcome":"incomplete","msg_type":0,"consumed":0,"discard":0}
//! ```
//!
//! 退出码：0 正常；2 用法错误；3 hex 非法。

use std::process::ExitCode;

use tyke_common::{MessageType, PROTOCOL_HEADER_SIZE};
use tyke_core::{Request, Response};
use tyke_protocol::{Message, MessageOutcome, ProtocolError};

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

fn hex_encode(data: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(data.len() * 2);
    for &b in data {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 0x0f) as usize] as char);
    }
    out
}

fn le_u32(buf: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        buf[offset],
        buf[offset + 1],
        buf[offset + 2],
        buf[offset + 3],
    ])
}

/// 与 `tyke-transport` 的 `protocol_error_code` 一致（不直接依赖 transport，
/// 使示例在没有平台传输后端的目标上也能编译）。
fn protocol_error_code(err: &ProtocolError) -> u8 {
    use tyke_common::TransportError as Code;
    let code = match err {
        ProtocolError::VersionMismatch { .. } => Code::VersionMismatch,
        ProtocolError::MetadataEncodeFailed { .. } => Code::EncodeFailed,
        ProtocolError::MessageTooLarge { .. }
        | ProtocolError::FrameTooLarge { .. }
        | ProtocolError::MetadataTooLarge { .. }
        | ProtocolError::ContentTooLarge { .. }
        | ProtocolError::FragmentTotalTooLarge { .. } => Code::MessageTooLarge,
        _ => Code::ProtocolError,
    };
    code.code()
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let is_semantic = args.len() >= 4 && args[1] == "semantic";
    if !is_semantic || args[2] != "--hex" {
        eprintln!("usage: semantic_runner semantic --hex <HEX>");
        return ExitCode::from(2);
    }
    let Some(bytes) = hex_to_bytes(&args[3]) else {
        eprintln!("invalid hex");
        return ExitCode::from(3);
    };

    let wire_type = if bytes.len() >= PROTOCOL_HEADER_SIZE {
        le_u32(&bytes, 4)
    } else {
        0
    };
    let is_response = (5..=8).contains(&wire_type);

    match Message::decode(&bytes) {
        MessageOutcome::Incomplete => {
            println!(
                "{{\"outcome\":\"incomplete\",\"msg_type\":{wire_type},\"consumed\":0,\"discard\":0}}"
            );
            ExitCode::SUCCESS
        }
        MessageOutcome::Invalid { discard, error } => {
            println!(
                "{{\"outcome\":\"invalid\",\"msg_type\":{wire_type},\"consumed\":0,\"discard\":{discard},\"reason\":{}}}",
                json_escape(&error.to_string())
            );
            ExitCode::SUCCESS
        }
        MessageOutcome::Ok { message, consumed } => {
            let msg_type = MessageType::from_u32(wire_type);
            let business: Result<tyke_protocol::Message, ProtocolError> = if is_response {
                Response::try_from_message(&message).map(|r| r.to_message(msg_type))
            } else {
                Request::try_from_message(&message).map(|r| r.to_message(msg_type))
            };
            match business {
                Err(error) => {
                    println!(
                        "{{\"outcome\":\"invalid\",\"msg_type\":{wire_type},\"consumed\":0,\"discard\":{consumed},\"reason\":{}}}",
                        json_escape(&error.to_string())
                    );
                }
                Ok(business_msg) => match business_msg.encode() {
                    Ok(frame) => {
                        println!(
                            "{{\"outcome\":\"ok\",\"msg_type\":{wire_type},\"consumed\":{consumed},\"discard\":0,\"reencoded_hex\":\"{}\"}}",
                            hex_encode(&frame)
                        );
                    }
                    Err(error) => {
                        let code = protocol_error_code(&error);
                        println!(
                            "{{\"outcome\":\"encode_failed\",\"msg_type\":{wire_type},\"consumed\":{consumed},\"discard\":0,\"encode_error_code\":{code},\"encode_error_reason\":{}}}",
                            json_escape(&error.to_string())
                        );
                    }
                },
            }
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
