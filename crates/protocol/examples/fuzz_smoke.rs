//! 定长 fuzz 冒烟（Rust 协议层，纯确定性伪随机输入）。
//!
//! 与 C++ 的 `TYKE_BUILD_FUZZERS_SMOKE`、Go 的 `Fuzz*` 种子语料对应：在
//! 没有 libFuzzer/cargo-fuzz 注入的离线环境里，用固定种子生成固定长度的
//! 随机/变异字节，确认所有公开解码入口面对任意输入都**不会 panic**。
//!
//! ```text
//! fuzz_smoke [--iterations N]
//! ```
//!
//! 默认迭代 2048 次；每次输入长度在 0..=4096 之间并覆盖协议边界值。
//! 不是替代真正的覆盖引导 fuzz，只作为验收门禁的可重复冒烟。

use std::process::ExitCode;

use tyke_protocol::{
    FragmentReassembler, Message, MessageOutcome, ProtocolHeader, build_batch_payload,
    extract_frame_at, extract_frame_drain, parse_batch_payload,
};

/// xorshift64*：三行、无外部依赖，保证门禁结果可复现。
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn byte(&mut self) -> u8 {
        (self.next() >> 32) as u8
    }

    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }
}

/// 一个合法消息样本，作为变异起点（覆盖 Ok 路径附近的分支）。
fn seed_message() -> Vec<u8> {
    let mut msg = Message::new(tyke_common::MessageType::SyncRequest);
    msg.metadata
        .insert_str("module", "demo")
        .insert_str("route", "/echo")
        .insert_u64("timeout", 5000);
    msg.content = b"fuzz seed payload".to_vec();
    msg.encode().unwrap_or_default()
}

/// 一个合法分片批量帧样本（覆盖帧/分片/批量入口的正常路径）。
fn seed_frame() -> Vec<u8> {
    let msg = seed_message();
    let batch = build_batch_payload(&[msg.as_slice()]).unwrap_or_default();
    let mut frame = Vec::new();
    frame.extend_from_slice(&((batch.len() + 1) as u32).to_le_bytes());
    frame.push(tyke_protocol::FRAME_TYPE_BATCH);
    frame.extend_from_slice(&batch);
    frame
}

const BOUNDARY_LENS: [usize; 9] = [0, 1, 4, 5, 27, 28, 29, 64, 65];

/// 把任意字节喂给协议层全部公开解码入口。
///
/// 只断言"不 panic、不越界、返回三态之一"；协议判定是否与 C++/Go 一致由
/// wire_driver 的三方对拍负责。
fn exercise(data: &[u8]) {
    let _ = ProtocolHeader::decode(data);
    let _ = Message::decode(data);

    let mut cursor = 0usize;
    let mut guard = 0usize;
    while cursor < data.len() && guard < 128 {
        let before = cursor;
        let outcome = extract_frame_at(data, &mut cursor);
        match outcome {
            tyke_protocol::FrameOutcome::Incomplete => break,
            tyke_protocol::FrameOutcome::Invalid { consumed, .. } => {
                assert!(consumed == 4 && cursor == before + 4);
            }
            tyke_protocol::FrameOutcome::Ok { consumed, .. } => {
                assert!(consumed >= 5 && cursor == before + consumed);
            }
        }
        guard += 1;
    }

    let mut drain_buf = data.to_vec();
    for _ in 0..64 {
        if extract_frame_drain(&mut drain_buf) == tyke_protocol::FrameOutcome::Incomplete {
            break;
        }
    }

    let mut reassembler = FragmentReassembler::new();
    if data.len() >= 8 {
        let total = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        let offset = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
        let _ = reassembler.append_parts(total, offset, &data[8..]);
    }
    let _ = reassembler.append(data);

    if let Ok(parts) = parse_batch_payload(data) {
        for part in parts {
            let _ = Message::decode(part);
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut iterations: usize = 2048;
    let mut i = 0usize;
    while i < args.len() {
        if args[i] == "--iterations" && i + 1 < args.len() {
            match args[i + 1].parse::<usize>() {
                Ok(n) if n > 0 => iterations = n,
                _ => {
                    eprintln!("fuzz_smoke: --iterations 需要正整数");
                    return ExitCode::from(2);
                }
            }
            i += 2;
        } else {
            eprintln!("usage: fuzz_smoke [--iterations N]");
            return ExitCode::from(2);
        }
    }

    let seed_msg = seed_message();
    let seed_frame = seed_frame();
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);

    for n in 0..iterations {
        let len = match BOUNDARY_LENS.get(n) {
            Some(&boundary) => boundary,
            None => rng.below(4097),
        };
        let mut buf = vec![0u8; len];
        for b in &mut buf {
            *b = rng.byte();
        }
        exercise(&buf);

        // 变异合法样本：覆盖"头部接近合法、JSON/内容被破坏"的路径。
        let mut mutated = if n % 2 == 0 {
            seed_msg.clone()
        } else {
            seed_frame.clone()
        };
        if !mutated.is_empty() {
            let flips = 1 + rng.below(8);
            for _ in 0..flips {
                let pos = rng.below(mutated.len());
                mutated[pos] = rng.byte();
            }
            if n % 3 == 0 && mutated.len() > 1 {
                let keep = rng.below(mutated.len());
                mutated.truncate(keep);
            }
            exercise(&mutated);
        }
    }

    // 正常样本必须仍能解出预期形态，避免"永远返回 Invalid"的假阳性。
    match Message::decode(&seed_msg) {
        MessageOutcome::Ok { consumed, .. } => {
            assert_eq!(consumed as usize, seed_msg.len());
        }
        other => panic!("合法样本解码失败: {other:?}"),
    }

    println!("fuzz_smoke: {iterations} inputs ok (Rust)");
    ExitCode::SUCCESS
}
