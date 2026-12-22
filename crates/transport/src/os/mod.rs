//! 平台后端。
//!
//! - `linux`：单 epoll + 多 worker 线程（`EPOLLONESHOT` + 共享连接表，与 C++ 同构）
//! - `windows`：IOCP 事件循环（AF_UNIX 或命名管道，句柄级完成包统一分发）
//!
//! 两个后端都只搬字节；帧/分片/批量判定通过 `tyke_common::FrameConsumer` 交给协议层。
//! 对外形状一致：[`ServerOptions`] / [`ServerHandle`] / [`start`] / [`ClientStream`]，
//! 上层的 core、示例、测试因此不必区分平台。

use std::io;

use crate::TransportError;

/// 服务名最大长度（与 C++ `kMaxServerNameLen` 一致；Windows 管道路径限 256 字符，
/// Linux `sun_path` 限 108 字节，64 对两者都安全）。
pub const MAX_SERVER_NAME_LEN: usize = 64;

/// 校验服务名：非空、不超过 [`MAX_SERVER_NAME_LEN`]、字符集 `[A-Za-z0-9_-]`。
///
/// 服务名会落进文件系统路径（AF_UNIX 的 `sun_path`）或命名管道名；允许任意字符
/// 会让"同一个名字"在不同平台、不同语言实现之间产生不同地址，因此在传输层入口
/// 统一拒绝（与 C++ `utils::ValidateServerName` 同一规则）。
pub fn validate_server_name(server_name: &str) -> Result<(), TransportError> {
    let invalid = |reason: String| {
        Err(TransportError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            reason,
        )))
    };
    if server_name.is_empty() {
        return invalid("server name is empty".into());
    }
    if server_name.len() > MAX_SERVER_NAME_LEN {
        return invalid(format!(
            "server name too long: {} > {}",
            server_name.len(),
            MAX_SERVER_NAME_LEN
        ));
    }
    if let Some((offset, ch)) = server_name
        .char_indices()
        .find(|(_, c)| !(c.is_ascii_alphanumeric() || *c == '_' || *c == '-'))
    {
        return invalid(format!(
            "illegal character {ch:?} at offset {offset}; allowed: [A-Za-z0-9_-]"
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub mod linux;

#[cfg(target_os = "windows")]
pub mod windows;

#[cfg(target_os = "linux")]
pub use linux::{
    ClientStream, MessageHandler, OverloadHandler, PeerCredentials, ServerHandle, ServerOptions,
    start,
};
#[cfg(target_os = "windows")]
pub use windows::{
    ClientStream, MessageHandler, OverloadHandler, PeerCredentials, ServerHandle, ServerOptions,
    af_unix_available, set_af_unix_enabled, start,
};
