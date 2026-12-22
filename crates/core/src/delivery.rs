//! 向监听服务投递一条消息（异步响应、事件）。
//!
//! listener 模型下，C++/Go 的 `Response::SendAsync()` 等价物就是：**连一条新
//! 连接、写一条消息、关闭**。目标地址由元数据里的 `async_uuid` 决定
//! （`@tyke_<name>`）。
//!
//! 本阶段刻意不做连接池：一次投递一条短连接，与 C++/Go 当前的语义完全相同，
//! 池化留到后续阶段（池会引入"连接归属、复用失败检测、池满策略"等一整套语义，
//! 不能顺手夹带进语义对齐阶段）。

use tyke_transport::os::ClientStream;

/// 连到服务 `name`（地址由传输后端决定：Linux 抽象命名空间 /
/// Windows AF_UNIX 套接字文件或命名管道）。
pub(crate) fn connect(name: &str) -> Result<ClientStream, crate::CoreError> {
    ClientStream::connect(name).map_err(connect_error)
}

/// 向监听服务投递一条逻辑消息。
pub(crate) fn send_to_listener(listener: &str, bytes: &[u8]) -> Result<(), crate::CoreError> {
    use crate::CoreError;
    use tyke_protocol::ClientFrameConsumer;

    if listener.is_empty() {
        return Err(CoreError::InvalidArgument(
            "投递目标为空：响应/事件需要一个监听服务名（async_uuid）".into(),
        ));
    }
    let stream = connect(listener)?;
    let mut stream =
        tyke_transport::MessageStream::with_consumer(stream, ClientFrameConsumer::new());
    stream
        .write_message(bytes)
        .map(|_frames| ())
        .map_err(|e| CoreError::Io(e.to_string()))?;
    // 写完之后主动关闭写方向：让对端立刻看到 EOF 并回收这条短连接，
    // 而不是等它的空闲超时（与 C++/Go 的"用完即关"一致）。
    stream.inner_stream().shutdown(std::net::Shutdown::Both);
    Ok(())
}

/// 连接阶段的错误归入 `Connect`，与后续 I/O 错误区分。
fn connect_error(error: tyke_transport::TransportError) -> crate::CoreError {
    crate::CoreError::Connect(error.to_string())
}
