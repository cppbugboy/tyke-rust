//! tyke 的**业务层** crate。
//!
//! ## 职责边界（与 C++ `tyke/core`、Go `core` 对齐）
//!
//! - 只处理**语义**：请求/响应的元数据字段、路由匹配、状态码、回包类型；
//! - 不知道 socket、帧、分片（那是 `tyke-transport` 与 `tyke-protocol` 的事）；
//! - 因此主体逻辑可以被单测完全覆盖（协议层构造字节，不碰 OS）。
//!
//! ## listener 模型（异步响应与事件怎么回来）
//!
//! 与 C++/Go 相同：请求元数据里的 `async_uuid` 是**调用方自己的监听服务名**。
//! 服务端处理 2/3/4 类请求后，到点/完成时**拨号到 `@tyke_<async_uuid>`** 写回
//! 6/7/8 类响应；发布事件同理。因此：
//!
//! ```text
//! 想收异步响应或事件 → 先在本进程起一个 Server（哪怕路由为空），
//!                      用 server.async_client(target) 发请求，
//!                      用 server.handlers() 注册事件/响应处理器。
//! ```
//!
//! 同步请求（1 类）不受影响：响应沿发起请求的那条连接原路返回。
//!
//! ## 元数据字段（PROTOCOL.md 是权威）
//!
//! 请求元数据：`module` / `route` / `msg_uuid` / `async_uuid` / `content_type`
//! / `timeout` / `topic` / `timestamp`；响应元数据：`status` / `reason` /
//! `msg_uuid` / `async_uuid` / `content_type` / `topic` / `route` / `module`
//! / `timestamp`。**未知键原样保留**（JSON 值不做字符串化），存在 `extras` 里。
//!
//! ## 超时
//!
//! 服务端按 `meta.timeout`（缺省 [`tyke_common::DEFAULT_TIMEOUT_MS`]）到点回
//! `StatusCode::Timeout`；超时回包**不跑响应过滤器**（与 C++/Go 一致）。处理器
//! 本身无法被中断（Go 的 goroutine 同理），超时只保证对端及时拿到回包。

#![forbid(unsafe_code)]

pub mod filters;
pub mod handlers;
pub mod metrics;
pub mod pubsub;
pub mod stub;
pub mod time;
pub mod timer;

#[cfg(any(target_os = "linux", target_os = "windows"))]
pub(crate) mod delivery;

pub use filters::{Filters, RequestFilter, ResponseFilter, Verdict};
pub use handlers::{ClientHandlers, EventHandler, ResponseRouter};
pub use metrics::{Metrics, MetricsSnapshot};
pub use pubsub::{PubSub, SubscriberId};
#[cfg(any(target_os = "linux", target_os = "windows"))]
pub use stub::AsyncClient;
pub use stub::{ResponseFuture, StubRegistry};
pub use timer::TimerService;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use tyke_common::{MAX_CONTENT_LEN, MessageType, StatusCode};
use tyke_protocol::{Message, Metadata};

// ---------------------------------------------------------------------------
// 元数据
// ---------------------------------------------------------------------------

/// 请求元数据（只保留协议层能理解的字段 + 未知键）。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RequestMeta {
    pub module: String,
    pub route: String,
    pub msg_uuid: String,
    pub async_uuid: String,
    pub content_type: String,
    pub timeout: u64,
    pub topic: String,
    /// 发送时刻（UTC，`YYYY-MM-DDTHH:MM:SS.mmmZ`）；发送前由发送方刷新。
    pub timestamp: String,
    /// 未知键原样保留，编回去时不能丢（前向兼容）。
    pub extras: BTreeMap<String, Value>,
}

/// 响应元数据。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResponseMeta {
    pub status: u32,
    pub reason: String,
    pub msg_uuid: String,
    pub async_uuid: String,
    pub content_type: String,
    /// 请求方声明的超时（毫秒）。C++/Go 的响应元数据也带这个键；调用方没设置时
    /// 为 0（不写进元数据，对端读到缺省值 0，语义相同）。
    pub timeout: u64,
    /// 事件推送用：`kEvent` 消息必须带 topic（与 C++ `Response::SetTopic` 一致）。
    pub topic: String,
    /// 异步响应用：对端（C++/Go）的响应路由按 route 分派，必须带回请求的 route。
    pub route: String,
    pub module: String,
    pub timestamp: String,
    pub extras: BTreeMap<String, Value>,
}

/// 请求元数据里的已知键（其余进 `extras`）。
const REQUEST_META_KEYS: &[&str] = &[
    "module",
    "route",
    "msg_uuid",
    "async_uuid",
    "content_type",
    "timeout",
    "topic",
    "timestamp",
];

/// 响应元数据里的已知键（其余进 `extras`）。
const RESPONSE_META_KEYS: &[&str] = &[
    "status",
    "reason",
    "msg_uuid",
    "async_uuid",
    "content_type",
    "timeout",
    "topic",
    "route",
    "module",
    "timestamp",
];

macro_rules! get_str {
    ($m:expr, $key:expr) => {
        $m.get_str($key).unwrap_or_default().to_owned()
    };
}

/// 把未知键收集进 `extras`（**保留 JSON 原值**：数字仍是数字、对象仍是对象，
/// 不做字符串化——否则对端收到的是被改型的元数据）。
fn collect_extras(m: &Metadata, known: &[&str], extras: &mut BTreeMap<String, Value>) {
    for (k, v) in m.iter() {
        if known.contains(&k.as_str()) {
            continue;
        }
        extras.insert(k.clone(), v.clone());
    }
}

impl RequestMeta {
    fn from_metadata(m: &Metadata) -> Self {
        let mut out = Self {
            module: get_str!(m, "module"),
            route: get_str!(m, "route"),
            msg_uuid: get_str!(m, "msg_uuid"),
            async_uuid: get_str!(m, "async_uuid"),
            content_type: get_str!(m, "content_type"),
            topic: get_str!(m, "topic"),
            timestamp: get_str!(m, "timestamp"),
            timeout: m.get_u64("timeout").unwrap_or(0),
            extras: BTreeMap::new(),
        };
        collect_extras(m, REQUEST_META_KEYS, &mut out.extras);
        out
    }

    /// 写进协议层元数据（空字段不写，保持字节紧凑）。
    pub fn to_metadata(&self) -> Metadata {
        let mut m = Metadata::new();
        if !self.module.is_empty() {
            m.insert_str("module", self.module.clone());
        }
        if !self.route.is_empty() {
            m.insert_str("route", self.route.clone());
        }
        if !self.msg_uuid.is_empty() {
            m.insert_str("msg_uuid", self.msg_uuid.clone());
        }
        if !self.async_uuid.is_empty() {
            m.insert_str("async_uuid", self.async_uuid.clone());
        }
        if !self.content_type.is_empty() {
            m.insert_str("content_type", self.content_type.clone());
        }
        if !self.topic.is_empty() {
            m.insert_str("topic", self.topic.clone());
        }
        if self.timeout != 0 {
            m.insert_u64("timeout", self.timeout);
        }
        if !self.timestamp.is_empty() {
            m.insert_str("timestamp", self.timestamp.clone());
        }
        for (k, v) in &self.extras {
            m.insert_value(k, v.clone());
        }
        m
    }
}

impl ResponseMeta {
    fn from_metadata(m: &Metadata) -> Self {
        let mut out = Self {
            status: m.get_u64("status").unwrap_or(0) as u32,
            reason: get_str!(m, "reason"),
            msg_uuid: get_str!(m, "msg_uuid"),
            async_uuid: get_str!(m, "async_uuid"),
            content_type: get_str!(m, "content_type"),
            topic: get_str!(m, "topic"),
            route: get_str!(m, "route"),
            module: get_str!(m, "module"),
            timestamp: get_str!(m, "timestamp"),
            timeout: m.get_u64("timeout").unwrap_or(0),
            extras: BTreeMap::new(),
        };
        collect_extras(m, RESPONSE_META_KEYS, &mut out.extras);
        out
    }

    pub fn to_metadata(&self) -> Metadata {
        let mut m = Metadata::new();
        m.insert_u64("status", self.status as u64);
        if !self.reason.is_empty() {
            m.insert_str("reason", self.reason.clone());
        }
        if !self.msg_uuid.is_empty() {
            m.insert_str("msg_uuid", self.msg_uuid.clone());
        }
        if !self.async_uuid.is_empty() {
            m.insert_str("async_uuid", self.async_uuid.clone());
        }
        if !self.content_type.is_empty() {
            m.insert_str("content_type", self.content_type.clone());
        }
        if !self.topic.is_empty() {
            m.insert_str("topic", self.topic.clone());
        }
        if self.timeout != 0 {
            m.insert_u64("timeout", self.timeout);
        }
        if !self.route.is_empty() {
            m.insert_str("route", self.route.clone());
        }
        if !self.module.is_empty() {
            m.insert_str("module", self.module.clone());
        }
        if !self.timestamp.is_empty() {
            m.insert_str("timestamp", self.timestamp.clone());
        }
        for (k, v) in &self.extras {
            m.insert_value(k, v.clone());
        }
        m
    }
}

// ---------------------------------------------------------------------------
// 请求 / 响应
// ---------------------------------------------------------------------------

/// 一次请求。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Request {
    pub meta: RequestMeta,
    pub content: Vec<u8>,
}

/// 一次响应。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Response {
    pub meta: ResponseMeta,
    pub content: Vec<u8>,
}

impl Request {
    /// 新建请求（自动生成 `msg_uuid`，与 C++/Go 一致：每个请求唯一）。
    pub fn new(route: impl Into<String>) -> Self {
        Self {
            meta: RequestMeta {
                route: route.into(),
                msg_uuid: next_uuid(),
                ..Default::default()
            },
            content: Vec::new(),
        }
    }

    pub fn with_content(mut self, content: impl Into<Vec<u8>>) -> Self {
        self.content = content.into();
        self
    }

    /// 发送前的规范化：刷新 `timestamp`，`timeout == 0` 时填默认值。
    ///
    /// 与 C++ `Request::Send` / Go `Request.Send` 一致——时间戳只在发送时生成，
    /// 构造时不写；调用方显式设置的超时不被覆盖。
    pub fn prepared_for_send(&self) -> Self {
        self.prepared_for_send_with_timeout(tyke_common::DEFAULT_TIMEOUT_MS)
    }

    /// 同 [`Request::prepared_for_send`]，但缺省超时用调用方给的等待上限。
    ///
    /// C++/Go 的 `Send(addr, response, timeout_ms)` 把**同一个**超时既用于本地等待
    /// 又写进请求元数据；这里保持同一语义：调用方显式设置的 `meta.timeout`
    /// 仍然优先。
    pub fn prepared_for_send_with_timeout(&self, default_ms: u64) -> Self {
        let mut out = self.clone();
        out.meta.timestamp = time::now_timestamp();
        if out.meta.timeout == 0 {
            out.meta.timeout = default_ms;
        }
        out
    }

    /// 编码成协议层逻辑消息。
    pub fn to_message(&self, msg_type: MessageType) -> Message {
        let mut msg = Message::new(msg_type);
        msg.metadata = self.meta.to_metadata();
        msg.content = self.content.clone();
        msg
    }

    /// 从逻辑消息解码。
    pub fn from_message(msg: &Message) -> Self {
        Self {
            meta: RequestMeta::from_metadata(&msg.metadata),
            content: msg.content.clone(),
        }
    }
}

impl Response {
    /// 成功响应（带上请求的 `msg_uuid`，便于对端匹配）。
    pub fn ok(msg_uuid: impl Into<String>, content: impl Into<Vec<u8>>) -> Self {
        Self {
            meta: ResponseMeta {
                status: StatusCode::Success as u32,
                reason: "ok".to_owned(),
                msg_uuid: msg_uuid.into(),
                content_type: "text".to_owned(),
                ..Default::default()
            },
            content: content.into(),
        }
    }

    /// 失败响应（业务状态码上线路）。
    pub fn error(
        msg_uuid: impl Into<String>,
        status: StatusCode,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            meta: ResponseMeta {
                status: status as u32,
                reason: reason.into(),
                msg_uuid: msg_uuid.into(),
                ..Default::default()
            },
            content: Vec::new(),
        }
    }

    /// 是否成功（`status == 1`）。
    pub fn is_success(&self) -> bool {
        self.meta.status == StatusCode::Success as u32
    }

    pub fn to_message(&self, msg_type: MessageType) -> Message {
        let mut msg = Message::new(msg_type);
        msg.metadata = self.meta.to_metadata();
        msg.content = self.content.clone();
        msg
    }

    pub fn from_message(msg: &Message) -> Self {
        Self {
            meta: ResponseMeta::from_metadata(&msg.metadata),
            content: msg.content.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// 路由
// ---------------------------------------------------------------------------

/// 一次路由调用的结果。
pub type RouteHandler = Box<dyn Fn(&Request) -> Response + Send + Sync>;

/// 精确匹配 + 前缀分组的路由表（与 C++/Go 的 `AddRouteHandler` 语义一致：
/// 组 `/api/demo` 下的 `/echo` 匹配 `/api/demo/echo`）。
#[derive(Default)]
pub struct Router {
    /// (完整路由, 处理器)
    routes: Vec<(String, Arc<RouteHandler>)>,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册路由；`route` 可以是 `/api/demo/echo` 这种完整路径。
    pub fn add(
        &mut self,
        route: impl Into<String>,
        handler: impl Fn(&Request) -> Response + Send + Sync + 'static,
    ) {
        self.routes
            .push((route.into(), Arc::new(Box::new(handler))));
    }

    /// 注册一个分组：`prefix` + `suffix`（例如 `/api/demo` + `/echo`）。
    pub fn add_grouped(
        &mut self,
        prefix: &str,
        suffix: impl AsRef<str>,
        handler: impl Fn(&Request) -> Response + Send + Sync + 'static,
    ) {
        let path = format!("{}{}", prefix.trim_end_matches('/'), suffix.as_ref());
        self.add(path, handler);
    }

    /// 查找处理器（精确优先；找不到返回 `None`）。
    pub fn resolve(&self, route: &str) -> Option<Arc<RouteHandler>> {
        self.routes
            .iter()
            .find(|(r, _)| r == route)
            .map(|(_, h)| h.clone())
    }

    /// 已注册路由数。
    pub fn len(&self) -> usize {
        self.routes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }
}

// ---------------------------------------------------------------------------
// msg_uuid 生成（不引 rand crate：时间 + pid + 计数器足够唯一）
// ---------------------------------------------------------------------------

static UUID_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_uuid() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = UUID_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u128;
    let mixed = nanos ^ ((pid << 32) as u128) ^ ((seq as u128) << 17);
    // 8-4-4-4-12 的小写十六进制，与 Go 侧 `GenerateUUID` 的形态一致
    let hex = format!("{:032x}", mixed);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

// ---------------------------------------------------------------------------
// 客户端 / 服务端（Linux：抽象命名空间 + epoll；Windows：AF_UNIX/管道 + IOCP）
// ---------------------------------------------------------------------------

#[cfg(any(target_os = "linux", target_os = "windows"))]
pub mod net {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering as AtomicOrdering;
    use std::time::{Duration, Instant};

    use tyke_common::{
        ClientId, DEFAULT_TIMEOUT_MS, MAX_METADATA_LEN, PROTOCOL_HEADER_SIZE,
        is_known_content_type, publish_content_type,
    };
    use tyke_protocol::{ClientFrameConsumer, MessageOutcome, ProtocolError, ServerFrameConsumer};
    use tyke_transport::os::{ClientStream, ServerHandle, ServerOptions};

    use crate::delivery;
    use crate::handlers::ClientHandlers;
    use crate::timer::TimerService;
    use crate::{RequestMeta, ResponseMeta, time};

    /// 同步客户端（一条连接，请求-响应）。
    pub struct Client {
        stream: tyke_transport::MessageStream<ClientStream, ClientFrameConsumer>,
    }

    impl Client {
        /// 连接到 `@tyke_<name>`。
        pub fn connect(name: &str) -> Result<Self, crate::CoreError> {
            Ok(Self {
                stream: tyke_transport::MessageStream::with_consumer(
                    delivery::connect(name)?,
                    ClientFrameConsumer::new(),
                ),
            })
        }

        /// 设置读超时（超过即返回 `CoreError::Timeout`）。
        pub fn set_read_timeout(&self, timeout: Duration) -> Result<(), crate::CoreError> {
            self.stream
                .inner_stream()
                .set_read_timeout(Some(timeout))
                .map_err(|e| CoreError::Io(e.to_string()))
        }

        /// 同步请求-响应：发送请求并等到 `msg_uuid` **精确匹配**的响应。
        ///
        /// 与 C++/Go 的同步客户端一致：不匹配的响应（例如别的在飞请求的迟到
        /// 回包）直接丢弃，绝不交给调用方。
        pub fn call(
            &mut self,
            request: &Request,
            timeout: Duration,
        ) -> Result<Response, CoreError> {
            self.call_typed(request, MessageType::SyncRequest, timeout)
        }

        /// 同 [`Client::call`]，但由调用方指定消息类型（订阅/退订等控制面用）。
        ///
        /// 只有 1/9/10 类会沿本连接收到回包；对 `Publish` 使用会一直等到超时，
        /// 因为服务端按 C++/Go 的约定**不回包**（发布请用 [`Client::publish`]）。
        pub fn call_typed(
            &mut self,
            request: &Request,
            msg_type: MessageType,
            timeout: Duration,
        ) -> Result<Response, CoreError> {
            self.set_read_timeout(timeout)?;
            // 与 C++/Go 的 `Send(addr, response, timeout_ms)` 一致：本地等待上限
            // 同时用作请求元数据里的缺省超时，服务端据此及时回 `Timeout`。
            let request = request.prepared_for_send_with_timeout(timeout.as_millis() as u64);
            let bytes = request
                .to_message(msg_type)
                .encode()
                .map_err(|e| CoreError::Protocol(e.to_string()))?;
            self.stream
                .write_message(&bytes)
                .map(|_frames| ())
                .map_err(|e| CoreError::Io(e.to_string()))?;

            let deadline = Instant::now() + timeout;
            loop {
                if Instant::now() >= deadline {
                    return Err(CoreError::Timeout);
                }
                match self.stream.read_and_collect() {
                    Ok(messages) => {
                        for raw in messages {
                            match Message::decode(&raw) {
                                MessageOutcome::Ok { message, .. } => {
                                    let response = Response::from_message(&message);
                                    if response.meta.msg_uuid == request.meta.msg_uuid {
                                        return Ok(response);
                                    }
                                }
                                MessageOutcome::Incomplete => {}
                                MessageOutcome::Invalid { error, .. } => {
                                    return Err(CoreError::Protocol(error.to_string()));
                                }
                            }
                        }
                    }
                    Err(tyke_transport::TransportError::PeerClosed) => {
                        return Err(CoreError::PeerClosed);
                    }
                    Err(tyke_transport::TransportError::Io(e))
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut =>
                    {
                        // 读超时：继续等（外层用 deadline 兜总超时）
                    }
                    Err(e) => return Err(CoreError::Io(e.to_string())),
                }
            }
        }

        /// 直接写一帧（pubsub 控制面等自定义消息类型用）。
        pub fn stream_mut(
            &mut self,
        ) -> &mut tyke_transport::MessageStream<ClientStream, tyke_protocol::ClientFrameConsumer>
        {
            &mut self.stream
        }

        /// 读一批原始逻辑消息（不解析；测试用）。
        pub fn read_messages(&mut self) -> Vec<Vec<u8>> {
            self.stream.read_and_collect().unwrap_or_default()
        }

        /// 以 2 类（即发即弃）发送请求：不等待响应。
        ///
        /// 调用方若要收响应，必须自己设置 `meta.async_uuid`（本进程的监听服务名）
        /// 并运行一个 [`Server`]；本方法返回即丢弃响应。
        pub fn send_async(&mut self, request: &Request) -> Result<(), CoreError> {
            self.send_typed(request, MessageType::AsyncRequest)
        }

        /// 以指定类型发送一条**不等回包**的消息（2/11 类等）。
        pub fn send_typed(
            &mut self,
            request: &Request,
            msg_type: MessageType,
        ) -> Result<(), CoreError> {
            let request = request.prepared_for_send();
            let bytes = request
                .to_message(msg_type)
                .encode()
                .map_err(|e| CoreError::Protocol(e.to_string()))?;
            self.stream
                .write_message(&bytes)
                .map(|_frames| ())
                .map_err(|e| CoreError::Io(e.to_string()))
        }

        /// 订阅（9 类）：`topic` 与收事件的监听名都由请求元数据给出。
        ///
        /// 与 C++ `Request::Subscribe` / Go `Request.Subscribe` 一样是**同步**
        /// 请求：ACK 沿本连接返回，事件投递到 `meta.async_uuid` 指定的监听服务。
        pub fn subscribe(
            &mut self,
            request: &Request,
            timeout: Duration,
        ) -> Result<Response, CoreError> {
            self.call_typed(request, MessageType::Subscribe, timeout)
        }

        /// 退订（10 类）：与 [`Client::subscribe`] 对称。
        pub fn unsubscribe(
            &mut self,
            request: &Request,
            timeout: Duration,
        ) -> Result<Response, CoreError> {
            self.call_typed(request, MessageType::Unsubscribe, timeout)
        }

        /// 发布（11 类）：**不等回包**（C++/Go 的服务端都不回，等只会等来超时）。
        pub fn publish(&mut self, request: &Request) -> Result<(), CoreError> {
            self.send_typed(request, MessageType::Publish)
        }
    }

    // -----------------------------------------------------------------------
    // 服务端
    // -----------------------------------------------------------------------

    /// 服务端内核：分派逻辑的全部状态（`Arc` 共享给传输回调和定时任务）。
    struct Core {
        name: String,
        router: Arc<Router>,
        filters: Arc<Filters>,
        pubsub: PubSub,
        metrics: Metrics,
        handlers: Arc<ClientHandlers>,
        timer: Arc<TimerService>,
        /// 传输句柄在 `start` 之后才存在，用槽位回填。
        handle: Mutex<Option<Arc<ServerHandle>>>,
    }

    impl Core {
        fn send_to_client(&self, id: ClientId, payload: Vec<u8>) -> bool {
            let Ok(guard) = self.handle.lock() else {
                return false;
            };
            match guard.as_ref() {
                Some(server) => server.send_to_client(id, payload),
                None => false,
            }
        }

        /// 回包：补默认元数据 → 按类型决定走原连接还是拨号到 `async_uuid`。
        ///
        /// 时间戳在这里刷新（"发送时生成"，与 C++/Go 一致）。
        fn deliver_reply(
            &self,
            client_id: ClientId,
            reply_type: MessageType,
            request_meta: &RequestMeta,
            mut response: Response,
        ) -> bool {
            if response.meta.msg_uuid.is_empty() {
                response.meta.msg_uuid = request_meta.msg_uuid.clone();
            }
            if response.meta.route.is_empty() {
                response.meta.route = request_meta.route.clone();
            }
            if response.meta.module.is_empty() {
                response.meta.module = request_meta.module.clone();
            }
            if response.meta.async_uuid.is_empty() {
                response.meta.async_uuid = request_meta.async_uuid.clone();
            }
            response.meta.timestamp = time::now_timestamp();
            let Ok(bytes) = response.to_message(reply_type).encode() else {
                return false;
            };
            if reply_type == MessageType::SyncResponse {
                return self.send_to_client(client_id, bytes);
            }
            if request_meta.async_uuid.is_empty() {
                return false; // 没有回包地址：与 C++/Go 一样丢弃
            }
            delivery::send_to_listener(&request_meta.async_uuid, &bytes).is_ok()
        }

        /// 处理一条入站原始消息（已在业务线程池上）。
        fn handle_raw(self: &Arc<Self>, client_id: ClientId, raw: &[u8]) {
            match Message::decode(raw) {
                MessageOutcome::Ok { message, .. } => match message.msg_type {
                    MessageType::SyncRequest
                    | MessageType::AsyncRequest
                    | MessageType::AsyncRequestCallback
                    | MessageType::AsyncRequestFuture => self.handle_request(client_id, message),
                    MessageType::SyncResponse
                    | MessageType::AsyncResponse
                    | MessageType::AsyncResponseCallback
                    | MessageType::AsyncResponseFuture => {
                        self.handlers
                            .handle_response(message.msg_type, Response::from_message(&message));
                    }
                    MessageType::Subscribe | MessageType::Unsubscribe => {
                        self.handle_pubsub(client_id, message.msg_type, &message);
                    }
                    MessageType::Publish => self.handle_publish(&message),
                    MessageType::Event => {
                        self.handlers
                            .handle_event(&Response::from_message(&message));
                    }
                    MessageType::None => {}
                },
                MessageOutcome::Invalid {
                    error: ProtocolError::VersionMismatch { peer, local },
                    ..
                } => self.reply_version_mismatch(client_id, raw, peer, local),
                _ => {}
            }
        }

        /// 1–4 类请求：内容校验 → 过滤器 → 路由 → 定时器兜底的超时回包。
        fn handle_request(self: &Arc<Self>, client_id: ClientId, message: Message) {
            let Some(reply_type) = message.msg_type.reply_type() else {
                return;
            };
            let mut request = Request::from_message(&message);

            // 内容类型是**调用方错误**：重试同样的字节不会有不同结果。
            if !is_known_content_type(&request.meta.content_type) {
                let reason = format!(
                    "unknown content_type '{}': expected text/json/binary",
                    request.meta.content_type
                );
                let response =
                    Response::error(&request.meta.msg_uuid, StatusCode::ContentError, reason);
                self.deliver_reply(client_id, reply_type, &request.meta, response);
                return;
            }
            if request.meta.msg_uuid.is_empty() {
                return; // 无法配对回包
            }
            self.metrics.record_request();

            // "已回包"标记：超时任务与处理器结果二者只有一个生效。
            let replied = Arc::new(AtomicBool::new(false));
            let timeout_ms = if request.meta.timeout == 0 {
                DEFAULT_TIMEOUT_MS
            } else {
                request.meta.timeout
            };
            {
                let core = self.clone();
                let replied = replied.clone();
                let meta = request.meta.clone();
                self.timer
                    .schedule(Duration::from_millis(timeout_ms), move || {
                        if replied.swap(true, AtomicOrdering::AcqRel) {
                            return;
                        }
                        let response =
                            Response::error(&meta.msg_uuid, StatusCode::Timeout, "timeout");
                        core.deliver_reply(client_id, reply_type, &meta, response);
                    });
            }

            let mut response = match self.filters.run_request(&mut request) {
                Verdict::Reject(status, reason) => {
                    self.metrics.record_reject();
                    Response::error(&request.meta.msg_uuid, status, reason)
                }
                Verdict::Continue => match self.router.resolve(&request.meta.route) {
                    Some(handler) => {
                        let mut response = handler(&request);
                        self.filters.run_response(&mut response);
                        response
                    }
                    None => Response::error(
                        &request.meta.msg_uuid,
                        StatusCode::RouteError,
                        format!("route not found: {}", request.meta.route),
                    ),
                },
            };
            if response.meta.msg_uuid.is_empty() {
                response.meta.msg_uuid = request.meta.msg_uuid.clone();
            }
            if replied.swap(true, AtomicOrdering::AcqRel) {
                return; // 已经超时回包，本次结果丢弃
            }
            self.deliver_reply(client_id, reply_type, &request.meta, response);
        }

        /// 订阅/退订：ACK 总是走原连接（同步响应），与 C++ `PubSubHandler` 一致。
        fn handle_pubsub(
            self: &Arc<Self>,
            client_id: ClientId,
            msg_type: MessageType,
            message: &Message,
        ) {
            let request = Request::from_message(message);
            if request.meta.topic.is_empty() {
                let response = Response::error(
                    &request.meta.msg_uuid,
                    StatusCode::InvalidArgument,
                    "empty topic",
                );
                self.deliver_reply(
                    client_id,
                    MessageType::SyncResponse,
                    &request.meta,
                    response,
                );
                return;
            }
            let (status, reason) = if msg_type == MessageType::Subscribe {
                // 订阅请求走的是短命控制连接；收事件的地址是 listener `async_uuid`。
                // 标记之后该连接断开时订阅转进程级，而不是随 ACK 一起被回收。
                self.pubsub.mark_owner_closed(client_id);
                if self
                    .pubsub
                    .subscribe(&request.meta.topic, &request.meta.async_uuid, client_id)
                {
                    (StatusCode::Success, "ok")
                } else {
                    (StatusCode::Failed, "subscribe failed")
                }
            } else {
                self.pubsub
                    .unsubscribe(&request.meta.topic, &request.meta.async_uuid);
                (StatusCode::Success, "ok")
            };
            let response = Response {
                meta: ResponseMeta {
                    status: status as u32,
                    reason: reason.to_owned(),
                    ..Default::default()
                },
                content: Vec::new(),
            };
            self.deliver_reply(
                client_id,
                MessageType::SyncResponse,
                &request.meta,
                response,
            );
        }

        /// 发布：**不回包**；事件拨号到每个订阅者的监听服务。
        fn handle_publish(self: &Arc<Self>, message: &Message) {
            let request = Request::from_message(message);
            let topic = request.meta.topic.clone();
            if topic.is_empty() {
                return;
            }
            self.metrics.record_publish();
            let content_type = publish_content_type(&request.meta.content_type).to_owned();
            let subscribers = self.pubsub.subscribers(&topic);
            let mut delivered = 0usize;
            for (subscriber, _owner) in subscribers {
                let event = Response {
                    meta: ResponseMeta {
                        async_uuid: subscriber.clone(),
                        route: request.meta.route.clone(),
                        module: request.meta.module.clone(),
                        topic: topic.clone(),
                        content_type: content_type.clone(),
                        timestamp: time::now_timestamp(),
                        ..Default::default()
                    },
                    content: request.content.clone(),
                };
                let Ok(bytes) = event.to_message(MessageType::Event).encode() else {
                    continue;
                };
                match delivery::send_to_listener(&subscriber, &bytes) {
                    Ok(()) => delivered += 1,
                    Err(_) => {
                        // 懒清理：订阅者的监听器已失效，移除它的订阅
                        self.pubsub.unsubscribe(&topic, &subscriber);
                    }
                }
            }
            self.metrics.record_events(delivered);
        }

        /// 版本不兼容：按 28B 头上的类型与元数据尽力回一条 10，而不是静默丢帧。
        fn reply_version_mismatch(&self, client_id: ClientId, raw: &[u8], peer: u32, local: u32) {
            if raw.len() < PROTOCOL_HEADER_SIZE {
                return;
            }
            let msg_type =
                MessageType::from_u32(u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]));
            let Some(reply_type) = msg_type.reply_type() else {
                return;
            };
            let meta_len = u32::from_le_bytes([raw[20], raw[21], raw[22], raw[23]]) as usize;
            if meta_len == 0
                || meta_len > MAX_METADATA_LEN
                || PROTOCOL_HEADER_SIZE + meta_len > raw.len()
            {
                return;
            }
            let Ok(metadata) =
                Metadata::decode(&raw[PROTOCOL_HEADER_SIZE..PROTOCOL_HEADER_SIZE + meta_len])
            else {
                return;
            };
            let request_meta = RequestMeta::from_metadata(&metadata);
            if request_meta.msg_uuid.is_empty() {
                return;
            }
            let response = Response::error(
                &request_meta.msg_uuid,
                StatusCode::VersionIncompatible,
                format!("protocol version mismatch: peer v{peer}, local v{local}"),
            );
            self.deliver_reply(client_id, reply_type, &request_meta, response);
        }

        /// 读侧队列超限时的回包（由传输层在读线程上调用，必须快）。
        ///
        /// 只有同步请求能就地回包；异步请求需要拨号到监听器，不在读线程上做，
        /// 直接返回 `None` 让连接关闭（对端会看到断开而不是无限背压）。
        fn overload_reply(&self, raw: &[u8]) -> Option<Vec<u8>> {
            if raw.len() < PROTOCOL_HEADER_SIZE {
                return None;
            }
            let msg_type =
                MessageType::from_u32(u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]));
            if msg_type.reply_type() != Some(MessageType::SyncResponse) {
                return None;
            }
            let meta_len = u32::from_le_bytes([raw[20], raw[21], raw[22], raw[23]]) as usize;
            if meta_len == 0
                || meta_len > MAX_METADATA_LEN
                || PROTOCOL_HEADER_SIZE + meta_len > raw.len()
            {
                return None;
            }
            let metadata =
                Metadata::decode(&raw[PROTOCOL_HEADER_SIZE..PROTOCOL_HEADER_SIZE + meta_len])
                    .ok()?;
            let request_meta = RequestMeta::from_metadata(&metadata);
            if request_meta.msg_uuid.is_empty() {
                return None;
            }
            let response = Response::error(
                &request_meta.msg_uuid,
                StatusCode::Overloaded,
                "overloaded: per-connection queue full, retry later",
            );
            response.to_message(MessageType::SyncResponse).encode().ok()
        }
    }

    /// 服务端：把传输层的原始消息派发到过滤器 → 路由 / pubsub / 客户端处理器，
    /// 并把结果按请求方向回包（同步原路、异步拨号）。
    pub struct Server {
        core: Arc<Core>,
        handle: Arc<ServerHandle>,
    }

    impl Server {
        /// 启动服务端（只有路由，没有过滤器与订阅表）。
        pub fn start(
            name: &str,
            router: Router,
            options: ServerOptions,
        ) -> Result<Self, CoreError> {
            Self::with_features(name, router, Filters::new(), PubSub::new(), options)
        }

        /// 启动服务端（路由 + 过滤器链 + 发布订阅表）。
        pub fn with_features(
            name: &str,
            router: Router,
            filters: Filters,
            pubsub: PubSub,
            options: ServerOptions,
        ) -> Result<Self, CoreError> {
            let handlers = Arc::new(ClientHandlers::new());
            let timer = handlers.stubs().timer();
            let core = Arc::new(Core {
                name: name.to_owned(),
                router: Arc::new(router),
                filters: Arc::new(filters),
                pubsub: pubsub.clone(),
                metrics: Metrics::new(),
                handlers,
                timer,
                handle: Mutex::new(None),
            });

            let handler_core = core.clone();
            let overload_core = core.clone();
            let handle = Arc::new(
                tyke_transport::os::start(
                    name,
                    ServerFrameConsumer::new(),
                    options,
                    Box::new(move |client_id: ClientId, raw: &[u8]| {
                        handler_core.handle_raw(client_id, raw);
                    }),
                    Some(Box::new(move |_client_id: ClientId, raw: &[u8]| {
                        overload_core.overload_reply(raw)
                    })),
                )
                .map_err(|e| CoreError::Io(e.to_string()))?,
            );
            *core.handle.lock().unwrap() = Some(handle.clone());
            Ok(Self { core, handle })
        }

        /// 本服务端的监听名（写进异步请求的 `async_uuid`）。
        pub fn name(&self) -> &str {
            &self.core.name
        }

        /// 客户端侧处理器（事件处理器、响应路由、存根表）。
        pub fn handlers(&self) -> &Arc<ClientHandlers> {
            &self.core.handlers
        }

        /// 以本监听器为异步响应地址的客户端，向 `target` 发 2/3/4 类请求。
        pub fn async_client(&self, target: &str) -> AsyncClient {
            AsyncClient::new(target, &self.core.name, self.core.handlers.stubs().clone())
        }

        /// 订阅表（测试/诊断用）。
        pub fn pubsub(&self) -> &PubSub {
            &self.core.pubsub
        }

        /// 过滤器链（诊断用）。
        pub fn filters(&self) -> &Filters {
            &self.core.filters
        }

        /// 当前指标快照（连接数 / topic 数 / 请求与发布计数）。
        pub fn metrics(&self) -> MetricsSnapshot {
            let (topics, subscribers) = self.core.pubsub.stats();
            self.core
                .metrics
                .snapshot(self.handle.connected_count(), topics, subscribers)
        }

        /// 底层传输句柄（连接数、对端身份等）。
        pub fn handle(&self) -> &Arc<ServerHandle> {
            &self.handle
        }

        pub fn stop(&self) {
            self.handle.stop();
            self.core.handlers.fail_all(CoreError::PeerClosed);
            self.core.timer.stop();
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.stop();
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "windows"))]
pub use net::{Client, Server};

// ---------------------------------------------------------------------------
// 错误
// ---------------------------------------------------------------------------

/// 业务层错误。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreError {
    Connect(String),
    Io(String),
    Protocol(String),
    /// 调用方参数错误（例如没有监听器却发异步请求）。
    InvalidArgument(String),
    Timeout,
    PeerClosed,
}

impl std::fmt::Display for CoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(e) => write!(f, "连接失败：{e}"),
            Self::Io(e) => write!(f, "I/O 失败：{e}"),
            Self::Protocol(e) => write!(f, "协议错误：{e}"),
            Self::InvalidArgument(e) => write!(f, "参数错误：{e}"),
            Self::Timeout => write!(f, "请求超时"),
            Self::PeerClosed => write!(f, "对端已关闭"),
        }
    }
}

impl std::error::Error for CoreError {}

/// 让调用方拿到协议层的单帧上限（构造大消息前能自查）。
pub fn max_content_len() -> usize {
    MAX_CONTENT_LEN
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_format_is_canonical() {
        let a = next_uuid();
        let b = next_uuid();
        assert_ne!(a, b, "uuid 必须唯一");
        assert_eq!(a.len(), 36);
        let parts: Vec<&str> = a.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            vec![8, 4, 4, 4, 12]
        );
        assert!(a.chars().all(|c| c == '-' || c.is_ascii_hexdigit()));
    }

    #[test]
    fn request_metadata_roundtrip_keeps_unknown_keys() {
        let mut req = Request::new("/api/demo/echo");
        req.meta.module = "demo".into();
        req.meta.timeout = 5000;
        req.meta.timestamp = time::now_timestamp();
        req.meta.extras.insert("x-trace-id".into(), "abc".into());
        req.content = b"hello".to_vec();

        let msg = req.to_message(MessageType::SyncRequest);
        let back = Request::from_message(&msg);
        assert_eq!(back.meta.route, "/api/demo/echo");
        assert_eq!(back.meta.module, "demo");
        assert_eq!(back.meta.timeout, 5000);
        assert_eq!(back.meta.timestamp, req.meta.timestamp);
        assert_eq!(
            back.meta.extras.get("x-trace-id").and_then(Value::as_str),
            Some("abc")
        );
        assert_eq!(back.content, b"hello");
    }

    #[test]
    fn extras_keep_json_values_instead_of_stringifying() {
        let mut req = Request::new("/x");
        req.meta.extras.insert("n".into(), Value::from(42));
        req.meta.extras.insert("b".into(), Value::Bool(true));
        req.meta.extras.insert("nil".into(), Value::Null);
        req.meta
            .extras
            .insert("arr".into(), serde_json::json!([1, 2]));
        req.meta
            .extras
            .insert("obj".into(), serde_json::json!({"k": "v"}));

        let back = Request::from_message(&req.to_message(MessageType::SyncRequest));
        assert_eq!(back.meta.extras, req.meta.extras, "JSON 值必须原样往返");
        assert!(back.meta.extras["n"].is_number());
        assert!(back.meta.extras["arr"].is_array());
        assert!(back.meta.extras["obj"].is_object());
    }

    #[test]
    fn known_keys_never_leak_into_extras() {
        let req = Request::from_message(&Request::new("/r").to_message(MessageType::SyncRequest));
        assert!(req.meta.extras.is_empty(), "{:?}", req.meta.extras);
        let resp =
            Response::from_message(&Response::ok("u", "x").to_message(MessageType::SyncResponse));
        assert!(resp.meta.extras.is_empty(), "{:?}", resp.meta.extras);
    }

    #[test]
    fn response_status_and_reason_survive_roundtrip() {
        let resp = Response::error("u-1", StatusCode::RouteError, "no such route");
        let msg = resp.to_message(MessageType::SyncResponse);
        let back = Response::from_message(&msg);
        assert_eq!(back.meta.status, StatusCode::RouteError as u32);
        assert_eq!(back.meta.reason, "no such route");
        assert!(!back.is_success());
        assert!(Response::ok("u-2", "x").is_success());
    }

    #[test]
    fn response_route_and_module_survive_roundtrip() {
        let mut resp = Response::ok("u", "x");
        resp.meta.route = "/api/demo/echo".into();
        resp.meta.module = "demo".into();
        resp.meta.async_uuid = "listener-1".into();
        let back = Response::from_message(&resp.to_message(MessageType::AsyncResponse));
        assert_eq!(back.meta.route, "/api/demo/echo");
        assert_eq!(back.meta.module, "demo");
        assert_eq!(back.meta.async_uuid, "listener-1");
    }

    #[test]
    fn router_exact_and_grouped_paths() {
        let mut r = Router::new();
        r.add("/ping", |_req| Response::ok("", "pong"));
        r.add_grouped("/api/demo", "/echo", |req| {
            Response::ok(&req.meta.msg_uuid, req.content.clone())
        });

        assert!(r.resolve("/ping").is_some());
        assert!(r.resolve("/api/demo/echo").is_some());
        assert!(r.resolve("/api/demo").is_none(), "分组前缀本身不是路由");
        assert!(r.resolve("/api/demo/missing").is_none());
        assert_eq!(r.len(), 2);
    }

    #[test]
    fn router_handler_receives_content_and_uuid() {
        let mut r = Router::new();
        r.add("/echo", |req| {
            Response::ok(&req.meta.msg_uuid, req.content.clone())
        });
        let req = Request::new("/echo").with_content(b"payload".to_vec());
        let handler = r.resolve("/echo").unwrap();
        let resp = handler(&req);
        assert!(resp.is_success());
        assert_eq!(resp.meta.msg_uuid, req.meta.msg_uuid);
        assert_eq!(resp.content, b"payload");
    }

    #[test]
    fn request_encodes_only_non_empty_fields() {
        let req = Request::new("/r");
        let meta = req.meta.to_metadata();
        assert_eq!(meta.get_str("route"), Some("/r"));
        assert!(meta.get("module").is_none(), "空字段不该写进元数据");
        assert!(meta.get("timeout").is_none());
    }

    #[test]
    fn prepared_for_send_fills_timestamp_and_default_timeout() {
        let req = Request::new("/r");
        assert!(req.meta.timestamp.is_empty());
        let sent = req.prepared_for_send();
        assert_eq!(sent.meta.timestamp.len(), 24);
        assert_eq!(sent.meta.timeout, tyke_common::DEFAULT_TIMEOUT_MS);

        let mut custom = Request::new("/r");
        custom.meta.timeout = 250;
        assert_eq!(
            custom.prepared_for_send().meta.timeout,
            250,
            "显式值不得被覆盖"
        );
    }
}
