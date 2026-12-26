//! tyke 的**业务层** crate。
//!
//! ## 职责边界（与 C++ `tyke/core`、Go `core` 对齐）
//!
//! - 只处理**语义**：请求/响应的元数据字段、路由匹配、状态码、回包类型；
//! - 不知道 socket、帧、分片（那是 `tyke-transport` 与 `tyke-protocol` 的事）；
//! - 因此主体逻辑可以被单测完全覆盖（协议层构造字节，不碰 OS）。
//!
//! ## listener 模型（异步响应怎么回来）
//!
//! 与 C++/Go 相同：请求元数据里的 `async_uuid` 是**调用方自己的监听服务名**。
//! 服务端处理 2/3/4 类请求后，到点/完成时**拨号到 `@tyke_<async_uuid>`** 写回
//! 6/7/8 类响应。因此：
//!
//! ```text
//! 想收异步响应 → 先在本进程起一个 Server（哪怕路由为空），
//!                用 server.async_client(target) 发请求，
//!                用 server.handlers() 注册响应处理器。
//! ```
//!
//! 同步请求（1 类）不受影响：响应沿发起请求的那条连接原路返回。
//!
//! ## 元数据字段（PROTOCOL.md 是权威）
//!
//! 请求元数据：`module` / `route` / `msg_uuid` / `async_uuid` / `content_type`
//! / `timeout` / `timestamp`；响应元数据：`status` / `reason` /
//! `msg_uuid` / `async_uuid` / `content_type` / `route` / `module`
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
pub mod stub;
pub mod time;
pub mod timer;

#[cfg(any(target_os = "linux", target_os = "windows"))]
pub(crate) mod delivery;

pub use filters::{Filters, RequestFilter, ResponseFilter, Verdict};
pub use handlers::{ClientHandlers, ResponseRouter};
pub use metrics::{Metrics, MetricsSnapshot};
#[cfg(any(target_os = "linux", target_os = "windows"))]
pub use stub::AsyncClient;
pub use stub::{ResponseFuture, StubRegistry};
pub use timer::{FakeClock, TimerHandle, TimerService};

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use tyke_common::{MAX_CONTENT_LEN, MessageType, StatusCode};
use tyke_protocol::{Message, Metadata, ProtocolError};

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
    /// 异步响应用：对端（C++/Go）的响应路由按 route 分派，必须带回请求的 route。
    pub route: String,
    pub module: String,
    pub timestamp: String,
    pub extras: BTreeMap<String, Value>,
}

/// 9 个保留键的并集（PROTOCOL.md §6.1）：请求与响应的 `extras` 都不能保存
/// 这些键，重新编码时也不能让 `extras` 覆盖已知字段。
const RESERVED_META_KEYS: &[&str] = &[
    "module",
    "route",
    "msg_uuid",
    "async_uuid",
    "content_type",
    "timeout",
    "timestamp",
    "status",
    "reason",
];

macro_rules! get_str {
    ($m:expr, $key:expr) => {
        $m.get_str($key).unwrap_or_default().to_owned()
    };
}

/// 把未知键收集进 `extras`（**保留 JSON 原值**：数字仍是数字、对象仍是对象，
/// 不做字符串化——否则对端收到的是被改型的元数据）。
fn collect_extras(m: &Metadata, extras: &mut BTreeMap<String, Value>) {
    for (k, v) in m.iter() {
        if RESERVED_META_KEYS.contains(&k.as_str()) {
            continue;
        }
        extras.insert(k.clone(), v.clone());
    }
}

/// 已知字段严格读取：缺失取默认，`null`/类型不符/越界报错（PROTOCOL.md §6.1）。
fn strict_known_str(m: &Metadata, key: &str) -> Result<String, ProtocolError> {
    match m.get(key) {
        None => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(ProtocolError::MetadataValueOutOfDomain {
            detail: format!("known field \"{key}\" must be a JSON string"),
        }),
    }
}

fn strict_known_uint64(m: &Metadata, key: &str) -> Result<u64, ProtocolError> {
    match m.get(key) {
        None => Ok(0),
        Some(Value::Number(n)) => {
            let raw = n.as_str();
            if raw.is_empty() || raw.bytes().any(|b| matches!(b, b'.' | b'e' | b'E')) {
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"{key}\" must be a JSON integer, got {raw}"),
                });
            }
            if raw.starts_with('-') {
                // JSON 整数字面量 "-0" 的数值为 0，属于非负整数；其余负号 token 拒绝。
                if raw == "-0" {
                    return Ok(0);
                }
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"{key}\" must be a non-negative integer"),
                });
            }
            raw.parse::<u64>()
                .map_err(|_| ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"{key}\" out of range for uint64: {raw}"),
                })
        }
        Some(_) => Err(ProtocolError::MetadataValueOutOfDomain {
            detail: format!("known field \"{key}\" must be a JSON integer"),
        }),
    }
}

fn strict_known_status(m: &Metadata) -> Result<u32, ProtocolError> {
    match m.get("status") {
        None => Ok(0),
        Some(Value::Number(n)) => {
            let raw = n.as_str();
            if raw.is_empty() || raw.bytes().any(|b| matches!(b, b'.' | b'e' | b'E')) {
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"status\" must be a JSON integer, got {raw}"),
                });
            }
            let v = raw
                .parse::<i128>()
                .map_err(|_| ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"status\" out of range [0, 4294967295]: {raw}"),
                })?;
            if !(0..=u32::MAX as i128).contains(&v) {
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"status\" out of range [0, 4294967295]: {raw}"),
                });
            }
            Ok(v as u32)
        }
        Some(_) => Err(ProtocolError::MetadataValueOutOfDomain {
            detail: "known field \"status\" must be a JSON integer".to_owned(),
        }),
    }
}

impl RequestMeta {
    /// 严格从元数据构造：已知字段类型/范围不符报错；请求元数据里的
    /// `status`/`reason` 不进入 `extras`，也不保留。
    pub fn try_from_metadata(m: &Metadata) -> Result<Self, ProtocolError> {
        let mut out = Self {
            module: strict_known_str(m, "module")?,
            route: strict_known_str(m, "route")?,
            msg_uuid: strict_known_str(m, "msg_uuid")?,
            async_uuid: strict_known_str(m, "async_uuid")?,
            content_type: strict_known_str(m, "content_type")?,
            timestamp: strict_known_str(m, "timestamp")?,
            timeout: strict_known_uint64(m, "timeout")?,
            extras: BTreeMap::new(),
        };
        collect_extras(m, &mut out.extras);
        Ok(out)
    }

    fn from_metadata(m: &Metadata) -> Self {
        Self::try_from_metadata(m).unwrap_or_else(|_| {
            // 容错路径（只用于已通过 Message::decode 校验的元数据之外的旧调用）：
            // 已知字段只取类型正确者，未知键仍原样保留。
            let mut out = Self {
                module: get_str!(m, "module"),
                route: get_str!(m, "route"),
                msg_uuid: get_str!(m, "msg_uuid"),
                async_uuid: get_str!(m, "async_uuid"),
                content_type: get_str!(m, "content_type"),
                timestamp: get_str!(m, "timestamp"),
                timeout: m.get_u64("timeout").unwrap_or(0),
                extras: BTreeMap::new(),
            };
            collect_extras(m, &mut out.extras);
            out
        })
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
        if self.timeout != 0 {
            m.insert_u64("timeout", self.timeout);
        }
        if !self.timestamp.is_empty() {
            m.insert_str("timestamp", self.timestamp.clone());
        }
        for (k, v) in &self.extras {
            if RESERVED_META_KEYS.contains(&k.as_str()) || m.get(k).is_some() {
                continue;
            }
            m.insert_value(k, v.clone());
        }
        m
    }
}

impl ResponseMeta {
    /// 严格从元数据构造：已知字段类型/范围不符报错。
    pub fn try_from_metadata(m: &Metadata) -> Result<Self, ProtocolError> {
        let mut out = Self {
            status: strict_known_status(m)?,
            reason: strict_known_str(m, "reason")?,
            msg_uuid: strict_known_str(m, "msg_uuid")?,
            async_uuid: strict_known_str(m, "async_uuid")?,
            content_type: strict_known_str(m, "content_type")?,
            route: strict_known_str(m, "route")?,
            module: strict_known_str(m, "module")?,
            timestamp: strict_known_str(m, "timestamp")?,
            timeout: strict_known_uint64(m, "timeout")?,
            extras: BTreeMap::new(),
        };
        collect_extras(m, &mut out.extras);
        Ok(out)
    }

    fn from_metadata(m: &Metadata) -> Self {
        Self::try_from_metadata(m).unwrap_or_else(|_| {
            let mut out = Self {
                status: m.get_u64("status").unwrap_or(0) as u32,
                reason: get_str!(m, "reason"),
                msg_uuid: get_str!(m, "msg_uuid"),
                async_uuid: get_str!(m, "async_uuid"),
                content_type: get_str!(m, "content_type"),
                route: get_str!(m, "route"),
                module: get_str!(m, "module"),
                timestamp: get_str!(m, "timestamp"),
                timeout: m.get_u64("timeout").unwrap_or(0),
                extras: BTreeMap::new(),
            };
            collect_extras(m, &mut out.extras);
            out
        })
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
            if RESERVED_META_KEYS.contains(&k.as_str()) || m.get(k).is_some() {
                continue;
            }
            m.insert_value(k, v.clone());
        }
        m
    }
}

// ---------------------------------------------------------------------------
// 请求 / 响应
// ---------------------------------------------------------------------------

/// 一次请求。
///
/// 除 `meta` / `content` 外带有两个私有字段，用来区分**隐式关联 ID**（`Request::new`
/// 自动生成、或调用方清空）与**显式关联 ID**（调用方改写 `meta.msg_uuid`），并记录
/// 自动 ID 已被发送过几次：
///
/// - 同步 `Client::call` 等原样使用 `meta.msg_uuid`（`Request::new` 生成的 ID 即本次
///   请求 ID，保持既有行为）；
/// - 异步 [`AsyncClient`] 的隐式 ID 具有"每次发送"语义：首次发送使用 `Request::new`
///   分配的 ID，同一 `Request` 再次发送（并发或顺序复用）会分配新的 `msg_uuid`；
///   调用方改写的显式 ID 原样使用，重复注册返回 [`CoreError::Duplicate`]。
///
/// 这两个私有字段不参与 `Debug` / `PartialEq`，对协议字节没有任何影响。
#[derive(Clone, Default)]
pub struct Request {
    pub meta: RequestMeta,
    pub content: Vec<u8>,
    /// `Request::new` 当时分配的自动 ID；调用方改写 `meta.msg_uuid` 后即视为显式。
    auto_uuid: Option<String>,
    /// 自动 ID 已被异步发送的次数（`Arc` 让 `Clone` 共享同一计数，避免克隆后重复）。
    auto_sends: Arc<AtomicU64>,
}

impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Request")
            .field("meta", &self.meta)
            .field("content", &self.content)
            .finish()
    }
}

impl PartialEq for Request {
    fn eq(&self, other: &Self) -> bool {
        self.meta == other.meta && self.content == other.content
    }
}

impl Eq for Request {}

/// 一次响应。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Response {
    pub meta: ResponseMeta,
    pub content: Vec<u8>,
}

impl Request {
    /// 新建请求（自动生成 `msg_uuid`，与 C++/Go 一致：每个请求唯一）。
    pub fn new(route: impl Into<String>) -> Self {
        let uuid = next_uuid();
        Self {
            meta: RequestMeta {
                route: route.into(),
                msg_uuid: uuid.clone(),
                ..Default::default()
            },
            content: Vec::new(),
            auto_uuid: Some(uuid),
            auto_sends: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 调用方是否显式指定了 `msg_uuid`（非空且不是 `Request::new` 自动生成的值）。
    pub fn has_explicit_uuid(&self) -> bool {
        !self.meta.msg_uuid.is_empty()
            && self.auto_uuid.as_deref() != Some(self.meta.msg_uuid.as_str())
    }

    /// 为一次异步发送解析关联 ID，返回 `(实际发送的 msg_uuid, 是否显式)`。
    ///
    /// 隐式 ID 的语义是"每次发送"：`Request::new` 的自动 ID 只在首次发送时使用，
    /// 之后同一 `Request`（含其克隆）的每次发送都会生成新 ID；`meta.msg_uuid` 为空
    /// 时同样每次发送都生成新 ID。显式 ID 原样返回。
    pub(crate) fn resolve_async_send_uuid(&self) -> (String, bool) {
        if self.meta.msg_uuid.is_empty() {
            return (next_uuid(), false);
        }
        if self.auto_uuid.as_deref() == Some(self.meta.msg_uuid.as_str()) {
            let previous = self.auto_sends.fetch_add(1, Ordering::Relaxed);
            if previous == 0 {
                return (self.meta.msg_uuid.clone(), false);
            }
            return (next_uuid(), false);
        }
        (self.meta.msg_uuid.clone(), true)
    }

    /// 设置显式 `msg_uuid`（链式）。
    pub fn with_msg_uuid(mut self, uuid: impl Into<String>) -> Self {
        self.meta.msg_uuid = uuid.into();
        self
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

    /// 从逻辑消息严格解码（已知字段类型/范围不符时报错）。
    pub fn try_from_message(msg: &Message) -> Result<Self, ProtocolError> {
        Ok(Self {
            meta: RequestMeta::try_from_metadata(&msg.metadata)?,
            content: msg.content.clone(),
            auto_uuid: None,
            auto_sends: Arc::new(AtomicU64::new(0)),
        })
    }

    /// 从逻辑消息解码（服务端/接收侧使用；带上的 `msg_uuid` 视为显式）。
    pub fn from_message(msg: &Message) -> Self {
        Self {
            meta: RequestMeta::from_metadata(&msg.metadata),
            content: msg.content.clone(),
            auto_uuid: None,
            auto_sends: Arc::new(AtomicU64::new(0)),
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

    /// 从逻辑消息严格解码（已知字段类型/范围不符时报错）。
    pub fn try_from_message(msg: &Message) -> Result<Self, ProtocolError> {
        Ok(Self {
            meta: ResponseMeta::try_from_metadata(&msg.metadata)?,
            content: msg.content.clone(),
        })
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
        is_known_content_type,
    };
    use tyke_protocol::{ClientFrameConsumer, MessageOutcome, ProtocolError, ServerFrameConsumer};
    use tyke_transport::os::{ClientStream, ServerHandle, ServerOptions};

    use crate::delivery;
    use crate::handlers::ClientHandlers;
    use crate::timer::TimerService;
    use crate::{RequestMeta, time};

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

        /// 同 [`Client::call`]，但由调用方指定请求方向的消息类型。
        ///
        /// 只有 1–4 类请求会沿本连接收到回包；对响应方向类型使用会一直等到超时。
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
            let bytes = request.to_message(msg_type).encode().map_err(|e| {
                CoreError::from_transport(tyke_transport::TransportError::Protocol(e))
            })?;
            self.stream
                .write_message(&bytes)
                .map(|_frames| ())
                .map_err(CoreError::from_transport)?;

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
                                    return Err(CoreError::from_transport(
                                        tyke_transport::TransportError::Protocol(error),
                                    ));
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
                    Err(e) => return Err(CoreError::from_transport(e)),
                }
            }
        }

        /// 直接写一帧（自定义消息类型用）。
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

        /// 以指定类型发送一条**不等回包**的消息（2/3/4 类等）。
        pub fn send_typed(
            &mut self,
            request: &Request,
            msg_type: MessageType,
        ) -> Result<(), CoreError> {
            let request = request.prepared_for_send();
            let bytes = request.to_message(msg_type).encode().map_err(|e| {
                CoreError::from_transport(tyke_transport::TransportError::Protocol(e))
            })?;
            self.stream
                .write_message(&bytes)
                .map(|_frames| ())
                .map_err(CoreError::from_transport)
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
            let wire_type = if raw.len() >= PROTOCOL_HEADER_SIZE {
                u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]])
            } else {
                0
            };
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
                    MessageType::None => {
                        // 未定义消息类型：帧/分片/批量边界已由传输与协议层负责，
                        // 这里消费整条并留下诊断。
                        eprintln!(
                            "tyke: unknown message type {wire_type} rejected and discarded (no reply)"
                        );
                    }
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
            // timeout_handle 在本次处理结束时取消：处理器先完成就不会把定时任务
            // 和 Arc<Core> 留到超时点之后。
            let replied = Arc::new(AtomicBool::new(false));
            let timeout_ms = if request.meta.timeout == 0 {
                DEFAULT_TIMEOUT_MS
            } else {
                request.meta.timeout
            };
            let timeout_handle = {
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
                    })
            };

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
            timeout_handle.cancel();
            if response.meta.msg_uuid.is_empty() {
                response.meta.msg_uuid = request.meta.msg_uuid.clone();
            }
            if replied.swap(true, AtomicOrdering::AcqRel) {
                return; // 已经超时回包，本次结果丢弃
            }
            self.deliver_reply(client_id, reply_type, &request.meta, response);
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

    /// 服务端：把传输层的原始消息派发到过滤器 → 路由 / 客户端处理器，
    /// 并把结果按请求方向回包（同步原路、异步拨号）。
    pub struct Server {
        core: Arc<Core>,
        handle: Arc<ServerHandle>,
    }

    impl Server {
        /// 启动服务端（只有路由，没有过滤器）。
        pub fn start(
            name: &str,
            router: Router,
            options: ServerOptions,
        ) -> Result<Self, CoreError> {
            Self::with_features(name, router, Filters::new(), options)
        }

        /// 启动服务端（路由 + 过滤器链）。
        pub fn with_features(
            name: &str,
            router: Router,
            filters: Filters,
            options: ServerOptions,
        ) -> Result<Self, CoreError> {
            let handlers = Arc::new(ClientHandlers::new());
            let timer = handlers.stubs().timer();
            let core = Arc::new(Core {
                name: name.to_owned(),
                router: Arc::new(router),
                filters: Arc::new(filters),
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
                .map_err(CoreError::from_transport)?,
            );
            *core.handle.lock().unwrap() = Some(handle.clone());
            Ok(Self { core, handle })
        }

        /// 本服务端的监听名（写进异步请求的 `async_uuid`）。
        pub fn name(&self) -> &str {
            &self.core.name
        }

        /// 客户端侧处理器（响应路由、存根表）。
        pub fn handlers(&self) -> &Arc<ClientHandlers> {
            &self.core.handlers
        }

        /// 以本监听器为异步响应地址的客户端，向 `target` 发 2/3/4 类请求。
        pub fn async_client(&self, target: &str) -> AsyncClient {
            AsyncClient::new(target, &self.core.name, self.core.handlers.stubs().clone())
        }

        /// 过滤器链（诊断用）。
        pub fn filters(&self) -> &Filters {
            &self.core.filters
        }

        /// 当前指标快照（连接数 / 请求与拒绝计数）。
        pub fn metrics(&self) -> MetricsSnapshot {
            self.core
                .metrics
                .snapshot(self.handle.connected_count())
        }

        /// 底层传输句柄（连接数、对端身份等）。
        pub fn handle(&self) -> &Arc<ServerHandle> {
            &self.handle
        }

        /// 服务端级容量预算快照（待派发 + 待写的用量、高水位与拒绝计数）。
        pub fn budget_snapshot(&self) -> tyke_transport::budget::ServerBudgetSnapshot {
            self.handle.budget_snapshot()
        }

        /// 把某条连接标记为跨连接预算的例外（逃生路径：跳过服务端/进程预算，
        /// 仍受每连接限额约束）。返回 `false` 表示连接不存在。
        pub fn set_connection_exempt(&self, id: ClientId, exempt: bool) -> bool {
            self.handle.set_connection_exempt(id, exempt)
        }

        /// 关闭监听服务：
        ///
        /// 1. 置传输层停止位（不再接受新连接/派发新消息，幂等）；
        /// 2. 关闭存根表（与注册同一把锁线性化：并发注册要么先成功并被这里以
        ///    `PeerClosed` 唤醒，要么直接看到关闭而失败），所有在飞等待方立即
        ///    收到 `PeerClosed`，并取消各自定时任务；
        /// 3. 停止定时器并清空其余待执行任务。
        ///
        /// 重复调用是幂等的；停止后 `async_client(..)` 得到的客户端所有发送都会
        /// 立即返回 `PeerClosed`。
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

/// 容量预算 API 透传：服务端级快照在 [`Server::budget_snapshot`]，
/// 进程级预算与快照见 [`tyke_transport::budget`]（`set_process_budget` /
/// `process_budget_snapshot`；默认 `0` = 不限）。
pub use tyke_transport::budget;

// ---------------------------------------------------------------------------
// 错误
// ---------------------------------------------------------------------------

/// 业务层错误。
///
/// 协议/传输封装层保留机器可读分类（`code()` 与 C++ `InternalErrorCode`、
/// Go `TransportErrorCode` 数值一致）：例如消息超限是
/// `TransportError::MessageTooLarge`，版本不兼容是 `VersionMismatch`。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreError {
    Connect(String),
    Io(String),
    Protocol {
        code: tyke_common::TransportError,
        message: String,
    },
    /// 调用方参数错误（例如没有监听器却发异步请求）。
    InvalidArgument(String),
    /// 显式 `msg_uuid` 已有在飞存根；请求未发送，原等待方保持不变。
    Duplicate(String),
    Timeout,
    PeerClosed,
}

impl CoreError {
    /// 机器可读的错误分类（与 Go `common.BoolResult.Code` / C++ `Status::code()` 同一套数值）。
    pub fn code(&self) -> tyke_common::TransportError {
        use tyke_common::TransportError as Code;
        match self {
            Self::Connect(_) => Code::ConnectFailed,
            Self::Io(_) => Code::WriteFailed,
            Self::Protocol { code, .. } => *code,
            Self::InvalidArgument(_) | Self::Duplicate(_) => Code::InvalidArgument,
            Self::Timeout => Code::Timeout,
            Self::PeerClosed => Code::PeerClosed,
        }
    }

    /// 从传输层错误构造，保留其机器可读分类。
    pub fn from_transport(err: tyke_transport::TransportError) -> Self {
        use tyke_transport::TransportError as T;
        match err {
            T::PeerClosed => Self::PeerClosed,
            T::Io(e) => {
                if e.kind() == std::io::ErrorKind::InvalidInput {
                    Self::InvalidArgument(e.to_string())
                } else {
                    Self::Io(e.to_string())
                }
            }
            T::Protocol(e) => {
                let code = tyke_transport::TransportError::Protocol(e.clone()).code();
                Self::Protocol {
                    code,
                    message: e.to_string(),
                }
            }
            T::ProtocolViolation(msg) => Self::Protocol {
                code: tyke_common::TransportError::ProtocolError,
                message: msg,
            },
            T::ProtocolCode(code, msg) => Self::Protocol { code, message: msg },
        }
    }
}

impl std::fmt::Display for CoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(e) => write!(f, "连接失败：{e}"),
            Self::Io(e) => write!(f, "I/O 失败：{e}"),
            Self::Protocol { message, .. } => write!(f, "协议错误：{message}"),
            Self::InvalidArgument(e) => write!(f, "参数错误：{e}"),
            Self::Duplicate(id) => write!(f, "关联 ID 已有在飞请求：{id}"),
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
    fn unknown_type_custom_header_is_preserved() {
        let mut bytes = vec![0u8; 28];
        bytes[0..4].copy_from_slice(b"TYKE");
        bytes[4..8].copy_from_slice(&99u32.to_le_bytes());
        bytes[8] = 1;
        let meta = br#"{"route":"/legacy","msg_uuid":"u-legacy","x-id":"r9","x":7}"#;
        bytes[20..24].copy_from_slice(&(meta.len() as u32).to_le_bytes());
        bytes.extend_from_slice(meta);
        let message = match Message::decode(&bytes) {
            tyke_protocol::MessageOutcome::Ok { message, .. } => message,
            other => panic!("期望 Ok，实际 {other:?}"),
        };
        let req = Request::from_message(&message);
        assert_eq!(
            req.meta.extras.get("x-id"),
            Some(&Value::String("r9".into())),
            "未知类型消息中的自定义 header 必须原样保留"
        );
        let reencoded = req.to_message(MessageType::SyncRequest);
        assert_eq!(reencoded.metadata.get_str("x-id"), Some("r9"));
        assert_eq!(reencoded.metadata.get_u64("x"), Some(7));
    }

    #[test]
    fn request_status_and_reason_never_leak_into_extras_or_headers() {
        let mut bytes = vec![0u8; 28];
        bytes[0..4].copy_from_slice(b"TYKE");
        bytes[4..8].copy_from_slice(&1u32.to_le_bytes());
        bytes[8] = 1;
        let meta = br#"{"module":"m","status":7,"reason":"x","k":"v"}"#;
        bytes[20..24].copy_from_slice(&(meta.len() as u32).to_le_bytes());
        bytes.extend_from_slice(meta);
        let message = match Message::decode(&bytes) {
            tyke_protocol::MessageOutcome::Ok { message, .. } => message,
            other => panic!("期望 Ok，实际 {other:?}"),
        };
        let req = Request::from_message(&message);
        assert_eq!(req.meta.extras.len(), 1, "{:?}", req.meta.extras);
        assert_eq!(req.meta.extras.get("k").and_then(Value::as_str), Some("v"));
        let re = req.to_message(MessageType::SyncRequest);
        assert!(re.metadata.get("status").is_none());
        assert!(re.metadata.get("reason").is_none());
        assert_eq!(re.metadata.get_str("module"), Some("m"));
    }

    #[test]
    fn extras_cannot_override_reserved_keys_on_encode() {
        let mut req = Request::new("/r");
        req.meta.module = "real".into();
        req.meta.extras.insert("module".into(), "fake".into());
        req.meta.extras.insert("status".into(), Value::from(9));
        req.meta.extras.insert("reason".into(), "r".into());
        let m = req.to_message(MessageType::SyncRequest);
        assert_eq!(m.metadata.get_str("module"), Some("real"));
        assert!(m.metadata.get("status").is_none());
        assert!(m.metadata.get("reason").is_none());

        let mut resp = Response::ok("u", "x");
        resp.meta.reason = "ok".into();
        resp.meta.extras.insert("status".into(), Value::from(999));
        resp.meta.extras.insert("reason".into(), "fake".into());
        resp.meta.extras.insert("module".into(), "m".into());
        let m = resp.to_message(MessageType::SyncResponse);
        assert_eq!(
            m.metadata.get_u64("status"),
            Some(StatusCode::Success as u64)
        );
        assert_eq!(m.metadata.get_str("reason"), Some("ok"));
        assert!(
            m.metadata.get("module").is_none(),
            "保留键不能从 extras 写出"
        );
    }

    #[test]
    fn strict_metadata_construction_rejects_wrong_types() {
        let bad = |raw: &'static [u8]| Metadata::decode(raw).unwrap();
        assert!(RequestMeta::try_from_metadata(&bad(br#"{"module":null}"#)).is_err());
        assert!(RequestMeta::try_from_metadata(&bad(br#"{"timeout":-1}"#)).is_err());
        assert!(RequestMeta::try_from_metadata(&bad(br#"{"timeout":1.0}"#)).is_err());
        assert!(ResponseMeta::try_from_metadata(&bad(br#"{"status":4294967296}"#)).is_err());
        assert!(ResponseMeta::try_from_metadata(&bad(br#"{"reason":123}"#)).is_err());
        // 缺失取默认
        let meta = RequestMeta::try_from_metadata(&bad(b"{}")).unwrap();
        assert_eq!(meta.timeout, 0);
        assert_eq!(meta.module, "");
        // JSON 整数字面量 -0 的数值为 0（§6.1/§6.3）：按 0 接受
        assert_eq!(
            RequestMeta::try_from_metadata(&bad(br#"{"timeout":-0}"#))
                .unwrap()
                .timeout,
            0
        );
        assert_eq!(
            ResponseMeta::try_from_metadata(&bad(br#"{"status":-0}"#))
                .unwrap()
                .status,
            0
        );
        // 嵌套未知键原样保留
        let mut req = Request::new("/r");
        req.meta
            .extras
            .insert("obj".into(), serde_json::json!({"a":[1,null,"",{"b":[]}]}));
        let msg = req.to_message(MessageType::SyncRequest);
        let back = Request::try_from_message(&msg).unwrap();
        assert_eq!(back.meta.extras, req.meta.extras);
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
