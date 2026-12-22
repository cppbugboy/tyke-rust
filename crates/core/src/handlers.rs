//! 客户端侧的消息消费：事件处理器、响应路由、异步响应存根。
//!
//! listener 模型下，一个进程既是服务端（处理 1–4 类请求），也是客户端（消费
//! 别的进程投递到本监听名的 6/7/8 类响应与 12 类事件）。本模块是后一半：
//!
//! - **事件**：topic 专属处理器优先、全局处理器兜底（C++ `EventHandlerFor` /
//!   Go `EventHandlerFor`），两者都没有就丢弃；
//! - **响应路由**：按 route 精确匹配的处理器，消费 6 类（`AsyncResponse`）——
//!   即 jí发即弃的异步请求的回包；7/8 类只走存根表（C++ `ResponseHandler` /
//!   Go `ResponseHandler` 的分派方式）；
//! - **存根表**：Future / callback 按 `msg_uuid` 配对（见 [`StubRegistry`]）。

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tyke_common::MessageType;

use crate::stub::{StubRegistry, deliver};
use crate::timer::TimerService;
use crate::{CoreError, Response};

/// 事件处理器：`(topic, event)`。
pub type EventHandler = Arc<dyn Fn(&str, &Response) + Send + Sync>;

/// 响应处理器（只接收响应本身，路由已在查表时确定）。
pub type ResponseHandler = Arc<dyn Fn(&Response) + Send + Sync>;

/// 响应路由表：完整 route → 处理器（与请求侧 `Router` 一样支持分组注册）。
#[derive(Default)]
pub struct ResponseRouter {
    routes: Vec<(String, ResponseHandler)>,
}

impl ResponseRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(
        &mut self,
        route: impl Into<String>,
        handler: impl Fn(&Response) + Send + Sync + 'static,
    ) {
        self.routes.push((route.into(), Arc::new(handler)));
    }

    /// 注册一个分组：`prefix` + `suffix`（例如 `/api/demo` + `/echo`）。
    pub fn add_grouped(
        &mut self,
        prefix: &str,
        suffix: impl AsRef<str>,
        handler: impl Fn(&Response) + Send + Sync + 'static,
    ) {
        let path = format!("{}{}", prefix.trim_end_matches('/'), suffix.as_ref());
        self.add(path, handler);
    }

    pub fn resolve(&self, route: &str) -> Option<ResponseHandler> {
        self.routes
            .iter()
            .find(|(r, _)| r == route)
            .map(|(_, h)| h.clone())
    }

    pub fn len(&self) -> usize {
        self.routes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }
}

/// 一个监听服务持有的客户端侧处理器集合（运行期可改，跨线程共享）。
pub struct ClientHandlers {
    event_global: RwLock<Option<EventHandler>>,
    event_topics: RwLock<HashMap<String, EventHandler>>,
    response_router: RwLock<ResponseRouter>,
    stubs: StubRegistry,
}

impl Default for ClientHandlers {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ClientHandlers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let topics = self.event_topics.read().map(|m| m.len()).unwrap_or(0);
        let routes = self.response_router.read().map(|r| r.len()).unwrap_or(0);
        f.debug_struct("ClientHandlers")
            .field("topics", &topics)
            .field("response_routes", &routes)
            .field("stubs", &self.stubs.pending())
            .finish()
    }
}

impl ClientHandlers {
    /// 不带定时器的处理器集合（存根只有 `ResponseFuture::get` 自身的兜底超时）。
    pub fn new() -> Self {
        Self {
            event_global: RwLock::new(None),
            event_topics: RwLock::new(HashMap::new()),
            response_router: RwLock::new(ResponseRouter::new()),
            stubs: StubRegistry::new(),
        }
    }

    /// 带定时器的处理器集合：存根到点收到 `CoreError::Timeout`。
    pub fn with_timer(timer: Arc<TimerService>) -> Self {
        Self {
            event_global: RwLock::new(None),
            event_topics: RwLock::new(HashMap::new()),
            response_router: RwLock::new(ResponseRouter::new()),
            stubs: StubRegistry::with_timer(timer),
        }
    }

    // ---- 事件处理器 ----

    /// 设置全局事件处理器（所有 topic 的兜底）。
    pub fn set_event_handler(&self, handler: impl Fn(&str, &Response) + Send + Sync + 'static) {
        if let Ok(mut slot) = self.event_global.write() {
            *slot = Some(Arc::new(handler));
        }
    }

    pub fn clear_event_handler(&self) {
        if let Ok(mut slot) = self.event_global.write() {
            *slot = None;
        }
    }

    /// 注册 topic 专属处理器；空 topic 直接忽略（与 C++/Go 一致）。
    pub fn subscribe_event(
        &self,
        topic: &str,
        handler: impl Fn(&str, &Response) + Send + Sync + 'static,
    ) {
        if topic.is_empty() {
            return;
        }
        if let Ok(mut map) = self.event_topics.write() {
            map.insert(topic.to_owned(), Arc::new(handler));
        }
    }

    pub fn unsubscribe_event(&self, topic: &str) {
        if let Ok(mut map) = self.event_topics.write() {
            map.remove(topic);
        }
    }

    /// topic 专属优先、全局兜底。
    pub fn event_handler_for(&self, topic: &str) -> Option<EventHandler> {
        let topic_handler = self
            .event_topics
            .read()
            .ok()
            .and_then(|map| map.get(topic).cloned());
        topic_handler.or_else(|| self.event_global.read().ok().and_then(|slot| slot.clone()))
    }

    // ---- 响应路由 ----

    pub fn add_response_route(
        &self,
        route: impl Into<String>,
        handler: impl Fn(&Response) + Send + Sync + 'static,
    ) {
        if let Ok(mut router) = self.response_router.write() {
            router.add(route, handler);
        }
    }

    pub fn add_response_group(
        &self,
        prefix: &str,
        suffix: impl AsRef<str>,
        handler: impl Fn(&Response) + Send + Sync + 'static,
    ) {
        if let Ok(mut router) = self.response_router.write() {
            router.add_grouped(prefix, suffix, handler);
        }
    }

    pub fn response_handler_for(&self, route: &str) -> Option<ResponseHandler> {
        self.response_router
            .read()
            .ok()
            .and_then(|r| r.resolve(route))
    }

    // ---- 入站消费 ----

    /// 消费一条事件（12 类）：topic 专属 → 全局 → 丢弃。
    pub fn handle_event(&self, event: &Response) -> bool {
        match self.event_handler_for(&event.meta.topic) {
            Some(handler) => {
                handler(&event.meta.topic, event);
                true
            }
            None => false,
        }
    }

    /// 消费一条入站响应（5–8 类），返回是否有人接手。
    ///
    /// 与 C++/Go 的分派一致：6 类先查响应路由，查不到再交给存根；7/8 类只交给
    /// 存根（`call_callback` / `call_future` 的配对）；5 类不会出现在监听服务上
    /// （同步响应沿请求方自己的连回传），收到即丢弃。
    pub fn handle_response(&self, msg_type: MessageType, response: Response) -> bool {
        match msg_type {
            MessageType::AsyncResponse => {
                if let Some(handler) = self.response_handler_for(&response.meta.route) {
                    handler(&response);
                    return true;
                }
                self.deliver_stub(response)
            }
            MessageType::AsyncResponseCallback | MessageType::AsyncResponseFuture => {
                self.deliver_stub(response)
            }
            _ => false,
        }
    }

    fn deliver_stub(&self, response: Response) -> bool {
        if response.meta.msg_uuid.is_empty() {
            return false;
        }
        match self.stubs.take(&response.meta.msg_uuid) {
            Some(entry) => {
                deliver(entry, Ok(response));
                true
            }
            None => false,
        }
    }

    // ---- 存根 ----

    pub fn stubs(&self) -> &StubRegistry {
        &self.stubs
    }

    /// 监听服务停止：所有在飞存根收到 `error`，避免等待方永久阻塞。
    #[cfg_attr(not(any(target_os = "linux", target_os = "windows")), allow(dead_code))]
    pub(crate) fn fail_all(&self, error: CoreError) -> usize {
        self.stubs.fail_all(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_handler_wins_over_global_and_empty_topic_is_ignored() {
        let handlers = ClientHandlers::new();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));

        let seen_global = seen.clone();
        handlers.set_event_handler(move |topic, _| {
            seen_global.lock().unwrap().push(format!("global:{topic}"));
        });
        let seen_topic = seen.clone();
        handlers.subscribe_event("/a", move |topic, _| {
            seen_topic.lock().unwrap().push(format!("topic:{topic}"));
        });
        handlers.subscribe_event("", |_, _| panic!("空 topic 必须被忽略"));

        let mut event = Response::default();
        event.meta.topic = "/a".into();
        assert!(handlers.handle_event(&event), "topic 专属应命中");
        handlers.unsubscribe_event("/a");
        assert!(handlers.handle_event(&event), "退掉专属后应回落到全局");

        assert_eq!(*seen.lock().unwrap(), vec!["topic:/a", "global:/a"]);

        handlers.clear_event_handler();
        assert!(!handlers.handle_event(&event), "没有处理器时丢弃");
    }

    #[test]
    fn response_router_matches_exact_and_grouped_paths() {
        let handlers = ClientHandlers::new();
        handlers.add_response_route("/exact", |_| {});
        handlers.add_response_group("/api/demo", "/echo", |_| {});
        assert!(handlers.response_handler_for("/exact").is_some());
        assert!(handlers.response_handler_for("/api/demo/echo").is_some());
        assert!(handlers.response_handler_for("/api/demo").is_none());
        assert!(handlers.response_handler_for("/nope").is_none());
    }

    #[test]
    fn async_response_prefers_router_then_stub() {
        let handlers = ClientHandlers::new();
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_in_handler = hits.clone();
        handlers.add_response_route("/r", move |_| {
            hits_in_handler.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        });

        let mut routed = Response::ok("u-router", "x");
        routed.meta.route = "/r".into();
        assert!(handlers.handle_response(MessageType::AsyncResponse, routed));
        assert_eq!(hits.load(std::sync::atomic::Ordering::Relaxed), 1);

        // 没有 stubs 时 unmatched 6 类响应被丢弃
        let mut orphan = Response::ok("u-orphan", "y");
        orphan.meta.route = "/other".into();
        assert!(!handlers.handle_response(MessageType::AsyncResponse, orphan));
    }

    #[test]
    fn callback_and_future_types_never_use_the_response_router() {
        let handlers = ClientHandlers::new();
        handlers.add_response_route("/r", |_| panic!("7/8 类响应不应进响应路由"));
        for msg_type in [
            MessageType::AsyncResponseCallback,
            MessageType::AsyncResponseFuture,
        ] {
            let mut response = Response::ok("u-1", "x");
            response.meta.route = "/r".into();
            assert!(
                !handlers.handle_response(msg_type, response),
                "没有存根时应丢弃"
            );
        }
    }

    #[test]
    fn sync_response_is_not_consumed_by_a_listener() {
        let handlers = ClientHandlers::new();
        assert!(!handlers.handle_response(MessageType::SyncResponse, Response::ok("u", "x")));
    }
}
