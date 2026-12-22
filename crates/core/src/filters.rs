//! 过滤器链（洋葱模型的最简实现）：请求前置、响应后置。
//!
//! 与 C++ `RequestFilter` / `ResponseFilter`、Go `core/filter_interfaces.go` 同语义：
//!
//! - 请求方向：按注册顺序执行；任一过滤器可以**拒绝**（短路，处理器不再执行）；
//! - 响应方向：按注册的**逆序**执行（洋葱模型），只允许修改响应。
//!
//! 为什么不传 `next()` 回调：C++/Go 用 `next()` 是为了支持"在 handler 前后各做一半"
//! 的写法；本实现用两个独立的 trait 达到同样效果，且不需要把控制流交给过滤器
//! （Rust 里回调链会把生命周期搅复杂，收益不匹配）。

use std::sync::Arc;

use tyke_common::StatusCode;

use crate::{Request, Response};

/// 请求过滤器的裁决。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// 放行到下一个过滤器 / 处理器。
    Continue,
    /// 拒绝：立即返回该状态码，处理器不执行。
    Reject(StatusCode, String),
}

/// 请求前置过滤器。
pub trait RequestFilter: Send + Sync {
    fn on_request(&self, request: &mut Request) -> Verdict;
}

/// 响应后置过滤器。
pub trait ResponseFilter: Send + Sync {
    fn on_response(&self, response: &mut Response);
}

/// 一条过滤器链。
#[derive(Default, Clone)]
pub struct Filters {
    requests: Vec<Arc<dyn RequestFilter>>,
    responses: Vec<Arc<dyn ResponseFilter>>,
}

impl std::fmt::Debug for Filters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Filters")
            .field("requests", &self.requests.len())
            .field("responses", &self.responses.len())
            .finish()
    }
}

impl Filters {
    pub fn new() -> Self {
        Self::default()
    }

    /// 追加一个请求过滤器（按注册顺序执行）。
    pub fn push_request(&mut self, filter: impl RequestFilter + 'static) -> &mut Self {
        self.requests.push(Arc::new(filter));
        self
    }

    /// 追加一个响应过滤器（按注册**逆序**执行）。
    pub fn push_response(&mut self, filter: impl ResponseFilter + 'static) -> &mut Self {
        self.responses.push(Arc::new(filter));
        self
    }

    /// 依次执行请求过滤器；返回第一个拒绝的裁决。
    pub fn run_request(&self, request: &mut Request) -> Verdict {
        for filter in &self.requests {
            match filter.on_request(request) {
                Verdict::Continue => {}
                reject => return reject,
            }
        }
        Verdict::Continue
    }

    /// 逆序执行响应过滤器。
    pub fn run_response(&self, response: &mut Response) {
        for filter in self.responses.iter().rev() {
            filter.on_response(response);
        }
    }

    pub fn request_filter_count(&self) -> usize {
        self.requests.len()
    }

    pub fn response_filter_count(&self) -> usize {
        self.responses.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    struct InjectTrace;
    impl RequestFilter for InjectTrace {
        fn on_request(&self, request: &mut Request) -> Verdict {
            request.meta.extras.insert("x-trace".into(), "t-1".into());
            Verdict::Continue
        }
    }

    struct RejectSecure;
    impl RequestFilter for RejectSecure {
        fn on_request(&self, request: &mut Request) -> Verdict {
            if request.meta.route.starts_with("/secure") {
                Verdict::Reject(StatusCode::NoPermission, "secure route".into())
            } else {
                Verdict::Continue
            }
        }
    }

    struct TagResponse(&'static str);
    impl ResponseFilter for TagResponse {
        fn on_response(&self, response: &mut Response) {
            response.meta.extras.insert("tag".into(), self.0.into());
        }
    }

    #[test]
    fn request_filters_run_in_order_and_mutate() {
        let mut filters = Filters::new();
        filters.push_request(InjectTrace);
        let mut req = Request::new("/api/demo/echo");
        assert_eq!(filters.run_request(&mut req), Verdict::Continue);
        assert_eq!(
            req.meta.extras.get("x-trace").and_then(Value::as_str),
            Some("t-1")
        );
    }

    #[test]
    fn rejecting_filter_short_circuits() {
        let mut filters = Filters::new();
        filters.push_request(InjectTrace);
        filters.push_request(RejectSecure);

        let mut ok = Request::new("/api/demo/echo");
        assert_eq!(filters.run_request(&mut ok), Verdict::Continue);

        let mut denied = Request::new("/secure/x");
        match filters.run_request(&mut denied) {
            Verdict::Reject(status, reason) => {
                assert_eq!(status, StatusCode::NoPermission);
                assert_eq!(reason, "secure route");
            }
            other => panic!("期望 Reject，实际 {other:?}"),
        }
    }

    #[test]
    fn response_filters_run_in_reverse_registration_order() {
        let mut filters = Filters::new();
        filters.push_response(TagResponse("first"));
        filters.push_response(TagResponse("second"));
        let mut resp = Response::ok("u-1", "x");
        filters.run_response(&mut resp);
        // 逆序执行 → 最后执行的是 "first"，因此它的值覆盖前者
        assert_eq!(
            resp.meta.extras.get("tag").and_then(Value::as_str),
            Some("first")
        );
        assert_eq!(filters.request_filter_count(), 0);
        assert_eq!(filters.response_filter_count(), 2);
    }
}
