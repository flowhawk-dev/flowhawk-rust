//! HTTP spans for any server or client built on the `http` crate (axum, hyper, actix-web through its `http` types,
//! reqwest): a server span per incoming request, so it can be matched to a business step, and a client span per
//! outgoing request that carries the flow to the next service.
//!
//! ```no_run
//! # fn handle(req: http::Request<()>) {
//! let span = flowhawk::http::ServerSpan::start(req.method().as_str(), req.uri(), req.headers());
//! // ... handle the request inside span.context() ...
//! span.end(200);
//! # }
//! ```

use std::borrow::Cow;

use http::{HeaderMap, Uri};
use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer as _};
use opentelemetry::{global, Context, KeyValue};
use opentelemetry_http::{HeaderExtractor, HeaderInjector};

/// The context the caller sent in the headers (`traceparent`, `sentry-trace`, baggage with the flow).
pub fn extract(headers: &HeaderMap) -> Context {
    global::get_text_map_propagator(|p| p.extract(&HeaderExtractor(headers)))
}

/// Writes the context into outgoing headers (`traceparent` and baggage with the flow).
pub fn inject(cx: &Context, headers: &mut HeaderMap) {
    global::get_text_map_propagator(|p| p.inject_context(cx, &mut HeaderInjector(headers)));
}

fn status_attrs(span: &opentelemetry::trace::SpanRef<'_>, status: u16, server: bool) {
    span.set_attribute(KeyValue::new("http.response.status_code", status as i64));
    if status >= 500 || (!server && status >= 400) {
        span.set_status(Status::error(format!("HTTP {status}")));
    }
}

/// The span of one incoming request. Ends when dropped if `end` was not called.
#[derive(Debug)]
pub struct ServerSpan {
    cx: Context,
    ended: bool,
}

impl ServerSpan {
    /// Starts a server span named after the method, continuing the caller's trace and flow from the headers.
    pub fn start(method: &str, uri: &Uri, headers: &HeaderMap) -> ServerSpan {
        let parent = extract(headers);
        let mut attrs = vec![
            KeyValue::new("http.request.method", method.to_uppercase()),
            KeyValue::new("url.path", uri.path().to_string()),
        ];
        if let Some(q) = uri.query() {
            attrs.push(KeyValue::new("url.query", q.to_string()));
        }
        if let Some(s) = uri.scheme_str() {
            attrs.push(KeyValue::new("url.scheme", s.to_string()));
        }
        if let Some(ua) = headers
            .get(http::header::USER_AGENT)
            .and_then(|v| v.to_str().ok())
        {
            attrs.push(KeyValue::new("user_agent.original", ua.to_string()));
        }
        let tracer = global::tracer("flowhawk-sdk");
        let span = tracer
            .span_builder(Cow::Owned(method.to_uppercase()))
            .with_kind(SpanKind::Server)
            .with_attributes(attrs)
            .start_with_context(&tracer, &parent);
        ServerSpan {
            cx: parent.with_span(span),
            ended: false,
        }
    }

    /// The context that carries the span: run the handler in it (`cx.attach()`, or `FutureExt::with_context`).
    pub fn context(&self) -> &Context {
        &self.cx
    }

    /// Names the matched route (`/orders/{id}`) on the span.
    pub fn set_route(&self, route: &str) {
        let span = self.cx.span();
        span.set_attribute(KeyValue::new("http.route", route.to_string()));
    }

    /// Ends the span with the response status; 5xx marks it as an error.
    pub fn end(mut self, status: u16) {
        let span = self.cx.span();
        status_attrs(&span, status, true);
        span.end();
        self.ended = true;
    }
}

impl Drop for ServerSpan {
    fn drop(&mut self) {
        if !self.ended {
            self.cx.span().end();
        }
    }
}

/// The span of one outgoing request. Ends when dropped if `end` was not called.
#[derive(Debug)]
pub struct ClientSpan {
    cx: Context,
    ended: bool,
}

impl ClientSpan {
    /// Starts a client span in the current context and writes `traceparent` and the flow into the request headers.
    pub fn start(method: &str, url: &Uri, headers: &mut HeaderMap) -> ClientSpan {
        Self::start_in(&Context::current(), method, url, headers)
    }

    /// `start` with an explicit parent context.
    pub fn start_in(
        parent: &Context,
        method: &str,
        url: &Uri,
        headers: &mut HeaderMap,
    ) -> ClientSpan {
        let mut attrs = vec![
            KeyValue::new("http.request.method", method.to_uppercase()),
            KeyValue::new("url.full", url.to_string()),
        ];
        if let Some(h) = url.host() {
            attrs.push(KeyValue::new("server.address", h.to_string()));
        }
        let tracer = global::tracer("flowhawk-sdk");
        let span = tracer
            .span_builder(Cow::Owned(method.to_uppercase()))
            .with_kind(SpanKind::Client)
            .with_attributes(attrs)
            .start_with_context(&tracer, parent);
        let cx = parent.with_span(span);
        inject(&cx, headers);
        ClientSpan { cx, ended: false }
    }

    pub fn context(&self) -> &Context {
        &self.cx
    }

    /// Ends the span with the response status; 4xx and 5xx mark it as an error.
    pub fn end(mut self, status: u16) {
        let span = self.cx.span();
        status_attrs(&span, status, false);
        span.end();
        self.ended = true;
    }

    /// Ends the span with a transport error.
    pub fn fail(mut self, err: &dyn std::error::Error) {
        let span = self.cx.span();
        span.record_error(err);
        span.set_status(Status::error(err.to_string()));
        span.end();
        self.ended = true;
    }
}

impl Drop for ClientSpan {
    fn drop(&mut self) {
        if !self.ended {
            self.cx.span().end();
        }
    }
}
