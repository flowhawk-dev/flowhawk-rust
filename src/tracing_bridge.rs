//! The `tracing` bridge (feature `tracing`, on by default). Most Rust services describe their work with `tracing`:
//! `#[instrument]`, axum and tower-http's `TraceLayer`, sqlx, reqwest-middleware, tonic. Add the layer once and
//! their spans become OpenTelemetry spans (tagged with the flow, sampled by the flow's policy) and their events
//! become logs (with the flow, the flow's log level and redaction):
//!
//! ```no_run
//! use tracing_subscriber::prelude::*;
//! let flowhawk = flowhawk::init(flowhawk::Options { service: "orders".into(), ..Default::default() }).unwrap();
//! tracing_subscriber::registry().with(flowhawk.tracing_layer()).init();
//! ```
//!
//! A span is matched to a step like any other server span when it carries `otel.kind = "server"`,
//! `http.request.method` and `url.path`; `request_span` makes one for a request (tower-http's `make_span_with`).
//! An event at warn or error with an `error` field (`tracing::error!(error = &e as &dyn std::error::Error, "...")`)
//! gets `exception.*` and the backtrace of the call, so it shows in Issues.

use opentelemetry::logs::AnyValue;
use tracing::field::{Field, Visit};
use tracing::Event;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::{Context as LayerContext, Layer};
use tracing_subscriber::registry::LookupSpan;

use crate::logs::Level;

/// Targets of the SDK's own dependencies, whose events must not feed back into the pipeline.
const OWN_TARGETS: [&str; 6] = ["opentelemetry", "reqwest", "hyper", "h2", "rustls", "ureq"];

/// The OpenTelemetry layer on `tp` followed by the logs layer.
pub(crate) fn layer_for<S>(tp: &opentelemetry_sdk::trace::SdkTracerProvider) -> impl Layer<S>
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    use opentelemetry::trace::TracerProvider as _;
    tracing_opentelemetry::layer()
        .with_tracer(tp.tracer("flowhawk-sdk"))
        // Logged errors reach Issues through the logs, with their stack: one exception per error.
        .with_error_events_to_exceptions(false)
        .and_then(LogsLayer {
            tracer: Some(tp.tracer("sqlx")),
            ..Default::default()
        })
}

/// Events to logs, in the flow of the span they happened in. sqlx's query events become database spans instead.
#[derive(Debug, Default)]
pub struct LogsLayer {
    dispatch: std::sync::OnceLock<tracing::dispatcher::WeakDispatch>,
    tracer: Option<opentelemetry_sdk::trace::SdkTracer>,
}

/// The target of the event sqlx sends when a query finishes (with `summary`, `db.statement`, `rows_affected`,
/// `rows_returned` and `elapsed_secs`). sqlx has no spans of its own for queries.
const SQLX_TARGET: &str = "sqlx::query";

fn sqlx_database() -> &'static std::sync::RwLock<(String, Option<String>)> {
    static D: std::sync::OnceLock<std::sync::RwLock<(String, Option<String>)>> =
        std::sync::OnceLock::new();
    D.get_or_init(|| std::sync::RwLock::new(("other_sql".into(), None)))
}

/// Names the database sqlx talks to, for its query spans (`db.system.name`, and `db.namespace` when given):
/// `flowhawk::set_sqlx_database("postgresql", Some("shop"))`. sqlx's events don't say which database they are for;
/// without this the spans say `other_sql`.
pub fn set_sqlx_database(system: &str, namespace: Option<&str>) {
    *sqlx_database().write().unwrap_or_else(|e| e.into_inner()) =
        (system.to_string(), namespace.map(str::to_string));
}

fn take(attrs: &mut Vec<(String, AnyValue)>, key: &str) -> Option<AnyValue> {
    let i = attrs.iter().position(|(k, _)| k == key)?;
    Some(attrs.remove(i).1)
}

fn any_str(v: Option<AnyValue>) -> String {
    match v {
        Some(AnyValue::String(s)) => s.as_str().to_string(),
        _ => String::new(),
    }
}

/// A database client span for a finished sqlx query, ending now and starting `elapsed_secs` ago, as a child of the
/// span the query ran in.
fn sqlx_span(
    tracer: &opentelemetry_sdk::trace::SdkTracer,
    cx: &opentelemetry::Context,
    mut attrs: Vec<(String, AnyValue)>,
) {
    use opentelemetry::trace::{Span as _, SpanKind, Tracer as _};
    use opentelemetry::KeyValue;
    let summary = any_str(take(&mut attrs, "summary"));
    let full = any_str(take(&mut attrs, "db.statement"));
    // sqlx sends the full text only when the summary (the first four words) cut it short.
    let statement = if full.trim().is_empty() {
        summary.clone()
    } else {
        full.trim().to_string()
    };
    let elapsed = match take(&mut attrs, "elapsed_secs") {
        Some(AnyValue::Double(d)) if d.is_finite() && d >= 0.0 => d,
        _ => 0.0,
    };
    let operation = statement
        .split_whitespace()
        .next()
        .unwrap_or("query")
        .to_uppercase();
    let (system, namespace) = sqlx_database()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let mut kv = vec![
        KeyValue::new("db.system.name", system),
        KeyValue::new("db.operation.name", operation.clone()),
        KeyValue::new("db.query.text", statement),
        KeyValue::new(
            "db.query.summary",
            summary.trim_end_matches(" …").to_string(),
        ),
    ];
    if let Some(ns) = namespace {
        kv.push(KeyValue::new("db.namespace", ns));
    }
    for key in ["rows_affected", "rows_returned"] {
        if let Some(AnyValue::Int(n)) = take(&mut attrs, key) {
            kv.push(KeyValue::new(format!("db.response.{key}"), n));
        }
    }
    let end = std::time::SystemTime::now();
    let start = end
        .checked_sub(std::time::Duration::from_secs_f64(elapsed))
        .unwrap_or(end);
    let mut span = tracer
        .span_builder(operation)
        .with_kind(SpanKind::Client)
        .with_start_time(start)
        .with_attributes(kv)
        .start_with_context(tracer, cx);
    span.end_with_timestamp(end);
}

#[derive(Default)]
struct Fields {
    message: String,
    attrs: Vec<(String, AnyValue)>,
    error: Option<(String, String)>,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        } else {
            self.attrs
                .push((field.name().to_string(), AnyValue::from(value.to_string())));
        }
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.attrs
            .push((field.name().to_string(), AnyValue::from(value)));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.attrs
            .push((field.name().to_string(), AnyValue::from(value as i64)));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.attrs
            .push((field.name().to_string(), AnyValue::from(value)));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.attrs
            .push((field.name().to_string(), AnyValue::from(value)));
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        let mut message = value.to_string();
        let mut src = value.source();
        while let Some(s) = src {
            message.push_str("\nCaused by: ");
            message.push_str(&s.to_string());
            src = s.source();
        }
        if self.error.is_none() {
            self.error = Some(("Error".to_string(), message.clone()));
        }
        self.attrs
            .push((field.name().to_string(), AnyValue::from(message)));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        } else {
            self.attrs.push((
                field.name().to_string(),
                AnyValue::from(format!("{value:?}")),
            ));
        }
    }
}

fn level_of(l: &tracing::Level) -> Level {
    match *l {
        tracing::Level::ERROR => Level::Error,
        tracing::Level::WARN => Level::Warn,
        tracing::Level::INFO => Level::Info,
        tracing::Level::DEBUG => Level::Debug,
        _ => Level::Trace,
    }
}

impl<S> Layer<S> for LogsLayer
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_register_dispatch(&self, subscriber: &tracing::Dispatch) {
        let _ = self.dispatch.set(subscriber.downgrade());
    }

    fn on_event(&self, event: &Event<'_>, ctx: LayerContext<'_, S>) {
        let meta = event.metadata();
        let target = meta.target();
        if OWN_TARGETS.iter().any(|t| target.starts_with(t)) {
            return;
        }
        let mut f = Fields::default();
        event.record(&mut f);
        let level = level_of(meta.level());
        let mut attrs = f.attrs;
        if target == SQLX_TARGET {
            if let Some(tracer) = &self.tracer {
                let cx = self.context_of(event, &ctx);
                sqlx_span(tracer, &cx, attrs);
                return;
            }
        }
        if level >= Level::Warn {
            if let Some((ty, message)) = f.error {
                attrs.push(("exception.type".into(), AnyValue::from(ty)));
                attrs.push(("exception.message".into(), AnyValue::from(message)));
                attrs.push((
                    "exception.stacktrace".into(),
                    AnyValue::from(crate::errors::call_stack()),
                ));
            }
        }
        if let (Some(file), Some(line)) = (meta.file(), meta.line()) {
            attrs.push(("code.file.path".into(), AnyValue::from(file.to_string())));
            attrs.push(("code.line.number".into(), AnyValue::from(line as i64)));
        }
        // The OpenTelemetry context of the span the event happened in (starting that span if it hasn't yet), so the
        // record carries its trace and flow. Span::current() can't be used here: the dispatcher is busy with this event.
        let cx = self.context_of(event, &ctx);
        crate::logs::emit_in(&cx, level, target, &f.message, attrs);
    }
}

impl LogsLayer {
    fn context_of<S>(&self, event: &Event<'_>, ctx: &LayerContext<'_, S>) -> opentelemetry::Context
    where
        S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    {
        ctx.event_span(event)
            .and_then(|span| {
                let dispatch = self.dispatch.get()?.upgrade()?;
                tracing_opentelemetry::get_otel_context(&span.id(), &dispatch)
            })
            .unwrap_or_else(opentelemetry::Context::current)
    }
}

/// A server span for an incoming request, for tower-http's `TraceLayer::make_span_with` or your own middleware:
/// named `METHOD route` (or `METHOD` without a route), with `http.request.method`, `url.path` and `http.route`, so it
/// is matched to a business step, continuing the caller's trace and flow. Pass axum's `MatchedPath` as the route when you have it.
pub fn request_span<B>(req: &http::Request<B>, route: Option<&str>) -> tracing::Span {
    let method = req.method().as_str();
    let path = req.uri().path();
    let name = match route {
        Some(r) => format!("{method} {r}"),
        None => method.to_string(),
    };
    let span = tracing::info_span!(
        "request",
        otel.name = %name,
        otel.kind = "server",
        http.request.method = %method,
        url.path = %path,
        http.route = route.unwrap_or(""),
        http.response.status_code = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    );
    // Continue the caller's trace and flow (traceparent, sentry-trace, baggage).
    let _ = span.set_parent(crate::http::extract(req.headers()));
    span
}

/// Records the response status on a `request_span` (tower-http's `on_response`): a 5xx marks the span as an error.
pub fn record_status(span: &tracing::Span, status: u16) {
    span.record("http.response.status_code", status as i64);
    if status >= 500 {
        span.record("otel.status_code", "ERROR");
    }
}
