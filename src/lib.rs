//! Flowhawk SDK for Rust: the OpenTelemetry SDK plus business-flow tagging and remote-controlled collection; the Rust
//! twin of `@flowhawk/sdk-node`, `flowhawk-sdk` (Python) and the Go SDK. First thing in `main`:
//!
//! ```no_run
//! let flowhawk = flowhawk::init(flowhawk::Options { service: "orders".into(), ..Default::default() }).unwrap();
//! // ... run the app; incoming requests get a span with flowhawk::http::ServerSpan ...
//! flowhawk.shutdown();
//! ```
//!
//! Every option has an environment default (`FLOWHAWK_API_KEY`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `FLOWHAWK_CONTROL_URL`,
//! ...). Spans are matched to the flows and steps you define in Flowhawk, tagged with `business.flow` and
//! `business.step`, and kept or dropped per flow by the tail sampler; step metrics count every request.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use opentelemetry::propagation::TextMapCompositePropagator;
use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer as _};
use opentelemetry::{global, Context, KeyValue};
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::resource::{EnvResourceDetector, TelemetryResourceDetector};
use opentelemetry_sdk::trace::{BatchSpanProcessor, Sampler, SdkTracerProvider};
use opentelemetry_sdk::Resource;

pub mod config;
mod control;
mod errors;
pub mod http;
pub mod llm;
pub mod logs;
pub mod matching;
pub mod metrics;
#[cfg(feature = "tracing")]
pub mod tracing_bridge;
#[cfg(feature = "tracing")]
pub use tracing_bridge::{record_status, request_span, set_sqlx_database};
mod request;
mod runtime;
mod sentry;
mod sqlcomment;
mod tagging;
mod tail;

#[cfg(test)]
mod tests;

pub use config::{current, RemoteConfig, DEFAULT_REDACT_ATTRIBUTES};
pub use control::SDK_ID;
pub use matching::FlowStep;
pub use request::{record_error, set_customer, ATTR_CUSTOMER};
pub use sentry::{parse_sentry_trace, SentryTrace};
pub use sqlcomment::{set_sql_comments, sql_comment, tag_sql, tag_sql_in};
pub use tagging::{current_flow, flow_of, BusinessBaggage, ATTR_ENTRY, ATTR_FLOW, ATTR_STEP};
pub use tail::trace_hash;

/// Fine buckets so the platform's p95 from `business.step.duration` is close to the true one (same as the other SDKs).
pub const STEP_BUCKETS: &[f64] = &[
    2.0, 5.0, 10.0, 15.0, 25.0, 40.0, 60.0, 80.0, 100.0, 150.0, 200.0, 300.0, 400.0, 500.0, 750.0,
    1000.0, 1500.0, 2000.0, 3000.0, 4000.0, 5000.0, 7500.0, 10000.0, 20000.0, 30000.0, 60000.0,
    120000.0, 300000.0, 600000.0, 1800000.0, 3600000.0, 7200000.0, 14400000.0, 43200000.0,
    86400000.0,
];

/// Options for `init`. Every field has an environment default.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Default `OTEL_SERVICE_NAME` or `unknown_service`.
    pub service: String,
    /// Default `FLOWHAWK_SERVICE_VERSION` or 0.0.0.
    pub version: String,
    /// Default `FLOWHAWK_ENVIRONMENT` or development.
    pub environment: String,
    /// The OTLP HTTP base URL; default `OTEL_EXPORTER_OTLP_ENDPOINT` or http://localhost:4318.
    pub endpoint: String,
    /// The control plane base URL; default `FLOWHAWK_CONTROL_URL` or http://localhost:4000.
    pub control_url: String,
    /// The workspace ingest key, sent as the bearer token on OTLP exports and `/v1/opamp`; default `FLOWHAWK_API_KEY`.
    /// Not needed in local dev mode.
    pub api_key: String,
    /// Turns off the SQL comment tags `tag_sql` adds (also `FLOWHAWK_SQL_COMMENTS=off`).
    pub no_sql_comments: bool,
    /// Leaves the panic hook alone; by default a panic is also sent as a FATAL log, so it shows in Issues.
    pub no_panic_hook: bool,
}

/// Init failed: an exporter could not be built.
#[derive(Debug)]
pub struct InitError(pub String);

impl std::fmt::Display for InitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "flowhawk init: {}", self.0)
    }
}

impl std::error::Error for InitError {}

fn env_or(v: &str, key: &str, def: &str) -> String {
    if !v.is_empty() {
        return v.to_string();
    }
    match std::env::var(key) {
        Ok(e) if !e.is_empty() => e,
        _ => def.to_string(),
    }
}

fn host_name() -> Option<String> {
    for v in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(h) = std::env::var(v) {
            if !h.is_empty() {
                return Some(h);
            }
        }
    }
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .or_else(|_| std::fs::read_to_string("/etc/hostname"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Running telemetry; `shutdown` flushes and stops it (also on drop).
pub struct Flowhawk {
    tp: SdkTracerProvider,
    mp: SdkMeterProvider,
    lp: SdkLoggerProvider,
    control: Option<control::ControlHandle>,
    _runtime: Vec<Box<dyn std::any::Any + Send + Sync>>,
    done: Mutex<bool>,
}

impl std::fmt::Debug for Flowhawk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Flowhawk")
    }
}

impl Flowhawk {
    /// Flushes and stops telemetry. Safe to call more than once.
    pub fn shutdown(&self) {
        let mut done = self.done.lock().unwrap_or_else(|e| e.into_inner());
        if *done {
            return;
        }
        *done = true;
        if let Some(c) = &self.control {
            c.stop();
        }
        let _ = self.tp.shutdown();
        let _ = self.mp.shutdown();
        logs::set_logger_provider(None);
        let _ = self.lp.shutdown();
    }

    /// The `tracing` layer: spans become OpenTelemetry spans (flow-tagged and tail-sampled like the rest) and events
    /// become logs. `tracing_subscriber::registry().with(flowhawk.tracing_layer()).init()`.
    #[cfg(feature = "tracing")]
    pub fn tracing_layer<S>(&self) -> impl tracing_subscriber::Layer<S>
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        tracing_bridge::layer_for(&self.tp)
    }

    /// Exports what is buffered now (a short-lived job before it exits).
    pub fn flush(&self) {
        let _ = self.tp.force_flush();
        let _ = self.mp.force_flush();
        let _ = self.lp.force_flush();
    }
}

impl Drop for Flowhawk {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub(crate) fn step_instruments(meter: &opentelemetry::metrics::Meter) -> tagging::StepInstruments {
    tagging::StepInstruments {
        duration: meter
            .f64_histogram("business.step.duration")
            .with_unit("ms")
            .with_description("Duration of business step entries")
            .with_boundaries(STEP_BUCKETS.to_vec())
            .build(),
        requests: meter
            .u64_counter("business.step.requests")
            .with_description("Business step entries")
            .build(),
        // A step entry that continued a flow from another service or a queue: the time since the flow's first step started.
        elapsed: meter
            .f64_histogram("business.flow.elapsed")
            .with_unit("ms")
            .with_description("Time from a flow's start to the end of a later step")
            .with_boundaries(STEP_BUCKETS.to_vec())
            .build(),
    }
}

/// The propagators every Flowhawk SDK uses: `sentry-trace` first, so a `traceparent` sent too wins (mobile apps send
/// `sentry-trace`), then W3C trace context, then baggage that carries the flow.
pub fn propagator() -> TextMapCompositePropagator {
    TextMapCompositePropagator::new(vec![
        Box::new(SentryTrace::new()),
        Box::new(TraceContextPropagator::new()),
        Box::new(BusinessBaggage::new()),
    ])
}

/// Starts tracing, metrics, logs and remote control, and sets the global OpenTelemetry providers and propagator. Call
/// it once, first thing in `main`, and keep the returned value alive; dropping it flushes and stops everything.
pub fn init(o: Options) -> Result<Flowhawk, InitError> {
    let service = env_or(&o.service, "OTEL_SERVICE_NAME", "unknown_service");
    let version = env_or(&o.version, "FLOWHAWK_SERVICE_VERSION", "0.0.0");
    let environment = env_or(&o.environment, "FLOWHAWK_ENVIRONMENT", "development");
    let endpoint = env_or(
        &o.endpoint,
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "http://localhost:4318",
    )
    .trim_end_matches('/')
    .to_string();
    let api_key = env_or(&o.api_key, "FLOWHAWK_API_KEY", "");
    set_sql_comments(
        !o.no_sql_comments && std::env::var("FLOWHAWK_SQL_COMMENTS").map_or(true, |v| v != "off"),
        &service,
    );
    let allow_insecure =
        std::env::var("FLOWHAWK_ALLOW_INSECURE_CONTROL_URL").is_ok_and(|v| v == "true");
    if let Some(why) = control::plain_http_key_warning(&endpoint, &api_key, allow_insecure) {
        eprintln!("[flowhawk-sdk] {why}");
    }
    let mut headers = HashMap::new();
    if !api_key.is_empty() {
        headers.insert("Authorization".to_string(), format!("Bearer {api_key}"));
    }

    // host.name as the other SDKs set it; OTEL_RESOURCE_ATTRIBUTES still wins.
    let mut attrs = vec![
        KeyValue::new("service.name", service.clone()),
        KeyValue::new("service.version", version.clone()),
        KeyValue::new("deployment.environment", environment),
    ];
    if let Some(h) = host_name() {
        attrs.push(KeyValue::new("host.name", h));
    }
    let res = Resource::builder_empty()
        .with_attributes(attrs)
        .with_detector(Box::new(TelemetryResourceDetector))
        .with_detector(Box::new(EnvResourceDetector::new()))
        .build();

    let err = |e: opentelemetry_otlp::ExporterBuildError| InitError(e.to_string());
    let span_exp = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(format!("{endpoint}/v1/traces"))
        .with_headers(headers.clone())
        .build()
        .map_err(err)?;
    // Delta for counters and histograms: each export carries only its interval, so the platform's rollups can sum rows.
    let metric_exp = opentelemetry_otlp::MetricExporter::builder()
        .with_http()
        .with_endpoint(format!("{endpoint}/v1/metrics"))
        .with_headers(headers.clone())
        .with_temporality(Temporality::LowMemory)
        .build()
        .map_err(err)?;
    let log_exp = opentelemetry_otlp::LogExporter::builder()
        .with_http()
        .with_endpoint(format!("{endpoint}/v1/logs"))
        .with_headers(headers)
        .build()
        .map_err(err)?;

    let mp = SdkMeterProvider::builder()
        .with_resource(res.clone())
        .with_reader(
            PeriodicReader::builder(metric_exp)
                .with_interval(Duration::from_secs(15))
                .build(),
        )
        .build();
    let instruments = step_instruments(&opentelemetry::metrics::MeterProvider::meter(
        &mp,
        "flowhawk-sdk",
    ));
    let tp = SdkTracerProvider::builder()
        .with_resource(res.clone())
        // Record every request, even when the caller didn't sample it; the tail sampler decides what is kept.
        .with_sampler(Sampler::AlwaysOn)
        // Tagging runs first so the tail decision sees business.flow.
        .with_span_processor(tagging::FlowTagger::new(&service, Some(instruments)))
        .with_span_processor(tail::TailSampler::new(
            Box::new(BatchSpanProcessor::builder(span_exp).build()),
            None,
            true,
        ))
        .build();
    let lp = SdkLoggerProvider::builder()
        .with_resource(res)
        .with_batch_exporter(log_exp)
        .build();

    global::set_tracer_provider(tp.clone());
    global::set_meter_provider(mp.clone());
    global::set_text_map_propagator(propagator());
    logs::set_logger_provider(Some(&lp));
    if !o.no_panic_hook {
        errors::install_panic_hook();
    }
    let runtime = runtime::start_runtime_metrics(
        &opentelemetry::metrics::MeterProvider::meter(&mp, "flowhawk-runtime"),
        &service,
    );
    let control_url = env_or(
        &o.control_url,
        "FLOWHAWK_CONTROL_URL",
        "http://localhost:4000",
    );
    let control = control::ControlClient::new(&control_url, &service, &version, &api_key).start();
    Ok(Flowhawk {
        tp,
        mp,
        lp,
        control,
        _runtime: runtime,
        done: Mutex::new(false),
    })
}

fn step_context(flow: &str, step: &str) -> Context {
    // A new root span; baggage (and with it a flow the job continues) is kept.
    let parent = Context::new().with_baggage_of(&Context::current());
    let tracer = global::tracer("flowhawk-sdk");
    let span = tracer
        .span_builder(step.to_string())
        .with_kind(SpanKind::Internal)
        .with_attributes(vec![
            KeyValue::new(ATTR_FLOW, flow.to_string()),
            KeyValue::new(ATTR_STEP, step.to_string()),
            KeyValue::new(ATTR_ENTRY, "true"),
        ])
        .start_with_context(&tracer, &parent);
    parent.with_span(span)
}

trait WithBaggageOf {
    fn with_baggage_of(&self, other: &Context) -> Context;
}

impl WithBaggageOf for Context {
    fn with_baggage_of(&self, other: &Context) -> Context {
        use opentelemetry::baggage::BaggageExt;
        let kvs: Vec<KeyValue> = other
            .baggage()
            .iter()
            .map(|(k, (v, _))| KeyValue::new(k.clone(), v.as_str().to_string()))
            .collect();
        if kvs.is_empty() {
            self.clone()
        } else {
            self.with_baggage(kvs)
        }
    }
}

fn end_step<T, E: std::fmt::Display>(cx: &Context, r: &Result<T, E>) {
    let span = cx.span();
    if let Err(e) = r {
        span.add_event(
            "exception",
            vec![KeyValue::new("exception.message", e.to_string())],
        );
        span.set_status(Status::error(e.to_string()));
    }
    span.end();
}

/// Runs a background job (queue consumer, cron) as a business step entry: a new root span with `business.*` set. An
/// error returned by `f` marks the span as an error and is returned.
pub fn with_step<T, E: std::fmt::Display>(
    flow: &str,
    step: &str,
    f: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let cx = step_context(flow, step);
    let r = {
        let _g = cx.clone().attach();
        f()
    };
    end_step(&cx, &r);
    r
}

/// `with_step` for async work: the future runs with the step's span as its context.
pub async fn with_step_async<
    T,
    E: std::fmt::Display,
    F: std::future::Future<Output = Result<T, E>>,
>(
    flow: &str,
    step: &str,
    f: F,
) -> Result<T, E> {
    use opentelemetry::context::FutureExt;
    let cx = step_context(flow, step);
    let r = f.with_context(cx.clone()).await;
    end_step(&cx, &r);
    r
}
