//! Continues traces started by Sentry's SDKs (the mobile SDKs, or a web app on `@sentry/browser`), which send
//! `sentry-trace: <trace id>-<span id>[-<sampled>]` instead of W3C `traceparent`. The trace ids are the same 32-hex ids
//! the server stores for Sentry events, so the phone's transaction and this service's spans join.

use std::sync::OnceLock;

use opentelemetry::propagation::{
    text_map_propagator::FieldIter, Extractor, Injector, TextMapPropagator,
};
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry::Context;
use regex::Regex;

/// The trace and span id of a `sentry-trace` header, `None` when it isn't one (pinned by
/// `packages/schema/sentry-trace-vectors.json` in every SDK).
pub fn parse_sentry_trace(header: &str) -> Option<(TraceId, SpanId)> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new("^([0-9a-f]{32})-([0-9a-f]{16})(?:-([01]))?$").unwrap());
    let h = header.trim().to_lowercase();
    let c = re.captures(&h)?;
    let tid = TraceId::from_hex(&c[1]).ok()?;
    let sid = SpanId::from_hex(&c[2]).ok()?;
    if tid == TraceId::INVALID || sid == SpanId::INVALID {
        return None;
    }
    Some((tid, sid))
}

/// Extracts `sentry-trace` as the remote parent. List it before the W3C trace context propagator so a `traceparent`
/// sent too wins. The parent always counts as sampled: Flowhawk's sampling decides what is kept, not the app's
/// `tracesSampleRate`. It injects nothing (outgoing calls carry `traceparent`).
#[derive(Debug, Default)]
pub struct SentryTrace {
    fields: Vec<String>,
}

impl SentryTrace {
    pub fn new() -> Self {
        Self::default()
    }
}

impl TextMapPropagator for SentryTrace {
    fn inject_context(&self, _cx: &Context, _injector: &mut dyn Injector) {}

    fn extract_with_context(&self, cx: &Context, extractor: &dyn Extractor) -> Context {
        match extractor.get("sentry-trace").and_then(parse_sentry_trace) {
            Some((tid, sid)) => cx.with_remote_span_context(SpanContext::new(
                tid,
                sid,
                TraceFlags::SAMPLED,
                true,
                TraceState::default(),
            )),
            None => cx.clone(),
        }
    }

    fn fields(&self) -> FieldIter<'_> {
        FieldIter::new(&self.fields)
    }
}
