//! Business-flow tagging: which flow and step every span belongs to. A span inherits `business.flow` and
//! `business.step` from its parent span (same process) or from baggage (another process). A span that inherits nothing
//! and matches a step itself is an entry (`business.entry="true"`), and so is a server request or queue consumer that
//! inherits a flow and matches a later step of it (`handoff_step`: the flow moved on to another service). Entries get
//! the step metrics; an entry that continued a flow also records the time since the flow started
//! (`business.flow.elapsed`). Same rules as the Node, Python and Go SDKs.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::baggage::BaggageExt;
use opentelemetry::metrics::{Counter, Histogram};
use opentelemetry::propagation::{
    text_map_propagator::FieldIter, Extractor, Injector, TextMapPropagator,
};
use opentelemetry::trace::{SpanContext, SpanId, SpanKind, Status, TraceContextExt};
use opentelemetry::{Context, KeyValue, Value};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::propagation::BaggagePropagator;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};

use crate::config::current;
use crate::matching::{
    entry_match, flow_elapsed_ms, handoff_step, match_step, parse_flow_start, step_failed,
    FlowStep, SpanFacts, ATTR_FLOW_START,
};

pub const ATTR_FLOW: &str = "business.flow";
pub const ATTR_STEP: &str = "business.step";
pub const ATTR_ENTRY: &str = "business.entry";

const ENDED_MAX: usize = 10_000;

/// A span's flow and step, when the flow started (epoch ms, 0 if unknown) and whether this span continued it into a
/// new step.
#[derive(Debug, Clone, Default)]
struct SpanFlow {
    fs: FlowStep,
    start: f64,
    handoff: bool,
}

/// The flow of spans still open, and of recently ended ones: code keeps running in a span's context after the span
/// ends, and logs and metrics written there still belong to the flow.
#[derive(Default)]
struct Flows {
    open: HashMap<SpanId, SpanFlow>,
    ended: HashMap<SpanId, SpanFlow>,
    order: VecDeque<SpanId>,
}

fn flows() -> &'static Mutex<Flows> {
    static F: OnceLock<Mutex<Flows>> = OnceLock::new();
    F.get_or_init(|| Mutex::new(Flows::default()))
}

fn flow_of_span(id: SpanId) -> Option<SpanFlow> {
    if id == SpanId::INVALID {
        return None;
    }
    let f = flows().lock().unwrap_or_else(|e| e.into_inner());
    f.open.get(&id).or_else(|| f.ended.get(&id)).cloned()
}

/// The business flow and step of the active span in `cx`.
pub fn flow_of(cx: &Context) -> Option<FlowStep> {
    flow_of_span(cx.span().span_context().span_id()).map(|f| f.fs)
}

/// The business flow and step of the current context's active span.
pub fn current_flow() -> Option<FlowStep> {
    flow_of(&Context::current())
}

pub(crate) fn now_ms() -> f64 {
    ms(SystemTime::now())
}

pub(crate) fn ms(t: SystemTime) -> f64 {
    t.duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos() as f64
        / 1e6
}

fn from_baggage(cx: &Context) -> Option<SpanFlow> {
    let b = cx.baggage();
    let flow = b.get(ATTR_FLOW)?.as_str().to_string();
    let step = b.get(ATTR_STEP)?.as_str().to_string();
    if flow.is_empty() || step.is_empty() {
        return None;
    }
    let start = b
        .get(ATTR_FLOW_START)
        .map_or(0, |v| parse_flow_start(v.as_str(), now_ms() as i64));
    Some(SpanFlow {
        fs: FlowStep { flow, step },
        start: start as f64,
        handoff: false,
    })
}

/// The first non-empty string value among the keys.
pub(crate) fn attr_string(attrs: &[KeyValue], keys: &[&str]) -> String {
    for k in keys {
        for a in attrs {
            if a.key.as_str() == *k {
                if let Value::String(s) = &a.value {
                    if !s.as_str().is_empty() {
                        return s.as_str().to_string();
                    }
                }
            }
        }
    }
    String::new()
}

/// Start-time attributes as strings for `where` matches (strings, numbers and booleans; arrays left out).
pub(crate) fn string_attributes(attrs: &[KeyValue]) -> HashMap<String, String> {
    attrs
        .iter()
        .filter(|a| {
            matches!(
                a.value,
                Value::String(_) | Value::Bool(_) | Value::I64(_) | Value::F64(_)
            )
        })
        .map(|a| (a.key.as_str().to_string(), a.value.as_str().into_owned()))
        .collect()
}

/// The facts for step matching from a span's start-time attributes.
pub(crate) fn span_facts(name: &str, attrs: &[KeyValue], service: &str) -> SpanFacts {
    let mut path = attr_string(attrs, &["url.path", "http.target"]);
    if let Some(i) = path.find('?') {
        path.truncate(i);
    }
    SpanFacts {
        service: service.to_string(),
        method: attr_string(attrs, &["http.request.method", "http.method"]),
        path,
        span_name: name.to_string(),
        queue: attr_string(
            attrs,
            &["messaging.destination.name", "messaging.destination"],
        ),
        attributes: string_attributes(attrs),
    }
}

pub(crate) fn kind_name(k: &SpanKind) -> &'static str {
    match k {
        SpanKind::Server => "server",
        SpanKind::Client => "client",
        SpanKind::Producer => "producer",
        SpanKind::Consumer => "consumer",
        SpanKind::Internal => "internal",
    }
}

// ------------------------------------------------------------ failed by a step's rule

/// Entry spans that ended without an error status but that their step's `failWhen` rules count as failed (a 402, an
/// outcome the app set). The tail decision keeps them as errors and they are exported with an error status, so traces
/// agree with the step metrics. Bounded like the ended spans.
#[derive(Default)]
struct FailedByRule {
    set: HashSet<SpanId>,
    order: VecDeque<SpanId>,
}

fn failed_by_rule() -> &'static Mutex<FailedByRule> {
    static F: OnceLock<Mutex<FailedByRule>> = OnceLock::new();
    F.get_or_init(|| Mutex::new(FailedByRule::default()))
}

fn mark_failed_by_rule(id: SpanId) {
    let mut f = failed_by_rule().lock().unwrap_or_else(|e| e.into_inner());
    if f.set.insert(id) {
        f.order.push_back(id);
    }
    if f.order.len() > ENDED_MAX {
        if let Some(old) = f.order.pop_front() {
            f.set.remove(&old);
        }
    }
}

/// Marked as an error, or failed by its step's rules.
pub(crate) fn span_failed(s: &SpanData) -> bool {
    matches!(s.status, Status::Error { .. })
        || crate::request::error_marked(s.span_context.span_id())
        || failed_by_rule()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set
            .contains(&s.span_context.span_id())
}

// ------------------------------------------------------------ span processor

/// The step metrics recorded for entry spans.
#[derive(Debug, Clone)]
pub(crate) struct StepInstruments {
    pub duration: Histogram<f64>,
    pub requests: Counter<u64>,
    pub elapsed: Histogram<f64>,
}

/// Tags spans with their business flow and step and records the step metrics of entry spans. Register it before the
/// tail sampler so the tail decision sees `business.flow`.
#[derive(Debug)]
pub(crate) struct FlowTagger {
    service: String,
    instruments: Option<StepInstruments>,
}

impl FlowTagger {
    pub(crate) fn new(service: &str, instruments: Option<StepInstruments>) -> Self {
        FlowTagger {
            service: service.to_string(),
            instruments,
        }
    }
}

fn remember(id: SpanId, sf: SpanFlow) {
    flows()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .open
        .insert(id, sf);
}

impl SpanProcessor for FlowTagger {
    fn on_start(&self, span: &mut Span, cx: &Context) {
        use opentelemetry::trace::Span as _;
        let Some(data) = span.exported_data() else {
            return;
        };
        let id = data.span_context.span_id();
        let attrs = &data.attributes;
        let start_ms = ms(data.start_time);
        let has_parent = data.parent_span_id != SpanId::INVALID;
        let mut inherited = None;
        if has_parent && !data.parent_span_is_remote {
            inherited = flow_of_span(data.parent_span_id);
        }
        if inherited.is_none() {
            inherited = from_baggage(cx);
        }
        let (flow, step) = (
            attr_string(attrs, &[ATTR_FLOW]),
            attr_string(attrs, &[ATTR_STEP]),
        );
        if !flow.is_empty() && !step.is_empty() {
            // Set explicitly (with_step): already an entry. It continues the flow it runs in when that is the same flow.
            let mut sf = SpanFlow {
                fs: FlowStep { flow, step },
                start: start_ms,
                handoff: false,
            };
            if let Some(i) = &inherited {
                if i.fs.flow == sf.fs.flow && i.fs.step != sf.fs.step && i.start > 0.0 {
                    sf.start = i.start;
                    sf.handoff = true;
                }
            }
            remember(id, sf);
            crate::request::remember_request(data.span_context.trace_id(), id, true, true);
            return;
        }
        // Matching needs the business map; until a config arrives nothing is matched.
        let c = current();
        let kind = kind_name(&data.span_kind);
        let mut entry = false;
        let found = match (inherited, &c) {
            (Some(i), c) => {
                let moved = c.as_ref().and_then(|c| {
                    handoff_step(
                        &c.map,
                        &i.fs,
                        kind,
                        &span_facts(&data.name, attrs, &self.service),
                    )
                });
                match moved {
                    Some(next) => {
                        entry = true;
                        Some(SpanFlow {
                            fs: next,
                            start: i.start,
                            handoff: i.start > 0.0,
                        })
                    }
                    None => Some(SpanFlow {
                        fs: i.fs,
                        start: i.start,
                        handoff: false,
                    }),
                }
            }
            (None, Some(c)) => {
                let may = entry_match(kind, has_parent);
                if may == "none" {
                    None
                } else {
                    match_step(
                        &c.map,
                        &span_facts(&data.name, attrs, &self.service),
                        may == "inner",
                    )
                    .map(|m| {
                        entry = true;
                        SpanFlow {
                            fs: m,
                            start: start_ms,
                            handoff: false,
                        }
                    })
                }
            }
            (None, None) => None,
        };
        crate::request::remember_request(
            data.span_context.trace_id(),
            id,
            !has_parent || data.parent_span_is_remote,
            entry,
        );
        let Some(sf) = found else { return };
        span.set_attribute(KeyValue::new(ATTR_FLOW, sf.fs.flow.clone()));
        span.set_attribute(KeyValue::new(ATTR_STEP, sf.fs.step.clone()));
        if entry {
            span.set_attribute(KeyValue::new(ATTR_ENTRY, "true"));
        }
        remember(id, sf);
    }

    fn on_end(&self, s: SpanData) {
        let id = s.span_context.span_id();
        crate::request::forget_request(s.span_context.trace_id(), id);
        let sf = {
            let mut f = flows().lock().unwrap_or_else(|e| e.into_inner());
            let sf = f.open.remove(&id);
            if let Some(sf) = &sf {
                if f.order.len() >= ENDED_MAX {
                    if let Some(old) = f.order.pop_front() {
                        f.ended.remove(&old);
                    }
                }
                f.order.push_back(id);
                f.ended.insert(id, sf.clone());
            }
            sf
        };
        if attr_string(&s.attributes, &[ATTR_ENTRY]) != "true" {
            return;
        }
        let (flow, step) = (
            attr_string(&s.attributes, &[ATTR_FLOW]),
            attr_string(&s.attributes, &[ATTR_STEP]),
        );
        let is_error = matches!(s.status, Status::Error { .. }) || crate::request::error_marked(id);
        let cfg = current();
        let failed = match &cfg {
            Some(c) => step_failed(
                &c.map,
                &FlowStep::new(&flow, &step),
                &string_attributes(&s.attributes),
                is_error,
            ),
            None => is_error,
        };
        if failed && !is_error {
            mark_failed_by_rule(id);
        }
        if cfg
            .as_ref()
            .is_some_and(|c| !c.policy_for(&flow).metrics_enabled)
        {
            return;
        }
        let Some(ins) = &self.instruments else { return };
        let set = [
            KeyValue::new(ATTR_FLOW, flow),
            KeyValue::new(ATTR_STEP, step),
            KeyValue::new("status", if failed { "error" } else { "ok" }),
        ];
        let dur = s
            .end_time
            .duration_since(s.start_time)
            .unwrap_or(Duration::ZERO)
            .as_nanos() as f64
            / 1e6;
        ins.duration.record(dur, &set);
        ins.requests.add(1, &set);
        if let Some(sf) = sf {
            if sf.handoff && sf.start > 0.0 {
                ins.elapsed
                    .record(flow_elapsed_ms(sf.start, ms(s.end_time)), &set);
            }
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

// ------------------------------------------------------------ propagation

/// A W3C baggage propagator that also writes `business.flow` and `business.step` for the current span, so the next
/// service inherits the flow. Use it instead of (not next to) the plain baggage propagator.
#[derive(Debug, Default)]
pub struct BusinessBaggage {
    inner: BaggagePropagator,
}

impl BusinessBaggage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl TextMapPropagator for BusinessBaggage {
    fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
        match flow_of_span(cx.span().span_context().span_id()) {
            Some(sf) => {
                let mut kvs: Vec<KeyValue> = cx
                    .baggage()
                    .iter()
                    .filter(|(k, _)| ![ATTR_FLOW, ATTR_STEP, ATTR_FLOW_START].contains(&k.as_str()))
                    .map(|(k, (v, _))| KeyValue::new(k.clone(), v.as_str().to_string()))
                    .collect();
                kvs.push(KeyValue::new(ATTR_FLOW, sf.fs.flow));
                kvs.push(KeyValue::new(ATTR_STEP, sf.fs.step));
                if sf.start > 0.0 {
                    kvs.push(KeyValue::new(
                        ATTR_FLOW_START,
                        ((sf.start + 0.5) as i64).to_string(),
                    ));
                }
                self.inner.inject_context(&cx.with_baggage(kvs), injector);
            }
            None => self.inner.inject_context(cx, injector),
        }
    }

    fn extract_with_context(&self, cx: &Context, extractor: &dyn Extractor) -> Context {
        self.inner.extract_with_context(cx, extractor)
    }

    fn fields(&self) -> FieldIter<'_> {
        self.inner.fields()
    }
}

/// The span context of the active span in `cx`, when valid.
pub(crate) fn active_span_context(cx: &Context) -> Option<SpanContext> {
    let sc = cx.span().span_context().clone();
    sc.is_valid().then_some(sc)
}

#[cfg(test)]
pub(crate) fn reset_for_tests() {
    *flows().lock().unwrap() = Flows::default();
    *failed_by_rule().lock().unwrap() = FailedByRule::default();
}
