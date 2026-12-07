//! Parity tests with the Node, Python and Go SDKs (`packages/sdk-go/sdk_test.go`): the same hashes, sample rates,
//! route cases, tagging rules and the shared vectors in `packages/schema`.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::baggage::BaggageExt;
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId, TraceState,
    Tracer as _, TracerProvider as _,
};
use opentelemetry::{Context, InstrumentationScope, KeyValue};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, PeriodicReader, SdkMeterProvider, Temporality,
};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, Sampler, SdkTracerProvider, SimpleSpanProcessor, Span, SpanData,
    SpanProcessor,
};
use serde::Deserialize;

use crate::config::{set_applied, BusinessMap, RemoteConfig, DEFAULT_REDACT_ATTRIBUTES};
use crate::matching::*;
use crate::tagging::{BusinessBaggage, FlowTagger, ATTR_ENTRY, ATTR_FLOW, ATTR_STEP};
use crate::tail::{decide, finalize, is_ai_span, trace_hash, Decision, TailSampler};

#[test]
fn agent_tool_and_agent_spans_kept_like_model_calls() {
    let kept: Vec<Vec<KeyValue>> = vec![
        vec![
            KeyValue::new("gen_ai.operation.name", "execute_tool"),
            KeyValue::new("gen_ai.tool.name", "lookup_order"),
        ],
        vec![KeyValue::new("gen_ai.operation.name", "invoke_agent")],
        vec![KeyValue::new("traceloop.span.kind", "tool")],
        vec![KeyValue::new("ai.toolCall.name", "search")],
    ];
    for attrs in kept {
        let s = fake(
            HIGH,
            Fake {
                attrs: attrs.clone(),
                ..Default::default()
            },
        );
        assert!(is_ai_span(&s), "{attrs:?}");
    }
    assert!(!is_ai_span(&fake(
        HIGH,
        Fake {
            attrs: vec![KeyValue::new("traceloop.span.kind", "task")],
            ..Default::default()
        }
    )));
    assert!(!is_ai_span(&fake(HIGH, Fake::default())));
}

// ---------------------------------------------------------------- shared state

/// The applied config and the flow registry are process-wide, so tests that touch them run one at a time.
fn serial() -> MutexGuard<'static, ()> {
    static L: Mutex<()> = Mutex::new(());
    let g = L.lock().unwrap_or_else(|e| e.into_inner());
    set_applied("", None);
    crate::tagging::reset_for_tests();
    g
}

const MAP_JSON: &str = r#"{"flows": [{"id": "checkout", "name": "Checkout", "criticality": "critical", "steps": [
  {"id": "place-order", "name": "Place order", "match": [{"route": "POST /checkout"}]},
  {"id": "create-order", "name": "Create order", "match": [{"service": "orders", "route": "POST /orders"}]}]}]}"#;

const CHECKOUT_POLICY: &str = r#"{"flow": "checkout", "traces": {"enabled": true, "sampleRate": 0.25, "keepErrors": true, "keepSlowerThanMs": 1000},
  "logs": {"enabled": true, "level": "info"}, "attributes": {"drop": [], "redact": ["user.email", "card.number"]}}"#;
const BACKGROUND_POLICY: &str = r#"{"flow": "default", "traces": {"enabled": true, "sampleRate": 0, "keepErrors": true},
  "logs": {"enabled": true, "level": "warn"}, "attributes": {"drop": [], "redact": ["user.email"]}}"#;

fn config(extra: &str) -> RemoteConfig {
    let raw = format!(
        r#"{{"map": {MAP_JSON}, "policies": {{"checkout": {CHECKOUT_POLICY}}}, "defaultPolicy": {BACKGROUND_POLICY}{extra}}}"#
    );
    RemoteConfig::parse(raw.as_bytes()).unwrap()
}

const LOW: &str = "0af7651916cd43dd8000000000000001";
const HIGH: &str = "0af7651916cd43ddffffffffffffffff";

fn tid(s: &str) -> TraceId {
    TraceId::from_hex(s).unwrap()
}

#[derive(Default, Clone)]
struct Fake {
    ms: u64,
    err: bool,
    attrs: Vec<KeyValue>,
    parent: bool,
}

fn fake(trace: &str, o: Fake) -> SpanData {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut attrs = vec![KeyValue::new(ATTR_FLOW, "checkout")];
    attrs.extend(o.attrs);
    SpanData {
        span_context: SpanContext::new(
            tid(trace),
            SpanId::from(n),
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        ),
        parent_span_id: if o.parent {
            SpanId::from(n + 1_000_000)
        } else {
            SpanId::INVALID
        },
        parent_span_is_remote: false,
        span_kind: SpanKind::Server,
        name: "x".into(),
        start_time: UNIX_EPOCH,
        end_time: UNIX_EPOCH + Duration::from_millis(o.ms),
        attributes: attrs,
        dropped_attributes_count: 0,
        events: Default::default(),
        links: Default::default(),
        status: if o.err {
            Status::error("")
        } else {
            Status::Unset
        },
        instrumentation_scope: InstrumentationScope::builder("t").build(),
    }
}

fn attr_map(kvs: &[KeyValue]) -> HashMap<String, String> {
    kvs.iter()
        .map(|kv| (kv.key.as_str().to_string(), kv.value.as_str().into_owned()))
        .collect()
}

/// A processor that collects what reaches it.
#[derive(Debug, Clone, Default)]
struct Collect(Arc<Mutex<Vec<SpanData>>>);

impl Collect {
    fn spans(&self) -> Vec<SpanData> {
        self.0.lock().unwrap().clone()
    }
}

impl SpanProcessor for Collect {
    fn on_start(&self, _span: &mut Span, _cx: &Context) {}
    fn on_end(&self, span: SpanData) {
        self.0.lock().unwrap().push(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _t: Duration) -> OTelSdkResult {
        Ok(())
    }
}

fn fixed(c: RemoteConfig) -> Option<Arc<dyn Fn() -> Option<Arc<RemoteConfig>> + Send + Sync>> {
    let c = Arc::new(c);
    Some(Arc::new(move || Some(c.clone())))
}

fn provider(
    service: &str,
    ins: Option<crate::tagging::StepInstruments>,
) -> (SdkTracerProvider, InMemorySpanExporter) {
    let exp = InMemorySpanExporter::default();
    let tp = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .with_span_processor(FlowTagger::new(service, ins))
        .with_span_processor(SimpleSpanProcessor::new(exp.clone()))
        .build();
    (tp, exp)
}

fn flow_attrs(s: &SpanData) -> [String; 3] {
    let a = attr_map(&s.attributes);
    [ATTR_FLOW, ATTR_STEP, ATTR_ENTRY].map(|k| a.get(k).cloned().unwrap_or_default())
}

fn start(
    tp: &SdkTracerProvider,
    parent: &Context,
    name: &str,
    kind: SpanKind,
    attrs: Vec<KeyValue>,
) -> Context {
    let tracer = tp.tracer("t");
    let span = tracer
        .span_builder(name.to_string())
        .with_kind(kind)
        .with_attributes(attrs)
        .start_with_context(&tracer, parent);
    parent.with_span(span)
}

fn post(path: &str) -> Vec<KeyValue> {
    vec![
        KeyValue::new("http.request.method", "POST"),
        KeyValue::new("url.path", path.to_string()),
    ]
}

fn meter() -> (SdkMeterProvider, InMemoryMetricExporter) {
    let exp = opentelemetry_sdk::metrics::InMemoryMetricExporterBuilder::new()
        .with_temporality(Temporality::LowMemory)
        .build();
    let mp = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exp.clone()).build())
        .build();
    (mp, exp)
}

/// Histogram points of a metric in the last export: (attributes, count, sum).
fn histogram_points(
    mp: &SdkMeterProvider,
    exp: &InMemoryMetricExporter,
    name: &str,
) -> Vec<(HashMap<String, String>, u64, f64)> {
    exp.reset();
    mp.force_flush().unwrap();
    let rms: Vec<ResourceMetrics> = exp.get_finished_metrics().unwrap();
    let mut out = vec![];
    for rm in &rms {
        for sm in rm.scope_metrics() {
            for m in sm.metrics() {
                if m.name() != name {
                    continue;
                }
                if let AggregatedMetrics::F64(MetricData::Histogram(h)) = m.data() {
                    for p in h.data_points() {
                        let a: Vec<KeyValue> = p.attributes().cloned().collect();
                        out.push((attr_map(&a), p.count(), p.sum()));
                    }
                }
            }
        }
    }
    out
}

fn read_vectors(name: &str) -> String {
    let dir = env!("CARGO_MANIFEST_DIR");
    for p in [
        format!("{dir}/../schema/{name}"),
        format!("{dir}/testdata/{name}"),
    ] {
        if let Ok(s) = std::fs::read_to_string(p) {
            return s;
        }
    }
    panic!("{name} not found");
}

// ---------------------------------------------------------------- hash and tail decision

#[test]
fn trace_hash_matches_node() {
    for (id, want) in [
        ("0af7651916cd43dd8448eb211c80319c", 0.5574046243010349),
        ("4bf92f3577b34da6a3ce929d0e0e4736", 0.9107943104795146),
        ("00000000000000000000000000000001", 2.220446049250313e-16),
        ("ffffffffffffffffffffffffffffffff", 0.9999999999999998),
        ("5b8efff798038103d269b633813fc60c", 0.6069827126306135),
        ("a3ce929d0e0e47364bf92f3577b34da6", 0.5740256000325217),
    ] {
        assert_eq!(trace_hash(tid(id)), want, "{id}");
    }
}

fn dec(keep: bool, reason: &'static str, rate: i64) -> Decision {
    Decision {
        keep,
        reason,
        sample_rate: rate,
    }
}

#[test]
fn decisions() {
    let _g = serial();
    let c = config("");
    let p = c.policy_for("checkout");
    let e = fake(
        HIGH,
        Fake {
            err: true,
            ..Default::default()
        },
    );
    assert_eq!(
        decide(tid(HIGH), std::slice::from_ref(&e), Some(&e), Some(p), 0.25),
        dec(true, "error", 1)
    );
    let s = fake(
        HIGH,
        Fake {
            ms: 1500,
            ..Default::default()
        },
    );
    assert_eq!(
        decide(tid(HIGH), std::slice::from_ref(&s), Some(&s), Some(p), 0.25),
        dec(true, "slow", 1)
    );
    let (a, b) = (fake(LOW, Fake::default()), fake(HIGH, Fake::default()));
    assert_eq!(
        decide(tid(LOW), std::slice::from_ref(&a), Some(&a), Some(p), 0.25),
        dec(true, "sampled", 4)
    );
    assert!(!decide(tid(HIGH), std::slice::from_ref(&b), Some(&b), Some(p), 0.25).keep);
    // No config: keep everything. Traces off: only errors.
    assert!(decide(tid(HIGH), std::slice::from_ref(&b), Some(&b), None, 1.0).keep);
    let mut off = p.clone();
    off.traces.enabled = false;
    assert!(
        !decide(
            tid(LOW),
            std::slice::from_ref(&a),
            Some(&a),
            Some(&off),
            1.0
        )
        .keep
    );
    assert!(
        decide(
            tid(HIGH),
            std::slice::from_ref(&e),
            Some(&e),
            Some(&off),
            1.0
        )
        .keep
    );
    let mut no_keep = p.clone();
    no_keep.traces.keep_errors = false;
    assert!(!decide(tid(HIGH), &[e], None, Some(&no_keep), 0.25).keep);
}

/// `Math.max(1, Math.round(1 / rate))` from Node; 0.4 -> 2.5 rounds up.
#[test]
fn sample_rate_is_js_round_of_inverse() {
    let _g = serial();
    let c = config("");
    let p = c.policy_for("checkout");
    let a = fake(LOW, Fake::default());
    for (rate, want) in [
        (0.3, 3),
        (0.25, 4),
        (0.1, 10),
        (0.15, 7),
        (0.4, 3),
        (0.6, 2),
        (0.07, 14),
        (1.0 / 3.0, 3),
        (0.0001, 10000),
        (1.0, 1),
    ] {
        assert_eq!(
            decide(tid(LOW), std::slice::from_ref(&a), Some(&a), Some(p), rate).sample_rate,
            want,
            "rate {rate}"
        );
    }
}

#[test]
fn model_calls_kept_at_weight_1() {
    let _g = serial();
    let c = config("");
    let p = c.policy_for("checkout");
    let next = Collect::default();
    let ts = TailSampler::new(Box::new(next.clone()), fixed(config("")), false);
    let ai = fake(
        HIGH,
        Fake {
            attrs: vec![KeyValue::new("gen_ai.system", "anthropic")],
            parent: true,
            ..Default::default()
        },
    );
    let plain = fake(HIGH, Fake::default());
    assert!(!decide(tid(HIGH), &[ai.clone(), plain.clone()], None, Some(p), 0.25).keep);
    ts.on_end(ai);
    ts.on_end(plain);
    let out = next.spans();
    assert_eq!(out.len(), 1, "only the model call is kept");
    let a = attr_map(&out[0].attributes);
    assert_eq!(
        (a["flowhawk.keep_reason"].as_str(), a["SampleRate"].as_str()),
        ("ai", "1")
    );
}

#[test]
fn boost_raises_rate_until_expiry() {
    let c = config(
        r#", "boosts": {"checkout": {"rate": 1, "until": "2099-01-01T00:00:00.000Z"}, "x": {"rate": 1, "until": "2000-01-01T00:00:00Z"}}"#,
    );
    let now = SystemTime::now();
    assert_eq!(c.rate_for("checkout", now), 1.0);
    assert_eq!(c.rate_for("x", now), 0.0);
    assert_eq!(config("").rate_for("checkout", now), 0.25);
    let t = crate::config::parse_rfc3339("2026-11-11T19:00:00.5+01:00").unwrap();
    assert_eq!(
        t.duration_since(UNIX_EPOCH).unwrap().as_millis(),
        1794420000500
    );
}

#[test]
fn finalize_drops_redacts_and_tags() {
    let _g = serial();
    let mut p = config("").policy_for("checkout").clone();
    p.drop = vec!["secret".into()];
    p.redact = vec!["user.email".into()];
    let s = finalize(
        fake(
            LOW,
            Fake {
                attrs: vec![
                    KeyValue::new("user.email", "a@b.c"),
                    KeyValue::new("secret", "x"),
                    KeyValue::new("keep", "y"),
                ],
                ..Default::default()
            },
        ),
        Some(&p),
        &dec(true, "sampled", 4),
    );
    let a = attr_map(&s.attributes);
    assert_eq!(a["user.email"], "[redacted]");
    assert_eq!(a["keep"], "y");
    assert_eq!(a["SampleRate"], "4");
    assert_eq!(a["flowhawk.keep_reason"], "sampled");
    assert!(!a.contains_key("secret"));
    // no config yet: nothing was decided, so no keep reason and a collector applies its rules
    let early = finalize(fake(LOW, Fake::default()), None, &dec(true, "sampled", 1));
    let e = attr_map(&early.attributes);
    assert_eq!(e["SampleRate"], "1");
    assert!(!e.contains_key("flowhawk.keep_reason"));
}

fn secret_attrs() -> Vec<KeyValue> {
    vec![
        KeyValue::new("user.email", "a@b.c"),
        KeyValue::new("card.number", "4242424242424242"),
        KeyValue::new("http.request.header.authorization", "Bearer s3cret"),
        KeyValue::new("http.request.header.cookie", "sid=s3cret"),
        KeyValue::new("http.response.header.set-cookie", "sid=s3cret"),
        KeyValue::new("http.request.header.x-api-key", "s3cret"),
        KeyValue::new("keep", "y"),
    ]
}

/// Redaction fails closed: with no policy loaded, spans and logs still get the default redaction.
#[test]
fn no_policy_loaded_still_redacts_spans_and_logs() {
    let _g = serial();
    assert_eq!(
        DEFAULT_REDACT_ATTRIBUTES.join(","),
        "user.email,card.number,http.request.header.authorization,http.request.header.cookie,http.response.header.set-cookie,http.request.header.x-api-key"
    );
    let check = |what: &str, a: HashMap<String, String>| {
        for k in DEFAULT_REDACT_ATTRIBUTES {
            assert_eq!(
                a.get(*k).map(String::as_str),
                Some("[redacted]"),
                "{what}: {k}"
            );
        }
        assert_eq!(a["keep"], "y", "{what}");
    };
    check(
        "finalize",
        attr_map(
            &finalize(
                fake(
                    HIGH,
                    Fake {
                        attrs: secret_attrs(),
                        ..Default::default()
                    },
                ),
                None,
                &dec(true, "sampled", 1),
            )
            .attributes,
        ),
    );

    let next = Collect::default();
    let ts = TailSampler::new(Box::new(next.clone()), Some(Arc::new(|| None)), false);
    ts.on_end(fake(
        HIGH,
        Fake {
            attrs: secret_attrs(),
            ..Default::default()
        },
    ));
    assert_eq!(next.spans().len(), 1, "no config keeps everything");
    check("tail sampler", attr_map(&next.spans()[0].attributes));

    let attrs: Vec<(String, opentelemetry::logs::AnyValue)> = secret_attrs()
        .into_iter()
        .map(|kv| {
            (
                kv.key.as_str().to_string(),
                kv.value.as_str().into_owned().into(),
            )
        })
        .collect();
    let kept = crate::logs::filter_attributes(attrs, None);
    check(
        "log",
        kept.into_iter().map(|(k, v)| (k, any_str(&v))).collect(),
    );
}

fn any_str(v: &opentelemetry::logs::AnyValue) -> String {
    match v {
        opentelemetry::logs::AnyValue::String(s) => s.as_str().to_string(),
        other => format!("{other:?}"),
    }
}

#[test]
fn tail_sampler_buffers_until_local_root() {
    let _g = serial();
    let next = Collect::default();
    let ts = TailSampler::new(Box::new(next.clone()), fixed(config("")), false);
    ts.on_end(fake(
        HIGH,
        Fake {
            parent: true,
            err: true,
            ..Default::default()
        },
    )); // local child, errored
    assert_eq!(
        (next.spans().len(), ts.buffered()),
        (0, 1),
        "child buffered"
    );
    ts.on_end(fake(HIGH, Fake::default())); // root
    assert_eq!(next.spans().len(), 2);
    for s in next.spans() {
        assert_eq!(attr_map(&s.attributes)["flowhawk.keep_reason"], "error");
    }
    ts.on_end(fake(
        HIGH,
        Fake {
            parent: true,
            ..Default::default()
        },
    )); // late span follows the decision
    assert_eq!(next.spans().len(), 3, "late span");
    ts.shutdown().unwrap();
}

// ---------------------------------------------------------------- matching

#[test]
fn route_matching_parity() {
    let map = |route: &str| BusinessMap {
        flows: vec![crate::config::Flow {
            id: "f".into(),
            criticality: "critical".into(),
            steps: vec![crate::config::Step {
                id: "s".into(),
                r#match: vec![crate::config::StepMatch {
                    route: Some(route.into()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    for (route, method, path, want) in [
        ("POST /checkout", "POST", "/checkout", true),
        ("POST /checkout", "post", "/checkout/", true),
        ("POST /checkout", "GET", "/checkout", false),
        ("GET /products/:id", "GET", "/products/p1", true),
        ("GET /products/:id", "GET", "/products/p1/x", false),
        ("GET /products/:id", "GET", "/products/", false),
        ("/files/*", "PUT", "/files/a/b/c", true),
        ("/files/*", "PUT", "/files/", true),
        ("GET /a.b", "GET", "/aXb", false),
        ("GET /a.b", "GET", "/a.b", true),
        ("  get   /x  ", "GET", "/x", true),
        ("/x", "", "/x", true),
        ("GET /x", "", "/x", false),
        ("GET /x", "GET", "", false),
        ("GET /(a)", "GET", "/(a)", true),
        ("GET /orders/:id/items", "GET", "/orders/42/items", true),
        ("GET /", "GET", "/", true),
        ("GET /", "GET", "", false),
    ] {
        let f = SpanFacts {
            service: "web".into(),
            method: method.into(),
            path: path.into(),
            ..Default::default()
        };
        assert_eq!(
            match_step(&map(route), &f, false).is_some(),
            want,
            "{route:?} {method} {path:?}"
        );
    }
}

#[test]
fn match_step_service_and_span_name() {
    let c = config("");
    let f = |service: &str| SpanFacts {
        service: service.into(),
        method: "POST".into(),
        path: "/orders".into(),
        ..Default::default()
    };
    assert!(
        match_step(&c.map, &f("web"), false).is_none(),
        "service mismatch matched"
    );
    assert_eq!(
        match_step(&c.map, &f("orders"), false),
        Some(FlowStep::new("checkout", "create-order"))
    );
}

#[test]
fn parse_remote_config_fills_defaults_and_rejects_invalid() {
    let raw = format!(
        r#"{{"map": {MAP_JSON}, "policies": {{"checkout": {{"flow": "checkout", "traces": {{"sampleRate": 0.5}}, "logs": {{}}}}}},
  "defaultPolicy": {{"flow": "default", "traces": {{"sampleRate": 0}}, "logs": {{"level": "warn"}}}}}}"#
    );
    let c = RemoteConfig::parse(raw.as_bytes()).unwrap();
    let p = &c.policies["checkout"];
    assert!(p.traces.enabled && p.traces.keep_errors && p.traces.keep_slower_than_ms.is_none());
    assert!(
        p.logs.enabled
            && p.logs.level == "info"
            && p.drop.is_empty()
            && !p.capture_prompts
            && p.metrics_enabled
            && p.metrics_custom
    );
    assert!(c.boosts.is_empty() && c.metrics.runtime == "standard");
    let where_only = r#"{"map": {"flows": [{"id": "c", "name": "C", "criticality": "critical", "steps": [{"id": "s", "name": "S", "match": [{"where": {"graphql.operation.name": "createOrder"}}]}]}]}, "defaultPolicy": {"flow": "d", "traces": {"sampleRate": 0}, "logs": {}}}"#;
    RemoteConfig::parse(where_only.as_bytes()).expect("a where-only match is valid");
    let flow = r#"{"id": "checkout", "name": "C", "criticality": "critical", "steps": [{"id": "s", "name": "S", "match": [{"route": "/x"}]}]}"#;
    for (name, bad) in [
        ("rate", raw.replacen(r#""sampleRate": 0}"#, r#""sampleRate": 2}"#, 1)),
        ("duplicate", format!(r#"{{"map": {{"flows": [{flow},{flow}]}}, "defaultPolicy": {{"flow": "d", "traces": {{"sampleRate": 0}}, "logs": {{}}}}}}"#)),
        ("no match", r#"{"map": {"flows": [{"id": "c", "name": "C", "criticality": "critical", "steps": [{"id": "s", "name": "S", "match": [{"service": "web"}]}]}]}, "defaultPolicy": {"flow": "d", "traces": {"sampleRate": 0}, "logs": {}}}"#.to_string()),
        ("bad id", raw.replacen(r#""flow": "checkout""#, r#""flow": "Bad_Id""#, 1)),
        ("runtime", r#"{"map": {"flows": []}, "defaultPolicy": {"flow": "d", "traces": {"sampleRate": 1}, "logs": {}}, "metrics": {"runtime": "loud"}}"#.to_string()),
    ] {
        assert!(RemoteConfig::parse(bad.as_bytes()).is_err(), "{name}: accepted");
    }
}

#[derive(Deserialize)]
struct FsJson {
    flow: String,
    step: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct FactsJson {
    service: String,
    method: String,
    path: String,
    span_name: String,
    queue: String,
    attributes: HashMap<String, String>,
}

impl FactsJson {
    fn facts(self) -> SpanFacts {
        SpanFacts {
            service: self.service,
            method: self.method,
            path: self.path,
            span_name: self.span_name,
            queue: self.queue,
            attributes: self.attributes,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MatchVectors {
    map: BusinessMap,
    r#match: Vec<MatchCase>,
    entry: Vec<EntryCase>,
    glob: Vec<GlobCase>,
    handoff: Vec<HandoffCase>,
    flow_start: Vec<FlowStartCase>,
    failed: Vec<FailedCase>,
}

#[derive(Deserialize)]
struct MatchCase {
    name: String,
    #[serde(default)]
    inner: bool,
    facts: FactsJson,
    expect: Option<FsJson>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EntryCase {
    kind: String,
    has_parent: bool,
    expect: String,
}

#[derive(Deserialize)]
struct GlobCase {
    pattern: String,
    value: String,
    expect: bool,
}

#[derive(Deserialize)]
struct HandoffCase {
    name: String,
    kind: String,
    inherited: FsJson,
    facts: FactsJson,
    expect: Option<FsJson>,
}

#[derive(Deserialize)]
struct FlowStartCase {
    value: String,
    now: i64,
    expect: Option<i64>,
}

#[derive(Deserialize)]
struct FailedCase {
    name: String,
    flow: String,
    step: String,
    #[serde(default)]
    attributes: HashMap<String, String>,
    error: bool,
    expect: bool,
}

#[test]
fn match_vectors_shared_with_every_sdk() {
    let v: MatchVectors = serde_json::from_str(&read_vectors("match-vectors.json")).unwrap();
    for c in v.r#match {
        let got = match_step(&v.map, &c.facts.facts(), c.inner);
        assert_eq!(
            got,
            c.expect.map(|e| FlowStep::new(e.flow, e.step)),
            "{}",
            c.name
        );
    }
    for c in v.entry {
        assert_eq!(
            entry_match(&c.kind, c.has_parent),
            c.expect,
            "entry_match({}, {})",
            c.kind,
            c.has_parent
        );
    }
    for c in v.glob {
        assert_eq!(
            glob_match(&c.pattern, &c.value),
            c.expect,
            "glob_match({:?}, {:?})",
            c.pattern,
            c.value
        );
    }
    assert!(
        !v.handoff.is_empty() && !v.flow_start.is_empty(),
        "no handoff or flowStart vectors"
    );
    for c in v.handoff {
        let got = handoff_step(
            &v.map,
            &FlowStep::new(c.inherited.flow, c.inherited.step),
            &c.kind,
            &c.facts.facts(),
        );
        assert_eq!(
            got,
            c.expect.map(|e| FlowStep::new(e.flow, e.step)),
            "{}",
            c.name
        );
    }
    for c in v.flow_start {
        assert_eq!(
            parse_flow_start(&c.value, c.now),
            c.expect.unwrap_or(0),
            "parse_flow_start({:?})",
            c.value
        );
    }
    for c in v.failed {
        assert_eq!(
            step_failed(
                &v.map,
                &FlowStep::new(c.flow, c.step),
                &c.attributes,
                c.error
            ),
            c.expect,
            "{}",
            c.name
        );
    }
}

#[test]
fn sentry_trace_continues_the_trace_and_traceparent_wins() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct V {
        header: String,
        trace_id: Option<String>,
        span_id: Option<String>,
    }
    #[derive(Deserialize)]
    struct F {
        vectors: Vec<V>,
    }
    let f: F = serde_json::from_str(&read_vectors("sentry-trace-vectors.json")).unwrap();
    for v in &f.vectors {
        let got = crate::parse_sentry_trace(&v.header).map(|(t, s)| (t.to_string(), s.to_string()));
        assert_eq!(
            got,
            v.trace_id.clone().zip(v.span_id.clone()),
            "{:?}",
            v.header
        );
    }
    let p = crate::propagator();
    let carrier = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect::<HashMap<_, _>>()
    };
    let cx = p.extract(&carrier(&[
        ("sentry-trace", &f.vectors[1].header),
        ("baggage", "sentry-trace_id=x"),
    ]));
    let sc = cx.span().span_context().clone();
    assert_eq!(
        sc.trace_id().to_string(),
        *f.vectors[1].trace_id.as_ref().unwrap()
    );
    assert_eq!(
        sc.span_id().to_string(),
        *f.vectors[1].span_id.as_ref().unwrap()
    );
    assert!(sc.is_sampled() && sc.is_remote());
    let both = p.extract(&carrier(&[
        ("sentry-trace", &f.vectors[0].header),
        (
            "traceparent",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        ),
    ]));
    assert_eq!(
        both.span().span_context().trace_id().to_string(),
        "0af7651916cd43dd8448eb211c80319c",
        "traceparent wins"
    );
    assert!(!p
        .extract(&carrier(&[("sentry-trace", "nope")]))
        .span()
        .span_context()
        .is_valid());
}

// ---------------------------------------------------------------- tagging, propagation

fn flow_baggage(flow: &str, step: &str, start: &str) -> Context {
    let mut kvs = vec![
        KeyValue::new(ATTR_FLOW, flow.to_string()),
        KeyValue::new(ATTR_STEP, step.to_string()),
    ];
    if !start.is_empty() {
        kvs.push(KeyValue::new(ATTR_FLOW_START, start.to_string()));
    }
    Context::new().with_baggage(kvs)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn injected(cx: &Context) -> String {
    let mut out: HashMap<String, String> = HashMap::new();
    BusinessBaggage::new().inject_context(cx, &mut out);
    out.get("baggage").cloned().unwrap_or_default()
}

#[test]
fn flow_tagging_entry_parent_and_baggage() {
    let _g = serial();
    set_applied("h", Some(config("")));
    let (tp, exp) = provider("web", None);
    let root = start(
        &tp,
        &Context::new(),
        "POST",
        SpanKind::Server,
        vec![
            KeyValue::new("http.method", "POST"),
            KeyValue::new("http.target", "/checkout?x=1"),
        ],
    );
    let child = start(&tp, &root, "db", SpanKind::Client, vec![]);
    let b = injected(&child);
    assert!(b.contains("business.flow=checkout"), "baggage {b}");
    assert!(
        regex::Regex::new(r"business\.flow\.start=\d+")
            .unwrap()
            .is_match(&b),
        "no flow start in {b}"
    );
    child.span().end();
    root.span().end();
    // Downstream service: a SERVER span inherits checkout via baggage and matches the flow's next step, so it enters
    // create-order and keeps the flow's start time; a gateway that matches the step it inherited stays in it.
    let start_ms = (now_ms() - 1500).to_string();
    let bcx = flow_baggage("checkout", "place-order", &start_ms);
    let (orders, _) = provider("orders", None);
    let remote = start(&orders, &bcx, "POST", SpanKind::Server, post("/orders"));
    let out = injected(&remote);
    assert!(
        out.contains("business.step=create-order")
            && out.contains(&format!("business.flow.start={start_ms}")),
        "downstream baggage {out}"
    );
    remote.span().end();
    let gw = start(&tp, &bcx, "POST", SpanKind::Server, post("/checkout"));
    gw.span().end();
    let spans = exp.get_finished_spans().unwrap();
    assert_eq!(
        flow_attrs(&spans[1]),
        ["checkout", "place-order", "true"].map(String::from),
        "root"
    );
    assert_eq!(
        flow_attrs(&spans[0]),
        ["checkout", "place-order", ""].map(String::from),
        "child"
    );
    assert_eq!(
        flow_attrs(&spans[2]),
        ["checkout", "place-order", ""].map(String::from),
        "gateway"
    );
}

#[test]
fn handoff_step_records_end_to_end_time() {
    let _g = serial();
    set_applied("h", Some(config("")));
    let (mp, mexp) = meter();
    let ins = crate::step_instruments(&opentelemetry::metrics::MeterProvider::meter(
        &mp,
        "flowhawk-sdk",
    ));
    let (tp, exp) = provider("orders", Some(ins));
    // The first step: an entry, but nothing to continue, so no end-to-end time.
    start(
        &tp,
        &Context::new(),
        "POST",
        SpanKind::Server,
        vec![
            KeyValue::new("http.method", "POST"),
            KeyValue::new("http.target", "/checkout"),
        ],
    )
    .span()
    .end();
    assert!(
        histogram_points(&mp, &mexp, "business.flow.elapsed").is_empty(),
        "first step recorded"
    );
    // The next step in this service, 2 s after the flow started upstream.
    start(
        &tp,
        &flow_baggage("checkout", "place-order", &(now_ms() - 2000).to_string()),
        "POST",
        SpanKind::Server,
        post("/orders"),
    )
    .span()
    .end();
    let pts = histogram_points(&mp, &mexp, "business.flow.elapsed");
    assert_eq!(pts.len(), 1, "{pts:?}");
    assert!(
        pts[0].1 == 1 && pts[0].2 >= 2000.0 && pts[0].2 <= 10_000.0,
        "{pts:?}"
    );
    assert_eq!(
        (
            pts[0].0[ATTR_FLOW].as_str(),
            pts[0].0[ATTR_STEP].as_str(),
            pts[0].0["status"].as_str()
        ),
        ("checkout", "create-order", "ok")
    );
    assert_eq!(
        flow_attrs(&exp.get_finished_spans().unwrap()[1]),
        ["checkout", "create-order", "true"].map(String::from)
    );
    // Baggage from an older SDK without a start: the step still moves on, without an end-to-end time.
    start(
        &tp,
        &flow_baggage("checkout", "place-order", ""),
        "POST",
        SpanKind::Server,
        post("/orders"),
    )
    .span()
    .end();
    assert!(
        histogram_points(&mp, &mexp, "business.flow.elapsed").is_empty(),
        "old baggage recorded"
    );
    assert_eq!(
        flow_attrs(&exp.get_finished_spans().unwrap()[2]),
        ["checkout", "create-order", "true"].map(String::from)
    );
}

#[test]
fn consumers_and_root_internal_spans_are_entries() {
    let _g = serial();
    let jobs = r#"{"flows": [{"id": "fulfilment", "name": "Fulfilment", "criticality": "important", "steps": [
  {"id": "ship", "name": "Ship", "match": [{"queue": "orders.paid"}]},
  {"id": "export", "name": "Export", "match": [{"spanName": "export-orders"}]}]}]}"#;
    let c = RemoteConfig::parse(
        format!(r#"{{"map": {jobs}, "policies": {{}}, "defaultPolicy": {BACKGROUND_POLICY}}}"#)
            .as_bytes(),
    )
    .unwrap();
    set_applied("h", Some(c));
    let (tp, exp) = provider("worker", None);
    let bg = Context::new();
    start(
        &tp,
        &bg,
        "orders.paid process",
        SpanKind::Consumer,
        vec![KeyValue::new("messaging.destination.name", "orders.paid")],
    )
    .span()
    .end();
    start(&tp, &bg, "export-orders", SpanKind::Internal, vec![])
        .span()
        .end();
    let main = start(&tp, &bg, "main", SpanKind::Internal, vec![]);
    start(&tp, &main, "export-orders", SpanKind::Internal, vec![])
        .span()
        .end();
    main.span().end();
    start(&tp, &bg, "export-orders", SpanKind::Client, vec![])
        .span()
        .end();
    let want = [
        ["orders.paid process", "ship", "true"],
        ["export-orders", "export", "true"],
        ["export-orders", "export", "true"],
        ["main", "", ""],
        ["export-orders", "", ""],
    ];
    let spans = exp.get_finished_spans().unwrap();
    assert_eq!(spans.len(), want.len());
    for (s, w) in spans.iter().zip(want) {
        let a = flow_attrs(s);
        assert_eq!(
            [s.name.to_string(), a[1].clone(), a[2].clone()],
            w.map(String::from)
        );
    }
}

#[test]
fn nothing_matched_before_config() {
    let _g = serial();
    let (tp, exp) = provider("web", None);
    start(
        &tp,
        &Context::new(),
        "POST",
        SpanKind::Server,
        vec![
            KeyValue::new("http.method", "POST"),
            KeyValue::new("http.target", "/checkout"),
        ],
    )
    .span()
    .end();
    assert!(
        !attr_map(&exp.get_finished_spans().unwrap()[0].attributes).contains_key(ATTR_FLOW),
        "tagged without config"
    );
}

#[test]
fn with_step_tags_a_job_and_marks_errors() {
    let _g = serial();
    let (tp, exp) = provider("worker", None);
    opentelemetry::global::set_tracer_provider(tp.clone());
    let r: Result<(), String> = crate::with_step("billing", "invoice", || {
        assert_eq!(
            crate::current_flow(),
            Some(FlowStep::new("billing", "invoice"))
        );
        Err("card declined".into())
    });
    assert!(r.is_err());
    let spans = exp.get_finished_spans().unwrap();
    let s = spans.iter().find(|s| s.name == "invoice").unwrap();
    assert_eq!(
        flow_attrs(s),
        ["billing", "invoice", "true"].map(String::from)
    );
    assert!(matches!(s.status, Status::Error { .. }));
}

// ---------------------------------------------------------------- logs, LLM, metrics

#[test]
fn log_policy_level_and_redaction() {
    let _g = serial();
    set_applied("h", Some(config("")));
    let lexp = opentelemetry_sdk::logs::InMemoryLogExporter::default();
    let lp = opentelemetry_sdk::logs::SdkLoggerProvider::builder()
        .with_simple_exporter(lexp.clone())
        .build();
    crate::logs::set_logger_provider(Some(&lp));
    let (tp, _) = provider("web", None);
    let root = start(
        &tp,
        &Context::new(),
        "POST",
        SpanKind::Server,
        vec![
            KeyValue::new("http.method", "POST"),
            KeyValue::new("http.target", "/checkout"),
        ],
    );
    {
        let _a = root.clone().attach();
        crate::logs::emit(crate::logs::Level::Debug, "dropped", vec![]); // checkout logs at info
        crate::logs::emit(
            crate::logs::Level::Info,
            "kept",
            vec![("user.email".into(), "a@b.c".into())],
        );
    }
    crate::logs::emit(crate::logs::Level::Info, "unmatched", vec![]); // the default policy logs at warn
    log::Log::log(
        crate::logs::logger(),
        &log::Record::builder()
            .level(log::Level::Warn)
            .target("app")
            .args(format_args!("warned"))
            .build(),
    );
    root.span().end();
    crate::logs::set_logger_provider(None);
    let logs = lexp.get_emitted_logs().unwrap();
    let bodies: Vec<String> = logs
        .iter()
        .map(|l| l.record.body().map(any_str).unwrap_or_default())
        .collect();
    assert_eq!(bodies, ["kept", "warned"]);
    let a: HashMap<String, String> = logs[0]
        .record
        .attributes_iter()
        .map(|(k, v)| (k.as_str().to_string(), any_str(v)))
        .collect();
    assert_eq!(a[ATTR_FLOW], "checkout");
    assert_eq!(a["user.email"], "[redacted]");
    let tc = logs[0].record.trace_context().expect("trace context");
    assert_eq!(tc.trace_id, root.span().span_context().trace_id());
}

#[test]
fn trace_llm_captures_only_with_policy() {
    let _g = serial();
    let (tp, exp) = provider("web", None);
    opentelemetry::global::set_tracer_provider(tp.clone());
    use crate::llm::*;
    set_applied("h", Some(config("")));
    let req = || LlmRequest {
        system: "anthropic".into(),
        model: "claude-haiku-5-5".into(),
        input: "hi".into(),
        ..Default::default()
    };
    let mut call = trace_llm(req());
    call.record(LlmResult {
        output: "hello".into(),
        input_tokens: 3,
        output_tokens: 5,
        ..Default::default()
    });
    call.end();
    let mut on = config("");
    on.default_policy.capture_prompts = true;
    set_applied("h2", Some(on));
    let mut call = trace_llm(req());
    call.record(LlmResult {
        output: "hello".into(),
        output_tokens: 5,
        finish_reason: "end_turn".into(),
        ..Default::default()
    });
    call.end();
    let err = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
    trace_llm(LlmRequest {
        system: "anthropic".into(),
        model: "m".into(),
        ..Default::default()
    })
    .fail(&err);
    let s = exp.get_finished_spans().unwrap();
    let (off, capt, failed) = (
        attr_map(&s[0].attributes),
        attr_map(&s[1].attributes),
        attr_map(&s[2].attributes),
    );
    assert_eq!(s[0].span_kind, SpanKind::Client);
    assert_eq!(s[0].name, "chat claude-haiku-5-5");
    assert_eq!(off["gen_ai.usage.output_tokens"], "5");
    assert!(
        !off.contains_key("gen_ai.prompt"),
        "prompt captured without policy"
    );
    assert_eq!(
        (
            capt["gen_ai.prompt"].as_str(),
            capt["gen_ai.completion"].as_str()
        ),
        ("hi", "hello")
    );
    assert_eq!(capt["gen_ai.response.model"], "claude-haiku-5-5");
    assert_eq!(failed["error.type"], "Error");
    assert!(matches!(s[2].status, Status::Error { .. }));
}

#[test]
fn entry_spans_record_delta_step_histogram() {
    let _g = serial();
    set_applied("h", Some(config("")));
    let (mp, mexp) = meter();
    let ins = crate::step_instruments(&opentelemetry::metrics::MeterProvider::meter(
        &mp,
        "flowhawk-sdk",
    ));
    let (tp, _) = provider("web", Some(ins));
    let s = start(
        &tp,
        &Context::new(),
        "POST",
        SpanKind::Server,
        vec![
            KeyValue::new("http.method", "POST"),
            KeyValue::new("http.target", "/checkout"),
        ],
    );
    s.span().set_status(Status::error(""));
    s.span().end();
    mp.force_flush().unwrap();
    let rms = mexp.get_finished_metrics().unwrap();
    let mut seen = 0;
    for rm in &rms {
        for sm in rm.scope_metrics() {
            for m in sm.metrics() {
                match (m.name(), m.data()) {
                    (
                        "business.step.duration",
                        AggregatedMetrics::F64(MetricData::Histogram(h)),
                    ) => {
                        assert_eq!(m.unit(), "ms");
                        assert_eq!(h.temporality(), Temporality::Delta);
                        let p = h.data_points().next().unwrap();
                        assert_eq!(
                            (p.bounds().count(), p.count()),
                            (crate::STEP_BUCKETS.len(), 1)
                        );
                        let a = attr_map(&p.attributes().cloned().collect::<Vec<_>>());
                        assert_eq!(
                            (
                                a[ATTR_FLOW].as_str(),
                                a[ATTR_STEP].as_str(),
                                a["status"].as_str()
                            ),
                            ("checkout", "place-order", "error")
                        );
                        seen += 1;
                    }
                    ("business.step.requests", AggregatedMetrics::U64(MetricData::Sum(s))) => {
                        assert_eq!(s.temporality(), Temporality::Delta);
                        seen += 1;
                    }
                    _ => {}
                }
            }
        }
    }
    assert_eq!(seen, 2);
}

fn metrics_config(custom: bool) -> RemoteConfig {
    let pol = format!(
        r#"{{"flow": "checkout", "traces": {{"sampleRate": 0.25}}, "logs": {{}}, "metrics": {{"enabled": true, "custom": {custom}}}}}"#
    );
    let raw = format!(
        r#"{{"map": {{"flows": []}}, "policies": {{"checkout": {pol}}}, "defaultPolicy": {}, "metrics": {{"runtime": "off", "services": {{"orders": {{"runtime": "full"}}}}, "keep": {{"orders.placed": ["plan"]}}}}}}"#,
        pol.replace(r#""flow": "checkout""#, r#""flow": "default""#)
    );
    RemoteConfig::parse(raw.as_bytes()).unwrap()
}

#[test]
fn app_metrics_carry_flow_and_keep_only_declared_labels() {
    use crate::metrics::point_labels;
    let c = metrics_config(true);
    let fs = Some(FlowStep::new("checkout", "place-order"));
    let m = |v: Option<Vec<KeyValue>>| v.map(|v| attr_map(&v));
    let want = |pairs: &[(&str, &str)]| {
        Some(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<HashMap<_, _>>(),
        )
    };
    assert_eq!(
        m(point_labels(
            "orders.placed",
            &[
                KeyValue::new("plan", "team"),
                KeyValue::new("user_id", "u1")
            ],
            fs.clone(),
            Some(&c)
        )),
        want(&[
            ("plan", "team"),
            (ATTR_FLOW, "checkout"),
            (ATTR_STEP, "place-order")
        ])
    );
    assert_eq!(
        m(point_labels(
            "queue.depth",
            &[KeyValue::new("queue", "emails")],
            None,
            Some(&c)
        )),
        want(&[("queue", "emails")])
    );
    assert_eq!(
        m(point_labels(
            "x",
            &[KeyValue::new(ATTR_FLOW, "payouts")],
            fs.clone(),
            Some(&c)
        )),
        want(&[(ATTR_FLOW, "payouts")])
    );
    assert!(
        point_labels(
            "orders.placed",
            &[KeyValue::new("plan", "team")],
            fs,
            Some(&metrics_config(false))
        )
        .is_none(),
        "custom metrics off"
    );
    let mut d = metrics_config(true);
    d.metrics.drop = vec!["queue.depth".into()];
    assert!(
        point_labels(
            "queue.depth",
            &[KeyValue::new("queue", "emails")],
            None,
            Some(&d)
        )
        .is_none(),
        "dropped metric recorded"
    );
    assert_eq!(
        (c.runtime_level("orders"), c.runtime_level("web")),
        ("full", "off")
    );
}

// ---------------------------------------------------------------- control plane

/// A one-route HTTP server: answers each request with `respond(authorization)` as (status, body).
fn serve(
    respond: impl Fn(&str) -> (u16, String) + Send + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(vec![]));
    let s2 = seen.clone();
    std::thread::spawn(move || {
        for conn in l.incoming() {
            let Ok(mut conn) = conn else { return };
            let mut r = BufReader::new(conn.try_clone().unwrap());
            let (mut auth, mut len) = (String::new(), 0usize);
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                let lower = line.to_lowercase();
                if let Some(v) = lower.strip_prefix("authorization:") {
                    auth = line[line.len() - v.len()..].trim().to_string();
                }
                if let Some(v) = lower.strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0; len];
            let _ = r.read_exact(&mut body);
            s2.lock().unwrap().push(auth.clone());
            let (code, text) = respond(&auth);
            let _ = write!(conn, "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}", text.len());
        }
    });
    (url, seen)
}

#[test]
fn control_client_sends_the_ingest_key_as_bearer_token() {
    let _g = serial();
    let cfg =
        format!(r#"{{"map": {MAP_JSON}, "policies": {{}}, "defaultPolicy": {BACKGROUND_POLICY}}}"#);
    let (url, seen) = serve(move |auth| {
        if auth == "Bearer wrong" {
            (401, String::new())
        } else {
            (
                200,
                format!(
                    r#"{{"instance_uid": "x", "poll_interval_s": 60, "remote_config": {{"config_hash": "abc", "config": {cfg}}}}}"#
                ),
            )
        }
    });
    let mut c = crate::control::ControlClient::new(&url, "shop", "", "flowhawk_ingest_abc");
    assert_eq!(c.poll().unwrap(), Some(Duration::from_secs(60)));
    assert_eq!(crate::config::current_hash(), "abc");
    crate::control::ControlClient::new(&url, "shop", "", "")
        .poll()
        .unwrap();
    let e = crate::control::ControlClient::new(&url, "shop", "", "wrong")
        .poll()
        .unwrap_err();
    assert!(e.contains("ingest key was rejected"), "{e}");
    assert_eq!(
        seen.lock().unwrap().join(","),
        "Bearer flowhawk_ingest_abc,,Bearer wrong"
    );
}

#[test]
fn control_client_keeps_previous_config_on_invalid_one() {
    let _g = serial();
    set_applied("h", Some(config("")));
    let (url, _) = serve(|_| {
        (
            200,
            r#"{"remote_config": {"config_hash": "bad", "config": {"map": {"flows": []}}}}"#.into(),
        )
    });
    let mut c = crate::control::ControlClient::new(&url, "shop", "", "");
    c.poll().unwrap();
    assert_eq!(crate::config::current_hash(), "h");
}

#[test]
fn ingest_key_goes_only_to_https_or_this_machine() {
    use crate::control::insecure_control_url;
    let key = "flowhawk_ingest_abc";
    for ok in [
        "https://api.flowhawk.dev",
        "http://localhost:4000",
        "http://127.0.0.1:4000",
        "http://[::1]:4000",
        "http://api.localhost",
    ] {
        assert_eq!(insecure_control_url(ok, key, false), None, "{ok}");
    }
    let why = insecure_control_url("http://api.flowhawk.dev", key, false).unwrap();
    assert!(
        why.contains("refusing to send the ingest key to http://api.flowhawk.dev"),
        "{why}"
    );
    assert_eq!(insecure_control_url("http://api:4000", key, true), None);
    assert_eq!(insecure_control_url("http://api:4000", "", false), None);
}

// ---------------------------------------------------------------- SQL comments, failWhen, unsampled callers

#[test]
fn sql_comment_tags() {
    let _g = serial();
    crate::set_sql_comments(true, "orders");
    let (tp, _) = provider("orders", None);
    let span_cx = start(
        &tp,
        &Context::new(),
        "handler",
        SpanKind::Internal,
        vec![
            KeyValue::new(ATTR_FLOW, "checkout"),
            KeyValue::new(ATTR_STEP, "pay it"),
        ],
    );
    let sid = span_cx.span().span_context().span_id();
    let at = |trace: &str| {
        Context::new().with_remote_span_context(SpanContext::new(
            tid(trace),
            sid,
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        ))
    };
    // No config yet: every trace is kept, so every query carries its traceparent.
    assert_eq!(
        crate::sql_comment(&at(HIGH)),
        format!(
            "/*flow='checkout',service='orders',step='pay%20it',traceparent='00-{HIGH}-{sid}-01'*/"
        )
    );
    set_applied("h", Some(config(""))); // checkout keeps 25% of traces
    assert_eq!(
        crate::sql_comment(&at(HIGH)),
        "/*flow='checkout',service='orders',step='pay%20it'*/"
    );
    assert!(crate::sql_comment(&at(LOW)).contains(&format!("traceparent='00-{LOW}-")));
    assert_eq!(
        crate::tag_sql_in(&at(HIGH), "SELECT 1;"),
        "SELECT 1 /*flow='checkout',service='orders',step='pay%20it'*/;"
    );
    assert_eq!(
        crate::tag_sql_in(&at(HIGH), "SELECT 1 /*flow='x'*/"),
        "SELECT 1 /*flow='x'*/"
    );
    assert_eq!(crate::tag_sql_in(&Context::new(), "SELECT 1"), "SELECT 1");
    crate::set_sql_comments(false, "orders");
    assert_eq!(crate::tag_sql_in(&at(HIGH), "SELECT 1"), "SELECT 1");
    crate::set_sql_comments(true, "");
    span_cx.span().end();
}

#[test]
fn fail_when_fails_a_run_without_an_error_status() {
    let _g = serial();
    let raw = r#"{"map": {"flows": [{"id": "shop", "name": "Shop", "criticality": "critical", "steps": [
      {"id": "pay", "name": "Pay", "match": [{"route": "POST /pay"}], "failWhen": [{"http.response.status_code": "4*"}]}]}]},
      "policies": {}, "defaultPolicy": {"flow": "default", "traces": {"enabled": true, "sampleRate": 0, "keepErrors": true},
      "logs": {"enabled": true, "level": "warn"}, "attributes": {"drop": [], "redact": []}}}"#;
    let cfg = RemoteConfig::parse(raw.as_bytes()).unwrap();
    set_applied("h", Some(cfg.clone()));
    let (mp, mexp) = meter();
    let ins = crate::step_instruments(&opentelemetry::metrics::MeterProvider::meter(&mp, "t"));
    let next = Collect::default();
    let tp = SdkTracerProvider::builder()
        .with_span_processor(FlowTagger::new("api", Some(ins)))
        .with_span_processor(TailSampler::new(Box::new(next.clone()), fixed(cfg), false))
        .build();
    for code in [402i64, 200] {
        let s = start(&tp, &Context::new(), "POST", SpanKind::Server, post("/pay"));
        s.span()
            .set_attribute(KeyValue::new("http.response.status_code", code));
        s.span().end();
    }
    let out = next.spans();
    assert_eq!(out.len(), 1, "kept the failed run only");
    assert!(matches!(out[0].status, Status::Error { .. }));
    assert_eq!(
        attr_map(&out[0].attributes)["flowhawk.keep_reason"],
        "error"
    );
    let mut statuses: HashMap<String, u64> = HashMap::new();
    for (a, n, _) in histogram_points(&mp, &mexp, "business.step.duration") {
        *statuses.entry(a["status"].clone()).or_default() += n;
    }
    assert_eq!((statuses["error"], statuses["ok"]), (1, 1), "{statuses:?}");
}

/// A request whose caller didn't sample it (`traceparent ...-00`) still records: the step metric counts it and the
/// tail sampler decides whether it is kept.
#[test]
fn a_request_whose_caller_did_not_sample_it_still_counts() {
    let _g = serial();
    let mut cfg = config("");
    cfg.policies.get_mut("checkout").unwrap().traces.sample_rate = 1.0;
    set_applied("h", Some(cfg.clone()));
    let (mp, mexp) = meter();
    let ins = crate::step_instruments(&opentelemetry::metrics::MeterProvider::meter(&mp, "t"));
    let next = Collect::default();
    let tp = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .with_span_processor(FlowTagger::new("web", Some(ins)))
        .with_span_processor(TailSampler::new(Box::new(next.clone()), fixed(cfg), false))
        .build();
    let mut carrier = HashMap::new();
    carrier.insert(
        "traceparent".to_string(),
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00".to_string(),
    );
    let parent = TraceContextPropagator::new().extract(&carrier);
    let s = start(
        &tp,
        &parent,
        "POST /checkout",
        SpanKind::Server,
        post("/checkout"),
    );
    assert!(s.span().is_recording(), "the span records");
    s.span().end();
    let out = next.spans();
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0].span_context.trace_id().to_string(),
        "0af7651916cd43dd8448eb211c80319c"
    );
    let count: u64 = histogram_points(&mp, &mexp, "business.step.duration")
        .iter()
        .map(|p| p.1)
        .sum();
    assert_eq!(count, 1);
}

#[test]
fn http_server_span_continues_the_caller_and_is_matched() {
    let _g = serial();
    set_applied("h", Some(config("")));
    let (tp, exp) = provider("orders", None);
    opentelemetry::global::set_tracer_provider(tp.clone());
    opentelemetry::global::set_text_map_propagator(crate::propagator());
    let mut headers = http::HeaderMap::new();
    headers.insert(
        "traceparent",
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
            .parse()
            .unwrap(),
    );
    headers.insert(
        "baggage",
        "business.flow=checkout,business.step=place-order"
            .parse()
            .unwrap(),
    );
    let uri: http::Uri = "/orders?x=1".parse().unwrap();
    let span = crate::http::ServerSpan::start("post", &uri, &headers);
    let mut out = http::HeaderMap::new();
    let client = crate::http::ClientSpan::start_in(
        span.context(),
        "GET",
        &"https://payments.internal/charges".parse().unwrap(),
        &mut out,
    );
    assert!(out
        .get("traceparent")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("0af7651916cd43dd8448eb211c80319c"));
    assert!(out
        .get("baggage")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("business.step=create-order"));
    client.end(200);
    span.end(201);
    let spans = exp.get_finished_spans().unwrap();
    let server = spans
        .iter()
        .find(|s| s.span_kind == SpanKind::Server)
        .unwrap();
    assert_eq!(
        flow_attrs(server),
        ["checkout", "create-order", "true"].map(String::from)
    );
    assert_eq!(
        server.span_context.trace_id().to_string(),
        "0af7651916cd43dd8448eb211c80319c"
    );
    assert_eq!(
        attr_map(&server.attributes)["http.response.status_code"],
        "201"
    );
}

#[test]
fn telemetry_over_plain_http_to_another_machine_warns() {
    use crate::control::plain_http_key_warning;
    let key = "flowhawk_ingest_abc";
    for ok in [
        "https://ingest.flowhawk.dev",
        "http://localhost:4318",
        "http://127.0.0.1:4318",
        "http://[::1]:4318",
    ] {
        assert_eq!(plain_http_key_warning(ok, key, false), None, "{ok}");
    }
    assert_eq!(
        plain_http_key_warning("http://otel-collector:4318", key, true),
        None
    );
    assert_eq!(
        plain_http_key_warning("http://otel-collector:4318", "", false),
        None
    );
    let why = plain_http_key_warning("http://otel-collector:4318", key, false).unwrap();
    assert!(
        why.starts_with("sending the ingest key to http://otel-collector:4318 over plain http"),
        "{why}"
    );
}

// ---------------------------------------------------------------- errors and the tracing bridge

#[cfg(feature = "tracing")]
#[test]
fn tracing_spans_and_events_reach_flowhawk_with_their_flow() {
    use tracing_subscriber::prelude::*;
    let _g = serial();
    set_applied("h", Some(config("")));
    let lexp = opentelemetry_sdk::logs::InMemoryLogExporter::default();
    let lp = opentelemetry_sdk::logs::SdkLoggerProvider::builder()
        .with_simple_exporter(lexp.clone())
        .build();
    crate::logs::set_logger_provider(Some(&lp));
    let (tp, exp) = provider("web", None);
    let sub = tracing_subscriber::registry().with(crate::tracing_bridge::layer_for(&tp));
    tracing::subscriber::with_default(sub, || {
        let req = http::Request::post("/checkout?x=1").body(()).unwrap();
        let span = crate::request_span(&req, Some("/checkout"));
        let _e = span.enter();
        tracing::info!(order = "o-1", "order placed");
        let e = std::io::Error::other("card declined");
        tracing::error!(
            error = &e as &(dyn std::error::Error + 'static),
            "charge failed"
        );
        let _inner = tracing::info_span!("load_cart").entered();
        crate::record_status(&span, 502);
    });
    crate::logs::set_logger_provider(None);
    let spans = exp.get_finished_spans().unwrap();
    let req = spans
        .iter()
        .find(|s| s.name == "POST /checkout")
        .expect("request span");
    assert_eq!(req.span_kind, SpanKind::Server);
    assert_eq!(flow_attrs(req)[0], "checkout");
    assert!(matches!(req.status, Status::Error { .. }));
    let inner = spans
        .iter()
        .find(|s| s.name == "load_cart")
        .expect("child span");
    assert_eq!(flow_attrs(inner)[0], "checkout");
    let logs = lexp.get_emitted_logs().unwrap();
    let placed = logs
        .iter()
        .find(|l| l.record.body().map(any_str).as_deref() == Some("order placed"))
        .unwrap_or_else(|| {
            panic!(
                "info event as a log: {:?}",
                logs.iter()
                    .map(|l| (l.record.body().map(any_str), log_attrs(&l.record)))
                    .collect::<Vec<_>>()
            )
        });
    let a = log_attrs(&placed.record);
    assert_eq!(a.get(ATTR_FLOW).map(String::as_str), Some("checkout"));
    assert_eq!(a.get("order").map(String::as_str), Some("o-1"));
    let failed = logs
        .iter()
        .find(|l| l.record.body().map(any_str).as_deref() == Some("charge failed"))
        .expect("error event as a log");
    let a = log_attrs(&failed.record);
    assert_eq!(
        a.get("exception.message").map(String::as_str),
        Some("card declined")
    );
    assert!(!a
        .get("exception.stacktrace")
        .cloned()
        .unwrap_or_default()
        .is_empty());
}

fn log_attrs(r: &opentelemetry_sdk::logs::SdkLogRecord) -> HashMap<String, String> {
    r.attributes_iter()
        .map(|(k, v)| (k.to_string(), any_str(v)))
        .collect()
}

#[test]
fn a_panic_is_a_fatal_log_and_logged_errors_carry_their_stack() {
    let _g = serial();
    set_applied("h", None);
    let lexp = opentelemetry_sdk::logs::InMemoryLogExporter::default();
    let lp = opentelemetry_sdk::logs::SdkLoggerProvider::builder()
        .with_simple_exporter(lexp.clone())
        .build();
    crate::logs::set_logger_provider(Some(&lp));
    let payload: Box<dyn std::any::Any + Send> = Box::new(String::from("index out of bounds"));
    assert_eq!(
        crate::errors::panic_message(payload.as_ref()),
        "index out of bounds"
    );
    crate::errors::report_panic(
        "index out of bounds",
        Some("src/main.rs:7".into()),
        "stack".into(),
    );
    let e = std::io::Error::other("timeout talking to stripe");
    crate::logs::emit_error(crate::logs::Level::Error, "charge failed", &e, vec![]);
    log::Log::log(
        crate::logs::logger(),
        &log::Record::builder()
            .level(log::Level::Error)
            .target("app")
            .args(format_args!("refund failed"))
            .key_values(&[("err", log::kv::Value::from_dyn_error(&e))])
            .build(),
    );
    crate::logs::set_logger_provider(None);
    let logs = lexp.get_emitted_logs().unwrap();
    assert_eq!(logs.len(), 3);
    let p = &logs[0].record;
    assert_eq!(
        p.severity_number(),
        Some(opentelemetry::logs::Severity::Fatal)
    );
    let a = log_attrs(p);
    assert_eq!(a["exception.type"], "panic");
    assert_eq!(a["error.mechanism"], "uncaught exception");
    assert_eq!(a["code.location"], "src/main.rs:7");
    let a = log_attrs(&logs[1].record);
    assert_eq!(a["exception.type"], "std::io::error::Error");
    assert_eq!(a["exception.message"], "timeout talking to stripe");
    assert!(!a["exception.stacktrace"].is_empty());
    let a = log_attrs(&logs[2].record);
    assert_eq!(a["exception.message"], "timeout talking to stripe");
}

#[cfg(feature = "tracing")]
#[test]
fn sqlx_queries_become_database_spans_in_their_request() {
    use tracing_subscriber::prelude::*;
    let _g = serial();
    set_applied("h", Some(config("")));
    let (tp, exp) = provider("web", None);
    // sqlx's SQLite driver runs queries on its own thread, which only a global subscriber reaches (as in an app).
    let sub = tracing_subscriber::registry().with(crate::tracing_bridge::layer_for(&tp));
    let _ = tracing::subscriber::set_global_default(sub);
    crate::set_sqlx_database("sqlite", Some("shop"));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        use sqlx::Connection as _;
        let req = http::Request::post("/checkout").body(()).unwrap();
        let span = crate::request_span(&req, Some("/checkout"));
        let _e = span.enter();
        let mut db = sqlx::SqliteConnection::connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("create table orders (id integer primary key, total integer not null)")
            .execute(&mut db)
            .await
            .unwrap();
        sqlx::query("insert into orders (total) values (?), (?)")
            .bind(12)
            .bind(30)
            .execute(&mut db)
            .await
            .unwrap();
        let rows = sqlx::query("select id from orders")
            .fetch_all(&mut db)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        db.close().await.unwrap();
    });
    crate::set_sqlx_database("other_sql", None);
    let spans = exp.get_finished_spans().unwrap();
    let req = spans
        .iter()
        .find(|s| s.name == "POST /checkout")
        .expect("request span");
    let insert = spans
        .iter()
        .find(|s| s.name == "INSERT")
        .unwrap_or_else(|| {
            panic!(
                "insert span: {:?}",
                spans.iter().map(|s| &s.name).collect::<Vec<_>>()
            )
        });
    let attr = |s: &opentelemetry_sdk::trace::SpanData, k: &str| {
        s.attributes
            .iter()
            .find(|kv| kv.key.as_str() == k)
            .map(|kv| kv.value.to_string())
    };
    assert_eq!(insert.span_kind, SpanKind::Client);
    assert_eq!(insert.parent_span_id, req.span_context.span_id());
    assert_eq!(attr(insert, "db.system.name").as_deref(), Some("sqlite"));
    assert_eq!(attr(insert, "db.namespace").as_deref(), Some("shop"));
    assert_eq!(
        attr(insert, "db.query.text").as_deref(),
        Some("insert into orders (total) values (?), (?)")
    );
    assert_eq!(
        attr(insert, "db.response.rows_affected").as_deref(),
        Some("2")
    );
    assert_eq!(flow_attrs(insert)[0], "checkout");
    let select = spans
        .iter()
        .find(|s| s.name == "SELECT")
        .expect("select span");
    assert_eq!(
        attr(select, "db.query.text").as_deref(),
        Some("select id from orders")
    );
    assert_eq!(
        attr(select, "db.response.rows_returned").as_deref(),
        Some("2")
    );
    assert!(select.end_time >= select.start_time);
}

#[test]
fn set_customer_and_record_error_reach_the_request_span_from_a_child() {
    let _g = serial();
    crate::request::clear();
    set_applied("h", Some(config("")));
    let (tp, exp) = provider("web", None);
    // Outside a request there is nothing to name.
    assert!(!crate::set_customer("u1"));
    assert!(!crate::record_error(&std::fmt::Error));
    let root = start(
        &tp,
        &Context::new(),
        "POST",
        SpanKind::Server,
        post("/checkout"),
    );
    let child = start(&tp, &root, "handler", SpanKind::Internal, vec![]);
    {
        let _in = child.clone().attach();
        assert!(!crate::set_customer("  "));
        assert!(crate::set_customer(" 42 "));
        let err = std::io::Error::other("card declined");
        assert!(crate::record_error(&err));
    }
    child.span().end();
    root.span().end();
    let spans = exp.get_finished_spans().unwrap();
    let handler = spans.iter().find(|s| s.name == "handler").unwrap();
    assert_eq!(attr_map(&handler.attributes)["user.id"], "42");
    // The request's own span gets both when it is exported.
    let req = spans.iter().find(|s| s.name != "handler").unwrap().clone();
    assert!(crate::tagging::span_failed(&req));
    let out = finalize(req, None, &dec(true, "error", 1));
    let a = attr_map(&out.attributes);
    assert_eq!(a["user.id"], "42");
    assert_eq!(a["business.entry"], "true");
    assert!(matches!(&out.status, Status::Error { description } if description == "card declined"));
    let ev = attr_map(&out.events.events[0].attributes);
    assert_eq!(ev["exception.message"], "card declined");
    assert_eq!(ev["exception.type"], "std::io::error::Error");
    // The request ended: its span is no longer held.
    assert_eq!(crate::request::held_requests(), 0);

    // On the request's own span it is written straight away.
    let job = start(&tp, &Context::new(), "job", SpanKind::Internal, vec![]);
    {
        let _in = job.clone().attach();
        assert!(crate::set_customer("acct-7"));
        assert!(crate::record_error(&std::fmt::Error));
    }
    job.span().end();
    let spans = exp.get_finished_spans().unwrap();
    let job = spans.iter().find(|s| s.name == "job").unwrap();
    assert_eq!(attr_map(&job.attributes)["user.id"], "acct-7");
    assert!(matches!(job.status, Status::Error { .. }));
}
