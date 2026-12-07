//! Per-process tail decision. Spans are buffered per trace until the trace's local root (no parent, or a remote
//! parent) ends; then the whole trace is kept or dropped by the flow's collection policy and forwarded to the export
//! processor. Same rules as the Node, Python and Go SDKs.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use opentelemetry::trace::{SpanId, Status, TraceId};
use opentelemetry::{Context, KeyValue, Value};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};
use opentelemetry_sdk::Resource;

use crate::config::{attribute_rules, current, Policy, RemoteConfig};
use crate::tagging::{attr_string, span_failed, ATTR_FLOW};

/// Spans kept and dropped, reported in the control-plane health message.
pub(crate) static KEPT: AtomicI64 = AtomicI64::new(0);
pub(crate) static DROPPED: AtomicI64 = AtomicI64::new(0);

/// The deterministic position of a trace id in [0, 1): every service decides the same for a trace.
pub fn trace_hash(id: TraceId) -> f64 {
    let h = format!("{id}");
    // The low 52 bits of the (random) trace id; exact in an f64.
    let n = u64::from_str_radix(&h[h.len() - 13..], 16).unwrap_or(0);
    n as f64 / (1u64 << 52) as f64
}

/// `Math.round`: halves round up.
fn js_round(x: f64) -> i64 {
    (x + 0.5).floor() as i64
}

/// The keep/drop decision for a trace (or one span of it).
#[derive(Debug, Clone, PartialEq)]
pub struct Decision {
    pub keep: bool,
    /// "error" | "slow" | "sampled" | "ai"
    pub reason: &'static str,
    pub sample_rate: i64,
}

const DROP: Decision = Decision {
    keep: false,
    reason: "",
    sample_rate: 0,
};

fn duration_ms(s: &SpanData) -> f64 {
    s.end_time
        .duration_since(s.start_time)
        .unwrap_or(Duration::ZERO)
        .as_nanos() as f64
        / 1e6
}

/// The keep/drop decision for one trace. `None` policy means no config yet: keep everything.
pub fn decide(
    id: TraceId,
    spans: &[SpanData],
    root: Option<&SpanData>,
    p: Option<&Policy>,
    rate: f64,
) -> Decision {
    let Some(p) = p else {
        return Decision {
            keep: true,
            reason: "sampled",
            sample_rate: 1,
        };
    };
    let errored = spans.iter().any(span_failed);
    if !p.traces.enabled {
        return if errored {
            Decision {
                keep: true,
                reason: "error",
                sample_rate: 1,
            }
        } else {
            DROP
        };
    }
    if errored && p.traces.keep_errors {
        return Decision {
            keep: true,
            reason: "error",
            sample_rate: 1,
        };
    }
    if let (Some(r), Some(slow)) = (root, p.traces.keep_slower_than_ms) {
        if duration_ms(r) > slow {
            return Decision {
                keep: true,
                reason: "slow",
                sample_rate: 1,
            };
        }
    }
    if rate > 0.0 && trace_hash(id) < rate {
        return Decision {
            keep: true,
            reason: "sampled",
            sample_rate: js_round(1.0 / rate).max(1),
        };
    }
    DROP
}

/// Spans of an AI run: model calls, and an agent's tool calls and agent spans. They are small and carry the AI cost and
/// the steps of an agent run, so each one is kept, at weight 1, whatever the trace's decision (same rule in every SDK).
pub(crate) fn is_ai_span(s: &SpanData) -> bool {
    let a = &s.attributes;
    !attr_string(
        a,
        &[
            "gen_ai.system",
            "gen_ai.provider.name",
            "gen_ai.tool.name",
            "ai.toolCall.name",
        ],
    )
    .is_empty()
        || matches!(
            attr_string(a, &["gen_ai.operation.name"]).as_str(),
            "execute_tool" | "invoke_agent" | "create_agent" | "invoke_workflow"
        )
        || matches!(
            attr_string(a, &["traceloop.span.kind"]).as_str(),
            "tool" | "agent" | "workflow"
        )
}

fn span_decision(s: &SpanData, d: &Decision) -> Decision {
    if !is_ai_span(s) {
        return d.clone();
    }
    Decision {
        keep: true,
        reason: if d.keep { d.reason } else { "ai" },
        sample_rate: 1,
    }
}

/// An ended span with the policy's drop and redact (the default redaction without one) and the decision's tags
/// applied. A run its step's rules failed (failWhen) is exported as an error, so traces agree with the step metrics.
pub(crate) fn finalize(mut s: SpanData, p: Option<&Policy>, d: &Decision) -> SpanData {
    let reason = if d.reason.is_empty() {
        "sampled"
    } else {
        d.reason
    };
    crate::request::apply_marks(&mut s);
    let (drop, redact) = attribute_rules(p);
    let failed = span_failed(&s);
    s.attributes.retain(|a| {
        let k = a.key.as_str();
        k != "SampleRate" && k != "flowhawk.keep_reason" && !drop.iter().any(|d| d == k)
    });
    for a in s.attributes.iter_mut() {
        if redact.iter().any(|r| r == a.key.as_str()) {
            a.value = Value::from("[redacted]");
        }
    }
    s.attributes
        .push(KeyValue::new("SampleRate", d.sample_rate.to_string()));
    // With no config yet nothing was decided: no keep reason, so a collector with the config applies its rules.
    if p.is_some() {
        s.attributes
            .push(KeyValue::new("flowhawk.keep_reason", reason));
    }
    if failed && !matches!(s.status, Status::Error { .. }) {
        s.status = Status::error("failed by the step's failWhen rule");
    }
    s
}

fn is_local_root(s: &SpanData) -> bool {
    s.parent_span_id == SpanId::INVALID || s.parent_span_is_remote
}

struct Pending {
    first_at: Instant,
    spans: Vec<SpanData>,
}

struct Decided {
    d: Decision,
    flow: String,
    at: Instant,
}

struct Settled {
    spans: Vec<SpanData>,
    d: Decision,
    flow: String,
}

struct State {
    pending: HashMap<TraceId, Pending>,
    order: VecDeque<TraceId>,
    decided: HashMap<TraceId, Decided>,
}

type ConfigFn = Arc<dyn Fn() -> Option<Arc<RemoteConfig>> + Send + Sync>;

struct Inner {
    next: Box<dyn SpanProcessor>,
    max_traces: usize,
    max_spans: usize,
    max_age: Duration,
    config: ConfigFn,
    state: Mutex<State>,
}

/// Buffers spans per trace and forwards the kept ones, finalized, to the next processor.
pub(crate) struct TailSampler {
    inner: Arc<Inner>,
    sweep: bool,
    started: std::sync::Once,
    stop: Mutex<Option<Sender<()>>>,
}

impl std::fmt::Debug for TailSampler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TailSampler")
    }
}

impl TailSampler {
    /// Wraps the export processor. `config` defaults to the applied remote config; `sweep` starts the background
    /// sweep that settles traces whose root never ends locally.
    pub(crate) fn new(next: Box<dyn SpanProcessor>, config: Option<ConfigFn>, sweep: bool) -> Self {
        let inner = Arc::new(Inner {
            next,
            max_traces: 5000,
            max_spans: 500,
            max_age: Duration::from_secs(30),
            config: config.unwrap_or_else(|| Arc::new(current)),
            state: Mutex::new(State {
                pending: HashMap::new(),
                order: VecDeque::new(),
                decided: HashMap::new(),
            }),
        });
        TailSampler {
            inner,
            sweep,
            started: std::sync::Once::new(),
            stop: Mutex::new(None),
        }
    }

    /// Starts the sweep on the first span, after the provider has set the resource (which needs the only reference).
    fn start_sweep(&self) {
        if !self.sweep {
            return;
        }
        self.started.call_once(|| {
            let (tx, rx) = mpsc::channel::<()>();
            let weak = Arc::downgrade(&self.inner);
            let _ = std::thread::Builder::new()
                .name("flowhawk-tail".into())
                .spawn(move || loop {
                    match rx.recv_timeout(Duration::from_secs(1)) {
                        Err(RecvTimeoutError::Timeout) => {}
                        _ => return,
                    }
                    let Some(inner) = weak.upgrade() else { return };
                    // Never take the host app down.
                    let _ =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| inner.sweep()));
                });
            *self.stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        });
    }

    #[cfg(test)]
    pub(crate) fn buffered(&self) -> usize {
        self.inner.state.lock().unwrap().pending.len()
    }
}

impl Inner {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes the decision for a buffered trace. Called with the state locked.
    /// `root_is_last`: the trace's local root just ended (the last buffered span).
    fn settle(&self, st: &mut State, tid: TraceId, root_is_last: bool) -> Settled {
        let mut p = st.pending.remove(&tid).unwrap_or(Pending {
            first_at: Instant::now(),
            spans: vec![],
        });
        if let Some(i) = st.order.iter().position(|t| *t == tid) {
            st.order.remove(i);
        }
        let cfg = (self.config)();
        let root = if root_is_last { p.spans.last() } else { None };
        let flow = match root {
            Some(r) => attr_string(&r.attributes, &[ATTR_FLOW]),
            None => p
                .spans
                .iter()
                .map(|s| attr_string(&s.attributes, &[ATTR_FLOW]))
                .find(|f| !f.is_empty())
                .unwrap_or_default(),
        };
        let (policy, rate) = match &cfg {
            Some(c) => (
                Some(c.policy_for(&flow)),
                c.rate_for(&flow, SystemTime::now()),
            ),
            None => (None, 1.0),
        };
        let d = decide(tid, &p.spans, root, policy, rate);
        if st.decided.len() >= self.max_traces * 4 {
            if let Some(k) = st.decided.keys().next().copied() {
                st.decided.remove(&k);
            }
        }
        st.decided.insert(
            tid,
            Decided {
                d: d.clone(),
                flow: flow.clone(),
                at: Instant::now(),
            },
        );
        Settled {
            spans: std::mem::take(&mut p.spans),
            d,
            flow,
        }
    }

    fn emit(&self, x: Settled) {
        let cfg = (self.config)();
        let p = cfg.as_ref().map(|c| c.policy_for(&x.flow));
        for s in x.spans {
            let sd = span_decision(&s, &x.d);
            if !sd.keep {
                DROPPED.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            KEPT.fetch_add(1, Ordering::Relaxed);
            self.next.on_end(finalize(s, p, &sd));
        }
    }

    fn on_end(&self, s: SpanData) {
        let mut out = vec![];
        {
            let mut st = self.lock();
            let tid = s.span_context.trace_id();
            if let Some(late) = st.decided.get(&tid) {
                out.push(Settled {
                    spans: vec![s],
                    d: late.d.clone(),
                    flow: late.flow.clone(),
                });
            } else {
                if !st.pending.contains_key(&tid) {
                    if st.pending.len() >= self.max_traces {
                        if let Some(oldest) = st.order.front().copied() {
                            out.push(self.settle(&mut st, oldest, false));
                        }
                    }
                    st.pending.insert(
                        tid,
                        Pending {
                            first_at: Instant::now(),
                            spans: vec![],
                        },
                    );
                    st.order.push_back(tid);
                }
                let root = is_local_root(&s);
                let p = st.pending.get_mut(&tid).expect("pending trace");
                p.spans.push(s);
                if root || p.spans.len() >= self.max_spans {
                    out.push(self.settle(&mut st, tid, root));
                }
            }
        }
        for x in out {
            self.emit(x);
        }
    }

    fn sweep(&self) {
        let now = Instant::now();
        let mut out = vec![];
        {
            let mut st = self.lock();
            let old: Vec<TraceId> = st
                .order
                .iter()
                .copied()
                .filter(|t| {
                    st.pending
                        .get(t)
                        .is_some_and(|p| now - p.first_at > self.max_age)
                })
                .collect();
            for tid in old {
                out.push(self.settle(&mut st, tid, false));
            }
            let max_age = self.max_age;
            st.decided.retain(|_, d| now - d.at <= max_age);
        }
        for x in out {
            self.emit(x);
        }
    }

    fn settle_all(&self) {
        let mut out = vec![];
        {
            let mut st = self.lock();
            let all: Vec<TraceId> = st.order.iter().copied().collect();
            for tid in all {
                out.push(self.settle(&mut st, tid, false));
            }
        }
        for x in out {
            self.emit(x);
        }
    }
}

impl SpanProcessor for TailSampler {
    fn on_start(&self, span: &mut Span, cx: &Context) {
        self.inner.next.on_start(span, cx);
    }

    fn on_end(&self, span: SpanData) {
        self.start_sweep();
        self.inner.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.settle_all();
        self.inner.next.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        if let Some(tx) = self.stop.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = tx.send(());
        }
        self.inner.settle_all();
        self.inner.next.shutdown_with_timeout(timeout)
    }

    fn set_resource(&mut self, resource: &Resource) {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.next.set_resource(resource);
        }
    }
}
