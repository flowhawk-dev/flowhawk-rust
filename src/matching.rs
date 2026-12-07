//! Matching spans to business steps: a port of `packages/schema/src/match.ts` (and the Go SDK's `match.go`), so a
//! Rust service tags the same spans as a Node, Python or Go one. Pinned by `packages/schema/match-vectors.json`.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use regex::Regex;

use crate::config::{BusinessMap, StepMatch};

/// What a step match looks at.
#[derive(Debug, Clone, Default)]
pub struct SpanFacts {
    pub service: String,
    pub method: String,
    /// Without the query string.
    pub path: String,
    pub span_name: String,
    pub queue: String,
    /// The span's start-time attributes as strings, for `where` matches.
    pub attributes: HashMap<String, String>,
}

/// The business flow and step a span belongs to.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct FlowStep {
    pub flow: String,
    pub step: String,
}

impl FlowStep {
    pub fn new(flow: impl Into<String>, step: impl Into<String>) -> Self {
        FlowStep {
            flow: flow.into(),
            step: step.into(),
        }
    }
}

const CACHE_MAX: usize = 4096;

fn cached(
    cache: &'static OnceLock<Mutex<HashMap<String, (String, Regex)>>>,
    key: &str,
    build: impl FnOnce() -> (String, Regex),
) -> (String, Regex) {
    let m = cache.get_or_init(|| Mutex::new(HashMap::new()));
    let mut m = m.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(v) = m.get(key) {
        return v.clone();
    }
    let v = build();
    if m.len() >= CACHE_MAX {
        m.clear();
    }
    m.insert(key.to_string(), v.clone());
    v
}

/// A route ("POST /orders/:id") as its method (may be empty) and path pattern.
fn compile_route(route: &str) -> (String, Regex) {
    static CACHE: OnceLock<Mutex<HashMap<String, (String, Regex)>>> = OnceLock::new();
    cached(&CACHE, route, || {
        let parts: Vec<&str> = route.split_whitespace().collect();
        let (method, path) = match parts.len() {
            0 => (String::new(), ""),
            1 => (String::new(), parts[0]),
            _ => (parts[0].to_uppercase(), parts[1]),
        };
        let segs: Vec<String> = path
            .split('/')
            .map(|s| {
                if s.starts_with(':') {
                    "[^/]+".to_string()
                } else if s == "*" {
                    ".*".to_string()
                } else {
                    regex::escape(s)
                }
            })
            .collect();
        (
            method,
            Regex::new(&format!("^{}/?$", segs.join("/"))).unwrap(),
        )
    })
}

fn opt(o: &Option<String>) -> &str {
    o.as_deref().unwrap_or("")
}

fn matches(m: &StepMatch, f: &SpanFacts) -> bool {
    if !opt(&m.service).is_empty() && opt(&m.service) != f.service {
        return false;
    }
    let route = opt(&m.route);
    if !route.is_empty() {
        if f.path.is_empty() {
            return false;
        }
        let (method, re) = compile_route(route);
        if !method.is_empty() && f.method.to_uppercase() != method {
            return false;
        }
        if !re.is_match(&f.path) {
            return false;
        }
    }
    if !opt(&m.span_name).is_empty() && opt(&m.span_name) != f.span_name {
        return false;
    }
    if !opt(&m.queue).is_empty() && opt(&m.queue) != f.queue {
        return false;
    }
    m.where_
        .iter()
        .all(|(k, v)| glob_match(v, f.attributes.get(k).map_or("", |s| s.as_str())))
}

/// `*` is any characters (`"*"` alone: the attribute is set); everything else matches itself.
pub fn glob_match(pattern: &str, value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    if !pattern.contains('*') {
        return pattern == value;
    }
    static CACHE: OnceLock<Mutex<HashMap<String, (String, Regex)>>> = OnceLock::new();
    let (_, re) = cached(&CACHE, pattern, || {
        let parts: Vec<String> = pattern.split('*').map(regex::escape).collect();
        (
            String::new(),
            Regex::new(&format!("(?s)^{}$", parts.join(".*"))).unwrap(),
        )
    });
    re.is_match(value)
}

/// A match with no route and no queue can start a step on a span inside a request.
fn inner_match(m: &StepMatch) -> bool {
    opt(&m.route).is_empty() && opt(&m.queue).is_empty()
}

/// Which matches a span that inherits no flow may take: "all" for a server, a consumer or a root internal span;
/// "inner" (span name and where only) for an internal span inside a request; "none" for client and producer spans.
pub fn entry_match(kind: &str, has_parent: bool) -> &'static str {
    match kind {
        "server" | "consumer" => "all",
        "internal" if has_parent => "inner",
        "internal" => "all",
        _ => "none",
    }
}

/// The first step in the map whose rules match the span, in map order.
pub fn match_step(m: &BusinessMap, f: &SpanFacts, inner: bool) -> Option<FlowStep> {
    for flow in &m.flows {
        for step in &flow.steps {
            for sm in &step.r#match {
                if (!inner || inner_match(sm)) && matches(sm, f) {
                    return Some(FlowStep::new(&flow.id, &step.id));
                }
            }
        }
    }
    None
}

/// The step a span that inherits a flow moves on to: a server request or queue consumer whose own match is another
/// step of the same flow. The caller's flow wins over a match in another flow; the inherited step stays where it is.
pub fn handoff_step(
    m: &BusinessMap,
    inherited: &FlowStep,
    kind: &str,
    f: &SpanFacts,
) -> Option<FlowStep> {
    if kind != "server" && kind != "consumer" {
        return None;
    }
    let flow = m.flows.iter().find(|fl| fl.id == inherited.flow)?;
    for step in &flow.steps {
        if step.r#match.iter().any(|sm| matches(sm, f)) {
            if step.id == inherited.step {
                return None;
            }
            return Some(FlowStep::new(&flow.id, &step.id));
        }
    }
    None
}

/// The baggage key for the time a flow started (epoch milliseconds), set at its first entry.
pub const ATTR_FLOW_START: &str = "business.flow.start";

/// The flow start a span carries on: whole epoch milliseconds, else 0 (missing, garbled or more than a minute ahead).
pub fn parse_flow_start(v: &str, now_ms: i64) -> i64 {
    if v.is_empty() || v.len() > 15 || !v.bytes().all(|c| c.is_ascii_digit()) {
        return 0;
    }
    match v.parse::<i64>() {
        Ok(n) if n > 0 && n <= now_ms + 60_000 => n,
        _ => 0,
    }
}

/// The end-to-end time of a step entry that continued a flow, never negative (clock skew).
pub fn flow_elapsed_ms(start_ms: f64, end_ms: f64) -> f64 {
    (end_ms - start_ms).max(0.0)
}

/// A run fails when its entry span is an error, or when one of its step's `failWhen` rules (all of a rule's
/// attributes, matched like `where`) matches the attributes it ended with.
pub fn step_failed(
    m: &BusinessMap,
    fs: &FlowStep,
    attrs: &HashMap<String, String>,
    is_error: bool,
) -> bool {
    if is_error {
        return true;
    }
    m.flows
        .iter()
        .filter(|f| f.id == fs.flow)
        .flat_map(|f| f.steps.iter())
        .filter(|s| s.id == fs.step)
        .any(|s| {
            s.fail_when.iter().any(|rule| {
                !rule.is_empty()
                    && rule
                        .iter()
                        .all(|(k, v)| glob_match(v, attrs.get(k).map_or("", |s| s.as_str())))
            })
        })
}
