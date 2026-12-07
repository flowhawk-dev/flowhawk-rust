//! Naming the customer and recording a handled error on the request that is running.
//!
//! Per trace, one span stands for the request in this process: its entry span when it has one, else the first span
//! this process started for the trace (a server request, a consumer, a job). `set_customer` and `record_error` write
//! there, because that is the span the customer page and the flow's failure count read. Same in every SDK. A Rust
//! span can only be written through its own context, so what is meant for a request span that isn't the active one
//! is kept as a mark and applied when the span is exported (`apply_marks`, called by the tail sampler's `finalize`).

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};
use std::time::SystemTime;

use opentelemetry::trace::{Event, SpanId, Status, TraceContextExt, TraceId};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::trace::SpanData;

/// The attribute `set_customer` writes.
pub const ATTR_CUSTOMER: &str = "user.id";

const MARKS_MAX: usize = 10_000;

#[derive(Default, Clone)]
struct Marks {
    customer: Option<String>,
    /// Exception type, message and when it was recorded.
    error: Option<(String, String, SystemTime)>,
}

#[derive(Default)]
struct Requests {
    by_trace: HashMap<TraceId, SpanId>,
    marks: HashMap<SpanId, Marks>,
    order: VecDeque<SpanId>,
}

fn requests() -> &'static Mutex<Requests> {
    static R: OnceLock<Mutex<Requests>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(Requests::default()))
}

fn lock() -> std::sync::MutexGuard<'static, Requests> {
    requests().lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn remember_request(trace: TraceId, span: SpanId, local_root: bool, entry: bool) {
    if entry || local_root {
        lock().by_trace.insert(trace, span);
    }
}

pub(crate) fn forget_request(trace: TraceId, span: SpanId) {
    let mut r = lock();
    if r.by_trace.get(&trace) == Some(&span) {
        r.by_trace.remove(&trace);
    }
}

#[cfg(test)]
pub(crate) fn held_requests() -> usize {
    lock().by_trace.len()
}

fn mark(r: &mut Requests, id: SpanId, f: impl FnOnce(&mut Marks)) {
    if !r.marks.contains_key(&id) {
        r.order.push_back(id);
        if r.order.len() > MARKS_MAX {
            if let Some(old) = r.order.pop_front() {
                r.marks.remove(&old);
            }
        }
    }
    f(r.marks.entry(id).or_default());
}

/// The request span held for the active span's trace, when it is another span than the active one.
fn other_request_span(cx: &Context) -> Option<SpanId> {
    let sc = cx.span().span_context().clone();
    let held = lock().by_trace.get(&sc.trace_id()).copied()?;
    (held != sc.span_id()).then_some(held)
}

/// Names the customer the running request is for (a user, an account, a tenant: whatever your app calls one), as
/// `user.id` on the request's span. Their page then lists this request, and an issue counts them among the people it
/// hit. Send an id, not an email address or a name. `false` when no request is running or the id is empty.
pub fn set_customer(id: &str) -> bool {
    let id = id.trim();
    let cx = Context::current();
    let span = cx.span();
    if id.is_empty() || !span.span_context().is_valid() || !span.is_recording() {
        return false;
    }
    span.set_attribute(KeyValue::new(ATTR_CUSTOMER, id.to_string()));
    if let Some(req) = other_request_span(&cx) {
        mark(&mut lock(), req, |m| m.customer = Some(id.to_string()));
    }
    true
}

/// Records an error your code handled (so nothing returned it to the server) on the running request: it becomes an
/// issue, and the request counts as failed. `false` when no request is running.
pub fn record_error<E: std::error::Error + ?Sized>(err: &E) -> bool {
    let cx = Context::current();
    let span = cx.span();
    if !span.span_context().is_valid() || !span.is_recording() {
        return false;
    }
    let (kind, message) = (std::any::type_name::<E>().to_string(), err.to_string());
    match other_request_span(&cx) {
        Some(req) => mark(&mut lock(), req, |m| {
            m.error = Some((kind, message, SystemTime::now()))
        }),
        None => {
            span.add_event("exception", exception_attributes(&kind, &message));
            span.set_status(Status::error(message));
        }
    }
    true
}

fn exception_attributes(kind: &str, message: &str) -> Vec<KeyValue> {
    vec![
        KeyValue::new("exception.type", kind.to_string()),
        KeyValue::new("exception.message", message.to_string()),
    ]
}

/// An error was recorded for this span from one of its children and is still to be applied.
pub(crate) fn error_marked(id: SpanId) -> bool {
    lock().marks.get(&id).is_some_and(|m| m.error.is_some())
}

/// Writes what `set_customer` and `record_error` kept for this span onto it, once.
pub(crate) fn apply_marks(s: &mut SpanData) {
    let Some(m) = lock().marks.remove(&s.span_context.span_id()) else {
        return;
    };
    if let Some(c) = m.customer {
        s.attributes.retain(|a| a.key.as_str() != ATTR_CUSTOMER);
        s.attributes.push(KeyValue::new(ATTR_CUSTOMER, c));
    }
    if let Some((kind, message, at)) = m.error {
        s.events.events.push(Event::new(
            "exception",
            at,
            exception_attributes(&kind, &message),
            0,
        ));
        s.status = Status::error(message);
    }
}

#[cfg(test)]
pub(crate) fn clear() {
    let mut r = lock();
    r.by_trace.clear();
    r.marks.clear();
    r.order.clear();
}
