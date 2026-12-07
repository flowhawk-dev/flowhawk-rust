//! LLM calls as OpenTelemetry `gen_ai` CLIENT spans. Prompts and completions are recorded only when the flow's policy
//! turns on `llm.capturePrompts` (off by default and before any config).
//!
//! ```no_run
//! use flowhawk::llm::{trace_llm, LlmRequest, LlmResult};
//! let mut call = trace_llm(LlmRequest { system: "anthropic".into(), model: "claude-haiku-5-5".into(), input: "Hi".into(), ..Default::default() });
//! // ... call the model inside call.context() ...
//! call.record(LlmResult { output: "Hello".into(), input_tokens: 12, output_tokens: 80, finish_reason: "end_turn".into(), ..Default::default() });
//! call.end(); // or call.fail(&err)
//! ```

use std::borrow::Cow;

use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer as _};
use opentelemetry::{global, Array, Context, KeyValue, StringValue, Value};

use crate::config::policy_now;
use crate::tagging::flow_of;

/// Describes a model call.
#[derive(Debug, Clone, Default)]
pub struct LlmRequest {
    /// `gen_ai.system`, e.g. "anthropic".
    pub system: String,
    pub model: String,
    /// Default "chat".
    pub operation: String,
    /// Recorded only with capturePrompts.
    pub input: String,
    pub max_tokens: i64,
    pub temperature: Option<f64>,
}

/// What a model call returned.
#[derive(Debug, Clone, Default)]
pub struct LlmResult {
    /// Recorded only with capturePrompts.
    pub output: String,
    pub response_model: String,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub finish_reason: String,
}

/// An open `gen_ai` span.
#[derive(Debug)]
pub struct LlmCall {
    cx: Context,
    model: String,
    response_model: String,
    capture: bool,
}

/// Starts a `gen_ai` span named "<operation> <model>" in the current context. End it with `LlmCall::end`.
pub fn trace_llm(r: LlmRequest) -> LlmCall {
    trace_llm_in(&Context::current(), r)
}

/// `trace_llm` with an explicit parent context.
pub fn trace_llm_in(parent: &Context, r: LlmRequest) -> LlmCall {
    let op = if r.operation.is_empty() {
        "chat".to_string()
    } else {
        r.operation.clone()
    };
    let flow = flow_of(parent).map(|f| f.flow).unwrap_or_default();
    let capture = policy_now(&flow).is_some_and(|p| p.capture_prompts);
    let mut attrs = vec![
        KeyValue::new("gen_ai.system", r.system.clone()),
        KeyValue::new("gen_ai.request.model", r.model.clone()),
        KeyValue::new("gen_ai.operation.name", op.clone()),
    ];
    if r.max_tokens > 0 {
        attrs.push(KeyValue::new("gen_ai.request.max_tokens", r.max_tokens));
    }
    if let Some(t) = r.temperature {
        attrs.push(KeyValue::new("gen_ai.request.temperature", t));
    }
    if capture && !r.input.is_empty() {
        attrs.push(KeyValue::new("gen_ai.prompt", r.input.clone()));
    }
    let tracer = global::tracer("flowhawk-sdk");
    let span = tracer
        .span_builder(Cow::Owned(format!("{op} {}", r.model)))
        .with_kind(SpanKind::Client)
        .with_attributes(attrs)
        .start_with_context(&tracer, parent);
    LlmCall {
        cx: parent.with_span(span),
        model: r.model,
        response_model: String::new(),
        capture,
    }
}

impl LlmCall {
    /// The context that carries the span; run the model call in it.
    pub fn context(&self) -> &Context {
        &self.cx
    }

    /// Records the response on the span (the completion only with capturePrompts).
    pub fn record(&mut self, r: LlmResult) {
        let span = self.cx.span();
        if !r.response_model.is_empty() {
            self.response_model = r.response_model;
        }
        if r.input_tokens > 0 {
            span.set_attribute(KeyValue::new("gen_ai.usage.input_tokens", r.input_tokens));
        }
        if r.output_tokens > 0 {
            span.set_attribute(KeyValue::new("gen_ai.usage.output_tokens", r.output_tokens));
        }
        if !r.finish_reason.is_empty() {
            span.set_attribute(KeyValue::new(
                "gen_ai.response.finish_reasons",
                Value::Array(Array::String(vec![StringValue::from(r.finish_reason)])),
            ));
        }
        if self.capture && !r.output.is_empty() {
            span.set_attribute(KeyValue::new("gen_ai.completion", r.output));
        }
    }

    /// Ends the span after a successful call.
    pub fn end(self) {
        let span = self.cx.span();
        let m = if self.response_model.is_empty() {
            self.model.clone()
        } else {
            self.response_model.clone()
        };
        span.set_attribute(KeyValue::new("gen_ai.response.model", m));
        span.end();
    }

    /// Ends the span as failed with `err`; `error.type` is the error's type name.
    pub fn fail<E: std::error::Error>(self, err: &E) {
        let span = self.cx.span();
        let name = std::any::type_name::<E>();
        let short = name.split('<').next().unwrap_or(name);
        span.set_attribute(KeyValue::new(
            "error.type",
            short.rsplit("::").next().unwrap_or(short).to_string(),
        ));
        span.record_error(err);
        span.set_status(Status::error(err.to_string()));
        span.end();
    }
}
