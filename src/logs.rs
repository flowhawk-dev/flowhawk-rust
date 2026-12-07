//! Logs: records sent to OpenTelemetry, correlated with the active span and its business flow and filtered by the
//! flow's collection policy (level, drop and redact) before they are created, so a redacted value never leaves the
//! process. Works with the `log` crate (`flowhawk::logs::install()`, or `logger()` inside your own logger) and directly
//! through `emit`.
//!
//! ```no_run
//! flowhawk::logs::install(log::LevelFilter::Info).unwrap();
//! log::info!(order_id = 42; "order placed");
//! ```

use std::sync::{OnceLock, RwLock};

use opentelemetry::logs::{AnyValue, LogRecord as _, Logger as _, LoggerProvider as _, Severity};
use opentelemetry::{Context, Key};
use opentelemetry_sdk::logs::{SdkLogger, SdkLoggerProvider};

use crate::config::{attribute_rules, policy_now, Policy};
use crate::tagging::{flow_of, ATTR_FLOW, ATTR_STEP};

/// A log level, as the policy names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    fn rank_of(policy_level: &str) -> Level {
        match policy_level {
            "debug" => Level::Debug,
            "warn" => Level::Warn,
            "error" => Level::Error,
            _ => Level::Info,
        }
    }

    fn severity(self) -> (Severity, &'static str) {
        match self {
            Level::Trace => (Severity::Trace, "TRACE"),
            Level::Debug => (Severity::Debug, "DEBUG"),
            Level::Info => (Severity::Info, "INFO"),
            Level::Warn => (Severity::Warn, "WARN"),
            Level::Error => (Severity::Error, "ERROR"),
        }
    }
}

impl From<log::Level> for Level {
    fn from(l: log::Level) -> Self {
        match l {
            log::Level::Trace => Level::Trace,
            log::Level::Debug => Level::Debug,
            log::Level::Info => Level::Info,
            log::Level::Warn => Level::Warn,
            log::Level::Error => Level::Error,
        }
    }
}

fn sdk_logger() -> &'static RwLock<Option<SdkLogger>> {
    static L: OnceLock<RwLock<Option<SdkLogger>>> = OnceLock::new();
    L.get_or_init(|| RwLock::new(None))
}

fn provider() -> &'static RwLock<Option<SdkLoggerProvider>> {
    static P: OnceLock<RwLock<Option<SdkLoggerProvider>>> = OnceLock::new();
    P.get_or_init(|| RwLock::new(None))
}

/// Sets the provider records go to (`init` does this); `None` stops sending.
pub(crate) fn set_logger_provider(p: Option<&SdkLoggerProvider>) {
    *sdk_logger().write().unwrap_or_else(|e| e.into_inner()) = p.map(|p| p.logger("flowhawk-sdk"));
    *provider().write().unwrap_or_else(|e| e.into_inner()) = p.cloned();
}

/// No config yet: everything goes out (still with the default redaction).
pub(crate) fn log_allowed(level: Level, p: Option<&Policy>) -> bool {
    p.map_or(true, |p| {
        p.logs.enabled && level >= Level::rank_of(&p.logs.level)
    })
}

/// The attributes a record keeps under the policy: dropped ones left out, redacted ones replaced.
pub(crate) fn filter_attributes(
    attrs: Vec<(String, AnyValue)>,
    p: Option<&Policy>,
) -> Vec<(String, AnyValue)> {
    let (drop, redact) = attribute_rules(p);
    attrs
        .into_iter()
        .filter(|(k, _)| !drop.iter().any(|d| d == k))
        .map(|(k, v)| {
            if redact.contains(&k) {
                (k, AnyValue::from("[redacted]"))
            } else {
                (k, v)
            }
        })
        .collect()
}

/// Sends one log record to Flowhawk, in the current context's flow and filtered by its policy.
pub fn emit(level: Level, message: &str, attributes: Vec<(String, AnyValue)>) {
    emit_in(&Context::current(), level, "", message, attributes);
}

/// Sends a warn or error record that carries an error: `exception.type` (`E`'s type name), `exception.message` (with
/// its `source()` chain) and the backtrace of this call, so it shows in Issues.
pub fn emit_error<E: std::error::Error + 'static>(
    level: Level,
    message: &str,
    err: &E,
    mut attributes: Vec<(String, AnyValue)>,
) {
    attributes.extend(crate::errors::exception_attributes(
        std::any::type_name::<E>(),
        err,
        crate::errors::call_stack(),
    ));
    emit(level, message, attributes);
}

pub(crate) fn emit_in(
    cx: &Context,
    level: Level,
    target: &str,
    message: &str,
    attributes: Vec<(String, AnyValue)>,
) {
    let fs = flow_of(cx);
    let p = policy_now(fs.as_ref().map_or("", |f| f.flow.as_str()));
    if !log_allowed(level, p.as_ref()) {
        return;
    }
    let (sev, text) = level.severity();
    write(cx, sev, text, target, message, attributes, fs, p.as_ref());
}

/// A record at a severity the levels don't name (FATAL for a panic): never dropped by the level, still redacted.
pub(crate) fn emit_severity(
    cx: &Context,
    sev: Severity,
    text: &'static str,
    target: &str,
    message: &str,
    attributes: Vec<(String, AnyValue)>,
) {
    let fs = flow_of(cx);
    let p = policy_now(fs.as_ref().map_or("", |f| f.flow.as_str()));
    write(cx, sev, text, target, message, attributes, fs, p.as_ref());
}

/// Exports what the logger holds now.
pub(crate) fn flush() {
    if let Some(p) = provider()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
    {
        let _ = p.force_flush();
    }
}

#[allow(clippy::too_many_arguments)]
fn write(
    cx: &Context,
    sev: Severity,
    text: &'static str,
    target: &str,
    message: &str,
    attributes: Vec<(String, AnyValue)>,
    fs: Option<crate::matching::FlowStep>,
    p: Option<&Policy>,
) {
    let guard = sdk_logger().read().unwrap_or_else(|e| e.into_inner());
    let Some(logger) = guard.as_ref() else { return };
    let mut r = logger.create_log_record();
    r.set_severity_number(sev);
    r.set_severity_text(text);
    r.set_body(AnyValue::from(message.to_string()));
    if !target.is_empty() {
        r.set_target(target.to_string());
    }
    for (k, v) in filter_attributes(attributes, p) {
        r.add_attribute(Key::new(k), v);
    }
    if let Some(fs) = fs {
        r.add_attribute(ATTR_FLOW, fs.flow);
        r.add_attribute(ATTR_STEP, fs.step);
    }
    let _guard = cx.clone().attach(); // the SDK takes the trace context from the current context
    logger.emit(r);
}

struct KvCollect(Vec<(String, AnyValue)>);

impl<'kvs> log::kv::VisitSource<'kvs> for KvCollect {
    fn visit_pair(
        &mut self,
        key: log::kv::Key<'kvs>,
        value: log::kv::Value<'kvs>,
    ) -> Result<(), log::kv::Error> {
        if let Some(err) = value.to_borrowed_error() {
            // An error value (log::error!(err:err = e; "...")) becomes exception.* instead of a string.
            self.0.extend(crate::errors::exception_attributes(
                "Error",
                err,
                crate::errors::call_stack(),
            ));
            return Ok(());
        }
        let v = if let Some(b) = value.to_bool() {
            AnyValue::from(b)
        } else if let Some(i) = value.to_i64() {
            AnyValue::from(i)
        } else if let Some(f) = value.to_f64() {
            AnyValue::from(f)
        } else {
            AnyValue::from(value.to_string())
        };
        self.0.push((key.to_string(), v));
        Ok(())
    }
}

/// A `log::Log` that sends records to Flowhawk (and to stderr when `FLOWHAWK_LOG_CONSOLE=1`).
#[derive(Debug)]
pub struct FlowhawkLogger {
    console: bool,
}

impl log::Log for FlowhawkLogger {
    fn enabled(&self, _metadata: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        // The SDK's own dependencies (the OTLP exporter's HTTP client) must not feed their logs back in.
        let target = record.target();
        if ["reqwest", "hyper", "h2", "rustls", "ureq", "opentelemetry"]
            .iter()
            .any(|t| target.starts_with(t))
        {
            return;
        }
        if self.console {
            eprintln!("{} {} {}", record.level(), target, record.args());
        }
        let mut kv = KvCollect(vec![]);
        let _ = record.key_values().visit(&mut kv);
        emit_in(
            &Context::current(),
            record.level().into(),
            target,
            &record.args().to_string(),
            kv.0,
        );
    }

    fn flush(&self) {}
}

/// The logger for the `log` crate; use it inside your own `log::Log` to keep your output and add Flowhawk's.
pub fn logger() -> &'static FlowhawkLogger {
    static L: OnceLock<FlowhawkLogger> = OnceLock::new();
    L.get_or_init(|| FlowhawkLogger {
        console: std::env::var("FLOWHAWK_LOG_CONSOLE").is_ok_and(|v| v == "1"),
    })
}

/// Installs the Flowhawk logger as the `log` crate's logger, at most at `max` level.
pub fn install(max: log::LevelFilter) -> Result<(), log::SetLoggerError> {
    log::set_logger(logger())?;
    log::set_max_level(max);
    Ok(())
}
