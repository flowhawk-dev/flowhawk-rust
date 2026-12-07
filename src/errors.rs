//! Errors: what reaches Issues.
//!
//! - A panic is sent as a FATAL log with `exception.type` (`panic`), `exception.message`, `exception.stacktrace` (a
//!   backtrace of the panicking thread) and `error.mechanism` "uncaught exception", from a panic hook that `init`
//!   installs in front of the one that was set; the program then behaves exactly as before (the previous hook prints,
//!   the thread unwinds or the process aborts). `Options::no_panic_hook` leaves the hook alone.
//! - An error carried by a warn or error log (`log::error!(err:err = e; "charge failed")`, `logs::emit_error`, or a
//!   `tracing` event with an `error` field) gets `exception.type`, `exception.message` (with its `source()` chain) and
//!   the backtrace of the call that logged it.

use std::backtrace::Backtrace;
use std::sync::{Mutex, OnceLock};

use opentelemetry::logs::{AnyValue, Severity};
use opentelemetry::Context;

use crate::logs;

/// `exception.*` attributes for an error. `type_name` is the error's type when known (a generic caller passes
/// `std::any::type_name::<E>()`), else "Error".
pub(crate) fn exception_attributes(
    type_name: &str,
    err: &(dyn std::error::Error + 'static),
    stack: String,
) -> Vec<(String, AnyValue)> {
    let mut message = err.to_string();
    let mut src = err.source();
    while let Some(s) = src {
        message.push_str("\nCaused by: ");
        message.push_str(&s.to_string());
        src = s.source();
    }
    vec![
        (
            "exception.type".into(),
            AnyValue::from(type_name.to_string()),
        ),
        ("exception.message".into(), AnyValue::from(message)),
        ("exception.stacktrace".into(), AnyValue::from(stack)),
    ]
}

/// The backtrace of the current call, captured whatever RUST_BACKTRACE says (an issue needs a stack to group by).
pub(crate) fn call_stack() -> String {
    Backtrace::force_capture().to_string()
}

type Hook = Box<dyn Fn(&std::panic::PanicHookInfo<'_>) + Sync + Send + 'static>;

fn previous() -> &'static Mutex<Option<std::sync::Arc<Hook>>> {
    static P: OnceLock<Mutex<Option<std::sync::Arc<Hook>>>> = OnceLock::new();
    P.get_or_init(|| Mutex::new(None))
}

/// The message of a panic payload (`panic!("...")` gives a &str or a String).
pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "Box<dyn Any>".to_string()
    }
}

/// Sends one FATAL log for a panic. `flush` sends it before the process may end.
pub(crate) fn report_panic(message: &str, location: Option<String>, stack: String) {
    let thread = std::thread::current();
    let mut attrs = vec![
        ("exception.type".to_string(), AnyValue::from("panic")),
        (
            "exception.message".to_string(),
            AnyValue::from(message.to_string()),
        ),
        ("exception.stacktrace".to_string(), AnyValue::from(stack)),
        (
            "error.mechanism".to_string(),
            AnyValue::from("uncaught exception"),
        ),
        (
            "thread.name".to_string(),
            AnyValue::from(thread.name().unwrap_or("unnamed").to_string()),
        ),
    ];
    if let Some(at) = location {
        attrs.push(("code.location".to_string(), AnyValue::from(at)));
    }
    logs::emit_severity(
        &Context::current(),
        Severity::Fatal,
        "FATAL",
        "",
        &format!("panic: {message}"),
        attrs,
    );
    logs::flush();
}

/// Installs the panic hook once; the hook that was set before still runs after it.
pub(crate) fn install_panic_hook() {
    let mut prev = previous().lock().unwrap_or_else(|e| e.into_inner());
    if prev.is_some() {
        return;
    }
    let old: std::sync::Arc<Hook> = std::sync::Arc::new(std::panic::take_hook());
    *prev = Some(old.clone());
    drop(prev);
    std::panic::set_hook(Box::new(move |info| {
        // A panic inside the reporter must not recurse into it.
        thread_local!(static IN_HOOK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });
        if !IN_HOOK.with(|h| h.replace(true)) {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                report_panic(
                    &panic_message(info.payload()),
                    info.location()
                        .map(|l| format!("{}:{}", l.file(), l.line())),
                    call_stack(),
                )
            }));
            IN_HOOK.with(|h| h.set(false));
        }
        old(info);
    }));
}
