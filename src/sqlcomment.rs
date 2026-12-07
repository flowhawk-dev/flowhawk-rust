//! SQL comment tags (sqlcommenter format) for query insights: the flow, step and service that sent a query, and the
//! `traceparent` on sampled traces only, appended as a trailing comment. Same as the Node, Python and Go SDKs. The
//! Flowhawk collector reads them from `pg_stat_activity`, so database load and lock waits split by flow. Tag a query
//! with `tag_sql` before you send it:
//!
//! ```no_run
//! let sql = flowhawk::tag_sql("SELECT * FROM orders WHERE id = $1");
//! ```

use std::fmt::Write as _;
use std::sync::{OnceLock, RwLock};

use opentelemetry::Context;
use regex::Regex;

use crate::config::rate_now;
use crate::tagging::{active_span_context, flow_of};
use crate::tail::trace_hash;

struct State {
    on: bool,
    service: String,
}

fn state() -> &'static RwLock<State> {
    static S: OnceLock<RwLock<State>> = OnceLock::new();
    S.get_or_init(|| {
        RwLock::new(State {
            on: true,
            service: String::new(),
        })
    })
}

/// Turns the tags on or off and sets the service name they carry (`init` does this).
pub fn set_sql_comments(on: bool, service: &str) {
    let mut s = state().write().unwrap_or_else(|e| e.into_inner());
    s.on = on;
    s.service = service.to_string();
}

/// `encodeURIComponent` as JavaScript does it, then single quotes escaped (sqlcommenter).
fn sql_enc(v: &str) -> String {
    let mut b = String::new();
    for c in v.bytes() {
        if c.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&c) {
            b.push(c as char);
        } else {
            let _ = write!(b, "%{c:02X}");
        }
    }
    b.replace('\'', "\\'")
}

/// The comment for `cx`, e.g. `/*flow='checkout',service='api',step='pay'*/`, or empty outside a flow and trace.
pub fn sql_comment(cx: &Context) -> String {
    let service = state()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .service
        .clone();
    let fs = flow_of(cx);
    let mut tags = vec![];
    if let Some(fs) = &fs {
        tags.push(format!("flow='{}'", sql_enc(&fs.flow)));
    }
    if !service.is_empty() {
        tags.push(format!("service='{}'", sql_enc(&service)));
    }
    if let Some(fs) = &fs {
        tags.push(format!("step='{}'", sql_enc(&fs.step)));
    }
    if let Some(sc) = active_span_context(cx) {
        if trace_hash(sc.trace_id()) < rate_now(fs.as_ref().map_or("", |f| f.flow.as_str())) {
            tags.push(format!(
                "traceparent='00-{}-{}-{:02x}'",
                sc.trace_id(),
                sc.span_id(),
                sc.trace_flags().to_u8() & 1
            ));
        }
    }
    if fs.is_none() && tags.len() < 2 {
        return String::new(); // only the service name: not worth changing the query text
    }
    format!("/*{}*/", tags.join(","))
}

/// Appends the comment tags for the current context to a query, before a trailing semicolon. A query that already has
/// tags, or tags turned off (`FLOWHAWK_SQL_COMMENTS=off`), is left as it is.
pub fn tag_sql(sql: &str) -> String {
    tag_sql_in(&Context::current(), sql)
}

/// `tag_sql` with an explicit context.
pub fn tag_sql_in(cx: &Context, sql: &str) -> String {
    static TAGGED: OnceLock<Regex> = OnceLock::new();
    static TRAILING: OnceLock<Regex> = OnceLock::new();
    let tagged = TAGGED.get_or_init(|| Regex::new(r"/\*[^*]*='[^*]*\*/\s*;?\s*$").unwrap());
    let trailing = TRAILING.get_or_init(|| Regex::new(r"\s*;\s*$").unwrap());
    if !state().read().unwrap_or_else(|e| e.into_inner()).on || tagged.is_match(sql) {
        return sql.to_string();
    }
    let c = sql_comment(cx);
    if c.is_empty() {
        return sql.to_string();
    }
    match trailing.find(sql) {
        Some(m) => format!("{} {c};", &sql[..m.start()]),
        None => format!("{sql} {c}"),
    }
}
