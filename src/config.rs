//! The remote config the control plane serves on `/v1/opamp`: `SdkRemoteConfig` in
//! `packages/schema/src/api.ts`, validated with the same rules and defaults as the zod schemas in
//! `packages/schema/src/config.ts` (and the Go SDK's `config.go`).

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::SystemTime;

use regex::Regex;
use serde::Deserialize;

/// One rule that ties a span to a step.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepMatch {
    #[serde(default)]
    pub service: Option<String>,
    #[serde(default)]
    pub route: Option<String>,
    #[serde(default)]
    pub span_name: Option<String>,
    #[serde(default)]
    pub queue: Option<String>,
    /// Span attributes that must all match; `*` is any characters.
    #[serde(default, rename = "where")]
    pub where_: HashMap<String, String>,
}

/// A step of a flow.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Step {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub r#match: Vec<StepMatch>,
    /// Rules on an entry span's attributes that fail the run without an error status.
    #[serde(default)]
    pub fail_when: Vec<HashMap<String, String>>,
}

/// A business flow.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Flow {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub criticality: String,
    #[serde(default)]
    pub steps: Vec<Step>,
}

/// The customer's flows and the rules that match spans to their steps.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct BusinessMap {
    #[serde(default)]
    pub flows: Vec<Flow>,
}

/// The attributes redacted by default (`DEFAULT_REDACT_ATTRIBUTES` in `packages/schema/src/index.ts`). They apply
/// when no policy is loaded (before the first config), so redaction fails closed.
pub const DEFAULT_REDACT_ATTRIBUTES: &[&str] = &[
    "user.email",
    "card.number",
    "http.request.header.authorization",
    "http.request.header.cookie",
    "http.response.header.set-cookie",
    "http.request.header.x-api-key",
];

/// A flow's trace collection.
#[derive(Debug, Clone, PartialEq)]
pub struct TracePolicy {
    pub enabled: bool,
    pub sample_rate: f64,
    pub keep_errors: bool,
    pub keep_slower_than_ms: Option<f64>,
}

/// A flow's log collection.
#[derive(Debug, Clone, PartialEq)]
pub struct LogPolicy {
    pub enabled: bool,
    pub level: String,
}

/// A flow's collection policy (`CollectionPolicy` in `packages/schema/src/config.ts`).
#[derive(Debug, Clone, PartialEq)]
pub struct Policy {
    pub flow: String,
    pub traces: TracePolicy,
    pub logs: LogPolicy,
    pub metrics_enabled: bool,
    pub metrics_custom: bool,
    pub drop: Vec<String>,
    pub redact: Vec<String>,
    pub capture_prompts: bool,
}

/// Raises a flow's sample rate until a time.
#[derive(Debug, Clone, Deserialize)]
pub struct Boost {
    pub rate: f64,
    pub until: String,
}

/// The remote config's metrics block: runtime level, per-service overrides, label allowlists.
#[derive(Debug, Clone, Default)]
pub struct MetricsConfig {
    pub runtime: String,
    pub services: HashMap<String, String>,
    /// A metric name to the labels its points keep (the catalog's `labels.keep`).
    pub keep: HashMap<String, Vec<String>>,
    /// Metrics turned off in the catalog.
    pub drop: Vec<String>,
}

/// The config applied in this process.
#[derive(Debug, Clone)]
pub struct RemoteConfig {
    pub map: BusinessMap,
    pub policies: HashMap<String, Policy>,
    pub default_policy: Policy,
    pub boosts: HashMap<String, Boost>,
    pub metrics: MetricsConfig,
}

/// A remote config that failed validation.
#[derive(Debug, Clone, PartialEq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn err<T>(msg: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(msg.into()))
}

fn id_ok(id: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new("^[a-z0-9][a-z0-9-]*$").unwrap())
        .is_match(id)
}

const CRITICALITIES: &[&str] = &["critical", "important", "background"];
const LOG_LEVELS: &[&str] = &["debug", "info", "warn", "error"];
const METRIC_LEVELS: &[&str] = &["off", "standard", "full"];

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct RawTraces {
    enabled: Option<bool>,
    sample_rate: Option<f64>,
    keep_errors: Option<bool>,
    keep_slower_than_ms: Option<f64>,
}

#[derive(Deserialize, Default)]
struct RawLogs {
    enabled: Option<bool>,
    level: Option<String>,
}

#[derive(Deserialize, Default)]
struct RawMetricsPolicy {
    enabled: Option<bool>,
    custom: Option<bool>,
}

#[derive(Deserialize, Default)]
struct RawAttributes {
    drop: Option<Vec<String>>,
    redact: Option<Vec<String>>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct RawLlm {
    capture_prompts: Option<bool>,
}

#[derive(Deserialize, Default)]
struct RawPolicy {
    flow: Option<String>,
    traces: Option<RawTraces>,
    logs: Option<RawLogs>,
    metrics: Option<RawMetricsPolicy>,
    attributes: Option<RawAttributes>,
    llm: Option<RawLlm>,
}

#[derive(Deserialize, Default)]
struct RawServiceMetrics {
    runtime: Option<String>,
}

#[derive(Deserialize, Default)]
struct RawMetrics {
    runtime: Option<String>,
    services: Option<HashMap<String, RawServiceMetrics>>,
    keep: Option<HashMap<String, Vec<String>>>,
    drop: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawConfig {
    map: Option<BusinessMap>,
    #[serde(default)]
    policies: HashMap<String, RawPolicy>,
    default_policy: Option<RawPolicy>,
    #[serde(default)]
    boosts: HashMap<String, Boost>,
    metrics: Option<RawMetrics>,
}

fn parse_policy(r: Option<RawPolicy>, at: &str) -> Result<Policy, ConfigError> {
    let Some(r) = r else {
        return err(format!("{at}: expected object"));
    };
    let flow = match r.flow {
        Some(f) if id_ok(&f) => f,
        _ => {
            return err(format!(
                "{at}.flow: ids are lowercase letters, digits and dashes"
            ))
        }
    };
    let Some(t) = r.traces else {
        return err(format!("{at}.traces: expected object"));
    };
    let sample_rate = match t.sample_rate {
        Some(s) if (0.0..=1.0).contains(&s) => s,
        _ => return err(format!("{at}.traces.sampleRate: must be in 0..1")),
    };
    if let Some(s) = t.keep_slower_than_ms {
        if s <= 0.0 {
            return err(format!("{at}.traces.keepSlowerThanMs: must be positive"));
        }
    }
    let Some(l) = r.logs else {
        return err(format!("{at}.logs: expected object"));
    };
    let level = l.level.unwrap_or_else(|| "info".into());
    if !LOG_LEVELS.contains(&level.as_str()) {
        return err(format!(
            "{at}.logs.level: expected one of debug, info, warn, error"
        ));
    }
    let m = r.metrics.unwrap_or_default();
    let a = r.attributes.unwrap_or_default();
    Ok(Policy {
        flow,
        traces: TracePolicy {
            enabled: t.enabled.unwrap_or(true),
            sample_rate,
            keep_errors: t.keep_errors.unwrap_or(true),
            keep_slower_than_ms: t.keep_slower_than_ms,
        },
        logs: LogPolicy {
            enabled: l.enabled.unwrap_or(true),
            level,
        },
        metrics_enabled: m.enabled.unwrap_or(true),
        metrics_custom: m.custom.unwrap_or(true),
        drop: a.drop.unwrap_or_default(),
        redact: a.redact.unwrap_or_default(),
        capture_prompts: r.llm.and_then(|l| l.capture_prompts).unwrap_or(false),
    })
}

fn validate_map(m: &BusinessMap) -> Result<(), ConfigError> {
    let mut flows = std::collections::HashSet::new();
    for (i, f) in m.flows.iter().enumerate() {
        let at = format!("map.flows[{i}]");
        if !id_ok(&f.id) {
            return err(format!(
                "{at}.id: ids are lowercase letters, digits and dashes"
            ));
        }
        if !CRITICALITIES.contains(&f.criticality.as_str()) {
            return err(format!(
                "{at}.criticality: expected one of critical, important, background"
            ));
        }
        if f.steps.is_empty() {
            return err(format!("{at}.steps: expected a non-empty array"));
        }
        if !flows.insert(f.id.as_str()) {
            return err(format!("duplicate flow id {}", f.id));
        }
        let mut steps = std::collections::HashSet::new();
        for (j, s) in f.steps.iter().enumerate() {
            let sat = format!("{at}.steps[{j}]");
            if !id_ok(&s.id) {
                return err(format!(
                    "{sat}.id: ids are lowercase letters, digits and dashes"
                ));
            }
            if s.r#match.is_empty() {
                return err(format!("{sat}.match: expected a non-empty array"));
            }
            for (k, sm) in s.r#match.iter().enumerate() {
                let set = |o: &Option<String>| o.as_deref().is_some_and(|v| !v.is_empty());
                if !set(&sm.route) && !set(&sm.span_name) && !set(&sm.queue) && sm.where_.is_empty()
                {
                    return err(format!(
                        "{sat}.match[{k}]: a match needs a route, spanName, queue or where"
                    ));
                }
            }
            if !steps.insert(s.id.as_str()) {
                return err(format!("duplicate step {}.{}", f.id, s.id));
            }
        }
    }
    Ok(())
}

impl RemoteConfig {
    /// Validates a received config and fills the schema's defaults.
    pub fn parse(raw: &[u8]) -> Result<RemoteConfig, ConfigError> {
        let r: RawConfig =
            serde_json::from_slice(raw).map_err(|e| ConfigError(format!("config: {e}")))?;
        let Some(map) = r.map else {
            return err("map.flows: expected array");
        };
        validate_map(&map)?;
        let mut policies = HashMap::new();
        for (flow, rp) in r.policies {
            let p = parse_policy(Some(rp), &format!("policies.{flow}"))?;
            policies.insert(flow, p);
        }
        let default_policy = parse_policy(r.default_policy, "defaultPolicy")?;
        let mut metrics = MetricsConfig {
            runtime: "standard".into(),
            ..Default::default()
        };
        if let Some(m) = r.metrics {
            metrics.runtime = m.runtime.unwrap_or_else(|| "standard".into());
            if !METRIC_LEVELS.contains(&metrics.runtime.as_str()) {
                return err("metrics.runtime: expected one of off, standard, full");
            }
            for (name, s) in m.services.unwrap_or_default() {
                if let Some(level) = s.runtime.filter(|l| !l.is_empty()) {
                    if !METRIC_LEVELS.contains(&level.as_str()) {
                        return err(format!(
                            "metrics.services.{name}.runtime: expected one of off, standard, full"
                        ));
                    }
                    metrics.services.insert(name, level);
                }
            }
            metrics.keep = m.keep.unwrap_or_default();
            metrics.drop = m.drop.unwrap_or_default();
        }
        Ok(RemoteConfig {
            map,
            policies,
            default_policy,
            boosts: r.boosts,
            metrics,
        })
    }

    /// The flow's policy, or the default policy for unmatched telemetry.
    pub fn policy_for(&self, flow: &str) -> &Policy {
        if !flow.is_empty() {
            if let Some(p) = self.policies.get(flow) {
                return p;
            }
        }
        &self.default_policy
    }

    /// The flow's sample rate or an active boost, whichever is higher.
    pub fn rate_for(&self, flow: &str, now: SystemTime) -> f64 {
        let p = self.policy_for(flow);
        let mut boosted: f64 = 0.0;
        if !flow.is_empty() {
            if let Some(b) = self.boosts.get(flow) {
                if parse_rfc3339(&b.until).is_some_and(|until| until > now) {
                    boosted = b.rate;
                }
            }
        }
        p.traces.sample_rate.max(boosted).min(1.0)
    }

    /// The runtime metrics level for a service: off, standard or full.
    pub fn runtime_level(&self, service: &str) -> &str {
        if let Some(l) = self.metrics.services.get(service) {
            return l;
        }
        if self.metrics.runtime.is_empty() {
            "standard"
        } else {
            &self.metrics.runtime
        }
    }

    pub(crate) fn metric_dropped(&self, name: &str) -> bool {
        self.metrics.drop.iter().any(|d| d == name)
    }
}

/// Parses an RFC 3339 time (`2026-11-11T18:00:00Z`, `...00.123+01:00`) without a date library.
pub(crate) fn parse_rfc3339(s: &str) -> Option<SystemTime> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(
            r"^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(\.\d+)?([Zz]|[+-]\d{2}:\d{2})$",
        )
        .unwrap()
    });
    let c = re.captures(s)?;
    let n = |i: usize| c[i].parse::<i64>().ok();
    let (y, mo, d, h, mi, se) = (n(1)?, n(2)?, n(3)?, n(4)?, n(5)?, n(6)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || se > 60 {
        return None;
    }
    // Days from civil (Howard Hinnant's algorithm).
    let y2 = if mo <= 2 { y - 1 } else { y };
    let era = if y2 >= 0 { y2 } else { y2 - 399 } / 400;
    let yoe = y2 - era * 400;
    let mp = (mo + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    let mut secs = days * 86400 + h * 3600 + mi * 60 + se;
    let tz = &c[8];
    if tz != "Z" && tz != "z" {
        let sign = if tz.starts_with('-') { -1 } else { 1 };
        let off = tz[1..3].parse::<i64>().ok()? * 3600 + tz[4..6].parse::<i64>().ok()? * 60;
        secs -= sign * off;
    }
    let nanos = c.get(7).map_or(0, |f| {
        let digits = &f.as_str()[1..];
        let padded = format!("{:0<9}", &digits[..digits.len().min(9)]);
        padded.parse::<u32>().unwrap_or(0)
    });
    if secs >= 0 {
        Some(SystemTime::UNIX_EPOCH + std::time::Duration::new(secs as u64, nanos))
    } else {
        SystemTime::UNIX_EPOCH.checked_sub(std::time::Duration::from_secs((-secs) as u64))
    }
}

/// The policy's drop and redact lists; with no policy, nothing is dropped and the default redaction applies.
pub(crate) fn attribute_rules(p: Option<&Policy>) -> (Vec<String>, Vec<String>) {
    match p {
        Some(p) => (p.drop.clone(), p.redact.clone()),
        None => (
            vec![],
            DEFAULT_REDACT_ATTRIBUTES
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
    }
}

// ------------------------------------------------------------ the applied config

struct Applied {
    hash: String,
    config: Arc<RemoteConfig>,
}

fn applied() -> &'static RwLock<Option<Applied>> {
    static A: OnceLock<RwLock<Option<Applied>>> = OnceLock::new();
    A.get_or_init(|| RwLock::new(None))
}

/// Applies a config (the control client does this; tests too). `None` clears it.
pub fn set_applied(hash: &str, config: Option<RemoteConfig>) {
    let mut a = applied().write().unwrap_or_else(|e| e.into_inner());
    *a = config.map(|c| Applied {
        hash: hash.to_string(),
        config: Arc::new(c),
    });
}

/// The applied config, or `None` before one arrives (keep everything, tag nothing).
pub fn current() -> Option<Arc<RemoteConfig>> {
    applied()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|a| a.config.clone())
}

/// The hash of the applied config, empty before one arrives.
pub fn current_hash() -> String {
    applied()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|a| a.hash.clone())
        .unwrap_or_default()
}

/// The policy for a flow under the applied config, `None` before a config arrives.
pub(crate) fn policy_now(flow: &str) -> Option<Policy> {
    current().map(|c| c.policy_for(flow).clone())
}

/// The sample rate for a flow now; 1 before a config arrives.
pub(crate) fn rate_now(flow: &str) -> f64 {
    current().map_or(1.0, |c| c.rate_for(flow, SystemTime::now()))
}
