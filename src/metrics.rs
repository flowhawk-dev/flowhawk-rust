//! App metrics with flow context: `count`, `histogram`, `up_down` and `gauge` over the OpenTelemetry meter API; the
//! Rust twin of `metrics.ts` in `@flowhawk/sdk-node`. Recorded inside a request, a point gets `business.flow` and
//! `business.step` from the active span. The catalog's label allowlist (`metrics/*.yaml`) is applied before
//! recording, so labels nobody declared never create series.
//!
//! ```no_run
//! use opentelemetry::KeyValue;
//! flowhawk::metrics::count("orders.placed", 1.0, &[KeyValue::new("country", "BE")]);
//! ```

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use opentelemetry::metrics::{Counter, Histogram, UpDownCounter};
use opentelemetry::{global, Context, KeyValue};

use crate::config::{current, RemoteConfig};
use crate::matching::FlowStep;
use crate::tagging::{flow_of, ATTR_FLOW, ATTR_STEP};

/// The labels a point is recorded with; `None` when the metric is turned off in the catalog or the flow's policy has
/// custom metrics off.
pub(crate) fn point_labels(
    name: &str,
    labels: &[KeyValue],
    flow: Option<FlowStep>,
    c: Option<&RemoteConfig>,
) -> Option<Vec<KeyValue>> {
    if c.is_some_and(|c| c.metric_dropped(name)) {
        return None;
    }
    let mut fs = flow;
    if let Some(f) = labels.iter().find(|kv| kv.key.as_str() == ATTR_FLOW) {
        let step = labels
            .iter()
            .find(|kv| kv.key.as_str() == ATTR_STEP)
            .map(|kv| kv.value.as_str().into_owned())
            .unwrap_or_default();
        fs = Some(FlowStep::new(f.value.as_str().into_owned(), step));
    }
    if let (Some(fs), Some(c)) = (&fs, c) {
        if !c.policy_for(&fs.flow).metrics_custom {
            return None;
        }
    }
    let keep = c.and_then(|c| c.metrics.keep.get(name));
    let mut out: Vec<KeyValue> = labels
        .iter()
        .filter(|kv| {
            let k = kv.key.as_str();
            k != ATTR_FLOW
                && k != ATTR_STEP
                && keep.map_or(true, |keep| keep.iter().any(|x| x == k))
        })
        .cloned()
        .collect();
    if let Some(fs) = fs {
        out.push(KeyValue::new(ATTR_FLOW, fs.flow));
        if !fs.step.is_empty() {
            out.push(KeyValue::new(ATTR_STEP, fs.step));
        }
    }
    out.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
    Some(out)
}

type Instruments = Mutex<HashMap<(&'static str, String), Arc<dyn Any + Send + Sync>>>;

fn instruments() -> &'static Instruments {
    static I: OnceLock<Instruments> = OnceLock::new();
    I.get_or_init(|| Mutex::new(HashMap::new()))
}

fn instrument<T: Clone + Send + Sync + 'static>(
    kind: &'static str,
    name: &str,
    make: impl FnOnce() -> T,
) -> T {
    let mut m = instruments().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(v) = m
        .get(&(kind, name.to_string()))
        .and_then(|v| v.downcast_ref::<T>())
    {
        return v.clone();
    }
    let v = make();
    m.insert((kind, name.to_string()), Arc::new(v.clone()));
    v
}

fn labels_now(name: &str, labels: &[KeyValue]) -> Option<Vec<KeyValue>> {
    let cfg = current();
    point_labels(name, labels, flow_of(&Context::current()), cfg.as_deref())
}

/// Adds to a counter (orders placed, emails sent). Inside a request it carries the request's flow and step.
pub fn count(name: &str, value: f64, labels: &[KeyValue]) {
    let Some(attrs) = labels_now(name, labels) else {
        return;
    };
    let owned = name.to_string();
    let c: Counter<f64> = instrument("counter", name, || {
        global::meter("flowhawk-app").f64_counter(owned).build()
    });
    c.add(value, &attrs);
}

/// Records a distribution (render time, basket size).
pub fn histogram(name: &str, value: f64, labels: &[KeyValue]) {
    let Some(attrs) = labels_now(name, labels) else {
        return;
    };
    let owned = name.to_string();
    let h: Histogram<f64> = instrument("histogram", name, || {
        global::meter("flowhawk-app").f64_histogram(owned).build()
    });
    h.record(value, &attrs);
}

/// Moves a value up or down (items in a queue, open connections).
pub fn up_down(name: &str, delta: f64, labels: &[KeyValue]) {
    let Some(attrs) = labels_now(name, labels) else {
        return;
    };
    let owned = name.to_string();
    let u: UpDownCounter<f64> = instrument("updown", name, || {
        global::meter("flowhawk-app")
            .f64_up_down_counter(owned)
            .build()
    });
    u.add(delta, &attrs);
}

/// One value a gauge reports, with its own labels.
#[derive(Debug, Clone, Default)]
pub struct GaugePoint {
    pub value: f64,
    pub labels: Vec<KeyValue>,
}

/// Reports a value read on each export (queue depth, pool usage). It is read outside any request, so it reaches flows
/// through the service unless the labels name a flow.
pub fn gauge<F>(name: &str, read: F, labels: Vec<KeyValue>)
where
    F: Fn() -> f64 + Send + Sync + 'static,
{
    gauge_points(
        name,
        move || {
            vec![GaugePoint {
                value: read(),
                labels: vec![],
            }]
        },
        labels,
    )
}

/// `gauge` for several labelled values at once (depth per queue).
pub fn gauge_points<F>(name: &str, read: F, labels: Vec<KeyValue>)
where
    F: Fn() -> Vec<GaugePoint> + Send + Sync + 'static,
{
    let metric = name.to_string();
    let g = global::meter("flowhawk-app")
        .f64_observable_gauge(name.to_string())
        .with_callback(move |obs| {
            // A failing read reports nothing.
            let Ok(points) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(&read)) else {
                return;
            };
            let cfg = current();
            for pt in points {
                let mut merged = labels.clone();
                for kv in pt.labels {
                    merged.retain(|m| m.key != kv.key);
                    merged.push(kv);
                }
                if let Some(attrs) = point_labels(&metric, &merged, None, cfg.as_deref()) {
                    obs.observe(pt.value, &attrs);
                }
            }
        })
        .build();
    // Keep the gauge registered for the life of the process.
    instrument("gauge", name, || Arc::new(g));
}
