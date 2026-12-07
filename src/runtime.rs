//! Process metrics, the Rust twin of `runtime.ts` in `@flowhawk/sdk-node`: the "standard" set is CPU and memory;
//! "full" adds threads. The level comes from `workspace.yaml` (`metrics.runtime`, with per-service overrides) through
//! the remote config and is read on every export.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opentelemetry::metrics::Meter;

use crate::config::current;

/// User plus system CPU time of this process.
#[cfg(unix)]
fn cpu_time() -> Duration {
    // SAFETY: getrusage fills the struct it is given.
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) } != 0 {
        return Duration::ZERO;
    }
    let tv =
        |t: libc::timeval| Duration::new(t.tv_sec.max(0) as u64, (t.tv_usec.max(0) as u32) * 1000);
    tv(ru.ru_utime) + tv(ru.ru_stime)
}

#[cfg(not(unix))]
fn cpu_time() -> Duration {
    Duration::ZERO
}

/// Resident set size in bytes (Linux), else `None`.
fn rss_bytes() -> Option<f64> {
    let s = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: f64 = s.split_whitespace().nth(1)?.parse().ok()?;
    #[cfg(unix)]
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as f64;
    #[cfg(not(unix))]
    let page = 4096.0;
    Some(pages * page)
}

/// Live threads of this process (Linux), else `None`.
fn threads() -> Option<i64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    s.lines()
        .find_map(|l| l.strip_prefix("Threads:"))
        .and_then(|v| v.trim().parse().ok())
}

fn on(service: &str, name: &str, levels: &[&str]) -> bool {
    match current() {
        None => levels.contains(&"standard"),
        Some(c) => !c.metric_dropped(name) && levels.contains(&c.runtime_level(service)),
    }
}

/// Registers the process metrics on the meter; they are read on each export.
pub(crate) fn start_runtime_metrics(
    meter: &Meter,
    service: &str,
) -> Vec<Box<dyn std::any::Any + Send + Sync>> {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
    let last = Arc::new(Mutex::new((cpu_time(), Instant::now())));
    let svc = service.to_string();
    let cpu = meter
        .f64_observable_gauge("process.cpu.utilization")
        .with_unit("1")
        .with_description(
            "CPU time used by the process per second of wall time, divided by the available cores",
        )
        .with_callback(move |o| {
            let (now_cpu, now) = (cpu_time(), Instant::now());
            let mut l = last.lock().unwrap_or_else(|e| e.into_inner());
            let (used, wall) = (
                (now_cpu.saturating_sub(l.0)).as_secs_f64(),
                (now - l.1).as_secs_f64(),
            );
            *l = (now_cpu, now);
            if wall > 0.0 && on(&svc, "process.cpu.utilization", &["standard", "full"]) {
                o.observe(used / wall / cores, &[]);
            }
        })
        .build();
    let svc = service.to_string();
    let mem = meter
        .f64_observable_gauge("process.memory.usage")
        .with_unit("By")
        .with_description("Resident set size")
        .with_callback(move |o| {
            if on(&svc, "process.memory.usage", &["standard", "full"]) {
                if let Some(b) = rss_bytes() {
                    o.observe(b, &[]);
                }
            }
        })
        .build();
    let svc = service.to_string();
    let thr = meter
        .i64_observable_gauge("process.threads")
        .with_description("Live threads")
        .with_callback(move |o| {
            if on(&svc, "process.threads", &["full"]) {
                if let Some(n) = threads() {
                    o.observe(n, &[]);
                }
            }
        })
        .build();
    vec![Box::new(cpu), Box::new(mem), Box::new(thr)]
}
