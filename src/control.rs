//! Remote-control client: polls the control plane's OpAMP endpoint (JSON over HTTP) and applies the returned config.
//! Never panics into or blocks the host app; until a config arrives the SDK keeps everything and tags nothing. Same
//! protocol as the Node, Python and Go SDKs.

use std::net::IpAddr;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::Mutex;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::config::{current_hash, set_applied, RemoteConfig};
use crate::tail::{DROPPED, KEPT};

/// Identifies this SDK to the control plane.
pub const SDK_ID: &str = concat!("flowhawk-rust/", env!("CARGO_PKG_VERSION"));

/// Why the ingest key must not go to this control URL, or `None` when it may: plain http sends it in the clear, so it
/// is allowed only to this machine (localhost, 127.x, ::1) or with `FLOWHAWK_ALLOW_INSECURE_CONTROL_URL=true` (a
/// private network). Without a key nothing secret is sent.
pub(crate) fn insecure_control_url(raw: &str, api_key: &str, allow: bool) -> Option<String> {
    if api_key.is_empty() || allow {
        return None;
    }
    let Ok(uri) = raw.parse::<http::Uri>() else {
        return Some(format!("control URL {raw} is not a URL"));
    };
    let scheme = uri.scheme_str().unwrap_or("");
    if scheme == "https" {
        return None;
    }
    let host = uri.host().unwrap_or("");
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    let loopback = host == "localhost"
        || host.ends_with(".localhost")
        || bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    if scheme == "http" && loopback {
        return None;
    }
    let authority = uri.authority().map_or("", |a| a.as_str());
    Some(format!(
        "refusing to send the ingest key to {scheme}://{authority} over plain http: use https, or set FLOWHAWK_ALLOW_INSECURE_CONTROL_URL=true on a private network"
    ))
}

/// A warning when telemetry carries the ingest key over plain http to another machine, or `None`. Unlike the control
/// URL this is not refused: a collector on the team's own network often listens on plain http. The same check as
/// `insecure_control_url`, and FLOWHAWK_ALLOW_INSECURE_CONTROL_URL=true silences it.
pub(crate) fn plain_http_key_warning(endpoint: &str, api_key: &str, allow: bool) -> Option<String> {
    let uri = endpoint.parse::<http::Uri>().ok()?;
    if uri.scheme_str() != Some("http") {
        return None;
    }
    insecure_control_url(endpoint, api_key, allow)?;
    let authority = uri.authority().map_or("", |a| a.as_str());
    Some(format!(
        "sending the ingest key to http://{authority} over plain http, where anyone on the network can read it: use https, or set FLOWHAWK_ALLOW_INSECURE_CONTROL_URL=true if this is a collector on your private network"
    ))
}

#[derive(Deserialize)]
struct RemoteConfigMsg {
    config_hash: String,
    config: Value,
}

#[derive(Deserialize)]
struct ServerToAgent {
    poll_interval_s: Option<f64>,
    remote_config: Option<RemoteConfigMsg>,
}

pub(crate) struct ControlClient {
    url: String,
    api_key: String,
    service: String,
    version: String,
    agent: ureq::Agent,
    uid: String,
    seq: i64,
    status: Option<Value>,
    last_warn: Option<Instant>,
}

/// The polling thread; dropping or stopping it ends the loop.
pub(crate) struct ControlHandle {
    stop: Mutex<Option<(Sender<()>, JoinHandle<()>)>>,
}

impl ControlHandle {
    pub(crate) fn stop(&self) {
        if let Some((tx, h)) = self.stop.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = tx.send(());
            let _ = h.join();
        }
    }
}

impl ControlClient {
    pub(crate) fn new(url: &str, service: &str, version: &str, api_key: &str) -> Self {
        // A plain client: the SDK's own traffic must not be traced.
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(3)))
            .http_status_as_error(false)
            .build()
            .into();
        ControlClient {
            url: url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            service: service.to_string(),
            version: version.to_string(),
            agent,
            uid: uuid::Uuid::new_v4().to_string(),
            seq: 0,
            status: None,
            last_warn: None,
        }
    }

    /// Starts polling on its own thread, or `None` when the control URL may not get the key.
    pub(crate) fn start(mut self) -> Option<ControlHandle> {
        let allow = std::env::var("FLOWHAWK_ALLOW_INSECURE_CONTROL_URL").is_ok_and(|v| v == "true");
        if let Some(why) = insecure_control_url(&self.url, &self.api_key, allow) {
            self.warn(&format!("{why}; remote config is off"));
            return None;
        }
        let (tx, rx) = mpsc::channel::<()>();
        let h = std::thread::Builder::new()
            .name("flowhawk-control".into())
            .spawn(move || loop {
                let next =
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.poll())) {
                        Ok(Ok(next)) => next,
                        Ok(Err(e)) => {
                            // Server gone: the last config stays applied (its redaction with it) until it returns.
                            self.warn(&format!("control plane unreachable at {}: {e}", self.url));
                            None
                        }
                        Err(_) => None,
                    };
                let wait = next
                    .unwrap_or(Duration::from_secs(5))
                    .max(Duration::from_secs(1));
                match rx.recv_timeout(wait) {
                    Err(RecvTimeoutError::Timeout) => {}
                    _ => return,
                }
            })
            .ok()?;
        Some(ControlHandle {
            stop: Mutex::new(Some((tx, h))),
        })
    }

    /// Sends one OpAMP message and applies a new config; returns the server's poll interval.
    pub(crate) fn poll(&mut self) -> Result<Option<Duration>, String> {
        self.seq += 1;
        let mut desc = json!({ "service": self.service, "sdk": SDK_ID });
        if !self.version.is_empty() {
            desc["version"] = json!(self.version);
        }
        let mut msg = json!({
            "instance_uid": self.uid,
            "sequence_num": self.seq,
            "agent_description": desc,
            "health": { "healthy": true, "spans_exported": KEPT.load(Ordering::Relaxed), "spans_dropped": DROPPED.load(Ordering::Relaxed) },
        });
        if let Some(s) = &self.status {
            msg["remote_config_status"] = s.clone();
        }
        let mut req = self
            .agent
            .post(format!("{}/v1/opamp", self.url))
            .header("content-type", "application/json");
        if !self.api_key.is_empty() {
            req = req.header("authorization", format!("Bearer {}", self.api_key));
        }
        let mut res = req.send(msg.to_string()).map_err(|e| e.to_string())?;
        let code = res.status().as_u16();
        let raw = res
            .body_mut()
            .with_config()
            .limit(16 << 20)
            .read_to_vec()
            .map_err(|e| e.to_string())?;
        if code == 401 {
            return Err(if self.api_key.is_empty() {
                "HTTP 401: set FLOWHAWK_API_KEY to a workspace ingest key".into()
            } else {
                "HTTP 401: the ingest key was rejected".into()
            });
        }
        if !(200..300).contains(&code) {
            return Err(format!("HTTP {code}"));
        }
        if raw.is_empty() {
            return Ok(None);
        }
        let out: ServerToAgent = serde_json::from_slice(&raw).map_err(|e| e.to_string())?;
        if let Some(rc) = out.remote_config {
            if rc.config_hash != current_hash() {
                match RemoteConfig::parse(rc.config.to_string().as_bytes()) {
                    Ok(cfg) => {
                        set_applied(&rc.config_hash, Some(cfg));
                        self.status = Some(
                            json!({ "last_remote_config_hash": rc.config_hash, "status": "APPLIED" }),
                        );
                    }
                    Err(e) => {
                        // Keep the previous config; report the failure on the next poll.
                        let text: String = e.0.chars().take(500).collect();
                        self.warn(&format!(
                            "rejected remote config {}: {}",
                            rc.config_hash, e.0
                        ));
                        self.status = Some(
                            json!({ "last_remote_config_hash": rc.config_hash, "status": "FAILED", "error_message": text }),
                        );
                    }
                }
            }
        }
        Ok(out
            .poll_interval_s
            .filter(|s| s.is_finite() && *s > 0.0)
            .map(Duration::from_secs_f64))
    }

    /// Writes at most one warning per minute.
    fn warn(&mut self, text: &str) {
        if self
            .last_warn
            .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
        {
            return;
        }
        self.last_warn = Some(Instant::now());
        eprintln!("[flowhawk-sdk] {text}");
    }
}
