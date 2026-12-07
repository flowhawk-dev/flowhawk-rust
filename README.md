# Flowhawk Rust SDK

The OpenTelemetry Rust SDK plus business-flow tagging, policy-driven tail sampling, redaction, LLM spans and remote control. It behaves like the Node, Python and Go SDKs. Rust 1.85 or later.

```bash
cargo add flowhawk
```

Docs: [flowhawk.dev/docs/sending-data](https://flowhawk.dev/docs/sending-data).

## Where it sends

On the hosted service, set these where the service runs. The key is a **Services** key from Settings > API keys.

```
FLOWHAWK_API_KEY=<ingest key>
FLOWHAWK_CONTROL_URL=https://api.flowhawk.dev
OTEL_EXPORTER_OTLP_ENDPOINT=https://ingest.flowhawk.dev
FLOWHAWK_ENVIRONMENT=production
```

Without the two addresses the SDK sends to a Flowhawk on this machine (`http://localhost:4000` and `http://localhost:4318`). Set `FLOWHAWK_ENVIRONMENT` where the service runs in production: flow health, flow alerts and the watcher count `production` and `prod` only, and an SDK with no environment reports `development`.

```rust
use opentelemetry::KeyValue;

fn main() {
    // api_key defaults to FLOWHAWK_API_KEY; keep the value alive, dropping it flushes and stops telemetry.
    let telemetry = flowhawk::init(flowhawk::Options { service: "payments".into(), ..Default::default() }).unwrap();
    flowhawk::logs::install(log::LevelFilter::Info).unwrap(); // the `log` crate, filtered by the flow's policy

    // In your HTTP handler (axum, hyper, actix: anything with `http` types):
    // let span = flowhawk::http::ServerSpan::start(req.method().as_str(), req.uri(), req.headers());
    // let _guard = span.context().clone().attach();  // or `fut.with_context(span.context().clone())` in async code
    flowhawk::metrics::count("orders.placed", 1.0, &[KeyValue::new("plan", "team")]);
    log::info!("order placed");
    // span.end(200);

    telemetry.shutdown();
}
```

- **Incoming requests:** `http::ServerSpan::start(method, uri, headers)` continues the caller's trace (`traceparent` or Sentry's `sentry-trace`) and flow, and is matched to your flow steps. End it with the status code.
- **Outgoing requests:** `http::ClientSpan::start(method, url, &mut headers)` writes `traceparent` and the flow into the request headers.
- **Background jobs** that no route matches: `flowhawk::with_step("payouts", "run-batch", || { ... })`, or `with_step_async` for a future.
- **Who a request is for:** `flowhawk::set_customer(&account.id)` (an id, not an email). Their page then lists the request, and issues count them. **An error you handled yourself:** `flowhawk::record_error(&err)` makes it an issue and counts the request as failed.
- **Model calls:** `flowhawk::llm::trace_llm(...)`, then `record` and `end` (prompts only when the flow's policy captures them).
- **SQL:** `flowhawk::tag_sql(sql)` adds the flow, step and service as a trailing comment, for database query insights.
- **`tracing`** (the default `tracing` feature): `tracing_subscriber::registry().with(telemetry.tracing_layer()).init()` turns `tracing` spans into OpenTelemetry spans (flow-tagged and sampled like the rest) and events into logs with the flow, the policy's level and redaction, and `code.file.path`. Libraries that trace themselves through `tracing` (tower-http, tonic) come along, and every query sqlx reports becomes a database span in the request that ran it, with its SQL, rows and duration; `flowhawk::set_sqlx_database("postgresql", Some("shop"))` names the database (sqlx's events don't). With axum, `flowhawk::request_span(&req, Some("/orders/{id}"))` starts the server span named `POST /orders/{id}` with `http.route`, continuing the caller's trace; end it with `flowhawk::record_status(&span, status)` (Error from 500).
- **Errors:** an error passed to a warn or error event (`tracing::error!(error = &e as &dyn std::error::Error, "charge failed")`), a `log` record (`log::error!(err:err = e; "...")`) or `flowhawk::logs::emit_error(level, message, &e, attrs)` is sent with `exception.type`, `exception.message` (with its `source()` chain) and `exception.stacktrace`, so it shows in Issues.
- **Panics:** `init` installs a panic hook that sends the panic as a FATAL log (`exception.type` `panic`, `error.mechanism` `uncaught exception`, the thread and location) and flushes it, then runs the previous hook, so whether the process exits doesn't change. `Options { no_panic_hook: true, .. }` turns it off.

`init` sets the global OpenTelemetry tracer and meter providers and the propagator, so OpenTelemetry instrumentation libraries work unchanged and their spans are tagged and sampled too.

Tests: `cargo test`.
