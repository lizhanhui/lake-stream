//! Shared logging (`logforth` + `log`) and distributed tracing (`fastrace` + OTLP) setup.
//!
//! - Logging uses [`logforth`] bridged to the standard [`log`] facade, respecting `RUST_LOG`
//!   (with a configurable fallback level) and attaching active `fastrace` trace/span context via
//!   [`logforth::diagnostic::FastraceDiagnostic`] and [`logforth::append::FastraceEvent`].
//! - Tracing uses [`fastrace`] with either:
//!   - OpenTelemetry OTLP/HTTP export (e.g., GreptimeDB at `http://127.0.0.1:4000/v1/otlp/v1/traces`)
//!     when `otlp_endpoint` or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT`
//!     is configured, or
//!   - [`fastrace::collector::ConsoleReporter`] when `FASTRACE_REPORTER=console` is set.

use std::borrow::Cow;
use std::collections::HashMap;
use std::time::Duration;

use fastrace::collector::{Config as FastraceConfig, ConsoleReporter};
use fastrace_opentelemetry::OpenTelemetryReporter;
use logforth::append;
use logforth::diagnostic;
use logforth::filter::rustlog::RustLogFilterBuilder;
use logforth::layout::TextLayout;
use opentelemetry::InstrumentationScope;
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;

/// Initialize global `log` logging via `logforth`, respecting `RUST_LOG` with fallback to
/// `default_filter` (e.g. `"info"` or `"warn"`).
///
/// Safe to call multiple times in the same process (subsequent calls are no-ops).
pub fn init_logging(default_filter: &str) {
    let make_filter = || RustLogFilterBuilder::from_default_env_or(default_filter).build();

    let _ = logforth::starter_log::builder()
        .dispatch(|d| {
            d.filter(make_filter())
                .diagnostic(diagnostic::FastraceDiagnostic::default())
                .append(append::Stderr::default().with_layout(TextLayout::default()))
        })
        .dispatch(|d| {
            d.filter(make_filter())
                .append(append::FastraceEvent::default())
        })
        .try_apply();
}

/// Resolve the OTLP traces HTTP endpoint from explicit config or standard environment variables.
fn resolve_otlp_endpoint(configured: &str) -> Option<String> {
    if !configured.is_empty() {
        return Some(configured.to_string());
    }
    if let Ok(ep) = std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        && !ep.is_empty()
    {
        return Some(ep);
    }
    if let Ok(ep) = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        && !ep.is_empty()
    {
        return Some(ep);
    }
    None
}

/// Parse comma-separated `k=v` OTLP header env vars and inject GreptimeDB's required
/// `X-Greptime-Pipeline-Name: greptime_trace_v1` header when targeting a GreptimeDB
/// `/v1/otlp/` endpoint (unless already specified).
fn resolve_otlp_headers(endpoint: &str) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    for env_key in [
        "OTEL_EXPORTER_OTLP_HEADERS",
        "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    ] {
        if let Ok(raw) = std::env::var(env_key) {
            for pair in raw.split(',') {
                if let Some((k, v)) = pair.split_once('=') {
                    let k = k.trim();
                    let v = v.trim();
                    if !k.is_empty() {
                        headers.insert(k.to_string(), v.to_string());
                    }
                }
            }
        }
    }
    if endpoint.contains("/v1/otlp/")
        && !headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("x-greptime-pipeline-name"))
    {
        headers.insert(
            "X-Greptime-Pipeline-Name".to_string(),
            "greptime_trace_v1".to_string(),
        );
    }
    headers
}

/// Initialize the `fastrace` reporter if an OTLP endpoint or `FASTRACE_REPORTER=console` is set.
///
/// When neither is configured, no reporter is registered so spans are dropped with minimal overhead.
pub fn init_tracing(service_name: &'static str, otlp_endpoint: &str) {
    if std::env::var("FASTRACE_REPORTER")
        .map(|v| v.eq_ignore_ascii_case("console"))
        .unwrap_or(false)
    {
        fastrace::set_reporter(ConsoleReporter, FastraceConfig::default());
        log::info!("fastrace ConsoleReporter enabled for service '{service_name}'");
        return;
    }

    let Some(endpoint) = resolve_otlp_endpoint(otlp_endpoint) else {
        return;
    };

    let headers = resolve_otlp_headers(&endpoint);
    let mut builder = SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(endpoint.clone())
        .with_timeout(Duration::from_secs(5));
    if !headers.is_empty() {
        builder = builder.with_headers(headers);
    }

    match builder.build() {
        Ok(exporter) => {
            let resource = Resource::builder().with_service_name(service_name).build();
            let scope = InstrumentationScope::builder("lake-stream")
                .with_version(env!("CARGO_PKG_VERSION"))
                .build();
            let reporter = OpenTelemetryReporter::new(exporter, Cow::Owned(resource), scope);
            fastrace::set_reporter(reporter, FastraceConfig::default());
            log::info!(
                "fastrace OpenTelemetryReporter enabled for service '{service_name}' -> {endpoint}"
            );
        }
        Err(e) => {
            log::warn!(
                "failed to initialize OTLP span exporter for endpoint '{endpoint}': {e}; tracing reporter disabled"
            );
        }
    }
}

/// Initialize both logging (`logforth`) and tracing (`fastrace`).
pub fn init_telemetry(service_name: &'static str, default_log_filter: &str, otlp_endpoint: &str) {
    init_logging(default_log_filter);
    init_tracing(service_name, otlp_endpoint);
}

/// Flush any buffered `fastrace` spans before process exit.
pub fn shutdown_telemetry() {
    fastrace::flush();
}
