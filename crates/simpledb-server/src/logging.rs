//! Unified structured logging (Text & zero-dep JSON) with runtime `EnvFilter` reload support.
//!
//! Avoids extra crate dependencies (`tracing-serde`) so offline `--locked` builds work untouched,
//! while emitting clean Loki/ELK/Datadog-compatible JSON lines containing `timestamp`, `level`,
//! `target`, `message`, event fields, and active span fields (`trace_id`, `tenant`, `method`, ...).

use chrono::{SecondsFormat, Utc};
use parking_lot::RwLock;
use serde_json::{Map, Value};
use simpledb_common::config::LogConfig;
use std::fmt;
use std::sync::OnceLock;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, reload};

type ReloadFn = Box<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

static RELOAD_FN: OnceLock<ReloadFn> = OnceLock::new();
static CURRENT_FILTER: OnceLock<RwLock<String>> = OnceLock::new();

#[derive(Default)]
struct JsonFieldVisitor {
    fields: Map<String, Value>,
    message: Option<String>,
}

impl Visit for JsonFieldVisitor {
    fn record_f64(&mut self, field: &Field, value: f64) {
        if let Some(n) = serde_json::Number::from_f64(value) {
            self.fields.insert(field.name().to_owned(), Value::Number(n));
        }
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields
            .insert(field.name().to_owned(), Value::Number(value.into()));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields
            .insert(field.name().to_owned(), Value::Number(value.into()));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields
            .insert(field.name().to_owned(), Value::Bool(value));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_owned());
        } else {
            self.fields
                .insert(field.name().to_owned(), Value::String(value.to_owned()));
        }
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.fields
            .insert(field.name().to_owned(), Value::String(value.to_string()));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let s = format!("{value:?}");
        if field.name() == "message" {
            self.message = Some(s);
        } else {
            self.fields
                .insert(field.name().to_owned(), Value::String(s));
        }
    }
}

/// Stored inside each span's extensions so JSON log events include parent span context (`trace_id`, etc.).
#[derive(Default)]
struct SpanJsonFields(Map<String, Value>);

struct JsonSpanCaptureLayer;

impl<S> Layer<S> for JsonSpanCaptureLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if let Some(span) = ctx.span(id) {
            let mut v = JsonFieldVisitor::default();
            attrs.record(&mut v);
            let mut ext = span.extensions_mut();
            ext.insert(SpanJsonFields(v.fields));
        }
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if let Some(span) = ctx.span(id) {
            let mut v = JsonFieldVisitor::default();
            values.record(&mut v);
            let mut ext = span.extensions_mut();
            if let Some(existing) = ext.get_mut::<SpanJsonFields>() {
                for (k, val) in v.fields {
                    existing.0.insert(k, val);
                }
            } else {
                ext.insert(SpanJsonFields(v.fields));
            }
        }
    }
}

struct JsonEventFormatter {
    include_target: bool,
}

impl<S, N> FormatEvent<S, N> for JsonEventFormatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut obj = Map::with_capacity(12);

        // Merge enclosing span fields (outermost -> innermost) first, then event fields,
        // then write reserved envelope keys last so user fields can never clobber them.
        let mut span_name: Option<&'static str> = None;
        if let Some(scope) = ctx.event_scope() {
            for span in scope.from_root() {
                span_name = Some(span.name());
                let ext = span.extensions();
                if let Some(sf) = ext.get::<SpanJsonFields>() {
                    for (k, v) in &sf.0 {
                        obj.insert(k.clone(), v.clone());
                    }
                }
            }
        }

        let mut visitor = JsonFieldVisitor::default();
        event.record(&mut visitor);
        for (k, v) in visitor.fields {
            obj.insert(k, v);
        }
        if let Some(msg) = visitor.message {
            obj.insert("message".into(), Value::String(msg));
        }
        if let Some(name) = span_name {
            obj.insert("span".into(), Value::String(name.into()));
        }
        let meta = event.metadata();
        obj.insert(
            "timestamp".into(),
            Value::String(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)),
        );
        obj.insert("level".into(), Value::String(meta.level().as_str().into()));
        if self.include_target {
            obj.insert("target".into(), Value::String(meta.target().into()));
        }

        let line = serde_json::to_string(&Value::Object(obj)).unwrap_or_else(|_| "{}".into());
        writeln!(writer, "{line}")
    }
}

/// Resolve effective `LogConfig` combining explicit config with `SIMPLEDB_LOG_FORMAT` / `RUST_LOG`.
pub fn resolve_log_config(base: Option<LogConfig>, cli_format: Option<&str>, cli_level: Option<&str>) -> LogConfig {
    let mut cfg = base.unwrap_or_default();
    if let Ok(env_fmt) = std::env::var("SIMPLEDB_LOG_FORMAT")
        && !env_fmt.trim().is_empty()
    {
        cfg.format = env_fmt;
    }
    if let Some(f) = cli_format.filter(|s| !s.trim().is_empty()) {
        cfg.format = f.to_owned();
    }
    if let Ok(rust_log) = std::env::var("RUST_LOG")
        && !rust_log.trim().is_empty()
    {
        cfg.level = rust_log;
    }
    if let Some(lvl) = cli_level.filter(|s| !s.trim().is_empty()) {
        cfg.level = lvl.to_owned();
    }
    cfg
}

/// Initialize global tracing subscriber with runtime filter reload support.
/// Safe to call multiple times (subsequent calls are no-ops).
pub fn init_tracing(cfg: &LogConfig) {
    let requested = if cfg.level.trim().is_empty() {
        "info".to_owned()
    } else {
        cfg.level.trim().to_owned()
    };
    let (filter, effective_filter_str) = match EnvFilter::try_new(&requested) {
        Ok(f) => (f, requested),
        Err(_) => (EnvFilter::new("info"), "info".to_owned()),
    };
    let (filter_layer, reload_handle) = reload::Layer::new(filter);

    let is_json = cfg.format.eq_ignore_ascii_case("json");
    let res = if is_json {
        let fmt_layer = tracing_subscriber::fmt::layer()
            .event_format(JsonEventFormatter {
                include_target: cfg.include_target,
            })
            .with_ansi(false);
        tracing_subscriber::registry()
            .with(filter_layer)
            .with(JsonSpanCaptureLayer)
            .with(fmt_layer)
            .try_init()
    } else {
        let mut fmt_layer = tracing_subscriber::fmt::layer().with_target(cfg.include_target);
        if let Some(ansi) = cfg.ansi {
            fmt_layer = fmt_layer.with_ansi(ansi);
        }
        tracing_subscriber::registry()
            .with(filter_layer)
            .with(fmt_layer)
            .try_init()
    };

    if res.is_ok() {
        let _ = CURRENT_FILTER.set(RwLock::new(effective_filter_str));
        let _ = RELOAD_FN.set(Box::new(move |spec: &str| {
            let next = EnvFilter::try_new(spec).map_err(|e| format!("invalid log filter '{spec}': {e}"))?;
            reload_handle
                .reload(next)
                .map_err(|e| format!("reload log filter failed: {e}"))?;
            if let Some(cur) = CURRENT_FILTER.get() {
                *cur.write() = spec.to_owned();
            }
            Ok(())
        }));
    }
}

/// Dynamically reload the active tracing `EnvFilter` at runtime (e.g. `"info,simpledb_consensus=debug"`).
pub fn reload_log_filter(spec: &str) -> Result<(), String> {
    let trimmed = spec.trim();
    if trimmed.is_empty() || trimmed.len() > 1024 {
        return Err("log filter must be 1..=1024 characters".into());
    }
    let Some(f) = RELOAD_FN.get() else {
        // Validate syntax even when tracing was initialized externally (e.g., unit/integration test harness).
        EnvFilter::try_new(trimmed).map_err(|e| format!("invalid log filter '{trimmed}': {e}"))?;
        if let Some(cur) = CURRENT_FILTER.get() {
            *cur.write() = trimmed.to_owned();
        } else {
            let _ = CURRENT_FILTER.set(RwLock::new(trimmed.to_owned()));
        }
        return Ok(());
    };
    f(trimmed)
}

pub fn current_log_filter() -> String {
    CURRENT_FILTER
        .get()
        .map(|f| f.read().clone())
        .or_else(|| std::env::var("RUST_LOG").ok())
        .unwrap_or_else(|| "info".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_formatter_serializes_valid_json_with_span_fields() {
        use std::io;
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct BufWriter(Arc<Mutex<Vec<u8>>>);
        impl io::Write for BufWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = BufWriter;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }

        let buf = BufWriter::default();
        let sub = tracing_subscriber::registry()
            .with(JsonSpanCaptureLayer)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(buf.clone())
                    .event_format(JsonEventFormatter {
                        include_target: true,
                    })
                    .with_ansi(false),
            );
        tracing::subscriber::with_default(sub, || {
            let span = tracing::info_span!("http_request", trace_id = "abc123", tenant = "acme");
            let _g = span.enter();
            tracing::warn!(duration_ms = 42.5, "slow query");
        });
        let raw = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let v: serde_json::Value = serde_json::from_str(raw.trim()).unwrap();
        assert_eq!(v["level"], "WARN");
        assert_eq!(v["trace_id"], "abc123");
        assert_eq!(v["tenant"], "acme");
        assert_eq!(v["span"], "http_request");
        assert_eq!(v["message"], "slow query");
        assert_eq!(v["duration_ms"], 42.5);
        assert!(v["timestamp"].as_str().unwrap().ends_with('Z'));
    }
}
