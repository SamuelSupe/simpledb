use anyhow::Result;
use chrono::{SecondsFormat, Utc};
use clap::Parser;
use serde_json::{Map, Value};
use simpledb_mysql_proxy::cli::{MysqlProxyArgs, run_mysql_proxy_cli};
use std::fmt;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;

#[derive(Parser)]
#[command(
    name = "simpledb-mysql-proxy",
    version,
    about = "MySQL v10 proxy for SimpleDB"
)]
struct Cli {
    /// Log output format: text or json (overrides SIMPLEDB_LOG_FORMAT).
    #[arg(long, env = "SIMPLEDB_LOG_FORMAT")]
    log_format: Option<String>,
    /// Tracing filter directive (overrides RUST_LOG).
    #[arg(long)]
    log_level: Option<String>,
    #[command(flatten)]
    args: MysqlProxyArgs,
}

#[derive(Default)]
struct JsonVisitor {
    fields: Map<String, Value>,
    message: Option<String>,
}
impl Visit for JsonVisitor {
    fn record_f64(&mut self, f: &Field, v: f64) {
        if let Some(n) = serde_json::Number::from_f64(v) {
            self.fields.insert(f.name().into(), Value::Number(n));
        }
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        self.fields.insert(f.name().into(), Value::Number(v.into()));
    }
    fn record_u64(&mut self, f: &Field, v: u64) {
        self.fields.insert(f.name().into(), Value::Number(v.into()));
    }
    fn record_bool(&mut self, f: &Field, v: bool) {
        self.fields.insert(f.name().into(), Value::Bool(v));
    }
    fn record_str(&mut self, f: &Field, v: &str) {
        if f.name() == "message" {
            self.message = Some(v.into());
        } else {
            self.fields.insert(f.name().into(), Value::String(v.into()));
        }
    }
    fn record_debug(&mut self, f: &Field, v: &dyn fmt::Debug) {
        let s = format!("{v:?}");
        if f.name() == "message" {
            self.message = Some(s);
        } else {
            self.fields.insert(f.name().into(), Value::String(s));
        }
    }
}

struct ProxyJsonFmt;
impl<S, N> FormatEvent<S, N> for ProxyJsonFmt
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut obj = Map::with_capacity(10);
        let mut v = JsonVisitor::default();
        event.record(&mut v);
        for (k, val) in v.fields {
            obj.insert(k, val);
        }
        if let Some(m) = v.message {
            obj.insert("message".into(), Value::String(m));
        }
        obj.insert(
            "timestamp".into(),
            Value::String(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)),
        );
        obj.insert("level".into(), Value::String(event.metadata().level().as_str().into()));
        obj.insert("target".into(), Value::String(event.metadata().target().into()));
        let line = serde_json::to_string(&Value::Object(obj)).unwrap_or_else(|_| "{}".into());
        writeln!(writer, "{line}")
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let file_cfg = cli
        .args
        .config
        .as_deref()
        .and_then(|p| simpledb_mysql_proxy::MysqlProxyConfig::load_from_json_file(p).ok());
    let eff_fmt = cli
        .log_format
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned)
        .or_else(|| {
            std::env::var("SIMPLEDB_LOG_FORMAT")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| file_cfg.as_ref().map(|c| c.log_format.clone()))
        .unwrap_or_else(|| "text".into());
    let eff_lvl = cli
        .log_level
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned)
        .or_else(|| std::env::var("RUST_LOG").ok().filter(|s| !s.trim().is_empty()))
        .or_else(|| file_cfg.as_ref().map(|c| c.log_level.clone()))
        .unwrap_or_else(|| "info".into());
    let filter = tracing_subscriber::EnvFilter::try_new(&eff_lvl)
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    if eff_fmt.eq_ignore_ascii_case("json") {
        tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .event_format(ProxyJsonFmt)
                    .with_ansi(false),
            )
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
    run_mysql_proxy_cli(cli.args).await
}
