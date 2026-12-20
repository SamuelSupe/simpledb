use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use rand::{Rng, SeedableRng, rngs::StdRng};
use simpledb_sdk::{SdkError, SessionBinding};
use reqwest::{Certificate, Identity, Method};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::{self, BufRead, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::time::sleep;
macro_rules! def_structs {
    ($($(#[$m:meta])* struct $n:ident $(<$($lt:lifetime),*>)? { $($(#[$fm:meta])* $f:ident : $t:ty),* $(,)? })*) => {
        $($(#[$m])* struct $n $(<$($lt),*>)? { $($(#[$fm])* $f: $t),* })*
    };
}
macro_rules! def_enums {
    ($($(#[$m:meta])* enum $n:ident {
        $($(#[$vm:meta])* $v:ident $( ( $($tt:ty),* $(,)? ) )? $( { $($(#[$fm:meta])* $f:ident : $ft:ty),* $(,)? } )?),* $(,)?
    })*) => {
        $($(#[$m])* enum $n { $($(#[$vm])* $v $( ( $($tt),* ) )? $( { $($(#[$fm])* $f: $ft),* } )?,)* })*
    };
}
macro_rules! fns {
    () => {}; ($(#[$m:meta])* fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    }; ($(#[$m:meta])* async fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* async fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    };
}
def_enums! {
    #[derive(ValueEnum, Debug, Clone, Copy)]
    enum DumpFormat { Sql, Jsonl }
    #[derive(ValueEnum, Debug, Clone, Copy)]
    enum LoadFormat { Auto, Sql, Jsonl }
    #[derive(Deserialize)]
    #[serde(tag = "type", rename_all = "lowercase")]
    enum JsonlRecord {
        Meta,
        Ddl { sql: String },
        Row { table: String, columns: Vec<String>, column_types: Vec<String>, values: Vec<Value> },
    }
    #[derive(ValueEnum, Debug, Clone, Copy)]
    enum Workload { PointRead, PointWrite, OltpRw, OltpBatch, BankTransfer, JsonOltp }
    #[derive(Subcommand, Debug)]
    enum Command {
        Repl { #[command(flatten)] conn: ConnOpts }, Exec { #[command(flatten)] conn: ConnOpts, sql: String },
        Dump(DumpArgs), Load(LoadArgs), Bench(BenchArgs),
    }
}
def_structs! {
    #[derive(Parser, Debug)]
    #[command(name = "simpledb-cli", version, about = "Interactive HTTP SQL client & OLTP benchmark suite for SimpleDB")]
    struct Cli { #[command(subcommand)] command: Command }
    #[derive(Args, Debug, Clone)]
    struct ConnOpts {
        /// Discover the Multi-Raft generation and pin it until this process exits.
        #[arg(long)] native: bool,
        #[arg(long, default_value = "http://127.0.0.1:8000")] url: String, #[arg(long, default_value = "default")] tenant: String,
        #[arg(long)] api_key: Option<String>, #[arg(long, default_value = "default")] database: String,
        #[arg(long)] tls_ca: Option<String>, #[arg(long)] tls_client_cert: Option<String>, #[arg(long)] tls_client_key: Option<String>,
    }
    #[derive(Args, Debug)]
    struct DumpArgs { #[command(flatten)] conn: ConnOpts, #[arg(long, value_enum, default_value_t = DumpFormat::Sql)] format: DumpFormat, #[arg(long)] output: String, #[arg(long)] as_of_lsn: Option<u64> }
    #[derive(Args, Debug)]
    struct LoadArgs { #[command(flatten)] conn: ConnOpts, #[arg(long)] input: String, #[arg(long, value_enum, default_value_t = LoadFormat::Auto)] format: LoadFormat, #[arg(long, default_value_t = 100)] batch_size: usize }
    #[derive(Args, Debug)]
    struct BenchArgs {
        #[command(flatten)] conn: ConnOpts, #[arg(long, value_enum, default_value_t = Workload::OltpRw)] workload: Workload,
        #[arg(long, default_value_t = 32)] concurrency: usize, #[arg(long, default_value_t = 10)] duration_secs: u64,
        #[arg(long, default_value_t = 500)] rows: usize, #[arg(long, default_value = "sync")] durability: String, #[arg(long, default_value_t = 50)] batch_size: usize,
    }
    #[derive(Clone)]
    struct HttpClient { binding: SessionBinding, client: reqwest::Client, sql_session: Option<String>, url: String, tenant: String, api_key: Option<String>, database: String }
    #[derive(Deserialize)]
    struct DumpColumnInfo { name: String, #[serde(rename = "type")] data_type: String }
    #[derive(Deserialize)]
    struct DumpTableInfo { name: String, ddl: String, columns: Vec<DumpColumnInfo> }
    #[derive(Deserialize)]
    struct DdlEntry { #[serde(alias = "table")] name: String, #[serde(alias = "sql")] ddl: String }
    #[derive(Deserialize)]
    struct DumpSessionInfo { session_id: String, as_of_lsn: u64, tables: Vec<DumpTableInfo>, #[serde(default)] sequence_ddls: Vec<DdlEntry>, #[serde(default)] foreign_key_ddls: Vec<DdlEntry>, views: Vec<DdlEntry>, triggers: Vec<DdlEntry> }
    #[derive(Deserialize)]
    struct DumpScanPage { rows: Vec<Vec<Value>>, has_more: bool, #[serde(default)] next_key_b64: Option<String> }
    #[derive(Default)]
    struct SqlSplitter { cur: String, quote: Option<u8>, line_cmt: bool, blk_cmt: bool, begin_depth: usize, in_trigger: bool, in_create: bool, after_dot: bool, cond_cmt: bool, prev_word: String, word: String, pending_escape: bool }
    #[derive(Debug)]
    struct ReplyInfo { distributed: bool, replayed: bool }
    #[derive(Default)]
    struct LoadCounts { ddl: usize, rows: u64, batches: usize }
    #[derive(Default)]
    struct LoadSummary { applied: LoadCounts, replayed: LoadCounts }
    struct LoadBatcher<'a> { hc: &'a mut HttpClient, run_id: String, bs: usize, batch: Vec<Value>, batch_bytes: usize, counts: LoadSummary }
}

impl HttpClient {
    fns! {
        fn is_dist(h: &reqwest::header::HeaderMap) -> bool => h.contains_key("x-db-global-ts") || h.contains_key("x-db-catalog-version");
        fn req(&self, m: Method, path: &str) -> reqwest::RequestBuilder => { let r = self.client.request(m, format!("{}{path}", self.url)).header("x-db-tenant", &self.tenant).header("x-db-database", &self.database); let r = self.api_key.iter().fold(r, |r, k| r.header("authorization", format!("Bearer {k}"))); self.sql_session.iter().fold(r, |r, id| r.header("x-db-session-id", id)) };
        async fn q(&self, sql: &str) -> Result<Value> => self.query(sql, None, None, None).await.map(|(v, _)| v);
        async fn tx_raw(&self, path: &str, tx_id: Option<&str>, body: &Value) -> Result<(Value, ReplyInfo)> => {
            let mut h=Vec::new();
            if let Some(id)=tx_id { h.push(("x-tx-id",id.to_owned())); }
            if path=="/v1/tx/commit" {h.push(("idempotency-key",uuid::Uuid::new_v4().to_string()));}
            self.post_json(path,&h,body,1).await
        };
        async fn read_body_bounded(mut resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>> => {
            if resp.content_length().is_some_and(|n| n > max_bytes as u64) {
                bail!("HTTP response exceeded {max_bytes} byte limit");
            }
            let mut buf = Vec::with_capacity(resp.content_length().map_or(0, |n| (n as usize).min(64 << 10)));
            while let Some(chunk) = resp.chunk().await? {
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    bail!("HTTP response exceeded {max_bytes} byte limit");
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(buf)
        };
        fn validate_sql_session_id(raw: &str) -> Result<String> => {
            let parsed = uuid::Uuid::parse_str(raw.trim())
                .map_err(|_| anyhow::anyhow!("server returned invalid session_id"))?;
            Ok(parsed.to_string())
        };
        fn validate_dump_session_id(raw: &str) -> Result<String> => {
            let s = raw.trim();
            ensure!(
                !s.is_empty()
                    && s.len() <= 128
                    && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                "server returned invalid dump session_id"
            );
            Ok(s.to_owned())
        };
        async fn delete_path(&self, path: &str, ok_404: bool) -> Result<()> => { let r = self.binding.send(self.req(Method::DELETE, path).timeout(Duration::from_secs(10)),None).await?; let st = r.status(); let err_body = if st.is_success() || (ok_404 && st.as_u16() == 404) { String::new() } else { String::from_utf8_lossy(&Self::read_body_bounded(r, 1 << 20).await.unwrap_or_default()).into_owned() }; ensure!(st.is_success() || (ok_404 && st.as_u16() == 404), "HTTP {st}: {err_body}"); Ok(()) };
        async fn tx_batch(&self, stmts: Vec<Value>, k: &str) -> Result<(u64, ReplyInfo)> => {
            let (v, info): (Value, _) = self.post_json("/v1/tx/batch", &[("idempotency-key", k.into())], &json!({"statements": stmts}), 4).await?;
            let results = v["results"].as_array().context("invalid tx_batch")?;
            Ok((results.iter().map(|r| r["rows_affected"].as_u64().unwrap_or(0)).sum(), info))
        };
        async fn ensure_sql_session(&mut self) -> Result<()> => { if self.sql_session.is_none() { let (v, _): (Value, _) = self.post_json("/v1/sessions", &[], &json!({}), 1).await?; let raw = v["session_id"].as_str().ok_or_else(|| anyhow::anyhow!("missing session_id"))?; self.sql_session = Some(Self::validate_sql_session_id(raw)?); } Ok(()) };
        async fn close_sql_session(&mut self) -> Result<()> => { if let Some(id) = self.sql_session.take() { let id = Self::validate_sql_session_id(&id)?; self.delete_path(&format!("/v1/sessions/{id}"), false).await?; } Ok(()) };
        async fn bench_post(&self, path: &str, dur: &str, body: &Value) -> Result<String> => { let mut op = self.req(Method::POST, path).timeout(Duration::from_secs(60)).header("x-db-durability", dur).json(body);
            let write=path=="/v1/tx/batch" || body["sql"].as_str().is_some_and(|sql|!is_safe_ro_retry_sql(sql));
            let key=(write && self.binding.identity().is_some()).then(||uuid::Uuid::new_v4().to_string());
            if let Some(k)=&key {op=op.header("idempotency-key",k);}
            let r = self.binding.send(op,key.as_deref()).await?;
            let status=r.status();
            let role = r.headers().get("x-db-node-role").and_then(|v| v.to_str().ok()).unwrap_or("primary").into();
            let raw = Self::read_body_bounded(r, 64 << 20).await?;
            self.binding.check_error(status.as_u16(),&raw,key.as_deref())?;
            ensure!(status.is_success(), "HTTP {status}");
            Ok(role) };
        async fn query(&self, sql: &str, tx: Option<&str>, lsn: Option<u64>, idem: Option<&str>) -> Result<(Value, ReplyInfo)> => { let generated = (tx.is_none() && self.binding.identity().is_some() && idem.is_none() && !is_safe_ro_retry_sql(sql)).then(||uuid::Uuid::new_v4().to_string());
            let idem=idem.or(generated.as_deref());
            let retry = tx.is_none() && (idem.is_some() || is_safe_ro_retry_sql(sql)); let h: Vec<_> = [tx.map(|v| ("x-tx-id", v.into())), lsn.map(|v| ("x-db-min-lsn", v.to_string())), idem.map(|v| ("idempotency-key", v.into()))].into_iter().flatten().collect(); self.post_json("/v1/query", &h, &json!({ "sql": sql, "params": [] }), if retry { 4 } else { 1 }).await };
        async fn new(conn: &ConnOpts, pool: usize) -> Result<Self> => { let mut b = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).tcp_nodelay(true).tcp_keepalive(Duration::from_secs(15)).connect_timeout(Duration::from_secs(10)).no_gzip().no_zstd().pool_max_idle_per_host(pool.max(64)); if let Some(ca) = &conn.tls_ca { b = Certificate::from_pem_bundle(&std::fs::read(ca)?)?.into_iter().fold(b, |b, c| b.add_root_certificate(c)); } match (&conn.tls_client_cert, &conn.tls_client_key) { (Some(cp), Some(kp)) => { b = b.identity(Identity::from_pem(&[std::fs::read(cp)?, b"\n".to_vec(), std::fs::read(kp)?].concat())?); } (None, None) => {} _ => bail!("both --tls-client-cert and --tls-client-key must be provided together"), } let client=b.build()?;
            let binding=if conn.native { SessionBinding::discover(&client,&conn.url,true).await? } else { SessionBinding::standalone() };
            Ok(Self { binding,client, sql_session: None, url: conn.url.trim_end_matches('/').into(), tenant: conn.tenant.clone(), api_key: conn.api_key.clone(), database: conn.database.clone() }) };
        async fn post_raw(&self, path: &str, hdrs: &[(&str, String)], body: &Value, max_attempts: usize) -> Result<(String, ReplyInfo)> => { let attempts = if self.sql_session.is_some() { 1 } else { max_attempts.max(1) }; let key=hdrs.iter().find(|(name,_)|*name=="idempotency-key").map(|(_,k)|k.as_str());
            for attempt in 0..attempts {
                if attempt>0 {self.binding.verify_target(&self.client,&self.url,key).await?;}
                let r = hdrs.iter().fold(self.req(Method::POST, path).timeout(Duration::from_secs(60)), |r, (k, v)| r.header(*k, v)); let retry = attempt + 1 < attempts; match self.binding.send(r.json(body),key).await { Ok(resp) if matches!(resp.status().as_u16(), 429 | 502..=504) && retry => {} Ok(resp) => { let st = resp.status();
                let info = ReplyInfo {
                    distributed: Self::is_dist(resp.headers()),
                    replayed: resp.headers().get("x-idempotency-replayed").is_some_and(|v| v == "true"),
                }; let raw = match Self::read_body_bounded(resp, 64 << 20).await { Ok(b) => b, Err(_) if retry && st.is_success() => { sleep(Duration::from_millis(100u64 << attempt)).await; continue; } Err(e) if st.is_success() => return Err(e), Err(_) => Vec::new() }; let txt = String::from_utf8(raw).map_err(|e| anyhow::anyhow!("invalid UTF-8 HTTP response: {e}"))?; self.binding.check_error(st.as_u16(),txt.as_bytes(),key)?;
                ensure!(st.is_success(), "HTTP {st}: {txt}"); return Ok((txt, info)); } Err(SdkError::Transport(_)) if retry => {} Err(e) => return Err(e.into()), } sleep(Duration::from_millis(100u64 << attempt)).await; } bail!("{path} retries exhausted") };
    }
    async fn post_json<T: DeserializeOwned>(&self, path: &str, hdrs: &[(&str, String)], body: &Value, max_attempts: usize) -> Result<(T, ReplyInfo)> { let (txt, info) = self.post_raw(path, hdrs, body, max_attempts).await?; Ok((serde_json::from_str(&txt)?, info)) }
}
#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Repl { conn } => run_repl(conn).await,
        Command::Exec { conn, sql } => { print_query_result(&HttpClient::new(&conn, 4).await?.q(&sql).await?); Ok(()) }
        Command::Dump(a) => run_dump(a).await, Command::Load(a) => run_load(a).await, Command::Bench(a) => run_bench(a).await,
    }
}
fns! {
    async fn run_repl(conn: ConnOpts) -> Result<()> => {
        use tokio::io::AsyncBufReadExt;
        let mut hc = HttpClient::new(&conn, 4).await?; let (mut active_tx, mut last_lsn) = (None::<String>, None::<u64>);
        println!("Connected to {} (tenant={}, db={})\nCommands: \\begin, \\commit, \\rollback, \\tenant <slug>, \\health, \\quit", hc.url, hc.tenant, hc.database);
        let (mut reader, mut stdout, mut buf) = (tokio::io::BufReader::new(tokio::io::stdin()), io::stdout(), Vec::new()); loop {
            hc.binding.ensure_current(None)?; let tag = if active_tx.is_some() { "[TX] " } else { "" }; print!("simpledb({}/{}) {tag}> ", hc.tenant, hc.database);
            let _ = stdout.flush(); buf.clear(); let n = match reader.read_until(b'\n', &mut buf).await {
                Ok(0) => break, Ok(n) => n, Err(e) => { eprintln!("ERROR reading stdin: {e}"); break; }
            }; let Ok(raw) = std::str::from_utf8(&buf[..n]) else { eprintln!("ERROR: invalid UTF-8 input line"); continue; };
            let cmd = raw.trim().trim_end_matches(';').trim(); if cmd.is_empty() { continue; }
            let is_quit = matches!(cmd, "\\quit" | "\\q") || cmd.eq_ignore_ascii_case("exit"); if is_quit || cmd.starts_with("\\tenant ") {
                if let Some(tid) = active_tx.take() { let _ = hc.tx_raw("/v1/tx/rollback", Some(&tid), &json!({ "tx_id": tid })).await; }
                if is_quit { break; }
                (hc.tenant, last_lsn) = (cmd[8..].trim().into(), None); println!("Switched tenant to '{}'", hc.tenant);
            } else if cmd == "\\health" {
                let u = format!("{}/v1/health", hc.url);
                match async {
                    let resp = hc.binding.send(hc.client.get(u).timeout(Duration::from_secs(60)), None).await?;
                    let raw = HttpClient::read_body_bounded(resp, 4 << 20).await?;
                    Ok::<_, anyhow::Error>(serde_json::from_slice::<Value>(&raw)?)
                }.await {
                    Ok(v) => println!("{}", serde_json::to_string_pretty(&v).unwrap_or_else(|_| v.to_string())), Err(e) => eprintln!("ERROR: {e}"),
                }
            } else if cmd == "\\begin" || cmd.eq_ignore_ascii_case("BEGIN") {
                if active_tx.is_some() { eprintln!("ERROR: a transaction is already active; commit or rollback first"); continue; }
                match hc.tx_raw("/v1/tx/begin", None, &json!({})).await {
                    Ok((r, _)) => if let Some(id) = r["tx_id"].as_str() { active_tx = Some(id.into()); println!("Transaction started: {id}"); } else { println!("Error: {r}"); },
                    Err(e) => eprintln!("ERROR: {e}"),
                }
            } else if matches!(cmd, "\\commit" | "\\rollback") || cmd.eq_ignore_ascii_case("COMMIT") || cmd.eq_ignore_ascii_case("ROLLBACK") {
                let Some(tid) = active_tx.take() else { println!("No active transaction"); continue; };
                let ep = if cmd == "\\commit" || cmd.eq_ignore_ascii_case("COMMIT") { "/v1/tx/commit" } else { "/v1/tx/rollback" };
                match hc.tx_raw(ep, Some(&tid), &json!({ "tx_id": tid })).await {
                    Ok((r, info)) => { if !info.distributed { last_lsn = r["commit_lsn"].as_u64().or(last_lsn); } println!("{r}"); }
                    Err(e) => eprintln!("ERROR: {e}"),
                }
            } else {
                match hc.query(cmd, active_tx.as_deref(), last_lsn, None).await {
                    Ok((resp, info)) => {
                        if !info.distributed && let Some(l) = resp["lsn"].as_u64() { last_lsn = Some(last_lsn.unwrap_or(0).max(l)); }
                        if let Some(db) = resp["new_database"].as_str() { hc.database = db.into(); }
                        print_query_result(&resp);
                    }
                    Err(e) => eprintln!("ERROR: {e}"),
                }
            }
        }
        if let Some(tid) = active_tx.take() { let _ = hc.tx_raw("/v1/tx/rollback", Some(&tid), &json!({ "tx_id": tid })).await; }
        Ok(())
    };
    fn print_query_result(resp: &Value) => {
        if let Some(rs) = resp["results"].as_array() { return rs.iter().for_each(print_query_result); }
        let cols = resp["columns"].as_array().map_or(&[][..], Vec::as_slice); let rows = resp["rows"].as_array().map_or(&[][..], Vec::as_slice);
        let (lsn, role, ms) = (resp["lsn"].as_u64().unwrap_or(0), resp["node_role"].as_str().unwrap_or("unknown"), resp["execution_ms"].as_f64().unwrap_or(0.0));
        if cols.is_empty() { return println!("Query OK, {} rows affected (lsn={lsn} | role={role} | {ms:.2} ms)", resp["rows_affected"].as_u64().unwrap_or(0)); }
        let hdrs: Vec<String> = cols.iter().map(|c| c["name"].as_str().unwrap_or("").into()).collect();
        let fmt_c = |c: &Value| match c { Value::Null => "NULL".into(), Value::String(s) => s.clone(), o => o.to_string() };
        let srows: Vec<Vec<String>> = rows.iter().map(|r| r.as_array().map_or(vec![], |a| a.iter().map(fmt_c).collect())).collect();
        let w: Vec<usize> = (0..hdrs.len()).map(|i| srows.iter().filter_map(|r| r.get(i)).map(String::len).fold(hdrs[i].len(), usize::max)).collect();
        let sep = w.iter().map(|n| format!("+{}", "-".repeat(*n + 2))).collect::<String>() + "+";
        let prow = |cells: &[String]| { for (i, c) in cells.iter().enumerate() { print!("| {:width$} ", c, width = w.get(i).copied().unwrap_or(c.len())); } println!("|"); };
        println!("{sep}"); prow(&hdrs); println!("{sep}"); srows.iter().for_each(|r| prow(r));
        println!("{sep}\n({} rows | lsn={lsn} | role={role} | {ms:.2} ms)", srows.len());
    };
    async fn run_bench(a: BenchArgs) -> Result<()> => {
        use Workload::*;
        let hc = HttpClient::new(&a.conn, a.concurrency).await?; let (cities, r) = (["Shanghai", "Beijing", "Tokyo", "London", "NYC"], a.rows);
        let (tbl, cols, chunk, n, extra) = match a.workload {
            BankTransfer => ("bench_accounts", "id, balance", 50, r.max(20), "balance BIGINT NOT NULL"),
            JsonOltp => ("bench_events", "id, payload", 25, r, "payload JSON NOT NULL"),
            _ => ("bench_kv", "id, val, cnt", 50, r, "val VARCHAR(128), cnt BIGINT"),
        }; let _ = hc.q(&format!("DROP TABLE IF EXISTS {tbl}")).await; hc.q(&format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, {extra})")).await?;
        if matches!(a.workload, JsonOltp) { hc.q("CREATE INDEX idx_ev_inv ON bench_events (payload) USING INVERTED").await?; }
        let row_val = |i: usize| match a.workload {
            BankTransfer => format!("({i}, 10000)"),
            JsonOltp => format!(r#"({i}, '{{"user":{{"city":"{}","tier":"vip"}},"score":{},"tags":["rust","oltp"]}}')"#, cities[i % 5], (i % 100) + 1),
            _ => format!("({i}, 'payload_{i}', 0)"),
        }; for s in (1..=n).step_by(chunk) {
            let v: Vec<_> = (s..=(s + chunk - 1).min(n)).map(row_val).collect();
            hc.q(&format!("INSERT INTO {tbl} ({cols}) VALUES {}", v.join(","))).await?;
        }
        sleep(Duration::from_millis(100)).await; let ctrs: [Arc<AtomicU64>; 4] = std::array::from_fn(|_| Arc::new(AtomicU64::new(0)));
        let (deadline, start_all) = (Instant::now() + Duration::from_secs(a.duration_secs), Instant::now());
        let mut handles = Vec::with_capacity(a.concurrency); for wid in 0..a.concurrency {
            let (hc, dur, c) = (hc.clone(), a.durability.clone(), ctrs.clone()); let (wl, rows, bs) = (a.workload, a.rows, a.batch_size.max(1));
            handles.push(tokio::spawn(async move {
                let mut rng = StdRng::seed_from_u64(0x9e3779b97f4a7c15u64 ^ (wid as u64 + 1));
                let (mut lats, mut seq) = (Vec::with_capacity(4096), 0u64);
                let qj = |sql: &str, p: Value| (1u64, "/v1/query", json!({"sql": sql, "params": p}));
                const Q_SEL: &str = "SELECT id, val, cnt FROM bench_kv WHERE id = ?";
                const Q_UPD: &str = "UPDATE bench_kv SET cnt = cnt + 1 WHERE id = ?";
                while Instant::now() < deadline {
                    seq += 1; let (t0, id) = (Instant::now(), rng.random_range(1..=rows.max(1)) as i64); let (ops, path, body) = match wl {
                        PointRead => qj(Q_SEL, json!([id])), PointWrite => qj(Q_UPD, json!([id])),
                        OltpRw => qj(if (seq + wid as u64).is_multiple_of(5) { Q_UPD } else { Q_SEL }, json!([id])),
                        OltpBatch => (bs as u64, "/v1/query/batch", json!({"queries": (0..bs).map(|_| json!({"sql": Q_SEL, "params": [rng.random_range(1..=rows.max(1)) as i64]})).collect::<Vec<_>>()})),
                        BankTransfer => {
                            let n = rows.max(20) as i64; let (x, y) = (rng.random_range(1..=n), rng.random_range(1..=n));
                            let y = if y == x { (x % n) + 1 } else { y }; let ((lo, hi), d) = if x < y { ((x, y), -1i64) } else { ((y, x), 1i64) };
                            let u = "UPDATE bench_accounts SET balance = balance";
                            (1, "/v1/tx/batch", json!({"statements": [{"sql": format!("{u} + ? WHERE id = ?"), "params": [d, lo]}, {"sql": format!("{u} - ? WHERE id = ?"), "params": [d, hi]}]}))
                        }
                        JsonOltp if seq.is_multiple_of(5) => qj("UPDATE bench_events SET payload = JSON_SET(payload, '$.user.city', ?) WHERE id = ?", json!([cities[(seq as usize) % 5], id])),
                        JsonOltp => qj("SELECT id, payload->>'$.user.city' FROM bench_events WHERE payload->>'$.user.city' = ? LIMIT 10", json!([cities[(id as usize) % 5]])),
                    }; let result = hc.bench_post(path, &dur, &body).await;
                    if hc.binding.is_closed() {
                        if let Err(error) = result { eprintln!("Benchmark stopped: {error}"); }
                        break;
                    }
                    if let Ok(role) = result {
                        c[0].fetch_add(ops, Ordering::Relaxed); c[if role == "replica" { 3 } else { 2 }].fetch_add(1, Ordering::Relaxed);
                        lats.push(t0.elapsed().as_micros() as u64);
                    } else { c[1].fetch_add(1, Ordering::Relaxed); }
                }
                lats
            }));
        }
        let mut lat = Vec::new(); for h in handles { lat.extend(h.await?); }
        hc.binding.ensure_current(None)?;
        lat.sort_unstable(); let elapsed = start_all.elapsed().as_secs_f64(); let [ok, err, ph, rh] = ctrs.map(|c| c.load(Ordering::Relaxed));
        let pct = |p: f64| lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1))).copied().unwrap_or(0) as f64 / 1000.0;
        let (tps, p50, p95, p99) = (ok as f64 / elapsed.max(0.001), pct(0.50), pct(0.95), pct(0.99));
        println!("\n=== SimpleDB Benchmark Report ({:?}) ===\nDuration:      {elapsed:.2}s | Concurrency: {}\nTotal Ops:     {ok} ok, {err} err\nThroughput:    {tps:.1} ops/sec\nLatency (ms):  P50={p50:.2} | P95={p95:.2} | P99={p99:.2}\nRouting Split: primary={ph} | replica={rh}", a.workload, a.concurrency);
        if matches!(a.workload, BankTransfer) {
            let chk = hc.q("SELECT SUM(balance) AS total FROM bench_accounts").await?;
            println!("Balance Invariant Check: expected={}, actual={}", a.rows.max(20) as i64 * 10_000, chk["rows"][0][0]);
        }
        Ok(())
    };
}
fns! {
    fn quote_ident(s: &str) -> String => format!("`{}`", s.replace('`', "``"));
    fn escape_sql_string(s: &str) -> String => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''").replace('\n', "\\n").replace('\r', "\\r").replace('\0', "\\0"));
    fn is_blob_type(ct: &str) -> bool => matches!(ct.trim().split(|c: char| c.is_ascii_whitespace() || c == '(').next().unwrap_or("").to_ascii_uppercase().as_str(), "BLOB" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" | "BINARY" | "VARBINARY");
    fn is_json_type(ct: &str) -> bool => ct.trim().eq_ignore_ascii_case("JSON");
    fn is_json_null_marker(v: &Value) -> bool => v.as_object().is_some_and(|o| o.len() == 1 && o.get("$smdb_json_null") == Some(&Value::Bool(true)));
    fn unwrap_dump_json(v: &Value) -> &Value => v.as_object().filter(|o| o.len() == 1).and_then(|o| o.get("$smdb_json")).unwrap_or(v);
    fn f64_sentinel(v: &Value) -> Option<&str> => v.as_object().filter(|o| o.len() == 1).and_then(|o| o.get("$smdb_f64")).and_then(Value::as_str).filter(|s| matches!(*s, "NaN" | "Infinity" | "-Infinity"));
    fn is_valid_hex_str(s: &str) -> bool => s.len().is_multiple_of(2) && s.bytes().all(|b| b.is_ascii_hexdigit());
    fn is_line_cmt(b: &[u8], i: usize) -> usize => if b[i] == b'#' { 1 } else if b[i] == b'-' && b.get(i + 1) == Some(&b'-') && b.get(i + 2).is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control()) { 2 } else { 0 };
    fn is_safe_ro_retry_sql(sql: &str) -> bool => {
        let (bytes, mut i, mut toks, mut saw_semi) = (sql.as_bytes(), 0usize, Vec::<String>::new(), false); while i < bytes.len() {
            let b = bytes[i]; if b.is_ascii_whitespace() { i += 1; continue; }
            if is_line_cmt(bytes, i) > 0 { i += bytes[i..].iter().position(|&c| c == b'\n').map_or(bytes.len() - i, |p| p + 1); continue; }
            if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                if bytes.get(i + 2) == Some(&b'!') { return false; }
                i += bytes[i + 2..].windows(2).position(|w| w == b"*/").map_or(bytes.len() - i, |p| p + 4); continue;
            }
            if b == b';' { saw_semi = true; i += 1; continue; }
            if saw_semi { return false; }
            if matches!(b, b'\'' | b'"' | b'`') {
                let q = b; let start = i + 1; i += 1; while i < bytes.len() {
                    if bytes[i] == b'\\' && q != b'`' { i = (i + 2).min(bytes.len()); continue; }
                    if bytes[i] == q {
                        if bytes.get(i + 1) == Some(&q) { i += 2; continue; }
                        if q == b'`' { toks.push(sql[start..i].replace("``", "`").to_ascii_uppercase()); }
                        i += 1; break;
                    }
                    i += 1;
                }
                continue;
            }
            if b.is_ascii_alphanumeric() || b == b'_' {
                let start = i; while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') { i += 1; }
                toks.push(sql[start..i].to_ascii_uppercase()); continue;
            }
            i += 1;
        }
        let Some(first) = toks.first().map(String::as_str) else { return false };
        if !matches!(first, "SELECT" | "SHOW" | "DESCRIBE" | "DESC") { return false; }
        if toks.iter().any(|t| matches!(t.as_str(), "GET_LOCK" | "RELEASE_LOCK" | "LAST_INSERT_ID")) { return false; }
        if toks.windows(2).any(|w| w[0] == "FOR" && matches!(w[1].as_str(), "UPDATE" | "SHARE")) { return false; }
        if toks.windows(4).any(|w| w[0] == "LOCK" && w[1] == "IN" && w[2] == "SHARE" && w[3] == "MODE") { return false; }
        true
    };
    fn sql_literal_for_col(v: &Value, ct: &str) -> String => {
        if !is_json_type(ct) && let Some(f) = f64_sentinel(v) { return format!("CAST('{f}' AS DOUBLE)"); }
        match v {
            v if is_json_type(ct) && is_json_null_marker(v) => "'null'".into(),
            Value::Null => "NULL".into(),
            _ if is_json_type(ct) => escape_sql_string(&unwrap_dump_json(v).to_string()),
            Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.into(),
            // Exponent notation keeps the SQL parser from rounding through DECIMAL.
            Value::Number(n) if n.is_f64() => format!("{:e}", n.as_f64().unwrap()),
            Value::Number(n) => n.to_string(),
            Value::String(s) if is_blob_type(ct) && is_valid_hex_str(s) => format!("X'{s}'"),
            Value::String(s) => escape_sql_string(s),
            _ => escape_sql_string(&v.to_string()),
        }
    };
    fn jsonl_row_stmt(table: &str, columns: &[String], types: &[String], mut values: Vec<Value>) -> Result<Value> => {
        ensure!(!table.is_empty() && !columns.iter().any(String::is_empty), "missing table or column name");
        ensure!(columns.len() == types.len() && columns.len() == values.len(),
            "table {table}: {} columns, {} column types, {} values", columns.len(), types.len(), values.len());
        for ((name, ct), val) in columns.iter().zip(types).zip(&mut values) {
            ensure!(!ct.trim().is_empty(), "missing column type for {table}.{name}");
            if val.is_null() { continue; }
            if is_blob_type(ct) {
                let hex = val.as_str().filter(|s| is_valid_hex_str(s))
                    .with_context(|| format!("invalid hexadecimal value for {table}.{name}"))?;
                *val = json!({"$smdb_hex": hex});
            } else if is_json_type(ct) {
                *val = Value::String(if is_json_null_marker(val) { "null".into() } else { unwrap_dump_json(val).to_string() });
            }
        }
        let cols = columns.iter().map(|name| quote_ident(name)).collect::<Vec<_>>().join(", ");
        let tbl = quote_ident(table);
        let ph = vec!["?"; values.len()].join(", ");
        Ok(json!({"sql": format!("INSERT INTO {tbl} ({cols}) VALUES ({ph})"), "params": values}))
    };
    fn write_ddl(w: &mut impl Write, fmt: DumpFormat, k: &str, n: &str, sql: &str) -> Result<()> => { match fmt { DumpFormat::Sql => writeln!(w, "{sql};")?, DumpFormat::Jsonl => writeln!(w, "{}", json!({"type": "ddl", k: n, "sql": sql}))? }; Ok(()) };
    fn sanitize_sql_comment(s: &str) -> String => s.chars().map(|c| if matches!(c, '\r' | '\n' | '\0') { ' ' } else { c }).collect();
    fn dump_header(fmt: DumpFormat, tn: &str, db: &str, lsn: u64) -> String => match fmt { DumpFormat::Sql => format!("-- SimpleDB logical dump (tenant={}, db={}, as_of_lsn={lsn})", sanitize_sql_comment(tn), sanitize_sql_comment(db)), DumpFormat::Jsonl => json!({"type": "meta", "tenant": tn, "database": db, "as_of_lsn": lsn}).to_string() };
    #[allow(clippy::too_many_arguments)] fn write_dump_row(w: &mut impl Write, fmt: DumpFormat, tbl: &str, qtbl: &str, cl: &str, cn: &[&str], ct: &[&str], r: &[Value]) -> Result<()> => { let get = |i| r.get(i).unwrap_or(&Value::Null); match fmt { DumpFormat::Sql => { let v: Vec<_> = ct.iter().enumerate().map(|(i, c)| sql_literal_for_col(get(i), c)).collect(); writeln!(w, "INSERT INTO {qtbl} ({cl}) VALUES ({});", v.join(", "))? } DumpFormat::Jsonl => { let v: Vec<_> = (0..cn.len()).map(|i| get(i).clone()).collect(); writeln!(w, "{}", json!({"type": "row", "table": tbl, "columns": cn, "column_types": ct, "values": v}))? } }; Ok(()) };
    fn deterministic_load_run_id_file(tenant: &str, db: &str, path: &str) -> Result<String> => { let mut h = Sha256::new(); for p in [tenant.as_bytes(), &[0u8], db.as_bytes(), &[0u8]] { h.update(p); } io::copy(&mut std::fs::File::open(path)?, &mut h)?; Ok(h.finalize()[..16].iter().map(|b| format!("{b:02x}")).collect()) };
    async fn run_load(a: LoadArgs) -> Result<()> => {
        let mut hc = HttpClient::new(&a.conn, 8).await?;
        let res = load_file(&mut hc, &a.input, a.format, a.batch_size).await;
        let LoadSummary { applied, replayed } = match (res, hc.close_sql_session().await) {
            (Err(l), Err(c)) => bail!("{l:#}; failed to close SQL session: {c:#}"),
            (Err(e), _) | (_, Err(e)) => return Err(e),
            (Ok(c), Ok(())) => c,
        };
        println!("Loaded {} DDL statements and {} rows ({} batches) from {}", applied.ddl, applied.rows, applied.batches, a.input);
        if replayed.ddl + replayed.batches > 0 {
            println!("Replayed prior receipts for {} DDL statements and {} rows ({} batches). Current target contents were not verified.",
                replayed.ddl, replayed.rows, replayed.batches);
        }
        Ok(())
    };
}

struct TempFileGuard(std::path::PathBuf, bool);
impl Drop for TempFileGuard { fns! { fn drop(&mut self) => if self.1 { let _ = std::fs::remove_file(&self.0); }; } }

impl SqlSplitter {
    fns! {
        fn emit(&mut self, out: &mut Vec<String>) => { let t = self.cur.trim(); if !t.is_empty() { out.push(t.to_string()); } self.cur.clear(); };
        fn push_ch(&mut self, s: &str, i: &mut usize) => { let ch = s[*i..].chars().next().unwrap(); self.cur.push(ch); *i += ch.len_utf8(); };
        fn finish(&mut self, out: &mut Vec<String>) => { self.flush_word(); self.emit(out); };
    }
    // BUG-88 + SRV-P1-6: track CREATE TRIGGER, nested CASE/BEGIN blocks, dot-qualified `.end`, and `/*!...*/`.
    fn flush_word(&mut self) {
        if self.word.is_empty() { return; }
        let up = self.word.to_ascii_uppercase(); self.word.clear(); if std::mem::replace(&mut self.after_dot, false) { return; }
        let nest = self.begin_depth > 0 && self.prev_word != "END"; match up.as_str() {
            "CREATE" if self.begin_depth == 0 => self.in_create = true,
            "TABLE" | "VIEW" | "INDEX" | "DATABASE" | "SCHEMA" if self.in_create => { self.in_create = false; }
            "TRIGGER" if self.in_create => (self.in_trigger, self.in_create) = (true, false), "BEGIN" if self.in_trigger => self.begin_depth += 1,
            "CASE" if nest => self.begin_depth += 1,
            "END" if self.begin_depth > 0 => { self.begin_depth -= 1; self.in_trigger &= self.begin_depth > 0; }
            _ => {}
        }
        self.prev_word = up;
    }
    fn feed_line(&mut self, input: &str, out: &mut Vec<String>) {
        let (bytes, mut i) = (input.as_bytes(), 0usize); while i < bytes.len() {
            if self.line_cmt {
                let Some(p) = bytes[i..].iter().position(|&c| c == b'\n') else { break; }; (self.line_cmt, i) = (false, i + p + 1);
                self.cur.push('\n'); continue;
            }
            if self.blk_cmt {
                let end = bytes[i..].windows(2).position(|w| w == b"*/"); let take = end.map_or(bytes.len() - i, |p| p + 2);
                if end.is_some() { self.cur.push(' '); self.blk_cmt = false; }
                i += take; continue;
            }
            let b = bytes[i]; if let Some(q) = self.quote {
                if std::mem::take(&mut self.pending_escape) { self.push_ch(input, &mut i); } else if b == b'\\' && q != b'`' {
                    self.cur.push('\\'); i += 1; if i < bytes.len() { self.push_ch(input, &mut i); } else { self.pending_escape = true; }
                } else if b == q && bytes.get(i + 1) == Some(&q) { self.cur.push_str(&input[i..i + 2]); i += 2; } else {
                    if b == q { self.quote = None; }
                    self.push_ch(input, &mut i);
                }
            } else if self.cond_cmt && b == b'*' && bytes.get(i + 1) == Some(&b'/') {
                self.flush_word(); self.cur.push_str("*/"); (self.cond_cmt, self.after_dot, i) = (false, false, i + 2);
            } else if !self.cond_cmt && is_line_cmt(bytes, i) > 0 {
                self.flush_word(); self.line_cmt = true; i += is_line_cmt(bytes, i);
            } else if !self.cond_cmt && b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                self.flush_word();
                if bytes.get(i + 2) == Some(&b'!') { self.cond_cmt = true; self.cur.push_str("/*!"); i += 3; } else { self.blk_cmt = true; i += 2; }
            } else if matches!(b, b'\'' | b'"' | b'`') {
                self.flush_word(); (self.after_dot, self.quote) = (false, Some(b)); self.cur.push(b as char); i += 1;
            } else {
                if b.is_ascii_alphanumeric() || b == b'_' { self.word.push(b as char); } else {
                    self.flush_word(); if b == b'.' || !b.is_ascii_whitespace() { self.after_dot = b == b'.'; }
                    if !b.is_ascii_whitespace() { self.prev_word.clear(); }
                }
                if b == b';' && self.begin_depth == 0 && !self.cond_cmt {
                    self.emit(out); (self.in_trigger, self.in_create, self.after_dot, i) = (false, false, false, i + 1); self.prev_word.clear();
                } else { self.push_ch(input, &mut i); }
            }
        }
    }
}
fns! {
    async fn run_dump(a: DumpArgs) -> Result<()> => {
        ensure!(!a.conn.native, "logical dump requires a single Cell. Multi-Raft clusters use native archive and restore-native");
        let hc = HttpClient::new(&a.conn, 4).await?; let env_u = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u64>().ok());
        let (mut body, mut hdrs) = (json!({ "database": hc.database }), Vec::new());
        if let Some(l) = a.as_of_lsn { body["as_of_lsn"] = json!(l); hdrs.push(("x-db-as-of-lsn", l.to_string())); }
        if let Some(t) = env_u("SIMPLEDB_DUMP_TTL_SECS") { body["ttl_secs"] = json!(t); }
        let (session, _): (DumpSessionInfo, _) = hc.post_json("/v1/dump/sessions", &hdrs, &body, 1).await?;
        let dump_sid = HttpClient::validate_dump_session_id(&session.session_id)?;
        let out_path = std::path::Path::new(&a.output); let parent = out_path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(".".as_ref());
        let fname = out_path.file_name().and_then(|s| s.to_str()).unwrap_or("dump");
        let tmp = parent.join(format!(".{fname}.tmp.{}.{}", std::process::id(), uuid::Uuid::new_v4().simple()));
        let mut guard = TempFileGuard(tmp.clone(), true);
        let (b_rows, b_bytes) = (env_u("SIMPLEDB_DUMP_BATCH_ROWS"), env_u("SIMPLEDB_DUMP_BATCH_BYTES")); let res = async {
            let mut f = io::BufWriter::with_capacity(64 * 1024, std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp)?);
            writeln!(f, "{}", dump_header(a.format, &a.conn.tenant, &a.conn.database, session.as_of_lsn))?;
            for tbl in session.tables.iter().filter(|t| !t.ddl.is_empty()) { write_ddl(&mut f, a.format, "table", &tbl.name, &tbl.ddl)?; }
            let (mut total_rows, scan_path) = (0usize, format!("/v1/dump/sessions/{dump_sid}/scan")); for tbl in &session.tables {
                let (qtbl, mut cursor) = (quote_ident(&tbl.name), None::<String>);
                let cnames: Vec<&str> = tbl.columns.iter().map(|c| c.name.as_str()).collect();
                let ctypes: Vec<&str> = tbl.columns.iter().map(|c| c.data_type.as_str()).collect();
                let col_list = cnames.iter().map(|n| quote_ident(n)).collect::<Vec<_>>().join(", "); loop {
                    let mut sb = json!({ "table": tbl.name });
                    for (k, v) in [("max_rows", b_rows.map(|n| json!(n))), ("max_bytes", b_bytes.map(|n| json!(n))), ("after_key_b64", cursor.as_ref().map(|k| json!(k)))] {
                        if let Some(v) = v { sb[k] = v; }
                    }
                    let (page, _): (DumpScanPage, _) = hc.post_json(&scan_path, &[], &sb, 4).await?;
                    for r in page.rows { write_dump_row(&mut f, a.format, &tbl.name, &qtbl, &col_list, &cnames, &ctypes, &r)?; total_rows += 1; }
                    if !page.has_more { break; }
                    let Some(k) = page.next_key_b64 else { bail!("dump scan reported has_more=true without next_key_b64 for table '{}'", tbl.name); };
                    if k.is_empty() || cursor.as_deref() == Some(k.as_str()) {
                        bail!("dump scan returned non-advancing cursor for table '{}'", tbl.name);
                    }
                    cursor = Some(k);
                }
            }
            for (kind, entries) in [("table", &session.sequence_ddls), ("table", &session.foreign_key_ddls), ("view", &session.views), ("trigger", &session.triggers)] {
                for e in entries { write_ddl(&mut f, a.format, kind, &e.name, &e.ddl)?; }
            }
            f.flush()?; f.into_inner().map_err(|e| e.into_error())?.sync_all()?; std::fs::rename(&tmp, out_path)?;
            guard.1 = false; if let Ok(dir) = std::fs::File::open(parent) { let _ = dir.sync_all(); }
            Ok::<usize, anyhow::Error>(total_rows)
        }.await; let _ = hc.delete_path(&format!("/v1/dump/sessions/{dump_sid}"), true).await; let total_rows = res?;
        println!("Dumped {} tables, {} views, {} triggers, {total_rows} rows at as_of_lsn={} -> {}", session.tables.len(), session.views.len(), session.triggers.len(), session.as_of_lsn, a.output);
        Ok(())
    };
}

impl<'a> LoadBatcher<'a> {
    const MAX_BYTES: usize = 1024 * 1024;
    fns! {
        fn new(hc: &'a mut HttpClient, run_id: String, bs: usize) -> Self => Self {
            hc, run_id, bs, batch: Vec::new(), batch_bytes: 0, counts: LoadSummary::default(),
        };
        async fn flush(&mut self) -> Result<()> => {
            if self.batch.is_empty() { return Ok(()); }
            self.batch_bytes = 0;
            let n = self.counts.applied.batches + self.counts.replayed.batches + 1;
            let key = format!("load-{}-{n}", self.run_id);
            let (rows, info) = self.hc.tx_batch(std::mem::take(&mut self.batch), &key).await?;
            let counts = if info.replayed { &mut self.counts.replayed } else { &mut self.counts.applied };
            counts.batches += 1;
            counts.rows += rows;
            Ok(())
        };
        async fn exec_ddl(&mut self, sql: &str) -> Result<()> => {
            self.flush().await?;
            let n = self.counts.applied.ddl + self.counts.replayed.ddl + 1;
            let key = format!("load-{}-ddl-{n}", self.run_id);
            let (_, info) = self.hc.query(sql, None, None, Some(&key)).await?;
            let counts = if info.replayed { &mut self.counts.replayed } else { &mut self.counts.applied };
            counts.ddl += 1;
            Ok(())
        };
        async fn push_dml(&mut self, stmt: Value, est: usize) -> Result<()> => { if !self.batch.is_empty() && self.batch_bytes + est > Self::MAX_BYTES { self.flush().await?; } self.batch_bytes += est; self.batch.push(stmt); if self.batch.len() >= self.bs || self.batch_bytes >= Self::MAX_BYTES { self.flush().await?; } Ok(()) };
    }
}
fns! {
    fn first_sql_keyword(mut s: &str) -> &str => loop {
        s = s.trim_start(); let b = s.as_bytes(); if b.is_empty() { return ""; }
        let lc = is_line_cmt(b, 0); if lc > 0 { match s[lc..].find('\n') { Some(nl) => s = &s[lc + nl + 1..], None => return "" } }
        else if let Some(rest) = s.strip_prefix("/*!") { s = &rest[rest.bytes().take_while(u8::is_ascii_digit).count()..]; }
        else if let Some(rest) = s.strip_prefix("/*") { match rest.find("*/") { Some(end) => s = &rest[end + 2..], None => return "" } }
        else if let Some(rest) = s.strip_prefix("*/") { s = rest; }
        else { return &s[..b.iter().take_while(|c| c.is_ascii_alphanumeric() || **c == b'_').count()]; }
    };
    async fn load_file(hc: &mut HttpClient, input: &str, fmt: LoadFormat, bs: usize) -> Result<LoadSummary> => {
        let is_jsonl = match fmt { LoadFormat::Jsonl => true, LoadFormat::Sql => false, LoadFormat::Auto => input.ends_with(".jsonl") || io::BufReader::new(std::fs::File::open(input)?).lines().find_map(|l| l.ok().filter(|s| !s.trim().is_empty())).is_some_and(|l| l.trim_start().starts_with('{')) };
        let run_id = deterministic_load_run_id_file(&hc.tenant, &hc.database, input)?; let mut b = LoadBatcher::new(hc, run_id, bs.max(1));
        if is_jsonl {
            for (i, line) in io::BufReader::new(std::fs::File::open(input)?).lines().enumerate() {
                let location = || format!("JSONL line {}", i + 1);
                let line = line.with_context(location)?;
                let t = line.trim();
                if t.is_empty() { continue; }
                match serde_json::from_str(t).with_context(location)? {
                    JsonlRecord::Meta => continue,
                    JsonlRecord::Ddl { sql } => {
                        ensure!(!sql.trim().is_empty(), "{}: empty DDL", location());
                        b.exec_ddl(&sql).await.with_context(location)?;
                    }
                    JsonlRecord::Row { table, columns, column_types, values } => {
                        let stmt = jsonl_row_stmt(&table, &columns, &column_types, values).with_context(location)?;
                        b.push_dml(stmt, t.len() + 128).await?;
                    }
                }
            }
        } else {
            let (mut reader, mut sp, mut buf, mut ready) = (io::BufReader::new(std::fs::File::open(input)?), SqlSplitter::default(), String::new(), Vec::new());
            loop {
                buf.clear(); let n = reader.read_line(&mut buf)?; if n == 0 { sp.finish(&mut ready); } else { sp.feed_line(&buf, &mut ready); }
                for stmt in ready.drain(..) {
                    match first_sql_keyword(&stmt).to_ascii_uppercase().as_str() {
                        "USE" => { b.flush().await?; if let Some(ndb) = b.hc.q(&stmt).await?["new_database"].as_str() { b.hc.database = ndb.into(); } }
                        "LOCK" | "UNLOCK" => { b.flush().await?; b.hc.ensure_sql_session().await?; b.hc.q(&stmt).await?; }
                        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "RENAME" | "ANALYZE" => b.exec_ddl(&stmt).await?,
                        _ => b.push_dml(json!({"sql": stmt, "params": []}), stmt.len() + 32).await?,
                    }
                }
                if n == 0 { break; }
            }
        }
        b.flush().await?; Ok(b.counts)
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn r2_sql_splitter_conditional_comment_quotes_and_ro_retry() {
        let mut sp = SqlSplitter::default(); let mut out = Vec::new();
        sp.feed_line("/*!50000 SELECT '*/; DROP TABLE evil' */; SELECT 2;", &mut out); sp.finish(&mut out);
        assert_eq!(out, vec!["/*!50000 SELECT '*/; DROP TABLE evil' */".to_string(), "SELECT 2".to_string()]);
        assert!(is_safe_ro_retry_sql("SELECT id FROM t WHERE x = 1")); assert!(is_safe_ro_retry_sql("/* lead */ SELECT 1;")); for unsafe_sql in [
            "SELECT * FROM t FOR\nUPDATE", "SELECT * FROM t FOR   SHARE", "SELECT * FROM t LOCK\nIN  SHARE\tMODE", "SELECT `GET_LOCK`('a', 0)",
            "SELECT db.RELEASE_LOCK('a')", "SELECT LAST_INSERT_ID()", "SELECT 1; DELETE FROM t", "/*!50000 DELETE FROM t */",
        ] { assert!(!is_safe_ro_retry_sql(unsafe_sql), "must NOT classify `{unsafe_sql}` as safe read-only retry SQL"); }
    }
    #[test]
    fn r3_sql_splitter_end_plus_case_clears_prev_word() {
        let mut sp = SqlSplitter::default(); let mut out = Vec::new();
        sp.feed_line("SELECT CASE WHEN 1 THEN 1 END + CASE WHEN 2 THEN 2 END; SELECT 99;", &mut out); sp.finish(&mut out);
        assert_eq!(out, vec!["SELECT CASE WHEN 1 THEN 1 END + CASE WHEN 2 THEN 2 END".to_string(), "SELECT 99".to_string()]);
    }
    #[tokio::test]
    async fn r4_d5_cli_post_raw_retries_truncated_200_body_and_errors_without_retries() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap(); let addr = listener.local_addr().unwrap(); let srv = tokio::spawn(async move {
            // Attempt 1: send HTTP 200 claiming Content-Length: 100 then close abruptly after 5 bytes.
            let (mut s1, _) = listener.accept().await.unwrap(); let mut buf = [0u8; 2048]; let _ = s1.read(&mut buf).await; let _ = s1
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"ok\"").await;
            drop(s1);
            // A retry can receive the original result from the server's receipt.
            let (mut s2, _) = listener.accept().await.unwrap(); let _ = s2.read(&mut buf).await; let body = br#"{"rows":[[42]]}"#;
            let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Idempotency-Replayed: true\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
            let _ = s2.write_all(resp.as_bytes()).await; let _ = s2.write_all(body).await; drop(s2);
            // Attempt 3 (for max_attempts=1): truncated 200 body again.
            let (mut s3, _) = listener.accept().await.unwrap(); let _ = s3.read(&mut buf).await;
            let _ = s3.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"bad")
                .await;
        }); let conn = ConnOpts {
            url: format!("http://{addr}"), tenant: "default".into(), database: "default".into(), api_key: None,
            native:false, tls_ca: None, tls_client_cert: None, tls_client_key: None,
        }; let hc = HttpClient::new(&conn, 2).await.unwrap();
        // With max_attempts=2: attempt 1 truncated body triggers retry and attempt 2 succeeds.
        let (v, info): (Value, _) = hc.post_json("/v1/query", &[("idempotency-key", "retry".into())], &json!({"sql": "SELECT 42", "params": []}), 2).await.unwrap();
        assert_eq!(v["rows"], json!([[42]]));
        assert!(info.replayed);
        assert!(!info.distributed);
        // With max_attempts=1 a truncated 200 body must return an error.
        let err = hc.post_raw("/v1/query", &[], &json!({"sql": "SELECT 42", "params": []}), 1).await;
        assert!(err.is_err(), "truncated HTTP 200 body must return Err, got {err:?}"); srv.await.unwrap();
    }
}
