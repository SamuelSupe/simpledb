use std::collections::{BTreeMap, BTreeSet, HashSet}; use std::io::{self, BufRead, Write}; use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering}; use std::time::{Duration, Instant}; use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum}; use rand::rngs::StdRng; use rand::{Rng, SeedableRng}; use serde_json::{Value, json};
use sha2::{Digest, Sha256};
#[derive(Parser, Debug)] #[command(name = "simpledb-cli", about = "Interactive HTTP SQL client & OLTP benchmark suite for SimpleDB")]
struct Cli { #[command(subcommand)] command: Command }
#[derive(Args, Debug, Clone)] struct ConnOpts {
    #[arg(long, default_value = "http://127.0.0.1:8000")] url: String,
    #[arg(long, default_value = "default")] tenant: String,
    #[arg(long)] api_key: Option<String>,
    #[arg(long, default_value = "default")] database: String,
    #[arg(long)] tls_ca: Option<String>,
    #[arg(long)] tls_client_cert: Option<String>,
    #[arg(long)] tls_client_key: Option<String>, }
#[derive(ValueEnum, Debug, Clone, Copy)] enum DumpFormat { Sql, Jsonl }
#[derive(ValueEnum, Debug, Clone, Copy)] enum LoadFormat { Auto, Sql, Jsonl }
#[derive(ValueEnum, Debug, Clone, Copy)] enum Workload { PointRead, PointWrite, OltpRw, OltpBatch, BankTransfer, JsonOltp }
#[derive(Subcommand, Debug)] enum Command { Repl { #[command(flatten)] conn: ConnOpts },
    Exec { #[command(flatten)] conn: ConnOpts, sql: String },
    Dump { #[command(flatten)] conn: ConnOpts, #[arg(long, value_enum, default_value_t = DumpFormat::Sql)] format: DumpFormat, #[arg(long)] output: String, #[arg(long)] as_of_lsn: Option<u64> },
    Load { #[command(flatten)] conn: ConnOpts, #[arg(long)] input: String, #[arg(long, value_enum, default_value_t = LoadFormat::Auto)] format: LoadFormat, #[arg(long, default_value_t = 100)] batch_size: usize },
    Bench {
        #[command(flatten)] conn: ConnOpts, #[arg(long, value_enum, default_value_t = Workload::OltpRw)] workload: Workload,
        #[arg(long, default_value_t = 32)] concurrency: usize, #[arg(long, default_value_t = 10)] duration_secs: u64,
        #[arg(long, default_value_t = 500)] rows: usize, #[arg(long, default_value = "sync")] durability: String, #[arg(long, default_value_t = 50)] batch_size: usize,
        }, }
#[derive(Clone)] struct HttpClient { client: reqwest::Client, url: String, tenant: String, api_key: Option<String>, database: String }
impl HttpClient { fn new(conn: &ConnOpts, pool: usize) -> Result<Self> {
        let mut b = reqwest::Client::builder().tcp_nodelay(true).tcp_keepalive(Duration::from_secs(15)).connect_timeout(Duration::from_secs(10)).no_gzip().no_zstd().pool_max_idle_per_host(pool.max(64));
        if let Some(ca) = &conn.tls_ca { b = b.add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(ca)?)?); }
        match (&conn.tls_client_cert, &conn.tls_client_key) {
            (Some(cp), Some(kp)) => {
                let mut pem = std::fs::read(cp)?; pem.push(b'\n'); pem.extend(std::fs::read(kp)?);
                b = b.identity(reqwest::Identity::from_pem(&pem)?);
            }
            (None, None) => {}
            _ => bail!("both --tls-client-cert and --tls-client-key must be provided together"),
        }
        Ok(Self { client: b.build()?, url: conn.url.trim_end_matches('/').into(), tenant: conn.tenant.clone(), api_key: conn.api_key.clone(), database: conn.database.clone() })
        } fn req(&self, path: &str) -> reqwest::RequestBuilder {
        let mut r = self.client.post(format!("{}{path}", self.url)).header("x-db-tenant", &self.tenant).header("x-db-database", &self.database);
        if let Some(k) = &self.api_key { r = r.header("authorization", format!("Bearer {k}")); } r }
    async fn query_ex(&self, tx_id: Option<&str>, min_lsn: Option<u64>, as_of_lsn: Option<u64>, sql: &str, params: Vec<Value>) -> Result<Value> {
        self.query_ex_idem(tx_id, min_lsn, as_of_lsn, None, sql, params).await }
    async fn query_ex_idem(&self, tx_id: Option<&str>, min_lsn: Option<u64>, as_of_lsn: Option<u64>, idem_key: Option<&str>, sql: &str, params: Vec<Value>) -> Result<Value> {
        self.query_ex_full(tx_id, min_lsn, as_of_lsn, idem_key, None, sql, params).await }
    #[allow(clippy::too_many_arguments)]
    async fn query_ex_full(&self, tx_id: Option<&str>, min_lsn: Option<u64>, as_of_lsn: Option<u64>, idem_key: Option<&str>, read_pref: Option<&str>, sql: &str, params: Vec<Value>) -> Result<Value> {
        let can_retry = tx_id.is_none() && (idem_key.is_some() || as_of_lsn.is_some() || sql.trim_start().get(..6).is_some_and(|p| p.eq_ignore_ascii_case("SELECT") || p.get(..4).is_some_and(|s| s.eq_ignore_ascii_case("SHOW"))));
        let max_attempts = if can_retry { 4usize } else { 1 };
        let body = json!({ "sql": sql, "params": params });
        for attempt in 0..max_attempts {
            let mut r = self.req("/v1/query").timeout(Duration::from_secs(60));
            if let Some(t) = tx_id { r = r.header("x-tx-id", t); }
            if let Some(l) = min_lsn { r = r.header("x-db-min-lsn", l.to_string()); }
            if let Some(a) = as_of_lsn { r = r.header("x-db-as-of-lsn", a.to_string()); }
            if let Some(ik) = idem_key { r = r.header("idempotency-key", ik); }
            if let Some(rp) = read_pref { r = r.header("x-db-read-preference", rp); }
            match r.json(&body).send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if matches!(status.as_u16(), 429 | 502..=504) && attempt + 1 < max_attempts {
                        tokio::time::sleep(Duration::from_millis(100u64 << attempt)).await;
                        continue;
                    }
                    let v: Value = resp.json().await?;
                    if !status.is_success() { bail!("HTTP {status}: {v}"); }
                    return Ok(v);
                }
                Err(_) if attempt + 1 < max_attempts => {
                    tokio::time::sleep(Duration::from_millis(100u64 << attempt)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        bail!("query retries exhausted") }
    async fn stream_at_lsn_each<S, FH, FR>(&self, as_of_lsn: u64, sql: &str, on_header: FH, mut on_row: FR) -> Result<()>
    where FH: FnOnce(&Value) -> Result<S>, FR: FnMut(&S, Vec<Value>) -> Result<()> {
        let mut resp = self.req("/v1/query/stream").header("x-db-as-of-lsn", as_of_lsn.to_string()).json(&json!({ "sql": sql, "params": [] })).send().await?;
        let status = resp.status();
        if !status.is_success() { bail!("HTTP {status}: {}", resp.text().await.unwrap_or_default()); }
        let (mut buf, mut pos, mut on_hdr, mut state) = (Vec::<u8>::with_capacity(64 * 1024), 0usize, Some(on_header), None::<S>);
        while let Some(chunk) = resp.chunk().await? {
            buf.extend_from_slice(&chunk);
            while let Some(rel) = buf[pos..].iter().position(|&b| b == b'\n') {
                let line = std::str::from_utf8(&buf[pos..pos + rel])?.trim();
                pos += rel + 1;
                if line.is_empty() { continue; }
                if let Some(f) = on_hdr.take() { let hdr: Value = serde_json::from_str(line)?; state = Some(f(&hdr)?); }
                else if let Some(ref st) = state { on_row(st, serde_json::from_str(line)?)?; }
            }
            if pos >= 65_536 && pos * 2 >= buf.len() { buf.drain(..pos); pos = 0; }
        }
        if pos < buf.len() {
            let line = std::str::from_utf8(&buf[pos..])?.trim();
            if !line.is_empty() {
                if let Some(f) = on_hdr.take() { let hdr: Value = serde_json::from_str(line)?; let _ = f(&hdr)?; }
                else if let Some(ref st) = state { on_row(st, serde_json::from_str(line)?)?; }
            }
        }
        Ok(()) }
    async fn tx_batch(&self, stmts: Vec<Value>, idem_key: &str) -> Result<()> {
        let body = json!({ "statements": stmts });
        for attempt in 0..4usize {
            match self.req("/v1/tx/batch").timeout(Duration::from_secs(60)).header("idempotency-key", idem_key).json(&body).send().await {
                Ok(resp) if resp.status().is_success() => return Ok(()),
                Ok(resp) if matches!(resp.status().as_u16(), 429 | 502..=504) && attempt < 3 => {
                    tokio::time::sleep(Duration::from_millis(100u64 << attempt)).await;
                }
                Ok(resp) => bail!("tx_batch HTTP {}: {}", resp.status(), resp.text().await.unwrap_or_default()),
                Err(_) if attempt < 3 => { tokio::time::sleep(Duration::from_millis(100u64 << attempt)).await; }
                Err(e) => return Err(e.into()),
            }
        }
        bail!("tx_batch retries exhausted") }
    async fn bench_post(&self, path: &str, durability: &str, body: &Value) -> Result<String> {
        let resp = self.req(path).timeout(Duration::from_secs(60)).header("x-db-durability", durability).json(body).send().await?;
        if !resp.status().is_success() { bail!("HTTP {}", resp.status()); }
        let role = resp.headers().get("x-db-node-role").and_then(|v| v.to_str().ok()).unwrap_or("primary").into();
        let _ = resp.bytes().await?; Ok(role) } }
#[tokio::main] async fn main() -> Result<()> { match Cli::parse().command { Command::Repl { conn } => run_repl(conn).await,
        Command::Exec { conn, sql } => { print_query_result(&HttpClient::new(&conn, 4)?.query_ex(None, None, None, &sql, vec![]).await?); Ok(()) }
        Command::Dump { conn, format, output, as_of_lsn } => run_dump(conn, format, &output, as_of_lsn).await,
        Command::Load { conn, input, format, batch_size } => run_load(conn, &input, format, batch_size).await,
        Command::Bench { conn, workload, concurrency, duration_secs, rows, durability, batch_size } => run_bench(conn, workload, concurrency, Duration::from_secs(duration_secs), rows, durability, batch_size).await,
        } }
async fn run_repl(conn: ConnOpts) -> Result<()> {
    let (mut hc, mut active_tx, mut last_lsn) = (HttpClient::new(&conn, 4)?, None::<String>, None::<u64>);
    println!("Connected to {} (tenant={}, db={})\nCommands: \\begin, \\commit, \\rollback, \\tenant <slug>, \\health, \\quit", hc.url, hc.tenant, hc.database);
    let (stdin, mut stdout) = (io::stdin(), io::stdout()); for line in stdin.lock().lines() {
        print!("simpledb({}/{}) {}> ", hc.tenant, hc.database, if active_tx.is_some() { "[TX] " } else { "" }); let _ = stdout.flush();
        let trimmed = line?; let cmd = trimmed.trim().trim_end_matches(';').trim(); if cmd.is_empty() { continue; }
        if matches!(cmd, "\\quit" | "\\q") || cmd.eq_ignore_ascii_case("exit") { break; }
        if let Some(nt) = cmd.strip_prefix("\\tenant ") { hc.tenant = nt.trim().into(); active_tx = None; last_lsn = None; println!("Switched tenant to '{}'", hc.tenant); continue; }
        if cmd == "\\health" { println!("{}", serde_json::to_string_pretty(&hc.client.get(format!("{}/v1/health", hc.url)).send().await?.json::<Value>().await?)?); continue; }
        if cmd == "\\begin" || cmd.eq_ignore_ascii_case("BEGIN") {
            let r: Value = hc.req("/v1/tx/begin").json(&json!({})).send().await?.json().await?;
            if let Some(id) = r["tx_id"].as_str() { active_tx = Some(id.into()); println!("Transaction started: {id}"); } else { println!("Error: {r}"); }
            continue; }
        if matches!(cmd, "\\commit" | "\\rollback") || cmd.eq_ignore_ascii_case("COMMIT") || cmd.eq_ignore_ascii_case("ROLLBACK") {
            let Some(tx_id) = active_tx.take() else { println!("No active transaction"); continue; };
            let ep = if cmd.eq_ignore_ascii_case("COMMIT") || cmd == "\\commit" { "/v1/tx/commit" } else { "/v1/tx/rollback" };
            let r: Value = hc.req(ep).header("x-tx-id", &tx_id).json(&json!({"tx_id": tx_id})).send().await?.json().await?;
            if let Some(lsn) = r["commit_lsn"].as_u64() { last_lsn = Some(lsn); } println!("{r}"); continue; }
        match hc.query_ex(active_tx.as_deref(), last_lsn, None, cmd, vec![]).await { Ok(resp) => {
            if let Some(lsn) = resp["lsn"].as_u64() { last_lsn = Some(last_lsn.map_or(lsn, |p| p.max(lsn))); }
            if let Some(db) = resp["new_database"].as_str() { hc.database = db.into(); } print_query_result(&resp); }
            Err(e) => eprintln!("ERROR: {e}"), } } Ok(()) }
fn print_query_result(resp: &Value) {
    let (cols, rows) = (resp["columns"].as_array().cloned().unwrap_or_default(), resp["rows"].as_array().cloned().unwrap_or_default());
    let (lsn, role, ms, aff) = (resp["lsn"].as_u64().unwrap_or(0), resp["node_role"].as_str().unwrap_or("unknown"), resp["execution_ms"].as_f64().unwrap_or(0.0), resp["rows_affected"].as_u64().unwrap_or(0));
    if cols.is_empty() { println!("Query OK, {aff} rows affected (lsn={lsn} | role={role} | {ms:.2} ms)"); return; }
    let hdrs: Vec<String> = cols.iter().map(|c| c["name"].as_str().unwrap_or("").into()).collect();
    let srows: Vec<Vec<String>> = rows.iter().map(|r| r.as_array().map(|a| a.iter().map(|c| match c { Value::Null => "NULL".into(), Value::String(s) => s.clone(), o => o.to_string() }).collect()).unwrap_or_default()).collect();
    let mut w: Vec<usize> = hdrs.iter().map(String::len).collect();
    for r in &srows { for (i, c) in r.iter().enumerate() { if i < w.len() { w[i] = w[i].max(c.len()); } } }
    let sep = w.iter().map(|n| format!("+{}", "-".repeat(*n + 2))).collect::<String>() + "+"; println!("{sep}");
    for (i, h) in hdrs.iter().enumerate() { print!("| {:width$} ", h, width = w[i]); } println!("|\n{sep}");
    for r in &srows { for (i, c) in r.iter().enumerate() { print!("| {:width$} ", c, width = w.get(i).copied().unwrap_or(c.len())); } println!("|"); }
    println!("{sep}\n({} rows | lsn={lsn} | role={role} | {ms:.2} ms)", srows.len()); }
async fn run_bench(conn: ConnOpts, workload: Workload, concurrency: usize, duration: Duration, rows: usize, durability: String, batch_size: usize) -> Result<()> {
    let hc = HttpClient::new(&conn, concurrency)?;
    println!("Preparing workload={workload:?} rows={rows} concurrency={concurrency} duration={}s durability={durability}...", duration.as_secs());
    let cities = ["Shanghai", "Beijing", "Tokyo", "London", "NYC"]; match workload {
        Workload::PointRead | Workload::PointWrite | Workload::OltpRw | Workload::OltpBatch => {
            let _ = hc.query_ex(None, None, None, "DROP TABLE IF EXISTS bench_kv", vec![]).await;
            hc.query_ex(None, None, None, "CREATE TABLE bench_kv (id BIGINT PRIMARY KEY, val VARCHAR(128), cnt BIGINT)", vec![]).await?;
            for s in (1..=rows).step_by(50) {
            let vals: Vec<_> = (s..=(s + 49).min(rows)).map(|i| format!("({i}, 'payload_{i}', 0)")).collect();
            hc.query_ex(None, None, None, &format!("INSERT INTO bench_kv (id, val, cnt) VALUES {}", vals.join(",")), vec![]).await?; } }
        Workload::BankTransfer => { let _ = hc.query_ex(None, None, None, "DROP TABLE IF EXISTS bench_accounts", vec![]).await;
            hc.query_ex(None, None, None, "CREATE TABLE bench_accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)", vec![]).await?;
            let n = rows.max(20); for s in (1..=n).step_by(50) {
            let vals: Vec<_> = (s..=(s + 49).min(n)).map(|i| format!("({i}, 10000)")).collect();
            hc.query_ex(None, None, None, &format!("INSERT INTO bench_accounts (id, balance) VALUES {}", vals.join(",")), vec![]).await?; }
            } Workload::JsonOltp => { let _ = hc.query_ex(None, None, None, "DROP TABLE IF EXISTS bench_events", vec![]).await;
            hc.query_ex(None, None, None, "CREATE TABLE bench_events (id BIGINT PRIMARY KEY, payload JSON NOT NULL)", vec![]).await?;
            hc.query_ex(None, None, None, "CREATE INDEX idx_ev_inv ON bench_events (payload) USING INVERTED", vec![]).await?;
            for s in (1..=rows).step_by(25) {
            let vals: Vec<_> = (s..=(s + 24).min(rows)).map(|i| format!(r#"({i}, '{{"user":{{"city":"{}","tier":"vip"}},"score":{},"tags":["rust","oltp"]}}')"#, cities[i % 5], (i % 100) + 1)).collect();
            hc.query_ex(None, None, None, &format!("INSERT INTO bench_events (id, payload) VALUES {}", vals.join(",")), vec![]).await?; } }
        } tokio::time::sleep(Duration::from_millis(100)).await;
    let (total_ok, total_err, primary_hits, replica_hits) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let (deadline, start_all) = (Instant::now() + duration, Instant::now()); let mut handles = Vec::with_capacity(concurrency);
    for wid in 0..concurrency {
        let (hc, dur, ok, err, ph, rh) = (hc.clone(), durability.clone(), total_ok.clone(), total_err.clone(), primary_hits.clone(), replica_hits.clone());
        handles.push(tokio::spawn(async move {
            let (mut lats, mut rng, mut seq) = (Vec::with_capacity(4096), StdRng::seed_from_u64(0x9e3779b97f4a7c15u64 ^ (wid as u64 + 1)), 0u64);
            while Instant::now() < deadline { seq += 1; let (t0, id) = (Instant::now(), rng.random_range(1..=rows.max(1)) as i64);
            let (ops, res) = match workload {
            Workload::PointRead => (1, hc.bench_post("/v1/query", &dur, &json!({"sql": "SELECT id, val, cnt FROM bench_kv WHERE id = ?", "params": [id]})).await),
            Workload::PointWrite => (1, hc.bench_post("/v1/query", &dur, &json!({"sql": "UPDATE bench_kv SET cnt = cnt + 1 WHERE id = ?", "params": [id]})).await),
            Workload::OltpRw => (1, hc.bench_post("/v1/query", &dur, &if (seq + wid as u64).is_multiple_of(5) { json!({"sql": "UPDATE bench_kv SET cnt = cnt + 1 WHERE id = ?", "params": [id]}) } else { json!({"sql": "SELECT id, val, cnt FROM bench_kv WHERE id = ?", "params": [id]}) }).await),
            Workload::OltpBatch => { let bs = batch_size.max(1);
            let qs: Vec<_> = (0..bs).map(|_| json!({"sql": "SELECT id, val, cnt FROM bench_kv WHERE id = ?", "params": [rng.random_range(1..=rows.max(1)) as i64]})).collect();
            (bs as u64, hc.bench_post("/v1/query/batch", &dur, &json!({"queries": qs})).await) } Workload::BankTransfer => {
            let n = rows.max(20) as i64; let a = rng.random_range(1..=n);
            let b = { let x = rng.random_range(1..=n); if x == a { (a % n) + 1 } else { x } };
            let ((lo, hi), d) = if a < b { ((a, b), -1i64) } else { ((b, a), 1i64) };
            (1, hc.bench_post("/v1/tx/batch", &dur, &json!({"statements": [{"sql": "UPDATE bench_accounts SET balance = balance + ? WHERE id = ?", "params": [d, lo]}, {"sql": "UPDATE bench_accounts SET balance = balance - ? WHERE id = ?", "params": [d, hi]}]})).await)
            } Workload::JsonOltp => (1, hc.bench_post("/v1/query", &dur, &if seq.is_multiple_of(5) {
            json!({"sql": "UPDATE bench_events SET payload = JSON_SET(payload, '$.user.city', ?) WHERE id = ?", "params": [cities[(seq as usize) % 5], id]})
            } else {
            json!({"sql": "SELECT id, payload->>'$.user.city' FROM bench_events WHERE payload->>'$.user.city' = ? LIMIT 10", "params": [cities[(id as usize) % 5]]})
            }).await), }; match res {
            Ok(role) => { ok.fetch_add(ops, Ordering::Relaxed); if role == "replica" { rh.fetch_add(1, Ordering::Relaxed); } else { ph.fetch_add(1, Ordering::Relaxed); } lats.push(t0.elapsed().as_micros() as u64); }
            Err(_) => { err.fetch_add(1, Ordering::Relaxed); } } } lats })); } let mut all_lat = Vec::new();
    for h in handles { all_lat.extend(h.await?); } all_lat.sort_unstable();
    let (elapsed, ok, err) = (start_all.elapsed().as_secs_f64(), total_ok.load(Ordering::Relaxed), total_err.load(Ordering::Relaxed));
    let pct = |p: f64| if all_lat.is_empty() { 0.0 } else { all_lat[((all_lat.len() as f64 * p) as usize).min(all_lat.len() - 1)] as f64 / 1000.0 };
    println!("\n=== SimpleDB Benchmark Report ({workload:?}) ===\nDuration:      {elapsed:.2}s | Concurrency: {concurrency}\nTotal Ops:     {ok} ok, {err} err\nThroughput:    {:.1} ops/sec\nLatency (ms):  P50={:.2} | P95={:.2} | P99={:.2}\nRouting Split: primary={} | replica={}",
    ok as f64 / elapsed.max(0.001), pct(0.50), pct(0.95), pct(0.99), primary_hits.load(Ordering::Relaxed), replica_hits.load(Ordering::Relaxed));
    if matches!(workload, Workload::BankTransfer) {
        let chk = hc.query_ex(None, None, None, "SELECT SUM(balance) AS total FROM bench_accounts", vec![]).await?;
        println!("Balance Invariant Check: expected={}, actual={}", rows.max(20) as i64 * 10_000, chk["rows"][0][0]); } Ok(()) }
fn quote_ident(s: &str) -> String { format!("`{}`", s.replace('`', "``")) }
fn is_blob_type(ct: &str) -> bool { let u = ct.to_ascii_uppercase(); u.contains("BLOB") || u.contains("BINARY") }
fn is_json_type(ct: &str) -> bool { ct.eq_ignore_ascii_case("JSON") }
fn is_valid_hex_str(s: &str) -> bool { s.len().is_multiple_of(2) && s.bytes().all(|b| b.is_ascii_hexdigit()) }
fn escape_sql_string(s: &str) -> String { let mut out = String::with_capacity(s.len() + 2); out.push('\'');
    for ch in s.chars() { match ch { '\\' => out.push_str("\\\\"), '\'' => out.push_str("''"), '\n' => out.push_str("\\n"), '\r' => out.push_str("\\r"), '\0' => out.push_str("\\0"), c => out.push(c) } }
    out.push('\''); out }
fn sql_literal_for_col(v: &Value, col_type: &str) -> String { match v { Value::Null => "NULL".into(),
        _ if is_json_type(col_type) => escape_sql_string(&serde_json::to_string(v).unwrap_or_default()),
        Value::Bool(b) => if *b { "TRUE".into() } else { "FALSE".into() }, Value::Number(n) => n.to_string(),
        Value::String(s) if is_blob_type(col_type) && is_valid_hex_str(s) => format!("X'{s}'"), Value::String(s) => escape_sql_string(s),
        Value::Array(_) | Value::Object(_) => escape_sql_string(&serde_json::to_string(v).unwrap_or_default()), } }
fn parse_fk_parents(ddl: &str) -> Vec<String> { let (up, mut out, mut pos) = (ddl.to_ascii_uppercase(), Vec::new(), 0usize);
    while let Some(rel) = up[pos..].find("REFERENCES") { let (idx, after) = (pos + rel, pos + rel + "REFERENCES".len()); pos = after;
        if (idx > 0 && ddl.as_bytes()[idx - 1].is_ascii_alphanumeric()) || !ddl.as_bytes().get(after).is_some_and(u8::is_ascii_whitespace) { continue; }
        let rest = ddl[after..].trim_start();
        let ident = match rest.strip_prefix('`') { Some(s) => s.split('`').next().unwrap_or(""), None => rest.split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '.').next().unwrap_or("") };
        let tbl = ident.rsplit('.').next().unwrap_or(ident).trim_matches('`'); if !tbl.is_empty() { out.push(tbl.to_string()); } } out }
fn topo_sort_tables(table_ddls: Vec<(String, String)>) -> Vec<(String, String)> {
    let lower_to_orig: BTreeMap<String, String> = table_ddls.iter().map(|(n, _)| (n.to_ascii_lowercase(), n.clone())).collect();
    let mut ddl_map: BTreeMap<String, String> = table_ddls.into_iter().collect();
    let (mut indeg, mut children): (BTreeMap<String, usize>, BTreeMap<String, Vec<String>>) = (ddl_map.keys().map(|k| (k.clone(), 0)).collect(), BTreeMap::new());
    for (tbl, ddl) in &ddl_map { let mut seen = HashSet::new(); for p in parse_fk_parents(ddl) {
            if let Some(parent) = lower_to_orig.get(&p.to_ascii_lowercase()) && parent != tbl && seen.insert(parent.clone()) {
            children.entry(parent.clone()).or_default().push(tbl.clone()); *indeg.entry(tbl.clone()).or_default() += 1; } } }
    let (mut ready, mut ordered): (BTreeSet<String>, _) = (indeg.iter().filter(|&(_, &d)| d == 0).map(|(k, _)| k.clone()).collect(), Vec::with_capacity(ddl_map.len()));
    while let Some(name) = ready.pop_first() { if let Some(ddl) = ddl_map.remove(&name) { ordered.push((name.clone(), ddl)); }
        if let Some(ch) = children.remove(&name) {
            for c in ch { if let Some(d) = indeg.get_mut(&c) { *d = d.saturating_sub(1); if *d == 0 { ready.insert(c); } } } } }
    ordered.extend(ddl_map); ordered }
#[derive(Default)]
struct SqlSplitter {
    cur: String,
    quote: Option<u8>,
    line_cmt: bool,
    blk_cmt: bool,
    begin_depth: usize,
    in_trigger: bool,
    prev_word: String,
    word: String,
    pending_escape: bool,
}
impl SqlSplitter {
    fn flush_word(&mut self) {
        if !self.word.is_empty() {
            if self.word.eq_ignore_ascii_case("TRIGGER") && (self.prev_word.eq_ignore_ascii_case("CREATE") || self.prev_word.eq_ignore_ascii_case("REPLACE")) {
                self.in_trigger = true;
            } else if (self.word.eq_ignore_ascii_case("BEGIN") && self.in_trigger) || (self.word.eq_ignore_ascii_case("CASE") && self.begin_depth > 0) {
                self.begin_depth += 1;
            } else if self.word.eq_ignore_ascii_case("END") && self.begin_depth > 0 {
                self.begin_depth -= 1;
                if self.begin_depth == 0 { self.in_trigger = false; }
            }
            self.prev_word.clear();
            self.prev_word.push_str(&self.word);
            self.word.clear();
        }
    }
    fn feed_line(&mut self, input: &str, out: &mut Vec<String>) {
        let (bytes, mut i) = (input.as_bytes(), 0usize);
        while i < bytes.len() {
            let b = bytes[i];
            if self.line_cmt {
                if b == b'\n' { self.line_cmt = false; self.cur.push('\n'); }
                i += 1;
                continue;
            }
            if self.blk_cmt {
                if b == b'*' && bytes.get(i + 1) == Some(&b'/') { self.blk_cmt = false; self.cur.push(' '); i += 2; }
                else { i += 1; }
                continue;
            }
            if let Some(q) = self.quote {
                if self.pending_escape {
                    self.pending_escape = false;
                    let ch = input[i..].chars().next().unwrap();
                    self.cur.push(ch);
                    i += ch.len_utf8();
                    continue;
                }
                if b == b'\\' && q != b'`' {
                    self.cur.push('\\');
                    if i + 1 < bytes.len() {
                        let ch = input[i + 1..].chars().next().unwrap();
                        self.cur.push(ch);
                        i += 1 + ch.len_utf8();
                    } else {
                        self.pending_escape = true;
                        i += 1;
                    }
                    continue;
                }
                if b == q {
                    if bytes.get(i + 1) == Some(&q) { self.cur.push(q as char); self.cur.push(q as char); i += 2; continue; }
                    self.quote = None;
                }
                let ch = input[i..].chars().next().unwrap();
                self.cur.push(ch);
                i += ch.len_utf8();
                continue;
            }
            if b == b'#' || (b == b'-' && bytes.get(i + 1) == Some(&b'-') && bytes.get(i + 2).is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control())) {
                self.flush_word();
                self.line_cmt = true;
                i += if b == b'#' { 1 } else { 2 };
                continue;
            }
            if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                self.flush_word();
                self.blk_cmt = true;
                i += 2;
                continue;
            }
            if matches!(b, b'\'' | b'"' | b'`') {
                self.flush_word();
                self.quote = Some(b);
                self.cur.push(b as char);
                i += 1;
                continue;
            }
            if b.is_ascii_alphanumeric() || b == b'_' { self.word.push(b as char); } else { self.flush_word(); }
            if b == b';' && self.begin_depth == 0 {
                let t = self.cur.trim();
                if !t.is_empty() { out.push(t.to_string()); }
                self.cur.clear();
                self.in_trigger = false;
                self.prev_word.clear();
                i += 1;
                continue;
            }
            let ch = input[i..].chars().next().unwrap();
            self.cur.push(ch);
            i += ch.len_utf8();
        }
    }
    fn finish(&mut self, out: &mut Vec<String>) {
        let t = self.cur.trim();
        if !t.is_empty() { out.push(t.to_string()); }
        self.cur.clear();
    }
}
#[allow(dead_code)]
fn split_sql_statements(input: &str) -> Vec<String> {
    let (mut splitter, mut out) = (SqlSplitter::default(), Vec::new());
    for line in input.split_inclusive('\n') { splitter.feed_line(line, &mut out); }
    splitter.finish(&mut out);
    out
}
fn deterministic_load_run_id_file(tenant: &str, database: &str, path: &str) -> Result<String> {
    let mut h = Sha256::new();
    h.update(tenant.as_bytes()); h.update([0u8]); h.update(database.as_bytes()); h.update([0u8]);
    let mut file = std::fs::File::open(path)?;
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = std::io::Read::read(&mut file, &mut buf)?;
        if n == 0 { break; }
        h.update(&buf[..n]);
    }
    Ok(h.finalize()[..16].iter().map(|b| format!("{b:02x}")).collect())
}
async fn run_dump(conn: ConnOpts, format: DumpFormat, output_path: &str, as_of_lsn: Option<u64>) -> Result<()> {
    let hc = HttpClient::new(&conn, 4)?;
    let snap_lsn = match as_of_lsn {
        Some(l) => l,
        None => hc.query_ex_full(None, None, None, None, Some("primary"), "SELECT 1", vec![]).await?["lsn"].as_u64().unwrap_or(0),
    };
    let tables_resp = hc.query_ex(None, None, Some(snap_lsn), "SHOW FULL TABLES", vec![]).await?;
    let (mut base_tables, mut views) = (Vec::new(), Vec::new()); for r in tables_resp["rows"].as_array().cloned().unwrap_or_default() {
        if let Some(arr) = r.as_array() && let Some(name) = arr.first().and_then(Value::as_str) {
            if arr.get(1).and_then(Value::as_str).unwrap_or("BASE TABLE").eq_ignore_ascii_case("VIEW") { views.push(name.to_string()); } else { base_tables.push(name.to_string()); }
            } } let mut raw_ddls = Vec::with_capacity(base_tables.len()); for tbl in &base_tables {
        let ddl_resp = hc.query_ex(None, None, Some(snap_lsn), &format!("SHOW CREATE TABLE {}", quote_ident(tbl)), vec![]).await?;
        raw_ddls.push((tbl.clone(), ddl_resp["rows"][0][1].as_str().unwrap_or("").to_string())); }
    let ordered_tables = topo_sort_tables(raw_ddls); let mut view_ddls = Vec::with_capacity(views.len()); for v in &views {
        let ddl_resp = hc.query_ex(None, None, Some(snap_lsn), &format!("SHOW CREATE VIEW {}", quote_ident(v)), vec![]).await?;
        if let Some(ddl) = ddl_resp["rows"][0][1].as_str() { view_ddls.push((v.clone(), ddl.to_string())); } }
    let mut trigger_ddls = Vec::new();
    let trig_resp = hc.query_ex(None, None, Some(snap_lsn), "SHOW TRIGGERS", vec![]).await?;
    for r in trig_resp["rows"].as_array().cloned().unwrap_or_default() {
        if let Some(arr) = r.as_array()
            && let (Some(name), Some(ev), Some(tbl), Some(body), Some(timing)) = (
                arr.first().and_then(Value::as_str), arr.get(1).and_then(Value::as_str),
                arr.get(2).and_then(Value::as_str), arr.get(3).and_then(Value::as_str),
                arr.get(4).and_then(Value::as_str),
            )
        {
            let trimmed = body.trim().trim_end_matches(';').trim();
            let ddl = format!("CREATE TRIGGER {} {timing} {ev} ON {} FOR EACH ROW BEGIN {trimmed}; END", quote_ident(name), quote_ident(tbl));
            trigger_ddls.push((name.to_string(), ddl));
        }
    }
    let (mut f, mut total_rows) = (std::io::BufWriter::new(std::fs::File::create(output_path)?), 0usize); match format {
        DumpFormat::Sql => writeln!(f, "-- SimpleDB logical dump (tenant={}, db={}, as_of_lsn={snap_lsn})", conn.tenant, conn.database)?,
        DumpFormat::Jsonl => writeln!(f, "{}", json!({"type": "meta", "tenant": conn.tenant, "database": conn.database, "as_of_lsn": snap_lsn}))?,
        } for (tbl, ddl) in &ordered_tables { if !ddl.is_empty() {
            match format { DumpFormat::Sql => writeln!(f, "{ddl};")?, DumpFormat::Jsonl => writeln!(f, "{}", json!({"type": "ddl", "table": tbl, "sql": ddl}))? }
            } } for (tbl, _) in &ordered_tables { let qtbl = quote_ident(tbl);
        let col_info = hc.query_ex(None, None, Some(snap_lsn), &format!("SHOW COLUMNS FROM {qtbl}"), vec![]).await?;
        let gen_cols: HashSet<String> = col_info["rows"].as_array().into_iter().flatten().filter_map(|r| { let a = r.as_array()?;
            a.get(5).and_then(Value::as_str).unwrap_or("").to_ascii_uppercase().contains("GENERATED").then(|| a[0].as_str().unwrap_or("").to_ascii_lowercase())
            }).collect();
        let tbl_ref = tbl.as_str();
        let qtbl_ref = qtbl.as_str();
        hc.stream_at_lsn_each(
            snap_lsn,
            &format!("SELECT * FROM {qtbl}"),
            |hdr| {
                let keep: Vec<(usize, String, String)> = hdr["columns"].as_array().cloned().unwrap_or_default().iter().enumerate().filter_map(|(i, c)| {
                    let name = c["name"].as_str()?;
                    (!gen_cols.contains(&name.to_ascii_lowercase())).then(|| (i, name.to_string(), c["type"].as_str().or_else(|| c["data_type"].as_str()).unwrap_or("").to_string()))
                }).collect();
                let col_names: Vec<String> = keep.iter().map(|(_, n, _)| n.clone()).collect();
                let col_types: Vec<String> = keep.iter().map(|(_, _, t)| t.clone()).collect();
                let col_list = col_names.iter().map(|n| quote_ident(n)).collect::<Vec<_>>().join(", ");
                Ok((keep, col_names, col_types, col_list))
            },
            |(keep, col_names, col_types, col_list), r| {
                match format {
                    DumpFormat::Sql => writeln!(f, "INSERT INTO {qtbl_ref} ({col_list}) VALUES ({});", keep.iter().map(|(i, _, ct)| sql_literal_for_col(r.get(*i).unwrap_or(&Value::Null), ct)).collect::<Vec<_>>().join(", "))?,
                    DumpFormat::Jsonl => writeln!(f, "{}", json!({"type": "row", "table": tbl_ref, "columns": col_names, "column_types": col_types, "values": keep.iter().map(|(i, _, _)| r.get(*i).cloned().unwrap_or(Value::Null)).collect::<Vec<_>>()}))?,
                }
                total_rows += 1;
                Ok(())
            },
        ).await?; } for (v, ddl) in &view_ddls {
        match format { DumpFormat::Sql => writeln!(f, "{ddl};")?, DumpFormat::Jsonl => writeln!(f, "{}", json!({"type": "ddl", "view": v, "sql": ddl}))? }
        } for (tr, ddl) in &trigger_ddls {
        match format { DumpFormat::Sql => writeln!(f, "{ddl};")?, DumpFormat::Jsonl => writeln!(f, "{}", json!({"type": "ddl", "trigger": tr, "sql": ddl}))? }
        } f.flush()?;
    println!("Dumped {} tables, {} views, {} triggers, {} rows at as_of_lsn={snap_lsn} -> {output_path}", ordered_tables.len(), view_ddls.len(), trigger_ddls.len(), total_rows);
    Ok(()) }
async fn run_load(conn: ConnOpts, input_path: &str, format: LoadFormat, batch_size: usize) -> Result<()> {
    let hc = HttpClient::new(&conn, 8)?;
    let first_non_empty = std::io::BufReader::new(std::fs::File::open(input_path)?).lines().find_map(|l| l.ok().filter(|s| !s.trim().is_empty()));
    let is_jsonl = match format {
        LoadFormat::Jsonl => true, LoadFormat::Sql => false,
        LoadFormat::Auto => input_path.ends_with(".jsonl") || first_non_empty.is_some_and(|l| l.trim_start().starts_with('{')),
    };
    const MAX_LOAD_BATCH_BYTES: usize = 1024 * 1024;
    let (bs, mut batch, mut batch_bytes, mut ddl_cnt, mut row_cnt, mut batch_idx) = (batch_size.max(1), Vec::with_capacity(batch_size.max(1)), 0usize, 0usize, 0usize, 0usize);
    let run_id = deterministic_load_run_id_file(&conn.tenant, &conn.database, input_path)?;
    macro_rules! flush_batch { () => { if !batch.is_empty() { batch_idx += 1; batch_bytes = 0; hc.tx_batch(std::mem::take(&mut batch), &format!("load-{run_id}-{batch_idx}")).await?; } }; }
    if is_jsonl {
        let reader = std::io::BufReader::new(std::fs::File::open(input_path)?);
        for line_res in reader.lines() {
            let line = line_res?;
            let line = line.trim();
            if line.is_empty() { continue; }
            let rec: Value = serde_json::from_str(line)?;
            match rec["type"].as_str() {
                Some("ddl") => { flush_batch!(); if let Some(sql) = rec["sql"].as_str() { ddl_cnt += 1; hc.query_ex_idem(None, None, None, Some(&format!("load-{run_id}-ddl-{ddl_cnt}")), sql, vec![]).await?; } }
                Some("row") => {
                    let tbl = rec["table"].as_str().unwrap_or("");
                    let cols: Vec<String> = rec["columns"].as_array().cloned().unwrap_or_default().into_iter().filter_map(|v| v.as_str().map(quote_ident)).collect();
                    let ctypes: Vec<String> = rec["column_types"].as_array().cloned().unwrap_or_default().into_iter().map(|v| v.as_str().unwrap_or("").into()).collect();
                    let (mut exprs, mut params) = (Vec::<&str>::new(), Vec::new());
                    for (idx, val) in rec["values"].as_array().cloned().unwrap_or_default().into_iter().enumerate() {
                        let ct = ctypes.get(idx).map(String::as_str).unwrap_or("");
                        if is_blob_type(ct) && let Value::String(ref hx) = val && is_valid_hex_str(hx) { exprs.push("?"); params.push(json!({"$smdb_hex": hx})); }
                        else if is_json_type(ct) && !val.is_null() { exprs.push("?"); params.push(Value::String(serde_json::to_string(&val)?)); }
                        else { exprs.push("?"); params.push(val); }
                    }
                    let stmt_obj = json!({"sql": format!("INSERT INTO {} ({}) VALUES ({})", quote_ident(tbl), cols.join(", "), exprs.join(", ")), "params": params});
                    let est = line.len() + 128;
                    if !batch.is_empty() && batch_bytes + est > MAX_LOAD_BATCH_BYTES { flush_batch!(); }
                    batch_bytes += est;
                    batch.push(stmt_obj);
                    row_cnt += 1; if batch.len() >= bs || batch_bytes >= MAX_LOAD_BATCH_BYTES { flush_batch!(); }
                }
                _ => {}
            }
        }
    } else {
        let mut reader = std::io::BufReader::new(std::fs::File::open(input_path)?);
        let (mut splitter, mut line_buf, mut ready) = (SqlSplitter::default(), String::new(), Vec::new());
        loop {
            line_buf.clear();
            let n = reader.read_line(&mut line_buf)?;
            if n == 0 {
                splitter.finish(&mut ready);
            } else {
                splitter.feed_line(&line_buf, &mut ready);
            }
            for stmt in ready.drain(..) {
                let first = stmt.split_whitespace().next().unwrap_or("");
                if first.eq_ignore_ascii_case("CREATE") || first.eq_ignore_ascii_case("ALTER") || first.eq_ignore_ascii_case("DROP") {
                    flush_batch!(); ddl_cnt += 1; hc.query_ex_idem(None, None, None, Some(&format!("load-{run_id}-ddl-{ddl_cnt}")), &stmt, vec![]).await?;
                } else {
                    let est = stmt.len() + 32;
                    if !batch.is_empty() && batch_bytes + est > MAX_LOAD_BATCH_BYTES { flush_batch!(); }
                    batch_bytes += est;
                    batch.push(json!({"sql": stmt, "params": []}));
                    row_cnt += 1; if batch.len() >= bs || batch_bytes >= MAX_LOAD_BATCH_BYTES { flush_batch!(); }
                }
            }
            if n == 0 { break; }
        }
    }
    flush_batch!(); let _ = batch_bytes; println!("Loaded {ddl_cnt} DDL statements and {row_cnt} rows ({batch_idx} batches) from {input_path}"); Ok(()) }
