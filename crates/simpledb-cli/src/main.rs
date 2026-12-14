use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::{self, BufRead, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
#[derive(Parser, Debug)]
#[command(
    name = "simpledb-cli",
    about = "Interactive HTTP SQL client & OLTP benchmark suite for SimpleDB"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Args, Debug, Clone)]
struct ConnOpts {
    #[arg(long, default_value = "http://127.0.0.1:8000")]
    url: String,
    #[arg(long, default_value = "default")]
    tenant: String,
    #[arg(long)]
    api_key: Option<String>,
    #[arg(long, default_value = "default")]
    database: String,
    #[arg(long)]
    tls_ca: Option<String>,
    #[arg(long)]
    tls_client_cert: Option<String>,
    #[arg(long)]
    tls_client_key: Option<String>,
}
#[derive(ValueEnum, Debug, Clone, Copy)]
enum DumpFormat {
    Sql,
    Jsonl,
}
#[derive(ValueEnum, Debug, Clone, Copy)]
enum LoadFormat {
    Auto,
    Sql,
    Jsonl,
}
#[derive(ValueEnum, Debug, Clone, Copy)]
enum Workload {
    PointRead,
    PointWrite,
    OltpRw,
    OltpBatch,
    BankTransfer,
    JsonOltp,
}
#[derive(Subcommand, Debug)]
enum Command {
    Repl {
        #[command(flatten)]
        conn: ConnOpts,
    },
    Exec {
        #[command(flatten)]
        conn: ConnOpts,
        sql: String,
    },
    Dump {
        #[command(flatten)]
        conn: ConnOpts,
        #[arg(long, value_enum, default_value_t = DumpFormat::Sql)]
        format: DumpFormat,
        #[arg(long)]
        output: String,
        #[arg(long)]
        as_of_lsn: Option<u64>,
    },
    Load {
        #[command(flatten)]
        conn: ConnOpts,
        #[arg(long)]
        input: String,
        #[arg(long, value_enum, default_value_t = LoadFormat::Auto)]
        format: LoadFormat,
        #[arg(long, default_value_t = 100)]
        batch_size: usize,
    },
    Bench {
        #[command(flatten)]
        conn: ConnOpts,
        #[arg(long, value_enum, default_value_t = Workload::OltpRw)]
        workload: Workload,
        #[arg(long, default_value_t = 32)]
        concurrency: usize,
        #[arg(long, default_value_t = 10)]
        duration_secs: u64,
        #[arg(long, default_value_t = 500)]
        rows: usize,
        #[arg(long, default_value = "sync")]
        durability: String,
        #[arg(long, default_value_t = 50)]
        batch_size: usize,
    },
}
#[derive(Clone)]
struct HttpClient {
    client: reqwest::Client,
    sql_session: Option<String>,
    url: String,
    tenant: String,
    api_key: Option<String>,
    database: String,
}
impl HttpClient {
    fn new(conn: &ConnOpts, pool: usize) -> Result<Self> {
        let mut b = reqwest::Client::builder()
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(10))
            .no_gzip()
            .no_zstd()
            .pool_max_idle_per_host(pool.max(64));
        if let Some(ca) = &conn.tls_ca {
            for cert in reqwest::Certificate::from_pem_bundle(&std::fs::read(ca)?)? {
                b = b.add_root_certificate(cert);
            }
        }
        match (&conn.tls_client_cert, &conn.tls_client_key) {
            (Some(cp), Some(kp)) => {
                let mut pem = std::fs::read(cp)?;
                pem.push(b'\n');
                pem.extend(std::fs::read(kp)?);
                b = b.identity(reqwest::Identity::from_pem(&pem)?);
            }
            (None, None) => {}
            _ => bail!("both --tls-client-cert and --tls-client-key must be provided together"),
        }
        Ok(Self {
            client: b.build()?,
            sql_session: None,
            url: conn.url.trim_end_matches('/').into(),
            tenant: conn.tenant.clone(),
            api_key: conn.api_key.clone(),
            database: conn.database.clone(),
        })
    }
    fn req(&self, path: &str) -> reqwest::RequestBuilder {
        self.req_method(reqwest::Method::POST, path)
    }
    fn req_method(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut r = self
            .client
            .request(method, format!("{}{path}", self.url))
            .header("x-db-tenant", &self.tenant)
            .header("x-db-database", &self.database);
        if let Some(k) = &self.api_key {
            r = r.header("authorization", format!("Bearer {k}"));
        }
        if let Some(id) = &self.sql_session {
            r = r.header("x-db-session-id", id);
        }
        r
    }
    async fn post_retry_text(
        &self,
        path: &str,
        hdrs: &[(&str, String)],
        body: &Value,
        max_attempts: usize,
    ) -> Result<String> {
        // A server error may already have released the session's table locks.
        let max_attempts = if self.sql_session.is_some() {
            1
        } else {
            max_attempts
        };
        for attempt in 0..max_attempts.max(1) {
            let mut r = self.req(path).timeout(Duration::from_secs(60));
            for (k, v) in hdrs {
                r = r.header(*k, v);
            }
            match r.json(body).send().await {
                Ok(resp) => {
                    let st = resp.status();
                    if matches!(st.as_u16(), 429 | 502..=504) && attempt + 1 < max_attempts {
                        tokio::time::sleep(Duration::from_millis(100u64 << attempt)).await;
                        continue;
                    }
                    let txt = resp.text().await.unwrap_or_default();
                    if !st.is_success() {
                        bail!("HTTP {st}: {txt}");
                    }
                    return Ok(txt);
                }
                Err(_) if attempt + 1 < max_attempts => {
                    tokio::time::sleep(Duration::from_millis(100u64 << attempt)).await
                }
                Err(e) => return Err(e.into()),
            }
        }
        bail!("{path} retries exhausted")
    }
    async fn query_ex(
        &self,
        tx_id: Option<&str>,
        min_lsn: Option<u64>,
        as_of_lsn: Option<u64>,
        idem_key: Option<&str>,
        sql: &str,
        params: Vec<Value>,
    ) -> Result<Value> {
        // BUG-88: never auto-retry GET_LOCK/RELEASE_LOCK/FOR UPDATE/FOR SHARE without Idempotency-Key; UTF-8 safe prefix check.
        let can_retry = tx_id.is_none()
            && (idem_key.is_some() || as_of_lsn.is_some() || is_safe_ro_retry_sql(sql));
        let mut hdrs = Vec::new();
        if let Some(t) = tx_id {
            hdrs.push(("x-tx-id", t.into()));
        }
        if let Some(l) = min_lsn {
            hdrs.push(("x-db-min-lsn", l.to_string()));
        }
        if let Some(a) = as_of_lsn {
            hdrs.push(("x-db-as-of-lsn", a.to_string()));
        }
        if let Some(ik) = idem_key {
            hdrs.push(("idempotency-key", ik.into()));
        }
        Ok(serde_json::from_str(
            &self
                .post_retry_text(
                    "/v1/query",
                    &hdrs,
                    &json!({ "sql": sql, "params": params }),
                    if can_retry { 4 } else { 1 },
                )
                .await?,
        )?)
    }
    async fn create_dump_session(
        &self,
        as_of_lsn: Option<u64>,
        ttl_secs: Option<u64>,
    ) -> Result<DumpSessionInfo> {
        let (mut body, mut hdrs) = (json!({ "database": self.database }), Vec::new());
        if let Some(a) = as_of_lsn {
            body["as_of_lsn"] = json!(a);
            hdrs.push(("x-db-as-of-lsn", a.to_string()));
        }
        if let Some(t) = ttl_secs {
            body["ttl_secs"] = json!(t);
        }
        // BUG-88: do not retry non-idempotent POST /v1/dump/sessions without idempotency (prevents pinned session leaks).
        Ok(serde_json::from_str(
            &self
                .post_retry_text("/v1/dump/sessions", &hdrs, &body, 1)
                .await?,
        )?)
    }
    async fn scan_dump_batch(
        &self,
        sid: &str,
        table: &str,
        after: Option<&str>,
        max_rows: Option<usize>,
        max_bytes: Option<usize>,
    ) -> Result<DumpScanPage> {
        let mut body = json!({ "table": table });
        if let Some(k) = after {
            body["after_key_b64"] = json!(k);
        }
        if let Some(mr) = max_rows {
            body["max_rows"] = json!(mr);
        }
        if let Some(mb) = max_bytes {
            body["max_bytes"] = json!(mb);
        }
        Ok(serde_json::from_str(
            &self
                .post_retry_text(&format!("/v1/dump/sessions/{sid}/scan"), &[], &body, 4)
                .await?,
        )?)
    }
    async fn close_dump_session(&self, sid: &str) -> Result<()> {
        let r = self
            .req_method(reqwest::Method::DELETE, &format!("/v1/dump/sessions/{sid}"))
            .timeout(Duration::from_secs(10))
            .send()
            .await?;
        let st = r.status();
        if st.is_success() || st.as_u16() == 404 {
            Ok(())
        } else {
            bail!("HTTP {st}: {}", r.text().await.unwrap_or_default())
        }
    }
    async fn tx_batch(&self, stmts: Vec<Value>, idem_key: &str) -> Result<u64> {
        #[derive(Deserialize)]
        struct Batch {
            results: Vec<Affected>,
        }
        #[derive(Deserialize)]
        struct Affected {
            rows_affected: u64,
        }
        let text = self
            .post_retry_text(
                "/v1/tx/batch",
                &[("idempotency-key", idem_key.into())],
                &json!({ "statements": stmts }),
                4,
            )
            .await?;
        let batch: Batch = serde_json::from_str(&text)?;
        Ok(batch.results.iter().map(|r| r.rows_affected).sum())
    }
    async fn ensure_sql_session(&mut self) -> Result<()> {
        if self.sql_session.is_none() {
            #[derive(Deserialize)]
            struct Session {
                session_id: String,
            }
            let text = self
                .post_retry_text("/v1/sessions", &[], &json!({}), 1)
                .await?;
            self.sql_session = Some(serde_json::from_str::<Session>(&text)?.session_id);
        }
        Ok(())
    }
    async fn close_sql_session(&mut self) -> Result<()> {
        if let Some(id) = self.sql_session.take() {
            self.req_method(reqwest::Method::DELETE, &format!("/v1/sessions/{id}"))
                .timeout(Duration::from_secs(10))
                .send()
                .await?
                .error_for_status()?;
        }
        Ok(())
    }
    async fn bench_post(&self, path: &str, durability: &str, body: &Value) -> Result<String> {
        let r = self
            .req(path)
            .timeout(Duration::from_secs(60))
            .header("x-db-durability", durability)
            .json(body)
            .send()
            .await?;
        if !r.status().is_success() {
            bail!("HTTP {}", r.status());
        }
        let role = r
            .headers()
            .get("x-db-node-role")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("primary")
            .into();
        let _ = r.bytes().await?;
        Ok(role)
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Repl { conn } => run_repl(conn).await,
        Command::Exec { conn, sql } => {
            print_query_result(
                &HttpClient::new(&conn, 4)?
                    .query_ex(None, None, None, None, &sql, vec![])
                    .await?,
            );
            Ok(())
        }
        Command::Dump {
            conn,
            format,
            output,
            as_of_lsn,
        } => run_dump(conn, format, &output, as_of_lsn).await,
        Command::Load {
            conn,
            input,
            format,
            batch_size,
        } => run_load(conn, &input, format, batch_size).await,
        Command::Bench {
            conn,
            workload,
            concurrency,
            duration_secs,
            rows,
            durability,
            batch_size,
        } => {
            run_bench(
                conn,
                workload,
                concurrency,
                Duration::from_secs(duration_secs),
                rows,
                durability,
                batch_size,
            )
            .await
        }
    }
}
async fn run_repl(conn: ConnOpts) -> Result<()> {
    let (mut hc, mut active_tx, mut last_lsn) =
        (HttpClient::new(&conn, 4)?, None::<String>, None::<u64>);
    println!(
        "Connected to {} (tenant={}, db={})\nCommands: \\begin, \\commit, \\rollback, \\tenant <slug>, \\health, \\quit",
        hc.url, hc.tenant, hc.database
    );
    let (stdin, mut stdout) = (io::stdin(), io::stdout());
    for line in stdin.lock().lines() {
        print!(
            "simpledb({}/{}) {}> ",
            hc.tenant,
            hc.database,
            if active_tx.is_some() { "[TX] " } else { "" }
        );
        let _ = stdout.flush();
        let trimmed = line?;
        let cmd = trimmed.trim().trim_end_matches(';').trim();
        if cmd.is_empty() {
            continue;
        }
        if matches!(cmd, "\\quit" | "\\q") || cmd.eq_ignore_ascii_case("exit") {
            if let Some(tid) = active_tx.take() {
                let _ = hc
                    .req("/v1/tx/rollback")
                    .header("x-tx-id", &tid)
                    .json(&json!({ "tx_id": tid }))
                    .send()
                    .await;
            }
            break;
        }
        if let Some(nt) = cmd.strip_prefix("\\tenant ") {
            if let Some(tid) = active_tx.take() {
                let _ = hc
                    .req("/v1/tx/rollback")
                    .header("x-tx-id", &tid)
                    .json(&json!({ "tx_id": tid }))
                    .send()
                    .await;
            }
            hc.tenant = nt.trim().into();
            last_lsn = None;
            println!("Switched tenant to '{}'", hc.tenant);
            continue;
        }
        if cmd == "\\health" {
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &hc.client
                        .get(format!("{}/v1/health", hc.url))
                        .send()
                        .await?
                        .json::<Value>()
                        .await?
                )?
            );
            continue;
        }
        if cmd == "\\begin" || cmd.eq_ignore_ascii_case("BEGIN") {
            let r: Value = hc
                .req("/v1/tx/begin")
                .json(&json!({}))
                .send()
                .await?
                .json()
                .await?;
            if let Some(id) = r["tx_id"].as_str() {
                active_tx = Some(id.into());
                println!("Transaction started: {id}");
            } else {
                println!("Error: {r}");
            }
            continue;
        }
        if matches!(cmd, "\\commit" | "\\rollback")
            || cmd.eq_ignore_ascii_case("COMMIT")
            || cmd.eq_ignore_ascii_case("ROLLBACK")
        {
            let Some(tx_id) = active_tx.take() else {
                println!("No active transaction");
                continue;
            };
            let ep = if cmd.eq_ignore_ascii_case("COMMIT") || cmd == "\\commit" {
                "/v1/tx/commit"
            } else {
                "/v1/tx/rollback"
            };
            let r: Value = hc
                .req(ep)
                .header("x-tx-id", &tx_id)
                .json(&json!({"tx_id": tx_id}))
                .send()
                .await?
                .json()
                .await?;
            if let Some(lsn) = r["commit_lsn"].as_u64() {
                last_lsn = Some(lsn);
            }
            println!("{r}");
            continue;
        }
        match hc
            .query_ex(active_tx.as_deref(), last_lsn, None, None, cmd, vec![])
            .await
        {
            Ok(resp) => {
                if let Some(lsn) = resp["lsn"].as_u64() {
                    last_lsn = Some(last_lsn.map_or(lsn, |p| p.max(lsn)));
                }
                if let Some(db) = resp["new_database"].as_str() {
                    hc.database = db.into();
                }
                print_query_result(&resp);
            }
            Err(e) => eprintln!("ERROR: {e}"),
        }
    }
    Ok(())
}
fn print_query_result(resp: &Value) {
    if let Some(results) = resp["results"].as_array() {
        for result in results {
            print_query_result(result);
        }
        return;
    }
    let (cols, rows) = (
        resp["columns"].as_array().cloned().unwrap_or_default(),
        resp["rows"].as_array().cloned().unwrap_or_default(),
    );
    let (lsn, role, ms, aff) = (
        resp["lsn"].as_u64().unwrap_or(0),
        resp["node_role"].as_str().unwrap_or("unknown"),
        resp["execution_ms"].as_f64().unwrap_or(0.0),
        resp["rows_affected"].as_u64().unwrap_or(0),
    );
    if cols.is_empty() {
        println!("Query OK, {aff} rows affected (lsn={lsn} | role={role} | {ms:.2} ms)");
        return;
    }
    let hdrs: Vec<String> = cols
        .iter()
        .map(|c| c["name"].as_str().unwrap_or("").into())
        .collect();
    let srows: Vec<Vec<String>> = rows
        .iter()
        .map(|r| {
            r.as_array()
                .map(|a| {
                    a.iter()
                        .map(|c| match c {
                            Value::Null => "NULL".into(),
                            Value::String(s) => s.clone(),
                            o => o.to_string(),
                        })
                        .collect()
                })
                .unwrap_or_default()
        })
        .collect();
    let mut w: Vec<usize> = hdrs.iter().map(String::len).collect();
    for r in &srows {
        for (i, c) in r.iter().enumerate() {
            if i < w.len() {
                w[i] = w[i].max(c.len());
            }
        }
    }
    let sep = w
        .iter()
        .map(|n| format!("+{}", "-".repeat(*n + 2)))
        .collect::<String>()
        + "+";
    println!("{sep}");
    for (i, h) in hdrs.iter().enumerate() {
        print!("| {:width$} ", h, width = w[i]);
    }
    println!("|\n{sep}");
    for r in &srows {
        for (i, c) in r.iter().enumerate() {
            print!(
                "| {:width$} ",
                c,
                width = w.get(i).copied().unwrap_or(c.len())
            );
        }
        println!("|");
    }
    println!(
        "{sep}\n({} rows | lsn={lsn} | role={role} | {ms:.2} ms)",
        srows.len()
    );
}
async fn run_bench(
    conn: ConnOpts,
    workload: Workload,
    concurrency: usize,
    duration: Duration,
    rows: usize,
    durability: String,
    batch_size: usize,
) -> Result<()> {
    let hc = HttpClient::new(&conn, concurrency)?;
    let q = |s: &str| {
        let s = s.to_owned();
        let hc = &hc;
        async move { hc.query_ex(None, None, None, None, &s, vec![]).await }
    };
    let cities = ["Shanghai", "Beijing", "Tokyo", "London", "NYC"];
    match workload {
        Workload::PointRead | Workload::PointWrite | Workload::OltpRw | Workload::OltpBatch => {
            let _ = q("DROP TABLE IF EXISTS bench_kv").await;
            q("CREATE TABLE bench_kv (id BIGINT PRIMARY KEY, val VARCHAR(128), cnt BIGINT)")
                .await?;
            for s in (1..=rows).step_by(50) {
                let vals: Vec<_> = (s..=(s + 49).min(rows))
                    .map(|i| format!("({i}, 'payload_{i}', 0)"))
                    .collect();
                q(&format!(
                    "INSERT INTO bench_kv (id, val, cnt) VALUES {}",
                    vals.join(",")
                ))
                .await?;
            }
        }
        Workload::BankTransfer => {
            let _ = q("DROP TABLE IF EXISTS bench_accounts").await;
            q("CREATE TABLE bench_accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)")
                .await?;
            let n = rows.max(20);
            for s in (1..=n).step_by(50) {
                let vals: Vec<_> = (s..=(s + 49).min(n))
                    .map(|i| format!("({i}, 10000)"))
                    .collect();
                q(&format!(
                    "INSERT INTO bench_accounts (id, balance) VALUES {}",
                    vals.join(",")
                ))
                .await?;
            }
        }
        Workload::JsonOltp => {
            let _ = q("DROP TABLE IF EXISTS bench_events").await;
            q("CREATE TABLE bench_events (id BIGINT PRIMARY KEY, payload JSON NOT NULL)").await?;
            q("CREATE INDEX idx_ev_inv ON bench_events (payload) USING INVERTED").await?;
            for s in (1..=rows).step_by(25) {
                let vals: Vec<_> = (s..=(s + 24).min(rows)).map(|i| format!(r#"({i}, '{{"user":{{"city":"{}","tier":"vip"}},"score":{},"tags":["rust","oltp"]}}')"#, cities[i % 5], (i % 100) + 1)).collect();
                q(&format!(
                    "INSERT INTO bench_events (id, payload) VALUES {}",
                    vals.join(",")
                ))
                .await?;
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (total_ok, total_err, primary_hits, replica_hits) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let (deadline, start_all, mut handles) = (
        Instant::now() + duration,
        Instant::now(),
        Vec::with_capacity(concurrency),
    );
    for wid in 0..concurrency {
        let (hc, dur, ok, err, ph, rh) = (
            hc.clone(),
            durability.clone(),
            total_ok.clone(),
            total_err.clone(),
            primary_hits.clone(),
            replica_hits.clone(),
        );
        handles.push(tokio::spawn(async move {
            let (mut lats, mut rng, mut seq) = (Vec::with_capacity(4096), StdRng::seed_from_u64(0x9e3779b97f4a7c15u64 ^ (wid as u64 + 1)), 0u64);
            while Instant::now() < deadline { seq += 1; let (t0, id) = (Instant::now(), rng.random_range(1..=rows.max(1)) as i64);
                let (ops, res) = match workload {
                    Workload::PointRead => (1, hc.bench_post("/v1/query", &dur, &json!({"sql": "SELECT id, val, cnt FROM bench_kv WHERE id = ?", "params": [id]})).await),
                    Workload::PointWrite => (1, hc.bench_post("/v1/query", &dur, &json!({"sql": "UPDATE bench_kv SET cnt = cnt + 1 WHERE id = ?", "params": [id]})).await),
                    Workload::OltpRw => (1, hc.bench_post("/v1/query", &dur, &if (seq + wid as u64).is_multiple_of(5) { json!({"sql": "UPDATE bench_kv SET cnt = cnt + 1 WHERE id = ?", "params": [id]}) } else { json!({"sql": "SELECT id, val, cnt FROM bench_kv WHERE id = ?", "params": [id]}) }).await),
                    Workload::OltpBatch => { let bs = batch_size.max(1); let qs: Vec<_> = (0..bs).map(|_| json!({"sql": "SELECT id, val, cnt FROM bench_kv WHERE id = ?", "params": [rng.random_range(1..=rows.max(1)) as i64]})).collect(); (bs as u64, hc.bench_post("/v1/query/batch", &dur, &json!({"queries": qs})).await) }
                    Workload::BankTransfer => { let n = rows.max(20) as i64; let a = rng.random_range(1..=n); let b = { let x = rng.random_range(1..=n); if x == a { (a % n) + 1 } else { x } }; let ((lo, hi), d) = if a < b { ((a, b), -1i64) } else { ((b, a), 1i64) }; (1, hc.bench_post("/v1/tx/batch", &dur, &json!({"statements": [{"sql": "UPDATE bench_accounts SET balance = balance + ? WHERE id = ?", "params": [d, lo]}, {"sql": "UPDATE bench_accounts SET balance = balance - ? WHERE id = ?", "params": [d, hi]}]})).await) }
                    Workload::JsonOltp => (1, hc.bench_post("/v1/query", &dur, &if seq.is_multiple_of(5) { json!({"sql": "UPDATE bench_events SET payload = JSON_SET(payload, '$.user.city', ?) WHERE id = ?", "params": [cities[(seq as usize) % 5], id]}) } else { json!({"sql": "SELECT id, payload->>'$.user.city' FROM bench_events WHERE payload->>'$.user.city' = ? LIMIT 10", "params": [cities[(id as usize) % 5]]}) }).await), };
                match res { Ok(role) => { ok.fetch_add(ops, Ordering::Relaxed); if role == "replica" { rh.fetch_add(1, Ordering::Relaxed); } else { ph.fetch_add(1, Ordering::Relaxed); } lats.push(t0.elapsed().as_micros() as u64); } Err(_) => { err.fetch_add(1, Ordering::Relaxed); } } }
            lats }));
    }
    let mut all_lat = Vec::new();
    for h in handles {
        all_lat.extend(h.await?);
    }
    all_lat.sort_unstable();
    let (elapsed, ok, err) = (
        start_all.elapsed().as_secs_f64(),
        total_ok.load(Ordering::Relaxed),
        total_err.load(Ordering::Relaxed),
    );
    let pct = |p: f64| {
        if all_lat.is_empty() {
            0.0
        } else {
            all_lat[((all_lat.len() as f64 * p) as usize).min(all_lat.len() - 1)] as f64 / 1000.0
        }
    };
    println!(
        "\n=== SimpleDB Benchmark Report ({workload:?}) ===\nDuration:      {elapsed:.2}s | Concurrency: {concurrency}\nTotal Ops:     {ok} ok, {err} err\nThroughput:    {:.1} ops/sec\nLatency (ms):  P50={:.2} | P95={:.2} | P99={:.2}\nRouting Split: primary={} | replica={}",
        ok as f64 / elapsed.max(0.001),
        pct(0.50),
        pct(0.95),
        pct(0.99),
        primary_hits.load(Ordering::Relaxed),
        replica_hits.load(Ordering::Relaxed)
    );
    if matches!(workload, Workload::BankTransfer) {
        let chk = hc
            .query_ex(
                None,
                None,
                None,
                None,
                "SELECT SUM(balance) AS total FROM bench_accounts",
                vec![],
            )
            .await?;
        println!(
            "Balance Invariant Check: expected={}, actual={}",
            rows.max(20) as i64 * 10_000,
            chk["rows"][0][0]
        );
    }
    Ok(())
}
fn quote_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}
fn is_blob_type(ct: &str) -> bool {
    matches!(
        ct.trim()
            .split(|c: char| c.is_ascii_whitespace() || c == '(')
            .next()
            .unwrap_or("")
            .to_ascii_uppercase()
            .as_str(),
        "BLOB" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" | "BINARY" | "VARBINARY"
    )
}
fn is_json_type(ct: &str) -> bool {
    ct.trim().eq_ignore_ascii_case("JSON")
}
fn is_safe_ro_retry_sql(sql: &str) -> bool {
    // A later statement may commit a write even when the first one is a SELECT.
    if sql.trim_end().trim_end_matches(';').contains(';') {
        return false;
    }
    let first = sql.split_whitespace().next().unwrap_or("");
    if !matches!(
        first.to_ascii_uppercase().as_str(),
        "SELECT" | "SHOW" | "DESCRIBE" | "DESC"
    ) {
        return false;
    }
    let up = sql.to_ascii_uppercase();
    ![
        "GET_LOCK",
        "RELEASE_LOCK",
        "FOR UPDATE",
        "FOR SHARE",
        "LOCK IN SHARE MODE",
    ]
    .iter()
    .any(|k| up.contains(k))
}
fn is_json_null_marker(v: &Value) -> bool {
    v.as_object()
        .is_some_and(|o| o.len() == 1 && o.get("$smdb_json_null") == Some(&Value::Bool(true)))
}
fn unwrap_dump_json(v: &Value) -> &Value {
    v.as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("$smdb_json"))
        .unwrap_or(v)
}
fn is_valid_hex_str(s: &str) -> bool {
    s.len().is_multiple_of(2) && s.bytes().all(|b| b.is_ascii_hexdigit())
}
fn escape_sql_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\0' => out.push_str("\\0"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}
fn sql_literal_for_col(v: &Value, col_type: &str) -> String {
    match v {
        v if is_json_type(col_type) && is_json_null_marker(v) => "'null'".into(),
        Value::Null => "NULL".into(),
        _ if is_json_type(col_type) => {
            escape_sql_string(&serde_json::to_string(unwrap_dump_json(v)).unwrap_or_default())
        }
        Value::Bool(b) => {
            if *b {
                "TRUE".into()
            } else {
                "FALSE".into()
            }
        }
        Value::Number(n) => n.to_string(),
        Value::String(s) if is_blob_type(col_type) && is_valid_hex_str(s) => format!("X'{s}'"),
        Value::String(s) => escape_sql_string(s),
        Value::Array(_) | Value::Object(_) => {
            escape_sql_string(&serde_json::to_string(v).unwrap_or_default())
        }
    }
}
#[derive(Debug, Deserialize)]
struct DumpColumnInfo {
    name: String,
    #[serde(rename = "type")]
    data_type: String,
}
#[derive(Debug, Deserialize)]
struct DumpTableInfo {
    name: String,
    ddl: String,
    columns: Vec<DumpColumnInfo>,
}
#[derive(Debug, Deserialize)]
struct DumpViewInfo {
    name: String,
    ddl: String,
}
#[derive(Debug, Deserialize)]
struct DumpTriggerInfo {
    name: String,
    ddl: String,
}
#[derive(Debug, Deserialize)]
struct DumpDdlItem {
    table: String,
    sql: String,
}
#[derive(Debug, Deserialize)]
struct DumpSessionInfo {
    session_id: String,
    as_of_lsn: u64,
    tables: Vec<DumpTableInfo>,
    #[serde(default)]
    sequence_ddls: Vec<DumpDdlItem>,
    #[serde(default)]
    foreign_key_ddls: Vec<DumpDdlItem>,
    views: Vec<DumpViewInfo>,
    triggers: Vec<DumpTriggerInfo>,
}
#[derive(Debug, Deserialize)]
struct DumpScanPage {
    rows: Vec<Vec<Value>>,
    has_more: bool,
    #[serde(default)]
    next_key_b64: Option<String>,
}
struct TempFileGuard {
    path: std::path::PathBuf,
    armed: bool,
}
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
#[derive(Default)]
struct SqlSplitter {
    cur: String,
    quote: Option<u8>,
    line_cmt: bool,
    blk_cmt: bool,
    begin_depth: usize,
    in_trigger: bool,
    in_create: bool,
    after_dot: bool,
    cond_cmt: bool,
    prev_word: String,
    word: String,
    pending_escape: bool,
}
impl SqlSplitter {
    // BUG-88: track CREATE DEFINER=... TRIGGER, IF/LOOP/WHILE/REPEAT nesting, dot-qualified `.end`, and `/*!...*/`.
    fn flush_word(&mut self, next_b: Option<u8>) {
        if self.word.is_empty() {
            return;
        }
        let dot_qual = self.after_dot;
        self.after_dot = false;
        if !dot_qual {
            if self.word.eq_ignore_ascii_case("CREATE") && self.begin_depth == 0 {
                self.in_create = true;
            } else if self.word.eq_ignore_ascii_case("TRIGGER") && self.in_create {
                self.in_trigger = true;
            } else if (self.word.eq_ignore_ascii_case("BEGIN") && self.in_trigger)
                || (self.begin_depth > 0
                    && !self.prev_word.eq_ignore_ascii_case("END")
                    && (self.word.eq_ignore_ascii_case("CASE")
                        || self.word.eq_ignore_ascii_case("LOOP")
                        || self.word.eq_ignore_ascii_case("WHILE")
                        || self.word.eq_ignore_ascii_case("REPEAT")
                        || (self.word.eq_ignore_ascii_case("IF") && next_b != Some(b'('))))
            {
                self.begin_depth += 1;
            } else if self.word.eq_ignore_ascii_case("END") && self.begin_depth > 0 {
                self.begin_depth -= 1;
                if self.begin_depth == 0 {
                    self.in_trigger = false;
                }
            }
            self.prev_word.clear();
            self.prev_word.push_str(&self.word);
        }
        self.word.clear();
    }
    fn feed_line(&mut self, input: &str, out: &mut Vec<String>) {
        let (bytes, mut i) = (input.as_bytes(), 0usize);
        while i < bytes.len() {
            let b = bytes[i];
            if self.line_cmt {
                if b == b'\n' {
                    self.line_cmt = false;
                    self.cur.push('\n');
                }
                i += 1;
                continue;
            }
            if self.blk_cmt {
                if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    self.blk_cmt = false;
                    if self.cond_cmt {
                        self.cur.push_str("*/");
                        self.cond_cmt = false;
                    } else {
                        self.cur.push(' ');
                    }
                    i += 2;
                } else if self.cond_cmt {
                    let ch = input[i..].chars().next().unwrap();
                    self.cur.push(ch);
                    i += ch.len_utf8();
                } else {
                    i += 1;
                }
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
                    if bytes.get(i + 1) == Some(&q) {
                        self.cur.push(q as char);
                        self.cur.push(q as char);
                        i += 2;
                        continue;
                    }
                    self.quote = None;
                }
                let ch = input[i..].chars().next().unwrap();
                self.cur.push(ch);
                i += ch.len_utf8();
                continue;
            }
            if b == b'#'
                || (b == b'-'
                    && bytes.get(i + 1) == Some(&b'-')
                    && bytes
                        .get(i + 2)
                        .is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control()))
            {
                self.flush_word(Some(b));
                self.line_cmt = true;
                i += if b == b'#' { 1 } else { 2 };
                continue;
            }
            if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                self.flush_word(Some(b));
                self.blk_cmt = true;
                if bytes.get(i + 2) == Some(&b'!') {
                    self.cond_cmt = true;
                    self.cur.push_str("/*!");
                    i += 3;
                } else {
                    i += 2;
                }
                continue;
            }
            if matches!(b, b'\'' | b'"' | b'`') {
                self.flush_word(Some(b));
                self.after_dot = false;
                self.quote = Some(b);
                self.cur.push(b as char);
                i += 1;
                continue;
            }
            if b.is_ascii_alphanumeric() || b == b'_' {
                self.word.push(b as char);
            } else {
                self.flush_word(Some(b));
                if b == b'.' {
                    self.after_dot = true;
                } else if !b.is_ascii_whitespace() {
                    self.after_dot = false;
                }
            }
            if b == b';' && self.begin_depth == 0 {
                let t = self.cur.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
                self.cur.clear();
                self.in_trigger = false;
                self.in_create = false;
                self.after_dot = false;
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
        self.flush_word(None);
        let t = self.cur.trim();
        if !t.is_empty() {
            out.push(t.to_string());
        }
        self.cur.clear();
    }
}
fn deterministic_load_run_id_file(tenant: &str, database: &str, path: &str) -> Result<String> {
    let (mut h, mut file, mut buf) = (Sha256::new(), std::fs::File::open(path)?, [0u8; 64 * 1024]);
    h.update(tenant.as_bytes());
    h.update([0u8]);
    h.update(database.as_bytes());
    h.update([0u8]);
    loop {
        let n = std::io::Read::read(&mut file, &mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}
async fn write_dump_to_temp(
    hc: &HttpClient,
    conn: &ConnOpts,
    session: &DumpSessionInfo,
    format: DumpFormat,
    tmp_path: &std::path::Path,
    batch_rows: Option<usize>,
    batch_bytes: Option<usize>,
) -> Result<usize> {
    let mut f = std::io::BufWriter::with_capacity(
        64 * 1024,
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(tmp_path)?,
    );
    let snap_lsn = session.as_of_lsn;
    match format {
        DumpFormat::Sql => writeln!(
            f,
            "-- SimpleDB logical dump (tenant={}, db={}, as_of_lsn={snap_lsn})",
            conn.tenant, conn.database
        )?,
        DumpFormat::Jsonl => writeln!(
            f,
            "{}",
            json!({"type": "meta", "tenant": conn.tenant, "database": conn.database, "as_of_lsn": snap_lsn})
        )?,
    }
    for tbl in &session.tables {
        if !tbl.ddl.is_empty() {
            match format {
                DumpFormat::Sql => writeln!(f, "{};", tbl.ddl)?,
                DumpFormat::Jsonl => writeln!(
                    f,
                    "{}",
                    json!({"type": "ddl", "table": tbl.name, "sql": tbl.ddl})
                )?,
            }
        }
    }
    let mut total_rows = 0usize;
    for tbl in &session.tables {
        let (qtbl, col_names, col_types) = (
            quote_ident(&tbl.name),
            tbl.columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<_>>(),
            tbl.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        );
        let col_list = col_names
            .iter()
            .map(|n| quote_ident(n))
            .collect::<Vec<_>>()
            .join(", ");
        let mut cursor = None::<String>;
        loop {
            let page = hc
                .scan_dump_batch(
                    &session.session_id,
                    &tbl.name,
                    cursor.as_deref(),
                    batch_rows,
                    batch_bytes,
                )
                .await?;
            for r in page.rows {
                match format {
                    DumpFormat::Sql => writeln!(
                        f,
                        "INSERT INTO {qtbl} ({col_list}) VALUES ({});",
                        col_types
                            .iter()
                            .enumerate()
                            .map(|(i, ct)| sql_literal_for_col(
                                r.get(i).unwrap_or(&Value::Null),
                                ct
                            ))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )?,
                    DumpFormat::Jsonl => writeln!(
                        f,
                        "{}",
                        json!({"type": "row", "table": tbl.name, "columns": col_names, "column_types": col_types, "values": (0..col_names.len()).map(|i| r.get(i).cloned().unwrap_or(Value::Null)).collect::<Vec<_>>()})
                    )?,
                }
                total_rows += 1;
            }
            if !page.has_more {
                break;
            }
            cursor = Some(page.next_key_b64.ok_or_else(|| {
                anyhow::anyhow!(
                    "dump scan reported has_more=true without next_key_b64 for table '{}'",
                    tbl.name
                )
            })?);
        }
    }
    for item in session
        .sequence_ddls
        .iter()
        .chain(session.foreign_key_ddls.iter())
    {
        match format {
            DumpFormat::Sql => writeln!(f, "{};", item.sql)?,
            DumpFormat::Jsonl => writeln!(
                f,
                "{}",
                json!({"type": "ddl", "table": item.table, "sql": item.sql})
            )?,
        }
    }
    for v in &session.views {
        match format {
            DumpFormat::Sql => writeln!(f, "{};", v.ddl)?,
            DumpFormat::Jsonl => writeln!(
                f,
                "{}",
                json!({"type": "ddl", "view": v.name, "sql": v.ddl})
            )?,
        }
    }
    for tr in &session.triggers {
        match format {
            DumpFormat::Sql => writeln!(f, "{};", tr.ddl)?,
            DumpFormat::Jsonl => writeln!(
                f,
                "{}",
                json!({"type": "ddl", "trigger": tr.name, "sql": tr.ddl})
            )?,
        }
    }
    f.flush()?;
    f.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    Ok(total_rows)
}
async fn run_dump(
    conn: ConnOpts,
    format: DumpFormat,
    output_path: &str,
    as_of_lsn: Option<u64>,
) -> Result<()> {
    let hc = HttpClient::new(&conn, 4)?;
    let env_u = |k: &str| std::env::var(k).ok().and_then(|v| v.parse().ok());
    let session = hc
        .create_dump_session(as_of_lsn, env_u("SIMPLEDB_DUMP_TTL_SECS"))
        .await?;
    let out_path = std::path::Path::new(output_path);
    let parent_dir = match out_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => std::path::Path::new("."),
    };
    let tmp_path = parent_dir.join(format!(
        ".{}.tmp.{}.{}",
        out_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("dump"),
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    let mut tmp_guard = TempFileGuard {
        path: tmp_path.clone(),
        armed: true,
    };
    let dump_res = async {
        let total = write_dump_to_temp(
            &hc,
            &conn,
            &session,
            format,
            &tmp_path,
            env_u("SIMPLEDB_DUMP_BATCH_ROWS").map(|v| v as usize),
            env_u("SIMPLEDB_DUMP_BATCH_BYTES").map(|v| v as usize),
        )
        .await?;
        std::fs::rename(&tmp_path, out_path)?;
        tmp_guard.armed = false;
        if let Ok(dir) = std::fs::File::open(parent_dir) {
            let _ = dir.sync_all();
        }
        Ok::<usize, anyhow::Error>(total)
    }
    .await;
    let _ = hc.close_dump_session(&session.session_id).await;
    let total_rows = dump_res?;
    println!(
        "Dumped {} tables, {} views, {} triggers, {} rows at as_of_lsn={} -> {output_path}",
        session.tables.len(),
        session.views.len(),
        session.triggers.len(),
        total_rows,
        session.as_of_lsn
    );
    Ok(())
}
async fn run_load(
    conn: ConnOpts,
    input_path: &str,
    format: LoadFormat,
    batch_size: usize,
) -> Result<()> {
    let mut hc = HttpClient::new(&conn, 8)?;
    let result = load_file(&mut hc, input_path, format, batch_size).await;
    let cleanup = hc.close_sql_session().await;
    let (ddl_cnt, row_cnt, batch_idx) = match (result, cleanup) {
        (Err(load), Err(close)) => bail!("{load:#}; failed to close SQL session: {close:#}"),
        (Err(e), _) | (_, Err(e)) => return Err(e),
        (Ok(counts), Ok(())) => counts,
    };
    println!(
        "Loaded {ddl_cnt} DDL statements and {row_cnt} rows ({batch_idx} batches) from {input_path}"
    );
    Ok(())
}
async fn load_file(
    hc: &mut HttpClient,
    input_path: &str,
    format: LoadFormat,
    batch_size: usize,
) -> Result<(usize, u64, usize)> {
    let first_line = std::io::BufReader::new(std::fs::File::open(input_path)?)
        .lines()
        .find_map(|l| l.ok().filter(|s| !s.trim().is_empty()));
    let is_jsonl = match format {
        LoadFormat::Jsonl => true,
        LoadFormat::Sql => false,
        LoadFormat::Auto => {
            input_path.ends_with(".jsonl")
                || first_line.is_some_and(|l| l.trim_start().starts_with('{'))
        }
    };
    const MAX_LOAD_BATCH_BYTES: usize = 1024 * 1024;
    let (bs, mut batch, mut batch_bytes, mut ddl_cnt, mut row_cnt, mut batch_idx) = (
        batch_size.max(1),
        Vec::with_capacity(batch_size.max(1)),
        0usize,
        0usize,
        0u64,
        0usize,
    );
    let run_id = deterministic_load_run_id_file(&hc.tenant, &hc.database, input_path)?;
    macro_rules! flush_batch {
        () => {
            if !batch.is_empty() {
                batch_idx += 1;
                batch_bytes = 0;
                row_cnt += hc
                    .tx_batch(
                        std::mem::take(&mut batch),
                        &format!("load-{run_id}-{batch_idx}"),
                    )
                    .await?;
            }
        };
    }
    if is_jsonl {
        for line_res in std::io::BufReader::new(std::fs::File::open(input_path)?).lines() {
            let line = line_res?;
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let rec: Value = serde_json::from_str(line)?;
            match rec["type"].as_str() {
                Some("ddl") => {
                    flush_batch!();
                    if let Some(sql) = rec["sql"].as_str() {
                        ddl_cnt += 1;
                        hc.query_ex(
                            None,
                            None,
                            None,
                            Some(&format!("load-{run_id}-ddl-{ddl_cnt}")),
                            sql,
                            vec![],
                        )
                        .await?;
                    }
                }
                Some("row") => {
                    let tbl = rec["table"].as_str().unwrap_or("");
                    let cols: Vec<String> = rec["columns"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .filter_map(|v| v.as_str().map(quote_ident))
                        .collect();
                    let ctypes: Vec<String> = rec["column_types"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .map(|v| v.as_str().unwrap_or("").into())
                        .collect();
                    let (mut exprs, mut params) = (Vec::<&str>::new(), Vec::new());
                    for (idx, val) in rec["values"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .enumerate()
                    {
                        let ct = ctypes.get(idx).map(String::as_str).unwrap_or("");
                        exprs.push("?");
                        if is_blob_type(ct)
                            && let Value::String(ref hx) = val
                            && is_valid_hex_str(hx)
                        {
                            params.push(json!({"$smdb_hex": hx}));
                        } else if is_json_type(ct) && is_json_null_marker(&val) {
                            params.push(Value::String("null".into()));
                        } else if is_json_type(ct) && !val.is_null() {
                            params.push(Value::String(serde_json::to_string(unwrap_dump_json(
                                &val,
                            ))?));
                        } else {
                            params.push(val);
                        }
                    }
                    let est = line.len() + 128;
                    if !batch.is_empty() && batch_bytes + est > MAX_LOAD_BATCH_BYTES {
                        flush_batch!();
                    }
                    batch_bytes += est;
                    batch.push(json!({"sql": format!("INSERT INTO {} ({}) VALUES ({})", quote_ident(tbl), cols.join(", "), exprs.join(", ")), "params": params}));
                    if batch.len() >= bs || batch_bytes >= MAX_LOAD_BATCH_BYTES {
                        flush_batch!();
                    }
                }
                _ => {}
            }
        }
    } else {
        let (mut reader, mut splitter, mut line_buf, mut ready) = (
            std::io::BufReader::new(std::fs::File::open(input_path)?),
            SqlSplitter::default(),
            String::new(),
            Vec::new(),
        );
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
                if first.eq_ignore_ascii_case("LOCK") || first.eq_ignore_ascii_case("UNLOCK") {
                    flush_batch!();
                    hc.ensure_sql_session().await?;
                    hc.query_ex(None, None, None, None, &stmt, vec![]).await?;
                } else if first.eq_ignore_ascii_case("CREATE")
                    || first.eq_ignore_ascii_case("ALTER")
                    || first.eq_ignore_ascii_case("DROP")
                    || first.eq_ignore_ascii_case("TRUNCATE")
                {
                    flush_batch!();
                    ddl_cnt += 1;
                    hc.query_ex(
                        None,
                        None,
                        None,
                        Some(&format!("load-{run_id}-ddl-{ddl_cnt}")),
                        &stmt,
                        vec![],
                    )
                    .await?;
                } else {
                    let est = stmt.len() + 32;
                    if !batch.is_empty() && batch_bytes + est > MAX_LOAD_BATCH_BYTES {
                        flush_batch!();
                    }
                    batch_bytes += est;
                    batch.push(json!({"sql": stmt, "params": []}));
                    if batch.len() >= bs || batch_bytes >= MAX_LOAD_BATCH_BYTES {
                        flush_batch!();
                    }
                }
            }
            if n == 0 {
                break;
            }
        }
    }
    flush_batch!();
    let _ = batch_bytes;
    Ok((ddl_cnt, row_cnt, batch_idx))
}
