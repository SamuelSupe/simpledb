use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, TenantContext, TenantQuota};
use simpledb_server::{RunningNode, start_primary_node};
use simpledb_sql::QueryRequestOpts;

fn resolve_cli_bin() -> PathBuf {
    if let Ok(p) = std::env::var("SIMPLEDB_CLI_BIN") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return pb;
        }
    }
    let exe = std::env::current_exe().expect("current_exe");
    for anc in exe.ancestors().skip(1) {
        let cand = anc.join("simpledb-cli");
        if cand.is_file() {
            return cand;
        }
    }
    if let Ok(td) = std::env::var("CARGO_TARGET_DIR") {
        for prof in ["debug", "release"] {
            let cand = PathBuf::from(&td).join(prof).join("simpledb-cli");
            if cand.is_file() {
                return cand;
            }
        }
    }
    panic!(
        "simpledb-cli binary not found near {}; build it first with `cargo build --bin simpledb-cli`",
        exe.display()
    );
}

async fn start_test_primary(
    blob_inline_threshold_bytes: usize,
) -> (RunningNode, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        blob_inline_threshold_bytes,
        ..StorageConfig::default()
    };
    let node = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "dump-cell",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    (node, dir)
}

async fn exec_sql(node: &RunningNode, db: &str, sql: &str) -> simpledb_sql::ExecutionOutput {
    let rt = node.state.current_runtime();
    let opts = QueryRequestOpts {
        database: db.to_string(),
        ..Default::default()
    };
    rt.sql
        .execute(&TenantContext::default_tenant(), opts, sql, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL failed on db={db}: {sql}\nerr={e}"))
}

fn make_text_field(prefix: &str, id: i64, target_len: usize) -> String {
    let header = format!("{prefix}-{id:08}-");
    let mut out = String::with_capacity(target_len);
    out.push_str(&header);
    let fill_char = (b'a' + (id.unsigned_abs() % 26) as u8) as char;
    while out.len() < target_len {
        out.push(fill_char);
    }
    out.truncate(target_len);
    out
}

async fn insert_repro_rows(node: &RunningNode, db: &str, start_id: i64, end_id: i64) {
    let rt = node.state.current_runtime();
    let tenant = TenantContext::default_tenant();
    let mut id = start_id;
    while id <= end_id {
        let batch_end = (id + 199).min(end_id);
        let mut sql = String::from("INSERT INTO repro_docs (id, body_a, body_b) VALUES ");
        let mut params = Vec::with_capacity(((batch_end - id + 1) * 3) as usize);
        for cur in id..=batch_end {
            if cur > id {
                sql.push(',');
            }
            sql.push_str("(?, ?, ?)");
            params.push(Datum::Int64(cur));
            params.push(Datum::String(make_text_field("A", cur, 2048)));
            params.push(Datum::String(make_text_field("B", cur, 2048)));
        }
        let opts = QueryRequestOpts {
            database: db.to_string(),
            ..Default::default()
        };
        rt.sql.execute(&tenant, opts, &sql, &params).await.unwrap();
        id = batch_end + 1;
    }
}

fn run_cli(args: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
    let cli = resolve_cli_bin();
    let mut cmd = Command::new(cli);
    cmd.args(args);
    for &(k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().expect("spawn simpledb-cli")
}

async fn scan_table_via_dump_api(
    http: &reqwest::Client,
    base_url: &str,
    db: &str,
    table: &str,
) -> (usize, usize, u64) {
    let create_resp: Value = http
        .post(format!("{base_url}/v1/dump/sessions"))
        .header("x-db-database", db)
        .json(&json!({ "database": db }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid = create_resp["session_id"].as_str().unwrap().to_string();
    let mut cursor: Option<String> = None;
    let mut total_rows = 0usize;
    let mut batches = 0usize;
    let mut max_batch_mem = 0u64;
    loop {
        let mut body = json!({ "table": table });
        if let Some(ref c) = cursor {
            body["after_key_b64"] = json!(c);
        }
        let page: Value = http
            .post(format!("{base_url}/v1/dump/sessions/{sid}/scan"))
            .header("x-db-database", db)
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        batches += 1;
        total_rows += page["rows"].as_array().unwrap().len();
        max_batch_mem = max_batch_mem.max(page["peak_batch_memory_bytes"].as_u64().unwrap_or(0));
        if !page["has_more"].as_bool().unwrap_or(false) {
            break;
        }
        cursor = Some(page["next_key_b64"].as_str().unwrap().to_string());
    }
    let del = http
        .delete(format!("{base_url}/v1/dump/sessions/{sid}"))
        .header("x-db-database", db)
        .send()
        .await
        .unwrap();
    assert!(del.status().is_success());
    (total_rows, batches, max_batch_mem)
}

#[tokio::test]
async fn test_dump_load_20k_repro_default_64mib_quota_and_scaling_peak_memory() {
    let (node, _data_dir) = start_test_primary(4096).await;
    let work_dir = tempfile::tempdir().unwrap();
    let url = node.url();
    let http = reqwest::Client::new();

    // Confirm default tenant quota is 64 MiB query memory
    assert_eq!(TenantQuota::default().max_query_memory_bytes, 64 << 20);

    exec_sql(
        &node,
        "default",
        "CREATE TABLE repro_docs (id BIGINT PRIMARY KEY, body_a TEXT NOT NULL, body_b TEXT NOT NULL)",
    )
    .await;
    insert_repro_rows(&node, "default", 1, 20_000).await;

    // 1. Confirm legacy SELECT * on /v1/query/stream still hits the default 64 MiB query memory quota!
    let legacy_resp = http
        .post(format!("{url}/v1/query/stream"))
        .json(&json!({ "sql": "SELECT * FROM repro_docs", "params": [] }))
        .send()
        .await
        .unwrap();
    assert!(
        !legacy_resp.status().is_success(),
        "legacy SELECT * on 20k x 4KiB table must still be bounded by default 64 MiB quota"
    );
    let legacy_err = legacy_resp.text().await.unwrap();
    assert!(
        legacy_err.contains("memory quota"),
        "expected query memory quota error on legacy stream, got: {legacy_err}"
    );

    // 2. Dump with simpledb-cli dump in BOTH SQL and JSONL formats under default 64 MiB quota
    let sql_path = work_dir.path().join("repro_20k.sql");
    let jsonl_path = work_dir.path().join("repro_20k.jsonl");
    let sql_str = sql_path.to_string_lossy().to_string();
    let jsonl_str = jsonl_path.to_string_lossy().to_string();

    let out_sql = tokio::task::spawn_blocking({
        let url = url.clone();
        let sql_str = sql_str.clone();
        move || {
            run_cli(
                &[
                    "dump", "--url", &url, "--format", "sql", "--output", &sql_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        out_sql.status.success(),
        "CLI SQL dump failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out_sql.stdout),
        String::from_utf8_lossy(&out_sql.stderr)
    );

    let out_jsonl = tokio::task::spawn_blocking({
        let url = url.clone();
        let jsonl_str = jsonl_str.clone();
        move || {
            run_cli(
                &[
                    "dump", "--url", &url, "--format", "jsonl", "--output", &jsonl_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        out_jsonl.status.success(),
        "CLI JSONL dump failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out_jsonl.stdout),
        String::from_utf8_lossy(&out_jsonl.stderr)
    );

    // No lingering dump pins
    let pins = node
        .state
        .current_runtime()
        .sql
        .storage()
        .pinned_snapshots();
    assert!(
        !pins.iter().any(|(n, _)| n.starts_with("dump_")),
        "dump pins must be released after dump, found: {pins:?}"
    );

    // 3. Restore BOTH SQL and JSONL dumps into fresh databases and verify EVERY SINGLE ROW!
    exec_sql(&node, "default", "CREATE DATABASE restore_sql").await;
    exec_sql(&node, "default", "CREATE DATABASE restore_jsonl").await;

    let load_sql = tokio::task::spawn_blocking({
        let url = url.clone();
        let sql_str = sql_str.clone();
        move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &url,
                    "--database",
                    "restore_sql",
                    "--input",
                    &sql_str,
                    "--batch-size",
                    "100",
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        load_sql.status.success(),
        "CLI SQL load failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&load_sql.stdout),
        String::from_utf8_lossy(&load_sql.stderr)
    );

    let load_jsonl = tokio::task::spawn_blocking({
        let url = url.clone();
        let jsonl_str = jsonl_str.clone();
        move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &url,
                    "--database",
                    "restore_jsonl",
                    "--input",
                    &jsonl_str,
                    "--batch-size",
                    "100",
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        load_jsonl.status.success(),
        "CLI JSONL load failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&load_jsonl.stdout),
        String::from_utf8_lossy(&load_jsonl.stderr)
    );

    for db in ["restore_sql", "restore_jsonl"] {
        let cnt = exec_sql(&node, db, "SELECT COUNT(*) FROM repro_docs").await;
        assert_eq!(
            cnt.rows[0][0],
            Datum::Int64(20_000),
            "row count mismatch in {db}"
        );
        let mut lo = 1i64;
        while lo <= 20_000 {
            let hi = (lo + 999).min(20_000);
            let res = exec_sql(
                &node,
                db,
                &format!("SELECT id, body_a, body_b FROM repro_docs WHERE id >= {lo} AND id <= {hi} ORDER BY id"),
            )
            .await;
            assert_eq!(res.rows.len(), (hi - lo + 1) as usize);
            for (idx, row) in res.rows.iter().enumerate() {
                let expected_id = lo + idx as i64;
                assert_eq!(row[0], Datum::Int64(expected_id), "id mismatch in {db}");
                assert_eq!(
                    row[1],
                    Datum::String(make_text_field("A", expected_id, 2048)),
                    "body_a mismatch at id={expected_id} in {db}"
                );
                assert_eq!(
                    row[2],
                    Datum::String(make_text_field("B", expected_id, 2048)),
                    "body_b mismatch at id={expected_id} in {db}"
                );
            }
            lo = hi + 1;
        }
    }

    // 4. Scale data 2x (40,000 rows, ~164 MiB raw) and confirm peak batch memory stays bounded by batch budget
    let (rows_20k, batches_20k, peak_20k) =
        scan_table_via_dump_api(&http, &url, "default", "repro_docs").await;
    assert_eq!(rows_20k, 20_000);
    assert!(
        batches_20k >= 20,
        "expected multi-batch scan for 20k rows, got {batches_20k}"
    );
    assert!(
        peak_20k <= 8 * 1024 * 1024,
        "peak batch memory for 20k rows ({peak_20k}) must stay bounded well under 64 MiB"
    );

    insert_repro_rows(&node, "default", 20_001, 40_000).await;
    let (rows_40k, batches_40k, peak_40k) =
        scan_table_via_dump_api(&http, &url, "default", "repro_docs").await;
    assert_eq!(rows_40k, 40_000);
    assert!(
        batches_40k >= batches_20k + 15,
        "doubling table size must increase batch count (20k={batches_20k}, 40k={batches_40k})"
    );
    assert!(
        peak_40k <= 8 * 1024 * 1024,
        "peak batch memory for 40k rows ({peak_40k}) must remain bounded by batch budget (20k={peak_20k})"
    );
    assert!(
        peak_40k <= peak_20k.saturating_add(512 * 1024),
        "peak batch memory must not grow with table size (20k={peak_20k}, 40k={peak_40k})"
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_dump_consistent_snapshot_under_concurrent_dml_and_compaction() {
    // Low blob_inline_threshold_bytes so large JSON columns are stored off-page in DATA_TAG_BLOB.
    let (node, _data_dir) = start_test_primary(256).await;
    let work_dir = tempfile::tempdir().unwrap();
    let url = node.url();
    let http = reqwest::Client::new();

    // Schema covering composite PK, implicit _rowid (no PK), large TEXT/BLOB/off-page JSON,
    // generated column, FK child table, view, and trigger.
    exec_sql(
        &node,
        "default",
        "CREATE TABLE orders_cpk (tenant_k VARCHAR(32) NOT NULL, seq BIGINT NOT NULL, note TEXT NOT NULL, PRIMARY KEY (tenant_k, seq))",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE TABLE audit_nopk (tag VARCHAR(64) NOT NULL, msg TEXT NOT NULL, raw_bin BLOB NOT NULL)",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE TABLE big_fields (id BIGINT PRIMARY KEY, big_text TEXT NOT NULL, big_blob BLOB NOT NULL, big_json JSON NOT NULL, text_len BIGINT GENERATED ALWAYS AS (LENGTH(big_text)) STORED)",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE TABLE child_ref (cid BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL, label VARCHAR(64), CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES big_fields (id))",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE TABLE trig_log (id BIGINT PRIMARY KEY, info VARCHAR(128))",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE VIEW v_orders_a AS SELECT tenant_k, seq, note FROM orders_cpk WHERE tenant_k = 'alpha'",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE TRIGGER trg_child_ins AFTER INSERT ON child_ref FOR EACH ROW BEGIN INSERT INTO trig_log (id, info) VALUES (NEW.cid + 10000, NEW.label); END",
    )
    .await;

    // Populate baseline data
    for tk in ["alpha", "beta", "gamma"] {
        for seq in 1..=60i64 {
            exec_sql(
                &node,
                "default",
                &format!("INSERT INTO orders_cpk (tenant_k, seq, note) VALUES ('{tk}', {seq}, 'snap-{tk}-{seq}')"),
            )
            .await;
        }
    }
    for i in 1..=80i64 {
        let hex_payload = hex::encode(vec![(i as u8).wrapping_mul(7); 512]);
        exec_sql(
            &node,
            "default",
            &format!("INSERT INTO audit_nopk (tag, msg, raw_bin) VALUES ('tag-{i:03}', 'msg-v1-{i}', X'{hex_payload}')"),
        )
        .await;
    }
    for id in 1..=30i64 {
        let txt = make_text_field("TXT", id, 4096);
        let blob_hex = hex::encode(vec![(id as u8).wrapping_add(13); 2048]);
        let jpad = "J".repeat(1024);
        let jstr = format!(r#"{{"id":{id},"ver":"v1","pad":"{jpad}"}}"#);
        let rt = node.state.current_runtime();
        rt.sql
            .execute(
                &TenantContext::default_tenant(),
                QueryRequestOpts::default(),
                "INSERT INTO big_fields (id, big_text, big_blob, big_json) VALUES (?, ?, ?, ?)",
                &[
                    Datum::Int64(id),
                    Datum::String(txt),
                    Datum::Bytes(hex::decode(&blob_hex).unwrap().into()),
                    Datum::String(jstr),
                ],
            )
            .await
            .unwrap();
        exec_sql(
            &node,
            "default",
            &format!(
                "INSERT INTO child_ref (cid, parent_id, label) VALUES ({id}, {id}, 'child-{id}')"
            ),
        )
        .await;
    }

    // Flush memtable so baseline data spans SSTs before concurrent writes + compaction
    node.state
        .current_runtime()
        .sql
        .storage()
        .flush_memtable()
        .await
        .unwrap();

    // 1. Deterministic step-by-step session test: pin snapshot, mutate & compact mid-dump, finish dump
    let sess: Value = http
        .post(format!("{url}/v1/dump/sessions"))
        .json(&json!({ "database": "default" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid = sess["session_id"].as_str().unwrap().to_string();
    let snap_lsn = sess["as_of_lsn"].as_u64().unwrap();

    // Pin must exist in manifest right now
    let pins_active = node
        .state
        .current_runtime()
        .sql
        .storage()
        .pinned_snapshots();
    assert!(
        pins_active
            .iter()
            .any(|(n, l)| n == &format!("dump_{sid}") && *l == snap_lsn),
        "expected active dump pin at snap_lsn={snap_lsn}, got {pins_active:?}"
    );

    // Read page 1 of orders_cpk (small max_rows=10 so more pages remain)
    let page1: Value = http
        .post(format!("{url}/v1/dump/sessions/{sid}/scan"))
        .json(&json!({ "table": "orders_cpk", "max_rows": 10 }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page1["rows"].as_array().unwrap().len(), 10);
    assert!(page1["has_more"].as_bool().unwrap());

    // Now perform heavy concurrent mutations (INSERT, UPDATE, DELETE, DDL) AND forced compaction!
    exec_sql(
        &node,
        "default",
        "UPDATE orders_cpk SET note = 'MUTATED' WHERE seq <= 40",
    )
    .await;
    exec_sql(&node, "default", "DELETE FROM orders_cpk WHERE seq > 40").await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO orders_cpk (tenant_k, seq, note) VALUES ('zeta', 999, 'post-snap')",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "UPDATE audit_nopk SET msg = 'MUTATED-NOPK'",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "DELETE FROM audit_nopk WHERE tag IN ('tag-001', 'tag-050', 'tag-080')",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO audit_nopk (tag, msg, raw_bin) VALUES ('tag-999', 'post', X'DEADBEEF')",
    )
    .await;
    exec_sql(&node, "default", "DELETE FROM child_ref WHERE cid > 15").await;
    let mutated_json = format!(
        r#"{{"id":1,"ver":"v2-mutated","pad":"{}"}}"#,
        "M".repeat(1024)
    );
    node.state
        .current_runtime()
        .sql
        .execute(
            &TenantContext::default_tenant(),
            QueryRequestOpts::default(),
            "UPDATE big_fields SET big_text = 'mutated-text', big_blob = X'0011', big_json = ? WHERE id <= 15",
            &[Datum::String(mutated_json)],
        )
        .await
        .unwrap();
    exec_sql(&node, "default", "DELETE FROM big_fields WHERE id > 15").await;
    exec_sql(
        &node,
        "default",
        "CREATE TABLE post_snap_table (k BIGINT PRIMARY KEY)",
    )
    .await;
    exec_sql(&node, "default", "DROP VIEW v_orders_a").await;

    // Force multiple compactions while dump session holds pin!
    for _ in 0..2 {
        let comp = http
            .post(format!("{url}/v1/admin/compact"))
            .send()
            .await
            .unwrap();
        assert!(comp.status().is_success());
    }
    assert!(
        node.state
            .current_runtime()
            .sql
            .storage()
            .min_retained_gc_ts()
            <= snap_lsn,
        "compaction must not advance min_retained_gc_ts past pinned dump snap_lsn={snap_lsn}"
    );

    // Complete scanning orders_cpk from cursor after page1 -> must match original snapshot!
    let mut cpk_rows = page1["rows"].as_array().unwrap().clone();
    let mut cur = page1["next_key_b64"].as_str().map(str::to_string);
    while let Some(c) = cur {
        let p: Value = http
            .post(format!("{url}/v1/dump/sessions/{sid}/scan"))
            .json(&json!({ "table": "orders_cpk", "after_key_b64": c, "max_rows": 15 }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        cpk_rows.extend(p["rows"].as_array().unwrap().clone());
        cur = if p["has_more"].as_bool().unwrap() {
            p["next_key_b64"].as_str().map(str::to_string)
        } else {
            None
        };
    }
    assert_eq!(
        cpk_rows.len(),
        180,
        "composite PK dump must contain all 180 snapshot rows"
    );
    for r in &cpk_rows {
        let tk = r[0].as_str().unwrap();
        let seq = r[1].as_i64().unwrap();
        assert_eq!(r[2].as_str().unwrap(), format!("snap-{tk}-{seq}"));
    }

    // Close the first session so we can also test CLI dump with explicit --as-of-lsn = snap_lsn
    // while another concurrent writer+compactor runs!
    // Wait: first test CLI dump AT snap_lsn BEFORE unpinning the first session (so snap_lsn is still pinned & valid!),
    // verifying full CLI dump + load restore reproduces exact snap_lsn state!
    let snap_sql = work_dir.path().join("snap.sql");
    let snap_sql_str = snap_sql.to_string_lossy().to_string();
    let cli_out = tokio::task::spawn_blocking({
        let url = url.clone();
        let snap_sql_str = snap_sql_str.clone();
        let lsn_str = snap_lsn.to_string();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--format",
                    "sql",
                    "--as-of-lsn",
                    &lsn_str,
                    "--output",
                    &snap_sql_str,
                ],
                &[("SIMPLEDB_DUMP_BATCH_ROWS", "12")],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        cli_out.status.success(),
        "CLI dump --as-of-lsn failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&cli_out.stdout),
        String::from_utf8_lossy(&cli_out.stderr)
    );

    // Release the first session pin
    http.delete(format!("{url}/v1/dump/sessions/{sid}"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(
        !node
            .state
            .current_runtime()
            .sql
            .storage()
            .pinned_snapshots()
            .iter()
            .any(|(n, _)| n.starts_with("dump_")),
        "all dump pins must be released"
    );

    // Restore snap.sql into a clean database and verify EVERY object matches snap_lsn!
    exec_sql(&node, "default", "CREATE DATABASE snap_restored").await;
    let load_out = tokio::task::spawn_blocking({
        let url = url.clone();
        let snap_sql_str = snap_sql_str.clone();
        move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &url,
                    "--database",
                    "snap_restored",
                    "--input",
                    &snap_sql_str,
                    "--batch-size",
                    "50",
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        load_out.status.success(),
        "CLI load snap.sql failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&load_out.stdout),
        String::from_utf8_lossy(&load_out.stderr)
    );

    // Verify orders_cpk (composite PK)
    let r_cpk = exec_sql(
        &node,
        "snap_restored",
        "SELECT tenant_k, seq, note FROM orders_cpk ORDER BY tenant_k, seq",
    )
    .await;
    assert_eq!(r_cpk.rows.len(), 180);
    for (idx, r) in r_cpk.rows.iter().enumerate() {
        let tk = match idx / 60 {
            0 => "alpha",
            1 => "beta",
            _ => "gamma",
        };
        let seq = (idx % 60 + 1) as i64;
        assert_eq!(r[0], Datum::String(tk.into()));
        assert_eq!(r[1], Datum::Int64(seq));
        assert_eq!(r[2], Datum::String(format!("snap-{tk}-{seq}")));
    }

    // Verify audit_nopk (implicit _rowid table)
    let r_nopk = exec_sql(
        &node,
        "snap_restored",
        "SELECT tag, msg, raw_bin FROM audit_nopk ORDER BY tag",
    )
    .await;
    assert_eq!(r_nopk.rows.len(), 80);
    for i in 1..=80i64 {
        let row = &r_nopk.rows[(i - 1) as usize];
        assert_eq!(row[0], Datum::String(format!("tag-{i:03}")));
        assert_eq!(row[1], Datum::String(format!("msg-v1-{i}")));
        assert_eq!(
            row[2],
            Datum::Bytes(vec![(i as u8).wrapping_mul(7); 512].into())
        );
    }

    // Verify big_fields (large TEXT, BLOB, off-page JSON, generated column) & child_ref (FK)
    let r_big = exec_sql(
        &node,
        "snap_restored",
        "SELECT id, big_text, big_blob, big_json->>'$.ver', text_len FROM big_fields ORDER BY id",
    )
    .await;
    assert_eq!(r_big.rows.len(), 30);
    for id in 1..=30i64 {
        let row = &r_big.rows[(id - 1) as usize];
        assert_eq!(row[0], Datum::Int64(id));
        assert_eq!(row[1], Datum::String(make_text_field("TXT", id, 4096)));
        assert_eq!(
            row[2],
            Datum::Bytes(vec![(id as u8).wrapping_add(13); 2048].into())
        );
        assert_eq!(row[3], Datum::String("v1".into()));
        assert_eq!(row[4], Datum::Int64(4096));
    }
    let r_child = exec_sql(&node, "snap_restored", "SELECT COUNT(*) FROM child_ref").await;
    assert_eq!(r_child.rows[0][0], Datum::Int64(30));

    // Verify view & trigger exist and work, and post_snap_table does NOT exist
    let r_view = exec_sql(&node, "snap_restored", "SELECT COUNT(*) FROM v_orders_a").await;
    assert_eq!(r_view.rows[0][0], Datum::Int64(60));
    let r_trig = exec_sql(&node, "snap_restored", "SHOW TRIGGERS").await;
    assert_eq!(r_trig.rows.len(), 1);
    assert_eq!(r_trig.rows[0][0], Datum::String("trg_child_ins".into()));
    let r_tables = exec_sql(&node, "snap_restored", "SHOW TABLES").await;
    assert!(
        !r_tables
            .rows
            .iter()
            .any(|r| r[0] == Datum::String("post_snap_table".into())),
        "post-snapshot table must not appear in restored snapshot"
    );

    // 2. Concurrent live CLI dump while background tasks mutate & compact continuously
    let stop_bg = Arc::new(AtomicBool::new(false));
    let bg_handle = {
        let stop = stop_bg.clone();
        let rt = node.state.current_runtime();
        let http_bg = http.clone();
        let url_bg = url.clone();
        tokio::spawn(async move {
            let mut n = 1000i64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let _ = rt
                    .sql
                    .execute(
                        &TenantContext::default_tenant(),
                        QueryRequestOpts::default(),
                        &format!("INSERT INTO orders_cpk (tenant_k, seq, note) VALUES ('live', {n}, 'bg-{n}')"),
                        &[],
                    )
                    .await;
                let _ = rt
                    .sql
                    .execute(
                        &TenantContext::default_tenant(),
                        QueryRequestOpts::default(),
                        &format!("UPDATE orders_cpk SET note = 'upd-{n}' WHERE tenant_k = 'alpha' AND seq = 1"),
                        &[],
                    )
                    .await;
                if n % 5 == 0 {
                    let _ = http_bg
                        .post(format!("{url_bg}/v1/admin/compact"))
                        .send()
                        .await;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let live_dump_path = work_dir.path().join("live_concurrent.sql");
    let live_dump_str = live_dump_path.to_string_lossy().to_string();
    let live_out = tokio::task::spawn_blocking({
        let url = url.clone();
        let live_dump_str = live_dump_str.clone();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--format",
                    "sql",
                    "--output",
                    &live_dump_str,
                ],
                &[("SIMPLEDB_DUMP_BATCH_ROWS", "10")],
            )
        }
    })
    .await
    .unwrap();
    stop_bg.store(true, Ordering::Relaxed);
    let _ = bg_handle.await;
    assert!(
        live_out.status.success(),
        "concurrent live CLI dump failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&live_out.stdout),
        String::from_utf8_lossy(&live_out.stderr)
    );
    exec_sql(&node, "default", "CREATE DATABASE live_restored").await;
    let load_live = tokio::task::spawn_blocking({
        let url = url.clone();
        let live_dump_str = live_dump_str.clone();
        move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &url,
                    "--database",
                    "live_restored",
                    "--input",
                    &live_dump_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(load_live.status.success());

    // 3. After pins are released, force compaction so snap_lsn is pruned, then verify --as-of-lsn fails cleanly!
    exec_sql(
        &node,
        "default",
        "INSERT INTO post_snap_table (k) VALUES (1), (2)",
    )
    .await;
    http.post(format!("{url}/v1/admin/compact"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let gc_wm = node
        .state
        .current_runtime()
        .sql
        .storage()
        .min_retained_gc_ts();
    assert!(
        gc_wm > snap_lsn,
        "compaction after unpin must advance GC watermark ({gc_wm} > {snap_lsn})"
    );

    let original_backup_bytes = std::fs::read(&snap_sql).unwrap();
    let stale_out = tokio::task::spawn_blocking({
        let url = url.clone();
        let snap_sql_str = snap_sql_str.clone();
        let lsn_str = snap_lsn.to_string();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--as-of-lsn",
                    &lsn_str,
                    "--output",
                    &snap_sql_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        !stale_out.status.success(),
        "dump at pruned --as-of-lsn must exit non-zero"
    );
    let stale_err = String::from_utf8_lossy(&stale_out.stderr);
    assert!(
        stale_err.contains("compacted GC watermark") || stale_err.contains("pruned"),
        "expected clear pruned-snapshot error, got: {stale_err}"
    );
    assert_eq!(
        std::fs::read(&snap_sql).unwrap(),
        original_backup_bytes,
        "existing backup file must remain untouched when --as-of-lsn fails"
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_dump_oversized_single_row_reports_table_and_row() {
    let (node, _data_dir) = start_test_primary(4096).await;
    let work_dir = tempfile::tempdir().unwrap();
    let url = node.url();
    let http = reqwest::Client::new();

    // Create tenant with tight 256 KiB query memory quota to deterministically trigger single-row over-budget
    let created: Value = http
        .post(format!("{url}/v1/admin/tenants"))
        .json(&json!({
            "slug": "tight_dump",
            "quota": {
                "max_query_memory_bytes": 256 * 1024,
                "max_tenant_memory_bytes": 512 * 1024
            }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let api_key = created["initial_api_key"].as_str().unwrap().to_string();

    let run_q = |sql: &str, params: Value| {
        let http = http.clone();
        let url = url.clone();
        let key = api_key.clone();
        let sql = sql.to_string();
        async move {
            http.post(format!("{url}/v1/query"))
                .bearer_auth(&key)
                .header("x-db-tenant", "tight_dump")
                .json(&json!({ "sql": sql, "params": params }))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
    };

    // 1. Single-PK table with one normal row and one oversized row (id=42, 160 KiB TEXT -> scan+decode+ser > 256 KiB)
    run_q(
        "CREATE TABLE single_pk_big (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)",
        json!([]),
    )
    .await;
    run_q(
        "INSERT INTO single_pk_big (id, payload) VALUES (1, 'ok-small')",
        json!([]),
    )
    .await;
    run_q(
        "INSERT INTO single_pk_big (id, payload) VALUES (?, ?)",
        json!([42, "Z".repeat(160 * 1024)]),
    )
    .await;

    // Seed existing backup file to confirm it is untouched on failure
    let out_file = work_dir.path().join("protected.sql");
    std::fs::write(&out_file, b"-- existing good backup\n").unwrap();
    let out_str = out_file.to_string_lossy().to_string();

    let res = tokio::task::spawn_blocking({
        let url = url.clone();
        let api_key = api_key.clone();
        let out_str = out_str.clone();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--tenant",
                    "tight_dump",
                    "--api-key",
                    &api_key,
                    "--output",
                    &out_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(!res.status.success(), "oversized single row must fail dump");
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(
        stderr.contains("single_pk_big") && stderr.contains("id=42"),
        "error must report table name and PK row, got: {stderr}"
    );
    assert_eq!(
        std::fs::read(&out_file).unwrap(),
        b"-- existing good backup\n"
    );
    assert!(
        !node
            .state
            .current_runtime()
            .sql
            .storage()
            .pinned_snapshots()
            .iter()
            .any(|(n, _)| n.starts_with("dump_")),
        "dump pin must be released after single-row budget failure"
    );

    // 2. Composite-PK table oversized row
    run_q("DROP TABLE single_pk_big", json!([])).await;
    run_q("CREATE TABLE comp_pk_big (k1 VARCHAR(32) NOT NULL, k2 BIGINT NOT NULL, blob_col BLOB NOT NULL, PRIMARY KEY (k1, k2))", json!([])).await;
    run_q(
        "INSERT INTO comp_pk_big (k1, k2, blob_col) VALUES (?, ?, ?)",
        json!(["acme", 77, { "$smdb_hex": hex::encode(vec![0xABu8; 100 * 1024]) }]),
    )
    .await;
    let res_cpk = tokio::task::spawn_blocking({
        let url = url.clone();
        let api_key = api_key.clone();
        let out_str = out_str.clone();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--tenant",
                    "tight_dump",
                    "--api-key",
                    &api_key,
                    "--output",
                    &out_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(!res_cpk.status.success());
    let stderr_cpk = String::from_utf8_lossy(&res_cpk.stderr);
    assert!(
        stderr_cpk.contains("comp_pk_big")
            && stderr_cpk.contains("k1='acme'")
            && stderr_cpk.contains("k2=77"),
        "error must report composite PK table and full PK, got: {stderr_cpk}"
    );

    // 3. No-explicit-PK (_rowid) table oversized row
    run_q("DROP TABLE comp_pk_big", json!([])).await;
    run_q("CREATE TABLE nopk_big (val TEXT NOT NULL)", json!([])).await;
    run_q("INSERT INTO nopk_big (val) VALUES ('small-1')", json!([])).await;
    run_q(
        "INSERT INTO nopk_big (val) VALUES (?)",
        json!(["Q".repeat(160 * 1024)]),
    )
    .await;
    let res_nopk = tokio::task::spawn_blocking({
        let url = url.clone();
        let api_key = api_key.clone();
        let out_str = out_str.clone();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--tenant",
                    "tight_dump",
                    "--api-key",
                    &api_key,
                    "--output",
                    &out_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(!res_nopk.status.success());
    let stderr_nopk = String::from_utf8_lossy(&res_nopk.stderr);
    assert!(
        stderr_nopk.contains("nopk_big") && stderr_nopk.contains("_rowid="),
        "error must report implicit _rowid table and _rowid, got: {stderr_nopk}"
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_dump_abort_timeout_kill_and_disk_full_reclaim_pins_and_preserve_backup() {
    let (node, _data_dir) = start_test_primary(4096).await;
    let work_dir = tempfile::tempdir().unwrap();
    let url = node.url();
    let http = reqwest::Client::new();

    exec_sql(
        &node,
        "default",
        "CREATE TABLE resilient_tbl (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)",
    )
    .await;
    for batch_start in (1..=600i64).step_by(100) {
        let rt = node.state.current_runtime();
        let mut sql = String::from("INSERT INTO resilient_tbl (id, payload) VALUES ");
        let mut params = Vec::new();
        for id in batch_start..=(batch_start + 99) {
            if id > batch_start {
                sql.push(',');
            }
            sql.push_str("(?, ?)");
            params.push(Datum::Int64(id));
            params.push(Datum::String(make_text_field("RES", id, 1024)));
        }
        rt.sql
            .execute(
                &TenantContext::default_tenant(),
                QueryRequestOpts::default(),
                &sql,
                &params,
            )
            .await
            .unwrap();
    }

    // Create a valid pre-existing backup file at target path
    let backup_path = work_dir.path().join("existing_backup.sql");
    let backup_str = backup_path.to_string_lossy().to_string();
    let init_dump = tokio::task::spawn_blocking({
        let url = url.clone();
        let backup_str = backup_str.clone();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--format",
                    "sql",
                    "--output",
                    &backup_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(init_dump.status.success());
    let orig_backup = std::fs::read(&backup_path).unwrap();
    assert!(orig_backup.len() > 500_000);

    // 1. Mid-dump disconnect (abandoned session) -> idle timeout reclaims snapshot pin
    let sess: Value = http
        .post(format!("{url}/v1/dump/sessions"))
        .json(&json!({ "database": "default", "ttl_secs": 1 }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid = sess["session_id"].as_str().unwrap().to_string();
    let snap_lsn = sess["as_of_lsn"].as_u64().unwrap();
    // Read one page then abandon without closing
    let _ = http
        .post(format!("{url}/v1/dump/sessions/{sid}/scan"))
        .json(&json!({ "table": "resilient_tbl", "max_rows": 10 }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(
        node.state
            .current_runtime()
            .sql
            .storage()
            .pinned_snapshots()
            .iter()
            .any(|(n, _)| n == &format!("dump_{sid}"))
    );

    // Wait for background reaper to reclaim the abandoned session pin
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let has_pin = node
            .state
            .current_runtime()
            .sql
            .storage()
            .pinned_snapshots()
            .iter()
            .any(|(n, _)| n == &format!("dump_{sid}"));
        if !has_pin {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "abandoned dump session pin was not reclaimed before timeout"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Expired session scan must now fail
    let expired_scan = http
        .post(format!("{url}/v1/dump/sessions/{sid}/scan"))
        .json(&json!({ "table": "resilient_tbl", "max_rows": 10 }))
        .send()
        .await
        .unwrap();
    assert_eq!(expired_scan.status().as_u16(), 404);
    // Compaction can now advance min_retained_gc_ts past snap_lsn
    exec_sql(
        &node,
        "default",
        "UPDATE resilient_tbl SET payload = 'after-timeout' WHERE id = 1",
    )
    .await;
    http.post(format!("{url}/v1/admin/compact"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(
        node.state
            .current_runtime()
            .sql
            .storage()
            .min_retained_gc_ts()
            > snap_lsn
    );

    // 2. Kill CLI process (SIGKILL) mid-dump -> existing backup untouched, pin reclaimed by reaper
    let cli_bin = resolve_cli_bin();
    let mut child = Command::new(&cli_bin)
        .args([
            "dump",
            "--url",
            &url,
            "--format",
            "sql",
            "--output",
            &backup_str,
        ])
        .env("SIMPLEDB_DUMP_BATCH_ROWS", "1")
        .env("SIMPLEDB_DUMP_TTL_SECS", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn simpledb-cli for kill test");

    // Wait until session appears on server, then SIGKILL immediately while mid-dump
    let wait_start = Instant::now();
    let mut saw_session = false;
    while wait_start.elapsed() < Duration::from_secs(5) {
        if node.state.dump_sessions.active_count() > 0 {
            saw_session = true;
            break;
        }
        if child.try_wait().unwrap().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let _ = child.kill();
    let kill_status = child.wait().unwrap();
    assert!(
        saw_session,
        "expected to observe active dump session before SIGKILL"
    );
    assert!(
        !kill_status.success(),
        "SIGKILLed dump process must not report success"
    );
    assert_eq!(
        std::fs::read(&backup_path).unwrap(),
        orig_backup,
        "existing backup file must remain byte-for-byte untouched after mid-dump SIGKILL"
    );

    // Wait for reaper to reclaim the pin left by killed CLI
    let deadline_kill = Instant::now() + Duration::from_secs(6);
    loop {
        let has_dump_pin = node
            .state
            .current_runtime()
            .sql
            .storage()
            .pinned_snapshots()
            .iter()
            .any(|(n, _)| n.starts_with("dump_"));
        if !has_dump_pin && node.state.dump_sessions.active_count() == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline_kill,
            "killed CLI dump pin was not reclaimed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Clean any leftover .tmp file from SIGKILL before disk-full test
    for entry in std::fs::read_dir(work_dir.path()).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with(".existing_backup.sql.tmp.") {
            let _ = std::fs::remove_file(entry.path());
        }
    }

    // 3. Disk full / file size write failure mid-dump (ulimit -f 32 = 16 KiB with SIGXFSZ ignored):
    //    CLI writes ~16 KiB to temp file, hits EFBIG write error, cleans temp file, closes session pin,
    //    exits non-zero, and existing backup remains byte-for-byte intact and restorable!
    let full_out = tokio::task::spawn_blocking({
        let cli_bin = cli_bin.clone();
        let url = url.clone();
        let backup_str = backup_str.clone();
        move || {
            Command::new("bash")
                .args([
                    "-c",
                    r#"trap "" XFSZ; ulimit -f 32; exec "$@""#,
                    "--",
                    cli_bin.to_str().unwrap(),
                    "dump",
                    "--url",
                    &url,
                    "--format",
                    "sql",
                    "--output",
                    &backup_str,
                ])
                .output()
                .expect("run disk-limit dump")
        }
    })
    .await
    .unwrap();
    assert!(
        !full_out.status.success(),
        "dump hitting disk/file-size write failure must return non-zero exit code"
    );
    assert_eq!(
        std::fs::read(&backup_path).unwrap(),
        orig_backup,
        "pre-existing backup file must remain byte-for-byte intact after write failure"
    );
    // Temp file must have been cleaned up by TempFileGuard!
    let leftover_tmps: Vec<String> = std::fs::read_dir(work_dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.contains(".tmp."))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "temp file must be cleaned up on write error, found: {leftover_tmps:?}"
    );
    // Snapshot pin must have been released immediately on write error!
    assert!(
        !node
            .state
            .current_runtime()
            .sql
            .storage()
            .pinned_snapshots()
            .iter()
            .any(|(n, _)| n.starts_with("dump_")),
        "dump pin must be released immediately after disk write failure"
    );

    // Confirm existing backup file is still 100% restorable!
    assert!(Path::new(&backup_path).exists());
    exec_sql(&node, "default", "CREATE DATABASE verify_preserved").await;
    let restore_old = tokio::task::spawn_blocking({
        let url = url.clone();
        let backup_str = backup_str.clone();
        move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &url,
                    "--database",
                    "verify_preserved",
                    "--input",
                    &backup_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        restore_old.status.success(),
        "pre-existing backup must still restore cleanly:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&restore_old.stdout),
        String::from_utf8_lossy(&restore_old.stderr)
    );
    let restored_cnt = exec_sql(
        &node,
        "verify_preserved",
        "SELECT COUNT(*) FROM resilient_tbl",
    )
    .await;
    assert_eq!(restored_cnt.rows[0][0], Datum::Int64(600));
    let restored_row1 = exec_sql(
        &node,
        "verify_preserved",
        "SELECT payload FROM resilient_tbl WHERE id = 1",
    )
    .await;
    assert_eq!(
        restored_row1.rows[0][0],
        Datum::String(make_text_field("RES", 1, 1024))
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_dump_via_router_routes_to_primary_and_restores() {
    let (node, _data_dir) = start_test_primary(4096).await;
    let router =
        simpledb_router::start_router_node("127.0.0.1:0".parse().unwrap(), node.url(), vec![])
            .await
            .unwrap();
    let work_dir = tempfile::tempdir().unwrap();
    let rurl = router.url();

    exec_sql(
        &node,
        "default",
        "CREATE TABLE routed_t (k BIGINT PRIMARY KEY, v TEXT NOT NULL)",
    )
    .await;
    for i in 1..=50i64 {
        exec_sql(
            &node,
            "default",
            &format!("INSERT INTO routed_t (k, v) VALUES ({i}, 'val-{i}')"),
        )
        .await;
    }

    let out_jsonl = work_dir.path().join("routed.jsonl");
    let out_str = out_jsonl.to_string_lossy().to_string();
    let dump_out = tokio::task::spawn_blocking({
        let rurl = rurl.clone();
        let out_str = out_str.clone();
        move || {
            run_cli(
                &[
                    "dump", "--url", &rurl, "--format", "jsonl", "--output", &out_str,
                ],
                &[("SIMPLEDB_DUMP_BATCH_ROWS", "15")],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        dump_out.status.success(),
        "router-proxied CLI dump failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&dump_out.stdout),
        String::from_utf8_lossy(&dump_out.stderr)
    );
    assert!(
        !node
            .state
            .current_runtime()
            .sql
            .storage()
            .pinned_snapshots()
            .iter()
            .any(|(n, _)| n.starts_with("dump_")),
        "dump pin must be released after router-proxied dump"
    );

    exec_sql(&node, "default", "CREATE DATABASE routed_restored").await;
    let load_out = tokio::task::spawn_blocking({
        let rurl = rurl.clone();
        let out_str = out_str.clone();
        move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &rurl,
                    "--database",
                    "routed_restored",
                    "--input",
                    &out_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(load_out.status.success());
    let rows = exec_sql(
        &node,
        "routed_restored",
        "SELECT k, v FROM routed_t ORDER BY k",
    )
    .await;
    assert_eq!(rows.rows.len(), 50);
    assert_eq!(rows.rows[49][1], Datum::String("val-50".into()));

    router.shutdown().await;
    node.shutdown().await;
}

#[tokio::test]
async fn test_dump_load_self_ref_and_cyclic_fks_plus_orphan_1452_and_large_table_fk_validation() {
    let (node, _data_dir) = start_test_primary(4096).await;
    let work_dir = tempfile::tempdir().unwrap();
    let url = node.url();
    let http = reqwest::Client::new();

    // 1. Self-referencing FK (child id=1 references parent id=100, so child precedes parent in PK order!)
    exec_sql(
        &node,
        "default",
        "CREATE TABLE categories (id BIGINT PRIMARY KEY, parent_id BIGINT, name VARCHAR(64) NOT NULL, UNIQUE KEY uk_cat_name (name), CONSTRAINT fk_cat_parent FOREIGN KEY (parent_id) REFERENCES categories (id) ON DELETE SET NULL ON UPDATE CASCADE)",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO categories (id, parent_id, name) VALUES (100, NULL, 'root')",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO categories (id, parent_id, name) VALUES (1, 100, 'child-before-parent')",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO categories (id, parent_id, name) VALUES (50, 1, 'grandchild')",
    )
    .await;

    // 2. Cross-table circular FKs: dept.mgr_id -> emp.id AND emp.dept_id -> dept.id
    exec_sql(
        &node,
        "default",
        "CREATE TABLE dept (id BIGINT PRIMARY KEY, mgr_id BIGINT, name VARCHAR(64) NOT NULL)",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE TABLE emp (id BIGINT PRIMARY KEY, dept_id BIGINT, name VARCHAR(64) NOT NULL, CONSTRAINT fk_emp_dept FOREIGN KEY (dept_id) REFERENCES dept (id) ON DELETE CASCADE ON UPDATE RESTRICT)",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO dept (id, mgr_id, name) VALUES (1, NULL, 'eng')",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO emp (id, dept_id, name) VALUES (10, 1, 'alice')",
    )
    .await;
    exec_sql(&node, "default", "UPDATE dept SET mgr_id = 10 WHERE id = 1").await;
    exec_sql(
        &node,
        "default",
        "ALTER TABLE dept ADD CONSTRAINT fk_dept_mgr FOREIGN KEY (mgr_id) REFERENCES emp (id) ON DELETE SET NULL ON UPDATE CASCADE",
    )
    .await;

    // Dump in BOTH SQL and JSONL formats
    let sql_path = work_dir.path().join("fks.sql");
    let jsonl_path = work_dir.path().join("fks.jsonl");
    let sql_str = sql_path.to_string_lossy().to_string();
    let jsonl_str = jsonl_path.to_string_lossy().to_string();

    for (fmt, out_str) in [("sql", &sql_str), ("jsonl", &jsonl_str)] {
        let out = tokio::task::spawn_blocking({
            let url = url.clone();
            let out_str = out_str.clone();
            move || {
                run_cli(
                    &["dump", "--url", &url, "--format", fmt, "--output", &out_str],
                    &[],
                )
            }
        })
        .await
        .unwrap();
        assert!(
            out.status.success(),
            "CLI {fmt} dump failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Verify SQL dump separates CREATE TABLE (no FOREIGN KEY, keeps PK & UNIQUE) from post-data ALTER TABLE ADD CONSTRAINT
    let sql_text = std::fs::read_to_string(&sql_path).unwrap();
    let last_insert_pos = sql_text
        .rfind("INSERT INTO")
        .expect("expected INSERT statements");
    let first_fk_pos = sql_text
        .find("ADD CONSTRAINT")
        .expect("expected deferred ADD CONSTRAINT FOREIGN KEY");
    assert!(
        first_fk_pos > last_insert_pos,
        "all foreign key ALTER TABLE statements must appear after all INSERT statements"
    );
    let create_section = &sql_text[..sql_text.find("INSERT INTO").unwrap()];
    assert!(
        !create_section.contains("FOREIGN KEY"),
        "CREATE TABLE section must not contain inline FOREIGN KEY"
    );
    assert!(
        create_section.contains("UNIQUE KEY `uk_cat_name`"),
        "CREATE TABLE must keep UNIQUE KEY"
    );

    // Restore BOTH SQL and JSONL into fresh databases
    for (db, in_str) in [("fk_sql", &sql_str), ("fk_jsonl", &jsonl_str)] {
        exec_sql(&node, "default", &format!("CREATE DATABASE {db}")).await;
        let load_out = tokio::task::spawn_blocking({
            let url = url.clone();
            let db = db.to_string();
            let in_str = in_str.clone();
            move || {
                run_cli(
                    &["load", "--url", &url, "--database", &db, "--input", &in_str],
                    &[],
                )
            }
        })
        .await
        .unwrap();
        assert!(
            load_out.status.success(),
            "CLI load into {db} failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&load_out.stdout),
            String::from_utf8_lossy(&load_out.stderr)
        );

        let cats = exec_sql(
            &node,
            db,
            "SELECT id, parent_id, name FROM categories ORDER BY id",
        )
        .await;
        assert_eq!(cats.rows.len(), 3);
        assert_eq!(cats.rows[0][1], Datum::Int64(100));
        assert_eq!(cats.rows[2][1], Datum::Null);

        let show_cat = exec_sql(&node, db, "SHOW CREATE TABLE categories").await;
        let cat_ddl = show_cat.rows[0][1].as_str().unwrap();
        assert!(
            cat_ddl.contains("CONSTRAINT `fk_cat_parent` FOREIGN KEY (`parent_id`) REFERENCES `categories` (`id`) ON DELETE SET NULL ON UPDATE CASCADE"),
            "restored self-ref FK definition mismatch in {db}: {cat_ddl}"
        );
        let show_dept = exec_sql(&node, db, "SHOW CREATE TABLE dept").await;
        let dept_ddl = show_dept.rows[0][1].as_str().unwrap();
        assert!(dept_ddl.contains("CONSTRAINT `fk_dept_mgr` FOREIGN KEY (`mgr_id`) REFERENCES `emp` (`id`) ON DELETE SET NULL ON UPDATE CASCADE"));
        let show_emp = exec_sql(&node, db, "SHOW CREATE TABLE emp").await;
        let emp_ddl = show_emp.rows[0][1].as_str().unwrap();
        assert!(emp_ddl.contains("CONSTRAINT `fk_emp_dept` FOREIGN KEY (`dept_id`) REFERENCES `dept` (`id`) ON DELETE CASCADE ON UPDATE RESTRICT"));

        // Verify live FK enforcement (orphan insert -> 1452; delete parent -> ON DELETE SET NULL)
        let rt = node.state.current_runtime();
        let bad_ins = rt
            .sql
            .execute(
                &TenantContext::default_tenant(),
                QueryRequestOpts {
                    database: db.into(),
                    ..Default::default()
                },
                "INSERT INTO categories (id, parent_id, name) VALUES (99, 9999, 'orphan')",
                &[],
            )
            .await;
        assert!(matches!(
            bad_ins,
            Err(simpledb_common::DbError::ForeignKeyViolation(_))
        ));
        exec_sql(&node, db, "DELETE FROM categories WHERE id = 100").await;
        let c1 = exec_sql(&node, db, "SELECT parent_id FROM categories WHERE id = 1").await;
        assert_eq!(
            c1.rows[0][0],
            Datum::Null,
            "ON DELETE SET NULL must fire on restored self-ref FK"
        );
    }

    // 3. Orphan record during ALTER TABLE ADD CONSTRAINT FOREIGN KEY returns 1452 & does NOT write constraint
    exec_sql(
        &node,
        "default",
        "CREATE TABLE orphan_t (id BIGINT PRIMARY KEY, pid BIGINT)",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO orphan_t (id, pid) VALUES (1, 999)",
    )
    .await;
    let err_fk = node
        .state
        .current_runtime()
        .sql
        .execute(
            &TenantContext::default_tenant(),
            QueryRequestOpts::default(),
            "ALTER TABLE orphan_t ADD CONSTRAINT fk_bad FOREIGN KEY (pid) REFERENCES orphan_t (id)",
            &[],
        )
        .await
        .expect_err("orphan record must reject ADD CONSTRAINT FOREIGN KEY");
    assert_eq!(err_fk.mysql_errno(), 1452);
    let show_orph = exec_sql(&node, "default", "SHOW CREATE TABLE orphan_t").await;
    assert!(
        !show_orph.rows[0][1].as_str().unwrap().contains("fk_bad"),
        "failed FK constraint must not be persisted"
    );

    // 4. Batched column-pruned FK validation under tight 256 KiB memory quota on a >1 MiB table (1,000 rows x 1 KiB TEXT)
    let created: Value = http
        .post(format!("{url}/v1/admin/tenants"))
        .json(&json!({
            "slug": "fk_mem_tight",
            "quota": {
                "max_query_memory_bytes": 256 * 1024,
                "max_tenant_memory_bytes": 512 * 1024
            }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let tight_key = created["initial_api_key"].as_str().unwrap().to_string();
    let run_tight = |sql: &str, params: Value| {
        let http = http.clone();
        let url = url.clone();
        let key = tight_key.clone();
        let sql = sql.to_string();
        async move {
            http.post(format!("{url}/v1/query"))
                .bearer_auth(&key)
                .header("x-db-tenant", "fk_mem_tight")
                .json(&json!({ "sql": sql, "params": params }))
                .send()
                .await
                .unwrap()
        }
    };
    assert!(
        run_tight(
            "CREATE TABLE big_self_fk (id BIGINT PRIMARY KEY, pid BIGINT, pad TEXT NOT NULL)",
            json!([])
        )
        .await
        .status()
        .is_success()
    );
    // Insert 1,000 rows (~1 MiB raw > 256 KiB quota!): rows 1..=999 reference row 1000 (child before parent!)
    for start in (1..=1000i64).step_by(50) {
        let end = (start + 49).min(1000);
        let mut sql = String::from("INSERT INTO big_self_fk (id, pid, pad) VALUES ");
        let mut params = Vec::new();
        for id in start..=end {
            if id > start {
                sql.push(',');
            }
            sql.push_str("(?, ?, ?)");
            params.push(json!(id));
            params.push(if id == 1000 { Value::Null } else { json!(1000) });
            params.push(json!(make_text_field("FKPAD", id, 1024)));
        }
        assert!(
            run_tight(&sql, Value::Array(params))
                .await
                .status()
                .is_success()
        );
    }
    // Adding self-ref FK must succeed via batched column-pruned scan despite 256 KiB memory quota!
    let add_fk_resp = run_tight(
        "ALTER TABLE big_self_fk ADD CONSTRAINT fk_big_self FOREIGN KEY (pid) REFERENCES big_self_fk (id) ON DELETE RESTRICT ON UPDATE CASCADE",
        json!([]),
    )
    .await;
    assert!(
        add_fk_resp.status().is_success(),
        "batched FK validation must stay under 256 KiB quota, got: {}",
        add_fk_resp.text().await.unwrap_or_default()
    );
    // Full dump + load of this >1 MiB self-ref table under 256 KiB quota also succeeds end-to-end!
    let tight_dump = work_dir.path().join("tight_fk.sql");
    let tight_dump_str = tight_dump.to_string_lossy().to_string();
    let td_out = tokio::task::spawn_blocking({
        let url = url.clone();
        let tight_key = tight_key.clone();
        let tight_dump_str = tight_dump_str.clone();
        move || {
            run_cli(
                &[
                    "dump",
                    "--url",
                    &url,
                    "--tenant",
                    "fk_mem_tight",
                    "--api-key",
                    &tight_key,
                    "--output",
                    &tight_dump_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        td_out.status.success(),
        "tight dump failed: {}",
        String::from_utf8_lossy(&td_out.stderr)
    );
    assert!(
        run_tight("CREATE DATABASE tight_restored", json!([]))
            .await
            .status()
            .is_success()
    );
    let tl_out = tokio::task::spawn_blocking({
        let url = url.clone();
        let tight_key = tight_key.clone();
        let tight_dump_str = tight_dump_str.clone();
        move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &url,
                    "--tenant",
                    "fk_mem_tight",
                    "--api-key",
                    &tight_key,
                    "--database",
                    "tight_restored",
                    "--input",
                    &tight_dump_str,
                ],
                &[],
            )
        }
    })
    .await
    .unwrap();
    assert!(
        tl_out.status.success(),
        "tight load failed: {}",
        String::from_utf8_lossy(&tl_out.stderr)
    );

    node.shutdown().await;
}

#[tokio::test]
async fn test_dump_load_auto_increment_watermark_and_alter_auto_increment() {
    let (node, _data_dir) = start_test_primary(4096).await;
    let work_dir = tempfile::tempdir().unwrap();
    let url = node.url();

    // 1. Source tables: one with tail rows deleted, one completely emptied after allocation
    exec_sql(
        &node,
        "default",
        "CREATE TABLE seq_orders (id BIGINT PRIMARY KEY AUTO_INCREMENT, tag VARCHAR(64) NOT NULL)",
    )
    .await;
    exec_sql(
        &node,
        "default",
        "CREATE TABLE seq_empty (id BIGINT PRIMARY KEY AUTO_INCREMENT, tag VARCHAR(64) NOT NULL)",
    )
    .await;
    for i in 1..=5 {
        exec_sql(
            &node,
            "default",
            &format!("INSERT INTO seq_orders (tag) VALUES ('o-{i}')"),
        )
        .await;
    }
    exec_sql(&node, "default", "DELETE FROM seq_orders WHERE id >= 3").await;
    for i in 1..=3 {
        exec_sql(
            &node,
            "default",
            &format!("INSERT INTO seq_empty (tag) VALUES ('e-{i}')"),
        )
        .await;
    }
    exec_sql(&node, "default", "DELETE FROM seq_empty").await;

    // Dump in BOTH SQL and JSONL formats
    let sql_path = work_dir.path().join("seq.sql");
    let jsonl_path = work_dir.path().join("seq.jsonl");
    let sql_str = sql_path.to_string_lossy().to_string();
    let jsonl_str = jsonl_path.to_string_lossy().to_string();

    for (fmt, out_str) in [("sql", &sql_str), ("jsonl", &jsonl_str)] {
        let out = tokio::task::spawn_blocking({
            let url = url.clone();
            let out_str = out_str.clone();
            move || {
                run_cli(
                    &["dump", "--url", &url, "--format", fmt, "--output", &out_str],
                    &[],
                )
            }
        })
        .await
        .unwrap();
        assert!(
            out.status.success(),
            "dump {fmt} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let sql_text = std::fs::read_to_string(&sql_path).unwrap();
    assert!(
        sql_text.contains("ALTER TABLE `seq_orders` AUTO_INCREMENT = 1001;"),
        "SQL dump must include AUTO_INCREMENT watermark for seq_orders:\n{sql_text}"
    );
    assert!(
        sql_text.contains("ALTER TABLE `seq_empty` AUTO_INCREMENT = 1001;"),
        "SQL dump must include AUTO_INCREMENT watermark for emptied table:\n{sql_text}"
    );
    let jsonl_text = std::fs::read_to_string(&jsonl_path).unwrap();
    assert!(
        jsonl_text.contains(r#""type":"ddl""#)
            && jsonl_text.contains("ALTER TABLE `seq_orders` AUTO_INCREMENT = 1001"),
        "JSONL dump must emit AUTO_INCREMENT via existing ddl record:\n{jsonl_text}"
    );

    // Restore both SQL and JSONL dumps and confirm next allocated IDs are >= 1001 (never reusing deleted IDs!)
    for (db, in_str) in [("seq_sql", &sql_str), ("seq_jsonl", &jsonl_str)] {
        exec_sql(&node, "default", &format!("CREATE DATABASE {db}")).await;
        let load_out = tokio::task::spawn_blocking({
            let url = url.clone();
            let db = db.to_string();
            let in_str = in_str.clone();
            move || {
                run_cli(
                    &["load", "--url", &url, "--database", &db, "--input", &in_str],
                    &[],
                )
            }
        })
        .await
        .unwrap();
        assert!(
            load_out.status.success(),
            "load {db} failed: {}",
            String::from_utf8_lossy(&load_out.stderr)
        );

        exec_sql(
            &node,
            db,
            "INSERT INTO seq_orders (tag) VALUES ('after-restore')",
        )
        .await;
        let max_o = exec_sql(&node, db, "SELECT MAX(id) FROM seq_orders").await;
        let Datum::Int64(got_o) = max_o.rows[0][0] else {
            panic!("expected Int64")
        };
        assert!(
            got_o >= 1001,
            "restored seq_orders must allocate >= 1001 (got {got_o}) in {db}"
        );

        exec_sql(
            &node,
            db,
            "INSERT INTO seq_empty (tag) VALUES ('after-restore')",
        )
        .await;
        let max_e = exec_sql(&node, db, "SELECT MAX(id) FROM seq_empty").await;
        let Datum::Int64(got_e) = max_e.rows[0][0] else {
            panic!("expected Int64")
        };
        assert!(
            got_e >= 1001,
            "restored seq_empty must allocate >= 1001 (got {got_e}) in {db}"
        );
    }

    // 2. Direct ALTER TABLE ... AUTO_INCREMENT semantics: raise-only, idempotent retry, 3-way max, syntax variants
    exec_sql(
        &node,
        "default",
        "CREATE TABLE ai_sem (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(16))",
    )
    .await;
    // Raise to 5000, retry identically (idempotent -> still allocates 5000, not 6000), try lowering to 100 (raise-only!)
    exec_sql(&node, "default", "ALTER TABLE ai_sem AUTO_INCREMENT = 5000").await;
    exec_sql(&node, "default", "ALTER TABLE ai_sem AUTO_INCREMENT=5000").await;
    exec_sql(
        &node,
        "default",
        "ALTER TABLE `default`.`ai_sem` AUTO_INCREMENT 100",
    )
    .await;
    exec_sql(&node, "default", "INSERT INTO ai_sem (v) VALUES ('first')").await;
    let first_id = exec_sql(&node, "default", "SELECT id FROM ai_sem WHERE v = 'first'").await;
    assert_eq!(first_id.rows[0][0], Datum::Int64(5000));

    // Explicit higher row id=8000 -> ALTER TABLE ... AUTO_INCREMENT = 2000 must still yield >= 8001
    exec_sql(
        &node,
        "default",
        "INSERT INTO ai_sem (id, v) VALUES (8000, 'explicit')",
    )
    .await;
    exec_sql(&node, "default", "ALTER TABLE ai_sem AUTO_INCREMENT = 2000").await;
    exec_sql(
        &node,
        "default",
        "INSERT INTO ai_sem (v) VALUES ('after-8000')",
    )
    .await;
    let after_8000 = exec_sql(
        &node,
        "default",
        "SELECT id FROM ai_sem WHERE v = 'after-8000'",
    )
    .await;
    assert_eq!(after_8000.rows[0][0], Datum::Int64(8001));

    // Negative / invalid AUTO_INCREMENT rejected
    let bad_ai = node
        .state
        .current_runtime()
        .sql
        .execute(
            &TenantContext::default_tenant(),
            QueryRequestOpts::default(),
            "ALTER TABLE ai_sem AUTO_INCREMENT = -5",
            &[],
        )
        .await;
    assert!(
        bad_ai.is_err(),
        "negative AUTO_INCREMENT value must be rejected"
    );

    // 3. Synchronous durability across restart: restore SQL dump onto a fresh persistent node,
    //    shut down BEFORE any post-restore insert, reopen from disk, then verify next ID >= 1001!
    let persist_dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: persist_dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        ..StorageConfig::default()
    };
    let target1 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "seq-dur",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let t1_url = target1.url();
    let load_p = tokio::task::spawn_blocking({
        let t1_url = t1_url.clone();
        let sql_str = sql_str.clone();
        move || run_cli(&["load", "--url", &t1_url, "--input", &sql_str], &[])
    })
    .await
    .unwrap();
    assert!(
        load_p.status.success(),
        "persistent load failed: {}",
        String::from_utf8_lossy(&load_p.stderr)
    );
    target1.shutdown().await;

    let target2 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "seq-dur",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    exec_sql(
        &target2,
        "default",
        "INSERT INTO seq_orders (tag) VALUES ('post-restart')",
    )
    .await;
    let post_o = exec_sql(&target2, "default", "SELECT MAX(id) FROM seq_orders").await;
    let Datum::Int64(post_oid) = post_o.rows[0][0] else {
        panic!("expected Int64")
    };
    assert!(
        post_oid >= 1001,
        "persisted AUTO_INCREMENT watermark must survive restart (got {post_oid})"
    );

    exec_sql(
        &target2,
        "default",
        "INSERT INTO seq_empty (tag) VALUES ('post-restart')",
    )
    .await;
    let post_e = exec_sql(&target2, "default", "SELECT MAX(id) FROM seq_empty").await;
    let Datum::Int64(post_eid) = post_e.rows[0][0] else {
        panic!("expected Int64")
    };
    assert!(
        post_eid >= 1001,
        "persisted empty-table AUTO_INCREMENT watermark must survive restart (got {post_eid})"
    );

    target2.shutdown().await;
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_sql_load_preserves_literals_and_releases_table_locks() {
    let (node, work) = start_test_primary(128).await;
    let load = |name: &str, sql: String| {
        let path = work.path().join(name);
        std::fs::write(&path, sql).unwrap();
        let url = node.url();
        tokio::task::spawn_blocking(move || {
            run_cli(
                &[
                    "load",
                    "--url",
                    &url,
                    "--input",
                    path.to_str().unwrap(),
                    "--batch-size",
                    "1",
                ],
                &[],
            )
        })
    };
    let text = "中文 '引号' \" \\ 😀";
    let json = serde_json::to_string(&json!({"label":text})).unwrap();
    let ddl = "CREATE TABLE records(id INT PRIMARY KEY, label TEXT, doc TEXT, raw_data BLOB, INDEX ix_label(label))";
    let dump = format!(
        "{ddl};
        LOCK TABLES `records` WRITE;
        INSERT INTO records VALUES(1,_utf8mb4 X'{}',_utf8mb4 0x{},X'00FF5C');
        INSERT INTO records VALUES(2,_utf8mb4 X'',NULL,X''),(3,NULL,NULL,NULL);
        UNLOCK TABLES;",
        hex::encode(text),
        hex::encode(&json)
    );
    let out = load("backup.sql", dump).await.unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let restored = exec_sql(
        &node,
        "default",
        "SELECT label,doc,raw_data FROM records ORDER BY id",
    )
    .await;
    assert_eq!(
        restored.rows,
        [
            vec![
                Datum::String(text.into()),
                Datum::String(json),
                Datum::Bytes(vec![0, 255, 92].into())
            ],
            vec![
                Datum::String(String::new()),
                Datum::Null,
                Datum::Bytes(Default::default())
            ],
            vec![Datum::Null; 3]
        ]
    );
    assert!(
        exec_sql(&node, "default", "SHOW INDEX FROM records")
            .await
            .rows
            .iter()
            .any(|row| row.iter().any(|v| v.as_str() == Some("ix_label")))
    );

    let failed = load(
        "bad.sql",
        "LOCK TABLES records WRITE;
        INSERT INTO records VALUES (4,_utf8mb4 X'FF',NULL,NULL);
        UNLOCK TABLES;"
            .into(),
    )
    .await
    .unwrap();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("1366"),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    exec_sql(&node, "default", "INSERT INTO records(id) VALUES (4)").await;
    node.shutdown().await;
}
