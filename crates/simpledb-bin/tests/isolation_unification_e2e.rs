//! Single-Node Transaction Isolation Unification E2E Test Suite
//! Verifies identical ReadCommitted / RepeatableRead / StrictSnapshot semantics across:
//! - Interactive transactions
//! - /v1/tx/batch
mod common;
use common::local_cfg;
use reqwest::Client;
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, TxnConfig};
use simpledb_server::{RunningNode, start_primary_node};
use tempfile::TempDir;

struct StandaloneNode {
    _dir: TempDir,
    node: RunningNode,
    client: Client,
}

impl StandaloneNode {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let node = start_primary_node(
            "127.0.0.1:0".parse().unwrap(),
            "cell-iso",
            local_cfg(dir.path()),
            TxnConfig::default(),
            AuthConfig::default(),
        )
        .await
        .unwrap();
        let client = Client::builder().no_gzip().no_zstd().build().unwrap();
        Self { _dir: dir, node, client }
    }

    fn url(&self) -> String {
        self.node.url()
    }

    async fn query(&self, sql: &str) -> Value {
        let r = self
            .client
            .post(format!("{}/v1/query", self.url()))
            .json(&json!({ "sql": sql }))
            .send()
            .await
            .unwrap();
        let st = r.status().as_u16();
        let body: Value = r.json().await.unwrap();
        assert_eq!(st, 200, "SQL `{sql}` failed ({st}): {body}");
        body
    }

    async fn shutdown(self) {
        self.node.shutdown().await;
    }
}

async fn begin_tx(c: &StandaloneNode, isolation: &str) -> String {
    let r = c
        .client
        .post(format!("{}/v1/tx/begin", c.url()))
        .json(&json!({ "isolation": isolation }))
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    let body: Value = r.json().await.unwrap();
    assert_eq!(st, 200, "begin_tx({isolation}) failed: {body}");
    body["tx_id"].as_str().unwrap().to_string()
}

async fn tx_query(c: &StandaloneNode, tx_id: &str, sql: &str) -> (u16, Value) {
    let r = c
        .client
        .post(format!("{}/v1/query", c.url()))
        .json(&json!({ "sql": sql, "tx_id": tx_id }))
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    let body: Value = r.json().await.unwrap();
    (st, body)
}

async fn commit_tx(c: &StandaloneNode, tx_id: &str) -> (u16, Value) {
    let r = c
        .client
        .post(format!("{}/v1/tx/commit", c.url()))
        .json(&json!({ "tx_id": tx_id }))
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    let body: Value = r.json().await.unwrap();
    (st, body)
}

async fn rollback_tx(c: &StandaloneNode, tx_id: &str) {
    let _ = c
        .client
        .post(format!("{}/v1/tx/rollback", c.url()))
        .json(&json!({ "tx_id": tx_id }))
        .send()
        .await;
}

async fn batch_tx(c: &StandaloneNode, isolation: &str, stmts: &[&str]) -> (u16, Value) {
    let list: Vec<Value> = stmts.iter().map(|s| json!({ "sql": s })).collect();
    let r = c
        .client
        .post(format!("{}/v1/tx/batch", c.url()))
        .json(&json!({ "isolation": isolation, "statements": list }))
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    let body: Value = r.json().await.unwrap();
    (st, body)
}

#[tokio::test]
async fn unified_rr_balance_and_indexed_update_local() {
    let c = StandaloneNode::start().await;
    let tbl = "acct_local";
    c.query("CREATE TABLE acct_local (id BIGINT PRIMARY KEY, tag VARCHAR(32), balance BIGINT, INDEX idx_tag (tag))").await;
    c.query("INSERT INTO acct_local VALUES (1, 'v1', 100)").await;

    // A. Without explicit FOR UPDATE -> MUST reject concurrent write under RR!
    let t1 = begin_tx(&c, "repeatable_read").await;
    let (st, r1) = tx_query(&c, &t1, &format!("SELECT balance FROM {tbl} WHERE id = 1")).await;
    assert_eq!(st, 200);
    assert_eq!(r1["rows"], json!([[100]]));

    // Concurrent T2 updates balance to 200 and commits
    c.query(&format!("UPDATE {tbl} SET balance = 200, tag = 'v2' WHERE id = 1")).await;

    // T1 attempts unlocked UPDATE + COMMIT -> must fail (either at UPDATE or COMMIT) with WriteConflict
    let (u_st, _) = tx_query(&c, &t1, &format!("UPDATE {tbl} SET balance = balance + 10 WHERE id = 1")).await;
    if u_st == 200 {
        let (c_st, c_body) = commit_tx(&c, &t1).await;
        assert_ne!(c_st, 200, "{tbl}: unlocked RR UPDATE must fail on commit, got {c_body}");
    } else {
        assert_eq!(u_st, 409, "{tbl}: expected 409 WriteConflict on unlocked RR UPDATE, got {u_st}");
        rollback_tx(&c, &t1).await;
    }
    let check = c.query(&format!("SELECT balance, tag FROM {tbl} WHERE id = 1")).await;
    assert_eq!(check["rows"], json!([[200, "v2"]]), "{tbl}: balance must stay 200 after rejected RR update");

    // B. With explicit SELECT ... FOR UPDATE -> sees 300 and allows UPDATE (including indexed column!)
    let t2 = begin_tx(&c, "repeatable_read").await;
    let (st, r) = tx_query(&c, &t2, &format!("SELECT balance FROM {tbl} WHERE id = 1")).await;
    assert_eq!(st, 200);
    assert_eq!(r["rows"], json!([[200]]));

    // Concurrent T3 commits balance = 300, tag = 'v3'
    c.query(&format!("UPDATE {tbl} SET balance = 300, tag = 'v3' WHERE id = 1")).await;

    // Plain SELECT in t2 STILL sees 200 (Repeatable Read snapshot!)
    let (st, r_snap) = tx_query(&c, &t2, &format!("SELECT balance FROM {tbl} WHERE id = 1")).await;
    assert_eq!(st, 200);
    assert_eq!(r_snap["rows"], json!([[200]]));

    // Explicit FOR UPDATE confirms 300
    let (st, r_lock) = tx_query(&c, &t2, &format!("SELECT balance FROM {tbl} WHERE id = 1 FOR UPDATE")).await;
    assert_eq!(st, 200, "{tbl}: FOR UPDATE failed: {r_lock}");
    assert_eq!(r_lock["rows"], json!([[300]]));

    // Now UPDATE (mutating both balance AND indexed column `tag`) + COMMIT MUST succeed!
    let (st, u_body) = tx_query(&c, &t2, &format!("UPDATE {tbl} SET balance = balance + 10, tag = 'v4' WHERE id = 1")).await;
    assert_eq!(st, 200, "{tbl}: UPDATE after FOR UPDATE failed: {u_body}");
    let (c_st, c_body) = commit_tx(&c, &t2).await;
    assert_eq!(c_st, 200, "{tbl}: COMMIT after FOR UPDATE + indexed UPDATE failed: {c_body}");

    let check = c.query(&format!("SELECT balance, tag FROM {tbl} WHERE id = 1")).await;
    assert_eq!(check["rows"], json!([[310, "v4"]]));

    // C. Standalone SELECT ... FOR SHARE upgrade to Exclusive on UPDATE succeeds under RR
    let t_sh = begin_tx(&c, "repeatable_read").await;
    c.query("UPDATE acct_local SET balance = 400 WHERE id = 1").await;
    let (st, r_sh) = tx_query(&c, &t_sh, "SELECT balance FROM acct_local WHERE id = 1 FOR SHARE").await;
    assert_eq!(st, 200);
    assert_eq!(r_sh["rows"], json!([[400]]));
    let (st, _) = tx_query(&c, &t_sh, "UPDATE acct_local SET balance = balance + 10 WHERE id = 1").await;
    assert_eq!(st, 200);
    assert_eq!(commit_tx(&c, &t_sh).await.0, 200);
    assert_eq!(c.query("SELECT balance FROM acct_local WHERE id = 1").await["rows"], json!([[410]]));

    c.shutdown().await;
}

#[tokio::test]
async fn unified_rr_lock_a_never_relaxes_b_and_no_retroactive_relaxation() {
    let c = StandaloneNode::start().await;
    let tbl = "items_local";
    c.query("CREATE TABLE items_local (id BIGINT PRIMARY KEY, grp BIGINT, v BIGINT)").await;
    c.query("INSERT INTO items_local VALUES (1, 1, 10), (2, 1, 10), (3, 2, 10)").await;

    let t1 = begin_tx(&c, "repeatable_read").await;
    assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2")).await.1["rows"], json!([[10]]));

    c.query(&format!("UPDATE {tbl} SET v = 50 WHERE id = 2")).await;

    assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1 FOR UPDATE")).await.0, 200);
    assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2")).await.1["rows"], json!([[10]]));

    let (u_st, _) = tx_query(&c, &t1, &format!("UPDATE {tbl} SET v = v + 1 WHERE grp = 1")).await;
    if u_st == 200 {
        let (c_st, c_body) = commit_tx(&c, &t1).await;
        assert_ne!(c_st, 200, "{tbl}: range UPDATE hitting unlocked modified row 2 must fail commit: {c_body}");
    } else {
        assert_eq!(u_st, 409, "{tbl}: expected 409 on range UPDATE hitting modified unlocked row 2");
        rollback_tx(&c, &t1).await;
    }
    let after = c.query(&format!("SELECT id, v FROM {tbl} WHERE grp = 1 ORDER BY id")).await;
    assert_eq!(after["rows"], json!([[1, 10], [2, 50]]), "{tbl}: failed range UPDATE leaked partial changes!");

    let t_ret = begin_tx(&c, "repeatable_read").await;
    assert_eq!(tx_query(&c, &t_ret, &format!("SELECT v FROM {tbl} WHERE id = 3")).await.1["rows"], json!([[10]]));
    c.query(&format!("UPDATE {tbl} SET v = 88 WHERE id = 3")).await;

    let (u1, _) = tx_query(&c, &t_ret, &format!("UPDATE {tbl} SET v = 20 WHERE id = 3")).await;
    if u1 == 200 {
        let _ = tx_query(&c, &t_ret, &format!("SELECT v FROM {tbl} WHERE id = 3 FOR UPDATE")).await;
        let _ = tx_query(&c, &t_ret, &format!("UPDATE {tbl} SET v = 30 WHERE id = 3")).await;
        let (c_st, c_body) = commit_tx(&c, &t_ret).await;
        assert_ne!(c_st, 200, "{tbl}: later FOR UPDATE retroactively relaxed prior write intent! {c_body}");
    } else {
        assert_eq!(u1, 409);
        rollback_tx(&c, &t_ret).await;
    }
    assert_eq!(c.query(&format!("SELECT v FROM {tbl} WHERE id = 3")).await["rows"], json!([[88]]));

    c.shutdown().await;
}

#[tokio::test]
async fn unified_strict_snapshot_locking_select_rejects_concurrent_commit() {
    let c = StandaloneNode::start().await;
    let tbl = "ss_local";
    c.query("CREATE TABLE ss_local (id BIGINT PRIMARY KEY, v BIGINT)").await;
    c.query("INSERT INTO ss_local VALUES (1, 10), (2, 20)").await;

    let t1 = begin_tx(&c, "strict_snapshot").await;
    assert_eq!(tx_query(&c, &t1, &format!("SELECT id, v FROM {tbl} ORDER BY id")).await.1["rows"], json!([[1, 10], [2, 20]]));

    c.query(&format!("UPDATE {tbl} SET v = 99 WHERE id = 1")).await;

    let (l_st, l_body) = tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1 FOR UPDATE")).await;
    assert_eq!(l_st, 409, "{tbl}: StrictSnapshot FOR UPDATE must reject concurrent commit, got {l_st}: {l_body}");

    let (l2_st, l2_body) = tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2 FOR UPDATE")).await;
    assert_eq!(l2_st, 200, "{tbl}: StrictSnapshot FOR UPDATE on untouched row 2 failed: {l2_body}");
    assert_eq!(l2_body["rows"], json!([[20]]));
    assert_eq!(tx_query(&c, &t1, &format!("UPDATE {tbl} SET v = 25 WHERE id = 2")).await.0, 200);
    let (c_st, c_body) = commit_tx(&c, &t1).await;
    assert_eq!(c_st, 200, "{tbl}: StrictSnapshot commit on untouched row 2 failed: {c_body}");

    assert_eq!(c.query(&format!("SELECT id, v FROM {tbl} ORDER BY id")).await["rows"], json!([[1, 99], [2, 25]]));
    c.shutdown().await;
}

#[tokio::test]
async fn unified_batch_isolation_and_concurrent_conservation_local() {
    let c = StandaloneNode::start().await;
    let tbl = "bat_local";
    c.query("CREATE TABLE bat_local (id BIGINT PRIMARY KEY, bal BIGINT)").await;
    c.query("INSERT INTO bat_local VALUES (1, 1000), (2, 1000), (3, 1000)").await;

    for iso in ["read_committed", "repeatable_read", "strict_snapshot"] {
        let (st, body) = batch_tx(
            &c,
            iso,
            &[
                &format!("UPDATE {tbl} SET bal = bal - 10 WHERE id = 1"),
                &format!("UPDATE {tbl} SET bal = bal + 10 WHERE id = 2"),
                &format!("UPDATE {tbl} SET bal = bal + 5 WHERE id = 1"),
                &format!("UPDATE {tbl} SET bal = bal - 5 WHERE id = 2"),
            ],
        )
        .await;
        assert_eq!(st, 200, "{tbl} batch ({iso}) failed: {body}");
    }
    assert_eq!(
        c.query(&format!("SELECT id, bal FROM {tbl} ORDER BY id")).await["rows"],
        json!([[1, 985], [2, 1015], [3, 1000]])
    );

    let mut futs = Vec::new();
    for w in 0..12usize {
        let url = c.url();
        let cli = c.client.clone();
        let tbl_s = tbl.to_string();
        let iso = if w % 3 == 0 {
            "read_committed"
        } else if w % 3 == 1 {
            "repeatable_read"
        } else {
            "strict_snapshot"
        };
        futs.push(tokio::spawn(async move {
            let from = (w % 3) + 1;
            let to = ((w + 1) % 3) + 1;
            let resp = cli
                .post(format!("{url}/v1/tx/batch"))
                .json(&json!({
                    "isolation": iso,
                    "statements": [
                        { "sql": format!("UPDATE {tbl_s} SET bal = bal - 7 WHERE id = {from}") },
                        { "sql": format!("UPDATE {tbl_s} SET bal = bal + 7 WHERE id = {to}") },
                    ]
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200, "concurrent {tbl_s} ({iso}) batch failed: {}", resp.text().await.unwrap());
        }));
    }
    for f in futs {
        f.await.unwrap();
    }
    let sum = c.query(&format!("SELECT SUM(bal) FROM {tbl}")).await;
    assert_eq!(sum["rows"][0][0].as_i64().or_else(|| sum["rows"][0][0].as_str().and_then(|s| s.parse().ok())), Some(3000));
    c.shutdown().await;
}

#[tokio::test]
async fn unified_rc_per_statement_refresh_and_first_write_protection() {
    let c = StandaloneNode::start().await;
    let tbl = "rc_local";
    c.query("CREATE TABLE rc_local (id BIGINT PRIMARY KEY, v BIGINT)").await;
    c.query("INSERT INTO rc_local VALUES (1, 10), (2, 20)").await;

    let t1 = begin_tx(&c, "read_committed").await;
    assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1")).await.1["rows"], json!([[10]]));

    c.query(&format!("UPDATE {tbl} SET v = 50 WHERE id = 1")).await;
    c.query(&format!("UPDATE {tbl} SET v = 60 WHERE id = 2")).await;

    assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1")).await.1["rows"], json!([[50]]));
    assert_eq!(tx_query(&c, &t1, &format!("UPDATE {tbl} SET v = v + 5 WHERE id = 2")).await.0, 200);
    assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2")).await.1["rows"], json!([[65]]));
    assert_eq!(commit_tx(&c, &t1).await.0, 200);
    assert_eq!(c.query(&format!("SELECT id, v FROM {tbl} ORDER BY id")).await["rows"], json!([[1, 50], [2, 65]]));

    c.shutdown().await;
}
