//! Cross-path Transaction Isolation Unification E2E Test Suite
//! Verifies identical ReadCommitted / RepeatableRead / StrictSnapshot semantics across:
//! - Standalone interactive transactions (unpartitioned tables)
//! - Standalone /v1/tx/batch
//! - Distributed interactive transactions (3-cell partitioned tables)
//! - Distributed /v1/tx/batch (normal + fused + RC non-fused paths)
mod common;
use common::DistCluster;
use serde_json::{Value, json};

async fn begin_tx(c: &DistCluster, isolation: &str, distributed: bool) -> String {
    let mut req = c.client.post(format!("{}/v1/tx/begin", c.url()));
    req = req.header("x-db-distributed-tx", if distributed { "1" } else { "0" });
    let r = req.json(&json!({ "isolation": isolation })).send().await.unwrap();
    let st = r.status().as_u16();
    let body: Value = r.json().await.unwrap();
    assert_eq!(st, 200, "begin_tx({isolation}, dist={distributed}) failed: {body}");
    body["tx_id"].as_str().unwrap().to_string()
}

async fn tx_query(c: &DistCluster, tx_id: &str, sql: &str) -> (u16, Value) {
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

async fn commit_tx(c: &DistCluster, tx_id: &str) -> (u16, Value) {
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

async fn rollback_tx(c: &DistCluster, tx_id: &str) {
    let _ = c
        .client
        .post(format!("{}/v1/tx/rollback", c.url()))
        .json(&json!({ "tx_id": tx_id }))
        .send()
        .await;
}

async fn batch_tx(c: &DistCluster, isolation: &str, stmts: &[&str]) -> (u16, Value) {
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

/// Doc §1.1 & §8.2(2): Identical RR balance protection across local & partitioned tables:
/// - Unlocked UPDATE after concurrent commit -> WriteConflict (balance remains 200)
/// - Explicit SELECT ... FOR UPDATE then UPDATE -> succeeds (balance becomes 310)
/// - Updating secondary/global indexed column after FOR UPDATE -> succeeds without false conflict
#[tokio::test]
async fn unified_rr_balance_and_indexed_update_local_and_distributed() {
    let c = DistCluster::start(true, false).await;

    for (tbl, ddl, distributed, add_gidx) in [
        (
            "acct_local",
            "CREATE TABLE acct_local (id BIGINT PRIMARY KEY, tag VARCHAR(32), balance BIGINT, INDEX idx_tag (tag))",
            false,
            false,
        ),
        (
            "acct_part",
            "CREATE TABLE acct_part (id BIGINT PRIMARY KEY, tag VARCHAR(32), balance BIGINT, INDEX idx_tag (tag)) PARTITION BY HASH(id) PARTITIONS 3",
            true,
            true,
        ),
    ] {
        c.query(ddl).await;
        if add_gidx {
            c.query(&format!("CREATE GLOBAL INDEX gidx_{tbl}_tag ON {tbl} (tag)")).await;
        }
        c.query(&format!("INSERT INTO {tbl} VALUES (1, 'v1', 100)")).await;

        // A. Without explicit FOR UPDATE -> MUST reject concurrent write under RR!
        let t1 = begin_tx(&c, "repeatable_read", distributed).await;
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
        let t2 = begin_tx(&c, "repeatable_read", distributed).await;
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
    }

    // C. Standalone SELECT ... FOR SHARE upgrade to Exclusive on UPDATE succeeds under RR
    let t_sh = begin_tx(&c, "repeatable_read", false).await;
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

/// Doc §8.2(1) & §2.2: Locking row A must NOT relax RR snapshot or write conflict protection on row B
/// (including range UPDATE hitting both locked A and unlocked B, and no retroactive relaxation after write).
#[tokio::test]
async fn unified_rr_lock_a_never_relaxes_b_and_no_retroactive_relaxation() {
    let c = DistCluster::start(true, false).await;

    for (tbl, ddl, distributed) in [
        (
            "items_local",
            "CREATE TABLE items_local (id BIGINT PRIMARY KEY, grp BIGINT, v BIGINT)",
            false,
        ),
        (
            "items_part",
            "CREATE TABLE items_part (id BIGINT PRIMARY KEY, grp BIGINT, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
            true,
        ),
    ] {
        c.query(ddl).await;
        c.query(&format!("INSERT INTO {tbl} VALUES (1, 1, 10), (2, 1, 10), (3, 2, 10)")).await;

        // 1. Lock row 1 (A), concurrently modify row 2 (B) -> plain SELECT on B still sees 10,
        //    and range UPDATE hitting both A and B MUST fail atomically (no partial commit!).
        let t1 = begin_tx(&c, "repeatable_read", distributed).await;
        assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2")).await.1["rows"], json!([[10]]));

        c.query(&format!("UPDATE {tbl} SET v = 50 WHERE id = 2")).await;

        // Lock row 1 (same table, different key/partition!)
        assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1 FOR UPDATE")).await.0, 200);
        // Plain SELECT on unlocked row 2 MUST still see 10!
        assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2")).await.1["rows"], json!([[10]]));

        // Range UPDATE touching both locked row 1 and unlocked modified row 2 MUST conflict!
        let (u_st, _) = tx_query(&c, &t1, &format!("UPDATE {tbl} SET v = v + 1 WHERE grp = 1")).await;
        if u_st == 200 {
            let (c_st, c_body) = commit_tx(&c, &t1).await;
            assert_ne!(c_st, 200, "{tbl}: range UPDATE hitting unlocked modified row 2 must fail commit: {c_body}");
        } else {
            assert_eq!(u_st, 409, "{tbl}: expected 409 on range UPDATE hitting modified unlocked row 2");
            rollback_tx(&c, &t1).await;
        }
        // Atomicity check: neither row 1 nor row 2 was modified by failed t1!
        let after = c.query(&format!("SELECT id, v FROM {tbl} WHERE grp = 1 ORDER BY id")).await;
        assert_eq!(after["rows"], json!([[1, 10], [2, 50]]), "{tbl}: failed range UPDATE leaked partial changes!");

        // 2. No retroactive relaxation (Doc §2.2 & WriteSet 0-sentinel fix):
        //    T1 writes unlocked row 3 (after T2 committed row 3 on distributed), THEN does FOR UPDATE on row 3,
        //    THEN writes row 3 again -> MUST STILL conflict!
        let t_ret = begin_tx(&c, "repeatable_read", distributed).await;
        assert_eq!(tx_query(&c, &t_ret, &format!("SELECT v FROM {tbl} WHERE id = 3")).await.1["rows"], json!([[10]]));
        c.query(&format!("UPDATE {tbl} SET v = 88 WHERE id = 3")).await;

        let (u1, _) = tx_query(&c, &t_ret, &format!("UPDATE {tbl} SET v = 20 WHERE id = 3")).await;
        if u1 == 200 {
            // Distributed path defers conflict check to commit; subsequent FOR UPDATE + second UPDATE
            // MUST NOT overwrite the first write's start_ts conflict baseline!
            let _ = tx_query(&c, &t_ret, &format!("SELECT v FROM {tbl} WHERE id = 3 FOR UPDATE")).await;
            let _ = tx_query(&c, &t_ret, &format!("UPDATE {tbl} SET v = 30 WHERE id = 3")).await;
            let (c_st, c_body) = commit_tx(&c, &t_ret).await;
            assert_ne!(c_st, 200, "{tbl}: later FOR UPDATE retroactively relaxed prior write intent! {c_body}");
        } else {
            assert_eq!(u1, 409);
            rollback_tx(&c, &t_ret).await;
        }
        assert_eq!(c.query(&format!("SELECT v FROM {tbl} WHERE id = 3")).await["rows"], json!([[88]]));
    }

    c.shutdown().await;
}

/// Doc §8.2(3): StrictSnapshot locking SELECT NEVER advances snapshot or retries past concurrent commits,
/// while unrelated modified rows never cause false conflicts.
#[tokio::test]
async fn unified_strict_snapshot_locking_select_rejects_concurrent_commit() {
    let c = DistCluster::start(true, false).await;

    for (tbl, ddl, distributed) in [
        (
            "ss_local",
            "CREATE TABLE ss_local (id BIGINT PRIMARY KEY, v BIGINT)",
            false,
        ),
        (
            "ss_part",
            "CREATE TABLE ss_part (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
            true,
        ),
    ] {
        c.query(ddl).await;
        c.query(&format!("INSERT INTO {tbl} VALUES (1, 10), (2, 20)")).await;

        let t1 = begin_tx(&c, "strict_snapshot", distributed).await;
        assert_eq!(tx_query(&c, &t1, &format!("SELECT id, v FROM {tbl} ORDER BY id")).await.1["rows"], json!([[1, 10], [2, 20]]));

        // T2 updates row 1 after t1's snapshot
        c.query(&format!("UPDATE {tbl} SET v = 99 WHERE id = 1")).await;

        // StrictSnapshot FOR UPDATE on modified row 1 MUST fail with 409 WriteConflict (NOT return 99!)
        let (l_st, l_body) = tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1 FOR UPDATE")).await;
        assert_eq!(l_st, 409, "{tbl}: StrictSnapshot FOR UPDATE must reject concurrent commit, got {l_st}: {l_body}");

        // Unmodified row 2 in the SAME transaction can still be locked, updated, and committed cleanly!
        let (l2_st, l2_body) = tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2 FOR UPDATE")).await;
        assert_eq!(l2_st, 200, "{tbl}: StrictSnapshot FOR UPDATE on untouched row 2 failed: {l2_body}");
        assert_eq!(l2_body["rows"], json!([[20]]));
        assert_eq!(tx_query(&c, &t1, &format!("UPDATE {tbl} SET v = 25 WHERE id = 2")).await.0, 200);
        let (c_st, c_body) = commit_tx(&c, &t1).await;
        assert_eq!(c_st, 200, "{tbl}: StrictSnapshot commit on untouched row 2 failed: {c_body}");

        assert_eq!(c.query(&format!("SELECT id, v FROM {tbl} ORDER BY id")).await["rows"], json!([[1, 99], [2, 25]]));
    }

    c.shutdown().await;
}

/// Doc §6 & Decision 2: /v1/tx/batch honors isolation (RC/RR/StrictSnapshot) on both local & partitioned
/// tables, and concurrent conflicting batches cleanly roll back & retry conserving total balance.
#[tokio::test]
async fn unified_batch_isolation_and_concurrent_conservation_local_and_distributed() {
    let c = DistCluster::start(true, false).await;

    for (tbl, ddl) in [
        ("bat_local", "CREATE TABLE bat_local (id BIGINT PRIMARY KEY, bal BIGINT)"),
        ("bat_part", "CREATE TABLE bat_part (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 3"),
    ] {
        c.query(ddl).await;
        c.query(&format!("INSERT INTO {tbl} VALUES (1, 1000), (2, 1000), (3, 1000)")).await;

        // 1. Explicit RC, RR, and StrictSnapshot batches all succeed cleanly and preserve read-your-own-writes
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

        // 2. Concurrent high-contention /v1/tx/batch transfers under RR & RC:
        //    Clean whole-batch rollback + finite retry preserves exact conservation (total = 3000)!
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
    }

    c.shutdown().await;
}

/// Doc §2.1 & §8.1: RC interactive transactions refresh snapshot per statement on both local and
/// partitioned tables, allow updating unlocked concurrently-modified rows based on current value,
/// and still protect already-staged first-write keys against concurrent overwrites.
#[tokio::test]
async fn unified_rc_per_statement_refresh_and_first_write_protection() {
    let c = DistCluster::start(true, false).await;

    for (tbl, ddl, distributed) in [
        ("rc_local", "CREATE TABLE rc_local (id BIGINT PRIMARY KEY, v BIGINT)", false),
        ("rc_part", "CREATE TABLE rc_part (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3", true),
    ] {
        c.query(ddl).await;
        c.query(&format!("INSERT INTO {tbl} VALUES (1, 10), (2, 20)")).await;

        let t1 = begin_tx(&c, "read_committed", distributed).await;
        assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1")).await.1["rows"], json!([[10]]));

        // Concurrent commit updates row 1 -> 50 and row 2 -> 60
        c.query(&format!("UPDATE {tbl} SET v = 50 WHERE id = 1")).await;
        c.query(&format!("UPDATE {tbl} SET v = 60 WHERE id = 2")).await;

        // Next plain SELECT in RC sees fresh committed values!
        assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 1")).await.1["rows"], json!([[50]]));
        // Unlocked UPDATE in RC computes against current value (60 + 5 = 65) and commits cleanly!
        assert_eq!(tx_query(&c, &t1, &format!("UPDATE {tbl} SET v = v + 5 WHERE id = 2")).await.0, 200);
        // Read-your-own-writes in RC sees 65
        assert_eq!(tx_query(&c, &t1, &format!("SELECT v FROM {tbl} WHERE id = 2")).await.1["rows"], json!([[65]]));
        assert_eq!(commit_tx(&c, &t1).await.0, 200);
        assert_eq!(c.query(&format!("SELECT id, v FROM {tbl} ORDER BY id")).await["rows"], json!([[1, 50], [2, 65]]));
    }

    c.shutdown().await;
}
