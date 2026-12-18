use super::*;
use simpledb_common::config::{CoordinatorConfig, EtcdConfig};
use simpledb_storage::StorageEngine;
async fn post(url: &str, path: &str, body: Value) -> (u16, Value) {
    let resp = Client::new().post(format!("{url}{path}")).json(&body).send().await.unwrap(); (resp.status().as_u16(), resp.json().await.unwrap())
}
async fn begin(c: &ThreeCellCluster) -> Value {
    let b: Value = c.post("/v1/tx/begin", &json!({})).await.json().await.unwrap(); assert!(b["tx_id"].is_string(), "{b}"); b["tx_id"].clone()
}
async fn tx(c: &ThreeCellCluster, id: &Value, sql: &str) -> (u16, Value) { post(&c.url(), "/v1/query", json!({"tx_id":id,"sql":sql})).await }
async fn finish(c: &ThreeCellCluster, id: &Value, op: &str) -> u16 { c.post(&format!("/v1/tx/{op}"), &json!({"tx_id":id})).await.status().as_u16() }
async fn router(p: &RunningNode, coord: Option<CoordinatorConfig>) -> RunningRouter {
    start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(), p.url(), vec![], RouterOptions {
            default_cell_id: Some("cell-1".into()), distributed: Some(DistributedConfig { enabled: true,..Default::default() }),
            ha_coordinator: coord,..Default::default()
        },
    ).await.unwrap()
}
async fn peer_router(c: &ThreeCellCluster) -> RunningRouter {
    let next = router(&c.primaries[0], None).await; for i in 2..=3 { next.state.directory.upsert_cell(format!("cell-{i}"), c.primaries[i - 1].url(), vec![]); }
    next
}
async fn restart(c: &mut ThreeCellCluster) { let next = peer_router(c).await; std::mem::replace(&mut c.router, next).shutdown().await; }

#[tokio::test]
async fn restarted_router_waits_for_all_batch_routes_before_prewrite() {
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE in_flight(id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO in_flight VALUES (1,100),(2,100)").await; let r = router(&c.primaries[0], None).await; r.state
        .directory.upsert_cell("cell-2".into(), c.primaries[1].url(), vec![]);
    c.query("SELECT * FROM in_flight").await; let before = c.primaries[1].state.primary_storage().unwrap().visible_lsn();
    let batch = json!({"statements":[{"sql":"UPDATE in_flight SET v=v-10 WHERE id=1"}, {"sql":"UPDATE in_flight SET v=v+10 WHERE id=2"}]});
    let (status, err) = post(&r.url(), "/v1/tx/batch", batch.clone()).await; assert_eq!(status, 503, "{err}"); assert_eq!(err["error"]["retryable"], true);
    assert_eq!(c.primaries[1].state.primary_storage().unwrap().visible_lsn(), before, "an incomplete route set must not prewrite the first account"); r.state
        .directory.upsert_cell("cell-3".into(), c.primaries[2].url(), vec![]);
    let (status, res) = post(&r.url(), "/v1/tx/batch", batch).await; assert_eq!(status, 200, "{res}");
    assert_eq!(c.query("SELECT id,v FROM in_flight ORDER BY id").await["rows"], json!([[1, 90], [2, 110]])); r.shutdown().await; c.shutdown().await;
}

#[tokio::test]
async fn restart_preserves_identity_and_contents() {
    let mut c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE old_logs (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO old_logs VALUES (1,42)").await; restart(&mut c).await;
    c.query("CREATE TABLE new_logs (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    assert_eq!(c.query("SELECT * FROM new_logs").await["rows"], json!([])); assert_eq!(c.query("SELECT * FROM old_logs").await["rows"], json!([[1, 42]]));
    c.shutdown().await;
}
#[tokio::test]
async fn gc_scan_cannot_erase_a_late_async_delete_before_secondary_recovery() {
    use simpledb_server::dist_control::Control;
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE pending_gc(id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO pending_gc VALUES(1,10)").await; c.query("INSERT INTO pending_gc VALUES(2,20)").await;
    let d = c.router.state.dist.as_ref().unwrap(); let m = d.catalog.get_cached("default", "default", "pending_gc").unwrap();
    let target = simpledb_router::dist_txn::meta_target(&m); let pk = |id| encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)]));
    let boot = &d.tso.bootstrap; let prior = d.tso.allocate().await.unwrap().as_u64();
    assert_eq!(boot.number(Control::Gc(prior)).await.unwrap(), prior); let request = boot.enter(None, false).await.unwrap();
    let sts = d.tso.allocate().await.unwrap().as_u64();
    // The transaction predates the GC candidate, but neither Cell has
    // received its prewrite at the time the inventory is taken.
    let candidate = sts + (1000 << 18); d.tso.try_advance_at_least(candidate).await.unwrap();
    let limit = boot.number(Control::GcLimit(candidate)).await.unwrap(); for cid in ["cell-2", "cell-3"] {
        let inventory = d.rpc_cell(cid, &DistRpcReq::InspectLocks).await.unwrap(); assert!(matches!(inventory, DistRpcResp::Locks(None, _)));
    }
    let mut cts = 0; for (cid, sql, secondaries) in [
        ("cell-2", "DELETE FROM pending_gc WHERE id=1", vec![(2, pk(2))]), ("cell-3", "UPDATE pending_gc SET v=v+10 WHERE id=2", vec![]),
    ] {
        let req = DistRpcReq::ExecPrewrite(ExecPrewriteReq {
            target: target.clone(), expected_epoch: m.partition_epoch, start_ts: sts, primary_key: pk(1),
            primary_partition: 1, ttl_ms: 30, use_async_commit: true, secondaries,
            min_commit_ts: sts + 1, is_1pc: false, op: DistWriteOp::SqlStatements(vec![(sql.into(), vec![])]),
        }); let DistRpcResp::Prewritten(ts, _, affected, _) = d.rpc_cell(cid, &req).await.unwrap() else { panic!("expected prewrite") }; assert_eq!(affected, [1]);
        cts = cts.max(ts);
    }
    d.tso.try_advance_at_least(cts.max(candidate)).await.unwrap(); d.rpc_cell("cell-2", &DistRpcReq::Commit2pc(target, sts, cts, vec![pk(1)], true)).await.unwrap();
    // Only the primary got phase two. The coordinator is gone and the delayed
    // GC publication may now race the secondary's next read.
    request.release().await; let floor = boot.number(Control::Gc(limit)).await.unwrap();
    let store = c.primaries[1].state.primary_storage().unwrap(); store.set_global_gc_safepoint(floor);
    store.compact_now(u64::MAX).await.unwrap(); tokio::time::sleep(Duration::from_millis(50)).await; assert_eq!(
        c.query("SELECT id,v FROM pending_gc ORDER BY id").await["rows"], json!([[2, 30]]), "compaction lost async decision: sts={sts}, cts={cts}, floor={floor}"
    ); assert!(floor < sts);
    // The protection ends once both participants have reached a final state.
    let next = d.tso.allocate().await.unwrap().as_u64(); let limit = boot.number(Control::GcLimit(next)).await.unwrap(); for cid in ["cell-2", "cell-3"] {
        let inventory = d.rpc_cell(cid, &DistRpcReq::InspectLocks).await.unwrap(); assert!(matches!(inventory, DistRpcResp::Locks(None, _)));
    }
    assert_eq!(boot.number(Control::Gc(limit)).await.unwrap(), next); c.shutdown().await;
}

#[tokio::test]
async fn one_snapshot_can_resolve_many_independent_committed_secondaries() {
    let c = ThreeCellCluster::start(false, false).await; c.query("CREATE TABLE hot_scan(id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3").await;
    let values = (0..12).flat_map(|i| [3 * i, 3 * i + 1]).chain([2]).map(|id| format!("({id})")).collect::<Vec<_>>().join(",");
    c.query(&format!("INSERT INTO hot_scan VALUES {values}")).await; let d = c.router.state.dist.as_ref().unwrap(); let meta = d
        .catalog.get_cached("default", "default", "hot_scan").unwrap();
    let target = simpledb_router::dist_txn::meta_target(&meta); let pk = |id| encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)])); for i in 0..12 {
        // Lose phase two on the same Cell for twelve *different* transactions.
        let mut commit = 0; let ts = d.tso.allocate().await.unwrap().as_u64(); for (cid, key) in [("cell-1", pk(3 * i)), ("cell-2", pk(3 * i + 1))] {
            let req = DistRpcReq::ExecPrewrite(ExecPrewriteReq {
                target: target.clone(), expected_epoch: meta.partition_epoch, start_ts: ts, primary_key: pk(3 * i),
                primary_partition: 0, ttl_ms: 30_000, use_async_commit: false, secondaries: vec![],
                min_commit_ts: ts + 1, is_1pc: false, op: DistWriteOp::RawMutations(vec![PercolatorMutation { logical_key: key, kind: MutationKind::Delete }]),
            }); let DistRpcResp::Prewritten(min, ..) = d.rpc_cell(cid, &req).await.unwrap() else { panic!("expected prewrite"); }; commit = commit.max(min);
        }
        d.tso.try_advance_at_least(commit).await.unwrap(); d.rpc_cell("cell-1", &DistRpcReq::Commit2pc(target.clone(), ts, commit, vec![pk(3 * i)], true))
        .await.unwrap();
    }
    let (status, rows) = c.query_raw("SELECT id FROM hot_scan ORDER BY id").await; assert_eq!(status, 200, "{rows}");
    assert_eq!(rows["rows"], json!([[2]])); assert!(matches!(d.rpc_cell("cell-2", &DistRpcReq::InspectLocks).await.unwrap(), DistRpcResp::Locks(None, _)));
    c.shutdown().await;
}

#[tokio::test]
async fn cross_table_commit_survives_missing_second_phase() {
    read_committed_secondary("SELECT bal FROM acct_b WHERE id=2").await;
}

#[tokio::test]
async fn cell_task_resolves_committed_secondary_on_single_local_input() {
    // The first join supplies a small build side. Only acct_b is read by the
    // probe task, which identifies its pending secondary lock as input zero.
    read_committed_secondary(
        "SELECT b.bal FROM acct_a a JOIN acct_a x ON a.id=x.id JOIN acct_b b ON b.id=x.id+1",
    ).await;
}

async fn read_committed_secondary(read_sql: &str) {
    let c = ThreeCellCluster::start(false, false).await; let dist = c.router.state.dist.as_ref().unwrap().clone(); for (t, k) in [("acct_a", 1), ("acct_b", 2)] {
        c.query(&format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 3")).await;
        c.query(&format!("INSERT INTO {t} VALUES ({k},100)")).await;
    }
    let locate = |t: &str, k: i64| {
        let m = dist.catalog.get_cached("default", "default", t).unwrap(); let spec = m.schema.partition.as_ref().unwrap();
        let pid = spec.route_values(&[Datum::Int64(k)]).unwrap(); let cid = spec.placement_for(pid).unwrap().cell_id.clone();
        (simpledb_router::dist_txn::meta_target(&m), pid, cid, encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(k)])))
    }; let (ta, p1, ca, ka) = locate("acct_a", 1); let (tb, _, cb, kb) = locate("acct_b", 2); let sts = dist.tso.allocate().await.unwrap().as_u64();
    let mut min_ts = sts + 1; for (target, cell, sql, expected) in [
        (ta.clone(), ca.clone(), "UPDATE acct_a SET bal=90 WHERE id=1", ka.clone()), (tb.clone(), cb.clone(), "UPDATE acct_b SET bal=110 WHERE id=2", kb.clone()),
    ] {
        let r = dist.rpc_cell(
                &cell, &DistRpcReq::ExecPrewrite(ExecPrewriteReq {
                    primary_key: if target.table == ta.table { ka.clone() } else { simpledb_router::dist_txn::primary_reference(&ta, &ca, &ka).unwrap() }, target,
                    expected_epoch: 1, start_ts: sts, primary_partition: p1, ttl_ms: 3000,
                    use_async_commit: false, secondaries: vec![], min_commit_ts: sts + 1, is_1pc: false, op: DistWriteOp::SqlStatements(vec![(sql.into(), vec![])]),
                }),
            ).await.unwrap();
        let DistRpcResp::Prewritten(ts, _, aff, ks) = r else { panic!("no lock") }; assert_eq!(aff, vec![1]);
        assert_eq!(ks, vec![expected]); min_ts = min_ts.max(ts);
    }
    let cts = dist.tso.allocate().await.unwrap().as_u64().max(min_ts);
    // A newer reader of the secondary must wait for the primary decision.
    // Probing it must not invalidate the coordinator's chosen commit time.
    let m = dist.catalog.get_cached("default", "default", "acct_b").unwrap(); let locator = simpledb_router::dist_txn::primary_reference(&ta, &ca, &ka).unwrap();
    dist.resolve_encountered_lock(&m, &hex::encode(locator), p1, sts, cts + 1, Some(&cb)).await.unwrap();
    dist.rpc_cell(&ca, &DistRpcReq::Commit2pc(ta, sts, cts, vec![ka], true)).await.unwrap();
    assert_eq!(c.query(read_sql).await["rows"], json!([[110]]));
    assert_eq!(c.query("SELECT bal FROM acct_a WHERE id=1").await["rows"], json!([[90]])); dist.rpc_cell(&cb, &DistRpcReq::Commit2pc(tb, sts, cts, vec![kb], true))
        .await.unwrap();
    c.shutdown().await;
}
// A and B have identical primary-key bytes. Only A owns the primary lock.
// An expired secondary on B must follow A, even while another operation
// encounters A's lock in a request spanning both tables.
async fn same_key_in_two_tables(join: bool) {
    let c = ThreeCellCluster::start(false, false).await; let d = c.router.state.dist.as_ref().unwrap(); for table in ["aa", "bb"] {
        c.query(&format!("CREATE TABLE {table}(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3 PARTITION GROUP 'ledger'")).await;
        c.query(&format!("INSERT INTO {table} VALUES (1,100),(2,100)")).await;
    }
    let other = begin(&c).await; if !join { for table in ["aa", "bb"] { assert_eq!(tx(&c, &other, &format!("UPDATE {table} SET v=0 WHERE id=1")).await.0,200); } }
    let locate = |name: &str, id:i64| {
        let m = d.catalog.get_cached("default","default",name).unwrap(); let spec = m.schema.partition.as_ref().unwrap();
        let pid = spec.route_values(&[Datum::Int64(id)]).unwrap();
        (simpledb_router::dist_txn::meta_target(&m), pid, spec.placement_for(pid).unwrap().cell_id.clone(),
        encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(id)])))
    }; let (ta,pid,cell,pk) = locate("aa",1); assert_eq!(cell,locate("bb",1).2); assert_ne!(cell,locate("bb",2).2);
    let sts = d.tso.allocate().await.unwrap().as_u64(); let ptr = simpledb_router::dist_txn::primary_reference(&ta,&cell,&pk).unwrap();
    for (table,id,v) in [("aa",1,70),("bb",1,110),("bb",2,120)] {
        let (target,_,cid,key)=locate(table,id); let req=DistRpcReq::ExecPrewrite(ExecPrewriteReq{
            target,expected_epoch:1,start_ts:sts,primary_partition:pid, primary_key:if table=="aa"{pk.clone()}else{ptr.clone()},
            ttl_ms:if table=="aa"{60_000}else{10},use_async_commit:false,secondaries:vec![], min_commit_ts:sts+1,is_1pc:false,
            op:DistWriteOp::SqlStatements(vec![(format!("UPDATE {table} SET v={v} WHERE id={id}"),vec![])]),
        }); assert!(matches!(d.rpc_cell(&cid,&req).await.unwrap(),DistRpcResp::Prewritten(_,_,_,ks) if ks==[key]));
    }
    tokio::time::sleep(Duration::from_millis(25)).await; if join {
        let (code,result)=c.query_raw("SELECT a.v,b.v FROM aa a JOIN bb b ON a.id=b.id ORDER BY a.id").await; assert!(matches!(code,200|408|409),"{result}");
        assert_eq!(finish(&c,&other,"rollback").await,200);
    } else { assert!(matches!(finish(&c,&other,"commit").await,408|409)); }
    let cts=d.tso.allocate().await.unwrap().as_u64(); d.rpc_cell(&cell,&DistRpcReq::Commit2pc(ta,sts,cts,vec![pk],true)).await.unwrap();
    // Leave both B locks to ordinary read recovery.
    assert_eq!(c.query("SELECT v FROM aa ORDER BY id").await["rows"],json!([[70],[100]]));
    assert_eq!(c.query("SELECT v FROM bb ORDER BY id").await["rows"],json!([[110],[120]])); c.shutdown().await;
}

#[tokio::test]
async fn local_batch_resolves_only_the_blocking_table() { same_key_in_two_tables(false).await; }

#[tokio::test]
async fn colocated_join_resolves_only_the_blocking_table() { same_key_in_two_tables(true).await; }

#[tokio::test]
async fn split_fences_pending_insert() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE ev (id BIGINT PRIMARY KEY, amt BIGINT NOT NULL) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (1000), PARTITION p1 VALUES LESS THAN MAXVALUE)").await;
    c.query("INSERT INTO ev VALUES (1,1),(501,501)").await; let id = begin(&c).await; assert_eq!(tx(&c, &id, "INSERT INTO ev VALUES (700,700)").await.0, 200);
    c.query("ALTER TABLE ev SPLIT PARTITION p0 AT (500) INTO (PARTITION p0_a, PARTITION p0_b ON CELL 'cell-3')").await;
    assert_eq!(finish(&c, &id, "commit").await, 409); c.query("INSERT INTO ev VALUES (700,700)").await;
    assert_eq!(c.query("SELECT * FROM ev WHERE id=700").await["rows"], json!([[700, 700]]));
    assert_eq!(c.query("SELECT COUNT(*) FROM ev").await["rows"], json!([[3]])); c.shutdown().await;
}
#[tokio::test]
async fn unique_ddl_and_failed_statement_do_not_leak_base_rows() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE usr (id BIGINT PRIMARY KEY, email VARCHAR(32) NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO usr VALUES (1,'a')").await; let id = begin(&c).await;
    assert_eq!(tx(&c, &id, "INSERT INTO usr VALUES (2,'b')").await.0, 200); c.query("CREATE GLOBAL UNIQUE INDEX em ON usr (email)").await;
    assert_eq!(finish(&c, &id, "commit").await, 409); let id = begin(&c).await;
    assert_eq!(tx(&c, &id, "INSERT INTO usr VALUES (3,'c')").await.0, 200); assert_eq!(tx(&c, &id, "INSERT INTO usr VALUES (4,'a')").await.0, 409);
    assert_eq!(finish(&c, &id, "commit").await, 200); assert_eq!(c.query("INSERT IGNORE INTO usr VALUES (1,'b')").await["rows_affected"], 0);
    c.query("INSERT INTO usr VALUES (2,'b')").await; assert_eq!(c.query("INSERT IGNORE INTO usr VALUES (4,'a'),(5,'d')").await["rows_affected"], 1);
    assert_eq!(c.query("SELECT * FROM usr ORDER BY id").await["rows"], json!([[1, "a"], [2, "b"], [3, "c"], [5, "d"]])); c.shutdown().await;
}
#[tokio::test]
async fn partition_local_unique_on_insert_update_and_delete() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE us (area BIGINT NOT NULL,id BIGINT NOT NULL,v BIGINT, PRIMARY KEY(area,id), UNIQUE KEY uk (area,v)) PARTITION BY HASH(area) PARTITIONS 3").await;
    c.query("INSERT INTO us VALUES (1,1,77),(1,2,88),(1,4,NULL),(1,5,NULL)").await;
    assert_eq!(c.query_raw("INSERT INTO us VALUES (1,3,77)").await.0, 409); assert_eq!(c.query_raw("UPDATE us SET v=77 WHERE area=1 AND id=2").await.0, 409);
    c.query("DELETE FROM us WHERE area=1 AND id=1").await; c.query("UPDATE us SET v=77 WHERE area=1 AND id=2").await;
    assert_eq!(c.query("SELECT id FROM us WHERE v=77").await["rows"], json!([[2]])); c.shutdown().await;
}
#[tokio::test]
async fn transactions_see_their_writes_in_all_read_plans() {
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE wal (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; c.query("INSERT INTO wal VALUES (1,100),(2,100)").await; let id = begin(&c).await;
    for sql in ["UPDATE wal SET bal=150 WHERE id=1", "DELETE FROM wal WHERE id=2", "INSERT INTO wal VALUES (3,120)"] { assert_eq!(tx(&c, &id, sql).await.0, 200); }
    for (sql, rows) in [
        ("SELECT id,bal FROM wal ORDER BY id", json!([[1, 150], [3, 120]])), ("SELECT COUNT(*),SUM(bal) FROM wal", json!([[2, 270]])),
        ("SELECT a.id,b.bal FROM wal a JOIN wal b ON a.id=b.id ORDER BY a.id", json!([[1, 150], [3, 120]])),
        ("SELECT COUNT(*),SUM(b.bal) FROM wal a JOIN wal b ON a.id=b.id", json!([[2, 270]])),
    ] { assert_eq!(tx(&c, &id, sql).await.1["rows"], rows, "{sql}"); }
    assert_eq!(finish(&c, &id, "rollback").await, 200); assert_eq!(c.query("SELECT SUM(bal) FROM wal").await["rows"], json!([[200]])); c.shutdown().await;
}
#[tokio::test]
async fn mixed_tx_is_rejected_and_sdk_keeps_watermarks_separate() {
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE reg (id BIGINT PRIMARY KEY,n BIGINT)").await;
    c.query("INSERT INTO reg VALUES (1,55)").await; let local = begin(&c).await;
    c.query("CREATE TABLE arr (id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO arr VALUES (1,1)").await; assert_ne!(tx(&c, &local, "UPDATE arr SET n=123 WHERE id=1").await.0, 200);
    assert_eq!(finish(&c, &local, "rollback").await, 200); let global = begin(&c).await;
    assert_eq!(tx(&c, &global, "SELECT n FROM arr WHERE id=1").await.0, 200); assert_eq!(tx(&c, &global, "SELECT n FROM reg WHERE id=1").await.0, 400);
    assert_eq!(finish(&c, &global, "rollback").await, 200); let sdk = simpledb_sdk::SimpleDbClient::builder(c.url()).build().unwrap();
    for (name, val) in [("reg", 55), ("arr", 1), ("reg", 55)] {
        let r = sdk.query(&format!("SELECT n FROM {name} WHERE id=1"), vec![]).await.unwrap(); assert_eq!(r.rows, vec![vec![Datum::Int64(val)]]);
    }
    assert!(sdk.last_lsn() > 0 && sdk.last_lsn() < sdk.last_global_ts());
    assert_ne!(c.post("/v1/query", &json!({"sql":"SELECT * FROM arr","min_lsn":900000000000000000u64})).await.status(), 200); c.shutdown().await;
}
#[tokio::test]
async fn retries_survive_router_restart() {
    let mut c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE wallet (id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; c.query("INSERT INTO wallet VALUES (1,100),(2,100)").await;
    let runtime = c.router.state.dist.as_ref().unwrap().clone(); let one_pc = || { runtime.tx_1pc_total.load(std::sync::atomic::Ordering::Relaxed) };
    let before = one_pc(); for (path, key, body, field) in [
        ("/v1/query", "inc", json!({"sql":"UPDATE wallet SET n=n+1 WHERE id=1"}), "lsn"),
        ("/v1/tx/batch", "move", json!({"statements":[{"sql":"UPDATE wallet SET n=n+1 WHERE id=1"},{"sql":"UPDATE wallet SET n=n-1 WHERE id=2"}]}), "commit_lsn"),
    ] {
        let mut prev = None; for _ in 0..2 {
            let r = c.client.post(format!("{}{path}", c.url())).header("Idempotency-Key", key).json(&body).send().await.unwrap();
            let status = r.status(); let b: Value = r.json().await.unwrap(); assert_eq!(status, 200, "{b}"); if let Some(p) = prev { assert_eq!(b[field], p); }
            prev = Some(b[field].clone()); restart(&mut c).await;
        }
    }
    assert_eq!(one_pc() - before, 1, "non-default single-Cell update must stay local"); assert_eq!(
        c.client.post(format!("{}/v1/query", c.url())).header("Idempotency-Key", "inc").json(&json!({"sql":"UPDATE wallet SET n=n+2 WHERE id=2"}))
            .send().await.unwrap().status(),
        409
    ); assert_eq!(c.query("SELECT * FROM wallet ORDER BY id").await["rows"], json!([[1, 102], [2, 99]])); c.shutdown().await;
}
#[tokio::test]
async fn hot_batches_replay_the_original_commit_across_routers() {
    async fn receipt(r: Response) -> (u64, bool) {
        let status = r.status(); let replayed = r.headers().get("x-idempotency-replayed").is_some_and(|v| v == "true");
        let ts = r.headers().get("x-db-global-ts").and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
        let body: Value = r.json().await.unwrap(); assert_eq!(status, 200, "{body}"); let commit = body["commit_lsn"].as_u64().unwrap(); assert!(commit > 0);
        assert_eq!(ts, Some(commit)); let results = body["results"].as_array().unwrap();
        assert_eq!(results.len(), 2); for row in results { assert_eq!(row["lsn"], commit); assert_eq!(row["rows_affected"], 1); }
        (commit, replayed)
    }
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE hot_bank(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; c.query("INSERT INTO hot_bank VALUES(1,100),(2,0),(3,0)").await; let other = peer_router(&c).await; let sql = "SELECT id,v FROM hot_bank ORDER BY id";
    assert_eq!(run(&other, sql).await["rows"], json!([[1, 100], [2, 0], [3, 0]]));
    let send = |url: String, key: &str, body: &Value| { c.client.post(format!("{url}/v1/tx/batch")).header("Idempotency-Key", key).json(body).send() };
    // All transfers debit the same row. Alternate the statement order and
    // race both copies of every key across Routers without client retries.
    let debit_first = json!({"statements":[{"sql":"UPDATE hot_bank SET v=v-7 WHERE id=1"}, {"sql":"UPDATE hot_bank SET v=v+7 WHERE id=2"}]});
    let credit_first = json!({"statements":[{"sql":"UPDATE hot_bank SET v=v+13 WHERE id=3"}, {"sql":"UPDATE hot_bank SET v=v-13 WHERE id=1"}]});
    let mut requests = tokio::task::JoinSet::new();
    for i in 0..8 {
        let body = if i % 2 == 0 { &debit_first } else { &credit_first };
        let key = format!("move-{i}");
        let (a, b) = (send(c.url(), &key, body), send(other.url(), &key, body));
        requests.spawn(async move {
            let (left, right) = tokio::join!(a, b);
            let (ts, replayed) = receipt(left.unwrap()).await;
            assert_eq!(receipt(right.unwrap()).await, (ts, !replayed));
            (i, ts)
        });
    }
    while let Some(result) = requests.join_next().await {
        let (i, ts) = result.unwrap();
        let body = if i % 2 == 0 { &debit_first } else { &credit_first };
        assert_eq!(receipt(send(other.url(), &format!("move-{i}"), body).await.unwrap()).await, (ts, true));
    }
    assert_eq!(send(c.url(), "move-0", &credit_first).await.unwrap().status(), 409);
    for r in [&c.router, &other] { assert_eq!(run(r, sql).await["rows"], json!([[1, 20], [2, 28], [3, 52]])); }
    other.shutdown().await; c.shutdown().await;
}

#[tokio::test]
async fn conflicting_first_use_of_a_key_on_different_routers_has_one_winner() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE decision_race(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO decision_race VALUES(1,0),(2,0)").await; let other = peer_router(&c).await; let update = |url: String, id: usize| {
        c.client.post(format!("{url}/v1/query"))
            .header("Idempotency-Key", "first-assignment").json(&json!({"sql":format!("UPDATE decision_race SET v=v+1 WHERE id={id}")})).send()
    }; let (x, y) = tokio::join!(update(c.url(), 1), update(other.url(), 2));
    let (x, y) = (x.unwrap(), y.unwrap()); assert_ne!(x.status().is_success(), y.status().is_success(), "{x:?} {y:?}");
    let (winner, loser) = if x.status().is_success() { (1, 2) } else { (2, 1) }; let replay = update(other.url(), winner).await.unwrap();
    assert_eq!(replay.status(), 200); assert_eq!(replay.headers()["x-idempotency-replayed"], "true");
    assert_eq!(update(c.url(), loser).await.unwrap().status(), 409); assert_eq!(c.query("SELECT id FROM decision_race WHERE v=1").await["rows"], json!([[winner]]));
    assert_eq!(c.query("SELECT SUM(v) FROM decision_race").await["rows"], json!([[1]])); other.shutdown().await; c.shutdown().await;
}

#[tokio::test]
async fn local_statements_bypass_distributed_ddl_and_refresh_on_remote_publish() {
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE local_state (id BIGINT PRIMARY KEY)").await;
    let d = c.router.state.dist.as_ref().unwrap(); let exclusive = d.tso.bootstrap.enter(None, true).await.unwrap();
    c.query("INSERT INTO local_state VALUES(5)").await; assert_eq!(c.query("SELECT id FROM local_state").await["rows"], json!([[5]]));
    exclusive.release().await; let other = router(&c.primaries[0], None).await;
    for i in 2..=3 { other.state.directory.upsert_cell(format!("cell-{i}"), c.primaries[i - 1].url(), vec![]); }
    run(&other, "CREATE TABLE remote_table (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3").await;
    run(&other, "INSERT INTO remote_table VALUES(1)").await; assert_eq!(c.query("SELECT * FROM remote_table").await["rows"], json!([[1]]));
    other.shutdown().await; c.shutdown().await;
}
#[tokio::test]
async fn distributed_plans_never_fall_through_to_local_storage() {
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE api_t (id BIGINT PRIMARY KEY,val BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; c.query("INSERT INTO api_t VALUES (0,30),(1,20),(2,20)").await; for (path, b) in [
        ("/v1/query/batch", json!({"queries":[{"sql":"SELECT 1"},{"sql":"SELECT * FROM api_t"}]})), ("/v1/query/stream", json!({"sql":"SELECT * FROM api_t"})),
        ("/v1/prepare", json!({"sql":"SELECT * FROM api_t WHERE id=?"})),
        ("/v1/query", json!({"sql":"WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 3) SELECT id FROM api_t JOIN r ON api_t.id = r.n"})),
        ("/v1/dump/sessions", json!({"database":"default"})),
    ] { let r = c.post(path, &b).await; assert_eq!(r.status(), 400, "{path} {:?}", r.text().await.unwrap()); }
    assert_eq!(c.query("SELECT * FROM api_t UNION ALL SELECT * FROM api_t").await["rows"].as_array().unwrap().len(), 6);
    for sql in ["SELECT * FROM api_t", "SELECT val FROM api_t WHERE id=1", "INSERT INTO api_t VALUES (3,31)"] { let (status, v) = post(&c.primaries[0].url(), "/v1/query", json!({"sql":sql})).await; assert_eq!(status, 400, "{sql} {v}"); }
    for (sql, want) in [
        ("SELECT DISTINCT val FROM api_t ORDER BY val", json!([[20], [30]])), ("SELECT DISTINCT val FROM api_t ORDER BY val LIMIT 1 OFFSET 1", json!([[30]])),
        ("SELECT id FROM api_t ORDER BY val,id LIMIT 1", json!([[1]])), ("SELECT id AS token FROM api_t ORDER BY val,token DESC LIMIT 2", json!([[2], [1]])),
        ("SELECT id FROM api_t ORDER BY val DESC,id LIMIT 2 OFFSET 1", json!([[1], [2]])),
    ] { let v = c.query(sql).await; assert_eq!(v["rows"], want, "{sql}"); assert_eq!(v["columns"].as_array().unwrap().len(), 1); }
    assert_eq!(c.query_params("SELECT id FROM api_t WHERE id>=? ORDER BY val,id LIMIT 1", json!([0])).await["rows"], json!([[1]])); c.shutdown().await;
}

#[tokio::test]
async fn interactive_commit_replays_across_routers() {
    let mut c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE book (id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; let id = begin(&c).await; assert_eq!(tx(&c, &id, "INSERT INTO book VALUES (1,12),(2,34)").await.0, 200); let mut prev = None; for _ in 0..2 {
        let r = c.client.post(format!("{}/v1/tx/commit", c.url())).header("Idempotency-Key", "book-entry").json(&json!({"tx_id":id})).send().await.unwrap();
        let status = r.status(); let replay = r.headers().contains_key("x-idempotency-replayed");
        let v: Value = r.json().await.unwrap(); assert_eq!(status, 200, "{v}");
        assert_eq!(prev.is_some(), replay); if let Some(ts) = prev { assert_eq!(v["commit_lsn"], ts); }
        prev = Some(v["commit_lsn"].clone()); restart(&mut c).await;
    }
    assert_eq!(c.query("SELECT COUNT(*), SUM(n) FROM book").await["rows"], json!([[2, 46]])); c.shutdown().await;
}
async fn standalone_node(dir: &TempDir) -> RunningNode {
    start_primary_node(
        "127.0.0.1:0".parse().unwrap(), "cell-1", StorageConfig {
            object_store: ObjectStoreConfig::LocalFs { root: dir.path().to_string_lossy().into_owned() }, gc_grace_period_secs: 0,
            group_commit_interval_ms: 1,..Default::default()
        }, TxnConfig::default(), AuthConfig::default(),
    ).await.unwrap()
}
async fn run(r: &RunningRouter, sql: &str) -> Value {
    let (status, v) = post(&r.url(), "/v1/query", json!({"sql":sql})).await; assert_eq!(status, 200, "{sql} {v}"); v
}
#[tokio::test]
async fn bootstrap_cell_restart_preserves_allocator_and_clock() {
    let dir = tempfile::tempdir().unwrap(); let p = standalone_node(&dir).await;
    let a = router(&p, None).await; run(&a, "CREATE TABLE old_data (id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; let before = run(&a, "INSERT INTO old_data VALUES (1,55)").await["lsn"].as_u64().unwrap();
    a.shutdown().await; p.shutdown().await; let p = standalone_node(&dir).await; let b = router(&p, None).await;
    run(&b,"CREATE TABLE fresh_data (id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await; let after = run(&b, "SELECT * FROM old_data").await;
    assert_eq!(after["rows"], json!([[1, 55]])); assert!(after["lsn"].as_u64().unwrap() > before);
    assert_eq!(run(&b, "SELECT * FROM fresh_data").await["rows"], json!([])); b.shutdown().await; p.shutdown().await;
}
fn live_coordinator() -> CoordinatorConfig {
    CoordinatorConfig::Etcd(EtcdConfig {
        endpoints: std::env::var("SIMPLEDB_TEST_ETCD_ENDPOINTS").unwrap().split(',').map(String::from).collect(),
        prefix: format!("/test/{}", uuid::Uuid::new_v4()), cell_id: "cell-1".into(),..Default::default()
    })
}

#[tokio::test]
#[ignore = "requires live etcd v3 (SIMPLEDB_TEST_ETCD_ENDPOINTS)"]
async fn queued_exclusive_writer_does_not_block_the_ddl_it_waits_for() {
    use simpledb_catalog::EtcdGlobalCatalog;
    use simpledb_catalog::f1_ddl::{SchemaState, TableDdlJob, TableDdlKind};
    let CoordinatorConfig::Etcd(cfg) = live_coordinator() else { unreachable!() };
    let store = EtcdGlobalCatalog::connect(&cfg).await.unwrap();
    let mut job = TableDdlJob {
        job_id: 1, tenant_slug: "default".into(), db_name: "test".into(), table_name: "pending".into(),
        table_id: 1, physical_id: 1, action: TableDdlKind::CreateTable, state: SchemaState::Absent,
        schema_version: 0, target_cells: vec!["cell-1".into()], owner_node: "router-a".into(), updated_at_ms: 0,
    };
    store.acquire_table_ddl_job(&job).await.unwrap();
    // A failed exclusive registration queues a waiter for up to five seconds.
    let writer = || store.register("router-b", None, Some(true));
    assert!(matches!(writer().await, Err(simpledb_common::DbError::WriteConflict(_))));
    while let Some(next) = job.next_state() {
        store.advance_table_ddl_state(&mut job, next, None).await.unwrap();
    }
    assert!(job.is_terminal());
    store.complete_table_ddl_job(&job).await.unwrap();
    writer().await.unwrap();
    store.leave("router-b").await.unwrap();
}

#[tokio::test]
#[ignore = "requires live etcd v3 (SIMPLEDB_TEST_ETCD_ENDPOINTS)"]
async fn shared_access_keeps_hot_updates_and_snapshot_isolation() {
    let dir = tempfile::tempdir().unwrap(); let p = standalone_node(&dir).await;
    let r = router(&p, Some(live_coordinator())).await; run(&r, "CREATE TABLE turns (id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; run(&r, "INSERT INTO turns VALUES (1,0)").await;
    let (status, tx) = post(&r.url(), "/v1/tx/begin", json!({"read_only":true})).await; assert_eq!(status, 200, "{tx}");
    let read = "SELECT v FROM turns WHERE id=1"; let snapshot = json!({"sql":read, "tx_id":tx["tx_id"]});
    assert_eq!(post(&r.url(), "/v1/query", snapshot.clone()).await.1["rows"], json!([[0]])); let mut writes = tokio::task::JoinSet::new();
    for _ in 0..32 { let url = r.url(); writes.spawn(async move { post(&url, "/v1/query", json!({"sql":"UPDATE turns SET v=v+1 WHERE id=1"})).await }); }
    while let Some(result) = writes.join_next().await { let (status, row) = result.unwrap(); assert_eq!(status, 200, "{row}"); assert_eq!(row["rows_affected"], 1); }
    assert_eq!(run(&r, read).await["rows"], json!([[32]])); assert_eq!(post(&r.url(), "/v1/query", snapshot).await.1["rows"], json!([[0]]));
    let rollback = json!({"tx_id":tx["tx_id"]}); assert_eq!(post(&r.url(), "/v1/tx/rollback", rollback).await.0, 200);
    run(&r, "DROP TABLE turns").await; r.shutdown().await; p.shutdown().await;
}

#[tokio::test]
#[ignore = "requires live etcd v3 (SIMPLEDB_TEST_ETCD_ENDPOINTS)"]
async fn two_routers_share_first_ddl_gc_pins_and_tso_failover() {
    let dir = tempfile::tempdir().unwrap(); let p = standalone_node(&dir).await; let cfg = live_coordinator(); let a = router(&p, Some(cfg.clone())).await;
    let b = router(&p, Some(cfg)).await; run(&a, "CREATE TABLE multi (id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; run(&a, "INSERT INTO multi VALUES (1,10)").await; let st = p.state.primary_storage().unwrap(); st.flush_memtable().await.unwrap();
    let sql = "SELECT v FROM multi WHERE id=1"; assert_eq!(run(&b, sql).await["rows"], json!([[10]]));
    // A writer may release its registration between the initial lock
    // inventory and publication. A newly pinned reader must also be counted.
    let clock = &a.state.dist.as_ref().unwrap().tso; let store = b.state.dist.as_ref().unwrap().tso.bootstrap.etcd.as_ref().unwrap();
    let earlier = clock.allocate().await.unwrap().as_u64(); let lease = clock.bootstrap.enter(Some(earlier), false).await.unwrap();
    let proposal = clock.allocate().await.unwrap().as_u64(); let limit = store.gc_limit(proposal).await.unwrap();
    lease.release().await; assert!(store.collect_until(limit).await.unwrap() < earlier);
    let (_, begin) = post(&a.url(), "/v1/tx/begin", json!({})).await; let snap = begin["read_lsn"].as_u64().unwrap();
    let body = json!({"sql":sql,"tx_id":begin["tx_id"]}); assert_eq!(post(&a.url(), "/v1/query", body.clone()).await.1["rows"], json!([[10]]));
    let update = run(&b, "UPDATE multi SET v=20 WHERE id=1").await["lsn"].as_u64().unwrap(); st.flush_memtable().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async { while st.global_gc_safepoint() == 0 { tokio::time::sleep(Duration::from_millis(100)).await; } }).await
    .expect("GC must actually run"); assert!(st.global_gc_safepoint() < snap); let safe = p.state.current_runtime().sql.txn_manager().min_active_snapshot_lsn();
    st.compact_now(safe).await.unwrap(); assert_eq!(post(&a.url(), "/v1/query", body).await.1["rows"], json!([[10]]));
    assert_eq!(run(&b, sql).await["rows"], json!([[20]])); assert_eq!(post(&a.url(), "/v1/tx/rollback", json!({"tx_id":begin["tx_id"]})).await.0, 200);
    let before = run(&a, sql).await["lsn"].as_u64().unwrap(); a.shutdown().await;
    tokio::time::timeout(Duration::from_secs(15), async { while st.global_gc_safepoint() <= update { tokio::time::sleep(Duration::from_millis(100)).await; } }).await
    .expect("surviving Router must elect a TSO and advance GC after release"); let after = run(&b, sql).await;
    assert_eq!(after["rows"], json!([[20]])); assert!(after["lsn"].as_u64().unwrap() > before);
    assert_eq!(post(&b.url(), "/v1/query", json!({"sql":sql,"as_of_lsn":snap})).await.0, 409); b.shutdown().await; p.shutdown().await;
}

#[tokio::test]
#[ignore = "requires live etcd v3 (SIMPLEDB_TEST_ETCD_ENDPOINTS)"]
async fn live_etcd_dual_router_exclusive_barrier_blocks_peer_lease_fast_and_f1_ddl() {
    let dir = tempfile::tempdir().unwrap();
    let p = standalone_node(&dir).await;
    let cfg = live_coordinator();
    let a = router(&p, Some(cfg.clone())).await;
    let b = router(&p, Some(cfg)).await;
    // Wait until both Routers register their node leases in etcd so `lease_fast` is active.
    let dist_a = a.state.dist.as_ref().unwrap().clone();
    let dist_b = b.state.dist.as_ref().unwrap().clone();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !dist_a.schema_lease.is_node_lease_registered() || !dist_b.schema_lease.is_node_lease_registered() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("both routers must register node leases in etcd");
    // F1 table-level DDL across two live Routers!
    run(&a, "CREATE TABLE f1_alpha (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    run(&a, "CREATE TABLE f1_beta (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    run(&a, "INSERT INTO f1_alpha VALUES (1, 10)").await;
    run(&b, "INSERT INTO f1_beta VALUES (2, 20)").await;
    assert!(dist_b.schema_lease.fast_path_hits() > 0, "Router B must use lease_fast before exclusive barrier");
    // Router A acquires exclusive Access -> Dekker barrier MUST fence Router B's lease_fast!
    let excl = dist_a.tso.bootstrap.enter(None, true).await.unwrap();
    assert!(
        dist_b.schema_lease.try_enter_lease_fast().is_none(),
        "Router B must NOT enter lease_fast while Router A holds exclusive Access"
    );
    let blocked_write = post(&b.url(), "/v1/query", json!({"sql": "UPDATE f1_beta SET v = 21 WHERE id = 2"})).await;
    assert_eq!(blocked_write.0, 409, "Router B write must be blocked by Router A's exclusive Access: {blocked_write:?}");
    excl.release().await;
    // Once exclusive Access is released, Router B resumes cleanly and F1 DROP TABLE removes f1_alpha.
    tokio::time::timeout(Duration::from_secs(5), async {
        while dist_b.schema_lease.is_exclusive_active() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Router B watch must clear exclusive state after release");
    run(&b, "UPDATE f1_beta SET v = 25 WHERE id = 2").await;
    run(&a, "DROP TABLE f1_alpha").await;
    assert_eq!(run(&b, "SELECT v FROM f1_beta WHERE id = 2").await["rows"], json!([[25]]));
    b.shutdown().await;
    a.shutdown().await;
    p.shutdown().await;
}

#[tokio::test]
async fn missing_first_row_does_not_become_the_batch_primary() {
    let mut c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE sparse (id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    .await; c.query("INSERT INTO sparse VALUES (1,10),(2,20)").await; let (status, b) = c.tx_batch(json!([
            {"sql":"UPDATE sparse SET n=n+1 WHERE id=?","params":[0]}, {"sql":"UPDATE sparse SET n=n+1 WHERE id=?","params":[1]},
            {"sql":"UPDATE sparse SET n=n-1 WHERE id=?","params":[2]}
        ])).await;
    assert_eq!(status, 200, "{b}"); for (i, expected) in [0, 1, 1].into_iter().enumerate() { assert_eq!(b["results"][i]["rows_affected"], expected, "{b}"); }
    restart(&mut c).await; assert_eq!(c.query("SELECT * FROM sparse ORDER BY id").await["rows"], json!([[1, 11], [2, 19]])); c.shutdown().await;
}

#[tokio::test]
async fn drop_recreate_fences_staged_writes_but_unrelated_ddl_does_not() {
    let c = ThreeCellCluster::start(false, false).await; let ddl = "CREATE TABLE generation (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3";
    c.query(ddl).await; let tx1 = begin(&c).await;
    assert_eq!(tx(&c, &tx1, "INSERT INTO generation VALUES (1)").await.0, 200); c.query("DROP TABLE generation").await;
    c.query(ddl).await; assert_eq!(finish(&c, &tx1, "commit").await, 409);
    assert_eq!(c.query("SELECT * FROM generation").await["rows"], json!([])); let tx2 = begin(&c).await;
    assert_eq!(tx(&c, &tx2, "INSERT INTO generation VALUES (2)").await.0, 200);
    c.query("CREATE TABLE other_table (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3").await;
    assert_eq!(finish(&c, &tx2, "commit").await, 200); assert_eq!(c.query("SELECT * FROM generation").await["rows"], json!([[2]])); c.shutdown().await;
}
#[path = "boundaries.rs"]
mod boundaries;
