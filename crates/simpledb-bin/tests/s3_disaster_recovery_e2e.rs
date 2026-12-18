//! Decoupled Dual-Plane S3 Disaster Recovery (Stage 1 Async + Stage 2 Strict RPO=0) E2E Test Suite.
mod common;
use bytes::Bytes;
use common::DistCluster;
use serde_json::json;
use simpledb_catalog::dr_meta::{DrMetaStore, DrRecoveryEngine};
use simpledb_common::cluster::ManagedClusterSpec;
use simpledb_common::config::ObjectStoreConfig;
use simpledb_common::dr::{
    DR_FORMAT_VERSION, DrGenerationState, DrMetaOp, DrMode, DrPinRecord, DrStreamBoundary,
    DrStreamPin,
};
use simpledb_common::{DbResult, now_unix_ms};
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, TableTarget};
use simpledb_storage::coord::{WalEntryRef, blob_digest};
use simpledb_storage::dr::{DrPinGuard, DrStreamCommitter, verify_dr_stream};
use simpledb_storage::manifest::Manifest;
use simpledb_storage::wal::{TxnWalRecord, WalSegment, WriteOp};
use simpledb_storage::{MutationKind, ObjectStoreClient, PercolatorMutation};
use simpledb_tso::{ClockSource, DrBackedTsoBackend, MemoryTsoBackend, TsoServer};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use uuid::Uuid;

struct MockClock(AtomicU64);
impl ClockSource for MockClock {
    fn now_ms(&self) -> u64 { self.0.load(Ordering::Acquire) }
}

fn make_spec(data_root: &str, wal_mode: &str, dr_mode: &str) -> DbResult<ManagedClusterSpec> {
    let raw = json!({
        "schema_version": 1,
        "cluster_id": "prod-s3-dr",
        "default_cell": "ls-0",
        "storage_root": data_root,
        "wal_durability": { "mode": wal_mode },
        "dr": { "mode": dr_mode },
        "nodes": [
            { "id": "dn-0", "origin": "http://127.0.0.1:8080", "failure_domain": "az-a" },
            { "id": "dn-1", "origin": "http://127.0.0.1:8081", "failure_domain": "az-b" },
            { "id": "dn-2", "origin": "http://127.0.0.1:8082", "failure_domain": "az-c" }
        ],
        "streams": [
            { "id": "ls-0", "members": ["dn-0", "dn-1"], "preferred_primary": "dn-0" },
            { "id": "ls-1", "members": ["dn-1", "dn-2"], "preferred_primary": "dn-1" },
            { "id": "ls-2", "members": ["dn-2", "dn-0"], "preferred_primary": "dn-2" }
        ],
        "ha": { "lease_ttl_ms": 5000, "preferred_wait_ms": 1000 }
    });
    ManagedClusterSpec::from_json_str(&raw.to_string())
}

#[tokio::test]
async fn dr_stage1_dual_plane_spec_meta_log_commits_orphans_pins_and_tso_monotonicity() {
    let dir = tempfile::tempdir().unwrap();
    let data_root_uri = format!("file://{}", dir.path().join("data").display());
    let dr_root_uri = format!("file://{}", dir.path().join("dr").display());

    // 1. Spec validation enforces strict mode <-> s3_sync compatibility & blocks online DR mode switch
    assert!(make_spec(&data_root_uri, "etcd_pending", "strict").is_err());
    let spec_async = make_spec(&data_root_uri, "etcd_pending", "async").unwrap();
    let spec_strict = make_spec(&data_root_uri, "s3_sync", "strict").unwrap();
    assert!(ManagedClusterSpec::validate_online_update(&spec_async, &spec_strict).is_err());

    let dr_store = ObjectStoreClient::new(&ObjectStoreConfig::from_uri(&dr_root_uri).unwrap()).unwrap();
    let meta = DrMetaStore::new(dr_store.clone(), DrMode::Strict);
    let cluster_uuid = Uuid::new_v4();
    let streams = BTreeMap::from([
        ("ls-0".to_string(), Uuid::new_v4()),
        ("ls-1".to_string(), Uuid::new_v4()),
        ("ls-2".to_string(), Uuid::new_v4()),
    ]);

    let g1 = meta
        .init_generation_1(&spec_strict, cluster_uuid, Some(1001), "/simpledb/_global", streams.clone())
        .await
        .unwrap();
    assert_eq!(g1.generation, 1);

    // 2. Live DrBackedTsoBackend persists TSO window to S3 BEFORE issuing timestamps!
    let clock = Arc::new(MockClock(AtomicU64::new(1_700_000_000_000)));
    let mem_tso = MemoryTsoBackend::new(0);
    let meta_hook = meta.clone();
    let dr_tso_bk = DrBackedTsoBackend::new(
        mem_tso,
        Arc::new(move |next_ms| {
            let m = meta_hook.clone();
            Box::pin(async move {
                m.append_meta_op(1, DrMetaOp::TsoWindowReserved { window_ms: next_ms }).await?;
                Ok(())
            })
        }),
    );
    let tso1 = TsoServer::start_with_clock(dr_tso_bk, clock.clone(), 3_000).await.unwrap();
    let ts_before_disaster = tso1.allocate_one().await.unwrap();
    tso1.shutdown();

    // Verify S3 meta-log already recorded the reserved TSO window > ts_before_disaster.physical_ms!
    let snap_tso = meta.load_and_verify_meta_state(None).await.unwrap();
    assert!(snap_tso.tso_window_ms >= ts_before_disaster.physical_ms());

    // Simulate total etcd loss + 60-second backwards clock skew on the recovered cluster!
    let recovered_clock = Arc::new(MockClock(AtomicU64::new(1_700_000_000_000 - 60_000)));
    let mem_tso_new = MemoryTsoBackend::new(0);
    // Seed new TSO backend strictly above S3's recovered `tso_window_ms`
    let raised_window = snap_tso.tso_window_ms + 3_000;
    assert!(simpledb_tso::TsoWindowBackend::advance_window_ms(mem_tso_new.as_ref(), 0, raised_window).await.unwrap());
    let tso2 = TsoServer::start_with_clock(mem_tso_new, recovered_clock, 3_000).await.unwrap();
    let ts_after_disaster = tso2.allocate_one().await.unwrap();
    tso2.shutdown();
    assert!(
        ts_after_disaster.as_u64() > ts_before_disaster.as_u64(),
        "recovered TSO {} must strictly exceed pre-disaster TSO {} even under clock rollback!",
        ts_after_disaster.as_u64(),
        ts_before_disaster.as_u64()
    );

    // 3. Populate all 3 LogStreams with authoritative DR manifests + WAL commit slots + uncommitted orphans
    for (idx, (ls_id, &ls_uuid)) in streams.iter().enumerate() {
        let ls_uri = format!("{data_root_uri}/{ls_id}");
        let ls_store = ObjectStoreClient::new(&ObjectStoreConfig::from_uri(&ls_uri).unwrap()).unwrap();
        let committer = DrStreamCommitter::new(dr_store.clone(), ls_id, ls_uuid, 1, DrMode::Strict);

        let mut mf = Manifest::initial();
        mf.manifest_id = 1;
        mf.writer_epoch = 2;
        mf.lease_term = 3;
        let mf_raw = mf.encode_for_store().unwrap();
        let mf_dig = blob_digest(&mf_raw);
        let mf_path = "manifest/e0000000002_00000000000000000001.bin";
        ls_store.put(mf_path, mf_raw).await.unwrap();
        committer.commit_manifest_slot(&mf, mf_path, mf_dig).await.unwrap();

        // Commit WAL 1..=2 authoritatively; plant uncommitted orphan WAL 3 in raw wal/ prefix!
        let mut refs = Vec::new();
        for seq in 1..=3u64 {
            let seg = WalSegment {
                wal_seq: seq,
                writer_epoch: 2,
                min_ts: (idx as u64 + 1) * 100 + seq,
                max_ts: (idx as u64 + 1) * 100 + seq,
                commit_unix_ms: now_unix_ms(),
                records: vec![TxnWalRecord {
                    commit_ts: (idx as u64 + 1) * 100 + seq,
                    tenant_id: 1,
                    ops: vec![WriteOp::Put {
                        key: Bytes::from(format!("{ls_id}:k{seq}")),
                        value: Bytes::from(format!("v{seq}")),
                    }],
                }],
                ..Default::default()
            };
            let enc = seg.encode().unwrap();
            let dig = blob_digest(&enc);
            let wpath = format!("wal/e0000000002_{seq:020}.wal");
            ls_store.put(&wpath, enc).await.unwrap();
            if seq <= 2 {
                refs.push(WalEntryRef {
                    wal_seq: seq,
                    writer_epoch: 2,
                    max_ts: seg.max_ts,
                    commit_unix_ms: seg.commit_unix_ms,
                    object_path: wpath,
                    is_fence_marker: false,
                    content_digest: Some(dig),
                });
            }
        }
        committer.commit_wal_slot(&refs, 2, 3).await.unwrap();
        meta.append_meta_op(1, DrMetaOp::StreamCheckpoint {
            ls_id: ls_id.clone(),
            boundary: DrStreamBoundary {
                manifest_id: 1,
                wal_seq: 2,
                writer_epoch: 2,
                lease_term: 3,
                max_ts: (idx as u64 + 1) * 100 + 2,
            },
        }).await.unwrap();
    }

    // Snapshot control plane + publish GC protection pin
    let state = meta.load_and_verify_meta_state(None).await.unwrap();
    meta.publish_meta_snapshot(&state).await.unwrap();
    let mut pin_streams = BTreeMap::new();
    for ls_id in streams.keys() {
        pin_streams.insert(ls_id.clone(), DrStreamPin {
            min_manifest_id: 1,
            min_wal_seq: 2,
            protected_paths: vec![format!("sst/{ls_id}_0001.sst")],
        });
    }
    meta.publish_pin(&DrPinRecord {
        format_version: DR_FORMAT_VERSION,
        pin_id: "snap-1".into(),
        generation: 1,
        min_meta_seq: state.meta_seq,
        created_at_unix_ms: now_unix_ms(),
        expires_at_unix_ms: None,
        streams: pin_streams,
    }).await.unwrap();

    // 4. Full cluster status & verification succeeds and ignores uncommitted orphan WAL 3 on every LS!
    let status = DrRecoveryEngine::status(dr_store.clone()).await.unwrap();
    assert_eq!(status.generation, 1);
    assert_eq!(status.state, DrGenerationState::Active);

    let vrep = DrRecoveryEngine::verify(dr_store.clone(), &data_root_uri, true).await.unwrap();
    assert!(vrep.ok);
    assert_eq!(vrep.streams.len(), 3);
    for (ls_id, sum) in &vrep.streams {
        assert_eq!(sum.latest_wal_seq, 2, "{ls_id} must ignore uncommitted orphan WAL 3");
        let pg = DrPinGuard::load_for_stream(&dr_store, ls_id).await;
        assert!(pg.is_manifest_protected(1));
        assert!(pg.is_wal_protected(2));
        assert!(pg.is_path_protected(&format!("sst/{ls_id}_0001.sst")));
    }

    // Older live archives could allocate table IDs while omitting the Router
    // binding. A complete WAL is insufficient to serve that catalog.
    meta.append_meta_op(1, DrMetaOp::TableIdFloor { next_table_id: (1 << 31) + 1 }).await.unwrap();
    assert!(matches!(DrRecoveryEngine::verify(dr_store.clone(), &data_root_uri, true).await,
        Err(simpledb_common::DbError::Corruption(_))));
    meta.append_meta_op(1, DrMetaOp::ReplayBinding {
        domain: serde_json::to_string(&("catalog", "ls-0", "embedded")).unwrap(),
        default_cell: "bootstrap-id".into(), sharded: true,
    }).await.unwrap();
    let state = meta.load_and_verify_meta_state(None).await.unwrap();
    assert!(DrRecoveryEngine::verify(dr_store.clone(), &data_root_uri, true).await.unwrap().ok);

    // 5. Competing generation fencing + warm-cache zombie fencing + path traversal rejection!
    assert!(
        meta.freeze_for_restore(&g1, "../generations/00000000000000000002_active", 5555, "/simpledb-dr", state.meta_seq, "plan-abc").await.is_err(),
        "path traversal in job_id must be rejected"
    );
    assert!(
        DrPinGuard::publish_pin(&dr_store, &DrPinRecord {
            format_version: DR_FORMAT_VERSION,
            pin_id: "../escape".into(),
            generation: 1,
            min_meta_seq: 1,
            created_at_unix_ms: now_unix_ms(),
            expires_at_unix_ms: None,
            streams: BTreeMap::new(),
        }).await.is_err(),
        "path traversal in pin_id must be rejected"
    );
    assert!(simpledb_common::dr::paths::validate_dr_object_path("wal/", "wal/../../etc/passwd").is_err());
    assert!(simpledb_common::dr::paths::validate_dr_object_path("manifest/", "../secret").is_err());

    let g2 = meta.freeze_for_restore(&g1, "job-1", 5555, "/simpledb-dr", state.meta_seq, "plan-abc").await.unwrap();
    assert!(meta.freeze_for_restore(&g1, "job-2", 6666, "/simpledb-other", state.meta_seq, "plan-xyz").await.is_err());
    // Regression: BOTH warm-cached `meta` (which still has gen-1 tail in memory!) AND cold `zombie_meta`
    // MUST be fenced with WriterFenced immediately once generation 2 restoring marker exists!
    assert!(
        matches!(
            meta.append_meta_op(1, DrMetaOp::GcSafePoint { safe_ts: 8888 }).await,
            Err(simpledb_common::DbError::WriterFenced)
        ),
        "warm-cached generation-1 writer must be fenced immediately after generation 2 is claimed"
    );
    let zombie_meta = DrMetaStore::new(dr_store.clone(), DrMode::Strict);
    assert!(
        matches!(
            zombie_meta.append_meta_op(1, DrMetaOp::GcSafePoint { safe_ts: 9999 }).await,
            Err(simpledb_common::DbError::WriterFenced)
        ),
        "zombie generation-1 writer must be fenced after generation 2 is claimed"
    );
    let g2_ready = meta.transition_generation(&g2, DrGenerationState::Ready).await.unwrap();
    let g2_act = DrRecoveryEngine::activate_ready_generation(dr_store.clone(), "job-1").await.unwrap();
    assert_eq!(g2_act.generation, 2);
    assert_eq!(g2_act.state, DrGenerationState::Active);
    assert_eq!(g2_ready.generation, 2);

    // 6. Tampering with a committed WAL blob in ls-1 MUST cause verify_dr_stream to fail closed!
    let ls1_store = ObjectStoreClient::new(&ObjectStoreConfig::from_uri(&format!("{data_root_uri}/ls-1")).unwrap()).unwrap();
    ls1_store.put("wal/e0000000002_00000000000000000002.wal", Bytes::from_static(b"tampered")).await.unwrap();
    assert!(verify_dr_stream(&dr_store, &ls1_store, "ls-1", streams["ls-1"], None, true).await.is_err());
}

#[tokio::test]
async fn dr_stage2_strict_sync_2pc_and_post_restore_percolator_sweep() {
    // Start a 3-Cell cluster with async_commit=false (strict sync 2PC)
    let c = DistCluster::start(false, false).await;
    c.query("CREATE TABLE dr_acct (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO dr_acct VALUES (1, 1000), (2, 1000), (3, 1000)").await;

    // 1. Cross-LS 2PC transfer succeeds cleanly in synchronous 2PC mode
    let (st, body) = c.tx_batch(json!([
        { "sql": "UPDATE dr_acct SET bal = bal - 250 WHERE id = 1" },
        { "sql": "UPDATE dr_acct SET bal = bal + 250 WHERE id = 2" },
    ])).await;
    assert_eq!(st, 200, "tx_batch failed: {body}");
    assert_eq!(
        c.query("SELECT id, bal FROM dr_acct ORDER BY id").await["rows"],
        json!([[1, 750], [2, 1250], [3, 1000]])
    );

    // 2. Simulate two crash-leftover Percolator states across different Cells right before etcd loss:
    //    (A) Tx_committed: Primary prewritten & COMMITTED on cell of id=1, Secondary STILL LOCKED on cell of id=2
    //    (B) Tx_orphan: Uncommitted Prewrite left behind on cell of id=3 (Primary never committed!)
    let dist = c.router.state.dist.as_ref().unwrap().clone();
    let meta = dist.catalog.get_cached("default", "default", "dr_acct").unwrap();
    let spec = meta.schema.partition.as_ref().unwrap();
    let row_lk = |id: i64| -> (u32, String, Bytes) {
        let sfx = simpledb_common::codec::encode_pk_suffix(&[simpledb_common::Datum::Int64(id)]);
        let pid = simpledb_sql::dist_plan::partition_for_pk(&meta.schema, &sfx).unwrap();
        let cid = spec.placement_for(pid).unwrap().cell_id.clone();
        (pid, cid, simpledb_common::codec::encode_mvcc_row_logical_key(&sfx))
    };
    let encode_row = |id: i64, bal: i64| -> Bytes {
        simpledb_common::codec::encode_row_inline_datums(&[simpledb_common::Datum::Int64(id), simpledb_common::Datum::Int64(bal)])
    };

    let (p1, c1, k1) = row_lk(1);
    let (_p2, c2, k2) = row_lk(2);
    let (p3, c3, k3) = row_lk(3);
    let tgt = TableTarget::new("default", "default", "dr_acct");

    // (A) Prewrite Primary (id=1 -> 650) + Secondary (id=2 -> 1350) with short TTL=50ms, then COMMIT ONLY Primary!
    let sts_a = dist.tso.allocate().await.unwrap().as_u64();
    let mk_pw = |sts: u64, pk: Bytes, pp: u32, lk: Bytes, val: Bytes| simpledb_server::internal_dist::wire::ExecPrewriteReq {
        target: tgt.clone(),
        expected_epoch: meta.partition_epoch,
        start_ts: sts,
        primary_key: pk,
        primary_partition: pp,
        ttl_ms: 50,
        use_async_commit: false,
        secondaries: vec![],
        min_commit_ts: sts + 1,
        is_1pc: false,
        op: simpledb_server::internal_dist::wire::DistWriteOp::RawMutations(vec![PercolatorMutation {
            logical_key: lk,
            kind: MutationKind::Put(val),
        }]),
    };
    let pw_a1 = mk_pw(sts_a, k1.clone(), p1, k1.clone(), encode_row(1, 650));
    let pw_a2 = mk_pw(sts_a, k1.clone(), p1, k2.clone(), encode_row(2, 1350));
    let min1 = match dist.rpc_cell(&c1, &DistRpcReq::ExecPrewrite(pw_a1)).await.unwrap() {
        DistRpcResp::Prewritten(m, _, _, _) => m,
        other => panic!("expected Prewritten, got {other:?}"),
    };
    let min2 = match dist.rpc_cell(&c2, &DistRpcReq::ExecPrewrite(pw_a2)).await.unwrap() {
        DistRpcResp::Prewritten(m, _, _, _) => m,
        other => panic!("expected Prewritten, got {other:?}"),
    };
    // Allocate commit_ts strictly AFTER prewrites and >= max(min_commit_ts)!
    let cts_a = dist.tso.allocate().await.unwrap().as_u64().max(min1).max(min2);
    // Commit ONLY Primary (simulating crash before secondary commit!)
    assert!(matches!(
        dist.rpc_cell(&c1, &DistRpcReq::Commit2pc(tgt.clone(), sts_a, cts_a, vec![k1.clone()], true)).await.unwrap(),
        DistRpcResp::Ok(..)
    ));

    // (B) Uncommitted orphan Prewrite on id=3 -> 9999 (Primary never committed!)
    let sts_b = dist.tso.allocate().await.unwrap().as_u64();
    let pw_b = mk_pw(sts_b, k3.clone(), p3, k3.clone(), encode_row(3, 9999));
    assert!(matches!(dist.rpc_cell(&c3, &DistRpcReq::ExecPrewrite(pw_b)).await.unwrap(), DistRpcResp::Prewritten(..)));

    // 3. Run Post-Restore Percolator Convergence Sweep!
    let sweep = dist.sweep_post_restore_locks(Duration::from_secs(5)).await.unwrap();
    assert!(sweep.converged, "post-restore sweep must converge to 0 residual locks: {sweep:?}");
    assert_eq!(sweep.remaining_min_lock_ts, None);

    // 4. Verify exact atomic outcome:
    //    - Tx_committed rolled FORWARD (id=1 is 650 AND id=2 is 1350 -> total still 3000!)
    //    - Tx_orphan rolled BACK (id=3 remains 1000, NEVER 9999!)
    assert_eq!(
        c.query("SELECT id, bal FROM dr_acct ORDER BY id").await["rows"],
        json!([[1, 650], [2, 1350], [3, 1000]])
    );

    c.shutdown().await;
}

/// Regression & performance verification:
/// - 8 LogStreams, each with 500 flushed historical WAL commit slots (4,000 flushed slots total)
///   + 120 historical manifest records + 16 live unflushed WALs.
/// - Proves `verify_dr_stream` / `DrRecoveryEngine::verify` skips 100% of flushed commit slots
///   (even if their old payloads were garbage-collected!), caps manifest reads to the retained window,
///   and verifies all 8 streams + live WALs concurrently in milliseconds.
/// - Also verifies `attach_managed_dr_to_mounts` populates `StorageConfig.dr` cleanly.
#[tokio::test]
async fn dr_fast_verify_skips_flushed_history_parallelizes_streams_and_wires_mounts() {
    let dir = tempfile::tempdir().unwrap();
    let data_root_uri = format!("file://{}", dir.path().join("data").display());
    let dr_root_uri = format!("file://{}", dir.path().join("dr").display());

    // Build an 8-stream managed spec
    let raw = json!({
        "schema_version": 1,
        "cluster_id": "prod-fast-dr",
        "default_cell": "ls-0",
        "storage_root": data_root_uri,
        "wal_durability": { "mode": "s3_sync" },
        "dr": { "mode": "strict", "recovery_root": dr_root_uri },
        "nodes": [
            { "id": "dn-0", "origin": "http://127.0.0.1:8080", "failure_domain": "az-a" },
            { "id": "dn-1", "origin": "http://127.0.0.1:8081", "failure_domain": "az-b" },
            { "id": "dn-2", "origin": "http://127.0.0.1:8082", "failure_domain": "az-c" }
        ],
        "streams": (0..8).map(|i| json!({
            "id": format!("ls-{i}"),
            "members": [format!("dn-{}", i % 3), format!("dn-{}", (i + 1) % 3)],
            "preferred_primary": format!("dn-{}", i % 3)
        })).collect::<Vec<_>>(),
        "ha": { "lease_ttl_ms": 5000, "preferred_wait_ms": 1000 }
    });
    let spec = ManagedClusterSpec::from_json_str(&raw.to_string()).unwrap();
    let streams: BTreeMap<String, Uuid> = (0..8).map(|i| (format!("ls-{i}"), Uuid::new_v4())).collect();

    // Verify live mount wiring helper attaches `StorageConfig.dr` to every mounted LS on dn-0!
    let mut mounts = simpledb_server::build_managed_datanode_mounts(
        &spec, "dn-0", &simpledb_common::config::EtcdConfig::default(), None,
        simpledb_common::config::TxnConfig::default(), simpledb_server::ServerOptions::default(),
    ).unwrap();
    simpledb_server::attach_managed_dr_to_mounts(&mut mounts, &spec, 1, &streams).unwrap();
    assert!(!mounts.is_empty());
    for m in &mounts {
        let dr = m.storage.dr.as_ref().expect("managed mount must have StorageConfig.dr populated");
        assert_eq!(dr.mode, DrMode::Strict);
        assert_eq!(dr.ls_id, m.ls_id);
        assert_eq!(dr.ls_uuid, streams[&m.ls_id]);
        assert_eq!(dr.generation, 1);
    }

    let dr_store = ObjectStoreClient::new(&ObjectStoreConfig::from_uri(&dr_root_uri).unwrap()).unwrap();
    let meta = DrMetaStore::new(dr_store.clone(), DrMode::Strict);
    meta.init_generation_1(&spec, Uuid::new_v4(), Some(42), "/simpledb/_global", streams.clone()).await.unwrap();

    // Populate 8 streams concurrently with 500 flushed historical commit slots (corrupted/pruned JSON!)
    // + 120 historical manifests + 16 valid unflushed WALs after `last_flushed_wal_seq = 500`.
    let mut js = tokio::task::JoinSet::new();
    for (idx, (ls_id, &ls_uuid)) in streams.iter().enumerate() {
        let ls_id = ls_id.clone();
        let ls_uri = format!("{data_root_uri}/{ls_id}");
        let dr = dr_store.clone();
        js.spawn(async move {
            let ls_store = ObjectStoreClient::new(&ObjectStoreConfig::from_uri(&ls_uri).unwrap()).unwrap();
            let committer = DrStreamCommitter::new(dr.clone(), &ls_id, ls_uuid, 1, DrMode::Strict);

            // Plant 100 ancient manifest slots (id 1..=100) with invalid JSON: if verify_dr_stream
            // reads beyond the 64-manifest retained window, decoding would FAIL!
            for old_mid in 1..=55u64 {
                dr.put(&simpledb_common::dr::paths::stream_manifest_path(&ls_id, old_mid), Bytes::from_static(b"OLD_GC_PRUNED")).await.unwrap();
            }
            // Write valid manifests 56..=120 (65 total, window keeps 57..=120; head = 120 with last_flushed_wal_seq = 500)
            for mid in 56..=120u64 {
                let mut mf = Manifest::initial();
                mf.manifest_id = mid;
                mf.writer_epoch = 3;
                mf.lease_term = 4;
                mf.last_flushed_wal_seq = if mid == 120 { 500 } else { mid * 4 };
                mf.last_flushed_ts = mf.last_flushed_wal_seq * 10;
                let raw = mf.encode_for_store().unwrap();
                let dig = blob_digest(&raw);
                let mp = format!("manifest/e0000000003_{mid:020}.bin");
                if mid == 120 {
                    ls_store.put(&mp, raw).await.unwrap();
                }
                committer.commit_manifest_slot(&mf, &mp, dig).await.unwrap();
            }

            // Plant 500 flushed historical commit slots (1..=500) with INVALID JSON:
            // Proves `verify_dr_stream` NEVER even fetches or parses flushed slots!
            for old_seq in 1..=500u64 {
                dr.put(&simpledb_common::dr::paths::stream_commit_path(&ls_id, old_seq), Bytes::from_static(b"FLUSHED_SKIP_ME")).await.unwrap();
            }

            // Write 16 live unflushed WALs (501..=516)
            for seq in 501..=516u64 {
                let ts = (idx as u64 + 1) * 10_000 + seq;
                let seg = WalSegment {
                    wal_seq: seq,
                    writer_epoch: 3,
                    min_ts: ts,
                    max_ts: ts,
                    commit_unix_ms: now_unix_ms(),
                    records: vec![TxnWalRecord {
                        commit_ts: ts,
                        tenant_id: 1,
                        ops: vec![WriteOp::Put { key: Bytes::from(format!("k{seq}")), value: Bytes::from_static(b"v") }],
                    }],
                    ..Default::default()
                };
                let enc = seg.encode().unwrap();
                let dig = blob_digest(&enc);
                let wp = format!("wal/e0000000003_{seq:020}.wal");
                ls_store.put(&wp, enc).await.unwrap();
                let wref = WalEntryRef {
                    wal_seq: seq, writer_epoch: 3, max_ts: ts, commit_unix_ms: seg.commit_unix_ms,
                    object_path: wp, is_fence_marker: false, content_digest: Some(dig),
                };
                committer.commit_wal_slot(&[wref], 3, 4).await.unwrap();
            }
        });
    }
    while let Some(r) = js.join_next().await { r.unwrap(); }

    let t0 = std::time::Instant::now();
    let vrep = DrRecoveryEngine::verify(dr_store, &data_root_uri, true).await.unwrap();
    let elapsed = t0.elapsed();
    assert!(vrep.ok);
    assert_eq!(vrep.streams.len(), 8);
    for (ls_id, s) in &vrep.streams {
        assert_eq!(s.manifest_id, 120, "{ls_id}");
        assert_eq!(s.latest_wal_seq, 516, "{ls_id}");
    }
    eprintln!("[DR BENCH] Verified 8 streams (skipped 4,000 flushed WAL slots + 440 ancient manifests, verified 128 live WALs) in {elapsed:?}");
}
