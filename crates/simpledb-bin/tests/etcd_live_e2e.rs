//! Real etcd v3 integration tests (marked `#[ignore]` by default; run with a live etcd instance via
//! `SIMPLEDB_TEST_ETCD_ENDPOINTS=http://127.0.0.1:2379 cargo test -p simpledb-bin --test etcd_live_e2e -- --ignored --nocapture`).

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, CoordinatorConfig, EtcdConfig, EtcdCoordMode, HaConfig, ObjectStoreConfig,
    StorageConfig, TxnConfig,
};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{
    ServerOptions, start_primary_node_with_options, start_replica_node_with_options,
};
use simpledb_storage::{
    PitrTarget, bootstrap_etcd_from_object_store, build_lease_backend, restore_pitr,
    restore_pitr_with_coord,
};
use uuid::Uuid;

fn etcd_endpoints() -> Vec<String> {
    std::env::var("SIMPLEDB_TEST_ETCD_ENDPOINTS")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn etcd_cfg(prefix: &str, cell_id: &str, mode: EtcdCoordMode) -> EtcdConfig {
    EtcdConfig {
        endpoints: etcd_endpoints(),
        prefix: prefix.into(),
        cell_id: cell_id.into(),
        mode,
        ..EtcdConfig::default()
    }
}

async fn sql_exec(cli: &reqwest::Client, url: &str, sql: &str) -> (u16, Value) {
    let r = cli
        .post(format!("{url}/v1/query"))
        .json(&json!({"sql": sql, "params": []}))
        .send()
        .await
        .unwrap();
    let st = r.status().as_u16();
    (st, r.json().await.unwrap_or_default())
}

#[tokio::test]
#[ignore = "requires live etcd v3 server (set SIMPLEDB_TEST_ETCD_ENDPOINTS)"]
async fn test_live_etcd_full_mode_ha_watch_failover_router_and_pitr() {
    let cli = reqwest::Client::new();
    let run_prefix = format!("/simpledb_test_{}", Uuid::new_v4().simple());
    let src_dir = tempfile::tempdir().unwrap();
    let pitr_online_dir = tempfile::tempdir().unwrap();
    let pitr_offline_dir = tempfile::tempdir().unwrap();

    let ec = etcd_cfg(&run_prefix, "cell-etcd-full", EtcdCoordMode::Full);
    let coord_cfg = CoordinatorConfig::Etcd(ec.clone());
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: src_dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        gc_grace_period_secs: 0,
        coordinator: coord_cfg.clone(),
        ..StorageConfig::default()
    };

    // 1. Verify INV-GA-01A + P0-2A + P1-11 directly on real etcd!
    let probe_lease_backend = build_lease_backend(&coord_cfg, None).await.unwrap();
    let mut tmp_claim = probe_lease_backend
        .try_claim_term_only("probe".into(), "http://127.0.0.1:9".into(), 0, 2000)
        .await
        .unwrap()
        .unwrap();
    assert!(
        probe_lease_backend
            .read_published_lease()
            .await
            .unwrap()
            .is_none(),
        "INV-GA-01A failed on real etcd"
    );
    assert!(probe_lease_backend.read_lease().await.unwrap().is_some());
    // P0-2A: Contended claim while lease held MUST return Ok(None) cleanly and revoke transient lease!
    assert!(
        probe_lease_backend
            .try_claim_term_only("contender".into(), "http://127.0.0.1:10".into(), 0, 2000)
            .await
            .unwrap()
            .is_none()
    );
    // P1-11: After publish + renew, `read_lease()` MUST reflect advancing `lease_seq` from live `ha/leader`!
    assert!(
        probe_lease_backend
            .publish_lease(&mut tmp_claim)
            .await
            .unwrap()
    );
    assert!(
        probe_lease_backend
            .renew_lease(&mut tmp_claim, 1)
            .await
            .unwrap()
    );
    assert_eq!(
        probe_lease_backend
            .read_lease()
            .await
            .unwrap()
            .unwrap()
            .lease_seq,
        2,
        "P1-11: read_lease must see live ha/leader lease_seq"
    );
    probe_lease_backend.revoke_lease(&tmp_claim).await.unwrap();

    // 2. Start Primary + Standby (auto_promote) + Router (all using etcd Watch!)
    let p_ha = HaConfig {
        enabled: true,
        node_id: "primary-etcd".into(),
        lease_ttl_ms: 2_000,
        auto_promote: false,
        ..HaConfig::default()
    };
    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-etcd-full",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions {
            ha: Some(p_ha),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();

    // Wait for Primary to publish its etcd lease
    let deadline = Instant::now() + Duration::from_secs(5);
    while probe_lease_backend
        .read_published_lease()
        .await
        .unwrap()
        .is_none()
    {
        assert!(
            Instant::now() < deadline,
            "primary failed to publish etcd lease"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let s_ha = HaConfig {
        enabled: true,
        node_id: "standby-etcd".into(),
        lease_ttl_ms: 2_000,
        auto_promote: true,
        ..HaConfig::default()
    };
    let standby = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-etcd-full",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
        ServerOptions {
            ha: Some(s_ha),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();

    let router = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![standby.url()],
        RouterOptions {
            ha_coordinator: Some(coord_cfg.clone()),
            default_cell_id: Some("cell-etcd-full".into()),
            ..RouterOptions::default()
        },
    )
    .await
    .unwrap();

    // 3. Write data through Router in Etcd(Full) mode
    assert_eq!(
        sql_exec(
            &cli,
            &router.url(),
            "CREATE TABLE orders (id BIGINT PRIMARY KEY, item VARCHAR(64))"
        )
        .await
        .0,
        200
    );
    let (st1, r1) = sql_exec(
        &cli,
        &router.url(),
        "INSERT INTO orders VALUES (1, 'before_failover')",
    )
    .await;
    assert_eq!(st1, 200);
    let lsn_before = r1["lsn"].as_u64().unwrap();

    // 4. Gracefully shut down Primary -> triggers immediate etcd lease_revoke -> Watch DELETE -> Standby promotes + Router switches!
    let failover_start = Instant::now();
    primary.shutdown().await;

    let mut promoted_ok = false;
    while failover_start.elapsed() < Duration::from_secs(8) {
        let (st, _) = sql_exec(
            &cli,
            &router.url(),
            "INSERT INTO orders VALUES (2, 'after_etcd_failover')",
        )
        .await;
        if st == 200 {
            promoted_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let failover_ms = failover_start.elapsed().as_millis();
    assert!(
        promoted_ok,
        "Standby + Router failed to complete etcd Watch failover within 8s"
    );
    println!("Live etcd Watch failover + Router switch completed in {failover_ms} ms!");

    // Verify RPO = 0: both pre-failover and post-failover rows exist!
    let (st_sel, sel) = sql_exec(
        &cli,
        &router.url(),
        "SELECT id, item FROM orders ORDER BY id",
    )
    .await;
    assert_eq!(st_sel, 200);
    assert_eq!(
        sel["rows"],
        json!([[1, "before_failover"], [2, "after_etcd_failover"]])
    );
    let lsn_after = sel["lsn"].as_u64().unwrap();

    // P0-1 on live etcd: restarting old HA Primary while Standby is active leader MUST fail without fencing Standby!
    let rogue = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-etcd-full",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions {
            ha: Some(HaConfig {
                enabled: true,
                node_id: "primary-restarted".into(),
                lease_ttl_ms: 2000,
                ..HaConfig::default()
            }),
            ..ServerOptions::default()
        },
    )
    .await;
    assert!(
        rogue.is_err(),
        "P0-1: restarting HA primary MUST NOT fence active promoted leader on live etcd!"
    );
    let (st_post, _) = sql_exec(
        &cli,
        &router.url(),
        "INSERT INTO orders VALUES (3, 'leader_still_alive')",
    )
    .await;
    assert_eq!(st_post, 200);

    // 5. Online PITR using live etcd index (restoring back to `lsn_before`)
    let online_rep = restore_pitr_with_coord(
        &scfg.object_store,
        &coord_cfg,
        &ObjectStoreConfig::LocalFs {
            root: pitr_online_dir.path().to_string_lossy().into(),
        },
        PitrTarget::Lsn(lsn_before),
    )
    .await
    .unwrap();
    assert_eq!(online_rep.resolved_target_lsn, lsn_before);

    // 6. Offline S3-only PITR (ZERO etcd connection!) restoring to `lsn_after`
    let offline_rep = restore_pitr(
        &scfg.object_store,
        &ObjectStoreConfig::LocalFs {
            root: pitr_offline_dir.path().to_string_lossy().into(),
        },
        PitrTarget::Lsn(lsn_after),
    )
    .await
    .unwrap();
    assert_eq!(offline_rep.resolved_target_lsn, lsn_after);

    let restored_node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "pitr-check",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: pitr_offline_dir.path().to_string_lossy().into(),
            },
            ..StorageConfig::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let (_, restored_rows) = sql_exec(
        &cli,
        &restored_node.url(),
        "SELECT id, item FROM orders ORDER BY id",
    )
    .await;
    assert_eq!(
        restored_rows["rows"],
        json!([[1, "before_failover"], [2, "after_etcd_failover"]])
    );

    restored_node.shutdown().await;
    router.shutdown().await;
    standby.shutdown().await;
}

#[tokio::test]
#[ignore = "requires live etcd v3 server (set SIMPLEDB_TEST_ETCD_ENDPOINTS)"]
async fn test_live_etcd_coord_bootstrap_and_lease_only_mode() {
    let cli = reqwest::Client::new();
    let run_prefix = format!("/simpledb_boot_{}", Uuid::new_v4().simple());
    let data_dir = tempfile::tempdir().unwrap();
    let store_cfg = ObjectStoreConfig::LocalFs {
        root: data_dir.path().to_string_lossy().into(),
    };

    // 1. Start in classic ObjectStore mode (zero etcd), write SQL rows, shut down cleanly.
    {
        let node = start_primary_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            "cell-mig",
            StorageConfig {
                object_store: store_cfg.clone(),
                group_commit_interval_ms: 2,
                ..StorageConfig::default()
            },
            TxnConfig::default(),
            AuthConfig::default(),
            ServerOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            sql_exec(
                &cli,
                &node.url(),
                "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR(64))"
            )
            .await
            .0,
            200
        );
        assert_eq!(
            sql_exec(
                &cli,
                &node.url(),
                "INSERT INTO users VALUES (1, 'alice'), (2, 'bob')"
            )
            .await
            .0,
            200
        );
        node.shutdown().await;
    }

    // 2. Run `coord-bootstrap` into live etcd (zero blob copies!)
    let ec_full = etcd_cfg(&run_prefix, "cell-mig", EtcdCoordMode::Full);
    let report = bootstrap_etcd_from_object_store(&store_cfg, &ec_full, false)
        .await
        .unwrap();
    assert!(report.manifests_registered >= 1 && report.wals_registered >= 1);
    // Double-bootstrap without --force MUST be rejected to protect active clusters; `--force` cleanly wipes & re-bootstraps (P1-12)!
    assert!(
        bootstrap_etcd_from_object_store(&store_cfg, &ec_full, false)
            .await
            .is_err()
    );
    let forced = bootstrap_etcd_from_object_store(&store_cfg, &ec_full, true)
        .await
        .unwrap();
    assert_eq!(forced.manifest_id, report.manifest_id);

    // 3. Reopen the SAME storage directory in `Etcd(Full)` mode -> all old data readable + new writes succeed!
    let node_etcd = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-mig",
        StorageConfig {
            object_store: store_cfg.clone(),
            group_commit_interval_ms: 2,
            coordinator: CoordinatorConfig::Etcd(ec_full),
            ..StorageConfig::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        sql_exec(
            &cli,
            &node_etcd.url(),
            "INSERT INTO users VALUES (3, 'charlie')"
        )
        .await
        .0,
        200
    );
    let (_, sel) = sql_exec(
        &cli,
        &node_etcd.url(),
        "SELECT id, name FROM users ORDER BY id",
    )
    .await;
    assert_eq!(
        sel["rows"],
        json!([[1, "alice"], [2, "bob"], [3, "charlie"]])
    );
    node_etcd.shutdown().await;

    // 4. Verify `Etcd(LeaseOnly)` mode on a fresh directory (etcd HA Lease + classic ObjectStore WAL/Manifest)
    let lo_dir = tempfile::tempdir().unwrap();
    let ec_lo = etcd_cfg(&run_prefix, "cell-lo", EtcdCoordMode::LeaseOnly);
    let lo_node = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "cell-lo",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: lo_dir.path().to_string_lossy().into(),
            },
            group_commit_interval_ms: 2,
            coordinator: CoordinatorConfig::Etcd(ec_lo.clone()),
            ..StorageConfig::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
        ServerOptions {
            ha: Some(HaConfig {
                enabled: true,
                node_id: "lo-p1".into(),
                lease_ttl_ms: 2000,
                ..HaConfig::default()
            }),
            ..ServerOptions::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        sql_exec(
            &cli,
            &lo_node.url(),
            "CREATE TABLE t_lo (id BIGINT PRIMARY KEY)"
        )
        .await
        .0,
        200
    );
    assert_eq!(
        sql_exec(&cli, &lo_node.url(), "INSERT INTO t_lo VALUES (42)")
            .await
            .0,
        200
    );
    let (_, lo_sel) = sql_exec(&cli, &lo_node.url(), "SELECT id FROM t_lo").await;
    assert_eq!(lo_sel["rows"], json!([[42]]));
    lo_node.shutdown().await;
}
