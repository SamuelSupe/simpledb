use std::time::Duration;

use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, IsolationLevel, NodeRole};
use simpledb_router::start_router_node;
use simpledb_sdk::{QueryOptions, RetryPolicy, SimpleDbClient, Statement, TxOptions};
use simpledb_server::{start_primary_node, start_replica_node};

#[tokio::test]
async fn rust_sdk_full_oltp_causal_ryw_batch_stream_and_raii_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        replica_poll_interval_ms: 20,
        replica_lsn_wait_timeout_ms: 500,
        ..StorageConfig::default()
    };
    let primary = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "sdk-cell",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig {
            auth_enabled: false,
            admin_token: Some("adm".into()),
        },
    )
    .await
    .unwrap();
    let rep1 = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "sdk-cell",
        scfg.clone(),
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
    )
    .await
    .unwrap();
    let rep2 = start_replica_node(
        "127.0.0.1:0".parse().unwrap(),
        "sdk-cell",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
        Some(primary.url()),
    )
    .await
    .unwrap();
    let router = start_router_node(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![rep1.url(), rep2.url()],
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    let client = SimpleDbClient::builder(router.url())
        .admin_token("adm")
        .retry_policy(RetryPolicy {
            max_retries: 3,
            base_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(200),
        })
        .build()
        .unwrap();

    // 1. DDL + Auto causal X-DB-Min-LSN Read-Your-Writes across Replicas!
    client
        .query(
            "CREATE TABLE orders (id BIGINT PRIMARY KEY, user_name VARCHAR(64), amount BIGINT)",
            vec![],
        )
        .await
        .unwrap();
    let mut replica_hits = 0usize;
    for i in 1..=10i64 {
        let w = client
            .query(
                "INSERT INTO orders (id, user_name, amount) VALUES (?, ?, ?)",
                vec![
                    Datum::Int64(i),
                    Datum::String(format!("u{i}")),
                    Datum::Int64(i * 100),
                ],
            )
            .await
            .unwrap();
        assert_eq!(w.node_role, NodeRole::Primary);
        assert!(client.last_lsn() >= w.lsn);
        let r = client
            .query(
                "SELECT user_name, amount FROM orders WHERE id = ?",
                vec![Datum::Int64(i)],
            )
            .await
            .unwrap();
        assert_eq!(
            r.rows,
            vec![vec![Datum::String(format!("u{i}")), Datum::Int64(i * 100)]]
        );
        if r.node_role == NodeRole::Replica {
            replica_hits += 1;
        }
    }
    assert!(
        replica_hits >= 5,
        "expected causal RYW reads routed to replicas, got {replica_hits}/10"
    );

    // 2. Pipelined query_batch routed to Replicas
    let batch = client
        .query_batch(vec![
            Statement::new(
                "SELECT amount FROM orders WHERE id = ?",
                vec![Datum::Int64(1)],
            ),
            Statement::new(
                "SELECT amount FROM orders WHERE id = ?",
                vec![Datum::Int64(10)],
            ),
        ])
        .await
        .unwrap();
    assert_eq!(batch.node_role, NodeRole::Replica);
    assert_eq!(batch.results[0].rows[0][0], Datum::Int64(100));
    assert_eq!(batch.results[1].rows[0][0], Datum::Int64(1000));

    // 3. Atomic 1-RTT tx_batch
    let tx_b = client
        .tx_batch(
            vec![
                Statement::new(
                    "UPDATE orders SET amount = amount - 50 WHERE id = ?",
                    vec![Datum::Int64(1)],
                ),
                Statement::new(
                    "UPDATE orders SET amount = amount + 50 WHERE id = ?",
                    vec![Datum::Int64(2)],
                ),
            ],
            TxOptions::default(),
        )
        .await
        .unwrap();
    assert!(tx_b.commit_lsn > 0);
    let chk = client
        .query(
            "SELECT amount FROM orders WHERE id IN (1, 2) ORDER BY id ASC",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(
        chk.rows,
        vec![vec![Datum::Int64(50)], vec![Datum::Int64(250)]]
    );

    // 4. NDJSON Streaming
    let stream = client
        .query_stream("SELECT id, amount FROM orders ORDER BY id ASC", vec![])
        .await
        .unwrap();
    assert_eq!(stream.header.columns.len(), 2);
    let streamed_rows = stream.collect_all().await.unwrap();
    assert_eq!(streamed_rows.len(), 10);

    // 5. High-level transaction() helper + auto commit
    let val = client
        .transaction(
            TxOptions {
                isolation: Some(IsolationLevel::StrictSnapshot),
                ..TxOptions::default()
            },
            |mut tx| async move {
                tx.query("UPDATE orders SET amount = 999 WHERE id = 3", vec![])
                    .await?;
                let r = tx
                    .query("SELECT amount FROM orders WHERE id = 3", vec![])
                    .await?;
                Ok((tx, r.rows[0][0].clone()))
            },
        )
        .await
        .unwrap();
    assert_eq!(val, Datum::Int64(999));

    // 6. RAII auto-rollback on Drop when TransactionHandle is dropped uncommitted!
    {
        let mut tx = client.begin_tx(TxOptions::default()).await.unwrap();
        tx.query("UPDATE orders SET amount = 7777 WHERE id = 4", vec![])
            .await
            .unwrap();
        // drop without commit!
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let active = client.admin_diagnostics("txns").await.unwrap();
    assert_eq!(active["active_count"], 0);
    let after_drop = client
        .query_with_opts(
            "SELECT amount FROM orders WHERE id = 4",
            vec![],
            QueryOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(after_drop.rows[0][0], Datum::Int64(400));

    // 7. Explicit idempotency key deduplication
    let opts = QueryOptions {
        idempotency_key: Some("sdk-idem-001".into()),
        ..QueryOptions::default()
    };
    client
        .query_with_opts(
            "UPDATE orders SET amount = amount + 10 WHERE id = 5",
            vec![],
            opts.clone(),
        )
        .await
        .unwrap();
    client
        .query_with_opts(
            "UPDATE orders SET amount = amount + 10 WHERE id = 5",
            vec![],
            opts,
        )
        .await
        .unwrap();
    let after_idem = client
        .query("SELECT amount FROM orders WHERE id = 5", vec![])
        .await
        .unwrap();
    assert_eq!(after_idem.rows[0][0], Datum::Int64(510));

    router.shutdown().await;
    rep2.shutdown().await;
    rep1.shutdown().await;
    primary.shutdown().await;
}
