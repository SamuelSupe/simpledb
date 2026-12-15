use super::*;

/// Run manually against the same profile and LocalFs configuration on each
/// revision. Print measurements, never assert wall-clock thresholds in CI.
#[tokio::test]
#[ignore = "latency sample, run separately without competing tests"]
async fn bench_distributed_access() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query(
        "CREATE TABLE samples(id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 6",
    )
    .await;
    c.query("CREATE GLOBAL UNIQUE INDEX by_n ON samples(n)")
        .await;
    for batch in 0..16 {
        let values = (batch * 256..(batch + 1) * 256)
            .map(|i| format!("({i},{})", i + 10000))
            .collect::<Vec<_>>()
            .join(",");
        c.query(&format!("INSERT INTO samples VALUES {values}"))
            .await;
    }
    c.query(
        "CREATE TABLE tally(id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    c.query("INSERT INTO tally VALUES(0,0)").await;
    let rt = c.router.state.dist.as_ref().unwrap();
    let sdk = simpledb_sdk::SimpleDbClient::builder(c.url())
        .build()
        .unwrap();
    for (name, sql) in [
        ("point", "SELECT id FROM samples WHERE id=2024"),
        ("global_index", "SELECT id FROM samples WHERE n=12024"),
        ("topk", "SELECT id FROM samples ORDER BY n DESC LIMIT 10"),
        ("sdk_write", "UPDATE tally SET n=n+1 WHERE id=0"),
    ] {
        let mut times = Vec::new();
        for i in 0..55 {
            let start = std::time::Instant::now();
            let out = sdk.query(sql, vec![]).await.unwrap();
            if i >= 5 {
                times.push(start.elapsed().as_micros());
            }
            match name {
                "sdk_write" => assert_eq!(out.rows_affected, 1),
                "topk" => assert_eq!(out.rows.len(), 10),
                _ => assert_eq!(out.rows, vec![vec![Datum::Int64(2024)]]),
            }
        }
        times.sort_unstable();
        println!("SAMPLE {name} p50_us={} p95_us={}", times[24], times[47]);
    }
    assert_eq!(
        c.query("SELECT n FROM tally WHERE id=0").await["rows"],
        json!([[55]])
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM samples").await["rows"],
        json!([[4096]])
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while c.primaries.iter().any(|p| {
            p.state
                .current_runtime()
                .sql
                .storage()
                .lock_table()
                .unwrap()
                .min_active_lock_start_ts()
                .is_some()
        }) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    use std::sync::atomic::Ordering::Relaxed;
    println!(
        "SAMPLE one_phase={} classic={} pending=0",
        rt.tx_1pc_total.load(Relaxed),
        rt.tx_2pc_classic_total.load(Relaxed)
    );
    c.shutdown().await;
}
