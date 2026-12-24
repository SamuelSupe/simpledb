//! Reproducible release-mode benchmark harness for 100x+ SQL / DML / Join / Index optimizations.
//! Run inside OrbStack with:
//! `cargo test --release --locked -p simpledb-bin --test perf_100x_bench -- --ignored --nocapture`
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Datum, Durability, TenantContext};
use simpledb_server::start_primary_node;
use simpledb_sql::QueryRequestOpts;
use std::time::Instant;

fn opt(dur: Durability) -> QueryRequestOpts {
    QueryRequestOpts { durability: dur, ..Default::default() }
}

#[test]
#[ignore = "manual release perf benchmark"]
fn bench_100x_workloads() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
    rt.block_on(async move {
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..StorageConfig::default()
        };
        let node = start_primary_node(
            "127.0.0.1:0".parse().unwrap(),
            "perf100x",
            scfg,
            TxnConfig::default(),
            AuthConfig::default(),
        )
        .await
        .unwrap();
        let (sql, mut t) = (node.state.sql(), TenantContext::default_tenant());
        t.quota.max_query_memory_bytes = 512 << 20;
        t.quota.max_tenant_memory_bytes = 512 << 20;
        t.quota.max_scan_rows = 1_000_000;
        let exec = |q: &str| {
            let sql = sql.clone();
            let t = t.clone();
            let q = q.to_owned();
            async move { sql.execute(&t, opt(Durability::Async), &q, &[]).await.unwrap() }
        };

        // ---------------------------------------------------------------
        // W1: Composite Tuple IN (40,000 rows, 400 tuples) — Indexed & Unindexed
        // ---------------------------------------------------------------
        exec("CREATE TABLE order_items (order_id BIGINT, item_id INT, qty INT, payload VARCHAR(32), PRIMARY KEY (order_id, item_id))").await;
        for chunk in 0..40 {
            let mut vals = Vec::with_capacity(1000);
            for j in 0..1000 {
                let id = chunk * 1000 + j;
                let oid = id / 4;
                let iid = (id % 4) + 1;
                let qty = (id % 5000) + 1;
                vals.push(format!("({oid},{iid},{qty},'p{id}')"));
            }
            exec(&format!("INSERT INTO order_items VALUES {}", vals.join(","))).await;
        }
        let mut idx_tuples = Vec::with_capacity(400);
        let mut unidx_tuples = Vec::with_capacity(400);
        for k in 0..400 {
            idx_tuples.push(format!("({}, {})", k * 25, (k % 4) + 1));
            unidx_tuples.push(format!("({}, {})", k * 10 + 1, (k % 4) + 1));
        }
        let q_w1a = format!("SELECT COUNT(*) FROM order_items WHERE (order_id, item_id) IN ({})", idx_tuples.join(","));
        let q_w1b = format!("SELECT COUNT(*) FROM order_items WHERE (qty, item_id) IN ({})", unidx_tuples.join(","));
        let r1a = exec(&q_w1a).await;
        assert_eq!(r1a.rows[0][0], Datum::Int64(400));
        let t0 = Instant::now();
        for _ in 0..3 { let r = exec(&q_w1a).await; assert_eq!(r.rows[0][0], Datum::Int64(400)); }
        let w1a_ms = t0.elapsed().as_secs_f64() * 1000.0 / 3.0;

        let r1b = exec(&q_w1b).await;
        let expected_1b = r1b.rows[0][0].clone();
        let t0 = Instant::now();
        for _ in 0..3 { let r = exec(&q_w1b).await; assert_eq!(r.rows[0][0], expected_1b); }
        let w1b_ms = t0.elapsed().as_secs_f64() * 1000.0 / 3.0;

        // ---------------------------------------------------------------
        // W2: Parent DELETE ... ON DELETE CASCADE (2,000 parents, 8,000 children)
        // ---------------------------------------------------------------
        exec("CREATE TABLE fk_parent (id BIGINT PRIMARY KEY, grp INT)").await;
        exec("CREATE TABLE fk_child (id BIGINT PRIMARY KEY, pid BIGINT, INDEX idx_pid (pid), FOREIGN KEY (pid) REFERENCES fk_parent(id) ON DELETE CASCADE)").await;
        for chunk in 0..3 {
            let mut vals = Vec::with_capacity(1000);
            for j in 0..1000 {
                let id = chunk * 1000 + j + 1;
                let grp = if id <= 2000 { 1 } else { 2 };
                vals.push(format!("({id},{grp})"));
            }
            exec(&format!("INSERT INTO fk_parent VALUES {}", vals.join(","))).await;
        }
        for chunk in 0..12 {
            let mut vals = Vec::with_capacity(1000);
            for j in 0..1000 {
                let cid = chunk * 1000 + j + 1;
                let pid = (cid - 1) / 4 + 1;
                vals.push(format!("({cid},{pid})"));
            }
            exec(&format!("INSERT INTO fk_child VALUES {}", vals.join(","))).await;
        }
        let t0 = Instant::now();
        let del_r = exec("DELETE FROM fk_parent WHERE grp = 1").await;
        let w2_ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(del_r.rows_affected, 2000);
        let rem_c = exec("SELECT COUNT(*) FROM fk_child").await;
        assert_eq!(rem_c.rows[0][0], Datum::Int64(4000));

        // ---------------------------------------------------------------
        // W3a: 3-table comma join (`FROM a, b, c WHERE a.id = c.a_id AND b.id = c.b_id`)
        // ---------------------------------------------------------------
        exec("CREATE TABLE ja (id INT PRIMARY KEY, v INT)").await;
        exec("CREATE TABLE jb (id INT PRIMARY KEY, v INT)").await;
        exec("CREATE TABLE jc (id INT PRIMARY KEY, a_id INT, b_id INT, INDEX idx_a (a_id))").await;
        exec(&format!("INSERT INTO ja VALUES {}", (1..=600).map(|i| format!("({i},{i})")).collect::<Vec<_>>().join(","))).await;
        exec(&format!("INSERT INTO jb VALUES {}", (1..=600).map(|i| format!("({i},{i})")).collect::<Vec<_>>().join(","))).await;
        for chunk in 0..2 {
            let vals: Vec<String> = (1..=1000).map(|j| {
                let id = chunk * 1000 + j;
                format!("({id},{},{})", (id % 600) + 1, ((id * 7) % 600) + 1)
            }).collect();
            exec(&format!("INSERT INTO jc VALUES {}", vals.join(","))).await;
        }
        let q_w3a = "SELECT COUNT(*) FROM ja, jb, jc WHERE ja.id = jc.a_id AND jb.id = jc.b_id";
        let r3a = exec(q_w3a).await;
        assert_eq!(r3a.rows[0][0], Datum::Int64(2000));
        let t0 = Instant::now();
        for _ in 0..3 { let r = exec(q_w3a).await; assert_eq!(r.rows[0][0], Datum::Int64(2000)); }
        let w3a_ms = t0.elapsed().as_secs_f64() * 1000.0 / 3.0;

        // ---------------------------------------------------------------
        // W3b & W3c: JOIN with DATE pushdown + INLJ, and JOIN USING
        // ---------------------------------------------------------------
        exec("CREATE TABLE orders (o_key INT PRIMARY KEY, o_date DATE, cust INT, INDEX idx_od (o_date))").await;
        exec("CREATE TABLE lineitem (l_key INT PRIMARY KEY, o_key INT, qty INT, INDEX idx_lo (o_key))").await;
        for chunk in 0..20 {
            let vals: Vec<String> = (0..1000).map(|j| {
                let ok = chunk * 1000 + j + 1;
                let dt = if ok > 19980 { "2025-12-25" } else { "2024-06-15" };
                format!("({ok},'{dt}',{})", ok % 500)
            }).collect();
            exec(&format!("INSERT INTO orders VALUES {}", vals.join(","))).await;
        }
        for chunk in 0..60 {
            let vals: Vec<String> = (0..1000).map(|j| {
                let lk = chunk * 1000 + j + 1;
                let ok = (lk - 1) / 3 + 1;
                format!("({lk},{ok},{})", (lk % 10) + 1)
            }).collect();
            exec(&format!("INSERT INTO lineitem VALUES {}", vals.join(","))).await;
        }
        exec("ANALYZE TABLE orders").await;
        exec("ANALYZE TABLE lineitem").await;
        let q_w3b = "SELECT COUNT(*), SUM(l.qty) FROM orders o JOIN lineitem l ON o.o_key = l.o_key WHERE o.o_date >= DATE '2025-12-20'";
        let r3b = exec(q_w3b).await;
        assert_eq!(r3b.rows[0][0], Datum::Int64(60));
        let t0 = Instant::now();
        for _ in 0..5 { let r = exec(q_w3b).await; assert_eq!(r.rows[0][0], Datum::Int64(60)); }
        let w3b_ms = t0.elapsed().as_secs_f64() * 1000.0 / 5.0;

        let q_w3c = "SELECT o_key, qty FROM orders JOIN lineitem USING (o_key) WHERE o_key = 42";
        let r3c = exec(q_w3c).await;
        assert_eq!(r3c.rows.len(), 3);
        let t0 = Instant::now();
        for _ in 0..10 { let r = exec(q_w3c).await; assert_eq!(r.rows.len(), 3); }
        let w3c_ms = t0.elapsed().as_secs_f64() * 1000.0 / 10.0;

        // ---------------------------------------------------------------
        // W4: GROUP BY ... HAVING (40,000 rows, 2,000 groups)
        // ---------------------------------------------------------------
        exec("CREATE TABLE sales (id BIGINT PRIMARY KEY, user_id INT, amt INT)").await;
        for chunk in 0..40 {
            let vals: Vec<String> = (0..1000).map(|j| {
                let id = chunk * 1000 + j + 1;
                format!("({id},{},{})", (id % 2000) + 1, (id % 100) + 1)
            }).collect();
            exec(&format!("INSERT INTO sales VALUES {}", vals.join(","))).await;
        }
        sql.storage().compact_now(0).await.unwrap();
        let q_w4 = "SELECT user_id, COUNT(*), SUM(amt) FROM sales GROUP BY user_id HAVING COUNT(*) >= 15 ORDER BY SUM(amt) DESC LIMIT 20";
        let r4 = exec(q_w4).await;
        assert_eq!(r4.rows.len(), 20);
        let t0 = Instant::now();
        for _ in 0..5 { let r = exec(q_w4).await; assert_eq!(r.rows.len(), 20); }
        let w4_ms = t0.elapsed().as_secs_f64() * 1000.0 / 5.0;

        // ---------------------------------------------------------------
        // W5: Cross-Column OR Index Merge (`WHERE buyer_id = 42 OR seller_id = 42`)
        // ---------------------------------------------------------------
        exec("CREATE TABLE trades (id INT PRIMARY KEY, buyer_id INT, seller_id INT, amt INT, INDEX idx_b (buyer_id), INDEX idx_s (seller_id))").await;
        for chunk in 0..40 {
            let vals: Vec<String> = (0..1000).map(|j| {
                let id = chunk * 1000 + j + 1;
                format!("({id},{},{},{})", (id % 10000) + 1, ((id * 13) % 10000) + 1, (id % 500) + 1)
            }).collect();
            exec(&format!("INSERT INTO trades VALUES {}", vals.join(","))).await;
        }
        exec("ANALYZE TABLE trades").await;
        let q_w5 = "SELECT id, amt FROM trades WHERE buyer_id = 42 OR seller_id = 42";
        let r5 = exec(q_w5).await;
        let exp_w5 = r5.rows.len();
        assert!(exp_w5 > 0 && exp_w5 < 50);
        let t0 = Instant::now();
        for _ in 0..10 { let r = exec(q_w5).await; assert_eq!(r.rows.len(), exp_w5); }
        let w5_ms = t0.elapsed().as_secs_f64() * 1000.0 / 10.0;

        // ---------------------------------------------------------------
        // W6: GROUP BY JSON_EXTRACT(...) (10,000 rows, already fixed from O(N^2) -> O(N)!)
        // ---------------------------------------------------------------
        exec("CREATE TABLE jev (id INT PRIMARY KEY, doc JSON)").await;
        for chunk in 0..10 {
            let vals: Vec<String> = (0..1000).map(|j| {
                let id = chunk * 1000 + j + 1;
                format!(r#"({id}, '{{"k":"u_{id}"}}')"#)
            }).collect();
            exec(&format!("INSERT INTO jev VALUES {}", vals.join(","))).await;
        }
        let q_w6 = "SELECT JSON_EXTRACT(doc, '$.k'), COUNT(*) FROM jev GROUP BY JSON_EXTRACT(doc, '$.k')";
        let t0 = Instant::now();
        let r6 = exec(q_w6).await;
        let w6_ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(r6.rows.len(), 10_000);

        println!("=== SimpleDB 100x Workload Benchmark ===");
        println!("W1a Composite Tuple IN (Indexed PK, 40K rows x 400): {:>9.3} ms/op", w1a_ms);
        println!("W1b Composite Tuple IN (Unindexed, 40K rows x 400):  {:>9.3} ms/op", w1b_ms);
        println!("W2  Parent DELETE ON DELETE CASCADE (2K -> 8K):      {:>9.3} ms/op", w2_ms);
        println!("W3a 3-Table Comma Join (600 x 600 x 2000):           {:>9.3} ms/op", w3a_ms);
        println!("W3b JOIN + DATE Pushdown + INLJ (20K x 60K):         {:>9.3} ms/op", w3b_ms);
        println!("W3c JOIN USING (o_key) WHERE o_key = 42:             {:>9.3} ms/op", w3c_ms);
        println!("W4  GROUP BY ... HAVING (40K rows, 2K groups):       {:>9.3} ms/op", w4_ms);
        println!("W5  Cross-Column OR Index Merge (40K rows):          {:>9.3} ms/op", w5_ms);
        println!("W6  GROUP BY JSON_EXTRACT (10K unique keys):         {:>9.3} ms/op", w6_ms);

        node.shutdown().await;
    });
}
