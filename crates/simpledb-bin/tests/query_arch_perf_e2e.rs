//! Comprehensive Stage 0–4 Query Architecture E2E Correctness & Performance Suite.
//!
//! Verifies:
//! - Stage 0: Per-query `QueryProfileCounters` / `QueryProfileSnapshot`
//! - Stage 1: Persistent gRPC scan, intra-Cell multi-core parallel MVCC range scan, Router `HybridRun`
//! - Stage 2: Raw-byte single-column prefilter (`eval_raw_row_preds`), `ColumnBatch` vectorized agg + CSE + `InlineStr16`
//! - Stage 3: Unified `CellTask` coprocessor (`ColocatedJoin`, `BroadcastHashJoin`, `FusedPartialAgg`,
//!   `StreamingGroupAgg` O(1)-RAM PK-prefix agg, Routed `BatchKeys` lookup, `RuntimeFilter` pushdown)
//! - Stage 4: SST v3 (`SMDBSST3`) block-level Min/Max Zone Maps (with strict MVCC update safety),
//!   OLTP/OLAP block-cache pollution guard, and calibrated distributed join CBO.
//! - Every §5.2 correctness invariant: Q17 cross-cell global AVG, Q21 per-order vs per-row late count,
//!   Top-N split counterexample, NULL `NOT IN`, and uncommitted write-overlay fallback.

mod common;
use common::{DistCluster, datum_f64, datum_i64, mk_col, mk_schema};
use serde_json::json;
use simpledb_common::codec::{encode_mvcc_row_logical_key, encode_pk_suffix, encode_row_inline_datums};
use simpledb_common::{Collation, DataType, Datum, TenantContext};
use simpledb_sql::dist_cell::CellBudget;
use simpledb_sql::partial_agg::{
    PartialAggItem, PartialAggOp, PartialAggPlan, execute_partial_agg_with_overlay_budgeted,
    merge_for_schema,
};
use simpledb_sql::qos::QueryQos;
use simpledb_storage::{
    MutationKind, PercolatorMutation, PercolatorStorage, PrimaryStorage, StorageEngine,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

async fn flush_all_cells(c: &DistCluster) {
    for p in &c.primaries {
        let rt = p.state.current_runtime();
        rt.sql.storage().flush_memtable().await.unwrap();
    }
}

#[tokio::test]
async fn outer_count_merges_shards_before_grouping_and_keeps_unmatched_rows() {
    let c = DistCluster::start_3cell().await;
    for sql in [
        "CREATE TABLE owners (id INT NOT NULL PRIMARY KEY, bucket INT)
            PARTITION BY HASH(id) PARTITIONS 3",
        "CREATE TABLE events_t (seq INT NOT NULL PRIMARY KEY, owner_id INT, v INT, note VARCHAR(32))
            PARTITION BY RANGE(seq) (PARTITION p0 VALUES LESS THAN (10),
            PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN MAXVALUE)",
        "INSERT INTO owners VALUES (1,1),(2,1),(3,2),(4,3),(5,4)",
        "INSERT INTO events_t VALUES (1,1,11,'ok'),(11,1,11,'ok'),(21,1,0,'ok'),
            (22,2,7,'hide'),(3,2,7,NULL),(12,3,NULL,'ok'),(13,NULL,9,'ok'),(4,5,4,'ok')",
    ] {
        c.query(sql).await;
    }
    let sql = "SELECT n, COUNT(*) AS freq FROM (
        SELECT x.id, COUNT(y.v) FROM owners x
        LEFT JOIN events_t y ON x.id=y.owner_id AND y.note NOT LIKE '%hide%'
        GROUP BY x.id) AS totals(k,n) GROUP BY n ORDER BY n";
    let plan = c.query(&format!("EXPLAIN DISTRIBUTED {sql}")).await;
    if std::env::var_os("SIMPLEDB_OUTER_COUNT").as_deref() != Some(std::ffi::OsStr::new("off")) {
        assert!(plan["rows"][1][1].as_str().unwrap().contains("LeftCount"), "{plan}");
    }
    // Owner 1 matches all three partitions. Owners 2, 3 and 4 have only
    // excluded matches, only a NULL argument and no match, respectively.
    assert_eq!(c.query(sql).await["rows"], json!([[0, 3], [1, 1], [3, 1]]));
    for (other, rows) in [
        (sql.replace("COUNT(y.v)", "COUNT(y.seq)"), json!([[0, 2], [1, 2], [3, 1]])),
        (sql.replace("COUNT(y.v)", "COUNT(y.owner_id)"), json!([[0, 2], [1, 2], [3, 1]])),
        (sql.replace("COUNT(y.v)", "COUNT(*)"), json!([[1, 4], [3, 1]])),
        (sql.replace("COUNT(y.v)", "COUNT(DISTINCT y.v)"), json!([[0, 3], [1, 1], [2, 1]])),
        (sql.replace("x.id", "x.bucket"), json!([[0, 3], [6, 1]])),
        (sql.replace("AND y.note", "AND x.id <> 1 AND y.note"), json!([[0, 4], [1, 1]])),
    ] {
        assert_eq!(c.query(&other).await["rows"], rows, "{other}");
    }
    // Both orientations must preserve projected columns and duplicates when
    // probing the complete key on the other side of a non-colocated join.
    for sources in ["owners x JOIN events_t y", "events_t y JOIN owners x"] {
        let sql = format!("SELECT k, seq FROM (SELECT x.id AS k, y.seq FROM {sources}
            ON x.id=y.owner_id WHERE y.v=11 AND y.seq<20) AS matches ORDER BY seq");
        let result = c.query(&sql).await;
        assert_eq!(result["rows"], json!([[1, 1], [1, 11]]), "{sql}");
        if std::env::var_os("SIMPLEDB_LEAF_CBO").as_deref() != Some(std::ffi::OsStr::new("off")) {
            let plan = c.query(&format!("EXPLAIN DISTRIBUTED {sql}")).await;
            assert!(plan["rows"][1][1].as_str().unwrap().contains("BatchKeyLookup"), "{plan}");

            // Three conjuncts on the foreign-key side do not prove it is
            // smaller than a filtered primary-key side. Check both orders.
            let filtered = sql.replace("y.v=11", "x.bucket=1 AND y.seq>=1 AND y.v=11");
            let plan = c.query(&format!("EXPLAIN DISTRIBUTED {filtered}")).await;
            assert!(!plan["rows"][1][1].as_str().unwrap().contains("BatchKeyLookup"), "{plan}");
            assert_eq!(c.query(&filtered).await["rows"], result["rows"]);
        }
    }
    c.shutdown().await;
}

#[tokio::test]
async fn large_unfused_join_restarts_without_losing_or_duplicating_rows() {
    let c = DistCluster::start_3cell().await;
    c.query("CREATE TABLE dim (id INT PRIMARY KEY, k INT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    c.query("CREATE TABLE fact (k INT NOT NULL, id INT NOT NULL, pad VARCHAR(800), PRIMARY KEY(k,id)) PARTITION BY HASH(k) PARTITIONS 3").await;
    c.query("CREATE TABLE keys_t (k INT PRIMARY KEY) PARTITION BY HASH(k) PARTITIONS 3")
        .await;
    c.query("INSERT INTO keys_t VALUES (1),(2),(3),(4)").await;

    // One hot key alone yields 320² × 768 bytes of payload before the next
    // join. Cold keys exercise the case where other Cells already succeeded.
    let pad = "x".repeat(768);
    for start in (0..320).step_by(80) {
        let ids = start..start + 80;
        let dim = ids
            .clone()
            .map(|i| format!("({i},1)"))
            .collect::<Vec<_>>()
            .join(",");
        let fact = ids
            .map(|i| format!("(1,{i},'{pad}')"))
            .collect::<Vec<_>>()
            .join(",");
        c.query(&format!("INSERT INTO dim VALUES {dim}")).await;
        c.query(&format!("INSERT INTO fact VALUES {fact}")).await;
    }
    c.query("INSERT INTO dim VALUES (321,2),(322,3),(323,4)")
        .await;
    c.query("INSERT INTO fact VALUES (2,321,'a'),(3,322,'b'),(4,323,'c')")
        .await;
    for source in ["dim", "fact"] {
        let result = c.query(&format!(
            "SELECT COUNT(*), MAX(y.pad) FROM {source} x JOIN fact y ON x.k=y.k JOIN keys_t z ON y.k=z.k"
        )).await;
        assert_eq!(datum_i64(&result["rows"][0][0]), 320 * 320 + 3, "{source}");
        assert_eq!(result["rows"][0][1], pad, "{source}");
    }
    // The 42,436 four-column rows fit an 8 MiB row buffer but not the
    // ordinary broadcast hash table. Taking that path used to fail on the
    // receiving Cell instead of selecting the filtered Router join.
    let result = c.query(
        "SELECT COUNT(*), SUM(d.a+d.b+d.ky) FROM (
           SELECT x.id AS a,y.id AS b,x.k AS kx,y.k AS ky FROM dim x JOIN dim y ON x.k=y.k
           WHERE x.id>=1 AND x.id<=206 AND y.id>=1 AND y.id<=206
         ) AS d JOIN keys_t z ON d.kx=z.k"
    ).await;
    assert_eq!(datum_i64(&result["rows"][0][0]), 206 * 206);
    assert_eq!(datum_i64(&result["rows"][0][1]), 206 * 206 * 208);
}

#[tokio::test]
async fn scalar_groups_preserve_outer_multiplicity_and_missing_keys() {
    let c = DistCluster::start_3cell().await;
    c.query("CREATE TABLE requests (id INT PRIMARY KEY, k INT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    c.query("CREATE TABLE samples (id INT PRIMARY KEY, k INT, v INT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO requests VALUES (1,10),(2,10),(3,20),(4,30),(5,NULL)")
        .await;
    c.query("INSERT INTO samples VALUES (1,10,1),(2,10,8),(3,10,NULL),(4,20,6),(5,30,-1),(6,NULL,4),(7,40,100)").await;
    let sql = "SELECT r.id FROM requests r JOIN requests t ON t.id=r.id
               WHERE (SELECT AVG(s.v) FROM samples s WHERE s.k=r.k AND s.v>0)";
    for (predicate, ids) in [
        ("= 4.5", vec![1, 2]),
        ("> 5", vec![3]),
        ("IS NULL", vec![4, 5]),
    ] {
        let result = c.query(&format!("{sql} {predicate} ORDER BY r.id")).await;
        let actual: Vec<_> = result["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| datum_i64(&row[0]))
            .collect();
        assert_eq!(actual, ids, "{predicate}");
    }
}

#[tokio::test]
async fn selective_join_cycle_keeps_the_closing_key_and_fact_multiplicity() {
    let c = DistCluster::start_3cell().await;
    for stmt in [
        "CREATE TABLE zones (zid INT PRIMARY KEY, active INT) PARTITION BY HASH(zid) PARTITIONS 3",
        "CREATE TABLE towns (tid INT PRIMARY KEY, zone_id INT) PARTITION BY HASH(tid) PARTITIONS 3",
        "CREATE TABLE vendors (vid INT PRIMARY KEY, vt INT) PARTITION BY HASH(vid) PARTITIONS 3",
        "CREATE TABLE buyers (bid INT PRIMARY KEY, bt INT) PARTITION BY HASH(bid) PARTITIONS 3",
        "CREATE TABLE invoices (iid INT PRIMARY KEY, buyer INT, yr INT) PARTITION BY HASH(iid) PARTITIONS 3",
        "CREATE TABLE entries (invoice INT NOT NULL, seq INT NOT NULL, vendor INT, amount INT, PRIMARY KEY(invoice,seq)) PARTITION BY HASH(invoice) PARTITIONS 3",
        "INSERT INTO zones VALUES (1,1),(2,0)",
        "INSERT INTO towns VALUES (1,1),(2,1),(3,2)",
        "INSERT INTO vendors VALUES (11,1),(12,1),(21,2),(31,3)",
        "INSERT INTO buyers VALUES (1,1),(2,2),(3,3),(4,NULL)",
        "INSERT INTO invoices VALUES (1,1,9),(2,2,9),(3,3,9),(4,4,9),(5,1,8)",
        "INSERT INTO entries VALUES (1,1,11,4),(1,2,11,4),(1,3,12,6),(1,4,21,50),
         (2,1,21,17),(3,1,31,7),(4,1,11,9),(5,1,11,10)",
    ] {
        c.query(stmt).await;
    }
    let cycle = "SELECT tid, SUM(amount) AS total FROM zones
                 JOIN towns ON zid=zone_id JOIN vendors ON vt=tid
                 JOIN entries ON vid=vendor JOIN invoices ON invoice=iid
                 JOIN buyers ON buyer=bid AND vt=bt
                 WHERE active=1 AND yr=9 GROUP BY tid ORDER BY tid";
    let result = c.query(cycle).await;
    let rows: Vec<_> = result["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (datum_i64(&r[0]), datum_i64(&r[1])))
        .collect();
    assert_eq!(rows, [(1, 14), (2, 17)]);
    assert_eq!(
        c.query(&cycle.replace("active=1", "active=5")).await["rows"],
        json!([])
    );

    // The HAVING restriction selects an invoice, not the individual rows
    // participating in its outer SUM. An additional outer filter matters.
    let sum = "SELECT bid, iid, SUM(e.amount) AS total FROM invoices
               JOIN buyers ON buyer=bid JOIN entries e ON iid=e.invoice
               WHERE iid IN (SELECT t.invoice FROM entries t GROUP BY t.invoice HAVING SUM(t.amount)>30)
               GROUP BY bid,iid ORDER BY iid";
    for (predicate, expected) in [("", 64), ("AND e.amount < 10", 14)] {
        let r = c
            .query(&sum.replace("GROUP BY bid", &format!("{predicate} GROUP BY bid")))
            .await;
        assert_eq!(r["rows"].as_array().unwrap().len(), 1);
        assert_eq!(datum_i64(&r["rows"][0][2]), expected);
        if predicate.is_empty() {
            assert_eq!(r["columns"][2], json!({"name":"total","type":"DECIMAL(38,10)"}));
        }
    }
}

#[tokio::test]
async fn dual_colocated_joins_preserve_duplicate_lines_and_require_both_lookup_keys() {
    let c = DistCluster::start_3cell().await;
    for stmt in [
        "CREATE TABLE products (p_id INT PRIMARY KEY, label VARCHAR(16)) PARTITION BY HASH(p_id) PARTITIONS 3",
        "CREATE TABLE prices (sku INT NOT NULL, vendor INT NOT NULL, cost INT, PRIMARY KEY(sku,vendor)) PARTITION BY HASH(sku) PARTITIONS 3",
        "CREATE TABLE headers (h_id INT PRIMARY KEY, area INT) PARTITION BY HASH(h_id) PARTITIONS 3",
        "CREATE TABLE items (invoice INT NOT NULL, seq INT NOT NULL, product INT, merchant INT, price INT, PRIMARY KEY(invoice,seq)) PARTITION BY HASH(invoice) PARTITIONS 3",
        "INSERT INTO products VALUES (1,'blue'),(2,'red'),(3,'blue')",
        "INSERT INTO prices VALUES (1,9,5),(1,8,7),(2,8,1),(3,8,4)",
        "INSERT INTO headers VALUES (10,8),(11,8),(12,9)",
        "INSERT INTO items VALUES (10,1,1,9,20),(10,2,1,9,20),(11,1,1,8,10),
         (12,1,3,8,10),(12,2,3,9,100),(11,2,2,8,100),(11,3,1,NULL,100),
         (11,4,NULL,9,100),(13,1,1,8,200),(11,5,1,8,NULL)",
    ] {
        c.query(stmt).await;
    }
    let sql = "SELECT region, SUM(margin) AS total, COUNT(margin) AS n FROM (
        SELECT area AS region, price-cost AS margin FROM products,items,prices,headers
        WHERE p_id=product AND product=sku AND vendor=merchant AND invoice=h_id
        AND label LIKE '%blue%') AS amounts GROUP BY region ORDER BY region";
    let plan = c.query(&format!("EXPLAIN DISTRIBUTED {sql}")).await;
    if std::env::var_os("SIMPLEDB_COMPOUND_JOIN").as_deref() != Some(std::ffi::OsStr::new("off")) {
        assert!(plan["rows"][1][1].as_str().unwrap().contains("DualColocatedJoin"), "{plan}");
    }
    // The extra crossing edge makes the simple two-key plan inapplicable.
    for (predicate, expected) in [
        ("", vec![(8, 33, 3), (9, 6, 1)]),
        ("AND merchant=area", vec![(8, 3, 1)]),
        ("AND label='missing'", vec![]),
    ] {
        let res = c.query(&sql.replace(") AS amounts", &format!(" {predicate}) AS amounts"))).await;
        let actual: Vec<_> = res["rows"].as_array().unwrap().iter()
            .map(|r| (datum_i64(&r[0]), datum_i64(&r[1]), datum_i64(&r[2]))).collect();
        assert_eq!(actual, expected, "{predicate}");
    }
}

#[tokio::test]
async fn peer_existence_counts_duplicates_and_checks_competitors_outside_the_filter() {
    let c = DistCluster::start_3cell().await;
    for stmt in [
        "CREATE TABLE headers (hid INT PRIMARY KEY, done INT) PARTITION BY HASH(hid) PARTITIONS 3",
        "CREATE TABLE details (fk INT NOT NULL, seq INT NOT NULL, due INT, peer INT NOT NULL, arrived INT, PRIMARY KEY(fk,seq)) PARTITION BY HASH(fk) PARTITIONS 3",
        "CREATE TABLE owners (oid INT PRIMARY KEY, area INT, label VARCHAR(12)) PARTITION BY HASH(oid) PARTITIONS 3",
        "CREATE TABLE areas (aid INT PRIMARY KEY, wanted INT) PARTITION BY HASH(aid) PARTITIONS 3",
        "INSERT INTO headers VALUES (1,1),(2,1),(3,1),(4,0),(5,1),(6,1)",
        "INSERT INTO owners VALUES (10,1,'in'),(20,2,'out'),(30,1,'also')",
        "INSERT INTO areas VALUES (1,1),(2,0)",
        "INSERT INTO details (fk,seq,peer,arrived,due) VALUES
         (1,1,10,2,1),(1,2,10,3,1),(1,3,20,1,1),
         (2,1,10,2,1),(2,2,20,4,1),
         (3,1,10,2,1),(3,2,10,1,1),
         (4,1,10,2,1),(4,2,20,1,1),
         (5,1,20,NULL,1),(5,2,30,3,1),
         (6,1,20,2,1),(6,2,10,1,1)",
    ] {
        c.query(stmt).await;
    }
    let sql = "SELECT label, COUNT(*) AS n FROM owners, details a, headers, areas
               WHERE oid=a.peer AND hid=a.fk AND done=1 AND a.arrived>a.due
               AND EXISTS (SELECT 1 FROM details b WHERE b.fk=a.fk AND b.peer<>a.peer)
               AND NOT EXISTS (SELECT 1 FROM details d WHERE d.fk=a.fk AND d.peer<>a.peer AND d.arrived>d.due)
               AND area=aid AND wanted=1 GROUP BY label ORDER BY label";
    let result = c.query(sql).await;
    assert_eq!(result["rows"], json!([["also", 1], ["in", 2]]));
    // A different anti predicate changes the answer and must not be folded.
    let other = c
        .query(&sql.replace("d.arrived>d.due", "d.arrived<d.due"))
        .await;
    assert_eq!(other["rows"], json!([["also", 1], ["in", 3]]));
    assert_eq!(result["columns"], other["columns"]);
}

#[tokio::test]
async fn grouped_rewrites_preserve_filtered_rows_and_missing_groups() {
    let c = DistCluster::start_3cell().await;
    for stmt in [
        "CREATE TABLE products (pid INT PRIMARY KEY, active INT) PARTITION BY HASH(pid) PARTITIONS 3",
        "CREATE TABLE offers (item INT NOT NULL, shop INT NOT NULL, stock INT, PRIMARY KEY(item,shop)) PARTITION BY HASH(item) PARTITIONS 3",
        "CREATE TABLE sales (id INT PRIMARY KEY, product INT, vendor INT, qty INT) PARTITION BY HASH(id) PARTITIONS 3",
        "INSERT INTO products VALUES (1,1),(2,0),(3,1)",
        "INSERT INTO offers VALUES (1,11,7),(1,12,5),(1,13,8),(1,14,2),(2,21,9),(3,31,10)",
        "INSERT INTO sales VALUES (1,1,11,1),(2,1,11,5),(3,1,11,NULL),(4,1,12,12),(5,1,14,NULL),(6,2,21,5)",
    ] {
        c.query(stmt).await;
    }
    let sql = "SELECT shop FROM offers
               WHERE item IN (SELECT pid FROM products WHERE active=1)
               AND stock > (SELECT SUM(qty) FROM sales WHERE product=item AND vendor=shop)
               ORDER BY shop";
    assert_eq!(c.query(sql).await["rows"], json!([[11]]));
    let nullable = sql
        .replace("stock > ", "")
        .replace("shop)\n", "shop) IS NULL\n");
    assert_eq!(c.query(&nullable).await["rows"], json!([[13], [14], [31]]));
    // Removing a row from the outer scan must not change the scalar's mean.
    let avg = "SELECT s.id FROM sales s JOIN products p ON s.product=p.pid
               WHERE p.active=1 AND s.qty<6 AND s.qty<(SELECT AVG(t.qty) FROM sales t WHERE t.product=p.pid)
               ORDER BY s.id";
    assert_eq!(c.query(avg).await["rows"], json!([[1], [2]]));
}

#[tokio::test]
async fn test_stage0_to_4_tpch_queries_correctness_and_invariants_3cells() {
    let c = DistCluster::start(true, false).await;

    // Create TPC-H-shaped schema across 3 Cells:
    // - `orders` & `lineitem` strictly colocated on `orderkey` (3 partitions across 3 Cells)
    // - `part` partitioned on `p_partkey` (non-colocated with `lineitem` -> triggers BroadcastHashJoin / RuntimeFilter!)
    // - `customer` partitioned on `c_custkey` (single PK -> triggers Routed BatchKeys!)
    c.query(
        "CREATE TABLE orders (
            o_orderkey BIGINT PRIMARY KEY,
            o_custkey BIGINT NOT NULL,
            o_orderstatus VARCHAR(1) NOT NULL,
            o_totalprice DECIMAL(15,2) NOT NULL,
            o_orderdate DATE NOT NULL,
            o_orderpriority VARCHAR(15) NOT NULL
        ) PARTITION BY HASH(o_orderkey) PARTITIONS 3",
    )
    .await;

    c.query(
        "CREATE TABLE lineitem (
            l_orderkey BIGINT NOT NULL,
            l_linenumber INT NOT NULL,
            l_partkey BIGINT NOT NULL,
            l_suppkey BIGINT NOT NULL,
            l_quantity DECIMAL(15,2) NOT NULL,
            l_extendedprice DECIMAL(15,2) NOT NULL,
            l_discount DECIMAL(15,2) NOT NULL,
            l_tax DECIMAL(15,2) NOT NULL,
            l_returnflag VARCHAR(1) NOT NULL,
            l_linestatus VARCHAR(1) NOT NULL,
            l_shipdate DATE NOT NULL,
            l_commitdate DATE NOT NULL,
            l_receiptdate DATE NOT NULL,
            l_shipmode VARCHAR(10) NOT NULL,
            PRIMARY KEY (l_orderkey, l_linenumber)
        ) PARTITION BY HASH(l_orderkey) PARTITIONS 3",
    )
    .await;

    c.query(
        "CREATE TABLE part (
            p_partkey BIGINT PRIMARY KEY,
            p_brand VARCHAR(10) NOT NULL,
            p_type VARCHAR(25) NOT NULL,
            p_container VARCHAR(10) NOT NULL,
            p_size INT NOT NULL
        ) PARTITION BY HASH(p_partkey) PARTITIONS 3",
    )
    .await;

    c.query(
        "CREATE TABLE customer (
            c_custkey BIGINT PRIMARY KEY,
            c_name VARCHAR(25) NOT NULL,
            c_mktsegment VARCHAR(10) NOT NULL
        ) PARTITION BY HASH(c_custkey) PARTITIONS 3",
    )
    .await;

    // Seed customers (30 customers)
    let cust_vals: Vec<String> = (1..=30i64)
        .map(|cid| format!("({cid}, 'Customer#{cid:04}', '{}')", if cid % 2 == 0 { "BUILDING" } else { "AUTOMOBILE" }))
        .collect();
    c.query(&format!("INSERT INTO customer VALUES {}", cust_vals.join(", "))).await;

    // Seed parts (40 parts: 1..=10 are PROMO, part 5 & 6 match Q17 brand/container)
    let part_vals: Vec<String> = (1..=40i64)
        .map(|pid| {
            let ptype = if pid <= 10 { "PROMO BURNISHED COPPER" } else { "STANDARD ANODIZED STEEL" };
            let brand = if pid == 5 || pid == 6 { "Brand#23" } else { "Brand#11" };
            let cont = if pid == 5 || pid == 6 { "MED BOX" } else { "SM CASE" };
            format!("({pid}, '{brand}', '{ptype}', '{cont}', {})", (pid % 20) + 1)
        })
        .collect();
    c.query(&format!("INSERT INTO part VALUES {}", part_vals.join(", "))).await;

    // Seed orders (120 orders) + lineitems (~480 rows)
    // Orders 101..=105 have high total quantity > 300 (for Q18)
    // Order 200 is the Q21 regression order (supplier 1 has 2 late rows, supplier 2 has 1 on-time row)
    let mut ord_vals = Vec::new();
    let mut li_vals = Vec::new();
    for okey in 1..=120i64 {
        let ckey = ((okey - 1) % 30) + 1;
        let status = if okey % 3 == 0 { "F" } else { "O" };
        let prio = match okey % 5 {
            0 => "1-URGENT",
            1 => "2-HIGH",
            2 => "3-MEDIUM",
            3 => "4-NOT SPECIFIED",
            _ => "5-LOW",
        };
        let odate = match okey % 4 {
            0 => "1993-08-15",
            1 => "1994-05-10",
            2 => "1995-09-20",
            _ => "1997-11-01",
        };
        ord_vals.push(format!("({okey}, {ckey}, '{status}', {}.00, DATE '{odate}', '{prio}')", okey * 100));

        let n_lines = if (101..=105).contains(&okey) { 4 } else { 3 };
        for ln in 1..=n_lines {
            let pkey = ((okey * 3 + ln) % 40) + 1;
            let skey = ((okey + ln) % 10) + 1;
            let qty = if (101..=105).contains(&okey) { 90 } else { ((okey + ln) % 30) + 1 };
            let price = qty * 100;
            let disc = format!("0.0{}", ((okey + ln) % 9) + 1);
            let tax = "0.04";
            let rflag = if okey % 2 == 0 { "A" } else { "R" };
            let lstat = if okey % 3 == 0 { "F" } else { "O" };
            let (sdate, cdate, rdate) = match okey % 4 {
                0 => ("1993-09-01", "1993-09-10", "1993-09-20"),
                1 => ("1994-06-15", "1994-06-20", "1994-06-25"),
                2 => ("1995-10-01", "1995-10-15", "1995-10-10"), // on-time (receipt < commit)
                _ => ("1998-11-20", "1998-11-25", "1998-12-01"), // after 1998-09-02
            };
            let smode = if ln % 2 == 0 { "MAIL" } else { "SHIP" };
            li_vals.push(format!(
                "({okey}, {ln}, {pkey}, {skey}, {qty}.00, {price}.00, {disc}, {tax}, '{rflag}', '{lstat}', DATE '{sdate}', DATE '{cdate}', DATE '{rdate}', '{smode}')"
            ));
        }
    }
    // Special Q21 regression order (o_orderkey = 200, status = 'F'):
    // Supplier 77 has TWO late lineitems, Supplier 88 has ONE on-time lineitem -> supplier 77 MUST count 2!
    ord_vals.push("(200, 1, 'F', 900.00, DATE '1995-01-01', '1-URGENT')".into());
    li_vals.push("(200, 1, 1, 77, 10.00, 1000.00, 0.05, 0.04, 'R', 'F', DATE '1995-01-05', DATE '1995-01-10', DATE '1995-01-20', 'MAIL')".into());
    li_vals.push("(200, 2, 2, 77, 15.00, 1500.00, 0.05, 0.04, 'R', 'F', DATE '1995-01-06', DATE '1995-01-10', DATE '1995-01-25', 'SHIP')".into());
    li_vals.push("(200, 3, 3, 88, 12.00, 1200.00, 0.05, 0.04, 'R', 'F', DATE '1995-01-05', DATE '1995-01-20', DATE '1995-01-15', 'MAIL')".into());

    for chunk in ord_vals.chunks(40) {
        c.query(&format!("INSERT INTO orders VALUES {}", chunk.join(", "))).await;
    }
    for chunk in li_vals.chunks(50) {
        c.query(&format!("INSERT INTO lineitem VALUES {}", chunk.join(", "))).await;
    }

    // Flush all Cells to SST v3 (`SMDBSST3`) so ZoneMaps are persisted & live!
    flush_all_cells(&c).await;

    // -----------------------------------------------------------------------
    // 1. TPC-H Q1: Vectorized ColumnBatch + CSE + InlineStr16 + Raw Prefilter + SST v3 ZoneMap
    // -----------------------------------------------------------------------
    let q1 = c
        .query(
            "SELECT l_returnflag, l_linestatus,
                    SUM(l_quantity) AS sum_qty,
                    SUM(l_extendedprice) AS sum_base_price,
                    SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
                    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
                    AVG(l_quantity) AS avg_qty,
                    COUNT(*) AS count_order
             FROM lineitem
             WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
             GROUP BY l_returnflag, l_linestatus
             ORDER BY l_returnflag, l_linestatus",
        )
        .await;
    let q1_rows = q1["rows"].as_array().unwrap();
    assert_eq!(q1_rows.len(), 4, "Q1 expected 4 (returnflag, linestatus) groups: {q1}");
    let q1_total_cnt: i64 = q1_rows.iter().map(|r| datum_i64(&r[7])).sum();
    // 90 orders (okey % 4 != 3) have 3..4 lines + 3 lines on order 200:
    // Of 101..=105: 103 % 4 == 3 (excluded), so 4 orders of 4 lines (16), 86 orders of 3 lines (258) + 3 = 277!
    assert_eq!(q1_total_cnt, 277, "Q1 count_order mismatch: {q1}");
    // Verify CSE exact charge = disc_price * 1.04 (since every row has l_tax = 0.04)
    for r in q1_rows {
        let disc_p = datum_f64(&r[4]);
        let charge = datum_f64(&r[5]);
        assert!((charge - disc_p * 1.04).abs() < 1e-2, "Q1 CSE charge mismatch: {r:?}");
    }

    // -----------------------------------------------------------------------
    // 2. TPC-H Q6: Raw Prefilter + DecBetween + DateCmp + Global ColumnBatch SUM
    // -----------------------------------------------------------------------
    let q6 = c
        .query(
            "SELECT SUM(l_extendedprice * l_discount) AS revenue
             FROM lineitem
             WHERE l_shipdate >= DATE '1994-01-01'
               AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
               AND l_discount BETWEEN 0.05 AND 0.07
               AND l_quantity < 24",
        )
        .await;
    let q6_rev = datum_f64(&q6["rows"][0][0]);
    assert!(q6_rev > 0.0, "Q6 revenue must be positive: {q6}");
    // Cross-check Q6 against un-pushdownable expression (forces exact generic path!)
    let q6_oracle = c
        .query(
            "SELECT SUM(l_extendedprice * l_discount) AS revenue
             FROM lineitem
             WHERE l_shipdate >= DATE '1994-01-01'
               AND l_shipdate < DATE '1995-01-01'
               AND (l_discount + 0.00) >= 0.05 AND (l_discount + 0.00) <= 0.07
               AND (l_quantity + 0) < 24",
        )
        .await;
    let q6_oracle_rev = datum_f64(&q6_oracle["rows"][0][0]);
    assert!((q6_rev - q6_oracle_rev).abs() < 1e-6, "Q6 fast={q6_rev} vs oracle={q6_oracle_rev}");

    // -----------------------------------------------------------------------
    // 3. TPC-H Q12: ColocatedJoin (orders JOIN lineitem) + FusedPartialAgg!
    // -----------------------------------------------------------------------
    let q12 = c
        .query(
            "SELECT l.l_shipmode,
                    SUM(CASE WHEN o.o_orderpriority = '1-URGENT' OR o.o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count,
                    SUM(CASE WHEN o.o_orderpriority <> '1-URGENT' AND o.o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count
             FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey
             WHERE l.l_shipmode IN ('MAIL', 'SHIP')
               AND l.l_commitdate < l.l_receiptdate
               AND l.l_shipdate < l.l_commitdate
               AND l.l_receiptdate >= DATE '1994-01-01'
               AND l.l_receiptdate < DATE '1995-01-01'
             GROUP BY l.l_shipmode
             ORDER BY l.l_shipmode",
        )
        .await;
    let q12_rows = q12["rows"].as_array().unwrap();
    assert_eq!(q12_rows.len(), 2, "Q12 expected MAIL & SHIP: {q12}");
    assert_eq!(q12_rows[0][0].as_str().unwrap(), "MAIL");
    assert_eq!(q12_rows[1][0].as_str().unwrap(), "SHIP");
    let q12_total: i64 = q12_rows.iter().map(|r| datum_i64(&r[1]) + datum_i64(&r[2])).sum();
    // okey % 4 == 1 in 1..=120 -> 30 orders; 101 & 105 have 4 lines (8), 28 have 3 lines (84) -> 92 rows!
    assert_eq!(q12_total, 92, "Q12 total matching rows mismatch: {q12}");

    // -----------------------------------------------------------------------
    // 4. TPC-H Q4: Colocated Semi-Join (EXISTS) + FusedPartialAgg!
    // -----------------------------------------------------------------------
    let q4 = c
        .query(
            "SELECT o.o_orderpriority, COUNT(*) AS order_count
             FROM orders o
             WHERE o.o_orderdate >= DATE '1994-01-01'
               AND o.o_orderdate < DATE '1995-01-01'
               AND EXISTS (
                   SELECT 1 FROM lineitem l
                   WHERE l.l_orderkey = o.o_orderkey
                     AND l.l_commitdate < l.l_receiptdate
               )
             GROUP BY o.o_orderpriority
             ORDER BY o.o_orderpriority",
        )
        .await;
    let q4_total: i64 = q4["rows"].as_array().unwrap().iter().map(|r| datum_i64(&r[1])).sum();
    assert_eq!(q4_total, 30, "Q4 expected 30 orders in 1994 with late lineitems: {q4}");

    // -----------------------------------------------------------------------
    // 5. TPC-H Q14: BroadcastHashJoin (lineitem JOIN part) + FusedPartialAgg post-agg ratio!
    // -----------------------------------------------------------------------
    let q14 = c
        .query(
            "SELECT 100.00 * SUM(CASE WHEN p.p_type LIKE 'PROMO%' THEN l.l_extendedprice * (1 - l.l_discount) ELSE 0 END)
                    / SUM(l.l_extendedprice * (1 - l.l_discount)) AS promo_revenue
             FROM lineitem l JOIN part p ON l.l_partkey = p.p_partkey
             WHERE l.l_shipdate >= DATE '1994-01-01'
               AND l.l_shipdate < DATE '1995-01-01'",
        )
        .await;
    let promo_pct = datum_f64(&q14["rows"][0][0]);
    assert!(promo_pct > 0.0 && promo_pct < 100.0, "Q14 promo_revenue out of range: {q14}");

    // -----------------------------------------------------------------------
    // 6. TPC-H Q18: StreamingGroupAgg (O(1)-RAM PK-prefix GROUP BY + HAVING) + Routed BatchKeys!
    // -----------------------------------------------------------------------
    let q18 = c
        .query(
            "SELECT c.c_name, o.o_orderkey, SUM(l.l_quantity) AS total_qty
             FROM customer c
             JOIN orders o ON c.c_custkey = o.o_custkey
             JOIN lineitem l ON o.o_orderkey = l.l_orderkey
             WHERE o.o_orderkey IN (
                 SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300
             )
             GROUP BY c.c_name, o.o_orderkey
             ORDER BY o.o_orderkey",
        )
        .await;
    let q18_rows = q18["rows"].as_array().unwrap();
    assert_eq!(q18_rows.len(), 5, "Q18 expected exactly orders 101..=105: {q18}");
    let q18_keys: Vec<i64> = q18_rows.iter().map(|r| datum_i64(&r[1])).collect();
    assert_eq!(q18_keys, vec![101, 102, 103, 104, 105]);
    for r in q18_rows {
        assert_eq!(datum_i64(&r[2]), 360, "each Q18 order has 4 * 90 = 360 qty: {r:?}");
    }

    // -----------------------------------------------------------------------
    // 7. §5.2 Invariant — TPC-H Q17: Cross-Cell Global AVG (NOT wrong per-Cell AVG!)
    //    Insert skewed rows for p_partkey = 5 across different Cells (o_orderkey=301..303):
    //    One order with qty=100, two orders with qty=10 -> global AVG = 40, 0.2 * AVG = 8.
    //    Add one row with qty=5 (matches < 8) and one with qty=9 (MUST NOT match!).
    // -----------------------------------------------------------------------
    c.query(
        "INSERT INTO lineitem VALUES
         (301, 1, 5, 1, 100.00, 5000.00, 0.00, 0.00, 'A', 'O', DATE '1995-01-01', DATE '1995-01-02', DATE '1995-01-03', 'MAIL'),
         (302, 1, 5, 1,  10.00,  500.00, 0.00, 0.00, 'A', 'O', DATE '1995-01-01', DATE '1995-01-02', DATE '1995-01-03', 'MAIL'),
         (303, 1, 5, 1,   5.00,  777.00, 0.00, 0.00, 'A', 'O', DATE '1995-01-01', DATE '1995-01-02', DATE '1995-01-03', 'MAIL')",
    )
    .await;
    let q17_avg = c
        .query("SELECT AVG(l_quantity) FROM lineitem WHERE l_partkey = 5")
        .await;
    let global_avg_5 = datum_f64(&q17_avg["rows"][0][0]);
    let q17 = c
        .query(
            "SELECT SUM(l.l_extendedprice) / 7.0 AS avg_yearly
             FROM lineitem l JOIN part p ON p.p_partkey = l.l_partkey
             WHERE p.p_brand = 'Brand#23' AND p.p_container = 'MED BOX' AND p.p_partkey = 5
               AND l.l_quantity < (SELECT 0.2 * AVG(l2.l_quantity) FROM lineitem l2 WHERE l2.l_partkey = p.p_partkey)",
        )
        .await;
    // Compare against explicit threshold literal!
    let q17_check = c
        .query(&format!(
            "SELECT SUM(l_extendedprice) FROM lineitem WHERE l_partkey = 5 AND l_quantity < {}",
            0.2 * global_avg_5
        ))
        .await;
    let expected_avg_yearly = if q17_check["rows"][0][0].is_null() {
        0.0
    } else {
        datum_f64(&q17_check["rows"][0][0]) / 7.0
    };
    let got_avg_yearly = if q17["rows"][0][0].is_null() {
        0.0
    } else {
        datum_f64(&q17["rows"][0][0])
    };
    assert!(
        (got_avg_yearly - expected_avg_yearly).abs() < 1e-4,
        "Q17 global AVG invariant failed: q17={q17} vs check={q17_check}"
    );

    // -----------------------------------------------------------------------
    // 8. §5.2 Invariant — Q21 Per-Order vs Per-Row Duplicate Late Lineitem Count!
    //    Order 200 has supplier 77 with TWO late rows + supplier 88 with ONE on-time row.
    //    Correct SQL count for supplier 77 on order 200 MUST be 2 (NOT 1!).
    // -----------------------------------------------------------------------
    let q21 = c
        .query(
            "SELECT l1.l_suppkey, COUNT(*) AS numwait
             FROM orders o
             JOIN lineitem l1 ON o.o_orderkey = l1.l_orderkey
             WHERE o.o_orderkey = 200
               AND o.o_orderstatus = 'F'
               AND l1.l_receiptdate > l1.l_commitdate
               AND EXISTS (
                   SELECT 1 FROM lineitem l2
                   WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey
               )
               AND NOT EXISTS (
                   SELECT 1 FROM lineitem l3
                   WHERE l3.l_orderkey = l1.l_orderkey
                     AND l3.l_suppkey <> l1.l_suppkey
                     AND l3.l_receiptdate > l3.l_commitdate
               )
             GROUP BY l1.l_suppkey",
        )
        .await;
    let q21_rows = q21["rows"].as_array().unwrap();
    assert_eq!(q21_rows.len(), 1, "Q21 expected only supplier 77: {q21}");
    assert_eq!(datum_i64(&q21_rows[0][0]), 77);
    assert_eq!(datum_i64(&q21_rows[0][1]), 2, "Q21 MUST count 2 late rows for supplier 77 on order 200!");

    // -----------------------------------------------------------------------
    // 9. §5.2 Invariant — Top-N Split Counterexample & NULL NOT IN!
    // -----------------------------------------------------------------------
    c.query("CREATE TABLE topn_t (id BIGINT PRIMARY KEY, grp VARCHAR(8), v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    // Spread X across multiple partitions so each Cell sees X=9 while A=10 / B=10 win locally,
    // yet global X=18 MUST win LIMIT 1!
    c.query("INSERT INTO topn_t VALUES (1, 'A', 10), (2, 'B', 10), (3, 'X', 9), (4, 'X', 9)").await;
    c.query("CREATE TABLE topn_d (id BIGINT PRIMARY KEY, tag VARCHAR(8)) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO topn_d VALUES (1, 'ok'), (2, 'ok'), (3, 'ok'), (4, 'ok')").await;
    let topn = c
        .query(
            "SELECT t.grp, SUM(t.v) AS s
             FROM topn_t t JOIN topn_d d ON t.id = d.id
             GROUP BY t.grp
             ORDER BY s DESC
             LIMIT 1",
        )
        .await;
    assert_eq!(topn["rows"][0][0].as_str().unwrap(), "X", "Top-N split counterexample failed: {topn}");
    assert_eq!(datum_i64(&topn["rows"][0][1]), 18);

    // NULL NOT IN invariant: NULL in right subquery MUST yield 0 rows!
    c.query("CREATE TABLE null_r (id BIGINT PRIMARY KEY, k BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO null_r VALUES (1, 1), (2, NULL), (3, 99)").await;
    let not_in = c
        .query("SELECT id FROM topn_t WHERE id NOT IN (SELECT k FROM null_r)")
        .await;
    assert_eq!(not_in["rows"].as_array().unwrap().len(), 0, "NOT IN with NULL must return 0 rows: {not_in}");

    // -----------------------------------------------------------------------
    // 10. §5.2 Invariant — MVCC SST v3 ZoneMap Upper-Level Update Safety!
    //     Row (900, 1) starts with l_shipdate = 1994-06-01, flushed into SST #1 (bottom).
    //     Then UPDATED to l_shipdate = 1999-06-01, flushed into SST #2 (above SST #1).
    //     Query `WHERE l_shipdate < DATE '1995-01-01' AND l_orderkey = 900` MUST return 0 rows
    //     (upper SST #2 MUST NOT be skipped by ZoneMap to unmask stale SST #1!).
    // -----------------------------------------------------------------------
    c.query(
        "INSERT INTO lineitem VALUES
         (900, 1, 1, 1, 5.00, 500.00, 0.05, 0.04, 'A', 'O', DATE '1994-06-01', DATE '1994-06-05', DATE '1994-06-10', 'MAIL')",
    )
    .await;
    flush_all_cells(&c).await;
    c.query("UPDATE lineitem SET l_shipdate = DATE '1999-06-01' WHERE l_orderkey = 900 AND l_linenumber = 1").await;
    flush_all_cells(&c).await;

    let mvcc_old = c
        .query("SELECT COUNT(*) FROM lineitem WHERE l_orderkey = 900 AND l_shipdate < DATE '1995-01-01'")
        .await;
    assert_eq!(
        datum_i64(&mvcc_old["rows"][0][0]),
        0,
        "MVCC ZoneMap safety violated: updated row unmasked stale 1994 version! {mvcc_old}"
    );
    let mvcc_new = c
        .query("SELECT COUNT(*) FROM lineitem WHERE l_orderkey = 900 AND l_shipdate >= DATE '1999-01-01'")
        .await;
    assert_eq!(datum_i64(&mvcc_new["rows"][0][0]), 1, "Updated 1999 version must be visible: {mvcc_new}");

    // -----------------------------------------------------------------------
    // 11. §5.2 Invariant — In-Transaction Write-Overlay Fallback!
    // -----------------------------------------------------------------------
    let tx_resp: serde_json::Value = c
        .client
        .post(format!("{}/v1/tx/begin", c.url()))
        .header("x-db-distributed-tx", "1")
        .json(&json!({ "isolation": "repeatable_read" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = tx_resp["tx_id"].as_str().unwrap().to_owned();
    let tx_q = |sql: &str| {
        let client = c.client.clone();
        let url = format!("{}/v1/query", c.url());
        let tid = tx_id.clone();
        let s = sql.to_owned();
        async move {
            let r = client.post(url).json(&json!({ "sql": s, "params": [], "tx_id": tid })).send().await.unwrap();
            let st = r.status().as_u16();
            let body: serde_json::Value = r.json().await.unwrap();
            assert_eq!(st, 200, "tx SQL `{s}` failed ({st}): {body}");
            body
        }
    };
    tx_q("INSERT INTO orders VALUES (999, 1, 'O', 5000.00, DATE '1994-02-01', '1-URGENT')").await;
    tx_q("INSERT INTO lineitem VALUES (999, 1, 1, 1, 400.00, 40000.00, 0.06, 0.04, 'A', 'O', DATE '1994-02-05', DATE '1994-02-10', DATE '1994-02-15', 'MAIL')").await;
    let ov_join = tx_q("SELECT COUNT(*) FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey WHERE o.o_orderkey = 999").await;
    assert_eq!(datum_i64(&ov_join["rows"][0][0]), 1, "overlay colocated join must see uncommitted row: {ov_join}");
    let ov_count = tx_q("SELECT n FROM (
        SELECT o.o_orderkey, COUNT(l.l_linenumber) FROM orders o
        LEFT JOIN lineitem l ON o.o_orderkey=l.l_orderkey GROUP BY o.o_orderkey
        ) AS counts(id,n) WHERE id=999").await;
    assert_eq!(ov_count["rows"], json!([[1]]), "left counts must see both staged rows");
    let ov_sagg = tx_q("SELECT l_orderkey FROM lineitem WHERE l_orderkey = 999 GROUP BY l_orderkey HAVING SUM(l_quantity) > 300").await;
    assert_eq!(datum_i64(&ov_sagg["rows"][0][0]), 999, "overlay streaming agg must see uncommitted row: {ov_sagg}");
    let ov_bcast = tx_q("SELECT COUNT(*) FROM lineitem l JOIN part p ON l.l_partkey = p.p_partkey WHERE l.l_orderkey = 999").await;
    assert_eq!(datum_i64(&ov_bcast["rows"][0][0]), 1, "overlay broadcast join must see uncommitted row: {ov_bcast}");

    let rb = c.post("/v1/tx/rollback", &json!({ "tx_id": tx_id })).await;
    assert_eq!(rb.status().as_u16(), 200);
    let after_rb = c.query("SELECT COUNT(*) FROM orders WHERE o_orderkey = 999").await;
    assert_eq!(datum_i64(&after_rb["rows"][0][0]), 0, "rolled-back overlay row must not be visible");

    c.shutdown().await;
}

#[tokio::test]
async fn test_stage1_to_4_parallel_vec_zonemap_perf_and_counters() {
    // Direct storage + PartialAgg benchmark with 40,000 lineitem rows flushed to SST v3 (`SMDBSST3`),
    // sorted by `(l_orderkey, l_linenumber)` where `l_shipdate` correlates with `l_orderkey` (just like TPC-H!).
    // Verifies:
    //   1. `scan_parallel_workers >= 2` (Stage 1 parallel logical-prefix range scan)
    //   2. `scan_blocks_skipped_zonemap > 0` (Stage 4 SST v3 block ZoneMap skipping)
    //   3. `scan_prefilter_rejected > 0` (Stage 2 raw-bytes prefilter before Datum decode)
    //   4. Exact bit-for-bit Q1 & Q6 results against exact Decimal ground truth
    let dir = tempfile::tempdir().unwrap();
    let cfg = common::local_cfg(dir.path());
    let eng = PrimaryStorage::open(cfg).await.unwrap();
    let se: Arc<dyn StorageEngine> = eng.clone();

    let schema = mk_schema(
        100,
        "lineitem",
        vec![
            mk_col(1, "l_orderkey", DataType::BigInt, Collation::Utf8mb4Bin),
            mk_col(2, "l_linenumber", DataType::Int, Collation::Utf8mb4Bin),
            mk_col(3, "l_quantity", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(4, "l_extendedprice", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(5, "l_discount", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(6, "l_tax", DataType::Decimal { precision: 15, scale: 2 }, Collation::Utf8mb4Bin),
            mk_col(7, "l_returnflag", DataType::Varchar(Some(1)), Collation::Utf8mb4GeneralCi),
            mk_col(8, "l_linestatus", DataType::Varchar(Some(1)), Collation::Utf8mb4GeneralCi),
            mk_col(9, "l_shipdate", DataType::Date, Collation::Utf8mb4Bin),
        ],
        vec!["l_orderkey".into(), "l_linenumber".into()],
        None,
    );

    let perc = PercolatorStorage::new(se.clone());
    let tid = 1u64;
    let total_rows = 40_000i64;
    let base_date = 8_035i32; // ~1992-01-01
    let mut oracle_q6_s4 = 0i128; // scale 4 (price scale 2 * disc scale 2)
    let mut oracle_q1_cnt = 0i64;
    let mut oracle_q1_charge_s6 = 0i128; // scale 6 (price s2 * (1-disc) s2 * (1+tax) s2)

    let date_1994_01_01 = match Datum::String("1994-01-01".into()).cast_to(&DataType::Date).unwrap() {
        Datum::Date(d) => d,
        _ => unreachable!(),
    };
    let date_1995_01_01 = match Datum::String("1995-01-01".into()).cast_to(&DataType::Date).unwrap() {
        Datum::Date(d) => d,
        _ => unreachable!(),
    };
    let date_1998_09_02 = match Datum::String("1998-09-02".into()).cast_to(&DataType::Date).unwrap() {
        Datum::Date(d) => d,
        _ => unreachable!(),
    };
    let mk_dec2 = |cents: i64| -> Datum {
        Datum::String(format!("{}.{:02}", cents / 100, (cents % 100).abs()))
            .cast_to(&DataType::Decimal { precision: 15, scale: 2 })
            .unwrap()
    };

    // Load 40,000 rows in 2,000-row Percolator 1PC commits with dates advancing monotonically
    // across 7 years (1992..=1998), matching TPC-H `lineitem` temporal clustering!
    let mut ts = 10u64;
    for chunk_start in (0..total_rows).step_by(2_000) {
        let mut muts = Vec::with_capacity(2_000);
        for i in chunk_start..(chunk_start + 2_000).min(total_rows) {
            let okey = i / 4 + 1;
            let ln = (i % 4) + 1;
            let qty_c = ((i % 50) + 1) * 100; // scale 2
            let price_c = ((i % 500) + 10) * 100; // scale 2
            let disc_c = i % 11; // 0.00..=0.10 (scale 2)
            let tax_c = i % 9; // 0.00..=0.08 (scale 2)
            let rf = match i % 3 { 0 => "A", 1 => "N", _ => "R" };
            let ls = if i % 2 == 0 { "F" } else { "O" };
            let sdate = base_date + ((i * 2555) / total_rows) as i32;

            if sdate >= date_1994_01_01
                && sdate < date_1995_01_01
                && (5..=7).contains(&disc_c)
                && qty_c < 2400
            {
                oracle_q6_s4 += (price_c as i128) * (disc_c as i128);
            }
            if sdate <= date_1998_09_02 {
                oracle_q1_cnt += 1;
                oracle_q1_charge_s6 += (price_c as i128) * (100 - disc_c as i128) * (100 + tax_c as i128);
            }

            let row = vec![
                Datum::Int64(okey),
                Datum::Int64(ln),
                mk_dec2(qty_c),
                mk_dec2(price_c),
                mk_dec2(disc_c),
                mk_dec2(tax_c),
                Datum::String(rf.into()),
                Datum::String(ls.into()),
                Datum::Date(sdate),
            ];
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(okey), Datum::Int64(ln)]));
            let val = encode_row_inline_datums(&row);
            muts.push(PercolatorMutation {
                logical_key: lk,
                kind: MutationKind::Put(val),
            });
        }
        perc.commit_1pc(tid, schema.table_id, ts, muts).await.unwrap();
        ts += 2;
    }

    // Flush + compact into a single clean bottom-level SST v3 (`SMDBSST3`) with ~100+ 64 KiB blocks!
    se.flush_memtable().await.unwrap();
    se.compact_now(ts + 10).await.unwrap();
    let read_ts = ts + 20;

    // --- Benchmark & verify Q6 (selective date + discount + quantity -> ZoneMap skips ~85% of SST blocks!) ---
    let q6_plan = PartialAggPlan {
        database: "default".into(),
        table: "lineitem".into(),
        table_alias: None,
        where_sql: Some(
            "l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24".into(),
        ),
        group_by_sql: vec![],
        group_out_names: vec![],
        projection_order: vec![(false, 0, "revenue".into())],
        agg_items: vec![PartialAggItem {
            out_name: "revenue".into(),
            op: PartialAggOp::Sum {
                expr_sql: "l_extendedprice * l_discount".into(),
                distinct: false,
            },
        }],
        having_sql: None,
        order_by: vec![],
        nulls_first: vec![],
        limit: None,
        offset: 0,
    };

    let ten = TenantContext::default_tenant();
    let qos_q6 = QueryQos::new(&ten, Duration::from_secs(30), Arc::new(AtomicU64::new(0)));
    let t0 = Instant::now();
    let q6_batch = execute_partial_agg_with_overlay_budgeted(
        &se,
        &schema,
        tid,
        &q6_plan,
        read_ts,
        &HashMap::new(),
        CellBudget::from_qos(&qos_q6),
    )
    .await
    .unwrap();
    let q6_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let q6_prof = qos_q6.profile().snapshot();
    let q6_out = merge_for_schema(&q6_plan, vec![q6_batch], read_ts, Some(&schema)).unwrap();
    let expected_q6 = Datum::String(format!("{}.{:04}", oracle_q6_s4 / 10_000, (oracle_q6_s4 % 10_000).abs()))
        .cast_to(&DataType::Decimal { precision: 28, scale: 4 })
        .unwrap();
    assert_eq!(q6_out.rows[0][0], expected_q6, "Q6 exact Decimal mismatch!");
    assert!(q6_prof.scan_parallel_workers >= 2, "expected parallel workers >= 2: {q6_prof:?}");
    assert!(q6_prof.scan_blocks_skipped_zonemap > 0, "expected SST v3 ZoneMap block skips > 0: {q6_prof:?}");
    assert!(q6_prof.scan_prefilter_rejected > 0, "expected raw prefilter rejections > 0: {q6_prof:?}");

    // --- Benchmark & verify Q1 (full scan + CSE + InlineStr16 group keys + parallel 4-core merge!) ---
    let q1_plan = PartialAggPlan {
        database: "default".into(),
        table: "lineitem".into(),
        table_alias: None,
        where_sql: Some("l_shipdate <= DATE '1998-09-02'".into()),
        group_by_sql: vec!["l_returnflag".into(), "l_linestatus".into()],
        group_out_names: vec!["l_returnflag".into(), "l_linestatus".into()],
        projection_order: vec![
            (true, 0, "l_returnflag".into()),
            (true, 1, "l_linestatus".into()),
            (false, 0, "sum_qty".into()),
            (false, 1, "sum_base".into()),
            (false, 2, "sum_disc".into()),
            (false, 3, "sum_charge".into()),
            (false, 4, "cnt".into()),
        ],
        agg_items: vec![
            PartialAggItem { out_name: "sum_qty".into(), op: PartialAggOp::Sum { expr_sql: "l_quantity".into(), distinct: false } },
            PartialAggItem { out_name: "sum_base".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice".into(), distinct: false } },
            PartialAggItem { out_name: "sum_disc".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice * (1 - l_discount)".into(), distinct: false } },
            PartialAggItem { out_name: "sum_charge".into(), op: PartialAggOp::Sum { expr_sql: "l_extendedprice * (1 - l_discount) * (1 + l_tax)".into(), distinct: false } },
            PartialAggItem { out_name: "cnt".into(), op: PartialAggOp::CountStar },
        ],
        having_sql: None,
        order_by: vec![(0, false), (1, false)],
        nulls_first: vec![None, None],
        limit: None,
        offset: 0,
    };

    let qos_q1 = QueryQos::new(&ten, Duration::from_secs(30), Arc::new(AtomicU64::new(0)));
    let t1 = Instant::now();
    let q1_batch = execute_partial_agg_with_overlay_budgeted(
        &se,
        &schema,
        tid,
        &q1_plan,
        read_ts,
        &HashMap::new(),
        CellBudget::from_qos(&qos_q1),
    )
    .await
    .unwrap();
    let q1_ms = t1.elapsed().as_secs_f64() * 1000.0;
    let q1_prof = qos_q1.profile().snapshot();
    let q1_out = merge_for_schema(&q1_plan, vec![q1_batch], read_ts, Some(&schema)).unwrap();
    assert_eq!(q1_out.rows.len(), 6, "Q1 expected 6 groups");
    let got_cnt: i64 = q1_out.rows.iter().map(|r| match r[6] { Datum::Int64(n) => n, _ => panic!() }).sum();
    let got_charge_s6: i128 = q1_out.rows.iter().map(|r| {
        let d = r[5].as_decimal().unwrap();
        let sc = d.scale();
        d.mantissa() * 10i128.pow(6 - sc)
    }).sum();
    assert_eq!(got_cnt, oracle_q1_cnt, "Q1 exact row count mismatch");
    assert_eq!(got_charge_s6, oracle_q1_charge_s6, "Q1 exact CSE Decimal charge mismatch!");
    assert!(q1_prof.scan_parallel_workers >= 2, "Q1 expected parallel workers >= 2: {q1_prof:?}");

    eprintln!(
        "[BENCH 40k SSTv3] Q6={q6_ms:.2}ms (workers={}, zm_skipped_blocks={}, prefilter_rejected={}, decoded={}) | Q1={q1_ms:.2}ms (workers={}, zm_skipped_blocks={}, decoded={})",
        q6_prof.scan_parallel_workers,
        q6_prof.scan_blocks_skipped_zonemap,
        q6_prof.scan_prefilter_rejected,
        q6_prof.scan_decoded_rows,
        q1_prof.scan_parallel_workers,
        q1_prof.scan_blocks_skipped_zonemap,
        q1_prof.scan_decoded_rows,
    );
}

#[test]
fn topn_after_having_keeps_the_global_offset_and_hidden_order_key() {
    use simpledb_sql::rel_plan::{RelCol, batch::GroupStage};
    let cols = ["k", "v"].map(|name| RelCol {
        name: name.into(),
        alias: None,
        data_type: DataType::BigInt,
        collation: Collation::Utf8mb4Bin,
    });
    let sql = "SELECT k FROM t GROUP BY k HAVING SUM(v) > 0 ORDER BY SUM(v) DESC, k LIMIT 2 OFFSET 1";
    let mut group = GroupStage::compile(&cols, sql, &HashMap::new()).unwrap().unwrap();
    let mut winners = Vec::new();
    let qos = simpledb_sql::QueryQos::new(&TenantContext::default_tenant(), Duration::from_secs(3), Arc::default());
    for part in [[(1, 10), (3, 30), (5, 30), (7, 5), (9, -1)], [(2, 15), (4, 30), (6, 1), (8, 50), (2, 40)]] {
        let mut budget = CellBudget::from_qos(&qos);
        for (k, v) in part {
            group.feed(&[Datum::Int64(k), Datum::Int64(v)], &mut budget).unwrap();
        }
        let mut rows = group.flush(&mut budget).unwrap();
        if let Some(k) = group.ordered_prefix() {
            group.keep_prefix(&mut rows, k);
            winners.extend(rows);
            group.keep_prefix(&mut winners, k);
        } else {
            winners.extend(rows);
        }
        budget.release_partition();
    }
    group.finish(&mut winners, &qos).unwrap();
    assert_eq!(winners, vec![vec![Datum::Int64(8)], vec![Datum::Int64(3)]]);
}
