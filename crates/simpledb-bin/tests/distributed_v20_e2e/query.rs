use super::*;

#[tokio::test]
async fn having_keeps_literal_values_and_user_aliases_distinct() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE sales(id BIGINT PRIMARY KEY,channel VARCHAR(16),amt BIGINT) PARTITION BY HASH(id) PARTITIONS 6").await;
    c.query("INSERT INTO sales VALUES(0,'a b',10),(1,'ab',100),(2,'ab',200)").await;
    let q = "SELECT SUM(CASE WHEN channel='a b' THEN amt ELSE 0 END) AS n FROM sales
             HAVING SUM(CASE WHEN channel='ab' THEN amt ELSE 0 END)>200";
    assert_eq!(c.query(q).await["rows"], json!([[10]]));
    // The user alias must not hide the aggregate added only for HAVING.
    let q = "SELECT MIN('abc') AS __agg_1 FROM sales HAVING MIN('XYZ')='XYZ'"; assert_eq!(c.query(q).await["rows"], json!([["abc"]]));
    let q = "SELECT MIN('a') FROM sales HAVING MIN('A')='A'"; assert_eq!(c.query(q).await["rows"], json!([["a"]])); c.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shuffle_join_pages_and_spills_without_materializing_the_join_product() {
    let c = ThreeCellCluster::start(true, false).await; c.query("CREATE TABLE probes(id BIGINT PRIMARY KEY,k BIGINT) PARTITION BY HASH(id) PARTITIONS 6")
    .await; c.query("CREATE TABLE builds(id BIGINT PRIMARY KEY,k BIGINT,payload VARCHAR(4096)) PARTITION BY HASH(id) PARTITIONS 3").await;
    let values = (0..144).map(|id| format!("({id},{})", id % 16)).collect::<Vec<_>>().join(",");
    c.query(&format!("INSERT INTO probes VALUES {values},(144,17),(145,NULL)")).await; let payload = "x".repeat(4096); for base in (0..2048).step_by(128) {
        let values = (base..base + 128).map(|id| format!("({id},{},?)", id % 16)).collect::<Vec<_>>().join(",");
        c.query_params(&format!("INSERT INTO builds VALUES {values}"), json!(vec![&payload; 128])).await;
    }
    // 8 MiB of projected payload, more than 64 MiB if the matching rows
    // were buffered. DISTINCT and SUM must span all pages and partitions.
    let q = "SELECT COUNT(*),SUM(LENGTH(b.payload)),COUNT(DISTINCT b.k)
             FROM probes p JOIN builds b ON p.k=b.k";
    assert_eq!(c.query(q).await["rows"], json!([[18432, 75497472, 16]]));
    // The first page can be entirely filtered. ORDER BY uses a hidden column.
    let q = "SELECT p.id FROM probes p JOIN builds b ON p.k=b.k
             WHERE b.id>=2046 AND p.id<32 ORDER BY b.id DESC,p.id LIMIT 2 OFFSET 1";
    assert_eq!(c.query(q).await["rows"], json!([[31], [14]]));
    // Pushing this filter onto the right side would null-extend every probe.
    let q = "SELECT p.id FROM probes p LEFT JOIN builds b ON p.k=b.k
             WHERE b.id IS NULL ORDER BY p.id";
    assert_eq!(c.query(q).await["rows"], json!([[144], [145]])); c.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn skewed_join_enforces_its_budget_and_recovers_with_pushdown() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE events(id BIGINT PRIMARY KEY,k BIGINT,body TEXT) PARTITION BY HASH(id) PARTITIONS 1").await;
    // All 68 MiB hash to the same build bucket, even though both sides
    // have more than one page and use different columns as their join key.
    const BYTES: usize = 128 << 10;
    let body = "z".repeat(BYTES); for base in (0..544).step_by(32) {
        let values = (base..base + 32).map(|id| format!("({id},7,?)")).collect::<Vec<_>>().join(",");
        c.query_params(&format!("INSERT INTO events VALUES {values}"), json!(vec![&body; 32])).await;
    }
    let from = "FROM events a JOIN events b ON a.id=b.k WHERE a.id=7"; let wide = format!("SELECT SUM(LENGTH(b.body)) {from}");
    let (status, err) = c.query_raw(&wide).await; assert_eq!(status, 408, "{err}");
    // Dropping the unused payload or narrowing the build must avoid
    // overflowing that same bucket on the same data after the failed query.
    assert_eq!(c.query(&format!("SELECT COUNT(*) {from}")).await["rows"], json!([[544]]));
    assert_eq!(c.query(&format!("{wide} AND b.id>=512")).await["rows"], json!([[32 * BYTES]])); c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_grouped_scalars_and_residual_semijoins() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE facts(id BIGINT PRIMARY KEY,k BIGINT,s BIGINT,v BIGINT) PARTITION BY HASH(id) PARTITIONS 6").await;
    c.query("INSERT INTO facts VALUES (1,1,1,5),(2,1,1,5),(3,1,2,0),(4,2,2,7),(5,2,3,1),(6,3,1,8),(7,3,NULL,0)").await;
    c.query("CREATE TABLE dim(id BIGINT PRIMARY KEY,k BIGINT,s BIGINT,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO dim VALUES (1,1,1,6),(2,1,2,0),(3,1,3,9),(4,2,2,4)").await;
    // Multiple eligible outer rows for a supplier count separately. A NULL supplier
    // cannot witness an inequality, and two different positive suppliers exclude both.
    let exists = "SELECT a.k,count(*) FROM facts a WHERE a.v>0 AND EXISTS
        (SELECT * FROM facts b WHERE b.k=a.k AND b.s<>a.s) AND NOT EXISTS
        (SELECT * FROM facts d WHERE d.k=a.k AND d.s<>a.s AND d.v>0) GROUP BY a.k";
    assert_eq!(c.query(exists).await["rows"],json!([[1,2]]));
    let grouped = "SELECT d.id FROM dim d WHERE d.v> (SELECT 0.5*SUM(f.v) FROM facts f
        WHERE f.k=d.k AND d.s=f.s) ORDER BY d.id";
    assert_eq!(c.query(grouped).await["rows"],json!([[1],[4]]));
    let minimum = "SELECT f.id FROM facts f WHERE f.v=(SELECT MIN(x.v) FROM facts x
        WHERE f.k=x.k AND x.v>0) ORDER BY f.id";
    assert_eq!(c.query(minimum).await["rows"],json!([[1],[2],[5],[6]]));
    let avg = "SELECT f.id FROM facts f WHERE f.v<(SELECT AVG(x.v) FROM facts x WHERE f.k=x.k) ORDER BY f.id";
    assert_eq!(c.query(avg).await["rows"],json!([[3],[5],[7]]));
    let grouped_alias = "WITH sums AS (SELECT k AS bucket, SUM(v) AS val FROM facts GROUP BY bucket)
        SELECT bucket FROM sums WHERE val=(SELECT MAX(val) FROM sums)";
    assert_eq!(c.query(grouped_alias).await["rows"],json!([[1]]));
    let predicate = "SELECT COUNT(*) FROM facts a, facts b, facts d
        WHERE a.id=b.id AND b.id=d.id AND (a.k=b.k OR a.s<>b.s) AND a.k<>d.k";
    assert_eq!(c.query(predicate).await["rows"],json!([[0]]));
    let not_in = "SELECT id FROM dim WHERE s NOT IN (SELECT s FROM facts) ORDER BY id";
    assert_eq!(c.query(not_in).await["rows"],json!([]));
    // The two sides individually satisfy the union of their allowed values even
    // when a given pair is invalid. Keep the original OR after pushdown.
    let paired = "SELECT a.id, b.id FROM facts a, dim b WHERE a.k=b.k AND
        ((a.s=1 AND b.s=2) OR (a.s=2 AND b.s=1)) ORDER BY a.id,b.id";
    assert_eq!(c.query(paired).await["rows"],json!([[1,2],[2,2],[3,1]]));
    let empty = "SELECT id FROM facts WHERE s NOT IN (SELECT s FROM dim WHERE id<0) ORDER BY id";
    assert_eq!(c.query(empty).await["rows"],json!([[1],[2],[3],[4],[5],[6],[7]]));
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn projected_scan_advances_across_empty_pages_and_rechecks_join_pairs() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE events(id BIGINT PRIMARY KEY, bucket BIGINT, keep_row BIGINT)
             PARTITION BY HASH(id) PARTITIONS 1").await;
    // An entire scan page has no matches. The final two rows straddle a group
    // boundary and must be returned exactly once even though the first page is empty.
    for base in (0..16896).step_by(512) {
        let rows = (base..base + 512).map(|i| format!("({i},{},{})",i%2, i32::from(i>=16894))).collect::<Vec<_>>().join(",");
        c.query(&format!("INSERT INTO events VALUES {rows}")).await;
    }
    c.query("CREATE TABLE labels(id BIGINT PRIMARY KEY, bucket BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO labels VALUES(1,1),(2,0),(3,0)").await;
    let q = "SELECT e.id,COUNT(*) FROM labels d,events e
             WHERE d.bucket=e.bucket AND e.keep_row=1 GROUP BY e.id ORDER BY e.id";
    assert_eq!(c.query(q).await["rows"],json!([[16894,2],[16895,1]]));
    let q = "SELECT e.bucket,COUNT(*) FROM events e,labels d WHERE e.bucket=d.bucket GROUP BY e.bucket ORDER BY e.bucket";
    assert_eq!(c.query(q).await["rows"],json!([[0,16896],[1,8448]]));
    c.shutdown().await;
}
