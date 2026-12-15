use super::*;

#[tokio::test]
async fn having_keeps_literal_values_and_user_aliases_distinct() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE sales(id BIGINT PRIMARY KEY,channel VARCHAR(16),amt BIGINT) PARTITION BY HASH(id) PARTITIONS 6").await;
    c.query("INSERT INTO sales VALUES(0,'a b',10),(1,'ab',100),(2,'ab',200)")
        .await;
    let q = "SELECT SUM(CASE WHEN channel='a b' THEN amt ELSE 0 END) AS n FROM sales
             HAVING SUM(CASE WHEN channel='ab' THEN amt ELSE 0 END)>200";
    assert_eq!(c.query(q).await["rows"], json!([[10]]));
    // The user alias must not hide the aggregate added only for HAVING.
    let q = "SELECT MIN('abc') AS __agg_1 FROM sales HAVING MIN('XYZ')='XYZ'";
    assert_eq!(c.query(q).await["rows"], json!([["abc"]]));
    let q = "SELECT MIN('a') FROM sales HAVING MIN('A')='A'";
    assert_eq!(c.query(q).await["rows"], json!([["a"]]));
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shuffle_join_pages_and_spills_without_materializing_the_join_product() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query(
        "CREATE TABLE probes(id BIGINT PRIMARY KEY,k BIGINT) PARTITION BY HASH(id) PARTITIONS 6",
    )
    .await;
    c.query("CREATE TABLE builds(id BIGINT PRIMARY KEY,k BIGINT,payload VARCHAR(4096)) PARTITION BY HASH(id) PARTITIONS 3").await;
    let values = (0..144)
        .map(|id| format!("({id},{})", id % 16))
        .collect::<Vec<_>>()
        .join(",");
    c.query(&format!(
        "INSERT INTO probes VALUES {values},(144,17),(145,NULL)"
    ))
    .await;
    let payload = "x".repeat(4096);
    for base in (0..2048).step_by(128) {
        let values = (base..base + 128)
            .map(|id| format!("({id},{},?)", id % 16))
            .collect::<Vec<_>>()
            .join(",");
        c.query_params(
            &format!("INSERT INTO builds VALUES {values}"),
            json!(vec![&payload; 128]),
        )
        .await;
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
    assert_eq!(c.query(q).await["rows"], json!([[144], [145]]));
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn skewed_join_enforces_its_budget_and_recovers_with_pushdown() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE events(id BIGINT PRIMARY KEY,k BIGINT,body TEXT) PARTITION BY HASH(id) PARTITIONS 1").await;
    // All 68 MiB hash to the same build bucket, even though both sides
    // have more than one page and use different columns as their join key.
    const BYTES: usize = 128 << 10;
    let body = "z".repeat(BYTES);
    for base in (0..544).step_by(32) {
        let values = (base..base + 32)
            .map(|id| format!("({id},7,?)"))
            .collect::<Vec<_>>()
            .join(",");
        c.query_params(
            &format!("INSERT INTO events VALUES {values}"),
            json!(vec![&body; 32]),
        )
        .await;
    }
    let from = "FROM events a JOIN events b ON a.id=b.k WHERE a.id=7";
    let wide = format!("SELECT SUM(LENGTH(b.body)) {from}");
    let (status, err) = c.query_raw(&wide).await;
    assert_eq!(status, 408, "{err}");
    // Dropping the unused payload or narrowing the build must avoid
    // overflowing that same bucket on the same data after the failed query.
    assert_eq!(
        c.query(&format!("SELECT COUNT(*) {from}")).await["rows"],
        json!([[544]])
    );
    assert_eq!(
        c.query(&format!("{wide} AND b.id>=512")).await["rows"],
        json!([[32 * BYTES]])
    );
    c.shutdown().await;
}
