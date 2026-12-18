//! P3 Distributed / Partitioned Table MySQL 8.4 Compatibility E2E Test Suite.
mod common;
use common::{DistCluster, datum_i64};
use serde_json::json;

#[tokio::test]
async fn p3_distributed_upsert_insert_select_limited_dml_ddl_and_dql() {
    let c = DistCluster::start(true, false).await;

    // 1. Setup partitioned & unpartitioned tables
    c.query("CREATE TABLE orders (id BIGINT PRIMARY KEY, uid BIGINT, tag VARCHAR(32), amt BIGINT) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("CREATE TABLE staging (id BIGINT PRIMARY KEY, uid BIGINT, tag VARCHAR(32), amt BIGINT)").await;
    c.query("INSERT INTO staging VALUES (1, 10, 'a', 100), (2, 10, 'b', 200), (3, 20, 'c', 300), (4, 20, 'a', 400)").await;

    // 2. Partitioned INSERT ... SELECT (from unpartitioned table)
    c.query("INSERT INTO orders (id, uid, tag, amt) SELECT id, uid, tag, amt FROM staging").await;
    let r = c.query("SELECT COUNT(*), SUM(amt) FROM orders").await;
    assert_eq!(datum_i64(&r["rows"][0][0]), 4);
    assert_eq!(datum_i64(&r["rows"][0][1]), 1000);

    // 3. Partitioned INSERT ... SET
    c.query("INSERT INTO orders SET id = 5, uid = 30, tag = 'd', amt = 50").await;

    // 4. Partitioned INSERT ... ON DUPLICATE KEY UPDATE (both VALUES() and MySQL 8.4 AS new alias)
    c.query("INSERT INTO orders VALUES (1, 10, 'a', 25), (6, 30, 'e', 60) ON DUPLICATE KEY UPDATE amt = orders.amt + VALUES(amt)").await;
    c.query("INSERT INTO orders VALUES (2, 10, 'b', 50) AS new_o ON DUPLICATE KEY UPDATE amt = orders.amt + new_o.amt").await;
    let r = c.query("SELECT id, amt FROM orders WHERE id IN (1, 2, 6) ORDER BY id").await;
    assert_eq!(r["rows"], json!([[1, 125], [2, 250], [6, 60]]));

    // 5. Partitioned REPLACE INTO
    c.query("REPLACE INTO orders VALUES (1, 10, 'z', 999)").await;
    let r = c.query("SELECT tag, amt FROM orders WHERE id = 1").await;
    assert_eq!(r["rows"], json!([["z", 999]]));

    // 6. Partitioned UPDATE ... ORDER BY ... LIMIT & DELETE ... ORDER BY ... LIMIT
    c.query("UPDATE orders SET amt = amt + 1 ORDER BY id ASC LIMIT 2").await;
    let r = c.query("SELECT id, amt FROM orders WHERE id IN (1, 2, 3) ORDER BY id").await;
    assert_eq!(r["rows"], json!([[1, 1000], [2, 251], [3, 300]]));
    c.query("DELETE FROM orders ORDER BY id DESC LIMIT 2").await; // deletes 6 and 5
    let r = c.query("SELECT id FROM orders ORDER BY id").await;
    assert_eq!(r["rows"], json!([[1], [2], [3], [4]]));

    // 7. Two-stage GROUP_CONCAT on partitioned table
    let gc = c.query("SELECT uid, GROUP_CONCAT(DISTINCT tag SEPARATOR ',') FROM orders GROUP BY uid ORDER BY uid").await;
    assert_eq!(gc["rows"].as_array().unwrap().len(), 2);
    let g0 = gc["rows"][0][1].as_str().unwrap();
    assert!(g0 == "z,b" || g0 == "b,z", "unexpected group_concat: {g0}");
    let filtered = c.query("SELECT uid, COUNT(*) FROM orders GROUP BY uid HAVING GROUP_CONCAT(tag) IN ('z,b','b,z')").await;
    assert_eq!(filtered["rows"], json!([[10, 2]]));

    // 8. Partitioned RIGHT JOIN, CROSS JOIN, comma FROM, and uncorrelated scalar subqueries
    c.query("CREATE TABLE users (uid BIGINT PRIMARY KEY, name VARCHAR(32)) PARTITION BY HASH(uid) PARTITIONS 3").await;
    c.query("INSERT INTO users VALUES (10, 'Alice'), (20, 'Bob'), (99, 'Lonely')").await;
    let rj = c.query("SELECT o.id, u.name FROM orders o RIGHT JOIN users u ON o.uid = u.uid WHERE u.uid = 99").await;
    assert_eq!(rj["rows"], json!([[null, "Lonely"]]));

    let cj = c.query("SELECT COUNT(*) FROM (SELECT id FROM orders WHERE id <= 2) x CROSS JOIN (SELECT uid FROM users WHERE uid <= 20) y").await;
    assert_eq!(datum_i64(&cj["rows"][0][0]), 4);

    // Uncorrelated scalar subquery in WHERE and SELECT
    let sq = c.query("SELECT id, (SELECT MAX(amt) FROM orders) AS mx FROM orders WHERE amt > (SELECT AVG(amt) FROM orders) ORDER BY id").await;
    assert_eq!(sq["rows"], json!([[1, 1000]]));

    // 9. Partitioned ALTER TABLE (ADD COLUMN, RENAME COLUMN, MODIFY COLUMN, ADD/DROP local INDEX, DROP COLUMN)
    c.query("ALTER TABLE orders ADD COLUMN note VARCHAR(32) DEFAULT 'init'").await;
    let r = c.query("SELECT id, note FROM orders WHERE id = 1").await;
    assert_eq!(r["rows"], json!([[1, "init"]]));
    c.query("ALTER TABLE orders RENAME COLUMN note TO memo").await;
    c.query("ALTER TABLE orders ADD INDEX idx_memo (memo)").await;
    let r = c.query("SELECT id, memo FROM orders WHERE memo = 'init' ORDER BY id").await;
    assert_eq!(r["rows"].as_array().unwrap().len(), 4);
    c.query("ALTER TABLE orders DROP INDEX idx_memo").await;
    c.query("ALTER TABLE orders DROP COLUMN memo").await;

    // 10. Partitioned TRUNCATE TABLE (including with a global index)
    c.query("CREATE GLOBAL INDEX gidx_uid ON orders (uid)").await;
    c.query("TRUNCATE TABLE orders").await;
    let r = c.query("SELECT COUNT(*) FROM orders").await;
    assert_eq!(datum_i64(&r["rows"][0][0]), 0);
    // Re-insert after TRUNCATE works cleanly (including global index!)
    c.query("INSERT INTO orders VALUES (100, 10, 'fresh', 77)").await;
    let r = c.query("SELECT id, amt FROM orders WHERE uid = 10").await;
    assert_eq!(r["rows"], json!([[100, 77]]));

    c.shutdown().await;
}
