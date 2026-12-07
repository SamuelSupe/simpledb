package io.simpledb.sdk;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class SimpleDbClientTest {
    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("ASSERTION FAILED: " + msg);
    }

    private static void runSuite(String label, SimpleDbClient client) {
        Map<String, Object> health = client.health();
        check("ok".equals(health.get("status")), label + ": health ok");

        client.query("DROP TABLE IF EXISTS java_sdk_items");
        client.query("CREATE TABLE java_sdk_items (id INT PRIMARY KEY, name VARCHAR(64), qty INT)");

        QueryResult ins = client.query(
                "INSERT INTO java_sdk_items VALUES (?, ?, ?), (?, ?, ?)",
                List.of(1, "alpha", 10, 2, "beta", 20)
        );
        check(ins.rowsAffected == 2, label + ": rowsAffected == 2");
        check(client.lastLsn() > 0, label + ": lastLsn tracked");

        QueryResult sel = client.query("SELECT id, name, qty FROM java_sdk_items WHERE id = ?", List.of(2));
        check(sel.rows.size() == 1 && "beta".equals(sel.rows.get(0).get(1)), label + ": RYW select");
        check(sel.columns.size() == 3 && "INT".equals(sel.columns.get(0).dataType()), label + ": wire 'type' column meta");

        List<QueryResult> batch = client.queryBatch(List.of(
                new SimpleDbClient.Statement("SELECT COUNT(*) FROM java_sdk_items"),
                new SimpleDbClient.Statement("SELECT SUM(qty) FROM java_sdk_items")
        ));
        check(batch.size() == 2, label + ": queryBatch size 2");

        long commitLsn = client.txBatch(List.of(
                new SimpleDbClient.Statement("UPDATE java_sdk_items SET qty = qty + ? WHERE id = ?", List.of(5, 1)),
                new SimpleDbClient.Statement("INSERT INTO java_sdk_items VALUES (?, ?, ?)", List.of(3, "gamma", 30))
        ), "repeatable_read");
        check(commitLsn > 0, label + ": txBatch commitLsn > 0");

        // withTransaction + SAVEPOINT + ROLLBACK TO SAVEPOINT
        String res = client.withTransaction("repeatable_read", tx -> {
            tx.query("INSERT INTO java_sdk_items VALUES (4, 'kept', 40)");
            tx.savepoint("sp_java");
            tx.query("INSERT INTO java_sdk_items VALUES (5, 'rolled_back', 99)");
            tx.rollbackToSavepoint("sp_java");
            tx.releaseSavepoint("sp_java");
            return "committed";
        });
        check("committed".equals(res), label + ": withTransaction committed");

        // AutoCloseable auto-rollback verification
        try (SimpleDbTransaction tx = client.beginTx("repeatable_read", false)) {
            tx.query("INSERT INTO java_sdk_items VALUES (6, 'auto_rolled_back', 66)");
            // leave block without commit -> AutoCloseable rolls back
        }

        // NDJSON streaming verification (expects rows 1..4 only)
        List<List<Object>> streamed = new ArrayList<>();
        client.queryStream("SELECT id, name, qty FROM java_sdk_items ORDER BY id", List.of(), streamed::add);
        check(streamed.size() == 4, label + ": expected 4 streamed rows, got " + streamed.size());
        System.out.println("[PASS] Java SDK live suite (" + label + "): 4 rows verified, lastLsn=" + client.lastLsn());
    }

    public static void main(String[] args) {
        String httpUrl = System.getenv("SIMPLEDB_URL");
        if (httpUrl != null && !httpUrl.isEmpty()) {
            runSuite("HTTP", new SimpleDbClient(SimpleDbOptions.of(httpUrl)));
        }
        String mtlsUrl = System.getenv("SIMPLEDB_MTLS_URL");
        if (mtlsUrl != null && !mtlsUrl.isEmpty()) {
            SimpleDbOptions opts = SimpleDbOptions.of(mtlsUrl).tls(
                    System.getenv("SIMPLEDB_CA_CERT"),
                    System.getenv("SIMPLEDB_CLIENT_CERT"),
                    System.getenv("SIMPLEDB_CLIENT_KEY")
            );
            runSuite("mTLS", new SimpleDbClient(opts));
        }
        if ((httpUrl == null || httpUrl.isEmpty()) && (mtlsUrl == null || mtlsUrl.isEmpty())) {
            System.out.println("Set SIMPLEDB_URL / SIMPLEDB_MTLS_URL to run live Java SDK tests.");
        }
    }
}
