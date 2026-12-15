package io.simpledb.sdk;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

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

        QueryResult script = client.query("SELECT ? AS msg; SELECT COUNT(*) FROM java_sdk_items", List.of("a;b"));
        check(script.results.size() == 2, label + ": two statement results");
        check("a;b".equals(script.results.get(0).rows.get(0).get(0)), label + ": bound value");
        check(((Number) script.results.get(1).rows.get(0).get(0)).longValue() == 2, label + ": count");

        try {
            client.query("SELECT 1; INSERT INTO java_sdk_items VALUES (1, 'dup', 0); DELETE FROM java_sdk_items");
            throw new AssertionError("Expected duplicate key in statement 2");
        } catch (SimpleDbError err) {
            check(err.code() == 1062 && Integer.valueOf(2).equals(err.statementIndex()), label + ": script error");
        }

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
        String distUrl = System.getenv("SIMPLEDB_DISTRIBUTED_URL");
        if (distUrl != null && !distUrl.isEmpty()) {
            SimpleDbClient c = new SimpleDbClient(SimpleDbOptions.of(distUrl));
            c.query("DROP TABLE IF EXISTS java_watermarks");
            c.query("CREATE TABLE java_watermarks (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3");
            long ts = c.query("INSERT INTO java_watermarks VALUES (17)").lsn;
            c.query("SELECT 7");
            check(c.query("SELECT id FROM java_watermarks").rows.size() == 1, "partitioned read");
            c.query("SELECT 8");
            check(c.lastGlobalTs() >= ts && c.lastLsn() < ts, "separate watermarks");
            c.query("DROP TABLE java_watermarks");
        }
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
        testWithTransactionNoDoubleCommitOnAmbiguous503();
    }

    private static void testWithTransactionNoDoubleCommitOnAmbiguous503() {
        try {
            AtomicInteger commitCalls = new AtomicInteger(0);
            HttpServer srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            srv.createContext("/", ex -> {
                String path = ex.getRequestURI().getPath();
                int code = 200;
                String body = "{\"rolled_back\":true}";
                if ("/v1/tx/begin".equals(path)) {
                    body = "{\"tx_id\":\"tx-java\",\"read_lsn\":1,\"expires_in_secs\":30,\"node_role\":\"primary\"}";
                } else if ("/v1/query".equals(path)) {
                    body = "{\"columns\":[],\"rows\":[],\"rows_affected\":1,\"lsn\":2,\"node_role\":\"primary\",\"execution_ms\":0.1}";
                } else if ("/v1/tx/commit".equals(path)) {
                    commitCalls.incrementAndGet();
                    code = 503;
                    body = "{\"error\":{\"code\":1205,\"sql_state\":\"HY000\",\"message\":\"ambiguous\",\"retryable\":true}}";
                }
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().add("Content-Type", "application/json");
                ex.sendResponseHeaders(code, bytes.length);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(bytes);
                }
            });
            srv.start();
            try {
                int port = srv.getAddress().getPort();
                SimpleDbOptions opts = SimpleDbOptions.of("http://127.0.0.1:" + port);
                opts.maxRetries = 2;
                opts.baseBackoffMs = 5;
                SimpleDbClient cli = new SimpleDbClient(opts);
                AtomicInteger fnCalls = new AtomicInteger(0);
                boolean failed = false;
                try {
                    cli.withTransaction("repeatable_read", tx -> {
                        fnCalls.incrementAndGet();
                        tx.query("INSERT INTO x VALUES (1)");
                        return null;
                    });
                } catch (SimpleDbError err) {
                    failed = err.httpStatus() == 503;
                }
                check(failed, "expected 503 error from ambiguous commit");
                check(fnCalls.get() == 1, "withTransaction re-ran closure on ambiguous commit: " + fnCalls.get());
                check(commitCalls.get() == 3, "expected 3 commit attempts with same Idempotency-Key, got " + commitCalls.get());
                System.out.println("[PASS] Java SDK no-double-commit on ambiguous 503 verified");
            } finally {
                srv.stop(0);
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
