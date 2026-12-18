package io.simpledb.sdk;

import java.util.List;
import java.util.Map;

/**
 * Interactive MVCC transaction implementing {@link AutoCloseable} (auto-rolls back if uncommitted).
 */
public final class SimpleDbTransaction implements AutoCloseable {
    private final SimpleDbClient client;
    private final String txId;
    private final long readLsn;
    private boolean closed = false;

    SimpleDbTransaction(SimpleDbClient client, String txId, long readLsn) {
        this.client = client;
        this.txId = txId;
        this.readLsn = readLsn;
    }

    public String txId() { return txId; }
    public long readLsn() { return readLsn; }

    public QueryResult query(String sql) { return query(sql, List.of()); }

    public QueryResult query(String sql, List<Object> params) {
        if (closed) throw new IllegalStateException("transaction already closed");
        return client.queryInternal(sql, params, txId, null);
    }

    private static String validateSavepoint(String name) {
        if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]{0,127}")) {
            throw new IllegalArgumentException("invalid savepoint identifier: " + name);
        }
        return name;
    }

    public void savepoint(String name) { query("SAVEPOINT " + validateSavepoint(name)); }
    public void releaseSavepoint(String name) { query("RELEASE SAVEPOINT " + validateSavepoint(name)); }
    public void rollbackToSavepoint(String name) { query("ROLLBACK TO SAVEPOINT " + validateSavepoint(name)); }

    public long commit() {
        if (closed) throw new IllegalStateException("transaction already closed");
        String idemKey = java.util.UUID.randomUUID().toString();
        int maxAttempts = client.maxRetries() + 1;
        SimpleDbError priorTransportErr = null;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            if (attempt > 0) client.backoffSleep(attempt);
            try {
                if (attempt > 0) client.verifyRetry(idemKey);
                Map<String, Object> res = client.postJsonWithTxIdem("/v1/tx/commit", Map.of("tx_id", txId), txId, idemKey, false);
                closed = true;
                long commitLsn = QueryResult.asLong(res.get("commit_lsn"), 0L);
                return commitLsn;
            } catch (GenerationMismatch mismatch) {
                closed = true;
                throw mismatch;
            } catch (SimpleDbError err) {
                int st = err.httpStatus();
                if (st == 429 && attempt + 1 < maxAttempts) continue;
                if (((st == 0 && err.isRetryable()) || st == 502 || st == 503 || st == 504) && !Thread.currentThread().isInterrupted()) {
                    priorTransportErr = err;
                    if (attempt + 1 < maxAttempts) continue;
                    closed = true;
                    throw err;
                }
                if (priorTransportErr != null) {
                    closed = true;
                    throw priorTransportErr;
                }
                if (st == 404) {
                    closed = true;
                }
                throw err;
            }
        }
        throw priorTransportErr != null ? priorTransportErr : new SimpleDbError(503, 1205, "HY000", "commit retries exhausted", true);
    }

    public void rollback() {
        if (closed) return;
        closed = true;
        client.postJsonWithTx("/v1/tx/rollback", Map.of("tx_id", txId), txId, false, false);
    }

    @Override
    public void close() {
        if (!closed) {
            try { rollback(); } catch (RuntimeException ignored) {}
        }
    }
}
