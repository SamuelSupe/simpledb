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
        closed = true;
        Map<String, Object> res = client.postJsonWithTx("/v1/tx/commit", Map.of("tx_id", txId), txId, true, true);
        long commitLsn = QueryResult.asLong(res.get("commit_lsn"), 0L);
        client.observeLsn(commitLsn);
        return commitLsn;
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
