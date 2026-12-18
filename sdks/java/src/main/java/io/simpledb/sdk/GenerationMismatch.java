package io.simpledb.sdk;

public final class GenerationMismatch extends SimpleDbError {
    private final ClusterIdentity source;
    private final String idempotencyKey;

    public GenerationMismatch(ClusterIdentity source, String key) {
        super(409, 1105, "HY000", "GENERATION_MISMATCH. Reconnect and verify pending writes.", false);
        this.source = source;
        this.idempotencyKey = key;
    }

    public ClusterIdentity source() { return source; }
    public String idempotencyKey() { return idempotencyKey; }
}
