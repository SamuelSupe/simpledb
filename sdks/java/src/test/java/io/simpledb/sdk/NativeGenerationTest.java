package io.simpledb.sdk;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public final class NativeGenerationTest {
    private static final long HIGH = 471234935382867969L;

    public static void main(String[] args) throws Exception {
        var opts = SimpleDbOptions.of(System.getenv("SIMPLEDB_TEST_NATIVE_URL"));
        try (var old = SimpleDbClient.nativeClient(opts)) {
            var source = old.clusterIdentity();
            old.query("SELECT 1");
            old.query("SELECT check_floor");
            var tx = old.beginTx(null, false);
            var delayed = CompletableFuture.runAsync(() -> {
                try {
                    old.query("SELECT delayed");
                    throw new AssertionError("published an old response");
                } catch (GenerationMismatch expected) {}
            });
            old.query("SELECT barrier");
            var key = new AtomicReference<String>();
            var count = new AtomicInteger();
            try {
                old.queryStream("SELECT 1", List.of(), row -> {
                    count.incrementAndGet();
                    try {
                        tx.commit();
                        throw new AssertionError("accepted stale commit");
                    } catch (GenerationMismatch e) {
                        if (!source.equals(e.source())) throw new AssertionError(e);
                        key.set(e.idempotencyKey());
                    }
                });
                throw new AssertionError("did not cancel stream");
            } catch (GenerationMismatch expected) {}
            tx.rollback();
            if (count.get()!=1 || key.get()==null) throw new AssertionError("missing commit key or invalid stream");
            try {
                old.query("SELECT forbidden");
                throw new AssertionError("retired session still usable");
            } catch (GenerationMismatch expected) {}
            try (var fresh = SimpleDbClient.nativeClient(opts)) {
                delayed.get(5, TimeUnit.SECONDS);
                var receipt = fresh.lookupReceipt(source, "tx_commit", key.get(), "a".repeat(64));
                if (!Long.valueOf(HIGH).equals(receipt.get("source_lsn")) || fresh.lastLsn()!=0)
                    throw new AssertionError("recovery changed current watermark");
                fresh.query("SELECT fresh");
                if (fresh.lastLsn()!=7 || old.lastLsn()!=HIGH) throw new AssertionError("incorrect watermarks");
            }
        }
    }
}
