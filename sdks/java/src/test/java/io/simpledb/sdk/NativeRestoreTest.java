package io.simpledb.sdk;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

// Run by native_restore.py against a real S3 successor.
public final class NativeRestoreTest {
    private static String env(String name) {
        return System.getenv("SIMPLEDB_DR_" + name);
    }

    public static void main(String[] args) throws Exception {
        var opts = SimpleDbOptions.of(env("URL"));
        try (var old = SimpleDbClient.nativeClient(opts)) {
            var source = old.clusterIdentity();
            old.query("SELECT k FROM t");
            Files.createFile(Path.of(env("READY")));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
            while (!Files.exists(Path.of(env("RESUME")))) {
                if (System.nanoTime() > until) throw new AssertionError("restore timed out");
                Thread.sleep(100);
            }
            try {
                old.query("UPDATE t SET v=0");
                throw new AssertionError("old generation still writable");
            } catch (GenerationMismatch expected) {}
            try (var fresh = SimpleDbClient.nativeClient(opts)) {
                var result = fresh.lookupReceipt(source, "query", "same", env("DIGEST"));
                if (!env("LSN").equals(String.valueOf(result.get("source_lsn"))) || fresh.lastLsn() != 0)
                    throw new AssertionError("incorrect receipt or watermark");
                fresh.query("SELECT k FROM t");
            }
        }
    }
}
