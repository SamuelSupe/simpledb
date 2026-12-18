package io.simpledb.sdk;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

/**
 * Zero-dependency JDK 17+ HTTP/2 & mTLS client for SimpleDB.
 */
public final class SimpleDbClient implements AutoCloseable {
    public record Statement(String sql, List<Object> params) {
        public Statement(String sql) { this(sql, List.of()); }
    }

    private final String baseUrl;
    private final SimpleDbOptions opts;
    private final HttpClient http;
    private final boolean ownsHttpClient;
    private final AtomicLong lastLsn = new AtomicLong(0);
    private final AtomicLong lastGlobalTs = new AtomicLong(0);
    public long lastGlobalTs() { return lastGlobalTs.get(); }

    private final ClusterIdentity identity;
    private volatile boolean retired;
    private static final String LOOKUP = "/v1/recovery/lookup";
    private static final String CLUSTER = "X-DB-Cluster-UUID";
    private static final String GENERATION = "X-DB-Generation";

    public static SimpleDbClient nativeClient(SimpleDbOptions opts) {
        return new SimpleDbClient(opts, true);
    }

    public ClusterIdentity clusterIdentity() { return identity; }

    public synchronized void retire() { retired = true; }

    private void check(String key) {
        if (retired) throw new GenerationMismatch(identity, key);
    }

    private static boolean matches(java.net.http.HttpHeaders h, ClusterIdentity id) {
        return h.allValues(CLUSTER).equals(id == null ? List.of() : List.of(id.clusterUuid()))
            && h.allValues(GENERATION).equals(id == null ? List.of() : List.of(Long.toString(id.generation())));
    }

    private ClusterIdentity discover() {
        if (http.followRedirects() != HttpClient.Redirect.NEVER)
            throw new IllegalArgumentException("Native HTTP clients must reject redirects");
        var req = HttpRequest.newBuilder(URI.create(baseUrl + "/v1/identity"))
                .timeout(Duration.ofMillis(opts.timeoutMs)).GET().build();
        try {
            var r = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (r.statusCode() == 429 || (r.statusCode() >= 502 && r.statusCode() <= 504))
                throw parseError(r.statusCode(), r.body());
            if (r.statusCode() == 200 && r.body().length() <= 4096) {
                try {
                    if (MiniJson.parse(r.body()) instanceof Map<?, ?> obj
                        && obj.get("cluster_uuid") instanceof String uuid
                        && obj.get("generation") instanceof Long gen) {
                        var target = new ClusterIdentity(uuid, gen);
                        if (matches(r.headers(), target)) return target;
                    }
                } catch (RuntimeException ignored) { /* Invalid discovery cannot authorize a retry. */ }
            }
            throw new GenerationMismatch(null, null);
        } catch (IOException e) {
            throw new SimpleDbError(0, 0, "08006", e.getMessage(), true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SimpleDbError(0, 0, "HY000", "interrupted", false);
        }
    }

    void verifyRetry(String key) {
        check(key);
        if (identity != null) {
            try {
                if (!identity.equals(discover())) retire();
            } catch (GenerationMismatch mismatch) {
                retire();
            }
            check(key);
        }
    }

    private void validate(HttpResponse<?> resp, String key, String body) {
        if (!matches(resp.headers(), identity)) retire();
        if (resp.statusCode() == 409 && body != null) {
            try {
                if (MiniJson.parse(body) instanceof Map<?, ?> parsed &&
                    parsed.get("error") instanceof Map<?, ?> error &&
                    "GENERATION_MISMATCH".equals(error.get("code"))) retire();
            } catch (RuntimeException ignored) { /* parseError handles malformed bodies. */ }
        }
        check(key);
    }

    public Map<String, Object> lookupReceipt(ClusterIdentity source, String scope, String key, String digest) {
        return postJson(LOOKUP, Map.of("source", source.json(), "scope", scope, "key", key, "digest", digest), false, false);
    }

    public SimpleDbClient(SimpleDbOptions opts) { this(opts, false); }

    private SimpleDbClient(SimpleDbOptions opts, boolean nativeMode) {
        if (opts == null || opts.url == null || opts.url.isEmpty()) {
            throw new IllegalArgumentException("SimpleDbOptions.url is required");
        }
        this.opts = opts;
        this.baseUrl = opts.url.endsWith("/") ? opts.url.substring(0, opts.url.length() - 1) : opts.url;
        if (opts.httpClient != null) {
            this.http = opts.httpClient;
            this.ownsHttpClient = false;
        } else {
            HttpClient.Builder b = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_2)
                    .connectTimeout(Duration.ofMillis(opts.timeoutMs));
            if (opts.caCertPath != null || opts.clientCertPath != null || opts.clientKeyPath != null) {
                if ((opts.clientCertPath != null && !opts.clientCertPath.isEmpty()) != (opts.clientKeyPath != null && !opts.clientKeyPath.isEmpty())) {
                    throw new IllegalArgumentException("both clientCertPath and clientKeyPath must be provided for mTLS");
                }
                b.sslContext(buildSslContext(opts.caCertPath, opts.clientCertPath, opts.clientKeyPath));
            }
            this.http = b.build();
            this.ownsHttpClient = true;
        }
        this.identity = nativeMode ? discover() : null;
    }

    @Override
    public void close() {
        retire();
        if (ownsHttpClient && (Object) http instanceof AutoCloseable ac) {
            try { ac.close(); } catch (Exception ignored) {}
        }
    }

    public long lastLsn() { return lastLsn.get(); }

    void observeLsn(long lsn) {
        lastLsn.accumulateAndGet(lsn, Math::max);
    }

    public Map<String, Object> health() {
        return getJson("/v1/health");
    }

    public QueryResult query(String sql) { return query(sql, List.of()); }

    public QueryResult query(String sql, List<Object> params) {
        return queryInternal(sql, params, null, null);
    }

    QueryResult queryInternal(String sql, List<Object> params, String txId, String traceparent) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("sql", sql);
        body.put("params", MiniJson.sqlParams(params));
        if (txId != null) body.put("tx_id", txId);
        boolean isWrite = txId == null && (sql.contains(";") || looksLikeWrite(sql));
        ResponseEnvelope env = sendJson("POST", "/v1/query", body, isWrite, txId == null, traceparent, txId);
        QueryResult res = QueryResult.fromMap(env.body, env.traceId);
        return res;
    }

    @SuppressWarnings("unchecked")
    public List<QueryResult> queryBatch(List<Statement> statements) {
        List<Map<String, Object>> qs = new ArrayList<>(statements.size());
        boolean hasWrite = false;
        for (Statement st : statements) {
            if (looksLikeWrite(st.sql())) hasWrite = true;
            qs.add(Map.of("sql", st.sql(), "params", MiniJson.sqlParams(st.params())));
        }
        ResponseEnvelope env = sendJson("POST", "/v1/query/batch", Map.of("queries", qs), false, !hasWrite, null, null);
        List<QueryResult> out = new ArrayList<>();
        if (env.body.get("results") instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Map<?, ?> m) out.add(QueryResult.fromMap((Map<String, Object>) m, env.traceId));
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    public long txBatch(List<Statement> statements, String isolation) {
        List<Map<String, Object>> stmts = new ArrayList<>(statements.size());
        for (Statement st : statements) {
            stmts.add(Map.of("sql", st.sql(), "params", MiniJson.sqlParams(st.params())));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("statements", stmts);
        if (isolation != null) body.put("isolation", isolation);
        ResponseEnvelope env = sendJson("POST", "/v1/tx/batch", body, true, true, null, null);
        long commitLsn = QueryResult.asLong(env.body.get("commit_lsn"), 0L);
        return commitLsn;
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> queryStream(String sql, List<Object> params, Consumer<List<Object>> onRow) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("sql", sql);
        body.put("params", MiniJson.sqlParams(params));
        HttpRequest req = buildRequest("POST", "/v1/query/stream", MiniJson.stringify(body), null, null, null);
        try {
            HttpResponse<java.io.InputStream> resp = http.send(req, HttpResponse.BodyHandlers.ofInputStream());
            try (java.io.InputStream in = resp.body()) {
                validate(resp, null, null);
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    String errBody = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                    validate(resp, null, errBody);
                    throw parseError(resp.statusCode(), errBody);
                }
                BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
                String first = br.readLine();
                if (first == null) throw new SimpleDbError(500, 500, "HY000", "empty NDJSON stream", false);
                Map<String, Object> header = (Map<String, Object>) MiniJson.parse(first);
                observe(resp, header, null);
                String line;
                while ((line = br.readLine()) != null) {
                    check(null);
                    if (line.isBlank()) continue;
                    onRow.accept((List<Object>) MiniJson.parse(line));
                }
                check(null);
                return header;
            }
        } catch (IOException e) {
            check(null);
            throw new SimpleDbError(0, 0, "08006", e.getMessage(), true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SimpleDbError(0, 0, "HY000", "interrupted", false);
        }
    }

    public SimpleDbTransaction beginTx(String isolation, boolean readOnly) {
        Map<String, Object> body = new LinkedHashMap<>();
        if (isolation != null) body.put("isolation", isolation);
        if (readOnly) body.put("read_only", true);
        Map<String, Object> res = postJson("/v1/tx/begin", body, false, true);
        long readLsn = QueryResult.asLong(res.get("read_lsn"), 0L);
        return new SimpleDbTransaction(this, String.valueOf(res.get("tx_id")), readLsn);
    }

    public <T> T withTransaction(String isolation, Function<SimpleDbTransaction, T> fn) {
        int maxAttempts = opts.maxRetries + 1;
        SimpleDbError lastErr = null;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            if (attempt > 0) { sleepBackoff(attempt); verifyRetry(null); }
            boolean commitPhase = false;
            try (SimpleDbTransaction tx = beginTx(isolation, false)) {
                T out = fn.apply(tx);
                commitPhase = true;
                tx.commit();
                return out;
            } catch (SimpleDbError err) {
                lastErr = err;
                int st = err.httpStatus();
                // Never re-run fn on ambiguous commit failure (transport or 502/503/504)
                if (commitPhase && (st == 0 || st == 502 || st == 503 || st == 504)) {
                    throw err;
                }
                if (!err.isRetryable() || attempt + 1 >= maxAttempts) throw err;
            }
        }
        throw lastErr;
    }

    Map<String, Object> getJson(String path) {
        return sendJson("GET", path, null, false, true, null, null).body;
    }

    Map<String, Object> postJson(String path, Map<String, Object> body, boolean withIdem, boolean retryable) {
        return sendJson("POST", path, body, withIdem, retryable, null, null).body;
    }

    Map<String, Object> postJsonWithTx(String path, Map<String, Object> body, String txId, boolean withIdem, boolean retryable) {
        return sendJson("POST", path, body, withIdem ? UUID.randomUUID().toString() : null, retryable, null, txId).body;
    }

    Map<String, Object> postJsonWithTxIdem(String path, Map<String, Object> body, String txId, String idemKey, boolean retryable) {
        return sendJson("POST", path, body, idemKey, retryable, null, txId).body;
    }

    int maxRetries() { return opts.maxRetries; }

    void backoffSleep(int attempt) { sleepBackoff(attempt); }

    private record ResponseEnvelope(Map<String, Object> body, String traceId) {}

    private ResponseEnvelope sendJson(String method, String path, Map<String, Object> body, boolean withIdem, boolean allowRetry, String traceparent, String txId) {
        return sendJson(method, path, body, withIdem ? UUID.randomUUID().toString() : null, allowRetry, traceparent, txId);
    }

    @SuppressWarnings("unchecked")
    private ResponseEnvelope sendJson(String method, String path, Map<String, Object> body, String idemKey, boolean allowRetry, String traceparent, String txId) {
        String jsonBody = body != null ? MiniJson.stringify(body) : null;
        int maxAttempts = allowRetry ? opts.maxRetries + 1 : 1;
        RuntimeException lastErr = null;

        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            if (attempt > 0) { sleepBackoff(attempt); verifyRetry(idemKey); }
            HttpRequest req = buildRequest(method, path, jsonBody, idemKey, traceparent, txId);
            try {
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                validate(resp, idemKey, resp.body());
                String traceId = resp.headers().firstValue("x-db-trace-id").orElse(null);
                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    Object parsed = MiniJson.parse(resp.body());
                    if (!LOOKUP.equals(path)) observe(resp, parsed, idemKey);
                    return new ResponseEnvelope((Map<String, Object>) parsed, traceId);
                }
                SimpleDbError err = parseError(resp.statusCode(), resp.body());
                lastErr = err;
                if (!err.isRetryable() || attempt + 1 >= maxAttempts) throw err;
            } catch (IOException e) {
                check(idemKey);
                lastErr = new SimpleDbError(0, 0, "08006", e.getMessage(), true);
                if (attempt + 1 >= maxAttempts) throw lastErr;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SimpleDbError(0, 0, "HY000", "interrupted", false);
            }
        }
        throw lastErr;
    }

    private synchronized void observe(HttpResponse<?> resp, Object body, String key) {
        check(key);
        var global = resp.headers().firstValue("x-db-global-ts");
        if (global.isPresent()) {
            try { lastGlobalTs.accumulateAndGet(Long.parseLong(global.get()), Math::max); }
            catch (NumberFormatException ignored) {}
        } else if (resp.headers().firstValue("x-db-catalog-version").isEmpty()) {
            resp.headers().firstValue("x-db-lsn").ifPresent(v -> {
                try { observeLsn(Long.parseLong(v)); } catch (NumberFormatException ignored) {}
            });
            if (body instanceof Map<?, ?> data) {
                for (String name : List.of("lsn", "read_lsn", "commit_lsn"))
                    observeLsn(QueryResult.asLong(data.get(name), 0L));
            }
        }
    }

    private HttpRequest buildRequest(String method, String path, String jsonBody, String idemKey, String traceparent, String txId) {
        check(idemKey);
        String rp = txId != null ? "primary" : opts.readPreference;
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(Duration.ofMillis(opts.timeoutMs))
                .header("Content-Type", "application/json")
                .header("X-DB-Tenant", opts.tenant)
                .header("X-DB-Database", opts.database)
                .header("X-DB-Durability", opts.durability)
                .header("X-DB-Read-Preference", rp);
        if (identity != null) b.header(CLUSTER, identity.clusterUuid()).header(GENERATION, Long.toString(identity.generation()));
        if (txId != null) b.header("X-Tx-Id", txId);
        if (opts.apiKey != null && !opts.apiKey.isEmpty()) b.header("Authorization", "Bearer " + opts.apiKey);
        if (!LOOKUP.equals(path) && lastGlobalTs.get() > 0) b.header("X-DB-Min-Global-Ts", Long.toString(lastGlobalTs.get()));
        long cur = lastLsn.get();
        if (!LOOKUP.equals(path) && cur > 0) b.header("X-DB-Min-LSN", Long.toString(cur));
        if (idemKey != null) b.header("Idempotency-Key", idemKey);
        if (traceparent != null) b.header("traceparent", traceparent);
        if ("GET".equals(method)) b.GET();
        else b.method(method, HttpRequest.BodyPublishers.ofString(jsonBody != null ? jsonBody : "{}"));
        return b.build();
    }

    @SuppressWarnings("unchecked")
    private static SimpleDbError parseError(int status, String body) {
        try {
            Object p = MiniJson.parse(body);
            if (p instanceof Map<?, ?> m && m.get("error") instanceof Map<?, ?> e) {
                Map<String, Object> em = (Map<String, Object>) e;
                int code = (int) QueryResult.asLong(em.get("code"), status);
                String st = em.get("sql_state") != null ? String.valueOf(em.get("sql_state")) : "HY000";
                String msg = em.get("message") != null ? String.valueOf(em.get("message")) : body;
                boolean retry = Boolean.TRUE.equals(em.get("retryable"));
                Integer index = em.get("statement_index") instanceof Number n ? n.intValue() : null;
                return new SimpleDbError(status, code, st, msg, retry, index);
            }
        } catch (RuntimeException ignored) {}
        return new SimpleDbError(status, status, "HY000", body, status == 429 || status == 502 || status == 503 || status == 504);
    }

    static String stripLeadingSqlNoise(String sql) {
        String s = sql;
        while (true) {
            s = s.stripLeading();
            if (s.startsWith("--") && (s.length() == 2 || s.charAt(2) <= ' ')) {
                int nl = s.indexOf('\n');
                s = nl < 0 ? "" : s.substring(nl + 1);
            } else if (s.startsWith("#")) {
                int nl = s.indexOf('\n');
                s = nl < 0 ? "" : s.substring(nl + 1);
            } else if (s.startsWith("/*!")) {
                int i = 3;
                while (i < s.length() && i < 9 && s.charAt(i) >= '0' && s.charAt(i) <= '9') i++;
                s = s.substring(i);
            } else if (s.startsWith("/*")) {
                int end = s.indexOf("*/", 2);
                s = end < 0 ? "" : s.substring(end + 2);
            } else if (s.startsWith("*/")) {
                s = s.substring(2);
            } else if (s.startsWith("(")) {
                s = s.substring(1);
            } else {
                return s;
            }
        }
    }

    static boolean looksLikeWrite(String sql) {
        String t = stripLeadingSqlNoise(sql);
        if (t.isEmpty()) return false;
        int end = 0;
        while (end < t.length()) {
            char c = t.charAt(end);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') end++;
            else break;
        }
        String first = t.substring(0, end).toUpperCase();
        if (first.isEmpty()) return true;
        return switch (first) {
            case "SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN" -> {
                String u = t.replaceAll("\\s+", " ").toUpperCase();
                yield u.contains("FOR UPDATE") || u.contains("FOR SHARE") || u.contains("LOCK IN SHARE MODE");
            }
            case "WITH" -> {
                String u = t.replaceAll("\\s+", " ").toUpperCase();
                yield u.contains("INSERT") || u.contains("UPDATE") || u.contains("DELETE") || u.contains("REPLACE")
                        || u.contains("FOR UPDATE") || u.contains("FOR SHARE") || u.contains("LOCK IN SHARE MODE");
            }
            default -> true;
        };
    }

    private void sleepBackoff(int attempt) {
        long delay = Math.min(opts.baseBackoffMs * (1L << Math.min(attempt - 1, 10)), 5_000L);
        try { Thread.sleep(delay); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    private static SSLContext buildSslContext(String caPath, String certPath, String keyPath) {
        try {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            TrustManager[] tms = null;
            if (caPath != null && !caPath.isEmpty()) {
                KeyStore ts = KeyStore.getInstance(KeyStore.getDefaultType());
                ts.load(null, null);
                int idx = 0;
                for (byte[] der : parsePemBlocks(Files.readString(Path.of(caPath)), "CERTIFICATE")) {
                    Certificate c = cf.generateCertificate(new ByteArrayInputStream(der));
                    ts.setCertificateEntry("ca-" + (idx++), c);
                }
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ts);
                tms = tmf.getTrustManagers();
            }

            KeyManager[] kms = null;
            if (certPath != null && keyPath != null && !certPath.isEmpty() && !keyPath.isEmpty()) {
                List<byte[]> certDers = parsePemBlocks(Files.readString(Path.of(certPath)), "CERTIFICATE");
                Certificate[] chain = new Certificate[certDers.size()];
                for (int i = 0; i < certDers.size(); i++) {
                    chain[i] = cf.generateCertificate(new ByteArrayInputStream(certDers.get(i)));
                }
                byte[] keyDer = parsePemBlocks(Files.readString(Path.of(keyPath)), "PRIVATE KEY").get(0);
                PrivateKey pk = loadPkcs8Key(keyDer);
                KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
                ks.load(null, null);
                char[] pass = "simpledb".toCharArray();
                ks.setKeyEntry("client", pk, pass, chain);
                KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(ks, pass);
                kms = kmf.getKeyManagers();
            }

            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(kms, tms, new SecureRandom());
            return ctx;
        } catch (Exception e) {
            throw new IllegalStateException("failed to initialize SimpleDB TLS/mTLS SSLContext: " + e.getMessage(), e);
        }
    }

    private static PrivateKey loadPkcs8Key(byte[] der) throws Exception {
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
        for (String alg : new String[] { "RSA", "EC", "Ed25519" }) {
            try { return KeyFactory.getInstance(alg).generatePrivate(spec); } catch (Exception ignored) {}
        }
        throw new IllegalArgumentException("unsupported PKCS#8 private key algorithm");
    }

    private static List<byte[]> parsePemBlocks(String pem, String kind) {
        List<byte[]> out = new ArrayList<>();
        String begin = "-----BEGIN " + kind + "-----";
        String end = "-----END " + kind + "-----";
        int from = 0;
        while (true) {
            int s = pem.indexOf(begin, from);
            if (s < 0) break;
            int e = pem.indexOf(end, s + begin.length());
            if (e < 0) break;
            String b64 = pem.substring(s + begin.length(), e).replaceAll("\\s+", "");
            out.add(Base64.getDecoder().decode(b64));
            from = e + end.length();
        }
        if (out.isEmpty()) throw new IllegalArgumentException("no PEM " + kind + " block found");
        return out;
    }
}
