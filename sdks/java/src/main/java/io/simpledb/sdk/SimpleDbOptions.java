package io.simpledb.sdk;

public final class SimpleDbOptions {
    public String url;
    public String tenant = "default";
    public String database = "default";
    public String apiKey;
    public String durability = "sync";
    public String readPreference = "auto";
    public int maxRetries = 3;
    public long baseBackoffMs = 50;
    public long timeoutMs = 30_000;
    public String caCertPath;
    public String clientCertPath;
    public String clientKeyPath;
    public java.net.http.HttpClient httpClient;

    public static SimpleDbOptions of(String url) {
        SimpleDbOptions o = new SimpleDbOptions();
        o.url = url;
        return o;
    }

    public SimpleDbOptions tenant(String t) { this.tenant = t; return this; }
    public SimpleDbOptions database(String db) { this.database = db; return this; }
    public SimpleDbOptions apiKey(String k) { this.apiKey = k; return this; }
    public SimpleDbOptions durability(String d) { this.durability = d; return this; }
    public SimpleDbOptions readPreference(String rp) { this.readPreference = rp; return this; }
    public SimpleDbOptions httpClient(java.net.http.HttpClient client) { this.httpClient = client; return this; }
    public SimpleDbOptions tls(String ca, String cert, String key) {
        this.caCertPath = ca;
        this.clientCertPath = cert;
        this.clientKeyPath = key;
        return this;
    }
}
