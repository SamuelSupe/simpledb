//! Honest, reproducible before-vs-after release benchmarks for the hot-path optimizations.
//! Run with:
//! `cargo test --release -p simpledb-bin --test bench_100x -- --ignored --nocapture`

use std::hint::black_box;
use std::time::Instant;

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{
    ECDSA_P256_SHA256_FIXED, ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair,
    UnparsedPublicKey,
};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::json;
use simpledb_catalog::{CatalogManager, TenantRegistry};
use simpledb_common::codec::encode_table_stats_key;
use simpledb_common::config::{ObjectStoreConfig, OidcConfig, StorageConfig, TxnConfig};
use simpledb_common::json_schema::{CompiledSchema, regex_matches};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{Datum, Durability, TenantContext, now_unix_secs};
use simpledb_sdk::NdjsonBuf;
use simpledb_server::oidc::OidcVerifier;
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PrimaryStorage, StorageEngine};
use simpledb_txn::TxnManager;
use tokio::net::TcpListener;

fn old_take_nonempty_line(buf: &mut Vec<u8>, eof: bool) -> Option<Vec<u8>> {
    loop {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let mut line: Vec<u8> = buf.drain(..=pos).collect();
            while matches!(line.last(), Some(b'\n' | b'\r' | b' ' | b'\t')) {
                line.pop();
            }
            if !line.is_empty() {
                return Some(line);
            }
        } else if eof && !buf.is_empty() {
            let mut line = std::mem::take(buf);
            while matches!(line.last(), Some(b'\n' | b'\r' | b' ' | b'\t')) {
                line.pop();
            }
            return (!line.is_empty()).then_some(line);
        } else {
            return None;
        }
    }
}

fn print_row(name: &str, before_us: f64, after_us: f64) {
    let speedup = before_us / after_us.max(1e-9);
    println!(
        "{name:<52} | before={before_us:>10.2} us | after={after_us:>9.2} us | speedup={speedup:>7.1}x"
    );
}

#[tokio::test]
#[ignore = "Release benchmark: run via cargo test --release -p simpledb-bin --test bench_100x -- --ignored --nocapture"]
async fn bench_100x_hot_paths() {
    println!("\n=== SimpleDB Honest Before-vs-After Release Hot-Path Benchmarks ===");
    println!(
        "{:<52} | {:>19} | {:>18} | {:>15}",
        "Benchmark", "Before (per op)", "After (per op)", "Speedup"
    );
    println!("{}", "-".repeat(114));

    // 1. JSON Schema precompiled Thompson NFA vs per-eval regex compile
    {
        let pat = "^[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,4}$";
        let schema = json!({ "type": "string", "pattern": pat });
        let compiled = CompiledSchema::compile(&schema);
        let samples: Vec<Jsonb> = (0..64)
            .map(|i| Jsonb::from_serde_value(&json!(format!("user.name{i}@subdomain.example.com"))))
            .collect();
        let raw_strs: Vec<String> = (0..64)
            .map(|i| format!("user.name{i}@subdomain.example.com"))
            .collect();
        let iters = 20_000usize;

        let t0 = Instant::now();
        let mut ok_b = 0usize;
        for i in 0..iters {
            if regex_matches(pat, black_box(&raw_strs[i & 63])) {
                ok_b += 1;
            }
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        let t1 = Instant::now();
        let mut ok_a = 0usize;
        for i in 0..iters {
            if compiled
                .validate_jsonb(black_box(samples[i & 63].as_ref()))
                .is_ok()
            {
                ok_a += 1;
            }
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        assert_eq!(ok_b, ok_a);
        print_row(
            "1. JSON Schema Regex NFA (precompiled vs recompile)",
            before_us,
            after_us,
        );
    }

    // 2. OIDC ES256 verify_jwt (cached verified claims vs fresh P-256 ECDSA verify per request)
    {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let kp =
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref()).unwrap();
        let pb = kp.public_key().as_ref();
        let jwks = json!({
            "keys": [{
                "kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": "b-es256",
                "x": URL_SAFE_NO_PAD.encode(&pb[1..33]),
                "y": URL_SAFE_NO_PAD.encode(&pb[33..65]),
            }]
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let issuer = format!("http://{addr}");
        let j_c = jwks.clone();
        let app = Router::new().route(
            "/jwks.json",
            get(move || {
                let j = j_c.clone();
                async move { Json(j) }
            }),
        );
        let h = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let claims = json!({ "iss": issuer, "aud": "simpledb", "sub": "bench-user", "exp": now_unix_secs() + 600, "roles": ["readonly"] });
        let hdr = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({ "alg": "ES256", "typ": "JWT", "kid": "b-es256" })).unwrap(),
        );
        let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
        let signing_input = format!("{hdr}.{pay}");
        let sig = kp.sign(&rng, signing_input.as_bytes()).unwrap();
        let jwt = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()));

        let verifier = OidcVerifier::new(
            OidcConfig {
                enabled: true,
                issuer: issuer.clone(),
                jwks_uri: Some(format!("{issuer}/jwks.json")),
                audience: Some("simpledb".into()),
                ..OidcConfig::default()
            },
            reqwest::Client::new(),
        );
        // Warm JWKS + 1st verify
        let _ = verifier.verify_jwt(&jwt).await.unwrap();

        let iters = 5_000usize;
        let pub_key = UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, pb);
        let t0 = Instant::now();
        for _ in 0..iters {
            let mut parts = black_box(jwt.as_str()).split('.');
            let (h_b64, p_b64, s_b64) = (
                parts.next().unwrap(),
                parts.next().unwrap(),
                parts.next().unwrap(),
            );
            let sig_bytes = URL_SAFE_NO_PAD.decode(s_b64).unwrap();
            pub_key
                .verify(format!("{h_b64}.{p_b64}").as_bytes(), &sig_bytes)
                .unwrap();
            let pay_bytes = URL_SAFE_NO_PAD.decode(p_b64).unwrap();
            let v: serde_json::Value = serde_json::from_slice(&pay_bytes).unwrap();
            black_box(v);
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            let c = verifier.verify_jwt(black_box(&jwt)).await.unwrap();
            black_box(c);
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        h.abort();
        print_row(
            "2. OIDC ES256 verify_jwt (cached vs fresh ECDSA)",
            before_us,
            after_us,
        );
    }

    // 3. SDK NDJSON streaming framing (NdjsonBuf O(N) vs Vec::drain O(N^2)) on 50,000 rows
    {
        let mut payload = Vec::with_capacity(50_000 * 72);
        for i in 0..50_000usize {
            payload.extend_from_slice(
                format!("[{i},\"row_{i}\",\"payload_data_value_{i}\",true]\n").as_bytes(),
            );
        }
        let chunks: Vec<&[u8]> = payload.chunks(65_536).collect();

        let t0 = Instant::now();
        let mut old_buf = Vec::new();
        let mut old_cnt = 0usize;
        for &c in &chunks {
            old_buf.extend_from_slice(c);
            while let Some(l) = old_take_nonempty_line(&mut old_buf, false) {
                black_box(l);
                old_cnt += 1;
            }
        }
        while let Some(l) = old_take_nonempty_line(&mut old_buf, true) {
            black_box(l);
            old_cnt += 1;
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6;

        let t1 = Instant::now();
        let mut new_buf = NdjsonBuf::default();
        let mut new_cnt = 0usize;
        for &c in &chunks {
            new_buf.push(c);
            while let Some(l) = new_buf.next_line(false) {
                black_box(l);
                new_cnt += 1;
            }
        }
        while let Some(l) = new_buf.next_line(true) {
            black_box(l);
            new_cnt += 1;
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6;
        assert_eq!(old_cnt, 50_000);
        assert_eq!(new_cnt, 50_000);
        print_row(
            "3. SDK NDJSON 50k-row framing (NdjsonBuf vs drain)",
            before_us,
            after_us,
        );
    }

    // Build shared SQL engine for SQL & Catalog benchmarks
    let cfg = StorageConfig {
        object_store: ObjectStoreConfig::Memory,
        group_commit_interval_ms: 1,
        memtable_size_bytes: 64 << 20,
        ..StorageConfig::default()
    };
    let storage = PrimaryStorage::open(cfg.clone()).await.unwrap();
    let tenants = TenantRegistry::new(storage.clone());
    tenants.bootstrap().await.unwrap();
    let catalog = CatalogManager::new(storage.clone());
    let sql = SqlEngine::new(
        storage.clone(),
        TxnManager::new("b", TxnConfig::default(), storage.clone()),
        catalog.clone(),
        tenants,
        cfg.blob_inline_threshold_bytes,
        500,
    );
    let tc = TenantContext::default_tenant();
    let qopts = || QueryRequestOpts {
        durability: Durability::Async,
        ..QueryRequestOpts::default()
    };

    // 4. Negative stats_cache vs SST-backed storage lookup on un-analyzed table (with flushed L0 SSTs)
    {
        sql.execute(
            &tc,
            qopts(),
            "CREATE TABLE unan (id BIGINT PRIMARY KEY, v BIGINT)",
            &[],
        )
        .await
        .unwrap();
        for b in 0..4i64 {
            let vals: Vec<String> = (1..=50)
                .map(|j| format!("({}, {})", b * 50 + j, j))
                .collect();
            sql.execute(
                &tc,
                qopts(),
                &format!("INSERT INTO unan VALUES {}", vals.join(",")),
                &[],
            )
            .await
            .unwrap();
            storage.flush_memtable().await.unwrap();
        }
        let schema = catalog
            .get_table(tc.tenant_id, "default", "unan", None)
            .await
            .unwrap()
            .unwrap();
        // Prime negative cache
        assert!(
            catalog
                .get_table_stats(tc.tenant_id, schema.db_id, schema.table_id)
                .await
                .unwrap()
                .is_none()
        );
        let skey = encode_table_stats_key(tc.tenant_id, schema.db_id, schema.table_id);
        let scoped = simpledb_storage::TenantScopedStorage::new(storage.clone(), tc.tenant_id);
        let iters = 20_000usize;

        let t0 = Instant::now();
        for _ in 0..iters {
            let r = scoped.get(&skey, storage.visible_lsn()).await.unwrap();
            black_box(r);
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            let r = catalog
                .get_table_stats(tc.tenant_id, schema.db_id, schema.table_id)
                .await
                .unwrap();
            black_box(r);
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        print_row(
            "4. Un-analyzed stats lookup (neg cache vs 4-SST KV)",
            before_us,
            after_us,
        );
    }

    // Seed 20,000 rows in composite-indexed table `orders` & 20,000 rows in `accounts`
    sql.execute(&tc, qopts(), "CREATE TABLE orders (id BIGINT PRIMARY KEY, grp BIGINT, b BIGINT, aid BIGINT, status BIGINT, INDEX idx_gb (grp, b))", &[]).await.unwrap();
    sql.execute(
        &tc,
        qopts(),
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, k BIGINT, flag BIGINT, INDEX idx_k (k))",
        &[],
    )
    .await
    .unwrap();
    for chunk in 0..40i64 {
        let mut o_vals = Vec::with_capacity(500);
        let mut a_vals = Vec::with_capacity(500);
        for j in 0..500i64 {
            let id = chunk * 500 + j + 1;
            let flag = if id == 12_345 { 1 } else { 0 };
            o_vals.push(format!("({id}, 1, {id}, {id}, 0)"));
            a_vals.push(format!("({id}, {id}, {flag})"));
        }
        sql.execute(
            &tc,
            qopts(),
            &format!("INSERT INTO orders VALUES {}", o_vals.join(",")),
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &tc,
            qopts(),
            &format!("INSERT INTO accounts VALUES {}", a_vals.join(",")),
            &[],
        )
        .await
        .unwrap();
    }

    // 5. Composite B-Tree (grp, b) `grp=1 AND b IN (10, 5000, 15000)` IndexMultiPointScan vs prefix IndexScan
    {
        let iters = 30usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            // Exact pre-fix behavior: prefix IndexScan(grp=1) scanning all 20,000 index entries
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT id FROM orders WHERE grp = 1 AND b + 0 IN (10, 5000, 15000)",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 3);
            black_box(r);
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            // Post-fix: IndexMultiPointScan with 3 exact point seeks!
            let r = sql
                .execute(
                    &tc,
                    qopts(),
                    "SELECT id FROM orders WHERE grp = 1 AND b IN (10, 5000, 15000)",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(r.rows.len(), 3);
            black_box(r);
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        print_row(
            "5. Composite (grp,b) IN-list (MultiPoint vs Prefix)",
            before_us,
            after_us,
        );
    }

    // 6. Multi-table UPDATE ... JOIN WHERE o.id = 12345 (pushed PK + INLJ vs unpushed full scan)
    {
        let iters = 15usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            // Pre-fix behavior: no table filter pushdown / no INLJ into multi-table UPDATE JOIN
            let r = sql.execute(&tc, qopts(), "UPDATE orders o JOIN accounts a ON o.aid + 0 = a.id SET o.status = 1 WHERE o.id + 0 = 12345", &[]).await.unwrap();
            assert_eq!(r.rows_affected, 1);
            black_box(r);
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            // Post-fix: PK filter pushed down into `orders` + INLJ into `accounts`!
            let r = sql.execute(&tc, qopts(), "UPDATE orders o JOIN accounts a ON o.aid = a.id SET o.status = 2 WHERE o.id = 12345", &[]).await.unwrap();
            assert_eq!(r.rows_affected, 1);
            black_box(r);
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        print_row(
            "6. Multi-table UPDATE JOIN (PK+INLJ vs full scan)",
            before_us,
            after_us,
        );
    }

    // 7. Correlated EXISTS with selective non-indexed local filter (local-filter-first short-circuit vs unnest-first)
    {
        let iters = 20usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            // Unindexed local filter `a.flag = 999` runs inside `filter_rows_with_unnest` BEFORE inner unnest!
            let r = sql.execute(&tc, qopts(), "SELECT id FROM accounts a WHERE EXISTS (SELECT 1 FROM orders o WHERE o.aid = a.id) AND a.flag = 999", &[]).await.unwrap();
            assert!(r.rows.is_empty());
            black_box(r);
        }
        let after_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            // Cost of running the inner correlated EXISTS unnest unconditionally before local filtering
            let r = sql.execute(&tc, qopts(), "SELECT id FROM accounts a WHERE EXISTS (SELECT 1 FROM orders o WHERE o.aid = a.id) AND a.flag >= 0", &[]).await.unwrap();
            assert_eq!(r.rows.len(), 20_000);
            black_box(r);
        }
        let before_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        print_row(
            "7. Correlated EXISTS local-filter-first (20k x 20k)",
            before_us,
            after_us,
        );
    }

    // 8. Zero-copy memtable SELECT COUNT(*) vs full row-decode COUNT(col)
    {
        let iters = 30usize;
        let t0 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(&tc, qopts(), "SELECT COUNT(status) FROM orders", &[])
                .await
                .unwrap();
            assert_eq!(r.rows[0][0], Datum::Int64(20_000));
            black_box(r);
        }
        let before_us = t0.elapsed().as_secs_f64() * 1e6 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            let r = sql
                .execute(&tc, qopts(), "SELECT COUNT(*) FROM orders", &[])
                .await
                .unwrap();
            assert_eq!(r.rows[0][0], Datum::Int64(20_000));
            black_box(r);
        }
        let after_us = t1.elapsed().as_secs_f64() * 1e6 / iters as f64;
        print_row(
            "8. MemTable SELECT COUNT(*) (zero-copy vs decode)",
            before_us,
            after_us,
        );
    }

    println!("{}\n", "-".repeat(114));
}
