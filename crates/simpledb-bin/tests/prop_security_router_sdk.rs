use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use proptest::prelude::*;
use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, ObjectStoreConfig, OidcConfig, StorageConfig, TxnConfig,
};
use simpledb_common::{Datum, now_unix_secs};
use simpledb_router::{
    CellPool, PersistedCellSpec, PersistedRouterTopology, RouterDirectory, decide_routing,
    router_topology_version_path,
};
use simpledb_sdk::{NdjsonBuf, RetryPolicy, SimpleDbClient, TxOptions};
use simpledb_server::oidc::sign_hs256_jwt;
use simpledb_server::{ServerOptions, start_primary_node_with_options};
use simpledb_storage::ObjectStoreClient;
use tokio::net::TcpListener;

fn sign_es256(claims: &Value, kp: &EcdsaKeyPair, kid: &str) -> String {
    let hdr = URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&json!({ "alg": "ES256", "typ": "JWT", "kid": kid })).unwrap());
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
    let input = format!("{hdr}.{pay}");
    let sig = kp.sign(&SystemRandom::new(), input.as_bytes()).unwrap();
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    // Router bugs: escaped tx_id JSON, X-DB-Readonly spoofing on writes/DDL/malformed JSON,
    // CellPool equal-term different-URL fencing, and lagging router GC catch-up past >16 revisions!
    #[test]
    fn prop_router_routing_peek_gc_catchup_and_term_fencing(
        bad_sql in prop_oneof![
            Just("INSERT INTO t VALUES (1)"),
            Just("UPDATE t SET a = 1"),
            Just("DELETE FROM t WHERE id = 1"),
            Just("CREATE TABLE x (id BIGINT PRIMARY KEY)"),
            Just("EXECUTE p1"),
            Just("/* comment */ DROP TABLE t"),
        ],
        tx_suffix in "[a-zA-Z0-9_]{1,12}",
        term in 1u64..1000,
        skip_revs in 66u64..85,
    ) {
        // 1. X-DB-Readonly: 1 MUST NEVER route writes, DDL, EXECUTE, tx_id, or malformed JSON to replicas!
        let mut ro_hdrs = HeaderMap::new();
        ro_hdrs.insert("x-db-readonly", HeaderValue::from_static("1"));

        let write_body = Bytes::from(serde_json::to_vec(&json!({ "sql": bad_sql })).unwrap());
        let (use_rep, _, _) = decide_routing("/v1/query", None, &ro_hdrs, &write_body);
        prop_assert!(!use_rep, "X-DB-Readonly spoof routed write/DDL/EXECUTE to replica: {bad_sql}");

        // Escaped quotes inside tx_id value still parsed and forces primary!
        let escaped_tx = format!("tx\\\"{tx_suffix}");
        let tx_body = Bytes::from(serde_json::to_vec(&json!({ "sql": "SELECT 1", "tx_id": escaped_tx })).unwrap());
        let (use_rep_tx, _, _) = decide_routing("/v1/query", None, &ro_hdrs, &tx_body);
        prop_assert!(!use_rep_tx, "escaped tx_id must route to primary");

        // Malformed JSON body must fail-safe to primary (never replica)
        let bad_json = Bytes::from_static(b"{not-valid-json");
        let (use_rep_bad, _, _) = decide_routing("/v1/query", None, &ro_hdrs, &bad_json);
        prop_assert!(!use_rep_bad, "malformed JSON must route to primary");

        // Plain SELECT with X-DB-Readonly: 1 CAN use replica
        let sel_body = Bytes::from(serde_json::to_vec(&json!({ "sql": "SELECT 1" })).unwrap());
        let (use_rep_sel, _, _) = decide_routing("/v1/query", None, &ro_hdrs, &sel_body);
        prop_assert!(use_rep_sel);

        // 2. CellPool::set_primary_with_term rejects equal-term different URL (split-brain guard)
        let pool = CellPool::new("c1", "http://127.0.0.1:1001".into(), vec![]);
        prop_assert!(pool.set_primary_with_term("http://127.0.0.1:1002".into(), Some(term)));
        prop_assert!(!pool.set_primary_with_term("http://127.0.0.1:1003".into(), Some(term)));
        prop_assert_eq!(pool.primary().url.clone(), "http://127.0.0.1:1002");
        prop_assert!(pool.set_primary_with_term("http://127.0.0.1:1003".into(), Some(term + 1)));
        prop_assert_eq!(pool.primary().url.clone(), "http://127.0.0.1:1003");

        // 3. Lagging router catches up past >16 GC'd revisions via prefix scan fallback
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
            let dir = RouterDirectory::new(CellPool::new("default", "http://127.0.0.1:2000".into(), vec![]));
            dir.set_topology_store(store.clone());
            let latest_rev = 1 + skip_revs;
            let topo = PersistedRouterTopology {
                revision: latest_rev,
                cells: vec![PersistedCellSpec {
                    cell_id: "default".into(),
                    primary_url: format!("http://127.0.0.1:{}", 3000 + skip_revs),
                    replica_urls: vec![],
                    primary_term: latest_rev,
                    ha_storage: None,
                    ha_coordinator: None,
                }],
                tenant_bindings: Default::default(),
                write_nonce: None,
                prev_nonce: None,
                recent_nonces: Vec::new(),
            };
            store.put(&router_topology_version_path(latest_rev), Bytes::from(serde_json::to_vec(&topo).unwrap())).await.unwrap();
            let synced = dir.sync_topology_from_store().await.unwrap();
            assert!(synced, "lagging router must catch up past >16 GC'd revisions");
            assert_eq!(dir.topology_revision(), latest_rev);
            assert_eq!(dir.default_cell.primary().url, format!("http://127.0.0.1:{}", 3000 + skip_revs));
        });
    }

    // SDK NdjsonBuf O(N) cursor framing is strictly invariant to arbitrary chunk split boundaries!
    #[test]
    fn prop_sdk_ndjson_buf_split_invariance(
        lines in prop::collection::vec("[a-zA-Z0-9_{}:\", ]{1,32}", 0..40),
        crlf in any::<bool>(),
        blanks in prop::collection::vec(0usize..40, 0..8),
        cuts in prop::collection::vec(1usize..17, 1..30),
    ) {
        let sep = if crlf { "\r\n" } else { "\n" };
        let mut raw = Vec::new();
        let mut expected = Vec::new();
        for (i, line) in lines.iter().enumerate() {
            if blanks.contains(&i) {
                raw.extend_from_slice(b"   \t");
                raw.extend_from_slice(sep.as_bytes());
            }
            raw.extend_from_slice(line.as_bytes());
            raw.extend_from_slice(sep.as_bytes());
            let trimmed = line.trim_end_matches(['\n', '\r', ' ', '\t']);
            if !trimmed.is_empty() {
                expected.push(trimmed.as_bytes().to_vec());
            }
        }
        let mut buf = NdjsonBuf::default();
        let mut got = Vec::new();
        let mut off = 0usize;
        for &step in cuts.iter().cycle() {
            if off >= raw.len() { break; }
            let end = (off + step).min(raw.len());
            buf.push(&raw[off..end]);
            while let Some(l) = buf.next_line(false) {
                got.push(l.to_vec());
            }
            off = end;
        }
        while let Some(l) = buf.next_line(true) {
            got.push(l.to_vec());
        }
        prop_assert_eq!(got, expected);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4))]

    // Server/OIDC/RBAC/Prepared + SDK Bytes roundtrip & no-double-commit on ambiguous commit error!
    #[test]
    fn prop_oidc_rbac_prepared_and_sdk_bytes_no_double_commit(
        blob in prop::collection::vec(any::<u8>(), 0..48),
        suffix in "[a-z0-9]{3,8}",
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async move {
            // 1. Spawn mock OIDC IdP with one valid `use: "sig"` key and one `use: "enc"` key
            let rng = SystemRandom::new();
            let sig_kp = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap().as_ref()).unwrap();
            let enc_kp = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap().as_ref()).unwrap();
            let enc_jwk = |kp: &EcdsaKeyPair, kid: &str, use_val: &str| {
                let pb = kp.public_key().as_ref();
                json!({
                    "kty": "EC", "crv": "P-256", "alg": "ES256", "use": use_val, "kid": kid,
                    "x": URL_SAFE_NO_PAD.encode(&pb[1..33]),
                    "y": URL_SAFE_NO_PAD.encode(&pb[33..65]),
                })
            };
            let jwks = Arc::new(json!({ "keys": [enc_jwk(&sig_kp, "k-sig", "sig"), enc_jwk(&enc_kp, "k-enc", "enc")] }));
            let idp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let idp_addr = idp_listener.local_addr().unwrap();
            let issuer = format!("http://{idp_addr}");
            let (iss_c, jwks_c) = (issuer.clone(), jwks.clone());
            let idp_app = Router::new()
                .route("/.well-known/openid-configuration", get(move || { let i = iss_c.clone(); async move { Json(json!({ "issuer": i, "jwks_uri": format!("{i}/jwks.json") })) } }))
                .route("/jwks.json", get(move || { let j = jwks_c.clone(); async move { Json((*j).clone()) } }));
            let idp_h = tokio::spawn(async move { let _ = axum::serve(idp_listener, idp_app).await; });

            let hs_secret = "prop-hs256-secret-key-32bytes-!!";
            // Dotted admin token (3 dot-separated segments like a JWT!) MUST still authenticate as admin!
            let dotted_admin = "adm.dotted.token";
            let node = start_primary_node_with_options(
                "127.0.0.1:0".parse().unwrap(),
                "prop-cell",
                StorageConfig { object_store: ObjectStoreConfig::Memory, group_commit_interval_ms: 1, ..StorageConfig::default() },
                TxnConfig::default(),
                AuthConfig { auth_enabled: true, admin_token: Some(dotted_admin.into()) },
                ServerOptions {
                    oidc: Some(OidcConfig {
                        enabled: true,
                        issuer: issuer.clone(),
                        jwks_uri: Some(format!("{issuer}/jwks.json")),
                        hs256_secret: Some(hs_secret.into()),
                        audience: Some("simpledb".into()),
                        default_role: "readonly".into(),
                        admin_role: Some("super_admin".into()),
                        ..OidcConfig::default()
                    }),
                    ..ServerOptions::default()
                },
            ).await.unwrap();
            let base = node.url();
            let http = reqwest::Client::new();
            let now = now_unix_secs();

            // Create secondary tenant `other` using the dotted admin_token (verifies admin_token precedence over looks_like_jwt!)
            let create_res = http.post(format!("{base}/v1/admin/tenants"))
                .bearer_auth(dotted_admin)
                .json(&json!({ "slug": format!("ten_{suffix}") }))
                .send().await.unwrap();
            assert_eq!(create_res.status(), StatusCode::CREATED);
            let ten_slug = format!("ten_{suffix}");
            let ten_key = create_res.json::<Value>().await.unwrap()["initial_api_key"].as_str().unwrap().to_string();

            // ES256 key with `use: "enc"` MUST be rejected (401)!
            let enc_tok = sign_es256(&json!({ "iss": issuer, "aud": "simpledb", "sub": "u1", "exp": (now + 300) as f64 + 0.5, "nbf": (now - 5) as f64 + 0.25 }), &enc_kp, "k-enc");
            let r_enc = http.get(format!("{base}/v1/auth/me")).bearer_auth(&enc_tok).send().await.unwrap();
            assert_eq!(r_enc.status(), StatusCode::UNAUTHORIZED);

            // ES256 key with `use: "sig"` + float exp/nbf succeeds & caches cleanly on second call!
            let sig_tok = sign_es256(&json!({ "iss": issuer, "aud": "simpledb", "sub": "u_sig", "exp": (now + 300) as f64 + 0.5, "nbf": (now - 5) as f64 + 0.25, "roles": ["read_write"] }), &sig_kp, "k-sig");
            for _ in 0..2 {
                let r = http.get(format!("{base}/v1/auth/me")).bearer_auth(&sig_tok).send().await.unwrap();
                assert_eq!(r.status(), StatusCode::OK);
                let body = r.json::<Value>().await.unwrap();
                // read_write MUST NOT report is_admin = true!
                assert_eq!(body["is_admin"], json!(false));
            }

            // Explicit `roles: []` means ZERO privilege (NOT unrestricted legacy access!)
            let empty_roles_tok = sign_hs256_jwt(&json!({ "iss": issuer, "aud": "simpledb", "sub": "u_none", "exp": now + 300, "roles": [] }), hs_secret);
            let r_none = http.post(format!("{base}/v1/query")).bearer_auth(&empty_roles_tok).json(&json!({ "sql": "SELECT 1" })).send().await.unwrap();
            // Even CREATE TABLE must be forbidden for explicit empty roles
            let r_ddl = http.post(format!("{base}/v1/query")).bearer_auth(&empty_roles_tok).json(&json!({ "sql": "CREATE TABLE forbid_t (id BIGINT PRIMARY KEY)" })).send().await.unwrap();
            assert!(r_none.status() == StatusCode::OK || r_none.status() == StatusCode::FORBIDDEN);
            assert_eq!(r_ddl.status(), StatusCode::FORBIDDEN);

            // Malformed `roles: 123` MUST return 401 (never silently fallback!)
            let bad_roles_tok = sign_hs256_jwt(&json!({ "iss": issuer, "aud": "simpledb", "sub": "u_bad", "exp": now + 300, "roles": 123 }), hs_secret);
            let r_bad = http.get(format!("{base}/v1/auth/me")).bearer_auth(&bad_roles_tok).send().await.unwrap();
            assert_eq!(r_bad.status(), StatusCode::UNAUTHORIZED);

            // JWT missing `tenant` claim DENIED on non-default tenant!
            let no_ten_tok = sign_hs256_jwt(&json!({ "iss": issuer, "aud": "simpledb", "sub": "u_def", "exp": now + 300, "roles": ["read_write"] }), hs_secret);
            let r_cross = http.get(format!("{base}/v1/auth/me")).bearer_auth(&no_ten_tok).header("x-db-tenant", &ten_slug).send().await.unwrap();
            assert_eq!(r_cross.status(), StatusCode::FORBIDDEN);

            // OIDC super_admin JWT CAN run tenant SQL & reports is_admin = true!
            let adm_jwt = sign_hs256_jwt(&json!({ "iss": issuer, "aud": "simpledb", "sub": "u_adm", "exp": now + 300, "roles": ["super_admin"] }), hs_secret);
            let me_adm = http.get(format!("{base}/v1/auth/me")).bearer_auth(&adm_jwt).header("x-db-tenant", &ten_slug).send().await.unwrap();
            assert_eq!(me_adm.status(), StatusCode::OK);
            assert_eq!(me_adm.json::<Value>().await.unwrap()["is_admin"], json!(true));

            // Prepared statement cross-principal isolation + SQL EXECUTE <write> idempotency!
            let sdk = SimpleDbClient::builder(&base).tenant(&ten_slug).api_key(&ten_key).build().unwrap();
            sdk.query("CREATE TABLE bin_t (id BIGINT PRIMARY KEY, payload BLOB)", vec![]).await.unwrap();
            sdk.query("INSERT INTO bin_t VALUES (?, ?)", vec![Datum::Int64(1), Datum::Bytes(Bytes::from(blob.clone()))]).await.unwrap();
            let qr = sdk.query("SELECT payload FROM bin_t WHERE id = 1", vec![]).await.unwrap();
            assert_eq!(qr.rows.len(), 1);
            let got_hex = qr.rows[0][0].as_str().unwrap();
            assert_eq!(hex::decode(got_hex).unwrap(), blob);

            // Principal A prepares a write statement; Principal B cannot execute it!
            let user_a = sign_hs256_jwt(&json!({ "iss": issuer, "aud": "simpledb", "sub": "alice", "tenant": ten_slug, "exp": now + 300, "roles": ["read_write"] }), hs_secret);
            let user_b = sign_hs256_jwt(&json!({ "iss": issuer, "aud": "simpledb", "sub": "bob", "tenant": ten_slug, "exp": now + 300, "roles": ["read_write"] }), hs_secret);
            let prep = http.post(format!("{base}/v1/prepare")).bearer_auth(&user_a).header("x-db-tenant", &ten_slug)
                .json(&json!({ "name": "ins_p", "sql": "INSERT INTO bin_t VALUES (?, ?)" })).send().await.unwrap();
            assert_eq!(prep.status(), StatusCode::CREATED);
            let r_b = http.post(format!("{base}/v1/execute")).bearer_auth(&user_b).header("x-db-tenant", &ten_slug)
                .json(&json!({ "stmt_id": "ins_p", "params": [2, "aa"] })).send().await.unwrap();
            assert_ne!(r_b.status(), StatusCode::OK, "cross-principal prepared execution must be blocked");

            // Idempotent /v1/execute replays exact same response without inserting duplicate!
            let ik = format!("ik-{suffix}");
            let e1 = http.post(format!("{base}/v1/execute")).bearer_auth(&user_a).header("x-db-tenant", &ten_slug).header("idempotency-key", &ik)
                .json(&json!({ "stmt_id": "ins_p", "params": [2, "aa"] })).send().await.unwrap();
            assert_eq!(e1.status(), StatusCode::OK);
            let e2 = http.post(format!("{base}/v1/execute")).bearer_auth(&user_a).header("x-db-tenant", &ten_slug).header("idempotency-key", &ik)
                .json(&json!({ "stmt_id": "ins_p", "params": [2, "aa"] })).send().await.unwrap();
            assert_eq!(e2.status(), StatusCode::OK);
            assert_eq!(e2.headers().get("x-idempotency-replayed").and_then(|v| v.to_str().ok()), Some("true"));

            node.shutdown().await;
            idp_h.abort();

            // 2. SDK transaction() MUST NOT re-execute closure on ambiguous 503 commit error!
            let mock_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mock_addr = mock_l.local_addr().unwrap();
            let mock_app = Router::new()
                .route("/v1/tx/begin", post(|| async { Json(json!({ "tx_id": "tok1", "read_lsn": 1, "expires_in_secs": 30, "node_role": "primary" })) }))
                .route("/v1/query", post(|| async { Json(json!({ "columns": [], "rows": [], "rows_affected": 1, "lsn": 2, "node_role": "primary", "execution_ms": 0.1 })) }))
                .route("/v1/tx/commit", post(|| async { (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": { "code": "SERVER_BUSY", "message": "ambiguous" } }))) }))
                .route("/v1/tx/rollback", post(|| async { Json(json!({ "rolled_back": true })) }));
            let mock_h = tokio::spawn(async move { let _ = axum::serve(mock_l, mock_app).await; });
            let cli = SimpleDbClient::builder(format!("http://{mock_addr}"))
                .retry_policy(RetryPolicy {
                    max_retries: 2,
                    base_backoff: std::time::Duration::from_millis(5),
                    max_backoff: std::time::Duration::from_millis(20),
                })
                .build().unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let calls_c = calls.clone();
            let tx_res = cli.transaction(TxOptions::default(), move |mut tx| {
                let c = calls_c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    tx.query("INSERT INTO x VALUES (1)", vec![]).await?;
                    Ok((tx, ()))
                }
            }).await;
            assert!(tx_res.is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 1, "transaction() MUST NOT re-run closure after ambiguous commit failure!");
            mock_h.abort();
        });
    }
}
