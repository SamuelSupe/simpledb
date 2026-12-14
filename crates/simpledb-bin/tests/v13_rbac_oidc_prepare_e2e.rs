use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};
use simpledb_common::config::{
    AuthConfig, ObjectStoreConfig, OidcConfig, StorageConfig, TxnConfig,
};
use simpledb_common::now_unix_secs;
use simpledb_router::start_router_node;
use simpledb_server::oidc::sign_hs256_jwt;
use simpledb_server::{
    ServerOptions, start_primary_node_with_options, start_replica_node_with_options,
};
use std::sync::Arc;
use tokio::net::TcpListener;

async fn spawn_mock_oidc_idp(es256_kp: &EcdsaKeyPair) -> (String, tokio::task::JoinHandle<()>) {
    let pub_bytes = es256_kp.public_key().as_ref();
    assert_eq!(pub_bytes.len(), 65);
    assert_eq!(pub_bytes[0], 0x04);
    let x_b64 = URL_SAFE_NO_PAD.encode(&pub_bytes[1..33]);
    let y_b64 = URL_SAFE_NO_PAD.encode(&pub_bytes[33..65]);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let issuer = format!("http://{addr}");
    let iss_c = issuer.clone();
    let jwks = Arc::new(json!({
        "keys": [{
            "kty": "EC",
            "crv": "P-256",
            "alg": "ES256",
            "use": "sig",
            "kid": "ci-es256-key",
            "x": x_b64,
            "y": y_b64,
        }]
    }));
    let jwks_c = jwks.clone();
    let app = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || {
                let iss = iss_c.clone();
                async move {
                    Json(json!({
                        "issuer": iss,
                        "authorization_endpoint": format!("{iss}/oauth2/authorize"),
                        "token_endpoint": format!("{iss}/oauth2/token"),
                        "jwks_uri": format!("{iss}/jwks.json"),
                    }))
                }
            }),
        )
        .route(
            "/jwks.json",
            get(move || {
                let j = jwks_c.clone();
                async move { Json((*j).clone()) }
            }),
        );
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (issuer, handle)
}

fn sign_es256_jwt(claims: &Value, kp: &EcdsaKeyPair, kid: &str) -> String {
    let hdr = URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&json!({ "alg": "ES256", "typ": "JWT", "kid": kid })).unwrap());
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
    let input = format!("{hdr}.{pay}");
    let rng = SystemRandom::new();
    let sig = kp.sign(&rng, input.as_bytes()).unwrap();
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

#[tokio::test]
async fn test_v13_rbac_oidc_sso_prepared_api_and_qos_e2e() {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
    let kp = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref()).unwrap();
    let (issuer, idp_handle) = spawn_mock_oidc_idp(&kp).await;

    let tmp = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: tmp.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 2,
        ..StorageConfig::default()
    };
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some("adm-v13-secret".into()),
    };
    let hs_secret = "super-secret-hs256-signing-key-32b";
    let oidc_cfg = OidcConfig {
        enabled: true,
        issuer: issuer.clone(),
        audience: Some("simpledb-studio".into()),
        client_id: Some("studio-client".into()),
        hs256_secret: Some(hs_secret.into()),
        admin_role: Some("platform_admin".into()),
        ..OidcConfig::default()
    };
    let opts = ServerOptions {
        oidc: Some(oidc_cfg),
        ..ServerOptions::default()
    };

    let primary = start_primary_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "rbac-cell",
        scfg.clone(),
        TxnConfig::default(),
        auth.clone(),
        opts.clone(),
    )
    .await
    .unwrap();
    let replica = start_replica_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "rbac-cell",
        scfg,
        TxnConfig::default(),
        auth,
        Some(primary.url()),
        opts,
    )
    .await
    .unwrap();
    let router = start_router_node(
        "127.0.0.1:0".parse().unwrap(),
        primary.url(),
        vec![replica.url()],
    )
    .await
    .unwrap();
    let cli = reqwest::Client::new();
    let base = router.url();

    // 1. OIDC public discovery config endpoint works without auth
    let disc: Value = cli
        .get(format!("{base}/v1/auth/oidc/config"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(disc["enabled"], json!(true));
    assert_eq!(disc["client_id"], json!("studio-client"));
    assert_eq!(
        disc["authorization_endpoint"],
        json!(format!("{issuer}/oauth2/authorize"))
    );
    assert_eq!(
        disc["token_endpoint"],
        json!(format!("{issuer}/oauth2/token"))
    );

    // 2. Create tenant "acme" & custom RBAC roles separating ReadOnly / DML / DDL
    let create_t: Value = cli
        .post(format!("{base}/v1/admin/tenants"))
        .bearer_auth("adm-v13-secret")
        .json(&json!({ "slug": "acme" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let full_key = create_t["initial_api_key"].as_str().unwrap().to_string();

    // Define 3 granular DB/table roles on tenant acme
    for role_body in [
        json!({ "name": "public_reader", "grants": [{ "database": "app", "table": "public_*", "privileges": ["select"] }] }),
        json!({ "name": "app_dml", "grants": [{ "database": "app", "table": "*", "privileges": ["select", "insert", "update", "delete"] }] }),
        json!({ "name": "app_migrator", "grants": [{ "database": "app", "table": "*", "privileges": ["ddl", "select"] }] }),
    ] {
        let st = cli
            .post(format!("{base}/v1/admin/tenants/acme/roles"))
            .bearer_auth("adm-v13-secret")
            .json(&role_body)
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(st, 200);
    }

    // Bootstrap database + 2 tables using full key
    for sql in [
        "CREATE DATABASE app",
        "CREATE TABLE public_items (id BIGINT PRIMARY KEY, name VARCHAR(64))",
        "CREATE TABLE secret_payroll (id BIGINT PRIMARY KEY, salary BIGINT)",
        "INSERT INTO public_items VALUES (1, 'book'), (2, 'pen')",
        "INSERT INTO secret_payroll VALUES (1, 999999)",
    ] {
        let r = cli
            .post(format!("{base}/v1/query"))
            .header("X-DB-Tenant", "acme")
            .header("X-DB-Database", "app")
            .bearer_auth(&full_key)
            .json(&json!({ "sql": sql }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "setup SQL failed: {sql}");
    }

    // 3. Issue scoped API keys for reader, dml, migrator
    let issue_key = |role: &str, rbac_role: &str| {
        let cli = cli.clone();
        let base = base.clone();
        let role = role.to_string();
        let rbac_role = rbac_role.to_string();
        async move {
            let v: Value = cli
                .post(format!("{base}/v1/admin/tenants/acme/keys"))
                .bearer_auth("adm-v13-secret")
                .json(&json!({ "role": role, "rbac_roles": [rbac_role] }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            v["api_key"].as_str().unwrap().to_string()
        }
    };
    let reader_key = issue_key("read_only", "public_reader").await;
    let dml_key = issue_key("read_write", "app_dml").await;
    let ddl_key = issue_key("read_write", "app_migrator").await;

    // Reader can SELECT public_items, CANNOT SELECT secret_payroll, CANNOT INSERT, and /v1/schema hides secret_payroll!
    let r_pub = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&reader_key)
        .json(&json!({ "sql": "SELECT COUNT(*) FROM public_items" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_pub.status(), 200);

    let r_sec = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&reader_key)
        .json(&json!({ "sql": "SELECT * FROM secret_payroll" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_sec.status(), 403);

    let schema_r: Value = cli
        .get(format!("{base}/v1/schema?database=app"))
        .header("X-DB-Tenant", "acme")
        .bearer_auth(&reader_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tbl_names: Vec<&str> = schema_r["tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(tbl_names, vec!["public_items"]);

    // DML key can INSERT into public_items, CANNOT run CREATE TABLE (DDL denied!)
    let dml_ins = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&dml_key)
        .json(&json!({ "sql": "INSERT INTO public_items VALUES (3, 'lamp')" }))
        .send()
        .await
        .unwrap();
    assert_eq!(dml_ins.status(), 200);

    let dml_ddl = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&dml_key)
        .json(&json!({ "sql": "CREATE TABLE forbidden_t (id INT PRIMARY KEY)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(dml_ddl.status(), 403);

    // Migrator key CAN run CREATE TABLE, CANNOT INSERT (DML denied!)
    let mig_ddl = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&ddl_key)
        .json(&json!({ "sql": "CREATE TABLE public_extra (id INT PRIMARY KEY)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(mig_ddl.status(), 200);

    let mig_ins = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&ddl_key)
        .json(&json!({ "sql": "INSERT INTO public_extra VALUES (1)" }))
        .send()
        .await
        .unwrap();
    assert_eq!(mig_ins.status(), 403);

    // 4. OIDC/JWT SSO Authentication (ES256 via live JWKS + HS256 + Admin role + Tenant isolation)
    let exp = now_unix_secs() + 600;
    let es256_jwt = sign_es256_jwt(
        &json!({
            "iss": issuer,
            "aud": "simpledb-studio",
            "sub": "alice@acme.io",
            "tenant": "acme",
            "roles": ["public_reader"],
            "exp": exp,
        }),
        &kp,
        "ci-es256-key",
    );
    let me: Value = cli
        .get(format!("{base}/v1/auth/me"))
        .header("X-DB-Tenant", "acme")
        .bearer_auth(&es256_jwt)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(me["authenticated"], json!(true));
    assert_eq!(me["principal"], json!("oidc:alice@acme.io"));
    assert_eq!(me["rbac_roles"], json!(["public_reader"]));
    assert_eq!(me["is_admin"], json!(false));

    // ES256 JWT can read public_items, denied on secret_payroll, and denied on wrong tenant ("default")!
    let jwt_ok = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&es256_jwt)
        .json(&json!({ "sql": "SELECT COUNT(*) FROM public_items" }))
        .send()
        .await
        .unwrap();
    assert_eq!(jwt_ok.status(), 200);

    let jwt_wrong_tenant = cli
        .post(format!("{base}/v1/query"))
        .header("X-DB-Tenant", "default")
        .bearer_auth(&es256_jwt)
        .json(&json!({ "sql": "SELECT 1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(jwt_wrong_tenant.status(), 403);

    // HS256 Admin JWT can access /v1/admin/tenants!
    let admin_jwt = sign_hs256_jwt(
        &json!({
            "iss": issuer,
            "aud": "simpledb-studio",
            "sub": "sre@platform.io",
            "roles": ["platform_admin"],
            "exp": exp,
        }),
        hs_secret,
    );
    let adm_list = cli
        .get(format!("{base}/v1/admin/tenants"))
        .bearer_auth(&admin_jwt)
        .send()
        .await
        .unwrap();
    assert_eq!(adm_list.status(), 200);

    // Expired JWT rejected with 401
    let expired_jwt = sign_hs256_jwt(
        &json!({ "iss": issuer, "aud": "simpledb-studio", "sub": "old", "exp": 1_000_000 }),
        hs_secret,
    );
    let exp_res = cli
        .get(format!("{base}/v1/auth/me"))
        .header("X-DB-Tenant", "acme")
        .bearer_auth(&expired_jwt)
        .send()
        .await
        .unwrap();
    assert_eq!(exp_res.status(), 401);

    // 5. Server-side Prepared Statement HTTP API (/v1/prepare, /v1/execute, DELETE /v1/prepare/{id}) through Router
    let prep: Value = cli
        .post(format!("{base}/v1/prepare"))
        .header("X-DB-Tenant", "acme")
        .header("X-DB-Database", "app")
        .bearer_auth(&dml_key)
        .json(&json!({ "name": "ins_item", "sql": "INSERT INTO public_items VALUES (?, ?)" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prep["stmt_id"], json!("ins_item"));
    assert_eq!(prep["param_count"], json!(2));

    let exec_ins: Value = cli
        .post(format!("{base}/v1/execute"))
        .header("X-DB-Tenant", "acme")
        .bearer_auth(&dml_key)
        .json(&json!({ "stmt_id": "ins_item", "params": [4, "chair"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(exec_ins["rows_affected"], json!(1));

    let list_ps: Value = cli
        .get(format!("{base}/v1/prepare"))
        .header("X-DB-Tenant", "acme")
        .bearer_auth(&dml_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        list_ps["statements"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["stmt_id"] == json!("ins_item") && s["exec_count"] == json!(1))
    );

    let del_ps: Value = cli
        .delete(format!("{base}/v1/prepare/ins_item"))
        .header("X-DB-Tenant", "acme")
        .bearer_auth(&dml_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_ps["deallocated"], json!(true));

    // 6. Prometheus metrics include per-tenant working memory gauge
    let metrics_txt = cli
        .get(format!("{}/v1/metrics", primary.url()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_txt.contains("simpledb_tenant_memory_bytes_in_use"));

    // Clean up custom role via DELETE API
    let del_role = cli
        .delete(format!("{base}/v1/admin/tenants/acme/roles/public_reader"))
        .bearer_auth(&admin_jwt)
        .send()
        .await
        .unwrap();
    assert_eq!(del_role.status(), 200);

    router.shutdown().await;
    replica.shutdown().await;
    primary.shutdown().await;
    idp_handle.abort();
}
