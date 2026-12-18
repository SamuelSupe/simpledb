use serde_json::{Value, json};
use simpledb_common::native::{ClusterSpec, Mode, Placement, validate_store_path};
use std::path::Path;

fn example() -> Value {
    serde_json::from_str(include_str!("../../../deploy/native/cluster.example.json")).unwrap()
}
fn parse(v: &Value) -> simpledb_common::DbResult<ClusterSpec> {
    ClusterSpec::parse(&serde_json::to_vec(v).unwrap())
}

#[test]
fn varying_nodes_does_not_renumber_groups_or_increase_quorum() {
    let mut v = example();
    let spec = parse(&v).unwrap();
    assert_eq!(
        (spec.dr.mode, spec.placement),
        (Mode::Balanced, Placement::PreferZone)
    );
    let groups = spec.groups().collect::<Vec<_>>();
    assert_eq!(groups.len(), 4);
    for id in 4..=6 {
        let mut node = v["nodes"][0].clone();
        node["id"] = id.into();
        node["host"] = format!("db-{id}").into();
        node["sql"] = format!("http://127.0.0.1:{}", 19000 + id).into();
        node["internal"] = format!("http://127.0.0.1:{}", 19100 + id).into();
        node["store_id"] = uuid::Uuid::new_v4().to_string().into();
        v["nodes"].as_array_mut().unwrap().push(node);
        let extended = parse(&v).unwrap();
        assert_eq!(extended.groups().collect::<Vec<_>>(), groups);
    }
    v["dr"]["mode"] = "strict".into();
    v["streams"] = json!({"ls-0":[1,4,6]});
    let one = parse(&v).unwrap();
    assert_eq!(one.groups().count(), 2);
    assert_eq!(one.dr.mode, Mode::Strict);
    v["placement"] = "require_three_zones".into();
    assert!(parse(&v).is_err());
    v["streams"] = json!({"ls-0":[1,2,3]});
    parse(&v).unwrap();
}

#[test]
fn bad_identity_layout_and_policy_are_rejected_before_io() {
    for (pointer, replacement) in [
        ("/identity/generation", json!(0)),
        ("/nodes/0/host", json!("DB-2")),
        ("/nodes/1/id", json!(1)),
        (
            "/nodes/1/store_id",
            example()["nodes"][0]["store_id"].clone(),
        ),
        ("/meta", json!([1, 1, 2])),
        ("/meta", json!([1, 2, 4])),
        ("/nodes/0/sql", json!("http://127.0.0.1:19102/")),
        ("/nodes/1/internal", json!("http://0.0.0.0:10101")),
        ("/streams/ls-1", json!([1, 2])),
        ("/default_cell", json!("ghost")),
        ("/dr/root", json!("s3://example/data/../x")),
        ("/dr/root", json!("s3://example/data?secret_key=no")),
    ] {
        let mut v = example();
        *v.pointer_mut(pointer).unwrap() = replacement;
        assert!(parse(&v).is_err(), "{pointer}");
    }
    for m in ["async", "off", "s3_sync", "etcd_pending"] {
        let mut v = example();
        v["dr"]["mode"] = m.into();
        assert!(parse(&v).is_err());
    }
    let mut v = example();
    v["nodes"][1]["meta"] = false.into();
    assert!(parse(&v).is_err());
    for p in ["/", "relative", "/foo/../bar"] {
        assert!(validate_store_path(Path::new(p)).is_err());
    }
}

#[test]
fn canonical_bootstrap_detects_reconfiguration_and_fences_prior_sessions() {
    let mut v = example();
    let a = parse(&v).unwrap();
    v["nodes"].as_array_mut().unwrap().reverse();
    assert_eq!(a.digest(), parse(&v).unwrap().digest());
    let old = a.identity;
    let new = old.successor().unwrap();
    v["identity"] = json!(new);
    let b = parse(&v).unwrap();
    assert_ne!(a.digest(), b.digest());
    assert_ne!(
        a.groups().next().unwrap().uuid,
        b.groups().next().unwrap().uuid
    );
    let uuid = old.cluster_uuid.to_string();
    assert!(old.matches(Some(&uuid), Some("1")));
    assert!(!new.matches(Some(&uuid), Some("1")));
    assert!(!new.matches(Some(&uuid), None));
}

#[test]
fn repair_parameters_are_validated_and_bound_to_the_cluster() {
    let mut v = example();
    let base = parse(&v).unwrap();
    assert_eq!(base.scheduling.offline_grace_ms, 60_000);
    v["scheduling"] = json!({"offline_grace_ms":8000});
    let custom = parse(&v).unwrap();
    assert_ne!(base.digest(), custom.digest());
    assert_eq!(custom.scheduling.recovery_bytes_per_sec, 64 << 20);
    for invalid in [
        json!({"offline_grace_ms":0}),
        json!({"stable_ms":0}),
        json!({"cooldown_ms":0}),
        json!({"transfer_timeout_ms":999}),
        json!({"min_improvement_percent":101}),
        json!({"recovery_bytes_per_sec":(1<<20)-1}),
    ] {
        v["scheduling"] = invalid;
        assert!(parse(&v).is_err());
    }
}

#[test]
fn peer_certificates_are_unique_and_bound_to_the_bootstrap_identity() {
    let mut v = example();
    for (i, n) in v["nodes"].as_array_mut().unwrap().iter_mut().enumerate() {
        n["internal"] = json!(format!("https://db-{i}.cluster:9300"));
        n["peer_cert_sha256"] = json!(vec![i as u8 + 1; 32]);
    }
    let before = parse(&v).unwrap().digest();
    v["nodes"][0]["peer_cert_sha256"] = json!(vec![9; 32]);
    assert_ne!(parse(&v).unwrap().digest(), before);
    v["nodes"][1]["peer_cert_sha256"] = json!(vec![9; 32]);
    assert!(parse(&v).is_err());
    v["nodes"][1]["peer_cert_sha256"] = Value::Null;
    assert!(parse(&v).is_err());
}
