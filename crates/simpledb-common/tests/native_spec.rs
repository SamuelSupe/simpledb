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

fn make_nodes(count: usize, zones: &[Option<&str>]) -> Value {
    json!((1..=count)
        .map(|i| {
            json!({
                "id": i,
                "store_id": uuid::Uuid::new_v4().to_string(),
                "host": format!("db-{i}"),
                "zone": zones.get(i - 1).copied().flatten(),
                "sql": format!("http://127.0.0.1:{}", 19000 + i),
                "internal": format!("http://127.0.0.1:{}", 19100 + i),
            })
        })
        .collect::<Vec<_>>())
}

#[test]
fn configurable_voters_1_3_5_backward_compat_and_anti_quorum_zones() {
    // 1. Legacy spec without `voters` defaults to 3 and keeps bit-for-bit identical digest as explicit `"voters": 3`.
    let legacy_raw = example();
    assert!(legacy_raw.get("voters").is_none());
    let legacy = parse(&legacy_raw).unwrap();
    assert_eq!(legacy.voters, 3);
    assert_eq!(legacy.summary()["voters"], json!(3));

    let mut explicit_3 = legacy_raw.clone();
    explicit_3["voters"] = json!(3);
    let parsed_3 = parse(&explicit_3).unwrap();
    assert_eq!(parsed_3, legacy);
    assert_eq!(parsed_3.digest(), legacy.digest());
    let reserialized: Value = serde_json::from_slice(&serde_json::to_vec(&parsed_3).unwrap()).unwrap();
    assert!(
        reserialized.get("voters").is_none(),
        "default voters=3 must omit field on serialization to preserve legacy digests"
    );

    // 2. Reject invalid voter counts (0, even, > 5) and group/voter length mismatches.
    for bad in [0usize, 2, 4, 6, 7] {
        let mut v = example();
        v["voters"] = json!(bad);
        assert!(parse(&v).is_err(), "voters={bad} must be rejected");
    }
    let mut mismatch = example();
    mismatch["voters"] = json!(1);
    assert!(parse(&mismatch).is_err(), "3-voter groups with voters=1 must fail");

    // 3. Valid 1-voter cluster (both PreferZone and RequireThreeZones allow 1 host).
    let mut one = example();
    one["voters"] = json!(1);
    one["nodes"] = make_nodes(1, &[Some("zone-1")]);
    one["meta"] = json!([1]);
    one["streams"] = json!({"ls-0": [1], "ls-1": [1]});
    let spec_1 = parse(&one).unwrap();
    assert_eq!(spec_1.voters, 1);
    assert_eq!(spec_1.summary()["voters"], json!(1));
    assert_eq!(spec_1.groups().next().unwrap().voters, vec![1]);
    let one_ser: Value = serde_json::from_slice(&serde_json::to_vec(&spec_1).unwrap()).unwrap();
    assert_eq!(one_ser["voters"], json!(1));
    assert_eq!(parse(&one_ser).unwrap(), spec_1);

    one["placement"] = json!("require_three_zones");
    one["nodes"] = make_nodes(1, &[None]);
    parse(&one).unwrap();

    // 4. Valid 5-voter cluster + anti-quorum RequireThreeZones checks (quorum = 3, max 2/zone, >= 3 zones).
    let mut five = example();
    five["voters"] = json!(5);
    five["placement"] = json!("require_three_zones");
    five["meta"] = json!([1, 2, 3, 4, 5]);
    five["streams"] = json!({
        "ls-0": [1, 2, 3, 4, 5],
        "ls-1": [2, 3, 4, 5, 1]
    });

    // 5 distinct zones -> OK (zones = 5)
    five["nodes"] = make_nodes(
        5,
        &[Some("z1"), Some("z2"), Some("z3"), Some("z4"), Some("z5")],
    );
    let spec_5 = parse(&five).unwrap();
    assert_eq!(spec_5.voters, 5);
    let node_refs: Vec<_> = spec_5.nodes.iter().collect();
    assert_eq!(Placement::RequireThreeZones.check(&node_refs, true).unwrap(), 5);

    // 4 distinct zones [z1, z1, z2, z3, z4] -> OK (max 2/zone < 3, zones = 4)
    five["nodes"] = make_nodes(
        5,
        &[Some("z1"), Some("z1"), Some("z2"), Some("z3"), Some("z4")],
    );
    let spec_5_4z = parse(&five).unwrap();
    let refs_4z: Vec<_> = spec_5_4z.nodes.iter().collect();
    assert_eq!(Placement::RequireThreeZones.check(&refs_4z, false).unwrap(), 4);

    // 3 distinct zones [z1, z1, z2, z2, z3] -> OK (max 2/zone < 3, zones = 3)
    five["nodes"] = make_nodes(
        5,
        &[Some("z1"), Some("z1"), Some("z2"), Some("z2"), Some("z3")],
    );
    let spec_5_3z = parse(&five).unwrap();
    let refs_3z: Vec<_> = spec_5_3z.nodes.iter().collect();
    assert_eq!(Placement::RequireThreeZones.check(&refs_3z, true).unwrap(), 3);

    // 3 distinct zones BUT one zone holds a quorum (3 voters in z1) -> REJECTED!
    five["nodes"] = make_nodes(
        5,
        &[Some("z1"), Some("z1"), Some("z1"), Some("z2"), Some("z3")],
    );
    assert!(
        parse(&five).is_err(),
        "5-voter cluster with 3 voters in a single zone holds a quorum and must be rejected"
    );

    // Only 2 distinct zones -> REJECTED!
    five["nodes"] = make_nodes(
        5,
        &[Some("z1"), Some("z1"), Some("z1"), Some("z2"), Some("z2")],
    );
    assert!(parse(&five).is_err());

    // Missing zone on one voter -> REJECTED under RequireThreeZones!
    five["nodes"] = make_nodes(5, &[Some("z1"), Some("z1"), Some("z2"), Some("z2"), None]);
    assert!(parse(&five).is_err());

    // Missing zone is allowed under PreferZone as long as all 5 hosts are distinct.
    five["placement"] = json!("prefer_zone");
    parse(&five).unwrap();

    // Insufficient data-role nodes (< 5) -> REJECTED!
    five["nodes"][4]["data"] = json!(false);
    assert!(parse(&five).is_err());
}
