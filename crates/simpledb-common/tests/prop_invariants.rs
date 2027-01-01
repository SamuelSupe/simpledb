use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use bytes::{Bytes, BytesMut};
use proptest::prelude::*;
use rust_decimal::Decimal;
use simpledb_common::codec::{
    InternalKey, cmp_internal_key, cmp_internal_key_parts, decode_datum_memcomparable,
    decode_decimal_memcomparable, decode_idem_value, decode_row_cells, encode_bytes_ascending,
    encode_canonical_json_val, encode_datum_memcomparable, encode_idem_value, encode_row_key,
    extract_tenant_id, skip_bytes_ascending, skip_canonical_json_val, tenant_key_bounds_stack, tenant_key_end, tenant_key_prefix,
};
use simpledb_common::config::{ClientTlsConfig, ObjectStoreConfig};
use simpledb_common::json_schema::{CompiledSchema, regex_matches};
use simpledb_common::jsonb::{CanonicalJsonVal, JsonPath, Jsonb};
use simpledb_common::{ApiKeyRole, Datum, Privilege, RbacGrant, TenantContext, expand_builtin_rbac_role, is_builtin_rbac_role, rbac_pattern_matches};
fn hash_of<T: Hash>(v: &T) -> u64 { let mut h = DefaultHasher::new(); v.hash(&mut h); h.finish() }
fn arb_datum() -> impl Strategy<Value = Datum> {
    prop_oneof![
        Just(Datum::Null), any::<bool>().prop_map(Datum::Bool),
        prop_oneof![any::<i64>(), Just(0), Just(100), Just(1i64 << 53), Just((1i64 << 53) + 1), Just(i64::MIN), Just(i64::MAX)].prop_map(Datum::Int64),
        prop_oneof![any::<f64>(), Just(0.0), Just(-0.0), Just(100.0), Just(f64::NAN), Just(f64::INFINITY), Just(f64::NEG_INFINITY)].prop_map(Datum::Float64),
        (-1_000_000i64..1_000_000, 0u32..=4).prop_map(|(m, s)| Datum::Decimal(Decimal::new(m, s))), ".{0,16}".prop_map(Datum::String),
        prop::collection::vec(any::<u8>(), 0..16).prop_map(|v| Datum::Bytes(Bytes::from(v))), (-10_000i32..10_000).prop_map(Datum::Date),
        (-1_000_000_000i64..1_000_000_000).prop_map(Datum::Timestamp), prop_oneof![Just("null"), Just("100"), Just("100.0"), Just(r#"{"a":1}"#), Just("[1,2]")]
        .prop_map(|s| Datum::Jsonb(Jsonb::from_json_str(s).unwrap())),
    ]
}
fn arb_canonical_json_val() -> impl Strategy<Value = CanonicalJsonVal> {
    prop_oneof![
        Just(CanonicalJsonVal::Null), any::<bool>().prop_map(CanonicalJsonVal::Bool),
        prop_oneof![any::<i64>(), Just(1i64 << 53), Just((1i64 << 53) + 1)].prop_map(CanonicalJsonVal::from_i64),
        any::<f64>().prop_filter("finite", |f| f.is_finite()).prop_map(CanonicalJsonVal::number), ".{0,16}".prop_map(CanonicalJsonVal::String),
    ]
}
fn arb_json_val() -> impl Strategy<Value = serde_json::Value> {
    let leaf = prop_oneof![
        Just(serde_json::Value::Null), any::<bool>().prop_map(serde_json::Value::Bool),
        (-100_000i64..100_000).prop_map(serde_json::Value::from), "[a-zA-Z0-9_\\.\\[\\]\\\"\\\\*]{0,8}".prop_map(serde_json::Value::String),
    ]; leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(serde_json::Value::Array),
            prop::collection::btree_map("[a-z0-9_\\.\\[\\]\\\"\\\\*]{1,6}", inner, 0..4).prop_map(|m| serde_json::Value::Object(m.into_iter().collect())),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]
    // Bug #5 & C-1.4: Datum Ord/Eq/Hash reflexivity, antisymmetry, transitivity, hash consistency, 2^53 precision.
    #[test]
    fn prop_datum_ord_eq_hash_laws(a in arb_datum(), b in arb_datum(), c in arb_datum()) {
        prop_assert_eq!(a.cmp(&a), std::cmp::Ordering::Equal); prop_assert_eq!(a.cmp(&b), b.cmp(&a).reverse());
        if a == b { prop_assert_eq!(hash_of(&a), hash_of(&b)); }
        if a <= b && b <= c { prop_assert!(a <= c); }
        prop_assert_eq!(Datum::Int64(100), Datum::Float64(100.0)); prop_assert_eq!(hash_of(&Datum::Int64(100)), hash_of(&Datum::Float64(100.0)));
        prop_assert_eq!(Datum::Float64(-0.0), Datum::Float64(0.0)); prop_assert!(Datum::Int64(1i64 << 53) < Datum::Int64((1i64 << 53) + 1));
    }
    // C-1.1: Prefix-collision-free MVCC InternalKey ordering `(user_key ASC, ts DESC)`.
    #[test]
    fn prop_mvcc_internal_key_prefix_free(
        base in prop::collection::vec(any::<u8>(), 0..8), ext in prop::collection::vec(any::<u8>(), 0..8), ta in any::<u64>(), tb in any::<u64>(),
    ) {
        let mut kb = base.clone(); kb.extend_from_slice(&ext); let (ia, ib) = (InternalKey::new(&base, ta), InternalKey::new(&kb, tb));
        prop_assert_eq!(ia.cmp(&ib), base.cmp(&kb).then_with(|| tb.cmp(&ta)));
    }
    // C-1.2: Tenant key bounds strictly isolate all tenants including u64::MAX.
    #[test]
    fn prop_tenant_key_isolation_and_u64_max(t1 in prop_oneof![any::<u64>(), Just(0), Just(1), Just(u64::MAX - 1), Just(u64::MAX)], t2 in any::<u64>(), pk in any::<i64>()) {
        let rk = encode_row_key(t1, 7, &[Datum::Int64(pk)]); prop_assert!(rk >= tenant_key_prefix(t1) && rk < tenant_key_end(t1));
        prop_assert_eq!(extract_tenant_id(&rk), Some(t1)); if t1 < t2 { prop_assert!(tenant_key_end(t1) <= tenant_key_prefix(t2)); }
    }
    // C-1.3 & C-1.6: Memcomparable lossless roundtrip (Bytes vs String distinct!) + fuzz bounds safety.
    #[test]
    fn prop_memcomparable_roundtrip_and_fuzz_safety(
        raw in prop::collection::vec(any::<u8>(), 0..48), s in ".{0,24}", i in any::<i64>(), m in -1_000_000_000i64..1_000_000_000, sc in 0u32..=6,
    ) {
        for d in [Datum::Int64(i), Datum::String(s), Datum::Bytes(Bytes::from(raw.clone())), Datum::Decimal(Decimal::new(m, sc))] {
            let mut b = BytesMut::new(); encode_datum_memcomparable(&d, &mut b);
            let (dec, rem) = decode_datum_memcomparable(&b).unwrap(); prop_assert!(rem.is_empty());
            prop_assert_eq!(std::mem::discriminant(&d), std::mem::discriminant(&dec)); prop_assert_eq!(d, dec);
        }
        let _ = decode_datum_memcomparable(&raw); let _ = decode_decimal_memcomparable(&raw); let _ = decode_row_cells(&raw);
    }
    // C-1.5: Lossless CanonicalJsonVal ordering matches byte order & skip_canonical_json_val is exact.
    #[test]
    fn prop_canonical_json_val_order_and_skip(a in arb_canonical_json_val(), b in arb_canonical_json_val(), suffix in prop::collection::vec(any::<u8>(), 0..8)) {
        let (mut ba, mut bb) = (BytesMut::new(), BytesMut::new()); encode_canonical_json_val(&a, &mut ba);
        encode_canonical_json_val(&b, &mut bb); prop_assert_eq!(a.cmp(&b), ba.as_ref().cmp(bb.as_ref()));
        ba.extend_from_slice(&suffix); prop_assert_eq!(skip_canonical_json_val(&ba).unwrap(), suffix.as_slice());
    }
    // Bug #9 & C-2.1: Arbitrary bytes to Jsonb::from_bytes never panic on validation or subsequent reads.
    #[test]
    fn prop_jsonb_fuzz_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..128), path_str in ".{0,32}") {
        let _ = JsonPath::parse(&path_str); if let Ok(jb) = Jsonb::from_bytes(Bytes::from(bytes)) {
            let r = jb.as_ref(); let _ = r.to_json_string(); let _ = r.json_depth(); let _ = r.json_length();
            let _ = r.to_serde_value(); let _ = jb.extract_leaves(8, &[]);
        }
    }
    // Bug #9, C-2.2 & C-2.3: Binary JSON_SET/REMOVE matches serde_json oracle & structural diff_leaves == full set diff!
    #[test]
    fn prop_jsonb_modify_oracle_and_diff_leaves(
        mut obj in prop::collection::btree_map("[a-z0-9_\\.\\[\\]\\\"\\\\*]{1,6}", arb_json_val(), 0..5), key in "[a-z0-9_\\.\\[\\]\\\"\\\\*]{1,6}",
        new_val in arb_json_val(),
    ) {
        let old_sv = serde_json::Value::Object(obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect()); let old_jb = Jsonb::from_serde_value(&old_sv);
        let escaped = key.replace('\\', "\\\\").replace('"', "\\\""); let path = JsonPath::parse(&format!(r#"$."{escaped}""#)).unwrap();
        let new_jb = old_jb.json_set(&path, &Jsonb::from_serde_value(&new_val)).unwrap(); obj.insert(key.clone(), new_val);
        let exp_sv = serde_json::Value::Object(obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect()); prop_assert_eq!(new_jb.as_ref().to_serde_value(), exp_sv);
        let (rem, add) = Jsonb::diff_leaves(&old_jb, &new_jb, 8, &[]); let (old_l, new_l) = (old_jb.extract_leaves(8, &[]), new_jb.extract_leaves(8, &[]));
        prop_assert_eq!(rem, old_l.difference(&new_l).cloned().collect::<Vec<_>>()); prop_assert_eq!(add, new_l.difference(&old_l).cloned().collect::<Vec<_>>());
        let del_jb = new_jb.json_remove(&path).unwrap(); obj.remove(&key);
        prop_assert_eq!(del_jb.as_ref().to_serde_value(), serde_json::Value::Object(obj.into_iter().collect()));
    }
    // P2-21 / INV-NEW-07: O(P*T) memoized regex never suffers ReDoS & CompiledSchema::validate_value == validate_jsonb!
    #[test]
    fn prop_p2_21_json_schema_value_vs_jsonb_and_redos_bound(val in arb_json_val(), n in 12usize..36, min_len in 0u64..6, req_unique in any::<bool>()) {
        let schema_v = serde_json::json!({
            "type": ["object", "array", "string", "number", "boolean", "null"], "minLength": min_len,
            "uniqueItems": req_unique, "pattern": "^[a-zA-Z0-9_.*\"\\\\\\[\\]]*$",
        }); let cs = CompiledSchema::compile(&schema_v);
        let jb = Jsonb::from_serde_value(&val); prop_assert_eq!(cs.validate_value(&val).is_ok(), cs.validate_jsonb(jb.as_ref()).is_ok());
        // Classic exponential backtracking ReDoS input: `a*a*a*...b` against `"aaa...c"` must complete in < 50ms!
        let evil_pat = format!("^{}b$", "a*".repeat(n.min(28))); let evil_txt = format!("{}c", "a".repeat(n));
        let t0 = std::time::Instant::now(); prop_assert!(!regex_matches(&evil_pat, &evil_txt));
        prop_assert!(t0.elapsed() < std::time::Duration::from_millis(50), "ReDoS bound exceeded: {:?}", t0.elapsed());
    }
    // Zero-alloc codec fast paths (`cmp_internal_key_parts`, `tenant_key_bounds_stack`, `skip_bytes_ascending`) match full oracle.
    #[test]
    fn prop_zero_alloc_codec_fast_paths_match_oracle(
        k1 in prop::collection::vec(any::<u8>(), 0..24), k2 in prop::collection::vec(any::<u8>(), 0..24),
        t1 in any::<u64>(), t2 in any::<u64>(), tid in prop_oneof![any::<u64>(), Just(0), Just(u64::MAX)], tail in prop::collection::vec(any::<u8>(), 0..8),
    ) {
        let ik1 = InternalKey::new(&k1, t1); let ik2 = InternalKey::new(&k2, t2);
        prop_assert_eq!(cmp_internal_key_parts(ik1.as_bytes(), &k2, t2), cmp_internal_key(ik1.as_bytes(), ik2.as_bytes()));
        let (p, e, elen) = tenant_key_bounds_stack(tid); let (exp_p, exp_e) = (tenant_key_prefix(tid), tenant_key_end(tid));
        prop_assert_eq!(p.as_slice(), exp_p.as_ref()); prop_assert_eq!(&e[..elen], exp_e.as_ref()); let mut b = BytesMut::new(); encode_bytes_ascending(&k1, &mut b);
        b.extend_from_slice(&tail); prop_assert_eq!(skip_bytes_ascending(&b).unwrap(), tail.as_slice());
    }
    // Bug fixes: RBAC empty/whitespace pattern never matches, read_write != Admin, enforce_rbac with empty grants denies all!
    #[test]
    fn prop_rbac_empty_pattern_read_write_and_enforce_rbac(ws in "[ \t]{0,5}", db in "[a-z_]{1,12}", tbl in "[a-z_]{1,12}") {
        prop_assert!(!rbac_pattern_matches(&ws, &db)); prop_assert!(!rbac_pattern_matches("", &tbl));
        prop_assert!(is_builtin_rbac_role("read_write")); let rw_grants = expand_builtin_rbac_role("read_write").unwrap();
        prop_assert!(rw_grants.iter().all(|g| !g.allows(Privilege::Admin))); prop_assert!(rw_grants.iter().any(|g| g.allows(Privilege::Ddl)));
        let mut strict_empty = TenantContext::default_tenant(); strict_empty.role = ApiKeyRole::ReadWrite;
        strict_empty.enforce_rbac = true; strict_empty.grants.clear(); strict_empty.rbac_roles.clear(); prop_assert!(!strict_empty.can_see_database(&db));
        prop_assert!(!strict_empty.can_see_table(&db, &tbl)); prop_assert!(strict_empty.check_privilege(&db, Some(&tbl), Privilege::Select).is_err());
        prop_assert!(strict_empty.check_privilege(&db, Some(&tbl), Privilege::Insert).is_err());
        let g = RbacGrant { database: ws, table: "*".into(), privileges: vec![Privilege::Select] }; prop_assert!(!g.matches_db(&db));
    }
    // Bug fix: IDM1 envelope round-trips arbitrary payloads (including b"IDM1..." prefix) for TTL=0 (never expires) and TTL>0!
    #[test]
    fn prop_idem_value_roundtrip_ttl_zero_and_nonzero(
        payload in prop::collection::vec(any::<u8>(), 0..48), prepend_magic in any::<bool>(), exp_ms in prop_oneof![Just(0u64), 1u64..1_000_000],
    ) {
        let mut raw = Vec::new(); if prepend_magic { raw.extend_from_slice(b"IDM1"); }
        raw.extend_from_slice(&payload); let enc = encode_idem_value(exp_ms, &raw);
        let (dec_exp, dec_body) = decode_idem_value(&enc); prop_assert_eq!(dec_exp, if exp_ms == 0 { None } else { Some(exp_ms) });
        prop_assert_eq!(dec_body.as_ref(), raw.as_slice());
    }
    // Bug fixes: Multi-cloud URI parsing (percent-decode, #fragment strip, case-insensitive scheme,
    // empty file:// rejected, Azblob default endpoint, R2 ?account_id= precedence, partial mTLS rejected).
    #[test]
    fn prop_multicloud_uri_parsing_invariants(bucket in "[a-z][a-z0-9-]{2,12}", acct in "[a-z0-9]{4,10}", pfx in "[a-z0-9]{1,8}", frag in "[a-z0-9_]{1,8}") {
        prop_assert!(ObjectStoreConfig::from_uri("file://").is_err()); prop_assert!(ObjectStoreConfig::from_uri("file://   #frag").is_err());
        // Case-insensitive scheme + #fragment strip + percent decoding
        let gcs_uri = format!("GS://{bucket}/{pfx}%20dir#{frag}");
        let ObjectStoreConfig::Gcs(gcs) = ObjectStoreConfig::from_uri(&gcs_uri).unwrap() else { panic!("expected Gcs"); };
        prop_assert_eq!(gcs.bucket, bucket.clone()); prop_assert_eq!(gcs.prefix, format!("{pfx} dir"));
        // Azblob synthesizes default endpoint from account_name
        let az_uri = format!("AZBLOB://{bucket}/{pfx}?account_name={acct}#{frag}");
        let ObjectStoreConfig::Azblob(az) = ObjectStoreConfig::from_uri(&az_uri).unwrap() else { panic!("expected Azblob"); };
        prop_assert_eq!(az.endpoint, Some(format!("https://{acct}.blob.core.windows.net")));
        // R2 explicit ?account_id= derives R2 endpoint directly
        let r2_uri = format!("R2://{bucket}/{pfx}?account_id={acct}");
        let ObjectStoreConfig::R2(r2) = ObjectStoreConfig::from_uri(&r2_uri).unwrap() else { panic!("expected R2"); };
        prop_assert_eq!(r2.endpoint, Some(format!("https://{acct}.r2.cloudflarestorage.com")));
        // Partial mTLS (cert without key or key without cert) MUST fail cleanly
        let bad_tls1 = ClientTlsConfig { ca_cert_path: None, client_cert_path: Some("/nonexistent.crt".into()), client_key_path: None };
        let bad_tls2 = ClientTlsConfig { ca_cert_path: None, client_cert_path: None, client_key_path: Some("/nonexistent.key".into()) };
        prop_assert!(bad_tls1.load_pem_parts().is_err()); prop_assert!(bad_tls2.load_pem_parts().is_err());
    }
    // Bug fix & 100x opt: Precompiled CompiledSchema NFA matches regex_matches oracle identically & depth guard blocks >64 nesting!
    #[test]
    fn prop_json_schema_precompiled_nfa_and_depth_guard(
        pat in prop_oneof![Just("^[a-z]+-[0-9]{1,3}$"), Just("^(foo|bar)?[0-9]+$"), Just("^[a-z0-9_]+@[a-z]+\\.[a-z]{2,4}$"), Just("ab+c?d*")],
        txt in "[a-z0-9_@.-]{0,20}", depth in 66usize..75,
    ) {
        let schema_v = serde_json::json!({ "type": "string", "pattern": pat }); let cs = CompiledSchema::compile(&schema_v);
        let v = serde_json::Value::String(txt.clone()); let jb = Jsonb::from_serde_value(&v);
        let expected = regex_matches(pat, &txt); prop_assert_eq!(cs.validate_value(&v).is_ok(), expected);
        prop_assert_eq!(cs.validate_jsonb(jb.as_ref()).is_ok(), expected);
        // Deeply nested schema (>64) MUST fail with keyword "maxDepth" instead of stack overflow
        let mut deep_schema = serde_json::json!({ "type": "object" }); let mut deep_val = serde_json::json!({}); for _ in 0..depth {
            deep_schema = serde_json::json!({ "type": "object", "properties": { "a": deep_schema } }); deep_val = serde_json::json!({ "a": deep_val });
        }
        let dcs = CompiledSchema::compile(&deep_schema); let err = dcs.validate_value(&deep_val).unwrap_err(); prop_assert_eq!(err.keyword, "maxDepth");
    }
    // MySQL left-to-right sequential evaluation: multi-assignment `codec::patch_encoded_row`
    // evaluates each SET RHS against the running updated row state (matching MySQL 8.0/8.4).
    #[test]
    fn prop_patch_encoded_row_mysql_sequential_eval_and_overflow(
        init_a in prop_oneof![Just(None), (-128i64..=127).prop_map(Some)],
        init_b in -1000i64..=1000,
        ops in prop::collection::vec(
            prop_oneof![
                (0u16..=1, -120i64..=120, any::<bool>()).prop_map(|(c, d, sub)| (c, true, d, sub)),
                (0u16..=1, -120i64..=120).prop_map(|(c, v)| (c, false, v, false)),
            ],
            1..=5,
        ),
    ) {
        use simpledb_common::codec::{RowColPatch, decode_row_cells, encode_row_inline_datums, patch_encoded_row, StoredCell};
        let a_datum = init_a.map_or(Datum::Null, Datum::Int64);
        let orig = vec![a_datum, Datum::Int64(init_b)];
        let raw = encode_row_inline_datums(&orig);
        let bounds = [(i8::MIN as i64, i8::MAX as i64, false), (i64::MIN, i64::MAX, true)];
        let patches: Vec<RowColPatch> = ops.iter().map(|&(c, is_delta, val, sub)| {
            let (min, max, not_null) = bounds[c as usize];
            if is_delta {
                RowColPatch::IntDelta { col_idx: c, delta: val, sub, min, max, not_null }
            } else {
                RowColPatch::SetDatum { col_idx: c, value: Datum::Int64(val) }
            }
        }).collect();
        // MySQL left-to-right sequential reference oracle: each op reads from running `exp[ci]`.
        let mut exp = orig.clone();
        let mut exp_err = false;
        for &(c, is_delta, val, sub) in &ops {
            let ci = c as usize;
            let (min, max, not_null) = bounds[ci];
            if is_delta {
                match &exp[ci] {
                    Datum::Null => {
                        if not_null { exp_err = true; break; }
                        exp[ci] = Datum::Null;
                    }
                    Datum::Int64(cur) => {
                        let next = if sub { cur.checked_sub(val) } else { cur.checked_add(val) }
                            .filter(|&v| v >= min && v <= max);
                        match next {
                            Some(n) => exp[ci] = Datum::Int64(n),
                            None => { exp_err = true; break; }
                        }
                    }
                    _ => unreachable!(),
                }
            } else {
                exp[ci] = Datum::Int64(val);
            }
        }
        let got = patch_encoded_row(&raw, 2, &patches);
        if exp_err {
            prop_assert!(got.is_err(), "expected range/null error for orig={:?} ops={:?}, got={:?}", orig, ops, got);
        } else {
            let patched = got.unwrap().expect("inline row must patch");
            let cells = decode_row_cells(&patched).unwrap();
            let got_datums: Vec<Datum> = cells.into_iter().map(|c| match c { StoredCell::Inline(d) => d, _ => panic!() }).collect();
            prop_assert_eq!(got_datums, exp, "patch_encoded_row diverged from MySQL sequential oracle");
        }
    }
    // BUG-Q11f (I-6): `eval_raw_cell` `StrIn` (>8 items, `ascii_ci = true`) never returns false
    // Yes/No on non-ASCII inputs or non-ASCII literal sets, and matches case-insensitive ASCII oracle.
    #[test]
    fn prop_raw_str_in_non_ascii_and_ci_oracle(
        mut vals in prop::collection::vec("[a-zA-Z0-9_\\[\\]\\^\\\\`]{1,6}", 9..16),
        inject_non_ascii in any::<bool>(),
        probe in prop_oneof!["[a-zA-Z0-9_\\[\\]\\^\\\\`]{1,6}", Just("café".to_string()), Just("上海".to_string())],
        pad_space in any::<bool>(),
    ) {
        use simpledb_common::codec::{RawMatch, RawPredCond, encode_row_inline_datums, eval_raw_row_preds_exact, RawColPred};
        for s in &mut vals {
            if pad_space { *s = s.trim_end_matches(' ').to_string(); }
            *s = s.to_ascii_uppercase();
        }
        if inject_non_ascii {
            vals.push("CAFÉ".into());
        }
        vals.sort();
        vals.dedup();
        let row = encode_row_inline_datums(&[Datum::String(probe.clone())]);
        let preds = [RawColPred {
            col_idx: 0,
            cond: RawPredCond::StrIn { vals: vals.clone(), ascii_ci: true, pad_space },
        }];
        let res = eval_raw_row_preds_exact(&row, &preds, 0).unwrap();
        if inject_non_ascii || !probe.is_ascii() {
            prop_assert_eq!(res, RawMatch::NeedsFallback, "non-ASCII StrIn (>8, ascii_ci) must fall back safely");
        } else {
            let p_norm = if pad_space { probe.trim_end_matches(' ') } else { probe.as_str() }.to_ascii_uppercase();
            let exp = if vals.binary_search(&p_norm).is_ok() { RawMatch::ExactMatch } else { RawMatch::Reject };
            prop_assert_eq!(res, exp);
        }
    }

    // SEC-12: `decode_binary_query_resp` MUST reject crafted OOM-amplification headers
    // (`col_n >> actual_columns` / tiny `rlen`) cleanly without pre-allocating gigabytes.
    #[test]
    fn prop_sec12_decode_binary_query_resp_rejects_oom_amplification(
        fake_cols in 500u32..=500_000u32,
        row_count in 1u32..=16u32,
    ) {
        use simpledb_common::codec::decode_binary_query_resp;
        let mut buf = Vec::new();
        buf.extend_from_slice(b"SDBR");
        buf.push(1); // version
        buf.push(0); // flags
        buf.extend_from_slice(&0u64.to_le_bytes()); // rows_affected
        buf.extend_from_slice(&0u64.to_le_bytes()); // last_insert_id
        buf.extend_from_slice(&1u64.to_le_bytes()); // lsn
        buf.extend_from_slice(&1u64.to_le_bytes()); // durable_lsn
        buf.extend_from_slice(&1u16.to_le_bytes()); // 1 real column
        buf.extend_from_slice(&1u16.to_le_bytes()); // name len = 1
        buf.push(b'a');
        buf.extend_from_slice(&3u16.to_le_bytes()); // type len = 3
        buf.extend_from_slice(b"INT");
        buf.extend_from_slice(&row_count.to_le_bytes());
        // Crafted row: claims `rlen = 4` bytes containing `col_n = fake_cols`!
        for _ in 0..row_count {
            buf.extend_from_slice(&4u32.to_le_bytes()); // rlen
            buf.extend_from_slice(&fake_cols.to_le_bytes()); // bogus cell count
        }
        let raw = bytes::Bytes::from(buf);
        let res = decode_binary_query_resp(&raw);
        prop_assert!(res.is_err(), "crafted OOM-amplification binary query resp must be rejected");
    }

    // SEC-3 + SEC-7: `TenantContext::with_privilege_ceiling` enforces exact intersection
    // `invoker ∩ definer` and `is_tenant_admin` rejects table-scoped Admin grants.
    #[test]
    fn prop_sec3_sec7_privilege_ceiling_intersection_and_admin_scope(
        inv_tbl in prop_oneof![Just("*"), Just("t1"), Just("t*")],
        def_tbl in prop_oneof![Just("*"), Just("t1"), Just("t2")],
        probe_tbl in prop_oneof![Just("t1"), Just("t2"), Just("other")],
        inv_priv in prop_oneof![Just(simpledb_common::Privilege::Select), Just(simpledb_common::Privilege::Insert), Just(simpledb_common::Privilege::Admin)],
        def_priv in prop_oneof![Just(simpledb_common::Privilege::Select), Just(simpledb_common::Privilege::Insert)],
    ) {
        use simpledb_common::{ApiKeyRole, Privilege, RbacGrant, TenantContext};
        let mut inv = TenantContext::default_tenant();
        inv.enforce_rbac = true;
        inv.role = ApiKeyRole::ReadWrite;
        inv.grants = vec![RbacGrant { database: "default".into(), table: inv_tbl.into(), privileges: vec![inv_priv] }];
        let mut def = TenantContext::default_tenant();
        def.enforce_rbac = true;
        def.role = ApiKeyRole::ReadWrite;
        def.grants = vec![RbacGrant { database: "default".into(), table: def_tbl.into(), privileges: vec![def_priv] }];

        // SEC-7: Table-scoped Admin on `default.t1` or `default.t*` is NEVER a tenant admin.
        if inv_priv == Privilege::Admin && inv_tbl != "*" {
            prop_assert!(!inv.is_tenant_admin(), "table-scoped Admin must not be tenant admin");
        }
        // SEC-3: Intersected context grants privilege p iff BOTH invoker and definer grant p.
        let eff = inv.with_privilege_ceiling(def.clone());
        for p in [Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete, Privilege::Ddl] {
            let exp = inv.check_privilege("default", Some(probe_tbl), p).is_ok()
                && def.check_privilege("default", Some(probe_tbl), p).is_ok();
            let got = eff.check_privilege("default", Some(probe_tbl), p).is_ok();
            prop_assert_eq!(got, exp, "ceiling intersection mismatch for priv={:?} tbl={}", p, probe_tbl);
        }
    }

    // Raw-byte splicing `codec::patch_encoded_row` has exact byte-for-byte parity with
    // full `decode_row_cells + mutate + try_encode_row_cells` across all Datum variants,
    // NULL <-> non-NULL transitions, variable-length grow/shrink, and mixed sequential patches.
    #[test]
    fn prop_patch_encoded_row_all_datum_types_byte_for_byte_parity(
        row in prop::collection::vec(
            prop_oneof![
                arb_datum(),
                any::<u64>().prop_map(Datum::UInt64),
                (-1_000_000_000i64..1_000_000_000).prop_map(Datum::Time),
                (1u16..10, "[a-z]{1,8}").prop_map(|(r, l)| Datum::Enum(r, l)),
                (-999_999i64..999_999, 0u32..4).prop_map(|(m, _)| {
                    Datum::WideDecimal(Box::new(format!("{m}123456789012345678901234567890.5").parse().unwrap()))
                }),
            ],
            3..=8,
        ),
        raw_ops in prop::collection::vec(
            (
                0usize..8,
                any::<bool>(),
                -500i64..=500,
                any::<bool>(),
                prop_oneof![
                    arb_datum(),
                    any::<u64>().prop_map(Datum::UInt64),
                    (-1_000_000_000i64..1_000_000_000).prop_map(Datum::Time),
                    (1u16..10, "[a-z]{0,12}").prop_map(|(r, l)| Datum::Enum(r, l)),
                ],
            ),
            1..=6,
        ),
    ) {
        use simpledb_common::codec::{
            RowColPatch, StoredCell, decode_row_cells, encode_row_inline_datums,
            patch_encoded_row_with_changed, try_encode_row_cells,
        };
        let n = row.len();
        let encoded = encode_row_inline_datums(&row);
        let patches: Vec<RowColPatch> = raw_ops
            .iter()
            .map(|(idx, is_delta, d, sub, val)| {
                let ci = (*idx % n) as u16;
                if *is_delta {
                    RowColPatch::IntDelta {
                        col_idx: ci,
                        delta: *d,
                        sub: *sub,
                        min: i64::MIN,
                        max: i64::MAX,
                        not_null: false,
                    }
                } else {
                    RowColPatch::SetDatum { col_idx: ci, value: val.clone() }
                }
            })
            .collect();

        // Reference oracle via full decode_row_cells + mutate + try_encode_row_cells.
        let orig_cells = decode_row_cells(&encoded).unwrap();
        let mut cells = orig_cells.clone();
        let mut expected: Result<Option<(Bytes, bool)>, bool> = Ok(None);
        let mut failed_or_fallback = false;
        for p in &patches {
            match p {
                RowColPatch::IntDelta { col_idx, delta, sub, min, max, not_null } => {
                    match &cells[*col_idx as usize] {
                        StoredCell::Inline(Datum::Null) => {
                            if *not_null {
                                expected = Err(true);
                                failed_or_fallback = true;
                                break;
                            }
                            cells[*col_idx as usize] = StoredCell::Inline(Datum::Null);
                        }
                        StoredCell::Inline(Datum::Int64(cur)) => {
                            match if *sub { cur.checked_sub(*delta) } else { cur.checked_add(*delta) }
                                .filter(|&v| v >= *min && v <= *max)
                            {
                                Some(next) => cells[*col_idx as usize] = StoredCell::Inline(Datum::Int64(next)),
                                None => {
                                    expected = Err(true);
                                    failed_or_fallback = true;
                                    break;
                                }
                            }
                        }
                        _ => {
                            expected = Ok(None);
                            failed_or_fallback = true;
                            break;
                        }
                    }
                }
                RowColPatch::SetDatum { col_idx, value } => {
                    cells[*col_idx as usize] = StoredCell::Inline(value.clone());
                }
            }
        }
        if !failed_or_fallback {
            let exp_changed = orig_cells.iter().zip(&cells).any(|(a, b)| match (a, b) {
                (StoredCell::Inline(da), StoredCell::Inline(db)) => da != db,
                _ => true,
            });
            expected = Ok(Some((try_encode_row_cells(&cells).unwrap(), exp_changed)));
        }

        let got = patch_encoded_row_with_changed(&encoded, n, &patches);
        match (got, expected) {
            (Err(_), Err(true)) => {}
            (Ok(g), Ok(e)) => prop_assert_eq!(g, e, "raw-byte splice & semantic changed flag must match full decode+encode"),
            (g, e) => prop_assert!(false, "outcome mismatch: got={g:?}, expected={e:?}"),
        }
    }
}
