use std::str::FromStr;
use bytes::{Bytes, BytesMut};
use rust_decimal::Decimal;
use simpledb_common::Datum;
use simpledb_common::codec::*;
use simpledb_common::jsonb::{CanonicalJsonVal, JsonPath, Jsonb};
fn enc(d: &Datum) -> Bytes { let mut b = BytesMut::new(); encode_datum_memcomparable(d, &mut b); b.freeze() }

#[test]
fn memcomparable_ordering_invariants() {
    for w in [i64::MIN, -1000, -1, 0, 1, 42, 1000, i64::MAX].map(|v| enc(&Datum::Int64(v))).windows(2)
    { assert!(w[0] < w[1]); }
    for w in [f64::NEG_INFINITY, -1e10, -1.5, -0.001, 0.0, 0.001, 1.5, 1e10, f64::INFINITY].map(|v| enc(&Datum::Float64(v))).windows(2)
    { assert!(w[0] < w[1]); }
    let strs = ["", "\0", "\0\0", "a", "a\0", "ab", "abc", "abcdefgh", "abcdefghi", "b"]; let es: Vec<_> = strs.iter().map(|s| enc(&Datum::String((*s).into())))
        .collect();
    for w in es.windows(2) { assert!(w[0] < w[1]); }
    for (&o, e) in strs.iter().zip(&es) { let (d, r) = decode_datum_memcomparable(e).unwrap(); assert!(r.is_empty() && d == Datum::String(o.into())); }
    let decs = ["-1000.5", "-10", "-1.23", "-1.2", "-0.05", "0", "0.05", "0.1", "1.2", "1.23", "1.5", "10", "1000.5"]; let ed: Vec<_> = decs
        .iter().map(|s| enc(&Datum::Decimal(Decimal::from_str(s).unwrap()))).collect();
    for w in ed.windows(2) { assert!(w[0] < w[1]); }
    for (&o, e) in decs.iter().zip(&ed) {
        let (d, r) = decode_datum_memcomparable(e).unwrap(); assert!(r.is_empty() && d == Datum::Decimal(Decimal::from_str(o).unwrap()));
    }
    let wide = [
        "-99999999999999999999999999.999999999999", "-0.00000000000000000000000000000000000001", "0", "12345678901234567890123456.123456789012",
        "99999999999999999999999999999999999999", "10000000000000000000000000000000000000001",
    ].map(|s| Datum::WideDecimal(Box::new(s.parse().unwrap()))); let keys = wide.each_ref().map(enc); assert!(keys.windows(2).all(|w| w[0] < w[1]));
    assert!(std::mem::size_of::<Datum>() <= 40, "Datum grew to {} bytes", std::mem::size_of::<Datum>());
    for (value, key) in wide.iter().zip(&keys) { assert_eq!(decode_datum_memcomparable(key).unwrap(), (value.clone(), &[][..])); }
}

#[test]
fn canonical_json_number_unifies_int_and_float() {
    let encs: Vec<_> = [-10.0, 0.0, 99.5, 100.0, 100.5]
        .map(|v| { let mut b = BytesMut::new(); encode_canonical_json_val(&CanonicalJsonVal::number(v), &mut b); b.freeze() }).into();
    for w in encs.windows(2) { assert!(w[0] < w[1]); }
    let (mut b1, mut b2) = (BytesMut::new(), BytesMut::new());
    encode_canonical_json_val(&CanonicalJsonVal::from_jsonb_ref(&Jsonb::from_json_str("100").unwrap().as_ref()).unwrap(), &mut b1);
    encode_canonical_json_val(&CanonicalJsonVal::from_jsonb_ref(&Jsonb::from_json_str("100.0").unwrap().as_ref()).unwrap(), &mut b2); assert_eq!(b1, b2);
}

#[test]
fn mvcc_key_sorts_newest_version_first() {
    assert!(InternalKey::new(b"user:1", 20) < InternalKey::new(b"user:1", 10));
    assert_eq!(decode_mvcc_key(InternalKey::new(b"user:1", 20).as_bytes()).unwrap(), (b"user:1".as_slice(), 20));
    assert!(InternalKey::new(b"t", 5) < InternalKey::new(b"t2", 6));
}

#[test]
fn tenant_hard_prefix_boundaries() {
    let (p1, e1) = (tenant_key_prefix(1), tenant_key_end(1)); let (k1, k2) = (encode_row_key(1, 10, &[Datum::Int64(1)]), encode_row_key(2, 10, &[Datum::Int64(1)]));
    assert!(k1 >= p1 && k1 < e1 && k2 >= e1 && extract_tenant_id(&k1) == Some(1) && extract_tenant_id(&k2) == Some(2));
    assert!(tenant_key_prefix(u64::MAX) < tenant_key_end(u64::MAX));
}

#[test]
fn jsonb_binary_search_and_nested_extract() {
    let doc = Jsonb::from_json_str(r#"{"zebra":1,"user":{"name":"Alice","age":30,"tags":["rust","db","s3"]},"active":true}"#).unwrap(); let r = doc.as_ref();
    assert_eq!((r.get_field("active").unwrap().as_bool(), r.get_field("zebra").unwrap().as_i64(), r.get_field("missing").is_none()), (Some(true), Some(1), true));
    assert_eq!(r.get_by_simple_path(&JsonPath::parse("$.user.name").unwrap()).unwrap().unquote(), "Alice");
    assert_eq!(r.get_by_simple_path(&JsonPath::parse("$.user.tags[1]").unwrap()).unwrap().unquote(), "db");
    assert_eq!(r.extract_path(&JsonPath::parse("$.user.tags[*]").unwrap()).unwrap().as_ref().to_json_string(), r#"["rust","db","s3"]"#);
}

#[test]
fn jsonb_modify_and_diff_leaves() {
    let old = Jsonb::from_json_str(r#"{"tier":"free","score":100,"tags":["a","b"],"nested":{"x":1}}"#).unwrap();
    let p_tier = JsonPath::parse("$.tier").unwrap(); let updated = old.json_set(&p_tier, &Jsonb::from_json_str(r#""vip""#).unwrap()).unwrap(); assert_eq!(
        Jsonb::diff_leaves(&old, &updated, 8, &[]),
        (vec![("$.tier".into(), CanonicalJsonVal::String("free".into()))], vec![("$.tier".into(), CanonicalJsonVal::String("vip".into()))])
    ); let p_new = JsonPath::parse("$.nested.y").unwrap(); let ins = updated.json_insert(&p_new, &Jsonb::from_json_str("42").unwrap())
        .unwrap().json_insert(&p_new, &Jsonb::from_json_str("999").unwrap()).unwrap();
    assert_eq!(ins.as_ref().get_by_simple_path(&p_new).unwrap().as_i64(), Some(42)); let rep = ins
        .json_replace(&p_new, &Jsonb::from_json_str("77").unwrap()).unwrap();
    assert_eq!(rep.as_ref().get_by_simple_path(&p_new).unwrap().as_i64(), Some(77)); let rem = rep.json_remove(&JsonPath::parse("$.tags[0]").unwrap()).unwrap()
        .json_remove(&p_new).unwrap();
    assert_eq!(
        (rem.as_ref().get_by_simple_path(&JsonPath::parse("$.tags[0]").unwrap()).unwrap().unquote(), rem.as_ref().get_by_simple_path(&p_new).is_none()),
        ("b".into(), true)
    );
}

#[test]
fn jsonb_contains_and_merge_patch() {
    let a = Jsonb::from_json_str(r#"{"a":1,"b":{"c":"x","d":2},"tags":["rust","oltp"]}"#).unwrap();
    assert!(a.as_ref().contains(&Jsonb::from_json_str(r#"{"b":{"c":"x"}}"#).unwrap().as_ref()));
    let m = a.json_merge_patch(&Jsonb::from_json_str(r#"{"b":{"d":null,"e":99}}"#).unwrap());
    assert!(m.as_ref().get_by_simple_path(&JsonPath::parse("$.b.d").unwrap()).is_none());
    assert_eq!(m.as_ref().get_by_simple_path(&JsonPath::parse("$.b.e").unwrap()).unwrap().as_i64(), Some(99));
}

#[test]
fn audit_round3_canonical_num_cast_schema_and_hex_blob_regressions() {
    use simpledb_common::json_schema::CompiledSchema;
    use simpledb_common::{DataType, DbError};
    use std::cmp::Ordering;
    // BUG-C1: Exact CanonicalNum transitivity & ordering across i64 / Decimal / f64 (1.0 + EPSILON)
    let a = Datum::Float64(1.0); let b = Datum::Int64(1);
    let c = Datum::Float64(1.0 + f64::EPSILON); let d = Datum::Decimal(Decimal::from_str("1.0000000000000001").unwrap()); assert_eq!(a, b); assert_ne!(b, c);
    assert_eq!(a.cmp(&c), Ordering::Less); assert_eq!(b.cmp(&c), Ordering::Less);
    assert_eq!(d.cmp(&c), Ordering::Less, "1.0000000000000001 < 1.0 + EPSILON"); assert_eq!(c.cmp(&d), Ordering::Greater);
    // Exact byte ordering in encode_canonical_json_val matches CanonicalNum::Ord
    let mut bd = BytesMut::new(); encode_canonical_json_val(&CanonicalJsonVal::from_datum(&d).unwrap(), &mut bd);
    let mut bc = BytesMut::new(); encode_canonical_json_val(&CanonicalJsonVal::from_datum(&c).unwrap(), &mut bc); assert!(bd.freeze() < bc.freeze());
    // Mixed Datum array sorts without violating total order
    let mut mixed = [c.clone(), d.clone(), a.clone(), b.clone(), Datum::Float64(-1.0 - f64::EPSILON), Datum::Int64(-1)]; mixed.sort();
    for w in mixed.windows(2) { assert!(w[0] <= w[1]); }
    // BUG-C2: Datum::cast_to rejects overflowing/NaN/inf floats & high-precision strings cleanly
    assert!(matches!(Datum::String("9223372036854775808".into()).cast_to(&DataType::BigInt), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(Datum::String("NaN".into()).cast_to(&DataType::Int), Err(DbError::TypeError(_))));
    assert!(matches!(Datum::Float64(f64::NAN).cast_to(&DataType::BigInt), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(Datum::Float64(1e30).cast_to(&DataType::BigInt), Err(DbError::DataOutOfRange(_))));
    assert_eq!(Datum::String("9007199254740993.0".into()).cast_to(&DataType::BigInt).unwrap(), Datum::Int64(9_007_199_254_740_993));
    // BUG-C3: CompiledSchema::validate_value uniqueItems for arrays len > 8 uses semantic numeric equality
    let schema = CompiledSchema::compile(&serde_json::json!({"type": "array", "uniqueItems": true}));
    let dup_arr = serde_json::json!([1, 1.0, 2, 3, 4, 5, 6, 7, 8, 9]); assert!(schema.validate_value(&dup_arr).is_err(), "1 and 1.0 are semantically duplicate");
    // BUG-N9: Structured $smdb_hex JSON param decodes losslessly to Datum::Bytes
    let decoded = Datum::from_json_param(&serde_json::json!({"$smdb_hex": "deadbeef"}));
    assert_eq!(decoded, Datum::Bytes(Bytes::from_static(&[0xde, 0xad, 0xbe, 0xef])));
}

#[test]
fn audit_round4_jsonb_dag_bomb_and_iterative_regex_nfa_regressions() {
    use simpledb_common::DbError;
    use simpledb_common::json_schema::{CompiledSchema, regex_matches};
    // R4-C1: Exponential DAG bomb (overlapping value offsets sharing the same child) MUST be rejected immediately!
    let mut bomb = vec![7u8, 0, 0, 0, 0, 9, 0, 0, 0]; // empty TAG_ARRAY (len = 9)
    for _ in 0..32 {
        let mut level = Vec::with_capacity(19 + bomb.len()); let tot = (19 + bomb.len()) as u32;
        level.push(7u8); // TAG_ARRAY
        level.extend_from_slice(&2u32.to_le_bytes()); // cnt = 2
        level.extend_from_slice(&tot.to_le_bytes());
        // Both vdir[0] and vdir[1] point to offset 19 (exponential 2^32 sharing!)
        for _ in 0..2 { level.push(7u8); level.extend_from_slice(&19u32.to_le_bytes()); }
        level.extend_from_slice(&bomb); bomb = level;
    }
    assert!(matches!(Jsonb::from_bytes(Bytes::from(bomb)), Err(DbError::Corruption(_))));
    // R4-C2: Iterative Thompson NFA handles escaped pipes, character-class pipes, and 50KB patterns without stack overflow or OOM!
    assert!(!regex_matches(r"foo\|bar", "bar"), r"escaped \| must NOT split alternation"); assert!(regex_matches(r"foo\|bar", "foo|bar"));
    assert!(regex_matches("[a|b]", "a"), "[a|b] character class must match 'a'"); assert!(regex_matches("[a|b]", "|"));
    assert!(!regex_matches("[a|b]", "c")); let long_pat = "a".repeat(20_000);
    assert!(regex_matches(&long_pat, &long_pat)); assert!(!regex_matches(&format!("^{long_pat}$"), &"a".repeat(19_999)));
    // R4-C2 bonus: high-precision i64 > 2^53 in CompiledSchema minimum/uniqueItems matches between Value and Jsonb!
    let hi1 = 9_007_199_254_740_993i64; let hi2 = 9_007_199_254_740_992i64;
    let min_schema = CompiledSchema::compile(&serde_json::json!({"minimum": hi1})); assert!(min_schema.validate_value(&serde_json::json!(hi2)).is_err());
    assert!(min_schema.validate_jsonb(Jsonb::from_serde_value(&serde_json::json!(hi2)).as_ref()).is_err()); let uniq_schema =
        CompiledSchema::compile(&serde_json::json!({"type": "array", "uniqueItems": true}));
    let arr_val = serde_json::json!([hi1, hi2]); assert!(uniq_schema.validate_value(&arr_val).is_ok());
    assert!(uniq_schema.validate_jsonb(Jsonb::from_serde_value(&arr_val).as_ref()).is_ok());
}

#[test]
fn deep_audit_common_regressions() {
    use rust_decimal::Decimal;
    use simpledb_common::codec::{StoredCell, decode_row_cells, encode_row_cells};
    use simpledb_common::json_schema::{CompiledSchema, regex_matches};
    use simpledb_common::jsonb::JsonPath;
    use simpledb_common::{DataType, Datum, DbError, TxToken};
    // 1. TxToken::decode supports cell_id containing '.'
    let uuid = uuid::Uuid::new_v4(); let tok = TxToken::new("cell.us-east.1", 42, uuid); assert_eq!(TxToken::decode(&tok.encode()).unwrap(), tok);
    // 2. Extreme Datum::Date never panics in to_string_lossy() or cast_to(Timestamp)
    assert!(Datum::Date(i32::MAX).to_string_lossy().is_none()); assert!(Datum::Date(i32::MIN).to_string_lossy().is_none());
    assert!(matches!(Datum::Date(i32::MAX).cast_to(&DataType::Timestamp), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(Datum::Date(i32::MIN).cast_to(&DataType::Timestamp), Err(DbError::DataOutOfRange(_))));
    assert_eq!(Datum::Date(1).cast_to(&DataType::Timestamp).unwrap(), Datum::Timestamp(86_400_000_000));
    // 3. Corrupted CELL_DECIMAL bytes (scale > 28 or bad flag bits) rejected as Corruption
    let valid_dec = encode_row_cells(&[StoredCell::Inline(Datum::Decimal(Decimal::new(-12345, 28)))]);
    assert_eq!(decode_row_cells(&valid_dec).unwrap().len(), 1); let mut bad_scale = valid_dec.to_vec();
    bad_scale[5] = 29; // count(2) + tag(1) + b[0..2](2) -> b[2] = scale
    assert!(matches!(decode_row_cells(&bad_scale), Err(DbError::Corruption(_)))); let mut bad_flags = valid_dec.to_vec();
    bad_flags[6] = 0x01; // b[3] non-sign bit set
    assert!(matches!(decode_row_cells(&bad_flags), Err(DbError::Corruption(_))));
    // 4. JsonPath round-trip quotes keys with leading/trailing whitespace
    let p = JsonPath::parse(r#"$. " a "."b ""#).unwrap_or_else(|_| JsonPath::parse(r#"$." a "."b ""#).unwrap());
    let norm = p.normalized_inverted_path(); assert_eq!(JsonPath::parse(&norm).unwrap().segments, p.segments);
    // 5. try_json_merge_patch enforces MAX_JSONB_DEPTH
    let mut deep_a = serde_json::json!({"x": 1}); let mut deep_b = serde_json::json!({"y": 2});
    for _ in 0..70 { deep_a = serde_json::json!({"a": deep_a}); deep_b = serde_json::json!({"b": deep_b}); }
    let jb_a = Jsonb::from_serde_value(&deep_a); let jb_b = Jsonb::from_serde_value(&deep_b);
    let mut deep_patch = serde_json::json!({"leaf": 1}); for _ in 0..70 { deep_patch = serde_json::json!({"b": deep_patch}); }
    // Constructing a combined >128 depth document via nested patch key
    let mut nest = serde_json::json!(1); for _ in 0..100 { nest = serde_json::json!({"k": nest}); }
    let mut wrapper = nest.clone(); for _ in 0..35 { wrapper = serde_json::json!({"w": wrapper}); }
    assert!(jb_a.try_json_merge_patch(&jb_b).is_ok()); let base_70 = Jsonb::from_serde_value(&deep_a);
    let mut patch_target = serde_json::json!({"p": deep_patch}); for _ in 0..70 { patch_target = serde_json::json!({"a": patch_target}); }
    let res = base_70.try_json_merge_patch(&Jsonb::from_serde_value(&patch_target));
    assert!(matches!(res, Err(DbError::InvalidJson(_))), "expected depth limit error, got {res:?}");
    // 6. Thompson NFA supports groups, nested alternation, bounded quantifiers, and escaped class chars
    assert!(regex_matches("^(foo|bar)$", "foo")); assert!(regex_matches("^(foo|bar)$", "bar"));
    assert!(!regex_matches("^(foo|bar)$", "foobar")); assert!(regex_matches(r"^\d{4}-\d{2}-\d{2}$", "2026-12-08"));
    assert!(!regex_matches(r"^\d{4}-\d{2}-\d{2}$", "2026-12-8")); assert!(regex_matches("^(?:ab|cd){2,3}$", "abcd"));
    assert!(regex_matches("^(?:ab|cd){2,3}$", "ababab")); assert!(!regex_matches("^(?:ab|cd){2,3}$", "ab"));
    assert!(!regex_matches("^(?:ab|cd){2,3}$", "abcdabcd")); assert!(regex_matches("^a{0}b$", "b"));
    assert!(!regex_matches("^a{0}b$", "ab")); assert!(regex_matches("^a{2,}$", "aa"));
    assert!(regex_matches("^a{2,}$", "aaaaa")); assert!(!regex_matches("^a{2,}$", "a"));
    // Escaped hyphen in character class must NOT form `\`..`a` range
    assert!(regex_matches(r"^[\-a]+$", "-a-"));
    assert!(!regex_matches(r"^[\-a]+$", "_")); // '_' lies between '\\' (92) and 'a' (97)!
    // 7. JSON Schema multipleOf handles u64 > i64::MAX
    let big_u64 = (i64::MAX as u64) + 1; // 9223372036854775808
    let ms = CompiledSchema::compile(&serde_json::json!({"multipleOf": big_u64})); assert!(ms.validate_value(&serde_json::json!(big_u64)).is_ok());
    assert!(ms.validate_value(&serde_json::json!(big_u64 + 1)).is_err());
}

#[test]
fn sec_json_path_double_star_dos_bomb_bounded() {
    use simpledb_common::DbError;
    // Consecutive `**` collapses cleanly into one.
    let collapsed = JsonPath::parse("$**.**.**.a").unwrap();
    assert_eq!(collapsed.segments.len(), 2);
    // Too many non-adjacent `**` wildcards rejected at parse time.
    let too_many = JsonPath::parse("$**[*]**[*]**[*]**[*]**[*].a");
    assert!(matches!(too_many, Err(DbError::QueryLimitExceeded(_))));
    // Even with 4 non-adjacent `**` wildcards on a deep nested tree, traversal step cap stops it fast!
    let mut nested = serde_json::json!([1, 2, 3, 4]);
    for _ in 0..64 {
        nested = serde_json::json!({"a": nested, "b": 1});
    }
    let jb = Jsonb::try_from_serde_value(&nested).unwrap();
    let bomb = JsonPath::parse("$**.a**.a**.a**.a").unwrap();
    let res = jb.as_ref().try_extract_path(&bomb);
    assert!(matches!(res, Err(DbError::QueryLimitExceeded(_))), "expected step/match cap");
}

#[test]
fn sec_debug_redaction_time_parse_and_json_depth() {
    use simpledb_common::config::{AuditSinkConfig, OidcConfig, S3Config};
    use simpledb_common::types::parse_time_str_us;

    // 1. Secret & URL redaction in Debug output
    let oidc = OidcConfig {
        static_jwks: Some(serde_json::json!({"keys": [{"kty": "oct", "k": "SUPER_SECRET_KEY"}]})),
        ..Default::default()
    };
    let oidc_dbg = format!("{oidc:?}");
    assert!(!oidc_dbg.contains("SUPER_SECRET_KEY"), "static_jwks leaked: {oidc_dbg}");
    let audit = AuditSinkConfig {
        webhook_url: Some("https://user:pass_secret@hooks.example.com/in?token=tok_secret".into()),
        otlp_logs_endpoint: Some("https://u:p_secret@otel.example.com/v1/logs?key=secret_k_999".into()),
        ..Default::default()
    };
    let audit_dbg = format!("{audit:?}");
    assert!(!audit_dbg.contains("pass_secret") && !audit_dbg.contains("tok_secret") && !audit_dbg.contains("p_secret") && !audit_dbg.contains("secret_k_999"), "audit URLs leaked: {audit_dbg}");
    let s3 = S3Config {
        endpoint: Some("https://ak:sk_secret@s3.example.com?sig=sig_secret".into()),
        ..Default::default()
    };
    let s3_dbg = format!("{s3:?}");
    assert!(!s3_dbg.contains("sk_secret") && !s3_dbg.contains("sig_secret"), "S3 endpoint leaked: {s3_dbg}");

    // 2. parse_time_str_us rejects negative fractional digits, trailing garbage, and empty fraction
    assert!(parse_time_str_us("01:02:03.-5").is_err());
    assert!(parse_time_str_us("01:02:03.123456xyz").is_err());
    assert!(parse_time_str_us("01:02:03.").is_err());
    assert_eq!(parse_time_str_us("01:02:03.25").unwrap(), (3723 * 1_000_000) + 250_000);

    // 3. Datum::from_json_param enforces MAX_JSONB_DEPTH even on fallback
    let mut deep = serde_json::json!(1);
    for _ in 0..160 {
        deep = serde_json::json!({"a": deep});
    }
    assert_eq!(Datum::from_json_param(&deep), Datum::Null);
}
