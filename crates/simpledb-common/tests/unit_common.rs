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

#[test]
fn mysql84_time_datum_mc_order_day_prefix_and_fsp_rounding() {
    use simpledb_common::types::{format_time_us, parse_time_str_us, parse_time_str_us_fsp, parse_timestamp_str_fsp};
    use simpledb_common::{DataType, DbError, MAX_TIME_US};

    // Day-prefix parsing (`D HH:MM:SS[.fsp]`) and strict ±838:59:59.000000 bounds
    assert_eq!(parse_time_str_us("2 03:04:05").unwrap(), (51 * 3600 + 4 * 60 + 5) * 1_000_000);
    assert_eq!(parse_time_str_us("-2 03:04:05").unwrap(), -((51 * 3600 + 4 * 60 + 5) * 1_000_000));
    assert_eq!(parse_time_str_us("34 22:59:59").unwrap(), MAX_TIME_US);
    assert_eq!(parse_time_str_us("838:59:59.000000").unwrap(), MAX_TIME_US);
    assert_eq!(parse_time_str_us("-838:59:59.000000").unwrap(), -MAX_TIME_US);
    assert!(matches!(parse_time_str_us("838:59:59.999999"), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(parse_time_str_us("838:59:59.000001"), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(parse_time_str_us("-838:59:59.000001"), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(parse_time_str_us("34 23:00:00"), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(parse_time_str_us("1 25:00:00"), Err(DbError::DataOutOfRange(_))));

    // Half-up rounding vs TIME_TRUNCATE_FRACTIONAL on TIME(fsp)
    assert_eq!(parse_time_str_us_fsp("01:02:03.5", 0, false).unwrap(), 3724 * 1_000_000);
    assert_eq!(parse_time_str_us_fsp("01:02:03.5", 0, true).unwrap(), 3723 * 1_000_000);
    assert_eq!(parse_time_str_us_fsp("-01:02:03.5", 0, false).unwrap(), -3724 * 1_000_000);
    assert_eq!(parse_time_str_us_fsp("-01:02:03.5", 0, true).unwrap(), -3723 * 1_000_000);
    let t_half = Datum::String("01:02:03.123500".into()).cast_to(&DataType::TimeFsp(3)).unwrap();
    assert_eq!(t_half, Datum::Time(3_723_124_000));
    assert_eq!(format_time_us(3_723_124_000, Some(3)), "01:02:03.124");
    let t_trunc = Datum::String("01:02:03.123500".into()).cast_to_with_options(&DataType::TimeFsp(3), true).unwrap();
    assert_eq!(t_trunc, Datum::Time(3_723_123_000));

    // Dedicated Datum::Time + MC_TIME numeric ordering: -10:00:00 < -02:00:00 < 00:00:00 < 20:00:00 < 100:00:00
    let ordered: Vec<Datum> = ["-10:00:00", "-02:00:00", "00:00:00", "20:00:00", "100:00:00"]
        .into_iter()
        .map(|s| Datum::String(s.into()).cast_to(&DataType::Time).unwrap())
        .collect();
    assert!(ordered.iter().all(|d| matches!(d, Datum::Time(_))));
    let mc_keys: Vec<Bytes> = ordered.iter().map(enc).collect();
    for w in ordered.windows(2) {
        assert!(w[0].cmp_sql(&w[1]).is_lt());
    }
    for w in mc_keys.windows(2) {
        assert!(w[0] < w[1], "MC_TIME bytes must sort numerically");
    }
    for (orig, key) in ordered.iter().zip(&mc_keys) {
        let (dec, rem) = decode_datum_memcomparable(key).unwrap();
        assert!(rem.is_empty() && &dec == orig);
    }
    // Row cell roundtrip
    let encoded_row = encode_row_inline_datums(&ordered);
    let decoded_cells = decode_row_cells(&encoded_row).unwrap();
    for (orig, cell) in ordered.iter().zip(decoded_cells) {
        let StoredCell::Inline(d) = cell else { panic!("expected inline") };
        assert_eq!(&d, orig);
    }

    // DATETIME(fsp) / TIMESTAMP(fsp) half-up rounding vs truncate (including pre-1970 & no double-rounding)
    let dt_up = Datum::String("2024-01-01 23:59:59.5".into()).cast_to(&DataType::DateTimeFsp(0)).unwrap();
    assert_eq!(dt_up.to_string_lossy().as_deref(), Some("2024-01-02 00:00:00.000000"));
    let dt_tr = Datum::String("2024-01-01 23:59:59.5".into()).cast_to_with_options(&DataType::DateTimeFsp(0), true).unwrap();
    assert_eq!(dt_tr.to_string_lossy().as_deref(), Some("2024-01-01 23:59:59.000000"));
    // Pre-1970 negative micros: 1969-12-31 23:59:59.500000 rounds half-up to 1970-01-01 00:00:00 (0us)
    assert_eq!(parse_timestamp_str_fsp("1969-12-31 23:59:59.5", 0, false).unwrap(), 0);
    assert_eq!(parse_timestamp_str_fsp("1969-12-31 23:59:59.5", 0, true).unwrap(), -1_000_000);
    // Avoid double-rounding: .4999999 at fsp=0 must NOT round up to 1s
    let no_dbl = Datum::String("2024-01-01 00:00:00.4999999".into()).cast_to(&DataType::TimestampFsp(0)).unwrap();
    assert_eq!(no_dbl.to_string_lossy().as_deref(), Some("2024-01-01 00:00:00.000000"));
}

#[test]
fn mysql84_datatypes_decimal65_enum_rank_jsonb_u64_and_date() {
    use simpledb_common::json_schema::CompiledSchema;
    use simpledb_common::{DataType, DbError};

    // MediumInt & UnsignedMediumInt
    assert_eq!(Datum::Int64(-8_388_608).cast_to(&DataType::MediumInt).unwrap(), Datum::Int64(-8_388_608));
    assert_eq!(Datum::Int64(8_388_607).cast_to(&DataType::MediumInt).unwrap(), Datum::Int64(8_388_607));
    assert!(matches!(Datum::Int64(8_388_608).cast_to(&DataType::MediumInt), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(Datum::Int64(-8_388_609).cast_to(&DataType::MediumInt), Err(DbError::DataOutOfRange(_))));
    assert_eq!(Datum::Int64(16_777_215).cast_to(&DataType::UnsignedMediumInt).unwrap(), Datum::Int64(16_777_215));
    assert!(matches!(Datum::Int64(16_777_216).cast_to(&DataType::UnsignedMediumInt), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(Datum::Int64(-1).cast_to(&DataType::UnsignedMediumInt), Err(DbError::DataOutOfRange(_))));

    // Binary(N) right-pads with 0x00 and Varbinary(N) enforces length without padding
    let b16 = Datum::String("abc".into()).cast_to(&DataType::Binary(16)).unwrap();
    let Datum::Bytes(raw) = b16 else { panic!("expected Bytes") };
    assert_eq!(raw.len(), 16);
    assert_eq!(&raw[..3], b"abc");
    assert!(raw[3..].iter().all(|&x| x == 0));
    assert!(matches!(Datum::String("12345".into()).cast_to(&DataType::Binary(4)), Err(DbError::DataTooLong(_))));
    let vb8 = Datum::String("abc".into()).cast_to(&DataType::Varbinary(8)).unwrap();
    assert_eq!(vb8, Datum::Bytes(Bytes::from_static(b"abc")));
    assert!(matches!(Datum::String("123456789".into()).cast_to(&DataType::Varbinary(8)), Err(DbError::DataTooLong(_))));

    // DECIMAL precision up to 65, scale <= 30
    let big_dec_str = format!("{}.{}", "9".repeat(35), "1".repeat(30));
    let d65 = Datum::String(big_dec_str.clone())
        .cast_to(&DataType::Decimal { precision: 65, scale: 30 })
        .unwrap();
    assert_eq!(d65.to_string_lossy().as_deref(), Some(big_dec_str.as_str()));
    assert!(matches!(
        Datum::Int64(1).cast_to(&DataType::Decimal { precision: 66, scale: 0 }),
        Err(DbError::DataOutOfRange(_))
    ));
    assert!(matches!(
        Datum::Int64(1).cast_to(&DataType::Decimal { precision: 40, scale: 31 }),
        Err(DbError::DataOutOfRange(_))
    ));

    // Reject NaN / ±Infinity on Float & Double
    for dt in [DataType::Float, DataType::Double] {
        assert!(matches!(Datum::Float64(f64::NAN).cast_to(&dt), Err(DbError::DataOutOfRange(_))));
        assert!(matches!(Datum::Float64(f64::INFINITY).cast_to(&dt), Err(DbError::DataOutOfRange(_))));
        assert!(matches!(Datum::Float64(f64::NEG_INFINITY).cast_to(&dt), Err(DbError::DataOutOfRange(_))));
        assert!(matches!(Datum::String("NaN".into()).cast_to(&dt), Err(DbError::DataOutOfRange(_))));
        assert!(matches!(Datum::String("inf".into()).cast_to(&dt), Err(DbError::DataOutOfRange(_))));
    }

    // MC_ENUM sorts by u16 ordinal rank first (zebra=1 < alpha=2), and decodes legacy MC_ENUM tag=11
    let e1 = Datum::Enum(1, "zebra".into());
    let e2 = Datum::Enum(2, "alpha".into());
    let (k1, k2) = (enc(&e1), enc(&e2));
    assert!(k1 < k2, "ENUM memcomparable keys must sort by ordinal rank first");
    assert_eq!(decode_datum_memcomparable(&k1).unwrap(), (e1.clone(), &[][..]));
    assert_eq!(decode_datum_memcomparable(&k2).unwrap(), (e2.clone(), &[][..]));
    // Legacy MC_ENUM (tag 11): [11 | bytes_asc(label) | rank_be]
    let mut legacy = BytesMut::new();
    legacy.extend_from_slice(&[11u8]);
    encode_bytes_ascending(b"zebra", &mut legacy);
    legacy.extend_from_slice(&1u16.to_be_bytes());
    assert_eq!(decode_datum_memcomparable(&legacy).unwrap(), (e1, &[][..]));

    // JSONB preserves u64 > i64::MAX (TAG_UINT64) without f64 precision loss
    let big_u: u64 = 18_446_744_073_709_551_615;
    let snow_u: u64 = (i64::MAX as u64) + 12345;
    let jb = Jsonb::from_json_str(&format!(r#"{{"max":{big_u},"snow":{snow_u}}}"#)).unwrap();
    assert_eq!(jb.as_ref().get_field("max").unwrap().as_u64(), Some(big_u));
    assert_eq!(jb.as_ref().get_field("max").unwrap().json_type(), "UNSIGNED INTEGER");
    assert_eq!(jb.as_ref().get_field("max").unwrap().to_datum(), Datum::UInt64(big_u));
    assert_eq!(jb.as_ref().get_field("snow").unwrap().as_u64(), Some(snow_u));
    assert_eq!(jb.as_ref().to_json_string(), format!(r#"{{"max":{big_u},"snow":{snow_u}}}"#));
    let schema = CompiledSchema::compile(&serde_json::json!({"type": "object", "properties": {"max": {"type": "integer", "minimum": big_u}}}));
    assert!(schema.validate_jsonb(jb.as_ref()).is_ok());
    // Memcomparable JSONB roundtrip preserves exact u64
    let jb_d = Datum::Jsonb(jb.clone());
    let jb_key = enc(&jb_d);
    let (jb_dec, rem) = decode_datum_memcomparable(&jb_key).unwrap();
    assert!(rem.is_empty() && jb_dec == jb_d);

    // DATE flexible formats & 1000-01-01..=9999-12-31 range validation
    let d1 = Datum::String("2024-01-15".into()).cast_to(&DataType::Date).unwrap();
    let d2 = Datum::String("2024/01/15".into()).cast_to(&DataType::Date).unwrap();
    let d3 = Datum::String("20240115".into()).cast_to(&DataType::Date).unwrap();
    assert_eq!(d1, d2);
    assert_eq!(d2, d3);
    assert!(Datum::String("1000-01-01".into()).cast_to(&DataType::Date).is_ok());
    assert!(Datum::String("9999-12-31".into()).cast_to(&DataType::Date).is_ok());
    assert!(matches!(Datum::String("0999-12-31".into()).cast_to(&DataType::Date), Err(DbError::DataOutOfRange(_))));
}

#[test]
fn mysql84_collations_uca_pad_space_ids_and_try_from_name() {
    use simpledb_common::{Collation, DbError};
    use std::cmp::Ordering;

    // utf8mb4_0900_ai_ci: UCA 9.0.0 accent+case folding, NO PAD
    let ai_ci = Collation::try_from_name("utf8mb4_0900_ai_ci").unwrap();
    assert_eq!(ai_ci.id(), 255);
    assert_eq!(ai_ci.charset(), "utf8mb4");
    assert!(!ai_ci.pad_space());
    assert_eq!(ai_ci.cmp_str("e", "é"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("e", "e\u{0301}"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("a", "á"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("á", "à"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("à", "ä"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("c", "ç"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("n", "ñ"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("u", "ü"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("o", "ö"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("ß", "ss"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("ß", "SS"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("a", "a "), Ordering::Less, "utf8mb4_0900_ai_ci is NO PAD");

    // utf8mb4_unicode_ci: UCA accent+case folding + PAD SPACE
    let uni = Collation::try_from_name("utf8mb4_unicode_ci").unwrap();
    assert_eq!(uni.id(), 224);
    assert!(uni.pad_space());
    assert_eq!(uni.cmp_str("a", "a "), Ordering::Equal, "utf8mb4_unicode_ci is PAD SPACE");
    assert_eq!(uni.cmp_str("e", "é"), Ordering::Equal);
    assert_eq!(uni.cmp_str("ß", "ss"), Ordering::Equal);

    // utf8mb4_0900_as_ci & utf8mb4_0900_as_cs
    let as_ci = Collation::try_from_name("utf8mb4_0900_as_ci").unwrap();
    assert_eq!(as_ci.id(), 305);
    assert_eq!(as_ci.cmp_str("e", "E"), Ordering::Equal);
    assert_eq!(as_ci.cmp_str("é", "É"), Ordering::Equal);
    assert_eq!(as_ci.cmp_str("e", "é"), Ordering::Less);
    assert_eq!(as_ci.cmp_str("é", "f"), Ordering::Less);
    let as_cs = Collation::try_from_name("utf8mb4_0900_as_cs").unwrap();
    assert_eq!(as_cs.id(), 278);
    assert_eq!(as_cs.cmp_str("e", "E"), Ordering::Less);
    assert_eq!(as_cs.cmp_str("E", "é"), Ordering::Less);
    assert_eq!(as_cs.cmp_str("é", "É"), Ordering::Less);
    assert_eq!(as_cs.cmp_str("É", "f"), Ordering::Less);

    // Standard MySQL collation names, IDs, charsets, PAD SPACE
    assert_eq!(Collation::try_from_name("utf8mb4_general_ci").unwrap().id(), 45);
    assert_eq!(Collation::try_from_name("utf8mb4_bin").unwrap().id(), 46);
    assert_eq!(Collation::try_from_name("utf8mb4_0900_bin").unwrap().id(), 309);
    assert_eq!(Collation::try_from_name("gbk_chinese_ci").unwrap().id(), 28);
    let l1 = Collation::try_from_name("latin1_swedish_ci").unwrap();
    assert_eq!((l1.id(), l1.charset(), l1.pad_space(), l1.is_case_insensitive()), (8, "latin1", true, true));
    let asc = Collation::try_from_name("ascii_general_ci").unwrap();
    assert_eq!((asc.id(), asc.charset(), asc.pad_space()), (11, "ascii", true));
    let bin = Collation::try_from_name("binary").unwrap();
    assert_eq!((bin.id(), bin.charset(), bin.pad_space()), (63, "binary", false));
    assert_eq!(Collation::try_from_name("utf8_general_ci").unwrap(), Collation::Utf8mb3GeneralCi);
    assert_eq!(Collation::try_from_name("utf8mb3_general_ci").unwrap().id(), 33);
    assert_eq!(Collation::try_from_name("utf8mb3_general_ci").unwrap().charset(), "utf8mb3");
    assert_eq!(Collation::try_from_name("utf8mb3_unicode_ci").unwrap(), Collation::Utf8mb3UnicodeCi);
    assert_eq!(Collation::try_from_name("utf8mb3_unicode_ci").unwrap().id(), 192);
    assert_eq!(Collation::try_from_name("utf8mb3_unicode_ci").unwrap().charset(), "utf8mb3");

    // Unknown collation returns errno 1273 / HY000
    let err = Collation::try_from_name("no_such_collation").unwrap_err();
    assert!(matches!(err, DbError::UnknownCollation(_)));
    assert_eq!((err.mysql_errno(), err.sql_state()), (1273, "HY000"));
}

#[test]
fn mysql84_coercion_as_bool_tz_column_meta_warnings_and_errors() {
    use simpledb_common::{
        ColumnFlags, ColumnMeta, DbError, SqlWarning, TimeZoneSpec, local_to_utc_micros,
        mysql_str_to_f64, parse_time_zone, utc_to_local_micros,
    };
    use std::cmp::Ordering;

    // String-vs-numeric cmp_sql coercion
    assert_eq!(Datum::String("123".into()).cmp_sql(&Datum::Int64(123)), Ordering::Equal);
    assert_eq!(Datum::String("0".into()).cmp_sql(&Datum::Int64(100)), Ordering::Less);
    assert_eq!(Datum::Int64(100).cmp_sql(&Datum::String("0".into())), Ordering::Greater);
    assert_eq!(Datum::String("123abc".into()).cmp_sql(&Datum::Int64(123)), Ordering::Equal);
    assert_eq!(Datum::String("abc".into()).cmp_sql(&Datum::Int64(0)), Ordering::Equal);
    assert_eq!(Datum::String("0.1".into()).cmp_sql(&Datum::Decimal(Decimal::from_str("0.1").unwrap())), Ordering::Equal);
    assert_eq!(Datum::String("1".into()).cmp_sql(&Datum::Bool(true)), Ordering::Equal);
    assert_eq!(Datum::String("0".into()).cmp_sql(&Datum::Bool(false)), Ordering::Equal);
    assert_eq!(Datum::String("18446744073709551615".into()).cmp_sql(&Datum::UInt64(u64::MAX)), Ordering::Equal);
    assert_eq!(mysql_str_to_f64("NaN"), 0.0);
    assert_eq!(mysql_str_to_f64("Infinity"), 0.0);

    // Datum::as_bool on String
    assert_eq!(Datum::String("1".into()).as_bool(), Some(true));
    assert_eq!(Datum::String("0".into()).as_bool(), Some(false));
    assert_eq!(Datum::String("abc".into()).as_bool(), Some(false));
    assert_eq!(Datum::String("-3.5px".into()).as_bool(), Some(true));
    assert_eq!(Datum::Null.as_bool(), None);

    // TimeZoneSpec parsing & UTC/local conversions
    assert_eq!(parse_time_zone("UTC").unwrap(), TimeZoneSpec::Utc);
    assert_eq!(parse_time_zone("SYSTEM").unwrap(), TimeZoneSpec::System);
    assert_eq!(TimeZoneSpec::System.canonical_name(), "SYSTEM");
    assert_eq!(parse_time_zone("Etc/UTC").unwrap(), TimeZoneSpec::Utc);
    assert_eq!(parse_time_zone("+08:00").unwrap(), TimeZoneSpec::FixedOffset(8 * 3600));
    assert_eq!(parse_time_zone("-05:30").unwrap(), TimeZoneSpec::FixedOffset(-(5 * 3600 + 30 * 60)));
    assert_eq!(parse_time_zone("+14:00").unwrap(), TimeZoneSpec::FixedOffset(14 * 3600));
    assert_eq!(parse_time_zone("-13:59").unwrap(), TimeZoneSpec::FixedOffset(-(13 * 3600 + 59 * 60)));
    let sh = parse_time_zone("Asia/Shanghai").unwrap();
    let ny = parse_time_zone("America/New_York").unwrap();
    let lon = parse_time_zone("Europe/London").unwrap();
    let tky = parse_time_zone("Asia/Tokyo").unwrap();
    assert_eq!(sh.offset_secs_at_utc(0), 8 * 3600);
    assert_eq!(tky.offset_secs_at_utc(0), 9 * 3600);
    // Jan 15 2025 12:00 UTC (winter) vs Jul 15 2025 12:00 UTC (summer DST)
    let winter = 1_736_942_400_000_000i64;
    let summer = 1_752_580_800_000_000i64;
    assert_eq!(ny.offset_secs_at_utc(winter), -5 * 3600);
    assert_eq!(ny.offset_secs_at_utc(summer), -4 * 3600);
    assert_eq!(lon.offset_secs_at_utc(winter), 0);
    assert_eq!(lon.offset_secs_at_utc(summer), 3600);
    assert_eq!(local_to_utc_micros(utc_to_local_micros(winter, &sh), &sh), winter);
    assert_eq!(local_to_utc_micros(utc_to_local_micros(summer, &ny), &ny), summer);
    for bad in ["not_a_tz", "", "+14:01", "-14:00", "-00:00", "+08:60", "08:00"] {
        let e = parse_time_zone(bad).unwrap_err();
        assert!(matches!(e, DbError::UnknownTimeZone(_)), "expected UnknownTimeZone for '{bad}'");
        assert_eq!((e.mysql_errno(), e.sql_state()), (1298, "HY000"));
    }

    // ColumnMeta backward-compatible JSON serde & SqlWarning
    let legacy_json = r#"{"name":"id","type":"INT"}"#;
    let cm: ColumnMeta = serde_json::from_str(legacy_json).unwrap();
    assert_eq!(cm, ColumnMeta::simple("id", "INT"));
    assert_eq!(serde_json::to_string(&cm).unwrap(), legacy_json);
    let rich = ColumnMeta {
        name: "uid".into(),
        data_type: "BIGINT".into(),
        table: Some("u".into()),
        org_table: Some("users".into()),
        org_name: Some("id".into()),
        flags: ColumnFlags::NOT_NULL | ColumnFlags::PRI_KEY | ColumnFlags::AUTO_INCREMENT,
        collation_id: 63,
    };
    let rich_rt: ColumnMeta = serde_json::from_str(&serde_json::to_string(&rich).unwrap()).unwrap();
    assert_eq!(rich_rt, rich);
    let w = SqlWarning::warning(1265, "Data truncated");
    let w_rt: SqlWarning = serde_json::from_str(&serde_json::to_string(&w).unwrap()).unwrap();
    assert_eq!(w_rt, w);

    // Exact MySQL errno / SQLSTATE mappings for all new DbError variants
    let cases: &[(DbError, u16, &str)] = &[
        (DbError::UnknownCollation("bad".into()), 1273, "HY000"),
        (DbError::IllegalMixOfCollations("mix".into()), 1267, "HY000"),
        (DbError::UnknownTimeZone("bad".into()), 1298, "HY000"),
        (DbError::UnknownSystemVariable("bad".into()), 1193, "HY000"),
        (DbError::ReadOnlyTx, 1792, "25006"),
        (DbError::NoDefaultForField("x".into()), 1364, "HY000"),
        (DbError::DataTooLong("x".into()), 1406, "22001"),
        (DbError::PayloadTooLarge("x".into()), 1153, "08S01"),
        (DbError::ColumnCountMismatch("x".into()), 1136, "21S01"),
        (DbError::AmbiguousColumn("x".into()), 1052, "23000"),
        (DbError::SubqueryMoreThanOneRow, 1242, "21000"),
        (DbError::DuplicateColumn("x".into()), 1060, "42S21"),
        (DbError::KeyNotFound("k".into()), 1176, "42000"),
        (DbError::OnlyFullGroupBy("x".into()), 1055, "42000"),
        (DbError::SqlSignal { errno: 1644, sql_state: "45000".into(), message: "neg".into() }, 1644, "45000"),
    ];
    for (err, errno, state) in cases {
        assert_eq!((err.mysql_errno(), err.sql_state()), (*errno, *state), "mismatch for {err:?}");
    }
    assert!(std::mem::size_of::<DbError>() <= 48, "DbError grew to {} bytes", std::mem::size_of::<DbError>());
}

#[test]
fn patch_encoded_row_mysql_left_to_right_sequential() {
    let encoded = encode_row_inline_datums(&[Datum::Int64(10), Datum::Int64(20)]);
    // Fast IntDelta path: SET a = a + 1, a = a + 2 => a = 13 (MySQL left-to-right!)
    let p1 = patch_encoded_row(
        &encoded,
        2,
        &[
            RowColPatch::IntDelta { col_idx: 0, delta: 1, sub: false, min: i64::MIN, max: i64::MAX, not_null: true },
            RowColPatch::IntDelta { col_idx: 0, delta: 2, sub: false, min: i64::MIN, max: i64::MAX, not_null: true },
        ],
    )
    .unwrap()
    .unwrap();
    let cells = decode_row_cells(&p1).unwrap();
    let StoredCell::Inline(a_val) = &cells[0] else { panic!() };
    assert_eq!(*a_val, Datum::Int64(13));

    // General path: SET a = 50, a = a + 5 => a = 55
    let p2 = patch_encoded_row(
        &encoded,
        2,
        &[
            RowColPatch::SetDatum { col_idx: 0, value: Datum::Int64(50) },
            RowColPatch::IntDelta { col_idx: 0, delta: 5, sub: false, min: i64::MIN, max: i64::MAX, not_null: true },
        ],
    )
    .unwrap()
    .unwrap();
    let cells2 = decode_row_cells(&p2).unwrap();
    let StoredCell::Inline(a_val2) = &cells2[0] else { panic!() };
    assert_eq!(*a_val2, Datum::Int64(55));
}

#[test]
fn wave_a_full_iana_tz_historical_dst_gap_and_system() {
    use chrono::NaiveDate;
    use simpledb_common::{DbError, TimeZoneSpec, local_to_utc_micros, parse_time_zone};

    let ymd_hms = |y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32| -> i64 {
        NaiveDate::from_ymd_opt(y, mo, d)
            .unwrap()
            .and_hms_opt(h, mi, s)
            .unwrap()
            .and_utc()
            .timestamp_micros()
    };

    // TZ-1: Full IANA database (~597 zones) including Africa, NZ, Middle East, South America, Europe
    for name in [
        "Africa/Cairo",
        "Africa/Johannesburg",
        "Africa/Lagos",
        "Pacific/Auckland",
        "Australia/Adelaide",
        "Asia/Jerusalem",
        "America/Santiago",
        "Europe/Kyiv",
        "EST5EDT",
        "PST8PDT",
    ] {
        let tz = parse_time_zone(name).unwrap_or_else(|e| panic!("failed to parse {name}: {e}"));
        assert!(matches!(tz, TimeZoneSpec::Iana(_)), "{name}: {tz:?}");
    }
    let cairo = parse_time_zone("Africa/Cairo").unwrap();
    assert_eq!(cairo.offset_secs_at_utc(ymd_hms(2024, 1, 15, 12, 0, 0)), 2 * 3600);
    assert_eq!(cairo.offset_secs_at_utc(ymd_hms(2024, 7, 15, 12, 0, 0)), 3 * 3600);
    let auckland = parse_time_zone("Pacific/Auckland").unwrap();
    assert_eq!(auckland.offset_secs_at_utc(ymd_hms(2024, 1, 15, 12, 0, 0)), 13 * 3600);
    assert_eq!(auckland.offset_secs_at_utc(ymd_hms(2024, 7, 15, 12, 0, 0)), 12 * 3600);
    let adelaide = parse_time_zone("Australia/Adelaide").unwrap();
    assert_eq!(adelaide.offset_secs_at_utc(ymd_hms(2024, 7, 15, 12, 0, 0)), 9 * 3600 + 1800);
    assert_eq!(adelaide.offset_secs_at_utc(ymd_hms(2024, 1, 15, 12, 0, 0)), 10 * 3600 + 1800);

    // TZ-1/TZ-3: Canonical `Etc/GMT±N` case-insensitive parsing & `UTC±N` / `GMT±N` aliases
    let etc_p8_a = parse_time_zone("ETC/GMT+8").unwrap();
    let etc_p8_b = parse_time_zone("Etc/gmt+8").unwrap();
    assert_eq!(etc_p8_a, etc_p8_b);
    assert_eq!(etc_p8_a.canonical_name(), "Etc/GMT+8");
    assert_eq!(etc_p8_a.offset_secs_at_utc(0), -8 * 3600);
    let etc_m8 = parse_time_zone("etc/gmt-8").unwrap();
    assert_eq!(etc_m8.canonical_name(), "Etc/GMT-8");
    assert_eq!(etc_m8.offset_secs_at_utc(0), 8 * 3600);

    assert_eq!(parse_time_zone("UTC+8").unwrap(), TimeZoneSpec::FixedOffset(8 * 3600));
    assert_eq!(parse_time_zone("UTC-5").unwrap(), TimeZoneSpec::FixedOffset(-5 * 3600));
    assert_eq!(parse_time_zone("GMT+8").unwrap(), TimeZoneSpec::FixedOffset(8 * 3600));
    assert_eq!(parse_time_zone("UTC+05:30").unwrap(), TimeZoneSpec::FixedOffset(5 * 3600 + 1800));
    assert_eq!(parse_time_zone("GMT+0").unwrap(), TimeZoneSpec::Utc);
    assert!(matches!(parse_time_zone("UTC-0"), Err(DbError::UnknownTimeZone(_))));
    assert!(matches!(parse_time_zone("UTC+15"), Err(DbError::UnknownTimeZone(_))));

    // TZ-2: Historical DST transitions
    let ny = parse_time_zone("America/New_York").unwrap();
    // Pre-2007 US DST started April 2, 2006 -> 2006-03-20 is EST (-05:00), NOT EDT (-04:00)!
    assert_eq!(ny.offset_secs_at_utc(ymd_hms(2006, 3, 20, 12, 0, 0)), -5 * 3600);
    // Post-2007 US DST started March 9, 2025 -> 2025-03-20 is EDT (-04:00)
    assert_eq!(ny.offset_secs_at_utc(ymd_hms(2025, 3, 20, 12, 0, 0)), -4 * 3600);
    // Brazil abolished DST in 2019 -> 2018-12-15 had DST (-02:00), 2024-12-15 is -03:00
    let sp = parse_time_zone("America/Sao_Paulo").unwrap();
    assert_eq!(sp.offset_secs_at_utc(ymd_hms(2018, 12, 15, 12, 0, 0)), -2 * 3600);
    assert_eq!(sp.offset_secs_at_utc(ymd_hms(2024, 12, 15, 12, 0, 0)), -3 * 3600);
    // Mexico City abolished DST after 2022 -> 2022-07-15 had DST (-05:00), 2024-07-15 is -06:00
    let mx = parse_time_zone("America/Mexico_City").unwrap();
    assert_eq!(mx.offset_secs_at_utc(ymd_hms(2022, 7, 15, 12, 0, 0)), -5 * 3600);
    assert_eq!(mx.offset_secs_at_utc(ymd_hms(2024, 7, 15, 12, 0, 0)), -6 * 3600);
    // China observed DST in 1986-1991 -> 1986-07-15 Asia/Shanghai is +09:00, 2024-07-15 is +08:00
    let sh = parse_time_zone("Asia/Shanghai").unwrap();
    assert_eq!(sh.offset_secs_at_utc(ymd_hms(1986, 7, 15, 12, 0, 0)), 9 * 3600);
    assert_eq!(sh.offset_secs_at_utc(ymd_hms(2024, 7, 15, 12, 0, 0)), 8 * 3600);

    // TZ-2: Spring-forward gap clamping to exact transition instant (MySQL semantics)
    // America/New_York 2024-03-10 jumps 02:00 EST -> 03:00 EDT at 07:00:00 UTC.
    let gap_local = ymd_hms(2024, 3, 10, 2, 30, 0);
    let expected_trans = ymd_hms(2024, 3, 10, 7, 0, 0);
    assert_eq!(local_to_utc_micros(gap_local, &ny), expected_trans);
    assert_eq!(ny.format_utc_micros(expected_trans, Some(0)).as_deref(), Some("2024-03-10 03:00:00"));
    // Fall-back ambiguous time picks earliest occurrence (EDT, -04:00)
    let ambig_local = ymd_hms(2024, 11, 3, 1, 30, 0);
    assert_eq!(local_to_utc_micros(ambig_local, &ny), ymd_hms(2024, 11, 3, 5, 30, 0));

    // TZ-2/TZ-3: Never silently fall back to 0 on invalid zone names; serde rejects invalid IANA
    assert!(serde_json::from_str::<TimeZoneSpec>(r#"{"Iana":"Mars/Olympus_Mons"}"#).is_err());
    let bogus = TimeZoneSpec::Iana("Mars/Olympus_Mons".into());
    assert!(matches!(bogus.try_offset_secs_at_utc(0), Err(DbError::UnknownTimeZone(_))));
    assert!(matches!(bogus.try_local_to_utc_micros(0), Err(DbError::UnknownTimeZone(_))));
    // System variant roundtrips cleanly through serde
    let sys_rt: TimeZoneSpec = serde_json::from_str(&serde_json::to_string(&TimeZoneSpec::System).unwrap()).unwrap();
    assert_eq!(sys_rt, TimeZoneSpec::System);
}

#[test]
fn wave_a_real_uca900_latin1_gbk_general_and_utf8mb3_collations() {
    use simpledb_common::Collation;
    use std::cmp::Ordering;

    let ai_ci = Collation::Utf8mb4GeneralCi; // utf8mb4_0900_ai_ci
    let as_ci = Collation::Utf8mb40900AsCi;
    let as_cs = Collation::Utf8mb40900AsCs;
    let uca4 = Collation::Utf8mb4UnicodeCi;
    let gen_ci = Collation::MysqlGeneralCi;
    let gbk = Collation::GbkChineseCi;
    let l1_swe = Collation::Latin1SwedishCi;
    let l1_gen = Collation::Latin1GeneralCi;
    let l1_cs = Collation::Latin1GeneralCs;

    // COL-1: UCA 9.0.0 ASCII punctuation sorts BEFORE digits and letters (`{` < `0` < `a` < `z`)
    for punct in ["[", "_", "{", "|", "}", "~"] {
        assert_eq!(ai_ci.cmp_str(punct, "0"), Ordering::Less, "{punct} must sort before '0' in 0900_ai_ci");
        assert_eq!(ai_ci.cmp_str(punct, "a"), Ordering::Less, "{punct} must sort before 'a' in 0900_ai_ci");
        assert_eq!(ai_ci.cmp_str(punct, "z"), Ordering::Less, "{punct} must sort before 'z' in 0900_ai_ci");
        assert_eq!(as_ci.cmp_str(punct, "z"), Ordering::Less);
        assert_eq!(as_cs.cmp_str(punct, "z"), Ordering::Less);
    }
    assert_eq!(ai_ci.cmp_str("0", "9"), Ordering::Less);
    assert_eq!(ai_ci.cmp_str("9", "a"), Ordering::Less);
    assert_eq!(ai_ci.cmp_str("a", "z"), Ordering::Less);

    // COL-1: Kana primary equivalence, compatibility decompositions, and non-BMP chars
    assert_eq!(ai_ci.cmp_str("あ", "ア"), Ordering::Equal, "Hiragana/Katakana primary equivalence");
    assert_eq!(as_cs.cmp_str("あ", "ア"), Ordering::Less, "Hiragana < Katakana at L3");
    assert_eq!(ai_ci.cmp_str("™", "TM"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("²", "2"), Ordering::Equal);
    assert_eq!(ai_ci.cmp_str("𝐀", "a"), Ordering::Equal, "non-BMP mathematical bold A == a");
    assert_eq!(ai_ci.cmp_str("😀", "😁"), Ordering::Less, "non-BMP emojis distinct in UCA 9.0.0");

    // COL-2: Real NFD/NFC canonical equivalence, acute < grave, sharp-s, and proper L3 weights
    assert_eq!(ai_ci.cmp_str("é", "e\u{0301}"), Ordering::Equal);
    assert_eq!(as_ci.cmp_str("é", "e\u{0301}"), Ordering::Equal);
    assert_eq!(as_cs.cmp_str("é", "e\u{0301}"), Ordering::Equal);
    assert_eq!(as_ci.cmp_str("á", "à"), Ordering::Less, "acute (0x0024) < grave (0x0025)");
    assert_eq!(as_cs.cmp_str("á", "à"), Ordering::Less);
    assert_eq!(ai_ci.cmp_str("ß", "ss"), Ordering::Equal);
    assert_eq!(as_ci.cmp_str("ß", "ẞ"), Ordering::Equal, "ß == ẞ in 0900_as_ci");
    assert_eq!(as_ci.cmp_str("ss", "ß"), Ordering::Less, "CLDR 30.0.3/MySQL 8.4 secondary variant 0x0110");
    assert_eq!(as_cs.cmp_str("ß", "ẞ"), Ordering::Less);
    // Proper L3 case weights on Turkish dotted capital I (`İ`) and titlecase `ǅ`
    assert_eq!(as_ci.cmp_str("İ", "i\u{0307}"), Ordering::Equal);
    assert_eq!(as_cs.cmp_str("i\u{0307}", "İ"), Ordering::Less);
    assert_eq!(as_cs.cmp_str("ǆ", "ǅ"), Ordering::Less);
    assert_eq!(as_cs.cmp_str("ǅ", "Ǆ"), Ordering::Less);

    // COL-3: UCA 4.0.0 (`utf8mb4_unicode_ci`) PAD SPACE + non-BMP folds to U+FFFD
    assert!(uca4.pad_space());
    assert_eq!(uca4.cmp_str("a", "a "), Ordering::Equal);
    assert_eq!(uca4.cmp_str("😀", "😁"), Ordering::Equal, "UCA 4.0.0 folds all non-BMP to 0xFFFD");

    // COL-3: Single source of truth in simpledb-common for `utf8mb4_general_ci` and `gbk_chinese_ci`
    assert_ne!(gen_ci.cmp_str("ß", "ss"), Ordering::Equal);
    assert_eq!(gen_ci.cmp_str("ß", "s"), Ordering::Equal);
    assert_ne!(gen_ci.cmp_str("æ", "ae"), Ordering::Equal);
    assert_eq!(gen_ci.cmp_str("cafe", "café"), Ordering::Equal);
    // GBK pinyin order: `北` (bei) < `一` (yi), whereas Unicode U+4E00 ('一') < U+5317 ('北')
    assert_eq!(gbk.cmp_str("北", "一"), Ordering::Less);
    assert_eq!(gbk.cmp_str("啊", "波"), Ordering::Less);

    // COL-3: Exact MySQL 8.4 256-byte `latin1_swedish_ci`, `latin1_general_ci`, `latin1_general_cs`
    assert_eq!(l1_swe.cmp_str("z", "å"), Ordering::Less, "Swedish: z < å");
    assert_eq!(l1_swe.cmp_str("å", "ä"), Ordering::Less, "Swedish: å < ä");
    assert_eq!(l1_swe.cmp_str("ä", "ö"), Ordering::Less, "Swedish: ä < ö");
    assert_eq!(l1_swe.cmp_str("ä", "æ"), Ordering::Equal, "Swedish: ä == æ");
    assert_eq!(l1_swe.cmp_str("ü", "y"), Ordering::Equal, "Swedish: ü == y");
    assert_ne!(l1_swe.cmp_str("ß", "ss"), Ordering::Equal, "MySQL 8.4 sort_order_latin1[0xDF] == 0xDF");
    assert_eq!(l1_swe.cmp_str("a", "a "), Ordering::Equal);

    assert_ne!(l1_gen.cmp_str("ß", "ss"), Ordering::Equal);
    assert_ne!(l1_gen.cmp_str("ß", "s"), Ordering::Equal);
    assert_ne!(l1_gen.cmp_str("æ", "ae"), Ordering::Equal);
    assert_eq!(l1_gen.cmp_str("a", "ä"), Ordering::Less);
    assert_eq!(l1_gen.cmp_str("ä", "b"), Ordering::Less);
    assert_eq!(l1_gen.cmp_str("s", "ß"), Ordering::Less);
    assert_eq!(l1_gen.cmp_str("ß", "t"), Ordering::Less);
    assert_eq!(l1_cs.cmp_str("A", "a"), Ordering::Less);

    // TYPE-5: Distinct utf8mb3 vs utf8mb4 metadata
    let u3 = Collation::default_for_charset("utf8mb3").unwrap();
    let u4 = Collation::try_from_name("utf8mb4_general_ci").unwrap();
    assert_eq!((u3.id(), u3.charset(), u3.sql_name()), (33, "utf8mb3", "utf8mb3_general_ci"));
    assert_eq!((u4.id(), u4.charset(), u4.sql_name()), (45, "utf8mb4", "utf8mb4_general_ci"));
    assert_eq!(Collation::from_id(33), Some(Collation::Utf8mb3GeneralCi));
    assert_eq!(Collation::from_id(45), Some(Collation::MysqlGeneralCi));
    assert_eq!(Collation::from_id(83), Some(Collation::Utf8mb3Bin));
    assert_eq!(Collation::from_id(46), Some(Collation::MysqlBin));

    // Order isomorphism invariant: `cmp_str` MUST match `normalize_str` & `sort_key` across all collations
    let sample_strs = ["", " ", "{", "_", "0", "a", "A", "e", "E", "é", "e\u{0301}", "á", "à", "z", "å", "ä", "ö", "ß", "ss", "あ", "ア", "😀", "😁"];
    for col in [ai_ci, as_ci, as_cs, uca4, gen_ci, gbk, l1_swe, l1_gen, l1_cs, Collation::Utf8mb3GeneralCi, Collation::Utf8mb4Bin, Collation::AsciiGeneralCi] {
        for &a in &sample_strs {
            for &b in &sample_strs {
                let cmp = col.cmp_str(a, b);
                let norm_cmp = col.normalize_str(a).cmp_total(&col.normalize_str(b));
                let key_cmp = col.sort_key(a).cmp(&col.sort_key(b));
                assert_eq!(cmp, norm_cmp, "normalize_str mismatch for {col:?}: {a:?} vs {b:?}");
                assert_eq!(cmp, key_cmp, "sort_key mismatch for {col:?}: {a:?} vs {b:?}");
            }
        }
    }
}

#[test]
fn wave_a_types_coercion_json_range_sdb3_sdm2_and_structured_errors() {
    use simpledb_common::types::{parse_time_str_us, parse_timestamp_str, parse_timestamp_str_fsp};
    use simpledb_common::{
        ColumnFlags, ColumnMeta, DataType, DbError, ERROR_KIND_GENERATION_MISMATCH, SqlWarning,
        mysql_str_to_f64,
    };

    // TYPE-1: mysql_str_to_f64 clamps overflow to ±f64::MAX (never Infinity)
    let pos_ov = mysql_str_to_f64("1e500");
    let neg_ov = mysql_str_to_f64("-1e500");
    assert!(pos_ov.is_finite() && pos_ov == f64::MAX);
    assert!(neg_ov.is_finite() && neg_ov == -f64::MAX);

    // TYPE-2: TIME leading +, compact colon-less, DATETIME extraction, and UInt64/Decimal/Float64 casts
    assert_eq!(parse_time_str_us("+12:30:00").unwrap(), (12 * 3600 + 30 * 60) * 1_000_000);
    assert_eq!(
        Datum::String("111213".into()).cast_to(&DataType::Time).unwrap(),
        Datum::Time((11 * 3600 + 12 * 60 + 13) * 1_000_000)
    );
    assert_eq!(
        Datum::String("59".into()).cast_to(&DataType::Time).unwrap(),
        Datum::Time(59 * 1_000_000)
    );
    assert_eq!(
        Datum::String("-111213".into()).cast_to(&DataType::Time).unwrap(),
        Datum::Time(-((11 * 3600 + 12 * 60 + 13) * 1_000_000))
    );
    assert_eq!(
        Datum::String("2024-01-15 12:34:56".into()).cast_to(&DataType::Time).unwrap(),
        Datum::Time((12 * 3600 + 34 * 60 + 56) * 1_000_000)
    );
    assert_eq!(
        Datum::UInt64(123045).cast_to(&DataType::Time).unwrap(),
        Datum::Time((12 * 3600 + 30 * 60 + 45) * 1_000_000)
    );
    assert_eq!(
        Datum::Decimal(Decimal::from_str("123045.5").unwrap()).cast_to(&DataType::TimeFsp(3)).unwrap(),
        Datum::Time((12 * 3600 + 30 * 60 + 45) * 1_000_000 + 500_000)
    );
    assert_eq!(
        Datum::Float64(123045.5).cast_to(&DataType::TimeFsp(3)).unwrap(),
        Datum::Time((12 * 3600 + 30 * 60 + 45) * 1_000_000 + 500_000)
    );

    // TYPE-3: Relaxed delimiters & 8/14-digit compact timestamps + 1000..=9999 year bounds
    let ref_ts = parse_timestamp_str("2024-01-15 12:34:56").unwrap();
    assert_eq!(parse_timestamp_str("2024/01/15 12:34:56").unwrap(), ref_ts);
    assert_eq!(parse_timestamp_str("2024.01.15 12:34:56").unwrap(), ref_ts);
    assert_eq!(parse_timestamp_str("20240115123456").unwrap(), ref_ts);
    assert_eq!(parse_timestamp_str("20240115").unwrap(), parse_timestamp_str("2024-01-15 00:00:00").unwrap());
    assert!(matches!(parse_timestamp_str("0500-01-01 00:00:00"), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(parse_timestamp_str_fsp("9999-12-31 23:59:59.9", 0, false), Err(DbError::DataOutOfRange(_))));

    // TYPE-4: Float f32 range & rounding, Bit(m) validation, Date/Timestamp -> Year, Boolean coercion
    assert!(matches!(Datum::Float64(1e100).cast_to(&DataType::Float), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(Datum::Float64(-4e38).cast_to(&DataType::Float), Err(DbError::DataOutOfRange(_))));
    assert_eq!(Datum::Float64(0.1).cast_to(&DataType::Float).unwrap(), Datum::Float64(f64::from(0.1_f32)));
    assert!(matches!(Datum::Int64(1).cast_to(&DataType::Bit(0)), Err(DbError::DataOutOfRange(_))));
    assert!(matches!(Datum::Int64(1).cast_to(&DataType::Bit(65)), Err(DbError::DataOutOfRange(_))));
    assert_eq!(Datum::String("ab".into()).cast_to(&DataType::Bit(16)).unwrap(), Datum::UInt64(0x6162));
    assert_eq!(Datum::String("10".into()).cast_to(&DataType::Bit(16)).unwrap(), Datum::UInt64(0x3130));
    let d_2024 = Datum::String("2024-05-01".into()).cast_to(&DataType::Date).unwrap();
    assert_eq!(d_2024.cast_to(&DataType::Year).unwrap(), Datum::Int64(2024));
    assert_eq!(Datum::Timestamp(ref_ts).cast_to(&DataType::Year).unwrap(), Datum::Int64(2024));
    assert_eq!(Datum::String("2".into()).cast_to(&DataType::Boolean).unwrap(), Datum::Bool(true));
    assert_eq!(Datum::String("-1".into()).cast_to(&DataType::Boolean).unwrap(), Datum::Bool(true));
    assert_eq!(Datum::String("0.0".into()).cast_to(&DataType::Boolean).unwrap(), Datum::Bool(false));
    assert!(matches!(Datum::String("notabool".into()).cast_to(&DataType::Boolean), Err(DbError::TypeError(_))));

    // JSONB-1: MySQL JSON array range slicing `$[m to n]` & `$[m to last]`
    let arr_doc = Jsonb::from_json_str("[10, 20, 30, 40, 50]").unwrap();
    assert_eq!(
        arr_doc.as_ref().extract_path(&JsonPath::parse("$[0 to 2]").unwrap()).unwrap().as_ref().to_json_string(),
        "[10,20,30]"
    );
    assert_eq!(
        arr_doc.as_ref().extract_path(&JsonPath::parse("$[2 to last]").unwrap()).unwrap().as_ref().to_json_string(),
        "[30,40,50]"
    );
    assert_eq!(
        arr_doc.as_ref().extract_path(&JsonPath::parse("$[last - 3 to last - 1]").unwrap()).unwrap().as_ref().to_json_string(),
        "[20,30,40]"
    );
    assert_eq!(
        arr_doc.as_ref().extract_path(&JsonPath::parse("$[last - 10 to 1]").unwrap()).unwrap().as_ref().to_json_string(),
        "[10,20]"
    );
    assert!(JsonPath::parse("$[3 to 1]").is_err());
    assert!(JsonPath::parse("$[last - 1 to last - 3]").is_err());
    assert!(arr_doc.json_set(&JsonPath::parse("$[0 to 1]").unwrap(), &Jsonb::null()).is_err());

    // CODEC-1: Safe raw-cell ASCII ordering & StrIn sortedness guard
    assert_eq!(
        eval_raw_cell(
            cell_tags::STRING,
            b"{",
            &RawPredCond::StrCmp { op: RawCmpOp::Lt, val: "z".into(), ascii_ci: true, pad_space: false }
        ),
        RawMatch::NeedsFallback,
        "punctuation ordering under CI must fall back to exact UCA evaluator"
    );
    // Lowercase-sorted list >8 entries containing '_' must NOT falsely Reject '_' or 'a'
    let lower_vals: Vec<String> = ["_", "a", "b", "c", "d", "e", "f", "g", "h", "i"].into_iter().map(Into::into).collect();
    let cond = RawPredCond::StrIn { vals: lower_vals, ascii_ci: true, pad_space: false };
    assert_eq!(eval_raw_cell(cell_tags::STRING, b"_", &cond), RawMatch::ExactMatch);
    assert_eq!(eval_raw_cell(cell_tags::STRING, b"A", &cond), RawMatch::ExactMatch);
    assert_eq!(eval_raw_cell(cell_tags::STRING, b"z", &cond), RawMatch::Reject);

    // H10: SDB3 single-result and SDM2 multi-statement binary framing with >8 KiB warnings
    let cols = vec![ColumnMeta {
        name: "id".into(),
        data_type: "BIGINT".into(),
        table: Some("t".into()),
        org_table: Some("t".into()),
        org_name: Some("id".into()),
        flags: ColumnFlags::NOT_NULL | ColumnFlags::PRI_KEY,
        collation_id: 63,
    }];
    let rows = vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]];
    let many_warnings: Vec<SqlWarning> = (0..150)
        .map(|i| SqlWarning::warning(1265, format!("Data truncated for column 'payload' at row {i} with long detail")))
        .collect();
    let raw_warn_json_len = serde_json::to_string(&many_warnings).unwrap().len();
    assert!(raw_warn_json_len > 10_000, "test must exceed legacy 8 KiB HTTP header cap");

    let sdb3 = encode_binary_query_resp_v3(
        &cols,
        &rows,
        5,
        Some(99),
        1001,
        1002,
        Some("appdb"),
        Some(3),
        &many_warnings,
        true,
    )
    .unwrap();
    assert_eq!(&sdb3[..4], b"SDB3");
    let dec3 = decode_binary_query_resp_v3(&sdb3).unwrap();
    assert_eq!(dec3.columns, cols);
    assert_eq!(dec3.rows, rows);
    assert_eq!(dec3.rows_affected, 5);
    assert_eq!(dec3.last_insert_id, Some(99));
    assert_eq!(dec3.lsn, 1001);
    assert_eq!(dec3.commit_lsn, 1002);
    assert_eq!(dec3.new_database.as_deref(), Some("appdb"));
    assert_eq!(dec3.rows_changed, Some(3));
    assert_eq!(dec3.warnings, many_warnings);
    assert!(dec3.tx_committed_implicitly);

    let sdm2 = encode_binary_multi_resp_v2(
        &[
            BinaryMultiSubResp {
                columns: &[],
                rows: &[],
                rows_affected: 4,
                last_insert_id: None,
                lsn: 2001,
                commit_lsn: 2001,
                new_database: None,
                rows_changed: Some(0),
                warnings: &many_warnings[..2],
                tx_committed_implicitly: false,
            },
            BinaryMultiSubResp {
                columns: &cols,
                rows: &rows,
                rows_affected: 0,
                last_insert_id: None,
                lsn: 2002,
                commit_lsn: 2002,
                new_database: None,
                rows_changed: None,
                warnings: &[],
                tx_committed_implicitly: true,
            },
        ],
        2002,
        2002,
    )
    .unwrap();
    assert_eq!(&sdm2[..4], b"SDM2");
    let dec_m = decode_binary_multi_resp_v2(&sdm2).unwrap();
    assert_eq!(dec_m.results.len(), 2);
    assert_eq!(dec_m.results[0].rows_affected, 4);
    assert_eq!(dec_m.results[0].rows_changed, Some(0));
    assert_eq!(dec_m.results[0].warnings, many_warnings[..2]);
    assert!(!dec_m.results[0].tx_committed_implicitly);
    assert_eq!(dec_m.results[1].rows, rows);
    assert!(dec_m.results[1].tx_committed_implicitly);

    // H12: Structured DbError variants, error_kind() tags, and <= 48B size invariant
    assert!(std::mem::size_of::<DbError>() <= 48, "DbError size = {}", std::mem::size_of::<DbError>());
    let se = DbError::SessionExpired("sid-1".into());
    assert_eq!((se.error_kind(), se.mysql_errno(), se.http_status()), ("session_expired", 1054, 410));
    let nd = DbError::NodeDraining("shutting down".into());
    assert_eq!((nd.error_kind(), nd.mysql_errno(), nd.sql_state(), nd.http_status(), nd.is_retryable()), ("node_draining", 1205, "HY000", 503, true));
    let ut = DbError::UnknownThreadId(42);
    assert_eq!((ut.error_kind(), ut.mysql_errno(), ut.sql_state()), ("unknown_thread_id", 1094, "HY000"));
    assert_eq!(DbError::LockWaitTimeout.error_kind(), "lock_wait_timeout");
    assert_eq!(DbError::ReplicaStale { local_lsn: 1, required_lsn: 2 }.error_kind(), "replica_stale");
    assert_eq!(DbError::StalePartitionEpoch { table_id: 1, expected_epoch: 1, actual_epoch: 2 }.error_kind(), "stale_partition_epoch");
    assert_eq!(DbError::TransactionAborted("aborted".into()).error_kind(), "transaction_aborted");
    assert_eq!(DbError::PayloadTooLarge("big".into()).error_kind(), "payload_too_large");
    assert_eq!(ERROR_KIND_GENERATION_MISMATCH, "generation_mismatch");
}

#[test]
fn sec_cd01_parse_time_zone_multibyte_utf8_no_panic() {
    use simpledb_common::{DbError, TimeZoneSpec, parse_time_zone};
    for bad in ["🔥", "é+01:00", "a中", "éé", "中+08:00", "🔥🔥"] {
        assert!(
            matches!(parse_time_zone(bad), Err(DbError::UnknownTimeZone(_))),
            "expected UnknownTimeZone for {bad:?}"
        );
    }
    assert_eq!(parse_time_zone("UTC+8").unwrap(), TimeZoneSpec::FixedOffset(8 * 3600));
    assert_eq!(parse_time_zone("gmt-05:30").unwrap(), TimeZoneSpec::FixedOffset(-(5 * 3600 + 1800)));
}

#[test]
fn sec_cd02_cast_binary_enforces_max_255_bound() {
    use simpledb_common::{DataType, DbError};
    let ok = Datum::String("ab".into()).cast_to(&DataType::Binary(255)).unwrap();
    assert!(matches!(ok, Datum::Bytes(ref b) if b.len() == 255 && &b[..2] == b"ab" && b[2..].iter().all(|&x| x == 0)));
    for bad_n in [256u32, 65_536, u32::MAX] {
        let res = Datum::String("a".into()).cast_to(&DataType::Binary(bad_n));
        assert!(
            matches!(res, Err(DbError::DataOutOfRange(_))),
            "expected DataOutOfRange for BINARY({bad_n}), got {res:?}"
        );
    }
}

#[test]
fn sec_f01_decode_cells_rejects_huge_wide_decimal() {
    use simpledb_common::DbError;
    let build_wide_cell = |s: &str| -> Bytes {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&1u16.to_le_bytes()); // 1 cell
        buf.extend_from_slice(&[13u8]); // CELL_WIDE_DECIMAL
        buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
        buf.extend_from_slice(s.as_bytes());
        buf.freeze()
    };
    // Valid 65-digit DECIMAL(65,30) round-trips cleanly.
    let ok_s = format!("{}.{}", "9".repeat(35), "1".repeat(30));
    let vals = decode_row_cells_bytes(&build_wide_cell(&ok_s)).unwrap();
    assert_eq!(vals.len(), 1);
    assert!(matches!(vals[0], StoredCell::Inline(Datum::WideDecimal(_))));

    // 66 digits (> MySQL DECIMAL(65,30) max) rejected BEFORE BigDecimal::from_str.
    let too_many_digits = "9".repeat(66);
    assert!(matches!(
        decode_row_cells_bytes(&build_wide_cell(&too_many_digits)),
        Err(DbError::Corruption(_))
    ));

    // > 512 bytes (multi-megabyte CPU DoS payload) rejected immediately.
    let huge = "9".repeat(100_000);
    assert!(matches!(
        decode_row_cells_bytes(&build_wide_cell(&huge)),
        Err(DbError::Corruption(_))
    ));

    // Leading-zero padded > 512 bytes also rejected.
    let padded_huge = format!("0.{}1", "0".repeat(600));
    assert!(matches!(
        decode_row_cells_bytes(&build_wide_cell(&padded_huge)),
        Err(DbError::Corruption(_))
    ));
}
