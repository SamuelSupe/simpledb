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
    assert_eq!(Collation::try_from_name("utf8_general_ci").unwrap(), Collation::MysqlGeneralCi);
    assert_eq!(Collation::try_from_name("utf8mb3_unicode_ci").unwrap(), Collation::Utf8mb4UnicodeCi);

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
    assert_eq!(parse_time_zone("SYSTEM").unwrap(), TimeZoneSpec::Utc);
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
