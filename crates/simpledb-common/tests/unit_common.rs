use std::str::FromStr;

use bytes::{Bytes, BytesMut};
use rust_decimal::Decimal;
use simpledb_common::codec::*;
use simpledb_common::jsonb::{CanonicalJsonVal, JsonPath, Jsonb};
use simpledb_common::Datum;

fn enc(d: &Datum) -> Bytes { let mut b = BytesMut::new(); encode_datum_memcomparable(d, &mut b); b.freeze() }

#[test]
fn memcomparable_ordering_invariants() {
    for w in [i64::MIN, -1000, -1, 0, 1, 42, 1000, i64::MAX].map(|v| enc(&Datum::Int64(v))).windows(2) { assert!(w[0] < w[1]); }
    for w in [f64::NEG_INFINITY, -1e10, -1.5, -0.001, 0.0, 0.001, 1.5, 1e10, f64::INFINITY].map(|v| enc(&Datum::Float64(v))).windows(2) { assert!(w[0] < w[1]); }
    let strs = ["", "\0", "\0\0", "a", "a\0", "ab", "abc", "abcdefgh", "abcdefghi", "b"];
    let es: Vec<_> = strs.iter().map(|s| enc(&Datum::String((*s).into()))).collect();
    for w in es.windows(2) { assert!(w[0] < w[1]); }
    for (&o, e) in strs.iter().zip(&es) { let (d, r) = decode_datum_memcomparable(e).unwrap(); assert!(r.is_empty() && d == Datum::String(o.into())); }
    let decs = ["-1000.5", "-10", "-1.23", "-1.2", "-0.05", "0", "0.05", "0.1", "1.2", "1.23", "1.5", "10", "1000.5"];
    let ed: Vec<_> = decs.iter().map(|s| enc(&Datum::Decimal(Decimal::from_str(s).unwrap()))).collect();
    for w in ed.windows(2) { assert!(w[0] < w[1]); }
    for (&o, e) in decs.iter().zip(&ed) { let (d, r) = decode_datum_memcomparable(e).unwrap(); assert!(r.is_empty() && d == Datum::Decimal(Decimal::from_str(o).unwrap())); }
}

#[test]
fn canonical_json_number_unifies_int_and_float() {
    let encs: Vec<_> = [-10.0, 0.0, 99.5, 100.0, 100.5].map(|v| { let mut b = BytesMut::new(); encode_canonical_json_val(&CanonicalJsonVal::number(v), &mut b); b.freeze() }).into();
    for w in encs.windows(2) { assert!(w[0] < w[1]); }
    let (mut b1, mut b2) = (BytesMut::new(), BytesMut::new());
    encode_canonical_json_val(&CanonicalJsonVal::from_jsonb_ref(&Jsonb::from_json_str("100").unwrap().as_ref()).unwrap(), &mut b1);
    encode_canonical_json_val(&CanonicalJsonVal::from_jsonb_ref(&Jsonb::from_json_str("100.0").unwrap().as_ref()).unwrap(), &mut b2);
    assert_eq!(b1, b2);
}

#[test]
fn mvcc_key_sorts_newest_version_first() {
    assert!(InternalKey::new(b"user:1", 20) < InternalKey::new(b"user:1", 10));
    assert_eq!(decode_mvcc_key(InternalKey::new(b"user:1", 20).as_bytes()).unwrap(), (b"user:1".as_slice(), 20));
    assert!(InternalKey::new(b"t", 5) < InternalKey::new(b"t2", 6));
}

#[test]
fn tenant_hard_prefix_boundaries() {
    let (p1, e1) = (tenant_key_prefix(1), tenant_key_end(1));
    let (k1, k2) = (encode_row_key(1, 10, &[Datum::Int64(1)]), encode_row_key(2, 10, &[Datum::Int64(1)]));
    assert!(k1 >= p1 && k1 < e1 && k2 >= e1 && extract_tenant_id(&k1) == Some(1) && extract_tenant_id(&k2) == Some(2));
    assert!(tenant_key_prefix(u64::MAX) < tenant_key_end(u64::MAX));
}

#[test]
fn jsonb_binary_search_and_nested_extract() {
    let doc = Jsonb::from_json_str(r#"{"zebra":1,"user":{"name":"Alice","age":30,"tags":["rust","db","s3"]},"active":true}"#).unwrap();
    let r = doc.as_ref();
    assert_eq!((r.get_field("active").unwrap().as_bool(), r.get_field("zebra").unwrap().as_i64(), r.get_field("missing").is_none()), (Some(true), Some(1), true));
    assert_eq!(r.get_by_simple_path(&JsonPath::parse("$.user.name").unwrap()).unwrap().unquote(), "Alice");
    assert_eq!(r.get_by_simple_path(&JsonPath::parse("$.user.tags[1]").unwrap()).unwrap().unquote(), "db");
    assert_eq!(r.extract_path(&JsonPath::parse("$.user.tags[*]").unwrap()).unwrap().as_ref().to_json_string(), r#"["rust","db","s3"]"#);
}

#[test]
fn jsonb_modify_and_diff_leaves() {
    let old = Jsonb::from_json_str(r#"{"tier":"free","score":100,"tags":["a","b"],"nested":{"x":1}}"#).unwrap();
    let p_tier = JsonPath::parse("$.tier").unwrap();
    let updated = old.json_set(&p_tier, &Jsonb::from_json_str(r#""vip""#).unwrap()).unwrap();
    assert_eq!(Jsonb::diff_leaves(&old, &updated, 8, &[]), (vec![("$.tier".into(), CanonicalJsonVal::String("free".into()))], vec![("$.tier".into(), CanonicalJsonVal::String("vip".into()))]));
    let p_new = JsonPath::parse("$.nested.y").unwrap();
    let ins = updated.json_insert(&p_new, &Jsonb::from_json_str("42").unwrap()).unwrap().json_insert(&p_new, &Jsonb::from_json_str("999").unwrap()).unwrap();
    assert_eq!(ins.as_ref().get_by_simple_path(&p_new).unwrap().as_i64(), Some(42));
    let rep = ins.json_replace(&p_new, &Jsonb::from_json_str("77").unwrap()).unwrap();
    assert_eq!(rep.as_ref().get_by_simple_path(&p_new).unwrap().as_i64(), Some(77));
    let rem = rep.json_remove(&JsonPath::parse("$.tags[0]").unwrap()).unwrap().json_remove(&p_new).unwrap();
    assert_eq!((rem.as_ref().get_by_simple_path(&JsonPath::parse("$.tags[0]").unwrap()).unwrap().unquote(), rem.as_ref().get_by_simple_path(&p_new).is_none()), ("b".into(), true));
}

#[test]
fn jsonb_contains_and_merge_patch() {
    let a = Jsonb::from_json_str(r#"{"a":1,"b":{"c":"x","d":2},"tags":["rust","oltp"]}"#).unwrap();
    assert!(a.as_ref().contains(&Jsonb::from_json_str(r#"{"b":{"c":"x"}}"#).unwrap().as_ref()));
    let m = a.json_merge_patch(&Jsonb::from_json_str(r#"{"b":{"d":null,"e":99}}"#).unwrap());
    assert!(m.as_ref().get_by_simple_path(&JsonPath::parse("$.b.d").unwrap()).is_none());
    assert_eq!(m.as_ref().get_by_simple_path(&JsonPath::parse("$.b.e").unwrap()).unwrap().as_i64(), Some(99));
}
