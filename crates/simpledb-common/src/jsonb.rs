use crate::error::{DbError, DbResult};
use crate::fnv1a_64;
use crate::types::{CanonicalNum, Datum};
use bytes::{BufMut, Bytes, BytesMut};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
const_u8! { pub(crate) TAG_NULL = 0, TAG_FALSE = 1, TAG_TRUE = 2, TAG_INT32 = 3, TAG_INT64 = 4, TAG_FLOAT64 = 5, TAG_STRING = 6, TAG_ARRAY = 7, TAG_OBJECT = 8, TAG_UINT64 = 9 }
pub(crate) const MAX_JSONB_DEPTH: usize = 128;
const STATIC_TAGS: [u8; 3] = [TAG_NULL, TAG_FALSE, TAG_TRUE];
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Jsonb(Bytes);
#[derive(Debug, Clone, Copy)]
pub enum JsonbRef<'a> { InlineNull, InlineFalse, InlineTrue, InlineInt32(i32), Slice(&'a [u8]) }
#[derive(Debug, Clone, Copy)]
pub struct SemanticJsonbRef<'a>(pub JsonbRef<'a>);
impl_ord_by!(SemanticJsonbRef<'_>, |a, b| a.0.cmp_json(&b.0));
impl Hash for SemanticJsonbRef<'_> { fn hash<H: Hasher>(&self, s: &mut H) { self.0.hash_semantic(s); } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IndexBound {
    FromStart(usize),
    FromEnd(usize),
}
impl IndexBound {
    /// Resolve an inclusive MySQL JSON array range (`$[start to end]`) against an array of `len`.
    #[inline]
    pub fn resolve_range(start: Self, end: Self, len: usize) -> Option<std::ops::RangeInclusive<usize>> {
        if len == 0 {
            return None;
        }
        let last = (len as i128) - 1;
        let lo = match start {
            Self::FromStart(i) => i as i128,
            Self::FromEnd(off) => last - (off as i128),
        };
        let hi = match end {
            Self::FromStart(i) => i as i128,
            Self::FromEnd(off) => last - (off as i128),
        };
        if hi < 0 || lo > last || lo > hi {
            return None;
        }
        Some(lo.max(0) as usize..=hi.min(last) as usize)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PathSegment { Field(String), Index(usize), WildcardArray, WildcardObject, LastIndex(usize), DoubleStar, Range(IndexBound, IndexBound) }
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JsonPath { pub raw: String, pub segments: Vec<PathSegment>, pub has_wildcard: bool }
def_fns! {
    fn depth_err() -> DbError { DbError::InvalidJson("jsonb exceeds max depth".into()) }
    // BUG-50: parse 4 ASCII hex digits safely without slicing mid-UTF-8 char boundary.
    fn parse_hex4(b: &[u8], s: usize) -> Option<u16> { b.get(s..s + 4)?.iter().try_fold(0u16, |v, &c| Some((v << 4) | (c as char).to_digit(16)? as u16)) }
    #[inline] fn rd_u32(s: &[u8], off: usize) -> usize { u32::from_le_bytes(s[off..off + 4].try_into().unwrap()) as usize }
    #[inline] fn put_u32_at(o: &mut [u8], p: usize, v: u32) { o[p..p + 4].copy_from_slice(&v.to_le_bytes()); }
    fn object_key_at(s: &[u8], i: usize) -> &[u8] { let p = 9 + i * 8; let o = rd_u32(s, p); &s[o..o + rd_u32(s, p + 4)] }
    fn put_str(s: &str, out: &mut BytesMut) { out.put_u8(TAG_STRING); out.put_u32_le(s.len() as u32); out.put_slice(s.as_bytes()); }
    fn put_tag_or_inl(t: u8, out: &mut BytesMut, inl: bool) -> Option<(u8, Option<i32>)> { if inl { Some((t, None)) } else { out.put_u8(t); None } }
    fn put_num_or_inl(i: Option<i64>, u: Option<u64>, f: f64, out: &mut BytesMut, inl: bool) -> Option<(u8, Option<i32>)> { if let Some(n) = i { if let Ok(v) = i32::try_from(n) { if inl { return Some((TAG_INT32, Some(v))); } out.put_u8(TAG_INT32); out.put_i32_le(v); } else { out.put_u8(TAG_INT64); out.put_i64_le(n); } } else if let Some(uv) = u { out.put_u8(TAG_UINT64); out.put_u64_le(uv); } else { out.put_u8(TAG_FLOAT64); out.put_f64_le(f); } None }
    fn add_leaf(m: &mut LeafMap, p: &str, v: CanonicalJsonVal) { if let Some(s) = m.get_mut(p) { s.insert(v); } else { m.insert(p.to_owned(), HashSet::from([v])); } }
    fn decode_val_entry(p: &[u8], ep: usize) -> JsonbRef<'_> { let d = rd_u32(p, ep + 1); match p[ep] { TAG_NULL => JsonbRef::InlineNull, TAG_FALSE => JsonbRef::InlineFalse, TAG_TRUE => JsonbRef::InlineTrue, TAG_INT32 => JsonbRef::InlineInt32(d as i32), _ => JsonbRef::Slice(&p[d..]) } }
    fn node_len(s: &[u8]) -> usize { match s.first().copied() { Some(TAG_NULL | TAG_FALSE | TAG_TRUE) => 1, Some(TAG_INT32) => 5, Some(TAG_INT64 | TAG_FLOAT64 | TAG_UINT64) => 9, Some(TAG_STRING) => 5 + rd_u32(s, 1), Some(TAG_ARRAY | TAG_OBJECT) => rd_u32(s, 5), _ => s.len() } }
    fn put_raw_ref(r: JsonbRef<'_>, out: &mut BytesMut) { match r { JsonbRef::Slice(s) => out.put_slice(&s[..node_len(s)]), JsonbRef::InlineInt32(v) => { out.put_u8(TAG_INT32); out.put_i32_le(v); } _ => out.put_u8(r.tag()) } }
    fn put_ref_or_inline(r: JsonbRef<'_>, out: &mut BytesMut) -> Option<(u8, Option<i32>)> { match r.tag() { t @ (TAG_NULL | TAG_FALSE | TAG_TRUE) => Some((t, None)), TAG_INT32 => r.as_i64().map(|v| (TAG_INT32, Some(v as i32))), _ => { put_raw_ref(r, out); None } } }
    fn push_escaped_path_key(out: &mut String, k: &str) { out.push('.'); if !k.is_empty() && k.trim() == k && !k.bytes().any(|b| b".[]\"\\*".contains(&b) || b.is_ascii_control()) { return out.push_str(k); } out.push('"'); for ch in k.chars() { if let Some(p) = "\"\\\n\r\t".find(ch) { out.push('\\'); out.push(b"\"\\nrt"[p] as char); } else { out.push(ch); } } out.push('"'); }
    fn merge_patch_ref(target: JsonbRef<'_>, patch: JsonbRef<'_>, depth: usize) -> DbResult<Jsonb> { let cap = match (target, patch) { (JsonbRef::Slice(a), JsonbRef::Slice(b)) => node_len(a).saturating_add(node_len(b)), (JsonbRef::Slice(a), _) | (_, JsonbRef::Slice(a)) => node_len(a), _ => 16 }; let mut out = BytesMut::with_capacity(cap.min(1 << 20)); merge_patch_into(target, patch, depth, &mut out)?; Ok(Jsonb(out.freeze())) }
}
fn parse_quoted_key(s: &str, i: &mut usize) -> Result<String, &'static str> {
    let (b, mut k) = (s.as_bytes(), String::new()); *i += 1; while let Some(&c) = b.get(*i) {
        if c == b'"' { *i += 1; return Ok(k); }
        if c != b'\\' { let ch = s[*i..].chars().next().unwrap(); k.push(ch); *i += ch.len_utf8(); continue; }
        *i += 1;
        // BUG-50: strict JSON escapes + safe hex4 + UTF-16 surrogate pairs.
        let ch = match *b.get(*i).ok_or("unterminated escape in JSON path")? {
            b'u' => {
                let u1 = parse_hex4(b, *i + 1).ok_or("invalid \\uXXXX escape")?; *i += 5; let cp = if (0xD800..=0xDBFF).contains(&u1) {
                    ensure!(b.get(*i..*i + 2) == Some(b"\\u") => "unpaired high surrogate"); let u2 = parse_hex4(b, *i + 2)
                        .filter(|u| (0xDC00..=0xDFFF).contains(u)).ok_or("invalid low surrogate")?;
                    *i += 6; 0x10000 + ((u32::from(u1) - 0xD800) << 10) + (u32::from(u2) - 0xDC00)
                } else { u32::from(u1) }; char::from_u32(cp).ok_or("invalid \\uXXXX escape")?
            }
            e => {
                *i += 1; let p = b"nrtbf\"\\/".iter().position(|&x| x == e).ok_or("invalid escape sequence in JSON path")?;
                b"\n\r\t\x08\x0c\"\\/"[p] as char
            }
        }; k.push(ch);
    }
    Err("unclosed quoted key in JSON path")
}
/// Split a MySQL JSON array range expression `<lo> to <hi>` (case-insensitive `to` flanked by whitespace).
fn split_json_range_to(inn: &str) -> Option<(&str, &str)> {
    let b = inn.as_bytes();
    if b.len() < 4 {
        return None;
    }
    for j in 1..b.len().saturating_sub(2) {
        if b[j - 1].is_ascii_whitespace()
            && b[j].eq_ignore_ascii_case(&b't')
            && b[j + 1].eq_ignore_ascii_case(&b'o')
            && b[j + 2].is_ascii_whitespace()
        {
            return Some((&inn[..j], &inn[j + 2..]));
        }
    }
    None
}
impl JsonPath {
    def_fns! {
        pub fn normalized_inverted_path(&self) -> String { let mut out = String::from("$"); for seg in &self.segments { match seg { PathSegment::Field(k) => push_escaped_path_key(&mut out, k), PathSegment::Index(_) | PathSegment::WildcardArray | PathSegment::LastIndex(_) | PathSegment::Range(_, _) => out.push_str("[*]"), PathSegment::WildcardObject => out.push_str(".*"), PathSegment::DoubleStar => out.push_str("**") } } out }
    }
    pub fn parse(raw: &str) -> DbResult<Self> {
        const MAX_JSON_PATH_SEGMENTS: usize = 128;
        const MAX_JSON_PATH_DOUBLE_STARS: usize = 4;
        let (s, bad) = (raw.trim(), |m: &str| { DbError::InvalidJson(format!("{m}: {raw}")) });
        ensure!(s.starts_with('$') => bad("JSON path must start with '$'"));
        let (bytes, mut i, mut segments, mut has_wildcard, mut double_stars) = (s.as_bytes(), 1, Vec::new(), false, 0usize); while i < bytes.len() {
            let seg = match bytes[i] {
                b'.' => {
                    i += 1; match bytes.get(i).copied().ok_or_else(|| bad("trailing '.' in JSON path"))?
                    {
                        b'*' if bytes.get(i..i + 2) == Some(b"**") => {
                            i += 2;
                            ensure!(bytes.get(i).is_some_and(|&c| c == b'.' || c == b'[') => bad("'**' must be followed by '.' or '['"));
                            has_wildcard = true;
                            PathSegment::DoubleStar
                        }
                        b'*' => { (has_wildcard, i) = (true, i + 1); PathSegment::WildcardObject }
                        b'"' => PathSegment::Field(parse_quoted_key(s, &mut i).map_err(bad)?), _ => {
                            let end = i + s[i..].find(['.', '[', '*']).unwrap_or(s.len() - i); ensure!(end > i => bad("empty field segment in JSON path"));
                            let f = s[i..end].into(); i = end; PathSegment::Field(f)
                        }
                    }
                }
                b'*' if bytes.get(i..i + 2) == Some(b"**") => {
                    i += 2;
                    ensure!(bytes.get(i).is_some_and(|&c| c == b'.' || c == b'[') => bad("'**' must be followed by '.' or '['"));
                    has_wildcard = true;
                    PathSegment::DoubleStar
                }
                b'[' => {
                    let st = i + 1; let rel = s[st..].find(']').ok_or_else(|| bad("unclosed '[' in JSON path"))?;
                    let inn = s[st..st + rel].trim(); i = st + rel + 1;
                    let parse_bound = |tok: &str| -> DbResult<IndexBound> {
                        let t = tok.trim();
                        if t.eq_ignore_ascii_case("last") {
                            Ok(IndexBound::FromEnd(0))
                        } else if let Some(rest) = t.get(..4).filter(|p| p.eq_ignore_ascii_case("last")).and_then(|_| t.get(4..)) {
                            let rest = rest.trim_start();
                            let num = rest.strip_prefix('-').ok_or_else(|| bad(&format!("invalid array index '{inn}'")))?.trim();
                            let off: usize = num.parse().map_err(|_| bad(&format!("invalid array index '{inn}'")))?;
                            Ok(IndexBound::FromEnd(off))
                        } else {
                            let idx: usize = t.parse().map_err(|_| bad(&format!("invalid array index '{inn}'")))?;
                            Ok(IndexBound::FromStart(idx))
                        }
                    };
                    if inn == "*" {
                        has_wildcard = true; PathSegment::WildcardArray
                    } else if let Some((lhs, rhs)) = split_json_range_to(inn) {
                        let lo = parse_bound(lhs)?;
                        let hi = parse_bound(rhs)?;
                        match (lo, hi) {
                            (IndexBound::FromStart(a), IndexBound::FromStart(b)) if a > b => {
                                return Err(bad(&format!("invalid array range '{inn}' (start > end)")));
                            }
                            (IndexBound::FromEnd(a), IndexBound::FromEnd(b)) if a < b => {
                                return Err(bad(&format!("invalid array range '{inn}' (start > end)")));
                            }
                            _ => {}
                        }
                        has_wildcard = true;
                        PathSegment::Range(lo, hi)
                    } else {
                        match parse_bound(inn)? {
                            IndexBound::FromStart(idx) => PathSegment::Index(idx),
                            IndexBound::FromEnd(off) => PathSegment::LastIndex(off),
                        }
                    }
                }
                o => { return Err(bad(&format!("unexpected char '{}' in JSON path", o as char))); }
            };
            if seg == PathSegment::DoubleStar {
                if segments.last() == Some(&PathSegment::DoubleStar) {
                    continue;
                }
                double_stars += 1;
                ensure!(double_stars <= MAX_JSON_PATH_DOUBLE_STARS => DbError::QueryLimitExceeded(format!("JSON path exceeds maximum '**' wildcard count ({MAX_JSON_PATH_DOUBLE_STARS})")));
            }
            ensure!(segments.len() < MAX_JSON_PATH_SEGMENTS => DbError::QueryLimitExceeded(format!("JSON path exceeds maximum segment depth ({MAX_JSON_PATH_SEGMENTS})")));
            segments.push(seg);
        }
        Ok(Self { raw: s.into(), segments, has_wildcard })
    }
}
pub type JsonLeaf = (String, CanonicalJsonVal);
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CanonicalJsonVal { Null, Bool(bool), Number(CanonicalNum), String(String), Container }
impl CanonicalJsonVal {
    def_fns! {
        pub fn number(v: f64) -> Self { Self::Number(CanonicalNum::from_f64(v)) }
        pub fn from_i64(v: i64) -> Self { Self::Number(CanonicalNum::from_i64(v)) }
        pub fn from_datum(d: &Datum) -> Option<Self> { match d { Datum::Null => Some(Self::Null), Datum::Bool(b) => Some(Self::Bool(*b)), Datum::Int64(i) => Some(Self::from_i64(*i)), Datum::UInt64(u) => Some(Self::Number(CanonicalNum::from_decimal(rust_decimal::Decimal::from(*u)))), Datum::Float64(f) if f.is_finite() => Some(Self::number(*f)), Datum::Decimal(dec) => Some(Self::Number(CanonicalNum::from_decimal(*dec))), Datum::String(s) => Some(Self::String(s.clone())), Datum::Jsonb(j) => Self::from_jsonb_ref(&j.as_ref()), _ => None } }
        pub fn from_jsonb_ref(r: &JsonbRef<'_>) -> Option<Self> { match r.tag() { TAG_NULL => Some(Self::Null), TAG_FALSE | TAG_TRUE => Some(Self::Bool(r.tag() == TAG_TRUE)), TAG_INT32 | TAG_INT64 => Some(Self::from_i64(r.as_i64()?)), TAG_UINT64 => Some(Self::Number(r.as_canonical_num()?)), TAG_FLOAT64 => Some(Self::number(r.as_f64()?)), TAG_STRING => Some(Self::String(r.as_str()?.into())), _ => None } }
    }
}
macro_rules! def_jsonb_iter {
    ($name:ident, $item:ty, |$s:ident, $c:ident, $i:ident| $body:expr) => {
        #[derive(Clone, Copy)]
        pub struct $name<'a> { slice: &'a [u8], count: usize, idx: usize }
        impl<'a> Iterator for $name<'a> {
            type Item = $item;
            #[inline]
            fn next(&mut self) -> Option<Self::Item> {
                (self.idx < self.count).then(|| { let ($s, $c, $i) = (self.slice, self.count, self.idx); self.idx += 1; $body })
            }
            #[inline]
            fn size_hint(&self) -> (usize, Option<usize>) { let r = self.count - self.idx; (r, Some(r)) }
        }
        impl ExactSizeIterator for $name<'_> {}
    };
}
def_jsonb_iter!(JsonbObjectIter, (&'a str, JsonbRef<'a>), |s, c, i| (
    std::str::from_utf8(object_key_at(s, i)).unwrap_or(""), decode_val_entry(s, 9 + c * 8 + i * 5)
));
def_jsonb_iter!(JsonbArrayIter, JsonbRef<'a>, |s, _c, i| decode_val_entry(s, 9 + i * 5));
impl Jsonb {
    def_fns! {
        pub fn null() -> Self { Self(Bytes::from_static(&STATIC_TAGS[..1])) }
        #[inline] pub fn from_trusted_bytes(b: Bytes) -> Self { Self(b) }
        pub fn as_bytes(&self) -> &Bytes { &self.0 }
        pub fn len(&self) -> usize { self.0.len() }
        pub fn is_empty(&self) -> bool { self.0.is_empty() }
        #[inline] pub fn as_ref(&self) -> JsonbRef<'_> { JsonbRef::Slice(&self.0) }
        pub fn fingerprint(&self) -> u64 { fnv1a_64(&self.0) }
        pub fn from_bytes(b: Bytes) -> DbResult<Self> { (validate_node(&b, 0)? == b.len()).then_some(Self(b)).ok_or_else(|| DbError::Corruption("trailing bytes in jsonb payload".into())) }
        pub fn from_json_str(s: &str) -> DbResult<Self> { Self::try_from_serde_value(&serde_json::from_str(s).map_err(|e| DbError::InvalidJson(e.to_string()))?) }
        pub fn try_from_serde_value(v: &serde_json::Value) -> DbResult<Self> { Self::from_serde(v, Some(MAX_JSONB_DEPTH)) }
        pub fn from_serde_value(v: &serde_json::Value) -> Self { Self::from_serde(v, None).unwrap() }
        fn from_serde(v: &serde_json::Value, d: Option<usize>) -> DbResult<Self> { let mut b = BytesMut::new(); encode_serde_value(v, &mut b, 0, d, false)?; Ok(Self(b.freeze())) }
        pub fn extract_leaves(&self, max_d: usize, excl: &[String]) -> BTreeSet<JsonLeaf> { let (mut out, mut p) = (BTreeSet::new(), String::from("$")); emit_leaves(self.as_ref(), &mut p, 0, (max_d, excl), &mut out); out }
        pub fn diff_leaves(old: &Jsonb, new: &Jsonb, max_d: usize, excl: &[String]) -> (Vec<JsonLeaf>, Vec<JsonLeaf>) { if old.0 == new.0 { return (Vec::new(), Vec::new()); } let (mut del, mut ins, mut p) = (Vec::new(), Vec::new(), String::from("$")); diff_leaves_rec(old.as_ref(), new.as_ref(), &mut p, 0, (max_d, excl), &mut del, &mut ins); del.sort(); ins.sort(); (del, ins) }
        fn apply_mod(&self, p: &JsonPath, v: Option<&Jsonb>, mode: Mode) -> DbResult<Jsonb> { ensure!(!p.has_wildcard => DbError::InvalidJson(format!("wildcards disallowed: {}", p.raw))); let Some(out) = modify_jsonb(self.as_ref(), &p.segments, v.map(Jsonb::as_ref), mode) else { return Ok(self.clone()); }; ensure!(out.as_ref().json_depth() <= MAX_JSONB_DEPTH + 1 => depth_err()); Ok(out) }
        pub fn json_set(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, Some(v), Mode::Set) }
        pub fn json_insert(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, Some(v), Mode::Insert) }
        pub fn json_replace(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, Some(v), Mode::Replace) }
        pub fn json_array_append(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, Some(v), Mode::ArrayAppend) }
        pub fn json_remove(&self, p: &JsonPath) -> DbResult<Jsonb> { ensure!(!p.segments.is_empty() => DbError::InvalidJson("cannot remove root path '$'".into())); self.apply_mod(p, None, Mode::Remove) }
        pub fn json_merge_patch(&self, patch: &Jsonb) -> Jsonb { self.try_json_merge_patch(patch).unwrap_or_else(|_| self.clone()) }
        pub fn try_json_merge_patch(&self, patch: &Jsonb) -> DbResult<Jsonb> { merge_patch_ref(self.as_ref(), patch.as_ref(), 0) }
    }
}
impl Serialize for Jsonb { fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> { self.as_ref().serialize(s) } }
impl<'de> Deserialize<'de> for Jsonb {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Jsonb::try_from_serde_value(&serde_json::Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}
impl<'a> JsonbRef<'a> {
    def_fns! {
        #[inline] fn slice(&self, tag: u8, min: usize) -> Option<&'a [u8]> { match self { Self::Slice(s) if s.first() == Some(&tag) && s.len() >= min => Some(*s), _ => None } }
        #[inline] fn container(&self, exp: u8) -> Option<(&'a [u8], usize)> { self.slice(exp, 9).map(|s| (s, rd_u32(s, 1))) }
        #[inline] pub fn tag(&self) -> u8 { match self { Self::InlineNull => TAG_NULL, Self::InlineFalse => TAG_FALSE, Self::InlineTrue => TAG_TRUE, Self::InlineInt32(_) => TAG_INT32, Self::Slice(s) => s.first().copied().unwrap_or(TAG_NULL) } }
        pub fn json_type(&self) -> &'static str { ["NULL", "BOOLEAN", "BOOLEAN", "INTEGER", "INTEGER", "DOUBLE", "STRING", "ARRAY", "OBJECT", "UNSIGNED INTEGER"].get(self.tag() as usize).copied().unwrap_or("NULL") }
        #[inline] pub fn as_bool(&self) -> Option<bool> { match self.tag() { TAG_FALSE => Some(false), TAG_TRUE => Some(true), _ => None } }
        #[inline] pub fn as_i64(&self) -> Option<i64> { match self { Self::InlineInt32(v) => Some(*v as i64), _ => self.slice(TAG_INT32, 5).map(|s| rd_u32(s, 1) as i32 as i64).or_else(|| self.slice(TAG_INT64, 9).map(|s| i64::from_le_bytes(s[1..9].try_into().unwrap()))).or_else(|| self.slice(TAG_UINT64, 9).and_then(|s| i64::try_from(u64::from_le_bytes(s[1..9].try_into().unwrap())).ok())) } }
        #[inline] pub fn as_u64(&self) -> Option<u64> { self.slice(TAG_UINT64, 9).map(|s| u64::from_le_bytes(s[1..9].try_into().unwrap())).or_else(|| self.as_i64().and_then(|i| u64::try_from(i).ok())) }
        #[inline] pub fn as_f64(&self) -> Option<f64> { self.as_i64().map(|i| i as f64).or_else(|| self.slice(TAG_UINT64, 9).map(|s| u64::from_le_bytes(s[1..9].try_into().unwrap()) as f64)).or_else(|| self.slice(TAG_FLOAT64, 9).map(|s| f64::from_le_bytes(s[1..9].try_into().unwrap()))) }
        #[inline] pub fn as_str(&self) -> Option<&'a str> { self.slice(TAG_STRING, 5).and_then(|s| s.get(5..5 + rd_u32(s, 1))).and_then(|b| std::str::from_utf8(b).ok()) }
        #[inline] pub fn as_canonical_num(&self) -> Option<CanonicalNum> { self.as_i64().map(CanonicalNum::from_i64).or_else(|| self.slice(TAG_UINT64, 9).map(|s| CanonicalNum::from_decimal(rust_decimal::Decimal::from(u64::from_le_bytes(s[1..9].try_into().unwrap()))))).or_else(|| self.as_f64().map(CanonicalNum::from_f64)) }
        #[inline] pub fn array_len(&self) -> Option<usize> { self.container(TAG_ARRAY).map(|(_, c)| c) }
        #[inline] pub fn object_len(&self) -> Option<usize> { self.container(TAG_OBJECT).map(|(_, c)| c) }
        #[inline] pub fn get_index(&self, idx: usize) -> Option<JsonbRef<'a>> { let (s, c) = self.container(TAG_ARRAY)?; (idx < c).then(|| decode_val_entry(s, 9 + idx * 5)) }
        #[inline] pub fn object_iter(&self) -> JsonbObjectIter<'a> { let (slice, count) = self.container(TAG_OBJECT).unwrap_or((&[], 0)); JsonbObjectIter { slice, count, idx: 0 } }
        #[inline] pub fn array_iter(&self) -> JsonbArrayIter<'a> { let (slice, count) = self.container(TAG_ARRAY).unwrap_or((&[], 0)); JsonbArrayIter { slice, count, idx: 0 } }
        pub fn unquote(&self) -> String { self.as_str().map(str::to_string).unwrap_or_else(|| self.to_json_string()) }
        pub fn to_json_string(&self) -> String { serde_json::to_string(self).unwrap_or_else(|_| "null".into()) }
        pub fn to_serde_value(&self) -> serde_json::Value { serde_json::to_value(self).unwrap_or(serde_json::Value::Null) }
        pub fn json_length(&self) -> usize { self.array_len().or_else(|| self.object_len()).unwrap_or(1) }
        pub fn json_depth(&self) -> usize { match self.tag() { TAG_ARRAY => 1 + self.array_iter().map(|e| e.json_depth()).max().unwrap_or(0), TAG_OBJECT => 1 + self.object_iter().map(|(_, v)| v.json_depth()).max().unwrap_or(0), _ => 1 } }
        pub fn get_field(&self, key: &str) -> Option<JsonbRef<'a>> { let (s, c) = self.container(TAG_OBJECT)?; let (t, mut lo, mut hi) = (key.as_bytes(), 0, c); while lo < hi { let m = lo + (hi - lo) / 2; match object_key_at(s, m).cmp(t) { Ordering::Equal => return Some(decode_val_entry(s, 9 + c * 8 + m * 5)), Ordering::Less => lo = m + 1, Ordering::Greater => hi = m } } None }
        #[inline] pub fn get_last_index(&self, off: usize) -> Option<JsonbRef<'a>> { let (s, c) = self.container(TAG_ARRAY)?; (c > off).then(|| decode_val_entry(s, 9 + (c - 1 - off) * 5)) }
        pub fn get_by_simple_path(&self, p: &JsonPath) -> Option<JsonbRef<'a>> { (!p.has_wildcard).then(|| p.segments.iter().try_fold(*self, |c, s| match s { PathSegment::Field(k) => c.get_field(k), PathSegment::Index(i) => c.get_index(*i), PathSegment::LastIndex(o) => c.get_last_index(*o), _ => None }))? }
        pub fn extract_path(&self, p: &JsonPath) -> Option<Jsonb> { if !p.has_wildcard { return self.get_by_simple_path(p).map(|r| r.to_owned_jsonb()); } let (mut m, mut steps, mut bytes) = (Vec::new(), 0usize, 0usize); collect_matches(*self, &p.segments, &mut m, &mut steps, &mut bytes).ok()?; (!m.is_empty()).then(|| build_jsonb(TAG_ARRAY, m.iter().map(|&r| ("", r)))) }
        pub fn try_extract_path(&self, p: &JsonPath) -> DbResult<Option<Jsonb>> { if !p.has_wildcard { return Ok(self.get_by_simple_path(p).map(|r| r.to_owned_jsonb())); } let (mut m, mut steps, mut bytes) = (Vec::new(), 0usize, 0usize); collect_matches(*self, &p.segments, &mut m, &mut steps, &mut bytes)?; if m.is_empty() { return Ok(None); } let o = build_jsonb(TAG_ARRAY, m.iter().map(|&r| ("", r))); ensure!(o.as_ref().json_depth() <= MAX_JSONB_DEPTH + 1 => depth_err()); Ok(Some(o)) }
        pub fn to_owned_jsonb(&self) -> Jsonb { match self { Self::InlineNull | Self::InlineFalse | Self::InlineTrue => Jsonb(Bytes::from_static(&STATIC_TAGS[self.tag() as usize..][..1])), Self::Slice(s) => Jsonb(Bytes::copy_from_slice(&s[..node_len(s)])), Self::InlineInt32(v) => { let b = v.to_le_bytes(); Jsonb(Bytes::copy_from_slice(&[TAG_INT32, b[0], b[1], b[2], b[3]])) } } }
        pub fn to_datum(&self) -> Datum { match self.tag() { TAG_NULL => Datum::Null, TAG_FALSE | TAG_TRUE => Datum::Bool(self.tag() == TAG_TRUE), TAG_INT32 | TAG_INT64 => Datum::Int64(self.as_i64().unwrap_or(0)), TAG_UINT64 => Datum::UInt64(self.as_u64().unwrap_or(0)), TAG_FLOAT64 => Datum::Float64(self.as_f64().unwrap_or(0.0)), TAG_STRING => Datum::String(self.as_str().unwrap_or("").into()), _ => Datum::Jsonb(self.to_owned_jsonb()) } }
        // PERF-4: encode keys array directly into binary JSONB without serde_json DOM allocation.
        pub fn json_keys(&self) -> Option<Jsonb> { let (_, cnt) = self.container(TAG_OBJECT)?; let mut o = BytesMut::with_capacity(9 + cnt * 16); let _ = write_container(TAG_ARRAY, self.object_iter().map(|(k, _)| ("", k)), &mut o, |k, o| { put_str(k, o); Ok(None) }); Some(Jsonb(o.freeze())) }
        pub fn cmp_json(&self, o: &JsonbRef<'_>) -> Ordering { let prec = |t| [0u8, 5, 5, 1, 1, 1, 2, 4, 3, 1].get(t as usize).copied().unwrap_or(0); let (pa, pb) = (prec(self.tag()), prec(o.tag())); if pa != pb { return pa.cmp(&pb); } match pa { 1 => self.as_canonical_num().cmp(&o.as_canonical_num()), 2 => self.as_str().unwrap_or("").cmp(o.as_str().unwrap_or("")), 3 => self.object_iter().map(|(k, v)| (k, SemanticJsonbRef(v))).cmp(o.object_iter().map(|(k, v)| (k, SemanticJsonbRef(v)))), 4 => self.array_iter().map(SemanticJsonbRef).cmp(o.array_iter().map(SemanticJsonbRef)), 5 => self.as_bool().cmp(&o.as_bool()), _ => Ordering::Equal } }
        fn raw_eq(&self, o: &Self) -> bool { match (self, o) { (Self::InlineNull, Self::InlineNull) | (Self::InlineFalse, Self::InlineFalse) | (Self::InlineTrue, Self::InlineTrue) => true, (Self::InlineInt32(a), Self::InlineInt32(b)) => a == b, (Self::Slice(a), Self::Slice(b)) => { let (la, lb) = (node_len(a), node_len(b)); la == lb && a[..la] == b[..lb] } _ => false } }
    }
    pub fn contains(&self, cand: &JsonbRef<'_>) -> bool {
        match (self.tag(), cand.tag()) {
            (TAG_OBJECT, TAG_OBJECT) => cand.object_iter().all(|(k, cv)| self.get_field(k).is_some_and(|tv| tv.contains(&cv))), (TAG_ARRAY, TAG_ARRAY)
                if self.array_iter().len() > 8 && cand.array_iter().len() > 8 => {
                let set: HashSet<_> = self.array_iter().map(SemanticJsonbRef).collect(); let cont: Vec<_> = self
                    .array_iter().filter(|t| matches!(t.tag(), TAG_OBJECT | TAG_ARRAY)).collect();
                cand.array_iter().all(|ce| {
                    set.contains(&SemanticJsonbRef(ce))
                        || cont.iter().any(|t| { (t.tag() == TAG_ARRAY || ce.tag() == TAG_OBJECT) && t.contains(&ce) })
                })
            }
            (TAG_ARRAY, TAG_ARRAY) => cand.array_iter().all(|ce| self.array_iter().any(|t| t.contains(&ce))),
            (TAG_ARRAY, _) => self.array_iter().any(|t| t.contains(cand)), _ => self.cmp_json(cand) == Ordering::Equal,
        }
    }
    pub fn overlaps(&self, o: &JsonbRef<'_>) -> bool {
        let eq = |a: JsonbRef<'_>, b: JsonbRef<'_>| a.cmp_json(&b) == Ordering::Equal; match (self.tag(), o.tag()) {
            (TAG_ARRAY, TAG_ARRAY) if self.array_iter().len() > 8 && o.array_iter().len() > 8 => {
                let set: HashSet<_> = o.array_iter().map(SemanticJsonbRef).collect(); self.array_iter().any(|ae| set.contains(&SemanticJsonbRef(ae)))
            }
            (TAG_ARRAY, TAG_ARRAY) => self.array_iter().any(|ae| o.array_iter().any(|be| eq(ae, be))),
            (TAG_OBJECT, TAG_OBJECT) => self.object_iter().any(|(k, v)| o.get_field(k).is_some_and(|ov| eq(v, ov))),
            (TAG_ARRAY, _) => self.array_iter().any(|ae| eq(ae, *o)), (_, TAG_ARRAY) => o.array_iter().any(|be| eq(*self, be)), _ => eq(*self, *o),
        }
    }
    pub fn hash_semantic<H: Hasher>(&self, s: &mut H) {
        match self.tag() {
            TAG_FALSE | TAG_TRUE => (1u8, self.tag() == TAG_TRUE).hash(s),
            TAG_INT32 | TAG_INT64 | TAG_UINT64 | TAG_FLOAT64 => (2u8, self.as_canonical_num()).hash(s), TAG_STRING => (3u8, self.as_str()).hash(s),
            TAG_ARRAY => { let es = self.array_iter(); (4u8, es.len()).hash(s); es.for_each(|e| e.hash_semantic(s)); }
            TAG_OBJECT => { let es = self.object_iter(); (5u8, es.len()).hash(s); es.for_each(|(k, v)| { k.hash(s); v.hash_semantic(s); }); }
            _ => 0u8.hash(s),
        }
    }
}
impl Serialize for JsonbRef<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.tag() {
            TAG_FALSE | TAG_TRUE => s.serialize_bool(self.tag() == TAG_TRUE), TAG_INT32 | TAG_INT64 => s.serialize_i64(self.as_i64().unwrap_or(0)),
            TAG_UINT64 => s.serialize_u64(self.as_u64().unwrap_or(0)),
            TAG_FLOAT64 => s.serialize_f64(self.as_f64().unwrap_or(0.0)), TAG_STRING => s.serialize_str(self.as_str().unwrap_or("")), TAG_ARRAY => {
                let mut es = self.array_iter(); let mut sq = s.serialize_seq(Some(es.len()))?;
                es.try_for_each(|e| sq.serialize_element(&e))?; sq.end()
            }
            TAG_OBJECT => {
                let mut es = self.object_iter(); let mut m = s.serialize_map(Some(es.len()))?;
                es.try_for_each(|(k, v)| m.serialize_entry(k, &v))?; m.end()
            }
            _ => s.serialize_unit(),
        }
    }
}
fn validate_node(s: &[u8], depth: usize) -> DbResult<usize> {
    let cor = |m: &str| DbError::Corruption(m.into()); ensure!(depth <= MAX_JSONB_DEPTH => cor("jsonb exceeds max depth"));
    match *s.first().ok_or_else(|| cor("empty jsonb node"))? {
        TAG_NULL | TAG_FALSE | TAG_TRUE => Ok(1), TAG_INT32 => (s.len() >= 5).then_some(5).ok_or_else(|| cor("truncated jsonb int32")),
        TAG_INT64 => (s.len() >= 9).then_some(9).ok_or_else(|| cor("truncated jsonb int64")),
        TAG_UINT64 => (s.len() >= 9).then_some(9).ok_or_else(|| cor("truncated jsonb uint64")),
        TAG_FLOAT64 => (s.len() >= 9 && f64::from_le_bytes(s[1..9].try_into().unwrap()).is_finite()).then_some(9)
        .ok_or_else(|| cor("invalid jsonb float64")), TAG_STRING => {
            let raw = (s.len() >= 5).then(|| 5usize.checked_add(rd_u32(s, 1))).flatten().and_then(|end| s.get(5..end))
                .ok_or_else(|| cor("jsonb string out of bounds"))?;
            std::str::from_utf8(raw).map_err(|_| cor("jsonb string invalid utf8"))?; Ok(5 + raw.len())
        }
        tag @ (TAG_ARRAY | TAG_OBJECT) => {
            ensure!(s.len() >= 9 => cor("truncated jsonb container")); let (cnt, tot) = (rd_u32(s, 1), rd_u32(s, 5));
            ensure!(tot >= 9 && tot <= s.len() => cor("invalid jsonb container size"));
            let (body, ks) = (&s[..tot], if tag == TAG_OBJECT { 8 } else { 0 }); let vdir = cnt.checked_mul(ks).and_then(|kb| 9usize.checked_add(kb))
                .ok_or_else(|| cor("keydir overflow"))?;
            let mut cursor = cnt.checked_mul(5).and_then(|v| vdir.checked_add(v)).filter(|&e| e <= tot)
                .ok_or_else(|| cor("jsonb dir out of bounds"))?;
            if tag == TAG_OBJECT {
                let mut prev: Option<&[u8]> = None; for i in 0..cnt {
                    let (ko, kl) = (rd_u32(body, 9 + i * 8), rd_u32(body, 13 + i * 8)); let ke = ko
                        .checked_add(kl).filter(|&e| ko >= cursor && e <= tot).ok_or_else(|| cor("jsonb key out of bounds or overlapping"))?;
                    let k = &body[ko..ke]; std::str::from_utf8(k).map_err(|_| cor("jsonb key invalid utf8"))?;
                    ensure!(!prev.is_some_and(|pk| k <= pk) => cor("jsonb keys unsorted or dup")); (prev, cursor) = (Some(k), ke);
                }
            }
            ensure!(cnt == 0 || depth < MAX_JSONB_DEPTH => cor("jsonb exceeds max depth")); for i in 0..cnt {
                let ep = vdir + i * 5; if !matches!(body[ep], TAG_NULL | TAG_FALSE | TAG_TRUE | TAG_INT32) {
                    let vo = rd_u32(body, ep + 1); let ok = vo >= cursor && vo < tot && body[vo] == body[ep];
                    ensure!(ok => cor("jsonb value ref invalid or overlapping")); cursor = vo
                        .checked_add(validate_node(&body[vo..], depth + 1)?).filter(|&e| e <= tot)
                        .ok_or_else(|| cor("jsonb value exceeds container bounds"))?;
                }
            }
            Ok(tot)
        }
        o => Err(DbError::Corruption(format!("unknown jsonb tag {o}"))),
    }
}
fn write_container<'a, V, I: ExactSizeIterator<Item = (&'a str, V)> + Clone>(
    tag: u8, items: I, out: &mut BytesMut, mut wf: impl FnMut(V, &mut BytesMut) -> DbResult<Option<(u8, Option<i32>)>>,
) -> DbResult<()> {
    let (st, cnt) = (out.len(), items.len()); out.put_u8(tag); out.put_u32_le(cnt as u32); out.put_u32_le(0);
    let kdir = out.len(); if tag == TAG_OBJECT { out.resize(kdir + cnt * 8, 0); }
    let vdir = out.len(); out.resize(vdir + cnt * 5, 0); if tag == TAG_OBJECT {
        for (i, (k, _)) in items.clone().enumerate() {
            let ko = (out.len() - st) as u32; out.put_slice(k.as_bytes());
            put_u32_at(out, kdir + i * 8, ko); put_u32_at(out, kdir + i * 8 + 4, k.len() as u32);
        }
    }
    for (i, (_, v)) in items.enumerate() {
        let (ep, vo) = (vdir + i * 5, out.len() - st); if let Some((t, iv)) = wf(v, out)? {
            out[ep] = t; if let Some(n) = iv { put_u32_at(out, ep + 1, n as u32); }
        } else { out[ep] = out[st + vo]; put_u32_at(out, ep + 1, vo as u32); }
    }
    let tot = (out.len() - st) as u32; put_u32_at(out, st + 5, tot); Ok(())
}
fn encode_serde_value(
    val: &serde_json::Value, out: &mut BytesMut, depth: usize, max_d: Option<usize>, inl: bool,
) -> DbResult<Option<(u8, Option<i32>)>> {
    ensure!(!max_d.is_some_and(|m| depth > m) => depth_err()); Ok(match val {
        serde_json::Value::Null => put_tag_or_inl(TAG_NULL, out, inl),
        serde_json::Value::Bool(b) => { put_tag_or_inl(if *b { TAG_TRUE } else { TAG_FALSE }, out, inl) }
        serde_json::Value::Number(n) => put_num_or_inl(n.as_i64(), n.as_u64(), n.as_f64().filter(|x| x.is_finite()).unwrap_or(0.0), out, inl),
        serde_json::Value::String(s) => { put_str(s, out); None }
        serde_json::Value::Array(a) => {
            write_container(TAG_ARRAY, a.iter().map(|v| ("", v)), out, |v, o| { encode_serde_value(v, o, depth + 1, max_d, true) })?; None
        }
        serde_json::Value::Object(m) => {
            let mut es: Vec<_> = m.iter().map(|(k, v)| (k.as_str(), v)).collect(); es.sort_unstable_by_key(|(k, _)| *k);
            write_container(TAG_OBJECT, es.iter().copied(), out, |v, o| { encode_serde_value(v, o, depth + 1, max_d, true) })?; None
        }
    })
}
fn collect_matches<'a>(
    cur: JsonbRef<'a>,
    segs: &[PathSegment],
    out: &mut Vec<JsonbRef<'a>>,
    steps: &mut usize,
    out_bytes: &mut usize,
) -> DbResult<()> {
    const MAX_JSON_EXTRACT_STEPS: usize = 200_000;
    const MAX_JSON_EXTRACT_MATCHES: usize = 65_536;
    const MAX_JSON_EXTRACT_BYTES: usize = 16 << 20;
    *steps = steps.saturating_add(1);
    ensure!(*steps <= MAX_JSON_EXTRACT_STEPS => DbError::QueryLimitExceeded(format!("JSON path traversal exceeded max steps ({MAX_JSON_EXTRACT_STEPS})")));
    let Some((first, rest)) = segs.split_first() else {
        ensure!(out.len() < MAX_JSON_EXTRACT_MATCHES => DbError::QueryLimitExceeded(format!("JSON path extraction exceeded max matches ({MAX_JSON_EXTRACT_MATCHES})")));
        let sz = match cur {
            JsonbRef::InlineNull | JsonbRef::InlineFalse | JsonbRef::InlineTrue => 1,
            JsonbRef::InlineInt32(_) => 5,
            JsonbRef::Slice(s) => node_len(s),
        };
        *out_bytes = out_bytes.saturating_add(5 + sz);
        ensure!(*out_bytes <= MAX_JSON_EXTRACT_BYTES => DbError::QueryLimitExceeded(format!("JSON path extraction exceeded max output size ({MAX_JSON_EXTRACT_BYTES} bytes)")));
        out.push(cur);
        return Ok(());
    };
    match first {
        PathSegment::Field(k) => {
            if let Some(n) = cur.get_field(k) {
                collect_matches(n, rest, out, steps, out_bytes)?;
            }
        }
        PathSegment::Index(i) => {
            if let Some(n) = cur.get_index(*i) {
                collect_matches(n, rest, out, steps, out_bytes)?;
            }
        }
        PathSegment::LastIndex(o) => {
            if let Some(n) = cur.get_last_index(*o) {
                collect_matches(n, rest, out, steps, out_bytes)?;
            }
        }
        PathSegment::WildcardArray => {
            for e in cur.array_iter() {
                collect_matches(e, rest, out, steps, out_bytes)?;
            }
        }
        PathSegment::Range(start, end) => {
            if let Some(len) = cur.array_len()
                && let Some(range) = IndexBound::resolve_range(*start, *end, len)
            {
                for idx in range {
                    if let Some(n) = cur.get_index(idx) {
                        collect_matches(n, rest, out, steps, out_bytes)?;
                    }
                }
            }
        }
        PathSegment::WildcardObject => {
            for (_, v) in cur.object_iter() {
                collect_matches(v, rest, out, steps, out_bytes)?;
            }
        }
        PathSegment::DoubleStar => {
            collect_matches(cur, rest, out, steps, out_bytes)?;
            match cur.tag() {
                TAG_OBJECT => {
                    for (_, v) in cur.object_iter() {
                        collect_matches(v, segs, out, steps, out_bytes)?;
                    }
                }
                TAG_ARRAY => {
                    for e in cur.array_iter() {
                        collect_matches(e, segs, out, steps, out_bytes)?;
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}
fn merge_sorted_objects<'a, E>(
    a: Option<JsonbObjectIter<'a>>, b: JsonbObjectIter<'a>, mut on: impl FnMut(&'a str, Option<JsonbRef<'a>>, Option<JsonbRef<'a>>) -> Result<(), E>,
) -> Result<(), E> {
    let (mut ai, mut bi) = (a.map(Iterator::peekable), b.peekable()); loop {
        match (ai.as_mut().and_then(|it| it.peek().copied()), bi.peek().copied()) {
            (None, None) => return Ok(()),
            (Some((k1, v1)), bp) if bp.is_none_or(|(k2, _)| k1 < k2) => { ai.as_mut().unwrap().next(); on(k1, Some(v1), None)?; }
            (ap, Some((k2, v2))) => {
                let av = ap.filter(|(k1, _)| *k1 == k2).map(|(_, v1)| { ai.as_mut().unwrap().next(); v1 }); bi.next(); on(k2, av, Some(v2))?;
            }
            _ => unreachable!(),
        }
    }
}
// PERF-5: group leaves by path String once so array elements never clone path Strings per item.
type LeafMap = HashMap<String, HashSet<CanonicalJsonVal>>;
type LeafCtx<'a> = (usize, &'a [String]);
fn extract_leaves_map(n: JsonbRef<'_>, p: &mut String, d: usize, ctx: LeafCtx<'_>, out: &mut LeafMap) {
    if d > ctx.0 || ctx.1.iter().any(|x| x == p.as_str()) { return; }
    let prev = p.len(); match n.tag() {
        TAG_OBJECT | TAG_ARRAY => {
            if d > 0 { add_leaf(out, p, CanonicalJsonVal::Container); }
            if n.tag() == TAG_OBJECT {
                for (k, v) in n.object_iter() { push_escaped_path_key(p, k); extract_leaves_map(v, p, d + 1, ctx, out); p.truncate(prev); }
            } else { p.push_str("[*]"); n.array_iter().for_each(|e| extract_leaves_map(e, p, d + 1, ctx, out)); p.truncate(prev); }
        }
        _ => { if let Some(v) = CanonicalJsonVal::from_jsonb_ref(&n) { add_leaf(out, p, v); } }
    }
}
fn emit_leaves(n: JsonbRef<'_>, p: &mut String, d: usize, ctx: LeafCtx<'_>, out: &mut impl Extend<JsonLeaf>) {
    let mut m = HashMap::new(); extract_leaves_map(n, p, d, ctx, &mut m); for (lp, vs) in m { out.extend(vs.into_iter().map(|lv| (lp.clone(), lv))); }
}
// PERF-5 (R2-10): O(N) zero-alloc fast path for scalar array diffs + single-alloc path grouping.
fn try_fast_scalar_array_diff(old: JsonbRef<'_>, new: JsonbRef<'_>, p: &str, del: &mut Vec<JsonLeaf>, ins: &mut Vec<JsonLeaf>) -> bool {
    let (oi, ni) = (old.array_iter(), new.array_iter()); let (mut od, mut nd, mut oa, mut na) = (Vec::new(), Vec::new(), oi, ni);
    let push = |r: JsonbRef<'_>, dst: &mut Vec<CanonicalJsonVal>| {
        !matches!(r.tag(), TAG_ARRAY | TAG_OBJECT) && { dst.extend(CanonicalJsonVal::from_jsonb_ref(&r)); true }
    }; loop {
        let ok = match (oa.next(), na.next()) {
            (Some(a), Some(b)) if a.raw_eq(&b) => !matches!(a.tag(), TAG_ARRAY | TAG_OBJECT),
            (Some(a), Some(b)) => push(a, &mut od) && push(b, &mut nd), (Some(a), None) => push(a, &mut od),
            (None, Some(b)) => push(b, &mut nd), (None, None) => break,
        }; if !ok || od.len() + nd.len() > 32 { return false; }
    }
    let mut ps = None; for (mut d, other, out) in [(od, ni, del), (nd, oi, ins)] {
        d.sort(); d.dedup(); for v in d {
            if !other.into_iter().any(|e| CanonicalJsonVal::from_jsonb_ref(&e).as_ref() == Some(&v))
            { out.push((ps.get_or_insert_with(|| format!("{p}[*]")).clone(), v)); }
        }
    }
    true
}
fn diff_leaves_rec(
    old: JsonbRef<'_>, new: JsonbRef<'_>, p: &mut String, d: usize, ctx: LeafCtx<'_>, del: &mut Vec<JsonLeaf>, ins: &mut Vec<JsonLeaf>,
) {
    if d > ctx.0 || ctx.1.iter().any(|x| x == p.as_str()) || old.raw_eq(&new) { return; }
    if old.tag() == TAG_OBJECT && new.tag() == TAG_OBJECT {
        let prev = p.len(); let _ = merge_sorted_objects::<()>(Some(old.object_iter()), new.object_iter(), |k, ov, nv| {
                push_escaped_path_key(p, k); match (ov, nv) {
                    (Some(a), Some(b)) if !a.raw_eq(&b) => { diff_leaves_rec(a, b, p, d + 1, ctx, del, ins) }
                    (Some(a), None) => emit_leaves(a, p, d + 1, ctx, del), (None, Some(b)) => emit_leaves(b, p, d + 1, ctx, ins), _ => {}
                }
                p.truncate(prev); Ok(())
            });
        return;
    }
    if old.tag() == TAG_ARRAY && new.tag() == TAG_ARRAY && d < ctx.0 && !ctx
            .1.iter().any(|x| x.strip_suffix("[*]") == Some(p.as_str())) && try_fast_scalar_array_diff(old, new, p, del, ins)
    { return; }
    let (mut om, mut nm) = (HashMap::new(), HashMap::new()); extract_leaves_map(old, p, d, ctx, &mut om);
    extract_leaves_map(new, p, d, ctx, &mut nm); for (a, b, out) in [(&om, &nm, del), (&nm, &om, ins)] {
        for (lp, avs) in a {
            let bvs = b.get(lp); out.extend(avs.iter().filter(|v| !bvs.is_some_and(|s| s.contains(v))).map(|v| (lp.clone(), v.clone())));
        }
    }
}
#[derive(Clone, Copy)]
enum Mode { Set, Insert, Replace, Remove, ArrayAppend }
enum RawNode<'a> { B(JsonbRef<'a>), O(Jsonb) }
impl RawNode<'_> { def_fns! { fn as_ref(&self) -> JsonbRef<'_> { match self { Self::B(r) => *r, Self::O(j) => j.as_ref() } } } }
fn build_jsonb<'a, 'b, I: ExactSizeIterator<Item = (&'a str, JsonbRef<'b>)> + Clone>(tag: u8, items: I) -> Jsonb {
    let cap = 9 + items.len() * if tag == TAG_OBJECT { 24 } else { 16 }; let mut out = BytesMut::with_capacity(cap);
    let _ = write_container(tag, items, &mut out, |r, o| Ok(put_ref_or_inline(r, o))); Jsonb(out.freeze())
}
fn modify_jsonb(cur: JsonbRef<'_>, segs: &[PathSegment], nv: Option<JsonbRef<'_>>, mode: Mode) -> Option<Jsonb> {
    let Some((first, rest)) = segs.split_first() else {
        return match mode {
            Mode::Set | Mode::Replace => nv.map(|v| v.to_owned_jsonb()), Mode::ArrayAppend => {
                let mut es: Vec<_> = if cur.tag() == TAG_ARRAY { cur.array_iter().collect() } else { vec![cur] }; es.push(nv?);
                Some(build_jsonb(TAG_ARRAY, es.iter().map(|&r| ("", r))))
            }
            _ => None,
        };
    }; let leaf = rest.is_empty() && !matches!(mode, Mode::ArrayAppend); match (cur.tag(), first) {
        (TAG_OBJECT, PathSegment::Field(tk)) => {
            let mut es: Vec<_> = cur.object_iter().map(|(k, v)| (k, RawNode::B(v))).collect();
            let pos = es.binary_search_by(|(k, _)| k.cmp(&tk.as_str())); if leaf {
                match (pos, mode) {
                    (Ok(i), Mode::Set | Mode::Replace) => es[i].1 = RawNode::B(nv?),
                    (Err(i), Mode::Set | Mode::Insert) => { es.insert(i, (tk.as_str(), RawNode::B(nv?))) }
                    (Ok(i), Mode::Remove) => { es.remove(i); }
                    _ => return None,
                }
            } else { let i = pos.ok()?; es[i].1 = RawNode::O(modify_jsonb(es[i].1.as_ref(), rest, nv, mode)?); }
            Some(build_jsonb(TAG_OBJECT, es.iter().map(|(k, v)| (*k, v.as_ref()))))
        }
        (TAG_ARRAY, PathSegment::Index(idx)) => {
            let mut es: Vec<_> = cur.array_iter().map(RawNode::B).collect(); if leaf {
                match (mode, *idx < es.len()) {
                    (Mode::Set | Mode::Replace, true) => es[*idx] = RawNode::B(nv?), (Mode::Set | Mode::Insert, false) => es.push(RawNode::B(nv?)),
                    (Mode::Remove, true) => { es.remove(*idx); }
                    _ => return None,
                }
            } else { es[*idx] = RawNode::O(modify_jsonb(es.get(*idx)?.as_ref(), rest, nv, mode)?); }
            Some(build_jsonb(TAG_ARRAY, es.iter().map(|v| ("", v.as_ref()))))
        }
        (TAG_ARRAY, PathSegment::LastIndex(off)) => {
            let mut es: Vec<_> = cur.array_iter().map(RawNode::B).collect();
            let idx = es.len().checked_sub(1)?.checked_sub(*off)?;
            if leaf {
                match mode {
                    Mode::Set | Mode::Replace => es[idx] = RawNode::B(nv?),
                    Mode::Remove => { es.remove(idx); }
                    _ => return None,
                }
            } else { es[idx] = RawNode::O(modify_jsonb(es[idx].as_ref(), rest, nv, mode)?); }
            Some(build_jsonb(TAG_ARRAY, es.iter().map(|v| ("", v.as_ref()))))
        }
        _ => None,
    }
}
// PERF-4 (R2-09 + P2-5): Single-buffer RFC 7396 binary merge-join directly into one BytesMut.
enum MergeVal<'a> { Copy(JsonbRef<'a>), Merge(JsonbRef<'a>, JsonbRef<'a>) }
fn merge_patch_into<'a>(target: JsonbRef<'a>, patch: JsonbRef<'a>, depth: usize, out: &mut BytesMut) -> DbResult<()> {
    ensure!(depth <= MAX_JSONB_DEPTH => depth_err()); if patch.tag() != TAG_OBJECT {
        let ok = patch.tag() != TAG_ARRAY || depth + patch.json_depth() <= MAX_JSONB_DEPTH + 1; ensure!(ok => depth_err());
        put_raw_ref(patch, out); return Ok(());
    }
    let est = target.object_len().unwrap_or(0) + patch.object_len().unwrap_or(0); let mut es = Vec::with_capacity(est);
    let ti = (target.tag() == TAG_OBJECT).then(|| target.object_iter()); merge_sorted_objects(ti, patch.object_iter(), |k, tv, pv| {
        let val = match pv {
            None => MergeVal::Copy(tv.unwrap()), Some(p) if p.tag() == TAG_NULL => return Ok(()),
            Some(p) if p.tag() == TAG_OBJECT => { MergeVal::Merge(tv.unwrap_or(JsonbRef::InlineNull), p) }
            Some(p) => {
                let pd = if p.tag() == TAG_ARRAY { p.json_depth() } else { 1 }; ensure!(depth + pd <= MAX_JSONB_DEPTH => depth_err());
                MergeVal::Copy(p)
            }
        }; es.push((k, val)); Ok(())
    })?; write_container(
        TAG_OBJECT, es.iter().map(|(k, v)| (*k, v)), out, |v, o| match v {
            MergeVal::Copy(r) => Ok(put_ref_or_inline(*r, o)), MergeVal::Merge(tv, pv) => merge_patch_into(*tv, *pv, depth + 1, o).map(|()| None),
        },
    )
}
