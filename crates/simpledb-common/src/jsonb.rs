use std::cmp::Ordering; use std::collections::{BTreeMap, BTreeSet, HashSet}; use std::hash::{Hash, Hasher};
use bytes::{BufMut, Bytes, BytesMut}; use serde::ser::{SerializeMap, SerializeSeq}; use serde::{Deserialize, Serialize};
use crate::error::{DbError, DbResult}; use crate::fnv1a_64; use crate::types::{CanonicalNum, Datum};
pub(crate) const TAG_NULL: u8 = 0; pub(crate) const TAG_FALSE: u8 = 1; pub(crate) const TAG_TRUE: u8 = 2;
pub(crate) const TAG_INT32: u8 = 3; pub(crate) const TAG_INT64: u8 = 4; pub(crate) const TAG_FLOAT64: u8 = 5;
pub(crate) const TAG_STRING: u8 = 6; pub(crate) const TAG_ARRAY: u8 = 7; pub(crate) const TAG_OBJECT: u8 = 8;
const MAX_JSONB_DEPTH: usize = 128;
#[derive(Debug, Clone, PartialEq, Eq, Hash)] pub struct Jsonb(Bytes);
#[derive(Debug, Clone, Copy)] pub enum JsonbRef<'a> { InlineNull, InlineFalse, InlineTrue, InlineInt32(i32), Slice(&'a [u8]) }
#[derive(Debug, Clone, Copy)] pub struct SemanticJsonbRef<'a>(pub JsonbRef<'a>);
impl PartialEq for SemanticJsonbRef<'_> { fn eq(&self, o: &Self) -> bool { self.0.cmp_json(&o.0) == Ordering::Equal } }
impl Eq for SemanticJsonbRef<'_> {}
impl PartialOrd for SemanticJsonbRef<'_> { fn partial_cmp(&self, o: &Self) -> Option<Ordering> { Some(self.cmp(o)) } }
impl Ord for SemanticJsonbRef<'_> { fn cmp(&self, o: &Self) -> Ordering { self.0.cmp_json(&o.0) } }
impl Hash for SemanticJsonbRef<'_> { fn hash<H: Hasher>(&self, s: &mut H) { self.0.hash_semantic(s); } }
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)] pub enum PathSegment { Field(String), Index(usize), WildcardArray, WildcardObject }
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)] pub struct JsonPath { pub raw: String, pub segments: Vec<PathSegment>, pub has_wildcard: bool }
fn push_escaped_path_key(out: &mut String, k: &str) { out.push('.');
    if !k.is_empty() && k.trim() == k && !k.bytes().any(|b| matches!(b, b'.' | b'[' | b']' | b'"' | b'\\' | b'*') || b.is_ascii_control()) { out.push_str(k); return; }
    out.push('"'); for ch in k.chars() { if matches!(ch, '"' | '\\') { out.push('\\'); } out.push(ch); } out.push('"'); }
impl JsonPath { pub fn parse(raw: &str) -> DbResult<Self> { let s = raw.trim();
        if !s.starts_with('$') { return Err(DbError::InvalidJson(format!("JSON path must start with '$': {raw}"))); }
        let (bytes, mut i, mut segments, mut has_wildcard) = (s.as_bytes(), 1, Vec::new(), false); while i < bytes.len() { match bytes[i] {
            b'.' => { i += 1; if i >= bytes.len() { return Err(DbError::InvalidJson(format!("trailing '.' in JSON path: {raw}"))); }
            if bytes[i] == b'*' { has_wildcard = true; segments.push(PathSegment::WildcardObject); i += 1; } else if bytes[i] == b'"' {
            i += 1; let (mut k, mut closed) = (String::new(), false); while i < bytes.len() {
            if bytes[i] == b'"' { i += 1; closed = true; break; }
            if bytes[i] == b'\\' && i + 1 < bytes.len() { i += 1; } let ch = s[i..].chars().next().unwrap(); k.push(ch); i += ch.len_utf8();
            }
            if !closed { return Err(DbError::InvalidJson(format!("unclosed quoted key in JSON path: {raw}"))); }
            segments.push(PathSegment::Field(k)); } else {
            let st = i; while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' { i += 1; }
            if st == i { return Err(DbError::InvalidJson(format!("empty field segment in JSON path: {raw}"))); }
            segments.push(PathSegment::Field(s[st..i].into())); } } b'[' => {
            let st = i + 1; i = st; while i < bytes.len() && bytes[i] != b']' { i += 1; }
            if i >= bytes.len() { return Err(DbError::InvalidJson(format!("unclosed '[' in JSON path: {raw}"))); }
            let inn = s[st..i].trim(); i += 1; if inn == "*" { has_wildcard = true; segments.push(PathSegment::WildcardArray); }
            else { segments.push(PathSegment::Index(inn.parse().map_err(|_| DbError::InvalidJson(format!("invalid array index '{inn}': {raw}")))?)); }
            } o => return Err(DbError::InvalidJson(format!("unexpected char '{}' in JSON path: {raw}", o as char))), } }
        Ok(Self { raw: s.into(), segments, has_wildcard }) } pub fn normalized_inverted_path(&self) -> String {
        let mut out = String::from("$"); for seg in &self.segments {
            match seg { PathSegment::Field(k) => push_escaped_path_key(&mut out, k), PathSegment::Index(_) | PathSegment::WildcardArray => out.push_str("[*]"), PathSegment::WildcardObject => out.push_str(".*") }
            } out } } pub type JsonLeaf = (String, CanonicalJsonVal);
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)] pub enum CanonicalJsonVal { Null, Bool(bool), Number(CanonicalNum), String(String), Container }
impl CanonicalJsonVal { pub fn number(v: f64) -> Self { Self::Number(CanonicalNum::from_f64(v)) }
    pub fn from_i64(v: i64) -> Self { Self::Number(CanonicalNum::from_i64(v)) } pub fn from_datum(d: &Datum) -> Option<Self> { match d {
            Datum::Null => Some(Self::Null), Datum::Bool(b) => Some(Self::Bool(*b)),
            Datum::Int64(i) => Some(Self::Number(CanonicalNum::from_i64(*i))), Datum::Float64(f) if f.is_finite() => Some(Self::Number(CanonicalNum::from_f64(*f))),
            Datum::Decimal(dec) => Some(Self::Number(CanonicalNum::from_decimal(*dec))), Datum::String(s) => Some(Self::String(s.clone())),
            Datum::Jsonb(j) => Self::from_jsonb_ref(&j.as_ref()), _ => None, } } pub fn from_jsonb_ref(r: &JsonbRef<'_>) -> Option<Self> {
        match r.tag() { TAG_NULL => Some(Self::Null), TAG_FALSE => Some(Self::Bool(false)), TAG_TRUE => Some(Self::Bool(true)),
            TAG_INT32 | TAG_INT64 => Some(Self::Number(CanonicalNum::from_i64(r.as_i64()?))),
            TAG_FLOAT64 => Some(Self::Number(CanonicalNum::from_f64(r.as_f64()?))), TAG_STRING => Some(Self::String(r.as_str()?.into())), _ => None,
            } } }
#[derive(Clone, Copy)] pub struct JsonbObjectIter<'a> { slice: &'a [u8], count: usize, idx: usize }
impl<'a> Iterator for JsonbObjectIter<'a> { type Item = (&'a str, JsonbRef<'a>);
    #[inline] fn next(&mut self) -> Option<Self::Item> { if self.idx >= self.count { return None; } let i = self.idx; self.idx += 1;
        Some((std::str::from_utf8(object_key_at(self.slice, i)).unwrap_or(""), decode_val_entry(self.slice, 9 + self.count * 8 + i * 5))) }
    #[inline] fn size_hint(&self) -> (usize, Option<usize>) { let r = self.count - self.idx; (r, Some(r)) } }
impl ExactSizeIterator for JsonbObjectIter<'_> {}
#[derive(Clone, Copy)] pub struct JsonbArrayIter<'a> { slice: &'a [u8], count: usize, idx: usize }
impl<'a> Iterator for JsonbArrayIter<'a> { type Item = JsonbRef<'a>;
    #[inline] fn next(&mut self) -> Option<Self::Item> { if self.idx >= self.count { return None; }
        let i = self.idx; self.idx += 1; Some(decode_val_entry(self.slice, 9 + i * 5)) }
    #[inline] fn size_hint(&self) -> (usize, Option<usize>) { let r = self.count - self.idx; (r, Some(r)) } }
impl ExactSizeIterator for JsonbArrayIter<'_> {}
impl Jsonb { pub fn null() -> Self { Self(Bytes::from_static(&[TAG_NULL])) }
    pub fn from_bytes(b: Bytes) -> DbResult<Self> { if validate_node(&b, 0)? != b.len() { return Err(DbError::Corruption("trailing bytes in jsonb payload".into())); } Ok(Self(b)) }
    #[inline] pub fn from_trusted_bytes(b: Bytes) -> Self { Self(b) } pub fn as_bytes(&self) -> &Bytes { &self.0 }
    pub fn len(&self) -> usize { self.0.len() } pub fn is_empty(&self) -> bool { self.0.is_empty() }
    #[inline] pub fn as_ref(&self) -> JsonbRef<'_> { JsonbRef::Slice(&self.0) }
    pub fn from_json_str(s: &str) -> DbResult<Self> { Self::try_from_serde_value(&serde_json::from_str(s).map_err(|e| DbError::InvalidJson(e.to_string()))?) }
    pub fn try_from_serde_value(v: &serde_json::Value) -> DbResult<Self> {
        check_serde_depth(v, 0)?;
        let mut b = BytesMut::new();
        encode_serde_value(v, &mut b);
        let out = Self(b.freeze());
        validate_node(&out.0, 0).map_err(|_| DbError::InvalidJson("jsonb exceeds max depth".into()))?;
        Ok(out)
    }
    pub fn from_serde_value(v: &serde_json::Value) -> Self { let mut b = BytesMut::new(); encode_serde_value(v, &mut b); Self(b.freeze()) }
    pub fn fingerprint(&self) -> u64 { fnv1a_64(&self.0) }
    /// Re-encodes JSONB so semantically equal numbers (`1`, `1.0`, `1e0`, `0`, `-0.0`) always
    /// produce byte-identical output for memcomparable PK / UNIQUE / FK / index keys.
    pub fn canonicalize_for_key(&self) -> Jsonb {
        let mut out = BytesMut::with_capacity(self.0.len());
        encode_canonical_key_ref(self.as_ref(), &mut out);
        Jsonb(out.freeze())
    }
    pub fn extract_leaves(&self, max_d: usize, excl: &[String]) -> BTreeSet<JsonLeaf> { let (mut o, mut p) = (BTreeSet::new(), "$".into()); extract_leaves_rec(self.as_ref(), &mut p, 0, max_d, excl, &mut o); o }
    pub fn diff_leaves(old: &Jsonb, new: &Jsonb, max_d: usize, excl: &[String]) -> (Vec<JsonLeaf>, Vec<JsonLeaf>) {
        if old.0 == new.0 { return (Vec::new(), Vec::new()); } let (mut os, mut ns, mut p) = (BTreeSet::new(), BTreeSet::new(), "$".into());
        diff_leaves_rec(old.as_ref(), new.as_ref(), &mut p, 0, max_d, excl, &mut os, &mut ns);
        (os.difference(&ns).cloned().collect(), ns.difference(&os).cloned().collect()) }
    fn apply_mod(&self, p: &JsonPath, v: &Jsonb, mode: Mode) -> DbResult<Jsonb> {
        let out = modify_jsonb(self.as_ref(), &p.segments, Some(v.as_ref()), mode).unwrap_or_else(|| self.clone());
        validate_node(&out.0, 0).map_err(|_| DbError::InvalidJson("jsonb exceeds max depth".into()))?; Ok(out) }
    pub fn json_set(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, v, Mode::Set) }
    pub fn json_insert(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, v, Mode::Insert) }
    pub fn json_replace(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, v, Mode::Replace) }
    pub fn json_array_append(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> { self.apply_mod(p, v, Mode::ArrayAppend) }
    pub fn json_remove(&self, p: &JsonPath) -> DbResult<Jsonb> { if p.segments.is_empty() { return Err(DbError::InvalidJson("cannot remove root path '$'".into())); } Ok(modify_jsonb(self.as_ref(), &p.segments, None, Mode::Remove).unwrap_or_else(|| self.clone())) }
    pub fn json_merge_patch(&self, patch: &Jsonb) -> Jsonb {
        self.try_json_merge_patch(patch).unwrap_or_else(|_| self.clone())
    }
    pub fn try_json_merge_patch(&self, patch: &Jsonb) -> DbResult<Jsonb> {
        let mut t = self.as_ref().to_serde_value();
        merge_patch(&mut t, patch.as_ref().to_serde_value(), 0)?;
        Jsonb::try_from_serde_value(&t)
    }
    }
impl Serialize for Jsonb { fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> { self.as_ref().serialize(s) } }
impl<'de> Deserialize<'de> for Jsonb { fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> { Jsonb::try_from_serde_value(&serde_json::Value::deserialize(d)?).map_err(serde::de::Error::custom) } }
#[inline] fn rd_u32(s: &[u8], off: usize) -> usize { u32::from_le_bytes(s[off..off + 4].try_into().unwrap()) as usize }
impl<'a> JsonbRef<'a> {
    #[inline] pub fn tag(&self) -> u8 { match self { Self::InlineNull => TAG_NULL, Self::InlineFalse => TAG_FALSE, Self::InlineTrue => TAG_TRUE, Self::InlineInt32(_) => TAG_INT32, Self::Slice(s) => s.first().copied().unwrap_or(TAG_NULL) } }
    pub fn json_type(&self) -> &'static str { match self.tag() { TAG_NULL => "NULL", TAG_FALSE | TAG_TRUE => "BOOLEAN", TAG_INT32 | TAG_INT64 => "INTEGER", TAG_FLOAT64 => "DOUBLE", TAG_STRING => "STRING", TAG_ARRAY => "ARRAY", TAG_OBJECT => "OBJECT", _ => "NULL" } }
    #[inline] pub fn as_bool(&self) -> Option<bool> { match self.tag() { TAG_FALSE => Some(false), TAG_TRUE => Some(true), _ => None } }
    #[inline] pub fn as_i64(&self) -> Option<i64> { match self { Self::InlineInt32(v) => Some(*v as i64),
            Self::Slice(s) => match s.first().copied() { Some(TAG_INT32) if s.len() >= 5 => Some(i32::from_le_bytes(s[1..5].try_into().unwrap()) as i64), Some(TAG_INT64) if s.len() >= 9 => Some(i64::from_le_bytes(s[1..9].try_into().unwrap())), _ => None },
            _ => None, } }
    #[inline] pub fn as_f64(&self) -> Option<f64> { self.as_i64().map(|i| i as f64).or_else(|| match self { Self::Slice(s) if s.first() == Some(&TAG_FLOAT64) && s.len() >= 9 => Some(f64::from_le_bytes(s[1..9].try_into().unwrap())), _ => None }) }
    #[inline] pub fn as_canonical_num(&self) -> Option<CanonicalNum> { self.as_i64().map(CanonicalNum::from_i64).or_else(|| self.as_f64().map(CanonicalNum::from_f64)) }
    #[inline] pub fn as_str(&self) -> Option<&'a str> { match self { Self::Slice(s) if s.first() == Some(&TAG_STRING) && s.len() >= 5 => s.get(5..5 + rd_u32(s, 1)).and_then(|b| std::str::from_utf8(b).ok()), _ => None } }
    #[inline] fn container(&self, exp: u8) -> Option<(&'a [u8], usize)> { match self { Self::Slice(s) if s.first() == Some(&exp) && s.len() >= 9 => Some((*s, rd_u32(s, 1))), _ => None } }
    #[inline] pub fn array_len(&self) -> Option<usize> { self.container(TAG_ARRAY).map(|(_, c)| c) }
    #[inline] pub fn object_len(&self) -> Option<usize> { self.container(TAG_OBJECT).map(|(_, c)| c) }
    #[inline] pub fn get_index(&self, idx: usize) -> Option<JsonbRef<'a>> { let (s, c) = self.container(TAG_ARRAY)?; (idx < c).then(|| decode_val_entry(s, 9 + idx * 5)) }
    pub fn get_field(&self, key: &str) -> Option<JsonbRef<'a>> { let (s, c) = self.container(TAG_OBJECT)?;
        let (t, mut lo, mut hi) = (key.as_bytes(), 0, c);
        while lo < hi { let m = lo + (hi - lo) / 2; match object_key_at(s, m).cmp(t) { Ordering::Equal => return Some(decode_val_entry(s, 9 + c * 8 + m * 5)), Ordering::Less => lo = m + 1, Ordering::Greater => hi = m } }
        None }
    #[inline] pub fn object_iter(&self) -> JsonbObjectIter<'a> { let (slice, count) = self.container(TAG_OBJECT).unwrap_or((&[], 0)); JsonbObjectIter { slice, count, idx: 0 } }
    #[inline] pub fn array_iter(&self) -> JsonbArrayIter<'a> { let (slice, count) = self.container(TAG_ARRAY).unwrap_or((&[], 0)); JsonbArrayIter { slice, count, idx: 0 } }
    pub fn get_by_simple_path(&self, p: &JsonPath) -> Option<JsonbRef<'a>> { if p.has_wildcard { return None; } let mut cur = *self;
        for s in &p.segments { cur = match s { PathSegment::Field(k) => cur.get_field(k)?, PathSegment::Index(i) => cur.get_index(*i)?, _ => return None }; }
        Some(cur) } pub fn extract_path(&self, p: &JsonPath) -> Option<Jsonb> {
        if !p.has_wildcard { return self.get_by_simple_path(p).map(|r| r.to_owned_jsonb()); }
        let mut m = Vec::new(); collect_matches(*self, &p.segments, &mut m);
        (!m.is_empty()).then(|| build_array_raw(&m.into_iter().map(RawNode::Borrowed).collect::<Vec<_>>())) }
    pub fn try_extract_path(&self, p: &JsonPath) -> DbResult<Option<Jsonb>> {
        let Some(out) = self.extract_path(p) else { return Ok(None); };
        if p.has_wildcard {
            validate_node(&out.0, 0).map_err(|_| DbError::InvalidJson("jsonb exceeds max depth".into()))?;
        }
        Ok(Some(out))
    }
    pub fn to_owned_jsonb(&self) -> Jsonb { match self {
            Self::InlineNull => Jsonb(Bytes::from_static(&[TAG_NULL])), Self::InlineFalse => Jsonb(Bytes::from_static(&[TAG_FALSE])),
            Self::InlineTrue => Jsonb(Bytes::from_static(&[TAG_TRUE])),
            Self::InlineInt32(v) => { let mut b = BytesMut::with_capacity(5); b.put_u8(TAG_INT32); b.put_i32_le(*v); Jsonb(b.freeze()) }
            Self::Slice(s) => Jsonb(Bytes::copy_from_slice(&s[..node_len(s)])), } }
    pub fn unquote(&self) -> String { self.as_str().map(str::to_string).unwrap_or_else(|| self.to_json_string()) }
    pub fn to_json_string(&self) -> String { serde_json::to_string(self).unwrap_or_else(|_| "null".into()) }
    pub fn to_datum(&self) -> Datum { match self.tag() {
            TAG_NULL => Datum::Null, TAG_FALSE => Datum::Bool(false), TAG_TRUE => Datum::Bool(true),
            TAG_INT32 | TAG_INT64 => Datum::Int64(self.as_i64().unwrap_or(0)), TAG_FLOAT64 => Datum::Float64(self.as_f64().unwrap_or(0.0)),
            TAG_STRING => Datum::String(self.as_str().unwrap_or("").into()), _ => Datum::Jsonb(self.to_owned_jsonb()), } }
    pub fn to_serde_value(&self) -> serde_json::Value { match self.tag() {
            TAG_NULL => serde_json::Value::Null, TAG_FALSE => serde_json::Value::Bool(false), TAG_TRUE => serde_json::Value::Bool(true),
            TAG_INT32 | TAG_INT64 => serde_json::Value::from(self.as_i64().unwrap_or(0)),
            TAG_FLOAT64 => serde_json::Number::from_f64(self.as_f64().unwrap_or(0.0)).map(serde_json::Value::Number).unwrap_or(serde_json::Value::Null),
            TAG_STRING => serde_json::Value::String(self.as_str().unwrap_or("").into()),
            TAG_ARRAY => serde_json::Value::Array(self.array_iter().map(|e| e.to_serde_value()).collect()),
            TAG_OBJECT => serde_json::Value::Object(self.object_iter().map(|(k, v)| (k.into(), v.to_serde_value())).collect()),
            _ => serde_json::Value::Null, } }
    pub fn json_length(&self) -> usize { self.array_len().or_else(|| self.object_len()).unwrap_or(1) }
    pub fn json_keys(&self) -> Option<Jsonb> { self.container(TAG_OBJECT)?; Some(Jsonb::from_serde_value(&serde_json::Value::Array(self.object_iter().map(|(k, _)| serde_json::Value::String(k.into())).collect()))) }
    pub fn json_depth(&self) -> usize { match self.tag() { TAG_ARRAY => 1 + self.array_iter().map(|e| e.json_depth()).max().unwrap_or(0), TAG_OBJECT => 1 + self.object_iter().map(|(_, v)| v.json_depth()).max().unwrap_or(0), _ => 1 } }
    pub fn contains(&self, cand: &JsonbRef<'_>) -> bool { match (self.tag(), cand.tag()) {
            (TAG_OBJECT, TAG_OBJECT) => cand.object_iter().all(|(k, cv)| self.get_field(k).is_some_and(|tv| tv.contains(&cv))),
            (TAG_ARRAY, TAG_ARRAY) => if self.array_iter().len() > 8 && cand.array_iter().len() > 8 && cand.array_iter().all(|c| !matches!(c.tag(), TAG_ARRAY | TAG_OBJECT)) {
            let set: HashSet<SemanticJsonbRef<'_>> = self.array_iter().map(SemanticJsonbRef).collect();
            cand.array_iter().all(|ce| set.contains(&SemanticJsonbRef(ce)) || self.array_iter().any(|t| t.tag() == TAG_ARRAY && t.contains(&ce)))
            } else { cand.array_iter().all(|ce| self.array_iter().any(|t| t.contains(&ce))) },
            (TAG_ARRAY, _) => self.array_iter().any(|t| t.contains(cand)), _ => self.cmp_json(cand) == Ordering::Equal, } }
    pub fn overlaps(&self, o: &JsonbRef<'_>) -> bool { match (self.tag(), o.tag()) {
            (TAG_ARRAY, TAG_ARRAY) => if self.array_iter().len() > 8 && o.array_iter().len() > 8 {
            let set: HashSet<SemanticJsonbRef<'_>> = o.array_iter().map(SemanticJsonbRef).collect();
            self.array_iter().any(|ae| set.contains(&SemanticJsonbRef(ae)))
            } else { self.array_iter().any(|ae| o.array_iter().any(|be| ae.cmp_json(&be) == Ordering::Equal)) },
            (TAG_OBJECT, TAG_OBJECT) => self.object_iter().any(|(k, v)| o.get_field(k).is_some_and(|ov| v.cmp_json(&ov) == Ordering::Equal)),
            (TAG_ARRAY, _) => self.array_iter().any(|ae| ae.cmp_json(o) == Ordering::Equal),
            (_, TAG_ARRAY) => o.array_iter().any(|be| self.cmp_json(&be) == Ordering::Equal), _ => self.cmp_json(o) == Ordering::Equal, } }
    pub fn cmp_json(&self, o: &JsonbRef<'_>) -> Ordering {
        let prec = |t| match t { TAG_NULL => 0u8, TAG_INT32 | TAG_INT64 | TAG_FLOAT64 => 1, TAG_STRING => 2, TAG_OBJECT => 3, TAG_ARRAY => 4, TAG_FALSE | TAG_TRUE => 5, _ => 0 };
        let (pa, pb) = (prec(self.tag()), prec(o.tag())); if pa != pb { return pa.cmp(&pb); } match pa {
            1 => self.as_canonical_num().cmp(&o.as_canonical_num()), 2 => self.as_str().unwrap_or("").cmp(o.as_str().unwrap_or("")),
            3 => { let (a, b) = (self.object_iter(), o.object_iter()); let (la, lb) = (a.len(), b.len()); for ((ka, va), (kb, vb)) in a.zip(b) { let c = ka.cmp(kb).then_with(|| va.cmp_json(&vb)); if c != Ordering::Equal { return c; } } la.cmp(&lb) }
            4 => { let (a, b) = (self.array_iter(), o.array_iter()); let (la, lb) = (a.len(), b.len()); for (va, vb) in a.zip(b) { let c = va.cmp_json(&vb); if c != Ordering::Equal { return c; } } la.cmp(&lb) }
            5 => self.as_bool().cmp(&o.as_bool()), _ => Ordering::Equal, } } pub fn hash_semantic<H: Hasher>(&self, s: &mut H) {
        match self.tag() { TAG_NULL => 0u8.hash(s), TAG_FALSE | TAG_TRUE => { 1u8.hash(s); self.as_bool().hash(s); }
            TAG_INT32 | TAG_INT64 | TAG_FLOAT64 => { 2u8.hash(s); self.as_canonical_num().hash(s); }
            TAG_STRING => { 3u8.hash(s); self.as_str().hash(s); }
            TAG_ARRAY => { 4u8.hash(s); let es = self.array_iter(); es.len().hash(s); for e in es { e.hash_semantic(s); } }
            TAG_OBJECT => { 5u8.hash(s); let es = self.object_iter(); es.len().hash(s); for (k, v) in es { k.hash(s); v.hash_semantic(s); } }
            _ => 0u8.hash(s), } }
    #[inline] fn raw_eq(&self, o: &Self) -> bool { match (self, o) {
            (Self::InlineNull, Self::InlineNull) | (Self::InlineFalse, Self::InlineFalse) | (Self::InlineTrue, Self::InlineTrue) => true,
            (Self::InlineInt32(a), Self::InlineInt32(b)) => a == b,
            (Self::Slice(a), Self::Slice(b)) => { let (la, lb) = (node_len(a), node_len(b)); la == lb && a[..la] == b[..lb] } _ => false, }
        } }
impl Serialize for JsonbRef<'_> { fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> { match self.tag() {
            TAG_NULL => s.serialize_unit(), TAG_FALSE => s.serialize_bool(false), TAG_TRUE => s.serialize_bool(true),
            TAG_INT32 | TAG_INT64 => s.serialize_i64(self.as_i64().unwrap_or(0)), TAG_FLOAT64 => s.serialize_f64(self.as_f64().unwrap_or(0.0)),
            TAG_STRING => s.serialize_str(self.as_str().unwrap_or("")),
            TAG_ARRAY => { let es = self.array_iter(); let mut sq = s.serialize_seq(Some(es.len()))?; for e in es { sq.serialize_element(&e)?; } sq.end() }
            TAG_OBJECT => { let es = self.object_iter(); let mut m = s.serialize_map(Some(es.len()))?; for (k, v) in es { m.serialize_entry(k, &v)?; } m.end() }
            _ => s.serialize_unit(), } } }
fn validate_node(s: &[u8], depth: usize) -> DbResult<usize> { let cor = |m: &str| DbError::Corruption(m.into());
    if depth > MAX_JSONB_DEPTH { return Err(cor("jsonb exceeds max depth")); } match *s.first().ok_or_else(|| cor("empty jsonb node"))? {
        TAG_NULL | TAG_FALSE | TAG_TRUE => Ok(1), TAG_INT32 => (s.len() >= 5).then_some(5).ok_or_else(|| cor("truncated jsonb int32")),
        TAG_INT64 | TAG_FLOAT64 => (s.len() >= 9).then_some(9).ok_or_else(|| cor("truncated jsonb 64-bit num")), TAG_STRING => {
            if s.len() < 5 { return Err(cor("truncated jsonb string")); }
            let end = 5usize.checked_add(rd_u32(s, 1)).ok_or_else(|| cor("jsonb string overflow"))?;
            std::str::from_utf8(s.get(5..end).ok_or_else(|| cor("jsonb string out of bounds"))?).map_err(|_| cor("jsonb string invalid utf8"))?;
            Ok(end) } tag @ (TAG_ARRAY | TAG_OBJECT) => { if s.len() < 9 { return Err(cor("truncated jsonb container")); }
            let (cnt, tot) = (rd_u32(s, 1), rd_u32(s, 5)); if tot < 9 || tot > s.len() { return Err(cor("invalid jsonb container size")); }
            let body = &s[..tot];
            let kbytes = if tag == TAG_OBJECT { cnt.checked_mul(8).ok_or_else(|| cor("keydir overflow"))? } else { 0 };
            let vdir = 9usize.checked_add(kbytes).ok_or_else(|| cor("keydir overflow"))?;
            let vdir_end = vdir.checked_add(cnt.checked_mul(5).ok_or_else(|| cor("valdir overflow"))?).ok_or_else(|| cor("valdir overflow"))?;
            if vdir_end > tot { return Err(cor("jsonb dir out of bounds")); } let mut cursor = vdir_end; if tag == TAG_OBJECT {
            let mut prev: Option<&[u8]> = None; for i in 0..cnt { let (ko, kl) = (rd_u32(body, 9 + i * 8), rd_u32(body, 13 + i * 8));
            let ke = ko.checked_add(kl).ok_or_else(|| cor("key offset overflow"))?;
            if ko < cursor || ke > tot { return Err(cor("jsonb key out of bounds or overlapping")); } let k = &body[ko..ke];
            std::str::from_utf8(k).map_err(|_| cor("jsonb key invalid utf8"))?;
            if prev.is_some_and(|pk| k <= pk) { return Err(cor("jsonb object keys unsorted or duplicate")); } prev = Some(k); cursor = ke; }
            } for i in 0..cnt { let ep = vdir + i * 5; if !matches!(body[ep], TAG_NULL | TAG_FALSE | TAG_TRUE | TAG_INT32) {
            let vo = rd_u32(body, ep + 1);
            if vo < cursor || vo >= tot || body[vo] != body[ep] { return Err(cor("jsonb value ref invalid or overlapping")); }
            let ve = vo.checked_add(validate_node(&body[vo..], depth + 1)?).ok_or_else(|| cor("jsonb value end overflow"))?;
            if ve > tot { return Err(cor("jsonb value exceeds container bounds")); } cursor = ve; } } Ok(tot) }
        o => Err(DbError::Corruption(format!("unknown jsonb tag {o}"))), } }
#[inline] fn object_key_at(s: &[u8], i: usize) -> &[u8] { let p = 9 + i * 8; let o = rd_u32(s, p); &s[o..o + rd_u32(s, p + 4)] }
#[inline] fn decode_val_entry(p: &[u8], ep: usize) -> JsonbRef<'_> { let d = u32::from_le_bytes(p[ep + 1..ep + 5].try_into().unwrap());
    match p[ep] { TAG_NULL => JsonbRef::InlineNull, TAG_FALSE => JsonbRef::InlineFalse, TAG_TRUE => JsonbRef::InlineTrue, TAG_INT32 => JsonbRef::InlineInt32(d as i32), _ => JsonbRef::Slice(&p[d as usize..]) }
    }
#[inline] fn node_len(s: &[u8]) -> usize {
    match s.first().copied() { Some(TAG_NULL | TAG_FALSE | TAG_TRUE) => 1, Some(TAG_INT32) => 5, Some(TAG_INT64 | TAG_FLOAT64) => 9, Some(TAG_STRING) => 5 + rd_u32(s, 1), Some(TAG_ARRAY | TAG_OBJECT) => rd_u32(s, 5), _ => s.len() }
    }
fn write_container<V>(tag: u8, keys: Option<&[&str]>, vals: &[V], out: &mut BytesMut, mut wf: impl FnMut(&V, usize, usize, &mut BytesMut)) {
    let (st, cnt) = (out.len(), vals.len()); out.put_u8(tag); out.put_u32_le(cnt as u32); out.put_u32_le(0);
    let kdir = out.len(); if keys.is_some() { out.resize(kdir + cnt * 8, 0); } let vdir = out.len(); out.resize(vdir + cnt * 5, 0);
    if let Some(ks) = keys { for (i, k) in ks.iter().enumerate() {
            let (ko, kl, p) = ((out.len() - st) as u32, k.len() as u32, kdir + i * 8);
            out.put_slice(k.as_bytes()); out[p..p + 4].copy_from_slice(&ko.to_le_bytes()); out[p + 4..p + 8].copy_from_slice(&kl.to_le_bytes());
            } } for (i, v) in vals.iter().enumerate() { wf(v, st, vdir + i * 5, out); }
    let tot = (out.len() - st) as u32; out[st + 5..st + 9].copy_from_slice(&tot.to_le_bytes()); }
fn check_serde_depth(val: &serde_json::Value, depth: usize) -> DbResult<()> {
    if depth > MAX_JSONB_DEPTH {
        return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
    }
    match val {
        serde_json::Value::Array(a) => {
            for e in a { check_serde_depth(e, depth + 1)?; }
        }
        serde_json::Value::Object(m) => {
            for (_, v) in m { check_serde_depth(v, depth + 1)?; }
        }
        _ => {}
    }
    Ok(())
}
fn encode_serde_value(val: &serde_json::Value, out: &mut BytesMut) { match val {
        serde_json::Value::Null => out.put_u8(TAG_NULL), serde_json::Value::Bool(b) => out.put_u8(if *b { TAG_TRUE } else { TAG_FALSE }),
        serde_json::Value::Number(n) => if let Some(i) = n.as_i64() {
            if let Ok(v) = i32::try_from(i) { out.put_u8(TAG_INT32); out.put_i32_le(v); } else { out.put_u8(TAG_INT64); out.put_i64_le(i); }
            } else { out.put_u8(TAG_FLOAT64); out.put_f64_le(n.as_f64().unwrap_or(0.0)); },
        serde_json::Value::String(s) => { out.put_u8(TAG_STRING); out.put_u32_le(s.len() as u32); out.put_slice(s.as_bytes()); }
        serde_json::Value::Array(a) => write_container(TAG_ARRAY, None, a, out, enc_val_dir), serde_json::Value::Object(m) => {
            let (ks, vs): (Vec<_>, Vec<_>) = m.iter().map(|(k, v)| (k.as_str(), v)).collect::<BTreeMap<_, _>>().into_iter().unzip();
            write_container(TAG_OBJECT, Some(&ks), &vs, out, |v, st, ep, o| enc_val_dir(v, st, ep, o)); } } }
fn enc_val_dir(val: &serde_json::Value, st: usize, ep: usize, out: &mut BytesMut) { match val {
        serde_json::Value::Null => out[ep] = TAG_NULL, serde_json::Value::Bool(b) => out[ep] = if *b { TAG_TRUE } else { TAG_FALSE },
        serde_json::Value::Number(n) if n.as_i64().and_then(|i| i32::try_from(i).ok()).is_some() => { out[ep] = TAG_INT32; out[ep + 1..ep + 5].copy_from_slice(&(n.as_i64().unwrap() as i32 as u32).to_le_bytes()); }
        _ => { let vo = (out.len() - st) as u32; encode_serde_value(val, out); out[ep] = out[st + vo as usize]; out[ep + 1..ep + 5].copy_from_slice(&vo.to_le_bytes()); }
        } }
#[inline]
fn canonical_json_int(r: JsonbRef<'_>) -> Option<i64> {
    if let Some(i) = r.as_i64() {
        return Some(i);
    }
    if r.tag() == TAG_FLOAT64 {
        let f = r.as_f64()?;
        if f == 0.0 {
            return Some(0);
        }
        if f.is_finite() && f.fract() == 0.0 && f >= (i64::MIN as f64) && f < 9_223_372_036_854_775_808.0 {
            return Some(f as i64);
        }
    }
    None
}
fn encode_canonical_key_ref(r: JsonbRef<'_>, out: &mut BytesMut) {
    match r.tag() {
        TAG_NULL => out.put_u8(TAG_NULL),
        TAG_FALSE => out.put_u8(TAG_FALSE),
        TAG_TRUE => out.put_u8(TAG_TRUE),
        TAG_INT32 | TAG_INT64 | TAG_FLOAT64 => {
            if let Some(i) = canonical_json_int(r) {
                if let Ok(v) = i32::try_from(i) {
                    out.put_u8(TAG_INT32);
                    out.put_i32_le(v);
                } else {
                    out.put_u8(TAG_INT64);
                    out.put_i64_le(i);
                }
            } else {
                let f = r.as_f64().unwrap_or(0.0);
                let norm = if f == 0.0 { 0.0 } else { f };
                out.put_u8(TAG_FLOAT64);
                out.put_f64_le(norm);
            }
        }
        TAG_STRING => {
            let s = r.as_str().unwrap_or("");
            out.put_u8(TAG_STRING);
            out.put_u32_le(s.len() as u32);
            out.put_slice(s.as_bytes());
        }
        TAG_ARRAY => {
            let vals: Vec<JsonbRef<'_>> = r.array_iter().collect();
            write_container(TAG_ARRAY, None, &vals, out, enc_canonical_key_dir);
        }
        TAG_OBJECT => {
            let (ks, vs): (Vec<&str>, Vec<JsonbRef<'_>>) = r.object_iter().unzip();
            write_container(TAG_OBJECT, Some(&ks), &vs, out, enc_canonical_key_dir);
        }
        _ => out.put_u8(TAG_NULL),
    }
}
fn enc_canonical_key_dir(r: &JsonbRef<'_>, st: usize, ep: usize, out: &mut BytesMut) {
    match r.tag() {
        TAG_NULL => out[ep] = TAG_NULL,
        TAG_FALSE => out[ep] = TAG_FALSE,
        TAG_TRUE => out[ep] = TAG_TRUE,
        TAG_INT32 | TAG_INT64 | TAG_FLOAT64 if canonical_json_int(*r).and_then(|i| i32::try_from(i).ok()).is_some() => {
            let v = canonical_json_int(*r).unwrap() as i32;
            out[ep] = TAG_INT32;
            out[ep + 1..ep + 5].copy_from_slice(&(v as u32).to_le_bytes());
        }
        _ => {
            let vo = (out.len() - st) as u32;
            encode_canonical_key_ref(*r, out);
            out[ep] = out[st + vo as usize];
            out[ep + 1..ep + 5].copy_from_slice(&vo.to_le_bytes());
        }
    }
}
fn collect_matches<'a>(cur: JsonbRef<'a>, segs: &[PathSegment], out: &mut Vec<JsonbRef<'a>>) {
    let Some((first, rest)) = segs.split_first() else { out.push(cur); return; }; match first {
        PathSegment::Field(k) => if let Some(n) = cur.get_field(k) { collect_matches(n, rest, out); },
        PathSegment::Index(i) => if let Some(n) = cur.get_index(*i) { collect_matches(n, rest, out); },
        PathSegment::WildcardArray => for e in cur.array_iter() { collect_matches(e, rest, out); },
        PathSegment::WildcardObject => for (_, v) in cur.object_iter() { collect_matches(v, rest, out); }, } }
fn extract_leaves_rec(n: JsonbRef<'_>, p: &mut String, d: usize, md: usize, excl: &[String], out: &mut BTreeSet<JsonLeaf>) {
    if d > md || excl.iter().any(|x| x == p.as_str()) { return; } let prev = p.len(); match n.tag() {
        TAG_OBJECT => {
            if d > 0 { out.insert((p.clone(), CanonicalJsonVal::Container)); }
            for (k, v) in n.object_iter() { push_escaped_path_key(p, k); extract_leaves_rec(v, p, d + 1, md, excl, out); p.truncate(prev); }
        }
        TAG_ARRAY => {
            if d > 0 { out.insert((p.clone(), CanonicalJsonVal::Container)); }
            p.push_str("[*]"); for e in n.array_iter() { extract_leaves_rec(e, p, d + 1, md, excl, out); } p.truncate(prev);
        }
        _ => if let Some(leaf) = CanonicalJsonVal::from_jsonb_ref(&n) { out.insert((p.clone(), leaf)); }, } }
#[allow(clippy::too_many_arguments)]
fn diff_leaves_rec(old: JsonbRef<'_>, new: JsonbRef<'_>, p: &mut String, d: usize, md: usize, excl: &[String], oo: &mut BTreeSet<JsonLeaf>, no: &mut BTreeSet<JsonLeaf>) {
    if d > md || excl.iter().any(|x| x == p.as_str()) || old.raw_eq(&new) { return; }
    if old.tag() == TAG_OBJECT && new.tag() == TAG_OBJECT {
        let (mut oi, mut ni, prev) = (old.object_iter().peekable(), new.object_iter().peekable(), p.len());
        let push_e = |k: &str, v: JsonbRef<'_>, p: &mut String, o: &mut BTreeSet<JsonLeaf>| { push_escaped_path_key(p, k); extract_leaves_rec(v, p, d + 1, md, excl, o); p.truncate(prev); };
        loop { match (oi.peek().copied(), ni.peek().copied()) { (Some((ok, ov)), Some((nk, nv))) => match ok.cmp(nk) {
            Ordering::Equal => { if !ov.raw_eq(&nv) { push_escaped_path_key(p, ok); diff_leaves_rec(ov, nv, p, d + 1, md, excl, oo, no); p.truncate(prev); } oi.next(); ni.next(); }
            Ordering::Less => { push_e(ok, ov, p, oo); oi.next(); } Ordering::Greater => { push_e(nk, nv, p, no); ni.next(); } },
            (Some((ok, ov)), None) => { push_e(ok, ov, p, oo); oi.next(); } (None, Some((nk, nv))) => { push_e(nk, nv, p, no); ni.next(); }
            (None, None) => break, } } return; } extract_leaves_rec(old, p, d, md, excl, oo); extract_leaves_rec(new, p, d, md, excl, no); }
#[derive(Clone, Copy)] enum Mode { Set, Insert, Replace, Remove, ArrayAppend } enum RawNode<'a> { Borrowed(JsonbRef<'a>), Owned(Jsonb) }
impl RawNode<'_> { fn as_ref(&self) -> JsonbRef<'_> { match self { Self::Borrowed(r) => *r, Self::Owned(j) => j.as_ref() } } }
fn modify_jsonb(cur: JsonbRef<'_>, segs: &[PathSegment], nv: Option<JsonbRef<'_>>, mode: Mode) -> Option<Jsonb> {
    let Some((first, rest)) = segs.split_first() else { return match mode { Mode::Set | Mode::Replace => nv.map(|v| v.to_owned_jsonb()),
            Mode::ArrayAppend => {
            let mut es: Vec<RawNode<'_>> = if cur.tag() == TAG_ARRAY { cur.array_iter().map(RawNode::Borrowed).collect() } else { vec![RawNode::Borrowed(cur)] };
            es.push(RawNode::Borrowed(nv?)); Some(build_array_raw(&es)) } _ => None, }; }; match (cur.tag(), first) {
        (TAG_OBJECT, PathSegment::Field(tk)) => {
            let mut es: Vec<(&str, RawNode<'_>)> = cur.object_iter().map(|(k, v)| (k, RawNode::Borrowed(v))).collect();
            let pos = es.binary_search_by(|(k, _)| k.cmp(&tk.as_str())); if rest.is_empty() && !matches!(mode, Mode::ArrayAppend) {
            match (pos, mode) { (Ok(i), Mode::Set | Mode::Replace) => es[i].1 = RawNode::Borrowed(nv?),
            (Err(i), Mode::Set | Mode::Insert) => es.insert(i, (tk.as_str(), RawNode::Borrowed(nv?))),
            (Ok(i), Mode::Remove) => { es.remove(i); } _ => return None, }
            } else { let i = pos.ok()?; es[i].1 = RawNode::Owned(modify_jsonb(es[i].1.as_ref(), rest, nv, mode)?); }
            let (ks, vs): (Vec<_>, Vec<_>) = es.into_iter().unzip(); let mut out = BytesMut::with_capacity(9 + ks.len() * 24);
            write_container(TAG_OBJECT, Some(&ks), &vs, &mut out, |v, st, ep, o| enc_ref_dir(v.as_ref(), st, ep, o));
            Some(Jsonb(out.freeze())) } (TAG_ARRAY, PathSegment::Index(idx)) => {
            let mut es: Vec<RawNode<'_>> = cur.array_iter().map(RawNode::Borrowed).collect();
            if rest.is_empty() && !matches!(mode, Mode::ArrayAppend) { let ex = *idx < es.len(); match mode {
            Mode::Set | Mode::Replace if ex => es[*idx] = RawNode::Borrowed(nv?),
            Mode::Set | Mode::Insert if !ex => es.push(RawNode::Borrowed(nv?)), Mode::Remove if ex => { es.remove(*idx); } _ => return None,
            } } else { es[*idx] = RawNode::Owned(modify_jsonb(es.get(*idx)?.as_ref(), rest, nv, mode)?); } Some(build_array_raw(&es)) }
        _ => None, } }
fn build_array_raw(es: &[RawNode<'_>]) -> Jsonb { let mut o = BytesMut::with_capacity(9 + es.len() * 16);
    write_container(TAG_ARRAY, None, es, &mut o, |v, st, ep, o| enc_ref_dir(v.as_ref(), st, ep, o)); Jsonb(o.freeze()) }
fn enc_ref_dir(r: JsonbRef<'_>, st: usize, ep: usize, out: &mut BytesMut) { match r {
        JsonbRef::InlineNull => out[ep] = TAG_NULL, JsonbRef::InlineFalse => out[ep] = TAG_FALSE, JsonbRef::InlineTrue => out[ep] = TAG_TRUE,
        JsonbRef::InlineInt32(v) => { out[ep] = TAG_INT32; out[ep + 1..ep + 5].copy_from_slice(&(v as u32).to_le_bytes()); }
        JsonbRef::Slice(s) => match s.first().copied().unwrap_or(TAG_NULL) { t @ (TAG_NULL | TAG_FALSE | TAG_TRUE) => out[ep] = t,
            TAG_INT32 if s.len() >= 5 => { out[ep] = TAG_INT32; out[ep + 1..ep + 5].copy_from_slice(&s[1..5]); }
            tag => { let (l, vo) = (node_len(s), (out.len() - st) as u32); out.put_slice(&s[..l]); out[ep] = tag; out[ep + 1..ep + 5].copy_from_slice(&vo.to_le_bytes()); }
            }, } }
fn merge_patch(t: &mut serde_json::Value, p: serde_json::Value, depth: usize) -> DbResult<()> {
    if depth > MAX_JSONB_DEPTH {
        return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
    }
    if let serde_json::Value::Object(pm) = p {
        if !t.is_object() { *t = serde_json::Value::Object(Default::default()); }
        let tm = t.as_object_mut().unwrap();
        for (k, v) in pm {
            if v.is_null() { tm.remove(&k); }
            else { merge_patch(tm.entry(k).or_insert(serde_json::Value::Null), v, depth + 1)?; }
        }
    } else { *t = p; }
    Ok(())
}
