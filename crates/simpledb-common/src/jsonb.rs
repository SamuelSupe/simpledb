use crate::error::{DbError, DbResult};
use crate::fnv1a_64;
use crate::types::{CanonicalNum, Datum};
use bytes::{BufMut, Bytes, BytesMut};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};

pub(crate) const TAG_NULL: u8 = 0;
pub(crate) const TAG_FALSE: u8 = 1;
pub(crate) const TAG_TRUE: u8 = 2;
pub(crate) const TAG_INT32: u8 = 3;
pub(crate) const TAG_INT64: u8 = 4;
pub(crate) const TAG_FLOAT64: u8 = 5;
pub(crate) const TAG_STRING: u8 = 6;
pub(crate) const TAG_ARRAY: u8 = 7;
pub(crate) const TAG_OBJECT: u8 = 8;
pub(crate) const MAX_JSONB_DEPTH: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Jsonb(Bytes);

#[derive(Debug, Clone, Copy)]
pub enum JsonbRef<'a> {
    InlineNull,
    InlineFalse,
    InlineTrue,
    InlineInt32(i32),
    Slice(&'a [u8]),
}

#[derive(Debug, Clone, Copy)]
pub struct SemanticJsonbRef<'a>(pub JsonbRef<'a>);
impl PartialEq for SemanticJsonbRef<'_> {
    fn eq(&self, o: &Self) -> bool {
        self.0.cmp_json(&o.0) == Ordering::Equal
    }
}
impl Eq for SemanticJsonbRef<'_> {}
impl PartialOrd for SemanticJsonbRef<'_> {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for SemanticJsonbRef<'_> {
    fn cmp(&self, o: &Self) -> Ordering {
        self.0.cmp_json(&o.0)
    }
}
impl Hash for SemanticJsonbRef<'_> {
    fn hash<H: Hasher>(&self, s: &mut H) {
        self.0.hash_semantic(s);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PathSegment {
    Field(String),
    Index(usize),
    WildcardArray,
    WildcardObject,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JsonPath {
    pub raw: String,
    pub segments: Vec<PathSegment>,
    pub has_wildcard: bool,
}

fn push_escaped_path_key(out: &mut String, k: &str) {
    out.push('.');
    if !k.is_empty()
        && k.trim() == k
        && !k
            .bytes()
            .any(|b| matches!(b, b'.' | b'[' | b']' | b'"' | b'\\' | b'*') || b.is_ascii_control())
    {
        out.push_str(k);
        return;
    }
    out.push('"');
    for ch in k.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
}

// BUG-50: parse 4 ASCII hex digits safely without slicing mid-UTF-8 char boundary.
fn parse_hex4(bytes: &[u8], start: usize) -> Option<u16> {
    let sl = bytes.get(start..start + 4)?;
    let mut v = 0u16;
    for &b in sl {
        let d = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            b'A'..=b'F' => b - b'A' + 10,
            _ => return None,
        };
        v = (v << 4) | u16::from(d);
    }
    Some(v)
}

impl JsonPath {
    pub fn parse(raw: &str) -> DbResult<Self> {
        let (s, bad) = (raw.trim(), |m: &str| {
            DbError::InvalidJson(format!("{m}: {raw}"))
        });
        if !s.starts_with('$') {
            return Err(bad("JSON path must start with '$'"));
        }
        let (bytes, mut i, mut segments, mut has_wildcard) = (s.as_bytes(), 1, Vec::new(), false);
        while i < bytes.len() {
            match bytes[i] {
                b'.' => {
                    i += 1;
                    if i >= bytes.len() {
                        return Err(bad("trailing '.' in JSON path"));
                    }
                    if bytes[i] == b'*' {
                        has_wildcard = true;
                        segments.push(PathSegment::WildcardObject);
                        i += 1;
                    } else if bytes[i] == b'"' {
                        i += 1;
                        let (mut k, mut closed) = (String::new(), false);
                        while i < bytes.len() {
                            if bytes[i] == b'"' {
                                i += 1;
                                closed = true;
                                break;
                            }
                            if bytes[i] == b'\\' {
                                i += 1;
                                if i >= bytes.len() {
                                    return Err(bad("unterminated escape in JSON path"));
                                }
                                // BUG-50: strict JSON escapes + safe hex4 + UTF-16 surrogate pairs.
                                match bytes[i] {
                                    b'n' => {
                                        k.push('\n');
                                        i += 1;
                                    }
                                    b'r' => {
                                        k.push('\r');
                                        i += 1;
                                    }
                                    b't' => {
                                        k.push('\t');
                                        i += 1;
                                    }
                                    b'b' => {
                                        k.push('\x08');
                                        i += 1;
                                    }
                                    b'f' => {
                                        k.push('\x0c');
                                        i += 1;
                                    }
                                    b'"' | b'\\' | b'/' => {
                                        k.push(bytes[i] as char);
                                        i += 1;
                                    }
                                    b'u' => {
                                        let u1 = parse_hex4(bytes, i + 1)
                                            .ok_or_else(|| bad("invalid \\uXXXX escape"))?;
                                        i += 5;
                                        if (0xD800..=0xDBFF).contains(&u1) {
                                            if bytes.get(i..i + 2) != Some(b"\\u") {
                                                return Err(bad("unpaired high surrogate"));
                                            }
                                            let u2 = parse_hex4(bytes, i + 2)
                                                .filter(|u| (0xDC00..=0xDFFF).contains(u))
                                                .ok_or_else(|| bad("invalid low surrogate"))?;
                                            i += 6;
                                            let cp = 0x10000
                                                + ((u32::from(u1) - 0xD800) << 10)
                                                + (u32::from(u2) - 0xDC00);
                                            k.push(
                                                char::from_u32(cp)
                                                    .ok_or_else(|| bad("invalid surrogate pair"))?,
                                            );
                                        } else {
                                            k.push(
                                                char::from_u32(u32::from(u1))
                                                    .ok_or_else(|| bad("invalid \\uXXXX escape"))?,
                                            );
                                        }
                                    }
                                    _ => return Err(bad("invalid escape sequence in JSON path")),
                                }
                                continue;
                            }
                            let ch = s[i..].chars().next().unwrap();
                            k.push(ch);
                            i += ch.len_utf8();
                        }
                        if !closed {
                            return Err(bad("unclosed quoted key in JSON path"));
                        }
                        segments.push(PathSegment::Field(k));
                    } else {
                        let st = i;
                        while i < bytes.len() && !matches!(bytes[i], b'.' | b'[') {
                            i += 1;
                        }
                        if st == i {
                            return Err(bad("empty field segment in JSON path"));
                        }
                        segments.push(PathSegment::Field(s[st..i].into()));
                    }
                }
                b'[' => {
                    let st = i + 1;
                    i = st;
                    while i < bytes.len() && bytes[i] != b']' {
                        i += 1;
                    }
                    if i >= bytes.len() {
                        return Err(bad("unclosed '[' in JSON path"));
                    }
                    let inn = s[st..i].trim();
                    i += 1;
                    if inn == "*" {
                        has_wildcard = true;
                        segments.push(PathSegment::WildcardArray);
                    } else {
                        segments.push(PathSegment::Index(
                            inn.parse()
                                .map_err(|_| bad(&format!("invalid array index '{inn}'")))?,
                        ));
                    }
                }
                o => {
                    return Err(bad(&format!(
                        "unexpected char '{}' in JSON path",
                        o as char
                    )));
                }
            }
        }
        Ok(Self {
            raw: s.into(),
            segments,
            has_wildcard,
        })
    }

    pub fn normalized_inverted_path(&self) -> String {
        let mut out = String::from("$");
        for seg in &self.segments {
            match seg {
                PathSegment::Field(k) => push_escaped_path_key(&mut out, k),
                PathSegment::Index(_) | PathSegment::WildcardArray => out.push_str("[*]"),
                PathSegment::WildcardObject => out.push_str(".*"),
            }
        }
        out
    }
}

pub type JsonLeaf = (String, CanonicalJsonVal);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CanonicalJsonVal {
    Null,
    Bool(bool),
    Number(CanonicalNum),
    String(String),
    Container,
}

impl CanonicalJsonVal {
    pub fn number(v: f64) -> Self {
        Self::Number(CanonicalNum::from_f64(v))
    }
    pub fn from_i64(v: i64) -> Self {
        Self::Number(CanonicalNum::from_i64(v))
    }
    pub fn from_datum(d: &Datum) -> Option<Self> {
        match d {
            Datum::Null => Some(Self::Null),
            Datum::Bool(b) => Some(Self::Bool(*b)),
            Datum::Int64(i) => Some(Self::from_i64(*i)),
            Datum::Float64(f) if f.is_finite() => Some(Self::number(*f)),
            Datum::Decimal(dec) => Some(Self::Number(CanonicalNum::from_decimal(*dec))),
            Datum::String(s) => Some(Self::String(s.clone())),
            Datum::Jsonb(j) => Self::from_jsonb_ref(&j.as_ref()),
            _ => None,
        }
    }
    pub fn from_jsonb_ref(r: &JsonbRef<'_>) -> Option<Self> {
        match r.tag() {
            TAG_NULL => Some(Self::Null),
            TAG_FALSE => Some(Self::Bool(false)),
            TAG_TRUE => Some(Self::Bool(true)),
            TAG_INT32 | TAG_INT64 => Some(Self::from_i64(r.as_i64()?)),
            TAG_FLOAT64 => Some(Self::number(r.as_f64()?)),
            TAG_STRING => Some(Self::String(r.as_str()?.into())),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
pub struct JsonbObjectIter<'a> {
    slice: &'a [u8],
    count: usize,
    idx: usize,
}
impl<'a> Iterator for JsonbObjectIter<'a> {
    type Item = (&'a str, JsonbRef<'a>);
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        (self.idx < self.count).then(|| {
            let i = self.idx;
            self.idx += 1;
            (
                std::str::from_utf8(object_key_at(self.slice, i)).unwrap_or(""),
                decode_val_entry(self.slice, 9 + self.count * 8 + i * 5),
            )
        })
    }
    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let r = self.count - self.idx;
        (r, Some(r))
    }
}
impl ExactSizeIterator for JsonbObjectIter<'_> {}

#[derive(Clone, Copy)]
pub struct JsonbArrayIter<'a> {
    slice: &'a [u8],
    count: usize,
    idx: usize,
}
impl<'a> Iterator for JsonbArrayIter<'a> {
    type Item = JsonbRef<'a>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        (self.idx < self.count).then(|| {
            let i = self.idx;
            self.idx += 1;
            decode_val_entry(self.slice, 9 + i * 5)
        })
    }
    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let r = self.count - self.idx;
        (r, Some(r))
    }
}
impl ExactSizeIterator for JsonbArrayIter<'_> {}

impl Jsonb {
    pub fn null() -> Self {
        Self(Bytes::from_static(&[TAG_NULL]))
    }
    pub fn from_bytes(b: Bytes) -> DbResult<Self> {
        if validate_node(&b, 0)? != b.len() {
            return Err(DbError::Corruption(
                "trailing bytes in jsonb payload".into(),
            ));
        }
        Ok(Self(b))
    }
    #[inline]
    pub fn from_trusted_bytes(b: Bytes) -> Self {
        Self(b)
    }
    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    #[inline]
    pub fn as_ref(&self) -> JsonbRef<'_> {
        JsonbRef::Slice(&self.0)
    }
    pub fn from_json_str(s: &str) -> DbResult<Self> {
        Self::try_from_serde_value(
            &serde_json::from_str(s).map_err(|e| DbError::InvalidJson(e.to_string()))?,
        )
    }
    pub fn try_from_serde_value(v: &serde_json::Value) -> DbResult<Self> {
        let mut b = BytesMut::new();
        encode_serde_value(v, &mut b, 0, Some(MAX_JSONB_DEPTH))?;
        Ok(Self(b.freeze()))
    }
    pub fn from_serde_value(v: &serde_json::Value) -> Self {
        let mut b = BytesMut::new();
        let _ = encode_serde_value(v, &mut b, 0, None);
        Self(b.freeze())
    }
    pub fn fingerprint(&self) -> u64 {
        fnv1a_64(&self.0)
    }
    pub fn canonicalize_for_key(&self) -> Jsonb {
        let mut out = BytesMut::with_capacity(self.0.len());
        encode_canonical_key_ref(self.as_ref(), &mut out);
        Jsonb(out.freeze())
    }
    pub fn extract_leaves(&self, max_d: usize, excl: &[String]) -> BTreeSet<JsonLeaf> {
        let (mut m, mut p) = (HashMap::new(), String::from("$"));
        extract_leaves_map(self.as_ref(), &mut p, 0, max_d, excl, &mut m);
        m.into_iter()
            .flat_map(|(k, vs)| vs.into_iter().map(move |v| (k.clone(), v)))
            .collect()
    }
    pub fn diff_leaves(
        old: &Jsonb,
        new: &Jsonb,
        max_d: usize,
        excl: &[String],
    ) -> (Vec<JsonLeaf>, Vec<JsonLeaf>) {
        if old.0 == new.0 {
            return (Vec::new(), Vec::new());
        }
        let (mut del, mut ins, mut p) = (Vec::new(), Vec::new(), String::from("$"));
        diff_leaves_rec(
            old.as_ref(),
            new.as_ref(),
            &mut p,
            0,
            max_d,
            excl,
            &mut del,
            &mut ins,
        );
        del.sort();
        ins.sort();
        (del, ins)
    }
    fn apply_mod(&self, p: &JsonPath, v: Option<&Jsonb>, mode: Mode) -> DbResult<Jsonb> {
        if p.has_wildcard {
            return Err(DbError::InvalidJson(format!(
                "wildcards not permitted in path: {}",
                p.raw
            )));
        }
        let Some(out) = modify_jsonb(self.as_ref(), &p.segments, v.map(Jsonb::as_ref), mode) else {
            return Ok(self.clone());
        };
        if out.as_ref().json_depth() > MAX_JSONB_DEPTH + 1 {
            return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
        }
        Ok(out)
    }
    pub fn json_set(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> {
        self.apply_mod(p, Some(v), Mode::Set)
    }
    pub fn json_insert(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> {
        self.apply_mod(p, Some(v), Mode::Insert)
    }
    pub fn json_replace(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> {
        self.apply_mod(p, Some(v), Mode::Replace)
    }
    pub fn json_array_append(&self, p: &JsonPath, v: &Jsonb) -> DbResult<Jsonb> {
        self.apply_mod(p, Some(v), Mode::ArrayAppend)
    }
    pub fn json_remove(&self, p: &JsonPath) -> DbResult<Jsonb> {
        if p.segments.is_empty() {
            return Err(DbError::InvalidJson("cannot remove root path '$'".into()));
        }
        self.apply_mod(p, None, Mode::Remove)
    }
    pub fn json_merge_patch(&self, patch: &Jsonb) -> Jsonb {
        self.try_json_merge_patch(patch)
            .unwrap_or_else(|_| self.clone())
    }
    // PERF-4 (R2-09): zero-copy binary merge patch directly over sorted JsonbRef objects.
    pub fn try_json_merge_patch(&self, patch: &Jsonb) -> DbResult<Jsonb> {
        merge_patch_ref(self.as_ref(), patch.as_ref(), 0)
    }
}

impl Serialize for Jsonb {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.as_ref().serialize(s)
    }
}
impl<'de> Deserialize<'de> for Jsonb {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Jsonb::try_from_serde_value(&serde_json::Value::deserialize(d)?)
            .map_err(serde::de::Error::custom)
    }
}

#[inline]
fn rd_u32(s: &[u8], off: usize) -> usize {
    u32::from_le_bytes(s[off..off + 4].try_into().unwrap()) as usize
}

impl<'a> JsonbRef<'a> {
    #[inline]
    pub fn tag(&self) -> u8 {
        match self {
            Self::InlineNull => TAG_NULL,
            Self::InlineFalse => TAG_FALSE,
            Self::InlineTrue => TAG_TRUE,
            Self::InlineInt32(_) => TAG_INT32,
            Self::Slice(s) => s.first().copied().unwrap_or(TAG_NULL),
        }
    }
    pub fn json_type(&self) -> &'static str {
        match self.tag() {
            TAG_NULL => "NULL",
            TAG_FALSE | TAG_TRUE => "BOOLEAN",
            TAG_INT32 | TAG_INT64 => "INTEGER",
            TAG_FLOAT64 => "DOUBLE",
            TAG_STRING => "STRING",
            TAG_ARRAY => "ARRAY",
            TAG_OBJECT => "OBJECT",
            _ => "NULL",
        }
    }
    #[inline]
    pub fn as_bool(&self) -> Option<bool> {
        match self.tag() {
            TAG_FALSE => Some(false),
            TAG_TRUE => Some(true),
            _ => None,
        }
    }
    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::InlineInt32(v) => Some(*v as i64),
            Self::Slice(s) => match s.first().copied() {
                Some(TAG_INT32) if s.len() >= 5 => {
                    Some(i32::from_le_bytes(s[1..5].try_into().unwrap()) as i64)
                }
                Some(TAG_INT64) if s.len() >= 9 => {
                    Some(i64::from_le_bytes(s[1..9].try_into().unwrap()))
                }
                _ => None,
            },
            _ => None,
        }
    }
    #[inline]
    pub fn as_f64(&self) -> Option<f64> {
        self.as_i64().map(|i| i as f64).or_else(|| match self {
            Self::Slice(s) if s.first() == Some(&TAG_FLOAT64) && s.len() >= 9 => {
                Some(f64::from_le_bytes(s[1..9].try_into().unwrap()))
            }
            _ => None,
        })
    }
    #[inline]
    pub fn as_canonical_num(&self) -> Option<CanonicalNum> {
        self.as_i64()
            .map(CanonicalNum::from_i64)
            .or_else(|| self.as_f64().map(CanonicalNum::from_f64))
    }
    #[inline]
    pub fn as_str(&self) -> Option<&'a str> {
        match self {
            Self::Slice(s) if s.first() == Some(&TAG_STRING) && s.len() >= 5 => s
                .get(5..5 + rd_u32(s, 1))
                .and_then(|b| std::str::from_utf8(b).ok()),
            _ => None,
        }
    }
    #[inline]
    fn container(&self, exp: u8) -> Option<(&'a [u8], usize)> {
        match self {
            Self::Slice(s) if s.first() == Some(&exp) && s.len() >= 9 => Some((*s, rd_u32(s, 1))),
            _ => None,
        }
    }
    #[inline]
    pub fn array_len(&self) -> Option<usize> {
        self.container(TAG_ARRAY).map(|(_, c)| c)
    }
    #[inline]
    pub fn object_len(&self) -> Option<usize> {
        self.container(TAG_OBJECT).map(|(_, c)| c)
    }
    #[inline]
    pub fn get_index(&self, idx: usize) -> Option<JsonbRef<'a>> {
        let (s, c) = self.container(TAG_ARRAY)?;
        (idx < c).then(|| decode_val_entry(s, 9 + idx * 5))
    }
    pub fn get_field(&self, key: &str) -> Option<JsonbRef<'a>> {
        let (s, c) = self.container(TAG_OBJECT)?;
        let (t, mut lo, mut hi) = (key.as_bytes(), 0, c);
        while lo < hi {
            let m = lo + (hi - lo) / 2;
            match object_key_at(s, m).cmp(t) {
                Ordering::Equal => return Some(decode_val_entry(s, 9 + c * 8 + m * 5)),
                Ordering::Less => lo = m + 1,
                Ordering::Greater => hi = m,
            }
        }
        None
    }
    #[inline]
    pub fn object_iter(&self) -> JsonbObjectIter<'a> {
        let (slice, count) = self.container(TAG_OBJECT).unwrap_or((&[], 0));
        JsonbObjectIter {
            slice,
            count,
            idx: 0,
        }
    }
    #[inline]
    pub fn array_iter(&self) -> JsonbArrayIter<'a> {
        let (slice, count) = self.container(TAG_ARRAY).unwrap_or((&[], 0));
        JsonbArrayIter {
            slice,
            count,
            idx: 0,
        }
    }
    pub fn get_by_simple_path(&self, p: &JsonPath) -> Option<JsonbRef<'a>> {
        if p.has_wildcard {
            return None;
        }
        let mut cur = *self;
        for s in &p.segments {
            cur = match s {
                PathSegment::Field(k) => cur.get_field(k)?,
                PathSegment::Index(i) => cur.get_index(*i)?,
                _ => return None,
            };
        }
        Some(cur)
    }
    pub fn extract_path(&self, p: &JsonPath) -> Option<Jsonb> {
        if !p.has_wildcard {
            return self.get_by_simple_path(p).map(|r| r.to_owned_jsonb());
        }
        let mut m = Vec::new();
        collect_matches(*self, &p.segments, &mut m);
        (!m.is_empty())
            .then(|| build_array_raw(&m.into_iter().map(RawNode::Borrowed).collect::<Vec<_>>()))
    }
    pub fn try_extract_path(&self, p: &JsonPath) -> DbResult<Option<Jsonb>> {
        let Some(out) = self.extract_path(p) else {
            return Ok(None);
        };
        if p.has_wildcard && out.as_ref().json_depth() > MAX_JSONB_DEPTH + 1 {
            return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
        }
        Ok(Some(out))
    }
    pub fn to_owned_jsonb(&self) -> Jsonb {
        match self {
            Self::InlineNull => Jsonb(Bytes::from_static(&[TAG_NULL])),
            Self::InlineFalse => Jsonb(Bytes::from_static(&[TAG_FALSE])),
            Self::InlineTrue => Jsonb(Bytes::from_static(&[TAG_TRUE])),
            Self::InlineInt32(v) => {
                let mut b = BytesMut::with_capacity(5);
                b.put_u8(TAG_INT32);
                b.put_i32_le(*v);
                Jsonb(b.freeze())
            }
            Self::Slice(s) => Jsonb(Bytes::copy_from_slice(&s[..node_len(s)])),
        }
    }
    pub fn unquote(&self) -> String {
        self.as_str()
            .map(str::to_string)
            .unwrap_or_else(|| self.to_json_string())
    }
    pub fn to_json_string(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "null".into())
    }
    pub fn to_datum(&self) -> Datum {
        match self.tag() {
            TAG_NULL => Datum::Null,
            TAG_FALSE => Datum::Bool(false),
            TAG_TRUE => Datum::Bool(true),
            TAG_INT32 | TAG_INT64 => Datum::Int64(self.as_i64().unwrap_or(0)),
            TAG_FLOAT64 => Datum::Float64(self.as_f64().unwrap_or(0.0)),
            TAG_STRING => Datum::String(self.as_str().unwrap_or("").into()),
            _ => Datum::Jsonb(self.to_owned_jsonb()),
        }
    }
    pub fn to_serde_value(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or(serde_json::Value::Null)
    }
    pub fn json_length(&self) -> usize {
        self.array_len().or_else(|| self.object_len()).unwrap_or(1)
    }
    // PERF-4: encode keys array directly into binary JSONB without serde_json DOM allocation.
    pub fn json_keys(&self) -> Option<Jsonb> {
        let (_, cnt) = self.container(TAG_OBJECT)?;
        let keys: Vec<&str> = self.object_iter().map(|(k, _)| k).collect();
        let mut out = BytesMut::with_capacity(9 + cnt * 16);
        let _ = write_container(TAG_ARRAY, None, &keys, &mut out, |k, st, ep, o| {
            let vo = o.len() - st;
            o.put_u8(TAG_STRING);
            o.put_u32_le(k.len() as u32);
            o.put_slice(k.as_bytes());
            put_dir_ref(st, ep, o, vo);
            Ok(())
        });
        Some(Jsonb(out.freeze()))
    }
    pub fn json_depth(&self) -> usize {
        match self.tag() {
            TAG_ARRAY => 1 + self.array_iter().map(|e| e.json_depth()).max().unwrap_or(0),
            TAG_OBJECT => {
                1 + self
                    .object_iter()
                    .map(|(_, v)| v.json_depth())
                    .max()
                    .unwrap_or(0)
            }
            _ => 1,
        }
    }
    pub fn contains(&self, cand: &JsonbRef<'_>) -> bool {
        match (self.tag(), cand.tag()) {
            (TAG_OBJECT, TAG_OBJECT) => cand
                .object_iter()
                .all(|(k, cv)| self.get_field(k).is_some_and(|tv| tv.contains(&cv))),
            (TAG_ARRAY, TAG_ARRAY)
                if self.array_iter().len() > 8 && cand.array_iter().len() > 8 =>
            {
                let (mut set, mut objs, mut arrs) = (
                    HashSet::with_capacity(self.array_iter().len()),
                    Vec::new(),
                    Vec::new(),
                );
                for t in self.array_iter() {
                    set.insert(SemanticJsonbRef(t));
                    match t.tag() {
                        TAG_OBJECT => objs.push(t),
                        TAG_ARRAY => arrs.push(t),
                        _ => {}
                    }
                }
                cand.array_iter().all(|ce| {
                    set.contains(&SemanticJsonbRef(ce))
                        || (ce.tag() == TAG_OBJECT && objs.iter().any(|t| t.contains(&ce)))
                        || arrs.iter().any(|t| t.contains(&ce))
                })
            }
            (TAG_ARRAY, TAG_ARRAY) => cand
                .array_iter()
                .all(|ce| self.array_iter().any(|t| t.contains(&ce))),
            (TAG_ARRAY, _) => self.array_iter().any(|t| t.contains(cand)),
            _ => self.cmp_json(cand) == Ordering::Equal,
        }
    }
    pub fn overlaps(&self, o: &JsonbRef<'_>) -> bool {
        match (self.tag(), o.tag()) {
            (TAG_ARRAY, TAG_ARRAY) if self.array_iter().len() > 8 && o.array_iter().len() > 8 => {
                let set: HashSet<_> = o.array_iter().map(SemanticJsonbRef).collect();
                self.array_iter()
                    .any(|ae| set.contains(&SemanticJsonbRef(ae)))
            }
            (TAG_ARRAY, TAG_ARRAY) => self
                .array_iter()
                .any(|ae| o.array_iter().any(|be| ae.cmp_json(&be) == Ordering::Equal)),
            (TAG_OBJECT, TAG_OBJECT) => self.object_iter().any(|(k, v)| {
                o.get_field(k)
                    .is_some_and(|ov| v.cmp_json(&ov) == Ordering::Equal)
            }),
            (TAG_ARRAY, _) => self
                .array_iter()
                .any(|ae| ae.cmp_json(o) == Ordering::Equal),
            (_, TAG_ARRAY) => o
                .array_iter()
                .any(|be| self.cmp_json(&be) == Ordering::Equal),
            _ => self.cmp_json(o) == Ordering::Equal,
        }
    }
    pub fn cmp_json(&self, o: &JsonbRef<'_>) -> Ordering {
        let prec = |t| match t {
            TAG_NULL => 0u8,
            TAG_INT32 | TAG_INT64 | TAG_FLOAT64 => 1,
            TAG_STRING => 2,
            TAG_OBJECT => 3,
            TAG_ARRAY => 4,
            TAG_FALSE | TAG_TRUE => 5,
            _ => 0,
        };
        let (pa, pb) = (prec(self.tag()), prec(o.tag()));
        if pa != pb {
            return pa.cmp(&pb);
        }
        match pa {
            1 => self.as_canonical_num().cmp(&o.as_canonical_num()),
            2 => self.as_str().unwrap_or("").cmp(o.as_str().unwrap_or("")),
            3 => {
                let (a, b) = (self.object_iter(), o.object_iter());
                let (la, lb) = (a.len(), b.len());
                a.zip(b)
                    .find_map(|((ka, va), (kb, vb))| {
                        match ka.cmp(kb).then_with(|| va.cmp_json(&vb)) {
                            Ordering::Equal => None,
                            c => Some(c),
                        }
                    })
                    .unwrap_or_else(|| la.cmp(&lb))
            }
            4 => {
                let (a, b) = (self.array_iter(), o.array_iter());
                let (la, lb) = (a.len(), b.len());
                a.zip(b)
                    .find_map(|(va, vb)| match va.cmp_json(&vb) {
                        Ordering::Equal => None,
                        c => Some(c),
                    })
                    .unwrap_or_else(|| la.cmp(&lb))
            }
            5 => self.as_bool().cmp(&o.as_bool()),
            _ => Ordering::Equal,
        }
    }
    pub fn hash_semantic<H: Hasher>(&self, s: &mut H) {
        match self.tag() {
            TAG_NULL => 0u8.hash(s),
            TAG_FALSE | TAG_TRUE => {
                1u8.hash(s);
                self.as_bool().hash(s);
            }
            TAG_INT32 | TAG_INT64 | TAG_FLOAT64 => {
                2u8.hash(s);
                self.as_canonical_num().hash(s);
            }
            TAG_STRING => {
                3u8.hash(s);
                self.as_str().hash(s);
            }
            TAG_ARRAY => {
                4u8.hash(s);
                let es = self.array_iter();
                es.len().hash(s);
                for e in es {
                    e.hash_semantic(s);
                }
            }
            TAG_OBJECT => {
                5u8.hash(s);
                let es = self.object_iter();
                es.len().hash(s);
                for (k, v) in es {
                    k.hash(s);
                    v.hash_semantic(s);
                }
            }
            _ => 0u8.hash(s),
        }
    }
    #[inline]
    fn raw_eq(&self, o: &Self) -> bool {
        match (self, o) {
            (Self::InlineNull, Self::InlineNull)
            | (Self::InlineFalse, Self::InlineFalse)
            | (Self::InlineTrue, Self::InlineTrue) => true,
            (Self::InlineInt32(a), Self::InlineInt32(b)) => a == b,
            (Self::Slice(a), Self::Slice(b)) => {
                let (la, lb) = (node_len(a), node_len(b));
                la == lb && a[..la] == b[..lb]
            }
            _ => false,
        }
    }
}

impl Serialize for JsonbRef<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.tag() {
            TAG_NULL => s.serialize_unit(),
            TAG_FALSE => s.serialize_bool(false),
            TAG_TRUE => s.serialize_bool(true),
            TAG_INT32 | TAG_INT64 => s.serialize_i64(self.as_i64().unwrap_or(0)),
            TAG_FLOAT64 => s.serialize_f64(self.as_f64().unwrap_or(0.0)),
            TAG_STRING => s.serialize_str(self.as_str().unwrap_or("")),
            TAG_ARRAY => {
                let es = self.array_iter();
                let mut sq = s.serialize_seq(Some(es.len()))?;
                for e in es {
                    sq.serialize_element(&e)?;
                }
                sq.end()
            }
            TAG_OBJECT => {
                let es = self.object_iter();
                let mut m = s.serialize_map(Some(es.len()))?;
                for (k, v) in es {
                    m.serialize_entry(k, &v)?;
                }
                m.end()
            }
            _ => s.serialize_unit(),
        }
    }
}

fn validate_node(s: &[u8], depth: usize) -> DbResult<usize> {
    let cor = |m: &str| DbError::Corruption(m.into());
    if depth > MAX_JSONB_DEPTH {
        return Err(cor("jsonb exceeds max depth"));
    }
    match *s.first().ok_or_else(|| cor("empty jsonb node"))? {
        TAG_NULL | TAG_FALSE | TAG_TRUE => Ok(1),
        TAG_INT32 => (s.len() >= 5)
            .then_some(5)
            .ok_or_else(|| cor("truncated jsonb int32")),
        TAG_INT64 => (s.len() >= 9)
            .then_some(9)
            .ok_or_else(|| cor("truncated jsonb int64")),
        TAG_FLOAT64 => {
            if s.len() < 9 || !f64::from_le_bytes(s[1..9].try_into().unwrap()).is_finite() {
                return Err(cor("invalid jsonb float64"));
            }
            Ok(9)
        }
        TAG_STRING => {
            let end = (s.len() >= 5)
                .then(|| 5usize.checked_add(rd_u32(s, 1)))
                .flatten()
                .ok_or_else(|| cor("truncated jsonb string"))?;
            std::str::from_utf8(
                s.get(5..end)
                    .ok_or_else(|| cor("jsonb string out of bounds"))?,
            )
            .map_err(|_| cor("jsonb string invalid utf8"))?;
            Ok(end)
        }
        tag @ (TAG_ARRAY | TAG_OBJECT) => {
            if s.len() < 9 {
                return Err(cor("truncated jsonb container"));
            }
            let (cnt, tot) = (rd_u32(s, 1), rd_u32(s, 5));
            if tot < 9 || tot > s.len() {
                return Err(cor("invalid jsonb container size"));
            }
            let body = &s[..tot];
            let kbytes = if tag == TAG_OBJECT {
                cnt.checked_mul(8).ok_or_else(|| cor("keydir overflow"))?
            } else {
                0
            };
            let vdir = 9usize
                .checked_add(kbytes)
                .ok_or_else(|| cor("keydir overflow"))?;
            let mut cursor = vdir
                .checked_add(cnt.checked_mul(5).ok_or_else(|| cor("valdir overflow"))?)
                .filter(|&e| e <= tot)
                .ok_or_else(|| cor("jsonb dir out of bounds"))?;
            if tag == TAG_OBJECT {
                let mut prev: Option<&[u8]> = None;
                for i in 0..cnt {
                    let (ko, kl) = (rd_u32(body, 9 + i * 8), rd_u32(body, 13 + i * 8));
                    let ke = ko
                        .checked_add(kl)
                        .filter(|&e| ko >= cursor && e <= tot)
                        .ok_or_else(|| cor("jsonb key out of bounds or overlapping"))?;
                    let k = &body[ko..ke];
                    std::str::from_utf8(k).map_err(|_| cor("jsonb key invalid utf8"))?;
                    if prev.is_some_and(|pk| k <= pk) {
                        return Err(cor("jsonb object keys unsorted or duplicate"));
                    }
                    prev = Some(k);
                    cursor = ke;
                }
            }
            for i in 0..cnt {
                let ep = vdir + i * 5;
                if !matches!(body[ep], TAG_NULL | TAG_FALSE | TAG_TRUE | TAG_INT32) {
                    let vo = rd_u32(body, ep + 1);
                    if vo < cursor || vo >= tot || body[vo] != body[ep] {
                        return Err(cor("jsonb value ref invalid or overlapping"));
                    }
                    cursor = vo
                        .checked_add(validate_node(&body[vo..], depth + 1)?)
                        .filter(|&e| e <= tot)
                        .ok_or_else(|| cor("jsonb value exceeds container bounds"))?;
                }
            }
            Ok(tot)
        }
        o => Err(DbError::Corruption(format!("unknown jsonb tag {o}"))),
    }
}

#[inline]
fn object_key_at(s: &[u8], i: usize) -> &[u8] {
    let p = 9 + i * 8;
    let o = rd_u32(s, p);
    &s[o..o + rd_u32(s, p + 4)]
}
#[inline]
fn decode_val_entry(p: &[u8], ep: usize) -> JsonbRef<'_> {
    let d = u32::from_le_bytes(p[ep + 1..ep + 5].try_into().unwrap());
    match p[ep] {
        TAG_NULL => JsonbRef::InlineNull,
        TAG_FALSE => JsonbRef::InlineFalse,
        TAG_TRUE => JsonbRef::InlineTrue,
        TAG_INT32 => JsonbRef::InlineInt32(d as i32),
        _ => JsonbRef::Slice(&p[d as usize..]),
    }
}
#[inline]
fn node_len(s: &[u8]) -> usize {
    match s.first().copied() {
        Some(TAG_NULL | TAG_FALSE | TAG_TRUE) => 1,
        Some(TAG_INT32) => 5,
        Some(TAG_INT64 | TAG_FLOAT64) => 9,
        Some(TAG_STRING) => 5 + rd_u32(s, 1),
        Some(TAG_ARRAY | TAG_OBJECT) => rd_u32(s, 5),
        _ => s.len(),
    }
}

fn write_container<V>(
    tag: u8,
    keys: Option<&[&str]>,
    vals: &[V],
    out: &mut BytesMut,
    mut wf: impl FnMut(&V, usize, usize, &mut BytesMut) -> DbResult<()>,
) -> DbResult<()> {
    let (st, cnt) = (out.len(), vals.len());
    out.put_u8(tag);
    out.put_u32_le(cnt as u32);
    out.put_u32_le(0);
    let kdir = out.len();
    if keys.is_some() {
        out.resize(kdir + cnt * 8, 0);
    }
    let vdir = out.len();
    out.resize(vdir + cnt * 5, 0);
    if let Some(ks) = keys {
        for (i, k) in ks.iter().enumerate() {
            let (ko, kl, p) = ((out.len() - st) as u32, k.len() as u32, kdir + i * 8);
            out.put_slice(k.as_bytes());
            out[p..p + 4].copy_from_slice(&ko.to_le_bytes());
            out[p + 4..p + 8].copy_from_slice(&kl.to_le_bytes());
        }
    }
    for (i, v) in vals.iter().enumerate() {
        wf(v, st, vdir + i * 5, out)?;
    }
    let tot = (out.len() - st) as u32;
    out[st + 5..st + 9].copy_from_slice(&tot.to_le_bytes());
    Ok(())
}

#[inline]
fn put_dir_ref(st: usize, ep: usize, out: &mut BytesMut, vo: usize) {
    out[ep] = out[st + vo];
    out[ep + 1..ep + 5].copy_from_slice(&(vo as u32).to_le_bytes());
}

fn encode_serde_value(
    val: &serde_json::Value,
    out: &mut BytesMut,
    depth: usize,
    max_d: Option<usize>,
) -> DbResult<()> {
    if max_d.is_some_and(|m| depth > m) {
        return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
    }
    let enc_dir = |v: &serde_json::Value, st: usize, ep: usize, o: &mut BytesMut| -> DbResult<()> {
        match v {
            serde_json::Value::Null => o[ep] = TAG_NULL,
            serde_json::Value::Bool(b) => o[ep] = if *b { TAG_TRUE } else { TAG_FALSE },
            serde_json::Value::Number(n)
                if n.as_i64().and_then(|i| i32::try_from(i).ok()).is_some() =>
            {
                o[ep] = TAG_INT32;
                o[ep + 1..ep + 5]
                    .copy_from_slice(&(n.as_i64().unwrap() as i32 as u32).to_le_bytes());
            }
            _ => {
                let vo = o.len() - st;
                encode_serde_value(v, o, depth + 1, max_d)?;
                put_dir_ref(st, ep, o, vo);
            }
        }
        Ok(())
    };
    match val {
        serde_json::Value::Null => out.put_u8(TAG_NULL),
        serde_json::Value::Bool(b) => out.put_u8(if *b { TAG_TRUE } else { TAG_FALSE }),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(v) = i32::try_from(i) {
                    out.put_u8(TAG_INT32);
                    out.put_i32_le(v);
                } else {
                    out.put_u8(TAG_INT64);
                    out.put_i64_le(i);
                }
            } else {
                let f = n.as_f64().unwrap_or(0.0);
                out.put_u8(TAG_FLOAT64);
                out.put_f64_le(if f.is_finite() { f } else { 0.0 });
            }
        }
        serde_json::Value::String(s) => {
            out.put_u8(TAG_STRING);
            out.put_u32_le(s.len() as u32);
            out.put_slice(s.as_bytes());
        }
        serde_json::Value::Array(a) => write_container(TAG_ARRAY, None, a, out, enc_dir)?,
        serde_json::Value::Object(m) => {
            let (ks, vs): (Vec<_>, Vec<_>) = m
                .iter()
                .map(|(k, v)| (k.as_str(), v))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .unzip();
            write_container(TAG_OBJECT, Some(&ks), &vs, out, |v, st, ep, o| {
                enc_dir(*v, st, ep, o)
            })?;
        }
    }
    Ok(())
}

#[inline]
fn canonical_json_int(r: JsonbRef<'_>) -> Option<i64> {
    if let Some(i) = r.as_i64() {
        return Some(i);
    }
    let f = (r.tag() == TAG_FLOAT64).then(|| r.as_f64()).flatten()?;
    if f == 0.0 {
        Some(0)
    } else if f.is_finite()
        && f.fract() == 0.0
        && f >= (i64::MIN as f64)
        && f < 9_223_372_036_854_775_808.0
    {
        Some(f as i64)
    } else {
        None
    }
}

fn encode_canonical_key_ref(r: JsonbRef<'_>, out: &mut BytesMut) {
    let enc_dir = |c: &JsonbRef<'_>, st: usize, ep: usize, o: &mut BytesMut| -> DbResult<()> {
        match c.tag() {
            TAG_NULL | TAG_FALSE | TAG_TRUE => o[ep] = c.tag(),
            TAG_INT32 | TAG_INT64 | TAG_FLOAT64
                if canonical_json_int(*c)
                    .and_then(|i| i32::try_from(i).ok())
                    .is_some() =>
            {
                o[ep] = TAG_INT32;
                o[ep + 1..ep + 5].copy_from_slice(
                    &(canonical_json_int(*c).unwrap() as i32 as u32).to_le_bytes(),
                );
            }
            _ => {
                let vo = o.len() - st;
                encode_canonical_key_ref(*c, o);
                put_dir_ref(st, ep, o, vo);
            }
        }
        Ok(())
    };
    match r.tag() {
        t @ (TAG_NULL | TAG_FALSE | TAG_TRUE) => out.put_u8(t),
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
                out.put_u8(TAG_FLOAT64);
                out.put_f64_le(if f == 0.0 {
                    0.0
                } else if f.is_nan() {
                    f64::NAN
                } else {
                    f
                });
            }
        }
        TAG_STRING => {
            let s = r.as_str().unwrap_or("");
            out.put_u8(TAG_STRING);
            out.put_u32_le(s.len() as u32);
            out.put_slice(s.as_bytes());
        }
        TAG_ARRAY => {
            let vs: Vec<_> = r.array_iter().collect();
            let _ = write_container(TAG_ARRAY, None, &vs, out, enc_dir);
        }
        TAG_OBJECT => {
            let (ks, vs): (Vec<_>, Vec<_>) = r.object_iter().unzip();
            let _ = write_container(TAG_OBJECT, Some(&ks), &vs, out, enc_dir);
        }
        _ => out.put_u8(TAG_NULL),
    }
}

fn collect_matches<'a>(cur: JsonbRef<'a>, segs: &[PathSegment], out: &mut Vec<JsonbRef<'a>>) {
    let Some((first, rest)) = segs.split_first() else {
        out.push(cur);
        return;
    };
    match first {
        PathSegment::Field(k) => {
            if let Some(n) = cur.get_field(k) {
                collect_matches(n, rest, out);
            }
        }
        PathSegment::Index(i) => {
            if let Some(n) = cur.get_index(*i) {
                collect_matches(n, rest, out);
            }
        }
        PathSegment::WildcardArray => {
            for e in cur.array_iter() {
                collect_matches(e, rest, out);
            }
        }
        PathSegment::WildcardObject => {
            for (_, v) in cur.object_iter() {
                collect_matches(v, rest, out);
            }
        }
    }
}

// PERF-5: group leaves by path String once so array elements never clone path Strings per item.
type LeafMap = HashMap<String, HashSet<CanonicalJsonVal>>;

fn add_leaf(m: &mut LeafMap, p: &str, v: CanonicalJsonVal) {
    if let Some(set) = m.get_mut(p) {
        set.insert(v);
    } else {
        let mut set = HashSet::new();
        set.insert(v);
        m.insert(p.to_owned(), set);
    }
}

fn extract_leaves_map(
    n: JsonbRef<'_>,
    p: &mut String,
    d: usize,
    md: usize,
    excl: &[String],
    out: &mut LeafMap,
) {
    if d > md || excl.iter().any(|x| x == p.as_str()) {
        return;
    }
    let prev = p.len();
    match n.tag() {
        TAG_OBJECT => {
            if d > 0 {
                add_leaf(out, p, CanonicalJsonVal::Container);
            }
            for (k, v) in n.object_iter() {
                push_escaped_path_key(p, k);
                extract_leaves_map(v, p, d + 1, md, excl, out);
                p.truncate(prev);
            }
        }
        TAG_ARRAY => {
            if d > 0 {
                add_leaf(out, p, CanonicalJsonVal::Container);
            }
            p.push_str("[*]");
            for e in n.array_iter() {
                extract_leaves_map(e, p, d + 1, md, excl, out);
            }
            p.truncate(prev);
        }
        _ => {
            if let Some(leaf) = CanonicalJsonVal::from_jsonb_ref(&n) {
                add_leaf(out, p, leaf);
            }
        }
    }
}

// PERF-5 (R2-10): O(N) zero-alloc fast path for scalar array diffs + single-alloc path grouping fallback.
fn try_fast_scalar_array_diff(
    old: JsonbRef<'_>,
    new: JsonbRef<'_>,
    p: &str,
    del: &mut Vec<JsonLeaf>,
    ins: &mut Vec<JsonLeaf>,
) -> bool {
    let (oi, ni) = (old.array_iter(), new.array_iter());
    let (mut o_diff, mut n_diff) = (Vec::new(), Vec::new());
    let (mut oa, mut na) = (oi, ni);
    loop {
        match (oa.next(), na.next()) {
            (Some(a), Some(b)) => {
                if matches!(a.tag(), TAG_ARRAY | TAG_OBJECT)
                    || matches!(b.tag(), TAG_ARRAY | TAG_OBJECT)
                {
                    return false;
                }
                if !a.raw_eq(&b) {
                    if let Some(v) = CanonicalJsonVal::from_jsonb_ref(&a) {
                        o_diff.push(v);
                    }
                    if let Some(v) = CanonicalJsonVal::from_jsonb_ref(&b) {
                        n_diff.push(v);
                    }
                    if o_diff.len() + n_diff.len() > 32 {
                        return false;
                    }
                }
            }
            (Some(a), None) => {
                if matches!(a.tag(), TAG_ARRAY | TAG_OBJECT) {
                    return false;
                }
                if let Some(v) = CanonicalJsonVal::from_jsonb_ref(&a) {
                    o_diff.push(v);
                }
                if o_diff.len() + n_diff.len() > 32 {
                    return false;
                }
            }
            (None, Some(b)) => {
                if matches!(b.tag(), TAG_ARRAY | TAG_OBJECT) {
                    return false;
                }
                if let Some(v) = CanonicalJsonVal::from_jsonb_ref(&b) {
                    n_diff.push(v);
                }
                if o_diff.len() + n_diff.len() > 32 {
                    return false;
                }
            }
            (None, None) => break,
        }
    }
    o_diff.sort();
    o_diff.dedup();
    n_diff.sort();
    n_diff.dedup();
    let arr_contains = |arr: JsonbArrayIter<'_>, target: &CanonicalJsonVal| {
        arr.into_iter()
            .any(|e| CanonicalJsonVal::from_jsonb_ref(&e).as_ref() == Some(target))
    };
    let mut path_str: Option<String> = None;
    for v in o_diff {
        if !arr_contains(ni, &v) {
            let ps = path_str.get_or_insert_with(|| format!("{p}[*]")).clone();
            del.push((ps, v));
        }
    }
    for v in n_diff {
        if !arr_contains(oi, &v) {
            let ps = path_str.get_or_insert_with(|| format!("{p}[*]")).clone();
            ins.push((ps, v));
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn diff_leaves_rec(
    old: JsonbRef<'_>,
    new: JsonbRef<'_>,
    p: &mut String,
    d: usize,
    md: usize,
    excl: &[String],
    del: &mut Vec<JsonLeaf>,
    ins: &mut Vec<JsonLeaf>,
) {
    if d > md || excl.iter().any(|x| x == p.as_str()) || old.raw_eq(&new) {
        return;
    }
    if old.tag() == TAG_OBJECT && new.tag() == TAG_OBJECT {
        let (mut oi, mut ni, prev) = (
            old.object_iter().peekable(),
            new.object_iter().peekable(),
            p.len(),
        );
        let emit_all = |k: &str, v: JsonbRef<'_>, p: &mut String, out: &mut Vec<JsonLeaf>| {
            push_escaped_path_key(p, k);
            let mut m = HashMap::new();
            extract_leaves_map(v, p, d + 1, md, excl, &mut m);
            for (lp, vs) in m {
                for lv in vs {
                    out.push((lp.clone(), lv));
                }
            }
            p.truncate(prev);
        };
        loop {
            match (oi.peek().copied(), ni.peek().copied()) {
                (Some((ok, ov)), Some((nk, nv))) => match ok.cmp(nk) {
                    Ordering::Equal => {
                        if !ov.raw_eq(&nv) {
                            push_escaped_path_key(p, ok);
                            diff_leaves_rec(ov, nv, p, d + 1, md, excl, del, ins);
                            p.truncate(prev);
                        }
                        oi.next();
                        ni.next();
                    }
                    Ordering::Less => {
                        emit_all(ok, ov, p, del);
                        oi.next();
                    }
                    Ordering::Greater => {
                        emit_all(nk, nv, p, ins);
                        ni.next();
                    }
                },
                (Some((ok, ov)), None) => {
                    emit_all(ok, ov, p, del);
                    oi.next();
                }
                (None, Some((nk, nv))) => {
                    emit_all(nk, nv, p, ins);
                    ni.next();
                }
                (None, None) => break,
            }
        }
        return;
    }
    if old.tag() == TAG_ARRAY
        && new.tag() == TAG_ARRAY
        && d + 1 <= md
        && !excl.iter().any(|x| x == &format!("{p}[*]"))
        && try_fast_scalar_array_diff(old, new, p, del, ins)
    {
        return;
    }
    let (mut om, mut nm) = (HashMap::new(), HashMap::new());
    extract_leaves_map(old, p, d, md, excl, &mut om);
    extract_leaves_map(new, p, d, md, excl, &mut nm);
    for (lp, ovs) in &om {
        let nvs = nm.get(lp);
        for v in ovs {
            if !nvs.is_some_and(|s| s.contains(v)) {
                del.push((lp.clone(), v.clone()));
            }
        }
    }
    for (lp, nvs) in nm {
        let ovs = om.get(&lp);
        for v in nvs {
            if !ovs.is_some_and(|s| s.contains(&v)) {
                ins.push((lp.clone(), v));
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Set,
    Insert,
    Replace,
    Remove,
    ArrayAppend,
}
enum RawNode<'a> {
    Borrowed(JsonbRef<'a>),
    Owned(Jsonb),
}
impl RawNode<'_> {
    fn as_ref(&self) -> JsonbRef<'_> {
        match self {
            Self::Borrowed(r) => *r,
            Self::Owned(j) => j.as_ref(),
        }
    }
}

fn build_object_raw(ks: &[&str], vs: &[RawNode<'_>]) -> Jsonb {
    let mut out = BytesMut::with_capacity(9 + ks.len() * 24);
    let _ = write_container(TAG_OBJECT, Some(ks), vs, &mut out, |v, st, ep, o| {
        enc_ref_dir(v.as_ref(), st, ep, o);
        Ok(())
    });
    Jsonb(out.freeze())
}

fn build_array_raw(es: &[RawNode<'_>]) -> Jsonb {
    let mut o = BytesMut::with_capacity(9 + es.len() * 16);
    let _ = write_container(TAG_ARRAY, None, es, &mut o, |v, st, ep, out| {
        enc_ref_dir(v.as_ref(), st, ep, out);
        Ok(())
    });
    Jsonb(o.freeze())
}

fn modify_jsonb(
    cur: JsonbRef<'_>,
    segs: &[PathSegment],
    nv: Option<JsonbRef<'_>>,
    mode: Mode,
) -> Option<Jsonb> {
    let Some((first, rest)) = segs.split_first() else {
        return match mode {
            Mode::Set | Mode::Replace => nv.map(|v| v.to_owned_jsonb()),
            Mode::ArrayAppend => {
                let mut es: Vec<RawNode<'_>> = if cur.tag() == TAG_ARRAY {
                    cur.array_iter().map(RawNode::Borrowed).collect()
                } else {
                    vec![RawNode::Borrowed(cur)]
                };
                es.push(RawNode::Borrowed(nv?));
                Some(build_array_raw(&es))
            }
            _ => None,
        };
    };
    match (cur.tag(), first) {
        (TAG_OBJECT, PathSegment::Field(tk)) => {
            let mut es: Vec<(&str, RawNode<'_>)> = cur
                .object_iter()
                .map(|(k, v)| (k, RawNode::Borrowed(v)))
                .collect();
            let pos = es.binary_search_by(|(k, _)| k.cmp(&tk.as_str()));
            if rest.is_empty() && !matches!(mode, Mode::ArrayAppend) {
                match (pos, mode) {
                    (Ok(i), Mode::Set | Mode::Replace) => es[i].1 = RawNode::Borrowed(nv?),
                    (Err(i), Mode::Set | Mode::Insert) => {
                        es.insert(i, (tk.as_str(), RawNode::Borrowed(nv?)))
                    }
                    (Ok(i), Mode::Remove) => {
                        es.remove(i);
                    }
                    _ => return None,
                }
            } else {
                let i = pos.ok()?;
                es[i].1 = RawNode::Owned(modify_jsonb(es[i].1.as_ref(), rest, nv, mode)?);
            }
            let (ks, vs): (Vec<_>, Vec<_>) = es.into_iter().unzip();
            Some(build_object_raw(&ks, &vs))
        }
        (TAG_ARRAY, PathSegment::Index(idx)) => {
            let mut es: Vec<RawNode<'_>> = cur.array_iter().map(RawNode::Borrowed).collect();
            if rest.is_empty() && !matches!(mode, Mode::ArrayAppend) {
                let ex = *idx < es.len();
                match mode {
                    Mode::Set | Mode::Replace if ex => es[*idx] = RawNode::Borrowed(nv?),
                    Mode::Set | Mode::Insert if !ex => es.push(RawNode::Borrowed(nv?)),
                    Mode::Remove if ex => {
                        es.remove(*idx);
                    }
                    _ => return None,
                }
            } else {
                es[*idx] = RawNode::Owned(modify_jsonb(es.get(*idx)?.as_ref(), rest, nv, mode)?);
            }
            Some(build_array_raw(&es))
        }
        _ => None,
    }
}

fn enc_ref_dir(r: JsonbRef<'_>, st: usize, ep: usize, out: &mut BytesMut) {
    match r {
        JsonbRef::InlineNull => out[ep] = TAG_NULL,
        JsonbRef::InlineFalse => out[ep] = TAG_FALSE,
        JsonbRef::InlineTrue => out[ep] = TAG_TRUE,
        JsonbRef::InlineInt32(v) => {
            out[ep] = TAG_INT32;
            out[ep + 1..ep + 5].copy_from_slice(&(v as u32).to_le_bytes());
        }
        JsonbRef::Slice(s) => match s.first().copied().unwrap_or(TAG_NULL) {
            t @ (TAG_NULL | TAG_FALSE | TAG_TRUE) => out[ep] = t,
            TAG_INT32 if s.len() >= 5 => {
                out[ep] = TAG_INT32;
                out[ep + 1..ep + 5].copy_from_slice(&s[1..5]);
            }
            tag => {
                let (l, vo) = (node_len(s), (out.len() - st) as u32);
                out.put_slice(&s[..l]);
                out[ep] = tag;
                out[ep + 1..ep + 5].copy_from_slice(&vo.to_le_bytes());
            }
        },
    }
}

// PERF-4 (R2-09): RFC 7396 binary merge-join over sorted JsonbRef object directories (zero DOM alloc).
fn merge_patch_ref<'a>(target: JsonbRef<'a>, patch: JsonbRef<'a>, depth: usize) -> DbResult<Jsonb> {
    if depth > MAX_JSONB_DEPTH {
        return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
    }
    if patch.tag() != TAG_OBJECT {
        if depth + patch.json_depth() > MAX_JSONB_DEPTH + 1 {
            return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
        }
        return Ok(patch.to_owned_jsonb());
    }
    let (mut ti, mut pi) = (
        if target.tag() == TAG_OBJECT {
            Some(target.object_iter().peekable())
        } else {
            None
        },
        patch.object_iter().peekable(),
    );
    let est = target.object_len().unwrap_or(0) + patch.object_len().unwrap_or(0);
    let (mut ks, mut vs): (Vec<&'a str>, Vec<RawNode<'a>>) =
        (Vec::with_capacity(est), Vec::with_capacity(est));
    let push_patch = |k: &'a str,
                      tv: JsonbRef<'a>,
                      pv: JsonbRef<'a>,
                      ks: &mut Vec<&'a str>,
                      vs: &mut Vec<RawNode<'a>>|
     -> DbResult<()> {
        if pv.tag() == TAG_NULL {
            return Ok(());
        }
        ks.push(k);
        if pv.tag() == TAG_OBJECT {
            vs.push(RawNode::Owned(merge_patch_ref(tv, pv, depth + 1)?));
        } else {
            if depth + pv.json_depth() > MAX_JSONB_DEPTH {
                return Err(DbError::InvalidJson("jsonb exceeds max depth".into()));
            }
            vs.push(RawNode::Borrowed(pv));
        }
        Ok(())
    };
    loop {
        let tk = ti.as_mut().and_then(|it| it.peek().copied());
        let pk = pi.peek().copied();
        match (tk, pk) {
            (Some((k1, v1)), Some((k2, v2))) => match k1.cmp(k2) {
                Ordering::Less => {
                    ks.push(k1);
                    vs.push(RawNode::Borrowed(v1));
                    ti.as_mut().unwrap().next();
                }
                Ordering::Greater => {
                    push_patch(k2, JsonbRef::InlineNull, v2, &mut ks, &mut vs)?;
                    pi.next();
                }
                Ordering::Equal => {
                    push_patch(k2, v1, v2, &mut ks, &mut vs)?;
                    ti.as_mut().unwrap().next();
                    pi.next();
                }
            },
            (Some((k1, v1)), None) => {
                ks.push(k1);
                vs.push(RawNode::Borrowed(v1));
                ti.as_mut().unwrap().next();
            }
            (None, Some((k2, v2))) => {
                push_patch(k2, JsonbRef::InlineNull, v2, &mut ks, &mut vs)?;
                pi.next();
            }
            (None, None) => break,
        }
    }
    Ok(build_object_raw(&ks, &vs))
}
