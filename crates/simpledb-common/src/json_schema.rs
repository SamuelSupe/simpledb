use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use rust_decimal::Decimal;
use serde_json::Value;

use crate::jsonb::{
    Jsonb, JsonbRef, SemanticJsonbRef, TAG_ARRAY, TAG_FALSE, TAG_FLOAT64, TAG_INT32, TAG_INT64,
    TAG_NULL, TAG_OBJECT, TAG_STRING, TAG_TRUE,
};
use crate::types::CanonicalNum;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaValidationError { pub path: String, pub keyword: String, pub message: String }

const TY_NULL: u8 = 1; const TY_BOOL: u8 = 2; const TY_INT: u8 = 4; const TY_NUM: u8 = 8;
const TY_STR: u8 = 16; const TY_ARR: u8 = 32; const TY_OBJ: u8 = 64; const TY_ANY: u8 = 0x7F;
fn type_bit(n: &str) -> u8 { match n { "null" => TY_NULL, "boolean" => TY_BOOL, "integer" => TY_INT, "number" => TY_NUM, "string" => TY_STR, "array" => TY_ARR, "object" => TY_OBJ, _ => 0 } }

enum PathSeg<'a> { Key(&'a str), Idx(usize) }
fn err(segs: &[PathSeg<'_>], keyword: &str, msg: impl Into<String>) -> SchemaValidationError {
    let mut path = String::from("$");
    for s in segs { match s { PathSeg::Key(k) => { path.push('.'); path.push_str(k); } PathSeg::Idx(i) => { path.push('['); path.push_str(&i.to_string()); path.push(']'); } } }
    SchemaValidationError { path, keyword: keyword.into(), message: msg.into() }
}

#[derive(Clone, Copy)] enum JNode<'a> { B(JsonbRef<'a>), V(&'a Value) }
impl<'a> JNode<'a> {
    fn type_bits(self) -> u8 {
        match self {
            Self::B(d) => match d.tag() {
                TAG_NULL => TY_NULL, TAG_FALSE | TAG_TRUE => TY_BOOL, TAG_INT32 | TAG_INT64 => TY_INT | TY_NUM,
                TAG_FLOAT64 => if d.as_f64().is_some_and(|f| f.fract() == 0.0 && f.is_finite()) { TY_INT | TY_NUM } else { TY_NUM },
                TAG_STRING => TY_STR, TAG_ARRAY => TY_ARR, TAG_OBJECT => TY_OBJ, _ => 0,
            },
            Self::V(v) => match v {
                Value::Null => TY_NULL, Value::Bool(_) => TY_BOOL,
                Value::Number(n) => if n.is_i64() || n.is_u64() || n.as_f64().is_some_and(|f| f.fract() == 0.0 && f.is_finite()) { TY_INT | TY_NUM } else { TY_NUM },
                Value::String(_) => TY_STR, Value::Array(_) => TY_ARR, Value::Object(_) => TY_OBJ,
            },
        }
    }
    fn type_name(self) -> &'static str {
        match self {
            Self::B(d) => d.json_type(),
            Self::V(v) => match v { Value::Null => "NULL", Value::Bool(_) => "BOOLEAN", Value::Number(n) => if n.is_i64() || n.is_u64() { "INTEGER" } else { "DOUBLE" }, Value::String(_) => "STRING", Value::Array(_) => "ARRAY", Value::Object(_) => "OBJECT" },
        }
    }
    fn as_f64(self) -> Option<f64> { match self { Self::B(d) => d.as_f64(), Self::V(v) => v.as_f64() } }
    fn as_canonical_num(self) -> Option<CanonicalNum> {
        match self {
            Self::B(d) => d.as_canonical_num(),
            Self::V(v) => value_to_canonical_num(v),
        }
    }
    fn as_decimal(self) -> Option<Decimal> {
        match self {
            Self::B(d) => d.as_i64().map(Decimal::from).or_else(|| d.as_f64().and_then(|f| Decimal::try_from(f).ok())),
            Self::V(v) => v.as_i64().map(Decimal::from).or_else(|| v.as_u64().map(Decimal::from)).or_else(|| v.as_f64().and_then(|f| Decimal::try_from(f).ok())),
        }
    }
    fn as_str(self) -> Option<&'a str> { match self { Self::B(d) => d.as_str(), Self::V(v) => v.as_str() } }
    fn eq_jsonb(self, t: &Jsonb) -> bool { match self { Self::B(d) => d.cmp_json(&t.as_ref()) == Ordering::Equal, Self::V(v) => Jsonb::from_serde_value(v).as_ref().cmp_json(&t.as_ref()) == Ordering::Equal } }
}

fn value_to_canonical_num(v: &Value) -> Option<CanonicalNum> {
    let n = v.as_number()?;
    if let Some(i) = n.as_i64() { Some(CanonicalNum::from_i64(i)) }
    else if let Some(u) = n.as_u64() { Some(CanonicalNum::from_decimal(Decimal::from(u))) }
    else { n.as_f64().map(CanonicalNum::from_f64) }
}

fn val_sem_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true, (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Number(_), Value::Number(_)) => value_to_canonical_num(a) == value_to_canonical_num(b),
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| val_sem_eq(p, q)),
        (Value::Object(x), Value::Object(y)) => x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| val_sem_eq(v, w))),
        _ => false,
    }
}

#[derive(Debug, Clone)] pub enum CompiledSchema { Always(bool), Obj(Box<ObjSchema>) }
#[derive(Debug, Clone)] pub enum ItemsRule { Single(Box<CompiledSchema>), Tuple(Vec<CompiledSchema>) }
#[derive(Debug, Clone)]
pub struct ObjSchema {
    type_mask: u8, const_val: Option<Jsonb>, enum_vals: Option<Vec<Jsonb>>,
    min: Option<CanonicalNum>, max: Option<CanonicalNum>, excl_min: Option<CanonicalNum>, excl_max: Option<CanonicalNum>, multiple_of: Option<Decimal>,
    min_len: Option<u64>, max_len: Option<u64>, pattern: Option<String>,
    min_items: Option<u64>, max_items: Option<u64>, unique_items: bool,
    prefix_items: Option<Vec<CompiledSchema>>, items: Option<ItemsRule>,
    min_props: Option<u64>, max_props: Option<u64>, required: Vec<String>,
    properties: HashMap<String, CompiledSchema>, pattern_properties: Vec<(String, CompiledSchema)>,
    additional_properties: Option<Box<CompiledSchema>>,
    all_of: Vec<CompiledSchema>, any_of: Option<Vec<CompiledSchema>>, one_of: Option<Vec<CompiledSchema>>, not: Option<Box<CompiledSchema>>,
}

impl CompiledSchema {
    pub fn compile(schema: &Value) -> Self {
        if let Some(b) = schema.as_bool() { return Self::Always(b); }
        let Some(o) = schema.as_object() else { return Self::Always(true); };
        let type_mask = match o.get("type") { Some(Value::String(s)) => type_bit(s), Some(Value::Array(a)) => a.iter().filter_map(Value::as_str).fold(0u8, |m, t| m | type_bit(t)), _ => TY_ANY };
        let arr_c = |k: &str| o.get(k).and_then(Value::as_array).map(|a| a.iter().map(Self::compile).collect::<Vec<_>>());
        Self::Obj(Box::new(ObjSchema {
            type_mask, const_val: o.get("const").map(Jsonb::from_serde_value),
            enum_vals: o.get("enum").and_then(Value::as_array).map(|a| a.iter().map(Jsonb::from_serde_value).collect()),
            min: o.get("minimum").and_then(value_to_canonical_num), max: o.get("maximum").and_then(value_to_canonical_num),
            excl_min: o.get("exclusiveMinimum").and_then(value_to_canonical_num), excl_max: o.get("exclusiveMaximum").and_then(value_to_canonical_num),
            multiple_of: o.get("multipleOf").and_then(|v| v.as_i64().map(Decimal::from).or_else(|| v.as_f64().and_then(|f| Decimal::try_from(f).ok()))).filter(|d| *d > Decimal::ZERO),
            min_len: o.get("minLength").and_then(Value::as_u64), max_len: o.get("maxLength").and_then(Value::as_u64),
            pattern: o.get("pattern").and_then(Value::as_str).map(str::to_string),
            min_items: o.get("minItems").and_then(Value::as_u64), max_items: o.get("maxItems").and_then(Value::as_u64),
            unique_items: o.get("uniqueItems").and_then(Value::as_bool) == Some(true), prefix_items: arr_c("prefixItems"),
            items: o.get("items").map(|it| match it { Value::Array(a) => ItemsRule::Tuple(a.iter().map(Self::compile).collect()), s => ItemsRule::Single(Box::new(Self::compile(s))) }),
            min_props: o.get("minProperties").and_then(Value::as_u64), max_props: o.get("maxProperties").and_then(Value::as_u64),
            required: o.get("required").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect()).unwrap_or_default(),
            properties: o.get("properties").and_then(Value::as_object).map(|m| m.iter().map(|(k, v)| (k.clone(), Self::compile(v))).collect()).unwrap_or_default(),
            pattern_properties: o.get("patternProperties").and_then(Value::as_object).map(|m| m.iter().map(|(k, v)| (k.clone(), Self::compile(v))).collect()).unwrap_or_default(),
            additional_properties: o.get("additionalProperties").map(|ap| Box::new(Self::compile(ap))),
            all_of: arr_c("allOf").unwrap_or_default(), any_of: arr_c("anyOf"), one_of: arr_c("oneOf"), not: o.get("not").map(|n| Box::new(Self::compile(n))),
        }))
    }
    pub fn validate_jsonb(&self, doc: JsonbRef<'_>) -> Result<(), SchemaValidationError> { self.validate_node(JNode::B(doc), &mut Vec::new()) }
    pub fn validate_value(&self, doc: &Value) -> Result<(), SchemaValidationError> { self.validate_node(JNode::V(doc), &mut Vec::new()) }

    fn validate_node<'a>(&self, doc: JNode<'a>, segs: &mut Vec<PathSeg<'a>>) -> Result<(), SchemaValidationError> {
        let s = match self { Self::Always(true) => return Ok(()), Self::Always(false) => return Err(err(segs, "false", "schema is false")), Self::Obj(o) => o };
        if s.type_mask != TY_ANY && (doc.type_bits() & s.type_mask) == 0 { return Err(err(segs, "type", format!("value of type {} does not match expected schema type", doc.type_name()))); }
        if let Some(ref c) = s.const_val && !doc.eq_jsonb(c) { return Err(err(segs, "const", format!("value must equal {}", c.as_ref().to_json_string()))); }
        if let Some(ref vs) = s.enum_vals && !vs.iter().any(|v| doc.eq_jsonb(v)) { return Err(err(segs, "enum", "value is not in allowed enum set")); }
        if let Some(cn) = doc.as_canonical_num() {
            if let Some(m) = s.min && cn < m { return Err(err(segs, "minimum", "value < minimum")); }
            if let Some(m) = s.max && cn > m { return Err(err(segs, "maximum", "value > maximum")); }
            if let Some(m) = s.excl_min && cn <= m { return Err(err(segs, "exclusiveMinimum", "value <= exclusiveMinimum")); }
            if let Some(m) = s.excl_max && cn >= m { return Err(err(segs, "exclusiveMaximum", "value >= exclusiveMaximum")); }
            if let Some(m) = s.multiple_of && !doc.as_decimal().is_some_and(|d| d.checked_rem(m).is_some_and(|r| r.is_zero())) {
                let n = doc.as_f64().unwrap_or(0.0);
                return Err(err(segs, "multipleOf", format!("{n} is not a multiple of {m}")));
            }
        }
        if let Some(st) = doc.as_str() {
            if s.min_len.is_some() || s.max_len.is_some() {
                let len = st.chars().count() as u64;
                if let Some(m) = s.min_len && len < m { return Err(err(segs, "minLength", format!("string length {len} < minLength {m}"))); }
                if let Some(m) = s.max_len && len > m { return Err(err(segs, "maxLength", format!("string length {len} > maxLength {m}"))); }
            }
            if let Some(ref pat) = s.pattern && !regex_matches(pat, st) { return Err(err(segs, "pattern", format!("string does not match pattern '{pat}'"))); }
        }
        match doc {
            JNode::B(b) if b.array_len().is_some() => self.validate_array(s, b.array_iter().map(JNode::B), b.array_len().unwrap(), segs, Some(b), None)?,
            JNode::V(Value::Array(a)) => self.validate_array(s, a.iter().map(JNode::V), a.len(), segs, None, Some(a))?,
            JNode::B(b) if b.object_len().is_some() => self.validate_object(s, b.object_iter().map(|(k, v)| (k, JNode::B(v))), b.object_len().unwrap(), |rk| b.get_field(rk).is_some(), segs)?,
            JNode::V(Value::Object(m)) => self.validate_object(s, m.iter().map(|(k, v)| (k.as_str(), JNode::V(v))), m.len(), |rk| m.contains_key(rk), segs)?,
            _ => {}
        }
        for sub in &s.all_of { sub.validate_node(doc, segs)?; }
        if let Some(ref a) = s.any_of && !a.iter().any(|sub| sub.validate_node(doc, segs).is_ok()) { return Err(err(segs, "anyOf", "value does not match any schema in anyOf")); }
        if let Some(ref o) = s.one_of { let c = o.iter().filter(|sub| sub.validate_node(doc, segs).is_ok()).count(); if c != 1 { return Err(err(segs, "oneOf", format!("value matched {c} schemas in oneOf (expected exactly 1)"))); } }
        if let Some(ref n) = s.not && n.validate_node(doc, segs).is_ok() { return Err(err(segs, "not", "value must not match schema in 'not'")); }
        Ok(())
    }

    fn validate_array<'a>(&self, s: &ObjSchema, iter: impl Iterator<Item = JNode<'a>> + Clone, alen: usize, segs: &mut Vec<PathSeg<'a>>, raw_b: Option<JsonbRef<'a>>, raw_v: Option<&'a [Value]>) -> Result<(), SchemaValidationError> {
        if let Some(m) = s.min_items && (alen as u64) < m { return Err(err(segs, "minItems", format!("array length {alen} < minItems {m}"))); }
        if let Some(m) = s.max_items && (alen as u64) > m { return Err(err(segs, "maxItems", format!("array length {alen} > maxItems {m}"))); }
        if s.unique_items && alen > 1 {
            if let Some(b) = raw_b {
                if alen > 8 { let mut seen = HashSet::with_capacity(alen); for it in b.array_iter() { if !seen.insert(SemanticJsonbRef(it)) { return Err(err(segs, "uniqueItems", "array contains duplicate items")); } } }
                else { for i in 0..alen { let a = b.get_index(i).unwrap(); for j in (i + 1)..alen { if a.cmp_json(&b.get_index(j).unwrap()) == Ordering::Equal { return Err(err(segs, "uniqueItems", "array contains duplicate items")); } } } }
            } else if let Some(vs) = raw_v && alen <= 8 {
                for i in 0..alen { for j in (i + 1)..alen { if val_sem_eq(&vs[i], &vs[j]) { return Err(err(segs, "uniqueItems", "array contains duplicate items")); } } }
            } else {
                struct SemJsonb(Jsonb);
                impl PartialEq for SemJsonb { fn eq(&self, o: &Self) -> bool { SemanticJsonbRef(self.0.as_ref()) == SemanticJsonbRef(o.0.as_ref()) } }
                impl Eq for SemJsonb {}
                impl std::hash::Hash for SemJsonb { fn hash<H: std::hash::Hasher>(&self, s: &mut H) { SemanticJsonbRef(self.0.as_ref()).hash(s); } }
                let mut seen: HashSet<SemJsonb> = HashSet::with_capacity(alen);
                for it in iter.clone() {
                    let jb = match it { JNode::V(v) => Jsonb::from_serde_value(v), JNode::B(b) => b.to_owned_jsonb() };
                    if !seen.insert(SemJsonb(jb)) { return Err(err(segs, "uniqueItems", "array contains duplicate items")); }
                }
            }
        }
        let mut pfx_n = 0usize;
        if let Some(ref pfx) = s.prefix_items { for (i, (it, sub)) in iter.clone().zip(pfx).enumerate() { segs.push(PathSeg::Idx(i)); let r = sub.validate_node(it, segs); segs.pop(); r?; pfx_n = i + 1; } }
        match s.items.as_ref() {
            Some(ItemsRule::Tuple(ts)) => for (i, (it, sub)) in iter.zip(ts).enumerate() { segs.push(PathSeg::Idx(i)); let r = sub.validate_node(it, segs); segs.pop(); r?; },
            Some(ItemsRule::Single(sub)) => for (i, it) in iter.enumerate().skip(pfx_n) { segs.push(PathSeg::Idx(i)); let r = sub.validate_node(it, segs); segs.pop(); r?; },
            None => {}
        }
        Ok(())
    }

    fn validate_object<'a>(&self, s: &ObjSchema, iter: impl Iterator<Item = (&'a str, JNode<'a>)>, olen: usize, has_key: impl Fn(&str) -> bool, segs: &mut Vec<PathSeg<'a>>) -> Result<(), SchemaValidationError> {
        if let Some(m) = s.min_props && (olen as u64) < m { return Err(err(segs, "minProperties", format!("object has {olen} properties < {m}"))); }
        if let Some(m) = s.max_props && (olen as u64) > m { return Err(err(segs, "maxProperties", format!("object has {olen} properties > {m}"))); }
        for rk in &s.required { if !has_key(rk) { return Err(err(segs, "required", format!("missing required property '{rk}'"))); } }
        if !s.properties.is_empty() || !s.pattern_properties.is_empty() || s.additional_properties.is_some() {
            for (k, v) in iter {
                segs.push(PathSeg::Key(k));
                let mut matched = false;
                if let Some(ps) = s.properties.get(k) { matched = true; if let Err(e) = ps.validate_node(v, segs) { segs.pop(); return Err(e); } }
                for (pat, ps) in &s.pattern_properties { if regex_matches(pat, k) { matched = true; if let Err(e) = ps.validate_node(v, segs) { segs.pop(); return Err(e); } } }
                if !matched && let Some(ref ap) = s.additional_properties {
                    if matches!(**ap, Self::Always(false)) { let e = err(segs, "additionalProperties", format!("additional property '{k}' is not allowed")); segs.pop(); return Err(e); }
                    if let Err(e) = ap.validate_node(v, segs) { segs.pop(); return Err(e); }
                }
                segs.pop();
            }
        }
        Ok(())
    }
}

pub fn validate_json_schema(schema: &Value, doc: &Value) -> Result<(), SchemaValidationError> { CompiledSchema::compile(schema).validate_value(doc) }

/// O(P * T) time, O(P) space iterative Thompson NFA ECMA-262 subset matcher
/// (immune to exponential ReDoS, stack overflow, and O(P*T) OOM — INV-NEW-07).
pub fn regex_matches(pattern: &str, text: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    split_top_level_alts(pattern).into_iter().any(|alt| {
        let (anch, body) = match alt.strip_prefix('^') { Some(rest) => (true, rest), None => (false, alt) };
        let p: Vec<char> = body.chars().collect();
        nfa_match(&p, anch, &t)
    })
}
fn split_top_level_alts(pattern: &str) -> Vec<&str> {
    let (bytes, mut out, mut start, mut i, mut in_class) = (pattern.as_bytes(), Vec::new(), 0usize, 0usize, false);
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => {
                i += 1;
                if i < bytes.len() { i += pattern[i..].chars().next().map_or(1, char::len_utf8); }
            }
            b'[' if !in_class => {
                in_class = true;
                i += 1;
                if i < bytes.len() && bytes[i] == b'^' { i += 1; }
                if i < bytes.len() && bytes[i] == b']' { i += 1; }
            }
            b']' if in_class => { in_class = false; i += 1; }
            b'|' if !in_class => { out.push(&pattern[start..i]); i += 1; start = i; }
            _ => i += 1,
        }
    }
    out.push(&pattern[start..]);
    out
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Quant { One, Star, Plus, Opt, EndAnchor }
fn nfa_match(p: &[char], anchored_start: bool, t: &[char]) -> bool {
    let mut toks: Vec<(usize, usize, Quant)> = Vec::new();
    let mut pi = 0usize;
    while pi < p.len() {
        if p[pi] == '$' && pi + 1 == p.len() {
            toks.push((pi, pi + 1, Quant::EndAnchor));
            pi += 1;
        } else {
            let al = atom_len(p, pi);
            let (q, step) = match p.get(pi + al).copied() {
                Some('*') => (Quant::Star, al + 1),
                Some('+') => (Quant::Plus, al + 1),
                Some('?') => (Quant::Opt, al + 1),
                _ => (Quant::One, al),
            };
            toks.push((pi, pi + al, q));
            pi += step;
        }
    }
    let n = toks.len();
    let mut curr = vec![false; n + 1];
    let mut next = vec![false; n + 1];
    let eps_closure = |states: &mut [bool], at_end: bool| {
        for i in 0..n {
            if !states[i] { continue; }
            match toks[i].2 {
                Quant::Star | Quant::Opt => states[i + 1] = true,
                Quant::EndAnchor if at_end => states[i + 1] = true,
                _ => {}
            }
        }
    };
    for ti in 0..=t.len() {
        if ti == 0 || !anchored_start { curr[0] = true; }
        eps_closure(&mut curr, ti == t.len());
        if curr[n] { return true; }
        if ti == t.len() { break; }
        next.fill(false);
        let ch = t[ti];
        for i in 0..n {
            if !curr[i] { continue; }
            let (s, e, q) = toks[i];
            if q == Quant::EndAnchor { continue; }
            if match_atom(&p[s..e], ch) {
                match q {
                    Quant::One | Quant::Opt => next[i + 1] = true,
                    Quant::Star | Quant::Plus => { next[i] = true; next[i + 1] = true; }
                    Quant::EndAnchor => {}
                }
            }
        }
        std::mem::swap(&mut curr, &mut next);
    }
    false
}
fn atom_len(p: &[char], pi: usize) -> usize {
    match p[pi] {
        '\\' => (pi + 2).min(p.len()) - pi,
        '[' => {
            let mut j = pi + 1;
            if j < p.len() && p[j] == '^' { j += 1; }
            if j < p.len() && p[j] == ']' { j += 1; }
            while j < p.len() && p[j] != ']' { j += if p[j] == '\\' && j + 1 < p.len() { 2 } else { 1 }; }
            if j < p.len() { j - pi + 1 } else { 1 }
        }
        _ => 1,
    }
}
fn match_atom(a: &[char], ch: char) -> bool {
    match a[0] {
        '.' => ch != '\n',
        '\\' if a.len() == 2 => match a[1] { 'd' => ch.is_ascii_digit(), 'D' => !ch.is_ascii_digit(), 'w' => ch.is_ascii_alphanumeric() || ch == '_', 'W' => !(ch.is_ascii_alphanumeric() || ch == '_'), 's' => ch.is_whitespace(), 'S' => !ch.is_whitespace(), l => ch == l },
        '[' if a.len() >= 2 && *a.last().unwrap() == ']' => {
            let (neg, inn) = if a[1] == '^' { (true, &a[2..a.len() - 1]) } else { (false, &a[1..a.len() - 1]) };
            let (mut i, mut hit) = (0, false);
            while i < inn.len() {
                if i + 2 < inn.len() && inn[i + 1] == '-' { hit |= ch >= inn[i] && ch <= inn[i + 2]; i += 3; }
                else if inn[i] == '\\' && i + 1 < inn.len() { hit |= match_atom(&inn[i..i + 2], ch); i += 2; }
                else { hit |= ch == inn[i]; i += 1; }
            }
            if neg { !hit } else { hit }
        }
        l => ch == l,
    }
}
