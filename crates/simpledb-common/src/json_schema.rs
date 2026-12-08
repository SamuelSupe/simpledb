use std::cmp::Ordering; use std::collections::{HashMap, HashSet}; use rust_decimal::Decimal; use serde_json::Value;
use crate::jsonb::{Jsonb, JsonbRef, SemanticJsonbRef, TAG_ARRAY, TAG_FALSE, TAG_FLOAT64, TAG_INT32, TAG_INT64, TAG_NULL, TAG_OBJECT, TAG_STRING, TAG_TRUE};
use crate::types::CanonicalNum;
#[derive(Debug, Clone, PartialEq, Eq)] pub struct SchemaValidationError { pub path: String, pub keyword: String, pub message: String }
const TY_NULL: u8 = 1; const TY_BOOL: u8 = 2; const TY_INT: u8 = 4; const TY_NUM: u8 = 8;
const TY_STR: u8 = 16; const TY_ARR: u8 = 32; const TY_OBJ: u8 = 64; const TY_ANY: u8 = 0x7F;
fn type_bit(n: &str) -> u8 { match n { "null" => TY_NULL, "boolean" => TY_BOOL, "integer" => TY_INT, "number" => TY_NUM, "string" => TY_STR, "array" => TY_ARR, "object" => TY_OBJ, _ => 0 } }
enum PathSeg<'a> { Key(&'a str), Idx(usize) }
fn err(segs: &[PathSeg<'_>], keyword: &str, msg: impl Into<String>) -> SchemaValidationError { let mut path = String::from("$");
    for s in segs { match s { PathSeg::Key(k) => { path.push('.'); path.push_str(k); } PathSeg::Idx(i) => { path.push('['); path.push_str(&i.to_string()); path.push(']'); } } }
    SchemaValidationError { path, keyword: keyword.into(), message: msg.into() } }
fn value_to_canonical_num(v: &Value) -> Option<CanonicalNum> { let n = v.as_number()?;
    if let Some(i) = n.as_i64() { Some(CanonicalNum::from_i64(i)) }
    else if let Some(u) = n.as_u64() { Some(CanonicalNum::from_decimal(Decimal::from(u))) } else { n.as_f64().map(CanonicalNum::from_f64) }
    }
fn val_sem_eq(a: &Value, b: &Value) -> bool { match (a, b) {
        (Value::Null, Value::Null) => true, (Value::Bool(x), Value::Bool(y)) => x == y, (Value::String(x), Value::String(y)) => x == y,
        (Value::Number(_), Value::Number(_)) => value_to_canonical_num(a) == value_to_canonical_num(b),
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| val_sem_eq(p, q)),
        (Value::Object(x), Value::Object(y)) => x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| val_sem_eq(v, w))),
        _ => false, } }
#[derive(Clone, Copy)] enum JNode<'a> { B(JsonbRef<'a>), V(&'a Value) } impl<'a> JNode<'a> { fn type_bits(self) -> u8 { match self {
            Self::B(d) => match d.tag() { TAG_NULL => TY_NULL, TAG_FALSE | TAG_TRUE => TY_BOOL, TAG_INT32 | TAG_INT64 => TY_INT | TY_NUM,
            TAG_FLOAT64 => if d.as_f64().is_some_and(|f| f.fract() == 0.0 && f.is_finite()) { TY_INT | TY_NUM } else { TY_NUM },
            TAG_STRING => TY_STR, TAG_ARRAY => TY_ARR, TAG_OBJECT => TY_OBJ, _ => 0, }, Self::V(v) => match v {
            Value::Null => TY_NULL, Value::Bool(_) => TY_BOOL,
            Value::Number(n) => if n.is_i64() || n.is_u64() || n.as_f64().is_some_and(|f| f.fract() == 0.0 && f.is_finite()) { TY_INT | TY_NUM } else { TY_NUM },
            Value::String(_) => TY_STR, Value::Array(_) => TY_ARR, Value::Object(_) => TY_OBJ, }, } } fn type_name(self) -> &'static str {
        match self { Self::B(d) => d.json_type(),
            Self::V(v) => match v { Value::Null => "NULL", Value::Bool(_) => "BOOLEAN", Value::Number(n) => if n.is_i64() || n.is_u64() { "INTEGER" } else { "DOUBLE" }, Value::String(_) => "STRING", Value::Array(_) => "ARRAY", Value::Object(_) => "OBJECT" },
            } } fn as_f64(self) -> Option<f64> { match self { Self::B(d) => d.as_f64(), Self::V(v) => v.as_f64() } }
    fn as_canonical_num(self) -> Option<CanonicalNum> { match self { Self::B(d) => d.as_canonical_num(), Self::V(v) => value_to_canonical_num(v) } }
    fn as_decimal(self) -> Option<Decimal> { match self {
            Self::B(d) => d.as_i64().map(Decimal::from).or_else(|| d.as_f64().and_then(|f| Decimal::try_from(f).ok())),
            Self::V(v) => v.as_i64().map(Decimal::from).or_else(|| v.as_u64().map(Decimal::from)).or_else(|| v.as_f64().and_then(|f| Decimal::try_from(f).ok())),
            } } fn as_str(self) -> Option<&'a str> { match self { Self::B(d) => d.as_str(), Self::V(v) => v.as_str() } }
    fn eq_jsonb(self, t: &Jsonb) -> bool { match self { Self::B(d) => d.cmp_json(&t.as_ref()) == Ordering::Equal, Self::V(v) => Jsonb::from_serde_value(v).as_ref().cmp_json(&t.as_ref()) == Ordering::Equal } }
    }
#[derive(Debug, Clone)] pub enum CompiledSchema { Always(bool), Obj(Box<ObjSchema>) }
#[derive(Debug, Clone)] pub enum ItemsRule { Single(Box<CompiledSchema>), Tuple(Vec<CompiledSchema>) }
#[derive(Debug, Clone)] pub struct ObjSchema { type_mask: u8, const_val: Option<Jsonb>, enum_vals: Option<Vec<Jsonb>>,
    min: Option<CanonicalNum>, max: Option<CanonicalNum>, excl_min: Option<CanonicalNum>, excl_max: Option<CanonicalNum>, multiple_of: Option<Decimal>,
    min_len: Option<u64>, max_len: Option<u64>, pattern: Option<String>, min_items: Option<u64>, max_items: Option<u64>, unique_items: bool,
    prefix_items: Option<Vec<CompiledSchema>>, items: Option<ItemsRule>, min_props: Option<u64>, max_props: Option<u64>, required: Vec<String>,
    properties: HashMap<String, CompiledSchema>, pattern_properties: Vec<(String, CompiledSchema)>, additional_properties: Option<Box<CompiledSchema>>,
    all_of: Vec<CompiledSchema>, any_of: Option<Vec<CompiledSchema>>, one_of: Option<Vec<CompiledSchema>>, not: Option<Box<CompiledSchema>>,
    }
impl CompiledSchema { pub fn compile(schema: &Value) -> Self { if let Some(b) = schema.as_bool() { return Self::Always(b); }
        let Some(o) = schema.as_object() else { return Self::Always(true); };
        let type_mask = match o.get("type") { Some(Value::String(s)) => type_bit(s), Some(Value::Array(a)) => a.iter().filter_map(Value::as_str).fold(0u8, |m, t| m | type_bit(t)), _ => TY_ANY };
        let arr_c = |k: &str| o.get(k).and_then(Value::as_array).map(|a| a.iter().map(Self::compile).collect::<Vec<_>>());
        Self::Obj(Box::new(ObjSchema { type_mask, const_val: o.get("const").map(Jsonb::from_serde_value),
            enum_vals: o.get("enum").and_then(Value::as_array).map(|a| a.iter().map(Jsonb::from_serde_value).collect()),
            min: o.get("minimum").and_then(value_to_canonical_num), max: o.get("maximum").and_then(value_to_canonical_num),
            excl_min: o.get("exclusiveMinimum").and_then(value_to_canonical_num), excl_max: o.get("exclusiveMaximum").and_then(value_to_canonical_num),
            multiple_of: o.get("multipleOf").and_then(|v| v.as_i64().map(Decimal::from).or_else(|| v.as_u64().map(Decimal::from)).or_else(|| v.as_f64().and_then(|f| Decimal::try_from(f).ok()))).filter(|d| *d > Decimal::ZERO),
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
            })) }
    pub fn validate_jsonb(&self, doc: JsonbRef<'_>) -> Result<(), SchemaValidationError> { self.validate_node(JNode::B(doc), &mut Vec::new()) }
    pub fn validate_value(&self, doc: &Value) -> Result<(), SchemaValidationError> { self.validate_node(JNode::V(doc), &mut Vec::new()) }
    fn validate_node<'a>(&self, doc: JNode<'a>, segs: &mut Vec<PathSeg<'a>>) -> Result<(), SchemaValidationError> {
        let s = match self { Self::Always(true) => return Ok(()), Self::Always(false) => return Err(err(segs, "false", "schema is false")), Self::Obj(o) => o };
        if s.type_mask != TY_ANY && (doc.type_bits() & s.type_mask) == 0 { return Err(err(segs, "type", format!("value of type {} does not match expected schema type", doc.type_name()))); }
        if let Some(ref c) = s.const_val && !doc.eq_jsonb(c) { return Err(err(segs, "const", format!("value must equal {}", c.as_ref().to_json_string()))); }
        if let Some(ref vs) = s.enum_vals && !vs.iter().any(|v| doc.eq_jsonb(v)) { return Err(err(segs, "enum", "value is not in allowed enum set")); }
        if let Some(cn) = doc.as_canonical_num() { if let Some(m) = s.min && cn < m { return Err(err(segs, "minimum", "value < minimum")); }
            if let Some(m) = s.max && cn > m { return Err(err(segs, "maximum", "value > maximum")); }
            if let Some(m) = s.excl_min && cn <= m { return Err(err(segs, "exclusiveMinimum", "value <= exclusiveMinimum")); }
            if let Some(m) = s.excl_max && cn >= m { return Err(err(segs, "exclusiveMaximum", "value >= exclusiveMaximum")); }
            if let Some(m) = s.multiple_of && !doc.as_decimal().is_some_and(|d| d.checked_rem(m).is_some_and(|r| r.is_zero())) {
            return Err(err(segs, "multipleOf", format!("{} is not a multiple of {m}", doc.as_f64().unwrap_or(0.0)))); } }
        if let Some(st) = doc.as_str() { if s.min_len.is_some() || s.max_len.is_some() { let len = st.chars().count() as u64;
            if let Some(m) = s.min_len && len < m { return Err(err(segs, "minLength", format!("string length {len} < minLength {m}"))); }
            if let Some(m) = s.max_len && len > m { return Err(err(segs, "maxLength", format!("string length {len} > maxLength {m}"))); } }
            if let Some(ref pat) = s.pattern && !regex_matches(pat, st) { return Err(err(segs, "pattern", format!("string does not match pattern '{pat}'"))); }
            } match doc {
            JNode::B(b) if b.array_len().is_some() => self.validate_array(s, b.array_iter().map(JNode::B), b.array_len().unwrap(), segs, Some(b), None)?,
            JNode::V(Value::Array(a)) => self.validate_array(s, a.iter().map(JNode::V), a.len(), segs, None, Some(a))?,
            JNode::B(b) if b.object_len().is_some() => self.validate_object(s, b.object_iter().map(|(k, v)| (k, JNode::B(v))), b.object_len().unwrap(), |rk| b.get_field(rk).is_some(), segs)?,
            JNode::V(Value::Object(m)) => self.validate_object(s, m.iter().map(|(k, v)| (k.as_str(), JNode::V(v))), m.len(), |rk| m.contains_key(rk), segs)?,
            _ => {} } for sub in &s.all_of { sub.validate_node(doc, segs)?; }
        if let Some(ref a) = s.any_of && !a.iter().any(|sub| sub.validate_node(doc, segs).is_ok()) { return Err(err(segs, "anyOf", "value does not match any schema in anyOf")); }
        if let Some(ref o) = s.one_of { let c = o.iter().filter(|sub| sub.validate_node(doc, segs).is_ok()).count(); if c != 1 { return Err(err(segs, "oneOf", format!("value matched {c} schemas in oneOf (expected exactly 1)"))); } }
        if let Some(ref n) = s.not && n.validate_node(doc, segs).is_ok() { return Err(err(segs, "not", "value must not match schema in 'not'")); }
        Ok(()) }
    fn validate_array<'a>(&self, s: &ObjSchema, iter: impl Iterator<Item = JNode<'a>> + Clone, alen: usize, segs: &mut Vec<PathSeg<'a>>, raw_b: Option<JsonbRef<'a>>, raw_v: Option<&'a [Value]>) -> Result<(), SchemaValidationError> {
        if let Some(m) = s.min_items && (alen as u64) < m { return Err(err(segs, "minItems", format!("array length {alen} < minItems {m}"))); }
        if let Some(m) = s.max_items && (alen as u64) > m { return Err(err(segs, "maxItems", format!("array length {alen} > maxItems {m}"))); }
        if s.unique_items && alen > 1 { if let Some(b) = raw_b {
            if alen > 8 { let mut seen = HashSet::with_capacity(alen); for it in b.array_iter() { if !seen.insert(SemanticJsonbRef(it)) { return Err(err(segs, "uniqueItems", "array contains duplicate items")); } } }
            else { for i in 0..alen { let a = b.get_index(i).unwrap(); for j in (i + 1)..alen { if a.cmp_json(&b.get_index(j).unwrap()) == Ordering::Equal { return Err(err(segs, "uniqueItems", "array contains duplicate items")); } } } }
            } else if let Some(vs) = raw_v && alen <= 8 {
            for i in 0..alen { for j in (i + 1)..alen { if val_sem_eq(&vs[i], &vs[j]) { return Err(err(segs, "uniqueItems", "array contains duplicate items")); } } }
            } else { struct SemJsonb(Jsonb);
            impl PartialEq for SemJsonb { fn eq(&self, o: &Self) -> bool { SemanticJsonbRef(self.0.as_ref()) == SemanticJsonbRef(o.0.as_ref()) } }
            impl Eq for SemJsonb {}
            impl std::hash::Hash for SemJsonb { fn hash<H: std::hash::Hasher>(&self, s: &mut H) { SemanticJsonbRef(self.0.as_ref()).hash(s); } }
            let mut seen: HashSet<SemJsonb> = HashSet::with_capacity(alen); for it in iter.clone() {
            let jb = match it { JNode::V(v) => Jsonb::from_serde_value(v), JNode::B(b) => b.to_owned_jsonb() };
            if !seen.insert(SemJsonb(jb)) { return Err(err(segs, "uniqueItems", "array contains duplicate items")); } } } }
        let mut pfx_n = 0usize;
        if let Some(ref pfx) = s.prefix_items { for (i, (it, sub)) in iter.clone().zip(pfx).enumerate() { segs.push(PathSeg::Idx(i)); let r = sub.validate_node(it, segs); segs.pop(); r?; pfx_n = i + 1; } }
        match s.items.as_ref() {
            Some(ItemsRule::Tuple(ts)) => for (i, (it, sub)) in iter.zip(ts).enumerate() { segs.push(PathSeg::Idx(i)); let r = sub.validate_node(it, segs); segs.pop(); r?; },
            Some(ItemsRule::Single(sub)) => for (i, it) in iter.enumerate().skip(pfx_n) { segs.push(PathSeg::Idx(i)); let r = sub.validate_node(it, segs); segs.pop(); r?; },
            None => {} } Ok(()) }
    fn validate_object<'a>(&self, s: &ObjSchema, iter: impl Iterator<Item = (&'a str, JNode<'a>)>, olen: usize, has_key: impl Fn(&str) -> bool, segs: &mut Vec<PathSeg<'a>>) -> Result<(), SchemaValidationError> {
        if let Some(m) = s.min_props && (olen as u64) < m { return Err(err(segs, "minProperties", format!("object has {olen} properties < {m}"))); }
        if let Some(m) = s.max_props && (olen as u64) > m { return Err(err(segs, "maxProperties", format!("object has {olen} properties > {m}"))); }
        for rk in &s.required { if !has_key(rk) { return Err(err(segs, "required", format!("missing required property '{rk}'"))); } }
        if !s.properties.is_empty() || !s.pattern_properties.is_empty() || s.additional_properties.is_some() { for (k, v) in iter {
            segs.push(PathSeg::Key(k)); let mut matched = false;
            if let Some(ps) = s.properties.get(k) { matched = true; if let Err(e) = ps.validate_node(v, segs) { segs.pop(); return Err(e); } }
            for (pat, ps) in &s.pattern_properties { if regex_matches(pat, k) { matched = true; if let Err(e) = ps.validate_node(v, segs) { segs.pop(); return Err(e); } } }
            if !matched && let Some(ref ap) = s.additional_properties {
            if matches!(**ap, Self::Always(false)) { let e = err(segs, "additionalProperties", format!("additional property '{k}' is not allowed")); segs.pop(); return Err(e); }
            if let Err(e) = ap.validate_node(v, segs) { segs.pop(); return Err(e); } } segs.pop(); } } Ok(()) } }
pub fn validate_json_schema(schema: &Value, doc: &Value) -> Result<(), SchemaValidationError> { CompiledSchema::compile(schema).validate_value(doc) }
pub fn regex_matches(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let Some(nfa) = compile_thompson_nfa(&p) else { return false; };
    nfa.matches(&t)
}

#[derive(Clone)]
enum AtomMatcher {
    Any,
    Lit(char),
    Digit(bool),
    Word(bool),
    Space(bool),
    Class { neg: bool, items: Vec<ClassItem> },
}
#[derive(Clone)]
enum ClassItem {
    Lit(char),
    Range(char, char),
    Digit(bool),
    Word(bool),
    Space(bool),
}
impl AtomMatcher {
    #[inline]
    fn matches(&self, ch: char) -> bool {
        match self {
            Self::Any => ch != '\n',
            Self::Lit(c) => ch == *c,
            Self::Digit(neg) => ch.is_ascii_digit() ^ *neg,
            Self::Word(neg) => (ch.is_ascii_alphanumeric() || ch == '_') ^ *neg,
            Self::Space(neg) => ch.is_whitespace() ^ *neg,
            Self::Class { neg, items } => {
                let hit = items.iter().any(|it| match it {
                    ClassItem::Lit(c) => ch == *c,
                    ClassItem::Range(a, b) => ch >= *a && ch <= *b,
                    ClassItem::Digit(n) => ch.is_ascii_digit() ^ *n,
                    ClassItem::Word(n) => (ch.is_ascii_alphanumeric() || ch == '_') ^ *n,
                    ClassItem::Space(n) => ch.is_whitespace() ^ *n,
                });
                hit ^ *neg
            }
        }
    }
}

#[derive(Clone)]
enum NfaState {
    Match,
    Atom(AtomMatcher, usize),
    AnchorStart(usize),
    AnchorEnd(usize),
    Split(usize, usize),
    Jump(usize),
}

struct ThompsonNfa {
    states: Vec<NfaState>,
    start: usize,
}

const MAX_NFA_STATES: usize = 131_072;

#[derive(Clone)]
struct Frag {
    start: usize,
    outs: Vec<usize>,
}

fn patch_outs(states: &mut [NfaState], outs: &[usize], target: usize) {
    for &idx in outs {
        match &mut states[idx] {
            NfaState::Atom(_, next) | NfaState::AnchorStart(next) | NfaState::AnchorEnd(next) | NfaState::Jump(next) => *next = target,
            NfaState::Split(_, out2) => *out2 = target,
            NfaState::Match => {}
        }
    }
}

fn clone_fragment(states: &mut Vec<NfaState>, frag: &Frag, range_start: usize, range_end: usize) -> Option<Frag> {
    let len = range_end - range_start;
    if states.len().saturating_add(len) > MAX_NFA_STATES { return None; }
    let base = states.len();
    let remap = |t: usize| if t == usize::MAX { usize::MAX } else { base + (t - range_start) };
    for i in range_start..range_end {
        let cloned = match states[i].clone() {
            NfaState::Match => NfaState::Match,
            NfaState::Atom(m, n) => NfaState::Atom(m, remap(n)),
            NfaState::AnchorStart(n) => NfaState::AnchorStart(remap(n)),
            NfaState::AnchorEnd(n) => NfaState::AnchorEnd(remap(n)),
            NfaState::Jump(n) => NfaState::Jump(remap(n)),
            NfaState::Split(a, b) => NfaState::Split(remap(a), remap(b)),
        };
        states.push(cloned);
    }
    let outs = frag.outs.iter().map(|&idx| base + (idx - range_start)).collect();
    Some(Frag { start: base + (frag.start - range_start), outs })
}

fn parse_escape_class_item(ch: char) -> ClassItem {
    match ch {
        'd' => ClassItem::Digit(false),
        'D' => ClassItem::Digit(true),
        'w' => ClassItem::Word(false),
        'W' => ClassItem::Word(true),
        's' => ClassItem::Space(false),
        'S' => ClassItem::Space(true),
        'n' => ClassItem::Lit('\n'),
        'r' => ClassItem::Lit('\r'),
        't' => ClassItem::Lit('\t'),
        c => ClassItem::Lit(c),
    }
}

fn parse_escape_atom(ch: char) -> AtomMatcher {
    match ch {
        'd' => AtomMatcher::Digit(false),
        'D' => AtomMatcher::Digit(true),
        'w' => AtomMatcher::Word(false),
        'W' => AtomMatcher::Word(true),
        's' => AtomMatcher::Space(false),
        'S' => AtomMatcher::Space(true),
        'n' => AtomMatcher::Lit('\n'),
        'r' => AtomMatcher::Lit('\r'),
        't' => AtomMatcher::Lit('\t'),
        c => AtomMatcher::Lit(c),
    }
}

fn parse_char_class(p: &[char], pos: &mut usize) -> AtomMatcher {
    let start = *pos;
    *pos += 1; // skip '['
    let neg = if *pos < p.len() && p[*pos] == '^' { *pos += 1; true } else { false };
    let mut items = Vec::new();
    let mut first = true;
    while *pos < p.len() {
        if p[*pos] == ']' && !first {
            *pos += 1;
            return AtomMatcher::Class { neg, items };
        }
        first = false;
        let (first_item, first_lit) = if p[*pos] == '\\' && *pos + 1 < p.len() {
            let it = parse_escape_class_item(p[*pos + 1]);
            let lit = if let ClassItem::Lit(c) = it { Some(c) } else { None };
            *pos += 2;
            (it, lit)
        } else {
            let c = p[*pos];
            *pos += 1;
            (ClassItem::Lit(c), Some(c))
        };
        if let Some(lo) = first_lit && *pos + 1 < p.len() && p[*pos] == '-' && p[*pos + 1] != ']' {
            let saved = *pos;
            *pos += 1; // skip '-'
            let hi_opt = if p[*pos] == '\\' && *pos + 1 < p.len() {
                if let ClassItem::Lit(c) = parse_escape_class_item(p[*pos + 1]) { *pos += 2; Some(c) } else { None }
            } else {
                let c = p[*pos];
                *pos += 1;
                Some(c)
            };
            if let Some(hi) = hi_opt {
                items.push(ClassItem::Range(lo, hi));
                continue;
            }
            *pos = saved;
        }
        items.push(first_item);
    }
    // Unclosed '[': treat literally
    *pos = start + 1;
    AtomMatcher::Lit('[')
}

fn try_parse_brace_quant(p: &[char], pos: &mut usize) -> Option<(usize, Option<usize>)> {
    if *pos >= p.len() || p[*pos] != '{' { return None; }
    let mut i = *pos + 1;
    let d1_start = i;
    while i < p.len() && p[i].is_ascii_digit() { i += 1; }
    if i == d1_start || i >= p.len() { return None; }
    let min: usize = p[d1_start..i].iter().collect::<String>().parse().ok()?;
    if p[i] == '}' {
        *pos = i + 1;
        return Some((min, Some(min)));
    }
    if p[i] != ',' { return None; }
    i += 1;
    if i < p.len() && p[i] == '}' {
        *pos = i + 1;
        return Some((min, None));
    }
    let d2_start = i;
    while i < p.len() && p[i].is_ascii_digit() { i += 1; }
    if i == d2_start || i >= p.len() || p[i] != '}' { return None; }
    let max: usize = p[d2_start..i].iter().collect::<String>().parse().ok()?;
    if max < min { return None; }
    *pos = i + 1;
    Some((min, Some(max)))
}

struct GroupFrame {
    alts: Vec<Option<Frag>>,
    cur: Option<Frag>,
}

fn concat_frags(states: &mut [NfaState], a: Option<Frag>, b: Frag) -> Frag {
    match a {
        None => b,
        Some(af) => {
            patch_outs(states, &af.outs, b.start);
            Frag { start: af.start, outs: b.outs }
        }
    }
}

fn make_empty_frag(states: &mut Vec<NfaState>) -> Option<Frag> {
    if states.len() >= MAX_NFA_STATES { return None; }
    let id = states.len();
    states.push(NfaState::Jump(usize::MAX));
    Some(Frag { start: id, outs: vec![id] })
}

fn finish_group(states: &mut Vec<NfaState>, mut frame: GroupFrame) -> Option<Frag> {
    frame.alts.push(frame.cur);
    let mut acc: Option<Frag> = None;
    for alt in frame.alts {
        let f = match alt { Some(f) => f, None => make_empty_frag(states)? };
        acc = Some(match acc {
            None => f,
            Some(prev) => {
                if states.len() >= MAX_NFA_STATES { return None; }
                let sp = states.len();
                states.push(NfaState::Split(prev.start, f.start));
                let mut outs = prev.outs;
                outs.extend(f.outs);
                Frag { start: sp, outs }
            }
        });
    }
    acc
}

fn apply_quantifier(states: &mut Vec<NfaState>, mut frag: Frag, frag_start_idx: usize, p: &[char], pos: &mut usize) -> Option<Frag> {
    if *pos >= p.len() { return Some(frag); }
    let frag_end_idx = states.len();
    match p[*pos] {
        '*' => {
            *pos += 1;
            if *pos < p.len() && p[*pos] == '?' { *pos += 1; }
            if states.len() >= MAX_NFA_STATES { return None; }
            let sp = states.len();
            states.push(NfaState::Split(frag.start, usize::MAX));
            patch_outs(states, &frag.outs, sp);
            Some(Frag { start: sp, outs: vec![sp] })
        }
        '+' => {
            *pos += 1;
            if *pos < p.len() && p[*pos] == '?' { *pos += 1; }
            if states.len() >= MAX_NFA_STATES { return None; }
            let sp = states.len();
            states.push(NfaState::Split(frag.start, usize::MAX));
            patch_outs(states, &frag.outs, sp);
            Some(Frag { start: frag.start, outs: vec![sp] })
        }
        '?' => {
            *pos += 1;
            if *pos < p.len() && p[*pos] == '?' { *pos += 1; }
            if states.len() >= MAX_NFA_STATES { return None; }
            let sp = states.len();
            states.push(NfaState::Split(frag.start, usize::MAX));
            frag.outs.push(sp);
            Some(Frag { start: sp, outs: frag.outs })
        }
        '{' => {
            let Some((min, max_opt)) = try_parse_brace_quant(p, pos) else { return Some(frag); };
            if *pos < p.len() && p[*pos] == '?' { *pos += 1; }
            let cap_reps = max_opt.unwrap_or(min).saturating_add(1);
            if cap_reps > 1000 || states.len().saturating_add(cap_reps.saturating_mul(frag_end_idx - frag_start_idx)) > MAX_NFA_STATES {
                return None;
            }
            // Build `min` mandatory copies + optional tail
            let mut acc: Option<Frag> = None;
            for _ in 0..min {
                let copy = clone_fragment(states, &frag, frag_start_idx, frag_end_idx)?;
                acc = Some(concat_frags(states, acc, copy));
            }
            match max_opt {
                None => {
                    // `{min,}` -> append `frag*` using original `frag`
                    if states.len() >= MAX_NFA_STATES { return None; }
                    let sp = states.len();
                    states.push(NfaState::Split(frag.start, usize::MAX));
                    patch_outs(states, &frag.outs, sp);
                    let star = Frag { start: sp, outs: vec![sp] };
                    Some(concat_frags(states, acc, star))
                }
                Some(max) => {
                    for _ in min..max {
                        let mut copy = clone_fragment(states, &frag, frag_start_idx, frag_end_idx)?;
                        if states.len() >= MAX_NFA_STATES { return None; }
                        let sp = states.len();
                        states.push(NfaState::Split(copy.start, usize::MAX));
                        copy.outs.push(sp);
                        acc = Some(concat_frags(states, acc, Frag { start: sp, outs: copy.outs }));
                    }
                    match acc {
                        Some(f) => Some(f),
                        None => make_empty_frag(states),
                    }
                }
            }
        }
        _ => Some(frag),
    }
}

fn compile_thompson_nfa(p: &[char]) -> Option<ThompsonNfa> {
    let mut states: Vec<NfaState> = Vec::with_capacity(p.len().min(4096) + 4);
    let mut stack: Vec<(GroupFrame, usize)> = vec![(GroupFrame { alts: Vec::new(), cur: None }, 0)];
    let mut pos = 0usize;
    while pos < p.len() {
        match p[pos] {
            '(' => {
                pos += 1;
                if pos + 1 < p.len() && p[pos] == '?' && p[pos + 1] == ':' {
                    pos += 2;
                }
                stack.push((GroupFrame { alts: Vec::new(), cur: None }, states.len()));
            }
            ')' => {
                pos += 1;
                if stack.len() > 1 {
                    let (frame, g_start) = stack.pop().unwrap();
                    let grp = finish_group(&mut states, frame)?;
                    let grp = apply_quantifier(&mut states, grp, g_start, p, &mut pos)?;
                    let top = stack.last_mut().unwrap();
                    top.0.cur = Some(concat_frags(&mut states, top.0.cur.take(), grp));
                } else {
                    // Unmatched ')': treat as literal
                    if states.len() >= MAX_NFA_STATES { return None; }
                    let id = states.len();
                    states.push(NfaState::Atom(AtomMatcher::Lit(')'), usize::MAX));
                    let f = apply_quantifier(&mut states, Frag { start: id, outs: vec![id] }, id, p, &mut pos)?;
                    let top = stack.last_mut().unwrap();
                    top.0.cur = Some(concat_frags(&mut states, top.0.cur.take(), f));
                }
            }
            '|' => {
                pos += 1;
                let top = stack.last_mut().unwrap();
                let prev = top.0.cur.take();
                top.0.alts.push(prev);
            }
            '^' => {
                pos += 1;
                if states.len() >= MAX_NFA_STATES { return None; }
                let id = states.len();
                states.push(NfaState::AnchorStart(usize::MAX));
                let top = stack.last_mut().unwrap();
                top.0.cur = Some(concat_frags(&mut states, top.0.cur.take(), Frag { start: id, outs: vec![id] }));
            }
            '$' => {
                pos += 1;
                if states.len() >= MAX_NFA_STATES { return None; }
                let id = states.len();
                states.push(NfaState::AnchorEnd(usize::MAX));
                let top = stack.last_mut().unwrap();
                top.0.cur = Some(concat_frags(&mut states, top.0.cur.take(), Frag { start: id, outs: vec![id] }));
            }
            _ => {
                let matcher = match p[pos] {
                    '.' => { pos += 1; AtomMatcher::Any }
                    '\\' => {
                        pos += 1;
                        if pos < p.len() { let m = parse_escape_atom(p[pos]); pos += 1; m } else { AtomMatcher::Lit('\\') }
                    }
                    '[' => parse_char_class(p, &mut pos),
                    c => { pos += 1; AtomMatcher::Lit(c) }
                };
                if states.len() >= MAX_NFA_STATES { return None; }
                let id = states.len();
                states.push(NfaState::Atom(matcher, usize::MAX));
                let f = apply_quantifier(&mut states, Frag { start: id, outs: vec![id] }, id, p, &mut pos)?;
                let top = stack.last_mut().unwrap();
                top.0.cur = Some(concat_frags(&mut states, top.0.cur.take(), f));
            }
        }
    }
    while stack.len() > 1 {
        let (frame, _) = stack.pop().unwrap();
        let grp = finish_group(&mut states, frame)?;
        let top = stack.last_mut().unwrap();
        top.0.cur = Some(concat_frags(&mut states, top.0.cur.take(), grp));
    }
    let root = finish_group(&mut states, stack.pop().unwrap().0)?;
    if states.len() >= MAX_NFA_STATES { return None; }
    let match_id = states.len();
    states.push(NfaState::Match);
    patch_outs(&mut states, &root.outs, match_id);
    Some(ThompsonNfa { states, start: root.start })
}

impl ThompsonNfa {
    #[allow(clippy::too_many_arguments)]
    fn add_state(&self, s: usize, ti: usize, tlen: usize, mark: u32, seen: &mut [u32], out: &mut Vec<usize>, work: &mut Vec<usize>) {
        work.clear();
        work.push(s);
        while let Some(cur) = work.pop() {
            if seen[cur] == mark { continue; }
            seen[cur] = mark;
            match &self.states[cur] {
                NfaState::Split(a, b) => { work.push(*b); work.push(*a); }
                NfaState::Jump(n) => work.push(*n),
                NfaState::AnchorStart(n) => if ti == 0 { work.push(*n); }
                NfaState::AnchorEnd(n) => if ti == tlen { work.push(*n); }
                NfaState::Atom(_, _) | NfaState::Match => out.push(cur),
            }
        }
    }

    fn matches(&self, t: &[char]) -> bool {
        let n = self.states.len();
        let (mut curr, mut next, mut work) = (Vec::<usize>::new(), Vec::<usize>::new(), Vec::<usize>::new());
        let mut seen = vec![0u32; n];
        let mut mark = 1u32;
        for ti in 0..=t.len() {
            mark = mark.wrapping_add(1);
            if mark == 0 { seen.fill(0); mark = 1; }
            for &s in &curr { seen[s] = mark; }
            self.add_state(self.start, ti, t.len(), mark, &mut seen, &mut curr, &mut work);
            if curr.iter().any(|&s| matches!(self.states[s], NfaState::Match)) {
                return true;
            }
            if ti == t.len() { break; }
            let ch = t[ti];
            next.clear();
            mark = mark.wrapping_add(1);
            if mark == 0 { seen.fill(0); mark = 1; }
            let next_ti = ti + 1;
            for &s in &curr {
                if let NfaState::Atom(ref m, dst) = self.states[s] && m.matches(ch) {
                    self.add_state(dst, next_ti, t.len(), mark, &mut seen, &mut next, &mut work);
                }
            }
            std::mem::swap(&mut curr, &mut next);
        }
        false
    }
}
