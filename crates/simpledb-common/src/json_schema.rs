use crate::error::{DbError, DbResult};
use crate::jsonb::{JsonbRef, TAG_OBJECT};
use crate::types::CanonicalNum;
use bigdecimal::BigDecimal;
use regex::{Regex, RegexBuilder};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaValidationError {
    pub path: String,
    pub keyword: String,
    pub message: String,
}
pub const MAX_JSON_SCHEMA_BYTES: usize = 256 << 10;
const MAX_SCHEMA_DEPTH: usize = 64;
const MAX_SCHEMA_REGEXES: usize = 64;
const NUM_META: [(&str, &str); 4] = [
    ("minimum", "value < minimum"),
    ("maximum", "value > maximum"),
    ("exclusiveMinimum", "value <= exclusiveMinimum"),
    ("exclusiveMaximum", "value >= exclusiveMaximum"),
];
const LEN_META: [(&str, &str); 6] = [
    ("minLength", "string length"),
    ("maxLength", "string length"),
    ("minItems", "array length"),
    ("maxItems", "array length"),
    ("minProperties", "object properties"),
    ("maxProperties", "object properties"),
];
enum PathSeg<'a> {
    Key(&'a str),
    Idx(usize),
}
enum JNum {
    I(i64),
    U(u64),
    F(f64),
}
def_fns! {
    fn type_bit(n: &str) -> u8 { ["null", "boolean", "integer", "number", "string", "array", "object"].iter().position(|&t| t == n).map_or(0, |i| 1u8 << i) }
    // BUG-52: shortest decimal text for f64 so 0.3 % 0.1 == 0 and 1.15 % 0.01 == 0.
    fn f64_to_bdec(f: f64) -> Option<BigDecimal> { f.is_finite().then(|| f.to_string().parse().ok()).flatten() }
    fn is_int_f64(f: f64) -> bool { f.is_finite() && f.fract() == 0.0 }
    fn opt_nonneg_int(v: &Value) -> Option<u64> { v.as_u64().or_else(|| v.as_f64().filter(|&f| is_int_f64(f) && f >= 0.0 && f < (u64::MAX as f64)).map(|f| f as u64)) }
    pub fn regex_matches(pattern: &str, text: &str) -> bool { PatMatcher::compile(pattern).is_some_and(|m| m.is_match(text)) }
    fn has_dup(doc: JNode<'_>, alen: usize) -> bool { if alen <= 8 { (0..alen).any(|i| (i + 1..alen).any(|j| doc.get_index(i) == doc.get_index(j))) } else { let mut seen = HashSet::with_capacity(alen); !(0..alen).all(|i| seen.insert(doc.get_index(i).unwrap())) } }
}
fn err(segs: &[PathSeg<'_>], keyword: &str, msg: impl Into<String>) -> SchemaValidationError {
    let mut path = String::from("$");
    for s in segs {
        let _ = match s {
            PathSeg::Key(k) => write!(path, ".{k}"),
            PathSeg::Idx(i) => write!(path, "[{i}]"),
        };
    }
    SchemaValidationError {
        path,
        keyword: keyword.into(),
        message: msg.into(),
    }
}
macro_rules! chk {
    ($segs:expr; $c:expr => $kw:expr, $($msg:tt)+) => {
        if !$c { return Err(err($segs, $kw, format!($($msg)+))); }
    };
}
#[derive(Debug, Clone)]
enum PatMatcher {
    Literal(String),
    Exact(String),
    Re(Regex),
}
impl PatMatcher {
    def_fns! {
        fn is_match(&self, text: &str) -> bool { match self { Self::Literal(s) => text.contains(s.as_str()), Self::Exact(s) => text == s, Self::Re(r) => r.is_match(text) } }
    }
    fn compile(pat: &str) -> Option<Self> {
        let lit = |s: &str| !s.bytes().any(|b| b"^$.*+?()[]{}|\\".contains(&b));
        if lit(pat) {
            return Some(Self::Literal(pat.into()));
        }
        if let Some(m) = pat.strip_prefix('^').and_then(|s| s.strip_suffix('$'))
            && lit(m)
        {
            return Some(Self::Exact(m.into()));
        }
        RegexBuilder::new(pat)
            .size_limit(512 << 10)
            .dfa_size_limit(256 << 10)
            .build()
            .ok()
            .map(Self::Re)
    }
}
#[derive(Clone, Copy)]
enum JNode<'a> {
    B(JsonbRef<'a>),
    V(&'a Value),
}
macro_rules! jnode_fwd {
    ($(fn $m:ident($self:ident $(, $a:ident: $at:ty)*) -> $r:ty { B($b:ident) => $be:expr, V($v:ident) => $ve:expr })*) => {
        $(fn $m($self $(, $a: $at)*) -> $r { match $self { Self::B($b) => $be, Self::V($v) => $ve } })*
    };
}
// BUG-53 + PERF-8: exact semantic equality & hash directly on JNode (preserves u64 > i64::MAX, zero Jsonb allocs).
impl<'a> JNode<'a> {
    jnode_fwd! {
        fn kind(self) -> u8 { B(d) => [0, 1, 1, 2, 2, 2, 3, 4, 5].get(d.tag() as usize).copied().unwrap_or(6), V(v) => match v { Value::Null => 0, Value::Bool(_) => 1, Value::Number(_) => 2, Value::String(_) => 3, Value::Array(_) => 4, Value::Object(_) => 5 } }
        fn num(self) -> Option<JNum> { B(d) => d.as_i64().map(JNum::I).or_else(|| d.as_f64().map(JNum::F)), V(v) => v.as_number().and_then(|n| n.as_i64().map(JNum::I).or_else(|| n.as_u64().map(JNum::U)).or_else(|| n.as_f64().map(JNum::F))) }
        fn as_bool(self) -> Option<bool> { B(d) => d.as_bool(), V(v) => v.as_bool() }
        fn as_str(self) -> Option<&'a str> { B(d) => d.as_str(), V(v) => v.as_str() }
        fn array_len(self) -> Option<usize> { B(d) => d.array_len(), V(v) => v.as_array().map(Vec::len) }
        fn get_index(self, i: usize) -> Option<Self> { B(d) => d.get_index(i).map(Self::B), V(v) => v.as_array().and_then(|a| a.get(i)).map(Self::V) }
        fn object_len(self) -> Option<usize> { B(d) => d.object_len(), V(v) => v.as_object().map(serde_json::Map::len) }
        fn get_field(self, k: &str) -> Option<Self> { B(d) => d.get_field(k).map(Self::B), V(v) => v.as_object().and_then(|m| m.get(k)).map(Self::V) }
    }
    def_fns! {
        fn as_f64(self) -> Option<f64> { self.num().map(|n| match n { JNum::I(i) => i as f64, JNum::U(u) => u as f64, JNum::F(f) => f }) }
        fn as_cnum(self) -> Option<CanonicalNum> { self.num().map(|n| match n { JNum::I(i) => CanonicalNum::from_i64(i), JNum::U(u) => CanonicalNum::from_decimal(Decimal::from(u)), JNum::F(f) => CanonicalNum::from_f64(f) }) }
        fn as_bdec(self) -> Option<BigDecimal> { self.num().and_then(|n| match n { JNum::I(i) => Some(i.into()), JNum::U(u) => Some(u.into()), JNum::F(f) => f64_to_bdec(f) }) }
        fn type_bits(self) -> u8 { match self.kind() { 2 => match self.num() { Some(JNum::I(_) | JNum::U(_)) => 12, Some(JNum::F(f)) if is_int_f64(f) => 12, _ => 8 }, k @ 0..=5 => 1u8 << (k + u8::from(k >= 3)), _ => 0 } }
        fn type_name(self) -> &'static str { if matches!(self.num(), Some(JNum::I(_) | JNum::U(_))) { "INTEGER" } else { ["NULL", "BOOLEAN", "DOUBLE", "STRING", "ARRAY", "OBJECT"].get(self.kind() as usize).copied().unwrap_or("NULL") } }
    }
    fn try_obj_each<E>(
        self,
        mut f: impl FnMut(&'a str, JNode<'a>) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::B(b) if b.tag() == TAG_OBJECT => {
                b.object_iter().try_for_each(|(k, v)| f(k, Self::B(v)))
            }
            Self::V(Value::Object(m)) => m.iter().try_for_each(|(k, v)| f(k.as_str(), Self::V(v))),
            _ => Ok(()),
        }
    }
}
impl PartialEq for JNode<'_> {
    fn eq(&self, o: &Self) -> bool {
        let k = self.kind();
        k == o.kind()
            && match k {
                0 => true,
                1 => self.as_bool() == o.as_bool(),
                2 => self.as_cnum() == o.as_cnum(),
                3 => self.as_str() == o.as_str(),
                4 => {
                    let n = self.array_len().unwrap_or(0);
                    o.array_len() == Some(n) && (0..n).all(|i| self.get_index(i) == o.get_index(i))
                }
                5 => {
                    let eq_k = |ek, ev| {
                        o.get_field(ek)
                            .is_some_and(|ov| ev == ov)
                            .then_some(())
                            .ok_or(())
                    };
                    o.object_len() == self.object_len() && self.try_obj_each(eq_k).is_ok()
                }
                _ => false,
            }
    }
}
impl Eq for JNode<'_> {}
impl Hash for JNode<'_> {
    fn hash<H: Hasher>(&self, s: &mut H) {
        let k = self.kind();
        k.hash(s);
        match k {
            1 => self.as_bool().hash(s),
            2 => self.as_cnum().hash(s),
            3 => self.as_str().hash(s),
            4 => {
                let n = self.array_len().unwrap_or(0);
                n.hash(s);
                (0..n).for_each(|i| self.get_index(i).hash(s));
            }
            5 => {
                self.object_len().unwrap_or(0).hash(s);
                let mut acc = 0u64;
                let _ = self.try_obj_each::<()>(|ek, ev| {
                    let mut h = std::collections::hash_map::DefaultHasher::new();
                    (ek, ev).hash(&mut h);
                    acc = acc.wrapping_add(h.finish());
                    Ok(())
                });
                acc.hash(s);
            }
            _ => {}
        }
    }
}
#[derive(Debug, Clone)]
pub enum CompiledSchema {
    Always(bool),
    TooDeep,
    TooComplex,
    Obj(Box<ObjSchema>),
}
#[derive(Debug, Clone)]
pub enum ItemsRule {
    Single(Box<CompiledSchema>),
    Tuple(Vec<CompiledSchema>),
}
type PatProp = (String, Option<PatMatcher>, CompiledSchema);
#[derive(Debug, Clone)]
pub struct ObjSchema(Vec<Rule>);
#[derive(Debug, Clone)]
enum Rule {
    Type(u8),
    Const(Value),
    Enum(Vec<Value>),
    NumBound(u8, CanonicalNum),
    MultipleOf(BigDecimal),
    LenBound(u8, u64),
    Pattern(String, Option<PatMatcher>),
    Arr(bool, Vec<CompiledSchema>, Option<ItemsRule>),
    Obj(
        Vec<String>,
        HashMap<String, CompiledSchema>,
        Vec<PatProp>,
        Option<Box<CompiledSchema>>,
    ),
    AllOf(Vec<CompiledSchema>),
    Comb(u8, Vec<CompiledSchema>),
}
impl CompiledSchema {
    def_fns! {
        pub fn compile(schema: &Value) -> Self { Self::try_compile(schema).unwrap_or(Self::TooComplex) }
        pub fn try_compile(schema: &Value) -> DbResult<Self> { Self::compile_node(schema, 0, &mut 0) }
        pub fn validate_jsonb(&self, doc: JsonbRef<'_>) -> Result<(), SchemaValidationError> { self.validate_node(JNode::B(doc), &mut Vec::new(), 0) }
        pub fn validate_value(&self, doc: &Value) -> Result<(), SchemaValidationError> { self.validate_node(JNode::V(doc), &mut Vec::new(), 0) }
    }
    pub fn try_compile_str(raw: &str) -> DbResult<Self> {
        ensure!(raw.len() <= MAX_JSON_SCHEMA_BYTES => DbError::QueryLimitExceeded(
            format!("JSON schema size {} exceeds maximum ({MAX_JSON_SCHEMA_BYTES})", raw.len())));
        let v = serde_json::from_str(raw)
            .map_err(|e| DbError::InvalidJson(format!("invalid JSON schema: {e}")))?;
        Self::try_compile(&v)
    }
    fn compile_pat(pat: &str, rc: &mut usize) -> DbResult<Option<PatMatcher>> {
        *rc += 1;
        ensure!(*rc <= MAX_SCHEMA_REGEXES => DbError::QueryLimitExceeded(
            format!("JSON schema regex count exceeds limit ({MAX_SCHEMA_REGEXES})")));
        Ok(PatMatcher::compile(pat))
    }
    fn compile_arr(
        o: &serde_json::Map<String, Value>,
        k: &str,
        d: usize,
        rc: &mut usize,
    ) -> DbResult<Option<Vec<Self>>> {
        o.get(k)
            .and_then(Value::as_array)
            .map(|a| a.iter().map(|v| Self::compile_node(v, d, rc)).collect())
            .transpose()
    }
    fn compile_node(schema: &Value, depth: usize, rc: &mut usize) -> DbResult<Self> {
        if depth >= MAX_SCHEMA_DEPTH {
            return Ok(Self::TooDeep);
        }
        if let Some(b) = schema.as_bool() {
            return Ok(Self::Always(b));
        }
        let Some(o) = schema.as_object() else {
            return Ok(Self::Always(true));
        };
        let (d1, mut rules) = (depth + 1, Vec::new());
        let om = |k| o.get(k).and_then(Value::as_object);
        let mask = match o.get("type") {
            Some(Value::String(s)) => type_bit(s),
            Some(Value::Array(a)) => a
                .iter()
                .filter_map(Value::as_str)
                .fold(0, |m, t| m | type_bit(t)),
            _ => 0x7F,
        };
        rules.extend((mask != 0x7F).then_some(Rule::Type(mask)));
        rules.extend(o.get("const").cloned().map(Rule::Const));
        rules.extend(
            o.get("enum")
                .and_then(Value::as_array)
                .cloned()
                .map(Rule::Enum),
        );
        rules.extend(NUM_META.iter().enumerate().filter_map(|(i, (k, _))| {
            JNode::V(o.get(*k)?)
                .as_cnum()
                .map(|c| Rule::NumBound(i as u8, c))
        }));
        rules.extend(
            o.get("multipleOf")
                .and_then(|v| JNode::V(v).as_bdec())
                .filter(|d| *d > 0)
                .map(Rule::MultipleOf),
        );
        rules.extend(LEN_META.iter().enumerate().filter_map(|(i, (k, _))| {
            opt_nonneg_int(o.get(*k)?).map(|v| Rule::LenBound(i as u8, v))
        }));
        if let Some(s) = o.get("pattern").and_then(Value::as_str) {
            rules.push(Rule::Pattern(s.into(), Self::compile_pat(s, rc)?));
        }
        let uniq = o.get("uniqueItems").and_then(Value::as_bool) == Some(true);
        let pfx = Self::compile_arr(o, "prefixItems", d1, rc)?.unwrap_or_default();
        let items = match o.get("items") {
            Some(Value::Array(a)) => Some(ItemsRule::Tuple(
                a.iter()
                    .map(|v| Self::compile_node(v, d1, rc))
                    .collect::<DbResult<_>>()?,
            )),
            Some(s) => Some(ItemsRule::Single(Box::new(Self::compile_node(s, d1, rc)?))),
            None => None,
        };
        if uniq || !pfx.is_empty() || items.is_some() {
            rules.push(Rule::Arr(uniq, pfx, items));
        }
        let req: Vec<String> = o
            .get("required")
            .and_then(Value::as_array)
            .map_or_default(|a| a.iter().filter_map(Value::as_str).map(Into::into).collect());
        let props: HashMap<_, _> = om("properties")
            .map(|m| {
                m.iter()
                    .map(|(k, v)| Ok((k.clone(), Self::compile_node(v, d1, rc)?)))
                    .collect::<DbResult<HashMap<_, _>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let pprops: Vec<_> = om("patternProperties")
            .map(|m| {
                m.iter()
                    .map(|(k, v)| {
                        Ok((
                            k.clone(),
                            Self::compile_pat(k, rc)?,
                            Self::compile_node(v, d1, rc)?,
                        ))
                    })
                    .collect::<DbResult<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let ap = o
            .get("additionalProperties")
            .map(|v| Self::compile_node(v, d1, rc).map(Box::new))
            .transpose()?;
        if !req.is_empty() || !props.is_empty() || !pprops.is_empty() || ap.is_some() {
            rules.push(Rule::Obj(req, props, pprops, ap));
        }
        rules.extend(Self::compile_arr(o, "allOf", d1, rc)?.map(Rule::AllOf));
        for (k, m) in [("anyOf", 0), ("oneOf", 1)] {
            rules.extend(Self::compile_arr(o, k, d1, rc)?.map(|v| Rule::Comb(m, v)));
        }
        if let Some(n) = o.get("not") {
            rules.push(Rule::Comb(2, vec![Self::compile_node(n, d1, rc)?]));
        }
        Ok(Self::Obj(Box::new(ObjSchema(rules))))
    }
    fn validate_node<'a>(
        &self,
        doc: JNode<'a>,
        segs: &mut Vec<PathSeg<'a>>,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        chk!(segs; depth < MAX_SCHEMA_DEPTH => "maxDepth", "nesting exceeds maximum depth");
        let rules = match self {
            Self::Always(true) => return Ok(()),
            Self::Always(false) => return Err(err(segs, "false", "schema is false")),
            Self::TooDeep => return Err(err(segs, "maxDepth", "schema exceeds maximum depth")),
            Self::TooComplex => {
                return Err(err(
                    segs,
                    "maxRegexes",
                    "schema exceeds maximum regex count",
                ));
            }
            Self::Obj(o) => &o.0,
        };
        let d1 = depth + 1;
        for rule in rules {
            match rule {
                Rule::Type(m) => {
                    let tn = doc.type_name();
                    chk!(segs; (doc.type_bits() & m) != 0 => "type", "type {tn} mismatch");
                }
                Rule::Const(c) => chk!(segs; doc == JNode::V(c) => "const", "value must equal {c}"),
                Rule::Enum(vs) => {
                    chk!(segs; vs.iter().any(|v| doc == JNode::V(v)) => "enum", "not in enum");
                }
                Rule::NumBound(k, m) => {
                    if let Some(cn) = doc.as_cnum() {
                        let o = cn.cmp(m);
                        let ok = [o.is_ge(), o.is_le(), o.is_gt(), o.is_lt()][*k as usize];
                        let (kw, msg) = NUM_META[*k as usize];
                        chk!(segs; ok => kw, "{msg}");
                    }
                }
                Rule::MultipleOf(m) if doc.as_cnum().is_some() => {
                    let ok = doc.as_bdec().is_some_and(|d| {
                        let sd = (d.fractional_digit_count() - m.fractional_digit_count()).abs();
                        d == 0 || d == *m || (sd <= 400 && (d % m) == 0)
                    });
                    let fv = doc.as_f64().unwrap_or(0.0);
                    chk!(segs; ok => "multipleOf", "{fv} is not a multiple of {m}");
                }
                Rule::LenBound(k, m) => {
                    let actual = match k / 2 {
                        0 => doc.as_str().map(|s| s.chars().count() as u64),
                        1 => doc.array_len().map(|n| n as u64),
                        _ => doc.object_len().map(|n| n as u64),
                    };
                    if let Some(v) = actual {
                        let (is_max, (kw, what)) = (k % 2 == 1, LEN_META[*k as usize]);
                        let (ok, op) = if is_max {
                            (v <= *m, '>')
                        } else {
                            (v >= *m, '<')
                        };
                        chk!(segs; ok => kw, "{what} {v} {op} {kw} {m}");
                    }
                }
                Rule::Pattern(pat, pm) => {
                    if let Some(st) = doc.as_str() {
                        let ok = pm.as_ref().is_some_and(|m| m.is_match(st));
                        chk!(segs; ok => "pattern", "string does not match '{pat}'");
                    }
                }
                Rule::Arr(uniq, pfx, items) => {
                    if let Some(alen) = doc.array_len() {
                        let dup = *uniq && alen > 1 && has_dup(doc, alen);
                        chk!(segs; !dup => "uniqueItems", "array contains duplicate items");
                        let mut chk_i = |i: usize, sub: &CompiledSchema| {
                            segs.push(PathSeg::Idx(i));
                            let r = sub.validate_node(doc.get_index(i).unwrap(), segs, d1);
                            segs.pop();
                            r
                        };
                        pfx.iter()
                            .enumerate()
                            .take(alen)
                            .try_for_each(|(i, s)| chk_i(i, s))?;
                        match items {
                            Some(ItemsRule::Tuple(ts)) => ts
                                .iter()
                                .enumerate()
                                .take(alen)
                                .try_for_each(|(i, s)| chk_i(i, s))?,
                            Some(ItemsRule::Single(sub)) => {
                                (pfx.len().min(alen)..alen).try_for_each(|i| chk_i(i, sub))?
                            }
                            None => {}
                        }
                    }
                }
                Rule::Obj(req, props, pprops, ap) if doc.object_len().is_some() => {
                    for rk in req {
                        chk!(segs; doc.get_field(rk).is_some() => "required", "missing '{rk}'");
                    }
                    if !props.is_empty() || !pprops.is_empty() || ap.is_some() {
                        doc.try_obj_each(|k, v| {
                            segs.push(PathSeg::Key(k));
                            let res = (|| -> Result<(), SchemaValidationError> {
                                let mut matched = false;
                                if let Some(ps) = props.get(k) {
                                    matched = true;
                                    ps.validate_node(v, segs, d1)?;
                                }
                                for (pat, pm, ps) in pprops {
                                    let m = pm.as_ref().ok_or_else(|| {
                                        err(segs, "patternProperties", format!("bad regex '{pat}'"))
                                    })?;
                                    if m.is_match(k) {
                                        matched = true;
                                        ps.validate_node(v, segs, d1)?;
                                    }
                                }
                                if !matched && let Some(ap) = ap {
                                    ap.validate_node(v, segs, d1)?;
                                }
                                Ok(())
                            })();
                            segs.pop();
                            res
                        })?;
                    }
                }
                Rule::AllOf(subs) => subs
                    .iter()
                    .try_for_each(|s| s.validate_node(doc, segs, d1))?,
                Rule::Comb(mode, subs) => {
                    let (mut c, stop) = (0usize, if *mode == 1 { usize::MAX } else { 1 });
                    for sub in subs {
                        match sub.validate_node(doc, segs, d1) {
                            Ok(()) => {
                                c += 1;
                                if c >= stop {
                                    break;
                                }
                            }
                            Err(e) if matches!(e.keyword.as_str(), "maxDepth" | "maxRegexes") => {
                                return Err(e);
                            }
                            Err(_) => {}
                        }
                    }
                    match mode {
                        0 => chk!(segs; c > 0 => "anyOf", "matched 0 schemas in anyOf"),
                        1 => chk!(segs; c == 1 => "oneOf", "matched {c} schemas in oneOf"),
                        _ => chk!(segs; c == 0 => "not", "matched schema in 'not'"),
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}
