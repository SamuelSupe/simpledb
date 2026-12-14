use crate::jsonb::{
    JsonbRef, TAG_ARRAY, TAG_FALSE, TAG_FLOAT64, TAG_INT32, TAG_INT64, TAG_NULL, TAG_OBJECT,
    TAG_STRING, TAG_TRUE,
};
use crate::types::CanonicalNum;
use bigdecimal::BigDecimal;
use regex::{Regex, RegexBuilder};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaValidationError {
    pub path: String,
    pub keyword: String,
    pub message: String,
}

const TY_NULL: u8 = 1;
const TY_BOOL: u8 = 2;
const TY_INT: u8 = 4;
const TY_NUM: u8 = 8;
const TY_STR: u8 = 16;
const TY_ARR: u8 = 32;
const TY_OBJ: u8 = 64;
const TY_ANY: u8 = 0x7F;
const MAX_SCHEMA_DEPTH: usize = 64;

fn type_bit(n: &str) -> u8 {
    match n {
        "null" => TY_NULL,
        "boolean" => TY_BOOL,
        "integer" => TY_INT,
        "number" => TY_NUM,
        "string" => TY_STR,
        "array" => TY_ARR,
        "object" => TY_OBJ,
        _ => 0,
    }
}

enum PathSeg<'a> {
    Key(&'a str),
    Idx(usize),
}

fn err(segs: &[PathSeg<'_>], keyword: &str, msg: impl Into<String>) -> SchemaValidationError {
    use std::fmt::Write;
    let mut path = String::from("$");
    for s in segs {
        match s {
            PathSeg::Key(k) => {
                path.push('.');
                path.push_str(k);
            }
            PathSeg::Idx(i) => {
                let _ = write!(path, "[{i}]");
            }
        }
    }
    SchemaValidationError {
        path,
        keyword: keyword.into(),
        message: msg.into(),
    }
}

fn value_to_cnum(v: &Value) -> Option<CanonicalNum> {
    let n = v.as_number()?;
    n.as_i64()
        .map(CanonicalNum::from_i64)
        .or_else(|| {
            n.as_u64()
                .map(|u| CanonicalNum::from_decimal(Decimal::from(u)))
        })
        .or_else(|| n.as_f64().map(CanonicalNum::from_f64))
}

// BUG-52: parse shortest decimal text for f64 so 0.3 % 0.1 == 0 and 1.15 % 0.01 == 0.
fn f64_to_bdec(f: f64) -> Option<BigDecimal> {
    f.is_finite()
        .then(|| f.to_string().parse::<BigDecimal>().ok())
        .flatten()
}

fn value_to_bdec(v: &Value) -> Option<BigDecimal> {
    let n = v.as_number()?;
    n.as_i64()
        .map(BigDecimal::from)
        .or_else(|| n.as_u64().map(BigDecimal::from))
        .or_else(|| n.as_f64().and_then(f64_to_bdec))
}

fn opt_nonneg_int(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| {
        v.as_f64()
            .filter(|f| f.is_finite() && *f >= 0.0 && f.fract() == 0.0 && *f < (u64::MAX as f64))
            .map(|f| f as u64)
    })
}

#[derive(Debug, Clone)]
enum PatMatcher {
    Literal(String),
    Exact(String),
    Re(Regex),
}

impl PatMatcher {
    fn compile(pat: &str) -> Option<Self> {
        let is_lit = |s: &str| {
            !s.bytes().any(|b| {
                matches!(
                    b,
                    b'^' | b'$'
                        | b'.'
                        | b'*'
                        | b'+'
                        | b'?'
                        | b'('
                        | b')'
                        | b'['
                        | b']'
                        | b'{'
                        | b'}'
                        | b'|'
                        | b'\\'
                )
            })
        };
        if is_lit(pat) {
            return Some(Self::Literal(pat.into()));
        }
        if let Some(mid) = pat.strip_prefix('^').and_then(|s| s.strip_suffix('$'))
            && is_lit(mid)
        {
            return Some(Self::Exact(mid.into()));
        }
        RegexBuilder::new(pat)
            .size_limit(4 << 20)
            .dfa_size_limit(2 << 20)
            .build()
            .ok()
            .map(Self::Re)
    }

    #[inline]
    fn is_match(&self, text: &str) -> bool {
        match self {
            Self::Literal(s) => text.contains(s.as_str()),
            Self::Exact(s) => text == s,
            Self::Re(r) => r.is_match(text),
        }
    }
}

pub fn regex_matches(pattern: &str, text: &str) -> bool {
    PatMatcher::compile(pattern).is_some_and(|m| m.is_match(text))
}

#[derive(Clone, Copy)]
enum JNode<'a> {
    B(JsonbRef<'a>),
    V(&'a Value),
}

// BUG-53 + PERF-8: exact semantic equality & hash directly on JNode (preserves u64 > i64::MAX, zero Jsonb allocs).
impl JNode<'_> {
    fn kind(self) -> u8 {
        match self {
            Self::B(d) => match d.tag() {
                TAG_NULL => 0,
                TAG_FALSE | TAG_TRUE => 1,
                TAG_INT32 | TAG_INT64 | TAG_FLOAT64 => 2,
                TAG_STRING => 3,
                TAG_ARRAY => 4,
                TAG_OBJECT => 5,
                _ => 0,
            },
            Self::V(v) => match v {
                Value::Null => 0,
                Value::Bool(_) => 1,
                Value::Number(_) => 2,
                Value::String(_) => 3,
                Value::Array(_) => 4,
                Value::Object(_) => 5,
            },
        }
    }

    fn type_bits(self) -> u8 {
        match self {
            Self::B(d) => match d.tag() {
                TAG_NULL => TY_NULL,
                TAG_FALSE | TAG_TRUE => TY_BOOL,
                TAG_INT32 | TAG_INT64 => TY_INT | TY_NUM,
                TAG_FLOAT64 => {
                    if d.as_f64()
                        .is_some_and(|f| f.fract() == 0.0 && f.is_finite())
                    {
                        TY_INT | TY_NUM
                    } else {
                        TY_NUM
                    }
                }
                TAG_STRING => TY_STR,
                TAG_ARRAY => TY_ARR,
                TAG_OBJECT => TY_OBJ,
                _ => 0,
            },
            Self::V(v) => match v {
                Value::Null => TY_NULL,
                Value::Bool(_) => TY_BOOL,
                Value::String(_) => TY_STR,
                Value::Array(_) => TY_ARR,
                Value::Object(_) => TY_OBJ,
                Value::Number(n) => {
                    if n.is_i64()
                        || n.is_u64()
                        || n.as_f64()
                            .is_some_and(|f| f.fract() == 0.0 && f.is_finite())
                    {
                        TY_INT | TY_NUM
                    } else {
                        TY_NUM
                    }
                }
            },
        }
    }

    fn type_name(self) -> &'static str {
        match self {
            Self::B(d) => d.json_type(),
            Self::V(v) => match v {
                Value::Null => "NULL",
                Value::Bool(_) => "BOOLEAN",
                Value::Number(n) if n.is_i64() || n.is_u64() => "INTEGER",
                Value::Number(_) => "DOUBLE",
                Value::String(_) => "STRING",
                Value::Array(_) => "ARRAY",
                Value::Object(_) => "OBJECT",
            },
        }
    }

    fn as_bool(self) -> Option<bool> {
        match self {
            Self::B(d) => d.as_bool(),
            Self::V(v) => v.as_bool(),
        }
    }

    fn as_f64(self) -> Option<f64> {
        match self {
            Self::B(d) => d.as_f64(),
            Self::V(v) => v.as_f64(),
        }
    }

    fn as_cnum(self) -> Option<CanonicalNum> {
        match self {
            Self::B(d) => d.as_canonical_num(),
            Self::V(v) => value_to_cnum(v),
        }
    }

    fn as_bdec(self) -> Option<BigDecimal> {
        match self {
            Self::B(d) => d
                .as_i64()
                .map(BigDecimal::from)
                .or_else(|| d.as_f64().and_then(f64_to_bdec)),
            Self::V(v) => value_to_bdec(v),
        }
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            Self::B(d) => d.as_str(),
            Self::V(v) => v.as_str(),
        }
    }

    fn array_len(self) -> Option<usize> {
        match self {
            Self::B(d) => d.array_len(),
            Self::V(Value::Array(a)) => Some(a.len()),
            _ => None,
        }
    }

    fn get_index(self, i: usize) -> Option<Self> {
        match self {
            Self::B(d) => d.get_index(i).map(Self::B),
            Self::V(Value::Array(a)) => a.get(i).map(Self::V),
            _ => None,
        }
    }

    fn object_len(self) -> Option<usize> {
        match self {
            Self::B(d) => d.object_len(),
            Self::V(Value::Object(m)) => Some(m.len()),
            _ => None,
        }
    }

    fn get_field(self, k: &str) -> Option<Self> {
        match self {
            Self::B(d) => d.get_field(k).map(Self::B),
            Self::V(Value::Object(m)) => m.get(k).map(Self::V),
            _ => None,
        }
    }
}

impl PartialEq for JNode<'_> {
    fn eq(&self, o: &Self) -> bool {
        let k = self.kind();
        if k != o.kind() {
            return false;
        }
        match k {
            0 => true,
            1 => self.as_bool() == o.as_bool(),
            2 => self.as_cnum() == o.as_cnum(),
            3 => self.as_str() == o.as_str(),
            4 => {
                let n = self.array_len().unwrap_or(0);
                o.array_len() == Some(n) && (0..n).all(|i| self.get_index(i) == o.get_index(i))
            }
            5 => {
                let n = self.object_len().unwrap_or(0);
                if o.object_len() != Some(n) {
                    return false;
                }
                match *self {
                    Self::B(b) => b
                        .object_iter()
                        .all(|(k, v)| o.get_field(k).is_some_and(|ov| Self::B(v) == ov)),
                    Self::V(Value::Object(m)) => m
                        .iter()
                        .all(|(k, v)| o.get_field(k).is_some_and(|ov| Self::V(v) == ov)),
                    _ => false,
                }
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
                for i in 0..n {
                    self.get_index(i).hash(s);
                }
            }
            5 => {
                // Commutative XOR+add hash across object entries so Value::Object (BTreeMap/Map) & JsonbRef hash identically.
                let n = self.object_len().unwrap_or(0);
                n.hash(s);
                let mut acc = 0u64;
                let mix = |key: &str, val: JNode<'_>, acc: &mut u64| {
                    let mut h = std::collections::hash_map::DefaultHasher::new();
                    key.hash(&mut h);
                    val.hash(&mut h);
                    *acc = acc.wrapping_add(h.finish());
                };
                match *self {
                    Self::B(b) => {
                        for (ek, ev) in b.object_iter() {
                            mix(ek, Self::B(ev), &mut acc);
                        }
                    }
                    Self::V(Value::Object(m)) => {
                        for (ek, ev) in m {
                            mix(ek, Self::V(ev), &mut acc);
                        }
                    }
                    _ => {}
                }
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
    Obj(Box<ObjSchema>),
}

#[derive(Debug, Clone)]
pub enum ItemsRule {
    Single(Box<CompiledSchema>),
    Tuple(Vec<CompiledSchema>),
}

#[derive(Debug, Clone)]
pub struct ObjSchema {
    type_mask: u8,
    const_val: Option<Value>,
    enum_vals: Option<Vec<Value>>,
    min: Option<CanonicalNum>,
    max: Option<CanonicalNum>,
    excl_min: Option<CanonicalNum>,
    excl_max: Option<CanonicalNum>,
    multiple_of: Option<BigDecimal>,
    min_len: Option<u64>,
    max_len: Option<u64>,
    pattern: Option<(String, Option<PatMatcher>)>,
    min_items: Option<u64>,
    max_items: Option<u64>,
    unique_items: bool,
    prefix_items: Option<Vec<CompiledSchema>>,
    items: Option<ItemsRule>,
    min_props: Option<u64>,
    max_props: Option<u64>,
    required: Vec<String>,
    properties: HashMap<String, CompiledSchema>,
    pattern_properties: Vec<(String, Option<PatMatcher>, CompiledSchema)>,
    additional_properties: Option<Box<CompiledSchema>>,
    all_of: Vec<CompiledSchema>,
    any_of: Option<Vec<CompiledSchema>>,
    one_of: Option<Vec<CompiledSchema>>,
    not: Option<Box<CompiledSchema>>,
}

fn chk_len(
    segs: &[PathSeg<'_>],
    val: u64,
    min: Option<u64>,
    max: Option<u64>,
    min_kw: &str,
    max_kw: &str,
    what: &str,
) -> Result<(), SchemaValidationError> {
    if let Some(m) = min
        && val < m
    {
        return Err(err(segs, min_kw, format!("{what} {val} < {min_kw} {m}")));
    }
    if let Some(m) = max
        && val > m
    {
        return Err(err(segs, max_kw, format!("{what} {val} > {max_kw} {m}")));
    }
    Ok(())
}

impl CompiledSchema {
    pub fn compile(schema: &Value) -> Self {
        Self::compile_depth(schema, 0)
    }

    fn compile_depth(schema: &Value, depth: usize) -> Self {
        if depth >= MAX_SCHEMA_DEPTH {
            return Self::TooDeep;
        }
        if let Some(b) = schema.as_bool() {
            return Self::Always(b);
        }
        let Some(o) = schema.as_object() else {
            return Self::Always(true);
        };
        let type_mask = match o.get("type") {
            Some(Value::String(s)) => type_bit(s),
            Some(Value::Array(a)) => a
                .iter()
                .filter_map(Value::as_str)
                .fold(0u8, |m, t| m | type_bit(t)),
            _ => TY_ANY,
        };
        let d1 = depth + 1;
        let arr_c = |k: &str| {
            o.get(k)
                .and_then(Value::as_array)
                .map(|a| a.iter().map(|v| Self::compile_depth(v, d1)).collect())
        };
        Self::Obj(Box::new(ObjSchema {
            type_mask,
            // BUG-53: store exact serde_json::Value so u64 > i64::MAX never loses precision in const/enum.
            const_val: o.get("const").cloned(),
            enum_vals: o.get("enum").and_then(Value::as_array).cloned(),
            min: o.get("minimum").and_then(value_to_cnum),
            max: o.get("maximum").and_then(value_to_cnum),
            excl_min: o.get("exclusiveMinimum").and_then(value_to_cnum),
            excl_max: o.get("exclusiveMaximum").and_then(value_to_cnum),
            multiple_of: o
                .get("multipleOf")
                .and_then(value_to_bdec)
                .filter(|d| *d > 0),
            min_len: o.get("minLength").and_then(opt_nonneg_int),
            max_len: o.get("maxLength").and_then(opt_nonneg_int),
            pattern: o
                .get("pattern")
                .and_then(Value::as_str)
                .map(|s| (s.into(), PatMatcher::compile(s))),
            min_items: o.get("minItems").and_then(opt_nonneg_int),
            max_items: o.get("maxItems").and_then(opt_nonneg_int),
            unique_items: o.get("uniqueItems").and_then(Value::as_bool) == Some(true),
            prefix_items: arr_c("prefixItems"),
            items: o.get("items").map(|it| match it {
                Value::Array(a) => {
                    ItemsRule::Tuple(a.iter().map(|v| Self::compile_depth(v, d1)).collect())
                }
                s => ItemsRule::Single(Box::new(Self::compile_depth(s, d1))),
            }),
            min_props: o.get("minProperties").and_then(opt_nonneg_int),
            max_props: o.get("maxProperties").and_then(opt_nonneg_int),
            required: o
                .get("required")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(Value::as_str).map(Into::into).collect())
                .unwrap_or_default(),
            properties: o
                .get("properties")
                .and_then(Value::as_object)
                .map(|m| {
                    m.iter()
                        .map(|(k, v)| (k.clone(), Self::compile_depth(v, d1)))
                        .collect()
                })
                .unwrap_or_default(),
            pattern_properties: o
                .get("patternProperties")
                .and_then(Value::as_object)
                .map(|m| {
                    m.iter()
                        .map(|(k, v)| {
                            (
                                k.clone(),
                                PatMatcher::compile(k),
                                Self::compile_depth(v, d1),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
            additional_properties: o
                .get("additionalProperties")
                .map(|ap| Box::new(Self::compile_depth(ap, d1))),
            all_of: arr_c("allOf").unwrap_or_default(),
            any_of: arr_c("anyOf"),
            one_of: arr_c("oneOf"),
            not: o.get("not").map(|n| Box::new(Self::compile_depth(n, d1))),
        }))
    }

    pub fn validate_jsonb(&self, doc: JsonbRef<'_>) -> Result<(), SchemaValidationError> {
        self.validate_node(JNode::B(doc), &mut Vec::new(), 0)
    }

    pub fn validate_value(&self, doc: &Value) -> Result<(), SchemaValidationError> {
        self.validate_node(JNode::V(doc), &mut Vec::new(), 0)
    }

    fn validate_node<'a>(
        &self,
        doc: JNode<'a>,
        segs: &mut Vec<PathSeg<'a>>,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        if depth >= MAX_SCHEMA_DEPTH {
            return Err(err(
                segs,
                "maxDepth",
                "schema or document nesting exceeds maximum depth",
            ));
        }
        let s = match self {
            Self::Always(true) => return Ok(()),
            Self::Always(false) => return Err(err(segs, "false", "schema is false")),
            Self::TooDeep => {
                return Err(err(
                    segs,
                    "maxDepth",
                    "schema nesting exceeds maximum depth",
                ));
            }
            Self::Obj(o) => o,
        };
        if s.type_mask != TY_ANY && (doc.type_bits() & s.type_mask) == 0 {
            return Err(err(
                segs,
                "type",
                format!(
                    "value of type {} does not match expected schema type",
                    doc.type_name()
                ),
            ));
        }
        if let Some(ref c) = s.const_val
            && doc != JNode::V(c)
        {
            return Err(err(segs, "const", format!("value must equal {c}")));
        }
        if let Some(ref vs) = s.enum_vals
            && !vs.iter().any(|v| doc == JNode::V(v))
        {
            return Err(err(segs, "enum", "value is not in allowed enum set"));
        }
        if let Some(cn) = doc.as_cnum() {
            for (bad, kw, msg) in [
                (s.min.is_some_and(|m| cn < m), "minimum", "value < minimum"),
                (s.max.is_some_and(|m| cn > m), "maximum", "value > maximum"),
                (
                    s.excl_min.is_some_and(|m| cn <= m),
                    "exclusiveMinimum",
                    "value <= exclusiveMinimum",
                ),
                (
                    s.excl_max.is_some_and(|m| cn >= m),
                    "exclusiveMaximum",
                    "value >= exclusiveMaximum",
                ),
            ] {
                if bad {
                    return Err(err(segs, kw, msg));
                }
            }
            if let Some(ref m) = s.multiple_of {
                let ok = doc.as_bdec().is_some_and(|d| {
                    d == 0
                        || d == *m
                        || ((d.fractional_digit_count() - m.fractional_digit_count()).abs() <= 400
                            && (d % m) == 0)
                });
                if !ok {
                    return Err(err(
                        segs,
                        "multipleOf",
                        format!("{} is not a multiple of {m}", doc.as_f64().unwrap_or(0.0)),
                    ));
                }
            }
        }
        if let Some(st) = doc.as_str() {
            if s.min_len.is_some() || s.max_len.is_some() {
                chk_len(
                    segs,
                    st.chars().count() as u64,
                    s.min_len,
                    s.max_len,
                    "minLength",
                    "maxLength",
                    "string length",
                )?;
            }
            if let Some((ref pat, ref pm)) = s.pattern
                && !pm.as_ref().is_some_and(|m| m.is_match(st))
            {
                return Err(err(
                    segs,
                    "pattern",
                    format!("string does not match pattern '{pat}'"),
                ));
            }
        }
        if let Some(alen) = doc.array_len() {
            self.validate_array(s, doc, alen, segs, depth)?;
        } else if let Some(olen) = doc.object_len() {
            self.validate_object(s, doc, olen, segs, depth)?;
        }
        for sub in &s.all_of {
            sub.validate_node(doc, segs, depth + 1)?;
        }
        let eval_sub = |sub: &CompiledSchema, segs: &mut Vec<PathSeg<'a>>| match sub.validate_node(
            doc,
            segs,
            depth + 1,
        ) {
            Ok(()) => Ok(true),
            Err(e) if e.keyword == "maxDepth" => Err(e),
            Err(_) => Ok(false),
        };
        if let Some(ref a) = s.any_of {
            let mut ok = false;
            for sub in a {
                if eval_sub(sub, segs)? {
                    ok = true;
                    break;
                }
            }
            if !ok {
                return Err(err(
                    segs,
                    "anyOf",
                    "value does not match any schema in anyOf",
                ));
            }
        }
        if let Some(ref o) = s.one_of {
            let mut c = 0usize;
            for sub in o {
                if eval_sub(sub, segs)? {
                    c += 1;
                }
            }
            if c != 1 {
                return Err(err(
                    segs,
                    "oneOf",
                    format!("value matched {c} schemas in oneOf (expected exactly 1)"),
                ));
            }
        }
        if let Some(ref n) = s.not
            && eval_sub(n, segs)?
        {
            return Err(err(segs, "not", "value must not match schema in 'not'"));
        }
        Ok(())
    }

    fn validate_array<'a>(
        &self,
        s: &ObjSchema,
        doc: JNode<'a>,
        alen: usize,
        segs: &mut Vec<PathSeg<'a>>,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        chk_len(
            segs,
            alen as u64,
            s.min_items,
            s.max_items,
            "minItems",
            "maxItems",
            "array length",
        )?;
        if s.unique_items && alen > 1 {
            let dup = || err(segs, "uniqueItems", "array contains duplicate items");
            if alen <= 8 {
                for i in 0..alen {
                    let a = doc.get_index(i).unwrap();
                    for j in (i + 1)..alen {
                        if a == doc.get_index(j).unwrap() {
                            return Err(dup());
                        }
                    }
                }
            } else {
                let mut seen = HashSet::with_capacity(alen);
                for i in 0..alen {
                    if !seen.insert(doc.get_index(i).unwrap()) {
                        return Err(dup());
                    }
                }
            }
        }
        let mut chk_elem = |i: usize, sub: &CompiledSchema| -> Result<(), SchemaValidationError> {
            segs.push(PathSeg::Idx(i));
            let r = sub.validate_node(doc.get_index(i).unwrap(), segs, depth + 1);
            segs.pop();
            r
        };
        let mut pfx_n = 0usize;
        if let Some(ref pfx) = s.prefix_items {
            for (i, sub) in pfx.iter().enumerate().take(alen) {
                chk_elem(i, sub)?;
                pfx_n = i + 1;
            }
        }
        match s.items.as_ref() {
            Some(ItemsRule::Tuple(ts)) => {
                for (i, sub) in ts.iter().enumerate().take(alen) {
                    chk_elem(i, sub)?;
                }
            }
            Some(ItemsRule::Single(sub)) => {
                for i in pfx_n..alen {
                    chk_elem(i, sub)?;
                }
            }
            None => {}
        }
        Ok(())
    }

    fn validate_object<'a>(
        &self,
        s: &ObjSchema,
        doc: JNode<'a>,
        olen: usize,
        segs: &mut Vec<PathSeg<'a>>,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        chk_len(
            segs,
            olen as u64,
            s.min_props,
            s.max_props,
            "minProperties",
            "maxProperties",
            "object properties",
        )?;
        for rk in &s.required {
            if doc.get_field(rk).is_none() {
                return Err(err(
                    segs,
                    "required",
                    format!("missing required property '{rk}'"),
                ));
            }
        }
        if s.properties.is_empty()
            && s.pattern_properties.is_empty()
            && s.additional_properties.is_none()
        {
            return Ok(());
        }
        let mut check_kv = |k: &'a str, v: JNode<'a>| -> Result<(), SchemaValidationError> {
            segs.push(PathSeg::Key(k));
            let mut matched = false;
            let mut chk = |sub: &CompiledSchema| {
                sub.validate_node(v, segs, depth + 1).inspect_err(|_| {
                    segs.pop();
                })
            };
            if let Some(ps) = s.properties.get(k) {
                matched = true;
                chk(ps)?;
            }
            for (pat, pm, ps) in &s.pattern_properties {
                let Some(m) = pm else {
                    let e = err(
                        segs,
                        "patternProperties",
                        format!("invalid patternProperties regex '{pat}'"),
                    );
                    segs.pop();
                    return Err(e);
                };
                if m.is_match(k) {
                    matched = true;
                    chk(ps)?;
                }
            }
            if !matched && let Some(ref ap) = s.additional_properties {
                chk(ap)?;
            }
            segs.pop();
            Ok(())
        };
        match doc {
            JNode::B(b) => {
                for (k, v) in b.object_iter() {
                    check_kv(k, JNode::B(v))?;
                }
            }
            JNode::V(Value::Object(m)) => {
                for (k, v) in m {
                    check_kv(k.as_str(), JNode::V(v))?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}
