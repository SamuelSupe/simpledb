use self::{
    Coercibility as Co, LikePat as LP, cmp_datum_collation as cmp_d, combine_collation_info as comb_ci, expr_collation_info as expr_ci,
    normalize_datum_for_collation as norm_d,
};
use bigdecimal::{BigDecimal, RoundingMode as RM};
use chrono::Utc;
use dashmap::DashMap;
use rust_decimal::{Decimal, RoundingStrategy, prelude::ToPrimitive};
use serde_json::Value as Jv;
use simpledb_common::{
    Collation, Collation as Col, DataType, DataType as DT, Datum, Datum as D, DbError, DbResult,
    SqlWarning, TimeZoneSpec,
    json_schema::{CompiledSchema, SchemaValidationError}, jsonb::{JsonPath, Jsonb, JsonbRef},
};
use sqlparser::ast::{
    BinaryLength, BinaryOperator, BinaryOperator as BO, CastKind, CharacterLength as CL,
    DataType as SqlDataType, DataType as SDT, EnumMember as EM, ExactNumberInfo as ENI, Expr,
    Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, InTarget, ObjectName,
    ObjectNamePart as ONP, TimezoneInfo, TrimWhereField as TW, UnaryOperator as UO, Value,
    VisitMut, WindowType, visit_expressions, visit_expressions_mut,
};
use std::{borrow::Cow, cell::Cell, cmp::{Ordering, Ordering as O}, ops::ControlFlow, sync::{Arc, OnceLock}};
macro_rules! err_fns { ($($f:ident => $v:ident),*) => { $(fn $f(m: impl Into<String>) -> DbError { DbError::$v(m.into()) })* }; }
err_fns!(sem => SemanticError, typ => TypeError, oor => DataOutOfRange, unsup => Unsupported, inv_json => InvalidJson, syn => SyntaxError);
macro_rules! ret_if {
    (let $p:pat = $e:expr => $v:expr) => { if let $p = $e { return $v; } }; ($c:expr => $v:expr) => { if $c { return $v; } };
    ($c:expr) => { if $c { return Ok(D::Null); } };
}
macro_rules! iff {
    (let $p:pat = $e:expr => $t:expr => $f:expr) => { if let $p = $e { $t } else { $f } };
    ($c:expr => $t:expr => $f:expr) => { if $c { $t } else { $f } };
}
macro_rules! mk { ($($t:ident)::+ => $($f:ident $(: $v:expr)?),*) => { $($t)::+ { $($f $(: $v)?),* } }; }
macro_rules! fns {
    ($($(#[$m:meta])* $v:vis fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr;)*) => {
        $($(#[$m])* $v fn $f($($a)*) $(-> $r)? { $b })*
    };
}
macro_rules! items { ($($i:item)*) => { $($i)* }; }
macro_rules! m { ($e:expr => $($p:pat $(if $g:expr)? => $r:expr),* $(,)?) => { match $e { $($p $(if $g)? => $r,)* } }; }
items! {
    const MAX_DEPTH: usize = 96;
    const MAX_EVAL_STRING_BYTES: usize = 16 << 20;
    pub(crate) const MAX_EVAL_JSON_BYTES: usize = MAX_EVAL_STRING_BYTES;
    const MAX_FN_ARGS_BYTES: usize = 32 << 20;
    pub const MAX_BOUND_AST_BYTES: usize = 32 << 20;
    const MAX_LIKE_WORK: usize = 16_000_000;
    const MAX_WIDE_DECIMAL_DIGITS: u64 = 256;
    const MAX_CACHE_KEY_BYTES: usize = 8 << 10;
    const DEF_COL: (Col, Co) = (Col::Utf8mb4Bin, Co::Default);
    thread_local! { static EVAL_EXPR_DEPTH: Cell<usize> = const { Cell::new(0) }; }
    struct EvalDepthGuard;
    static JSON_PATH_CACHE: OnceLock<DashMap<String, Arc<JsonPath>>> = OnceLock::new();
    static JSON_SCHEMA_CACHE: OnceLock<DashMap<String, Arc<CompiledSchema>>> = OnceLock::new();
    static IN_SET_MAP: OnceLock<DashMap<u64, Arc<CompiledInSet>>> = OnceLock::new();
    static TUPLE_IN_SET_MAP: OnceLock<DashMap<u64, Arc<CompiledTupleInSet>>> = OnceLock::new();
    static FN_TEMPLATE: OnceLock<Function> = OnceLock::new();
    type EvalCtx<'a> = (&'a [Datum], &'a RowScope);
}
#[derive(Debug, Clone)]
pub(crate) struct ExprSessionCtx {
    pub principal: String,
    pub client_host: Option<String>,
    pub conn_id: u64,
    pub last_row_count: i64,
}
tokio::task_local! {
    pub(crate) static EXPR_SESSION_CTX: ExprSessionCtx;
}
#[inline]
pub(crate) fn sql_mode_has(flag: &str) -> bool {
    crate::session::has_sql_mode(flag)
}
#[inline]
pub(crate) fn pipes_as_concat() -> bool {
    crate::session::has_sql_mode("PIPES_AS_CONCAT")
}
#[inline]
pub(crate) fn no_backslash_escapes() -> bool {
    crate::session::has_sql_mode("NO_BACKSLASH_ESCAPES")
}
#[inline]
pub(crate) fn no_unsigned_subtraction() -> bool {
    crate::session::has_sql_mode("NO_UNSIGNED_SUBTRACTION")
}
#[inline]
pub(crate) fn no_auto_value_on_zero() -> bool {
    crate::session::has_sql_mode("NO_AUTO_VALUE_ON_ZERO")
}
#[inline]
pub(crate) fn pad_char_to_full_length() -> bool {
    crate::session::has_sql_mode("PAD_CHAR_TO_FULL_LENGTH")
}
#[inline]
pub(crate) fn only_full_group_by() -> bool {
    crate::session::has_sql_mode("ONLY_FULL_GROUP_BY")
}
pub(crate) fn expr_has_get_lock(expr: &Expr) -> bool {
    visit_expressions(expr, |e| {
        if let Expr::Function(f) = e && object_name_last(&f.name).eq_ignore_ascii_case("GET_LOCK") {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}
pub(crate) fn data_type_flags_and_collation(dt: &DataType, col: Collation) -> (u16, u16) {
    use simpledb_common::ColumnFlags as CF;
    let mut flags = 0u16;
    let mut coll_id = 63u16;
    match dt {
        DT::TinyInt | DT::SmallInt | DT::MediumInt | DT::Int | DT::BigInt
        | DT::Float | DT::Double | DT::Decimal { .. } | DT::Boolean | DT::Year => {
            flags |= CF::NUM;
        }
        DT::UnsignedTinyInt | DT::UnsignedSmallInt | DT::UnsignedMediumInt
        | DT::UnsignedInt | DT::UnsignedBigInt => {
            flags |= CF::NUM | CF::UNSIGNED;
        }
        DT::Bit(_) => {
            flags |= CF::UNSIGNED;
        }
        DT::Blob | DT::Binary(_) | DT::Varbinary(_) => {
            flags |= CF::BINARY;
            if matches!(dt, DT::Blob) { flags |= CF::BLOB; }
        }
        DT::Json => {
            flags |= CF::BLOB | CF::BINARY;
        }
        DT::Text => {
            flags |= CF::BLOB;
            coll_id = col.id();
        }
        DT::Varchar(_) => {
            coll_id = col.id();
        }
        DT::Enum(_) => {
            flags |= CF::ENUM;
            coll_id = col.id();
        }
        DT::Timestamp | DT::TimestampFsp(_) => {
            flags |= CF::TIMESTAMP;
        }
        DT::Date | DT::DateTime | DT::DateTimeFsp(_) | DT::Time | DT::TimeFsp(_) => {}
    }
    (flags, coll_id)
}
pub(crate) fn schema_col_meta(
    schema: &simpledb_catalog::TableSchema,
    ci: usize,
    table_alias: Option<&str>,
    out_name: impl Into<String>,
) -> simpledb_common::ColumnMeta {
    use simpledb_common::ColumnFlags as CF;
    let col = &schema.columns[ci];
    let (mut flags, collation_id) = data_type_flags_and_collation(&col.data_type, col.collation);
    if crate::row_io::is_unsigned_declared(col) { flags |= CF::UNSIGNED; }
    if !col.nullable { flags |= CF::NOT_NULL; }
    if col.auto_increment { flags |= CF::AUTO_INCREMENT; }
    if schema.primary_key.iter().any(|k| k.eq_ignore_ascii_case(&col.name)) {
        flags |= CF::PRI_KEY;
    } else {
        for idx in &schema.indexes {
            if idx.state == simpledb_catalog::IndexState::Ready
                && idx.columns.first().is_some_and(|c| c.eq_ignore_ascii_case(&col.name))
            {
                if idx.is_unique && idx.columns.len() == 1 {
                    flags |= CF::UNIQUE_KEY;
                } else {
                    flags |= CF::MULTIPLE_KEY;
                }
            }
        }
    }
    simpledb_common::ColumnMeta {
        name: out_name.into(),
        data_type: col.sql_type(),
        table: Some(table_alias.unwrap_or(&schema.name).to_owned()),
        org_table: Some(schema.name.clone()),
        org_name: Some(col.name.clone()),
        flags,
        collation_id,
    }
}
#[allow(dead_code)]
pub(crate) fn expr_col_meta(name: impl Into<String>, dt: &DataType, col: Collation) -> simpledb_common::ColumnMeta {
    let (flags, collation_id) = data_type_flags_and_collation(dt, col);
    simpledb_common::ColumnMeta {
        name: name.into(),
        data_type: dt.to_string(),
        table: None,
        org_table: None,
        org_name: None,
        flags,
        collation_id,
    }
}
impl EvalDepthGuard {
    fns! {
        fn enter() -> DbResult<Self> => EVAL_EXPR_DEPTH.with(|d| {
            let n = d.get() + 1; let e = || sem(format!("SQL expression evaluation depth exceeds limit ({MAX_DEPTH})"));
            ret_if!(n > MAX_DEPTH => Err(e())); d.set(n); Ok(Self)
        });
    }
}
impl Drop for EvalDepthGuard { fns! { fn drop(&mut self) => EVAL_EXPR_DEPTH.with(|d| d.set(d.get().saturating_sub(1))); } }
fns! {
    fn d_str(d: &D) -> String => d.to_string_lossy().unwrap_or_default();
    fn d_cow(d: &D) -> Option<Cow<'_, str>> => d.as_str().map(Cow::Borrowed).or_else(|| d.to_string_lossy().map(Cow::Owned));
    fn chk_str_len(len: usize, op: &str) -> DbResult<()> => iff!(len > MAX_EVAL_STRING_BYTES =>
        Err(DbError::QueryLimitExceeded(format!("{op} exceeds max string size ({MAX_EVAL_STRING_BYTES})"))) => Ok(()));
    pub(crate) fn chk_json_len(len: usize, op: &str) -> DbResult<()> => iff!(len > MAX_EVAL_JSON_BYTES =>
        Err(DbError::QueryLimitExceeded(format!("{op} exceeds max JSON size ({MAX_EVAL_JSON_BYTES})"))) => Ok(()));
    pub(crate) fn datum_ast_bytes(d: &Datum) -> usize => m! { d => D::String(s) | D::Enum(_, s) => s.len().saturating_add(32),
        D::Bytes(b) => b.len().saturating_mul(2).saturating_add(32), D::Jsonb(j) => j.as_bytes().len().saturating_mul(2).saturating_add(64),
        D::WideDecimal(w) => (w.digits() as usize).saturating_add(32), _ => 32,
    };
    fn datum_eval_bytes(d: &Datum) -> usize => m! { d => D::String(s) | D::Enum(_, s) => s.len().saturating_add(32),
        D::Bytes(b) => b.len().saturating_add(32), D::Jsonb(j) => j.as_bytes().len().saturating_add(32),
        D::WideDecimal(w) => (w.digits() as usize).saturating_add(32), _ => 32,
    };
    fn chk_wdec(d: &BigDecimal, op: &str) -> DbResult<()> => iff!(d.digits() > MAX_WIDE_DECIMAL_DIGITS
        || d.fractional_digit_count().unsigned_abs() > MAX_WIDE_DECIMAL_DIGITS
        => Err(oor(format!("{op} numeric precision/scale exceeds limit ({MAX_WIDE_DECIMAL_DIGITS})"))) => Ok(()));
    fn val_e(v: Value) -> Expr => Expr::Value(v.into());
    pub(crate) fn pair_col(a: &Expr, b: &Expr, s: &RowScope) -> Col => comb_ci(expr_ci(a, s), expr_ci(b, s)).0;
    fn parse_one_all(d: &D) -> Option<bool> => ["all", "one"].iter().position(|m| d.as_str().is_some_and(|s| s.eq_ignore_ascii_case(m)))
            .map(|i| i == 1);
    fn is_cmp_op(op: &BO) -> bool => matches!(op, BO::Eq | BO::NotEq | BO::Lt | BO::LtEq | BO::Gt | BO::GtEq);
    fn as_bit_u64(d: &D, msg: &str) -> DbResult<u64> => iff!(let D::UInt64(u) = d => Ok(*u) => d.as_i64().map(|i| i as u64).ok_or_else(|| typ(msg)));
    fn datum_json_path(d: &D) -> DbResult<Arc<JsonPath>> => get_compiled_json_path(d.as_str().ok_or_else(|| inv_json("JSON path must be a string"))?);
    fn req_args(a: &[D], min: usize, name: &str) -> DbResult<()> => iff!(a.len() < min =>
        Err(sem(format!("{name} requires at least {min} arguments"))) => Ok(()));
    fn unary_nn(a: &[D], f: impl FnOnce(&D) -> DbResult<D>) -> DbResult<D> =>
        iff!(let Some(v) = a.first().filter(|x| !x.is_null()) => f(v) => Ok(D::Null));
    fn bin_nn(a: &[D], n: &str, f: impl FnOnce(&D, &D) -> DbResult<D>) -> DbResult<D> =>
        req_args(a, 2, n).and_then(|()| iff!(a[0].is_null() || a[1].is_null() => Ok(D::Null) => f(&a[0], &a[1])));
    fn col_ref(e: &Expr, single: bool) -> Option<(Option<&str>, &str)> => m! { e => Expr::Identifier(i) => Some((None, &i.value)),
        Expr::CompoundIdentifier(v) if v.len() >= 2 => Some((Some(&v[v.len() - 2].value), &v[v.len() - 1].value)),
        Expr::CompoundIdentifier(v) if single => v.last().map(|i| (None, i.value.as_str())), _ => None,
    };
    fn make_fn_expr(name: &str, args: Vec<Expr>) -> Expr => {
        let init = || iff!(let Expr::Function(f) = crate::row_io::parse_single_expr("f(0)").unwrap().as_ref()
            => f.clone() => unreachable!());
        let mut f = FN_TEMPLATE.get_or_init(init).clone(); f.name = ObjectName(vec![ONP::Identifier(Ident::new(name))]);
        if let FunctionArguments::List(l) = &mut f.args {
            l.args = args.into_iter().map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e))).collect();
        }
        Expr::Function(f)
    };
}
fn with_jb<T>(d: &D, f: impl FnOnce(JsonbRef<'_>) -> T) -> DbResult<T> { Ok(f((*as_jsonb(d)?).as_ref())) }
fn eval_concat<'a>(args: impl IntoIterator<Item = &'a D>, sep: Option<&str>, op: &str) -> DbResult<D> {
    let (mut tot, mut ps) = (0usize, Vec::new()); for s in args.into_iter().filter_map(d_cow) {
        tot = tot.saturating_add(if ps.is_empty() { 0 } else { sep.map_or(0, str::len) }).saturating_add(s.len()); chk_str_len(tot, op)?; ps.push(s);
    }
    let mut out = String::with_capacity(tot);
    for (i, s) in ps.iter().enumerate() { if i > 0 && let Some(sp) = sep { out.push_str(sp); } out.push_str(s); }
    Ok(D::String(out))
}
items! {
    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    pub enum EqKey { Val(Datum), Gbk(Vec<u8>) }
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum InSetHomo { None, Int64, Date, Timestamp, Bool, Bytes, Str, Decimal }
    enum FastInHash {
        Int64(std::collections::HashSet<i64>),
        Date(std::collections::HashSet<i32>),
        Timestamp(std::collections::HashSet<i64>),
        Bytes(std::collections::HashSet<bytes::Bytes>),
        Bool(u8),
    }
    pub struct CompiledInSet {
        pub has_null: bool, pub(crate) needs_sql_comparison: bool, pub(crate) homo: InSetHomo,
        pub collation: Collation, pub coercibility: Coercibility, pub vals: Vec<Datum>,
        ci_set: OnceLock<(Collation, Vec<Datum>)>,
        fast_hash: OnceLock<FastInHash>,
    }
    pub struct CompiledTupleInSet {
        pub width: usize,
        pub rhs_colls: Vec<(Collation, Coercibility)>,
        pub(crate) complete_rows: Vec<Vec<Datum>>,
        null_rows: Vec<Vec<Datum>>,
        pub(crate) complete_needs_exact: bool,
        fast_set: OnceLock<(Vec<Collation>, std::collections::HashSet<Vec<EqKey>>)>,
        fast_i64_pair: OnceLock<Option<std::collections::HashSet<(i64, i64)>>>,
    }
    #[derive(Default)]
    pub struct InSetScope(Vec<u64>, Vec<u64>);
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub enum LikePat<T> { Any, One, Lit(T) }
    pub enum CompiledLikePat {
        Ascii { pat: Vec<LikePat<u8>>, ci: bool },
        Unicode { pat: Vec<LikePat<char>>, ci: bool },
        GeneralCi { ascii: Option<Vec<LikePat<u8>>>, general: Vec<LikePat<char>> },
    }
    #[derive(Clone)]
    pub enum CompiledExpr {
        Col(usize), Const(Datum), Add(Box<Self>, Box<Self>), Sub(Box<Self>, Box<Self>),
        Mul(Box<Self>, Box<Self>), Div(Box<Self>, Box<Self>), Mod(Box<Self>, Box<Self>), Neg(Box<Self>),
        Not(Box<Self>), Cmp { left: Box<Self>, op: BinaryOperator, right: Box<Self>, collation: Collation },
        And(Box<Self>, Box<Self>), Or(Box<Self>, Box<Self>), IsNull(Box<Self>, bool), Coalesce(Vec<Self>), IfNull(Box<Self>, Box<Self>),
    }
    pub struct TupleInPred {
        pub cols: Vec<usize>,
        pub lhs_colls: Vec<(Collation, Coercibility)>,
        pub set: Arc<CompiledTupleInSet>,
        pub negated: bool,
    }
    pub enum CompiledPred {
        ColCmpConst { col: usize, op: BinaryOperator, val: Datum, collation: Collation },
        ColCmpCol { left: usize, op: BinaryOperator, right: usize, collation: Collation },
        ColBetween { col: usize, low: Datum, high: Datum, negated: bool, collation: Collation },
        ColLike { col: usize, pat: CompiledLikePat, negated: bool },
        ColInSet { col: usize, set: Arc<CompiledInSet>, negated: bool, collation: Collation },
        ExprInSet(Box<(CompiledExpr, Arc<CompiledInSet>, bool, Collation)>),
        TupleInSet(Box<TupleInPred>),
        ColIsNull { col: usize, negated: bool },
        ConstBool(Option<bool>), And(Box<Self>, Box<Self>), Or(Box<Self>, Box<Self>), Expr(CompiledExpr),
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub enum Coercibility { Explicit = 0, Column = 1, Default = 2 }
    #[derive(Debug, Clone)]
    pub struct ColumnBinding { pub table_alias: Option<String>, pub col_name: String, pub index: usize, pub collation: Collation }
    #[derive(Debug, Clone, Default)]
    pub struct RowScope { pub bindings: Vec<ColumnBinding> }
}
impl EqKey {
    fns! {
        #[inline] pub fn from_datum(d: &Datum, col: Collation) -> Self => m! { d => D::Bool(b) => Self::Val(D::Int64(i64::from(*b))),
            D::Date(days) => Self::Val(D::Timestamp(i64::from(*days).saturating_mul(86_400_000_000))),
            D::Jsonb(j) if matches!(j.as_ref().tag(), 1 | 2) => Self::Val(D::Int64(i64::from(j.as_ref().tag() == 2))),
            D::Bytes(b) if !col.normalizes_keys() => Self::Val(std::str::from_utf8(b).map_or_else(|_| D::Bytes(b.clone()), |s| D::String(s.into()))),
            _ if col == Col::GbkChineseCi && d.as_str().is_some() => Self::Gbk(crate::collations::gbk_key(d.as_str().unwrap())),
            D::Enum(_, s) => Self::Val(crate::collations::normalize_str_for_collation(s, col)),
            _ => Self::Val(norm_d(d, col)),
        };
        #[inline] pub fn cmp_key(&self, o: &Self) -> Ordering => m! { (self, o) => (Self::Val(a), Self::Val(b)) => a.cmp_total(b),
            (Self::Gbk(a), Self::Gbk(b)) => a.cmp(b), (Self::Val(_), Self::Gbk(_)) => O::Less, (Self::Gbk(_), Self::Val(_)) => O::Greater,
        };
    }
}
impl CompiledInSet {
    fns! {
        pub fn new(items: Vec<Datum>) -> Arc<Self> => Self::new_with_collation_info(items, DEF_COL);
        pub fn new_with_collation_info(items: Vec<Datum>, (collation, coercibility): (Collation, Coercibility)) -> Arc<Self> => {
            let has_null = items.iter().any(D::is_null); let mut vals: Vec<_> = items.into_iter().filter(|d| !d.is_null()).collect();
            let n = vals.iter().any(|d| matches!(d, D::Jsonb(_) | D::Bool(_) | D::Bytes(_) | D::Date(_) | D::Timestamp(_))); vals.sort_unstable();
            vals.dedup();
            let homo = match vals.first() {
                Some(D::Int64(_)) if vals.iter().all(|d| matches!(d, D::Int64(_))) => InSetHomo::Int64,
                Some(D::Date(_)) if vals.iter().all(|d| matches!(d, D::Date(_))) => InSetHomo::Date,
                Some(D::Timestamp(_)) if vals.iter().all(|d| matches!(d, D::Timestamp(_))) => InSetHomo::Timestamp,
                Some(D::Bool(_)) if vals.iter().all(|d| matches!(d, D::Bool(_))) => InSetHomo::Bool,
                Some(D::Bytes(_)) if vals.iter().all(|d| matches!(d, D::Bytes(_))) => InSetHomo::Bytes,
                Some(D::String(_)) if vals.iter().all(|d| matches!(d, D::String(_))) => InSetHomo::Str,
                Some(D::Decimal(_)) if vals.iter().all(|d| matches!(d, D::Decimal(_))) => InSetHomo::Decimal,
                _ => InSetHomo::None,
            };
            Arc::new(mk!(Self => has_null, needs_sql_comparison: n, homo, collation, coercibility, vals, ci_set: OnceLock::new(), fast_hash: OnceLock::new()))
        };
        #[inline] pub fn eval(&self, tv: &Datum, negated: bool, col: Collation) -> Datum => {
            ret_if!(self.vals.is_empty() && !self.has_null => D::Bool(negated)); ret_if!(tv.is_null() => D::Null);
            let finish = |hit: bool| iff!(hit => D::Bool(!negated) => iff!(self.has_null => D::Null => D::Bool(negated)));
            match (self.homo, tv) {
                (InSetHomo::Bool, D::Bool(b)) => {
                    let FastInHash::Bool(mask) = self.fast_hash.get_or_init(|| {
                        let mut m = 0u8;
                        for v in &self.vals { if let D::Bool(x) = v { m |= if *x { 2 } else { 1 }; } }
                        FastInHash::Bool(m)
                    }) else { unreachable!() };
                    return finish((*mask & if *b { 2 } else { 1 }) != 0);
                }
                (InSetHomo::Date, D::Date(d)) => {
                    if self.vals.len() >= 16 {
                        let FastInHash::Date(hs) = self.fast_hash.get_or_init(|| {
                            FastInHash::Date(self.vals.iter().filter_map(|v| if let D::Date(x) = v { Some(*x) } else { None }).collect())
                        }) else { unreachable!() };
                        return finish(hs.contains(d));
                    }
                    return finish(self.vals.binary_search(tv).is_ok());
                }
                (InSetHomo::Timestamp, D::Timestamp(t)) => {
                    if self.vals.len() >= 16 {
                        let FastInHash::Timestamp(hs) = self.fast_hash.get_or_init(|| {
                            FastInHash::Timestamp(self.vals.iter().filter_map(|v| if let D::Timestamp(x) = v { Some(*x) } else { None }).collect())
                        }) else { unreachable!() };
                        return finish(hs.contains(t));
                    }
                    return finish(self.vals.binary_search(tv).is_ok());
                }
                (InSetHomo::Bytes, D::Bytes(b)) => {
                    if self.vals.len() >= 16 {
                        let FastInHash::Bytes(hs) = self.fast_hash.get_or_init(|| {
                            FastInHash::Bytes(self.vals.iter().filter_map(|v| if let D::Bytes(x) = v { Some(x.clone()) } else { None }).collect())
                        }) else { unreachable!() };
                        return finish(hs.contains(b));
                    }
                    return finish(self.vals.binary_search(tv).is_ok());
                }
                (InSetHomo::Int64, D::Int64(i)) if self.vals.len() >= 16 => {
                    let FastInHash::Int64(hs) = self.fast_hash.get_or_init(|| {
                        FastInHash::Int64(self.vals.iter().filter_map(|v| if let D::Int64(x) = v { Some(*x) } else { None }).collect())
                    }) else { unreachable!() };
                    return finish(hs.contains(i));
                }
                _ => {}
            }
            let lin = || self.vals.iter().any(|v| cmp_d(tv, v, col) == O::Equal); let sql = self.needs_sql_comparison
                || matches!(tv, D::Jsonb(_) | D::Bool(_) | D::Bytes(_) | D::Date(_) | D::Timestamp(_) | D::Enum(..));
            let hit = iff!(sql => lin() => iff!(col.normalizes_keys() && tv.as_str().is_some() => {
                let (cc, ci) = self.ci_set.get_or_init(|| {
                    let mut vs: Vec<_> = self.vals.iter().map(|d| norm_d(d, col)).collect(); vs.sort_unstable(); vs.dedup(); (col, vs)
                }); iff!(*cc == col => ci.binary_search(&norm_d(tv, col)).is_ok() => lin())
            } => self.vals.binary_search(tv).is_ok())); finish(hit)
        };
        pub fn eval_quantified(&self, tv: &Datum, op: &BinaryOperator, is_all: bool, col: Collation) -> DbResult<Datum> => {
            if self.vals.is_empty() && !self.has_null { return Ok(D::Bool(is_all)); }
            if tv.is_null() { return Ok(D::Null); }
            if matches!(op, BO::Eq) && !is_all { return Ok(self.eval(tv, false, col)); }
            if matches!(op, BO::NotEq) && is_all { return Ok(self.eval(tv, true, col)); }
            let total_ordered = !self.vals.is_empty() && match (self.homo, tv) {
                (InSetHomo::Int64, D::Int64(_))
                | (InSetHomo::Date, D::Date(_))
                | (InSetHomo::Timestamp, D::Timestamp(_))
                | (InSetHomo::Bytes, D::Bytes(_))
                | (InSetHomo::Decimal, D::Decimal(_)) => true,
                (InSetHomo::Str, D::String(_)) => !col.normalizes_keys() || col != Col::GbkChineseCi,
                _ => false,
            };
            if total_ordered {
                let endpoints = if self.homo == InSetHomo::Str && col.normalizes_keys() {
                    let (cc, ci) = self.ci_set.get_or_init(|| {
                        let mut vs: Vec<_> = self.vals.iter().map(|d| norm_d(d, col)).collect(); vs.sort_unstable(); vs.dedup(); (col, vs)
                    });
                    if *cc == col && !ci.is_empty() {
                        let nt = norm_d(tv, col);
                        Some((nt.cmp(&ci[0]), nt.cmp(&ci[ci.len() - 1])))
                    } else {
                        // Collation mismatch with cached `ci_set`: fall through to exact linear scan.
                        None
                    }
                } else {
                    Some((cmp_d(tv, &self.vals[0], col), cmp_d(tv, &self.vals[self.vals.len() - 1], col)))
                };
                if let Some((ord_lo, ord_hi)) = endpoints {
                    let ok = match (op, is_all) {
                        (BO::Eq, true) => ord_lo == O::Equal && ord_hi == O::Equal,
                        (BO::NotEq, false) => ord_lo != O::Equal || ord_hi != O::Equal,
                        (BO::Lt, false) => ord_hi == O::Less,
                        (BO::LtEq, false) => ord_hi != O::Greater,
                        (BO::Gt, false) => ord_lo == O::Greater,
                        (BO::GtEq, false) => ord_lo != O::Less,
                        (BO::Lt, true) => ord_lo == O::Less,
                        (BO::LtEq, true) => ord_lo != O::Greater,
                        (BO::Gt, true) => ord_hi == O::Greater,
                        (BO::GtEq, true) => ord_hi != O::Less,
                        _ => unreachable!(),
                    };
                    return Ok(if is_all {
                        if !ok { D::Bool(false) } else if self.has_null { D::Null } else { D::Bool(true) }
                    } else if ok { D::Bool(true) } else if self.has_null { D::Null } else { D::Bool(false) });
                }
            }
            let mut saw_null = self.has_null;
            for v in &self.vals {
                match eval_binary_datum(tv, op, v, col)?.as_bool() {
                    Some(true) if !is_all => return Ok(D::Bool(true)),
                    Some(false) if is_all => return Ok(D::Bool(false)),
                    None => saw_null = true,
                    _ => {}
                }
            }
            Ok(if saw_null { D::Null } else { D::Bool(is_all) })
        };
    }
}
impl CompiledTupleInSet {
    pub fn new(rows: Vec<Vec<Datum>>, rhs_colls: Vec<(Collation, Coercibility)>) -> Arc<Self> {
        let width = rhs_colls.len();
        let (mut complete_rows, mut null_rows) = (Vec::new(), Vec::new());
        let mut complete_needs_exact = false;
        for r in rows {
            if r.iter().any(D::is_null) {
                null_rows.push(r);
            } else {
                if !complete_needs_exact
                    && r.iter().any(|d| matches!(d, D::Jsonb(_) | D::Bytes(_) | D::Date(_) | D::Timestamp(_) | D::Enum(..)))
                {
                    complete_needs_exact = true;
                }
                complete_rows.push(r);
            }
        }
        Arc::new(Self {
            width,
            rhs_colls,
            complete_rows,
            null_rows,
            complete_needs_exact,
            fast_set: OnceLock::new(),
            fast_i64_pair: OnceLock::new(),
        })
    }
    #[inline]
    pub fn eval_cols(&self, row: &[Datum], cols: &[usize], lhs_colls: &[(Collation, Coercibility)], negated: bool) -> Datum {
        if self.complete_rows.is_empty() && self.null_rows.is_empty() {
            return D::Bool(negated);
        }
        // Zero-allocation fast path for 2-column Int64 tuple IN (covers composite PK/FK/OLTP tuples!).
        if cols.len() == 2 && self.width == 2 && self.null_rows.is_empty() && !self.complete_needs_exact
            && let (Some(D::Int64(a)), Some(D::Int64(b))) = (row.get(cols[0]), row.get(cols[1]))
        {
            let opt = self.fast_i64_pair.get_or_init(|| {
                let all_i64 = self.complete_rows.iter().all(|r| matches!(r.as_slice(), [D::Int64(_), D::Int64(_)]));
                all_i64.then(|| {
                    self.complete_rows.iter().map(|r| match r.as_slice() {
                        [D::Int64(x), D::Int64(y)] => (*x, *y),
                        _ => unreachable!(),
                    }).collect()
                })
            });
            if let Some(hs) = opt {
                return D::Bool(hs.contains(&(*a, *b)) ^ negated);
            }
        }
        let lhs: Vec<Datum> = cols.iter().map(|&ci| row.get(ci).cloned().unwrap_or(D::Null)).collect();
        self.eval(&lhs, lhs_colls, negated)
    }
    pub fn eval(&self, lhs: &[Datum], lhs_colls: &[(Collation, Coercibility)], negated: bool) -> Datum {
        if self.complete_rows.is_empty() && self.null_rows.is_empty() {
            return D::Bool(negated);
        }
        let eff_cols: Vec<Collation> = lhs_colls
            .iter()
            .zip(&self.rhs_colls)
            .map(|(&lc, &rc)| comb_ci(lc, rc).0)
            .collect();
        let lhs_has_null = lhs.iter().any(D::is_null);
        let lhs_exact = lhs.iter().any(|d| matches!(d, D::Jsonb(_) | D::Bytes(_) | D::Date(_) | D::Timestamp(_) | D::Enum(..)));
        if !lhs_has_null && !self.complete_needs_exact && !lhs_exact {
            let (cached_cols, hs) = self.fast_set.get_or_init(|| {
                let mut set = std::collections::HashSet::with_capacity(self.complete_rows.len());
                for r in &self.complete_rows {
                    let k: Vec<EqKey> = r.iter().zip(&eff_cols).map(|(d, &c)| EqKey::from_datum(d, c)).collect();
                    set.insert(k);
                }
                (eff_cols.clone(), set)
            });
            if *cached_cols == eff_cols {
                let lk: Vec<EqKey> = lhs.iter().zip(&eff_cols).map(|(d, &c)| EqKey::from_datum(d, c)).collect();
                if hs.contains(&lk) {
                    return D::Bool(!negated);
                }
                if self.null_rows.is_empty() {
                    return D::Bool(negated);
                }
                for rr in &self.null_rows {
                    let mut all_eq = true;
                    for ((lv, rv), &c) in lhs.iter().zip(rr).zip(&eff_cols) {
                        if !rv.is_null() && cmp_d(lv, rv, c) != O::Equal {
                            all_eq = false;
                            break;
                        }
                    }
                    if all_eq {
                        return D::Null;
                    }
                }
                return D::Bool(negated);
            }
        }
        let mut saw_unknown = false;
        for rr in self.complete_rows.iter().chain(&self.null_rows) {
            let mut row_has_null = false;
            let mut mismatch = false;
            for ((lv, rv), &c) in lhs.iter().zip(rr).zip(&eff_cols) {
                if lv.is_null() || rv.is_null() {
                    row_has_null = true;
                } else if cmp_d(lv, rv, c) != O::Equal {
                    mismatch = true;
                    break;
                }
            }
            if !mismatch {
                if !row_has_null {
                    return D::Bool(!negated);
                }
                saw_unknown = true;
            }
        }
        if saw_unknown { D::Null } else { D::Bool(negated) }
    }
}
impl InSetScope {
    fns! {
        pub fn new() -> Self => Self(Vec::new(), Vec::new());
        pub fn register(&mut self, items: Vec<Datum>) -> u64 => self.register_with_collation_info(items, DEF_COL);
        pub fn register_with_collation_info(&mut self, items: Vec<Datum>, info: (Collation, Coercibility)) -> u64 => {
            let map = IN_SET_MAP.get_or_init(DashMap::new); let set = CompiledInSet::new_with_collation_info(items, info); loop {
                let id = uuid::Uuid::new_v4().as_u64_pair().0;
                if id != 0 && let dashmap::mapref::entry::Entry::Vacant(v) = map.entry(id) { v.insert(set); self.0.push(id); return id; }
            }
        };
        pub fn register_tuple(&mut self, rows: Vec<Vec<Datum>>, rhs_colls: Vec<(Collation, Coercibility)>) -> u64 => {
            let map = TUPLE_IN_SET_MAP.get_or_init(DashMap::new); let set = CompiledTupleInSet::new(rows, rhs_colls); loop {
                let id = uuid::Uuid::new_v4().as_u64_pair().0;
                if id != 0 && let dashmap::mapref::entry::Entry::Vacant(v) = map.entry(id) { v.insert(set); self.1.push(id); return id; }
            }
        };
    }
}
impl Drop for InSetScope {
    fns! {
        fn drop(&mut self) => {
            if let Some(m) = IN_SET_MAP.get() { for id in &self.0 { m.remove(id); } }
            if let Some(m) = TUPLE_IN_SET_MAP.get() { for id in &self.1 { m.remove(id); } }
        };
    }
}
fns! {
    pub fn lookup_in_set(id: u64) -> Option<Arc<CompiledInSet>> => IN_SET_MAP.get()?.get(&id).map(|e| e.value().clone());
    pub fn lookup_tuple_in_set(id: u64) -> Option<Arc<CompiledTupleInSet>> => TUPLE_IN_SET_MAP.get()?.get(&id).map(|e| e.value().clone());
    pub fn make_in_set_expr(target: Expr, id: u64, negated: bool) -> Expr =>
        make_fn_expr("__smdb_in_set", vec![target, val_e(Value::Number(id.to_string(), false)), val_e(Value::Boolean(negated))]);
    pub fn make_tuple_in_set_expr(target: Expr, id: u64, negated: bool) -> Expr =>
        make_fn_expr("__smdb_tuple_in_set", vec![target, val_e(Value::Number(id.to_string(), false)), val_e(Value::Boolean(negated))]);
    pub fn make_quant_expr(target: Expr, op: &BinaryOperator, id: u64, is_all: bool) -> Expr => {
        let os = match op {
            BO::Eq => "=", BO::NotEq => "<>", BO::Lt => "<", BO::LtEq => "<=", BO::Gt => ">", BO::GtEq => ">=",
            _ => "=",
        };
        make_fn_expr("__smdb_quant", vec![
            target, val_e(Value::SingleQuotedString(os.into())),
            val_e(Value::Number(id.to_string(), false)), val_e(Value::Boolean(is_all)),
        ])
    };
    pub fn wrap_column_collation(expr: Expr, col: Collation) -> Expr => {
        let is_s = matches!(&expr, Expr::Value(v) if matches!(v.value, Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)));
        ret_if!(!col.normalizes_keys() && !is_s => expr); let mut args = vec![expr];
        if col != Col::Utf8mb4GeneralCi { args.push(val_e(Value::SingleQuotedString(col.sql_name().into()))); }
        make_fn_expr("__smdb_col_ci", args)
    };
    pub fn wrap_explicit_collation(expr: Expr, col: Collation) -> Expr =>
        mk!(Expr::Collate => expr: Box::new(expr), collation: ObjectName(vec![ONP::Identifier(Ident::new(col.sql_name()))]));
    pub fn parse_in_set_call(expr: &Expr) -> Option<(&Expr, Arc<CompiledInSet>, bool)> =>
        iff!(let Expr::Function(f) = expr => parse_in_set_fn(f) => None);
    fn parse_in_set_fn(f: &Function) -> Option<(&Expr, Arc<CompiledInSet>, bool)> => {
        ret_if!(!object_name_last(&f.name).eq_ignore_ascii_case("__smdb_in_set") => None); let args = fn_arg_exprs(&f.args);
        if let &[t, Expr::Value(id_vw), neg] = args.as_slice() && let Value::Number(id_s, _) = &id_vw.value
        {
            let is_neg = matches!(neg, Expr::Value(v) if v.value == Value::Boolean(true));
            return Some((t, lookup_in_set(id_s.parse().ok()?)?, is_neg));
        }
        None
    };
    pub fn parse_tuple_in_set_call(expr: &Expr) -> Option<(&Expr, Arc<CompiledTupleInSet>, bool)> => {
        let Expr::Function(f) = expr else { return None; };
        ret_if!(!object_name_last(&f.name).eq_ignore_ascii_case("__smdb_tuple_in_set") => None);
        let args = fn_arg_exprs(&f.args);
        if let &[t, Expr::Value(id_vw), neg] = args.as_slice() && let Value::Number(id_s, _) = &id_vw.value {
            let is_neg = matches!(neg, Expr::Value(v) if v.value == Value::Boolean(true));
            return Some((t, lookup_tuple_in_set(id_s.parse().ok()?)?, is_neg));
        }
        None
    };
}
fn compile_like<T: Copy + PartialEq>(
    mut it: impl Iterator<Item = T>, (one, any, esc): (T, T, Option<T>), mut lit: impl FnMut(&mut Vec<LP<T>>, T),
) -> Vec<LP<T>> {
    let mut out = Vec::new(); while let Some(c) = it.next() {
        m! { c => _ if esc == Some(c) => lit(&mut out, it.next().unwrap_or(c)),
            _ if c == any && !matches!(out.last(), Some(LP::Any)) => out.push(LP::Any),
            _ if c == one => out.push(LP::One), _ if c != any => lit(&mut out, c), _ => {},
        }
    }
    out
}
fn kmp_lps<T: Copy>(ndl: &[T], eq: &impl Fn(T, T) -> bool) -> Vec<usize> {
    let m = ndl.len(); let mut lps = vec![0usize; m]; let (mut len, mut i) = (0usize, 1usize);
    while i < m { if eq(ndl[i], ndl[len]) { len += 1; lps[i] = len; i += 1; } else if len > 0 { len = lps[len - 1]; } else { i += 1; } }
    lps
}
fn kmp_find_first<T: Copy>(hay: &[T], ndl: &[T], eq: &impl Fn(T, T) -> bool) -> Option<usize> {
    let m = ndl.len(); if m == 0 { return Some(0); }
    if m > hay.len() { return None; }
    let lps = kmp_lps(ndl, eq); let (mut hi, mut ni) = (0usize, 0usize); while hi < hay.len() {
        if eq(hay[hi], ndl[ni]) { hi += 1; ni += 1; if ni == m { return Some(hi - m); } } else if ni > 0 { ni = lps[ni - 1]; } else { hi += 1; }
    }
    None
}
fn match_like_seg<T: Copy>(seg: &[LP<T>], slice: &[T], eq: &impl Fn(T, T) -> bool) -> bool {
    seg.len() <= slice.len() && seg.iter().zip(slice).all(|(pe, &te)| match pe { LP::One => true, LP::Lit(c) => eq(*c, te), LP::Any => false })
}
fn like_loop_checked<T: Copy + PartialEq>(t: &[T], p: &[LP<T>], eq: impl Fn(T, T) -> bool) -> DbResult<bool> {
    if !p.iter().any(|x| matches!(x, LP::Any)) { return Ok(t.len() == p.len() && match_like_seg(p, t, &eq)); }
    let segs: Vec<&[LP<T>]> = p.split(|x| matches!(x, LP::Any)).collect(); let (mut lo, mut hi) = (0usize, t.len());
    if let Some(&s0) = segs.first() && !s0.is_empty() {
        if s0.len() > hi || !match_like_seg(s0, &t[..s0.len()], &eq) { return Ok(false); }
        lo = s0.len();
    }
    if segs.len() > 1 && let Some(&sl) = segs.last() && !sl.is_empty() {
        if lo + sl.len() > hi || !match_like_seg(sl, &t[hi - sl.len()..hi], &eq) { return Ok(false); }
        hi -= sl.len();
    }
    let mut work = 0usize; for &seg in &segs[1..segs.len().saturating_sub(1)] {
        if seg.is_empty() { continue; }
        if lo + seg.len() > hi { return Ok(false); }
        let mut best_off = 0usize; let mut best_len = 0usize; let mut cur_off = 0usize; let mut cur_len = 0usize;
        let mut has_one = false; for (idx, item) in seg.iter().enumerate() {
            match item {
                LP::Lit(_) => {
                    if cur_len == 0 { cur_off = idx; }
                    cur_len += 1; if cur_len > best_len { (best_off, best_len) = (cur_off, cur_len); }
                }
                LP::One => { has_one = true; cur_len = 0; }
                LP::Any => { cur_len = 0; }
            }
        }
        if !has_one {
            let lits: Vec<T> = seg.iter().filter_map(|x| match x { LP::Lit(c) => Some(*c), _ => None }).collect();
            let Some(pos) = kmp_find_first(&t[lo..hi], &lits, &eq) else { return Ok(false); }; lo += pos + seg.len(); continue;
        }
        if best_len == 0 { lo += seg.len(); continue; }
        let lits: Vec<T> = seg[best_off..best_off + best_len].iter().filter_map(|x| match x { LP::Lit(c) => Some(*c), _ => None }).collect();
        let m = lits.len(); let lps = kmp_lps(&lits, &eq); let search_lo = lo + best_off; let search_hi = hi - (seg.len() - best_off - best_len);
        let hay = &t[search_lo..search_hi]; let (mut i, mut j, mut found) = (0usize, 0usize, None); while i < hay.len() {
            if eq(hay[i], lits[j]) {
                i += 1; j += 1; if j == m {
                    let cand = search_lo + (i - m) - best_off; let mut ok = true; for (k, pe) in seg.iter().enumerate() {
                        if k >= best_off && k < best_off + best_len { continue; }
                        work += 1;
                        if work > MAX_LIKE_WORK { return Err(DbError::QueryLimitExceeded("LIKE pattern evaluation exceeded CPU budget".into())); }
                        if let LP::Lit(c) = pe && !eq(*c, t[cand + k]) { ok = false; break; }
                    }
                    if ok { found = Some(cand); break; }
                    j = lps[j - 1];
                }
            } else if j > 0 { j = lps[j - 1]; } else { i += 1; }
        }
        let Some(pos) = found else { return Ok(false); }; lo = pos + seg.len();
    }
    Ok(true)
}
impl CompiledLikePat {
    fns! {
        pub fn compile(pattern: &str, ci: bool, esc: Option<char>) -> Self =>
            iff!(pattern.is_ascii() && esc.is_none_or(|c| c.is_ascii()) => Self::Ascii {
                pat: compile_like(pattern.bytes(), (b'_', b'%', esc.map(|c| c as u8)), |o, b| o.push(LP::Lit(b))), ci
            } => Self::Unicode {
                pat: compile_like(pattern.chars(), ('_', '%', esc), |o, c|
                    iff!(ci => o.extend(c.to_lowercase().map(LP::Lit)) => o.push(LP::Lit(c)))), ci
            });
        pub fn compile_general_ci(pattern: &str, esc: Option<char>) -> Self => {
            let gw = crate::collations::general_weight;
            let ascii = (pattern.is_ascii() && esc.is_none_or(|c| c.is_ascii()))
                .then(|| compile_like(pattern.bytes(), (b'_', b'%', esc.map(|c| c as u8)), |o, b| o.push(LP::Lit(b))));
            let general = compile_like(pattern.chars(), ('_', '%', esc), |o, c| o.push(LP::Lit(gw(c))));
            Self::GeneralCi { ascii, general }
        };
        #[inline] pub fn matches(&self, text: &str) -> bool => self.try_matches(text).unwrap_or(false);
        #[inline] pub fn try_matches(&self, text: &str) -> DbResult<bool> => {
            let ch = |ci| -> Vec<char> { iff!(ci => text.chars().flat_map(char::to_lowercase).collect() => text.chars().collect()) }; m! { self =>
                Self::Ascii { pat, ci } if text.is_ascii() => like_loop_checked(text.as_bytes(), pat,
                    |a, b| iff!(*ci => a.eq_ignore_ascii_case(&b) => a == b)),
                Self::Ascii { pat, ci } => {
                    let lo = |b: u8| iff!(*ci => (b as char).to_ascii_lowercase() => b as char);
                    let cvt = |&t: &LP<u8>| m! { t => LP::Lit(b) => LP::Lit(lo(b)), LP::Any => LP::Any, LP::One => LP::One };
                    like_loop_checked(&ch(*ci), &pat.iter().map(cvt).collect::<Vec<_>>(), |a, b| a == b)
                }, Self::Unicode { pat, ci } => like_loop_checked(&ch(*ci), pat, |a, b| a == b),
                Self::GeneralCi { ascii: Some(pat), .. } if text.is_ascii() =>
                    like_loop_checked(text.as_bytes(), pat, |a, b| a.eq_ignore_ascii_case(&b)),
                Self::GeneralCi { general, .. } => {
                    let txt: Vec<char> = text.chars().map(crate::collations::general_weight).collect();
                    like_loop_checked(&txt, general, |a, b| a == b)
                }
            }
        };
    }
}
fns! {
    pub fn sql_like_match(text: &str, pattern: &str, ci: bool) -> bool => sql_like_match_escape(text, pattern, ci, Some('\\'));
    pub fn sql_like_match_escape(text: &str, pat: &str, ci: bool, esc: Option<char>) -> bool =>
        sql_like_match_escape_checked(text, pat, ci, esc).unwrap_or(false);
    pub(crate) fn sql_like_match_escape_checked(text: &str, pat: &str, ci: bool, esc: Option<char>) -> DbResult<bool> => {
        if pat.len() > MAX_CACHE_KEY_BYTES { return CompiledLikePat::compile(pat, ci, esc).try_matches(text); }
        type Cache = moka::sync::Cache<(String, bool, Option<char>), Arc<CompiledLikePat>>;
        static CACHE: OnceLock<Cache> = OnceLock::new();
        let mk = || Arc::new(CompiledLikePat::compile(pat, ci, esc));
        CACHE.get_or_init(|| moka::sync::Cache::new(512)).get_with((pat.into(), ci, esc), mk).try_matches(text)
    };
    fn resolve_plain_col(e: &Expr, s: &RowScope) -> Option<(usize, Col)> => {
        ret_if!(let Expr::Nested(i) = e => resolve_plain_col(i, s)); let (t, c) = col_ref(e, false)?;
        Some((s.resolve(t, c).ok()?, s.collation_of(t, c).unwrap_or(Col::Utf8mb4Bin)))
    };
    fn eval_const_lit(e: &Expr) -> Option<D> => m! { e => Expr::Value(vw) => eval_value(&vw.value).ok(), Expr::Nested(i) => eval_const_lit(i),
        Expr::UnaryOp { op: UO::Minus, expr: i } | Expr::Cast { expr: i, .. }
            if matches!(i.as_ref(), Expr::Value(_)) => eval_expr(e, &[], &RowScope::default()).ok(),
        _ => None,
    };
}
impl CompiledExpr {
    pub fn try_compile(expr: &Expr, scope: &RowScope) -> Option<Self> { Self::compile_depth(expr, scope, 0) }
    fn compile_depth(expr: &Expr, scope: &RowScope, depth: usize) -> Option<Self> {
        if depth > 64 { return None; }
        let d1 = depth + 1; match expr {
            Expr::Nested(i) => Self::compile_depth(i, scope, d1), Expr::Value(v) => eval_value(&v.value).ok().map(Self::Const),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => { resolve_plain_col(expr, scope).map(|(c, _)| Self::Col(c)) }
            Expr::IsNull(i) => Some(Self::IsNull(Box::new(Self::compile_depth(i, scope, d1)?), false)),
            Expr::IsNotNull(i) => Some(Self::IsNull(Box::new(Self::compile_depth(i, scope, d1)?), true)),
            Expr::UnaryOp { op: UO::Minus, expr: i } => {
                let inner = Self::compile_depth(i, scope, d1)?;
                if let Self::Const(D::Int64(n)) = inner && let Some(neg) = n.checked_neg() { return Some(Self::Const(D::Int64(neg))); }
                Some(Self::Neg(Box::new(inner)))
            }
            Expr::UnaryOp { op: UO::Plus, expr: i } => Self::compile_depth(i, scope, d1),
            Expr::UnaryOp { op: UO::Not, expr: i } => { Some(Self::Not(Box::new(Self::compile_depth(i, scope, d1)?))) }
            Expr::BinaryOp { left, op, right } => {
                let l = Box::new(Self::compile_depth(left, scope, d1)?); let r = Box::new(Self::compile_depth(right, scope, d1)?); match op {
                    BO::Plus => Some(Self::Add(l, r)), BO::Minus => Some(Self::Sub(l, r)),
                    BO::Multiply => Some(Self::Mul(l, r)), BO::Divide => Some(Self::Div(l, r)),
                    BO::Modulo => Some(Self::Mod(l, r)), BO::And => Some(Self::And(l, r)), BO::Or => Some(Self::Or(l, r)), _ if is_cmp_op(op) => {
                        let collation = try_pair_col(left, right, scope).ok()?; Some(Self::Cmp { left: l, op: op.clone(), right: r, collation })
                    }
                    _ => None,
                }
            }
            Expr::Function(f) if f.over.is_none() && f.filter.is_none() && f.within_group.is_empty() => {
                let name = object_name_last(&f.name); let args = fn_arg_exprs(&f.args); if name.eq_ignore_ascii_case("COALESCE") && !args.is_empty() {
                    let compiled: Vec<Self> = args.into_iter().map(|a| Self::compile_depth(a, scope, d1)).collect::<Option<_>>()?;
                    Some(Self::Coalesce(compiled))
                } else if name.eq_ignore_ascii_case("IFNULL") && args.len() == 2 {
                    Some(Self::IfNull(Box::new(Self::compile_depth(args[0], scope, d1)?), Box::new(Self::compile_depth(args[1], scope, d1)?)))
                } else { None }
            }
            _ => None,
        }
    }
    /// Fast register-only `i64` evaluator avoiding `Datum` clones on integer arithmetic / COALESCE.
    #[inline]
    fn try_eval_i64(&self, row: &[Datum]) -> Option<Option<i64>> {
        match self {
            Self::Col(i) => match row.get(*i) { Some(D::Int64(v)) => Some(Some(*v)), Some(D::Null) => Some(None), _ => None },
            Self::Const(D::Int64(v)) => Some(Some(*v)), Self::Const(D::Null) => Some(None),
            Self::Add(l, r) => match (l.try_eval_i64(row)?, r.try_eval_i64(row)?) {
                (Some(a), Some(b)) => a.checked_add(b).map(Some), _ => Some(None),
            }, Self::Sub(l, r) => match (l.try_eval_i64(row)?, r.try_eval_i64(row)?) {
                (Some(a), Some(b)) => a.checked_sub(b).map(Some), _ => Some(None),
            }, Self::Mul(l, r) => match (l.try_eval_i64(row)?, r.try_eval_i64(row)?) {
                (Some(a), Some(b)) => a.checked_mul(b).map(Some), _ => Some(None),
            }, Self::Neg(i) => match i.try_eval_i64(row)? { Some(a) => a.checked_neg().map(Some), None => Some(None) },
            Self::Coalesce(args) => { for a in args { if let Some(v) = a.try_eval_i64(row)? { return Some(Some(v)); } } Some(None) }
            Self::IfNull(a, b) => match a.try_eval_i64(row)? { Some(v) => Some(Some(v)), None => b.try_eval_i64(row) }, _ => None,
        }
    }
    #[inline]
    fn may_eval_i64(&self) -> bool {
        match self {
            Self::Const(D::Int64(_) | D::Null) | Self::Col(_) => true,
            Self::Const(_) | Self::Div(_, _) | Self::Not(_) | Self::IsNull(_, _) | Self::Cmp { .. } | Self::And(_, _) | Self::Or(_, _) => false,
            Self::Neg(x) => x.may_eval_i64(),
            Self::Add(l, r) | Self::Sub(l, r) | Self::Mul(l, r) | Self::Mod(l, r) | Self::IfNull(l, r) => l.may_eval_i64() && r.may_eval_i64(),
            Self::Coalesce(args) => args.iter().any(Self::may_eval_i64),
        }
    }
    #[inline]
    pub fn eval(&self, row: &[Datum]) -> DbResult<Datum> {
        if self.may_eval_i64() && let Some(opt_i) = self.try_eval_i64(row) { return Ok(opt_i.map_or(D::Null, D::Int64)); }
        match self {
            Self::Col(i) => Ok(row.get(*i).cloned().unwrap_or(D::Null)), Self::Const(d) => Ok(d.clone()),
            Self::Add(l, r) => eval_binary_datum(&l.eval(row)?, &BO::Plus, &r.eval(row)?, Col::Utf8mb4Bin),
            Self::Sub(l, r) => eval_binary_datum(&l.eval(row)?, &BO::Minus, &r.eval(row)?, Col::Utf8mb4Bin),
            Self::Mul(l, r) => eval_binary_datum(&l.eval(row)?, &BO::Multiply, &r.eval(row)?, Col::Utf8mb4Bin),
            Self::Div(l, r) => eval_binary_datum(&l.eval(row)?, &BO::Divide, &r.eval(row)?, Col::Utf8mb4Bin),
            Self::Mod(l, r) => eval_binary_datum(&l.eval(row)?, &BO::Modulo, &r.eval(row)?, Col::Utf8mb4Bin),
            Self::Neg(i) => eval_neg(i.eval(row)?),
            Self::Not(i) => {
                let v = i.eval(row)?;
                if v.is_null() { Ok(D::Null) } else { Ok(D::Bool(!v.as_bool().unwrap_or(false))) }
            }
            Self::IsNull(i, neg) => Ok(D::Bool(i.eval(row)?.is_null() ^ *neg)), Self::Cmp { left, op, right, collation } => {
                if let (Some(la), Some(ra)) = (left.try_eval_i64(row), right.try_eval_i64(row)) {
                    return Ok(match (la, ra) { (Some(a), Some(b)) => D::Bool(cmp_ord(a.cmp(&b), op)), _ => D::Null });
                }
                eval_binary_datum(&left.eval(row)?, op, &right.eval(row)?, *collation)
            }
            Self::And(l, r) => match l.eval(row)?.as_bool() {
                Some(false) => Ok(D::Bool(false)), Some(true) => Ok(r.eval(row)?.as_bool().map_or(D::Null, D::Bool)),
                None => match r.eval(row)?.as_bool() { Some(false) => Ok(D::Bool(false)), _ => Ok(D::Null) },
            }, Self::Or(l, r) => match l.eval(row)?.as_bool() {
                Some(true) => Ok(D::Bool(true)), Some(false) => Ok(r.eval(row)?.as_bool().map_or(D::Null, D::Bool)),
                None => match r.eval(row)?.as_bool() { Some(true) => Ok(D::Bool(true)), _ => Ok(D::Null) },
            }, Self::Coalesce(args) => { for a in args { let v = a.eval(row)?; if !v.is_null() { return Ok(v); } } Ok(D::Null) }
            Self::IfNull(a, b) => { let v = a.eval(row)?; if !v.is_null() { Ok(v) } else { b.eval(row) } }
        }
    }
    #[inline]
    pub fn eval_3vl(&self, row: &[Datum]) -> DbResult<Option<bool>> {
        match self {
            Self::Cmp { left, op, right, collation } => {
                if let (Some(la), Some(ra)) = (left.try_eval_i64(row), right.try_eval_i64(row)) {
                    return Ok(match (la, ra) { (Some(a), Some(b)) => Some(cmp_ord(a.cmp(&b), op)), _ => None });
                }
                let (lv, rv) = (left.eval(row)?, right.eval(row)?); if lv.is_null() || rv.is_null() { return Ok(None); }
                if matches!(lv, D::Jsonb(_)) || matches!(rv, D::Jsonb(_)) {
                    return Ok(eval_binary_datum(&lv, op, &rv, *collation)?.as_bool());
                }
                Ok(Some(cmp_ord(cmp_d(&lv, &rv, *collation), op)))
            }
            Self::And(l, r) => match l.eval_3vl(row)? {
                Some(false) => Ok(Some(false)),
                Some(true) => r.eval_3vl(row),
                None => match r.eval_3vl(row)? { Some(false) => Ok(Some(false)), _ => Ok(None) },
            },
            Self::Or(l, r) => match l.eval_3vl(row)? {
                Some(true) => Ok(Some(true)),
                Some(false) => r.eval_3vl(row),
                None => match r.eval_3vl(row)? { Some(true) => Ok(Some(true)), _ => Ok(None) },
            },
            Self::IsNull(i, neg) => Ok(Some(i.eval(row)?.is_null() ^ *neg)),
            _ => Ok(self.eval(row)?.as_bool()),
        }
    }
    #[inline]
    pub fn eval_bool(&self, row: &[Datum]) -> DbResult<bool> { Ok(self.eval_3vl(row)? == Some(true)) }
}
impl CompiledPred {
    pub fn try_compile(expr: &Expr, scope: &RowScope) -> Option<Self> {
        let (col, lit) = (|e: &Expr| resolve_plain_col(e, scope), eval_const_lit);
        m! { expr =>
            Expr::Nested(i) => Self::try_compile(i, scope), Expr::Value(v) =>
                eval_value(&v.value).ok().map(|d| Self::ConstBool(d.as_bool())),
            Expr::IsNull(i) | Expr::IsNotNull(i) => col(i).map(|(col, _)| mk!(Self::ColIsNull => col, negated: matches!(expr, Expr::IsNotNull(_))))
                .or_else(|| CompiledExpr::try_compile(expr, scope).map(Self::Expr)),
            Expr::BinaryOp { left, op: op @ (BO::And | BO::Or), right } => {
                let (a, b) = (Box::new(Self::try_compile(left, scope)?), Box::new(Self::try_compile(right, scope)?));
                Some(iff!(matches!(op, BO::And) => Self::And(a, b) => Self::Or(a, b)))
            }, Expr::BinaryOp { left, op, right } if is_cmp_op(op) => {
                let mk = |(col, c), op, val| mk!(Self::ColCmpConst => col, op, val, collation: c); let fast = m! { (col(left), lit(right)) =>
                    (Some(c), Some(v)) => Some(mk(c, op.clone(), v)), (Some((left, lc)), None) => col(right).map(|(right, rc)| mk!(Self::ColCmpCol =>
                        left, op: op.clone(), right, collation: combine_collation(lc, rc))),
                    (None, _) => col(right).zip(lit(left)).map(|(c, v)| mk(c, flip_cmp_op(op), v)),
                }; fast.or_else(|| CompiledExpr::try_compile(expr, scope).map(Self::Expr))
            }, Expr::Between { expr: t, negated: n, low: l, high: h } => {
                let ((col, c), low, high) = (col(t)?, lit(l)?, lit(h)?); (!low.is_null() && !high.is_null())
                    .then(|| mk!(Self::ColBetween => col, low, high, negated: *n, collation: c))
            }, Expr::Like { negated, expr: t, pattern: p, escape_char: None, .. }
            | Expr::ILike { negated, expr: t, pattern: p, escape_char: None, .. } => {
                let ((col, c), D::String(ps)) = (col(t)?, lit(p)?) else { return None; };
                let ci = matches!(expr, Expr::ILike { .. }) || c.is_case_insensitive();
                let esc = if no_backslash_escapes() { None } else { Some('\\') };
                let pat = if matches!(c, Col::MysqlGeneralCi | Col::Utf8mb3GeneralCi) {
                    CompiledLikePat::compile_general_ci(&ps, esc)
                } else {
                    CompiledLikePat::compile(&ps, ci, esc)
                };
                Some(Self::ColLike { col, pat, negated: *negated })
            }, Expr::In { expr: t, target: InTarget::List(l), negated, .. } => {
                Self::try_compile_in_list(t, l, *negated, scope)
            }, _ => Self::try_compile_other(expr, scope),
        }
    }
    #[inline(never)]
    fn try_compile_in_list(t: &Expr, l: &[Expr], negated: bool, scope: &RowScope) -> Option<Self> {
        let (col, lit) = (|e: &Expr| resolve_plain_col(e, scope), eval_const_lit);
        if let Some((col, c)) = col(t) {
            let vs = l.iter().map(lit).collect::<Option<_>>()?;
            return Some(Self::ColInSet { col, set: CompiledInSet::new(vs), negated, collation: c });
        }
        let mut inner_t = t;
        while let Expr::Nested(n) = inner_t { inner_t = n; }
        if let Expr::Tuple(fs) = inner_t && !fs.is_empty()
            && let Some(rc) = fs.iter().map(|fe| col(fe).map(|(ci, c)| (ci, (c, Co::Column)))).collect::<Option<Vec<_>>>()
        {
            let w = rc.len();
            let mut rows = Vec::with_capacity(l.len());
            let mut ok = true;
            for item in l {
                if let Expr::Tuple(vs) = item && vs.len() == w
                    && let Some(row) = vs.iter().map(lit).collect::<Option<Vec<_>>>()
                {
                    rows.push(row);
                } else {
                    ok = false; break;
                }
            }
            if ok {
                let (cols, lhs_colls) = rc.into_iter().unzip();
                return Some(Self::TupleInSet(Box::new(TupleInPred { cols, lhs_colls, set: CompiledTupleInSet::new(rows, vec![DEF_COL; w]), negated })));
            }
        }
        if let Some(ce) = CompiledExpr::try_compile(t, scope)
            && let Some(vs) = l.iter().map(lit).collect::<Option<Vec<_>>>()
        {
            let c = expr_collation(t, scope);
            return Some(Self::ExprInSet(Box::new((ce, CompiledInSet::new(vs), negated, c))));
        }
        None
    }
    #[inline(never)]
    fn try_compile_other(expr: &Expr, scope: &RowScope) -> Option<Self> {
        let col = |e: &Expr| resolve_plain_col(e, scope);
        if let Some((t, set, neg)) = parse_in_set_call(expr) {
            if let Some((col, c)) = col(t) {
                let eff = comb_ci((c, Co::Column), (set.collation, set.coercibility)).0;
                return Some(Self::ColInSet { col, set, negated: neg, collation: eff });
            }
            if let Some(ce) = CompiledExpr::try_compile(t, scope) {
                let eff = comb_ci(expr_collation_info(t, scope), (set.collation, set.coercibility)).0;
                return Some(Self::ExprInSet(Box::new((ce, set, neg, eff))));
            }
        }
        if let Some((t, set, neg)) = parse_tuple_in_set_call(expr) {
            let mut inner_t = t;
            while let Expr::Nested(n) = inner_t { inner_t = n; }
            if let Expr::Tuple(fs) = inner_t && fs.len() == set.width
                && let Some(rc) = fs.iter().map(|fe| col(fe).map(|(ci, c)| (ci, (c, Co::Column)))).collect::<Option<Vec<_>>>()
            {
                let (cols, lhs_colls) = rc.into_iter().unzip();
                return Some(Self::TupleInSet(Box::new(TupleInPred { cols, lhs_colls, set, negated: neg })));
            }
        }
        CompiledExpr::try_compile(expr, scope).map(Self::Expr)
    }
    #[inline]
    pub fn eval_3vl(&self, row: &[Datum]) -> DbResult<Option<bool>> {
        let cmp = |l: Option<&D>, r: Option<&D>, op: &BO, c: Col| -> DbResult<Option<bool>> {
            m! { (l, r) => (Some(a), Some(b)) if a.is_null() || b.is_null() => Ok(None),
                (Some(a), Some(b)) if matches!(a, D::Jsonb(_)) || matches!(b, D::Jsonb(_)) =>
                    Ok(eval_binary_datum(a, op, b, c)?.as_bool()),
                (Some(a), Some(b)) => Ok(Some(cmp_ord(cmp_d(a, b, c), op))), _ => Ok(None),
            }
        }; let (g, nn) = (|i: usize| row.get(i), |i: usize| row.get(i).filter(|v| !v.is_null()));
        Ok(m! { self => Self::ConstBool(b) => *b,
            Self::And(a, b) => match a.eval_3vl(row)? {
                Some(false) => Some(false),
                Some(true) => b.eval_3vl(row)?,
                None => match b.eval_3vl(row)? { Some(false) => Some(false), _ => None },
            },
            Self::Or(a, b) => match a.eval_3vl(row)? {
                Some(true) => Some(true),
                Some(false) => b.eval_3vl(row)?,
                None => match b.eval_3vl(row)? { Some(true) => Some(true), _ => None },
            },
            Self::Expr(e) => e.eval_3vl(row)?,
            Self::ColIsNull { col, negated } => Some(nn(*col).is_none() ^ *negated),
            Self::ColCmpConst { col, op, val, collation: c } => cmp(g(*col), Some(val), op, *c)?,
            Self::ColCmpCol { left, op, right, collation: c } => cmp(g(*left), g(*right), op, *c)?,
            Self::ColBetween { col, low, high, negated: n, collation: c } => nn(*col).map(
                |v| (cmp_d(v, low, *c) != O::Less && cmp_d(v, high, *c) != O::Greater) ^ *n),
            Self::ColLike { col, pat, negated: n } => match nn(*col) {
                Some(v) => Some(v.as_str().map_or_else(|| pat.try_matches(&d_str(v)), |s| pat.try_matches(s))? ^ *n), None => None,
            }, Self::ColInSet { col, set, negated: n, collation: c } => set.eval(g(*col).unwrap_or(&D::Null), *n, *c).as_bool(),
            Self::ExprInSet(b) => b.1.eval(&b.0.eval(row)?, b.2, b.3).as_bool(),
            Self::TupleInSet(b) => b.set.eval_cols(row, &b.cols, &b.lhs_colls, b.negated).as_bool(),
        })
    }
    #[inline]
    pub fn eval(&self, row: &[Datum]) -> DbResult<bool> { Ok(self.eval_3vl(row)? == Some(true)) }
}
fns! {
    #[inline] pub fn is_agg_fn_name(s: &str) -> bool => matches!(
        s,
        "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG" | "JSON_OBJECTAGG"
            | "GROUP_CONCAT" | "ANY_VALUE" | "STDDEV" | "STD" | "STDDEV_POP" | "STDDEV_SAMP"
            | "VARIANCE" | "VAR_POP" | "VAR_SAMP" | "BIT_AND" | "BIT_OR" | "BIT_XOR"
    );
    #[inline] pub fn try_resolve_col(e: &Expr, s: &RowScope) -> Option<usize> => col_ref(e, false).and_then(|(t, c)| s.resolve(t, c).ok());
    fn expr_any_all(e: &Expr, mut p: impl FnMut(&Expr) -> bool) -> bool => visit_expressions(e,
        |s| iff!(p(s) => ControlFlow::Break(()) => ControlFlow::Continue(()))).is_break();
    pub fn has_explicit_collate(expr: &Expr) -> bool => expr_any_all(expr, |e| matches!(e, Expr::Collate { .. }));
    pub fn expr_has_subquery(expr: &Expr) -> bool => expr_any_all(expr, |e| matches!(e,
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::In { target: InTarget::Subquery(_), .. }
            | Expr::AnyOp { .. } | Expr::AllOp { .. }));
    pub fn expr_contains_agg(expr: &Expr) -> bool => expr_any_no_subquery(expr, &|e| matches!(e,
        Expr::Function(f) if f.over.is_none() && is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())));
    pub fn is_deterministic_expr(e: &Expr) -> bool => !expr_any_all(e, |sub| {
        const ND: &[&str] = &[
            "GET_LOCK", "RELEASE_LOCK", "IS_FREE_LOCK", "IS_USED_LOCK", "RELEASE_ALL_LOCKS",
            "UTC_TIMESTAMP", "NOW", "CURRENT_TIMESTAMP", "LOCALTIME",
            "LOCALTIMESTAMP", "CURDATE", "CURRENT_DATE", "UTC_DATE", "CURTIME", "CURRENT_TIME",
            "UTC_TIME", "SYSDATE", "UUID", "RAND", "RANDOM", "RANDOM_BYTES", "DATABASE", "SCHEMA",
            "CONNECTION_ID", "USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "ROW_COUNT",
            "LAST_INSERT_ID",
        ]; let Expr::Function(f) = sub else { return false; }; let u = object_name_last(&f.name).to_ascii_uppercase();
        ND.contains(&u.as_str()) || (u == "UNIX_TIMESTAMP" && fn_arg_exprs(&f.args).is_empty())
    });
}
macro_rules! walk_no_subq {
    ($e:expr, $go:ident, $arg:expr $(, $m:ident)?) => {
        match $e {
            Expr::Subquery(_) | Expr::Exists { .. } => {}
            Expr::Tuple(xs) => for x in xs { $go(x, $arg)?; },
            Expr::In { expr: i, target: InTarget::List(l), .. } => { $go(i, $arg)?; for x in l { $go(x, $arg)?; } }
            Expr::In { expr: i, .. } | Expr::Convert { expr: i, .. } | Expr::UnaryOp { expr: i, .. }
            | Expr::Nested(i) | Expr::Cast { expr: i, .. } | Expr::Collate { expr: i, .. }
            | Expr::IsNull(i) | Expr::IsNotNull(i) | Expr::IsTrue(i) | Expr::IsFalse(i)
            | Expr::IsNotTrue(i) | Expr::IsNotFalse(i) | Expr::IsUnknown(i) | Expr::IsNotUnknown(i)
            | Expr::Extract { expr: i, .. } | Expr::Interval(sqlparser::ast::Interval { value: i, .. })
            | Expr::Floor { expr: i, .. } | Expr::Ceil { expr: i, .. } => $go(i, $arg)?,
            Expr::Position { expr: a, r#in: b } => for x in [a, b] { $go(x, $arg)?; },
            Expr::AnyOp { left: a, right: b, .. } | Expr::AllOp { left: a, right: b, .. } => for x in [a, b] { $go(x, $arg)?; },
            Expr::Function(f) => {
                if let FunctionArguments::List(l) = &$($m)? f.args {
                    for a in &$($m)? l.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x))
                            | FunctionArg::Named { arg: FunctionArgExpr::Expr(x), .. } = a
                        { $go(x, $arg)?; }
                    }
                    for cl in &$($m)? l.clauses {
                        if let sqlparser::ast::FunctionArgumentClause::OrderBy(obs) = cl {
                            for o in obs { $go(&$($m)? o.expr, $arg)?; }
                        }
                    }
                }
                if let Some(x) = &$($m)? f.filter { $go(x, $arg)?; }
                if let Some(WindowType::WindowSpec(s)) = &$($m)? f.over {
                    for x in &$($m)? s.partition_by { $go(x, $arg)?; }
                    for o in &$($m)? s.order_by { $go(&$($m)? o.expr, $arg)?; }
                }
            }
            Expr::BinaryOp { left: a, right: b, .. } | Expr::RLike { expr: a, pattern: b, .. }
            | Expr::Like { expr: a, pattern: b, .. } | Expr::ILike { expr: a, pattern: b, .. } => for x in [a, b] { $go(x, $arg)?; },
            Expr::Substring { expr: i, substring_from: a, substring_for: b, .. } => for x in [i].into_iter().chain(a).chain(b) { $go(x, $arg)?; },
            Expr::Trim { expr: i, trim_what: w, .. } => for x in [i].into_iter().chain(w) { $go(x, $arg)?; },
            Expr::Between { expr: t, low: a, high: b, .. } => for x in [t, a, b] { $go(x, $arg)?; },
            Expr::Case { operand, conditions, else_result, .. } => {
                if let Some(o) = operand { $go(o, $arg)?; }
                for c in conditions { for x in [&$($m)? c.condition, &$($m)? c.result] { $go(x, $arg)?; } }
                if let Some(x) = else_result { $go(x, $arg)?; }
            }
            _ => {}
        }
    };
}
pub fn expr_any_no_subquery(expr: &Expr, pred: &impl Fn(&Expr) -> bool) -> bool {
    fn go(expr: &Expr, pred: &impl Fn(&Expr) -> bool) -> Result<(), ()> { ret_if!(pred(expr) => Err(())); walk_no_subq!(expr, go, pred); Ok(()) }
    go(expr, pred).is_err()
}
pub fn expr_visit_no_subquery_mut(expr: &mut Expr, f: &mut impl FnMut(&mut Expr) -> DbResult<bool>) -> DbResult<()> { ret_if!(!f(expr)? => Ok(())); walk_no_subq!(expr, expr_visit_no_subquery_mut, f, mut); Ok(()) }
fn cached_compile<T>(lock: &OnceLock<DashMap<String, Arc<T>>>, cap: usize, key: &str, build: impl FnOnce(&str) -> DbResult<T>) -> DbResult<Arc<T>> {
    ret_if!(key.len() > MAX_CACHE_KEY_BYTES => Ok(Arc::new(build(key)?))); let cache = lock.get_or_init(DashMap::new);
    ret_if!(let Some(hit) = cache.get(key) => Ok(hit.value().clone())); let arc = Arc::new(build(key)?); if cache.len() >= cap { cache.clear(); }
    cache.insert(key.to_owned(), arc.clone()); Ok(arc)
}
fns! {
    pub fn get_compiled_json_schema_str(s: &str) -> DbResult<Arc<CompiledSchema>> =>
        cached_compile(&JSON_SCHEMA_CACHE, 256, s, CompiledSchema::try_compile_str);
    pub fn get_compiled_json_schema(d: &Datum) -> DbResult<Arc<CompiledSchema>> => iff!(let D::String(s) = d => get_compiled_json_schema_str(s) => {
            let (jb, lim) = (as_jsonb(d)?, simpledb_common::json_schema::MAX_JSON_SCHEMA_BYTES);
            ret_if!(jb.as_bytes().len() > lim => Err(DbError::QueryLimitExceeded(format!("JSON schema size exceeds maximum ({lim} bytes)"))));
            Ok(Arc::new(CompiledSchema::try_compile(&jb.as_ref().as_ref().to_serde_value())?))
        });
    pub fn get_compiled_json_path(raw: &str) -> DbResult<Arc<JsonPath>> => cached_compile(&JSON_PATH_CACHE, 4_096, raw, JsonPath::parse);
    pub fn datum_to_jsonb(d: &Datum) -> DbResult<Jsonb> => Ok(as_jsonb(d)?.into_owned());
    pub fn datum_to_sql_json_value(d: &Datum) -> serde_json::Value => m! { d =>
        D::Decimal(x) => serde_json::from_str(&x.to_string()).unwrap_or_else(|_| d.to_http_json()),
        D::Jsonb(j) => j.as_ref().to_serde_value(), o => o.to_http_json(),
    };
    #[inline] pub fn validate_datum_against_schema(schema: &CompiledSchema, d: &Datum) -> DbResult<Result<(), SchemaValidationError>> => m! { d =>
        D::Jsonb(j) => Ok(schema.validate_jsonb(j.as_ref())),
        D::String(s) => Ok(schema.validate_value(&serde_json::from_str(s).map_err(|e| inv_json(format!("invalid JSON: {e}")))?)),
        o => Ok(schema.validate_value(&datum_to_sql_json_value(o))),
    };
    fn as_jsonb(d: &D) -> DbResult<Cow<'_, Jsonb>> => m! { d => D::Jsonb(j) => Ok(Cow::Borrowed(j)),
        D::String(s) => Ok(Cow::Owned(Jsonb::from_json_str(s)?)), o => Ok(Cow::Owned(Jsonb::from_serde_value(&datum_to_sql_json_value(o)))),
    };
    pub fn datum_to_jsonb_value(d: &Datum) -> Jsonb => m! { d => D::Jsonb(j) => j.clone(), D::Null => Jsonb::null(),
        o => Jsonb::from_serde_value(&datum_to_sql_json_value(o)),
    };
}
impl RowScope {
    fns! {
        fn from_iter(it: impl IntoIterator<Item = (Option<String>, String, Col)>) -> Self => Self {
            bindings: it.into_iter().enumerate().map(|(index, (table_alias, col_name, collation))|
                mk!(ColumnBinding => table_alias, col_name, index, collation)).collect(),
        };
        pub fn from_names(ta: Option<String>, names: &[String]) -> Self =>
            Self::from_iter(names.iter().map(|n| (ta.clone(), n.clone(), Col::Utf8mb4Bin)));
        pub fn from_names_with_collations(
            ta: Option<String>, cols: &[(String, Collation)],
        ) -> Self => Self::from_iter(cols.iter().map(|(n, c)| (ta.clone(), n.clone(), *c)));
        fn matches(b: &ColumnBinding, table: Option<&str>, col: &str) -> bool => {
            if let Some(t) = table {
                let bn = b.col_name.strip_prefix('\0').unwrap_or(&b.col_name);
                bn.eq_ignore_ascii_case(col) && b.table_alias.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(t))
            } else {
                !b.col_name.starts_with('\0') && b.col_name.eq_ignore_ascii_case(col)
            }
        };
        pub fn collation_of(&self, table: Option<&str>, col: &str) -> Option<Collation> =>
            self.bindings.iter().find(|b| Self::matches(b, table, col)).map(|b| b.collation);
        pub fn resolve(&self, table: Option<&str>, col: &str) -> DbResult<usize> => {
            let mut found = None; for b in &self.bindings {
                if Self::matches(b, table, col) { ret_if!(found.is_some() => Err(DbError::AmbiguousColumn(col.to_owned()))); found = Some(b.index); }
            }
            let nf = || table.map_or_else(|| col.to_owned(), |t| format!("{t}.{col}")); found.ok_or_else(|| DbError::ColumnNotFound(nf()))
        };
    }
}
fns! {
    #[inline] pub fn combine_collation(a: Collation, b: Collation) -> Collation =>
        iff!(a.is_case_insensitive() || (!b.is_case_insensitive() && a == Col::MysqlBin) => a => b);
    #[inline] pub fn combine_collation_info(
        a: (Collation, Coercibility), b: (Collation, Coercibility),
    ) -> (Collation, Coercibility) => m! { a.1.cmp(&b.1) => O::Less => a, O::Greater => b, O::Equal => (combine_collation(a.0, b.0), a.1) };
    #[inline] pub fn try_combine_collation_info(
        a: (Collation, Coercibility), b: (Collation, Coercibility),
    ) -> DbResult<(Collation, Coercibility)> => {
        if a.1 == Co::Explicit && b.1 == Co::Explicit && a.0 != b.0 {
            return Err(DbError::IllegalMixOfCollations(format!(
                "Illegal mix of collations ({},EXPLICIT) and ({},EXPLICIT)",
                a.0.sql_name(), b.0.sql_name()
            )));
        }
        Ok(combine_collation_info(a, b))
    };
    #[inline] pub(crate) fn try_pair_col(a: &Expr, b: &Expr, s: &RowScope) -> DbResult<Col> =>
        Ok(try_combine_collation_info(try_expr_collation_info(a, s)?, try_expr_collation_info(b, s)?)?.0);
    fn try_fold_ci(es: &[&Expr], s: &RowScope) -> DbResult<(Col, Co)> =>
        es.iter().try_fold(DEF_COL, |a, e| try_combine_collation_info(a, try_expr_collation_info(e, s)?));
    #[inline] pub fn normalize_datum_for_collation(d: &Datum, col: Collation) -> Datum => m! { d =>
            D::String(s) => crate::collations::normalize_str_for_collation(s, col),
            _ => d.clone(),
        };
    fn cmp_str_with_collation(a: &str, b: &str, col: Col) -> Ordering => crate::collations::cmp_str_for_collation(a, b, col);
    #[inline] pub fn cmp_datum_collation(a: &Datum, b: &Datum, col: Collation) -> Ordering => {
        if let Some(o) = simpledb_common::types::cmp_temporal_pair(a, b) { return o; }
        match (a, b) {
            (D::Date(_) | D::Timestamp(_) | D::Time(_), D::Bytes(bs)) => {
                if let Ok(s) = std::str::from_utf8(bs)
                    && let Some(o) = simpledb_common::types::cmp_temporal_pair(a, &D::String(s.to_owned()))
                {
                    return o;
                }
            }
            (D::Bytes(bs), D::Date(_) | D::Timestamp(_) | D::Time(_)) => {
                if let Ok(s) = std::str::from_utf8(bs)
                    && let Some(o) = simpledb_common::types::cmp_temporal_pair(&D::String(s.to_owned()), b)
                {
                    return o;
                }
            }
            _ => {}
        }
        m! { (a, b) =>
            (D::Enum(oa, la), D::Enum(ob, lb)) => m! { cmp_str_with_collation(la, lb, col) =>
                O::Equal => O::Equal, s if oa == ob => s, _ => oa.cmp(ob),
            }, (D::Bytes(a), D::String(b)) => a.as_ref().cmp(b.as_bytes()), (D::String(a), D::Bytes(b)) => a.as_bytes().cmp(b.as_ref()),
            _ => m! { (a.as_str(), b.as_str()) => (Some(a), Some(b)) => cmp_str_with_collation(a, b, col), _ => a.cmp_sql(b) },
        }
    };
    /// R6-Q6: Strict total order for `slice::sort_by` / `select_nth_unstable_by` and window ordering.
    /// Partitions heterogeneous `Datum` variants into disjoint canonical ranks so cross-variant
    /// comparisons (`String` vs `Bytes` vs `Enum` vs `Jsonb`) can never form 3-cycles.
    #[inline] pub fn cmp_datum_sort(a: &Datum, b: &Datum, col: Collation) -> Ordering => {
        #[inline]
        fn rank(d: &Datum) -> u8 {
            match d {
                D::Null => 0, D::Jsonb(j) if j.as_ref().tag() == 0 => 1, D::Bool(_) | D::Int64(_) | D::UInt64(_) | D::Float64(_) | D::Decimal(_)
                | D::WideDecimal(_) => 2, D::Jsonb(j) if matches!(j.as_ref().tag(), 1..=5 | 9) => 2, D::String(_) => 3, D::Enum(..) => 4,
                D::Jsonb(j) if j.as_ref().tag() == 6 => 5, D::Bytes(_) => 6, D::Date(_) => 7, D::Timestamp(_) => 8, D::Time(_) => 9, D::Jsonb(_) => 10,
            }
        }
        let (ra, rb) = (rank(a), rank(b)); if ra != rb { return ra.cmp(&rb); }
        m! { (a, b) => (D::String(x), D::String(y)) => cmp_str_with_collation(x, y, col),
            (D::Enum(oa, la), D::Enum(ob, lb)) => oa.cmp(ob).then_with(|| cmp_str_with_collation(la, lb, col)),
            (D::Bytes(x), D::Bytes(y)) => x.cmp(y), _ => a.cmp_sql(b),
        }
    };
    /// Single-datum variant of [`update_exact_col_flags`].
    #[inline] pub fn update_exact_datum_flag(mask: &mut u8, d: &Datum, c: Collation) -> bool => {
        match d {
            D::Bytes(_) => *mask |= 1, D::Enum(..) => *mask |= 2, D::Jsonb(_) => *mask |= 4,
            D::String(_) => *mask |= 8, D::Date(_) => *mask |= 16, D::Timestamp(_) => *mask |= 32, _ => {}
        }
        let m = *mask;
        ((m & 1) != 0 && (m & (2 | 4)) != 0)
            || ((m & (16 | 32)) != 0 && (m & 8) != 0)
            || (c.normalizes_keys() && (((m & 1) != 0 && (m & 8) != 0) || ((m & 4) != 0 && (m & (2 | 8)) != 0)))
    };
    /// R6-Q4 / R6-D1: Track per-column variant bitmask and return `true` only when a column
    /// genuinely contains cross-variant combinations whose SQL equality differs from `EqKey`.
    /// Homogeneous `Bytes` or `Jsonb` columns stay on the O(N) `EqKey` hash path.
    #[inline] pub fn update_exact_col_flags(row: &[Datum], cols: &[Collation], flags: &mut Vec<u8>) -> bool => {
        if flags.len() < row.len() { flags.resize(row.len(), 0); }
        let mut hit = false; for (i, d) in row.iter().enumerate() {
            let c = cols.get(i).copied().unwrap_or(Col::Utf8mb4Bin);
            if update_exact_datum_flag(&mut flags[i], d, c) { hit = true; }
        }
        hit
    };
    pub(crate) fn mysql_locate(args: &[D], ci: bool) -> DbResult<D> => mysql::locate(args, ci);
    #[inline] pub fn expr_collation(expr: &Expr, scope: &RowScope) -> Collation => expr_ci(expr, scope).0;
    pub fn bind_params_in_expr(e: &mut Expr, p: &[Datum], cur: &mut usize) -> DbResult<()> => bind_params(e, p, cur);
    pub fn object_name_part(p: &ONP) -> String => match p {
        ONP::Identifier(id) => id.value.clone(),
        other => other.to_string().trim_matches('`').trim_matches('"').into(),
    };
    pub fn object_name_last(name: &ObjectName) -> String => name.0.last()
        .map_or_else(String::new, object_name_part);
    pub fn ident_name(ident: &Ident) -> String => ident.value.clone();
    pub fn fn_arg_exprs(args: &FunctionArguments) -> Vec<&Expr> => {
        let FunctionArguments::List(l) = args else { return Vec::new(); }; l.args.iter().filter_map(|a| m! { a =>
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
            | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } => Some(e), _ => None,
        }).collect()
    };
    pub fn eval_predicate(expr: &Expr, row: &[Datum], scope: &RowScope) -> DbResult<bool> => Ok(eval_expr(expr, row, scope)?.as_bool() == Some(true));
    fn cmp_ord(o: Ordering, op: &BO) -> bool => matches!((op, o),
        (BO::Eq, O::Equal) | (BO::NotEq, O::Less | O::Greater) | (BO::Lt, O::Less)
        | (BO::LtEq, O::Less | O::Equal) | (BO::Gt, O::Greater)
        | (BO::GtEq, O::Greater | O::Equal));
    fn flip_cmp_op(op: &BO) -> BO => m! { op => BO::Lt => BO::Gt, BO::LtEq => BO::GtEq, BO::Gt => BO::Lt, BO::GtEq => BO::LtEq, o => o.clone() };
    fn logic_3vl(is_or: bool, l: Option<bool>, r: Option<bool>) -> D =>
        iff!(l == Some(is_or) || r == Some(is_or) => D::Bool(is_or) => iff!(l == Some(!is_or) && r == Some(!is_or) => D::Bool(!is_or) => D::Null));
}
pub fn try_expr_collation_info(expr: &Expr, scope: &RowScope) -> DbResult<(Collation, Coercibility)> {
    const PASS: &[&str] = &[
        "COALESCE", "IFNULL", "IF", "NULLIF", "LOWER", "UPPER", "LCASE", "UCASE",
        "TRIM", "SUBSTRING", "SUBSTR", "MID", "MIN", "MAX", "GREATEST", "LEAST", "CONCAT", "CONCAT_WS",
    ];
    let exp = |c: &ObjectName| -> DbResult<(Col, Co)> { Ok((Col::try_from_name(&c.to_string())?, Co::Explicit)) };
    Ok(m! { expr =>
        Expr::BinaryOp { op: BO::LongArrow, right, .. } =>
            iff!(let Expr::Collate { collation, .. } = right.as_ref() => exp(collation)? => (Col::Utf8mb4Bin, Co::Column)),
        Expr::Cast { data_type: SDT::Binary(_) | SDT::Varbinary(_), .. } => (Col::Binary, Co::Column),
        Expr::Convert { charset: Some(c), .. } => (Col::default_for_charset(&object_name_last(c))?, Co::Column),
        Expr::Prefixed { prefix, .. } => {
            let cs = prefix.value.trim_start_matches('_');
            (Col::default_for_charset(cs)?, Co::Default)
        },
        Expr::Value(v)
            if matches!(v.value, Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)) => (Col::MysqlGeneralCi, Co::Default),
        Expr::Value(v) if matches!(v.value, Value::HexStringLiteral(_)) => (Col::Binary, Co::Default),
        Expr::Collate { collation, .. } => exp(collation)?,
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => col_ref(expr, true)
            .and_then(|(t, c)| scope.collation_of(t, c)).map_or(DEF_COL, |c| (c, Co::Column)),
        Expr::Nested(i) | Expr::Trim { expr: i, .. } | Expr::Substring { expr: i, .. } => try_expr_collation_info(i, scope)?,
        Expr::Function(f) => {
            let (u, args) = (object_name_last(&f.name).to_ascii_uppercase(), fn_arg_exprs(&f.args));
            ret_if!(u == "JSON_UNQUOTE" => Ok((Col::Utf8mb4Bin, Co::Column)));
            if u == "__SMDB_COL_CI" {
                let s = args.get(1).copied().and_then(|e| m! { e =>
                    Expr::Value(v) => iff!(let Value::SingleQuotedString(s) = &v.value => Some(s.as_str()) => None), _ => None });
                return Ok((s.map_or(Col::Utf8mb4GeneralCi, Col::from_name), Co::Column));
            }
            ret_if!(!PASS.contains(&u.as_str()) => Ok(DEF_COL));
            try_fold_ci(iff!(u == "IF" && args.len() >= 3 => &args[1..3] => &args[..]), scope)?
        },
        Expr::Case { conditions, else_result, .. } => {
            let init = else_result.as_deref().map_or(Ok(DEF_COL), |e| try_expr_collation_info(e, scope))?;
            conditions.iter().try_fold(init, |a, cw| try_combine_collation_info(a, try_expr_collation_info(&cw.result, scope)?))?
        },
        _ => DEF_COL,
    })
}
pub fn expr_collation_info(expr: &Expr, scope: &RowScope) -> (Collation, Coercibility) {
    try_expr_collation_info(expr, scope).unwrap_or(DEF_COL)
}
pub fn bind_params<T: VisitMut>(t: &mut T, params: &[Datum], cur: &mut usize) -> DbResult<()> {
    let mut bound_bytes = 0usize; let res = visit_expressions_mut(t, |e| {
        if let Expr::Value(vw) = e && let Value::Placeholder(p) = &vw.value
        {
            let idx = if p != "?" && let Some(n) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok())
            { let m = || sem(format!("invalid query parameter placeholder '{p}'")); ret_if!(n == 0 => ControlFlow::Break(m())); n - 1 } else { *cur += 1; *cur - 1 };
            let m = || { sem(format!("missing query parameter at placeholder index {idx}")) };
            ret_if!(idx >= params.len() => ControlFlow::Break(m())); bound_bytes = bound_bytes.saturating_add(datum_ast_bytes(&params[idx]));
            if bound_bytes > MAX_BOUND_AST_BYTES {
                return ControlFlow::Break(DbError::QueryLimitExceeded(format!(
                    "bound parameter AST size exceeds limit ({MAX_BOUND_AST_BYTES} bytes)"
                )));
            }
            *e = datum_to_ast_expr(&params[idx]);
        }
        ControlFlow::Continue(())
    }); iff!(let ControlFlow::Break(err) = res => Err(err) => Ok(()))
}
pub fn datum_to_ast_expr(d: &Datum) -> Expr {
    let cast = |s: String, dt: SDT| {
        mk!(Expr::Cast => kind: CastKind::Cast, expr: Box::new(val_e(Value::SingleQuotedString(s))), data_type: dt, format: None)
    }; m! { d =>
        D::Null => val_e(Value::Null), D::Bool(b) => val_e(Value::Boolean(*b)), D::Int64(i64::MIN) => cast(i64::MIN.to_string(), SDT::BigInt(None)),
        D::Int64(i) => {
            let lit = val_e(Value::Number(i.unsigned_abs().to_string(), false));
            iff!(*i < 0 => mk!(Expr::UnaryOp => op: UO::Minus, expr: Box::new(lit)) => lit)
        }, D::Float64(f) => cast(f.to_string(), SDT::Double(ENI::None)),
        D::UInt64(u) => cast(u.to_string(), SDT::BigIntUnsigned(None)), D::Enum(_, v) | D::String(v) => val_e(Value::SingleQuotedString(v.clone())),
        D::WideDecimal(d) => val_e(Value::Number(d.to_plain_string(), false)), D::Decimal(d) =>
            cast(d.to_string(), SDT::Decimal(ENI::PrecisionAndScale(29, d.scale() as i64))),
        D::Bytes(b) => val_e(Value::HexStringLiteral(hex::encode(b))), D::Date(_) => cast(d_str(d), SDT::Date),
        D::Timestamp(_) => cast(d_str(d), SDT::Timestamp(None, TimezoneInfo::None)),
        D::Time(_) => cast(d_str(d), SDT::Time(Some(6), TimezoneInfo::None)),
        D::Jsonb(j) => make_fn_expr("__smdb_jsonb", vec![val_e(Value::HexStringLiteral(hex::encode(j.as_bytes())))]),
    }
}
fn parse_decimal_info(i: &ENI, dt: &SqlDataType) -> DbResult<DataType> {
    let dec = |precision, scale| mk!(DT::Decimal => precision, scale);
    Ok(m! { i =>
        ENI::None => dec(10, 0),
        ENI::Precision(p) if (1..=65).contains(p) => dec(*p as u8, 0),
        ENI::PrecisionAndScale(p, s) if (1..=65).contains(p) && (0..=30).contains(s) && (*s as u64) <= *p => dec(*p as u8, *s as u8),
        _ => return Err(sem(format!("invalid DECIMAL precision/scale: {dt}"))),
    })
}
fn is_unsigned_float_or_dec(dt: &SqlDataType) -> bool {
    match dt {
        SDT::FloatUnsigned(_) | SDT::RealUnsigned | SDT::DoubleUnsigned(_)
        | SDT::DoublePrecisionUnsigned | SDT::DecimalUnsigned(_) | SDT::DecUnsigned(_) => true,
        SDT::Zerofill(inner) => matches!(
            inner.as_ref(),
            SDT::Float(_) | SDT::Real | SDT::FloatUnsigned(_) | SDT::RealUnsigned
                | SDT::Double(_) | SDT::DoublePrecision | SDT::Float64 | SDT::DoubleUnsigned(_)
                | SDT::DoublePrecisionUnsigned | SDT::Decimal(_) | SDT::Numeric(_) | SDT::Dec(_)
                | SDT::DecimalUnsigned(_) | SDT::DecUnsigned(_)
        ),
        _ => false,
    }
}
pub fn sql_type_to_data_type(dt: &SqlDataType) -> DbResult<DataType> {
    Ok(m! { dt =>
        SDT::Boolean | SDT::Bool => DT::Boolean,
        SDT::TinyInt(_) => DT::TinyInt,
        SDT::SmallInt(_) | SDT::Int2(_) => DT::SmallInt,
        SDT::MediumInt(_) => DT::MediumInt,
        SDT::Int(_) | SDT::Integer(_) | SDT::Int4(_) => DT::Int,
        SDT::BigInt(_) | SDT::Int8(_) | SDT::Int64 => DT::BigInt,
        SDT::TinyIntUnsigned(_) | SDT::UTinyInt => DT::UnsignedTinyInt,
        SDT::SmallIntUnsigned(_) | SDT::Int2Unsigned(_) | SDT::USmallInt => DT::UnsignedSmallInt,
        SDT::MediumIntUnsigned(_) => DT::UnsignedMediumInt,
        SDT::IntUnsigned(_) | SDT::IntegerUnsigned(_) | SDT::Int4Unsigned(_) => DT::UnsignedInt,
        SDT::BigIntUnsigned(_) | SDT::Int8Unsigned(_) | SDT::Unsigned | SDT::UnsignedInteger => DT::UnsignedBigInt,
        SDT::Zerofill(inner) => match inner.as_ref() {
            SDT::TinyInt(_) | SDT::TinyIntUnsigned(_) | SDT::UTinyInt => DT::UnsignedTinyInt,
            SDT::SmallInt(_) | SDT::Int2(_) | SDT::SmallIntUnsigned(_) | SDT::Int2Unsigned(_) | SDT::USmallInt => DT::UnsignedSmallInt,
            SDT::MediumInt(_) | SDT::MediumIntUnsigned(_) => DT::UnsignedMediumInt,
            SDT::Int(_) | SDT::Integer(_) | SDT::Int4(_) | SDT::IntUnsigned(_) | SDT::IntegerUnsigned(_) | SDT::Int4Unsigned(_) => DT::UnsignedInt,
            SDT::BigInt(_) | SDT::Int8(_) | SDT::Int64 | SDT::BigIntUnsigned(_) | SDT::Int8Unsigned(_) => DT::UnsignedBigInt,
            other => sql_type_to_data_type(other)?,
        },
        SDT::Date => DT::Date,
        SDT::JSON | SDT::JSONB => DT::Json,
        SDT::Float(_) | SDT::Real | SDT::FloatUnsigned(_) | SDT::RealUnsigned => DT::Float,
        SDT::Double(_) | SDT::DoublePrecision | SDT::Float64 | SDT::DoubleUnsigned(_) | SDT::DoublePrecisionUnsigned => DT::Double,
        SDT::Datetime(None) => DT::DateTime,
        SDT::Timestamp(None, _) => DT::Timestamp,
        SDT::Text | SDT::TinyText | SDT::MediumText | SDT::LongText | SDT::String(_) => DT::Text,
        SDT::Blob(_) | SDT::TinyBlob | SDT::MediumBlob | SDT::LongBlob | SDT::Bytea => DT::Blob,
        SDT::Binary(opt_n) => {
            let n = opt_n.unwrap_or(1);
            ret_if!(n > 255 => Err(sem(format!("BINARY length out of range (max 255): {n}"))));
            DT::Binary(n as u32)
        },
        SDT::Varbinary(opt_len) => match opt_len {
            Some(BinaryLength::IntegerLength { length }) => {
                let n32 = u32::try_from(*length).map_err(|_| sem(format!("VARBINARY length out of range: {length}")))?;
                DT::Varbinary(n32)
            }
            None | Some(BinaryLength::Max) => DT::Blob,
        },
        SDT::Enum(vals, None) => {
            let m: Vec<_> = vals.iter().map(|v| iff!(let EM::Name(s) = v => Ok(s.trim_end_matches(' ').into()) => Err(sem("invalid ENUM member"))))
                .collect::<DbResult<_>>()?;
            ret_if!(m.is_empty() || m.len() > u16::MAX as usize => Err(sem("ENUM must have 1 to 65535 members"))); DT::Enum(m)
        },
        SDT::Decimal(i) | SDT::Numeric(i) | SDT::Dec(i) | SDT::DecimalUnsigned(i) | SDT::DecUnsigned(i) => {
            parse_decimal_info(i, dt)?
        },
        SDT::Char(None) | SDT::Character(None) => DT::Varchar(Some(1)),
        SDT::Varchar(l) | SDT::Char(l) | SDT::Character(l) | SDT::CharacterVarying(l) | SDT::CharVarying(l) =>
            DT::Varchar(l.and_then(|c| iff!(let CL::IntegerLength { length, .. } = c => Some(length as u32) => None))),
        SDT::Timestamp(Some(p), _) | SDT::Datetime(Some(p)) => {
            let p = u8::try_from(*p).ok().filter(|&v| v <= 6).ok_or_else(|| sem("timestamp precision must be 0..6"))?;
            iff!(matches!(dt, SDT::Datetime(_)) => DT::DateTimeFsp(p) => DT::TimestampFsp(p))
        },
        SDT::Time(None, _) => DT::Time,
        SDT::Time(Some(p), _) => {
            let p = u8::try_from(*p).ok().filter(|&v| v <= 6).ok_or_else(|| sem("TIME precision must be 0..6"))?;
            DT::TimeFsp(p)
        },
        SDT::Bit(m) | SDT::BitVarying(m) => {
            let b = m.unwrap_or(1);
            ret_if!(!(1..=64).contains(&b) => Err(sem(format!("BIT length must be 1..64, got {b}"))));
            DT::Bit(b as u8)
        },
        SDT::Custom(name, mods) => m! { object_name_last(name).to_ascii_uppercase().as_str() =>
            "SIGNED" => DT::BigInt, "UNSIGNED" => DT::UnsignedBigInt, "JSON" | "JSONB" => DT::Json,
            "YEAR" => DT::Year,
            "FIXED" => match mods.as_slice() {
                [] => DT::Decimal { precision: 10, scale: 0 },
                [p] => {
                    let pv: u64 = p.to_string().trim().parse().map_err(|_| sem(format!("invalid FIXED precision: {dt}")))?;
                    parse_decimal_info(&ENI::Precision(pv), dt)?
                }
                [p, s] => {
                    let pv: u64 = p.to_string().trim().parse().map_err(|_| sem(format!("invalid FIXED precision: {dt}")))?;
                    let sv: i64 = s.to_string().trim().parse().map_err(|_| sem(format!("invalid FIXED scale: {dt}")))?;
                    parse_decimal_info(&ENI::PrecisionAndScale(pv, sv), dt)?
                }
                _ => return Err(sem(format!("invalid FIXED precision/scale: {dt}"))),
            },
            "TINYTEXT" | "MEDIUMTEXT" | "LONGTEXT" => DT::Text, "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" => DT::Blob,
            _ => return Err(unsup(format!("unsupported SQL data type: {dt}"))),
        },
        other => m! { other.to_string().to_ascii_uppercase() =>
            s if s.starts_with("YEAR") => DT::Year,
            s if s.starts_with("UNSIGNED") => DT::UnsignedBigInt, s if s.starts_with("SIGNED") => DT::BigInt,
            s if s.starts_with("CHAR") => DT::Varchar(None), _ => return Err(unsup(format!("unsupported SQL data type: {other}"))),
        },
    })
}
fn eval_cast(v: Datum, data_type: &SqlDataType) -> DbResult<Datum> {
    ret_if!(v.is_null());
    match data_type {
        // MySQL CAST(x AS CHAR) without length is unbounded; CAST(x AS CHAR(N)) truncates to N chars.
        SDT::Char(None) | SDT::Character(None) => return v.cast_to(&DT::Varchar(None)),
        SDT::Char(Some(CL::IntegerLength { length, .. }))
        | SDT::Character(Some(CL::IntegerLength { length, .. }))
        | SDT::Varchar(Some(CL::IntegerLength { length, .. }))
        | SDT::CharacterVarying(Some(CL::IntegerLength { length, .. }))
        | SDT::CharVarying(Some(CL::IntegerLength { length, .. })) => {
            let D::String(s) = v.cast_to(&DT::Varchar(None))? else { unreachable!() };
            let lim = *length as usize;
            if s.chars().count() > lim {
                crate::session::push_warning(SqlWarning::warning(1292, format!("Truncated incorrect CHAR({lim}) value")));
                return Ok(D::String(s.chars().take(lim).collect()));
            }
            return Ok(D::String(s));
        }
        // `BINARY expr` parses as `CAST(expr AS BINARY)` without length -> unbounded bytes.
        SDT::Binary(None) => return v.cast_to(&DT::Blob),
        SDT::Binary(Some(n)) => {
            let lim = usize::try_from(*n).unwrap_or(usize::MAX);
            chk_str_len(lim, "CAST")?;
            let D::Bytes(b) = v.cast_to(&DT::Blob)? else { unreachable!() };
            let mut out = if b.len() > lim {
                crate::session::push_warning(SqlWarning::warning(1292, format!("Truncated incorrect BINARY({lim}) value")));
                b[..lim].to_vec()
            } else {
                b.to_vec()
            };
            out.resize(lim, 0u8);
            return Ok(D::Bytes(out.into()));
        }
        SDT::Varbinary(Some(BinaryLength::IntegerLength { length })) => {
            let lim = *length as usize;
            let D::Bytes(b) = v.cast_to(&DT::Blob)? else { unreachable!() };
            if b.len() > lim {
                crate::session::push_warning(SqlWarning::warning(1292, format!("Truncated incorrect VARBINARY({lim}) value")));
                return Ok(D::Bytes(b.slice(..lim)));
            }
            return Ok(D::Bytes(b));
        }
        SDT::Varbinary(None | Some(BinaryLength::Max)) => return v.cast_to(&DT::Blob),
        SDT::Timestamp(..) => {
            let dt = sql_type_to_data_type(data_type)?;
            let trunc = crate::session::has_sql_mode("TIME_TRUNCATE_FRACTIONAL");
            if let D::String(ref s) = v {
                let tz = crate::session::time_zone();
                let casted = v.cast_to_with_options(&dt, trunc)?;
                if tz != TimeZoneSpec::Utc
                    && !crate::row_io::str_has_explicit_tz_offset(s)
                    && let D::Timestamp(local_us) = casted
                {
                    return Ok(D::Timestamp(tz.local_to_utc_micros(local_us)));
                }
                return Ok(casted);
            }
            return v.cast_to_with_options(&dt, trunc);
        }
        _ => {}
    }
    let out = v.cast_to(&sql_type_to_data_type(data_type)?)?;
    if is_unsigned_float_or_dec(data_type) {
        let neg = match &out {
            D::Float64(f) => *f < 0.0,
            D::Decimal(d) => d.is_sign_negative(),
            D::WideDecimal(w) => w.sign() == bigdecimal::num_bigint::Sign::Minus,
            _ => false,
        };
        if neg {
            return Err(oor(format!("unsigned value out of range for {data_type}")));
        }
    }
    Ok(out)
}
fn eval_neg(v: Datum) -> DbResult<Datum> {
    ret_if!(v.is_null()); let ov = |s| oor(format!("{s} negation overflow")); m! { v =>
        D::Int64(x) => x.checked_neg().map(D::Int64).ok_or_else(|| ov("integer")),
        D::WideDecimal(d) => Ok(D::WideDecimal(Box::new(-(*d)))), D::Float64(f) => Ok(D::Float64(-f)),
        D::UInt64(u) => Ok(D::Decimal(-Decimal::from(u))),
        D::Decimal(d) => d.checked_mul(Decimal::NEGATIVE_ONE).map(D::Decimal).ok_or_else(|| ov("decimal")),
        v => Err(typ(format!("cannot negate {v:?}"))),
    }
}
pub fn eval_expr(mut expr: &Expr, row: &[Datum], scope: &RowScope) -> DbResult<Datum> {
    let _g = EvalDepthGuard::enter()?;
    while let Expr::Nested(i) | Expr::Collate { expr: i, .. } = expr {
        if let Expr::Collate { collation, .. } = expr {
            let _ = Col::try_from_name(&collation.to_string())?;
        }
        expr = i;
    }
    if let Expr::UnaryOp { op, expr: i } = expr {
        let mut ops = vec![op];
        let mut cur: &Expr = i;
        loop {
            match cur {
                Expr::Nested(inner) => cur = inner,
                Expr::Collate { expr: inner, collation } => {
                    let _ = Col::try_from_name(&collation.to_string())?;
                    cur = inner;
                }
                Expr::UnaryOp { op: next_op, expr: inner } => {
                    ops.push(next_op);
                    cur = inner;
                }
                _ => break,
            }
        }
        let mut v = eval_expr(cur, row, scope)?;
        while let Some(uop) = ops.pop() {
            ret_if!(v.is_null());
            v = m! { (uop, v) =>
                (UO::Not | UO::BangNot, v) => D::Bool(!v.as_bool().unwrap_or(false)),
                (UO::Plus, v) => v,
                (UO::Minus, v) => eval_neg(v)?,
                (UO::BitwiseNot, v) => D::UInt64(!as_bit_u64(&v, "bitwise ~ expects integer")?),
                _ => return Err(unsup(format!("unary operator {uop}"))),
            };
        }
        return Ok(v);
    }
    let ev = |e: &Expr| eval_expr(e, row, scope); m! { expr => Expr::Value(vw) => eval_value(&vw.value),
        Expr::TypedString(ts) => eval_value(&ts.value.value)?.cast_to(&sql_type_to_data_type(&ts.data_type)?),
        Expr::Prefixed { prefix, value } => {
            let Expr::Value(v) = value.as_ref() else { return Err(unsup("expected a character set literal")); };
            let cs = prefix.value.to_ascii_lowercase();
            let bytes = m! { eval_value(&v.value)? => D::Bytes(b) => b, D::String(s) => s.into(), _ => return Err(typ("expected a string literal")) };
            ret_if!(cs == "_binary" => Ok(D::Bytes(bytes)));
            let cs_bare = cs.trim_start_matches('_');
            let _ = Col::default_for_charset(cs_bare)?;
            let err = |e| typ(format!("invalid {cs} literal: {e}")); let s = std::str::from_utf8(&bytes).map_err(err)?;
            let bad = (cs == "_ascii" && !s.is_ascii())
                || (matches!(cs.as_str(), "_utf8" | "_utf8mb3") && s.chars().any(|c| c > '\u{ffff}'));
            ret_if!(bad => Err(typ(format!("invalid {cs} literal"))));
            Ok(D::String(if cs == "_gbk" { crate::collations::gbk_text(s) } else { s.into() }))
        }, Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            if let Expr::Identifier(i) = expr
                && i.quote_style.is_none()
                && i.value.starts_with('@')
                && !i.value.starts_with("@@")
            {
                return Ok(crate::session::get_user_var(&i.value[1..]).unwrap_or(D::Null));
            }
            let sys_cs_name: Option<&str> = match expr {
                Expr::Identifier(i) if i.quote_style.is_none() => i.value.strip_prefix("@@"),
                Expr::CompoundIdentifier(v) => match v.as_slice() {
                    [p, n]
                        if p.quote_style.is_none()
                            && (p.value.eq_ignore_ascii_case("@@session")
                                || p.value.eq_ignore_ascii_case("@@local")) =>
                    {
                        Some(n.value.as_str())
                    }
                    _ => None,
                },
                _ => None,
            };
            if let Some(cs_var) = sys_cs_name {
                if cs_var.eq_ignore_ascii_case("character_set_client") {
                    return Ok(D::String(crate::session::character_set_client()));
                }
                if cs_var.eq_ignore_ascii_case("character_set_connection") {
                    return Ok(D::String(crate::session::character_set_connection()));
                }
                if cs_var.eq_ignore_ascii_case("character_set_results") {
                    let r = crate::session::character_set_results();
                    return Ok(if r.is_empty() { D::Null } else { D::String(r) });
                }
                if cs_var.eq_ignore_ascii_case("collation_connection") {
                    return Ok(D::String(crate::session::collation_connection().sql_name().into()));
                }
            }
            let (t, c) = col_ref(expr, true).ok_or_else(|| sem("empty compound identifier"))?;
            Ok(row.get(scope.resolve(t, c)?).cloned().unwrap_or(D::Null))
        }, Expr::Nested(_) | Expr::Collate { .. } | Expr::UnaryOp { .. } => unreachable!(),
        Expr::BinaryOp { left, op, right } => eval_binary_op(left, op, right, row, scope),
        Expr::IsNull(e) | Expr::IsNotNull(e) => Ok(D::Bool(ev(e)?.is_null() ^ matches!(expr, Expr::IsNotNull(_)))),
        Expr::IsTrue(e) | Expr::IsFalse(e) => Ok(D::Bool(ev(e)?.as_bool() == Some(matches!(expr, Expr::IsTrue(_))))),
        Expr::IsNotTrue(e) => Ok(D::Bool(ev(e)?.as_bool() != Some(true))),
        Expr::IsNotFalse(e) => Ok(D::Bool(ev(e)?.as_bool() != Some(false))),
        Expr::IsUnknown(e) => Ok(D::Bool(ev(e)?.as_bool().is_none())),
        Expr::IsNotUnknown(e) => Ok(D::Bool(ev(e)?.as_bool().is_some())),
        Expr::Position { expr: sub, r#in: hay } => {
            let col = try_pair_col(sub, hay, scope)?;
            let (sv, hv) = (ev(sub)?, ev(hay)?);
            mysql::locate(&[sv, hv], col.is_case_insensitive())
        },
        Expr::Extract { field, expr: i, .. } => crate::mysql_funcs::eval_extract(field, &ev(i)?),
        Expr::In { expr: t, target: InTarget::List(ls), negated: neg, .. } => {
            if let Expr::Tuple(f) = t.as_ref() {
                for item in ls {
                    if let Expr::Tuple(vals) = item && vals.len() == f.len() {
                        for (fe, e) in f.iter().zip(vals) {
                            let _ = try_pair_col(fe, e, scope)?;
                        }
                    }
                }
                return mysql::tuple_in(f, ls, *neg, (row, scope));
            }
            ret_if!(ls.is_empty() => Ok(D::Bool(*neg)));
            let tv = ev(t)?; ret_if!(tv.is_null()); let (tc, mut has_null) = (try_expr_collation_info(t, scope)?, false); for item in ls {
                let col = try_combine_collation_info(tc, try_expr_collation_info(item, scope)?)?.0;
                let iv = ev(item)?; let eq = !iv.is_null() && cmp_d(&tv, &iv, col) == O::Equal;
                ret_if!(eq => Ok(D::Bool(!*neg))); has_null |= iv.is_null();
            }
            Ok(iff!(has_null => D::Null => D::Bool(*neg)))
        }, Expr::In { .. } => Err(unsup("unmaterialized IN target")), Expr::Between { expr: t, negated, low: l, high: h } => {
            let c = try_fold_ci(&[&**t, &**l, &**h], scope)?.0;
            let (tv, lv, hv) = (ev(t)?, ev(l)?, ev(h)?);
            let ge = (!tv.is_null() && !lv.is_null()).then(|| cmp_d(&tv, &lv, c) != O::Less);
            let le = (!tv.is_null() && !hv.is_null()).then(|| cmp_d(&tv, &hv, c) != O::Greater); Ok(m! { (ge, le) =>
                (Some(false), _) | (_, Some(false)) => D::Bool(*negated), (Some(true), Some(true)) => D::Bool(!*negated), _ => D::Null,
            })
        }, Expr::Like { negated, expr: t, pattern: p, escape_char, .. }
        | Expr::ILike { negated, expr: t, pattern: p, escape_char, .. } => {
            let col = try_pair_col(t, p, scope)?; let ci = matches!(expr, Expr::ILike { .. }) || col.is_case_insensitive();
            let esc = m! { escape_char => None => if no_backslash_escapes() { None } else { Some('\\') }, Some(ee) => {
                let ed = ev(ee)?; ret_if!(ed.is_null());
                let mut cs: Vec<char> = d_str(&ed).chars().collect(); ret_if!(cs.len() > 1 => Err(syn("ESCAPE argument must be a single character")));
                cs.pop()
            }}; let (tv, pv) = (ev(t)?, ev(p)?); ret_if!(tv.is_null() || pv.is_null()); let (ts, ps) = (d_str(&tv), d_str(&pv));
            // PERF-26: fast zero-alloc ASCII path for MysqlGeneralCi.
            let hit = iff!(matches!(col, Col::MysqlGeneralCi | Col::Utf8mb3GeneralCi) && !(ts.is_ascii() && ps.is_ascii()) => {
                let gw = crate::collations::general_weight; let txt: Vec<char> = ts.chars().map(gw).collect();
                let pat = compile_like(ps.chars(), ('_', '%', esc), |o, c| o.push(LP::Lit(gw(c)))); like_loop_checked(&txt, &pat, |a, b| a == b)?
            } => sql_like_match_escape_checked(&ts, &ps, ci, esc)?); Ok(D::Bool(hit ^ *negated))
        }, Expr::Convert { expr, data_type, charset, .. } => {
            if let Some(cs) = charset {
                let _ = Col::default_for_charset(&object_name_last(cs))?;
            }
            let v = ev(expr)?;
            if let Some(dt) = data_type {
                eval_cast(v, dt)
            } else if let Some(cs) = charset {
                ret_if!(v.is_null());
                let cs_name = object_name_last(cs);
                let col = Col::default_for_charset(&cs_name)?;
                Ok(match col.charset() {
                    "binary" => v.cast_to(&DT::Blob)?,
                    "gbk" => D::String(crate::collations::gbk_text(&d_str(&v))),
                    "ascii" => D::String(d_str(&v).chars().map(|c| if c.is_ascii() { c } else { '?' }).collect()),
                    "latin1" => D::String(d_str(&v).chars().map(|c| if (c as u32) <= 0xFF { c } else { '?' }).collect()),
                    "utf8mb4" | "utf8mb3" => {
                        let s = match v {
                            D::Bytes(b) => String::from_utf8_lossy(&b).into_owned(),
                            other => d_str(&other),
                        };
                        if cs_name.eq_ignore_ascii_case("utf8") || cs_name.eq_ignore_ascii_case("utf8mb3") {
                            D::String(s.chars().map(|c| if c <= '\u{FFFF}' { c } else { '?' }).collect())
                        } else {
                            D::String(s)
                        }
                    }
                    _ => D::String(d_str(&v)),
                })
            } else {
                Ok(v)
            }
        }, Expr::RLike { negated, expr: e, pattern: p, .. } => {
            let ci = try_pair_col(e, p, scope)?.is_case_insensitive();
            let (Some(v), Some(pat)) = (ev(e)?.to_string_lossy(), ev(p)?.to_string_lossy()) else { return Ok(D::Null); };
            Ok(D::Bool(mysql::compiled_regex(pat, ci)?.is_match(&v) ^ *negated))
        }, Expr::Cast { expr: i, data_type, .. } => eval_cast(ev(i)?, data_type),
        Expr::Case { operand, conditions, else_result, .. } => {
            let op = operand.as_deref().map(|o| Ok::<_, DbError>((ev(o)?, try_expr_collation_info(o, scope)?))).transpose()?;
            for cw in conditions {
                let cv = ev(&cw.condition)?; let hit = m! { &op =>
                    Some((ov, oc)) => {
                        let col = try_combine_collation_info(*oc, try_expr_collation_info(&cw.condition, scope)?)?.0;
                        !ov.is_null() && !cv.is_null() && cmp_d(ov, &cv, col) == O::Equal
                    },
                    None => cv.as_bool() == Some(true),
                }; ret_if!(hit => ev(&cw.result));
            }
            else_result.as_deref().map_or(Ok(D::Null), ev)
        }, Expr::Substring { expr: i, substring_from: f, substring_for: l, .. } => {
            let (sv, fv) = (ev(i)?, f.as_deref().map_or(Ok(D::Int64(1)), ev)?); eval_substring(&sv, &fv, l.as_deref().map(ev).transpose()?.as_ref())
        }, Expr::Floor { expr: i, .. } => eval_floor_ceil(&ev(i)?, true, "FLOOR"),
        Expr::Ceil { expr: i, .. } => eval_floor_ceil(&ev(i)?, false, "CEIL"), Expr::Trim { expr: i, trim_where: tw, trim_what: what, .. } => {
            let v = ev(i)?; ret_if!(v.is_null()); let w = what.as_deref().map(ev).transpose()?; ret_if!(w.as_ref().is_some_and(D::is_null));
            let (s, ws) = (d_str(&v), w.as_ref().map(d_str)); let p = ws.as_deref();
            let o = iff!(matches!(tw, Some(TW::Trailing)) => s.as_str() => p.map_or_else(|| s.trim_start_matches(' '), |p| s.trim_start_matches(p)));
            let o = iff!(matches!(tw, Some(TW::Leading)) => o => p.map_or_else(|| o.trim_end_matches(' '), |p| o.trim_end_matches(p))); Ok(D::String(o.into()))
        }, Expr::Function(func) => eval_function(func, row, scope), other => Err(unsup(format!("unsupported expression: {other}"))),
    }
}
fns! {
    pub(crate) fn eval_value(val: &Value) -> DbResult<D> => Ok(m! { val => Value::Null => D::Null, Value::Boolean(b) => D::Bool(*b),
        Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => D::String(s.clone()),
        Value::SingleQuotedByteStringLiteral(b) => {
            if !b.bytes().all(|c| c == b'0' || c == b'1') {
                return Err(syn(format!("invalid bit literal b'{b}'")));
            }
            let trimmed = b.trim_start_matches('0');
            if trimmed.len() > 64 {
                return Err(syn(format!("invalid bit literal b'{b}'")));
            }
            let v = if trimmed.is_empty() { 0u64 } else { u64::from_str_radix(trimmed, 2).map_err(|_| syn(format!("invalid bit literal b'{b}'")))? };
            D::UInt64(v)
        },
        Value::HexStringLiteral(h) =>
            D::Bytes(hex::decode(h).map_err(|e| syn(format!("invalid hex literal: {e}")))?.into()),
        Value::Number(n, _) => {
            ret_if!(n.len() > MAX_WIDE_DECIMAL_DIGITS as usize => Err(oor(format!(
                "numeric literal exceeds maximum length ({MAX_WIDE_DECIMAL_DIGITS})"
            )))); ret_if!(let Ok(i) = n.parse::<i64>() => Ok(D::Int64(i))); if !n.contains(['e', 'E']) {
                ret_if!(let Ok(d) = Decimal::from_str_exact(n) => Ok(D::Decimal(d)));
                if let Ok(d) = n.parse::<BigDecimal>() { chk_wdec(&d, "numeric literal")?; return Ok(D::WideDecimal(Box::new(d))); }
            }
            D::Float64(n.parse().map_err(|_| syn(format!("invalid numeric literal: {n}")))?)
        }, other => return Err(unsup(format!("literal value: {other:?}"))),
    });
    fn try_cmp_json_array_scalar(lv: &D, op: &BO, rv: &D) -> Option<bool> => {
        ret_if!(!is_cmp_op(op) => None); let is_arr = |d: &D| matches!(d, D::Jsonb(j) if j.as_ref().array_len().is_some());
        let (arr, sc, eff) = m! { (lv, rv) => (D::Jsonb(j), o) if is_arr(lv) && !is_arr(o) => (j, o, op.clone()),
            (o, D::Jsonb(j)) if is_arr(rv) && !is_arr(o) => (j, o, flip_cmp_op(op)), _ => return None,
        }; let target = m! { sc => D::Jsonb(sj) => sj.as_ref().to_datum(), D::String(s) if matches!(s.as_bytes().first(), Some(b'"' | b'{' | b'[')) =>
                Jsonb::from_json_str(s).map_or_else(|_| sc.clone(), |j| j.as_ref().to_datum()),
            o => o.clone(),
        }; let (neq, cop) = (matches!(eff, BO::NotEq), iff!(matches!(eff, BO::NotEq) => &BO::Eq => &eff));
        let hit = arr.as_ref().array_iter().any(|e| { let d = e.to_datum(); !d.is_null() && cmp_ord(d.cmp_sql(&target), cop) }); Some(hit ^ neq)
    };
}
pub fn eval_binary_datum(lv: &Datum, op: &BinaryOperator, rv: &Datum, eff_col: Collation) -> DbResult<Datum> {
    m! { op => BO::And | BO::Or => return Ok(logic_3vl(matches!(op, BO::Or), lv.as_bool(), rv.as_bool())),
        BO::StringConcat if !pipes_as_concat() => return Ok(logic_3vl(true, lv.as_bool(), rv.as_bool())),
        BO::Spaceship => return Ok(D::Bool((lv.is_null() && rv.is_null())
            || (!lv.is_null() && !rv.is_null() && try_cmp_json_array_scalar(lv, &BO::Eq, rv).unwrap_or_else(|| cmp_d(lv, rv, eff_col) == O::Equal)))),
        BO::Arrow | BO::LongArrow => return eval_json_arrow(lv, rv, matches!(op, BO::LongArrow)), _ => {},
    }
    ret_if!(lv.is_null() || rv.is_null()); ret_if!(let Some(hit) = try_cmp_json_array_scalar(lv, op, rv) => Ok(D::Bool(hit)));
    m! { op => _ if is_cmp_op(op) => Ok(D::Bool(cmp_ord(cmp_d(lv, rv, eff_col), op))),
        BO::Plus | BO::Minus | BO::Multiply | BO::Divide | BO::Modulo => eval_arithmetic(lv, op, rv), BO::MyIntegerDivide => {
            let bd = |d: &D| d.as_big_decimal().ok_or_else(|| typ("DIV expects numeric operand")); let (a, b) = (bd(lv)?, bd(rv)?);
            chk_wdec(&a, "DIV")?; chk_wdec(&b, "DIV")?;
            if b == 0 {
                return handle_div_by_zero();
            }
            ret_if!(a == 0 => Ok(D::Int64(0)));
            let id = |x: &BigDecimal| x.digits() as i128 - i128::from(x.fractional_digit_count()); let est = id(&a) - id(&b);
            ret_if!(est > 22 => Err(oor("DIV result out of range"))); ret_if!(est < -1 => Ok(D::Int64(0)));
            let (mut ai, sa) = a.into_bigint_and_exponent(); let (mut bi, sb) = b.into_bigint_and_exponent();
            let diff = i128::from(sa) - i128::from(sb); let pow10 = |n: u32| bigdecimal::num_bigint::BigInt::from(10u8).pow(n);
            if diff > 0 { bi *= pow10(u32::try_from(diff).map_err(|_| oor("DIV result out of range"))?); } else if diff < 0 { ai *= pow10(u32::try_from(-diff).map_err(|_| oor("DIV result out of range"))?); }
            let q = ai / bi; q.to_i64().map(D::Int64).or_else(|| q.to_u64().map(D::UInt64)).ok_or_else(|| oor("DIV result out of range"))
        }, BO::Xor => Ok(lv.as_bool().zip(rv.as_bool()).map_or(D::Null, |(a, b)| D::Bool(a ^ b))), BO::BitwiseAnd | BO::BitwiseOr | BO::BitwiseXor
        | BO::PGBitwiseShiftLeft | BO::PGBitwiseShiftRight => {
            let msg = "bitwise operator expects integer"; let (a, b) = (as_bit_u64(lv, msg)?, as_bit_u64(rv, msg)?);
            let sh = |f: fn(u64, u32) -> u64| iff!(b >= 64 => 0 => f(a, b as u32)); Ok(D::UInt64(m! { op =>
                BO::BitwiseAnd => a & b, BO::BitwiseOr => a | b, BO::BitwiseXor => a ^ b,
                BO::PGBitwiseShiftLeft => sh(u64::wrapping_shl), _ => sh(u64::wrapping_shr),
            }))
        }, BO::StringConcat => eval_concat([lv, rv], None, "||"), _ => Err(unsup(format!("binary operator {op}"))),
    }
}
fn eval_tuple_cmp(ls: &[Expr], op: &BO, rs: &[Expr], row: &[D], s: &RowScope) -> DbResult<D> {
    if ls.len() != rs.len() { return Err(sem(format!("operand should contain {} column(s)", ls.len()))); }
    let null_safe = matches!(op, BO::Spaceship);
    let mut saw_null = false;
    for (le, re) in ls.iter().zip(rs.iter()) {
        let (lv, rv) = (eval_expr(le, row, s)?, eval_expr(re, row, s)?);
        let col = if (lv.as_str().is_some() && rv.as_str().is_some()) || (has_explicit_collate(le) && has_explicit_collate(re)) {
            try_pair_col(le, re, s)?
        } else {
            Col::Utf8mb4Bin
        };
        if lv.is_null() || rv.is_null() {
            if null_safe {
                if lv.is_null() && rv.is_null() { continue; }
                return Ok(D::Bool(false));
            }
            saw_null = true;
            if matches!(op, BO::Lt | BO::LtEq | BO::Gt | BO::GtEq) { return Ok(D::Null); }
            continue;
        }
        let ord = cmp_d(&lv, &rv, col);
        if ord != O::Equal {
            return Ok(match op {
                BO::Eq | BO::Spaceship => D::Bool(false),
                BO::NotEq => D::Bool(true),
                _ => D::Bool(cmp_ord(ord, op)),
            });
        }
    }
    if saw_null { return Ok(D::Null); }
    Ok(D::Bool(matches!(op, BO::Eq | BO::Spaceship | BO::LtEq | BO::GtEq)))
}
fn apply_binary_lhs(lv: D, l: &Expr, op: &BO, r: &Expr, row: &[D], s: &RowScope) -> DbResult<D> {
    let is_logic_or = matches!(op, BO::Or) || (matches!(op, BO::StringConcat) && !pipes_as_concat());
    if matches!(op, BO::And) || is_logic_or {
        let lb = lv.as_bool();
        ret_if!(lb == Some(is_logic_or) => Ok(D::Bool(is_logic_or)));
        return Ok(logic_3vl(is_logic_or, lb, eval_expr(r, row, s)?.as_bool()));
    }
    if let (Expr::Interval(iv), BO::Plus | BO::Minus) = (r, op) {
        let Some((m, u)) = crate::mysql_funcs::eval_interval(iv, row, s)? else { return Ok(D::Null); };
        return crate::mysql_funcs::add_interval_to_datum(&lv, m, u, matches!(op, BO::Minus));
    }
    let rv = eval_expr(r, row, s)?;
    // P2-3: skip AST collation walk unless both operands are strings/enums or explicitly collated in a comparison.
    let cmp = (is_cmp_op(op) || matches!(op, BO::Spaceship))
        && ((lv.as_str().is_some() && rv.as_str().is_some()) || (has_explicit_collate(l) && has_explicit_collate(r)));
    let eff_col = if cmp { try_pair_col(l, r, s)? } else { Col::Utf8mb4Bin };
    eval_binary_datum(&lv, op, &rv, eff_col)
}
fn eval_binary_op_single(l: &Expr, op: &BO, r: &Expr, row: &[D], s: &RowScope) -> DbResult<D> {
    if let (Expr::Interval(iv), BO::Plus) = (l, op) {
        let rv = eval_expr(r, row, s)?;
        let Some((m, u)) = crate::mysql_funcs::eval_interval(iv, row, s)? else { return Ok(D::Null); };
        return crate::mysql_funcs::add_interval_to_datum(&rv, m, u, false);
    }
    // Row constructor comparisons: `(a, b) = (1, 2)`, `(a, b) < (1, 2)`, etc.
    if let (Expr::Tuple(ls), Expr::Tuple(rs)) = (l, r) && (is_cmp_op(op) || matches!(op, BO::Spaceship)) {
        return eval_tuple_cmp(ls, op, rs, row, s);
    }
    let lv = eval_expr(l, row, s)?;
    apply_binary_lhs(lv, l, op, r, row, s)
}
fn eval_binary_op(l: &Expr, op: &BO, r: &Expr, row: &[D], s: &RowScope) -> DbResult<D> {
    // Fast zero-allocation path when LHS is not a nested BinaryOp (handles >99% of expressions).
    if !matches!(l, Expr::BinaryOp { .. }) {
        return eval_binary_op_single(l, op, r, row, s);
    }
    // Iteratively flatten left-associative binary operator spines (`1+1+...`, `a AND b AND ...`)
    // so long flat operator chains evaluate in O(1) call-stack depth and never overflow 2 MiB stacks.
    let mut spine: Vec<(&Expr, &BO, &Expr)> = Vec::with_capacity(8);
    spine.push((l, op, r));
    let mut cur = l;
    while let Expr::BinaryOp { left, op: cop, right } = cur {
        if (matches!(left.as_ref(), Expr::Interval(_)) && matches!(cop, BO::Plus))
            || (matches!((left.as_ref(), right.as_ref()), (Expr::Tuple(_), Expr::Tuple(_)))
                && (is_cmp_op(cop) || matches!(cop, BO::Spaceship)))
        {
            break;
        }
        spine.push((left, cop, right));
        cur = left;
    }
    let mut acc = match cur {
        Expr::BinaryOp { left, op: cop, right } => eval_binary_op_single(left, cop, right, row, s)?,
        leaf => eval_expr(leaf, row, s)?,
    };
    while let Some((lhs_e, cop, rhs_e)) = spine.pop() {
        acc = apply_binary_lhs(acc, lhs_e, cop, rhs_e, row, s)?;
    }
    Ok(acc)
}
macro_rules! chk_arith {
    ($a:expr, $b:expr, $op:expr, $v:ident, $lbl:literal, $div:expr) => {{
        let ov = |o: Option<_>, s| { o.map(D::$v).ok_or_else(|| oor(format!(concat!($lbl, " {} overflow"), s))) }; m! { $op =>
            BO::Plus => ov($a.checked_add($b), "addition"), BO::Divide => $div, BO::Minus => ov($a.checked_sub($b), "subtraction"),
            BO::Multiply => ov($a.checked_mul($b), "multiplication"), BO::Modulo => ov($a.checked_rem($b), "modulo"), _ => unreachable!(),
        }
    }};
}
fn handle_div_by_zero() -> DbResult<Datum> {
    if crate::session::error_for_division_by_zero_active() {
        return Err(DbError::DivisionByZero);
    }
    crate::session::push_warning(SqlWarning::warning(1365, "Division by 0"));
    Ok(D::Null)
}

#[inline]
fn div_result_scale(dividend_scale: u32) -> u32 {
    let inc = u32::from(crate::session::div_precision_increment().min(30));
    dividend_scale.saturating_add(inc).min(30)
}

/// Fast 96-bit `Decimal` exact division rounded half-away-from-zero to `scale` (`0..=28`).
/// Returns `None` whenever `scale > 28`, 96-bit precision truncates prematurely, an uncertain
/// midpoint requires arbitrary precision, or rescaling to `scale` overflows 96 bits.
fn try_exact_div_decimal(da: Decimal, db: Decimal, scale: u32) -> Option<Decimal> {
    if scale > 28 {
        return None;
    }
    if da.is_zero() {
        return Decimal::try_from_i128_with_scale(0, scale).ok();
    }
    let q = da.checked_div(db)?;
    let q_scale = q.scale();
    if q_scale <= scale {
        if q.checked_mul(db) != Some(da) {
            return None;
        }
        if q_scale == scale {
            return Some(q);
        }
        let mul = 10i128.checked_pow(scale - q_scale)?;
        let mant = q.mantissa().checked_mul(mul)?;
        return Decimal::try_from_i128_with_scale(mant, scale).ok();
    }
    // q_scale > scale => scale < q_scale <= 28 => scale + 1 <= 28.
    let trunc = q.round_dp_with_strategy(scale, RoundingStrategy::ToZero);
    let tail = (q - trunc).abs();
    let half = Decimal::new(5, scale + 1);
    if tail == half && q.checked_mul(db) != Some(da) {
        return None;
    }
    let mut rounded = q.round_dp_with_strategy(scale, RoundingStrategy::MidpointAwayFromZero);
    if rounded.is_zero() {
        rounded.set_sign_positive(true);
    }
    if rounded.scale() == scale {
        return Some(rounded);
    }
    if rounded.scale() < scale {
        let mul = 10i128.checked_pow(scale - rounded.scale())?;
        let mant = rounded.mantissa().checked_mul(mul)?;
        return Decimal::try_from_i128_with_scale(mant, scale).ok();
    }
    rounded.rescale(scale);
    if rounded.is_zero() {
        rounded.set_sign_positive(true);
    }
    (rounded.scale() == scale).then_some(rounded)
}

pub fn eval_arithmetic(lv: &Datum, op: &BinaryOperator, rv: &Datum) -> DbResult<Datum> {
    let div0 = handle_div_by_zero;
    let as_f = |d: &D| { d.as_f64().ok_or_else(|| typ(format!("non-numeric operand {d:?}"))) }; let fop = |a: f64, b: f64| {
        m! { op => BO::Plus => Ok(D::Float64(a + b)), BO::Minus => Ok(D::Float64(a - b)),
            BO::Multiply => Ok(D::Float64(a * b)), BO::Divide if b != 0.0 => Ok(D::Float64(a / b)), BO::Modulo if b != 0.0 => Ok(D::Float64(a % b)),
            BO::Divide | BO::Modulo => div0(), _ => unreachable!(),
        }
    }; let is_dm = matches!(op, BO::Divide | BO::Modulo); m! { (lv, rv) => (D::Int64(a), D::Int64(b)) => {
            ret_if!(*b == 0 && is_dm => div0());
            if matches!(op, BO::Modulo) && *a == i64::MIN && *b == -1 {
                return Ok(D::Int64(0));
            }
            chk_arith!(a, *b, op, Int64, "BIGINT", {
                let scale = div_result_scale(0);
                let da = Decimal::from(*a);
                let db = Decimal::from(*b);
                if let Some(rounded) = try_exact_div_decimal(da, db, scale) {
                    Ok(D::Decimal(rounded))
                } else {
                    let q = (BigDecimal::from(*a) / BigDecimal::from(*b))
                        .with_scale_round(i64::from(scale), RM::HalfUp);
                    Ok(D::exact_decimal(q))
                }
            })
        }, (D::Float64(_), _) | (_, D::Float64(_)) => fop(as_f(lv)?, as_f(rv)?),
        (D::UInt64(_), D::UInt64(_) | D::Int64(_) | D::Bool(_)) | (D::Int64(_) | D::Bool(_), D::UInt64(_))
            if matches!(op, BO::Minus) => {
            let bd = |d: &D| d.as_big_decimal().ok_or_else(|| typ("numeric operand required"));
            let (a, b) = (bd(lv)?, bd(rv)?);
            chk_wdec(&a, "DECIMAL")?; chk_wdec(&b, "DECIMAL")?;
            let out = a - b;
            if !no_unsigned_subtraction() {
                if out < 0 {
                    return Err(oor("BIGINT UNSIGNED value is out of range"));
                }
                if let Some(u) = out.to_u64() {
                    return Ok(D::UInt64(u));
                }
            } else if let Some(i) = out.to_i64() {
                return Ok(D::Int64(i));
            }
            Ok(D::exact_decimal(out))
        }, (D::WideDecimal(_), _) | (_, D::WideDecimal(_))
        | (D::UInt64(_), _) | (_, D::UInt64(_)) => {
            const MAX_W: u64 = 100;
            let bd = |d: &D| d.as_big_decimal().ok_or_else(|| typ("numeric operand required")); let (a, b) = (bd(lv)?, bd(rv)?);
            chk_wdec(&a, "DECIMAL")?; chk_wdec(&b, "DECIMAL")?;
            let (fa, fb) = (a.fractional_digit_count(), b.fractional_digit_count()); ret_if!(b == 0 && is_dm => div0());
            if matches!(op, BO::Divide) {
                let s1 = u32::try_from(fa.max(0)).unwrap_or(30);
                let scale = div_result_scale(s1);
                let out = (a / b).with_scale_round(i64::from(scale), RM::HalfUp);
                let ov = out.digits() > MAX_W || out.fractional_digit_count().unsigned_abs() > MAX_W;
                ret_if!(ov => Err(oor("DECIMAL precision limit exceeded")));
                return Ok(D::exact_decimal(out));
            }
            let mul_ov = a.digits().saturating_add(b.digits()) > MAX_W || (i128::from(fa) + i128::from(fb)).unsigned_abs() > u128::from(MAX_W);
            ret_if!(matches!(op, BO::Multiply) && mul_ov => Err(oor("DECIMAL multiplication precision limit exceeded")));
            ret_if!(matches!(op, BO::Plus | BO::Minus | BO::Modulo) && fa.abs_diff(fb) > MAX_W => Err(oor("DECIMAL scale limit exceeded")));
            let out = m! { op => BO::Plus => a + b, BO::Minus => a - b, BO::Multiply => a * b,
                BO::Modulo => a % b, _ => return Err(unsup(op.to_string())),
            }; let ov = out.digits() > MAX_W || out.fractional_digit_count().unsigned_abs() > MAX_W;
            ret_if!(ov => Err(oor("DECIMAL precision limit exceeded"))); Ok(D::exact_decimal(out))
        }, (D::Decimal(_), _) | (_, D::Decimal(_)) => {
            let dec = |d: &D| d.as_decimal().ok_or_else(|| typ("non-numeric operand")); let (a, b) = (dec(lv)?, dec(rv)?);
            ret_if!(b.is_zero() && is_dm => div0());
            if matches!(op, BO::Divide) {
                let scale = div_result_scale(a.scale());
                if let Some(rounded) = try_exact_div_decimal(a, b, scale) {
                    return Ok(D::Decimal(rounded));
                }
                const MAX_W: u64 = 100;
                let bd = |d: &D| d.as_big_decimal().ok_or_else(|| typ("numeric operand required"));
                let (ba, bb) = (bd(lv)?, bd(rv)?);
                chk_wdec(&ba, "DECIMAL")?; chk_wdec(&bb, "DECIMAL")?;
                let q = (ba / bb).with_scale_round(i64::from(scale), RM::HalfUp);
                let ov = q.digits() > MAX_W || q.fractional_digit_count().unsigned_abs() > MAX_W;
                ret_if!(ov => Err(oor("DECIMAL precision limit exceeded")));
                return Ok(D::exact_decimal(q));
            }
            let fast = match op {
                BO::Plus => a.checked_add(b), BO::Minus => a.checked_sub(b),
                BO::Multiply => a.checked_mul(b), BO::Modulo => a.checked_rem(b),
                _ => return Err(unsup(op.to_string())),
            };
            if let Some(v) = fast { return Ok(D::Decimal(v)); }
            // Promote 96-bit Decimal overflow cleanly to i128-bounded WideDecimal (matching vec_batch.rs 38-digit decimal domain).
            const MAX_W: u64 = 100;
            let bd = |d: &D| d.as_big_decimal().ok_or_else(|| typ("numeric operand required"));
            let (ba, bb) = (bd(lv)?, bd(rv)?);
            chk_wdec(&ba, "DECIMAL")?; chk_wdec(&bb, "DECIMAL")?;
            let (fa, fb) = (ba.fractional_digit_count(), bb.fractional_digit_count());
            let mul_ov = ba.digits().saturating_add(bb.digits()) > MAX_W || (i128::from(fa) + i128::from(fb)).unsigned_abs() > u128::from(MAX_W);
            ret_if!(matches!(op, BO::Multiply) && mul_ov => Err(oor("DECIMAL multiplication precision limit exceeded")));
            ret_if!(matches!(op, BO::Plus | BO::Minus | BO::Modulo) && fa.abs_diff(fb) > MAX_W => Err(oor("DECIMAL scale limit exceeded")));
            let out = m! { op => BO::Plus => ba + bb, BO::Minus => ba - bb, BO::Multiply => ba * bb,
                BO::Modulo => ba % bb, _ => return Err(unsup(op.to_string())),
            };
            let norm = if out.fractional_digit_count() < 0 { out.with_scale(0) } else { out };
            let (mant, exp) = norm.as_bigint_and_exponent();
            let fits_i128 = mant.to_i128().is_some() && (0..=28).contains(&exp);
            ret_if!(!fits_i128 => Err(oor("DECIMAL arithmetic overflow")));
            Ok(D::exact_decimal(norm))
        }, _ => fop(as_f(lv)?, as_f(rv)?),
    }
}
fns! {
    fn eval_json_arrow(doc: &D, path_d: &D, unq: bool) -> DbResult<D> => {
        ret_if!(doc.is_null() || path_d.is_null()); let (jb, path) = (as_jsonb(doc)?, datum_json_path(path_d)?);
        let r = (*jb).as_ref();
        if !path.has_wildcard {
            let Some(n) = r.get_by_simple_path(&path) else { return Ok(D::Null); };
            return if unq {
                let s = n.unquote();
                chk_str_len(s.len(), "JSON_EXTRACT")?;
                Ok(D::String(s))
            } else {
                let owned = n.to_owned_jsonb();
                chk_json_len(owned.as_bytes().len(), "JSON_EXTRACT")?;
                Ok(D::Jsonb(owned))
            };
        }
        let Some(j) = r.try_extract_path(&path)? else { return Ok(D::Null); };
        chk_json_len(j.as_bytes().len(), "JSON_EXTRACT")?;
        if unq {
            let s = j.as_ref().unquote();
            chk_str_len(s.len(), "JSON_EXTRACT")?;
            Ok(D::String(s))
        } else {
            Ok(D::Jsonb(j))
        }
    };
    fn json_sub_opt(args: &[D], name: &str) -> DbResult<Option<Jsonb>> => {
        let a = args.first().ok_or_else(|| sem(format!("{name} requires doc")))?; ret_if!(a.is_null() => Ok(None));
        let doc = as_jsonb(a)?; m! { args.get(1) => Some(p) if p.is_null() => Ok(None), None => Ok(Some(doc.into_owned())),
            Some(p) => (*doc).as_ref().try_extract_path(&*datum_json_path(p)?),
        }
    };
    fn eval_substring(s: &D, from: &D, len: Option<&D>) -> DbResult<D> => {
        ret_if!(s.is_null() || from.is_null() || len.is_some_and(D::is_null));
        let (cs, pos): (Vec<char>, _) = (d_str(s).chars().collect(), from.as_i64().unwrap_or(1));
        let (n, empty) = (cs.len(), || Ok(D::String(String::new()))); let i = m! { pos.cmp(&0) =>
            O::Equal => return empty(), O::Greater => usize::try_from(pos - 1).unwrap_or(n),
            O::Less => iff!(let Some(k) = (n as u64).checked_sub(pos.unsigned_abs()) => k as usize => return empty()),
        }; ret_if!(i >= n => empty());
        let end = len.map_or(n, |l| { let t = usize::try_from(l.as_i64().unwrap_or(0).max(0)).unwrap_or(n); i.saturating_add(t).min(n) });
        Ok(D::String(cs[i..end].iter().collect()))
    };
    fn eval_round(args: &[D]) -> DbResult<D> => unary_nn(args, |a| {
        let dp = m! { args.get(1) => None => 0, Some(D::Null) => return Ok(D::Null),
            Some(v) => v.as_i64().ok_or_else(|| typ("ROUND precision expects integer"))?,
        }; if let D::WideDecimal(d) = a {
            chk_wdec(d, "ROUND")?; let id = d.digits() as i128 - i128::from(d.fractional_digit_count());
            if dp < 0 && -i128::from(dp) > id { return Ok(D::Decimal(Decimal::ZERO)); }
            let max_d = MAX_WIDE_DECIMAL_DIGITS as i64;
            let clamped = if dp >= 0 { dp.min(d.fractional_digit_count().max(0)).min(max_d) } else { dp.max(-max_d) };
            let rounded = d.with_scale_round(clamped, RM::HalfUp); let out = if clamped < 0 { rounded.with_scale(0) } else { rounded };
            return Ok(D::exact_decimal(out));
        }
        if let Some(d) = a.as_decimal() {
            return Ok(iff!(dp >= 0 => D::Decimal(d.round_dp_with_strategy(dp.min(28) as u32, RoundingStrategy::MidpointAwayFromZero))
            => iff!(dp < -29 => D::Decimal(Decimal::ZERO) =>
                D::exact_decimal(D::Decimal(d).as_big_decimal().unwrap().with_scale_round(dp, RM::HalfUp).with_scale(0)))));
        }
        let f = a.as_f64().ok_or_else(|| typ("ROUND expects numeric"))?; ret_if!(!f.is_finite() || dp > 300 => Ok(D::Float64(f)));
        ret_if!(dp < -308 => Ok(D::Float64(0.0))); let k = 10f64.powi(dp.unsigned_abs() as i32);
        let v = iff!(dp >= 0 => (f * k).round() / k => (f / k).round() * k); Ok(D::Float64(iff!(v.is_finite() => v => f)))
    });
    fn eval_floor_ceil(arg: &D, fl: bool, name: &str) -> DbResult<D> => {
        let f_dec = |d: Decimal| { let r = iff!(fl => d.floor() => d.ceil()); Ok(r.to_i64().map_or(D::Decimal(r), D::Int64)) }; let f_f64 = |f: f64| {
            ret_if!(!f.is_finite() => Err(oor(format!("{name} of non-finite float")))); let r = iff!(fl => f.floor() => f.ceil());
            let ok = r >= (i64::MIN as f64) && r < 9_223_372_036_854_775_808.0; Ok(iff!(ok => D::Int64(r as i64) => D::Float64(r)))
        }; m! { arg => D::Null | D::Int64(_) => Ok(arg.clone()), D::Bool(b) => Ok(D::Int64(i64::from(*b))),
            D::WideDecimal(d) => { chk_wdec(d, name)?; Ok(D::exact_decimal(d.with_scale_round(0, iff!(fl => RM::Floor => RM::Ceiling)))) },
            D::Decimal(d) => f_dec(*d), D::Float64(f) => f_f64(*f), o => o.as_decimal().map(f_dec)
                .or_else(|| o.as_f64().filter(|f| f.is_finite()).map(f_f64)).unwrap_or_else(|| Err(typ(format!("{name} expects numeric")))),
        }
    };
}
fn eval_json_fn(n: &str, args: &[D]) -> DbResult<D> {
    let mk_jb = |v: Jv| -> DbResult<D> { let j = Jsonb::try_from_serde_value(&v)?; chk_json_len(j.as_bytes().len(), n)?; Ok(D::Jsonb(j)) }; m! { n =>
        "JSON_SEARCH" => mysql::json_search(args), "JSON_QUOTE" => m! { args => [D::Null] => Ok(D::Null),
            [D::String(s)] => {
                chk_str_len(s.len().saturating_mul(2), "JSON_QUOTE")?; let est = s.bytes().fold(2usize, |n, b| n.saturating_add(match b {
                    b'"' | b'\\' | b'\x08' | b'\x0c' | b'\n' | b'\r' | b'\t' => 2, 0x00..=0x1f => 6, _ => 1,
                })); chk_str_len(est, "JSON_QUOTE")?; let out = serde_json::to_string(s).map_err(|e| inv_json(format!("JSON_QUOTE failed: {e}")))?;
                chk_str_len(out.len(), "JSON_QUOTE")?; Ok(D::String(out))
            }, _ => Err(typ("JSON_QUOTE requires one string")) },
        "JSON_SCHEMA_VALID" | "JSON_SCHEMA_VALIDATION_REPORT" => bin_nn(args, n, |s, d| {
            let res = validate_datum_against_schema(&*get_compiled_json_schema(s)?, d)?;
            ret_if!(n == "JSON_SCHEMA_VALID" => Ok(D::Bool(res.is_ok())));
            let r = res.map_or_else(|e| serde_json::json!({"valid": false, "reason": e.message,
                "schema-failed-keyword": e.keyword, "document-location": e.path}), |()| serde_json::json!({"valid": true}));
            Ok(D::Jsonb(Jsonb::from_serde_value(&r)))
        }), "JSON_EXTRACT" => {
            req_args(args, 2, n)?; ret_if!(args.len() == 2 => eval_json_arrow(&args[0], &args[1], false));
            ret_if!(args.iter().any(D::is_null)); let (mut out, mut total_bytes) = (Vec::new(), 0usize); for p in &args[1..] {
                if let D::Jsonb(j) = eval_json_arrow(&args[0], p, false)? {
                    total_bytes = total_bytes.saturating_add(j.as_bytes().len()); chk_json_len(total_bytes, n)?;
                    let wc = datum_json_path(p).is_ok_and(|jp| jp.has_wildcard);
                    m! { j.as_ref().to_serde_value() => Jv::Array(a) if wc => out.extend(a), v => out.push(v) }
                }
            }
            iff!(out.is_empty() => Ok(D::Null) => mk_jb(Jv::Array(out)))
        }, "JSON_UNQUOTE" => unary_nn(args, |a| Ok(D::String(m! { a => D::Jsonb(j) => j.as_ref().unquote(), D::String(s) =>
                Jsonb::from_json_str(s).map_or_else(|_| s.clone(), |j| j.as_ref().unquote()),
            o => d_str(o),
        }))), "JSON_OBJECT" => {
            ret_if!(!args.len().is_multiple_of(2) => Err(sem("JSON_OBJECT requires an even number of arguments")));
            let mut map = serde_json::Map::new(); for [k, v] in args.as_chunks::<2>().0 {
                ret_if!(k.is_null() => Err(inv_json("JSON_OBJECT key cannot be NULL"))); map.insert(d_str(k), datum_to_sql_json_value(v));
            }
            mk_jb(Jv::Object(map))
        }, "JSON_ARRAY" => mk_jb(Jv::Array(args.iter().map(datum_to_sql_json_value).collect())),
        "JSON_SET" | "JSON_INSERT" | "JSON_REPLACE" | "JSON_ARRAY_APPEND" => {
            ret_if!(args.len() < 3 || !(args.len() - 1).is_multiple_of(2) => Err(sem(format!("{n} requires (doc, path, val, ...)"))));
            let pairs = args[1..].as_chunks::<2>().0; ret_if!(args[0].is_null() || pairs.iter().any(|p| p[0].is_null()));
            pairs.iter().try_fold(datum_to_jsonb(&args[0])?, |d, [p, v]| {
                let (p, v) = (datum_json_path(p)?, datum_to_jsonb_value(v));
                let next = m! { n => "JSON_SET" => d.json_set(&p, &v), "JSON_INSERT" => d.json_insert(&p, &v),
                    "JSON_REPLACE" => d.json_replace(&p, &v), _ => d.json_array_append(&p, &v) }?;
                chk_json_len(next.as_bytes().len(), n)?; Ok(next)
            }).map(D::Jsonb)
        }, "JSON_REMOVE" => {
            req_args(args, 2, n)?; ret_if!(args.iter().any(D::is_null));
            args[1..].iter().try_fold(datum_to_jsonb(&args[0])?, |d, p| d.json_remove(&*datum_json_path(p)?)).map(D::Jsonb)
        }, "JSON_MERGE_PATCH" => {
            req_args(args, 2, n)?; let init = (!args[0].is_null()).then(|| datum_to_jsonb(&args[0])).transpose()?;
            args[1..].iter().try_fold(init, |acc, p| -> DbResult<Option<Jsonb>> {
                ret_if!(p.is_null() => Ok(None)); let q = as_jsonb(p)?.into_owned();
                let merged = iff!(q.as_ref().object_len().is_some() => acc.map(|c| c.try_json_merge_patch(&q)).transpose()? => Some(q));
                if let Some(ref j) = merged { chk_json_len(j.as_bytes().len(), n)?; }
                Ok(merged)
            }).map(|o| o.map_or(D::Null, D::Jsonb))
        }, "JSON_CONTAINS" => bin_nn(args, n, |t, c| {
            let (cand, tgt) = (as_jsonb(c)?, as_jsonb(t)?); let (cr, tr) = ((*cand).as_ref(), (*tgt).as_ref());
            Ok(D::Int64(i64::from(m! { args.get(2) => Some(p) if p.is_null() => return Ok(D::Null), None => tr.contains(&cr),
                Some(p) => tr.try_extract_path(&*datum_json_path(p)?)?.is_some_and(|s| s.as_ref().contains(&cr)),
            })))
        }), "JSON_CONTAINS_PATH" => {
            req_args(args, 3, n)?; ret_if!(args.iter().any(D::is_null)); let (doc, one) = (as_jsonb(&args[0])?, parse_one_all(&args[1])
                .ok_or_else(|| inv_json("JSON_CONTAINS_PATH mode must be 'one' or 'all'"))?);
            let h: Vec<bool> = args[2..].iter().map(|p| Ok((*doc).as_ref().try_extract_path(&*datum_json_path(p)?)?.is_some())).collect::<DbResult<_>>()?;
            Ok(D::Int64(i64::from(iff!(!one => h.iter().all(|&b| b) => h.iter().any(|&b| b)))))
        }, "JSON_OVERLAPS" => bin_nn(args, n, |a, b| Ok(D::Bool((*as_jsonb(a)?).as_ref().overlaps(&(*as_jsonb(b)?).as_ref())))),
        "__JSON_MEMBER_OF" => bin_nn(args, n, |a, b| {
            let e = datum_to_jsonb_value(a); with_jb(b, |r| D::Bool(r.array_iter().any(|x| x.cmp_json(&e.as_ref()) == O::Equal)))
        }), "JSON_TYPE" => unary_nn(args, |a| with_jb(a, |j| D::String(j.json_type().into()))),
        "JSON_DEPTH" => unary_nn(args, |a| with_jb(a, |j| D::Int64(j.json_depth() as i64))),
        "JSON_LENGTH" | "JSON_KEYS" => Ok(m! { json_sub_opt(args, n)? => None => D::Null,
            Some(t) if n == "JSON_LENGTH" => D::Int64(t.as_ref().json_length() as i64),
            Some(t) => t.as_ref().json_keys().map_or(D::Null, D::Jsonb) }),
        "JSON_VALID" => unary_nn(args, |a| Ok(D::Bool(matches!(a, D::Jsonb(_))
            || matches!(a, D::String(s) if serde_json::from_str::<Jv>(s).is_ok())))),
        _ => Err(unsup(format!("unsupported SQL function '{n}'"))),
    }
}
#[inline(never)]
fn eval_smdb_internal_fn(
    name: &str,
    func: &Function,
    ae: &[&Expr],
    row: &[D],
    scope: &RowScope,
) -> Option<DbResult<D>> {
    let ev = |e: &Expr| eval_expr(e, row, scope);
    match name {
        "__SMDB_COL_CI" if (1..=2).contains(&ae.len()) => Some(ev(ae[0])),
        "__SMDB_JSONB" if ae.len() == 1 => match ev(ae[0]) {
            Ok(D::Bytes(b)) => Some(Jsonb::from_bytes(b).map(D::Jsonb)),
            Err(e) => Some(Err(e)),
            Ok(_) => None,
        },
        "__SMDB_IN_SET" => parse_in_set_fn(func).map(|(t, set, neg)| {
            let eff = comb_ci(expr_ci(t, scope), (set.collation, set.coercibility)).0;
            Ok(set.eval(&ev(t)?, neg, eff))
        }),
        "__SMDB_TUPLE_IN_SET" if ae.len() == 3 => {
            if let (Expr::Tuple(lhs_exprs), Expr::Value(id_vw), neg_e) = (ae[0], ae[1], ae[2])
                && let Value::Number(id_s, _) = &id_vw.value
                && let Some(set) = id_s.parse().ok().and_then(lookup_tuple_in_set)
            {
                let neg = matches!(neg_e, Expr::Value(v) if v.value == Value::Boolean(true));
                let mut lvals = Vec::with_capacity(lhs_exprs.len());
                let mut lcolls = Vec::with_capacity(lhs_exprs.len());
                for e in lhs_exprs {
                    match ev(e) {
                        Ok(v) => lvals.push(v),
                        Err(err) => return Some(Err(err)),
                    }
                    lcolls.push(expr_ci(e, scope));
                }
                return Some(Ok(set.eval(&lvals, &lcolls, neg)));
            }
            None
        }
        "__SMDB_QUANT" if ae.len() == 4 => {
            if let (Expr::Value(op_vw), Expr::Value(id_vw), is_all_e) = (ae[1], ae[2], ae[3])
                && let (Value::SingleQuotedString(os), Value::Number(id_s, _)) = (&op_vw.value, &id_vw.value)
                && let Some(set) = id_s.parse().ok().and_then(lookup_in_set)
            {
                let op = match os.as_str() {
                    "=" => BO::Eq, "<>" => BO::NotEq, "<" => BO::Lt, "<=" => BO::LtEq, ">" => BO::Gt, ">=" => BO::GtEq,
                    _ => return Some(Err(unsup(format!("quantified operator {os}")))),
                };
                let is_all = matches!(is_all_e, Expr::Value(v) if v.value == Value::Boolean(true));
                let eff = comb_ci(expr_ci(ae[0], scope), (set.collation, set.coercibility)).0;
                return Some(ev(ae[0]).and_then(|v| set.eval_quantified(&v, &op, is_all, eff)));
            }
            None
        }
        _ => None,
    }
}

fn eval_function(func: &Function, row: &[D], scope: &RowScope) -> DbResult<D> {
    let (name, ae) = (object_name_last(&func.name).to_ascii_uppercase(), fn_arg_exprs(&func.args));
    if name.starts_with("__SMDB_")
        && let Some(res) = eval_smdb_internal_fn(&name, func, &ae, row, scope)
    {
        return res;
    }
    match name.as_str() {
        "IF" => {
            ret_if!(ae.len() < 3 => Err(sem("IF requires at least 3 arguments")));
            return eval_expr(ae[iff!(eval_expr(ae[0], row, scope)?.as_bool() == Some(true) => 1 => 2)], row, scope);
        }
        "IFNULL" => {
            ret_if!(ae.len() < 2 => Err(sem("IFNULL requires at least 2 arguments")));
            let a = eval_expr(ae[0], row, scope)?;
            return iff!(a.is_null() => eval_expr(ae[1], row, scope) => Ok(a));
        }
        "COALESCE" => {
            return ae.iter().try_fold(D::Null, |a, &e| iff!(a.is_null() => eval_expr(e, row, scope) => Ok(a)));
        }
        _ => {}
    }
    if let Some(res) = crate::mysql_funcs::try_eval_special_fn(&name, &ae, row, scope) {
        if name == "JSON_VALUE" && let FunctionArguments::List(ref l) = func.args {
            for cl in &l.clauses {
                if let sqlparser::ast::FunctionArgumentClause::JsonReturningClause(rc) = cl {
                    let v = res?;
                    return if v.is_null() { Ok(D::Null) } else { v.cast_to(&sql_type_to_data_type(&rc.data_type)?) };
                }
            }
        }
        return res;
    }
    let mut args = Vec::with_capacity(ae.len());
    let mut arg_bytes = 0usize;
    for &e in &ae {
        let v = eval_expr(e, row, scope)?;
        arg_bytes = arg_bytes.saturating_add(datum_eval_bytes(&v));
        if arg_bytes > MAX_FN_ARGS_BYTES {
            return Err(DbError::QueryLimitExceeded(format!("{name} arguments exceed max memory ({MAX_FN_ARGS_BYTES} bytes)")));
        }
        args.push(v);
    }
    eval_eager_function(&name, func, args, &ae, scope)
}

#[inline(never)]
fn eval_eager_function(
    n: &str,
    func: &Function,
    args: Vec<D>,
    ae: &[&Expr],
    scope: &RowScope,
) -> DbResult<D> {
    let micros = || { crate::qos::STATEMENT_MICROS.try_with(|&u| u).unwrap_or_else(|_| Utc::now().timestamp_micros()) };
    m! { n => "JSON_MERGE_PRESERVE" | "JSON_PRETTY" | "JSON_ARRAY_INSERT" | "JSON_STORAGE_SIZE" =>
            crate::mysql_funcs::eval_extended_fn(n, &args, ae, scope),
        n if n.starts_with("JSON_") || n == "__JSON_MEMBER_OF" => eval_json_fn(n, &args),
        "VERSION" => iff!(matches!(&func.args, FunctionArguments::List(l) if l.args.is_empty())
            => Ok(D::String(crate::info_schema::MYSQL_VERSION.into())) => Err(sem("VERSION takes no arguments"))),
        "USER" | "SESSION_USER" | "SYSTEM_USER" => {
            if !ae.is_empty() { return Err(sem(format!("{n} takes no arguments"))); }
            let raw_u = crate::session::client_user()
                .or_else(|| EXPR_SESSION_CTX.try_with(|c| c.principal.clone()).ok())
                .unwrap_or_else(|| "default".into());
            let uh = if raw_u.contains('@') {
                raw_u
            } else {
                let host = crate::session::client_host()
                    .or_else(|| EXPR_SESSION_CTX.try_with(|c| c.client_host.clone()).ok().flatten())
                    .filter(|h| !h.is_empty())
                    .unwrap_or_else(|| "%".into());
                format!("{raw_u}@{host}")
            };
            Ok(D::String(uh))
        },
        "CURRENT_USER" => {
            if !ae.is_empty() { return Err(sem(format!("{n} takes no arguments"))); }
            let principal = EXPR_SESSION_CTX
                .try_with(|c| c.principal.clone())
                .ok()
                .or_else(crate::session::client_user)
                .unwrap_or_else(|| "default".into());
            let acct_user = principal.split('@').next().unwrap_or(&principal);
            Ok(D::String(format!("{acct_user}@%")))
        },
        "CONNECTION_ID" => {
            if !ae.is_empty() { return Err(sem("CONNECTION_ID takes no arguments")); }
            let cid = match crate::session::conn_id() {
                0 => EXPR_SESSION_CTX.try_with(|c| c.conn_id).unwrap_or(1),
                id => id,
            };
            Ok(D::UInt64(cid))
        },
        "ROW_COUNT" => {
            if !ae.is_empty() { return Err(sem("ROW_COUNT takes no arguments")); }
            let rc = EXPR_SESSION_CTX
                .try_with(|c| c.last_row_count)
                .unwrap_or_else(|_| crate::session::last_affected_rows());
            Ok(D::Int64(rc))
        },
        "CHARSET" | "COLLATION" | "COERCIBILITY" => {
            req_args(&args, 1, n)?;
            let (col, co) = try_expr_collation_info(ae[0], scope)?;
            if n == "COERCIBILITY" {
                let is_null_lit = matches!(ae[0], Expr::Value(v) if matches!(v.value, Value::Null));
                let is_sys_fn = matches!(ae[0], Expr::Function(f) if matches!(
                    object_name_last(&f.name).to_ascii_uppercase().as_str(),
                    "VERSION" | "USER" | "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" | "DATABASE" | "SCHEMA"
                ));
                let code: i64 = if is_null_lit {
                    6
                } else if co == Co::Explicit {
                    0
                } else if co == Co::Column {
                    2
                } else if is_sys_fn {
                    3
                } else if matches!(&args[0], D::String(_) | D::Enum(..) | D::Bytes(_)) {
                    4
                } else {
                    5
                };
                return Ok(D::Int64(code));
            }
            let is_bin_val = matches!(&args[0], D::Bytes(_))
                || (co == Co::Default && !matches!(&args[0], D::String(_) | D::Enum(..)));
            let eff = if is_bin_val { Col::Binary } else { col };
            Ok(D::String(if n == "CHARSET" { eff.charset() } else { eff.sql_name() }.into()))
        },
        "GET_LOCK" | "RELEASE_LOCK" => crate::session::named_lock(n == "GET_LOCK", &args),
        "IS_FREE_LOCK" => crate::session::is_free_lock(&args),
        "IS_USED_LOCK" => crate::session::is_used_lock(&args),
        "RELEASE_ALL_LOCKS" => {
            if !ae.is_empty() { return Err(sem("RELEASE_ALL_LOCKS takes no arguments")); }
            crate::session::release_all_locks()
        }, "HEX" => m! { args.as_slice() =>
            [D::Null] => Ok(D::Null), [D::Bytes(b)] => chk_str_len(b.len().saturating_mul(2), "HEX").map(|()| D::String(hex::encode_upper(b))),
            [D::String(s)] => chk_str_len(s.len().saturating_mul(2), "HEX").map(|()| D::String(hex::encode_upper(s))),
            [v] => v.as_i64().map(|x| x as u64).or_else(|| v.as_decimal()?.to_u64())
                .map(|x| D::String(format!("{x:X}"))).ok_or_else(|| typ("invalid HEX argument")),
            _ => Err(sem("HEX requires one argument")),
        }, "LOCATE" => req_args(&args, 2, n).and_then(|()| mysql::locate(&args, try_pair_col(ae[0], ae[1], scope)?.is_case_insensitive())),
        "NULLIF" => req_args(&args, 2, n).and_then(|()| {
            let (c, a, b) = (try_pair_col(ae[0], ae[1], scope)?, &args[0], &args[1]); let eq = !a.is_null() && !b.is_null() && cmp_d(a, b, c) == O::Equal;
            Ok(iff!(eq => D::Null => a.clone()))
        }), "CONCAT" => iff!(args.iter().any(D::is_null) => Ok(D::Null) => eval_concat(&args, None, n)),
        "CONCAT_WS" => iff!(args.first().is_none_or(D::is_null) => Ok(D::Null) => {
            let sep = d_cow(&args[0]).unwrap_or_default(); eval_concat(&args[1..], Some(&sep), n)
        }), "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" => req_args(&args, 1, n).and_then(|()|
            unary_nn(&args, |a| Ok(D::Int64(m! { a => D::Bytes(b) => b.len(), _ if n == "LENGTH" => d_str(a).len(),
                _ => d_str(a).chars().count(),
            } as i64)))),
        "LOWER" | "LCASE" => unary_nn(&args, |a| Ok(D::String(d_str(a).to_lowercase()))),
        "UPPER" | "UCASE" => unary_nn(&args, |a| Ok(D::String(d_str(a).to_uppercase()))),
        "TRIM" => unary_nn(&args, |a| Ok(D::String(d_str(a).trim_matches(' ').into()))), "SUBSTRING" | "SUBSTR" => req_args(&args, 2, n)
            .and_then(|()| eval_substring(&args[0], &args[1], args.get(2))),
        "ABS" => unary_nn(&args, |a| m! { a => D::Int64(i) => i.checked_abs().map(D::Int64).ok_or_else(|| oor("ABS(BIGINT) overflow")),
            D::WideDecimal(d) => Ok(D::WideDecimal(Box::new(d.abs()))), D::UInt64(u) => Ok(D::UInt64(*u)),
            D::Float64(f) => Ok(D::Float64(f.abs())), D::Decimal(d) => Ok(D::Decimal(d.abs())), _ => Err(typ("ABS expects numeric")),
        }), "ROUND" => eval_round(&args),
        "FLOOR" | "CEIL" | "CEILING" => req_args(&args, 1, n).and_then(|()| eval_floor_ceil(&args[0], n == "FLOOR", n)),
        "NOW" | "CURRENT_TIMESTAMP" | "UTC_TIMESTAMP" => {
            let p = m! { args.as_slice() => [] => 0u32, [D::Int64(x @ 0..=6)] => *x as u32,
                _ => return Err(sem(format!("{n} precision must be 0..6"))) };
            let u = 10_i64.pow(6 - p);
            let base = if n == "UTC_TIMESTAMP" {
                micros()
            } else {
                crate::session::time_zone().utc_to_local_micros(micros())
            };
            Ok(D::Timestamp(base / u * u))
        }, "UNIX_TIMESTAMP" => {
            crate::mysql_funcs::eval_unix_timestamp_tz_spec(args.first(), &crate::session::time_zone())
        }, "GREATEST" | "LEAST" => {
            ret_if!(args.iter().any(D::is_null)); let (c, it) = (try_fold_ci(ae, scope)?.0, args.into_iter());
            let f = |a: &D, b: &D| cmp_d(a, b, c); Ok(iff!(n == "GREATEST" => it.max_by(f) => it.min_by(f)).unwrap_or(D::Null))
        }, _ => crate::mysql_funcs::eval_extended_fn(n, &args, ae, scope),
    }
}
#[path = "mysql_expr.rs"]
mod mysql;

#[cfg(test)]
mod div_precision_tests {
    use super::*;
    use crate::session::Sessions;
    use simpledb_common::TenantContext;
    use std::time::Duration;

    fn mk_sessions() -> Arc<Sessions> {
        Arc::new(Sessions::new(
            Arc::default(),
            crate::qos::TenantMemRegistry::new(),
        ))
    }

    #[tokio::test]
    async fn div_precision_increment_decimal_and_bigdecimal_branches() {
        let sessions = mk_sessions();
        let t = TenantContext::default_tenant();
        let sid = sessions.open(&t).unwrap();

        sessions
            .run(&t, sid, Duration::from_secs(5), async {
                // Default inc = 4
                let r = eval_arithmetic(&D::Int64(1), &BO::Divide, &D::Int64(2))?;
                assert_eq!(r.to_string_lossy().as_deref(), Some("0.5000"));
                let r = eval_arithmetic(&D::Int64(1), &BO::Divide, &D::Int64(3))?;
                assert_eq!(r.to_string_lossy().as_deref(), Some("0.3333"));
                let r = eval_arithmetic(&D::Int64(2), &BO::Divide, &D::Int64(3))?;
                assert_eq!(r.to_string_lossy().as_deref(), Some("0.6667"));
                // Negative zero canonicalization
                let r = eval_arithmetic(&D::Int64(0), &BO::Divide, &D::Int64(-3))?;
                assert_eq!(r.to_string_lossy().as_deref(), Some("0.0000"));
                let r = eval_arithmetic(&D::Int64(-1), &BO::Divide, &D::Int64(1_000_000))?;
                assert_eq!(r.to_string_lossy().as_deref(), Some("0.0000"));

                // MySQL manual example: 5.05 / 0.014 -> scale 2 + 4 = 6 -> 360.714286
                let r = eval_arithmetic(
                    &D::Decimal("5.05".parse().unwrap()),
                    &BO::Divide,
                    &D::Decimal("0.014".parse().unwrap()),
                )?;
                assert_eq!(r.to_string_lossy().as_deref(), Some("360.714286"));

                // UInt64 / UInt64 honors div_precision_increment = 4
                let r = eval_arithmetic(&D::UInt64(1), &BO::Divide, &D::UInt64(3))?;
                assert_eq!(r.to_string_lossy().as_deref(), Some("0.3333"));

                // inc = 0: half-away-from-zero for both positive and negative
                crate::session::set_div_precision_increment(0)?;
                assert_eq!(
                    eval_arithmetic(&D::Int64(1), &BO::Divide, &D::Int64(2))?
                        .to_string_lossy()
                        .as_deref(),
                    Some("1")
                );
                assert_eq!(
                    eval_arithmetic(&D::Int64(-1), &BO::Divide, &D::Int64(2))?
                        .to_string_lossy()
                        .as_deref(),
                    Some("-1")
                );
                assert_eq!(
                    eval_arithmetic(&D::UInt64(1), &BO::Divide, &D::UInt64(2))?
                        .to_string_lossy()
                        .as_deref(),
                    Some("1")
                );

                // inc = 2: Int64, Decimal, UInt64
                crate::session::set_div_precision_increment(2)?;
                assert_eq!(
                    eval_arithmetic(&D::Int64(1), &BO::Divide, &D::Int64(3))?
                        .to_string_lossy()
                        .as_deref(),
                    Some("0.33")
                );
                assert_eq!(
                    eval_arithmetic(
                        &D::Decimal("1.00".parse().unwrap()),
                        &BO::Divide,
                        &D::Int64(3),
                    )?
                    .to_string_lossy()
                    .as_deref(),
                    Some("0.3333")
                );
                assert_eq!(
                    eval_arithmetic(&D::UInt64(2), &BO::Divide, &D::UInt64(3))?
                        .to_string_lossy()
                        .as_deref(),
                    Some("0.67")
                );

                // BigDecimal fallback when 96-bit Decimal overflows precision: 10^18 / 3 at inc=15 (33 digits)
                crate::session::set_div_precision_increment(15)?;
                let r_big = eval_arithmetic(
                    &D::Int64(1_000_000_000_000_000_000),
                    &BO::Divide,
                    &D::Int64(3),
                )?;
                assert_eq!(
                    r_big.to_string_lossy().as_deref(),
                    Some("333333333333333333.333333333333333")
                );

                // Scale = 28 exact HalfUp vs banker's rounding midpoint check:
                // 1 / (2 * 10^28) = 0.000...05 -> must round HalfUp to 0.000...01
                crate::session::set_div_precision_increment(28)?;
                let two_e28: Decimal = "20000000000000000000000000000".parse().unwrap();
                let r_half = eval_arithmetic(&D::Decimal(Decimal::ONE), &BO::Divide, &D::Decimal(two_e28))?;
                assert_eq!(
                    r_half.to_string_lossy().as_deref(),
                    Some("0.0000000000000000000000000001")
                );

                // Scale = 30 (exceeds 96-bit Decimal's 28dp cap -> WideDecimal) and clamp <= 30
                crate::session::set_div_precision_increment(30)?;
                let r30 = eval_arithmetic(&D::Int64(1), &BO::Divide, &D::Int64(3))?;
                assert_eq!(
                    r30.to_string_lossy().as_deref(),
                    Some("0.333333333333333333333333333333")
                );
                let r30_clamped = eval_arithmetic(
                    &D::Decimal("1.00".parse().unwrap()),
                    &BO::Divide,
                    &D::Int64(3),
                )?;
                assert_eq!(
                    r30_clamped.to_string_lossy().as_deref(),
                    Some("0.333333333333333333333333333333")
                );

                // Float64 stays Float64
                let rf = eval_arithmetic(&D::Float64(1.0), &BO::Divide, &D::Int64(2))?;
                assert_eq!(rf, D::Float64(0.5));
                Ok(())
            })
            .await
            .unwrap();
    }
}
