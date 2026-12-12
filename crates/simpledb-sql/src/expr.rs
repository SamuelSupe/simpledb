use std::cell::Cell; use std::cmp::Ordering; use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock}; use chrono::Utc; use dashmap::DashMap; use rust_decimal::Decimal; use rust_decimal::prelude::ToPrimitive;
use simpledb_common::json_schema::CompiledSchema; use simpledb_common::jsonb::{JsonPath, Jsonb, JsonbRef};
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult, cmp_str_ci};
use sqlparser::ast::{BinaryOperator, CastKind, DataType as SqlDataType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, InTarget, ObjectName, TimezoneInfo, UnaryOperator, Value, WindowType, visit_expressions, visit_expressions_mut};
const MAX_EVAL_EXPR_DEPTH: usize = 512;
thread_local! {
    static EVAL_EXPR_DEPTH: Cell<usize> = const { Cell::new(0) };
}
struct EvalDepthGuard;
impl EvalDepthGuard {
    #[inline]
    fn enter() -> DbResult<Self> {
        EVAL_EXPR_DEPTH.with(|d| {
            let next = d.get() + 1;
            if next > MAX_EVAL_EXPR_DEPTH {
                Err(DbError::SemanticError(format!(
                    "SQL expression evaluation depth exceeds limit ({MAX_EVAL_EXPR_DEPTH})"
                )))
            } else {
                d.set(next);
                Ok(Self)
            }
        })
    }
}
impl Drop for EvalDepthGuard {
    #[inline]
    fn drop(&mut self) {
        EVAL_EXPR_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}
static JSON_PATH_CACHE: OnceLock<DashMap<String, Arc<JsonPath>>> = OnceLock::new();
static JSON_SCHEMA_CACHE: OnceLock<DashMap<String, Arc<CompiledSchema>>> = OnceLock::new();
static IN_SET_MAP: OnceLock<DashMap<u64, Arc<CompiledInSet>>> = OnceLock::new();
static IN_SET_FN_TEMPLATE: OnceLock<sqlparser::ast::Function> = OnceLock::new();
static COL_CI_FN_TEMPLATE: OnceLock<sqlparser::ast::Function> = OnceLock::new();
pub struct CompiledInSet { pub has_null: bool, pub(crate) needs_sql_comparison: bool, pub collation: Collation, pub coercibility: Coercibility, pub vals: Vec<Datum>, ci_set: OnceLock<(Collation, Vec<Datum>)> }
impl CompiledInSet {
    pub fn new(items: Vec<Datum>) -> Arc<Self> { Self::new_with_collation_info(items, (Collation::Utf8mb4Bin, Coercibility::Default)) }
    pub fn new_with_collation(items: Vec<Datum>, collation: Collation) -> Arc<Self> { Self::new_with_collation_info(items, (collation, Coercibility::Column)) }
    pub fn new_with_collation_info(items: Vec<Datum>, (collation, coercibility): (Collation, Coercibility)) -> Arc<Self> {
        let (mut has_null, mut needs_sql_comparison, mut vals) = (false, false, Vec::with_capacity(items.len())); for d in items {
            if d.is_null() { has_null = true; } else { if matches!(d, Datum::Jsonb(_) | Datum::Bool(_)) { needs_sql_comparison = true; } vals.push(d); } }
        vals.sort_unstable(); vals.dedup(); Arc::new(Self { has_null, needs_sql_comparison, collation, coercibility, vals, ci_set: OnceLock::new() }) }
    #[inline] pub fn eval(&self, tv: &Datum, negated: bool, col: Collation) -> Datum {
        if self.vals.is_empty() && !self.has_null { return Datum::Bool(negated); }
        if tv.is_null() { return Datum::Null; }
        let hit = if self.needs_sql_comparison || matches!(tv, Datum::Jsonb(_) | Datum::Bool(_)) { self.vals.iter().any(|iv| cmp_datum_collation(tv, iv, col) == Ordering::Equal) }
        else if col.is_case_insensitive() && tv.as_str().is_some() {
            let (cached_col, ci) = self.ci_set.get_or_init(|| {
                let mut values: Vec<_> = self.vals.iter().map(|d| normalize_datum_for_collation(d, col)).collect();
                values.sort_unstable();
                values.dedup();
                (col, values)
            });
            if *cached_col == col { ci.binary_search(&normalize_datum_for_collation(tv, col)).is_ok() }
            else { self.vals.iter().any(|v| cmp_datum_collation(tv, v, col) == Ordering::Equal) } } else { self.vals.binary_search(tv).is_ok() };
        if hit { Datum::Bool(!negated) } else if self.has_null { Datum::Null } else { Datum::Bool(negated) } } }
#[derive(Default)] pub struct InSetScope(Vec<u64>); impl InSetScope { pub fn new() -> Self { Self(Vec::new()) }
    pub fn register(&mut self, items: Vec<Datum>) -> u64 { self.register_with_collation_info(items, (Collation::Utf8mb4Bin, Coercibility::Default)) }
    pub fn register_with_collation(&mut self, items: Vec<Datum>, collation: Collation) -> u64 { self.register_with_collation_info(items, (collation, Coercibility::Column)) }
    pub fn register_with_collation_info(&mut self, items: Vec<Datum>, info: (Collation, Coercibility)) -> u64 {
        let map = IN_SET_MAP.get_or_init(DashMap::new);
        let set = CompiledInSet::new_with_collation_info(items, info);
        loop {
            let id = uuid::Uuid::new_v4().as_u64_pair().0;
            if id == 0 { continue; }
            if let dashmap::mapref::entry::Entry::Vacant(v) = map.entry(id) {
                v.insert(set);
                self.0.push(id);
                return id;
            }
        }
    } }
impl Drop for InSetScope { fn drop(&mut self) { if let Some(m) = IN_SET_MAP.get() { for id in &self.0 { m.remove(id); } } } }
pub fn lookup_in_set(id: u64) -> Option<Arc<CompiledInSet>> { IN_SET_MAP.get()?.get(&id).map(|e| e.value().clone()) }
pub fn make_in_set_expr(target: Expr, id: u64, negated: bool) -> Expr {
    let mut f = IN_SET_FN_TEMPLATE.get_or_init(|| match crate::row_io::parse_single_expr("__smdb_in_set(0, 0, false)").unwrap().as_ref() { Expr::Function(func) => func.clone(), _ => unreachable!() }).clone();
    if let FunctionArguments::List(ref mut list) = f.args { list.args[0] = FunctionArg::Unnamed(FunctionArgExpr::Expr(target));
        list.args[1] = FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(Value::Number(id.to_string(), false).into())));
        list.args[2] = FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(Value::Boolean(negated).into()))); } Expr::Function(f) }
pub fn wrap_column_collation(expr: Expr, col: Collation) -> Expr {
    if !col.is_case_insensitive() && !matches!(&expr, Expr::Value(v) if matches!(v.value, Value::SingleQuotedString(_) | Value::DoubleQuotedString(_))) { return expr; }
    let mut f = COL_CI_FN_TEMPLATE.get_or_init(|| match crate::row_io::parse_single_expr("__smdb_col_ci(0)").unwrap().as_ref() { Expr::Function(func) => func.clone(), _ => unreachable!() }).clone();
    if let FunctionArguments::List(ref mut list) = f.args {
        list.args[0] = FunctionArg::Unnamed(FunctionArgExpr::Expr(expr));
        if col != Collation::Utf8mb4GeneralCi {
            list.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(Value::SingleQuotedString(col.sql_name().into()).into()))));
        }
    }
    Expr::Function(f)
}
pub fn wrap_explicit_collation(expr: Expr, col: Collation) -> Expr {
    let cname = col.sql_name();
    Expr::Collate {
        expr: Box::new(expr),
        collation: ObjectName(vec![sqlparser::ast::ObjectNamePart::Identifier(Ident::new(cname))]),
    }
}
pub fn parse_in_set_call(expr: &Expr) -> Option<(&Expr, Arc<CompiledInSet>, bool)> { let Expr::Function(f) = expr else { return None; };
    if !object_name_last(&f.name).eq_ignore_ascii_case("__smdb_in_set") { return None; } let args = fn_arg_exprs(&f.args);
    if args.len() != 3 { return None; } let Expr::Value(id_vw) = args[1] else { return None; };
    let Value::Number(id_str, _) = &id_vw.value else { return None; };
    Some((args[0], lookup_in_set(id_str.parse().ok()?)?, matches!(args[2], Expr::Value(vw) if vw.value == Value::Boolean(true)))) }
pub enum CompiledLikePat {
    Ascii { pat: Vec<LikePat<u8>>, ci: bool },
    Unicode { pat: Vec<LikePat<char>>, ci: bool },
}
impl CompiledLikePat {
    pub fn compile(pattern: &str, ci: bool, esc: Option<char>) -> Self {
        if pattern.is_ascii() && esc.is_none_or(|c| c.is_ascii()) {
            Self::Ascii { pat: compile_like_pat(pattern.as_bytes(), b'_', b'%', esc.map(|c| c as u8)), ci }
        } else {
            Self::Unicode { pat: compile_unicode_like_pat(pattern, ci, esc), ci }
        }
    }
    #[inline]
    pub fn matches(&self, text: &str) -> bool {
        match self {
            Self::Ascii { pat, ci } if text.is_ascii() => like_loop(text.as_bytes(), pat, |a, b| if *ci { a.eq_ignore_ascii_case(&b) } else { a == b }),
            Self::Ascii { pat, ci } => {
                let u_pat: Vec<LikePat<char>> = pat.iter().map(|t| match *t { LikePat::Any => LikePat::Any, LikePat::One => LikePat::One, LikePat::Lit(b) => LikePat::Lit(if *ci { (b as char).to_ascii_lowercase() } else { b as char }) }).collect();
                like_loop(&text_like_chars(text, *ci), &u_pat, |a, b| a == b)
            }
            Self::Unicode { pat, ci } => like_loop(&text_like_chars(text, *ci), pat, |a, b| a == b),
        }
    }
}
#[inline] fn text_like_chars(text: &str, ci: bool) -> Vec<char> { if ci { text.chars().flat_map(char::to_lowercase).collect() } else { text.chars().collect() } }
pub enum CompiledPred { ColCmpConst { col: usize, op: BinaryOperator, val: Datum, collation: Collation },
    ColCmpCol { left: usize, op: BinaryOperator, right: usize, collation: Collation },
    ColBetween { col: usize, low: Datum, high: Datum, negated: bool, collation: Collation },
    ColLike { col: usize, pat: CompiledLikePat, negated: bool },
    ColInSet { col: usize, set: Arc<CompiledInSet>, negated: bool, collation: Collation }, ColIsNull { col: usize, negated: bool },
    ConstBool(bool), Not(Box<Self>), And(Box<Self>, Box<Self>), Or(Box<Self>, Box<Self>), }
fn resolve_plain_col(e: &Expr, scope: &RowScope) -> Option<(usize, Collation)> { match e {
        Expr::Identifier(id) => Some((scope.resolve(None, &id.value).ok()?, scope.collation_of(None, &id.value).unwrap_or(Collation::Utf8mb4Bin))),
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let (t, c) = (ids[ids.len() - 2].value.as_str(), ids[ids.len() - 1].value.as_str());
            Some((scope.resolve(Some(t), c).ok()?, scope.collation_of(Some(t), c).unwrap_or(Collation::Utf8mb4Bin))) }
        Expr::Nested(i) => resolve_plain_col(i, scope), _ => None, } }
fn eval_const_lit(e: &Expr) -> Option<Datum> { match e { Expr::Value(vw) => eval_value(&vw.value).ok(),
        Expr::UnaryOp { op: UnaryOperator::Minus, expr: inner } => eval_expr(e, &[], &RowScope::default()).ok().filter(|_| matches!(inner.as_ref(), Expr::Value(_))),
        Expr::Cast { expr: inner, .. } if matches!(inner.as_ref(), Expr::Value(_)) => eval_expr(e, &[], &RowScope::default()).ok(),
        Expr::Nested(i) => eval_const_lit(i), _ => None, } }
impl CompiledPred { pub fn try_compile(expr: &Expr, scope: &RowScope) -> Option<Self> { match expr {
            Expr::Nested(i) => Self::try_compile(i, scope),
            Expr::Value(vw) => eval_value(&vw.value).ok().map(|d| Self::ConstBool(d.as_bool() == Some(true))),
            Expr::IsNull(i) => resolve_plain_col(i, scope).map(|(col, _)| Self::ColIsNull { col, negated: false }),
            Expr::IsNotNull(i) => resolve_plain_col(i, scope).map(|(col, _)| Self::ColIsNull { col, negated: true }),
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => Some(Self::And(Box::new(Self::try_compile(left, scope)?), Box::new(Self::try_compile(right, scope)?))),
            Expr::BinaryOp { left, op: BinaryOperator::Or, right } => Some(Self::Or(Box::new(Self::try_compile(left, scope)?), Box::new(Self::try_compile(right, scope)?))),
            Expr::BinaryOp { left, op: op @ (BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq), right } => {
                if let (Some((col, collation)), Some(val)) = (resolve_plain_col(left, scope), eval_const_lit(right)) { Some(Self::ColCmpConst { col, op: op.clone(), val, collation }) }
                else if let (Some(val), Some((col, collation))) = (eval_const_lit(left), resolve_plain_col(right, scope)) { Some(Self::ColCmpConst { col, op: flip_cmp_op(op), val, collation }) }
                else if let (Some((l, lc)), Some((r, rc))) = (resolve_plain_col(left, scope), resolve_plain_col(right, scope)) { Some(Self::ColCmpCol { left: l, op: op.clone(), right: r, collation: combine_collation(lc, rc) }) }
                else { None }
            }
            Expr::Between { expr: target, negated, low, high } => {
                let (col, collation) = resolve_plain_col(target, scope)?;
                let (lv, hv) = (eval_const_lit(low)?, eval_const_lit(high)?);
                if lv.is_null() || hv.is_null() { return None; }
                Some(Self::ColBetween { col, low: lv, high: hv, negated: *negated, collation })
            }
            Expr::Like { negated, expr: t, pattern: p, escape_char: None, .. } | Expr::ILike { negated, expr: t, pattern: p, escape_char: None, .. } => {
                let (col, collation) = resolve_plain_col(t, scope)?;
                let Datum::String(pat_s) = eval_const_lit(p)? else { return None; };
                if collation == Collation::MysqlGeneralCi { return None; }
                let ci = matches!(expr, Expr::ILike { .. }) || collation.is_case_insensitive();
                Some(Self::ColLike { col, pat: CompiledLikePat::compile(&pat_s, ci, Some('\\')), negated: *negated })
            }
            Expr::In { expr: target, target: InTarget::List(list), negated, .. } => {
            let (col, collation) = resolve_plain_col(target, scope)?;
            let vals: Vec<Datum> = list.iter().map(eval_const_lit).collect::<Option<_>>()?;
            Some(Self::ColInSet { col, set: CompiledInSet::new(vals), negated: *negated, collation }) } _ => {
            let (t, set, negated) = parse_in_set_call(expr)?; let (col, collation) = resolve_plain_col(t, scope)?;
            let eff_col = combine_collation_info((collation, Coercibility::Column), (set.collation, set.coercibility)).0;
            Some(Self::ColInSet { col, set, negated, collation: eff_col }) } } }
    #[inline] pub fn eval(&self, row: &[Datum]) -> DbResult<bool> { Ok(match self { Self::ConstBool(b) => *b,
            Self::ColIsNull { col, negated } => { let n = row.get(*col).is_none_or(Datum::is_null); if *negated { !n } else { n } }
            Self::ColCmpConst { col, op, val, collation } => {
                let Some(lv) = row.get(*col).filter(|lv| !lv.is_null() && !val.is_null()) else { return Ok(false); };
                if matches!(lv, Datum::Jsonb(_)) || matches!(val, Datum::Jsonb(_)) { return Ok(eval_binary_datum(lv, op, val, *collation)?.as_bool() == Some(true)); }
                cmp_ord(cmp_datum_collation(lv, val, *collation), op)
            }
            Self::ColCmpCol { left, op, right, collation } => {
                let (Some(lv), Some(rv)) = (row.get(*left), row.get(*right)) else { return Ok(false); };
                if lv.is_null() || rv.is_null() { return Ok(false); }
                if matches!(lv, Datum::Jsonb(_)) || matches!(rv, Datum::Jsonb(_)) { return Ok(eval_binary_datum(lv, op, rv, *collation)?.as_bool() == Some(true)); }
                cmp_ord(cmp_datum_collation(lv, rv, *collation), op)
            }
            Self::ColBetween { col, low, high, negated, collation } => {
                let Some(tv) = row.get(*col).filter(|v| !v.is_null()) else { return Ok(false); };
                let inside = cmp_datum_collation(tv, low, *collation) != Ordering::Less && cmp_datum_collation(tv, high, *collation) != Ordering::Greater;
                if *negated { !inside } else { inside }
            }
            Self::ColLike { col, pat, negated } => {
                let Some(tv) = row.get(*col).filter(|v| !v.is_null()) else { return Ok(false); };
                let m = match tv { Datum::String(s) => pat.matches(s), o => pat.matches(&o.to_string_lossy().unwrap_or_default()) };
                if *negated { !m } else { m }
            }
            Self::ColInSet { col, set, negated, collation } => set.eval(row.get(*col).unwrap_or(&Datum::Null), *negated, *collation).as_bool() == Some(true),
            Self::Not(a) => !a.eval(row)?,
            Self::And(a, b) => a.eval(row)? && b.eval(row)?, Self::Or(a, b) => a.eval(row)? || b.eval(row)?, }) } }
#[inline] pub fn is_agg_fn_name(s: &str) -> bool { matches!(s, "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG") }
#[inline] pub fn try_resolve_col(e: &Expr, s: &RowScope) -> Option<usize> {
    match e { Expr::Identifier(id) => s.resolve(None, &id.value).ok(), Expr::CompoundIdentifier(ids) if ids.len() >= 2 => s.resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value).ok(), _ => None }
}
pub(crate) fn is_deterministic_expr(e: &Expr) -> bool { visit_expressions(e, |sub| {
        if let Expr::Function(f) = sub {
            let up = object_name_last(&f.name).to_ascii_uppercase();
            if matches!(up.as_str(), "GET_LOCK" | "RELEASE_LOCK" | "UTC_TIMESTAMP" | "NOW" | "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" | "CURDATE" | "CURRENT_DATE" | "SYSDATE" | "UUID" | "RAND" | "RANDOM" | "DATABASE" | "SCHEMA" | "CONNECTION_ID" | "USER")
                || (up == "UNIX_TIMESTAMP" && fn_arg_exprs(&f.args).is_empty())
            { return ControlFlow::Break(()); }
        } ControlFlow::Continue(()) }).is_continue() }
pub fn has_explicit_collate(expr: &Expr) -> bool {
    visit_expressions(expr, |e| if matches!(e, Expr::Collate { .. }) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}
pub fn expr_has_subquery(expr: &Expr) -> bool {
    visit_expressions(expr, |e| if matches!(e, Expr::Subquery(_) | Expr::Exists { .. } | Expr::In { target: InTarget::Subquery(_), .. }) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}
pub fn expr_any_no_subquery(expr: &Expr, pred: &impl Fn(&Expr) -> bool) -> bool {
    if pred(expr) { return true; }
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => false,
        Expr::Tuple(items) => items.iter().any(|e| expr_any_no_subquery(e, pred)),
        Expr::In { expr: inner, target, .. } => expr_any_no_subquery(inner, pred) || matches!(target, InTarget::List(l) if l.iter().any(|e| expr_any_no_subquery(e, pred))),
        Expr::Function(f) => fn_arg_exprs(&f.args).into_iter().any(|e| expr_any_no_subquery(e, pred))
            || f.filter.as_deref().is_some_and(|e| expr_any_no_subquery(e, pred))
            || matches!(&f.over, Some(WindowType::WindowSpec(spec)) if spec.partition_by.iter().any(|e| expr_any_no_subquery(e, pred)) || spec.order_by.iter().any(|o| expr_any_no_subquery(&o.expr, pred))),
        Expr::BinaryOp { left, right, .. } | Expr::RLike { expr: left, pattern: right, .. } | Expr::Like { expr: left, pattern: right, .. } | Expr::ILike { expr: left, pattern: right, .. } => expr_any_no_subquery(left, pred) || expr_any_no_subquery(right, pred),
        Expr::Substring { expr: i, substring_from, substring_for, .. } => expr_any_no_subquery(i, pred) || substring_from.as_deref().is_some_and(|e| expr_any_no_subquery(e, pred)) || substring_for.as_deref().is_some_and(|e| expr_any_no_subquery(e, pred)),
        Expr::Convert { expr: i, .. } | Expr::UnaryOp { expr: i, .. } | Expr::Nested(i) | Expr::Cast { expr: i, .. } | Expr::Collate { expr: i, .. } | Expr::IsNull(i) | Expr::IsNotNull(i) | Expr::IsTrue(i) | Expr::IsFalse(i) | Expr::Floor { expr: i, .. } | Expr::Ceil { expr: i, .. } => expr_any_no_subquery(i, pred),
        Expr::Trim { expr: i, trim_what, .. } => expr_any_no_subquery(i, pred) || trim_what.as_deref().is_some_and(|e| expr_any_no_subquery(e, pred)),
        Expr::Between { expr: t, low, high, .. } => expr_any_no_subquery(t, pred) || expr_any_no_subquery(low, pred) || expr_any_no_subquery(high, pred),
        Expr::Case { operand, conditions, else_result, .. } => operand.as_deref().is_some_and(|e| expr_any_no_subquery(e, pred)) || conditions.iter().any(|c| expr_any_no_subquery(&c.condition, pred) || expr_any_no_subquery(&c.result, pred)) || else_result.as_deref().is_some_and(|e| expr_any_no_subquery(e, pred)),
        _ => false,
    }
}
pub fn expr_visit_no_subquery_mut(expr: &mut Expr, f: &mut impl FnMut(&mut Expr) -> DbResult<bool>) -> DbResult<()> {
    if matches!(expr, Expr::Subquery(_) | Expr::Exists { .. }) || !f(expr)? { return Ok(()); }
    match expr {
        Expr::Tuple(items) => { for item in items { expr_visit_no_subquery_mut(item, f)?; } }
        Expr::In { expr: inner, target, .. } => { expr_visit_no_subquery_mut(inner, f)?; if let InTarget::List(l) = target { for it in l { expr_visit_no_subquery_mut(it, f)?; } } }
        Expr::Function(func) => {
            if let FunctionArguments::List(ref mut list) = func.args { for a in &mut list.args { if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } = a { expr_visit_no_subquery_mut(e, f)?; } } }
            if let Some(ref mut flt) = func.filter { expr_visit_no_subquery_mut(flt, f)?; }
            if let Some(WindowType::WindowSpec(ref mut spec)) = func.over {
                for e in &mut spec.partition_by { expr_visit_no_subquery_mut(e, f)?; }
                for o in &mut spec.order_by { expr_visit_no_subquery_mut(&mut o.expr, f)?; }
            }
        }
        Expr::BinaryOp { left, right, .. } | Expr::RLike { expr: left, pattern: right, .. } | Expr::Like { expr: left, pattern: right, .. } | Expr::ILike { expr: left, pattern: right, .. } => { expr_visit_no_subquery_mut(left, f)?; expr_visit_no_subquery_mut(right, f)?; }
        Expr::Substring { expr: i, substring_from, substring_for, .. } => {
            expr_visit_no_subquery_mut(i, f)?;
            if let Some(x) = substring_from { expr_visit_no_subquery_mut(x, f)?; }
            if let Some(x) = substring_for { expr_visit_no_subquery_mut(x, f)?; }
        }
        Expr::Convert { expr: i, .. } | Expr::UnaryOp { expr: i, .. } | Expr::Nested(i) | Expr::Cast { expr: i, .. } | Expr::Collate { expr: i, .. } | Expr::IsNull(i) | Expr::IsNotNull(i) | Expr::IsTrue(i) | Expr::IsFalse(i) | Expr::Floor { expr: i, .. } | Expr::Ceil { expr: i, .. } => expr_visit_no_subquery_mut(i, f)?,
        Expr::Trim { expr: i, trim_what, .. } => { expr_visit_no_subquery_mut(i, f)?; if let Some(w) = trim_what { expr_visit_no_subquery_mut(w, f)?; } }
        Expr::Between { expr: t, low, high, .. } => { expr_visit_no_subquery_mut(t, f)?; expr_visit_no_subquery_mut(low, f)?; expr_visit_no_subquery_mut(high, f)?; }
        Expr::Case { operand, conditions, else_result, .. } => { if let Some(o) = operand { expr_visit_no_subquery_mut(o, f)?; } for c in conditions { expr_visit_no_subquery_mut(&mut c.condition, f)?; expr_visit_no_subquery_mut(&mut c.result, f)?; } if let Some(e) = else_result { expr_visit_no_subquery_mut(e, f)?; } }
        _ => {}
    }
    Ok(())
}
pub fn expr_contains_agg(expr: &Expr) -> bool {
    expr_any_no_subquery(expr, &|e| matches!(e, Expr::Function(f) if f.over.is_none() && is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())))
}
pub fn get_compiled_json_schema_str(s: &str) -> DbResult<Arc<CompiledSchema>> { let cache = JSON_SCHEMA_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(s) { return Ok(hit.value().clone()); }
    let arc = Arc::new(CompiledSchema::compile(&serde_json::from_str(s).map_err(|e| DbError::InvalidJson(format!("invalid JSON schema: {e}")))?));
    if cache.len() < 4_096 { cache.insert(s.to_string(), arc.clone()); } Ok(arc) }
pub fn get_compiled_json_schema(d: &Datum) -> DbResult<Arc<CompiledSchema>> {
    if let Datum::String(s) = d { return get_compiled_json_schema_str(s); }
    Ok(Arc::new(CompiledSchema::compile(&as_jsonb(d)?.as_ref().to_serde_value()))) }
pub fn datum_to_sql_json_value(d: &Datum) -> serde_json::Value {
    match d {
        Datum::Decimal(dec) => serde_json::from_str(&dec.to_string()).unwrap_or_else(|_| d.to_http_json()),
        Datum::Jsonb(j) => j.as_ref().to_serde_value(),
        other => other.to_http_json(),
    }
}
#[inline] pub fn validate_datum_against_schema(schema: &CompiledSchema, d: &Datum) -> DbResult<Result<(), simpledb_common::json_schema::SchemaValidationError>> {
    match d { Datum::Jsonb(j) => Ok(schema.validate_jsonb(j.as_ref())),
        Datum::String(s) => Ok(schema.validate_value(&serde_json::from_str(s).map_err(|e| DbError::InvalidJson(format!("invalid JSON: {e}")))?)),
        other => Ok(schema.validate_value(&datum_to_sql_json_value(other))), } }
pub fn get_compiled_json_path(raw: &str) -> DbResult<Arc<JsonPath>> { let cache = JSON_PATH_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(raw) { return Ok(hit.value().clone()); } let parsed = Arc::new(JsonPath::parse(raw)?);
    if cache.len() < 16_384 { cache.insert(raw.to_string(), parsed.clone()); } Ok(parsed) }
enum JsonbCow<'a> { Borrowed(&'a Jsonb), Owned(Jsonb) }
impl<'a> JsonbCow<'a> {
    #[inline] fn as_ref(&self) -> JsonbRef<'_> { match self { Self::Borrowed(j) => j.as_ref(), Self::Owned(j) => j.as_ref() } }
    #[inline] fn into_owned(self) -> Jsonb { match self { Self::Borrowed(j) => j.clone(), Self::Owned(j) => j } } }
#[inline] fn as_jsonb(d: &Datum) -> DbResult<JsonbCow<'_>> {
    match d { Datum::Jsonb(j) => Ok(JsonbCow::Borrowed(j)), Datum::String(s) => Ok(JsonbCow::Owned(Jsonb::from_json_str(s)?)), other => Ok(JsonbCow::Owned(Jsonb::from_serde_value(&datum_to_sql_json_value(other)))) }
    }
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)] pub enum Coercibility { Explicit = 0, Column = 1, Default = 2 }
#[derive(Debug, Clone)] pub struct ColumnBinding { pub table_alias: Option<String>, pub col_name: String, pub index: usize, pub collation: Collation }
#[derive(Debug, Clone, Default)] pub struct RowScope { pub bindings: Vec<ColumnBinding> } impl RowScope {
    pub fn from_names(table_alias: Option<String>, names: &[String]) -> Self {
        Self { bindings: names.iter().enumerate().map(|(i, n)| ColumnBinding { table_alias: table_alias.clone(), col_name: n.clone(), index: i, collation: Collation::Utf8mb4Bin }).collect() }
        } pub fn from_names_with_collations(table_alias: Option<String>, cols: &[(String, Collation)]) -> Self {
        Self { bindings: cols.iter().enumerate().map(|(i, (n, c))| ColumnBinding { table_alias: table_alias.clone(), col_name: n.clone(), index: i, collation: *c }).collect() }
        } pub fn resolve(&self, table: Option<&str>, col: &str) -> DbResult<usize> { let mut found = None; for b in &self.bindings {
            if b.col_name.eq_ignore_ascii_case(col) && table.is_none_or(|t| b.table_alias.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(t))) {
            if found.is_some() { return Err(DbError::SemanticError(format!("ambiguous column '{col}'"))); } found = Some(b.index); } }
        found.ok_or_else(|| DbError::ColumnNotFound(table.map_or_else(|| col.to_string(), |t| format!("{t}.{col}")))) }
    pub fn collation_of(&self, table: Option<&str>, col: &str) -> Option<Collation> {
        self.bindings.iter().find(|b| b.col_name.eq_ignore_ascii_case(col) && table.is_none_or(|t| b.table_alias.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(t)))).map(|b| b.collation)
        } }
#[inline] pub fn combine_collation(a: Collation, b: Collation) -> Collation { if a.is_case_insensitive() { a } else { b } }
#[inline] pub fn combine_collation_info(a: (Collation, Coercibility), b: (Collation, Coercibility)) -> (Collation, Coercibility) {
    match a.1.cmp(&b.1) { Ordering::Less => a, Ordering::Greater => b, Ordering::Equal => (combine_collation(a.0, b.0), a.1) } }
#[inline] pub fn normalize_datum_for_collation(d: &Datum, col: Collation) -> Datum {
    match (col, d.as_str()) {
        (Collation::MysqlGeneralCi, Some(s)) => Datum::String(s.trim_end_matches(' ').chars().map(crate::collations::general_weight).collect()),
        (Collation::GbkChineseCi, Some(s)) => Datum::Bytes(crate::collations::gbk_key(s).into()),
        (_, Some(s)) if col.is_case_insensitive() => Datum::String(s.chars().flat_map(char::to_lowercase).collect()),
        _ => d.clone(),
    }
}
#[inline] pub fn cmp_datum_collation(a: &Datum, b: &Datum, col: Collation) -> Ordering {
    match (a,b) {
        (Datum::Bytes(a), Datum::String(b)) => return a.as_ref().cmp(b.as_bytes()),
        (Datum::String(a), Datum::Bytes(b)) => return a.as_bytes().cmp(b.as_ref()),
        _ => {}
    }
    if let (Some(a),Some(b)) = (a.as_str(),b.as_str()) {
        match col {
            Collation::MysqlGeneralCi => return a.trim_end_matches(' ').chars().map(crate::collations::general_weight).cmp(b.trim_end_matches(' ').chars().map(crate::collations::general_weight)),
            Collation::GbkChineseCi => return crate::collations::gbk_key(a).cmp(&crate::collations::gbk_key(b)),
            _ if col.is_case_insensitive() => return cmp_str_ci(a, b),
            _ => {}
        }
    }
    a.cmp_sql(b)
}
pub fn expr_collation_info(expr: &Expr, scope: &RowScope) -> (Collation, Coercibility) { match expr {
        Expr::BinaryOp { op: BinaryOperator::LongArrow, right, .. } => {
            if let Expr::Collate { collation, .. } = right.as_ref() { (Collation::from_name(&collation.to_string()), Coercibility::Explicit) }
            else { (Collation::Utf8mb4Bin, Coercibility::Column) }
        }
        Expr::Cast { data_type: SqlDataType::Binary(_) | SqlDataType::Varbinary(_), .. } => (Collation::Utf8mb4Bin, Coercibility::Explicit),
        Expr::Convert { charset: Some(c), .. } if object_name_last(c).eq_ignore_ascii_case("gbk") => (Collation::GbkChineseCi, Coercibility::Column),
        Expr::Value(v) if matches!(v.value, Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)) => (Collation::MysqlGeneralCi, Coercibility::Default),
        Expr::Collate { collation, .. } => (Collation::from_name(&collation.to_string()), Coercibility::Explicit),
        Expr::Identifier(id) => scope.collation_of(None, &id.value).map_or((Collation::Utf8mb4Bin, Coercibility::Default), |c| (c, Coercibility::Column)),
        Expr::CompoundIdentifier(ids) => {
            let c = if ids.len() >= 2 { scope.collation_of(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value) } else { ids.last().and_then(|i| scope.collation_of(None, &i.value)) };
            c.map_or((Collation::Utf8mb4Bin, Coercibility::Default), |col| (col, Coercibility::Column)) }
        Expr::Nested(inner) => expr_collation_info(inner, scope),
        Expr::Trim { expr: inner, .. } | Expr::Substring { expr: inner, .. } => expr_collation_info(inner, scope),
        Expr::Function(f) => {
            let fname = object_name_last(&f.name).to_ascii_uppercase();
            if fname == "JSON_UNQUOTE" { return (Collation::Utf8mb4Bin, Coercibility::Column); }
            if fname == "__SMDB_COL_CI" {
                let col = match fn_arg_exprs(&f.args).get(1) {
                    Some(Expr::Value(v)) => match &v.value { Value::SingleQuotedString(s) => Collation::from_name(s), _ => Collation::Utf8mb4GeneralCi },
                    _ => Collation::Utf8mb4GeneralCi,
                };
                return (col,Coercibility::Column);
            }
            if matches!(fname.as_str(), "COALESCE" | "IFNULL" | "IF" | "NULLIF" | "LOWER" | "UPPER" | "LCASE" | "UCASE" | "TRIM" | "SUBSTRING" | "SUBSTR" | "MIN" | "MAX" | "GREATEST" | "LEAST" | "CONCAT" | "CONCAT_WS") {
            let args = fn_arg_exprs(&f.args); let slice = if fname == "IF" && args.len() >= 3 { &args[1..3] } else { &args[..] };
            slice.iter().fold((Collation::Utf8mb4Bin, Coercibility::Default), |acc, e| combine_collation_info(acc, expr_collation_info(e, scope)))
            } else { (Collation::Utf8mb4Bin, Coercibility::Default) } }
        Expr::Case { conditions, else_result, .. } => conditions.iter().fold(else_result.as_deref().map_or((Collation::Utf8mb4Bin, Coercibility::Default), |e| expr_collation_info(e, scope)), |acc, cw| combine_collation_info(acc, expr_collation_info(&cw.result, scope))),
        _ => (Collation::Utf8mb4Bin, Coercibility::Default), } }
#[inline] pub fn expr_collation(expr: &Expr, scope: &RowScope) -> Collation { expr_collation_info(expr, scope).0 }
pub fn bind_params_in_expr(expr: &mut Expr, params: &[Datum], cursor: &mut usize) -> DbResult<()> {
    bind_params(expr, params, cursor)
}

// Bind a statement in one traversal. Visiting every subtree once for each
// ancestor was quadratic for long predicates, even with no parameters.
pub(crate) fn bind_params<T: sqlparser::ast::VisitMut>(tree: &mut T, params: &[Datum], cursor: &mut usize) -> DbResult<()> {
    match visit_expressions_mut(tree, |e| {
        if let Expr::Value(vw) = e && let Value::Placeholder(p) = &vw.value {
            let idx = if p == "?" {
                let i = *cursor; *cursor += 1; i
            } else if let Some(n) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok()) {
                let Some(i) = n.checked_sub(1) else {
                    return ControlFlow::Break(DbError::SemanticError(format!("invalid query parameter placeholder '{p}'")));
                };
                i
            } else {
                let i = *cursor; *cursor += 1; i
            };
            let Some(d) = params.get(idx) else { return ControlFlow::Break(DbError::SemanticError(format!("missing query parameter at placeholder index {idx}"))); };
            *e = datum_to_ast_expr(d); } ControlFlow::Continue(())
        }) { ControlFlow::Break(err) => Err(err), ControlFlow::Continue(()) => Ok(()) } }
pub fn datum_to_ast_expr(d: &Datum) -> Expr {
    let num = |neg: bool, s: String| { let lit = Expr::Value(Value::Number(s, false).into()); if neg { Expr::UnaryOp { op: UnaryOperator::Minus, expr: Box::new(lit) } } else { lit } };
    let cast_str = |s: String, dt: SqlDataType| Expr::Cast { kind: CastKind::Cast, expr: Box::new(Expr::Value(Value::SingleQuotedString(s).into())), data_type: dt, format: None };
    match d { Datum::Null => Expr::Value(Value::Null.into()), Datum::Bool(b) => Expr::Value(Value::Boolean(*b).into()),
        Datum::Int64(i64::MIN) => cast_str(i64::MIN.to_string(), SqlDataType::BigInt(None)),
        Datum::Int64(i) => num(*i < 0, i.unsigned_abs().to_string()),
        Datum::Float64(f) => cast_str(f.to_string(), SqlDataType::Double(sqlparser::ast::ExactNumberInfo::None)),
        Datum::UInt64(u) => Expr::Value(Value::Number(u.to_string(), false).into()),
        Datum::Enum(_,v) => Expr::Value(Value::SingleQuotedString(v.clone()).into()),
        Datum::WideDecimal(d) => Expr::Value(Value::Number(d.to_plain_string(), false).into()),
        Datum::Decimal(dec) => cast_str(dec.to_string(), SqlDataType::Decimal(sqlparser::ast::ExactNumberInfo::PrecisionAndScale(29, dec.scale() as i64))),
        Datum::String(s) => Expr::Value(Value::SingleQuotedString(s.clone()).into()),
        Datum::Bytes(b) => Expr::Value(Value::HexStringLiteral(hex::encode(b)).into()),
        Datum::Date(_) => cast_str(d.to_string_lossy().unwrap_or_default(), SqlDataType::Date),
        Datum::Timestamp(_) => cast_str(d.to_string_lossy().unwrap_or_default(), SqlDataType::Timestamp(None, TimezoneInfo::None)),
        Datum::Jsonb(j) => cast_str(j.as_ref().to_json_string(), SqlDataType::JSON), } }
pub fn sql_type_to_data_type(dt: &SqlDataType) -> DbResult<DataType> { match dt {
        SqlDataType::Boolean | SqlDataType::Bool => Ok(DataType::Boolean),
        SqlDataType::TinyInt(_) => Ok(DataType::TinyInt),
        SqlDataType::SmallInt(_) | SqlDataType::Int2(_) => Ok(DataType::SmallInt),
        SqlDataType::Int(_) | SqlDataType::Integer(_) | SqlDataType::Int4(_) | SqlDataType::MediumInt(_) => Ok(DataType::Int),
        SqlDataType::BigInt(_) | SqlDataType::Int8(_) | SqlDataType::Int64 => Ok(DataType::BigInt),
        SqlDataType::TinyIntUnsigned(_) => Ok(DataType::UnsignedTinyInt),
        SqlDataType::SmallIntUnsigned(_) => Ok(DataType::UnsignedSmallInt),
        SqlDataType::IntUnsigned(_) | SqlDataType::IntegerUnsigned(_) => Ok(DataType::UnsignedInt),
        SqlDataType::BigIntUnsigned(_) => Ok(DataType::UnsignedBigInt),
        SqlDataType::Enum(values, None) => {
            let members = values.iter().map(|value| match value {
                sqlparser::ast::EnumMember::Name(s) => Ok(s.trim_end_matches(' ').to_owned()),
                _ => Err(DbError::SemanticError("invalid ENUM member".into())),
            }).collect::<DbResult<Vec<_>>>()?;
            if members.is_empty() || members.len() > u16::MAX as usize {
                return Err(DbError::SemanticError("ENUM must have 1 to 65535 members".into()));
            }
            Ok(DataType::Enum(members))
        }
        SqlDataType::Float(_) | SqlDataType::Real => Ok(DataType::Float),
        SqlDataType::Double(_) | SqlDataType::DoublePrecision | SqlDataType::Float64 => Ok(DataType::Double),
        SqlDataType::Decimal(i) | SqlDataType::Numeric(i) | SqlDataType::Dec(i) => {
            let (precision, scale) = match i {
                sqlparser::ast::ExactNumberInfo::None => (18u8, 2u8),
                sqlparser::ast::ExactNumberInfo::Precision(p) => {
                    if *p == 0 || *p > 38 { return Err(DbError::SemanticError(format!("DECIMAL precision {p} out of range (1..=38)"))); }
                    (*p as u8, 0u8)
                }
                sqlparser::ast::ExactNumberInfo::PrecisionAndScale(p, s) => {
                    if *p == 0 || *p > 38 { return Err(DbError::SemanticError(format!("DECIMAL precision {p} out of range (1..=38)"))); }
                    if *s < 0 || *s > 38 || (*s as u64) > *p { return Err(DbError::SemanticError(format!("DECIMAL scale {s} out of range for precision {p}"))); }
                    (*p as u8, *s as u8)
                }
            };
            Ok(DataType::Decimal { precision, scale }) }
        SqlDataType::Varchar(len) | SqlDataType::Char(len) | SqlDataType::CharacterVarying(len) | SqlDataType::CharVarying(len) =>
        Ok(DataType::Varchar(len.and_then(|l| match l { sqlparser::ast::CharacterLength::IntegerLength { length, .. } => Some(length as u32), _ => None }))),
        SqlDataType::Text | SqlDataType::TinyText | SqlDataType::MediumText | SqlDataType::LongText | SqlDataType::String(_) => Ok(DataType::Text),
        SqlDataType::Blob(_) | SqlDataType::TinyBlob | SqlDataType::MediumBlob | SqlDataType::LongBlob | SqlDataType::Binary(_) | SqlDataType::Varbinary(_) | SqlDataType::Bytea => Ok(DataType::Blob),
        SqlDataType::Timestamp(Some(p),_) | SqlDataType::Datetime(Some(p)) => {
            let p = u8::try_from(*p).ok().filter(|&v| v<=6).ok_or_else(|| DbError::SemanticError("timestamp precision must be 0..6".into()))?;
            Ok(if matches!(dt,SqlDataType::Datetime(_)) { DataType::DateTimeFsp(p) } else { DataType::TimestampFsp(p) })
        }
        SqlDataType::Date => Ok(DataType::Date), SqlDataType::Datetime(_) => Ok(DataType::DateTime),
        SqlDataType::Timestamp(_, _) => Ok(DataType::Timestamp), SqlDataType::JSON | SqlDataType::JSONB => Ok(DataType::Json),
        SqlDataType::Custom(name, _) => match object_name_last(name).to_ascii_uppercase().as_str() {
            "SIGNED" | "UNSIGNED" => Ok(DataType::BigInt), "JSON" | "JSONB" => Ok(DataType::Json),
            "TINYTEXT" | "MEDIUMTEXT" | "LONGTEXT" => Ok(DataType::Text), "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" => Ok(DataType::Blob),
            _ => Err(DbError::Unsupported(format!("unsupported SQL data type: {dt}"))), }, other => {
            let s = other.to_string().to_ascii_uppercase(); if s.starts_with("SIGNED") || s.starts_with("UNSIGNED") { Ok(DataType::BigInt) }
            else if s.starts_with("CHAR") { Ok(DataType::Varchar(None)) }
            else { Err(DbError::Unsupported(format!("unsupported SQL data type: {other}"))) } } } }
pub fn object_name_last(name: &ObjectName) -> String { name.0.last().map(|p| p.to_string().trim_matches('`').trim_matches('"').to_string()).unwrap_or_default() }
pub fn ident_name(ident: &Ident) -> String { ident.value.clone() }
pub fn fn_arg_exprs(args: &FunctionArguments) -> Vec<&Expr> { match args {
        FunctionArguments::List(list) => list.args.iter().filter_map(|a| match a { FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } => Some(e), _ => None }).collect(),
        _ => Vec::new(), } }
pub fn eval_expr(expr: &Expr, row: &[Datum], scope: &RowScope) -> DbResult<Datum> {
    let _depth_guard = EvalDepthGuard::enter()?;
    match expr { Expr::Value(vw) => eval_value(&vw.value),
        Expr::Identifier(id) => Ok(row.get(scope.resolve(None, &id.value)?).cloned().unwrap_or(Datum::Null)),
        Expr::CompoundIdentifier(ids) => {
            let idx = if ids.len() >= 2 { scope.resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value)? }
            else if let Some(last) = ids.last() { scope.resolve(None, &last.value)? }
            else { return Err(DbError::SemanticError("empty compound identifier".into())); };
            Ok(row.get(idx).cloned().unwrap_or(Datum::Null)) }
        Expr::Nested(inner) | Expr::Collate { expr: inner, .. } => eval_expr(inner, row, scope), Expr::UnaryOp { op, expr: inner } => {
            let v = eval_expr(inner, row, scope)?; if v.is_null() { return Ok(Datum::Null); } match op {
            UnaryOperator::Not => Ok(Datum::Bool(!v.as_bool().unwrap_or(false))), UnaryOperator::Plus => Ok(v),
            UnaryOperator::Minus => match v {
            Datum::Int64(i) => Ok(Datum::Int64(i.checked_neg().ok_or_else(|| DbError::DataOutOfRange("integer negation overflow".into()))?)),
            Datum::WideDecimal(d) => Ok(Datum::WideDecimal(-d)), Datum::UInt64(u) => Ok(Datum::Decimal(-Decimal::from(u))),
            Datum::Float64(f) => Ok(Datum::Float64(-f)),
            Datum::Decimal(d) => Ok(Datum::Decimal(d.checked_mul(Decimal::NEGATIVE_ONE).ok_or_else(|| DbError::DataOutOfRange("decimal negation overflow".into()))?)),
            _ => Err(DbError::TypeError(format!("cannot negate {v:?}"))), }, _ => Err(DbError::Unsupported(format!("unary operator {op}"))),
            } } Expr::BinaryOp { left, op, right } => eval_binary_op(left, op, right, row, scope),
        Expr::IsNull(e) => Ok(Datum::Bool(eval_expr(e, row, scope)?.is_null())),
        Expr::IsNotNull(e) => Ok(Datum::Bool(!eval_expr(e, row, scope)?.is_null())),
        Expr::IsTrue(e) => Ok(Datum::Bool(eval_expr(e, row, scope)?.as_bool() == Some(true))),
        Expr::IsFalse(e) => Ok(Datum::Bool(eval_expr(e, row, scope)?.as_bool() == Some(false))),
        Expr::In { expr: target, target: in_target, negated, .. } => {
            let InTarget::List(list) = in_target else { return Err(DbError::Unsupported("unmaterialized IN target".into())); };
            if let Expr::Tuple(fields) = target.as_ref() {
                return mysql::tuple_in(fields, list, *negated, row, scope);
            }
            if list.is_empty() { return Ok(Datum::Bool(*negated)); } let tv = eval_expr(target, row, scope)?;
            if tv.is_null() { return Ok(Datum::Null); } let (tcol, mut has_null) = (expr_collation_info(target, scope), false);
            for item in list { let iv = eval_expr(item, row, scope)?; if iv.is_null() { has_null = true; }
            else if cmp_datum_collation(&tv, &iv, combine_collation_info(tcol, expr_collation_info(item, scope)).0) == Ordering::Equal { return Ok(Datum::Bool(!*negated)); }
            } Ok(if has_null { Datum::Null } else { Datum::Bool(*negated) }) } Expr::Between { expr: target, negated, low, high } => {
            let (tv, lv, hv) = (eval_expr(target, row, scope)?, eval_expr(low, row, scope)?, eval_expr(high, row, scope)?);
            let col = combine_collation_info(expr_collation_info(target, scope), combine_collation_info(expr_collation_info(low, scope), expr_collation_info(high, scope))).0;
            let ge = (!tv.is_null() && !lv.is_null()).then(|| cmp_datum_collation(&tv, &lv, col) != Ordering::Less);
            let le = (!tv.is_null() && !hv.is_null()).then(|| cmp_datum_collation(&tv, &hv, col) != Ordering::Greater);
            Ok(match (ge, le) { (Some(false), _) | (_, Some(false)) => Datum::Bool(*negated), (Some(true), Some(true)) => Datum::Bool(!*negated), _ => Datum::Null })
            } Expr::Like { negated, expr: t, pattern: p, escape_char, .. } | Expr::ILike { negated, expr: t, pattern: p, escape_char, .. } => {
            let ci = matches!(expr, Expr::ILike { .. }) || combine_collation_info(expr_collation_info(t, scope), expr_collation_info(p, scope)).0.is_case_insensitive();
            let esc = match escape_char {
                None => Some('\\'),
                Some(ee) => {
                    let ev = eval_expr(ee, row, scope)?;
                    if ev.is_null() { return Ok(Datum::Null); }
                    let s = ev.to_string_lossy().unwrap_or_default();
                    let mut chars = s.chars();
                    let first = chars.next();
                    if chars.next().is_some() { return Err(DbError::SyntaxError("ESCAPE argument must be a single character".into())); }
                    first
                }
            };
            let (tv, pv) = (eval_expr(t, row, scope)?, eval_expr(p, row, scope)?);
            if tv.is_null() || pv.is_null() { return Ok(Datum::Null); }
            let col = combine_collation_info(expr_collation_info(t, scope), expr_collation_info(p, scope)).0;
            if col == Collation::MysqlGeneralCi {
                let text = tv.to_string_lossy().unwrap_or_default().chars().map(crate::collations::general_weight).collect::<Vec<_>>();
                let pattern = pv.to_string_lossy().unwrap_or_default().chars().collect::<Vec<_>>();
                let tokens = compile_like_pat(&pattern,'_','%',esc);
                let m = like_loop(&text, &tokens, |a,b| crate::collations::general_weight(a) == b);
                return Ok(Datum::Bool(m != *negated));
            }
            let m = sql_like_match_escape(&tv.to_string_lossy().unwrap_or_default(), &pv.to_string_lossy().unwrap_or_default(), ci, esc);
            Ok(Datum::Bool(if *negated { !m } else { m })) }
        Expr::Convert { expr, charset: Some(charset), .. } if object_name_last(charset).eq_ignore_ascii_case("gbk") => {
            let value = eval_expr(expr, row, scope)?;
            Ok(match value.to_string_lossy() {
                None => Datum::Null,
                Some(text) => Datum::String(crate::collations::gbk_text(&text)),
            })
        }
        Expr::RLike { negated, expr, pattern, .. } => {
            let value = eval_expr(expr, row, scope)?;
            let pattern_value = eval_expr(pattern, row, scope)?;
            let (Some(value), Some(pattern_text)) = (value.to_string_lossy(), pattern_value.to_string_lossy()) else { return Ok(Datum::Null) };
            let ci = combine_collation_info(expr_collation_info(expr, scope), expr_collation_info(pattern, scope)).0.is_case_insensitive();
            let re = mysql::compiled_regex(pattern_text, ci)?;
            Ok(Datum::Bool(re.is_match(&value) != *negated))
        }
        Expr::Cast { expr: inner, data_type, .. } => eval_expr(inner, row, scope)?.cast_to(&sql_type_to_data_type(data_type)?),
        Expr::Case { operand, conditions, else_result, .. } => {
            let op_val = match operand { Some(op) => Some((eval_expr(op, row, scope)?, expr_collation_info(op, scope))), None => None };
            for cw in conditions { let cv = eval_expr(&cw.condition, row, scope)?; let ok = match &op_val {
            Some((ov, ocol)) => !ov.is_null() && !cv.is_null() && cmp_datum_collation(ov, &cv, combine_collation_info(*ocol, expr_collation_info(&cw.condition, scope)).0) == Ordering::Equal,
            None => cv.as_bool() == Some(true), }; if ok { return eval_expr(&cw.result, row, scope); } }
            match else_result { Some(e) => eval_expr(e, row, scope), None => Ok(Datum::Null) } }
        Expr::Substring { expr: inner, substring_from, substring_for, .. } => {
            let (s_val, from_val) = (eval_expr(inner, row, scope)?, match substring_from { Some(e) => eval_expr(e, row, scope)?, None => Datum::Int64(1) });
            let for_val = match substring_for { Some(e) => Some(eval_expr(e, row, scope)?), None => None };
            eval_substring(&s_val, &from_val, for_val.as_ref()) }
        Expr::Floor { expr: inner, .. } => eval_floor_ceil(&eval_expr(inner, row, scope)?, true, "FLOOR"),
        Expr::Ceil { expr: inner, .. } => eval_floor_ceil(&eval_expr(inner, row, scope)?, false, "CEIL"),
        Expr::Trim { expr: inner, trim_where, trim_what, .. } => {
            let v = eval_expr(inner, row, scope)?;
            if v.is_null() { return Ok(Datum::Null); }
            let s = v.to_string_lossy().unwrap_or_default();
            let what_s = match trim_what {
                Some(w) => {
                    let wv = eval_expr(w, row, scope)?;
                    if wv.is_null() { return Ok(Datum::Null); }
                    Some(wv.to_string_lossy().unwrap_or_default())
                }
                None => None,
            };
            let trimmed = match (trim_where, what_s.as_deref()) {
                (Some(sqlparser::ast::TrimWhereField::Leading), Some(w)) => s.trim_start_matches(w),
                (Some(sqlparser::ast::TrimWhereField::Trailing), Some(w)) => s.trim_end_matches(w),
                (_, Some(w)) => s.trim_start_matches(w).trim_end_matches(w),
                (Some(sqlparser::ast::TrimWhereField::Leading), None) => s.trim_start(),
                (Some(sqlparser::ast::TrimWhereField::Trailing), None) => s.trim_end(),
                (_, None) => s.trim(),
            };
            Ok(Datum::String(trimmed.to_string()))
        }
        Expr::Function(func) => eval_function(func, row, scope),
        other => Err(DbError::Unsupported(format!("unsupported expression: {other}"))), } }
pub fn eval_predicate(expr: &Expr, row: &[Datum], scope: &RowScope) -> DbResult<bool> { Ok(eval_expr(expr, row, scope)?.as_bool() == Some(true)) }
fn eval_value(val: &Value) -> DbResult<Datum> { match val { Value::Null => Ok(Datum::Null), Value::Boolean(b) => Ok(Datum::Bool(*b)),
        Value::Number(n, _) => {
            if let Ok(i) = n.parse::<i64>() { return Ok(Datum::Int64(i)); }
            if !n.contains(['e','E']) {
                if let Ok(d) = Decimal::from_str_exact(n) { return Ok(Datum::Decimal(d)); }
                if let Ok(d) = n.parse::<bigdecimal::BigDecimal>() { return Ok(Datum::WideDecimal(d)); }
            }
            n.parse::<f64>().map(Datum::Float64).map_err(|_| DbError::SyntaxError(format!("invalid numeric literal: {n}")))
        },
        Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(Datum::String(s.clone())),
        Value::HexStringLiteral(h) => hex::decode(h).map(|b| Datum::Bytes(b.into())).map_err(|e| DbError::SyntaxError(format!("invalid hex literal: {e}"))),
        other => Err(DbError::Unsupported(format!("literal value: {other:?}"))), } }
fn cmp_ord(ord: Ordering, op: &BinaryOperator) -> bool {
    match op { BinaryOperator::Eq => ord == Ordering::Equal, BinaryOperator::NotEq => ord != Ordering::Equal, BinaryOperator::Lt => ord == Ordering::Less, BinaryOperator::LtEq => ord != Ordering::Greater, BinaryOperator::Gt => ord == Ordering::Greater, BinaryOperator::GtEq => ord != Ordering::Less, _ => false }
    }
fn flip_cmp_op(op: &BinaryOperator) -> BinaryOperator {
    match op { BinaryOperator::Lt => BinaryOperator::Gt, BinaryOperator::LtEq => BinaryOperator::GtEq, BinaryOperator::Gt => BinaryOperator::Lt, BinaryOperator::GtEq => BinaryOperator::LtEq, o => o.clone() }
    }
fn try_cmp_json_array_scalar(lv: &Datum, op: &BinaryOperator, rv: &Datum) -> Option<bool> {
    if !matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq) { return None; }
    let (arr_jb, scalar, eff_op) = match (lv, rv) {
        (Datum::Jsonb(j), other) if j.as_ref().array_len().is_some() && !matches!(other, Datum::Jsonb(oj) if oj.as_ref().array_len().is_some()) => (j, other, op.clone()),
        (other, Datum::Jsonb(j)) if j.as_ref().array_len().is_some() && !matches!(other, Datum::Jsonb(oj) if oj.as_ref().array_len().is_some()) => (j, other, flip_cmp_op(op)),
        _ => return None, };
    let cmp_target = match scalar { Datum::Jsonb(sj) => sj.as_ref().to_datum(), Datum::String(s) => Jsonb::from_json_str(s).map_or_else(|_| scalar.clone(), |jb| jb.as_ref().to_datum()), o => o.clone() };
    if matches!(eff_op, BinaryOperator::NotEq) { return Some(!arr_jb.as_ref().array_iter().any(|e| { let d = e.to_datum(); !d.is_null() && d.cmp_sql(&cmp_target) == Ordering::Equal })); }
    Some(arr_jb.as_ref().array_iter().any(|e| { let d = e.to_datum(); !d.is_null() && cmp_ord(d.cmp_sql(&cmp_target), &eff_op) })) }
pub fn eval_binary_datum(lv: &Datum, op: &BinaryOperator, rv: &Datum, eff_col: Collation) -> DbResult<Datum> { match op {
        BinaryOperator::And => { let (l, r) = (lv.as_bool(), rv.as_bool()); return Ok(if l == Some(false) || r == Some(false) { Datum::Bool(false) } else if l == Some(true) && r == Some(true) { Datum::Bool(true) } else { Datum::Null }); }
        BinaryOperator::Or => { let (l, r) = (lv.as_bool(), rv.as_bool()); return Ok(if l == Some(true) || r == Some(true) { Datum::Bool(true) } else if l == Some(false) && r == Some(false) { Datum::Bool(false) } else { Datum::Null }); }
        BinaryOperator::Spaceship => {
            return Ok(Datum::Bool(match (lv.is_null(), rv.is_null()) {
                (true, true) => true,
                (true, false) | (false, true) => false,
                (false, false) => try_cmp_json_array_scalar(lv, &BinaryOperator::Eq, rv)
                    .unwrap_or_else(|| cmp_datum_collation(lv, rv, eff_col) == Ordering::Equal),
            }));
        }
        BinaryOperator::Arrow | BinaryOperator::LongArrow => return eval_json_arrow(lv, rv, matches!(op, BinaryOperator::LongArrow)),
        _ => {} }
    if lv.is_null() || rv.is_null() { return Ok(Datum::Null); }
    if let Some(m) = try_cmp_json_array_scalar(lv, op, rv) { return Ok(Datum::Bool(m)); } match op {
        BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq => Ok(Datum::Bool(cmp_ord(cmp_datum_collation(lv, rv, eff_col), op))),
        BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply | BinaryOperator::Divide | BinaryOperator::Modulo => eval_arithmetic(lv, op, rv),
        BinaryOperator::StringConcat => Ok(Datum::String(format!("{}{}", lv.to_string_lossy().unwrap_or_default(), rv.to_string_lossy().unwrap_or_default()))),
        _ => Err(DbError::Unsupported(format!("binary operator {op}"))), } }
fn eval_binary_op(left: &Expr, op: &BinaryOperator, right: &Expr, row: &[Datum], scope: &RowScope) -> DbResult<Datum> {
    if matches!(op, BinaryOperator::And | BinaryOperator::Or) { let is_or = matches!(op, BinaryOperator::Or);
        let l = eval_expr(left, row, scope)?.as_bool(); if l == Some(is_or) { return Ok(Datum::Bool(is_or)); }
        let r = eval_expr(right, row, scope)?.as_bool();
        return Ok(if r == Some(is_or) { Datum::Bool(is_or) } else if l == Some(!is_or) && r == Some(!is_or) { Datum::Bool(!is_or) } else { Datum::Null });
        } let (lv, rv) = (eval_expr(left, row, scope)?, eval_expr(right, row, scope)?);
    eval_binary_datum(&lv, op, &rv, combine_collation_info(expr_collation_info(left, scope), expr_collation_info(right, scope)).0) }
pub fn eval_arithmetic(lv: &Datum, op: &BinaryOperator, rv: &Datum) -> DbResult<Datum> { match (lv, rv) {
        (Datum::Int64(a), Datum::Int64(b)) => match op {
            BinaryOperator::Plus => a.checked_add(*b).map(Datum::Int64).ok_or_else(|| DbError::DataOutOfRange("BIGINT addition overflow".into())),
            BinaryOperator::Minus => a.checked_sub(*b).map(Datum::Int64).ok_or_else(|| DbError::DataOutOfRange("BIGINT subtraction overflow".into())),
            BinaryOperator::Multiply => a.checked_mul(*b).map(Datum::Int64).ok_or_else(|| DbError::DataOutOfRange("BIGINT multiplication overflow".into())),
            BinaryOperator::Divide => if *b == 0 { Err(DbError::DivisionByZero) } else { Ok(Datum::Float64(*a as f64 / *b as f64)) },
            BinaryOperator::Modulo => if *b == 0 { Err(DbError::DivisionByZero) } else { a.checked_rem(*b).map(Datum::Int64).ok_or_else(|| DbError::DataOutOfRange("BIGINT modulo overflow".into())) },
            _ => unreachable!(), },
        (Datum::Float64(_), _) | (_, Datum::Float64(_)) => {
            let (a, b) = (lv.as_f64().ok_or_else(|| DbError::TypeError(format!("non-numeric operand {lv:?}")))?, rv.as_f64().ok_or_else(|| DbError::TypeError(format!("non-numeric operand {rv:?}")))?);
            match op {
            BinaryOperator::Plus => Ok(Datum::Float64(a + b)), BinaryOperator::Minus => Ok(Datum::Float64(a - b)), BinaryOperator::Multiply => Ok(Datum::Float64(a * b)),
            BinaryOperator::Divide => if b == 0.0 { Err(DbError::DivisionByZero) } else { Ok(Datum::Float64(a / b)) },
            BinaryOperator::Modulo => if b == 0.0 { Err(DbError::DivisionByZero) } else { Ok(Datum::Float64(a % b)) }, _ => unreachable!(),
            } }
        (Datum::WideDecimal(_), _) | (_, Datum::WideDecimal(_)) | (Datum::UInt64(_), _) | (_, Datum::UInt64(_)) => {
            let a = lv.as_big_decimal().ok_or_else(|| DbError::TypeError("numeric operand required".into()))?;
            let b = rv.as_big_decimal().ok_or_else(|| DbError::TypeError("numeric operand required".into()))?;
            if b == 0 && matches!(op, BinaryOperator::Divide | BinaryOperator::Modulo) { return Err(DbError::DivisionByZero); }
            let d = match op { BinaryOperator::Plus => a+b, BinaryOperator::Minus => a-b, BinaryOperator::Multiply => a*b,
                BinaryOperator::Divide => (a/b).round(38).normalized(), BinaryOperator::Modulo => a%b, _ => return Err(DbError::Unsupported(op.to_string())) };
            Ok(Datum::exact_decimal(d))
        }
        (Datum::Decimal(_), _) | (_, Datum::Decimal(_)) => {
            let (a, b) = (lv.as_decimal().ok_or_else(|| DbError::TypeError("non-numeric operand".into()))?, rv.as_decimal().ok_or_else(|| DbError::TypeError("non-numeric operand".into()))?);
            match op {
            BinaryOperator::Plus => a.checked_add(b).map(Datum::Decimal).ok_or_else(|| DbError::DataOutOfRange("DECIMAL addition overflow".into())),
            BinaryOperator::Minus => a.checked_sub(b).map(Datum::Decimal).ok_or_else(|| DbError::DataOutOfRange("DECIMAL subtraction overflow".into())),
            BinaryOperator::Multiply => a.checked_mul(b).map(Datum::Decimal).ok_or_else(|| DbError::DataOutOfRange("DECIMAL multiplication overflow".into())),
            BinaryOperator::Divide => if b.is_zero() { Err(DbError::DivisionByZero) } else { a.checked_div(b).map(Datum::Decimal).ok_or_else(|| DbError::DataOutOfRange("DECIMAL division overflow".into())) },
            BinaryOperator::Modulo => if b.is_zero() { Err(DbError::DivisionByZero) } else { a.checked_rem(b).map(Datum::Decimal).ok_or_else(|| DbError::DataOutOfRange("DECIMAL modulo overflow".into())) },
            _ => unreachable!(), } } _ => {
            let (a, b) = (lv.as_f64().ok_or_else(|| DbError::TypeError(format!("non-numeric operand {lv:?}")))?, rv.as_f64().ok_or_else(|| DbError::TypeError(format!("non-numeric operand {rv:?}")))?);
            match op {
            BinaryOperator::Plus => Ok(Datum::Float64(a + b)), BinaryOperator::Minus => Ok(Datum::Float64(a - b)), BinaryOperator::Multiply => Ok(Datum::Float64(a * b)),
            BinaryOperator::Divide => if b == 0.0 { Err(DbError::DivisionByZero) } else { Ok(Datum::Float64(a / b)) },
            BinaryOperator::Modulo => if b == 0.0 { Err(DbError::DivisionByZero) } else { Ok(Datum::Float64(a % b)) }, _ => unreachable!(),
            } } } }
fn eval_json_arrow(doc: &Datum, path_d: &Datum, unquote: bool) -> DbResult<Datum> {
    if doc.is_null() || path_d.is_null() { return Ok(Datum::Null); }
    let (jsonb, path) = (as_jsonb(doc)?, get_compiled_json_path(path_d.as_str().ok_or_else(|| DbError::InvalidJson("JSON path must be a string".into()))?)?);
    if !path.has_wildcard { let Some(node) = jsonb.as_ref().get_by_simple_path(&path) else { return Ok(Datum::Null); };
        Ok(if unquote { Datum::String(node.unquote()) } else { Datum::Jsonb(node.to_owned_jsonb()) }) } else {
        let Some(ex) = jsonb.as_ref().try_extract_path(&path)? else { return Ok(Datum::Null); };
        Ok(if unquote { Datum::String(ex.as_ref().unquote()) } else { Datum::Jsonb(ex) }) } }
pub fn datum_to_jsonb(d: &Datum) -> DbResult<Jsonb> { Ok(as_jsonb(d)?.into_owned()) }
pub fn datum_to_jsonb_value(d: &Datum) -> Jsonb { match d { Datum::Jsonb(j) => j.clone(), Datum::Null => Jsonb::null(), o => Jsonb::from_serde_value(&datum_to_sql_json_value(o)) } }
fn json_sub_opt(args: &[Datum], name: &str) -> DbResult<Option<Jsonb>> {
    let Some(a) = args.first() else { return Err(DbError::SemanticError(format!("{name} requires doc"))); };
    if a.is_null() { return Ok(None); } let doc = as_jsonb(a)?;
    match args.get(1) {
        Some(p) if p.is_null() => Ok(None),
        Some(p) => doc.as_ref().try_extract_path(&*get_compiled_json_path(p.as_str().ok_or_else(|| DbError::InvalidJson("path must be string".into()))?)?),
        None => Ok(Some(doc.into_owned())),
    }
    }
fn eval_substring(s: &Datum, from: &Datum, len: Option<&Datum>) -> DbResult<Datum> {
    if s.is_null() || from.is_null() || len.is_some_and(Datum::is_null) { return Ok(Datum::Null); }
    let (chars, pos): (Vec<char>, _) = (s.to_string_lossy().unwrap_or_default().chars().collect(), from.as_i64().unwrap_or(1));
    if pos == 0 { return Ok(Datum::String(String::new())); }
    let s_idx = if pos > 0 {
        usize::try_from(pos - 1).unwrap_or(chars.len())
    } else {
        let back = pos.unsigned_abs();
        if back > chars.len() as u64 { return Ok(Datum::String(String::new())); }
        chars.len() - back as usize
    };
    if s_idx >= chars.len() { return Ok(Datum::String(String::new())); }
    let end = match len { None => chars.len(), Some(l) => { let t = l.as_i64().unwrap_or(0); if t <= 0 { s_idx } else { s_idx.saturating_add(usize::try_from(t).unwrap_or(chars.len())).min(chars.len()) } } };
    Ok(Datum::String(chars[s_idx..end].iter().collect())) }
fn eval_function(func: &sqlparser::ast::Function, row: &[Datum], scope: &RowScope) -> DbResult<Datum> {
    let (name, arg_exprs) = (object_name_last(&func.name).to_ascii_uppercase(), fn_arg_exprs(&func.args));
    if name == "__SMDB_COL_CI" && (1..=2).contains(&arg_exprs.len()) { return eval_expr(arg_exprs[0], row, scope); }
    if name == "__SMDB_IN_SET" && arg_exprs.len() == 3 && let Expr::Value(id_vw) = arg_exprs[1] && let Value::Number(id_s, _) = &id_vw.value && let Ok(id) = id_s.parse::<u64>() && let Some(set) = lookup_in_set(id) {
        let eff_col = combine_collation_info(expr_collation_info(arg_exprs[0], scope), (set.collation, set.coercibility)).0;
        return Ok(set.eval(&eval_expr(arg_exprs[0], row, scope)?, matches!(arg_exprs[2], Expr::Value(vw) if vw.value == Value::Boolean(true)), eff_col));
        }
    match name.as_str() {
        "IF" => {
            if arg_exprs.len() < 3 { return Err(DbError::SemanticError("IF requires at least 3 arguments".into())); }
            let cond = eval_expr(arg_exprs[0], row, scope)?;
            return eval_expr(if cond.as_bool() == Some(true) { arg_exprs[1] } else { arg_exprs[2] }, row, scope);
        }
        "IFNULL" => {
            if arg_exprs.len() < 2 { return Err(DbError::SemanticError("IFNULL requires at least 2 arguments".into())); }
            let first = eval_expr(arg_exprs[0], row, scope)?;
            return if first.is_null() { eval_expr(arg_exprs[1], row, scope) } else { Ok(first) };
        }
        "COALESCE" => {
            for e in &arg_exprs {
                let v = eval_expr(e, row, scope)?;
                if !v.is_null() { return Ok(v); }
            }
            return Ok(Datum::Null);
        }
        _ => {}
    }
    let args: Vec<Datum> = arg_exprs.iter().map(|e| eval_expr(e, row, scope)).collect::<DbResult<_>>()?;
    let req = |min: usize| (args.len() >= min).then_some(()).ok_or_else(|| DbError::SemanticError(format!("{name} requires at least {min} arguments")));
    let str_path = |d: &Datum| get_compiled_json_path(d.as_str().ok_or_else(|| DbError::InvalidJson("JSON path must be string".into()))?);
    match name.as_str() {
        "GET_LOCK" | "RELEASE_LOCK" => crate::session::named_lock(name == "GET_LOCK", &args),
        "JSON_SEARCH" => mysql::json_search(&args),
        "JSON_QUOTE" => match args.as_slice() {
            [Datum::Null] => Ok(Datum::Null),
            [Datum::String(s)] => Ok(Datum::String(serde_json::Value::String(s.clone()).to_string())),
            _ => Err(DbError::TypeError("JSON_QUOTE requires one string".into())),
        },
        "HEX" => match args.as_slice() {
            [Datum::Null] => Ok(Datum::Null),
            [Datum::Bytes(b)] => Ok(Datum::String(hex::encode_upper(b))),
            [Datum::String(s)] => Ok(Datum::String(hex::encode_upper(s))),
            [v] => v.as_i64().map(|n| n as u64).or_else(|| v.as_decimal()?.to_u64()).map(|n| Datum::String(format!("{n:X}"))).ok_or_else(|| DbError::TypeError("invalid HEX argument".into())),
            _ => Err(DbError::SemanticError("HEX requires one argument".into())),
        },
        "LOCATE" => {
            req(2)?;
            let col = combine_collation_info(expr_collation_info(arg_exprs[0], scope), expr_collation_info(arg_exprs[1], scope)).0;
            mysql::locate(&args, col.is_case_insensitive())
        }
        "JSON_SCHEMA_VALID" => { req(2)?; if args[0].is_null() || args[1].is_null() { Ok(Datum::Null) } else { Ok(Datum::Bool(validate_datum_against_schema(get_compiled_json_schema(&args[0])?.as_ref(), &args[1])?.is_ok())) } }
        "JSON_SCHEMA_VALIDATION_REPORT" => { req(2)?; if args[0].is_null() || args[1].is_null() { return Ok(Datum::Null); }
            let report = match validate_datum_against_schema(get_compiled_json_schema(&args[0])?.as_ref(), &args[1])? {
            Ok(()) => serde_json::json!({ "valid": true }),
            Err(e) => serde_json::json!({ "valid": false, "reason": e.message, "schema-failed-keyword": e.keyword, "document-location": e.path }),
            }; Ok(Datum::Jsonb(Jsonb::from_serde_value(&report))) }
        "COALESCE" => Ok(args.into_iter().find(|a| !a.is_null()).unwrap_or(Datum::Null)),
        "IFNULL" => { req(2)?; Ok(if args[0].is_null() { args[1].clone() } else { args[0].clone() }) } "NULLIF" => { req(2)?;
            let col = combine_collation_info(expr_collation_info(arg_exprs[0], scope), expr_collation_info(arg_exprs[1], scope)).0;
            Ok(if !args[0].is_null() && !args[1].is_null() && cmp_datum_collation(&args[0], &args[1], col) == Ordering::Equal { Datum::Null } else { args[0].clone() })
            } "IF" => { req(3)?; Ok(if args[0].as_bool() == Some(true) { args[1].clone() } else { args[2].clone() }) }
        "CONCAT" => Ok(if args.iter().any(Datum::is_null) { Datum::Null } else { Datum::String(args.iter().filter_map(Datum::to_string_lossy).collect()) }),
        "CONCAT_WS" => { if args.first().is_none_or(Datum::is_null) { return Ok(Datum::Null); }
            Ok(Datum::String(args[1..].iter().filter(|a| !a.is_null()).filter_map(Datum::to_string_lossy).collect::<Vec<_>>().join(&args[0].to_string_lossy().unwrap_or_default())))
            } "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" => { req(1)?; if args[0].is_null() { return Ok(Datum::Null); }
            if let Datum::Bytes(bytes) = &args[0] { return Ok(Datum::Int64(bytes.len() as i64)); }
            let s = args[0].to_string_lossy().unwrap_or_default();
            Ok(Datum::Int64(if name == "LENGTH" { s.len() } else { s.chars().count() } as i64)) }
        "LOWER" | "LCASE" => Ok(args.first().and_then(|a| (!a.is_null()).then(|| Datum::String(a.to_string_lossy().unwrap_or_default().to_lowercase()))).unwrap_or(Datum::Null)),
        "UPPER" | "UCASE" => Ok(args.first().and_then(|a| (!a.is_null()).then(|| Datum::String(a.to_string_lossy().unwrap_or_default().to_uppercase()))).unwrap_or(Datum::Null)),
        "TRIM" => Ok(args.first().and_then(|a| (!a.is_null()).then(|| Datum::String(a.to_string_lossy().unwrap_or_default().trim().to_string()))).unwrap_or(Datum::Null)),
        "SUBSTRING" | "SUBSTR" => { req(2)?; eval_substring(&args[0], &args[1], args.get(2)) }
        "ABS" => match args.first().cloned().unwrap_or(Datum::Null) {
            Datum::Null => Ok(Datum::Null), Datum::Int64(i) => i.checked_abs().map(Datum::Int64).ok_or_else(|| DbError::DataOutOfRange("ABS(BIGINT) overflow".into())),
            Datum::WideDecimal(d) => Ok(Datum::WideDecimal(d.abs())), Datum::UInt64(u) => Ok(Datum::UInt64(u)),
            Datum::Float64(f) => Ok(Datum::Float64(f.abs())), Datum::Decimal(d) => Ok(Datum::Decimal(d.abs())), _ => Err(DbError::TypeError("ABS expects numeric".into())),
            }, "ROUND" => {
            let a = args.first().cloned().unwrap_or(Datum::Null);
            if a.is_null() { return Ok(Datum::Null); }
            let dp = match args.get(1) {
                None => 0i64,
                Some(Datum::Null) => return Ok(Datum::Null),
                Some(v) => v.as_i64().ok_or_else(|| DbError::TypeError("ROUND precision expects integer".into()))?,
            };
            if let Datum::WideDecimal(d) = &a {
                return Ok(Datum::WideDecimal(d.with_scale_round(dp.clamp(-65, 65), bigdecimal::RoundingMode::HalfUp)));
            }
            if let Some(d) = a.as_decimal() {
                if dp >= 0 {
                    Ok(Datum::Decimal(d.round_dp(dp.min(28) as u32)))
                } else {
                    let shift = dp.unsigned_abs();
                    if shift >= 29 {
                        Ok(Datum::Decimal(Decimal::ZERO))
                    } else {
                        let factor = Decimal::from(10i128.pow(shift as u32));
                        let rounded = (d / factor).round_dp(0);
                        rounded.checked_mul(factor).map(Datum::Decimal).ok_or_else(|| DbError::DataOutOfRange("ROUND(DECIMAL) overflow".into()))
                    }
                }
            } else if let Some(f) = a.as_f64() {
                if !f.is_finite() { return Ok(Datum::Float64(f)); }
                if dp >= 0 {
                    if dp > 300 { Ok(Datum::Float64(f)) } else { let k = 10f64.powi(dp as i32); let v = (f * k).round() / k; Ok(Datum::Float64(if v.is_finite() { v } else { f })) }
                } else {
                    let shift = dp.unsigned_abs();
                    if shift > 308 { Ok(Datum::Float64(0.0)) } else { let k = 10f64.powi(shift as i32); Ok(Datum::Float64((f / k).round() * k)) }
                }
            } else { Err(DbError::TypeError("ROUND expects numeric".into())) }
        }
        "FLOOR" | "CEIL" | "CEILING" => {
            req(1)?;
            eval_floor_ceil(&args[0], name == "FLOOR", &name)
        }
        "NOW" | "CURRENT_TIMESTAMP" | "UTC_TIMESTAMP" => {
            let precision = match args.as_slice() {
                [] => 0,
                [Datum::Int64(n @ 0..=6)] => *n as u32,
                _ => return Err(DbError::SemanticError(format!("{name} precision must be 0..6"))),
            };
            let unit = 10_i64.pow(6 - precision);
            let micros = crate::qos::STATEMENT_MICROS.try_with(|&us| us).unwrap_or_else(|_| Utc::now().timestamp_micros());
            Ok(Datum::Timestamp(micros / unit * unit))
        }
        "UNIX_TIMESTAMP" => match args.first() {
            None => Ok(Datum::Int64(Utc::now().timestamp())),
            Some(Datum::Null) => Ok(Datum::Null),
            Some(v) => {
                let Datum::Timestamp(us) = v.cast_to(&DataType::Timestamp)? else { unreachable!() };
                Ok(Datum::Int64(us.div_euclid(1_000_000)))
            }
        }, "GREATEST" | "LEAST" => {
            if args.iter().any(Datum::is_null) { return Ok(Datum::Null); }
            let col = arg_exprs.iter().fold((Collation::Utf8mb4Bin, Coercibility::Default), |acc, e| combine_collation_info(acc, expr_collation_info(e, scope))).0;
            Ok(if name == "GREATEST" { args.into_iter().max_by(|a, b| cmp_datum_collation(a, b, col)) } else { args.into_iter().min_by(|a, b| cmp_datum_collation(a, b, col)) }.unwrap_or(Datum::Null))
            } "JSON_EXTRACT" => { req(2)?; if args[0].is_null() { return Ok(Datum::Null); }
            if args.len() == 2 { return eval_json_arrow(&args[0], &args[1], false); }
            if args[1..].iter().any(Datum::is_null) { return Ok(Datum::Null); }
            let mut out = Vec::new();
            for p in &args[1..] { if let Datum::Jsonb(j) = eval_json_arrow(&args[0], p, false)? { out.push(j.as_ref().to_serde_value()); } }
            Ok(if out.is_empty() { Datum::Null } else { Datum::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(out))?) }) }
        "JSON_UNQUOTE" => match args.first().cloned().unwrap_or(Datum::Null) {
            Datum::Null => Ok(Datum::Null), Datum::Jsonb(j) => Ok(Datum::String(j.as_ref().unquote())),
            Datum::String(s) => Ok(Datum::String(Jsonb::from_json_str(&s).map(|j| j.as_ref().unquote()).unwrap_or(s))),
            other => Ok(Datum::String(other.to_string_lossy().unwrap_or_default())), }, "JSON_OBJECT" => {
            if !args.len().is_multiple_of(2) { return Err(DbError::SemanticError("JSON_OBJECT requires an even number of arguments".into())); }
            let mut map = serde_json::Map::new(); for pair in args.chunks_exact(2) {
            if pair[0].is_null() { return Err(DbError::InvalidJson("JSON_OBJECT key cannot be NULL".into())); }
            map.insert(pair[0].to_string_lossy().unwrap_or_default(), datum_to_sql_json_value(&pair[1])); }
            Ok(Datum::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Object(map))?)) }
        "JSON_ARRAY" => Ok(Datum::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(args.iter().map(datum_to_sql_json_value).collect()))?)),
        "JSON_SET" | "JSON_INSERT" | "JSON_REPLACE" | "JSON_ARRAY_APPEND" => {
            if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) { return Err(DbError::SemanticError(format!("{name} requires (doc, path, val, ...)"))); }
            if args[0].is_null() || args[1..].chunks_exact(2).any(|pair| pair[0].is_null()) { return Ok(Datum::Null); }
            let mut doc = datum_to_jsonb(&args[0])?;
            for pair in args[1..].chunks_exact(2) { let (path, val_jb) = (str_path(&pair[0])?, datum_to_jsonb_value(&pair[1]));
            doc = match name.as_str() { "JSON_SET" => doc.json_set(&path, &val_jb)?, "JSON_INSERT" => doc.json_insert(&path, &val_jb)?, "JSON_REPLACE" => doc.json_replace(&path, &val_jb)?, _ => doc.json_array_append(&path, &val_jb)? };
            } Ok(Datum::Jsonb(doc)) } "JSON_REMOVE" => { req(2)?; if args[0].is_null() || args[1..].iter().any(Datum::is_null) { return Ok(Datum::Null); }
            let mut doc = datum_to_jsonb(&args[0])?; for p in &args[1..] { doc = doc.json_remove(&*str_path(p)?)?; } Ok(Datum::Jsonb(doc)) }
        "JSON_MERGE_PATCH" => { req(2)?; if args.iter().any(Datum::is_null) { return Ok(Datum::Null); }
            let mut acc = datum_to_jsonb(&args[0])?; for p in &args[1..] { acc = acc.try_json_merge_patch(&as_jsonb(p)?.into_owned())?; }
            Ok(Datum::Jsonb(acc)) } "JSON_CONTAINS" => { req(2)?; if args[0].is_null() || args[1].is_null() { return Ok(Datum::Null); }
            let (cand, target) = (as_jsonb(&args[1])?, as_jsonb(&args[0])?); if let Some(p) = args.get(2) {
            if p.is_null() { return Ok(Datum::Null); }
            let Some(sub) = target.as_ref().extract_path(&*str_path(p)?) else { return Ok(Datum::Int64(0)); };
            Ok(Datum::Int64(i64::from(sub.as_ref().contains(&cand.as_ref())))) } else { Ok(Datum::Int64(i64::from(target.as_ref().contains(&cand.as_ref())))) } }
        "JSON_CONTAINS_PATH" => { req(3)?; if args[0].is_null() || args[1].is_null() || args[2..].iter().any(Datum::is_null) { return Ok(Datum::Null); }
            let doc = as_jsonb(&args[0])?;
            let check_all = match args[1].as_str().unwrap_or("").to_ascii_lowercase().as_str() { "all" => true, "one" => false, _ => return Err(DbError::InvalidJson("JSON_CONTAINS_PATH mode must be 'one' or 'all'".into())) };
            let (mut any, mut all) = (false, true);
            for p in &args[2..] { let f = doc.as_ref().extract_path(&*str_path(p)?).is_some(); any |= f; all &= f; }
            Ok(Datum::Int64(i64::from(if check_all { all } else { any }))) }
        "JSON_OVERLAPS" => { req(2)?; if args[0].is_null() || args[1].is_null() { Ok(Datum::Null) } else { Ok(Datum::Bool(as_jsonb(&args[0])?.as_ref().overlaps(&as_jsonb(&args[1])?.as_ref()))) } }
        "__JSON_MEMBER_OF" => { req(2)?; if args[0].is_null() || args[1].is_null() { return Ok(Datum::Null); }
            let (elem, arr) = (datum_to_jsonb_value(&args[0]), as_jsonb(&args[1])?);
            Ok(Datum::Bool(arr.as_ref().array_iter().any(|e| e.cmp_json(&elem.as_ref()) == Ordering::Equal))) }
        "JSON_TYPE" => Ok(match args.first() { Some(a) if !a.is_null() => Datum::String(as_jsonb(a)?.as_ref().json_type().into()), _ => Datum::Null }),
        "JSON_LENGTH" => Ok(json_sub_opt(&args, &name)?.map(|t| Datum::Int64(t.as_ref().json_length() as i64)).unwrap_or(Datum::Null)),
        "JSON_KEYS" => Ok(json_sub_opt(&args, &name)?.and_then(|t| t.as_ref().json_keys()).map(Datum::Jsonb).unwrap_or(Datum::Null)),
        "JSON_DEPTH" => Ok(match args.first() { Some(a) if !a.is_null() => Datum::Int64(as_jsonb(a)?.as_ref().json_depth() as i64), _ => Datum::Null }),
        "JSON_VALID" => Ok(match args.first() { Some(Datum::Jsonb(_)) => Datum::Bool(true), Some(Datum::String(s)) => Datum::Bool(serde_json::from_str::<serde_json::Value>(s).is_ok()), Some(Datum::Null) | None => Datum::Null, _ => Datum::Bool(false) }),
        _ => Err(DbError::Unsupported(format!("unsupported SQL function '{name}'"))), } }
fn eval_floor_ceil(arg: &Datum, is_floor: bool, name: &str) -> DbResult<Datum> {
    let from_dec = |d: Decimal| { let r = if is_floor { d.floor() } else { d.ceil() }; Ok(r.to_i64().map(Datum::Int64).unwrap_or(Datum::Decimal(r))) };
    let from_f64 = |f: f64| {
        if !f.is_finite() { return Err(DbError::DataOutOfRange(format!("{name} of non-finite float"))); }
        let r = if is_floor { f.floor() } else { f.ceil() };
        Ok(if r >= (i64::MIN as f64) && r < 9_223_372_036_854_775_808.0 { Datum::Int64(r as i64) } else { Datum::Float64(r) })
    };
    match arg {
        Datum::Null => Ok(Datum::Null), Datum::Int64(i) => Ok(Datum::Int64(*i)), Datum::Bool(b) => Ok(Datum::Int64(i64::from(*b))),
        Datum::WideDecimal(d) => Ok(Datum::exact_decimal(d.with_scale_round(0, if is_floor { bigdecimal::RoundingMode::Floor } else { bigdecimal::RoundingMode::Ceiling }))),
        Datum::Decimal(d) => from_dec(*d), Datum::Float64(f) => from_f64(*f),
        other => other.as_decimal().map(from_dec).or_else(|| other.as_f64().filter(|f| f.is_finite()).map(from_f64)).unwrap_or_else(|| Err(DbError::TypeError(format!("{name} expects numeric")))),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LikePat<T> { Any, One, Lit(T) }

fn compile_like_pat<T: Copy + PartialEq>(p: &[T], one: T, any: T, esc: Option<T>) -> Vec<LikePat<T>> {
    let mut out = Vec::with_capacity(p.len());
    let mut i = 0;
    while i < p.len() {
        if esc == Some(p[i]) {
            if i + 1 < p.len() { out.push(LikePat::Lit(p[i + 1])); i += 2; } else { out.push(LikePat::Lit(p[i])); i += 1; }
        } else if p[i] == any {
            if !matches!(out.last(), Some(LikePat::Any)) { out.push(LikePat::Any); }
            i += 1;
        } else if p[i] == one {
            out.push(LikePat::One);
            i += 1;
        } else {
            out.push(LikePat::Lit(p[i]));
            i += 1;
        }
    }
    out
}

fn like_loop<T: Copy + PartialEq>(t: &[T], p: &[LikePat<T>], eq: impl Fn(T, T) -> bool) -> bool {
    let (mut ti, mut pi, mut sp, mut st) = (0, 0, None, 0);
    while ti < t.len() {
        match p.get(pi).copied() {
            Some(LikePat::One) => { ti += 1; pi += 1; }
            Some(LikePat::Lit(pc)) if eq(pc, t[ti]) => { ti += 1; pi += 1; }
            Some(LikePat::Any) => { sp = Some(pi); pi += 1; st = ti; }
            _ => if let Some(s) = sp { pi = s + 1; st += 1; ti = st; } else { return false; }
        }
    }
    while matches!(p.get(pi), Some(LikePat::Any)) { pi += 1; }
    pi == p.len()
}

pub fn sql_like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    sql_like_match_escape(text, pattern, case_insensitive, Some('\\'))
}

fn compile_unicode_like_pat(pattern: &str, case_insensitive: bool, escape_char: Option<char>) -> Vec<LikePat<char>> {
    let mut p_toks = Vec::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if escape_char == Some(c) {
            let lit = chars.next().unwrap_or(c);
            if case_insensitive { for lc in lit.to_lowercase() { p_toks.push(LikePat::Lit(lc)); } } else { p_toks.push(LikePat::Lit(lit)); }
        } else if c == '%' {
            if !matches!(p_toks.last(), Some(LikePat::Any)) { p_toks.push(LikePat::Any); }
        } else if c == '_' {
            p_toks.push(LikePat::One);
        } else if case_insensitive {
            for lc in c.to_lowercase() { p_toks.push(LikePat::Lit(lc)); }
        } else {
            p_toks.push(LikePat::Lit(c));
        }
    }
    p_toks
}

pub fn sql_like_match_escape(text: &str, pattern: &str, case_insensitive: bool, escape_char: Option<char>) -> bool {
    CompiledLikePat::compile(pattern, case_insensitive, escape_char).matches(text)
}

#[path = "mysql_expr.rs"]
mod mysql;
