use chrono::Utc;
use dashmap::DashMap;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, RoundingStrategy};
use simpledb_common::json_schema::CompiledSchema;
use simpledb_common::jsonb::{JsonPath, Jsonb, JsonbRef};
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult, cmp_str_ci};
use sqlparser::ast::{
    BinaryOperator, CastKind, DataType as SqlDataType, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, InTarget, ObjectName, TimezoneInfo, UnaryOperator, Value, WindowType,
    visit_expressions, visit_expressions_mut,
};
use std::cell::Cell;
use std::cmp::Ordering;
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};
const MAX_EVAL_EXPR_DEPTH: usize = 512;
thread_local! { static EVAL_EXPR_DEPTH: Cell<usize> = const { Cell::new(0) }; }
struct EvalDepthGuard;
impl EvalDepthGuard {
    #[inline]
    fn enter() -> DbResult<Self> {
        EVAL_EXPR_DEPTH.with(|d| {
            let n = d.get() + 1;
            if n > MAX_EVAL_EXPR_DEPTH {
                Err(DbError::SemanticError(format!(
                    "SQL expression evaluation depth exceeds limit ({MAX_EVAL_EXPR_DEPTH})"
                )))
            } else {
                d.set(n);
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
/// Canonical equality key for hash/sort grouping (`UNION`, `DISTINCT`, `GROUP BY`, `PARTITION BY`, joins, unnest).
/// Fixes BUG-31 (no `GbkChineseCi` vs `Datum::Bytes` collision; UTF-8 `Bytes` == `String` under binary) and BUG-34 (`Bool` == `Int64`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum EqKey {
    Val(Datum),
    Gbk(Vec<u8>),
}
impl EqKey {
    #[inline]
    pub fn from_datum(d: &Datum, col: Collation) -> Self {
        match d {
            Datum::Bool(b) => Self::Val(Datum::Int64(i64::from(*b))),
            Datum::Bytes(b) if !col.is_case_insensitive() => {
                Self::Val(match std::str::from_utf8(b) {
                    Ok(s) => Datum::String(s.to_owned()),
                    Err(_) => Datum::Bytes(b.clone()),
                })
            }
            _ if col == Collation::GbkChineseCi && d.as_str().is_some() => {
                Self::Gbk(crate::collations::gbk_key(d.as_str().unwrap()))
            }
            _ => Self::Val(normalize_datum_for_collation(d, col)),
        }
    }
    #[inline]
    pub fn cmp_key(&self, o: &Self) -> Ordering {
        match (self, o) {
            (Self::Val(a), Self::Val(b)) => a.cmp_total(b),
            (Self::Gbk(a), Self::Gbk(b)) => a.cmp(b),
            (Self::Val(_), Self::Gbk(_)) => Ordering::Less,
            (Self::Gbk(_), Self::Val(_)) => Ordering::Greater,
        }
    }
}
pub struct CompiledInSet {
    pub has_null: bool,
    pub(crate) needs_sql_comparison: bool,
    pub collation: Collation,
    pub coercibility: Coercibility,
    pub vals: Vec<Datum>,
    ci_set: OnceLock<(Collation, Vec<Datum>)>,
}
impl CompiledInSet {
    pub fn new(items: Vec<Datum>) -> Arc<Self> {
        Self::new_with_collation_info(items, (Collation::Utf8mb4Bin, Coercibility::Default))
    }
    pub fn new_with_collation(items: Vec<Datum>, collation: Collation) -> Arc<Self> {
        Self::new_with_collation_info(items, (collation, Coercibility::Column))
    }
    pub fn new_with_collation_info(
        items: Vec<Datum>,
        (collation, coercibility): (Collation, Coercibility),
    ) -> Arc<Self> {
        let (mut has_null, mut needs_sql, mut vals) =
            (false, false, Vec::with_capacity(items.len()));
        for d in items {
            if d.is_null() {
                has_null = true;
            } else {
                // BUG-31: Datum::Bytes must use SQL comparison so BLOB IN (VARCHAR) and VARCHAR IN (BLOB) match!
                if matches!(d, Datum::Jsonb(_) | Datum::Bool(_) | Datum::Bytes(_)) {
                    needs_sql = true;
                }
                vals.push(d);
            }
        }
        vals.sort_unstable();
        vals.dedup();
        Arc::new(Self {
            has_null,
            needs_sql_comparison: needs_sql,
            collation,
            coercibility,
            vals,
            ci_set: OnceLock::new(),
        })
    }
    #[inline]
    pub fn eval(&self, tv: &Datum, negated: bool, col: Collation) -> Datum {
        if self.vals.is_empty() && !self.has_null {
            return Datum::Bool(negated);
        }
        if tv.is_null() {
            return Datum::Null;
        }
        let hit = if self.needs_sql_comparison
            || matches!(tv, Datum::Jsonb(_) | Datum::Bool(_) | Datum::Bytes(_))
        {
            self.vals
                .iter()
                .any(|iv| cmp_datum_collation(tv, iv, col) == Ordering::Equal)
        } else if col.normalizes_keys() && tv.as_str().is_some() {
            let (cc, ci) = self.ci_set.get_or_init(|| {
                let mut vs: Vec<_> = self
                    .vals
                    .iter()
                    .map(|d| normalize_datum_for_collation(d, col))
                    .collect();
                vs.sort_unstable();
                vs.dedup();
                (col, vs)
            });
            if *cc == col {
                ci.binary_search(&normalize_datum_for_collation(tv, col))
                    .is_ok()
            } else {
                self.vals
                    .iter()
                    .any(|v| cmp_datum_collation(tv, v, col) == Ordering::Equal)
            }
        } else {
            self.vals.binary_search(tv).is_ok()
        };
        if hit {
            Datum::Bool(!negated)
        } else if self.has_null {
            Datum::Null
        } else {
            Datum::Bool(negated)
        }
    }
}
#[derive(Default)]
pub struct InSetScope(Vec<u64>);
impl InSetScope {
    pub fn new() -> Self {
        Self(Vec::new())
    }
    pub fn register(&mut self, items: Vec<Datum>) -> u64 {
        self.register_with_collation_info(items, (Collation::Utf8mb4Bin, Coercibility::Default))
    }
    pub fn register_with_collation(&mut self, items: Vec<Datum>, c: Collation) -> u64 {
        self.register_with_collation_info(items, (c, Coercibility::Column))
    }
    pub fn register_with_collation_info(
        &mut self,
        items: Vec<Datum>,
        info: (Collation, Coercibility),
    ) -> u64 {
        let (map, set) = (
            IN_SET_MAP.get_or_init(DashMap::new),
            CompiledInSet::new_with_collation_info(items, info),
        );
        loop {
            let id = uuid::Uuid::new_v4().as_u64_pair().0;
            if id != 0
                && let dashmap::mapref::entry::Entry::Vacant(v) = map.entry(id)
            {
                v.insert(set);
                self.0.push(id);
                return id;
            }
        }
    }
}
impl Drop for InSetScope {
    fn drop(&mut self) {
        if let Some(m) = IN_SET_MAP.get() {
            for id in &self.0 {
                m.remove(id);
            }
        }
    }
}
pub fn lookup_in_set(id: u64) -> Option<Arc<CompiledInSet>> {
    IN_SET_MAP.get()?.get(&id).map(|e| e.value().clone())
}
pub fn make_in_set_expr(target: Expr, id: u64, negated: bool) -> Expr {
    let mut f = IN_SET_FN_TEMPLATE
        .get_or_init(|| {
            match crate::row_io::parse_single_expr("__smdb_in_set(0, 0, false)")
                .unwrap()
                .as_ref()
            {
                Expr::Function(func) => func.clone(),
                _ => unreachable!(),
            }
        })
        .clone();
    if let FunctionArguments::List(ref mut l) = f.args {
        l.args[0] = FunctionArg::Unnamed(FunctionArgExpr::Expr(target));
        l.args[1] = FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
            Value::Number(id.to_string(), false).into(),
        )));
        l.args[2] = FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
            Value::Boolean(negated).into(),
        )));
    }
    Expr::Function(f)
}
pub fn wrap_column_collation(expr: Expr, col: Collation) -> Expr {
    if !col.normalizes_keys()
        && !matches!(&expr, Expr::Value(v) if matches!(v.value, Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)))
    {
        return expr;
    }
    let mut f = COL_CI_FN_TEMPLATE
        .get_or_init(|| {
            match crate::row_io::parse_single_expr("__smdb_col_ci(0)")
                .unwrap()
                .as_ref()
            {
                Expr::Function(func) => func.clone(),
                _ => unreachable!(),
            }
        })
        .clone();
    if let FunctionArguments::List(ref mut l) = f.args {
        l.args[0] = FunctionArg::Unnamed(FunctionArgExpr::Expr(expr));
        if col != Collation::Utf8mb4GeneralCi {
            l.args
                .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::SingleQuotedString(col.sql_name().into()).into(),
                ))));
        }
    }
    Expr::Function(f)
}
pub fn wrap_explicit_collation(expr: Expr, col: Collation) -> Expr {
    Expr::Collate {
        expr: Box::new(expr),
        collation: ObjectName(vec![sqlparser::ast::ObjectNamePart::Identifier(
            Ident::new(col.sql_name()),
        )]),
    }
}
pub fn parse_in_set_call(expr: &Expr) -> Option<(&Expr, Arc<CompiledInSet>, bool)> {
    let Expr::Function(f) = expr else {
        return None;
    };
    if !object_name_last(&f.name).eq_ignore_ascii_case("__smdb_in_set") {
        return None;
    }
    let args = fn_arg_exprs(&f.args);
    if args.len() != 3 {
        return None;
    }
    let Expr::Value(id_vw) = args[1] else {
        return None;
    };
    let Value::Number(id_s, _) = &id_vw.value else {
        return None;
    };
    Some((
        args[0],
        lookup_in_set(id_s.parse().ok()?)?,
        matches!(args[2], Expr::Value(vw) if vw.value == Value::Boolean(true)),
    ))
}
pub enum CompiledLikePat {
    Ascii { pat: Vec<LikePat<u8>>, ci: bool },
    Unicode { pat: Vec<LikePat<char>>, ci: bool },
}
impl CompiledLikePat {
    pub fn compile(pattern: &str, ci: bool, esc: Option<char>) -> Self {
        if pattern.is_ascii() && esc.is_none_or(|c| c.is_ascii()) {
            Self::Ascii {
                pat: compile_like_pat(pattern.as_bytes(), b'_', b'%', esc.map(|c| c as u8)),
                ci,
            }
        } else {
            Self::Unicode {
                pat: compile_unicode_like_pat(pattern, ci, esc),
                ci,
            }
        }
    }
    #[inline]
    pub fn matches(&self, text: &str) -> bool {
        let chars = |ci: bool| {
            if ci {
                text.chars()
                    .flat_map(char::to_lowercase)
                    .collect::<Vec<_>>()
            } else {
                text.chars().collect()
            }
        };
        match self {
            Self::Ascii { pat, ci } if text.is_ascii() => {
                like_loop(text.as_bytes(), pat, |a, b| {
                    if *ci {
                        a.eq_ignore_ascii_case(&b)
                    } else {
                        a == b
                    }
                })
            }
            Self::Ascii { pat, ci } => {
                let u: Vec<_> = pat
                    .iter()
                    .map(|&t| match t {
                        LikePat::Any => LikePat::Any,
                        LikePat::One => LikePat::One,
                        LikePat::Lit(b) => LikePat::Lit(if *ci {
                            (b as char).to_ascii_lowercase()
                        } else {
                            b as char
                        }),
                    })
                    .collect();
                like_loop(&chars(*ci), &u, |a, b| a == b)
            }
            Self::Unicode { pat, ci } => like_loop(&chars(*ci), pat, |a, b| a == b),
        }
    }
}
pub enum CompiledPred {
    ColCmpConst {
        col: usize,
        op: BinaryOperator,
        val: Datum,
        collation: Collation,
    },
    ColCmpCol {
        left: usize,
        op: BinaryOperator,
        right: usize,
        collation: Collation,
    },
    ColBetween {
        col: usize,
        low: Datum,
        high: Datum,
        negated: bool,
        collation: Collation,
    },
    ColLike {
        col: usize,
        pat: CompiledLikePat,
        negated: bool,
    },
    ColInSet {
        col: usize,
        set: Arc<CompiledInSet>,
        negated: bool,
        collation: Collation,
    },
    ColIsNull {
        col: usize,
        negated: bool,
    },
    ConstBool(bool),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}
fn resolve_plain_col(e: &Expr, scope: &RowScope) -> Option<(usize, Collation)> {
    match e {
        Expr::Identifier(id) => Some((
            scope.resolve(None, &id.value).ok()?,
            scope
                .collation_of(None, &id.value)
                .unwrap_or(Collation::Utf8mb4Bin),
        )),
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
            let (t, c) = (&ids[ids.len() - 2].value, &ids[ids.len() - 1].value);
            Some((
                scope.resolve(Some(t), c).ok()?,
                scope
                    .collation_of(Some(t), c)
                    .unwrap_or(Collation::Utf8mb4Bin),
            ))
        }
        Expr::Nested(i) => resolve_plain_col(i, scope),
        _ => None,
    }
}
fn eval_const_lit(e: &Expr) -> Option<Datum> {
    match e {
        Expr::Value(vw) => eval_value(&vw.value).ok(),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: i,
        }
        | Expr::Cast { expr: i, .. }
            if matches!(i.as_ref(), Expr::Value(_)) =>
        {
            eval_expr(e, &[], &RowScope::default()).ok()
        }
        Expr::Nested(i) => eval_const_lit(i),
        _ => None,
    }
}
impl CompiledPred {
    pub fn try_compile(expr: &Expr, scope: &RowScope) -> Option<Self> {
        match expr {
            Expr::Nested(i) => Self::try_compile(i, scope),
            Expr::Value(vw) => eval_value(&vw.value)
                .ok()
                .map(|d| Self::ConstBool(d.as_bool() == Some(true))),
            Expr::IsNull(i) => resolve_plain_col(i, scope).map(|(col, _)| Self::ColIsNull {
                col,
                negated: false,
            }),
            Expr::IsNotNull(i) => {
                resolve_plain_col(i, scope).map(|(col, _)| Self::ColIsNull { col, negated: true })
            }
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => Some(Self::And(
                Box::new(Self::try_compile(left, scope)?),
                Box::new(Self::try_compile(right, scope)?),
            )),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Or,
                right,
            } => Some(Self::Or(
                Box::new(Self::try_compile(left, scope)?),
                Box::new(Self::try_compile(right, scope)?),
            )),
            Expr::BinaryOp {
                left,
                op:
                    op @ (BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq),
                right,
            } => {
                if let (Some((col, collation)), Some(val)) =
                    (resolve_plain_col(left, scope), eval_const_lit(right))
                {
                    Some(Self::ColCmpConst {
                        col,
                        op: op.clone(),
                        val,
                        collation,
                    })
                } else if let (Some(val), Some((col, collation))) =
                    (eval_const_lit(left), resolve_plain_col(right, scope))
                {
                    Some(Self::ColCmpConst {
                        col,
                        op: flip_cmp_op(op),
                        val,
                        collation,
                    })
                } else if let (Some((l, lc)), Some((r, rc))) = (
                    resolve_plain_col(left, scope),
                    resolve_plain_col(right, scope),
                ) {
                    Some(Self::ColCmpCol {
                        left: l,
                        op: op.clone(),
                        right: r,
                        collation: combine_collation(lc, rc),
                    })
                } else {
                    None
                }
            }
            Expr::Between {
                expr: t,
                negated,
                low,
                high,
            } => {
                let ((col, collation), lv, hv) = (
                    resolve_plain_col(t, scope)?,
                    eval_const_lit(low)?,
                    eval_const_lit(high)?,
                );
                (!lv.is_null() && !hv.is_null()).then_some(Self::ColBetween {
                    col,
                    low: lv,
                    high: hv,
                    negated: *negated,
                    collation,
                })
            }
            Expr::Like {
                negated,
                expr: t,
                pattern: p,
                escape_char: None,
                ..
            }
            | Expr::ILike {
                negated,
                expr: t,
                pattern: p,
                escape_char: None,
                ..
            } => {
                let ((col, collation), Datum::String(pat_s)) =
                    (resolve_plain_col(t, scope)?, eval_const_lit(p)?)
                else {
                    return None;
                };
                (collation != Collation::MysqlGeneralCi).then(|| Self::ColLike {
                    col,
                    pat: CompiledLikePat::compile(
                        &pat_s,
                        matches!(expr, Expr::ILike { .. }) || collation.is_case_insensitive(),
                        Some('\\'),
                    ),
                    negated: *negated,
                })
            }
            Expr::In {
                expr: target,
                target: InTarget::List(list),
                negated,
                ..
            } => {
                let (col, collation) = resolve_plain_col(target, scope)?;
                Some(Self::ColInSet {
                    col,
                    set: CompiledInSet::new(
                        list.iter().map(eval_const_lit).collect::<Option<_>>()?,
                    ),
                    negated: *negated,
                    collation,
                })
            }
            _ => {
                let (t, set, negated) = parse_in_set_call(expr)?;
                let (col, collation) = resolve_plain_col(t, scope)?;
                Some(Self::ColInSet {
                    col,
                    collation: combine_collation_info(
                        (collation, Coercibility::Column),
                        (set.collation, set.coercibility),
                    )
                    .0,
                    set,
                    negated,
                })
            }
        }
    }
    #[inline]
    pub fn eval(&self, row: &[Datum]) -> DbResult<bool> {
        let cmp_pair =
            |lv: &Datum, rv: &Datum, op: &BinaryOperator, col: Collation| -> DbResult<bool> {
                if lv.is_null() || rv.is_null() {
                    Ok(false)
                } else if matches!(lv, Datum::Jsonb(_)) || matches!(rv, Datum::Jsonb(_)) {
                    Ok(eval_binary_datum(lv, op, rv, col)?.as_bool() == Some(true))
                } else {
                    Ok(cmp_ord(cmp_datum_collation(lv, rv, col), op))
                }
            };
        Ok(match self { Self::ConstBool(b) => *b,
            Self::ColIsNull { col, negated } => row.get(*col).is_none_or(Datum::is_null) ^ *negated,
            Self::ColCmpConst { col, op, val, collation } => match row.get(*col) { Some(lv) => cmp_pair(lv, val, op, *collation)?, None => false },
            Self::ColCmpCol { left, op, right, collation } => match (row.get(*left), row.get(*right)) { (Some(lv), Some(rv)) => cmp_pair(lv, rv, op, *collation)?, _ => false },
            Self::ColBetween { col, low, high, negated, collation } => row.get(*col).filter(|v| !v.is_null()).is_some_and(|tv| (cmp_datum_collation(tv, low, *collation) != Ordering::Less && cmp_datum_collation(tv, high, *collation) != Ordering::Greater) ^ *negated),
            Self::ColLike { col, pat, negated } => row.get(*col).filter(|v| !v.is_null()).is_some_and(|tv| match tv { Datum::String(s) => pat.matches(s), o => pat.matches(&o.to_string_lossy().unwrap_or_default()) } ^ *negated),
            Self::ColInSet { col, set, negated, collation } => set.eval(row.get(*col).unwrap_or(&Datum::Null), *negated, *collation).as_bool() == Some(true),
            Self::And(a, b) => a.eval(row)? && b.eval(row)?, Self::Or(a, b) => a.eval(row)? || b.eval(row)?, })
    }
}
#[inline]
pub fn is_agg_fn_name(s: &str) -> bool {
    matches!(s, "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG")
}
#[inline]
pub fn try_resolve_col(e: &Expr, s: &RowScope) -> Option<usize> {
    match e {
        Expr::Identifier(id) => s.resolve(None, &id.value).ok(),
        Expr::CompoundIdentifier(ids) if ids.len() >= 2 => s
            .resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value)
            .ok(),
        _ => None,
    }
}
pub(crate) fn is_deterministic_expr(e: &Expr) -> bool {
    visit_expressions(e, |sub| {
        if let Expr::Function(f) = sub {
            let up = object_name_last(&f.name).to_ascii_uppercase();
            if matches!(
                up.as_str(),
                "GET_LOCK"
                    | "RELEASE_LOCK"
                    | "UTC_TIMESTAMP"
                    | "NOW"
                    | "CURRENT_TIMESTAMP"
                    | "LOCALTIME"
                    | "LOCALTIMESTAMP"
                    | "CURDATE"
                    | "CURRENT_DATE"
                    | "SYSDATE"
                    | "UUID"
                    | "RAND"
                    | "RANDOM"
                    | "DATABASE"
                    | "SCHEMA"
                    | "CONNECTION_ID"
                    | "USER"
            ) || (up == "UNIX_TIMESTAMP" && fn_arg_exprs(&f.args).is_empty())
            {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    })
    .is_continue()
}
pub fn has_explicit_collate(expr: &Expr) -> bool {
    visit_expressions(expr, |e| {
        if matches!(e, Expr::Collate { .. }) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}
pub fn expr_has_subquery(expr: &Expr) -> bool {
    visit_expressions(expr, |e| {
        if matches!(
            e,
            Expr::Subquery(_)
                | Expr::Exists { .. }
                | Expr::In {
                    target: InTarget::Subquery(_),
                    ..
                }
        ) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}
pub fn expr_any_no_subquery(expr: &Expr, pred: &impl Fn(&Expr) -> bool) -> bool {
    if pred(expr) {
        return true;
    }
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => false,
        Expr::Tuple(items) => items.iter().any(|e| expr_any_no_subquery(e, pred)),
        Expr::In {
            expr: i, target, ..
        } => {
            expr_any_no_subquery(i, pred)
                || matches!(target, InTarget::List(l) if l.iter().any(|e| expr_any_no_subquery(e, pred)))
        }
        Expr::Function(f) => {
            fn_arg_exprs(&f.args)
                .into_iter()
                .any(|e| expr_any_no_subquery(e, pred))
                || f.filter
                    .as_deref()
                    .is_some_and(|e| expr_any_no_subquery(e, pred))
                || matches!(&f.over, Some(WindowType::WindowSpec(s)) if s.partition_by.iter().any(|e| expr_any_no_subquery(e, pred)) || s.order_by.iter().any(|o| expr_any_no_subquery(&o.expr, pred)))
        }
        Expr::BinaryOp { left, right, .. }
        | Expr::RLike {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::Like {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::ILike {
            expr: left,
            pattern: right,
            ..
        } => expr_any_no_subquery(left, pred) || expr_any_no_subquery(right, pred),
        Expr::Substring {
            expr: i,
            substring_from,
            substring_for,
            ..
        } => {
            expr_any_no_subquery(i, pred)
                || substring_from
                    .as_deref()
                    .is_some_and(|e| expr_any_no_subquery(e, pred))
                || substring_for
                    .as_deref()
                    .is_some_and(|e| expr_any_no_subquery(e, pred))
        }
        Expr::Convert { expr: i, .. }
        | Expr::UnaryOp { expr: i, .. }
        | Expr::Nested(i)
        | Expr::Cast { expr: i, .. }
        | Expr::Collate { expr: i, .. }
        | Expr::IsNull(i)
        | Expr::IsNotNull(i)
        | Expr::IsTrue(i)
        | Expr::IsFalse(i)
        | Expr::Floor { expr: i, .. }
        | Expr::Ceil { expr: i, .. } => expr_any_no_subquery(i, pred),
        Expr::Trim {
            expr: i, trim_what, ..
        } => {
            expr_any_no_subquery(i, pred)
                || trim_what
                    .as_deref()
                    .is_some_and(|e| expr_any_no_subquery(e, pred))
        }
        Expr::Between {
            expr: t, low, high, ..
        } => {
            expr_any_no_subquery(t, pred)
                || expr_any_no_subquery(low, pred)
                || expr_any_no_subquery(high, pred)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_any_no_subquery(e, pred))
                || conditions.iter().any(|c| {
                    expr_any_no_subquery(&c.condition, pred)
                        || expr_any_no_subquery(&c.result, pred)
                })
                || else_result
                    .as_deref()
                    .is_some_and(|e| expr_any_no_subquery(e, pred))
        }
        _ => false,
    }
}
pub fn expr_visit_no_subquery_mut(
    expr: &mut Expr,
    f: &mut impl FnMut(&mut Expr) -> DbResult<bool>,
) -> DbResult<()> {
    if !f(expr)? || matches!(expr, Expr::Subquery(_) | Expr::Exists { .. }) {
        return Ok(());
    }
    match expr {
        Expr::Tuple(items) => {
            for i in items {
                expr_visit_no_subquery_mut(i, f)?;
            }
        }
        Expr::In {
            expr: i, target, ..
        } => {
            expr_visit_no_subquery_mut(i, f)?;
            if let InTarget::List(l) = target {
                for it in l {
                    expr_visit_no_subquery_mut(it, f)?;
                }
            }
        }
        Expr::Function(func) => {
            if let FunctionArguments::List(ref mut l) = func.args {
                for a in &mut l.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    } = a
                    {
                        expr_visit_no_subquery_mut(e, f)?;
                    }
                }
            }
            if let Some(ref mut flt) = func.filter {
                expr_visit_no_subquery_mut(flt, f)?;
            }
            if let Some(WindowType::WindowSpec(ref mut s)) = func.over {
                for e in &mut s.partition_by {
                    expr_visit_no_subquery_mut(e, f)?;
                }
                for o in &mut s.order_by {
                    expr_visit_no_subquery_mut(&mut o.expr, f)?;
                }
            }
        }
        Expr::BinaryOp { left, right, .. }
        | Expr::RLike {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::Like {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::ILike {
            expr: left,
            pattern: right,
            ..
        } => {
            expr_visit_no_subquery_mut(left, f)?;
            expr_visit_no_subquery_mut(right, f)?;
        }
        Expr::Substring {
            expr: i,
            substring_from,
            substring_for,
            ..
        } => {
            expr_visit_no_subquery_mut(i, f)?;
            if let Some(x) = substring_from {
                expr_visit_no_subquery_mut(x, f)?;
            }
            if let Some(x) = substring_for {
                expr_visit_no_subquery_mut(x, f)?;
            }
        }
        Expr::Convert { expr: i, .. }
        | Expr::UnaryOp { expr: i, .. }
        | Expr::Nested(i)
        | Expr::Cast { expr: i, .. }
        | Expr::Collate { expr: i, .. }
        | Expr::IsNull(i)
        | Expr::IsNotNull(i)
        | Expr::IsTrue(i)
        | Expr::IsFalse(i)
        | Expr::Floor { expr: i, .. }
        | Expr::Ceil { expr: i, .. } => expr_visit_no_subquery_mut(i, f)?,
        Expr::Trim {
            expr: i, trim_what, ..
        } => {
            expr_visit_no_subquery_mut(i, f)?;
            if let Some(w) = trim_what {
                expr_visit_no_subquery_mut(w, f)?;
            }
        }
        Expr::Between {
            expr: t, low, high, ..
        } => {
            expr_visit_no_subquery_mut(t, f)?;
            expr_visit_no_subquery_mut(low, f)?;
            expr_visit_no_subquery_mut(high, f)?;
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                expr_visit_no_subquery_mut(o, f)?;
            }
            for c in conditions {
                expr_visit_no_subquery_mut(&mut c.condition, f)?;
                expr_visit_no_subquery_mut(&mut c.result, f)?;
            }
            if let Some(e) = else_result {
                expr_visit_no_subquery_mut(e, f)?;
            }
        }
        _ => {}
    }
    Ok(())
}
pub fn expr_contains_agg(expr: &Expr) -> bool {
    expr_any_no_subquery(
        expr,
        &|e| matches!(e, Expr::Function(f) if f.over.is_none() && is_agg_fn_name(&object_name_last(&f.name).to_ascii_uppercase())),
    )
}
pub fn get_compiled_json_schema_str(s: &str) -> DbResult<Arc<CompiledSchema>> {
    let cache = JSON_SCHEMA_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(s) {
        return Ok(hit.value().clone());
    }
    let arc = Arc::new(CompiledSchema::compile(
        &serde_json::from_str(s)
            .map_err(|e| DbError::InvalidJson(format!("invalid JSON schema: {e}")))?,
    ));
    if cache.len() < 4_096 {
        cache.insert(s.to_string(), arc.clone());
    }
    Ok(arc)
}
pub fn get_compiled_json_schema(d: &Datum) -> DbResult<Arc<CompiledSchema>> {
    if let Datum::String(s) = d {
        return get_compiled_json_schema_str(s);
    }
    Ok(Arc::new(CompiledSchema::compile(
        &as_jsonb(d)?.as_ref().to_serde_value(),
    )))
}
pub fn datum_to_sql_json_value(d: &Datum) -> serde_json::Value {
    match d {
        Datum::Decimal(dec) => {
            serde_json::from_str(&dec.to_string()).unwrap_or_else(|_| d.to_http_json())
        }
        Datum::Jsonb(j) => j.as_ref().to_serde_value(),
        o => o.to_http_json(),
    }
}
#[inline]
pub fn validate_datum_against_schema(
    schema: &CompiledSchema,
    d: &Datum,
) -> DbResult<Result<(), simpledb_common::json_schema::SchemaValidationError>> {
    match d {
        Datum::Jsonb(j) => Ok(schema.validate_jsonb(j.as_ref())),
        Datum::String(s) => Ok(schema.validate_value(
            &serde_json::from_str(s)
                .map_err(|e| DbError::InvalidJson(format!("invalid JSON: {e}")))?,
        )),
        o => Ok(schema.validate_value(&datum_to_sql_json_value(o))),
    }
}
pub fn get_compiled_json_path(raw: &str) -> DbResult<Arc<JsonPath>> {
    let cache = JSON_PATH_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(raw) {
        return Ok(hit.value().clone());
    }
    let parsed = Arc::new(JsonPath::parse(raw)?);
    if cache.len() < 16_384 {
        cache.insert(raw.to_string(), parsed.clone());
    }
    Ok(parsed)
}
enum JsonbCow<'a> {
    Borrowed(&'a Jsonb),
    Owned(Jsonb),
}
impl<'a> JsonbCow<'a> {
    #[inline]
    fn as_ref(&self) -> JsonbRef<'_> {
        match self {
            Self::Borrowed(j) => j.as_ref(),
            Self::Owned(j) => j.as_ref(),
        }
    }
    #[inline]
    fn into_owned(self) -> Jsonb {
        match self {
            Self::Borrowed(j) => j.clone(),
            Self::Owned(j) => j,
        }
    }
}
#[inline]
fn as_jsonb(d: &Datum) -> DbResult<JsonbCow<'_>> {
    match d {
        Datum::Jsonb(j) => Ok(JsonbCow::Borrowed(j)),
        Datum::String(s) => Ok(JsonbCow::Owned(Jsonb::from_json_str(s)?)),
        o => Ok(JsonbCow::Owned(Jsonb::from_serde_value(
            &datum_to_sql_json_value(o),
        ))),
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Coercibility {
    Explicit = 0,
    Column = 1,
    Default = 2,
}
#[derive(Debug, Clone)]
pub struct ColumnBinding {
    pub table_alias: Option<String>,
    pub col_name: String,
    pub index: usize,
    pub collation: Collation,
}
#[derive(Debug, Clone, Default)]
pub struct RowScope {
    pub bindings: Vec<ColumnBinding>,
}
impl RowScope {
    pub fn from_qualified(cols: &[(Option<String>, String)]) -> Self {
        Self {
            bindings: cols
                .iter()
                .enumerate()
                .map(|(i, (alias, col))| ColumnBinding {
                    table_alias: alias.clone(),
                    col_name: col.clone(),
                    index: i,
                    collation: Collation::Utf8mb4Bin,
                })
                .collect(),
        }
    }
    pub fn from_names(table_alias: Option<String>, names: &[String]) -> Self {
        Self {
            bindings: names
                .iter()
                .enumerate()
                .map(|(i, n)| ColumnBinding {
                    table_alias: table_alias.clone(),
                    col_name: n.clone(),
                    index: i,
                    collation: Collation::Utf8mb4Bin,
                })
                .collect(),
        }
    }
    pub fn from_names_with_collations(
        table_alias: Option<String>,
        cols: &[(String, Collation)],
    ) -> Self {
        Self {
            bindings: cols
                .iter()
                .enumerate()
                .map(|(i, (n, c))| ColumnBinding {
                    table_alias: table_alias.clone(),
                    col_name: n.clone(),
                    index: i,
                    collation: *c,
                })
                .collect(),
        }
    }
    pub fn resolve(&self, table: Option<&str>, col: &str) -> DbResult<usize> {
        let mut found = None;
        for b in &self.bindings {
            if b.col_name.eq_ignore_ascii_case(col)
                && table.is_none_or(|t| {
                    b.table_alias
                        .as_deref()
                        .is_some_and(|a| a.eq_ignore_ascii_case(t))
                })
            {
                if found.is_some() {
                    return Err(DbError::SemanticError(format!("ambiguous column '{col}'")));
                }
                found = Some(b.index);
            }
        }
        found.ok_or_else(|| {
            DbError::ColumnNotFound(table.map_or_else(|| col.to_string(), |t| format!("{t}.{col}")))
        })
    }
    pub fn collation_of(&self, table: Option<&str>, col: &str) -> Option<Collation> {
        self.bindings
            .iter()
            .find(|b| {
                b.col_name.eq_ignore_ascii_case(col)
                    && table.is_none_or(|t| {
                        b.table_alias
                            .as_deref()
                            .is_some_and(|a| a.eq_ignore_ascii_case(t))
                    })
            })
            .map(|b| b.collation)
    }
}
#[inline]
pub fn combine_collation(a: Collation, b: Collation) -> Collation {
    if a.is_case_insensitive() || (!b.is_case_insensitive() && a == Collation::MysqlBin) {
        a
    } else {
        b
    }
}
#[inline]
pub fn combine_collation_info(
    a: (Collation, Coercibility),
    b: (Collation, Coercibility),
) -> (Collation, Coercibility) {
    match a.1.cmp(&b.1) {
        Ordering::Less => a,
        Ordering::Greater => b,
        Ordering::Equal => (combine_collation(a.0, b.0), a.1),
    }
}
#[inline]
pub fn normalize_datum_for_collation(d: &Datum, col: Collation) -> Datum {
    match (col, d.as_str()) {
        (Collation::MysqlBin, Some(s)) => Datum::String(s.trim_end_matches(' ').into()),
        (Collation::MysqlGeneralCi, Some(s)) => Datum::String(
            s.trim_end_matches(' ')
                .chars()
                .map(crate::collations::general_weight)
                .collect(),
        ),
        (Collation::GbkChineseCi, Some(s)) => Datum::Bytes(crate::collations::gbk_key(s).into()),
        (_, Some(s)) if col.is_case_insensitive() => {
            Datum::String(s.chars().flat_map(char::to_lowercase).collect())
        }
        _ => d.clone(),
    }
}
#[inline]
fn cmp_str_with_collation(a: &str, b: &str, col: Collation) -> Ordering {
    match col {
        Collation::MysqlBin => a.trim_end_matches(' ').cmp(b.trim_end_matches(' ')),
        Collation::MysqlGeneralCi => a
            .trim_end_matches(' ')
            .chars()
            .map(crate::collations::general_weight)
            .cmp(
                b.trim_end_matches(' ')
                    .chars()
                    .map(crate::collations::general_weight),
            ),
        Collation::GbkChineseCi => {
            crate::collations::gbk_key(a).cmp(&crate::collations::gbk_key(b))
        }
        _ if col.is_case_insensitive() => cmp_str_ci(a, b),
        _ => a.cmp(b),
    }
}
#[inline]
pub fn cmp_datum_collation(a: &Datum, b: &Datum, col: Collation) -> Ordering {
    match (a, b) {
        // BUG-80 / BUG-99: within a single ENUM column ordinal equality matches label equality,
        // preserving MySQL ordinal ordering; across two different ENUM definitions (same label at
        // different ordinals, or same ordinal with different labels), compare by label under `col`
        // so `=` / `!=` matches `EqKey`, HashJoin, IN, GROUP BY, and MySQL.
        (Datum::Enum(oa, la), Datum::Enum(ob, lb)) => {
            let str_ord = cmp_str_with_collation(la, lb, col);
            return if str_ord == Ordering::Equal || oa == ob {
                str_ord
            } else {
                oa.cmp(ob)
            };
        }
        (Datum::Bytes(a), Datum::String(b)) => return a.as_ref().cmp(b.as_bytes()),
        (Datum::String(a), Datum::Bytes(b)) => return a.as_bytes().cmp(b.as_ref()),
        _ => {}
    }
    if let (Some(a), Some(b)) = (a.as_str(), b.as_str()) {
        return cmp_str_with_collation(a, b, col);
    }
    a.cmp_sql(b)
}
pub fn expr_collation_info(expr: &Expr, scope: &RowScope) -> (Collation, Coercibility) {
    match expr {
        Expr::BinaryOp {
            op: BinaryOperator::LongArrow,
            right,
            ..
        } => match right.as_ref() {
            Expr::Collate { collation, .. } => (
                Collation::from_name(&collation.to_string()),
                Coercibility::Explicit,
            ),
            _ => (Collation::Utf8mb4Bin, Coercibility::Column),
        },
        Expr::Cast {
            data_type: SqlDataType::Binary(_) | SqlDataType::Varbinary(_),
            ..
        } => (Collation::Utf8mb4Bin, Coercibility::Explicit),
        Expr::Convert {
            charset: Some(c), ..
        } if object_name_last(c).eq_ignore_ascii_case("gbk") => {
            (Collation::GbkChineseCi, Coercibility::Column)
        }
        Expr::Value(v)
            if matches!(
                v.value,
                Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)
            ) =>
        {
            (Collation::MysqlGeneralCi, Coercibility::Default)
        }
        Expr::Collate { collation, .. } => (
            Collation::from_name(&collation.to_string()),
            Coercibility::Explicit,
        ),
        Expr::Identifier(id) => scope
            .collation_of(None, &id.value)
            .map_or((Collation::Utf8mb4Bin, Coercibility::Default), |c| {
                (c, Coercibility::Column)
            }),
        Expr::CompoundIdentifier(ids) => if ids.len() >= 2 {
            scope.collation_of(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value)
        } else {
            ids.last().and_then(|i| scope.collation_of(None, &i.value))
        }
        .map_or((Collation::Utf8mb4Bin, Coercibility::Default), |c| {
            (c, Coercibility::Column)
        }),
        Expr::Nested(i) | Expr::Trim { expr: i, .. } | Expr::Substring { expr: i, .. } => {
            expr_collation_info(i, scope)
        }
        Expr::Function(f) => {
            let fn_u = object_name_last(&f.name).to_ascii_uppercase();
            if fn_u == "JSON_UNQUOTE" {
                return (Collation::Utf8mb4Bin, Coercibility::Column);
            }
            if fn_u == "__SMDB_COL_CI" {
                let col = match fn_arg_exprs(&f.args).get(1) {
                    Some(Expr::Value(v)) => match &v.value {
                        Value::SingleQuotedString(s) => Collation::from_name(s),
                        _ => Collation::Utf8mb4GeneralCi,
                    },
                    _ => Collation::Utf8mb4GeneralCi,
                };
                return (col, Coercibility::Column);
            }
            if matches!(
                fn_u.as_str(),
                "COALESCE"
                    | "IFNULL"
                    | "IF"
                    | "NULLIF"
                    | "LOWER"
                    | "UPPER"
                    | "LCASE"
                    | "UCASE"
                    | "TRIM"
                    | "SUBSTRING"
                    | "SUBSTR"
                    | "MIN"
                    | "MAX"
                    | "GREATEST"
                    | "LEAST"
                    | "CONCAT"
                    | "CONCAT_WS"
            ) {
                let args = fn_arg_exprs(&f.args);
                (if fn_u == "IF" && args.len() >= 3 {
                    &args[1..3]
                } else {
                    &args[..]
                })
                .iter()
                .fold((Collation::Utf8mb4Bin, Coercibility::Default), |acc, e| {
                    combine_collation_info(acc, expr_collation_info(e, scope))
                })
            } else {
                (Collation::Utf8mb4Bin, Coercibility::Default)
            }
        }
        Expr::Case {
            conditions,
            else_result,
            ..
        } => conditions.iter().fold(
            else_result
                .as_deref()
                .map_or((Collation::Utf8mb4Bin, Coercibility::Default), |e| {
                    expr_collation_info(e, scope)
                }),
            |acc, cw| combine_collation_info(acc, expr_collation_info(&cw.result, scope)),
        ),
        _ => (Collation::Utf8mb4Bin, Coercibility::Default),
    }
}
#[inline]
pub fn expr_collation(expr: &Expr, scope: &RowScope) -> Collation {
    expr_collation_info(expr, scope).0
}
pub fn bind_params_in_expr(expr: &mut Expr, params: &[Datum], cursor: &mut usize) -> DbResult<()> {
    bind_params(expr, params, cursor)
}
pub fn bind_params<T: sqlparser::ast::VisitMut>(
    tree: &mut T,
    params: &[Datum],
    cursor: &mut usize,
) -> DbResult<()> {
    match visit_expressions_mut(tree, |e| {
        if let Expr::Value(vw) = e
            && let Value::Placeholder(p) = &vw.value
        {
            let idx = if p != "?"
                && let Some(n) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok())
            {
                let Some(i) = n.checked_sub(1) else {
                    return ControlFlow::Break(DbError::SemanticError(format!(
                        "invalid query parameter placeholder '{p}'"
                    )));
                };
                i
            } else {
                let i = *cursor;
                *cursor += 1;
                i
            };
            let Some(d) = params.get(idx) else {
                return ControlFlow::Break(DbError::SemanticError(format!(
                    "missing query parameter at placeholder index {idx}"
                )));
            };
            *e = datum_to_ast_expr(d);
        }
        ControlFlow::Continue(())
    }) {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(()),
    }
}
pub fn datum_to_ast_expr(d: &Datum) -> Expr {
    let cast_str = |s: String, dt: SqlDataType| Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(Expr::Value(Value::SingleQuotedString(s).into())),
        data_type: dt,
        format: None,
    };
    match d {
        Datum::Null => Expr::Value(Value::Null.into()),
        Datum::Bool(b) => Expr::Value(Value::Boolean(*b).into()),
        Datum::Int64(i64::MIN) => cast_str(i64::MIN.to_string(), SqlDataType::BigInt(None)),
        Datum::Int64(i) => {
            let lit = Expr::Value(Value::Number(i.unsigned_abs().to_string(), false).into());
            if *i < 0 {
                Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: Box::new(lit),
                }
            } else {
                lit
            }
        }
        Datum::Float64(f) => cast_str(
            f.to_string(),
            SqlDataType::Double(sqlparser::ast::ExactNumberInfo::None),
        ),
        // BUG-103: preserve unsigned BIGINT type across scalar subqueries, outer refs, and params.
        Datum::UInt64(u) => cast_str(u.to_string(), SqlDataType::BigIntUnsigned(None)),
        Datum::Enum(_, v) | Datum::String(v) => {
            Expr::Value(Value::SingleQuotedString(v.clone()).into())
        }
        Datum::WideDecimal(d) => Expr::Value(Value::Number(d.to_plain_string(), false).into()),
        Datum::Decimal(dec) => cast_str(
            dec.to_string(),
            SqlDataType::Decimal(sqlparser::ast::ExactNumberInfo::PrecisionAndScale(
                29,
                dec.scale() as i64,
            )),
        ),
        Datum::Bytes(b) => Expr::Value(Value::HexStringLiteral(hex::encode(b)).into()),
        Datum::Date(_) => cast_str(d.to_string_lossy().unwrap_or_default(), SqlDataType::Date),
        Datum::Timestamp(_) => cast_str(
            d.to_string_lossy().unwrap_or_default(),
            SqlDataType::Timestamp(None, TimezoneInfo::None),
        ),
        Datum::Jsonb(j) => {
            let mut f = COL_CI_FN_TEMPLATE
                .get_or_init(|| {
                    match crate::row_io::parse_single_expr("__smdb_col_ci(0)")
                        .unwrap()
                        .as_ref()
                    {
                        Expr::Function(func) => func.clone(),
                        _ => unreachable!(),
                    }
                })
                .clone();
            f.name = ObjectName(vec![sqlparser::ast::ObjectNamePart::Identifier(
                Ident::new("__smdb_jsonb"),
            )]);
            if let FunctionArguments::List(ref mut l) = f.args {
                l.args[0] = FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::HexStringLiteral(hex::encode(j.as_bytes())).into(),
                )));
            }
            Expr::Function(f)
        }
    }
}
pub fn sql_type_to_data_type(dt: &SqlDataType) -> DbResult<DataType> {
    match dt {
        SqlDataType::Boolean | SqlDataType::Bool => Ok(DataType::Boolean),
        SqlDataType::TinyInt(_) => Ok(DataType::TinyInt),
        SqlDataType::SmallInt(_) | SqlDataType::Int2(_) => Ok(DataType::SmallInt),
        SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::Int4(_)
        | SqlDataType::MediumInt(_) => Ok(DataType::Int),
        SqlDataType::BigInt(_) | SqlDataType::Int8(_) | SqlDataType::Int64 => Ok(DataType::BigInt),
        SqlDataType::TinyIntUnsigned(_) => Ok(DataType::UnsignedTinyInt),
        SqlDataType::SmallIntUnsigned(_) => Ok(DataType::UnsignedSmallInt),
        SqlDataType::IntUnsigned(_) | SqlDataType::IntegerUnsigned(_) => Ok(DataType::UnsignedInt),
        SqlDataType::BigIntUnsigned(_) => Ok(DataType::UnsignedBigInt),
        SqlDataType::Enum(values, None) => {
            let m = values
                .iter()
                .map(|v| match v {
                    sqlparser::ast::EnumMember::Name(s) => Ok(s.trim_end_matches(' ').to_owned()),
                    _ => Err(DbError::SemanticError("invalid ENUM member".into())),
                })
                .collect::<DbResult<Vec<_>>>()?;
            if m.is_empty() || m.len() > u16::MAX as usize {
                return Err(DbError::SemanticError(
                    "ENUM must have 1 to 65535 members".into(),
                ));
            }
            Ok(DataType::Enum(m))
        }
        SqlDataType::Float(_) | SqlDataType::Real => Ok(DataType::Float),
        SqlDataType::Double(_) | SqlDataType::DoublePrecision | SqlDataType::Float64 => {
            Ok(DataType::Double)
        }
        SqlDataType::Decimal(i) | SqlDataType::Numeric(i) | SqlDataType::Dec(i) => {
            let (p, s) = match i {
                sqlparser::ast::ExactNumberInfo::None => (18u8, 2u8),
                sqlparser::ast::ExactNumberInfo::Precision(p) if (1..=38).contains(p) => {
                    (*p as u8, 0u8)
                }
                sqlparser::ast::ExactNumberInfo::PrecisionAndScale(p, s)
                    if (1..=38).contains(p) && *s >= 0 && (*s as u64) <= *p =>
                {
                    (*p as u8, *s as u8)
                }
                _ => {
                    return Err(DbError::SemanticError(format!(
                        "invalid DECIMAL precision/scale: {dt}"
                    )));
                }
            };
            Ok(DataType::Decimal {
                precision: p,
                scale: s,
            })
        }
        SqlDataType::Varchar(len)
        | SqlDataType::Char(len)
        | SqlDataType::CharacterVarying(len)
        | SqlDataType::CharVarying(len) => Ok(DataType::Varchar(len.and_then(|l| match l {
            sqlparser::ast::CharacterLength::IntegerLength { length, .. } => Some(length as u32),
            _ => None,
        }))),
        SqlDataType::Text
        | SqlDataType::TinyText
        | SqlDataType::MediumText
        | SqlDataType::LongText
        | SqlDataType::String(_) => Ok(DataType::Text),
        SqlDataType::Blob(_)
        | SqlDataType::TinyBlob
        | SqlDataType::MediumBlob
        | SqlDataType::LongBlob
        | SqlDataType::Binary(_)
        | SqlDataType::Varbinary(_)
        | SqlDataType::Bytea => Ok(DataType::Blob),
        SqlDataType::Timestamp(Some(p), _) | SqlDataType::Datetime(Some(p)) => {
            let p = u8::try_from(*p)
                .ok()
                .filter(|&v| v <= 6)
                .ok_or_else(|| DbError::SemanticError("timestamp precision must be 0..6".into()))?;
            Ok(if matches!(dt, SqlDataType::Datetime(_)) {
                DataType::DateTimeFsp(p)
            } else {
                DataType::TimestampFsp(p)
            })
        }
        SqlDataType::Date => Ok(DataType::Date),
        SqlDataType::Datetime(_) => Ok(DataType::DateTime),
        SqlDataType::Timestamp(_, _) => Ok(DataType::Timestamp),
        SqlDataType::JSON | SqlDataType::JSONB => Ok(DataType::Json),
        SqlDataType::Custom(name, _) => {
            match object_name_last(name).to_ascii_uppercase().as_str() {
                "SIGNED" => Ok(DataType::BigInt),
                "UNSIGNED" => Ok(DataType::UnsignedBigInt),
                "JSON" | "JSONB" => Ok(DataType::Json),
                "TINYTEXT" | "MEDIUMTEXT" | "LONGTEXT" => Ok(DataType::Text),
                "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" => Ok(DataType::Blob),
                _ => Err(DbError::Unsupported(format!(
                    "unsupported SQL data type: {dt}"
                ))),
            }
        }
        other => {
            let s = other.to_string().to_ascii_uppercase();
            if s.starts_with("UNSIGNED") {
                Ok(DataType::UnsignedBigInt)
            } else if s.starts_with("SIGNED") {
                Ok(DataType::BigInt)
            } else if s.starts_with("CHAR") {
                Ok(DataType::Varchar(None))
            } else {
                Err(DbError::Unsupported(format!(
                    "unsupported SQL data type: {other}"
                )))
            }
        }
    }
}
pub fn object_name_last(name: &ObjectName) -> String {
    name.0
        .last()
        .map(|p| {
            p.to_string()
                .trim_matches('`')
                .trim_matches('"')
                .to_string()
        })
        .unwrap_or_default()
}
pub fn ident_name(ident: &Ident) -> String {
    ident.value.clone()
}
pub fn fn_arg_exprs(args: &FunctionArguments) -> Vec<&Expr> {
    match args {
        FunctionArguments::List(l) => l
            .args
            .iter()
            .filter_map(|a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                | FunctionArg::Named {
                    arg: FunctionArgExpr::Expr(e),
                    ..
                } => Some(e),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}
fn is_charset_variable(name: &str) -> bool {
    [
        "character_set_client",
        "character_set_connection",
        "character_set_results",
    ]
    .iter()
    .any(|s| name.eq_ignore_ascii_case(s))
}
pub fn eval_expr(expr: &Expr, row: &[Datum], scope: &RowScope) -> DbResult<Datum> {
    let _g = EvalDepthGuard::enter()?;
    match expr {
        Expr::Value(vw) => eval_value(&vw.value),
        Expr::Prefixed { prefix, value } => {
            let Expr::Value(v) = value.as_ref() else {
                return Err(DbError::Unsupported(
                    "expected a character set literal".into(),
                ));
            };
            let charset = prefix.value.to_ascii_lowercase();
            let bytes = match eval_value(&v.value)? {
                Datum::Bytes(b) => b,
                Datum::String(s) => s.into(),
                _ => return Err(DbError::TypeError("expected a string literal".into())),
            };
            match charset.as_str() {
                "_binary" => Ok(Datum::Bytes(bytes)),
                "_utf8" | "_utf8mb3" | "_utf8mb4" | "_ascii" => {
                    let s = std::str::from_utf8(&bytes).map_err(|e| {
                        DbError::TypeError(format!("invalid {charset} literal: {e}"))
                    })?;
                    if (charset == "_ascii" && !s.is_ascii())
                        || (matches!(charset.as_str(), "_utf8" | "_utf8mb3")
                            && s.chars().any(|c| c > '\u{ffff}'))
                    {
                        return Err(DbError::TypeError(format!("invalid {charset} literal")));
                    }
                    Ok(Datum::String(s.into()))
                }
                _ => Err(DbError::Unsupported(format!("character set {charset}"))),
            }
        }
        Expr::Identifier(id)
            if id.quote_style.is_none()
                && id.value.strip_prefix("@@").is_some_and(is_charset_variable) =>
        {
            Ok(Datum::String(crate::info_schema::CONNECTION_CHARSET.into()))
        }
        Expr::CompoundIdentifier(ids)
            if matches!(ids.as_slice(), [prefix, name] if prefix.quote_style.is_none()
            && prefix.value.eq_ignore_ascii_case("@@session") && is_charset_variable(&name.value)) =>
        {
            Ok(Datum::String(crate::info_schema::CONNECTION_CHARSET.into()))
        }
        Expr::Identifier(id) => Ok(row
            .get(scope.resolve(None, &id.value)?)
            .cloned()
            .unwrap_or(Datum::Null)),
        Expr::CompoundIdentifier(ids) => {
            let idx = if ids.len() >= 2 {
                scope.resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value)?
            } else if let Some(l) = ids.last() {
                scope.resolve(None, &l.value)?
            } else {
                return Err(DbError::SemanticError("empty compound identifier".into()));
            };
            Ok(row.get(idx).cloned().unwrap_or(Datum::Null))
        }
        Expr::Nested(i) | Expr::Collate { expr: i, .. } => eval_expr(i, row, scope),
        Expr::UnaryOp { op, expr: i } => {
            let v = eval_expr(i, row, scope)?;
            if v.is_null() {
                return Ok(Datum::Null);
            }
            match op {
                UnaryOperator::Not => Ok(Datum::Bool(!v.as_bool().unwrap_or(false))),
                UnaryOperator::Plus => Ok(v),
                UnaryOperator::Minus => match v {
                    Datum::Int64(x) => Ok(Datum::Int64(x.checked_neg().ok_or_else(|| {
                        DbError::DataOutOfRange("integer negation overflow".into())
                    })?)),
                    Datum::WideDecimal(d) => Ok(Datum::WideDecimal(-d)),
                    Datum::UInt64(u) => Ok(Datum::Decimal(-Decimal::from(u))),
                    Datum::Float64(f) => Ok(Datum::Float64(-f)),
                    Datum::Decimal(d) => Ok(Datum::Decimal(
                        d.checked_mul(Decimal::NEGATIVE_ONE).ok_or_else(|| {
                            DbError::DataOutOfRange("decimal negation overflow".into())
                        })?,
                    )),
                    _ => Err(DbError::TypeError(format!("cannot negate {v:?}"))),
                },
                UnaryOperator::BitwiseNot => {
                    let u = match v {
                        Datum::UInt64(u) => u,
                        _ => v
                            .as_i64()
                            .ok_or_else(|| DbError::TypeError("bitwise ~ expects integer".into()))?
                            as u64,
                    };
                    Ok(Datum::UInt64(!u))
                }
                _ => Err(DbError::Unsupported(format!("unary operator {op}"))),
            }
        }
        Expr::BinaryOp { left, op, right } => eval_binary_op(left, op, right, row, scope),
        Expr::IsNull(e) => Ok(Datum::Bool(eval_expr(e, row, scope)?.is_null())),
        Expr::IsNotNull(e) => Ok(Datum::Bool(!eval_expr(e, row, scope)?.is_null())),
        Expr::IsTrue(e) => Ok(Datum::Bool(
            eval_expr(e, row, scope)?.as_bool() == Some(true),
        )),
        Expr::IsFalse(e) => Ok(Datum::Bool(
            eval_expr(e, row, scope)?.as_bool() == Some(false),
        )),
        Expr::In {
            expr: target,
            target: in_target,
            negated,
            ..
        } => {
            let InTarget::List(list) = in_target else {
                return Err(DbError::Unsupported("unmaterialized IN target".into()));
            };
            if let Expr::Tuple(fields) = target.as_ref() {
                return mysql::tuple_in(fields, list, *negated, row, scope);
            }
            if list.is_empty() {
                return Ok(Datum::Bool(*negated));
            }
            let tv = eval_expr(target, row, scope)?;
            if tv.is_null() {
                return Ok(Datum::Null);
            }
            let (tcol, mut has_null) = (expr_collation_info(target, scope), false);
            for item in list {
                let iv = eval_expr(item, row, scope)?;
                if iv.is_null() {
                    has_null = true;
                } else if cmp_datum_collation(
                    &tv,
                    &iv,
                    combine_collation_info(tcol, expr_collation_info(item, scope)).0,
                ) == Ordering::Equal
                {
                    return Ok(Datum::Bool(!*negated));
                }
            }
            Ok(if has_null {
                Datum::Null
            } else {
                Datum::Bool(*negated)
            })
        }
        Expr::Between {
            expr: t,
            negated,
            low,
            high,
        } => {
            let ((tv, lv, hv), col) = (
                (
                    eval_expr(t, row, scope)?,
                    eval_expr(low, row, scope)?,
                    eval_expr(high, row, scope)?,
                ),
                combine_collation_info(
                    expr_collation_info(t, scope),
                    combine_collation_info(
                        expr_collation_info(low, scope),
                        expr_collation_info(high, scope),
                    ),
                )
                .0,
            );
            let ge = (!tv.is_null() && !lv.is_null())
                .then(|| cmp_datum_collation(&tv, &lv, col) != Ordering::Less);
            let le = (!tv.is_null() && !hv.is_null())
                .then(|| cmp_datum_collation(&tv, &hv, col) != Ordering::Greater);
            Ok(match (ge, le) {
                (Some(false), _) | (_, Some(false)) => Datum::Bool(*negated),
                (Some(true), Some(true)) => Datum::Bool(!*negated),
                _ => Datum::Null,
            })
        }
        Expr::Like {
            negated,
            expr: t,
            pattern: p,
            escape_char,
            ..
        }
        | Expr::ILike {
            negated,
            expr: t,
            pattern: p,
            escape_char,
            ..
        } => {
            let col = combine_collation_info(
                expr_collation_info(t, scope),
                expr_collation_info(p, scope),
            )
            .0;
            let ci = matches!(expr, Expr::ILike { .. }) || col.is_case_insensitive();
            let esc = match escape_char {
                None => Some('\\'),
                Some(ee) => {
                    let ev = eval_expr(ee, row, scope)?;
                    if ev.is_null() {
                        return Ok(Datum::Null);
                    }
                    let mut cs: Vec<char> =
                        ev.to_string_lossy().unwrap_or_default().chars().collect();
                    if cs.len() > 1 {
                        return Err(DbError::SyntaxError(
                            "ESCAPE argument must be a single character".into(),
                        ));
                    }
                    cs.pop()
                }
            };
            let (tv, pv) = (eval_expr(t, row, scope)?, eval_expr(p, row, scope)?);
            if tv.is_null() || pv.is_null() {
                return Ok(Datum::Null);
            }
            let (tv_s, pv_s) = (
                tv.to_string_lossy().unwrap_or_default(),
                pv.to_string_lossy().unwrap_or_default(),
            );
            // PERF-26: fast zero-alloc ASCII path for MysqlGeneralCi (general_weight == to_ascii_lowercase on ASCII).
            let m = if col == Collation::MysqlGeneralCi && !(tv_s.is_ascii() && pv_s.is_ascii()) {
                let text: Vec<char> = tv_s
                    .chars()
                    .map(crate::collations::general_weight)
                    .collect();
                let pat: Vec<char> = pv_s.chars().collect();
                like_loop(&text, &compile_like_pat(&pat, '_', '%', esc), |a, b| {
                    crate::collations::general_weight(a) == b
                })
            } else {
                sql_like_match_escape(&tv_s, &pv_s, ci, esc)
            };
            Ok(Datum::Bool(m ^ *negated))
        }
        Expr::Convert {
            expr,
            charset: Some(charset),
            ..
        } if object_name_last(charset).eq_ignore_ascii_case("gbk") => {
            Ok(eval_expr(expr, row, scope)?
                .to_string_lossy()
                .map_or(Datum::Null, |t| {
                    Datum::String(crate::collations::gbk_text(&t))
                }))
        }
        Expr::RLike {
            negated,
            expr,
            pattern,
            ..
        } => {
            let (Some(v), Some(p)) = (
                eval_expr(expr, row, scope)?.to_string_lossy(),
                eval_expr(pattern, row, scope)?.to_string_lossy(),
            ) else {
                return Ok(Datum::Null);
            };
            Ok(Datum::Bool(
                mysql::compiled_regex(
                    p,
                    combine_collation_info(
                        expr_collation_info(expr, scope),
                        expr_collation_info(pattern, scope),
                    )
                    .0
                    .is_case_insensitive(),
                )?
                .is_match(&v)
                    ^ *negated,
            ))
        }
        Expr::Cast {
            expr: i, data_type, ..
        } => eval_expr(i, row, scope)?.cast_to(&sql_type_to_data_type(data_type)?),
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op_val = match operand {
                Some(op) => Some((eval_expr(op, row, scope)?, expr_collation_info(op, scope))),
                None => None,
            };
            for cw in conditions {
                let cv = eval_expr(&cw.condition, row, scope)?;
                if match &op_val {
                    Some((ov, ocol)) => {
                        !ov.is_null()
                            && !cv.is_null()
                            && cmp_datum_collation(
                                ov,
                                &cv,
                                combine_collation_info(
                                    *ocol,
                                    expr_collation_info(&cw.condition, scope),
                                )
                                .0,
                            ) == Ordering::Equal
                    }
                    None => cv.as_bool() == Some(true),
                } {
                    return eval_expr(&cw.result, row, scope);
                }
            }
            match else_result {
                Some(e) => eval_expr(e, row, scope),
                None => Ok(Datum::Null),
            }
        }
        Expr::Substring {
            expr: i,
            substring_from,
            substring_for,
            ..
        } => eval_substring(
            &eval_expr(i, row, scope)?,
            &match substring_from {
                Some(e) => eval_expr(e, row, scope)?,
                None => Datum::Int64(1),
            },
            substring_for
                .as_ref()
                .map(|e| eval_expr(e, row, scope))
                .transpose()?
                .as_ref(),
        ),
        Expr::Floor { expr: i, .. } => eval_floor_ceil(&eval_expr(i, row, scope)?, true, "FLOOR"),
        Expr::Ceil { expr: i, .. } => eval_floor_ceil(&eval_expr(i, row, scope)?, false, "CEIL"),
        Expr::Trim {
            expr: i,
            trim_where,
            trim_what,
            ..
        } => {
            let v = eval_expr(i, row, scope)?;
            if v.is_null() {
                return Ok(Datum::Null);
            }
            let s = v.to_string_lossy().unwrap_or_default();
            let what = match trim_what {
                Some(w) => {
                    let wv = eval_expr(w, row, scope)?;
                    if wv.is_null() {
                        return Ok(Datum::Null);
                    }
                    Some(wv.to_string_lossy().unwrap_or_default())
                }
                None => None,
            };
            Ok(Datum::String(
                match (trim_where, what.as_deref()) {
                    (Some(sqlparser::ast::TrimWhereField::Leading), Some(w)) => {
                        s.trim_start_matches(w)
                    }
                    (Some(sqlparser::ast::TrimWhereField::Trailing), Some(w)) => {
                        s.trim_end_matches(w)
                    }
                    (_, Some(w)) => s.trim_start_matches(w).trim_end_matches(w),
                    (Some(sqlparser::ast::TrimWhereField::Leading), None) => s.trim_start(),
                    (Some(sqlparser::ast::TrimWhereField::Trailing), None) => s.trim_end(),
                    (_, None) => s.trim(),
                }
                .to_string(),
            ))
        }
        Expr::Function(func) => eval_function(func, row, scope),
        other => Err(DbError::Unsupported(format!(
            "unsupported expression: {other}"
        ))),
    }
}
pub fn eval_predicate(expr: &Expr, row: &[Datum], scope: &RowScope) -> DbResult<bool> {
    Ok(eval_expr(expr, row, scope)?.as_bool() == Some(true))
}
fn eval_value(val: &Value) -> DbResult<Datum> {
    match val {
        Value::Null => Ok(Datum::Null),
        Value::Boolean(b) => Ok(Datum::Bool(*b)),
        Value::Number(n, _) => {
            if let Ok(i) = n.parse::<i64>() {
                return Ok(Datum::Int64(i));
            }
            if !n.contains(['e', 'E']) {
                if let Ok(d) = Decimal::from_str_exact(n) {
                    return Ok(Datum::Decimal(d));
                }
                if let Ok(d) = n.parse::<bigdecimal::BigDecimal>() {
                    return Ok(Datum::WideDecimal(d));
                }
            }
            n.parse::<f64>()
                .map(Datum::Float64)
                .map_err(|_| DbError::SyntaxError(format!("invalid numeric literal: {n}")))
        }
        Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(Datum::String(s.clone())),
        Value::HexStringLiteral(h) => hex::decode(h)
            .map(|b| Datum::Bytes(b.into()))
            .map_err(|e| DbError::SyntaxError(format!("invalid hex literal: {e}"))),
        other => Err(DbError::Unsupported(format!("literal value: {other:?}"))),
    }
}
fn cmp_ord(ord: Ordering, op: &BinaryOperator) -> bool {
    match op {
        BinaryOperator::Eq => ord == Ordering::Equal,
        BinaryOperator::NotEq => ord != Ordering::Equal,
        BinaryOperator::Lt => ord == Ordering::Less,
        BinaryOperator::LtEq => ord != Ordering::Greater,
        BinaryOperator::Gt => ord == Ordering::Greater,
        BinaryOperator::GtEq => ord != Ordering::Less,
        _ => false,
    }
}
fn flip_cmp_op(op: &BinaryOperator) -> BinaryOperator {
    match op {
        BinaryOperator::Lt => BinaryOperator::Gt,
        BinaryOperator::LtEq => BinaryOperator::GtEq,
        BinaryOperator::Gt => BinaryOperator::Lt,
        BinaryOperator::GtEq => BinaryOperator::LtEq,
        o => o.clone(),
    }
}
fn try_cmp_json_array_scalar(lv: &Datum, op: &BinaryOperator, rv: &Datum) -> Option<bool> {
    if !matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    ) {
        return None;
    }
    let is_arr = |d: &Datum| matches!(d, Datum::Jsonb(j) if j.as_ref().array_len().is_some());
    let (arr_jb, scalar, eff_op) = match (lv, rv) {
        (Datum::Jsonb(j), o) if j.as_ref().array_len().is_some() && !is_arr(o) => {
            (j, o, op.clone())
        }
        (o, Datum::Jsonb(j)) if j.as_ref().array_len().is_some() && !is_arr(o) => {
            (j, o, flip_cmp_op(op))
        }
        _ => return None,
    };
    // BUG-76: only parse explicit JSON string/object/array literals (`"..."`, `{...}`, `[...]`);
    // keep bare SQL strings ('123'/'true'/'null') as Datum::String instead of coercing to JSON scalars.
    let target = match scalar {
        Datum::Jsonb(sj) => sj.as_ref().to_datum(),
        Datum::String(s) if matches!(s.as_bytes().first(), Some(b'"' | b'{' | b'[')) => {
            Jsonb::from_json_str(s).map_or_else(|_| scalar.clone(), |j| j.as_ref().to_datum())
        }
        o => o.clone(),
    };
    if matches!(eff_op, BinaryOperator::NotEq) {
        return Some(!arr_jb.as_ref().array_iter().any(|e| {
            let d = e.to_datum();
            !d.is_null() && d.cmp_sql(&target) == Ordering::Equal
        }));
    }
    Some(arr_jb.as_ref().array_iter().any(|e| {
        let d = e.to_datum();
        !d.is_null() && cmp_ord(d.cmp_sql(&target), &eff_op)
    }))
}
pub fn eval_binary_datum(
    lv: &Datum,
    op: &BinaryOperator,
    rv: &Datum,
    eff_col: Collation,
) -> DbResult<Datum> {
    match op {
        BinaryOperator::And | BinaryOperator::Or => {
            let (is_or, l, r) = (matches!(op, BinaryOperator::Or), lv.as_bool(), rv.as_bool());
            return Ok(if l == Some(is_or) || r == Some(is_or) {
                Datum::Bool(is_or)
            } else if l == Some(!is_or) && r == Some(!is_or) {
                Datum::Bool(!is_or)
            } else {
                Datum::Null
            });
        }
        BinaryOperator::Spaceship => {
            return Ok(Datum::Bool(match (lv.is_null(), rv.is_null()) {
                (true, true) => true,
                (true, false) | (false, true) => false,
                (false, false) => try_cmp_json_array_scalar(lv, &BinaryOperator::Eq, rv)
                    .unwrap_or_else(|| cmp_datum_collation(lv, rv, eff_col) == Ordering::Equal),
            }));
        }
        BinaryOperator::Arrow | BinaryOperator::LongArrow => {
            return eval_json_arrow(lv, rv, matches!(op, BinaryOperator::LongArrow));
        }
        _ => {}
    }
    if lv.is_null() || rv.is_null() {
        return Ok(Datum::Null);
    }
    if let Some(m) = try_cmp_json_array_scalar(lv, op, rv) {
        return Ok(Datum::Bool(m));
    }
    match op {
        BinaryOperator::Eq
        | BinaryOperator::NotEq
        | BinaryOperator::Lt
        | BinaryOperator::LtEq
        | BinaryOperator::Gt
        | BinaryOperator::GtEq => Ok(Datum::Bool(cmp_ord(
            cmp_datum_collation(lv, rv, eff_col),
            op,
        ))),
        BinaryOperator::Plus
        | BinaryOperator::Minus
        | BinaryOperator::Multiply
        | BinaryOperator::Divide
        | BinaryOperator::Modulo => eval_arithmetic(lv, op, rv),
        // BUG-79 / BUG-97: implement MySQL DIV, XOR, and bitwise operators (& | ^ << >>)
        // with exponent guards before `with_scale_round(0)` to prevent OOM on huge exponents.
        BinaryOperator::MyIntegerDivide => {
            let (a, b) = (
                lv.as_big_decimal()
                    .ok_or_else(|| DbError::TypeError("DIV expects numeric operand".into()))?,
                rv.as_big_decimal()
                    .ok_or_else(|| DbError::TypeError("DIV expects numeric operand".into()))?,
            );
            if b == 0 {
                return Err(DbError::DivisionByZero);
            }
            if a == 0 {
                return Ok(Datum::Int64(0));
            }
            let int_est = (a.digits() as i128 - i128::from(a.fractional_digit_count()))
                - (b.digits() as i128 - i128::from(b.fractional_digit_count()));
            if int_est > 22 {
                return Err(DbError::DataOutOfRange("DIV result out of range".into()));
            }
            if int_est < -1 {
                return Ok(Datum::Int64(0));
            }
            let q = (a / b).with_scale_round(0, bigdecimal::RoundingMode::Down);
            if let Some(i) = q.to_i64() {
                Ok(Datum::Int64(i))
            } else if let Some(u) = q.to_u64() {
                Ok(Datum::UInt64(u))
            } else {
                Err(DbError::DataOutOfRange("DIV result out of range".into()))
            }
        }
        BinaryOperator::Xor => match (lv.as_bool(), rv.as_bool()) {
            (Some(a), Some(b)) => Ok(Datum::Bool(a ^ b)),
            _ => Ok(Datum::Null),
        },
        BinaryOperator::BitwiseAnd
        | BinaryOperator::BitwiseOr
        | BinaryOperator::BitwiseXor
        | BinaryOperator::PGBitwiseShiftLeft
        | BinaryOperator::PGBitwiseShiftRight => {
            let to_u64 = |d: &Datum| -> DbResult<u64> {
                match d {
                    Datum::UInt64(u) => Ok(*u),
                    _ => d.as_i64().map(|i| i as u64).ok_or_else(|| {
                        DbError::TypeError("bitwise operator expects integer".into())
                    }),
                }
            };
            let (a, b) = (to_u64(lv)?, to_u64(rv)?);
            let res = match op {
                BinaryOperator::BitwiseAnd => a & b,
                BinaryOperator::BitwiseOr => a | b,
                BinaryOperator::BitwiseXor => a ^ b,
                BinaryOperator::PGBitwiseShiftLeft => {
                    if b >= 64 {
                        0
                    } else {
                        a.wrapping_shl(b as u32)
                    }
                }
                BinaryOperator::PGBitwiseShiftRight => {
                    if b >= 64 {
                        0
                    } else {
                        a.wrapping_shr(b as u32)
                    }
                }
                _ => unreachable!(),
            };
            Ok(Datum::UInt64(res))
        }
        BinaryOperator::StringConcat => Ok(Datum::String(format!(
            "{}{}",
            lv.to_string_lossy().unwrap_or_default(),
            rv.to_string_lossy().unwrap_or_default()
        ))),
        _ => Err(DbError::Unsupported(format!("binary operator {op}"))),
    }
}
fn eval_binary_op(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    row: &[Datum],
    scope: &RowScope,
) -> DbResult<Datum> {
    if matches!(op, BinaryOperator::And | BinaryOperator::Or) {
        let (is_or, l) = (
            matches!(op, BinaryOperator::Or),
            eval_expr(left, row, scope)?.as_bool(),
        );
        if l == Some(is_or) {
            return Ok(Datum::Bool(is_or));
        }
        let r = eval_expr(right, row, scope)?.as_bool();
        return Ok(if r == Some(is_or) {
            Datum::Bool(is_or)
        } else if l == Some(!is_or) && r == Some(!is_or) {
            Datum::Bool(!is_or)
        } else {
            Datum::Null
        });
    }
    eval_binary_datum(
        &eval_expr(left, row, scope)?,
        op,
        &eval_expr(right, row, scope)?,
        combine_collation_info(
            expr_collation_info(left, scope),
            expr_collation_info(right, scope),
        )
        .0,
    )
}
pub fn eval_arithmetic(lv: &Datum, op: &BinaryOperator, rv: &Datum) -> DbResult<Datum> {
    let float_op = |a: f64, b: f64| match op {
        BinaryOperator::Plus => Ok(Datum::Float64(a + b)),
        BinaryOperator::Minus => Ok(Datum::Float64(a - b)),
        BinaryOperator::Multiply => Ok(Datum::Float64(a * b)),
        BinaryOperator::Divide => {
            if b == 0.0 {
                Err(DbError::DivisionByZero)
            } else {
                Ok(Datum::Float64(a / b))
            }
        }
        BinaryOperator::Modulo => {
            if b == 0.0 {
                Err(DbError::DivisionByZero)
            } else {
                Ok(Datum::Float64(a % b))
            }
        }
        _ => unreachable!(),
    };
    match (lv, rv) {
        (Datum::Int64(a), Datum::Int64(b)) => match op {
            BinaryOperator::Plus => a
                .checked_add(*b)
                .map(Datum::Int64)
                .ok_or_else(|| DbError::DataOutOfRange("BIGINT addition overflow".into())),
            BinaryOperator::Minus => a
                .checked_sub(*b)
                .map(Datum::Int64)
                .ok_or_else(|| DbError::DataOutOfRange("BIGINT subtraction overflow".into())),
            BinaryOperator::Multiply => a
                .checked_mul(*b)
                .map(Datum::Int64)
                .ok_or_else(|| DbError::DataOutOfRange("BIGINT multiplication overflow".into())),
            BinaryOperator::Divide => {
                if *b == 0 {
                    Err(DbError::DivisionByZero)
                } else {
                    Ok(Datum::Float64(*a as f64 / *b as f64))
                }
            }
            BinaryOperator::Modulo => {
                if *b == 0 {
                    Err(DbError::DivisionByZero)
                } else {
                    a.checked_rem(*b)
                        .map(Datum::Int64)
                        .ok_or_else(|| DbError::DataOutOfRange("BIGINT modulo overflow".into()))
                }
            }
            _ => unreachable!(),
        },
        (Datum::Float64(_), _) | (_, Datum::Float64(_)) => float_op(
            lv.as_f64()
                .ok_or_else(|| DbError::TypeError(format!("non-numeric operand {lv:?}")))?,
            rv.as_f64()
                .ok_or_else(|| DbError::TypeError(format!("non-numeric operand {rv:?}")))?,
        ),
        (Datum::WideDecimal(_), _)
        | (_, Datum::WideDecimal(_))
        | (Datum::UInt64(_), _)
        | (_, Datum::UInt64(_)) => {
            let (a, b) = (
                lv.as_big_decimal()
                    .ok_or_else(|| DbError::TypeError("numeric operand required".into()))?,
                rv.as_big_decimal()
                    .ok_or_else(|| DbError::TypeError("numeric operand required".into()))?,
            );
            if b == 0 && matches!(op, BinaryOperator::Divide | BinaryOperator::Modulo) {
                return Err(DbError::DivisionByZero);
            }
            // BUG-79 / BUG-97: cap WideDecimal precision and scale growth (<= 100 digits) across
            // all operators (including Modulo and exponent growth in Multiply/Divide) to prevent OOM.
            const MAX_WIDE_DIGITS: u64 = 100;
            if matches!(op, BinaryOperator::Multiply)
                && (a.digits().saturating_add(b.digits()) > MAX_WIDE_DIGITS
                    || (i128::from(a.fractional_digit_count())
                        + i128::from(b.fractional_digit_count()))
                    .unsigned_abs()
                        > u128::from(MAX_WIDE_DIGITS))
            {
                return Err(DbError::DataOutOfRange(
                    "DECIMAL multiplication precision limit exceeded".into(),
                ));
            }
            if matches!(
                op,
                BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Modulo
            ) && a
                .fractional_digit_count()
                .abs_diff(b.fractional_digit_count())
                > MAX_WIDE_DIGITS
            {
                return Err(DbError::DataOutOfRange(
                    "DECIMAL scale limit exceeded".into(),
                ));
            }
            let out = match op {
                BinaryOperator::Plus => a + b,
                BinaryOperator::Minus => a - b,
                BinaryOperator::Multiply => a * b,
                BinaryOperator::Divide => (a / b).round(38).normalized(),
                BinaryOperator::Modulo => a % b,
                _ => return Err(DbError::Unsupported(op.to_string())),
            };
            if out.digits() > MAX_WIDE_DIGITS
                || out.fractional_digit_count().unsigned_abs() > MAX_WIDE_DIGITS
            {
                return Err(DbError::DataOutOfRange(
                    "DECIMAL precision limit exceeded".into(),
                ));
            }
            Ok(Datum::exact_decimal(out))
        }
        (Datum::Decimal(_), _) | (_, Datum::Decimal(_)) => {
            let (a, b) = (
                lv.as_decimal()
                    .ok_or_else(|| DbError::TypeError("non-numeric operand".into()))?,
                rv.as_decimal()
                    .ok_or_else(|| DbError::TypeError("non-numeric operand".into()))?,
            );
            match op {
                BinaryOperator::Plus => a
                    .checked_add(b)
                    .map(Datum::Decimal)
                    .ok_or_else(|| DbError::DataOutOfRange("DECIMAL addition overflow".into())),
                BinaryOperator::Minus => a
                    .checked_sub(b)
                    .map(Datum::Decimal)
                    .ok_or_else(|| DbError::DataOutOfRange("DECIMAL subtraction overflow".into())),
                BinaryOperator::Multiply => a.checked_mul(b).map(Datum::Decimal).ok_or_else(|| {
                    DbError::DataOutOfRange("DECIMAL multiplication overflow".into())
                }),
                BinaryOperator::Divide => {
                    if b.is_zero() {
                        Err(DbError::DivisionByZero)
                    } else {
                        a.checked_div(b).map(Datum::Decimal).ok_or_else(|| {
                            DbError::DataOutOfRange("DECIMAL division overflow".into())
                        })
                    }
                }
                BinaryOperator::Modulo => {
                    if b.is_zero() {
                        Err(DbError::DivisionByZero)
                    } else {
                        a.checked_rem(b).map(Datum::Decimal).ok_or_else(|| {
                            DbError::DataOutOfRange("DECIMAL modulo overflow".into())
                        })
                    }
                }
                _ => unreachable!(),
            }
        }
        _ => float_op(
            lv.as_f64()
                .ok_or_else(|| DbError::TypeError(format!("non-numeric operand {lv:?}")))?,
            rv.as_f64()
                .ok_or_else(|| DbError::TypeError(format!("non-numeric operand {rv:?}")))?,
        ),
    }
}
fn eval_json_arrow(doc: &Datum, path_d: &Datum, unquote: bool) -> DbResult<Datum> {
    if doc.is_null() || path_d.is_null() {
        return Ok(Datum::Null);
    }
    let (jsonb, path) = (
        as_jsonb(doc)?,
        get_compiled_json_path(
            path_d
                .as_str()
                .ok_or_else(|| DbError::InvalidJson("JSON path must be a string".into()))?,
        )?,
    );
    if !path.has_wildcard {
        Ok(jsonb
            .as_ref()
            .get_by_simple_path(&path)
            .map_or(Datum::Null, |n| {
                if unquote {
                    Datum::String(n.unquote())
                } else {
                    Datum::Jsonb(n.to_owned_jsonb())
                }
            }))
    } else {
        Ok(jsonb
            .as_ref()
            .try_extract_path(&path)?
            .map_or(Datum::Null, |ex| {
                if unquote {
                    Datum::String(ex.as_ref().unquote())
                } else {
                    Datum::Jsonb(ex)
                }
            }))
    }
}
pub fn datum_to_jsonb(d: &Datum) -> DbResult<Jsonb> {
    Ok(as_jsonb(d)?.into_owned())
}
pub fn datum_to_jsonb_value(d: &Datum) -> Jsonb {
    match d {
        Datum::Jsonb(j) => j.clone(),
        Datum::Null => Jsonb::null(),
        o => Jsonb::from_serde_value(&datum_to_sql_json_value(o)),
    }
}
fn json_sub_opt(args: &[Datum], name: &str) -> DbResult<Option<Jsonb>> {
    let a = args
        .first()
        .ok_or_else(|| DbError::SemanticError(format!("{name} requires doc")))?;
    if a.is_null() {
        return Ok(None);
    }
    let doc = as_jsonb(a)?;
    match args.get(1) {
        Some(p) if p.is_null() => Ok(None),
        Some(p) => doc.as_ref().try_extract_path(&*get_compiled_json_path(
            p.as_str()
                .ok_or_else(|| DbError::InvalidJson("path must be string".into()))?,
        )?),
        None => Ok(Some(doc.into_owned())),
    }
}
fn eval_substring(s: &Datum, from: &Datum, len: Option<&Datum>) -> DbResult<Datum> {
    if s.is_null() || from.is_null() || len.is_some_and(Datum::is_null) {
        return Ok(Datum::Null);
    }
    let (chars, pos): (Vec<char>, _) = (
        s.to_string_lossy().unwrap_or_default().chars().collect(),
        from.as_i64().unwrap_or(1),
    );
    if pos == 0 {
        return Ok(Datum::String(String::new()));
    }
    let s_idx = if pos > 0 {
        usize::try_from(pos - 1).unwrap_or(chars.len())
    } else {
        let b = pos.unsigned_abs();
        if b > chars.len() as u64 {
            return Ok(Datum::String(String::new()));
        }
        chars.len() - b as usize
    };
    if s_idx >= chars.len() {
        return Ok(Datum::String(String::new()));
    }
    let end = match len {
        None => chars.len(),
        Some(l) => {
            let t = l.as_i64().unwrap_or(0);
            if t <= 0 {
                s_idx
            } else {
                s_idx
                    .saturating_add(usize::try_from(t).unwrap_or(chars.len()))
                    .min(chars.len())
            }
        }
    };
    Ok(Datum::String(chars[s_idx..end].iter().collect()))
}
fn eval_function(
    func: &sqlparser::ast::Function,
    row: &[Datum],
    scope: &RowScope,
) -> DbResult<Datum> {
    let (name, arg_exprs) = (
        object_name_last(&func.name).to_ascii_uppercase(),
        fn_arg_exprs(&func.args),
    );
    if name == "__SMDB_COL_CI" && (1..=2).contains(&arg_exprs.len()) {
        return eval_expr(arg_exprs[0], row, scope);
    }
    if name == "__SMDB_JSONB"
        && arg_exprs.len() == 1
        && let Datum::Bytes(b) = eval_expr(arg_exprs[0], row, scope)?
    {
        return Ok(Datum::Jsonb(Jsonb::from_bytes(b)?));
    }
    if name == "__SMDB_IN_SET"
        && arg_exprs.len() == 3
        && let Expr::Value(id_vw) = arg_exprs[1]
        && let Value::Number(id_s, _) = &id_vw.value
        && let Ok(id) = id_s.parse::<u64>()
        && let Some(set) = lookup_in_set(id)
    {
        let eff = combine_collation_info(
            expr_collation_info(arg_exprs[0], scope),
            (set.collation, set.coercibility),
        )
        .0;
        return Ok(set.eval(
            &eval_expr(arg_exprs[0], row, scope)?,
            matches!(arg_exprs[2], Expr::Value(vw) if vw.value == Value::Boolean(true)),
            eff,
        ));
    }
    match name.as_str() {
        "IF" => {
            if arg_exprs.len() < 3 {
                return Err(DbError::SemanticError(
                    "IF requires at least 3 arguments".into(),
                ));
            }
            return eval_expr(
                if eval_expr(arg_exprs[0], row, scope)?.as_bool() == Some(true) {
                    arg_exprs[1]
                } else {
                    arg_exprs[2]
                },
                row,
                scope,
            );
        }
        "IFNULL" => {
            if arg_exprs.len() < 2 {
                return Err(DbError::SemanticError(
                    "IFNULL requires at least 2 arguments".into(),
                ));
            }
            let a = eval_expr(arg_exprs[0], row, scope)?;
            return if a.is_null() {
                eval_expr(arg_exprs[1], row, scope)
            } else {
                Ok(a)
            };
        }
        "COALESCE" => {
            for e in &arg_exprs {
                let v = eval_expr(e, row, scope)?;
                if !v.is_null() {
                    return Ok(v);
                }
            }
            return Ok(Datum::Null);
        }
        _ => {}
    }
    let args: Vec<Datum> = arg_exprs
        .iter()
        .map(|e| eval_expr(e, row, scope))
        .collect::<DbResult<_>>()?;
    let req = |min: usize| {
        (args.len() >= min).then_some(()).ok_or_else(|| {
            DbError::SemanticError(format!("{name} requires at least {min} arguments"))
        })
    };
    let str_path = |d: &Datum| {
        get_compiled_json_path(
            d.as_str()
                .ok_or_else(|| DbError::InvalidJson("JSON path must be string".into()))?,
        )
    };
    match name.as_str() {
        "VERSION" if matches!(&func.args, FunctionArguments::List(l) if l.args.is_empty()) => {
            Ok(Datum::String(crate::info_schema::MYSQL_VERSION.into()))
        }
        "VERSION" => Err(DbError::SemanticError("VERSION takes no arguments".into())),
        "GET_LOCK" | "RELEASE_LOCK" => crate::session::named_lock(name == "GET_LOCK", &args),
        "JSON_SEARCH" => mysql::json_search(&args),
        "JSON_QUOTE" => match args.as_slice() {
            [Datum::Null] => Ok(Datum::Null),
            [Datum::String(s)] => Ok(Datum::String(
                serde_json::Value::String(s.clone()).to_string(),
            )),
            _ => Err(DbError::TypeError("JSON_QUOTE requires one string".into())),
        },
        "HEX" => match args.as_slice() {
            [Datum::Null] => Ok(Datum::Null),
            [Datum::Bytes(b)] => Ok(Datum::String(hex::encode_upper(b))),
            [Datum::String(s)] => Ok(Datum::String(hex::encode_upper(s))),
            [v] => v
                .as_i64()
                .map(|n| n as u64)
                .or_else(|| v.as_decimal()?.to_u64())
                .map(|n| Datum::String(format!("{n:X}")))
                .ok_or_else(|| DbError::TypeError("invalid HEX argument".into())),
            _ => Err(DbError::SemanticError("HEX requires one argument".into())),
        },
        "LOCATE" => {
            req(2)?;
            mysql::locate(
                &args,
                combine_collation_info(
                    expr_collation_info(arg_exprs[0], scope),
                    expr_collation_info(arg_exprs[1], scope),
                )
                .0
                .is_case_insensitive(),
            )
        }
        "JSON_SCHEMA_VALID" => {
            req(2)?;
            Ok(if args[0].is_null() || args[1].is_null() {
                Datum::Null
            } else {
                Datum::Bool(
                    validate_datum_against_schema(
                        get_compiled_json_schema(&args[0])?.as_ref(),
                        &args[1],
                    )?
                    .is_ok(),
                )
            })
        }
        "JSON_SCHEMA_VALIDATION_REPORT" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let r = match validate_datum_against_schema(
                get_compiled_json_schema(&args[0])?.as_ref(),
                &args[1],
            )? {
                Ok(()) => serde_json::json!({"valid": true}),
                Err(e) => {
                    serde_json::json!({"valid": false, "reason": e.message, "schema-failed-keyword": e.keyword, "document-location": e.path})
                }
            };
            Ok(Datum::Jsonb(Jsonb::from_serde_value(&r)))
        }
        "NULLIF" => {
            req(2)?;
            let col = combine_collation_info(
                expr_collation_info(arg_exprs[0], scope),
                expr_collation_info(arg_exprs[1], scope),
            )
            .0;
            Ok(
                if !args[0].is_null()
                    && !args[1].is_null()
                    && cmp_datum_collation(&args[0], &args[1], col) == Ordering::Equal
                {
                    Datum::Null
                } else {
                    args[0].clone()
                },
            )
        }
        "CONCAT" => Ok(if args.iter().any(Datum::is_null) {
            Datum::Null
        } else {
            Datum::String(args.iter().filter_map(Datum::to_string_lossy).collect())
        }),
        "CONCAT_WS" => Ok(if args.first().is_none_or(Datum::is_null) {
            Datum::Null
        } else {
            Datum::String(
                args[1..]
                    .iter()
                    .filter(|a| !a.is_null())
                    .filter_map(Datum::to_string_lossy)
                    .collect::<Vec<_>>()
                    .join(&args[0].to_string_lossy().unwrap_or_default()),
            )
        }),
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" => {
            req(1)?;
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            if let Datum::Bytes(b) = &args[0] {
                return Ok(Datum::Int64(b.len() as i64));
            }
            let s = args[0].to_string_lossy().unwrap_or_default();
            Ok(Datum::Int64(if name == "LENGTH" {
                s.len()
            } else {
                s.chars().count()
            } as i64))
        }
        "LOWER" | "LCASE" => Ok(args
            .first()
            .filter(|a| !a.is_null())
            .map_or(Datum::Null, |a| {
                Datum::String(a.to_string_lossy().unwrap_or_default().to_lowercase())
            })),
        "UPPER" | "UCASE" => Ok(args
            .first()
            .filter(|a| !a.is_null())
            .map_or(Datum::Null, |a| {
                Datum::String(a.to_string_lossy().unwrap_or_default().to_uppercase())
            })),
        "TRIM" => Ok(args
            .first()
            .filter(|a| !a.is_null())
            .map_or(Datum::Null, |a| {
                Datum::String(a.to_string_lossy().unwrap_or_default().trim().to_string())
            })),
        "SUBSTRING" | "SUBSTR" => {
            req(2)?;
            eval_substring(&args[0], &args[1], args.get(2))
        }
        "ABS" => match args.first().cloned().unwrap_or(Datum::Null) {
            Datum::Null => Ok(Datum::Null),
            Datum::Int64(i) => i
                .checked_abs()
                .map(Datum::Int64)
                .ok_or_else(|| DbError::DataOutOfRange("ABS(BIGINT) overflow".into())),
            Datum::WideDecimal(d) => Ok(Datum::WideDecimal(d.abs())),
            Datum::UInt64(u) => Ok(Datum::UInt64(u)),
            Datum::Float64(f) => Ok(Datum::Float64(f.abs())),
            Datum::Decimal(d) => Ok(Datum::Decimal(d.abs())),
            _ => Err(DbError::TypeError("ABS expects numeric".into())),
        },
        // BUG-39a: Use MidpointAwayFromZero consistently across Decimal, WideDecimal, and Float64.
        "ROUND" => {
            let a = args.first().cloned().unwrap_or(Datum::Null);
            if a.is_null() {
                return Ok(Datum::Null);
            }
            let dp = match args.get(1) {
                None => 0i64,
                Some(Datum::Null) => return Ok(Datum::Null),
                Some(v) => v
                    .as_i64()
                    .ok_or_else(|| DbError::TypeError("ROUND precision expects integer".into()))?,
            };
            if let Datum::WideDecimal(d) = &a {
                return Ok(Datum::WideDecimal(d.with_scale_round(
                    dp.clamp(-65, 65),
                    bigdecimal::RoundingMode::HalfUp,
                )));
            }
            if let Some(d) = a.as_decimal() {
                if dp >= 0 {
                    Ok(Datum::Decimal(d.round_dp_with_strategy(
                        dp.min(28) as u32,
                        RoundingStrategy::MidpointAwayFromZero,
                    )))
                } else if dp == -29 {
                    // Decimal can reach 7.92e28, but a rounded multiple of 1e29 needs wider storage.
                    if d.scale() == 0 && d.mantissa().unsigned_abs() >= 5 * 10u128.pow(28) {
                        Ok(Datum::exact_decimal(bigdecimal::BigDecimal::from(
                            d.mantissa().signum() * 10i128.pow(29),
                        )))
                    } else {
                        Ok(Datum::Decimal(Decimal::ZERO))
                    }
                } else if dp < -29 {
                    Ok(Datum::Decimal(Decimal::ZERO))
                } else {
                    let factor = Decimal::from(10i128.pow(dp.unsigned_abs() as u32));
                    let rounded = (d / factor)
                        .round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero);
                    match rounded.checked_mul(factor) {
                        Some(v) => Ok(Datum::Decimal(v)),
                        None => Ok(Datum::exact_decimal(
                            Datum::Decimal(rounded).as_big_decimal().unwrap()
                                * Datum::Decimal(factor).as_big_decimal().unwrap(),
                        )),
                    }
                }
            } else if let Some(f) = a.as_f64() {
                if !f.is_finite() {
                    Ok(Datum::Float64(f))
                } else if dp >= 0 {
                    if dp > 300 {
                        Ok(Datum::Float64(f))
                    } else {
                        let k = 10f64.powi(dp as i32);
                        let v = (f * k).round() / k;
                        Ok(Datum::Float64(if v.is_finite() { v } else { f }))
                    }
                } else if dp.unsigned_abs() > 308 {
                    Ok(Datum::Float64(0.0))
                } else {
                    let k = 10f64.powi(dp.unsigned_abs() as i32);
                    let v = (f / k).round() * k;
                    Ok(Datum::Float64(if v.is_finite() { v } else { f }))
                }
            } else {
                Err(DbError::TypeError("ROUND expects numeric".into()))
            }
        }
        "FLOOR" | "CEIL" | "CEILING" => {
            req(1)?;
            eval_floor_ceil(&args[0], name == "FLOOR", &name)
        }
        "NOW" | "CURRENT_TIMESTAMP" | "UTC_TIMESTAMP" => {
            let p = match args.as_slice() {
                [] => 0,
                [Datum::Int64(n @ 0..=6)] => *n as u32,
                _ => {
                    return Err(DbError::SemanticError(format!(
                        "{name} precision must be 0..6"
                    )));
                }
            };
            let unit = 10_i64.pow(6 - p);
            Ok(Datum::Timestamp(
                crate::qos::STATEMENT_MICROS
                    .try_with(|&u| u)
                    .unwrap_or_else(|_| Utc::now().timestamp_micros())
                    / unit
                    * unit,
            ))
        }
        // BUG-39b: Read STATEMENT_MICROS so UNIX_TIMESTAMP() matches NOW() within a statement.
        "UNIX_TIMESTAMP" => match args.first() {
            None => Ok(Datum::Int64(
                crate::qos::STATEMENT_MICROS
                    .try_with(|&u| u.div_euclid(1_000_000))
                    .unwrap_or_else(|_| Utc::now().timestamp()),
            )),
            Some(Datum::Null) => Ok(Datum::Null),
            Some(v) => {
                let Datum::Timestamp(us) = v.cast_to(&DataType::Timestamp)? else {
                    unreachable!()
                };
                Ok(Datum::Int64(us.div_euclid(1_000_000)))
            }
        },
        "GREATEST" | "LEAST" => {
            if args.iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let col = arg_exprs
                .iter()
                .fold((Collation::Utf8mb4Bin, Coercibility::Default), |acc, e| {
                    combine_collation_info(acc, expr_collation_info(e, scope))
                })
                .0;
            Ok(if name == "GREATEST" {
                args.into_iter()
                    .max_by(|a, b| cmp_datum_collation(a, b, col))
            } else {
                args.into_iter()
                    .min_by(|a, b| cmp_datum_collation(a, b, col))
            }
            .unwrap_or(Datum::Null))
        }
        "JSON_EXTRACT" => {
            req(2)?;
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            if args.len() == 2 {
                return eval_json_arrow(&args[0], &args[1], false);
            }
            if args[1..].iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let mut out = Vec::new();
            for p in &args[1..] {
                let has_wc = p
                    .as_str()
                    .and_then(|s| get_compiled_json_path(s).ok())
                    .is_some_and(|jp| jp.has_wildcard);
                if let Datum::Jsonb(j) = eval_json_arrow(&args[0], p, false)? {
                    match j.as_ref().to_serde_value() {
                        serde_json::Value::Array(arr) if has_wc => out.extend(arr),
                        v => out.push(v),
                    }
                }
            }
            Ok(if out.is_empty() {
                Datum::Null
            } else {
                Datum::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(out))?)
            })
        }
        "JSON_UNQUOTE" => match args.first().cloned().unwrap_or(Datum::Null) {
            Datum::Null => Ok(Datum::Null),
            Datum::Jsonb(j) => Ok(Datum::String(j.as_ref().unquote())),
            Datum::String(s) => Ok(Datum::String(
                Jsonb::from_json_str(&s)
                    .map(|j| j.as_ref().unquote())
                    .unwrap_or(s),
            )),
            o => Ok(Datum::String(o.to_string_lossy().unwrap_or_default())),
        },
        "JSON_OBJECT" => {
            if !args.len().is_multiple_of(2) {
                return Err(DbError::SemanticError(
                    "JSON_OBJECT requires an even number of arguments".into(),
                ));
            }
            let mut map = serde_json::Map::new();
            for pair in args.as_chunks::<2>().0 {
                if pair[0].is_null() {
                    return Err(DbError::InvalidJson(
                        "JSON_OBJECT key cannot be NULL".into(),
                    ));
                }
                map.insert(
                    pair[0].to_string_lossy().unwrap_or_default(),
                    datum_to_sql_json_value(&pair[1]),
                );
            }
            Ok(Datum::Jsonb(Jsonb::try_from_serde_value(
                &serde_json::Value::Object(map),
            )?))
        }
        "JSON_ARRAY" => Ok(Datum::Jsonb(Jsonb::try_from_serde_value(
            &serde_json::Value::Array(args.iter().map(datum_to_sql_json_value).collect()),
        )?)),
        "JSON_SET" | "JSON_INSERT" | "JSON_REPLACE" | "JSON_ARRAY_APPEND" => {
            if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                return Err(DbError::SemanticError(format!(
                    "{name} requires (doc, path, val, ...)"
                )));
            }
            if args[0].is_null() || args[1..].as_chunks::<2>().0.iter().any(|p| p[0].is_null()) {
                return Ok(Datum::Null);
            }
            let mut doc = datum_to_jsonb(&args[0])?;
            for pair in args[1..].as_chunks::<2>().0 {
                let (path, v) = (str_path(&pair[0])?, datum_to_jsonb_value(&pair[1]));
                doc = match name.as_str() {
                    "JSON_SET" => doc.json_set(&path, &v)?,
                    "JSON_INSERT" => doc.json_insert(&path, &v)?,
                    "JSON_REPLACE" => doc.json_replace(&path, &v)?,
                    _ => doc.json_array_append(&path, &v)?,
                };
            }
            Ok(Datum::Jsonb(doc))
        }
        "JSON_REMOVE" => {
            req(2)?;
            if args[0].is_null() || args[1..].iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let mut doc = datum_to_jsonb(&args[0])?;
            for p in &args[1..] {
                doc = doc.json_remove(&*str_path(p)?)?;
            }
            Ok(Datum::Jsonb(doc))
        }
        "JSON_MERGE_PATCH" => {
            req(2)?;
            // BUG-79: RFC 7396 / MySQL semantics: non-object patch replaces NULL (e.g. JSON_MERGE_PATCH(NULL, '[1,2]') => [1,2]).
            let mut acc: Option<Jsonb> = if args[0].is_null() {
                None
            } else {
                Some(datum_to_jsonb(&args[0])?)
            };
            for p in &args[1..] {
                if p.is_null() {
                    acc = None;
                } else {
                    let patch = as_jsonb(p)?.into_owned();
                    if patch.as_ref().object_len().is_some() {
                        acc = match acc {
                            Some(cur) => Some(cur.try_json_merge_patch(&patch)?),
                            None => None,
                        };
                    } else {
                        acc = Some(patch);
                    }
                }
            }
            Ok(acc.map_or(Datum::Null, Datum::Jsonb))
        }
        "JSON_CONTAINS" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let (cand, target) = (as_jsonb(&args[1])?, as_jsonb(&args[0])?);
            Ok(match args.get(2) {
                Some(p) if p.is_null() => Datum::Null,
                Some(p) => Datum::Int64(i64::from(
                    target
                        .as_ref()
                        .extract_path(&*str_path(p)?)
                        .is_some_and(|s| s.as_ref().contains(&cand.as_ref())),
                )),
                None => Datum::Int64(i64::from(target.as_ref().contains(&cand.as_ref()))),
            })
        }
        "JSON_CONTAINS_PATH" => {
            req(3)?;
            if args.iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let (doc, check_all) = (
                as_jsonb(&args[0])?,
                match args[1].as_str().unwrap_or("").to_ascii_lowercase().as_str() {
                    "all" => true,
                    "one" => false,
                    _ => {
                        return Err(DbError::InvalidJson(
                            "JSON_CONTAINS_PATH mode must be 'one' or 'all'".into(),
                        ));
                    }
                },
            );
            let (mut any, mut all) = (false, true);
            for p in &args[2..] {
                let f = doc.as_ref().extract_path(&*str_path(p)?).is_some();
                any |= f;
                all &= f;
            }
            Ok(Datum::Int64(i64::from(if check_all { all } else { any })))
        }
        "JSON_OVERLAPS" => {
            req(2)?;
            Ok(if args[0].is_null() || args[1].is_null() {
                Datum::Null
            } else {
                Datum::Bool(
                    as_jsonb(&args[0])?
                        .as_ref()
                        .overlaps(&as_jsonb(&args[1])?.as_ref()),
                )
            })
        }
        "__JSON_MEMBER_OF" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let (elem, arr) = (datum_to_jsonb_value(&args[0]), as_jsonb(&args[1])?);
            Ok(Datum::Bool(
                arr.as_ref()
                    .array_iter()
                    .any(|e| e.cmp_json(&elem.as_ref()) == Ordering::Equal),
            ))
        }
        "JSON_TYPE" => Ok(match args.first() {
            Some(a) if !a.is_null() => Datum::String(as_jsonb(a)?.as_ref().json_type().into()),
            _ => Datum::Null,
        }),
        "JSON_LENGTH" => Ok(json_sub_opt(&args, &name)?.map_or(Datum::Null, |t| {
            Datum::Int64(t.as_ref().json_length() as i64)
        })),
        "JSON_KEYS" => Ok(json_sub_opt(&args, &name)?
            .and_then(|t| t.as_ref().json_keys())
            .map_or(Datum::Null, Datum::Jsonb)),
        "JSON_DEPTH" => Ok(match args.first() {
            Some(a) if !a.is_null() => Datum::Int64(as_jsonb(a)?.as_ref().json_depth() as i64),
            _ => Datum::Null,
        }),
        "JSON_VALID" => Ok(match args.first() {
            Some(Datum::Jsonb(_)) => Datum::Bool(true),
            Some(Datum::String(s)) => {
                Datum::Bool(serde_json::from_str::<serde_json::Value>(s).is_ok())
            }
            Some(Datum::Null) | None => Datum::Null,
            _ => Datum::Bool(false),
        }),
        _ => Err(DbError::Unsupported(format!(
            "unsupported SQL function '{name}'"
        ))),
    }
}
fn eval_floor_ceil(arg: &Datum, is_floor: bool, name: &str) -> DbResult<Datum> {
    let from_dec = |d: Decimal| {
        let r = if is_floor { d.floor() } else { d.ceil() };
        Ok(r.to_i64().map(Datum::Int64).unwrap_or(Datum::Decimal(r)))
    };
    let from_f64 = |f: f64| {
        if !f.is_finite() {
            return Err(DbError::DataOutOfRange(format!(
                "{name} of non-finite float"
            )));
        }
        let r = if is_floor { f.floor() } else { f.ceil() };
        Ok(
            if r >= (i64::MIN as f64) && r < 9_223_372_036_854_775_808.0 {
                Datum::Int64(r as i64)
            } else {
                Datum::Float64(r)
            },
        )
    };
    match arg {
        Datum::Null => Ok(Datum::Null),
        Datum::Int64(i) => Ok(Datum::Int64(*i)),
        Datum::Bool(b) => Ok(Datum::Int64(i64::from(*b))),
        Datum::WideDecimal(d) => Ok(Datum::exact_decimal(d.with_scale_round(
            0,
            if is_floor {
                bigdecimal::RoundingMode::Floor
            } else {
                bigdecimal::RoundingMode::Ceiling
            },
        ))),
        Datum::Decimal(d) => from_dec(*d),
        Datum::Float64(f) => from_f64(*f),
        o => o
            .as_decimal()
            .map(from_dec)
            .or_else(|| o.as_f64().filter(|f| f.is_finite()).map(from_f64))
            .unwrap_or_else(|| Err(DbError::TypeError(format!("{name} expects numeric")))),
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LikePat<T> {
    Any,
    One,
    Lit(T),
}
fn compile_like_pat<T: Copy + PartialEq>(
    p: &[T],
    one: T,
    any: T,
    esc: Option<T>,
) -> Vec<LikePat<T>> {
    let (mut out, mut i) = (Vec::with_capacity(p.len()), 0);
    while i < p.len() {
        if esc == Some(p[i]) {
            if i + 1 < p.len() {
                out.push(LikePat::Lit(p[i + 1]));
                i += 2;
            } else {
                out.push(LikePat::Lit(p[i]));
                i += 1;
            }
        } else if p[i] == any {
            if !matches!(out.last(), Some(LikePat::Any)) {
                out.push(LikePat::Any);
            }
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
            Some(LikePat::One) => {
                ti += 1;
                pi += 1;
            }
            Some(LikePat::Lit(pc)) if eq(pc, t[ti]) => {
                ti += 1;
                pi += 1;
            }
            Some(LikePat::Any) => {
                sp = Some(pi);
                pi += 1;
                st = ti;
            }
            _ => {
                if let Some(s) = sp {
                    pi = s + 1;
                    st += 1;
                    ti = st;
                } else {
                    return false;
                }
            }
        }
    }
    while matches!(p.get(pi), Some(LikePat::Any)) {
        pi += 1;
    }
    pi == p.len()
}
pub fn sql_like_match(text: &str, pattern: &str, ci: bool) -> bool {
    sql_like_match_escape(text, pattern, ci, Some('\\'))
}
fn compile_unicode_like_pat(pattern: &str, ci: bool, esc: Option<char>) -> Vec<LikePat<char>> {
    let (mut out, mut chars) = (Vec::with_capacity(pattern.len()), pattern.chars());
    while let Some(c) = chars.next() {
        if esc == Some(c) {
            let l = chars.next().unwrap_or(c);
            if ci {
                out.extend(l.to_lowercase().map(LikePat::Lit));
            } else {
                out.push(LikePat::Lit(l));
            }
        } else if c == '%' {
            if !matches!(out.last(), Some(LikePat::Any)) {
                out.push(LikePat::Any);
            }
        } else if c == '_' {
            out.push(LikePat::One);
        } else if ci {
            out.extend(c.to_lowercase().map(LikePat::Lit));
        } else {
            out.push(LikePat::Lit(c));
        }
    }
    out
}
pub fn sql_like_match_escape(text: &str, pattern: &str, ci: bool, esc: Option<char>) -> bool {
    type LikeCache = moka::sync::Cache<(String, bool, Option<char>), Arc<CompiledLikePat>>;
    static CACHE: OnceLock<LikeCache> = OnceLock::new();
    let cache = CACHE.get_or_init(|| moka::sync::Cache::new(512));
    let key = (pattern.to_owned(), ci, esc);
    let compiled = cache.get_with(key, || Arc::new(CompiledLikePat::compile(pattern, ci, esc)));
    compiled.matches(text)
}
#[path = "mysql_expr.rs"]
mod mysql;
