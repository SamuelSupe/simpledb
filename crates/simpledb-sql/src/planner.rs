use crate::expr::{
    Coercibility, RowScope, datum_to_jsonb, eval_expr, fn_arg_exprs, get_compiled_json_path,
    normalize_datum_for_collation, object_name_last, parse_in_set_call,
};
use rust_decimal::prelude::ToPrimitive;
use simpledb_catalog::{IndexDef, InvertedIndexOptions, TableSchema};
use simpledb_common::jsonb::{CanonicalJsonVal, Jsonb};
use simpledb_common::{Collation, DataType, Datum};
use sqlparser::ast::{BinaryOperator, Expr, InTarget, visit_expressions};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::ops::ControlFlow;
#[derive(Debug, Clone)]
pub enum RangeBound<T> {
    Unbounded,
    Included(T),
    Excluded(T),
}
#[derive(Debug, Clone)]
pub enum InvertedPred {
    Eq {
        norm_path: String,
        val: CanonicalJsonVal,
        also_array_wildcard: bool,
    },
    Range {
        norm_path: String,
        low: RangeBound<CanonicalJsonVal>,
        high: RangeBound<CanonicalJsonVal>,
        also_array_wildcard: bool,
    },
}
#[derive(Debug, Clone)]
pub enum AccessPath {
    PkPointGet {
        pk_vals: Vec<Datum>,
    },
    PkMultiPointGet {
        pk_vals_list: Vec<Vec<Datum>>,
    },
    PkRangeScan {
        eq_prefix: Vec<Datum>,
        low: RangeBound<Datum>,
        high: RangeBound<Datum>,
    },
    IndexScan {
        index: IndexDef,
        eq_prefix: Vec<Datum>,
        low: RangeBound<Datum>,
        high: RangeBound<Datum>,
    },
    IndexMultiPointScan {
        index: IndexDef,
        prefix_list: Vec<Vec<Datum>>,
    },
    MultiValuedIndexScan {
        index: IndexDef,
        low: RangeBound<CanonicalJsonVal>,
        high: RangeBound<CanonicalJsonVal>,
    },
    InvertedIndexScan {
        index: IndexDef,
        preds: Vec<InvertedPred>,
    },
    TableScan,
}
impl AccessPath {
    pub fn describe(&self, table: &str, pruned_blobs: usize) -> String {
        match self {
            Self::PkPointGet { .. } => format!("PkPointGet({table})"),
            Self::PkMultiPointGet { pk_vals_list } => {
                format!("PkMultiPointGet({table}, keys={})", pk_vals_list.len())
            }
            Self::PkRangeScan { .. } => format!("PkRangeScan({table})"),
            Self::IndexScan { index, .. } => format!("IndexScan({table} USING {})", index.name),
            Self::IndexMultiPointScan { index, prefix_list } => format!(
                "IndexMultiPointScan({table} USING {}, keys={})",
                index.name,
                prefix_list.len()
            ),
            Self::MultiValuedIndexScan { index, .. } => {
                format!("MultiValuedIndexScan({table} USING {})", index.name)
            }
            Self::InvertedIndexScan { index, preds } => {
                let paths: Vec<&str> = preds
                    .iter()
                    .map(|p| match p {
                        InvertedPred::Eq { norm_path, .. }
                        | InvertedPred::Range { norm_path, .. } => norm_path.as_str(),
                    })
                    .collect();
                if preds.len() > 1 {
                    format!(
                        "InvertedIndexIntersect({table} USING {}, paths=[{}])",
                        index.name,
                        paths.join(", ")
                    )
                } else {
                    format!(
                        "InvertedIndexScan({table} USING {}, path={})",
                        index.name,
                        paths.first().copied().unwrap_or("$")
                    )
                }
            }
            Self::TableScan if pruned_blobs > 0 => {
                format!("TableScan({table}, pruned_blobs={pruned_blobs})")
            }
            Self::TableScan => format!("TableScan({table})"),
        }
    }
}
pub fn unique_btree_null_complete(
    schema: &TableSchema,
    idx: &IndexDef,
    non_null_prefix_len: usize,
) -> bool {
    !idx.is_unique
        || idx.columns.get(non_null_prefix_len..).is_none_or(|tail| {
            tail.iter().all(|cn| {
                schema
                    .column_index(cn)
                    .is_some_and(|ci| !schema.columns[ci].nullable)
            })
        })
}
// BUG-32: Require exact collation equality when column/expr collation is case-insensitive.
pub(crate) fn explicit_collation_conflicts(e: &Expr, col_collation: Collation) -> bool {
    let (c, coerc) = crate::expr::expr_collation_info(e, &RowScope::default());
    (coerc == Coercibility::Explicit && c != col_collation)
        || (coerc == Coercibility::Column && c.is_case_insensitive() && c != col_collation)
}
pub(crate) type SeqBounds = (Vec<Datum>, RangeBound<Datum>, RangeBound<Datum>, bool);
const MAX_MULTI_POINT_KEYS: usize = 4096;
pub(crate) fn match_col_sequence_bounds(
    schema: &TableSchema,
    rel: Option<&str>,
    cols: &[String],
    conjuncts: &[&Expr],
) -> Option<SeqBounds> {
    let mut eq_prefix = Vec::new();
    for col_name in cols {
        let col = &schema.columns[schema.column_index(col_name)?];
        let eq = find_col_eq_for(conjuncts, rel, col_name, col.collation).or_else(|| {
            col.generated.as_ref().and_then(|g| {
                let ec = crate::row_io::parse_single_expr(&g.expr_sql)
                    .ok()
                    .map(|pe| {
                        crate::expr::expr_collation(&pe, &crate::row_io::table_scope(schema, rel))
                    });
                (!ec.is_some_and(|ec| ec.is_case_insensitive() && ec != col.collation))
                    .then(|| find_expr_sql_eq(conjuncts, &g.expr_sql, schema))
                    .flatten()
            })
        });
        if let Some(c) = eq
            .and_then(|v| exact_eq_cast_for_collation(&v, &col.data_type, col.collation))
            .map(|c| normalize_datum_for_collation(&c, col.collation))
        {
            eq_prefix.push(c);
            continue;
        }
        if let Some((low, high)) =
            find_col_range_for(conjuncts, rel, col_name, &col.data_type, col.collation)
        {
            return Some((eq_prefix, low, high, true));
        }
        break;
    }
    (!eq_prefix.is_empty()).then_some((
        eq_prefix,
        RangeBound::Unbounded,
        RangeBound::Unbounded,
        false,
    ))
}
pub(crate) fn match_col_sequence_in_list(
    schema: &TableSchema,
    rel: Option<&str>,
    cols: &[String],
    conjuncts: &[&Expr],
) -> Option<(usize, Vec<Vec<Datum>>)> {
    let mut eq_prefix = Vec::new();
    for (idx, col_name) in cols.iter().enumerate() {
        let col = &schema.columns[schema.column_index(col_name)?];
        if let Some(v) = find_col_eq_for(conjuncts, rel, col_name, col.collation)
            .and_then(|v| exact_eq_cast_for_collation(&v, &col.data_type, col.collation))
            .map(|c| normalize_datum_for_collation(&c, col.collation))
        {
            eq_prefix.push(v);
            continue;
        }
        if let Some(in_vals) =
            find_col_in_list_for(conjuncts, rel, col_name, &col.data_type, col.collation)
        {
            let mut tuples: Vec<Vec<Datum>> = in_vals
                .into_iter()
                .map(|iv| {
                    let mut t = eq_prefix.clone();
                    t.push(iv);
                    t
                })
                .collect();
            tuples.sort();
            tuples.dedup();
            return Some((idx + 1, tuples));
        }
        break;
    }
    None
}
pub fn choose_access_path(schema: &TableSchema, filter: Option<&Expr>) -> AccessPath {
    choose_access_path_for(schema, None, filter)
}
pub fn choose_access_path_for(
    schema: &TableSchema,
    eff_rel: Option<&str>,
    filter: Option<&Expr>,
) -> AccessPath {
    crate::cbo::choose_access_path_cbo_inner(schema, eff_rel, filter, None, 10_000, true, &|_| {
        false
    })
    .path
}
pub fn collect_referenced_col_ids(
    schema: &TableSchema,
    exprs: &[&Expr],
    select_star: bool,
) -> Option<HashSet<u16>> {
    if select_star {
        return None;
    }
    let mut ids: HashSet<u16> = schema
        .pk_col_indices()
        .into_iter()
        .map(|i| schema.columns[i].col_id)
        .collect();
    let add = |expr: &Expr, out: &mut HashSet<u16>| {
        let _ = visit_expressions(expr, |e| {
            let n = match e {
                Expr::Identifier(id) => Some(id.value.as_str()),
                Expr::CompoundIdentifier(ids) => ids.last().map(|id| id.value.as_str()),
                _ => None,
            };
            if let Some(n) = n
                && let Some(ci) = schema.column_index(n)
            {
                out.insert(schema.columns[ci].col_id);
            }
            ControlFlow::<()>::Continue(())
        });
    };
    for e in exprs {
        add(e, &mut ids);
    }
    loop {
        let (before, mut extra) = (ids.len(), HashSet::new());
        for col in &schema.columns {
            if ids.contains(&col.col_id)
                && let Some(g) = &col.generated
                && !g.stored
                && let Ok(ge) = crate::row_io::parse_single_expr(&g.expr_sql)
            {
                add(&ge, &mut extra);
            }
        }
        ids.extend(extra);
        if ids.len() == before {
            break;
        }
    }
    Some(ids)
}
pub(crate) fn collect_and_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Nested(i) => collect_and_conjuncts(i, out),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_and_conjuncts(left, out);
            collect_and_conjuncts(right, out);
        }
        o => out.push(o),
    }
}
pub(crate) fn eval_const(expr: &Expr) -> Option<Datum> {
    crate::expr::is_deterministic_expr(expr)
        .then(|| eval_expr(expr, &[], &RowScope::default()).ok())
        .flatten()
}
pub(crate) fn is_col_ref_for(expr: &Expr, rel: Option<&str>, col: &str) -> bool {
    match expr {
        Expr::Identifier(id) => id.value.eq_ignore_ascii_case(col),
        Expr::CompoundIdentifier(ids) => match rel {
            Some(r) => {
                ids.len() == 2
                    && ids[0].value.eq_ignore_ascii_case(r)
                    && ids[1].value.eq_ignore_ascii_case(col)
            }
            None => ids
                .last()
                .is_some_and(|id| id.value.eq_ignore_ascii_case(col)),
        },
        Expr::Nested(i) => is_col_ref_for(i, rel, col),
        _ => false,
    }
}
fn find_eq_matching(
    conjuncts: &[&Expr],
    pred: impl Fn(&Expr) -> bool,
    col_collation: Option<Collation>,
) -> Option<Datum> {
    for c in conjuncts {
        if let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = c
        {
            if let Some(cc) = col_collation
                && (explicit_collation_conflicts(left, cc)
                    || explicit_collation_conflicts(right, cc))
            {
                continue;
            }
            if pred(left)
                && let Some(v) = eval_const(right)
                && !v.is_null()
            {
                return Some(v);
            }
            if pred(right)
                && let Some(v) = eval_const(left)
                && !v.is_null()
            {
                return Some(v);
            }
        }
    }
    None
}
pub(crate) fn find_col_eq_for(
    c: &[&Expr],
    rel: Option<&str>,
    col: &str,
    collation: Collation,
) -> Option<Datum> {
    find_eq_matching(c, |e| is_col_ref_for(e, rel, col), Some(collation))
}
/// Bench #07a: Collect same-column `IN` lists and `OR` equality/`IN` disjunctions (e.g. `id = 10 OR id = 39990`).
fn collect_or_eq_vals(
    expr: &Expr,
    rel: Option<&str>,
    col: &str,
    col_ty: &DataType,
    collation: Collation,
    out: &mut Vec<Datum>,
) -> bool {
    if out.len() > MAX_MULTI_POINT_KEYS {
        return false;
    }
    let push_const = |e: &Expr, out: &mut Vec<Datum>| -> bool {
        if explicit_collation_conflicts(e, collation) {
            return false;
        }
        let Some(v) = eval_const(e) else {
            return false;
        };
        if matches!(v, Datum::Jsonb(_)) {
            return false;
        }
        if let Some(cd) = exact_eq_cast_for_collation(&v, col_ty, collation) {
            out.push(normalize_datum_for_collation(&cd, collation));
        }
        true
    };
    match expr {
        Expr::Nested(i) => collect_or_eq_vals(i, rel, col, col_ty, collation, out),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Or,
            right,
        } => {
            collect_or_eq_vals(left, rel, col, col_ty, collation, out)
                && collect_or_eq_vals(right, rel, col, col_ty, collation, out)
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            if is_col_ref_for(left, rel, col) && !explicit_collation_conflicts(left, collation) {
                push_const(right, out)
            } else if is_col_ref_for(right, rel, col)
                && !explicit_collation_conflicts(right, collation)
            {
                push_const(left, out)
            } else {
                false
            }
        }
        Expr::In {
            expr: target,
            target: InTarget::List(list),
            negated: false,
            ..
        } if is_col_ref_for(target, rel, col)
            && !explicit_collation_conflicts(target, collation)
            && out.len() + list.len() <= MAX_MULTI_POINT_KEYS =>
        {
            list.iter().all(|e| push_const(e, out))
        }
        _ => false,
    }
}
pub(crate) fn find_col_in_list_for(
    conjuncts: &[&Expr],
    rel: Option<&str>,
    col: &str,
    col_ty: &DataType,
    collation: Collation,
) -> Option<Vec<Datum>> {
    if matches!(col_ty, DataType::Enum(_) | DataType::Json) {
        return None;
    }
    for c in conjuncts {
        if let Some((target, set, false)) = parse_in_set_call(c)
            && !set.needs_sql_comparison
            && is_col_ref_for(target, rel, col)
            && !explicit_collation_conflicts(target, collation)
            && !(set.coercibility == Coercibility::Explicit && set.collation != collation)
            && (!set.collation.is_case_insensitive() || set.collation == collation)
            && set.vals.len() <= MAX_MULTI_POINT_KEYS
        {
            return Some(
                set.vals
                    .iter()
                    .filter_map(|v| {
                        exact_eq_cast_for_collation(v, col_ty, collation)
                            .map(|cd| normalize_datum_for_collation(&cd, collation))
                    })
                    .collect(),
            );
        }
        if matches!(
            c,
            Expr::In {
                negated: false,
                target: InTarget::List(_),
                ..
            } | Expr::BinaryOp {
                op: BinaryOperator::Or,
                ..
            } | Expr::Nested(_)
        ) {
            let mut out = Vec::new();
            if collect_or_eq_vals(c, rel, col, col_ty, collation, &mut out)
                && out.len() <= MAX_MULTI_POINT_KEYS
            {
                return Some(out);
            }
        }
    }
    None
}
fn normalize_expr_key(s: &str) -> String {
    let (mut out, mut in_q, mut cs) = (
        String::with_capacity(s.len()),
        None::<char>,
        s.chars().peekable(),
    );
    while let Some(c) = cs.next() {
        if let Some(q) = in_q {
            out.push(c);
            if c == '\\'
                && let Some(n) = cs.next()
            {
                out.push(n);
            } else if c == q {
                if cs.peek() == Some(&q) {
                    out.push(cs.next().unwrap());
                } else {
                    in_q = None;
                }
            }
        } else if c == '\'' || c == '"' {
            in_q = Some(c);
            out.push(c);
        } else if !c.is_whitespace() && c != '`' {
            out.push(c.to_ascii_lowercase());
        }
    }
    out
}
fn is_json_extract_expr(mut e: &Expr) -> bool {
    while let Expr::Nested(i) = e {
        e = i;
    }
    matches!(
        e,
        Expr::BinaryOp {
            op: BinaryOperator::Arrow,
            ..
        }
    ) || matches!(e, Expr::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_EXTRACT"))
}
pub(crate) fn find_expr_sql_eq(c: &[&Expr], idx_sql: &str, schema: &TableSchema) -> Option<Datum> {
    let (target, parsed, scope) = (
        normalize_expr_key(idx_sql),
        crate::row_io::parse_single_expr(idx_sql).ok(),
        crate::row_io::table_scope(schema, None),
    );
    if parsed.as_deref().is_some_and(is_json_extract_expr) {
        return None;
    }
    let col_coll = parsed.as_deref().map_or(Collation::Utf8mb4Bin, |e| {
        crate::expr::expr_collation(e, &scope)
    });
    let cast_inner = parsed.as_deref().and_then(|mut e| {
        while let Expr::Nested(i) = e {
            e = i;
        }
        match e {
            Expr::Cast {
                expr: i, data_type, ..
            } if !is_json_extract_expr(i) => crate::expr::sql_type_to_data_type(data_type)
                .ok()
                .map(|dt| {
                    (
                        normalize_expr_key(&i.to_string()),
                        dt,
                        crate::expr::expr_collation(i, &scope),
                    )
                }),
            _ => None,
        }
    });
    let raw = if let Some(v) = find_eq_matching(
        c,
        |e| normalize_expr_key(&e.to_string()) == target,
        Some(col_coll),
    ) {
        match &cast_inner {
            Some((_, dt, _)) => exact_eq_cast_for_collation(&v, dt, col_coll)?,
            None => crate::row_io::canonicalize_functional_datum(v),
        }
    } else if let Some((inner_k, dt, inner_col)) = &cast_inner {
        if inner_col.is_case_insensitive() && *inner_col != col_coll {
            return None;
        }
        exact_eq_cast_for_collation(
            &find_eq_matching(
                c,
                |e| normalize_expr_key(&e.to_string()) == *inner_k,
                Some(col_coll),
            )?,
            dt,
            col_coll,
        )?
    } else {
        return None;
    };
    let v = if let Datum::Jsonb(ref j) = raw
        && j.as_ref().object_len().is_none()
        && j.as_ref().array_len().is_none()
    {
        j.as_ref().to_datum()
    } else {
        raw
    };
    Some(normalize_datum_for_collation(
        &crate::row_io::canonicalize_functional_datum(v),
        col_coll,
    ))
}
pub(crate) fn exact_eq_cast(d: &Datum, ty: &DataType) -> Option<Datum> {
    exact_eq_cast_for_collation(d, ty, Collation::Utf8mb4Bin)
}
// BUG-73: under PAD SPACE collations (MysqlGeneralCi / GbkChineseCi), trim trailing ASCII spaces
// before VARCHAR(N) length validation so `'alice   '` matches `VARCHAR(5)` `'alice'`.
pub fn exact_eq_cast_for_collation(d: &Datum, ty: &DataType, col: Collation) -> Option<Datum> {
    if d.is_null() || matches!(ty, DataType::Json) || matches!(d, Datum::Jsonb(_)) {
        return None;
    }
    let pad_space = matches!(col, Collation::MysqlGeneralCi | Collation::GbkChineseCi);
    if matches!(ty, DataType::Varchar(_) | DataType::Text) {
        let raw_s = match d {
            Datum::String(s) => Some(s.as_str()),
            Datum::Bytes(b) => std::str::from_utf8(b).ok(),
            _ => None,
        };
        if let Some(s) = raw_s {
            let eff = if pad_space && matches!(d, Datum::String(_)) {
                s.trim_end_matches(' ')
            } else {
                s
            };
            if let DataType::Varchar(Some(lim)) = ty
                && eff.chars().count() > *lim as usize
            {
                return None;
            }
            return Some(Datum::String(eff.to_owned()));
        }
    }
    // BUG-100: match ENUM members using column collation (CI + PAD SPACE) instead of case-sensitive cast_to.
    if let DataType::Enum(members) = ty {
        if let Some((i, m)) = members.iter().enumerate().find(|(_, m)| {
            crate::expr::cmp_datum_collation(&Datum::String((*m).clone()), d, col)
                == Ordering::Equal
        }) {
            return Some(Datum::Enum((i + 1) as u16, m.clone()));
        }
    }
    let c = d.cast_to(ty).ok()?;
    (crate::expr::cmp_datum_collation(&c, d, col) == Ordering::Equal).then_some(c)
}
fn cast_range_bound(
    d: &Datum,
    ty: &DataType,
    is_low: bool,
    inclusive: bool,
) -> Option<RangeBound<Datum>> {
    if d.is_null() {
        return None;
    }
    let wrap = |c| {
        if inclusive {
            RangeBound::Included(c)
        } else {
            RangeBound::Excluded(c)
        }
    };
    match ty {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => match d {
            Datum::Int64(i) => Datum::Int64(*i).cast_to(ty).ok().map(wrap),
            Datum::Decimal(dec) => {
                if dec.fract().is_zero() {
                    Datum::Int64(dec.to_i64()?).cast_to(ty).ok().map(wrap)
                } else {
                    Datum::Int64((if is_low { dec.ceil() } else { dec.floor() }).to_i64()?)
                        .cast_to(ty)
                        .ok()
                        .map(RangeBound::Included)
                }
            }
            Datum::Float64(f)
                if f.is_finite() && *f >= (i64::MIN as f64) && *f < 9_223_372_036_854_775_808.0 =>
            {
                if f.fract() != 0.0 {
                    Datum::Int64(if is_low { f.ceil() } else { f.floor() } as i64)
                        .cast_to(ty)
                        .ok()
                        .map(RangeBound::Included)
                } else {
                    Datum::Int64(*f as i64).cast_to(ty).ok().map(wrap)
                }
            }
            _ => None,
        },
        DataType::Decimal { .. } | DataType::Float | DataType::Double
            if matches!(d, Datum::Int64(_) | Datum::Float64(_) | Datum::Decimal(_)) =>
        {
            let c = d.cast_to(ty).ok()?;
            let ord = c.cmp_sql(d);
            Some(
                if (is_low && ord == Ordering::Greater) || (!is_low && ord == Ordering::Less) {
                    RangeBound::Included(c)
                } else {
                    wrap(c)
                },
            )
        }
        DataType::Varchar(_) | DataType::Text => {
            matches!(d, Datum::String(_)).then(|| wrap(d.clone()))
        }
        DataType::Date => matches!(d, Datum::Date(_)).then(|| wrap(d.clone())),
        DataType::DateTime | DataType::Timestamp => {
            matches!(d, Datum::Timestamp(_)).then(|| wrap(d.clone()))
        }
        DataType::Boolean => matches!(d, Datum::Bool(_)).then(|| wrap(d.clone())),
        _ => None,
    }
}
fn flip_cmp(op: &BinaryOperator) -> Option<BinaryOperator> {
    Some(match op {
        BinaryOperator::Eq => BinaryOperator::Eq,
        BinaryOperator::Gt => BinaryOperator::Lt,
        BinaryOperator::GtEq => BinaryOperator::LtEq,
        BinaryOperator::Lt => BinaryOperator::Gt,
        BinaryOperator::LtEq => BinaryOperator::GtEq,
        _ => return None,
    })
}
fn next_utf8_prefix(pfx: &str) -> Option<String> {
    let mut chars: Vec<char> = pfx.chars().collect();
    while let Some(c) = chars.pop() {
        let mut code = (c as u32).saturating_add(1);
        if (0xD800..=0xDFFF).contains(&code) {
            code = 0xE000;
        }
        if let Some(nc) = char::from_u32(code) {
            chars.push(nc);
            return Some(chars.into_iter().collect());
        }
    }
    None
}
fn tighten_bound<T: Clone>(
    cur: RangeBound<T>,
    cand: RangeBound<T>,
    take: Ordering,
    cmp: impl Fn(&T, &T) -> Ordering,
) -> RangeBound<T> {
    match (&cur, &cand) {
        (RangeBound::Unbounded, _) => cand,
        (_, RangeBound::Unbounded) => cur,
        (
            RangeBound::Included(a) | RangeBound::Excluded(a),
            RangeBound::Included(b) | RangeBound::Excluded(b),
        ) => match cmp(a, b) {
            o if o == take => cand,
            Ordering::Equal => {
                if matches!(cur, RangeBound::Excluded(_)) || matches!(cand, RangeBound::Excluded(_))
                {
                    RangeBound::Excluded(a.clone())
                } else {
                    RangeBound::Included(a.clone())
                }
            }
            _ => cur,
        },
    }
}
pub(crate) fn find_col_range_for(
    conjuncts: &[&Expr],
    rel: Option<&str>,
    col: &str,
    col_ty: &DataType,
    collation: Collation,
) -> Option<(RangeBound<Datum>, RangeBound<Datum>)> {
    let norm = |b: RangeBound<Datum>| match b {
        RangeBound::Included(d) => {
            RangeBound::Included(normalize_datum_for_collation(&d, collation))
        }
        RangeBound::Excluded(d) => {
            RangeBound::Excluded(normalize_datum_for_collation(&d, collation))
        }
        RangeBound::Unbounded => RangeBound::Unbounded,
    };
    let (mut low, mut high, mut matched) = (RangeBound::Unbounded, RangeBound::Unbounded, false);
    for c in conjuncts {
        match c {
            Expr::BinaryOp { left, op, right }
                if !explicit_collation_conflicts(left, collation)
                    && !explicit_collation_conflicts(right, collation) =>
            {
                let (eff_op, val_e) = if is_col_ref_for(left, rel, col) {
                    (op.clone(), right)
                } else if is_col_ref_for(right, rel, col) {
                    let Some(f) = flip_cmp(op) else {
                        continue;
                    };
                    (f, left)
                } else {
                    continue;
                };
                let Some(d) = eval_const(val_e) else {
                    continue;
                };
                match eff_op {
                    BinaryOperator::Gt | BinaryOperator::GtEq => {
                        if let Some(b) = cast_range_bound(
                            &d,
                            col_ty,
                            true,
                            matches!(eff_op, BinaryOperator::GtEq),
                        ) {
                            low = tighten_bound(low, norm(b), Ordering::Less, Datum::cmp_sql);
                            matched = true;
                        }
                    }
                    BinaryOperator::Lt | BinaryOperator::LtEq => {
                        if let Some(b) = cast_range_bound(
                            &d,
                            col_ty,
                            false,
                            matches!(eff_op, BinaryOperator::LtEq),
                        ) {
                            high = tighten_bound(high, norm(b), Ordering::Greater, Datum::cmp_sql);
                            matched = true;
                        }
                    }
                    _ => {}
                }
            }
            Expr::Between {
                expr: t,
                negated: false,
                low: le,
                high: he,
            } if is_col_ref_for(t, rel, col)
                && !explicit_collation_conflicts(t, collation)
                && !explicit_collation_conflicts(le, collation)
                && !explicit_collation_conflicts(he, collation) =>
            {
                if let (Some(ld), Some(hd)) = (eval_const(le), eval_const(he))
                    && let (Some(lb), Some(hb)) = (
                        cast_range_bound(&ld, col_ty, true, true),
                        cast_range_bound(&hd, col_ty, false, true),
                    )
                {
                    low = tighten_bound(low, norm(lb), Ordering::Less, Datum::cmp_sql);
                    high = tighten_bound(high, norm(hb), Ordering::Greater, Datum::cmp_sql);
                    matched = true;
                }
            }
            Expr::Like {
                negated: false,
                expr: t,
                pattern: p,
                escape_char: None,
                ..
            } if is_col_ref_for(t, rel, col)
                && matches!(col_ty, DataType::Varchar(_) | DataType::Text)
                && !explicit_collation_conflicts(t, collation)
                && !explicit_collation_conflicts(p, collation) =>
            {
                if let Some(Datum::String(pat)) = eval_const(p)
                    && !pat.contains('\\')
                {
                    let raw = &pat[..pat.find(['%', '_']).unwrap_or(pat.len())];
                    // BUG-30: Under MysqlGeneralCi (PAD SPACE), trailing spaces are stripped in index keys!
                    let lit = if collation == Collation::MysqlGeneralCi {
                        raw.trim_end_matches(' ')
                    } else {
                        raw
                    };
                    if !lit.is_empty()
                        && collation != Collation::GbkChineseCi
                        && (!collation.is_case_insensitive() || lit.is_ascii())
                    {
                        let lo_s = if collation == Collation::MysqlGeneralCi {
                            lit.to_ascii_uppercase()
                        } else if collation.is_case_insensitive() {
                            lit.to_ascii_lowercase()
                        } else {
                            lit.to_string()
                        };
                        low = tighten_bound(
                            low,
                            RangeBound::Included(Datum::String(lo_s.clone())),
                            Ordering::Less,
                            Datum::cmp_sql,
                        );
                        if let Some(hi) = next_utf8_prefix(&lo_s) {
                            high = tighten_bound(
                                high,
                                RangeBound::Excluded(Datum::String(hi)),
                                Ordering::Greater,
                                Datum::cmp_sql,
                            );
                        }
                        matched = true;
                    }
                }
            }
            _ => {}
        }
    }
    matched.then_some((low, high))
}
pub(crate) fn match_multivalued_bounds(
    conjuncts: &[&Expr],
    idx_sql: &str,
    elem_type: &DataType,
) -> Option<(RangeBound<CanonicalJsonVal>, RangeBound<CanonicalJsonVal>)> {
    let target = normalize_expr_key(idx_sql);
    for expr in conjuncts {
        if let Expr::Function(f) = expr {
            let (fname, es) = (
                object_name_last(&f.name).to_ascii_uppercase(),
                fn_arg_exprs(&f.args),
            );
            let datum = if fname == "__JSON_MEMBER_OF"
                && es.len() == 2
                && normalize_expr_key(&es[1].to_string()) == target
            {
                eval_const(es[0])
            } else if fname == "JSON_CONTAINS"
                && es.len() == 2
                && normalize_expr_key(&es[0].to_string()) == target
            {
                eval_const(es[1])
                    .and_then(|d| datum_to_jsonb(&d).ok())
                    .and_then(|jb| {
                        let r = jb.as_ref();
                        r.array_len()
                            .and_then(|_| r.array_iter().next())
                            .filter(|e| e.object_len().is_none() && e.array_len().is_none())
                            .map(|e| e.to_datum())
                    })
            } else {
                None
            };
            if let Some(cv) = datum
                .and_then(|d| exact_eq_cast(&d, elem_type))
                .and_then(|d| CanonicalJsonVal::from_datum(&d))
            {
                return Some((RangeBound::Included(cv.clone()), RangeBound::Included(cv)));
            }
        }
    }
    None
}
pub(crate) fn path_covered(np: &str, depth: usize, opts: &InvertedIndexOptions) -> bool {
    depth <= opts.max_depth
        && !opts.exclude_paths.iter().any(|ex| {
            np == ex || np.starts_with(&format!("{ex}.")) || np.starts_with(&format!("{ex}["))
        })
}
pub(crate) fn extract_inverted_preds(
    conjuncts: &[&Expr],
    rel: Option<&str>,
    json_col: &str,
    opts: &InvertedIndexOptions,
) -> Vec<InvertedPred> {
    let mut preds = Vec::new();
    for c in conjuncts {
        if let Expr::BinaryOp { left, op, right } = c
            && !explicit_collation_conflicts(left, Collation::Utf8mb4Bin)
            && !explicit_collation_conflicts(right, Collation::Utf8mb4Bin)
        {
            let ((np, depth, unq, is_wc), ve, eff_op) =
                if let Some(r) = extract_json_path_ref(left, rel, json_col) {
                    (r, right, op.clone())
                } else if let Some(r) = extract_json_path_ref(right, rel, json_col)
                    && let Some(f) = flip_cmp(op)
                {
                    (r, left, f)
                } else {
                    continue;
                };
            let also_wc = !unq && !is_wc;
            if !path_covered(&np, depth, opts)
                || (also_wc && !path_covered(&format!("{np}[*]"), depth + 1, opts))
            {
                continue;
            }
            let Some(raw_v) = eval_const(ve) else {
                continue;
            };
            if also_wc
                && let Datum::String(ref s) = raw_v
                && let Ok(jb) = Jsonb::from_json_str(s)
                && CanonicalJsonVal::from_jsonb_ref(&jb.as_ref())
                    .is_none_or(|p| p != CanonicalJsonVal::String(s.clone()))
            {
                continue;
            }
            let Some(cv) = to_inverted_val_ex(&raw_v, unq, is_wc) else {
                continue;
            };
            if unq && !matches!(eff_op, BinaryOperator::Eq) {
                continue;
            }
            match eff_op {
                BinaryOperator::Eq => preds.push(InvertedPred::Eq {
                    norm_path: np,
                    val: cv,
                    also_array_wildcard: also_wc,
                }),
                BinaryOperator::Gt => preds.push(InvertedPred::Range {
                    norm_path: np,
                    low: RangeBound::Excluded(cv),
                    high: RangeBound::Unbounded,
                    also_array_wildcard: also_wc,
                }),
                BinaryOperator::GtEq => preds.push(InvertedPred::Range {
                    norm_path: np,
                    low: RangeBound::Included(cv),
                    high: RangeBound::Unbounded,
                    also_array_wildcard: also_wc,
                }),
                BinaryOperator::Lt => preds.push(InvertedPred::Range {
                    norm_path: np,
                    low: RangeBound::Unbounded,
                    high: RangeBound::Excluded(cv),
                    also_array_wildcard: also_wc,
                }),
                BinaryOperator::LtEq => preds.push(InvertedPred::Range {
                    norm_path: np,
                    low: RangeBound::Unbounded,
                    high: RangeBound::Included(cv),
                    also_array_wildcard: also_wc,
                }),
                _ => {}
            }
        }
    }
    preds
}
pub(crate) fn extract_json_path_ref(
    expr: &Expr,
    rel: Option<&str>,
    json_col: &str,
) -> Option<(String, usize, bool, bool)> {
    let parse_p = |pe: &Expr, unq: bool| {
        let Datum::String(p) = eval_const(pe)? else {
            return None;
        };
        let jp = get_compiled_json_path(&p).ok()?;
        (!jp.segments.is_empty()
            && !jp
                .segments
                .iter()
                .any(|s| matches!(s, simpledb_common::jsonb::PathSegment::WildcardObject)))
        .then(|| {
            (
                jp.normalized_inverted_path(),
                jp.segments.len(),
                unq,
                jp.has_wildcard,
            )
        })
    };
    match expr {
        Expr::Nested(i) => extract_json_path_ref(i, rel, json_col),
        Expr::BinaryOp {
            left,
            op: op @ (BinaryOperator::Arrow | BinaryOperator::LongArrow),
            right,
        } if is_col_ref_for(left, rel, json_col) => {
            parse_p(right, matches!(op, BinaryOperator::LongArrow))
        }
        Expr::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_EXTRACT") => {
            let es = fn_arg_exprs(&f.args);
            (es.len() == 2 && is_col_ref_for(es[0], rel, json_col))
                .then(|| parse_p(es[1], false))
                .flatten()
        }
        Expr::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_UNQUOTE") => {
            let es = fn_arg_exprs(&f.args);
            // BUG-115: Only collapse single unquoting (`JSON_UNQUOTE(JSON_EXTRACT(...))` or
            // `JSON_UNQUOTE(col->'$.p')`). Double unquoting (`JSON_UNQUOTE(col->>'$.p')`) must
            // NOT collapse into single unquote because `"\"NYC\""` unquotes twice to `NYC`.
            if es.len() == 1
                && let Some((np, depth, false, is_wc)) = extract_json_path_ref(es[0], rel, json_col)
            {
                return Some((np, depth, true, is_wc));
            }
            None
        }
        _ => None,
    }
}
fn to_inverted_val_ex(d: &Datum, is_unquote: bool, is_wildcard: bool) -> Option<CanonicalJsonVal> {
    if d.is_null() {
        return None;
    }
    if is_unquote {
        return match d {
            Datum::String(s) => {
                let t = s.trim();
                (!matches!(t, "true" | "false" | "null")
                    && !t.starts_with('{')
                    && !t.starts_with('[')
                    && t.parse::<f64>().is_err())
                .then(|| CanonicalJsonVal::String(s.clone()))
            }
            _ => None,
        };
    }
    match d {
        Datum::String(s)
            if is_wildcard && matches!(s.as_bytes().first(), Some(b'"' | b'{' | b'[')) =>
        {
            Jsonb::from_json_str(s).map_or_else(
                |_| Some(CanonicalJsonVal::String(s.clone())),
                |jb| CanonicalJsonVal::from_jsonb_ref(&jb.as_ref()),
            )
        }
        Datum::String(s) => Some(CanonicalJsonVal::String(s.clone())),
        o => CanonicalJsonVal::from_datum(o),
    }
}
