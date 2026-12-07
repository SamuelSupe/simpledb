use std::cmp::Ordering;
use std::collections::HashSet;
use std::ops::ControlFlow;

use rust_decimal::prelude::ToPrimitive;
use simpledb_catalog::{IndexDef, IndexKind, IndexState, InvertedIndexOptions, TableSchema};
use simpledb_common::jsonb::{CanonicalJsonVal, Jsonb};
use simpledb_common::{Collation, DataType, Datum};
use sqlparser::ast::{BinaryOperator, Expr, visit_expressions};

use crate::expr::{
    RowScope, datum_to_jsonb, eval_expr, fn_arg_exprs, get_compiled_json_path,
    normalize_datum_for_collation, object_name_last,
};

#[derive(Debug, Clone)]
pub enum RangeBound<T> { Unbounded, Included(T), Excluded(T) }

#[derive(Debug, Clone)]
pub enum InvertedPred {
    Eq { norm_path: String, val: CanonicalJsonVal },
    Range { norm_path: String, low: RangeBound<CanonicalJsonVal>, high: RangeBound<CanonicalJsonVal> },
}

#[derive(Debug, Clone)]
pub enum AccessPath {
    PkPointGet { pk_vals: Vec<Datum> },
    PkRangeScan { eq_prefix: Vec<Datum>, low: RangeBound<Datum>, high: RangeBound<Datum> },
    IndexScan { index: IndexDef, eq_prefix: Vec<Datum>, low: RangeBound<Datum>, high: RangeBound<Datum> },
    MultiValuedIndexScan { index: IndexDef, low: RangeBound<CanonicalJsonVal>, high: RangeBound<CanonicalJsonVal> },
    InvertedIndexScan { index: IndexDef, preds: Vec<InvertedPred> },
    TableScan,
}

impl AccessPath {
    pub fn describe(&self, table: &str, pruned_blobs: usize) -> String {
        match self {
            Self::PkPointGet { .. } => format!("PkPointGet({table})"),
            Self::PkRangeScan { .. } => format!("PkRangeScan({table})"),
            Self::IndexScan { index, .. } => format!("IndexScan({table} USING {})", index.name),
            Self::MultiValuedIndexScan { index, .. } => format!("MultiValuedIndexScan({table} USING {})", index.name),
            Self::InvertedIndexScan { index, preds } => {
                let paths: Vec<&str> = preds.iter().map(|p| match p { InvertedPred::Eq { norm_path, .. } | InvertedPred::Range { norm_path, .. } => norm_path.as_str() }).collect();
                if preds.len() > 1 { format!("InvertedIndexIntersect({table} USING {}, paths=[{}])", index.name, paths.join(", ")) }
                else { format!("InvertedIndexScan({table} USING {}, path={})", index.name, paths.first().copied().unwrap_or("$")) }
            }
            Self::TableScan if pruned_blobs > 0 => format!("TableScan({table}, pruned_blobs={pruned_blobs})"),
            Self::TableScan => format!("TableScan({table})"),
        }
    }
}

fn explicit_collation_conflicts(e: &Expr, col_collation: Collation) -> bool {
    match e {
        Expr::Collate { collation, .. } => Collation::from_name(&collation.to_string()).is_case_insensitive() != col_collation.is_case_insensitive(),
        Expr::Nested(inner) => explicit_collation_conflicts(inner, col_collation),
        _ => false,
    }
}

type SeqBounds = (Vec<Datum>, RangeBound<Datum>, RangeBound<Datum>, bool);

fn match_col_sequence_bounds(
    schema: &TableSchema,
    cols: &[String],
    conjuncts: &[&Expr],
) -> Option<SeqBounds> {
    let mut eq_prefix = Vec::new();
    for col_name in cols {
        let ci = schema.column_index(col_name)?;
        let col = &schema.columns[ci];
        let eq = find_col_eq(conjuncts, col_name, col.collation)
            .or_else(|| col.generated.as_ref().and_then(|g| find_expr_sql_eq(conjuncts, &g.expr_sql, schema)));
        if let Some(c) = eq.and_then(|v| exact_eq_cast(&v, &col.data_type)).map(|c| normalize_datum_for_collation(&c, col.collation)) {
            eq_prefix.push(c);
            continue;
        }
        if let Some((low, high)) = find_col_range(conjuncts, col_name, &col.data_type, col.collation) {
            return Some((eq_prefix, low, high, true));
        }
        break;
    }
    (!eq_prefix.is_empty()).then_some((eq_prefix, RangeBound::Unbounded, RangeBound::Unbounded, false))
}

pub fn choose_access_path(schema: &TableSchema, filter: Option<&Expr>) -> AccessPath {
    let Some(where_expr) = filter else { return AccessPath::TableScan; };
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(where_expr, &mut conjuncts);

    if !schema.has_implicit_rowid && !schema.primary_key.is_empty() {
        let mut pk_vals = Vec::with_capacity(schema.primary_key.len());
        if schema.primary_key.iter().all(|pk| {
            schema.column_index(pk).and_then(|ci| {
                let col = &schema.columns[ci];
                find_col_eq(&conjuncts, pk, col.collation).and_then(|v| exact_eq_cast(&v, &col.data_type)).map(|c| normalize_datum_for_collation(&c, col.collation))
            }).is_some_and(|c| { pk_vals.push(c); true })
        }) { return AccessPath::PkPointGet { pk_vals }; }
    }

    let pk_cand = (!schema.has_implicit_rowid && !schema.primary_key.is_empty())
        .then(|| match_col_sequence_bounds(schema, &schema.primary_key, &conjuncts))
        .flatten();
    let pk_eq_len = pk_cand.as_ref().map_or(0, |(eq, _, _, _)| eq.len());

    type SecCand = (IndexDef, Vec<Datum>, RangeBound<Datum>, RangeBound<Datum>, bool, (usize, usize, usize));
    let mut best_sec: Option<SecCand> = None;
    for idx in schema.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        let matched = match &idx.kind {
            IndexKind::BTree => match_col_sequence_bounds(schema, &idx.columns, &conjuncts),
            IndexKind::Functional { expr_sql } => find_expr_sql_eq(&conjuncts, expr_sql, schema)
                .map(|v| (vec![v], RangeBound::Unbounded, RangeBound::Unbounded, false)),
            _ => None,
        };
        if let Some((eq_prefix, low, high, has_range)) = matched {
            let col_len = match &idx.kind { IndexKind::BTree => idx.columns.len(), _ => 1 };
            let full_unique = usize::from(idx.is_unique && eq_prefix.len() == col_len && col_len > 0);
            let score = (full_unique, eq_prefix.len(), usize::from(has_range));
            if best_sec.as_ref().is_none_or(|b| score > b.5) {
                best_sec = Some((idx.clone(), eq_prefix, low, high, has_range, score));
            }
        }
    }

    // Prefer secondary index equality when it matches a full UNIQUE key or more equality prefix columns than the clustered PK.
    if let Some((ref idx, ref eq_prefix, ref low, ref high, _, (full_unique, sec_eq_len, _))) = best_sec
        && sec_eq_len > 0 && (full_unique > 0 || sec_eq_len > pk_eq_len)
    {
        return AccessPath::IndexScan { index: idx.clone(), eq_prefix: eq_prefix.clone(), low: low.clone(), high: high.clone() };
    }
    if let Some((ref eq_prefix, ref low, ref high, _)) = pk_cand && !eq_prefix.is_empty() {
        return AccessPath::PkRangeScan { eq_prefix: eq_prefix.clone(), low: low.clone(), high: high.clone() };
    }

    for idx in schema.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        if let IndexKind::MultiValued { expr_sql, elem_type } = &idx.kind && let Some((low, high)) = match_multivalued_bounds(&conjuncts, expr_sql, elem_type) {
            return AccessPath::MultiValuedIndexScan { index: idx.clone(), low, high };
        }
    }
    for idx in schema.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        if let IndexKind::Inverted(opts) = &idx.kind && let Some(jcol) = idx.columns.first() {
            let preds = extract_inverted_preds(&conjuncts, jcol, opts);
            if !preds.is_empty() { return AccessPath::InvertedIndexScan { index: idx.clone(), preds }; }
        }
    }
    if let Some((eq_prefix, low, high, has_range)) = pk_cand && (!eq_prefix.is_empty() || has_range) {
        return AccessPath::PkRangeScan { eq_prefix, low, high };
    }
    if let Some((index, eq_prefix, low, high, has_range, _)) = best_sec && (!eq_prefix.is_empty() || has_range) {
        return AccessPath::IndexScan { index, eq_prefix, low, high };
    }
    AccessPath::TableScan
}

pub fn collect_referenced_col_ids(schema: &TableSchema, exprs: &[&Expr], select_star: bool) -> Option<HashSet<u16>> {
    if select_star { return None; }
    let mut ids: HashSet<u16> = schema.pk_col_indices().into_iter().map(|i| schema.columns[i].col_id).collect();
    for e in exprs { collect_expr_cols(e, schema, &mut ids); }
    loop {
        let before = ids.len();
        let mut extra = HashSet::new();
        for col in &schema.columns {
            if ids.contains(&col.col_id) && let Some(g) = &col.generated && let Ok(ge) = crate::row_io::parse_single_expr(&g.expr_sql) {
                collect_expr_cols(&ge, schema, &mut extra);
            }
        }
        ids.extend(extra);
        if ids.len() == before { break; }
    }
    Some(ids)
}

fn collect_expr_cols(expr: &Expr, schema: &TableSchema, out: &mut HashSet<u16>) {
    let _ = visit_expressions(expr, |e| {
        let name = match e { Expr::Identifier(id) => Some(id.value.as_str()), Expr::CompoundIdentifier(ids) => ids.last().map(|id| id.value.as_str()), _ => None };
        if let Some(n) = name && let Some(ci) = schema.column_index(n) { out.insert(schema.columns[ci].col_id); }
        ControlFlow::<()>::Continue(())
    });
}

fn collect_and_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Nested(inner) => collect_and_conjuncts(inner, out),
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => { collect_and_conjuncts(left, out); collect_and_conjuncts(right, out); }
        other => out.push(other),
    }
}

fn eval_const(expr: &Expr) -> Option<Datum> { eval_expr(expr, &[], &RowScope::default()).ok() }
fn is_col_ref(expr: &Expr, col: &str) -> bool {
    match expr { Expr::Identifier(id) => id.value.eq_ignore_ascii_case(col), Expr::CompoundIdentifier(ids) => ids.last().is_some_and(|id| id.value.eq_ignore_ascii_case(col)), Expr::Nested(inner) => is_col_ref(inner, col), _ => false }
}
fn find_eq_matching(conjuncts: &[&Expr], pred: impl Fn(&Expr) -> bool, col_collation: Option<Collation>) -> Option<Datum> {
    for c in conjuncts {
        if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = c {
            if let Some(cc) = col_collation && (explicit_collation_conflicts(left, cc) || explicit_collation_conflicts(right, cc)) { continue; }
            if pred(left) && let Some(v) = eval_const(right) && !v.is_null() { return Some(v); }
            if pred(right) && let Some(v) = eval_const(left) && !v.is_null() { return Some(v); }
        }
    }
    None
}
fn find_col_eq(c: &[&Expr], col: &str, collation: Collation) -> Option<Datum> { find_eq_matching(c, |e| is_col_ref(e, col), Some(collation)) }

fn normalize_expr_key(s: &str) -> String {
    let (mut out, mut in_quote, mut chars) = (String::with_capacity(s.len()), None::<char>, s.chars().peekable());
    while let Some(c) = chars.next() {
        if let Some(q) = in_quote {
            out.push(c);
            if c == '\\' && let Some(next) = chars.next() { out.push(next); }
            else if c == q { if chars.peek() == Some(&q) { out.push(chars.next().unwrap()); } else { in_quote = None; } }
        } else if c == '\'' || c == '"' { in_quote = Some(c); out.push(c); }
        else if !c.is_whitespace() && c != '`' { out.push(c.to_ascii_lowercase()); }
    }
    out
}

fn find_expr_sql_eq(c: &[&Expr], idx_sql: &str, schema: &TableSchema) -> Option<Datum> {
    let target = normalize_expr_key(idx_sql);
    let parsed = crate::row_io::parse_single_expr(idx_sql).ok();
    let scope = crate::row_io::table_scope(schema, None);
    let col_coll = parsed.as_deref().map_or(Collation::Utf8mb4Bin, |e| crate::expr::expr_collation(e, &scope));
    let cast_inner = parsed.as_deref().and_then(|e| match e {
        Expr::Cast { expr: i, data_type, .. } => crate::expr::sql_type_to_data_type(data_type).ok().map(|dt| (normalize_expr_key(&i.to_string()), dt)),
        _ => None,
    });
    let raw = if let Some(v) = find_eq_matching(c, |e| normalize_expr_key(&e.to_string()) == target, Some(col_coll)) {
        match &cast_inner {
            Some((_, dt)) => exact_eq_cast(&v, dt)?,
            None => crate::row_io::canonicalize_functional_datum(v),
        }
    } else if let Some((inner_k, dt)) = &cast_inner {
        let v = find_eq_matching(c, |e| normalize_expr_key(&e.to_string()) == *inner_k, Some(col_coll))?;
        exact_eq_cast(&v, dt)?
    } else { return None; };
    let v = if let Datum::Jsonb(ref j) = raw && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none() { j.as_ref().to_datum() } else { raw };
    let v = crate::row_io::canonicalize_functional_datum(v);
    Some(normalize_datum_for_collation(&v, col_coll))
}
fn exact_eq_cast(d: &Datum, ty: &DataType) -> Option<Datum> { let c = d.cast_to(ty).ok()?; (c.cmp_sql(d) == std::cmp::Ordering::Equal).then_some(c) }

fn cast_range_bound(d: &Datum, ty: &DataType, is_low: bool, inclusive: bool) -> Option<RangeBound<Datum>> {
    if d.is_null() { return None; }
    let wrap = |c| if inclusive { RangeBound::Included(c) } else { RangeBound::Excluded(c) };
    match ty {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => match d {
            Datum::Int64(i) => Datum::Int64(*i).cast_to(ty).ok().map(wrap),
            Datum::Decimal(dec) => if dec.fract().is_zero() { Datum::Int64(dec.to_i64()?).cast_to(ty).ok().map(wrap) }
                else { Datum::Int64((if is_low { dec.ceil() } else { dec.floor() }).to_i64()?).cast_to(ty).ok().map(RangeBound::Included) },
            Datum::Float64(f) if f.is_finite() => if *f < (i64::MIN as f64) || *f >= 9_223_372_036_854_775_808.0 { None }
                else if f.fract() != 0.0 { Datum::Int64(if is_low { f.ceil() } else { f.floor() } as i64).cast_to(ty).ok().map(RangeBound::Included) }
                else { Datum::Int64(*f as i64).cast_to(ty).ok().map(wrap) },
            _ => None,
        },
        DataType::Decimal { .. } | DataType::Float | DataType::Double => {
            if !matches!(d, Datum::Int64(_) | Datum::Float64(_) | Datum::Decimal(_)) { return None; }
            let c = d.cast_to(ty).ok()?;
            let ord = c.cmp_sql(d);
            if (is_low && ord == std::cmp::Ordering::Greater) || (!is_low && ord == std::cmp::Ordering::Less) {
                Some(RangeBound::Included(c))
            } else { Some(wrap(c)) }
        }
        DataType::Varchar(_) | DataType::Text => matches!(d, Datum::String(_)).then(|| d.clone()).map(wrap),
        DataType::Date => matches!(d, Datum::Date(_)).then(|| d.clone()).map(wrap),
        DataType::DateTime | DataType::Timestamp => matches!(d, Datum::Timestamp(_)).then(|| d.clone()).map(wrap),
        DataType::Boolean => matches!(d, Datum::Bool(_)).then(|| d.clone()).map(wrap),
        _ => None,
    }
}

fn flip_cmp(op: &BinaryOperator) -> Option<BinaryOperator> {
    Some(match op { BinaryOperator::Eq => BinaryOperator::Eq, BinaryOperator::Gt => BinaryOperator::Lt, BinaryOperator::GtEq => BinaryOperator::LtEq, BinaryOperator::Lt => BinaryOperator::Gt, BinaryOperator::LtEq => BinaryOperator::GtEq, _ => return None })
}

fn next_utf8_prefix(pfx: &str) -> Option<String> {
    let mut chars: Vec<char> = pfx.chars().collect();
    while let Some(c) = chars.pop() {
        let mut code = (c as u32).saturating_add(1);
        if (0xD800..=0xDFFF).contains(&code) { code = 0xE000; }
        if let Some(nc) = char::from_u32(code) { chars.push(nc); return Some(chars.into_iter().collect()); }
    }
    None
}

fn tighten_low_bound<T: Clone>(cur: RangeBound<T>, cand: RangeBound<T>, cmp: impl Fn(&T, &T) -> Ordering) -> RangeBound<T> {
    match (&cur, &cand) {
        (RangeBound::Unbounded, _) => cand,
        (_, RangeBound::Unbounded) => cur,
        (RangeBound::Included(a) | RangeBound::Excluded(a), RangeBound::Included(b) | RangeBound::Excluded(b)) => match cmp(a, b) {
            Ordering::Less => cand,
            Ordering::Greater => cur,
            Ordering::Equal => if matches!(cur, RangeBound::Excluded(_)) || matches!(cand, RangeBound::Excluded(_)) {
                RangeBound::Excluded(a.clone())
            } else {
                RangeBound::Included(a.clone())
            },
        },
    }
}

fn tighten_high_bound<T: Clone>(cur: RangeBound<T>, cand: RangeBound<T>, cmp: impl Fn(&T, &T) -> Ordering) -> RangeBound<T> {
    match (&cur, &cand) {
        (RangeBound::Unbounded, _) => cand,
        (_, RangeBound::Unbounded) => cur,
        (RangeBound::Included(a) | RangeBound::Excluded(a), RangeBound::Included(b) | RangeBound::Excluded(b)) => match cmp(a, b) {
            Ordering::Greater => cand,
            Ordering::Less => cur,
            Ordering::Equal => if matches!(cur, RangeBound::Excluded(_)) || matches!(cand, RangeBound::Excluded(_)) {
                RangeBound::Excluded(a.clone())
            } else {
                RangeBound::Included(a.clone())
            },
        },
    }
}

fn find_col_range(conjuncts: &[&Expr], col: &str, col_ty: &DataType, collation: Collation) -> Option<(RangeBound<Datum>, RangeBound<Datum>)> {
    let norm = |b: RangeBound<Datum>| match b { RangeBound::Included(d) => RangeBound::Included(normalize_datum_for_collation(&d, collation)), RangeBound::Excluded(d) => RangeBound::Excluded(normalize_datum_for_collation(&d, collation)), RangeBound::Unbounded => RangeBound::Unbounded };
    let cmp_d = |a: &Datum, b: &Datum| a.cmp_sql(b);
    let (mut low, mut high, mut matched) = (RangeBound::Unbounded, RangeBound::Unbounded, false);
    for c in conjuncts {
        match c {
            Expr::BinaryOp { left, op, right } => {
                if explicit_collation_conflicts(left, collation) || explicit_collation_conflicts(right, collation) { continue; }
                let (eff_op, val_e) = if is_col_ref(left, col) { (op.clone(), right) } else if is_col_ref(right, col) { let Some(f) = flip_cmp(op) else { continue; }; (f, left) } else { continue; };
                let Some(d) = eval_const(val_e) else { continue; };
                match eff_op {
                    BinaryOperator::Gt => if let Some(b) = cast_range_bound(&d, col_ty, true, false) { low = tighten_low_bound(low, norm(b), cmp_d); matched = true; }
                    BinaryOperator::GtEq => if let Some(b) = cast_range_bound(&d, col_ty, true, true) { low = tighten_low_bound(low, norm(b), cmp_d); matched = true; }
                    BinaryOperator::Lt => if let Some(b) = cast_range_bound(&d, col_ty, false, false) { high = tighten_high_bound(high, norm(b), cmp_d); matched = true; }
                    BinaryOperator::LtEq => if let Some(b) = cast_range_bound(&d, col_ty, false, true) { high = tighten_high_bound(high, norm(b), cmp_d); matched = true; }
                    _ => {}
                }
            }
            Expr::Between { expr: t, negated: false, low: le, high: he } if is_col_ref(t, col) => {
                if explicit_collation_conflicts(t, collation) || explicit_collation_conflicts(le, collation) || explicit_collation_conflicts(he, collation) { continue; }
                if let (Some(ld), Some(hd)) = (eval_const(le), eval_const(he)) && let (Some(lb), Some(hb)) = (cast_range_bound(&ld, col_ty, true, true), cast_range_bound(&hd, col_ty, false, true)) {
                    low = tighten_low_bound(low, norm(lb), cmp_d);
                    high = tighten_high_bound(high, norm(hb), cmp_d);
                    matched = true;
                }
            }
            Expr::Like { negated: false, expr: t, pattern: p, escape_char: None, .. } if is_col_ref(t, col) && matches!(col_ty, DataType::Varchar(_) | DataType::Text) => {
                if explicit_collation_conflicts(t, collation) || explicit_collation_conflicts(p, collation) { continue; }
                if let Some(Datum::String(pat)) = eval_const(p) && !pat.contains('\\') {
                    let lit = &pat[..pat.find(['%', '_']).unwrap_or(pat.len())];
                    if !lit.is_empty() && (!collation.is_case_insensitive() || lit.is_ascii()) {
                        let lo_s = if collation.is_case_insensitive() { lit.to_ascii_lowercase() } else { lit.to_string() };
                        low = tighten_low_bound(low, RangeBound::Included(Datum::String(lo_s.clone())), cmp_d);
                        if let Some(hi) = next_utf8_prefix(&lo_s) {
                            high = tighten_high_bound(high, RangeBound::Excluded(Datum::String(hi)), cmp_d);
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

fn match_multivalued_bounds(conjuncts: &[&Expr], idx_sql: &str, elem_type: &DataType) -> Option<(RangeBound<CanonicalJsonVal>, RangeBound<CanonicalJsonVal>)> {
    let target = normalize_expr_key(idx_sql);
    let (mut low, mut high, mut matched) = (RangeBound::Unbounded, RangeBound::Unbounded, false);
    for expr in conjuncts {
        match expr {
            Expr::Function(f) => {
                let (fname, es) = (object_name_last(&f.name).to_ascii_uppercase(), fn_arg_exprs(&f.args));
                if fname == "__JSON_MEMBER_OF" && es.len() == 2 && normalize_expr_key(&es[1].to_string()) == target
                    && let Some(cv) = eval_const(es[0]).and_then(|d| d.cast_to(elem_type).ok()).and_then(|d| CanonicalJsonVal::from_datum(&d))
                { return Some((RangeBound::Included(cv.clone()), RangeBound::Included(cv))); }
                if fname == "JSON_CONTAINS" && es.len() == 2 && normalize_expr_key(&es[0].to_string()) == target
                    && let Some(jb) = eval_const(es[1]).and_then(|d| datum_to_jsonb(&d).ok())
                {
                    let r = jb.as_ref();
                    let scalar_datum = if r.array_len().is_some() {
                        r.array_iter().next().filter(|e| e.object_len().is_none() && e.array_len().is_none()).map(|e| e.to_datum())
                    } else if r.object_len().is_none() {
                        Some(r.to_datum())
                    } else { None };
                    if let Some(cv) = scalar_datum.and_then(|d| d.cast_to(elem_type).ok()).and_then(|d| CanonicalJsonVal::from_datum(&d)) {
                        return Some((RangeBound::Included(cv.clone()), RangeBound::Included(cv)));
                    }
                }
            }
            Expr::BinaryOp { left, op, right } => {
                let (eff_op, ve) = if normalize_expr_key(&left.to_string()) == target { (op.clone(), right) } else if normalize_expr_key(&right.to_string()) == target { let Some(f) = flip_cmp(op) else { continue; }; (f, left) } else { continue; };
                let Some(d) = eval_const(ve) else { continue; };
                let to_cv_bound = |rb: RangeBound<Datum>| -> Option<RangeBound<CanonicalJsonVal>> {
                    match rb {
                        RangeBound::Included(v) => CanonicalJsonVal::from_datum(&v).map(RangeBound::Included),
                        RangeBound::Excluded(v) => CanonicalJsonVal::from_datum(&v).map(RangeBound::Excluded),
                        RangeBound::Unbounded => Some(RangeBound::Unbounded),
                    }
                };
                match eff_op {
                    BinaryOperator::Eq => if let Some(cv) = exact_eq_cast(&d, elem_type).and_then(|v| CanonicalJsonVal::from_datum(&v)) {
                        return Some((RangeBound::Included(cv.clone()), RangeBound::Included(cv)));
                    }
                    BinaryOperator::Gt => if let Some(b) = cast_range_bound(&d, elem_type, true, false).and_then(to_cv_bound) { low = tighten_low_bound(low, b, Ord::cmp); matched = true; }
                    BinaryOperator::GtEq => if let Some(b) = cast_range_bound(&d, elem_type, true, true).and_then(to_cv_bound) { low = tighten_low_bound(low, b, Ord::cmp); matched = true; }
                    BinaryOperator::Lt => if let Some(b) = cast_range_bound(&d, elem_type, false, false).and_then(to_cv_bound) { high = tighten_high_bound(high, b, Ord::cmp); matched = true; }
                    BinaryOperator::LtEq => if let Some(b) = cast_range_bound(&d, elem_type, false, true).and_then(to_cv_bound) { high = tighten_high_bound(high, b, Ord::cmp); matched = true; }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    matched.then_some((low, high))
}

pub(crate) fn path_covered(np: &str, depth: usize, opts: &InvertedIndexOptions) -> bool {
    depth <= opts.max_depth && !opts.exclude_paths.iter().any(|ex| np == ex || np.starts_with(&format!("{ex}.")) || np.starts_with(&format!("{ex}[")))
}

fn extract_inverted_preds(conjuncts: &[&Expr], json_col: &str, opts: &InvertedIndexOptions) -> Vec<InvertedPred> {
    let mut preds = Vec::new();
    for c in conjuncts {
        if let Expr::BinaryOp { left, op, right } = c {
            let ((np, depth, unq, is_wc), ve, eff_op) = if let Some(r) = extract_json_path_ref(left, json_col) { (r, right, op.clone()) }
            else if let Some(r) = extract_json_path_ref(right, json_col) { let Some(f) = flip_cmp(op) else { continue; }; (r, left, f) } else { continue; };
            if !path_covered(&np, depth, opts) { continue; }
            let Some(cv) = eval_const(ve).and_then(|v| to_inverted_val_ex(&v, unq, is_wc)) else { continue; };
            // `->>` unquotes JSON bool/number into strings that sort under lower CJ_BOOL/CJ_NUMBER tags: never push range bounds on `->>`.
            if unq && !matches!(eff_op, BinaryOperator::Eq) { continue; }
            match eff_op {
                BinaryOperator::Eq => preds.push(InvertedPred::Eq { norm_path: np, val: cv }),
                BinaryOperator::Gt => preds.push(InvertedPred::Range { norm_path: np, low: RangeBound::Excluded(cv), high: RangeBound::Unbounded }),
                BinaryOperator::GtEq => preds.push(InvertedPred::Range { norm_path: np, low: RangeBound::Included(cv), high: RangeBound::Unbounded }),
                BinaryOperator::Lt => preds.push(InvertedPred::Range { norm_path: np, low: RangeBound::Unbounded, high: RangeBound::Excluded(cv) }),
                BinaryOperator::LtEq => preds.push(InvertedPred::Range { norm_path: np, low: RangeBound::Unbounded, high: RangeBound::Included(cv) }),
                _ => {}
            }
        }
    }
    preds
}

fn extract_json_path_ref(expr: &Expr, json_col: &str) -> Option<(String, usize, bool, bool)> {
    match expr {
        Expr::Nested(inner) => extract_json_path_ref(inner, json_col),
        Expr::BinaryOp { left, op: op @ (BinaryOperator::Arrow | BinaryOperator::LongArrow), right } if is_col_ref(left, json_col) => {
            if let Some(Datum::String(p)) = eval_const(right) && let Ok(jp) = get_compiled_json_path(&p) {
                return Some((jp.normalized_inverted_path(), jp.segments.len(), matches!(op, BinaryOperator::LongArrow), jp.has_wildcard));
            }
            None
        }
        Expr::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_EXTRACT") => {
            let es = fn_arg_exprs(&f.args);
            if es.len() == 2 && is_col_ref(es[0], json_col) && let Some(Datum::String(p)) = eval_const(es[1]) && let Ok(jp) = get_compiled_json_path(&p) {
                return Some((jp.normalized_inverted_path(), jp.segments.len(), false, jp.has_wildcard));
            }
            None
        }
        _ => None,
    }
}

pub(crate) fn to_inverted_val(d: &Datum, is_unquote: bool) -> Option<CanonicalJsonVal> { to_inverted_val_ex(d, is_unquote, false) }

fn to_inverted_val_ex(d: &Datum, is_unquote: bool, is_wildcard: bool) -> Option<CanonicalJsonVal> {
    if d.is_null() { return None; }
    if is_unquote {
        return match d {
            Datum::String(s) => {
                let t = s.trim();
                if matches!(t, "true" | "false" | "null") || t.starts_with('{') || t.starts_with('[') || t.parse::<f64>().is_ok() { None } else { Some(CanonicalJsonVal::String(s.clone())) }
            }
            _ => None,
        };
    }
    match d {
        Datum::String(s) if is_wildcard => Jsonb::from_json_str(s).ok().and_then(|jb| CanonicalJsonVal::from_jsonb_ref(&jb.as_ref())).or_else(|| Some(CanonicalJsonVal::String(s.clone()))),
        Datum::String(s) => Some(CanonicalJsonVal::String(s.clone())),
        other => CanonicalJsonVal::from_datum(other),
    }
}
