use super::Batch;
use super::spool::{Budget, Run};
use simpledb_common::{Datum, DbError, DbResult, Row};
use simpledb_sql::{
    dist_plan::ShuffleJoinType as Join,
    rel_plan::{SemiAntiKind, batch::MatchKeys},
};
use std::collections::HashMap;

const TARGET_BUILD: u64 = 12 << 20;
const END: usize = usize::MAX;

pub(super) enum Operation {
    Join(Join, Vec<(String, String)>, Option<String>),
    Filter(SemiAntiKind),
}

fn divide(run: Run, keys: &MatchKeys, side: usize, count: usize, b: &Budget) -> DbResult<(Vec<Run>, bool)> {
    let mut parts = Run::buckets(b, count)?;
    let mut null = false;
    run.visit(|row| {
        let hash = keys.hash(&row, side)?;
        null |= hash.is_none();
        parts[hash.unwrap_or_default() as usize % count].push(&row)
    })?;
    Ok((parts, null))
}

pub(super) fn execute(left: Batch, right: Batch, op: Operation, b: &Budget) -> DbResult<Batch> {
    let (kind, keys, neq, residual, semi, membership) = match op {
        Operation::Join(kind, keys, on) => (kind, keys, vec![], on, None, false),
        Operation::Filter(SemiAntiKind::CorrelatedExists {
            corr_eqs_sql,
            inequalities,
            negated,
        }) => (Join::Inner, corr_eqs_sql, inequalities, None, Some(negated), false),
        Operation::Filter(SemiAntiKind::InSubquery { outer_expr_sql, negated }) => (
            Join::Inner,
            vec![(outer_expr_sql, String::new())],
            vec![],
            None,
            Some(negated),
            true,
        ),
        Operation::Filter(SemiAntiKind::UncorrelatedExists { negated }) => {
            return if right.run.count == 0 && negated || right.run.count != 0 && !negated {
                Ok(left)
            } else {
                Batch::empty(left.cols, b)
            };
        }
    };
    let key = MatchKeys::compile(&left.cols, &right.cols, &keys, &neq, residual.as_deref(), membership)?;
    let widths = [left.cols.len(), right.cols.len()];
    let mut cols = left.cols;
    if semi.is_none() {
        cols.extend(right.cols);
    }
    let mut out = Batch::empty(cols, b)?;
    let estimate = |r: &Run| r.bytes + 96 * r.count as u64;
    let build = usize::from(estimate(&right.run) <= estimate(&left.run));
    let size = estimate(&left.run).min(estimate(&right.run));
    let n = size.div_ceil(TARGET_BUILD).clamp(1, 128) as usize;
    let empty = right.run.count == 0;
    // Stage 1: For single-bucket joins (n == 1), skip `divide()` even for `IN`/`NOT IN`
    // membership tests — we compute `has_null` directly during the right-side scan!
    let (ls, rs, mut has_null) = if n == 1 {
        (vec![left.run], vec![right.run], false)
    } else {
        let (rs, null) = divide(right.run, &key, 1, n, b)?;
        let (ls, _) = divide(left.run, &key, 0, n, b)?;
        (ls, rs, null)
    };
    let kept = match kind {
        Join::Left => Some(0),
        Join::Right => Some(1),
        _ => None,
    };
    let padding = [vec![Datum::Null; widths[0]], vec![Datum::Null; widths[1]]];
    let emit = |o: &mut Run, side: usize, row: Row, matched: bool, has_null: bool| -> DbResult<()> {
        if let Some(negated) = semi {
            if side == 0 && matched != negated && (!membership || empty || (!has_null || !negated) && key.hash(&row, 0)?.is_some())
            {
                o.push_owned(row)?;
            }
        } else if kept == Some(side) && !matched {
            let other = &padding[1 - side];
            let joined = if side == 0 {
                [&row[..], &other[..]].concat()
            } else {
                [&other[..], &row[..]].concat()
            };
            o.push_owned(joined)?;
        }
        Ok(())
    };
    for (l, r) in ls.into_iter().zip(rs) {
        let (small, large) = if build == 0 { (l, r) } else { (r, l) };
        let _mem = b.reserve(estimate(&small))?;
        let mut index = HashMap::<u64, usize>::with_capacity(small.count);
        let mut table = Vec::with_capacity(small.count);
        small.visit(|row| {
            let h = key.hash(&row, build)?;
            if n == 1 && membership && build == 1 && h.is_none() {
                has_null = true;
            }
            let next = h
                .and_then(|k| index.insert(k, table.len()))
                .unwrap_or(END);
            table.push((row, next, false));
            Ok(())
        })?;
        // SQL `x NOT IN (..., NULL)` always yields 0 rows — short-circuit when right is build side.
        if membership && semi == Some(true) && build == 1 && has_null {
            continue;
        }
        let probe = 1 - build;
        large.visit(|row| {
            let h = key.hash(&row, probe)?;
            if n == 1 && membership && probe == 1 && h.is_none() {
                has_null = true;
            }
            let mut i = h.and_then(|k| index.get(&k).copied()).unwrap_or(END);
            let mut matched = false;
            let mut steps = 0usize;
            while i != END {
                let (candidate, next, seen) = &mut table[i];
                i = *next;
                steps += 1;
                if steps & 1023 == 0 {
                    b.qos.check_deadline()?;
                }
                if semi.is_some() && build == 0 && *seen {
                    continue;
                }
                let (l, r) = if build == 0 {
                    (&*candidate, &row)
                } else {
                    (&row, &*candidate)
                };
                if !key.matches(l, r)? {
                    continue;
                }
                matched = true;
                *seen = true;
                if semi.is_none() {
                    out.run.push_owned([&l[..], &r[..]].concat())?;
                    if kind == Join::Cross && out.run.count > 1_000_000 {
                        return Err(DbError::QueryLimitExceeded(
                            "distributed relational query exceeded row limit (1000000)".into(),
                        ));
                    }
                } else if probe == 0 {
                    break;
                }
            }
            emit(&mut out.run, probe, row, matched, has_null)
        })?;
        if kept == Some(build) || (semi.is_some() && build == 0) {
            for (row, _, matched) in table {
                emit(&mut out.run, build, row, matched, has_null)?;
            }
        }
    }
    Ok(out)
}
