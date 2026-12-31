//! Distribution and key properties shared by the planner and Router.
use super::*;
use crate::dist_cell::join::JoinScan;
use crate::cbo::{
    DistJoinStrategy, choose_dist_join_strategy, estimate_leaf_rows_online,
    lookup_online_table_rows,
};
use crate::cell_task::{MAX_BROADCAST_BUILD_BYTES, MAX_BROADCAST_BUILD_ROWS};

#[derive(Debug)]
struct Estimate {
    rows: u64,
    bytes: u64,
    cells: usize,
    key_covers_pk: bool,
}

#[derive(Debug)]
pub struct InnerCandidate {
    left: Estimate,
    right: Estimate,
    strategy: DistJoinStrategy,
}

impl InnerCandidate {
    /// The estimate selects the input to evaluate first. Only the completed
    /// build can prove that a broadcast or exact-key lookup fits the budget.
    pub fn build_left(&self) -> Option<bool> {
        match self.strategy {
            DistJoinStrategy::BatchKeyLookup { build_left }
            | DistJoinStrategy::BroadcastToCells { build_left }
            | DistJoinStrategy::RuntimeFilterProbe { build_left } => Some(build_left),
            _ => None,
        }
    }
}

impl LeafRef<'_> {
    fn estimate(&self, keys: &[usize], both_filtered: bool, approx_rows: Option<u64>) -> Option<Estimate> {
        let schema = &self.meta.schema;
        // JoinScan::projected folds all pushed conjuncts into one SQL string.
        let mut predicates = 0;
        for sql in self.scan.filters() {
            let expr = parse_single_expr(sql).ok()?;
            if !ex::is_deterministic_expr(&expr) {
                return None;
            }
            let mut terms = Vec::new();
            crate::planner::collect_and_conjuncts(&expr, &mut terms);
            predicates += terms.len();
        }
        // With filters on both inputs, neither side is a reliable cardinality
        // anchor. Predicates extracted from correlated OR branches often repeat
        // the same constraints. Multiplying their selectivities can make the
        // larger input look small enough for a batch lookup, losing the chance
        // to push the filtered dimension into its scan.
        if both_filtered {
            predicates = predicates.min(1);
        }
        let live_rows = approx_rows.or_else(|| {
            lookup_online_table_rows(
                self.meta.tenant_id,
                self.meta.db_id,
                schema.table_id,
                self.meta.schema_version,
                self.meta.partition_epoch,
            )
        });
        let rows = estimate_leaf_rows_online(
            schema,
            Some(self.scan.alias()),
            None,
            None,
            live_rows,
            predicates,
        )
        .ceil() as u64;
        // Estimate the projected payload, not the width of unused table columns.
        // Real row bytes and actual cardinality are checked after the build.
        let width: u64 = self
            .cols
            .iter()
            .map(|c| match &c.data_type {
                DataType::Text | DataType::Varchar(_) => 48,
                d if is_signed_int(d) || is_unsigned_int(d) => 12,
                _ => 16,
            })
            .sum();
        let pk = schema.pk_col_indices();
        let cells =
            dp::prune_placements_for_filters(schema, self.scan.alias(), self.scan.filters())
                .ok()?
                .into_iter()
                .map(|p| p.cell_id)
                .collect::<HashSet<_>>()
                .len();
        Some(Estimate {
            rows,
            bytes: rows.saturating_mul(width.max(1)),
            cells,
            key_covers_pk: !schema.has_implicit_rowid
                && !pk.is_empty()
                && pk.iter().all(|i| keys.contains(i)),
        })
    }
}

/// Candidate for a pure inner equijoin. Other kinds and expressions keep
/// their existing evaluation order and NULL/outer-row handling.
pub fn plan_inner(
    l: &LeafRef<'_>,
    r: &LeafRef<'_>,
    pairs: &[(String, String)],
) -> Option<InnerCandidate> {
    plan_inner_with_rows(l, r, pairs, None, None)
}

/// Candidate for a pure inner equijoin with optional explicit live base row counts.
pub fn plan_inner_with_rows(
    l: &LeafRef<'_>,
    r: &LeafRef<'_>,
    pairs: &[(String, String)],
    left_approx_rows: Option<u64>,
    right_approx_rows: Option<u64>,
) -> Option<InnerCandidate> {
    if pairs.is_empty()
        || std::env::var_os("SIMPLEDB_LEAF_CBO").as_deref() == Some(std::ffi::OsStr::new("off"))
    {
        return None;
    }
    let (ls, rs) = (l.scope(), r.scope());
    let mut lkeys = Vec::with_capacity(pairs.len());
    let mut rkeys = Vec::with_capacity(pairs.len());
    for (a, b) in pairs {
        let i = ex::try_resolve_col(parse_single_expr(a).ok()?.as_ref(), &ls)?;
        let j = ex::try_resolve_col(parse_single_expr(b).ok()?.as_ref(), &rs)?;
        let (x, y) = (&l.cols.get(i)?.data_type, &r.cols.get(j)?.data_type);
        if !(is_signed_int(x) && is_signed_int(y)
            || is_narrow_unsigned_int(x) && is_narrow_unsigned_int(y)
            || matches!(x, DataType::UnsignedBigInt) && matches!(y, DataType::UnsignedBigInt))
        {
            return None;
        }
        lkeys.push(*l.scan.columns().get(i)?);
        rkeys.push(*r.scan.columns().get(j)?);
    }
    let both_filtered = !l.scan.filters().is_empty() && !r.scan.filters().is_empty();
    let (left, right) = (
        l.estimate(&lkeys, both_filtered, left_approx_rows)?,
        r.estimate(&rkeys, both_filtered, right_approx_rows)?,
    );
    let strategy = choose_dist_join_strategy(
        are_leaves_colocated(l, r, pairs, false),
        right.key_covers_pk,
        left.key_covers_pk,
        true,
        true,
        left.rows,
        left.bytes,
        right.rows,
        right.bytes,
        left.cells.max(right.cells),
        MAX_BROADCAST_BUILD_BYTES,
        MAX_BROADCAST_BUILD_ROWS,
    );
    Some(InnerCandidate {
        left,
        right,
        strategy,
    })
}

pub(in crate::rel_plan) fn describe_inner(
    left: &RelPlan,
    right: &RelPlan,
    pairs: &[(String, String)],
) -> Option<String> {
    let p = plan_inner(&extract_leaf(left)?, &extract_leaf(right)?, pairs)?;
    let describe = |e: Estimate| {
        format!(
            "~{} rows/~{} B/{} cells/pk={}",
            e.rows, e.bytes, e.cells, e.key_covers_pk
        )
    };
    Some(format!(
        "[candidate={:?}, left={}, right={}, recheck at runtime]",
        p.strategy,
        describe(p.left),
        describe(p.right)
    ))
}

pub struct LeafRef<'a> {
    pub meta: &'a Arc<GlobalTableMeta>,
    pub scan: &'a JoinScan,
    pub cols: &'a [RelCol],
}

pub fn extract_leaf(node: &RelPlan) -> Option<LeafRef<'_>> {
    if let RelPlan::Leaf {
        plan,
        scan: Some(scan),
        out_cols: Some(cols),
    } = node
        && let DistributedPlan::DistributedSelect { meta, .. } = plan.as_ref()
        && meta.schema.partition.is_some()
    {
        return Some(LeafRef { meta, scan, cols });
    }
    None
}

impl LeafRef<'_> {
    pub(super) fn scope(&self) -> RowScope {
        RelTable {
            cols: self.cols.to_vec(),
            rows: vec![],
        }
        .build_scope()
    }

    // A per-partition unique index alone does not prove global uniqueness.
    // Returns true iff the projected column set covers every NOT NULL column of
    // this leaf's global primary key (where all partition columns lie within the PK).
    pub(super) fn global_primary_key_covered(&self, projected_cols: &[usize]) -> bool {
        let schema = &self.meta.schema;
        let pk = schema.pk_col_indices();
        if schema.has_implicit_rowid || pk.is_empty() {
            return false;
        }
        let mut covered_phys = Vec::with_capacity(projected_cols.len());
        for &p in projected_cols {
            let Some(&phys) = self.scan.columns().get(p) else {
                return false;
            };
            covered_phys.push(phys);
        }
        pk.iter()
            .all(|&ci| !schema.columns[ci].nullable && covered_phys.contains(&ci))
            && schema.partition.as_ref().is_some_and(|spec| {
                spec.partition_columns()
                    .iter()
                    .all(|col| schema.column_index(col).is_some_and(|ci| pk.contains(&ci)))
            })
    }
}

pub fn is_signed_int(d: &DataType) -> bool {
    matches!(
        d,
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
    )
}

pub fn is_narrow_unsigned_int(d: &DataType) -> bool {
    matches!(
        d,
        DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt
    )
}

pub fn is_unsigned_int(d: &DataType) -> bool {
    is_narrow_unsigned_int(d) || matches!(d, DataType::UnsignedBigInt)
}

/// True iff two data types + collations produce identical partition routing & memcomparable PK bytes for all equal values.
fn routing_key_compatible(
    a_dt: &DataType,
    a_coll: Collation,
    b_dt: &DataType,
    b_coll: Collation,
) -> bool {
    if is_signed_int(a_dt) && is_signed_int(b_dt) {
        return true;
    }
    // Narrow unsigned types store Datum::Int64 (MC_INT64), whereas UnsignedBigInt stores Datum::UInt64 (MC_UINT64).
    if is_narrow_unsigned_int(a_dt) && is_narrow_unsigned_int(b_dt) {
        return true;
    }
    if matches!(a_dt, DataType::UnsignedBigInt) && matches!(b_dt, DataType::UnsignedBigInt) {
        return true;
    }
    if matches!(a_dt, DataType::Date) && matches!(b_dt, DataType::Date) {
        return true;
    }
    if matches!(a_dt, DataType::Timestamp) && matches!(b_dt, DataType::Timestamp) {
        return true;
    }
    if matches!(a_dt, DataType::Varchar(_) | DataType::Text)
        && matches!(b_dt, DataType::Varchar(_) | DataType::Text)
    {
        return !a_coll.normalizes_keys() && !b_coll.normalizes_keys();
    }
    false
}

pub fn are_leaves_colocated(
    l: &LeafRef<'_>,
    r: &LeafRef<'_>,
    equi_pairs: &[(String, String)],
    membership: bool,
) -> bool {
    let (Some(ls), Some(rs)) = (
        l.meta.schema.partition.as_ref(),
        r.meta.schema.partition.as_ref(),
    ) else {
        return false;
    };
    if !ls.is_colocated_with(rs) {
        return false;
    }
    let (lp, rp) = (ls.partition_columns(), rs.partition_columns());
    if lp.is_empty() || lp.len() != rp.len() {
        return false;
    }
    let (l_scope, r_scope) = (l.scope(), r.scope());
    let mut matched = vec![false; lp.len()];
    for (lsql, rsql) in equi_pairs {
        let Some(lci) = parse_single_expr(lsql)
            .ok()
            .and_then(|e| ex::try_resolve_col(&e, &l_scope))
        else {
            continue;
        };
        let Some(rci) = (if membership {
            (r.cols.len() == 1).then_some(0)
        } else {
            parse_single_expr(rsql)
                .ok()
                .and_then(|e| ex::try_resolve_col(&e, &r_scope))
        }) else {
            continue;
        };
        let (lc, rc) = (&l.cols[lci], &r.cols[rci]);
        if !routing_key_compatible(&lc.data_type, lc.collation, &rc.data_type, rc.collation) {
            continue;
        }
        for k in 0..lp.len() {
            if lc.name.eq_ignore_ascii_case(lp[k]) && rc.name.eq_ignore_ascii_case(rp[k]) {
                matched[k] = true;
            }
        }
    }
    matched.into_iter().all(|v| v)
}
