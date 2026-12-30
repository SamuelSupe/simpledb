//! EXPLAIN & CBO plan formatting.
use super::*;
use crate::cbo::choose_access_path_cbo_with_hints;

fns! {
    pub(super) fn combine_scopes(ls: &Scope, rs: &Scope, lw: usize) -> Scope {
        let mut bindings = Vec::with_capacity(ls.bindings.len() + rs.bindings.len()); bindings.extend(ls.bindings.iter().cloned());
        bindings.extend(rs.bindings.iter().cloned().map(|mut b| { b.index += lw; b })); Scope { bindings }
    }
}
pub(super) type ExpLeft = (Scope, Vec<Dt>, u64, Option<ArcSchema>, bool);
pub(super) type ExpRight<'a> = (&'a Schema, u64, Side<'a>, &'a str, Option<&'a TableStats>);
pub(super) type ExpJoin<'a> = (ExpRight<'a>, Option<Jk>, Option<&'a E>);
pub(super) type ExpSel<'a> = (&'a Query, &'a Select, &'a [String]);
pub(super) type ApIn<'a> = (Option<&'a str>, Option<&'a E>, ColSet<'a>);
pub(super) type Flags4 = (bool, bool, bool, bool);
pub(super) enum ExplainFmt { Traditional, Json, Tree, Analyze }
#[derive(Clone, Default)]
struct ExplainRow {
    id: Option<i64>,
    select_type: String,
    table: Option<String>,
    partitions: Option<String>,
    acc_type: Option<String>,
    possible_keys: Option<String>,
    key: Option<String>,
    key_len: Option<String>,
    ref_str: Option<String>,
    rows: Option<i64>,
    filtered: Option<f64>,
    extra: Option<String>,
}
impl ExplainRow {
    fn into_datum_row(self) -> Row {
        vec![
            self.id.map_or(D::Null, D::Int64),
            dstr(self.select_type),
            self.table.map_or(D::Null, dstr),
            self.partitions.map_or(D::Null, dstr),
            self.acc_type.map_or(D::Null, dstr),
            self.possible_keys.map_or(D::Null, dstr),
            self.key.map_or(D::Null, dstr),
            self.key_len.map_or(D::Null, dstr),
            self.ref_str.map_or(D::Null, dstr),
            self.rows.map_or(D::Null, D::Int64),
            self.filtered.map_or(D::Null, D::Float64),
            self.extra.map_or(D::Null, dstr),
        ]
    }
}
fn charset_max_bytes(coll: Coll) -> usize {
    match coll.charset().to_ascii_lowercase().as_str() {
        "latin1" | "ascii" | "binary" => 1,
        "gbk" => 2,
        "utf8mb3" | "utf8" => 3,
        _ => 4,
    }
}
fn packed_decimal_bytes(precision: u8, scale: u8) -> usize {
    const REM_BYTES: [usize; 9] = [0, 1, 1, 2, 2, 3, 3, 4, 4];
    let dig = |d: usize| (d / 9) * 4 + REM_BYTES[d % 9];
    dig(usize::from(precision.saturating_sub(scale))) + dig(usize::from(scale))
}
fn est_dt_key_len(dt: &Dt, coll: Coll, is_fixed_char: bool, prefix_len: Option<u32>) -> usize {
    if let Some(p) = prefix_len {
        let p = p as usize;
        return match dt {
            Dt::Varchar(_) | Dt::Text => p * charset_max_bytes(coll) + 2,
            Dt::Varbinary(_) | Dt::Blob => p + 2,
            Dt::Binary(_) => p,
            _ => est_dt_key_len(dt, coll, is_fixed_char, None),
        };
    }
    match dt {
        Dt::Boolean | Dt::TinyInt | Dt::UnsignedTinyInt | Dt::Year => 1,
        Dt::SmallInt | Dt::UnsignedSmallInt => 2,
        Dt::MediumInt | Dt::UnsignedMediumInt | Dt::Date => 3,
        Dt::Int | Dt::UnsignedInt | Dt::Float | Dt::Timestamp => 4,
        Dt::TimestampFsp(f) => 4 + usize::from((*f).div_ceil(2)),
        Dt::DateTime => 5,
        Dt::DateTimeFsp(f) => 5 + usize::from((*f).div_ceil(2)),
        Dt::Time => 3,
        Dt::TimeFsp(f) => 3 + usize::from((*f).div_ceil(2)),
        Dt::BigInt | Dt::UnsignedBigInt | Dt::Double => 8,
        Dt::Decimal { precision, scale } => packed_decimal_bytes(*precision, *scale),
        Dt::Varchar(Some(n)) => {
            let bytes = (*n as usize) * charset_max_bytes(coll);
            let len_pfx = if is_fixed_char { 0 } else if bytes <= 255 { 1 } else { 2 };
            bytes + len_pfx
        }
        Dt::Binary(n) => *n as usize,
        Dt::Varbinary(n) => (*n as usize) + if *n <= 255 { 1 } else { 2 },
        Dt::Enum(ms) => if ms.len() <= 255 { 1 } else { 2 },
        Dt::Bit(b) => (*b as usize).div_ceil(8),
        Dt::Text | Dt::Blob | Dt::Json | Dt::Varchar(None) => 3072,
    }
}
fn est_col_key_len(col: &Col, prefix_len: Option<u32>) -> usize {
    est_dt_key_len(&col.data_type, col.collation, fixed_char_len(col).is_some(), prefix_len)
        + usize::from(col.nullable)
}
fn est_ap_key_len_and_ref(s: &Schema, ap: &Ap) -> (Option<String>, Option<String>) {
    let cols_len = |names: &[String], pfx_lens: &[Option<u32>], cnt: usize| -> Option<String> {
        if cnt == 0 { return None; }
        let sum: usize = names.iter().take(cnt).enumerate()
            .filter_map(|(i, n)| {
                let ci = s.column_index(n)?;
                Some(est_col_key_len(&s.columns[ci], pfx_lens.get(i).copied().flatten()))
            })
            .sum();
        (sum > 0).then(|| sum.to_string())
    };
    match ap {
        Ap::PkPointGet { pk_vals } => (
            cols_len(&s.primary_key, &[], pk_vals.len()),
            Some(vec!["const"; pk_vals.len().max(1)].join(",")),
        ),
        Ap::PkMultiPointGet { .. } => (cols_len(&s.primary_key, &[], s.primary_key.len()), None),
        Ap::PkRangeScan { eq_prefix, low, high } => {
            let n = eq_prefix.len() + usize::from(!matches!((low, high), (Rb::Unbounded, Rb::Unbounded)));
            (cols_len(&s.primary_key, &[], n.max(1)), None)
        }
        Ap::IndexScan { index, eq_prefix, low, high } => {
            let has_rng = !matches!((low, high), (Rb::Unbounded, Rb::Unbounded));
            let n = (eq_prefix.len() + usize::from(has_rng)).max(1);
            let r = if !has_rng && !eq_prefix.is_empty() {
                Some(vec!["const"; eq_prefix.len()].join(","))
            } else { None };
            (cols_len(&index.columns, &index.prefix_lens, n), r)
        }
        Ap::IndexMultiPointScan { index, prefix_list } => {
            let n = prefix_list.first().map_or(1, Vec::len);
            (cols_len(&index.columns, &index.prefix_lens, n), None)
        }
        Ap::MultiValuedIndexScan { index, .. } => {
            let kl = match &index.kind {
                Ik::MultiValued { elem_type, .. } => Some(est_dt_key_len(elem_type, Coll::Utf8mb4Bin, false, None).to_string()),
                _ => cols_len(&index.columns, &index.prefix_lens, 1),
            };
            (kl, None)
        }
        Ap::InvertedIndexScan { index, .. } => {
            let kl = index.columns.first().and_then(|c| s.column_index(c)).map(|ci| {
                let col = &s.columns[ci];
                if matches!(col.data_type, Dt::Json) {
                    // Inverted index stores (path_id: 4B + canonical value key).
                    "4".to_owned()
                } else {
                    est_col_key_len(col, index.prefix_lens.first().copied().flatten()).to_string()
                }
            });
            (kl, None)
        }
        Ap::IndexMerge { .. } | Ap::TableScan => (None, None),
    }
}
fn partitions_for_scan(s: &Schema, rel: Option<&str>, flt: Option<&E>) -> Option<String> {
    let spec = s.partition.as_ref()?;
    let scan = crate::planner::LogicalScan::bind(s, rel, flt.filter(|f| !expr_has_subquery(f)));
    let targets = crate::dist_plan::prune_targets_pub(&scan, spec).ok()?;
    let names: Vec<&str> = targets.iter().map(|p| p.name.as_str()).collect();
    Some(names.join(","))
}
fn compute_filtered_pct(
    s: &Schema,
    stats: Option<&TableStats>,
    rel: Option<&str>,
    flt: Option<&E>,
    base_rows: u64,
    examined_rows: u64,
    is_table_scan: bool,
) -> f64 {
    let Some(f) = flt else { return 100.0; };
    let sel = if expr_has_subquery(f) {
        0.5
    } else {
        estimate_filter_selectivity(s, stats, rel, f)
    };
    let raw_pct = if is_table_scan {
        sel * 100.0
    } else {
        ((base_rows.max(1) as f64) * sel / (examined_rows.max(1) as f64)) * 100.0
    };
    (raw_pct.clamp(0.01, 100.0) * 100.0).round() / 100.0
}
fn binding_ref_name(sc: &Scope, idx: usize) -> String {
    if let Some(b) = sc.bindings.iter().find(|b| b.index == idx) {
        let cn = b.col_name.strip_prefix('\0').unwrap_or(&b.col_name);
        match &b.table_alias {
            Some(ta) => format!("{ta}.{cn}"),
            None => cn.to_owned(),
        }
    } else {
        "func".to_owned()
    }
}
fn collect_subqueries_in_expr(e: &E, out: &mut Vec<Query>) {
    let _ = visit_expressions(e, |sub| {
        match sub {
            E::Subquery(sq) | E::Exists { subquery: sq, .. } | E::In { target: InTarget::Subquery(sq), .. } => {
                out.push((**sq).clone());
            }
            _ => {}
        }
        Cf::<()>::Continue(())
    });
}
fn collect_subqueries_in_select(sel: &Select) -> Vec<Query> {
    let mut out = Vec::new();
    for item in &sel.projection {
        if let Some(e) = select_item_expr(item) {
            collect_subqueries_in_expr(e, &mut out);
        }
    }
    if let Some(we) = sel.selection.as_ref() {
        collect_subqueries_in_expr(we, &mut out);
    }
    if let Some(hv) = sel.having.as_ref() {
        collect_subqueries_in_expr(hv, &mut out);
    }
    out
}
fn is_correlated_subquery_heuristic(sq: &Query, outer_aliases: &StrSet) -> bool {
    if outer_aliases.is_empty() {
        return false;
    }
    let mut inner_aliases = StrSet::new();
    fn collect_inner(se: &Se, out: &mut StrSet) {
        match se {
            Se::Select(sel) => {
                for f in factors_recursive(&sel.from) {
                    match f {
                        Tf::Table { name, alias, .. } => {
                            let nm = alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name));
                            out.insert(lc(&nm));
                        }
                        Tf::Derived { alias: Some(a), .. } | Tf::JsonTable { alias: Some(a), .. } => {
                            out.insert(lc(&ident_name(&a.name)));
                        }
                        _ => {}
                    }
                }
            }
            Se::Query(q) => collect_inner(&q.body, out),
            Se::SetOperation { left, right, .. } => {
                collect_inner(left, out);
                collect_inner(right, out);
            }
            _ => {}
        }
    }
    collect_inner(&sq.body, &mut inner_aliases);
    visit_expressions(sq, |sub| {
        if let E::CompoundIdentifier(ids) = sub
            && ids.len() >= 2
        {
            let qual = lc(&ids[ids.len() - 2].value);
            if outer_aliases.contains(&qual) && !inner_aliases.contains(&qual) {
                return Cf::Break(());
            }
        }
        Cf::Continue(())
    })
    .is_break()
}
async fn explain_table_arc_at(ctx: &Ctx<'_>, db: &str, tn: &str, tx: OptTx<'_>) -> Res<Option<ArcSchema>> {
    Ok(ctx
        .catalog
        .get_table_with_partition_at(ctx.tid(), db, tn, tx, ctx.catalog_lsn(tx))
        .await?
        .map(Arc::new))
}
async fn check_explain_virtual_dual(ctx: &Ctx<'_>, tx: OptTx<'_>, ctes: &[String], sel: &Select) -> Res<()> {
    let factors = factors_recursive(&sel.from);
    let mut has_virtual_dual = false;
    for f in &factors {
        let Tf::Table { name, .. } = f else { continue };
        if name.0.len() != 1 { continue; }
        let tn = object_name_last(name);
        if !eq_ci(&tn, "DUAL") { continue; }
        if ctes.iter().any(|c| eq_ci(c, &tn)) { continue; }
        if ctx.view_depth == 0 && crate::session::has_temp_table(ctx.database, &tn) { continue; }
        if explain_table_arc_at(ctx, ctx.database, &tn, tx).await?.is_some() { continue; }
        if ctx.view_at(ctx.database, &tn, tx).await?.is_some() { continue; }
        has_virtual_dual = true;
        break;
    }
    if !has_virtual_dual {
        return Ok(());
    }
    if sel.from.len() > 1 || !sel.from[0].joins.is_empty() || matches!(sel.from[0].relation, Tf::NestedJoin { .. }) {
        return Err(DbError::SyntaxError(
            "You have an error in your SQL syntax; virtual table DUAL cannot be used in a JOIN or multi-table FROM clause".into(),
        ));
    }
    if sel.projection.iter().any(|it| matches!(it, Si::Wildcard(_) | Si::QualifiedWildcard(..))) {
        return Err(DbError::SqlSignal {
            errno: 1096,
            sql_state: "HY000".into(),
            message: "No tables used".into(),
        });
    }
    Ok(())
}
const MAX_EXPLAIN_ROWS: usize = 4096;

struct DeferredSubplan {
    row_idx: usize,
    sub_id: i64,
    sel_type: String,
    query: Query,
    view_db: Option<String>,
}

struct ExplainState {
    plan: Vec<String>,
    pkeys: Vec<String>,
    extra: Vec<String>,
    sel_type: String,
    tbl: String,
    acc_type: String,
    used_key: Option<String>,
    est_rows: u64,
    est_cost: f64,
    used_stats: bool,
    pruned: usize,
    rows: Vec<ExplainRow>,
    total_rows: usize,
    next_id: i64,
    cur_id: i64,
    cte_est_rows: HashMap<String, u64>,
    cte_ids: HashMap<String, i64>,
}
impl Default for ExplainState {
    fn default() -> Self {
        Self {
            plan: Vec::new(),
            pkeys: Vec::new(),
            extra: Vec::new(),
            sel_type: "SIMPLE".into(),
            tbl: String::new(),
            acc_type: "ALL".into(),
            used_key: None,
            est_rows: 0,
            est_cost: 0.0,
            used_stats: false,
            pruned: 0,
            rows: Vec::new(),
            total_rows: 0,
            next_id: 2,
            cur_id: 1,
            cte_est_rows: HashMap::new(),
            cte_ids: HashMap::new(),
        }
    }
}
impl ExplainState {
    fns! {
        fn push_row(&mut self, ctx: &Ctx<'_>, row: ExplainRow) -> Res<()> {
            ensure!(
                self.total_rows < MAX_EXPLAIN_ROWS,
                DbError::QueryLimitExceeded(format!(
                    "EXPLAIN exceeded maximum row limit ({MAX_EXPLAIN_ROWS})"
                ))
            );
            let est_bytes = 256u64
                + row.select_type.len() as u64
                + row.table.as_deref().map_or(0, str::len) as u64
                + row.partitions.as_deref().map_or(0, str::len) as u64
                + row.acc_type.as_deref().map_or(0, str::len) as u64
                + row.possible_keys.as_deref().map_or(0, str::len) as u64
                + row.key.as_deref().map_or(0, str::len) as u64
                + row.key_len.as_deref().map_or(0, str::len) as u64
                + row.ref_str.as_deref().map_or(0, str::len) as u64
                + row.extra.as_deref().map_or(0, str::len) as u64;
            ctx.charge_mem(est_bytes)?;
            self.total_rows += 1;
            self.rows.push(row);
            Ok(())
        }
        fn alloc_id(&mut self) -> i64 {
            let id = self.next_id;
            self.next_id += 1;
            id
        }
        fn set_stats(&mut self, ch: &CboAccessChoice) { (self.est_rows, self.est_cost, self.used_stats) = (ch.est_rows, ch.est_cost, ch.used_stats); }
        #[allow(clippy::too_many_arguments)]
        fn record_ap(
            &mut self,
            ctx: &Ctx<'_>,
            s: &Schema,
            rel: Option<&str>,
            ap: &Ap,
            nd: ColSet<'_>,
            flt: Option<&E>,
            est: (u64, Option<&TableStats>),
        ) -> Res<bool> {
            let (base_rows, stats) = est;
            self.record_ap_with_hints(ctx, s, rel, ap, nd, flt, None, base_rows, stats)
        }
        #[allow(clippy::too_many_arguments)]
        fn record_ap_with_hints(
            &mut self,
            ctx: &Ctx<'_>,
            s: &Schema,
            rel: Option<&str>,
            ap: &Ap,
            nd: ColSet<'_>,
            flt: Option<&E>,
            hints: Option<&crate::planner::IndexHintFilter>,
            base_rows: u64,
            stats: Option<&TableStats>,
        ) -> Res<bool> {
            self.pruned = nd.map_or(0, |ids| {
                s.columns.iter().filter(|c| { matches!(c.data_type, Dt::Json | Dt::Blob | Dt::Text) && !ids.contains(&c.col_id) }).count()
            });
            let mut row_pkeys = Vec::new();
            if !s.has_implicit_rowid && hints.is_none_or(crate::planner::IndexHintFilter::allows_primary) {
                row_pkeys.push("PRIMARY".into());
            }
            row_pkeys.extend(
                s.indexes
                    .iter()
                    .filter(|i| i.state == Is::Ready && i.visible && hints.is_none_or(|h| h.allows_index(&i.name)))
                    .map(|i| i.name.clone()),
            );
            if self.pkeys.is_empty() {
                self.pkeys = row_pkeys.clone();
            }
            let (at, uk, ex) = match ap {
                Ap::PkPointGet { .. } => ("const", Some("PRIMARY".into()), None),
                Ap::PkMultiPointGet { .. } | Ap::PkRangeScan { .. } => ("range", Some("PRIMARY".into()), None),
                Ap::IndexScan { index, eq_prefix, low, high } => {
                    let cov = covering_map(s, index, nd, flt).map(|_| "Using index");
                    let has_rng = !matches!((low, high), (Rb::Unbounded, Rb::Unbounded));
                    let t = if has_rng || eq_prefix.is_empty() { "range" } else if index.is_unique && eq_prefix.len() == index.columns.len() { "const" } else { "ref" };
                    (t, Some(index.name.clone()), cov)
                }
                Ap::IndexMultiPointScan { index, .. } => {
                    let cov = covering_map(s, index, nd, flt).map(|_| "Using index");
                    ("range", Some(index.name.clone()), cov)
                }
                Ap::MultiValuedIndexScan { index, .. } => ("range", Some(index.name.clone()), Some("Using multivalued index")),
                Ap::InvertedIndexScan { index, preds } => (
                    "index_merge",
                    Some(index.name.clone()),
                    Some(if preds.len() > 1 { "Using inverted index; InvertedIndexIntersect" } else { "Using inverted index" }),
                ),
                Ap::IndexMerge { .. } => ("index_merge", None, Some("Using union index merge")),
                Ap::TableScan => ("ALL", None, None),
            };
            (self.acc_type, self.used_key) = (at.into(), uk);
            self.extra.extend(ex.map(String::from));
            self.extra.extend((self.pruned > 0).then(|| format!("Pruned blobs={}", self.pruned)));
            self.plan.push(ap.describe(&s.name, self.pruned));
            let (key_len, ref_str) = est_ap_key_len_and_ref(s, ap);
            let is_table_scan = matches!(ap, Ap::TableScan);
            let examined_rows = if is_table_scan { base_rows.max(1) } else { self.est_rows.max(1) };
            let filtered = compute_filtered_pct(s, stats, rel, flt, base_rows, examined_rows, is_table_scan);
            let partitions = partitions_for_scan(s, rel, flt);
            let mut row_ex = Vec::new();
            if let Some(e) = ex { row_ex.push(e.to_owned()); }
            if flt.is_some() { row_ex.push("Using where".into()); }
            if self.pruned > 0 { row_ex.push(format!("Pruned blobs={}", self.pruned)); }
            self.push_row(ctx, ExplainRow {
                id: Some(self.cur_id),
                select_type: self.sel_type.clone(),
                table: Some(self.tbl.clone()),
                partitions,
                acc_type: Some(self.acc_type.clone()),
                possible_keys: (!row_pkeys.is_empty()).then(|| row_pkeys.join(",")),
                key: self.used_key.clone(),
                key_len,
                ref_str,
                rows: Some(examined_rows as i64),
                filtered: Some(filtered),
                extra: (!row_ex.is_empty()).then(|| row_ex.join("; ")),
            })?;
            Ok(matches!(ap, Ap::TableScan | Ap::PkRangeScan { .. } | Ap::PkPointGet { .. }))
        }
        fn push_both(&mut self, s: String) { self.plan.push(s.clone()); self.extra.push(s); }
        fn step_join(&mut self, ctx: &Ctx<'_>, l: &mut ExpLeft, r: ExpJoin<'_>) -> Res<()> {
            use PhysicalJoinKind as Pjk;
            let (((rs, r_est, r_side, r_name, r_stats), jk, on), l_side) = (r, (&l.1[..], &l.0));
            let (cs, mut sp) = (combine_scopes(&l.0, r_side.1, l.1.len()), (Vec::new(), Vec::new()));
            if let Some(oe) = on { split_join_equi(oe, (l_side, r_side), &cs, &mut sp); }
            let eqs = sp.0;
            let residual_on = sp.1;
            let inlj = matches!(jk, Some(Jk::Inner | Jk::Left)).then(|| choose_inlj_from_eqs(rs, &eqs)).flatten();
            let col_eqs: Vec<_> = eqs.iter().filter_map(|&(li, ri, _)| match (li, ri) {
                (JoinKeySide::Col(a), JoinKeySide::Col(b)) => Some((a, b)), _ => None,
            }).collect();
            let all_cols = !col_eqs.is_empty() && col_eqs.len() == eqs.len();
            let pk_pfx = |s: &Schema, right: bool| {
                !s.has_implicit_rowid && col_eqs.len() <= s.primary_key.len() && col_eqs.iter()
                    .zip(s.pk_col_indices()).all(|(&(a, b), p)| (if right { b } else { a }) == p)
            };
            let l_sorted = l.4 && all_cols && l.3.as_deref().is_some_and(|ls| pk_pfx(ls, false));
            let phys = choose_physical_join(
                !eqs.is_empty(), inlj.is_some() && l.2 <= INLJ_MAX_DRIVING_ROWS as u64,
                inlj.as_ref().is_some_and(JoinIndexPlan::is_unique), matches!(jk, Some(Jk::Inner)), l.2, r_est,
                l_sorted, all_cols && pk_pfx(rs, true), false, (ctx.tenant.quota.max_query_memory_bytes / 128).max(64),
            );
            let join_desc = match (phys, &inlj) {
                (Pjk::Inlj, Some(jp)) => jp.describe(r_name),
                (Pjk::MergeJoin { .. }, _) => format!("MergeJoin({r_name})"),
                (Pjk::HashJoin { .. }, _) => format!("HashJoin({r_name})"),
                _ => format!("NestedLoopJoin({r_name})"),
            };
            self.push_both(join_desc.clone());
            let mut rpkeys = Vec::new();
            if !rs.has_implicit_rowid { rpkeys.push("PRIMARY".into()); }
            rpkeys.extend(rs.indexes.iter().filter(|i| i.state == Is::Ready && i.visible).map(|i| i.name.clone()));

            let pairs_ref = |pairs: &[(usize, usize)]| -> Option<String> {
                (!pairs.is_empty()).then(|| pairs.iter().map(|&(li, _)| binding_ref_name(&l.0, li)).collect::<Vec<_>>().join(","))
            };
            let pairs_key_len = |pairs: &[(usize, usize)], pfx_lens: &[Option<u32>]| -> Option<String> {
                let sum: usize = pairs.iter().enumerate()
                    .filter_map(|(k, &(_, ri))| rs.columns.get(ri).map(|c| est_col_key_len(c, pfx_lens.get(k).copied().flatten())))
                    .sum();
                (sum > 0).then(|| sum.to_string())
            };
            let ref_fanout = |pairs: &[(usize, usize)]| -> u64 {
                if let Some(st) = r_stats
                    && let Some(&(_, ri)) = pairs.first()
                    && let Some(col) = rs.columns.get(ri)
                    && let Some(cst) = st.columns.get(&col.name.to_ascii_lowercase())
                    && cst.ndv > 0
                {
                    ((r_est as f64) / (cst.ndv as f64)).round().max(1.0) as u64
                } else {
                    (r_est / 8).max(1)
                }
            };

            let (jtype, jkey, jkey_len, jref, jrows, jextra) = match (phys, &inlj) {
                (Pjk::Inlj, Some(JoinIndexPlan::PkPoint(pairs))) => (
                    "eq_ref",
                    Some("PRIMARY".into()),
                    pairs_key_len(pairs, &[]),
                    pairs_ref(pairs),
                    1u64,
                    Some(join_desc),
                ),
                (Pjk::Inlj, Some(JoinIndexPlan::PkPrefix(pairs))) => (
                    "ref",
                    Some("PRIMARY".into()),
                    pairs_key_len(pairs, &[]),
                    pairs_ref(pairs),
                    ref_fanout(pairs),
                    Some(join_desc),
                ),
                (Pjk::Inlj, Some(JoinIndexPlan::SecondaryIndex(i, pairs))) => {
                    let is_eq = i.is_unique && pairs.len() == i.columns.len();
                    (
                        if is_eq { "eq_ref" } else { "ref" },
                        Some(i.name.clone()),
                        pairs_key_len(pairs, &i.prefix_lens),
                        pairs_ref(pairs),
                        if is_eq { 1 } else { ref_fanout(pairs) },
                        Some(join_desc),
                    )
                }
                (Pjk::HashJoin { .. }, _) => (
                    "ALL",
                    None,
                    None,
                    None,
                    r_est.max(1),
                    Some(format!("Using join buffer (hash join); {join_desc}")),
                ),
                _ => ("ALL", None, None, None, r_est.max(1), Some(join_desc)),
            };
            let jfiltered = if !residual_on.is_empty() {
                let res_e = residual_on.into_iter().cloned().reduce(and_expr).unwrap();
                let sel = estimate_filter_selectivity(rs, r_stats, Some(r_name), &res_e);
                ((sel * 100.0).clamp(0.01, 100.0) * 100.0).round() / 100.0
            } else {
                100.0
            };
            let jparts = partitions_for_scan(rs, Some(r_name), None);
            self.push_row(ctx, ExplainRow {
                id: Some(self.cur_id),
                select_type: self.sel_type.clone(),
                table: Some(r_name.to_owned()),
                partitions: jparts,
                acc_type: Some(jtype.into()),
                possible_keys: (!rpkeys.is_empty()).then(|| rpkeys.join(",")),
                key: jkey,
                key_len: jkey_len,
                ref_str: jref,
                rows: Some(jrows as i64),
                filtered: Some(jfiltered),
                extra: jextra,
            })?;
            l.0 = cs; l.1.extend_from_slice(r_side.0); (l.2, l.3, l.4) = (l.2.min(r_est).max(1), None, false);
            Ok(())
        }
    }
    fn plan_query_block<'a>(
        &'a mut self,
        ctx: Ctx<'a>,
        tx: OptTx<'a>,
        q: &'a Query,
        block_id: i64,
        sel_type: &'a str,
        outer_ctes: &'a [String],
    ) -> BoxFut<'a, Res<Flags4>> {
        Box::pin(async move {
            ctx.check_timeout()?;
            ctx.check_query_depth()?;
            let prev_id = self.cur_id;
            let prev_sel_type = std::mem::replace(&mut self.sel_type, sel_type.to_owned());
            self.cur_id = block_id;

            let mut local_ctes = outer_ctes.to_vec();
            let mut pending_cte_explains: Vec<(i64, String, &Query)> = Vec::new();
            if let Some(w) = &q.with {
                if self.sel_type == "SIMPLE" {
                    self.sel_type = "PRIMARY".into();
                }
                for cte in &w.cte_tables {
                    let cn = ident_name(&cte.alias.name);
                    let cid = self.alloc_id();
                    self.cte_ids.insert(lc(&cn), cid);
                    local_ctes.push(cn.clone());
                    pending_cte_explains.push((cid, cn, &cte.query));
                }
                let names: Vec<String> = w.cte_tables.iter().map(|c| ident_name(&c.alias.name)).collect();
                self.plan.push(format!("WithCTE({})", names.join(", ")));
            }

            // Pre-explain CTEs into a temporary buffer so we know their real estimated row counts
            // when the outer query references them, then append the CTE rows in sequential id order.
            let mut deferred_cte_rows: Vec<ExplainRow> = Vec::new();
            for (cid, cn, cq) in pending_cte_explains {
                ctx.check_timeout()?;
                let saved_rows = std::mem::take(&mut self.rows);
                let saved_est = self.est_rows;
                let _ = self.plan_query_block(ctx.deeper(), tx, cq, cid, "DERIVED", &local_ctes).await?;
                let cte_est = self.est_rows.max(1);
                self.cte_est_rows.insert(lc(&cn), cte_est);
                deferred_cte_rows.append(&mut self.rows);
                self.rows = saved_rows;
                self.est_rows = saved_est;
            }

            let flags = match &*q.body {
                Se::Select(sel) => self.plan_select(&ctx, tx, (q, sel, &local_ctes)).await?,
                Se::Query(inner) => {
                    let inner_st = self.sel_type.clone();
                    self.plan_query_block(ctx.deeper(), tx, inner, block_id, &inner_st, &local_ctes).await?
                }
                Se::SetOperation { op, set_quantifier, .. } => {
                    let mut branches: Vec<(bool, &Se)> = Vec::new();
                    fn collect_branches<'b>(body: &'b Se, op_target: SetOperator, out: &mut Vec<(bool, &'b Se)>) {
                        match body {
                            Se::SetOperation { op, set_quantifier, left, right } if *op == op_target => {
                                let all = matches!(set_quantifier, SetQuantifier::All);
                                collect_branches(left, op_target, out);
                                let n = out.len();
                                collect_branches(right, op_target, out);
                                if let Some(first_r) = out.get_mut(n) {
                                    first_r.0 &= all;
                                }
                            }
                            Se::Query(iq) if iq.with.is_none() && iq.order_by.is_none() && iq.limit_clause.is_none()
                                && matches!(&*iq.body, Se::SetOperation { op, .. } if *op == op_target) =>
                            {
                                collect_branches(&iq.body, op_target, out);
                            }
                            other => out.push((true, other)),
                        }
                    }
                    collect_branches(&q.body, *op, &mut branches);
                    let op_name = match op {
                        SetOperator::Union => "UNION",
                        SetOperator::Intersect => "INTERSECT",
                        SetOperator::Except | SetOperator::Minus => "EXCEPT",
                    };
                    let first_st = if self.sel_type == "SIMPLE" { "PRIMARY".to_owned() } else { self.sel_type.clone() };
                    let mut branch_ids: Vec<i64> = Vec::with_capacity(branches.len());
                    let mut total_rows = 0u64;
                    let mut out_flags = (false, false, q.order_by.is_some(), q.limit_clause.is_some());
                    for (bi, (_, bse)) in branches.into_iter().enumerate() {
                        let (bid, bst) = if bi == 0 {
                            (block_id, first_st.as_str())
                        } else {
                            (self.alloc_id(), op_name)
                        };
                        branch_ids.push(bid);
                        let synth_q;
                        let target_q: &Query = match bse {
                            Se::Query(iq) => iq,
                            other => {
                                synth_q = Query {
                                    with: None,
                                    body: Box::new(other.clone()),
                                    order_by: None,
                                    limit_clause: None,
                                    fetch: None,
                                    locks: Vec::new(),
                                    for_clause: None,
                                    settings: None,
                                    format_clause: None,
                                    pipe_operators: Vec::new(),
                                };
                                &synth_q
                            }
                        };
                        let bf = self.plan_query_block(ctx.deeper(), tx, target_q, bid, bst, &local_ctes).await?;
                        out_flags.0 |= bf.0;
                        out_flags.1 |= bf.1;
                        total_rows = total_rows.saturating_add(self.est_rows.max(1));
                    }
                    let need_tmp = !matches!(set_quantifier, SetQuantifier::All) || *op != SetOperator::Union;
                    let id_list = branch_ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
                    self.plan.push(format!("SetOperation({op:?})"));
                    if need_tmp {
                        self.push_row(&ctx, ExplainRow {
                            id: None,
                            select_type: format!("{op_name} RESULT"),
                            table: Some(format!("<{}{id_list}>", op_name.to_ascii_lowercase())),
                            partitions: None,
                            acc_type: Some("ALL".into()),
                            possible_keys: None,
                            key: None,
                            key_len: None,
                            ref_str: None,
                            rows: None,
                            filtered: None,
                            extra: Some("Using temporary".into()),
                        })?;
                    }
                    self.est_rows = total_rows.max(1);
                    out_flags
                }
                _ => {
                    self.plan.push("Query".into());
                    (false, false, false, false)
                }
            };

            self.rows.extend(deferred_cte_rows);
            self.cur_id = prev_id;
            self.sel_type = prev_sel_type;
            Ok(flags)
        })
    }
    afns! {
        async fn plan_select(&mut self, ctx: &Ctx<'_>, tx: OptTx<'_>, qs: ExpSel<'_>) -> Res<Flags4> {
            let (q, sel, ctes) = qs;
            check_explain_virtual_dual(ctx, tx, ctes, sel).await?;
            let has_win = projection_has_window(&sel.projection);
            let has_agg = !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty()) || has_aggregate_in_projection(&sel.projection);
            let (mut has_sort, has_lim) = (q.order_by.is_some(), q.limit_clause.is_some());

            let subqueries = collect_subqueries_in_select(sel);
            let has_derived = from_factors(&sel.from).any(|f| matches!(f, Tf::Derived { .. }));
            if self.sel_type == "SIMPLE" && (!subqueries.is_empty() || has_derived) {
                self.sel_type = "PRIMARY".into();
            }
            let outer_aliases = collect_select_aliases(sel);
            let block_row_start = self.rows.len();
            let mut deferred_subplans: Vec<DeferredSubplan> = Vec::new();

            if let Some(first) = sel.from.first() && let Tf::JsonTable { alias, .. } = &first.relation {
                let tn = alias.as_ref().map_or_else(|| "json_table".into(), |a| ident_name(&a.name));
                self.tbl = tn.clone();
                self.acc_type = "ALL".into();
                self.plan.push(format!("JsonTable({tn})"));
                self.push_row(ctx, ExplainRow {
                    id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(tn), partitions: None,
                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: None, filtered: Some(100.0), extra: Some("Table function: json_table".into()),
                })?;
            } else if let Some(first) = sel.from.first() && let Tf::Derived { subquery, alias, .. } = &first.relation {
                let sub_id = self.alloc_id();
                let dname = alias.as_ref().map_or_else(|| format!("<derived{sub_id}>"), |a| ident_name(&a.name));
                self.tbl = dname.clone();
                self.acc_type = "ALL".into();
                self.plan.push(format!("DerivedScan({dname})"));
                let row_idx = self.rows.len();
                self.push_row(ctx, ExplainRow {
                    id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(dname), partitions: None,
                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: None, filtered: Some(100.0), extra: sel.selection.as_ref().map(|_| "Using where".into()),
                })?;
                deferred_subplans.push(DeferredSubplan {
                    row_idx,
                    sub_id,
                    sel_type: "DERIVED".into(),
                    query: (**subquery).clone(),
                    view_db: None,
                });
            } else if let Some((first, (first_db, tname, talias))) = sel.from.first().and_then(|f| {
                db_table_alias(ctx.database, &f.relation).ok().map(|x| (f, x))
            }) {
                let unqual = matches!(&first.relation, Tf::Table { name, .. } if name.0.len() == 1);
                let first_dirs: &[sqlparser::ast::TableIndexDirective] = match &first.relation {
                    Tf::Table { index_directives, .. } => index_directives.as_slice(),
                    _ => &[],
                };
                self.tbl = talias.clone().unwrap_or_else(|| tname.clone());
                if let Tf::Table { name: obj_n, .. } = &first.relation && let Some(ist) = is_info_schema_name(ctx, obj_n) {
                    self.acc_type = "SYSTEM".into();
                    self.plan.push(format!("InformationSchemaScan({ist})"));
                    let is_est = ctx.catalog.list_databases(ctx.tid(), tx).await.ok().map(|dbs| dbs.len().max(1) as i64);
                    self.push_row(ctx, ExplainRow {
                        id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(self.tbl.clone()), partitions: None,
                        acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                        rows: is_est, filtered: Some(100.0), extra: Some("Open_full_table; Scanned all databases".into()),
                    })?;
                } else {
                    let single = sel.from.len() == 1 && first.joins.is_empty();
                    let (star, brefs, orefs) = refine_select_ref_exprs(sel, collect_select_ref_exprs(sel, q.order_by.as_ref()));
                    let refs: Vec<&E> = brefs.into_iter().chain(orefs.iter()).collect();
                    let ual = if !single { collect_unique_table_aliases_from(&sel.from) } else { Default::default() };
                    let cte_set: StrSet = ctes.iter().map(|c| lc(c)).collect();
                    let mut pend = Vec::new();
                    let cbo_opt = if !single && push_joins(&mut pend, &first.joins).is_ok() {
                        plan_cbo_joins(ctx, tx, (&first.relation, &pend, sel.selection.as_ref(), &ual, &cte_set))
                            .await
                            .ok()
                            .flatten()
                    } else { None };
                    let unnest_scope = if let Some(cbo) = cbo_opt {
                        let drv = &cbo.nodes[cbo.driving_idx];
                        self.tbl = drv.table_name.clone();
                        let (nd, flt) = (collect_referenced_col_ids(&drv.schema, &refs, star), drv.pushed_filter.as_ref());
                        let (drv_stats, drv_base) = table_stats_and_rows(ctx, &drv.schema).await;
                        let ch = cbo_ap(ctx, &drv.schema, (None, flt, nd.as_ref())).await;
                        self.set_stats(&ch);
                        let pk_ord = self.record_ap(ctx, &drv.schema, None, &ch.path, nd.as_ref(), flt, (drv_base, drv_stats.as_deref()))?;
                        self.extra.push("CBO join reorder".into());
                        if let Some(last) = self.rows.last_mut() {
                            let ex = last.extra.get_or_insert_with(String::new);
                            if !ex.is_empty() { ex.push_str("; "); }
                            ex.push_str("CBO join reorder");
                        }
                        let mut exp_l: ExpLeft = (drv.scope.clone(), drv.types.clone(), drv.est_rows, Some(drv.schema.clone()), pk_ord);
                        for step in &cbo.steps {
                            let rn = &cbo.nodes[step.0];
                            let (r_stats, _) = table_stats_and_rows(ctx, &rn.schema).await;
                            let ri = (&*rn.schema, rn.est_rows, (&rn.types[..], &rn.scope), rn.table_name.as_str(), r_stats.as_deref());
                            self.step_join(ctx, &mut exp_l, (ri, Some(Jk::Inner), step.1.as_ref()))?;
                        }
                        None
                    } else {
                        let mut exp_state: Option<ExpLeft> = None;
                        if unqual && ctes.iter().any(|c| eq_ci(c, &tname)) {
                            let cte_rows = self.cte_est_rows.get(&lc(&tname)).copied();
                            self.acc_type = "ALL".into();
                            self.est_rows = cte_rows.unwrap_or(1);
                            self.plan.push(format!("CteScan({tname})"));
                            self.push_row(ctx, ExplainRow {
                                id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(self.tbl.clone()), partitions: None,
                                acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                rows: cte_rows.map(|r| r as i64), filtered: Some(100.0), extra: None,
                            })?;
                        } else if ctx.view_depth == 0 && let Some(len) = crate::session::temp_table_size(&first_db, &tname) {
                            self.acc_type = "ALL".into();
                            self.est_rows = len.max(1) as u64;
                            self.plan.push(format!("TempTableScan({tname})"));
                            self.push_row(ctx, ExplainRow {
                                id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(self.tbl.clone()), partitions: None,
                                acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                rows: Some(self.est_rows as i64), filtered: Some(100.0), extra: Some("Using temporary".into()),
                            })?;
                        } else if let Some(s) = explain_table_arc_at(ctx, &first_db, &tname, tx).await? {
                            let hints = crate::planner::parse_and_validate_index_hints(&s, first_dirs)?;
                            let t_sc = table_scope(&s, talias.as_deref());
                            let nd = collect_referenced_col_ids(&s, &refs, star);
                            let (eff_rel, flt) = (talias.as_deref().unwrap_or(&s.name), sel.selection.as_ref());
                            let (t_stats, base_rows) = table_stats_and_rows(ctx, &s).await;
                            let ch = cbo_ap_with_hints(ctx, &s, (Some(eff_rel), flt, nd.as_ref()), hints.as_ref()).await;
                            self.set_stats(&ch);
                            let can_ord = single && !(has_agg || has_win) && sel.having.is_none() && sel.distinct.is_none();
                            let (ap, rev, osat) = if can_ord {
                                let sh = collect_shadowing_aliases(&sel.projection, &t_sc);
                                ordered_ap_with_hints(&s, &t_sc, ch.path, (order_by_exprs(q.order_by.as_ref()), &sh, has_lim), hints.as_ref())
                            } else { (ch.path, false, false) };
                            has_sort &= !osat;
                            self.extra.extend(rev.then(|| "Backward index scan".into()));
                            let pk_ord = self.record_ap_with_hints(
                                ctx, &s, Some(eff_rel), &ap, nd.as_ref(), flt, hints.as_ref(), base_rows, t_stats.as_deref(),
                            )?;
                            if rev && let Some(last) = self.rows.last_mut() {
                                let ex = last.extra.get_or_insert_with(String::new);
                                if !ex.is_empty() { ex.push_str("; "); }
                                ex.push_str("Backward index scan");
                            }
                            exp_state = Some((t_sc, table_col_types(&s), self.est_rows, Some(s), pk_ord));
                        } else if let Some(view) = ctx.view_at(&first_db, &tname, tx).await? {
                            ctx.check_timeout()?;
                            ensure!(
                                ctx.view_depth < MAX_VIEW_DEPTH,
                                sem_err!("view recursion depth limit ({MAX_VIEW_DEPTH}) exceeded on '{tname}'")
                            );
                            ctx.check_query_depth()?;
                            let vq = parse_view_query_cached(&tname, &view.query_sql)?;
                            let mut vctx = ctx.with_db(&first_db);
                            vctx.view_depth += 1;
                            vctx.query_depth += 1;
                            check_exp_q(&vctx, &vq, &HashSet::new())?;
                            if self.sel_type == "SIMPLE" {
                                self.sel_type = "PRIMARY".into();
                            }
                            self.acc_type = "ALL".into();
                            self.plan.push(format!("ViewScan({tname})"));
                            let row_idx = self.rows.len();
                            self.push_row(ctx, ExplainRow {
                                id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(self.tbl.clone()), partitions: None,
                                acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                rows: None, filtered: Some(100.0), extra: Some(format!("ViewScan({tname})")),
                            })?;
                            let sub_id = self.alloc_id();
                            deferred_subplans.push(DeferredSubplan {
                                row_idx,
                                sub_id,
                                sel_type: "DERIVED".into(),
                                query: (*vq).clone(),
                                view_db: Some(first_db.into_owned()),
                            });
                        } else if unqual && eq_ci(&tname, "DUAL") {
                            self.acc_type = "CONST".into();
                            self.plan.push("ConstantProjection".into());
                            self.push_row(ctx, ExplainRow {
                                id: Some(self.cur_id), select_type: self.sel_type.clone(), table: None, partitions: None,
                                acc_type: None, possible_keys: None, key: None, key_len: None, ref_str: None,
                                rows: None, filtered: None, extra: Some("No tables used".into()),
                            })?;
                        } else {
                            return Err(DbError::TableNotFound(tname));
                        }
                        for j in &first.joins {
                            if let Tf::JsonTable { alias, .. } = &j.relation {
                                let jt = alias.as_ref().map_or_else(|| "json_table".into(), |a| ident_name(&a.name));
                                self.push_both(format!("JsonTable({jt})"));
                                self.push_row(ctx, ExplainRow {
                                    id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(jt), partitions: None,
                                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                    rows: None, filtered: Some(100.0), extra: Some("Table function: json_table".into()),
                                })?;
                                exp_state = None;
                                continue;
                            }
                            if let Tf::Derived { subquery, alias, .. } = &j.relation {
                                let sub_id = self.alloc_id();
                                let dn = alias.as_ref().map_or_else(|| format!("<derived{sub_id}>"), |a| ident_name(&a.name));
                                self.push_both(format!("HashJoin({dn})"));
                                let row_idx = self.rows.len();
                                self.push_row(ctx, ExplainRow {
                                    id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(dn), partitions: None,
                                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                    rows: None, filtered: Some(100.0), extra: Some("Using join buffer (hash join)".into()),
                                })?;
                                deferred_subplans.push(DeferredSubplan {
                                    row_idx,
                                    sub_id,
                                    sel_type: "DERIVED".into(),
                                    query: (**subquery).clone(),
                                    view_db: None,
                                });
                                exp_state = None;
                                continue;
                            }
                            if let Ok((jdb, jt, jal)) = db_table_alias(ctx.database, &j.relation) {
                                let (jk, jon) = join_kind_and_on(&j.join_operator);
                                if !(ctx.view_depth == 0 && crate::session::has_temp_table(&jdb, &jt))
                                    && let Some(rs) = explain_table_arc_at(ctx, &jdb, &jt, tx).await?
                                    && let Some(l) = exp_state.as_mut()
                                {
                                    let (r_stats, _) = table_stats_and_rows(ctx, &rs).await;
                                    let r_est = estimate_filtered_rows_cbo(ctx, &rs, None).await;
                                    let (r_sc, r_t) = (table_scope(&rs, jal.as_deref()), table_col_types(&rs));
                                    self.step_join(ctx, l, ((&rs, r_est, (&r_t, &r_sc), jal.as_deref().unwrap_or(&jt), r_stats.as_deref()), jk, jon))?;
                                } else {
                                    exp_state = None;
                                    let jrows_est = if ctx.view_depth == 0 && let Some(len) = crate::session::temp_table_size(&jdb, &jt) {
                                        Some(len.max(1) as i64)
                                    } else if let Some(&cr) = self.cte_est_rows.get(&lc(&jt)) {
                                        Some(cr.max(1) as i64)
                                    } else if let Ok(Some(rs)) = explain_table_arc_at(ctx, &jdb, &jt, tx).await {
                                        Some(table_stats_and_rows(ctx, &rs).await.1.max(1) as i64)
                                    } else {
                                        None
                                    };
                                    self.push_both(format!("HashJoin({jt})"));
                                    self.push_row(ctx, ExplainRow {
                                        id: Some(self.cur_id), select_type: self.sel_type.clone(), table: Some(jal.unwrap_or(jt)), partitions: None,
                                        acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                        rows: jrows_est, filtered: Some(100.0), extra: Some("Using join buffer (hash join)".into()),
                                    })?;
                                }
                            }
                        }
                        exp_state.map(|(sc, _, _, _, _)| sc)
                    };
                    if let (Some(we), Some(ref fsc)) = (sel.selection.as_ref(), unnest_scope) && expr_has_subquery(we) {
                        let (empty, mut wconj) = (CteMap::new(), Vec::new());
                        collect_top_and_conjuncts(we, &mut wconj);
                        for c in wconj {
                            if let Some(sp) = QEnv(ctx, tx, &empty).plan_where_unnest(c, fsc).await {
                                self.push_both(sp.describe().to_string());
                            }
                        }
                    }
                }
            } else {
                self.acc_type = "CONST".into();
                self.plan.push("ConstantProjection".into());
                self.push_row(ctx, ExplainRow {
                    id: Some(self.cur_id), select_type: self.sel_type.clone(), table: None, partitions: None,
                    acc_type: None, possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: None, filtered: None, extra: Some("No tables used".into()),
                })?;
            }

            self.extra.extend(self.used_stats.then(|| format!("Using table stats (est_rows={})", self.est_rows)));
            for (on, p, e) in [
                (sel.selection.is_some(), "Filter", Some("Using where")), (has_agg, "HashAggregate", Some("Using temporary")),
                (has_win, "Window", Some("Using window")), (has_sort, "Sort", Some("Using filesort")), (has_lim, "Limit", None),
            ] { if on { self.plan.push(p.into()); self.extra.extend(e.map(String::from)); } }
            if let Some(first_row) = self.rows.get_mut(block_row_start) {
                let mut ex_parts: Vec<String> = first_row.extra.take()
                    .map(|s| s.split("; ").filter(|p| !p.is_empty()).map(String::from).collect())
                    .unwrap_or_default();
                for (on, tag) in [
                    (has_agg, "Using temporary"),
                    (has_win, "Using window"),
                    (has_sort, "Using filesort"),
                ] {
                    if on && !ex_parts.iter().any(|x| x == tag) {
                        ex_parts.push(tag.into());
                    }
                }
                if !ex_parts.is_empty() {
                    first_row.extra = Some(ex_parts.join("; "));
                }
            }

            // Explain derived tables / views and backfill their outer row's `rows` estimate.
            for sub in deferred_subplans {
                ctx.check_timeout()?;
                let saved_est = self.est_rows;
                if let Some(vdb) = sub.view_db {
                    let mut vctx = ctx.with_db(&vdb);
                    vctx.view_depth += 1;
                    vctx.query_depth += 1;
                    let _ = self.plan_query_block(vctx, tx, &sub.query, sub.sub_id, &sub.sel_type, &[]).await?;
                } else {
                    let _ = self.plan_query_block(ctx.deeper(), tx, &sub.query, sub.sub_id, &sub.sel_type, ctes).await?;
                }
                let sub_est = self.est_rows.max(1);
                if let Some(r) = self.rows.get_mut(sub.row_idx) {
                    r.rows = Some(sub_est as i64);
                }
                self.est_rows = saved_est.max(sub_est);
            }

            // Explain WHERE / SELECT / HAVING subqueries with sequential `id`s and standard MySQL select_type.
            for sq in subqueries {
                ctx.check_timeout()?;
                let sub_id = self.alloc_id();
                let sq_st = if is_correlated_subquery_heuristic(&sq, &outer_aliases) {
                    "DEPENDENT SUBQUERY"
                } else {
                    "SUBQUERY"
                };
                let saved_est = self.est_rows;
                let _ = self.plan_query_block(ctx.deeper(), tx, &sq, sub_id, sq_st, ctes).await?;
                self.est_rows = saved_est;
            }

            Ok((has_win, has_agg, has_sort, has_lim))
        }
        async fn plan_dml_table(
            &mut self, ctx: &Ctx<'_>, tx: OptTx<'_>, target: (&str, &str, &str, Option<&str>),
            selection: Option<&E>, has_sort: bool, dirs: &[sqlparser::ast::TableIndexDirective],
        ) -> Res<()> {
            let (sel_type, db, tname, alias) = target;
            self.sel_type = sel_type.into();
            self.tbl = alias.unwrap_or(tname).to_owned();
            if let Some(s) = explain_table_arc_at(ctx, db, tname, tx).await? {
                let hints = crate::planner::parse_and_validate_index_hints(&s, dirs)?;
                let eff_rel = alias.unwrap_or(&s.name);
                let (t_stats, base_rows) = table_stats_and_rows(ctx, &s).await;
                let ch = cbo_ap_with_hints(ctx, &s, (Some(eff_rel), selection, None), hints.as_ref()).await;
                self.set_stats(&ch);
                let _ = self.record_ap_with_hints(ctx, &s, Some(eff_rel), &ch.path, None, selection, hints.as_ref(), base_rows, t_stats.as_deref())?;
                if has_sort {
                    self.plan.push("Sort".into());
                    self.extra.push("Using filesort".into());
                    if let Some(r) = self.rows.last_mut() {
                        let ex = r.extra.get_or_insert_with(String::new);
                        if !ex.is_empty() { ex.push_str("; "); }
                        ex.push_str("Using filesort");
                    }
                }
            } else if let Some(len) = crate::session::temp_table_size(db, tname) {
                self.acc_type = "ALL".into();
                self.est_rows = len.max(1) as u64;
                self.plan.push(format!("{sel_type}({tname})"));
                self.push_row(ctx, ExplainRow {
                    id: Some(self.cur_id), select_type: sel_type.into(), table: Some(self.tbl.clone()), partitions: None,
                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: Some(self.est_rows as i64), filtered: Some(100.0),
                    extra: selection.map(|_| "Using where".into()),
                })?;
            } else {
                return Err(DbError::TableNotFound(tname.into()));
            }
            Ok(())
        }
    }
}
fns! {
    pub(super) fn from_factors(from: &[Twj]) -> impl Iterator<Item = &Tf> {
        from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)))
    }
    pub(super) fn is_info_schema_name(ctx: &Ctx<'_>, obj: &ObjectName) -> Option<String> {
        let n = obj.0.len(); let hit = (n >= 2 && eq_ci(obj.0[n - 2].to_string().trim_matches('`'), "information_schema"))
            || (n == 1 && eq_ci(ctx.database, "information_schema"));
        hit.then(|| object_name_last(obj))
    }
}
afns! {
    pub(super) async fn table_stats_and_rows(ctx: &Ctx<'_>, s: &Schema) -> (Option<Arc<TableStats>>, u64) {
        let stats = ctx.catalog.get_table_stats(ctx.tid(), s.db_id, s.table_id).await.ok().flatten(); let rows = stats.as_ref().map_or_else(|| {
                let p = ctx.row_pfx(s.table_id); ctx.scoped.approx_range_entries(&p, &pend(&p))
            }, |st| st.row_count,
        ); (stats, rows.max(1))
    }
    pub(super) async fn cbo_ap(ctx: &Ctx<'_>, s: &Schema, inp: ApIn<'_>) -> CboAccessChoice {
        cbo_ap_with_hints(ctx, s, inp, None).await
    }
    pub(super) async fn cbo_ap_with_hints(
        ctx: &Ctx<'_>, s: &Schema, (rel, flt, nd): ApIn<'_>, hints: Option<&crate::planner::IndexHintFilter>,
    ) -> CboAccessChoice {
        let ((stats, base), ew) = (table_stats_and_rows(ctx, s).await, flt.filter(|f| !expr_has_subquery(f)));
        choose_access_path_cbo_with_hints(s, rel, ew, stats.as_deref(), base, |i| { covering_map(s, i, nd, ew).is_some() }, hints)
    }
}
fns! {
    fn check_exp_expr(ctx: &Ctx<'_>, e: &E, ctes: &StrSet) -> Res<()> {
        if let Cf::Break(er) = visit_expressions(e, |sub| match sub {
            E::Subquery(sq) | E::Exists { subquery: sq, .. } | E::In {
                target: InTarget::Subquery(sq), ..
            } => check_exp_q(ctx, sq, ctes).map_or_else(Cf::Break, Cf::Continue),
            _ => Cf::Continue(()),
        }) {
            return Err(er);
        }
        Ok(())
    }
    fn check_exp_twj(ctx: &Ctx<'_>, twj: &Twj, ctes: &StrSet) -> Res<()> {
        check_exp_tf(ctx, &twj.relation, ctes)?;
        for j in &twj.joins {
            check_exp_tf(ctx, &j.relation, ctes)?;
            if let (_, Some(on_e)) = join_kind_and_on(&j.join_operator) {
                check_exp_expr(ctx, on_e, ctes)?;
            }
        }
        Ok(())
    }
    fn check_exp_tf(ctx: &Ctx<'_>, f: &Tf, ctes: &StrSet) -> Res<()> {
        ctx.check_timeout()?;
        match f {
            Tf::Table { name, .. } if is_info_schema_name(ctx, name).is_none() => {
                let (db, tn) = resolve_db_and_table(ctx.database, name)?;
                check_not_internal_gidx(&tn)?;
                if !(name.0.len() == 1 && (ctes.contains(&lc(&tn)) || eq_ci(&tn, "DUAL"))) {
                    ctx.priv_check(&db, Some(&tn), P::Select)?;
                }
                Ok(())
            }
            Tf::Derived { subquery, .. } => check_exp_q(ctx, subquery, ctes),
            Tf::NestedJoin { table_with_joins, .. } => check_exp_twj(ctx, table_with_joins, ctes),
            Tf::JsonTable { json_expr, .. } => check_exp_expr(ctx, json_expr, ctes),
            _ => Ok(()),
        }
    }
    pub(super) fn check_exp_se(ctx: &Ctx<'_>, body: &Se, ctes: &StrSet) -> Res<()> {
        ctx.check_timeout()?;
        match body {
            Se::Select(sel) => {
                for twj in &sel.from {
                    check_exp_twj(ctx, twj, ctes)?;
                }
                for e in collect_select_ref_exprs(sel, None).1 {
                    check_exp_expr(ctx, e, ctes)?;
                }
                Ok(())
            }
            Se::Query(q) => check_exp_q(ctx, q, ctes),
            Se::SetOperation { left, right, .. } => { check_exp_se(ctx, left, ctes)?; check_exp_se(ctx, right, ctes) }
            _ => Ok(()),
        }
    }
    pub(super) fn check_exp_q(ctx: &Ctx<'_>, q: &Query, outer: &StrSet) -> Res<()> {
        ctx.check_timeout()?;
        ctx.check_query_depth()?;
        let sub_ctx = ctx.deeper();
        let mut local = outer.clone(); if let Some(w) = &q.with {
            for cte in &w.cte_tables {
                let cn = lc(&ident_name(&cte.alias.name)); if w.recursive { local.insert(cn.clone()); }
                check_exp_q(&sub_ctx, &cte.query, &local)?; local.insert(cn);
            }
        }
        check_exp_se(&sub_ctx, &q.body, &local)
    }
}
afns! {
    pub(super) async fn execute_explain(ctx: &Ctx<'_>, tx: OptMutTx<'_>, fmt: ExplainFmt, stmt: Stmt) -> Res<Out> {
        let mut st = ExplainState::default();
        let (mut cte_names, mut flags) = (Vec::new(), (false, false, false, false));
        match &stmt {
            Stmt::Query(q) => {
                check_exp_q(ctx, q, &HashSet::new())?;
                if let Some(w) = &q.with {
                    cte_names = w.cte_tables.iter().map(|c| ident_name(&c.alias.name)).collect();
                }
                flags = st.plan_query_block(*ctx, tx.as_deref(), q, 1, "SIMPLE", &[]).await?;
            }
            Stmt::Insert(ins) => {
                if let TableObject::TableName(tn_obj) = &ins.table {
                    let (db, tn) = resolve_db_and_table(ctx.database, tn_obj)?;
                    ctx.priv_check(&db, Some(&tn), P::Insert)?;
                    let tgt_parts = explain_table_arc_at(ctx, &db, &tn, tx.as_deref())
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| partitions_for_scan(&s, None, None));
                    let row_est = ins.source.as_ref().map_or(1u64, |src| match &*src.body {
                        Se::Values(v) => v.rows.len().max(1) as u64,
                        _ => 1,
                    });
                    st.sel_type = "INSERT".into();
                    st.tbl = tn.clone();
                    st.acc_type = "ALL".into();
                    st.est_rows = row_est;
                    st.plan.push(format!("Insert({tn})"));
                    let ins_row_idx = st.rows.len();
                    st.push_row(ctx, ExplainRow {
                        id: Some(1), select_type: "INSERT".into(), table: Some(tn), partitions: tgt_parts,
                        acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                        rows: Some(row_est as i64), filtered: Some(100.0), extra: None,
                    })?;
                    if let Some(src) = &ins.source && !matches!(&*src.body, Se::Values(_)) {
                        check_exp_q(ctx, src, &HashSet::new())?;
                        let src_id = st.alloc_id();
                        let _ = st.plan_query_block(ctx.deeper(), tx.as_deref(), src, src_id, "SIMPLE", &[]).await?;
                        let src_est = st.est_rows.max(1);
                        if let Some(ir) = st.rows.get_mut(ins_row_idx) {
                            ir.rows = Some(src_est as i64);
                        }
                    }
                } else {
                    st.plan.push("Insert".into());
                }
            }
            Stmt::Update(u) => {
                let (db, tn, al) = db_table_alias(ctx.database, &u.table.relation)?;
                ctx.priv_check(&db, Some(&tn), P::Update)?;
                let dirs: &[sqlparser::ast::TableIndexDirective] = match &u.table.relation {
                    Tf::Table { index_directives, .. } => index_directives.as_slice(),
                    _ => &[],
                };
                st.plan_dml_table(ctx, tx.as_deref(), ("UPDATE", &db, &tn, al.as_deref()), u.selection.as_ref(), !u.order_by.is_empty(), dirs).await?;
            }
            Stmt::Delete(d) => {
                let tables = match &d.from { FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t };
                if let Some(first) = tables.first() {
                    let (db, tn, al) = db_table_alias(ctx.database, &first.relation)?;
                    ctx.priv_check(&db, Some(&tn), P::Delete)?;
                    let dirs: &[sqlparser::ast::TableIndexDirective] = match &first.relation {
                        Tf::Table { index_directives, .. } => index_directives.as_slice(),
                        _ => &[],
                    };
                    st.plan_dml_table(ctx, tx.as_deref(), ("DELETE", &db, &tn, al.as_deref()), d.selection.as_ref(), !d.order_by.is_empty(), dirs).await?;
                } else {
                    st.plan.push("Delete".into());
                }
            }
            other => st.plan.push(format!("DirectExecution({other})")),
        }
        let ((has_win, has_agg, has_sort, has_lim), plan_str, extra_str) = (flags, st.plan.join(" -> "), st.extra.join("; "));
        let cost = (st.est_cost * 100.0).round() / 100.0;
        match fmt {
            ExplainFmt::Json => {
                let j = serde_json::json!({
                    "query_block": {
                        "select_type": st.sel_type, "table": st.tbl, "access_type": st.acc_type,
                        "possible_keys": st.pkeys, "key": st.used_key, "rows": st.est_rows,
                        "cost": cost, "used_stats": st.used_stats,
                        "plan": plan_str, "ctes": cte_names, "has_window": has_win, "has_aggregate": has_agg, "has_sort": has_sort, "has_limit": has_lim,
                        "pruned_blobs": st.pruned, "extra": extra_str
                    }
                }); let row = vec![vec![D::Jsonb(Jsonb::from_serde_value(&j))]];
                Ok(simple_rows_out(vec![("EXPLAIN", "JSON")], row, ctx.snapshot_lsn))
            }
            ExplainFmt::Tree | ExplainFmt::Analyze => {
                let actual = if matches!(fmt, ExplainFmt::Analyze) {
                    let Stmt::Query(q) = stmt else {
                        return Err(unsup!("EXPLAIN ANALYZE only supports read-only SELECT queries"));
                    };
                    if crate::parser::classify_statement(&Stmt::Query(q.clone())) != crate::parser::StatementKind::ReadOnly {
                        return Err(unsup!("EXPLAIN ANALYZE only supports read-only SELECT queries"));
                    }
                    let t0 = std::time::Instant::now();
                    let qout = Box::pin(exec_query((ctx, tx, &CteMap::new()), *q)).await?;
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    Some((ms, qout.out.rows.len(), ctx.qos.summary()))
                } else { None };
                let mut lines = Vec::with_capacity(st.plan.len() + 1);
                for (depth, op) in st.plan.iter().rev().enumerate() {
                    let indent = "    ".repeat(depth);
                    let stats = if depth == 0 {
                        if let Some((ms, rows, _)) = &actual {
                            format!("  (cost={cost:.2} rows={}) (actual time={ms:.3}..{ms:.3} rows={rows} loops=1)", st.est_rows)
                        } else {
                            format!("  (cost={cost:.2} rows={})", st.est_rows)
                        }
                    } else if depth + 1 == st.plan.len() {
                        format!("  (cost={cost:.2} rows={})", st.est_rows)
                    } else { String::new() };
                    lines.push(format!("{indent}-> {op}{stats}"));
                }
                if let Some((_, _, prof)) = actual {
                    lines.push(format!(
                        "Execution Profile: scan_visible_rows={}, prefilter_rejected={}, decoded_rows={}, zonemap_blocks_skipped={}, spill_bytes={}, exchange_pages={}, exchange_bytes={}, peak_mem_bytes={}",
                        prof.scan_visible_rows,
                        prof.scan_prefilter_rejected,
                        prof.scan_decoded_rows,
                        prof.scan_blocks_skipped_zonemap,
                        prof.spill_bytes,
                        prof.exchange_pages,
                        prof.exchange_bytes,
                        prof.peak_mem_bytes,
                    ));
                }
                let tree = lines.join("\n");
                Ok(show_out("EXPLAIN:TEXT", vec![vec![dstr(tree)]], ctx.snapshot_lsn))
            }
            ExplainFmt::Traditional => {
                let rows: Vec<Row> = if !st.rows.is_empty() {
                    st.rows.into_iter().map(ExplainRow::into_datum_row).collect()
                } else {
                    let pk_val = if !st.pkeys.is_empty() { Some(st.pkeys.join(",")) } else { None };
                    vec![ExplainRow {
                        id: Some(1),
                        select_type: st.sel_type,
                        table: (!st.tbl.is_empty()).then_some(st.tbl),
                        partitions: None,
                        acc_type: (!st.acc_type.is_empty()).then_some(st.acc_type),
                        possible_keys: pk_val,
                        key: st.used_key,
                        key_len: None,
                        ref_str: None,
                        rows: Some(st.est_rows.max(1) as i64),
                        filtered: Some(100.0),
                        extra: (!extra_str.is_empty()).then_some(extra_str),
                    }.into_datum_row()]
                };
                Ok(show_out(
                    "id:BIGINT select_type table partitions type possible_keys key key_len ref rows:BIGINT filtered:DOUBLE Extra",
                    rows,
                    ctx.snapshot_lsn,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{QueryRequestOpts, SqlEngine};
    use simpledb_catalog::{CatalogManager, TenantRegistry};
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
    use simpledb_common::{Datum, TenantContext};
    use simpledb_storage::PrimaryStorage;
    use simpledb_txn::TxnManager;
    use std::sync::Arc;

    async fn setup_sql() -> (Arc<SqlEngine>, TenantContext, Arc<TxnManager>) {
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..Default::default()
        };
        let engine = PrimaryStorage::open(scfg).await.unwrap();
        let tenants = TenantRegistry::new(engine.clone());
        tenants.bootstrap().await.unwrap();
        let (_, key) = tenants.create_tenant("exp_test".into(), None).await.unwrap();
        let tenant = tenants.authenticate("exp_test", Some(&key), true).await.unwrap();
        let catalog = CatalogManager::new(engine.clone());
        let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
        let sql = SqlEngine::new(engine, txn_mgr.clone(), catalog, tenants, 8192, 500);
        (sql, tenant, txn_mgr)
    }

    async fn exec(sql: &SqlEngine, t: &TenantContext, q: &str) -> crate::ExecutionOutput {
        sql.execute(t, QueryRequestOpts::default(), q, &[])
            .await
            .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
    }

    #[tokio::test]
    async fn h3_4_real_explain_ids_partitions_filtered_key_len_ref_and_union() {
        let (sql, t, txn_mgr) = setup_sql().await;

        // 1. UNION branches get sequential IDs + UNION RESULT
        let u = exec(&sql, &t, "EXPLAIN SELECT 1 UNION SELECT 2").await;
        assert_eq!(u.rows.len(), 3, "expected 3 rows for UNION, got: {:?}", u.rows);
        assert_eq!(u.rows[0][0], Datum::Int64(1));
        assert_eq!(u.rows[0][1], Datum::String("PRIMARY".into()));
        assert_eq!(u.rows[1][0], Datum::Int64(2));
        assert_eq!(u.rows[1][1], Datum::String("UNION".into()));
        assert_eq!(u.rows[2][0], Datum::Null);
        assert_eq!(u.rows[2][1], Datum::String("UNION RESULT".into()));

        // 2. Partitioned table reports pruned partition names; unpartitioned reports NULL
        exec(&sql, &t, "CREATE TABLE pt (id INT PRIMARY KEY, v INT)").await;
        {
            use simpledb_catalog::PartitionSpec;
            let spec = PartitionSpec::new_range(
                "id".into(),
                vec![
                    ("p0".into(), Some(Datum::Int64(10))),
                    ("p1".into(), Some(Datum::Int64(20))),
                    ("p2".into(), None),
                ],
                &["c0".into()],
            )
            .unwrap();
            let mut schema = sql.catalog().get_table(t.tenant_id, "default", "pt", None).await.unwrap().unwrap();
            schema.partition = Some(spec);
            let (tok, _) = txn_mgr
                .begin(&t, simpledb_common::IsolationLevel::StrictSnapshot, false)
                .unwrap();
            {
                let mut tx = txn_mgr.lock_tx(t.tenant_id, tok.tx_id).await.unwrap();
                sql.catalog()
                    .save_table_schema(t.tenant_id, &schema, &mut tx, txn_mgr.lock_manager())
                    .await
                    .unwrap();
            }
            txn_mgr
                .commit(t.tenant_id, tok.tx_id, simpledb_common::Durability::Async, None)
                .await
                .unwrap();
        }
        let ep = exec(&sql, &t, "EXPLAIN SELECT * FROM pt WHERE id = 5").await;
        assert_eq!(ep.rows[0][3], Datum::String("p0".into()), "expected pruned partition p0: {:?}", ep.rows);
        let ep_all = exec(&sql, &t, "EXPLAIN SELECT * FROM pt").await;
        assert_eq!(ep_all.rows[0][3], Datum::String("p0,p1,p2".into()));

        // 3. Join row populates key_len and ref; residual filter updates filtered (< 100.0)
        exec(&sql, &t, "CREATE TABLE a (id INT PRIMARY KEY, k INT, unidx INT, INDEX idx_k (k))").await;
        exec(&sql, &t, "CREATE TABLE b (id INT PRIMARY KEY, a_id INT, INDEX idx_aid (a_id))").await;
        let mut a_vals = Vec::new();
        let mut b_vals = Vec::new();
        for i in 1..=100 {
            let k = if i <= 90 { 1 } else { 2 };
            a_vals.push(format!("({i}, {k}, {})", i % 10));
            b_vals.push(format!("({i}, {i})"));
        }
        exec(&sql, &t, &format!("INSERT INTO a VALUES {}", a_vals.join(","))).await;
        exec(&sql, &t, &format!("INSERT INTO b VALUES {}", b_vals.join(","))).await;
        exec(&sql, &t, "ANALYZE TABLE a").await;
        exec(&sql, &t, "ANALYZE TABLE b").await;

        let unp = exec(&sql, &t, "EXPLAIN SELECT * FROM a WHERE k = 1").await;
        assert_eq!(unp.rows[0][3], Datum::Null);
        // 90% selectivity -> filtered near 90.0 (not hardcoded 33.33!)
        let filt_90 = unp.rows[0][10].as_f64().unwrap();
        assert!(filt_90 > 80.0 && filt_90 <= 95.0, "expected ~90% filtered, got {filt_90}");

        // Index scan + residual unindexed predicate -> filtered < 100.0
        let res_idx = exec(&sql, &t, "EXPLAIN SELECT * FROM a WHERE k = 2 AND unidx = 3").await;
        assert_eq!(res_idx.rows[0][6], Datum::String("idx_k".into()));
        let filt_res = res_idx.rows[0][10].as_f64().unwrap();
        assert!(filt_res < 50.0, "expected residual filtered < 50%, got {filt_res}");

        // INLJ join row populates key_len and ref
        let ej = exec(&sql, &t, "EXPLAIN SELECT a.id, b.id FROM a JOIN b ON a.id = b.a_id WHERE a.id = 5").await;
        assert_eq!(ej.rows.len(), 2);
        assert!(ej.rows[1][7].as_str().is_some(), "expected join key_len, got: {:?}", ej.rows[1]);
        assert_eq!(ej.rows[1][8], Datum::String("a.id".into()), "expected join ref=a.id, got: {:?}", ej.rows[1]);

        // Correlated subquery gets sequential id=2 and select_type=DEPENDENT SUBQUERY
        let esq = exec(&sql, &t, "EXPLAIN SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id)").await;
        assert!(esq.rows.len() >= 2);
        assert_eq!(esq.rows[0][0], Datum::Int64(1));
        assert_eq!(esq.rows[0][1], Datum::String("PRIMARY".into()));
        assert_eq!(esq.rows[1][0], Datum::Int64(2));
        assert_eq!(esq.rows[1][1], Datum::String("DEPENDENT SUBQUERY".into()));

        // Recursive CTE uses standard MySQL select_type (never RECURSIVE_CTE)
        let ecte = exec(
            &sql,
            &t,
            "EXPLAIN WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 3) SELECT * FROM seq",
        )
        .await;
        assert!(!ecte.rows.iter().any(|r| r[1].as_str() == Some("RECURSIVE_CTE")));
        assert!(ecte.rows.iter().any(|r| r[1].as_str() == Some("DERIVED")));
    }
}
