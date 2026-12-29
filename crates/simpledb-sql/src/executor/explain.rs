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
pub(super) type ExpRight<'a> = (&'a Schema, u64, Side<'a>, &'a str);
pub(super) type ExpJoin<'a> = (ExpRight<'a>, Option<Jk>, Option<&'a E>);
pub(super) type ExpSel<'a> = (&'a Query, &'a Select, &'a [String]);
pub(super) type ApIn<'a> = (Option<&'a str>, Option<&'a E>, ColSet<'a>);
pub(super) type Flags4 = (bool, bool, bool, bool);
pub(super) enum ExplainFmt { Traditional, Json, Tree, Analyze }
#[derive(Clone, Default)]
struct ExplainRow {
    id: i64,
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
    fn to_datum_row(self) -> Row {
        vec![
            D::Int64(self.id),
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
fn est_col_key_len(col: &Col) -> usize {
    let base = match &col.data_type {
        Dt::Boolean | Dt::TinyInt | Dt::UnsignedTinyInt | Dt::Year => 1,
        Dt::SmallInt | Dt::UnsignedSmallInt => 2,
        Dt::MediumInt | Dt::UnsignedMediumInt | Dt::Date => 3,
        Dt::Int | Dt::UnsignedInt | Dt::Float | Dt::Timestamp | Dt::TimestampFsp(_) => 4,
        Dt::BigInt | Dt::UnsignedBigInt | Dt::Double | Dt::DateTime | Dt::DateTimeFsp(_) | Dt::Time | Dt::TimeFsp(_) => 8,
        Dt::Decimal { precision, .. } => ((*precision as usize) / 2).max(4),
        Dt::Varchar(Some(n)) => (*n as usize) * 4 + 2,
        Dt::Binary(n) => *n as usize,
        Dt::Varbinary(n) => (*n as usize) + 2,
        Dt::Enum(ms) => if ms.len() <= 255 { 1 } else { 2 },
        Dt::Bit(b) => ((*b as usize) + 7) / 8,
        Dt::Text | Dt::Blob | Dt::Json | Dt::Varchar(None) => 3072,
    };
    base + usize::from(col.nullable)
}
fn est_ap_key_len_and_ref(s: &Schema, ap: &Ap) -> (Option<String>, Option<String>) {
    let cols_len = |names: &[String], cnt: usize| -> Option<String> {
        if cnt == 0 { return None; }
        let sum: usize = names.iter().take(cnt)
            .filter_map(|n| s.column_index(n).map(|ci| est_col_key_len(&s.columns[ci])))
            .sum();
        (sum > 0).then(|| sum.to_string())
    };
    match ap {
        Ap::PkPointGet { pk_vals } => (
            cols_len(&s.primary_key, pk_vals.len()),
            Some(vec!["const"; pk_vals.len().max(1)].join(",")),
        ),
        Ap::PkMultiPointGet { .. } => (cols_len(&s.primary_key, s.primary_key.len()), None),
        Ap::PkRangeScan { eq_prefix, low, high } => {
            let n = eq_prefix.len() + usize::from(!matches!((low, high), (Rb::Unbounded, Rb::Unbounded)));
            (cols_len(&s.primary_key, n.max(1)), None)
        }
        Ap::IndexScan { index, eq_prefix, low, high } => {
            let has_rng = !matches!((low, high), (Rb::Unbounded, Rb::Unbounded));
            let n = (eq_prefix.len() + usize::from(has_rng)).max(1);
            let r = if !has_rng && !eq_prefix.is_empty() {
                Some(vec!["const"; eq_prefix.len()].join(","))
            } else { None };
            (cols_len(&index.columns, n), r)
        }
        Ap::IndexMultiPointScan { index, prefix_list } => {
            let n = prefix_list.first().map_or(1, Vec::len);
            (cols_len(&index.columns, n), None)
        }
        Ap::MultiValuedIndexScan { .. } | Ap::InvertedIndexScan { .. } => (Some("8".into()), None),
        Ap::IndexMerge { .. } | Ap::TableScan => (None, None),
    }
}
#[derive(Default)]
pub(super) struct ExplainState {
    plan: Vec<String>, pkeys: Vec<String>, extra: Vec<String>, sel_type: String,
    tbl: String, acc_type: String, used_key: Option<String>, est_rows: u64, est_cost: f64, used_stats: bool, pruned: usize,
    rows: Vec<ExplainRow>,
}
impl ExplainState {
    fns! {
        fn set_stats(&mut self, ch: &CboAccessChoice) { (self.est_rows, self.est_cost, self.used_stats) = (ch.est_rows, ch.est_cost, ch.used_stats); }
        fn record_ap(&mut self, s: &Schema, ap: &Ap, nd: ColSet<'_>, flt: Option<&E>) -> bool {
            self.record_ap_with_hints(s, ap, nd, flt, None)
        }
        fn record_ap_with_hints(&mut self, s: &Schema, ap: &Ap, nd: ColSet<'_>, flt: Option<&E>, hints: Option<&crate::planner::IndexHintFilter>) -> bool {
            self.pruned = nd.map_or(0, |ids| {
                s.columns.iter().filter(|c| { matches!(c.data_type, Dt::Json | Dt::Blob | Dt::Text) && !ids.contains(&c.col_id) }).count()
            });
            if !s.has_implicit_rowid && hints.is_none_or(crate::planner::IndexHintFilter::allows_primary) {
                self.pkeys.push("PRIMARY".into());
            }
            self.pkeys.extend(s.indexes.iter().filter(|i| i.state == Is::Ready && i.visible && hints.is_none_or(|h| h.allows_index(&i.name))).map(|i| i.name.clone()));
            let (at, uk, ex) = match ap {
                Ap::PkPointGet { .. } => ("const", Some("PRIMARY".into()), None),
                Ap::PkMultiPointGet { .. } | Ap::PkRangeScan { .. } => { ("range", Some("PRIMARY".into()), None) }
                Ap::IndexScan { index, eq_prefix, low, high } => {
                    let cov = covering_map(s, index, nd, flt).map(|_| "Using index");
                    let has_rng = !matches!((low, high), (Rb::Unbounded, Rb::Unbounded));
                    let t = if has_rng || eq_prefix.is_empty() { "range" } else if index.is_unique && eq_prefix.len() == index.columns.len() { "const" } else { "ref" };
                    (t, Some(index.name.clone()), cov)
                }
                Ap::IndexMultiPointScan { index, .. } => {
                    let cov = covering_map(s, index, nd, flt).map(|_| "Using index"); ("range", Some(index.name.clone()), cov)
                }
                Ap::MultiValuedIndexScan { index, .. } => ("range", Some(index.name.clone()), Some("Using multivalued index")),
                Ap::InvertedIndexScan { index, preds } => (
                    "index_merge",
                    Some(index.name.clone()),
                    Some(if preds.len() > 1 { "Using inverted index; InvertedIndexIntersect" } else { "Using inverted index" }),
                ),
                Ap::IndexMerge { .. } => ("index_merge", None, Some("Using union index merge")),
                Ap::TableScan => ("ALL", None, None),
            }; (self.acc_type, self.used_key) = (at.into(), uk);
            self.extra.extend(ex.map(String::from)); self.extra.extend((self.pruned > 0).then(|| format!("Pruned blobs={}", self.pruned)));
            self.plan.push(ap.describe(&s.name, self.pruned));
            let (key_len, ref_str) = est_ap_key_len_and_ref(s, ap);
            let mut row_ex = Vec::new();
            if let Some(e) = ex { row_ex.push(e.to_owned()); }
            if flt.is_some() { row_ex.push("Using where".into()); }
            if self.pruned > 0 { row_ex.push(format!("Pruned blobs={}", self.pruned)); }
            self.rows.push(ExplainRow {
                id: 1,
                select_type: self.sel_type.clone(),
                table: Some(self.tbl.clone()),
                partitions: None,
                acc_type: Some(self.acc_type.clone()),
                possible_keys: (!self.pkeys.is_empty()).then(|| self.pkeys.join(",")),
                key: self.used_key.clone(),
                key_len,
                ref_str,
                rows: Some(self.est_rows.max(1) as i64),
                filtered: Some(if flt.is_some() && matches!(ap, Ap::TableScan) { 33.33 } else { 100.0 }),
                extra: (!row_ex.is_empty()).then(|| row_ex.join("; ")),
            });
            matches!(ap, Ap::TableScan | Ap::PkRangeScan { .. } | Ap::PkPointGet { .. })
        }
        fn push_both(&mut self, s: String) { self.plan.push(s.clone()); self.extra.push(s); }
        fn step_join(&mut self, ctx: &Ctx<'_>, l: &mut ExpLeft, r: ExpJoin<'_>) {
            use PhysicalJoinKind as Pjk;
            let (((rs, r_est, r_side, r_name), jk, on), l_side) = (r, (&l.1[..], &l.0));
            let (cs, mut sp) = (combine_scopes(&l.0, r_side.1, l.1.len()), (Vec::new(), Vec::new()));
            if let Some(oe) = on { split_join_equi(oe, (l_side, r_side), &cs, &mut sp); }
            let eqs = sp.0; let inlj = matches!(jk, Some(Jk::Inner | Jk::Left)).then(|| choose_inlj_from_eqs(rs, &eqs)).flatten();
            let col_eqs: Vec<_> = eqs.iter().filter_map(|&(li, ri, _)| match (li, ri) {
                    (JoinKeySide::Col(a), JoinKeySide::Col(b)) => Some((a, b)), _ => None,
                }).collect();
            let all_cols = !col_eqs.is_empty() && col_eqs.len() == eqs.len(); let pk_pfx = |s: &Schema, right: bool| {
                !s.has_implicit_rowid && col_eqs.len() <= s.primary_key.len() && col_eqs.iter()
                        .zip(s.pk_col_indices()).all(|(&(a, b), p)| (if right { b } else { a }) == p)
            }; let l_sorted = l.4 && all_cols && l.3.as_deref().is_some_and(|ls| pk_pfx(ls, false)); let phys = choose_physical_join(
                !eqs.is_empty(), inlj.is_some() && l.2 <= INLJ_MAX_DRIVING_ROWS as u64,
                inlj.as_ref().is_some_and(JoinIndexPlan::is_unique), matches!(jk, Some(Jk::Inner)), l.2, r_est,
                l_sorted, all_cols && pk_pfx(rs, true), false, (ctx.tenant.quota.max_query_memory_bytes / 128).max(64),
            );
            let join_desc = match (phys, &inlj) {
                (Pjk::Inlj, Some(jp)) => jp.describe(r_name), (Pjk::MergeJoin { .. }, _) => format!("MergeJoin({r_name})"),
                (Pjk::HashJoin { .. }, _) => format!("HashJoin({r_name})"), _ => format!("NestedLoopJoin({r_name})"),
            };
            self.push_both(join_desc.clone());
            let mut rpkeys = Vec::new();
            if !rs.has_implicit_rowid { rpkeys.push("PRIMARY".into()); }
            rpkeys.extend(rs.indexes.iter().filter(|i| i.state == Is::Ready && i.visible).map(|i| i.name.clone()));
            let (jtype, jkey, jextra) = match (phys, &inlj) {
                (Pjk::Inlj, Some(JoinIndexPlan::PkPoint(_))) => ("eq_ref", Some("PRIMARY".into()), Some(join_desc)),
                (Pjk::Inlj, Some(JoinIndexPlan::PkPrefix(_))) => ("ref", Some("PRIMARY".into()), Some(join_desc)),
                (Pjk::Inlj, Some(JoinIndexPlan::SecondaryIndex(i, _))) => (
                    if i.is_unique { "eq_ref" } else { "ref" },
                    Some(i.name.clone()),
                    Some(join_desc),
                ),
                (Pjk::HashJoin { .. }, _) => ("ALL", None, Some(format!("Using join buffer (hash join); {join_desc}"))),
                _ => ("ALL", None, Some(join_desc)),
            };
            self.rows.push(ExplainRow {
                id: 1,
                select_type: self.sel_type.clone(),
                table: Some(r_name.to_owned()),
                partitions: None,
                acc_type: Some(jtype.into()),
                possible_keys: (!rpkeys.is_empty()).then(|| rpkeys.join(",")),
                key: jkey,
                key_len: None,
                ref_str: None,
                rows: Some(r_est.max(1) as i64),
                filtered: Some(100.0),
                extra: jextra,
            });
            l.0 = cs; l.1.extend_from_slice(r_side.0); (l.2, l.3, l.4) = (l.2.min(r_est).max(1), None, false);
        }
    }
    afns! {
        async fn plan_select(&mut self, ctx: &Ctx<'_>, tx: OptTx<'_>, qs: ExpSel<'_>) -> Res<Flags4> {
            let (q, sel, ctes) = qs; let has_win = projection_has_window(&sel.projection);
            let has_agg = !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty()) || has_aggregate_in_projection(&sel.projection);
            let (mut has_sort, has_lim) = (q.order_by.is_some(), q.limit_clause.is_some());
            if let Some(first) = sel.from.first() && let Tf::JsonTable { alias, .. } = &first.relation {
                let tn = alias.as_ref().map_or_else(|| "json_table".into(), |a| ident_name(&a.name));
                self.tbl = tn.clone();
                self.acc_type = "ALL".into();
                self.plan.push(format!("JsonTable({tn})"));
                self.rows.push(ExplainRow {
                    id: 1, select_type: self.sel_type.clone(), table: Some(tn), partitions: None,
                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: Some(1), filtered: Some(100.0), extra: Some("Table function: json_table".into()),
                });
                return Ok((has_win, has_agg, has_sort, has_lim));
            }
            let Some((first, (first_db, tname, talias))) = sel.from.first().and_then(|f| {
                db_table_alias(ctx.database, &f.relation).ok().map(|x| (f, x))
            }) else {
                self.acc_type = "CONST".into(); self.plan.push("ConstantProjection".into());
                self.rows.push(ExplainRow {
                    id: 1, select_type: self.sel_type.clone(), table: None, partitions: None,
                    acc_type: None, possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: None, filtered: None, extra: Some("No tables used".into()),
                });
                return Ok((has_win, has_agg, has_sort, has_lim));
            }; let unqual = matches!(&first.relation, Tf::Table { name, .. } if name.0.len() == 1);
            let first_dirs: &[sqlparser::ast::TableIndexDirective] = match &first.relation {
                Tf::Table { index_directives, .. } => index_directives.as_slice(),
                _ => &[],
            };
            self.tbl = talias.clone().unwrap_or_else(|| tname.clone());
            if let Tf::Table { name: obj_n, .. } = &first.relation && let Some(ist) = is_info_schema_name(ctx, obj_n)
            {
                self.acc_type = "SYSTEM".into(); self.plan.push(format!("InformationSchemaScan({ist})"));
                self.rows.push(ExplainRow {
                    id: 1, select_type: self.sel_type.clone(), table: Some(self.tbl.clone()), partitions: None,
                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: Some(1), filtered: Some(100.0), extra: Some("Open_full_table; Scanned all databases".into()),
                });
            } else {
                let single = sel.from.len() == 1 && first.joins.is_empty(); let (star, refs) = collect_select_ref_exprs(sel, q.order_by.as_ref());
                let ual = if !single { collect_unique_table_aliases_from(&sel.from) } else { Default::default() };
                let cte_set: StrSet = ctes.iter().map(|c| lc(c)).collect(); let mut pend = Vec::new();
                let cbo_opt = if !single && push_joins(&mut pend, &first.joins).is_ok() {
                    plan_cbo_joins(ctx, tx, (&first.relation, &pend, sel.selection.as_ref(), &ual, &cte_set)).await?
                } else { None }; let unnest_scope = if let Some(cbo) = cbo_opt {
                    let drv = &cbo.nodes[cbo.driving_idx]; self.tbl = drv.table_name.clone();
                    let (nd, flt) = (collect_referenced_col_ids(&drv.schema, &refs, star), drv.pushed_filter.as_ref());
                    let ch = cbo_ap(ctx, &drv.schema, (None, flt, nd.as_ref())).await; self.set_stats(&ch);
                    let pk_ord = self.record_ap(&drv.schema, &ch.path, nd.as_ref(), flt); self.extra.push("CBO join reorder".into());
                    if let Some(last) = self.rows.last_mut() {
                        let ex = last.extra.get_or_insert_with(String::new);
                        if !ex.is_empty() { ex.push_str("; "); }
                        ex.push_str("CBO join reorder");
                    }
                    let mut exp_l: ExpLeft = (drv.scope.clone(), drv.types.clone(), drv.est_rows, Some(drv.schema.clone()), pk_ord);
                    for step in &cbo.steps {
                        let rn = &cbo.nodes[step.0]; let ri = (&*rn.schema, rn.est_rows, (&rn.types[..], &rn.scope), rn.table_name.as_str());
                        self.step_join(ctx, &mut exp_l, (ri, Some(Jk::Inner), step.1.as_ref()));
                    }
                    None
                } else {
                    let mut exp_state: Option<ExpLeft> = None; if unqual && ctes.iter().any(|c| eq_ci(c, &tname)) {
                        self.acc_type = "CTE".into(); self.plan.push(format!("CteScan({tname})"));
                        self.rows.push(ExplainRow {
                            id: 1, select_type: self.sel_type.clone(), table: Some(self.tbl.clone()), partitions: None,
                            acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                            rows: Some(1), filtered: Some(100.0), extra: None,
                        });
                    } else if let Some(len) = crate::session::temp_table_size(&first_db, &tname) {
                        self.acc_type = "ALL".into(); self.est_rows = len.max(1) as u64;
                        self.plan.push(format!("TempTableScan({tname})"));
                        self.rows.push(ExplainRow {
                            id: 1, select_type: self.sel_type.clone(), table: Some(self.tbl.clone()), partitions: None,
                            acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                            rows: Some(self.est_rows as i64), filtered: Some(100.0), extra: Some("Using temporary".into()),
                        });
                    } else if let Some(s) = ctx.table_arc_at(&first_db, &tname, tx).await? {
                        let hints = crate::planner::parse_and_validate_index_hints(&s, first_dirs)?;
                        let t_sc = table_scope(&s, talias.as_deref()); let nd = collect_referenced_col_ids(&s, &refs, star);
                        let (eff_rel, flt) = (talias.as_deref().unwrap_or(&s.name), sel.selection.as_ref());
                        let ch = cbo_ap_with_hints(ctx, &s, (Some(eff_rel), flt, nd.as_ref()), hints.as_ref()).await; self.set_stats(&ch);
                        let can_ord = single && !(has_agg || has_win) && sel.having.is_none() && sel.distinct.is_none();
                        let (ap, rev, osat) = if can_ord {
                            let sh = collect_shadowing_aliases(&sel.projection, &t_sc);
                            ordered_ap_with_hints(&s, &t_sc, ch.path, (order_by_exprs(q.order_by.as_ref()), &sh, has_lim), hints.as_ref())
                        } else { (ch.path, false, false) }; has_sort &= !osat;
                        self.extra.extend(rev.then(|| "Backward index scan".into()));
                        let pk_ord = self.record_ap_with_hints(&s, &ap, nd.as_ref(), flt, hints.as_ref());
                        if rev && let Some(last) = self.rows.last_mut() {
                            let ex = last.extra.get_or_insert_with(String::new);
                            if !ex.is_empty() { ex.push_str("; "); }
                            ex.push_str("Backward index scan");
                        }
                        exp_state = Some((t_sc, table_col_types(&s), self.est_rows, Some(s), pk_ord));
                    } else if ctx.view_at(&first_db, &tname, tx).await?.is_some() {
                        (self.sel_type, self.acc_type) = ("VIEW".into(), "VIEW".into()); self.plan.push(format!("ViewScan({tname})"));
                        self.rows.push(ExplainRow {
                            id: 1, select_type: "VIEW".into(), table: Some(self.tbl.clone()), partitions: None,
                            acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                            rows: Some(1), filtered: Some(100.0), extra: Some(format!("ViewScan({tname})")),
                        });
                    } else if unqual && eq_ci(&tname, "DUAL") {
                        self.acc_type = "CONST".into(); self.plan.push("ConstantProjection".into());
                        self.rows.push(ExplainRow {
                            id: 1, select_type: self.sel_type.clone(), table: None, partitions: None,
                            acc_type: None, possible_keys: None, key: None, key_len: None, ref_str: None,
                            rows: None, filtered: None, extra: Some("No tables used".into()),
                        });
                    } else { return Err(DbError::TableNotFound(tname)); }
                    for j in &first.joins {
                        if let Tf::JsonTable { alias, .. } = &j.relation {
                            let jt = alias.as_ref().map_or_else(|| "json_table".into(), |a| ident_name(&a.name));
                            self.push_both(format!("JsonTable({jt})"));
                            self.rows.push(ExplainRow {
                                id: 1, select_type: self.sel_type.clone(), table: Some(jt), partitions: None,
                                acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                rows: Some(1), filtered: Some(100.0), extra: Some("Table function: json_table".into()),
                            });
                            exp_state = None;
                            continue;
                        }
                        if let Ok((jdb, jt, jal)) = db_table_alias(ctx.database, &j.relation) {
                            let (jk, jon) = join_kind_and_on(&j.join_operator);
                            if !crate::session::has_temp_table(&jdb, &jt) && let Some(rs) = ctx.table_arc_at(&jdb, &jt, tx).await?
                                && let Some(l) = exp_state.as_mut()
                            {
                                let r_est = estimate_filtered_rows_cbo(ctx, &rs, None).await;
                                let (r_sc, r_t) = (table_scope(&rs, jal.as_deref()), table_col_types(&rs));
                                self.step_join(ctx, l, ((&rs, r_est, (&r_t, &r_sc), jal.as_deref().unwrap_or(&jt)), jk, jon));
                            } else {
                                exp_state = None; self.push_both(format!("HashJoin({jt})"));
                                self.rows.push(ExplainRow {
                                    id: 1, select_type: self.sel_type.clone(), table: Some(jal.unwrap_or(jt)), partitions: None,
                                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                                    rows: Some(1), filtered: Some(100.0), extra: Some("Using join buffer (hash join)".into()),
                                });
                            }
                        }
                    }
                    exp_state.map(|(sc, _, _, _, _)| sc)
                }; if let (Some(we), Some(ref fsc)) = (sel.selection.as_ref(), unnest_scope) && expr_has_subquery(we)
                {
                    let (empty, mut wconj) = (CteMap::new(), Vec::new()); collect_top_and_conjuncts(we, &mut wconj); for c in wconj {
                        if let Some(sp) = QEnv(ctx, tx, &empty).plan_where_unnest(c, fsc).await { self.push_both(sp.describe().to_string()); }
                    }
                }
            }
            self.extra.extend(self.used_stats.then(|| format!("Using table stats (est_rows={})", self.est_rows)));
            for (on, p, e) in [
                (sel.selection.is_some(), "Filter", Some("Using where")), (has_agg, "HashAggregate", Some("Using temporary")),
                (has_win, "Window", Some("Using window")), (has_sort, "Sort", Some("Using filesort")), (has_lim, "Limit", None),
            ] { if on { self.plan.push(p.into()); self.extra.extend(e.map(String::from)); } }
            if let Some(first_row) = self.rows.first_mut() {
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
            Ok((has_win, has_agg, has_sort, has_lim))
        }
        async fn plan_dml_table(
            &mut self, ctx: &Ctx<'_>, tx: OptTx<'_>, sel_type: &str, db: &str, tname: &str, alias: Option<&str>,
            selection: Option<&E>, has_sort: bool, dirs: &[sqlparser::ast::TableIndexDirective],
        ) -> Res<()> {
            self.sel_type = sel_type.into();
            self.tbl = alias.unwrap_or(tname).to_owned();
            if let Some(s) = ctx.table_arc_at(db, tname, tx).await? {
                let hints = crate::planner::parse_and_validate_index_hints(&s, dirs)?;
                let eff_rel = alias.unwrap_or(&s.name);
                let ch = cbo_ap_with_hints(ctx, &s, (Some(eff_rel), selection, None), hints.as_ref()).await;
                self.set_stats(&ch);
                self.record_ap_with_hints(&s, &ch.path, None, selection, hints.as_ref());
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
                self.rows.push(ExplainRow {
                    id: 1, select_type: sel_type.into(), table: Some(self.tbl.clone()), partitions: None,
                    acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                    rows: Some(self.est_rows as i64), filtered: Some(100.0),
                    extra: selection.map(|_| "Using where".into()),
                });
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
    pub(super) fn check_exp_se(ctx: &Ctx<'_>, body: &Se, ctes: &StrSet) -> Res<()> {
        match body {
            Se::Select(sel) => {
                for f in from_factors(&sel.from) {
                    match f {
                        Tf::Table { name, .. } if is_info_schema_name(ctx, name).is_none() => {
                            let (db, tn) = resolve_db_and_table(ctx.database, name)?;
                            if !(name.0.len() == 1 && (ctes.contains(&lc(&tn)) || eq_ci(&tn, "DUAL"))) {
                                ctx.priv_check(&db, Some(&tn), P::Select)?;
                            }
                        }
                        Tf::Derived { subquery, .. } => check_exp_q(ctx, subquery, ctes)?, _ => {}
                    }
                }
                for e in collect_select_ref_exprs(sel, None).1 {
                    if let Cf::Break(er) = visit_expressions(e, |sub| match sub {
                        E::Subquery(sq) | E::Exists { subquery: sq, .. } | E::In {
                            target: InTarget::Subquery(sq),..
                        } => check_exp_q(ctx, sq, ctes).map_or_else(Cf::Break, Cf::Continue), _ => Cf::Continue(()),
                    }) { return Err(er); }
                }
                Ok(())
            }
            Se::Query(q) => check_exp_q(ctx, q, ctes),
            Se::SetOperation { left, right, .. } => { check_exp_se(ctx, left, ctes)?; check_exp_se(ctx, right, ctes) }
            _ => Ok(()),
        }
    }
    pub(super) fn check_exp_q(ctx: &Ctx<'_>, q: &Query, outer: &StrSet) -> Res<()> {
        let mut local = outer.clone(); if let Some(w) = &q.with {
            for cte in &w.cte_tables {
                let cn = lc(&ident_name(&cte.alias.name)); if w.recursive { local.insert(cn.clone()); }
                check_exp_q(ctx, &cte.query, &local)?; local.insert(cn);
            }
        }
        check_exp_se(ctx, &q.body, &local)
    }
}
afns! {
    pub(super) async fn execute_explain(ctx: &Ctx<'_>, tx: OptMutTx<'_>, fmt: ExplainFmt, stmt: Stmt) -> Res<Out> {
        let mut st = ExplainState { sel_type: "SIMPLE".into(), acc_type: "ALL".into(), ..Default::default() };
        let (mut cte_names, mut flags) = (Vec::new(), (false, false, false, false)); match &stmt {
            Stmt::Query(q) => {
                check_exp_q(ctx, q, &HashSet::new())?; if let Some(w) = &q.with {
                    if w.recursive { st.sel_type = "RECURSIVE_CTE".into(); }
                    cte_names = w.cte_tables.iter().map(|c| ident_name(&c.alias.name)).collect();
                    st.plan.push(format!("WithCTE({})", cte_names.join(", ")));
                }
                match &*q.body {
                    Se::Select(sel) => flags = st.plan_select(ctx, tx.as_deref(), (q, sel, &cte_names)).await?,
                    Se::SetOperation { op, .. } => { st.sel_type = uc(&format!("{op:?}")); st.plan.push(format!("SetOperation({op:?})")); }
                    _ => st.plan.push("Query".into()),
                }
            }
            Stmt::Insert(ins) => {
                if let TableObject::TableName(tn_obj) = &ins.table {
                    let (db, tn) = resolve_db_and_table(ctx.database, tn_obj)?;
                    ctx.priv_check(&db, Some(&tn), P::Insert)?;
                    let row_est = ins.source.as_ref().map_or(1u64, |src| match &*src.body {
                        Se::Values(v) => v.rows.len().max(1) as u64,
                        _ => 1,
                    });
                    st.sel_type = "INSERT".into();
                    st.tbl = tn.clone();
                    st.acc_type = "ALL".into();
                    st.est_rows = row_est;
                    st.plan.push(format!("Insert({tn})"));
                    st.rows.push(ExplainRow {
                        id: 1, select_type: "INSERT".into(), table: Some(tn), partitions: None,
                        acc_type: Some("ALL".into()), possible_keys: None, key: None, key_len: None, ref_str: None,
                        rows: Some(row_est as i64), filtered: Some(100.0), extra: None,
                    });
                    if let Some(src) = &ins.source && !matches!(&*src.body, Se::Values(_)) {
                        check_exp_q(ctx, src, &HashSet::new())?;
                        if let Se::Select(sel) = &*src.body {
                            st.sel_type = "SIMPLE".into();
                            let _ = st.plan_select(ctx, tx.as_deref(), (src, sel, &cte_names)).await?;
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
                st.plan_dml_table(ctx, tx.as_deref(), "UPDATE", &db, &tn, al.as_deref(), u.selection.as_ref(), !u.order_by.is_empty(), dirs).await?;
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
                    st.plan_dml_table(ctx, tx.as_deref(), "DELETE", &db, &tn, al.as_deref(), d.selection.as_ref(), !d.order_by.is_empty(), dirs).await?;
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
                    st.rows.into_iter().map(ExplainRow::to_datum_row).collect()
                } else {
                    let pk_val = if !st.pkeys.is_empty() { Some(st.pkeys.join(",")) } else { None };
                    vec![ExplainRow {
                        id: 1,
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
                    }.to_datum_row()]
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
