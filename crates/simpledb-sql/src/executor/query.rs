//! Query, CTE, UNION, SELECT, sorting, and deduplication execution.
use super::*;

pub(super) fn set_expr_references_table(body: &Se, name_lc: &str) -> bool {
    fn factor_refs(f: &Tf, name_lc: &str) -> bool {
        match f {
            Tf::Table { name, .. } => name.0.len() == 1 && eq_ci(&object_name_last(name), name_lc),
            Tf::Derived { subquery, .. } => set_expr_references_table(&subquery.body, name_lc),
            Tf::NestedJoin { table_with_joins: t,.. } => from_factors(std::slice::from_ref(t)).any(|x| factor_refs(x, name_lc)), _ => false,
        }
    }
    match body {
        Se::Select(sel) => from_factors(&sel.from).any(|f| factor_refs(f, name_lc)), Se::Query(q) => set_expr_references_table(&q.body, name_lc),
        Se::SetOperation { left, right, .. } => { set_expr_references_table(left, name_lc) || set_expr_references_table(right, name_lc) }
        _ => false,
    }
}
pub(super) fn flatten_union(body: &Se, out: &mut Vec<(bool, Se)>) {
    match body {
        Se::SetOperation { op: SetOperator::Union, set_quantifier, left, right } => {
            let all = matches!(set_quantifier, SetQuantifier::All); flatten_union(left, out); let n = out.len(); flatten_union(right, out);
            if let Some(first_r) = out.get_mut(n) { first_r.0 &= all; }
        }
        Se::Query(q)
            if q.with.is_none() && q.order_by.is_none()
                && q.limit_clause.is_none() && matches!(&*q.body, Se::SetOperation { op: SetOperator::Union,.. }) => { flatten_union(&q.body, out) }
        _ => out.push((true, body.clone())),
    }
}
pub(super) type ColInfo<'a> = (&'a [Coll], &'a [Coerc]);
pub(super) fn combine_col_info((lc, lco): ColInfo<'_>, (rc, rco): ColInfo<'_>) -> (Vec<Coll>, Vec<Coerc>) {
    let gc = |v: &[Coll], i| v.get(i).copied().unwrap_or(Coll::Utf8mb4Bin); let gk = |v: &[Coerc], i| v.get(i).copied().unwrap_or(Coerc::Column);
    lc.iter().enumerate().map(|(i, &c)| combine_collation_info((c, gk(lco, i)), (gc(rc, i), gk(rco, i)))).unzip()
}
items! { type FinSpec<'a> = (&'a [ColumnMeta], &'a [Coll], Option<&'a OrderBy>, usize, OptU); }
fns! {
    pub(super) fn finalize_rows(ctx: &Ctx<'_>, rows: &mut Vec<Row>, (cols, colls, ob, off, lim): FinSpec<'_>) -> Res<()> {
        let (sc, empty) = (scope_from_cols(None, cols, colls), HashMap::new());
        *rows = finish_sel_rows(ctx, order_by_exprs(ob), (std::mem::take(rows), None), (&sc, None, &sc, colls, &empty), (false, off, lim))?; Ok(())
    }
    pub(super) fn exec_query<'a>((ctx, mut tx, oc): MutExec<'a>, mut query: Query) -> QFut<'a> {
        Box::pin(async move {
            ctx.check_query_depth()?;
            let next = ctx.deeper(); let ctx = &next;
            let ctes = if let Some(with) = query.with.take() {
                exec_query_ctes_boxed(ctx, tx.as_deref_mut(), oc.clone(), with).await?
            } else {
                oc.clone()
            };
            ensure!(query.locks.is_empty() || !tx.as_ref().is_some_and(|t| t.read_only), DbError::ReadOnlyTx);
            ensure!(query.locks.len() <= 1, unsup!("multiple locking clauses in a single SELECT are not supported"));
            let lm = query.locks.first().map(|l| {
                let mode = match l.lock_type { LockType::Update => Lm::Exclusive, LockType::Share => Lm::Shared };
                let wait = match l.nonblock {
                    None => LockWait::Wait,
                    Some(sqlparser::ast::NonBlock::Nowait) => LockWait::NoWait,
                    Some(sqlparser::ast::NonBlock::SkipLocked) => LockWait::SkipLocked,
                };
                RowLock { mode, wait, of: l.of.as_ref().map(object_name_last) }
            });
            let (off, lim) = parse_limit_offset(&query)?; match *query.body {
                Se::Select(mut sel) => exec_select_boxed((ctx, tx, &ctes), &mut sel, (query.order_by.as_ref(), lm.as_ref(), off, lim)).await,
                body @ (Se::Insert(_) | Se::Update(_) | Se::Delete(_)) => exec_cte_dml((ctx, tx, &ctes), body).await,
                other => {
                    let mut q = exec_set_expr((ctx, tx, &ctes), other, lm.as_ref()).await?;
                    finalize_rows(ctx, &mut q.out.rows, (&q.out.columns, &q.collations, query.order_by.as_ref(), off, lim))?; Ok(q)
                }
            }
        })
    }
    #[inline(never)]
    fn exec_query_ctes_boxed<'a>(
        ctx: &'a Ctx<'a>,
        mut tx: OptMutTx<'a>,
        mut ctes: CteMap,
        with: sqlparser::ast::With,
    ) -> Pin<Box<dyn Future<Output = Res<CteMap>> + Send + 'a>> {
        Box::pin(async move {
            ensure!(with.cte_tables.len() <= 64, DbError::QueryLimitExceeded("query exceeds maximum number of CTEs (64)".into()));
            let rec = with.recursive;
            for cte in with.cte_tables {
                let cn = lc(&ident_name(&cte.alias.name)); let cali: Vec<_> = cte.alias.columns.iter().map(|c| ident_name(&c.name)).collect();
                let apply_aliases = |cols: &mut [ColumnMeta]| -> Res<()> {
                    let (al, cl) = (cali.len(), cols.len());
                    ensure!(al == 0 || al == cl, sem_err!("CTE '{cn}' alias count ({al}) != column count ({cl})"));
                    cols.iter_mut().zip(&cali).for_each(|(c, a)| c.name = a.clone()); Ok(())
                }; let rec_parts = (rec && set_expr_references_table(&cte.query.body, &cn)).then(|| {
                    let mut flat = Vec::new(); flatten_union(&cte.query.body, &mut flat);
                    let first_rec = flat.iter().position(|(_, b)| set_expr_references_table(b, &cn));
                    let last_rec_distinct = first_rec.and_then(|fr| { flat.iter().enumerate().skip(fr).rfind(|(_, (a, _))| !*a).map(|(i, _)| i) });
                    let mut base = Vec::new(); let mut rbrs = Vec::new(); for (idx, (all, b)) in flat.into_iter().enumerate() {
                        if set_expr_references_table(&b, &cn) {
                            let dedup = last_rec_distinct.is_some_and(|ld| idx <= ld); rbrs.push((dedup, b));
                        } else { let after_ld = last_rec_distinct.is_some_and(|ld| idx > ld); base.push((all, after_ld, b)); }
                    }
                    (base, rbrs, last_rec_distinct.is_some())
                }).filter(|(b, r, _)| !b.is_empty() && !r.is_empty());
                let (cols, colls, rows) = if let Some((base, rbrs, has_rec_distinct)) = rec_parts {
                    let (co, cl) = parse_limit_offset(&cte.query)?; let max_need = cl.map(|l| co.saturating_add(l));
                    let mut b_it = base.into_iter(); let (_, first_after_ld, first_se) = b_it.next().unwrap();
                    let first = exec_set_expr((ctx, tx.as_deref_mut(), &ctes), first_se, None).await?; let (mut bcols, mut bcolls, mut bcoercs) =
                        (first.out.columns, first.collations, first.coercibilities);
                    apply_aliases(&mut bcols)?;
                    let (mut pre_rows, mut post_rows) = if first_after_ld { (Vec::new(), first.out.rows) } else { (first.out.rows, Vec::new()) };
                    for (all, after_ld, bse) in b_it {
                        let b = exec_set_expr((ctx, tx.as_deref_mut(), &ctes), bse, None).await?; let (bl, sl) = (bcols.len(), b.out.columns.len());
                        ensure!(sl == bl, sem_err!("recursive CTE '{cn}' column count mismatch: {bl} vs {sl}"));
                        (bcolls, bcoercs) = combine_col_info((&bcolls, &bcoercs), (&b.collations, &b.coercibilities));
                        if after_ld { for r in b.out.rows { ctx.charge_row(&r)?; post_rows.push(r); } } else {
                            for r in b.out.rows { ctx.charge_row(&r)?; pre_rows.push(r); }
                            if !all { dedup_rows(ctx, &mut pre_rows, &bcolls)?; }
                        }
                    }
                    let (mut seen, mut seen_exact, mut dedup_rows_buf, mut exact) = (HashSet::new(), Vec::<Row>::new(), Vec::<Row>::new(), false);
                    let mut col_flags = vec![0u8; bcolls.len()];
                    let seed_distinct = |pre: &mut Vec<Row>, cols: &[Coll], seen: &mut HashSet<Vec<EqKey>>, seen_exact: &mut Vec<Row>, dedup_buf: &mut Vec<Row>, flags: &mut Vec<u8>, exact: &mut bool| -> Res<()> {
                        seen.clear(); seen_exact.clear(); dedup_buf.clear(); flags.fill(0); *exact = false;
                        for (i, r) in pre.iter().enumerate() { ctx.tick(i)?; if update_exact_col_flags(r, cols, flags) { *exact = true; } }
                        if !has_rec_distinct { return Ok(()); }
                        if *exact {
                            let mut kept = Vec::with_capacity(pre.len()); let mut steps = 0usize; for r in std::mem::take(pre) {
                                let mut dup = false; for o in seen_exact.iter() {
                                    steps = steps.wrapping_add(1); ctx.tick(steps)?; if rows_eq_col(o, &r, cols) { dup = true; break; }
                                }
                                if !dup { seen_exact.push(r.clone()); kept.push(r); }
                            }
                            *pre = kept;
                        } else {
                            let mut out = Vec::with_capacity(pre.len()); for (i, r) in std::mem::take(pre).into_iter().enumerate() {
                                ctx.tick(i)?; if seen.insert(normalize_row_key(&r, cols)) { out.push(r); }
                            }
                            *pre = out;
                        }
                        dedup_buf.extend(pre.iter().cloned()); Ok(())
                    }; seed_distinct(&mut pre_rows, &bcolls, &mut seen, &mut seen_exact, &mut dedup_rows_buf, &mut col_flags, &mut exact)?;
                    let mut all_rows = pre_rows.clone(); all_rows.extend(post_rows.iter().cloned());
                    let (mut working, mut merged, mut iters) = (all_rows.clone(), false, 0usize);
                    let hit = |n| cte.query.order_by.is_none() && max_need.is_some_and(|m| n >= m); while iters < MAX_RECURSIVE_CTE_ITERS {
                        ctx.check_timeout()?; brk_if!(working.is_empty() || hit(all_rows.len()));
                        let mut sctes = ctes.clone(); sctes.insert(cn.clone(), Arc::new((bcols.clone(), bcolls.clone(), working)));
                        let mut steps = Vec::with_capacity(rbrs.len()); for (dedup, rse) in &rbrs {
                            let step = exec_set_expr((ctx, tx.as_deref_mut(), &sctes), rse.clone(), None).await?;
                            let (bl, sl) = (bcols.len(), step.out.columns.len());
                            ensure!(sl == bl, sem_err!("recursive CTE '{cn}' column count mismatch: {bl} vs {sl}")); steps.push((*dedup, step));
                        }
                        if !merged {
                            merged = true; let orig = bcolls.clone();
                            for (_, s) in &steps { (bcolls, bcoercs) = combine_col_info((&bcolls, &bcoercs), (&s.collations, &s.coercibilities)); }
                            // BUG-80: re-run iteration 0 under fixpoint collations if widened.
                            if bcolls != orig {
                                seed_distinct(&mut pre_rows, &bcolls, &mut seen, &mut seen_exact, &mut dedup_rows_buf, &mut col_flags, &mut exact)?;
                                all_rows = pre_rows.clone(); all_rows.extend(post_rows.iter().cloned()); working = all_rows.clone(); continue;
                            }
                        }
                        iters += 1; let mut next_w = Vec::new(); let mut cmp_steps = 0usize; for (dedup, step) in steps {
                            for r in step.out.rows {
                                cmp_steps = cmp_steps.wrapping_add(1); ctx.tick(cmp_steps)?; let is_new = if !dedup { true } else {
                                    if !exact && update_exact_col_flags(&r, &bcolls, &mut col_flags) {
                                        exact = true; seen.clear(); seen_exact = dedup_rows_buf.clone();
                                    }
                                    let fresh = if exact {
                                        let mut dup = false; for o in seen_exact.iter() {
                                            cmp_steps = cmp_steps.wrapping_add(1); ctx.tick(cmp_steps)?;
                                            if rows_eq_col(o, &r, &bcolls) { dup = true; break; }
                                        }
                                        if !dup { seen_exact.push(r.clone()); }
                                        !dup
                                    } else { seen.insert(normalize_row_key(&r, &bcolls)) }; if fresh { dedup_rows_buf.push(r.clone()); }
                                    fresh
                                }; if is_new { ctx.charge_row(&r)?; all_rows.push(r.clone()); next_w.push(r); }
                            }
                        }
                        working = next_w;
                    }
                    let em = format!("recursive CTE '{cn}' exceeded max depth ({MAX_RECURSIVE_CTE_ITERS})");
                    ensure!(working.is_empty() || hit(all_rows.len()), DbError::QueryLimitExceeded(em));
                    finalize_rows(ctx, &mut all_rows, (&bcols, &bcolls, cte.query.order_by.as_ref(), co, cl))?; (bcols, bcolls, all_rows)
                } else {
                    let mut qout = exec_query((ctx, tx.as_deref_mut(), &ctes), *cte.query).await?; apply_aliases(&mut qout.out.columns)?;
                    (qout.out.columns, qout.collations, qout.out.rows)
                }; ctes.insert(cn, Arc::new((cols, colls, rows)));
            }
            Ok(ctes)
        })
    }
    #[inline(never)]
    fn exec_select_boxed<'a>(env: MutExec<'a>, sel: &'a mut Select, opts: SelOpts<'a>) -> QFut<'a> {
        Box::pin(exec_select(env, sel, opts))
    }
    #[inline(never)]
    fn exec_cte_dml<'a>((ctx, tx, ctes): MutExec<'a>, body: Se) -> QFut<'a> {
        Box::pin(async move {
            let out = match body {
                Se::Insert(Stmt::Insert(ins)) => execute_insert_with_ctes(ctx, need_tx(tx)?, ins, ctes).await?,
                Se::Update(Stmt::Update(u)) => execute_update_with_ctes(ctx, need_tx(tx)?, u, ctes).await?,
                Se::Delete(Stmt::Delete(d)) => execute_delete_with_ctes(ctx, need_tx(tx)?, d, ctes).await?,
                other => return Err(unsup!("query body {other}")),
            };
            Ok(QueryOut { out, collations: Vec::new(), coercibilities: Vec::new() })
        })
    }
    pub(super) fn exec_set_expr<'a>((ctx, mut tx, ctes): MutExec<'a>, body: Se, lm: Option<&'a RowLock>) -> QFut<'a> {
        Box::pin(async move {
            match body {
                Se::Select(mut sel) => Box::pin(exec_select((ctx, tx, ctes), &mut sel, (None, lm, 0, None))).await,
                Se::Query(q) => exec_query((ctx, tx, ctes), *q).await, Se::SetOperation { op, set_quantifier, left, right } => {
                    ctx.check_query_depth()?;
                    let next = ctx.deeper(); let ctx = &next; let mut l = exec_set_expr((ctx, tx.as_deref_mut(), ctes), *left, lm).await?;
                    let r = exec_set_expr((ctx, tx, ctes), *right, lm).await?; let (ll, rl) = (l.out.columns.len(), r.out.columns.len());
                    ensure!(ll == rl, sem_err!("set operation column count mismatch: {ll} vs {rl}"));
                    let is_all = matches!(set_quantifier, SetQuantifier::All);
                    let (ec, eco) = combine_col_info((&l.collations, &l.coercibilities), (&r.collations, &r.coercibilities)); match op {
                        SetOperator::Union => {
                            ctx.check_timeout()?; if !r.out.rows.is_empty() { ctx.qos.try_alloc((r.out.rows.len() as u64).saturating_mul(24))?; }
                            l.out.rows.extend(r.out.rows); if !is_all { dedup_rows(ctx, &mut l.out.rows, &ec)?; }
                        }
                        SetOperator::Intersect | SetOperator::Except => {
                            let keep_in = matches!(op, SetOperator::Intersect); let mut kept = Vec::new();
                            if rows_pair_need_exact(&l.out.rows, &r.out.rows, &ec) {
                                let mut used = vec![false; r.out.rows.len()]; let mut cmp_steps = 0usize;
                                for (i, row) in l.out.rows.into_iter().enumerate() {
                                    ctx.tick(i)?; let mut hit = None; for (j, rr) in r.out.rows.iter().enumerate() {
                                        cmp_steps = cmp_steps.wrapping_add(1); ctx.tick(cmp_steps)?;
                                        if (!is_all || !used[j]) && rows_eq_col(&row, rr, &ec) { hit = Some(j); break; }
                                    }
                                    if let Some(j) = hit && is_all { used[j] = true; }
                                    if hit.is_some() == keep_in { kept.push(row); }
                                }
                            } else {
                                let mut rc: HashMap<Vec<EqKey>, usize> = HashMap::with_capacity(r.out.rows.len());
                                for (i, row) in r.out.rows.into_iter().enumerate() {
                                    ctx.tick(i)?; let rb = approx_row_bytes(&row);
                                    let c = rc.entry(normalize_row_key(&row, &ec)).or_insert(0); if *c == 0 { ctx.charge_mem(rb)?; }
                                    *c += 1;
                                }
                                for (i, row) in l.out.rows.into_iter().enumerate() {
                                    ctx.tick(i)?; let k = normalize_row_key(&row, &ec); let ok = if is_all {
                                        rc.get_mut(&k).filter(|c| **c > 0).map_or(!keep_in, |c| { *c -= 1; keep_in })
                                    } else { rc.contains_key(&k) == keep_in }; if ok { kept.push(row); }
                                }
                            }
                            l.out.rows = kept; if !is_all { dedup_rows(ctx, &mut l.out.rows, &ec)?; }
                        }
                        other => return Err(unsup!("set operation {other:?}")),
                    }
                    (l.collations, l.coercibilities) = (ec, eco); Ok(l)
                }
                other => Err(unsup!("query body {other}")),
            }
        })
    }
    pub(super) fn collect_table_alias_counts(from: &[Twj]) -> AliasMap {
        let mut counts = HashMap::new(); for f in from_factors(from) {
            let key = match f {
                Tf::Table { name, alias, .. } => alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name)),
                Tf::Derived { alias: Some(a), .. } | Tf::JsonTable { alias: Some(a), .. } => ident_name(&a.name),
                _ => continue,
            }; *counts.entry(lc(&key)).or_insert(0) += 1;
        }
        counts
    }
    pub(super) fn collect_select_aliases(sel: &Select) -> StrSet { collect_table_alias_counts(&sel.from).into_keys().collect() }
    pub(super) fn collect_unique_table_aliases_from(from: &[Twj]) -> StrSet {
        collect_table_alias_counts(from).into_iter().filter_map(|(k, c)| (c == 1).then_some(k)).collect()
    }
    // BUG-74: advance post-wildcard output column index accurately across `*` and `t.*`.
    pub(super) fn collect_explicit_alias_map(items: &[Si], scope: &Scope) -> AliasMap {
        let (mut map, mut idx) = (HashMap::new(), 0usize); for it in items {
            match it {
                Si::Wildcard(_) => idx += vis_binds(scope, None).count(),
                Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _) => {
                    idx += vis_binds(scope, Some(&object_name_last(o))).count();
                }
                _ if select_item_expr(it).is_some() => { if let Some((_, a)) = item_alias(it) { map.entry(lc(&a)).or_insert(idx); } idx += 1; }
                _ => {}
            }
        }
        map
    }
    pub(super) fn collect_shadowing_aliases(items: &[Si], scope: &Scope) -> StrSet {
        items.iter().filter_map(item_alias).filter(|(e, a)| {
                !scope.resolve(None, a).ok().is_some_and(|ci| try_resolve_col(e, scope) == Some(ci))
            }).map(|(_, a)| lc(&a)).collect()
    }
    pub(super) fn i128_to_sum_datum(sum: i128) -> D {
        match Decimal::try_from_i128_with_scale(sum, 0) { Ok(d) => D::Decimal(d), Err(_) => D::exact_decimal(bigdecimal::BigDecimal::from(sum)) }
    }
    pub(super) fn and_expr(l: E, r: E) -> E { E::BinaryOp { left: Box::new(l), op: Bo::And, right: Box::new(r) } }
}
pub(super) type GroupOrd<'a> = (Option<&'a [Obe]>, &'a AliasMap);
pub(super) type InScope<'a> = &'a mut InSetScope;
impl<'a> QEnv<'a> {
    #[inline(never)]
    fn fast_vec_group_agg_boxed<'b>(self, sel: &'b Select, group_exprs: &'b [E], ob: Option<&'b OrderBy>, off: usize, lim: OptU) -> BoxFut<'b, Res<Option<QueryOut>>> where 'a: 'b {
        Box::pin(self.fast_vec_group_agg(sel, group_exprs, ob, off, lim))
    }
    #[inline(never)]
    fn fast_single_agg_boxed<'b>(self, sel: &'b Select, lim: OptU) -> BoxFut<'b, Res<Option<QueryOut>>> where 'a: 'b {
        Box::pin(self.fast_single_agg(sel, lim))
    }
    #[inline(never)]
    fn filter_rows_boxed<'b>(self, rows: Vec<Row>, pe: &'b E, scope: &'b Scope) -> BoxFut<'b, Res<Vec<Row>>> where 'a: 'b {
        Box::pin(self.filter_rows(rows, pe, scope))
    }
    #[inline(never)]
    fn has_corr_sq_boxed<'b>(self, expr: &'b E, oa: &'b StrSet) -> BoxFut<'b, bool> where 'a: 'b {
        Box::pin(self.has_corr_sq(expr, oa))
    }
    #[inline(never)]
    fn hoist_uncorr_boxed<'b>(self, expr: E, oa: &'b StrSet, in_s: &'b mut InSetScope) -> BoxFut<'b, Res<E>> where 'a: 'b {
        Box::pin(self.hoist_uncorr(expr, oa, in_s))
    }
    #[inline(never)]
    fn hoist_win_boxed<'b>(self, items: &'b mut [Si], oa: &'b StrSet, in_s: &'b mut InSetScope) -> BoxFut<'b, Res<()>> where 'a: 'b {
        Box::pin(self.hoist_win(items, oa, in_s))
    }
    #[inline(never)]
    fn group_agg_boxed<'b>(self, a: AggIn<'b>, o: GroupOrd<'b>) -> BoxFut<'b, Res<GroupOut>> where 'a: 'b {
        Box::pin(self.group_agg(a, o))
    }
    #[inline(never)]
    fn project_boxed<'b>(self, items: &'b [Si], inp: ProjIn<'b>, oa: &'b StrSet) -> BoxFut<'b, Res<ProjOut>> where 'a: 'b {
        Box::pin(self.project(items, inp, oa))
    }
    afns! {
        /// Fast path for O(1) unfiltered single-table index MIN/MAX.
        async fn fast_single_agg(self, sel: &Select, lim: OptU) -> Res<Option<QueryOut>> {
            ret_if!(sel.selection.is_some());
            if let Tf::Table { index_directives, .. } = &sel.from[0].relation && !index_directives.is_empty() {
                return Ok(None);
            }
            let Some((schema, alias_name)) = self.0.base_table(self.1, &sel.from[0].relation, self.2).await?
            else { return Ok(None); }; let scope = table_scope(&schema, alias_name.as_deref());
            let (mut cols, mut ocols, mut ops) = (Vec::new(), Vec::new(), Vec::new()); for item in &sel.projection {
                let (Some(E::Function(f)), Some(name)) = (select_item_expr(item), select_item_name(item)) else { return Ok(None); };
                ret_if!(f.over.is_some() || f.filter.is_some() || !matches!(&f.args, FunctionArguments::List(l) if l.args.len() == 1));
                let is_max = match obj_uc(&f.name).as_str() { "MIN" => false, "MAX" => true, _ => return Ok(None) };
                let Some(ci) = fn_arg_exprs(&f.args).into_iter().next().and_then(|ae| try_resolve_col(ae, &scope))
                else { return Ok(None); }; ret_if!(!is_covering_lossless_col(&schema.columns[ci]));
                ops.push((ci, is_max)); ocols.push(schema.columns[ci].collation); cols.push(col_meta(name, "ANY"));
            }
            ret_if!(ops.is_empty()); let (max_scan, scan_ts) = (self.0.max_scan(), resolve_scan_ts(self.0, self.1, false));
            let pk0 = (!schema.has_implicit_rowid).then(|| schema.pk_col_indices().first().copied()).flatten();
            let mut row = Vec::with_capacity(ops.len()); for &(ci, is_max) in &ops {
                check_scan_limit(1, max_scan)?; let (pfx, s, e) = if pk0 == Some(ci) {
                    let p = self.0.row_pfx(schema.table_id); let end = pend(&p); (p.clone(), p, end)
                } else if let Some(idx) = schema.indexes.iter().find(|i| {
                    i.state == Is::Ready && i.visible && matches!(i.kind, Ik::BTree) && !i.has_desc() && !i.has_prefix()
                        && unique_btree_null_complete(&schema, i, 1)
                        && i.columns.first().and_then(|c| schema.column_index(c)) == Some(ci)
                }) {
                    let p = encode_index_prefix(self.0.tid(), schema.table_id, idx.index_id);
                    let (lo, hi) = prefixed_range_bounds(&p, &[], &Rb::Excluded(D::Null), &Rb::Unbounded); (p, lo, hi)
                } else { return Ok(None); }; let kvs = self.0.scan_ord(self.1, (&s, &e), scan_ts, (Some(1), is_max)).await?;
                row.push(match kvs.first() { Some((k, _)) => decode_datum_memcomparable(&k[pfx.len()..])?.0, None => D::Null });
            }
            let rows = if lim != Some(0) { vec![row] } else { Default::default() };
            Ok(Some(QueryOut::new(cols, rows, ocols, vec![Coerc::Column; ops.len()], self.0.snapshot_lsn)))
        }
        /// Vectorized PAX + ZoneMap + raw-byte prefilter fast path for local single-table
        /// aggregates and `GROUP BY` queries (bypassing row materialization & async `AggCtx`).
        async fn fast_vec_group_agg(self, sel: &Select, group_exprs: &[E], ob: Option<&OrderBy>, off: usize, lim: OptU) -> Res<Option<QueryOut>> {
            ret_if!(self.1.is_some_and(|t| !t.write_buffer.is_empty()));
            ret_if!(crate::expr::pad_char_to_full_length());
            if let Tf::Table { index_directives, .. } = &sel.from[0].relation && !index_directives.is_empty() {
                return Ok(None);
            }
            ret_if!(sel.having.as_ref().is_some_and(|h| expr_has_subquery(h) || crate::expr::has_explicit_collate(h)));
            ret_if!(ob.is_some_and(|o| matches!(&o.kind, sqlparser::ast::OrderByKind::Expressions(es) if es.iter().any(|x| expr_has_subquery(&x.expr)))));
            let Some((schema, alias_name)) = self.0.base_table(self.1, &sel.from[0].relation, self.2).await? else { return Ok(None); };
            ret_if!(schema.columns.iter().any(|c| c.generated.as_ref().is_some_and(|g| !g.stored)));
            let eff_rel = alias_name.as_deref().unwrap_or(&schema.name);
            let ap = choose_access_path_for(&schema, Some(eff_rel), sel.selection.as_ref());
            let (sk, ek) = match &ap {
                Ap::TableScan => {
                    let p = self.0.row_pfx(schema.table_id);
                    let e = pend(&p);
                    (p, e)
                }
                Ap::PkRangeScan { eq_prefix, low, high } => {
                    let p = self.0.row_pfx(schema.table_id);
                    prefixed_range_bounds(&p, eq_prefix, low, high)
                }
                _ => return Ok(None),
            };
            let scope = table_scope(&schema, alias_name.as_deref());
            let rge = if group_exprs.is_empty() {
                Vec::new()
            } else {
                resolve_group_by_exprs(group_exprs, &sel.projection, &scope)?
            };
            if crate::expr::only_full_group_by() {
                let pexprs: Vec<E> = sel.projection.iter().filter_map(select_item_expr).cloned().collect();
                let mut fd_cols = HashSet::new();
                if !schema.has_implicit_rowid && !schema.primary_key.is_empty() {
                    let pk_indices = schema.pk_col_indices();
                    let g_set: HashSet<usize> = rge.iter().filter_map(|g| try_resolve_col(g, &scope)).collect();
                    if pk_indices.iter().all(|pi| g_set.contains(pi)) {
                        for i in 0..schema.columns.len() { fd_cols.insert(i); }
                    }
                }
                validate_only_full_group_by(sel, &rge, &pexprs, order_by_exprs(ob), &scope, &fd_cols)?;
            }
            let mut bound_sel = sel.clone();
            bound_sel.group_by = GroupByExpr::Expressions(rge, Vec::new());
            if let Some(ref hv) = bound_sel.having {
                bound_sel.having = Some(resolve_select_aliases(hv, &sel.projection, &scope, true, "HAVING")?);
            }
            let Some(plan) = crate::dist_plan::build_partial_agg_plan_for_select(
                self.0.database, &schema.name, alias_name.clone(), &bound_sel, ob, off, lim,
            )? else { return Ok(None); };
            // Verify every non-agg identifier in HAVING resolves to a group key or projected alias;
            // otherwise fall back to `group_agg` cleanly.
            if let Some(ref hv) = bound_sel.having {
                let mut ok = true;
                let mut check_hv = |e: &E| -> DbResult<bool> {
                    if let E::Function(f) = e && crate::dist_plan::parse_agg_op(f).is_some() {
                        return Ok(false);
                    }
                    match e {
                        E::Identifier(id) => {
                            let hit = plan.projection_order.iter().any(|(_, _, n)| eq_ci(n, &id.value))
                                || plan.group_out_names.iter().any(|n| eq_ci(n, &id.value));
                            if !hit { ok = false; }
                        }
                        E::CompoundIdentifier(ids) if ids.len() == 2 => {
                            let hit = eq_ci(&ids[0].value, eff_rel)
                                && plan.group_out_names.iter().any(|n| eq_ci(n, &ids[1].value));
                            if !hit { ok = false; }
                        }
                        E::CompoundIdentifier(_) => { ok = false; }
                        _ => {}
                    }
                    Ok(ok)
                };
                let _ = expr_visit_no_subquery_mut(&mut hv.clone(), &mut |sub| check_hv(sub));
                ret_if!(!ok);
            }
            let Some(vec_prog) = crate::vec_batch::try_compile_vec_agg(&schema, &plan) else { return Ok(None); };

            let scan_ts = resolve_scan_ts(self.0, self.1, false);
            if let Some(t) = self.1 { t.observe_read_ts(scan_ts); }
            let max_scan = self.0.max_scan();
            let mut budget = crate::dist_cell::CellBudget::from_qos(self.0.qos);
            let mut worker = crate::vec_batch::VecAggWorker::new(&vec_prog, &schema, &plan);
            let scan_res: Res<crate::partial_agg::PartialAggBatch> = async {
                if sk < ek {
                    let zps = crate::vec_batch::raw_preds_to_zone_preds(&vec_prog.raw_preds.preds);
                    let approx = self.0.engine.approx_range_entries(&sk, &ek);
                    let zm_cnt = Arc::new(std::sync::atomic::AtomicU64::new(0));
                    let scan_opts = simpledb_storage::ScanOpts {
                        bypass_cache: approx >= 32_768,
                        zone_preds: (!zps.is_empty()).then(|| Arc::from(zps)),
                        zonemap_blocks_skipped: Some(zm_cnt.clone()),
                        unordered: true,
                        col_mask: None,
                    };
                    let used_pax = self.0.engine.try_visit_pax_or_kv_opts(&sk, &ek, scan_ts, &scan_opts, None, &mut |item| {
                        match item {
                            simpledb_storage::PaxOrKv::Pax(pax, vis_rows) => {
                                worker.feed_pax_block(pax, vis_rows, &mut budget)?;
                            }
                            simpledb_storage::PaxOrKv::Kv(_uk, val_bytes, _) => {
                                worker.feed_raw(val_bytes, &mut budget)?;
                            }
                        }
                        check_scan_limit(worker.rows_scanned as usize, max_scan)?;
                        Ok(true)
                    }).await?;
                    if !used_pax {
                        self.0.scoped.visit_puts(&sk, &ek, scan_ts, &mut |_k, v| {
                            worker.feed_raw(v, &mut budget)?;
                            check_scan_limit(worker.rows_scanned as usize, max_scan)?;
                            Ok(true)
                        }).await?;
                    }
                    let skp = zm_cnt.load(std::sync::atomic::Ordering::Relaxed);
                    if skp > 0 {
                        self.0.qos.profile().scan_blocks_skipped_zonemap.fetch_add(skp, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                worker.finish(&mut budget)
            }.await;
            let batch = match scan_res {
                Ok(b) => {
                    budget.release_partition();
                    b
                }
                Err(DbError::DataOutOfRange(_) | DbError::Unsupported(_)) => {
                    budget.release_partition();
                    return Ok(None);
                }
                Err(e) => {
                    budget.release_partition();
                    return Err(e);
                }
            };
            let mut merger = crate::partial_agg::PartialAggMerger::new_with_qos(&plan, Some(&schema), self.0.qos)?;
            merger.push_batch(batch)?;
            let out = merger.finish_local_sql(self.0.lsn(self.1))?;
            let mut colls = Vec::with_capacity(sel.projection.len());
            let mut coercs = Vec::with_capacity(sel.projection.len());
            for item in &sel.projection {
                let (c, co) = select_item_expr(item).map_or((Coll::Utf8mb4Bin, Coerc::Default), |e| expr_collation_info(e, &scope));
                colls.push(c);
                coercs.push(co);
            }
            Ok(Some(QueryOut { out, collations: colls, coercibilities: coercs }))
        }
        pub(super) async fn plan_where_unnest(self, conjunct: &E, outer_scope: &Scope) -> Option<UnnestSpec> {
            let mut cols_by_ptr: HashMap<usize, StrSet> = HashMap::new(); let sqs: Vec<&Query> = match conjunct {
                E::Exists { subquery, .. } | E::In { target: InTarget::Subquery(subquery),.. } => vec![subquery],
                E::BinaryOp { left, right, .. } => [right.as_ref(), left.as_ref()].into_iter()
                    .filter_map(|s| match s { E::Subquery(sq) => Some(&**sq), _ => None }).collect(),
                _ => Vec::new(),
            }; let empty = HashMap::new(); for sq in sqs {
                if let Se::Select(isel) = &*sq.body {
                    let key = (&**isel) as *const Select as usize; cols_by_ptr.insert(key, self.from_cols(&isel.from, &empty, 0).await);
                }
            }
            try_plan_where_unnest(conjunct, outer_scope, &|isel| { cols_by_ptr.get(&(isel as *const Select as usize)).cloned().unwrap_or_default() })
        }
        pub(super) async fn filter_rows(self, mut rows: Vec<Row>, pe: &E, scope: &Scope) -> Res<Vec<Row>> {
            use UnnestSpec as Us;
            let apply_plain = |rows: Vec<Row>, expr: &E| -> Res<Vec<Row>> {
                let (fp, mut f) = (CompiledPred::try_compile(expr, scope), Vec::with_capacity(rows.len()));
                for (i, r) in rows.into_iter().enumerate() { self.0.tick(i)?; if eval_opt_pred(fp.as_ref(), Some(expr), &r, scope)? { f.push(r); } }
                Ok(f)
            };
            if crate::expr::expr_has_get_lock(pe) {
                let mut f = Vec::with_capacity(rows.len());
                for r in rows {
                    self.0.check_timeout()?;
                    if self.eval_pred(pe, &r, scope).await? { f.push(r); }
                }
                return Ok(f);
            }
            ret_if!(!expr_has_subquery(pe) => apply_plain(rows, pe));
            let (mut conjuncts, mut sq_conjs) = (Vec::new(), Vec::new()); collect_top_and_conjuncts(pe, &mut conjuncts); for c in conjuncts {
                if expr_has_subquery(c) { sq_conjs.push(c); } else { rows = apply_plain(rows, c)?; ret_if!(rows.is_empty() => Ok(rows)); }
            }
            ret_if!(sq_conjs.is_empty() || rows.is_empty() => Ok(rows));
            let outer_aliases: StrSet = scope.bindings.iter().filter_map(|b| b.table_alias.as_deref().map(lc)).collect();
            let (mut in_sets, mut remaining) = (InSetScope::new(), Vec::new()); for c in sq_conjs {
                if !expr_has_conditional_subquery(c) {
                    if !self.has_corr_sq(c, &outer_aliases).await {
                        let mat = self.mat_sq(c.clone(), None, &mut in_sets).await?; rows = apply_plain(rows, &mat)?;
                        ret_if!(rows.is_empty() => Ok(rows)); continue;
                    }
                    if let Some(spec) = self.plan_where_unnest(c, scope).await {
                        let (inner_q, check_in, corr_eqs) = match &spec {
                            Us::Exists { corr_eqs, inner_query, .. }
                            | Us::ScalarAggCmp { corr_eqs, inner_query, .. } => (inner_query, false, corr_eqs),
                            Us::InSubquery { corr_eqs, inner_query, .. } => (inner_query, true, corr_eqs),
                        };
                        self.0.check_query_depth()?;
                        let iq = self.exec_ro(inner_q.clone()).await?; if !has_json_corr_values(&rows, &iq.out.rows, corr_eqs, check_in) {
                            let r = std::mem::take(&mut rows); let res = match spec {
                                Us::Exists { negated, corr_eqs,.. } => Ok(apply_exists_unnest(r, negated, &corr_eqs, iq.out.rows, &iq.collations, self.0.qos)?),
                                Us::InSubquery { negated, lhs_expr, corr_eqs,.. } => apply_in_unnest(
                                    r, scope, negated, &lhs_expr, &corr_eqs, iq.out.rows, &iq.collations, &iq.coercibilities, self.0.qos,
                                )?, Us::ScalarAggCmp { lhs_expr, op, kind, corr_eqs, subquery_on_left,.. } => Ok(apply_scalar_agg_cmp_unnest(
                                    r, scope, &lhs_expr, &op, kind, subquery_on_left, &corr_eqs, iq.out.rows,
                                    &iq.collations, &iq.coercibilities, self.0.qos,
                                )?),
                            }; match res { Ok(f) => { rows = f; ret_if!(rows.is_empty() => Ok(rows)); continue; } Err(orig) => rows = orig }
                        }
                    }
                }
                remaining.push(c);
            }
            for rem in remaining {
                let mut f = Vec::with_capacity(rows.len());
                for r in rows { self.0.check_timeout()?; if self.eval_pred(rem, &r, scope).await? { f.push(r); } }
                rows = f; ret_if!(rows.is_empty() => Ok(rows));
            }
            Ok(rows)
        }
        pub(super) async fn hoist_uncorr(self, expr: E, oa: &StrSet, in_s: &mut InSetScope) -> Res<E> {
            if expr_has_subquery(&expr) && !expr_has_conditional_subquery(&expr) && !Box::pin(self.has_corr_sq(&expr, oa)).await
            { self.mat_sq(expr, None, in_s).await } else { Ok(expr) }
        }
        async fn hoist_win(self, items: &mut [Si], oa: &StrSet, in_s: &mut InSetScope) -> Res<()> {
            for item in items {
                if let Some(e) = select_item_expr_mut(item) && expr_has_window(e) && expr_has_subquery(e)
                { let orig = std::mem::replace(e, null_expr()); *e = self.hoist_uncorr(orig, oa, in_s).await?; }
            }
            Ok(())
        }
    }
}
items! {
    pub(super) type FinRows = (Vec<Row>, Option<(Vec<Vec<D>>, Vec<Coll>)>);
    pub(super) type FinCtx<'a> = (&'a Scope, Option<&'a [Row]>, &'a Scope, &'a [Coll], &'a AliasMap);
}
fns! {
    pub(super) fn expr_all_idents_in_scope(e: &E, sc: &Scope) -> bool {
        let mut ok = true; let _ = crate::expr::expr_visit_no_subquery_mut(&mut e.clone(), &mut |sub| {
            match sub {
                E::Identifier(id) if sc.resolve(None, &id.value).is_err() => { ok = false; return Ok(false); }
                E::CompoundIdentifier(ids) if ids.len() >= 2 && sc.resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value).is_err() =>
                { ok = false; return Ok(false); }
                _ => {}
            }
            Ok(true)
        }); ok
    }
    pub(super) fn finish_sel_rows(ctx: &Ctx<'_>, oe: Option<&[Obe]>, r: FinRows, c: FinCtx<'_>, pg: Page) -> Res<Vec<Row>> {
        let ((mut proj_rows, pre_keys), (fs, from_rows, os, ocols, al), (dist, off, lim)) = (r, c, pg); let Some(oe) = oe else {
            if dist { dedup_rows(ctx, &mut proj_rows, ocols)?; }
            apply_offset_limit(&mut proj_rows, off, lim); return Ok(proj_rows);
        }; validate_order_by_positions(oe, os.bindings.len())?; let alias_pos = |e: &E| {
            order_pos(e).and_then(|p| p.checked_sub(1)).or_else(|| match e { E::Identifier(id) => al.get(&lc(&id.value)).copied(), _ => None })
        }; let (pre_rows, pre_colls) = match pre_keys { Some((ks, kc)) => (Some(ks), Some(kc)), None => (None, None) };
        let cols_ci: Vec<_> = match pre_colls {
            Some(kc) => kc, None => oe.iter().map(|o| {
                if let Some(i) = alias_pos(&o.expr) { return ocols.get(i).copied().unwrap_or(Coll::Utf8mb4Bin); }
                if let E::Identifier(id) = &o.expr {
                    if let Ok(ci) = fs.resolve(None, &id.value) { return fs.bindings.get(ci).map_or(Coll::Utf8mb4Bin, |b| b.collation); }
                    if let Some(ci) = os.bindings.iter().position(|b| eq_ci(&b.col_name, &id.value)) {
                        return ocols.get(ci).copied().unwrap_or(Coll::Utf8mb4Bin);
                    }
                }
                if expr_all_idents_in_scope(&o.expr, fs) { expr_collation(&o.expr, fs) } else { expr_collation(&o.expr, os) }
            }).collect(),
        }; let cell = |r: &Row, i| Ok(r.get(i).cloned().unwrap_or(D::Null)); let mut keyed: Vec<(Row, Vec<D>)> = match pre_rows {
            Some(ks) => proj_rows.into_iter().zip(ks).collect(), None => proj_rows.into_iter().enumerate().map(|(i, pr)| {
                    ctx.tick(i)?; let fr = from_rows.map_or(&pr, |frs| &frs[i]); let ks = oe.iter().map(|o| {
                            if let Some(pi) = alias_pos(&o.expr) { return cell(&pr, pi); }
                            if let E::Identifier(id) = &o.expr {
                                if let Ok(ci) = fs.resolve(None, &id.value) { return cell(fr, ci); }
                                if let Some(ci) = os.bindings.iter().position(|b| eq_ci(&b.col_name, &id.value))
                                { return cell(&pr, ci); }
                            }
                            eval_expr(&o.expr, fr, fs).or_else(|_| eval_expr(&o.expr, &pr, os))
                        }).collect::<Res<Vec<_>>>()?;
                    ctx.charge_row(&ks)?; Ok((pr, ks))
                }).collect::<Res<Vec<_>>>()?,
        }; if dist { dedup_by(ctx, &mut keyed, ocols, |(r, _)| r)?; }
        ctx.check_timeout()?; let dirs = order_dirs(oe); topn_sort(&mut keyed, off, lim, |a, b| { cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci) });
        let mut out: Vec<Row> = keyed.into_iter().map(|(r, _)| r).collect(); apply_offset_limit(&mut out, off, lim); Ok(out)
    }
}
pub(super) type SelOpts<'a> = (Option<&'a OrderBy>, Option<&'a RowLock>, usize, OptU);
#[inline(never)]
fn rewrite_select_defaults_boxed<'a>(
    ctx: &'a Ctx<'a>,
    tx: OptTx<'a>,
    ctes: &'a CteMap,
    sel: &'a mut Select,
) -> BoxFut<'a, Res<()>> {
    Box::pin(rewrite_select_defaults(ctx, tx, ctes, sel))
}
#[inline(never)]
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn exec_select_agg_win_boxed<'a>(
    ctx: &'a Ctx<'a>,
    qe: &'a QEnv<'a>,
    sel: &'a Select,
    rge: &'a [E],
    with_rollup: bool,
    rows: &'a [Row],
    scope: &'a Scope,
    oe: Option<&'a [Obe]>,
    oa: &'a HashSet<String>,
    exp_al: &'a HashMap<String, usize>,
    in_sets: &'a mut InSetScope,
    page: (bool, usize, OptU),
) -> BoxFut<'a, Res<(Vec<ColumnMeta>, Vec<Row>, Vec<Coll>, Vec<Coerc>)>> {
    Box::pin(exec_select_agg_win(ctx, qe, sel, rge, with_rollup, rows, scope, oe, oa, exp_al, in_sets, page))
}
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn enrich_select_columns_boxed<'a>(
    ctx: &'a Ctx<'a>,
    tx: OptTx<'a>,
    ctes: &'a CteMap,
    sel: &'a Select,
    scope: &'a Scope,
    col_types: &'a [Dt],
    columns: &'a mut [ColumnMeta],
    out_colls: &'a [Coll],
) -> BoxFut<'a, ()> {
    Box::pin(enrich_select_columns(ctx, tx, ctes, sel, scope, col_types, columns, out_colls))
}
afns! {
    pub(super) async fn exec_select(m: MutExec<'_>, sel: &mut Select, o: SelOpts<'_>) -> Res<QueryOut> {
        let ((ctx, mut tx, ctes), (ob, lm, off, lim)) = (m, o); for (bad, msg) in [
            (sel.into.is_some(), "SELECT ... INTO is not supported"),
            (sel.qualify.is_some(), "QUALIFY clause is not supported"), (sel.top.is_some(), "TOP clause is not supported"),
            (sel.prewhere.is_some(), "PREWHERE clause is not supported"),
        ] { ensure!(!bad, unsup!("{msg}")); }
        let mut resolved_ob = ob.cloned();
        if !sel.named_window.is_empty() {
            resolve_named_windows(sel, resolved_ob.as_mut())?;
        }
        // Support `DEFAULT(col)` in SELECT queries over base tables.
        let has_default_fn = sel.projection.iter().filter_map(select_item_expr)
            .chain(sel.selection.iter())
            .chain(sel.having.iter())
            .any(|e| expr_any_no_subquery(e, &|sub| matches!(sub, E::Function(f) if eq_ci(&object_name_last(&f.name), "DEFAULT"))));
        if has_default_fn && !sel.from.is_empty() {
            rewrite_select_defaults_boxed(ctx, tx.as_deref(), ctes, sel).await?;
        }
        let ob = resolved_ob.as_ref();
        let (group_exprs, with_rollup) = match &sel.group_by {
            GroupByExpr::Expressions(e, mods) if mods.is_empty() => (e.clone(), false),
            GroupByExpr::Expressions(e, mods) if mods.len() == 1 && matches!(mods[0], sqlparser::ast::GroupByWithModifier::Rollup) => (e.clone(), true),
            GroupByExpr::Expressions(_, mods) => { return Err(unsup!("GROUP BY modifiers ({mods:?}) are not supported")); }
            GroupByExpr::All(_) => return Err(unsup!("GROUP BY ALL is not supported")),
        }; let (mut in_sets, oa, mut has_corr_where) = (InSetScope::new(), collect_select_aliases(sel), false);
        let qe = QEnv(ctx, tx.as_deref(), ctes); if let Some(mut we) = sel.selection.take() {
            if expr_has_subquery(&we) {
                has_corr_where = expr_has_conditional_subquery(&we) || qe.has_corr_sq_boxed(&we, &oa).await;
                if !has_corr_where { we = qe.mat_sq(we, None, &mut in_sets).await?; }
            }
            sel.selection = Some(we);
        }
        if let Some(mut hv) = sel.having.take() {
            if !expr_contains_agg(&hv) { hv = qe.hoist_uncorr_boxed(hv, &oa, &mut in_sets).await?; }
            sel.having = Some(hv);
        }
        let (oe, single_from) = (order_by_exprs(ob), sel.from.len() == 1 && sel.from[0].joins.is_empty());
        let is_agg = !group_exprs.is_empty() || has_aggregate_in_projection(&sel.projection) || sel.having.as_ref().is_some_and(expr_contains_agg)
            || oe.is_some_and(|es| es.iter().any(|o| expr_contains_agg(&o.expr)));
        let has_win = projection_has_window(&sel.projection);
        let has_proj_sq = sel.projection.iter().any(|i| select_item_expr(i).is_some_and(expr_has_subquery));
        let fast_ok = is_agg && single_from && lm.is_none() && group_exprs.is_empty() && sel.having.is_none() && sel.distinct.is_none()
            && !(has_win || has_corr_where || has_proj_sq) && ob.is_none() && off == 0;
        if fast_ok && let Some(fast) = qe.fast_single_agg_boxed(sel, lim).await? { return Ok(fast); }
        let vec_agg_ok = is_agg && single_from && lm.is_none() && !with_rollup && sel.distinct.is_none()
            && sel.having.as_ref().is_none_or(|h| !expr_has_subquery(h) && !crate::expr::has_explicit_collate(h))
            && !(has_win || has_corr_where || has_proj_sq);
        if vec_agg_ok && let Some(fast) = qe.fast_vec_group_agg_boxed(sel, &group_exprs, ob, off, lim).await? { return Ok(fast); }
        let simple = !(is_agg || has_win || has_corr_where || has_proj_sq || sel.having.is_some() || sel.distinct.is_some());
        let (can_push, raw_cap) = (single_from && simple, lim.map(|l| off.saturating_add(l)));
        let early_lim = (can_push && ob.is_none()).then_some(raw_cap).flatten();
        let jlim_ok = sel.from.len() == 1 && !sel.from[0].joins.is_empty() && simple && ob.is_none()
            && lm.is_none() && sel.selection.as_ref().is_none_or(|w| !expr_has_subquery(w));
        let join_lim = jlim_ok.then_some(raw_cap).flatten(); let order_hint = oe.filter(|_| can_push && lm.is_none()).map(|e| (e, raw_cap));
        let ((mut rows, mut scope, mut col_types), filter_applied, order_sat) = if sel.from.is_empty() {
            ((vec![Vec::new()], Scope::default(), Vec::new()), false, false)
        } else {
            let (star, refs) = collect_select_ref_exprs(sel, ob); let fc = FromCtx(ctx, lm, Some((star, &refs)), ctes);
            fc.eval_from_boxed(tx.as_deref_mut(), sel, (early_lim, join_lim, order_hint)).await?
        }; let qe = QEnv(ctx, tx.as_deref(), ctes);
        if !filter_applied && let Some(pe) = sel.selection.as_ref() { rows = qe.filter_rows_boxed(rows, pe, &scope).await?; }
        if let Some(hv) = sel.having.as_ref() { sel.having = Some(resolve_select_aliases(hv, &sel.projection, &scope, is_agg, "HAVING")?); }
        if !is_agg && let Some(hv) = sel.having.as_ref() { rows = qe.filter_rows_boxed(rows, hv, &scope).await?; }
        let rge = match group_exprs.is_empty() { true => Vec::new(), false => resolve_group_by_exprs(&group_exprs, &sel.projection, &scope)? };
        if is_agg && (!rows.is_empty() || rge.is_empty()) && let Some(hv) = sel.having.take()
        { sel.having = Some(qe.hoist_uncorr_boxed(hv, &oa, &mut in_sets).await?); }
        if has_win && !is_agg {
            qe.hoist_win_boxed(&mut sel.projection, &oa, &mut in_sets).await?;
            evaluate_windows(&mut sel.projection, &mut rows, &mut scope, &mut col_types, ctx.qos)?;
        }
        let distinct = match &sel.distinct {
            None | Some(Distinct::All) => false, Some(Distinct::Distinct) => true, Some(o) => return Err(unsup!("SELECT {o:?} is not supported")),
        }; let eff_ord = (!order_sat).then_some(oe).flatten();
        let (exp_al, page) = (collect_explicit_alias_map(&sel.projection, &scope), (distinct, off, lim));
        let (mut columns, out_rows, out_colls, out_coercs) = if is_agg && has_win {
            exec_select_agg_win_boxed(ctx, &qe, sel, &rge, with_rollup, &rows, &scope, oe, &oa, &exp_al, &mut in_sets, page).await?
        } else if is_agg {
            let (c, or, os, ocoercs, okeys) = qe.group_agg_boxed((sel, &rge, with_rollup, &rows, &scope), (oe, &exp_al)).await?; let ocols = scope_colls(&os);
            let res = finish_sel_rows(ctx, okeys.as_ref().and(oe), (or, okeys), (&scope, None, &os, &ocols, &exp_al), page)?; (c, res, ocols, ocoercs)
        } else {
            let (in_r, pre_r) = if eff_ord.is_some() { (Cow::Borrowed(rows.as_slice()), Some(rows.as_slice())) } else { (Cow::Owned(rows), None) };
            let (c, pr, os, ocoercs) = qe.project_boxed(&sel.projection, (in_r, &scope, &col_types), &oa).await?;
            let ocols = scope_colls(&os); let res = finish_sel_rows(ctx, eff_ord, (pr, None), (&scope, pre_r, &os, &ocols, &exp_al), page)?;
            (c, res, ocols, ocoercs)
        };
        enrich_select_columns_boxed(ctx, tx.as_deref(), ctes, sel, &scope, &col_types, &mut columns, &out_colls).await;
        Ok(QueryOut::new(columns, out_rows, out_colls, out_coercs, ctx.snapshot_lsn))
    }
    async fn rewrite_select_defaults(ctx: &Ctx<'_>, tx: OptTx<'_>, ctes: &CteMap, sel: &mut Select) -> Res<()> {
        let mut tbl_schemas: Vec<(Option<String>, ArcSchema)> = Vec::new();
        for f in from_factors(&sel.from) {
            if let Tf::Table { name, alias, .. } = f
                && is_info_schema_name(ctx, name).is_none()
                && let Ok((db, tn)) = resolve_db_and_table(ctx.database, name)
            {
                // Match `load_factor` precedence: unqualified CTE > temp table > authorized base table.
                if name.0.len() == 1 && ctes.contains_key(&lc(&tn)) {
                    continue;
                }
                let al = alias.as_ref().map(|a| ident_name(&a.name));
                if ctx.view_depth == 0 && let Some(ts) = crate::session::get_temp_table_schema(&db, &tn) {
                    tbl_schemas.push((al, Arc::new(ts)));
                } else if check_not_internal_gidx(&tn).is_ok()
                    && ctx.priv_check(&db, Some(&tn), P::Select).is_ok()
                    && let Ok(Some(s)) = ctx.table_arc_at(&db, &tn, tx).await
                {
                    tbl_schemas.push((al, s));
                }
            }
        }
        if !tbl_schemas.is_empty() {
            let srefs: Vec<(Option<&str>, &Schema)> = tbl_schemas.iter().map(|(a, s)| (a.as_deref(), s.as_ref())).collect();
            for item in &mut sel.projection {
                if let Some(e) = select_item_expr_mut(item) { rewrite_default_fn_multi(e, &srefs)?; }
            }
            if let Some(we) = &mut sel.selection { rewrite_default_fn_multi(we, &srefs)?; }
            if let Some(hv) = &mut sel.having { rewrite_default_fn_multi(hv, &srefs)?; }
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    async fn exec_select_agg_win(
        ctx: &Ctx<'_>,
        qe: &QEnv<'_>,
        sel: &Select,
        rge: &[E],
        with_rollup: bool,
        rows: &[Row],
        scope: &Scope,
        oe: Option<&[Obe]>,
        oa: &HashSet<String>,
        exp_al: &HashMap<String, usize>,
        in_sets: &mut InSetScope,
        page: (bool, usize, OptU),
    ) -> Res<(Vec<ColumnMeta>, Vec<Row>, Vec<Coll>, Vec<Coerc>)> {
        let (mut extra_aggs, mut post_proj, mut agg_sel) = (Vec::new(), sel.projection.clone(), sel.clone());
        // BUG-35: Replace window-bearing items with NULL placeholders during aggregation.
        let win_flags: Vec<bool> = post_proj.iter_mut().zip(&mut agg_sel.projection).map(|(pi, ai)| {
                let w = select_item_expr_mut(pi).is_some_and(|e| {
                    let w = expr_has_window(e); if w { extract_aggs_for_window(e, &mut extra_aggs); }
                    w
                }); if w { *ai = Si::UnnamedExpr(null_expr()); }
                w
            }).collect();
        let mut eff_ov = oe.map(|x| x.to_vec()); eff_ov.iter_mut().flatten().for_each(|o| extract_aggs_for_window(&mut o.expr, &mut extra_aggs));
        agg_sel.projection.extend(extra_aggs.into_iter().map(|(n, expr)| Si::ExprWithAlias { expr, alias: Ident::new(n) }));
        let (mut grp_exprs, mut grp_col_cis) = (Vec::new(), Vec::new()); for (gi, ge) in rge.iter().enumerate() {
            if let Some(ge_ci) = try_resolve_col(ge, scope) && let Some(b) = scope.bindings.get(ge_ci)
            {
                grp_col_cis.push((ge_ci, b.col_name.clone())); let in_proj = sel.projection.iter().any(|it| match it {
                    Si::UnnamedExpr(pe) => try_resolve_col(pe, scope) == Some(ge_ci), Si::ExprWithAlias { expr: pe, alias } => {
                        try_resolve_col(pe, scope) == Some(ge_ci) && eq_ci(&ident_name(alias), &b.col_name)
                    }
                    _ => false,
                }); if !in_proj { agg_sel.projection.push(Si::UnnamedExpr(ge.clone())); }
            } else {
                let synth = format!("__grp_key_{gi}"); agg_sel.projection.push(Si::ExprWithAlias { expr: ge.clone(), alias: Ident::new(&synth) });
                grp_exprs.push((synth, ge.clone()));
            }
        }
        if !grp_exprs.is_empty() {
            let rewrite_ge = |expr: &mut E| {
                let _ = expr_visit_no_subquery_mut(expr, &mut |sub| {
                    if let Some((synth, _)) = grp_exprs.iter().find(|(_, ge)| sub == ge) {
                        *sub = E::Identifier(Ident::new(synth)); return Ok(false);
                    }
                    Ok(true)
                });
            }; for (pi, &w) in post_proj.iter_mut().zip(&win_flags) { if w && let Some(e) = select_item_expr_mut(pi) { rewrite_ge(e); } }
            for o in eff_ov.iter_mut().flatten() { rewrite_ge(&mut o.expr); }
        }
        let (c, mut or, mut os, orig_coercs, _) = Box::pin(qe.group_agg((&agg_sel, rge, with_rollup, rows, scope), (None, exp_al))).await?;
        for (i, (&w, it)) in win_flags.iter().zip(&sel.projection).enumerate() {
            if let Si::ExprWithAlias { expr: pe, alias } = it && let Some(sb) = try_resolve_col(pe, scope).and_then(|ci| scope.bindings.get(ci))
                && eq_ci(&ident_name(alias), &sb.col_name) && let Some(ob) = os.bindings.get_mut(i) && ob.table_alias.is_none()
            { ob.table_alias = sb.table_alias.clone(); }
            if !w && let Some(cm) = c.get(i) {
                let synth = format!("__grp_out_{i}"); if let Si::ExprWithAlias { expr: pe, alias } = it
                    && grp_col_cis.iter().any(|(gci, gn)| { eq_ci(&ident_name(alias), gn) && try_resolve_col(pe, scope) != Some(*gci) })
                    && let Some(ob) = os.bindings.get_mut(i)
                { ob.col_name = synth.clone(); } else {
                    let col = os.bindings.get(i).map_or(Coll::Utf8mb4Bin, |b| b.collation);
                    os.bindings.push(col_bind(None, synth.clone(), i, col));
                }
                post_proj[i] = Si::ExprWithAlias { expr: E::Identifier(Ident::new(synth)), alias: Ident::new(&cm.name) };
            }
        }
        Box::pin(qe.hoist_win(&mut post_proj, oa, in_sets)).await?; let mut pt = vec![Dt::Double; c.len()];
        evaluate_windows(&mut post_proj, &mut or, &mut os, &mut pt, ctx.qos)?;
        let (in_or, pre_or) = if eff_ov.is_some() { (Cow::Borrowed(or.as_slice()), Some(or.as_slice())) } else { (Cow::Owned(or), None) };
        let (wc, wor, mut wos, mut wcoercs) = Box::pin(qe.project(&post_proj, (in_or, &os, &pt), oa)).await?;
        for (i, b) in wos.bindings.iter_mut().enumerate() {
            if win_flags.get(i) == Some(&false) && let (Some(d), Some(&s)) = (wcoercs.get_mut(i), orig_coercs.get(i))
            { *d = s; }
            if b.table_alias.is_none() { b.table_alias = os.bindings.get(i).and_then(|ob| ob.table_alias.clone()); }
        }
        let wcols = scope_colls(&wos);
        let res = finish_sel_rows(ctx, eff_ov.as_deref(), (wor, None), (&os, pre_or, &wos, &wcols, exp_al), page)?;
        Ok((wc, res, wcols, wcoercs))
    }
    #[allow(clippy::too_many_arguments)]
    async fn enrich_select_columns(
        ctx: &Ctx<'_>,
        tx: OptTx<'_>,
        ctes: &CteMap,
        sel: &Select,
        scope: &Scope,
        col_types: &[Dt],
        columns: &mut [ColumnMeta],
        out_colls: &[Coll],
    ) {
        if columns.is_empty() {
            return;
        }
        let mut base_tables: Vec<(String, Option<String>, ArcSchema)> = Vec::new();
        for f in from_factors(&sel.from) {
            if let Tf::Table { name, alias, .. } = f
                && is_info_schema_name(ctx, name).is_none()
                && let Ok((db, tn)) = resolve_db_and_table(ctx.database, name)
            {
                // Match `load_factor` precedence: unqualified CTE > temp table > authorized base table.
                if name.0.len() == 1 && ctes.contains_key(&lc(&tn)) {
                    continue;
                }
                let al = alias.as_ref().map(|a| ident_name(&a.name));
                let eff_lc = lc(al.as_deref().unwrap_or(&tn));
                if ctx.view_depth == 0 && let Some(ts) = crate::session::get_temp_table_schema(&db, &tn) {
                    base_tables.push((eff_lc, al, Arc::new(ts)));
                } else if check_not_internal_gidx(&tn).is_ok()
                    && ctx.priv_check(&db, Some(&tn), P::Select).is_ok()
                    && let Ok(Some(s)) = ctx.table_arc_at(&db, &tn, tx).await
                {
                    base_tables.push((eff_lc, al, s));
                }
            }
        }
        let find_schema_col = |table_alias: Option<&str>, col_name: &str| -> Option<(Option<&str>, &Schema, usize)> {
            let clean = col_name.strip_prefix('\0').unwrap_or(col_name);
            if let Some(ta) = table_alias {
                let ta_lc = lc(ta);
                for (eff_lc, al, s) in &base_tables {
                    if (*eff_lc == ta_lc || eq_ci(&s.name, ta))
                        && let Some(ci) = s.column_index(clean)
                    {
                        return Some((al.as_deref().or(Some(s.name.as_str())), s.as_ref(), ci));
                    }
                }
            } else if base_tables.len() == 1 {
                let (_, al, s) = &base_tables[0];
                if let Some(ci) = s.column_index(clean) {
                    return Some((al.as_deref(), s.as_ref(), ci));
                }
            }
            None
        };
        let mut out_idx = 0usize;
        for item in &sel.projection {
            if out_idx >= columns.len() { break; }
            match item {
                Si::Wildcard(_) | Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(_), _) => {
                    let q = match item {
                        Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _) => Some(object_name_last(o)),
                        _ => None,
                    };
                    for b in vis_binds(scope, q.as_deref()) {
                        if out_idx >= columns.len() { break; }
                        if let Some((ta, s, ci)) = find_schema_col(b.table_alias.as_deref(), &b.col_name) {
                            columns[out_idx] = crate::expr::schema_col_meta(s, ci, ta, columns[out_idx].name.clone());
                        } else if let Some(dt) = col_types.get(b.index) {
                            let (flags, cid) = crate::expr::data_type_flags_and_collation(dt, b.collation);
                            columns[out_idx].flags = flags;
                            columns[out_idx].collation_id = cid;
                        }
                        out_idx += 1;
                    }
                }
                _ if select_item_expr(item).is_some() => {
                    let e = select_item_expr(item).unwrap();
                    let col_coll = out_colls.get(out_idx).copied().unwrap_or(Coll::Utf8mb4Bin);
                    if let Some(idx) = try_resolve_col(e, scope)
                        && let Some(b) = scope.bindings.iter().find(|b| b.index == idx)
                        && let Some((ta, s, ci)) = find_schema_col(b.table_alias.as_deref(), &b.col_name)
                    {
                        columns[out_idx] = crate::expr::schema_col_meta(s, ci, ta, columns[out_idx].name.clone());
                    } else if let Some(idx) = try_resolve_col(e, scope)
                        && let Some(dt) = col_types.get(idx)
                    {
                        let (flags, cid) = crate::expr::data_type_flags_and_collation(dt, col_coll);
                        if columns[out_idx].data_type.is_empty() || columns[out_idx].data_type.eq_ignore_ascii_case("ANY") {
                            columns[out_idx].data_type = dt.to_string();
                        }
                        columns[out_idx].flags = flags;
                        columns[out_idx].collation_id = cid;
                    } else if (columns[out_idx].data_type.is_empty() || columns[out_idx].data_type.eq_ignore_ascii_case("ANY"))
                        && let Some((dt, inf_coll, nullable)) = crate::describe::infer_expr_type_for_scope(e, scope, col_types)
                    {
                        let eff_coll = if matches!(dt, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)) {
                            col_coll
                        } else {
                            inf_coll
                        };
                        let (mut flags, cid) = crate::expr::data_type_flags_and_collation(&dt, eff_coll);
                        if !nullable {
                            flags |= simpledb_common::ColumnFlags::NOT_NULL;
                        }
                        columns[out_idx].data_type = dt.to_string();
                        columns[out_idx].flags = flags;
                        columns[out_idx].collation_id = cid;
                    } else if columns[out_idx].collation_id == 0 {
                        columns[out_idx].collation_id = col_coll.id();
                    }
                    out_idx += 1;
                }
                _ => { out_idx += 1; }
            }
        }
    }
}
fns! {
    // BUG-39c: Validate positional ORDER BY integers (0 or > column count is an error, even on empty sets!).
    pub(super) fn validate_order_by_positions(order_exprs: &[Obe], ncols: usize) -> Res<()> {
        for o in order_exprs { if let Some(p) = order_pos(&o.expr) { ensure!(p > 0 && p <= ncols, sem_err!("ORDER BY position {p} out of range")); } }
        Ok(())
    }
    fn resolve_named_windows(sel: &mut Select, ob: Option<&mut OrderBy>) -> Res<()> {
        use sqlparser::ast::{NamedWindowExpr as Nwe, WindowSpec as Ws, WindowType as Wt};
        const MAX_NAMED_WINDOWS: usize = 256;
        const MAX_WINDOW_CHAIN_DEPTH: usize = 64;
        ensure!(
            sel.named_window.len() <= MAX_NAMED_WINDOWS,
            DbError::QueryLimitExceeded(format!("query exceeds maximum named WINDOW definitions ({MAX_NAMED_WINDOWS})"))
        );
        let mut raw: HashMap<String, Nwe> = HashMap::with_capacity(sel.named_window.len());
        for def in &sel.named_window {
            let k = lc(&ident_name(&def.0));
            ensure!(!raw.contains_key(&k), sem_err!("duplicate window name '{}'", def.0));
            raw.insert(k, def.1.clone());
        }
        let mut resolved: HashMap<String, (Ws, usize)> = HashMap::with_capacity(raw.len());
        let keys: Vec<String> = raw.keys().cloned().collect();
        for start in &keys {
            if resolved.contains_key(start) { continue; }
            let mut chain: Vec<(String, Option<Ws>)> = Vec::new();
            let mut visiting: HashSet<String> = HashSet::new();
            let mut cur = start.clone();
            let (mut base_spec, mut cur_depth) = loop {
                if let Some((s, d)) = resolved.get(&cur) { break (s.clone(), *d); }
                ensure!(visiting.insert(cur.clone()), sem_err!("cyclic window definition '{cur}'"));
                ensure!(
                    chain.len() < MAX_WINDOW_CHAIN_DEPTH,
                    DbError::QueryLimitExceeded(format!("WINDOW inheritance chain exceeds max depth ({MAX_WINDOW_CHAIN_DEPTH})"))
                );
                match raw.get(&cur).cloned().ok_or_else(|| sem_err!("unknown window '{cur}'"))? {
                    Nwe::NamedWindow(base) => {
                        let next = lc(&ident_name(&base));
                        chain.push((cur, None));
                        cur = next;
                    }
                    Nwe::WindowSpec(mut ws) => {
                        if let Some(base_id) = ws.window_name.take() {
                            let next = lc(&ident_name(&base_id));
                            chain.push((cur, Some(ws)));
                            cur = next;
                        } else {
                            resolved.insert(cur, (ws.clone(), 0));
                            break (ws, 0);
                        }
                    }
                }
            };
            while let Some((name, opt_ws)) = chain.pop() {
                cur_depth += 1;
                ensure!(
                    cur_depth <= MAX_WINDOW_CHAIN_DEPTH,
                    DbError::QueryLimitExceeded(format!("WINDOW inheritance chain exceeds max depth ({MAX_WINDOW_CHAIN_DEPTH})"))
                );
                if let Some(mut ws) = opt_ws {
                    ensure!(ws.partition_by.is_empty() || base_spec.partition_by.is_empty(), sem_err!("window cannot override PARTITION BY"));
                    ensure!(base_spec.window_frame.is_none(), sem_err!("cannot inherit from window with frame specification"));
                    if ws.partition_by.is_empty() { ws.partition_by = base_spec.partition_by; }
                    if ws.order_by.is_empty() { ws.order_by = base_spec.order_by; }
                    base_spec = ws;
                }
                resolved.insert(name, (base_spec.clone(), cur_depth));
            }
        }
        let patch = |expr: &mut E| -> Res<()> {
            expr_visit_no_subquery_mut(expr, &mut |sub| {
                if let E::Function(f) = sub && let Some(over) = f.over.as_mut() {
                    match over {
                        Wt::NamedWindow(id) => {
                            let k = lc(&ident_name(id));
                            let (ws, _) = resolved.get(&k).cloned().ok_or_else(|| sem_err!("unknown window '{id}'"))?;
                            *over = Wt::WindowSpec(ws);
                        }
                        Wt::WindowSpec(ws) => {
                            if let Some(base_id) = ws.window_name.take() {
                                let k = lc(&ident_name(&base_id));
                                let (base, base_depth) = resolved.get(&k).cloned().ok_or_else(|| sem_err!("unknown window '{base_id}'"))?;
                                ensure!(
                                    base_depth < MAX_WINDOW_CHAIN_DEPTH,
                                    DbError::QueryLimitExceeded(format!("WINDOW inheritance chain exceeds max depth ({MAX_WINDOW_CHAIN_DEPTH})"))
                                );
                                ensure!(ws.partition_by.is_empty() || base.partition_by.is_empty(), sem_err!("window cannot override PARTITION BY"));
                                ensure!(base.window_frame.is_none(), sem_err!("cannot inherit from window with frame specification"));
                                if ws.partition_by.is_empty() { ws.partition_by = base.partition_by; }
                                if ws.order_by.is_empty() { ws.order_by = base.order_by; }
                            }
                        }
                    }
                }
                Ok(true)
            })
        };
        for item in &mut sel.projection {
            if let Some(e) = select_item_expr_mut(item) { patch(e)?; }
        }
        if let Some(ob) = ob && let OrderByKind::Expressions(es) = &mut ob.kind {
            for o in es { patch(&mut o.expr)?; }
        }
        sel.named_window.clear();
        Ok(())
    }
    pub(super) fn rows_pair_need_exact(a: &[Row], b: &[Row], cols: &[Coll]) -> bool {
        let mut flags = vec![0u8; cols.len()]; for r in a.iter().chain(b.iter()) { if update_exact_col_flags(r, cols, &mut flags) { return true; } }
        false
    }
    pub(super) fn rows_eq_col(a: &[D], b: &[D], cols: &[Coll]) -> bool {
        a.len() == b.len() && a.iter().zip(b).enumerate().all(|(i, (x, y))| {
            cmp_datum_collation(x, y, cols.get(i).copied().unwrap_or(Coll::Utf8mb4Bin)) == Ord::Equal
        })
    }
    // BUG-34: Canonical EqKey row normalization.
    pub(super) fn normalize_row_key(row: &Row, cols: &[Coll]) -> Vec<EqKey> {
        row.iter().enumerate().map(|(i, d)| EqKey::from_datum(d, cols.get(i).copied().unwrap_or(Coll::Utf8mb4Bin))).collect()
    }
    pub(super) fn dedup_rows(ctx: &Ctx<'_>, rows: &mut Vec<Row>, cols: &[Coll]) -> Res<()> { dedup_by(ctx, rows, cols, |r| r) }
    pub(super) fn cmp_key_vecs(a: &[D], b: &[D], dirs: &[(bool, Option<bool>)], collations: &[Coll]) -> Ord {
        for (((va, vb), &(asc, nf)), &col) in a.iter().zip(b).zip(dirs).zip(collations) {
            let (an, bn) = (va.is_null(), vb.is_null()); let o = if an || bn {
                let c = an.cmp(&bn); if nf.unwrap_or(asc) { c.reverse() } else { c }
            } else { let c = cmp_datum_sort(va, vb, col); if asc { c } else { c.reverse() } }; ret_if!(o != Ord::Equal => o);
        }
        Ord::Equal
    }
}
items! {
    pub(super) fn dedup_by<T>(ctx: &Ctx<'_>, rows: &mut Vec<T>, cols: &[Coll], key: impl Fn(&T) -> &Row) -> Res<()> {
        let mut flags = vec![0u8; cols.len()]; let mut exact = false;
        for (i, x) in rows.iter().enumerate() { ctx.tick(i)?; if update_exact_col_flags(key(x), cols, &mut flags) { exact = true; break; } }
        let (mut seen, mut out) = (HashSet::with_capacity(if exact { 0 } else { rows.len() }), Vec::with_capacity(rows.len()));
        let mut cmp_steps = 0usize; for (i, item) in std::mem::take(rows).into_iter().enumerate() {
            ctx.tick(i)?; let r = key(&item); let keep = if exact {
                let mut dup = false;
                for o in &out { cmp_steps = cmp_steps.wrapping_add(1); ctx.tick(cmp_steps)?; if rows_eq_col(key(o), r, cols) { dup = true; break; } }
                !dup
            } else { seen.insert(normalize_row_key(r, cols)) }; if keep { ctx.charge_row(r)?; out.push(item); }
        }
        *rows = out; Ok(())
    }
    pub(super) fn topn_sort<T>(v: &mut Vec<T>, off: usize, lim: OptU, cmp: impl Fn(&T, &T) -> Ord) {
        if let Some(lim) = lim {
            let n = off.saturating_add(lim); if n == 0 { v.clear(); return; }
            if n < v.len() { v.select_nth_unstable_by(n, &cmp); v.truncate(n); }
        }
        v.sort_by(cmp);
    }
}
