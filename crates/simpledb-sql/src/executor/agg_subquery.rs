//! Projection, GROUP BY aggregation, window functions, and subquery evaluation.
use super::*;

fns! {
    pub(super) fn order_pos(e: &E) -> OptU {
        match e { E::Value(vw) => match &vw.value { Value::Number(n, _) => n.parse::<usize>().ok(), _ => None }, _ => None }
    }
    pub(super) fn vis_binds<'a>(sc: &'a Scope, q: Option<&'a str>) -> impl Iterator<Item = &'a ColumnBinding> {
        sc.bindings.iter().filter(move |b| {
            let hidden_using = b.col_name.starts_with('\0');
            b.col_name != "_rowid"
                && !b.col_name.starts_with("__win_")
                && match q {
                    None => !hidden_using,
                    Some(t) => b.table_alias.as_deref().is_some_and(|a| eq_ci(a, t)),
                }
        })
    }
    pub(super) fn validate_only_full_group_by(
        sel: &Select,
        ge: &[E],
        pexprs: &[E],
        oe: Option<&[Obe]>,
        sc: &Scope,
        fd_cols: &HashSet<usize>,
    ) -> Res<()> {
        if !crate::expr::only_full_group_by() {
            return Ok(());
        }
        let mut grouped_cols: HashSet<usize> = fd_cols.clone();
        let mut grouped_strs: HashSet<String> = HashSet::new();
        for g in ge {
            if let Some(ci) = try_resolve_col(g, sc) {
                grouped_cols.insert(ci);
            }
            grouped_strs.insert(g.to_string().to_ascii_lowercase());
        }
        let check_expr = |expr: &E| -> Res<()> {
            let mut clone = expr.clone();
            expr_visit_no_subquery_mut(&mut clone, &mut |sub| {
                if let E::Function(f) = sub && f.over.is_none() {
                    let u = obj_uc(&f.name);
                    if is_agg_fn_name(&u) || u == "GROUPING" {
                        return Ok(false);
                    }
                }
                if ge.iter().any(|g| g == sub)
                    || (!ge.is_empty() && grouped_strs.contains(&sub.to_string().to_ascii_lowercase()))
                {
                    return Ok(false);
                }
                if matches!(sub, E::Identifier(_) | E::CompoundIdentifier(_))
                    && let Some(ci) = try_resolve_col(sub, sc)
                    && !grouped_cols.contains(&ci)
                {
                    return Err(DbError::OnlyFullGroupBy(format!(
                        "Expression '{sub}' is not in GROUP BY clause and contains nonaggregated column '{sub}' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"
                    )));
                }
                Ok(true)
            })
        };
        for pe in pexprs {
            check_expr(pe)?;
        }
        if let Some(hv) = &sel.having {
            check_expr(hv)?;
        }
        if let Some(obs) = oe {
            for o in obs {
                if order_pos(&o.expr).is_some() { continue; }
                // Skip pure alias references already checked in projection.
                if let E::Identifier(id) = &o.expr
                    && sel.projection.iter().any(|it| select_item_name(it).is_some_and(|n| eq_ci(&n, &id.value)))
                {
                    continue;
                }
                check_expr(&o.expr)?;
            }
        }
        Ok(())
    }
}
items! {
    pub(super) type ProjIn<'a> = (Cow<'a, [Row]>, &'a Scope, &'a [Dt]);
    pub(super) type ProjOut = (Vec<ColumnMeta>, Vec<Row>, Scope, Vec<Coerc>);
    pub(super) type AggIn<'a> = (&'a Select, &'a [E], bool, &'a [Row], &'a Scope);
    pub(super) type GroupOut = (Vec<ColumnMeta>, Vec<Row>, Scope, Vec<Coerc>, Option<(Vec<Vec<D>>, Vec<Coll>)>);
    pub(super) type OuterRef<'a> = (&'a [D], &'a Scope);
    pub(super) type AliasMap = HashMap<String, usize>;
    impl<'a> QEnv<'a> {
        async fn eval_mat(self, e: &E, r: &[D], s: &Scope) -> Res<D> { self.0.eval_mat(self.1, e, r, s, self.2).await }
        pub(super) async fn eval_pred(self, e: &E, r: &[D], s: &Scope) -> Res<bool> { self.0.eval_pred(self.1, e, r, s, self.2).await }
        pub(super) async fn project(self, items: &[Si], (mut rows, sc, ts): ProjIn<'_>, oa: &StrSet) -> Res<ProjOut> {
            use ScalarAggKind as Sak;
            use ScalarProjKind as Spk;
            enum Spec { Col(usize), Expr(Box<E>), Unn(Vec<CorrEq>, Vec<Coll>, HashMap<Vec<EqKey>, Option<D>>, D) }
            let (mut cols, mut specs, mut ob, mut coercs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new()); for item in items {
                match item {
                    Si::Wildcard(_)
                    | Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(_), _) => {
                        let q = match item {
                            Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _) => Some(object_name_last(o)), _ => None,
                        }; for b in vis_binds(sc, q.as_deref()) {
                            let clean_name = b.col_name.strip_prefix('\0').unwrap_or(&b.col_name).to_owned();
                            ob.push(ColumnBinding { index: cols.len(), col_name: clean_name.clone(), ..b.clone() }); coercs.push(Coerc::Column);
                            let dt = ts.get(b.index).map_or_else(|| "VARCHAR".into(), ToString::to_string); cols.push(col_meta(clean_name, dt));
                            specs.push(Spec::Col(b.index));
                        }
                    }
                    _ if select_item_expr(item).is_some() => {
                        let (e, n) = (select_item_expr(item).unwrap(), select_item_name(item).unwrap());
                        let ((col, coerc), ci) = (expr_collation_info(e, sc), try_resolve_col(e, sc));
                        ob.push(col_bind(None, n.clone(), cols.len(), col)); coercs.push(coerc);
                        let dt = ci
                            .and_then(|k| ts.get(k))
                            .map(ToString::to_string)
                            .or_else(|| {
                                crate::describe::infer_expr_type_for_scope(e, sc, ts)
                                    .map(|(d, _, _)| d.to_string())
                            })
                            .unwrap_or_else(|| "ANY".into());
                        cols.push(col_meta(n, dt));
                        specs.push(match ci {
                            Some(k) if !matches!(item, Si::ExprWithAliases { .. }) => Spec::Col(k), _ => Spec::Expr(Box::new(e.clone())),
                        });
                    }
                    _ => return Err(unsup!("projection item")),
                }
            }
            if let Cow::Owned(mut owned) = rows {
                let direct: Option<Vec<usize>> = (!specs.is_empty()).then(|| {
                        specs.iter().map(|s| match s { Spec::Col(i) => Some(*i), _ => None }).collect()
                    }).flatten();
                if let Some(d) = direct && d.iter().enumerate().all(|(i, c)| !d[..i].contains(c))
                    && owned.iter().all(|r| d.iter().all(|&c| c < r.len()))
                {
                    let k = d.len(); if d.iter().enumerate().all(|(i, &c)| i == c) { owned.iter_mut().for_each(|r| r.truncate(k)); } else {
                        for r in &mut owned { *r = d.iter().map(|&c| std::mem::replace(&mut r[c], D::Null)).collect(); }
                    }
                    return Ok((cols, owned, Scope { bindings: ob }, coercs));
                }
                rows = Cow::Owned(owned);
            }
            let rows: &[Row] = &rows; let (mut isets, mut has_corr) = (InSetScope::new(), false); for (i, sp) in specs.iter_mut().enumerate() {
                let Spec::Expr(e) = sp else { continue }; cont_if!(!expr_has_subquery(e));
                if expr_has_conditional_subquery(e) { has_corr = true; } else if self.has_corr_sq(e, oa).await {
                    if !rows.is_empty() && let E::Subquery(sq) = e.as_ref() && let Se::Select(isel) = &*sq.body
                    {
                        let ic = self.from_cols(&isel.from, &HashMap::new(), 0).await; if let Some(p) = try_plan_scalar_proj_unnest(e, sc, &ic) {
                            let iq = self.exec_ro(p.inner_query).await?; if !has_json_corr_values(rows, &iq.out.rows, &p.corr_eqs, false) {
                                let (eqs, qos) = (&p.corr_eqs, self.0.qos);
                                let map = build_scalar_proj_map(p.kind, eqs, iq.out.rows, &iq.collations, qos)?;
                                let cnt = matches!(p.kind, Spk::Agg(Sak::CountStar | Sak::CountExpr));
                                let ev = if cnt { D::Int64(0) } else { D::Null }; if matches!(p.kind, Spk::Lookup | Spk::Agg(Sak::Min | Sak::Max)) {
                                    let ci = eqs.len(); if let Some(&c) = iq.collations.get(ci) { ob[i].collation = c; }
                                    if let Some(&co) = iq.coercibilities.get(ci) { coercs[i] = co; }
                                }
                                *sp = Spec::Unn(p.corr_eqs, iq.collations, map, ev); continue;
                            }
                        }
                    }
                    has_corr = true;
                } else { **e = self.mat_sq((**e).clone(), None, &mut isets).await?; }
            }
            let mut out = Vec::with_capacity(rows.len()); for (ri, r) in rows.iter().enumerate() {
                self.0.tick(ri)?; let mut out_r = Vec::with_capacity(specs.len()); for sp in &specs {
                    out_r.push(match sp {
                        Spec::Col(idx) => r.get(*idx).cloned().unwrap_or(D::Null),
                        Spec::Unn(eqs, ic, map, ev) => lookup_scalar_proj(r, eqs, ic, map, ev)?,
                        Spec::Expr(e) if has_corr && expr_has_subquery(e) => { self.eval_mat(e, r, sc).await? }
                        Spec::Expr(e) if crate::expr::expr_has_get_lock(e) => eval_expr_async(e, r, sc).await?,
                        Spec::Expr(e) => eval_expr(e, r, sc)?,
                    });
                }
                self.0.charge_row(&out_r)?; out.push(out_r);
            }
            Ok((cols, out, Scope { bindings: ob }, coercs))
        }
        pub(super) async fn group_agg(self, a: AggIn<'_>, o: GroupOrd<'_>) -> Res<GroupOut> {
            let ((sel, ge, with_rollup, rows, sc), (oe, al)) = (a, o);
            let (mut cols, mut pexprs, mut ob, mut coercs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new()); for item in &sel.projection {
                let Some(e) = select_item_expr(item).cloned() else { return Err(sem_err!("cannot use * with GROUP BY/aggregate")); };
                let n = select_item_name(item).unwrap(); let ta = matches!(item, Si::UnnamedExpr(_)).then(|| match &e {
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => { Some(ids[ids.len() - 2].value.clone()) }
                        _ => try_resolve_col(&e, sc).and_then(|ci| sc.bindings.get(ci))?.table_alias.clone(),
                    }).flatten();
                let (col, coerc) = expr_collation_info(&e, sc); ob.push(col_bind(ta, n.clone(), cols.len(), col));
                coercs.push(coerc); cols.push(col_meta(n, "ANY")); pexprs.push(e);
            }
            let out_sc = Scope { bindings: ob };
            // Enforce ONLY_FULL_GROUP_BY when enabled in sql_mode (supporting PK functional dependency).
            if crate::expr::only_full_group_by() {
                let mut fd_cols: HashSet<usize> = HashSet::new();
                if sel.from.len() == 1 && sel.from[0].joins.is_empty()
                    && let Ok(Some((schema, _))) = self.0.base_table(self.1, &sel.from[0].relation, self.2).await
                    && !schema.has_implicit_rowid && !schema.primary_key.is_empty()
                {
                    let pk_indices = schema.pk_col_indices();
                    let g_set: HashSet<usize> = ge.iter().filter_map(|g| try_resolve_col(g, sc)).collect();
                    if pk_indices.iter().all(|pi| g_set.contains(pi)) {
                        for i in 0..schema.columns.len() { fd_cols.insert(i); }
                    }
                }
                validate_only_full_group_by(sel, ge, &pexprs, oe, sc, &fd_cols)?;
            }
            // BUG-116: Even when `rows` is empty under GROUP BY, validate column references in scope.
            if rows.is_empty() && !ge.is_empty() && !sc.bindings.is_empty() {
                for e in ge.iter().chain(&pexprs) {
                    expr_visit_no_subquery_mut(&mut e.clone(), &mut |sub| match sub {
                        E::Identifier(id) => sc.resolve(None, &id.value).map(|_| true), E::CompoundIdentifier(ids) if ids.len() >= 2 => sc
                            .resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value).map(|_| true),
                        _ => Ok(true),
                    })?;
                }
            }
            let mut ord_aggs = Vec::new(); if let Some(oe) = oe {
                validate_order_by_positions(oe, cols.len())?; for o in oe {
                    let is_direct = order_pos(&o.expr).is_some()
                        || matches!(&o.expr, E::Identifier(id) if al.contains_key(&lc(&id.value)) || cols.iter().any(|c| eq_ci(&c.name, &id.value)));
                    ord_aggs.push(if is_direct { None } else {
                        let re = resolve_select_aliases(&o.expr, &sel.projection, sc, true, "ORDER BY")?;
                        (expr_contains_agg(&re) || re != o.expr).then_some(re)
                    });
                }
            }
            // BUG-34 + R4-Q4 + R5-D6: Vec<EqKey> fast grouping with exact cmp_datum_collation fallback
            // when Bytes/Jsonb values appear under normalizing collations or Bytes meets Enum/Jsonb.
            let mut groups_rows: Vec<Vec<&Row>> = Vec::new();
            let mut gcols: Vec<Coll> = Vec::new();
            let mut group_keys: Vec<Vec<D>> = Vec::new();
            if ge.is_empty() { groups_rows.push(rows.iter().collect()); } else {
                gcols = ge.iter().map(|e| expr_collation(e, sc)).collect();
                let mut fast_map: HashMap<Vec<EqKey>, usize> = HashMap::new(); let mut col_flags = vec![0u8; gcols.len()];
                let mut exact = false; for (ridx, r) in rows.iter().enumerate() {
                    self.0.tick(ridx)?; let (mut raw_k, mut kb) = (Vec::with_capacity(ge.len()), 96u64);
                    for e in ge {
                        let d = eval_expr(e, r, sc)?; kb = kb.saturating_add(approx_row_bytes(std::slice::from_ref(&d)));
                        raw_k.push(d);
                    }
                    // R6-Q4 + I-EQKEY-SQL-EQ: Homogeneous Jsonb/Bytes stay on O(N) EqKey hash path;
                    // switch to exact fallback ONLY when incompatible cross-variants coexist.
                    let hit_exact = !exact && update_exact_col_flags(&raw_k, &gcols, &mut col_flags);
                    if !exact && hit_exact {
                        exact = true; fast_map.clear(); if group_keys.is_empty() && !groups_rows.is_empty() {
                            group_keys.reserve(groups_rows.len()); for g in &groups_rows {
                                let rep = g[0]; let mut k = Vec::with_capacity(ge.len()); for e in ge { k.push(eval_expr(e, rep, sc)?); }
                                group_keys.push(k);
                            }
                        }
                    }
                    let gidx = if exact { group_keys.iter().position(|ek| rows_eq_col(ek, &raw_k, &gcols)) } else {
                        let ek: Vec<EqKey> = raw_k.iter().zip(&gcols).map(|(d, &c)| EqKey::from_datum(d, c)).collect();
                        if let Some(&idx) = fast_map.get(&ek) { Some(idx) } else { fast_map.insert(ek, groups_rows.len()); None }
                    }; match gidx {
                        Some(idx) => groups_rows[idx].push(r),
                        None => {
                            self.0.charge_mem(kb)?;
                            if exact || with_rollup { group_keys.push(raw_k); }
                            groups_rows.push(vec![r]);
                        }
                    }
                }
            }
            let eval_groups: Vec<(Vec<&Row>, usize)> = if with_rollup && !ge.is_empty() && !groups_rows.is_empty() {
                const MAX_ROLLUP_KEYS: usize = 64;
                let k = ge.len();
                ensure!(
                    k <= MAX_ROLLUP_KEYS,
                    DbError::QueryLimitExceeded(format!("GROUP BY WITH ROLLUP exceeds max grouping keys ({MAX_ROLLUP_KEYS})"))
                );
                let mut pairs: Vec<(Vec<D>, Vec<&Row>)> = group_keys.into_iter().zip(groups_rows).collect();
                let asc_dirs = vec![(true, None); k];
                pairs.sort_by(|a, b| cmp_key_vecs(&a.0, &b.0, &asc_dirs, &gcols));
                let mut out_g: Vec<(Vec<&Row>, usize)> = Vec::with_capacity(pairs.len().min(4096).saturating_mul(2));
                let mut prefix_acc: Vec<Vec<&Row>> = vec![Vec::new(); k];
                let n = pairs.len();
                for i in 0..n {
                    self.0.tick(i)?;
                    let row_refs = pairs[i].1.len() as u64;
                    self.0.charge_mem(row_refs.saturating_mul(k as u64).saturating_mul(8).saturating_add(64))?;
                    for acc in &mut prefix_acc { acc.extend_from_slice(&pairs[i].1); }
                    let diff = if i + 1 < n {
                        (0..k).find(|&j| cmp_datum_collation(&pairs[i].0[j], &pairs[i + 1].0[j], gcols[j]) != Ord::Equal)
                    } else { None };
                    let cur_rows = std::mem::take(&mut pairs[i].1);
                    out_g.push((cur_rows, k));
                    match diff {
                        Some(d) => {
                            for p in (d + 1..k).rev() {
                                self.0.charge_mem(32)?;
                                out_g.push((std::mem::take(&mut prefix_acc[p]), p));
                            }
                        }
                        None => {
                            for p in (0..k).rev() {
                                self.0.charge_mem(32)?;
                                out_g.push((std::mem::take(&mut prefix_acc[p]), p));
                            }
                        }
                    }
                }
                out_g
            } else {
                groups_rows.into_iter().map(|g| (g, ge.len())).collect()
            };
            let out_ocolls: Option<Vec<Coll>> = oe.map(|oe| {
                oe.iter().zip(&ord_aggs).map(|(o, ra)| {
                    let pos_idx = order_pos(&o.expr).map(|p| p - 1).or_else(|| match &o.expr {
                        E::Identifier(id) => al.get(&lc(&id.value)).copied().or_else(|| cols.iter().position(|c| eq_ci(&c.name, &id.value))),
                        _ => None,
                    });
                    if let Some(i) = pos_idx { out_sc.bindings.get(i).map_or(Coll::Utf8mb4Bin, |b| b.collation) } else if let Some(re) = ra { expr_collation(re, sc) } else if matches!(o.expr, E::CompoundIdentifier(_)) {
                        if expr_all_idents_in_scope(&o.expr, sc) { expr_collation(&o.expr, sc) } else { expr_collation(&o.expr, &out_sc) }
                    } else if expr_all_idents_in_scope(&o.expr, &out_sc) { expr_collation(&o.expr, &out_sc) } else { expr_collation(&o.expr, sc) }
                }).collect()
            }); let (mut out_rows, mut out_okeys) = (Vec::with_capacity(eval_groups.len()), oe.map(|_| Vec::with_capacity(eval_groups.len())));
            for (gidx, (grp, null_from)) in eval_groups.iter().enumerate() {
                self.0.tick(gidx)?; let ac = AggCtx(self, grp, sc, &ge[*null_from..]);
                if let Some(hv) = &sel.having { cont_if!(!ac.eval(hv).await?.as_bool().unwrap_or(false)); }
                let mut pr = Vec::with_capacity(pexprs.len()); for e in &pexprs { pr.push(ac.eval(e).await?); }
                if let (Some(oe), Some(okeys)) = (oe, out_okeys.as_mut()) {
                    let mut krow = Vec::with_capacity(oe.len()); for (o, ra) in oe.iter().zip(&ord_aggs) {
                        let pos_idx = order_pos(&o.expr).map(|p| p - 1).or_else(|| match &o.expr {
                            E::Identifier(id) => al.get(&lc(&id.value)).copied().or_else(|| cols.iter().position(|c| eq_ci(&c.name, &id.value))),
                            _ => None,
                        });
                        krow.push(if let Some(i) = pos_idx { pr.get(i).cloned().unwrap_or(D::Null) } else if let Some(re) = ra { ac.eval(re).await? } else {
                            let mut rs = InSetScope::new(); let eff = match expr_has_subquery(&o.expr) {
                                true => self.mat_sq(o.expr.clone(), ac.rep_outer(), &mut rs).await?, false => o.expr.clone(),
                            }; match matches!(eff, E::CompoundIdentifier(_)) {
                                true => match ac.eval(&eff).await { Ok(v) => v, Err(_) => eval_expr(&eff, &pr, &out_sc)? },
                                false => match eval_expr(&eff, &pr, &out_sc) { Ok(v) => v, Err(_) => ac.eval(&eff).await? },
                            }
                        });
                    }
                    self.0.charge_row(&krow)?; okeys.push(krow);
                }
                self.0.charge_row(&pr)?; out_rows.push(pr);
            }
            let out_ord = out_okeys.zip(out_ocolls); Ok((cols, out_rows, out_sc, coercs, out_ord))
        }
        pub(super) async fn has_corr_sq(self, expr: &E, oa: &StrSet) -> bool {
            let (mut checks, mut def_corr) = (Vec::new(), false); let _ = visit_expressions(expr, |e| {
                let q_opt = match e {
                    E::Subquery(q) | E::Exists { subquery: q, .. } | E::In { target: InTarget::Subquery(q), .. } => Some(q),
                    E::AnyOp { right, .. } | E::AllOp { right, .. } => match right.as_ref() { E::Subquery(q) => Some(q), _ => None },
                    _ => None,
                };
                if let Some(q) = q_opt {
                    let (ia, is_sel) = match &*q.body { Se::Select(sel) => (collect_select_aliases(sel), true), _ => (HashSet::new(), false) };
                    let mut unqual = Vec::new(); let hit = visit_expressions(&**q, |ie| match ie {
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                            let t = lc(&ids[ids.len() - 2].value); if !ia.contains(&t) && oa.contains(&t) { Cf::Break(()) } else { Cf::Continue(()) }
                        }
                        E::Identifier(id) => { unqual.push(lc(&id.value)); Cf::Continue(()) }
                        _ => Cf::Continue(()),
                    }).is_break(); if hit { def_corr = true; return Cf::<()>::Break(()); }
                    if !unqual.is_empty() { checks.push((q.body.clone(), unqual, !is_sel)); }
                }
                Cf::<()>::Continue(())
            }); ret_if!(def_corr => true); for (body, unqual, unk) in checks {
                ret_if!(unk => true); let inner = self.set_expr_cols(&body, &HashMap::new(), 0).await;
                ret_if!(unqual.iter().any(|id| !inner.contains(id)) => true);
            }
            false
        }
        #[allow(clippy::wrong_self_convention)] pub(super) async fn from_cols(self, from: &[Twj], ectes: &CteColMap, depth: usize) -> StrSet {
            let mut cols = HashSet::new(); ret_if!(depth > 8 => cols); for f in from_factors(from) {
                match f {
                    Tf::Table { name, .. } => {
                        let Ok((db, raw)) = resolve_db_and_table(self.0.database, name) else { continue; }; let tn = lc(&raw);
                        if name.0.len() == 1 && let Some(ec) = ectes.get(&tn)
                        { cols.extend(ec.iter().cloned()); } else if name.0.len() == 1 && let Some(e) = self.2.get(&tn)
                        { cols.extend(e.0.iter().map(|c| lc(&c.name))); } else if self.0.view_depth == 0 && let Some(ts) = crate::session::get_temp_table_schema(&db, &tn)
                        { cols.extend(ts.columns.iter().map(|c| lc(&c.name))); } else if check_not_internal_gidx(&raw).is_ok()
                            && self.0.priv_check(&db, Some(&raw), P::Select).is_ok()
                        {
                            if let Ok(Some(s)) = self.0.table_arc_at(&db, &tn, self.1).await {
                                cols.extend(s.columns.iter().map(|c| lc(&c.name)));
                            } else if self.0.view_depth < MAX_VIEW_DEPTH
                                && let Ok(Some(v)) = self.0.view_at(&db, &tn, self.1).await
                            {
                                if !v.columns.is_empty() {
                                    cols.extend(v.columns.iter().map(|c| lc(c)));
                                } else if let Ok(vq) = parse_view_query_cached(&tn, &v.query_sql) {
                                    let (mut vc, ec, ee) = (self.0.with_db(&db), CteMap::new(), HashMap::new());
                                    vc.view_depth += 1;
                                    cols.extend(QEnv(&vc, self.1, &ec).query_cols(&vq, &ee, depth + 1).await);
                                }
                            }
                        }
                    }
                    Tf::Derived { subquery, alias,.. } => {
                        if let Some(a) = alias && !a.columns.is_empty()
                        { cols.extend(table_alias_cols(a)); } else { cols.extend(self.query_cols(subquery, ectes, depth + 1).await); }
                    }
                    Tf::JsonTable { columns, .. } => {
                        cols.extend(json_table_col_names(columns).into_iter().map(|c| lc(&c)));
                    }
                    _ => {}
                }
            }
            cols
        }
        fn set_expr_cols<'b>(self, body: &'b Se, ectes: &'b CteColMap, d: usize) -> BoxFut<'b, StrSet>
        where
            'a: 'b,
        {
            Box::pin(async move {
                ret_if!(d > 8 => HashSet::new()); match body {
                    Se::Select(sel) => self.from_cols(&sel.from, ectes, d).await, Se::Query(q) => self.query_cols(q, ectes, d + 1).await,
                    Se::SetOperation { left, right, .. } => {
                        let mut cols = self.set_expr_cols(left, ectes, d + 1).await; cols.extend(self.set_expr_cols(right, ectes, d + 1).await); cols
                    }
                    _ => HashSet::new(),
                }
            })
        }
        fn query_cols<'b>(self, query: &'b Query, ectes: &'b CteColMap, d: usize) -> BoxFut<'b, StrSet>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let mut out = HashSet::new(); ret_if!(d > 8 => out);
                let mut lctes = ectes.clone(); for cte in query.with.iter().flat_map(|w| &w.cte_tables) {
                    let cn = lc(&ident_name(&cte.alias.name)); let cc = if !cte.alias.columns.is_empty() {
                        table_alias_cols(&cte.alias)
                    } else { self.query_cols(&cte.query, &lctes, d + 1).await }; lctes.insert(cn, cc);
                }
                match &*query.body {
                    Se::Select(sel) => {
                        let mut star = false;
                        for it in &sel.projection { if let Some(n) = select_item_name(it) { out.insert(lc(&n)); } else { star = true; } }
                        if star { out.extend(self.from_cols(&sel.from, &lctes, d + 1).await); }
                    }
                    Se::Query(q) => out.extend(self.query_cols(q, &lctes, d + 1).await), Se::SetOperation { left, .. } => {
                        out.extend(if let Se::Select(_) = &**left { self.query_cols(&wrap_body_query(left.clone()), &lctes, d + 1).await } else { self.set_expr_cols(left, &lctes, d + 1).await });
                    }
                    _ => {}
                }
                out
            })
        }
        async fn exec_sq(self, mut sq: Query, o: Option<OuterRef<'_>>, lim1: bool) -> Res<QueryOut> {
            if let Some((orow, osc)) = o {
                let (ec, ea, ecols) = (HashMap::new(), HashSet::new(), HashSet::new()); let bound_bytes = std::sync::atomic::AtomicUsize::new(0);
                OuterBind(self, orow, osc, &bound_bytes).query(&mut sq, (&ec, &ea, &ecols)).await?;
            }
            // R2-06: EXISTS only needs 1 matching row — inject LIMIT 1 (and drop ORDER BY when no OFFSET).
            if lim1 && sq.fetch.is_none() {
                let one = || Some(E::Value(Value::Number("1".into(), false).into())); match &mut sq.limit_clause {
                    None => {
                        sq.order_by = None; sq.limit_clause = Some(LimitClause::LimitOffset { limit: one(), offset: None, limit_by: Vec::new() });
                    }
                    Some(LimitClause::LimitOffset { limit, offset, .. }) if limit.is_none() => {
                        if offset.is_none() { sq.order_by = None; }
                        *limit = one();
                    }
                    _ => {}
                }
            }
            self.exec_ro(sq).await
        }
        pub(super) fn mat_sq<'b>(self, mut e: E, o: Option<OuterRef<'b>>, is: InScope<'b>) -> BoxFut<'b, Res<E>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                use std::mem::replace;
                ret_if!(!expr_has_subquery(&e) => Ok(e)); let empty_sc = Scope::default();
                let es = o.map_or(&empty_sc, |(_, s)| s); let qcol = |q: &QueryOut, j: usize| {
                    (q.collations.get(j).copied().unwrap_or(Coll::Utf8mb4Bin), q.coercibilities.get(j).copied().unwrap_or(Coerc::Column))
                }; match e {
                    mut orig @ E::In { target: InTarget::Subquery(_),.. } => {
                        let E::In { expr: ex, target, negated, .. } = &mut orig else { unreachable!() };
                        let InTarget::Subquery(sq) = replace(target, InTarget::List(Vec::new())) else { unreachable!() };
                        let (inner, neg) = (self.mat_sq(replace(ex.as_mut(), null_expr()), o, is).await?, *negated);
                        let q = self.exec_sq(*sq, o, false).await?;
                        // BUG-80/102: materialize tuple `(a, b) IN (SELECT x, y ...)` as an O(1) hashed TupleInSet.
                        if let E::Tuple(lhs) = inner {
                            let w = lhs.len(); ensure!(q.out.columns.len() == w, sem_err!("Operand should contain {w} column(s)"));
                            ret_if!(q.out.rows.is_empty() => Ok(E::Value(Value::Boolean(neg).into())));
                            let rcolls: Vec<_> = (0..w).map(|j| qcol(&q, j)).collect();
                            let sid = is.register_tuple(q.out.rows, rcolls);
                            return Ok(make_tuple_in_set_expr(E::Tuple(lhs), sid, neg));
                        }
                        ensure!(q.out.columns.len() == 1, sem_err!("Operand should contain 1 column(s)")); let info = qcol(&q, 0);
                        let items = q.out.rows.into_iter().map(|mut r| { if !r.is_empty() { r.swap_remove(0) } else { D::Null } });
                        let sid = is.register_with_collation_info(items.collect(), info); Ok(make_in_set_expr(inner, sid, neg))
                    }
                    E::AnyOp { left, compare_op, right, .. } => {
                        let E::Subquery(sq) = *right else { return Err(unsup!("ANY requires a subquery")); };
                        let inner_l = self.mat_sq(*left, o, is).await?;
                        let q = self.exec_sq(*sq, o, false).await?;
                        ensure!(q.out.columns.len() == 1, sem_err!("Operand should contain 1 column(s)"));
                        let info = qcol(&q, 0);
                        let items = q.out.rows.into_iter().map(|mut r| if !r.is_empty() { r.swap_remove(0) } else { D::Null });
                        let sid = is.register_with_collation_info(items.collect(), info);
                        Ok(make_quant_expr(inner_l, &compare_op, sid, false))
                    }
                    E::AllOp { left, compare_op, right } => {
                        let E::Subquery(sq) = *right else { return Err(unsup!("ALL requires a subquery")); };
                        let inner_l = self.mat_sq(*left, o, is).await?;
                        let q = self.exec_sq(*sq, o, false).await?;
                        ensure!(q.out.columns.len() == 1, sem_err!("Operand should contain 1 column(s)"));
                        let info = qcol(&q, 0);
                        let items = q.out.rows.into_iter().map(|mut r| if !r.is_empty() { r.swap_remove(0) } else { D::Null });
                        let sid = is.register_with_collation_info(items.collect(), info);
                        Ok(make_quant_expr(inner_l, &compare_op, sid, true))
                    }
                    E::Exists { subquery, negated } => {
                        let q = self.exec_sq(*subquery, o, true).await?; Ok(E::Value(Value::Boolean(!q.out.rows.is_empty() ^ negated).into()))
                    }
                    E::BinaryOp { left, op, right }
                        if matches!(op, Bo::Eq | Bo::NotEq | Bo::Lt | Bo::LtEq | Bo::Gt | Bo::GtEq | Bo::Spaceship)
                            && ((matches!(left.as_ref(), E::Tuple(_)) && matches!(right.as_ref(), E::Subquery(_)))
                                || (matches!(right.as_ref(), E::Tuple(_)) && matches!(left.as_ref(), E::Subquery(_)))
                                || (matches!(left.as_ref(), E::Subquery(_)) && matches!(right.as_ref(), E::Subquery(_)))) =>
                    {
                        let mat_row_sq = |sq: Box<Query>, want_w: Option<usize>| async move {
                            let q = self.exec_sq(*sq, o, false).await?;
                            let w = q.out.columns.len();
                            if let Some(ew) = want_w {
                                ensure!(w == ew, sem_err!("Operand should contain {ew} column(s)"));
                            }
                            ensure!(q.out.rows.len() <= 1, DbError::SubqueryMoreThanOneRow);
                            if w == 1 && want_w.is_none() {
                                let (c, k) = qcol(&q, 0);
                                Ok(wrap_scalar_lit(q.out.rows.first().and_then(|r| r.first()).unwrap_or(&D::Null), c, k))
                            } else {
                                let elems: Vec<E> = if let Some(row) = q.out.rows.first() {
                                    (0..w).map(|j| {
                                        let (c, k) = qcol(&q, j);
                                        wrap_scalar_lit(row.get(j).unwrap_or(&D::Null), c, k)
                                    }).collect()
                                } else {
                                    vec![null_expr(); w]
                                };
                                Ok(E::Tuple(elems))
                            }
                        };
                        let (ml, mr) = match (*left, *right) {
                            (E::Tuple(ls), E::Subquery(sq)) => {
                                let w = ls.len();
                                let mut mls = Vec::with_capacity(w);
                                for le in ls { mls.push(self.mat_sq(le, o, is).await?); }
                                let r_tup = mat_row_sq(sq, Some(w)).await?;
                                (E::Tuple(mls), r_tup)
                            }
                            (E::Subquery(sq), E::Tuple(rs)) => {
                                let w = rs.len();
                                let l_tup = mat_row_sq(sq, Some(w)).await?;
                                let mut mrs = Vec::with_capacity(w);
                                for re in rs { mrs.push(self.mat_sq(re, o, is).await?); }
                                (l_tup, E::Tuple(mrs))
                            }
                            (E::Subquery(lsq), E::Subquery(rsq)) => {
                                let l_res = mat_row_sq(lsq, None).await?;
                                let lw = match &l_res { E::Tuple(v) => Some(v.len()), _ => Some(1) };
                                let r_res = mat_row_sq(rsq, lw).await?;
                                let r_eff = match (&l_res, r_res) {
                                    (E::Tuple(_), r) => r,
                                    (_, E::Tuple(mut v)) if v.len() == 1 => v.pop().unwrap(),
                                    (_, r) => r,
                                };
                                (l_res, r_eff)
                            }
                            _ => unreachable!(),
                        };
                        Ok(E::BinaryOp { left: Box::new(ml), op, right: Box::new(mr) })
                    }
                    E::Subquery(sq) => {
                        let q = self.exec_sq(*sq, o, false).await?; ensure!(q.out.columns.len() == 1, sem_err!("Operand should contain 1 column(s)"));
                        ensure!(q.out.rows.len() <= 1, DbError::SubqueryMoreThanOneRow); let (c, k) = qcol(&q, 0);
                        Ok(wrap_scalar_lit(q.out.rows.first().and_then(|r| r.first()).unwrap_or(&D::Null), c, k))
                    }
                    E::Case { case_token, end_token, operand, conditions, else_result } => {
                        let operand = match operand { Some(x) => Some(Box::new(self.mat_sq(*x, o, is).await?)), None => None };
                        let (mut sc, mut op_eval) = (true, None); if let Some(x) = operand.as_deref() {
                            match try_eval_sc(x, o)? { Some(v) => op_eval = Some((v, expr_collation_info(x, es))), None => sc = false }
                        }
                        let mut nc = Vec::with_capacity(conditions.len()); for mut cw in conditions {
                            cw.condition = self.mat_sq(cw.condition, o, is).await?; if sc {
                                if let Some(cv) = try_eval_sc(&cw.condition, o)? {
                                    if case_when_hit(op_eval.as_ref(), &cv, &cw.condition, es) { return self.mat_sq(cw.result, o, is).await; }
                                    nc.push(cw); continue;
                                }
                                sc = false;
                            }
                            cw.result = self.mat_sq(cw.result, o, is).await?; nc.push(cw);
                        }
                        let el = match else_result { Some(x) => Some(Box::new(self.mat_sq(*x, o, is).await?)), None => None };
                        ret_if!(sc => Ok(el.map_or_else(null_expr, |x| *x)));
                        Ok(E::Case { case_token, end_token, operand, conditions: nc, else_result: el })
                    }
                    E::Function(mut f) if is_short_circuit_fn(&f) => {
                        let fname = obj_uc(&f.name); let FunctionArguments::List(ref mut list) = f.args else { unreachable!() };
                        let wrap = |x| FunctionArg::Unnamed(FunctionArgExpr::Expr(x));
                        let raw: Vec<E> = std::mem::take(&mut list.args).into_iter().map(|a| match a {
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => x, _ => unreachable!(),
                            }).collect();
                        if fname == "IF" {
                            let [ce, te, ee]: [E; 3] = raw.try_into().unwrap(); let ce = self.mat_sq(ce, o, is).await?;
                            if let Some(cv) = try_eval_sc(&ce, o)? {
                                let branch = if cv.as_bool() == Some(true) { te } else { ee }; return self.mat_sq(branch, o, is).await;
                            }
                            list.args = [ce, self.mat_sq(te, o, is).await?, self.mat_sq(ee, o, is).await?].into_iter().map(wrap).collect();
                        } else {
                            let (mut kept, mut sc) = (Vec::with_capacity(raw.len()), true); for a in raw {
                                let m = self.mat_sq(a, o, is).await?; if sc {
                                    match try_eval_sc(&m, o)? {
                                        Some(v) if !v.is_null() => { let (c, k) = expr_collation_info(&m, es); return Ok(wrap_scalar_lit(&v, c, k)); }
                                        Some(_) => continue, None => sc = false,
                                    }
                                }
                                kept.push(wrap(m));
                            }
                            ret_if!(sc => Ok(null_expr())); if kept.len() == 1
                                && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(only))) = kept.pop()
                            { return Ok(only); }
                            list.args = kept;
                        }
                        Ok(E::Function(f))
                    }
                    E::BinaryOp { left, op: op @ (Bo::And | Bo::Or), right } if expr_has_subquery(&right) => {
                        let is_or = matches!(op, Bo::Or); let left = self.mat_sq(*left, o, is).await?;
                        if let Some(lv) = try_eval_sc(&left, o)? && lv.as_bool() == Some(is_or)
                        { return Ok(E::Value(Value::Boolean(is_or).into())); }
                        let right = self.mat_sq(*right, o, is).await?; Ok(E::BinaryOp { left: Box::new(left), op, right: Box::new(right) })
                    }
                    _ => {
                        let mut slots = Vec::new(); extract_tagged(&mut e, "__smdb_mat_", &mut slots, |s| {
                            let is_row_sq_cmp = matches!(
                                s,
                                E::BinaryOp { left, op, right }
                                    if matches!(op, Bo::Eq | Bo::NotEq | Bo::Lt | Bo::LtEq | Bo::Gt | Bo::GtEq | Bo::Spaceship)
                                        && ((matches!(left.as_ref(), E::Tuple(_)) && matches!(right.as_ref(), E::Subquery(_)))
                                            || (matches!(right.as_ref(), E::Tuple(_)) && matches!(left.as_ref(), E::Subquery(_)))
                                            || (matches!(left.as_ref(), E::Subquery(_)) && matches!(right.as_ref(), E::Subquery(_))))
                            );
                            let t = is_row_sq_cmp || matches!(
                                s, E::Subquery(_) | E::Exists { .. } | E::Case { .. } | E::In { target: InTarget::Subquery(_),.. }
                                    | E::AnyOp { .. } | E::AllOp { .. }
                            ) || matches!(s, E::Function(f) if is_short_circuit_fn(f))
                                || matches!(s, E::BinaryOp { op: Bo::And | Bo::Or, right, .. } if expr_has_subquery(right));
                            t && expr_has_subquery(s)
                        }); if !slots.is_empty() {
                            let mut done = HashMap::with_capacity(slots.len());
                            for (tag, sub) in slots { done.insert(tag, self.mat_sq(sub, o, is).await?); }
                            subst_tags(&mut e, done);
                        }
                        Ok(e)
                    }
                }
            })
        }
        pub(super) async fn exec_ro(self, query: Query) -> Res<QueryOut> {
            ensure!(query.locks.is_empty(), unsup!("locking clause FOR UPDATE/FOR SHARE is not allowed in subqueries, views, or derived tables"));
            let mut temp = self.1.map(snapshot_tx_for_dml); let res = exec_query((self.0, temp.as_mut(), self.2), query).await;
            if let (Some(orig), Some(t)) = (self.1, temp.as_ref()) { orig.observe_read_ts(t.max_observed_read_ts()); }
            res
        }
    }
}
impl<'a> QEnv<'a> {
    #[inline(never)]
    pub(super) fn exec_ro_boxed<'b>(self, query: Query) -> QFut<'b> where 'a: 'b {
        Box::pin(self.exec_ro(query))
    }
}
fns! {
    pub(super) fn has_aggregate_in_projection(items: &[Si]) -> bool { items.iter().any(|i| select_item_expr(i).is_some_and(expr_contains_agg)) }
    pub(super) fn resolve_select_aliases(e: &E, proj: &[Si], sc: &Scope, agg: bool, cl: &str) -> Res<E> {
        let mut out = e.clone(); expr_visit_no_subquery_mut(&mut out, &mut |sub| {
            // Arguments inside aggregate calls (e.g. `SUM(val)` when `SUM(val) AS val`) must
            // resolve against base columns, never substitute into nested `SUM(SUM(val))`.
            if let E::Function(f) = sub && f.over.is_none() && is_agg_fn_name(&obj_uc(&f.name)) { return Ok(false); }
            if let E::Identifier(id) = sub {
                let not_in = matches!(sc.resolve(None, &id.value), Err(DbError::ColumnNotFound(_)));
                // BUG-74: in HAVING / ORDER BY (with aggregates), explicit SELECT aggregate aliases take priority.
                if not_in || (agg && matches!(cl, "HAVING" | "ORDER BY")) {
                    let mut matched = None; for (pe, a) in proj.iter().filter_map(item_alias) {
                        if eq_ci(&a, &id.value) {
                            ensure!(matched.is_none(), sem_err!("column '{}' in {cl} is ambiguous", id.value)); matched = Some(pe);
                        }
                    }
                    if let Some(pe) = matched && (not_in || expr_contains_agg(pe))
                    {
                        let bad = expr_has_window(pe) || (!agg && expr_contains_agg(pe));
                        ensure!(!bad, sem_err!("cannot reference '{}' in {cl}", id.value)); *sub = pe.clone(); return Ok(false);
                    }
                }
            }
            Ok(true)
        })?; Ok(out)
    }
    pub(super) fn resolve_group_by_exprs(group_exprs: &[E], projection: &[Si], scope: &Scope) -> Res<Vec<E>> {
        group_exprs.iter().map(|e| {
                let Some(pos) = order_pos(e) else { return resolve_select_aliases(e, projection, scope, false, "GROUP BY"); };
                let item = pos.checked_sub(1).and_then(|i| projection.get(i)).ok_or_else(|| sem_err!("GROUP BY position {pos} out of range"))?;
                let pe = select_item_expr(item).ok_or_else(|| sem_err!("cannot reference wildcard at GROUP BY position {pos}"))?;
                let bad = expr_contains_agg(pe) || expr_has_window(pe); ensure!(!bad, sem_err!("cannot group on position {pos}")); Ok(pe.clone())
            }).collect()
    }
}
items! {
    #[derive(Clone, Copy)]
    pub(super) struct AggCtx<'a>(QEnv<'a>, &'a [&'a Row], &'a Scope, &'a [E]); impl<'a> AggCtx<'a> {
        fn rep_outer(self) -> Option<OuterRef<'a>> { self.1.first().map(|r| (r.as_slice(), self.2)) }
        fn matches_rollup_null(self, e: &E) -> bool {
            if self.3.is_empty() { return false; }
            let e_ci = try_resolve_col(e, self.2);
            self.3.iter().any(|rn| rn == e || (e_ci.is_some() && e_ci == try_resolve_col(rn, self.2)))
        }
        fn apply_rollup_nulls(self, expr: &mut E) -> Res<()> {
            if self.3.is_empty() { return Ok(()); }
            expr_visit_no_subquery_mut(expr, &mut |sub| {
                if self.matches_rollup_null(sub) {
                    *sub = null_expr();
                    return Ok(false);
                }
                Ok(true)
            })
        }
        async fn replace_leaves(self, expr: &mut E) -> Res<()> {
            let mut leaves = Vec::new(); extract_tagged(expr, "__agg_leaf_", &mut leaves, |e| {
                let E::Function(f) = e else { return false }; if f.over.is_some() { *e = null_expr(); return false; }
                let u = obj_uc(&f.name);
                is_agg_fn_name(&u) || u == "GROUPING"
            }); let mut resolved = HashMap::with_capacity(leaves.len()); for (synth, leaf) in leaves {
                let E::Function(f) = leaf else { continue };
                let fn_name = obj_uc(&f.name);
                if fn_name == "GROUPING" {
                    let args = fn_arg_exprs(&f.args);
                    ensure!(!args.is_empty() && args.len() <= 64, sem_err!("GROUPING() requires 1..64 arguments"));
                    let mut mask = 0i64;
                    for a in args {
                        mask = (mask << 1) | i64::from(self.matches_rollup_null(a));
                    }
                    resolved.insert(synth, datum_to_ast_expr(&D::Int64(mask)));
                    continue;
                }
                let val = Box::pin(self.eval_fn(&f)).await?;
                let lit = datum_to_ast_expr(&val);
                let eff = if matches!(fn_name.as_str(), "MIN" | "MAX") && matches!(val, D::String(_) | D::Enum(_, _)) {
                    let (col, coerc) = fn_arg_exprs(&f.args).first().map_or((Coll::Utf8mb4Bin, Coerc::Default), |a| expr_collation_info(a, self.2));
                    if coerc == Coerc::Explicit { wrap_explicit_collation(lit, col) } else { wrap_column_collation(lit, col) }
                } else { lit }; resolved.insert(synth, eff);
            }
            subst_tags(expr, resolved); Ok(())
        }
        fn eval<'b>(self, expr: &'b E) -> BoxFut<'b, Res<D>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let has_lazy = |e: &E| {
                    visit_expressions(e, |s| match s {
                        E::Case { .. } | E::BinaryOp { op: Bo::And | Bo::Or, .. } => Cf::Break(()), _ => Cf::Continue(()),
                    }).is_break()
                }; match expr {
                    E::Nested(i) => self.eval(i).await, E::BinaryOp { left, op: op @ (Bo::And | Bo::Or), right } => {
                        let is_or = matches!(op, Bo::Or); let l = self.eval(left).await?.as_bool();
                        ret_if!(l == Some(is_or) => Ok(D::Bool(is_or))); let r = self.eval(right).await?.as_bool(); Ok(match (l, r) {
                            (_, Some(b)) if b == is_or => D::Bool(is_or), (Some(a), Some(b)) if a != is_or && b != is_or => D::Bool(!is_or),
                            _ => D::Null,
                        })
                    }
                    E::BinaryOp { left, op, right } if has_lazy(left) || has_lazy(right) => {
                        let (lv, rv) = (self.eval(left).await?, self.eval(right).await?); let lc = expr_collation_info(left, self.2);
                        let col = combine_collation_info(lc, expr_collation_info(right, self.2)).0; eval_binary_datum(&lv, op, &rv, col)
                    }
                    E::Case { operand, conditions, else_result,.. } => {
                        let op_v = match operand { Some(e) => Some((self.eval(e).await?, expr_collation_info(e, self.2))), None => None };
                        for cw in conditions {
                            let cond = self.eval(&cw.condition).await?;
                            if case_when_hit(op_v.as_ref(), &cond, &cw.condition, self.2) { return self.eval(&cw.result).await; }
                        }
                        match else_result { Some(e) => self.eval(e).await, None => Ok(D::Null) }
                    }
                    other => {
                        let mut rw = other.clone();
                        let has_grp = expr_any_no_subquery(&rw, &|sub| matches!(sub, E::Function(f) if f.over.is_none() && eq_ci(&object_name_last(&f.name), "GROUPING")));
                        if expr_contains_agg(&rw) || has_grp { self.replace_leaves(&mut rw).await?; }
                        self.apply_rollup_nulls(&mut rw)?;
                        let mut rs = InSetScope::new(); if expr_has_subquery(&rw) { rw = self.0.mat_sq(rw, self.rep_outer(), &mut rs).await?; }
                        let rep = self.1.first().copied().map_or(&[][..], Vec::as_slice); eval_expr(&rw, rep, self.2)
                    }
                }
            })
        }
        async fn eval_fn(self, f: &Function) -> Res<D> {
            use bigdecimal::BigDecimal as Bd;
            use sqlparser::ast::FunctionArgumentClause as Fac;
            let fname = obj_uc(&f.name); let (distinct, is_wc, arg_exprs, raw_len, clauses) = match &f.args {
                FunctionArguments::List(l) => (
                    matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)),
                    l.args.iter().any(|a| { matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_))) }),
                    fn_arg_exprs(&f.args), l.args.len(), l.clauses.as_slice(),
                ), _ => (false, false, Vec::new(), 0, &[][..]),
            }; let ok = matches!(
                fname.as_str(),
                "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "JSON_ARRAYAGG" | "JSON_OBJECTAGG"
                    | "GROUP_CONCAT" | "ANY_VALUE" | "STDDEV" | "STD" | "STDDEV_POP" | "STDDEV_SAMP"
                    | "VARIANCE" | "VAR_POP" | "VAR_SAMP" | "BIT_AND" | "BIT_OR" | "BIT_XOR"
            );
            ensure!(ok, unsup!("aggregate {fname}")); if is_wc {
                ensure!(fname == "COUNT" && !distinct && raw_len == 1, DbError::SyntaxError(format!("invalid wildcard argument in {fname}()")));
            }
            let filter = f.filter.as_deref();
            if matches!(fname.as_str(), "BIT_AND" | "BIT_OR" | "BIT_XOR") {
                ensure!(arg_exprs.len() == 1 && raw_len == 1, DbError::SyntaxError(format!("{fname}() requires 1 argument")));
                let mut acc: u64 = if fname == "BIT_AND" { u64::MAX } else { 0 };
                let mut seen: Option<HashSet<u64>> = distinct.then(HashSet::new);
                for (idx, r) in self.1.iter().enumerate() {
                    self.0.0.tick(idx)?;
                    if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                    let v = self.0.eval_mat(arg_exprs[0], r, self.2).await?;
                    cont_if!(v.is_null());
                    let u = match &v {
                        D::UInt64(u) => *u,
                        D::Int64(i) => *i as u64,
                        D::Bool(b) => u64::from(*b),
                        other => other.as_i64().map(|i| i as u64)
                            .or_else(|| other.as_f64().map(|f| f.round() as i64 as u64))
                            .unwrap_or(0),
                    };
                    if let Some(ref mut s) = seen {
                        if !s.insert(u) { continue; }
                        self.0.0.charge_mem(16)?;
                    }
                    match fname.as_str() {
                        "BIT_AND" => acc &= u,
                        "BIT_OR" => acc |= u,
                        "BIT_XOR" => acc ^= u,
                        _ => unreachable!(),
                    }
                }
                return Ok(D::UInt64(acc));
            }
            if fname == "GROUP_CONCAT" {
                ensure!(!arg_exprs.is_empty() && arg_exprs.len() == raw_len, DbError::SyntaxError("GROUP_CONCAT() requires at least 1 argument".into()));
                let (mut sep, mut ob_exprs) = (",".to_string(), Vec::<&Obe>::new());
                for cl in clauses {
                    match cl {
                        Fac::Separator(vw) => {
                            sep = match &vw.value {
                                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
                                _ => vw.value.to_string(),
                            };
                        }
                        Fac::OrderBy(obs) => ob_exprs.extend(obs.iter()),
                        _ => {}
                    }
                }
                let ob_colls: Vec<Coll> = ob_exprs.iter().map(|o| expr_collation(&o.expr, self.2)).collect();
                let ob_dirs: Vec<(bool, Option<bool>)> = ob_exprs.iter().map(|o| (!matches!(o.options.sort, Some(OrderBySort::Desc)), o.options.nulls_first)).collect();
                let gc_col = arg_exprs.iter().fold((Coll::Utf8mb4Bin, Coerc::Default), |a, e| combine_collation_info(a, expr_collation_info(e, self.2))).0;
                let mut entries: Vec<(String, Vec<D>)> = Vec::new();
                let mut seen: HashSet<EqKey> = HashSet::new();
                let d_to_str = |v: &D| -> String {
                    match v {
                        D::String(s) | D::Enum(_, s) => s.clone(),
                        _ => v.cast_to(&Dt::Text).ok().and_then(|d| if let D::String(s) = d { Some(s) } else { None }).unwrap_or_default(),
                    }
                };
                for (idx, r) in self.1.iter().enumerate() {
                    self.0.0.tick(idx)?;
                    if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                    let mut piece = String::new();
                    let mut any_null = false;
                    for e in &arg_exprs {
                        let v = self.0.eval_mat(e, r, self.2).await?;
                        if v.is_null() { any_null = true; break; }
                        piece.push_str(&d_to_str(&v));
                    }
                    cont_if!(any_null);
                    if distinct {
                        let dk = EqKey::from_datum(&D::String(piece.clone()), gc_col);
                        if !seen.insert(dk) { continue; }
                        self.0.0.charge_mem(piece.len() as u64 + 32)?;
                    }
                    let mut ok_vals = Vec::with_capacity(ob_exprs.len());
                    for o in &ob_exprs { ok_vals.push(self.0.eval_mat(&o.expr, r, self.2).await?); }
                    let ok_bytes = if ok_vals.is_empty() { 0 } else { approx_row_bytes(&ok_vals) };
                    self.0.0.charge_mem(piece.len() as u64 + ok_bytes + 64)?;
                    entries.push((piece, ok_vals));
                }
                ret_if!(entries.is_empty() => Ok(D::Null));
                if !ob_exprs.is_empty() {
                    entries.sort_by(|a, b| cmp_key_vecs(&a.1, &b.1, &ob_dirs, &ob_colls));
                }
                let max_len = crate::session::group_concat_max_len();
                let mut res = String::new();
                let mut truncated = false;
                let floor_utf8 = |text: &str, max_b: usize| -> usize {
                    let mut cut = max_b.min(text.len());
                    while cut > 0 && !text.is_char_boundary(cut) {
                        cut -= 1;
                    }
                    cut
                };
                for (i, (s, _)) in entries.into_iter().enumerate() {
                    let sep_len = if i > 0 { sep.len() } else { 0 };
                    let add_len = sep_len.saturating_add(s.len());
                    ensure!(res.len().saturating_add(add_len) <= 16 * 1024 * 1024, DbError::QueryLimitExceeded("GROUP_CONCAT exceeded 16 MiB limit".into()));
                    if res.len() >= max_len {
                        truncated = true;
                        break;
                    }
                    self.0.0.charge_mem(add_len.min(max_len - res.len()) as u64)?;
                    if i > 0 {
                        let rem = max_len - res.len();
                        if sep.len() <= rem {
                            res.push_str(&sep);
                        } else {
                            let cut = floor_utf8(&sep, rem);
                            res.push_str(&sep[..cut]);
                            truncated = true;
                            break;
                        }
                    }
                    let rem = max_len - res.len();
                    if s.len() <= rem {
                        res.push_str(&s);
                    } else {
                        let cut = floor_utf8(&s, rem);
                        res.push_str(&s[..cut]);
                        truncated = true;
                        break;
                    }
                }
                if truncated {
                    crate::session::push_warning(simpledb_common::SqlWarning::warning(
                        1260,
                        "Row 1 was cut by GROUP_CONCAT()",
                    ));
                }
                return Ok(D::String(res));
            }
            if fname == "JSON_OBJECTAGG" {
                ensure!(arg_exprs.len() == 2 && raw_len == 2, DbError::SyntaxError("JSON_OBJECTAGG() requires 2 arguments".into()));
                let mut map = serde_json::Map::new();
                for (idx, r) in self.1.iter().enumerate() {
                    self.0.0.tick(idx)?;
                    if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                    let k = self.0.eval_mat(arg_exprs[0], r, self.2).await?;
                    ensure!(!k.is_null(), DbError::InvalidJson("JSON documents may not contain NULL member names".into()));
                    let v = self.0.eval_mat(arg_exprs[1], r, self.2).await?;
                    let ks = match &k {
                        D::String(s) | D::Enum(_, s) => s.clone(),
                        _ => k.cast_to(&Dt::Text).ok().and_then(|d| if let D::String(s) = d { Some(s) } else { None }).unwrap_or_default(),
                    };
                    self.0.0.charge_mem(ks.len() as u64 + approx_row_bytes(std::slice::from_ref(&v)) + 32)?;
                    map.insert(ks, datum_to_jsonb_value(&v).as_ref().to_serde_value());
                }
                return Ok(if map.is_empty() { D::Null } else { D::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Object(map))?) });
            }
            if fname == "ANY_VALUE" {
                ensure!(arg_exprs.len() == 1 && raw_len == 1, DbError::SyntaxError("ANY_VALUE() requires 1 argument".into()));
                for (idx, r) in self.1.iter().enumerate() {
                    self.0.0.tick(idx)?;
                    if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                    return self.0.eval_mat(arg_exprs[0], r, self.2).await;
                }
                return Ok(D::Null);
            }
            let is_cstar = fname == "COUNT" && is_wc; let is_multi_cd = fname == "COUNT" && distinct && arg_exprs.len() > 1; ensure!(
                is_cstar || is_multi_cd || (arg_exprs.len() == 1 && raw_len == 1),
                if arg_exprs.is_empty() { sem_err!("{fname}() requires an argument") } else { DbError::SyntaxError(format!("invalid argument count ({raw_len}) for aggregate {fname}()")) }
            ); ensure!(!is_multi_cd || arg_exprs.len() == raw_len, DbError::SyntaxError("invalid argument in COUNT(DISTINCT ...)".into()));
            let arg = arg_exprs.first().copied();
            if matches!(fname.as_str(), "STDDEV" | "STD" | "STDDEV_POP" | "STDDEV_SAMP" | "VARIANCE" | "VAR_POP" | "VAR_SAMP") {
                let (mut n, mut mean, mut m2) = (0u64, 0.0f64, 0.0f64);
                let mut seen_bits: Option<HashSet<u64>> = distinct.then(HashSet::new);
                for (idx, r) in self.1.iter().enumerate() {
                    self.0.0.tick(idx)?;
                    if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                    let v = self.0.eval_mat(arg.unwrap(), r, self.2).await?;
                    cont_if!(v.is_null());
                    if let Some(x) = v.as_f64() {
                        if let Some(ref mut sb) = seen_bits {
                            let norm = if x == 0.0 { 0.0f64 } else { x };
                            let bits = if norm.is_nan() { f64::NAN.to_bits() } else { norm.to_bits() };
                            if !sb.insert(bits) { continue; }
                            self.0.0.charge_mem(24)?;
                        }
                        n += 1;
                        let delta = x - mean;
                        mean += delta / (n as f64);
                        let delta2 = x - mean;
                        m2 += delta * delta2;
                    }
                }
                let is_samp = matches!(fname.as_str(), "STDDEV_SAMP" | "VAR_SAMP");
                let is_std = matches!(fname.as_str(), "STDDEV" | "STD" | "STDDEV_POP" | "STDDEV_SAMP");
                if n == 0 || (is_samp && n < 2) { return Ok(D::Null); }
                let raw_var = m2 / if is_samp { (n - 1) as f64 } else { n as f64 };
                let var = if raw_var < 0.0 { 0.0 } else { raw_var };
                return Ok(D::Float64(if is_std { var.sqrt() } else { var }));
            }
            ret_if!(is_cstar && filter.is_none() => Ok(D::Int64(self.1.len() as i64))); if is_multi_cd {
                let arg_cols: Vec<Coll> = arg_exprs.iter().map(|a| expr_collation(a, self.2)).collect();
                let det = arg_exprs.iter().all(|e| is_deterministic_expr(e));
                let (mut cnt, mut seen, mut seen_exact, mut seen_idx, mut exact) =
                    (0usize, HashSet::<Vec<EqKey>>::new(), Vec::<Row>::new(), Vec::<usize>::new(), false);
                let mut col_flags = vec![0u8; arg_cols.len()]; for (idx, r) in self.1.iter().enumerate() {
                    self.0.0.tick(idx)?; if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                    let mut vals = Vec::with_capacity(arg_exprs.len()); let mut has_null = false;
                    for e in &arg_exprs {
                        let v = self.0.eval_mat(e, r, self.2).await?; if v.is_null() { has_null = true; break; }
                        vals.push(v);
                    }
                    cont_if!(has_null);
                    let hit_exact = update_exact_col_flags(&vals, &arg_cols, &mut col_flags);
                    if !exact && hit_exact {
                        exact = true; seen.clear();
                        if det && !seen_idx.is_empty() {
                            seen_exact.reserve(seen_idx.len());
                            for (si, ri) in seen_idx.drain(..).enumerate() {
                                if (si & 255) == 0 { self.0.0.qos.check_deadline()?; }
                                let mut prev = Vec::with_capacity(arg_exprs.len());
                                for e in &arg_exprs { prev.push(self.0.eval_mat(e, self.1[ri], self.2).await?); }
                                seen_exact.push(prev);
                            }
                        }
                    }
                    let is_new = if exact {
                        let mut dup = false;
                        for (si, o) in seen_exact.iter().enumerate() {
                            if (si & 1023) == 0 { self.0.0.qos.check_deadline()?; }
                            if rows_eq_col(o, &vals, &arg_cols) { dup = true; break; }
                        }
                        if !dup { self.0.0.charge_mem(approx_row_bytes(&vals) + 32)?; seen_exact.push(vals); }
                        !dup
                    } else {
                        let k = normalize_row_key(&vals, &arg_cols); let ins = seen.insert(k);
                        if ins {
                            self.0.0.charge_mem(approx_row_bytes(&vals) + 32)?;
                            if det { seen_idx.push(idx); } else { seen_exact.push(vals); }
                        }
                        ins
                    }; if is_new { cnt += 1; }
                }
                return Ok(D::Int64(cnt as i64));
            }
            enum Sum { I(i128), W(Bd), F(f64) }
            let to_f = |s: &Sum| match s { Sum::I(i) => *i as f64, Sum::W(w) => w.to_f64().unwrap_or(0.0), Sum::F(f) => *f };
            let (arg_col, mut cnt, mut sum, mut best) = (arg.map_or(Coll::Utf8mb4Bin, |a| expr_collation(a, self.2)), 0usize, Sum::I(0), None::<D>);
            let det_single = arg.is_some_and(is_deterministic_expr);
            let (mut arr, mut seen, mut seen_exact, mut seen_idx, mut dflags, mut exact_single) =
                (Vec::new(), None::<HashSet<EqKey>>, Vec::<D>::new(), Vec::<usize>::new(), vec![0u8; 1], false);
            for (idx, r) in self.1.iter().enumerate() {
                self.0.0.tick(idx)?; if let Some(flt) = filter { cont_if!(!self.0.eval_pred(flt, r, self.2).await?); }
                if is_cstar { cnt += 1; continue; }
                let mut v = self.0.eval_mat(arg.unwrap(), r, self.2).await?; if matches!(fname.as_str(), "SUM" | "AVG") && let D::Jsonb(ref j) = v
                    && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none()
                { v = j.as_ref().to_datum(); }
                cont_if!(v.is_null() && fname != "JSON_ARRAYAGG"); if distinct && !matches!(fname.as_str(), "MIN" | "MAX") {
                    let hit_exact = update_exact_col_flags(std::slice::from_ref(&v), &[arg_col], &mut dflags);
                    if !exact_single && hit_exact {
                        exact_single = true; seen = None;
                        if det_single && !seen_idx.is_empty() {
                            seen_exact.reserve(seen_idx.len());
                            for (si, ri) in seen_idx.drain(..).enumerate() {
                                if (si & 255) == 0 { self.0.0.qos.check_deadline()?; }
                                let mut pv = self.0.eval_mat(arg.unwrap(), self.1[ri], self.2).await?;
                                if matches!(fname.as_str(), "SUM" | "AVG") && let D::Jsonb(ref j) = pv
                                    && j.as_ref().object_len().is_none() && j.as_ref().array_len().is_none()
                                { pv = j.as_ref().to_datum(); }
                                seen_exact.push(pv);
                            }
                        }
                    }
                    let is_new = if exact_single {
                        let mut dup = false;
                        for (si, o) in seen_exact.iter().enumerate() {
                            if (si & 1023) == 0 { self.0.0.qos.check_deadline()?; }
                            if cmp_datum_collation(o, &v, arg_col) == Ord::Equal { dup = true; break; }
                        }
                        if !dup { seen_exact.push(v.clone()); }
                        !dup
                    } else {
                        let ins = seen.get_or_insert_with(HashSet::new).insert(EqKey::from_datum(&v, arg_col));
                        if ins {
                            if det_single { seen_idx.push(idx); } else { seen_exact.push(v.clone()); }
                        }
                        ins
                    }; cont_if!(!is_new); self.0.0.charge_mem(approx_row_bytes(std::slice::from_ref(&v)) + 32)?;
                }
                match fname.as_str() {
                    "COUNT" => cnt += 1, "SUM" | "AVG" => {
                        cnt += 1; sum = match (sum, &v) {
                            (Sum::F(f), _) => Sum::F(v.as_f64().map_or(f, |x| f + x)), (s, D::Float64(x)) => Sum::F(to_f(&s) + x),
                            (Sum::I(a), D::Int64(i)) => a.checked_add(i128::from(*i)).map_or_else(|| Sum::W(Bd::from(a) + Bd::from(*i)), Sum::I),
                            (s, _) if matches!(v, D::WideDecimal(_)) || v.as_decimal().is_some() => {
                                match v.as_big_decimal() {
                                    Some(n) => Sum::W(match s { Sum::I(i) => Bd::from(i) + n, Sum::W(w) => w + n, Sum::F(_) => unreachable!() }),
                                    None => s,
                                }
                            }
                            (s, _) => match v.as_f64() { Some(x) => Sum::F(to_f(&s) + x), None => s },
                        };
                    }
                    "MIN" | "MAX" => {
                        let gt = fname == "MAX"; let want = if gt { Ord::Greater } else { Ord::Less };
                        if best.as_ref().is_none_or(|c| cmp_datum_collation(&v, c, arg_col) == want)
                        { best = Some(v); }
                    }
                    "JSON_ARRAYAGG" => {
                        self.0.0.charge_mem(approx_row_bytes(std::slice::from_ref(&v)) + 32)?;
                        arr.push(datum_to_jsonb_value(&v).as_ref().to_serde_value());
                    }
                    _ => unreachable!(),
                }
            }
            Ok(match fname.as_str() {
                "COUNT" => D::Int64(cnt as i64), "SUM" | "AVG" if cnt == 0 => D::Null, "SUM" | "AVG" => match sum {
                    Sum::F(f) => D::Float64(if fname == "AVG" { f / cnt as f64 } else { f }), s => {
                        let tot = match s { Sum::I(i) => i128_to_sum_datum(i), Sum::W(w) => D::exact_decimal(w), _ => unreachable!() }; match tot {
                            _ if fname != "AVG" => tot, D::Decimal(d) => {
                                D::Decimal(d.checked_div(Decimal::from(cnt as i64)).ok_or_else(
                                    || DbError::DataOutOfRange("aggregate AVG overflow".into()),
                                )?)
                            }
                            D::WideDecimal(w) => { D::exact_decimal(((*w) / Bd::from(cnt as u64)).round(38).normalized()) }
                            _ => unreachable!(),
                        }
                    }
                }, "MIN" | "MAX" => best.unwrap_or(D::Null), "JSON_ARRAYAGG" if arr.is_empty() => D::Null,
                "JSON_ARRAYAGG" => { D::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(arr))?) }
                _ => unreachable!(),
            })
        }
    }
}
pub(super) fn extract_aggs_for_window(expr: &mut E, extra: &mut TagList) {
    extract_tagged(expr, "__win_agg_", extra, |e| matches!(e, E::Function(f) if f.over.is_none() && is_agg_fn_name(&obj_uc(&f.name))));
}
pub(super) fn case_when_hit(op_eval: Option<&(D, (Coll, Coerc))>, cv: &D, ce: &E, scope: &Scope) -> bool {
    match op_eval {
        Some((ov, oc)) => {
            let col = combine_collation_info(*oc, expr_collation_info(ce, scope)).0;
            !ov.is_null() && !cv.is_null() && cmp_datum_collation(ov, cv, col) == Ord::Equal
        }
        None => cv.as_bool() == Some(true),
    }
}
pub(super) type CteColMap = HashMap<String, StrSet>;
pub(super) type BindScope<'a> = (&'a CteColMap, &'a StrSet, &'a StrSet);
fns! {
    pub(super) fn is_short_circuit_fn(f: &Function) -> bool {
        ret_if!(f.over.is_some() || f.filter.is_some() => false); let FunctionArguments::List(l) = &f.args else { return false; };
        let nm = obj_uc(&f.name); let ok = match nm.as_str() { "IF" => l.args.len() == 3, "COALESCE" | "IFNULL" => !l.args.is_empty(), _ => false };
        ok && l.args.iter().all(|a| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_))))
    }
    pub(super) fn table_alias_cols(a: &TableAlias) -> StrSet { a.columns.iter().map(|c| lc(&ident_name(&c.name))).collect() }
    pub(super) fn subq_slot_mut(e: &mut E) -> Option<(&mut Box<Query>, bool)> {
        match e {
            E::Subquery(sq) | E::Exists { subquery: sq, .. } => Some((sq, false)),
            E::In { target: InTarget::Subquery(sq), .. } => Some((sq, true)),
            E::AnyOp { right, .. } | E::AllOp { right, .. } => match right.as_mut() { E::Subquery(sq) => Some((sq, true)), _ => None },
            _ => None,
        }
    }
    pub(super) fn expr_has_conditional_subquery(expr: &E) -> bool {
        visit_expressions(expr, |e| {
            let hit = match e {
                E::Case { conditions, else_result,.. } => {
                    conditions.iter().any(|c| expr_has_subquery(&c.result) || expr_has_subquery(&c.condition))
                        || else_result.as_deref().is_some_and(expr_has_subquery)
                }
                E::Function(f) => {
                    let (nm, args) = (obj_uc(&f.name), fn_arg_exprs(&f.args)); match nm.as_str() {
                        "IF" => { args.len() >= 3 && (expr_has_subquery(args[1]) || expr_has_subquery(args[2])) }
                        "COALESCE" | "IFNULL" => args.iter().skip(1).any(|a| expr_has_subquery(a)), _ => false,
                    }
                }
                E::BinaryOp { op: Bo::And | Bo::Or, right, .. } => expr_has_subquery(right), _ => false,
            }; if hit { Cf::Break(()) } else { Cf::Continue(()) }
        }).is_break()
    }
    pub(super) fn join_on_mut(op: &mut Jo) -> Option<&mut E> {
        match op {
            Jo::Inner(Jc::On(e)) | Jo::Join(Jc::On(e)) | Jo::CrossJoin(Jc::On(e)) | Jo::LeftOuter(Jc::On(e))
            | Jo::Left(Jc::On(e)) | Jo::RightOuter(Jc::On(e))
            | Jo::Right(Jc::On(e)) | Jo::FullOuter(Jc::On(e)) => Some(e), _ => None,
        }
    }
}
items! {
    #[derive(Clone, Copy)]
    pub(super) struct OuterBind<'a>(pub(super) QEnv<'a>, pub(super) &'a [D], pub(super) &'a Scope, pub(super) &'a std::sync::atomic::AtomicUsize); impl<'a> OuterBind<'a> {
        fn resolve(self, tbl: Option<&str>, col: &str) -> Res<Option<E>> {
            let Some(idx) = self.2.resolve(tbl, col).ok() else { return Ok(None); }; let Some(v) = self.1.get(idx) else { return Ok(None); };
            let add = datum_ast_bytes(v); let next = self.3.load(std::sync::atomic::Ordering::Relaxed).saturating_add(add); ensure!(
                next <= MAX_BOUND_AST_BYTES,
                DbError::QueryLimitExceeded(format!("correlated outer-binding AST size exceeds limit ({MAX_BOUND_AST_BYTES} bytes)"))
            ); self.0.0.qos.try_alloc(add as u64)?; self.3.store(next, std::sync::atomic::Ordering::Relaxed); let lit = datum_to_ast_expr(v);
            let coll = self.2.collation_of(tbl, col).unwrap_or(Coll::Utf8mb4Bin);
            Ok(Some(match v { D::String(_) | D::Enum(_, _) => wrap_column_collation(lit, coll), _ => lit }))
        }
        fn expr<'b>(self, expr: &'b mut E, bs: BindScope<'b>) -> BoxFut<'b, Res<()>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let (_, sa, sc) = bs; let empty_q = || {
                    let v = sqlparser::ast::Values { explicit_row: false, value_keyword: false, rows: Vec::new() };
                    Box::new(wrap_body_query(Box::new(Se::Values(v))))
                }; let mut subqs = Vec::new(); expr_visit_no_subquery_mut(expr, &mut |e| {
                    if let Some((sq, cont)) = subq_slot_mut(e) { subqs.push(std::mem::replace(sq, empty_q())); return Ok(cont); }
                    let bound = match e {
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                            let (t, c) = (&ids[ids.len() - 2].value, &ids[ids.len() - 1].value);
                            if !sa.contains(&lc(t)) { Some(self.resolve(Some(t), c)?) } else { Some(None) }
                        }
                        E::Identifier(id) if !sc.contains(&lc(&id.value)) => { Some(self.resolve(None, &id.value)?) }
                        _ => None,
                    }; if let Some(rep) = bound { if let Some(r) = rep { *e = r; } return Ok(false); }
                    Ok(true)
                })?; if !subqs.is_empty() {
                    for sq in &mut subqs { self.query(sq, bs).await?; }
                    let mut it = subqs.into_iter(); let _ = expr_visit_no_subquery_mut(expr, &mut |e| {
                        if let Some((sq, cont)) = subq_slot_mut(e) { if let Some(q) = it.next() { *sq = q; } return Ok(cont); }
                        Ok(true)
                    });
                }
                Ok(())
            })
        }
        fn set_expr<'b>(self, body: &'b mut Se, (ec, pa, pc): BindScope<'b>) -> BoxFut<'b, Res<()>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                match body {
                    Se::Select(sel) => {
                        let (mut aliases, mut cols) = (pa.clone(), pc.clone()); aliases.extend(collect_select_aliases(sel));
                        cols.extend(self.0.from_cols(&sel.from, ec, 0).await);
                        // BUG-104: derived tables live in outer query's scope (pa, pc).
                        for twj in &mut sel.from {
                            match &mut twj.relation {
                                Tf::Derived { subquery, .. } => self.query(subquery, (ec, pa, pc)).await?,
                                Tf::JsonTable { json_expr, .. } => self.expr(json_expr, (ec, pa, pc)).await?,
                                _ => {}
                            }
                            for j in &mut twj.joins {
                                match &mut j.relation {
                                    Tf::Derived { subquery, lateral, .. } => {
                                        if *lateral {
                                            self.query(subquery, (ec, &aliases, &cols)).await?;
                                        } else {
                                            self.query(subquery, (ec, pa, pc)).await?;
                                        }
                                    }
                                    Tf::JsonTable { json_expr, .. } => self.expr(json_expr, (ec, &aliases, &cols)).await?,
                                    _ => {}
                                }
                                if let Some(e) = join_on_mut(&mut j.join_operator) { self.expr(e, (ec, &aliases, &cols)).await?; }
                            }
                        }
                        let bs = (ec, &aliases, &cols); for e in sel.selection
                            .iter_mut().chain(sel.projection.iter_mut().filter_map(select_item_expr_mut))
                        { self.expr(e, bs).await?; }
                        let mut gcols = cols; gcols.extend(sel.projection.iter().filter_map(item_alias).map(|(_, a)| lc(&a)));
                        let gbs = (ec, &aliases, &gcols); if let Some(hv) = &mut sel.having { self.expr(hv, gbs).await?; }
                        if let GroupByExpr::Expressions(es, _) = &mut sel.group_by { for e in es { self.expr(e, gbs).await?; } }
                    }
                    Se::Query(q) => self.query(q, (ec, pa, pc)).await?,
                    Se::SetOperation { left, right, .. } => { self.set_expr(left, (ec, pa, pc)).await?; self.set_expr(right, (ec, pa, pc)).await?; }
                    _ => {}
                }
                Ok(())
            })
        }
        pub(super) fn query<'b>(self, query: &'b mut Query, (ec, pa, pc): BindScope<'b>) -> BoxFut<'b, Res<()>>
        where
            'a: 'b,
        {
            Box::pin(async move {
                let mut lctes = ec.clone(); if let Some(with) = &mut query.with {
                    for cte in &mut with.cte_tables {
                        let cn = lc(&ident_name(&cte.alias.name)); let acols = (!cte.alias.columns.is_empty()).then(|| table_alias_cols(&cte.alias));
                        if with.recursive {
                            let pre = match &acols {
                                Some(c) => c.clone(), None => match &*cte.query.body {
                                    Se::SetOperation { left, .. } => {
                                        let wq = wrap_body_query(left.clone()); self.0.query_cols(&wq, &lctes, 0).await
                                    }
                                    _ => self.0.query_cols(&cte.query, &lctes, 0).await,
                                },
                            }; lctes.insert(cn.clone(), pre);
                        }
                        self.query(&mut cte.query, (&lctes, pa, pc)).await?;
                        let cc = match acols { Some(c) => c, None => self.0.query_cols(&cte.query, &lctes, 0).await }; lctes.insert(cn, cc);
                    }
                }
                self.set_expr(&mut query.body, (&lctes, pa, pc)).await?; if query.order_by.is_some() {
                    let (mut cols, mut aliases) = (pc.clone(), pa.clone()); cols.extend(self.0.query_cols(query, &lctes, 0).await);
                    cols.extend(self.0.set_expr_cols(&query.body, &lctes, 0).await);
                    if let Se::Select(sel) = &*query.body { aliases.extend(collect_select_aliases(sel)); }
                    if let Some(OrderByKind::Expressions(es)) = query.order_by.as_mut().map(|o| &mut o.kind)
                    { for o in es { self.expr(&mut o.expr, (&lctes, &aliases, &cols)).await?; } }
                }
                Ok(())
            })
        }
    }
}
fns! {
    pub(super) fn wrap_scalar_lit(val: &D, col: Coll, coerc: Coerc) -> E {
        let lit = datum_to_ast_expr(val); ret_if!(!matches!(val, D::String(_) | D::Enum(_, _)) => lit);
        if coerc == Coerc::Explicit { wrap_explicit_collation(lit, col) }
        else if coerc == Coerc::Column || col != Coll::MysqlGeneralCi { wrap_column_collation(lit, col) } else { lit }
    }
    pub(super) fn try_eval_sc(e: &E, outer: Option<OuterRef<'_>>) -> Res<Option<D>> {
        let empty = Scope::default(); let (r, s) = outer.unwrap_or((&[], &empty));
        match eval_expr(e, r, s) { Ok(v) => Ok(Some(v)), Err(err) if outer.is_some() => Err(err), Err(_) => Ok(None) }
    }
    pub(crate) fn eval_strict_limit(e: &E, what: &str) -> Res<usize> {
        ensure!(!expr_has_subquery(e), sem_err!("{what} cannot contain a subquery")); let neg = || sem_err!("{what} cannot be negative");
        let u = |v: Option<u128>| v.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX)); match eval_expr(e, &[], &Scope::default())? {
            D::Int64(i) if i >= 0 => Ok(i as usize), D::Int64(_) => Err(neg()), D::UInt64(v) => Ok(usize::try_from(v).unwrap_or(usize::MAX)),
            D::Decimal(d) if d.fract().is_zero() => (!d.is_sign_negative()).then(|| u(d.to_u128())).ok_or_else(neg),
            D::WideDecimal(ref d) if d.is_integer() => (d.sign() != bigdecimal::num_bigint::Sign::Minus).then(|| u(d.to_u128())).ok_or_else(neg),
            _ => Err(sem_err!("{what} must be a non-negative integer")),
        }
    }
    pub(super) fn parse_limit_offset(q: &Query) -> Res<(usize, OptU)> {
        let (offset, mut limit) = match &q.limit_clause {
            Some(LimitClause::LimitOffset { limit, offset, .. }) => (
                offset.as_ref().map(|o| eval_strict_limit(&o.value, "OFFSET")).transpose()?.unwrap_or(0),
                limit.as_ref().map(|l| eval_strict_limit(l, "LIMIT")).transpose()?,
            ),
            Some(LimitClause::OffsetCommaLimit { offset, limit }) => (eval_strict_limit(offset, "OFFSET")?, Some(eval_strict_limit(limit, "LIMIT")?)),
            None => (0, None),
        }; if let Some(fetch) = &q.fetch {
            let bad = fetch.with_ties || fetch.percent; ensure!(!bad, unsup!("FETCH ... WITH TIES / PERCENT is not supported"));
            let n = fetch.quantity.as_ref().map_or(Ok(1), |e| eval_strict_limit(e, "FETCH"))?; limit = Some(limit.map_or(n, |l| l.min(n)));
        }
        Ok((offset, limit))
    }
    pub(super) fn assignment_col(t: &AssignmentTarget, eff_rel: Option<&str>) -> Res<String> {
        let AssignmentTarget::ColumnName(o) = t else { return Err(unsup!("assignment target {t}")); };
        let ok = eff_rel.is_none_or(|r| o.0.len() != 2 || eq_ci(&crate::expr::object_name_part(&o.0[0]), r));
        ensure!(ok, DbError::ColumnNotFound(o.to_string())); Ok(object_name_last(o))
    }
    pub(super) fn collect_select_ref_exprs<'a>(sel: &'a Select, ob: Option<&'a OrderBy>) -> (bool, Vec<&'a E>) {
        let (mut star, mut exprs) = (false, Vec::new());
        for it in &sel.projection { if let Some(e) = select_item_expr(it) { exprs.push(e); } else { star = true; } }
        for t in &sel.from {
            if matches!(t.relation, Tf::NestedJoin { .. }) || is_correlated_factor(&t.relation) { star = true; }
            for j in &t.joins {
                if matches!(j.relation, Tf::NestedJoin { .. })
                    || is_correlated_factor(&j.relation)
                    || join_using_cols(&j.join_operator).is_some()
                {
                    star = true;
                }
                if let Some(on_e) = join_kind_and_on(&j.join_operator).1 {
                    exprs.push(on_e);
                }
            }
        }
        exprs.extend(sel.selection.as_ref()); if let GroupByExpr::Expressions(ge, _) = &sel.group_by { exprs.extend(ge); }
        exprs.extend(sel.having.as_ref()); exprs.extend(order_by_exprs(ob).into_iter().flatten().map(|o| &o.expr)); (star, exprs)
    }
}
#[test]
pub(super) fn grouped_integer_sum_preserves_values_outside_decimal_range() {
    let first_wide = Decimal::MAX.mantissa() + 1;
    for sum in [first_wide, -first_wide, i128::MAX, i128::MIN] { assert_eq!(i128_to_sum_datum(sum).as_big_decimal(), Some(sum.into())); }
}
