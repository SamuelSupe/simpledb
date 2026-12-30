//! DML execution: INSERT, UPDATE, DELETE, multi-table DML, and row triggers.
use super::*;

pub(super) fn is_fixed_char_col(col: &Col) -> bool {
    let Some(decl) = col.declared_type.as_deref() else { return false; };
    let u = decl.trim().to_ascii_uppercase();
    (u == "CHAR" || u.starts_with("CHAR(") || u.starts_with("CHAR ")
        || u == "CHARACTER" || u.starts_with("CHARACTER("))
        && !u.contains("VARYING")
}
pub(super) fn fixed_char_len(col: &Col) -> Option<usize> {
    if !is_fixed_char_col(col) { return None; }
    match col.data_type {
        Dt::Varchar(Some(n)) => Some(n as usize),
        _ => None,
    }
}
pub(super) fn cast_column_dml(val: &D, col: &Col) -> Res<D> {
    if val.is_null() {
        return cast_column(val, col);
    }
    if is_fixed_char_col(col) {
        let s = match val {
            D::Jsonb(j) => j.as_ref().unquote(),
            o => o.to_string_lossy().unwrap_or_default(),
        };
        let trimmed = s.trim_end_matches(' ').to_owned();
        return cast_column(&D::String(trimmed), col);
    }
    let out = if matches!(col.data_type, Dt::TimestampFsp(_) | Dt::DateTimeFsp(_) | Dt::TimeFsp(_)) {
        val.cast_to_with_options(&col.data_type, crate::expr::sql_mode_has("TIME_TRUNCATE_FRACTIONAL"))?
    } else {
        cast_column(val, col)?
    };
    if let Some(decl) = col.declared_type.as_deref()
        && matches!(col.data_type, Dt::Float | Dt::Double | Dt::Decimal { .. })
    {
        let u = decl.to_ascii_uppercase();
        if u.contains("UNSIGNED") || u.contains("ZEROFILL") {
            let neg = match &out {
                D::Float64(f) => *f < 0.0,
                D::Decimal(d) => d.is_sign_negative() && !d.is_zero(),
                D::WideDecimal(w) => w.sign() == bigdecimal::num_bigint::Sign::Minus && !bigdecimal::Zero::is_zero(w.as_ref()),
                _ => false,
            };
            if neg {
                return Err(DbError::DataOutOfRange(format!("unsigned column '{}' cannot be negative", col.name)));
            }
        }
    }
    Ok(out)
}
pub(super) fn is_auto_inc_trigger(val: &D) -> bool {
    if val.is_null() {
        return true;
    }
    if !crate::expr::no_auto_value_on_zero() {
        return match val {
            D::Int64(0) | D::UInt64(0) | D::Bool(false) => true,
            D::Decimal(d) if d.is_zero() => true,
            _ => false,
        };
    }
    false
}
pub(super) fn is_default_keyword(e: &E) -> bool {
    matches!(e, E::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("DEFAULT"))
}
pub(super) fn eval_default_for_col(col: &Col, for_insert: bool) -> Res<D> {
    if col.default_expr_sql.is_some() {
        let v = default_column_value(col)?;
        return cast_column_dml(&v, col);
    }
    if col.auto_increment {
        return if for_insert { Ok(D::Null) } else { Ok(D::Int64(0)) };
    }
    if col.nullable || matches!(col.data_type, Dt::Enum(_)) {
        return default_column_value(col);
    }
    Err(DbError::NoDefaultForField(col.name.clone()))
}
pub(super) fn rewrite_default_fn_multi(expr: &mut E, schemas: &[(Option<&str>, &Schema)]) -> Res<()> {
    expr_visit_no_subquery_mut(expr, &mut |e| {
        if let E::Function(f) = e && eq_ci(&object_name_last(&f.name), "DEFAULT") {
            let args = fn_arg_exprs(&f.args);
            ensure!(args.len() == 1, sem_err!("DEFAULT() requires exactly 1 column argument"));
            let (tbl_opt, col_nm): (Option<&str>, &str) = match args[0] {
                E::Identifier(id) => (None, id.value.as_str()),
                E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    (Some(ids[ids.len() - 2].value.as_str()), ids[ids.len() - 1].value.as_str())
                }
                E::CompoundIdentifier(ids) if !ids.is_empty() => (None, ids[0].value.as_str()),
                _ => return Err(sem_err!("DEFAULT() argument must be a column reference")),
            };
            let mut found: Option<&Col> = None;
            for &(alias_opt, schema) in schemas {
                if let Some(t) = tbl_opt
                    && !eq_ci(alias_opt.unwrap_or(&schema.name), t)
                    && !eq_ci(&schema.name, t)
                {
                    continue;
                }
                if let Some(ci) = schema.column_index(col_nm) {
                    if found.is_some() {
                        return Err(DbError::AmbiguousColumn(col_nm.to_owned()));
                    }
                    found = Some(&schema.columns[ci]);
                }
            }
            let Some(col) = found else {
                let nf = tbl_opt.map_or_else(|| col_nm.to_owned(), |t| format!("{t}.{col_nm}"));
                return Err(DbError::ColumnNotFound(nf));
            };
            let v = eval_default_for_col(col, false)?;
            *e = wrap_column_collation(datum_to_ast_expr(&v), col.collation);
            return Ok(false);
        }
        Ok(true)
    })
}
pub(super) fn rewrite_default_fn(expr: &mut E, schema: &Schema, alias: Option<&str>) -> Res<()> {
    rewrite_default_fn_multi(expr, &[(alias, schema)])
}
pub(super) type TrigKind = (TriggerTiming, TriggerEvent);
#[derive(Clone, Copy)]
pub(super) struct RowMut<'a>(pub(super) &'a Ctx<'a>, pub(super) &'a Schema);
impl<'a> RowMut<'a> {
    #[inline(never)]
    fn trig<'b>(self, t: &'b mut Tx, k: TrigKind, o: Option<&'b Row>, n: Option<&'b mut Row>) -> BoxFut<'b, Res<()>>
    where
        'a: 'b,
    {
        fire_triggers(self.0, t, self.1, k.0, k.1, o, n)
    }
    #[inline(never)]
    fn duplicate_row_boxed<'b>(
        self,
        tx: &'b Tx,
        rows: (&'b Row, &'b Row),
        targets: &'b [usize],
        assigns: &'b [Assignment],
        insert_alias: Option<&'b sqlparser::ast::InsertAliases>,
        ctes: &'b CteMap,
    ) -> BoxFut<'b, Res<Row>>
    where
        'a: 'b,
    {
        Box::pin(self.duplicate_row(tx, rows, targets, assigns, insert_alias, ctes))
    }
    #[inline(never)]
    fn commit_upd_boxed<'b>(
        self,
        tx: &'b mut Tx,
        epk: &'b [u8],
        old: RowCells,
        nr: &'b mut Row,
    ) -> BoxFut<'b, Res<Option<u64>>>
    where
        'a: 'b,
    {
        Box::pin(self.commit_upd(tx, epk, old, nr))
    }
    fn refresh_ts(self, old: &[D], new: &mut [D], assigned: impl Fn(usize) -> bool) {
        if old == new { return; }
        for (i, col) in self.1.columns.iter().enumerate() {
            if let Some(p) = col.on_update_precision && !assigned(i) {
                let unit = 10_i64.pow(6 - u32::from(p));
                let raw_us = match col.data_type {
                    Dt::Timestamp | Dt::TimestampFsp(_) => self.0.qos.statement_micros,
                    _ => crate::session::time_zone().utc_to_local_micros(self.0.qos.statement_micros),
                };
                new[i] = D::Timestamp(raw_us / unit * unit);
            }
        }
    }
    pub(super) async fn duplicate_row(
        self, tx: &Tx, rows: (&Row, &Row), targets: &[usize], assigns: &[Assignment],
        insert_alias: Option<&sqlparser::ast::InsertAliases>, ctes: &CteMap,
    ) -> Res<Row> {
        let (old, row) = rows;
        let schema = self.1;
        let (mut upd, scope, mut exp) = (old.clone(), table_scope(schema, None), vec![false; schema.columns.len()]);
        for a in assigns {
            let cn = assignment_col(&a.target, None)?; let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn))?;
            reject_generated_write(schema, ci)?; exp[ci] = true;
            if is_default_keyword(&a.value) {
                let v = eval_default_for_col(&schema.columns[ci], false)?;
                upd[ci] = cast_column_dml(&v, &schema.columns[ci])?;
                continue;
            }
            let mut ve = a.value.clone();
            rewrite_default_fn(&mut ve, schema, None)?;
            let row_alias_name = insert_alias.as_ref().map(|ia| object_name_last(&ia.row_alias));
            let col_aliases = insert_alias.as_ref().and_then(|ia| ia.col_aliases.as_ref()).filter(|c| !c.is_empty());
            let res = visit_expressions_mut(&mut ve, |e| {
                if let E::Function(f) = e && eq_ci(&object_name_last(&f.name), "VALUES")
                    && let [a0] = fn_arg_exprs(&f.args).as_slice() && let Some(c) = match a0 {
                        E::Identifier(id) => Some(id.value.as_str()),
                        E::CompoundIdentifier(ids) => { ids.last().map(|id| id.value.as_str()) }
                        _ => None,
                    }
                {
                    let Some(vci) = schema.column_index(c) else { return Cf::Break(DbError::ColumnNotFound(c.into())); };
                    *e = wrap_column_collation(datum_to_ast_expr(&row[vci]), schema.columns[vci].collation);
                } else if let Some(ref ran) = row_alias_name
                    && let E::CompoundIdentifier(ids) = e && ids.len() == 2 && eq_ci(&ids[0].value, ran)
                {
                    let col_nm = &ids[1].value;
                    let vci = if let Some(cas) = col_aliases {
                        if cas.len() != targets.len() {
                            return Cf::Break(DbError::ColumnCountMismatch(format!(
                                "INSERT alias column count ({}) != INSERT target column count ({})",
                                cas.len(), targets.len()
                            )));
                        }
                        let Some(pos) = cas.iter().position(|id| eq_ci(&id.value, col_nm)) else {
                            return Cf::Break(DbError::ColumnNotFound(col_nm.clone()));
                        };
                        targets[pos]
                    } else {
                        let Some(ci) = schema.column_index(col_nm) else { return Cf::Break(DbError::ColumnNotFound(col_nm.clone())); };
                        ci
                    };
                    *e = wrap_column_collation(datum_to_ast_expr(&row[vci]), schema.columns[vci].collation);
                }
                Cf::Continue(())
            }); if let Cf::Break(err) = res { return Err(err); }
            let val = self.0.eval_mat(Some(tx), &ve, &upd, &scope, ctes).await?;
            upd[ci] = cast_column_dml(&val, &schema.columns[ci])?;
        }
        self.refresh_ts(old, &mut upd, |i| exp[i]);
        Ok(upd)
    }
    afns! {
        async fn reload(self, tx: &mut Tx, epk: &[u8]) -> Res<OptCells> {
            let rk = self.0.row_key(self.1.table_id, epk); let Some(lat) = self.0.lock_get(tx, rk, Lm::Exclusive).await? else { return Ok(None); };
            Ok(Some(self.0.dec_cells(Some(tx), self.1, epk, &lat).await?))
        }
        async fn before(self, t: &mut Tx, k: &[u8], o: RowCells, n: Option<&mut Row>) -> Res<OptCells> {
            let ev = n.as_ref().map_or(TriggerEvent::Delete, |_| TriggerEvent::Update);
            self.trig(t, (TriggerTiming::Before, ev), Some(&o.1), n).await?;
            match self.1.has_triggers { true => self.reload(t, k).await, false => Ok(Some(o)) }
        }
        async fn prep_upd(self, tx: &mut Tx, k: &[u8], old: RowCells, nr: &mut Row) -> Res<OptCells> {
            let Some(res) = self.before(tx, k, old, Some(nr)).await? else { return Ok(None); }; populate_generated_columns(self.1, nr)?;
            validate_row(self.1, nr)?; Ok(Some(res))
        }
        async fn post_upd(self, tx: &mut Tx, old_r: &Row, new_r: &mut Row) -> Res<()> {
            if self.1.has_inbound_fks && self.1.foreign_keys.iter().any(|f| fk_refs_table_col(f, &self.1.name, None)) && let Some((_, r)) = self.0
                    .get_full(tx, self.1, &encode_table_pk_suffix(self.1, new_r)).await? { *new_r = r; }
            validate_child_foreign_keys(self.0, tx, self.1, new_r).await?;
            self.trig(tx, (TriggerTiming::After, TriggerEvent::Update), Some(old_r), Some(new_r)).await
        }
        async fn commit_upd(self, tx: &mut Tx, epk: &[u8], old: RowCells, nr: &mut Row) -> Res<Option<u64>> {
            let Some((uc, ur)) = self.prep_upd(tx, epk, old, nr).await? else { return Ok(None); };
            let d = apply_row_update(self.0, tx, self.1, epk, &ur, &uc, nr).await?.max(0) as u64;
            enforce_parent_foreign_keys(self.0, tx, self.1, &ur, Some(nr), 0).await?; self.post_upd(tx, &ur, nr).await?; Ok(Some(d))
        }
        async fn delete(self, tx: &mut Tx, epk: &[u8], old: RowCells) -> Res<bool> {
            let Some((ec, er)) = self.before(tx, epk, old, None).await? else { return Ok(false); };
            delete_row_and_indexes(self.0, tx, self.1, &er, &ec).await?; enforce_parent_foreign_keys(self.0, tx, self.1, &er, None, 0).await?;
            self.trig(tx, (TriggerTiming::After, TriggerEvent::Delete), Some(&er), None).await?; Ok(true)
        }
        async fn conflict(self, tx: &mut Tx, row: &Row, check_uk: bool) -> Res<Option<Kv>> {
            let tid = self.1.table_id; if !self.1.pk_col_indices().into_iter().any(|i| row[i].is_null())
            {
                let epk = encode_table_pk_suffix(self.1, row); if let Some(raw) = self.0.lock_get(tx, self.0.row_key(tid, &epk), Lm::Exclusive).await?
                { return Ok(Some((epk, raw))); }
            }
            if check_uk && let Some(upk) = find_unique_conflict_pk(self.0, tx, self.1, row).await?
                && let Some(raw) = self.0.lock_get(tx, self.0.row_key(tid, &upk), Lm::Exclusive).await?
            { return Ok(Some((upk, raw))); }
            Ok(None)
        }
    }
}
pub(super) type DmlOut = (Vec<Row>, u64, Option<u64>);
pub(super) fn ignorable_insert_error(e: &DbError) -> bool {
    matches!(e, DbError::DuplicateKey(_) | DbError::NotNullViolation(_) | DbError::CheckConstraintViolation(_)
        | DbError::ForeignKeyViolation(_) | DbError::DataOutOfRange(_) | DbError::DataTooLong(_)
        | DbError::NoDefaultForField(_) | DbError::TypeError(_))
}
pub(super) type DmlRet<'a> = (Option<&'a str>, Option<Vec<Si>>, DmlOut);
afns! {
    pub(super) async fn finish_dml(ctx: &Ctx<'_>, tx: &Tx, s: &ArcSchema, r: DmlRet<'_>) -> Res<Out> {
        let (al, ret, (rows, aff, lid)) = r; ctx.notify_table_write(s, aff);
        if let Some(id) = lid { crate::session::set_last_insert_id(id); }
        let Some(ret_items) = ret else { return Ok(Out::affected(aff, lid, tx.read_ts)); };
        let (scope, types, empty) = (table_scope(s, al), table_col_types(s), CteMap::new()); let oa = HashSet::from([lc(al.unwrap_or(&s.name))]);
        let (columns, rows, _, _) = QEnv(ctx, Some(tx), &empty).project(&ret_items, (Cow::Owned(rows), &scope, &types), &oa).await?;
        Ok(Out { columns, rows, ..Out::affected(aff, lid, tx.read_ts) })
    }
    pub(super) async fn execute_insert(ctx: &Ctx<'_>, tx: &mut Tx, ins: Insert) -> Res<Out> {
        let empty = CteMap::new();
        execute_insert_with_ctes_boxed(ctx, tx, ins, &empty).await
    }
    pub(super) async fn execute_insert_with_ctes(ctx: &Ctx<'_>, tx: &mut Tx, ins: Insert, ctes: &CteMap) -> Res<Out> {
        let orig_ctx = ctx; let TableObject::TableName(ref tn_obj) = ins.table else { return Err(unsup!("INSERT target {}", ins.table)); };
        let (eff_db, tname) = resolve_db_and_table(ctx.database, tn_obj)?;
        // A literal row cannot issue nested reads or have a side effect when
        // the conflict check is moved to the participant's admission point.
        let plain_insert = ctx.trigger_depth == 0 && ctes.is_empty() && ins.on.is_none() && !ins.ignore && !ins.replace_into
            && ins.returning.is_none() && ins.assignments.is_empty() && ins.source.as_ref().is_some_and(|s|
                matches!(&*s.body, Se::Values(v) if v.rows.len() == 1 && v.rows[0].content.iter().all(|e| matches!(e, E::Value(_)))));
        let (lctx, replace_into, ignore_errs, returning, insert_alias) = (ctx.with_db(&eff_db), ins.replace_into, ins.ignore, ins.returning, ins.insert_alias); let ctx = &lctx;
        let on_dup = match ins.on { Some(OnInsert::DuplicateKeyUpdate(a)) => Some(a), _ => None }; for (on, p) in [
            (true, P::Insert), (replace_into || on_dup.is_some(), P::Update), (replace_into, P::Delete), (returning.is_some(), P::Select),
        ] { if on { ctx.priv_check(ctx.database, Some(&tname), p)?; } }
        let temp_opt = crate::session::get_temp_table_schema(ctx.database, &tname);
        let schema = match &temp_opt {
            Some(ts) => Arc::new(ts.clone()),
            None => { let s = ctx.need_tbl_dml(ctx.database, &tname, tx).await?; ctx.check_storage_quota(0)?; s }
        };
        let (targets, raw_rows): (Vec<usize>, Vec<Vec<D>>) = if !ins.assignments.is_empty() && ins.source.is_none() {
            ensure!(ins.columns.is_empty(), DbError::SyntaxError("INSERT ... SET cannot specify column list".into()));
            let (mut ts, mut row_vals, mut seen_cols) = (Vec::with_capacity(ins.assignments.len()), Vec::with_capacity(ins.assignments.len()), HashSet::with_capacity(ins.assignments.len()));
            let mut isets = InSetScope::new();
            let mut eval_row = vec![D::Null; schema.columns.len()];
            for (i, col) in schema.columns.iter().enumerate() {
                if col.generated.is_none()
                    && !col.auto_increment
                    && col.default_expr_sql.is_some()
                    && let Ok(v) = default_column_value(col)
                {
                    eval_row[i] = v;
                }
            }
            let set_scope = table_scope(&schema, None);
            for a in ins.assignments {
                let cn = assignment_col(&a.target, None)?;
                let ci = schema.column_index(&cn).ok_or_else(|| DbError::ColumnNotFound(cn.clone()))?;
                ensure!(seen_cols.insert(ci), sem_err!("column '{cn}' specified twice"));
                reject_generated_write(&schema, ci)?;
                let v = if is_default_keyword(&a.value) {
                    eval_default_for_col(&schema.columns[ci], true)?
                } else {
                    let mut ve = a.value;
                    rewrite_default_fn(&mut ve, &schema, None)?;
                    if expr_has_subquery(&ve) { ve = QEnv(orig_ctx, Some(tx), ctes).mat_sq(ve, None, &mut isets).await?; }
                    eval_expr(&ve, &eval_row, &set_scope)?
                };
                match cast_column_dml(&v, &schema.columns[ci]) {
                    Ok(cv) => { eval_row[ci] = cv; }
                    Err(ref e) if ignore_errs && ignorable_insert_error(e) => { eval_row[ci] = v.clone(); }
                    Err(e) => return Err(e),
                }
                row_vals.push(v);
                ts.push(ci);
            }
            ctx.charge_row(&row_vals)?;
            (ts, vec![row_vals])
        } else {
            let src = ins.source.ok_or_else(|| DbError::SyntaxError("INSERT missing source".into()))?;
            let empty_values_only = ins.columns.is_empty()
                && matches!(&*src.body, Se::Values(v) if !v.rows.is_empty() && v.rows.iter().all(|rp| rp.content.is_empty()));
            let targets: Vec<usize> = if empty_values_only {
                Vec::new()
            } else if ins.columns.is_empty() {
                schema.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).map(|(i, _)| i).collect()
            } else {
                let mut seen_cols = HashSet::with_capacity(ins.columns.len()); ins.columns.iter().map(|c| {
                        let cn = object_name_last(c); let ci = schema.column_index(&cn).ok_or_else(|| DbError::ColumnNotFound(cn.clone()))?;
                        ensure!(seen_cols.insert(ci), sem_err!("column '{cn}' specified twice")); reject_generated_write(&schema, ci)?; Ok(ci)
                    }).collect::<Res<_>>()?
            };
            let raw_rows: Vec<Vec<D>> = match *src.body {
                Se::Values(v) => {
                    if v.rows.len() == 1 && v.rows[0].content.iter().all(|e| matches!(e, E::Value(_))) {
                        let mut r = Vec::with_capacity(v.rows[0].content.len());
                        for e in &v.rows[0].content {
                            let E::Value(vw) = e else { unreachable!() };
                            r.push(crate::expr::eval_value(&vw.value)?);
                        }
                        ctx.charge_row(&r)?;
                        vec![r]
                    } else {
                        let (mut isets, mut cache) = (InSetScope::new(), HashMap::<String, E>::new());
                        let (multi, mut out) = (v.rows.len() > 1, Vec::with_capacity(v.rows.len())); for (i, rp) in v.rows.into_iter().enumerate() {
                            ctx.tick(i)?; let mut r = Vec::with_capacity(rp.content.len());
                            for (pos, mut e) in rp.content.into_iter().enumerate() {
                                if is_default_keyword(&e) {
                                    let Some(&ci) = targets.get(pos) else {
                                        return Err(sem_err!("column count ({}) != value count", targets.len()));
                                    };
                                    r.push(eval_default_for_col(&schema.columns[ci], true)?);
                                    continue;
                                }
                                rewrite_default_fn(&mut e, &schema, None)?;
                                if expr_has_subquery(&e) {
                                    let k = (multi && is_deterministic_expr(&e)).then(|| e.to_string());
                                    if let Some(c) = k.as_deref().and_then(|k| cache.get(k)) { e = c.clone(); } else {
                                        e = QEnv(orig_ctx, Some(tx), ctes).mat_sq(e, None, &mut isets).await?;
                                        if let Some(k) = k { cache.insert(k, e.clone()); }
                                    }
                                }
                                r.push(eval_expr(&e, &[], &Scope::default())?);
                            }
                            ctx.charge_row(&r)?; out.push(r);
                        }
                        out
                    }
                }
                _ => { exec_insert_query_boxed(orig_ctx, tx, ctes, *src).await? }
            };
            (targets, raw_rows)
        };
        if let Some(ref ia) = insert_alias
            && let Some(ref cas) = ia.col_aliases
            && !cas.is_empty()
            && cas.len() != targets.len()
        {
            return Err(DbError::ColumnCountMismatch(format!(
                "INSERT alias column count ({}) != INSERT target column count ({})",
                cas.len(), targets.len()
            )));
        }
        if temp_opt.is_some() {
            let plan = temp::InsertPlan {
                targets, replace: replace_into, ignore: ignore_errs, returning: returning.is_some(),
                on_dup: on_dup.as_deref(), alias: insert_alias.as_ref(),
            };
            let res = temp_insert_execute_boxed(plan, orig_ctx, tx, ctx.database, &schema, raw_rows, ctes).await?;
            return finish_dml_boxed(ctx, tx, &schema, (None, returning, res)).await;
        }
        let (rm, want_ret, sp) = (RowMut(ctx, &schema), returning.is_some(), tx.savepoint());
        let conditional = plain_insert && !schema.has_implicit_rowid
            && !schema.primary_key.is_empty() && schema.indexes.is_empty() && schema.foreign_keys.is_empty()
            && !schema.has_inbound_fks && !schema.has_triggers && schema.check_constraints.is_empty()
            && schema.columns.iter().all(|c| c.generated.is_none() && !c.auto_increment);
        // S6: Hoist deterministic column DEFAULT expressions & missing-column list out of multi-row INSERT loop.
        let ncols = schema.columns.len(); let mut prov_tmpl = vec![false; ncols]; for &ci in &targets { prov_tmpl[ci] = true; }
        let mut missing_defaults: Vec<(usize, Option<D>)> = Vec::new(); for (i, col) in schema.columns.iter().enumerate() {
            if col.generated.is_none() && !col.auto_increment && !prov_tmpl[i] {
                let det_val = match &col.default_expr_sql {
                    Some(sql) => {
                        let ast = parse_single_expr(sql)?;
                        if is_deterministic_expr(&ast) { Some(cast_column_dml(&eval_expr(&ast, &[], &Scope::default())?, col)?) } else { None }
                    }
                    None => Some(default_column_value(col)?),
                }; missing_defaults.push((i, det_val));
            }
        }
        let has_ai = schema.columns.iter().any(|c| c.generated.is_none() && c.auto_increment);
        let batch_pk_probe = raw_rows.len() > 1
            && !replace_into
            && on_dup.is_none()
            && !ignore_errs
            && !has_ai
            && !schema.has_triggers
            && !schema.has_implicit_rowid
            && !schema.primary_key.is_empty()
            && schema.foreign_keys.is_empty()
            && !schema.has_inbound_fks
            && !schema.indexes.iter().any(|i| i.is_unique)
            && schema.columns.iter().all(|c| c.generated.is_none())
            && matches!(tx.isolation, IsolationLevel::RepeatableRead | IsolationLevel::ReadCommitted);
        let res: Res<(u64, Option<u64>, Vec<Row>)> = async {
            let (mut aff, mut first_gen, mut last_exp, mut ret_rows, mut wb) = (0u64, None, None, Vec::new(), 0u64);
            if batch_pk_probe {
                return Box::pin(async {
                    let mut prepared: Vec<(Row, Bytes, Bytes)> = Vec::with_capacity(raw_rows.len());
                    let mut seen_epks: HashSet<Bytes> = HashSet::with_capacity(raw_rows.len());
                    let pk_cols = schema.pk_col_indices();
                    for in_row in raw_rows {
                        ctx.check_timeout()?;
                        let (tl, rl) = (targets.len(), in_row.len());
                        ensure!(rl == tl, sem_err!("column count ({tl}) != value count ({rl})"));
                        let mut row = vec![D::Null; ncols];
                        for (&ci, val) in targets.iter().zip(in_row) {
                            row[ci] = cast_column_dml(&val, &schema.columns[ci])?;
                        }
                        for (i, det_val) in &missing_defaults {
                            row[*i] = match det_val {
                                Some(v) => v.clone(),
                                None => cast_column_dml(&default_column_value(&schema.columns[*i])?, &schema.columns[*i])?,
                            };
                        }
                        validate_insert_row(&schema, &row, &prov_tmpl)?;
                        if pk_cols.iter().any(|&pi| row[pi].is_null()) {
                            return Err(DbError::NotNullViolation("PRIMARY".into()));
                        }
                        let epk = encode_table_pk_suffix(&schema, &row);
                        if !seen_epks.insert(epk.clone()) {
                            return Err(DbError::DuplicateKey("PRIMARY".into()));
                        }
                        let rk = ctx.row_key(schema.table_id, &epk);
                        prepared.push((row, epk, rk));
                    }
                    // Acquire row locks in deterministic sorted key order to prevent deadlocks.
                    let mut sorted_rks: Vec<Bytes> = prepared.iter().map(|(_, _, rk)| rk.clone()).collect();
                    sorted_rks.sort();
                    for rk in sorted_rks {
                        tx.acquire_lock(ctx.lock_mgr, rk, Lm::Exclusive).await?;
                    }
                    let mut probe_keys: Vec<Bytes> = Vec::with_capacity(prepared.len());
                    for (_, _, rk) in &prepared {
                        match tx.write_buffer.get_async(rk).await? {
                            Some(Some(_)) => return Err(DbError::DuplicateKey("PRIMARY".into())),
                            Some(None) => {}
                            None => probe_keys.push(rk.clone()),
                        }
                    }
                    if !probe_keys.is_empty() {
                        let can_defer = schema.check_constraints.is_empty()
                            && schema.indexes.iter().all(|i| !i.is_unique && !i.is_global && i.state == Is::Ready)
                            && prepared.iter().all(|(row, _, _)| {
                                row.iter().all(|v| match v {
                                    D::Jsonb(jb) => jb.len() <= schema.blob_inline_threshold_bytes,
                                    D::Bytes(b) => b.len() <= schema.blob_inline_threshold_bytes,
                                    D::String(s) => s.len() <= schema.blob_inline_threshold_bytes,
                                    _ => true,
                                })
                            });
                        if !(can_defer && tx.defer_batch_insert_if_supported(ctx.engine, probe_keys.len())) {
                            let scan_ts = tx.dml_scan_ts(ctx.engine);
                            let existing = ctx.scoped.multi_get(&probe_keys, scan_ts).await?;
                            if existing.iter().any(Option::is_some) {
                                return Err(DbError::DuplicateKey("PRIMARY".into()));
                            }
                        }
                    }
                    for (row, epk, _) in prepared {
                        ctx.check_timeout()?;
                        if wb > 0 { ctx.check_storage_quota(wb)?; }
                        let d = write_row_and_indexes_with_epk(ctx, tx, &schema, &row, None, Some(&epk)).await?.max(0) as u64;
                        wb = wb.saturating_add(d);
                        aff += 1;
                        if want_ret { ret_rows.push(row); }
                    }
                    if wb > 0 { ctx.check_storage_quota(wb)?; }
                    Ok((aff, None, ret_rows))
                })
                .await;
            }
            for in_row in raw_rows {
                ctx.check_timeout()?; if wb > 0 { ctx.check_storage_quota(wb)?; }
                let (tl, rl) = (targets.len(), in_row.len()); ensure!(rl == tl, sem_err!("column count ({tl}) != value count ({rl})"));
                let row_sp = ignore_errs.then(|| tx.savepoint()); let row_res: Res<_> = async {
                    let (mut row, mut ids) = (vec![D::Null; ncols], (None, None));
                    for (&ci, val) in targets.iter().zip(in_row) { row[ci] = cast_column_dml(&val, &schema.columns[ci])?; }
                    for (i, det_val) in &missing_defaults {
                        row[*i] = match det_val {
                            Some(v) => v.clone(),
                            None => cast_column_dml(&default_column_value(&schema.columns[*i])?, &schema.columns[*i])?,
                        };
                    }
                    rm.trig(tx, (TriggerTiming::Before, TriggerEvent::Insert), None, Some(&mut row)).await?;
                    let null_ai = has_ai && schema.columns.iter().enumerate().any(|(i, c)| {
                            c.generated.is_none() && c.auto_increment && is_auto_inc_trigger(&row[i])
                        });
                    let pre_dup = if !replace_into && on_dup.is_some() && null_ai {
                        let mut probe = row.clone();
                        for (i, c) in schema.columns.iter().enumerate() {
                            if c.generated.is_none() && c.auto_increment && is_auto_inc_trigger(&probe[i]) {
                                probe[i] = D::Null;
                            }
                        }
                        populate_generated_columns_best_effort(&schema, &mut probe); rm.conflict(tx, &probe, true).await?
                    } else { None }; if pre_dup.is_none() {
                        for (i, col) in schema.columns.iter().enumerate() {
                            cont_if!(col.generated.is_some() || !col.auto_increment); if is_auto_inc_trigger(&row[i]) {
                                let next = alloc_auto_inc(ctx, tx, schema.table_id, None).await?; row[i] = D::UInt64(next).cast_to(&col.data_type)?;
                                ids.0.get_or_insert(next);
                            } else if let Some(exp) = row[i].as_decimal().and_then(|d| d.to_u64()) && exp > 0
                            { alloc_auto_inc(ctx, tx, schema.table_id, Some(exp)).await?; ids.1 = Some(exp); }
                        }
                        populate_generated_columns(&schema, &mut row)?;
                    } else { populate_generated_columns_best_effort(&schema, &mut row); }
                    let mut row_aff = 0u64;
                    let mut pre_epk: Option<Bytes> = None;
                    if replace_into {
                        validate_insert_row(&schema, &row, &prov_tmpl)?; let mut cpks: Vec<Bytes> = rm.conflict(tx, &row, false).await?.into_iter()
                            .map(|(p, _)| p).collect();
                        for upk in find_all_unique_conflict_pks(ctx, tx, &schema, &row).await? { if !cpks.contains(&upk) { cpks.push(upk); } }
                        for cpk in cpks { if let Some(old) = rm.reload(tx, &cpk).await? && rm.delete(tx, &cpk, old).await? { row_aff += 1; } }
                    } else if let Some((cpk, old_raw)) = match pre_dup {
                        Some(p) => Some(p),
                        None if conditional
                            && schema.pk_col_indices().into_iter().all(|pi| !row[pi].is_null())
                            && row.iter().all(|v| !matches!(v, D::Jsonb(jb) if jb.len() > schema.blob_inline_threshold_bytes)) =>
                        {
                            validate_insert_row(&schema, &row, &prov_tmpl)?;
                            let epk = encode_table_pk_suffix(&schema, &row);
                            let deferred = tx.defer_insert_if_supported(
                                ctx.engine,
                                ctx.lock_mgr,
                                ctx.row_key(schema.table_id, &epk),
                            ).await?;
                            pre_epk = Some(epk);
                            if deferred { None } else { rm.conflict(tx, &row, on_dup.is_some()).await? }
                        }
                        None => rm.conflict(tx, &row, on_dup.is_some()).await?,
                    } {
                        let assigns = on_dup.as_ref().ok_or_else(|| DbError::DuplicateKey("PRIMARY".into()))?;
                        let (oc, or) = ctx.dec_cells(Some(tx), &schema, &cpk, &old_raw).await?;
                        let mut upd = RowMut(orig_ctx, &schema).duplicate_row_boxed(tx, (&or, &row), &targets, assigns, insert_alias.as_ref(), ctes).await?;
                        if !schema.has_triggers && upd == or {
                            return Ok((0, 0, (None, None), want_ret.then_some(upd)));
                        }
                        let orig_or = or.clone();
                        let d = rm.commit_upd_boxed(tx, &cpk, (oc, or), &mut upd).await?;
                        let changed = d.is_some() && upd != orig_or;
                        return Ok((u64::from(changed) * 2, d.unwrap_or(0), (None, None), (d.is_some() && want_ret).then_some(upd)));
                    } else if pre_epk.is_none() { validate_insert_row(&schema, &row, &prov_tmpl)?; }
                    let d = write_row_and_indexes_boxed(ctx, tx, &schema, &row, None, pre_epk.as_deref()).await?.max(0) as u64;
                    validate_child_foreign_keys_boxed(ctx, tx, &schema, &row).await?;
                    rm.trig(tx, (TriggerTiming::After, TriggerEvent::Insert), None, Some(&mut row)).await?;
                    Ok((row_aff + 1, d, ids, want_ret.then_some(row)))
                }.await; match row_res {
                    Ok((a, d, (fg, le), rr)) => {
                        (wb, aff, first_gen, last_exp) = (wb.saturating_add(d), aff + a, first_gen.or(fg), le.or(last_exp)); ret_rows.extend(rr);
                    }
                    Err(ref e) if ignore_errs && ignorable_insert_error(e) => {
                        crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                        if let Some(rsp) = row_sp { tx.rollback_to(rsp); }
                    }
                    Err(e) => return Err(e),
                }
            }
            if wb > 0 { ctx.check_storage_quota(wb)?; }
            Ok((aff, first_gen.or(last_exp), ret_rows))
        }.await; let (a, lid, rr) = finish_sp(tx, sp, res)?; finish_dml_boxed(ctx, tx, &schema, (None, returning, (rr, a, lid))).await
    }
}
#[inline(never)]
fn execute_insert_with_ctes_boxed<'a>(
    ctx: &'a Ctx<'a>,
    tx: &'a mut Tx,
    ins: Insert,
    ctes: &'a CteMap,
) -> BoxFut<'a, Res<Out>> {
    Box::pin(execute_insert_with_ctes(ctx, tx, ins, ctes))
}
#[inline(never)]
fn exec_insert_query_boxed<'a>(
    ctx: &'a Ctx<'a>,
    tx: &'a mut Tx,
    ctes: &'a CteMap,
    src: Query,
) -> BoxFut<'a, Res<Vec<Row>>> {
    Box::pin(async move { Ok(exec_query((ctx, Some(tx), ctes), src).await?.out.rows) })
}
type TempInsertOut = (Vec<Row>, u64, Option<u64>);
#[inline(never)]
fn temp_insert_execute_boxed<'a>(
    plan: temp::InsertPlan<'a>,
    orig_ctx: &'a Ctx<'a>,
    tx: &'a mut Tx,
    db: &'a str,
    schema: &'a Schema,
    raw_rows: Vec<Vec<D>>,
    ctes: &'a CteMap,
) -> BoxFut<'a, Res<TempInsertOut>> {
    Box::pin(async move { plan.execute(orig_ctx, tx, db, schema, raw_rows, ctes).await })
}
#[inline(never)]
fn write_row_and_indexes_boxed<'a>(
    ctx: &'a Ctx<'a>,
    tx: &'a mut Tx,
    schema: &'a Schema,
    row: &'a Row,
    old: Option<(&'a Row, &'a [simpledb_common::codec::StoredCell])>,
    pre: Option<&'a [u8]>,
) -> BoxFut<'a, Res<i64>> {
    Box::pin(write_row_and_indexes_with_epk(ctx, tx, schema, row, old, pre))
}
#[inline(never)]
fn validate_child_foreign_keys_boxed<'a>(
    ctx: &'a Ctx<'a>,
    tx: &'a mut Tx,
    schema: &'a Schema,
    row: &'a Row,
) -> BoxFut<'a, Res<()>> {
    Box::pin(validate_child_foreign_keys(ctx, tx, schema, row))
}
#[inline(never)]
fn finish_dml_boxed<'a>(
    ctx: &'a Ctx<'a>,
    tx: &'a Tx,
    s: &'a ArcSchema,
    r: DmlRet<'a>,
) -> BoxFut<'a, Res<Out>> {
    Box::pin(finish_dml(ctx, tx, s, r))
}
pub(super) fn snapshot_tx_for_dml(tx: &Tx) -> Tx {
    let mut c = Tx::new(tx.tx_id, tx.tenant_id, tx.read_ts, tx.isolation, true, std::time::Duration::from_secs(1)); c.stmt_read_ts = tx.stmt_read_ts;
    c.observe_read_ts(tx.max_observed_read_ts()); c.write_buffer = tx.write_buffer.clone_snapshot(); c
}
pub(super) type AssignPlan = (Vec<(usize, bool, Option<CompiledExpr>)>, Vec<bool>);
fn compile_update(schema: &Schema, eff_rel: &str, scope: &Scope, assigns: &[Assignment]) -> Res<(AssignPlan, bool)> {
    let (mut items, mut exp, mut key_hit) = (Vec::with_capacity(assigns.len()), vec![false; schema.columns.len()], false);
    for a in assigns {
        let cn = assignment_col(&a.target, Some(eff_rel))?; let ci = schema.column_index(&cn).ok_or(DbError::ColumnNotFound(cn.clone()))?;
        reject_generated_write(schema, ci)?; exp[ci] = true; key_hit |= is_pk_col(schema, &cn) || schema.indexes.iter().any(|i| {
                i.is_unique && matches!(i.state, Is::Ready | Is::WriteOnly) && index_refs_col(i, &cn)
            });
        let has_sq = expr_has_subquery(&a.value);
        let ce = (!has_sq && !is_default_keyword(&a.value)).then(|| CompiledExpr::try_compile(&a.value, scope)).flatten();
        items.push((ci, has_sq, ce));
    }
    // BEFORE UPDATE triggers / PK / UNIQUE / generated / inbound FKs require staged swap.
    let stage = !items.is_empty() && (schema.has_triggers || schema.has_inbound_fks || schema.has_generated_columns() || key_hit);
    Ok(((items, exp), stage))
}
#[derive(Clone, Copy)]
pub(super) struct DmlCtx<'a>(&'a Ctx<'a>, &'a Ctx<'a>, OptTx<'a>, &'a Schema, &'a str, &'a Scope, Option<&'a E>, &'a CteMap);
impl DmlCtx<'_> {
    afns! {
        async fn pks(self, tx: &Tx, ob: &[Obe], lim: OptU) -> Res<(Vec<Bytes>, bool)> {
            ret_if!(lim == Some(0) => Ok((Vec::new(), false)));
            let (scan_ts, base_ap) = (tx.dml_scan_ts(self.0.engine), choose_access_path_for(self.3, Some(self.4), self.6));
            let (ap, rev, osat) = if ob.is_empty() {
                (base_ap, false, true)
            } else { ordered_ap(self.3, self.5, base_ap, (Some(ob), &HashSet::new(), lim.is_some())) };
            let (need_sort, plain_we) = (!ob.is_empty() && !osat, self.6.filter(|we| !expr_has_subquery(we)));
            let mut refs: Vec<&E> = plain_we.into_iter().collect(); if need_sort { refs.extend(ob.iter().map(|o| &o.expr)); }
            let mask = ((self.6.is_some() || need_sort) && !self.6.is_some_and(expr_has_subquery)).then(|| {
                    col_mask(self.3, collect_referenced_col_ids(self.3, &refs, false).as_ref())
                }).flatten();
            let fp = plain_we.and_then(|we| CompiledPred::try_compile(we, self.5));
            let (mut pks, mut keyed, mut trunc) = (Vec::new(), Vec::<(Bytes, Vec<D>)>::new(), false);
            let pairs = self.0.scan_ap_raw(tx, self.3, &ap, scan_ts, rev).await?; for (idx, (epk, raw)) in pairs.into_iter().enumerate() {
                self.0.tick(idx)?; if self.6.is_some() || need_sort {
                    let d = (self.3, epk.as_ref(), &raw, mask.as_deref()); let row = self.0.dec_mask(Some(tx), d, BlobReadMode::At(scan_ts)).await?;
                    if let Some(we) = self.6 {
                        let ok = match &fp {
                            Some(p) => p.eval(&row)?, None => { self.1.eval_pred(self.2.or(Some(tx)), we, &row, self.5, self.7).await? }
                        }; cont_if!(!ok);
                    }
                    if need_sort {
                        let kv = ob.iter().map(|o| eval_expr(&o.expr, &row, self.5)).collect::<Res<Vec<_>>>()?;
                        self.0.charge_mem(approx_row_bytes(&kv) + epk.len() as u64 + 32)?; keyed.push((epk, kv)); continue;
                    }
                }
                if lim.is_some_and(|l| pks.len() >= l) { trunc = true; break; }
                self.0.charge_mem(epk.len() as u64 + 32)?; pks.push(epk);
            }
            if need_sort {
                let (dirs, cols_ci) = (order_dirs(ob), ob.iter().map(|o| expr_collation(&o.expr, self.5)).collect::<Vec<_>>());
                // BUG-75: check truncation BEFORE topn_sort truncates `keyed`.
                trunc = lim.is_some_and(|l| keyed.len() > l); topn_sort(&mut keyed, 0, lim, |a, b| { cmp_key_vecs(&a.1, &b.1, &dirs, &cols_ci) });
                pks = keyed.into_iter().map(|(k, _)| k).collect();
            }
            Ok((pks, trunc))
        }
        async fn lock_row(self, tx: &mut Tx, epk: &[u8], fp: Option<&CompiledPred>) -> Res<OptCells> {
            let rk = self.0.row_key(self.3.table_id, epk); let (raw_opt, newly) = self.0.lock_get_prov(tx, rk.clone(), Lm::Exclusive).await?;
            if let Some(raw) = raw_opt {
                let (cells, row) = self.0.dec_cells(Some(tx), self.3, epk, &raw).await?; let ok = match (fp, self.6) {
                    (Some(p), _) => p.eval(&row)?, (None, Some(we)) => self.1.eval_pred(self.2.or(Some(tx)), we, &row, self.5, self.7).await?,
                    (None, None) => true,
                }; ret_if!(ok => Ok(Some((cells, row))));
            }
            if newly { tx.unlock_provisional_async(self.0.lock_mgr, &rk).await; }
            Ok(None)
        }
        async fn eval_set(self, a: &[Assignment], (comp, exp): &AssignPlan, old: &Row) -> Res<Row> {
            let mut nr = old.clone(); for (a, (ci, has_sq, cexpr)) in a.iter().zip(comp) {
                let val = if is_default_keyword(&a.value) {
                    eval_default_for_col(&self.3.columns[*ci], false)?
                } else if *has_sq {
                    let mut ve = a.value.clone();
                    rewrite_default_fn(&mut ve, self.3, Some(self.4))?;
                    self.1.eval_mat(self.2, &ve, &nr, self.5, self.7).await?
                } else if let Some(ce) = cexpr {
                    ce.eval(&nr)?
                } else {
                    let mut ve = a.value.clone();
                    rewrite_default_fn(&mut ve, self.3, Some(self.4))?;
                    eval_expr(&ve, &nr, self.5)?
                };
                nr[*ci] = cast_column_dml(&val, &self.3.columns[*ci])?;
            }
            RowMut(self.0, self.3).refresh_ts(old, &mut nr, |i| exp[i]); Ok(nr)
        }
    }
}
items! { enum DmlOp { Update(Vec<Assignment>), Delete } type DmlClauses = (Option<E>, Vec<Obe>, Option<E>, Option<Vec<Si>>); }
afns! {
    async fn dml_scan(ctx: &Ctx<'_>, tx: &mut Tx, rel: &Tf, mut op: DmlOp, cl: DmlClauses, ctes: &CteMap) -> Res<Out> {
        let (selection, order_by, limit, returning) = cl; let (orig_ctx, (eff_db, tname, alias)) = (ctx, db_table_alias(ctx.database, rel)?);
        let lctx = ctx.with_db(&eff_db); let ctx = &lctx;
        let is_upd = matches!(op, DmlOp::Update(_)); ctx.priv_check(ctx.database, Some(&tname), if is_upd { P::Update } else { P::Delete })?;
        if returning.is_some() { ctx.priv_check(ctx.database, Some(&tname), P::Select)?; }
        if let Some((ts, trows)) = crate::session::get_temp_table_qos(ctx.database, &tname, ctx.qos, Some(tx))? {
            let schema = Arc::new(ts);
            let (eff_rel, scope) = (alias.as_deref().unwrap_or(&schema.name), table_scope(&schema, alias.as_deref()));
            let limit_n = limit.as_ref().map(|e| eval_strict_limit(e, "LIMIT")).transpose()?;
            let (oa, mut isets, qe) = (HashSet::from([lc(eff_rel)]), InSetScope::new(), QEnv(orig_ctx, Some(tx), ctes));
            if let DmlOp::Update(ref mut assigns) = op {
                for a in assigns { let orig = std::mem::replace(&mut a.value, null_expr()); a.value = qe.hoist_uncorr(orig, &oa, &mut isets).await?; }
            }
            let selection = match selection { Some(we) => Some(qe.hoist_uncorr(we, &oa, &mut isets).await?), None => None };
            let mut matched: Vec<usize> = Vec::new();
            for (i, r) in trows.iter().enumerate() {
                if (i & 255) == 0 { ctx.check_timeout()?; }
                if let Some(ref we) = selection && !orig_ctx.eval_pred(Some(tx), we, r, &scope, ctes).await? {
                    continue;
                }
                matched.push(i);
            }
            if !order_by.is_empty() {
                let dirs = order_dirs(&order_by);
                let colls: Vec<Coll> = order_by.iter().map(|o| expr_collation(&o.expr, &scope)).collect();
                let mut keyed: Vec<(usize, Vec<D>)> = matched.into_iter().map(|i| {
                    let ks = order_by.iter().map(|o| eval_expr(&o.expr, &trows[i], &scope)).collect::<Res<Vec<_>>>()?;
                    Ok((i, ks))
                }).collect::<Res<_>>()?;
                topn_sort(&mut keyed, 0, limit_n, |a, b| cmp_key_vecs(&a.1, &b.1, &dirs, &colls));
                matched = keyed.into_iter().map(|(i, _)| i).collect();
            } else if let Some(l) = limit_n { matched.truncate(l); }
            let mut updated_map: HashMap<usize, Row> = HashMap::new();
            let mut ret_rows = Vec::new();
            if let DmlOp::Update(ref assigns) = op {
                let (compiled, _) = compile_update(&schema, eff_rel, &scope, assigns)?;
                let dml = DmlCtx(ctx, orig_ctx, Some(tx), &schema, eff_rel, &scope, selection.as_ref(), ctes);
                let mut index = ctx.dml_ignore.then(|| temp::UniqueKeys::from_rows(ctx, &schema, &trows)).transpose()?;
                for (mi, &idx) in matched.iter().enumerate() {
                    if (mi & 255) == 0 { ctx.check_timeout()?; }
                    let candidate = dml.eval_set(assigns, &compiled, &trows[idx]).await.and_then(|mut nr| {
                        if let Some(keys) = &mut index {
                            keys.update(&schema, idx, &trows[idx], &mut nr)?;
                        } else {
                            populate_generated_columns(&schema, &mut nr)?;
                            validate_row(&schema, &nr)?;
                        }
                        Ok(nr)
                    });
                    let nr = match candidate {
                        Err(ref e) if ctx.dml_ignore && ignorable_insert_error(e) => {
                            crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                            continue;
                        }
                        other => other?,
                    };
                    ctx.charge_row(&nr)?;
                    if returning.is_some() { ret_rows.push(nr.clone()); }
                    updated_map.insert(idx, nr);
                }
            } else if returning.is_some() {
                for &idx in &matched { ctx.charge_row(&trows[idx])?; ret_rows.push(trows[idx].clone()); }
            }
            let changes = if is_upd { temp::Changes::Update(updated_map) } else { temp::Changes::Delete(matched.into_iter().collect()) };
            let aff = changes.apply(ctx, tx, ctx.database, &tname)?;
            return finish_dml(ctx, tx, &schema, (alias.as_deref(), returning, (ret_rows, aff, None))).await;
        }
        let schema = ctx.need_tbl_dml(ctx.database, &tname, tx).await?; if is_upd { ctx.check_storage_quota(0)?; }
        let (eff_rel, scope) = (alias.as_deref().unwrap_or(&schema.name), table_scope(&schema, alias.as_deref()));
        let limit_n = limit.as_ref().map(|e| eval_strict_limit(e, "LIMIT")).transpose()?;
        let any_sq = matches!(&op, DmlOp::Update(a) if a.iter().any(|x| expr_has_subquery(&x.value)))
            || selection.as_ref().is_some_and(expr_has_subquery);
        let mut _isets = InSetScope::new();
        let selection = if any_sq {
            let (oa, qe) = (HashSet::from([lc(eff_rel)]), QEnv(orig_ctx, Some(tx), ctes));
            if let DmlOp::Update(ref mut assigns) = op {
                for a in assigns {
                    if expr_has_subquery(&a.value) {
                        let orig = std::mem::replace(&mut a.value, null_expr());
                        a.value = qe.hoist_uncorr(orig, &oa, &mut _isets).await?;
                    }
                }
            }
            match selection {
                Some(we) if expr_has_subquery(&we) => Some(qe.hoist_uncorr(we, &oa, &mut _isets).await?),
                other => other,
            }
        } else {
            selection
        };
        let assign_sq = any_sq && matches!(&op, DmlOp::Update(a) if a.iter().any(|x| expr_has_subquery(&x.value)));
        let pre_tx = (any_sq && (selection.as_ref().is_some_and(expr_has_subquery) || assign_sq)).then(|| snapshot_tx_for_dml(tx));
        let (compiled, need_stage) = match &op {
            DmlOp::Update(assigns) => {
                let (plan, stage) = compile_update(&schema, eff_rel, &scope, assigns)?;
                (Some(plan), stage)
            }
            DmlOp::Delete => (None, false),
        }; let dml = DmlCtx(ctx, orig_ctx, pre_tx.as_ref(), &schema, eff_rel, &scope, selection.as_ref(), ctes);
        let (rm, want_ret) = (RowMut(ctx, &schema), returning.is_some()); let lock_fp = selection.as_ref().filter(|we| !expr_has_subquery(we))
            .and_then(|we| CompiledPred::try_compile(we, &scope));
        // S4: PK-point DML fast path — eliminates redundant `scan_ap_raw` read + double decode + double pred eval!
        let ignore_errs = ctx.dml_ignore;
        let is_ignorable = |e: &DbError| matches!(
            e,
            DbError::DuplicateKey(_) | DbError::NotNullViolation(_) | DbError::CheckConstraintViolation(_)
            | DbError::ForeignKeyViolation(_) | DbError::ForeignKeyReferenced(_) | DbError::DataOutOfRange(_)
            | DbError::DataTooLong(_) | DbError::NoDefaultForField(_) | DbError::TypeError(_)
        );
        if order_by.is_empty() && limit_n != Some(0)
            && pre_tx.is_none() && let Ap::PkPointGet { pk_vals } = choose_access_path_for(&schema, Some(eff_rel), selection.as_ref())
        {
            let pk_bytes = encode_pk_suffix(&pk_vals); let sp = tx.savepoint(); let res: Res<(u64, u64, Vec<Row>)> = async {
                let Some((oc, or)) = dml.lock_row(tx, &pk_bytes, lock_fp.as_ref()).await? else { return Ok((0, 0, Vec::new())); };
                let row_res: Res<(u64, u64, Vec<Row>)> = async {
                    if let DmlOp::Update(ref assigns) = op {
                        let mut nr = dml.eval_set(assigns, compiled.as_ref().unwrap(), &or).await?;
                        let orig_or = or.clone();
                        if let Some(d) = Box::pin(rm.commit_upd(tx, &pk_bytes, (oc, or), &mut nr)).await? {
                            if d > 0 { ctx.check_storage_quota(d)?; }
                            let changed = u64::from(nr != orig_or);
                            return Ok((1, changed, want_ret.then_some(nr).into_iter().collect()));
                        }
                        Ok((0, 0, Vec::new()))
                    } else {
                        let rc = want_ret.then(|| or.clone());
                        if Box::pin(rm.delete(tx, &pk_bytes, (oc, or))).await? { Ok((1, 1, rc.into_iter().collect())) } else { Ok((0, 0, Vec::new())) }
                    }
                }.await;
                match row_res {
                    Ok(v) => Ok(v),
                    Err(ref e) if ignore_errs && is_ignorable(e) => {
                        crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                        tx.rollback_to(sp); Ok((0, 0, Vec::new()))
                    }
                    Err(e) => Err(e),
                }
            }.await; let (c, changed, rr) = finish_sp(tx, sp, res)?;
            if is_upd { crate::session::record_rows_changed(changed); }
            return finish_dml(ctx, tx, &schema, (alias.as_deref(), returning, (rr, c, None))).await;
        }
        let (mut pks, mut truncated) = Box::pin(dml.pks(tx, &order_by, limit_n)).await?; for pass in 0..2 {
            let sp = tx.savepoint(); let res: Res<(u64, u64, Vec<Row>, bool)> = async {
                let (mut cnt, mut changed_cnt, mut ret_rows, mut skipped_any) = (0u64, 0u64, Vec::new(), false); let multi_ok = pks.len() > 1 && limit_n != Some(1);
                if let DmlOp::Update(ref assigns) = op && multi_ok && need_stage && !ignore_errs
                {
                    let (plan, mut staged) = (compiled.as_ref().unwrap(), Vec::with_capacity(pks.len())); for epk in &pks {
                        ctx.check_timeout()?; brk_if!(limit_n.is_some_and(|l| staged.len() >= l));
                        let Some(old) = dml.lock_row(tx, epk, lock_fp.as_ref()).await? else { skipped_any = true; continue; };
                        let mut nr = dml.eval_set(assigns, plan, &old.1).await?;
                        let Some((ec, er)) = rm.prep_upd(tx, epk, old, &mut nr).await? else { skipped_any = true; continue; };
                        ctx.charge_mem(approx_row_bytes(&nr) + approx_row_bytes(&er) + epk.len() as u64 + 64)?;
                        staged.push((epk.clone(), er, ec, nr));
                    }
                    let (mut live, mut wb) = (Vec::with_capacity(staged.len()), 0u64); for (epk, mut or, mut oc, mut nr) in staged {
                        if schema.has_triggers {
                            let Some((lc, lr)) = rm.reload(tx, &epk).await? else { continue; }; if lr != or {
                                for i in 0..nr.len() { if lr[i] != or[i] && nr[i] == or[i] { nr[i] = lr[i].clone(); } }
                                populate_generated_columns(&schema, &mut nr)?; validate_row(&schema, &nr)?;
                                if !schema.foreign_keys.is_empty() && !schema.foreign_keys.iter().any(|f| eq_ci(&f.ref_table, &schema.name)) { validate_child_foreign_keys(ctx, tx, &schema, &nr).await?; }
                            }
                            (oc, or) = (lc, lr);
                        }
                        delete_row_and_indexes(ctx, tx, &schema, &or, &oc).await?; live.push((or, nr));
                    }
                    for (_, nr) in &live {
                        let nepk = encode_table_pk_suffix(&schema, nr); let rk = ctx.row_key(schema.table_id, &nepk);
                        ensure!(ctx.lock_get(tx, rk, Lm::Exclusive).await?.is_none(), DbError::DuplicateKey("PRIMARY".into()));
                        let d = write_row_and_indexes_with_epk(ctx, tx, &schema, nr, None, Some(&nepk)).await?;
                        if d > 0 { ctx.add_quota(&mut wb, d as u64)?; }
                    }
                    if schema.has_inbound_fks {
                        let trans: Vec<_> = live.iter().map(|(o, n)| (o, n)).collect();
                        enforce_parent_foreign_keys_batch(ctx, tx, &schema, &trans, 0).await?;
                    }
                    for (or, mut nr) in live {
                        if nr != or { changed_cnt += 1; }
                        rm.post_upd(tx, &or, &mut nr).await?; cnt += 1; ret_rows.extend(want_ret.then_some(nr));
                    }
                    return Ok((cnt, changed_cnt, ret_rows, skipped_any));
                }
                let batch_del = !is_upd && multi_ok && schema.has_inbound_fks && !schema.has_triggers && !ignore_errs;
                let (mut batch_deleted, mut wb) = (Vec::new(), 0u64); for epk in &pks {
                    ctx.check_timeout()?; let done = if batch_del { batch_deleted.len() } else { cnt as usize };
                    brk_if!(limit_n.is_some_and(|l| done >= l));
                    let Some((oc, or)) = dml.lock_row(tx, epk, lock_fp.as_ref()).await? else { skipped_any = true; continue; }; if batch_del {
                        delete_row_and_indexes(ctx, tx, &schema, &or, &oc).await?; ctx.charge_row(&or)?; batch_deleted.push(or);
                    } else if let DmlOp::Update(ref assigns) = op {
                        let row_sp = ignore_errs.then(|| tx.savepoint());
                        let row_res: Res<Option<(u64, bool, Row)>> = async {
                            let mut nr = dml.eval_set(assigns, compiled.as_ref().unwrap(), &or).await?;
                            let orig_or = or.clone();
                            if let Some(d) = Box::pin(rm.commit_upd(tx, epk, (oc, or), &mut nr)).await? {
                                Ok(Some((d, nr != orig_or, nr)))
                            } else { Ok(None) }
                        }.await;
                        match row_res {
                            Ok(Some((d, ch, nr))) => {
                                if d > 0 { ctx.add_quota(&mut wb, d)?; }
                                cnt += 1; if ch { changed_cnt += 1; }
                                ret_rows.extend(want_ret.then_some(nr));
                            }
                            Ok(None) => {}
                            Err(ref e) if ignore_errs && is_ignorable(e) => {
                                crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                                if let Some(rsp) = row_sp { tx.rollback_to(rsp); }
                            }
                            Err(e) => return Err(e),
                        }
                    } else {
                        let row_sp = ignore_errs.then(|| tx.savepoint());
                        let rc = want_ret.then(|| or.clone());
                        match Box::pin(rm.delete(tx, epk, (oc, or))).await {
                            Ok(true) => { cnt += 1; changed_cnt += 1; ret_rows.extend(rc); }
                            Ok(false) => {}
                            Err(ref e) if ignore_errs && is_ignorable(e) => {
                                crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                                if let Some(rsp) = row_sp { tx.rollback_to(rsp); }
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
                if batch_del {
                    if !batch_deleted.is_empty() { enforce_parent_foreign_keys_delete_batch(ctx, tx, &schema, &batch_deleted, 0).await?; }
                    let c = batch_deleted.len() as u64; return Ok((c, c, if want_ret { batch_deleted } else { Default::default() }, skipped_any));
                }
                Ok((cnt, changed_cnt, ret_rows, skipped_any))
            }.await; if let Ok((c, _, _, true)) = res && pass == 0 && truncated && limit_n.is_some_and(|l| (c as usize) < l)
            { tx.rollback_to(sp); pks = Box::pin(dml.pks(tx, &order_by, None)).await?.0; truncated = false; continue; }
            if let Some(ref pt) = pre_tx { tx.observe_read_ts(pt.max_observed_read_ts()); }
            let (c, changed, rr, _) = finish_sp(tx, sp, res)?;
            if is_upd { crate::session::record_rows_changed(changed); }
            return finish_dml(ctx, tx, &schema, (alias.as_deref(), returning, (rr, c, None))).await;
        }
        unreachable!()
    }
}
#[derive(PartialEq)]
enum JoinSource { Persistent, Temporary, Cte }
pub(super) struct JoinPart(String, ArcSchema, String, usize, usize, JoinSource);
fns! {
    pub(super) fn find_join_part(parts: &[JoinPart], db_opt: Option<&str>, name_lc: &str) -> Res<usize> {
        let pick = |m: Vec<usize>, label: &str| match m.len() {
            1 => Ok(m[0]), 0 => Err(DbError::TableNotFound(label.into())), _ => Err(sem_err!("ambiguous table '{label}'")),
        }; let find = |p: &dyn Fn(&JoinPart) -> bool| -> Vec<usize> { parts.iter().enumerate().filter(|(_, x)| p(x)).map(|(i, _)| i).collect() };
        if let Some(db) = db_opt {
            let m = find(&|p| eq_ci(&p.0, db) && (p.2 == name_lc || eq_ci(&p.1.name, name_lc))); return pick(m, &format!("{db}.{name_lc}"));
        }
        let am = find(&|p| p.2 == name_lc); ret_if!(!am.is_empty() => pick(am, name_lc)); pick(find(&|p| eq_ci(&p.1.name, name_lc)), name_lc)
    }
}
pub(super) type JoinRowKeys = Vec<Option<(TableId, Bytes)>>;
pub(super) type OuterFb = (usize, bool, JoinRowKeys);
pub(super) type ValidJoinTuple = (Row, JoinRowKeys);
pub(super) type PreStmtData = HashMap<(TableId, Bytes), RowCells>;
pub(super) type JoinOnSpec = (usize, usize, Jk, E);
pub(super) type MultiPrep = (Vec<JoinPart>, Vec<Row>, Scope, Vec<JoinOnSpec>);
pub(super) type RevalIn<'a> = (&'a [JoinPart], &'a BTreeSet<usize>, &'a [JoinOnSpec], Vec<Row>, &'a Scope, Option<&'a E>);
pub(super) type RevalOut = (Vec<ValidJoinTuple>, PreStmtData);
afns! {
    /// BUG-39e: Phase-1 locking & revalidation preserving LEFT/RIGHT outer-join rows as NULL-padded.
    pub(super) async fn lock_reval(ctx: &Ctx<'_>, t: &mut Tx, pt: OptTx<'_>, r: RevalIn<'_>, ctes: &CteMap) -> Res<RevalOut> {
        let (parts, target_parts, join_ons, joined_rows, scope, selection) = r;
        let mut lock_plan: BTreeMap<(TableId, Bytes), (Bytes, bool, ArcSchema)> = BTreeMap::new(); for jrow in &joined_rows {
            for (pi, p) in parts.iter().enumerate() {
                if let D::Bytes(epk) = &jrow[p.4] {
                    let tgt = target_parts.contains(&pi); lock_plan.entry((p.1.table_id, epk.clone())).and_modify(|e| e.1 |= tgt)
                        .or_insert_with(|| (ctx.row_key(p.1.table_id, epk), tgt, p.1.clone()));
                }
            }
        }
        let (mut prov, mut pre_data) = (HashMap::with_capacity(lock_plan.len()), HashMap::with_capacity(lock_plan.len()));
        for ((tid_k, epk), (rk, tgt, schema)) in lock_plan {
            ctx.check_timeout()?; let (raw_opt, newly) = ctx.lock_get_prov(t, rk.clone(), if tgt { Lm::Exclusive } else { Lm::Shared }).await?;
            prov.insert((tid_k, epk.clone()), (rk, newly));
            if let Some(raw) = raw_opt { pre_data.insert((tid_k, epk.clone()), ctx.dec_cells(Some(t), &schema, &epk, &raw).await?); }
        }
        let null_pad = |jr: &mut Row, pks: &mut [Option<(TableId, Bytes)>], miss: &mut [bool], pi: usize| {
            pks[pi] = None; miss[pi] = false; jr[parts[pi].3..=parts[pi].3 + parts[pi].1.columns.len()].fill(D::Null);
        }; let record_matches = |pks: &[Option<(TableId, Bytes)>], matched: &mut HashSet<OuterFb>| {
            for &(ts, rp, kind, _) in join_ons {
                if kind == Jk::Left && pks[rp].is_some() && pks[ts..rp].iter().any(Option::is_some) {
                    matched.insert((rp, true, pks[ts..rp].to_vec()));
                } else if kind == Jk::Right && pks[ts..rp].iter().any(Option::is_some) && pks[rp].is_some()
                { matched.insert((rp, false, vec![pks[rp].clone()])); }
            }
        }; let (mut direct, mut matched, mut deferred) = (Vec::with_capacity(joined_rows.len()), HashSet::new(), Vec::new());
        'rows: for mut jrow in joined_rows {
            ctx.check_timeout()?; let (mut pks, mut missing) = (vec![None; parts.len()], vec![false; parts.len()]);
            for (pi, p) in parts.iter().enumerate() {
                if let D::Bytes(epk) = &jrow[p.4] {
                    let k = (p.1.table_id, epk.clone()); if let Some((_, row)) = pre_data.get(&k) {
                        jrow[p.3..p.3 + row.len()].clone_from_slice(row); pks[pi] = Some(k);
                    } else { missing[pi] = true; }
                } else if let D::UInt64(pos) = jrow[p.4] {
                    // A session row needs an identity for outer-join revalidation,
                    // but never a storage lock. Table ID zero is not a storage ID.
                    pks[pi] = Some((0, Bytes::copy_from_slice(&pos.to_be_bytes())));
                }
            }
            let mut fbs: Vec<OuterFb> = Vec::new(); for &(ts, rp, kind, ref on_e) in join_ons {
                match kind {
                    Jk::Left => {
                        let left_any = pks[ts..rp].iter().any(Option::is_some); let left_miss = (ts..rp).any(|i| missing[i]);
                        let bad = missing[rp] || (pks[rp].is_some() && left_any && !left_miss && !eval_predicate(on_e, &jrow, scope)?);
                        if bad && left_any && !left_miss {
                            null_pad(&mut jrow, &mut pks, &mut missing, rp); fbs.push((rp, true, pks[ts..rp].to_vec()));
                        }
                    }
                    Jk::Right => {
                        let left_any = pks[ts..rp].iter().any(Option::is_some); let left_miss = (ts..rp).any(|i| missing[i]);
                        let bad = left_miss || (pks[rp].is_some() && !missing[rp] && left_any && !eval_predicate(on_e, &jrow, scope)?); if bad {
                            if pks[rp].is_some() && !missing[rp] {
                                (ts..rp).for_each(|lpi| null_pad(&mut jrow, &mut pks, &mut missing, lpi));
                                fbs.retain(|(frp, _, _)| *frp < ts || *frp >= rp); fbs.push((rp, false, vec![pks[rp].clone()]));
                            } else { missing[rp] = true; }
                        }
                    }
                    _ => {
                        let left_any = pks[ts..rp].iter().any(Option::is_some); let left_miss = (ts..rp).any(|i| missing[i]);
                        if pks[rp].is_some() && !missing[rp] && left_any && !left_miss && !eval_predicate(on_e, &jrow, scope)?
                        { missing[rp] = true; }
                    }
                }
            }
            if missing.iter().any(|&m| m) { continue 'rows; }
            if !fbs.is_empty() { deferred.push((fbs, jrow, pks)); continue; }
            record_matches(&pks, &mut matched); direct.push((jrow, pks));
        }
        deferred.sort_by_key(|(fbs, _, _)| { (std::cmp::Reverse(fbs.iter().map(|f| f.0).min().unwrap_or(0)), fbs.len()) });
        let (mut seen_def_pks, mut kept_def) = (HashSet::new(), Vec::new()); for (fbs, jr, pks) in deferred {
            if fbs.iter().all(|fb| !matched.contains(fb)) && seen_def_pks.insert(pks.clone()) {
                record_matches(&pks, &mut matched); kept_def.push((jr, pks));
            }
        }
        let (mut valid, mut used) = (Vec::with_capacity(direct.len()), HashSet::new());
        for (jrow, pks) in direct.into_iter().chain(kept_def) {
            if selection.is_none() || ctx.eval_pred(pt.or(Some(t)), selection.unwrap(), &jrow, scope, ctes).await?
            { used.extend(pks.iter().flatten().cloned()); valid.push((jrow, pks)); }
        }
        for (k, (rk, newly)) in prov { if newly && !used.contains(&k) { t.unlock_provisional_async(ctx.lock_mgr, &rk).await; } }
        Ok((valid, pre_data))
    }
}
items! { type MultiIn<'a> = (&'a str, bool, bool, P, &'a [Twj], &'a [(Option<String>, String)], Option<&'a E>); }
afns! {
    pub(super) async fn prep_multi_dml(ctx: &Ctx<'_>, tx: &mut Tx, m: MultiIn<'_>, ctes: &CteMap) -> Res<MultiPrep> {
        let (what, has_ret, has_ob_lim, priv_, sources, specs, selection) = m;
        ensure!(!has_ret, unsup!("RETURNING is not supported with multi-table {what}"));
        ensure!(!has_ob_lim, unsup!("ORDER BY / LIMIT is not supported with multi-table {what}"));
        let pre: Vec<_> = from_factors(sources).filter_map(|f| {
                db_table_alias(ctx.database, f).ok().map(|(db, tn, al)| (lc(al.as_deref().unwrap_or(&tn)), db.into_owned(), tn))
            }).collect();
        for (db_opt, tn) in specs {
            let hit = match db_opt {
                Some(db) => pre.iter().find(|(al, d, n)| eq_ci(d, db) && (al == tn || eq_ci(n, tn))), None => pre.iter()
                    .find(|(al, _, _)| al == tn).or_else(|| pre.iter().find(|(_, _, n)| eq_ci(n, tn))),
            }; if let Some((_, dbn, tname)) = hit { ctx.priv_check(dbn, Some(tname), priv_)?; }
        }
        let (scan_ts, ualiases) = (resolve_scan_ts(ctx, Some(tx), true), collect_unique_table_aliases_from(sources));
        let (mut parts, mut join_ons, mut cur) = (Vec::new(), Vec::new(), None::<Rel>); for twj in sources {
            let (ts_idx, base_off, mut tr) = (parts.len(), cur.as_ref().map_or(0, |c| c.2.len()), None::<Rel>);
            let mut items = vec![(&twj.relation, Jk::Inner, None)]; push_joins(&mut items, &twj.joins)?;
            let last_right = items.iter().rposition(|(_, k, _)| k.preserves_right());
            for (idx, (factor, kind, on_expr)) in items.into_iter().enumerate() {
                if let Some(oe) = on_expr { join_ons.push((ts_idx, parts.len(), kind, oe.clone())); }
                let (eff_db, tname, alias) = db_table_alias(ctx.database, factor)?;
                let is_cte = matches!(factor, Tf::Table { name, .. } if name.0.len() == 1 && ctes.contains_key(&lc(&tname)));
                if is_cte {
                    let entry = ctes.get(&lc(&tname)).unwrap();
                    let (cols, colls, rows) = entry.as_ref();
                    let eff_alias = lc(alias.as_deref().unwrap_or(&tname));
                    let mut bindings = scope_from_cols(Some(alias.unwrap_or_else(|| tname.clone())), cols, colls).bindings;
                    let mut r_types = vec![Dt::Text; cols.len()];
                    r_types.push(Dt::Blob);
                    bindings.push(col_bind(None, format!("__epk_cte_{}", parts.len()), cols.len(), Coll::Utf8mb4Bin));
                    let r_scope = Scope { bindings };
                    let mut r_rows = Vec::with_capacity(rows.len());
                    for (ri, r) in rows.iter().enumerate() {
                        ctx.tick(ri)?;
                        let mut row = r.clone();
                        row.push(D::Null);
                        ctx.charge_row(&row)?;
                        r_rows.push(row);
                    }
                    let fake_cols: Vec<Col> = cols.iter().enumerate().map(|(ci, cm)| Col {
                        col_id: ci as u16 + 1, name: cm.name.clone(), data_type: Dt::Text, declared_type: None,
                        nullable: true, default_expr_sql: None, auto_increment: false, collation: colls.get(ci).copied().unwrap_or(Coll::Utf8mb4Bin),
                        generated: None, on_update_precision: None, comment: None,
                    }).collect();
                    let fake_schema = Arc::new(Schema {
                        db_id: 0, table_id: 0, name: tname, columns: fake_cols, primary_key: Vec::new(),
                        has_implicit_rowid: false, indexes: Vec::new(), next_index_id: 1, next_col_id: 1,
                        schema_version: 1, blob_inline_threshold_bytes: 0, default_collation: Coll::MysqlGeneralCi,
                        partition: None, partition_group: None,
                        foreign_keys: Vec::new(), has_inbound_fks: false, check_constraints: Vec::new(),
                        has_triggers: false, comment: None, created_at_unix: 0,
                    });
                    let off = base_off + tr.as_ref().map_or(0, |t| t.2.len()); let pk_slot = off + cols.len();
                    parts.push(JoinPart(eff_db.into_owned(), fake_schema, eff_alias, off, pk_slot, JoinSource::Cte));
                    let rel = (r_rows, r_scope, r_types);
                    tr = Some(match tr { None => rel, Some(l) => exec_join(ctx, kind, l, rel, on_expr, None)? });
                    continue;
                }
                ctx.priv_check(&eff_db, Some(&tname), P::Select)?;
                let (schema, tmp) = match crate::session::get_temp_table_qos(&eff_db, &tname, ctx.qos, Some(tx))? {
                    Some((s, rows)) => (Arc::new(s), Some(rows)),
                    None => (ctx.need_tbl_dml(&eff_db, &tname, tx).await?, None),
                };
                let (mut r_types, mut bindings) = (table_col_types(&schema), table_scope(&schema, alias.as_deref()).bindings);
                bindings.push(col_bind(None, format!("__epk_{}", schema.table_id), schema.columns.len(), Coll::Utf8mb4Bin));
                let (r_scope, eff_alias) = (Scope { bindings }, lc(alias.as_deref().unwrap_or(&schema.name)));
                let (r_rows, source) = if let Some(mut rows) = tmp {
                    r_types.push(Dt::UnsignedBigInt);
                    for (pos, row) in rows.iter_mut().enumerate() {
                        ctx.tick(pos)?;
                        ctx.charge_mem(std::mem::size_of::<D>() as u64)?;
                        row.push(D::UInt64(pos as u64));
                    }
                    (rows, JoinSource::Temporary)
                } else {
                    r_types.push(Dt::Blob);
                    let mut r_rows = Vec::new();
                    let can_push = (idx == 0 && last_right.is_none()) || (idx > 0 && !kind.preserves_left() && last_right.is_none_or(|lr| lr <= idx));
                    let pushed = can_push.then(|| extract_pushed_join_filter(factor, selection, &ualiases)).flatten();
                    let ap = pushed.as_ref().map_or(Ap::TableScan, |pf| { choose_access_path_for(&schema, Some(&eff_alias), Some(pf)) });
                    let fp = pushed.as_ref().and_then(|pf| CompiledPred::try_compile(pf, &r_scope));
                    for (epk, v) in ctx.scan_ap_raw(tx, &schema, &ap, scan_ts, false).await? {
                        ctx.check_timeout()?; let mut row = ctx.dec_mask(Some(tx), (&schema, &epk, &v, None), BlobReadMode::At(scan_ts)).await?;
                        cont_if!(!eval_opt_pred(fp.as_ref(), pushed.as_ref(), &row, &r_scope)?); row.push(D::Bytes(epk));
                        ctx.charge_row(&row)?; r_rows.push(row);
                    }
                    (r_rows, JoinSource::Persistent)
                };
                let off = base_off + tr.as_ref().map_or(0, |t| t.2.len()); let pk_slot = off + schema.columns.len();
                parts.push(JoinPart(eff_db.into_owned(), schema, eff_alias, off, pk_slot, source)); let rel = (r_rows, r_scope, r_types);
                tr = Some(match tr { None => rel, Some(l) => exec_join(ctx, kind, l, rel, on_expr, None)? });
            }
            if let Some(t) = tr { cur = Some(match cur { None => t, Some(l) => exec_join(ctx, Jk::Inner, l, t, None, None)? }); }
        }
        let (mut rows, cur_scope, _) = cur.unwrap_or_default();
        if let Some(we) = selection { rows = QEnv(ctx, Some(tx), ctes).filter_rows(rows, we, &cur_scope).await?; }
        Ok((parts, rows, cur_scope, join_ons))
    }
}
items! { enum MultiDmlOp { Update(Vec<(usize, usize, E)>), Delete } type MultiRun<'a> = (MultiPrep, BTreeSet<usize>, Option<&'a E>, MultiDmlOp); }
type TempJoin<'a> = (&'a JoinPart, usize, &'a [ValidJoinTuple], &'a Scope, &'a MultiDmlOp);
async fn stage_temp_join(ctx: &Ctx<'_>, tx: &Tx, pt: OptTx<'_>, input: TempJoin<'_>, ctes: &CteMap) -> Res<temp::Changes> {
    let (part, pi, tuples, scope, op) = input;
    let s = &part.1;
    let mut seen = HashSet::new();
    let mut updated = HashMap::new();
    let mut keys = if ctx.dml_ignore && matches!(op, MultiDmlOp::Update(_)) {
        Some(crate::session::inspect_temp_rows(&part.0, &s.name, tx, |rows, _| temp::UniqueKeys::from_rows(ctx, s, rows))?)
    } else { None };
    for (n, (row, _)) in tuples.iter().enumerate() {
        ctx.tick(n)?;
        let D::UInt64(pos) = row[part.4] else { continue };
        let pos = pos as usize;
        if !seen.insert(pos) { continue; }
        let MultiDmlOp::Update(assignments) = op else { continue };
        let old = &row[part.3..part.4];
        let candidate: Res<Row> = async {
            let mut new = old.to_vec();
            let mut eval_row = row.clone();
            for (target, ci, expr) in assignments {
                if *target == pi {
                    let value = if is_default_keyword(expr) {
                        eval_default_for_col(&s.columns[*ci], false)?
                    } else {
                        let mut ve = expr.clone();
                        rewrite_default_fn(&mut ve, s, Some(&part.2))?;
                        ctx.eval_mat(pt.or(Some(tx)), &ve, &eval_row, scope, ctes).await?
                    };
                    let cv = cast_column_dml(&value, &s.columns[*ci])?;
                    new[*ci] = cv.clone();
                    eval_row[part.3 + *ci] = cv;
                }
            }
            RowMut(ctx, s).refresh_ts(old, &mut new, |i| assignments.iter().any(|(t, ci, _)| *t == pi && *ci == i));
            if let Some(keys) = &mut keys {
                keys.update(s, pos, old, &mut new)?;
            } else {
                populate_generated_columns(s, &mut new)?;
                validate_row(s, &new)?;
            }
            Ok(new)
        }.await;
        let new = match candidate {
            Err(ref e) if ctx.dml_ignore && ignorable_insert_error(e) => {
                crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                continue;
            }
            other => other?,
        };
        ctx.charge_row(&new)?;
        updated.insert(pos, new);
    }
    Ok(match op {
        MultiDmlOp::Delete => temp::Changes::Delete(seen),
        MultiDmlOp::Update(_) => temp::Changes::Update(updated),
    })
}
afns! {
    async fn run_multi_dml(ctx: &Ctx<'_>, tx: &mut Tx, r: MultiRun<'_>, ctes: &CteMap) -> Res<Out> {
        let ((parts, joined_rows, scope, join_ons), targets, sel, op) = r; let is_upd = matches!(op, MultiDmlOp::Update(_));
        let priv_ = if is_upd { P::Update } else { P::Delete };
        let mut temp_names = HashSet::new();
        for &pi in &targets {
            let p = &parts[pi];
            ensure!(p.5 != JoinSource::Cte, sem_err!("cannot modify CTE '{}'", p.1.name));
            if p.5 == JoinSource::Temporary {
                ensure!(temp_names.insert((lc(&p.0), lc(&p.1.name))), unsup!("multiple target aliases for temporary table '{}'", p.1.name));
            }
            ctx.priv_check(&parts[pi].0, Some(&parts[pi].1.name), priv_)?;
        } if is_upd { ctx.check_storage_quota(0)?; }
        let op_sq = matches!(&op, MultiDmlOp::Update(g) if g.iter().any(|(_, _, e)| expr_has_subquery(e)));
        let pre_tx = (op_sq || sel.is_some_and(expr_has_subquery)).then(|| snapshot_tx_for_dml(tx)); let sp = tx.savepoint();
        let (local, targets): (BTreeSet<_>, BTreeSet<_>) = targets.into_iter().partition(|&pi| parts[pi].5 == JoinSource::Temporary);
        let mut staged_local = Vec::new();
        // A trigger on a persistent target can write a session table during
        // this same statement. Its original row positions would then be stale.
        let mut watched = Vec::new();
        if !targets.is_empty() {
            for p in parts.iter().filter(|p| p.5 == JoinSource::Temporary) {
                watched.push((p, crate::session::temp_table_revision(&p.0, &p.1.name)?));
            }
        }
        let res: Res<u64> = async {
            let rv = (&parts[..], &targets, &join_ons[..], joined_rows, &scope, sel);
            let (valid_tuples, mut live_data) = Box::pin(lock_reval(ctx, tx, pre_tx.as_ref(), rv, ctes)).await?;
            for pi in local {
                let input = (&parts[pi], pi, &valid_tuples[..], &scope, &op);
                let changes = stage_temp_join(ctx, tx, pre_tx.as_ref(), input, ctes).await?;
                staged_local.push((pi, changes));
            }
            if targets.is_empty() { return Ok(0); }
            match op {
                MultiDmlOp::Update(grouped) => {
                    let (mut live_pk, mut touched, mut wb) = (HashMap::<(TableId, Bytes), Bytes>::new(), HashSet::new(), 0u64);
                    let any_trig = parts.iter().any(|p| p.1.has_triggers); let any_se = any_trig || parts.iter().any(|p| p.1.has_inbound_fks);
                    let ignore_errs = ctx.dml_ignore;
                    let is_ignorable = |e: &DbError| matches!(
                        e,
                        DbError::DuplicateKey(_) | DbError::NotNullViolation(_) | DbError::CheckConstraintViolation(_)
                        | DbError::ForeignKeyViolation(_) | DbError::ForeignKeyReferenced(_) | DbError::DataOutOfRange(_)
                        | DbError::DataTooLong(_) | DbError::NoDefaultForField(_) | DbError::TypeError(_)
                    );
                    let part_schemas: Vec<(Option<&str>, &Schema)> = parts.iter().map(|p| (Some(p.2.as_str()), p.1.as_ref())).collect();
                    let need_stage = !ignore_errs && !any_trig && valid_tuples.len() > 1 && targets.iter().any(|&pi| {
                            let schema = &parts[pi].1; let key_hit = grouped.iter().any(|(tpi, ci, _)| {
                                *tpi == pi && {
                                    let cn = &schema.columns[*ci].name; schema.primary_key.iter().any(|pk| eq_ci(pk, cn))
                                        || schema.indexes.iter().any(|idx| idx.is_unique && index_refs_col(idx, cn))
                                }
                            }); key_hit || schema.has_inbound_fks || schema.has_generated_columns()
                        });
                    if need_stage {
                        let mut staged: Vec<(usize, Bytes, RowCells, Row)> = Vec::with_capacity(valid_tuples.len());
                        let mut _changed = 0u64;
                        for (mut jrow, pks) in valid_tuples {
                            ctx.check_timeout()?; let pending: Vec<usize> = targets.iter()
                                .copied().filter(|&pi| pks[pi].as_ref().is_some_and(|k| !touched.contains(k))).collect();
                            cont_if!(pending.is_empty()); for (pi, pk_info) in pks.iter().enumerate() {
                                if let Some((tid_k, oepk)) = pk_info && let Some((_, row)) = live_data.get(&(*tid_k, oepk.clone()))
                                { jrow[parts[pi].3..parts[pi].3 + row.len()].clone_from_slice(row); }
                            }
                            let mut eval_vals = Vec::with_capacity(grouped.len()); for (tpi, ci, ve) in &grouped {
                                cont_if!(!pending.contains(tpi));
                                let val = if is_default_keyword(ve) {
                                    eval_default_for_col(&parts[*tpi].1.columns[*ci], false)?
                                } else {
                                    let mut vexpr = ve.clone();
                                    rewrite_default_fn_multi(&mut vexpr, &part_schemas)?;
                                    ctx.eval_mat(pre_tx.as_ref().or(Some(tx)), &vexpr, &jrow, &scope, ctes).await?
                                };
                                let cv = cast_column_dml(&val, &parts[*tpi].1.columns[*ci])?;
                                // Left-to-right MySQL SET semantics: immediately reflect written value in `jrow`.
                                jrow[parts[*tpi].3 + *ci] = cv.clone();
                                if let Some(ref tk) = pks[*tpi] {
                                    for &opi in &pending {
                                        if opi != *tpi && pks[opi].as_ref() == Some(tk) {
                                            jrow[parts[opi].3 + *ci] = cv.clone();
                                        }
                                    }
                                }
                                eval_vals.push((*tpi, *ci, cv));
                            }
                            let mut physical: Vec<(TableId, Bytes, usize, Vec<usize>)> = Vec::with_capacity(pending.len()); for pi in pending {
                                let Some((tid_k, oepk)) = pks[pi].clone() else { continue; };
                                if let Some(ex) = physical.iter_mut().find(|(t, k, _, _)| *t == tid_k && *k == oepk)
                                { ex.3.push(pi); } else { physical.push((tid_k, oepk, pi, vec![pi])); }
                            }
                            for (tid_k, oepk, primary_pi, pis) in physical {
                                let (schema, k) = (&parts[primary_pi].1, (tid_k, oepk.clone()));
                                let cur = match live_data.remove(&k) { Some(v) => Some(v), None => RowMut(ctx, schema).reload(tx, &oepk).await? };
                                let Some((oc, or)) = cur else { continue }; let mut nr = or.clone();
                                for (tpi, ci, v) in &eval_vals { if pis.contains(tpi) { nr[*ci] = v.clone(); } }
                                let pctx = ctx.with_db(&parts[primary_pi].0); let rm = RowMut(&pctx, schema);
                                rm.refresh_ts(&or, &mut nr, |i| { eval_vals.iter().any(|(pi, ci, _)| pis.contains(pi) && *ci == i) });
                                let Some((ec, er)) = rm.prep_upd(tx, &oepk, (oc, or), &mut nr).await? else { continue; };
                                if nr != er { _changed += 1; }
                                ctx.charge_mem(approx_row_bytes(&nr) + approx_row_bytes(&er) + oepk.len() as u64 + 64)?;
                                live_data.insert(k.clone(), (Vec::new(), nr.clone())); touched.insert(k);
                                staged.push((primary_pi, oepk, (ec, er), nr));
                            }
                        }
                        for (pi, _, (oc, or), _) in &staged {
                            let pctx = ctx.with_db(&parts[*pi].0); delete_row_and_indexes(&pctx, tx, &parts[*pi].1, or, oc).await?;
                        }
                        for (pi, _, _, nr) in &staged {
                            let (pctx, schema) = (ctx.with_db(&parts[*pi].0), &parts[*pi].1); let nepk = encode_table_pk_suffix(schema, nr);
                            let rk = pctx.row_key(schema.table_id, &nepk);
                            ensure!(pctx.lock_get(tx, rk, Lm::Exclusive).await?.is_none(), DbError::DuplicateKey("PRIMARY".into()));
                            let d = write_row_and_indexes_with_epk(&pctx, tx, schema, nr, None, Some(&nepk)).await?;
                            if d > 0 { ctx.add_quota(&mut wb, d as u64)?; }
                        }
                        let mut by_tbl: Vec<(usize, Vec<(&Row, &Row)>)> = Vec::new(); for (pi, _, (_, or), nr) in &staged {
                            if !parts[*pi].1.has_inbound_fks { continue; }
                            let tid_k = parts[*pi].1.table_id;
                            if let Some(g) = by_tbl.iter_mut().find(|(gpi, _)| parts[*gpi].1.table_id == tid_k) { g.1.push((or, nr)); } else { by_tbl.push((*pi, vec![(or, nr)])); }
                        }
                        let cascaded = !by_tbl.is_empty(); for (pi, trans) in by_tbl {
                            let pctx = ctx.with_db(&parts[pi].0); enforce_parent_foreign_keys_batch(&pctx, tx, &parts[pi].1, &trans, 0).await?;
                        }
                        for (pi, _, (_, or), mut nr) in staged {
                            let pctx = ctx.with_db(&parts[pi].0); let schema = &parts[pi].1; if cascaded && !schema.foreign_keys.is_empty() {
                                let nepk = encode_table_pk_suffix(schema, &nr);
                                let Some((_, fresh)) = pctx.get_full(tx, schema, &nepk).await? else { continue; }; nr = fresh;
                            }
                            RowMut(&pctx, schema).post_upd(tx, &or, &mut nr).await?;
                        }
                        crate::session::record_rows_changed(_changed);
                        return Ok(touched.len() as u64);
                    }
                    let mut _changed = 0u64;
                    for (mut jrow, pks) in valid_tuples {
                        ctx.check_timeout()?; let pending: Vec<usize> = targets.iter()
                            .copied().filter(|&pi| pks[pi].as_ref().is_some_and(|k| !touched.contains(k))).collect();
                        cont_if!(pending.is_empty()); for (pi, pk_info) in pks.iter().enumerate() {
                            if let Some((tid_k, oepk)) = pk_info {
                                let k = (*tid_k, oepk.clone()); let cepk = live_pk.get(&k).cloned().unwrap_or_else(|| oepk.clone());
                                if any_se && parts[pi].5 == JoinSource::Persistent && let Some(cr) = ctx.get_full(tx, &parts[pi].1, &cepk).await?
                                { live_data.insert(k.clone(), cr); }
                                if let Some((_, row)) = live_data.get(&k) { jrow[parts[pi].3..parts[pi].3 + row.len()].clone_from_slice(row); }
                            }
                        }
                        let mut eval_vals = Vec::with_capacity(grouped.len()); for (tpi, ci, ve) in &grouped {
                            cont_if!(!pending.contains(tpi));
                            let val = if is_default_keyword(ve) {
                                eval_default_for_col(&parts[*tpi].1.columns[*ci], false)?
                            } else {
                                let mut vexpr = ve.clone();
                                rewrite_default_fn_multi(&mut vexpr, &part_schemas)?;
                                ctx.eval_mat(pre_tx.as_ref().or(Some(tx)), &vexpr, &jrow, &scope, ctes).await?
                            };
                            let cv = cast_column_dml(&val, &parts[*tpi].1.columns[*ci])?;
                            jrow[parts[*tpi].3 + *ci] = cv.clone();
                            if let Some(ref tk) = pks[*tpi] {
                                for &opi in &pending {
                                    if opi != *tpi && pks[opi].as_ref() == Some(tk) {
                                        jrow[parts[opi].3 + *ci] = cv.clone();
                                    }
                                }
                            }
                            eval_vals.push((*tpi, *ci, cv));
                        }
                        let mut physical: Vec<(TableId, Bytes, usize, Vec<usize>)> = Vec::with_capacity(pending.len()); for pi in pending {
                            let Some((tid_k, oepk)) = pks[pi].clone() else { continue; };
                            if let Some(ex) = physical.iter_mut().find(|(t, k, _, _)| *t == tid_k && *k == oepk)
                            { ex.3.push(pi); } else { physical.push((tid_k, oepk, pi, vec![pi])); }
                        }
                        for (tid_k, oepk, primary_pi, pis) in physical {
                            let (schema, k) = (&parts[primary_pi].1, (tid_k, oepk.clone()));
                            let cepk = live_pk.get(&k).cloned().unwrap_or_else(|| oepk.clone()); let cur = match (any_se, live_data.remove(&k)) {
                                (true, _) => ctx.get_full(tx, schema, &cepk).await?, (false, Some(v)) => Some(v),
                                (false, None) => RowMut(ctx, schema).reload(tx, &cepk).await?,
                            }; let Some((oc, or)) = cur else { continue };
                            let mut nr = or.clone(); for (tpi, ci, v) in &eval_vals { if pis.contains(tpi) { nr[*ci] = v.clone(); } }
                            let pctx = ctx.with_db(&parts[primary_pi].0); let rm = RowMut(&pctx, schema);
                            rm.refresh_ts(&or, &mut nr, |i| { eval_vals.iter().any(|(pi, ci, _)| pis.contains(pi) && *ci == i) });
                            let orig_or = or.clone();
                            let row_sp = ignore_errs.then(|| tx.savepoint());
                            match rm.commit_upd(tx, &cepk, (oc, or), &mut nr).await {
                                Ok(Some(d)) => {
                                    if d > 0 { ctx.add_quota(&mut wb, d)?; }
                                    if nr != orig_or { _changed += 1; }
                                    let nepk = encode_table_pk_suffix(schema, &nr);
                                    if let Some(cr) = ctx.get_full(tx, schema, &nepk).await? { live_data.insert(k.clone(), cr); }
                                    live_pk.insert(k.clone(), nepk); touched.insert(k);
                                }
                                Ok(None) => {}
                                Err(ref e) if ignore_errs && is_ignorable(e) => {
                                    crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                                    if let Some(rsp) = row_sp { tx.rollback_to(rsp); }
                                }
                                Err(e) => return Err(e),
                            }
                        }
                    }
                    crate::session::record_rows_changed(_changed);
                    Ok(touched.len() as u64)
                }
                MultiDmlOp::Delete => {
                    let ignore_errs = ctx.dml_ignore;
                    let is_ignorable = |e: &DbError| matches!(
                        e,
                        DbError::ForeignKeyReferenced(_) | DbError::ForeignKeyViolation(_)
                        | DbError::CheckConstraintViolation(_) | DbError::NotNullViolation(_)
                    );
                    let (mut seen, mut cnt) = (HashSet::new(), 0u64); for (_, pks) in valid_tuples {
                        for &pi in &targets {
                            if let Some((tid_k, epk)) = pks[pi].clone() && seen.insert((tid_k, epk.clone()))
                            {
                                ctx.check_timeout()?; let pctx = ctx.with_db(&parts[pi].0);
                                let rm = RowMut(&pctx, &parts[pi].1);
                                let row_sp = ignore_errs.then(|| tx.savepoint());
                                if let Some(old) = rm.reload(tx, &epk).await? {
                                    match rm.delete(tx, &epk, old).await {
                                        Ok(true) => { cnt += 1; }
                                        Ok(false) => {}
                                        Err(ref e) if ignore_errs && is_ignorable(e) => {
                                            crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                                            if let Some(rsp) = row_sp { tx.rollback_to(rsp); }
                                        }
                                        Err(e) => return Err(e),
                                    }
                                }
                            }
                        }
                    }
                    Ok(cnt)
                }
            }
        }.await; if let Some(ref pt) = pre_tx { tx.observe_read_ts(pt.max_observed_read_ts()); }
        let mut local_count = 0;
        let res = res.and_then(|count| {
            for (p, revision) in watched {
                ensure!(crate::session::temp_table_revision(&p.0, &p.1.name)? == revision,
                    unsup!("trigger modified temporary table '{}' used by the outer statement", p.1.name));
            }
            for (pi, changes) in staged_local {
                local_count += changes.apply(ctx, tx, &parts[pi].0, &parts[pi].1.name)?;
            }
            Ok(count)
        });
        let c = finish_sp(tx, sp, res)?; for &pi in &targets { ctx.with_db(&parts[pi].0).notify_table_write(&parts[pi].1, c); }
        Ok(Out::affected(c + local_count, None, tx.read_ts))
    }
    pub(super) async fn execute_update(ctx: &Ctx<'_>, tx: &mut Tx, u: Update) -> Res<Out> {
        Box::pin(execute_update_with_ctes(ctx, tx, u, &CteMap::new())).await
    }
    pub(super) async fn execute_update_with_ctes(ctx: &Ctx<'_>, tx: &mut Tx, u: Update, ctes: &CteMap) -> Res<Out> {
        let Update { table, assignments, from, selection, order_by, limit, returning, .. } = u;
        ensure!(from.is_none(), unsup!("UPDATE ... FROM is not supported; use UPDATE t1 JOIN t2 SET ...")); if table.joins.is_empty() {
            let cl = (selection, order_by, limit, returning);
            return Box::pin(dml_scan(ctx, tx, &table.relation, DmlOp::Update(assignments), cl, ctes)).await;
        }
        let qualifier = |o: &ObjectName, back: usize| lc(&crate::expr::object_name_part(&o.0[o.0.len() - back]));
        let pre_specs: Vec<_> = assignments.iter().filter_map(|a| match &a.target {
            AssignmentTarget::ColumnName(o) if o.0.len() >= 2 => Some((None, qualifier(o, 2))), _ => None,
        }).collect(); let ob_lim = !order_by.is_empty() || limit.is_some();
        let inp = ("UPDATE ... JOIN", returning.is_some(), ob_lim, P::Update, std::slice::from_ref(&table), &pre_specs[..], selection.as_ref());
        let prep = prep_multi_dml(ctx, tx, inp, ctes).await?;
        let (mut grouped, mut target_parts) = (Vec::with_capacity(assignments.len()), BTreeSet::new()); for a in assignments {
            let AssignmentTarget::ColumnName(obj) = &a.target else { return Err(unsup!("assignment target {}", a.target)); };
            let col_n = object_name_last(obj); let (pi, ci) = if obj.0.len() >= 2 {
                let db_opt = (obj.0.len() >= 3).then(|| qualifier(obj, 3)); let pi = find_join_part(&prep.0, db_opt.as_deref(), &qualifier(obj, 2))?;
                (pi, prep.0[pi].1.column_index(&col_n).ok_or(DbError::ColumnNotFound(col_n))?)
            } else {
                let m: Vec<_> = prep.0.iter().enumerate().filter_map(|(i, p)| p.1.column_index(&col_n).map(|c| (i, c))).collect(); match m.len() {
                    1 => m[0], 0 => return Err(DbError::ColumnNotFound(col_n)),
                    _ => return Err(sem_err!("column '{col_n}' in field list is ambiguous")),
                }
            }; reject_generated_write(&prep.0[pi].1, ci)?; target_parts.insert(pi); grouped.push((pi, ci, a.value));
        }
        run_multi_dml(ctx, tx, (prep, target_parts, selection.as_ref(), MultiDmlOp::Update(grouped)), ctes).await
    }
    pub(super) async fn execute_delete(ctx: &Ctx<'_>, tx: &mut Tx, del: Delete) -> Res<Out> {
        Box::pin(execute_delete_with_ctes(ctx, tx, del, &CteMap::new())).await
    }
    pub(super) async fn execute_delete_with_ctes(ctx: &Ctx<'_>, tx: &mut Tx, del: Delete, ctes: &CteMap) -> Res<Out> {
        let tables = match del.from { FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t };
        let single = tables.len() <= 1 && del.tables.is_empty() && !tables.first().is_some_and(|t| !t.joins.is_empty());
        if single && del.using.is_none() {
            let rel = &tables.first().ok_or_else(|| DbError::SyntaxError("DELETE missing table".into()))?.relation;
            let cl = (del.selection, del.order_by, del.limit, del.returning); return Box::pin(dml_scan(ctx, tx, rel, DmlOp::Delete, cl, ctes)).await;
        }
        let sources: Vec<Twj> = match del.using {
            Some(using_tbls) => {
                let fkey = |f: &Tf| { db_table_alias(ctx.database, f).ok().map(|(db, tn, al)| (lc(&db), lc(al.as_deref().unwrap_or(&tn)))) };
                let ukeys: HashSet<_> = from_factors(&using_tbls).filter_map(fkey).collect();
                tables.iter().filter(|t| fkey(&t.relation).is_some_and(|k| !ukeys.contains(&k))).cloned().chain(using_tbls).collect()
            }
            None => tables.clone(),
        }; let target_specs: Vec<(Option<String>, String)> = if !del.tables.is_empty() {
            del.tables.iter().map(|n| {
                    Ok(if n.0.len() >= 2 { let (db, tn) = resolve_db_and_table(ctx.database, n)?; (Some(lc(&db)), lc(&tn)) } else { (None, lc(&object_name_last(n))) })
                }).collect::<Res<_>>()?
        } else {
            tables.iter().filter_map(|twj| db_table_alias(ctx.database, &twj.relation).ok())
                .map(|(db, tn, al)| al.map_or_else(|| (Some(lc(&db)), lc(&tn)), |a| (None, lc(&a)))).collect()
        }; let ob_lim = !del.order_by.is_empty() || del.limit.is_some();
        let inp = ("DELETE ... JOIN", del.returning.is_some(), ob_lim, P::Delete, &sources[..], &target_specs[..], del.selection.as_ref());
        let prep = prep_multi_dml(ctx, tx, inp, ctes).await?; let target_parts: BTreeSet<usize> = target_specs.into_iter()
            .map(|(d, tn)| find_join_part(&prep.0, d.as_deref(), &tn)).collect::<Res<_>>()?;
        run_multi_dml(ctx, tx, (prep, target_parts, del.selection.as_ref(), MultiDmlOp::Delete), ctes).await
    }
}
