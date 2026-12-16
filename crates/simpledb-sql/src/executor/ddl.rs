//! DDL execution: CREATE TABLE, ALTER TABLE, constraints, and column rewrites.
use super::*;

fns! {
    pub(super) fn is_pk_col(s: &Schema, name: &str) -> bool { s.primary_key.iter().any(|p| eq_ci(p, name)) }
    pub(super) fn fk_refs_table_col(f: &ForeignKeyDef, tbl: &str, col: Option<&str>) -> bool {
        eq_ci(&f.ref_table, tbl) && col.is_none_or(|c| f.ref_columns.iter().any(|rc| eq_ci(rc, c)))
    }
    pub(super) fn expr_idx_refs_col(i: &Idx, col: &str) -> bool {
        matches!(&i.kind, Ik::Functional { expr_sql } | Ik::MultiValued { expr_sql, .. } if expr_sql_refs_col(expr_sql, col))
    }
    pub(super) fn index_refs_col(i: &Idx, col: &str) -> bool { i.columns.iter().any(|c| eq_ci(c, col)) || expr_idx_refs_col(i, col) }
    pub(super) fn mk_check(name: Option<Ident>, pfx: &str, n: usize, expr: &E) -> CheckConstraintDef {
        let name = name.map_or_else(|| format!("chk_{pfx}_{n}"), |id| ident_name(&id)); CheckConstraintDef { name, expr_sql: format_mysql_node(expr) }
    }
    pub(super) fn mk_index(index_id: u32, name: String, columns: Vec<String>, is_unique: bool, kind: Ik) -> Idx {
        Idx { index_id, name, columns, is_unique, is_global: false, kind, state: Is::Ready }
    }
}
items! {
    pub(super) type PendingFk = (Option<String>, Vec<String>, sqlparser::ast::ForeignKeyConstraint);
    pub(super) type ColExtra<'a> = (&'a mut Vec<CheckConstraintDef>, &'a mut Vec<PendingFk>);
    pub(super) type ColOptIn<'a> = (&'a str, &'a Dt, Coll, bool, bool);
    #[derive(Default)]
    pub(super) struct ParsedColOpts {
        nullable: bool, def_sql: Option<String>, on_upd: Option<u8>, auto_inc: bool,
        is_pk: bool, is_uk: bool, generated: Option<GeneratedColumnDef>, collation: Coll, explicit_coll: bool,
    }
}
fns! {
    pub(super) fn parse_col_opts(
        (cname, dt, coll, is_pk, allow_ai): ColOptIn<'_>, opts: impl IntoIterator<Item = (Option<Ident>, Co)>, mut extra: Option<ColExtra<'_>>,
    ) -> Res<ParsedColOpts> {
        let mut o = ParsedColOpts { nullable: !is_pk, collation: coll, ..Default::default() }; for (name, opt) in opts {
            match opt {
                Co::Null if !is_pk => o.nullable = true, Co::Null | Co::Comment(_) | Co::CharacterSet(_) => {}
                Co::NotNull => o.nullable = false, Co::Default(e) => o.def_sql = Some(format_mysql_node(&e)), Co::OnUpdate(e) => {
                    let ts = matches!(dt, Dt::Timestamp | Dt::DateTime | Dt::TimestampFsp(_) | Dt::DateTimeFsp(_));
                    let p = ts.then(|| match uc(&e.to_string()).as_str() {
                        "CURRENT_TIMESTAMP" | "CURRENT_TIMESTAMP()" => Some(0),
                        s => s.strip_prefix("CURRENT_TIMESTAMP(")?.strip_suffix(')')?.parse::<u8>().ok().filter(|&p| p <= 6),
                    }); o.on_upd = Some(p.flatten().ok_or_else(|| sem_err!("invalid ON UPDATE {e} for {dt}"))?);
                }
                Co::Collation(c) => { (o.collation, o.explicit_coll) = (Coll::from_name(&c.to_string()), true) }
                // BUG-38: Never match AUTO_INCREMENT via `.to_string().contains(...)`.
                Co::DialectSpecific(toks)
                    if allow_ai && toks.iter().any(|t| eq_ci(&t.to_string(), "AUTO_INCREMENT")) => { o.auto_inc = true; }
                Co::Identity(_) if allow_ai => o.auto_inc = true, Co::PrimaryKey(_) if extra.is_some() => (o.is_pk, o.nullable) = (true, false),
                Co::Unique(_) if extra.is_some() => o.is_uk = true, Co::Check(chk) if extra.is_some() => {
                    let chks = &mut extra.as_mut().unwrap().0; chks.push(mk_check(name, cname, chks.len() + 1, &chk.expr));
                }
                Co::ForeignKey(fk) if extra.is_some() => {
                    let n = name.map(|x| ident_name(&x)); extra.as_mut().unwrap().1.push((n, vec![cname.into()], fk));
                }
                Co::Generated { generation_expr: Some(ge), generation_expr_mode,.. } if extra.is_some() => {
                    let stored = generation_expr_mode.is_some_and(|m| uc(&format!("{m:?}")).contains("STORED"));
                    o.generated = Some(GeneratedColumnDef { expr_sql: format_mysql_node(&ge), stored });
                }
                _ if extra.is_some() => {}
                other => return Err(unsup!("ALTER TABLE column option: {other}")),
            }
        }
        if o.auto_inc {
            ensure!(
                matches!(dt, Dt::TinyInt | Dt::SmallInt | Dt::Int | Dt::BigInt | Dt::UnsignedBigInt),
                sem_err!("incorrect column specifier for column '{cname}': AUTO_INCREMENT requires an integer type")
            ); ensure!(o.generated.is_none(), sem_err!("generated column '{cname}' cannot be AUTO_INCREMENT"));
        }
        Ok(o)
    }
    pub(super) fn make_col_def(col_id: u16, name: String, data_type: Dt, sdt: &AstDt, o: ParsedColOpts) -> Col {
        let declared_type = matches!(
            sdt, AstDt::Char(_) | AstDt::TinyText | AstDt::MediumText | AstDt::LongText
                | AstDt::TinyBlob | AstDt::MediumBlob | AstDt::LongBlob | AstDt::Binary(_) | AstDt::Varbinary(_)
        ).then(|| sdt.to_string()); Col {
            col_id, name, data_type, declared_type,
            nullable: o.nullable, default_expr_sql: o.def_sql, on_update_precision: o.on_upd, auto_increment: o.auto_inc,
            generated: o.generated, collation: o.collation,
        }
    }
}
pub(super) type FkSelf<'a> = (&'a str, &'a [String], &'a [Col]);
afns! {
    pub(super) async fn resolve_fk(ctx: &Ctx<'_>, tx: &Tx, s: FkSelf<'_>, f: PendingFk) -> Res<ForeignKeyDef> {
        let ((self_table, self_pks, self_cols), (opt_name, cols, fk)) = (s, f); let has_self = |n: &str| self_cols.iter().any(|c| eq_ci(&c.name, n));
        for fc in &cols { ensure!(has_self(fc), DbError::ColumnNotFound(fc.clone())); }
        let (fk_db, ref_table) = resolve_db_and_table(ctx.database, &fk.foreign_table)?;
        ensure!(eq_ci(&fk_db, ctx.database), unsup!("cross-database FOREIGN KEY is not supported"));
        ctx.priv_check(ctx.database, Some(&ref_table), P::Select)?; let is_self = eq_ci(&ref_table, self_table);
        let parent = if is_self { None } else { ctx.catalog.get_table_arc(ctx.tid(), ctx.database, &ref_table, Some(tx)).await? };
        let ref_columns: Vec<String> = if !fk.referred_columns.is_empty() {
            fk.referred_columns.iter().map(ident_name).collect()
        } else if is_self && !self_pks.is_empty() { self_pks.to_vec() } else if let Some(ref p) = parent && !p.has_implicit_rowid
        { p.primary_key.clone() } else { cols.clone() }; let (cl, rl) = (cols.len(), ref_columns.len());
        ensure!(rl == cl, sem_err!("FOREIGN KEY column count ({cl}) != referenced column count ({rl})")); for rc in &ref_columns {
            if let Some(ref p) = parent {
                ensure!(p.column_index(rc).is_some(), DbError::ColumnNotFound(format!("{}.{rc}", p.name)));
            } else if is_self { ensure!(has_self(rc), DbError::ColumnNotFound(rc.clone())); }
        }
        let act = |a| match a {
            Some(sqlparser::ast::ReferentialAction::Cascade) => ReferentialAction::Cascade,
            Some(sqlparser::ast::ReferentialAction::SetNull) => ReferentialAction::SetNull,
            Some(sqlparser::ast::ReferentialAction::NoAction) => ReferentialAction::NoAction, _ => ReferentialAction::Restrict,
        }; let name = opt_name.unwrap_or_else(|| format!("fk_{self_table}_{}", cols.join("_")));
        let (on_delete, on_update) = (act(fk.on_delete), act(fk.on_update));
        Ok(ForeignKeyDef { name, columns: cols, ref_table, ref_columns, on_delete, on_update })
    }
}
fns! {
    pub(super) fn check_idx_cols(cols: &[String], what: &str, columns: &[Col]) -> Res<()> {
        for (i, icn) in cols.iter().enumerate() {
            ensure!(columns.iter().any(|c| eq_ci(&c.name, icn)), DbError::ColumnNotFound(icn.clone()));
            ensure!(!cols[..i].iter().any(|p| eq_ci(p, icn)), sem_err!("duplicate column '{icn}' in {what}"));
        }
        Ok(())
    }
    pub(super) fn index_from_constraint(c: Tc, columns: &[Col], next_id: u32) -> Res<Idx> {
        let (name, keys, unique, inverted) = match c {
            Tc::Unique(uk) => (uk.name.or(uk.index_name), uk.columns, true, None), Tc::Index(ic) => {
                let is_inv = |s: String| { let u = uc(&s); u.contains("INVERTED") || u.contains("GIN") };
                let inv = (ic.index_type.as_ref().is_some_and(|t| is_inv(t.to_string())) || ic.index_options.iter().any(|o| is_inv(o.to_string())))
                .then(|| parse_inverted_index_options(&ic.index_options)).transpose()?; (ic.name, ic.columns, false, inv)
            }
            other => return Err(unsup!("ALTER TABLE ADD CONSTRAINT {other}")),
        }; let (kind, cols) = if let [key] = keys.as_slice() && inverted.is_none()
        {
            match &key.column.expr {
                E::Identifier(id) => (Ik::BTree, vec![ident_name(id)]), E::Nested(i) => classify_functional_or_mv_index(i)?,
                other => classify_functional_or_mv_index(other)?,
            }
        } else {
            let cols = keys.iter().map(|k| match &k.column.expr {
                    E::Identifier(id) => ident_name(id), e => e.to_string().trim_matches('`').into(),
                }).collect();
            (inverted.map_or(Ik::BTree, Ik::Inverted), cols)
        }; let label = if unique { "UNIQUE constraint" } else { "INDEX" };
        check_idx_cols(&cols, label, columns)?; let bad_mv = unique && matches!(kind, Ik::MultiValued { .. });
        ensure!(!bad_mv, unsup!("UNIQUE is not supported on multi-valued indexes")); if matches!(kind, Ik::Inverted(_)) {
            let [col] = cols.as_slice() else { return Err(unsup!("inverted index must reference a single JSON column")); };
            let cd = columns.iter().find(|c| eq_ci(&c.name, col)).unwrap();
            let err = sem_err!("inverted index requires a JSON column, got {} for '{col}'", cd.data_type); ensure!(cd.data_type == Dt::Json, err);
        }
        let pfx = if unique { "uk" } else { "idx" }; let nm = name.map_or_else(|| format!("{pfx}_{next_id}"), |n| ident_name(&n));
        Ok(mk_index(next_id, nm, cols, unique, kind))
    }
    pub(super) fn parse_auto_increment(value: &Value) -> Res<u64> {
        if let Value::Number(s, _) = value && let Ok(n) = s.parse::<u64>()
        { return Ok(n.max(1)); }
        Err(sem_err!("invalid AUTO_INCREMENT value '{value}' (must be a non-negative integer)"))
    }
}
afns! {
    pub(super) async fn execute_create_table(ctx: &Ctx<'_>, tx: &mut Tx, ct: CreateTable) -> Res<Out> {
        ensure!(ct.query.is_none() && ct.like.is_none() && ct.clone.is_none(), unsup!("CREATE TABLE ... AS SELECT / LIKE / CLONE is not supported"));
        const MAX_TABLE_COLUMNS: usize = 4_096;
        let empty_err = || DbError::SyntaxError("CREATE TABLE must define at least one column".into()); ensure!(!ct.columns.is_empty(), empty_err());
        ensure!(ct.columns.len() <= MAX_TABLE_COLUMNS, sem_err!("too many columns in table (max {MAX_TABLE_COLUMNS})"));
        let (eff_db, table_name) = ctx.res_priv(&ct.name, P::Ddl)?; let lctx = ctx.with_db(&eff_db);
        let ctx = &lctx; let (mut tbl_col, mut ai_start) = (Coll::MysqlGeneralCi, None);
        if let sqlparser::ast::CreateTableOptions::Plain(opts) = &ct.table_options {
            for opt in opts {
                let sqlparser::ast::SqlOption::KeyValue { key, value } = opt else { continue; }; match obj_uc(key).as_str() {
                    "COLLATE" | "DEFAULT COLLATE" => tbl_col = Coll::from_name(&value.to_string()), "AUTO_INCREMENT" => {
                        let E::Value(v) = value else { return Err(sem_err!("invalid AUTO_INCREMENT value '{value}'")); };
                        ai_start = Some(parse_auto_increment(&v.value)?);
                    }
                    _ => {}
                }
            }
        }
        let (mut columns, mut pk_cols, mut indexes, mut foreign_keys, mut chks) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut next_cid, mut next_iid, mut seen, mut pfks) = (1u16, 1u32, HashSet::with_capacity(ct.columns.len()), Vec::new());
        for col in ct.columns {
            let (cname, dt) = (ident_name(&col.name), sql_type_to_data_type(&col.data_type)?);
            // BUG-131: Reserve `_rowid` in CREATE TABLE.
            ensure!(!eq_ci(&cname, "_rowid"), sem_err!("column name '_rowid' is reserved"));
            ensure!(seen.insert(lc(&cname)), sem_err!("duplicate column '{cname}'")); let opts = col.options.into_iter().map(|x| (x.name, x.option));
            let dc = def_col_collation(&dt, tbl_col); let o = parse_col_opts((&cname, &dt, dc, false, true), opts, Some((&mut chks, &mut pfks)))?;
            if o.is_pk { pk_cols.push(cname.clone()); } else if o.is_uk { indexes.push(mk_index(next_iid, format!("uk_{cname}"), vec![cname.clone()], true, Ik::BTree)); next_iid += 1; }
            columns.push(make_col_def(next_cid, cname, dt, &col.data_type, o));
            next_cid = next_cid.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?;
        }
        generated_col_eval_order(&columns)?; for c in ct.constraints {
            match c {
                Tc::PrimaryKey(pk) => {
                    pk_cols = pk.columns.iter().map(|c| c.column.expr.to_string().trim_matches('`').into()).collect();
                    check_idx_cols(&pk_cols, "PRIMARY KEY", &columns)?;
                    pk_cols.iter().for_each(|p| { columns.iter_mut().find(|c| eq_ci(&c.name, p)).unwrap().nullable = false });
                }
                idx @ (Tc::Unique(_) | Tc::Index(_)) => { indexes.push(index_from_constraint(idx, &columns, next_iid)?); next_iid += 1; }
                Tc::ForeignKey(fk) => {
                    let nm = fk.name.clone().map(|n| ident_name(&n)); pfks.push((nm, fk.columns.iter().map(ident_name).collect(), fk));
                }
                Tc::Check(chk) => chks.push(mk_check(chk.name, &table_name, chks.len() + 1, &chk.expr)), _ => {}
            }
        }
        for pfk in pfks { foreign_keys.push(resolve_fk(ctx, tx, (&table_name, &pk_cols, &columns), pfk).await?); }
        columns.iter().try_for_each(validate_enum_definition)?; let has_implicit_rowid = pk_cols.is_empty(); if has_implicit_rowid {
            let o = ParsedColOpts { collation: Coll::Utf8mb4Bin, auto_inc: true, ..Default::default() };
            columns.push(make_col_def(next_cid, "_rowid".into(), Dt::BigInt, &AstDt::BigInt(None), o));
            next_cid = next_cid.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?; pk_cols.push("_rowid".into());
        }
        ensure!(
            columns.iter().filter(|c| c.auto_increment).count() <= 1,
            sem_err!("incorrect table definition; there can be only one auto column and it must be defined as a key")
        ); let db = ctx.catalog.get_database(ctx.tid(), ctx.database, Some(tx)).await?;
        let db_id = db.ok_or_else(|| DbError::DatabaseNotFound(ctx.database.into()))?.db_id;
        let lock_keys: BTreeSet<Bytes> = std::iter::once(&table_name).chain(foreign_keys.iter().map(|fk| &fk.ref_table))
            .map(|n| encode_table_key(ctx.tid(), db_id, &lc(n))).collect();
        for lk in lock_keys { tx.acquire_lock(ctx.lock_mgr, lk, Lm::Exclusive).await?; }
        let mut self_ref = ctx.list_tables_ddl(ctx.database, tx).await?.iter()
            .any(|ex| { ex.foreign_keys.iter().any(|f| fk_refs_table_col(f, &table_name, None)) });
        for fk in &foreign_keys {
            if eq_ci(&fk.ref_table, &table_name) {
                self_ref = true;
            } else if let Some(mut p) = ctx.table_for_upd(ctx.database, &fk.ref_table, tx).await? {
                p.has_inbound_fks = true; ctx.save_schema(&p, tx).await?;
            }
        }
        let schema = Schema {
            default_collation: tbl_col, table_id: 0, db_id: 0, name: table_name, columns, primary_key: pk_cols, has_implicit_rowid, indexes,
            foreign_keys, check_constraints: chks, has_inbound_fks: self_ref, has_triggers: false,
            next_col_id: next_cid, next_index_id: next_iid, blob_inline_threshold_bytes: ctx.blob_inline_threshold, partition: None,
            schema_version: 0, partition_group: None,
        }; ctx.catalog.create_table_with_auto_increment(ctx.tid(), ctx.database, schema, ct.if_not_exists, ai_start, tx, ctx.lock_mgr).await?;
        Ok(Out::empty_ok(tx.read_ts))
    }
    pub(super) async fn execute_create_index(ctx: &Ctx<'_>, tx: &mut Tx, ci: CreateIndex) -> Res<Out> {
        let (eff_db, tname) = ctx.res_priv(&ci.table_name, P::Ddl)?; let lctx = ctx.with_db(&eff_db);
        let ctx = &lctx; let mut schema = ctx.need_tbl_upd(ctx.database, &tname, tx).await?;
        ctx.no_concurrent_writes(tx, schema.table_id, &schema.name).await?; let idx_name = ci.name
            .as_ref().map_or_else(|| format!("idx_{}", schema.next_index_id), object_name_last);
        if schema.indexes.iter().any(|i| eq_ci(&i.name, &idx_name)) {
            ret_if!(ci.if_not_exists => Ok(Out::empty_ok(tx.read_ts))); return Err(DbError::IndexExists(idx_name));
        }
        let idx = build_index_def(&schema, &ci, ctx.inverted_index_hint, Is::Ready)?; schema.next_index_id += 1;
        schema.indexes.push(idx.clone()); let sp = tx.savepoint();
        let res = async { ctx.save_schema(&schema, tx).await?; backfill_index(ctx, tx, &schema, &idx).await }.await;
        finish_sp(tx, sp, res)?; Ok(Out::empty_ok(tx.read_ts))
    }
}
pub(crate) fn classify_functional_or_mv_index(expr: &Expr) -> DbResult<(IndexKind, Vec<String>)> {
    if let E::Cast { expr: inner, data_type,.. } = expr && uc(&data_type.to_string()).ends_with(" ARRAY")
    {
        let dt = uc(&data_type.to_string()); let elem_type = match data_type {
            AstDt::Array(
                sqlparser::ast::ArrayElemTypeDef::AngleBracket(t)
                | sqlparser::ast::ArrayElemTypeDef::SquareBracket(t, _)
                | sqlparser::ast::ArrayElemTypeDef::Parenthesis(t),
            ) => sql_type_to_data_type(t)?, _ if dt.contains("SIGNED") || dt.contains("INT") => Dt::BigInt,
            _ if dt.contains("DOUBLE") || dt.contains("FLOAT") => Dt::Double, _ => Dt::Varchar(None),
        }; return Ok((Ik::MultiValued { expr_sql: format_mysql_node(inner), elem_type }, Vec::new()));
    }
    Ok((Ik::Functional { expr_sql: format_mysql_node(expr) }, Vec::new()))
}
pub(crate) fn truncate_target(tr: &sqlparser::ast::Truncate) -> DbResult<&ObjectName> {
    let ok = tr.table_names.len() == 1 && tr.partitions.is_none() && !tr.if_exists && tr.identity.is_none()
        && tr.cascade.is_none() && tr.on_cluster.is_none() && !tr.table_names[0].only && !tr.table_names[0].has_asterisk;
    ensure!(ok, unsup!("TRUNCATE options: {tr}")); Ok(&tr.table_names[0].name)
}
pub(super) type DropArgs = (ObjectType, bool, Vec<ObjectName>, Option<ObjectName>);
afns! {
    pub(super) async fn execute_drop(ctx: &Ctx<'_>, tx: &mut Tx, d: DropArgs) -> Res<Out> {
        let (ot, ie, names, table) = d; let (tid, lm) = (ctx.tid(), ctx.lock_mgr); match ot {
            ObjectType::Database | ObjectType::Schema => {
                for n in names {
                    let dbn = object_name_last(&n); ctx.priv_check(&dbn, None, P::Ddl)?;
                    if let Some(pt) = ctx.list_tables_ddl(&dbn, tx).await?.into_iter().find(|t| t.partition.is_some()) {
                        return Err(unsup!("database '{dbn}' contains partitioned table '{}' and cannot be dropped locally", pt.name));
                    }
                    let tids = ctx.catalog.drop_database_returning_table_ids(tid, &dbn, ie, tx, lm).await?;
                    for t in tids { ctx.drop_tbl_storage(tx, t, t).await?; }
                }
            }
            ObjectType::Table => {
                for n in names {
                    let (db, tn) = ctx.res_priv(&n, P::Ddl)?; check_not_internal_gidx(&tn)?;
                    if ctx.table_for_upd(&db, &tn, tx).await?.is_some() { ctx.check_refs(&db, &tn, None, tx, "drop").await?; }
                    if let Some(s) = ctx.catalog.drop_table(tid, &db, &tn, ie, tx, lm).await? {
                        let phys = s.partition.as_ref().map_or(s.table_id, |p| p.physical_id(s.table_id));
                        ctx.drop_tbl_storage(tx, phys, s.table_id).await?;
                    }
                }
            }
            ObjectType::View => {
                for n in names { let (db, vn) = ctx.res_priv(&n, P::Ddl)?; ctx.catalog.drop_view(tid, &db, &vn, ie, tx, lm).await?; }
            }
            ObjectType::Index => {
                // BUG-130: Honor `ON [db.]table` when present.
                let tgt = table.as_ref().map(|t| ctx.res_priv(t, P::Ddl)).transpose()?;
                if let Some((_, ref tn)) = tgt { check_not_internal_gidx(tn)?; }
                for n in names {
                    let (db, t_opt, inm) = if let Some((ref tdb, ref tn)) = tgt {
                        let (idb, inm) = resolve_db_and_table(tdb, &n)?;
                        let m = format!("conflicting database qualifiers '{idb}' and '{tdb}' in DROP INDEX");
                        ensure!(eq_ci(&idb, tdb), DbError::SemanticError(m)); (tdb.clone(), Some(tn.clone()), inm)
                    } else {
                        let (edb, inm) = resolve_db_and_table(ctx.database, &n)?; let tn = ctx.find_idx_table(&edb, &inm, tx).await?;
                        if let Some(ref t) = tn { ctx.priv_check(&edb, Some(t), P::Ddl)?; }
                        (edb, tn, inm)
                    }; let Some(tn) = t_opt else { ensure!(ie, DbError::IndexNotFound(inm)); continue; };
                    let Some(mut s) = ctx.table_for_upd(&db, &tn, tx).await? else { ensure!(ie, DbError::TableNotFound(tn)); continue; };
                    let Some(pos) = s.indexes.iter().position(|i| eq_ci(&i.name, &inm)) else { ensure!(ie, DbError::IndexNotFound(inm)); continue; };
                    let rem = s.indexes.remove(pos); ctx.drop_idx_data(tx, s.table_id, rem.index_id, &rem.kind).await?;
                    ctx.save_schema(&s, tx).await?;
                }
            }
            other => return Err(unsup!("DROP {other:?}")),
        }
        Ok(Out::empty_ok(tx.read_ts))
    }
}
fns! {
    pub(super) fn expr_sql_refs_col(sql_e: &str, col_name: &str) -> bool {
        parse_single_expr(sql_e).ok().is_some_and(|pe| {
            visit_expressions(&*pe, |e| match e {
                E::Identifier(id) if eq_ci(&id.value, col_name) => Cf::Break(()), E::CompoundIdentifier(ids)
                    if ids.last().is_some_and(|id| eq_ci(&id.value, col_name)) => { Cf::Break(()) }
                _ => Cf::Continue(()),
            }).is_break()
        })
    }
    pub(super) fn check_col_expr_refs(s: &Schema, col: &str, skip: &str, action: &str, expr_idx: bool) -> Res<()> {
        let err = |w: &str, nm: &str| sem_err!("cannot {action} column '{col}': referenced by {w} '{nm}'");
        if let Some(ck) = s.check_constraints.iter().find(|c| expr_sql_refs_col(&c.expr_sql, col))
        { return Err(err("CHECK constraint", &ck.name)); }
        if let Some(gc) = s.columns.iter().find(|c| {
            !eq_ci(&c.name, skip) && c.generated.as_ref().is_some_and(|g| expr_sql_refs_col(&g.expr_sql, col))
        }) { return Err(err("generated column", &gc.name)); }
        if expr_idx && let Some(idx) = s.indexes.iter().find(|i| expr_idx_refs_col(i, col)) { return Err(err("expression index", &idx.name)); }
        Ok(())
    }
    pub(super) fn check_col_rename_target(s: &Schema, old: &str, new: &str, verb: &str) -> Res<usize> {
        let imp = s.has_implicit_rowid && eq_ci(old, "_rowid"); ensure!(!imp, sem_err!("cannot {verb} implicit '_rowid' column"));
        let pos = s.column_index(old).ok_or_else(|| DbError::ColumnNotFound(old.into()))?;
        let dup = !eq_ci(old, new) && (eq_ci(new, "_rowid") || s.column_index(new).is_some());
        ensure!(!dup, sem_err!("invalid or duplicate column '{new}'")); Ok(pos)
    }
}
afns! {
    pub(super) async fn rename_col_refs(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, o: &str, n: &str) -> Res<()> {
        check_col_expr_refs(s, o, n, "rename", true)?; let ren = |v: &mut [String]| -> bool {
            let mut hit = false; for c in v.iter_mut().filter(|c| eq_ci(c, o)) { (*c, hit) = (n.into(), true); }
            hit
        }; ren(&mut s.primary_key); s.indexes.iter_mut().for_each(|idx| { ren(&mut idx.columns); }); let tbl_name = s.name.clone();
        for fk in &mut s.foreign_keys { ren(&mut fk.columns); if eq_ci(&fk.ref_table, &tbl_name) { ren(&mut fk.ref_columns); } }
        let mut ckeys: Vec<Bytes> = ctx.scan_latest(tx, &encode_table_db_prefix(ctx.tid(), s.db_id)).await?.into_iter().filter_map(|(ck, cv)| {
                let cs: Schema = dec_json(&cv).ok()?; let refs = cs.foreign_keys.iter().any(|fk| fk_refs_table_col(fk, &tbl_name, Some(o)));
                (cs.table_id != s.table_id && refs).then_some(ck)
            }).collect();
        ckeys.sort(); for ck in ckeys {
            if let Some(cv) = ctx.lock_get(tx, ck.clone(), Lm::Exclusive).await? {
                let (mut cs, mut changed) = (dec_json::<Schema>(&cv)?, false);
                for fk in cs.foreign_keys.iter_mut().filter(|f| eq_ci(&f.ref_table, &tbl_name))
                { changed |= ren(&mut fk.ref_columns); }
                if changed { ctx.put(tx, ck, enc_json(&cs)?).await?; }
            }
        }
        Ok(())
    }
}
pub(super) type CellRef<'a> = (&'a [u8], u16, Option<&'a StoredCell>, &'a D);
afns! {
    pub(super) async fn write_blob(ctx: &Ctx<'_>, tx: &mut Tx, s: &Schema, c: CellRef<'_>) -> Res<StoredCell> {
        let (epk, col_id, old_cell, datum) = c;
        if let Some(StoredCell::BlobRef(old_br)) = old_cell { ctx.del(tx, encode_blob_key(ctx.tid(), s.table_id, epk, old_br.col_id)).await?; }
        Ok(match datum {
            D::Jsonb(jb) if jb.len() > s.blob_inline_threshold_bytes => {
                let nr = BlobRef { col_id, byte_len: jb.len() as u32, fingerprint: jb.fingerprint() };
                let bk = encode_blob_key(ctx.tid(), s.table_id, epk, col_id); ctx.put(tx, bk, jb.as_bytes().clone()).await?; StoredCell::BlobRef(nr)
            }
            d => StoredCell::Inline(d.clone()),
        })
    }
}
items! { type ModColSpec<'a> = (&'a str, &'a str, &'a AstDt, Option<Vec<Co>>, Option<MySQLColumnPosition>); }
afns! {
    pub(super) async fn modify_col(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, sp: ModColSpec<'_>) -> Res<()> {
        let (old_name, new_name, declared_dt, options, position) = sp;
        let (new_dt, pfx) = (sql_type_to_data_type(declared_dt)?, ctx.row_pfx(s.table_id));
        let pos = check_col_rename_target(s, old_name, new_name, "modify")?;
        ensure!(s.columns[pos].generated.is_none(), unsup!("cannot MODIFY/CHANGE generated column '{old_name}'"));
        let (renaming, is_pk) = (!eq_ci(old_name, new_name), is_pk_col(s, old_name));
        let (old_coll, old_null, old_ai, cid) = { let c = &s.columns[pos]; (c.collation, c.nullable, c.auto_increment, c.col_id) };
        let mut o = match options {
            Some(raw) => parse_col_opts((new_name, &new_dt, old_coll, is_pk, true), raw.into_iter().map(|x| (None, x)), None)?, None => {
                let c = &s.columns[pos]; ParsedColOpts {
                    nullable: old_null && !is_pk, def_sql: c.default_expr_sql.clone(), on_upd: c.on_update_precision, auto_inc: old_ai,
                    collation: old_coll,..Default::default()
                }
            }
        }; if !o.explicit_coll {
            let base = matches!(s.columns[pos].data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)).then_some(old_coll).unwrap_or(s.default_collation);
            o.collation = def_col_collation(&new_dt, base);
        }
        let (nullable, auto_inc, collation) = (o.nullable, o.auto_inc, o.collation); if auto_inc {
            ensure!(s.columns[pos].generated.is_none(), sem_err!("generated column '{old_name}' cannot be AUTO_INCREMENT")); ensure!(
                !s.columns.iter().enumerate().any(|(i, c)| i != pos && c.auto_increment),
                sem_err!("incorrect table definition; there can be only one auto column and it must be defined as a key")
            );
        }
        let tc_changed = s.columns[pos].data_type != new_dt || old_coll != collation; let pk_chg = is_pk && tc_changed;
        ensure!(!pk_chg, sem_err!("cannot change data type or collation of PRIMARY KEY column '{old_name}'"));
        // BUG-38b: Reject changing a JSON column to non-JSON while an inverted index references it.
        let inv_hit = new_dt != Dt::Json && s.indexes.iter().any(|i| matches!(i.kind, Ik::Inverted(_)) && index_refs_col(i, old_name));
        let im = format!("cannot change column '{old_name}' from JSON to {new_dt} while referenced by an inverted index");
        ensure!(!inv_hit, DbError::SemanticError(im)); if tc_changed && let Some(gp) = s.primary_key.iter().find(|pkn| {
                s.column_index(pkn).and_then(|i| s.columns[i].generated.as_ref()).is_some_and(|g| expr_sql_refs_col(&g.expr_sql, old_name))
            })
        { return Err(unsup!("cannot change column '{old_name}' referenced by generated PRIMARY KEY '{gp}'")); }
        if renaming { rename_col_refs(ctx, tx, s, old_name, new_name).await?; }
        s.columns[pos] = make_col_def(cid, new_name.into(), new_dt, declared_dt, o); validate_enum_definition(&s.columns[pos])?;
        let (mut max_ai, mut scanned_ai) = (0u64, false); if tc_changed || (old_null && !nullable) {
            ctx.check_storage_quota(0)?; scanned_ai = true;
            let (has_gen, has_fk) = (s.has_generated_columns(), !s.foreign_keys.is_empty() || s.has_inbound_fks);
            let gen_s = s.columns.iter().enumerate().filter_map(|(i, c)| c.generated.as_ref().is_some_and(|g| g.stored).then_some(i));
            let ridxs: Vec<usize> = std::iter::once(pos).chain(gen_s).collect(); let mut fk_rows = Vec::new();
            let (mut cur, end, vis, mut wb) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn(), 0u64);
            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                for (rk, rv) in pg {
                    let epk = &rk[pfx.len()..]; let mut row = ctx.dec_row(Some(tx), s, epk, &rv).await?;
                    let old_row = (tc_changed && has_fk).then(|| row.clone()); let val = cast_column(&row[pos], &s.columns[pos])?;
                    ensure!(nullable || !val.is_null(), DbError::NotNullViolation(new_name.into()));
                    if auto_inc && !old_ai && let Some(v) = val.as_decimal().and_then(|d| d.to_u64())
                    { max_ai = max_ai.max(v); }
                    row[pos] = val; if has_gen {
                        populate_generated_columns(s, &mut row)?; ensure!(
                            encode_table_pk_suffix(s, &row).as_ref() == epk,
                            unsup!("cannot modify column '{old_name}' in a way that changes a generated PRIMARY KEY value")
                        );
                    }
                    check_table_constraints(s, &row)?; let mut cells = decoded_cells(&rv, s.columns.len())?; for &ci in &ridxs {
                        let cell = write_blob(ctx, tx, s, (epk, s.columns[ci].col_id, Some(&cells[ci]), &row[ci])).await?;
                        if let StoredCell::BlobRef(r) = &cell { wb = wb.saturating_add(r.byte_len as u64); } cells[ci] = cell;
                    }
                    let enc = try_encode_row_cells(&cells)?; ctx.add_quota(&mut wb, enc.len() as u64)?; ctx.put(tx, rk, enc).await?;
                    if let Some(o) = old_row { ctx.charge_row(&row)?; fk_rows.push((o, row)); }
                }
            }
            if tc_changed {
                let idxs: Vec<_> = s.indexes.iter().filter(|i| index_refs_col(i, new_name) || has_gen).cloned().collect();
                for idx in idxs { ctx.drop_idx_data(tx, s.table_id, idx.index_id, &idx.kind).await?; backfill_index(ctx, tx, s, &idx).await?; }
                if has_fk { ctx.save_schema(s, tx).await?; }
                if old_coll != collation && s.has_inbound_fks {
                    for child in ctx.list_tables_ddl(ctx.database, tx).await? {
                        cont_if!(!child.foreign_keys.iter().any(|fk| fk_refs_table_col(fk, &s.name, Some(new_name))));
                        let Some(lc) = ctx.table_for_dml(ctx.database, &child.name, tx).await? else { continue; };
                        let cpfx = ctx.row_pfx(lc.table_id); let (mut cur, cend, vis) = (cpfx.clone(), pend(&cpfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &cend, vis).await? {
                            for (crk, crv) in pg {
                                let crow = ctx.dec_row(Some(tx), &lc, &crk[cpfx.len()..], &crv).await?;
                                validate_child_foreign_keys(ctx, tx, &lc, &crow).await?;
                            }
                        }
                    }
                }
                if !fk_rows.is_empty() {
                    let trans: Vec<_> = fk_rows.iter().map(|(o, n)| (o, n)).collect();
                    enforce_parent_foreign_keys_batch(ctx, tx, s, &trans, 0).await?;
                    for (_, nrow) in &fk_rows { validate_child_foreign_keys(ctx, tx, s, nrow).await?; }
                }
            }
        }
        if auto_inc && !old_ai {
            let max_v = match scanned_ai { true => max_ai, false => max_auto_inc(ctx, tx, s, pos).await? };
            if max_v > 0 { alloc_auto_inc(ctx, tx, s.table_id, Some(max_v)).await?; }
        }
        reposition_col(ctx, tx, s, new_name, position).await
    }
    pub(super) async fn max_auto_inc(ctx: &Ctx<'_>, tx: &Tx, s: &Schema, ci: usize) -> Res<u64> {
        let (pfx, ts, mut mask) = (ctx.row_pfx(s.table_id), ctx.engine.visible_lsn(), vec![false; s.columns.len()]); mask[ci] = true;
        let one_pk = !s.has_implicit_rowid && s.primary_key.len() == 1 && eq_ci(&s.primary_key[0], &s.columns[ci].name);
        let (mut max_v, end) = (0u64, pend(&pfx)); if one_pk {
            for (rk, rv) in ctx.scan_ord(Some(tx), (&pfx, &end), ts, (Some(1), true)).await? {
                let row = decode_row_with_mask(ctx, Some(tx), s, &rk[pfx.len()..], &rv, &mask, true).await?;
                max_v = max_v.max(row[ci].as_decimal().and_then(|d| d.to_u64()).unwrap_or(0));
            }
        } else {
            let mut cur = pfx.clone(); while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, ts).await? {
                for (rk, rv) in pg {
                    let row = decode_row_with_mask(ctx, Some(tx), s, &rk[pfx.len()..], &rv, &mask, true).await?;
                    max_v = max_v.max(row[ci].as_decimal().and_then(|d| d.to_u64()).unwrap_or(0));
                }
            }
        }
        Ok(max_v)
    }
    pub(super) async fn reposition_col(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, name: &str, pos: Option<MySQLColumnPosition>) -> Res<()> {
        let Some(pos) = pos else { return Ok(()) }; let from = s.column_index(name).ok_or_else(|| DbError::ColumnNotFound(name.into()))?;
        let to = match pos {
            MySQLColumnPosition::First => 0, MySQLColumnPosition::After(id) => {
                let a = s.column_index(&id.value).filter(|&i| i != from); let a = a.ok_or_else(|| DbError::ColumnNotFound(id.value.clone()))?;
                if a < from { a + 1 } else { a }
            }
        }; ret_if!(to == from => Ok(())); ctx.check_storage_quota(0)?; let pfx = ctx.row_pfx(s.table_id);
        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
            for (key, raw) in pg {
                let mut cells = decoded_cells(&raw, s.columns.len())?; let moved = cells.remove(from);
                cells.insert(to, moved); ctx.put(tx, key, try_encode_row_cells(&cells)?).await?;
            }
        }
        let moved = s.columns.remove(from); s.columns.insert(to, moved); Ok(())
    }
    pub(super) async fn execute_alter_table(ctx: &Ctx<'_>, tx: &mut Tx, tbl: &str, ops: Vec<Ato>) -> Res<Out> {
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?; let mut schema = ctx.need_tbl_upd(ctx.database, tbl, tx).await?;
        ctx.no_concurrent_writes(tx, schema.table_id, &schema.name).await?;
        let (pfx, mut renamed_to, mut changed) = (ctx.row_pfx(schema.table_id), None, false); for op in ops {
            changed |= !matches!(op, Ato::AutoIncrement { .. }); match op {
                Ato::AddColumn { column_def, column_position,.. } => {
                    const MAX_TABLE_COLUMNS: usize = 4_096;
                    let cname = ident_name(&column_def.name); let ok = !eq_ci(&cname, "_rowid") && schema.column_index(&cname).is_none();
                    ensure!(ok, sem_err!("invalid or duplicate column '{cname}'")); ensure!(
                        schema.columns.len() < MAX_TABLE_COLUMNS, sem_err!("too many columns in table '{}' (max {MAX_TABLE_COLUMNS})", schema.name)
                    ); let next_cid = schema.next_col_id.checked_add(1).ok_or_else(|| {
                        sem_err!("too many columns in table '{}' (column ID limit exceeded)", schema.name)
                    })?; let dt = sql_type_to_data_type(&column_def.data_type)?;
                    let opts = column_def.options.into_iter().map(|x| (x.name, x.option)); let dc = def_col_collation(&dt, schema.default_collation);
                    let o = parse_col_opts((&cname, &dt, dc, false, false), opts, None)?;
                    let col = make_col_def(schema.next_col_id, cname.clone(), dt, &column_def.data_type, o); validate_enum_definition(&col)?;
                    let (def_val, end, vis) = (default_column_value(&col)?, pend(&pfx), ctx.engine.visible_lsn());
                    if !col.nullable && def_val.is_null() {
                        let any = !tx.scan_at_limit(ctx.scoped, &pfx, &end, vis, 1).await?.is_empty();
                        ensure!(!any, DbError::NotNullViolation(cname));
                    } else if !def_val.is_null() {
                        ctx.check_storage_quota(0)?; let (pre_len, mut cur, mut wb) = (schema.columns.len(), pfx.clone(), 0u64);
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let mut cells = decoded_cells(&rv, pre_len)?;
                                let cell = write_blob(ctx, tx, &schema, (&rk[pfx.len()..], col.col_id, None, &def_val)).await?;
                                if let StoredCell::BlobRef(r) = &cell { wb = wb.saturating_add(r.byte_len as u64); } cells.push(cell);
                                let enc = try_encode_row_cells(&cells)?; ctx.add_quota(&mut wb, enc.len() as u64)?; ctx.put(tx, rk, enc).await?;
                            }
                        }
                    }
                    schema.columns.push(col); schema.next_col_id = next_cid; reposition_col(ctx, tx, &mut schema, &cname, column_position).await?;
                }
                Ato::ModifyColumn { col_name, data_type, options, column_position } => {
                    let cn = ident_name(&col_name); modify_col(ctx, tx, &mut schema, (&cn, &cn, &data_type, Some(options), column_position)).await?;
                }
                Ato::ChangeColumn { old_name, new_name, data_type, options, column_position } => {
                    let (on, nn) = (ident_name(&old_name), ident_name(&new_name));
                    modify_col(ctx, tx, &mut schema, (&on, &nn, &data_type, Some(options), column_position)).await?;
                }
                Ato::RenameColumn { old_column_name, new_column_name } => {
                    let (on, nn) = (ident_name(&old_column_name), ident_name(&new_column_name));
                    let pos = check_col_rename_target(&schema, &on, &nn, "rename")?; rename_col_refs(ctx, tx, &mut schema, &on, &nn).await?;
                    schema.columns[pos].name = nn;
                }
                Ato::AlterColumn { column_name, op } => {
                    let cname = ident_name(&column_name);
                    ensure!(!(schema.has_implicit_rowid && eq_ci(&cname, "_rowid")), sem_err!("cannot alter implicit '_rowid' column"));
                    let pos = schema.column_index(&cname).ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?; match op {
                        Aco::SetDefault { value } => {
                            ensure!(schema.columns[pos].generated.is_none(), sem_err!("cannot set DEFAULT on generated column '{cname}'"));
                            schema.columns[pos].default_expr_sql = Some(format_mysql_node(&value));
                        }
                        Aco::DropDefault => {
                            ensure!(schema.columns[pos].generated.is_none(), sem_err!("cannot drop DEFAULT on generated column '{cname}'"));
                            schema.columns[pos].default_expr_sql = None;
                        }
                        Aco::DropNotNull => {
                            ensure!(!is_pk_col(&schema, &cname), sem_err!("PRIMARY KEY column '{cname}' cannot be nullable"));
                            schema.columns[pos].nullable = true;
                        }
                        Aco::SetNotNull => {
                            let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                                for (rk, rv) in pg {
                                    let r = ctx.dec_row(Some(tx), &schema, &rk[pfx.len()..], &rv).await?;
                                    ensure!(!r[pos].is_null(), DbError::NotNullViolation(cname));
                                }
                            }
                            schema.columns[pos].nullable = false;
                        }
                        Aco::SetDataType { data_type, .. } => { modify_col(ctx, tx, &mut schema, (&cname, &cname, &data_type, None, None)).await?; }
                        other => return Err(unsup!("ALTER COLUMN {other}")),
                    }
                    validate_enum_definition(&schema.columns[pos])?;
                }
                Ato::RenameTable { table_name: target } => {
                    let (new_db, new_t) = match target {
                        RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => resolve_db_and_table(ctx.database, &n)?,
                    }; ensure!(eq_ci(&new_db, ctx.database), unsup!("cross-database RENAME TABLE is not supported"));
                    check_not_internal_gidx(&new_t)?; ctx.priv_check(ctx.database, Some(&new_t), P::Ddl)?; renamed_to = Some(new_t);
                }
                Ato::DropColumn { column_names, if_exists,.. } => {
                    for cn in column_names {
                        let cname = ident_name(&cn);
                        let Some(pos) = schema.column_index(&cname) else { ensure!(if_exists, DbError::ColumnNotFound(cname)); continue; };
                        ensure!(!is_pk_col(&schema, &cname), sem_err!("cannot drop PRIMARY KEY column '{cname}'")); ensure!(
                            schema.visible_columns().len() > 1,
                            sem_err!("cannot drop the only remaining column '{cname}' from table '{}'", schema.name)
                        ); let fk_hit = schema.foreign_keys.iter().any(|f| f.columns.iter().any(|c| eq_ci(c, &cname)));
                        ensure!(!fk_hit, sem_err!("cannot drop foreign key column '{cname}': drop constraint first"));
                        ctx.check_refs(ctx.database, &schema.name, Some(&cname), tx, "drop").await?;
                        check_col_expr_refs(&schema, &cname, &cname, "drop", false)?; let (drop_idxs, keep): (Vec<_>, _) = schema.indexes
                            .drain(..).partition(|i| index_refs_col(i, &cname));
                        schema.indexes = keep; for i in drop_idxs { ctx.drop_idx_data(tx, schema.table_id, i.index_id, &i.kind).await?; }
                        let rem_col = schema.columns.remove(pos); let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let mut cells = decode_row_cells_bytes(&rv)?; if pos < cells.len() {
                                    if let StoredCell::BlobRef(_) = cells.remove(pos) {
                                        let bk = encode_blob_key(ctx.tid(), schema.table_id, &rk[pfx.len()..], rem_col.col_id);
                                        ctx.del(tx, bk).await?;
                                    }
                                    ctx.put(tx, rk, try_encode_row_cells(&cells)?).await?;
                                }
                            }
                        }
                    }
                }
                Ato::DropIndex { name } => {
                    let name = ident_name(&name); let pos = schema.indexes.iter().position(|i| eq_ci(&i.name, &name));
                    let idx = schema.indexes.remove(pos.ok_or(DbError::IndexNotFound(name))?);
                    ctx.drop_idx_data(tx, schema.table_id, idx.index_id, &idx.kind).await?;
                }
                Ato::AddConstraint { constraint, .. } => match constraint {
                    index @ (Tc::Index(_) | Tc::Unique(_)) => {
                        let idx = index_from_constraint(index, &schema.columns, schema.next_index_id)?; let dup = eq_ci(&idx.name, "PRIMARY")
                            || schema.indexes.iter().any(|i| eq_ci(&i.name, &idx.name));
                        ensure!(!dup, DbError::IndexExists(idx.name)); backfill_index(ctx, tx, &schema, &idx).await?;
                        schema.next_index_id += 1; schema.indexes.push(idx);
                    }
                    Tc::Check(chk) => {
                        let n = schema.check_constraints.len() + 1; schema.check_constraints.push(mk_check(chk.name, &schema.name, n, &chk.expr));
                        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let r = ctx.dec_row(Some(tx), &schema, &rk[pfx.len()..], &rv).await?; check_table_constraints(&schema, &r)?;
                            }
                        }
                    }
                    Tc::ForeignKey(fk) => {
                        let cols: Vec<_> = fk.columns.iter().map(ident_name).collect(); let opt = fk.name.clone().map(|n| ident_name(&n));
                        let sf = (&*schema.name, schema.primary_key.as_slice(), schema.columns.as_slice());
                        let new_fk = resolve_fk(ctx, tx, sf, (opt, cols, fk)).await?;
                        let parent_s = if eq_ci(&new_fk.ref_table, &schema.name) { schema.has_inbound_fks = true; None } else {
                            let mut p = ctx.table_for_upd(ctx.database, &new_fk.ref_table, tx).await?.ok_or_else(|| {
                                    let m = format!("{}: referenced table '{}' not found", new_fk.name, new_fk.ref_table);
                                    DbError::ForeignKeyViolation(m)
                                })?;
                            ctx.no_concurrent_writes(tx, p.table_id, &p.name).await?; p.has_inbound_fks = true;
                            ctx.save_schema(&p, tx).await?; Some(p)
                        }; let ps = parent_s.as_ref().unwrap_or(&schema);
                        validate_fk_for_existing_rows_batched(ctx, tx, &schema, ps, &new_fk).await?; schema.foreign_keys.push(new_fk);
                    }
                    other => return Err(unsup!("ALTER TABLE ADD CONSTRAINT {other}")),
                }, Ato::DropConstraint { name, if_exists,.. } => {
                    let (cname, b_fk, b_ck) = (ident_name(&name), schema.foreign_keys.len(), schema.check_constraints.len());
                    schema.foreign_keys.retain(|f| !eq_ci(&f.name, &cname)); schema.check_constraints.retain(|c| !eq_ci(&c.name, &cname));
                    let miss = schema.foreign_keys.len() == b_fk && schema.check_constraints.len() == b_ck;
                    ensure!(!(miss && !if_exists), sem_err!("constraint '{cname}' not found"));
                }
                Ato::AutoIncrement { value, .. } => {
                    let next_v = parse_auto_increment(&value.value)?; let ai_col = schema.visible_columns()
                        .into_iter().find_map(|(i, c)| c.auto_increment.then_some(i))
                        .or_else(|| schema.columns.iter().position(|c| c.auto_increment));
                    if let Some(ci) = ai_col {
                        let floor = next_v.max(max_auto_inc(ctx, tx, &schema, ci).await?.saturating_add(1)).max(1);
                        let tid = schema.table_id; if ctx.catalog.advance_reset_sequence(tx, ctx.lock_mgr, tid, Some(floor - 1)).await?.is_none()
                        { ctx.catalog.raise_auto_increment(ctx.tid(), tid, floor).await?; }
                    }
                }
                other => return Err(unsup!("ALTER TABLE {other}")),
            }
        }
        if changed {
            ctx.save_schema(&schema, tx).await?;
            if let Some(new_t) = renamed_to { ctx.catalog.rename_table(ctx.tid(), ctx.database, &schema.name, &new_t, tx, ctx.lock_mgr).await?; }
            let (db_id, tid) = (schema.db_id, schema.table_id); ctx.catalog.delete_table_stats_in_tx(ctx.tid(), db_id, tid, tx, ctx.lock_mgr).await?;
        }
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
}
fns! {
    pub(super) fn default_column_value(col: &Col) -> Res<D> {
        if let Some(sql) = &col.default_expr_sql { return cast_column(&eval_expr(&*parse_single_expr(sql)?, &[], &Scope::default())?, col); }
        if !col.nullable && let Dt::Enum(members) = &col.data_type
        { return Ok(D::Enum(1, members[0].clone())); }
        Ok(D::Null)
    }
    pub(super) fn validate_enum_definition(col: &Col) -> Res<()> {
        let Dt::Enum(members) = &col.data_type else { return Ok(()); }; let mut seen = HashSet::new(); for label in members {
            let key = normalize_datum_for_collation(&D::String(label.clone()), col.collation);
            ensure!(seen.insert(key), sem_err!("duplicate ENUM member '{label}'"));
        }
        let v = default_column_value(col)?; let bad = matches!(v, D::Enum(0, _)) || (!col.nullable && v.is_null());
        ensure!(!bad, sem_err!("invalid default for '{}'", col.name)); Ok(())
    }
}
