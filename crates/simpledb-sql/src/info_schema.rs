use simpledb_catalog::{IndexKind, IndexState, TableSchema, TableStats};
use simpledb_common::{Collation, ColumnMeta, DataType, Datum, DbError, DbResult, Lsn, Row};
use simpledb_txn::Transaction;
use sqlparser::ast::ShowStatementFilter;
use crate::executor::{ExecCtx, ExecutionOutput};
use crate::expr::{RowScope, sql_like_match};

#[inline] fn dstr(v: impl Into<String>) -> Datum { Datum::String(v.into()) }
#[inline] fn vc(n: &'static str, len: u32) -> (&'static str, DataType) { (n, DataType::Varchar(Some(len))) }

pub(crate) fn simple_out(cols: Vec<(&str, &str)>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    ExecutionOutput {
        columns: cols.into_iter().map(|(n, t)| ColumnMeta { name: n.into(), data_type: t.into() }).collect(),
        rows, rows_affected: 0, last_insert_id: None, lsn, new_database: None, executed_ddl: false,
    }
}

pub fn match_show_like(val: &str, pat: Option<&str>) -> bool { pat.is_none_or(|p| sql_like_match(val, p, true)) }

pub fn col_key_and_extra(t: &TableSchema, c: &simpledb_catalog::ColumnDef) -> (&'static str, String) {
    let key = if !t.has_implicit_rowid && t.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&c.name)) { "PRI" }
        else if t.indexes.iter().any(|i| i.state == IndexState::Ready && i.is_unique && i.columns.len() == 1 && i.columns[0].eq_ignore_ascii_case(&c.name)) { "UNI" }
        else if t.indexes.iter().any(|i| i.state == IndexState::Ready && i.columns.first().is_some_and(|fc| fc.eq_ignore_ascii_case(&c.name))) { "MUL" }
        else { "" };
    let extra = if c.auto_increment { "auto_increment" } else if let Some(g) = &c.generated { if g.stored { "STORED GENERATED" } else { "VIRTUAL GENERATED" } } else { "" };
    (key, c.on_update_precision.map_or_else(|| extra.to_owned(), |p| format!("on update CURRENT_TIMESTAMP({p})")))
}

async fn load_live_stats(ctx: &ExecCtx<'_>, db_id: u32, tbl_id: u32) -> Option<std::sync::Arc<TableStats>> {
    if ctx.is_as_of { None } else { ctx.catalog.get_table_stats(ctx.tenant.tenant_id, db_id, tbl_id).await.ok().flatten() }
}

async fn load_visible_tables(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, vis_dbs: &[String]) -> DbResult<Vec<(String, TableSchema)>> {
    let (tid, as_of, mut out) = (ctx.tenant.tenant_id, ctx.catalog_lsn(tx), Vec::new());
    for db in vis_dbs {
        for t in ctx.catalog.list_tables_at(tid, db, tx, as_of).await? {
            if ctx.tenant.can_see_table(db, &t.name) { out.push((db.clone(), t)); }
        }
    }
    Ok(out)
}

fn push_table_index_rows(t: &TableSchema, stats: Option<&TableStats>, mut emit: impl FnMut(i64, &str, i64, Option<&str>, i64, &str, Option<&str>)) {
    let card_of = |c: &str| stats.and_then(|s| s.columns.get(&c.to_ascii_lowercase())).map_or(0i64, |cs| cs.ndv as i64);
    if !t.has_implicit_rowid {
        for (seq, pkc) in t.primary_key.iter().enumerate() { emit(0, "PRIMARY", (seq + 1) as i64, Some(pkc), card_of(pkc), "BTREE", None); }
    }
    for idx in t.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        let (itype, expr_s) = match &idx.kind {
            IndexKind::BTree => ("BTREE", None),
            IndexKind::Functional { expr_sql } => ("BTREE", Some(expr_sql.as_str())),
            IndexKind::MultiValued { expr_sql, .. } => ("MULTIVALUED", Some(expr_sql.as_str())),
            IndexKind::Inverted(_) => ("INVERTED", None),
        };
        let non_u = i64::from(!idx.is_unique);
        if idx.columns.is_empty() { emit(non_u, &idx.name, 1, None, 0, itype, expr_s); }
        else { for (seq, col) in idx.columns.iter().enumerate() { emit(non_u, &idx.name, (seq + 1) as i64, Some(col), card_of(col), itype, expr_s); } }
    }
}

pub fn extract_show_like_pattern(filter: &Option<ShowStatementFilter>) -> Option<String> {
    match filter { Some(ShowStatementFilter::Like(s)) | Some(ShowStatementFilter::ILike(s)) => Some(s.clone()), _ => None }
}

/// Load a virtual `information_schema.<table_name>` relation respecting tenant isolation,
/// `as_of_lsn` snapshots, active transaction writes, `TableStats`, and RBAC visibility.
pub async fn load_information_schema_table(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table_name: &str,
    alias: Option<&str>,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>)> {
    let (tid, as_of) = (ctx.tenant.tenant_id, ctx.catalog_lsn(tx));
    let vis_dbs: Vec<String> = ctx.catalog.list_databases_at(tid, tx, as_of).await?.into_iter()
        .filter(|d| ctx.tenant.can_see_database(&d.name)).map(|d| d.name).collect();

    let (col_defs, rows): (Vec<(&str, DataType)>, Vec<Row>) = match table_name.to_ascii_lowercase().as_str() {
        "schemata" => (
            vec![vc("CATALOG_NAME", 64), vc("SCHEMA_NAME", 64), vc("DEFAULT_CHARACTER_SET_NAME", 32), vc("DEFAULT_COLLATION_NAME", 64)],
            vis_dbs.iter().map(|d| vec![dstr("def"), dstr(d), dstr("utf8mb4"), dstr("utf8mb4_general_ci")]).collect(),
        ),
        "tables" => {
            let mut rows = Vec::new();
            for (d, t) in load_visible_tables(ctx, tx, &vis_dbs).await? {
                let row_est = load_live_stats(ctx, t.db_id, t.table_id).await.map_or(0i64, |s| s.row_count as i64);
                rows.push(vec![dstr("def"), dstr(&d), dstr(t.name), dstr("BASE TABLE"), dstr("SimpleDB-LSM"), Datum::Int64(row_est), Datum::Int64(row_est.saturating_mul(128)), dstr(t.default_collation.sql_name())]);
            }
            for d in &vis_dbs {
                for v in ctx.catalog.list_views_at(tid, d, tx, as_of).await? {
                    if ctx.tenant.can_see_table(d, &v.name) {
                        rows.push(vec![dstr("def"), dstr(d), dstr(v.name), dstr("VIEW"), Datum::Null, Datum::Int64(0), Datum::Int64(0), Datum::Null]);
                    }
                }
            }
            (vec![vc("TABLE_CATALOG", 64), vc("TABLE_SCHEMA", 64), vc("TABLE_NAME", 64), vc("TABLE_TYPE", 32), vc("ENGINE", 32), ("TABLE_ROWS", DataType::BigInt), ("DATA_LENGTH", DataType::BigInt), vc("TABLE_COLLATION", 64)], rows)
        }
        "columns" => {
            let mut rows = Vec::new();
            for (d, t) in load_visible_tables(ctx, tx, &vis_dbs).await? {
                for (ord, (_, c)) in t.visible_columns().into_iter().enumerate() {
                    let (key, extra) = col_key_and_extra(&t, c);
                    let dt_full = c.data_type.to_string();
                    let dt_base = dt_full.split(['(', ' ']).next().unwrap_or(&dt_full).to_ascii_lowercase();
                    rows.push(vec![
                        dstr("def"), dstr(&d), dstr(&t.name), dstr(&c.name), Datum::Int64((ord + 1) as i64),
                        c.default_expr_sql.clone().map(Datum::String).unwrap_or(Datum::Null), dstr(if c.nullable { "YES" } else { "NO" }),
                        dstr(dt_base), dstr(dt_full), dstr(key), dstr(extra), dstr(c.collation.sql_name()),
                        dstr(c.generated.as_ref().map_or_else(String::new, |g| g.expr_sql.clone())),
                    ]);
                }
            }
            (vec![vc("TABLE_CATALOG", 64), vc("TABLE_SCHEMA", 64), vc("TABLE_NAME", 64), vc("COLUMN_NAME", 64), ("ORDINAL_POSITION", DataType::Int), ("COLUMN_DEFAULT", DataType::Text), vc("IS_NULLABLE", 8), vc("DATA_TYPE", 64), vc("COLUMN_TYPE", 128), vc("COLUMN_KEY", 8), vc("EXTRA", 64), vc("COLLATION_NAME", 64), ("GENERATION_EXPRESSION", DataType::Text)], rows)
        }
        "statistics" => {
            let mut rows = Vec::new();
            for (d, t) in load_visible_tables(ctx, tx, &vis_dbs).await? {
                let stats = load_live_stats(ctx, t.db_id, t.table_id).await;
                push_table_index_rows(&t, stats.as_deref(), |non_u, iname, seq, col, card, itype, expr_s| {
                    rows.push(vec![dstr("def"), dstr(&d), dstr(&t.name), Datum::Int64(non_u), dstr(&d), dstr(iname), Datum::Int64(seq), col.map(dstr).unwrap_or(Datum::Null), dstr("A"), Datum::Int64(card), dstr(itype), expr_s.map(dstr).unwrap_or(Datum::Null)]);
                });
            }
            (vec![vc("TABLE_CATALOG", 64), vc("TABLE_SCHEMA", 64), vc("TABLE_NAME", 64), ("NON_UNIQUE", DataType::Int), vc("INDEX_SCHEMA", 64), vc("INDEX_NAME", 64), ("SEQ_IN_INDEX", DataType::Int), vc("COLUMN_NAME", 64), vc("COLLATION", 4), ("CARDINALITY", DataType::BigInt), vc("INDEX_TYPE", 32), ("EXPRESSION", DataType::Text)], rows)
        }
        "table_constraints" => {
            let mut rows = Vec::new();
            for (d, t) in load_visible_tables(ctx, tx, &vis_dbs).await? {
                if !t.has_implicit_rowid && !t.primary_key.is_empty() { rows.push(vec![dstr("def"), dstr(&d), dstr("PRIMARY"), dstr(&d), dstr(&t.name), dstr("PRIMARY KEY")]); }
                for idx in t.indexes.iter().filter(|i| i.is_unique && i.state == IndexState::Ready) { rows.push(vec![dstr("def"), dstr(&d), dstr(&idx.name), dstr(&d), dstr(&t.name), dstr("UNIQUE")]); }
                for fk in &t.foreign_keys { if ctx.tenant.can_see_table(&d, &fk.ref_table) { rows.push(vec![dstr("def"), dstr(&d), dstr(&fk.name), dstr(&d), dstr(&t.name), dstr("FOREIGN KEY")]); } }
                for ck in &t.check_constraints { rows.push(vec![dstr("def"), dstr(&d), dstr(&ck.name), dstr(&d), dstr(&t.name), dstr("CHECK")]); }
            }
            (vec![vc("CONSTRAINT_CATALOG", 64), vc("CONSTRAINT_SCHEMA", 64), vc("CONSTRAINT_NAME", 64), vc("TABLE_SCHEMA", 64), vc("TABLE_NAME", 64), vc("CONSTRAINT_TYPE", 32)], rows)
        }
        "key_column_usage" => {
            let mut rows = Vec::new();
            for (d, t) in load_visible_tables(ctx, tx, &vis_dbs).await? {
                if !t.has_implicit_rowid {
                    for (i, c) in t.primary_key.iter().enumerate() { rows.push(vec![dstr("def"), dstr(&d), dstr("PRIMARY"), dstr("def"), dstr(&d), dstr(&t.name), dstr(c), Datum::Int64((i + 1) as i64), Datum::Null, Datum::Null, Datum::Null]); }
                }
                for fk in &t.foreign_keys {
                    if !ctx.tenant.can_see_table(&d, &fk.ref_table) { continue; }
                    for (i, c) in fk.columns.iter().enumerate() {
                        rows.push(vec![dstr("def"), dstr(&d), dstr(&fk.name), dstr("def"), dstr(&d), dstr(&t.name), dstr(c), Datum::Int64((i + 1) as i64), dstr(&d), dstr(&fk.ref_table), fk.ref_columns.get(i).cloned().map(Datum::String).unwrap_or(Datum::Null)]);
                    }
                }
            }
            (vec![vc("CONSTRAINT_CATALOG", 64), vc("CONSTRAINT_SCHEMA", 64), vc("CONSTRAINT_NAME", 64), vc("TABLE_CATALOG", 64), vc("TABLE_SCHEMA", 64), vc("TABLE_NAME", 64), vc("COLUMN_NAME", 64), ("ORDINAL_POSITION", DataType::Int), vc("REFERENCED_TABLE_SCHEMA", 64), vc("REFERENCED_TABLE_NAME", 64), vc("REFERENCED_COLUMN_NAME", 64)], rows)
        }
        "referential_constraints" => {
            let mut rows = Vec::new();
            for (d, t) in load_visible_tables(ctx, tx, &vis_dbs).await? {
                for fk in &t.foreign_keys {
                    if ctx.tenant.can_see_table(&d, &fk.ref_table) {
                        rows.push(vec![dstr("def"), dstr(&d), dstr(&fk.name), dstr("PRIMARY"), dstr(fk.on_update.sql_name()), dstr(fk.on_delete.sql_name()), dstr(&t.name), dstr(&fk.ref_table)]);
                    }
                }
            }
            (vec![vc("CONSTRAINT_CATALOG", 64), vc("CONSTRAINT_SCHEMA", 64), vc("CONSTRAINT_NAME", 64), vc("UNIQUE_CONSTRAINT_NAME", 64), vc("UPDATE_RULE", 32), vc("DELETE_RULE", 32), vc("TABLE_NAME", 64), vc("REFERENCED_TABLE_NAME", 64)], rows)
        }
        "views" => {
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for v in ctx.catalog.list_views_at(tid, d, tx, as_of).await? {
                    if ctx.tenant.can_see_table(d, &v.name) { rows.push(vec![dstr("def"), dstr(d), dstr(v.name), dstr(v.query_sql), dstr("NO")]); }
                }
            }
            (vec![vc("TABLE_CATALOG", 64), vc("TABLE_SCHEMA", 64), vc("TABLE_NAME", 64), ("VIEW_DEFINITION", DataType::Text), vc("IS_UPDATABLE", 8)], rows)
        }
        "triggers" => {
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for tr in ctx.catalog.list_triggers_at(tid, d, tx, as_of).await? {
                    if ctx.tenant.can_see_table(d, &tr.table_name) {
                        rows.push(vec![dstr("def"), dstr(d), dstr(tr.name), dstr(format!("{:?}", tr.event).to_ascii_uppercase()), dstr(d), dstr(tr.table_name), dstr(tr.body_sql), dstr(format!("{:?}", tr.timing).to_ascii_uppercase())]);
                    }
                }
            }
            (vec![vc("TRIGGER_CATALOG", 64), vc("TRIGGER_SCHEMA", 64), vc("TRIGGER_NAME", 64), vc("EVENT_MANIPULATION", 16), vc("EVENT_OBJECT_SCHEMA", 64), vc("EVENT_OBJECT_TABLE", 64), ("ACTION_STATEMENT", DataType::Text), vc("ACTION_TIMING", 16)], rows)
        }
        "engines" => (
            vec![vc("ENGINE", 32), vc("SUPPORT", 16), vc("COMMENT", 255), vc("TRANSACTIONS", 8), vc("XA", 8), vc("SAVEPOINTS", 8)],
            vec![vec![dstr("SimpleDB-LSM"), dstr("DEFAULT"), dstr("Cloud-Native S3/Multi-Cloud Multi-Level LSM MVCC Engine"), dstr("YES"), dstr("NO"), dstr("YES")]],
        ),
        other => return Err(DbError::TableNotFound(format!("information_schema.{other}"))),
    };

    let pairs: Vec<(String, Collation)> = col_defs.iter().map(|(n, _)| ((*n).to_string(), Collation::Utf8mb4GeneralCi)).collect();
    let types: Vec<DataType> = col_defs.into_iter().map(|(_, dt)| dt).collect();
    Ok((rows, RowScope::from_names_with_collations(Some(alias.unwrap_or(table_name).to_string()), &pairs), types))
}

pub async fn execute_show_indexes(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, table: &str, db_opt: Option<&str>, lsn: Lsn) -> DbResult<ExecutionOutput> {
    let db = db_opt.unwrap_or(ctx.database);
    ctx.tenant.check_privilege(db, Some(table), simpledb_common::Privilege::Select)?;
    let s = ctx.catalog.get_table_at(ctx.tenant.tenant_id, db, table, tx, ctx.catalog_lsn(tx)).await?.ok_or_else(|| DbError::TableNotFound(table.into()))?;
    let stats = load_live_stats(ctx, s.db_id, s.table_id).await;
    let mut rows = Vec::new();
    push_table_index_rows(&s, stats.as_deref(), |non_u, iname, seq, col, card, itype, expr_s| {
        rows.push(vec![dstr(&s.name), Datum::Int64(non_u), dstr(iname), Datum::Int64(seq), col.map(dstr).unwrap_or(Datum::Null), dstr("A"), Datum::Int64(card), dstr(itype), expr_s.map(dstr).unwrap_or(Datum::Null)]);
    });
    Ok(simple_out(vec![("Table","VARCHAR"),("Non_unique","INT"),("Key_name","VARCHAR"),("Seq_in_index","INT"),("Column_name","VARCHAR"),("Collation","VARCHAR"),("Cardinality","BIGINT"),("Index_type","VARCHAR"),("Expression","TEXT")], rows, lsn))
}

pub async fn execute_show_table_status(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, db_opt: Option<&str>, like: Option<&str>, lsn: Lsn) -> DbResult<ExecutionOutput> {
    let db = db_opt.unwrap_or(ctx.database);
    if !ctx.tenant.can_see_database(db) { return Err(DbError::Forbidden(format!("access denied to database '{db}'"))); }
    let mut rows = Vec::new();
    for t in ctx.catalog.list_tables_at(ctx.tenant.tenant_id, db, tx, ctx.catalog_lsn(tx)).await? {
        if !ctx.tenant.can_see_table(db, &t.name) || !match_show_like(&t.name, like) { continue; }
        let rc = load_live_stats(ctx, t.db_id, t.table_id).await.map_or(0i64, |s| s.row_count as i64);
        rows.push(vec![dstr(t.name), dstr("SimpleDB-LSM"), Datum::Int64(rc), Datum::Int64(rc.saturating_mul(128)), dstr(t.default_collation.sql_name())]);
    }
    Ok(simple_out(vec![("Name","VARCHAR"),("Engine","VARCHAR"),("Rows","BIGINT"),("Data_length","BIGINT"),("Collation","VARCHAR")], rows, lsn))
}

pub async fn execute_show_triggers(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, db_opt: Option<&str>, like: Option<&str>, lsn: Lsn) -> DbResult<ExecutionOutput> {
    let db = db_opt.unwrap_or(ctx.database);
    if !ctx.tenant.can_see_database(db) { return Err(DbError::Forbidden(format!("access denied to database '{db}'"))); }
    let mut rows = Vec::new();
    for tr in ctx.catalog.list_triggers_at(ctx.tenant.tenant_id, db, tx, ctx.catalog_lsn(tx)).await? {
        if !ctx.tenant.can_see_table(db, &tr.table_name) || !match_show_like(&tr.table_name, like) { continue; }
        rows.push(vec![dstr(tr.name), dstr(format!("{:?}", tr.event).to_ascii_uppercase()), dstr(tr.table_name), dstr(tr.body_sql), dstr(format!("{:?}", tr.timing).to_ascii_uppercase())]);
    }
    Ok(simple_out(vec![("Trigger","VARCHAR"),("Event","VARCHAR"),("Table","VARCHAR"),("Statement","TEXT"),("Timing","VARCHAR")], rows, lsn))
}

fn kv_show_out(pairs: impl IntoIterator<Item = (&'static str, String)>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let rows = pairs.into_iter().filter(|(k, _)| match_show_like(k, like)).map(|(k, v)| vec![dstr(k), dstr(v)]).collect();
    simple_out(vec![("Variable_name", "VARCHAR"), ("Value", "VARCHAR")], rows, lsn)
}

pub fn execute_show_variables(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    kv_show_out([
        ("version", "8.0.36-SimpleDB-1.8.0".into()), ("version_comment", "SimpleDB Cloud-Native OLTP SQL & JSON Database".into()),
        ("character_set_server", "utf8mb4".into()), ("character_set_client", "utf8mb4".into()), ("character_set_connection", "utf8mb4".into()), ("character_set_results", "utf8mb4".into()),
        ("collation_server", Collation::MysqlGeneralCi.sql_name().into()), ("collation_connection", Collation::MysqlGeneralCi.sql_name().into()), ("transaction_isolation", "REPEATABLE-READ".into()), ("autocommit", "ON".into()),
        ("sql_mode", crate::session::sql_mode()), ("max_execution_time", ctx.tenant.quota.max_query_timeout_ms.to_string()),
        ("max_query_memory_bytes", ctx.tenant.quota.max_query_memory_bytes.to_string()), ("max_tenant_memory_bytes", ctx.tenant.quota.max_tenant_memory_bytes.to_string()),
        ("max_scan_rows", ctx.tenant.quota.max_scan_rows.to_string()), ("lower_case_table_names", "1".into()), ("time_zone", "UTC".into()),
    ], like, lsn)
}

pub fn execute_show_status(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let snap = ctx.engine.metrics_snapshot();
    kv_show_out([
        ("Visible_lsn", snap.visible_lsn.to_string()), ("Durable_lsn", snap.durable_lsn.to_string()), ("Writer_epoch", snap.writer_epoch.to_string()),
        ("Manifest_id", snap.manifest_id.to_string()), ("Active_memtable_bytes", snap.active_memtable_bytes.to_string()),
        ("L0_sst_count", snap.l0_sst_count.to_string()), ("L1_sst_count", snap.l1_sst_count.to_string()), ("L2_plus_sst_count", snap.l2_plus_sst_count.to_string()),
        ("Group_commit_batches", snap.group_commit_batches.to_string()), ("Group_commit_txns", snap.group_commit_txns.to_string()),
        ("Object_store_gets", snap.object_store.gets.to_string()), ("Object_store_puts", (snap.object_store.puts + snap.object_store.conditional_puts).to_string()),
    ], like, lsn)
}
