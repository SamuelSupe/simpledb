use crate::executor::{ExecCtx, ExecutionOutput};
use crate::expr::{RowScope, sql_like_match};
use simpledb_catalog::{IndexKind, IndexState, TableSchema, TableStats};
use simpledb_common::{Collation, ColumnMeta, DataType, Datum, DbError, DbResult, Lsn, Row};
use simpledb_txn::Transaction;
use sqlparser::ast::ShowStatementFilter;

pub(crate) const CONNECTION_CHARSET: &str = "utf8mb4";
pub(crate) const MYSQL_VERSION: &str = concat!("8.0.36-SimpleDB-", env!("CARGO_PKG_VERSION"));

trait IntoD {
    fn d(self) -> Datum;
}
impl IntoD for Datum {
    fn d(self) -> Datum {
        self
    }
}
impl IntoD for &str {
    fn d(self) -> Datum {
        Datum::String(self.into())
    }
}
impl IntoD for String {
    fn d(self) -> Datum {
        Datum::String(self)
    }
}
impl IntoD for &String {
    fn d(self) -> Datum {
        Datum::String(self.clone())
    }
}
impl IntoD for i64 {
    fn d(self) -> Datum {
        Datum::Int64(self)
    }
}
impl<T: IntoD> IntoD for Option<T> {
    fn d(self) -> Datum {
        self.map_or(Datum::Null, IntoD::d)
    }
}

macro_rules! drow {
    ($($e:expr),* $(,)?) => { vec![$(IntoD::d($e)),*] };
}

const V4: DataType = DataType::Varchar(Some(4));
const V8: DataType = DataType::Varchar(Some(8));
const V16: DataType = DataType::Varchar(Some(16));
const V32: DataType = DataType::Varchar(Some(32));
const V64: DataType = DataType::Varchar(Some(64));
const V128: DataType = DataType::Varchar(Some(128));
const V255: DataType = DataType::Varchar(Some(255));
const INT: DataType = DataType::Int;
const BIG: DataType = DataType::BigInt;
const TXT: DataType = DataType::Text;

pub(crate) fn simple_out(cols: Vec<(&str, &str)>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    let columns = cols
        .into_iter()
        .map(|(n, t)| ColumnMeta {
            name: n.into(),
            data_type: t.into(),
        })
        .collect();
    ExecutionOutput {
        columns,
        rows,
        lsn,
        ..ExecutionOutput::empty_ok(lsn)
    }
}

pub fn match_show_like(val: &str, pat: Option<&str>) -> bool {
    pat.is_none_or(|p| sql_like_match(val, p, true))
}

pub fn extract_show_like_pattern(filter: &Option<ShowStatementFilter>) -> Option<String> {
    match filter {
        Some(ShowStatementFilter::Like(s) | ShowStatementFilter::ILike(s)) => Some(s.clone()),
        _ => None,
    }
}

pub fn col_key_and_extra(
    t: &TableSchema,
    c: &simpledb_catalog::ColumnDef,
) -> (&'static str, String) {
    let eq = |n: &str| n.eq_ignore_ascii_case(&c.name);
    let key = if !t.has_implicit_rowid && t.primary_key.iter().any(|p| eq(p)) {
        "PRI"
    } else if t.indexes.iter().any(|i| {
        i.state == IndexState::Ready && i.is_unique && i.columns.len() == 1 && eq(&i.columns[0])
    }) {
        "UNI"
    } else if t
        .indexes
        .iter()
        .any(|i| i.state == IndexState::Ready && i.columns.first().is_some_and(|fc| eq(fc)))
    {
        "MUL"
    } else {
        ""
    };
    let extra = if c.auto_increment {
        "auto_increment"
    } else if let Some(g) = &c.generated {
        if g.stored {
            "STORED GENERATED"
        } else {
            "VIRTUAL GENERATED"
        }
    } else {
        ""
    };
    let extra = c.on_update_precision.map_or_else(
        || extra.to_owned(),
        |p| format!("on update CURRENT_TIMESTAMP({p})"),
    );
    (key, extra)
}

async fn live_stats(ctx: &ExecCtx<'_>, t: &TableSchema) -> Option<std::sync::Arc<TableStats>> {
    if ctx.is_as_of {
        return None;
    }
    ctx.catalog
        .get_table_stats(ctx.tenant.tenant_id, t.db_id, t.table_id)
        .await
        .ok()
        .flatten()
}

async fn vis_tables(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    dbs: &[String],
) -> DbResult<Vec<(String, TableSchema)>> {
    let (tid, as_of, mut out) = (ctx.tenant.tenant_id, ctx.catalog_lsn(tx), Vec::new());
    for db in dbs {
        for t in ctx.catalog.list_tables_at(tid, db, tx, as_of).await? {
            if ctx.tenant.can_see_table(db, &t.name) {
                out.push((db.clone(), t));
            }
        }
    }
    Ok(out)
}

fn emit_index_rows(
    t: &TableSchema,
    stats: Option<&TableStats>,
    mut emit: impl FnMut(i64, &str, i64, Option<&str>, i64, &str, Option<&str>),
) {
    let card = |c: &str| {
        stats
            .and_then(|s| s.columns.get(&c.to_ascii_lowercase()))
            .map_or(0, |cs| cs.ndv as i64)
    };
    if !t.has_implicit_rowid {
        for (i, c) in t.primary_key.iter().enumerate() {
            emit(
                0,
                "PRIMARY",
                (i + 1) as i64,
                Some(c),
                card(c),
                "BTREE",
                None,
            );
        }
    }
    for idx in t.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        let (it, ex) = match &idx.kind {
            IndexKind::BTree => ("BTREE", None),
            IndexKind::Functional { expr_sql } => ("BTREE", Some(expr_sql.as_str())),
            IndexKind::MultiValued { expr_sql, .. } => ("MULTIVALUED", Some(expr_sql.as_str())),
            IndexKind::Inverted(_) => ("INVERTED", None),
        };
        let nu = i64::from(!idx.is_unique);
        if idx.columns.is_empty() {
            emit(nu, &idx.name, 1, None, 0, it, ex);
        } else {
            for (i, c) in idx.columns.iter().enumerate() {
                emit(nu, &idx.name, (i + 1) as i64, Some(c), card(c), it, ex);
            }
        }
    }
}

pub async fn load_information_schema_table(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table_name: &str,
    alias: Option<&str>,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>)> {
    let (tid, as_of) = (ctx.tenant.tenant_id, ctx.catalog_lsn(tx));
    let dbs: Vec<String> = ctx
        .catalog
        .list_databases_at(tid, tx, as_of)
        .await?
        .into_iter()
        .filter(|d| ctx.tenant.can_see_database(&d.name))
        .map(|d| d.name)
        .collect();
    let mut rows = Vec::new();
    let cols: &[(&str, DataType)] = match table_name.to_ascii_lowercase().as_str() {
        "schemata" => {
            for d in &dbs {
                rows.push(drow!["def", d, "utf8mb4", "utf8mb4_general_ci"]);
            }
            &[
                ("CATALOG_NAME", V64),
                ("SCHEMA_NAME", V64),
                ("DEFAULT_CHARACTER_SET_NAME", V32),
                ("DEFAULT_COLLATION_NAME", V64),
            ]
        }
        "tables" => {
            for (d, t) in vis_tables(ctx, tx, &dbs).await? {
                let n = live_stats(ctx, &t).await.map_or(0, |s| s.row_count as i64);
                let coll = t.default_collation.sql_name();
                rows.push(drow![
                    "def",
                    &d,
                    t.name,
                    "BASE TABLE",
                    "SimpleDB-LSM",
                    n,
                    n.saturating_mul(128),
                    coll
                ]);
            }
            for d in &dbs {
                for v in ctx.catalog.list_views_at(tid, d, tx, as_of).await? {
                    if ctx.tenant.can_see_table(d, &v.name) {
                        rows.push(drow![
                            "def",
                            d,
                            v.name,
                            "VIEW",
                            Datum::Null,
                            0i64,
                            0i64,
                            Datum::Null
                        ]);
                    }
                }
            }
            &[
                ("TABLE_CATALOG", V64),
                ("TABLE_SCHEMA", V64),
                ("TABLE_NAME", V64),
                ("TABLE_TYPE", V32),
                ("ENGINE", V32),
                ("TABLE_ROWS", BIG),
                ("DATA_LENGTH", BIG),
                ("TABLE_COLLATION", V64),
            ]
        }
        "columns" => {
            for (d, t) in vis_tables(ctx, tx, &dbs).await? {
                for (i, (_, c)) in t.visible_columns().into_iter().enumerate() {
                    let (key, extra) = col_key_and_extra(&t, c);
                    let dt = c.sql_type();
                    let base = dt
                        .split(['(', ' '])
                        .next()
                        .unwrap_or(&dt)
                        .to_ascii_lowercase();
                    let gexpr = c.generated.as_ref().map_or("", |g| g.expr_sql.as_str());
                    let nul = if c.nullable { "YES" } else { "NO" };
                    rows.push(drow![
                        "def",
                        &d,
                        &t.name,
                        &c.name,
                        (i + 1) as i64,
                        c.default_expr_sql.as_deref(),
                        nul,
                        base,
                        dt,
                        key,
                        extra,
                        c.collation_name(),
                        gexpr
                    ]);
                }
            }
            &[
                ("TABLE_CATALOG", V64),
                ("TABLE_SCHEMA", V64),
                ("TABLE_NAME", V64),
                ("COLUMN_NAME", V64),
                ("ORDINAL_POSITION", INT),
                ("COLUMN_DEFAULT", TXT),
                ("IS_NULLABLE", V8),
                ("DATA_TYPE", V64),
                ("COLUMN_TYPE", V128),
                ("COLUMN_KEY", V8),
                ("EXTRA", V64),
                ("COLLATION_NAME", V64),
                ("GENERATION_EXPRESSION", TXT),
            ]
        }
        "statistics" => {
            for (d, t) in vis_tables(ctx, tx, &dbs).await? {
                let st = live_stats(ctx, &t).await;
                emit_index_rows(&t, st.as_deref(), |nu, n, seq, c, card, it, ex| {
                    rows.push(drow![
                        "def", &d, &t.name, nu, &d, n, seq, c, "A", card, it, ex
                    ]);
                });
            }
            &[
                ("TABLE_CATALOG", V64),
                ("TABLE_SCHEMA", V64),
                ("TABLE_NAME", V64),
                ("NON_UNIQUE", INT),
                ("INDEX_SCHEMA", V64),
                ("INDEX_NAME", V64),
                ("SEQ_IN_INDEX", INT),
                ("COLUMN_NAME", V64),
                ("COLLATION", V4),
                ("CARDINALITY", BIG),
                ("INDEX_TYPE", V32),
                ("EXPRESSION", TXT),
            ]
        }
        "table_constraints" => {
            for (d, t) in vis_tables(ctx, tx, &dbs).await? {
                if !t.has_implicit_rowid && !t.primary_key.is_empty() {
                    rows.push(drow!["def", &d, "PRIMARY", &d, &t.name, "PRIMARY KEY"]);
                }
                for i in t
                    .indexes
                    .iter()
                    .filter(|i| i.is_unique && i.state == IndexState::Ready)
                {
                    rows.push(drow!["def", &d, &i.name, &d, &t.name, "UNIQUE"]);
                }
                for fk in &t.foreign_keys {
                    if ctx.tenant.can_see_table(&d, &fk.ref_table) {
                        rows.push(drow!["def", &d, &fk.name, &d, &t.name, "FOREIGN KEY"]);
                    }
                }
                for ck in &t.check_constraints {
                    rows.push(drow!["def", &d, &ck.name, &d, &t.name, "CHECK"]);
                }
            }
            &[
                ("CONSTRAINT_CATALOG", V64),
                ("CONSTRAINT_SCHEMA", V64),
                ("CONSTRAINT_NAME", V64),
                ("TABLE_SCHEMA", V64),
                ("TABLE_NAME", V64),
                ("CONSTRAINT_TYPE", V32),
            ]
        }
        "key_column_usage" => {
            for (d, t) in vis_tables(ctx, tx, &dbs).await? {
                let mut push_key = |kname: &str, kcols: &[String]| {
                    for (i, c) in kcols.iter().enumerate() {
                        rows.push(drow![
                            "def",
                            &d,
                            kname,
                            "def",
                            &d,
                            &t.name,
                            c,
                            (i + 1) as i64,
                            Datum::Null,
                            Datum::Null,
                            Datum::Null
                        ]);
                    }
                };
                if !t.has_implicit_rowid {
                    push_key("PRIMARY", &t.primary_key);
                }
                for idx in t.indexes.iter().filter(|i| {
                    i.is_unique && i.state == IndexState::Ready && !i.columns.is_empty()
                }) {
                    push_key(&idx.name, &idx.columns);
                }
                for fk in &t.foreign_keys {
                    if ctx.tenant.can_see_table(&d, &fk.ref_table) {
                        for (i, c) in fk.columns.iter().enumerate() {
                            let rc = fk.ref_columns.get(i).map(String::as_str);
                            rows.push(drow![
                                "def",
                                &d,
                                &fk.name,
                                "def",
                                &d,
                                &t.name,
                                c,
                                (i + 1) as i64,
                                &d,
                                &fk.ref_table,
                                rc
                            ]);
                        }
                    }
                }
            }
            &[
                ("CONSTRAINT_CATALOG", V64),
                ("CONSTRAINT_SCHEMA", V64),
                ("CONSTRAINT_NAME", V64),
                ("TABLE_CATALOG", V64),
                ("TABLE_SCHEMA", V64),
                ("TABLE_NAME", V64),
                ("COLUMN_NAME", V64),
                ("ORDINAL_POSITION", INT),
                ("REFERENCED_TABLE_SCHEMA", V64),
                ("REFERENCED_TABLE_NAME", V64),
                ("REFERENCED_COLUMN_NAME", V64),
            ]
        }
        "referential_constraints" => {
            for (d, t) in vis_tables(ctx, tx, &dbs).await? {
                for fk in &t.foreign_keys {
                    if ctx.tenant.can_see_table(&d, &fk.ref_table) {
                        rows.push(drow![
                            "def",
                            &d,
                            &fk.name,
                            "PRIMARY",
                            fk.on_update.sql_name(),
                            fk.on_delete.sql_name(),
                            &t.name,
                            &fk.ref_table
                        ]);
                    }
                }
            }
            &[
                ("CONSTRAINT_CATALOG", V64),
                ("CONSTRAINT_SCHEMA", V64),
                ("CONSTRAINT_NAME", V64),
                ("UNIQUE_CONSTRAINT_NAME", V64),
                ("UPDATE_RULE", V32),
                ("DELETE_RULE", V32),
                ("TABLE_NAME", V64),
                ("REFERENCED_TABLE_NAME", V64),
            ]
        }
        "views" => {
            for d in &dbs {
                for v in ctx.catalog.list_views_at(tid, d, tx, as_of).await? {
                    if ctx.tenant.can_see_table(d, &v.name) {
                        rows.push(drow!["def", d, v.name, v.query_sql, "NO"]);
                    }
                }
            }
            &[
                ("TABLE_CATALOG", V64),
                ("TABLE_SCHEMA", V64),
                ("TABLE_NAME", V64),
                ("VIEW_DEFINITION", TXT),
                ("IS_UPDATABLE", V8),
            ]
        }
        "triggers" => {
            for d in &dbs {
                for tr in ctx.catalog.list_triggers_at(tid, d, tx, as_of).await? {
                    if ctx.tenant.can_see_table(d, &tr.table_name) {
                        let ev = format!("{:?}", tr.event).to_ascii_uppercase();
                        let tm = format!("{:?}", tr.timing).to_ascii_uppercase();
                        rows.push(drow![
                            "def",
                            d,
                            tr.name,
                            ev,
                            d,
                            tr.table_name,
                            tr.body_sql,
                            tm
                        ]);
                    }
                }
            }
            &[
                ("TRIGGER_CATALOG", V64),
                ("TRIGGER_SCHEMA", V64),
                ("TRIGGER_NAME", V64),
                ("EVENT_MANIPULATION", V16),
                ("EVENT_OBJECT_SCHEMA", V64),
                ("EVENT_OBJECT_TABLE", V64),
                ("ACTION_STATEMENT", TXT),
                ("ACTION_TIMING", V16),
            ]
        }
        "engines" => {
            rows.push(drow![
                "SimpleDB-LSM",
                "DEFAULT",
                "Cloud-Native S3/Multi-Cloud Multi-Level LSM MVCC Engine",
                "YES",
                "NO",
                "YES"
            ]);
            &[
                ("ENGINE", V32),
                ("SUPPORT", V16),
                ("COMMENT", V255),
                ("TRANSACTIONS", V8),
                ("XA", V8),
                ("SAVEPOINTS", V8),
            ]
        }
        o => return Err(DbError::TableNotFound(format!("information_schema.{o}"))),
    };
    let pairs: Vec<_> = cols
        .iter()
        .map(|(n, _)| ((*n).into(), Collation::Utf8mb4GeneralCi))
        .collect();
    let types = cols.iter().map(|(_, dt)| dt.clone()).collect();
    let scope =
        RowScope::from_names_with_collations(Some(alias.unwrap_or(table_name).into()), &pairs);
    Ok((rows, scope, types))
}

pub async fn execute_show_indexes(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table: &str,
    db_opt: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let db = db_opt.unwrap_or(ctx.database);
    ctx.tenant
        .check_privilege(db, Some(table), simpledb_common::Privilege::Select)?;
    let s = ctx
        .catalog
        .get_table_at(ctx.tenant.tenant_id, db, table, tx, ctx.catalog_lsn(tx))
        .await?
        .ok_or_else(|| DbError::TableNotFound(table.into()))?;
    let st = live_stats(ctx, &s).await;
    let mut rows = Vec::new();
    emit_index_rows(&s, st.as_deref(), |nu, n, seq, c, card, it, ex| {
        rows.push(drow![&s.name, nu, n, seq, c, "A", card, it, ex]);
    });
    Ok(simple_out(
        vec![
            ("Table", "VARCHAR"),
            ("Non_unique", "INT"),
            ("Key_name", "VARCHAR"),
            ("Seq_in_index", "INT"),
            ("Column_name", "VARCHAR"),
            ("Collation", "VARCHAR"),
            ("Cardinality", "BIGINT"),
            ("Index_type", "VARCHAR"),
            ("Expression", "TEXT"),
        ],
        rows,
        lsn,
    ))
}

fn check_db_vis(ctx: &ExecCtx<'_>, db_opt: Option<&str>) -> DbResult<String> {
    let db = db_opt.unwrap_or(ctx.database);
    if !ctx.tenant.can_see_database(db) {
        return Err(DbError::Forbidden(format!(
            "access denied to database '{db}'"
        )));
    }
    Ok(db.into())
}

pub async fn execute_show_table_status(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db_opt: Option<&str>,
    like: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let db = check_db_vis(ctx, db_opt)?;
    let mut rows = Vec::new();
    for t in ctx
        .catalog
        .list_tables_at(ctx.tenant.tenant_id, &db, tx, ctx.catalog_lsn(tx))
        .await?
    {
        if ctx.tenant.can_see_table(&db, &t.name) && match_show_like(&t.name, like) {
            ctx.catalog
                .table_locks
                .check(ctx.tenant.tenant_id, &db, &t.name, false)?;
            let usage = crate::table_data::usage(ctx, tx, t.table_id).await?;
            let usage = usage.as_ref();
            let coll = t.default_collation.sql_name();
            rows.push(drow![
                t.name,
                "SimpleDB-LSM",
                usage.map(|u| u.rows),
                usage.map(|u| u.data),
                coll,
                usage.map(|u| u.indexes),
                usage.map(|u| u.data.checked_div(u.rows).unwrap_or(0))
            ]);
        }
    }
    Ok(simple_out(
        vec![
            ("Name", "VARCHAR"),
            ("Engine", "VARCHAR"),
            ("Rows", "BIGINT"),
            ("Data_length", "BIGINT"),
            ("Collation", "VARCHAR"),
            ("Index_length", "BIGINT"),
            ("Avg_row_length", "BIGINT"),
        ],
        rows,
        lsn,
    ))
}

pub async fn execute_show_triggers(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db_opt: Option<&str>,
    like: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let db = check_db_vis(ctx, db_opt)?;
    let mut rows = Vec::new();
    for tr in ctx
        .catalog
        .list_triggers_at(ctx.tenant.tenant_id, &db, tx, ctx.catalog_lsn(tx))
        .await?
    {
        if ctx.tenant.can_see_table(&db, &tr.table_name) && match_show_like(&tr.table_name, like) {
            let ev = format!("{:?}", tr.event).to_ascii_uppercase();
            let tm = format!("{:?}", tr.timing).to_ascii_uppercase();
            rows.push(drow![tr.name, ev, tr.table_name, tr.body_sql, tm]);
        }
    }
    Ok(simple_out(
        vec![
            ("Trigger", "VARCHAR"),
            ("Event", "VARCHAR"),
            ("Table", "VARCHAR"),
            ("Statement", "TEXT"),
            ("Timing", "VARCHAR"),
        ],
        rows,
        lsn,
    ))
}

fn kv_show_out(
    pairs: impl IntoIterator<Item = (&'static str, String)>,
    like: Option<&str>,
    lsn: Lsn,
) -> ExecutionOutput {
    let rows = pairs
        .into_iter()
        .filter(|(k, _)| match_show_like(k, like))
        .map(|(k, v)| drow![k, v])
        .collect();
    simple_out(
        vec![("Variable_name", "VARCHAR"), ("Value", "VARCHAR")],
        rows,
        lsn,
    )
}

pub fn execute_show_variables(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let (q, coll) = (&ctx.tenant.quota, Collation::MysqlGeneralCi.sql_name());
    kv_show_out(
        [
            ("version", MYSQL_VERSION.into()),
            (
                "version_comment",
                "SimpleDB Cloud-Native OLTP SQL & JSON Database".into(),
            ),
            ("character_set_server", CONNECTION_CHARSET.into()),
            ("character_set_client", CONNECTION_CHARSET.into()),
            ("character_set_connection", CONNECTION_CHARSET.into()),
            ("character_set_results", CONNECTION_CHARSET.into()),
            ("collation_server", coll.into()),
            ("collation_connection", coll.into()),
            ("transaction_isolation", "REPEATABLE-READ".into()),
            ("autocommit", "ON".into()),
            ("sql_mode", crate::session::sql_mode()),
            ("max_execution_time", q.max_query_timeout_ms.to_string()),
            (
                "max_query_memory_bytes",
                q.max_query_memory_bytes.to_string(),
            ),
            (
                "max_tenant_memory_bytes",
                q.max_tenant_memory_bytes.to_string(),
            ),
            ("max_scan_rows", q.max_scan_rows.to_string()),
            ("lower_case_table_names", "1".into()),
            ("time_zone", "UTC".into()),
        ],
        like,
        lsn,
    )
}

pub fn execute_show_status(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let s = ctx.engine.metrics_snapshot();
    kv_show_out(
        [
            ("Visible_lsn", s.visible_lsn.to_string()),
            ("Durable_lsn", s.durable_lsn.to_string()),
            ("Writer_epoch", s.writer_epoch.to_string()),
            ("Manifest_id", s.manifest_id.to_string()),
            ("Active_memtable_bytes", s.active_memtable_bytes.to_string()),
            ("L0_sst_count", s.l0_sst_count.to_string()),
            ("L1_sst_count", s.l1_sst_count.to_string()),
            ("L2_plus_sst_count", s.l2_plus_sst_count.to_string()),
            ("Group_commit_batches", s.group_commit_batches.to_string()),
            ("Group_commit_txns", s.group_commit_txns.to_string()),
            ("Object_store_gets", s.object_store.gets.to_string()),
            (
                "Object_store_puts",
                (s.object_store.puts + s.object_store.conditional_puts).to_string(),
            ),
        ],
        like,
        lsn,
    )
}
