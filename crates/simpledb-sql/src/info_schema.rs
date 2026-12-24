use crate::executor::{ExecCtx, ExecutionOutput};
use crate::expr::{RowScope, sql_like_match};
use simpledb_catalog::{ColumnDef, IndexDef, IndexKind, IndexState::Ready, TableSchema, TableStats};
use simpledb_common::{Collation, DataType, Datum as Dt, DbError as E, DbResult, Lsn, Row};
use simpledb_txn::Transaction;
use sqlparser::ast::ShowStatementFilter;
pub(crate) const CONNECTION_CHARSET: &str = "utf8mb4";
pub(crate) const MYSQL_VERSION: &str = concat!("8.0.36-SimpleDB-", env!("CARGO_PKG_VERSION"));
const ENG: &str = "SimpleDB-LSM";
const N: Option<&str> = None;
const VAR_NAMES: &str = "version version_comment character_set_server character_set_client \
character_set_connection character_set_results collation_server collation_connection \
transaction_isolation autocommit sql_mode max_execution_time max_query_memory_bytes \
max_tenant_memory_bytes max_scan_rows lower_case_table_names time_zone";
const STATUS_NAMES: &str = "Visible_lsn Durable_lsn Writer_epoch Manifest_id Active_memtable_bytes \
L0_sst_count L1_sst_count L2_plus_sst_count Group_commit_batches Group_commit_txns \
Object_store_gets Object_store_puts Block_cache_hits_l1 Block_cache_hits_l2 Block_cache_misses \
Scan_range_total Scan_mvcc_versions_skipped Active_txns Active_queries Held_locks Deadlocks_total \
Plan_cache_hits Plan_cache_misses";
const SP: &str = "\
tables|@T TABLE_TYPE:32 ENGINE:32 TABLE_ROWS:b DATA_LENGTH:b TABLE_COLLATION \
AUTO_INCREMENT:b CREATE_TIME:ts TABLE_COMMENT:255;\
columns|@T COLUMN_NAME ORDINAL_POSITION:i COLUMN_DEFAULT:t IS_NULLABLE:8 DATA_TYPE \
COLUMN_TYPE:128 COLUMN_KEY:8 EXTRA COLLATION_NAME GENERATION_EXPRESSION:t \
CHARACTER_MAXIMUM_LENGTH:b NUMERIC_PRECISION:b NUMERIC_SCALE:b DATETIME_PRECISION:b \
CHARACTER_SET_NAME:32 COLUMN_COMMENT:255;\
statistics|@T NON_UNIQUE:i INDEX_SCHEMA INDEX_NAME SEQ_IN_INDEX:i COLUMN_NAME COLLATION:4 \
CARDINALITY:b INDEX_TYPE:32 EXPRESSION:t SUB_PART:b;table_constraints|@C TABLE_SCHEMA TABLE_NAME \
CONSTRAINT_TYPE:32;key_column_usage|@C @T COLUMN_NAME ORDINAL_POSITION:i REFERENCED_TABLE_SCHEMA \
REFERENCED_TABLE_NAME REFERENCED_COLUMN_NAME;referential_constraints|@C UNIQUE_CONSTRAINT_NAME \
UPDATE_RULE:32 DELETE_RULE:32 TABLE_NAME REFERENCED_TABLE_NAME;schemata|CATALOG_NAME SCHEMA_NAME \
DEFAULT_CHARACTER_SET_NAME:32 DEFAULT_COLLATION_NAME;views|@T VIEW_DEFINITION:t IS_UPDATABLE:8;\
triggers|TRIGGER_CATALOG TRIGGER_SCHEMA TRIGGER_NAME EVENT_MANIPULATION:16 EVENT_OBJECT_SCHEMA \
EVENT_OBJECT_TABLE ACTION_STATEMENT:t ACTION_TIMING:16;engines|ENGINE:32 SUPPORT:16 COMMENT:255 \
TRANSACTIONS:8 XA:8 SAVEPOINTS:8;check_constraints|@C CHECK_CLAUSE:t;\
processlist|ID:b USER HOST DB COMMAND TIME:b STATE INFO:t TRACE_ID PEAK_MEM_BYTES:b;\
statement_stats|DIGEST TEMPLATE_SQL:t TENANT DATABASE_NAME CALLS:b ERRORS:b SLOW_COUNT:b \
TOTAL_MS:d AVG_MS:d MIN_MS:d MAX_MS:d P95_MS:d P99_MS:d ROWS_TOTAL:b LAST_SEEN_UNIX_MS:b LAST_TRACE_ID";
trait D { fn d(self) -> Dt; }
macro_rules! id { ($($t:ty => $s:ident $e:expr;)*) => { $(impl D for $t { fn d($s) -> Dt { $e } })* }; }
id! { &str => self Dt::String(self.into()); String => self Dt::String(self); &String => self Dt::String(self.clone()); i64 => self Dt::Int64(self); f64 => self Dt::Float64(self); }
impl<T: D> D for Option<T> { fn d(self) -> Dt { self.map_or(Dt::Null, D::d) } }
macro_rules! drow { ($($e:expr),* $(,)?) => { vec![$(D::d($e)),*] }; }
fn up(v: impl std::fmt::Debug) -> String { format!("{v:?}").to_ascii_uppercase() }
fn show_out(spec: &str, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    fn f(s: &str) -> (&str, &str) { s.split_once(':').unwrap_or((s, "VARCHAR")) }
    simple_out(spec.split_whitespace().map(f).collect(), rows, lsn)
}
pub(crate) fn simple_out(cols: Vec<(&str, &str)>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    let mut out = ExecutionOutput::empty_ok(lsn); let mk = |(n, t): (&str, &str)| simpledb_common::ColumnMeta { name: n.into(), data_type: t.into() };
    out.columns = cols.into_iter().map(mk).collect(); (out.rows = rows, out).1
}
pub fn match_show_like(val: &str, pat: Option<&str>) -> bool { pat.is_none_or(|p| sql_like_match(val, p, true)) }
pub fn extract_show_like_pattern(filter: &Option<ShowStatementFilter>) -> Option<String> {
    match filter { Some(ShowStatementFilter::Like(s) | ShowStatementFilter::ILike(s)) => Some(s.clone()), _ => None }
}
pub fn apply_show_where(mut out: ExecutionOutput, filter: Option<&ShowStatementFilter>) -> DbResult<ExecutionOutput> {
    let Some(ShowStatementFilter::Where(expr)) = filter else { return Ok(out); };
    let scope = crate::expr::RowScope {
        bindings: out.columns.iter().enumerate().map(|(i, c)| crate::expr::ColumnBinding {
            table_alias: None, col_name: c.name.clone(), index: i, collation: simpledb_common::Collation::MysqlGeneralCi,
        }).collect(),
    };
    let mut kept = Vec::with_capacity(out.rows.len());
    for row in out.rows {
        if crate::expr::eval_predicate(expr, &row, &scope)? { kept.push(row); }
    }
    out.rows = kept;
    Ok(out)
}
pub fn col_key_and_extra(t: &TableSchema, c: &ColumnDef) -> (&'static str, String) {
    let eq = |n: &str| n.eq_ignore_ascii_case(&c.name); let c0 = |i: &IndexDef| i.state == Ready && i.columns.first().is_some_and(|x| eq(x));
    let pri = !t.has_implicit_rowid && t.primary_key.iter().any(|p| eq(p)); let u1 = |i: &IndexDef| c0(i) && i.is_unique && i.columns.len() == 1;
    let ks = [pri, t.indexes.iter().any(u1), t.indexes.iter().any(c0)]; let key = ["PRI", "UNI", "MUL", ""][ks.iter().position(|&b| b).unwrap_or(3)];
    let extra = match (c.on_update_precision, c.auto_increment, &c.generated) {
        (Some(p), _, _) => format!("on update CURRENT_TIMESTAMP({p})"), (_, true, _) => "auto_increment".into(),
        (_, _, Some(g)) if g.stored => "STORED GENERATED".into(), (_, _, Some(_)) => "VIRTUAL GENERATED".into(), _ => String::new(),
    }; (key, extra)
}
async fn live_stats(c: &ExecCtx<'_>, t: &TableSchema) -> Option<std::sync::Arc<TableStats>> {
    let (cat, tid) = (c.catalog, c.tenant.tenant_id); (!c.is_as_of).then_some(())?; cat.get_table_stats(tid, t.db_id, t.table_id).await.ok()?
}
fn push_is_row(ctx: &ExecCtx<'_>, rs: &mut Vec<Row>, row: Row) -> DbResult<()> {
    if rs.len() & 63 == 0 { ctx.check_timeout()?; }
    let max = ctx.tenant.quota.max_scan_rows as usize;
    if rs.len() >= max { return Err(E::QueryLimitExceeded(format!("scan exceeded max_scan_rows ({max})"))); }
    ctx.charge_row(&row)?; rs.push(row); Ok(())
}
fn push_idx_rows(ctx: &ExecCtx<'_>, rs: &mut Vec<Row>, t: &TableSchema, st: Option<&TableStats>, db: Option<&str>) -> DbResult<()> {
    let card = |c: &str| st.and_then(|s| s.columns.get(&c.to_ascii_lowercase()));
    let mut add = |nu: i64, n: &str, cs: &[String], it: &str, ex: Option<&str>, descs: &[bool], pfxs: &[Option<u32>]| -> DbResult<()> {
        for i in 0..cs.len().max(1) {
            let c = cs.get(i).map(String::as_str); let cd = c.and_then(card).map_or(0, |x| x.ndv as i64);
            let coll = if descs.get(i).copied().unwrap_or(false) { "D" } else { "A" };
            let sub_part = pfxs.get(i).copied().flatten().map(i64::from);
            let mut r = db.map_or_else(|| drow![&t.name, nu], |d| drow!["def", d, &t.name, nu, d]);
            r.extend(drow![n, i as i64 + 1, c, coll, cd, it, ex]);
            if db.is_some() { r.push(sub_part.map_or(Dt::Null, Dt::Int64)); }
            push_is_row(ctx, rs, r)?;
        }
        Ok(())
    }; if !t.has_implicit_rowid && !t.primary_key.is_empty() { add(0, "PRIMARY", &t.primary_key, "BTREE", None, &[], &[])?; }
    for x in t.indexes.iter().filter(|i| i.state == Ready) {
        let (it, ex) = match &x.kind {
            IndexKind::BTree => ("BTREE", None), IndexKind::Functional { expr_sql } => ("BTREE", Some(expr_sql.as_str())),
            IndexKind::MultiValued { expr_sql, .. } => ("MULTIVALUED", Some(expr_sql.as_str())), IndexKind::Inverted(_) => ("INVERTED", None),
        }; add(i64::from(!x.is_unique), &x.name, &x.columns, it, ex, &x.col_desc, &x.prefix_lens)?;
    }
    Ok(())
}
pub async fn load_information_schema_table(
    ctx: &ExecCtx<'_>, tx: Option<&Transaction>, table_name: &str, alias: Option<&str>,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>)> {
    let (lo, mut rs) = (table_name.to_ascii_lowercase(), Vec::new()); let k = format!("{lo}|");
    let hit = SP.split(';').enumerate().find(|(_, s)| s.starts_with(&k));
    let (idx, sp) = hit.ok_or_else(|| E::TableNotFound(format!("information_schema.{lo}")))?; let (ten, cat) = (ctx.tenant, ctx.catalog);
    let (tid, lsn) = (ten.tenant_id, ctx.catalog_lsn(tx)); let vis = |d: &str, n: &str| ten.can_see_table(d, n);
    let mut dbs = cat.list_databases_at(tid, tx, lsn).await?; dbs.retain(|d| ten.can_see_database(&d.name));
    let mut tables = Vec::new(); for d in if idx < 6 || idx == 10 { &dbs[..] } else { &[] } {
        ctx.check_timeout()?; for t in cat.list_tables_at(tid, &d.name, tx, lsn).await? {
            let _ = (crate::dist_plan::check_not_internal_gidx(&t.name).is_ok() && vis(&d.name, &t.name)).then(|| tables.push((d.name.as_str(), t)));
        }
    }
    for (d, t) in tables {
        ctx.check_timeout()?; match idx {
            0 => {
                let n = live_stats(ctx, &t).await.map_or(0, |s| s.row_count as i64);
                let (c, m) = (t.default_collation.sql_name(), n.saturating_mul(128));
                let ai = if t.has_visible_auto_increment() {
                    cat.show_next_auto_increment(tid, t.table_id, tx, ctx.catalog_as_of()).await.ok().map(|v| v as i64)
                } else { None };
                let ct_ts = if t.created_at_unix > 0 { Dt::Timestamp((t.created_at_unix as i64).saturating_mul(1_000_000)) } else { Dt::Null };
                let mut r = drow!["def", d, t.name, "BASE TABLE", ENG, n, m, c, ai];
                r.push(ct_ts);
                r.push(Dt::String(t.comment.clone().unwrap_or_default()));
                push_is_row(ctx, &mut rs, r)?;
            }
            1 => {
                for (i, (_, c)) in t.visible_columns().into_iter().enumerate() {
                    let ((k, ex), s) = (col_key_and_extra(&t, c), c.sql_type()); let b = s.split(['(', ' ']).next().unwrap().to_ascii_lowercase();
                    let nul = if c.nullable { "YES" } else { "NO" }; let ge = c.generated.as_ref().map_or("", |g| g.expr_sql.as_str());
                    let (char_max, num_p, num_s, dt_p, cs_name) = match &c.data_type {
                        DataType::Varchar(n) => (n.map(i64::from), None, None, None, Some("utf8mb4")),
                        DataType::Text => (Some(65535), None, None, None, Some("utf8mb4")),
                        DataType::Enum(ms) => (ms.iter().map(|m| m.chars().count() as i64).max(), None, None, None, Some("utf8mb4")),
                        DataType::TinyInt | DataType::UnsignedTinyInt => (None, Some(3), Some(0), None, None),
                        DataType::SmallInt | DataType::UnsignedSmallInt => (None, Some(5), Some(0), None, None),
                        DataType::Int | DataType::UnsignedInt => (None, Some(10), Some(0), None, None),
                        DataType::BigInt | DataType::UnsignedBigInt => (None, Some(19), Some(0), None, None),
                        DataType::Float => (None, Some(12), None, None, None),
                        DataType::Double => (None, Some(22), None, None, None),
                        DataType::Decimal { precision, scale } => (None, Some(*precision as i64), Some(*scale as i64), None, None),
                        DataType::Bit(m) => (None, Some(*m as i64), None, None, None),
                        DataType::Year => (None, Some(4), Some(0), None, None),
                        DataType::DateTime | DataType::Timestamp | DataType::Time => (None, None, None, Some(0), None),
                        DataType::DateTimeFsp(p) | DataType::TimestampFsp(p) | DataType::TimeFsp(p) => (None, None, None, Some(*p as i64), None),
                        _ => (None, None, None, None, None),
                    };
                    let mut r = drow!["def", d, &t.name, &c.name, i as i64 + 1]; r.extend(drow![c.default_expr_sql.as_deref(), nul, b, s]);
                    r.extend(drow![k, ex, c.collation_name(), ge, char_max, num_p, num_s, dt_p, cs_name, c.comment.as_deref().unwrap_or("")]);
                    push_is_row(ctx, &mut rs, r)?;
                }
            }
            2 => push_idx_rows(ctx, &mut rs, &t, live_stats(ctx, &t).await.as_deref(), Some(d))?, 3 | 4 => {
                let kcu = idx == 4; let mut add = |kn: &str,
                               k: &str, cs: &[String], rf: Option<(&str, &[String])>| -> DbResult<()> {
                    if !kcu { return push_is_row(ctx, &mut rs, drow!["def", d, kn, d, &t.name, k]); }
                    for (i, c) in cs.iter().enumerate() {
                        let mut r = drow!["def", d, kn, "def", d, &t.name, c, i as i64 + 1];
                        r.extend(rf.map(|(rt, rc)| drow![d, rt, rc.get(i)]).unwrap_or_else(|| drow![N, N, N])); push_is_row(ctx, &mut rs, r)?;
                    }
                    Ok(())
                }; if !t.has_implicit_rowid && !t.primary_key.is_empty() { add("PRIMARY", "PRIMARY KEY", &t.primary_key, None)?; }
                for i in t.indexes.iter().filter(|i| i.is_unique && i.state == Ready) { add(&i.name, "UNIQUE", &i.columns, None)?; }
                for f in t.foreign_keys.iter().filter(|f| vis(d, &f.ref_table)) {
                    add(&f.name, "FOREIGN KEY", &f.columns, Some((f.ref_table.as_str(), f.ref_columns.as_slice())))?;
                }
                if !kcu { for c in &t.check_constraints { add(&c.name, "CHECK", &[], None)?; } }
            }
            5 => {
                for f in t.foreign_keys.iter().filter(|f| vis(d, &f.ref_table)) {
                    let (u, dl, r) = (f.on_update.sql_name(), f.on_delete.sql_name(), &f.ref_table);
                    push_is_row(ctx, &mut rs, drow!["def", d, &f.name, "PRIMARY", u, dl, &t.name, r])?;
                }
            }
            10 => {
                for ck in &t.check_constraints {
                    push_is_row(ctx, &mut rs, drow!["def", d, &ck.name, &ck.expr_sql])?;
                }
            }
            _ => {}
        }
    }
    for db in &dbs {
        ctx.check_timeout()?; let d = db.name.as_str(); match idx {
            6 => push_is_row(ctx, &mut rs, drow!["def", d, "utf8mb4", "utf8mb4_general_ci"])?, 0 | 7 => {
                for v in cat.list_views_at(tid, d, tx, lsn).await? {
                    match (vis(d, &v.name), idx) {
                        (true, 0) => push_is_row(ctx, &mut rs, drow!["def", d, v.name, "VIEW", N, 0i64, 0i64, N, Option::<i64>::None, Option::<i64>::None, "VIEW"])?,
                        (true, _) => { push_is_row(ctx, &mut rs, drow!["def", d, v.name, v.query_sql, "NO"])? }
                        _ => {}
                    }
                }
            }
            8 => {
                for r in cat.list_triggers_at(tid, d, tx, lsn).await? {
                    if vis(d, &r.table_name) {
                        let (e, t) = (up(r.event), up(r.timing));
                        push_is_row(ctx, &mut rs, drow!["def", d, r.name, e, d, r.table_name, r.body_sql, t])?;
                    }
                }
            }
            _ => {}
        }
    }
    let desc = "Cloud-Native S3/Multi-Cloud Multi-Level LSM MVCC Engine";
    if idx == 9 { push_is_row(ctx, &mut rs, drow![ENG, "DEFAULT", desc, "YES", "NO", "YES"])?; }
    if idx == 11
        && let Some(reg) = ctx.active_queries
    {
        let is_admin = ten.is_tenant_admin();
        for q in reg.list(Some(tid)) {
            if !is_admin && q.principal != ten.principal { continue; }
            push_is_row(
                ctx,
                &mut rs,
                drow![
                    q.query_id as i64,
                    q.principal,
                    q.tenant,
                    q.database,
                    "Query",
                    (q.elapsed_ms / 1000) as i64,
                    q.state,
                    q.sql,
                    q.trace_id,
                    q.peak_mem_bytes as i64
                ],
            )?;
        }
    }
    if idx == 12
        && let Some(prov) = ctx.statement_stats
    {
        let is_admin = ten.is_tenant_admin();
        for st in prov.snapshot(Some(&ten.tenant_slug), 512) {
            if !is_admin && !ten.can_see_database(&st.database) { continue; }
            push_is_row(
                ctx,
                &mut rs,
                drow![
                    st.digest,
                    st.template_sql,
                    st.tenant,
                    st.database,
                    st.calls as i64,
                    st.errors as i64,
                    st.slow_count as i64,
                    st.total_ms,
                    st.avg_ms,
                    st.min_ms,
                    st.max_ms,
                    st.p95_ms,
                    st.p99_ms,
                    st.rows_total as i64,
                    st.last_seen_unix_ms as i64,
                    st.last_trace_id
                ],
            )?;
        }
    }
    let s = sp[k.len()..].replace("@T", "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME");
    let s = s.replace("@C", "CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME"); let (mut ps, mut ts) = (Vec::new(), Vec::new());
    for c in s.split_whitespace() {
        let (n, w) = c.split_once(':').unwrap_or((c, "64")); ps.push((n.into(), Collation::Utf8mb4GeneralCi));
        ts.push(match w { "i" => DataType::Int, "b" => DataType::BigInt, "d" => DataType::Double, "t" => DataType::Text, "ts" => DataType::Timestamp, w => DataType::Varchar(Some(w.parse().unwrap())) });
    }
    let sc = RowScope::from_names_with_collations(Some(alias.unwrap_or(table_name).into()), &ps); Ok((rs, sc, ts))
}
pub async fn execute_show_indexes(
    ctx: &ExecCtx<'_>, tx: Option<&Transaction>, table: &str, db_opt: Option<&str>, lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let (db, t) = (db_opt.unwrap_or(ctx.database), ctx.tenant); let (tid, cl, mut rows) = (t.tenant_id, ctx.catalog_lsn(tx), Vec::new());
    t.check_privilege(db, Some(table), simpledb_common::Privilege::Select)?;
    if let Some(s) = crate::session::get_temp_table_schema(db, table) {
        push_idx_rows(ctx, &mut rows, &s, None, None)?;
    } else {
        let s = ctx.catalog.get_table_at(tid, db, table, tx, cl).await?.ok_or_else(|| E::TableNotFound(table.into()))?;
        push_idx_rows(ctx, &mut rows, &s, live_stats(ctx, &s).await.as_deref(), None)?;
    }
    let cols = "Table Non_unique:INT Key_name Seq_in_index:INT Column_name Collation \
                Cardinality:BIGINT Index_type Expression:TEXT";
    Ok(show_out(cols, rows, lsn))
}
fn db_vis<'a>(c: &'a ExecCtx<'_>, d: Option<&'a str>) -> DbResult<&'a str> {
    let db = d.unwrap_or(c.database); let e = || E::Forbidden(format!("access denied to database '{db}'"));
    c.tenant.can_see_database(db).then_some(db).ok_or_else(e)
}
pub async fn execute_show_table_status(
    ctx: &ExecCtx<'_>, tx: Option<&Transaction>, db_opt: Option<&str>, like: Option<&str>, lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let (db, tid) = (db_vis(ctx, db_opt)?, ctx.tenant.tenant_id); let (cl, mut rows) = (ctx.catalog_lsn(tx), Vec::new());
    for t in ctx.catalog.list_tables_at(tid, db, tx, cl).await? {
        if crate::dist_plan::check_not_internal_gidx(&t.name).is_ok() && ctx.tenant.can_see_table(db, &t.name) && match_show_like(&t.name, like)
        {
            ctx.catalog.table_locks.check(tid, db, &t.name, false)?; let u = crate::table_data::usage(ctx, tx, t.table_id).await?;
            let (u, c) = (u.as_ref(), t.default_collation.sql_name());
            let (nr, dl, il) = (u.map(|u| u.rows), u.map(|u| u.data), u.map(|u| u.indexes));
            let avg = u.map(|u| u.data.checked_div(u.rows).unwrap_or(0)); rows.push(drow![t.name, ENG, nr, dl, c, il, avg]);
        }
    }
    let cols = "Name Engine Rows:BIGINT Data_length:BIGINT Collation \
                Index_length:BIGINT Avg_row_length:BIGINT";
    Ok(show_out(cols, rows, lsn))
}
pub async fn execute_show_triggers(
    ctx: &ExecCtx<'_>, tx: Option<&Transaction>, db_opt: Option<&str>, like: Option<&str>, lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let (db, tid) = (db_vis(ctx, db_opt)?, ctx.tenant.tenant_id); let (cl, mut rows) = (ctx.catalog_lsn(tx), Vec::new());
    for r in ctx.catalog.list_triggers_at(tid, db, tx, cl).await? {
        if ctx.tenant.can_see_table(db, &r.table_name) && match_show_like(&r.table_name, like) {
            let (e, t) = (up(r.event), up(r.timing)); rows.push(drow![r.name, e, r.table_name, r.body_sql, t]);
        }
    }
    Ok(show_out("Trigger Event Table Statement:TEXT Timing", rows, lsn))
}
fn kv_zip<T: ToString>(names: &str, vals: &[T], like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let mut rows = Vec::new();
    for (k, v) in names.split_whitespace().zip(vals) { let _ = match_show_like(k, like).then(|| rows.push(drow![k, v.to_string()])); }
    show_out("Variable_name Value", rows, lsn)
}
pub fn execute_show_variables(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let (q, cs) = (&ctx.tenant.quota, CONNECTION_CHARSET); let (co, e) = (Collation::MysqlGeneralCi.sql_name(), q.max_scan_rows);
    let (a, b) = (q.max_query_timeout_ms, q.max_query_memory_bytes); let (c, m) = (q.max_tenant_memory_bytes, crate::session::sql_mode());
    let d = "SimpleDB Cloud-Native OLTP SQL & JSON Database"; let h = [MYSQL_VERSION, d, cs, cs, cs, cs, co, co];
    let mut v: Vec<String> = h.map(Into::into).into(); v.extend(["REPEATABLE-READ".into(), "ON".into(), m]);
    v.extend([a, b, c, e].map(|x| x.to_string())); v.extend(["1".into(), "UTC".into()]); kv_zip(VAR_NAMES, &v, like, lsn)
}
pub fn execute_show_processlist(ctx: &ExecCtx<'_>, full: bool, lsn: Lsn) -> ExecutionOutput {
    let mut rows = Vec::new();
    if let Some(reg) = ctx.active_queries {
        let is_admin = ctx.tenant.is_tenant_admin();
        for q in reg.list(Some(ctx.tenant.tenant_id)) {
            if !is_admin && q.principal != ctx.tenant.principal { continue; }
            let info = if full {
                q.sql
            } else {
                q.sql.chars().take(100).collect()
            };
            rows.push(drow![
                q.query_id as i64,
                q.principal,
                q.tenant,
                q.database,
                "Query",
                (q.elapsed_ms / 1000) as i64,
                q.state,
                info,
                q.trace_id,
                q.peak_mem_bytes as i64
            ]);
        }
    }
    show_out(
        "Id:BIGINT User Host db Command Time:BIGINT State Info:TEXT Trace_id Peak_mem_bytes:BIGINT",
        rows,
        lsn,
    )
}
pub fn execute_show_status(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    if !ctx.tenant.is_tenant_admin() {
        let active_q = ctx.active_queries.map_or(0, |r| {
            r.list(Some(ctx.tenant.tenant_id))
                .into_iter()
                .filter(|q| q.principal == ctx.tenant.principal)
                .count() as u64
        });
        return kv_zip("Active_queries", &[active_q], like, lsn);
    }
    let s = ctx.engine.metrics_snapshot(); let (vl, dl, we) = (s.visible_lsn, s.durable_lsn, s.writer_epoch);
    let (mi, m) = (s.manifest_id, s.active_memtable_bytes as u64); let (l0, l1) = (s.l0_sst_count as u64, s.l1_sst_count as u64);
    let (l2, gc) = (s.l2_plus_sst_count as u64, s.group_commit_batches); let (gt, o) = (s.group_commit_txns, &s.object_store);
    let (g, p) = (o.gets, o.puts + o.conditional_puts);
    let active_q = ctx.active_queries.map_or(0, |r| r.active_count() as u64);
    let v = [
        vl, dl, we, mi, m, l0, l1, l2, gc, gt, g, p,
        s.cache.block_hits_l1, s.cache.block_hits_l2, s.cache.block_misses,
        s.scan_amp.range_scans_total, s.scan_amp.mvcc_versions_skipped,
        ctx.active_txns as u64, active_q,
        ctx.lock_mgr.held_entry_count() as u64, ctx.lock_mgr.deadlocks_total(),
        ctx.plan_cache_stats.0, ctx.plan_cache_stats.1,
    ];
    kv_zip(STATUS_NAMES, &v, like, lsn)
}
