use crate::executor::{ExecCtx, ExecutionOutput};
use crate::expr::{RowScope, sql_like_match};
use simpledb_catalog::{ColumnDef, IndexDef, IndexKind, IndexState::Ready, TableSchema, TableStats};
use simpledb_common::{
    Collation, DataType, Datum as Dt, DbError as E, DbResult, Lsn, Privilege, Row, TenantContext,
    codec, is_rbac_wildcard,
};
use simpledb_txn::Transaction;
use sqlparser::ast::ShowStatementFilter;
use std::collections::HashMap;

pub(crate) const CONNECTION_CHARSET: &str = "utf8mb4";
pub(crate) const MYSQL_VERSION: &str = concat!("8.4.4-SimpleDB-", env!("CARGO_PKG_VERSION"));
const ENG: &str = "SimpleDB-LSM";
const N: Option<&str> = None;

/// Supported MySQL character sets: `(Charset, Description, Default collation, Maxlen)`.
const CHARSETS: &[(&str, &str, &str, i64)] = &[
    ("utf8mb4", "UTF-8 Unicode", "utf8mb4_general_ci", 4),
    ("utf8mb3", "UTF-8 Unicode", "utf8mb3_general_ci", 3),
    ("latin1", "cp1252 West European", "latin1_swedish_ci", 1),
    ("ascii", "US ASCII", "ascii_general_ci", 1),
    ("binary", "Binary pseudo charset", "binary", 1),
    ("gbk", "GBK Simplified Chinese", "gbk_chinese_ci", 2),
];

/// Supported MySQL collations: `(Collation, Charset, Id, IsDefault, Compiled, Sortlen, PadAttribute)`.
fn collation_catalog_rows() -> Vec<(&'static str, &'static str, i64, &'static str, &'static str, i64, &'static str)> {
    const ALL_COLLATIONS: &[(Collation, bool, i64)] = &[
        (Collation::MysqlGeneralCi, true, 1),
        (Collation::Utf8mb4GeneralCi, false, 0),
        (Collation::Utf8mb40900AsCi, false, 0),
        (Collation::Utf8mb40900AsCs, false, 0),
        (Collation::Utf8mb4Bin, false, 1),
        (Collation::MysqlBin, false, 1),
        (Collation::Utf8mb4UnicodeCi, false, 8),
        (Collation::Utf8mb4Unicode520Ci, false, 8),
        (Collation::Utf8mb3GeneralCi, true, 1),
        (Collation::Utf8mb3Bin, false, 1),
        (Collation::Utf8mb3UnicodeCi, false, 8),
        (Collation::Utf8mb3Unicode520Ci, false, 8),
        (Collation::Latin1SwedishCi, true, 1),
        (Collation::Latin1GeneralCi, false, 1),
        (Collation::Latin1GeneralCs, false, 1),
        (Collation::Latin1Bin, false, 1),
        (Collation::AsciiGeneralCi, true, 1),
        (Collation::AsciiBin, false, 1),
        (Collation::Binary, true, 1),
        (Collation::GbkChineseCi, true, 1),
        (Collation::GbkBin, false, 1),
    ];
    ALL_COLLATIONS
        .iter()
        .map(|&(c, is_def, sortlen)| {
            (
                c.sql_name(),
                c.charset(),
                i64::from(c.id()),
                if is_def { "Yes" } else { "" },
                "Yes",
                sortlen,
                if c.pad_space() { "PAD SPACE" } else { "NO PAD" },
            )
        })
        .collect()
}

/// Return the exact `(column_name, DataType, Collation)` schema for any of the 25 real
/// `INFORMATION_SCHEMA` tables, or `None` if `table_name` does not exist.
pub(crate) fn information_schema_columns(
    table_name: &str,
) -> Option<Vec<(String, DataType, Collation)>> {
    let lo = table_name.to_ascii_lowercase();
    let k = format!("{lo}|");
    let sp = SP.split(';').find(|s| s.starts_with(&k))?;
    let s = sp[k.len()..].replace("@T", "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME");
    let s = s.replace("@C", "CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME");
    let mut out = Vec::new();
    for c in s.split_whitespace() {
        let (n, w) = c.split_once(':').unwrap_or((c, "64"));
        let dt = match w {
            "i" => DataType::Int,
            "b" => DataType::BigInt,
            "d" => DataType::Double,
            "t" => DataType::Text,
            "ts" => DataType::Timestamp,
            w => DataType::Varchar(Some(w.parse().unwrap_or(64))),
        };
        let coll = match dt {
            DataType::Varchar(_) | DataType::Text => crate::session::DEFAULT_UTF8MB4_COLLATION,
            _ => Collation::Binary,
        };
        out.push((n.to_owned(), dt, coll));
    }
    Some(out)
}

/// Compute authentic MySQL column `PRIVILEGES` string (`select,insert,update,references`)
/// from the caller's actual `TenantContext` grants on `(db, table)`.
pub(crate) fn format_column_privileges(tenant: &TenantContext, db: &str, table: &str) -> String {
    let mut parts = Vec::with_capacity(4);
    if tenant.check_privilege(db, Some(table), Privilege::Select).is_ok() {
        parts.push("select");
    }
    if tenant.check_privilege(db, Some(table), Privilege::Insert).is_ok() {
        parts.push("insert");
    }
    if tenant.check_privilege(db, Some(table), Privilege::Update).is_ok() {
        parts.push("update");
    }
    if tenant.check_privilege(db, Some(table), Privilege::Ddl).is_ok() {
        parts.push("references");
    }
    parts.join(",")
}

fn charset_max_bytes(cs: &str) -> i64 {
    match cs {
        "utf8mb4" => 4,
        "utf8mb3" | "utf8" => 3,
        "gbk" => 2,
        _ => 1,
    }
}

const STATUS_NAMES: &str = "Visible_lsn Durable_lsn Writer_epoch Manifest_id Active_memtable_bytes \
L0_sst_count L1_sst_count L2_plus_sst_count Group_commit_batches Group_commit_txns \
Object_store_gets Object_store_puts Block_cache_hits_l1 Block_cache_hits_l2 Block_cache_misses \
Scan_range_total Scan_mvcc_versions_skipped Active_txns Active_queries Held_locks Deadlocks_total \
Plan_cache_hits Plan_cache_misses";

/// Complete MySQL 8.0 / 8.4 `INFORMATION_SCHEMA` table schemas.
const SP: &str = "\
tables|@T TABLE_TYPE:32 ENGINE:32 VERSION:b ROW_FORMAT:32 TABLE_ROWS:b AVG_ROW_LENGTH:b \
DATA_LENGTH:b MAX_DATA_LENGTH:b INDEX_LENGTH:b DATA_FREE:b AUTO_INCREMENT:b CREATE_TIME:ts \
UPDATE_TIME:ts CHECK_TIME:ts TABLE_COLLATION CHECKSUM:b CREATE_OPTIONS:255 TABLE_COMMENT:255;\
columns|@T COLUMN_NAME ORDINAL_POSITION:i COLUMN_DEFAULT:t IS_NULLABLE:8 DATA_TYPE \
CHARACTER_MAXIMUM_LENGTH:b CHARACTER_OCTET_LENGTH:b NUMERIC_PRECISION:b NUMERIC_SCALE:b \
DATETIME_PRECISION:b CHARACTER_SET_NAME:32 COLLATION_NAME COLUMN_TYPE:128 COLUMN_KEY:8 EXTRA \
PRIVILEGES:128 COLUMN_COMMENT:255 GENERATION_EXPRESSION:t SRS_ID:b;\
statistics|@T NON_UNIQUE:i INDEX_SCHEMA INDEX_NAME SEQ_IN_INDEX:i COLUMN_NAME COLLATION:4 \
CARDINALITY:b SUB_PART:b PACKED:32 NULLABLE:8 INDEX_TYPE:32 COMMENT:16 INDEX_COMMENT:255 \
IS_VISIBLE:8 EXPRESSION:t;\
table_constraints|@C TABLE_SCHEMA TABLE_NAME CONSTRAINT_TYPE:32 ENFORCED:8;\
key_column_usage|@C @T COLUMN_NAME ORDINAL_POSITION:i POSITION_IN_UNIQUE_CONSTRAINT:i \
REFERENCED_TABLE_SCHEMA REFERENCED_TABLE_NAME REFERENCED_COLUMN_NAME;\
referential_constraints|@C UNIQUE_CONSTRAINT_CATALOG UNIQUE_CONSTRAINT_SCHEMA \
UNIQUE_CONSTRAINT_NAME MATCH_OPTION:32 UPDATE_RULE:32 DELETE_RULE:32 TABLE_NAME REFERENCED_TABLE_NAME;\
schemata|CATALOG_NAME SCHEMA_NAME DEFAULT_CHARACTER_SET_NAME:32 DEFAULT_COLLATION_NAME \
SQL_PATH:64 DEFAULT_ENCRYPTION:8;\
views|@T VIEW_DEFINITION:t CHECK_OPTION:16 IS_UPDATABLE:8 DEFINER:128 SECURITY_TYPE:16 \
CHARACTER_SET_CLIENT:32 COLLATION_CONNECTION:64;\
triggers|TRIGGER_CATALOG TRIGGER_SCHEMA TRIGGER_NAME EVENT_MANIPULATION:16 EVENT_OBJECT_CATALOG \
EVENT_OBJECT_SCHEMA EVENT_OBJECT_TABLE ACTION_ORDER:i ACTION_CONDITION:t ACTION_STATEMENT:t \
ACTION_ORIENTATION:16 ACTION_TIMING:16 ACTION_REFERENCE_OLD_TABLE:64 ACTION_REFERENCE_NEW_TABLE:64 \
ACTION_REFERENCE_OLD_ROW:8 ACTION_REFERENCE_NEW_ROW:8 CREATED:ts SQL_MODE:255 DEFINER:128 \
CHARACTER_SET_CLIENT:32 COLLATION_CONNECTION:64 DATABASE_COLLATION:64;\
engines|ENGINE:32 SUPPORT:16 COMMENT:255 TRANSACTIONS:8 XA:8 SAVEPOINTS:8;\
check_constraints|@C CHECK_CLAUSE:t;\
processlist|ID:b USER HOST DB COMMAND TIME:b STATE INFO:t;\
statement_stats|DIGEST TEMPLATE_SQL:t TENANT DATABASE_NAME CALLS:b ERRORS:b SLOW_COUNT:b \
TOTAL_MS:d AVG_MS:d MIN_MS:d MAX_MS:d P95_MS:d P99_MS:d ROWS_TOTAL:b LAST_SEEN_UNIX_MS:b LAST_TRACE_ID;\
partitions|@T PARTITION_NAME SUBPARTITION_NAME PARTITION_ORDINAL_POSITION:i \
SUBPARTITION_ORDINAL_POSITION:i PARTITION_METHOD:32 SUBPARTITION_METHOD:32 \
PARTITION_EXPRESSION:t SUBPARTITION_EXPRESSION:t PARTITION_DESCRIPTION:t TABLE_ROWS:b \
AVG_ROW_LENGTH:b DATA_LENGTH:b MAX_DATA_LENGTH:b INDEX_LENGTH:b DATA_FREE:b CREATE_TIME:ts \
UPDATE_TIME:ts CHECK_TIME:ts CHECKSUM:b PARTITION_COMMENT:255 NODEGROUP:64 TABLESPACE_NAME:64;\
character_sets|CHARACTER_SET_NAME:32 DEFAULT_COLLATE_NAME:64 DESCRIPTION:128 MAXLEN:i;\
collations|COLLATION_NAME:64 CHARACTER_SET_NAME:32 ID:b IS_DEFAULT:8 IS_COMPILED:8 SORTLEN:i PAD_ATTRIBUTE:16;\
collation_character_set_applicability|COLLATION_NAME:64 CHARACTER_SET_NAME:32;\
user_privileges|GRANTEE:128 TABLE_CATALOG PRIVILEGE_TYPE:64 IS_GRANTABLE:8;\
schema_privileges|GRANTEE:128 TABLE_CATALOG TABLE_SCHEMA PRIVILEGE_TYPE:64 IS_GRANTABLE:8;\
table_privileges|GRANTEE:128 TABLE_CATALOG TABLE_SCHEMA TABLE_NAME PRIVILEGE_TYPE:64 IS_GRANTABLE:8;\
routines|SPECIFIC_NAME ROUTINE_CATALOG ROUTINE_SCHEMA ROUTINE_NAME ROUTINE_TYPE:32 DATA_TYPE:64 \
CHARACTER_MAXIMUM_LENGTH:b CHARACTER_OCTET_LENGTH:b NUMERIC_PRECISION:b NUMERIC_SCALE:b \
DATETIME_PRECISION:b CHARACTER_SET_NAME:32 COLLATION_NAME:64 DTD_IDENTIFIER:t ROUTINE_BODY:16 \
ROUTINE_DEFINITION:t EXTERNAL_NAME:64 EXTERNAL_LANGUAGE:32 PARAMETER_STYLE:16 IS_DETERMINISTIC:8 \
SQL_DATA_ACCESS:32 SQL_PATH:64 SECURITY_TYPE:16 CREATED:ts LAST_ALTERED:ts SQL_MODE:255 \
ROUTINE_COMMENT:t DEFINER:128 CHARACTER_SET_CLIENT:32 COLLATION_CONNECTION:64 DATABASE_COLLATION:64;\
parameters|SPECIFIC_CATALOG SPECIFIC_SCHEMA SPECIFIC_NAME ORDINAL_POSITION:i PARAMETER_MODE:16 \
PARAMETER_NAME:64 DATA_TYPE:64 CHARACTER_MAXIMUM_LENGTH:b CHARACTER_OCTET_LENGTH:b \
NUMERIC_PRECISION:b NUMERIC_SCALE:b DATETIME_PRECISION:b CHARACTER_SET_NAME:32 COLLATION_NAME:64 \
DTD_IDENTIFIER:t ROUTINE_TYPE:32;\
events|EVENT_CATALOG EVENT_SCHEMA EVENT_NAME DEFINER:128 TIME_ZONE:64 EVENT_BODY:16 \
EVENT_DEFINITION:t EVENT_TYPE:16 EXECUTE_AT:ts INTERVAL_VALUE:64 INTERVAL_FIELD:32 SQL_MODE:255 \
STARTS:ts ENDS:ts STATUS:32 ON_COMPLETION:32 CREATED:ts LAST_ALTERED:ts LAST_EXECUTED:ts \
EVENT_COMMENT:255 ORIGINATOR:b CHARACTER_SET_CLIENT:32 COLLATION_CONNECTION:64 DATABASE_COLLATION:64;\
files|FILE_ID:b FILE_NAME:255 FILE_TYPE:32 TABLESPACE_NAME:64 @T LOGFILE_GROUP_NAME:64 \
LOGFILE_GROUP_NUMBER:b ENGINE:32 FULLTEXT_KEYS:64 DELETED_ROWS:b UPDATE_COUNT:b FREE_EXTENTS:b \
TOTAL_EXTENTS:b EXTENT_SIZE:b INITIAL_SIZE:b MAXIMUM_SIZE:b AUTOEXTEND_SIZE:b CREATION_TIME:ts \
LAST_UPDATE_TIME:ts LAST_ACCESS_TIME:ts RECOVER_TIME:b TRANSACTION_COUNTER:b VERSION:b \
ROW_FORMAT:32 TABLE_ROWS:b AVG_ROW_LENGTH:b DATA_LENGTH:b MAX_DATA_LENGTH:b INDEX_LENGTH:b \
DATA_FREE:b CREATE_TIME:ts UPDATE_TIME:ts CHECK_TIME:ts CHECKSUM:b STATUS:32 EXTRA:255;\
column_statistics|SCHEMA_NAME TABLE_NAME COLUMN_NAME HISTOGRAM:t";

trait D {
    fn d(self) -> Dt;
}
macro_rules! id {
    ($($t:ty => $s:ident $e:expr;)*) => {
        $(impl D for $t { fn d($s) -> Dt { $e } })*
    };
}
id! {
    &str => self Dt::String(self.into());
    String => self Dt::String(self);
    &String => self Dt::String(self.clone());
    i64 => self Dt::Int64(self);
    f64 => self Dt::Float64(self);
    Dt => self self;
}
impl<T: D> D for Option<T> {
    fn d(self) -> Dt {
        self.map_or(Dt::Null, D::d)
    }
}
macro_rules! drow {
    ($($e:expr),* $(,)?) => { vec![$(D::d($e)),*] };
}

fn up(v: impl std::fmt::Debug) -> String {
    format!("{v:?}").to_ascii_uppercase()
}
fn show_out(spec: &str, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    fn f(s: &str) -> (&str, &str) {
        s.split_once(':').unwrap_or((s, "VARCHAR"))
    }
    simple_out(spec.split_whitespace().map(f).collect(), rows, lsn)
}
pub(crate) fn simple_out(cols: Vec<(&str, &str)>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    let mut out = ExecutionOutput::empty_ok(lsn);
    let mk = |(n, t): (&str, &str)| simpledb_common::ColumnMeta::simple(n, t);
    out.columns = cols.into_iter().map(mk).collect();
    out.rows = rows;
    out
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
pub fn apply_show_where(
    mut out: ExecutionOutput,
    filter: Option<&ShowStatementFilter>,
) -> DbResult<ExecutionOutput> {
    let Some(ShowStatementFilter::Where(expr)) = filter else {
        return Ok(out);
    };
    let scope = crate::expr::RowScope {
        bindings: out
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| crate::expr::ColumnBinding {
                table_alias: None,
                col_name: c.name.clone(),
                index: i,
                collation: simpledb_common::Collation::MysqlGeneralCi,
            })
            .collect(),
    };
    let mut kept = Vec::with_capacity(out.rows.len());
    for row in out.rows {
        if crate::expr::eval_predicate(expr, &row, &scope)? {
            kept.push(row);
        }
    }
    out.rows = kept;
    Ok(out)
}

pub fn col_key_and_extra(t: &TableSchema, c: &ColumnDef) -> (&'static str, String) {
    let eq = |n: &str| n.eq_ignore_ascii_case(&c.name);
    let c0 = |i: &IndexDef| i.state == Ready && i.columns.first().is_some_and(|x| eq(x));
    let pri = !t.has_implicit_rowid && t.primary_key.iter().any(|p| eq(p));
    let u1 = |i: &IndexDef| c0(i) && i.is_unique && i.columns.len() == 1;
    let ks = [pri, t.indexes.iter().any(u1), t.indexes.iter().any(c0)];
    let key = ["PRI", "UNI", "MUL", ""][ks.iter().position(|&b| b).unwrap_or(3)];
    let extra = match (c.on_update_precision, c.auto_increment, &c.generated) {
        (Some(0), _, _) => "on update CURRENT_TIMESTAMP".into(),
        (Some(p), _, _) => format!("on update CURRENT_TIMESTAMP({p})"),
        (_, true, _) => "auto_increment".into(),
        (_, _, Some(g)) if g.stored => "STORED GENERATED".into(),
        (_, _, Some(_)) => "VIRTUAL GENERATED".into(),
        _ => String::new(),
    };
    (key, extra)
}

async fn live_stats(c: &ExecCtx<'_>, t: &TableSchema) -> Option<std::sync::Arc<TableStats>> {
    let (cat, tid) = (c.catalog, c.tenant.tenant_id);
    (!c.is_as_of).then_some(())?;
    cat.get_table_stats(tid, t.db_id, t.table_id).await.ok()?
}

/// Shared real storage usage helper unifying `SHOW TABLE STATUS`, `INFORMATION_SCHEMA.TABLES`,
/// and unpartitioned `INFORMATION_SCHEMA.PARTITIONS`.
/// Returns `(table_rows, avg_row_length, data_length, index_length)`.
async fn table_usage_stats(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    t: &TableSchema,
) -> DbResult<(i64, i64, i64, i64)> {
    if let Some(u) = crate::table_data::usage(ctx, tx, t.table_id).await? {
        let avg = u.data.checked_div(u.rows).unwrap_or(0);
        return Ok((u.rows, avg, u.data, u.indexes));
    }
    let n = live_stats(ctx, t).await.map_or(0, |s| s.row_count as i64);
    Ok((n, 0, 0, 0))
}

/// Compute real per-partition `(table_rows, data_length)` for a locally stored partitioned table
/// by routing visible row keys through `spec.route_pk_bytes`.
async fn local_partition_stats(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    t: &TableSchema,
    spec: &simpledb_catalog::PartitionSpec,
) -> DbResult<HashMap<u32, (u64, u64)>> {
    let pfx = codec::encode_table_row_prefix(ctx.tenant.tenant_id, t.table_id);
    let end = codec::prefix_end(&pfx).unwrap();
    let mut cur = pfx.clone();
    let cap = ctx
        .tenant
        .quota
        .max_query_memory_bytes
        .clamp(64 << 10, 1 << 20) as usize;
    let max_rows = ctx.tenant.quota.max_scan_rows;
    let mut seen = 0u64;
    let mut stats: HashMap<u32, (u64, u64)> = HashMap::new();
    while cur < end {
        ctx.check_timeout()?;
        let page = match tx {
            Some(tx) => {
                tx.scan_at_budgeted(ctx.scoped, &cur, &end, ctx.snapshot_lsn, 512, cap)
                    .await?
            }
            None => {
                ctx.scoped
                    .scan_budgeted(&cur, &end, ctx.snapshot_lsn, 512, cap)
                    .await?
            }
        };
        if page.entries.is_empty() {
            break;
        }
        for (k, v) in &page.entries {
            if seen >= max_rows {
                return Ok(stats);
            }
            seen += 1;
            if k.len() > pfx.len()
                && let Ok(pid) = spec.route_pk_bytes(t, &k[pfx.len()..])
            {
                let e = stats.entry(pid).or_insert((0, 0));
                e.0 += 1;
                e.1 = e.1.saturating_add((k.len() + v.len()) as u64);
            }
        }
        cur = match page.entries.last() {
            Some((k, _)) if page.has_more => [&k[..], &[0u8]].concat().into(),
            _ => end.clone(),
        };
    }
    Ok(stats)
}

type ColTypeIsMetrics = (
    String,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<&'static str>,
    Option<&'static str>,
);

fn col_type_is_metrics(
    dt: &DataType,
    col_type: &str,
    collation: Collation,
) -> ColTypeIsMetrics {
    let base = col_type
        .split(['(', ' '])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let col_cs = collation.charset();
    let mb = charset_max_bytes(col_cs);
    let (char_max, char_oct, num_p, num_s, dt_p, cs_name, coll_name) = match dt {
        DataType::Varchar(n) => {
            let cm = n.map(i64::from);
            let co = cm.map(|v| v.saturating_mul(mb));
            (cm, co, None, None, None, Some(col_cs), Some(collation.sql_name()))
        }
        DataType::Text => {
            let cm = match base.as_str() {
                "tinytext" => 255i64,
                "mediumtext" => 16_777_215,
                "longtext" => 4_294_967_295,
                _ => 65_535,
            };
            (
                Some(cm),
                Some(cm.saturating_mul(mb).min(4_294_967_295)),
                None,
                None,
                None,
                Some(col_cs),
                Some(collation.sql_name()),
            )
        }
        DataType::Enum(ms) => {
            let cm = ms.iter().map(|m| m.chars().count() as i64).max();
            let co = cm.map(|v| v.saturating_mul(mb));
            (cm, co, None, None, None, Some(col_cs), Some(collation.sql_name()))
        }
        DataType::Binary(n) | DataType::Varbinary(n) => {
            let b = i64::from(*n);
            (Some(b), Some(b), None, None, None, None, None)
        }
        DataType::Blob => {
            let b = match base.as_str() {
                "tinyblob" => 255i64,
                "mediumblob" => 16_777_215,
                "longblob" => 4_294_967_295,
                _ => 65_535,
            };
            (Some(b), Some(b), None, None, None, None, None)
        }
        DataType::Boolean | DataType::TinyInt | DataType::UnsignedTinyInt => {
            (None, None, Some(3), Some(0), None, None, None)
        }
        DataType::SmallInt | DataType::UnsignedSmallInt => {
            (None, None, Some(5), Some(0), None, None, None)
        }
        DataType::MediumInt => (None, None, Some(7), Some(0), None, None, None),
        DataType::UnsignedMediumInt => (None, None, Some(8), Some(0), None, None, None),
        DataType::Int | DataType::UnsignedInt => (None, None, Some(10), Some(0), None, None, None),
        DataType::BigInt => (None, None, Some(19), Some(0), None, None, None),
        DataType::UnsignedBigInt => (None, None, Some(20), Some(0), None, None, None),
        DataType::Float => (None, None, Some(12), None, None, None, None),
        DataType::Double => (None, None, Some(22), None, None, None, None),
        DataType::Decimal { precision, scale } => (
            None,
            None,
            Some(i64::from(*precision)),
            Some(i64::from(*scale)),
            None,
            None,
            None,
        ),
        DataType::Bit(m) => (None, None, Some(i64::from(*m)), None, None, None, None),
        DataType::Year => (None, None, Some(4), Some(0), None, None, None),
        DataType::DateTime | DataType::Timestamp | DataType::Time => {
            (None, None, None, None, Some(0), None, None)
        }
        DataType::DateTimeFsp(p) | DataType::TimestampFsp(p) | DataType::TimeFsp(p) => {
            (None, None, None, None, Some(i64::from(*p)), None, None)
        }
        _ => (None, None, None, None, None, None, None),
    };
    (base, char_max, char_oct, num_p, num_s, dt_p, cs_name, coll_name)
}

fn push_is_row(ctx: &ExecCtx<'_>, rs: &mut Vec<Row>, row: Row) -> DbResult<()> {
    if rs.len() & 63 == 0 {
        ctx.check_timeout()?;
    }
    let max = ctx.tenant.quota.max_scan_rows as usize;
    if rs.len() >= max {
        return Err(E::QueryLimitExceeded(format!(
            "scan exceeded max_scan_rows ({max})"
        )));
    }
    ctx.charge_row(&row)?;
    rs.push(row);
    Ok(())
}

fn push_idx_rows(
    ctx: &ExecCtx<'_>,
    rs: &mut Vec<Row>,
    t: &TableSchema,
    st: Option<&TableStats>,
    db: Option<&str>,
) -> DbResult<()> {
    let card = |c: &str| st.and_then(|s| s.columns.get(&c.to_ascii_lowercase()));
    let mut add = |nu: i64,
                   n: &str,
                   cs: &[String],
                   it: &str,
                   ex: Option<&str>,
                   descs: &[bool],
                   pfxs: &[Option<u32>],
                   visible: bool|
     -> DbResult<()> {
        let vis_str = if visible { "YES" } else { "NO" };
        for i in 0..cs.len().max(1) {
            let c = cs.get(i).map(String::as_str);
            let cd = c.and_then(card).map_or(0, |x| x.ndv as i64);
            let coll = if descs.get(i).copied().unwrap_or(false) {
                "D"
            } else {
                "A"
            };
            let sub_part = pfxs.get(i).copied().flatten().map(i64::from);
            let nullable = c
                .and_then(|cn| t.column_index(cn))
                .map_or("", |ci| if t.columns[ci].nullable { "YES" } else { "" });
            if let Some(d) = db {
                // INFORMATION_SCHEMA.STATISTICS (18 cols):
                // TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, NON_UNIQUE, INDEX_SCHEMA, INDEX_NAME,
                // SEQ_IN_INDEX, COLUMN_NAME, COLLATION, CARDINALITY, SUB_PART, PACKED, NULLABLE,
                // INDEX_TYPE, COMMENT, INDEX_COMMENT, IS_VISIBLE, EXPRESSION
                let r = drow![
                    "def",
                    d,
                    &t.name,
                    nu,
                    d,
                    n,
                    i as i64 + 1,
                    c,
                    coll,
                    cd,
                    sub_part,
                    N,
                    nullable,
                    it,
                    "",
                    "",
                    vis_str,
                    ex,
                ];
                push_is_row(ctx, rs, r)?;
            } else {
                // SHOW INDEX (15 cols):
                // Table, Non_unique, Key_name, Seq_in_index, Column_name, Collation,
                // Cardinality, Sub_part, Packed, Null, Index_type, Comment, Index_comment,
                // Visible, Expression
                let r = drow![
                    &t.name,
                    nu,
                    n,
                    i as i64 + 1,
                    c,
                    coll,
                    cd,
                    sub_part,
                    N,
                    nullable,
                    it,
                    "",
                    "",
                    vis_str,
                    ex,
                ];
                push_is_row(ctx, rs, r)?;
            }
        }
        Ok(())
    };
    if !t.has_implicit_rowid && !t.primary_key.is_empty() {
        add(0, "PRIMARY", &t.primary_key, "BTREE", None, &[], &[], true)?;
    }
    for x in t.indexes.iter().filter(|i| i.state == Ready) {
        let (it, ex) = match &x.kind {
            IndexKind::BTree => ("BTREE", None),
            IndexKind::Functional { expr_sql } => ("BTREE", Some(expr_sql.as_str())),
            IndexKind::MultiValued { expr_sql, .. } => ("MULTIVALUED", Some(expr_sql.as_str())),
            IndexKind::Inverted(_) => ("INVERTED", None),
        };
        add(
            i64::from(!x.is_unique),
            &x.name,
            &x.columns,
            it,
            ex,
            &x.col_desc,
            &x.prefix_lens,
            x.visible,
        )?;
    }
    Ok(())
}

fn cols_match_ci(a: &[String], b: &[String]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| x.eq_ignore_ascii_case(y))
}

fn cols_prefix_ci(haystack: &[String], prefix: &[String]) -> bool {
    haystack.len() >= prefix.len()
        && haystack
            .iter()
            .zip(prefix.iter())
            .all(|(x, y)| x.eq_ignore_ascii_case(y))
}

/// Resolve the actual referenced constraint name (`PRIMARY` or UNIQUE index name) on the parent table.
fn resolve_referenced_unique_constraint(
    parent: Option<&TableSchema>,
    ref_columns: &[String],
) -> String {
    let Some(p) = parent else {
        return "PRIMARY".into();
    };
    if !p.has_implicit_rowid && cols_match_ci(&p.primary_key, ref_columns) {
        return "PRIMARY".into();
    }
    if let Some(ix) = p
        .indexes
        .iter()
        .find(|i| i.state == Ready && i.is_unique && cols_match_ci(&i.columns, ref_columns))
    {
        return ix.name.clone();
    }
    if !p.has_implicit_rowid && cols_prefix_ci(&p.primary_key, ref_columns) {
        return "PRIMARY".into();
    }
    if let Some(ix) = p
        .indexes
        .iter()
        .find(|i| i.state == Ready && i.is_unique && cols_prefix_ci(&i.columns, ref_columns))
    {
        return ix.name.clone();
    }
    "PRIMARY".into()
}

fn privilege_sql_names(p: Privilege) -> &'static [&'static str] {
    match p {
        Privilege::Select => &["SELECT"],
        Privilege::Insert => &["INSERT"],
        Privilege::Update => &["UPDATE"],
        Privilege::Delete => &["DELETE"],
        Privilege::Ddl => &["CREATE", "ALTER", "DROP", "INDEX", "CREATE VIEW", "TRIGGER"],
        Privilege::Admin => &["ALL PRIVILEGES"],
    }
}

fn current_grantee(ctx: &ExecCtx<'_>) -> String {
    let u = if let Some(user) = crate::session::client_user().filter(|u| !u.is_empty() && u != "root") {
        user
    } else if !ctx.tenant.principal.is_empty() {
        ctx.tenant.principal.clone()
    } else {
        "root".into()
    };
    format!("'{}'@'%'", u.replace('\'', "''"))
}

fn expand_tenant_privs(privs: &[Privilege]) -> Vec<&'static str> {
    if privs.contains(&Privilege::Admin) {
        return vec![
            "SELECT",
            "INSERT",
            "UPDATE",
            "DELETE",
            "CREATE",
            "DROP",
            "ALTER",
            "INDEX",
            "CREATE VIEW",
            "TRIGGER",
        ];
    }
    let mut out = Vec::new();
    for &p in privs {
        for &name in privilege_sql_names(p) {
            if !out.contains(&name) {
                out.push(name);
            }
        }
    }
    out
}

pub async fn load_information_schema_table(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table_name: &str,
    alias: Option<&str>,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>)> {
    let (lo, mut rs) = (table_name.to_ascii_lowercase(), Vec::new());
    let k = format!("{lo}|");
    let hit = SP.split(';').enumerate().find(|(_, s)| s.starts_with(&k));
    let (idx, sp) = hit.ok_or_else(|| E::TableNotFound(format!("information_schema.{lo}")))?;
    let (ten, cat) = (ctx.tenant, ctx.catalog);
    let (tid, lsn) = (ten.tenant_id, ctx.catalog_lsn(tx));
    let vis = |d: &str, n: &str| ten.can_see_table(d, n);

    let need_dbs = matches!(idx, 0..=8 | 10 | 13 | 17..=19);
    let mut dbs = if need_dbs {
        let mut list = cat.list_databases_at(tid, tx, lsn).await?;
        list.retain(|d| ten.can_see_database(&d.name));
        list
    } else {
        Vec::new()
    };

    let need_tables = matches!(idx, 0..=5 | 10 | 13);
    let mut tables: Vec<(String, TableSchema)> = Vec::new();
    if need_tables {
        for d in &dbs {
            ctx.check_timeout()?;
            let list = if idx == 0 || idx == 13 {
                cat.list_tables_with_partition_at(tid, &d.name, tx, lsn)
                    .await?
            } else {
                cat.list_tables_at(tid, &d.name, tx, lsn).await?
            };
            for t in list {
                if crate::dist_plan::check_not_internal_gidx(&t.name).is_ok()
                    && vis(&d.name, &t.name)
                {
                    tables.push((d.name.clone(), t));
                }
            }
        }
    }

    // Index tables by (db_lower, table_lower) when needed for REFERENTIAL_CONSTRAINTS lookup.
    let table_map: HashMap<(String, String), usize> = if idx == 5 {
        tables
            .iter()
            .enumerate()
            .map(|(i, (d, t))| ((d.to_ascii_lowercase(), t.name.to_ascii_lowercase()), i))
            .collect()
    } else {
        HashMap::new()
    };

    let definer_str = format!("{}@%", ten.principal);
    let sess_sql_mode = crate::session::sql_mode();
    let sess_cs = crate::session::character_set_client();
    let sess_coll = crate::session::collation_connection().sql_name();
    let db_coll = crate::session::DEFAULT_UTF8MB4_COLLATION.sql_name();

    for (d, t) in &tables {
        ctx.check_timeout()?;
        match idx {
            0 => {
                // TABLES (21 cols) — unified with SHOW TABLE STATUS using real storage usage
                let (n, avg_len, data_len, idx_len) = table_usage_stats(ctx, tx, t).await?;
                let ai = if t.has_visible_auto_increment() {
                    cat.show_next_auto_increment(tid, t.table_id, tx, ctx.catalog_as_of())
                        .await
                        .ok()
                        .map(|v| v as i64)
                } else {
                    None
                };
                let ct_ts = if t.created_at_unix > 0 {
                    Dt::Timestamp((t.created_at_unix as i64).saturating_mul(1_000_000))
                } else {
                    Dt::Null
                };
                let create_opts = if t.partition.is_some() {
                    "partitioned"
                } else {
                    ""
                };
                let r = drow![
                    "def",
                    d,
                    &t.name,
                    "BASE TABLE",
                    ENG,
                    10i64,
                    "Dynamic",
                    n,
                    avg_len,
                    data_len,
                    0i64,
                    idx_len,
                    0i64,
                    ai,
                    ct_ts,
                    Dt::Null,
                    Dt::Null,
                    t.default_collation.sql_name(),
                    Option::<i64>::None,
                    create_opts,
                    t.comment.as_deref().unwrap_or(""),
                ];
                push_is_row(ctx, &mut rs, r)?;
            }
            1 => {
                // COLUMNS (22 cols) — real RBAC privileges + exact column metrics
                let privs_str = format_column_privileges(ten, d, &t.name);
                for (i, (_, c)) in t.visible_columns().into_iter().enumerate() {
                    let ((key, extra), col_type) = (col_key_and_extra(t, c), c.sql_type());
                    let nul = if c.nullable { "YES" } else { "NO" };
                    let ge = c.generated.as_ref().map_or("", |g| g.expr_sql.as_str());
                    let (base, char_max, char_oct, num_p, num_s, dt_p, cs_name, coll_name) =
                        col_type_is_metrics(&c.data_type, &col_type, c.collation);
                    let r = drow![
                        "def",
                        d,
                        &t.name,
                        &c.name,
                        i as i64 + 1,
                        c.default_expr_sql.as_deref(),
                        nul,
                        base,
                        char_max,
                        char_oct,
                        num_p,
                        num_s,
                        dt_p,
                        cs_name,
                        coll_name,
                        col_type,
                        key,
                        extra,
                        &privs_str,
                        c.comment.as_deref().unwrap_or(""),
                        ge,
                        Option::<i64>::None,
                    ];
                    push_is_row(ctx, &mut rs, r)?;
                }
            }
            2 => {
                // STATISTICS (18 cols)
                push_idx_rows(ctx, &mut rs, t, live_stats(ctx, t).await.as_deref(), Some(d))?;
            }
            3 | 4 => {
                // TABLE_CONSTRAINTS (7 cols) / KEY_COLUMN_USAGE (12 cols)
                let kcu = idx == 4;
                let mut add = |kn: &str,
                               kind: &str,
                               cs: &[String],
                               rf: Option<(&str, &[String])>,
                               enforced: bool|
                 -> DbResult<()> {
                    if !kcu {
                        let enf = if enforced { "YES" } else { "NO" };
                        return push_is_row(
                            ctx,
                            &mut rs,
                            drow!["def", d, kn, d, &t.name, kind, enf],
                        );
                    }
                    for (i, c) in cs.iter().enumerate() {
                        let pos_in_uniq = rf.map(|_| i as i64 + 1);
                        let mut r = drow![
                            "def",
                            d,
                            kn,
                            "def",
                            d,
                            &t.name,
                            c,
                            i as i64 + 1,
                            pos_in_uniq,
                        ];
                        r.extend(
                            rf.map(|(rt, rc)| drow![d, rt, rc.get(i)])
                                .unwrap_or_else(|| drow![N, N, N]),
                        );
                        push_is_row(ctx, &mut rs, r)?;
                    }
                    Ok(())
                };
                if !t.has_implicit_rowid && !t.primary_key.is_empty() {
                    add("PRIMARY", "PRIMARY KEY", &t.primary_key, None, true)?;
                }
                for i in t.indexes.iter().filter(|i| i.is_unique && i.state == Ready) {
                    add(&i.name, "UNIQUE", &i.columns, None, true)?;
                }
                for f in t.foreign_keys.iter().filter(|f| vis(d, &f.ref_table)) {
                    add(
                        &f.name,
                        "FOREIGN KEY",
                        &f.columns,
                        Some((f.ref_table.as_str(), f.ref_columns.as_slice())),
                        true,
                    )?;
                }
                if !kcu {
                    for c in &t.check_constraints {
                        add(&c.name, "CHECK", &[], None, c.enforced)?;
                    }
                }
            }
            5 => {
                // REFERENTIAL_CONSTRAINTS (11 cols)
                for f in t.foreign_keys.iter().filter(|f| vis(d, &f.ref_table)) {
                    let parent = table_map
                        .get(&(d.to_ascii_lowercase(), f.ref_table.to_ascii_lowercase()))
                        .map(|&pi| &tables[pi].1);
                    let ucn = resolve_referenced_unique_constraint(parent, &f.ref_columns);
                    push_is_row(
                        ctx,
                        &mut rs,
                        drow![
                            "def",
                            d,
                            &f.name,
                            "def",
                            d,
                            ucn,
                            "NONE",
                            f.on_update.sql_name(),
                            f.on_delete.sql_name(),
                            &t.name,
                            &f.ref_table,
                        ],
                    )?;
                }
            }
            10 => {
                // CHECK_CONSTRAINTS (4 cols)
                for ck in &t.check_constraints {
                    push_is_row(ctx, &mut rs, drow!["def", d, &ck.name, &ck.expr_sql])?;
                }
            }
            13 => {
                // PARTITIONS (25 cols) — unified real storage/partition stats via `info_rows_with_stats`
                let ct_ts = if t.created_at_unix > 0 {
                    Dt::Timestamp((t.created_at_unix as i64).saturating_mul(1_000_000))
                } else {
                    Dt::Null
                };
                if let Some(ref spec) = t.partition {
                    let stats_by_pid = local_partition_stats(ctx, tx, t, spec).await?;
                    let part_rows = t.partition_info_rows_with_stats(&stats_by_pid);
                    for pr in part_rows {
                        let pr_rows = pr.table_rows.unwrap_or(0) as i64;
                        let pr_data = pr.data_length.unwrap_or(0) as i64;
                        let pr_avg = pr_data.checked_div(pr_rows).unwrap_or(0);
                        let r = drow![
                            "def",
                            d,
                            &t.name,
                            pr.partition_name,
                            N,
                            Some(i64::from(pr.partition_ordinal_position)),
                            Option::<i64>::None,
                            Some(pr.partition_method),
                            N,
                            Some(pr.partition_expression),
                            N,
                            pr.partition_description,
                            pr_rows,
                            pr_avg,
                            pr_data,
                            0i64,
                            0i64,
                            0i64,
                            ct_ts.clone(),
                            Dt::Null,
                            Dt::Null,
                            Option::<i64>::None,
                            "",
                            pr.cell_id,
                            N,
                        ];
                        push_is_row(ctx, &mut rs, r)?;
                    }
                } else {
                    let (n, avg_len, data_len, idx_len) = table_usage_stats(ctx, tx, t).await?;
                    let r = drow![
                        "def",
                        d,
                        &t.name,
                        N,
                        N,
                        Option::<i64>::None,
                        Option::<i64>::None,
                        N,
                        N,
                        N,
                        N,
                        N,
                        n,
                        avg_len,
                        data_len,
                        0i64,
                        idx_len,
                        0i64,
                        ct_ts,
                        Dt::Null,
                        Dt::Null,
                        Option::<i64>::None,
                        "",
                        "default",
                        N,
                    ];
                    push_is_row(ctx, &mut rs, r)?;
                }
            }
            _ => {}
        }
    }

    // SCHEMATA includes built-in `information_schema` alongside user databases.
    if idx == 6 {
        if !dbs
            .iter()
            .any(|d| d.name.eq_ignore_ascii_case("information_schema"))
        {
            push_is_row(
                ctx,
                &mut rs,
                drow![
                    "def",
                    "information_schema",
                    "utf8mb3",
                    "utf8mb3_general_ci",
                    N,
                    "NO",
                ],
            )?;
        }
        dbs.sort_by(|a, b| a.name.cmp(&b.name));
    }

    let view_bind_budget = crate::describe::BindBudget::with_deadline(ctx.qos.deadline);
    for db in &dbs {
        ctx.check_timeout()?;
        let d = db.name.as_str();
        match idx {
            1 => {
                // Expose visible VIEW columns in INFORMATION_SCHEMA.COLUMNS (H2-6).
                for v in cat.list_views_at(tid, d, tx, lsn).await? {
                    ctx.check_timeout()?;
                    if !vis(d, &v.name) {
                        continue;
                    }
                    let privs_str = format_column_privileges(ten, d, &v.name);
                    let vcols = match crate::describe::describe_view_columns_with_budget(
                        ctx,
                        tx,
                        d,
                        &v,
                        &view_bind_budget,
                    )
                    .await
                    {
                        Ok(c) => c,
                        Err(e @ (E::QueryLimitExceeded(_) | E::QueryCancelled(_))) => return Err(e),
                        Err(_) => continue,
                    };
                    for (i, bc) in vcols.into_iter().enumerate() {
                        let dt = bc
                            .data_type
                            .unwrap_or(DataType::Varchar(Some(255)));
                        let col_type = if bc.meta.data_type.is_empty()
                            || bc.meta.data_type.eq_ignore_ascii_case("ANY")
                            || bc.meta.data_type.eq_ignore_ascii_case("NULL")
                        {
                            dt.to_string()
                        } else {
                            bc.meta.data_type
                        };
                        let nul = if bc.nullable { "YES" } else { "NO" };
                        let (base, char_max, char_oct, num_p, num_s, dt_p, cs_name, coll_name) =
                            col_type_is_metrics(&dt, &col_type, bc.collation);
                        let r = drow![
                            "def",
                            d,
                            &v.name,
                            bc.meta.name,
                            i as i64 + 1,
                            N,
                            nul,
                            base,
                            char_max,
                            char_oct,
                            num_p,
                            num_s,
                            dt_p,
                            cs_name,
                            coll_name,
                            col_type,
                            "",
                            "",
                            &privs_str,
                            "",
                            "",
                            Option::<i64>::None,
                        ];
                        push_is_row(ctx, &mut rs, r)?;
                    }
                }
            }
            6 => {
                // SCHEMATA (6 cols)
                push_is_row(
                    ctx,
                    &mut rs,
                    drow!["def", d, "utf8mb4", db_coll, N, "NO"],
                )?;
            }
            0 | 7 => {
                for v in cat.list_views_at(tid, d, tx, lsn).await? {
                    if !vis(d, &v.name) {
                        continue;
                    }
                    if idx == 0 {
                        // TABLES view row (21 cols)
                        let r = drow![
                            "def",
                            d,
                            v.name,
                            "VIEW",
                            N,
                            Option::<i64>::None,
                            N,
                            Option::<i64>::None,
                            Option::<i64>::None,
                            Option::<i64>::None,
                            Option::<i64>::None,
                            Option::<i64>::None,
                            Option::<i64>::None,
                            Option::<i64>::None,
                            Dt::Null,
                            Dt::Null,
                            Dt::Null,
                            N,
                            Option::<i64>::None,
                            N,
                            "VIEW",
                        ];
                        push_is_row(ctx, &mut rs, r)?;
                    } else {
                        // VIEWS (10 cols)
                        let r = drow![
                            "def",
                            d,
                            v.name,
                            v.query_sql,
                            "NONE",
                            "NO",
                            &definer_str,
                            "DEFINER",
                            &sess_cs,
                            sess_coll,
                        ];
                        push_is_row(ctx, &mut rs, r)?;
                    }
                }
            }
            8 => {
                // TRIGGERS (22 cols)
                let mut tr_ord: HashMap<(String, String, String), i64> = HashMap::new();
                for r in cat.list_triggers_at(tid, d, tx, lsn).await? {
                    if vis(d, &r.table_name) {
                        let (ev, tm) = (up(r.event), up(r.timing));
                        let ord_entry = tr_ord
                            .entry((r.table_name.to_ascii_lowercase(), ev.clone(), tm.clone()))
                            .or_insert(0);
                        *ord_entry += 1;
                        let ord = *ord_entry;
                        push_is_row(
                            ctx,
                            &mut rs,
                            drow![
                                "def",
                                d,
                                r.name,
                                ev,
                                "def",
                                d,
                                r.table_name,
                                ord,
                                N,
                                crate::triggers::format_trigger_body_compound(&r.body_sql),
                                "ROW",
                                tm,
                                N,
                                N,
                                "OLD",
                                "NEW",
                                Dt::Null,
                                &sess_sql_mode,
                                &definer_str,
                                &sess_cs,
                                sess_coll,
                                db_coll,
                            ],
                        )?;
                    }
                }
            }
            _ => {}
        }
    }

    match idx {
        9 => {
            // ENGINES (6 cols)
            let desc = "Cloud-Native S3/Multi-Cloud Multi-Level LSM MVCC Engine";
            push_is_row(ctx, &mut rs, drow![ENG, "DEFAULT", desc, "YES", "NO", "YES"])?;
        }
        11 => {
            // PROCESSLIST (8 cols)
            if let Some(reg) = ctx.active_queries {
                let is_admin = ten.is_tenant_admin();
                for q in reg.list(Some(tid)) {
                    if !is_admin && q.principal != ten.principal {
                        continue;
                    }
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
                        ],
                    )?;
                }
            }
        }
        12 => {
            // STATEMENT_STATS (16 cols, SimpleDB extension): restrict to tenant admins so
            // table-scoped principals cannot read SQL templates / latencies for hidden tables.
            if let Some(prov) = ctx.statement_stats
                && ten.is_tenant_admin()
            {
                for st in prov.snapshot(Some(&ten.tenant_slug), 512) {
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
                            st.last_trace_id,
                        ],
                    )?;
                }
            }
        }
        14 => {
            // CHARACTER_SETS (4 cols)
            for &(cs, desc, def_coll, maxlen) in CHARSETS {
                push_is_row(ctx, &mut rs, drow![cs, def_coll, desc, maxlen])?;
            }
        }
        15 => {
            // COLLATIONS (7 cols)
            for (coll, cs, id, is_def, is_comp, sortlen, pad) in collation_catalog_rows() {
                push_is_row(
                    ctx,
                    &mut rs,
                    drow![coll, cs, id, is_def, is_comp, sortlen, pad],
                )?;
            }
        }
        16 => {
            // COLLATION_CHARACTER_SET_APPLICABILITY (2 cols)
            for (coll, cs, ..) in collation_catalog_rows() {
                push_is_row(ctx, &mut rs, drow![coll, cs])?;
            }
        }
        17 => {
            // USER_PRIVILEGES (4 cols)
            let grantee = current_grantee(ctx);
            if !ten.has_custom_grants() {
                let privs = if ten.is_read_only() {
                    vec!["SELECT"]
                } else {
                    expand_tenant_privs(&[Privilege::Admin])
                };
                let grantable = if ten.is_tenant_admin() { "YES" } else { "NO" };
                for p in privs {
                    push_is_row(ctx, &mut rs, drow![&grantee, "def", p, grantable])?;
                }
            } else {
                for g in &ten.grants {
                    if is_rbac_wildcard(&g.database) && is_rbac_wildcard(&g.table) {
                        let grantable = if g.allows(Privilege::Admin) { "YES" } else { "NO" };
                        for p in expand_tenant_privs(&g.privileges) {
                            push_is_row(ctx, &mut rs, drow![&grantee, "def", p, grantable])?;
                        }
                    }
                }
            }
        }
        18 => {
            // SCHEMA_PRIVILEGES (5 cols)
            let grantee = current_grantee(ctx);
            if ten.has_custom_grants() {
                for g in &ten.grants {
                    if !is_rbac_wildcard(&g.database) && is_rbac_wildcard(&g.table) {
                        let grantable = if g.allows(Privilege::Admin) { "YES" } else { "NO" };
                        for p in expand_tenant_privs(&g.privileges) {
                            push_is_row(
                                ctx,
                                &mut rs,
                                drow![&grantee, "def", &g.database, p, grantable],
                            )?;
                        }
                    }
                }
            }
        }
        19 => {
            // TABLE_PRIVILEGES (6 cols)
            let grantee = current_grantee(ctx);
            if ten.has_custom_grants() {
                for g in &ten.grants {
                    if !is_rbac_wildcard(&g.table) {
                        let grantable = if g.allows(Privilege::Admin) { "YES" } else { "NO" };
                        for p in expand_tenant_privs(&g.privileges) {
                            push_is_row(
                                ctx,
                                &mut rs,
                                drow![&grantee, "def", &g.database, &g.table, p, grantable],
                            )?;
                        }
                    }
                }
            }
        }
        // 20..=24: ROUTINES, PARAMETERS, EVENTS, FILES, COLUMN_STATISTICS -> valid empty 0-row MySQL 8.0 schemas.
        _ => {}
    }

    let s = sp[k.len()..].replace("@T", "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME");
    let s = s.replace("@C", "CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME");
    let (mut ps, mut ts) = (Vec::new(), Vec::new());
    for c in s.split_whitespace() {
        let (n, w) = c.split_once(':').unwrap_or((c, "64"));
        ps.push((n.into(), Collation::Utf8mb4GeneralCi));
        ts.push(match w {
            "i" => DataType::Int,
            "b" => DataType::BigInt,
            "d" => DataType::Double,
            "t" => DataType::Text,
            "ts" => DataType::Timestamp,
            w => DataType::Varchar(Some(w.parse().unwrap())),
        });
    }
    let sc = RowScope::from_names_with_collations(Some(alias.unwrap_or(table_name).into()), &ps);
    Ok((rs, sc, ts))
}

pub fn execute_show_charset(
    filter: Option<&ShowStatementFilter>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let like = extract_show_like_pattern(&filter.cloned());
    let rows = CHARSETS
        .iter()
        .filter(|(cs, ..)| match_show_like(cs, like.as_deref()))
        .map(|&(cs, desc, def_coll, maxlen)| drow![cs, desc, def_coll, maxlen])
        .collect();
    let out = simple_out(
        vec![
            ("Charset", "VARCHAR"),
            ("Description", "VARCHAR"),
            ("Default collation", "VARCHAR"),
            ("Maxlen", "INT"),
        ],
        rows,
        lsn,
    );
    apply_show_where(out, filter)
}

pub fn execute_show_collation(
    filter: Option<&ShowStatementFilter>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let like = extract_show_like_pattern(&filter.cloned());
    let rows = collation_catalog_rows()
        .into_iter()
        .filter(|(coll, ..)| match_show_like(coll, like.as_deref()))
        .map(|(coll, cs, id, is_def, is_comp, sortlen, pad)| {
            drow![coll, cs, id, is_def, is_comp, sortlen, pad]
        })
        .collect();
    let out = show_out(
        "Collation Charset Id:BIGINT Default Compiled Sortlen:BIGINT Pad_attribute",
        rows,
        lsn,
    );
    apply_show_where(out, filter)
}

pub async fn execute_show_indexes(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table: &str,
    db_opt: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let (db, t) = (db_opt.unwrap_or(ctx.database), ctx.tenant);
    let (tid, cl, mut rows) = (t.tenant_id, ctx.catalog_lsn(tx), Vec::new());
    t.check_privilege(db, Some(table), Privilege::Select)?;
    if let Some(s) = crate::session::get_temp_table_schema(db, table) {
        push_idx_rows(ctx, &mut rows, &s, None, None)?;
    } else {
        let s = ctx
            .catalog
            .get_table_at(tid, db, table, tx, cl)
            .await?
            .ok_or_else(|| E::TableNotFound(table.into()))?;
        push_idx_rows(ctx, &mut rows, &s, live_stats(ctx, &s).await.as_deref(), None)?;
    }
    let cols = "Table Non_unique:INT Key_name Seq_in_index:INT Column_name Collation \
                Cardinality:BIGINT Sub_part:BIGINT Packed Null Index_type Comment \
                Index_comment Visible Expression:TEXT";
    Ok(show_out(cols, rows, lsn))
}

/// Execute `SHOW INDEX FROM tbl [WHERE ...]` with optional filter.
pub async fn execute_show_indexes_with_filter(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table: &str,
    db_opt: Option<&str>,
    filter: Option<&ShowStatementFilter>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let out = execute_show_indexes(ctx, tx, table, db_opt, lsn).await?;
    apply_show_where(out, filter)
}

fn db_vis<'a>(c: &'a ExecCtx<'_>, d: Option<&'a str>) -> DbResult<&'a str> {
    let db = d.unwrap_or(c.database);
    let e = || E::Forbidden(format!("access denied to database '{db}'"));
    c.tenant.can_see_database(db).then_some(db).ok_or_else(e)
}

pub async fn execute_show_table_status(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db_opt: Option<&str>,
    like: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let (db, tid) = (db_vis(ctx, db_opt)?, ctx.tenant.tenant_id);
    let (cl, mut rows) = (ctx.catalog_lsn(tx), Vec::new());
    for t in ctx
        .catalog
        .list_tables_with_partition_at(tid, db, tx, cl)
        .await?
    {
        if crate::dist_plan::check_not_internal_gidx(&t.name).is_ok()
            && ctx.tenant.can_see_table(db, &t.name)
            && match_show_like(&t.name, like)
        {
            ctx.catalog.table_locks.check(tid, db, &t.name, false)?;
            let u = crate::table_data::usage(ctx, tx, t.table_id).await?;
            let (u, c) = (u.as_ref(), t.default_collation.sql_name());
            let (nr, dl, il) = (u.map(|u| u.rows), u.map(|u| u.data), u.map(|u| u.indexes));
            let avg = u.map(|u| u.data.checked_div(u.rows).unwrap_or(0));
            let ai = if t.has_visible_auto_increment() {
                ctx.catalog
                    .show_next_auto_increment(tid, t.table_id, tx, ctx.catalog_as_of())
                    .await
                    .ok()
                    .map(|v| v as i64)
            } else {
                None
            };
            let ct_ts = if t.created_at_unix > 0 {
                Dt::Timestamp((t.created_at_unix as i64).saturating_mul(1_000_000))
            } else {
                Dt::Null
            };
            let create_opts = if t.partition.is_some() {
                "partitioned"
            } else {
                ""
            };
            rows.push(drow![
                t.name,
                ENG,
                10i64,
                "Dynamic",
                nr,
                avg,
                dl,
                0i64,
                il,
                0i64,
                ai,
                ct_ts,
                Dt::Null,
                Dt::Null,
                c,
                Option::<i64>::None,
                create_opts,
                t.comment.unwrap_or_default(),
            ]);
        }
    }
    for v in ctx.catalog.list_views_at(tid, db, tx, cl).await? {
        if ctx.tenant.can_see_table(db, &v.name) && match_show_like(&v.name, like) {
            rows.push(drow![
                v.name,
                N,
                Option::<i64>::None,
                N,
                Option::<i64>::None,
                Option::<i64>::None,
                Option::<i64>::None,
                Option::<i64>::None,
                Option::<i64>::None,
                Option::<i64>::None,
                Option::<i64>::None,
                Dt::Null,
                Dt::Null,
                Dt::Null,
                N,
                Option::<i64>::None,
                N,
                "VIEW",
            ]);
        }
    }
    let cols = "Name Engine Version:BIGINT Row_format Rows:BIGINT Avg_row_length:BIGINT \
                Data_length:BIGINT Max_data_length:BIGINT Index_length:BIGINT Data_free:BIGINT \
                Auto_increment:BIGINT Create_time:TIMESTAMP Update_time:TIMESTAMP \
                Check_time:TIMESTAMP Collation Checksum:BIGINT Create_options Comment";
    Ok(show_out(cols, rows, lsn))
}

/// Execute `SHOW TABLE STATUS [WHERE ...]` with optional filter.
pub async fn execute_show_table_status_with_filter(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db_opt: Option<&str>,
    like: Option<&str>,
    filter: Option<&ShowStatementFilter>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let out = execute_show_table_status(ctx, tx, db_opt, like, lsn).await?;
    apply_show_where(out, filter)
}

pub async fn execute_show_triggers(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db_opt: Option<&str>,
    like: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let (db, tid) = (db_vis(ctx, db_opt)?, ctx.tenant.tenant_id);
    let (cl, mut rows) = (ctx.catalog_lsn(tx), Vec::new());
    let sql_mode = crate::session::sql_mode();
    let definer = format!("{}@%", ctx.tenant.principal);
    let cs_client = crate::session::character_set_client();
    let coll_conn = crate::session::collation_connection().sql_name();
    let db_coll = crate::session::DEFAULT_UTF8MB4_COLLATION.sql_name();
    for r in ctx.catalog.list_triggers_at(tid, db, tx, cl).await? {
        if ctx.tenant.can_see_table(db, &r.table_name) && match_show_like(&r.table_name, like) {
            let (e, t) = (up(r.event), up(r.timing));
            rows.push(drow![
                r.name,
                e,
                r.table_name,
                crate::triggers::format_trigger_body_compound(&r.body_sql),
                t,
                Dt::Null,
                &sql_mode,
                &definer,
                &cs_client,
                coll_conn,
                db_coll,
            ]);
        }
    }
    Ok(simple_out(
        vec![
            ("Trigger", "VARCHAR"),
            ("Event", "VARCHAR"),
            ("Table", "VARCHAR"),
            ("Statement", "TEXT"),
            ("Timing", "VARCHAR"),
            ("Created", "TIMESTAMP"),
            ("sql_mode", "VARCHAR"),
            ("Definer", "VARCHAR"),
            ("character_set_client", "VARCHAR"),
            ("collation_connection", "VARCHAR"),
            ("Database Collation", "VARCHAR"),
        ],
        rows,
        lsn,
    ))
}

/// Execute `SHOW TRIGGERS [WHERE ...]` with optional filter.
pub async fn execute_show_triggers_with_filter(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db_opt: Option<&str>,
    like: Option<&str>,
    filter: Option<&ShowStatementFilter>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let out = execute_show_triggers(ctx, tx, db_opt, like, lsn).await?;
    apply_show_where(out, filter)
}

fn parse_grant_target(raw: &str) -> (String, String, String) {
    let trimmed = raw.trim();
    let unq = |s: &str| {
        let t = s.trim();
        if t.len() >= 2
            && ((t.starts_with('\'') && t.ends_with('\''))
                || (t.starts_with('`') && t.ends_with('`'))
                || (t.starts_with('"') && t.ends_with('"')))
        {
            let q = t.chars().next().unwrap();
            t[1..t.len() - 1].replace(&format!("{q}{q}"), &q.to_string())
        } else {
            t.to_owned()
        }
    };
    // Split on `@` outside quotes.
    let bytes = trimmed.as_bytes();
    let mut in_q: Option<u8> = None;
    let mut at_pos = None;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_q {
            if b == q {
                if bytes.get(i + 1) == Some(&q) {
                    i += 2;
                    continue;
                }
                in_q = None;
            }
        } else if matches!(b, b'\'' | b'`' | b'"') {
            in_q = Some(b);
        } else if b == b'@' {
            at_pos = Some(i);
            break;
        }
        i += 1;
    }
    let (user, host) = match at_pos {
        Some(pos) => (unq(&trimmed[..pos]), unq(&trimmed[pos + 1..])),
        None => (unq(trimmed), "%".into()),
    };
    let eff_host = if host.is_empty() { "%".into() } else { host };
    let formatted = format!(
        "'{}'@'{}'",
        user.replace('\'', "''"),
        eff_host.replace('\'', "''")
    );
    (user, eff_host, formatted)
}

fn format_grant_rows(
    grantee: &str,
    has_custom_grants: bool,
    is_read_only: bool,
    grants: &[simpledb_common::RbacGrant],
) -> Vec<Row> {
    let mut rows = Vec::new();
    if !has_custom_grants {
        let stmt = if is_read_only {
            format!("GRANT SELECT ON *.* TO {grantee}")
        } else {
            format!("GRANT ALL PRIVILEGES ON *.* TO {grantee} WITH GRANT OPTION")
        };
        rows.push(drow![stmt]);
    } else if grants.is_empty() {
        rows.push(drow![format!("GRANT USAGE ON *.* TO {grantee}")]);
    } else {
        for g in grants {
            let priv_str = if g.allows(Privilege::Admin) {
                "ALL PRIVILEGES".to_owned()
            } else {
                expand_tenant_privs(&g.privileges).join(", ")
            };
            let db_part = if is_rbac_wildcard(&g.database) {
                "*".to_owned()
            } else {
                format!("`{}`", g.database.replace('`', "``"))
            };
            let tbl_part = if is_rbac_wildcard(&g.table) {
                "*".to_owned()
            } else {
                format!("`{}`", g.table.replace('`', "``"))
            };
            let suffix = if g.allows(Privilege::Admin) {
                " WITH GRANT OPTION"
            } else {
                ""
            };
            rows.push(drow![format!(
                "GRANT {priv_str} ON {db_part}.{tbl_part} TO {grantee}{suffix}"
            )]);
        }
    }
    rows
}

pub async fn execute_show_grants(
    ctx: &ExecCtx<'_>,
    for_user: Option<&str>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let ten = ctx.tenant;
    let raw_target = for_user.map(str::trim).filter(|s| !s.is_empty());
    let is_current_user_fn = raw_target.is_some_and(|s| {
        let compact: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        compact.eq_ignore_ascii_case("CURRENT_USER")
            || compact.eq_ignore_ascii_case("CURRENT_USER()")
    });

    let (grantee, rows) = if let Some(target_raw) = raw_target.filter(|_| !is_current_user_fn) {
        let (target_user, target_host, grantee) = parse_grant_target(target_raw);
        let sess_user = crate::session::client_user();
        let sess_user_base = sess_user
            .as_deref()
            .and_then(|u| u.split('@').next())
            .unwrap_or("");
        let principal_bare = ten
            .principal
            .strip_prefix("apikey:")
            .or_else(|| ten.principal.strip_prefix("oidc:"))
            .unwrap_or(&ten.principal);
        let is_self = target_user.eq_ignore_ascii_case(&ten.principal)
            || target_user.eq_ignore_ascii_case(principal_bare)
            || (!sess_user_base.is_empty() && target_user.eq_ignore_ascii_case(sess_user_base));

        if is_self {
            let r = format_grant_rows(
                &grantee,
                ten.has_custom_grants(),
                ten.is_read_only(),
                &ten.grants,
            );
            (grantee, r)
        } else {
            if !ten.is_tenant_admin() {
                return Err(E::Forbidden(format!(
                    "access denied: principal '{}' requires Admin privilege to inspect grants for {grantee}",
                    ten.principal
                )));
            }
            let meta = ctx.tenants.get_tenant_arc(&ten.tenant_slug).await?;
            let target_bare = target_user
                .strip_prefix("apikey:")
                .unwrap_or(&target_user);
            if let Some(ref m) = meta
                && let Some(rec) = m.api_keys.iter().find(|k| {
                    k.key_id.eq_ignore_ascii_case(target_bare)
                        || format!("apikey:{}", k.key_id).eq_ignore_ascii_case(&target_user)
                })
            {
                let eff_grants = if !rec.rbac_roles.is_empty() || !rec.grants.is_empty() {
                    simpledb_catalog::resolve_tenant_grants(m, &rec.rbac_roles, &rec.grants)
                } else {
                    Vec::new()
                };
                let has_custom = !rec.rbac_roles.is_empty() || !rec.grants.is_empty();
                let is_ro = rec.role == simpledb_common::ApiKeyRole::ReadOnly;
                let r = format_grant_rows(&grantee, has_custom, is_ro, &eff_grants);
                (grantee, r)
            } else if let Some(ref m) = meta
                && let Some(role) = m
                    .rbac_roles
                    .iter()
                    .find(|r| r.name.eq_ignore_ascii_case(&target_user))
            {
                let r = format_grant_rows(&grantee, true, false, &role.grants);
                (grantee, r)
            } else if let Some(builtin) = simpledb_common::expand_builtin_rbac_role(&target_user) {
                let r = format_grant_rows(&grantee, true, false, &builtin);
                (grantee, r)
            } else {
                return Err(E::SemanticError(format!(
                    "There is no such grant defined for user '{target_user}' on host '{target_host}'"
                )));
            }
        }
    } else {
        let g = current_grantee(ctx);
        let r = format_grant_rows(&g, ten.has_custom_grants(), ten.is_read_only(), &ten.grants);
        (g, r)
    };

    let header = format!("Grants for {}", grantee.replace('\'', ""));
    let mut out = ExecutionOutput::empty_ok(lsn);
    out.columns = vec![simpledb_common::ColumnMeta::simple(header, "VARCHAR")];
    out.rows = rows;
    Ok(out)
}

pub fn execute_show_warnings(lsn: Lsn) -> ExecutionOutput {
    let rows = crate::session::get_warnings()
        .into_iter()
        .map(|w| drow![w.level, i64::from(w.code), w.message])
        .collect();
    show_out("Level Code:INT Message:TEXT", rows, lsn)
}

pub fn execute_show_errors(lsn: Lsn) -> ExecutionOutput {
    let rows = crate::session::get_warnings()
        .into_iter()
        .filter(|w| w.level.eq_ignore_ascii_case("Error"))
        .map(|w| drow![w.level, i64::from(w.code), w.message])
        .collect();
    show_out("Level Code:INT Message:TEXT", rows, lsn)
}

pub fn execute_show_count_warnings(lsn: Lsn) -> ExecutionOutput {
    simple_out(
        vec![("@@session.warning_count", "BIGINT")],
        vec![drow![crate::session::warning_count() as i64]],
        lsn,
    )
}

pub fn execute_show_count_errors(lsn: Lsn) -> ExecutionOutput {
    simple_out(
        vec![("@@session.error_count", "BIGINT")],
        vec![drow![crate::session::error_count() as i64]],
        lsn,
    )
}

pub fn execute_show_routine_status(
    filter: Option<&ShowStatementFilter>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let out = simple_out(
        vec![
            ("Db", "VARCHAR"),
            ("Name", "VARCHAR"),
            ("Type", "VARCHAR"),
            ("Definer", "VARCHAR"),
            ("Modified", "TIMESTAMP"),
            ("Created", "TIMESTAMP"),
            ("Security_type", "VARCHAR"),
            ("Comment", "TEXT"),
            ("character_set_client", "VARCHAR"),
            ("collation_connection", "VARCHAR"),
            ("Database Collation", "VARCHAR"),
        ],
        Vec::new(),
        lsn,
    );
    apply_show_where(out, filter)
}

pub fn execute_show_events(
    filter: Option<&ShowStatementFilter>,
    lsn: Lsn,
) -> DbResult<ExecutionOutput> {
    let out = simple_out(
        vec![
            ("Db", "VARCHAR"),
            ("Name", "VARCHAR"),
            ("Definer", "VARCHAR"),
            ("Time zone", "VARCHAR"),
            ("Type", "VARCHAR"),
            ("Execute at", "TIMESTAMP"),
            ("Interval value", "VARCHAR"),
            ("Interval field", "VARCHAR"),
            ("Starts", "TIMESTAMP"),
            ("Ends", "TIMESTAMP"),
            ("Status", "VARCHAR"),
            ("Originator", "BIGINT"),
            ("character_set_client", "VARCHAR"),
            ("collation_connection", "VARCHAR"),
            ("Database Collation", "VARCHAR"),
        ],
        Vec::new(),
        lsn,
    );
    apply_show_where(out, filter)
}

fn kv_zip<T: ToString>(names: &str, vals: &[T], like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let mut rows = Vec::new();
    for (k, v) in names.split_whitespace().zip(vals) {
        if match_show_like(k, like) {
            rows.push(drow![k, v.to_string()]);
        }
    }
    show_out("Variable_name Value", rows, lsn)
}

pub fn execute_show_variables(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let q = &ctx.tenant.quota;
    let cs_srv = CONNECTION_CHARSET;
    let cs_client = crate::session::character_set_client();
    let cs_conn = crate::session::character_set_connection();
    let cs_results = crate::session::character_set_results();
    let coll_srv = crate::session::DEFAULT_UTF8MB4_COLLATION.sql_name();
    let coll_conn = crate::session::collation_connection().sql_name();
    let on_off = |b: bool| if b { "ON".to_owned() } else { "OFF".to_owned() };
    let autocommit = on_off(crate::session::autocommit());
    let fk_checks = on_off(crate::session::foreign_key_checks());
    let tx_ro = on_off(crate::session::transaction_read_only() || ctx.tenant.is_read_only());
    let sql_auto_is_null = on_off(crate::session::sql_auto_is_null());
    let tz = crate::session::time_zone().canonical_name();
    let lock_wait = crate::session::innodb_lock_wait_timeout_secs()
        .unwrap_or(50)
        .to_string();
    let gc_max = crate::session::group_concat_max_len().to_string();
    let sql_mode = crate::session::sql_mode();
    let max_exec = crate::session::max_execution_time_ms()
        .unwrap_or(q.max_query_timeout_ms)
        .to_string();
    let stats_expiry = crate::session::information_schema_stats_expiry().to_string();
    let lc_time_names = crate::session::lc_time_names();
    let wait_timeout = crate::session::wait_timeout().to_string();
    let interactive_timeout = crate::session::interactive_timeout().to_string();
    let net_read_timeout = crate::session::net_read_timeout().to_string();
    let net_write_timeout = crate::session::net_write_timeout().to_string();
    let lock_wait_timeout = crate::session::lock_wait_timeout().to_string();
    let div_prec_inc = crate::session::div_precision_increment().to_string();

    let vars: Vec<(&str, String)> = vec![
        ("autocommit", autocommit),
        ("character_set_client", cs_client),
        ("character_set_connection", cs_conn),
        ("character_set_database", cs_srv.into()),
        ("character_set_results", cs_results),
        ("character_set_server", cs_srv.into()),
        ("collation_connection", coll_conn.into()),
        ("collation_database", coll_srv.into()),
        ("collation_server", coll_srv.into()),
        ("div_precision_increment", div_prec_inc),
        ("explicit_defaults_for_timestamp", "ON".into()),
        ("foreign_key_checks", fk_checks),
        ("group_concat_max_len", gc_max),
        ("gtid_executed", String::new()),
        ("gtid_mode", "OFF".into()),
        ("information_schema_stats_expiry", stats_expiry),
        ("innodb_lock_wait_timeout", lock_wait),
        ("interactive_timeout", interactive_timeout),
        ("lc_time_names", lc_time_names),
        ("lock_wait_timeout", lock_wait_timeout),
        ("log_bin", "OFF".into()),
        ("lower_case_table_names", "1".into()),
        ("max_allowed_packet", "67108864".into()),
        ("max_connections", q.max_concurrent_queries.to_string()),
        ("max_execution_time", max_exec),
        ("max_query_memory_bytes", q.max_query_memory_bytes.to_string()),
        ("max_scan_rows", q.max_scan_rows.to_string()),
        ("max_tenant_memory_bytes", q.max_tenant_memory_bytes.to_string()),
        ("net_read_timeout", net_read_timeout),
        ("net_write_timeout", net_write_timeout),
        ("sql_auto_is_null", sql_auto_is_null),
        ("sql_mode", sql_mode),
        ("system_time_zone", "UTC".into()),
        ("time_zone", tz),
        ("transaction_isolation", "REPEATABLE-READ".into()),
        ("transaction_read_only", tx_ro.clone()),
        ("tx_read_only", tx_ro),
        ("unique_checks", "ON".into()),
        ("version", MYSQL_VERSION.into()),
        (
            "version_comment",
            "SimpleDB Cloud-Native OLTP SQL & JSON Database".into(),
        ),
        ("wait_timeout", wait_timeout),
    ];
    let rows = vars
        .into_iter()
        .filter(|(k, _)| match_show_like(k, like))
        .map(|(k, v)| drow![k, v])
        .collect();
    show_out("Variable_name Value", rows, lsn)
}

pub fn execute_show_processlist(ctx: &ExecCtx<'_>, full: bool, lsn: Lsn) -> ExecutionOutput {
    let mut rows = Vec::new();
    if let Some(reg) = ctx.active_queries {
        let is_admin = ctx.tenant.is_tenant_admin();
        for q in reg.list(Some(ctx.tenant.tenant_id)) {
            if !is_admin && q.principal != ctx.tenant.principal {
                continue;
            }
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
            ]);
        }
    }
    show_out(
        "Id:BIGINT User Host db Command Time:BIGINT State Info:TEXT",
        rows,
        lsn,
    )
}

pub fn execute_show_status(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let tid = ctx.tenant.tenant_id;
    if !ctx.tenant.is_tenant_admin() {
        let active_q = ctx.active_queries.map_or(0, |r| {
            r.list(Some(tid))
                .into_iter()
                .filter(|q| q.principal == ctx.tenant.principal)
                .count() as u64
        });
        return kv_zip("Active_queries", &[active_q], like, lsn);
    }
    let active_q = ctx.active_queries.map_or(0, |r| r.list(Some(tid)).len() as u64);
    let tenant_hex_pfx = hex::encode(codec::tenant_key_prefix(tid));
    let held_locks = ctx
        .lock_mgr
        .snapshot_diagnostics()
        .entries
        .iter()
        .filter(|e| e.key_hex.starts_with(&tenant_hex_pfx))
        .count() as u64;
    // Non-default tenant admins only see tenant-scoped operational counters; global node/storage
    // engine counters are gated to the cluster/default operator tenant.
    if tid != simpledb_common::DEFAULT_TENANT_ID {
        return kv_zip(
            "Active_txns Active_queries Held_locks",
            &[ctx.active_txns as u64, active_q, held_locks],
            like,
            lsn,
        );
    }
    let s = ctx.engine.metrics_snapshot();
    let (vl, dl, we) = (s.visible_lsn, s.durable_lsn, s.writer_epoch);
    let (mi, m) = (s.manifest_id, s.active_memtable_bytes as u64);
    let (l0, l1) = (s.l0_sst_count as u64, s.l1_sst_count as u64);
    let (l2, gc) = (s.l2_plus_sst_count as u64, s.group_commit_batches);
    let (gt, o) = (s.group_commit_txns, &s.object_store);
    let (g, p) = (o.gets, o.puts + o.conditional_puts);
    let v = [
        vl,
        dl,
        we,
        mi,
        m,
        l0,
        l1,
        l2,
        gc,
        gt,
        g,
        p,
        s.cache.block_hits_l1,
        s.cache.block_hits_l2,
        s.cache.block_misses,
        s.scan_amp.range_scans_total,
        s.scan_amp.mvcc_versions_skipped,
        ctx.active_txns as u64,
        active_q,
        held_locks,
        ctx.lock_mgr.deadlocks_total(),
        ctx.plan_cache_stats.0,
        ctx.plan_cache_stats.1,
    ];
    kv_zip(STATUS_NAMES, &v, like, lsn)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql84_version_and_charset_collation_schemas() {
        assert!(MYSQL_VERSION.starts_with("8.4.4-SimpleDB-"));

        let cs = execute_show_charset(None, 0).unwrap();
        assert_eq!(cs.columns.len(), 4);
        assert_eq!(
            cs.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["Charset", "Description", "Default collation", "Maxlen"]
        );
        assert_eq!(cs.rows.len(), 6);

        let coll = execute_show_collation(None, 0).unwrap();
        assert_eq!(coll.columns.len(), 7);
        assert_eq!(
            coll.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["Collation", "Charset", "Id", "Default", "Compiled", "Sortlen", "Pad_attribute"]
        );
        // Verify exact MySQL IDs match Collation::id() and unified utf8mb4_general_ci default.
        let ai_ci = coll
            .rows
            .iter()
            .find(|r| r[0].as_str() == Some("utf8mb4_0900_ai_ci"))
            .unwrap();
        assert_eq!(ai_ci[2].as_i64(), Some(255));
        assert_eq!(ai_ci[3].as_str(), Some(""));
        assert_eq!(ai_ci[6].as_str(), Some("NO PAD"));

        let gen_ci = coll
            .rows
            .iter()
            .find(|r| r[0].as_str() == Some("utf8mb4_general_ci"))
            .unwrap();
        assert_eq!(gen_ci[2].as_i64(), Some(45));
        assert_eq!(gen_ci[3].as_str(), Some("Yes"));
        assert_eq!(gen_ci[6].as_str(), Some("PAD SPACE"));

        // Verify empty routine/event SHOW schemas have exact MySQL 8.0 column counts.
        assert_eq!(execute_show_routine_status(None, 0).unwrap().columns.len(), 11);
        assert_eq!(execute_show_events(None, 0).unwrap().columns.len(), 15);
    }

    #[test]
    fn information_schema_column_counts_match_mysql8() {
        let count = |name: &str| -> usize {
            let k = format!("{name}|");
            let spec = SP.split(';').find(|s| s.starts_with(&k)).unwrap();
            let expanded = spec[k.len()..]
                .replace("@T", "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME")
                .replace("@C", "CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME");
            expanded.split_whitespace().count()
        };
        assert_eq!(count("tables"), 21);
        assert_eq!(count("columns"), 22);
        assert_eq!(count("statistics"), 18);
        assert_eq!(count("table_constraints"), 7);
        assert_eq!(count("key_column_usage"), 12);
        assert_eq!(count("referential_constraints"), 11);
        assert_eq!(count("schemata"), 6);
        assert_eq!(count("views"), 10);
        assert_eq!(count("triggers"), 22);
        assert_eq!(count("processlist"), 8);
        assert_eq!(count("partitions"), 25);
        assert_eq!(count("character_sets"), 4);
        assert_eq!(count("collations"), 7);
        assert_eq!(count("collation_character_set_applicability"), 2);
        assert_eq!(count("user_privileges"), 4);
        assert_eq!(count("schema_privileges"), 5);
        assert_eq!(count("table_privileges"), 6);
        assert_eq!(count("routines"), 31);
        assert_eq!(count("parameters"), 16);
        assert_eq!(count("events"), 24);
        assert_eq!(count("files"), 38);
        assert_eq!(count("column_statistics"), 4);
    }
}
