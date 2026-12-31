use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::{Json, body::Body, response::{IntoResponse, Response}};
use bytes::{BufMut, Bytes, BytesMut};
use simpledb_catalog::{CheckConstraintDef, ForeignKeyDef, IndexDef, IndexKind, IndexState};
use simpledb_catalog::{TableSchema, TenantMeta, TriggerEvent, TriggerSchema};
use simpledb_catalog::{TriggerTiming, ViewSchema};
use simpledb_common::{ApiKeyRole, ColumnMeta, DEFAULT_DATABASE, DEFAULT_TENANT_SLUG, Datum};
use simpledb_common::{DbError, DbResult, Durability, Epoch, IsolationLevel, Lsn, NodeRole, RbacGrant};
use simpledb_common::{RbacRole, SqlWarning, TenantId, TenantQuota, TenantStatus};
use simpledb_sql::ExecutionOutput;
macro_rules! hdrs { ($($n:ident = $v:literal),* $(,)?) => { $(pub const $n: &str = $v;)* }; }
hdrs! {
    HDR_TENANT = "x-db-tenant", HDR_DATABASE = "x-db-database", HDR_TX_ID = "x-tx-id", HDR_NO_RECEIPT = "x-db-no-receipt",
    HDR_IDEMPOTENCY_KEY = "idempotency-key", HDR_MIN_LSN = "x-db-min-lsn",
    HDR_AS_OF_LSN = "x-db-as-of-lsn", HDR_READ_PREFERENCE = "x-db-read-preference",
    HDR_READONLY = "x-db-readonly", HDR_DURABILITY = "x-db-durability", HDR_LSN = "x-db-lsn",
    HDR_DURABLE_LSN = "x-db-durable-lsn", HDR_NODE_ROLE = "x-db-node-role",
    HDR_EXECUTION_MS = "x-db-execution-ms", HDR_TIMEOUT_MS = "x-db-timeout-ms",
    HDR_OUTCOME = "x-simpledb-outcome", HDR_CLIENT_TX_ID = "x-simpledb-tx-id",
    HDR_FK_CHECKS = "x-db-fk-checks", HDR_TIME_ZONE = "x-db-time-zone",
    HDR_LOCK_WAIT_TIMEOUT_MS = "x-db-lock-wait-timeout-ms",
    HDR_GROUP_CONCAT_MAX_LEN = "x-db-group-concat-max-len",
    HDR_CONN_ID = "x-db-conn-id",
    HDR_CLIENT_HOST = "x-db-client-host",
    HDR_ROWS_CHANGED = "x-db-rows-changed",
    HDR_TX_COMMITTED_IMPLICITLY = "x-db-tx-committed-implicitly",
    HDR_WARNINGS = "x-db-warnings",
    HDR_ERROR_KIND = "x-simpledb-error-kind",
}
pub const WIRE_QUERY_REQ_BIN_CONTENT_TYPE: &str = "application/vnd.simpledb.query-v1";
pub const WIRE_MULTI_BIN_CONTENT_TYPE: &str = "application/vnd.simpledb.multi-v1";
pub use simpledb_common::codec::{
    WIRE_MULTI_BIN_CONTENT_TYPE_V2, WIRE_QUERY_BIN_CONTENT_TYPE_V3,
};
const WIRE_QUERY_REQ_MAGIC: [u8; 4] = *b"SDQ1";
const WIRE_MULTI_BIN_MAGIC: [u8; 4] = *b"SDM1";
pub const MAX_QUERY_PARAMS: usize = 65_536;
/// Defense-in-depth limits on binary `SDQ1` `CELL_WIDE_DECIMAL` parameters (F-01),
/// preventing O(N^2) `BigDecimal::from_str` CPU DoS before `decode_row_cells_bytes`.
pub const MAX_BINARY_WIDE_DECIMAL_BYTES: usize = 512;
pub const MAX_BINARY_WIDE_DECIMAL_DIGITS: usize = 65;

fn prevalidate_binary_params(raw: &[u8]) -> DbResult<()> {
    let bad = |m: &str| DbError::SemanticError(format!("invalid binary query request: {m}"));
    let mut pos = 0usize;
    let take_n = |p: &mut usize, n: usize| -> DbResult<&[u8]> {
        let end = p.checked_add(n).ok_or_else(|| bad("params overflow"))?;
        let s = raw.get(*p..end).ok_or_else(|| bad("truncated params"))?;
        *p = end;
        Ok(s)
    };
    let count = u16::from_le_bytes(take_n(&mut pos, 2)?.try_into().unwrap()) as usize;
    if count > MAX_QUERY_PARAMS {
        return Err(DbError::SemanticError(format!(
            "parameter count exceeds limit ({MAX_QUERY_PARAMS})"
        )));
    }
    for _ in 0..count {
        let tag = take_n(&mut pos, 1)?[0];
        match tag {
            0 => {}                              // CELL_NULL
            1 => { take_n(&mut pos, 1)?; }       // CELL_BOOL
            7 => { take_n(&mut pos, 4)?; }       // CELL_DATE
            2 | 3 | 8 | 11 | 14 => {             // INT64, FLOAT64, TIMESTAMP, UINT64, TIME
                take_n(&mut pos, 8)?;
            }
            4 => { take_n(&mut pos, 16)?; }      // CELL_DECIMAL
            10 => return Err(bad("unexpected BlobRef param")), // CELL_JSONB_BLOB_REF
            13 => {                              // CELL_WIDE_DECIMAL
                let len = u32::from_le_bytes(take_n(&mut pos, 4)?.try_into().unwrap()) as usize;
                if len == 0 || len > MAX_BINARY_WIDE_DECIMAL_BYTES {
                    return Err(DbError::DataOutOfRange(format!(
                        "wide decimal parameter length {len} exceeds limit ({MAX_BINARY_WIDE_DECIMAL_BYTES})"
                    )));
                }
                let slice = take_n(&mut pos, len)?;
                let s = std::str::from_utf8(slice).map_err(|_| bad("invalid UTF-8 in wide decimal"))?;
                if s.contains(['e', 'E']) {
                    return Err(bad("scientific notation not allowed in wide decimal"));
                }
                let digits = s.bytes().filter(u8::is_ascii_digit).count();
                if digits == 0 || digits > MAX_BINARY_WIDE_DECIMAL_DIGITS {
                    return Err(DbError::DataOutOfRange(format!(
                        "wide decimal parameter digits {digits} exceeds limit ({MAX_BINARY_WIDE_DECIMAL_DIGITS})"
                    )));
                }
            }
            5 | 6 | 9 | 12 => {                  // STRING, BYTES, JSONB_INLINE, ENUM
                let len = u32::from_le_bytes(take_n(&mut pos, 4)?.try_into().unwrap()) as usize;
                take_n(&mut pos, len)?;
            }
            _ => return Err(bad("unknown param cell tag")),
        }
    }
    if pos != raw.len() {
        return Err(bad("trailing bytes in params"));
    }
    Ok(())
}

fn de_bounded_params<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Datum>, D::Error> {
    struct ParamsVisitor; impl<'de> serde::de::Visitor<'de> for ParamsVisitor {
        type Value = Vec<Datum>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a parameter array of at most {MAX_QUERY_PARAMS} elements")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1024)); while let Some(v) = seq.next_element()? {
                if out.len() >= MAX_QUERY_PARAMS {
                    return Err(serde::de::Error::custom(format!("parameter count exceeds limit ({MAX_QUERY_PARAMS})")));
                }
                out.push(v);
            }
            Ok(out)
        }
    }
    d.deserialize_seq(ParamsVisitor)
}
dto! {
    pub struct QueryRequest { pub sql: String, #[serde(default, deserialize_with = "de_bounded_params")] pub params: Vec<Datum>, pub database: Option<String>, pub tx_id: Option<String>, #[serde(default)] pub begin_tx: Option<BeginTxRequest>, pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub durability: Option<Durability>, pub timeout_ms: Option<u64> }
    pub struct PrepareRequest { pub sql: String, pub name: Option<String>, pub database: Option<String>, #[serde(default)] pub describe_only: bool }
    pub struct PrepareResponse { pub stmt_id: String, pub database: String, pub param_count: usize, pub statement_kind: String, pub created_at_unix: u64, pub exec_count: u64, #[serde(default, skip_serializing_if = "Vec::is_empty")] pub columns: Vec<ColumnMeta>, #[serde(default, skip_serializing_if = "Option::is_none")] pub route_template: Option<simpledb_common::native::RouteTemplate> }
    #[derive(Default)] #[serde(default)] pub struct SessionConfigRequest { pub sql_mode: Option<String>, pub foreign_key_checks: Option<bool>, pub time_zone: Option<String>, pub innodb_lock_wait_timeout: Option<u64>, pub group_concat_max_len: Option<u64>, pub conn_id: Option<u32>, pub client_host: Option<String>, pub character_set_client: Option<String>, pub character_set_connection: Option<String>, pub character_set_results: Option<String>, pub collation_connection: Option<String> }
    pub struct ExecutePreparedRequest { pub stmt_id: String, #[serde(default, deserialize_with = "de_bounded_params")] pub params: Vec<Datum>, pub tx_id: Option<String>, pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub durability: Option<Durability>, pub timeout_ms: Option<u64> }
    pub struct UpsertRoleRequest { pub name: String, #[serde(default)] pub grants: Vec<RbacGrant> }
    pub struct AuthMeResponse { pub authenticated: bool, pub principal: String, pub tenant: String, pub role: ApiKeyRole, pub rbac_roles: Vec<String>, pub grants: Vec<RbacGrant>, pub is_admin: bool }
    pub struct QueryResponse { pub columns: Vec<ColumnMeta>, pub rows: Vec<Vec<Datum>>, pub rows_affected: u64, pub last_insert_id: Option<u64>, pub lsn: Lsn, pub node_role: NodeRole, pub execution_ms: f64, #[serde(skip_serializing_if = "Option::is_none")] pub new_database: Option<String>, #[serde(default, skip_serializing_if = "Vec::is_empty")] pub results: Vec<QueryResponse>, #[serde(default, skip_serializing_if = "Option::is_none")] pub rows_changed: Option<u64>, #[serde(default, skip_serializing_if = "Vec::is_empty")] pub warnings: Vec<SqlWarning>, #[serde(default, skip_serializing_if = "std::ops::Not::not")] pub tx_committed_implicitly: bool }
    pub struct BatchStatement { pub sql: String, #[serde(default, deserialize_with = "de_bounded_params")] pub params: Vec<Datum> }
    pub struct QueryBatchRequest { pub database: Option<String>, pub durability: Option<Durability>, pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub queries: Vec<BatchStatement> }
    pub struct QueryBatchResponse { pub results: Vec<QueryResponse>, pub lsn: Lsn, pub node_role: NodeRole, pub duration_ms: f64 }
    #[derive(Default)] #[serde(default)] pub struct BeginTxRequest { pub isolation: Option<IsolationLevel>, pub read_only: Option<bool> }
    pub struct BeginTxResponse { pub tx_id: String, pub read_lsn: Lsn, pub expires_in_secs: u64, pub node_role: NodeRole }
    #[derive(Default)] #[serde(default)] pub struct CommitTxRequest { pub tx_id: Option<String>, pub durability: Option<Durability> }
    pub struct CommitTxResponse { pub commit_lsn: Lsn, pub duration_ms: f64 }
    #[derive(Default)] #[serde(default)] pub struct RollbackTxRequest { pub tx_id: Option<String> }
    pub struct RollbackTxResponse { pub rolled_back: bool }
    pub struct TxStatusResponse { pub tx_id: String, pub status: String, #[serde(skip_serializing_if = "Option::is_none")] pub commit_lsn: Option<Lsn>, pub writer_epoch: Epoch, pub node_role: NodeRole }
    pub struct BatchTxRequest { pub database: Option<String>, pub isolation: Option<IsolationLevel>, pub durability: Option<Durability>, pub statements: Vec<BatchStatement> }
    pub struct BatchTxResponse { pub results: Vec<QueryResponse>, pub commit_lsn: Lsn, pub duration_ms: f64 }
    pub struct HealthResponse { pub status: String, pub role: NodeRole, pub cell_id: String, pub visible_lsn: Lsn, pub writer_epoch: Epoch, pub active_txns: usize, #[serde(default)] pub safe_ts: u64 }
    pub struct ColumnSchemaSummary { pub name: String, pub data_type: String, pub nullable: bool, pub primary_key: bool, pub auto_increment: bool, #[serde(default, skip_serializing_if = "Option::is_none")] pub on_update_precision: Option<u8>, #[serde(skip_serializing_if = "Option::is_none")] pub default_expr: Option<String>, #[serde(skip_serializing_if = "Option::is_none")] pub generated_expr: Option<String>, #[serde(skip_serializing_if = "Option::is_none")] pub generated_stored: Option<bool>, pub collation: String }
    pub struct IndexSchemaSummary { pub name: String, pub columns: Vec<String>, pub unique: bool, pub kind: String, #[serde(skip_serializing_if = "Option::is_none")] pub expression: Option<String>, pub state: IndexState }
    pub struct ForeignKeySchemaSummary { pub name: String, pub columns: Vec<String>, pub ref_table: String, pub ref_columns: Vec<String>, pub on_delete: String, pub on_update: String }
    pub struct CheckConstraintSummary { pub name: String, pub expr_sql: String }
    pub struct TableSchemaSummary { pub name: String, pub columns: Vec<ColumnSchemaSummary>, pub primary_key: Vec<String>, pub has_implicit_rowid: bool, pub indexes: Vec<IndexSchemaSummary>, pub foreign_keys: Vec<ForeignKeySchemaSummary>, pub check_constraints: Vec<CheckConstraintSummary>, pub ddl: String }
    pub struct ViewSchemaSummary { pub name: String, pub columns: Vec<String>, pub query_sql: String, pub ddl: String }
    pub struct TriggerSchemaSummary { pub name: String, pub table_name: String, pub timing: TriggerTiming, pub event: TriggerEvent, pub body_sql: String }
    pub struct SchemaResponse { pub tenant: String, pub current_database: String, pub databases: Vec<String>, pub tables: Vec<TableSchemaSummary>, pub views: Vec<ViewSchemaSummary>, pub triggers: Vec<TriggerSchemaSummary>, pub lsn: Lsn, #[serde(skip_serializing_if = "Option::is_none")] pub as_of_lsn: Option<Lsn>, pub node_role: NodeRole }
    pub struct CreateTenantRequest { pub slug: String, pub quota: Option<TenantQuota> }
    pub struct CreateTenantResponse { pub tenant: TenantSummary, pub initial_api_key: String }
    #[derive(Default)] #[serde(default)] pub struct UpdateTenantRequest { pub status: Option<TenantStatus>, pub quota: Option<TenantQuota> }
    pub struct IssueKeyRequest { pub role: ApiKeyRole, #[serde(default)] pub rbac_roles: Vec<String>, #[serde(default)] pub grants: Vec<RbacGrant> }
    pub struct IssueKeyResponse { pub key_id: String, pub role: ApiKeyRole, pub api_key: String, #[serde(default)] pub rbac_roles: Vec<String>, #[serde(default)] pub grants: Vec<RbacGrant> }
    pub struct TenantSummary { pub tenant_id: TenantId, pub slug: String, pub status: TenantStatus, pub quota: TenantQuota, pub api_keys: Vec<ApiKeySummary>, pub approx_storage_bytes: u64, pub created_at_unix: u64, #[serde(default)] pub rbac_roles: Vec<RbacRole> }
    pub struct ApiKeySummary { pub key_id: String, pub role: ApiKeyRole, pub created_at_unix: u64, #[serde(default)] pub rbac_roles: Vec<String>, #[serde(default)] pub grants: Vec<RbacGrant> }
    pub struct ErrorBody { pub code: u16, pub sql_state: String, pub message: String, pub retryable: bool, #[serde(skip_serializing_if = "Option::is_none")] pub statement_index: Option<usize>, #[serde(default, skip_serializing_if = "Option::is_none")] pub kind: Option<String> }
    pub struct ErrorResponse { pub error: ErrorBody }
}
macro_rules! summary_impls {
    ($($t:ty => fn $fn:ident($($arg:ident : $aty:ty),*) $body:block)*) => { $(impl $t { pub fn $fn($($arg: $aty),*) -> Self $body })* };
}
summary_impls! {
    QueryResponse => fn from_output(o: ExecutionOutput, node_role: NodeRole, execution_ms: f64) {
        Self {
            columns: o.columns, rows: o.rows, rows_affected: o.rows_affected, last_insert_id: o.last_insert_id,
            lsn: o.lsn, node_role, execution_ms, new_database: o.new_database,
            results: o.results.into_iter().map(|r| Self::from_output(r, node_role, 0.0)).collect(),
            rows_changed: o.rows_changed, warnings: o.warnings, tx_committed_implicitly: o.tx_committed_implicitly,
        }
    }
    IndexSchemaSummary => fn from_def(i: &IndexDef) {
        let (kind, expression) = match &i.kind { IndexKind::BTree => ("btree", None), IndexKind::Functional { expr_sql } => ("functional", Some(expr_sql.clone())), IndexKind::MultiValued { expr_sql, elem_type } => ("multivalued", Some(format!("CAST({expr_sql} AS {elem_type} ARRAY)"))), IndexKind::Inverted(_) => ("inverted", None) };
        Self { name: i.name.clone(), columns: i.columns.clone(), unique: i.is_unique, kind: kind.into(), expression, state: i.state }
    }
    ForeignKeySchemaSummary => fn from_def(f: &ForeignKeyDef) {
        Self { name: f.name.clone(), columns: f.columns.clone(), ref_table: f.ref_table.clone(), ref_columns: f.ref_columns.clone(), on_delete: f.on_delete.sql_name().into(), on_update: f.on_update.sql_name().into() }
    }
    CheckConstraintSummary => fn from_def(c: &CheckConstraintDef) { Self { name: c.name.clone(), expr_sql: c.expr_sql.clone() } }
    TableSchemaSummary => fn from_schema(s: &TableSchema) {
        let columns = s.visible_columns().into_iter().map(|(_, c)| ColumnSchemaSummary { name: c.name.clone(), data_type: c.sql_type(), nullable: c.nullable, primary_key: !s.has_implicit_rowid && s.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&c.name)), on_update_precision: c.on_update_precision, auto_increment: c.auto_increment, default_expr: c.default_expr_sql.clone(), generated_expr: c.generated.as_ref().map(|g| g.expr_sql.clone()), generated_stored: c.generated.as_ref().map(|g| g.stored), collation: c.collation_name().into() }).collect();
        Self { name: s.name.clone(), columns, primary_key: if s.has_implicit_rowid { vec![] } else { s.primary_key.clone() }, has_implicit_rowid: s.has_implicit_rowid, indexes: s.indexes.iter().map(IndexSchemaSummary::from_def).collect(), foreign_keys: s.foreign_keys.iter().map(ForeignKeySchemaSummary::from_def).collect(), check_constraints: s.check_constraints.iter().map(CheckConstraintSummary::from_def).collect(), ddl: s.show_create_table() }
    }
    ViewSchemaSummary => fn from_schema(v: &ViewSchema) { Self { name: v.name.clone(), columns: v.columns.clone(), query_sql: v.query_sql.clone(), ddl: format_view_ddl(v) } }
    TriggerSchemaSummary => fn from_schema(t: &TriggerSchema) { Self { name: t.name.clone(), table_name: t.table_name.clone(), timing: t.timing, event: t.event, body_sql: simpledb_sql::triggers::format_trigger_body_mysql(&t.body_sql) } }
    TenantSummary => fn from_meta(m: &TenantMeta, approx_storage_bytes: u64) {
        let api_keys = m.api_keys.iter().map(|k| ApiKeySummary { key_id: k.key_id.clone(), role: k.role, created_at_unix: k.created_at_unix, rbac_roles: k.rbac_roles.clone(), grants: k.grants.clone() }).collect();
        Self { tenant_id: m.tenant_id, slug: m.slug.clone(), status: m.status, quota: m.quota.clone(), api_keys, approx_storage_bytes, created_at_unix: m.created_at_unix, rbac_roles: m.rbac_roles.clone() }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ErrorMetricCategory(pub &'static str);

pub struct ApiError(pub DbError);
impl From<DbError> for ApiError { fn from(e: DbError) -> Self { Self(e) } }
impl IntoResponse for ApiError { fn into_response(self) -> Response { self.at_statement(None) } }
impl ApiError {
    fns! {
        pub(crate) fn at_statement(self, statement_index: Option<usize>) -> Response {
            let e = self.0; let cat = e.metric_category(); let kind_str = e.error_kind();
            let st = StatusCode::from_u16(e.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let body = ErrorResponse { error: ErrorBody { code: e.mysql_errno(), sql_state: e.sql_state().into(), message: e.to_string(), retryable: e.is_retryable(), statement_index, kind: Some(kind_str.into()) } };
            let mut resp = (st, Json(body)).into_response();
            resp.extensions_mut().insert(ErrorMetricCategory(cat));
            resp.headers_mut().insert(HDR_ERROR_KIND, HeaderValue::from_static(kind_str));
            if st == StatusCode::TOO_MANY_REQUESTS { resp.headers_mut().insert("retry-after", HeaderValue::from_static("1")); }
            if matches!(e, DbError::TenantSuspended(_)) { resp.headers_mut().insert("x-db-tenant-suspended", HeaderValue::from_static("1")); }
            if matches!(e, DbError::WriterFenced | DbError::ServerBusy(_) | DbError::ReadOnly) { resp.headers_mut().insert(HDR_OUTCOME, HeaderValue::from_static("rejected")); }
            if matches!(e, DbError::CommitOutcomeUnknown(_)) { resp.headers_mut().insert(HDR_OUTCOME, HeaderValue::from_static("unknown")); }
            resp
        }
    }
}

pub fn header_str<'a>(h: &'a HeaderMap, n: &str) -> Option<&'a str> { h.get(n)?.to_str().ok().map(str::trim) }
const HEX: &[u8; 16] = b"0123456789abcdef";
fns! {
    pub(crate) fn quote_ident(s: &str) -> String { format!("`{}`", s.replace('`', "``")) }
    pub(crate) fn format_view_ddl(v: &ViewSchema) -> String {
        let cols = if v.columns.is_empty() { String::new() } else { format!(" ({})", v.columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ")) };
        format!("CREATE VIEW {}{cols} AS {}", quote_ident(&v.name), v.query_sql)
    }
    pub fn extract_tenant_slug(h: &HeaderMap) -> &str { header_str(h, HDR_TENANT).filter(|s| !s.is_empty()).unwrap_or(DEFAULT_TENANT_SLUG) }
    pub fn extract_bearer_token(h: &HeaderMap) -> Option<&str> { header_str(h, "authorization").and_then(|r| r.strip_prefix("Bearer ").or_else(|| r.strip_prefix("bearer "))).map(str::trim) }
    pub fn extract_database(h: &HeaderMap, body_db: Option<&str>) -> String { body_db.filter(|s| !s.is_empty()).or_else(|| header_str(h, HDR_DATABASE).filter(|s| !s.is_empty())).unwrap_or(DEFAULT_DATABASE).into() }
    pub fn extract_u64_header(h: &HeaderMap, n: &str) -> Option<u64> { header_str(h, n)?.parse().ok() }
    pub fn extract_durability(h: &HeaderMap, d: Option<Durability>) -> Durability {
        d.unwrap_or_else(|| if header_str(h, HDR_DURABILITY).is_some_and(|s| s.eq_ignore_ascii_case("async")) { Durability::Async } else { Durability::Sync })
    }
    fn role_str(r: NodeRole) -> &'static str { match r { NodeRole::Primary => "primary", NodeRole::Replica => "replica", NodeRole::Router => "router" } }
    #[inline] fn fmt_u64_stack(mut v: u64, buf: &mut [u8; 20]) -> &[u8] { let mut p = 20; loop { p -= 1; buf[p] = b'0' + (v % 10) as u8; v /= 10; ret_if!(v == 0, &buf[p..]); } }
    #[inline] fn push_u64_json(out: &mut Vec<u8>, v: u64) { let mut t = [0u8; 20]; out.extend_from_slice(fmt_u64_stack(v, &mut t)); }
    #[inline] fn push_json_str(out: &mut Vec<u8>, s: &str) {
        out.push(b'"'); let (bs, mut st) = (s.as_bytes(), 0); for (i, &b) in bs.iter().enumerate() {
            if b < 0x20 || b == b'"' || b == b'\\' {
                if i > st { out.extend_from_slice(&bs[st..i]); }
                match b {
                    b'"' => out.extend_from_slice(b"\\\""), b'\\' => out.extend_from_slice(b"\\\\"), b'\n' => out.extend_from_slice(b"\\n"),
                    b'\r' => out.extend_from_slice(b"\\r"), b'\t' => out.extend_from_slice(b"\\t"), 0x08 => out.extend_from_slice(b"\\b"),
                    0x0c => out.extend_from_slice(b"\\f"),
                    c => out.extend_from_slice(&[b'\\', b'u', b'0', b'0', HEX[(c >> 4) as usize], HEX[(c & 0x0f) as usize]]),
                }
                st = i + 1;
            }
        }
        if st < bs.len() { out.extend_from_slice(&bs[st..]); }
        out.push(b'"');
    }
    #[inline] fn civil_from_days(days: i64) -> (i32, u8, u8) {
        let z = days + 719_468; let era = z.div_euclid(146_097); let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1; let m = if mp < 10 { mp + 3 } else { mp - 9 };
        ((yoe as i64 + era * 400 + i64::from(m <= 2)) as i32, m as u8, d as u8)
    }
    #[inline] fn push_date_ymd(out: &mut Vec<u8>, y: u32, m: u8, d: u8) {
        out.extend_from_slice(&[b'0' + ((y / 1000) % 10) as u8, b'0' + ((y / 100) % 10) as u8, b'0' + ((y / 10) % 10) as u8, b'0' + (y % 10) as u8, b'-', b'0' + m / 10, b'0' + m % 10, b'-', b'0' + d / 10, b'0' + d % 10]);
    }
    #[inline] fn push_decimal_json(out: &mut Vec<u8>, d: simpledb_common::Decimal) {
        out.push(b'"'); if d.is_sign_negative() { out.push(b'-'); }
        let (scale, mut mag, mut digs) = (d.scale() as usize, d.mantissa().unsigned_abs(), [0u8; 32]); let mut pos = digs.len();
        loop { pos -= 1; digs[pos] = b'0' + (mag % 10) as u8; mag /= 10; if mag == 0 { break; } }
        let ds = &digs[pos..]; if scale == 0 { out.extend_from_slice(ds); }
        else if ds.len() <= scale { out.extend_from_slice(b"0."); out.resize(out.len() + scale - ds.len(), b'0'); out.extend_from_slice(ds); }
        else { let sp = ds.len() - scale; out.extend_from_slice(&ds[..sp]); out.push(b'.'); out.extend_from_slice(&ds[sp..]); }
        out.push(b'"');
    }
    #[inline] fn push_datum_json(buf: &mut Vec<u8>, d: &Datum) {
        match d {
            Datum::Null => buf.extend_from_slice(b"null"),
            Datum::Bool(true) => buf.extend_from_slice(b"true"), Datum::Bool(false) => buf.extend_from_slice(b"false"),
            Datum::Int64(v) => { if *v < 0 { buf.push(b'-'); } push_u64_json(buf, v.unsigned_abs()); }
            Datum::UInt64(v) => push_u64_json(buf, *v), Datum::String(s) | Datum::Enum(_, s) => push_json_str(buf, s),
            Datum::Decimal(dec) => push_decimal_json(buf, *dec),
            Datum::Bytes(b) => { buf.reserve(b.len() * 2 + 2); buf.push(b'"'); for &x in b.as_ref() { buf.extend_from_slice(&[HEX[(x >> 4) as usize], HEX[(x & 0x0f) as usize]]); } buf.push(b'"'); }
            Datum::Date(days) => {
                let (y, m, day) = civil_from_days(*days as i64);
                if (0..=9999).contains(&y) { buf.reserve(12); buf.push(b'"'); push_date_ymd(buf, y as u32, m, day); buf.push(b'"'); }
                else { let _ = serde_json::to_writer(&mut *buf, d); }
            }
            Datum::Timestamp(us) => {
                let (secs, sub) = (us.div_euclid(1_000_000), us.rem_euclid(1_000_000) as u32);
                let ((y, m, day), tod) = (civil_from_days(secs.div_euclid(86_400)), secs.rem_euclid(86_400) as u32); if (0..=9999).contains(&y) {
                    let (h, mi, s) = ((tod / 3600) as u8, ((tod / 60) % 60) as u8, (tod % 60) as u8);
                    let (a, b, c) = ((sub / 10_000) as u8, ((sub / 100) % 100) as u8, (sub % 100) as u8);
                    buf.reserve(28); buf.push(b'"'); push_date_ymd(buf, y as u32, m, day);
                    buf.extend_from_slice(&[b' ', b'0' + h / 10, b'0' + h % 10, b':', b'0' + mi / 10, b'0' + mi % 10, b':', b'0' + s / 10, b'0' + s % 10, b'.', b'0' + a / 10, b'0' + a % 10, b'0' + b / 10, b'0' + b % 10, b'0' + c / 10, b'0' + c % 10, b'"']);
                } else { let _ = serde_json::to_writer(&mut *buf, d); }
            }
            other => { let _ = serde_json::to_writer(&mut *buf, other); }
        }
    }
    #[inline] fn insert_u64_hdr(h: &mut HeaderMap, name: header::HeaderName, v: u64) {
        let mut b = [0u8; 20]; if let Ok(hv) = HeaderValue::from_bytes(fmt_u64_stack(v, &mut b)) { h.insert(name, hv); }
    }
    pub fn encode_query_response_json(out: &ExecutionOutput, role: NodeRole, exec_ms: f64) -> Response {
        let est = 144 + out.columns.len() * 32 + out.rows.len() * (out.columns.len().max(1) * 16 + 4); let mut buf = Vec::with_capacity(est);
        buf.extend_from_slice(b"{\"columns\":["); for (i, c) in out.columns.iter().enumerate() {
            if i > 0 { buf.push(b','); }
            buf.extend_from_slice(b"{\"name\":"); push_json_str(&mut buf, &c.name);
            buf.extend_from_slice(b",\"type\":"); push_json_str(&mut buf, &c.data_type);
            if let Some(ref t) = c.table { buf.extend_from_slice(b",\"table\":"); push_json_str(&mut buf, t); }
            if let Some(ref ot) = c.org_table { buf.extend_from_slice(b",\"org_table\":"); push_json_str(&mut buf, ot); }
            if let Some(ref on) = c.org_name { buf.extend_from_slice(b",\"org_name\":"); push_json_str(&mut buf, on); }
            if c.flags != 0 { buf.extend_from_slice(b",\"flags\":"); push_u64_json(&mut buf, u64::from(c.flags)); }
            if c.collation_id != 0 { buf.extend_from_slice(b",\"collation_id\":"); push_u64_json(&mut buf, u64::from(c.collation_id)); }
            buf.push(b'}');
        }
        buf.extend_from_slice(b"],\"rows\":["); for (ri, row) in out.rows.iter().enumerate() {
            if ri > 0 { buf.push(b','); }
            buf.push(b'['); for (ci, d) in row.iter().enumerate() { if ci > 0 { buf.push(b','); } push_datum_json(&mut buf, d); }
            buf.push(b']');
        }
        buf.extend_from_slice(b"],\"rows_affected\":"); push_u64_json(&mut buf, out.rows_affected); buf.extend_from_slice(b",\"last_insert_id\":");
        match out.last_insert_id { Some(id) => push_u64_json(&mut buf, id), None => buf.extend_from_slice(b"null") }
        buf.extend_from_slice(b",\"lsn\":"); push_u64_json(&mut buf, out.lsn);
        buf.extend_from_slice(b",\"node_role\":\""); buf.extend_from_slice(role_str(role).as_bytes()); buf.extend_from_slice(b"\",\"execution_ms\":");
        if exec_ms.is_finite() && (0.0..1e12).contains(&exec_ms) {
            let us = (exec_ms * 1000.0).round() as u64; push_u64_json(&mut buf, us / 1000); let f = us % 1000;
            buf.extend_from_slice(&[b'.', b'0' + (f / 100) as u8, b'0' + ((f / 10) % 10) as u8, b'0' + (f % 10) as u8]);
        } else { buf.extend_from_slice(b"null"); }
        if let Some(ref db) = out.new_database { buf.extend_from_slice(b",\"new_database\":"); push_json_str(&mut buf, db); }
        if let Some(rc) = out.rows_changed { buf.extend_from_slice(b",\"rows_changed\":"); push_u64_json(&mut buf, rc); }
        if !out.warnings.is_empty() {
            buf.extend_from_slice(b",\"warnings\":");
            let _ = serde_json::to_writer(&mut buf, &out.warnings);
        }
        if out.tx_committed_implicitly {
            buf.extend_from_slice(b",\"tx_committed_implicitly\":true");
        }
        buf.push(b'}'); let body = Bytes::from(buf); let len = body.len() as u64;
        let mut resp = Response::new(Body::from(body)); *resp.status_mut() = StatusCode::OK;
        resp.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        insert_u64_hdr(resp.headers_mut(), header::CONTENT_LENGTH, len); resp
    }
    pub fn attach_db_headers(resp: &mut Response, lsn: Lsn, role: NodeRole, exec_ms: f64) {
        let h = resp.headers_mut(); insert_u64_hdr(h, header::HeaderName::from_static(HDR_LSN), lsn);
        h.insert(HDR_NODE_ROLE, HeaderValue::from_static(role_str(role))); if exec_ms.is_finite() && (0.0..1e12).contains(&exec_ms) {
            let (centi, mut ub) = ((exec_ms * 100.0).round() as u64, [0u8; 20]);
            let w = fmt_u64_stack(centi / 100, &mut ub); let (mut mb, wl) = ([0u8; 24], w.len()); mb[..wl].copy_from_slice(w);
            mb[wl..wl + 3].copy_from_slice(&[b'.', b'0' + ((centi / 10) % 10) as u8, b'0' + (centi % 10) as u8]);
            if let Ok(v) = HeaderValue::from_bytes(&mb[..wl + 3]) { h.insert(HDR_EXECUTION_MS, v); }
        } else if let Ok(v) = HeaderValue::from_str(&format!("{exec_ms:.2}")) { h.insert(HDR_EXECUTION_MS, v); }
    }
    pub fn attach_durable_lsn_header(resp: &mut Response, lsn: Lsn) {
        insert_u64_hdr(resp.headers_mut(), header::HeaderName::from_static(HDR_DURABLE_LSN), lsn);
    }
    pub fn attach_query_meta_headers(resp: &mut Response, rows_changed: Option<u64>, warnings: &[SqlWarning], tx_committed_implicitly: bool) {
        let h = resp.headers_mut();
        if let Some(rc) = rows_changed {
            insert_u64_hdr(h, header::HeaderName::from_static(HDR_ROWS_CHANGED), rc);
        }
        if tx_committed_implicitly {
            h.insert(HDR_TX_COMMITTED_IMPLICITLY, HeaderValue::from_static("1"));
        }
        if !warnings.is_empty()
            && let Ok(raw) = serde_json::to_string(warnings)
            && raw.len() <= 8192
            && let Ok(hv) = HeaderValue::from_str(&raw)
        {
            h.insert(HDR_WARNINGS, hv);
        }
    }
    /// Decode compact binary `/v1/query` request (`application/vnd.simpledb.query-v1`, magic `SDQ1`).
    /// Preserves raw `Datum::Bytes` at 1x wire size with zero-copy `Bytes` slicing (zero `$smdb_hex` inflation).
    pub fn decode_binary_query_req(raw: &Bytes) -> DbResult<QueryRequest> {
        let buf = raw.as_ref();
        let mut pos = 0usize;
        let bad = |m: &str| DbError::SemanticError(format!("invalid binary query request: {m}"));
        let take_n = |p: &mut usize, n: usize| -> DbResult<&[u8]> {
            let end = p.checked_add(n).ok_or_else(|| bad("overflow"))?;
            let s = buf.get(*p..end).ok_or_else(|| bad("truncated"))?;
            *p = end;
            Ok(s)
        };
        let take_u32 = |p: &mut usize| -> DbResult<u32> {
            Ok(u32::from_le_bytes(take_n(p, 4)?.try_into().unwrap()))
        };
        let take_u64 = |p: &mut usize| -> DbResult<u64> {
            Ok(u64::from_le_bytes(take_n(p, 8)?.try_into().unwrap()))
        };
        let take_str = |p: &mut usize| -> DbResult<String> {
            let len = take_u32(p)? as usize;
            let bytes = take_n(p, len)?;
            std::str::from_utf8(bytes).map(ToOwned::to_owned).map_err(|_| bad("invalid UTF-8"))
        };
        if take_n(&mut pos, 4)? != WIRE_QUERY_REQ_MAGIC {
            return Err(bad("bad magic"));
        }
        let flags = take_n(&mut pos, 1)?[0];
        let sql = take_str(&mut pos)?;
        let database = if (flags & 1) != 0 { Some(take_str(&mut pos)?) } else { None };
        let tx_id = if (flags & 2) != 0 { Some(take_str(&mut pos)?) } else { None };
        let begin_tx = if (flags & 4) != 0 {
            let iso = match take_n(&mut pos, 1)?[0] {
                0 => Some(IsolationLevel::RepeatableRead),
                1 => Some(IsolationLevel::StrictSnapshot),
                2 => Some(IsolationLevel::ReadCommitted),
                255 => None,
                _ => return Err(bad("invalid isolation tag")),
            };
            let read_only = match take_n(&mut pos, 1)?[0] {
                0 => None,
                1 => Some(false),
                2 => Some(true),
                _ => return Err(bad("invalid read_only tag")),
            };
            Some(BeginTxRequest { isolation: iso, read_only })
        } else {
            None
        };
        let min_lsn = if (flags & 8) != 0 { Some(take_u64(&mut pos)?) } else { None };
        let as_of_lsn = if (flags & 16) != 0 { Some(take_u64(&mut pos)?) } else { None };
        let durability = if (flags & 32) != 0 {
            match take_n(&mut pos, 1)?[0] {
                0 => Some(Durability::Sync),
                1 => Some(Durability::Async),
                _ => return Err(bad("invalid durability tag")),
            }
        } else {
            None
        };
        let timeout_ms = if (flags & 64) != 0 { Some(take_u64(&mut pos)?) } else { None };
        let params = if (flags & 128) != 0 {
            let plen = take_u32(&mut pos)? as usize;
            let end = pos.checked_add(plen).ok_or_else(|| bad("params overflow"))?;
            if end > buf.len() { return Err(bad("truncated params")); }
            let slice = raw.slice(pos..end);
            pos = end;
            prevalidate_binary_params(&slice)?;
            let cells = simpledb_common::codec::decode_row_cells_bytes(&slice)?;
            if cells.len() > MAX_QUERY_PARAMS {
                return Err(DbError::SemanticError(format!("parameter count exceeds limit ({MAX_QUERY_PARAMS})")));
            }
            let mut out = Vec::with_capacity(cells.len());
            for cell in cells {
                match cell {
                    simpledb_common::codec::StoredCell::Inline(d) => out.push(d),
                    simpledb_common::codec::StoredCell::BlobRef(_) => return Err(bad("unexpected BlobRef param")),
                }
            }
            out
        } else {
            Vec::new()
        };
        if pos != buf.len() {
            return Err(bad("trailing bytes"));
        }
        Ok(QueryRequest { sql, params, database, tx_id, begin_tx, min_lsn, as_of_lsn, durability, timeout_ms })
    }
    /// Encode multi-statement or `/v1/tx/batch` results using `SDM2` binary framing where each
    /// sub-result uses `SDB3`, preserving `rows_changed`, arbitrary-size `warnings`, and
    /// `tx_committed_implicitly` losslessly.
    pub fn encode_binary_multi_resp_v2(results: &[ExecutionOutput], lsn: Lsn, commit_lsn: Lsn) -> DbResult<Bytes> {
        let subs: Vec<simpledb_common::codec::BinaryMultiSubResp<'_>> = results
            .iter()
            .map(|r| simpledb_common::codec::BinaryMultiSubResp {
                columns: &r.columns,
                rows: &r.rows,
                rows_affected: r.rows_affected,
                last_insert_id: r.last_insert_id,
                lsn: if r.lsn > 0 { r.lsn } else { lsn },
                commit_lsn,
                new_database: r.new_database.as_deref(),
                rows_changed: r.rows_changed,
                warnings: &r.warnings,
                tx_committed_implicitly: r.tx_committed_implicitly,
            })
            .collect();
        simpledb_common::codec::encode_binary_multi_resp_v2(&subs, lsn, commit_lsn)
    }
    /// Encode multi-statement or `/v1/tx/batch` results using compact `SDM1` binary framing,
    /// where each sub-result uses `simpledb_common::codec::encode_binary_query_resp` (`SDB1`/`SDB2`).
    pub fn encode_binary_multi_resp(results: &[ExecutionOutput], lsn: Lsn, commit_lsn: Lsn) -> DbResult<Bytes> {
        let mut out = BytesMut::with_capacity(32 + results.len() * 64);
        out.put_slice(&WIRE_MULTI_BIN_MAGIC);
        out.put_u64_le(lsn);
        out.put_u64_le(commit_lsn);
        let n = u32::try_from(results.len()).map_err(|_| DbError::Internal("too many results".into()))?;
        out.put_u32_le(n);
        for r in results {
            let sub_lsn = if r.lsn > 0 { r.lsn } else { lsn };
            let sub = simpledb_common::codec::encode_binary_query_resp(
                &r.columns,
                &r.rows,
                r.rows_affected,
                r.last_insert_id,
                sub_lsn,
                commit_lsn,
                r.new_database.as_deref(),
            )?;
            let len = u32::try_from(sub.len()).map_err(|_| DbError::Internal("binary sub-result exceeds u32".into()))?;
            out.put_u32_le(len);
            out.put_slice(&sub);
        }
        Ok(out.freeze())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::{ColumnFlags, ColumnMeta, Datum, SqlWarning};

    #[test]
    fn sdq1_binary_query_request_roundtrip_large_blob_and_time() {
        let blob = Bytes::from(vec![0xABu8; 9 * 1024 * 1024]); // 9 MiB binary param without hex inflation
        let params = vec![
            Datum::Int64(42),
            Datum::Bytes(blob.clone()),
            Datum::Time(-91_845_123_456),
        ];
        let encoded_params = simpledb_common::codec::try_encode_row_inline_ref(&params).unwrap();
        assert!(
            encoded_params.len() < blob.len() + 1024,
            "binary param encoding must stay ~1x size, got {} bytes",
            encoded_params.len()
        );

        let mut buf = BytesMut::new();
        buf.put_slice(&WIRE_QUERY_REQ_MAGIC);
        // flags: db(1) | tx_id(2) | timeout(64) | params(128)
        buf.put_u8(1 | 2 | 64 | 128);
        let put_s = |o: &mut BytesMut, s: &str| {
            o.put_u32_le(s.len() as u32);
            o.put_slice(s.as_bytes());
        };
        put_s(&mut buf, "INSERT INTO b VALUES (?, ?, ?)");
        put_s(&mut buf, "mydb");
        put_s(&mut buf, "tx-123");
        buf.put_u64_le(15_000);
        buf.put_u32_le(encoded_params.len() as u32);
        buf.put_slice(&encoded_params);

        let req = decode_binary_query_req(&buf.freeze()).unwrap();
        assert_eq!(req.sql, "INSERT INTO b VALUES (?, ?, ?)");
        assert_eq!(req.database.as_deref(), Some("mydb"));
        assert_eq!(req.tx_id.as_deref(), Some("tx-123"));
        assert_eq!(req.timeout_ms, Some(15_000));
        assert_eq!(req.params.len(), 3);
        assert_eq!(req.params[0], Datum::Int64(42));
        assert_eq!(req.params[1], Datum::Bytes(blob));
        assert_eq!(req.params[2], Datum::Time(-91_845_123_456));
    }

    #[test]
    fn sdm1_binary_multi_resp_preserves_raw_blob_and_rich_column_meta() {
        let mut rich_col = ColumnMeta::simple("payload", "ANY");
        rich_col.table = Some("blobs".into());
        rich_col.org_table = Some("blobs".into());
        rich_col.org_name = Some("payload".into());
        rich_col.flags = ColumnFlags::NOT_NULL | ColumnFlags::BINARY;
        rich_col.collation_id = 63;

        let mut out1 = ExecutionOutput::empty_ok(10);
        out1.columns = vec![rich_col];
        out1.rows = vec![vec![Datum::Bytes(Bytes::from_static(&[0xDE, 0xAD, 0xBE, 0xEF]))]];

        let mut out2 = ExecutionOutput::empty_ok(11);
        out2.columns = vec![ColumnMeta::simple("n", "BIGINT")];
        out2.rows = vec![vec![Datum::Int64(7)]];

        let encoded = encode_binary_multi_resp(&[out1, out2], 11, 11).unwrap();
        assert_eq!(&encoded[0..4], &WIRE_MULTI_BIN_MAGIC);
        let lsn = u64::from_le_bytes(encoded[4..12].try_into().unwrap());
        let commit_lsn = u64::from_le_bytes(encoded[12..20].try_into().unwrap());
        let count = u32::from_le_bytes(encoded[20..24].try_into().unwrap());
        assert_eq!((lsn, commit_lsn, count), (11, 11, 2));
        let mut pos = 24;
        let len1 = u32::from_le_bytes(encoded[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        let sub1 = encoded.slice(pos..pos + len1);
        let dec1 = simpledb_common::codec::decode_binary_query_resp(&sub1).unwrap();
        assert_eq!(dec1.columns[0].table.as_deref(), Some("blobs"));
        assert_eq!(dec1.columns[0].flags, ColumnFlags::NOT_NULL | ColumnFlags::BINARY);
        assert_eq!(dec1.columns[0].collation_id, 63);
        assert_eq!(dec1.rows, vec![vec![Datum::Bytes(Bytes::from_static(&[0xDE, 0xAD, 0xBE, 0xEF]))]]);
    }

    #[tokio::test]
    async fn json_encoder_matches_query_response_with_rich_meta_and_optional_fields() {
        let mut c = ColumnMeta::simple("id", "INT");
        c.table = Some("users".into());
        c.org_table = Some("users".into());
        c.org_name = Some("id".into());
        c.flags = ColumnFlags::NOT_NULL | ColumnFlags::PRI_KEY | ColumnFlags::AUTO_INCREMENT;
        c.collation_id = 63;
        let mut out = ExecutionOutput::empty_ok(5);
        out.columns = vec![c];
        out.rows = vec![vec![Datum::Int64(1)]];

        let fast_resp = encode_query_response_json(&out, NodeRole::Primary, 1.25);
        let fast_bytes = axum::body::to_bytes(fast_resp.into_body(), 1024 * 1024).await.unwrap();
        let fast_v: serde_json::Value = serde_json::from_slice(&fast_bytes).unwrap();
        let model_v = serde_json::to_value(QueryResponse::from_output(out, NodeRole::Primary, 1.25)).unwrap();
        assert_eq!(fast_v, model_v);

        let mut resp = QueryResponse::from_output(ExecutionOutput::empty_ok(1), NodeRole::Primary, 0.5);
        resp.rows_changed = Some(2);
        resp.tx_committed_implicitly = true;
        resp.warnings = vec![SqlWarning::warning(1265, "Data truncated")];
        let v = serde_json::to_value(&resp).unwrap();
        assert_eq!(v["rows_changed"], 2);
        assert_eq!(v["tx_committed_implicitly"], true);
        assert_eq!(v["warnings"][0]["code"], 1265);
    }

    #[tokio::test]
    async fn error_body_and_header_populate_structured_kind() {
        let cases = [
            (DbError::NodeDraining("draining".into()), "node_draining"),
            (DbError::SessionExpired("gone".into()), "session_expired"),
            (DbError::UnknownThreadId(99), "unknown_thread_id"),
            (DbError::LockWaitTimeout, "lock_wait_timeout"),
            (DbError::ReplicaStale { local_lsn: 1, required_lsn: 5 }, "replica_stale"),
            (DbError::PayloadTooLarge("big".into()), "payload_too_large"),
            (DbError::TransactionAborted("conflict".into()), "transaction_aborted"),
        ];
        for (err, expected_kind) in cases {
            let resp = ApiError::from(err).into_response();
            assert_eq!(
                resp.headers().get(HDR_ERROR_KIND).and_then(|v| v.to_str().ok()),
                Some(expected_kind),
                "missing or mismatched {HDR_ERROR_KIND} header"
            );
            let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
            let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(v["error"]["kind"], expected_kind);
        }
    }

    #[test]
    fn sdm2_binary_multi_resp_preserves_rows_changed_large_warnings_and_implicit_commit() {
        let mut out1 = ExecutionOutput::empty_ok(10);
        out1.rows_affected = 5;
        out1.rows_changed = Some(0);
        out1.warnings = (0..240)
            .map(|i| SqlWarning::warning(1265, format!("truncated column payload #{i:03} with padding text")))
            .collect();

        let mut out2 = ExecutionOutput::empty_ok(11);
        out2.tx_committed_implicitly = true;
        out2.rows_affected = 1;
        out2.rows_changed = Some(1);

        let encoded = encode_binary_multi_resp_v2(&[out1, out2], 11, 11).unwrap();
        let dec = simpledb_common::codec::decode_binary_multi_resp_v2(&encoded).unwrap();
        assert_eq!(dec.lsn, 11);
        assert_eq!(dec.commit_lsn, 11);
        assert_eq!(dec.results.len(), 2);
        assert_eq!(dec.results[0].rows_affected, 5);
        assert_eq!(dec.results[0].rows_changed, Some(0));
        assert_eq!(dec.results[0].warnings.len(), 240);
        assert_eq!(dec.results[0].warnings[239].code, 1265);
        assert!(!dec.results[0].tx_committed_implicitly);
        assert!(dec.results[1].tx_committed_implicitly);
        assert_eq!(dec.results[1].rows_changed, Some(1));
    }

    #[test]
    fn f01_sdq1_rejects_oversized_wide_decimal_before_bigint_parse() {
        let mk_sdq1_with_wide_dec = |dec_bytes: &[u8]| -> Bytes {
            let mut params = BytesMut::new();
            params.put_u16_le(1); // 1 cell
            params.put_u8(13); // CELL_WIDE_DECIMAL
            params.put_u32_le(dec_bytes.len() as u32);
            params.put_slice(dec_bytes);

            let mut buf = BytesMut::new();
            buf.put_slice(&WIRE_QUERY_REQ_MAGIC);
            buf.put_u8(128); // flags: params only
            let sql = "SELECT ?";
            buf.put_u32_le(sql.len() as u32);
            buf.put_slice(sql.as_bytes());
            buf.put_u32_le(params.len() as u32);
            buf.put_slice(&params);
            buf.freeze()
        };

        // 1. 500,000-digit WideDecimal DoS payload MUST fail immediately (< 100ms) before BigDecimal::from_str.
        let huge = vec![b'9'; 500_000];
        let t0 = std::time::Instant::now();
        let err = decode_binary_query_req(&mk_sdq1_with_wide_dec(&huge)).unwrap_err();
        assert!(
            matches!(err, DbError::DataOutOfRange(_)),
            "expected DataOutOfRange, got {err:?}"
        );
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(200),
            "oversized wide decimal rejection took too long: {:?}",
            t0.elapsed()
        );

        // 2. 66-digit WideDecimal (> 65 digits, aligned with `simpledb-common::codec`) rejected cleanly.
        let too_many_digits = vec![b'1'; 66];
        assert!(matches!(
            decode_binary_query_req(&mk_sdq1_with_wide_dec(&too_many_digits)),
            Err(DbError::DataOutOfRange(_))
        ));

        // 3. Scientific notation rejected cleanly.
        assert!(matches!(
            decode_binary_query_req(&mk_sdq1_with_wide_dec(b"1e99999")),
            Err(DbError::SemanticError(_))
        ));

        // 4. Valid 65-digit WideDecimal still decodes cleanly.
        let valid_65 = vec![b'7'; 65];
        let ok = decode_binary_query_req(&mk_sdq1_with_wide_dec(&valid_65)).unwrap();
        assert_eq!(ok.params.len(), 1);
        assert!(matches!(ok.params[0], Datum::WideDecimal(_)));
    }
}
