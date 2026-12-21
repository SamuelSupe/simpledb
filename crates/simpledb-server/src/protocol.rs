use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::{Json, body::Body, response::{IntoResponse, Response}};
use bytes::Bytes;
use simpledb_catalog::{CheckConstraintDef, ForeignKeyDef, IndexDef, IndexKind, IndexState};
use simpledb_catalog::{TableSchema, TenantMeta, TriggerEvent, TriggerSchema};
use simpledb_catalog::{TriggerTiming, ViewSchema};
use simpledb_common::{ApiKeyRole, ColumnMeta, DEFAULT_DATABASE, DEFAULT_TENANT_SLUG, Datum};
use simpledb_common::{DbError, Durability, Epoch, IsolationLevel, Lsn, NodeRole, RbacGrant};
use simpledb_common::{RbacRole, TenantId, TenantQuota, TenantStatus};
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
}
pub const MAX_QUERY_PARAMS: usize = 65_536;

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
    pub struct PrepareRequest { pub sql: String, pub name: Option<String>, pub database: Option<String> }
    pub struct ExecutePreparedRequest { pub stmt_id: String, #[serde(default, deserialize_with = "de_bounded_params")] pub params: Vec<Datum>, pub tx_id: Option<String>, pub min_lsn: Option<Lsn>, pub as_of_lsn: Option<Lsn>, pub durability: Option<Durability>, pub timeout_ms: Option<u64> }
    pub struct UpsertRoleRequest { pub name: String, #[serde(default)] pub grants: Vec<RbacGrant> }
    pub struct AuthMeResponse { pub authenticated: bool, pub principal: String, pub tenant: String, pub role: ApiKeyRole, pub rbac_roles: Vec<String>, pub grants: Vec<RbacGrant>, pub is_admin: bool }
    pub struct QueryResponse { pub columns: Vec<ColumnMeta>, pub rows: Vec<Vec<Datum>>, pub rows_affected: u64, pub last_insert_id: Option<u64>, pub lsn: Lsn, pub node_role: NodeRole, pub execution_ms: f64, #[serde(skip_serializing_if = "Option::is_none")] pub new_database: Option<String>, #[serde(default, skip_serializing_if = "Vec::is_empty")] pub results: Vec<QueryResponse> }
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
    pub struct ErrorBody { pub code: u16, pub sql_state: String, pub message: String, pub retryable: bool, #[serde(skip_serializing_if = "Option::is_none")] pub statement_index: Option<usize> }
    pub struct ErrorResponse { pub error: ErrorBody }
}
macro_rules! summary_impls {
    ($($t:ty => fn $fn:ident($($arg:ident : $aty:ty),*) $body:block)*) => { $(impl $t { pub fn $fn($($arg: $aty),*) -> Self $body })* };
}
summary_impls! {
    QueryResponse => fn from_output(o: ExecutionOutput, node_role: NodeRole, execution_ms: f64) {
        Self { columns: o.columns, rows: o.rows, rows_affected: o.rows_affected, last_insert_id: o.last_insert_id, lsn: o.lsn, node_role, execution_ms, new_database: o.new_database, results: o.results.into_iter().map(|r| Self::from_output(r, node_role, 0.0)).collect() }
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
    TriggerSchemaSummary => fn from_schema(t: &TriggerSchema) { Self { name: t.name.clone(), table_name: t.table_name.clone(), timing: t.timing, event: t.event, body_sql: t.body_sql.clone() } }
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
            let e = self.0; let cat = e.metric_category(); let st = StatusCode::from_u16(e.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let body = ErrorResponse { error: ErrorBody { code: e.mysql_errno(), sql_state: e.sql_state().into(), message: e.to_string(), retryable: e.is_retryable(), statement_index } };
            let mut resp = (st, Json(body)).into_response();
            resp.extensions_mut().insert(ErrorMetricCategory(cat));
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
            buf.extend_from_slice(b",\"type\":"); push_json_str(&mut buf, &c.data_type); buf.push(b'}');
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
}
