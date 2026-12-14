use axum::Json;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{
    ApiKeyRecord, CheckConstraintDef, ForeignKeyDef, IndexDef, IndexKind, IndexState, TableSchema,
    TenantMeta, TriggerEvent, TriggerSchema, TriggerTiming, ViewSchema,
};
use simpledb_common::{
    ApiKeyRole, ColumnMeta, DEFAULT_DATABASE, DEFAULT_TENANT_SLUG, Datum, DbError, Durability,
    Epoch, IsolationLevel, Lsn, NodeRole, RbacGrant, RbacRole, TenantId, TenantQuota, TenantStatus,
};
use simpledb_sql::ExecutionOutput;
pub const HDR_TENANT: &str = "x-db-tenant";
pub const HDR_DATABASE: &str = "x-db-database";
pub const HDR_TX_ID: &str = "x-tx-id";
pub const HDR_IDEMPOTENCY_KEY: &str = "idempotency-key";
pub const HDR_MIN_LSN: &str = "x-db-min-lsn";
pub const HDR_AS_OF_LSN: &str = "x-db-as-of-lsn";
pub const HDR_READ_PREFERENCE: &str = "x-db-read-preference";
pub const HDR_READONLY: &str = "x-db-readonly";
pub const HDR_DURABILITY: &str = "x-db-durability";
pub const HDR_LSN: &str = "x-db-lsn";
pub const HDR_DURABLE_LSN: &str = "x-db-durable-lsn";
pub const HDR_NODE_ROLE: &str = "x-db-node-role";
pub const HDR_EXECUTION_MS: &str = "x-db-execution-ms";
pub const HDR_TIMEOUT_MS: &str = "x-db-timeout-ms";
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct QueryRequest {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Datum>,
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub tx_id: Option<String>,
    #[serde(default)]
    pub min_lsn: Option<Lsn>,
    #[serde(default)]
    pub as_of_lsn: Option<Lsn>,
    #[serde(default)]
    pub durability: Option<Durability>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PrepareRequest {
    pub sql: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub database: Option<String>,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ExecutePreparedRequest {
    pub stmt_id: String,
    #[serde(default)]
    pub params: Vec<Datum>,
    #[serde(default)]
    pub tx_id: Option<String>,
    #[serde(default)]
    pub min_lsn: Option<Lsn>,
    #[serde(default)]
    pub as_of_lsn: Option<Lsn>,
    #[serde(default)]
    pub durability: Option<Durability>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UpsertRoleRequest {
    pub name: String,
    #[serde(default)]
    pub grants: Vec<RbacGrant>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthMeResponse {
    pub authenticated: bool,
    pub principal: String,
    pub tenant: String,
    pub role: ApiKeyRole,
    pub rbac_roles: Vec<String>,
    pub grants: Vec<RbacGrant>,
    pub is_admin: bool,
}
#[derive(Debug, Clone, Serialize)]
pub struct QueryResponse {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Vec<Datum>>,
    pub rows_affected: u64,
    pub last_insert_id: Option<u64>,
    pub lsn: Lsn,
    pub node_role: NodeRole,
    pub execution_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_database: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub results: Vec<QueryResponse>,
}
impl QueryResponse {
    pub fn from_output(o: ExecutionOutput, node_role: NodeRole, execution_ms: f64) -> Self {
        Self {
            columns: o.columns,
            rows: o.rows,
            rows_affected: o.rows_affected,
            last_insert_id: o.last_insert_id,
            lsn: o.lsn,
            node_role,
            execution_ms,
            new_database: o.new_database,
            results: o
                .results
                .into_iter()
                .map(|r| Self::from_output(r, node_role, 0.0))
                .collect(),
        }
    }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BatchStatement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Datum>,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct QueryBatchRequest {
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub durability: Option<Durability>,
    #[serde(default)]
    pub min_lsn: Option<Lsn>,
    #[serde(default)]
    pub as_of_lsn: Option<Lsn>,
    pub queries: Vec<BatchStatement>,
}
#[derive(Debug, Clone, Serialize)]
pub struct QueryBatchResponse {
    pub results: Vec<QueryResponse>,
    pub lsn: Lsn,
    pub node_role: NodeRole,
    pub duration_ms: f64,
}
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct BeginTxRequest {
    #[serde(default)]
    pub isolation: Option<IsolationLevel>,
    #[serde(default)]
    pub read_only: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeginTxResponse {
    pub tx_id: String,
    pub read_lsn: Lsn,
    pub expires_in_secs: u64,
    pub node_role: NodeRole,
}
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct CommitTxRequest {
    #[serde(default)]
    pub tx_id: Option<String>,
    #[serde(default)]
    pub durability: Option<Durability>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitTxResponse {
    pub commit_lsn: Lsn,
    pub duration_ms: f64,
}
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct RollbackTxRequest {
    #[serde(default)]
    pub tx_id: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollbackTxResponse {
    pub rolled_back: bool,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BatchTxRequest {
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub isolation: Option<IsolationLevel>,
    #[serde(default)]
    pub durability: Option<Durability>,
    pub statements: Vec<BatchStatement>,
}
#[derive(Debug, Clone, Serialize)]
pub struct BatchTxResponse {
    pub results: Vec<QueryResponse>,
    pub commit_lsn: Lsn,
    pub duration_ms: f64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub role: NodeRole,
    pub cell_id: String,
    pub visible_lsn: Lsn,
    pub writer_epoch: Epoch,
    pub active_txns: usize,
    #[serde(default)]
    pub safe_ts: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnSchemaSummary {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub primary_key: bool,
    pub auto_increment: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_update_precision: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_expr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generated_expr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generated_stored: Option<bool>,
    pub collation: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexSchemaSummary {
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    pub state: IndexState,
}
impl IndexSchemaSummary {
    pub fn from_def(idx: &IndexDef) -> Self {
        let (kind, expression) = match &idx.kind {
            IndexKind::BTree => ("btree".into(), None),
            IndexKind::Functional { expr_sql } => ("functional".into(), Some(expr_sql.clone())),
            IndexKind::MultiValued {
                expr_sql,
                elem_type,
            } => (
                "multivalued".into(),
                Some(format!("CAST({expr_sql} AS {elem_type} ARRAY)")),
            ),
            IndexKind::Inverted(_) => ("inverted".into(), None),
        };
        Self {
            name: idx.name.clone(),
            columns: idx.columns.clone(),
            unique: idx.is_unique,
            kind,
            expression,
            state: idx.state,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForeignKeySchemaSummary {
    pub name: String,
    pub columns: Vec<String>,
    pub ref_table: String,
    pub ref_columns: Vec<String>,
    pub on_delete: String,
    pub on_update: String,
}
impl ForeignKeySchemaSummary {
    pub fn from_def(fk: &ForeignKeyDef) -> Self {
        Self {
            name: fk.name.clone(),
            columns: fk.columns.clone(),
            ref_table: fk.ref_table.clone(),
            ref_columns: fk.ref_columns.clone(),
            on_delete: fk.on_delete.sql_name().into(),
            on_update: fk.on_update.sql_name().into(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckConstraintSummary {
    pub name: String,
    pub expr_sql: String,
}
impl CheckConstraintSummary {
    pub fn from_def(ck: &CheckConstraintDef) -> Self {
        Self {
            name: ck.name.clone(),
            expr_sql: ck.expr_sql.clone(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableSchemaSummary {
    pub name: String,
    pub columns: Vec<ColumnSchemaSummary>,
    pub primary_key: Vec<String>,
    pub has_implicit_rowid: bool,
    pub indexes: Vec<IndexSchemaSummary>,
    pub foreign_keys: Vec<ForeignKeySchemaSummary>,
    pub check_constraints: Vec<CheckConstraintSummary>,
    pub ddl: String,
}
impl TableSchemaSummary {
    pub fn from_schema(s: &TableSchema) -> Self {
        let columns = s
            .visible_columns()
            .into_iter()
            .map(|(_, c)| ColumnSchemaSummary {
                name: c.name.clone(),
                data_type: c.sql_type(),
                nullable: c.nullable,
                primary_key: !s.has_implicit_rowid
                    && s.primary_key
                        .iter()
                        .any(|p| p.eq_ignore_ascii_case(&c.name)),
                on_update_precision: c.on_update_precision,
                auto_increment: c.auto_increment,
                default_expr: c.default_expr_sql.clone(),
                generated_expr: c.generated.as_ref().map(|g| g.expr_sql.clone()),
                generated_stored: c.generated.as_ref().map(|g| g.stored),
                collation: c.collation_name().into(),
            })
            .collect();
        Self {
            name: s.name.clone(),
            columns,
            primary_key: if s.has_implicit_rowid {
                Vec::new()
            } else {
                s.primary_key.clone()
            },
            has_implicit_rowid: s.has_implicit_rowid,
            indexes: s.indexes.iter().map(IndexSchemaSummary::from_def).collect(),
            foreign_keys: s
                .foreign_keys
                .iter()
                .map(ForeignKeySchemaSummary::from_def)
                .collect(),
            check_constraints: s
                .check_constraints
                .iter()
                .map(CheckConstraintSummary::from_def)
                .collect(),
            ddl: s.show_create_table(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViewSchemaSummary {
    pub name: String,
    pub columns: Vec<String>,
    pub query_sql: String,
    pub ddl: String,
}
impl ViewSchemaSummary {
    pub fn from_schema(v: &ViewSchema) -> Self {
        let qi = |s: &str| format!("`{}`", s.replace('`', "``"));
        let cols = if v.columns.is_empty() {
            String::new()
        } else {
            format!(
                " ({})",
                v.columns
                    .iter()
                    .map(|c| qi(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        Self {
            name: v.name.clone(),
            columns: v.columns.clone(),
            query_sql: v.query_sql.clone(),
            ddl: format!("CREATE VIEW {}{cols} AS {}", qi(&v.name), v.query_sql),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerSchemaSummary {
    pub name: String,
    pub table_name: String,
    pub timing: TriggerTiming,
    pub event: TriggerEvent,
    pub body_sql: String,
}
impl TriggerSchemaSummary {
    pub fn from_schema(t: &TriggerSchema) -> Self {
        Self {
            name: t.name.clone(),
            table_name: t.table_name.clone(),
            timing: t.timing,
            event: t.event,
            body_sql: t.body_sql.clone(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaResponse {
    pub tenant: String,
    pub current_database: String,
    pub databases: Vec<String>,
    pub tables: Vec<TableSchemaSummary>,
    pub views: Vec<ViewSchemaSummary>,
    pub triggers: Vec<TriggerSchemaSummary>,
    pub lsn: Lsn,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub as_of_lsn: Option<Lsn>,
    pub node_role: NodeRole,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CreateTenantRequest {
    pub slug: String,
    #[serde(default)]
    pub quota: Option<TenantQuota>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTenantResponse {
    pub tenant: TenantSummary,
    pub initial_api_key: String,
}
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct UpdateTenantRequest {
    #[serde(default)]
    pub status: Option<TenantStatus>,
    #[serde(default)]
    pub quota: Option<TenantQuota>,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IssueKeyRequest {
    pub role: ApiKeyRole,
    #[serde(default)]
    pub rbac_roles: Vec<String>,
    #[serde(default)]
    pub grants: Vec<RbacGrant>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IssueKeyResponse {
    pub key_id: String,
    pub role: ApiKeyRole,
    pub api_key: String,
    #[serde(default)]
    pub rbac_roles: Vec<String>,
    #[serde(default)]
    pub grants: Vec<RbacGrant>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantSummary {
    pub tenant_id: TenantId,
    pub slug: String,
    pub status: TenantStatus,
    pub quota: TenantQuota,
    pub api_keys: Vec<ApiKeySummary>,
    pub approx_storage_bytes: u64,
    pub created_at_unix: u64,
    #[serde(default)]
    pub rbac_roles: Vec<RbacRole>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeySummary {
    pub key_id: String,
    pub role: ApiKeyRole,
    pub created_at_unix: u64,
    #[serde(default)]
    pub rbac_roles: Vec<String>,
    #[serde(default)]
    pub grants: Vec<RbacGrant>,
}
impl TenantSummary {
    pub fn from_meta(m: &TenantMeta, approx_storage_bytes: u64) -> Self {
        Self {
            tenant_id: m.tenant_id,
            slug: m.slug.clone(),
            status: m.status,
            quota: m.quota.clone(),
            api_keys: m
                .api_keys
                .iter()
                .map(|k: &ApiKeyRecord| ApiKeySummary {
                    key_id: k.key_id.clone(),
                    role: k.role,
                    created_at_unix: k.created_at_unix,
                    rbac_roles: k.rbac_roles.clone(),
                    grants: k.grants.clone(),
                })
                .collect(),
            approx_storage_bytes,
            created_at_unix: m.created_at_unix,
            rbac_roles: m.rbac_roles.clone(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: u16,
    pub sql_state: String,
    pub message: String,
    pub retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub statement_index: Option<usize>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub error: ErrorBody,
}
pub struct ApiError(pub DbError);
impl From<DbError> for ApiError {
    fn from(e: DbError) -> Self {
        Self(e)
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        self.at_statement(None)
    }
}
impl ApiError {
    pub(crate) fn at_statement(self, statement_index: Option<usize>) -> Response {
        let e = self.0;
        let status =
            StatusCode::from_u16(e.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut resp = (
            status,
            Json(ErrorResponse {
                error: ErrorBody {
                    code: e.mysql_errno(),
                    sql_state: e.sql_state().into(),
                    message: e.to_string(),
                    retryable: e.is_retryable(),
                    statement_index,
                },
            }),
        )
            .into_response();
        if status == StatusCode::TOO_MANY_REQUESTS {
            resp.headers_mut()
                .insert("retry-after", HeaderValue::from_static("1"));
        }
        if matches!(e, DbError::TenantSuspended(_)) {
            resp.headers_mut()
                .insert("x-db-tenant-suspended", HeaderValue::from_static("1"));
        }
        resp
    }
}
pub fn header_str<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    h.get(name).and_then(|v| v.to_str().ok()).map(str::trim)
}
pub fn extract_tenant_slug(h: &HeaderMap) -> &str {
    header_str(h, HDR_TENANT)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_TENANT_SLUG)
}
pub fn extract_bearer_token(h: &HeaderMap) -> Option<&str> {
    header_str(h, "authorization")
        .and_then(|r| {
            r.strip_prefix("Bearer ")
                .or_else(|| r.strip_prefix("bearer "))
        })
        .map(str::trim)
}
pub fn extract_database(h: &HeaderMap, body_db: Option<&str>) -> String {
    body_db
        .filter(|s| !s.is_empty())
        .or_else(|| header_str(h, HDR_DATABASE).filter(|s| !s.is_empty()))
        .unwrap_or(DEFAULT_DATABASE)
        .to_string()
}
pub fn extract_u64_header(h: &HeaderMap, name: &str) -> Option<u64> {
    header_str(h, name).and_then(|s| s.parse().ok())
}
pub fn extract_durability(h: &HeaderMap, body_dur: Option<Durability>) -> Durability {
    body_dur.unwrap_or_else(|| {
        if header_str(h, HDR_DURABILITY).is_some_and(|s| s.eq_ignore_ascii_case("async")) {
            Durability::Async
        } else {
            Durability::Sync
        }
    })
}
#[inline]
fn fmt_u64_stack(mut v: u64, buf: &mut [u8; 20]) -> &[u8] {
    let mut pos = 20usize;
    loop {
        pos -= 1;
        buf[pos] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    &buf[pos..]
}
#[inline]
fn push_u64_json(out: &mut Vec<u8>, v: u64) {
    let mut tmp = [0u8; 20];
    out.extend_from_slice(fmt_u64_stack(v, &mut tmp));
}
#[inline]
fn push_i64_json(out: &mut Vec<u8>, v: i64) {
    if v < 0 {
        out.push(b'-');
        push_u64_json(out, v.unsigned_abs());
    } else {
        push_u64_json(out, v as u64);
    }
}
#[inline]
fn push_json_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if b < 0x20 || b == b'"' || b == b'\\' {
            if i > start {
                out.extend_from_slice(&bytes[start..i]);
            }
            match b {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                0x08 => out.extend_from_slice(b"\\b"),
                0x0c => out.extend_from_slice(b"\\f"),
                c => {
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    out.extend_from_slice(&[
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        HEX[(c >> 4) as usize],
                        HEX[(c & 0x0f) as usize],
                    ]);
                }
            }
            start = i + 1;
        }
    }
    if start < bytes.len() {
        out.extend_from_slice(&bytes[start..]);
    }
    out.push(b'"');
}
/// Zero-intermediate-struct JSON encoder for `ExecutionOutput` on `/v1/query` hot path.
/// Produces exact wire-compatible `QueryResponse` JSON with exact `Content-Length`.
pub fn encode_query_response_json(
    out: &ExecutionOutput,
    node_role: NodeRole,
    execution_ms: f64,
) -> Response {
    let est = 144 + out.columns.len() * 32 + out.rows.len() * (out.columns.len().max(1) * 16 + 4);
    let mut buf = Vec::with_capacity(est);
    buf.extend_from_slice(b"{\"columns\":[");
    for (i, c) in out.columns.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        buf.extend_from_slice(b"{\"name\":");
        push_json_str(&mut buf, &c.name);
        buf.extend_from_slice(b",\"type\":");
        push_json_str(&mut buf, &c.data_type);
        buf.push(b'}');
    }
    buf.extend_from_slice(b"],\"rows\":[");
    for (ri, row) in out.rows.iter().enumerate() {
        if ri > 0 {
            buf.push(b',');
        }
        buf.push(b'[');
        for (ci, d) in row.iter().enumerate() {
            if ci > 0 {
                buf.push(b',');
            }
            match d {
                Datum::Null => buf.extend_from_slice(b"null"),
                Datum::Bool(true) => buf.extend_from_slice(b"true"),
                Datum::Bool(false) => buf.extend_from_slice(b"false"),
                Datum::Int64(v) => push_i64_json(&mut buf, *v),
                Datum::UInt64(v) => push_u64_json(&mut buf, *v),
                Datum::String(s) | Datum::Enum(_, s) => push_json_str(&mut buf, s),
                other => {
                    let _ = serde_json::to_writer(&mut buf, other);
                }
            }
        }
        buf.push(b']');
    }
    buf.extend_from_slice(b"],\"rows_affected\":");
    push_u64_json(&mut buf, out.rows_affected);
    buf.extend_from_slice(b",\"last_insert_id\":");
    match out.last_insert_id {
        Some(id) => push_u64_json(&mut buf, id),
        None => buf.extend_from_slice(b"null"),
    }
    buf.extend_from_slice(b",\"lsn\":");
    push_u64_json(&mut buf, out.lsn);
    buf.extend_from_slice(match node_role {
        NodeRole::Primary => b",\"node_role\":\"primary\",\"execution_ms\":",
        NodeRole::Replica => b",\"node_role\":\"replica\",\"execution_ms\":",
        NodeRole::Router => b",\"node_role\":\"router\",\"execution_ms\":",
    });
    if execution_ms.is_finite() && (0.0..1e12).contains(&execution_ms) {
        let micros = (execution_ms * 1000.0).round() as u64;
        push_u64_json(&mut buf, micros / 1000);
        let frac = micros % 1000;
        buf.push(b'.');
        buf.push(b'0' + (frac / 100) as u8);
        buf.push(b'0' + ((frac / 10) % 10) as u8);
        buf.push(b'0' + (frac % 10) as u8);
    } else {
        buf.extend_from_slice(b"null");
    }
    if let Some(ref db) = out.new_database {
        buf.extend_from_slice(b",\"new_database\":");
        push_json_str(&mut buf, db);
    }
    buf.push(b'}');
    let body = Bytes::from(buf);
    let mut len_buf = [0u8; 20];
    let len_bytes = fmt_u64_stack(body.len() as u64, &mut len_buf);
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = StatusCode::OK;
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Ok(v) = HeaderValue::from_bytes(len_bytes) {
        h.insert(header::CONTENT_LENGTH, v);
    }
    resp
}
pub fn attach_db_headers(resp: &mut Response, lsn: Lsn, role: NodeRole, exec_ms: f64) {
    let h = resp.headers_mut();
    let mut u_buf = [0u8; 20];
    if let Ok(v) = HeaderValue::from_bytes(fmt_u64_stack(lsn, &mut u_buf)) {
        h.insert(HDR_LSN, v);
    }
    h.insert(
        HDR_NODE_ROLE,
        HeaderValue::from_static(match role {
            NodeRole::Primary => "primary",
            NodeRole::Replica => "replica",
            NodeRole::Router => "router",
        }),
    );
    if exec_ms.is_finite() && (0.0..1e12).contains(&exec_ms) {
        let centi = (exec_ms * 100.0).round() as u64;
        let whole = fmt_u64_stack(centi / 100, &mut u_buf);
        let mut ms_buf = [0u8; 24];
        let wl = whole.len();
        ms_buf[..wl].copy_from_slice(whole);
        ms_buf[wl] = b'.';
        ms_buf[wl + 1] = b'0' + ((centi / 10) % 10) as u8;
        ms_buf[wl + 2] = b'0' + (centi % 10) as u8;
        if let Ok(v) = HeaderValue::from_bytes(&ms_buf[..wl + 3]) {
            h.insert(HDR_EXECUTION_MS, v);
        }
    } else if let Ok(v) = HeaderValue::from_str(&format!("{exec_ms:.2}")) {
        h.insert(HDR_EXECUTION_MS, v);
    }
}
pub fn attach_durable_lsn_header(resp: &mut Response, durable_lsn: Lsn) {
    let mut u_buf = [0u8; 20];
    if let Ok(v) = HeaderValue::from_bytes(fmt_u64_stack(durable_lsn, &mut u_buf)) {
        resp.headers_mut().insert(HDR_DURABLE_LSN, v);
    }
}
