use axum::Json; use axum::http::{HeaderMap, HeaderValue, StatusCode}; use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use simpledb_catalog::{ApiKeyRecord, CheckConstraintDef, ForeignKeyDef, IndexDef, IndexKind, IndexState, TableSchema, TenantMeta, TriggerEvent, TriggerSchema, TriggerTiming, ViewSchema};
use simpledb_common::{ApiKeyRole, ColumnMeta, DEFAULT_DATABASE, DEFAULT_TENANT_SLUG, Datum, DbError, Durability, Epoch, IsolationLevel, Lsn, NodeRole, RbacGrant, RbacRole, TenantId, TenantQuota, TenantStatus};
use simpledb_sql::ExecutionOutput; pub const HDR_TENANT: &str = "x-db-tenant"; pub const HDR_DATABASE: &str = "x-db-database";
pub const HDR_TX_ID: &str = "x-tx-id"; pub const HDR_IDEMPOTENCY_KEY: &str = "idempotency-key";
pub const HDR_MIN_LSN: &str = "x-db-min-lsn"; pub const HDR_AS_OF_LSN: &str = "x-db-as-of-lsn";
pub const HDR_READ_PREFERENCE: &str = "x-db-read-preference"; pub const HDR_READONLY: &str = "x-db-readonly";
pub const HDR_DURABILITY: &str = "x-db-durability"; pub const HDR_LSN: &str = "x-db-lsn";
pub const HDR_DURABLE_LSN: &str = "x-db-durable-lsn"; pub const HDR_NODE_ROLE: &str = "x-db-node-role";
pub const HDR_EXECUTION_MS: &str = "x-db-execution-ms";
pub const HDR_TIMEOUT_MS: &str = "x-db-timeout-ms";
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct QueryRequest {
    pub sql: String, #[serde(default)] pub params: Vec<Datum>, #[serde(default)] pub database: Option<String>,
    #[serde(default)] pub tx_id: Option<String>, #[serde(default)] pub min_lsn: Option<Lsn>,
    #[serde(default)] pub as_of_lsn: Option<Lsn>, #[serde(default)] pub durability: Option<Durability>,
    #[serde(default)] pub timeout_ms: Option<u64>, }
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct PrepareRequest {
    pub sql: String, #[serde(default)] pub name: Option<String>, #[serde(default)] pub database: Option<String>,
}
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct ExecutePreparedRequest {
    pub stmt_id: String, #[serde(default)] pub params: Vec<Datum>, #[serde(default)] pub tx_id: Option<String>,
    #[serde(default)] pub min_lsn: Option<Lsn>, #[serde(default)] pub as_of_lsn: Option<Lsn>,
    #[serde(default)] pub durability: Option<Durability>, #[serde(default)] pub timeout_ms: Option<u64>,
}
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct UpsertRoleRequest {
    pub name: String, #[serde(default)] pub grants: Vec<RbacGrant>,
}
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct AuthMeResponse {
    pub authenticated: bool, pub principal: String, pub tenant: String, pub role: ApiKeyRole,
    pub rbac_roles: Vec<String>, pub grants: Vec<RbacGrant>, pub is_admin: bool,
}
#[derive(Debug, Clone, Serialize)] pub struct QueryResponse {
    pub columns: Vec<ColumnMeta>, pub rows: Vec<Vec<Datum>>, pub rows_affected: u64, pub last_insert_id: Option<u64>,
    pub lsn: Lsn, pub node_role: NodeRole, pub execution_ms: f64, #[serde(skip_serializing_if = "Option::is_none")] pub new_database: Option<String>,
    }
impl QueryResponse { pub fn from_output(o: ExecutionOutput, node_role: NodeRole, execution_ms: f64) -> Self {
        Self { columns: o.columns, rows: o.rows, rows_affected: o.rows_affected, last_insert_id: o.last_insert_id, lsn: o.lsn, node_role, execution_ms, new_database: o.new_database }
        } }
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct BatchStatement { pub sql: String, #[serde(default)] pub params: Vec<Datum> }
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct QueryBatchRequest {
    #[serde(default)] pub database: Option<String>, #[serde(default)] pub durability: Option<Durability>,
    #[serde(default)] pub min_lsn: Option<Lsn>, #[serde(default)] pub as_of_lsn: Option<Lsn>, pub queries: Vec<BatchStatement>, }
#[derive(Debug, Clone, Serialize)] pub struct QueryBatchResponse { pub results: Vec<QueryResponse>, pub lsn: Lsn, pub node_role: NodeRole, pub duration_ms: f64 }
#[derive(Debug, Clone, Deserialize, Serialize, Default)] pub struct BeginTxRequest { #[serde(default)] pub isolation: Option<IsolationLevel>, #[serde(default)] pub read_only: Option<bool> }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct BeginTxResponse { pub tx_id: String, pub read_lsn: Lsn, pub expires_in_secs: u64, pub node_role: NodeRole }
#[derive(Debug, Clone, Deserialize, Serialize, Default)] pub struct CommitTxRequest { #[serde(default)] pub tx_id: Option<String>, #[serde(default)] pub durability: Option<Durability> }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct CommitTxResponse { pub commit_lsn: Lsn, pub duration_ms: f64 }
#[derive(Debug, Clone, Deserialize, Serialize, Default)] pub struct RollbackTxRequest { #[serde(default)] pub tx_id: Option<String> }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct RollbackTxResponse { pub rolled_back: bool }
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct BatchTxRequest {
    #[serde(default)] pub database: Option<String>, #[serde(default)] pub isolation: Option<IsolationLevel>,
    #[serde(default)] pub durability: Option<Durability>, pub statements: Vec<BatchStatement>, }
#[derive(Debug, Clone, Serialize)] pub struct BatchTxResponse { pub results: Vec<QueryResponse>, pub commit_lsn: Lsn, pub duration_ms: f64 }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct HealthResponse { pub status: String, pub role: NodeRole, pub cell_id: String, pub visible_lsn: Lsn, pub writer_epoch: Epoch, pub active_txns: usize }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ColumnSchemaSummary {
    pub name: String, pub data_type: String, pub nullable: bool, pub primary_key: bool, pub auto_increment: bool,
    #[serde(default,skip_serializing_if="Option::is_none")] pub on_update_precision: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")] pub default_expr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")] pub generated_expr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")] pub generated_stored: Option<bool>, pub collation: String, }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct IndexSchemaSummary {
    pub name: String, pub columns: Vec<String>, pub unique: bool, pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")] pub expression: Option<String>, pub state: IndexState, } impl IndexSchemaSummary {
    pub fn from_def(idx: &IndexDef) -> Self { let (kind, expression) = match &idx.kind { IndexKind::BTree => ("btree".into(), None),
            IndexKind::Functional { expr_sql } => ("functional".into(), Some(expr_sql.clone())),
            IndexKind::MultiValued { expr_sql, elem_type } => ("multivalued".into(), Some(format!("CAST({expr_sql} AS {elem_type} ARRAY)"))),
            IndexKind::Inverted(_) => ("inverted".into(), None), };
        Self { name: idx.name.clone(), columns: idx.columns.clone(), unique: idx.is_unique, kind, expression, state: idx.state } } }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForeignKeySchemaSummary { pub name: String, pub columns: Vec<String>, pub ref_table: String, pub ref_columns: Vec<String>, pub on_delete: String, pub on_update: String }
impl ForeignKeySchemaSummary { pub fn from_def(fk: &ForeignKeyDef) -> Self {
        Self { name: fk.name.clone(), columns: fk.columns.clone(), ref_table: fk.ref_table.clone(), ref_columns: fk.ref_columns.clone(), on_delete: fk.on_delete.sql_name().into(), on_update: fk.on_update.sql_name().into() }
        } }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct CheckConstraintSummary { pub name: String, pub expr_sql: String }
impl CheckConstraintSummary { pub fn from_def(ck: &CheckConstraintDef) -> Self { Self { name: ck.name.clone(), expr_sql: ck.expr_sql.clone() } } }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct TableSchemaSummary {
    pub name: String, pub columns: Vec<ColumnSchemaSummary>, pub primary_key: Vec<String>, pub has_implicit_rowid: bool,
    pub indexes: Vec<IndexSchemaSummary>, pub foreign_keys: Vec<ForeignKeySchemaSummary>, pub check_constraints: Vec<CheckConstraintSummary>, pub ddl: String,
    }
impl TableSchemaSummary { pub fn from_schema(s: &TableSchema) -> Self {
        let columns = s.visible_columns().into_iter().map(|(_, c)| ColumnSchemaSummary {
            name: c.name.clone(), data_type: c.data_type.to_string(), nullable: c.nullable,
            primary_key: !s.has_implicit_rowid && s.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&c.name)),
            on_update_precision: c.on_update_precision, auto_increment: c.auto_increment, default_expr: c.default_expr_sql.clone(),
            generated_expr: c.generated.as_ref().map(|g| g.expr_sql.clone()), generated_stored: c.generated.as_ref().map(|g| g.stored),
            collation: c.collation.sql_name().into(), }).collect(); Self {
            name: s.name.clone(), columns, primary_key: if s.has_implicit_rowid { Vec::new() } else { s.primary_key.clone() },
            has_implicit_rowid: s.has_implicit_rowid, indexes: s.indexes.iter().map(IndexSchemaSummary::from_def).collect(),
            foreign_keys: s.foreign_keys.iter().map(ForeignKeySchemaSummary::from_def).collect(),
            check_constraints: s.check_constraints.iter().map(CheckConstraintSummary::from_def).collect(), ddl: s.show_create_table(), } } }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ViewSchemaSummary { pub name: String, pub columns: Vec<String>, pub query_sql: String, pub ddl: String }
impl ViewSchemaSummary { pub fn from_schema(v: &ViewSchema) -> Self {
        let cols = if v.columns.is_empty() { String::new() } else { format!(" ({})", v.columns.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ")) };
        Self { name: v.name.clone(), columns: v.columns.clone(), query_sql: v.query_sql.clone(), ddl: format!("CREATE VIEW `{}`{cols} AS {}", v.name, v.query_sql) }
        } }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct TriggerSchemaSummary { pub name: String, pub table_name: String, pub timing: TriggerTiming, pub event: TriggerEvent, pub body_sql: String }
impl TriggerSchemaSummary {
    pub fn from_schema(t: &TriggerSchema) -> Self { Self { name: t.name.clone(), table_name: t.table_name.clone(), timing: t.timing, event: t.event, body_sql: t.body_sql.clone() } }
    }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct SchemaResponse {
    pub tenant: String, pub current_database: String, pub databases: Vec<String>, pub tables: Vec<TableSchemaSummary>,
    pub views: Vec<ViewSchemaSummary>, pub triggers: Vec<TriggerSchemaSummary>, pub lsn: Lsn,
    #[serde(skip_serializing_if = "Option::is_none")] pub as_of_lsn: Option<Lsn>, pub node_role: NodeRole, }
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct CreateTenantRequest { pub slug: String, #[serde(default)] pub quota: Option<TenantQuota> }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct CreateTenantResponse { pub tenant: TenantSummary, pub initial_api_key: String }
#[derive(Debug, Clone, Deserialize, Serialize, Default)] pub struct UpdateTenantRequest { #[serde(default)] pub status: Option<TenantStatus>, #[serde(default)] pub quota: Option<TenantQuota> }
#[derive(Debug, Clone, Deserialize, Serialize)] pub struct IssueKeyRequest {
    pub role: ApiKeyRole,
    #[serde(default)] pub rbac_roles: Vec<String>,
    #[serde(default)] pub grants: Vec<RbacGrant>,
}
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct IssueKeyResponse {
    pub key_id: String, pub role: ApiKeyRole, pub api_key: String,
    #[serde(default)] pub rbac_roles: Vec<String>,
    #[serde(default)] pub grants: Vec<RbacGrant>,
}
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct TenantSummary {
    pub tenant_id: TenantId, pub slug: String, pub status: TenantStatus, pub quota: TenantQuota,
    pub api_keys: Vec<ApiKeySummary>, pub approx_storage_bytes: u64, pub created_at_unix: u64,
    #[serde(default)] pub rbac_roles: Vec<RbacRole>, }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ApiKeySummary {
    pub key_id: String, pub role: ApiKeyRole, pub created_at_unix: u64,
    #[serde(default)] pub rbac_roles: Vec<String>,
    #[serde(default)] pub grants: Vec<RbacGrant>,
}
impl TenantSummary { pub fn from_meta(m: &TenantMeta, approx_storage_bytes: u64) -> Self { Self {
            tenant_id: m.tenant_id, slug: m.slug.clone(), status: m.status, quota: m.quota.clone(),
            api_keys: m.api_keys.iter().map(|k: &ApiKeyRecord| ApiKeySummary {
                key_id: k.key_id.clone(), role: k.role, created_at_unix: k.created_at_unix,
                rbac_roles: k.rbac_roles.clone(), grants: k.grants.clone(),
            }).collect(),
            approx_storage_bytes, created_at_unix: m.created_at_unix, rbac_roles: m.rbac_roles.clone(), } } }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ErrorBody { pub code: u16, pub sql_state: String, pub message: String, pub retryable: bool }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ErrorResponse { pub error: ErrorBody } pub struct ApiError(pub DbError);
impl From<DbError> for ApiError { fn from(e: DbError) -> Self { Self(e) } }
impl IntoResponse for ApiError { fn into_response(self) -> Response { let e = self.0;
        let status = StatusCode::from_u16(e.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut resp = (status, Json(ErrorResponse { error: ErrorBody { code: e.mysql_errno(), sql_state: e.sql_state().into(), message: e.to_string(), retryable: e.is_retryable() } })).into_response();
        if status == StatusCode::TOO_MANY_REQUESTS { resp.headers_mut().insert("retry-after", HeaderValue::from_static("1")); }
        if matches!(e, DbError::TenantSuspended(_)) { resp.headers_mut().insert("x-db-tenant-suspended", HeaderValue::from_static("1")); }
        resp } }
pub fn header_str<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> { h.get(name).and_then(|v| v.to_str().ok()).map(str::trim) }
pub fn extract_tenant_slug(h: &HeaderMap) -> &str { header_str(h, HDR_TENANT).filter(|s| !s.is_empty()).unwrap_or(DEFAULT_TENANT_SLUG) }
pub fn extract_bearer_token(h: &HeaderMap) -> Option<&str> { header_str(h, "authorization").and_then(|r| r.strip_prefix("Bearer ").or_else(|| r.strip_prefix("bearer "))).map(str::trim) }
pub fn extract_database(h: &HeaderMap, body_db: Option<&str>) -> String {
    body_db.filter(|s| !s.is_empty()).or_else(|| header_str(h, HDR_DATABASE).filter(|s| !s.is_empty())).unwrap_or(DEFAULT_DATABASE).to_string()
    }
pub fn extract_u64_header(h: &HeaderMap, name: &str) -> Option<u64> { header_str(h, name).and_then(|s| s.parse().ok()) }
pub fn extract_durability(h: &HeaderMap, body_dur: Option<Durability>) -> Durability {
    body_dur.unwrap_or_else(|| if header_str(h, HDR_DURABILITY).is_some_and(|s| s.eq_ignore_ascii_case("async")) { Durability::Async } else { Durability::Sync })
    }
pub fn attach_db_headers(resp: &mut Response, lsn: Lsn, role: NodeRole, exec_ms: f64) { let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&lsn.to_string()) { h.insert(HDR_LSN, v); }
    h.insert(HDR_NODE_ROLE, HeaderValue::from_static(match role { NodeRole::Primary => "primary", NodeRole::Replica => "replica", NodeRole::Router => "router" }));
    if let Ok(v) = HeaderValue::from_str(&format!("{exec_ms:.2}")) { h.insert(HDR_EXECUTION_MS, v); } }
pub fn attach_durable_lsn_header(resp: &mut Response, durable_lsn: Lsn) {
    if let Ok(v) = HeaderValue::from_str(&durable_lsn.to_string()) { resp.headers_mut().insert(HDR_DURABLE_LSN, v); } }
