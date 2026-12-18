export type Lsn = number | string;

export type NodeRole = 'primary' | 'replica' | 'router';
export type IsolationLevel = 'repeatable_read' | 'strict_snapshot' | 'read_committed';
export type Durability = 'sync' | 'async';
export type ReadPreference = 'auto' | 'primary' | 'replica' | 'replica_prefer';
export type IndexState = 'write_only' | 'ready';
export type TriggerTiming = 'before' | 'after';
export type TriggerEvent = 'insert' | 'update' | 'delete';

export interface ColumnMeta {
  name: string;
  type: string;
}

export interface QueryRequest {
  sql: string;
  params?: unknown[];
  database?: string;
  tx_id?: string;
  min_lsn?: Lsn;
  as_of_lsn?: Lsn;
  durability?: Durability;
  timeout_ms?: number;
}

export interface QueryResponse {
  columns: ColumnMeta[];
  rows: unknown[][];
  rows_affected: number;
  last_insert_id: number | null;
  lsn: Lsn;
  node_role: NodeRole;
  execution_ms: number;
  new_database?: string;
}

export interface BatchStatement {
  sql: string;
  params?: unknown[];
}

export interface QueryBatchRequest {
  database?: string;
  durability?: Durability;
  min_lsn?: Lsn;
  as_of_lsn?: Lsn;
  queries: BatchStatement[];
}

export interface QueryBatchResponse {
  results: QueryResponse[];
  lsn: Lsn;
  node_role: NodeRole;
  duration_ms: number;
}

export interface BatchTxRequest {
  database?: string;
  isolation?: IsolationLevel;
  durability?: Durability;
  statements: BatchStatement[];
}

export interface BatchTxResponse {
  results: QueryResponse[];
  commit_lsn: Lsn;
  duration_ms: number;
}

export interface BeginTxRequest {
  isolation?: IsolationLevel;
  read_only?: boolean;
}

export interface BeginTxResponse {
  tx_id: string;
  read_lsn: Lsn;
  expires_in_secs: number;
  node_role: NodeRole;
}

export interface CommitTxResponse {
  commit_lsn: Lsn;
  duration_ms: number;
}

export interface RollbackTxResponse {
  rolled_back: boolean;
}

export interface HealthInfo {
  status: string;
  role: NodeRole;
  cell_id?: string;
  visible_lsn: Lsn;
  writer_epoch?: number;
  active_txns?: number;
  // Router-specific fields
  primary_url?: string;
  primary_healthy?: boolean;
  healthy_replicas?: number;
  total_replicas?: number;
}

export interface ColumnSchemaSummary {
  name: string;
  data_type: string;
  nullable: boolean;
  primary_key: boolean;
  auto_increment: boolean;
  default_expr?: string;
  generated_expr?: string;
  generated_stored?: boolean;
  collation: string;
}

export interface IndexSchemaSummary {
  name: string;
  columns: string[];
  unique: boolean;
  kind: 'btree' | 'functional' | 'multivalued' | 'inverted' | string;
  expression?: string;
  state: IndexState;
}

export interface ForeignKeySchemaSummary {
  name: string;
  columns: string[];
  ref_table: string;
  ref_columns: string[];
  on_delete: string;
  on_update: string;
}

export interface CheckConstraintSummary {
  name: string;
  expr_sql: string;
}

export interface TableSchemaSummary {
  name: string;
  columns: ColumnSchemaSummary[];
  primary_key: string[];
  has_implicit_rowid: boolean;
  indexes: IndexSchemaSummary[];
  foreign_keys: ForeignKeySchemaSummary[];
  check_constraints: CheckConstraintSummary[];
  ddl: string;
}

export interface ViewSchemaSummary {
  name: string;
  columns: string[];
  query_sql: string;
  ddl: string;
}

export interface TriggerSchemaSummary {
  name: string;
  table_name: string;
  timing: TriggerTiming;
  event: TriggerEvent;
  body_sql: string;
}

export interface SchemaResponse {
  tenant: string;
  current_database: string;
  databases: string[];
  tables: TableSchemaSummary[];
  views: ViewSchemaSummary[];
  triggers: TriggerSchemaSummary[];
  lsn: Lsn;
  as_of_lsn?: Lsn;
  node_role: NodeRole;
}

export interface ApiErrorBody {
  code: number;
  sql_state: string;
  message: string;
  retryable: boolean;
}

export type AuthMode = 'api_key' | 'oidc';

export interface RbacGrant {
  database: string;
  table: string;
  privileges: string[];
}

export interface OidcPublicConfig {
  enabled: boolean;
  issuer: string;
  client_id?: string;
  authorization_endpoint?: string;
  token_endpoint?: string;
  scopes: string;
}

export interface AuthMeResponse {
  authenticated: boolean;
  principal: string;
  tenant: string;
  role: 'read_write' | 'read_only';
  rbac_roles: string[];
  grants: RbacGrant[];
  is_admin: boolean;
}

export interface ConnectionProfile {
  id: string;
  name: string;
  baseUrl: string; // "" for same-origin
  tenant: string;
  database: string;
  authMode?: AuthMode;
  apiKey: string;
  persistApiKey: boolean;
  readPreference: ReadPreference;
  durability: Durability;
  timeoutMs?: number;
}

export type ParamValueType = 'auto' | 'string' | 'number' | 'boolean' | 'null' | 'json' | 'hex';

export interface QueryParamItem {
  type: ParamValueType;
  value: string;
}

export interface SqlTab {
  id: string;
  title: string;
  sql: string;
  params: QueryParamItem[];
  rawParamsMode: boolean;
  rawParamsJson: string;
}

export interface QueryHistoryEntry {
  sessionId?: string;
  id: string;
  sql: string;
  database: string;
  tenant: string;
  timestamp: number;
  ok: boolean;
  executionMs: number;
  rowsCount: number;
  rowsAffected: number;
  lsn?: Lsn;
  errorMessage?: string;
  starred?: boolean;
}

export interface SqlSnippet {
  id: string;
  name: string;
  description?: string;
  sql: string;
  builtin?: boolean;
}

export interface ActiveTransactionState {
  txId: string;
  readLsn: Lsn;
  isolation: IsolationLevel;
  readOnly: boolean;
  expiresInSecs: number;
  lastActivityAt: number;
  savepoints: string[];
}

export interface ExecutionResultItem {
  id: string;
  sql: string;
  columns: ColumnMeta[];
  rows: unknown[][];
  rowsAffected: number;
  lastInsertId: number | null;
  lsn: Lsn;
  nodeRole: NodeRole;
  serverMs: number;
  clientMs: number;
  traceId?: string;
  routedVia?: string;
  newDatabase?: string;
  isStreamed?: boolean;
  isStreaming?: boolean;
  isExplain?: boolean;
}

export interface ExecutionErrorState {
  sql: string;
  status: number;
  code?: number;
  sqlState?: string;
  message: string;
  retryable?: boolean;
  traceId?: string;
  clientMs: number;
}
