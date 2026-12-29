use serde::{Deserialize, Serialize};
use thiserror::Error;
pub type DbResult<T> = Result<T, DbError>;
/// A multi-table operation must retain the input that raised a lock conflict.
/// A primary key alone cannot identify the table in which it was encountered.
#[derive(Debug)]
pub struct InputError { pub input: Option<usize>, pub error: DbError }

impl InputError { pub fn at(input: usize) -> impl FnOnce(DbError) -> Self { move |error| Self { input: Some(input), error } } }

impl From<DbError> for InputError { fn from(error: DbError) -> Self { Self { input: None, error } } }
macro_rules! define_db_errors {
    ($( $v:ident $( ( $ty:ty ) )? $( { $( $fn:ident : $ft:ty ),* } )? => ($msg:literal, $e:literal, $st:literal, $h:literal, $r:literal, $kind:literal) ),* $(,)?) => {
        #[derive(Debug, Error, Clone, Serialize, Deserialize)] pub enum DbError { $( #[error($msg)] $v $( ( $ty ) )? $( { $( $fn : $ft ),* } )?, )* }
        impl DbError {
            fn meta(&self) -> (u16, &'static str, u16, bool, &'static str) {
                match self { $( define_db_errors!(@p $v $( ( $ty ) )? $( { $( $fn ),* } )?) => ($e, $st, $h, $r, $kind), )* } }
            pub fn mysql_errno(&self) -> u16 {
                match self {
                    Self::SqlSignal { errno, .. } => *errno,
                    _ => self.meta().0,
                }
            }
            pub fn sql_state(&self) -> &str {
                match self {
                    Self::SqlSignal { sql_state, .. } => sql_state.as_ref(),
                    _ => self.meta().1,
                }
            }
            pub fn http_status(&self) -> u16 { self.meta().2 }
            pub fn is_retryable(&self) -> bool { self.meta().3 }
            /// Stable machine-readable error kind tag for structured RPC/HTTP/proxy routing
            /// (eliminates brittle English message substring matching in server & MySQL proxy).
            pub fn error_kind(&self) -> &'static str { self.meta().4 }
            pub fn is_outcome_unknown(&self) -> bool { matches!(self, Self::CommitOutcomeUnknown(_)) }
            pub fn metric_category(&self) -> &'static str {
                match self {
                    Self::SyntaxError(_) => "syntax",
                    Self::SemanticError(_) | Self::ColumnNotFound(_) | Self::SavepointNotFound(_)
                    | Self::UnknownCollation(_) | Self::IllegalMixOfCollations(_) | Self::UnknownTimeZone(_)
                    | Self::UnknownSystemVariable(_) | Self::ColumnCountMismatch(_) | Self::AmbiguousColumn(_)
                    | Self::SubqueryMoreThanOneRow | Self::DuplicateColumn(_)
                    | Self::OnlyFullGroupBy(_) | Self::SqlSignal { .. } => "semantic",
                    Self::TypeError(_) | Self::DivisionByZero | Self::DataOutOfRange(_) | Self::DataTooLong(_)
                    | Self::InvalidJson(_) => "type_error",
                    Self::DatabaseNotFound(_) | Self::TableNotFound(_) | Self::IndexNotFound(_)
                    | Self::TransactionNotFound(_) | Self::TenantNotFound(_) | Self::KeyNotFound(_)
                    | Self::UnknownThreadId(_) => "not_found",
                    Self::SessionExpired(_) => "session_expired",
                    Self::DatabaseExists(_) | Self::TableExists(_) | Self::IndexExists(_)
                    | Self::TenantExists(_) | Self::NotNullViolation(_) | Self::DuplicateKey(_)
                    | Self::ForeignKeyViolation(_) | Self::ForeignKeyReferenced(_)
                    | Self::CheckConstraintViolation(_) | Self::NoDefaultForField(_) => "constraint",
                    Self::Deadlock => "deadlock",
                    Self::LockWaitTimeout | Self::LockNoWait => "lock_timeout",
                    Self::WriteConflict(_) | Self::KeyLocked { .. } | Self::StalePartitionEpoch { .. }
                    | Self::TransactionAborted(_) => "conflict",
                    Self::TsoUnavailable(_) => "tso",
                    Self::ReadOnly | Self::ReadOnlyTx => "read_only",
                    Self::WriterFenced => "fenced",
                    Self::CommitOutcomeUnknown(_) => "commit_unknown",
                    Self::ServerBusy(_) | Self::NodeDraining(_) => "busy",
                    Self::ReplicaStale { .. } => "replica_stale",
                    Self::Unauthorized(_) => "auth",
                    Self::Forbidden(_) | Self::TenantSuspended(_) => "forbidden",
                    Self::RateLimited(_) => "rate_limited",
                    Self::StorageQuotaExceeded(_) => "quota",
                    Self::QueryLimitExceeded(_) | Self::PayloadTooLarge(_) => "query_limit",
                    Self::QueryCancelled(_) => "cancelled",
                    Self::Storage(_) => "storage",
                    Self::Corruption(_) => "corruption",
                    Self::Unsupported(_) => "unsupported",
                    Self::Internal(_) => "internal",
                }
            }
        } };
    (@p $v:ident ( $ty:ty )) => { Self::$v(_) }; (@p $v:ident { $( $f:ident ),* }) => { Self::$v { .. } }; (@p $v:ident) => { Self::$v }; }

define_db_errors! {
    SyntaxError(String) => ("SQL syntax error: {0}", 1064, "42000", 400, false, "syntax_error"),
    SemanticError(String) => ("semantic error: {0}", 1054, "42S22", 400, false, "semantic_error"),
    TypeError(String) => ("type error: {0}", 1366, "22003", 400, false, "type_error"),
    DatabaseNotFound(String) => ("database '{0}' does not exist", 1049, "42000", 404, false, "database_not_found"),
    DatabaseExists(String) => ("database '{0}' already exists", 1007, "HY000", 409, false, "database_exists"),
    TableNotFound(String) => ("table '{0}' does not exist", 1146, "42S02", 404, false, "table_not_found"),
    TableExists(String) => ("table '{0}' already exists", 1050, "42S01", 409, false, "table_exists"),
    IndexNotFound(String) => ("index '{0}' does not exist", 1091, "42000", 404, false, "index_not_found"),
    IndexExists(String) => ("index '{0}' already exists", 1061, "42000", 409, false, "index_exists"),
    ColumnNotFound(String) => ("unknown column '{0}'", 1054, "42S22", 400, false, "column_not_found"),
    NotNullViolation(String) => ("column '{0}' cannot be null", 1048, "23000", 400, false, "not_null_violation"),
    DuplicateKey(String) => ("duplicate entry for key '{0}'", 1062, "23000", 409, false, "duplicate_key"),
    ForeignKeyViolation(String) => ("foreign key constraint fails (parent missing): {0}", 1452, "23000", 409, false, "foreign_key_violation"),
    ForeignKeyReferenced(String) => ("cannot delete or update a parent row (foreign key referenced): {0}", 1451, "23000", 409, false, "foreign_key_referenced"),
    CheckConstraintViolation(String) => ("check constraint violated: {0}", 3819, "HY000", 400, false, "check_constraint_violation"),
    SavepointNotFound(String) => ("savepoint '{0}' does not exist", 1305, "42000", 400, false, "savepoint_not_found"),
    DivisionByZero => ("division by zero", 1365, "22012", 400, false, "division_by_zero"),
    DataOutOfRange(String) => ("data truncated or out of range: {0}", 1264, "22003", 400, false, "data_out_of_range"),
    InvalidJson(String) => ("invalid JSON: {0}", 3140, "22032", 400, false, "invalid_json"),
    TransactionNotFound(String) => ("transaction not found or expired: {0}", 1305, "25000", 404, false, "transaction_not_found"),
    Deadlock => ("deadlock found when trying to get lock", 1213, "40001", 409, true, "deadlock"),
    LockWaitTimeout => ("lock wait timeout exceeded", 1205, "HY000", 408, true, "lock_wait_timeout"),
    LockNoWait => ("statement aborted because lock(s) could not be acquired immediately and NOWAIT is set", 3572, "HY000", 409, true, "lock_no_wait"),
    WriteConflict(String) => ("write conflict detected (serialization failure): {0}", 1020, "40001", 409, true, "write_conflict"),
    KeyLocked { primary_key_hex: String, primary_partition: u32, start_ts: u64, ttl_ms: u32 } => ("key locked by in-flight distributed txn start_ts={start_ts} primary_partition={primary_partition}", 1205, "40001", 409, true, "key_locked"),
    StalePartitionEpoch { table_id: u32, expected_epoch: u64, actual_epoch: u64 } => ("stale partition epoch for table {table_id}: expected {expected_epoch}, actual {actual_epoch}", 1205, "HY000", 409, true, "stale_partition_epoch"),
    TsoUnavailable(String) => ("global TSO unavailable: {0}", 1205, "HY000", 503, true, "tso_unavailable"),
    TransactionAborted(String) => ("distributed transaction aborted: {0}", 1205, "40001", 409, true, "transaction_aborted"),
    ReadOnly => ("server is read-only (cannot execute write on replica or read-only key)", 1290, "HY000", 403, false, "read_only"),
    WriterFenced => ("primary writer was fenced by a newer epoch", 1290, "HY000", 503, true, "writer_fenced"),
    CommitOutcomeUnknown(String) => ("commit outcome unknown after write dispatch (verify via tx status or idempotency replay): {0}", 1180, "08007", 503, false, "commit_outcome_unknown"),
    ServerBusy(String) => ("server busy (write backpressure or transient overload): {0}", 1205, "HY000", 503, true, "server_busy"),
    NodeDraining(String) => ("node draining: {0}", 1205, "HY000", 503, true, "node_draining"),
    ReplicaStale { local_lsn: u64, required_lsn: u64 } => ("replica stale: local LSN {local_lsn} < required LSN {required_lsn}", 1205, "HY000", 503, true, "replica_stale"),
    Unauthorized(String) => ("unauthorized: {0}", 1045, "28000", 401, false, "unauthorized"),
    Forbidden(String) => ("forbidden: {0}", 1044, "42000", 403, false, "forbidden"),
    TenantNotFound(String) => ("tenant '{0}' not found", 1049, "42000", 404, false, "tenant_not_found"),
    TenantExists(String) => ("tenant '{0}' already exists", 1007, "HY000", 409, false, "tenant_exists"),
    TenantSuspended(String) => ("tenant '{0}' is suspended or being deleted", 1290, "HY000", 403, false, "tenant_suspended"),
    RateLimited(String) => ("tenant rate or concurrency limit reached: {0}", 1226, "42000", 429, true, "rate_limited"),
    StorageQuotaExceeded(String) => ("tenant storage quota exceeded: {0}", 1114, "HY000", 507, false, "storage_quota_exceeded"),
    QueryLimitExceeded(String) => ("query limit exceeded: {0}", 3024, "HY000", 408, false, "query_limit_exceeded"),
    QueryCancelled(String) => ("query execution was interrupted: {0}", 1317, "70100", 408, false, "query_cancelled"),
    Storage(String) => ("storage error: {0}", 1030, "HY000", 500, false, "storage"),
    Corruption(String) => ("corrupted data: {0}", 1034, "HY000", 500, false, "corruption"),
    Unsupported(String) => ("unsupported feature: {0}", 1235, "42000", 400, false, "unsupported"),
    Internal(String) => ("internal error: {0}", 1105, "HY000", 500, false, "internal"),
    UnknownCollation(String) => ("unknown collation: '{0}'", 1273, "HY000", 400, false, "unknown_collation"),
    IllegalMixOfCollations(String) => ("illegal mix of collations: {0}", 1267, "HY000", 400, false, "illegal_mix_of_collations"),
    UnknownTimeZone(String) => ("unknown or incorrect time zone: '{0}'", 1298, "HY000", 400, false, "unknown_time_zone"),
    UnknownSystemVariable(String) => ("unknown system variable '{0}'", 1193, "HY000", 400, false, "unknown_system_variable"),
    ReadOnlyTx => ("cannot execute statement in a READ ONLY transaction", 1792, "25006", 403, false, "read_only_tx"),
    NoDefaultForField(String) => ("field '{0}' doesn't have a default value", 1364, "HY000", 400, false, "no_default_for_field"),
    DataTooLong(String) => ("data too long for column {0}", 1406, "22001", 400, false, "data_too_long"),
    PayloadTooLarge(String) => ("got a packet bigger than 'max_allowed_packet' bytes: {0}", 1153, "08S01", 413, false, "payload_too_large"),
    ColumnCountMismatch(String) => ("column count doesn't match value count: {0}", 1136, "21S01", 400, false, "column_count_mismatch"),
    AmbiguousColumn(String) => ("column '{0}' is ambiguous", 1052, "23000", 400, false, "ambiguous_column"),
    SubqueryMoreThanOneRow => ("subquery returns more than 1 row", 1242, "21000", 400, false, "subquery_more_than_one_row"),
    DuplicateColumn(String) => ("duplicate column name '{0}'", 1060, "42S21", 400, false, "duplicate_column"),
    KeyNotFound(String) => ("key '{0}' doesn't exist in table", 1176, "42000", 400, false, "key_not_found"),
    OnlyFullGroupBy(String) => ("{0}", 1055, "42000", 400, false, "only_full_group_by"),
    SqlSignal { errno: u16, sql_state: Box<str>, message: Box<str> } => ("{message}", 1644, "45000", 400, false, "sql_signal"),
    SessionExpired(String) => ("invalid or expired SQL session: {0}", 1054, "HY000", 410, false, "session_expired"),
    UnknownThreadId(u64) => ("Unknown thread id: {0}", 1094, "HY000", 404, false, "unknown_thread_id"),
}

/// Machine-readable error kind tag for cluster generation mismatch (HTTP 409).
pub const ERROR_KIND_GENERATION_MISMATCH: &str = "generation_mismatch";

const _: () = assert!(std::mem::size_of::<DbError>() <= 48);
