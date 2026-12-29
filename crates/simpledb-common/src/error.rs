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
    ($( $v:ident $( ( $ty:ty ) )? $( { $( $fn:ident : $ft:ty ),* } )? => ($msg:literal, $e:literal, $st:literal, $h:literal, $r:literal) ),* $(,)?) => {
        #[derive(Debug, Error, Clone, Serialize, Deserialize)] pub enum DbError { $( #[error($msg)] $v $( ( $ty ) )? $( { $( $fn : $ft ),* } )?, )* }
        impl DbError {
            fn meta(&self) -> (u16, &'static str, u16, bool) {
                match self { $( define_db_errors!(@p $v $( ( $ty ) )? $( { $( $fn ),* } )?) => ($e, $st, $h, $r), )* } }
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
            pub fn http_status(&self) -> u16 { self.meta().2 } pub fn is_retryable(&self) -> bool { self.meta().3 }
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
                    | Self::TransactionNotFound(_) | Self::TenantNotFound(_) | Self::KeyNotFound(_) => "not_found",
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
                    Self::ServerBusy(_) => "busy",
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
define_db_errors! { SyntaxError(String) => ("SQL syntax error: {0}", 1064, "42000", 400, false),
SemanticError(String) => ("semantic error: {0}", 1054, "42S22", 400, false),
TypeError(String) => ("type error: {0}", 1366, "22003", 400, false),
DatabaseNotFound(String) => ("database '{0}' does not exist", 1049, "42000", 404, false),
DatabaseExists(String) => ("database '{0}' already exists", 1007, "HY000", 409, false),
TableNotFound(String) => ("table '{0}' does not exist", 1146, "42S02", 404, false),
TableExists(String) => ("table '{0}' already exists", 1050, "42S01", 409, false),
IndexNotFound(String) => ("index '{0}' does not exist", 1091, "42000", 404, false),
IndexExists(String) => ("index '{0}' already exists", 1061, "42000", 409, false),
ColumnNotFound(String) => ("unknown column '{0}'", 1054, "42S22", 400, false),
NotNullViolation(String) => ("column '{0}' cannot be null", 1048, "23000", 400, false),
DuplicateKey(String) => ("duplicate entry for key '{0}'", 1062, "23000", 409, false),
ForeignKeyViolation(String) => ("foreign key constraint fails (parent missing): {0}", 1452, "23000", 409, false),
ForeignKeyReferenced(String) => ("cannot delete or update a parent row (foreign key referenced): {0}", 1451, "23000", 409, false),
CheckConstraintViolation(String) => ("check constraint violated: {0}", 3819, "HY000", 400, false),
SavepointNotFound(String) => ("savepoint '{0}' does not exist", 1305, "42000", 400, false),
DivisionByZero => ("division by zero", 1365, "22012", 400, false),
DataOutOfRange(String) => ("data truncated or out of range: {0}", 1264, "22003", 400, false),
InvalidJson(String) => ("invalid JSON: {0}", 3140, "22032", 400, false),
TransactionNotFound(String) => ("transaction not found or expired: {0}", 1305, "25000", 404, false),
Deadlock => ("deadlock found when trying to get lock", 1213, "40001", 409, true),
LockWaitTimeout => ("lock wait timeout exceeded", 1205, "HY000", 408, true),
LockNoWait => ("statement aborted because lock(s) could not be acquired immediately and NOWAIT is set", 3572, "HY000", 409, true),
WriteConflict(String) => ("write conflict detected (serialization failure): {0}", 1020, "40001", 409, true),
KeyLocked { primary_key_hex: String, primary_partition: u32, start_ts: u64, ttl_ms: u32 } => ("key locked by in-flight distributed txn start_ts={start_ts} primary_partition={primary_partition}", 1205, "40001", 409, true),
StalePartitionEpoch { table_id: u32, expected_epoch: u64, actual_epoch: u64 } => ("stale partition epoch for table {table_id}: expected {expected_epoch}, actual {actual_epoch}", 1205, "HY000", 409, true),
TsoUnavailable(String) => ("global TSO unavailable: {0}", 1205, "HY000", 503, true),
TransactionAborted(String) => ("distributed transaction aborted: {0}", 1205, "40001", 409, true),
ReadOnly => ("server is read-only (cannot execute write on replica or read-only key)", 1290, "HY000", 403, false),
WriterFenced => ("primary writer was fenced by a newer epoch", 1290, "HY000", 503, true),
CommitOutcomeUnknown(String) => ("commit outcome unknown after write dispatch (verify via tx status or idempotency replay): {0}", 1180, "08007", 503, false),
ServerBusy(String) => ("server busy (write backpressure or transient overload): {0}", 1205, "HY000", 503, true),
ReplicaStale { local_lsn: u64, required_lsn: u64 } => ("replica stale: local LSN {local_lsn} < required LSN {required_lsn}", 1205, "HY000", 503, true),
Unauthorized(String) => ("unauthorized: {0}", 1045, "28000", 401, false),
Forbidden(String) => ("forbidden: {0}", 1044, "42000", 403, false),
TenantNotFound(String) => ("tenant '{0}' not found", 1049, "42000", 404, false),
TenantExists(String) => ("tenant '{0}' already exists", 1007, "HY000", 409, false),
TenantSuspended(String) => ("tenant '{0}' is suspended or being deleted", 1290, "HY000", 403, false),
RateLimited(String) => ("tenant rate or concurrency limit reached: {0}", 1226, "42000", 429, true),
StorageQuotaExceeded(String) => ("tenant storage quota exceeded: {0}", 1114, "HY000", 507, false),
QueryLimitExceeded(String) => ("query limit exceeded: {0}", 3024, "HY000", 408, false),
QueryCancelled(String) => ("query execution was interrupted: {0}", 1317, "70100", 408, false),
Storage(String) => ("storage error: {0}", 1030, "HY000", 500, false),
Corruption(String) => ("corrupted data: {0}", 1034, "HY000", 500, false),
Unsupported(String) => ("unsupported feature: {0}", 1235, "42000", 400, false),
Internal(String) => ("internal error: {0}", 1105, "HY000", 500, false),
UnknownCollation(String) => ("unknown collation: '{0}'", 1273, "HY000", 400, false),
IllegalMixOfCollations(String) => ("illegal mix of collations: {0}", 1267, "HY000", 400, false),
UnknownTimeZone(String) => ("unknown or incorrect time zone: '{0}'", 1298, "HY000", 400, false),
UnknownSystemVariable(String) => ("unknown system variable '{0}'", 1193, "HY000", 400, false),
ReadOnlyTx => ("cannot execute statement in a READ ONLY transaction", 1792, "25006", 403, false),
NoDefaultForField(String) => ("field '{0}' doesn't have a default value", 1364, "HY000", 400, false),
DataTooLong(String) => ("data too long for column {0}", 1406, "22001", 400, false),
PayloadTooLarge(String) => ("got a packet bigger than 'max_allowed_packet' bytes: {0}", 1153, "08S01", 413, false),
ColumnCountMismatch(String) => ("column count doesn't match value count: {0}", 1136, "21S01", 400, false),
AmbiguousColumn(String) => ("column '{0}' is ambiguous", 1052, "23000", 400, false),
SubqueryMoreThanOneRow => ("subquery returns more than 1 row", 1242, "21000", 400, false),
DuplicateColumn(String) => ("duplicate column name '{0}'", 1060, "42S21", 400, false),
KeyNotFound(String) => ("key '{0}' doesn't exist in table", 1176, "42000", 400, false),
OnlyFullGroupBy(String) => ("{0}", 1055, "42000", 400, false),
SqlSignal { errno: u16, sql_state: Box<str>, message: Box<str> } => ("{message}", 1644, "45000", 400, false), }
