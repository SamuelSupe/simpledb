pub mod native;

mod dist_rel;
mod dist_txn {
    pub(crate) use crate::native::executor::{DistributedRuntime, StagedMap, meta_target};
}
mod join {
    pub(crate) mod exchange;
    pub(crate) use crate::native::executor::Input;
}
macro_rules! native_errors {
    ($($f:ident => $v:ident),+) => {$(
        fn $f(e: impl std::fmt::Display) -> simpledb_common::DbError {
            simpledb_common::DbError::$v(e.to_string())
        }
    )+}
}
native_errors!(sem_err => SemanticError, int_err => Internal, cor_err => Corruption, sto_err => Storage);
