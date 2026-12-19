#[cfg(feature = "managed")]
include!("lib.rs");

pub mod native;

#[cfg(not(feature = "managed"))]
mod dist_rel;
#[cfg(not(feature = "managed"))]
mod dist_txn {
    pub(crate) use crate::native::executor::{DistributedRuntime, StagedMap, meta_target};
}
#[cfg(not(feature = "managed"))]
mod join {
    pub(crate) mod exchange;
    pub(crate) use crate::native::executor::Input;
}
#[cfg(not(feature = "managed"))]
macro_rules! native_errors {
    ($($f:ident => $v:ident),+) => {$(
        fn $f(e: impl std::fmt::Display) -> simpledb_common::DbError {
            simpledb_common::DbError::$v(e.to_string())
        }
    )+}
}
#[cfg(not(feature = "managed"))]
native_errors!(sem_err => SemanticError, int_err => Internal, cor_err => Corruption, sto_err => Storage);
