macro_rules! bail_if {
    ($c:expr, $e:expr) => {
        if $c {
            return Err($e);
        }
    };
}
macro_rules! ret_if {
    ($c:expr, ()) => {
        if $c {
            return;
        }
    };
    ($c:expr, $v:expr) => {
        if $c {
            return $v;
        }
    };
}
macro_rules! cont_if {
    ($c:expr) => {
        if $c {
            continue;
        }
    };
}
macro_rules! brk_if {
    ($c:expr) => {
        if $c {
            break;
        }
    };
}
macro_rules! some_or {
    ($e:expr => $r:expr) => {
        match $e {
            Some(v) => v,
            None => $r,
        }
    };
}
macro_rules! ok_or {
    ($e:expr => |$err:ident| $r:expr) => {
        match $e {
            Ok(v) => v,
            Err($err) => $r,
        }
    };
    ($e:expr => $r:expr) => {
        match $e {
            Ok(v) => v,
            Err(_) => $r,
        }
    };
}
macro_rules! pick {
    (let $p:pat = $v:expr => $a:expr ; $b:expr) => {
        if let $p = $v { $a } else { $b }
    };
    ($c:expr => $a:expr ; $b:expr) => {
        if $c { $a } else { $b }
    };
}
macro_rules! when {
    (let $p:pat = $v:expr, $g:expr => $($e:expr);+ $(;)?) => { if let $p = $v && ($g) { $($e;)+ } };
    (let $p:pat = $v:expr => $($e:expr);+ $(;)?) => { if let $p = $v { $($e;)+ } };
    ($c:expr => $($e:expr);+ $(;)?) => { if $c { $($e;)+ } };
}
macro_rules! def_struct {
    () => {};
    ($(#[$m:meta])* $v:vis struct $n:ident $(<$($lt:lifetime),+>)? { $($(#[$fm:meta])* $fv:vis $f:ident : $t:ty),* $(,)? } $($rest:tt)*) => {
        $(#[$m])* $v struct $n $(<$($lt),+>)? { $($(#[$fm])* $fv $f: $t),* }
        $crate::def_struct!($($rest)*);
    };
    ($(#[$m:meta])* $v:vis struct $n:ident $(<$($lt:lifetime),+>)? ( $($(#[$fm:meta])* $fv:vis $t:ty),* $(,)? ); $($rest:tt)*) => {
        $(#[$m])* $v struct $n $(<$($lt),+>)? ( $($(#[$fm])* $fv $t),* );
        $crate::def_struct!($($rest)*);
    };
}
macro_rules! def_enum {
    ($($(#[$m:meta])* $v:vis enum $n:ident { $($body:tt)* })*) => {
        $($(#[$m])* $v enum $n { $($body)* })*
    };
}
macro_rules! def_fns {
    () => {};
    ($(#[$m:meta])* $v:vis fn $n:ident $(<$($lt:lifetime),+>)? ($($p:tt)*) $(-> $r:ty)? { $($b:tt)* } $($rest:tt)*) => {
        $(#[$m])* $v fn $n $(<$($lt),+>)? ($($p)*) $(-> $r)? { $($b)* }
        $crate::def_fns!($($rest)*);
    };
    ($(#[$m:meta])* $v:vis async fn $n:ident $(<$($lt:lifetime),+>)? ($($p:tt)*) $(-> $r:ty)? { $($b:tt)* } $($rest:tt)*) => {
        $(#[$m])* $v async fn $n $(<$($lt),+>)? ($($p)*) $(-> $r)? { $($b)* }
        $crate::def_fns!($($rest)*);
    };
    ($(#[$m:meta])* $v:vis const fn $n:ident ($($p:tt)*) $(-> $r:ty)? { $($b:tt)* } $($rest:tt)*) => {
        $(#[$m])* $v const fn $n ($($p)*) $(-> $r)? { $($b)* }
        $crate::def_fns!($($rest)*);
    };
}
pub(crate) use {def_fns, def_struct, ret_if};
pub(crate) mod prelude {
    pub(crate) use crate::{ACQ, AR, REL, RLX, SC, blocking, cor, int_err, inv, ms, sto};
    pub(crate) use bytes::Bytes as B;
    #[cfg(test)]
    pub(crate) use bytes::Bytes;
    #[cfg(test)]
    pub(crate) use simpledb_common::{DbError, DbResult};
    pub(crate) use simpledb_common::{DbError as E, DbResult as R, Epoch, Lsn, TableId, TenantId};
    pub(crate) use std::{
        sync::Arc,
        time::{Duration, Instant},
    };
}
macro_rules! err_fn {
    ($($f:ident => $v:ident),*) => {
        $(pub(crate) fn $f(m: impl std::fmt::Display) -> simpledb_common::DbError {
            simpledb_common::DbError::$v(m.to_string())
        })*
    };
}
err_fn!(sto => Storage, cor => Corruption, int_err => Internal);
use bytes::Bytes;
use simpledb_common::{DbResult, TableId, TenantId};
use std::{sync::atomic::Ordering, time::Duration};
pub(crate) const ACQ: Ordering = Ordering::Acquire;
pub(crate) const REL: Ordering = Ordering::Release;
pub(crate) const AR: Ordering = Ordering::AcqRel;
pub(crate) const RLX: Ordering = Ordering::Relaxed;
pub(crate) const SC: Ordering = Ordering::SeqCst;
def_fns! {
    pub(crate) const fn ms(n: u64) -> Duration { Duration::from_millis(n) }
    pub(crate) fn inv(e: impl std::fmt::Display) -> std::io::Error { std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()) }
    pub(crate) fn u32_le(b: &[u8], i: usize) -> u32 { u32::from_le_bytes(b[i..i + 4].try_into().unwrap()) }
    pub(crate) fn u64_le(b: &[u8], i: usize) -> u64 { u64::from_le_bytes(b[i..i + 8].try_into().unwrap()) }
    pub(crate) fn lock_table_id(uk: &[u8]) -> (TenantId, TableId) {
        (u64::from_be_bytes(uk[1..9].try_into().unwrap()), u32::from_be_bytes(uk[10..14].try_into().unwrap()))
    }
    pub(crate) fn prefix_end_ok(p: &Bytes) -> DbResult<Bytes> {
        simpledb_common::codec::prefix_end(p).ok_or_else(|| int_err("prefix overflow"))
    }
    pub(crate) fn same_logical_mvcc(prev: Option<&[u8]>, cur: &[u8]) -> bool {
        prev.is_some_and(|p| p == cur || (simpledb_common::codec::is_mvcc_write_key(p)
            && simpledb_common::codec::is_mvcc_write_key(cur) && p[..p.len() - 8] == cur[..cur.len() - 8]))
    }
    pub(crate) fn parse_epoch_seq(p: &str, sep: &str, suf: &str) -> Option<(u64, u64)> {
        let (e, s) = p.rsplit('/').next()?.strip_prefix('e')?.strip_suffix(suf)?.split_once(sep)?;
        Some((e.parse().ok()?, s.split('_').next()?.parse().ok()?))
    }
    pub(crate) fn push_budget(out: &mut Vec<(Bytes, Bytes)>, used: &mut usize, mr: usize, mb: usize, k: Bytes, v: Bytes) -> bool {
        let eb = k.len().saturating_add(v.len()).saturating_add(64);
        ret_if!(!out.is_empty() && (out.len() >= mr || used.saturating_add(eb) > mb), false);
        *used = used.saturating_add(eb);
        out.push((k, v));
        true
    }
    pub(crate) fn rest_all_zero(r: &mut impl std::io::Read) -> std::io::Result<bool> {
        let mut buf = [0u8; 4096];
        loop {
            let n = r.read(&mut buf)?;
            ret_if!(n == 0, Ok(true));
            ret_if!(buf[..n].iter().any(|&b| b != 0), Ok(false));
        }
    }
    pub(crate) fn torn_zero_prefix(got: &[u8], exp: &[u8], extra: &[u8], r: &mut impl std::io::Read) -> std::io::Result<bool> {
        let i = got.iter().zip(exp).position(|(a, b)| a != b).unwrap_or(got.len());
        Ok(i < got.len() && got[i..].iter().chain(extra).all(|&b| b == 0) && rest_all_zero(r)?)
    }
    pub(crate) fn frame_crc(magic: &[u8; 8], body: &[u8]) -> Bytes {
        use bytes::BufMut;
        let mut out = bytes::BytesMut::with_capacity(12 + body.len());
        out.put_slice(magic); out.put_u32_le(crc32fast::hash(body)); out.put_slice(body);
        out.freeze()
    }
}
pub(crate) fn de_exact<T: serde::de::DeserializeOwned>(raw: &[u8]) -> Option<T> {
    use bincode::Options as _;
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(raw.len() as u64)
        .deserialize(raw)
        .ok()
}
pub(crate) async fn blocking<T: Send + 'static>(
    ctx: &'static str,
    f: impl FnOnce() -> T + Send + 'static,
) -> DbResult<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| int_err(format!("{ctx}: {e}")))
}
pub(crate) async fn load_parallel<T, U, Fut>(
    items: Vec<T>,
    conc: usize,
    f: impl FnMut(T) -> Fut,
) -> DbResult<Vec<U>>
where
    Fut: std::future::Future<Output = DbResult<Option<U>>>,
{
    use futures::stream::{self, StreamExt};
    let v: Vec<_> = stream::iter(items).map(f).buffered(conc).collect().await;
    Ok(v.into_iter()
        .collect::<DbResult<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect())
}
pub mod bloom;
pub mod cache;
mod commit_queue;
pub mod compaction;
pub mod coord;
pub mod engine;
pub mod lease;
mod local_wal;
pub mod manifest;
pub mod memtable;
pub mod mvcc_lock;
pub mod percolator;
pub mod pitr;
pub mod split;
pub mod sstable;
pub mod store;
pub mod wal;
mod wal_archive;
#[cfg(feature = "etcd")]
pub mod wal_voter;
pub use commit_queue::WalCommitMetrics;
pub use coord::{
    ClaimedLease, CoordBootstrapReport, LeaseBackend, LeaseWatchEvent, ManifestEntryRef,
    MetadataCommitBackend, WalEntryRef, bootstrap_etcd_from_object_store, build_lease_backend,
    build_metadata_backend,
};
pub use engine::{
    ElrReleaseFn, PrimaryStorage, ReplicaStorage, ScanPage, StorageEngine, StorageMetricsSnapshot,
    TenantScopedStorage,
};
pub use lease::{LeaseCoordinator, LeaseRecord};
pub use manifest::{EpochWalRange, Manifest, SstClipMeta, SstMeta};
pub use mvcc_lock::{
    CellLockTable, DIST_MAX_READ_TS_FLOOR_KEY, LockKind, MvccLock, MvccWrite, MvccWriteKind,
};
pub use percolator::{
    MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest, PrewriteResponse,
    RowVersion, SecondaryLockCheck, TxnStatusResult,
};
pub use pitr::{PitrReport, PitrTarget, restore_pitr, restore_pitr_with_coord};
pub use split::{SplitDeltaBatch, SplitSnapshotDescriptor};
pub use store::ObjectStoreClient;
pub use wal::{ReplicationEvent, WriteOp, WriteOpStream};
