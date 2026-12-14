//! Per-table sharded Percolator lock table + Dekker `max_read_ts` barrier (Invariant I3).

use bincode::Options as _;
use bytes::Bytes;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::parse_mvcc_lock_key;
use simpledb_common::{DbError, DbResult, TableId, TenantId};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const MAX_MVCC_RECORD_BYTES: u64 = 16 * 1024 * 1024;

#[inline]
fn bincode_decode_bounded<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(MAX_MVCC_RECORD_BYTES)
        .deserialize(raw)
        .map_err(|e| DbError::Corruption(e.to_string()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockKind {
    Put,
    Delete,
    Pessimistic,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvccLock {
    pub lock_type: LockKind,
    pub start_ts: u64,
    pub primary_key: Bytes,
    pub primary_partition: u32,
    pub ttl_ms: u32,
    pub created_unix_ms: u64,
    pub min_commit_ts: u64,
    pub use_async_commit: bool,
    pub secondaries: Vec<(u32, Bytes)>,
    pub short_value: Option<Bytes>,
}
impl MvccLock {
    pub fn encode(&self) -> DbResult<Bytes> {
        bincode::serialize(self)
            .map(Bytes::from)
            .map_err(|e| DbError::Internal(e.to_string()))
    }
    pub fn decode(raw: &[u8]) -> DbResult<Self> {
        bincode_decode_bounded(raw)
    }
    pub fn is_expired(&self, now: u64) -> bool {
        now.saturating_sub(self.created_unix_ms) >= self.ttl_ms as u64
    }
    pub fn ttl_remaining_ms(&self, now: u64) -> u64 {
        (self.ttl_ms as u64).saturating_sub(now.saturating_sub(self.created_unix_ms))
    }
    pub fn blocks_read(&self, ts: u64) -> bool {
        self.lock_type != LockKind::Pessimistic
            && self.start_ts <= ts
            && (self.min_commit_ts == 0 || self.min_commit_ts <= ts)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MvccWriteKind {
    PutInline(Bytes),
    PutDataRef,
    Delete,
    Rollback,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvccWrite {
    pub start_ts: u64,
    pub kind: MvccWriteKind,
    pub has_overlapped_rollback: bool,
}
impl MvccWrite {
    pub fn encode(&self) -> DbResult<Bytes> {
        bincode::serialize(self)
            .map(Bytes::from)
            .map_err(|e| DbError::Internal(e.to_string()))
    }
    pub fn decode(raw: &[u8]) -> DbResult<Self> {
        bincode_decode_bounded(raw)
    }
}

#[derive(Default)]
struct TableLockShard {
    locks: DashMap<Bytes, Arc<MvccLock>>,
    count: AtomicUsize,
}

#[derive(Default)]
pub struct CellLockTable {
    tables: DashMap<(TenantId, TableId), Arc<TableLockShard>>,
    max_read_ts: AtomicU64,
}
impl CellLockTable {
    pub fn new() -> Self {
        Self::default()
    }
    fn key_tbl(k: &[u8]) -> (TenantId, TableId) {
        parse_mvcc_lock_key(k).map_or((0, 0), |(t, tb, _)| (t, tb))
    }
    fn shard(&self, k: (TenantId, TableId)) -> Arc<TableLockShard> {
        if let Some(s) = self.tables.get(&k) {
            return s.value().clone();
        }
        self.tables
            .entry(k)
            .or_insert_with(Arc::default)
            .value()
            .clone()
    }
    pub fn max_read_ts(&self) -> u64 {
        self.max_read_ts.load(Ordering::SeqCst)
    }
    pub fn observe_ts(&self, ts: u64) {
        self.max_read_ts.fetch_max(ts, Ordering::SeqCst);
    }
    pub fn len(&self) -> usize {
        self.tables
            .iter()
            .map(|e| e.count.load(Ordering::SeqCst))
            .sum()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn clear(&self) {
        self.tables.clear();
    }

    pub fn list_keys_by_start_ts(&self, tid: TenantId, tbl: TableId, start_ts: u64) -> Vec<Bytes> {
        let Some(s) = self.tables.get(&(tid, tbl)) else {
            return Vec::new();
        };
        s.locks
            .iter()
            .filter(|e| e.start_ts == start_ts)
            .filter_map(|e| {
                parse_mvcc_lock_key(e.key()).map(|(_, _, lk)| Bytes::copy_from_slice(lk))
            })
            .collect()
    }
    pub fn record_read_and_check_lock(&self, k: &[u8], read_ts: u64) -> Option<Arc<MvccLock>> {
        self.max_read_ts.fetch_max(read_ts, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        let s = self.tables.get(&Self::key_tbl(k))?;
        if s.count.load(Ordering::SeqCst) == 0 {
            return None;
        }
        s.locks
            .get(k)
            .and_then(|e| e.blocks_read(read_ts).then(|| e.value().clone()))
    }
    pub fn record_range_read_and_snapshot_locks(
        &self,
        tid: TenantId,
        tbl: TableId,
        read_ts: u64,
    ) -> Vec<(Bytes, Arc<MvccLock>)> {
        self.max_read_ts.fetch_max(read_ts, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        let Some(s) = self.tables.get(&(tid, tbl)) else {
            return Vec::new();
        };
        if s.count.load(Ordering::SeqCst) == 0 {
            return Vec::new();
        }
        s.locks
            .iter()
            .filter(|e| e.blocks_read(read_ts))
            .filter_map(|e| {
                parse_mvcc_lock_key(e.key())
                    .map(|(_, _, lk)| (Bytes::copy_from_slice(lk), e.value().clone()))
            })
            .collect()
    }
    pub fn get_lock(&self, k: &[u8]) -> Option<Arc<MvccLock>> {
        self.tables
            .get(&Self::key_tbl(k))?
            .locks
            .get(k)
            .map(|e| e.value().clone())
    }
    pub fn try_insert_tentative(&self, k: Bytes, lock: MvccLock) -> Result<bool, Arc<MvccLock>> {
        use dashmap::mapref::entry::Entry;
        let s = self.shard(Self::key_tbl(&k));
        s.count.fetch_add(1, Ordering::SeqCst);
        match s.locks.entry(k) {
            Entry::Occupied(mut o) => {
                s.count.fetch_sub(1, Ordering::SeqCst);
                if o.get().start_ts != lock.start_ts {
                    return Err(o.get().clone());
                }
                if o.get().lock_type == LockKind::Pessimistic
                    && lock.lock_type != LockKind::Pessimistic
                {
                    o.insert(Arc::new(lock));
                }
                Ok(false)
            }
            Entry::Vacant(v) => {
                drop(v.insert(Arc::new(lock)));
                Ok(true)
            }
        }
    }
    pub fn update_owned_lock(&self, k: &Bytes, upd: MvccLock) {
        if let Some(s) = self.tables.get(&Self::key_tbl(k))
            && let Some(mut e) = s.locks.get_mut(k)
            && e.start_ts == upd.start_ts
        {
            *e = Arc::new(upd);
        }
    }
    /// STAB-V20-1 + R2-STAB-1: Atomically raise `min_commit_ts` in-place while owned by `start_ts`
    /// (never regresses a concurrently pushed `min_commit_ts`, returns `None` if lock was evicted).
    pub fn push_min_commit_ts(&self, k: &Bytes, start_ts: u64, min_ts: u64) -> Option<MvccLock> {
        let s = self.tables.get(&Self::key_tbl(k))?;
        let mut e = s.locks.get_mut(k)?;
        if e.start_ts != start_ts {
            return None;
        }
        let mut upd = (**e).clone();
        if min_ts > upd.min_commit_ts {
            upd.min_commit_ts = min_ts;
            *e = Arc::new(upd.clone());
        }
        Some(upd)
    }
    pub fn remove_if_owned(&self, k: &[u8], start_ts: u64) -> Option<Arc<MvccLock>> {
        let s = self.tables.get(&Self::key_tbl(k))?;
        let rm = s
            .locks
            .remove_if(k, |_, l| l.start_ts == start_ts)
            .map(|(_, l)| l);
        if rm.is_some() {
            s.count.fetch_sub(1, Ordering::SeqCst);
        }
        rm
    }
    pub fn apply_wal_lock_op(&self, k: &[u8], val: Option<&Bytes>) {
        let kt = Self::key_tbl(k);
        match val {
            Some(raw) => {
                if let Ok(l) = MvccLock::decode(raw) {
                    let s = self.shard(kt);
                    s.count.fetch_add(1, Ordering::SeqCst);
                    if s.locks
                        .insert(Bytes::copy_from_slice(k), Arc::new(l))
                        .is_some()
                    {
                        s.count.fetch_sub(1, Ordering::SeqCst);
                    }
                }
            }
            None => {
                if let Some(s) = self.tables.get(&kt)
                    && s.locks.remove(k).is_some()
                {
                    s.count.fetch_sub(1, Ordering::SeqCst);
                }
            }
        }
    }
    pub fn min_active_lock_start_ts(&self) -> Option<u64> {
        self.tables
            .iter()
            .filter_map(|s| s.locks.iter().map(|e| e.start_ts).min())
            .min()
    }
    pub fn compute_safe_ts(&self, latest: u64) -> u64 {
        self.min_active_lock_start_ts()
            .map_or(latest, |m| latest.min(m.saturating_sub(1)))
    }
    pub fn expired_locks(&self, now: u64) -> Vec<(Bytes, Arc<MvccLock>)> {
        let mut out = Vec::new();
        for s in self.tables.iter() {
            for e in s.locks.iter() {
                if e.is_expired(now) {
                    out.push((e.key().clone(), e.value().clone()));
                }
            }
        }
        out
    }
}

pub struct LockInsertGuard {
    table: Arc<CellLockTable>,
    start_ts: u64,
    inserted: Vec<Bytes>,
    armed: bool,
}
impl LockInsertGuard {
    pub fn new(table: Arc<CellLockTable>, start_ts: u64) -> Self {
        Self {
            table,
            start_ts,
            inserted: Vec::new(),
            armed: true,
        }
    }
    pub fn push(&mut self, k: Bytes) {
        self.inserted.push(k);
    }
    pub fn disarm(mut self) {
        self.armed = false;
    }
}
impl Drop for LockInsertGuard {
    fn drop(&mut self) {
        if self.armed {
            for k in &self.inserted {
                self.table.remove_if_owned(k, self.start_ts);
            }
        }
    }
}
