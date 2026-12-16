use crate::prelude::*;
use bincode::Options as _;
use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    DATA_TAG_MVCC_WRITE, decode_bytes_ascending, encode_mvcc_lock_table_prefix as lock_pfx,
    encode_mvcc_write_key_prefix as wk_pfx, parse_mvcc_lock_key as parse_lk, prefix_end,
};
use simpledb_common::{TableId as Tbl, TenantId as Tid, fnv1a_64};
use std::collections::{BTreeMap, btree_map::Entry};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard as Omg};

const MAX_MVCC_RECORD_BYTES: u64 = 16 << 20;
const KEY_LATCH_SHARDS: usize = 256;
macro_rules! bin_codec {
    ($($t:ty),+) => {$(impl $t {
        pub fn encode(&self) -> R<B> { bincode::serialize(self).map(B::from).map_err(int_err) }
        pub fn decode(raw: &[u8]) -> R<Self> {
            bincode::DefaultOptions::new().with_fixint_encoding().allow_trailing_bytes()
                .with_limit(MAX_MVCC_RECORD_BYTES).deserialize(raw).map_err(cor)
        }
    })*};
}
def_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum LockKind { Put, Delete, Pessimistic }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum MvccWriteKind { PutInline(B), PutDataRef, Delete, Rollback, Lock }
}
def_struct! {
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct MvccLock {
        pub lock_type: LockKind, pub start_ts: u64, pub primary_key: B, pub primary_partition: u32,
        pub ttl_ms: u32, pub created_unix_ms: u64, pub min_commit_ts: u64,
        pub use_async_commit: bool, pub secondaries: Vec<(u32, B)>, pub short_value: Option<B>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct MvccWrite { pub start_ts: u64, pub kind: MvccWriteKind, pub has_overlapped_rollback: bool }
}
bin_codec!(MvccLock, MvccWrite);
use MvccLock as Ml;
pub type LockSlot = (Arc<Ml>, bool);
impl MvccLock {
    def_fns! {
        pub(crate) fn new(lock_type: LockKind, start_ts: u64, primary_key: B, primary_partition: u32, ttl_ms: u32, created_unix_ms: u64, min_commit_ts: u64) -> Self {
            Self { lock_type, start_ts, primary_key, primary_partition, ttl_ms, created_unix_ms, min_commit_ts, use_async_commit: false, secondaries: Vec::new(), short_value: None }
        }
        pub fn is_expired(&self, now: u64) -> bool { now.saturating_sub(self.created_unix_ms) >= self.ttl_ms as u64 }
        pub fn ttl_remaining_ms(&self, now: u64) -> u64 { (self.ttl_ms as u64).saturating_sub(now.saturating_sub(self.created_unix_ms)) }
        pub fn blocks_read(&self, ts: u64) -> bool { self.lock_type != LockKind::Pessimistic && self.start_ts <= ts && (self.min_commit_ts == 0 || self.min_commit_ts <= ts) }
    }
}
#[derive(Default)]
struct TableLockShard(RwLock<BTreeMap<B, LockSlot>>, AtomicUsize);
impl TableLockShard {
    def_fns! {
        fn nonempty(&self) -> bool { self.1.load(SC) > 0 }
        fn min_start_ts(&self) -> Option<u64> { self.nonempty().then(|| self.0.read().values().map(|(l, _)| l.start_ts).min()).flatten() }
    }
}
pub const DIST_MAX_READ_TS_FLOOR_KEY: &[u8] = b"\0dist/max_read_ts_floor";

pub struct CellLockTable(
    DashMap<(Tid, Tbl), Arc<TableLockShard>>,
    AtomicU64,
    Box<[Arc<AsyncMutex<()>>]>,
    AtomicU64,
);
impl Default for CellLockTable {
    def_fns! { fn default() -> Self { Self::new() } }
}
impl CellLockTable {
    def_fns! {
        pub fn new() -> Self { Self(DashMap::new(), AtomicU64::new(0), (0..KEY_LATCH_SHARDS).map(|_| Arc::new(AsyncMutex::new(()))).collect(), AtomicU64::new(0)) }
        fn latch_idx(k: &[u8]) -> usize { (fnv1a_64(k) as usize) & (KEY_LATCH_SHARDS - 1) }
        fn key_tbl(k: &[u8]) -> (Tid, Tbl) { parse_lk(k).map_or((0, 0), |(t, b, _)| (t, b)) }
        fn shard(&self, k: (Tid, Tbl)) -> Arc<TableLockShard> { self.0.get(&k).map(|s| s.value().clone()).unwrap_or_else(|| self.0.entry(k).or_default().value().clone()) }
        fn nonempty_shard(&self, k: (Tid, Tbl)) -> Option<Arc<TableLockShard>> { self.0.get(&k).filter(|s| s.nonempty()).map(|s| s.value().clone()) }
        fn read_barrier(&self, ts: u64) { self.1.fetch_max(ts.min(u64::MAX - 3), SC); std::sync::atomic::fence(SC); }
        pub fn max_read_ts(&self) -> u64 { self.1.load(SC) }
        pub fn observe_ts(&self, ts: u64) { self.1.fetch_max(ts.min(u64::MAX - 3), SC); }
        pub fn persisted_read_ts_floor(&self) -> u64 { self.3.load(SC) }
        pub fn set_persisted_read_ts_floor(&self, ts: u64) { self.3.fetch_max(ts.min(u64::MAX - 3), SC); }
        pub fn len(&self) -> usize { self.0.iter().map(|e| e.1.load(SC)).sum() }
        pub fn is_empty(&self) -> bool { self.len() == 0 }
        pub fn clear(&self) { self.0.clear(); }
        pub fn clear_table(&self, tid: Tid, tbl: Tbl) { self.0.remove(&(tid, tbl)); }
        pub fn clear_tenant(&self, tid: Tid) {
            self.0.retain(|&(t, _), s| {
                if t == tid { s.0.write().clear(); s.1.store(0, SC); false } else { true }
            });
        }
        pub fn get_lock(&self, k: &[u8]) -> Option<Arc<Ml>> { self.nonempty_shard(Self::key_tbl(k))?.0.read().get(k).map(|(l, _)| l.clone()) }
        pub fn min_for_tables(&self, ids: &[(Tid, Tbl)]) -> Option<u64> { ids.iter().filter_map(|id| self.0.get(id)?.min_start_ts()).min() }
        pub fn min_active_lock_start_ts(&self) -> Option<u64> { self.0.iter().filter_map(|t| t.min_start_ts()).min() }
        pub fn compute_safe_ts(&self, latest: u64) -> u64 { self.min_active_lock_start_ts().map_or(latest, |m| latest.min(m.saturating_sub(1))) }
        pub async fn lock_one(&self, k: &[u8]) -> Omg<()> { self.2[Self::latch_idx(k)].clone().lock_owned().await }
        pub async fn lock_keys(&self, keys: &[B]) -> Vec<Omg<()>> {
            ret_if!(keys.is_empty(), Vec::new());
            let mut idxs: Vec<_> = keys.iter().map(|k| Self::latch_idx(k)).collect();
            idxs.sort_unstable(); idxs.dedup();
            let mut gs = Vec::with_capacity(idxs.len());
            for i in idxs { gs.push(self.2[i].clone().lock_owned().await); }
            gs
        }
        pub fn list_keys_by_start_ts(&self, t: Tid, b: Tbl, sts: u64) -> Vec<B> {
            let s = some_or!(self.nonempty_shard((t, b)) => return vec![]);
            s.0.read().iter().filter(|(_, (l, _))| l.start_ts == sts).filter_map(|(k, _)| parse_lk(k).map(|(_, _, lk)| B::copy_from_slice(lk))).collect()
        }
        pub fn record_read_and_check_lock(&self, k: &[u8], ts: u64) -> Option<Arc<Ml>> {
            self.read_barrier(ts);
            self.nonempty_shard(Self::key_tbl(k))?.0.read().get(k).and_then(|(l, _)| l.blocks_read(ts).then(|| l.clone()))
        }
        pub fn record_range_read_and_snapshot_locks(&self, t: Tid, b: Tbl, ts: u64) -> Vec<(B, Arc<Ml>)> {
            self.read_barrier(ts);
            let s = some_or!(self.nonempty_shard((t, b)) => return vec![]);
            s.0.read().iter().filter(|(_, (l, _))| l.blocks_read(ts)).filter_map(|(k, (l, _))| parse_lk(k).map(|(_, _, lk)| (B::copy_from_slice(lk), l.clone()))).collect()
        }
        pub fn update_owned_lock(&self, k: &B, upd: Ml) {
            if let Some(s) = self.0.get(&Self::key_tbl(k)) && let Some(e) = s.0.write().get_mut(k) && e.0.start_ts == upd.start_ts { e.0 = Arc::new(upd); }
        }
        pub fn push_min_commit_ts(&self, k: &B, sts: u64, min_ts: u64) -> Option<Ml> {
            let s = self.0.get(&Self::key_tbl(k))?;
            let mut g = s.0.write();
            let e = g.get_mut(k)?;
            ret_if!(e.0.start_ts != sts, None);
            let mut upd = (*e.0).clone();
            when!(min_ts > upd.min_commit_ts => upd.min_commit_ts = min_ts; e.0 = Arc::new(upd.clone()));
            Some(upd)
        }
        pub fn remove_if_owned(&self, k: &[u8], sts: u64) -> Option<Arc<Ml>> {
            let s = self.0.get(&Self::key_tbl(k))?;
            let mut g = s.0.write();
            ret_if!(!g.get(k).is_some_and(|(l, _)| l.start_ts == sts), None);
            let rm = g.remove(k).map(|(l, _)| l);
            when!(rm.is_some() => s.1.fetch_sub(1, SC));
            rm
        }
        pub fn expired_locks(&self, now: u64) -> Vec<(B, Arc<Ml>)> {
            self.0.iter().filter(|s| s.nonempty()).flat_map(|s| s.0.read().iter().filter(|(_, (l, _))| l.is_expired(now)).map(|(k, (l, _))| (k.clone(), l.clone())).collect::<Vec<_>>()).collect()
        }
        pub fn replace_all(&self, entries: Vec<(B, Arc<Ml>)>) {
        let mut grouped: BTreeMap<(Tid, Tbl), BTreeMap<B, LockSlot>> = BTreeMap::new();
        for (k, v) in entries { grouped.entry(Self::key_tbl(&k)).or_default().insert(k, (v, true)); }
        let existing: Vec<_> = self.0.iter().map(|e| *e.key()).collect();
        for (kt, map) in &grouped {
            let s = self.shard(*kt);
            let mut g = s.0.write();
            *g = map.clone();
            s.1.store(g.len(), SC);
        }
        for kt in existing { when!(!grouped.contains_key(&kt) => _ = self.0.remove(&kt)); }
    }
    fn merge_staged_lock(existing: &Ml, incoming: &Arc<Ml>) -> Arc<Ml> {
        if existing.lock_type == LockKind::Pessimistic {
            return incoming.clone();
        }
        if incoming.lock_type == LockKind::Pessimistic {
            return Arc::new(existing.clone());
        }
        let mut merged = existing.clone();
        merged.start_ts = existing.start_ts.min(incoming.start_ts);
        merged.min_commit_ts = existing.min_commit_ts.min(incoming.min_commit_ts);
        Arc::new(merged)
    }
    /// Phase-1 two-phase lock sync (strictly BEFORE advancing `visible_lsn`):
    /// inserts any incoming lock and conservatively preserves/tightens any
    /// existing blocking lock until Phase-2 applies the exact final state.
    pub fn upsert_all_conservative(&self, entries: &[(B, Arc<Ml>)]) {
        for (k, v) in entries {
            let s = self.shard(Self::key_tbl(k));
            let mut g = s.0.write();
            match g.entry(k.clone()) {
                Entry::Vacant(e) => {
                    s.1.fetch_add(1, SC);
                    e.insert((v.clone(), true));
                }
                Entry::Occupied(mut e) => {
                    let merged = Self::merge_staged_lock(&e.get().0, v);
                    e.get_mut().0 = merged;
                }
            }
        }
    }
    pub fn stage_wal_lock_put(&self, k: &[u8], raw: &B) {
        if let Ok(l) = Ml::decode(raw) {
            let incoming = Arc::new(l);
            let s = self.shard(Self::key_tbl(k));
            let mut g = s.0.write();
            match g.entry(B::copy_from_slice(k)) {
                Entry::Vacant(e) => {
                    s.1.fetch_add(1, SC);
                    e.insert((incoming, true));
                }
                Entry::Occupied(mut e) => {
                    let merged = Self::merge_staged_lock(&e.get().0, &incoming);
                    e.get_mut().0 = merged;
                }
            }
        }
    }
    pub fn record_range_read_and_check_overlap(
        &self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8], ts: u64,
    ) -> Option<Arc<Ml>> {
        self.read_barrier(ts);
        let (s, lpfx) = (self.nonempty_shard((t, b))?, lock_pfx(t, b));
        let mut lo = lpfx.to_vec();
        if swk.len() > 15 && swk[14] == DATA_TAG_MVCC_WRITE {
            if let Ok((raw, _)) = decode_bytes_ascending(&swk[15..]) {
                lo.extend_from_slice(&raw);
            } else if swk.len() <= 23 {
                let tail = &swk[15..];
                let end = tail.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                lo.extend_from_slice(&tail[..end]);
            }
        }
        let hi = (ewk.len() > 15 && ewk[14] == DATA_TAG_MVCC_WRITE)
            .then_some(&ewk[15..])
            .and_then(|tail| {
                if let Ok((raw, rest)) = decode_bytes_ascending(tail) {
                    Some(([&lpfx[..], raw.as_slice()].concat(), !rest.is_empty()))
                } else {
                    (ewk.len() <= 23).then(|| ([&lpfx[..], tail].concat(), false))
                }
            });
        let hits = |k: &[u8], (l, _): &LockSlot| {
            l.blocks_read(ts) && parse_lk(k).is_some_and(|(_, _, lk)| {
                let p = wk_pfx(t, b, lk);
                prefix_end(&p).as_deref().is_none_or(|pe| pe > swk) && p.as_ref() < ewk
            })
        };
        let g = s.0.read();
        let prev = g.range::<[u8], _>((Bound::Unbounded, Bound::Excluded(lo.as_slice()))).next_back();
        when!(let Some((pk, pl)) = prev, hits(pk, pl) => return Some(pl.0.clone()));
        let hi_b = match &hi {
            Some((h, _)) if lo.as_slice() > h.as_slice() => return None,
            Some((h, true)) => Bound::Included(h.as_slice()),
            Some((h, false)) => Bound::Excluded(h.as_slice()),
            None => Bound::Unbounded,
        };
        g.range::<[u8], _>((Bound::Included(lo.as_slice()), hi_b))
            .find(|(k, l)| hits(k, l)).map(|(_, (l, _))| l.clone())
    }
    pub fn try_insert_tentative(&self, k: B, mut lock: Ml) -> Result<Option<Option<LockSlot>>, Arc<Ml>> {
        let s = self.shard(Self::key_tbl(&k));
        s.1.fetch_add(1, SC);
        match s.0.write().entry(k) {
            Entry::Occupied(mut o) => {
                s.1.fetch_sub(1, SC);
                bail_if!(o.get().0.start_ts != lock.start_ts, o.get().0.clone());
                let upgrading_async = o.get().0.lock_type == LockKind::Pessimistic
                    && !o.get().0.use_async_commit
                    && lock.use_async_commit;
                ret_if!(
                    o.get().0.lock_type != LockKind::Pessimistic
                        || (lock.lock_type == LockKind::Pessimistic && !upgrading_async),
                    Ok(None)
                );
                lock.min_commit_ts = lock.min_commit_ts.max(o.get().0.min_commit_ts);
                Ok(Some(Some(o.insert((Arc::new(lock), false)))))
            }
            Entry::Vacant(v) => { v.insert((Arc::new(lock), false)); Ok(Some(None)) }
        }
    }
    pub fn revert_tentative(&self, k: &[u8], sts: u64, prev: Option<LockSlot>) {
        let s = some_or!(self.0.get(&Self::key_tbl(k)) => return);
        let mut g = s.0.write();
        if !g.get(k).is_some_and(|(l, p)| l.start_ts == sts && !*p) { return; }
        match prev {
            Some(old) => when!(let Some(e) = g.get_mut(k) => *e = old),
            None => when!(g.remove(k).is_some() => _ = s.1.fetch_sub(1, SC)),
        }
    }
    pub fn apply_wal_lock_op(&self, k: &[u8], val: Option<&B>) {
        let kt = Self::key_tbl(k);
        match val {
            Some(raw) => {
                if let Ok(l) = Ml::decode(raw) {
                    let s = self.shard(kt);
                    s.1.fetch_add(1, SC);
                    when!(s.0.write().insert(B::copy_from_slice(k), (Arc::new(l), true)).is_some() =>
                        s.1.fetch_sub(1, SC));
                }
            }
            None => when!(let Some(s) = self.0.get(&kt), s.0.write().remove(k).is_some() =>
                s.1.fetch_sub(1, SC)),
        }
    }
    }
}
pub struct LockInsertGuard(Arc<CellLockTable>, u64, Vec<(B, Option<LockSlot>)>, bool);
impl LockInsertGuard {
    def_fns! {
        pub fn new(t: Arc<CellLockTable>, sts: u64) -> Self { Self(t, sts, Vec::new(), true) }
        pub fn push(&mut self, k: B, prev: Option<LockSlot>) { self.2.push((k, prev)); }
        pub fn disarm(mut self) { self.3 = false; }
    }
}
impl Drop for LockInsertGuard {
    def_fns! { fn drop(&mut self) { when!(self.3 => self.2.drain(..).for_each(|(k, prev)| self.0.revert_tentative(&k, self.1, prev))); } }
}
