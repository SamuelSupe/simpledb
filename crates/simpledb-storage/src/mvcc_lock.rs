use crate::prelude::*;
use bincode::Options as _;
use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{DATA_TAG_MVCC_WRITE, decode_bytes_ascending, encode_mvcc_lock_table_prefix as lock_pfx, encode_mvcc_write_key_prefix as wk_pfx, parse_mvcc_lock_key as parse_lk, prefix_end};
use simpledb_common::{TableId as Tbl, TenantId as Tid, fnv1a_64, now_unix_ms};
use std::collections::{BTreeMap, HashMap, VecDeque, btree_map::Entry};
use std::ops::Bound;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard as Omg};
const MAX_MVCC_RECORD_BYTES: u64 = 16 << 20;
pub const TABLET_KEY_LATCH_SLOTS: usize = 4096;
const READ_TS_SHARDS: usize = 64;
pub const DIST_MAX_READ_TS_FLOOR_KEY: &[u8] = b"\0dist/max_read_ts_floor";

struct TabletKeyLatches(Box<[OnceLock<Arc<AsyncMutex<()>>>]>);
impl Default for TabletKeyLatches { fn default() -> Self { Self((0..TABLET_KEY_LATCH_SLOTS).map(|_| OnceLock::new()).collect()) } }
impl TabletKeyLatches { #[inline] fn slot(&self, idx: usize) -> Arc<AsyncMutex<()>> { self.0[idx].get_or_init(|| Arc::new(AsyncMutex::new(()))).clone() } }
static NEXT_READ_TS_SLOT: AtomicUsize = AtomicUsize::new(0);
std::thread_local! { static READ_TS_SLOT: usize = NEXT_READ_TS_SLOT.fetch_add(1, RLX) & (READ_TS_SHARDS - 1); }
#[repr(align(64))]
struct ReadTsSlot(AtomicU64);
struct ReadTsShards(Box<[ReadTsSlot]>);
impl Default for ReadTsShards { fn default() -> Self { Self((0..READ_TS_SHARDS).map(|_| ReadTsSlot(AtomicU64::new(0))).collect()) } }
impl ReadTsShards {
    #[inline] fn observe(&self, ts: u64) { self.0[READ_TS_SLOT.with(|&i| i)].0.fetch_max(ts.min(u64::MAX - 3), SC); }
    #[inline] fn max_ts(&self) -> u64 { std::sync::atomic::fence(SC); self.0.iter().map(|s| s.0.load(SC)).max().unwrap_or(0) }
}
def_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] pub enum LockKind { Put, Delete, Pessimistic }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)] pub enum MvccWriteKind { PutInline(B), PutDataRef, Delete, Rollback, Lock }
}
/// Zero-copy borrowed view of an encoded [`MvccWrite`] payload for hot analytical scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MvccWriteRef<'a> { PutInline(&'a [u8]), PutDataRef(u64), Delete, Rollback, Lock }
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
impl MvccLock {
    pub fn encode(&self) -> R<B> { bincode::serialize(self).map(B::from).map_err(int_err) }
    pub fn decode(raw: &[u8]) -> R<Self> {
        bincode::DefaultOptions::new().with_fixint_encoding().allow_trailing_bytes().with_limit(MAX_MVCC_RECORD_BYTES).deserialize(raw).map_err(cor)
    }
    def_fns! {
        pub(crate) fn new(lock_type: LockKind, start_ts: u64, primary_key: B, primary_partition: u32, ttl_ms: u32, created_unix_ms: u64, min_commit_ts: u64) -> Self {
            Self { lock_type, start_ts, primary_key, primary_partition, ttl_ms, created_unix_ms, min_commit_ts, use_async_commit: false, secondaries: Vec::new(), short_value: None }
        }
        pub fn is_expired(&self, now: u64) -> bool { now.saturating_sub(self.created_unix_ms) >= self.ttl_ms as u64 }
        pub fn ttl_remaining_ms(&self, now: u64) -> u64 { (self.ttl_ms as u64).saturating_sub(now.saturating_sub(self.created_unix_ms)) }
        pub fn blocks_read(&self, ts: u64) -> bool { self.lock_type != LockKind::Pessimistic && self.start_ts <= ts && (self.min_commit_ts == 0 || self.min_commit_ts <= ts) }
    }
    fn key_locked_err(&self, now: u64) -> E {
        E::KeyLocked { primary_key_hex: hex::encode(&self.primary_key), primary_partition: self.primary_partition, start_ts: self.start_ts, ttl_ms: self.ttl_remaining_ms(now).min(u32::MAX as u64) as u32 }
    }
}
impl MvccWrite {
    #[inline] pub fn encode(&self) -> R<B> {
        let extra = match &self.kind { MvccWriteKind::PutInline(v) => 8 + v.len(), _ => 0 }; let mut out = bytes::BytesMut::with_capacity(13 + extra);
        out.extend_from_slice(&self.start_ts.to_le_bytes()); match &self.kind {
            MvccWriteKind::PutInline(v) => { out.extend_from_slice(&0u32.to_le_bytes()); out.extend_from_slice(&(v.len() as u64).to_le_bytes()); out.extend_from_slice(v); }
            MvccWriteKind::PutDataRef => out.extend_from_slice(&1u32.to_le_bytes()),
            MvccWriteKind::Delete => out.extend_from_slice(&2u32.to_le_bytes()),
            MvccWriteKind::Rollback => out.extend_from_slice(&3u32.to_le_bytes()), MvccWriteKind::Lock => out.extend_from_slice(&4u32.to_le_bytes()),
        }
        out.extend_from_slice(&[u8::from(self.has_overlapped_rollback)]); Ok(out.freeze())
    }
    #[inline] pub fn decode_bytes(raw: &B) -> R<Self> { Self::decode_inner(raw.as_ref(), Some(raw)) }
    #[inline] pub fn decode(raw: &[u8]) -> R<Self> { Self::decode_inner(raw, None) }
    /// Zero-copy borrowed decode avoiding `Bytes::slice` atomic refcount churn on hot scans.
    #[inline] pub fn decode_ref(raw: &[u8]) -> R<MvccWriteRef<'_>> {
        if raw.len() < 13 || raw.len() as u64 > MAX_MVCC_RECORD_BYTES { return Err(cor("invalid MvccWrite length")); }
        let (start_ts, tag) = (u64::from_le_bytes(raw[0..8].try_into().unwrap()), u32::from_le_bytes(raw[8..12].try_into().unwrap()));
        let (kind, rb_off) = match tag {
            0 => {
                if raw.len() < 21 { return Err(cor("truncated MvccWrite::PutInline")); }
                let len = u64::from_le_bytes(raw[12..20].try_into().unwrap()) as usize;
                let end = 20usize.checked_add(len).filter(|&e| e < raw.len()).ok_or_else(|| cor("invalid MvccWrite::PutInline len"))?;
                (MvccWriteRef::PutInline(&raw[20..end]), end)
            }
            1 => (MvccWriteRef::PutDataRef(start_ts), 12),
            2 => (MvccWriteRef::Delete, 12),
            3 => (MvccWriteRef::Rollback, 12),
            4 => (MvccWriteRef::Lock, 12),
            _ => return Err(cor(format!("unknown MvccWriteKind tag {tag}"))),
        };
        if raw[rb_off] > 1 { return Err(cor("invalid MvccWrite bool")); }
        Ok(kind)
    }
    #[inline] fn decode_inner(raw: &[u8], owner: Option<&B>) -> R<Self> {
        if raw.len() < 13 || raw.len() as u64 > MAX_MVCC_RECORD_BYTES { return Err(cor("invalid MvccWrite length")); }
        let (start_ts, tag) = (u64::from_le_bytes(raw[0..8].try_into().unwrap()), u32::from_le_bytes(raw[8..12].try_into().unwrap()));
        let (kind, rb_off) = match tag {
            0 => {
                if raw.len() < 21 { return Err(cor("truncated MvccWrite::PutInline")); }
                let len = u64::from_le_bytes(raw[12..20].try_into().unwrap()) as usize;
                let end = 20usize.checked_add(len).filter(|&e| e < raw.len()).ok_or_else(|| cor("invalid MvccWrite::PutInline len"))?;
                (MvccWriteKind::PutInline(owner.map_or_else(|| B::copy_from_slice(&raw[20..end]), |b| b.slice(20..end))), end)
            }
            1 => (MvccWriteKind::PutDataRef, 12), 2 => (MvccWriteKind::Delete, 12), 3 => (MvccWriteKind::Rollback, 12), 4 => (MvccWriteKind::Lock, 12),
            _ => return Err(cor(format!("unknown MvccWriteKind tag {tag}"))),
        }; if raw[rb_off] > 1 { return Err(cor("invalid MvccWrite bool")); }
        Ok(Self { start_ts, kind, has_overlapped_rollback: raw[rb_off] != 0 })
    }
}
use MvccLock as Ml;
pub type LockSlot = (Arc<Ml>, bool);
#[derive(Default)]
struct ShardMap { locks: BTreeMap<B, LockSlot>, start_ts_counts: BTreeMap<u64, usize> }
impl ShardMap {
    #[inline] fn inc_ts(&mut self, ts: u64) { *self.start_ts_counts.entry(ts).or_insert(0) += 1; }
    #[inline] fn dec_ts(&mut self, ts: u64) {
        if let Entry::Occupied(mut e) = self.start_ts_counts.entry(ts) { if *e.get() <= 1 { e.remove(); } else { *e.get_mut() -= 1; } }
    }
    fn insert(&mut self, k: B, slot: LockSlot) -> Option<LockSlot> {
        let new_ts = slot.0.start_ts; let old = self.locks.insert(k, slot); match &old {
            Some((p, _)) if p.start_ts == new_ts => {}
            Some((p, _)) => { self.dec_ts(p.start_ts); self.inc_ts(new_ts); }
            None => self.inc_ts(new_ts),
        }
        old
    }
    fn remove(&mut self, k: &[u8]) -> Option<LockSlot> { let old = self.locks.remove(k)?; self.dec_ts(old.0.start_ts); Some(old) }
    fn clear(&mut self) { self.locks.clear(); self.start_ts_counts.clear(); }
    fn replace(&mut self, locks: BTreeMap<B, LockSlot>) {
        self.start_ts_counts.clear(); for (l, _) in locks.values() { *self.start_ts_counts.entry(l.start_ts).or_insert(0) += 1; }
        self.locks = locks;
    }
    fn replace_existing(&mut self, k: &[u8], slot: LockSlot) {
        if let Some(cur) = self.locks.get_mut(k) {
            let (old_ts, new_ts) = (cur.0.start_ts, slot.0.start_ts); *cur = slot; if old_ts != new_ts { self.dec_ts(old_ts); self.inc_ts(new_ts); }
        }
    }
    fn min_start_ts(&self) -> Option<u64> { self.start_ts_counts.first_key_value().map(|(&ts, _)| ts) }
}
#[derive(Default)]
struct TableLockShard(RwLock<ShardMap>, AtomicUsize);
impl TableLockShard {
    fn nonempty(&self) -> bool { self.1.load(SC) > 0 }
    fn min_start_ts(&self) -> Option<u64> { self.nonempty().then(|| self.0.read().min_start_ts()).flatten() }
}
#[derive(Default)]
struct PessimisticWaitState { next_id: u64, queues: HashMap<B, VecDeque<(u64, u64, Arc<Notify>)>>, wait_for: HashMap<u64, Vec<(u64, u64)>> }
impl PessimisticWaitState {
    fn would_deadlock(&self, waiter_ts: u64, holder_ts: u64) -> bool {
        if holder_ts == waiter_ts { return true; }
        let (mut stack, mut visited, mut steps) = (vec![holder_ts], std::collections::HashSet::from([holder_ts]), 0usize);
        while let Some(cur) = stack.pop() {
            if steps >= 256 { break; }
            steps += 1; let Some(edges) = self.wait_for.get(&cur) else { continue };
            for &(_, next) in edges { if next == waiter_ts { return true; } else if visited.insert(next) { stack.push(next); } }
        }
        false
    }
    fn register(&mut self, key: &B, waiter_ts: u64, holder_ts: u64) -> Result<(u64, Arc<Notify>), E> {
        if self.would_deadlock(waiter_ts, holder_ts) { return Err(E::Deadlock); }
        self.next_id = self.next_id.wrapping_add(1); let (wid, n) = (self.next_id, Arc::new(Notify::new()));
        self.queues.entry(key.clone()).or_default().push_back((wid, waiter_ts, n.clone()));
        self.wait_for.entry(waiter_ts).or_default().push((wid, holder_ts)); Ok((wid, n))
    }
    fn unregister(&mut self, key: &[u8], waiter_ts: u64, wid: u64, hand_off: bool) {
        if let Some(e) = self.wait_for.get_mut(&waiter_ts) {
            e.retain(|&(id, _)| id != wid);
            if e.is_empty() {
                self.wait_for.remove(&waiter_ts);
            }
        }
        if let Some(q) = self.queues.get_mut(key) {
            let was_front = q.front().is_some_and(|&(id, _, _)| id == wid);
            q.retain(|&(id, _, _)| id != wid);
            if q.is_empty() {
                self.queues.remove(key);
            } else if hand_off && was_front && let Some((_, _, next)) = q.front() {
                next.notify_one();
            }
        }
    }
    fn wake_key(&mut self, key: &[u8]) {
        if let Some((_, _, n)) = self.queues.get(key).and_then(|q| q.front()) {
            n.notify_one();
        }
    }
    fn wake_all(&mut self) {
        for q in self.queues.values() {
            if let Some((_, _, n)) = q.front() {
                n.notify_one();
            }
        }
    }
}

struct PessimisticWaitGuard<'a> {
    state: &'a parking_lot::Mutex<PessimisticWaitState>,
    waiters: &'a AtomicUsize,
    key: &'a [u8],
    waiter_ts: u64,
    wid: u64,
    hand_off_on_drop: bool,
}
impl Drop for PessimisticWaitGuard<'_> {
    fn drop(&mut self) {
        self.state
            .lock()
            .unregister(self.key, self.waiter_ts, self.wid, self.hand_off_on_drop);
        self.waiters.fetch_sub(1, SC);
    }
}

pub struct CellLockTable(DashMap<(Tid, Tbl), Arc<TableLockShard>>, ReadTsShards, DashMap<(Tid, Tbl), Arc<TabletKeyLatches>>, AtomicU64, parking_lot::Mutex<PessimisticWaitState>, AtomicUsize, AtomicU64, Box<[AtomicU64]>, AtomicU64);
impl Default for CellLockTable { fn default() -> Self { Self::new() } }
impl CellLockTable {
    def_fns! {
        pub fn new() -> Self { Self(DashMap::new(), ReadTsShards::default(), DashMap::new(), AtomicU64::new(0), parking_lot::Mutex::new(PessimisticWaitState::default()), AtomicUsize::new(0), AtomicU64::new(0), (0..TABLET_KEY_LATCH_SLOTS).map(|_| AtomicU64::new(0)).collect(), AtomicU64::new(0)) }
        #[inline] pub fn record_lock_release_lsn(&self, lsn: u64) { self.6.fetch_max(lsn, AR); }
        #[inline] pub fn last_lock_release_lsn(&self) -> u64 { self.6.load(ACQ) }
        #[inline] pub fn bump_global_write_epoch(&self) { self.8.fetch_add(1, AR); }
        #[inline] pub fn stripe_gen_for_lock_key(&self, k: &[u8]) -> (u64, u64) {
            let g = self.8.load(ACQ); let s = self.7[Self::latch_idx(k)].load(ACQ); (g, s)
        }
        #[inline] pub fn bump_stripe_for_write_parts(&self, t: Tid, b: Tbl, lk: &[u8]) {
            let mut h = 0xcbf29ce484222325u64;
            let mut feed = |bytes: &[u8]| { for &x in bytes { h ^= u64::from(x); h = h.wrapping_mul(0x100000001b3); } };
            let mut hdr = [0u8; 15];
            hdr[0] = simpledb_common::codec::NS_TENANT;
            hdr[1..9].copy_from_slice(&t.to_be_bytes());
            hdr[9] = simpledb_common::codec::TENANT_NS_DATA;
            hdr[10..14].copy_from_slice(&b.to_be_bytes());
            hdr[14] = simpledb_common::codec::DATA_TAG_MVCC_LOCK;
            feed(&hdr); feed(lk);
            self.7[(h as usize) & (TABLET_KEY_LATCH_SLOTS - 1)].fetch_add(1, AR);
        }
        #[inline] fn wake_key_if_waiting(&self, k: &[u8]) { if self.5.load(ACQ) > 0 { self.4.lock().wake_key(k); } }
        #[inline] fn wake_all_if_waiting(&self) { if self.5.load(ACQ) > 0 { self.4.lock().wake_all(); } }
        fn latch_idx(k: &[u8]) -> usize { (fnv1a_64(k) as usize) & (TABLET_KEY_LATCH_SLOTS - 1) }
        fn key_tbl(k: &[u8]) -> (Tid, Tbl) { parse_lk(k).map_or((0, 0), |(t, b, _)| (t, b)) }
        fn tablet_latches(&self, kt: (Tid, Tbl)) -> Arc<TabletKeyLatches> { self.2.get(&kt).map(|s| s.value().clone()).unwrap_or_else(|| self.2.entry(kt).or_default().value().clone()) }
        fn shard(&self, k: (Tid, Tbl)) -> Arc<TableLockShard> { self.0.get(&k).map(|s| s.value().clone()).unwrap_or_else(|| self.0.entry(k).or_default().value().clone()) }
        fn nonempty_shard(&self, k: (Tid, Tbl)) -> Option<Arc<TableLockShard>> { self.0.get(&k).filter(|s| s.nonempty()).map(|s| s.value().clone()) }
        fn read_barrier(&self, ts: u64) { self.1.observe(ts); }
        pub fn max_read_ts(&self) -> u64 { self.1.max_ts() }
        pub fn observe_ts(&self, ts: u64) { self.1.observe(ts); }
        pub fn persisted_read_ts_floor(&self) -> u64 { self.3.load(SC) }
        pub fn set_persisted_read_ts_floor(&self, ts: u64) { self.3.fetch_max(ts.min(u64::MAX - 3), SC); }
        pub fn len(&self) -> usize { self.0.iter().map(|e| e.1.load(SC)).sum() }
        pub fn is_empty(&self) -> bool { self.len() == 0 }
        /// O(1) lock-free check whether `(tid, tbl)` currently has any active (persisted or tentative) lock.
        #[inline] pub fn has_any_lock(&self, tid: Tid, tbl: Tbl) -> bool { self.0.get(&(tid, tbl)).is_some_and(|s| s.nonempty()) }
        pub fn clear(&self) { self.0.clear(); self.wake_all_if_waiting(); }
        pub fn clear_table(&self, tid: Tid, tbl: Tbl) { self.0.remove(&(tid, tbl)); self.2.remove_if(&(tid, tbl), |_, v| Arc::strong_count(v) == 1); self.wake_all_if_waiting(); }
        pub fn clear_tenant(&self, tid: Tid) {
            self.0.retain(|&(t, _), s| if t == tid { s.0.write().clear(); s.1.store(0, SC); false } else { true });
            self.2.retain(|&(t, _), v| t != tid || Arc::strong_count(v) > 1); self.wake_all_if_waiting();
        }
        pub fn get_lock(&self, k: &[u8]) -> Option<Arc<Ml>> { self.nonempty_shard(Self::key_tbl(k))?.0.read().locks.get(k).map(|(l, _)| l.clone()) }
        pub fn is_lock_persisted(&self, k: &[u8], sts: u64) -> bool { self.nonempty_shard(Self::key_tbl(k)).and_then(|s| s.0.read().locks.get(k).map(|(l, p)| l.start_ts == sts && *p)).unwrap_or(false) }
        /// Phase F3: Acquire an in-memory pessimistic lock while serializing against concurrent
        /// `prewrite_at`/`commit_local`/`commit_2pc` via `TabletKeyLatches::lock_one` (dropping the
        /// latch before waiting to avoid latch deadlocks) and never mutating a persisted lock's
        /// `min_commit_ts` in memory without WAL persistence.
        pub async fn acquire_in_memory_pessimistic_lock(&self, k: B, mut lock: Ml, wait_timeout: Duration) -> R<Omg<()>> {
            lock.lock_type = LockKind::Pessimistic; let (dl, shard) = (Instant::now() + wait_timeout, self.shard(Self::key_tbl(&k))); loop {
                let latch = self.lock_one(&k).await;
                let wait_info = {
                    let mut g = shard.0.write(); match g.locks.get(&k) {
                        None => { shard.1.fetch_add(1, SC); g.insert(k, (Arc::new(lock), false)); return Ok(latch); }
                        Some((cur, persisted)) if cur.start_ts == lock.start_ts => {
                            if !*persisted {
                                let mut upd = (**cur).clone();
                                (upd.min_commit_ts, upd.ttl_ms, upd.created_unix_ms) = (upd.min_commit_ts.max(lock.min_commit_ts), upd.ttl_ms.max(lock.ttl_ms), upd.created_unix_ms.max(lock.created_unix_ms));
                                g.replace_existing(&k, (Arc::new(upd), false));
                            }
                            return Ok(latch);
                        }
                        Some((cur, persisted)) => {
                            let now = now_unix_ms(); if cur.is_expired(now) {
                                if !*persisted && cur.lock_type == LockKind::Pessimistic { g.remove(&k); g.insert(k, (Arc::new(lock), false)); return Ok(latch); }
                                return Err(cur.key_locked_err(now));
                            }
                            let rem = dl.saturating_duration_since(Instant::now());
                            if rem.is_zero() { return Err(if cur.lock_type == LockKind::Pessimistic { E::LockWaitTimeout } else { cur.key_locked_err(now) }); }
                            let holder_rem_ms = cur
                                .created_unix_ms
                                .saturating_add(u64::from(cur.ttl_ms))
                                .saturating_sub(now)
                                .max(1);
                            let sleep_dur = rem.min(ms(holder_rem_ms));
                            let (wid, notify) = self.4.lock().register(&k, lock.start_ts, cur.start_ts)?;
                            self.5.fetch_add(1, SC);
                            (wid, notify, sleep_dur)
                        }
                    }
                };
                // Release key latch BEFORE sleeping so the lock owner can commit/rollback cleanly.
                drop(latch);
                let (wid, notify, sleep_dur) = wait_info;
                let mut wait_guard = PessimisticWaitGuard {
                    state: &self.4,
                    waiters: &self.5,
                    key: &k,
                    waiter_ts: lock.start_ts,
                    wid,
                    hand_off_on_drop: true,
                };
                let fut = notify.notified(); tokio::pin!(fut);
                fut.as_mut().enable(); if shard.0.read().locks.get(&k).is_some_and(|(cur, _)| cur.start_ts != lock.start_ts) {
                    let _ = tokio::time::timeout(sleep_dur, fut).await;
                }
                // Continuing loop to try acquiring; only hand off wake to next FIFO waiter if cancelled mid-await.
                wait_guard.hand_off_on_drop = false;
            }
        }
        pub fn release_in_memory_pessimistic_locks(&self, sts: u64, ks: &[B]) -> usize {
            let mut n = 0usize; for k in ks {
                let Some(s) = self.0.get(&Self::key_tbl(k)) else { continue };
                let removed = { let mut g = s.0.write(); g.locks.get(k).is_some_and(|(l, p)| l.start_ts == sts && l.lock_type == LockKind::Pessimistic && !*p) && g.remove(k).is_some() };
                if removed { s.1.fetch_sub(1, SC); self.wake_key_if_waiting(k); n += 1; }
            }
            n
        }
        pub fn min_for_tables(&self, ids: &[(Tid, Tbl)]) -> Option<u64> { ids.iter().filter_map(|id| self.0.get(id)?.min_start_ts()).min() }
        pub fn min_active_lock_start_ts(&self) -> Option<u64> { self.0.iter().filter_map(|t| t.min_start_ts()).min() }
        pub fn compute_safe_ts(&self, latest: u64) -> u64 { self.min_active_lock_start_ts().map_or(latest, |m| latest.min(m.saturating_sub(1))) }
        pub async fn lock_one(&self, k: &[u8]) -> Omg<()> { self.tablet_latches(Self::key_tbl(k)).slot(Self::latch_idx(k)).lock_owned().await }
        pub async fn lock_keys(&self, keys: &[B]) -> Vec<Omg<()>> {
            ret_if!(keys.is_empty(), Vec::new());
            let mut coords: Vec<((Tid, Tbl), usize)> = keys.iter().map(|k| (Self::key_tbl(k), Self::latch_idx(k))).collect();
            coords.sort_unstable(); coords.dedup();
            let (mut gs, mut cached) = (Vec::with_capacity(coords.len()), None::<((Tid, Tbl), Arc<TabletKeyLatches>)>); for (kt, slot) in coords {
                let tbl = match &cached {
                    Some((ck, tl)) if *ck == kt => tl.clone(), _ => { let tl = self.tablet_latches(kt); cached = Some((kt, tl.clone())); tl }
                }; gs.push(tbl.slot(slot).lock_owned().await);
            }
            gs
        }
        pub fn list_keys_by_start_ts(&self, t: Tid, b: Tbl, sts: u64) -> Vec<B> {
            let s = some_or!(self.nonempty_shard((t, b)) => return vec![]);
            s.0.read().locks.iter().filter(|(_, (l, _))| l.start_ts == sts).filter_map(|(k, _)| parse_lk(k).map(|(_, _, lk)| B::copy_from_slice(lk))).collect()
        }
        #[inline] pub fn record_read_and_check_lock_parts(&self, t: Tid, b: Tbl, lk: &[u8], ts: u64) -> Option<Arc<Ml>> {
            self.read_barrier(ts); let s = self.nonempty_shard((t, b))?; let k = simpledb_common::codec::encode_mvcc_lock_key(t, b, lk);
            s.0.read().locks.get(&k).filter(|(l, _)| l.blocks_read(ts)).map(|(l, _)| l.clone())
        }
        /// PERF-7: Single `SeqCst` read barrier + single lock-shard read guard across a batch of keys.
        pub fn record_read_and_check_locks_batch(&self, t: Tid, b: Tbl, lks: &[B], ts: u64) -> Option<Arc<Ml>> {
            self.read_barrier(ts); let s = self.nonempty_shard((t, b))?;
            let g = s.0.read(); let mut buf = Vec::with_capacity(64);
            buf.push(simpledb_common::codec::NS_TENANT);
            buf.extend_from_slice(&t.to_be_bytes());
            buf.push(simpledb_common::codec::TENANT_NS_DATA);
            buf.extend_from_slice(&b.to_be_bytes());
            buf.push(simpledb_common::codec::DATA_TAG_MVCC_LOCK);
            for lk in lks {
                buf.truncate(15); buf.extend_from_slice(lk);
                if let Some((l, _)) = g.locks.get(buf.as_slice()) && l.blocks_read(ts) { return Some(l.clone()); }
            }
            None
        }
        pub fn record_read_and_check_lock(&self, k: &[u8], ts: u64) -> Option<Arc<Ml>> {
            self.read_barrier(ts);
            self.nonempty_shard(Self::key_tbl(k))?.0.read().locks.get(k).and_then(|(l, _)| l.blocks_read(ts).then(|| l.clone()))
        }
        pub fn push_min_commit_ts(&self, k: &B, sts: u64, min_ts: u64) -> Option<Ml> {
            let s = self.0.get(&Self::key_tbl(k))?; let mut g = s.0.write(); let e = g.locks.get_mut(k)?; ret_if!(e.0.start_ts != sts, None);
            let mut upd = (*e.0).clone(); when!(min_ts > upd.min_commit_ts => upd.min_commit_ts = min_ts; e.0 = Arc::new(upd.clone())); Some(upd)
        }
        pub fn remove_if_owned(&self, k: &[u8], sts: u64) -> Option<Arc<Ml>> {
            let s = self.0.get(&Self::key_tbl(k))?; let mut g = s.0.write();
            ret_if!(!g.locks.get(k).is_some_and(|(l, _)| l.start_ts == sts), None); let rm = g.remove(k).map(|(l, _)| l);
            drop(g); when!(rm.is_some() => s.1.fetch_sub(1, SC); self.wake_key_if_waiting(k)); rm
        }
        pub fn prune_expired_in_memory_pessimistic(&self, now: u64) -> usize {
            let mut pruned = Vec::new(); for s in self.0.iter() {
                if !s.nonempty() { continue; }
                let mut g = s.0.write();
                let expired: Vec<B> = g.locks.iter().filter(|(_, (l, p))| !*p && l.lock_type == LockKind::Pessimistic && l.is_expired(now)).map(|(k, _)| k.clone()).collect();
                for k in expired { if g.remove(&k).is_some() { s.1.fetch_sub(1, SC); pruned.push(k); } }
            }
            if !pruned.is_empty() && self.5.load(ACQ) > 0 { let mut w = self.4.lock(); for k in &pruned { w.wake_key(k); } }
            pruned.len()
        }
        pub fn expired_locks(&self, now: u64) -> Vec<(B, Arc<Ml>)> {
            self.prune_expired_in_memory_pessimistic(now);
            self.0.iter().filter(|s| s.nonempty()).flat_map(|s| s.0.read().locks.iter().filter(|(_, (l, _))| l.is_expired(now)).map(|(k, (l, _))| (k.clone(), l.clone())).collect::<Vec<_>>()).collect()
        }
        pub fn replace_all(&self, entries: Vec<(B, Arc<Ml>)>) {
            let mut grouped: BTreeMap<(Tid, Tbl), BTreeMap<B, LockSlot>> = BTreeMap::new();
            for (k, v) in entries { grouped.entry(Self::key_tbl(&k)).or_default().insert(k, (v, true)); }
            let (existing, kept): (Vec<_>, std::collections::HashSet<_>) = (self.0.iter().map(|e| *e.key()).collect(), grouped.keys().copied().collect());
            for (kt, map) in grouped { let s = self.shard(kt); let mut g = s.0.write(); let n = map.len(); g.replace(map); s.1.store(n, SC); }
            for kt in existing { if !kept.contains(&kt) && let Some((_, s)) = self.0.remove(&kt) { s.0.write().clear(); s.1.store(0, SC); } }
        }
        fn merge_staged_lock(existing: &Ml, incoming: &Arc<Ml>) -> Arc<Ml> {
            if existing.lock_type == LockKind::Pessimistic { return incoming.clone(); }
            if incoming.lock_type == LockKind::Pessimistic { return Arc::new(existing.clone()); }
            let mut merged = existing.clone();
            (merged.start_ts, merged.min_commit_ts) = (existing.start_ts.min(incoming.start_ts), existing.min_commit_ts.min(incoming.min_commit_ts));
            Arc::new(merged)
        }
        fn stage_lock_entry(&self, k: B, incoming: Arc<Ml>) {
            let s = self.shard(Self::key_tbl(&k)); let mut g = s.0.write();
            if let Some((cur, persisted)) = g.locks.get(&k) { let (m, p) = (Self::merge_staged_lock(cur, &incoming), *persisted); g.replace_existing(&k, (m, p)); }
            else { s.1.fetch_add(1, SC); g.insert(k, (incoming, true)); }
        }
        pub fn upsert_all_conservative(&self, entries: &[(B, Arc<Ml>)]) { for (k, v) in entries { self.stage_lock_entry(k.clone(), v.clone()); } }
        pub fn stage_wal_lock_put(&self, k: &[u8], raw: &B) { if let Ok(l) = Ml::decode(raw) { self.stage_lock_entry(B::copy_from_slice(k), Arc::new(l)); } }
        pub fn record_range_read_and_check_overlap(&self, t: Tid, b: Tbl, swk: &[u8], ewk: &[u8], ts: u64) -> Option<Arc<Ml>> {
            self.read_barrier(ts); let (s, lpfx) = (self.nonempty_shard((t, b))?, lock_pfx(t, b));
            let mut lo = lpfx.to_vec(); if swk.len() > 15 && swk[14] == DATA_TAG_MVCC_WRITE {
                if let Ok((raw, _)) = decode_bytes_ascending(&swk[15..]) { lo.extend_from_slice(&raw); }
                else if swk.len() <= 23 { let tail = &swk[15..]; lo.extend_from_slice(&tail[..tail.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1)]); }
            }
            let hi = (ewk.len() > 15 && ewk[14] == DATA_TAG_MVCC_WRITE).then_some(&ewk[15..]).and_then(|tail| {
                if let Ok((raw, rest)) = decode_bytes_ascending(tail) { Some(([&lpfx[..], raw.as_slice()].concat(), !rest.is_empty())) }
                else { (ewk.len() <= 23).then(|| ([&lpfx[..], tail].concat(), false)) }
            }); let hits = |k: &[u8], (l, _): &LockSlot| l.blocks_read(ts) && parse_lk(k).is_some_and(|(_, _, lk)| {
                let p = wk_pfx(t, b, lk); prefix_end(&p).as_deref().is_none_or(|pe| pe > swk) && p.as_ref() < ewk
            }); let g = s.0.read(); let prev = g.locks.range::<[u8], _>((Bound::Unbounded, Bound::Excluded(lo.as_slice()))).next_back();
            when!(let Some((pk, pl)) = prev, hits(pk, pl) => return Some(pl.0.clone()));
            let hi_b = match &hi { Some((h, _)) if lo.as_slice() > h.as_slice() => return None, Some((h, true)) => Bound::Included(h.as_slice()), Some((h, false)) => Bound::Excluded(h.as_slice()), None => Bound::Unbounded };
            g.locks.range::<[u8], _>((Bound::Included(lo.as_slice()), hi_b)).find(|(k, l)| hits(k, l)).map(|(_, (l, _))| l.clone())
        }
        pub fn remove_unpersisted_if_owned(&self, kt: (Tid, Tbl), k: &[u8], sts: u64) -> bool {
            let Some(s) = self.nonempty_shard(kt) else { return false };
            let removed = { let mut g = s.0.write(); g.locks.get(k).is_some_and(|(l, p)| l.start_ts == sts && !*p) && g.remove(k).is_some() };
            if removed { s.1.fetch_sub(1, SC); self.wake_key_if_waiting(k); }
            removed
        }
        pub fn try_insert_tentative(&self, k: B, mut lock: Ml) -> Result<Option<Option<LockSlot>>, Arc<Ml>> {
            let s = self.shard(Self::key_tbl(&k)); s.1.fetch_add(1, SC); let mut g = s.0.write(); if let Some((cur, persisted)) = g.locks.get(&k) {
                s.1.fetch_sub(1, SC); bail_if!(cur.start_ts != lock.start_ts, cur.clone());
                let upgrading_async = cur.lock_type == LockKind::Pessimistic && !cur.use_async_commit && lock.use_async_commit;
                ret_if!(*persisted && (cur.lock_type != LockKind::Pessimistic || (lock.lock_type == LockKind::Pessimistic && !upgrading_async)), Ok(None));
                lock.min_commit_ts = lock.min_commit_ts.max(cur.min_commit_ts); return Ok(Some(g.insert(k, (Arc::new(lock), false))));
            }
            g.insert(k, (Arc::new(lock), false)); Ok(Some(None))
        }
        pub fn revert_tentative(&self, k: &[u8], sts: u64, prev: Option<LockSlot>) {
            let s = some_or!(self.0.get(&Self::key_tbl(k)) => return); let removed = {
                let mut g = s.0.write(); if !g.locks.get(k).is_some_and(|(l, p)| l.start_ts == sts && !*p) { return; }
                match prev { Some(old) => { g.replace_existing(k, old); false } None => { when!(g.remove(k).is_some() => _ = s.1.fetch_sub(1, SC)); true } }
            }; when!(removed => self.wake_key_if_waiting(k));
        }
        pub fn apply_wal_lock_op(&self, k: &[u8], val: Option<&B>) {
            let kt = Self::key_tbl(k); match val {
                Some(raw) => if let Ok(l) = Ml::decode(raw) { let s = self.shard(kt); s.1.fetch_add(1, SC); when!(s.0.write().insert(B::copy_from_slice(k), (Arc::new(l), true)).is_some() => s.1.fetch_sub(1, SC)); },
                None => if let Some(s) = self.0.get(&kt) && s.0.write().remove(k).is_some() { s.1.fetch_sub(1, SC); self.wake_key_if_waiting(k); },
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
