use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use serde::Serialize;
use simpledb_common::codec::extract_tenant_id;
use simpledb_common::{DbError, DbResult, TxId, fnv1a_64, now_unix_ms};
use tokio::sync::oneshot;

const MAX_DEADLOCK_HISTORY: usize = 64;
const LOCK_SHARDS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum LockMode { Shared, Exclusive }
impl LockMode { #[inline] fn compat(a: Self, b: Self) -> bool { matches!((a, b), (Self::Shared, Self::Shared)) } }

#[derive(Debug, Clone, Serialize)]
pub struct DeadlockRecord { pub timestamp_unix_ms: u64, pub victim_tx_id: TxId, pub key_hex: String, pub blockers: Vec<TxId>, pub cycle: Vec<TxId> }
#[derive(Debug, Clone, Serialize)]
pub struct LockHolderInfo { pub tx_id: TxId, pub mode: LockMode }
#[derive(Debug, Clone, Serialize)]
pub struct LockEntryDiagnostic { pub key_hex: String, pub holders: Vec<LockHolderInfo>, pub waiters: Vec<LockHolderInfo> }
#[derive(Debug, Clone, Serialize)]
pub struct LockDiagnosticsSnapshot { pub held_keys: usize, pub total_waiters: usize, pub deadlocks_total: u64, pub entries: Vec<LockEntryDiagnostic> }

struct Waiter { tx_id: TxId, mode: LockMode, prev_held: Option<LockMode>, wake: oneshot::Sender<DbResult<()>> }

/// Inline single-holder storage avoids allocating a HashMap on 99.9% of uncontended row locks.
#[derive(Default)]
enum Holders { #[default] Empty, One(TxId, LockMode), Many(HashMap<TxId, LockMode>) }
impl Holders {
    #[inline] fn is_empty(&self) -> bool { matches!(self, Self::Empty) }
    #[inline] fn len(&self) -> usize { match self { Self::Empty => 0, Self::One(..) => 1, Self::Many(m) => m.len() } }
    #[inline] fn get(&self, id: &TxId) -> Option<LockMode> {
        match self { Self::Empty => None, Self::One(t, m) => (t == id).then_some(*m), Self::Many(m) => m.get(id).copied() }
    }
    fn insert(&mut self, id: TxId, mode: LockMode) {
        match self {
            Self::Empty => *self = Self::One(id, mode),
            Self::One(t, m) if *t == id => *m = mode,
            Self::One(t, m) => *self = Self::Many(HashMap::from([(*t, *m), (id, mode)])),
            Self::Many(m) => { m.insert(id, mode); }
        }
    }
    fn remove(&mut self, id: &TxId) {
        match self {
            Self::One(t, _) if t == id => *self = Self::Empty,
            Self::Many(m) => {
                m.remove(id);
                if m.len() == 1 { let (&t, &md) = m.iter().next().unwrap(); *self = Self::One(t, md); }
                else if m.is_empty() { *self = Self::Empty; }
            }
            _ => {}
        }
    }
    fn restore(&mut self, id: TxId, prev: Option<LockMode>) {
        match prev { Some(m) => self.insert(id, m), None => self.remove(&id) }
    }
    #[inline] fn all_compat(&self, mode: LockMode) -> bool {
        match self { Self::Empty => true, Self::One(_, m) => LockMode::compat(*m, mode), Self::Many(m) => m.values().all(|&x| LockMode::compat(x, mode)) }
    }
    fn collect_blockers(&self, tx_id: TxId, mode: LockMode, out: &mut HashSet<TxId>) {
        let mut add = |h: TxId, hm: LockMode| if h != tx_id && !LockMode::compat(hm, mode) { out.insert(h); };
        match self { Self::Empty => {} Self::One(h, hm) => add(*h, *hm), Self::Many(m) => for (&h, &hm) in m { add(h, hm); } }
    }
    fn to_info(&self) -> Vec<LockHolderInfo> {
        match self {
            Self::Empty => Vec::new(),
            Self::One(tx_id, mode) => vec![LockHolderInfo { tx_id: *tx_id, mode: *mode }],
            Self::Many(m) => m.iter().map(|(&tx_id, &mode)| LockHolderInfo { tx_id, mode }).collect(),
        }
    }
}

#[derive(Default)]
struct LockEntry { holders: Holders, waiters: VecDeque<Waiter> }

#[derive(Default)]
struct WaitGraphState {
    key_edges: HashMap<Bytes, Vec<(TxId, TxId)>>,
    adj: HashMap<TxId, HashMap<TxId, u32>>,
    deadlocks: VecDeque<DeadlockRecord>,
    deadlocks_total: u64,
}
impl WaitGraphState {
    fn sync_key(&mut self, key: &Bytes, entry: Option<&LockEntry>) {
        if let Some(old) = self.key_edges.remove(key) {
            for (u, v) in old {
                if let Some(m) = self.adj.get_mut(&u) {
                    if let Some(c) = m.get_mut(&v) { if *c <= 1 { m.remove(&v); } else { *c -= 1; } }
                    if m.is_empty() { self.adj.remove(&u); }
                }
            }
        }
        let Some(e) = entry else { return; };
        if e.waiters.is_empty() { return; }
        let mut edges = Vec::new();
        let mut seen = HashSet::new();
        for (i, w) in e.waiters.iter().enumerate() {
            seen.clear();
            e.holders.collect_blockers(w.tx_id, w.mode, &mut seen);
            for prev in e.waiters.iter().take(i) {
                if prev.tx_id != w.tx_id && !LockMode::compat(prev.mode, w.mode) { seen.insert(prev.tx_id); }
            }
            for &b in &seen {
                edges.push((w.tx_id, b));
                *self.adj.entry(w.tx_id).or_default().entry(b).or_insert(0) += 1;
            }
        }
        if !edges.is_empty() { self.key_edges.insert(key.clone(), edges); }
    }
    fn find_cycle(&self, waiter: TxId, targets: &HashSet<TxId>) -> Option<Vec<TxId>> {
        let (mut parent, mut stack, mut visited) = (HashMap::new(), Vec::with_capacity(targets.len()), HashSet::new());
        for &t in targets { parent.insert(t, waiter); stack.push(t); }
        while let Some(cur) = stack.pop() {
            if cur == waiter {
                let (mut cycle, mut node) = (vec![waiter], cur);
                while let Some(&prev) = parent.get(&node) { cycle.push(prev); if prev == waiter { break; } node = prev; }
                cycle.reverse();
                return Some(cycle);
            }
            if visited.insert(cur) && let Some(nexts) = self.adj.get(&cur) {
                for &nxt in nexts.keys() { parent.entry(nxt).or_insert(cur); stack.push(nxt); }
            }
        }
        None
    }
    fn record_deadlock(&mut self, victim_tx_id: TxId, key: &[u8], blockers: &HashSet<TxId>, cycle: Vec<TxId>) {
        self.deadlocks_total += 1;
        if self.deadlocks.len() >= MAX_DEADLOCK_HISTORY { self.deadlocks.pop_front(); }
        self.deadlocks.push_back(DeadlockRecord { timestamp_unix_ms: now_unix_ms(), victim_tx_id, key_hex: hex::encode(key), blockers: blockers.iter().copied().collect(), cycle });
    }
}

#[inline] fn shard_idx(key: &[u8]) -> usize { (fnv1a_64(key) as usize) & (LOCK_SHARDS - 1) }
/// Wait-for edges never cross tenants, so partitioning `wait_graphs` by `TenantId` eliminates global deadlock-graph contention!
#[inline] fn wg_shard_idx(key: &[u8]) -> usize { (extract_tenant_id(key).unwrap_or(0) as usize) & (LOCK_SHARDS - 1) }

fn drop_waiters(entry: &mut LockEntry, tx_id: TxId, active_waiters: &AtomicUsize) {
    let before = entry.waiters.len();
    entry.waiters.retain(|w| w.tx_id != tx_id);
    let removed = before - entry.waiters.len();
    if removed > 0 { active_waiters.fetch_sub(removed, Ordering::AcqRel); }
}

fn try_grant_immediate(entry: &mut LockEntry, tx_id: TxId, mode: LockMode) -> bool {
    if let Some(held) = entry.holders.get(&tx_id) {
        if held == LockMode::Exclusive || held == mode { return true; }
        if mode == LockMode::Exclusive && entry.holders.len() == 1 { entry.holders.insert(tx_id, LockMode::Exclusive); return true; }
        return false;
    }
    if entry.waiters.front().is_some_and(|f| !LockMode::compat(f.mode, mode)) { return false; }
    if entry.holders.all_compat(mode) { entry.holders.insert(tx_id, mode); true } else { false }
}

struct CancelLockGuard<'a> { mgr: &'a LockManager, tx_id: TxId, key: Bytes, prev_held: Option<LockMode>, armed: bool }
impl Drop for CancelLockGuard<'_> {
    fn drop(&mut self) {
        if !self.armed { return; }
        let mut shard = self.mgr.shards[shard_idx(&self.key)].lock();
        if let Some(entry) = shard.get_mut(&self.key) {
            drop_waiters(entry, self.tx_id, &self.mgr.active_waiters);
            // Only restore/downgrade if tx_id is STILL a holder (never re-insert after release_all).
            if entry.holders.get(&self.tx_id).is_some() {
                entry.holders.restore(self.tx_id, self.prev_held);
            }
        }
        self.mgr.wake_in_shard(&mut shard, &self.key, true);
    }
}

/// 64-shard lock manager (strict lock order: `shards -> wait_graphs`) with inline single-holder fast path and per-tenant sharded deadlock graphs.
pub struct LockManager {
    shards: [Mutex<HashMap<Bytes, LockEntry>>; LOCK_SHARDS],
    wait_graphs: [Mutex<WaitGraphState>; LOCK_SHARDS],
    active_waiters: AtomicUsize,
}

impl LockManager {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            wait_graphs: std::array::from_fn(|_| Mutex::new(WaitGraphState::default())),
            active_waiters: AtomicUsize::new(0),
        }
    }

    fn wake_in_shard(&self, shard: &mut HashMap<Bytes, LockEntry>, key: &Bytes, sync_graph: bool) {
        let had_waiters = shard.get(key).is_some_and(|e| !e.waiters.is_empty());
        if let Some(entry) = shard.get_mut(key) {
            while let Some(front) = entry.waiters.front() {
                let can_grant = if entry.holders.get(&front.tx_id).is_some() { entry.holders.len() == 1 } else { entry.holders.all_compat(front.mode) };
                if !can_grant { break; }
                let w = entry.waiters.pop_front().unwrap();
                self.active_waiters.fetch_sub(1, Ordering::AcqRel);
                if w.wake.is_closed() { continue; }
                entry.holders.insert(w.tx_id, w.mode);
                // INV-NEW-06: on dropped receiver, restore `prev_held` instead of removing, preserving upgrade holder's Shared lock!
                if w.wake.send(Ok(())).is_err() { entry.holders.restore(w.tx_id, w.prev_held); }
            }
            if entry.holders.is_empty() && entry.waiters.is_empty() { shard.remove(key); }
        }
        if sync_graph || had_waiters {
            self.wait_graphs[wg_shard_idx(key)].lock().sync_key(key, shard.get(key));
        }
    }

    pub async fn lock(&self, tx_id: TxId, key: Bytes, mode: LockMode, timeout: Duration) -> DbResult<()> {
        let (rx, prev_held) = {
            let mut shard = self.shards[shard_idx(&key)].lock();
            let entry = shard.entry(key.clone()).or_default();
            if try_grant_immediate(entry, tx_id, mode) { return Ok(()); }
            let prev_held = entry.holders.get(&tx_id);
            let is_upgrade = prev_held.is_some();
            let mut blockers = HashSet::new();
            entry.holders.collect_blockers(tx_id, mode, &mut blockers);
            if !is_upgrade {
                for w in &entry.waiters { if w.tx_id != tx_id && !LockMode::compat(w.mode, mode) { blockers.insert(w.tx_id); } }
            }
            let (tx, rx) = oneshot::channel();
            let waiter = Waiter { tx_id, mode, prev_held, wake: tx };
            if is_upgrade { entry.waiters.push_front(waiter); } else { entry.waiters.push_back(waiter); }
            {
                let mut wg = self.wait_graphs[wg_shard_idx(&key)].lock();
                wg.sync_key(&key, Some(entry));
                if let Some(cycle) = wg.find_cycle(tx_id, &blockers) {
                    if is_upgrade { entry.waiters.pop_front(); } else { entry.waiters.pop_back(); }
                    wg.sync_key(&key, Some(entry));
                    wg.record_deadlock(tx_id, &key, &blockers, cycle);
                    return Err(DbError::Deadlock);
                }
            }
            self.active_waiters.fetch_add(1, Ordering::AcqRel);
            (rx, prev_held)
        };
        let mut guard = CancelLockGuard { mgr: self, tx_id, key, prev_held, armed: true };
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(()))) => { guard.armed = false; Ok(()) }
            Ok(Ok(Err(e))) => Err(e),
            _ => Err(DbError::LockWaitTimeout),
        }
    }

    pub fn release_all(&self, tx_id: TxId, keys: &[Bytes]) {
        if keys.is_empty() { return; }
        for key in keys {
            let mut shard = self.shards[shard_idx(key)].lock();
            let mut had = false;
            if let Some(entry) = shard.get_mut(key) {
                had = !entry.waiters.is_empty();
                entry.holders.remove(&tx_id);
                drop_waiters(entry, tx_id, &self.active_waiters);
            }
            self.wake_in_shard(&mut shard, key, had);
        }
    }

    pub fn abort_waiters(&self, tx_id: TxId) {
        for shard_m in &self.shards {
            let mut shard = shard_m.lock();
            let keys: Vec<Bytes> = shard.iter().filter(|(_, e)| e.waiters.iter().any(|w| w.tx_id == tx_id)).map(|(k, _)| k.clone()).collect();
            for key in keys {
                if let Some(entry) = shard.get_mut(&key) {
                    let mut i = 0;
                    while i < entry.waiters.len() {
                        if entry.waiters[i].tx_id == tx_id {
                            let w = entry.waiters.remove(i).unwrap();
                            self.active_waiters.fetch_sub(1, Ordering::AcqRel);
                            let _ = w.wake.send(Err(DbError::TransactionNotFound(format!("transaction {tx_id} killed by admin"))));
                        } else { i += 1; }
                    }
                }
                self.wake_in_shard(&mut shard, &key, true);
            }
        }
    }

    pub fn held_entry_count(&self) -> usize { self.shards.iter().map(|s| s.lock().len()).sum() }
    pub fn deadlocks_total(&self) -> u64 { self.wait_graphs.iter().map(|w| w.lock().deadlocks_total).sum() }
    pub fn recent_deadlocks(&self) -> Vec<DeadlockRecord> {
        let mut all = Vec::new();
        for wg in &self.wait_graphs {
            all.extend(wg.lock().deadlocks.iter().cloned());
        }
        all.sort_by_key(|r| r.timestamp_unix_ms);
        if all.len() > MAX_DEADLOCK_HISTORY {
            all.drain(..all.len() - MAX_DEADLOCK_HISTORY);
        }
        all
    }
    pub fn snapshot_diagnostics(&self) -> LockDiagnosticsSnapshot {
        let (mut total_waiters, mut entries) = (0usize, Vec::new());
        for shard_m in &self.shards {
            for (k, e) in shard_m.lock().iter() {
                total_waiters += e.waiters.len();
                entries.push(LockEntryDiagnostic {
                    key_hex: hex::encode(k), holders: e.holders.to_info(),
                    waiters: e.waiters.iter().map(|w| LockHolderInfo { tx_id: w.tx_id, mode: w.mode }).collect(),
                });
            }
        }
        LockDiagnosticsSnapshot { held_keys: entries.len(), total_waiters, deadlocks_total: self.deadlocks_total(), entries }
    }
}
impl Default for LockManager { fn default() -> Self { Self::new() } }
