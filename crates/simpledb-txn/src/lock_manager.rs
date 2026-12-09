use std::collections::{HashMap, HashSet, VecDeque}; use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering}; use std::time::Duration;
use bytes::Bytes; use parking_lot::Mutex; use serde::Serialize; use simpledb_common::codec::extract_tenant_id;
use simpledb_common::{DbError, DbResult, TxId, fnv1a_64, now_unix_ms}; use tokio::sync::oneshot; const MAX_DL_HIST: usize = 64;
const SHARDS: usize = 64;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)] pub enum LockMode { Shared, Exclusive }
impl LockMode { #[inline] fn compat(a: Self, b: Self) -> bool { matches!((a, b), (Self::Shared, Self::Shared)) } }
#[derive(Debug, Clone, Serialize)] pub struct DeadlockRecord { pub timestamp_unix_ms: u64, pub victim_tx_id: TxId, pub key_hex: String, pub blockers: Vec<TxId>, pub cycle: Vec<TxId> }
#[derive(Debug, Clone, Serialize)] pub struct LockHolderInfo { pub tx_id: TxId, pub mode: LockMode }
#[derive(Debug, Clone, Serialize)] pub struct LockEntryDiagnostic { pub key_hex: String, pub holders: Vec<LockHolderInfo>, pub waiters: Vec<LockHolderInfo> }
#[derive(Debug, Clone, Serialize)] pub struct LockDiagnosticsSnapshot { pub held_keys: usize, pub total_waiters: usize, pub deadlocks_total: u64, pub entries: Vec<LockEntryDiagnostic> }
struct Waiter { tx_id: TxId, mode: LockMode, prev_held: Option<LockMode>, wake: oneshot::Sender<DbResult<()>> }
#[derive(Default)] enum Holders { #[default] Empty, One(TxId, LockMode), Many(HashMap<TxId, LockMode>) } impl Holders {
    #[inline] fn is_empty(&self) -> bool { matches!(self, Self::Empty) }
    #[inline] fn len(&self) -> usize { match self { Self::Empty => 0, Self::One(..) => 1, Self::Many(m) => m.len() } }
    #[inline] fn get(&self, id: &TxId) -> Option<LockMode> { match self { Self::Empty => None, Self::One(t, m) => (t == id).then_some(*m), Self::Many(m) => m.get(id).copied() } }
    fn insert(&mut self, id: TxId, mode: LockMode) { match self {
            Self::Empty => *self = Self::One(id, mode), Self::One(t, m) if *t == id => *m = mode,
            Self::One(t, m) => *self = Self::Many(HashMap::from([(*t, *m), (id, mode)])), Self::Many(m) => { m.insert(id, mode); } } }
    fn remove(&mut self, id: &TxId) { match self { Self::One(t, _) if t == id => *self = Self::Empty,
            Self::Many(m) => { m.remove(id); if m.len() == 1 { let (&t, &md) = m.iter().next().unwrap(); *self = Self::One(t, md); } else if m.is_empty() { *self = Self::Empty; } }
            _ => {} } }
    fn restore(&mut self, id: TxId, prev: Option<LockMode>) { match prev { Some(m) => self.insert(id, m), None => self.remove(&id) } }
    #[inline] fn all_compat(&self, mode: LockMode) -> bool { match self { Self::Empty => true, Self::One(_, m) => LockMode::compat(*m, mode), Self::Many(m) => m.values().all(|&x| LockMode::compat(x, mode)) } }
    fn blockers(&self, tx_id: TxId, mode: LockMode, out: &mut HashSet<TxId>) {
        let mut add = |h: TxId, hm| if h != tx_id && !LockMode::compat(hm, mode) { out.insert(h); };
        match self { Self::Empty => {} Self::One(h, hm) => add(*h, *hm), Self::Many(m) => for (&h, &hm) in m { add(h, hm); } } }
    fn to_info(&self) -> Vec<LockHolderInfo> {
        match self { Self::Empty => Vec::new(), Self::One(tx_id, mode) => vec![LockHolderInfo { tx_id: *tx_id, mode: *mode }], Self::Many(m) => m.iter().map(|(&tx_id, &mode)| LockHolderInfo { tx_id, mode }).collect() }
        } }
#[derive(Default)] struct LockEntry { holders: Holders, waiters: VecDeque<Waiter> }
#[derive(Default)] struct WaitGraphState { key_edges: HashMap<Bytes, Vec<(TxId, TxId)>>, adj: HashMap<TxId, HashMap<TxId, u32>>, deadlocks: VecDeque<DeadlockRecord>, deadlocks_total: u64 }
impl WaitGraphState { fn sync_key(&mut self, key: &Bytes, entry: Option<&LockEntry>) { if let Some(old) = self.key_edges.remove(key) {
            for (u, v) in old { if let Some(m) = self.adj.get_mut(&u) {
            if let Some(c) = m.get_mut(&v) { if *c <= 1 { m.remove(&v); } else { *c -= 1; } }
            if m.is_empty() { self.adj.remove(&u); } } } } let Some(e) = entry.filter(|e| !e.waiters.is_empty()) else { return; };
        let (mut edges, mut seen) = (Vec::new(), HashSet::new()); for (i, w) in e.waiters.iter().enumerate() {
            seen.clear(); e.holders.blockers(w.tx_id, w.mode, &mut seen);
            for p in e.waiters.iter().take(i) { if p.tx_id != w.tx_id && !LockMode::compat(p.mode, w.mode) { seen.insert(p.tx_id); } }
            for &b in &seen { edges.push((w.tx_id, b)); *self.adj.entry(w.tx_id).or_default().entry(b).or_insert(0) += 1; } }
        if !edges.is_empty() { self.key_edges.insert(key.clone(), edges); } }
    fn find_cycle(&self, waiter: TxId, targets: &HashSet<TxId>) -> Option<Vec<TxId>> {
        let (mut parent, mut stack, mut vis) = (HashMap::new(), Vec::with_capacity(targets.len()), HashSet::new());
        for &t in targets { parent.insert(t, waiter); stack.push(t); } while let Some(cur) = stack.pop() { if cur == waiter {
            let (mut cyc, mut n) = (vec![waiter], cur);
            while let Some(&p) = parent.get(&n) { cyc.push(p); if p == waiter { break; } n = p; } cyc.reverse(); return Some(cyc); }
            if vis.insert(cur) && let Some(nx) = self.adj.get(&cur) { for &nxt in nx.keys() { parent.entry(nxt).or_insert(cur); stack.push(nxt); } }
            } None } fn record_deadlock(&mut self, victim_tx_id: TxId, key: &[u8], blockers: &HashSet<TxId>, cycle: Vec<TxId>) {
        self.deadlocks_total += 1; if self.deadlocks.len() >= MAX_DL_HIST { self.deadlocks.pop_front(); }
        self.deadlocks.push_back(DeadlockRecord { timestamp_unix_ms: now_unix_ms(), victim_tx_id, key_hex: hex::encode(key), blockers: blockers.iter().copied().collect(), cycle });
        } }
#[inline] fn s_idx(k: &[u8]) -> usize { (fnv1a_64(k) as usize) & (SHARDS - 1) }
#[inline] fn wg_idx(k: &[u8]) -> usize { (extract_tenant_id(k).unwrap_or(0) as usize) & (SHARDS - 1) }
fn drop_waiters(e: &mut LockEntry, tx_id: TxId, aw: &AtomicUsize) {
    let n = e.waiters.len(); e.waiters.retain(|w| w.tx_id != tx_id); if n > e.waiters.len() { aw.fetch_sub(n - e.waiters.len(), Ordering::AcqRel); }
    }
fn try_grant(e: &mut LockEntry, tx_id: TxId, mode: LockMode) -> bool { if let Some(h) = e.holders.get(&tx_id) {
        if h == LockMode::Exclusive || h == mode { return true; }
        if mode == LockMode::Exclusive && e.holders.len() == 1 { e.holders.insert(tx_id, LockMode::Exclusive); return true; } return false;
        }
    !e.waiters.front().is_some_and(|f| !LockMode::compat(f.mode, mode)) && e.holders.all_compat(mode) && { e.holders.insert(tx_id, mode); true }
    }
struct CancelGuard<'a> { mgr: &'a LockManager, tx_id: TxId, key: Bytes, prev_held: Option<LockMode>, armed: bool }
impl Drop for CancelGuard<'_> { fn drop(&mut self) { if !self.armed { return; } let mut sh = self.mgr.shards[s_idx(&self.key)].lock();
        if let Some(e) = sh.get_mut(&self.key) { drop_waiters(e, self.tx_id, &self.mgr.active_waiters); if e.holders.get(&self.tx_id).is_some() { e.holders.restore(self.tx_id, self.prev_held); } }
        self.mgr.wake_in_shard(&mut sh, &self.key, true); } }
pub struct LockManager { shards: [Mutex<HashMap<Bytes, LockEntry>>; SHARDS], wait_graphs: [Mutex<WaitGraphState>; SHARDS], active_waiters: AtomicUsize }
impl LockManager {
    pub fn new() -> Self { Self { shards: std::array::from_fn(|_| Mutex::new(HashMap::new())), wait_graphs: std::array::from_fn(|_| Mutex::new(WaitGraphState::default())), active_waiters: AtomicUsize::new(0) } }
    fn wake_in_shard(&self, sh: &mut HashMap<Bytes, LockEntry>, key: &Bytes, sync: bool) {
        let had = sh.get(key).is_some_and(|e| !e.waiters.is_empty()); if let Some(e) = sh.get_mut(key) {
            while let Some(f) = e.waiters.front() {
            if !(if e.holders.get(&f.tx_id).is_some() { e.holders.len() == 1 } else { e.holders.all_compat(f.mode) }) { break; }
            let w = e.waiters.pop_front().unwrap(); self.active_waiters.fetch_sub(1, Ordering::AcqRel); if w.wake.is_closed() { continue; }
            e.holders.insert(w.tx_id, w.mode); if w.wake.send(Ok(())).is_err() { e.holders.restore(w.tx_id, w.prev_held); } }
            if e.holders.is_empty() && e.waiters.is_empty() { sh.remove(key); } }
        if sync || had { self.wait_graphs[wg_idx(key)].lock().sync_key(key, sh.get(key)); } }
    pub async fn lock(&self, tx_id: TxId, key: Bytes, mode: LockMode, timeout: Duration) -> DbResult<()> {
        self.lock_cancellable(tx_id, key, mode, timeout, None).await
    }
    pub async fn lock_cancellable(&self, tx_id: TxId, key: Bytes, mode: LockMode, timeout: Duration, kill_requested: Option<&AtomicBool>) -> DbResult<()> { let (rx, prev_held) = {
            let mut sh = self.shards[s_idx(&key)].lock();
            if kill_requested.is_some_and(|k| k.load(Ordering::Acquire)) {
                return Err(DbError::TransactionNotFound(tx_id.to_string()));
            }
            let e = sh.entry(key.clone()).or_default();
            if try_grant(e, tx_id, mode) { return Ok(()); } let (prev_held, mut blockers) = (e.holders.get(&tx_id), HashSet::new());
            let upg = prev_held.is_some(); e.holders.blockers(tx_id, mode, &mut blockers);
            if !upg { for w in &e.waiters { if w.tx_id != tx_id && !LockMode::compat(w.mode, mode) { blockers.insert(w.tx_id); } } }
            let (tx, rx) = oneshot::channel(); let w = Waiter { tx_id, mode, prev_held, wake: tx };
            if upg { e.waiters.push_front(w); } else { e.waiters.push_back(w); }
            { let mut wg = self.wait_graphs[wg_idx(&key)].lock();
            wg.sync_key(&key, Some(e)); if let Some(cyc) = wg.find_cycle(tx_id, &blockers) {
            if upg { e.waiters.pop_front(); } else { e.waiters.pop_back(); }
            wg.sync_key(&key, Some(e)); wg.record_deadlock(tx_id, &key, &blockers, cyc); return Err(DbError::Deadlock); } }
            self.active_waiters.fetch_add(1, Ordering::AcqRel); (rx, prev_held) };
        let mut g = CancelGuard { mgr: self, tx_id, key, prev_held, armed: true };
        match tokio::time::timeout(timeout, rx).await { Ok(Ok(Ok(()))) => { g.armed = false; Ok(()) } Ok(Ok(Err(e))) => Err(e), _ => Err(DbError::LockWaitTimeout) }
        } pub fn release_all(&self, tx_id: TxId, keys: &[Bytes]) { for key in keys { let mut sh = self.shards[s_idx(key)].lock();
            let mut had = false;
            if let Some(e) = sh.get_mut(key) { had = !e.waiters.is_empty(); e.holders.remove(&tx_id); drop_waiters(e, tx_id, &self.active_waiters); }
            self.wake_in_shard(&mut sh, key, had); } } pub fn abort_waiters(&self, tx_id: TxId) { for sm in &self.shards {
            let mut sh = sm.lock();
            let keys: Vec<Bytes> = sh.iter().filter(|(_, e)| e.waiters.iter().any(|w| w.tx_id == tx_id)).map(|(k, _)| k.clone()).collect();
            for k in keys { if let Some(e) = sh.get_mut(&k) { let mut i = 0; while i < e.waiters.len() { if e.waiters[i].tx_id == tx_id {
            let w = e.waiters.remove(i).unwrap(); self.active_waiters.fetch_sub(1, Ordering::AcqRel);
            let _ = w.wake.send(Err(DbError::TransactionNotFound(format!("transaction {tx_id} killed by admin")))); } else { i += 1; } } }
            self.wake_in_shard(&mut sh, &k, true); } } }
    pub fn held_entry_count(&self) -> usize { self.shards.iter().map(|s| s.lock().len()).sum() }
    pub fn deadlocks_total(&self) -> u64 { self.wait_graphs.iter().map(|w| w.lock().deadlocks_total).sum() }
    pub fn recent_deadlocks(&self) -> Vec<DeadlockRecord> {
        let mut all: Vec<_> = self.wait_graphs.iter().flat_map(|w| w.lock().deadlocks.iter().cloned().collect::<Vec<_>>()).collect();
        all.sort_by_key(|r| r.timestamp_unix_ms); if all.len() > MAX_DL_HIST { all.drain(..all.len() - MAX_DL_HIST); } all }
    pub fn snapshot_diagnostics(&self) -> LockDiagnosticsSnapshot { let (mut tw, mut entries) = (0, Vec::new()); for sm in &self.shards {
            for (k, e) in sm.lock().iter() { tw += e.waiters.len();
            entries.push(LockEntryDiagnostic { key_hex: hex::encode(k), holders: e.holders.to_info(), waiters: e.waiters.iter().map(|w| LockHolderInfo { tx_id: w.tx_id, mode: w.mode }).collect() });
            } } LockDiagnosticsSnapshot { held_keys: entries.len(), total_waiters: tw, deadlocks_total: self.deadlocks_total(), entries } }
    }
impl Default for LockManager { fn default() -> Self { Self::new() } }
