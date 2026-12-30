use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use serde::Serialize;
use simpledb_common::{DbError, DbResult, TxId, fnv1a_64, now_unix_ms};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, oneshot, watch};
const MAX_DL_HIST: usize = 64;
const SHARDS: usize = 64;
const MAX_FENCED_TXS: usize = 16_384;
const FENCED_TX_TTL: Duration = Duration::from_secs(3600);
const MAX_LOCK_DEADLINE: Duration = Duration::from_secs(300);

#[inline]
fn safe_deadline(now: Instant, timeout: Duration) -> Instant {
    now.checked_add(timeout)
        .unwrap_or_else(|| now.checked_add(MAX_LOCK_DEADLINE).unwrap_or(now))
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum LockMode { Shared, Exclusive }

/// Cluster-wide row lock coordinator hook for Multi-Raft distributed locking
/// (`SELECT ... FOR UPDATE / FOR SHARE / SKIP LOCKED / NOWAIT`).
pub trait DistributedLockClient: Send + Sync {
    fn acquire<'a>(
        &'a self,
        tx_id: TxId,
        key: Bytes,
        mode: LockMode,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>>;
    fn try_acquire<'a>(
        &'a self,
        tx_id: TxId,
        key: Bytes,
        mode: LockMode,
    ) -> Pin<Box<dyn Future<Output = DbResult<bool>> + Send + 'a>>;
    fn release<'a>(
        &'a self,
        tx_id: TxId,
        keys: Vec<Bytes>,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>>;
    /// Release ALL remote locks held by `tx_id` across every group (full transaction termination).
    fn release_tx<'a>(
        &'a self,
        tx_id: TxId,
        keys: Vec<Bytes>,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
        self.release(tx_id, keys)
    }
    fn downgrade<'a>(
        &'a self,
        _tx_id: TxId,
        _key: Bytes,
        _to_mode: LockMode,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
    /// True if `tx_id`'s distributed lock lease was lost/fenced on a Data-group leader.
    fn is_tx_fenced(&self, _tx_id: TxId) -> bool {
        false
    }
    /// True when the remote client itself installs a `lock_seq`-fenced cancellation Drop guard
    /// inside `acquire`/`try_acquire` so `LockManager` should not issue a duplicate unfenced release.
    fn handles_cancel_release(&self) -> bool {
        false
    }
}

/// Bridges `StorageEngine`'s distributed row lock hooks into `LockManager`.
pub struct StorageEngineLockClient {
    engine: Arc<dyn simpledb_storage::StorageEngine>,
}
impl StorageEngineLockClient {
    pub fn new(engine: Arc<dyn simpledb_storage::StorageEngine>) -> Self {
        Self { engine }
    }
}
impl DistributedLockClient for StorageEngineLockClient {
    fn acquire<'a>(
        &'a self,
        tx_id: TxId,
        key: Bytes,
        mode: LockMode,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
        let exclusive = mode == LockMode::Exclusive;
        Box::pin(async move {
            self.engine
                .acquire_distributed_row_lock(tx_id, key, exclusive, timeout)
                .await
        })
    }
    fn try_acquire<'a>(
        &'a self,
        tx_id: TxId,
        key: Bytes,
        mode: LockMode,
    ) -> Pin<Box<dyn Future<Output = DbResult<bool>> + Send + 'a>> {
        let exclusive = mode == LockMode::Exclusive;
        Box::pin(async move {
            self.engine
                .try_acquire_distributed_row_lock(tx_id, key, exclusive)
                .await
        })
    }
    fn release<'a>(
        &'a self,
        tx_id: TxId,
        keys: Vec<Bytes>,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
        Box::pin(async move { self.engine.release_distributed_row_locks(tx_id, keys).await })
    }
    fn release_tx<'a>(
        &'a self,
        tx_id: TxId,
        _keys: Vec<Bytes>,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
        // Empty `keys` signals full-transaction `release_tx_all_groups(tx_id)` to `Store`.
        Box::pin(async move { self.engine.release_distributed_row_locks(tx_id, Vec::new()).await })
    }
    fn downgrade<'a>(
        &'a self,
        tx_id: TxId,
        key: Bytes,
        to_mode: LockMode,
    ) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
        let exclusive = to_mode == LockMode::Exclusive;
        Box::pin(async move {
            self.engine
                .downgrade_distributed_row_lock(tx_id, key, exclusive)
                .await
        })
    }
    fn handles_cancel_release(&self) -> bool {
        true
    }
}
#[inline]
fn compat(a: LockMode, b: LockMode) -> bool { matches!((a, b), (LockMode::Shared, LockMode::Shared)) }
#[inline]
fn s_idx(k: &[u8]) -> usize { (fnv1a_64(k) as usize) & (SHARDS - 1) }
macro_rules! lm_dto {
    ($($n:ident { $($f:ident: $t:ty),* };)*) => {
        $(#[derive(Debug, Clone, Serialize)] pub struct $n { $(pub $f: $t,)* })*
    };
}
lm_dto! {
    DeadlockRecord { timestamp_unix_ms: u64, victim_tx_id: TxId, key_hex: String, blockers: Vec<TxId>, cycle: Vec<TxId> };
    LockHolderInfo { tx_id: TxId, mode: LockMode };
    LockEntryDiagnostic { key_hex: String, holders: Vec<LockHolderInfo>, waiters: Vec<LockHolderInfo> };
    LockDiagnosticsSnapshot { held_keys: usize, total_waiters: usize, deadlocks_total: u64, entries: Vec<LockEntryDiagnostic> };
}
macro_rules! lm_fns {
    ($s:ident;) => {}; ($s:ident; mut $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::possible_missing_else)] $v fn $n(&mut $s $(, $a: $t)*) $(-> $r)? { $b }
        lm_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        $v fn $n(&$s $(, $a: $t)*) $(-> $r)? { $b }
        lm_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v async fn $n(&$s $(, $a: $t)*) -> $r { $b }
        lm_fns!($s; $($rest)*);
    };
}

struct Waiter { tx_id: TxId, mode: LockMode, prev_held: Option<LockMode>, wake: oneshot::Sender<DbResult<()>> }
#[derive(Default)]
struct LockEntry { holders: Vec<(TxId, LockMode)>, waiters: VecDeque<Waiter> }
impl LockEntry {
    lm_fns! { self;
        fn holder_mode(id: TxId) -> Option<LockMode> => self.holders.iter().find_map(|&(t, m)| (t == id).then_some(m));
        mut fn set_holder(id: TxId, mode: LockMode) => if let Some((_, m)) = self.holders.iter_mut().find(|(t, _)| *t == id) { *m = mode; } else { self.holders.push((id, mode)); };
        mut fn restore_holder(id: TxId, prev: Option<LockMode>) => match prev { Some(m) => self.set_holder(id, m), None => self.holders.retain(|(t, _)| *t != id) };
        fn hblockers(id: TxId, mode: LockMode, out: &mut Vec<TxId>) => out.extend(self.holders.iter().filter(|&&(h, m)| h != id && !compat(m, mode)).map(|&(h, _)| h));
        mut fn try_grant(id: TxId, mode: LockMode) -> bool => { if let Some(h) = self.holder_mode(id) { if h == LockMode::Exclusive || h == mode { return true; } if mode == LockMode::Exclusive && self.holders.len() == 1 { self.set_holder(id, LockMode::Exclusive); return true; } return false; } let ok = !self.waiters.front().is_some_and(|f| !compat(f.mode, mode)) && self.holders.iter().all(|&(_, m)| compat(m, mode)); if ok { self.holders.push((id, mode)); } ok };
    }
    // O(W) chained direct-blocker edges preserving exact reachability of O(W^2) wait-for graph.
    fn chain_edges(&self, extra: Option<(TxId, LockMode)>) -> (Vec<(TxId, TxId)>, Vec<TxId>) {
        let (mut edges, mut lx, mut sr, mut buf) = (Vec::with_capacity(self.waiters.len()), None::<TxId>, Vec::new(), Vec::new());
        let step = |id, mode, lx: &mut Option<TxId>, sr: &mut Vec<TxId>, buf: &mut Vec<TxId>| {
            buf.clear(); if mode == LockMode::Shared { buf.extend(lx.filter(|&x| x != id)); sr.push(id); } else {
                if !sr.is_empty() { buf.extend(sr.iter().copied().filter(|&s| s != id)); } else { buf.extend(lx.filter(|&x| x != id)); }
                sr.clear(); *lx = Some(id);
            }
            if buf.is_empty() { self.hblockers(id, mode, buf); }
        }; for w in &self.waiters { step(w.tx_id, w.mode, &mut lx, &mut sr, &mut buf); edges.extend(buf.iter().map(|&b| (w.tx_id, b))); }
        if let Some((id, mode)) = extra { step(id, mode, &mut lx, &mut sr, &mut buf); return (edges, buf); }
        (edges, Vec::new())
    }
}
#[derive(Default)]
struct WaitGraph {
    edges: HashMap<Bytes, Vec<(TxId, TxId)>>,
    /// Reference-counted incremental adjacency map (`u -> { v: edge_count }`),
    /// avoiding O(E) full-graph rebuild on every contended lock wait.
    adj: HashMap<TxId, HashMap<TxId, u32>>, deadlocks: VecDeque<DeadlockRecord>, deadlocks_total: u64,
}
impl WaitGraph {
    fn dec_edges(&mut self, removed: &[(TxId, TxId)]) {
        for &(u, v) in removed {
            if let Some(nbrs) = self.adj.get_mut(&u) {
                if let Some(cnt) = nbrs.get_mut(&v) { if *cnt <= 1 { nbrs.remove(&v); } else { *cnt -= 1; } }
                if nbrs.is_empty() { self.adj.remove(&u); }
            }
        }
    }
    fn inc_edges(&mut self, added: &[(TxId, TxId)]) { for &(u, v) in added { *self.adj.entry(u).or_default().entry(v).or_insert(0) += 1; } }
    fn set_edges(&mut self, key: &Bytes, es: Vec<(TxId, TxId)>) {
        if let Some(old) = self.edges.remove(key) { self.dec_edges(&old); }
        if !es.is_empty() { self.inc_edges(&es); self.edges.insert(key.clone(), es); }
    }
    fn sync_key(&mut self, key: &Bytes, entry: Option<&LockEntry>) {
        let es = entry.filter(|e| !e.waiters.is_empty()).map(|e| e.chain_edges(None).0).unwrap_or_default(); self.set_edges(key, es);
    }
    fn find_cycle(&self, waiter: TxId, targets: &[TxId]) -> Option<Vec<TxId>> {
        if self.adj.is_empty() { return None; }
        let (mut parent, mut stack, mut vis) = (HashMap::new(), targets.to_vec(), HashSet::new());
        targets.iter().for_each(|&t| { parent.insert(t, waiter); }); while let Some(cur) = stack.pop() {
            if cur == waiter {
                let (mut cyc, mut n) = (vec![waiter], cur); while let Some(&p) = parent.get(&n) { cyc.push(p); if p == waiter { break; } n = p; }
                cyc.reverse(); return Some(cyc);
            }
            if vis.insert(cur) && let Some(nx) = self.adj.get(&cur)
            { for &nxt in nx.keys() { parent.entry(nxt).or_insert(cur); stack.push(nxt); } }
        }
        None
    }
}

struct CancelGuard<'a> { mgr: &'a LockManager, tx_id: TxId, key: Bytes, prev_held: Option<LockMode>, armed: bool }
impl Drop for CancelGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.mgr.with_entry(&self.key, true, |e| {
                self.mgr.remove_waiter(e, self.tx_id, false); if e.holder_mode(self.tx_id).is_some() { e.restore_holder(self.tx_id, self.prev_held); }
            });
        }
    }
}

struct RemoteInFlightCancelGuard<'a> {
    mgr: &'a LockManager,
    tx_id: TxId,
    key: Bytes,
    prev_held: Option<LockMode>,
    armed: bool,
}
impl Drop for RemoteInFlightCancelGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            match self.prev_held {
                None => self.mgr.dispatch_remote_release(self.tx_id, vec![self.key.clone()]),
                Some(LockMode::Shared) => {
                    self.mgr.dispatch_remote_downgrade(self.tx_id, self.key.clone(), LockMode::Shared);
                }
                Some(LockMode::Exclusive) => {}
            }
        }
    }
}

struct RemoteWaiterReg<'a> {
    map: &'a DashMap<TxId, Arc<Notify>>,
    tx_id: TxId,
    notify: Arc<Notify>,
}
impl Drop for RemoteWaiterReg<'_> {
    fn drop(&mut self) {
        self.map
            .remove_if(&self.tx_id, |_, v| Arc::ptr_eq(v, &self.notify));
    }
}

struct RemoteReleaseAsyncGuard<'a> {
    mgr: &'a LockManager,
    tx_id: TxId,
    keys: Vec<Bytes>,
    full_tx: bool,
    armed: bool,
}
impl Drop for RemoteReleaseAsyncGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let ks = std::mem::take(&mut self.keys);
            if self.full_tx {
                self.mgr.dispatch_remote_release_tx(self.tx_id, ks);
            } else if !ks.is_empty() {
                self.mgr.dispatch_remote_release(self.tx_id, ks);
            }
        }
    }
}

type PendingRemoteOpMap = DashMap<(TxId, Bytes), (u64, watch::Receiver<bool>)>;

struct PendingOpCleanup {
    map: Arc<PendingRemoteOpMap>,
    tx_id: TxId,
    keys: Vec<Bytes>,
    op_id: u64,
    done_tx: watch::Sender<bool>,
}
impl Drop for PendingOpCleanup {
    fn drop(&mut self) {
        let _ = self.done_tx.send(true);
        for k in &self.keys {
            self.map
                .remove_if(&(self.tx_id, k.clone()), |_, (id, _)| *id == self.op_id);
        }
    }
}

pub struct LockManager {
    shards: [Mutex<HashMap<Bytes, LockEntry>>; SHARDS],
    wait_graph: Mutex<WaitGraph>,
    waiter_key: DashMap<TxId, Bytes>,
    remote: Option<Arc<dyn DistributedLockClient>>,
    runtime_handle: Option<tokio::runtime::Handle>,
    fenced_txs: DashMap<TxId, Instant>,
    remote_waiter_notify: DashMap<TxId, Arc<Notify>>,
    pending_remote_ops: Arc<PendingRemoteOpMap>,
    pending_op_seq: AtomicU64,
}
impl LockManager {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            wait_graph: Mutex::default(),
            waiter_key: DashMap::new(),
            remote: None,
            runtime_handle: None,
            fenced_txs: DashMap::new(),
            remote_waiter_notify: DashMap::new(),
            pending_remote_ops: Arc::new(DashMap::new()),
            pending_op_seq: AtomicU64::new(0),
        }
    }
    pub fn with_distributed(remote: Arc<dyn DistributedLockClient>) -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            wait_graph: Mutex::default(),
            waiter_key: DashMap::new(),
            remote: Some(remote),
            runtime_handle: tokio::runtime::Handle::try_current().ok(),
            fenced_txs: DashMap::new(),
            remote_waiter_notify: DashMap::new(),
            pending_remote_ops: Arc::new(DashMap::new()),
            pending_op_seq: AtomicU64::new(0),
        }
    }
    #[inline]
    pub fn has_distributed(&self) -> bool {
        self.remote.is_some()
    }
    /// Mark `tx_id` as fenced after distributed lock lease loss and wake any active waiters.
    pub fn mark_tx_fenced(&self, tx_id: TxId) {
        let now = Instant::now();
        if self.fenced_txs.len() >= MAX_FENCED_TXS {
            self.fenced_txs
                .retain(|_, ts| now.saturating_duration_since(*ts) < FENCED_TX_TTL);
            if self.fenced_txs.len() >= MAX_FENCED_TXS {
                let victims: Vec<TxId> = self
                    .fenced_txs
                    .iter()
                    .take(MAX_FENCED_TXS / 4)
                    .map(|e| *e.key())
                    .collect();
                for v in victims {
                    self.fenced_txs.remove(&v);
                }
            }
        }
        self.fenced_txs.insert(tx_id, now);
        self.abort_waiters(tx_id);
    }
    #[inline]
    pub fn is_tx_fenced(&self, tx_id: TxId) -> bool {
        (!self.fenced_txs.is_empty() && self.fenced_txs.contains_key(&tx_id))
            || self.remote.as_ref().is_some_and(|r| r.is_tx_fenced(tx_id))
    }
    fn register_pending_ops(
        &self,
        tx_id: TxId,
        keys: &[Bytes],
    ) -> (Vec<watch::Receiver<bool>>, PendingOpCleanup) {
        let op_id = self.pending_op_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let (done_tx, done_rx) = watch::channel(false);
        let mut prev_rxs = Vec::new();
        for k in keys {
            if let Some((_, prev_rx)) = self
                .pending_remote_ops
                .insert((tx_id, k.clone()), (op_id, done_rx.clone()))
            {
                prev_rxs.push(prev_rx);
            }
        }
        (
            prev_rxs,
            PendingOpCleanup {
                map: self.pending_remote_ops.clone(),
                tx_id,
                keys: keys.to_vec(),
                op_id,
                done_tx,
            },
        )
    }
    async fn wait_pending_remote_op(
        &self,
        tx_id: TxId,
        key: &Bytes,
        deadline: Option<Instant>,
    ) {
        if self.pending_remote_ops.is_empty() {
            return;
        }
        loop {
            let Some(mut rx) = self
                .pending_remote_ops
                .get(&(tx_id, key.clone()))
                .map(|e| e.value().1.clone())
            else {
                return;
            };
            if *rx.borrow() {
                return;
            }
            let wait = rx.wait_for(|done| *done);
            match deadline {
                Some(dl) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() || tokio::time::timeout(rem, wait).await.is_err() {
                        return;
                    }
                }
                None => {
                    let _ = wait.await;
                }
            }
        }
    }
    fn dispatch_remote_release(&self, tx_id: TxId, keys: Vec<Bytes>) {
        let Some(ref remote) = self.remote else {
            return;
        };
        if keys.is_empty() {
            return;
        }
        let (prev_rxs, cleanup) = self.register_pending_ops(tx_id, &keys);
        let remote = remote.clone();
        let fut = async move {
            let _cleanup = cleanup;
            for mut rx in prev_rxs {
                let _ = rx.wait_for(|done| *done).await;
            }
            if let Err(e) = remote.release(tx_id, keys).await {
                tracing::warn!(%tx_id, %e, "distributed lock async release failed");
            }
        };
        if let Some(handle) = tokio::runtime::Handle::try_current()
            .ok()
            .or_else(|| self.runtime_handle.clone())
        {
            handle.spawn(fut);
        } else {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt.block_on(fut),
                Err(e) => {
                    tracing::warn!(%tx_id, %e, "failed to create fallback Tokio runtime for distributed lock release");
                }
            }
        }
    }
    pub(crate) fn dispatch_remote_release_tx(&self, tx_id: TxId, keys: Vec<Bytes>) {
        let Some(ref remote) = self.remote else {
            return;
        };
        let (prev_rxs, cleanup) = self.register_pending_ops(tx_id, &keys);
        let remote = remote.clone();
        let fut = async move {
            let _cleanup = cleanup;
            for mut rx in prev_rxs {
                let _ = rx.wait_for(|done| *done).await;
            }
            if let Err(e) = remote.release_tx(tx_id, keys).await {
                tracing::warn!(%tx_id, %e, "distributed lock async release_tx failed");
            }
        };
        if let Some(handle) = tokio::runtime::Handle::try_current()
            .ok()
            .or_else(|| self.runtime_handle.clone())
        {
            handle.spawn(fut);
        } else {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt.block_on(fut),
                Err(e) => {
                    tracing::warn!(%tx_id, %e, "failed to create fallback Tokio runtime for distributed lock release_tx");
                }
            }
        }
    }
    fn dispatch_remote_downgrade(&self, tx_id: TxId, key: Bytes, to_mode: LockMode) {
        if to_mode != LockMode::Shared {
            return;
        }
        let Some(ref remote) = self.remote else {
            return;
        };
        let (prev_rxs, cleanup) = self.register_pending_ops(tx_id, std::slice::from_ref(&key));
        let remote = remote.clone();
        let fut = async move {
            let _cleanup = cleanup;
            for mut rx in prev_rxs {
                let _ = rx.wait_for(|done| *done).await;
            }
            if let Err(e) = remote.downgrade(tx_id, key, to_mode).await {
                tracing::warn!(%tx_id, %e, "distributed lock async downgrade failed");
            }
        };
        if let Some(handle) = tokio::runtime::Handle::try_current()
            .ok()
            .or_else(|| self.runtime_handle.clone())
        {
            handle.spawn(fut);
        } else {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt.block_on(fut),
                Err(e) => {
                    tracing::warn!(%tx_id, %e, "failed to create fallback Tokio runtime for distributed lock downgrade");
                }
            }
        }
    }
    fn release_local_all(&self, tx_id: TxId, keys: &[Bytes]) {
        if keys.len() <= 2 {
            keys.iter().for_each(|k| self.rel_key(&mut self.shards[s_idx(k)].lock(), tx_id, k));
            return;
        }
        let mut ks: Vec<_> = keys.iter().map(|k| (s_idx(k), k)).collect();
        ks.sort_unstable_by_key(|&(i, _)| i);
        for grp in ks.chunk_by(|a, b| a.0 == b.0) {
            let mut sh = self.shards[grp[0].0].lock();
            grp.iter().for_each(|&(_, k)| self.rel_key(&mut sh, tx_id, k));
        }
    }
    fn try_lock_local_returning_prev(&self, tx_id: TxId, key: Bytes, mode: LockMode) -> Option<Option<LockMode>> {
        let mut sh = self.shards[s_idx(&key)].lock();
        if let Some(e) = sh.get_mut(&key) {
            let prev = e.holder_mode(tx_id);
            e.try_grant(tx_id, mode).then_some(prev)
        } else {
            let mut e = LockEntry::default();
            let ok = e.try_grant(tx_id, mode);
            sh.insert(key, e);
            ok.then_some(None)
        }
    }
    lm_fns! { self;
        fn with_entry(key: &Bytes, sync: bool, f: impl FnOnce(&mut LockEntry)) => { let mut sh = self.shards[s_idx(key)].lock(); if let Some(e) = sh.get_mut(key) { f(e); } self.wake_in_shard(&mut sh, key, sync); };
        fn rel_key(sh: &mut HashMap<Bytes, LockEntry>, tx_id: TxId, key: &Bytes) => { let had = sh.get(key).is_some_and(|e| !e.waiters.is_empty()); if let Some(e) = sh.get_mut(key) { e.holders.retain(|(t, _)| *t != tx_id); self.remove_waiter(e, tx_id, false); } self.wake_in_shard(sh, key, had); };
        fn remove_waiter(e: &mut LockEntry, tx_id: TxId, killed: bool) => { let (mut rem, mut i) = (false, 0); while i < e.waiters.len() { if e.waiters[i].tx_id == tx_id { let w = e.waiters.remove(i).unwrap(); rem = true; if killed { let _ = w.wake.send(Err(DbError::TransactionNotFound(format!("transaction {tx_id} killed by admin")))); } } else { i += 1; } } if rem { self.waiter_key.remove(&tx_id); } };
        pub async fn lock(tx_id: TxId, key: Bytes, mode: LockMode, to: Duration) -> DbResult<()> => self.lock_cancellable(tx_id, key, mode, to, None).await;
        pub async fn lock_with_timeout_ms(tx_id: TxId, key: Bytes, mode: LockMode, timeout_ms: Option<u64>, default_timeout: Duration) -> DbResult<()> => {
            let to = timeout_ms.map(Duration::from_millis).unwrap_or(default_timeout);
            self.lock_cancellable(tx_id, key, mode, to, None).await
        };
        pub async fn lock_cancellable_with_timeout_ms(tx_id: TxId, key: Bytes, mode: LockMode, timeout_ms: Option<u64>, default_timeout: Duration, kill_requested: Option<&AtomicBool>) -> DbResult<()> => {
            let to = timeout_ms.map(Duration::from_millis).unwrap_or(default_timeout);
            self.lock_cancellable(tx_id, key, mode, to, kill_requested).await
        };
        pub fn try_lock(tx_id: TxId, key: Bytes, mode: LockMode) -> bool => {
            self.try_lock_local_returning_prev(tx_id, key, mode).is_some()
        };
        pub fn downgrade(tx_id: TxId, key: &Bytes, to_mode: LockMode) => {
            if to_mode != LockMode::Shared {
                tracing::warn!(%tx_id, ?to_mode, "rejecting illegal lock downgrade to non-Shared mode");
                return;
            }
            self.with_entry(key, false, |e| if e.holder_mode(tx_id).is_some() { e.set_holder(tx_id, LockMode::Shared); });
            self.dispatch_remote_downgrade(tx_id, key.clone(), LockMode::Shared);
        };
        pub async fn downgrade_async(tx_id: TxId, key: &Bytes, to_mode: LockMode) -> () => {
            if to_mode != LockMode::Shared {
                tracing::warn!(%tx_id, ?to_mode, "rejecting illegal lock downgrade to non-Shared mode");
                return;
            }
            self.with_entry(key, false, |e| if e.holder_mode(tx_id).is_some() { e.set_holder(tx_id, LockMode::Shared); });
            if let Some(ref remote) = self.remote {
                self.wait_pending_remote_op(tx_id, key, None).await;
                if let Err(e) = remote.downgrade(tx_id, key.clone(), LockMode::Shared).await {
                    tracing::warn!(%tx_id, %e, "distributed lock downgrade failed");
                }
            }
        };
        pub fn abort_waiters(tx_id: TxId) => {
            if let Some((_, k)) = self.waiter_key.remove(&tx_id) { self.with_entry(&k, true, |e| self.remove_waiter(e, tx_id, true)); }
            if let Some(n) = self.remote_waiter_notify.get(&tx_id).map(|e| e.value().clone()) {
                n.notify_waiters();
            }
        };
        pub fn held_entry_count() -> usize => self.shards.iter().map(|s| s.lock().len()).sum();
        pub fn deadlocks_total() -> u64 => self.wait_graph.lock().deadlocks_total;
        pub fn recent_deadlocks() -> Vec<DeadlockRecord> => self.wait_graph.lock().deadlocks.iter().cloned().collect();
        pub fn release_all(tx_id: TxId, keys: &[Bytes]) => {
            self.release_local_all(tx_id, keys);
            if !keys.is_empty() {
                self.dispatch_remote_release(tx_id, keys.to_vec());
            }
        };
        pub fn release_tx_all(tx_id: TxId, keys: &[Bytes]) => {
            self.release_local_all(tx_id, keys);
            if self.remote.is_some() {
                self.dispatch_remote_release_tx(tx_id, keys.to_vec());
            }
        };
        pub fn release_local_only(tx_id: TxId, keys: &[Bytes]) => self.release_local_all(tx_id, keys);
        pub async fn release_remote_only_async(tx_id: TxId, keys: &[Bytes]) -> () => {
            if let Some(ref remote) = self.remote && !keys.is_empty() {
                let mut guard = RemoteReleaseAsyncGuard {
                    mgr: self,
                    tx_id,
                    keys: keys.to_vec(),
                    full_tx: false,
                    armed: true,
                };
                for k in keys {
                    self.wait_pending_remote_op(tx_id, k, None).await;
                }
                if let Err(e) = remote.release(tx_id, keys.to_vec()).await {
                    tracing::warn!(%tx_id, %e, "distributed lock remote release failed");
                }
                guard.armed = false;
            }
        };
        pub async fn release_remote_tx_async(tx_id: TxId, keys: &[Bytes]) -> () => {
            if let Some(ref remote) = self.remote {
                let mut guard = RemoteReleaseAsyncGuard {
                    mgr: self,
                    tx_id,
                    keys: keys.to_vec(),
                    full_tx: true,
                    armed: true,
                };
                for k in keys {
                    self.wait_pending_remote_op(tx_id, k, None).await;
                }
                if let Err(e) = remote.release_tx(tx_id, keys.to_vec()).await {
                    tracing::warn!(%tx_id, %e, "distributed lock remote release_tx failed");
                }
                guard.armed = false;
            }
        };
        pub async fn release_all_async(tx_id: TxId, keys: &[Bytes]) -> () => {
            // CD-05: Release local locks immediately so dropping mid-remote-RPC never leaks local locks,
            // and guard remote release with an RAII fallback Drop guard.
            self.release_local_all(tx_id, keys);
            if let Some(ref remote) = self.remote && !keys.is_empty() {
                let mut guard = RemoteReleaseAsyncGuard {
                    mgr: self,
                    tx_id,
                    keys: keys.to_vec(),
                    full_tx: false,
                    armed: true,
                };
                for k in keys {
                    self.wait_pending_remote_op(tx_id, k, None).await;
                }
                if let Err(e) = remote.release(tx_id, keys.to_vec()).await {
                    tracing::warn!(%tx_id, %e, "distributed lock remote release failed");
                }
                guard.armed = false;
            }
        };
        pub async fn release_tx_all_async(tx_id: TxId, keys: &[Bytes]) -> () => {
            self.release_local_all(tx_id, keys);
            if let Some(ref remote) = self.remote {
                let mut guard = RemoteReleaseAsyncGuard {
                    mgr: self,
                    tx_id,
                    keys: keys.to_vec(),
                    full_tx: true,
                    armed: true,
                };
                for k in keys {
                    self.wait_pending_remote_op(tx_id, k, None).await;
                }
                if let Err(e) = remote.release_tx(tx_id, keys.to_vec()).await {
                    tracing::warn!(%tx_id, %e, "distributed lock remote release_tx failed");
                }
                guard.armed = false;
            }
        };
        pub fn snapshot_diagnostics() -> LockDiagnosticsSnapshot => { let (mut total_waiters, mut entries) = (0, Vec::new()); for sm in &self.shards { for (k, e) in sm.lock().iter() { total_waiters += e.waiters.len(); entries.push(LockEntryDiagnostic { key_hex: hex::encode(k), holders: e.holders.iter().map(|&(tx_id, mode)| LockHolderInfo { tx_id, mode }).collect(), waiters: e.waiters.iter().map(|w| LockHolderInfo { tx_id: w.tx_id, mode: w.mode }).collect() }); } } LockDiagnosticsSnapshot { held_keys: entries.len(), total_waiters, deadlocks_total: self.deadlocks_total(), entries } };
    }
    fn current_local_holder_mode(&self, tx_id: TxId, key: &Bytes) -> Option<LockMode> {
        self.shards[s_idx(key)]
            .lock()
            .get(key)
            .and_then(|e| e.holder_mode(tx_id))
    }
    /// Non-blocking lock probe honoring both local `LockManager` and any distributed leader lock coordinator.
    /// CD-08: When `self.remote.is_some()`, acquire remotely FIRST so the Data-group leader is the
    /// sole lock arbiter and local shard locks are never held across remote RPCs.
    pub async fn try_lock_async(&self, tx_id: TxId, key: Bytes, mode: LockMode) -> DbResult<bool> {
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        let Some(ref remote) = self.remote else {
            return Ok(self.try_lock_local_returning_prev(tx_id, key, mode).is_some());
        };
        self.wait_pending_remote_op(tx_id, &key, None).await;
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        let prev_held = self.current_local_holder_mode(tx_id, &key);
        if prev_held.is_some_and(|h| h == LockMode::Exclusive || h == mode) {
            return Ok(true);
        }
        let mut inflight_guard = (!remote.handles_cancel_release()).then(|| RemoteInFlightCancelGuard {
            mgr: self,
            tx_id,
            key: key.clone(),
            prev_held,
            armed: true,
        });
        let ok = remote.try_acquire(tx_id, key.clone(), mode).await?;
        if let Some(ref mut g) = inflight_guard {
            g.armed = false;
        }
        if !ok {
            return Ok(false);
        }
        if self.is_tx_fenced(tx_id) {
            let mut post_guard = RemoteInFlightCancelGuard {
                mgr: self,
                tx_id,
                key: key.clone(),
                prev_held,
                armed: true,
            };
            if prev_held.is_none() {
                let _ = remote.release(tx_id, vec![key]).await;
            } else if prev_held == Some(LockMode::Shared) {
                let _ = remote.downgrade(tx_id, key, LockMode::Shared).await;
            }
            post_guard.armed = false;
            return Err(DbError::WriterFenced);
        }
        if self.try_lock_local_returning_prev(tx_id, key.clone(), mode).is_none() {
            if prev_held.is_none() {
                let _ = remote.release(tx_id, vec![key]).await;
            } else if prev_held == Some(LockMode::Shared) {
                let _ = remote.downgrade(tx_id, key, LockMode::Shared).await;
            }
            return Ok(false);
        }
        Ok(true)
    }
    fn wake_in_shard(&self, sh: &mut HashMap<Bytes, LockEntry>, key: &Bytes, sync: bool) {
        let had = sync || sh.get(key).is_some_and(|e| !e.waiters.is_empty()); if let Some(e) = sh.get_mut(key) {
            while let Some(f) = e.waiters.front() {
                let ok = if e.holder_mode(f.tx_id).is_some() { e.holders.len() == 1 } else { e.holders.iter().all(|&(_, m)| compat(m, f.mode)) };
                if !ok { break; }
                let w = e.waiters.pop_front().unwrap(); self.waiter_key.remove(&w.tx_id); if w.wake.is_closed() { continue; }
                e.set_holder(w.tx_id, w.mode); if w.wake.send(Ok(())).is_err() { e.restore_holder(w.tx_id, w.prev_held); }
            }
            if e.waiters.is_empty() && e.holders.is_empty() { sh.remove(key); }
        }
        if had { self.wait_graph.lock().sync_key(key, sh.get(key)); }
    }
    async fn lock_local_cancellable(
        &self,
        tx_id: TxId,
        key: Bytes,
        mode: LockMode,
        timeout: Duration,
        kill_requested: Option<&AtomicBool>,
    ) -> DbResult<()> {
        let is_killed = || kill_requested.is_some_and(|k| k.load(Ordering::SeqCst));
        let (wait_rx, prev_held) = {
            let mut sh = self.shards[s_idx(&key)].lock();
            if self.is_tx_fenced(tx_id) {
                return Err(DbError::WriterFenced);
            }
            if is_killed() {
                return Err(DbError::TransactionNotFound(tx_id.to_string()));
            }
            let e = sh.entry(key.clone()).or_default();
            let prev_held = e.holder_mode(tx_id);
            if e.try_grant(tx_id, mode) {
                (None, prev_held)
            } else {
                let (mut pre, blockers) = if prev_held.is_some() {
                    let mut b = Vec::new();
                    e.hblockers(tx_id, mode, &mut b);
                    (Vec::new(), b)
                } else {
                    e.chain_edges(Some((tx_id, mode)))
                };
                let (tx, rx) = oneshot::channel();
                let w = Waiter { tx_id, mode, prev_held, wake: tx };
                {
                    let mut wg = self.wait_graph.lock();
                    if let Some(cycle) = wg.find_cycle(tx_id, &blockers) {
                        wg.deadlocks_total += 1;
                        if wg.deadlocks.len() >= MAX_DL_HIST {
                            wg.deadlocks.pop_front();
                        }
                        wg.deadlocks.push_back(DeadlockRecord {
                            timestamp_unix_ms: now_unix_ms(),
                            victim_tx_id: tx_id,
                            key_hex: hex::encode(&key),
                            blockers,
                            cycle,
                        });
                        return Err(DbError::Deadlock);
                    }
                    if prev_held.is_some() {
                        e.waiters.push_front(w);
                        wg.sync_key(&key, Some(&*e));
                    } else {
                        e.waiters.push_back(w);
                        pre.extend(blockers.into_iter().map(|b| (tx_id, b)));
                        wg.set_edges(&key, pre);
                    }
                }
                self.waiter_key.insert(tx_id, key.clone());
                // BUG-57: SeqCst fence + post-insert kill check prevents lost wakeup vs abort_waiters.
                std::sync::atomic::fence(Ordering::SeqCst);
                if self.is_tx_fenced(tx_id) {
                    self.remove_waiter(e, tx_id, false);
                    self.wake_in_shard(&mut sh, &key, true);
                    return Err(DbError::WriterFenced);
                }
                if is_killed() {
                    self.remove_waiter(e, tx_id, false);
                    self.wake_in_shard(&mut sh, &key, true);
                    return Err(DbError::TransactionNotFound(tx_id.to_string()));
                }
                (Some(rx), prev_held)
            }
        };
        if let Some(rx) = wait_rx {
            let mut g = CancelGuard { mgr: self, tx_id, key, prev_held, armed: true };
            match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(Ok(()))) => {
                    g.armed = false;
                }
                Ok(Ok(Err(e))) => return Err(e),
                _ => return Err(DbError::LockWaitTimeout),
            }
        }
        Ok(())
    }
    pub async fn lock_cancellable(
        &self, tx_id: TxId, key: Bytes, mode: LockMode, timeout: Duration, kill_requested: Option<&AtomicBool>,
    ) -> DbResult<()> {
        let deadline = safe_deadline(Instant::now(), timeout);
        let is_killed = || kill_requested.is_some_and(|k| k.load(Ordering::SeqCst));
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        if is_killed() {
            return Err(DbError::TransactionNotFound(tx_id.to_string()));
        }
        let Some(ref remote) = self.remote else {
            return self
                .lock_local_cancellable(tx_id, key, mode, timeout, kill_requested)
                .await;
        };
        // CD-06: Wait for any synchronously dispatched fire-and-forget release/downgrade for
        // `(tx_id, key)` to record its lower `lock_seq` before this acquire runs.
        self.wait_pending_remote_op(tx_id, &key, Some(deadline)).await;
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        if is_killed() {
            return Err(DbError::TransactionNotFound(tx_id.to_string()));
        }
        let prev_held = self.current_local_holder_mode(tx_id, &key);
        if prev_held.is_some_and(|h| h == LockMode::Exclusive || h == mode) {
            return Ok(());
        }
        // CD-08: Acquire remotely FIRST without holding any local shard lock across the wait,
        // treating the Data-group leader as sole lock arbiter and pairing remote acquisition with
        // a cancellation-safe Drop guard.
        let notify = Arc::new(Notify::new());
        let _reg = RemoteWaiterReg {
            map: &self.remote_waiter_notify,
            tx_id,
            notify: notify.clone(),
        };
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        if is_killed() {
            return Err(DbError::TransactionNotFound(tx_id.to_string()));
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        let mut inflight_guard = (!remote.handles_cancel_release()).then(|| RemoteInFlightCancelGuard {
            mgr: self,
            tx_id,
            key: key.clone(),
            prev_held,
            armed: true,
        });
        let acq_res = tokio::select! {
            biased;
            _ = &mut notified => {
                if self.is_tx_fenced(tx_id) {
                    Err(DbError::WriterFenced)
                } else {
                    Err(DbError::TransactionNotFound(tx_id.to_string()))
                }
            }
            res = remote.acquire(tx_id, key.clone(), mode, rem) => res,
        };
        match acq_res {
            Ok(()) => {
                if let Some(ref mut g) = inflight_guard {
                    g.armed = false;
                }
            }
            Err(e) => {
                if let Some(ref mut g) = inflight_guard {
                    // Remote acquire returned an explicit error without granting the lock;
                    // only leave armed on cancellation/drop or unknown kill interruption.
                    if !matches!(e, DbError::TransactionNotFound(_) | DbError::WriterFenced) {
                        g.armed = false;
                    }
                }
                return Err(e);
            }
        }
        // Remote lock is now granted; arm post-acquire guard in case local registration or
        // post-checks fail or get cancelled.
        let mut post_guard = RemoteInFlightCancelGuard {
            mgr: self,
            tx_id,
            key: key.clone(),
            prev_held,
            armed: true,
        };
        if self.is_tx_fenced(tx_id) {
            return Err(DbError::WriterFenced);
        }
        if is_killed() {
            return Err(DbError::TransactionNotFound(tx_id.to_string()));
        }
        let rem_local = deadline.saturating_duration_since(Instant::now());
        self.lock_local_cancellable(tx_id, key, mode, rem_local, kill_requested)
            .await?;
        post_guard.armed = false;
        Ok(())
    }
}
impl Default for LockManager { fn default() -> Self { Self::new() } }
