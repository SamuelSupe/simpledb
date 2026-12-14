use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use serde::Serialize;
use simpledb_common::{DbError, DbResult, TxId, fnv1a_64, now_unix_ms};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;

const MAX_DL_HIST: usize = 64;
const SHARDS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum LockMode {
    Shared,
    Exclusive,
}
impl LockMode {
    #[inline]
    fn compat(a: Self, b: Self) -> bool {
        matches!((a, b), (Self::Shared, Self::Shared))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DeadlockRecord {
    pub timestamp_unix_ms: u64,
    pub victim_tx_id: TxId,
    pub key_hex: String,
    pub blockers: Vec<TxId>,
    pub cycle: Vec<TxId>,
}
#[derive(Debug, Clone, Serialize)]
pub struct LockHolderInfo {
    pub tx_id: TxId,
    pub mode: LockMode,
}
#[derive(Debug, Clone, Serialize)]
pub struct LockEntryDiagnostic {
    pub key_hex: String,
    pub holders: Vec<LockHolderInfo>,
    pub waiters: Vec<LockHolderInfo>,
}
#[derive(Debug, Clone, Serialize)]
pub struct LockDiagnosticsSnapshot {
    pub held_keys: usize,
    pub total_waiters: usize,
    pub deadlocks_total: u64,
    pub entries: Vec<LockEntryDiagnostic>,
}

struct Waiter {
    tx_id: TxId,
    mode: LockMode,
    prev_held: Option<LockMode>,
    wake: oneshot::Sender<DbResult<()>>,
}

#[derive(Default)]
enum Holders {
    #[default]
    Empty,
    One(TxId, LockMode),
    Many(HashMap<TxId, LockMode>),
}
impl Holders {
    #[inline]
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(..) => 1,
            Self::Many(m) => m.len(),
        }
    }
    #[inline]
    fn get(&self, id: &TxId) -> Option<LockMode> {
        match self {
            Self::Empty => None,
            Self::One(t, m) => (t == id).then_some(*m),
            Self::Many(m) => m.get(id).copied(),
        }
    }
    fn for_each(&self, mut f: impl FnMut(TxId, LockMode)) {
        match self {
            Self::Empty => {}
            Self::One(t, m) => f(*t, *m),
            Self::Many(m) => m.iter().for_each(|(&t, &md)| f(t, md)),
        }
    }
    fn insert(&mut self, id: TxId, mode: LockMode) {
        match self {
            Self::Empty => *self = Self::One(id, mode),
            Self::One(t, m) if *t == id => *m = mode,
            Self::One(t, m) => *self = Self::Many(HashMap::from([(*t, *m), (id, mode)])),
            Self::Many(m) => {
                m.insert(id, mode);
            }
        }
    }
    fn remove(&mut self, id: &TxId) {
        match self {
            Self::One(t, _) if t == id => *self = Self::Empty,
            Self::Many(m) => {
                m.remove(id);
                if m.len() == 1 {
                    let (&t, &md) = m.iter().next().unwrap();
                    *self = Self::One(t, md);
                } else if m.is_empty() {
                    *self = Self::Empty;
                }
            }
            _ => {}
        }
    }
    fn restore(&mut self, id: TxId, prev: Option<LockMode>) {
        match prev {
            Some(m) => self.insert(id, m),
            None => self.remove(&id),
        }
    }
    #[inline]
    fn all_compat(&self, mode: LockMode) -> bool {
        let mut ok = true;
        self.for_each(|_, hm| ok &= LockMode::compat(hm, mode));
        ok
    }
    fn blockers(&self, tx_id: TxId, mode: LockMode, out: &mut Vec<TxId>) {
        self.for_each(|h, hm| {
            if h != tx_id && !LockMode::compat(hm, mode) {
                out.push(h);
            }
        });
    }
    fn to_info(&self) -> Vec<LockHolderInfo> {
        let mut out = Vec::with_capacity(self.len());
        self.for_each(|tx_id, mode| out.push(LockHolderInfo { tx_id, mode }));
        out
    }
}

#[derive(Default)]
struct LockEntry {
    holders: Holders,
    waiters: VecDeque<Waiter>,
}

#[derive(Default)]
struct WaitGraphState {
    key_edges: HashMap<Bytes, VecDeque<(TxId, TxId)>>,
    adj: HashMap<TxId, HashMap<TxId, u32>>,
    deadlocks: VecDeque<DeadlockRecord>,
    deadlocks_total: u64,
}
impl WaitGraphState {
    #[inline]
    fn add_adj(adj: &mut HashMap<TxId, HashMap<TxId, u32>>, u: TxId, v: TxId) {
        *adj.entry(u).or_default().entry(v).or_insert(0) += 1;
    }
    #[inline]
    fn sub_adj(adj: &mut HashMap<TxId, HashMap<TxId, u32>>, u: TxId, v: TxId) {
        if let Some(m) = adj.get_mut(&u) {
            if let Some(c) = m.get_mut(&v) {
                if *c <= 1 {
                    m.remove(&v);
                } else {
                    *c -= 1;
                }
            }
            if m.is_empty() {
                adj.remove(&u);
            }
        }
    }
    fn push_back_edges(&mut self, key: &Bytes, tx_id: TxId, blockers: &[TxId]) {
        if blockers.is_empty() {
            return;
        }
        let ke = self.key_edges.entry(key.clone()).or_default();
        for &b in blockers {
            ke.push_back((tx_id, b));
            Self::add_adj(&mut self.adj, tx_id, b);
        }
    }
    fn pop_front_for(&mut self, key: &Bytes, tx_id: TxId) {
        let mut empty = false;
        if let Some(ke) = self.key_edges.get_mut(key) {
            while ke.front().is_some_and(|&(u, _)| u == tx_id) {
                let (u, v) = ke.pop_front().unwrap();
                Self::sub_adj(&mut self.adj, u, v);
            }
            empty = ke.is_empty();
        }
        if empty {
            self.key_edges.remove(key);
        }
    }
    // O(W) chained direct-blocker rebuild: mathematically preserves exact reachability of the O(W^2) full wait-for graph.
    fn sync_key(&mut self, key: &Bytes, entry: Option<&LockEntry>) {
        if let Some(old) = self.key_edges.remove(key) {
            for (u, v) in old {
                Self::sub_adj(&mut self.adj, u, v);
            }
        }
        let Some(e) = entry.filter(|e| !e.waiters.is_empty()) else {
            return;
        };
        let (mut edges, mut last_x, mut s_run, mut hbuf) = (
            VecDeque::with_capacity(e.waiters.len()),
            None::<TxId>,
            Vec::<TxId>::new(),
            Vec::new(),
        );
        for w in &e.waiters {
            hbuf.clear();
            if w.mode == LockMode::Shared {
                if let Some(x) = last_x.filter(|&x| x != w.tx_id) {
                    hbuf.push(x);
                } else {
                    e.holders.blockers(w.tx_id, LockMode::Shared, &mut hbuf);
                }
                s_run.push(w.tx_id);
            } else {
                if !s_run.is_empty() {
                    hbuf.extend(s_run.iter().copied().filter(|&s| s != w.tx_id));
                } else if let Some(x) = last_x.filter(|&x| x != w.tx_id) {
                    hbuf.push(x);
                }
                if hbuf.is_empty() {
                    e.holders.blockers(w.tx_id, LockMode::Exclusive, &mut hbuf);
                }
                s_run.clear();
                last_x = Some(w.tx_id);
            }
            for &b in &hbuf {
                edges.push_back((w.tx_id, b));
                Self::add_adj(&mut self.adj, w.tx_id, b);
            }
        }
        if !edges.is_empty() {
            self.key_edges.insert(key.clone(), edges);
        }
    }
    fn find_cycle(&self, waiter: TxId, targets: &[TxId]) -> Option<Vec<TxId>> {
        let (mut parent, mut stack, mut vis) = (
            HashMap::new(),
            Vec::with_capacity(targets.len()),
            HashSet::new(),
        );
        for &t in targets {
            parent.insert(t, waiter);
            stack.push(t);
        }
        while let Some(cur) = stack.pop() {
            if cur == waiter {
                let (mut cyc, mut n) = (vec![waiter], cur);
                while let Some(&p) = parent.get(&n) {
                    cyc.push(p);
                    if p == waiter {
                        break;
                    }
                    n = p;
                }
                cyc.reverse();
                return Some(cyc);
            }
            if vis.insert(cur)
                && let Some(nx) = self.adj.get(&cur)
            {
                for &nxt in nx.keys() {
                    parent.entry(nxt).or_insert(cur);
                    stack.push(nxt);
                }
            }
        }
        None
    }
    fn record_deadlock(
        &mut self,
        victim_tx_id: TxId,
        key: &[u8],
        blockers: &[TxId],
        cycle: Vec<TxId>,
    ) {
        self.deadlocks_total += 1;
        if self.deadlocks.len() >= MAX_DL_HIST {
            self.deadlocks.pop_front();
        }
        self.deadlocks.push_back(DeadlockRecord {
            timestamp_unix_ms: now_unix_ms(),
            victim_tx_id,
            key_hex: hex::encode(key),
            blockers: blockers.to_vec(),
            cycle,
        });
    }
}

#[inline]
fn s_idx(k: &[u8]) -> usize {
    (fnv1a_64(k) as usize) & (SHARDS - 1)
}

fn direct_back_blockers(e: &LockEntry, tx_id: TxId, mode: LockMode) -> Vec<TxId> {
    let mut out = Vec::new();
    if mode == LockMode::Shared {
        if let Some(x) = e
            .waiters
            .iter()
            .rev()
            .find(|w| w.mode == LockMode::Exclusive && w.tx_id != tx_id)
        {
            out.push(x.tx_id);
        } else {
            e.holders.blockers(tx_id, LockMode::Shared, &mut out);
        }
    } else {
        for w in e.waiters.iter().rev() {
            if w.mode == LockMode::Shared {
                if w.tx_id != tx_id {
                    out.push(w.tx_id);
                }
            } else {
                if out.is_empty() && w.tx_id != tx_id {
                    out.push(w.tx_id);
                }
                break;
            }
        }
        if out.is_empty() {
            e.holders.blockers(tx_id, LockMode::Exclusive, &mut out);
        }
    }
    out
}

fn try_grant(e: &mut LockEntry, tx_id: TxId, mode: LockMode) -> bool {
    if let Some(h) = e.holders.get(&tx_id) {
        if h == LockMode::Exclusive || h == mode {
            return true;
        }
        if mode == LockMode::Exclusive && e.holders.len() == 1 {
            e.holders.insert(tx_id, LockMode::Exclusive);
            return true;
        }
        return false;
    }
    !e.waiters
        .front()
        .is_some_and(|f| !LockMode::compat(f.mode, mode))
        && e.holders.all_compat(mode)
        && {
            e.holders.insert(tx_id, mode);
            true
        }
}

struct CancelGuard<'a> {
    mgr: &'a LockManager,
    tx_id: TxId,
    key: Bytes,
    prev_held: Option<LockMode>,
    armed: bool,
}
impl Drop for CancelGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut sh = self.mgr.shards[s_idx(&self.key)].lock();
        if let Some(e) = sh.get_mut(&self.key) {
            self.mgr.remove_waiter_in_entry(e, self.tx_id, false);
            if e.holders.get(&self.tx_id).is_some() {
                e.holders.restore(self.tx_id, self.prev_held);
            }
        }
        self.mgr.wake_in_shard(&mut sh, &self.key, true);
    }
}

pub struct LockManager {
    shards: [Mutex<HashMap<Bytes, LockEntry>>; SHARDS],
    wait_graph: Mutex<WaitGraphState>,
    waiter_key: DashMap<TxId, Bytes>,
    active_waiters: AtomicUsize,
}
impl LockManager {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            wait_graph: Mutex::new(WaitGraphState::default()),
            waiter_key: DashMap::new(),
            active_waiters: AtomicUsize::new(0),
        }
    }
    fn remove_waiter_in_entry(&self, e: &mut LockEntry, tx_id: TxId, notify_killed: bool) -> bool {
        let mut removed = 0usize;
        let mut i = 0;
        while i < e.waiters.len() {
            if e.waiters[i].tx_id == tx_id {
                let w = e.waiters.remove(i).unwrap();
                removed += 1;
                if notify_killed {
                    let _ = w.wake.send(Err(DbError::TransactionNotFound(format!(
                        "transaction {tx_id} killed by admin"
                    ))));
                }
            } else {
                i += 1;
            }
        }
        if removed > 0 {
            self.active_waiters.fetch_sub(removed, Ordering::AcqRel);
            self.waiter_key.remove(&tx_id);
        }
        removed > 0
    }
    fn wake_in_shard(&self, sh: &mut HashMap<Bytes, LockEntry>, key: &Bytes, force_sync: bool) {
        let had = sh.get(key).is_some_and(|e| !e.waiters.is_empty());
        let (mut fast_pop, mut need_full) = (None, force_sync);
        if let Some(e) = sh.get_mut(key) {
            let mut woke = 0usize;
            while let Some(f) = e.waiters.front() {
                let ok = if e.holders.get(&f.tx_id).is_some() {
                    e.holders.len() == 1
                } else {
                    e.holders.all_compat(f.mode)
                };
                if !ok {
                    break;
                }
                let w = e.waiters.pop_front().unwrap();
                self.active_waiters.fetch_sub(1, Ordering::AcqRel);
                self.waiter_key.remove(&w.tx_id);
                if w.wake.is_closed() {
                    need_full = true;
                    continue;
                }
                let was_empty = e.holders.is_empty();
                e.holders.insert(w.tx_id, w.mode);
                if w.wake.send(Ok(())).is_err() {
                    e.holders.restore(w.tx_id, w.prev_held);
                    need_full = true;
                } else {
                    woke += 1;
                    if woke == 1 && was_empty && w.mode == LockMode::Exclusive {
                        fast_pop = Some(w.tx_id);
                    } else {
                        need_full = true;
                    }
                }
            }
            if e.holders.is_empty() && e.waiters.is_empty() {
                sh.remove(key);
                need_full = true;
            } else if e.waiters.is_empty() {
                need_full = true;
            }
        }
        if !need_full && let Some(wid) = fast_pop {
            self.wait_graph.lock().pop_front_for(key, wid);
        } else if need_full || had {
            self.wait_graph.lock().sync_key(key, sh.get(key));
        }
    }
    pub async fn lock(
        &self,
        tx_id: TxId,
        key: Bytes,
        mode: LockMode,
        timeout: Duration,
    ) -> DbResult<()> {
        self.lock_cancellable(tx_id, key, mode, timeout, None).await
    }
    pub async fn lock_cancellable(
        &self,
        tx_id: TxId,
        key: Bytes,
        mode: LockMode,
        timeout: Duration,
        kill_requested: Option<&AtomicBool>,
    ) -> DbResult<()> {
        let (rx, prev_held) = {
            let mut sh = self.shards[s_idx(&key)].lock();
            if kill_requested.is_some_and(|k| k.load(Ordering::SeqCst)) {
                return Err(DbError::TransactionNotFound(tx_id.to_string()));
            }
            let e = sh.entry(key.clone()).or_default();
            if try_grant(e, tx_id, mode) {
                return Ok(());
            }
            let prev_held = e.holders.get(&tx_id);
            let upg = prev_held.is_some();
            let blockers = if upg {
                let mut b = Vec::new();
                e.holders.blockers(tx_id, mode, &mut b);
                b
            } else {
                direct_back_blockers(e, tx_id, mode)
            };
            let (tx, rx) = oneshot::channel();
            let w = Waiter {
                tx_id,
                mode,
                prev_held,
                wake: tx,
            };
            {
                let mut wg = self.wait_graph.lock();
                if let Some(cyc) = wg.find_cycle(tx_id, &blockers) {
                    wg.record_deadlock(tx_id, &key, &blockers, cyc);
                    return Err(DbError::Deadlock);
                }
                if upg {
                    e.waiters.push_front(w);
                    wg.sync_key(&key, Some(e));
                } else {
                    e.waiters.push_back(w);
                    wg.push_back_edges(&key, tx_id, &blockers);
                }
            }
            self.waiter_key.insert(tx_id, key.clone());
            self.active_waiters.fetch_add(1, Ordering::AcqRel);
            // BUG-57: SeqCst fence + post-insert kill check eliminates lost wakeup against abort_waiters().
            std::sync::atomic::fence(Ordering::SeqCst);
            if kill_requested.is_some_and(|k| k.load(Ordering::SeqCst)) {
                self.remove_waiter_in_entry(e, tx_id, false);
                self.wake_in_shard(&mut sh, &key, true);
                return Err(DbError::TransactionNotFound(tx_id.to_string()));
            }
            (rx, prev_held)
        };
        let mut g = CancelGuard {
            mgr: self,
            tx_id,
            key,
            prev_held,
            armed: true,
        };
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(()))) => {
                g.armed = false;
                Ok(())
            }
            Ok(Ok(Err(e))) => Err(e),
            _ => Err(DbError::LockWaitTimeout),
        }
    }
    pub fn downgrade(&self, tx_id: TxId, key: &Bytes, to_mode: LockMode) {
        let mut sh = self.shards[s_idx(key)].lock();
        let mut had = false;
        if let Some(e) = sh.get_mut(key)
            && e.holders.get(&tx_id).is_some()
        {
            had = !e.waiters.is_empty();
            e.holders.insert(tx_id, to_mode);
        }
        self.wake_in_shard(&mut sh, key, had);
    }
    pub fn release_all(&self, tx_id: TxId, keys: &[Bytes]) {
        let release_in_shard = |sh: &mut HashMap<Bytes, LockEntry>, key: &Bytes| {
            let mut need_sync = false;
            if let Some(e) = sh.get_mut(key) {
                let was_sole_x =
                    matches!(e.holders, Holders::One(h, LockMode::Exclusive) if h == tx_id);
                e.holders.remove(&tx_id);
                if self.remove_waiter_in_entry(e, tx_id, false) {
                    need_sync = true;
                }
                if !was_sole_x && !e.waiters.is_empty() {
                    need_sync = true;
                }
            }
            self.wake_in_shard(sh, key, need_sync);
        };
        if keys.len() <= 2 {
            for key in keys {
                release_in_shard(&mut self.shards[s_idx(key)].lock(), key);
            }
            return;
        }
        // PERF-9: group multi-key releases by shard to reduce mutex lock/unlock churn.
        let mut by_shard: [Vec<&Bytes>; SHARDS] = std::array::from_fn(|_| Vec::new());
        for k in keys {
            by_shard[s_idx(k)].push(k);
        }
        for (i, ks) in by_shard.into_iter().enumerate() {
            if !ks.is_empty() {
                let mut sh = self.shards[i].lock();
                for k in ks {
                    release_in_shard(&mut sh, k);
                }
            }
        }
    }
    pub fn abort_waiters(&self, tx_id: TxId) {
        if let Some((_, k)) = self.waiter_key.remove(&tx_id) {
            let mut sh = self.shards[s_idx(&k)].lock();
            if let Some(e) = sh.get_mut(&k) {
                self.remove_waiter_in_entry(e, tx_id, true);
            }
            self.wake_in_shard(&mut sh, &k, true);
        }
    }
    pub fn held_entry_count(&self) -> usize {
        self.shards.iter().map(|s| s.lock().len()).sum()
    }
    pub fn deadlocks_total(&self) -> u64 {
        self.wait_graph.lock().deadlocks_total
    }
    pub fn recent_deadlocks(&self) -> Vec<DeadlockRecord> {
        self.wait_graph.lock().deadlocks.iter().cloned().collect()
    }
    pub fn snapshot_diagnostics(&self) -> LockDiagnosticsSnapshot {
        let (mut tw, mut entries) = (0, Vec::new());
        for sm in &self.shards {
            for (k, e) in sm.lock().iter() {
                tw += e.waiters.len();
                entries.push(LockEntryDiagnostic {
                    key_hex: hex::encode(k),
                    holders: e.holders.to_info(),
                    waiters: e
                        .waiters
                        .iter()
                        .map(|w| LockHolderInfo {
                            tx_id: w.tx_id,
                            mode: w.mode,
                        })
                        .collect(),
                });
            }
        }
        LockDiagnosticsSnapshot {
            held_keys: entries.len(),
            total_waiters: tw,
            deadlocks_total: self.deadlocks_total(),
            entries,
        }
    }
}
impl Default for LockManager {
    fn default() -> Self {
        Self::new()
    }
}
