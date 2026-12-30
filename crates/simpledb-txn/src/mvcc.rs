use crate::lock_manager::{LockManager, LockMode};
use crate::manager::{TxTrack, TxnManagerInner};
use crate::write_buf::{TxnWriteBuffer, WriteSlot};
use bytes::Bytes;
use simpledb_common::{
    ConflictRule, DbError, DbResult, IsolationLevel, IsolationPolicy, IsolationRules, Lsn, ReadKind,
    ReadVersion, TenantId, TxId, now_unix_ms,
};
use simpledb_storage::{ScanPage, StorageEngine, TenantScopedStorage, WriteOp, WriteOpStream};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AO};
use std::time::{Duration, Instant};

// Optional per-session `innodb_lock_wait_timeout` (in milliseconds) scoped by SQL/Proxy sessions.
// Used when a transaction or lock call does not carry an explicit per-call/per-tx timeout override.
tokio::task_local! { pub static SESSION_LOCK_WAIT_TIMEOUT_MS: u64; }
#[derive(Debug)]
pub(crate) struct ActiveTxnMeta {
    pub tx_id: TxId, pub tenant_id: TenantId, pub owner_principal: String, pub read_ts: Lsn,
    pub isolation: IsolationLevel, pub read_only: bool, pub created_at: Instant, pub last_active_ms: AtomicU64,
    pub held_locks_hint: AtomicUsize, pub staged_writes_hint: AtomicUsize, pub terminated: AtomicBool, pub kill_requested: AtomicBool,
    pub lease_lost: AtomicBool,
}
pub(crate) struct EphemeralCleanup { pub(crate) inner: Arc<TxnManagerInner> }
impl std::fmt::Debug for EphemeralCleanup { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("EphemeralCleanup") } }
macro_rules! tx_fns {
    ($s:ident;) => {}; ($s:ident; static $v:vis fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::too_many_arguments)]
        $v fn $n($($a: $t),*) -> $r { $b }
        tx_fns!($s; $($rest)*);
    }; ($s:ident; mut $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        $v fn $n(&mut $s $(, $a: $t)*) $(-> $r)? { $b }
        tx_fns!($s; $($rest)*);
    }; ($s:ident; mut $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v async fn $n(&mut $s $(, $a: $t)*) -> $r { $b }
        tx_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        $v fn $n(&$s $(, $a: $t)*) $(-> $r)? { $b }
        tx_fns!($s; $($rest)*);
    }; ($s:ident; $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v async fn $n(&$s $(, $a: $t)*) -> $r { $b }
        tx_fns!($s; $($rest)*);
    };
}
enum ConflictCheck {
    LockingRead,
    Write { baseline: Option<Lsn> },
}

// Session-local changes share savepoint ordering with the persistent write
// buffer, but must never be serialized into a commit payload or WAL.
type SessionChange = Box<dyn FnOnce(bool) + Send + Sync>;

#[derive(Default)]
pub(crate) struct SessionChanges(Vec<(usize, SessionChange)>);

impl std::fmt::Debug for SessionChanges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SessionChanges").field(&self.0.len()).finish()
    }
}

impl SessionChanges {
    fn rollback_to(&mut self, sp: usize) {
        while self.0.last().is_some_and(|(pos, _)| *pos >= sp) {
            let (_, finish) = self.0.pop().unwrap();
            finish(false);
        }
    }

    pub(crate) fn commit(mut self) {
        while let Some((_, finish)) = self.0.pop() {
            finish(true);
        }
    }
}

impl Drop for SessionChanges {
    fn drop(&mut self) {
        self.rollback_to(0);
    }
}

#[derive(Debug)]
pub struct Transaction {
    pub(crate) session_changes: SessionChanges,
    pub(crate) start_pin: Option<simpledb_storage::engine::TransactionPin>,
    pub tx_id: TxId, pub tenant_id: TenantId, pub owner_principal: String, pub read_ts: Lsn,
    pub isolation: IsolationLevel, pub read_only: bool, pub write_buffer: TxnWriteBuffer, pub named_savepoints: Vec<(String, usize)>,
    pub held_locks: HashMap<Bytes, LockMode>, pub lock_log: Vec<(Bytes, Option<LockMode>)>,
    pub explicit_locks: HashMap<Bytes, (LockMode, Lsn)>,
    explicit_lock_log: Vec<(Bytes, Option<(LockMode, Lsn)>)>,
    pub write_baselines: HashMap<Bytes, Lsn>,
    write_baseline_log: Vec<(usize, Bytes, Option<Lsn>)>,
    pub stmt_read_ts: Option<Lsn>, max_read_lsn: AtomicU64,
    pub created_at: Instant, pub last_active: Instant, pub terminated: bool,
    pub lock_wait_timeout: Duration,
    default_lock_wait_timeout: Duration,
    lock_wait_timeout_override_ms: Option<u64>,
    pub commit_receipt_id: Option<String>,
    write_buffer_spill_bytes: usize,
    allow_conditional_insert: bool,
    pub(crate) insert_absent: Option<Bytes>,
    pub(crate) insert_absent_batch: bool,
    pub(crate) snap_shard: usize, pub(crate) meta: Option<Arc<ActiveTxnMeta>>, pub(crate) auto_cleanup: Option<EphemeralCleanup>,
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if let Some(c) = self.auto_cleanup.take() { let held = self.drain_held_locks(); c.inner.release_res(self.track(false), &held); }
    }
}

impl Transaction {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_internal(
        tx_id: TxId, tenant_id: TenantId, owner_principal: String, read_ts: Lsn,
        isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration, spill_bytes: usize,
        spill_dir: Option<PathBuf>, with_meta: bool, snap_shard: usize,
    ) -> Self {
        let now = Instant::now(); let meta = with_meta.then(|| {
            Arc::new(ActiveTxnMeta {
                tx_id, tenant_id, owner_principal: owner_principal.clone(), read_ts,
                isolation, read_only, created_at: now, last_active_ms: AtomicU64::new(now_unix_ms()),
                held_locks_hint: AtomicUsize::new(0), staged_writes_hint: AtomicUsize::new(0),
                terminated: AtomicBool::new(false), kill_requested: AtomicBool::new(false),
                lease_lost: AtomicBool::new(false),
            })
        }); Self {
            tx_id, tenant_id, owner_principal, read_ts, start_pin: None, session_changes: SessionChanges::default(),
            allow_conditional_insert: false, insert_absent: None, insert_absent_batch: false,
            isolation, read_only, write_buffer: TxnWriteBuffer::new(tx_id, spill_bytes, spill_dir), named_savepoints: Vec::new(),
            held_locks: HashMap::new(), lock_log: Vec::new(), explicit_locks: HashMap::new(), explicit_lock_log: Vec::new(),
            write_baselines: HashMap::new(), write_baseline_log: Vec::new(),
            stmt_read_ts: None, max_read_lsn: AtomicU64::new(read_ts),
            created_at: now, last_active: now, terminated: false,
            lock_wait_timeout, default_lock_wait_timeout: lock_wait_timeout, lock_wait_timeout_override_ms: None,
            commit_receipt_id: None, write_buffer_spill_bytes: spill_bytes, snap_shard, meta, auto_cleanup: None,
        }
    }
    /// Register a session-local effect. The callback receives true only after
    /// successful commit, and false on rollback, savepoint rewind or cancellation.
    pub fn on_session_change(&mut self, finish: impl FnOnce(bool) + Send + Sync + 'static) {
        self.session_changes.0.push((self.savepoint(), Box::new(finish)));
    }
    pub fn set_commit_receipt(&mut self, tx_id: String) { self.commit_receipt_id = Some(tx_id); }
    /// Only the top-level autocommit executor may opt in. Keep schema locks
    /// and acquire the same exclusive row lock as a locking duplicate probe.
    pub fn allow_conditional_insert(&mut self) { self.allow_conditional_insert = true; }
    pub async fn defer_insert_if_supported(
        &mut self, eng: &Arc<dyn StorageEngine>, lm: &LockManager, key: Bytes,
    ) -> DbResult<bool> {
        if !self.allow_conditional_insert || self.auto_cleanup.is_none() || self.read_only
            || self.isolation != IsolationLevel::RepeatableRead || self.insert_absent.is_some()
            || self.insert_absent_batch
            || !self.write_buffer.is_empty() || self.held_locks.contains_key(&key)
            || self.commit_receipt_id.as_deref().is_none_or(|id| !eng.can_defer_insert(self.tenant_id, &key, id))
        { return Ok(false); }
        self.acquire_lock(lm, key.clone(), LockMode::Exclusive).await?;
        self.insert_absent = Some(key);
        Ok(true)
    }
    /// Opt a plain multi-row autocommit `INSERT` into shard-side absence checking, skipping
    /// the pre-read `multi_get` across all partitions while keeping local exclusive row locks.
    pub fn defer_batch_insert_if_supported(
        &mut self, eng: &Arc<dyn StorageEngine>, row_count: usize,
    ) -> bool {
        if !self.allow_conditional_insert || self.auto_cleanup.is_none() || self.read_only
            || self.isolation != IsolationLevel::RepeatableRead || self.insert_absent.is_some()
            || self.insert_absent_batch
            || !self.write_buffer.is_empty()
            || row_count < 2
            || !eng.can_defer_batch_insert(self.tenant_id, row_count)
        {
            return false;
        }
        self.insert_absent_batch = true;
        true
    }
    fn collect_revert_lock_entry(
        &mut self,
        k: Bytes,
        prev: Option<LockMode>,
        rel: &mut Vec<Bytes>,
        downgrades: &mut Vec<(Bytes, LockMode)>,
    ) {
        if k.is_empty() || self.write_buffer.contains_key(&k) { return; }
        match prev {
            None if self.held_locks.remove(&k).is_some() => { self.explicit_locks.remove(&k); rel.push(k); }
            Some(pm) if self.held_locks.get(&k).copied() != Some(pm) => {
                self.held_locks.insert(k.clone(), pm);
                downgrades.push((k, pm));
            }
            _ => {}
        }
    }
    fn revert_lock_entry(&mut self, lm: &LockManager, k: Bytes, prev: Option<LockMode>, rel: &mut Vec<Bytes>) {
        let mut downgrades = Vec::new();
        self.collect_revert_lock_entry(k, prev, rel, &mut downgrades);
        for (dk, pm) in downgrades {
            lm.downgrade(self.tx_id, &dk, pm);
        }
    }
    #[allow(clippy::too_many_arguments)]
    async fn scan_merged(
        &self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, max_rows: usize, max_bytes: usize, rev: bool,
    ) -> DbResult<ScanPage> {
        self.observe_read_ts(ts); if s >= e || max_rows == 0 { return Ok(ScanPage::default()); }
        if self.write_buffer.is_empty() || self.write_buffer.range_raw(s, e).next().is_none() {
            return if rev {
                let lim = (max_rows != usize::MAX).then_some(max_rows); let entries = sc.scan_ordered(s, e, ts, lim, true).await?;
                Ok(ScanPage { entries, has_more: false })
            } else { sc.scan_budgeted(s, e, ts, max_rows, max_bytes).await };
        }
        let mut base = if rev {
            let lim = (max_rows != usize::MAX).then(|| {
                let dels = self.write_buffer.range_raw(s, e).filter(|(_, v)| matches!(v, WriteSlot::Inline(None))).count();
                max_rows.saturating_add(dels)
            }); sc.scan_ordered(s, e, ts, lim, true).await?
        } else { Vec::new() };
        let raw_it: Box<dyn Iterator<Item = (&Bytes, &WriteSlot)> + Send + '_> = if rev { Box::new(self.write_buffer.range_raw(s, e).rev()) } else { Box::new(self.write_buffer.range_raw(s, e)) };
        let mut di = raw_it.peekable();
        let (mut out, mut used, mut has_more, mut done, mut bi) = (Vec::with_capacity(max_rows.min(1024)), 0usize, false, rev, 0usize);
        let mut cur = if rev { Bytes::new() } else { Bytes::copy_from_slice(s) }; loop {
            if bi >= base.len() && !done {
                let p = sc.scan_budgeted(&cur, e, ts, max_rows, max_bytes).await?; if let Some((lk, _)) = p.entries.last() {
                    let mut n = Vec::with_capacity(lk.len() + 1); n.extend_from_slice(lk); n.push(0); cur = Bytes::from(n);
                }
                (done, base, bi) = (!p.has_more, p.entries, 0);
            }
            let ord = match (base.get(bi), di.peek().copied()) {
                (None, None) => break, (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater, (Some((bk, _)), Some((dk, _))) => { if rev { dk.cmp(bk) } else { bk.cmp(dk) } }
            }; let next = if ord == Ordering::Less { let (bk, bv) = &base[bi]; bi += 1; Some((bk.clone(), bv.clone())) } else {
                if ord == Ordering::Equal { bi += 1; }
                let (dk, sl) = di.next().unwrap(); self.write_buffer.read_slot_async(sl).await?.map(|v| (dk.clone(), v))
            }; if let Some((k, v)) = next {
                let eb = k.len().saturating_add(v.len()).saturating_add(64);
                if !out.is_empty() && (out.len() >= max_rows || used.saturating_add(eb) > max_bytes)
                { has_more = true; break; }
                used = used.saturating_add(eb); out.push((k, v));
            }
        }
        Ok(ScanPage { entries: out, has_more })
    }
    // BUG-58 + PERF-1: O(1) tail-pop & non-shifting tombstone eliminate O(N^2) retain.
    fn erase_lock_log(&mut self, k: &Bytes, prev: Option<Option<LockMode>>) {
        let m = |(lk, pr): &(Bytes, Option<LockMode>)| lk == k && prev.is_none_or(|p| *pr == p);
        if self.lock_log.last().is_some_and(m) { self.lock_log.pop(); } else {
            for e in self.lock_log.iter_mut().rev() { if m(&*e) { e.0 = Bytes::new(); if prev.is_some() { break; } } }
        }
    }
    async fn check_write_conflict(
        &self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, k: &Bytes, check: ConflictCheck,
    ) -> DbResult<()> {
        if self.write_buffer.contains_key(k) { return Ok(()); }
        let policy = IsolationPolicy::new(self.isolation);
        let baseline = match (policy.conflict_rule(), check) {
            (ConflictRule::TransactionSnapshot, _) => self.read_ts,
            (ConflictRule::TransactionOrLockedKey, ConflictCheck::Write { baseline }) => {
                let exp = baseline.or_else(|| self.explicit_locks.get(k).map(|&(_, ts)| ts));
                policy.first_write_conflict_ts(self.read_ts, self.read_ts, exp)
            }
            // Internal locking reads under RR/RC defer conflict check until write time (after WHERE recheck).
            _ => return Ok(()),
        };
        let vis = eng.visible_lsn(); self.observe_read_ts(vis);
        // `get_latest_commit_ts(k, vis)` only returns versions with `cts <= vis`.
        // When `vis <= baseline`, no version at `<= vis` can satisfy `cts > baseline`.
        if vis <= baseline { return Ok(()); }
        match sc.get_latest_commit_ts(k, vis).await {
            Ok(Some(cts)) if cts > baseline => Err(DbError::WriteConflict(format!(
                "concurrent write committed at lsn {cts} > baseline {baseline}"
            ))),
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        }
    }
    async fn acquire_and_check_inner(
        &mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode,
        check: ConflictCheck,
    ) -> DbResult<()> {
        let prev = self.held_locks.get(&k).copied(); self.acquire_lock(lm, k.clone(), mode).await?;
        let res = self.check_write_conflict(eng, sc, &k, check).await;
        if let Err(e) = res {
            if prev.is_none_or(|p| p != mode && p != LockMode::Exclusive) {
                self.erase_lock_log(&k, Some(prev));
                let (mut rel, mut downgrades) = (Vec::new(), Vec::new());
                self.collect_revert_lock_entry(k, prev, &mut rel, &mut downgrades);
                if !rel.is_empty() { lm.release_all_async(self.tx_id, &rel).await; }
                for (dk, pm) in downgrades { lm.downgrade_async(self.tx_id, &dk, pm).await; }
                self.sync_hints();
            }
            return Err(e);
        }
        Ok(())
    }
    async fn acquire_and_check(
        &mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode,
    ) -> DbResult<()> {
        self.acquire_and_check_inner(eng, sc, lm, k, mode, ConflictCheck::LockingRead).await
    }
    tx_fns! { self;
        fn sync_hints() => if let Some(ref m) = self.meta { m.held_locks_hint.store(self.held_locks.len(), AO::Relaxed); m.staged_writes_hint.store(self.write_buffer.len(), AO::Relaxed); };
        fn find_sp(name: &str) -> DbResult<usize> => { let l = name.to_ascii_lowercase(); self.named_savepoints.iter().rposition(|(n, _)| *n == l).ok_or_else(|| DbError::SavepointNotFound(name.into())) };
        mut async fn stage(chk: Option<(&Arc<dyn StorageEngine>, &TenantScopedStorage)>, lm: &LockManager, k: Bytes, v: Option<Bytes>, baseline: Option<Lsn>) -> DbResult<()> => {
            if self.read_only { return Err(DbError::ReadOnlyTx); }
            let first_write = !self.write_buffer.contains_key(&k);
            let recorded_baseline = if first_write && let Some((eng, _)) = chk {
                let policy = IsolationPolicy::new(self.isolation);
                let eff = match policy.conflict_rule() {
                    ConflictRule::TransactionSnapshot => self.read_ts,
                    ConflictRule::FirstWrite => {
                        let exp = baseline.or_else(|| self.explicit_locks.get(&k).map(|&(_, ts)| ts));
                        let stmt_ts = self.stmt_read_ts.unwrap_or_else(|| eng.visible_lsn());
                        policy.first_write_conflict_ts(self.read_ts, stmt_ts, exp)
                    }
                    ConflictRule::TransactionOrLockedKey => {
                        let exp = baseline.or_else(|| self.explicit_locks.get(&k).map(|&(_, ts)| ts));
                        policy.first_write_conflict_ts(self.read_ts, self.read_ts, exp)
                    }
                };
                (eff > self.read_ts).then_some(eff)
            } else {
                None
            };
            match chk {
                Some(_)
                    if (self.insert_absent.as_ref() == Some(&k) || self.insert_absent_batch)
                        && baseline.is_none()
                        && v.is_some() =>
                {
                    self.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?
                }
                Some((eng, sc)) => self.acquire_and_check_inner(eng, sc, lm, k.clone(), LockMode::Exclusive, ConflictCheck::Write { baseline }).await?,
                None => self.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?,
            }
            if let Some(bl) = recorded_baseline {
                let sp = self.savepoint();
                let prev = self.write_baselines.insert(k.clone(), bl);
                self.write_baseline_log.push((sp, k.clone(), prev));
            }
            self.write_buffer.insert_async(k, v).await?;
            self.sync_hints();
            Ok(())
        };
        pub fn lock_wait_timeout() -> Duration => self.effective_lock_wait_timeout();
        pub fn effective_lock_wait_timeout() -> Duration => {
            if let Some(ms) = self.lock_wait_timeout_override_ms {
                Duration::from_millis(ms)
            } else if let Ok(ms) = SESSION_LOCK_WAIT_TIMEOUT_MS.try_with(|v| *v) {
                Duration::from_millis(ms)
            } else {
                self.lock_wait_timeout
            }
        };
        mut pub fn set_lock_wait_timeout_ms(timeout_ms: Option<u64>) => {
            self.lock_wait_timeout_override_ms = timeout_ms;
            self.lock_wait_timeout = timeout_ms.map(Duration::from_millis).unwrap_or(self.default_lock_wait_timeout);
        };
        pub fn write_conflict_baseline(k: &Bytes) -> Lsn => {
            self.write_baselines.get(k).copied().map_or(self.read_ts, |b| b.max(self.read_ts))
        };
        mut pub(crate) fn take_write_baselines() -> HashMap<Bytes, Lsn> => {
            self.write_baseline_log.clear();
            let mut out = std::mem::take(&mut self.write_baselines);
            out.retain(|_, ts| *ts > self.read_ts);
            out
        };
        pub fn explicit_lock_ts(k: &Bytes) -> Option<Lsn> => self.explicit_locks.get(k).map(|&(_, ts)| ts);
        mut pub fn record_explicit_lock(k: Bytes, mode: LockMode, verified_ts: Lsn) => {
            if !IsolationPolicy::new(self.isolation).allow_lock_refresh() || self.write_buffer.contains_key(&k) { return; }
            let prev = self.explicit_locks.get(&k).copied();
            let eff_mode = match prev { Some((LockMode::Exclusive, _)) => LockMode::Exclusive, _ => mode };
            let eff_ts = prev.map_or(verified_ts, |(_, pts)| pts.max(verified_ts));
            self.explicit_locks.insert(k.clone(), (eff_mode, eff_ts));
            self.explicit_lock_log.push((k, prev));
        };
        pub fn explicit_lock_savepoint() -> usize => self.explicit_lock_log.len();
        mut pub fn clear_statement_lock_logs() => { self.lock_log.clear(); self.explicit_lock_log.clear(); };
        static pub fn new(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration) -> Self => Self::new_internal(tx_id, tenant_id, String::new(), read_ts, isolation, read_only, lock_wait_timeout, simpledb_common::config::TxnConfig::default().write_buffer_spill_threshold_bytes, None, true, 0);
        static pub fn new_with_spill(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration, spill_bytes: usize, spill_dir: Option<PathBuf>) -> Self => Self::new_internal(tx_id, tenant_id, String::new(), read_ts, isolation, read_only, lock_wait_timeout, spill_bytes, spill_dir, true, 0);
        pub(crate) fn track(interactive: bool) -> TxTrack => TxTrack(self.tenant_id, self.tx_id, self.read_ts, interactive, self.read_only, self.snap_shard);
        pub(crate) fn is_killed() -> bool => self.meta.as_ref().is_some_and(|m| m.kill_requested.load(AO::Acquire));
        pub(crate) fn is_lease_lost() -> bool => self.meta.as_ref().is_some_and(|m| m.lease_lost.load(AO::Acquire));
        mut pub(crate) fn mark_terminated() => { self.terminated = true; if let Some(ref m) = self.meta { m.terminated.store(true, AO::Release); } };
        mut pub(crate) fn drain_held_locks() -> Vec<Bytes> => { self.lock_log.clear(); self.explicit_lock_log.clear(); self.explicit_locks.clear(); self.held_locks.drain().map(|(k, _)| k).collect() };
        mut pub fn touch() => { self.last_active = Instant::now(); if let Some(ref m) = self.meta { m.last_active_ms.store(now_unix_ms(), AO::Release); } };
        pub fn savepoint() -> usize => self.write_buffer.savepoint() + self.session_changes.0.len();
        pub fn lock_savepoint() -> usize => self.lock_log.len();
        pub fn named_savepoint_len() -> usize => self.named_savepoints.len();
        pub fn observe_read_ts(ts: Lsn) => { let _ = self.max_read_lsn.fetch_max(ts, AO::AcqRel); };
        pub fn max_observed_read_ts() -> Lsn => self.max_read_lsn.load(AO::Acquire);
        mut pub fn begin_statement_snapshot(eng: &Arc<dyn StorageEngine>) -> Lsn => {
            let ts = match IsolationPolicy::new(self.isolation).read_version(ReadKind::Snapshot) {
                ReadVersion::StatementSnapshot | ReadVersion::Current => eng.visible_lsn(),
                ReadVersion::TransactionSnapshot => self.read_ts,
            };
            self.stmt_read_ts = Some(ts); self.observe_read_ts(ts); ts
        };
        mut pub fn clear_statement_snapshot() => { self.stmt_read_ts = None; };
        mut pub fn rollback_to(sp: usize) => {
            while self.write_baseline_log.last().is_some_and(|(pos, _, _)| *pos >= sp) {
                let (_, k, prev) = self.write_baseline_log.pop().unwrap();
                match prev {
                    Some(ts) => { self.write_baselines.insert(k, ts); }
                    None => { self.write_baselines.remove(&k); }
                }
            }
            self.session_changes.rollback_to(sp);
            self.write_buffer.rollback_to(sp - self.session_changes.0.len());
            self.named_savepoints.retain(|(_, p)| *p <= sp);
            self.sync_hints();
        };
        mut pub fn rollback_statement(write_sp: usize, lock_sp: usize, lm: &LockManager) => {
            self.rollback_to(write_sp); let mut rel = Vec::new();
            while self.lock_log.len() > lock_sp { if let Some((k, prev)) = self.lock_log.pop() { self.revert_lock_entry(lm, k, prev, &mut rel); } }
            if !rel.is_empty() { lm.release_all(self.tx_id, &rel); }
            self.sync_hints();
        };
        mut pub async fn rollback_statement_async(write_sp: usize, lock_sp: usize, lm: &LockManager) -> () => {
            self.rollback_to(write_sp);
            let (mut rel, mut downgrades) = (Vec::new(), Vec::new());
            while self.lock_log.len() > lock_sp {
                if let Some((k, prev)) = self.lock_log.pop() {
                    self.collect_revert_lock_entry(k, prev, &mut rel, &mut downgrades);
                }
            }
            if !rel.is_empty() { lm.release_all_async(self.tx_id, &rel).await; }
            for (dk, pm) in downgrades { lm.downgrade_async(self.tx_id, &dk, pm).await; }
            self.sync_hints();
        };
        mut pub fn rollback_statement_explicit(write_sp: usize, lock_sp: usize, exp_sp: usize, nsp: usize, lm: &LockManager) => {
            self.named_savepoints.truncate(nsp);
            while self.explicit_lock_log.len() > exp_sp {
                if let Some((k, prev)) = self.explicit_lock_log.pop() {
                    match prev {
                        Some(p) => { self.explicit_locks.insert(k, p); }
                        None => { self.explicit_locks.remove(&k); }
                    }
                }
            }
            self.rollback_statement(write_sp, lock_sp, lm);
        };
        mut pub fn rollback_statement_with_savepoints(wsp: usize, lsp: usize, nsp: usize, lm: &LockManager) => { self.named_savepoints.truncate(nsp); self.rollback_statement(wsp, lsp, lm); };
        mut pub fn set_named_savepoint(name: String) => self.named_savepoints.push((name.to_ascii_lowercase(), self.savepoint()));
        mut pub fn rollback_to_named_savepoint(name: &str) -> DbResult<()> => { let i = self.find_sp(name)?; self.rollback_to(self.named_savepoints[i].1); self.named_savepoints.truncate(i + 1); Ok(()) };
        mut pub fn release_named_savepoint(name: &str) -> DbResult<()> => { let i = self.find_sp(name)?; self.named_savepoints.truncate(i); Ok(()) };
        pub fn effective_read_ts(eng: &Arc<dyn StorageEngine>) -> Lsn => {
            let ts = self.stmt_read_ts.unwrap_or_else(|| match IsolationPolicy::new(self.isolation).read_version(ReadKind::Snapshot) {
                ReadVersion::StatementSnapshot | ReadVersion::Current => eng.visible_lsn(),
                ReadVersion::TransactionSnapshot => self.read_ts,
            });
            self.observe_read_ts(ts); ts
        };
        pub fn dml_scan_ts(eng: &Arc<dyn StorageEngine>) -> Lsn => {
            let ts = match IsolationPolicy::new(self.isolation).read_version(ReadKind::Dml) {
                ReadVersion::TransactionSnapshot => self.read_ts,
                ReadVersion::StatementSnapshot => self.stmt_read_ts.unwrap_or_else(|| eng.visible_lsn()),
                ReadVersion::Current => eng.visible_lsn(),
            };
            self.observe_read_ts(ts); ts
        };
        mut pub fn unlock_provisional(lm: &LockManager, k: &Bytes) => if !self.write_buffer.contains_key(k) && self.held_locks.remove(k).is_some() { self.explicit_locks.remove(k); self.erase_lock_log(k, None); lm.release_all(self.tx_id, std::slice::from_ref(k)); self.sync_hints(); };
        mut pub async fn unlock_provisional_async(lm: &LockManager, k: &Bytes) -> () => if !self.write_buffer.contains_key(k) && self.held_locks.remove(k).is_some() { self.explicit_locks.remove(k); self.erase_lock_log(k, None); lm.release_all_async(self.tx_id, std::slice::from_ref(k)).await; self.sync_hints(); };
        pub fn into_write_ops() -> DbResult<Vec<WriteOp>> => self.write_buffer.into_write_ops();
        mut pub fn take_write_op_stream() -> WriteOpStream => std::mem::replace(&mut self.write_buffer, TxnWriteBuffer::new(self.tx_id, self.write_buffer_spill_bytes, None)).into_write_op_stream();
        pub async fn get_at(sc: &TenantScopedStorage, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> => { self.observe_read_ts(ts); if let Some(b) = self.write_buffer.get_async(k).await? { return Ok(b); } sc.get(k, ts).await };
        pub async fn get_snapshot(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, k: &[u8]) -> DbResult<Option<Bytes>> => self.get_at(sc, k, self.effective_read_ts(eng)).await;
        pub async fn scan_at(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> => self.scan_at_ordered(sc, s, e, ts, None, false).await;
        pub async fn scan_at_limit(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: usize) -> DbResult<Vec<(Bytes, Bytes)>> => self.scan_at_ordered(sc, s, e, ts, Some(lim), false).await;
        pub async fn scan_at_ordered(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, rev: bool) -> DbResult<Vec<(Bytes, Bytes)>> => Ok(self.scan_merged(sc, s, e, ts, lim.unwrap_or(usize::MAX), usize::MAX, rev).await?.entries);
        pub async fn scan_at_budgeted(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> => self.scan_merged(sc, s, e, ts, max_rows, max_bytes, false).await;
        pub async fn scan_snapshot(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, s: &[u8], e: &[u8]) -> DbResult<Vec<(Bytes, Bytes)>> => self.scan_at(sc, s, e, self.effective_read_ts(eng)).await;
        mut pub async fn acquire_lock(lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<()> => {
            self.acquire_lock_with_timeout(lm, k, mode, None).await
        };
        mut pub async fn acquire_lock_with_timeout(lm: &LockManager, k: Bytes, mode: LockMode, timeout_ms: Option<u64>) -> DbResult<()> => {
            if self.is_lease_lost() || lm.is_tx_fenced(self.tx_id) { return Err(DbError::WriterFenced); }
            if self.is_killed() { return Err(DbError::TransactionNotFound(self.tx_id.to_string())); }
            let prev = self.held_locks.get(&k).copied();
            if prev.is_some_and(|h| h == LockMode::Exclusive || h == mode) { return Ok(()); }
            let to = timeout_ms.map(Duration::from_millis).unwrap_or_else(|| self.effective_lock_wait_timeout());
            lm.lock_cancellable(self.tx_id, k.clone(), mode, to, self.meta.as_deref().map(|m| &m.kill_requested)).await?;
            self.held_locks.insert(k.clone(), mode);
            self.lock_log.push((k, prev));
            self.sync_hints();
            Ok(())
        };
        mut pub fn try_acquire_lock(lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<bool> => {
            if self.is_lease_lost() || lm.is_tx_fenced(self.tx_id) { return Err(DbError::WriterFenced); }
            if self.is_killed() { return Err(DbError::TransactionNotFound(self.tx_id.to_string())); }
            let prev = self.held_locks.get(&k).copied();
            if prev.is_some_and(|h| h == LockMode::Exclusive || h == mode) { return Ok(true); }
            if !lm.try_lock(self.tx_id, k.clone(), mode) { return Ok(false); }
            self.held_locks.insert(k.clone(), mode);
            self.lock_log.push((k, prev));
            self.sync_hints();
            Ok(true)
        };
        mut pub async fn try_acquire_lock_async(lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<bool> => {
            if self.is_lease_lost() || lm.is_tx_fenced(self.tx_id) { return Err(DbError::WriterFenced); }
            if self.is_killed() { return Err(DbError::TransactionNotFound(self.tx_id.to_string())); }
            let prev = self.held_locks.get(&k).copied();
            if prev.is_some_and(|h| h == LockMode::Exclusive || h == mode) { return Ok(true); }
            if !lm.try_lock_async(self.tx_id, k.clone(), mode).await? { return Ok(false); }
            self.held_locks.insert(k.clone(), mode);
            self.lock_log.push((k, prev));
            self.sync_hints();
            Ok(true)
        };
        mut pub async fn lock_and_get_latest_with_ts(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<(Option<Bytes>, Lsn)> => {
            self.acquire_and_check(eng, sc, lm, k.clone(), mode).await?;
            let read_ts = self.dml_scan_ts(eng);
            if let Some(b) = self.write_buffer.get_async(&k).await? { return Ok((b, read_ts)); }
            Ok((sc.get(&k, read_ts).await?, read_ts))
        };
        mut pub async fn lock_and_get_latest(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<Option<Bytes>> => Ok(self.lock_and_get_latest_with_ts(eng, sc, lm, k, mode).await?.0);
        mut pub async fn explicit_lock_and_get(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<Option<Bytes>> => {
            let (v, ts) = self.lock_and_get_latest_with_ts(eng, sc, lm, k.clone(), mode).await?;
            if v.is_some() { self.record_explicit_lock(k, mode, ts); }
            Ok(v)
        };
        mut pub async fn lock_and_get_latest_provisional(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<(Option<Bytes>, bool)> => { let newly = !self.held_locks.contains_key(&k) && !self.write_buffer.contains_key(&k); Ok((self.lock_and_get_latest(eng, sc, lm, k, mode).await?, newly)) };
        mut pub async fn lock_and_get_latest_provisional_with_ts(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<(Option<Bytes>, Lsn, bool)> => {
            let newly = !self.held_locks.contains_key(&k) && !self.write_buffer.contains_key(&k);
            let (v, ts) = self.lock_and_get_latest_with_ts(eng, sc, lm, k, mode).await?;
            Ok((v, ts, newly))
        };
        mut pub async fn try_lock_and_get_latest_provisional_with_ts(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<Option<(Option<Bytes>, Lsn, bool)>> => {
            let prev = self.held_locks.get(&k).copied();
            let newly = prev.is_none() && !self.write_buffer.contains_key(&k);
            if !self.try_acquire_lock_async(lm, k.clone(), mode).await? { return Ok(None); }
            let res = self.check_write_conflict(eng, sc, &k, ConflictCheck::LockingRead).await;
            if let Err(e) = res {
                if prev.is_none_or(|p| p != mode && p != LockMode::Exclusive) {
                    self.erase_lock_log(&k, Some(prev));
                    let (mut rel, mut downgrades) = (Vec::new(), Vec::new());
                    self.collect_revert_lock_entry(k, prev, &mut rel, &mut downgrades);
                    if !rel.is_empty() { lm.release_all_async(self.tx_id, &rel).await; }
                    for (dk, pm) in downgrades { lm.downgrade_async(self.tx_id, &dk, pm).await; }
                    self.sync_hints();
                }
                return Err(e);
            }
            let read_ts = self.dml_scan_ts(eng);
            let val = if let Some(b) = self.write_buffer.get_async(&k).await? { b } else { sc.get(&k, read_ts).await? };
            Ok(Some((val, read_ts, newly)))
        };
        mut pub async fn try_lock_and_get_latest_provisional(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<Option<(Option<Bytes>, bool)>> => {
            Ok(self.try_lock_and_get_latest_provisional_with_ts(eng, sc, lm, k, mode).await?.map(|(v, _, n)| (v, n)))
        };
        mut pub async fn put_metadata_unchecked(lm: &LockManager, k: Bytes, v: Bytes) -> DbResult<()> => self.stage(None, lm, k, Some(v), None).await;
        mut pub async fn delete_metadata_unchecked(lm: &LockManager, k: Bytes) -> DbResult<()> => self.stage(None, lm, k, None, None).await;
        mut pub async fn put(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, v: Bytes) -> DbResult<()> => self.stage(Some((eng, sc)), lm, k, Some(v), None).await;
        mut pub async fn put_with_baseline(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, v: Bytes, baseline: Option<Lsn>) -> DbResult<()> => self.stage(Some((eng, sc)), lm, k, Some(v), baseline).await;
        mut pub async fn delete(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes) -> DbResult<()> => self.stage(Some((eng, sc)), lm, k, None, None).await;
        mut pub async fn delete_with_baseline(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, baseline: Option<Lsn>) -> DbResult<()> => self.stage(Some((eng, sc)), lm, k, None, baseline).await;
    }
}
