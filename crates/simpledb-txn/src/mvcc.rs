use crate::lock_manager::{LockManager, LockMode};
use crate::manager::{TxTrack, TxnManagerInner};
use crate::write_buf::{TxnWriteBuffer, WriteSlot};
use bytes::Bytes;
use simpledb_common::{DbError, DbResult, IsolationLevel, Lsn, TenantId, TxId, now_unix_ms};
use simpledb_storage::{ScanPage, StorageEngine, TenantScopedStorage, WriteOp, WriteOpStream};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AO};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub(crate) struct ActiveTxnMeta {
    pub tx_id: TxId,
    pub tenant_id: TenantId,
    pub owner_principal: String,
    pub read_ts: Lsn,
    pub isolation: IsolationLevel,
    pub read_only: bool,
    pub created_at: Instant,
    pub last_active_ms: AtomicU64,
    pub held_locks_hint: AtomicUsize,
    pub staged_writes_hint: AtomicUsize,
    pub terminated: AtomicBool,
    pub kill_requested: AtomicBool,
}

pub(crate) struct EphemeralCleanup {
    pub(crate) inner: Arc<TxnManagerInner>,
}
impl std::fmt::Debug for EphemeralCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EphemeralCleanup")
    }
}

macro_rules! tx_fns {
    ($s:ident;) => {};
    ($s:ident; static $v:vis fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::too_many_arguments)]
        $v fn $n($($a: $t),*) -> $r { $b }
        tx_fns!($s; $($rest)*);
    };
    ($s:ident; mut $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        $v fn $n(&mut $s $(, $a: $t)*) $(-> $r)? { $b }
        tx_fns!($s; $($rest)*);
    };
    ($s:ident; mut $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v async fn $n(&mut $s $(, $a: $t)*) -> $r { $b }
        tx_fns!($s; $($rest)*);
    };
    ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? => $b:expr; $($rest:tt)*) => {
        $v fn $n(&$s $(, $a: $t)*) $(-> $r)? { $b }
        tx_fns!($s; $($rest)*);
    };
    ($s:ident; $v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v async fn $n(&$s $(, $a: $t)*) -> $r { $b }
        tx_fns!($s; $($rest)*);
    };
}

#[derive(Debug)]
pub struct Transaction {
    pub tx_id: TxId,
    pub tenant_id: TenantId,
    pub owner_principal: String,
    pub read_ts: Lsn,
    pub isolation: IsolationLevel,
    pub read_only: bool,
    pub write_buffer: TxnWriteBuffer,
    pub named_savepoints: Vec<(String, usize)>,
    pub held_locks: HashMap<Bytes, LockMode>,
    pub lock_log: Vec<(Bytes, Option<LockMode>)>,
    pub stmt_read_ts: Option<Lsn>,
    max_read_lsn: AtomicU64,
    pub created_at: Instant,
    pub last_active: Instant,
    pub terminated: bool,
    lock_wait_timeout: Duration,
    pub(crate) snap_shard: usize,
    pub(crate) meta: Option<Arc<ActiveTxnMeta>>,
    pub(crate) auto_cleanup: Option<EphemeralCleanup>,
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if let Some(c) = self.auto_cleanup.take() {
            let held = self.drain_held_locks();
            c.inner.release_res(self.track(false), &held);
        }
    }
}

impl Transaction {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_internal(
        tx_id: TxId,
        tenant_id: TenantId,
        owner_principal: String,
        read_ts: Lsn,
        isolation: IsolationLevel,
        read_only: bool,
        lock_wait_timeout: Duration,
        spill_bytes: usize,
        spill_dir: Option<PathBuf>,
        with_meta: bool,
        snap_shard: usize,
    ) -> Self {
        let now = Instant::now();
        let meta = with_meta.then(|| {
            Arc::new(ActiveTxnMeta {
                tx_id,
                tenant_id,
                owner_principal: owner_principal.clone(),
                read_ts,
                isolation,
                read_only,
                created_at: now,
                last_active_ms: AtomicU64::new(now_unix_ms()),
                held_locks_hint: AtomicUsize::new(0),
                staged_writes_hint: AtomicUsize::new(0),
                terminated: AtomicBool::new(false),
                kill_requested: AtomicBool::new(false),
            })
        });
        Self {
            tx_id,
            tenant_id,
            owner_principal,
            read_ts,
            isolation,
            read_only,
            write_buffer: TxnWriteBuffer::new(tx_id, spill_bytes, spill_dir),
            named_savepoints: Vec::new(),
            held_locks: HashMap::new(),
            lock_log: Vec::new(),
            stmt_read_ts: None,
            max_read_lsn: AtomicU64::new(read_ts),
            created_at: now,
            last_active: now,
            terminated: false,
            lock_wait_timeout,
            snap_shard,
            meta,
            auto_cleanup: None,
        }
    }
    fn revert_lock_entry(
        &mut self,
        lm: &LockManager,
        k: Bytes,
        prev: Option<LockMode>,
        rel: &mut Vec<Bytes>,
    ) {
        if k.is_empty() || self.write_buffer.contains_key(&k) {
            return;
        }
        match prev {
            None if self.held_locks.remove(&k).is_some() => rel.push(k),
            Some(pm) if self.held_locks.get(&k).copied() != Some(pm) => {
                self.held_locks.insert(k.clone(), pm);
                lm.downgrade(self.tx_id, &k, pm);
            }
            _ => {}
        }
    }
    #[allow(clippy::too_many_arguments)]
    async fn scan_merged(
        &self,
        sc: &TenantScopedStorage,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        max_rows: usize,
        max_bytes: usize,
        rev: bool,
    ) -> DbResult<ScanPage> {
        self.observe_read_ts(ts);
        if s >= e || max_rows == 0 {
            return Ok(ScanPage::default());
        }
        if self.write_buffer.is_empty() || self.write_buffer.range_raw(s, e).next().is_none() {
            return if rev {
                let lim = (max_rows != usize::MAX).then_some(max_rows);
                let entries = sc.scan_ordered(s, e, ts, lim, true).await?;
                Ok(ScanPage {
                    entries,
                    has_more: false,
                })
            } else {
                sc.scan_budgeted(s, e, ts, max_rows, max_bytes).await
            };
        }
        let mut base = if rev {
            let lim = (max_rows != usize::MAX).then(|| {
                let dels = self
                    .write_buffer
                    .range_raw(s, e)
                    .filter(|(_, v)| matches!(v, WriteSlot::Inline(None)))
                    .count();
                max_rows.saturating_add(dels)
            });
            sc.scan_ordered(s, e, ts, lim, true).await?
        } else {
            Vec::new()
        };
        let raw_it: Box<dyn Iterator<Item = (&Bytes, &WriteSlot)> + Send + '_> = if rev {
            Box::new(self.write_buffer.range_raw(s, e).rev())
        } else {
            Box::new(self.write_buffer.range_raw(s, e))
        };
        let mut di = raw_it.peekable();
        let (mut out, mut used, mut has_more, mut done, mut bi) = (
            Vec::with_capacity(max_rows.min(1024)),
            0usize,
            false,
            rev,
            0usize,
        );
        let mut cur = if rev {
            Bytes::new()
        } else {
            Bytes::copy_from_slice(s)
        };
        loop {
            if bi >= base.len() && !done {
                let p = sc.scan_budgeted(&cur, e, ts, max_rows, max_bytes).await?;
                if let Some((lk, _)) = p.entries.last() {
                    let mut n = Vec::with_capacity(lk.len() + 1);
                    n.extend_from_slice(lk);
                    n.push(0);
                    cur = Bytes::from(n);
                }
                (done, base, bi) = (!p.has_more, p.entries, 0);
            }
            let ord = match (base.get(bi), di.peek().copied()) {
                (None, None) => break,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((bk, _)), Some((dk, _))) => {
                    if rev {
                        dk.cmp(bk)
                    } else {
                        bk.cmp(dk)
                    }
                }
            };
            let next = if ord == Ordering::Less {
                let (bk, bv) = &base[bi];
                bi += 1;
                Some((bk.clone(), bv.clone()))
            } else {
                if ord == Ordering::Equal {
                    bi += 1;
                }
                let (dk, sl) = di.next().unwrap();
                self.write_buffer.read_slot(sl)?.map(|v| (dk.clone(), v))
            };
            if let Some((k, v)) = next {
                let eb = k.len().saturating_add(v.len()).saturating_add(64);
                if !out.is_empty() && (out.len() >= max_rows || used.saturating_add(eb) > max_bytes)
                {
                    has_more = true;
                    break;
                }
                used = used.saturating_add(eb);
                out.push((k, v));
            }
        }
        Ok(ScanPage {
            entries: out,
            has_more,
        })
    }
    // BUG-58 + PERF-1: O(1) tail-pop & non-shifting tombstone eliminate O(N^2) retain.
    fn erase_lock_log(&mut self, k: &Bytes, prev: Option<Option<LockMode>>) {
        let m = |(lk, pr): &(Bytes, Option<LockMode>)| lk == k && prev.is_none_or(|p| *pr == p);
        if self.lock_log.last().is_some_and(m) {
            self.lock_log.pop();
        } else {
            for e in self.lock_log.iter_mut().rev() {
                if m(&*e) {
                    e.0 = Bytes::new();
                    if prev.is_some() {
                        break;
                    }
                }
            }
        }
    }
    async fn acquire_and_check(
        &mut self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        lm: &LockManager,
        k: Bytes,
        mode: LockMode,
    ) -> DbResult<()> {
        let prev = self.held_locks.get(&k).copied();
        self.acquire_lock(lm, k.clone(), mode).await?;
        let res = if self.isolation == IsolationLevel::StrictSnapshot
            && !self.write_buffer.contains_key(&k)
        {
            let vis = eng.visible_lsn();
            self.observe_read_ts(vis);
            match sc.get_latest_commit_ts(&k, vis).await {
                Ok(Some(cts)) if cts > self.read_ts => Err(DbError::WriteConflict(format!(
                    "concurrent write committed at lsn {cts} > snapshot {}",
                    self.read_ts
                ))),
                Ok(_) => Ok(()),
                Err(e) => Err(e),
            }
        } else {
            Ok(())
        };
        if let Err(e) = res {
            if prev.is_none_or(|p| p != mode && p != LockMode::Exclusive) {
                self.erase_lock_log(&k, Some(prev));
                let mut rel = Vec::new();
                self.revert_lock_entry(lm, k, prev, &mut rel);
                if !rel.is_empty() {
                    lm.release_all(self.tx_id, &rel);
                }
                self.sync_hints();
            }
            return Err(e);
        }
        Ok(())
    }
    tx_fns! { self;
        fn sync_hints() => if let Some(ref m) = self.meta { m.held_locks_hint.store(self.held_locks.len(), AO::Relaxed); m.staged_writes_hint.store(self.write_buffer.len(), AO::Relaxed); };
        fn find_sp(name: &str) -> DbResult<usize> => { let l = name.to_ascii_lowercase(); self.named_savepoints.iter().rposition(|(n, _)| *n == l).ok_or_else(|| DbError::SavepointNotFound(name.into())) };
        mut async fn stage(chk: Option<(&Arc<dyn StorageEngine>, &TenantScopedStorage)>, lm: &LockManager, k: Bytes, v: Option<Bytes>) -> DbResult<()> => { if self.read_only { return Err(DbError::ReadOnly); } match chk { Some((eng, sc)) => self.acquire_and_check(eng, sc, lm, k.clone(), LockMode::Exclusive).await?, None => self.acquire_lock(lm, k.clone(), LockMode::Exclusive).await? } self.write_buffer.insert(k, v)?; self.sync_hints(); Ok(()) };
        static pub fn new(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration) -> Self => Self::new_internal(tx_id, tenant_id, String::new(), read_ts, isolation, read_only, lock_wait_timeout, 16 << 20, None, true, 0);
        static pub fn new_with_spill(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration, spill_bytes: usize, spill_dir: Option<PathBuf>) -> Self => Self::new_internal(tx_id, tenant_id, String::new(), read_ts, isolation, read_only, lock_wait_timeout, spill_bytes, spill_dir, true, 0);
        pub(crate) fn track(interactive: bool) -> TxTrack => TxTrack(self.tenant_id, self.tx_id, self.read_ts, interactive, self.read_only, self.snap_shard);
        pub(crate) fn is_killed() -> bool => self.meta.as_ref().is_some_and(|m| m.kill_requested.load(AO::Acquire));
        mut pub(crate) fn mark_terminated() => { self.terminated = true; if let Some(ref m) = self.meta { m.terminated.store(true, AO::Release); } };
        mut pub(crate) fn drain_held_locks() -> Vec<Bytes> => { self.lock_log.clear(); self.held_locks.drain().map(|(k, _)| k).collect() };
        mut pub fn touch() => { self.last_active = Instant::now(); if let Some(ref m) = self.meta { m.last_active_ms.store(now_unix_ms(), AO::Release); } };
        pub fn savepoint() -> usize => self.write_buffer.savepoint();
        pub fn lock_savepoint() -> usize => self.lock_log.len();
        pub fn named_savepoint_len() -> usize => self.named_savepoints.len();
        pub fn observe_read_ts(ts: Lsn) => { let _ = self.max_read_lsn.fetch_max(ts, AO::AcqRel); };
        pub fn max_observed_read_ts() -> Lsn => self.max_read_lsn.load(AO::Acquire);
        mut pub fn begin_statement_snapshot(eng: &Arc<dyn StorageEngine>) -> Lsn => { let ts = if self.isolation == IsolationLevel::ReadCommitted { eng.visible_lsn() } else { self.read_ts }; self.stmt_read_ts = Some(ts); self.observe_read_ts(ts); ts };
        mut pub fn clear_statement_snapshot() => { self.stmt_read_ts = None; };
        mut pub fn rollback_to(sp: usize) => { self.write_buffer.rollback_to(sp); self.named_savepoints.retain(|(_, p)| *p <= sp); self.sync_hints(); };
        mut pub fn rollback_statement(write_sp: usize, lock_sp: usize, lm: &LockManager) => { self.rollback_to(write_sp); let mut rel = Vec::new(); while self.lock_log.len() > lock_sp { if let Some((k, prev)) = self.lock_log.pop() { self.revert_lock_entry(lm, k, prev, &mut rel); } } if !rel.is_empty() { lm.release_all(self.tx_id, &rel); } self.sync_hints(); };
        mut pub fn rollback_statement_with_savepoints(wsp: usize, lsp: usize, nsp: usize, lm: &LockManager) => { self.named_savepoints.truncate(nsp); self.rollback_statement(wsp, lsp, lm); };
        mut pub fn set_named_savepoint(name: String) => self.named_savepoints.push((name.to_ascii_lowercase(), self.write_buffer.savepoint()));
        mut pub fn rollback_to_named_savepoint(name: &str) -> DbResult<()> => { let i = self.find_sp(name)?; self.write_buffer.rollback_to(self.named_savepoints[i].1); self.named_savepoints.truncate(i + 1); self.sync_hints(); Ok(()) };
        mut pub fn release_named_savepoint(name: &str) -> DbResult<()> => { let i = self.find_sp(name)?; self.named_savepoints.truncate(i); Ok(()) };
        pub fn effective_read_ts(eng: &Arc<dyn StorageEngine>) -> Lsn => { let ts = self.stmt_read_ts.unwrap_or_else(|| if self.isolation == IsolationLevel::ReadCommitted { eng.visible_lsn() } else { self.read_ts }); self.observe_read_ts(ts); ts };
        pub fn dml_scan_ts(eng: &Arc<dyn StorageEngine>) -> Lsn => { let ts = if self.isolation == IsolationLevel::StrictSnapshot { self.read_ts } else { eng.visible_lsn() }; self.observe_read_ts(ts); ts };
        mut pub fn unlock_provisional(lm: &LockManager, k: &Bytes) => if !self.write_buffer.contains_key(k) && self.held_locks.remove(k).is_some() { self.erase_lock_log(k, None); lm.release_all(self.tx_id, std::slice::from_ref(k)); self.sync_hints(); };
        pub fn into_write_ops() -> DbResult<Vec<WriteOp>> => self.write_buffer.into_write_ops();
        mut pub fn take_write_op_stream() -> WriteOpStream => std::mem::replace(&mut self.write_buffer, TxnWriteBuffer::new(self.tx_id, 16 << 20, None)).into_write_op_stream();
        pub async fn get_at(sc: &TenantScopedStorage, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> => { self.observe_read_ts(ts); if let Some(b) = self.write_buffer.get(k)? { return Ok(b); } sc.get(k, ts).await };
        pub async fn get_snapshot(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, k: &[u8]) -> DbResult<Option<Bytes>> => self.get_at(sc, k, self.effective_read_ts(eng)).await;
        pub async fn scan_at(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> => self.scan_at_ordered(sc, s, e, ts, None, false).await;
        pub async fn scan_at_limit(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: usize) -> DbResult<Vec<(Bytes, Bytes)>> => self.scan_at_ordered(sc, s, e, ts, Some(lim), false).await;
        pub async fn scan_at_ordered(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, rev: bool) -> DbResult<Vec<(Bytes, Bytes)>> => Ok(self.scan_merged(sc, s, e, ts, lim.unwrap_or(usize::MAX), usize::MAX, rev).await?.entries);
        pub async fn scan_at_budgeted(sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> => self.scan_merged(sc, s, e, ts, max_rows, max_bytes, false).await;
        pub async fn scan_snapshot(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, s: &[u8], e: &[u8]) -> DbResult<Vec<(Bytes, Bytes)>> => self.scan_at(sc, s, e, self.effective_read_ts(eng)).await;
        mut pub async fn acquire_lock(lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<()> => { if self.is_killed() { return Err(DbError::TransactionNotFound(self.tx_id.to_string())); } let prev = self.held_locks.get(&k).copied(); if prev.is_some_and(|h| h == LockMode::Exclusive || h == mode) { return Ok(()); } lm.lock_cancellable(self.tx_id, k.clone(), mode, self.lock_wait_timeout, self.meta.as_deref().map(|m| &m.kill_requested)).await?; self.held_locks.insert(k.clone(), mode); self.lock_log.push((k, prev)); self.sync_hints(); Ok(()) };
        mut pub async fn lock_and_get_latest(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<Option<Bytes>> => { self.acquire_and_check(eng, sc, lm, k.clone(), mode).await?; if let Some(b) = self.write_buffer.get(&k)? { return Ok(b); } sc.get(&k, self.dml_scan_ts(eng)).await };
        mut pub async fn lock_and_get_latest_provisional(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<(Option<Bytes>, bool)> => { let newly = !self.held_locks.contains_key(&k) && !self.write_buffer.contains_key(&k); Ok((self.lock_and_get_latest(eng, sc, lm, k, mode).await?, newly)) };
        mut pub async fn put_metadata_unchecked(lm: &LockManager, k: Bytes, v: Bytes) -> DbResult<()> => self.stage(None, lm, k, Some(v)).await;
        mut pub async fn delete_metadata_unchecked(lm: &LockManager, k: Bytes) -> DbResult<()> => self.stage(None, lm, k, None).await;
        mut pub async fn put(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, v: Bytes) -> DbResult<()> => self.stage(Some((eng, sc)), lm, k, Some(v)).await;
        mut pub async fn delete(eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes) -> DbResult<()> => self.stage(Some((eng, sc)), lm, k, None).await;
    }
}
