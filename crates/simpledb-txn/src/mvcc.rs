use std::cmp::Ordering; use std::collections::HashMap; use std::path::PathBuf; use std::sync::Arc; use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomicOrdering}; use std::time::{Duration, Instant};
use bytes::Bytes; use simpledb_common::{DbError, DbResult, IsolationLevel, Lsn, TenantId, TxId, now_unix_ms};
use simpledb_storage::{ScanPage, StorageEngine, TenantScopedStorage, WriteOp, WriteOpStream}; use crate::lock_manager::{LockManager, LockMode};
use crate::write_buf::TxnWriteBuffer;
#[derive(Debug)] pub(crate) struct ActiveTxnMeta {
    pub tx_id: TxId, pub tenant_id: TenantId, pub read_ts: Lsn, pub isolation: IsolationLevel, pub read_only: bool,
    pub created_at: Instant, pub last_active_ms: AtomicU64, pub held_locks_hint: AtomicUsize,
    pub staged_writes_hint: AtomicUsize, pub terminated: AtomicBool, pub kill_requested: AtomicBool,
}
#[derive(Debug)] pub struct Transaction {
    pub tx_id: TxId, pub tenant_id: TenantId, pub read_ts: Lsn, pub isolation: IsolationLevel, pub read_only: bool,
    pub write_buffer: TxnWriteBuffer, pub named_savepoints: Vec<(String, usize)>, pub held_locks: HashMap<Bytes, LockMode>,
    pub lock_log: Vec<(Bytes, Option<LockMode>)>, pub stmt_read_ts: Option<Lsn>, max_read_lsn: AtomicU64,
    pub created_at: Instant, pub last_active: Instant, pub terminated: bool, lock_wait_timeout: Duration,
    pub(crate) meta: Arc<ActiveTxnMeta>, }
pub(crate) fn merge_ordered_kv(base: Vec<(Bytes, Bytes)>, delta: Vec<(Bytes, Option<Bytes>)>, limit: Option<usize>, rev: bool) -> Vec<(Bytes, Bytes)> {
    let mut out = Vec::with_capacity(limit.map_or(base.len() + delta.len(), |l| l.min(base.len() + delta.len())));
    let (mut bi, mut di) = (base.into_iter().peekable(), delta.into_iter().peekable()); while limit.is_none_or(|l| out.len() < l) {
        match (bi.peek(), di.peek()) { (Some((bk, _)), Some((dk, _))) => match if rev { dk.cmp(bk) } else { bk.cmp(dk) } {
            Ordering::Less => out.push(bi.next().unwrap()),
            Ordering::Greater => if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); },
            Ordering::Equal => { bi.next(); if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); } } },
            (Some(_), None) => out.push(bi.next().unwrap()),
            (None, Some(_)) => if let (k, Some(b)) = di.next().unwrap() { out.push((k, b)); }, (None, None) => break, } } out }
impl Transaction {
    pub fn new(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration) -> Self {
        Self::new_with_spill(tx_id, tenant_id, read_ts, isolation, read_only, lock_wait_timeout, 16 << 20, None) }
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_spill(tx_id: TxId, tenant_id: TenantId, read_ts: Lsn, isolation: IsolationLevel, read_only: bool, lock_wait_timeout: Duration, spill_bytes: usize, spill_dir: Option<PathBuf>) -> Self {
        let now = Instant::now();
        let meta = Arc::new(ActiveTxnMeta {
            tx_id, tenant_id, read_ts, isolation, read_only, created_at: now,
            last_active_ms: AtomicU64::new(now_unix_ms()), held_locks_hint: AtomicUsize::new(0),
            staged_writes_hint: AtomicUsize::new(0), terminated: AtomicBool::new(false), kill_requested: AtomicBool::new(false),
        });
        Self { tx_id, tenant_id, read_ts, isolation, read_only, write_buffer: TxnWriteBuffer::new(tx_id, spill_bytes, spill_dir), named_savepoints: Vec::new(), held_locks: HashMap::new(), lock_log: Vec::new(), stmt_read_ts: None, max_read_lsn: AtomicU64::new(read_ts), created_at: now, last_active: now, terminated: false, lock_wait_timeout, meta }
        } pub fn touch(&mut self) { self.last_active = Instant::now(); self.meta.last_active_ms.store(now_unix_ms(), AtomicOrdering::Release); } pub fn savepoint(&self) -> usize { self.write_buffer.savepoint() }
    pub fn lock_savepoint(&self) -> usize { self.lock_log.len() }
    pub fn named_savepoint_len(&self) -> usize { self.named_savepoints.len() }
    #[inline] pub fn observe_read_ts(&self, ts: Lsn) { self.max_read_lsn.fetch_max(ts, AtomicOrdering::AcqRel); }
    #[inline] pub fn max_observed_read_ts(&self) -> Lsn { self.max_read_lsn.load(AtomicOrdering::Acquire) }
    pub fn begin_statement_snapshot(&mut self, eng: &Arc<dyn StorageEngine>) -> Lsn {
        let ts = if self.isolation == IsolationLevel::ReadCommitted { eng.visible_lsn() } else { self.read_ts };
        self.stmt_read_ts = Some(ts); self.observe_read_ts(ts); ts }
    pub fn clear_statement_snapshot(&mut self) { self.stmt_read_ts = None; }
    pub fn rollback_to(&mut self, sp: usize) { self.write_buffer.rollback_to(sp); self.named_savepoints.retain(|(_, pos)| *pos <= sp); }
    pub fn rollback_statement(&mut self, write_sp: usize, lock_sp: usize, lm: &LockManager) {
        self.write_buffer.rollback_to(write_sp);
        self.named_savepoints.retain(|(_, pos)| *pos <= write_sp);
        let mut to_release = Vec::new();
        while self.lock_log.len() > lock_sp {
            let Some((k, prev)) = self.lock_log.pop() else { break; };
            if prev.is_none() && !self.write_buffer.contains_key(&k) && self.held_locks.remove(&k).is_some() { to_release.push(k); }
        }
        if !to_release.is_empty() { lm.release_all(self.tx_id, &to_release); }
        self.meta.held_locks_hint.store(self.held_locks.len(), AtomicOrdering::Relaxed);
        self.meta.staged_writes_hint.store(self.write_buffer.len(), AtomicOrdering::Relaxed); }
    pub fn rollback_statement_with_savepoints(&mut self, write_sp: usize, lock_sp: usize, named_sp_len: usize, lm: &LockManager) {
        self.named_savepoints.truncate(named_sp_len);
        self.rollback_statement(write_sp, lock_sp, lm);
    }
    pub fn set_named_savepoint(&mut self, name: String) {
        let (pos, l) = (self.write_buffer.savepoint(), name.to_ascii_lowercase());
        self.named_savepoints.push((l, pos)); }
    fn find_sp(&self, name: &str) -> DbResult<usize> { let l = name.to_ascii_lowercase(); self.named_savepoints.iter().rposition(|(n, _)| *n == l).ok_or_else(|| DbError::SavepointNotFound(name.into())) }
    pub fn rollback_to_named_savepoint(&mut self, name: &str) -> DbResult<()> { let i = self.find_sp(name)?; self.write_buffer.rollback_to(self.named_savepoints[i].1); self.named_savepoints.truncate(i + 1); Ok(()) }
    pub fn release_named_savepoint(&mut self, name: &str) -> DbResult<()> { let i = self.find_sp(name)?; self.named_savepoints.truncate(i); Ok(()) }
    pub fn effective_read_ts(&self, eng: &Arc<dyn StorageEngine>) -> Lsn {
        let ts = self.stmt_read_ts.unwrap_or_else(|| if self.isolation == IsolationLevel::ReadCommitted { eng.visible_lsn() } else { self.read_ts });
        self.observe_read_ts(ts); ts }
    pub fn dml_scan_ts(&self, eng: &Arc<dyn StorageEngine>) -> Lsn {
        let ts = if self.isolation == IsolationLevel::StrictSnapshot { self.read_ts } else { eng.visible_lsn() };
        self.observe_read_ts(ts); ts }
    pub async fn get_at(&self, sc: &TenantScopedStorage, k: &[u8], ts: Lsn) -> DbResult<Option<Bytes>> {
        self.observe_read_ts(ts);
        if let Some(b) = self.write_buffer.get(k)? { return Ok(b); } sc.get(k, ts).await }
    pub async fn get_snapshot(&self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, k: &[u8]) -> DbResult<Option<Bytes>> { self.get_at(sc, k, self.effective_read_ts(eng)).await }
    pub async fn scan_at(&self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> { self.scan_at_ordered(sc, s, e, ts, None, false).await }
    pub async fn scan_at_limit(&self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: usize) -> DbResult<Vec<(Bytes, Bytes)>> { self.scan_at_ordered(sc, s, e, ts, Some(lim), false).await }
    pub async fn scan_at_ordered(&self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, rev: bool) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.observe_read_ts(ts);
        if s >= e || lim == Some(0) { return Ok(Vec::new()); }
        if self.write_buffer.is_empty() { return sc.scan_ordered(s, e, ts, lim, rev).await; }
        let delta = if rev { self.write_buffer.range_resolved_rev(s, e)? } else { self.write_buffer.range_resolved(s, e)? };
        if delta.is_empty() { return sc.scan_ordered(s, e, ts, lim, rev).await; }
        let dels = delta.iter().filter(|(_, v)| v.is_none()).count();
        let base = sc.scan_ordered(s, e, ts, lim.map(|l| l.saturating_add(dels)), rev).await?; Ok(merge_ordered_kv(base, delta, lim, rev)) }
    pub async fn scan_at_budgeted(&self, sc: &TenantScopedStorage, s: &[u8], e: &[u8], ts: Lsn, max_rows: usize, max_bytes: usize) -> DbResult<ScanPage> {
        self.observe_read_ts(ts);
        if s >= e || max_rows == 0 { return Ok(ScanPage::default()); }
        if self.write_buffer.is_empty() { return sc.scan_budgeted(s, e, ts, max_rows, max_bytes).await; }
        let delta = self.write_buffer.range_resolved(s, e)?;
        if delta.is_empty() { return sc.scan_budgeted(s, e, ts, max_rows, max_bytes).await; }
        let (mut out, mut used_bytes, mut has_more) = (Vec::with_capacity(max_rows.min(1024)), 0usize, false);
        let (mut di, mut cur_start) = (0usize, Bytes::copy_from_slice(s));
        let mut base_done = false;
        let mut base_page: Vec<(Bytes, Bytes)> = Vec::new();
        let mut bi = 0usize;
        let push_or_stop = |k: Bytes, v: Bytes, out: &mut Vec<(Bytes, Bytes)>, used: &mut usize| -> bool {
            let eb = k.len().saturating_add(v.len()).saturating_add(64);
            if !out.is_empty() && (out.len() >= max_rows || used.saturating_add(eb) > max_bytes) {
                return false;
            }
            *used = used.saturating_add(eb);
            out.push((k, v));
            true
        };
        loop {
            if bi >= base_page.len() && !base_done {
                let page = sc.scan_budgeted(&cur_start, e, ts, max_rows, max_bytes).await?;
                if let Some((last_k, _)) = page.entries.last() {
                    let mut next = Vec::with_capacity(last_k.len() + 1);
                    next.extend_from_slice(last_k);
                    next.push(0);
                    cur_start = Bytes::from(next);
                }
                base_done = !page.has_more;
                base_page = page.entries;
                bi = 0;
            }
            match (base_page.get(bi), delta.get(di)) {
                (Some((bk, bv)), Some((dk, dv))) => match bk.cmp(dk) {
                    std::cmp::Ordering::Less => {
                        if !push_or_stop(bk.clone(), bv.clone(), &mut out, &mut used_bytes) { has_more = true; break; }
                        bi += 1;
                    }
                    std::cmp::Ordering::Equal => {
                        if let Some(v) = dv
                            && !push_or_stop(dk.clone(), v.clone(), &mut out, &mut used_bytes)
                        {
                            has_more = true; break;
                        }
                        bi += 1; di += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        if let Some(v) = dv
                            && !push_or_stop(dk.clone(), v.clone(), &mut out, &mut used_bytes)
                        {
                            has_more = true; break;
                        }
                        di += 1;
                    }
                },
                (Some((bk, bv)), None) => {
                    if !push_or_stop(bk.clone(), bv.clone(), &mut out, &mut used_bytes) { has_more = true; break; }
                    bi += 1;
                }
                (None, Some((dk, dv))) => {
                    if let Some(v) = dv
                        && !push_or_stop(dk.clone(), v.clone(), &mut out, &mut used_bytes)
                    {
                        has_more = true; break;
                    }
                    di += 1;
                }
                (None, None) => break,
            }
        }
        Ok(ScanPage { entries: out, has_more })
    }
    pub async fn scan_snapshot(&self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, s: &[u8], e: &[u8]) -> DbResult<Vec<(Bytes, Bytes)>> { self.scan_at(sc, s, e, self.effective_read_ts(eng)).await }
    pub async fn acquire_lock(&mut self, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<()> {
        if self.meta.kill_requested.load(AtomicOrdering::Acquire) { return Err(DbError::TransactionNotFound(self.tx_id.to_string())); }
        let prev = self.held_locks.get(&k).copied();
        if let Some(h) = prev && (h == LockMode::Exclusive || h == mode) { return Ok(()); }
        lm.lock_cancellable(self.tx_id, k.clone(), mode, self.lock_wait_timeout, Some(&self.meta.kill_requested)).await?;
        self.held_locks.insert(k.clone(), mode); self.lock_log.push((k, prev));
        self.meta.held_locks_hint.store(self.held_locks.len(), AtomicOrdering::Relaxed); Ok(()) }
    async fn check_conflict(&self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, k: &[u8]) -> DbResult<()> {
        if self.isolation == IsolationLevel::StrictSnapshot && !self.write_buffer.contains_key(k) {
            let vis = eng.visible_lsn(); self.observe_read_ts(vis);
            if let Some(cts) = sc.get_latest_commit_ts(k, vis).await? && cts > self.read_ts {
                return Err(DbError::WriteConflict(format!("concurrent write committed at lsn {cts} > snapshot {}", self.read_ts)));
            }
        } Ok(()) }
    pub async fn lock_and_get_latest(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<Option<Bytes>> {
        let had_lock = self.held_locks.contains_key(&k);
        self.acquire_lock(lm, k.clone(), mode).await?;
        if let Some(b) = self.write_buffer.get(&k)? { return Ok(b); }
        if let Err(e) = self.check_conflict(eng, sc, &k).await {
            if !had_lock && self.held_locks.remove(&k).is_some() {
                if let Some(pos) = self.lock_log.iter().rposition(|(lk, prev)| lk == &k && prev.is_none()) { self.lock_log.remove(pos); }
                lm.release_all(self.tx_id, std::slice::from_ref(&k));
            }
            return Err(e);
        }
        let vis = eng.visible_lsn(); self.observe_read_ts(vis);
        sc.get(&k, vis).await }
    pub async fn lock_and_get_latest_provisional(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, mode: LockMode) -> DbResult<(Option<Bytes>, bool)> {
        let newly = !self.held_locks.contains_key(&k) && !self.write_buffer.contains_key(&k);
        Ok((self.lock_and_get_latest(eng, sc, lm, k, mode).await?, newly)) }
    pub fn unlock_provisional(&mut self, lm: &LockManager, k: &Bytes) {
        if !self.write_buffer.contains_key(k) && self.held_locks.remove(k).is_some() {
            if let Some(pos) = self.lock_log.iter().rposition(|(lk, prev)| lk == k && prev.is_none()) { self.lock_log.remove(pos); }
            lm.release_all(self.tx_id, std::slice::from_ref(k));
            self.meta.held_locks_hint.store(self.held_locks.len(), AtomicOrdering::Relaxed);
        }
        }
    async fn stage(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, v: Option<Bytes>) -> DbResult<()> {
        if self.read_only { return Err(DbError::ReadOnly); }
        let had_lock = self.held_locks.contains_key(&k);
        self.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?;
        if let Err(e) = self.check_conflict(eng, sc, &k).await {
            if !had_lock && self.held_locks.remove(&k).is_some() {
                if let Some(pos) = self.lock_log.iter().rposition(|(lk, prev)| lk == &k && prev.is_none()) { self.lock_log.remove(pos); }
                lm.release_all(self.tx_id, std::slice::from_ref(&k));
                self.meta.held_locks_hint.store(self.held_locks.len(), AtomicOrdering::Relaxed);
            }
            return Err(e);
        }
        self.write_buffer.insert(k, v)?;
        self.meta.staged_writes_hint.store(self.write_buffer.len(), AtomicOrdering::Relaxed);
        Ok(())
        }
    pub async fn put_metadata_unchecked(&mut self, lm: &LockManager, k: Bytes, v: Bytes) -> DbResult<()> {
        if self.read_only { return Err(DbError::ReadOnly); }
        self.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?;
        self.write_buffer.insert(k, Some(v))?;
        self.meta.staged_writes_hint.store(self.write_buffer.len(), AtomicOrdering::Relaxed);
        Ok(())
    }
    pub async fn delete_metadata_unchecked(&mut self, lm: &LockManager, k: Bytes) -> DbResult<()> {
        if self.read_only { return Err(DbError::ReadOnly); }
        self.acquire_lock(lm, k.clone(), LockMode::Exclusive).await?;
        self.write_buffer.insert(k, None)?;
        self.meta.staged_writes_hint.store(self.write_buffer.len(), AtomicOrdering::Relaxed);
        Ok(())
    }
    pub async fn put(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes, v: Bytes) -> DbResult<()> { self.stage(eng, sc, lm, k, Some(v)).await }
    pub async fn delete(&mut self, eng: &Arc<dyn StorageEngine>, sc: &TenantScopedStorage, lm: &LockManager, k: Bytes) -> DbResult<()> { self.stage(eng, sc, lm, k, None).await }
    pub fn into_write_ops(&self) -> DbResult<Vec<WriteOp>> { self.write_buffer.into_write_ops() }
    pub fn take_write_op_stream(&mut self) -> WriteOpStream {
        let empty = TxnWriteBuffer::new(self.tx_id, 16 << 20, None);
        std::mem::replace(&mut self.write_buffer, empty).into_write_op_stream() } }
