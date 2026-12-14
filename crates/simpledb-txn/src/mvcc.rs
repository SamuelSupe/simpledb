use crate::lock_manager::{LockManager, LockMode};
use crate::write_buf::TxnWriteBuffer;
use bytes::Bytes;
use simpledb_common::{DbError, DbResult, IsolationLevel, Lsn, TenantId, TxId, now_unix_ms};
use simpledb_storage::{ScanPage, StorageEngine, TenantScopedStorage, WriteOp, WriteOpStream};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub(crate) struct ActiveTxnMeta {
    pub tx_id: TxId,
    pub tenant_id: TenantId,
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
    pub(crate) on_drop: Option<Box<dyn FnOnce(Vec<Bytes>) + Send + Sync>>,
}
impl std::fmt::Debug for EphemeralCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EphemeralCleanup")
    }
}

#[derive(Debug)]
pub struct Transaction {
    pub tx_id: TxId,
    pub tenant_id: TenantId,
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
    pub(crate) meta: Arc<ActiveTxnMeta>,
    pub(crate) auto_cleanup: Option<EphemeralCleanup>,
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if let Some(mut c) = self.auto_cleanup.take()
            && let Some(cb) = c.on_drop.take()
        {
            cb(self.drain_held_locks());
        }
    }
}

impl Transaction {
    pub fn new(
        tx_id: TxId,
        tenant_id: TenantId,
        read_ts: Lsn,
        isolation: IsolationLevel,
        read_only: bool,
        lock_wait_timeout: Duration,
    ) -> Self {
        Self::new_with_spill(
            tx_id,
            tenant_id,
            read_ts,
            isolation,
            read_only,
            lock_wait_timeout,
            16 << 20,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_spill(
        tx_id: TxId,
        tenant_id: TenantId,
        read_ts: Lsn,
        isolation: IsolationLevel,
        read_only: bool,
        lock_wait_timeout: Duration,
        spill_bytes: usize,
        spill_dir: Option<PathBuf>,
    ) -> Self {
        let now = Instant::now();
        let meta = Arc::new(ActiveTxnMeta {
            tx_id,
            tenant_id,
            read_ts,
            isolation,
            read_only,
            created_at: now,
            last_active_ms: AtomicU64::new(now_unix_ms()),
            held_locks_hint: AtomicUsize::new(0),
            staged_writes_hint: AtomicUsize::new(0),
            terminated: AtomicBool::new(false),
            kill_requested: AtomicBool::new(false),
        });
        Self {
            tx_id,
            tenant_id,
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
            meta,
            auto_cleanup: None,
        }
    }

    pub(crate) fn drain_held_locks(&mut self) -> Vec<Bytes> {
        self.lock_log.clear();
        self.held_locks.drain().map(|(k, _)| k).collect()
    }

    #[inline]
    fn sync_hints(&self) {
        self.meta
            .held_locks_hint
            .store(self.held_locks.len(), AtomicOrdering::Relaxed);
        self.meta
            .staged_writes_hint
            .store(self.write_buffer.len(), AtomicOrdering::Relaxed);
    }

    pub fn touch(&mut self) {
        self.last_active = Instant::now();
        self.meta
            .last_active_ms
            .store(now_unix_ms(), AtomicOrdering::Release);
    }
    pub fn savepoint(&self) -> usize {
        self.write_buffer.savepoint()
    }
    pub fn lock_savepoint(&self) -> usize {
        self.lock_log.len()
    }
    pub fn named_savepoint_len(&self) -> usize {
        self.named_savepoints.len()
    }
    #[inline]
    pub fn observe_read_ts(&self, ts: Lsn) {
        self.max_read_lsn.fetch_max(ts, AtomicOrdering::AcqRel);
    }
    #[inline]
    pub fn max_observed_read_ts(&self) -> Lsn {
        self.max_read_lsn.load(AtomicOrdering::Acquire)
    }

    pub fn begin_statement_snapshot(&mut self, eng: &Arc<dyn StorageEngine>) -> Lsn {
        let ts = if self.isolation == IsolationLevel::ReadCommitted {
            eng.visible_lsn()
        } else {
            self.read_ts
        };
        self.stmt_read_ts = Some(ts);
        self.observe_read_ts(ts);
        ts
    }
    pub fn clear_statement_snapshot(&mut self) {
        self.stmt_read_ts = None;
    }
    pub fn rollback_to(&mut self, sp: usize) {
        self.write_buffer.rollback_to(sp);
        self.named_savepoints.retain(|(_, pos)| *pos <= sp);
        self.sync_hints();
    }

    fn revert_lock_entry(
        &mut self,
        lm: &LockManager,
        k: Bytes,
        prev: Option<LockMode>,
        to_release: &mut Vec<Bytes>,
    ) {
        if k.is_empty() || self.write_buffer.contains_key(&k) {
            return;
        }
        match prev {
            None => {
                if self.held_locks.remove(&k).is_some() {
                    to_release.push(k);
                }
            }
            Some(pm) => {
                if self.held_locks.get(&k).copied() != Some(pm) {
                    self.held_locks.insert(k.clone(), pm);
                    lm.downgrade(self.tx_id, &k, pm);
                }
            }
        }
    }

    pub fn rollback_statement(&mut self, write_sp: usize, lock_sp: usize, lm: &LockManager) {
        self.write_buffer.rollback_to(write_sp);
        self.named_savepoints.retain(|(_, pos)| *pos <= write_sp);
        let mut to_release = Vec::new();
        while self.lock_log.len() > lock_sp {
            if let Some((k, prev)) = self.lock_log.pop() {
                self.revert_lock_entry(lm, k, prev, &mut to_release);
            }
        }
        if !to_release.is_empty() {
            lm.release_all(self.tx_id, &to_release);
        }
        self.sync_hints();
    }

    pub fn rollback_statement_with_savepoints(
        &mut self,
        write_sp: usize,
        lock_sp: usize,
        named_sp_len: usize,
        lm: &LockManager,
    ) {
        self.named_savepoints.truncate(named_sp_len);
        self.rollback_statement(write_sp, lock_sp, lm);
    }
    pub fn set_named_savepoint(&mut self, name: String) {
        let pos = self.write_buffer.savepoint();
        self.named_savepoints.push((name.to_ascii_lowercase(), pos));
    }
    fn find_sp(&self, name: &str) -> DbResult<usize> {
        let l = name.to_ascii_lowercase();
        self.named_savepoints
            .iter()
            .rposition(|(n, _)| *n == l)
            .ok_or_else(|| DbError::SavepointNotFound(name.into()))
    }
    pub fn rollback_to_named_savepoint(&mut self, name: &str) -> DbResult<()> {
        let i = self.find_sp(name)?;
        self.write_buffer.rollback_to(self.named_savepoints[i].1);
        self.named_savepoints.truncate(i + 1);
        self.sync_hints();
        Ok(())
    }
    pub fn release_named_savepoint(&mut self, name: &str) -> DbResult<()> {
        let i = self.find_sp(name)?;
        self.named_savepoints.truncate(i);
        Ok(())
    }

    pub fn effective_read_ts(&self, eng: &Arc<dyn StorageEngine>) -> Lsn {
        let ts = self.stmt_read_ts.unwrap_or_else(|| {
            if self.isolation == IsolationLevel::ReadCommitted {
                eng.visible_lsn()
            } else {
                self.read_ts
            }
        });
        self.observe_read_ts(ts);
        ts
    }
    pub fn dml_scan_ts(&self, eng: &Arc<dyn StorageEngine>) -> Lsn {
        let ts = if self.isolation == IsolationLevel::StrictSnapshot {
            self.read_ts
        } else {
            eng.visible_lsn()
        };
        self.observe_read_ts(ts);
        ts
    }

    pub async fn get_at(
        &self,
        sc: &TenantScopedStorage,
        k: &[u8],
        ts: Lsn,
    ) -> DbResult<Option<Bytes>> {
        self.observe_read_ts(ts);
        if let Some(b) = self.write_buffer.get(k)? {
            return Ok(b);
        }
        sc.get(k, ts).await
    }
    pub async fn get_snapshot(
        &self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        k: &[u8],
    ) -> DbResult<Option<Bytes>> {
        self.get_at(sc, k, self.effective_read_ts(eng)).await
    }
    pub async fn scan_at(
        &self,
        sc: &TenantScopedStorage,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.scan_at_ordered(sc, s, e, ts, None, false).await
    }
    pub async fn scan_at_limit(
        &self,
        sc: &TenantScopedStorage,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        lim: usize,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.scan_at_ordered(sc, s, e, ts, Some(lim), false).await
    }

    pub async fn scan_at_ordered(
        &self,
        sc: &TenantScopedStorage,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        lim: Option<usize>,
        rev: bool,
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.observe_read_ts(ts);
        if s >= e || lim == Some(0) {
            return Ok(Vec::new());
        }
        if self.write_buffer.is_empty() {
            return sc.scan_ordered(s, e, ts, lim, rev).await;
        }
        let raw_it: Box<dyn Iterator<Item = (&Bytes, &crate::write_buf::WriteSlot)> + Send + '_> =
            if rev {
                Box::new(self.write_buffer.range_raw(s, e).rev())
            } else {
                Box::new(self.write_buffer.range_raw(s, e))
            };
        let mut di = raw_it.peekable();
        if di.peek().is_none() {
            return sc.scan_ordered(s, e, ts, lim, rev).await;
        }
        // PERF-6: for forward limited scans, delegate to paged merge to avoid O(dels) full materialization.
        if !rev && let Some(l) = lim {
            return Ok(self
                .scan_at_budgeted(sc, s, e, ts, l, usize::MAX)
                .await?
                .entries);
        }
        let dels = if lim.is_some() {
            self.write_buffer
                .range_raw(s, e)
                .filter(|(_, v)| matches!(v, crate::write_buf::WriteSlot::Inline(None)))
                .count()
        } else {
            0
        };
        let base = sc
            .scan_ordered(s, e, ts, lim.map(|l| l.saturating_add(dels)), rev)
            .await?;
        let mut out = Vec::with_capacity(lim.map_or(base.len() + 16, |l| l.min(base.len() + 64)));
        let mut bi = base.into_iter().peekable();
        while lim.is_none_or(|l| out.len() < l) {
            match (bi.peek(), di.peek()) {
                (Some((bk, _)), Some((dk, _))) => {
                    match if rev { (*dk).cmp(bk) } else { bk.cmp(*dk) } {
                        Ordering::Less => out.push(bi.next().unwrap()),
                        ord => {
                            if ord == Ordering::Equal {
                                bi.next();
                            }
                            let (k, sl) = di.next().unwrap();
                            if let Some(v) = self.write_buffer.read_slot(sl)? {
                                out.push((k.clone(), v));
                            }
                        }
                    }
                }
                (Some(_), None) => out.push(bi.next().unwrap()),
                (None, Some(_)) => {
                    let (k, sl) = di.next().unwrap();
                    if let Some(v) = self.write_buffer.read_slot(sl)? {
                        out.push((k.clone(), v));
                    }
                }
                (None, None) => break,
            }
        }
        Ok(out)
    }

    pub async fn scan_at_budgeted(
        &self,
        sc: &TenantScopedStorage,
        s: &[u8],
        e: &[u8],
        ts: Lsn,
        max_rows: usize,
        max_bytes: usize,
    ) -> DbResult<ScanPage> {
        self.observe_read_ts(ts);
        if s >= e || max_rows == 0 {
            return Ok(ScanPage::default());
        }
        if self.write_buffer.is_empty() {
            return sc.scan_budgeted(s, e, ts, max_rows, max_bytes).await;
        }
        let mut di = self.write_buffer.range_raw(s, e).peekable();
        if di.peek().is_none() {
            return sc.scan_budgeted(s, e, ts, max_rows, max_bytes).await;
        }
        let (mut out, mut used, mut has_more, mut cur_start, mut base_done, mut base_page, mut bi) = (
            Vec::with_capacity(max_rows.min(1024)),
            0usize,
            false,
            Bytes::copy_from_slice(s),
            false,
            Vec::new(),
            0usize,
        );
        let push = |k: Bytes, v: Bytes, out: &mut Vec<(Bytes, Bytes)>, used: &mut usize| -> bool {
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
                let page = sc
                    .scan_budgeted(&cur_start, e, ts, max_rows, max_bytes)
                    .await?;
                if let Some((lk, _)) = page.entries.last() {
                    let mut n = Vec::with_capacity(lk.len() + 1);
                    n.extend_from_slice(lk);
                    n.push(0);
                    cur_start = Bytes::from(n);
                }
                base_done = !page.has_more;
                base_page = page.entries;
                bi = 0;
            }
            match (base_page.get(bi), di.peek().copied()) {
                (Some((bk, bv)), Some((dk, dsl))) => match bk.cmp(dk) {
                    Ordering::Less => {
                        if !push(bk.clone(), bv.clone(), &mut out, &mut used) {
                            has_more = true;
                            break;
                        }
                        bi += 1;
                    }
                    ord => {
                        if let Some(v) = self.write_buffer.read_slot(dsl)?
                            && !push(dk.clone(), v, &mut out, &mut used)
                        {
                            has_more = true;
                            break;
                        }
                        if ord == Ordering::Equal {
                            bi += 1;
                        }
                        di.next();
                    }
                },
                (Some((bk, bv)), None) => {
                    if !push(bk.clone(), bv.clone(), &mut out, &mut used) {
                        has_more = true;
                        break;
                    }
                    bi += 1;
                }
                (None, Some((dk, dsl))) => {
                    if let Some(v) = self.write_buffer.read_slot(dsl)?
                        && !push(dk.clone(), v, &mut out, &mut used)
                    {
                        has_more = true;
                        break;
                    }
                    di.next();
                }
                (None, None) => break,
            }
        }
        Ok(ScanPage {
            entries: out,
            has_more,
        })
    }

    pub async fn scan_snapshot(
        &self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        s: &[u8],
        e: &[u8],
    ) -> DbResult<Vec<(Bytes, Bytes)>> {
        self.scan_at(sc, s, e, self.effective_read_ts(eng)).await
    }

    pub async fn acquire_lock(
        &mut self,
        lm: &LockManager,
        k: Bytes,
        mode: LockMode,
    ) -> DbResult<()> {
        if self.meta.kill_requested.load(AtomicOrdering::Acquire) {
            return Err(DbError::TransactionNotFound(self.tx_id.to_string()));
        }
        let prev = self.held_locks.get(&k).copied();
        if prev.is_some_and(|h| h == LockMode::Exclusive || h == mode) {
            return Ok(());
        }
        lm.lock_cancellable(
            self.tx_id,
            k.clone(),
            mode,
            self.lock_wait_timeout,
            Some(&self.meta.kill_requested),
        )
        .await?;
        self.held_locks.insert(k.clone(), mode);
        self.lock_log.push((k, prev));
        self.sync_hints();
        Ok(())
    }

    async fn check_conflict(
        &self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        k: &[u8],
    ) -> DbResult<()> {
        if self.isolation == IsolationLevel::StrictSnapshot && !self.write_buffer.contains_key(k) {
            let vis = eng.visible_lsn();
            self.observe_read_ts(vis);
            if let Some(cts) = sc.get_latest_commit_ts(k, vis).await?
                && cts > self.read_ts
            {
                return Err(DbError::WriteConflict(format!(
                    "concurrent write committed at lsn {cts} > snapshot {}",
                    self.read_ts
                )));
            }
        }
        Ok(())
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
        if let Err(e) = self.check_conflict(eng, sc, &k).await {
            if prev.is_none_or(|p| p != mode && p != LockMode::Exclusive) {
                // BUG-58: pop the just-pushed tail entry in O(1) without shifting earlier lock_sp indices.
                if self
                    .lock_log
                    .last()
                    .is_some_and(|(lk, pr)| lk == &k && *pr == prev)
                {
                    self.lock_log.pop();
                } else if let Some(slot) = self
                    .lock_log
                    .iter_mut()
                    .rev()
                    .find(|(lk, pr)| lk == &k && *pr == prev)
                {
                    slot.0 = Bytes::new();
                }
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

    pub async fn lock_and_get_latest(
        &mut self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        lm: &LockManager,
        k: Bytes,
        mode: LockMode,
    ) -> DbResult<Option<Bytes>> {
        self.acquire_and_check(eng, sc, lm, k.clone(), mode).await?;
        if let Some(b) = self.write_buffer.get(&k)? {
            return Ok(b);
        }
        let read_ts = if self.isolation == IsolationLevel::StrictSnapshot {
            self.read_ts
        } else {
            let vis = eng.visible_lsn();
            self.observe_read_ts(vis);
            vis
        };
        sc.get(&k, read_ts).await
    }

    pub async fn lock_and_get_latest_provisional(
        &mut self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        lm: &LockManager,
        k: Bytes,
        mode: LockMode,
    ) -> DbResult<(Option<Bytes>, bool)> {
        let newly = !self.held_locks.contains_key(&k) && !self.write_buffer.contains_key(&k);
        Ok((self.lock_and_get_latest(eng, sc, lm, k, mode).await?, newly))
    }

    // BUG-58 + PERF-1 (R2-03): O(1) tail-pop & non-shifting tombstone eliminate O(N^2) retain and lock_sp drift.
    pub fn unlock_provisional(&mut self, lm: &LockManager, k: &Bytes) {
        if !self.write_buffer.contains_key(k) && self.held_locks.remove(k).is_some() {
            if self.lock_log.last().is_some_and(|(lk, _)| lk == k) {
                self.lock_log.pop();
            } else {
                for (lk, _) in self.lock_log.iter_mut().rev() {
                    if lk == k {
                        *lk = Bytes::new();
                    }
                }
            }
            lm.release_all(self.tx_id, std::slice::from_ref(k));
            self.sync_hints();
        }
    }

    async fn stage(
        &mut self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        lm: &LockManager,
        k: Bytes,
        v: Option<Bytes>,
    ) -> DbResult<()> {
        if self.read_only {
            return Err(DbError::ReadOnly);
        }
        self.acquire_and_check(eng, sc, lm, k.clone(), LockMode::Exclusive)
            .await?;
        self.write_buffer.insert(k, v)?;
        self.sync_hints();
        Ok(())
    }

    async fn stage_unchecked(
        &mut self,
        lm: &LockManager,
        k: Bytes,
        v: Option<Bytes>,
    ) -> DbResult<()> {
        if self.read_only {
            return Err(DbError::ReadOnly);
        }
        self.acquire_lock(lm, k.clone(), LockMode::Exclusive)
            .await?;
        self.write_buffer.insert(k, v)?;
        self.sync_hints();
        Ok(())
    }

    pub async fn put_metadata_unchecked(
        &mut self,
        lm: &LockManager,
        k: Bytes,
        v: Bytes,
    ) -> DbResult<()> {
        self.stage_unchecked(lm, k, Some(v)).await
    }
    pub async fn delete_metadata_unchecked(&mut self, lm: &LockManager, k: Bytes) -> DbResult<()> {
        self.stage_unchecked(lm, k, None).await
    }
    pub async fn put(
        &mut self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        lm: &LockManager,
        k: Bytes,
        v: Bytes,
    ) -> DbResult<()> {
        self.stage(eng, sc, lm, k, Some(v)).await
    }
    pub async fn delete(
        &mut self,
        eng: &Arc<dyn StorageEngine>,
        sc: &TenantScopedStorage,
        lm: &LockManager,
        k: Bytes,
    ) -> DbResult<()> {
        self.stage(eng, sc, lm, k, None).await
    }
    pub fn into_write_ops(&self) -> DbResult<Vec<WriteOp>> {
        self.write_buffer.into_write_ops()
    }
    pub fn take_write_op_stream(&mut self) -> WriteOpStream {
        std::mem::replace(
            &mut self.write_buffer,
            TxnWriteBuffer::new(self.tx_id, 16 << 20, None),
        )
        .into_write_op_stream()
    }
}
