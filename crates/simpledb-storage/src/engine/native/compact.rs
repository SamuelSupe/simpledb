//! A single sorted run per level. Merge a bounded L0 prefix and carry
//! through occupied levels. Keep all versions above the GC barrier and
//! the newest version at or below it, including deletion markers.
//! Merge I/O and pinning happen outside apply. Only the Manifest swap is
//! replicated, with a digest of the exact inputs (including object versions).
use super::*;
use crate::compaction::CompactionIoLimiter;
use crate::sstable::{HeapMerger, ParallelSstBuilder, SstCompression, push_clipped_sst_sources};
use simpledb_common::codec::{cmp_internal_key, decode_mvcc_key};

const MAX_FAN_IN: usize = 32;

#[inline]
fn run_target_bytes(level: u8) -> usize {
    match level {
        0 => 16 << 20,
        1 => 32 << 20,
        _ => 64 << 20,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Compact {
    parent: u64,
    l0: u32,
    level: u8,
    inputs: [u8; 32],
    pub(super) files: Vec<(Sm, ObjectVersion)>,
}

/// Extra accounting for a merge that actually pruned obsolete history.
/// Existing lossless compaction records keep their original wire format.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pruned {
    through: u64,
    count: u64,
    min_ts: u64,
    max_ts: u64,
    tenants: BTreeMap<Tid, u64>,
}
impl Pruned {
    fn new(through: u64) -> Self {
        Self {
            through,
            count: 0,
            min_ts: u64::MAX,
            max_ts: 0,
            tenants: Default::default(),
        }
    }
    fn record(&mut self, uk: &[u8], ts: u64, value: &Ev) -> R<()> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| reject("version count overflow"))?;
        self.min_ts = self.min_ts.min(ts);
        self.max_ts = self.max_ts.max(ts);
        if let Some((tid, n)) = crate::memtable::tenant_data_entry_bytes(uk, value) {
            let v = self.tenants.entry(tid).or_default();
            *v = v
                .checked_add(n)
                .ok_or_else(|| reject("version bytes overflow"))?;
        } else if let Some(tid) = simpledb_common::codec::extract_tenant_id(uk) {
            // Mirror `SstBuilder::add`: tombstones & non-data tenant keys still register
            // `(tid, 0)` in `sst.tenant_bytes`, so dropping a tenant's final dead entry must
            // record `(tid, 0)` here to preserve `before.tenants == after.tenants`.
            self.tenants.entry(tid).or_default();
        }
        Ok(())
    }
    fn verify_with_dropped(
        &self,
        cur: &Frontier,
        after: &mut Totals,
        dropped_reclaimed: bool,
    ) -> R<()> {
        let ts_exceeds = if dropped_reclaimed {
            self.max_ts > self.through || self.max_ts >= cur.gc
        } else {
            self.max_ts >= self.through
        };
        if self.through > cur.gc.min(cur.visible_ts)
            || self.count == 0
            || self.min_ts > self.max_ts
            || ts_exceeds
        {
            return Err(reject("unsafe compaction GC boundary"));
        }
        after.count = after
            .count
            .checked_add(self.count)
            .ok_or_else(|| reject("version count overflow"))?;
        after.min_ts = if dropped_reclaimed {
            Some(after.min_ts.map_or(self.min_ts, |ts| ts.min(self.min_ts)))
        } else {
            after.min_ts.map(|ts| ts.min(self.min_ts))
        };
        if dropped_reclaimed {
            after.max_ts = after.max_ts.max(self.max_ts);
        }
        for (t, n) in &self.tenants {
            // Allow bottom-level tombstone GC and dropped-tenant reclamation to drop even the
            // last dead entry of a tenant while strictly preserving conservation-of-bytes
            // (`before.tenants == after.tenants`).
            let v = after.tenants.entry(*t).or_default();
            *v = v
                .checked_add(*n)
                .ok_or_else(|| reject("version bytes overflow"))?;
        }
        Ok(())
    }
    #[cfg(test)]
    fn verify(&self, cur: &Frontier, after: &mut Totals) -> R<()> {
        self.verify_with_dropped(cur, after, false)
    }
}

#[derive(Default, PartialEq, Eq)]
struct Totals {
    count: u64,
    tenants: BTreeMap<Tid, u64>,
    min_key: Option<B>,
    max_key: Option<B>,
    min_ts: Option<u64>,
    max_ts: u64,
}

impl Totals {
    fn add(&mut self, sst: &Sm) -> R<()> {
        if sst.entry_count == 0 || sst.min_user_key > sst.max_user_key || sst.min_ts > sst.max_ts {
            return Err(reject("invalid compaction file bounds"));
        }
        self.count = self
            .count
            .checked_add(sst.entry_count)
            .ok_or_else(|| reject("compaction count overflow"))?;
        for (&t, &n) in &sst.tenant_bytes {
            let counter = self.tenants.entry(t).or_default();
            *counter = counter
                .checked_add(n)
                .ok_or_else(|| reject("compaction tenant bytes overflow"))?;
        }
        if self.min_key.as_ref().is_none_or(|k| k > &sst.min_user_key) {
            self.min_key = Some(sst.min_user_key.clone());
        }
        if self.max_key.as_ref().is_none_or(|k| k < &sst.max_user_key) {
            self.max_key = Some(sst.max_user_key.clone());
        }
        self.min_ts = Some(self.min_ts.unwrap_or(u64::MAX).min(sst.min_ts));
        self.max_ts = self.max_ts.max(sst.max_ts);
        Ok(())
    }
}

impl Compact {
    fn inputs_with_drop<'a>(
        &self,
        m: &'a Mf,
        allow_small_l0: bool,
    ) -> R<impl Iterator<Item = &'a Sm>> {
        let min_l0 = if allow_small_l0 { 0 } else { 2 };
        if self.parent > m.manifest_id
            || self.level == 0
            || self.level > 32
            || !(min_l0..=MAX_FAN_IN).contains(&(self.l0 as usize))
            || (self.l0 as usize) > m.l0_ssts.len()
            || !m.sst_clips.is_empty()
        {
            return Err(reject("invalid compaction extent"));
        }
        Ok(m.l0_ssts
            .iter()
            .take(self.l0 as usize)
            .chain(m.levels.iter().take(self.level as usize).flatten()))
    }

    fn identify_with_drop(&self, m: &Mf, state: &State, allow_small_l0: bool) -> R<[u8; 32]> {
        let mut h = Sha256::new();
        h.update(self.l0.to_be_bytes());
        h.update([self.level]);
        for sst in self.inputs_with_drop(m, allow_small_l0)? {
            let version = state
                .objects
                .get(&sst.path)
                .ok_or_else(|| reject("missing compaction input"))?;
            h.update(bincode::serialize(&(sst, version)).map_err(int_err)?);
        }
        Ok(h.finalize().into())
    }
}

fn has_reclaimable_dropped_tenant(m: &Mf, cur: &Frontier) -> Option<usize> {
    let through = cur.gc.min(cur.visible_ts);
    if through == 0 || cur.gc == 0 || m.dropped_tenants.is_empty() {
        return None;
    }
    let matches_drop = |s: &Sm| {
        m.dropped_tenants.iter().any(|(&t, &d)| {
            d < cur.gc && d <= through && crate::compaction::sst_may_contain_tenant(s, t)
        })
    };
    let mut deepest: Option<usize> = None;
    if m.l0_ssts.iter().any(matches_drop) {
        deepest = Some(1);
    }
    for (idx, run) in m.levels.iter().enumerate() {
        if run.iter().any(matches_drop) {
            deepest = Some((idx + 1).min(32));
        }
    }
    deepest
}

impl DataMachine {
    pub fn needs_compaction(&self) -> bool {
        let a = self.active.read();
        let g = a.core.state.read();
        g.2.l0_ssts.len() >= a.core.cfg.l0_compaction_trigger.clamp(2, MAX_FAN_IN)
            || has_reclaimable_dropped_tenant(&g.2, &a.state.cursor).is_some()
    }

    /// The pin callback must durably reserve each output in M before the
    /// conditional upload. At most one pending output file is held in memory.
    pub async fn plan_compaction<F, Fut>(
        &self,
        limiter: &CompactionIoLimiter,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
        pin: F,
    ) -> R<Option<Action>>
    where
        F: Fn(Uuid, ObjectVersion) -> Fut + Send + Sync,
        Fut: std::future::Future<Output = R<()>> + Send,
    {
        let (core, m, mut plan, mut pruned, gc_floor, allow_small_l0) = {
            let a = self.active.read();
            let m = a.core.state.read().2.clone();
            let cur = &a.state.cursor;
            let width = a.core.cfg.l0_compaction_trigger.clamp(2, MAX_FAN_IN);
            let available = m.l0_ssts.len().min(MAX_FAN_IN);
            let drop_deepest = has_reclaimable_dropped_tenant(&m, cur);
            let (l0, level, allow_small_l0) = if available >= width {
                let mut l0 = width;
                let mut level = 1usize;
                while l0 * 2 <= available {
                    l0 *= 2;
                    level += 1;
                }
                while m.levels.get(level - 1).is_some_and(|v| !v.is_empty()) {
                    level += 1;
                }
                if let Some(d) = drop_deepest {
                    level = level.max(d);
                }
                (l0, level, false)
            } else if let Some(d) = drop_deepest {
                (available, d.max(1), true)
            } else {
                return Ok(None);
            };
            let mut plan = Compact {
                parent: m.manifest_id,
                l0: l0 as u32,
                level: u8::try_from(level.min(32)).map_err(int_err)?,
                inputs: [0; 32],
                files: Vec::new(),
            };
            plan.inputs = plan.identify_with_drop(&m, &a.state, allow_small_l0)?;
            (
                a.core.clone(),
                m,
                plan,
                Pruned::new(cur.gc.min(cur.visible_ts)),
                cur.gc,
                allow_small_l0,
            )
        };
        let cfg = &core.cfg;
        let mut sources = Vec::new();
        let small = cfg.sst_small_whole_read_bytes;
        push_clipped_sst_sources(
            &mut sources,
            &core.store,
            &core.cache,
            small,
            &m.l0_ssts[..plan.l0 as usize],
            &m.sst_clips,
            false,
        )
        .await?;
        for run in m.levels.iter().take(plan.level as usize) {
            if run
                .windows(2)
                .any(|s| s[0].max_user_key >= s[1].min_user_key)
            {
                return Err(cor("unsorted compaction run"));
            }
            push_clipped_sst_sources(
                &mut sources,
                &core.store,
                &core.cache,
                small,
                run,
                &m.sst_clips,
                true,
            )
            .await?;
        }
        let is_bottom_level = m
            .levels
            .iter()
            .skip(plan.level as usize)
            .all(|run| run.is_empty());
        let mut input_min_key: Option<B> = None;
        let mut input_max_key: Option<B> = None;
        let mut input_max_ts = 0u64;
        for sst in m
            .l0_ssts
            .iter()
            .take(plan.l0 as usize)
            .chain(m.levels.iter().take(plan.level as usize).flatten())
        {
            if input_min_key.as_ref().is_none_or(|k| k > &sst.min_user_key) {
                input_min_key = Some(sst.min_user_key.clone());
            }
            if input_max_key.as_ref().is_none_or(|k| k < &sst.max_user_key) {
                input_max_key = Some(sst.max_user_key.clone());
            }
            input_max_ts = input_max_ts.max(sst.max_ts);
        }
        let mut merge = HeapMerger::new(sources).await?;
        let target_file_bytes = run_target_bytes(plan.level);
        let max_single_key_buf = target_file_bytes.saturating_mul(2).max(64 << 20);
        let builder = || {
            ParallelSstBuilder::with_options(
                cfg.sst_block_size_bytes,
                cfg.bloom_bits_per_key,
                SstCompression::Zstd(1),
                true,
            )
        };
        let mut out = builder();
        let mut last: Option<B> = None;
        let mut have_floor = false;
        let mut pending_upload: Option<tokio::task::JoinHandle<R<(Sm, ObjectVersion)>>> = None;
        loop {
            let next = merge.pop();
            if merge.3 >= 256 << 10 || next.is_none() {
                if cancelled() {
                    if let Some(h) = pending_upload.take() {
                        h.abort();
                    }
                    return Err(E::WriterFenced);
                }
                limiter
                    .throttle(std::mem::take(&mut merge.3), cancelled)
                    .await;
                tokio::task::yield_now().await;
            }
            let (new_key, table_changed) = match (&last, &next) {
                (Some(prev), Some((ik, _, _))) => {
                    if !cmp_internal_key(prev, ik).is_lt() {
                        return Err(cor("unordered compaction inputs"));
                    }
                    let prev_uk = decode_mvcc_key(prev)?.0;
                    let next_uk = decode_mvcc_key(ik)?.0;
                    let nk = prev_uk != next_uk;
                    let tc = nk
                        && out.estimated_compressed_bytes() >= target_file_bytes / 4
                        && !crate::compaction::same_table_prefix(Some(prev_uk), next_uk);
                    (nk, tc)
                }
                _ => (true, false),
            };
            if !out.is_empty()
                && (next.is_none()
                    || (new_key
                        && (out.estimated_compressed_bytes() >= target_file_bytes
                            || table_changed)))
            {
                if let Some(h) = pending_upload.take() {
                    let uploaded = h
                        .await
                        .map_err(|e| int_err(format!("compaction upload task panicked: {e}")))??;
                    plan.files.push(uploaded);
                }
                let full = std::mem::replace(&mut out, builder());
                let (built, digest) = full.finish_with_sha256().await?;
                let (sst, v, data) = self.make_sst_with_digest("compact_", plan.level, built, digest);
                if cancelled() {
                    return Err(E::WriterFenced);
                }
                pin(flush::owner(&sst)?, v.clone()).await?;
                limiter.throttle(v.bytes, cancelled).await;
                if cancelled() {
                    return Err(E::WriterFenced);
                }
                if next.is_some() {
                    // Wave 5C.2: Overlap S3 SST upload with building the next compacted SST!
                    let core_c = core.clone();
                    pending_upload = Some(tokio::spawn(async move {
                        flush::upload_sst(&core_c, &sst, &v, &data, false, true).await?;
                        Ok((sst, v))
                    }));
                } else {
                    flush::upload_sst(&core, &sst, &v, &data, false, true).await?;
                    plan.files.push((sst, v));
                }
            }
            let Some((key, value, i)) = next else {
                break;
            };
            if out.estimated_compressed_bytes() > max_single_key_buf {
                if let Some(h) = pending_upload.take() {
                    h.abort();
                }
                return Err(E::ServerBusy("one key exceeds compaction buffer".into()));
            }
            if new_key {
                have_floor = false;
            }
            let (uk, ts) = decode_mvcc_key(&key)?;
            // Internal keys are ordered newest first. Keep the boundary
            // version unless the entry belongs to a dropped tenant past the
            // GC barrier or we are on the bottom-most level where an interior
            // tombstone strictly below `pruned.through` can be safely GC'd.
            let is_dropped_tenant_entry = !m.dropped_tenants.is_empty()
                && simpledb_common::codec::extract_tenant_id(uk).is_some_and(|tid| {
                    m.dropped_tenants
                        .get(&tid)
                        .is_some_and(|&d| d < gc_floor && d <= pruned.through && ts <= d)
                });
            let can_drop_bottom_tombstone = is_bottom_level
                && matches!(value, Ev::Delete)
                && ts < pruned.through
                && ts < input_max_ts
                && input_min_key.as_deref().is_some_and(|mn| uk > mn)
                && input_max_key.as_deref().is_some_and(|mx| uk < mx);
            if is_dropped_tenant_entry
                || (ts <= pruned.through && have_floor)
                || can_drop_bottom_tombstone
            {
                pruned.record(uk, ts, &value)?;
                have_floor = true;
                last = Some(key);
            } else {
                have_floor |= ts <= pruned.through;
                last = Some(key.clone());
                out.add(key, value).await?;
            }
            merge.advance(i, None).await?;
        }
        if let Some(h) = pending_upload.take() {
            let uploaded = h
                .await
                .map_err(|e| int_err(format!("compaction upload task panicked: {e}")))??;
            plan.files.push(uploaded);
        }
        if allow_small_l0 && pruned.count == 0 {
            return Ok(None);
        }
        Ok(Some(if pruned.count == 0 {
            Action::Compact(plan)
        } else {
            Action::CompactHistory(plan, pruned)
        }))
    }

    pub(super) fn install_compaction(
        &self,
        at: Position,
        state: &mut State,
        core: &LsmCore,
        plan: Compact,
        pruned: Option<Pruned>,
    ) -> R<()> {
        let mut g = core.state.write();
        let old = &g.2;
        let dropped_reclaimed = pruned.as_ref().is_some_and(|p| {
            p.tenants.keys().any(|t| {
                old.dropped_tenants
                    .get(t)
                    .is_some_and(|&d| d < state.cursor.gc && d <= p.through)
            })
        });
        // Concurrent flush may append immutable files. Prove the exact
        // selected prefix and every replaced level are still unchanged.
        if (!dropped_reclaimed && plan.files.is_empty())
            || plan.inputs != plan.identify_with_drop(old, state, dropped_reclaimed)?
        {
            return Err(reject("stale compaction inputs"));
        }
        let mut before = Totals::default();
        let mut after = Totals::default();
        let mut paths = std::collections::BTreeSet::new();
        let mut input_paths = std::collections::BTreeSet::new();
        for s in plan.inputs_with_drop(old, dropped_reclaimed)? {
            if !input_paths.insert(&s.path) {
                return Err(reject("duplicate compaction input"));
            }
            before.add(s)?;
        }
        if before.count == 0 {
            return Err(reject("empty compaction inputs"));
        }
        for (s, v) in &plan.files {
            if s.level != plan.level
                || s.path != format!("{}compact_{}.sst", self.prefix(), s.id)
                || s.path != v.path
                || flush::owner(s).is_err()
                || v.owner != self.group.uuid
                || s.file_size != v.bytes
                || s.meta_tail_offset >= v.bytes
                || v.digest == [0; 32]
                || state.objects.contains_key(&v.path)
                || state.retired.contains_key(&v.path)
                || !paths.insert(&v.path)
            {
                return Err(reject("invalid compaction output"));
            }
            after.add(s)?;
        }
        if let Some(p) = &pruned {
            p.verify_with_dropped(&state.cursor, &mut after, dropped_reclaimed)?;
        }
        let totals_ok = if dropped_reclaimed {
            let conservation_ok = before.count == after.count
                && before.tenants == after.tenants
                && before.min_ts == after.min_ts
                && before.max_ts == after.max_ts;
            let keys_ok = if plan.files.is_empty() {
                let p = pruned.as_ref().unwrap();
                before.tenants.keys().all(|t| {
                    old.dropped_tenants
                        .get(t)
                        .is_some_and(|&d| d < state.cursor.gc && d <= p.through)
                })
            } else {
                after.min_key >= before.min_key && after.max_key <= before.max_key
            };
            conservation_ok && keys_ok
        } else {
            before == after
        };
        if !totals_ok
            || plan
                .files
                .windows(2)
                .any(|v| v[0].0.max_user_key >= v[1].0.min_user_key)
        {
            return Err(reject("compaction contents or order changed"));
        }
        let mut m = (**old).clone();
        m.manifest_id = m
            .manifest_id
            .checked_add(1)
            .ok_or_else(|| reject("manifest sequence exhausted"))?;
        if let Some(p) = pruned {
            m.min_retained_gc_ts = m.min_retained_gc_ts.max(p.through);
        }
        m.compactor_epoch = at.term;
        let level = plan.level as usize;
        m.levels.resize_with(m.levels.len().max(level), Vec::new);
        // No fallible mutation after this point. Retired versions remain
        // protected for readers, in-flight snapshots and retained S3 roots.
        for sst in m
            .l0_ssts
            .drain(..plan.l0 as usize)
            .chain(m.levels.iter_mut().take(level).flat_map(|r| r.drain(..)))
        {
            let version = state
                .objects
                .remove(&sst.path)
                .expect("validated compaction input");
            state.retired.insert(sst.path, (version, at));
        }
        for (s, v) in plan.files {
            state.objects.insert(v.path.clone(), v);
            m.levels[level - 1].push(s);
        }
        if dropped_reclaimed {
            let prune_t: Vec<Tid> = m
                .dropped_tenants
                .iter()
                .filter_map(|(&t, &d)| {
                    if d < state.cursor.gc
                        && d <= m.min_retained_gc_ts
                        && d <= m.last_flushed_ts
                        && !m
                            .l0_ssts
                            .iter()
                            .chain(m.levels.iter().flatten())
                            .any(|s| crate::compaction::sst_may_contain_tenant(s, t))
                    {
                        let (tp, te, tl) = simpledb_common::codec::tenant_key_bounds_stack(t);
                        let in_mem = g.all_mems().any(|mem| mem.has_any_in_range(&tp, &te[..tl]));
                        (!in_mem).then_some(t)
                    } else {
                        None
                    }
                })
                .collect();
            for t in prune_t {
                m.dropped_tenants.remove(&t);
            }
        }
        m.refresh_level_disjoint();
        state.cursor.manifest = m.manifest_id;
        state.cursor.last_changed = at.index;
        g.2 = Arc::new(m);
        Ok(())
    }
}

#[cfg(test)]
mod prune_conservation_tests {
    use super::*;

    #[test]
    fn prune_final_tombstone_preserves_tenant_totals_conservation() {
        let mut before = Totals::default();
        let mut after = Totals::default();
        let mut t1_sst = Sm {
            id: "1".into(),
            level: 0,
            path: "l0_1.sst".into(),
            file_size: 128,
            entry_count: 2,
            min_user_key: B::from_static(b"a"),
            max_user_key: B::from_static(b"z"),
            min_ts: 10,
            max_ts: 20,
            tenant_bytes: BTreeMap::from([(1, 100), (7, 0)]),
            meta_tail_offset: 64,
        };
        before.add(&t1_sst).unwrap();
        t1_sst.entry_count = 1;
        t1_sst.min_ts = 20;
        t1_sst.tenant_bytes = BTreeMap::from([(1, 100)]);
        after.add(&t1_sst).unwrap();

        let uk = simpledb_common::codec::encode_row_key(7, 1, &[simpledb_common::Datum::Int64(1)]);
        let mut pruned = Pruned::new(15);
        pruned.record(&uk, 10, &Ev::Delete).unwrap();
        let cur = Frontier { gc: 15, visible_ts: 20, ..Default::default() };
        pruned.verify(&cur, &mut after).unwrap();
        assert_eq!(before.count, after.count);
        assert_eq!(before.tenants, after.tenants);
        assert_eq!(before.min_ts, after.min_ts);
    }
}
