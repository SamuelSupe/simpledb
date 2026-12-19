//! A single sorted run per level. Merge a bounded L0 prefix and carry
//! through occupied levels. Keep all versions above the GC barrier and
//! the newest version at or below it, including deletion markers.
//! Merge I/O and pinning happen outside apply. Only the Manifest swap is
//! replicated, with a digest of the exact inputs (including object versions).
use super::*;
use crate::compaction::CompactionIoLimiter;
use crate::sstable::{HeapMerger, SstBuilder, push_clipped_sst_sources};
use simpledb_common::codec::{cmp_internal_key, decode_mvcc_key};

const MAX_FAN_IN: usize = 32;
const RUN_FILE: usize = 8 << 20;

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
        }
        Ok(())
    }
    fn verify(&self, cur: &Frontier, after: &mut Totals) -> R<()> {
        if self.through > cur.gc.min(cur.visible_ts)
            || self.count == 0
            || self.min_ts > self.max_ts
            || self.max_ts >= self.through
        {
            return Err(reject("unsafe compaction GC boundary"));
        }
        after.count = after
            .count
            .checked_add(self.count)
            .ok_or_else(|| reject("version count overflow"))?;
        after.min_ts = after.min_ts.map(|ts| ts.min(self.min_ts));
        for (t, n) in &self.tenants {
            // Every retired key still has at least one version in this run.
            let v = after
                .tenants
                .get_mut(t)
                .ok_or_else(|| reject("lost tenant in compaction"))?;
            *v = v
                .checked_add(*n)
                .ok_or_else(|| reject("version bytes overflow"))?;
        }
        Ok(())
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
    fn inputs<'a>(&self, m: &'a Mf) -> R<impl Iterator<Item = &'a Sm>> {
        if self.parent > m.manifest_id
            || self.level == 0
            || self.level > 32
            || !(2..=MAX_FAN_IN).contains(&(self.l0 as usize))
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

    fn identify(&self, m: &Mf, state: &State) -> R<[u8; 32]> {
        let mut h = Sha256::new();
        h.update(self.l0.to_be_bytes());
        h.update([self.level]);
        for sst in self.inputs(m)? {
            let version = state
                .objects
                .get(&sst.path)
                .ok_or_else(|| reject("missing compaction input"))?;
            h.update(bincode::serialize(&(sst, version)).map_err(int_err)?);
        }
        Ok(h.finalize().into())
    }
}

impl DataMachine {
    pub fn needs_compaction(&self) -> bool {
        let a = self.active.read();
        let g = a.core.state.read();
        g.2.l0_ssts.len() >= a.core.cfg.l0_compaction_trigger.clamp(2, MAX_FAN_IN)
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
        let (core, m, mut plan, mut pruned) = {
            let a = self.active.read();
            let m = a.core.state.read().2.clone();
            let width = a.core.cfg.l0_compaction_trigger.clamp(2, MAX_FAN_IN);
            let available = m.l0_ssts.len().min(MAX_FAN_IN);
            if available < width {
                return Ok(None);
            }
            let mut l0 = width;
            let mut level = 1usize;
            while l0 * 2 <= available {
                l0 *= 2;
                level += 1;
            }
            while m.levels.get(level - 1).is_some_and(|v| !v.is_empty()) {
                level += 1;
            }
            let mut plan = Compact {
                parent: m.manifest_id,
                l0: l0 as u32,
                level: u8::try_from(level).map_err(int_err)?,
                inputs: [0; 32],
                files: Vec::new(),
            };
            plan.inputs = plan.identify(&m, &a.state)?;
            let cur = &a.state.cursor;
            (
                a.core.clone(),
                m,
                plan,
                Pruned::new(cur.gc.min(cur.visible_ts)),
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
        let mut merge = HeapMerger::new(sources).await?;
        let builder = || SstBuilder::new(cfg.sst_block_size_bytes, cfg.bloom_bits_per_key);
        let mut out = builder();
        let mut last: Option<B> = None;
        let mut have_floor = false;
        loop {
            let next = merge.pop();
            if merge.3 >= 256 << 10 || next.is_none() {
                if cancelled() {
                    return Err(E::WriterFenced);
                }
                limiter
                    .throttle(std::mem::take(&mut merge.3), cancelled)
                    .await;
                tokio::task::yield_now().await;
            }
            let new_key = match (&last, &next) {
                (Some(prev), Some((ik, _, _))) => {
                    if !cmp_internal_key(prev, ik).is_lt() {
                        return Err(cor("unordered compaction inputs"));
                    }
                    decode_mvcc_key(prev)?.0 != decode_mvcc_key(ik)?.0
                }
                _ => true,
            };
            if !out.is_empty() && (next.is_none() || (new_key && out.approx_bytes() >= RUN_FILE)) {
                let full = std::mem::replace(&mut out, builder());
                let built = blocking("raft compaction", move || full.finish()).await??;
                let (sst, v, data) = self.make_sst("compact_", plan.level, built);
                if cancelled() {
                    return Err(E::WriterFenced);
                }
                pin(flush::owner(&sst)?, v.clone()).await?;
                limiter.throttle(v.bytes, cancelled).await;
                if cancelled() {
                    return Err(E::WriterFenced);
                }
                flush::upload_sst(&core, &sst, &v, &data).await?;
                plan.files.push((sst, v));
            }
            let Some((key, value, i)) = next else {
                break;
            };
            if out.approx_bytes() > 32 << 20 {
                return Err(E::ServerBusy("one key exceeds compaction buffer".into()));
            }
            if new_key {
                have_floor = false;
            }
            let (uk, ts) = decode_mvcc_key(&key)?;
            // Internal keys are ordered newest first. Keep the boundary
            // version even in a partial merge. A tombstone may still mask
            // an older put in another run that is not part of this merge.
            if ts <= pruned.through && have_floor {
                pruned.record(uk, ts, &value)?;
                last = Some(key);
            } else {
                have_floor |= ts <= pruned.through;
                last = Some(key.clone());
                out.add(key, value)?;
            }
            merge.advance(i, None).await?;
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
        // Concurrent flush may append immutable files. Prove the exact
        // selected prefix and every replaced level are still unchanged.
        if plan.files.is_empty() || plan.inputs != plan.identify(old, state)? {
            return Err(reject("stale compaction inputs"));
        }
        let mut before = Totals::default();
        let mut after = Totals::default();
        let mut paths = std::collections::BTreeSet::new();
        let mut input_paths = std::collections::BTreeSet::new();
        for s in plan.inputs(old)? {
            if !input_paths.insert(&s.path) {
                return Err(reject("duplicate compaction input"));
            }
            before.add(s)?;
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
            p.verify(&state.cursor, &mut after)?;
        }
        if before != after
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
        m.refresh_level_disjoint();
        state.cursor.manifest = m.manifest_id;
        state.cursor.last_changed = at.index;
        g.2 = Arc::new(m);
        Ok(())
    }
}
