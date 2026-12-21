use super::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Install {
    pub parent: u64,
    pub through: u64,
    pub timestamp: u64,
    pub files: Vec<(Sm, ObjectVersion)>,
    pub locks: Vec<(Tid, TableId)>,
}
pub struct Upload {
    pub plan: Install,
    bytes: Vec<B>,
    core: Arc<LsmCore>,
}

pub(super) fn owner(sst: &Sm) -> R<Uuid> {
    let owner = ulid::Ulid::from_string(&sst.id).map_err(cor)?;
    Ok(Uuid::from_bytes(owner.to_bytes()))
}

pub(super) async fn upload_sst(
    core: &LsmCore,
    sst: &Sm,
    obj: &ObjectVersion,
    data: &B,
    warm_cache: bool,
    already_verified: bool,
) -> R<()> {
    if !already_verified {
        obj.check(data)?;
    }
    match core.store.put_if_not_exists(&obj.path, data.clone()).await {
        Ok(()) => {
            if warm_cache {
                SstReader::cache_uploaded(&core.cache, sst, data).await?;
            }
            Ok(())
        }
        Err(Cpe::AlreadyExists) => {
            let bytes = core
                .store
                .get(&obj.path)
                .await?
                .ok_or_else(|| cor("uploaded object disappeared"))?;
            obj.check(&bytes)?;
            if warm_cache {
                SstReader::cache_uploaded(&core.cache, sst, &bytes).await?;
            }
            Ok(())
        }
        Err(Cpe::Other(e)) => Err(e),
    }
}

impl Upload {
    /// Pin each immutable version in M before uploading and installing in D.
    pub async fn upload(&self) -> R<()> {
        if self.plan.files.len() <= 1 {
            for ((sst, obj), data) in self.plan.files.iter().zip(&self.bytes) {
                upload_sst(&self.core, sst, obj, data, true, true).await?;
            }
            return Ok(());
        }
        futures::future::try_join_all(self.plan.files.iter().zip(&self.bytes).map(
            |((sst, obj), data)| upload_sst(&self.core, sst, obj, data, true, true),
        ))
        .await?;
        Ok(())
    }
}

impl DataMachine {
    pub(super) fn make_sst_with_digest(
        &self,
        prefix: &str,
        level: u8,
        file: crate::sstable::BuiltSst,
        digest: [u8; 32],
    ) -> (Sm, ObjectVersion, B) {
        let id = ulid::Ulid::new().to_string();
        let path = format!("{}{prefix}{id}.sst", self.prefix());
        let obj = ObjectVersion {
            owner: self.group.uuid,
            path: path.clone(),
            digest,
            bytes: file.bytes.len() as u64,
        };
        let b = file.bounds;
        let sst = Sm {
            path,
            id,
            level,
            file_size: obj.bytes,
            meta_tail_offset: file.meta_tail_offset,
            min_user_key: b.min_user_key,
            max_user_key: b.max_user_key,
            min_ts: b.min_ts,
            max_ts: b.max_ts,
            entry_count: b.entry_count,
            tenant_bytes: file.tenant_bytes,
        };
        (sst, obj, file.bytes)
    }
    pub(super) fn prefix(&self) -> String {
        format!(
            "sst/{}/{}/{}/",
            self.identity.cluster_uuid, self.identity.generation, self.group.uuid
        )
    }
    pub fn needs_freeze(&self) -> bool {
        let a = self.active.read();
        let g = a.core.state.read();
        let base = a.core.cfg.memtable_size_bytes;
        // Stagger MemTable freeze watermarks across groups in Balanced mode (±14%) so
        // 12 shards never flush/compact in lockstep on the same disk during sustained loads.
        let threshold = if self.mode == Mode::Balanced && base >= (1 << 20) {
            const FACTORS: [usize; 5] = [86, 93, 100, 107, 114];
            let pct = FACTORS[(self.group.id as usize) % FACTORS.len()];
            base.saturating_mul(pct) / 100
        } else {
            base
        };
        g.1.len() < 4
            && g.0.approx_size() >= threshold
            && !a.state.transactions.busy()
            && (self.mode != Mode::Strict || a.state.pending.is_empty())
    }
    pub fn has_frozen(&self) -> bool {
        !self.active.read().core.state.read().1.is_empty()
    }
    pub async fn plan_flush(&self) -> R<Option<Upload>> {
        let (mem, core, parent) = {
            let g = self.active.read();
            let state = g.core.state.read();
            let Some(mem) = state.1.front() else {
                return Ok(None);
            };
            (mem.clone(), g.core.clone(), state.2.manifest_id)
        };
        let through = mem.max_wal_seq();
        let timestamp = mem.max_ts();
        let (bs, bp) = (core.cfg.sst_block_size_bytes, core.cfg.bloom_bits_per_key);
        let (built_digests, locks) = blocking("raft flush", move || -> R<_> {
            let (built, locks) = crate::compaction::build_l0_cfs(&mem, bs, bp)?;
            let with_sum: Vec<_> = built
                .into_iter()
                .map(|(pfx, f)| {
                    let d = sum(&f.bytes);
                    (pfx, f, d)
                })
                .collect();
            Ok((with_sum, locks))
        })
        .await??;
        let mut files = Vec::new();
        let mut bytes = Vec::new();
        for (prefix, file, digest) in built_digests {
            let (sst, obj, payload) = self.make_sst_with_digest(prefix, 0, file, digest);
            files.push((sst, obj));
            bytes.push(payload);
        }
        Ok(Some(Upload {
            plan: Install {
                parent,
                through,
                timestamp,
                files,
                locks,
            },
            bytes,
            core,
        }))
    }
    pub(super) fn install(
        &self,
        at: Position,
        state: &mut State,
        core: &LsmCore,
        plan: Install,
    ) -> R<()> {
        let mut g = core.state.write();
        let Some(mem) = g.1.front() else {
            return Err(reject("no immutable table"));
        };
        let parent = &g.2;
        if plan.parent != parent.manifest_id
            || parent.last_flushed_wal_seq >= plan.through
            || plan.through != mem.max_wal_seq()
            || plan.timestamp != mem.max_ts()
            || plan.through > state.cursor.visible_lsn
            || plan.files.is_empty()
        {
            return Err(reject("noncontiguous manifest"));
        }
        let mut paths = std::collections::BTreeSet::new();
        let mut count = 0u64;
        for (sst, v) in &plan.files {
            if sst.level != 0
                || sst.cf_filter().is_none()
                || owner(sst).is_err()
                || sst.meta_tail_offset >= v.bytes
                || sst.min_user_key > sst.max_user_key
                || sst.min_ts > sst.max_ts
                || sst.entry_count == 0
                || v.owner != self.group.uuid
                || v.path != sst.path
                || !v.path.starts_with(&self.prefix())
                || v.bytes != sst.file_size
                || v.bytes == 0
                || v.digest == [0; 32]
                || sst.max_ts > plan.timestamp
                || sst.min_ts <= parent.last_flushed_ts
                || state.retired.contains_key(&v.path)
                || state.objects.contains_key(&v.path)
                || !paths.insert(&v.path)
            {
                return Err(reject("invalid SST object version"));
            }
            count = count
                .checked_add(sst.entry_count)
                .ok_or_else(|| reject("SST count overflow"))?;
        }
        if count != mem.entry_count() as u64 {
            return Err(reject("missing SST entries"));
        }
        let mut m = (**parent).clone();
        m.manifest_id = m
            .manifest_id
            .checked_add(1)
            .ok_or_else(|| reject("manifest sequence exhausted"))?;
        m.writer_epoch = at.term;
        m.record_flushed_wal(plan.through, plan.timestamp, mem.max_commit_ms(), false);
        for (sst, v) in plan.files {
            state.objects.insert(v.path.clone(), v);
            m.l0_ssts.push(sst);
        }
        m.mvcc_lock_tables.extend(plan.locks);
        m.refresh_level_disjoint();
        state.cursor.manifest = m.manifest_id;
        state.cursor.last_changed = at.index;
        g.2 = Arc::new(m);
        let dropped_mem = g.1.pop_front();
        drop(g);
        if let Some(mem) = dropped_mem
            && mem.approx_size() >= (64 << 10)
            && let Ok(h) = tokio::runtime::Handle::try_current()
        {
            h.spawn_blocking(move || drop(mem));
        }
        Ok(())
    }
}
