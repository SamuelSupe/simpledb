use super::*;
use bincode::Options;
use futures::TryStreamExt;

const MAGIC: &[u8; 4] = b"DLS1";
const MAX: usize = 128 << 20;
#[derive(Serialize, Deserialize)]
struct Table {
    seq: u64,
    ms: u64,
    rows: Vec<(B, Option<B>)>,
}
impl Table {
    fn capture(m: &MemTable) -> Self {
        Self {
            seq: m.max_wal_seq(),
            ms: m.max_commit_ms(),
            rows: m
                .internal_entries()
                .map(|(k, v)| {
                    (
                        k,
                        match v {
                            Ev::Put(v) => Some(v),
                            Ev::Delete => None,
                        },
                    )
                })
                .collect(),
        }
    }
    fn restore(self, cfg: &StorageConfig, low: u64, high: u64) -> R<Arc<MemTable>> {
        let m = Arc::new(MemTable::for_storage(cfg));
        for (ik, value) in self.rows {
            let (key, ts) = decode_mvcc_key(&ik)?;
            if ts <= low || ts > high {
                return Err(cor("snapshot MVCC version outside tail"));
            }
            m.insert(key, ts, value.map(Ev::Put).unwrap_or(Ev::Delete), self.seq);
        }
        m.record_commit_ms(self.ms);
        Ok(m)
    }
}
#[derive(Serialize, Deserialize)]
struct Image {
    at: Position,
    identity: Identity,
    digest: [u8; 32],
    manifest: B,
    state: State,
    active: Table,
    frozen: Vec<Table>,
}

impl DataMachine {
    /// Return a portable base or refuse compaction until every consumer has caught up.
    pub fn export(&self, at: Position, truncate: bool) -> R<Option<Vec<u8>>> {
        let Some(image) = self.capture_image(at, truncate)? else {
            return Ok(None);
        };
        Self::pack(image)
    }
    /// Capture state under a short read lock, then serialize and LZ4-compress
    /// off the Raft driver event loop on a blocking worker thread.
    pub async fn export_async(&self, at: Position, truncate: bool) -> R<Option<Vec<u8>>> {
        let Some(image) = self.capture_image(at, truncate)? else {
            return Ok(None);
        };
        blocking("raft checkpoint pack", move || Self::pack(image)).await?
    }
    fn capture_image(&self, at: Position, truncate: bool) -> R<Option<Image>> {
        let a = self.active.read();
        let cur = &a.state.cursor;
        if at.group != self.group.uuid
            || cur.initialized.is_none()
            || cur.last_changed > at.index
            || (truncate
                && (cur.protected_index < cur.last_changed
                    || (cur.activated.is_some() && cur.protected_index < at.index)
                    || !a.state.pending.is_empty()))
        {
            return Ok(None);
        }
        let g = a.core.state.read();
        if g.all_mems().map(|m| m.approx_size()).sum::<usize>() > MAX {
            return Ok(None);
        }
        Ok(Some(Image {
            at,
            identity: self.identity,
            digest: self.digest,
            manifest: g.2.encode()?,
            state: a.state.clone(),
            active: Table::capture(&g.0),
            frozen: g.1.iter().map(|m| Table::capture(m)).collect(),
        }))
    }
    fn pack(image: Image) -> R<Option<Vec<u8>>> {
        let raw = bincode::serialize(&image).map_err(int_err)?;
        if raw.len() > MAX {
            return Ok(None);
        }
        let packed = lz4_flex::compress_prepend_size(&raw);
        if packed.len() > 60 << 20 {
            return Ok(None);
        }
        let mut result = Vec::with_capacity(36 + packed.len());
        result.extend(MAGIC);
        result.extend(sum(&packed));
        result.extend(packed);
        Ok(Some(result))
    }

    pub(super) async fn load(
        &self,
        at: Position,
        bytes: &[u8],
        limit: Option<&simpledb_consensus::CopyBudget>,
        warm: bool,
    ) -> R<Active> {
        if bytes.len() < 40
            || &bytes[..4] != MAGIC
            || sum(&bytes[36..]) != bytes[4..36]
            || u32::from_le_bytes(bytes[36..40].try_into().unwrap()) as usize > MAX
        {
            return Err(cor("damaged LS image"));
        }
        let raw = lz4_flex::decompress_size_prepended(&bytes[36..]).map_err(cor)?;
        let image: Image = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(MAX as u64)
            .deserialize(&raw)
            .map_err(cor)?;
        let cur = &image.state.cursor;
        let m = Mf::decode(&image.manifest)?;
        if image.at != at
            || at.group != self.group.uuid
            || image.identity != self.identity
            || image.digest != self.digest
            || cur
                .initialized
                .is_none_or(|p| p.group != at.group || p.index > at.index)
            || cur.last_changed > at.index
            || cur.protected_index > at.index
            || cur.visible_lsn > cur.lsn
            || cur.visible_ts > cur.timestamp
            || cur.protected_lsn > cur.visible_lsn
            || m.manifest_id != cur.manifest
            || m.last_flushed_wal_seq > cur.visible_lsn
            || m.last_flushed_ts > cur.visible_ts
            || m.min_retained_gc_ts > cur.gc.min(cur.visible_ts)
        {
            return Err(cor("snapshot position, version or identity mismatch"));
        }
        if let Some(p) = cur.clock {
            if p.identity != self.identity
                || p.next_commit(cur.read_floor.max(cur.timestamp.saturating_sub(1)))
                    .is_err()
            {
                return Err(cor("unprotected read or commit timestamp"));
            }
        } else if cur.read_floor != 0 {
            return Err(cor("read floor without guard"));
        }
        let old = self.active.read().core.clone();
        let cfg = old.cfg.clone();
        let store = old.store.clone();
        let mut ssts_to_fetch: Vec<(Sm, ObjectVersion)> = Vec::new();
        for sst in m.l0_ssts.iter().chain(m.levels.iter().flatten()) {
            let v = image
                .state
                .objects
                .get(&sst.path)
                .ok_or_else(|| cor("missing object checksum"))?;
            if v.path != sst.path
                || v.bytes != sst.file_size
                || v.owner != self.group.uuid
                || !v.path.starts_with(&self.prefix())
            {
                return Err(cor("invalid object reference"));
            }
            ssts_to_fetch.push((sst.clone(), v.clone()));
        }
        if ssts_to_fetch.len() != image.state.objects.len() {
            return Err(cor("orphan checkpoint reference"));
        }
        // Wave 4.2: Download, verify, and optionally warm checkpoint SSTs in parallel (8-way).
        futures::stream::iter(ssts_to_fetch.into_iter().map(|(sst, v)| {
            let (st, ca) = (store.clone(), old.cache.clone());
            async move {
                if let Some(budget) = limit {
                    budget.charge(sst.file_size).await;
                }
                let bytes = st
                    .get(&sst.path)
                    .await?
                    .ok_or_else(|| cor("missing checkpoint SST"))?;
                v.check(&bytes)?;
                if warm {
                    SstReader::cache_uploaded(&ca, &sst, &bytes).await?;
                }
                Ok::<(), E>(())
            }
        }))
        .buffer_unordered(8)
        .try_collect::<Vec<_>>()
        .await?;
        let mut frozen = VecDeque::new();
        let (mut low, mut lsn) = (m.last_flushed_ts, m.last_flushed_wal_seq);
        for f in image.frozen {
            let table = f.restore(&cfg, low, cur.visible_ts)?;
            if table.is_empty() || table.max_wal_seq() <= lsn {
                return Err(cor("invalid frozen sequence"));
            }
            low = table.max_ts();
            lsn = table.max_wal_seq();
            frozen.push_back(table);
        }
        let mem = image.active.restore(&cfg, low, cur.visible_ts)?;
        if mem.max_ts().max(low) != cur.visible_ts || mem.max_wal_seq().max(lsn) != cur.visible_lsn
        {
            return Err(cor("incomplete snapshot tail"));
        }
        let core = Arc::new(
            LsmCore::open_with_cache(cfg, store, mem, m, cur.visible_ts, Some(old.cache.clone()))
                .await?,
        );
        core.lock_table.set_persisted_read_ts_floor(cur.read_floor);
        core.lock_table.observe_ts(cur.read_floor);
        core.atoms[A_GC_SP].store(cur.gc, REL);
        if !frozen.is_empty() {
            core.state.write().1 = frozen;
            core.hydrate_locks_from_lsm(cur.visible_ts).await?;
        }
        Ok(Active {
            core,
            state: image.state,
        })
    }
}

impl DataMachine {
    /// Count and hash every visible raw key, its version and value. The
    /// metadata bucket includes authorization, catalog and receipt records.
    pub async fn audit_view(&self) -> R<BTreeMap<String, (u64, String)>> {
        let view = self.view();
        let mut tables = BTreeMap::<Option<(u64, u32)>, (u64, Sha256)>::new();
        view.visit_raw_puts_with_lsn(&[], &[255], view.limit(), &mut |key, value, ts| {
            let id = simpledb_common::codec::extract_data_table_and_write_ts(key)
                .map(|(t, i, _)| (t, i));
            let (count, d) = tables.entry(id).or_default();
            *count += 1;
            d.update((key.len() as u64).to_be_bytes());
            d.update(key);
            d.update(ts.to_be_bytes());
            d.update((value.len() as u64).to_be_bytes());
            d.update(value);
            Ok(true)
        })
        .await?;
        Ok(tables
            .into_iter()
            .map(|(id, (n, h))| {
                (
                    id.map_or_else(|| "metadata".into(), |(t, i)| format!("{t}/{i}")),
                    (n, hex::encode(h.finalize())),
                )
            })
            .collect())
    }

    /// Operates on an offline reconstruction after audit_archive and sealing.
    /// Preserve MVCC bytes and LS order. Recreate volatile/coordination state.
    pub async fn successor_image(&self, target: &Self, sealed: &crate::backup::Head) -> R<Vec<u8>> {
        let crate::backup::Lifecycle::Sealed { successor, .. } = &sealed.lifecycle else {
            return Err(E::WriterFenced);
        };
        if self.identity != sealed.owner.identity
            || self.identity.successor()? != target.identity
            || target.digest != successor.target.bootstrap
            || self.group.name != target.group.name
            || self.group.id != target.group.id
            || self.mode != target.mode
        {
            return Err(E::WriterFenced);
        }
        let at = Position {
            group: target.group.uuid,
            term: 1,
            index: 1,
        };
        let (mut image, mut mf, source, objects) = {
            let a = self.active.read();
            let g = a.core.state.read();
            let c = &a.state.cursor;
            if c.lsn != c.visible_lsn
                || c.last_changed > c.protected_index
                || !a.state.pending.is_empty()
                || c.staged_ddl_bytes != 0
                || c.closing.is_some()
                || c.timestamp >= sealed.limits.timestamp
            {
                return Err(cor("incomplete visible archive"));
            }
            let cursor = Frontier {
                initialized: Some(at),
                last_changed: 1,
                round: 1,
                epoch: 1,
                lsn: c.lsn,
                visible_lsn: c.visible_lsn,
                protected_lsn: c.visible_lsn,
                timestamp: c.timestamp,
                visible_ts: c.visible_ts,
                manifest: c.manifest,
                schema: c.schema,
                gc: c.gc,
                ..Default::default()
            };
            let image = Image {
                at,
                identity: target.identity,
                digest: target.digest,
                manifest: B::new(),
                state: State {
                    cursor,
                    ..Default::default()
                },
                active: Table::capture(&g.0),
                frozen: g.1.iter().map(|m| Table::capture(m)).collect(),
            };
            (
                image,
                (*g.2).clone(),
                a.core.store.clone(),
                a.state.objects.clone(),
            )
        };
        // Deployment-local references are rebuilt from the new M and D images.
        mf.retired_objects.clear();
        mf.pinned_snapshots.clear();
        mf.prev_manifest_path = None;
        let dest = target.active.read().core.store.clone();
        let prefix = self.prefix();
        for sst in mf.l0_ssts.iter_mut().chain(mf.levels.iter_mut().flatten()) {
            let mut object = objects
                .get(&sst.path)
                .cloned()
                .ok_or_else(|| cor("missing archived SST reference"))?;
            let suffix = sst.path.strip_prefix(&prefix).ok_or(E::WriterFenced)?;
            let data = source
                .get(&sst.path)
                .await?
                .ok_or_else(|| cor("missing archived SST"))?;
            object.check(&data)?;
            object.path = format!("{}{suffix}", target.prefix());
            object.owner = target.group.uuid;
            match dest.put_if_not_exists(&object.path, data).await {
                Ok(()) | Err(Cpe::AlreadyExists) => {}
                Err(Cpe::Other(e)) => return Err(e),
            }
            sst.path = object.path.clone();
            image.state.objects.insert(sst.path.clone(), object);
        }
        image.manifest = mf.encode()?;
        let bytes =
            Self::pack(image)?.ok_or_else(|| cor("restore seed exceeds snapshot budget"))?;
        target.restore(at, &bytes).await?;
        Ok(bytes)
    }
}

impl DataMachine {
    /// Reconcile a mounted replica's L1 with the manifest *after* suffix
    /// replay. A checkpoint can still name the inputs of a later compaction.
    /// This is best effort. A cold cache cannot delay voting or block apply.
    pub async fn refresh_cache(
        &self,
        prior: Option<&Mf>,
        current: &Mf,
        allowance: u64,
        limiter: &crate::compaction::CompactionIoLimiter,
        cancel: &(dyn Fn() -> bool + Send + Sync),
    ) -> R<u64> {
        use crate::cache::{BlockCacheKey, sst_id_key};
        let files = |m: &Mf| {
            m.l0_ssts
                .iter()
                .chain(m.levels.iter().flatten())
                .cloned()
                .collect::<Vec<_>>()
        };
        let live = files(current);
        let current_ids = live
            .iter()
            .map(|s| s.id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let old = prior.map(files).unwrap_or_default();
        let (core, retired) = {
            let a = self.active.read();
            let retired = if prior.is_none() {
                a.state
                    .retired
                    .keys()
                    .filter_map(|p| {
                        p.strip_suffix(".sst")?
                            .rsplit_once('_')
                            .map(|(_, id)| id.to_string())
                    })
                    .collect::<Vec<_>>()
            } else {
                vec![]
            };
            (a.core.clone(), retired)
        };
        for id in old
            .iter()
            .map(|s| s.id.as_str())
            .chain(retired.iter().map(String::as_str))
        {
            if !current_ids.contains(id) {
                core.cache.retire_sst(id).await;
            }
        }
        // Large working sets retain demand caching. Never read an entire
        // unbounded database for cache population or evict another LS's share.
        if live.iter().fold(0u64, |n, s| n.saturating_add(s.file_size)) > allowance {
            return Ok(0);
        }
        let old_ids = old
            .iter()
            .map(|s| s.id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let mut to_fetch: Vec<(Sm, ObjectVersion)> = Vec::new();
        {
            let a = self.active.read();
            for s in &live {
                if old_ids.contains(s.id.as_str()) {
                    continue;
                }
                let id = sst_id_key(&s.id);
                if core.cache.peek_meta(id).is_some()
                    && core.cache.has_l1_block(BlockCacheKey {
                        sst_id: id,
                        offset: 0,
                    })
                {
                    continue;
                }
                if let Some(v) = a.state.objects.get(&s.path).cloned() {
                    to_fetch.push((s.clone(), v));
                }
            }
        }
        let fetched_parts: Vec<u64> = futures::stream::iter(to_fetch.into_iter().map(|(s, v)| {
            let core = core.clone();
            async move {
                if cancel() {
                    return Ok::<u64, E>(0);
                }
                limiter.throttle(v.bytes, cancel).await;
                if cancel() {
                    return Ok(0);
                }
                let bytes = core
                    .store
                    .get(&s.path)
                    .await?
                    .ok_or_else(|| cor("missing live SST"))?;
                v.check(&bytes)?;
                SstReader::cache_uploaded(&core.cache, &s, &bytes).await?;
                Ok(v.bytes)
            }
        }))
        .buffer_unordered(8)
        .try_collect()
        .await?;
        let fetched: u64 = fetched_parts.into_iter().sum();
        Ok(fetched)
    }
}
