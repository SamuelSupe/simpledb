//! Physical SQL keys use a single MVCC layer. Every statement pins one TSO
//! snapshot and schema. A local follower can answer only after applying the
//! leader's quorum barrier. Non-hosts page the same snapshot through that leader.
use super::{
    catalog::{Catalog, Draft, jpath, metadata, sequence},
    *,
};
use async_trait::async_trait;
use futures::future::try_join_all;
use parking_lot::{Mutex, RwLock};
use simpledb_common::{Durability, native::ClusterSpec};
use simpledb_server::native::Demand;
use simpledb_storage::{
    ScanPage, StorageEngine, StorageMetricsSnapshot, VisitAction,
    engine::{
        COMMIT_PIN, FINAL_DML, TransactionPin,
        native::{DataView, PointVersion, gate::Access},
    },
};
use tokio::sync::OnceCell;
type Visitor<'a> = &'a mut (dyn for<'k, 'v> FnMut(&'k [u8], &'v Bytes) -> DbResult<bool> + Send);
type SeekVisitor<'a> = &'a mut (
            dyn for<'k, 'v, 's> FnMut(&'k [u8], &'v Bytes, &'s mut Vec<u8>) -> DbResult<VisitAction>
                + Send
        );
type Pairs = Vec<(Bytes, Bytes)>;
type ChangesPage = Vec<(Bytes, Option<Bytes>)>;
const PAGE: usize = 2048;
const BYTES: usize = 2 << 20;
fn stale() -> DbError {
    DbError::WriterFenced
}
fn pending(s: &str) -> DbError {
    DbError::ServerBusy(s.into())
}
pub(super) struct Store {
    pub tx: TxnRouter,
    buckets: Vec<u64>,
    cells: Vec<String>,
    catalog: RwLock<Option<Arc<Catalog>>>,
    catalog_refresh: tokio::sync::Mutex<()>,
    self_arc: std::sync::OnceLock<std::sync::Weak<Store>>,
}
pub(super) struct Frame {
    store: Arc<Store>,
    current: RwLock<Arc<Read>>,
    pub draft: Mutex<Option<Draft>>,
    poisoned: std::sync::atomic::AtomicBool,
}
pub(super) struct Read {
    pub snap: Arc<Snapshot>,
    pub cat: Arc<Catalog>,
    pub cluster: Arc<Cluster>,
    shards: BTreeMap<u64, OnceCell<Arc<Shard>>>,
    point_fallbacks: std::sync::atomic::AtomicU64,
    first_point: OnceCell<Option<(u64, Bytes, PointVersion)>>,
}
pub(super) struct Shard {
    pub id: u64,
    pub view: Option<Arc<DataView>>,
    cluster: Arc<Cluster>,
    pub access: Access,
    pub at_index: u64,
    pub progress: Arc<simpledb_storage::engine::native::Frontier>,
    floor: u64,
    observed: u64,
}
tokio::task_local! { pub(super) static CURRENT: Arc<Frame>; }
pub(super) fn frame() -> DbResult<Arc<Frame>> {
    CURRENT.try_with(Clone::clone).map_err(|_| stale())
}
fn read() -> DbResult<Arc<Read>> {
    frame()?.read()
}
fn group_id(spec: &ClusterSpec, cell: &str) -> DbResult<u64> {
    spec.streams
        .keys()
        .position(|k| k == cell)
        .map(|i| i as u64 + 2)
        .ok_or_else(stale)
}
fn retry_round(e: &DbError) -> bool {
    matches!(e, DbError::TransactionAborted(_))
        || matches!(e, DbError::ServerBusy(m) if matches!(m.as_str(),"stale recovery round"|"transaction round closed before decision"|"transaction resolution pending"|"waiting for publication"))
}
impl Store {
    pub async fn new(cluster: Arc<Cluster>) -> DbResult<Arc<Self>> {
        let MetaReply::Buckets(buckets) = cluster.read_meta(MetaQuery::Buckets).await? else {
            return Err(stale());
        };
        let cells: Vec<_> = cluster.spec.streams.keys().cloned().collect();
        if buckets.len() != 4096
            || buckets
                .iter()
                .any(|&g| g < 2 || g as usize >= cells.len() + 2)
            || !cells.contains(&cluster.spec.default_cell)
        {
            return Err(stale());
        }
        let arc = Arc::new(Self {
            tx: TxnRouter::new(cluster),
            cells,
            buckets,
            catalog: Default::default(),
            catalog_refresh: Default::default(),
            self_arc: std::sync::OnceLock::new(),
        });
        let _ = arc.self_arc.set(Arc::downgrade(&arc));
        Ok(arc)
    }
    pub async fn snapshot(&self, floor: u64, history: Option<u64>) -> DbResult<Arc<Read>> {
        let c = &self.tx.cluster;
        let snap = c.snapshot(floor, history, false).await?;
        self.bind_snapshot(snap, history).await
    }
    async fn bind_snapshot(&self, snap: Snapshot, history: Option<u64>) -> DbResult<Arc<Read>> {
        let c = &self.tx.cluster;
        let snap = Arc::new(snap);
        let cat = if let Some(hit) = self
            .catalog
            .read()
            .as_ref()
            .filter(|m| m.version == snap.ticket.schema)
            .cloned()
        {
            hit
        } else {
            let _refresh = self.catalog_refresh.lock().await;
            if let Some(hit) = self
                .catalog
                .read()
                .as_ref()
                .filter(|m| m.version == snap.ticket.schema)
                .cloned()
            {
                hit
            } else {
                let prior = self.catalog.read().clone();
                let next =
                    Arc::new(Catalog::load_from(c, snap.ticket.schema, prior.as_deref()).await?);
                *self.catalog.write() = Some(next.clone());
                next
            }
        };
        let cat = match history {
            Some(ts) if ts < cat.latest => Arc::new(cat.historical(ts)?),
            _ => cat,
        };
        let shards = (2..self.cells.len() as u64 + 2)
            .map(|g| (g, OnceCell::new()))
            .collect();
        Ok(Arc::new(Read {
            snap,
            cluster: c.clone(),
            cat,
            shards,
            point_fallbacks: Default::default(),
            first_point: Default::default(),
        }))
    }
    pub async fn begin(self: &Arc<Self>) -> DbResult<Arc<Frame>> {
        Ok(Arc::new(Frame {
            store: self.clone(),
            current: RwLock::new(self.snapshot(0, None).await?),
            draft: Default::default(),
            poisoned: Default::default(),
        }))
    }
    fn receipt_group(&self, k: &[u8]) -> u64 {
        let h = Sha256::digest(k);
        self.buckets[usize::from(u16::from_be_bytes([h[0], h[1]])) % 4096]
    }
    fn route(&self, cat: &Catalog, k: &[u8]) -> DbResult<u64> {
        if codec::is_idem_key(k) {
            return Ok(self.receipt_group(k));
        }
        if let Some((tenant, table, _)) = codec::extract_data_table_and_write_ts(k) {
            let pk_bytes = if k[14] == codec::DATA_TAG_ROW {
                Some(&k[15..])
            } else if k[14] == codec::DATA_TAG_BLOB && k.len() >= 17 {
                // `encode_blob_key` layout: `[14-byte header | DATA_TAG_BLOB | pk_bytes | col_id(u16)]`.
                // Co-locate out-of-line JSON blobs on the exact same shard as their owning row.
                Some(&k[15..k.len() - 2])
            } else {
                None
            };
            if let Some(pk) = pk_bytes
                && let Some(t) = cat.by_id.get(&(tenant, table))
            {
                let pid = simpledb_sql::dist_plan::partition_for_pk(&t.schema, pk)?;
                let p = t
                    .schema
                    .partition
                    .as_ref()
                    .and_then(|s| s.placement_for(pid))
                    .ok_or_else(stale)?;
                return group_id(&self.tx.cluster.spec, &p.cell_id);
            }
            return Ok(2 + u64::from(table) % self.cells.len() as u64);
        }
        group_id(&self.tx.cluster.spec, &self.tx.cluster.spec.default_cell)
    }
    async fn commit_data(
        &self,
        ctx: &Read,
        tid: u64,
        ops: Vec<WriteOp>,
        absent: Option<Bytes>,
    ) -> DbResult<(u64, Option<Snapshot>, bool)> {
        let start = COMMIT_PIN
            .try_with(|pin| pin.0.clone().downcast::<Snapshot>().map_err(|_| stale()))
            .unwrap_or_else(|_| Ok(ctx.snap.clone()))?;
        if start.ticket.schema != ctx.cat.version || start.instance != ctx.snap.instance {
            return Err(stale());
        }
        let mut groups = Changes::new();
        let mut owner = None;
        let generated = simpledb_server::native::receipt::current();
        let original = generated.as_ref().map(|r| r.original_key(tid));
        // The SQL executor has already deferred its probe. Never silently
        // downgrade to an unconditional write if routing or the payload changed.
        if let Some(key) = &absent
            && !matches!(ops.as_slice(), [WriteOp::Put { key: row, .. }, WriteOp::Put { key: receipt, .. }]
                if row == key && original.as_ref() == Some(receipt))
        {
            return Err(stale());
        }
        let mut automatic = None;
        for op in ops {
            if Some(op.key()) == original.as_ref() && matches!(op, WriteOp::Put { .. }) {
                if automatic.replace(op).is_some() {
                    return Err(DbError::Corruption("duplicate transaction receipt".into()));
                }
                continue;
            }
            let id = self.route(&ctx.cat, op.key())?;
            if codec::is_idem_key(op.key()) {
                owner.get_or_insert(id);
            }
            groups.entry(id).or_default().push(op);
        }
        let terminal = self.tx.cluster.optimizations.lazy_refresh
            && automatic.is_some()
            && FINAL_DML.try_with(|_| ()).is_ok()
            && COMMIT_PIN.try_with(|_| ()).is_err();
        if let (Some(receipt), Some(WriteOp::Put { value, .. })) = (generated, automatic) {
            let key = receipt.place(tid, |k| {
                groups.is_empty() || groups.contains_key(&self.receipt_group(k))
            });
            let id = self.receipt_group(&key);
            groups
                .entry(id)
                .or_default()
                .push(WriteOp::Put { key, value });
            // A real idempotency record always retains primary ownership.
            owner.get_or_insert(id);
        }
        if absent.is_some() && groups.len() != 1 {
            return Err(stale());
        }
        let primary = owner
            .or_else(|| groups.keys().next().copied())
            .ok_or_else(stale)?;
        let mut ticket = ctx.snap.ticket;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        loop {
            // During Close, some groups may still be in E while others already
            // accept E+1. Starting a cross-group transaction here would create
            // rollback records in E and prevent the remaining groups sealing.
            while ticket.sealing {
                if tokio::time::Instant::now() >= deadline {
                    return Err(pending("waiting for all data groups to seal"));
                }
                ticket = self
                    .tx
                    .cluster
                    .refresh_admission(&start, ticket, deadline)
                    .await?;
            }
            if ticket.schema != start.ticket.schema {
                return Err(stale());
            }
            let mut plan = self.tx.plan(&start, tid, primary, vec![], &groups)?;
            plan.round = ticket.round;
            plan.guard = ticket.guard;
            let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
            if budget.is_zero() {
                return Err(pending("transaction admission timeout"));
            }
            match self
                .tx
                .commit_for_statement(&plan, groups.clone(), budget, !terminal, absent.clone())
                .await
            {
                Ok((r, next)) => return Ok((r.verdict.commit.ok_or_else(stale)?, next, terminal)),
                // Only definitive pre-dispatch rejection or a durably aborted
                // decision is retried. Unknown outcomes retain their original ID.
                Err(e) if retry_round(&e) => {
                    ticket = self
                        .tx
                        .cluster
                        .refresh_admission(&start, ticket, deadline)
                        .await?;
                }
                Err(e) => return Err(e),
            }
        }
    }
    async fn commit_catalog(
        &self,
        f: &Frame,
        ctx: &Read,
        tenant: u64,
        ops: Vec<WriteOp>,
    ) -> DbResult<u64> {
        use simpledb_catalog::native::admission::Change;
        use simpledb_storage::engine::native::gate::Rewrite;
        let c = &self.tx.cluster;
        let start = COMMIT_PIN
            .try_with(|pin| pin.0.clone().downcast::<Snapshot>().map_err(|_| stale()))
            .unwrap_or_else(|_| Ok(ctx.snap.clone()))?;
        if start.ticket.schema != ctx.cat.version || start.instance != ctx.snap.instance {
            return Err(stale());
        }
        let mut entries = vec![];
        let mut rows = Changes::new();
        for op in ops {
            if metadata(op.key()) || sequence(op.key()) || codec::is_idem_key(op.key()) {
                entries.push(op);
            } else {
                rows.entry(self.route(&ctx.cat, op.key())?)
                    .or_default()
                    .push(op);
            }
        }
        // A newly elected D leader conservatively restores its durable read
        // reservation. Advance past what it actually observed, never past the
        // next unused reservation merely because another DDL ran.
        let mut floor = ctx.snap.ts;
        if !rows.is_empty() {
            for shard in ctx.all().await? {
                floor = floor.max(shard.observed);
            }
        }
        let ticket = c
            .timestamp(Demand {
                floor,
                instance: Some(ctx.snap.instance),
                ..Default::default()
            })
            .await?;
        if ctx.cat.version != ticket.schema {
            return Err(stale());
        }
        let ts = ticket.guard.next_commit(ticket.first)?;
        let mut change = ctx
            .cat
            .change(entries, ts, &self.cells, f.draft.lock().take())?;
        if !rows.is_empty() {
            let Change::Schema {
                expected,
                definitions,
            } = change
            else {
                return Err(stale());
            };
            let parts = rows
                .iter()
                .map(|(id, ops)| Ok((*id, Rewrite::digest(ops)?)))
                .collect::<DbResult<_>>()?;
            change = Change::Rewrite {
                expected,
                definitions,
                plan: Rewrite {
                    tenant,
                    start: start.ts,
                    commit: ts,
                    parts,
                },
            };
        }
        let id = Uuid::new_v4();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        // A seal or another node's post-restart reader revocation may
        // temporarily own the catalog. Begin is idempotent for the same
        // job and change. Never restart the SQL or resubmit an unknown Finish.
        let mut backoff = Duration::from_millis(10);
        let begun = loop {
            match c.begin_change(id, change.clone()).await {
                Err(DbError::ServerBusy(_)) if tokio::time::Instant::now() + backoff < deadline => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_millis(160));
                }
                result => break result?,
            }
        };
        let job = match c.finish_with_rows(id, true, &rows).await {
            Ok(j) => j,
            Err(e) if !rows.is_empty() && c.finish_change(id, false).await.is_ok() => {
                return Err(e);
            }
            Err(e) => {
                tracing::debug!(job=%id, %e, "checking DDL outcome after incomplete acknowledgement");
                c.confirm_change(&begun, true)
                    .await
                    .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))?
            }
        };
        if job.final_at.is_none() || !job.decision.is_some_and(|d| d.commit) {
            return Err(stale());
        }
        Ok(ts)
    }
}
impl Frame {
    pub fn read(&self) -> DbResult<Arc<Read>> {
        if self.poisoned.load(std::sync::atomic::Ordering::Acquire) {
            return Err(stale());
        }
        Ok(self.current.read().clone())
    }
    pub async fn history(&self, ts: u64) -> DbResult<Arc<Read>> {
        let initial = self.read()?;
        if ts > initial.snap.ts {
            return Err(DbError::ReplicaStale {
                local_lsn: initial.snap.ts,
                required_lsn: ts,
            });
        }
        let history = self.store.snapshot(0, Some(ts)).await?;
        if history.cat.version != initial.cat.version {
            return Err(stale());
        }
        *self.current.write() = history.clone();
        Ok(history)
    }
}
impl Read {
    pub fn cell_id(&self, name: &str) -> DbResult<u64> {
        group_id(&self.cluster.spec, name)
    }
    pub async fn all(&self) -> DbResult<Vec<Arc<Shard>>> {
        try_join_all(self.shards.keys().map(|g| self.shard(*g))).await
    }
    pub async fn shard(&self, id: u64) -> DbResult<Arc<Shard>> {
        let slot = self.shards.get(&id).ok_or_else(stale)?;
        slot.get_or_try_init(|| self.acquire_shard(id, None, true))
            .await
            .cloned()
    }
    /// The first key in this snapshot can fetch a small row and its version
    /// with the leader proof. Never use that proof for another key, an older
    /// MVCC timestamp or a scan. Bulk reads keep their per-group barrier.
    async fn small_point(&self, id: u64, key: &[u8], ts: u64) -> DbResult<Option<&PointVersion>> {
        if self.cluster.baseline.separate_point
            || ts < self.snap.ts
            || key.len() > 512
            || self.shards.get(&id).ok_or_else(stale)?.initialized()
        {
            return Ok(None);
        }
        let result = self
            .first_point
            .get_or_try_init(|| async {
                let k = Bytes::copy_from_slice(key);
                let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
                loop {
                    match self.cluster.small_point(id, &self.snap, k.clone()).await {
                        Err(DbError::ServerBusy(m))
                            if pending_read(&m) && tokio::time::Instant::now() < deadline =>
                        {
                            tokio::time::sleep(Duration::from_millis(3)).await;
                        }
                        v => return v.map(|point| point.map(|value| (id, k, value))),
                    }
                }
            })
            .await?;
        Ok(result
            .as_ref()
            .and_then(|(group, k, v)| (*group == id && k.as_ref() == key).then_some(v)))
    }
    async fn for_point(&self, id: u64, key: &[u8]) -> DbResult<Arc<Shard>> {
        let slot = self.shards.get(&id).ok_or_else(stale)?;
        // On a busy group avoid parking a disjoint point lookup behind
        // another transaction. Never install a point proof as a scan proof.
        // Bulk writers switch back to a single group proof after eight misses.
        let bulk = self
            .point_fallbacks
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 8;
        match slot
            .get_or_try_init(|| self.acquire_shard(id, None, bulk))
            .await
        {
            Ok(v) => Ok(v.clone()),
            Err(DbError::ServerBusy(m)) if !bulk && pending_read(&m) => {
                self.point_fallbacks
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.acquire_shard(id, Some(key), true).await
            }
            Err(e) => Err(e),
        }
    }
    async fn acquire_shard(&self, id: u64, key: Option<&[u8]>, wait: bool) -> DbResult<Arc<Shard>> {
        let c = &self.cluster;
        let s = &self.snap;
        // 0-RTT linearizable local leader read fast path: ONLY permitted when this node is
        // the healthy serving Raft leader holding an active monotonic quorum lease (proving
        // no newer DDL/revoke/close/GC fence can have committed without applying locally).
        if let (Ok(m), Some(p)) = (c.local_machine(id), c.net.peer(id))
            && p.is_healthy_fast()
            && let Some(lease_pos) = p.try_lease_read()
        {
            let probe_access = Access {
                instance: s.instance,
                ts: s.ts,
                proof: s.ticket.guard,
                tables: vec![],
                schema: s.ticket.schema,
                epoch: 0,
            };
            if let Some((at_index, progress, local_view)) =
                m.safe_follower_view(lease_pos.index, &probe_access)
            {
                let access = Access {
                    epoch: progress.epoch,
                    ..probe_access
                };
                let floor = progress.gc;
                let observed = m.max_read().max(s.ts);
                return Ok(Arc::new(Shard {
                    id,
                    view: Some(Arc::new(local_view)),
                    cluster: c.clone(),
                    access,
                    at_index,
                    progress: Arc::new(progress),
                    floor,
                    observed,
                }));
            }
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        let (at, progress, observed) = loop {
            match c
                .read_barrier_for(id, s, vec![], key.map(Bytes::copy_from_slice))
                .await
            {
                Err(DbError::ServerBusy(m))
                    if wait && pending_read(&m) && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(3)).await
                }
                v => break v?,
            }
        };
        if progress.activated.is_none() || progress.protected_index == 0 {
            return Err(pending("initial baseline not installed"));
        }
        let access = Access {
            instance: s.instance,
            ts: s.ts,
            proof: s.ticket.guard,
            tables: vec![],
            schema: s.ticket.schema,
            epoch: progress.epoch,
        };
        let mut view = None;
        if let (Ok(m), Some(p)) = (c.local_machine(id), c.net.peer(id)) {
            if p.applied_index() < at.index {
                let mut changed = m.subscribe();
                let _ = tokio::time::timeout(Duration::from_millis(5), async {
                    while p.applied_index() < at.index && changed.changed().await.is_ok() {}
                })
                .await;
            }
            if p.applied_index() >= at.index
                && let Ok(local) = m.certified_view(&access, &progress)
            {
                view = Some(Arc::new(local));
            }
        }
        let floor = progress.gc;
        Ok::<_, DbError>(Arc::new(Shard {
            id,
            view,
            cluster: c.clone(),
            access,
            at_index: at.index,
            progress: Arc::new(progress),
            floor,
            observed,
        }))
    }
}
fn pending_read(reason: &str) -> bool {
    matches!(
        reason,
        "read waiting for publication" | "read waiting for primary decision"
    )
}
impl Shard {
    fn access(&self, ts: u64) -> DbResult<Access> {
        let mut a = self.access.clone();
        a.ts = a.ts.min(ts);
        if a.ts <= self.floor {
            return Err(DbError::Storage("snapshot below GC floor".into()));
        }
        Ok(a)
    }
    pub async fn point(&self, k: &[u8], ts: u64) -> DbResult<Option<(u64, Bytes)>> {
        let a = self.access(ts)?;
        if let Some(v) = &self.view {
            return v.get_raw_with_ts(k, a.ts.min(v.limit())).await;
        }
        match self
            .cluster
            .read_group(
                self.id,
                DataRead::PointAccess {
                    access: a,
                    key: Bytes::copy_from_slice(k),
                },
            )
            .await?
        {
            DataReply::Point(p) => Ok(p),
            _ => Err(stale()),
        }
    }
    pub async fn multi_point(&self, keys: &[Bytes], ts: u64) -> DbResult<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let a = self.access(ts)?;
        if let Some(v) = &self.view {
            return v.multi_get_raw(keys, a.ts.min(v.limit())).await;
        }
        match self
            .cluster
            .read_group(
                self.id,
                DataRead::MultiPoint {
                    access: a,
                    keys: keys.to_vec(),
                },
            )
            .await?
        {
            DataReply::MultiPoint(vals) if vals.len() == keys.len() => Ok(vals),
            _ => Err(stale()),
        }
    }
    async fn latest(&self, k: &[u8], ts: u64) -> DbResult<Option<u64>> {
        let a = self.access(ts)?;
        if let Some(v) = &self.view {
            return v.get_latest_commit_ts(k, a.ts.min(v.limit())).await;
        }
        match self
            .cluster
            .read_group(
                self.id,
                DataRead::Version {
                    key: Bytes::copy_from_slice(k),
                    access: a,
                },
            )
            .await?
        {
            DataReply::Version(p) => Ok(p),
            _ => Err(stale()),
        }
    }
    pub async fn page(
        &self,
        s: &[u8],
        e: &[u8],
        ts: u64,
        rows: usize,
        bytes: usize,
        reverse: bool,
    ) -> DbResult<ScanPage> {
        if rows == 0 || s >= e {
            return Ok(ScanPage::default());
        }
        let a = self.access(ts)?;
        if let Some(v) = &self.view {
            let ts = a.ts.min(v.limit());
            if reverse {
                let raw = v
                    .scan_raw_ordered(s, e, ts, Some(rows.saturating_add(1)), true)
                    .await?;
                let mut entries = Vec::with_capacity(raw.len().min(rows));
                let mut used = 0usize;
                let mut has_more = false;
                for (k, val) in raw {
                    let eb = k.len().saturating_add(val.len());
                    if !entries.is_empty()
                        && (entries.len() >= rows || used.saturating_add(eb) > bytes)
                    {
                        has_more = true;
                        break;
                    }
                    used = used.saturating_add(eb);
                    entries.push((k, val));
                }
                return Ok(ScanPage { entries, has_more });
            }
            return v.scan_raw_budgeted(s, e, ts, rows, bytes).await;
        }
        let q = DataRead::Page {
            access: a,
            start: Bytes::copy_from_slice(s),
            end: Bytes::copy_from_slice(e),
            rows,
            bytes,
            reverse,
        };
        match self.cluster.read_group(self.id, q).await? {
            DataReply::Page(entries, has_more) => Ok(ScanPage { entries, has_more }),
            _ => Err(stale()),
        }
    }
}

impl Store {
    /// Prune range scans `[s, e)` to the exact owner shard(s) instead of fanning out
    /// `Barrier` + `Page` to every shard in the cluster.
    async fn shards_for_range(&self, r: &Read, s: &[u8], e: &[u8]) -> DbResult<Vec<Arc<Shard>>> {
        if sequence(s) || jpath(s) {
            let def = group_id(&self.tx.cluster.spec, &self.tx.cluster.spec.default_cell)?;
            return Ok(vec![r.shard(def).await?]);
        }
        if s.len() >= 15
            && s[0] == codec::NS_TENANT
            && s[9] == codec::TENANT_NS_DATA
            && codec::prefix_end(&s[..14]).is_some_and(|pe| e <= pe.as_ref())
        {
            let tid = u64::from_be_bytes(s[1..9].try_into().unwrap());
            let tbl = u32::from_be_bytes(s[10..14].try_into().unwrap());
            let default_group = 2 + u64::from(tbl) % self.cells.len() as u64;
            if let Some(t) = r.cat.by_id.get(&(tid, tbl)) {
                let single_tag = codec::prefix_end(&s[..15]).is_some_and(|pe| e <= pe.as_ref());
                if single_tag && s[14] != codec::DATA_TAG_ROW {
                    return Ok(vec![r.shard(default_group).await?]);
                }
                if let Some(part) = &t.schema.partition {
                    let mut groups = std::collections::BTreeSet::new();
                    if !(single_tag && s[14] == codec::DATA_TAG_ROW) {
                        groups.insert(default_group);
                    }
                    for p in &part.placements {
                        groups.insert(group_id(&self.tx.cluster.spec, &p.cell_id)?);
                    }
                    return try_join_all(groups.into_iter().map(|id| r.shard(id))).await;
                }
            }
            return Ok(vec![r.shard(default_group).await?]);
        }
        r.all().await
    }
    async fn page(
        &self,
        s: &[u8],
        e: &[u8],
        ts: u64,
        n: usize,
        mb: usize,
        rev: bool,
    ) -> DbResult<ScanPage> {
        if s >= e || n == 0 {
            return Ok(ScanPage::default());
        }
        let mut entries = Vec::new();
        let mut more = false;
        if metadata(s) {
            entries = match read() {
                Ok(r) => r.cat.scan(s, e, ts),
                Err(_) => self
                    .catalog
                    .read()
                    .as_ref()
                    .map(|c| c.scan(s, e, ts))
                    .ok_or_else(stale)?,
            };
        } else {
            let r = read()?;
            let shards = self.shards_for_range(&r, s, e).await?;
            let pages = try_join_all(
                shards
                    .iter()
                    .map(|g| g.page(s, e, ts, n.min(PAGE), mb.min(BYTES), rev)),
            )
            .await?;
            let mut bound: Option<Bytes> = None;
            for p in pages {
                if p.has_more {
                    let last = p
                        .entries
                        .last()
                        .ok_or_else(|| pending("scan byte limit"))?
                        .0
                        .clone();
                    if bound
                        .as_ref()
                        .is_none_or(|b| if rev { last > *b } else { last < *b })
                    {
                        bound = Some(last)
                    }
                    more = true;
                }
                entries.extend(p.entries);
            }
            if jpath(s)
                && let Some(def_shard) = shards.first()
            {
                let mut filtered = Vec::with_capacity(entries.len());
                for (k, v) in entries {
                    if let Some((cat_ts, None)) = r.cat.get(&k, ts) {
                        let data_ts = def_shard.latest(&k, ts).await?.unwrap_or(0);
                        if data_ts <= cat_ts {
                            continue;
                        }
                    }
                    filtered.push((k, v));
                }
                entries = filtered;
            }
            // A shard can end its page early on its byte budget. Emitting keys
            // beyond that shard's last key would silently skip rows on resume.
            if let Some(k) = bound {
                entries.retain(|(key, _)| if rev { key >= &k } else { key <= &k })
            }
            entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        }
        if rev {
            entries.reverse()
        }
        let mut used = 0usize;
        let take = entries
            .iter()
            .take(n)
            .take_while(|(k, v)| {
                let first = used == 0;
                used = used.saturating_add(k.len() + v.len());
                first || used <= mb
            })
            .count();
        more |= entries.len() > take;
        entries.truncate(take);
        Ok(ScanPage {
            entries,
            has_more: more,
        })
    }
    async fn ordered(
        &self,
        s: &[u8],
        e: &[u8],
        ts: u64,
        lim: usize,
        reverse: bool,
    ) -> DbResult<Pairs> {
        if s >= e || lim == 0 {
            return Ok(Vec::new());
        }
        if !metadata(s) && !jpath(s) {
            let r = read()?;
            let shards = self.shards_for_range(&r, s, e).await?;
            if shards.len() > 1 {
                // Streaming k-way merge across per-shard buffered cursors eliminates O(S)
                // scan/network amplification from discarding `(S - 1) * PAGE` rows per page.
                let page_rows = lim.min(PAGE);
                struct ShardCur {
                    shard: Arc<Shard>,
                    buf: std::collections::VecDeque<(Bytes, Bytes)>,
                    start: Vec<u8>,
                    end: Vec<u8>,
                    exhausted: bool,
                }
                async fn refill(
                    c: &mut ShardCur,
                    ts: u64,
                    page_rows: usize,
                    rev: bool,
                ) -> DbResult<()> {
                    if c.exhausted || c.start >= c.end {
                        c.exhausted = true;
                        return Ok(());
                    }
                    let p = c
                        .shard
                        .page(&c.start, &c.end, ts, page_rows, BYTES, rev)
                        .await?;
                    if !p.has_more || p.entries.is_empty() {
                        c.exhausted = true;
                    } else if let Some((last, _)) = p.entries.last() {
                        if rev {
                            c.end = last.to_vec();
                        } else {
                            c.start = last.to_vec();
                            c.start.push(0);
                        }
                    }
                    c.buf.extend(p.entries);
                    Ok(())
                }
                let mut cursors: Vec<ShardCur> = try_join_all(shards.into_iter().map(|shard| async move {
                    let mut c = ShardCur {
                        shard,
                        buf: std::collections::VecDeque::new(),
                        start: s.to_vec(),
                        end: e.to_vec(),
                        exhausted: false,
                    };
                    refill(&mut c, ts, page_rows, reverse).await?;
                    Ok::<_, DbError>(c)
                }))
                .await?;
                let mut out = Vec::new();
                while out.len() < lim {
                    let best = cursors
                        .iter()
                        .enumerate()
                        .filter_map(|(i, c)| c.buf.front().map(|(k, _)| (i, k)))
                        .min_by(|(_, ka), (_, kb)| if reverse { kb.cmp(ka) } else { ka.cmp(kb) })
                        .map(|(i, _)| i);
                    let Some(idx) = best else { break };
                    let item = cursors[idx].buf.pop_front().unwrap();
                    out.push(item);
                    if out.len() < lim && cursors[idx].buf.is_empty() && !cursors[idx].exhausted {
                        let rem = (lim - out.len()).min(PAGE);
                        refill(&mut cursors[idx], ts, rem, reverse).await?;
                    }
                }
                return Ok(out);
            }
        }
        let (mut start, mut end, mut out) = (s.to_vec(), e.to_vec(), vec![]);
        while out.len() < lim {
            let page = self
                .page(&start, &end, ts, lim - out.len(), BYTES, reverse)
                .await?;
            out.extend(page.entries);
            if !page.has_more {
                break;
            }
            let k = &out.last().ok_or_else(stale)?.0;
            if reverse {
                end = k.to_vec()
            } else {
                start = k.to_vec();
                start.push(0);
            }
        }
        Ok(out)
    }
}
#[async_trait]
impl StorageEngine for Store {
    async fn spawn_reader(
        &self,
        ts: u64,
        reader: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
    ) -> DbResult<tokio::task::JoinHandle<()>> {
        let owner = frame()?;
        if owner.read()?.snap.ts != ts {
            owner.history(ts).await?;
        }
        Ok(tokio::spawn(CURRENT.scope(owner, reader)))
    }
    fn spawn_background(
        &self,
        task: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
    ) -> tokio::task::JoinHandle<()> {
        let store = self.self_arc.get().and_then(std::sync::Weak::upgrade);
        tokio::spawn(async move {
            let Some(store) = store else {
                return;
            };
            let Ok(frame) = store.begin().await else {
                return;
            };
            CURRENT.scope(frame, task).await;
        })
    }
    fn is_table_partitioned(&self, tid: u64, tbl: u32) -> bool {
        if let Ok(r) = read() {
            return r.cat.by_id.contains_key(&(tid, tbl));
        }
        self.catalog
            .read()
            .as_ref()
            .is_some_and(|c| c.by_id.contains_key(&(tid, tbl)))
    }
    fn transaction_pin(&self) -> Option<TransactionPin> {
        read().ok().map(|r| TransactionPin(r.snap.clone()))
    }
    fn sequence_epoch(&self) -> Option<u64> {
        Some(self.catalog_meta_epoch())
    }
    fn visible_lsn(&self) -> u64 {
        read().map_or_else(|_| self.tx.cluster.max_known_m_ts(), |r| r.snap.ts)
    }
    fn readable_lsn(&self) -> Option<u64> {
        read().ok().map(|r| r.snap.ts)
    }
    fn check_readable_snapshot(&self) -> DbResult<()> {
        read().map(|_| ())
    }
    fn writer_epoch(&self) -> u64 {
        self.tx.cluster.spec.identity.generation
    }
    fn is_read_only(&self) -> bool {
        false
    }
    fn supports_drop_tenant(&self) -> bool {
        false
    }
    fn cluster_meta_epoch(&self) -> u64 {
        read()
            .ok()
            .map(|r| r.cat.version)
            .or_else(|| self.catalog.read().as_ref().map(|c| c.version))
            .unwrap_or(0)
    }
    fn catalog_meta_epoch(&self) -> u64 {
        self.cluster_meta_epoch()
    }
    fn cluster_meta_lsn(&self) -> u64 {
        self.catalog_meta_lsn()
    }
    fn catalog_meta_lsn(&self) -> u64 {
        read()
            .ok()
            .map(|r| r.cat.latest)
            .or_else(|| self.catalog.read().as_ref().map(|c| c.latest))
            .unwrap_or(0)
    }
    async fn wait_for_lsn(&self, min: u64, _timeout: Duration) -> DbResult<u64> {
        let local = read()?.snap.ts;
        if local < min {
            return Err(DbError::ReplicaStale {
                local_lsn: local,
                required_lsn: min,
            });
        }
        Ok(local)
    }
    async fn get_raw_with_ts(&self, k: &[u8], ts: u64) -> DbResult<Option<(u64, Bytes)>> {
        let r = read()?;
        if sequence(k) || jpath(k) {
            // DDL seeds/resets sequences and cleans jpath/ tombstones in M; normal runtime
            // allocations commit to D without triggering cluster-wide Meta-Raft DDL barriers.
            let data = r
                .for_point(self.route(&r.cat, k)?, k)
                .await?
                .point(k, ts)
                .await?;
            if let Some((at, value)) = r.cat.get(k, ts)
                && data.as_ref().is_none_or(|(written, _)| *written < at)
            {
                return Ok(value.map(|v| (at, v)));
            }
            return Ok(data);
        }
        if metadata(k) || codec::is_idem_key(k) {
            let v = r.cat.get(k, ts);
            if metadata(k) || v.is_some() {
                return Ok(v.and_then(|(ts, b)| b.map(|b| (ts, b))));
            }
        }
        let id = self.route(&r.cat, k)?;
        if let Some(v) = r.small_point(id, k, ts).await? {
            return Ok(v.row());
        }
        r.for_point(id, k).await?.point(k, ts).await
    }
    async fn multi_get_raw(&self, keys: &[Bytes], ts: u64) -> DbResult<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        if keys.len() == 1 {
            return Ok(vec![self.get_raw(&keys[0], ts).await?]);
        }
        let r = read()?;
        let mut out: Vec<Option<Bytes>> = vec![None; keys.len()];
        let mut by_shard: BTreeMap<u64, Vec<(usize, Bytes)>> = BTreeMap::new();
        let mut seq_indices: Vec<usize> = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            if sequence(k) || jpath(k) {
                seq_indices.push(i);
                continue;
            }
            if metadata(k) || codec::is_idem_key(k) {
                let v = r.cat.get(k, ts);
                if metadata(k) || v.is_some() {
                    out[i] = v.and_then(|(_, b)| b);
                    continue;
                }
            }
            let id = self.route(&r.cat, k)?;
            by_shard.entry(id).or_default().push((i, k.clone()));
        }
        if !by_shard.is_empty() {
            let shard_results = try_join_all(by_shard.into_iter().map(|(id, items)| {
                let r = r.clone();
                async move {
                    let shard = r.shard(id).await?;
                    let shard_keys: Vec<Bytes> = items.iter().map(|(_, k)| k.clone()).collect();
                    let vals = shard.multi_point(&shard_keys, ts).await?;
                    Ok::<_, DbError>((items, vals))
                }
            }))
            .await?;
            for (items, vals) in shard_results {
                for ((idx, _), val) in items.into_iter().zip(vals) {
                    out[idx] = val;
                }
            }
        }
        for i in seq_indices {
            out[i] = self.get_raw(&keys[i], ts).await?;
        }
        Ok(out)
    }
    async fn get_latest_commit_ts(&self, k: &[u8], ts: u64) -> DbResult<Option<u64>> {
        let r = read()?;
        if sequence(k) || jpath(k) {
            let data = r
                .for_point(self.route(&r.cat, k)?, k)
                .await?
                .latest(k, ts)
                .await?;
            return Ok(data.max(r.cat.get(k, ts).map(|(at, _)| at)));
        }
        if metadata(k) || codec::is_idem_key(k) {
            let v = r.cat.get(k, ts);
            if metadata(k) || v.is_some() {
                return Ok(v.map(|(ts, _)| ts));
            }
        }
        let id = self.route(&r.cat, k)?;
        if let Some(v) = r.small_point(id, k, ts).await? {
            return Ok(v.version());
        }
        r.for_point(id, k).await?.latest(k, ts).await
    }
    async fn scan_raw(&self, s: &[u8], e: &[u8], ts: u64) -> DbResult<Pairs> {
        self.ordered(s, e, ts, usize::MAX, false).await
    }
    async fn scan_raw_limit(&self, s: &[u8], e: &[u8], ts: u64, n: usize) -> DbResult<Pairs> {
        self.ordered(s, e, ts, n, false).await
    }
    async fn scan_raw_ordered(
        &self,
        s: &[u8],
        e: &[u8],
        ts: u64,
        n: Option<usize>,
        rev: bool,
    ) -> DbResult<Pairs> {
        self.ordered(s, e, ts, n.unwrap_or(usize::MAX), rev).await
    }
    async fn scan_raw_budgeted(
        &self,
        s: &[u8],
        e: &[u8],
        ts: u64,
        n: usize,
        mb: usize,
    ) -> DbResult<ScanPage> {
        self.page(s, e, ts, n, mb, false).await
    }
    async fn visit_raw_puts(&self, s: &[u8], e: &[u8], ts: u64, f: Visitor<'_>) -> DbResult<()> {
        self.visit_raw_puts_seek(s, e, ts, &mut |k, v, _| {
            Ok(if f(k, v)? {
                VisitAction::Continue
            } else {
                VisitAction::Stop
            })
        })
        .await
    }
    async fn visit_raw_puts_seek(
        &self,
        s: &[u8],
        e: &[u8],
        ts: u64,
        f: SeekVisitor<'_>,
    ) -> DbResult<()> {
        if s >= e {
            return Ok(());
        }
        if !metadata(s) && !jpath(s) {
            let r = read()?;
            let shards = self.shards_for_range(&r, s, e).await?;
            if shards.len() > 1 {
                struct SeekCur {
                    shard: Arc<Shard>,
                    buf: std::collections::VecDeque<(Bytes, Bytes)>,
                    start: Vec<u8>,
                    exhausted: bool,
                }
                async fn refill(c: &mut SeekCur, end: &[u8], ts: u64) -> DbResult<()> {
                    if c.exhausted || c.start.as_slice() >= end {
                        c.exhausted = true;
                        return Ok(());
                    }
                    let p = c.shard.page(&c.start, end, ts, PAGE, BYTES, false).await?;
                    if !p.has_more || p.entries.is_empty() {
                        c.exhausted = true;
                    } else if let Some((last, _)) = p.entries.last() {
                        c.start = last.to_vec();
                        c.start.push(0);
                    }
                    c.buf.extend(p.entries);
                    Ok(())
                }
                let mut cursors: Vec<SeekCur> = try_join_all(shards.into_iter().map(|shard| async move {
                    let mut c = SeekCur {
                        shard,
                        buf: std::collections::VecDeque::new(),
                        start: s.to_vec(),
                        exhausted: false,
                    };
                    refill(&mut c, e, ts).await?;
                    Ok::<_, DbError>(c)
                }))
                .await?;
                let mut seek = Vec::new();
                loop {
                    let best = cursors
                        .iter()
                        .enumerate()
                        .filter_map(|(i, c)| c.buf.front().map(|(k, _)| (i, k)))
                        .min_by(|(_, ka), (_, kb)| ka.cmp(kb))
                        .map(|(i, _)| i);
                    let Some(idx) = best else { break };
                    let (k, v) = cursors[idx].buf.pop_front().unwrap();
                    match f(&k, &v, &mut seek)? {
                        VisitAction::Stop => return Ok(()),
                        VisitAction::SeekTo if seek.as_slice() > k.as_ref() => {
                            let target = seek.as_slice();
                            let mut need_refill = Vec::new();
                            for (ci, c) in cursors.iter_mut().enumerate() {
                                while c.buf.front().is_some_and(|(bk, _)| bk.as_ref() < target) {
                                    c.buf.pop_front();
                                }
                                if c.buf.is_empty() && !c.exhausted {
                                    if c.start.as_slice() < target {
                                        c.start.clone_from(&seek);
                                    }
                                    need_refill.push(ci);
                                }
                            }
                            if !need_refill.is_empty() {
                                let fetched = try_join_all(need_refill.into_iter().map(|ci| {
                                    let sh = cursors[ci].shard.clone();
                                    let st = cursors[ci].start.clone();
                                    async move {
                                        if st.as_slice() >= e {
                                            return Ok::<_, DbError>((ci, ScanPage::default()));
                                        }
                                        let p = sh.page(&st, e, ts, PAGE, BYTES, false).await?;
                                        Ok((ci, p))
                                    }
                                }))
                                .await?;
                                for (ci, p) in fetched {
                                    let c = &mut cursors[ci];
                                    if !p.has_more || p.entries.is_empty() {
                                        c.exhausted = true;
                                    } else if let Some((last, _)) = p.entries.last() {
                                        c.start = last.to_vec();
                                        c.start.push(0);
                                    }
                                    c.buf.extend(p.entries);
                                }
                            }
                            continue;
                        }
                        _ => {}
                    }
                    if cursors[idx].buf.is_empty() && !cursors[idx].exhausted {
                        refill(&mut cursors[idx], e, ts).await?;
                    }
                }
                return Ok(());
            }
        }
        let mut start = s.to_vec();
        let mut seek = Vec::new();
        'pages: while start.as_slice() < e {
            let p = self.page(&start, e, ts, PAGE, BYTES, false).await?;
            for (k, v) in &p.entries {
                match f(k, v, &mut seek)? {
                    VisitAction::Stop => return Ok(()),
                    VisitAction::SeekTo if seek.as_slice() > k.as_ref() => {
                        start.clone_from(&seek);
                        continue 'pages;
                    }
                    _ => {}
                }
            }
            if !p.has_more {
                break;
            }
            start = p.entries.last().ok_or_else(stale)?.0.to_vec();
            start.push(0)
        }
        Ok(())
    }
    async fn scan_changes_since(
        &self,
        _s: &[u8],
        _e: &[u8],
        _a: u64,
        _u: u64,
    ) -> DbResult<ChangesPage> {
        Err(DbError::Unsupported(
            "physical change feed requires a group cursor".into(),
        ))
    }
    async fn scan_changes_since_page(
        &self,
        s: &[u8],
        e: &[u8],
        a: u64,
        u: u64,
        _n: usize,
        _b: usize,
    ) -> DbResult<(ChangesPage, bool)> {
        Ok((self.scan_changes_since(s, e, a, u).await?, false))
    }
    fn object_store_ext_metrics(&self) -> Option<simpledb_storage::store::ObjectStoreExtSnapshot> {
        Some(self.tx.cluster.object_store_ext_metrics())
    }
    fn cache_l2_resident_bytes(&self) -> u64 {
        self.tx.cluster.cache_metrics().1
    }
    fn metrics_snapshot(&self) -> StorageMetricsSnapshot {
        let info = self.tx.cluster.info();
        let (cache, _) = self.tx.cluster.cache_metrics();
        let mut active_memtable_bytes = 0usize;
        let mut l0_sst_count = 0usize;
        let mut l1_sst_count = 0usize;
        let mut l2_plus_sst_count = 0usize;
        for st in info.lsm.values() {
            active_memtable_bytes = active_memtable_bytes.saturating_add(st.memtable_bytes as usize);
            l0_sst_count = l0_sst_count.saturating_add(st.l0);
            if let Some(&l1) = st.levels.first() {
                l1_sst_count = l1_sst_count.saturating_add(l1);
            }
            for &cnt in st.levels.iter().skip(1) {
                l2_plus_sst_count = l2_plus_sst_count.saturating_add(cnt);
            }
        }
        let vlsn = self.visible_lsn();
        StorageMetricsSnapshot {
            writer_epoch: self.writer_epoch(),
            visible_lsn: vlsn,
            durable_lsn: vlsn,
            readable_lsn: vlsn,
            manifest_id: info.revision,
            active_memtable_bytes,
            l0_sst_count,
            l1_sst_count,
            l2_plus_sst_count,
            object_store: info.objects,
            cache,
            ..Default::default()
        }
    }
    fn is_snapshot_catalog_fenced(&self) -> bool {
        true
    }
    fn can_defer_insert(&self, tid: u64, key: &[u8], receipt: &str) -> bool {
        let c = &self.tx.cluster;
        if !c.optimizations.conditional
            || c.spec.dr.mode != Mode::Balanced
            || COMMIT_PIN.try_with(|_| ()).is_ok()
        {
            return false;
        }
        let (Some(generated), Ok(ctx)) = (simpledb_server::native::receipt::current(), read())
        else {
            return false;
        };
        if generated.original_key(tid)
            != codec::encode_idem_key(tid, &codec::tx_receipt_idem_key(receipt))
        {
            return false;
        }
        let Ok(group) = self.route(&ctx.cat, key) else {
            return false;
        };
        let placed = generated.place(tid, |k| self.receipt_group(k) == group);
        self.receipt_group(&placed) == group
    }
    async fn commit_insert_if_absent(
        &self,
        tid: u64,
        ops: Vec<WriteOp>,
        _dur: Durability,
        key: Bytes,
    ) -> DbResult<u64> {
        self.commit_ops(tid, ops, Some(key)).await
    }
    async fn commit_batch(&self, tid: u64, ops: Vec<WriteOp>, _dur: Durability) -> DbResult<u64> {
        self.commit_ops(tid, ops, None).await
    }
}
impl Store {
    async fn commit_ops(
        &self,
        tid: u64,
        ops: Vec<WriteOp>,
        absent: Option<Bytes>,
    ) -> DbResult<u64> {
        let f = frame()?;
        let ctx = f.read()?;
        if absent.is_some() && (ops.is_empty() || ops.iter().any(|op| metadata(op.key()))) {
            return Err(stale());
        }
        if ops.is_empty() {
            return Ok(ctx.snap.ts);
        }
        let (ts, next, terminal) = if ops.iter().any(|op| metadata(op.key())) {
            (self.commit_catalog(&f, &ctx, tid, ops).await?, None, false)
        } else {
            self.commit_data(&ctx, tid, ops, absent).await?
        };
        let c = &self.tx.cluster;
        c.record_refresh(terminal);
        if c.optimizations.trace {
            let trace_id = TRACE_ID.try_with(Clone::clone).unwrap_or_default();
            tracing::debug!(target:"simpledb::native_perf", %trace_id, start=ctx.snap.ts, commit=ts,
                skipped=terminal, reused=next.is_some(), "post-commit snapshot");
        }
        if terminal {
            // An unexpected consumer must fail closed, even when the HTTP body
            // is polled later. The next request always starts a new Frame.
            f.poisoned.store(true, std::sync::atomic::Ordering::Release);
            return Ok(ts);
        }
        // A later statement in a script must see its own commit. Losing the
        // following read barrier cannot revoke the already durable result.
        let refreshed = match next {
            Some(pin) if pin.ts > ts && pin.instance == ctx.snap.instance => {
                self.bind_snapshot(pin, None).await
            }
            _ => self.snapshot(ts, None).await,
        };
        match refreshed {
            Ok(r) => *f.current.write() = r,
            Err(_) => f.poisoned.store(true, std::sync::atomic::Ordering::Release),
        }
        Ok(ts)
    }
}
