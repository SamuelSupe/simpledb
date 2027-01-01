//! Physical SQL keys use a single MVCC layer. Every statement pins one TSO
//! snapshot and schema. A local follower can answer only after applying the
//! leader's quorum barrier. Non-hosts page the same snapshot through that leader.
use super::{
    catalog::{Catalog, Draft, jpath, metadata, sequence, table_stats},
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
        COMMIT_KEY_BASELINES, COMMIT_PIN, FINAL_DML, FINAL_TX, MULTI_STMT, TransactionPin,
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
const DEFAULT_COMMIT_DEADLINE: Duration = Duration::from_secs(12);
const DEFAULT_READ_BARRIER_DEADLINE: Duration = Duration::from_secs(8);
const DEFAULT_FOLLOWER_CATCHUP_WAIT: Duration = Duration::from_millis(5);
fn stale() -> DbError {
    DbError::WriterFenced
}
fn pending(s: &str) -> DbError {
    DbError::ServerBusy(s.into())
}
// DDL can seed or invalidate these keys in M. Runtime updates live in D.
fn dual_source(k: &[u8]) -> bool {
    sequence(k) || jpath(k) || table_stats(k)
}
pub(super) struct Store {
    pub tx: TxnRouter,
    buckets: Vec<u64>,
    group_to_bucket: BTreeMap<u64, u16>,
    cells: Vec<String>,
    catalog: RwLock<Option<Arc<Catalog>>>,
    catalog_refresh: tokio::sync::Mutex<()>,
    self_arc: std::sync::OnceLock<std::sync::Weak<Store>>,
    txn_mgr: std::sync::OnceLock<std::sync::Weak<simpledb_catalog::txn::TxnManager>>,
    lock_service: Arc<locks::LeaderLockService>,
    lock_coord: Arc<locks::NativeLockCoordinator>,
    receipt_ttl_ms: u64,
    commit_deadline: Duration,
    read_barrier_deadline: Duration,
    follower_catchup_wait: Duration,
}
pub(super) struct Frame {
    store: Arc<Store>,
    current: RwLock<Option<Arc<Read>>>,
    init: OnceCell<()>,
    pub draft: Mutex<Option<Draft>>,
    poisoned: std::sync::atomic::AtomicBool,
}
type SmallPointCache = Vec<(u64, u64, Bytes, Option<PointVersion>)>;

pub(super) struct Read {
    pub snap: Arc<Snapshot>,
    pub cat: Arc<Catalog>,
    pub cluster: Arc<Cluster>,
    shards: Box<[OnceCell<Arc<Shard>>]>,
    point_fallbacks: std::sync::atomic::AtomicU64,
    small_points: Mutex<SmallPointCache>,
    read_barrier_deadline: Duration,
    follower_catchup_wait: Duration,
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
pub(super) fn receipt_placement_bucket(key: &[u8]) -> Option<u16> {
    CURRENT
        .try_with(|f| f.store.placement_bucket_for_key(key))
        .ok()
        .flatten()
}
pub(super) fn build_group_to_bucket(buckets: &[u64]) -> BTreeMap<u64, u16> {
    let mut map = BTreeMap::new();
    for (bucket, &group) in buckets.iter().enumerate() {
        if bucket < simpledb_server::native::receipt::BUCKET_COUNT {
            map.entry(group).or_insert(bucket as u16);
        }
    }
    map
}
#[inline]
pub(super) fn receipt_group_in_buckets(buckets: &[u64], k: &[u8]) -> u64 {
    let bucket = usize::from(simpledb_server::native::receipt::bucket_for_key(k));
    buckets[bucket % buckets.len()]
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
        let lock_cfg = cluster.lock_config().clone();
        Self::new_with_config(
            cluster,
            DistributedConfig::default(),
            lock_cfg,
            &simpledb_common::config::TxnConfig::default(),
        )
        .await
    }
    pub async fn new_with_config(
        cluster: Arc<Cluster>,
        dist_cfg: DistributedConfig,
        lock_cfg: locks::DistributedLockConfig,
        txn_cfg: &simpledb_common::config::TxnConfig,
    ) -> DbResult<Arc<Self>> {
        let MetaReply::Buckets(buckets) = cluster.read_meta(MetaQuery::Buckets).await? else {
            return Err(stale());
        };
        let cells: Vec<_> = cluster.spec.streams.keys().cloned().collect();
        if buckets.len() != simpledb_server::native::receipt::BUCKET_COUNT
            || buckets
                .iter()
                .any(|&g| g < 2 || g as usize >= cells.len() + 2)
            || !cells.contains(&cluster.spec.default_cell)
        {
            return Err(stale());
        }
        let group_to_bucket = build_group_to_bucket(&buckets);
        let lock_service = cluster.lock_service();
        let lock_transport = locks::HttpLeaderLockTransport::with_config(
            cluster.clone(),
            lock_service.clone(),
            lock_cfg.clone(),
        );
        let lock_coord = locks::NativeLockCoordinator::with_config(lock_transport, lock_cfg);
        let receipt_ttl_ms = if txn_cfg.idempotency_ttl_secs > 0 {
            txn_cfg.idempotency_ttl_secs.saturating_mul(1_000)
        } else {
            codec::TX_RECEIPT_TTL_MS
        };
        let arc = Arc::new(Self {
            tx: TxnRouter::with_config(cluster, dist_cfg),
            cells,
            buckets,
            group_to_bucket,
            catalog: Default::default(),
            catalog_refresh: Default::default(),
            self_arc: std::sync::OnceLock::new(),
            txn_mgr: std::sync::OnceLock::new(),
            lock_service,
            lock_coord,
            receipt_ttl_ms,
            commit_deadline: DEFAULT_COMMIT_DEADLINE,
            read_barrier_deadline: DEFAULT_READ_BARRIER_DEADLINE,
            follower_catchup_wait: DEFAULT_FOLLOWER_CATCHUP_WAIT,
        });
        let _ = arc.self_arc.set(Arc::downgrade(&arc));
        Ok(arc)
    }
    #[allow(dead_code)]
    pub(super) fn lock_service(&self) -> Arc<locks::LeaderLockService> {
        self.lock_service.clone()
    }
    /// CD-04: Wire `NativeLockCoordinator`'s lease-loss fencing hook into `TxnManager::abort_lost_lease`
    /// so expired/evicted distributed row lock leases immediately abort active transactions.
    pub(super) fn bind_txn_manager(&self, txn_mgr: &Arc<simpledb_catalog::txn::TxnManager>) {
        let weak = Arc::downgrade(txn_mgr);
        let _ = self.txn_mgr.set(weak.clone());
        self.lock_coord.set_on_tx_fenced(Arc::new(move |tx_id| {
            if let Some(tm) = weak.upgrade() {
                tm.abort_lost_lease(tx_id);
            }
        }));
    }
    /// Fail-closed row key routing used for distributed row lock operations: returns `Err`
    /// whenever the owning Data-group cannot be determined rather than silently skipping locks.
    fn route_key(&self, k: &[u8]) -> DbResult<u64> {
        if let Ok(r) = read() {
            return self.route(&r.cat, k);
        }
        if let Some(cat) = self.catalog.read().clone() {
            return self.route(&cat, k);
        }
        Err(stale())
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
        c.note_catalog_version_observed(cat.version);
        if history.is_none() && !c.is_meta_lease_valid_for_catalog(cat.version) {
            let _ = c.renew_meta_lease().await;
        }
        let cat = match history {
            Some(ts) if ts < cat.latest => Arc::new(cat.historical(ts)?),
            _ => cat,
        };
        let shards: Box<[OnceCell<Arc<Shard>>]> = (0..self.cells.len())
            .map(|_| OnceCell::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(Arc::new(Read {
            snap,
            cluster: c.clone(),
            cat,
            shards,
            point_fallbacks: Default::default(),
            small_points: Default::default(),
            read_barrier_deadline: self.read_barrier_deadline,
            follower_catchup_wait: self.follower_catchup_wait,
        }))
    }
    pub async fn begin(self: &Arc<Self>) -> DbResult<Arc<Frame>> {
        let r = self.snapshot(0, None).await?;
        Ok(Arc::new(Frame {
            store: self.clone(),
            current: RwLock::new(Some(r)),
            init: OnceCell::new_with(Some(())),
            draft: Default::default(),
            poisoned: Default::default(),
        }))
    }
    pub fn can_lazy_begin(&self) -> bool {
        let c = &self.tx.cluster;
        let mode_ok = match c.spec.dr.mode {
            Mode::Balanced => !c.baseline.separate_point,
            Mode::Strict => c.optimizations.conditional && !c.baseline.write,
        };
        if !mode_ok || c.baseline.clock || !c.is_registered() {
            return false;
        }
        let Some(cat) = self.catalog.read().clone() else {
            return false;
        };
        c.is_meta_lease_valid_for_catalog(cat.version)
    }
    pub fn begin_lazy(self: &Arc<Self>) -> Arc<Frame> {
        Arc::new(Frame {
            store: self.clone(),
            current: RwLock::new(None),
            init: OnceCell::new(),
            draft: Default::default(),
            poisoned: Default::default(),
        })
    }
    pub(super) fn cached_catalog(&self) -> Option<Arc<Catalog>> {
        self.catalog.read().clone()
    }
    fn receipt_group(&self, k: &[u8]) -> u64 {
        receipt_group_in_buckets(&self.buckets, k)
    }
    #[inline]
    fn bucket_for_group(&self, group: u64) -> Option<u16> {
        self.group_to_bucket.get(&group).copied()
    }
    #[inline]
    fn placement_bucket_for_key(&self, k: &[u8]) -> Option<u16> {
        self.bucket_for_group(self.receipt_group(k))
    }
    #[inline]
    fn placement_bucket_for_group(
        &self,
        receipt: &simpledb_server::native::receipt::Generated,
        group: u64,
    ) -> Option<u16> {
        if let Some(b) = receipt.initial_bucket()
            && self.buckets.get(usize::from(b)).copied() == Some(group)
        {
            return Some(b);
        }
        self.bucket_for_group(group)
    }
    #[inline]
    fn placement_bucket_for_groups(
        &self,
        receipt: &simpledb_server::native::receipt::Generated,
        preferred_owner: Option<u64>,
        groups: &Changes,
    ) -> Option<u16> {
        if groups.is_empty() {
            return None;
        }
        if let Some(owner) = preferred_owner.filter(|g| groups.contains_key(g)) {
            return self.placement_bucket_for_group(receipt, owner);
        }
        if let Some(b) = receipt.initial_bucket()
            && self
                .buckets
                .get(usize::from(b))
                .is_some_and(|g| groups.contains_key(g))
        {
            return Some(b);
        }
        groups.keys().find_map(|&g| self.bucket_for_group(g))
    }
    fn route(&self, cat: &Catalog, k: &[u8]) -> DbResult<u64> {
        if codec::is_idem_key(k) {
            return Ok(self.receipt_group(k));
        }
        if let Some((tenant, table, _)) = codec::extract_data_table_and_write_ts(k) {
            if let Some(t) = cat.by_id.get(&(tenant, table))
                && let Some(gid) =
                    route_partitioned_data_key(&self.tx.cluster.spec, &t.schema, k)?
            {
                return Ok(gid);
            }
            return Ok(2 + u64::from(table) % self.cells.len() as u64);
        }
        group_id(&self.tx.cluster.spec, &self.tx.cluster.spec.default_cell)
    }
    async fn commit_data(
        &self,
        snap: &Arc<Snapshot>,
        cat: &Catalog,
        tid: u64,
        ops: Vec<WriteOp>,
        absent: Option<Bytes>,
        absent_batch: bool,
    ) -> DbResult<(u64, Option<Snapshot>, bool)> {
        let start = COMMIT_PIN
            .try_with(|pin| pin.0.clone().downcast::<Snapshot>().map_err(|_| stale()))
            .unwrap_or_else(|_| Ok(snap.clone()))?;
        if start.ticket.schema != cat.version || start.instance != snap.instance {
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
        let is_jpath_only = !ops.is_empty() && ops.iter().all(|op| jpath(op.key()));
        let mut automatic = None;
        for op in ops {
            if Some(op.key()) == original.as_ref() && matches!(op, WriteOp::Put { .. }) {
                if automatic.replace(op).is_some() {
                    return Err(DbError::Corruption("duplicate transaction receipt".into()));
                }
                continue;
            }
            let id = self.route(cat, op.key())?;
            if codec::is_idem_key(op.key()) {
                owner.get_or_insert(id);
            }
            groups.entry(id).or_default().push(op);
        }
        let multi_stmt = MULTI_STMT.try_with(|_| ()).is_ok();
        // Only treat a single-statement commit as terminal (skipping the post-commit
        // snapshot refresh) when it used either an auto-generated server receipt
        // (`automatic.is_some()`) or explicit zero-receipt mode (`x-db-no-receipt: 1`,
        // where both `generated` and explicit idempotency/tx-id `owner` are absent).
        // Autonomous `jpath/` dictionary allocations must never poison the enclosing statement frame.
        let terminal = !multi_stmt
            && !is_jpath_only
            && self.tx.cluster.optimizations.lazy_refresh
            && (((automatic.is_some() || (generated.is_none() && owner.is_none()))
                && FINAL_DML.try_with(|_| ()).is_ok()
                && COMMIT_PIN.try_with(|_| ()).is_err())
                || FINAL_TX.try_with(|_| ()).is_ok());
        if let (Some(receipt), Some(WriteOp::Put { value, .. })) = (generated, automatic) {
            let target_bucket = self.placement_bucket_for_groups(&receipt, owner, &groups);
            let key = receipt.place_bucket(tid, target_bucket);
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
        // Propagate per-key conflict baselines (RC stmt_ts / RR+FOR UPDATE verified_ts) so
        // DataMachine::validate_transaction_inner compares `ts > baseline` instead of `plan.start`.
        let key_baselines: BTreeMap<Bytes, u64> = COMMIT_KEY_BASELINES
            .try_with(Clone::clone)
            .ok()
            .map(|all| {
                let mut filtered = BTreeMap::new();
                for writes in groups.values() {
                    for op in writes {
                        if let Some(&b) = all.get(op.key())
                            && b > start.ts
                        {
                            filtered.insert(op.key().clone(), b);
                        }
                    }
                }
                filtered
            })
            .unwrap_or_default();
        let max_baseline = key_baselines.values().copied().fold(start.ts, u64::max);
        let mut ticket = snap.ticket;
        let deadline = tokio::time::Instant::now() + self.commit_deadline;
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
            if max_baseline > start.ts && ticket.guard.next_commit(max_baseline).is_err() {
                ticket = self
                    .tx
                    .cluster
                    .timestamp(Demand {
                        floor: max_baseline,
                        instance: Some(start.instance),
                        ..Default::default()
                    })
                    .await?;
                if ticket.sealing {
                    continue;
                }
            }
            if ticket.schema != start.ticket.schema {
                return Err(stale());
            }
            let mut plan = self.tx.plan_with_baselines(
                &start,
                tid,
                primary,
                vec![],
                &groups,
                key_baselines.clone(),
            )?;
            if plan.protocol == Protocol::Async
                && self.tx.cluster.spec.dr.mode == Mode::Balanced
                && !self.tx.cluster.baseline.clock
                && !self.tx.cluster.baseline.two_phase
            {
                plan.protocol = Protocol::AsyncOneRtt;
            }
            plan.round = ticket.round;
            plan.guard = ticket.guard;
            let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
            if budget.is_zero() {
                return Err(pending("transaction admission timeout"));
            }
            match self
                .tx
                .commit_for_statement(
                    &plan,
                    groups.clone(),
                    budget,
                    !terminal,
                    absent.clone(),
                    absent_batch,
                )
                .await
            {
                Ok((ts, next)) => return Ok((ts, next, terminal)),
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
        let mut data_ops = vec![];
        for op in ops {
            if metadata(op.key()) || sequence(op.key()) || codec::is_idem_key(op.key()) {
                entries.push(op);
            } else {
                data_ops.push(op);
            }
        }
        // Collect any raw staged `tbl/` schemas with embedded `PartitionSpec` before `entries`
        // moves into `ctx.cat.change(...)` (covering non-draft partitioned DDL), and then overlay
        // finalized `GlobalTableMeta` schemas produced by `ctx.cat.change(...)` (covering
        // `CREATE TABLE ... PARTITION BY ... AS SELECT ...` via `Draft::complete`,
        // `CREATE [UNIQUE | INVERTED] INDEX` backfills, and `ALTER TABLE` rewrites).
        let mut staged_schemas: std::collections::HashMap<(u64, u32), simpledb_catalog::TableSchema> =
            std::collections::HashMap::new();
        if !data_ops.is_empty() {
            for op in &entries {
                if let WriteOp::Put { key, value } = op
                    && key.len() >= 14
                    && key[0] == codec::NS_TENANT
                    && key[9] == codec::TENANT_NS_CATALOG
                    && &key[10..14] == b"tbl/"
                    && let Some(tid) = codec::extract_tenant_id(key)
                    && let Ok(mut ts) =
                        serde_json::from_slice::<simpledb_catalog::TableSchema>(value)
                {
                    if ts.partition.is_none()
                        && let Some(existing) = ctx.cat.by_id.get(&(tid, ts.table_id))
                    {
                        ts.partition = existing.schema.partition.clone();
                    }
                    if ts.partition.is_some() {
                        staged_schemas.insert((tid, ts.table_id), ts);
                    }
                }
            }
        }
        // A newly elected D leader conservatively restores its durable read
        // reservation. Advance past what it actually observed, never past the
        // next unused reservation merely because another DDL ran.
        let mut floor = ctx.snap.ts;
        if !data_ops.is_empty() {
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
        let touches_security = entries
            .iter()
            .any(|op| simpledb_catalog::native::admission::is_security_meta_key(op.key()));
        let ts = ticket.guard.next_commit(ticket.first)?;
        let mut change = ctx
            .cat
            .change(entries, ts, &self.cells, f.draft.lock().take())?;
        let mut rows = Changes::new();
        if !data_ops.is_empty() {
            let Change::Schema {
                expected,
                definitions,
            } = change
            else {
                return Err(stale());
            };
            #[derive(serde::Deserialize)]
            struct StagedEntry {
                key: Bytes,
                _versions: Vec<(u64, Option<Bytes>)>,
                logical: Option<Vec<u8>>,
            }
            for raw_entry in definitions.0.values().flatten() {
                if let Ok(entry) = bincode::deserialize::<StagedEntry>(raw_entry)
                    && entry.key.get(10..14) == Some(b"tbl/")
                    && let Some(logical) = entry.logical.as_deref()
                {
                    let latest_meta: Option<simpledb_catalog::GlobalTableMeta> =
                        if logical.first() == Some(&b'{') {
                            serde_json::from_slice(logical).ok()
                        } else {
                            serde_json::from_slice::<
                                Vec<(u64, Option<simpledb_catalog::GlobalTableMeta>)>,
                            >(logical)
                            .ok()
                            .and_then(|hist| hist.into_iter().next_back().and_then(|(_, m)| m))
                        };
                    if let Some(meta) = latest_meta
                        && meta.schema.partition.is_some()
                    {
                        staged_schemas.insert((meta.tenant_id, meta.schema.table_id), meta.schema);
                    }
                }
            }
            for op in data_ops {
                let gid = if matches!(op, WriteOp::Put { .. })
                    && let Some((tid, tbl, _)) = codec::extract_data_table_and_write_ts(op.key())
                    && let Some(staged) = staged_schemas.get(&(tid, tbl))
                {
                    match route_partitioned_data_key(&self.tx.cluster.spec, staged, op.key())? {
                        Some(g) => g,
                        None => 2 + u64::from(tbl) % self.cells.len() as u64,
                    }
                } else {
                    self.route(&ctx.cat, op.key())?
                };
                rows.entry(gid).or_default().push(op);
            }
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
        let begun = c.begin_change_with_retry(id, change).await?;
        let mut confirmed_fallback = false;
        let job = match c.finish_with_rows(id, true, &rows).await {
            Ok(j) => j,
            Err(e) if !rows.is_empty() && c.finish_change(id, false).await.is_ok() => {
                return Err(e);
            }
            Err(e) => {
                tracing::debug!(job=%id, %e, "checking DDL outcome after incomplete acknowledgement");
                confirmed_fallback = true;
                c.confirm_change(&begun, true)
                    .await
                    .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))?
            }
        };
        if job.final_at.is_none() || !job.decision.is_some_and(|d| d.commit) {
            return Err(stale());
        }
        if confirmed_fallback && touches_security {
            c.ensure_security_broadcast(0, ctx.cat.version.saturating_add(1))
                .await
                .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))?;
        }
        Ok(ts)
    }
}
impl Frame {
    pub fn read(&self) -> DbResult<Arc<Read>> {
        if self.poisoned.load(std::sync::atomic::Ordering::Acquire) {
            return Err(stale());
        }
        self.current.read().clone().ok_or_else(stale)
    }
    pub fn is_lazy(&self) -> bool {
        !self.poisoned.load(std::sync::atomic::Ordering::Acquire) && self.current.read().is_none()
    }
    pub(super) fn cached_catalog(&self) -> Option<Arc<Catalog>> {
        let cat = self.store.cached_catalog()?;
        self.store
            .tx
            .cluster
            .is_meta_lease_valid_for_catalog(cat.version)
            .then_some(cat)
    }
    pub(super) fn cluster(&self) -> &Arc<Cluster> {
        &self.store.tx.cluster
    }
    pub(super) fn cell_group_id(&self, cell: &str) -> DbResult<u64> {
        group_id(&self.store.tx.cluster.spec, cell)
    }
    pub async fn ensure_read(&self) -> DbResult<Arc<Read>> {
        if self.poisoned.load(std::sync::atomic::Ordering::Acquire) {
            return Err(stale());
        }
        if let Some(r) = self.current.read().clone() {
            return Ok(r);
        }
        self.init
            .get_or_try_init(|| async {
                let r = self.store.snapshot(0, None).await?;
                *self.current.write() = Some(r);
                Ok::<_, DbError>(())
            })
            .await?;
        self.read()
    }
    pub async fn history(&self, ts: u64) -> DbResult<Arc<Read>> {
        let initial = self.ensure_read().await?;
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
        *self.current.write() = Some(history.clone());
        Ok(history)
    }
}
impl Read {
    pub fn cell_id(&self, name: &str) -> DbResult<u64> {
        group_id(&self.cluster.spec, name)
    }
    #[inline]
    fn shard_slot(&self, id: u64) -> DbResult<&OnceCell<Arc<Shard>>> {
        id.checked_sub(2)
            .and_then(|i| self.shards.get(i as usize))
            .ok_or_else(stale)
    }
    pub async fn all(&self) -> DbResult<Vec<Arc<Shard>>> {
        try_join_all((2..2 + self.shards.len() as u64).map(|g| self.shard(g))).await
    }
    pub async fn shard(&self, id: u64) -> DbResult<Arc<Shard>> {
        let slot = self.shard_slot(id)?;
        slot.get_or_try_init(|| self.acquire_shard(id, None, true))
            .await
            .cloned()
    }
    /// Up to 4 distinct small-row point lookups in this snapshot can fetch a row and its
    /// version directly with a lock-free leader proof (`ConcurrentPoint`), supporting both
    /// autocommit (`ts == self.snap.ts`) and interactive transactions (`ts <= self.snap.ts`).
    /// Eliminates `Barrier` + `Point` 2-RPC overhead and false `has_pending_for` stalls.
    async fn small_point(&self, id: u64, key: &[u8], ts: u64) -> DbResult<Option<PointVersion>> {
        if self.cluster.baseline.separate_point
            || ts > self.snap.ts
            || key.len() > 512
            || self.shard_slot(id)?.initialized()
        {
            return Ok(None);
        }
        {
            let cache = self.small_points.lock();
            if let Some((_, _, _, cached)) = cache.iter().find(|(g, cached_ts, k, pv)| {
                *g == id
                    && k.as_ref() == key
                    && (*cached_ts == ts
                        || (*cached_ts > ts
                            && pv
                                .as_ref()
                                .is_some_and(|v| v.version().is_none_or(|at| at <= ts))))
            }) {
                return Ok(cached.clone());
            }
            if cache.len() >= 4 {
                return Ok(None);
            }
        }
        let k = Bytes::copy_from_slice(key);
        let fetch = |probe_ts: u64, key_bytes: Bytes| async move {
            let deadline = tokio::time::Instant::now() + self.read_barrier_deadline;
            let mut wait_ms = 1u64;
            loop {
                match self
                    .cluster
                    .small_point_at(id, &self.snap, probe_ts, key_bytes.clone())
                    .await
                {
                    Err(DbError::ServerBusy(m))
                        if pending_read(&m) && tokio::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                        wait_ms = (wait_ms + 1).min(3);
                    }
                    v => return v,
                }
            }
        };
        // Interactive transaction RPC collapse (D-1b): when reading at `ts < snap.ts`
        // (e.g., `UPDATE` inside `RepeatableRead`), probe `snap.ts` first. If the latest
        // version `<= snap.ts` has `version <= ts` (99.9% uncontended case), it is exact for
        // BOTH `ts` and `snap.ts`, turning the subsequent `check_write_conflict(snap.ts)`
        // into a 0-RPC cache hit!
        if ts < self.snap.ts && self.snap.ts == self.snap.ticket.first {
            let latest = fetch(self.snap.ts, k.clone()).await?;
            {
                let mut cache = self.small_points.lock();
                if cache.len() < 4
                    && !cache.iter().any(|(g, cached_ts, ck, _)| {
                        *g == id && *cached_ts == self.snap.ts && ck.as_ref() == key
                    })
                {
                    cache.push((id, self.snap.ts, k.clone(), latest.clone()));
                }
            }
            match latest {
                None => return Ok(None),
                Some(ref pv) if pv.version().is_none_or(|at| at <= ts) => return Ok(latest),
                Some(_) => {}
            }
        }
        let value = fetch(ts, k.clone()).await?;
        let mut cache = self.small_points.lock();
        if cache.len() < 4
            && !cache
                .iter()
                .any(|(g, cached_ts, ck, _)| *g == id && *cached_ts == ts && ck.as_ref() == key)
        {
            cache.push((id, ts, k, value.clone()));
        }
        Ok(value)
    }
    async fn for_point(&self, id: u64, key: &[u8]) -> DbResult<Arc<Shard>> {
        let slot = self.shard_slot(id)?;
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
        // Uses snapshot-target `wait_lease_read()` so interactive transactions and scans wait
        // only for the entry-time `committed` index instead of falling back to ReadIndex RTT.
        if let (Ok(m), Some(p)) = (c.local_machine(id), c.net.peer(id))
            && p.is_healthy_fast()
            && let Some(lease_pos) = p.wait_lease_read().await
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
        let deadline = tokio::time::Instant::now() + self.read_barrier_deadline;
        let mut wait_ms = 1u64;
        let (at, progress, observed) = loop {
            match c
                .read_barrier_for(id, s, vec![], key.map(Bytes::copy_from_slice))
                .await
            {
                Err(DbError::ServerBusy(m))
                    if wait && pending_read(&m) && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                    wait_ms = (wait_ms + 1).min(3);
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
                let _ = tokio::time::timeout(self.follower_catchup_wait, async {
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
    /// Prune range scans `[s, e)` to the exact owner shard group IDs instead of fanning out
    /// `Barrier` + `Page` to every shard in the cluster. Returns `(group_ids, disjoint_range_order)`
    /// where `disjoint_range_order` is true iff the returned shards hold strictly disjoint,
    /// monotonically ascending key intervals for `[s, e)`.
    fn group_ids_for_range(&self, r: &Read, s: &[u8], e: &[u8]) -> DbResult<(Option<Vec<u64>>, bool)> {
        self.group_ids_for_range_cat(&r.cat, s, e)
    }
    fn group_ids_for_range_cat(
        &self,
        cat: &Catalog,
        s: &[u8],
        e: &[u8],
    ) -> DbResult<(Option<Vec<u64>>, bool)> {
        if sequence(s) || jpath(s) {
            let def = group_id(&self.tx.cluster.spec, &self.tx.cluster.spec.default_cell)?;
            return Ok((Some(vec![def]), true));
        }
        if s.len() >= 15
            && s[0] == codec::NS_TENANT
            && s[9] == codec::TENANT_NS_DATA
            && codec::prefix_end(&s[..14]).is_some_and(|pe| e <= pe.as_ref())
        {
            let tid = u64::from_be_bytes(s[1..9].try_into().unwrap());
            let tbl = u32::from_be_bytes(s[10..14].try_into().unwrap());
            let default_group = 2 + u64::from(tbl) % self.cells.len() as u64;
            if let Some(t) = cat.by_id.get(&(tid, tbl)) {
                let single_tag = codec::prefix_end(&s[..15]).is_some_and(|pe| e <= pe.as_ref());
                if single_tag && s[14] == codec::DATA_TAG_INDEX {
                    if let Some(part) = &t.schema.partition {
                        if s.len() >= 19
                            && codec::prefix_end(&s[..19]).is_some_and(|pe| e <= pe.as_ref())
                        {
                            let idx_id = u32::from_be_bytes(s[15..19].try_into().unwrap());
                            if let Some(idx) = t.schema.indexes.iter().find(|i| {
                                i.index_id == idx_id
                                    && is_colocated_local_btree_index(&t.schema, i)
                            }) {
                                if let Some((ordered_groups, disjoint)) =
                                    prune_local_btree_index_range(
                                        &self.tx.cluster.spec,
                                        &t.schema,
                                        part,
                                        idx,
                                        s,
                                        e,
                                    )?
                                {
                                    return Ok((Some(ordered_groups), disjoint));
                                }
                                return self.part_groups(part, None);
                            }
                            return Ok((Some(vec![default_group]), true));
                        }
                        if t.schema
                            .indexes
                            .iter()
                            .any(|i| is_colocated_local_btree_index(&t.schema, i))
                        {
                            return self.part_groups(part, Some(default_group));
                        }
                    }
                    return Ok((Some(vec![default_group]), true));
                }
                if single_tag && s[14] == codec::DATA_TAG_INVERTED {
                    if let Some(part) = &t.schema.partition {
                        if s.len() >= 19
                            && codec::prefix_end(&s[..19]).is_some_and(|pe| e <= pe.as_ref())
                        {
                            let idx_id = u32::from_be_bytes(s[15..19].try_into().unwrap());
                            if t.schema.indexes.iter().any(|i| {
                                i.index_id == idx_id && is_local_inverted_index(&t.schema, i)
                            }) {
                                if let Some((ordered_groups, disjoint)) =
                                    prune_local_inverted_index_range(
                                        &self.tx.cluster.spec,
                                        &t.schema,
                                        part,
                                        s,
                                        e,
                                    )?
                                {
                                    return Ok((Some(ordered_groups), disjoint));
                                }
                                return self.part_groups(part, None);
                            }
                            return Ok((Some(vec![default_group]), true));
                        }
                        if t.schema
                            .indexes
                            .iter()
                            .any(|i| is_local_inverted_index(&t.schema, i))
                        {
                            return self.part_groups(part, Some(default_group));
                        }
                    }
                    return Ok((Some(vec![default_group]), true));
                }
                if single_tag && s[14] == codec::DATA_TAG_BLOB {
                    if let Some(part) = &t.schema.partition {
                        return self.part_groups(part, None);
                    }
                    return Ok((Some(vec![default_group]), true));
                }
                if single_tag && s[14] != codec::DATA_TAG_ROW {
                    return Ok((Some(vec![default_group]), true));
                }
                if let Some(part) = &t.schema.partition {
                    if single_tag
                        && s[14] == codec::DATA_TAG_ROW
                        && let Some((ordered_groups, disjoint)) = prune_row_range_for_schema(
                            &self.tx.cluster.spec,
                            &t.schema,
                            part,
                            s,
                            e,
                        )?
                    {
                        return Ok((Some(ordered_groups), disjoint));
                    }
                    return self.part_groups(
                        part,
                        (!(single_tag && s[14] == codec::DATA_TAG_ROW)).then_some(default_group),
                    );
                }
            }
            return Ok((Some(vec![default_group]), true));
        }
        Ok((None, false))
    }
    fn part_groups(
        &self,
        part: &simpledb_catalog::PartitionSpec,
        extra: Option<u64>,
    ) -> DbResult<(Option<Vec<u64>>, bool)> {
        let mut groups = std::collections::BTreeSet::new();
        if let Some(g) = extra {
            groups.insert(g);
        }
        for p in part.all_active_placements() {
            groups.insert(group_id(&self.tx.cluster.spec, &p.cell_id)?);
        }
        let ids: Vec<u64> = groups.into_iter().collect();
        let disjoint = ids.len() <= 1;
        Ok((Some(ids), disjoint))
    }
    async fn shards_for_range(&self, r: &Read, s: &[u8], e: &[u8]) -> DbResult<Vec<Arc<Shard>>> {
        match self.group_ids_for_range(r, s, e)? {
            (Some(ids), _) => try_join_all(ids.into_iter().map(|id| r.shard(id))).await,
            (None, _) => r.all().await,
        }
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
            let r = frame()?.ensure_read().await?;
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
            let r = frame()?.ensure_read().await?;
            let (gids_opt, disjoint_range) = self.group_ids_for_range(&r, s, e)?;
            let shards = match gids_opt {
                Some(mut gids) if disjoint_range => {
                    if gids.is_empty() {
                        return Ok(Vec::new());
                    }
                    if reverse {
                        gids.reverse();
                    }
                    let mut out = Vec::with_capacity(lim.min(PAGE));
                    for gid in gids {
                        if out.len() >= lim {
                            break;
                        }
                        let shard = r.shard(gid).await?;
                        let (mut start, mut end) = (s.to_vec(), e.to_vec());
                        while out.len() < lim {
                            let page = shard
                                .page(&start, &end, ts, (lim - out.len()).min(PAGE), BYTES, reverse)
                                .await?;
                            out.extend(page.entries);
                            if !page.has_more {
                                break;
                            }
                            let k = &out.last().ok_or_else(stale)?.0;
                            if reverse {
                                end = k.to_vec();
                            } else {
                                start = k.to_vec();
                                start.push(0);
                            }
                        }
                    }
                    return Ok(out);
                }
                Some(ids) => try_join_all(ids.into_iter().map(|id| r.shard(id))).await?,
                None => r.all().await?,
            };
            if shards.is_empty() {
                return Ok(Vec::new());
            }
            if shards.len() > 1 {
                // Streaming k-way merge across per-shard buffered cursors eliminates O(S)
                // scan/network amplification from discarding `(S - 1) * PAGE` rows per page.
                let page_rows = lim.min(PAGE);
                let mut cursors =
                    ShardCursor::open_all(shards, s, e, ts, page_rows, reverse).await?;
                let mut out = Vec::new();
                while out.len() < lim {
                    let Some(idx) = ShardCursor::pick_best(&cursors, reverse) else { break };
                    let item = cursors[idx].buf.pop_front().unwrap();
                    out.push(item);
                    if out.len() < lim && cursors[idx].buf.is_empty() && !cursors[idx].exhausted {
                        let rem = (lim - out.len()).min(PAGE);
                        cursors[idx].refill(ts, rem, reverse).await?;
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
    fn fast_write_begin(&self) -> Option<(&Cluster, Arc<Frame>, Arc<Catalog>, u64)> {
        let c = &self.tx.cluster;
        if c.baseline.clock
            || c.baseline.write
            || !c.optimizations.conditional
            || !c.optimizations.lazy_refresh
            || MULTI_STMT.try_with(|_| ()).is_ok()
            || COMMIT_PIN.try_with(|_| ()).is_ok()
        {
            return None;
        }
        let f = frame().ok()?;
        let (cat, floor_ts) = if f.is_lazy() {
            (self.catalog.read().clone()?, 0u64)
        } else if c.spec.dr.mode == Mode::Strict {
            let r = f.read().ok()?;
            if r.snap.is_historical() {
                return None;
            }
            (r.cat.clone(), r.snap.ts)
        } else {
            return None;
        };
        if !c.is_meta_lease_valid_for_catalog(cat.version) {
            return None;
        }
        Some((c, f, cat, floor_ts))
    }
    fn fast_single_receipt(&self, tid: u64, group_id: u64, receipt_id: &str) -> Option<(Bytes, Bytes)> {
        if receipt_id.is_empty() {
            return simpledb_server::native::receipt::current().is_none().then(|| (Bytes::new(), Bytes::new()));
        }
        let generated = simpledb_server::native::receipt::current()?;
        if generated.original_key(tid) != codec::encode_idem_key(tid, &codec::tx_receipt_idem_key(receipt_id)) {
            return None;
        }
        let target_bucket = self.placement_bucket_for_group(&generated, group_id);
        let rk = generated.place_bucket(tid, target_bucket);
        if self.receipt_group(&rk) != group_id {
            return None;
        }
        let exp = simpledb_common::now_unix_ms().saturating_add(self.receipt_ttl_ms);
        Some((rk, codec::encode_idem_value(exp, b"OK")))
    }
}

struct ShardCursor {
    shard: Arc<Shard>,
    buf: std::collections::VecDeque<(Bytes, Bytes)>,
    start: Vec<u8>,
    end: Vec<u8>,
    exhausted: bool,
}
impl ShardCursor {
    fn apply_page(&mut self, p: ScanPage, rev: bool) {
        if !p.has_more || p.entries.is_empty() {
            self.exhausted = true;
        } else if let Some((last, _)) = p.entries.last() {
            if rev {
                self.end = last.to_vec();
            } else {
                self.start = last.to_vec();
                self.start.push(0);
            }
        }
        self.buf.extend(p.entries);
    }
    async fn refill(&mut self, ts: u64, page_rows: usize, rev: bool) -> DbResult<()> {
        if self.exhausted || self.start >= self.end {
            self.exhausted = true;
            return Ok(());
        }
        let p = self
            .shard
            .page(&self.start, &self.end, ts, page_rows, BYTES, rev)
            .await?;
        self.apply_page(p, rev);
        Ok(())
    }
    async fn open_all(
        shards: Vec<Arc<Shard>>,
        s: &[u8],
        e: &[u8],
        ts: u64,
        page_rows: usize,
        rev: bool,
    ) -> DbResult<Vec<Self>> {
        try_join_all(shards.into_iter().map(|shard| async move {
            let mut c = Self {
                shard,
                buf: std::collections::VecDeque::new(),
                start: s.to_vec(),
                end: e.to_vec(),
                exhausted: false,
            };
            c.refill(ts, page_rows, rev).await?;
            Ok::<_, DbError>(c)
        }))
        .await
    }
    fn pick_best(cursors: &[Self], rev: bool) -> Option<usize> {
        cursors
            .iter()
            .enumerate()
            .filter_map(|(i, c)| c.buf.front().map(|(k, _)| (i, k)))
            .min_by(|(_, ka), (_, kb)| if rev { kb.cmp(ka) } else { ka.cmp(kb) })
            .map(|(i, _)| i)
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
        if owner.ensure_read().await?.snap.ts != ts {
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
    fn table_partition_meta_json(&self, tid: u64, tbl: u32) -> Option<String> {
        let encode = |cat: &Catalog| -> Option<String> {
            let meta = cat.by_id.get(&(tid, tbl))?;
            let part = meta.schema.partition.as_ref()?;
            serde_json::to_string(&(part, &meta.schema.partition_group)).ok()
        };
        if let Ok(r) = read() {
            return encode(&r.cat);
        }
        self.catalog.read().as_ref().and_then(|c| encode(c))
    }
    fn has_distributed_row_locks(&self) -> bool {
        true
    }
    async fn acquire_distributed_row_lock(
        &self,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
        timeout: Duration,
    ) -> DbResult<()> {
        if metadata(&key) || codec::is_idem_key(&key) {
            return Ok(());
        }
        let gid = self.route_key(&key)?;
        self.lock_coord
            .acquire(gid, tx_id, key, exclusive, timeout)
            .await
    }
    async fn try_acquire_distributed_row_lock(
        &self,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
    ) -> DbResult<bool> {
        if metadata(&key) || codec::is_idem_key(&key) {
            return Ok(true);
        }
        let gid = self.route_key(&key)?;
        self.lock_coord
            .try_acquire(gid, tx_id, key, exclusive)
            .await
    }
    async fn downgrade_distributed_row_lock(
        &self,
        tx_id: Uuid,
        key: Bytes,
        exclusive: bool,
    ) -> DbResult<()> {
        if metadata(&key) || codec::is_idem_key(&key) {
            return Ok(());
        }
        let gid = self.route_key(&key).unwrap_or(0);
        self.lock_coord
            .downgrade(gid, tx_id, key, exclusive)
            .await
    }
    async fn release_distributed_row_locks(&self, tx_id: Uuid, keys: Vec<Bytes>) -> DbResult<()> {
        if keys.is_empty() {
            return self.lock_coord.release_tx_all_groups(tx_id).await;
        }
        let data_keys: Vec<Bytes> = keys
            .into_iter()
            .filter(|k| !metadata(k) && !codec::is_idem_key(k))
            .collect();
        if data_keys.is_empty() {
            return Ok(());
        }
        // CD-05: Resolve target groups from `NativeLockCoordinator::tx_groups` first so
        // post-split / post-drop rerouting can never strand locks on the original group.
        self.lock_coord
            .release_keys(tx_id, data_keys, |k| self.route_key(k).ok())
            .await
    }
    fn supports_partitioned_fast_read(&self) -> bool {
        true
    }
    fn transaction_pin(&self) -> Option<TransactionPin> {
        read().ok().map(|r| TransactionPin(r.snap.clone()))
    }
    fn sequence_epoch(&self) -> Option<u64> {
        Some(self.catalog_meta_epoch())
    }
    fn stats_meta_epoch(&self) -> u64 {
        // Another node may have analyzed the table without a schema change.
        self.visible_lsn()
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
        true
    }
    fn tenant_storage_bytes(&self, tid: TenantId) -> u64 {
        self.tx.cluster.local_tenant_storage_bytes(tid)
    }
    fn all_tenant_storage_bytes(&self) -> std::collections::HashMap<TenantId, u64> {
        self.tx.cluster.local_all_tenant_storage_bytes()
    }
    async fn flush_memtable(&self) -> DbResult<()> {
        self.tx.cluster.flush_all_groups().await
    }
    async fn drop_tenant(&self, tid: TenantId) -> DbResult<()> {
        if tid == 0 || tid == simpledb_common::DEFAULT_TENANT_ID {
            return Err(DbError::Forbidden(
                "cannot drop built-in default tenant".into(),
            ));
        }
        // 1. Fence tenant cluster-wide and deterministically purge all Data Raft groups
        //    (waiting for Strict S3 archive proofs when Mode::Strict is active).
        let max_drop_ts = self.tx.cluster.drop_tenant_all_groups(tid).await?;
        // 2. Purge all Meta catalog entries belonging to `tid` (`db/`, `tbl/`, `GlobalTableMeta`,
        //    `view/`, `trig/`, `seq/`, `jpath/`, `stats/`, `meta/`, `idem/`).
        self.purge_tenant_catalog(tid, max_drop_ts).await?;
        // 3. Reclaim local `TxnManager` tenant quota slot and evict local coprocessor cache.
        if let Some(tm) = self.txn_mgr.get().and_then(std::sync::Weak::upgrade) {
            tm.abort_tenant_txns(tid).await;
            tm.remove_tenant(tid);
        }
        self.tx.cluster.copr_cache().invalidate_tenant(tid);
        Ok(())
    }
    fn cluster_meta_epoch(&self) -> u64 {
        let c = &self.tx.cluster;
        if let Ok(r) = read() {
            if r.cat.version < c.required_catalog_version() {
                return 0;
            }
            return r.cat.version;
        }
        let Some(cat) = self.catalog.read().clone() else {
            return 0;
        };
        if c.is_meta_lease_valid_for_catalog(cat.version) {
            cat.version
        } else {
            0
        }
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
    async fn ensure_snapshot(&self) -> DbResult<()> {
        if let Ok(f) = frame() {
            let r = f.ensure_read().await?;
            let req_cat = self.tx.cluster.required_catalog_version();
            if r.cat.version < req_cat && !r.snap.is_historical() {
                let fresh = self.snapshot(r.snap.ts, None).await?;
                *f.current.write() = Some(fresh);
            }
        }
        Ok(())
    }
    async fn try_fast_lease_point_get(
        &self,
        k: &[u8],
        expected_schema: u64,
        min_lsn: Option<u64>,
    ) -> DbResult<Option<(u64, Option<Bytes>)>> {
        if expected_schema == 0 || metadata(k) || dual_source(k) || codec::is_idem_key(k) {
            return Ok(None);
        }
        let Ok(f) = frame() else {
            return Ok(None);
        };
        if !f.is_lazy() {
            return Ok(None);
        }
        let Some(cat) = self.catalog.read().clone() else {
            return Ok(None);
        };
        if cat.version != expected_schema
            || !self.tx.cluster.is_meta_lease_valid_for_catalog(cat.version)
        {
            return Ok(None);
        }
        let id = self.route(&cat, k)?;
        self.tx
            .cluster
            .fast_lease_point(id, cat.version, min_lsn.unwrap_or(0), Bytes::copy_from_slice(k))
            .await
    }
    async fn try_fast_lease_range_limit(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        reverse: bool,
        col_mask: Option<&[bool]>,
        expected_schema: u64,
        min_lsn: Option<u64>,
    ) -> DbResult<Option<(u64, Vec<(Bytes, Bytes)>)>> {
        if expected_schema == 0
            || start >= end
            || limit == 0
            || limit > 1024
            || metadata(start)
            || dual_source(start)
            || codec::is_idem_key(start)
            || start.len() < 15
            || start[0] != codec::NS_TENANT
            || start[9] != codec::TENANT_NS_DATA
            || start[14] != codec::DATA_TAG_ROW
        {
            return Ok(None);
        }
        let Ok(f) = frame() else {
            return Ok(None);
        };
        if !f.is_lazy() {
            return Ok(None);
        }
        let Some(cat) = self.catalog.read().clone() else {
            return Ok(None);
        };
        if cat.version != expected_schema
            || !self.tx.cluster.is_meta_lease_valid_for_catalog(cat.version)
        {
            return Ok(None);
        }
        let (Some(ids), _) = self.group_ids_for_range_cat(&cat, start, end)? else {
            return Ok(None);
        };
        if ids.len() != 1 {
            return Ok(None);
        }
        self.tx
            .cluster
            .fast_lease_range_limit(
                ids[0],
                cat.version,
                min_lsn.unwrap_or(0),
                Bytes::copy_from_slice(start),
                Bytes::copy_from_slice(end),
                limit,
                reverse,
                col_mask.map(<[bool]>::to_vec),
            )
            .await
    }
    async fn try_fast_single_insert(
        &self,
        tid: u64,
        expected_schema: u64,
        row_key: Bytes,
        row_val: Bytes,
        receipt_id: &str,
        min_ts: u64,
    ) -> DbResult<Option<u64>> {
        if expected_schema == 0 {
            return Ok(None);
        }
        let Some((c, f, cat, floor_ts)) = self.fast_write_begin() else {
            return Ok(None);
        };
        if cat.version != expected_schema {
            return Ok(None);
        }
        let id = self.route(&cat, &row_key)?;
        let Some((receipt_key, receipt_val)) = self.fast_single_receipt(tid, id, receipt_id) else {
            return Ok(None);
        };
        let op = simpledb_server::native::FastWriteOp::Insert {
            tenant: tid,
            instance: c.instance(),
            schema: cat.version,
            min_ts: min_ts.max(floor_ts),
            guard: None,
            row_key,
            row_val,
            receipt_key,
            receipt_val,
        };
        match c.fast_single_write(id, op).await? {
            Some((commit_ts, _)) => {
                c.record_refresh(true);
                f.poisoned.store(true, std::sync::atomic::Ordering::Release);
                Ok(Some(commit_ts))
            }
            None => Ok(None),
        }
    }
    async fn try_fast_atomic_update(
        &self,
        tid: u64,
        expected_schema: u64,
        row_key: Bytes,
        expected_cols: u16,
        patches: &[codec::RowColPatch],
        receipt_id: &str,
        min_ts: u64,
    ) -> DbResult<Option<(u64, u64)>> {
        if expected_schema == 0 {
            return Ok(None);
        }
        let Some((c, f, cat, floor_ts)) = self.fast_write_begin() else {
            return Ok(None);
        };
        if cat.version != expected_schema {
            return Ok(None);
        }
        let id = self.route(&cat, &row_key)?;
        let Some((receipt_key, receipt_val)) = self.fast_single_receipt(tid, id, receipt_id) else {
            return Ok(None);
        };
        let op = simpledb_server::native::FastWriteOp::AtomicUpdate {
            tenant: tid,
            instance: c.instance(),
            schema: cat.version,
            min_ts: min_ts.max(floor_ts),
            guard: None,
            row_key,
            expected_cols,
            patches: patches.to_vec(),
            receipt_key,
            receipt_val,
        };
        match c.fast_single_write(id, op).await? {
            Some((commit_ts, aff)) => {
                c.record_refresh(true);
                f.poisoned.store(true, std::sync::atomic::Ordering::Release);
                Ok(Some((commit_ts, aff)))
            }
            None => Ok(None),
        }
    }
    async fn try_fast_single_shard_batch_insert(
        &self,
        tid: u64,
        expected_schema: u64,
        rows: Vec<(Bytes, Bytes)>,
        extra_writes: Vec<(Bytes, Bytes)>,
        receipt_id: &str,
        min_ts: u64,
    ) -> DbResult<Option<u64>> {
        if expected_schema == 0 || rows.is_empty() || rows.len() > 4096 || extra_writes.len() > 16_384 {
            return Ok(None);
        }
        let Some((c, f, cat, floor_ts)) = self.fast_write_begin() else {
            return Ok(None);
        };
        if cat.version != expected_schema {
            return Ok(None);
        }
        let generated = if receipt_id.is_empty() {
            if simpledb_server::native::receipt::current().is_some() {
                return Ok(None);
            }
            None
        } else {
            let Some(g) = simpledb_server::native::receipt::current() else {
                return Ok(None);
            };
            if g.original_key(tid)
                != codec::encode_idem_key(tid, &codec::tx_receipt_idem_key(receipt_id))
            {
                return Ok(None);
            }
            Some(g)
        };
        let first_gid = self.route(&cat, &rows[0].0)?;
        let mut all_same_group = true;
        for (rk, _) in rows.iter().skip(1) {
            if self.route(&cat, rk)? != first_gid {
                all_same_group = false;
                break;
            }
        }
        if all_same_group {
            for (ek, _) in &extra_writes {
                if self.route(&cat, ek)? != first_gid {
                    all_same_group = false;
                    break;
                }
            }
        }
        let receipt_val = if generated.is_some() {
            let exp = simpledb_common::now_unix_ms().saturating_add(self.receipt_ttl_ms);
            codec::encode_idem_value(exp, b"OK")
        } else {
            Bytes::new()
        };
        // Case 1: All rows and secondary index entries route to a single shard -> 0/1-hop
        // `FastWriteOp::InsertBatch` (single-shard FastBatch with Strict S3 archive barrier in Mode::Strict).
        if all_same_group {
            let receipt_opt = match &generated {
                Some(g) => {
                    let target_bucket = self.placement_bucket_for_group(g, first_gid);
                    let rk = g.place_bucket(tid, target_bucket);
                    (self.receipt_group(&rk) == first_gid).then_some(rk)
                }
                None => Some(Bytes::new()),
            };
            if let Some(receipt_key) = receipt_opt {
                let op = simpledb_server::native::FastWriteOp::InsertBatch {
                    tenant: tid,
                    instance: c.instance(),
                    schema: cat.version,
                    min_ts: min_ts.max(floor_ts),
                    guard: None,
                    rows,
                    extra_writes,
                    receipt_key,
                    receipt_val,
                };
                return match c.fast_single_write(first_gid, op).await? {
                    Some((commit_ts, _)) => {
                        c.record_refresh(true);
                        f.poisoned.store(true, std::sync::atomic::Ordering::Release);
                        Ok(Some(commit_ts))
                    }
                    None => Ok(None),
                };
            }
        }
        // Case 2: Multi-shard batch -> direct 1-RTT `Protocol::AsyncOneRtt` commit in Balanced mode ONLY.
        // BUG-C1 invariant: `Protocol::AsyncOneRtt` is strictly FORBIDDEN in `Mode::Strict`;
        // multi-shard batches in `Mode::Strict` fall back to normal Strict 2PC (`Protocol::Two`).
        if c.spec.dr.mode != Mode::Balanced || c.baseline.two_phase {
            return Ok(None);
        }
        let ctx = f.ensure_read().await?;
        if ctx.cat.version != cat.version || (min_ts > 0 && ctx.snap.ts < min_ts) {
            return Ok(None);
        }
        // Strict PRIMARY KEY uniqueness is enforced atomically on each participant shard
        // leader during `Prepare` via `absent_batch = true` (`row_absent_keys` ->
        // `batch_conditional_start` -> `validate_batch_insert`), avoiding a redundant
        // cross-shard pre-read RTT while keeping secondary index writes outside the check.
        let mut groups = Changes::new();
        for (rk, rv) in rows {
            let gid = self.route(&ctx.cat, &rk)?;
            groups
                .entry(gid)
                .or_default()
                .push(WriteOp::Put { key: rk, value: rv });
        }
        for (ek, ev) in extra_writes {
            let gid = self.route(&ctx.cat, &ek)?;
            groups
                .entry(gid)
                .or_default()
                .push(WriteOp::Put { key: ek, value: ev });
        }
        let primary = if let Some(g) = generated {
            let target_bucket = self.placement_bucket_for_groups(&g, None, &groups);
            let receipt_key = g.place_bucket(tid, target_bucket);
            let primary = self.receipt_group(&receipt_key);
            groups.entry(primary).or_default().push(WriteOp::Put {
                key: receipt_key,
                value: receipt_val,
            });
            primary
        } else {
            let Some(&p) = groups.keys().next() else {
                return Ok(None);
            };
            p
        };
        let start = ctx.snap.clone();
        let mut ticket = start.ticket;
        let deadline = tokio::time::Instant::now() + self.commit_deadline;
        loop {
            while ticket.sealing {
                if tokio::time::Instant::now() >= deadline {
                    return Err(pending("waiting for all data groups to seal"));
                }
                ticket = c.refresh_admission(&start, ticket, deadline).await?;
            }
            if ticket.schema != start.ticket.schema {
                return Ok(None);
            }
            let mut plan = self.tx.plan(&start, tid, primary, vec![], &groups)?;
            if plan.protocol == Protocol::Async {
                plan.protocol = Protocol::AsyncOneRtt;
            }
            plan.round = ticket.round;
            plan.guard = ticket.guard;
            let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
            if budget.is_zero() {
                return Err(pending("transaction admission timeout"));
            }
            match self
                .tx
                .commit_for_statement(&plan, groups.clone(), budget, false, None, true)
                .await
            {
                Ok((commit_ts, _)) => {
                    c.record_refresh(true);
                    f.poisoned.store(true, std::sync::atomic::Ordering::Release);
                    return Ok(Some(commit_ts));
                }
                Err(e) if retry_round(&e) => {
                    ticket = c.refresh_admission(&start, ticket, deadline).await?;
                }
                Err(DbError::WriteConflict(_)) => return Ok(None),
                Err(e) => return Err(e),
            }
        }
    }
    async fn prefetch_points(&self, keys: &[Bytes], ts: u64) -> DbResult<()> {
        if keys.len() < 2 || keys.len() > 4 {
            return Ok(());
        }
        let Ok(f) = frame() else {
            return Ok(());
        };
        let Ok(r) = f.ensure_read().await else {
            return Ok(());
        };
        let mut items: Vec<(u64, Bytes)> = Vec::with_capacity(keys.len());
        for k in keys {
            if metadata(k) || dual_source(k) || codec::is_idem_key(k) || k.len() > 512 {
                continue;
            }
            let Ok(id) = self.route(&r.cat, k) else {
                continue;
            };
            if !items.iter().any(|(g, ek)| *g == id && ek == k) {
                items.push((id, k.clone()));
            }
        }
        if items.len() < 2 {
            return Ok(());
        }
        let futs = items.into_iter().map(|(id, k)| {
            let r = r.clone();
            async move {
                let _ = r.small_point(id, &k, ts).await;
            }
        });
        futures::future::join_all(futs).await;
        Ok(())
    }
    async fn wait_for_lsn(&self, min: u64, _timeout: Duration) -> DbResult<u64> {
        let local = frame()?.ensure_read().await?.snap.ts;
        if local < min {
            return Err(DbError::ReplicaStale {
                local_lsn: local,
                required_lsn: min,
            });
        }
        Ok(local)
    }
    async fn get_raw_with_ts(&self, k: &[u8], ts: u64) -> DbResult<Option<(u64, Bytes)>> {
        let r = frame()?.ensure_read().await?;
        if dual_source(k) {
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
        let r = frame()?.ensure_read().await?;
        let mut out: Vec<Option<Bytes>> = vec![None; keys.len()];
        let mut by_shard: BTreeMap<u64, Vec<(usize, Bytes)>> = BTreeMap::new();
        let mut seq_indices: Vec<usize> = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            if dual_source(k) {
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
        let r = frame()?.ensure_read().await?;
        if dual_source(k) {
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
            let r = frame()?.ensure_read().await?;
            let shards = self.shards_for_range(&r, s, e).await?;
            if shards.is_empty() {
                return Ok(());
            }
            if shards.len() > 1 {
                let mut cursors = ShardCursor::open_all(shards, s, e, ts, PAGE, false).await?;
                let mut seek = Vec::new();
                while let Some(idx) = ShardCursor::pick_best(&cursors, false) {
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
                                    cursors[ci].apply_page(p, false);
                                }
                            }
                            continue;
                        }
                        _ => {}
                    }
                    if cursors[idx].buf.is_empty() && !cursors[idx].exhausted {
                        cursors[idx].refill(ts, PAGE, false).await?;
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
        let target_bucket = self.placement_bucket_for_group(&generated, group);
        let placed = generated.place_bucket(tid, target_bucket);
        self.receipt_group(&placed) == group
    }
    fn can_defer_batch_insert(&self, _tid: u64, rows: usize) -> bool {
        let c = &self.tx.cluster;
        rows >= 2
            && c.optimizations.conditional
            && c.spec.dr.mode == Mode::Balanced
            && COMMIT_PIN.try_with(|_| ()).is_err()
            && simpledb_server::native::receipt::current().is_some()
    }
    async fn commit_insert_if_absent(
        &self,
        tid: u64,
        ops: Vec<WriteOp>,
        _dur: Durability,
        key: Bytes,
    ) -> DbResult<u64> {
        self.commit_ops(tid, ops, Some(key), false).await
    }
    async fn commit_batch_insert_if_absent(
        &self,
        tid: u64,
        ops: Vec<WriteOp>,
        _dur: Durability,
    ) -> DbResult<u64> {
        self.commit_ops(tid, ops, None, true).await
    }
    async fn commit_batch(&self, tid: u64, ops: Vec<WriteOp>, _dur: Durability) -> DbResult<u64> {
        self.commit_ops(tid, ops, None, false).await
    }
}
impl Store {
    async fn purge_tenant_catalog(&self, tid: TenantId, floor_ts: u64) -> DbResult<()> {
        let c = &self.tx.cluster;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let snap = self.snapshot(floor_ts, None).await?;
            let Some(change) = snap.cat.purge_tenant(tid) else {
                if let Ok(f) = frame() {
                    *f.current.write() = Some(snap);
                }
                return Ok(());
            };
            let id = Uuid::new_v4();
            let begun = match c.begin_change_with_retry(id, change).await {
                Ok(j) => j,
                Err(DbError::WriterFenced) if tokio::time::Instant::now() < deadline => continue,
                Err(e) => return Err(e),
            };
            let job = match c.finish_change(id, true).await {
                Ok(j) => j,
                Err(e) => {
                    tracing::debug!(
                        job = %id,
                        tid,
                        %e,
                        "checking tenant catalog purge outcome after incomplete acknowledgement"
                    );
                    c.confirm_change(&begun, true)
                        .await
                        .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))?
                }
            };
            if job.final_at.is_none() || !job.decision.is_some_and(|d| d.commit) {
                if tokio::time::Instant::now() < deadline {
                    continue;
                }
                return Err(stale());
            }
            // Refresh Store's cached catalog and the active Frame (if any) so the subsequent
            // tenant slug deletion in `TenantRegistry::delete_tenant` sees the updated schema version.
            let fresh = self.snapshot(snap.snap.ts.max(floor_ts), None).await?;
            if let Ok(f) = frame() {
                *f.current.write() = Some(fresh);
            }
            return Ok(());
        }
    }
    async fn commit_ops(
        &self,
        tid: u64,
        ops: Vec<WriteOp>,
        absent: Option<Bytes>,
        absent_batch: bool,
    ) -> DbResult<u64> {
        let f = frame()?;
        if (absent.is_some() || absent_batch)
            && (ops.is_empty() || ops.iter().any(|op| metadata(op.key())))
        {
            return Err(stale());
        }
        // ANALYZE (including auto-analyze) must not fence concurrent writers.
        // Keep DDL and its stats tombstones together in the catalog decision.
        let ddl = ops.iter().any(|op| {
            metadata(op.key()) && !matches!(op, WriteOp::Put { key, .. } if table_stats(key))
        });
        // Zero-Meta-RTT interactive commit fast path: when `/v1/tx/commit` entered lazily
        // (`f.is_lazy()`) and `COMMIT_PIN` carries the transaction's pinned `start` snapshot
        // from `BEGIN`, reuse `start` + `cached_catalog()` whenever the node's bounded Meta
        // lease confirms the round/schema/security_epoch is current and not sealing.
        let pinned_fast = if !ddl && self.tx.cluster.spec.dr.mode == Mode::Balanced && f.is_lazy() {
            let max_bl = COMMIT_KEY_BASELINES
                .try_with(|m| m.values().copied().max().unwrap_or(0))
                .unwrap_or(0);
            COMMIT_PIN
                .try_with(|pin| pin.0.clone().downcast::<Snapshot>().ok())
                .ok()
                .flatten()
                .and_then(|start| {
                    let c = &self.tx.cluster;
                    let cat = self.catalog.read().clone()?;
                    let (sealing, round, schema) = c.leased_clock_summary(cat.version)?;
                    (start.instance == c.instance()
                        && cat.version == start.ticket.schema
                        && !sealing
                        && round == start.ticket.round
                        && schema == start.ticket.schema
                        && (max_bl <= start.ts || start.ticket.guard.next_commit(max_bl).is_ok()))
                        .then_some((start, cat))
                })
        } else {
            None
        };
        let (snap_ref, cat_ref, ctx_hold);
        if let Some((start, cat)) = pinned_fast {
            if ops.is_empty() {
                return Ok(start.ts);
            }
            ctx_hold = None;
            (snap_ref, cat_ref) = (start, cat);
        } else {
            let ctx = f.ensure_read().await?;
            if ops.is_empty() {
                return Ok(ctx.snap.ts);
            }
            (snap_ref, cat_ref) = (ctx.snap.clone(), ctx.cat.clone());
            ctx_hold = Some(ctx);
        }
        let is_jpath_alloc = !ops.is_empty() && ops.iter().all(|op| jpath(op.key()));
        let (ts, next, terminal) = if ddl {
            let ctx = match ctx_hold {
                Some(c) => c,
                None => f.ensure_read().await?,
            };
            (self.commit_catalog(&f, &ctx, tid, ops).await?, None, false)
        } else {
            match self
                .commit_data(&snap_ref, &cat_ref, tid, ops, absent, absent_batch)
                .await
            {
                Ok(v) => v,
                Err(e @ DbError::WriteConflict(_)) if is_jpath_alloc => {
                    // CD-12: Refresh the active frame snapshot on `jpath_seq` MVCC conflict so
                    // `CatalogManager::get_or_alloc_path_ids_batch`'s retry immediately observes
                    // the winning node's committed `jpath/` and `jpath_seq/` entries!
                    if let Ok(fresh) = self.snapshot(snap_ref.ts, None).await {
                        *f.current.write() = Some(fresh);
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        };
        let c = &self.tx.cluster;
        c.record_refresh(terminal);
        if c.optimizations.trace {
            let trace_id = TRACE_ID.try_with(Clone::clone).unwrap_or_default();
            tracing::debug!(target:"simpledb::native_perf", %trace_id, start=snap_ref.ts, commit=ts,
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
            Some(pin) if pin.ts > ts && pin.instance == snap_ref.instance => {
                self.bind_snapshot(pin, None).await
            }
            _ => self.snapshot(ts, None).await,
        };
        match refreshed {
            Ok(r) => *f.current.write() = Some(r),
            Err(_) => f.poisoned.store(true, std::sync::atomic::Ordering::Release),
        }
        Ok(ts)
    }
}

pub(super) fn datum_matches_data_type(
    col_dt: &simpledb_common::DataType,
    d: &simpledb_common::Datum,
) -> bool {
    use simpledb_common::{DataType as Dt, Datum as D};
    match col_dt {
        Dt::Boolean => matches!(d, D::Bool(_)),
        Dt::TinyInt | Dt::SmallInt | Dt::MediumInt | Dt::Int | Dt::BigInt => {
            matches!(d, D::Int64(_))
        }
        Dt::UnsignedTinyInt
        | Dt::UnsignedSmallInt
        | Dt::UnsignedMediumInt
        | Dt::UnsignedInt
        | Dt::Year => matches!(d, D::Int64(_) | D::UInt64(_)),
        Dt::UnsignedBigInt | Dt::Bit(_) => matches!(d, D::UInt64(_)),
        Dt::Float | Dt::Double => matches!(d, D::Float64(_)),
        Dt::Decimal { .. } => matches!(d, D::Decimal(_) | D::WideDecimal(_)),
        Dt::Date => matches!(d, D::Date(_)),
        Dt::DateTime | Dt::DateTimeFsp(_) | Dt::Timestamp | Dt::TimestampFsp(_) => {
            matches!(d, D::Timestamp(_))
        }
        Dt::Time | Dt::TimeFsp(_) => matches!(d, D::Time(_)),
        Dt::Varchar(_) | Dt::Text => matches!(d, D::String(_)),
        Dt::Binary(_) | Dt::Varbinary(_) | Dt::Blob => matches!(d, D::Bytes(_)),
        _ => false,
    }
}

fn decode_tuple_prefix(
    mut bytes: &[u8],
    col_dts: &[&simpledb_common::DataType],
) -> Option<(Vec<simpledb_common::Datum>, bool)> {
    let mut vals = Vec::with_capacity(col_dts.len());
    for &dt in col_dts {
        let (d, rem) = codec::decode_datum_memcomparable(bytes).ok()?;
        if !datum_matches_data_type(dt, &d) {
            return None;
        }
        vals.push(d);
        bytes = rem;
    }
    Some((vals, bytes.is_empty()))
}

fn map_pids_to_groups(
    spec: &ClusterSpec,
    part: &simpledb_catalog::PartitionSpec,
    pids: Vec<u32>,
    preserve_disjoint_order: bool,
) -> DbResult<Option<(Vec<u64>, bool)>> {
    let mut ordered_groups: Vec<u64> = Vec::with_capacity(pids.len());
    let mut all_distinct = true;
    for pid in pids {
        let Some(pl) = part
            .placement_for(pid)
            .filter(|p| p.state != simpledb_catalog::PartitionState::Retired)
        else {
            return Ok(None);
        };
        let gid = group_id(spec, &pl.cell_id)?;
        if ordered_groups.contains(&gid) {
            all_distinct = false;
        } else {
            ordered_groups.push(gid);
        }
    }
    let disjoint = if preserve_disjoint_order {
        all_distinct
    } else {
        ordered_groups.len() <= 1
    };
    Ok(Some((ordered_groups, disjoint)))
}

/// Return the column slot positions within `idx.columns` corresponding to `part.partition_columns()`
/// iff `idx` is a local BTree index containing EVERY partition column WITHOUT prefix truncation.
#[inline]
pub(super) fn local_btree_part_slots(
    part: &simpledb_catalog::PartitionSpec,
    idx: &simpledb_catalog::IndexDef,
) -> Option<Vec<usize>> {
    if idx.is_global || !matches!(idx.kind, simpledb_catalog::IndexKind::BTree) {
        return None;
    }
    let pcols = part.partition_columns();
    if pcols.is_empty() {
        return None;
    }
    let mut slots = Vec::with_capacity(pcols.len());
    for pc in pcols {
        let slot = idx.columns.iter().position(|c| c.eq_ignore_ascii_case(pc))?;
        if idx.col_prefix_len(slot).is_some() {
            return None;
        }
        slots.push(slot);
    }
    Some(slots)
}

#[inline]
pub(super) fn is_local_non_unique_btree_index(
    schema: &simpledb_catalog::TableSchema,
    idx: &simpledb_catalog::IndexDef,
) -> bool {
    schema.partition.is_some()
        && !idx.is_global
        && !idx.is_unique
        && matches!(idx.kind, simpledb_catalog::IndexKind::BTree)
}

#[inline]
pub(super) fn is_local_unique_btree_index(
    schema: &simpledb_catalog::TableSchema,
    idx: &simpledb_catalog::IndexDef,
) -> bool {
    idx.is_unique
        && schema
            .partition
            .as_ref()
            .is_some_and(|part| local_btree_part_slots(part, idx).is_some())
}

#[inline]
pub(super) fn is_colocated_local_btree_index(
    schema: &simpledb_catalog::TableSchema,
    idx: &simpledb_catalog::IndexDef,
) -> bool {
    is_local_non_unique_btree_index(schema, idx) || is_local_unique_btree_index(schema, idx)
}

#[inline]
pub(super) fn is_local_inverted_index(
    schema: &simpledb_catalog::TableSchema,
    idx: &simpledb_catalog::IndexDef,
) -> bool {
    schema.partition.is_some()
        && !idx.is_global
        && matches!(idx.kind, simpledb_catalog::IndexKind::Inverted(_))
}

#[inline]
fn decoded_index_datum_matches_col(
    col: &simpledb_catalog::ColumnDef,
    d: &simpledb_common::Datum,
) -> bool {
    match (&col.data_type, d) {
        (_, simpledb_common::Datum::Null) => col.nullable,
        (
            simpledb_common::DataType::Varchar(_) | simpledb_common::DataType::Text,
            simpledb_common::Datum::String(_) | simpledb_common::Datum::Bytes(_),
        ) if col.collation.normalizes_keys() => true,
        (simpledb_common::DataType::Enum(_), simpledb_common::Datum::Enum(_, _)) => true,
        (dt, val) => datum_matches_data_type(dt, val),
    }
}

/// Route a physical tenant data key belonging to partitioned table `schema` to its owning
/// partition shard group ID, co-locating base rows, out-of-line blobs, local non-unique BTree
/// indexes, local UNIQUE BTree indexes (without prefix truncation on partition columns), and
/// local JSON Inverted indexes on the exact same shard as their owning base row.
pub(super) fn route_partitioned_data_key(
    spec: &ClusterSpec,
    schema: &simpledb_catalog::TableSchema,
    k: &[u8],
) -> DbResult<Option<u64>> {
    let Some(part) = schema.partition.as_ref() else {
        return Ok(None);
    };
    let pid = if k[14] == codec::DATA_TAG_ROW {
        Some(simpledb_sql::dist_plan::partition_for_pk(schema, &k[15..])?)
    } else if k[14] == codec::DATA_TAG_BLOB && k.len() >= 17 {
        // `encode_blob_key` layout: `[14-byte header | DATA_TAG_BLOB | pk_bytes | col_id(u16)]`.
        Some(simpledb_sql::dist_plan::partition_for_pk(
            schema,
            &k[15..k.len() - 2],
        )?)
    } else if k[14] == codec::DATA_TAG_INDEX && k.len() >= 19 {
        let idx_id = u32::from_be_bytes(k[15..19].try_into().unwrap());
        if let Some(idx) = schema.indexes.iter().find(|i| i.index_id == idx_id) {
            if is_local_non_unique_btree_index(schema, idx) {
                let pk =
                    codec::extract_pk_from_btree_index_key(k, idx.columns.len(), &idx.col_desc)?;
                if pk.is_empty() {
                    None
                } else {
                    Some(simpledb_sql::dist_plan::partition_for_pk(schema, pk)?)
                }
            } else if idx.is_unique
                && let Some(part_slots) = local_btree_part_slots(part, idx)
            {
                let (part_vals, trailing) = codec::extract_btree_index_key_cols(
                    k,
                    idx.columns.len(),
                    &idx.col_desc,
                    &part_slots,
                )?;
                let pid = if trailing.is_empty() {
                    part.route_values(&part_vals)?
                } else {
                    simpledb_sql::dist_plan::partition_for_pk(schema, trailing)?
                };
                Some(pid)
            } else {
                None
            }
        } else {
            None
        }
    } else if k[14] == codec::DATA_TAG_INVERTED && k.len() >= 24 {
        let idx_id = u32::from_be_bytes(k[15..19].try_into().unwrap());
        if schema
            .indexes
            .iter()
            .any(|i| i.index_id == idx_id && is_local_inverted_index(schema, i))
        {
            let pk = codec::extract_pk_from_inverted_index_key(k)?;
            if pk.is_empty() {
                None
            } else {
                Some(simpledb_sql::dist_plan::partition_for_pk(schema, pk)?)
            }
        } else {
            None
        }
    } else {
        None
    };
    let Some(pid) = pid else {
        return Ok(None);
    };
    let pl = part.placement_for(pid).ok_or_else(stale)?;
    Ok(Some(group_id(spec, &pl.cell_id)?))
}

fn range_pk0_ordered_groups(
    spec: &ClusterSpec,
    schema: &simpledb_catalog::TableSchema,
    part: &simpledb_catalog::PartitionSpec,
) -> DbResult<Option<(Vec<u64>, bool)>> {
    let simpledb_catalog::PartitionStrategy::Range { column, .. } = &part.strategy else {
        return Ok(None);
    };
    let pk_cols = schema.pk_col_indices();
    if pk_cols.is_empty()
        || schema.column_index(column) != Some(pk_cols[0])
        || schema.columns[pk_cols[0]].collation.normalizes_keys()
        || matches!(
            schema.columns[pk_cols[0]].data_type,
            simpledb_common::DataType::Enum(_)
        )
    {
        return Ok(None);
    }
    let pids = part.prune_range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded);
    map_pids_to_groups(spec, part, pids, true)
}

/// Prune a physical range scan `[s, e)` on a co-located local BTree index (UNIQUE or non-unique).
///
/// 1. If `[s, e)` pins every partition column to an exact single value (common prefix covering
///    all partition column slots with `e <= prefix_end(&s[..cut])`), prunes directly to the single
///    target partition shard (`disjoint = true`).
/// 2. If the index's leading ASC un-prefixed column(s) match a `Range` / `RangeExpr` /
///    `RangeColumns` / single-column `List` partition key, prunes to overlapping partition shards.
/// 3. For non-unique exact full-column equality prefix scans on `Range`-partitioned `pk_cols[0]`,
///    preserves strictly disjoint ascending shard order via trailing `pk_bytes`.
pub(super) fn prune_local_btree_index_range(
    spec: &ClusterSpec,
    schema: &simpledb_catalog::TableSchema,
    part: &simpledb_catalog::PartitionSpec,
    idx: &simpledb_catalog::IndexDef,
    s: &[u8],
    e: &[u8],
) -> DbResult<Option<(Vec<u64>, bool)>> {
    if let Some(part_slots) = local_btree_part_slots(part, idx) {
        let need_cols = part_slots.iter().copied().max().unwrap() + 1;
        if let Ok((part_vals, rem)) =
            codec::extract_btree_index_prefix_cols(s, need_cols, &idx.col_desc, &part_slots)
        {
            let cut = s.len() - rem.len();
            if codec::prefix_end(&s[..cut]).is_some_and(|pe| e <= pe.as_ref()) {
                let pcols = part.partition_columns();
                let types_ok = pcols.iter().zip(&part_vals).all(|(pc, val)| {
                    schema
                        .column_index(pc)
                        .is_some_and(|ci| decoded_index_datum_matches_col(&schema.columns[ci], val))
                });
                if types_ok
                    && let Ok(pid) = part.route_values(&part_vals)
                    && let Some(pl) = part
                        .placement_for(pid)
                        .filter(|p| p.state != simpledb_catalog::PartitionState::Retired)
                {
                    let gid = group_id(spec, &pl.cell_id)?;
                    return Ok(Some((vec![gid], true)));
                }
            }
        }
    }
    let mut asc_prefix_cols = Vec::with_capacity(idx.columns.len());
    for (slot, name) in idx.columns.iter().enumerate() {
        if idx.is_col_desc(slot) || idx.col_prefix_len(slot).is_some() {
            break;
        }
        let Some(ci) = schema.column_index(name) else {
            break;
        };
        asc_prefix_cols.push(ci);
    }
    if !asc_prefix_cols.is_empty()
        && let Some(res) =
            prune_key_range_for_leading_cols(spec, schema, part, &asc_prefix_cols, 19, s, e)?
    {
        return Ok(Some(res));
    }
    if !idx.is_unique
        && codec::is_exact_btree_index_eq_prefix(s, e, idx.columns.len(), &idx.col_desc)
    {
        return range_pk0_ordered_groups(spec, schema, part);
    }
    Ok(None)
}

/// Prune/order a physical range scan `[s, e)` on a co-located local JSON Inverted index.
/// For exact value equality scans on `Range`-partitioned `pk_cols[0]`, trailing `pk_bytes`
/// yield strictly disjoint ascending key order across partition shards; all other scans fan
/// out across all active partition shards and k-way merge cleanly.
pub(super) fn prune_local_inverted_index_range(
    spec: &ClusterSpec,
    schema: &simpledb_catalog::TableSchema,
    part: &simpledb_catalog::PartitionSpec,
    s: &[u8],
    e: &[u8],
) -> DbResult<Option<(Vec<u64>, bool)>> {
    if codec::is_exact_inverted_val_eq_prefix(s, e) {
        return range_pk0_ordered_groups(spec, schema, part);
    }
    Ok(None)
}

/// Prune a physical row-key range `[s, e)` against `part` for `Range`, `RangeExpr`,
/// `RangeColumns`, and single-column `List` strategies across all Wave 1 + standard column types.
pub(super) fn prune_row_range_for_schema(
    spec: &ClusterSpec,
    schema: &simpledb_catalog::TableSchema,
    part: &simpledb_catalog::PartitionSpec,
    s: &[u8],
    e: &[u8],
) -> DbResult<Option<(Vec<u64>, bool)>> {
    let pk_cols = schema.pk_col_indices();
    prune_key_range_for_leading_cols(spec, schema, part, &pk_cols, 15, s, e)
}

fn prune_key_range_for_leading_cols(
    spec: &ClusterSpec,
    schema: &simpledb_catalog::TableSchema,
    part: &simpledb_catalog::PartitionSpec,
    key_cols: &[usize],
    header_len: usize,
    s: &[u8],
    e: &[u8],
) -> DbResult<Option<(Vec<u64>, bool)>> {
    use simpledb_catalog::PartitionStrategy;
    if key_cols.is_empty() || s.len() < header_len {
        return Ok(None);
    }
    let k0 = key_cols[0];
    let k0_col = &schema.columns[k0];
    if k0_col.collation.normalizes_keys()
        || matches!(k0_col.data_type, simpledb_common::DataType::Enum(_))
    {
        return Ok(None);
    }
    let (leading_col, strategy_ordered) = match &part.strategy {
        PartitionStrategy::Range { column, .. } => (column.as_str(), true),
        PartitionStrategy::RangeExpr { column, expr, .. } => (column.as_str(), expr.is_monotonic()),
        PartitionStrategy::RangeColumns { columns, .. } => {
            let Some(first) = columns.first() else {
                return Ok(None);
            };
            let prefix_matches = columns.len() <= key_cols.len()
                && columns.iter().zip(key_cols).all(|(c, &ki)| {
                    schema.column_index(c) == Some(ki)
                        && !schema.columns[ki].collation.normalizes_keys()
                        && !matches!(
                            schema.columns[ki].data_type,
                            simpledb_common::DataType::Enum(_)
                        )
                });
            if prefix_matches && columns.len() > 1 {
                let col_dts: Vec<&simpledb_common::DataType> = columns
                    .iter()
                    .filter_map(|c| schema.column_index(c).map(|i| &schema.columns[i].data_type))
                    .collect();
                let lo_tup = (s.len() > header_len)
                    .then(|| decode_tuple_prefix(&s[header_len..], &col_dts).map(|(v, _)| v))
                    .flatten();
                let hi_tup = (e.len() > header_len && e[..header_len] == s[..header_len])
                    .then(|| decode_tuple_prefix(&e[header_len..], &col_dts))
                    .flatten();
                if lo_tup.is_some() || hi_tup.is_some() {
                    let lo_b = lo_tup
                        .as_deref()
                        .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Included);
                    let hi_b = match &hi_tup {
                        Some((v, true)) => std::ops::Bound::Excluded(v.as_slice()),
                        Some((v, false)) => std::ops::Bound::Included(v.as_slice()),
                        None => std::ops::Bound::Unbounded,
                    };
                    let pids = part.prune_range_columns(lo_b, hi_b);
                    return map_pids_to_groups(spec, part, pids, true);
                }
            }
            (first.as_str(), prefix_matches)
        }
        PartitionStrategy::List { columns, .. } if columns.len() == 1 => {
            (columns[0].as_str(), false)
        }
        _ => return Ok(None),
    };
    if schema.column_index(leading_col) != Some(k0) {
        return Ok(None);
    }
    let col_dt = &k0_col.data_type;
    let lo_decoded = (s.len() > header_len)
        .then(|| {
            codec::decode_datum_memcomparable(&s[header_len..])
                .ok()
                .filter(|(d, _)| datum_matches_data_type(col_dt, d))
        })
        .flatten();
    let lo_val = lo_decoded.as_ref().map(|(d, _)| d.clone());
    let (mut hi_val, mut hi_excl) = if e.len() > header_len && e[..header_len] == s[..header_len] {
        match codec::decode_datum_memcomparable(&e[header_len..]) {
            Ok((d, rem)) if datum_matches_data_type(col_dt, &d) => (Some(d), rem.is_empty()),
            _ => (None, false),
        }
    } else {
        (None, false)
    };
    // Exact single-key prefix scan `[encode_key([v]), prefix_end(encode_key([v])))`
    // where `prefix_end` mutates variable-length string/binary padding bytes: recover exact `hi = Included(v)`.
    if hi_val.is_none()
        && let Some((ref lv, rem)) = lo_decoded
        && rem.is_empty()
        && !matches!(col_dt, simpledb_common::DataType::Decimal { .. })
        && codec::prefix_end(s).is_some_and(|pe| pe.as_ref() == e)
    {
        hi_val = Some(lv.clone());
        hi_excl = false;
    }
    let lo_b = lo_val
        .as_ref()
        .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Included);
    let hi_b = match &hi_val {
        Some(v) if hi_excl => std::ops::Bound::Excluded(v),
        Some(v) => std::ops::Bound::Included(v),
        None => std::ops::Bound::Unbounded,
    };
    let pids = part.prune_range(lo_b, hi_b);
    map_pids_to_groups(spec, part, pids, strategy_ordered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_catalog::{ColumnDef, PartitionSpec, RangeExpr, TableSchema};
    use simpledb_common::{Collation, DataType, Datum, native::{Backup, Identity, Mode, Node, Placement, Scheduling}};

    fn test_spec() -> ClusterSpec {
        let mut streams = BTreeMap::new();
        streams.insert("c0".into(), vec![1, 2, 3]);
        streams.insert("c1".into(), vec![1, 2, 3]);
        streams.insert("c2".into(), vec![1, 2, 3]);
        ClusterSpec {
            identity: Identity {
                cluster_uuid: Uuid::new_v4(),
                generation: 1,
            },
            bootstrap_id: Uuid::new_v4(),
            voters: 3,
            placement: Placement::PreferZone,
            scheduling: Scheduling::default(),
            dr: Backup {
                root: "s3://bucket/prefix".into(),
                mode: Mode::Balanced,
                interval_ms: 200,
                max_unprotected_bytes: 1 << 20,
                reserve_disk_bytes: 1 << 20,
            },
            nodes: [1u64, 2, 3]
                .into_iter()
                .map(|id| Node {
                    id,
                    store_id: Uuid::new_v4(),
                    host: format!("h{id}"),
                    zone: None,
                    sql: format!("http://127.0.0.1:{}", 18000 + id),
                    internal: format!("http://127.0.0.1:{}", 19000 + id),
                    peer_cert_sha256: None,
                    meta: true,
                    data: true,
                })
                .collect(),
            meta: vec![1, 2, 3],
            streams,
            default_cell: "c0".into(),
        }
    }

    fn mk_schema(cols: Vec<(&str, DataType)>, pk: Vec<&str>, part: PartitionSpec) -> TableSchema {
        TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 10,
            db_id: 1,
            name: "t".into(),
            next_col_id: (cols.len() as u16) + 1,
            columns: cols
                .into_iter()
                .enumerate()
                .map(|(i, (name, data_type))| ColumnDef {
                    col_id: (i + 1) as u16,
                    name: name.into(),
                    data_type,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                })
                .collect(),
            primary_key: pk.into_iter().map(String::from).collect(),
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: Some(part),
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        }
    }

    #[test]
    fn store2_prunes_all_wave1_types_range_expr_range_columns_and_list() {
        let spec = test_spec();
        let cells = vec!["c0".into(), "c1".into(), "c2".into()];

        // 1. Wave 1 types: MediumInt, UnsignedMediumInt, Year, DateTimeFsp(3), Time, TimeFsp(6), Binary, Varbinary, Decimal
        let cases: Vec<(DataType, Datum, Datum, Datum, Datum)> = vec![
            (DataType::MediumInt, Datum::Int64(100), Datum::Int64(200), Datum::Int64(110), Datum::Int64(150)),
            (DataType::UnsignedMediumInt, Datum::UInt64(100), Datum::UInt64(200), Datum::UInt64(110), Datum::UInt64(150)),
            (DataType::Year, Datum::Int64(2020), Datum::Int64(2025), Datum::Int64(2021), Datum::Int64(2024)),
            (
                DataType::DateTimeFsp(3),
                Datum::Timestamp(1_700_000_000_000_000),
                Datum::Timestamp(1_800_000_000_000_000),
                Datum::Timestamp(1_710_000_000_000_000),
                Datum::Timestamp(1_750_000_000_000_000),
            ),
            (
                DataType::Time,
                Datum::Time(3_600_000_000),
                Datum::Time(7_200_000_000),
                Datum::Time(4_000_000_000),
                Datum::Time(6_000_000_000),
            ),
            (
                DataType::TimeFsp(6),
                Datum::Time(3_600_000_000),
                Datum::Time(7_200_000_000),
                Datum::Time(4_000_000_000),
                Datum::Time(6_000_000_000),
            ),
            (
                DataType::Binary(4),
                Datum::Bytes(Bytes::from_static(b"bbbb")),
                Datum::Bytes(Bytes::from_static(b"dddd")),
                Datum::Bytes(Bytes::from_static(b"bccc")),
                Datum::Bytes(Bytes::from_static(b"cccc")),
            ),
            (
                DataType::Varbinary(8),
                Datum::Bytes(Bytes::from_static(b"b0")),
                Datum::Bytes(Bytes::from_static(b"d0")),
                Datum::Bytes(Bytes::from_static(b"b5")),
                Datum::Bytes(Bytes::from_static(b"c5")),
            ),
            (
                DataType::Decimal { precision: 10, scale: 2 },
                Datum::String("100.00".into()).cast_to(&DataType::Decimal { precision: 10, scale: 2 }).unwrap(),
                Datum::String("200.00".into()).cast_to(&DataType::Decimal { precision: 10, scale: 2 }).unwrap(),
                Datum::String("120.50".into()).cast_to(&DataType::Decimal { precision: 10, scale: 2 }).unwrap(),
                Datum::String("180.75".into()).cast_to(&DataType::Decimal { precision: 10, scale: 2 }).unwrap(),
            ),
        ];
        for (dt, b0, b1, q_lo, q_hi) in cases {
            let part = PartitionSpec::new_range(
                "k".into(),
                vec![
                    ("p0".into(), Some(b0)),
                    ("p1".into(), Some(b1)),
                    ("p2".into(), None),
                ],
                &cells,
            )
            .unwrap();
            let schema = mk_schema(vec![("k", dt.clone())], vec!["k"], part.clone());
            let s = codec::encode_row_key(1, 10, &[q_lo]);
            let e = codec::encode_row_key(1, 10, &[q_hi]);
            let (gids, disjoint) = prune_row_range_for_schema(&spec, &schema, &part, &s, &e)
                .unwrap()
                .unwrap_or_else(|| panic!("expected pruning for Wave 1 type {dt:?}"));
            assert_eq!(gids, vec![3], "expected only middle shard (c1 -> group 3) for {dt:?}");
            assert!(disjoint);
        }

        // 2. RangeExpr (YEAR(dt)): prunes Date range to single partition!
        let part_expr = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::Year,
            vec![
                ("p2023".into(), Some(Datum::Int64(2024))),
                ("p2024".into(), Some(Datum::Int64(2025))),
                ("pmax".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let schema_expr = mk_schema(vec![("dt", DataType::Date)], vec!["dt"], part_expr.clone());
        let d2024_start = simpledb_common::types::parse_date_str("2024-01-01").unwrap();
        let d2025_start = simpledb_common::types::parse_date_str("2025-01-01").unwrap();
        let s = codec::encode_row_key(1, 10, &[Datum::Date(d2024_start)]);
        let e = codec::encode_row_key(1, 10, &[Datum::Date(d2025_start)]);
        let (gids, disjoint) =
            prune_row_range_for_schema(&spec, &schema_expr, &part_expr, &s, &e)
                .unwrap()
                .unwrap();
        assert_eq!(gids, vec![3], "YEAR(dt) [2024-01-01, 2025-01-01) must prune to p2024 (c1 -> group 3)");
        assert!(disjoint);

        // 3. RangeColumns multi-column tuple pruning
        let part_rc = PartitionSpec::new_range_columns(
            vec!["a".into(), "b".into()],
            vec![
                ("p0".into(), vec![Some(Datum::Int64(10)), Some(Datum::Int64(5))]),
                ("p1".into(), vec![Some(Datum::Int64(20)), Some(Datum::Int64(5))]),
                ("p2".into(), vec![None, None]),
            ],
            &cells,
        )
        .unwrap();
        let schema_rc = mk_schema(
            vec![("a", DataType::Int), ("b", DataType::Int)],
            vec!["a", "b"],
            part_rc.clone(),
        );
        let s = codec::encode_row_key(1, 10, &[Datum::Int64(10), Datum::Int64(5)]);
        let e = codec::encode_row_key(1, 10, &[Datum::Int64(19), Datum::Int64(1)]);
        let (gids, disjoint) = prune_row_range_for_schema(&spec, &schema_rc, &part_rc, &s, &e)
            .unwrap()
            .unwrap();
        assert_eq!(gids, vec![3], "RANGE COLUMNS tuple must prune to p1 (c1 -> group 3)");
        assert!(disjoint);

        // 4. LIST single-column pruning (both integer range and string prefix scan!)
        let part_list = PartitionSpec::new_list(
            vec!["region".into()],
            false,
            vec![
                ("p_us".into(), vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]], false),
                ("p_eu".into(), vec![vec![Datum::Int64(10)], vec![Datum::Int64(20)]], false),
                ("p_ap".into(), vec![vec![Datum::Int64(30)]], false),
            ],
            &cells,
        )
        .unwrap();
        let schema_list = mk_schema(
            vec![("region", DataType::MediumInt)],
            vec!["region"],
            part_list.clone(),
        );
        let s = codec::encode_row_key(1, 10, &[Datum::Int64(10)]);
        let e = codec::prefix_end(&s).unwrap();
        let (gids, disjoint) =
            prune_row_range_for_schema(&spec, &schema_list, &part_list, &s, &e)
                .unwrap()
                .unwrap();
        assert_eq!(gids, vec![3], "LIST partition for region=10 must prune to p_eu (group 3)");
        assert!(disjoint);

        // LIST COLUMNS on VARCHAR with exact prefix_end single-key scan
        let part_list_str = PartitionSpec::new_list(
            vec!["code".into()],
            true,
            vec![
                ("p_us".into(), vec![vec![Datum::String("us".into())]], false),
                ("p_eu".into(), vec![vec![Datum::String("eu".into())]], false),
            ],
            &cells,
        )
        .unwrap();
        let schema_list_str = mk_schema(
            vec![("code", DataType::Varchar(Some(8)))],
            vec!["code"],
            part_list_str.clone(),
        );
        let s = codec::encode_row_key(1, 10, &[Datum::String("eu".into())]);
        let e = codec::prefix_end(&s).unwrap();
        let (gids, _) = prune_row_range_for_schema(&spec, &schema_list_str, &part_list_str, &s, &e)
            .unwrap()
            .unwrap();
        assert_eq!(gids, vec![3], "LIST COLUMNS VARCHAR 'eu' must prune to p_eu (group 3)");
    }

    #[test]
    fn store1_route_key_fails_closed_without_catalog_or_frame() {
        let spec = test_spec();
        // Verify that a partitioned key with missing placement/catalog errors out rather than returning Ok.
        let part = PartitionSpec::new_range(
            "id".into(),
            vec![("p0".into(), Some(Datum::Int64(10)))],
            &["c0".into()],
        )
        .unwrap();
        let schema = mk_schema(vec![("id", DataType::BigInt)], vec!["id"], part);
        // Key id=999 falls outside all RANGE partitions -> partition_for_pk MUST return Err (fail-closed!).
        let out_of_range_key = codec::encode_row_key(1, 10, &[Datum::Int64(999)]);
        let pk_bytes = &out_of_range_key[15..];
        assert!(
            simpledb_sql::dist_plan::partition_for_pk(&schema, pk_bytes).is_err(),
            "fail-closed: unroutable partitioned key must error, never silently skip lock"
        );
        // Also verify retired placement is never returned by prune_row_range_for_schema.
        let mut retired_part = schema.partition.clone().unwrap();
        retired_part.placements[0].state = simpledb_catalog::PartitionState::Retired;
        let s = codec::encode_row_key(1, 10, &[Datum::Int64(1)]);
        let e = codec::encode_row_key(1, 10, &[Datum::Int64(5)]);
        assert!(
            prune_row_range_for_schema(&spec, &schema, &retired_part, &s, &e)
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn receipt_o1_bucket_routing_colocates_and_matches_lookup_across_12_256_4096_groups() {
        use simpledb_server::native::receipt;

        let select_bucket = |buckets: &[u64],
                             group_to_bucket: &BTreeMap<u64, u16>,
                             g: &receipt::Generated,
                             target_groups: &[u64]|
         -> Option<u16> {
            if target_groups.is_empty() {
                return None;
            }
            if let Some(b) = g.initial_bucket()
                && buckets
                    .get(usize::from(b))
                    .is_some_and(|grp| target_groups.contains(grp))
            {
                return Some(b);
            }
            target_groups
                .iter()
                .find_map(|grp| group_to_bucket.get(grp).copied())
        };

        for num_groups in [12usize, 256, 4096] {
            let buckets: Vec<u64> = (0..receipt::BUCKET_COUNT)
                .map(|b| 2 + (b % num_groups) as u64)
                .collect();
            let group_to_bucket = build_group_to_bucket(&buckets);
            assert_eq!(group_to_bucket.len(), num_groups);

            for target_gid in 2..(2 + num_groups as u64) {
                let buckets_ref = &buckets;
                let map_ref = &group_to_bucket;
                receipt::scope(async move {
                    let original = receipt::generate(true);
                    let generated = receipt::current().unwrap();
                    let target_bucket =
                        select_bucket(buckets_ref, map_ref, &generated, &[target_gid]);
                    let placed_key = generated.place_bucket(7, target_bucket);
                    let put_group = receipt_group_in_buckets(buckets_ref, &placed_key);
                    assert_eq!(
                        put_group, target_gid,
                        "O(1) placement missed target shard {target_gid} in {num_groups}-group cluster"
                    );

                    // Verify GET /v1/tx/status/{id} key parity using response_id(&original).
                    let public_id = receipt::response_id(&original).unwrap();
                    let parsed = Uuid::parse_str(&public_id).expect("valid 32-hex UUID");
                    assert_eq!(parsed.get_version(), Some(uuid::Version::Random));
                    assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122);
                    let status_lookup_key =
                        codec::encode_idem_key(7, &codec::tx_receipt_idem_key(&public_id));
                    assert_eq!(status_lookup_key, placed_key);
                    assert_eq!(
                        receipt_group_in_buckets(buckets_ref, &status_lookup_key),
                        put_group
                    );
                })
                .await;
            }
        }

        // Verify edge cases: empty target group set and unmapped group fall back safely to random UUIDv4.
        let buckets_12: Vec<u64> = (0..receipt::BUCKET_COUNT)
            .map(|b| 2 + (b % 12) as u64)
            .collect();
        let map_12 = build_group_to_bucket(&buckets_12);
        for missing_groups in [&[][..], &[9999u64][..]] {
            receipt::scope(async {
                let original = receipt::generate(true);
                let generated = receipt::current().unwrap();
                let target_bucket =
                    select_bucket(&buckets_12, &map_12, &generated, missing_groups);
                assert!(target_bucket.is_none());
                let placed = generated.place_bucket(7, target_bucket);
                let public_id = receipt::response_id(&original).unwrap();
                assert_eq!(public_id, original);
                assert_eq!(
                    placed,
                    codec::encode_idem_key(7, &codec::tx_receipt_idem_key(&public_id))
                );
            })
            .await;
        }

        // Verify `generate_bound` + `Store` bucket map parity with `GET /v1/tx/status/{id}` and
        // `POST /v1/recovery/lookup` (`idem/` key via Sha256).
        fn resolve_custom_buckets(k: &[u8]) -> Option<u16> {
            // Non-trivial reversed/permuted bucket ownership across 64 groups.
            let b = usize::from(receipt::bucket_for_key(k));
            let owner = 2 + ((4095 - b) % 64) as u64;
            // First bucket whose `(4095 - idx) % 64 == owner - 2`.
            (0..receipt::BUCKET_COUNT)
                .find(|&idx| 2 + ((4095 - idx) % 64) as u64 == owner)
                .map(|idx| idx as u16)
        }
        let custom_buckets: Vec<u64> = (0..receipt::BUCKET_COUNT)
            .map(|b| 2 + ((4095 - b) % 64) as u64)
            .collect();
        let custom_map = build_group_to_bucket(&custom_buckets);
        for i in 0..128u64 {
            let idem = format!("v1:query:principal-hash:key-{i}");
            let idem_key = codec::encode_idem_key(7, &idem);
            let idem_group = receipt_group_in_buckets(&custom_buckets, &idem_key);
            let bound_id = receipt::scope_with_placement(resolve_custom_buckets, async {
                receipt::generate_bound(7, &idem)
            })
            .await;
            let parsed = Uuid::parse_str(&bound_id).expect("valid UUIDv4");
            assert_eq!(parsed.get_version(), Some(uuid::Version::Random));
            assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122);
            let status_key = codec::encode_idem_key(7, &codec::tx_receipt_idem_key(&bound_id));
            let status_group = receipt_group_in_buckets(&custom_buckets, &status_key);
            assert_eq!(status_group, idem_group);
            assert_eq!(
                custom_map.get(&idem_group).copied(),
                receipt::embedded_bucket(&status_key)
            );
            // Non-receipt idem/ recovery key MUST remain routed via Sha256 % 4096.
            let h = Sha256::digest(&idem_key);
            let expected_idem_bucket = usize::from(u16::from_be_bytes([h[0], h[1]])) % 4096;
            assert_eq!(custom_buckets[expected_idem_bucket], idem_group);
        }
    }

    #[test]
    fn colocated_local_unique_btree_and_inverted_routing_and_pruning() {
        use simpledb_catalog::{HashAlgo, IndexDef, IndexKind, IndexState, InvertedIndexOptions};
        use simpledb_common::jsonb::CanonicalJsonVal;

        let spec = test_spec();
        let cells = vec!["c0".into(), "c1".into(), "c2".into()];

        // 1. HASH-partitioned table with:
        //    - idx 1: local UNIQUE (tenant_id, email)
        //    - idx 2: local UNIQUE (email DESC, tenant_id DESC)
        //    - idx 3: local UNIQUE (tenant_id, bio(4))  [prefix on NON-partition col -> still co-located!]
        //    - idx 4: local JSON Inverted on `doc`
        let part_hash =
            PartitionSpec::new_hash(vec!["tenant_id".into()], HashAlgo::ConsistentFmix, 3, &cells)
                .unwrap();
        let mut schema = mk_schema(
            vec![
                ("tenant_id", DataType::BigInt),
                ("id", DataType::BigInt),
                ("email", DataType::Varchar(Some(64))),
                ("bio", DataType::Varchar(Some(128))),
                ("doc", DataType::Json),
            ],
            vec!["tenant_id", "id"],
            part_hash.clone(),
        );
        schema.indexes = vec![
            IndexDef {
                index_id: 1,
                name: "uq_tenant_email".into(),
                columns: vec!["tenant_id".into(), "email".into()],
                is_unique: true,
                is_global: false,
                kind: IndexKind::BTree,
                state: IndexState::Ready,
                col_desc: vec![],
                prefix_lens: vec![],
                visible: true,
            },
            IndexDef {
                index_id: 2,
                name: "uq_email_tenant_desc".into(),
                columns: vec!["email".into(), "tenant_id".into()],
                is_unique: true,
                is_global: false,
                kind: IndexKind::BTree,
                state: IndexState::Ready,
                col_desc: vec![true, true],
                prefix_lens: vec![],
                visible: true,
            },
            IndexDef {
                index_id: 3,
                name: "uq_tenant_bio_pfx".into(),
                columns: vec!["tenant_id".into(), "bio".into()],
                is_unique: true,
                is_global: false,
                kind: IndexKind::BTree,
                state: IndexState::Ready,
                col_desc: vec![],
                prefix_lens: vec![None, Some(4)],
                visible: true,
            },
            IndexDef {
                index_id: 4,
                name: "inv_doc".into(),
                columns: vec!["doc".into()],
                is_unique: false,
                is_global: false,
                kind: IndexKind::Inverted(InvertedIndexOptions::default()),
                state: IndexState::Ready,
                col_desc: vec![],
                prefix_lens: vec![],
                visible: true,
            },
        ];

        for tenant_id in 1..=30i64 {
            let pk = codec::encode_pk_suffix(&[Datum::Int64(tenant_id), Datum::Int64(tenant_id * 10)]);
            let row_key = codec::encode_row_key_from_pk_bytes(1, 10, &pk);
            let row_gid = route_partitioned_data_key(&spec, &schema, &row_key)
                .unwrap()
                .unwrap();

            // Local UNIQUE (tenant_id, email) routes to EXACT same shard as base row
            let uk1 = codec::encode_index_key_ordered(
                1,
                10,
                1,
                &[Datum::Int64(tenant_id), Datum::String(format!("u{tenant_id}@x.io"))],
                &[],
                None,
            );
            assert_eq!(
                route_partitioned_data_key(&spec, &schema, &uk1).unwrap(),
                Some(row_gid),
                "local UNIQUE (tenant_id, email) must co-locate with owning row"
            );

            // Reversed + DESC local UNIQUE (email DESC, tenant_id DESC) routes to EXACT same shard
            let uk2 = codec::encode_index_key_ordered(
                1,
                10,
                2,
                &[Datum::String(format!("u{tenant_id}@x.io")), Datum::Int64(tenant_id)],
                &[true, true],
                None,
            );
            assert_eq!(
                route_partitioned_data_key(&spec, &schema, &uk2).unwrap(),
                Some(row_gid),
                "DESC reversed local UNIQUE must co-locate with owning row"
            );

            // Prefix on NON-partition col still co-locates!
            let uk3 = codec::encode_index_key_ordered(
                1,
                10,
                3,
                &[Datum::Int64(tenant_id), Datum::String("abcd".into())],
                &[],
                None,
            );
            assert_eq!(
                route_partitioned_data_key(&spec, &schema, &uk3).unwrap(),
                Some(row_gid),
                "UNIQUE with prefix on non-partition column must co-locate"
            );

            // Local JSON Inverted index keys across all CanonicalJsonVal variants route to EXACT same shard
            for jv in [
                CanonicalJsonVal::Null,
                CanonicalJsonVal::Bool(true),
                CanonicalJsonVal::from_i64(tenant_id * 7),
                CanonicalJsonVal::number(3.5),
                CanonicalJsonVal::String(format!("city-{tenant_id}")),
                CanonicalJsonVal::Container,
            ] {
                let inv_k = codec::encode_inverted_index_key(1, 10, 4, 1, &jv, &pk);
                assert_eq!(
                    route_partitioned_data_key(&spec, &schema, &inv_k).unwrap(),
                    Some(row_gid),
                    "local Inverted index key {jv:?} must co-locate with owning row"
                );
            }

            // Scan pruning: exact UNIQUE point lookup prunes to single target shard
            let e1 = codec::prefix_end(&uk1).unwrap();
            let (g1, d1) = prune_local_btree_index_range(
                &spec,
                &schema,
                &part_hash,
                &schema.indexes[0],
                &uk1,
                &e1,
            )
            .unwrap()
            .expect("exact UNIQUE point lookup must prune to single shard");
            assert_eq!(g1, vec![row_gid]);
            assert!(d1);

            // Scan pruning: reversed DESC exact UNIQUE point lookup prunes to single target shard
            let e2 = codec::prefix_end(&uk2).unwrap();
            let (g2, d2) = prune_local_btree_index_range(
                &spec,
                &schema,
                &part_hash,
                &schema.indexes[1],
                &uk2,
                &e2,
            )
            .unwrap()
            .expect("reversed DESC exact UNIQUE lookup must prune to single shard");
            assert_eq!(g2, vec![row_gid]);
            assert!(d2);

            // Scan pruning: range scan pinning tenant_id (`WHERE tenant_id = X AND email >= 'a' AND email < 'm'`)
            let s_rng = codec::encode_index_key_ordered(
                1,
                10,
                1,
                &[Datum::Int64(tenant_id), Datum::String("a".into())],
                &[],
                None,
            );
            let e_rng = codec::encode_index_key_ordered(
                1,
                10,
                1,
                &[Datum::Int64(tenant_id), Datum::String("m".into())],
                &[],
                None,
            );
            let (gr, dr) = prune_local_btree_index_range(
                &spec,
                &schema,
                &part_hash,
                &schema.indexes[0],
                &s_rng,
                &e_rng,
            )
            .unwrap()
            .expect("partition-pinned UNIQUE range scan must prune to single shard");
            assert_eq!(gr, vec![row_gid]);
            assert!(dr);
        }

        // Unpinned prefix scan (`WHERE email = 'u1@x.io'` on `UNIQUE (email DESC, tenant_id DESC)`)
        // MUST return None so Store fans out across all active partition shards!
        let s_unpinned = codec::encode_index_key_ordered(
            1,
            10,
            2,
            &[Datum::String("u1@x.io".into())],
            &[true],
            None,
        );
        let e_unpinned = codec::prefix_end(&s_unpinned).unwrap();
        assert!(
            prune_local_btree_index_range(
                &spec,
                &schema,
                &part_hash,
                &schema.indexes[1],
                &s_unpinned,
                &e_unpinned,
            )
            .unwrap()
            .is_none(),
            "unpinned UNIQUE scan must fan out across all active shards"
        );

        // 2. Prefix-truncated partition column on a local UNIQUE index MUST safely fall back (no misrouting!)
        let part_list = PartitionSpec::new_list(
            vec!["region".into()],
            true,
            vec![
                ("p_us".into(), vec![vec![Datum::String("us-east".into())]], false),
                ("p_eu".into(), vec![vec![Datum::String("eu-west".into())]], false),
            ],
            &cells,
        )
        .unwrap();
        let mut pfx_schema = mk_schema(
            vec![
                ("region", DataType::Varchar(Some(16))),
                ("id", DataType::BigInt),
                ("code", DataType::Varchar(Some(32))),
            ],
            vec!["region", "id"],
            part_list.clone(),
        );
        pfx_schema.indexes.push(IndexDef {
            index_id: 1,
            name: "uq_region_pfx".into(),
            columns: vec!["region".into(), "code".into()],
            is_unique: true,
            is_global: false,
            kind: IndexKind::BTree,
            state: IndexState::Ready,
            col_desc: vec![],
            prefix_lens: vec![Some(2), None], // truncates partition col `region`!
            visible: true,
        });
        assert!(
            !is_colocated_local_btree_index(&pfx_schema, &pfx_schema.indexes[0]),
            "UNIQUE index truncating a partition column must fall back safely"
        );
        let truncated_uk = codec::encode_index_key_ordered(
            1,
            10,
            1,
            &[Datum::String("us".into()), Datum::String("abc".into())],
            &[],
            None,
        );
        assert_eq!(
            route_partitioned_data_key(&spec, &pfx_schema, &truncated_uk).unwrap(),
            None
        );

        // 3. UCA CI collation on VARCHAR partition column: UNIQUE index matches row routing 100%!
        let part_ci =
            PartitionSpec::new_hash(vec!["tenant_code".into()], HashAlgo::ConsistentFmix, 3, &cells)
                .unwrap();
        let mut ci_schema = mk_schema(
            vec![
                ("tenant_code", DataType::Varchar(Some(32))),
                ("id", DataType::BigInt),
                ("email", DataType::Varchar(Some(64))),
            ],
            vec!["tenant_code", "id"],
            part_ci.clone(),
        );
        ci_schema.columns[0].collation = Collation::Utf8mb4GeneralCi;
        ci_schema.indexes.push(IndexDef {
            index_id: 1,
            name: "uq_ci_tenant_email".into(),
            columns: vec!["tenant_code".into(), "email".into()],
            is_unique: true,
            is_global: false,
            kind: IndexKind::BTree,
            state: IndexState::Ready,
            col_desc: vec![],
            prefix_lens: vec![],
            visible: true,
        });
        for raw_tc in ["Acme", "ACME", "Tokyo", "osaka", "Berlin"] {
            let norm_tc = simpledb_common::collation::normalize_str_datum(
                raw_tc,
                Collation::Utf8mb4GeneralCi,
            );
            let row_k = codec::encode_row_key(1, 10, &[norm_tc.clone(), Datum::Int64(1)]);
            let row_gid = route_partitioned_data_key(&spec, &ci_schema, &row_k)
                .unwrap()
                .unwrap();
            let uk = codec::encode_index_key_ordered(
                1,
                10,
                1,
                &[norm_tc, Datum::String("a@b.io".into())],
                &[],
                None,
            );
            assert_eq!(
                route_partitioned_data_key(&spec, &ci_schema, &uk).unwrap(),
                Some(row_gid),
                "CI-collated partition col UNIQUE key must match row shard"
            );
            let ue = codec::prefix_end(&uk).unwrap();
            let (pruned, disj) = prune_local_btree_index_range(
                &spec,
                &ci_schema,
                &part_ci,
                &ci_schema.indexes[0],
                &uk,
                &ue,
            )
            .unwrap()
            .expect("CI-collated UNIQUE lookup must prune to single shard");
            assert_eq!(pruned, vec![row_gid]);
            assert!(disj);
        }

        // 4. RANGE-partitioned table: leading-col RANGE scan on UNIQUE + exact value eq on Inverted
        let part_rng = PartitionSpec::new_range(
            "id".into(),
            vec![
                ("p0".into(), Some(Datum::Int64(100))),
                ("p1".into(), Some(Datum::Int64(200))),
                ("p2".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let mut rng_schema = mk_schema(
            vec![
                ("id", DataType::BigInt),
                ("code", DataType::Varchar(Some(32))),
                ("doc", DataType::Json),
            ],
            vec!["id"],
            part_rng.clone(),
        );
        rng_schema.indexes = vec![
            IndexDef {
                index_id: 1,
                name: "uq_id_code".into(),
                columns: vec!["id".into(), "code".into()],
                is_unique: true,
                is_global: false,
                kind: IndexKind::BTree,
                state: IndexState::Ready,
                col_desc: vec![],
                prefix_lens: vec![],
                visible: true,
            },
            IndexDef {
                index_id: 2,
                name: "inv_rng_doc".into(),
                columns: vec!["doc".into()],
                is_unique: false,
                is_global: false,
                kind: IndexKind::Inverted(InvertedIndexOptions::default()),
                state: IndexState::Ready,
                col_desc: vec![],
                prefix_lens: vec![],
                visible: true,
            },
        ];
        // RANGE scan [110, 180) on UNIQUE(id, code) prunes to middle shard (c1 -> group 3)!
        let s_r = codec::encode_index_key_ordered(1, 10, 1, &[Datum::Int64(110)], &[], None);
        let e_r = codec::encode_index_key_ordered(1, 10, 1, &[Datum::Int64(180)], &[], None);
        let (gr, dr) = prune_local_btree_index_range(
            &spec,
            &rng_schema,
            &part_rng,
            &rng_schema.indexes[0],
            &s_r,
            &e_r,
        )
        .unwrap()
        .unwrap();
        assert_eq!(gr, vec![3]);
        assert!(dr);
        // Exact JSON inverted value equality on RANGE(id) preserves ascending shard order [2, 3, 4]
        let inv_s = codec::encode_inverted_val_prefix(
            1,
            10,
            2,
            1,
            &CanonicalJsonVal::String("Tokyo".into()),
        );
        let inv_e = codec::prefix_end(&inv_s).unwrap();
        let (gi, di) =
            prune_local_inverted_index_range(&spec, &rng_schema, &part_rng, &inv_s, &inv_e)
                .unwrap()
                .unwrap();
        assert_eq!(gi, vec![2, 3, 4]);
        assert!(di);
        // HASH table inverted scan returns None -> fans out across all active partition shards
        assert!(
            prune_local_inverted_index_range(&spec, &schema, &part_hash, &inv_s, &inv_e)
                .unwrap()
                .is_none()
        );
    }
}
