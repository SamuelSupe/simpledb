//! The replicated LS state machine writes into the existing LSM only on committed apply.
//! Raft index, logical LSN, MVCC timestamp and published position are independent.
use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_common::native::{Applied, Group, Identity, Mode, ObjectVersion, Position, Published};
use simpledb_consensus::StateMachine;
use uuid::Uuid;
mod checkpoint;
mod compact;
mod flush;
pub mod gate;
pub mod strict;
pub mod transaction;
mod view;
pub use compact::{Compact, Pruned};
pub use flush::{Install, Upload};
pub use view::{DataView, PointVersion};
#[cfg(test)]
mod tests;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BatchCommand {
    pub request: Uuid,
    pub tenant: Tid,
    pub expected_lsn: u64,
    pub schema: u64,
    pub round: u64,
    pub epoch: u64,
    pub timestamp: u64,
    pub unix_ms: u64,
    pub writes: Vec<WriteOp>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchResult {
    pub applied: Applied,
    pub lsn: u64,
    pub timestamp: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Action {
    Initialize {
        bootstrap: Uuid,
        digest: [u8; 32],
    },
    Activate {
        decision: Position,
    },
    Batch(BatchCommand),
    Transaction(Box<transaction::Step>),
    ReadFloor {
        proof: simpledb_common::native::ClockGuard,
        observed: u64,
    },
    Fence(gate::Barrier, Option<gate::Decision>),
    Freeze {
        through: u64,
    },
    Install(Install),
    Protect(Published),
    Close(crate::backup::Cut),
    Seal(crate::backup::Cut),
    Retire(ObjectVersion),
    Stage(gate::Barrier, Vec<WriteOp>),
    Compact(Compact),
    CompactHistory(Compact, Pruned),
    Wave(Vec<transaction::Step>),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Command {
    pub identity: Identity,
    pub group: Uuid,
    pub term: u64,
    pub action: Action,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Frontier {
    pub initialized: Option<Position>,
    pub activated: Option<Position>,
    pub last_changed: u64,
    pub last_business: u64,
    pub closing: Option<crate::backup::Cut>,
    pub sealed: Option<crate::backup::Seal>,
    pub lsn: u64,
    pub timestamp: u64,
    pub visible_lsn: u64,
    pub visible_ts: u64,
    pub protected_lsn: u64,
    pub protected_index: u64,
    pub publication: u64,
    pub epoch: u64,
    pub schema: u64,
    pub round: u64,
    pub manifest: u64,
    pub debt: u64,
    pub pending_writes: u64,
    pub prewrite_bytes: u64,
    pub staged_ddl_bytes: u64,
    pub oldest_pending_ms: u64,
    pub clock: Option<simpledb_common::native::ClockGuard>,
    pub read_floor: u64,
    pub gc: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ResultData {
    Progress(Box<Frontier>),
    Written(BatchResult),
    Retired(Position),
    Witness(gate::Witness),
    Transaction(Box<transaction::Status>),
    Wave(Vec<R<transaction::Status>>),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Pending {
    lsn: u64,
    ts: u64,
    bytes: u64,
    created_ms: u64,
    // Strict keeps private versions here until coverage is proved. They still conflict.
    held: Option<WalSegment>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct State {
    cursor: Frontier,
    gates: gate::Gates,
    transactions: transaction::Transactions,
    strict: strict::Journal,
    results: BTreeMap<Uuid, BatchResult>,
    pending: BTreeMap<u64, Pending>,
    objects: BTreeMap<String, ObjectVersion>,
    retired: BTreeMap<String, (ObjectVersion, Position)>,
}
struct Active {
    state: State,
    core: Arc<LsmCore>,
}
pub struct DataMachine {
    identity: Identity,
    bootstrap: Uuid,
    digest: [u8; 32],
    group: Group,
    meta: Uuid,
    mode: Mode,
    active: RwLock<Active>,
    serving_cache: bool,
    staged: SyncMutex<Option<(Position, [u8; 32], Active)>>,
    verified_ssts: SyncMutex<std::collections::HashSet<(String, [u8; 32])>>,
    cached_reserve_debt: AtomicU64,
    cached_live_object_bytes: AtomicU64,
    changes: watch::Sender<u64>,
}

fn reject(reason: &str) -> E {
    E::WriteConflict(reason.to_owned())
}
fn sum(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

impl DataMachine {
    pub async fn new(
        spec: &simpledb_common::native::ClusterSpec,
        group: Group,
        cfg: StorageConfig,
        store: Osc,
        cache: Option<Tc>,
    ) -> R<Arc<Self>> {
        if group.id <= simpledb_common::native::META || !spec.groups().any(|g| g == group) {
            return Err(cor("unrecognized data group"));
        }
        let serving_cache = cache.is_some();
        let mem = Arc::new(MemTable::for_storage(&cfg));
        let core =
            Arc::new(LsmCore::open_with_cache(cfg, store, mem, Mf::default(), 0, cache).await?);
        Ok(Arc::new(Self {
            identity: spec.identity,
            bootstrap: spec.bootstrap_id,
            digest: spec.digest(),
            group,
            mode: spec.dr.mode,
            meta: spec.groups().next().unwrap().uuid,
            active: RwLock::new(Active {
                state: State::default(),
                core,
            }),
            serving_cache,
            staged: SyncMutex::new(None),
            verified_ssts: Default::default(),
            cached_reserve_debt: AtomicU64::new(0),
            cached_live_object_bytes: AtomicU64::new(0),
            changes: watch::channel(0).0,
        }))
    }
    pub fn group(&self) -> &Group {
        &self.group
    }
    pub fn retired_bytes(&self) -> u64 {
        self.active
            .read()
            .state
            .retired
            .values()
            .map(|(v, _)| v.bytes)
            .sum()
    }
    pub fn resident_bytes(&self) -> u64 {
        self.active
            .read()
            .core
            .state
            .read()
            .all_mems()
            .map(|m| m.approx_size() as u64)
            .sum()
    }
    pub fn accepts_writes(&self, bytes: u64) -> bool {
        let a = self.active.read();
        let physical = a
            .core
            .state
            .read()
            .all_mems()
            .map(|v| v.approx_size() as u64)
            .sum::<u64>();
        if self.mode == Mode::Strict && a.state.strict.full() {
            return false;
        }
        let reserved = if self.mode == Mode::Strict {
            a.state.cursor.debt
        } else {
            0
        };
        physical
            .saturating_add(reserved)
            .saturating_add(a.state.cursor.prewrite_bytes)
            .saturating_add(a.state.cursor.staged_ddl_bytes)
            .saturating_add(bytes)
            <= (a.core.cfg.memtable_size_bytes as u64)
                .saturating_mul(3)
                .max(32 << 20)
    }
    pub fn cursor(&self) -> Frontier {
        self.active.read().state.cursor.clone()
    }
    pub fn receipt(&self, id: Uuid) -> Option<BatchResult> {
        self.active.read().state.results.get(&id).cloned()
    }
    pub fn view(&self) -> DataView {
        let g = self.active.read();
        DataView::new(g.core.clone(), g.state.cursor.visible_ts)
    }
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
    pub fn command(&self, term: u64, action: Action) -> Command {
        Command {
            identity: self.identity,
            group: self.group.uuid,
            term,
            action,
        }
    }
    pub fn manifest(&self) -> Arc<Mf> {
        self.active.read().core.state.read().2.clone()
    }
    pub async fn verify_files(&self) -> R<()> {
        use futures::{StreamExt, TryStreamExt, stream};
        let store = self.active.read().core.store.clone();
        let files = self.objects();
        let mut to_check = Vec::new();
        let mut already_verified = Vec::new();
        {
            let verified = self.verified_ssts.lock();
            for file in files {
                if verified.contains(&(file.path.clone(), file.digest)) {
                    already_verified.push(file);
                } else {
                    to_check.push(file);
                }
            }
        }
        // Immutable SSTs already SHA-256 verified by this DataMachine only need a cheap HEAD check.
        stream::iter(already_verified)
            .map(|file| {
                let store = store.clone();
                async move {
                    if !store.exists(&file.path).await? {
                        return Err(cor("missing referenced SST"));
                    }
                    Ok::<_, E>(())
                }
            })
            .buffer_unordered(8)
            .try_collect::<Vec<_>>()
            .await?;
        let newly_verified: Vec<(String, [u8; 32])> = stream::iter(to_check)
            .map(|file| {
                let store = store.clone();
                async move {
                    let data = store
                        .get(&file.path)
                        .await?
                        .ok_or_else(|| cor("missing referenced SST"))?;
                    if data.len() >= 64 << 10 {
                        let check_file = file.clone();
                        blocking("verify sst checksum", move || check_file.check(&data)).await??;
                    } else {
                        file.check(&data)?;
                    }
                    Ok::<_, E>((file.path, file.digest))
                }
            })
            .buffer_unordered(4)
            .try_collect()
            .await?;
        if !newly_verified.is_empty() {
            let mut verified = self.verified_ssts.lock();
            if verified.len() > 16_384 {
                verified.clear();
            }
            verified.extend(newly_verified);
        }
        Ok(())
    }
    /// Only used on an isolated M/D reconstruction. No log position is minted.
    pub fn expose_restored(&self, proof: &Published) -> R<()> {
        let mut g = self.active.write();
        let Active { core, state } = &mut *g;
        let cur = &state.cursor;
        let through = *proof.through.get(&self.group.uuid).ok_or(E::WriterFenced)?;
        if proof.identity != self.identity
            || proof.sequence < cur.publication
            || through < cur.last_changed
            || through < cur.protected_index
        {
            return Err(E::WriterFenced);
        }
        expose(core, state, proof, through);
        Ok(())
    }
    pub fn objects(&self) -> Vec<ObjectVersion> {
        self.active.read().state.objects.values().cloned().collect()
    }
    #[inline]
    fn compute_live_object_bytes(state: &State) -> u64 {
        state
            .objects
            .values()
            .fold(0u64, |acc, o| acc.saturating_add(o.bytes))
    }
    #[inline]
    pub fn live_object_bytes(&self) -> u64 {
        self.cached_live_object_bytes.load(RLX)
    }
    #[inline]
    fn compute_reserve_debt(state: &State) -> u64 {
        let f = &state.cursor;
        f.debt
            .saturating_add(f.prewrite_bytes)
            .saturating_add(f.staged_ddl_bytes)
    }

    #[inline]
    pub fn reserve_debt(&self) -> u64 {
        self.cached_reserve_debt.load(RLX)
    }

    /// 0-RTT linearizable local follower read fast path: if this replica has already applied
    /// a Raft frontier proving `read_floor >= access.ts` with matching clock/epoch and no
    /// pending 2PC intents or Strict publication lag at `access.ts`, return a certified local
    /// `(applied_index, Frontier, DataView)` directly without a D-leader barrier RPC.
    pub fn safe_follower_view(
        &self,
        applied_index: u64,
        access: &gate::Access,
    ) -> Option<(u64, Frontier, DataView)> {
        let g = self.active.read();
        let cur = &g.state.cursor;
        if cur.activated.is_none()
            || cur.protected_index == 0
            || cur.closing.is_some()
            || cur.timestamp < access.ts
            || cur.read_floor < access.ts
            || cur
                .clock
                .is_none_or(|c| c.exclusive < access.proof.exclusive)
            || applied_index < cur.last_changed
        {
            return None;
        }
        let mut eff_access = access.clone();
        eff_access.epoch = cur.epoch;
        if g.state.gates.check(cur, &eff_access).is_err() {
            return None;
        }
        if self.mode == Mode::Strict && g.state.pending.values().any(|p| p.ts <= access.ts) {
            return None;
        }
        if g.state.transactions.has_pending_for(&eff_access) {
            return None;
        }
        let limit = if self.mode == Mode::Strict {
            cur.visible_ts.min(access.ts)
        } else {
            cur.visible_ts.max(access.ts)
        };
        let view = DataView::new(g.core.clone(), limit);
        Some((applied_index, cur.clone(), view))
    }

    fn execute(&self, at: Position, c: Command) -> R<ResultData> {
        if at.group != self.group.uuid
            || c.group != at.group
            || c.identity != self.identity
            || c.term != at.term
        {
            return Err(E::WriterFenced);
        }
        let mut a = self.active.write();
        let Active { core, state } = &mut *a;
        let cur = &mut state.cursor;
        match c.action {
            Action::Initialize { bootstrap, digest } => {
                if self.bootstrap != bootstrap || self.digest != digest {
                    return Err(reject("different bootstrap"));
                }
                if cur.initialized.is_none() {
                    cur.initialized = Some(at);
                    cur.last_changed = at.index;
                    cur.round = 1;
                    cur.schema = 1;
                    cur.epoch = 1;
                }
            }
            _ if cur.initialized.is_none() => {
                return Err(E::ServerBusy("stream not initialized".into()));
            }
            Action::Activate { decision } => {
                if decision.group != self.meta
                    || decision.index == 0
                    || decision.term == 0
                    || cur.activated.is_some_and(|p| p != decision)
                {
                    return Err(reject("invalid activation decision"));
                }
                if cur.activated.is_none() {
                    cur.activated = Some(decision);
                    cur.last_changed = at.index;
                }
            }
            Action::ReadFloor { proof, observed } => {
                if proof.identity != self.identity
                    || cur.activated.is_none()
                    || cur.clock.is_some_and(|v| {
                        v.revision > proof.revision
                            || v.exclusive > proof.exclusive
                            || (v.revision == proof.revision && v != proof)
                    })
                {
                    return Err(E::WriterFenced);
                }
                let floor = proof.read_reserve(observed)?;
                cur.clock = Some(proof);
                cur.read_floor = cur.read_floor.max(floor);
                core.lock_table.set_persisted_read_ts_floor(cur.read_floor);
                cur.last_changed = at.index;
            }
            Action::Close(cut) | Action::Seal(cut)
                if cur
                    .sealed
                    .as_ref()
                    .is_some_and(|s| s.covers(&cut, self.group.id)) => {}
            Action::Close(cut) => {
                if cut.identity != self.identity
                    || cut.at.group != self.meta
                    || cut.at.index == 0
                    || cut.at.term == 0
                    || cut.groups.get(&self.group.id) != Some(&self.group.uuid)
                    || cut.round != cur.round
                    || cut.schema != cur.schema
                    || cur.activated.is_none()
                    || cur.closing.as_ref().is_some_and(|c| *c != cut)
                {
                    return Err(E::WriterFenced);
                }
                if cur.closing.is_none() {
                    cur.closing = Some(cut);
                    cur.last_changed = at.index
                }
            }
            Action::Seal(cut) => {
                if cur.closing.as_ref() != Some(&cut) || state.transactions.unresolved() {
                    return Err(E::ServerBusy("unsettled recovery round".into()));
                }
                cur.round = cur.round.checked_add(1).ok_or(E::WriterFenced)?;
                cur.sealed = Some(crate::backup::Seal {
                    bytes: cur.debt,
                    at,
                    lsn: cur.lsn,
                    round: cut.round,
                    authority: cut.at,
                });
                cur.closing = None;
                cur.last_changed = at.index;
                // Deterministically prune completed prior-round 2PC records (and published 1PC
                // records) immediately on Seal before `roll_base()` captures a backup image.
                state
                    .transactions
                    .prune_completed(cur.protected_index, at.index, cur.round);
            }
            Action::Transaction(step) => {
                let result = self.transaction(state, core, at, *step)?;
                return Ok(ResultData::Transaction(Box::new(result)));
            }
            Action::Wave(steps) => {
                let mut results = Vec::with_capacity(steps.len());
                for step in steps {
                    results.push(self.transaction(state, core, at, step));
                }
                return Ok(ResultData::Wave(results));
            }
            Action::Stage(b, rows) => return self.fence(state, core, at, b, None, rows),
            Action::Fence(b, d) => return self.fence(state, core, at, b, d, vec![]),
            Action::Batch(b) => {
                let command = bincode::serialize(&b).map_err(int_err)?;
                let digest = sum(&command);
                if let Some(prev) = state.results.get(&b.request) {
                    if prev.applied.digest != digest {
                        return Err(reject("request reused with different input"));
                    }
                    return Ok(ResultData::Written(prev.clone()));
                }
                if let Some(proof) = cur.clock {
                    proof.next_commit(b.timestamp.saturating_sub(1))?;
                    if b.timestamp <= cur.gc {
                        return Err(reject("timestamp below safe point"));
                    }
                }
                if state.transactions.busy() {
                    return Err(E::ServerBusy("outstanding prewrites".into()));
                }
                if b.request.is_nil()
                    || b.writes.is_empty()
                    || b.epoch != cur.epoch
                    || b.schema != cur.schema
                    || cur.closing.is_some()
                    || b.round != cur.round
                    || b.expected_lsn != cur.lsn
                    || b.timestamp <= cur.timestamp
                {
                    return Err(reject(
                        "noncurrent LSN, schema, round, timestamp or routing epoch",
                    ));
                }
                if b.writes.iter().any(|op| {
                    op.key().is_empty()
                        || (op.key()[0] == NS_TENANT
                            && extract_tenant_id(op.key()) != Some(b.tenant))
                }) {
                    return Err(reject("tenant key mismatch"));
                }
                let result = self.apply_batch(state, core, at, b, digest, command.len() as u64)?;
                state.strict.local(at, state.cursor.lsn);
                state.results.insert(result.0, result.1.clone());
                return Ok(ResultData::Written(result.1));
            }
            Action::Protect(root) => {
                let through = *root
                    .through
                    .get(&self.group.uuid)
                    .ok_or_else(|| reject("missing stream proof"))?;
                if root.identity != self.identity
                    || root.manifest == [0; 32]
                    || root.sequence == 0
                    || through >= at.index
                    || through < cur.protected_index
                    || cur.publication > root.sequence
                    || (cur.publication == root.sequence && cur.protected_index != through)
                {
                    return Err(reject("obsolete or inconsistent backup proof"));
                }
                expose(core, state, &root, through);
            }
            Action::Freeze { through } => {
                if state.transactions.busy()
                    || (self.mode == Mode::Strict && !state.pending.is_empty())
                {
                    return Err(E::ServerBusy("unresolved versions at flush".into()));
                }
                let mut g = core.state.write();
                if through != cur.visible_lsn || g.0.is_empty() || g.1.len() >= 4 {
                    return Err(reject("flush boundary changed"));
                }
                g.freeze_active(&core.cfg);
                cur.last_changed = at.index;
            }
            Action::Install(plan) => {
                self.install(at, state, core, plan)?;
            }
            Action::Compact(plan) => self.install_compaction(at, state, core, plan, None)?,
            Action::CompactHistory(plan, pruned) => {
                self.install_compaction(at, state, core, plan, Some(pruned))?
            }
            Action::Retire(v) => {
                if let Some((version, pos)) = state.retired.get(&v.path) {
                    if *version != v {
                        return Err(reject("object version mismatch"));
                    }
                    return Ok(ResultData::Retired(*pos));
                }
                if v.owner != self.group.uuid
                    || state.objects.contains_key(&v.path)
                    || !v.path.starts_with(&self.prefix())
                {
                    return Err(reject("object still referenced or wrong group"));
                }
                state.retired.insert(v.path.clone(), (v, at));
                cur.last_changed = at.index;
                return Ok(ResultData::Retired(at));
            }
        }
        Ok(ResultData::Progress(Box::new(state.cursor.clone())))
    }
}

impl DataMachine {
    fn apply_batch(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        b: BatchCommand,
        digest: [u8; 32],
        bytes: u64,
    ) -> R<(Uuid, BatchResult)> {
        let cur = &mut state.cursor;
        let lsn = cur
            .lsn
            .checked_add(1)
            .ok_or_else(|| reject("LSN exhausted"))?;
        let seg = WalSegment {
            writer_epoch: at.term,
            wal_seq: lsn,
            min_ts: b.timestamp,
            max_ts: b.timestamp,
            commit_unix_ms: b.unix_ms,
            records: vec![TxnWalRecord {
                commit_ts: b.timestamp,
                tenant_id: b.tenant,
                ops: b.writes,
            }],
            ..Default::default()
        };
        let result = BatchResult {
            applied: Applied {
                identity: self.identity,
                position: at,
                round: b.round,
                digest,
            },
            lsn,
            timestamp: b.timestamp,
        };
        cur.last_changed = at.index;
        cur.last_business = at.index;
        cur.lsn = lsn;
        cur.timestamp = cur.timestamp.max(b.timestamp);
        cur.debt = cur.debt.saturating_add(bytes);
        if state.pending.is_empty() {
            cur.oldest_pending_ms = b.unix_ms
        }
        let held = if self.mode == Mode::Strict {
            state.transactions.hold(at.index, &seg.records[0].ops);
            Some(seg)
        } else {
            make_visible(core, cur, &seg);
            None
        };
        match state.pending.entry(at.index) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                cur.pending_writes += 1;
                slot.insert(Pending {
                    lsn,
                    ts: b.timestamp,
                    created_ms: b.unix_ms,
                    bytes,
                    held,
                });
            }
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                let p = slot.get_mut();
                p.lsn = lsn;
                p.ts = p.ts.max(b.timestamp);
                p.bytes = p.bytes.saturating_add(bytes);
                if let (Some(existing), Some(mut extra)) = (&mut p.held, held) {
                    existing.wal_seq = lsn;
                    existing.max_ts = existing.max_ts.max(extra.max_ts);
                    existing.records.append(&mut extra.records);
                }
            }
        }
        Ok((b.request, result))
    }
}

fn expose(core: &LsmCore, state: &mut State, root: &Published, through: u64) {
    let cur = &mut state.cursor;
    while state
        .pending
        .first_key_value()
        .is_some_and(|(i, _)| *i <= through)
    {
        let (_, p) = state.pending.pop_first().unwrap();
        if let Some(seg) = p.held {
            make_visible(core, cur, &seg);
        }
        cur.debt = cur.debt.saturating_sub(p.bytes);
        cur.protected_lsn = p.lsn;
    }
    cur.pending_writes = state.pending.len() as u64;
    cur.oldest_pending_ms = state
        .pending
        .first_key_value()
        .map_or(0, |(_, p)| p.created_ms);
    state.transactions.published(through);
    state.strict.published(through);
    cur.protected_index = through;
    cur.publication = root.sequence;
    // Deterministically prune old completed transaction/batch/gate receipts so long-running
    // clusters stay bounded in RAM and well within the snapshot size budget across all replicas.
    state
        .transactions
        .prune_completed(through, through, cur.round);
    state.gates.prune_completed();
    if state.results.len() > 4096 {
        let mut eligible: Vec<(u64, Uuid)> = state
            .results
            .iter()
            .filter(|(_, r)| r.applied.position.index <= through)
            .map(|(&id, r)| (r.applied.position.index, id))
            .collect();
        let excess = state.results.len().saturating_sub(4096);
        if eligible.len() > excess {
            eligible.select_nth_unstable(excess);
            eligible.truncate(excess);
        }
        for (_, id) in eligible {
            state.results.remove(&id);
        }
    }
    if state.retired.len() > 4096 {
        let mut eligible: Vec<(u64, String)> = state
            .retired
            .iter()
            .filter(|(_, (_, pos))| pos.index <= through)
            .map(|(path, (_, pos))| (pos.index, path.clone()))
            .collect();
        let excess = state.retired.len().saturating_sub(4096);
        if eligible.len() > excess {
            eligible.select_nth_unstable(excess);
            eligible.truncate(excess);
        }
        for (_, path) in eligible {
            state.retired.remove(&path);
        }
    }
}
fn make_visible(core: &LsmCore, cur: &mut Frontier, seg: &WalSegment) {
    let has_mvcc_cf = seg.records.iter().flat_map(|r| &r.ops).any(|op| {
        let k = op.key();
        simpledb_common::codec::is_mvcc_lock_key(k)
            || simpledb_common::codec::is_mvcc_write_key(k)
    });
    if has_mvcc_cf {
        stage_wal_lock_puts(&core.lock_table, seg);
    }
    let (cluster, tenants, tables, tstats) = apply_wal_ops(&core.state.read().0, seg);
    core.record_table_writes(&tables);
    if tstats {
        core.bump_stats_epoch();
    }
    core.bump_meta_epochs(cluster, &tenants, false, seg.max_ts);
    core.atoms[A_VIS].fetch_max(seg.max_ts, REL);
    if has_mvcc_cf {
        replay_wal_lock_ops(&core.lock_table, seg);
    }
    cur.visible_lsn = seg.wal_seq;
    cur.visible_ts = cur.visible_ts.max(seg.max_ts);
}

#[async_trait]
impl StateMachine for DataMachine {
    async fn apply(&self, at: Position, command: &[u8]) -> R<Vec<u8>> {
        self.apply_opt(at, command, true).await
    }
    async fn apply_opt(&self, at: Position, command: &[u8], need_result: bool) -> R<Vec<u8>> {
        use bincode::Options as _;
        let cmd: Command = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .with_limit(command.len() as u64)
            .deserialize(command)
            .map_err(cor)?;
        let touches_objects = matches!(
            cmd.action,
            Action::Install(_)
                | Action::Compact(_)
                | Action::CompactHistory(..)
                | Action::Stage(..)
                | Action::Fence(..)
                | Action::Retire(..)
        );
        let result = self.execute(at, cmd);
        if result.is_ok() {
            let g = self.active.read();
            let debt = Self::compute_reserve_debt(&g.state);
            self.cached_reserve_debt.store(debt, RLX);
            if touches_objects {
                self.cached_live_object_bytes
                    .store(Self::compute_live_object_bytes(&g.state), RLX);
            }
            drop(g);
            self.changes.send_replace(at.index);
        }
        if !need_result {
            return Ok(Vec::new());
        }
        bincode::serialize(&result).map_err(int_err)
    }
    async fn checkpoint(&self, at: Position) -> R<Option<Vec<u8>>> {
        self.export_async(at, true).await
    }
    async fn backup(&self, at: Position) -> R<Option<Vec<u8>>> {
        self.export_async(at, false).await
    }
    fn prepare_backup(
        &self,
        at: Position,
    ) -> Option<R<Option<Box<dyn FnOnce() -> R<Option<Vec<u8>>> + Send>>>> {
        match self.capture_image(at, false) {
            Ok(Some(pending)) => Some(Ok(Some(Box::new(move || Self::pack(pending))))),
            Ok(None) => Some(Ok(None)),
            Err(e) => Some(Err(e)),
        }
    }
    async fn stage(&self, at: Position, image: &[u8]) -> R<()> {
        let active = self.load(at, image, None, false).await?;
        *self.staged.lock() = Some((at, sum(image), active));
        Ok(())
    }
    async fn stage_learner(
        &self,
        at: Position,
        image: &[u8],
        limit: &simpledb_consensus::CopyBudget,
    ) -> R<()> {
        let active = self.load(at, image, Some(limit), false).await?;
        *self.staged.lock() = Some((at, sum(image), active));
        Ok(())
    }
    async fn restore(&self, at: Position, image: &[u8]) -> R<()> {
        let staged = self.staged.lock().take();
        let active = match staged {
            Some((position, digest, active)) if position == at && digest == sum(image) => active,
            _ => self.load(at, image, None, self.serving_cache).await?,
        };
        let debt = Self::compute_reserve_debt(&active.state);
        let live_bytes = Self::compute_live_object_bytes(&active.state);
        *self.active.write() = active;
        self.cached_reserve_debt.store(debt, RLX);
        self.cached_live_object_bytes.store(live_bytes, RLX);
        self.changes.send_replace(at.index);
        Ok(())
    }
}
