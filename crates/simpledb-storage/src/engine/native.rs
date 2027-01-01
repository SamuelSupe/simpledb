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
pub struct FastWaveEntry {
    pub tenant: Tid,
    pub instance: Uuid,
    pub commit_ts: u64,
    pub row_key: Option<B>,
    pub row_val: Option<B>,
    pub receipt_key: B,
    pub receipt_val: B,
    #[serde(default)]
    pub extra_receipts: Vec<(B, B)>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastBatchEntry {
    pub tenant: Tid,
    pub instance: Uuid,
    pub commit_ts: u64,
    pub rows: Vec<(B, B)>,
    #[serde(default)]
    pub extra_writes: Vec<(B, B)>,
    pub receipt_key: B,
    pub receipt_val: B,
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
    FastWave {
        round: u64,
        epoch: u64,
        schema: u64,
        guard: simpledb_common::native::ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        entries: Vec<FastWaveEntry>,
    },
    FastBatch {
        round: u64,
        epoch: u64,
        schema: u64,
        guard: simpledb_common::native::ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        tenant: Tid,
        instance: Uuid,
        commit_ts: u64,
        rows: Vec<(B, B)>,
        #[serde(default)]
        extra_writes: Vec<(B, B)>,
        receipt_key: B,
        receipt_val: B,
    },
    FastBatchWave {
        round: u64,
        epoch: u64,
        schema: u64,
        guard: simpledb_common::native::ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        batches: Vec<FastBatchEntry>,
    },
    DropTenant {
        tenant: Tid,
        ts: u64,
        round: u64,
    },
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
    FastWave(u32),
    DroppedTenant {
        at: Position,
        cursor: Box<Frontier>,
    },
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
fn is_tenant_dropped(state: &State, core: &LsmCore, tenant: Tid) -> bool {
    if core.state.read().2.dropped_tenants.contains_key(&tenant) {
        return true;
    }
    !state.pending.is_empty()
        && state.pending.values().any(|p| {
            p.held
                .as_ref()
                .is_some_and(|seg| seg.dropped_tenants.iter().any(|&(t, _)| t == tenant))
        })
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
    pub fn tenant_storage_bytes(&self, tid: Tid) -> u64 {
        self.active.read().core.tenant_storage_bytes(tid)
    }
    pub fn all_tenant_storage_bytes(&self) -> HashMap<Tid, u64> {
        self.active.read().core.all_tenant_storage_bytes()
    }
    pub fn has_nonempty_memtable(&self) -> bool {
        !self.active.read().core.state.read().0.is_empty()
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

    /// 0/1-hop linearizable leader-lease point read view without a Meta TSO RPC or `slot.serial` lock.
    /// Safe in Balanced mode when the leader holds a valid quorum lease (`applied_index >= committed`)
    /// and `key` has zero unresolved 2PC/private locks. Linearizes at `cur.visible_ts`, which is
    /// `>=` every committed write applied on this shard and strictly `<` every in-flight write wave's
    /// `min_commit`, so observing `cur.visible_ts` never aborts concurrent writers.
    pub fn try_lease_point_view(
        &self,
        applied_index: u64,
        instance: Uuid,
        schema: u64,
        min_ts: u64,
        key: &[u8],
    ) -> Option<(u64, DataView)> {
        if self.mode != Mode::Balanced {
            return None;
        }
        let g = self.active.read();
        let cur = &g.state.cursor;
        if cur.activated.is_none()
            || cur.protected_index == 0
            || cur.closing.is_some()
            || applied_index < cur.last_changed
        {
            return None;
        }
        let clock = cur.clock?;
        // `cur.visible_ts` is bounded by Raft-persisted `cur.timestamp`, which permanently
        // fences all future writes on this shard strictly above `read_ts` even across leader
        // crash/failover, without advancing `lock_table.max_read_ts` into `cur.read_floor`'s
        // 60-second future reservation window.
        let read_ts = cur.visible_ts;
        if read_ts == 0
            || read_ts < min_ts
            || read_ts <= cur.gc
            || clock.next_commit(read_ts).is_err()
        {
            return None;
        }
        let eff_access = gate::Access {
            instance,
            ts: read_ts,
            proof: clock,
            tables: vec![],
            schema,
            epoch: cur.epoch,
        };
        if g.state.gates.check(cur, &eff_access).is_err() {
            return None;
        }
        // Unconditionally reject if `key` has ANY active 2PC or private lock (even if its
        // `min_commit > read_ts`, since an Async Commit transaction may have already committed on
        // its primary at a higher timestamp before resolving this participant).
        if g.state.transactions.has_any_key_lock(key) {
            return None;
        }
        g.core.lock_table.observe_ts(read_ts);
        Some((read_ts, DataView::new(g.core.clone(), read_ts)))
    }

    /// Batched variant of `try_lease_point_view` acquiring `self.active.read()` and validating
    /// shard cursor/gate state ONCE for up to 64 keys, returning `(read_ts, DataView, mask)`
    /// where `mask[i]` is true iff item `i` satisfied `min_ts` and had zero active key locks.
    pub fn try_lease_point_views(
        &self,
        applied_index: u64,
        instance: Uuid,
        schema: u64,
        items: &[(u64, B)],
    ) -> Option<(u64, DataView, Vec<bool>)> {
        if self.mode != Mode::Balanced || items.is_empty() {
            return None;
        }
        let g = self.active.read();
        let cur = &g.state.cursor;
        if cur.activated.is_none()
            || cur.protected_index == 0
            || cur.closing.is_some()
            || applied_index < cur.last_changed
        {
            return None;
        }
        let clock = cur.clock?;
        let read_ts = cur.visible_ts;
        if read_ts == 0 || read_ts <= cur.gc || clock.next_commit(read_ts).is_err() {
            return None;
        }
        let eff_access = gate::Access {
            instance,
            ts: read_ts,
            proof: clock,
            tables: vec![],
            schema,
            epoch: cur.epoch,
        };
        if g.state.gates.check(cur, &eff_access).is_err() {
            return None;
        }
        let mut mask = Vec::with_capacity(items.len());
        let mut any_hit = false;
        for (min_ts, key) in items {
            let ok = read_ts >= *min_ts && !g.state.transactions.has_any_key_lock(key);
            any_hit |= ok;
            mask.push(ok);
        }
        if !any_hit {
            return None;
        }
        g.core.lock_table.observe_ts(read_ts);
        Some((read_ts, DataView::new(g.core.clone(), read_ts), mask))
    }

    /// 0/1-hop linearizable leader-lease range read view without a Meta TSO RPC or `slot.serial` lock.
    /// Safe in Balanced mode when the leader holds a valid quorum lease (`applied_index >= committed`)
    /// and `[start, end)` has zero unresolved 2PC/private locks. Linearizes at `cur.visible_ts`.
    pub fn try_lease_range_view(
        &self,
        applied_index: u64,
        instance: Uuid,
        schema: u64,
        min_ts: u64,
        start: &[u8],
        end: &[u8],
    ) -> Option<(u64, DataView)> {
        if self.mode != Mode::Balanced {
            return None;
        }
        let g = self.active.read();
        let cur = &g.state.cursor;
        if cur.activated.is_none()
            || cur.protected_index == 0
            || cur.closing.is_some()
            || applied_index < cur.last_changed
        {
            return None;
        }
        let clock = cur.clock?;
        let read_ts = cur.visible_ts;
        if read_ts == 0
            || read_ts < min_ts
            || read_ts <= cur.gc
            || clock.next_commit(read_ts).is_err()
        {
            return None;
        }
        let eff_access = gate::Access {
            instance,
            ts: read_ts,
            proof: clock,
            tables: vec![],
            schema,
            epoch: cur.epoch,
        };
        if g.state.gates.check(cur, &eff_access).is_err() {
            return None;
        }
        if g.state.transactions.has_any_key_lock_in_range(start, end) {
            return None;
        }
        g.core.lock_table.observe_ts(read_ts);
        Some((read_ts, DataView::new(g.core.clone(), read_ts)))
    }

    #[inline]
    pub fn group_id(&self) -> u64 {
        self.group.id
    }
    #[inline]
    pub fn group_uuid(&self) -> Uuid {
        self.group.uuid
    }
    #[inline]
    pub fn mode(&self) -> Mode {
        self.mode
    }
    /// Check admission invariants for a single-shard leader-side fast write (`FastInsert` /
    /// `FastAtomicUpdate` / `InsertBatch`) in both `Mode::Balanced` and `Mode::Strict`.
    /// Returns `Ok(Some((round, epoch, visible_ts, guard)))` if safe to execute directly inside
    /// the wave sequencer. In `Mode::Strict`, any key with an unpublished `private` lock returns
    /// `Err(DbError::ServerBusy("waiting for publication"))` (matching `Transaction::check_key`)
    /// so fast writes never read behind held versions and callers can retry after `Action::Protect`
    /// rather than falling back to OCC conflict paths.
    pub fn check_fast_write_gate(
        &self,
        instance: Uuid,
        schema: u64,
        min_ts: u64,
        keys: &[&[u8]],
        hint_guard: Option<simpledb_common::native::ClockGuard>,
    ) -> R<Option<(u64, u64, u64, simpledb_common::native::ClockGuard)>> {
        let g = self.active.read();
        let cur = &g.state.cursor;
        if cur.activated.is_none()
            || cur.protected_index == 0
            || cur.closing.is_some()
            || cur.schema != schema
        {
            return Ok(None);
        }
        if self.mode == Mode::Strict && g.state.strict.full() {
            return Ok(None);
        }
        let guard = match (cur.clock, hint_guard) {
            (Some(cur_g), Some(h))
                if h.identity == self.identity
                    && h.revision > cur_g.revision
                    && h.exclusive >= cur_g.exclusive =>
            {
                h
            }
            (Some(cur_g), _) => cur_g,
            (None, Some(h)) if h.identity == self.identity && cur.read_floor == 0 => h,
            (None, _) => return Ok(None),
        };
        let probe_ts = cur
            .timestamp
            .max(g.core.lock_table.max_read_ts())
            .max(min_ts);
        let Ok(commit_ts) = guard.next_commit(probe_ts) else {
            return Ok(None);
        };
        let eff_access = gate::Access {
            instance,
            ts: commit_ts - 1,
            proof: guard,
            tables: vec![],
            schema,
            epoch: cur.epoch,
        };
        if g.state.gates.check(cur, &eff_access).is_err() {
            return Ok(None);
        }
        if keys.iter().any(|k| {
            extract_tenant_id(k).is_some_and(|t| is_tenant_dropped(&g.state, &g.core, t))
        }) {
            return Ok(None);
        }
        if keys.iter().any(|k| g.state.transactions.has_private_lock(k)) {
            return Err(E::ServerBusy("waiting for publication".into()));
        }
        if keys.iter().any(|k| g.state.transactions.has_tx_lock(k)) {
            return Ok(None);
        }
        Ok(Some((cur.round, cur.epoch, cur.visible_ts, guard)))
    }

    /// Read the latest live value for `key` visible at `ts` directly from local `LsmCore`
    /// (MemTable + BlockCache + SST), returning `Ok(None)` if absent or deleted.
    pub async fn read_live_row(&self, key: &[u8], ts: u64) -> R<Option<B>> {
        let core = self.active.read().core.clone();
        Ok(match core.read_entry(key, ts).await? {
            Some((_, crate::memtable::EntryValue::Put(v))) => Some(v),
            _ => None,
        })
    }

    /// Single-lock, SST-range-pruned batch check whether any key in `keys` currently has a
    /// live `Put` value at `ts`.
    pub async fn any_live_row_exists(&self, keys: &[&[u8]], ts: u64) -> R<bool> {
        let core = self.active.read().core.clone();
        core.any_live_key_exists(keys, ts).await
    }

    fn execute(&self, at: Position, c: Command) -> R<ResultData> {
        if at.group != self.group.uuid
            || c.group != at.group
            || c.identity != self.identity
            || c.term != at.term
        {
            return Err(E::WriterFenced);
        }
        let touches_objects = matches!(
            c.action,
            Action::Install(_)
                | Action::Compact(_)
                | Action::CompactHistory(..)
                | Action::Stage(..)
                | Action::Fence(..)
                | Action::Retire(..)
        );
        let mut a = self.active.write();
        let Active { core, state } = &mut *a;
        let out = self.execute_locked(at, c.action, core, state);
        if out.is_ok() {
            let debt = Self::compute_reserve_debt(state);
            self.cached_reserve_debt.store(debt, RLX);
            if touches_objects {
                self.cached_live_object_bytes
                    .store(Self::compute_live_object_bytes(state), RLX);
            }
        }
        out
    }

    fn execute_locked(
        &self,
        at: Position,
        action: Action,
        core: &Arc<LsmCore>,
        state: &mut State,
    ) -> R<ResultData> {
        let cur = &mut state.cursor;
        match action {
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
            Action::FastWave {
                round,
                epoch,
                schema,
                guard,
                expected_lsn,
                created_ms,
                entries,
            } => {
                return self.apply_fast_wave(
                    state,
                    core,
                    at,
                    round,
                    epoch,
                    schema,
                    guard,
                    expected_lsn,
                    created_ms,
                    entries,
                );
            }
            Action::FastBatch {
                round,
                epoch,
                schema,
                guard,
                expected_lsn,
                created_ms,
                tenant,
                instance,
                commit_ts,
                rows,
                extra_writes,
                receipt_key,
                receipt_val,
            } => {
                return self.apply_fast_batch(
                    state,
                    core,
                    at,
                    round,
                    epoch,
                    schema,
                    guard,
                    expected_lsn,
                    created_ms,
                    tenant,
                    instance,
                    commit_ts,
                    rows,
                    extra_writes,
                    receipt_key,
                    receipt_val,
                );
            }
            Action::FastBatchWave {
                round,
                epoch,
                schema,
                guard,
                expected_lsn,
                created_ms,
                batches,
            } => {
                return self.apply_fast_batch_wave(
                    state,
                    core,
                    at,
                    round,
                    epoch,
                    schema,
                    guard,
                    expected_lsn,
                    created_ms,
                    batches,
                );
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
                if b.writes
                    .iter()
                    .any(|op| extract_tenant_id(op.key()) != Some(b.tenant))
                {
                    return Err(reject("tenant key mismatch"));
                }
                if is_tenant_dropped(state, core, b.tenant) {
                    return Err(E::TenantSuspended(format!(
                        "tenant {} has been dropped",
                        b.tenant
                    )));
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
            Action::DropTenant { tenant, ts, round } => {
                if tenant == 0 || tenant == simpledb_common::DEFAULT_TENANT_ID {
                    return Err(E::Forbidden("cannot drop default tenant".into()));
                }
                if cur.activated.is_none() {
                    return Err(E::WriterFenced);
                }
                if cur.closing.is_some() {
                    return Err(E::ServerBusy("round closing".into()));
                }
                if round != cur.round {
                    return Err(E::ServerBusy("stale recovery round".into()));
                }
                // Idempotent replay/retry: if this tenant was already dropped on this shard
                // (pending Strict archive or already exposed in Manifest), return its proof.
                if let Some((pending_idx, _)) = state.pending.iter().find(|(_, p)| {
                    p.held
                        .as_ref()
                        .is_some_and(|seg| seg.dropped_tenants.iter().any(|&(t, _)| t == tenant))
                }) {
                    let drop_pos = Position {
                        group: self.group.uuid,
                        index: *pending_idx,
                        term: at.term,
                    };
                    return Ok(ResultData::DroppedTenant {
                        at: drop_pos,
                        cursor: Box::new(state.cursor.clone()),
                    });
                }
                if core.state.read().2.dropped_tenants.contains_key(&tenant) {
                    // In Mode::Strict, `Manifest.dropped_tenants` is only populated inside
                    // `expose()` after `Action::Protect` proved S3 durability, so returning
                    // `index: cur.protected_index` guarantees `cursor.protected_index >= at.index`
                    // and callers will not hang waiting for a fresh Strict archive mark in a newer round.
                    let drop_pos = Position {
                        group: self.group.uuid,
                        index: cur.protected_index,
                        term: at.term,
                    };
                    return Ok(ResultData::DroppedTenant {
                        at: drop_pos,
                        cursor: Box::new(state.cursor.clone()),
                    });
                }
                if state.transactions.has_unfinished_for_tenant(tenant) {
                    return Err(E::ServerBusy(
                        "unfinished tenant transactions pending".into(),
                    ));
                }
                if ts == 0 || ts <= cur.gc {
                    return Err(reject("drop timestamp below safe point"));
                }
                if ts <= cur.timestamp {
                    return Err(reject("drop timestamp behind shard frontier"));
                }
                if let Some(proof) = cur.clock {
                    proof.next_commit(ts.saturating_sub(1))?;
                }
                let lsn = cur
                    .lsn
                    .checked_add(1)
                    .ok_or_else(|| reject("LSN exhausted"))?;
                let drop_key = simpledb_common::codec::tenant_key_prefix(tenant);
                let created_ms = ts >> 18;
                let bytes = 64u64;
                let seg = WalSegment {
                    writer_epoch: at.term,
                    wal_seq: lsn,
                    min_ts: ts,
                    max_ts: ts,
                    commit_unix_ms: created_ms,
                    records: vec![TxnWalRecord {
                        commit_ts: ts,
                        tenant_id: tenant,
                        ops: vec![WriteOp::Delete { key: drop_key }],
                    }],
                    dropped_tenants: vec![(tenant, ts)],
                    ..Default::default()
                };
                cur.last_changed = at.index;
                cur.last_business = at.index;
                cur.lsn = lsn;
                cur.timestamp = cur.timestamp.max(ts);
                cur.debt = cur.debt.saturating_add(bytes);
                if state.pending.is_empty() {
                    cur.oldest_pending_ms = created_ms;
                }
                let held = if self.mode == Mode::Strict {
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
                            ts,
                            created_ms,
                            bytes,
                            held,
                        });
                    }
                    std::collections::btree_map::Entry::Occupied(mut slot) => {
                        let p = slot.get_mut();
                        p.lsn = lsn;
                        p.ts = p.ts.min(ts);
                        p.bytes = p.bytes.saturating_add(bytes);
                        if let (Some(existing), Some(mut extra)) = (&mut p.held, held) {
                            existing.wal_seq = lsn;
                            existing.min_ts = existing.min_ts.min(extra.min_ts);
                            existing.max_ts = existing.max_ts.max(extra.max_ts);
                            existing.records.append(&mut extra.records);
                            existing.dropped_tenants.append(&mut extra.dropped_tenants);
                        }
                    }
                }
                state.strict.local(at, lsn);
                return Ok(ResultData::DroppedTenant {
                    at,
                    cursor: Box::new(state.cursor.clone()),
                });
            }
        }
        Ok(ResultData::Progress(Box::new(state.cursor.clone())))
    }
}

impl DataMachine {
    #[allow(clippy::too_many_arguments)]
    fn validate_fast_header(
        &self,
        cur: &Frontier,
        round: u64,
        epoch: u64,
        schema: u64,
        guard: simpledb_common::native::ClockGuard,
        expected_lsn: u64,
        count: usize,
        max_count: usize,
    ) -> R<()> {
        if count == 0
            || count > max_count
            || cur.activated.is_none()
            || cur.closing.is_some()
            || round != cur.round
            || epoch != cur.epoch
            || schema != cur.schema
            || expected_lsn != cur.lsn
            || guard.identity != self.identity
            || cur
                .clock
                .is_some_and(|g| g.revision == guard.revision && g != guard)
            || (cur.clock.is_none_or(|g| g.revision < guard.revision)
                && cur.clock.is_some_and(|g| g.exclusive > guard.exclusive))
        {
            return Err(E::WriterFenced);
        }
        cur.lsn
            .checked_add(count as u64)
            .ok_or_else(|| reject("LSN exhausted"))?;
        Ok(())
    }

    fn check_fast_gates(
        state: &State,
        guard: simpledb_common::native::ClockGuard,
        schema: u64,
        epoch: u64,
        instance_min_start: Vec<(Uuid, u64)>,
    ) -> R<()> {
        for (instance, min_start) in instance_min_start {
            let access = gate::Access {
                instance,
                ts: min_start,
                proof: guard,
                tables: Vec::new(),
                schema,
                epoch,
            };
            state.gates.check(&state.cursor, &access)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_fast_records(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        guard: simpledb_common::native::ClockGuard,
        created_ms: u64,
        min_ts: u64,
        max_ts: u64,
        total_bytes: u64,
        records: Vec<TxnWalRecord>,
    ) -> ResultData {
        let count = records.len() as u32;
        let final_lsn = state.cursor.lsn + u64::from(count);
        let seg = WalSegment {
            writer_epoch: at.term,
            wal_seq: final_lsn,
            min_ts,
            max_ts,
            commit_unix_ms: created_ms,
            records,
            ..Default::default()
        };
        let cur = &mut state.cursor;
        if cur.clock.is_none_or(|g| g.revision < guard.revision) {
            cur.clock = Some(guard);
        }
        cur.last_changed = at.index;
        cur.last_business = at.index;
        cur.lsn = final_lsn;
        cur.timestamp = cur.timestamp.max(max_ts);
        cur.debt = cur.debt.saturating_add(total_bytes);
        if state.pending.is_empty() {
            cur.oldest_pending_ms = created_ms;
        }
        let held = if self.mode == Mode::Strict {
            for rec in &seg.records {
                state.transactions.hold(at.index, &rec.ops);
            }
            Some(seg)
        } else {
            make_visible(core, cur, &seg);
            None
        };
        match state.pending.entry(at.index) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                cur.pending_writes += 1;
                slot.insert(Pending {
                    lsn: final_lsn,
                    ts: min_ts,
                    created_ms,
                    bytes: total_bytes,
                    held,
                });
            }
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                let p = slot.get_mut();
                p.lsn = final_lsn;
                p.ts = p.ts.min(min_ts);
                p.bytes = p.bytes.saturating_add(total_bytes);
                if let (Some(existing), Some(mut extra)) = (&mut p.held, held) {
                    existing.wal_seq = final_lsn;
                    existing.min_ts = existing.min_ts.min(extra.min_ts);
                    existing.max_ts = existing.max_ts.max(extra.max_ts);
                    existing.records.append(&mut extra.records);
                }
            }
        }
        state.strict.local(at, final_lsn);
        ResultData::FastWave(count)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_fast_wave(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        round: u64,
        epoch: u64,
        schema: u64,
        guard: simpledb_common::native::ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        entries: Vec<FastWaveEntry>,
    ) -> R<ResultData> {
        self.validate_fast_header(
            &state.cursor,
            round,
            epoch,
            schema,
            guard,
            expected_lsn,
            entries.len(),
            1 << 16,
        )?;
        {
            let cur = &state.cursor;
            let mut prev_ts = cur.timestamp;
            let mut instance_min_start: Vec<(Uuid, u64)> = Vec::new();
            for e in &entries {
                if e.instance.is_nil()
                    || e.commit_ts <= prev_ts
                    || e.commit_ts <= cur.gc
                    || e.commit_ts & 1 == 0
                    || guard.next_commit(e.commit_ts - 1)? != e.commit_ts
                {
                    return Err(E::WriterFenced);
                }
                prev_ts = e.commit_ts;
                let start_ts = e.commit_ts - 1;
                if let Some(slot) = instance_min_start.iter_mut().find(|(id, _)| *id == e.instance) {
                    slot.1 = slot.1.min(start_ts);
                } else {
                    instance_min_start.push((e.instance, start_ts));
                }
                if e.extra_receipts.len() > 512 {
                    return Err(reject("too many folded receipts in fast wave entry"));
                }
                if is_tenant_dropped(state, core, e.tenant) {
                    let multi_tenant =
                        entries.len() > 1 && entries.iter().any(|x| x.tenant != entries[0].tenant);
                    if multi_tenant {
                        return Err(E::WriterFenced);
                    }
                    return Err(E::TenantSuspended(format!(
                        "tenant {} has been dropped",
                        e.tenant
                    )));
                }
                if !e.receipt_key.is_empty() {
                    state.transactions.check_key(&e.receipt_key, e.tenant)?;
                }
                for (erk, _) in &e.extra_receipts {
                    if !erk.is_empty() {
                        state.transactions.check_key(erk, e.tenant)?;
                    }
                }
                match (&e.row_key, &e.row_val) {
                    (Some(rk), Some(_)) => state.transactions.check_key(rk, e.tenant)?,
                    (None, None) => {
                        if e.receipt_key.is_empty()
                            && e.extra_receipts.iter().all(|(erk, _)| erk.is_empty())
                        {
                            return Err(reject("empty fast wave entry"));
                        }
                    }
                    _ => return Err(reject("malformed fast wave entry")),
                }
            }
            Self::check_fast_gates(state, guard, schema, epoch, instance_min_start)?;
        }
        let min_ts = entries[0].commit_ts;
        let max_ts = entries[entries.len() - 1].commit_ts;
        let mut total_bytes = 0u64;
        let mut records = Vec::with_capacity(entries.len());
        for e in entries {
            let mut ops = Vec::with_capacity(
                usize::from(e.row_key.is_some()) + 1 + e.extra_receipts.len(),
            );
            if let (Some(rk), Some(rv)) = (e.row_key, e.row_val) {
                total_bytes = total_bytes.saturating_add((rk.len() + rv.len()) as u64);
                ops.push(WriteOp::Put { key: rk, value: rv });
            }
            if !e.receipt_key.is_empty() {
                total_bytes = total_bytes
                    .saturating_add((e.receipt_key.len() + e.receipt_val.len()) as u64);
                ops.push(WriteOp::Put { key: e.receipt_key, value: e.receipt_val });
            }
            for (erk, erv) in e.extra_receipts {
                if !erk.is_empty() {
                    total_bytes = total_bytes.saturating_add((erk.len() + erv.len()) as u64);
                    ops.push(WriteOp::Put { key: erk, value: erv });
                }
            }
            records.push(TxnWalRecord { commit_ts: e.commit_ts, tenant_id: e.tenant, ops });
        }
        Ok(self.commit_fast_records(
            state, core, at, guard, created_ms, min_ts, max_ts, total_bytes, records,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_fast_batch(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        round: u64,
        epoch: u64,
        schema: u64,
        guard: simpledb_common::native::ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        tenant: Tid,
        instance: Uuid,
        commit_ts: u64,
        rows: Vec<(B, B)>,
        extra_writes: Vec<(B, B)>,
        receipt_key: B,
        receipt_val: B,
    ) -> R<ResultData> {
        self.apply_fast_batch_wave(
            state,
            core,
            at,
            round,
            epoch,
            schema,
            guard,
            expected_lsn,
            created_ms,
            vec![FastBatchEntry {
                tenant,
                instance,
                commit_ts,
                rows,
                extra_writes,
                receipt_key,
                receipt_val,
            }],
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_fast_batch_wave(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        round: u64,
        epoch: u64,
        schema: u64,
        guard: simpledb_common::native::ClockGuard,
        expected_lsn: u64,
        created_ms: u64,
        batches: Vec<FastBatchEntry>,
    ) -> R<ResultData> {
        self.validate_fast_header(
            &state.cursor,
            round,
            epoch,
            schema,
            guard,
            expected_lsn,
            batches.len(),
            256,
        )?;
        {
            let cur = &state.cursor;
            let mut prev_ts = cur.timestamp;
            let mut instance_min_start: Vec<(Uuid, u64)> = Vec::new();
            for b in &batches {
                if b.rows.is_empty()
                    || b.rows.len() > 4096
                    || b.extra_writes.len() > 16_384
                    || b.instance.is_nil()
                    || b.commit_ts <= prev_ts
                    || b.commit_ts <= cur.gc
                    || b.commit_ts & 1 == 0
                    || guard.next_commit(b.commit_ts - 1)? != b.commit_ts
                {
                    return Err(E::WriterFenced);
                }
                prev_ts = b.commit_ts;
                let start_ts = b.commit_ts - 1;
                if let Some(slot) = instance_min_start.iter_mut().find(|(id, _)| *id == b.instance) {
                    slot.1 = slot.1.min(start_ts);
                } else {
                    instance_min_start.push((b.instance, start_ts));
                }
                if is_tenant_dropped(state, core, b.tenant) {
                    let multi_tenant =
                        batches.len() > 1 && batches.iter().any(|x| x.tenant != batches[0].tenant);
                    if multi_tenant {
                        return Err(E::WriterFenced);
                    }
                    return Err(E::TenantSuspended(format!(
                        "tenant {} has been dropped",
                        b.tenant
                    )));
                }
                if !b.receipt_key.is_empty() {
                    state.transactions.check_key(&b.receipt_key, b.tenant)?;
                }
                for (rk, _) in &b.rows {
                    state.transactions.check_key(rk, b.tenant)?;
                }
                for (ek, _) in &b.extra_writes {
                    state.transactions.check_key(ek, b.tenant)?;
                }
            }
            Self::check_fast_gates(state, guard, schema, epoch, instance_min_start)?;
        }
        let min_ts = batches[0].commit_ts;
        let max_ts = batches[batches.len() - 1].commit_ts;
        let mut total_bytes = 0u64;
        let mut records = Vec::with_capacity(batches.len());
        for b in batches {
            let has_receipt = !b.receipt_key.is_empty();
            let mut ops =
                Vec::with_capacity(b.rows.len() + b.extra_writes.len() + usize::from(has_receipt));
            for (rk, rv) in b.rows {
                total_bytes = total_bytes.saturating_add((rk.len() + rv.len()) as u64);
                ops.push(WriteOp::Put { key: rk, value: rv });
            }
            for (ek, ev) in b.extra_writes {
                total_bytes = total_bytes.saturating_add((ek.len() + ev.len()) as u64);
                ops.push(WriteOp::Put { key: ek, value: ev });
            }
            if has_receipt {
                total_bytes = total_bytes
                    .saturating_add((b.receipt_key.len() + b.receipt_val.len()) as u64);
                ops.push(WriteOp::Put { key: b.receipt_key, value: b.receipt_val });
            }
            records.push(TxnWalRecord { commit_ts: b.commit_ts, tenant_id: b.tenant, ops });
        }
        Ok(self.commit_fast_records(
            state, core, at, guard, created_ms, min_ts, max_ts, total_bytes, records,
        ))
    }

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
                p.ts = p.ts.min(b.timestamp);
                p.bytes = p.bytes.saturating_add(bytes);
                if let (Some(existing), Some(mut extra)) = (&mut p.held, held) {
                    existing.wal_seq = lsn;
                    existing.min_ts = existing.min_ts.min(extra.min_ts);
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
    if !seg.dropped_tenants.is_empty() {
        let mid = core.apply_native_tenant_drops(&seg.dropped_tenants, seg);
        cur.manifest = mid;
        core.atoms[A_VIS].fetch_max(seg.max_ts, REL);
        cur.visible_lsn = seg.wal_seq;
        cur.visible_ts = cur.visible_ts.max(seg.max_ts);
        return;
    }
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
        let result = self.execute(at, cmd);
        if result.is_ok() {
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
