//! The primary data group is the only decision maker. The replicated prewrite
//! contains everything a new coordinator needs to complete a secondary.
use super::*;
use gate::{Access, Operation};
use simpledb_common::native::ClockGuard;
use std::collections::BTreeSet;

/// Number of completed transaction records retained in memory before pruning.
pub const DEFAULT_KEEP_RECENT_TX_RECORDS: usize = 4096;
/// Maximum write-set size eligible for parallel pre-lock version prefetching.
pub const MAX_PREFETCH_WRITE_KEYS: usize = 1024;
/// Chunk size used when parallel-prefetching write-set versions outside the sequencer lock.
pub const PREFETCH_WRITE_CHUNK_SIZE: usize = 32;
/// Maximum byte length accepted for a transaction receipt suffix after `TX_RECEIPT_KEY_PREFIX`.
const MAX_TX_RECEIPT_SUFFIX_LEN: usize = 128;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Protocol {
    One,
    Two,
    Async,
    AsyncOneRtt,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Participant {
    pub group: Uuid,
    pub epoch: u64,
    pub digest: [u8; 32],
    pub count: u32,
}
impl Participant {
    pub fn new(group: Uuid, epoch: u64, writes: &[WriteOp]) -> R<Self> {
        if writes.is_empty() || writes.len() > 1 << 20 {
            return Err(reject("invalid write count"));
        }
        let mut hash = Sha256::new();
        for op in writes {
            let key = op.key();
            hash.update((key.len() as u64).to_be_bytes());
            hash.update(key);
            match op {
                WriteOp::Put { value, .. } => {
                    hash.update([1]);
                    hash.update((value.len() as u64).to_be_bytes());
                    hash.update(value);
                }
                WriteOp::Delete { .. } => hash.update([0]),
            }
        }
        Ok(Self {
            group,
            epoch,
            digest: hash.finalize().into(),
            count: writes.len() as u32,
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Plan {
    pub id: Uuid,
    pub tenant: Tid,
    pub start: u64,
    pub instance: Uuid,
    pub round: u64,
    pub schema: u64,
    pub tables: Vec<u64>,
    pub guard: ClockGuard,
    pub protocol: Protocol,
    pub primary: u64,
    pub participants: BTreeMap<u64, Participant>,
    pub created_ms: u64,
    pub resolve_after_ms: u64,
    /// Optional per-key write-conflict baselines (`key -> baseline_ts >= start`) populated for
    /// cross-node `READ COMMITTED` (`stmt_ts`) and `REPEATABLE READ` + `FOR UPDATE`/`FOR SHARE`
    /// (`verified_ts`). Keys absent from this map default to `self.start`.
    #[serde(default)]
    pub key_baselines: BTreeMap<B, u64>,
}
impl Plan {
    /// Effective MVCC write-conflict baseline timestamp for `key` (always `>= self.start`).
    #[inline]
    pub fn conflict_baseline(&self, key: &[u8]) -> u64 {
        self.key_baselines
            .get(key)
            .copied()
            .map_or(self.start, |b| b.max(self.start))
    }
    /// Maximum conflict baseline across all keys in this plan (at least `self.start`).
    #[inline]
    pub fn max_conflict_baseline(&self) -> u64 {
        self.key_baselines
            .values()
            .copied()
            .fold(self.start, u64::max)
    }
    pub fn digest(&self) -> R<[u8; 32]> {
        Ok(sum(&bincode::serialize(self).map_err(int_err)?))
    }
    pub fn access(&self, id: u64) -> R<Access> {
        Ok(Access {
            instance: self.instance,
            ts: self.start,
            proof: self.guard,
            tables: self.tables.clone(),
            schema: self.schema,
            epoch: self.participants.get(&id).ok_or(E::WriterFenced)?.epoch,
        })
    }
    fn verify(&self, mode: Mode, identity: Identity, group: &Group) -> R<()> {
        if self.guard.identity != identity
            || self.id.is_nil()
            || self.start == 0
            || self.start & 1 != 0
            || self.instance.is_nil()
            || self.round == 0
            || self.resolve_after_ms < self.created_ms
            || self
                .participants
                .get(&group.id)
                .is_none_or(|p| p.group != group.uuid)
            || !self.participants.contains_key(&self.primary)
            || self.participants.keys().any(|id| *id <= 1)
            || self
                .participants
                .values()
                .map(|p| p.group)
                .collect::<BTreeSet<_>>()
                .len()
                != self.participants.len()
            || (self.protocol == Protocol::One) != (self.participants.len() == 1)
            || (mode == Mode::Strict && matches!(self.protocol, Protocol::Async | Protocol::AsyncOneRtt))
            || self.key_baselines.values().any(|&b| b < self.start)
        {
            return Err(E::WriterFenced);
        }
        self.guard.next_commit(self.max_conflict_baseline())?;
        Ok(())
    }
    fn check_prepare(&self, member: &Participant, w: &Prepared, digest: [u8; 32]) -> R<()> {
        if w.id != self.id
            || w.plan != digest
            || w.applied.identity != self.guard.identity
            || w.applied.position.group != member.group
            || w.applied.position.index == 0
            || w.applied.position.term == 0
            || w.applied.digest != member.digest
            || w.applied.round != self.round
            || w.min_commit <= self.start
            || w.min_commit & 1 != 1
        {
            return Err(reject("inconsistent prewrite receipt"));
        }
        self.guard.next_commit(w.min_commit - 1)?;
        Ok(())
    }
    pub fn validate_prepares(&self, proofs: &BTreeMap<u64, Prepared>) -> R<u64> {
        let digest = self.digest()?;
        self.validate_prepares_with_digest(digest, proofs)
    }
    pub(super) fn validate_prepares_with_digest(
        &self,
        digest: [u8; 32],
        proofs: &BTreeMap<u64, Prepared>,
    ) -> R<u64> {
        if proofs.len() != self.participants.len() {
            return Err(reject("missing transaction participants"));
        }
        let mut min = self.guard.next_commit(self.max_conflict_baseline())?;
        for (id, p) in &self.participants {
            let w = proofs
                .get(id)
                .ok_or_else(|| reject("missing prewrite receipt"))?;
            self.check_prepare(p, w, digest)?;
            min = min.max(w.min_commit);
        }
        self.guard.next_commit(min - 1)?;
        Ok(min)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Prepared {
    pub id: Uuid,
    pub plan: [u8; 32],
    pub applied: Applied,
    pub min_commit: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Verdict {
    pub plan: Plan,
    pub commit: Option<u64>,
    pub prepared: BTreeMap<u64, Prepared>,
    pub applied: Applied,
}
impl Verdict {
    pub fn verify(&self) -> R<()> {
        self.verify_returning_digest().map(|_| ())
    }
    pub(super) fn verify_returning_digest(&self) -> R<[u8; 32]> {
        let p = &self.plan;
        let digest = p.digest()?;
        self.verify_with_digest(digest)?;
        Ok(digest)
    }
    pub(super) fn verify_with_digest(&self, digest: [u8; 32]) -> R<()> {
        let p = &self.plan;
        if self.applied.identity != p.guard.identity
            || self.applied.round != p.round
            || self.applied.digest != digest
            || self.applied.position.group
                != p.participants.get(&p.primary).ok_or(E::WriterFenced)?.group
            || self.applied.position.index == 0
            || self.applied.position.term == 0
        {
            return Err(E::WriterFenced);
        }
        if let Some(t) = self.commit {
            if t <= p.start || t & 1 == 0 || p.guard.next_commit(t - 1)? != t {
                return Err(reject("invalid commit timestamp"));
            }
            if p.protocol != Protocol::One
                && t < p.validate_prepares_with_digest(digest, &self.prepared)?
            {
                return Err(reject("commit below participant minimum"));
            }
        } else if !self.prepared.is_empty() {
            return Err(reject("abort contains commit evidence"));
        }
        Ok(())
    }
    pub fn covered(&self, p: &Published) -> bool {
        p.identity == self.applied.identity
            && (p.round >= self.plan.round
                || (p.strict_delta && p.round.checked_add(1) == Some(self.plan.round)))
            && p.manifest != [0; 32]
            && std::iter::once(self.applied.position)
                .chain(self.prepared.values().map(|v| v.applied.position))
                .all(|at| p.through.get(&at.group).is_some_and(|n| *n >= at.index))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Step {
    Start {
        plan: Plan,
        writes: Vec<WriteOp>,
        expected_lsn: u64,
        min_commit: u64,
    },
    Decide {
        plan: Plan,
        commit: Option<u64>,
        prepared: BTreeMap<u64, Prepared>,
    },
    Resolve(Verdict),
    Complete {
        tx: Uuid,
        proofs: BTreeMap<u64, Applied>,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Prepared(Plan, Prepared),
    Final {
        verdict: Verdict,
        local: Applied,
        lsn: u64,
        complete: bool,
    },
}
impl Status {
    pub fn plan(&self) -> &Plan {
        match self {
            Self::Prepared(p, _) => p,
            Self::Final { verdict, .. } => &verdict.plan,
        }
    }
    pub fn verdict(&self) -> Option<&Verdict> {
        match self {
            Self::Final { verdict, .. } => Some(verdict),
            _ => None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Intent {
    writes: Vec<WriteOp>,
}
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub(super) struct Transactions {
    records: BTreeMap<Uuid, Status>,
    redo: BTreeMap<Uuid, Intent>,
    locks: BTreeMap<B, Uuid>,
    incomplete: BTreeSet<Uuid>,
    private: BTreeMap<B, u64>,
    #[serde(default)]
    pruned_through_round: u64,
    #[serde(skip)]
    completed_one: BTreeSet<(u64, Uuid)>,
    #[serde(skip)]
    completed_two: BTreeSet<(u64, u64, Uuid)>,
    #[serde(skip)]
    completed_indexed: bool,
}
impl Transactions {
    #[cfg(test)]
    pub(super) fn record_count(&self) -> usize {
        self.records.len()
    }
    pub(super) fn unresolved(&self) -> bool {
        !self.incomplete.is_empty()
    }
    pub(super) fn busy(&self) -> bool {
        !self.redo.is_empty()
    }
    #[inline]
    pub(super) fn has_tx_lock(&self, key: &[u8]) -> bool {
        self.locks.contains_key(key)
    }
    #[inline]
    pub(super) fn has_private_lock(&self, key: &[u8]) -> bool {
        self.private.contains_key(key)
    }
    #[inline]
    pub(super) fn has_any_key_lock(&self, key: &[u8]) -> bool {
        self.locks.contains_key(key) || self.private.contains_key(key)
    }
    #[inline]
    pub(super) fn has_any_key_lock_in_range(&self, start: &[u8], end: &[u8]) -> bool {
        use std::ops::Bound;
        if start >= end {
            return false;
        }
        (!self.locks.is_empty()
            && self
                .locks
                .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
                .next()
                .is_some())
            || (!self.private.is_empty()
                && self
                    .private
                    .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
                    .next()
                    .is_some())
    }
    pub(super) fn has_pending_for(&self, a: &Access) -> bool {
        self.redo.keys().any(|id| match &self.records[id] {
            Status::Prepared(p, w) => {
                w.min_commit <= a.ts
                    && (p.tables.is_empty()
                        || a.tables.is_empty()
                        || a.tables.iter().any(|k| p.tables.contains(k)))
            }
            _ => false,
        })
    }
    pub(super) fn blocks(&self, op: &Operation) -> bool {
        self.redo.keys().any(|id| {
            let p = self.records[id].plan();
            match op {
                Operation::Rewrite { .. } => true,
                Operation::Schema { tables, .. } => {
                    p.tables.is_empty() || p.tables.iter().any(|t| tables.contains(t))
                }
                Operation::Garbage { through } => p.start <= *through,
                Operation::Revoke { instance } => p.instance == *instance,
            }
        })
    }
    pub(super) fn hold(&mut self, index: u64, writes: &[WriteOp]) {
        for w in writes {
            self.private.insert(w.key().clone(), index);
        }
    }
    pub(super) fn published(&mut self, through: u64) {
        self.private.retain(|_, i| *i > through);
    }
    /// Deterministically purge any pending 2PC prewrites, key locks, and unpublished private
    /// entries belonging to `tenant`. Returns `(removed_prewrite_bytes, had_prepared)`.
    pub(super) fn purge_tenant(&mut self, tenant: Tid) -> (u64, bool) {
        let mut removed_bytes = 0u64;
        let to_remove: Vec<Uuid> = self
            .redo
            .keys()
            .copied()
            .filter(|id| self.records.get(id).is_some_and(|s| s.plan().tenant == tenant))
            .collect();
        let had_prepared = !to_remove.is_empty();
        for tx_id in to_remove {
            if let Some(intent) = self.redo.remove(&tx_id) {
                for op in &intent.writes {
                    removed_bytes = removed_bytes.saturating_add(op.approx_bytes() as u64);
                    self.locks.remove(op.key());
                }
            }
            self.records.remove(&tx_id);
            self.incomplete.remove(&tx_id);
        }
        if had_prepared {
            self.completed_indexed = false;
            self.completed_one.clear();
            self.completed_two.clear();
        }
        self.private
            .retain(|k, _| extract_tenant_id(k) != Some(tenant));
        (removed_bytes, had_prepared)
    }
    fn ensure_completed_index(&mut self) {
        if self.completed_indexed {
            return;
        }
        self.completed_one.clear();
        self.completed_two.clear();
        for (&id, status) in &self.records {
            if let Status::Final {
                verdict,
                local,
                complete: true,
                ..
            } = status
                && !self.redo.contains_key(&id)
                && !self.incomplete.contains(&id)
            {
                if verdict.plan.protocol == Protocol::One {
                    self.completed_one.insert((local.position.index, id));
                } else {
                    self.completed_two
                        .insert((verdict.plan.round, local.position.index, id));
                }
            }
        }
        self.completed_indexed = true;
    }
    pub(super) fn note_record(&mut self, id: Uuid, status: Status) {
        if self.completed_indexed
            && let Status::Final {
                verdict,
                local,
                complete: true,
                ..
            } = &status
            && !self.redo.contains_key(&id)
            && !self.incomplete.contains(&id)
        {
            if verdict.plan.protocol == Protocol::One {
                self.completed_one.insert((local.position.index, id));
            } else {
                self.completed_two
                    .insert((verdict.plan.round, local.position.index, id));
            }
        }
        self.records.insert(id, status);
    }
    pub(super) fn prune_completed(
        &mut self,
        one_through: u64,
        two_through: u64,
        current_round: u64,
    ) {
        self.prune_completed_keeping(
            one_through,
            two_through,
            current_round,
            DEFAULT_KEEP_RECENT_TX_RECORDS,
        );
    }

    pub(super) fn prune_completed_keeping(
        &mut self,
        one_through: u64,
        two_through: u64,
        current_round: u64,
        keep_recent: usize,
    ) {
        if self.records.len() <= keep_recent {
            return;
        }
        self.ensure_completed_index();
        while self.records.len() > keep_recent {
            let Some(&(idx, id)) = self.completed_one.first() else {
                break;
            };
            if idx > one_through {
                break;
            }
            self.completed_one.pop_first();
            if !self.redo.contains_key(&id) && !self.incomplete.contains(&id) {
                self.records.remove(&id);
            }
        }
        if current_round == 0 {
            return;
        }
        while self.records.len() > keep_recent {
            let Some(&(round, idx, id)) = self.completed_two.first() else {
                break;
            };
            if round >= current_round || idx > two_through {
                break;
            }
            self.completed_two.pop_first();
            if !self.redo.contains_key(&id) && !self.incomplete.contains(&id) {
                self.records.remove(&id);
                self.pruned_through_round = self.pruned_through_round.max(round);
            }
        }
    }
    pub(super) fn verify_consistency(&self, prewrite_bytes: u64) -> R<()> {
        let mut expected_bytes = 0u64;
        let mut expected_locks: BTreeMap<&[u8], Uuid> = BTreeMap::new();
        for (&tx_id, intent) in &self.redo {
            if !matches!(self.records.get(&tx_id), Some(Status::Prepared(_, _))) {
                return Err(cor("snapshot redo without matching prepared transaction record"));
            }
            for op in &intent.writes {
                let sz = op.approx_bytes() as u64;
                expected_bytes = expected_bytes
                    .checked_add(sz)
                    .ok_or_else(|| cor("snapshot prewrite_bytes overflow"))?;
                if expected_locks.insert(op.key().as_ref(), tx_id).is_some() {
                    return Err(cor("snapshot duplicate lock key across redo intents"));
                }
                if self.locks.get(op.key()) != Some(&tx_id) {
                    return Err(cor("snapshot redo key missing from transaction locks"));
                }
            }
        }
        if self.locks.len() != expected_locks.len() {
            return Err(cor("snapshot transaction locks do not match redo intents"));
        }
        for (&tx_id, status) in &self.records {
            match status {
                Status::Prepared(_, _) if !self.redo.contains_key(&tx_id) => {
                    return Err(cor("snapshot prepared transaction missing redo intent"));
                }
                Status::Final { .. } if self.redo.contains_key(&tx_id) => {
                    return Err(cor("snapshot final transaction retains redo intent"));
                }
                _ => {}
            }
        }
        if expected_bytes != prewrite_bytes {
            return Err(cor("snapshot prewrite_bytes mismatch"));
        }
        Ok(())
    }
    #[inline]
    pub(super) fn check_key(&self, k: &[u8], tenant: Tid) -> R<()> {
        if extract_tenant_id(k) != Some(tenant) {
            return Err(reject("wrong tenant or empty key"));
        }
        if self.private.contains_key(k) {
            return Err(E::ServerBusy("waiting for publication".into()));
        }
        if self.locks.contains_key(k) {
            return Err(E::ServerBusy("transaction resolution pending".into()));
        }
        Ok(())
    }
    fn check(&self, writes: &[WriteOp], tenant: Tid) -> R<()> {
        let mut distinct = BTreeSet::new();
        for w in writes {
            let k = w.key();
            if extract_tenant_id(k) != Some(tenant) || !distinct.insert(k) {
                return Err(reject("duplicate key or wrong tenant in participant"));
            }
            if self.private.contains_key(k) {
                return Err(E::ServerBusy("waiting for publication".into()));
            }
            if self.locks.contains_key(k) {
                return Err(E::ServerBusy("transaction resolution pending".into()));
            }
        }
        Ok(())
    }
}

/// A local, non-replicated lookup. Never retain row values or use a lookup
/// after restore, apply, or a change to either physical key.
pub struct InsertProbe {
    core: Arc<LsmCore>,
    visible_lsn: u64,
    visible_ts: u64,
    start: u64,
    keys: [B; 2],
    versions: [Option<(u64, bool)>; 2],
}

async fn insert_versions(
    core: &LsmCore,
    writes: &[WriteOp],
    visible: u64,
    start: u64,
) -> R<[Option<(u64, bool)>; 2]> {
    let mut versions = [None; 2];
    // A new receipt cannot have a post-snapshot conflict if the whole
    // prefix is older. The row still needs a presence test, including deletes.
    for i in 0..if visible > start { 2 } else { 1 } {
        versions[i] = core
            .read_entry(writes[i].key(), visible)
            .await?
            .map(|(ts, entry)| (ts, matches!(entry, Ev::Put(_))));
    }
    Ok(versions)
}

impl DataMachine {
    /// A wave may move an independent prewrite ahead of a queued decision.
    /// Do not do that if it might observe a lock that the decision releases.
    pub fn has_write_intent(&self, writes: &[WriteOp]) -> bool {
        let active = self.active.read();
        writes
            .iter()
            .any(|w| active.state.transactions.locks.contains_key(w.key()))
    }
    pub fn transaction_status(&self, id: Uuid) -> Option<Status> {
        self.active
            .read()
            .state
            .transactions
            .records
            .get(&id)
            .cloned()
    }
    pub fn pruned_through_round(&self) -> u64 {
        self.active.read().state.transactions.pruned_through_round
    }
    /// Only immutable final decisions may satisfy an identical retry without
    /// another log entry. Prepared votes always follow the normal sequencer.
    pub fn completed_step(&self, step: &Step) -> Option<Status> {
        let id = match step {
            Step::Start { plan, .. } | Step::Decide { plan, .. } => plan.id,
            Step::Resolve(v) => v.plan.id,
            Step::Complete { tx, .. } => *tx,
        };
        let a = self.active.read();
        let old = a.state.transactions.records.get(&id)?;
        let Status::Final {
            verdict: v,
            complete,
            ..
        } = old
        else {
            return None;
        };
        let primary = v.plan.primary == self.group.id;
        let matches = match step {
            Step::Start { plan, writes, .. } => {
                plan == &v.plan
                    && v.plan.participants.get(&self.group.id)
                        == Some(
                            &Participant::new(self.group.uuid, a.state.cursor.epoch, writes)
                                .ok()?,
                        )
            }
            Step::Decide { plan, commit, .. } => primary && plan == &v.plan && *commit == v.commit,
            Step::Resolve(previous) => !primary && previous == v,
            Step::Complete { .. } => primary && *complete,
        };
        matches.then(|| old.clone())
    }
    pub fn unfinished(&self) -> Vec<Status> {
        let a = self.active.read();
        let t = &a.state.transactions;
        t.incomplete
            .iter()
            .map(|id| t.records[id].clone())
            .collect()
    }
    /// A narrow proof may only be used for this exact physical point. A
    /// later scan still needs its own whole-group barrier on the same TSO.
    pub fn check_point_pending(&self, a: &Access, key: &[u8]) -> R<()> {
        let active = self.active.read();
        let state = &active.state;
        let t = &state.transactions;
        if let Some(index) = t.private.get(key)
            && state.pending.get(index).is_none_or(|p| p.ts <= a.ts)
        {
            return Err(E::ServerBusy("read waiting for publication".into()));
        }
        if let Some(id) = t.locks.get(key)
            && !matches!(t.records.get(id),Some(Status::Prepared(_,w)) if w.min_commit>a.ts)
        {
            return Err(E::ServerBusy("read waiting for primary decision".into()));
        }
        Ok(())
    }
    fn insert_fields<'a>(&self, step: &'a Step, key: &B) -> R<(&'a Plan, &'a [WriteOp])> {
        use simpledb_common::codec;
        let Step::Start { plan, writes, .. } = step else {
            return Err(E::WriterFenced);
        };
        let [
            WriteOp::Put { key: row, .. },
            WriteOp::Put { key: receipt, .. },
        ] = writes.as_slice()
        else {
            return Err(E::WriterFenced);
        };
        let receipt_prefix = codec::encode_idem_key(plan.tenant, codec::TX_RECEIPT_KEY_PREFIX);
        let receipt_suffix_ok = receipt
            .strip_prefix(receipt_prefix.as_ref())
            .is_some_and(|s| {
                !s.is_empty()
                    && s.len() <= MAX_TX_RECEIPT_SUFFIX_LEN
                    && s.iter().all(|b| b.is_ascii_graphic())
            });
        if self.mode != Mode::Balanced
            || plan.protocol != Protocol::One
            || plan.primary != self.group.id
            || plan.participants.len() != 1
            || row != key
            || row.len() <= 15
            || row[14] != codec::DATA_TAG_ROW
            || !matches!(codec::extract_data_table_and_write_ts(row), Some((tenant, _, None)) if tenant == plan.tenant)
            || !receipt_suffix_ok
        {
            return Err(E::WriterFenced);
        }
        Ok((plan, writes))
    }

    /// Best effort only, outside the sequencer. Recheck all admission rules
    /// after ordering. A failed read here is never a business result.
    pub async fn prefetch_insert(&self, step: &Step, key: &B) -> Option<InsertProbe> {
        let (core, visible_lsn, visible_ts) = {
            let a = self.active.read();
            if !a.core.state.read().has_ssts() {
                return None;
            }
            (
                a.core.clone(),
                a.state.cursor.visible_lsn,
                a.state.cursor.visible_ts,
            )
        };
        let (plan, writes) = self.insert_fields(step, key).ok()?;
        let access = plan.access(self.group.id).ok()?;
        self.check_access(&access).ok()?;
        self.check_point_pending(&access, key).ok()?;
        let versions = insert_versions(&core, writes, visible_ts, plan.start)
            .await
            .ok()?;
        Some(InsertProbe {
            core,
            visible_lsn,
            visible_ts,
            start: plan.start,
            keys: [key.clone(), writes[1].key().clone()],
            versions,
        })
    }

    /// Leader admission only, with no replicated format change. The caller
    /// holds the same proposal sequencer through final prefix validation.
    pub async fn validate_insert(
        &self,
        step: &mut Step,
        key: &B,
        probe: Option<&InsertProbe>,
    ) -> R<()> {
        let (plan, writes) = self.insert_fields(step, key)?;
        let access = plan.access(self.group.id)?;
        if plan.participants[&self.group.id]
            != Participant::new(self.group.uuid, access.epoch, writes)?
        {
            return Err(E::WriterFenced);
        }
        self.validate_transaction_inner(step, Some((key, probe)), None)
            .await
    }

    #[cfg(test)]
    pub(super) async fn check_insert_absent(&self, step: &Step, key: &B) -> R<()> {
        self.validate_insert(&mut step.clone(), key, None).await
    }
    pub fn has_pending_read(&self, a: &Access) -> bool {
        self.active.read().state.transactions.has_pending_for(a)
    }
}

/// Pre-lock version probe for UPDATE/DELETE/2PC `Step::Start` transactions, eliminating
/// L1/L2/S3 validation I/O while holding the shard `slot.serial.write()` lock.
pub struct WriteProbe {
    core: Arc<LsmCore>,
    visible_lsn: u64,
    visible_ts: u64,
    start: u64,
    tx_id: Uuid,
    conflict: bool,
}

impl DataMachine {
    /// Prefetch key versions for `Step::Start` concurrently outside `slot.serial.write()`.
    pub async fn prefetch_write(&self, step: &Step) -> Option<WriteProbe> {
        let Step::Start { plan, writes, .. } = step else {
            return None;
        };
        if writes.is_empty() || writes.len() > MAX_PREFETCH_WRITE_KEYS {
            return None;
        }
        let (core, visible_lsn, visible_ts) = {
            let a = self.active.read();
            let cur = &a.state.cursor;
            if cur.visible_ts <= plan.start {
                return None;
            }
            (a.core.clone(), cur.visible_lsn, cur.visible_ts)
        };
        let conflict = if writes.len() == 1 {
            let baseline = plan.conflict_baseline(writes[0].key());
            visible_ts > baseline
                && core
                    .read_entry(writes[0].key(), visible_ts)
                    .await
                    .ok()?
                    .is_some_and(|(ts, _)| ts > baseline)
        } else if writes.len() <= PREFETCH_WRITE_CHUNK_SIZE {
            let to_check: Vec<(&WriteOp, u64)> = writes
                .iter()
                .filter_map(|w| {
                    let b = plan.conflict_baseline(w.key());
                    (visible_ts > b).then_some((w, b))
                })
                .collect();
            if to_check.is_empty() {
                false
            } else {
                let checks = to_check
                    .iter()
                    .map(|(w, _)| core.read_entry(w.key(), visible_ts));
                futures::future::try_join_all(checks)
                    .await
                    .ok()?
                    .into_iter()
                    .zip(to_check.iter())
                    .any(|(r, &(_, b))| r.is_some_and(|(ts, _)| ts > b))
            }
        } else {
            let mut hit = false;
            for chunk in writes.chunks(PREFETCH_WRITE_CHUNK_SIZE) {
                let to_check: Vec<(&WriteOp, u64)> = chunk
                    .iter()
                    .filter_map(|w| {
                        let b = plan.conflict_baseline(w.key());
                        (visible_ts > b).then_some((w, b))
                    })
                    .collect();
                if to_check.is_empty() {
                    continue;
                }
                let checks = to_check
                    .iter()
                    .map(|(w, _)| core.read_entry(w.key(), visible_ts));
                if futures::future::try_join_all(checks)
                    .await
                    .ok()?
                    .into_iter()
                    .zip(to_check.iter())
                    .any(|(r, &(_, b))| r.is_some_and(|(ts, _)| ts > b))
                {
                    hit = true;
                    break;
                }
            }
            hit
        };
        Some(WriteProbe {
            core,
            visible_lsn,
            visible_ts,
            start: plan.start,
            tx_id: plan.id,
            conflict,
        })
    }

    pub async fn validate_transaction_with_probe(
        &self,
        step: &mut Step,
        probe: Option<&WriteProbe>,
    ) -> R<()> {
        self.validate_transaction_inner(step, None, probe).await
    }

    /// Validate a multi-row conditional `INSERT` on this shard while holding the leader's
    /// proposal sequencer: confirms every key in `absent_keys` does not currently exist as a
    /// live value and has no version newer than `plan.start`, avoiding 2×N pre-read RPCs.
    pub async fn validate_batch_insert(&self, step: &mut Step, absent_keys: &[B]) -> R<()> {
        let Step::Start {
            plan,
            writes,
            expected_lsn,
            min_commit,
        } = step
        else {
            return Err(E::WriterFenced);
        };
        plan.verify(self.mode, self.identity, &self.group)?;
        let (core, cur) = {
            let a = self.active.read();
            let s = &a.state;
            if let Some(old) = s.transactions.records.get(&plan.id) {
                if old.plan() != plan {
                    return Err(reject("transaction ID reused"));
                }
                return Ok(());
            }
            s.gates.check(&s.cursor, &plan.access(self.group.id)?)?;
            if is_tenant_dropped(s, &a.core, plan.tenant) {
                return Err(E::TenantSuspended(format!(
                    "tenant {} has been dropped",
                    plan.tenant
                )));
            }
            s.transactions.check(writes, plan.tenant)?;
            (a.core.clone(), s.cursor.clone())
        };
        if cur.closing.is_some() || cur.round != plan.round {
            return Err(E::ServerBusy("stale recovery round".into()));
        }
        if cur.activated.is_none() {
            return Err(E::WriterFenced);
        }
        *expected_lsn = cur.lsn;
        *min_commit = plan.guard.next_commit(
            plan.max_conflict_baseline()
                .max(cur.timestamp)
                .max(core.lock_table.max_read_ts()),
        )?;
        let read_ts = cur.visible_ts;
        if read_ts <= plan.start {
            let refs: Vec<&[u8]> = absent_keys.iter().map(B::as_ref).collect();
            if core.any_live_key_exists(&refs, read_ts).await? {
                return Err(E::DuplicateKey("PRIMARY".into()));
            }
        } else {
            let checks = absent_keys.iter().map(|k| core.read_entry(k, read_ts));
            let results = futures::future::try_join_all(checks).await?;
            for (ts, ev) in results.into_iter().flatten() {
                if ts > plan.start {
                    return Err(reject("key changed after transaction snapshot"));
                }
                if matches!(ev, Ev::Put(_)) {
                    return Err(E::DuplicateKey("PRIMARY".into()));
                }
            }
            for w in writes.iter() {
                if !absent_keys.iter().any(|k| k == w.key())
                    && core
                        .read_entry(w.key(), cur.visible_ts)
                        .await?
                        .is_some_and(|(ts, _)| ts > plan.start)
                {
                    return Err(reject("key changed after transaction snapshot"));
                }
            }
        }
        Ok(())
    }

    /// Called while the local leader's proposal sequencer is held. Only the
    /// concrete precondition and timestamp are logged, never an SST read on apply.
    pub async fn validate_transaction(&self, step: &mut Step) -> R<()> {
        self.validate_transaction_inner(step, None, None).await
    }

    async fn validate_transaction_inner(
        &self,
        step: &mut Step,
        insert: Option<(&B, Option<&InsertProbe>)>,
        write_probe: Option<&WriteProbe>,
    ) -> R<()> {
        // Close and Seal hold this same sequencer. Once every group is
        // closed, the union of pending transactions must never grow. A
        // coordinator whose first RPC lost the race cannot manufacture a
        // new abort on an empty primary after another D has already sealed.
        match step {
            Step::Decide {
                plan,
                commit: None,
                prepared,
            } => {
                let a = self.active.read();
                let state = &a.state;
                let known = state.transactions.records.contains_key(&plan.id);
                if !known
                    && (state.cursor.round != plan.round
                        || state.cursor.closing.is_some() && prepared.is_empty())
                {
                    return Err(E::ServerBusy("stale recovery round".into()));
                }
                // An orphan can have a real secondary prewrite but no primary.
                // This evidence authorizes a veto only, never a commit. Keep
                // the durable rollback format proof-free for deterministic replay.
                if !prepared.is_empty() {
                    let (&id, receipt) = prepared.first_key_value().unwrap();
                    if prepared.len() != 1 {
                        return Err(reject("expected one orphan proof"));
                    }
                    let member = plan.participants.get(&id).ok_or(E::WriterFenced)?;
                    plan.check_prepare(member, receipt, plan.digest()?)?;
                    prepared.clear();
                }
            }
            Step::Resolve(v) => {
                let a = self.active.read();
                if v.plan.round != a.state.cursor.round
                    && !a.state.transactions.records.contains_key(&v.plan.id)
                {
                    return Err(E::ServerBusy("stale recovery round".into()));
                }
            }
            _ => {}
        }
        let Step::Start {
            plan,
            writes,
            expected_lsn,
            min_commit,
        } = step
        else {
            return Ok(());
        };
        plan.verify(self.mode, self.identity, &self.group)?;
        let (core, cur) = {
            let a = self.active.read();
            let s = &a.state;
            if let Some(old) = s.transactions.records.get(&plan.id) {
                if old.plan() != plan {
                    return Err(reject("transaction ID reused"));
                }
                return Ok(());
            }
            s.gates.check(&s.cursor, &plan.access(self.group.id)?)?;
            if is_tenant_dropped(s, &a.core, plan.tenant) {
                return Err(E::TenantSuspended(format!(
                    "tenant {} has been dropped",
                    plan.tenant
                )));
            }
            s.transactions.check(writes, plan.tenant)?;
            (a.core.clone(), s.cursor.clone())
        };
        if cur.closing.is_some() || cur.round != plan.round {
            return Err(E::ServerBusy("stale recovery round".into()));
        }
        if cur.activated.is_none() {
            return Err(E::WriterFenced);
        }
        *expected_lsn = cur.lsn;
        *min_commit = plan.guard.next_commit(
            plan.max_conflict_baseline()
                .max(cur.timestamp)
                .max(core.lock_table.max_read_ts()),
        )?;
        if let Some((row, probe)) = insert {
            // Both the access gate and transaction reservations were checked
            // above even on a hit. Neither can be inferred from visible_lsn.
            let versions = match probe {
                Some(p)
                    if Arc::ptr_eq(&p.core, &core)
                        && p.visible_lsn == cur.visible_lsn
                        && p.visible_ts == cur.visible_ts
                        && p.start == plan.start
                        && p.keys[0] == *row
                        && p.keys[1] == *writes[1].key() =>
                {
                    p.versions
                }
                _ => insert_versions(&core, writes, cur.visible_ts, plan.start).await?,
            };
            if versions.iter().flatten().any(|(ts, _)| *ts > plan.start) {
                return Err(reject("key changed after transaction snapshot"));
            }
            if matches!(versions[0], Some((_, true))) {
                return Err(E::DuplicateKey("PRIMARY".into()));
            }
        } else if cur.visible_ts > plan.start {
            if let Some(wp) = write_probe
                && Arc::ptr_eq(&wp.core, &core)
                && wp.visible_lsn == cur.visible_lsn
                && wp.visible_ts == cur.visible_ts
                && wp.start == plan.start
                && wp.tx_id == plan.id
            {
                if wp.conflict {
                    return Err(reject("key changed after transaction snapshot"));
                }
            } else if writes.len() <= 1 {
                for w in writes.iter() {
                    let baseline = plan.conflict_baseline(w.key());
                    if cur.visible_ts > baseline
                        && core
                            .read_entry(w.key(), cur.visible_ts)
                            .await?
                            .is_some_and(|(ts, _)| ts > baseline)
                    {
                        return Err(reject("key changed after transaction snapshot"));
                    }
                }
            } else {
                let to_check: Vec<(&WriteOp, u64)> = writes
                    .iter()
                    .filter_map(|w| {
                        let b = plan.conflict_baseline(w.key());
                        (cur.visible_ts > b).then_some((w, b))
                    })
                    .collect();
                if !to_check.is_empty() {
                    let checks = to_check
                        .iter()
                        .map(|(w, _)| core.read_entry(w.key(), cur.visible_ts));
                    let results = futures::future::try_join_all(checks).await?;
                    if results
                        .into_iter()
                        .zip(to_check.iter())
                        .any(|(r, &(_, b))| r.is_some_and(|(ts, _)| ts > b))
                    {
                        return Err(reject("key changed after transaction snapshot"));
                    }
                }
            }
        }
        Ok(())
    }
    fn local_receipt_with_digest(&self, p: &Plan, at: Position, digest: [u8; 32]) -> Applied {
        Applied {
            identity: self.identity,
            round: p.round,
            position: at,
            digest,
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn apply_version_with_digest(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        p: &Plan,
        writes: Vec<WriteOp>,
        ts: u64,
        digest: [u8; 32],
    ) -> R<u64> {
        let bytes = writes.iter().map(|w| w.approx_bytes() as u64).sum();
        let b = BatchCommand {
            tenant: p.tenant,
            request: p.id,
            expected_lsn: state.cursor.lsn,
            schema: p.schema,
            round: p.round,
            epoch: state.cursor.epoch,
            timestamp: ts,
            unix_ms: p.created_ms,
            writes,
        };
        Ok(self
            .apply_batch(state, core, at, b, digest, bytes)?
            .1
            .lsn)
    }
    pub(super) fn transaction(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        step: Step,
    ) -> R<Status> {
        let id = self.group.id;
        let status = match step {
            Step::Start {
                plan: p,
                writes,
                expected_lsn,
                min_commit,
            } => {
                p.verify(self.mode, self.identity, &self.group)?;
                let participant = &p.participants[&id];
                if &Participant::new(self.group.uuid, state.cursor.epoch, &writes)? != participant {
                    return Err(reject("write set does not match plan"));
                }
                if let Some(old) = state.transactions.records.get(&p.id) {
                    return if old.plan() == &p {
                        Ok(old.clone())
                    } else {
                        Err(reject("transaction ID reused"))
                    };
                }
                if is_tenant_dropped(state, core, p.tenant) {
                    return Err(E::TenantSuspended(format!(
                        "tenant {} has been dropped",
                        p.tenant
                    )));
                }
                let cur = &mut state.cursor;
                let access = p.access(id)?;
                state.gates.check(cur, &access)?;
                state.transactions.check(&writes, p.tenant)?;
                if cur.activated.is_none()
                    || cur.closing.is_some()
                    || p.round != cur.round
                    || expected_lsn != cur.lsn
                    || min_commit <= cur.timestamp.max(p.max_conflict_baseline())
                    || p.guard.next_commit(min_commit - 1)? != min_commit
                    || cur
                        .clock
                        .is_some_and(|g| g.revision == p.guard.revision && g != p.guard)
                {
                    return Err(E::WriterFenced);
                }
                if cur.clock.is_none_or(|g| g.revision < p.guard.revision) {
                    if cur.clock.is_some_and(|g| g.exclusive > p.guard.exclusive) {
                        return Err(E::WriterFenced);
                    }
                    cur.clock = Some(p.guard);
                }
                if p.protocol == Protocol::One {
                    let digest = p.digest()?;
                    let local = self.local_receipt_with_digest(&p, at, digest);
                    let lsn = self.apply_version_with_digest(
                        state, core, at, &p, writes, min_commit, digest,
                    )?;
                    let verdict = Verdict {
                        plan: p,
                        commit: Some(min_commit),
                        prepared: Default::default(),
                        applied: local.clone(),
                    };
                    Status::Final {
                        verdict,
                        local,
                        lsn,
                        complete: true,
                    }
                } else {
                    let w = Prepared {
                        id: p.id,
                        plan: p.digest()?,
                        min_commit,
                        applied: Applied {
                            identity: self.identity,
                            position: at,
                            digest: participant.digest,
                            round: p.round,
                        },
                    };
                    for op in &writes {
                        state.transactions.locks.insert(op.key().clone(), p.id);
                        state.cursor.prewrite_bytes = state
                            .cursor
                            .prewrite_bytes
                            .saturating_add(op.approx_bytes() as u64);
                    }
                    state.transactions.redo.insert(p.id, Intent { writes });
                    Status::Prepared(p, w)
                }
            }
            Step::Decide {
                plan: p,
                commit,
                prepared,
            } => {
                p.verify(self.mode, self.identity, &self.group)?;
                if id != p.primary {
                    return Err(E::WriterFenced);
                }
                if let Some(old) = state.transactions.records.get(&p.id) {
                    if old.plan() != &p {
                        return Err(reject("transaction ID reused"));
                    }
                    if let Some(v) = old.verdict() {
                        return if v.commit == commit {
                            Ok(old.clone())
                        } else {
                            Err(reject("primary already decided"))
                        };
                    }
                } else if p.round <= state.transactions.pruned_through_round {
                    return Err(reject("transaction round already pruned"));
                }
                if commit.is_some() && p.protocol == Protocol::One {
                    return Err(reject("one phase commit requires atomic writes"));
                }
                let digest = p.digest()?;
                let v = Verdict {
                    applied: self.local_receipt_with_digest(&p, at, digest),
                    plan: p,
                    commit,
                    prepared,
                };
                self.apply_verdict_with_digest(state, core, at, v, Some(digest))?
            }
            Step::Resolve(v) => {
                v.plan.verify(self.mode, self.identity, &self.group)?;
                if v.plan.primary == id {
                    return Err(E::WriterFenced);
                }
                if let Some(old) = state.transactions.records.get(&v.plan.id) {
                    if old.verdict() == Some(&v) {
                        return Ok(old.clone());
                    }
                } else if v.plan.round <= state.transactions.pruned_through_round {
                    return Err(reject("transaction round already pruned"));
                }
                self.apply_verdict_with_digest(state, core, at, v, None)?
            }
            Step::Complete { tx, proofs } => {
                let mut s = state
                    .transactions
                    .records
                    .get(&tx)
                    .ok_or(E::WriterFenced)?
                    .clone();
                let Status::Final {
                    verdict: v,
                    complete,
                    ..
                } = &mut s
                else {
                    return Err(E::WriterFenced);
                };
                if *complete {
                    return Ok(s);
                }
                if v.plan.primary != id
                    || proofs.len() + 1 != v.plan.participants.len()
                    || !v.plan.participants.iter().all(|(g, p)| {
                        *g == id
                            || proofs.get(g).is_some_and(|a| {
                                a.digest == v.applied.digest
                                    && a.identity == self.identity
                                    && a.round == v.plan.round
                                    && a.position.group == p.group
                                    && a.position.term > 0
                                    && a.position.index > 0
                            })
                    })
                {
                    return Err(reject("incomplete secondary acknowledgements"));
                }
                *complete = true;
                s
            }
        };
        let tx = status.plan().id;
        if matches!(status, Status::Final { complete: true, .. }) {
            state.transactions.incomplete.remove(&tx);
        } else {
            state.transactions.incomplete.insert(tx);
        }
        state.cursor.last_changed = at.index;
        state.cursor.last_business = at.index;
        state.strict.record(at, state.cursor.lsn, &status);
        state.transactions.note_record(tx, status.clone());
        Ok(status)
    }
    fn apply_verdict_with_digest(
        &self,
        state: &mut State,
        core: &LsmCore,
        at: Position,
        v: Verdict,
        precomputed_digest: Option<[u8; 32]>,
    ) -> R<Status> {
        let digest = match precomputed_digest {
            Some(d) => {
                v.verify_with_digest(d)?;
                d
            }
            None => v.verify_returning_digest()?,
        };
        let p = &v.plan;
        let group = self.group.id;
        if let Some(old) = state.transactions.records.get(&p.id) {
            if old.plan() != p {
                return Err(reject("different transaction plan"));
            }
            if let Some(prev) = old.verdict() {
                return if prev == &v {
                    Ok(old.clone())
                } else {
                    Err(reject("incompatible decision"))
                };
            }
        }
        let local = self.local_receipt_with_digest(p, at, digest);
        let lsn = if let Some(ts) = v.commit {
            let Some(Status::Prepared(_, w)) = state.transactions.records.get(&p.id) else {
                return Err(reject("prewrite absent"));
            };
            if v.prepared.get(&group) != Some(w)
                || ts <= state.cursor.gc
                || state.cursor.lsn == u64::MAX
            {
                return Err(reject("cannot redo this decision"));
            }
            let writes = state
                .transactions
                .redo
                .get(&p.id)
                .ok_or_else(|| cor("prewrite payload absent"))?
                .writes
                .clone();
            self.apply_version_with_digest(state, core, at, p, writes, ts, digest)?
        } else {
            state.cursor.lsn
        };
        if let Some(intent) = state.transactions.redo.remove(&p.id) {
            for op in intent.writes {
                state.cursor.prewrite_bytes = state
                    .cursor
                    .prewrite_bytes
                    .saturating_sub(op.approx_bytes() as u64);
                state.transactions.locks.remove(op.key());
            }
        }
        let complete = p.primary != group || p.participants.len() == 1;
        Ok(Status::Final {
            verdict: v,
            local,
            lsn,
            complete,
        })
    }
}

/// Validate the terminal records of *all* participants before discarding old
/// coordinator state. Only the prepare-only set listed in the sealed Strict
/// manifest may be absent from the business view of the successor.
pub fn audit_archive(
    groups: &BTreeMap<u64, Arc<DataMachine>>,
    open: Option<&strict::Open>,
) -> R<(u64, u64)> {
    let mut done = 0;
    let mut abandoned = BTreeSet::new();
    let mut unresolved = 0;
    for (&gid, machine) in groups {
        let active = machine.active.read();
        let txs = &active.state.transactions;
        if !txs.private.is_empty() || !active.state.pending.is_empty() {
            return Err(cor("protected versions have not been exposed"));
        }
        for (&id, status) in &txs.records {
            let p = status.plan();
            p.verify(machine.mode, machine.identity, &machine.group)?;
            if p.id != id {
                return Err(E::WriterFenced);
            }
            match status {
                Status::Prepared(_, receipt) => {
                    // BUG-C1: `Protocol::AsyncOneRtt` transactions commit once all participants
                    // are prepared without a separate coordinator verdict record; they MUST NEVER
                    // be archived as abandoned Strict prepares.
                    if p.protocol == Protocol::AsyncOneRtt {
                        return Err(cor("unsettled AsyncOneRtt prepare in archive"));
                    }
                    let redo = txs
                        .redo
                        .get(&id)
                        .ok_or_else(|| cor("missing archived prewrite"))?;
                    let participant = &p.participants[&gid];
                    if open
                        .and_then(|v| v.get(&(gid, id)))
                        .is_none_or(|w| w.primary != p.primary || w.receipt != *receipt)
                        || receipt.plan != p.digest()?
                        || receipt.id != id
                        || Participant::new(machine.group.uuid, participant.epoch, &redo.writes)?
                            != *participant
                        || redo
                            .writes
                            .iter()
                            .any(|w| txs.locks.get(w.key()) != Some(&id))
                    {
                        return Err(cor("unproven archived prewrite"));
                    }
                    for other in p.participants.keys().filter(|&&i| i != gid) {
                        if let Some(s) = groups
                            .get(other)
                            .ok_or(E::WriterFenced)?
                            .transaction_status(id)
                            && (s.plan() != p || s.verdict().is_some())
                        {
                            return Err(cor("conflicting archived decision"));
                        }
                    }
                    abandoned.insert(id);
                    unresolved += 1;
                }
                Status::Final {
                    verdict,
                    local,
                    complete,
                    ..
                } => {
                    verdict.verify()?;
                    if !*complete
                        || local.identity != machine.identity
                        || local.position.group != machine.group.uuid
                        || txs.redo.contains_key(&id)
                        || txs.incomplete.contains(&id)
                    {
                        return Err(cor("incomplete archived transaction"));
                    }
                    if gid == p.primary {
                        done += 1
                    }
                    // Check every secondary against its primary, and the primary against
                    // every planned secondary. Aborted participants also need a tombstone.
                    for other in p
                        .participants
                        .keys()
                        .filter(|&&i| i != gid && (gid == p.primary || i == p.primary))
                    {
                        let other_m = groups.get(other).ok_or(E::WriterFenced)?;
                        match other_m.transaction_status(id) {
                            Some(s) if s.verdict() == Some(verdict) => {}
                            None if p.round <= other_m.pruned_through_round() => {}
                            _ => return Err(cor("missing or conflicting archived participant")),
                        }
                    }
                }
            }
        }
    }
    if unresolved != open.map_or(0, |v| v.len()) {
        return Err(cor("unclassified Strict prepare"));
    }
    Ok((done, abandoned.len() as u64))
}
