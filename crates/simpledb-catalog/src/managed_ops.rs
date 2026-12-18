//! Managed control-plane decisions are made against one etcd revision. Never
//! let a lost controller lease, a replacement boot, or a changed term commit
//! work scheduled on an older snapshot.
use super::etcd_access::storage;
use super::{EtcdGlobalCatalog, dec_json, enc_json};
use etcd_client::{Compare, CompareOp::Equal, GetOptions, PutOptions, Txn, TxnOp, TxnOpResponse};
use serde::{Deserialize, Serialize};
use simpledb_common::cluster::{
    ManagedControllerLeader, ManagedHandoffLease, ManagedInitState, ManagedNodeRegistration,
    ManagedOpKind, ManagedOpsState, ManagedPlacementRecord, ManagedRoute, PersistedClusterSpec,
    RouterReport, derive_ls_url,
};
use simpledb_common::{DbError, DbResult, now_unix_ms};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Deserialize, Serialize)]
pub struct PublishedLeader {
    pub leader_id: String,
    pub advertise_url: String,
    pub term: u64,
    pub writer_epoch: u64,
    #[serde(skip)]
    lease: i64,
}

impl PublishedLeader {
    pub fn route(&self) -> ManagedRoute {
        ManagedRoute {
            url: self.advertise_url.clone(),
            term: self.term,
            writer_epoch: self.writer_epoch,
        }
    }
}

pub struct ManagedSnapshot {
    pub persisted: PersistedClusterSpec,
    pub spec_revision: i64,
    pub revision: i64,
    pub placements: HashMap<String, ManagedPlacementRecord>,
    pub nodes: HashMap<String, ManagedNodeRegistration>,
    pub leaders: HashMap<String, PublishedLeader>,
    pub routers: BTreeMap<String, RouterReport>,
    pub controller: Option<(ManagedControllerLeader, i64)>,
    pub handoffs: HashMap<String, ManagedHandoffLease>,
    pub ops: Vec<ManagedOpsState>,
    revisions: HashMap<String, i64>,
}

fn conflict(msg: &str) -> DbError {
    DbError::WriteConflict(msg.to_owned())
}

impl ManagedSnapshot {
    pub fn routes_match(&self, ls: &str, leader: &PublishedLeader) -> bool {
        !self.routers.is_empty()
            && self.routers.values().all(|r| {
                r.generation == self.persisted.generation
                    && r.tso_ready
                    && r.observed_at_ms.abs_diff(now_unix_ms())
                        < (self.persisted.spec.ha.lease_ttl_ms / 2).min(2_000)
                    && r.routes.get(ls) == Some(&leader.route())
            })
    }
    pub fn valid_registration(&self, id: &str) -> Option<&ManagedNodeRegistration> {
        let node = self.nodes.get(id)?;
        let spec = self.persisted.spec.node(id)?;
        (node.node_id == id
            && !node.maintenance
            && node.origin == spec.origin
            && node.spec_generation == self.persisted.generation)
            .then_some(node)
    }
}

impl EtcdGlobalCatalog {
    /// A keepalive only proves the lease exists. The registration may have
    /// been removed, replaced, or put into maintenance independently.
    pub async fn registered_spec(
        &self,
        reg: &ManagedNodeRegistration,
        lease: i64,
        binding: i64,
    ) -> DbResult<Option<PersistedClusterSpec>> {
        let key = self.k(&format!("ha/nodes/{}", reg.node_id));
        let guards = [
            Compare::lease(key.as_str(), Equal, lease),
            Compare::value(key.as_str(), Equal, enc_json(reg)?),
            Compare::mod_revision(self.k("ha/storage"), Equal, binding),
        ];
        let txn = Txn::new()
            .when(guards)
            .and_then([TxnOp::get(self.k("ha/spec"), None)]);
        let result = self.client.lease_member().client.txn(txn).await.map_err(storage)?;
        if !result.succeeded() {
            return Ok(None);
        }
        let ops = result.op_responses();
        let [TxnOpResponse::Get(spec)] = ops.as_slice() else {
            return Err(conflict("incomplete node verification"));
        };
        spec.kvs()
            .first()
            .map(|kv| dec_json(kv.value()))
            .transpose()
    }

    pub async fn managed_snapshot(&self) -> DbResult<ManagedSnapshot> {
        let prefix = self.k("ha/");
        let mut cli = self.client.active();
        let root = cli
            .get(prefix.as_str(), Some(GetOptions::new().with_prefix()))
            .await
            .map_err(storage)?;
        let revision = root
            .header()
            .ok_or_else(|| conflict("missing etcd revision"))?
            .revision();
        let mut revisions = HashMap::new();
        let mut spec = None;
        let mut placements = HashMap::new();
        let mut nodes = HashMap::new();
        let mut routers = BTreeMap::new();
        let mut controller = None;
        let mut handoffs = HashMap::new();
        let mut ops = vec![];
        for kv in root.kvs() {
            let suffix = std::str::from_utf8(&kv.key()[prefix.len()..])
                .map_err(|_| conflict("non-UTF8 managed key"))?;
            revisions.insert(suffix.to_owned(), kv.mod_revision());
            match suffix.split_once('/').unwrap_or((suffix, "")) {
                ("spec", "") => spec = Some(dec_json::<PersistedClusterSpec>(kv.value())?),
                ("controller", "") if kv.lease() != 0 => {
                    controller = Some((dec_json(kv.value())?, kv.lease()));
                }
                ("placement", ls) => {
                    placements.insert(
                        ls.to_owned(),
                        dec_json::<ManagedPlacementRecord>(kv.value())?,
                    );
                }
                ("nodes", id) if kv.lease() != 0 => {
                    nodes.insert(id.to_owned(), dec_json(kv.value())?);
                }
                ("routers", id) if kv.lease() != 0 => {
                    routers.insert(id.to_owned(), dec_json(kv.value())?);
                }
                ("handoff", ls) => {
                    handoffs.insert(ls.to_owned(), dec_json(kv.value())?);
                }
                ("ops", _) if kv.lease() != 0 => ops.push(dec_json(kv.value())?),
                _ => {}
            }
        }
        let persisted = spec.ok_or_else(|| conflict("managed cluster spec missing"))?;
        if !revisions.contains_key("storage") {
            return Err(conflict(
                "managed storage is unbound; offline adoption required",
            ));
        }
        let mut leaders = HashMap::new();
        // Pin all ranges to the revision returned by the linearizable first
        // read. Chunking keeps the number of operations below etcd's txn limit.
        for chunk in persisted.spec.streams.chunks(64) {
            let reads: Vec<_> = chunk
                .iter()
                .map(|s| {
                    let prefix = format!("{}/{}/ha/", self.namespace(), s.id);
                    TxnOp::get(
                        prefix,
                        Some(GetOptions::new().with_prefix().with_revision(revision)),
                    )
                })
                .collect();
            let r = cli.txn(Txn::new().and_then(reads)).await.map_err(storage)?;
            for (s, res) in chunk.iter().zip(r.op_responses()) {
                let TxnOpResponse::Get(data) = res else {
                    return Err(conflict("incomplete HA snapshot"));
                };
                let by_name =
                    |suffix: &[u8]| data.kvs().iter().find(|kv| kv.key().ends_with(suffix));
                let (Some(l), Some(c), Some(t)) = (
                    by_name(b"/leader"),
                    by_name(b"/leader_claim"),
                    by_name(b"/term"),
                ) else {
                    continue;
                };
                let mut leader: PublishedLeader = dec_json(l.value())?;
                let claim: PublishedLeader = dec_json(c.value())?;
                let Some(pl) = placements.get(&s.id) else {
                    continue;
                };
                if l.lease() != 0
                    && l.lease() == c.lease()
                    && claim.term == leader.term
                    && claim.leader_id == leader.leader_id
                    && leader.term.to_string().as_bytes() == t.value()
                    && pl.ls_id == s.id
                    && pl.permanent_members == s.members
                    && pl.init_state == ManagedInitState::Ready
                    && pl.is_eligible_member(&leader.leader_id)
                    && persisted
                        .spec
                        .node(&leader.leader_id)
                        .is_some_and(|n| derive_ls_url(&n.origin, &s.id) == leader.advertise_url)
                {
                    leader.lease = l.lease();
                    leaders.insert(s.id.clone(), leader);
                }
            }
        }
        Ok(ManagedSnapshot {
            persisted,
            spec_revision: revisions["spec"],
            revision,
            placements,
            nodes,
            leaders,
            routers,
            controller,
            handoffs,
            ops,
            revisions,
        })
    }

    pub async fn report_ha_routes(&self, report: &RouterReport, lease: i64) -> DbResult<()> {
        let snap = self.managed_snapshot().await?;
        if self.publish_observed_routes(&snap, report, lease).await? {
            Ok(())
        } else {
            Err(conflict("superseded Router observation"))
        }
    }

    /// Never overwrite a newer report, including one from a replacement
    /// Router process that has adopted the same logical ID.
    pub async fn publish_observed_routes(
        &self,
        snap: &ManagedSnapshot,
        report: &RouterReport,
        lease: i64,
    ) -> DbResult<bool> {
        let suffix = format!("routers/{}", report.router_id);
        let key = self.k(&format!("ha/{suffix}"));
        let ttl = (snap.persisted.spec.ha.lease_ttl_ms / 2).min(2_000);
        if report.generation != snap.persisted.generation
            || report.observed_at_ms.abs_diff(now_unix_ms()) >= ttl
            || snap.routers.get(&report.router_id).is_some_and(|r| r.observed_at_ms > report.observed_at_ms)
        {
            return Ok(false);
        }
        let previous = snap.revisions.get(&suffix).copied().unwrap_or(0);
        let mut guards = vec![
            Compare::mod_revision(self.k("ha/spec"), Equal, snap.spec_revision),
            Compare::mod_revision(key.as_str(), Equal, previous),
        ];
        if previous != 0 {
            guards.push(Compare::lease(key.as_str(), Equal, lease));
        }
        let put = TxnOp::put(key, enc_json(report)?, Some(PutOptions::new().with_lease(lease)));
        let txn = Txn::new().when(guards).and_then([put]);
        Ok(self.client.active().txn(txn).await.map_err(storage)?.succeeded())
    }

    fn action_guards(
        &self,
        snap: &ManagedSnapshot,
        ls: &str,
        controller: Option<i64>,
    ) -> DbResult<Vec<Compare>> {
        let leader = snap
            .leaders
            .get(ls)
            .ok_or_else(|| conflict("no eligible published leader"))?;
        let base = format!("{}/{ls}/ha", self.namespace());
        let mut guards = vec![
            Compare::lease(format!("{base}/leader_claim"), Equal, leader.lease),
            Compare::lease(format!("{base}/leader"), Equal, leader.lease),
            Compare::value(format!("{base}/term"), Equal, leader.term.to_string()),
        ];
        if let Some(id) = controller {
            if id == 0 {
                return Err(conflict("invalid controller lease"));
            }
            guards.push(Compare::lease(self.k("ha/controller"), Equal, id));
        }
        let keys = [
            "spec".to_owned(),
            "storage".to_owned(),
            format!("placement/{ls}"),
        ];
        for suffix in keys.into_iter().chain(
            snap.persisted
                .spec
                .nodes
                .iter()
                .map(|n| format!("nodes/{}", n.id)),
        ) {
            guards.push(Compare::mod_revision(
                self.k(&format!("ha/{suffix}")),
                Equal,
                *snap.revisions.get(&suffix).unwrap_or(&0),
            ));
        }
        Ok(guards)
    }

    pub async fn reconcile_placement(
        &self,
        snap: &ManagedSnapshot,
        controller: i64,
        next: &ManagedPlacementRecord,
    ) -> DbResult<bool> {
        let ls = &next.ls_id;
        let Some(prev) = snap.placements.get(ls) else {
            return Ok(false);
        };
        if next.permanent_members != prev.permanent_members
            || prev.init_state != next.init_state
            || next.preferred_primary != prev.preferred_primary
            || next.placement_version != prev.placement_version + 1
            || !snap
                .leaders
                .get(ls)
                .is_some_and(|l| next.is_eligible_member(&l.leader_id))
        {
            return Ok(false);
        }
        let mut guards = self.action_guards(snap, ls, Some(controller))?;
        guards.push(Compare::create_revision(self.k("ha/migration"), Equal, 0));
        let put = TxnOp::put(self.k(&format!("ha/placement/{ls}")), enc_json(next)?, None);
        Ok(self
            .client
            .active()
            .txn(Txn::new().when(guards).and_then([put]))
            .await
            .map_err(storage)?
            .succeeded())
    }

    /// Reserve the target only after the source has drained. The three keys
    /// expire together even if the initiating Router or DataNode is lost.
    pub async fn begin_handoff(
        &self,
        snap: &ManagedSnapshot,
        h: &ManagedHandoffLease,
        controller: Option<i64>,
        kind: ManagedOpKind,
    ) -> DbResult<i64> {
        let ls = &h.ls_id;
        if !snap
            .leaders
            .get(ls)
            .is_some_and(|l| l.leader_id == h.from_node_id && l.term == h.source_term)
            || !snap.placements.get(ls).is_some_and(|p| {
                p.placement_version == h.placement_version && p.is_eligible_member(&h.to_node_id)
            })
            || !snap
                .valid_registration(&h.to_node_id)
                .is_some_and(|n| n.boot_id == h.target_boot_id)
            || snap.valid_registration(&h.from_node_id).is_none()
            || h.from_node_id == h.to_node_id
        {
            return Err(conflict("handoff membership changed"));
        }
        let mut guards = self.action_guards(snap, ls, controller)?;
        let key = self.k(&format!("ha/handoff/{ls}"));
        guards.push(Compare::create_revision(key.as_str(), Equal, 0));
        guards.push(Compare::create_revision(self.k("ha/migration"), Equal, 0));
        let op = ManagedOpsState {
            ls_id: ls.clone(),
            kind,
            target_node_id: h.to_node_id.clone(),
            source_node_id: Some(h.from_node_id.clone()),
            started_at_unix_ms: h.created_at_unix_ms,
            note: format!(
                "{} term={} lsn={} wal_seq={}",
                h.operation_id, h.source_term, h.min_lsn, h.min_wal_seq
            ),
        };
        let lid = self.grant_node_lease(12).await?;
        let put = |k: String, v: Vec<u8>| TxnOp::put(k, v, Some(PutOptions::new().with_lease(lid)));
        let ops = [
            put(self.k("ha/migration"), h.operation_id.clone().into_bytes()),
            put(key, enc_json(h)?),
            put(self.k(&format!("ha/ops/{ls}")), enc_json(&op)?),
        ];
        if self
            .client
            .active()
            .txn(Txn::new().when(guards).and_then(ops))
            .await
            .map_err(storage)?
            .succeeded()
        {
            Ok(lid)
        } else {
            self.release_ha_lease(lid).await;
            Err(conflict(
                "handoff preconditions changed or another migration is active",
            ))
        }
    }

    /// A successor can finish a verified handoff. Do not remove an operation
    /// owned by a newer term, even when the first RPC timed out.
    pub async fn finish_handoff(
        &self,
        snap: &ManagedSnapshot,
        h: &ManagedHandoffLease,
    ) -> DbResult<bool> {
        let ls = &h.ls_id;
        let Some(l) = snap.leaders.get(ls) else {
            return Ok(false);
        };
        if snap.handoffs.get(ls) != Some(h)
            || l.leader_id != h.to_node_id
            || l.term <= h.source_term
            || !snap.routes_match(ls, l)
        {
            return Ok(false);
        }
        let mut pl = snap.placements[ls].clone();
        if pl.placement_version != h.placement_version {
            return Ok(false);
        }
        pl.last_migration_unix_ms = now_unix_ms();
        let mut guards = self.action_guards(snap, ls, None)?;
        let key = self.k(&format!("ha/handoff/{ls}"));
        guards.push(Compare::value(key.as_str(), Equal, enc_json(h)?));
        guards.push(Compare::value(
            self.k("ha/migration"),
            Equal,
            h.operation_id.as_bytes(),
        ));
        let ops = [
            TxnOp::put(self.k(&format!("ha/placement/{ls}")), enc_json(&pl)?, None),
            TxnOp::delete(key, None),
            TxnOp::delete(self.k("ha/migration"), None),
            TxnOp::delete(self.k(&format!("ha/ops/{ls}")), None),
        ];
        Ok(self
            .client
            .active()
            .txn(Txn::new().when(guards).and_then(ops))
            .await
            .map_err(storage)?
            .succeeded())
    }
}
