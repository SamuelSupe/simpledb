//! Access and GC decisions share one etcd revision domain with the catalog.
use super::{EtcdGlobalCatalog, GlobalCatalogCache, GlobalCatalogStore, GlobalGcSafePoint, GlobalTableMeta, dec_json, enc_json, parse_u64};
use crate::ddl::{DdlAction, DdlJob};
use crate::f1_ddl::{DEFAULT_NODE_HEARTBEAT_INTERVAL, DEFAULT_SCHEMA_LEASE_TTL, NodeLeaseState, SchemaLeaseTracker, SchemaState, TableDdlJob, TableRouteMeta, all_nodes_synced, compute_nodes_gc_bound};
use std::collections::HashSet;
use etcd_client::{Compare, CompareOp, EventType, GetOptions, GetResponse, PutOptions, SortOrder, SortTarget, Txn, TxnOp, TxnOpResponse, WatchOptions};
use serde::de::DeserializeOwned;
use simpledb_common::cluster::{
    ManagedClusterSpec, ManagedControllerLeader, ManagedHandoffLease, ManagedInitState,
    ManagedNodeRegistration, ManagedOpsState, ManagedPlacementRecord, PersistedClusterSpec,
};
use simpledb_common::{DbError, DbResult, now_unix_ms};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};
pub(super) fn storage(e: etcd_client::Error) -> DbError {
    match &e {
        etcd_client::Error::GRpcStatus(s) if matches!(s.code() as i32, 1 | 4 | 14) => DbError::ServerBusy("etcd temporarily unavailable".into()),
        etcd_client::Error::TransportError(_) | etcd_client::Error::IoError(_) => DbError::ServerBusy("etcd transport unavailable".into()),
        _ => DbError::Storage(e.to_string()),
    }
}
pub(super) async fn retry_access<T, F: Future<Output = Result<T, etcd_client::Error>>>(mut req: impl FnMut() -> F) -> DbResult<T> {
    for ms in [60, 400] {
        match req().await.map_err(storage) {
            Err(DbError::ServerBusy(_)) => tokio::time::sleep(Duration::from_millis(ms)).await, other => return other,
        }
    }
    req().await.map_err(storage)
}
fn reader_value(ts: u64) -> String { format!("~{ts:020}") }
fn gc_floor(resp: &GetResponse) -> DbResult<u64> {
    Ok(resp.kvs().first().map(|kv| dec_json::<GlobalGcSafePoint>(kv.value())).transpose()?.unwrap_or_default().safe_ts)
}
pub(crate) fn route_from_meta(m: &GlobalTableMeta, schema_version: u64) -> TableRouteMeta {
    TableRouteMeta {
        table_id: m.schema.table_id, tenant_slug: m.tenant_slug.clone(), db_name: m.db_name.clone(),
        table_name: m.schema.name.clone(), partition_epoch: m.partition_epoch, schema_version,
        partition: m.schema.partition.clone(), updated_at_ms: m.updated_at_ms,
    }
}
fn dec_seg(s: &str) -> String { s.replace("%2f", "/").replace("%1f", "\x1f").replace("%00", "\0").replace("%25", "%") }
macro_rules! ea_fns {
    ($s:ident; $($v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr;)*) => { $($v async fn $n(&$s $(, $a: $t)*) -> $r { $b })* };
}

impl EtcdGlobalCatalog {
    ea_fns! { self;
        async fn lease() -> DbResult<i64> => { let mut l = self.lease.lock().await; if let Some((id, when)) = *l && when.elapsed() < Duration::from_secs(30) { return Ok(id); } let (id, now) = retry_access(|| async { let now = Instant::now(); Ok((self.client.active().lease_grant(160, None).await?.id(), now)) }).await?; *l = Some((id, now)); Ok(id) };
        async fn access_txn(txn: Txn) -> DbResult<etcd_client::TxnResponse> => retry_access(|| async { self.client.active().txn(txn.clone()).await }).await;
        pub async fn leave(id: &str) -> DbResult<()> => { let ops = ["pin", "request/w", "request/r", "wait"].map(|k| TxnOp::delete(self.k(&format!("access/{k}/{id}")), None)); self.access_txn(Txn::new().and_then(ops)).await?; Ok(()) };
        pub async fn history_fence(version: u64, ts: u64) -> DbResult<u64> => { let key = self.k("history"); if ts == 0 { let (v, t) = self.get_raw(&key, false).await?.first().map(|b| dec_json::<(u64, u64)>(b)).transpose()?.unwrap_or_default(); return Ok(if v == version { t } else { 0 }); } self.cas_txn(&self.k("schema_version"), |old| { if old.map_or(0, parse_u64) != version { return Err(DbError::WriteConflict("catalog changed".into())); } Ok((vec![TxnOp::put(key.clone(), enc_json(&(version, ts))?, None)], ts)) }).await };
        pub async fn pending_ddl() -> DbResult<Option<DdlJob>> => self.get_raw(&self.k("ddl"), false).await?.first().map(|v| dec_json(v)).transpose();
        pub async fn copy_drained() -> DbResult<bool> => Ok(self.client.active().get(self.k("access/request/r/"), Some(GetOptions::new().with_prefix().with_count_only())).await.map_err(storage)?.count() == 0);
        pub async fn grant_node_lease(ttl_secs: i64) -> DbResult<i64> => retry_access(|| async { Ok(self.client.active().lease_grant(ttl_secs.max(5), None).await?.id()) }).await;
        pub async fn put_node_lease(state: &NodeLeaseState, lease_id: i64) -> DbResult<()> => { let _ = self.put_node_lease_with_rev(state, lease_id).await?; Ok(()) };
        pub async fn put_node_lease_with_rev(state: &NodeLeaseState, lease_id: i64) -> DbResult<i64> => { let (key, payload, opts) = (self.nk(&state.node_id), enc_json(state)?, PutOptions::new().with_lease(lease_id)); let r = retry_access(|| async { self.client.active().put(key.as_str(), payload.clone(), Some(opts.clone())).await }).await?; Ok(r.header().map_or(0, |h| h.revision())) };
        pub async fn renew_node_lease(lease_id: i64) -> DbResult<Option<u64>> => retry_access(|| async {
            let mut cli = self.client.lease_member().client;
            let (mut k, mut s) = match cli.lease_keep_alive(lease_id).await {
                Ok(pair) => pair,
                // The client consumes the first reply, conflating a missing
                // lease with a failed send. Only authoritative absence is loss.
                Err(e @ etcd_client::Error::LeaseKeepAliveError(_)) => {
                    let status = cli.lease_time_to_live(lease_id, None).await?;
                    if status.id() == lease_id && status.ttl() < 0 { return Ok(None); }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
            k.keep_alive().await?;
            match s.message().await? {
                Some(r) if r.id() == lease_id => Ok((r.ttl() > 0).then_some(r.ttl() as u64)),
                _ => Err(etcd_client::Error::LeaseKeepAliveError("unverified lease response".into())),
            }
        }).await;
        pub async fn keep_alive_node_lease(lease_id: i64) -> DbResult<()> => self.renew_node_lease(lease_id).await?
            .map(|_| ()).ok_or_else(|| DbError::Storage(format!("node lease {lease_id} expired or revoked")));
        pub async fn revoke_node_lease(lease_id: i64, node_id: &str) -> DbResult<()> => { let _ = self.client.active().delete(self.nk(node_id), None).await; let _ = self.client.active().lease_revoke(lease_id).await; Ok(()) };
        pub async fn list_node_leases() -> DbResult<Vec<NodeLeaseState>> => self.list_json("nodes/").await;
        pub async fn list_table_ddl_jobs() -> DbResult<Vec<TableDdlJob>> => self.list_json("ddl/jobs/").await;
        pub async fn list_all_routes() -> DbResult<Vec<TableRouteMeta>> => self.list_json("routes/").await;
        pub async fn complete_table_ddl_job(job: &TableDdlJob) -> DbResult<()> => {
            let jk = self.jk(&job.tenant_slug, &job.db_name, &job.table_name);
            let resp = retry_access(|| async { self.client.active().get(jk.as_str(), None).await }).await?;
            let Some(kv) = resp.kvs().first() else { return Ok(()); };
            let cur: TableDdlJob = dec_json(kv.value())?;
            if cur.job_id != job.job_id || cur.owner_node != job.owner_node { return Ok(()); }
            let txn = Txn::new()
                .when([Compare::mod_revision(jk.as_str(), CompareOp::Equal, kv.mod_revision())])
                .and_then([TxnOp::delete(jk.as_str(), None)]);
            let _ = self.access_txn(txn).await?;
            Ok(())
        };
        pub async fn upsert_table_route(route: &TableRouteMeta) -> DbResult<()> => { let (rk, payload) = (self.rk(route.table_id), enc_json(route)?); retry_access(|| async { self.client.active().put(rk.as_str(), payload.clone(), None).await }).await?; Ok(()) };
        pub async fn get_topology() -> DbResult<Option<Vec<u8>>> => Ok(self.get_raw(&self.k("topology/current"), false).await?.pop());
        pub async fn get_topology_with_rev() -> DbResult<Option<(Vec<u8>, i64)>> => { let key = self.k("topology/current"); let r = retry_access(|| async { self.client.active().get(key.as_str(), None).await }).await?; Ok(r.kvs().first().map(|kv| (kv.value().to_vec(), kv.mod_revision()))) };
        pub async fn put_topology(raw: Vec<u8>) -> DbResult<()> => { let key = self.k("topology/current"); retry_access(|| async { self.client.active().put(key.as_str(), raw.clone(), None).await }).await?; Ok(()) };
        pub async fn cas_put_topology(raw: Vec<u8>, expected_mod_rev: i64) -> DbResult<bool> => { let key = self.k("topology/current"); let cmp = if expected_mod_rev == 0 { Compare::create_revision(key.as_str(), CompareOp::Equal, 0) } else { Compare::mod_revision(key.as_str(), CompareOp::Equal, expected_mod_rev) }; Ok(self.access_txn(Txn::new().when([cmp]).and_then([TxnOp::put(key.as_str(), raw, None)])).await?.succeeded()) };
        pub async fn get_ha_spec_with_rev() -> DbResult<Option<(PersistedClusterSpec, i64)>> => {
            let key = self.k("ha/spec");
            let r = retry_access(|| async { self.client.active().get(key.as_str(), None).await }).await?;
            r.kvs().first().map(|kv| Ok((dec_json::<PersistedClusterSpec>(kv.value())?, kv.mod_revision()))).transpose()
        };
        pub async fn get_ha_placement(ls_id: &str) -> DbResult<Option<(ManagedPlacementRecord, i64)>> => {
            let key = self.k(&format!("ha/placement/{ls_id}"));
            let r = retry_access(|| async { self.client.active().get(key.as_str(), None).await }).await?;
            r.kvs().first().map(|kv| Ok((dec_json::<ManagedPlacementRecord>(kv.value())?, kv.mod_revision()))).transpose()
        };
        pub async fn list_ha_placements() -> DbResult<Vec<ManagedPlacementRecord>> => self.list_json("ha/placement/").await;
        pub async fn list_ha_nodes() -> DbResult<Vec<ManagedNodeRegistration>> => self.list_json("ha/nodes/").await;
        pub async fn register_ha_node(reg: &ManagedNodeRegistration, lease_id: i64, binding_rev: i64) -> DbResult<bool> => {
            let key = self.k(&format!("ha/nodes/{}", reg.node_id));
            let payload = enc_json(reg)?;
            let opts = PutOptions::new().with_lease(lease_id);
            let cur = retry_access(|| async { self.client.active().get(key.as_str(), None).await }).await?;
            let cmp = match cur.kvs().first() {
                None => Compare::create_revision(key.as_str(), CompareOp::Equal, 0),
                Some(kv) => {
                    let ex: ManagedNodeRegistration = dec_json(kv.value())?;
                    if ex.boot_id != reg.boot_id || ex.maintenance || ex.origin != reg.origin { return Ok(false); }
                    Compare::mod_revision(key.as_str(), CompareOp::Equal, kv.mod_revision())
                }
            };
            let binding = Compare::mod_revision(self.k("ha/storage"), CompareOp::Equal, binding_rev);
            Ok(self.access_txn(Txn::new().when([cmp, binding]).and_then([TxnOp::put(key.as_str(), payload, Some(opts))])).await?.succeeded())
        };
        pub async fn try_acquire_ha_controller(leader: &ManagedControllerLeader, lease_id: i64) -> DbResult<bool> => {
            let key = self.k("ha/controller");
            let opts = PutOptions::new().with_lease(lease_id);
            let txn = Txn::new()
                .when([Compare::create_revision(key.as_str(), CompareOp::Equal, 0)])
                .and_then([TxnOp::put(key.as_str(), enc_json(leader)?, Some(opts))]);
            Ok(self.access_txn(txn).await?.succeeded())
        };
        pub async fn get_ha_handoff(ls_id: &str) -> DbResult<Option<ManagedHandoffLease>> => {
            let key = self.k(&format!("ha/handoff/{ls_id}"));
            let r = retry_access(|| async { self.client.active().get(key.as_str(), None).await }).await?;
            r.kvs().first().map(|kv| dec_json(kv.value())).transpose()
        };
        pub async fn list_ha_handoffs() -> DbResult<Vec<ManagedHandoffLease>> => self.list_json("ha/handoff/").await;
        pub async fn list_ha_ops() -> DbResult<Vec<ManagedOpsState>> => self.list_json("ha/ops/").await;
        pub async fn gc_limit(candidate: u64) -> DbResult<u64> => self.gc_bound(candidate, false).await;
        pub async fn collect_until(candidate: u64) -> DbResult<u64> => self.gc_bound(candidate, true).await;
        pub async fn register(id: &str, ts: Option<u64>, exclusive: Option<bool>) -> DbResult<(u64, u64, bool)> => self.register_inner(id, ts, exclusive, None).await;
        pub(super) async fn published_tables(key: String, all: bool) -> DbResult<Vec<GlobalTableMeta>> => Ok(self.published_tables_with_version(key, all).await?.1);
    }
    async fn list_json<T: DeserializeOwned>(&self, prefix: &str) -> DbResult<Vec<T>> {
        Ok(self.get_raw(&self.k(prefix), true).await?.into_iter().filter_map(|b| dec_json(&b).ok()).collect())
    }
    pub async fn release_ha_lease(&self, id: i64) {
        // Only revoke this lease. A different boot may already own the registration key.
        let _ = self.client.active().lease_revoke(id).await;
    }
    /// Conditionally create (`expected_mod_rev == 0`) or update (`expected_mod_rev > 0`) `_global/ha/spec`
    /// and its per-LS `_global/ha/placement/{ls}` records in a single atomic etcd transaction.
    pub async fn apply_ha_spec(&self, raw_spec: &ManagedClusterSpec, expected_mod_rev: i64) -> DbResult<(PersistedClusterSpec, i64, bool)> {
        let spec = raw_spec.validate_and_normalize()?;
        let digest = spec.canonical_digest();
        if let Some((existing, rev)) = self.get_ha_spec_with_rev().await? {
            let binding_rev = self.check_managed_storage(&existing.spec).await?;
            if existing.digest == digest {
                let snap = self.managed_snapshot().await?;
                if snap.spec_revision != rev {
                    return Err(DbError::WriteConflict("concurrent cluster spec update".into()));
                }
                for s in &spec.streams {
                    if !snap.placements.get(&s.id).is_some_and(|p| p.ls_id == s.id
                        && p.permanent_members == s.members && p.preferred_primary == s.preferred_primary)
                    {
                        return Err(DbError::Corruption(format!("missing or inconsistent placement for {}", s.id)));
                    }
                }
                return Ok((existing, rev, false));
            }
            if expected_mod_rev == 0 || rev != expected_mod_rev {
                return Err(DbError::WriteConflict(format!(
                    "cluster spec conflict: expected mod_revision {expected_mod_rev}, actual {rev} (generation {})",
                    existing.generation
                )));
            }
            ManagedClusterSpec::validate_online_update(&existing.spec, &spec)?;
            let next = PersistedClusterSpec { spec: spec.clone(), generation: existing.generation + 1, digest, updated_at_unix_ms: now_unix_ms() };
            let sk = self.k("ha/spec");
            let mut cmps = vec![Compare::mod_revision(sk.as_str(), CompareOp::Equal, expected_mod_rev),
                Compare::mod_revision(self.k("ha/storage"), CompareOp::Equal, binding_rev),
                Compare::create_revision(self.k("ha/migration"), CompareOp::Equal, 0)];
            let mut ops = vec![TxnOp::put(sk.as_str(), enc_json(&next)?, None)];
            for s in &spec.streams {
                let (mut pl, prev) = self.get_ha_placement(&s.id).await?
                    .ok_or_else(|| DbError::Corruption(format!("missing placement for {}",s.id)))?;
                let pk = self.k(&format!("ha/placement/{}", s.id));
                cmps.push(Compare::mod_revision(pk.as_str(), CompareOp::Equal, prev));
                if pl.ls_id != s.id || pl.permanent_members != s.members {
                    return Err(DbError::Corruption(format!("inconsistent placement for {}", s.id)));
                }
                if pl.preferred_primary != s.preferred_primary {
                    pl.preferred_primary = s.preferred_primary.clone();
                    pl.placement_version = pl.placement_version.saturating_add(1);
                    ops.push(TxnOp::put(pk.as_str(), enc_json(&pl)?, None));
                }
            }
            let resp = self.access_txn(Txn::new().when(cmps).and_then(ops)).await?;
            if !resp.succeeded() {
                return Err(DbError::WriteConflict("concurrent cluster spec or placement update".into()));
            }
            let new_rev = resp.header().map_or(rev + 1, |h| h.revision());
            if let Ok(raw) = enc_json(&next) {
                self.record_dr(simpledb_common::dr::DrMetaOp::SpecUpdated { persisted_spec_json: raw }).await?;
            }
            return Ok((next, new_rev, true));
        }
        if expected_mod_rev != 0 {
            return Err(DbError::WriteConflict(format!("cluster spec does not exist yet (expected mod_revision {expected_mod_rev})")));
        }
        let persisted = PersistedClusterSpec { spec: spec.clone(), generation: 1, digest, updated_at_unix_ms: now_unix_ms() };
        let sk = self.k("ha/spec");
        let mut cmps = vec![Compare::create_revision(sk.as_str(), CompareOp::Equal, 0)];
        let mut ops = vec![TxnOp::put(sk.as_str(), enc_json(&persisted)?, None)];
        for s in &spec.streams {
            let pk = self.k(&format!("ha/placement/{}", s.id));
            let pl = ManagedPlacementRecord::from_stream(s, ManagedInitState::New);
            cmps.push(Compare::create_revision(pk.as_str(), CompareOp::Equal, 0));
            ops.push(TxnOp::put(pk.as_str(), enc_json(&pl)?, None));
        }
        self.prepare_storage(&persisted.spec, false, &mut cmps, &mut ops).await?;
        let resp = self.access_txn(Txn::new().when(cmps).and_then(ops)).await?;
        if !resp.succeeded() {
            return Err(DbError::WriteConflict("concurrent cluster bootstrap conflict on _global/ha/spec or placement".into()));
        }
        let new_rev = resp.header().map_or(1, |h| h.revision());
        Ok((persisted, new_rev, true))
    }
    pub async fn enter_copy(&self, id: &str) -> DbResult<Option<DdlJob>> {
        let key = self.k("copy_owner"); let Some(owner) = self.get_raw(&key, false).await?.into_iter().next() else { return Ok(None); };
        let owner = String::from_utf8(owner).map_err(|e| DbError::Corruption(e.to_string()))?; let mut attempt = 0u8; let res = loop {
            let txn = Txn::new()
                .when([Compare::value(key.clone(), CompareOp::Equal, owner.clone()), Compare::version(self.k(&format!("access/request/w/{owner}")), CompareOp::Greater, 0)])
                .and_then([TxnOp::get(self.k("ddl"), None), TxnOp::put(self.k(&format!("access/request/r/{id}")), reader_value(0), Some(PutOptions::new().with_lease(self.lease().await?)))]);
            match self.access_txn(txn).await {
                Ok(r) => break r,
                Err(e) if attempt == 0 && e.to_string().contains("lease not found") => { *self.lease.lock().await = None; attempt += 1; }
                Err(e) => return Err(e),
            }
        }; if !res.succeeded() { return Ok(None); }
        let ops = res.op_responses();
        let Some(TxnOpResponse::Get(job)) = ops.first() else { return Err(DbError::Corruption("missing copy lease result".into())); };
        dec_json(job.kvs().first().ok_or_else(|| DbError::Corruption("missing copy job".into()))?.value()).map(Some)
    }
    pub async fn replay_owner(&self, bucket: u16, preferred: &str) -> DbResult<String> {
        let key = self.k(&format!("replay_owner/{bucket}"));
        let r = self.access_txn(Txn::new().when([Compare::version(key.clone(), CompareOp::Equal, 0)]).and_then([TxnOp::put(key.clone(), preferred, None)]).or_else([TxnOp::get(key, None)])).await?;
        if r.succeeded() { return Ok(preferred.to_owned()); }
        if let Some(TxnOpResponse::Get(get)) = r.op_responses().first() && let Some(kv) = get.kvs().first() {
            return std::str::from_utf8(kv.value()).map(str::to_owned).map_err(|e| DbError::Corruption(e.to_string()));
        }
        Err(DbError::Corruption("missing replay bucket assignment".into()))
    }
    pub async fn wait_schema_synced(&self, target_version: u64, lease_ttl: Duration) -> DbResult<()> {
        let deadline = Instant::now() + lease_ttl + Duration::from_secs(1);
        loop {
            if all_nodes_synced(&self.list_node_leases().await?, target_version) { return Ok(()); }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() { return Err(DbError::LockWaitTimeout); }
            tokio::time::sleep(rem.min(Duration::from_millis(20))).await;
        }
    }
    pub async fn acquire_table_ddl_job(&self, job: &TableDdlJob) -> DbResult<()> {
        // Phase F2: Persist F1 table DDL jobs without a TTL lease so a prolonged outage (>120s)
        // never auto-deletes the crash-recovery record before `recover_stale_f1_jobs` reconciles it.
        let (key, payload) = (self.jk(&job.tenant_slug, &job.db_name, &job.table_name), enc_json(job)?);
        let txn = Txn::new()
            .when([
                Compare::create_revision(key.as_str(), CompareOp::Equal, 0),
                Compare::version(self.k("ddl"), CompareOp::Equal, 0),
                Compare::version(self.k("access/request/"), CompareOp::Equal, 0).with_prefix(),
                Compare::version(self.k("access/wait/"), CompareOp::Equal, 0).with_prefix(),
            ])
            .and_then([TxnOp::put(key.as_str(), payload, None)])
            .or_else([TxnOp::get(key.as_str(), None)]);
        let res = self.access_txn(txn).await?;
        if !res.succeeded() {
            let table_busy = matches!(res.op_responses().first(), Some(TxnOpResponse::Get(g)) if !g.kvs().is_empty());
            if table_busy {
                return Err(DbError::WriteConflict(format!(
                    "table DDL already in progress for {}.{}.{}",
                    job.tenant_slug, job.db_name, job.table_name
                )));
            }
            return Err(DbError::WriteConflict(format!(
                "blocked by exclusive DDL for {}.{}.{}",
                job.tenant_slug, job.db_name, job.table_name
            )));
        }
        Ok(())
    }
    pub async fn advance_table_ddl_state(&self, job: &mut TableDdlJob, next_state: SchemaState, updated_meta: Option<GlobalTableMeta>) -> DbResult<u64> {
        self.advance_table_ddl_state_with_history(job, next_state, updated_meta, None).await
    }
    pub async fn advance_table_ddl_state_with_history(
        &self,
        job: &mut TableDdlJob,
        next_state: SchemaState,
        updated_meta: Option<GlobalTableMeta>,
        history_ts: Option<u64>,
    ) -> DbResult<u64> {
        let (jk, vk) = (self.jk(&job.tenant_slug, &job.db_name, &job.table_name), self.k("schema_version"));
        for _ in 0..16 {
            let mut cli = self.client.active();
            let res = cli.txn(Txn::new().and_then([TxnOp::get(vk.as_str(), None), TxnOp::get(jk.as_str(), None)])).await.map_err(storage)?;
            let ops = res.op_responses();
            let [TxnOpResponse::Get(vr), TxnOpResponse::Get(jr)] = ops.as_slice() else {
                return Err(DbError::Corruption("missing F1 DDL read response".into()));
            };
            let (cur_v, vrev) = vr.kvs().first().map_or((0, 0), |kv| (parse_u64(kv.value()), kv.mod_revision()));
            let Some(jkv) = jr.kvs().first() else {
                return Err(DbError::WriteConflict("F1 table DDL job missing".into()));
            };
            let mut candidate: TableDdlJob = dec_json(jkv.value())?;
            if candidate.job_id != job.job_id || candidate.owner_node != job.owner_node {
                return Err(DbError::WriteConflict("F1 table DDL job preempted".into()));
            }
            let next_v = cur_v.saturating_add(1).max(job.schema_version + 1);
            candidate.advance_state(next_state, next_v)?;
            // Preserve the job's etcd lease (never detach it into a permanent key!).
            let keep_lease = if jkv.lease() != 0 { Some(PutOptions::new().with_lease(jkv.lease())) } else { None };
            let mut ops = vec![
                TxnOp::put(vk.as_str(), next_v.to_string(), None),
                TxnOp::put(jk.as_str(), enc_json(&candidate)?, keep_lease),
            ];
            let mut published = updated_meta.clone();
            if let Some(meta) = &mut published {
                (meta.schema_version, meta.state, meta.updated_at_ms) = (next_v, next_state, now_unix_ms());
                let tk = self.tk(&meta.tenant_slug, &meta.db_name, &meta.schema.name);
                if next_state == SchemaState::Absent {
                    ops.extend([TxnOp::delete(tk, None), TxnOp::delete(self.rk(meta.schema.table_id), None)]);
                } else {
                    let route = route_from_meta(meta, next_v);
                    ops.extend([TxnOp::put(tk, enc_json(meta)?, None), TxnOp::put(self.rk(route.table_id), enc_json(&route)?, None)]);
                }
            }
            if let Some(ts) = history_ts {
                ops.push(TxnOp::put(self.k("history"), enc_json(&(next_v, ts))?, None));
            }
            let vcmp = if vrev == 0 {
                Compare::create_revision(vk.as_str(), CompareOp::Equal, 0)
            } else {
                Compare::mod_revision(vk.as_str(), CompareOp::Equal, vrev)
            };
            let checks = [
                Compare::mod_revision(jk.as_str(), CompareOp::Equal, jkv.mod_revision()),
                vcmp,
                Compare::version(self.k("ddl"), CompareOp::Equal, 0),
                // A queued exclusive writer waits for this job to finish. Only
                // acquisition checks the wait queue, or both sides block.
                Compare::version(self.k("access/request/w/"), CompareOp::Equal, 0).with_prefix(),
            ];
            if cli.txn(Txn::new().when(checks).and_then(ops)).await.map_err(storage)?.succeeded() {
                *job = candidate;
                // Intermediate F1 states require a live DDL owner and cannot be restored alone.
                if let Some(meta) = published {
                    match next_state {
                        SchemaState::Public => self.record_dr_table(&meta).await?,
                        SchemaState::Absent => self.record_dr_drop(&meta.tenant_slug, &meta.db_name, &meta.schema.name, next_v).await?,
                        _ => {}
                    }
                }
                return Ok(next_v);
            }
        }
        Err(DbError::ServerBusy("etcd CAS contention on F1 table DDL".into()))
    }
    pub async fn restore_table_state_public(&self, job: &TableDdlJob, meta: &GlobalTableMeta) -> DbResult<()> {
        let (jk, vk, tk) = (
            self.jk(&job.tenant_slug, &job.db_name, &job.table_name),
            self.k("schema_version"),
            self.tk(&meta.tenant_slug, &meta.db_name, &meta.schema.name),
        );
        for _ in 0..8 {
            let mut cli = self.client.active();
            let res = cli
                .txn(Txn::new().and_then([
                    TxnOp::get(vk.as_str(), None),
                    TxnOp::get(jk.as_str(), None),
                    TxnOp::get(tk.as_str(), None),
                ]))
                .await
                .map_err(storage)?;
            let resps = res.op_responses();
            let [TxnOpResponse::Get(vr), TxnOpResponse::Get(jr), TxnOpResponse::Get(tr)] = resps.as_slice() else {
                return Ok(());
            };
            let Some(jkv) = jr.kvs().first() else { return Ok(()); };
            let cur_job: TableDdlJob = dec_json(jkv.value())?;
            if cur_job.job_id != job.job_id || cur_job.owner_node != job.owner_node { return Ok(()); }
            let Some(tkv) = tr.kvs().first() else { return Ok(()); };
            let mut cur_meta: GlobalTableMeta = dec_json(tkv.value())?;
            if cur_meta.schema.table_id != meta.schema.table_id || cur_meta.state == SchemaState::Public {
                return Ok(());
            }
            let (cur_v, vrev) = vr.kvs().first().map_or((0, 0), |kv| (parse_u64(kv.value()), kv.mod_revision()));
            let next_v = cur_v.saturating_add(1).max(cur_meta.schema_version + 1);
            (cur_meta.schema_version, cur_meta.state, cur_meta.updated_at_ms) = (next_v, SchemaState::Public, now_unix_ms());
            let route = route_from_meta(&cur_meta, next_v);
            let vcmp = if vrev == 0 {
                Compare::create_revision(vk.as_str(), CompareOp::Equal, 0)
            } else {
                Compare::mod_revision(vk.as_str(), CompareOp::Equal, vrev)
            };
            let txn = Txn::new()
                .when([
                    Compare::mod_revision(jk.as_str(), CompareOp::Equal, jkv.mod_revision()),
                    Compare::mod_revision(tk.as_str(), CompareOp::Equal, tkv.mod_revision()),
                    vcmp,
                ])
                .and_then([
                    TxnOp::put(vk.as_str(), next_v.to_string(), None),
                    TxnOp::put(tk.as_str(), enc_json(&cur_meta)?, None),
                    TxnOp::put(self.rk(route.table_id), enc_json(&route)?, None),
                ]);
            if cli.txn(txn).await.map_err(storage)?.succeeded() {
                self.record_dr_table(&cur_meta).await?;
                return Ok(());
            }
        }
        Err(DbError::ServerBusy("etcd CAS contention restoring table state to Public".into()))
    }
    pub fn spawn_watch_topology(self: &Arc<Self>, mut stop_rx: tokio::sync::watch::Receiver<bool>, on_update: Arc<dyn Fn(Vec<u8>) + Send + Sync>) -> tokio::task::JoinHandle<()> {
        let store = self.clone(); tokio::spawn(async move {
            let key = store.k("topology/current"); while !*stop_rx.borrow() {
                let run = async {
                    let mut cli = store.client.active(); let r = cli.get(key.as_str(), None).await.map_err(storage)?;
                    if let Some(kv) = r.kvs().first() { on_update(kv.value().to_vec()); }
                    let start = r.header().ok_or_else(|| DbError::Storage("missing topology revision".into()))?.revision() + 1;
                    let mut stream = cli.watch(key.as_str(), Some(WatchOptions::new().with_start_revision(start))).await.map_err(storage)?;
                    while let Some(resp) = stream.message().await.map_err(storage)? {
                        if resp.canceled() || resp.compact_revision() > 0 { return Ok::<_, DbError>(()); }
                        for ev in resp.events() { if ev.event_type() == EventType::Put && let Some(kv) = ev.kv() { on_update(kv.value().to_vec()); } }
                    }
                    Ok::<_, DbError>(())
                }; tokio::select! { biased; _ = wait_stop_rx(&mut stop_rx) => break, _ = run => {} }
                if *stop_rx.borrow() { break; }
                tokio::select! { biased; _ = wait_stop_rx(&mut stop_rx) => break, _ = tokio::time::sleep(Duration::from_millis(250)) => {} }
            }
        })
    }
    async fn get_prefix_paginated_at(&self, prefix: &str, rev: i64) -> DbResult<Vec<Vec<u8>>> {
        const PAGE: i64 = 512;
        let Some(range_end) = simpledb_common::codec::prefix_end(prefix.as_bytes()) else {
            return Ok(Vec::new());
        };
        let mut cursor = prefix.as_bytes().to_vec();
        let mut out = Vec::new();
        loop {
            let opts = GetOptions::new()
                .with_range(range_end.to_vec())
                .with_limit(PAGE)
                .with_revision(rev);
            let resp = retry_access(|| async { self.client.active().get(cursor.clone(), Some(opts.clone())).await }).await?;
            let kvs = resp.kvs();
            for kv in kvs { out.push(kv.value().to_vec()); }
            if !resp.more() || kvs.is_empty() { break; }
            let mut next = kvs.last().unwrap().key().to_vec();
            next.push(0);
            if next.as_slice() >= range_end.as_ref() { break; }
            cursor = next;
        }
        Ok(out)
    }
    #[allow(clippy::type_complexity)]
    async fn snapshot_full_with_revision(&self) -> DbResult<(u64, Vec<GlobalTableMeta>, Vec<TableRouteMeta>, Vec<TableDdlJob>, bool, bool, HashSet<String>, i64)> {
        let pfx = GetOptions::new().with_prefix(); let keys_pfx = GetOptions::new().with_prefix().with_keys_only();
        // Read consistent control metadata + revision first, then paginate `tables/` & `routes/`
        // at that exact `rev` so large catalogs (10k+ tables) never exceed etcd's 4 MiB frame cap.
        let res = self.access_txn(Txn::new().and_then([
            TxnOp::get(self.k("schema_version"), None),
            TxnOp::get(self.k("ddl/jobs/"), Some(pfx)),
            TxnOp::get(self.k("ddl"), None), TxnOp::get(self.k("copy_owner"), None),
            TxnOp::get(self.k("access/request/w/"), Some(keys_pfx.clone())),
            TxnOp::get(self.k("access/wait/"), Some(keys_pfx)),
        ])).await?; let rev = res.header().ok_or_else(|| DbError::Storage("missing etcd snapshot revision".into()))?.revision();
        let ops = res.op_responses();
        let [TxnOpResponse::Get(ver), TxnOpResponse::Get(jobs_r), TxnOpResponse::Get(ddl_r), TxnOpResponse::Get(copy_r), TxnOpResponse::Get(excl_w), TxnOpResponse::Get(excl_wait)] = ops.as_slice() else {
            return Err(DbError::Corruption("missing snapshot response".into()));
        }; let version = ver.kvs().first().map_or(0, |v| parse_u64(v.value()));
        let table_raws = self.get_prefix_paginated_at(&self.k("tables/"), rev).await?;
        let route_raws = self.get_prefix_paginated_at(&self.k("routes/"), rev).await?;
        let mut found = Vec::with_capacity(table_raws.len());
        for raw in &table_raws { let m: GlobalTableMeta = dec_json(raw)?; if m.schema_version <= version { found.push(m); } }
        let route_list = route_raws.iter().filter_map(|raw| dec_json::<TableRouteMeta>(raw).ok()).filter(|r| r.schema_version <= version).collect();
        let jobs = jobs_r.kvs().iter().filter_map(|kv| dec_json::<TableDdlJob>(kv.value()).ok()).collect();
        let mut excl_keys: HashSet<String> = HashSet::new();
        for kv in excl_w.kvs().iter().chain(excl_wait.kvs().iter()) {
            if let Ok(k) = std::str::from_utf8(kv.key()) { excl_keys.insert(k.to_owned()); }
        }
        Ok((version, found, route_list, jobs, !ddl_r.kvs().is_empty(), !copy_r.kvs().is_empty(), excl_keys, rev))
    }
    pub async fn snapshot_with_revision(&self) -> DbResult<(u64, Vec<GlobalTableMeta>, Vec<TableRouteMeta>, i64)> {
        let (v, t, r, _, _, _, _, rev) = self.snapshot_full_with_revision().await?; Ok((v, t, r, rev))
    }
    pub fn spawn_node_lease_heartbeat(self: &Arc<Self>, cache: &Arc<GlobalCatalogCache>, tracker: Arc<SchemaLeaseTracker>, mut stop_rx: tokio::sync::watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        let (store, cache, ttl_secs) = (self.clone(), Arc::downgrade(cache), (tracker.lease_ttl().as_secs() as i64).max(5)); tokio::spawn(async move {
            let (mut lease_id, mut last_sent) = (None::<i64>, None::<(u64, u64, i64)>);
            let mut last_acked_rev: i64 = 0;
            // Extra schema and barrier work must not postpone the next GC watermark publication.
            let mut timer = tokio::time::interval_at(
                tokio::time::Instant::now() + DEFAULT_NODE_HEARTBEAT_INTERVAL, DEFAULT_NODE_HEARTBEAT_INTERVAL);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            while cache.strong_count() > 0 && !*stop_rx.borrow() {
                let notified = tracker.notified_barrier(); tokio::pin!(notified); notified.as_mut().enable();
                tracker.metrics.heartbeat_ticks.fetch_add(1, Relaxed);
                let tick = async {
                    let lid = match lease_id {
                        Some(id) if store.keep_alive_node_lease(id).await.is_ok() => id,
                        _ => { lease_id = None; last_sent = None; tracker.set_node_lease_registered(false); store.grant_node_lease(ttl_secs).await? }
                    }; lease_id = Some(lid); let cur_ver = cache.upgrade().map_or_else(|| tracker.loaded_version(), |c| c.cached_version());
                    let cur_min_tx = tracker.min_active_tx_ts();
                    if let Some(ack_rev) = tracker.ackable_barrier_rev() { last_acked_rev = last_acked_rev.max(ack_rev); }
                    let mut reg_rev = 0i64;
                    if last_sent != Some((cur_ver, cur_min_tx, last_acked_rev)) {
                        reg_rev = store.put_node_lease_with_rev(&NodeLeaseState {
                            node_id: tracker.node_id().to_owned(), loaded_schema_version: cur_ver,
                            min_active_tx_ts: cur_min_tx, updated_at_ms: now_unix_ms(), acked_barrier_rev: last_acked_rev,
                        }, lid).await?;
                        tracker.record_published_ack(last_acked_rev);
                        tracker.metrics.node_puts.fetch_add(1, Relaxed);
                        last_sent = Some((cur_ver, cur_min_tx, last_acked_rev));
                    }
                    tracker.set_node_lease_registered_at(true, reg_rev);
                    let live_ver = store.get_raw(&store.k("schema_version"), false).await?.pop().map_or(0, |b| parse_u64(&b));
                    if live_ver <= cur_ver { tracker.record_sync(cur_ver); }
                    else if let Some(c) = cache.upgrade() { tracker.record_sync(c.refresh().await?); }
                    Ok::<_, DbError>(())
                }; let ok = tokio::select! { biased; _ = wait_stop_rx(&mut stop_rx) => break, r = tick => r.is_ok() };
                if !ok {
                    tracker.metrics.heartbeat_errors.fetch_add(1, Relaxed);
                    lease_id = None; last_sent = None; tracker.set_node_lease_registered(false);
                }
                let pending_ack = tracker.exclusive_barrier_rev() > last_acked_rev && tracker.ackable_barrier_rev().is_some();
                if ok && pending_ack { continue; }
                tokio::select! {
                    biased;
                    _ = wait_stop_rx(&mut stop_rx) => break,
                    _ = timer.tick() => {},
                    _ = &mut notified => { tracker.metrics.heartbeat_notifications.fetch_add(1, Relaxed); },
                    _ = tokio::time::sleep(Duration::from_millis(500)), if !ok => {},
                }
            }
            tracker.set_node_lease_registered(false);
            if let Some(lid) = lease_id { let _ = store.revoke_node_lease(lid, tracker.node_id()).await; }
        })
    }
    /// Wait until every live Router registered in `nodes/` has observed the exclusive request at
    /// `barrier_rev` and drained all in-flight `lease_fast` operations (or its etcd lease expires).
    async fn wait_exclusive_barrier(&self, barrier_rev: i64, timeout: Duration) -> DbResult<()> {
        if barrier_rev <= 0 { return Ok(()); }
        let deadline = Instant::now() + timeout;
        loop {
            let nodes = self.list_node_leases().await?;
            if nodes.iter().all(|n| n.acked_barrier_rev >= barrier_rev) { return Ok(()); }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() { return Err(DbError::LockWaitTimeout); }
            tokio::time::sleep(rem.min(Duration::from_millis(5))).await;
        }
    }
    async fn register_inner(&self, id: &str, ts: Option<u64>, exclusive: Option<bool>, domain: Option<&str>) -> DbResult<(u64, u64, bool)> {
        let root = self.k("access/"); let kind = match exclusive { None => "pin", Some(true) => "request/w", Some(false) => "request/r" };
        let mut checks = match exclusive {
            None => vec![],
            Some(true) => vec![
                Compare::version(format!("{root}request/"), CompareOp::Equal, 0).with_prefix(),
                Compare::version(self.k("ddl/jobs/"), CompareOp::Equal, 0).with_prefix(),
            ],
            Some(false) => vec![Compare::version(format!("{root}request/w/"), CompareOp::Equal, 0).with_prefix(), Compare::version(format!("{root}wait/"), CompareOp::Equal, 0).with_prefix()],
        }; if let Some(domain) = domain { checks.push(Compare::value(self.k("identity"), CompareOp::Equal, domain.as_bytes())); }
        let mut attempt = 0u8; let result = loop {
            let mut ops = vec![
                TxnOp::get(self.k("schema_version"), None), TxnOp::get(self.k("gc/safepoint"), None),
                TxnOp::get(self.k("ddl"), Some(GetOptions::new().with_count_only())),
                TxnOp::put(format!("{root}{kind}/{id}"), reader_value(ts.unwrap_or(0)), Some(PutOptions::new().with_lease(self.lease().await?))),
            ]; if exclusive == Some(true) { ops.push(TxnOp::delete(format!("{root}wait/{id}"), None)); }
            let txn = Txn::new().when(checks.clone()).and_then(ops); let res: Result<_, (bool, DbError)> = if exclusive == Some(true) {
                self.client.active().txn(txn).await.map_err(|e| (matches!(&e, etcd_client::Error::GRpcStatus(s) if s.code() as i32 == 5), storage(e)))
            } else { self.access_txn(txn).await.map_err(|e| (e.to_string().contains("lease not found"), e)) }; match res {
                Ok(r) => break r, Err((true, _)) if attempt == 0 => { *self.lease.lock().await = None; attempt += 1; }
                Err((_, e)) => { if exclusive == Some(true) { let _ = self.leave(id).await; } return Err(e); }
            }
        }; if !result.succeeded() {
            if exclusive == Some(true) && let Ok(l) = self.client.active().lease_grant(5, None).await {
                let wtxn = Txn::new().when([Compare::version(format!("{root}request/w/"), CompareOp::Equal, 0).with_prefix(), Compare::version(format!("{root}wait/"), CompareOp::Equal, 0).with_prefix()])
                    .and_then([TxnOp::put(format!("{root}wait/{id}"), reader_value(u64::MAX), Some(PutOptions::new().with_lease(l.id())))]);
                let _ = self.client.active().txn(wtxn).await;
            }
            return Err(DbError::WriteConflict("distributed DDL in progress".into()));
        }
        let barrier_rev = result.header().map_or(0, |h| h.revision());
        let ops = result.op_responses(); let [TxnOpResponse::Get(ver), TxnOpResponse::Get(gc), TxnOpResponse::Get(job), _, ..] = ops.as_slice() else {
            return Err(DbError::Corruption("missing lease result".into()));
        }; let floor = gc_floor(gc)?; if (exclusive.is_none() && ts.is_none()) || ts.is_some_and(|t| t <= floor) {
            self.leave(id).await?; return Err(DbError::TransactionAborted("snapshot already collected".into()));
        }
        if exclusive == Some(true)
            && let Err(e) = self.wait_exclusive_barrier(barrier_rev, DEFAULT_SCHEMA_LEASE_TTL + Duration::from_secs(2)).await
        {
            let _ = self.leave(id).await;
            return Err(e);
        }
        Ok((floor, ver.kvs().first().map_or(0, |v| parse_u64(v.value())), job.count() > 0))
    }
    async fn gc_bound(&self, candidate: u64, publish: bool) -> DbResult<u64> {
        if candidate == 0 { return self.get_gc_safepoint().await.map(|v| v.safe_ts); }
        let (root, nodes_pfx, gc) = (self.k("access/"), self.k("nodes/"), self.k("gc/safepoint")); let mut cli = self.client.active(); for _ in 0..8 {
            let opts = GetOptions::new().with_prefix().with_sort(SortTarget::Value, SortOrder::Ascend).with_limit(1);
            let view = cli.txn(Txn::new().and_then([TxnOp::get(root.clone(), Some(opts)), TxnOp::get(nodes_pfx.clone(), Some(GetOptions::new().with_prefix())), TxnOp::get(gc.clone(), None)])).await.map_err(storage)?;
            let rev = view.header().ok_or_else(|| DbError::Storage("missing etcd revision".into()))?.revision(); let ops = view.op_responses();
            let [TxnOpResponse::Get(active), TxnOpResponse::Get(nodes_resp), TxnOpResponse::Get(old)] = ops.as_slice() else {
                return Err(DbError::Corruption("missing GC response".into()));
            }; let prev = gc_floor(old)?;
            let mut next = active.kvs().iter().fold(candidate, |v, k| v.min(parse_u64(k.value().strip_prefix(b"~").unwrap_or(k.value())).saturating_sub(1)));
            let node_states: Vec<NodeLeaseState> = nodes_resp.kvs().iter().filter_map(|kv| dec_json::<NodeLeaseState>(kv.value()).ok()).collect();
            next = compute_nodes_gc_bound(next, &node_states); if !publish || next <= prev { return Ok(next.max(prev)); }
            let sp = GlobalGcSafePoint { safe_ts: next, updated_at_ms: now_unix_ms() };
            let legacy = active.kvs().is_empty() || active.kvs().iter().any(|kv| !kv.value().starts_with(b"~"));
            let readers = if legacy { Compare::mod_revision(root.clone(), CompareOp::Less, rev + 1) } else { Compare::value(root.clone(), CompareOp::Greater, reader_value(next)) };
            // Note: Do NOT CAS on `nodes/` prefix mod_revision — heartbeats from N Routers mutate
            // `nodes/` continuously and would livelock GC. Active lease_fast operations are already
            // protected by the >=10s GC grace floor (>3x heartbeat) and the `nodes/` snapshot above.
            let cas = Txn::new().when([readers.with_prefix(), Compare::mod_revision(gc.clone(), CompareOp::Less, rev + 1)])
                .and_then([TxnOp::put(gc.clone(), enc_json(&sp)?, None)]);
            if cli.txn(cas).await.map_err(storage)?.succeeded() { return Ok(next); }
        }
        Err(DbError::ServerBusy("concurrent GC registration".into()))
    }
    pub(super) async fn published_tables_with_version(&self, key: String, all: bool) -> DbResult<(u64, Vec<GlobalTableMeta>)> {
        let ops = self.access_txn(Txn::new().and_then([TxnOp::get(self.k("schema_version"), None), TxnOp::get(key, all.then(|| GetOptions::new().with_prefix()))])).await?.op_responses();
        let [TxnOpResponse::Get(ver), TxnOpResponse::Get(tables)] = ops.as_slice() else { return Err(DbError::Corruption("missing catalog response".into())); };
        let version = ver.kvs().first().map_or(0, |v| parse_u64(v.value())); let mut found = Vec::new();
        for kv in tables.kvs() { let m: GlobalTableMeta = dec_json(kv.value())?; if m.schema_version <= version { found.push(m); } }
        Ok((version, found))
    }
    async fn apply_ddl(&self, checks: Vec<Compare>, ops: Vec<TxnOp>) -> DbResult<()> {
        if !self.client.active().txn(Txn::new().when(checks).and_then(ops)).await.map_err(storage)?.succeeded() {
            return Err(DbError::WriteConflict("stale DDL owner or catalog version".into()));
        }
        Ok(())
    }
    async fn discard_unpublished(&self, job: &DdlJob, checks: &[Compare]) -> DbResult<()> {
        let version = self.schema_version().await?; if job.published(version)? { return Ok(()); }
        for group in job.entries.chunks(32) {
            let responses = self.access_txn(Txn::new().and_then(group.iter().map(|e| TxnOp::get(self.tk(&e.tenant, &e.db, &e.name), None)).collect::<Vec<_>>())).await?.op_responses();
            let (mut conditions, mut deletes) = (checks.to_vec(), Vec::new()); conditions.push(self.version_check(version));
            for (entry, response) in group.iter().zip(responses) {
                let TxnOpResponse::Get(get) = response else { return Err(DbError::Corruption("missing staged table".into())); };
                if let Some(kv) = get.kvs().first() {
                    let m: GlobalTableMeta = dec_json(kv.value())?; if m.schema_version <= version { continue; }
                    if m.schema_version != version + 1 || m.schema.table_id != entry.table_id { return Err(DbError::Corruption("staged table identity changed".into())); }
                    conditions.push(Compare::mod_revision(kv.key(), CompareOp::Equal, kv.mod_revision()));
                    deletes.push(TxnOp::delete(kv.key(), None));
                }
            }
            if !deletes.is_empty() { self.apply_ddl(conditions, deletes).await?; }
        }
        Ok(())
    }
    fn version_check(&self, version: u64) -> Compare {
        let key = self.k("schema_version");
        if version == 0 { Compare::version(key, CompareOp::Equal, 0) } else { Compare::value(key, CompareOp::Equal, version.to_string()) }
    }
    pub async fn ddl(&self, owner: &str, job: &DdlJob, action: DdlAction) -> DbResult<()> {
        let (key, vk, ok) = (self.k("ddl"), self.k("schema_version"), self.k(&format!("access/request/w/{owner}")));
        let mut checks = vec![Compare::version(ok.clone(), CompareOp::Greater, 0)];
        if !matches!(action, DdlAction::Finish | DdlAction::Renew) { checks.push(self.version_check(job.version)); }
        checks.push(if matches!(action, DdlAction::Prepare) { Compare::version(key.clone(), CompareOp::Equal, 0) } else { Compare::value(key.clone(), CompareOp::Equal, enc_json(job)?) });
        let mut ops = Vec::new(); if matches!(action, DdlAction::Prepare | DdlAction::Renew) {
            let lease = self.client.active().lease_grant(crate::ddl::OWNER_TTL_SECS as i64, None).await.map_err(storage)?.id();
            ops.push(TxnOp::put(ok, reader_value(0), Some(PutOptions::new().with_lease(lease))));
        }
        let mut published = None;
        let staged = job.entries.len() > 32 && job.entries.iter().all(|e| e.before == 0 && e.after != 0); match action {
            DdlAction::Renew => {}
            DdlAction::Prepare => ops.push(TxnOp::put(key, enc_json(job)?, None)),
            DdlAction::OpenCopy => ops.push(TxnOp::put(self.k("copy_owner"), owner, None)),
            DdlAction::CloseCopy => ops.push(TxnOp::delete(self.k("copy_owner"), None)), DdlAction::Finish => {
                checks.push(Compare::version(self.k("access/request/r/"), CompareOp::Equal, 0).with_prefix());
                ops.push(TxnOp::delete(self.k("copy_owner"), None)); if staged { self.discard_unpublished(job, &checks).await?; }
                ops.push(TxnOp::delete(key, None));
            }
            DdlAction::Publish(mut tables, ts) => {
                checks.extend([Compare::version(self.k("copy_owner"), CompareOp::Equal, 0), Compare::version(self.k("access/request/r/"), CompareOp::Equal, 0).with_prefix()]);
                job.validate(&tables)?; let ver = job.version + 1; let (mut stage_checks, mut bytes) = (checks.clone(), 0); for m in &mut tables {
                    (m.schema_version, m.updated_at_ms) = (ver, now_unix_ms());
                    let (tk, payload) = (self.tk(&m.tenant_slug, &m.db_name, &m.schema.name), enc_json(m)?); if staged {
                        if !ops.is_empty() && (ops.len() >= 32 || bytes + payload.len() > 512 << 10) {
                            self.apply_ddl(stage_checks, std::mem::take(&mut ops)).await?; (stage_checks, bytes) = (checks.clone(), 0);
                        }
                        stage_checks.push(Compare::version(tk.clone(), CompareOp::Equal, 0)); bytes += payload.len();
                    }
                    ops.push(TxnOp::put(tk, payload, None));
                    if let Ok(rp) = enc_json(&route_from_meta(m, ver)) { ops.push(TxnOp::put(self.rk(m.schema.table_id), rp, None)); }
                }
                if staged { self.apply_ddl(stage_checks, std::mem::take(&mut ops)).await?; }
                ops.extend([TxnOp::put(vk, ver.to_string(), None), TxnOp::put(self.k("history"), enc_json(&(ver, ts))?, None)]);
                for e in job.entries.iter().filter(|e| e.after == 0) {
                    ops.extend([TxnOp::delete(self.tk(&e.tenant, &e.db, &e.name), None), TxnOp::delete(self.rk(e.table_id), None)]);
                }
                published = Some(tables);
            }
        }
        self.apply_ddl(checks, ops).await?;
        if let Some(tables) = published {
            for meta in tables { self.record_dr_table(&meta).await?; }
            for e in job.entries.iter().filter(|e| e.after == 0) {
                self.record_dr_drop(&e.tenant, &e.db, &e.name, job.version + 1).await?;
            }
        }
        Ok(())
    }
    pub fn subscribe(self: &Arc<Self>, cache: &Arc<GlobalCatalogCache>) -> tokio::task::JoinHandle<()> { self.spawn_subscribe(cache, None, None) }
    pub fn subscribe_with_tracker(self: &Arc<Self>, cache: &Arc<GlobalCatalogCache>, tracker: Arc<SchemaLeaseTracker>, stop_rx: tokio::sync::watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        self.spawn_subscribe(cache, Some(tracker), Some(stop_rx))
    }
    fn spawn_subscribe(self: &Arc<Self>, cache: &Arc<GlobalCatalogCache>, tracker: Option<Arc<SchemaLeaseTracker>>, mut stop_rx: Option<tokio::sync::watch::Receiver<bool>>) -> tokio::task::JoinHandle<()> {
        if let Some(t) = &tracker { t.suspend_watch(); }
        let (store, cache) = (self.clone(), Arc::downgrade(cache)); tokio::spawn(async move {
            let (base_pfx, tables_pfx, routes_pfx, jobs_pfx) = (format!("{}/", store.base), store.k("tables/"), store.k("routes/"), store.k("ddl/jobs/"));
            let (ver_key, ddl_key, copy_key) = (store.k("schema_version"), store.k("ddl"), store.k("copy_owner"));
            let (excl_w_pfx, excl_wait_pfx) = (store.k("access/request/w/"), store.k("access/wait/"));
            let apply_snap = |c: &GlobalCatalogCache, v: u64, ts: Vec<GlobalTableMeta>, rs: Vec<TableRouteMeta>, js: Vec<TableDdlJob>, legacy_on: bool, excl_on: bool, rev: i64| {
                if let Some(t) = &tracker { t.suspend_watch(); }
                c.replace_snapshot_with_routes(v, ts, rs);
                if let Some(t) = &tracker {
                    t.replace_table_jobs(js); t.set_legacy_ddl_active(legacy_on); t.set_exclusive_state(excl_on, rev);
                    t.record_sync(v); t.resume_watch(rev);
                }
            }; while cache.strong_count() > 0 && !is_stopped(&stop_rx) {
                let run = async {
                    let (snap_ver, tables, routes, jobs, mut ddl_on, mut copy_on, mut excl_keys, rev) = store.snapshot_full_with_revision().await?;
                    let Some(c) = cache.upgrade() else { return Ok::<_, DbError>(()); };
                    apply_snap(&c, snap_ver, tables, routes, jobs, ddl_on || copy_on, !excl_keys.is_empty(), rev); drop(c); let mut cli = store.client.active();
                    let mut applied_rev = rev;
                    let mut w_all = cli.watch(base_pfx.clone(), Some(WatchOptions::new().with_prefix().with_start_revision(applied_rev + 1))).await.map_err(storage)?;
                    let (mut pending_tables, mut pending_routes, mut next_resync) = (Vec::<(String, GlobalTableMeta)>::new(), Vec::<TableRouteMeta>::new(), Instant::now() + Duration::from_secs(30));
                    while cache.strong_count() > 0 {
                        let resync_sleep = next_resync.saturating_duration_since(Instant::now());
                        let msg = tokio::select! {
                            biased; _ = tokio::time::sleep(resync_sleep.min(Duration::from_secs(2))) => {
                                if Instant::now() >= next_resync {
                                    next_resync = Instant::now() + Duration::from_secs(30);
                                    if let Some(c) = cache.upgrade() {
                                        let (sv, ts, rs, js, d_on, cp_on, ek, srev) = store.snapshot_full_with_revision().await?;
                                        if srev >= applied_rev {
                                            (ddl_on, copy_on, excl_keys) = (d_on, cp_on, ek);
                                            apply_snap(&c, sv, ts, rs, js, ddl_on || copy_on, !excl_keys.is_empty(), srev);
                                            applied_rev = srev;
                                            pending_tables.clear();
                                            pending_routes.clear();
                                            w_all = cli.watch(base_pfx.clone(), Some(WatchOptions::new().with_prefix().with_start_revision(applied_rev + 1))).await.map_err(storage)?;
                                        }
                                    }
                                }
                                continue;
                            }
                            m = w_all.message() => m,
                        }; let Some(resp) = msg.map_err(storage)? else { return Ok(()); };
                        if resp.canceled() || resp.compact_revision() > 0 { return Ok(()); }
                        // A created response or replay header can be newer than the events already
                        // applied. Only publish the event watermark after applying this whole batch.
                        let mut batch_rev = applied_rev;
                        let mut exclusive_rev = 0;
                        let Some(c) = cache.upgrade() else { return Ok(()); }; let (cur_ver, mut bumped_ver) = (c.cached_version(), None::<u64>);
                        for ev in resp.events() {
                            let Some(kv) = ev.kv() else { continue };
                            if kv.mod_revision() <= applied_rev { continue; }
                            batch_rev = batch_rev.max(kv.mod_revision());
                            let Ok(kstr) = std::str::from_utf8(kv.key()) else { continue };
                            if kstr == ver_key {
                                if ev.event_type() == EventType::Put { let nv = parse_u64(kv.value()); bumped_ver = Some(bumped_ver.map_or(nv, |p| p.max(nv))); }
                            } else if kstr == ddl_key || kstr == copy_key {
                                if kstr == ddl_key { ddl_on = ev.event_type() == EventType::Put; } else { copy_on = ev.event_type() == EventType::Put; }
                                if let Some(t) = &tracker { t.set_legacy_ddl_active(ddl_on || copy_on); t.record_watch_event(); }
                            } else if kstr.starts_with(excl_w_pfx.as_str()) || kstr.starts_with(excl_wait_pfx.as_str()) {
                                match ev.event_type() {
                                    EventType::Put => { excl_keys.insert(kstr.to_owned()); }
                                    EventType::Delete => { excl_keys.remove(kstr); }
                                }
                                exclusive_rev = exclusive_rev.max(kv.mod_revision());
                                if let Some(t) = &tracker { t.record_watch_event(); }
                            } else if let Some(suffix) = kstr.strip_prefix(tables_pfx.as_str()) {
                                match ev.event_type() {
                                    EventType::Put => if let Ok(meta) = dec_json::<GlobalTableMeta>(kv.value()) {
                                        let eff_v = bumped_ver.unwrap_or(cur_ver).max(cur_ver); pending_tables.retain(|(s, _)| s != suffix);
                                        if meta.schema_version <= eff_v { c.apply_incremental_put(meta); } else { pending_tables.push((suffix.to_owned(), meta)); }
                                        if let Some(t) = &tracker { t.record_watch_event(); }
                                    }, EventType::Delete => {
                                        pending_tables.retain(|(s, _)| s != suffix); c.apply_incremental_delete_suffix(suffix);
                                        if let Some(t) = &tracker { t.record_watch_event(); }
                                    }
                                }
                            } else if kstr.starts_with(routes_pfx.as_str()) {
                                if ev.event_type() == EventType::Put && let Ok(route) = dec_json::<TableRouteMeta>(kv.value()) {
                                    let eff_v = bumped_ver.unwrap_or(cur_ver).max(cur_ver);
                                    if route.schema_version <= eff_v { c.apply_route_update(route); } else { pending_routes.push(route); }
                                    if let Some(t) = &tracker { t.record_watch_event(); }
                                }
                            } else if let Some(suffix) = kstr.strip_prefix(jobs_pfx.as_str()) && let Some(t) = &tracker {
                                match ev.event_type() {
                                    EventType::Put => if let Ok(job) = dec_json::<TableDdlJob>(kv.value()) { t.set_table_job(job); },
                                    EventType::Delete => {
                                        let mut p = suffix.splitn(3, '/');
                                        if let (Some(tn), Some(db), Some(tb)) = (p.next(), p.next(), p.next()) { t.remove_table_job(&dec_seg(tn), &dec_seg(db), &dec_seg(tb)); }
                                    }
                                }
                                t.record_watch_event();
                            }
                        }
                        if let Some(next_v) = bumped_ver {
                            pending_tables.retain(|(_, m)| if m.schema_version <= next_v { c.apply_incremental_put(m.clone()); false } else { true });
                            pending_routes.retain(|r| if r.schema_version <= next_v { c.apply_route_update(r.clone()); false } else { true });
                            c.apply_version(next_v); if let Some(t) = &tracker { t.record_sync(next_v); t.record_watch_event(); }
                        }
                        if let Some(t) = &tracker {
                            if exclusive_rev > 0 { t.set_exclusive_state(!excl_keys.is_empty(), exclusive_rev); }
                            t.record_watch_rev(batch_rev);
                        }
                        applied_rev = batch_rev;
                    }
                    Ok::<_, DbError>(())
                }; tokio::select! { biased; _ = wait_stop(&mut stop_rx) => break, _ = run => {} }
                if let Some(t) = &tracker { t.suspend_watch(); t.mark_fenced(); }
                if cache.strong_count() == 0 || is_stopped(&stop_rx) { break; }
                tokio::select! { biased; _ = wait_stop(&mut stop_rx) => break, _ = tokio::time::sleep(Duration::from_millis(200)) => {} }
            }
        })
    }
}

async fn wait_stop_rx(r: &mut tokio::sync::watch::Receiver<bool>) { while !*r.borrow() && r.changed().await.is_ok() {} }
async fn wait_stop(rx: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    match rx { Some(r) => wait_stop_rx(r).await, None => std::future::pending().await }
}
fn is_stopped(rx: &Option<tokio::sync::watch::Receiver<bool>>) -> bool { rx.as_ref().is_some_and(|r| *r.borrow()) }
