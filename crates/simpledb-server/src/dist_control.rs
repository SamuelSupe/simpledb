//! Bootstrap Cell durable cluster metadata & lease serialization when etcd is absent.
use crate::sto_err;
use crate::{conflict_err, cor_err, int_err, internal_dist::wire::DistRpcResp, server::NodeRuntime};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{GlobalTableMeta, ddl::{DdlAction, DdlJob, OWNER_TTL_SECS}};
use simpledb_common::{DEFAULT_TENANT_ID, DbError, DbResult, Durability, GlobalTs, now_unix_ms};
use simpledb_storage::{StorageEngine, WriteOp};
use simpledb_tso::{TsoServer, TsoWindowBackend};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, atomic::{AtomicBool, Ordering, fence}};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OnceCell};
const CATALOG: &[u8] = b"\0dist/catalog";
const WINDOW: &[u8] = b"\0dist/window";
const SEALED_DDL: &[u8] = b"\0dist/sealed_ddl";
const FLOOR: &[u8] = b"\0dist/gc";
const LEASE_BARRIER: &[u8] = b"\0dist/lease_barrier";
pub const ACCESS_TTL_SECS: u64 = 120;
pub const F1_TABLE_DDL_TAG: u64 = 1u64 << 63;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Control {
    Version, Tables, AllocateTable, Publish(Box<GlobalTableMeta>), Drop(String, String, String),
    Reference(String, String, bool), Allocate(u32, u64), Advance(u64, u64),
    Enter { key: String, snapshot: Option<u64>, exclusive: bool }, Leave(String), Pin(String, u64),
    Gc(u64), HistoryFence(u64, u64), PendingDdl, Ddl(String, DdlJob, DdlAction),
    EnterCopy(String), CopyDrained, BindReplay(String), ReplayOwner(u16, String), GcLimit(u64),
}
structs! {
    #[derive(Default, Serialize, Deserialize)]
    struct Directory { binding: Option<(String, String)>, version: u64, next: u32, tables: BTreeMap<String, GlobalTableMeta>, refs: BTreeMap<String, BTreeSet<String>>, #[serde(default)] history: (u64, u64), #[serde(default)] ddl: Option<DdlJob>, #[serde(default)] copy_readers: bool }
    #[derive(Default)]
    struct Leases { pins: BTreeMap<String, (u64, Instant)>, requests: BTreeMap<String, (u64, Instant, bool)>, floor: Option<u64>, last_proposal: u64, pending_exclusive: Option<(String, Instant)>, persisted_until_ms: u64, persisted_min_ts: u64, restored_until_ms: u64, restored_min_ts: u64, restored_exclusive: bool, copy_owner: Option<String> }
    #[derive(Default)]
    pub(crate) struct CellControl { directory: Mutex<Option<Directory>>, leases: Mutex<Leases>, read_ts_floor_mu: Mutex<()>, clock: OnceCell<Arc<TsoServer>>, stopped: AtomicBool, pub(crate) schema_gate: tokio::sync::RwLock<()> }
}
fns! {
    fn tkey(t: &str, d: &str, n: &str) -> String { format!("{}:{}{}:{}{}", t.len(), t.to_ascii_lowercase(), d.len(), d.to_ascii_lowercase(), n.to_ascii_lowercase()) }
    fn table_seal_key(table_id: u32) -> Vec<u8> {
        let mut tkey = Vec::with_capacity(SEALED_DDL.len() + 7);
        tkey.extend_from_slice(SEALED_DDL);
        tkey.extend_from_slice(b":t:");
        tkey.extend_from_slice(&table_id.to_be_bytes());
        tkey
    }
}
afns! {
    async fn put(eng: &dyn StorageEngine, k: &'static [u8], value: Bytes) -> DbResult<()> {
        eng.commit_batch(0, vec![WriteOp::Put { key: Bytes::from_static(k), value }], Durability::Sync).await.map(|_| ())
    }
    async fn put_u64(eng: &dyn StorageEngine, k: &'static [u8], v: u64) -> DbResult<()> { put(eng, k, v.to_be_bytes().to_vec().into()).await }
    async fn load_u64(eng: &dyn StorageEngine, k: &[u8]) -> DbResult<u64> {
        let Some((lsn, b)) = eng.get_raw_with_ts(k, eng.visible_lsn()).await? else { return Ok(0); }; eng.ensure_external_read_durable(lsn).await?;
        Ok(u64::from_be_bytes(b.as_ref().try_into().map_err(|_| cor_err("invalid distributed watermark"))?))
    }
    async fn load_dir(eng: &dyn StorageEngine) -> DbResult<Directory> {
        let Some((lsn, b)) = eng.get_raw_with_ts(CATALOG, eng.visible_lsn()).await? else { return Ok(Directory::default()) };
        // A cancelled catalog write may be visible before its WAL flush.
        // Admission and recovery must rely only on a durable journal.
        eng.ensure_external_read_durable(lsn).await?; serde_json::from_slice(&b).map_err(cor_err)
    }
    async fn load_barrier(eng: &dyn StorageEngine) -> DbResult<(u64, u64)> {
        match eng.get_raw_with_ts(LEASE_BARRIER, eng.visible_lsn()).await? {
            Some((lsn, b)) => {
                eng.ensure_external_read_durable(lsn).await?;
                let v = u128::from_be_bytes(b.as_ref().try_into().map_err(|_| cor_err("invalid lease barrier"))?); Ok(((v >> 64) as u64, v as u64))
            }
            None => Ok((0, 0)),
        }
    }
    async fn sync_barrier(eng: &dyn StorageEngine, reg: &mut Leases, now_ms: u64, ts: u64) -> DbResult<()> {
        let need = now_ms.saturating_add(ACCESS_TTL_SECS * 1000) > reg.persisted_until_ms || (ts > 0 && (reg.persisted_min_ts == 0 || ts < reg.persisted_min_ts)); ret_if!(!need, Ok(()));
        let (u, m) = (reg.persisted_until_ms.max(now_ms.saturating_add((ACCESS_TTL_SECS + 5) * 1000)), reg.pins.values().map(|v| v.0).chain(reg.requests.values().map(|r| r.0)).chain([reg.restored_min_ts, ts]).filter(|&v| v > 0).min().unwrap_or(0));
        put(eng, LEASE_BARRIER, ((u128::from(u) << 64) | u128::from(m)).to_be_bytes().to_vec().into()).await?; (reg.persisted_until_ms, reg.persisted_min_ts) = (u, m); Ok(())
    }
    pub(crate) async fn seal_ddl(eng: &dyn StorageEngine, id: u64, loading: bool) -> DbResult<()> {
        let sealed = load_u64(eng, SEALED_DDL).await?;
        bail_if!(id < sealed || (loading && id == sealed), conflict_err("obsolete DDL operation"));
        if !loading && id > sealed { put_u64(eng, SEALED_DDL, id).await?; }
        Ok(())
    }
    /// Advance per-table seal watermark for tables touched by a global (non-F1) DDL so subsequent
    /// F1 DDL on those same tables stays strictly monotonic without blocking unrelated tables.
    pub(crate) async fn advance_table_seal(eng: &dyn StorageEngine, table_id: u32, raw_id: u64) -> DbResult<()> {
        let id = raw_id & !F1_TABLE_DDL_TAG;
        let tkey = table_seal_key(table_id);
        let cur_id = load_u64(eng, &tkey).await? & !F1_TABLE_DDL_TAG;
        if id > cur_id {
            eng.commit_batch(0, vec![WriteOp::Put { key: Bytes::from(tkey), value: id.to_be_bytes().to_vec().into() }], Durability::Sync).await?;
        }
        Ok(())
    }
    /// Phase F2: Per-table DDL seal for concurrent Google F1 table-level DDL (`id` carries
    /// `F1_TABLE_DDL_TAG`). Uses per-table `SEALED_DDL:t:{table_id}` (decoupled from unrelated
    /// global `SEALED_DDL`) and packs rollback finality into bit 63 so a delayed `published=true`
    /// retry cannot resurrect a rolled-back CREATE TABLE with the same `job_id`.
    pub(crate) async fn seal_table_ddl(eng: &dyn StorageEngine, table_id: u32, raw_id: u64, published: bool) -> DbResult<()> {
        let id = raw_id & !F1_TABLE_DDL_TAG;
        let tkey = table_seal_key(table_id);
        let tbl_raw = load_u64(eng, &tkey).await?;
        let (tbl_id, tbl_rolled_back) = (tbl_raw & !F1_TABLE_DDL_TAG, (tbl_raw & F1_TABLE_DDL_TAG) != 0);
        bail_if!(id < tbl_id, conflict_err("obsolete table DDL operation"));
        bail_if!(id == tbl_id && tbl_rolled_back && published, conflict_err("table DDL operation already rolled back"));
        let next_raw = if !published { id | F1_TABLE_DDL_TAG } else { id };
        if id > tbl_id || (id == tbl_id && !published && !tbl_rolled_back) {
            eng.commit_batch(0, vec![WriteOp::Put { key: Bytes::from(tkey), value: next_raw.to_be_bytes().to_vec().into() }], Durability::Sync).await?;
        }
        Ok(())
    }
}
impl CellControl {
    pub(crate) async fn persist_read_ts_floor(&self, eng: &dyn StorageEngine, ts: u64) -> DbResult<()> {
        let Some(lt) = eng.lock_table() else { return Ok(()); }; let ts = ts.min(u64::MAX - 3);
        lt.observe_ts(ts); if ts == 0 || ts <= lt.persisted_read_ts_floor() { return Ok(()); }
        let _g = self.read_ts_floor_mu.lock().await; if ts <= lt.persisted_read_ts_floor() { return Ok(()); }
        // Leap forward by 5s for wall-clock GlobalTs so active Cells do at most ~0.2 Sync WAL writes/sec
        // (10x reduction vs 500ms); persist exact `ts` for synthetic test timestamps (< 1<<28).
        let target = if ts >= (1u64 << 28) { ts.saturating_add(5_000u64 << 18).min(u64::MAX - 3) } else { ts };
        put_u64(eng, simpledb_storage::DIST_MAX_READ_TS_FLOOR_KEY, target).await?; lt.set_persisted_read_ts_floor(target); Ok(())
    }
}
struct Window(Arc<dyn StorageEngine>);
#[async_trait::async_trait]
impl TsoWindowBackend for Window {
    async fn load_window_ms(&self) -> DbResult<u64> { load_u64(self.0.as_ref(), WINDOW).await }
    async fn advance_window_ms(&self, exp: u64, next: u64) -> DbResult<bool> {
        ret_if!(self.load_window_ms().await? != exp, Ok(false)); put_u64(self.0.as_ref(), WINDOW, next).await?; Ok(true)
    }
}
impl Drop for CellControl { fns! { fn drop(&mut self) { self.shutdown(); } } }
impl CellControl {
    fns! {
        pub(crate) fn shutdown(&self) {
            self.stopped.store(true, Ordering::SeqCst); fence(Ordering::SeqCst); if let Some(srv) = self.clock.get() { srv.shutdown(); }
        }
    }
    afns! {
        pub(crate) async fn clear_idle_barrier(&self, rt: &NodeRuntime) {
            let (mut reg, now) = (self.leases.lock().await, Instant::now()); reg.pins.retain(|_, (_, e)| *e > now); reg.requests.retain(|_, (_, e, _)| *e > now);
            if reg.pins.is_empty() && reg.requests.is_empty() && reg.restored_until_ms <= now_unix_ms() && reg.persisted_until_ms > 0 { let _ = put(rt.sql.storage().as_ref(), LEASE_BARRIER, Bytes::from_static(&[0u8; 16])).await; (reg.persisted_until_ms, reg.persisted_min_ts) = (0, 0); }
        }
        async fn exec_lease(&self, eng: &dyn StorageEngine, cmd: Control) -> DbResult<DistRpcResp> {
            let (mut reg, now) = (self.leases.lock().await, Instant::now());
            reg.pins.retain(|_, (_, end)| *end > now); reg.requests.retain(|_, (_, end, _)| *end > now);
            when!(reg.pending_exclusive.as_ref().is_some_and(|(_, t)| *t <= now) => reg.pending_exclusive = None); let floor = match reg.floor {
                Some(f) => f, None => {
                    let (f, (u, m)) = (load_u64(eng, FLOOR).await?, load_barrier(eng).await?);
                    // Prepare drained all old requests. An interrupted copy can
                    // bypass the barrier only if it admitted no new readers.
                    if u > now_unix_ms() { let d = load_dir(eng).await?; reg.restored_exclusive = d.ddl.is_some() && !d.copy_readers; }
                    (reg.floor, reg.persisted_until_ms, reg.persisted_min_ts, reg.restored_until_ms, reg.restored_min_ts) = (Some(f), u, m, u, m); f
                }
            }; let now_ms = now_unix_ms(); when!(reg.restored_until_ms <= now_ms => (reg.restored_until_ms, reg.restored_min_ts) = (0, 0));
            let end = now + Duration::from_secs(ACCESS_TTL_SECS);
            let valid = |ts: u64| (ts > floor).then_some(()).ok_or_else(|| DbError::TransactionAborted("snapshot already collected".into()));
            match cmd {
                Control::Enter { key, snapshot, exclusive } => {
                    // RTR-P0-5: Validate explicit snapshot against GC floor; pin lb=0 for exclusive.
                    if let Some(ts) = snapshot { valid(ts)?; }
                    let (has_excl, other_waiter) = (reg.requests.values().any(|v| v.2), reg.pending_exclusive.as_ref().is_some_and(|(k, _)| k != &key));
                    if exclusive {
                        bail_if!(has_excl || other_waiter || (reg.restored_until_ms > now_ms && !reg.restored_exclusive), conflict_err("distributed DDL in progress"));
                        if !reg.requests.is_empty() {
                            reg.pending_exclusive = Some((key, now + Duration::from_secs(5)));
                            return Err(conflict_err("distributed DDL in progress"));
                        }
                    } else { bail_if!(has_excl || reg.pending_exclusive.is_some(), conflict_err("distributed DDL in progress")); }
                    let lb = if exclusive && snapshot.is_none() { 0 } else { snapshot.unwrap_or_else(|| floor.max(reg.last_proposal).saturating_add(1)) };
                    let (ver, pend) = match self.directory.lock().await.as_ref() {
                        Some(d) => (d.version, d.ddl.is_some()), None => { let d = load_dir(eng).await?; (d.version, d.ddl.is_some()) }
                    };
                    sync_barrier(eng, &mut reg, now_ms, lb).await?; when!(exclusive && reg.pending_exclusive.as_ref().is_some_and(|(k, _)| k == &key) => reg.pending_exclusive = None);
                    reg.requests.insert(key, (lb, end, exclusive)); Ok(DistRpcResp::Registered(floor, ver, pend))
                }
                Control::Pin(key, ts) => { valid(ts)?; sync_barrier(eng, &mut reg, now_ms, ts).await?; reg.pins.insert(key, (ts, end)); Ok(DistRpcResp::Ok(floor, 0)) }
                Control::EnterCopy(key) => {
                    let live = reg.copy_owner.as_ref().and_then(|id| reg.requests.get(id)).is_some_and(|r| r.2);
                    ret_if!(!live, Ok(DistRpcResp::PendingDdl(None))); let mut state = self.directory.lock().await;
                    when!(state.is_none() => *state = Some(load_dir(eng).await?)); let mut d = state.take().unwrap();
                    let job = d.ddl.clone().ok_or_else(|| cor_err("missing copy job"))?;
                    bail_if!(job.version != d.version, conflict_err("stale copy job"));
                    // A restart must still fence any previously admitted request,
                    // even after the DDL owner's much shorter lease has expired.
                    if !d.copy_readers { d.copy_readers = true; put(eng, CATALOG, serde_json::to_vec(&d).map_err(int_err)?.into()).await?; }
                    *state = Some(d); let lb = floor.max(reg.last_proposal).saturating_add(1);
                    sync_barrier(eng, &mut reg, now_ms, lb).await?; reg.requests.insert(key, (lb, end, false)); Ok(DistRpcResp::PendingDdl(Some(job)))
                }
                Control::CopyDrained => Ok(DistRpcResp::Ok(u64::from(!reg.requests.values().any(|r| !r.2)), 0)), Control::Leave(key) => {
                    reg.pins.remove(&key); reg.requests.remove(&key);
                    when!(reg.pending_exclusive.as_ref().is_some_and(|(k, _)| k == &key) => reg.pending_exclusive = None);
                    Ok(DistRpcResp::Ok(floor, 0))
                }
                Control::Gc(cand) | Control::GcLimit(cand) => {
                    // New requests start after the proposal even if an older
                    // reader prevents this pass from advancing the actual floor.
                    reg.last_proposal = reg.last_proposal.max(cand);
                    let min = reg.pins.values().map(|v| v.0).chain(reg.requests.values().map(|r| r.0)).chain((reg.restored_until_ms > now_ms && reg.restored_min_ts > 0).then_some(reg.restored_min_ts)).min().unwrap_or(u64::MAX);
                    let next = cand.min(min.saturating_sub(1)).max(floor);
                    if matches!(cmd, Control::Gc(_)) && next > floor { put_u64(eng, FLOOR, next).await?; reg.floor = Some(next); }
                    Ok(DistRpcResp::Ok(next, 0))
                }
                _ => unreachable!(),
            }
        }
        pub(crate) async fn execute(&self, rt: &NodeRuntime, cmd: Control) -> DbResult<DistRpcResp> {
            bail_if!(self.stopped.load(Ordering::Acquire), DbError::WriterFenced); let eng = rt.sql.storage(); match cmd {
                Control::Allocate(_, w) | Control::Advance(_, w) => {
                    let srv = self.clock.get_or_try_init(|| TsoServer::start(Arc::new(Window(eng.clone())), w)).await?; fence(Ordering::SeqCst);
                    when!(self.stopped.load(Ordering::SeqCst) => { srv.shutdown(); return Err(DbError::WriterFenced); }); return match cmd {
                        Control::Allocate(n, _) => { let (ts, c) = srv.allocate_batch(n).await?; Ok(DistRpcResp::Ok(ts.as_u64(), c as u64)) }
                        Control::Advance(ts, _) => { srv.advance_durable(GlobalTs(ts)).await?; Ok(DistRpcResp::Ok(0, 0)) }
                        _ => unreachable!(),
                    };
                }
                Control::Gc(_) | Control::GcLimit(_) | Control::Enter { .. } | Control::Leave(_) | Control::Pin(..) | Control::EnterCopy(_) | Control::CopyDrained => return self.exec_lease(eng.as_ref(), cmd).await,
                _ => {}
            }
            let mut owner_lease = if let Control::Ddl(owner, ..) = &cmd {
                let reg = self.leases.lock().await;
                bail_if!(!reg.requests.get(owner).is_some_and(|(_, end, w)| *w && *end > Instant::now()), conflict_err("expired DDL owner"));
                Some(reg)
            } else { None }; let mut state = self.directory.lock().await;
            when!(state.is_none() => *state = Some(load_dir(eng.as_ref()).await?)); let dir = state.as_ref().unwrap(); match &cmd {
                Control::BindReplay(dom) if dir.binding.is_some() => {
                    let (b, id) = dir.binding.as_ref().unwrap(); let sharded = *b == format!("replay-v1:{dom}");
                    bail_if!(!sharded && b != dom, sto_err("bootstrap Cell is bound to a different distributed catalog or clock"));
                    return Ok(DistRpcResp::ReplayBinding(id.clone(), sharded));
                }
                Control::ReplayOwner(bucket, preferred) => {
                    // Serialized by the directory lock. Bucket assignments survive topology changes.
                    let key = Bytes::from(format!("\0dist/replay_owner/{bucket}")); let lsn = eng.visible_lsn();
                    let cell = match eng.get_raw(&key, lsn).await? {
                        Some(v) => { eng.ensure_external_read_durable(lsn).await?; std::str::from_utf8(&v).map_err(cor_err)?.to_owned() }
                        None => {
                            let value = Bytes::copy_from_slice(preferred.as_bytes());
                            eng.commit_batch(0, vec![WriteOp::Put { key, value }], Durability::Sync).await?; preferred.clone()
                        }
                    }; return Ok(DistRpcResp::Bound(cell));
                }
                Control::Version => return Ok(DistRpcResp::Ok(dir.version, 0)),
                Control::PendingDdl => return Ok(DistRpcResp::PendingDdl(dir.ddl.clone())),
                Control::HistoryFence(v, 0) => return Ok(DistRpcResp::Ok(if *v == dir.history.0 { dir.history.1 } else { 0 }, 0)),
                Control::Tables => return Ok(DistRpcResp::Tables(dir.tables.values().cloned().collect())), _ => {}
            }
            let mut d = state.take().unwrap(); let resp = match cmd {
                Control::BindReplay(dom) => {
                    let mut tids: BTreeSet<_> = rt.sql.tenants().list_tenants().await?.into_iter().map(|t| t.tenant_id).collect();
                    tids.insert(DEFAULT_TENANT_ID);
                    for tid in tids { for db in rt.sql.catalog().list_databases(tid, None).await? { bail_if!(rt.sql.catalog().list_tables(tid, &db.name, None).await?.iter().any(|t| t.partition.is_some()), sto_err("unbound legacy partitioned data: migrate distributed catalog first")); } }
                    let id = uuid::Uuid::new_v4().to_string(); d.binding = Some((format!("replay-v1:{dom}"), id.clone()));
                    DistRpcResp::ReplayBinding(id, true)
                }
                Control::AllocateTable => { d.next = d.next.max(1 << 31).checked_add(1).ok_or_else(|| sto_err("table IDs exhausted"))?; DistRpcResp::Ok(d.next as u64, 0) }
                Control::HistoryFence(v, ts) => { bail_if!(v != d.version, conflict_err("catalog changed")); d.history = (v, ts); DistRpcResp::Ok(ts, 0) }
                Control::Ddl(owner, job, action) => {
                    let bad_ver = !matches!(action, DdlAction::Finish | DdlAction::Renew) && job.version != d.version;
                    let bad_ddl = match action { DdlAction::Prepare => d.ddl.is_some(), _ => d.ddl.as_ref() != Some(&job) };
                    bail_if!(bad_ver || bad_ddl, conflict_err("stale DDL job")); let leases = owner_lease.as_mut().unwrap();
                    when!(matches!(action, DdlAction::Prepare | DdlAction::Renew) => leases.requests.get_mut(&owner).unwrap().1 = Instant::now() + Duration::from_secs(OWNER_TTL_SECS));
                    match action {
                        DdlAction::Renew => { *state = Some(d); return Ok(DistRpcResp::Ok(0, 0)); }
                        DdlAction::OpenCopy | DdlAction::CloseCopy => {
                            leases.copy_owner = matches!(action, DdlAction::OpenCopy).then_some(owner); *state = Some(d);
                            return Ok(DistRpcResp::Ok(0, 0));
                        }
                        DdlAction::Prepare => d.ddl = Some(job), DdlAction::Publish(tables, ts) => {
                            bail_if!(leases.copy_owner.is_some() || leases.requests.values().any(|r| !r.2 && r.1 > Instant::now()), conflict_err("DDL readers in progress"));
                            d.copy_readers = false; job.validate(&tables)?; (d.version, d.history) = (d.version + 1, (d.version + 1, ts));
                            for mut m in tables { (m.schema_version, m.updated_at_ms) = (d.version, now_unix_ms()); d.tables.insert(tkey(&m.tenant_slug, &m.db_name, &m.schema.name), m); }
                            for e in job.entries.iter().filter(|e| e.after == 0) { d.tables.remove(&tkey(&e.tenant, &e.db, &e.name)); }
                        }
                        DdlAction::Finish => {
                            bail_if!(leases.requests.values().any(|r| !r.2 && r.1 > Instant::now()), conflict_err("DDL readers in progress"));
                            leases.copy_owner = None; d.copy_readers = false; d.ddl = None;
                        }
                    }
                    DistRpcResp::Ok(d.version, 0)
                }
                Control::Publish(mut m) => {
                    bail_if!(d.ddl.is_some(), conflict_err("pending distributed DDL")); let k = tkey(&m.tenant_slug, &m.db_name, &m.schema.name);
                    bail_if!(d.tables.get(&k).map_or(0, |v| v.schema_version) != m.schema_version, conflict_err("catalog version changed"));
                    d.version += 1; (m.schema_version, m.updated_at_ms) = (d.version, now_unix_ms()); d.tables.insert(k, (*m).clone()); DistRpcResp::Tables(vec![*m])
                }
                Control::Drop(t, db, tbl) => { bail_if!(d.ddl.is_some(), conflict_err("pending distributed DDL")); let rem = u64::from(d.tables.remove(&tkey(&t, &db, &tbl)).is_some()); d.version += rem; DistRpcResp::Ok(rem, 0) }
                Control::Reference(id, cell, add) => {
                    let refs = d.refs.entry(id.clone()).or_default(); if add { refs.insert(cell); } else { refs.remove(&cell); }
                    let n = refs.len(); when!(n == 0 => { d.refs.remove(&id); }); DistRpcResp::Ok(n as u64, 0)
                }
                _ => unreachable!(),
            }; put(eng.as_ref(), CATALOG, serde_json::to_vec(&d).map_err(int_err)?.into()).await?; *state = Some(d); Ok(resp)
        }
    }
}
