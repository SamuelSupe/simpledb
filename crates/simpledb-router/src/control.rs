use crate::pool::RouterDirectory;
use crate::{busy_err, cor_err, int_err};
use parking_lot::RwLock;
use simpledb_catalog::ddl::{DdlAction, DdlJob, OWNER_TTL_SECS};
use simpledb_catalog::{GlobalCatalogStore, GlobalGcSafePoint, GlobalTableMeta};
use simpledb_common::config::{ClientTlsConfig, DistributedConfig, EtcdConfig, TsoMode};
use simpledb_common::{DbError, DbResult, GlobalTs, now_unix_ms};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use simpledb_server::internal_dist::{INTERNAL_DIST_RPC_PATH, INTERNAL_HDR_TOKEN, MAX_DIST_RPC_BYTES};
use simpledb_tso::{DrBackedTsoBackend, EtcdTsoBackend, TsoBatchClient, TsoServer, TsoWindowBackend};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Loss of the reply to a decision RPC is not a rejection. Preserve
/// application errors carried by a complete response without reclassifying them.
pub(crate) fn decision_ts(req: &DistRpcReq) -> Option<u64> {
    match req {
        DistRpcReq::ExecPrewrite(r) if r.is_1pc || r.use_async_commit => Some(r.start_ts),
        DistRpcReq::LocalBatch(ts,..) | DistRpcReq::LocalBatchAt(ts,..)
        | DistRpcReq::Commit2pc(_,ts,_,_,true) => Some(*ts),
        _ => None,
    }
}

pub(crate) fn lost_reply(decision: Option<u64>, err: DbError) -> DbError {
    match decision {
        Some(ts) => DbError::CommitOutcomeUnknown(format!("transaction {ts}: {err}")),
        None => err,
    }
}
afns! {
    pub(crate) async fn send_with_timeout(cli: &reqwest::Client, tok: Option<&str>, base: &str, req: &DistRpcReq, timeout: Duration) -> DbResult<DistRpcResp> {
        let raw_req = bincode::serialize(req).map_err(int_err)?;
        send_bytes_with_timeout(cli, tok, base, bytes::Bytes::from(raw_req), timeout, decision_ts(req)).await
    }
    pub(crate) async fn send_bytes_with_timeout(cli: &reqwest::Client, tok: Option<&str>, base: &str, raw_req: bytes::Bytes, timeout: Duration, decision: Option<u64>) -> DbResult<DistRpcResp> {
        let url = format!("{}{INTERNAL_DIST_RPC_PATH}", base.trim_end_matches('/'));
        bail_if!(
            raw_req.len() as u64 > MAX_DIST_RPC_BYTES,
            DbError::QueryLimitExceeded(format!("rpc {url} request exceeds {MAX_DIST_RPC_BYTES} bytes ({})", raw_req.len()))
        ); let mut b = cli.post(&url).timeout(timeout).header("content-type", "application/octet-stream").body(raw_req);
        if let Some(t) = tok { b = b.header(INTERNAL_HDR_TOKEN, t); }
        let mut r = b.send().await.map_err(|e| {
            let err = busy_err(format!("rpc {url}: {e}"));
            if e.is_connect() { err } else { lost_reply(decision,err) }
        })?; let st = r.status(); if !st.is_success() {
            const MAX_ERR_BYTES: usize = 4096;
            let mut err_buf = Vec::with_capacity(r.content_length().map_or(256, |n| (n as usize).min(MAX_ERR_BYTES)));
            while err_buf.len() < MAX_ERR_BYTES {
                match r.chunk().await {
                    Ok(Some(chunk)) => {
                        let take = chunk.len().min(MAX_ERR_BYTES - err_buf.len()); err_buf.extend_from_slice(&chunk[..take]);
                        if chunk.len() > take { break; }
                    }
                    _ => break,
                }
            }
            let msg = format!("rpc {url} {st}: {}", String::from_utf8_lossy(&err_buf));
            if st.is_server_error() && !r.headers().get("x-simpledb-outcome").is_some_and(|h| h == "rejected") {
                return Err(lost_reply(decision, busy_err(msg)));
            }
            return Err(match st.as_u16() {
                413 => DbError::QueryLimitExceeded(msg), 401 => DbError::Unauthorized(msg),
                403 => DbError::Forbidden(msg), 400 => DbError::SemanticError(msg), 500 => DbError::Internal(msg), _ => DbError::ServerBusy(msg),
            });
        }
        if let Some(cl) = r.content_length() && cl > MAX_DIST_RPC_BYTES {
            return Err(lost_reply(decision, DbError::QueryLimitExceeded(format!("rpc {url} response exceeds {MAX_DIST_RPC_BYTES} bytes ({cl})"))));
        }
        let mut raw = Vec::with_capacity(r.content_length().map_or(0, |n| (n as usize).min(64 * 1024)));
        while let Some(chunk) = r.chunk().await.map_err(|e| lost_reply(decision,busy_err(format!("rpc {url}: {e}"))))? {
            if raw.len().saturating_add(chunk.len()) as u64 > MAX_DIST_RPC_BYTES {
                return Err(lost_reply(decision, DbError::QueryLimitExceeded(format!("rpc {url} response exceeds {MAX_DIST_RPC_BYTES} bytes"))));
            }
            raw.extend_from_slice(&chunk);
        }
        bincode_decode_rpc::<DbResult<DistRpcResp>>(&raw).map_err(|e| lost_reply(decision,cor_err(format!("rpc dec: {e}"))))?
    }
}
structs! {
    pub struct Bootstrap { pub(crate) sharded_replay: AtomicBool, pub(crate) observed_ts: AtomicU64, pub etcd: Option<Arc<simpledb_catalog::EtcdGlobalCatalog>>, pub directory: Arc<RouterDirectory>, pub client: reqwest::Client, pub(crate) tso_client: reqwest::Client, pub token: Option<String> }
    pub struct Access { pub pending: bool, pub(crate) copying: Option<Arc<DdlJob>>, heartbeat: std::sync::OnceLock<tokio::task::AbortHandle>, pub version: u64, owner: Arc<Bootstrap>, key: Option<String>, lease_guard: Option<simpledb_catalog::f1_ddl::LeaseFastGuard> }
    pub(crate) struct EnterGuard { owner: Arc<Bootstrap>, key: Option<String> }
    pub struct RouterClock { pub bootstrap: Arc<Bootstrap>, cfg: DistributedConfig, election: Option<(EtcdConfig, String)>, client_tls: Option<ClientTlsConfig>, current: RwLock<Option<Arc<TsoBatchClient>>>, elect: tokio::sync::Mutex<Option<std::time::Instant>>, stopped: AtomicBool }
}
fns! {
    pub(crate) fn build_tso_client(ctls: Option<&ClientTlsConfig>) -> DbResult<reqwest::Client> {
        simpledb_server::tls::build_internal_h2_client(ctls, 8, 3, Some(Duration::from_secs(5)))
    }
    fn spawn_leave(owner: Arc<Bootstrap>, key: String) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else { return }; rt.spawn(async move {
            for n in 0..3u8 {
                if owner.number(Control::Leave(key.clone())).await.is_ok() { return; }
                when!(n < 2 => tokio::time::sleep(Duration::from_millis(200)).await);
            }
            tracing::warn!(key = %key, "failed to release distributed access lease after 3 attempts");
        });
    }
    fn mk_access(pending: bool, version: u64, owner: Arc<Bootstrap>, key: String) -> Access {
        Access { pending, copying: None, heartbeat: Default::default(), version, owner, key: Some(key), lease_guard: None }
    }
    fn mk_gc_sp(safe_ts: u64) -> GlobalGcSafePoint { GlobalGcSafePoint { safe_ts, updated_at_ms: now_unix_ms() } }
    fn mk_clock(bootstrap: Arc<Bootstrap>, cfg: DistributedConfig, election: Option<(EtcdConfig, String)>, client_tls: Option<ClientTlsConfig>) -> RouterClock {
        RouterClock { bootstrap, cfg, election, client_tls, current: RwLock::new(None), elect: Default::default(), stopped: AtomicBool::new(false) }
    }
}
impl EnterGuard { pub(crate) fn disarm(&mut self) { self.key = None; } }
impl Drop for EnterGuard { fns! { fn drop(&mut self) { if let Some(key) = self.key.take() { spawn_leave(self.owner.clone(), key); } } } }

impl Bootstrap {
    pub(crate) fn leave_on_drop(self: &Arc<Self>, key: String) -> EnterGuard { EnterGuard { owner: self.clone(), key: Some(key) } }
    afns! {
        pub(crate) async fn call(&self, cmd: Control) -> DbResult<DistRpcResp> {
            if let Some(st) = &self.etcd {
                return Box::pin(async move {
                    let n = match &cmd {
                        Control::Enter { key, snapshot, exclusive } => {
                            let lo = snapshot.or_else(|| (!*exclusive).then(|| self.observed_ts.load(Ordering::Acquire)).filter(|&t| t > 0));
                            let (fl, v, p) = match st.register(key, lo, Some(*exclusive)).await {
                                Err(DbError::TransactionAborted(_)) if snapshot.is_none() && lo.is_some() => st.register(key, None, Some(*exclusive)).await?,
                                other => other?,
                            }; if fl > 0 { self.observed_ts.fetch_max(fl.saturating_add(1), Ordering::Release); }
                            return Ok(DistRpcResp::Registered(fl, v, p));
                        }
                        Control::Pin(key, ts) => st.register(key, Some(*ts), None).await?.0,
                        Control::Leave(key) => { tokio::time::timeout(Duration::from_secs(3), st.leave(key)).await.map_err(|_| busy_err("etcd leave timeout"))??; 0 }
                        Control::GcLimit(ts) => st.gc_limit(*ts).await?, Control::Gc(ts) => st.collect_until(*ts).await?,
                        Control::HistoryFence(v, ts) => st.history_fence(*v, *ts).await?,
                        Control::ReplayOwner(bucket, preferred) => return Ok(DistRpcResp::Bound(st.replay_owner(*bucket, preferred).await?)),
                        Control::PendingDdl => return Ok(DistRpcResp::PendingDdl(st.pending_ddl().await?)),
                        Control::EnterCopy(key) => return Ok(DistRpcResp::PendingDdl(st.enter_copy(key).await?)),
                        Control::CopyDrained => u64::from(st.copy_drained().await?),
                        Control::Ddl(owner, job, act) => { st.ddl(owner, job, act.clone()).await?; 0 }
                        _ => return self.cell(cmd).await,
                    }; Ok(DistRpcResp::Ok(n, 0))
                }).await;
            }
            self.cell(cmd).await
        }
        async fn cell(&self, cmd: Control) -> DbResult<DistRpcResp> {
            let t = match &cmd {
                Control::Leave(_) | Control::Allocate(..) | Control::Advance(..) => Duration::from_secs(3), _ => Duration::from_secs(30),
            };
            let deadline = tokio::time::Instant::now() + t;
            let primary = self.directory.default_cell.primary_for_dispatch(deadline).await?;
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() { return Err(busy_err("control deadline elapsed before dispatch")); }
            send_with_timeout(&self.client, self.token.as_deref(), &primary.url, &DistRpcReq::Control(cmd), remaining).await
        }
        pub async fn bind(&self, catalog: &str, mode: &TsoMode) -> DbResult<String> {
            let clock = match mode { TsoMode::Embedded => "embedded", TsoMode::Remote { endpoints } => endpoints.first().ok_or_else(|| DbError::TsoUnavailable("missing remote TSO endpoint".into()))? };
            let dom = serde_json::to_string(&(catalog, &self.directory.default_cell.cell_id, clock)).map_err(int_err)?;
            let managed = self.etcd.as_ref().filter(|_| self.directory.managed_cluster().is_some());
            let (id, sharded) = match (self.call(Control::BindReplay(dom.clone())).await, managed) {
                (Ok(DistRpcResp::ReplayBinding(id, sharded)), managed) => {
                    if let Some(st) = &self.etcd { st.verify_bootstrap(&id).await?; }
                    if let Some(st) = managed {
                        st.managed_replay_binding(&dom, Some((id, sharded))).await?
                    } else { (id, sharded) }
                }
                (Err(DbError::WriterFenced), Some(st)) => st.managed_replay_binding(&dom, None).await?,
                (Err(e), _) => return Err(e),
                _ => return Err(cor_err("expected bootstrap identity")),
            };
            self.sharded_replay.store(sharded, Ordering::Release);
            Ok(id)
        }
        pub async fn number(&self, cmd: Control) -> DbResult<u64> {
            match self.call(cmd).await? { DistRpcResp::Ok(n, _) => Ok(n), _ => Err(cor_err("control response")) }
        }
        pub async fn enter(self: &Arc<Self>, snapshot: Option<u64>, exclusive: bool) -> DbResult<Access> {
            self.enter_inner(snapshot, exclusive, false).await
        }
        pub(crate) async fn pin_snapshot(self: &Arc<Self>, ts: u64) -> DbResult<Access> {
            let key = uuid::Uuid::new_v4().to_string(); let guard = mk_access(false, 0, self.clone(), key.clone());
            self.number(Control::Pin(key, ts)).await?; Ok(guard)
        }
        pub(crate) async fn enter_inner(self: &Arc<Self>, snapshot: Option<u64>, exclusive: bool, allow_copy: bool) -> DbResult<Access> {
            let key = uuid::Uuid::new_v4().to_string(); let mut guard = EnterGuard { owner: self.clone(), key: Some(key.clone()) }; for n in 0..=24 {
                match self.call(Control::Enter { key: key.clone(), snapshot, exclusive }).await {
                    Err(DbError::WriteConflict(_)) if n < 24 => {
                        if allow_copy && !exclusive && snapshot.is_none() {
                            match self.call(Control::EnterCopy(key.clone())).await? {
                                DistRpcResp::PendingDdl(Some(job)) => {
                                    let mut access = mk_access(false, job.version, self.clone(), guard.key.take().unwrap());
                                    access.copying = Some(Arc::new(job)); return Ok(access);
                                }
                                DistRpcResp::PendingDdl(None) => {}
                                _ => return Err(cor_err("expected DDL copy lease")),
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(2 << n.min(5))).await;
                    }
                    Err(e @ DbError::WriteConflict(_)) => { when!(!exclusive => guard.key = None); return Err(e); }
                    Err(e) => return Err(e), Ok(DistRpcResp::Registered(_, version, pending)) => {
                        let k = guard.key.take().unwrap(); return Ok(mk_access(pending, version, self.clone(), k));
                    }
                    Ok(_) => return Err(cor_err("expected access lease")),
                }
            }
            when!(!exclusive => guard.key = None); Err(DbError::LockWaitTimeout)
        }
    }
}

impl Access {
    fns! {
        /// Zero-etcd-RTT local handle backed by an active F1 `SchemaLeaseTracker` guard.
        pub(crate) fn lease_backed(version: u64, owner: Arc<Bootstrap>, guard: simpledb_catalog::f1_ddl::LeaseFastGuard) -> Self {
            Self { pending: false, copying: None, heartbeat: Default::default(), version, owner, key: None, lease_guard: Some(guard) }
        }
        pub(crate) fn renew_job(&self, job: &DdlJob) {
            self.heartbeat.get_or_init(|| {
                let (cmd, owner) = (Control::Ddl(self.key().into(), job.clone(), DdlAction::Renew), self.owner.clone()); tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(Duration::from_secs(OWNER_TTL_SECS / 4)).await; match owner.number(cmd.clone()).await {
                            Err(DbError::WriteConflict(_)) => break, Err(e) => tracing::warn!("DDL lease renewal: {e}"), Ok(_) => {}
                        }
                    }
                }).abort_handle()
            });
        }
        pub fn key(&self) -> &str { self.key.as_deref().expect("live lease") }
    }
    afns! {
        pub async fn release(mut self) {
            if let Some(h) = self.heartbeat.take() { h.abort(); }
            drop(self.lease_guard.take());
            let Some(cmd) = self.key.as_deref().map(|k| Control::Leave(k.into())) else { return };
            if self.owner.number(cmd).await.is_ok() { self.key = None; }
        }
    }
}
impl Drop for Access {
    fns! {
        fn drop(&mut self) {
            if let Some(h) = self.heartbeat.take() { h.abort(); }
            if let Some(key) = self.key.take() { spawn_leave(self.owner.clone(), key); }
        }
    }
}
#[async_trait::async_trait]
impl GlobalCatalogStore for Bootstrap {
    async fn schema_version(&self) -> DbResult<u64> { self.number(Control::Version).await }
    async fn alloc_global_table_id(&self) -> DbResult<u32> { Ok(self.number(Control::AllocateTable).await? as u32) }
    async fn get_table(&self, t: &str, d: &str, n: &str) -> DbResult<Option<GlobalTableMeta>> {
        Ok(self.list_all_tables().await?.into_iter().find(|m| {
            m.tenant_slug.eq_ignore_ascii_case(t) && m.db_name.eq_ignore_ascii_case(d) && m.schema.name.eq_ignore_ascii_case(n)
        }))
    }
    async fn list_all_tables(&self) -> DbResult<Vec<GlobalTableMeta>> {
        match self.call(Control::Tables).await? { DistRpcResp::Tables(ts) => Ok(ts), _ => Err(cor_err("catalog response")) }
    }
    async fn upsert_table(&self, m: GlobalTableMeta) -> DbResult<GlobalTableMeta> {
        if let DistRpcResp::Tables(mut ts) = self.call(Control::Publish(Box::new(m))).await? && let Some(m) = ts.pop()
        { return Ok(m); }
        Err(cor_err("publish response"))
    }
    async fn delete_table(&self, t: &str, d: &str, n: &str) -> DbResult<bool> {
        Ok(self.number(Control::Drop(t.into(), d.into(), n.into())).await? != 0)
    }
    async fn get_gc_safepoint(&self) -> DbResult<GlobalGcSafePoint> { self.advance_gc_safepoint(0).await }
    async fn advance_gc_safepoint(&self, ts: u64) -> DbResult<GlobalGcSafePoint> { Ok(mk_gc_sp(self.number(Control::Gc(ts)).await?)) }
    async fn add_s3_sst_ref(&self, r: &str, c: &str) -> DbResult<usize> {
        Ok(self.number(Control::Reference(r.into(), c.into(), true)).await? as usize)
    }
    async fn remove_s3_sst_ref(&self, r: &str, c: &str) -> DbResult<usize> {
        Ok(self.number(Control::Reference(r.into(), c.into(), false)).await? as usize)
    }
}

impl RouterClock {
    pub(crate) fn client_metrics(&self) -> (bool, Option<Arc<simpledb_tso::TsoBatchMetrics>>) {
        let current = self.current.read();
        match current.as_ref() {
            Some(c) => (c.local_server().is_some(), c.remote_metrics()),
            None => (false, None),
        }
    }
    fns! {
        fn remote(&self, addr: String) -> Arc<TsoBatchClient> { self.remote_endpoints(vec![addr]) }
        fn remote_endpoints(&self, addrs: Vec<String>) -> Arc<TsoBatchClient> {
            Arc::new(TsoBatchClient::from_remote_endpoints_with_tls(self.bootstrap.tso_client.clone(), addrs, self.bootstrap.token.clone(), self.client_tls.clone(), self.cfg.tso_batch_wait_us))
        }
        pub fn shutdown(&self) { self.stopped.store(true, Ordering::Release); if let Some(c) = self.current.write().take() { c.shutdown(); } }
        pub fn should_broadcast_safe_ts(&self) -> bool {
            self.election.is_none() || self.current.read().as_ref().is_some_and(|c| c.local_server().is_some())
        }
        fn uses_external_tso(&self) -> bool { self.election.is_some() || matches!(self.cfg.tso_mode, TsoMode::Remote {.. }) }
        fn local_mode(&self) -> DbResult<Option<Arc<TsoServer>>> {
            bail_if!(self.stopped.load(Ordering::Acquire), DbError::TsoUnavailable("router stopped".into())); match self.current.read().as_ref() {
                Some(c) => c.local_server().cloned().ok_or_else(|| DbError::TsoUnavailable("router is not TSO leader".into())).map(Some),
                None if self.uses_external_tso() => Err(DbError::TsoUnavailable("router is not TSO leader".into())), None => Ok(None),
            }
        }
        pub fn try_allocate_batch_local_fast(&self, n: u32) -> Option<DbResult<(GlobalTs, u32)>> {
            let n = n.clamp(1, 65_536);
            match self.local_mode() {
                Ok(Some(s)) => s.try_allocate_batch_fast(n),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            }
        }
    }
    afns! {
        pub async fn allocate_batch_local(&self, n: u32) -> DbResult<(GlobalTs, u32)> { let n = n.clamp(1, 65_536); if let Some(s) = self.local_mode()? { s.allocate_batch(n).await } else { Ok((GlobalTs(self.bootstrap.number(Control::Allocate(n, self.cfg.tso_window_ms)).await?), n)) } }
        pub async fn try_advance_local(&self, ts: u64) -> DbResult<()> { if let Some(s) = self.local_mode()? { s.advance_durable(GlobalTs(ts)).await } else { self.bootstrap.number(Control::Advance(ts, self.cfg.tso_window_ms)).await.map(|_| ()) } }
        pub async fn start(bootstrap: Arc<Bootstrap>, cfg: DistributedConfig, ec: Option<EtcdConfig>, url: String) -> DbResult<Self> {
            Self::start_with_tls(bootstrap, cfg, ec, url, None).await
        }
        pub async fn start_with_tls(bootstrap: Arc<Bootstrap>, cfg: DistributedConfig, ec: Option<EtcdConfig>, url: String, client_tls: Option<ClientTlsConfig>) -> DbResult<Self> {
            let remote = match &cfg.tso_mode {
                TsoMode::Remote { endpoints } if !endpoints.is_empty() => Some(endpoints.clone()), _ => None,
            }; let clock = mk_clock(bootstrap, cfg, ec.filter(|_| remote.is_none()).map(|e| (e, url)), client_tls);
            if let Some(addrs) = remote {
                *clock.current.write() = Some(clock.remote_endpoints(addrs));
            } else if clock.election.is_some() {
                // The previous six-second lease may expire or change hands between
                // a failed claim and discovery. Retry the election, never call our own URL.
                let until = std::time::Instant::now() + Duration::from_secs(8);
                while let Err(err) = clock.discover(None).await {
                    if !matches!(err, DbError::TsoUnavailable(_)) || std::time::Instant::now() >= until {
                        return Err(err);
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
            Ok(clock)
        }
        /// A paused peer can leave its socket open longer than the probe's
        /// deadline. A cancelled allocation never reaches normal rediscovery.
        pub(crate) async fn probe(&self) -> bool {
            let old = self.current.read().clone();
            match tokio::time::timeout(Duration::from_millis(900), self.allocate()).await {
                Ok(result) => result.is_ok(),
                Err(_) => {
                    if self.election.is_some() && let Some(c) = old && !self.stopped.load(Ordering::Acquire) {
                        // discover checks client identity and acquires the etcd
                        // lease. Only a subsequent successful probe restores readiness.
                        let _ = self.discover(Some(&c)).await;
                    }
                    false
                }
            }
        }
        pub async fn allocate(&self) -> DbResult<GlobalTs> {
            let ts = self.allocate_batch(1).await?.0; self.bootstrap.observed_ts.fetch_max(ts.as_u64(), Ordering::Release); Ok(ts)
        }
        pub async fn allocate_batch(&self, n: u32) -> DbResult<(GlobalTs, u32)> {
            let n = n.clamp(1, 65_536); for attempt in 0..2 {
                let cli = self.current.read().clone();
                bail_if!(self.stopped.load(Ordering::Acquire), DbError::TsoUnavailable("router stopped".into())); let Some(c) = cli else {
                    bail_if!(self.uses_external_tso(), DbError::TsoUnavailable("no TSO leader".into()));
                    return Ok((GlobalTs(self.bootstrap.number(Control::Allocate(n, self.cfg.tso_window_ms)).await?), n));
                }; let res = if n == 1 { c.allocate().await.map(|t| (t, 1)) } else { c.allocate_batch(n).await };
                ret_if!(res.is_ok() || self.election.is_none() || attempt > 0, res); self.discover(Some(&c)).await?;
            }
            Err(DbError::TsoUnavailable("no TSO leader".into()))
        }
        pub async fn try_advance_at_least(&self, ts: u64) -> DbResult<()> {
            let cli = self.current.read().clone(); bail_if!(self.stopped.load(Ordering::Acquire), DbError::TsoUnavailable("router stopped".into()));
            let Some(c) = cli else {
                bail_if!(self.uses_external_tso(), DbError::TsoUnavailable("no TSO leader".into()));
                return self.bootstrap.number(Control::Advance(ts, self.cfg.tso_window_ms)).await.map(|_| ());
            }; let res = c.try_advance_at_least(ts).await;
            ret_if!(res.is_ok() || self.election.is_none() || matches!(res, Err(DbError::SemanticError(_))), res); self.discover(Some(&c)).await?;
            bail_if!(self.stopped.load(Ordering::Acquire), DbError::TsoUnavailable("router stopped".into()));
            let cli = self.current.read().clone().ok_or_else(|| DbError::TsoUnavailable("router stopped".into()))?; cli.try_advance_at_least(ts).await
        }
        async fn discover(&self, old: Option<&Arc<TsoBatchClient>>) -> DbResult<()> {
            let mut last = self.elect.lock().await; if let Some(c) = self.current.read().as_ref() {
                if old.is_some_and(|o| !Arc::ptr_eq(o, c)) { return Ok(()); }
                // R6-D4: Never attempt to re-elect over our own healthy, unfenced local TSO leader.
                if old.is_some() && c.local_server().is_some_and(|s| !s.is_fenced()) {
                    return Err(DbError::TsoUnavailable("local TSO leader transient failure".into()));
                }
            }
            if old.is_some() && last.is_some_and(|t| t.elapsed() < Duration::from_millis(250)) {
                return Err(DbError::TsoUnavailable("TSO leader rediscovery throttled".into()));
            }
            let Some((ec, url)) = &self.election else { return Err(DbError::TsoUnavailable("no TSO election".into())); };
            *last = Some(std::time::Instant::now()); let next = match EtcdTsoBackend::connect(ec, url, 6).await {
                Ok(b) => {
                    let bk: Arc<dyn TsoWindowBackend> = if let Some((dr_meta, g)) = self.bootstrap.etcd.as_ref().and_then(|e| e.dr_meta()) {
                        DrBackedTsoBackend::new(
                            b,
                            Arc::new(move |next_ms| {
                                let m = dr_meta.clone();
                                Box::pin(async move {
                                    let _ = m.append_meta_op(g, simpledb_common::dr::DrMetaOp::TsoWindowReserved { window_ms: next_ms }).await?;
                                    Ok(())
                                })
                            }),
                        )
                    } else {
                        b
                    };
                    Arc::new(TsoBatchClient::from_local(TsoServer::start(bk, self.cfg.tso_window_ms).await?, self.cfg.tso_batch_wait_us))
                }
                Err(e) => match EtcdTsoBackend::read_leader_url(ec).await? {
                    Some(addr) if addr != *url => {
                        let norm = addr.trim_end_matches('/');
                        // R6-D4: Reuse existing TsoBatchClient when leader URL has not changed
                        // instead of churning batcher tasks and waking waiters against the same dead URL.
                        if self.current.read().as_ref().and_then(|c| c.remote_endpoint()) == Some(norm) {
                            return Err(DbError::TsoUnavailable(format!("TSO leader {addr} unreachable")));
                        }
                        self.remote(addr)
                    }
                    _ => return Err(e),
                },
            }; let mut cur = self.current.write();
            if self.stopped.load(Ordering::Acquire) { next.shutdown(); return Err(DbError::TsoUnavailable("router stopped".into())); }
            if let Some(prev) = cur.replace(next) { prev.shutdown(); }
            Ok(())
        }
    }
}

#[cfg(test)]
mod outcome_tests {
    use super::*;
    use simpledb_server::internal_dist::wire::TableTarget;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Read the entire RPC before dropping the reply. A connect failure would
    // exercise a different branch and cannot represent a lost commit response.
    async fn rpc(req: DistRpcReq, reject: bool) -> DbError {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let expected = bincode::serialize(&req).unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let mut body = vec![0; expected.len()];
            socket.read_exact(&mut body).await.unwrap();
            assert_eq!(body, expected);
            if reject {
                let error: DbResult<DistRpcResp> = Err(DbError::WriterFenced);
                let reply = bincode::serialize(&error).unwrap();
                let h = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", reply.len());
                socket.write_all(h.as_bytes()).await.unwrap();
                socket.write_all(&reply).await.unwrap();
            }
        });
        let cli = reqwest::Client::builder().no_proxy().http1_only().build().unwrap();
        let result = send_with_timeout(&cli, None, &base, &req, Duration::from_secs(3)).await;
        tokio::time::timeout(Duration::from_secs(3), server).await.unwrap().unwrap();
        result.unwrap_err()
    }

    #[tokio::test]
    async fn commit_reply_loss_is_indeterminate_but_typed_rejection_is_definite() {
        let commit = DistRpcReq::Commit2pc(TableTarget::new("x", "db", "t"), 1, 2, vec![], true);
        assert!(matches!(rpc(commit.clone(), false).await, DbError::CommitOutcomeUnknown(_)));
        assert!(matches!(rpc(commit, true).await, DbError::WriterFenced));
        assert!(matches!(rpc(DistRpcReq::InspectLocks, false).await, DbError::ServerBusy(_)));
    }
}
