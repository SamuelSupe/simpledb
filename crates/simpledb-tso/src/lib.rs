//! SimpleDB v2.0 Global Hybrid Logical Timestamp Oracle (TSO).
pub mod native;
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use simpledb_common::config::ClientTlsConfig;
use simpledb_common::timestamp::{GlobalTs, TSO_MAX_LOGICAL, TSO_MAX_PHYSICAL_MS};
use simpledb_common::{DbError, DbResult, now_unix_ms};
use simpledb_proto::tso_service_client::TsoServiceClient;
use simpledb_proto::{LsEndpoint, TsoBatchReq, TsoBatchResp, attach_internal_token, attach_ls_id, connect_channel, tso_batch_req};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant as TokioInstant, interval, timeout_at};
use tokio_stream::wrappers::ReceiverStream;

pub const MAX_TSO_ADVANCE_SKEW_MS: u64 = 365 * 24 * 60 * 60 * 1_000;
const SAFE_MAX_PHYSICAL_MS: u64 = TSO_MAX_PHYSICAL_MS - 60_000;
macro_rules! ensure { ($c:expr, $e:expr) => { if !$c { return Err($e); } }; }
macro_rules! dto {
    ($($vis:vis struct $n:ident { $($fv:vis $f:ident : $t:ty),* $(,)? })*) => { $(#[derive(Debug, Clone, Serialize, Deserialize)] $vis struct $n { $($fv $f: $t),* })* };
}
macro_rules! fns {
    () => {};
    ($(#[$m:meta])* $vis:vis fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => { $(#[$m])* $vis fn $f($($a)*) $(-> $r)? { $b } fns!($($t)*); };
    ($(#[$m:meta])* $vis:vis async fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => { $(#[$m])* $vis async fn $f($($a)*) $(-> $r)? { $b } fns!($($t)*); };
}
fns! {
    fn unavail(m: impl Into<String>) -> DbError => DbError::TsoUnavailable(m.into());
    fn te(c: &str, e: impl std::fmt::Display) -> DbError => unavail(format!("{c}: {e}"));
}
#[async_trait]
pub trait TsoWindowBackend: Send + Sync {
    async fn load_window_ms(&self) -> DbResult<u64>;
    async fn advance_window_ms(&self, exp: u64, next: u64) -> DbResult<bool>;
    fn shutdown(&self) {}
    fn is_healthy(&self) -> bool { true }
}
#[derive(Debug, Default)]
pub struct MemoryTsoBackend(AtomicU64);
impl MemoryTsoBackend {
    fns! {
        pub fn new(init: u64) -> Arc<Self> => Arc::new(Self(AtomicU64::new(init)));
        pub fn current_window_ms(&self) -> u64 => self.0.load(Ordering::Acquire);
    }
}
#[async_trait]
impl TsoWindowBackend for MemoryTsoBackend {
    async fn load_window_ms(&self) -> DbResult<u64> { Ok(self.current_window_ms()) }
    async fn advance_window_ms(&self, e: u64, n: u64) -> DbResult<bool> { Ok(self.0.compare_exchange(e, n, Ordering::AcqRel, Ordering::Acquire).is_ok()) }
}
#[cfg(feature = "etcd")]
use etcd_client::{Compare, CompareOp, LeaseKeepAliveStream, LeaseKeeper, PutOptions, Txn, TxnOp};
#[cfg(feature = "etcd")]
use simpledb_common::{config::EtcdConfig, etcd::Members};
#[cfg(feature = "etcd")]
struct EtcdLease(i64, Arc<AtomicBool>, Instant, Arc<AtomicU64>, watch::Sender<bool>);
#[cfg(feature = "etcd")]
pub struct EtcdTsoBackend(Members, String, String, EtcdLease);
#[cfg(feature = "etcd")]
impl EtcdTsoBackend {
    fns! {
        fn key(cfg: &EtcdConfig, leaf: &str) -> String => format!("{}/_global/tso/{leaf}", cfg.prefix.trim_end_matches('/'));
        async fn run_txn(m: &Members, t: Txn, op: &str) -> DbResult<bool> => Ok(m.active().txn(t).await.map_err(|e| te(op, e))?.succeeded());
        async fn get_bytes(m: &Members, k: impl Into<Vec<u8>>, op: &str) -> DbResult<Option<Vec<u8>>> => Ok(m.active().get(k, None).await.map_err(|e| te(op, e))?.kvs().first().map(|kv| kv.value().to_vec()));
        pub async fn read_leader_url(cfg: &EtcdConfig) -> DbResult<Option<String>> => { let m = Members::connect(cfg, "tso/leader").await?; Ok(Self::get_bytes(&m, Self::key(cfg, "leader"), "leader").await?.and_then(|v| String::from_utf8(v).ok())) };
    }
    pub async fn connect(cfg: &EtcdConfig, url: &str, ttl: i64) -> DbResult<Arc<Self>> {
        use tokio::time::{sleep, timeout};
        let client = Members::connect(cfg, "tso/leader").await?;
        let (wk, lk, started, mut cli) = (Self::key(cfg, "window"), Self::key(cfg, "leader"), Instant::now(), client.active());
        let grant = cli.lease_grant(ttl.max(3), None).await.map_err(|e| te("lease", e))?;
        let (lid, granted_ttl_ms) = (grant.id(), (grant.ttl().max(0) as u64).saturating_mul(1000));
        if granted_ttl_ms < 1000 { let _ = cli.lease_revoke(lid).await; return Err(unavail("etcd granted invalid TSO lease TTL")); }
        let claim = Txn::new().when([Compare::create_revision(lk.as_str(), CompareOp::Equal, 0)]).and_then([TxnOp::put(lk.as_str(), url.as_bytes().to_vec(), Some(PutOptions::new().with_lease(lid)))]);
        if !Self::run_txn(&client, claim, "claim").await? { let _ = cli.lease_revoke(lid).await; return Err(unavail("another TSO leader holds lease")); }
        let (stx, mut srx) = watch::channel(false); let max_ttl_ms = ((ttl.max(3) as u64).saturating_mul(1000)).min(granted_ttl_ms);
        let safe_window = move |secs: i64| -> Option<u64> { (secs > 0).then(|| (secs as u64).saturating_mul(1000).min(max_ttl_ms).saturating_mul(8) / 10) };
        let win = max_ttl_ms.saturating_mul(8) / 10; let (lost, valid) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU64::new(win)));
        let (dl, m, lost_bg, iv) = (valid.clone(), client.clone(), lost.clone(), Duration::from_millis((win / 4).max(100))); tokio::spawn(async move {
            let (mut wait, mut st): (_, Option<(LeaseKeeper, LeaseKeepAliveStream)>) = (Duration::ZERO, None); loop {
                tokio::select! { _ = srx.changed() => break, _ = sleep(wait) => {} }
                let (sent, prev) = (started.elapsed().as_millis() as u64, dl.load(Ordering::Acquire)); if sent >= prev { break; }
                enum KaRes { Ok(u64), Transient, Dead }
                // Phase F1: Never extend `dl` on opening a fresh keepalive stream without receiving
                // an actual server response with `r.id() == lid` and `r.ttl() > 0`.
                let res = if let Some((k, rs)) = &mut st {
                    match timeout(iv, async { k.keep_alive().await?; rs.message().await }).await {
                        Ok(Ok(Some(r))) => match safe_window(r.ttl()) { Some(w) if r.id() == lid => KaRes::Ok(w), _ => KaRes::Dead },
                        Ok(Err(etcd_client::Error::LeaseKeepAliveError(_))) => KaRes::Dead, _ => KaRes::Transient,
                    }
                } else {
                    match timeout(iv, async {
                        let (mut k, mut rs) = m.active().lease_keep_alive(lid).await?;
                        if k.id() != lid { return Ok::<_, etcd_client::Error>(None); }
                        k.keep_alive().await?;
                        let msg = rs.message().await?;
                        Ok(Some((k, rs, msg)))
                    }).await {
                        Ok(Ok(Some((k, rs, Some(r))))) => match safe_window(r.ttl()) {
                            Some(w) if r.id() == lid => { st = Some((k, rs)); KaRes::Ok(w) }
                            _ => KaRes::Dead,
                        },
                        Ok(Ok(None)) | Ok(Err(etcd_client::Error::LeaseKeepAliveError(_))) => KaRes::Dead,
                        _ => KaRes::Transient,
                    }
                }; if started.elapsed().as_millis() >= prev as u128 { break; }
                match res {
                    KaRes::Ok(grant_win) => {
                        let next = sent.saturating_add(grant_win);
                        dl.store(next, Ordering::Release);
                        wait = iv;
                    }
                    KaRes::Dead => break, KaRes::Transient => (st, wait) = (None, Duration::from_millis(100)),
                }
            }
            lost_bg.store(true, Ordering::Release); let _ = m.active().lease_revoke(lid).await;
        }); Ok(Arc::new(Self(client, wk, lk, EtcdLease(lid, lost, started, valid, stx))))
    }
}
#[cfg(feature = "etcd")]
#[async_trait]
impl TsoWindowBackend for EtcdTsoBackend {
    fn shutdown(&self) { self.3.1.store(true, Ordering::Release); let _ = self.3.4.send(true); }
    fn is_healthy(&self) -> bool { !self.3.1.load(Ordering::Acquire) && self.3.2.elapsed().as_millis() < self.3.3.load(Ordering::Acquire) as u128 }
    async fn load_window_ms(&self) -> DbResult<u64> {
        let Some(v) = Self::get_bytes(&self.0, self.1.as_str(), "win").await? else { return Ok(0); };
        std::str::from_utf8(&v).ok().and_then(|s| s.parse().ok()).ok_or_else(|| DbError::Corruption("bad TSO window".into()))
    }
    async fn advance_window_ms(&self, exp: u64, next: u64) -> DbResult<bool> {
        let wk = self.1.as_str();
        let cmp = if exp == 0 { Compare::create_revision(wk, CompareOp::Equal, 0) } else { Compare::value(wk, CompareOp::Equal, exp.to_string()) };
        Self::run_txn(&self.0, Txn::new().when([Compare::lease(self.2.as_str(), CompareOp::Equal, self.3.0), cmp]).and_then([TxnOp::put(wk, next.to_string(), None)]), "adv").await
    }
}

pub trait ClockSource: Send + Sync { fn now_ms(&self) -> u64; }

/// Callback invoked before advancing the TSO window so DR control-plane persistence
/// (`DrMetaOp::TsoWindowReserved`) can durably record the upper bound in S3 before issuing timestamps.
pub type TsoWindowReserveHook = Arc<
    dyn Fn(u64) -> std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<()>> + Send>>
        + Send
        + Sync,
>;

/// Wraps any [`TsoWindowBackend`] and durably invokes `on_reserve(next_window_ms)` BEFORE
/// advancing the underlying window. Guarantees strictly monotonic TSO across total etcd loss.
pub struct DrBackedTsoBackend {
    inner: Arc<dyn TsoWindowBackend>,
    on_reserve: TsoWindowReserveHook,
}

impl DrBackedTsoBackend {
    pub fn new(inner: Arc<dyn TsoWindowBackend>, on_reserve: TsoWindowReserveHook) -> Arc<Self> {
        Arc::new(Self { inner, on_reserve })
    }
}

#[async_trait]
impl TsoWindowBackend for DrBackedTsoBackend {
    async fn load_window_ms(&self) -> DbResult<u64> { self.inner.load_window_ms().await }
    async fn advance_window_ms(&self, expected_ms: u64, next_ms: u64) -> DbResult<bool> {
        (self.on_reserve)(next_ms).await?;
        self.inner.advance_window_ms(expected_ms, next_ms).await
    }
    fn is_healthy(&self) -> bool { self.inner.is_healthy() }
    fn shutdown(&self) { self.inner.shutdown(); }
}
#[derive(Debug, Default)]
pub struct SystemClock;
impl ClockSource for SystemClock { fns! { fn now_ms(&self) -> u64 => now_unix_ms(); } }

struct TsoState(u64, u32, u64, GlobalTs);
struct TsoCfg(Arc<dyn TsoWindowBackend>, Arc<dyn ClockSource>, u64);
type AsyncLock = tokio::sync::Mutex<()>;
pub struct TsoServer(TsoCfg, Mutex<TsoState>, AtomicBool, AsyncLock, watch::Sender<bool>);
dto! {
    pub struct TsoAllocRequest { pub count: u32 }
    pub struct TsoAllocResponse { pub first_ts: u64, pub count: u32 }
    pub struct TsoAdvanceRequest { pub min_ts: u64 }
}

impl TsoServer {
    fns! {
        pub async fn start(backend: Arc<dyn TsoWindowBackend>, window_ms: u64) -> DbResult<Arc<Self>> => Self::start_with_clock(backend, Arc::new(SystemClock), window_ms).await;
        pub fn is_fenced(&self) -> bool => self.2.load(Ordering::Acquire) || !self.0.0.is_healthy();
        pub fn shutdown(&self) => { self.2.store(true, Ordering::Release); self.0.0.shutdown(); let _ = self.4.send(true); };
        pub fn peek_latest(&self) -> GlobalTs => { let g = self.1.lock(); GlobalTs::compose(g.0, g.1).max(g.3) };
        pub async fn allocate_one(&self) -> DbResult<GlobalTs> => Ok(self.allocate_batch(1).await?.0);
        pub fn advance_at_least(&self, ts: GlobalTs) => { let _ = self.record_floor(ts, true); };
        pub fn try_advance_at_least(&self, ts: GlobalTs) -> DbResult<()> => { ensure!(self.record_floor(ts, false)?.is_none(), unavail("TSO floor requires window extension")); Ok(()) };
        pub async fn advance_durable(&self, ts: GlobalTs) -> DbResult<()> => { if let Some(p) = self.record_floor(ts, false)? { self.extend_window(p).await?; self.try_advance_at_least(ts)?; } Ok(()) };
    }
    fn record_floor(&self, ts: GlobalTs, defer: bool) -> DbResult<Option<u64>> {
        let (fp, now, mut g) = (ts.physical_ms(), self.0.1.now_ms(), self.1.lock()); ensure!(!self.is_fenced(), unavail("TSO fenced"));
        let cap = now.max(g.0).saturating_add(MAX_TSO_ADVANCE_SKEW_MS).min(SAFE_MAX_PHYSICAL_MS);
        let next_phys = if ((ts.logical() + 1) & !1) < TSO_MAX_LOGICAL - 2 { fp } else { fp.saturating_add(1) };
        ensure!(next_phys <= cap, DbError::SemanticError(format!("TSO advance physical_ms {next_phys} exceeds safe bound {cap}")));
        let need = Self::apply_floor(&mut g, ts); if need.is_none() || defer { g.3 = g.3.max(ts); }
        Ok(need)
    }
    fn apply_floor(g: &mut TsoState, ts: GlobalTs) -> Option<u64> {
        if ts <= GlobalTs::compose(g.0, g.1) { return None; }
        let (fp, fl) = (ts.physical_ms(), (ts.logical() + 1) & !1); let (np, nl) = if fl < TSO_MAX_LOGICAL - 2 { (fp, fl) } else { (fp + 1, 0) };
        if np >= g.2 { return Some(np); }
        (g.0, g.1) = (np, nl); None
    }
    pub async fn start_with_clock(backend: Arc<dyn TsoWindowBackend>, clock: Arc<dyn ClockSource>, window_ms: u64) -> DbResult<Arc<Self>> {
        let (win_ms, prev) = (window_ms.max(500), backend.load_window_ms().await?); let phys = clock.now_ms().max(1).max(prev.saturating_add(1));
        let win = phys.saturating_add(win_ms).min(TSO_MAX_PHYSICAL_MS); ensure!(phys < win, unavail("TSO physical window exhausted"));
        ensure!(backend.advance_window_ms(prev, win).await?, unavail("TSO CAS failed")); let (stop, mut srx) = watch::channel(false);
        let srv = Arc::new(Self(TsoCfg(backend, clock, win_ms), Mutex::new(TsoState(phys, 0, win, GlobalTs::ZERO)), AtomicBool::new(false), AsyncLock::new(()), stop));
        let (weak, mut tk) = (Arc::downgrade(&srv), interval(Duration::from_millis((win_ms / 3).clamp(100, 1_000)))); tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = srx.changed() => break,
                    _ = tk.tick() => match weak.upgrade() { Some(s) if !s.is_fenced() => { let _ = s.extend_window(0).await; } _ => break }
                }
            }
        }); Ok(srv)
    }
    async fn extend_window(&self, min_p: u64) -> DbResult<()> {
        let _rl = self.3.lock().await; ensure!(!self.is_fenced(), unavail("TSO fenced"));
        let (cur_p, prev_w) = { let g = self.1.lock(); (g.0.max(g.3.physical_ms()), g.2) }; let now = self.0.1.now_ms().max(cur_p).max(min_p);
        ensure!(now <= SAFE_MAX_PHYSICAL_MS, unavail("TSO physical clock limit reached"));
        if prev_w > min_p && prev_w.saturating_sub(now) > self.0.2 / 2 { return Ok(()); }
        let target = now.saturating_add(self.0.2).max(prev_w.saturating_add(1)).min(TSO_MAX_PHYSICAL_MS);
        ensure!(target > prev_w, unavail("TSO physical window exhausted")); match self.0.0.advance_window_ms(prev_w, target).await {
            Ok(true) => {}
            Ok(false) => { self.shutdown(); return Err(unavail("TSO lost window")); }
            Err(e @ (DbError::WriterFenced | DbError::ReadOnly)) => { self.shutdown(); return Err(e); }
            Err(e) => return Err(e),
        }
        let mut g = self.1.lock(); g.2 = g.2.max(target); Ok(())
    }
    fn try_alloc_from_state(g: &mut TsoState, now: u64, count: u32) -> Result<(GlobalTs, u32), u64> {
        let floor = g.3;
        if let Some(mp) = Self::apply_floor(g, floor) { return Err(mp); }
        if now > g.0 && now < g.2 { (g.0, g.1) = (now, 0); }
        let (span, max_e, base) = ((count as u64) * 2, (TSO_MAX_LOGICAL & !1) as u64, (g.1 as u64 + 1) & !1);
        if base + span <= max_e && g.0 < g.2 {
            g.1 = (base + span) as u32;
            return Ok((GlobalTs::compose(g.0, (base + 2) as u32), count));
        }
        if g.0.saturating_add(1) < g.2 {
            (g.0, g.1) = (g.0.saturating_add(1), span as u32);
            return Ok((GlobalTs::compose(g.0, 2), count));
        }
        Err(g.0.saturating_add(2))
    }
    pub fn try_allocate_batch_fast(&self, count: u32) -> Option<DbResult<(GlobalTs, u32)>> {
        if self.is_fenced() { return Some(Err(unavail("TSO fenced"))); }
        let mut g = self.1.lock();
        Self::try_alloc_from_state(&mut g, self.0.1.now_ms(), count.clamp(1, 65_536)).ok().map(Ok)
    }
    pub async fn allocate_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> {
        let count = count.clamp(1, 65_536);
        for _ in 0..4 {
            ensure!(!self.is_fenced(), unavail("TSO fenced"));
            let mp = {
                let mut g = self.1.lock();
                match Self::try_alloc_from_state(&mut g, self.0.1.now_ms(), count) {
                    Ok(res) => return Ok(res),
                    Err(mp) => mp,
                }
            };
            self.extend_window(mp).await?;
        }
        Err(unavail("TSO window extend failed"))
    }
}
impl Drop for TsoServer { fns! { fn drop(&mut self) => { let _ = self.4.send(true); }; } }

struct AdvFlightGuard(Arc<(AtomicU64, AtomicBool)>, bool);
impl AdvFlightGuard {
    fn release(&mut self) { if self.1 { self.1 = false; self.0.1.store(false, Ordering::SeqCst); } }
    fn try_reacquire(&mut self) -> bool { if !self.0.1.swap(true, Ordering::SeqCst) { self.1 = true; true } else { false } }
}
impl Drop for AdvFlightGuard { fn drop(&mut self) { self.release(); } }
type PendingTsoMap = Arc<Mutex<HashMap<u64, oneshot::Sender<DbResult<TsoBatchResp>>>>>;
struct GrpcTsoConn { endpoint: String, req_tx: mpsc::Sender<TsoBatchReq>, pending: PendingTsoMap, next_id: AtomicU64, alive: Arc<AtomicBool> }

impl GrpcTsoConn {
    async fn connect(endpoint: String, token: Option<&str>, ctls: Option<&ClientTlsConfig>) -> DbResult<Arc<Self>> {
        let ep = LsEndpoint::parse(&endpoint);
        let ch = tokio::time::timeout(Duration::from_secs(3), connect_channel(&ep.origin, ctls)).await.map_err(|_| unavail(format!("tso gRPC connect timeout {endpoint}")))??;
        let (req_tx, req_rx) = mpsc::channel::<TsoBatchReq>(256); let mut req = tonic::Request::new(ReceiverStream::new(req_rx));
        attach_internal_token(&mut req, token); attach_ls_id(&mut req, ep.ls_id.as_deref()); simpledb_proto::attach_wire_version(&mut req);
        let mut inbound = tokio::time::timeout(Duration::from_secs(3), TsoServiceClient::new(ch).stream_tso(req))
            .await.map_err(|_| unavail(format!("tso gRPC stream timeout {endpoint}")))?
            .map_err(|st| unavail(format!("tso gRPC stream error: {st}")))?.into_inner();
        let (pending, alive): (PendingTsoMap, _) = (Arc::new(Mutex::new(HashMap::new())), Arc::new(AtomicBool::new(true)));
        let (p_bg, a_bg) = (pending.clone(), alive.clone()); tokio::spawn(async move {
            while let Ok(Some(msg)) = inbound.message().await { if let Some(tx) = p_bg.lock().remove(&msg.req_id) { let _ = tx.send(Ok(msg)); } }
            a_bg.store(false, Ordering::Release); for (_, tx) in p_bg.lock().drain() { let _ = tx.send(Err(unavail("tso gRPC stream closed"))); }
        }); Ok(Arc::new(Self { endpoint, req_tx, pending, next_id: AtomicU64::new(1), alive }))
    }
    async fn call(&self, op: tso_batch_req::Op) -> DbResult<TsoBatchResp> {
        ensure!(self.alive.load(Ordering::Acquire), unavail("tso gRPC stream disconnected"));
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed); let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(req_id, tx); if self.req_tx.send(TsoBatchReq { req_id, op: Some(op) }).await.is_err() {
            self.pending.lock().remove(&req_id); self.alive.store(false, Ordering::Release); return Err(unavail("tso gRPC send failed"));
        }
        match tokio::time::timeout(Duration::from_secs(5), rx).await {
            Ok(Ok(res)) => res, Ok(Err(_)) => Err(unavail("tso gRPC response dropped")),
            Err(_) => { self.pending.lock().remove(&req_id); Err(unavail("tso gRPC call timed out")) }
        }
    }
}
/// Per remote timestamp client, reset when the elected endpoint is replaced.
#[derive(Default)]
pub struct TsoBatchMetrics {
    pub alloc_calls: AtomicU64,
    pub alloc_requests: AtomicU64,
    pub alloc_collect_us: AtomicU64,
    pub alloc_rpc_us: AtomicU64,
    pub advance_calls: AtomicU64,
    pub advance_requests: AtomicU64,
    pub advance_collect_us: AtomicU64,
    pub advance_rpc_us: AtomicU64,
}
#[derive(Clone)]
struct RemoteTso {
    timing: Arc<TsoBatchMetrics>,
    client: reqwest::Client, endpoints: Arc<Vec<String>>, active_idx: Arc<AtomicUsize>,
    token: Option<String>, client_tls: Option<ClientTlsConfig>, bg_adv: Arc<(AtomicU64, AtomicBool)>,
    grpc_conn: Arc<parking_lot::RwLock<Option<Arc<GrpcTsoConn>>>>,
    grpc_connect_mu: Arc<tokio::sync::Mutex<()>>,
    grpc_skip_until: Arc<Mutex<HashMap<String, Instant>>>,
}
impl RemoteTso {
    fn new(client: reqwest::Client, endpoints: Vec<String>, token: Option<String>, client_tls: Option<ClientTlsConfig>) -> Self {
        let mut norm: Vec<String> = endpoints.into_iter().map(|e| e.trim_end_matches('/').to_owned()).filter(|e| !e.is_empty()).collect();
        if norm.is_empty() { norm.push(String::new()); }
        Self {
            timing: Arc::default(), client, endpoints: Arc::new(norm), active_idx: Arc::new(AtomicUsize::new(0)), token, client_tls,
            bg_adv: Arc::default(), grpc_conn: Arc::new(parking_lot::RwLock::new(None)),
            grpc_connect_mu: Arc::new(tokio::sync::Mutex::new(())), grpc_skip_until: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    fn primary_endpoint(&self) -> &str { self.endpoints[self.active_idx.load(Ordering::Relaxed) % self.endpoints.len()].as_str() }
    async fn try_grpc_call(&self, op: tso_batch_req::Op) -> Option<DbResult<TsoBatchResp>> {
        let ep = self.primary_endpoint().to_owned();
        if ep.is_empty() || self.grpc_skip_until.lock().get(&ep).is_some_and(|u| Instant::now() < *u) { return None; }
        let conn = if let Some(c) = self.grpc_conn.read().as_ref().filter(|c| c.endpoint == ep && c.alive.load(Ordering::Acquire)) {
            c.clone()
        } else {
            let _cg = self.grpc_connect_mu.lock().await;
            if let Some(c) = self.grpc_conn.read().as_ref().filter(|c| c.endpoint == ep && c.alive.load(Ordering::Acquire)) {
                c.clone()
            } else {
                match GrpcTsoConn::connect(ep.clone(), self.token.as_deref(), self.client_tls.as_ref()).await {
                    Ok(c) => { *self.grpc_conn.write() = Some(c.clone()); c }
                    Err(_) => { *self.grpc_conn.write() = None; self.grpc_skip_until.lock().insert(ep, Instant::now() + Duration::from_secs(10)); return None; }
                }
            }
        }; match conn.call(op).await {
            Ok(resp) if resp.error.is_empty() => Some(Ok(resp)), Ok(resp) if resp.error_code == 400 => Some(Err(DbError::SemanticError(resp.error))),
            Ok(resp) => Some(Err(unavail(resp.error))),
            Err(_) => { *self.grpc_conn.write() = None; self.grpc_skip_until.lock().insert(ep, Instant::now() + Duration::from_secs(5)); None }
        }
    }
    async fn post_failover(&self, path: &str, body: &impl Serialize, op: &str) -> DbResult<reqwest::Response> {
        let (n, start, mut last_err) = (self.endpoints.len(), self.active_idx.load(Ordering::Relaxed) % self.endpoints.len(), None);
        for step in 0..n {
            let idx = (start + step) % n; let r = self.client.post(format!("{}{path}", self.endpoints[idx])).json(body);
            match self.token.as_deref().into_iter().fold(r, |r, t| r.bearer_auth(t)).send().await.map_err(|e| te(op, e)) {
                Ok(resp) => {
                    let st = resp.status(); if st.is_success() || st == reqwest::StatusCode::BAD_REQUEST || step + 1 == n {
                        if st.is_success() && step > 0 { self.active_idx.store(idx, Ordering::Relaxed); }
                        return Ok(resp);
                    }
                    last_err = Some(unavail(format!("tso {op} http {st}")));
                }
                Err(e) if step + 1 == n => return Err(e), Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| unavail("no TSO endpoints")))
    }
    async fn alloc(&self, count: u32) -> DbResult<(GlobalTs, u32)> {
        if let Some(Ok(b)) = self.try_grpc_call(tso_batch_req::Op::AllocCount(count)).await && b.count >= count { return Ok((GlobalTs(b.ts), b.count)); }
        let r = self.post_failover("/internal/tso/alloc", &TsoAllocRequest { count }, "rpc").await?;
        ensure!(r.status().is_success(), unavail(format!("tso http {}", r.status())));
        let b: TsoAllocResponse = r.json().await.map_err(|e| te("dec", e))?; ensure!(b.count >= count, unavail(format!("short {}/{count}", b.count)));
        Ok((GlobalTs(b.first_ts), b.count))
    }
    async fn advance(&self, min_ts: u64) -> DbResult<()> {
        if let Some(res) = self.try_grpc_call(tso_batch_req::Op::AdvanceMinTs(min_ts)).await {
            match res { Ok(_) => return Ok(()), Err(e @ DbError::SemanticError(_)) => return Err(e), Err(_) => {} }
        }
        let st = self.post_failover("/internal/tso/advance", &TsoAdvanceRequest { min_ts }, "adv").await?.status();
        if st.is_success() { Ok(()) } else if st == reqwest::StatusCode::BAD_REQUEST { Err(DbError::SemanticError(format!("remote tso advance rejected ({st})"))) } else { Err(unavail(format!("remote tso advance unavailable ({st})"))) }
    }
    fn advance_bg(&self, ts: u64) {
        if ts == 0 { return; }
        self.bg_adv.0.fetch_max(ts, Ordering::SeqCst); if self.bg_adv.1.swap(true, Ordering::SeqCst) { return; }
        let r = self.clone(); tokio::spawn(async move {
            let (mut fg, mut sent) = (AdvFlightGuard(r.bg_adv.clone(), true), 0u64); loop {
                let target = r.bg_adv.0.load(Ordering::SeqCst); if target > sent { sent = target; if r.advance(target).await.is_err() { break; } }
                else { fg.release(); if r.bg_adv.0.load(Ordering::SeqCst) > sent && fg.try_reacquire() { continue; } break; }
            }
        });
    }
}

#[derive(Clone, Copy)]
enum Collection {
    Ready,
    YieldOnce,
    Timed(Duration),
    Legacy(Duration),
}
impl Collection {
    fn policy(name: &str, wait_us: u64) -> Self {
        if wait_us == 0 { return Self::Ready; }
        match std::env::var(name).as_deref() {
            Ok("ready") => Self::Ready,
            Ok("timed") => Self::Timed(Duration::from_micros(wait_us)),
            Ok("legacy") => Self::Legacy(Duration::from_micros(wait_us)),
            _ => Self::YieldOnce,
        }
    }
}

// Sub-millisecond empty receives can wait an entire timer tick. Reuse work
// already scheduled on this runtime, without allocating speculative timestamps.
async fn drain_batch<T>(rx: &mut mpsc::Receiver<T>, ws: &mut Vec<T>, min_batch: usize, policy: Collection) {
    while ws.len() < 256 && let Ok(w) = rx.try_recv() { ws.push(w); }
    if ws.len() >= min_batch { return; }
    match policy {
        Collection::Ready => {}
        Collection::YieldOnce => {
            tokio::task::yield_now().await;
            while ws.len() < 256 && let Ok(w) = rx.try_recv() { ws.push(w); }
        }
        Collection::Legacy(linger) | Collection::Timed(linger) => {
            let target = if matches!(policy, Collection::Timed(_)) { min_batch } else { 256 };
            let dl = TokioInstant::now() + linger;
            while ws.len() < target && let Ok(Some(w)) = timeout_at(dl, rx.recv()).await { ws.push(w); }
        }
    }
}
#[derive(Clone)]
enum TsoMode {
    Local(Arc<TsoServer>),
    Remote { alloc_tx: mpsc::Sender<oneshot::Sender<DbResult<GlobalTs>>>, adv_tx: mpsc::Sender<(u64, oneshot::Sender<DbResult<()>>)>, confirmed_floor: Arc<AtomicU64>, remote: RemoteTso },
}
#[derive(Clone)]
pub struct TsoBatchClient(TsoMode);
impl TsoBatchClient {
    pub fn remote_metrics(&self) -> Option<Arc<TsoBatchMetrics>> {
        if let TsoMode::Remote { remote, .. } = &self.0 { Some(remote.timing.clone()) } else { None }
    }
    fns! {
        pub fn from_local(server: Arc<TsoServer>, _wait_us: u64) -> Self => Self(TsoMode::Local(server));
        pub fn local_server(&self) -> Option<&Arc<TsoServer>> => if let TsoMode::Local(s) = &self.0 { Some(s) } else { None };
        pub fn remote_endpoint(&self) -> Option<&str> => if let TsoMode::Remote { remote, .. } = &self.0 { Some(remote.primary_endpoint()) } else { None };
        pub fn shutdown(&self) => if let TsoMode::Local(s) = &self.0 { s.shutdown(); };
        pub fn advance_at_least(&self, ts: u64) => match &self.0 { TsoMode::Local(s) => s.advance_at_least(GlobalTs(ts)), TsoMode::Remote { remote, .. } => remote.advance_bg(ts) };
        pub async fn allocate_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> => { let c = count.clamp(1, 65_536); match &self.0 { TsoMode::Local(s) => s.allocate_batch(c).await, TsoMode::Remote { remote, .. } => remote.alloc(c).await } };
        pub async fn allocate(&self) -> DbResult<GlobalTs> => match &self.0 {
            TsoMode::Local(s) => s.allocate_one().await,
            TsoMode::Remote { alloc_tx, .. } => { let (otx, orx) = oneshot::channel(); alloc_tx.send(otx).await.map_err(|_| unavail("batcher closed"))?; orx.await.map_err(|_| unavail("waiter dropped"))? }
        };
        pub async fn try_advance_at_least(&self, ts: u64) -> DbResult<()> => match &self.0 {
            TsoMode::Local(s) => s.advance_durable(GlobalTs(ts)).await, TsoMode::Remote { adv_tx, confirmed_floor, .. } => {
                if ts == 0 || confirmed_floor.load(Ordering::Acquire) >= ts { return Ok(()); }
                let (otx, orx) = oneshot::channel(); adv_tx.send((ts, otx)).await.map_err(|_| unavail("advance batcher closed"))?;
                orx.await.map_err(|_| unavail("advance waiter dropped"))?
            }
        };
        pub fn from_remote(client: reqwest::Client, endpoint: impl Into<String>, token: Option<String>, wait_us: u64) -> Self => Self::from_remote_endpoints(client, vec![endpoint.into()], token, wait_us);
        pub fn from_remote_endpoints(client: reqwest::Client, endpoints: Vec<String>, token: Option<String>, wait_us: u64) -> Self => Self::from_remote_endpoints_with_tls(client, endpoints, token, None, wait_us);
    }
    pub fn from_remote_endpoints_with_tls(client: reqwest::Client, endpoints: Vec<String>, token: Option<String>, client_tls: Option<ClientTlsConfig>, wait_us: u64) -> Self {
        let r = RemoteTso::new(client, endpoints, token, client_tls);
        let (alloc_tx, mut alloc_rx) = mpsc::channel::<oneshot::Sender<DbResult<GlobalTs>>>(4096);
        let (adv_tx, mut adv_rx) = mpsc::channel::<(u64, oneshot::Sender<DbResult<()>>)>(4096); let confirmed_floor = Arc::new(AtomicU64::new(0));
        let (bg_alloc, alloc_sem, alloc_floor, linger) = (r.clone(), Arc::new(Semaphore::new(4)), confirmed_floor.clone(), Collection::policy("SIMPLEDB_TSO_ALLOC_BATCH", wait_us.min(1_000)));
        tokio::spawn(async move {
            while let Some(first) = alloc_rx.recv().await {
                let started = Instant::now();
                let Ok(permit) = alloc_sem.clone().acquire_owned().await else { break; }; let mut ws = Vec::with_capacity(256);
                ws.push(first); drain_batch(&mut alloc_rx, &mut ws, 64, linger).await;
                bg_alloc.timing.alloc_collect_us.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                bg_alloc.timing.alloc_requests.fetch_add(ws.len() as u64, Ordering::Relaxed);
                let (bg, fl) = (bg_alloc.clone(), alloc_floor.clone()); tokio::spawn(async move {
                    let _permit = permit; let cnt = ws.len() as u32;
                    let started = Instant::now();
                    let res = bg.alloc(cnt).await.map(|(ts, _)| ts);
                    bg.timing.alloc_calls.fetch_add(1, Ordering::Relaxed);
                    bg.timing.alloc_rpc_us.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                    if let Ok(base_ts) = res { fl.fetch_max(base_ts.saturating_add_logical(cnt.saturating_sub(1) * 2).as_u64() | 1, Ordering::Release); }
                    for (i, w) in ws.into_iter().enumerate() { let _ = w.send(res.clone().map(|t| t.saturating_add_logical((i as u32) * 2))); }
                });
            }
        }); let (bg_adv, adv_sem, floor_bg, adv_linger) = (r.clone(), Arc::new(Semaphore::new(4)), confirmed_floor.clone(), Collection::policy("SIMPLEDB_TSO_ADVANCE_BATCH", wait_us.min(500)));
        tokio::spawn(async move {
            while let Some(first) = adv_rx.recv().await {
                let started = Instant::now();
                let Ok(permit) = adv_sem.clone().acquire_owned().await else { break; };
                let mut ws = Vec::with_capacity(256);
                ws.push(first); drain_batch(&mut adv_rx, &mut ws, 32, adv_linger).await;
                bg_adv.timing.advance_collect_us.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                bg_adv.timing.advance_requests.fetch_add(ws.len() as u64, Ordering::Relaxed);
                let max_ts = ws.iter().map(|(ts, _)| *ts).max().unwrap_or(0);
                if floor_bg.load(Ordering::Acquire) >= max_ts {
                    drop(permit);
                    for (_, tx) in ws { let _ = tx.send(Ok(())); }
                    continue;
                }
                let (bg, fl) = (bg_adv.clone(), floor_bg.clone());
                tokio::spawn(async move {
                    let _permit = permit;
                    let started = Instant::now();
                    let result = bg.advance(max_ts).await;
                    bg.timing.advance_calls.fetch_add(1, Ordering::Relaxed);
                    bg.timing.advance_rpc_us.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                    match result {
                        Ok(()) => { fl.fetch_max(max_ts, Ordering::Release); for (_, tx) in ws { let _ = tx.send(Ok(())); } }
                        Err(DbError::SemanticError(_)) if ws.len() > 1 => {
                            for (ts, tx) in ws {
                                let res = if fl.load(Ordering::Acquire) >= ts { Ok(()) } else { bg.advance(ts).await.inspect(|()| { fl.fetch_max(ts, Ordering::Release); }) };
                                let _ = tx.send(res);
                            }
                        }
                        Err(e) => { for (_, tx) in ws { let _ = tx.send(Err(e.clone())); } }
                    }
                });
            }
        }); Self(TsoMode::Remote { alloc_tx, adv_tx, confirmed_floor, remote: r })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct FixedClock(u64);
    impl ClockSource for FixedClock { fn now_ms(&self) -> u64 { self.0 } }
    #[tokio::test]
    async fn r2_tso_advance_logical_rollover_boundary_does_not_poison_floor() {
        let tso = TsoServer::start_with_clock(MemoryTsoBackend::new(SAFE_MAX_PHYSICAL_MS - 1_000), Arc::new(FixedClock(SAFE_MAX_PHYSICAL_MS - 10)), 500).await.unwrap();
        let boundary = GlobalTs::compose(SAFE_MAX_PHYSICAL_MS, TSO_MAX_LOGICAL - 2);
        assert!(matches!(tso.try_advance_at_least(boundary), Err(DbError::SemanticError(_)))); assert!(tso.1.lock().3 < boundary);
        assert!(tso.allocate_one().await.unwrap().physical_ms() <= SAFE_MAX_PHYSICAL_MS);
    }
    #[test]
    fn timestamp_collection_needs_no_timer_and_keeps_the_tail() {
        tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
            let (tx, mut rx) = mpsc::channel(300);
            let mut batch = vec![0];
            // No following sender and no timer drive are needed for the normal policy.
            drain_batch(&mut rx, &mut batch, 64, Collection::YieldOnce).await;
            assert_eq!(batch, [0]);
            for i in 1..=280 { tx.try_send(i).unwrap(); }
            drain_batch(&mut rx, &mut batch, 64, Collection::Ready).await;
            assert_eq!(batch, (0..256).collect::<Vec<_>>());
            batch.clear();
            drain_batch(&mut rx, &mut batch, 32, Collection::YieldOnce).await;
            assert_eq!(batch, (256..=280).collect::<Vec<_>>());
        });
    }
    #[tokio::test]
    async fn phase0_remote_tso_batches_advance_isolates_errors_and_fails_over() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        let adv_hits = Arc::new(AtomicU64::new(0));
        let (good_l, bad_l) = (TcpListener::bind("127.0.0.1:0").await.unwrap(), TcpListener::bind("127.0.0.1:0").await.unwrap());
        let (good_addr, bad_addr) = (format!("http://{}", good_l.local_addr().unwrap()), format!("http://{}", bad_l.local_addr().unwrap()));
        let bad_srv = tokio::spawn(async move {
            while let Ok((mut s, _)) = bad_l.accept().await {
                tokio::spawn(async move { let mut b = [0u8; 2048]; let _ = s.read(&mut b).await; let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await; });
            }
        }); let hits = adv_hits.clone(); let good_srv = tokio::spawn(async move {
            let max_ok = GlobalTs::compose(SAFE_MAX_PHYSICAL_MS - 1_000, 0).as_u64(); while let Ok((mut s, _)) = good_l.accept().await {
                let hits = hits.clone(); tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096]; let Ok(n) = s.read(&mut buf).await else { return };
                    let req = String::from_utf8_lossy(&buf[..n]); if req.starts_with("POST /internal/tso/advance ") {
                        hits.fetch_add(1, Ordering::Relaxed);
                        let p: TsoAdvanceRequest = serde_json::from_str(req.split("\r\n\r\n").nth(1).unwrap_or("")).unwrap();
                        let resp = if p.min_ts > max_ok { "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n" } else { "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n" };
                        let _ = s.write_all(resp.as_bytes()).await;
                    }
                });
            }
        }); let cli = TsoBatchClient::from_remote_endpoints(reqwest::Client::new(), vec![bad_addr, good_addr], None, 500);
        let mut set = tokio::task::JoinSet::new();
        for i in 1..=24u64 { let c = cli.clone(); set.spawn(async move { c.try_advance_at_least(10_000 + i * 2).await }); }
        while let Some(r) = set.join_next().await { assert!(r.unwrap().is_ok()); }
        let after_batch = adv_hits.load(Ordering::Relaxed); assert!((1..=4).contains(&after_batch), "got {after_batch}");
        cli.try_advance_at_least(10_020).await.unwrap(); assert_eq!(adv_hits.load(Ordering::Relaxed), after_batch);
        let bad_ts = GlobalTs::compose(SAFE_MAX_PHYSICAL_MS + 10_000, 0).as_u64();
        let (r_good, r_bad) = tokio::join!(cli.try_advance_at_least(20_000), cli.try_advance_at_least(bad_ts));
        assert!(r_good.is_ok() && matches!(r_bad, Err(DbError::SemanticError(_)))); bad_srv.abort(); good_srv.abort();
    }
}
