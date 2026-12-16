//! SimpleDB v2.0 Global Hybrid Logical Timestamp Oracle (TSO).
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use simpledb_common::timestamp::{GlobalTs, TSO_MAX_LOGICAL, TSO_MAX_PHYSICAL_MS};
use simpledb_common::{DbError, DbResult, now_unix_ms};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant as TokioInstant, interval, timeout_at};

/// Maximum forward physical jump accepted by `advance_at_least` (1 year) to prevent DoS / overflow.
pub const MAX_TSO_ADVANCE_SKEW_MS: u64 = 365 * 24 * 60 * 60 * 1_000;
const SAFE_MAX_PHYSICAL_MS: u64 = TSO_MAX_PHYSICAL_MS - 60_000;

macro_rules! ensure {
    ($c:expr, $e:expr) => {
        if !$c {
            return Err($e);
        }
    };
}
macro_rules! dto {
    ($($vis:vis struct $n:ident { $($fv:vis $f:ident : $t:ty),* $(,)? })*) => {
        $(#[derive(Debug, Clone, Serialize, Deserialize)] $vis struct $n { $($fv $f: $t),* })*
    };
}
macro_rules! fns {
    () => {};
    ($(#[$m:meta])* $vis:vis fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* $vis fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    };
    ($(#[$m:meta])* $vis:vis async fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* $vis async fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    };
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
    fn is_healthy(&self) -> bool {
        true
    }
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
    async fn load_window_ms(&self) -> DbResult<u64> {
        Ok(self.current_window_ms())
    }
    async fn advance_window_ms(&self, e: u64, n: u64) -> DbResult<bool> {
        Ok(self
            .0
            .compare_exchange(e, n, Ordering::AcqRel, Ordering::Acquire)
            .is_ok())
    }
}

#[cfg(feature = "etcd")]
use etcd_client::{Compare, CompareOp, LeaseKeepAliveStream, LeaseKeeper, PutOptions, Txn, TxnOp};
#[cfg(feature = "etcd")]
use simpledb_common::{config::EtcdConfig, etcd::Members};
#[cfg(feature = "etcd")]
struct EtcdLease(
    i64,
    Arc<AtomicBool>,
    std::time::Instant,
    Arc<AtomicU64>,
    watch::Sender<bool>,
);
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
        let (wk, lk) = (Self::key(cfg, "window"), Self::key(cfg, "leader"));
        let (started, mut cli) = (std::time::Instant::now(), client.active());
        let grant = cli
            .lease_grant(ttl.max(3), None)
            .await
            .map_err(|e| te("lease", e))?;
        let (lid, granted_ttl_ms) = (
            grant.id(),
            (grant.ttl().max(0) as u64).saturating_mul(1000),
        );
        if granted_ttl_ms < 1000 {
            let _ = cli.lease_revoke(lid).await;
            return Err(unavail("etcd granted invalid TSO lease TTL"));
        }
        let opt = Some(PutOptions::new().with_lease(lid));
        let put = TxnOp::put(lk.as_str(), url.as_bytes().to_vec(), opt);
        let cmp = Compare::create_revision(lk.as_str(), CompareOp::Equal, 0);
        if !Self::run_txn(&client, Txn::new().when([cmp]).and_then([put]), "claim").await? {
            let _ = cli.lease_revoke(lid).await;
            return Err(unavail("another TSO leader holds lease"));
        }
        let (stx, mut srx) = watch::channel(false);
        let max_ttl_ms = ((ttl.max(3) as u64).saturating_mul(1000)).min(granted_ttl_ms);
        let safe_window = move |secs: i64| -> Option<u64> {
            (secs > 0).then(|| {
                let server_ms = (secs as u64).saturating_mul(1000).min(max_ttl_ms);
                server_ms.saturating_mul(8) / 10
            })
        };
        let win = max_ttl_ms.saturating_mul(8) / 10;
        let (lost, valid) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(win)),
        );
        let (dl, m, lost_bg) = (valid.clone(), client.clone(), lost.clone());
        let iv = Duration::from_millis((win / 4).max(100));
        tokio::spawn(async move {
            let (mut wait, mut st): (_, Option<(LeaseKeeper, LeaseKeepAliveStream)>) =
                (Duration::ZERO, None);
            loop {
                tokio::select! {
                    _ = srx.changed() => break,
                    _ = sleep(wait) => {}
                }
                let (sent, prev) = (
                    started.elapsed().as_millis() as u64,
                    dl.load(Ordering::Acquire),
                );
                if sent >= prev {
                    break;
                }
                // Reuse gRPC keepalive stream across ticks; reopen on error/disconnect.
                // `lease_keep_alive` proves `ttl >= 1s` but discards the exact server TTL,
                // so cap reconnect extension conservatively at 1s and probe again promptly.
                enum KaRes {
                    Ok(u64, bool),
                    Transient,
                    Dead,
                }
                let res = if let Some((k, rs)) = &mut st {
                    let f = async {
                        k.keep_alive().await?;
                        rs.message().await
                    };
                    match timeout(iv, f).await {
                        Ok(Ok(Some(r))) => match safe_window(r.ttl()) {
                            Some(w) if r.id() == lid => KaRes::Ok(w, false),
                            _ => KaRes::Dead,
                        },
                        Ok(Err(etcd_client::Error::LeaseKeepAliveError(_))) => KaRes::Dead,
                        _ => KaRes::Transient,
                    }
                } else {
                    match timeout(iv, m.active().lease_keep_alive(lid)).await {
                        Ok(Ok(p)) => {
                            if p.0.id() != lid {
                                KaRes::Dead
                            } else {
                                st = Some(p);
                                match safe_window(1) {
                                    Some(w) => KaRes::Ok(w, true),
                                    None => KaRes::Dead,
                                }
                            }
                        }
                        Ok(Err(etcd_client::Error::LeaseKeepAliveError(_))) => KaRes::Dead,
                        _ => KaRes::Transient,
                    }
                };
                if started.elapsed().as_millis() >= prev as u128 {
                    break;
                }
                match res {
                    KaRes::Ok(grant_win, fresh) => {
                        let next = sent.saturating_add(grant_win);
                        if !fresh || next > prev {
                            dl.store(next, Ordering::Release);
                        }
                        wait = if fresh { Duration::from_millis(50) } else { iv };
                    }
                    KaRes::Dead => break,
                    KaRes::Transient => (st, wait) = (None, Duration::from_millis(100)),
                }
            }
            lost_bg.store(true, Ordering::Release);
            let _ = m.active().lease_revoke(lid).await;
        });
        Ok(Arc::new(Self(
            client,
            wk,
            lk,
            EtcdLease(lid, lost, started, valid, stx),
        )))
    }
}
#[cfg(feature = "etcd")]
#[async_trait]
impl TsoWindowBackend for EtcdTsoBackend {
    fn shutdown(&self) {
        self.3.1.store(true, Ordering::Release);
        let _ = self.3.4.send(true);
    }
    fn is_healthy(&self) -> bool {
        let alive = !self.3.1.load(Ordering::Acquire);
        alive && self.3.2.elapsed().as_millis() < self.3.3.load(Ordering::Acquire) as u128
    }
    async fn load_window_ms(&self) -> DbResult<u64> {
        let Some(v) = Self::get_bytes(&self.0, self.1.as_str(), "win").await? else {
            return Ok(0);
        };
        let p = std::str::from_utf8(&v).ok().and_then(|s| s.parse().ok());
        p.ok_or_else(|| DbError::Corruption("bad TSO window".into()))
    }
    async fn advance_window_ms(&self, exp: u64, next: u64) -> DbResult<bool> {
        let wk = self.1.as_str();
        let cmp = if exp == 0 {
            Compare::create_revision(wk, CompareOp::Equal, 0)
        } else {
            Compare::value(wk, CompareOp::Equal, exp.to_string())
        };
        let lc = Compare::lease(self.2.as_str(), CompareOp::Equal, self.3.0);
        let put = TxnOp::put(wk, next.to_string(), None);
        Self::run_txn(&self.0, Txn::new().when([lc, cmp]).and_then([put]), "adv").await
    }
}

pub trait ClockSource: Send + Sync {
    fn now_ms(&self) -> u64;
}
#[derive(Debug, Default)]
pub struct SystemClock;
impl ClockSource for SystemClock {
    fns! { fn now_ms(&self) -> u64 => now_unix_ms(); }
}

// State: (phys, log, win, floor); Cfg: (backend, clock, window_ms); Server: (cfg, state, fenced, renew, stop)
struct TsoState(u64, u32, u64, GlobalTs);
struct TsoCfg(Arc<dyn TsoWindowBackend>, Arc<dyn ClockSource>, u64);
type AsyncLock = tokio::sync::Mutex<()>;
pub struct TsoServer(
    TsoCfg,
    Mutex<TsoState>,
    AtomicBool,
    AsyncLock,
    watch::Sender<bool>,
);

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
    }
    /// Best-effort hint. A later allocation will extend the window if necessary.
    /// Transaction acknowledgements must use `advance_durable`.
    pub fn advance_at_least(&self, ts: GlobalTs) {
        let _ = self.record_floor(ts, true);
    }

    /// Confirm a floor synchronously only if the reserved window covers it.
    pub fn try_advance_at_least(&self, ts: GlobalTs) -> DbResult<()> {
        ensure!(
            self.record_floor(ts, false)?.is_none(),
            unavail("TSO floor requires window extension")
        );
        Ok(())
    }

    /// A restart on the same backend must issue timestamps above every
    /// acknowledged floor, even if no allocation follows this call.
    pub async fn advance_durable(&self, ts: GlobalTs) -> DbResult<()> {
        if let Some(physical) = self.record_floor(ts, false)? {
            self.extend_window(physical).await?;
            // Recheck leadership and merge with concurrent advances after I/O.
            self.try_advance_at_least(ts)?;
        }
        Ok(())
    }

    fn record_floor(&self, ts: GlobalTs, defer: bool) -> DbResult<Option<u64>> {
        let (fp, now, mut g) = (ts.physical_ms(), self.0.1.now_ms(), self.1.lock());
        ensure!(!self.is_fenced(), unavail("TSO fenced"));
        let cap = now
            .max(g.0)
            .saturating_add(MAX_TSO_ADVANCE_SKEW_MS)
            .min(SAFE_MAX_PHYSICAL_MS);
        let next_phys = if ((ts.logical() + 1) & !1) < TSO_MAX_LOGICAL - 2 {
            fp
        } else {
            fp.saturating_add(1)
        };
        ensure!(
            next_phys <= cap,
            DbError::SemanticError(format!(
                "TSO advance physical_ms {next_phys} exceeds safe bound {cap}"
            ))
        );
        let need = Self::apply_floor(&mut g, ts);
        if need.is_none() || defer {
            g.3 = g.3.max(ts);
        }
        Ok(need)
    }

    // Return the physical millisecond needing coverage without publishing
    // any unreserved cursor. A logical rollover can itself cross the window.
    fn apply_floor(g: &mut TsoState, ts: GlobalTs) -> Option<u64> {
        if ts <= GlobalTs::compose(g.0, g.1) {
            return None;
        }
        let (fp, fl) = (ts.physical_ms(), (ts.logical() + 1) & !1);
        let (np, nl) = if fl < TSO_MAX_LOGICAL - 2 {
            (fp, fl)
        } else {
            (fp + 1, 0)
        };
        if np >= g.2 {
            return Some(np);
        }
        (g.0, g.1) = (np, nl);
        None
    }

    pub async fn start_with_clock(
        backend: Arc<dyn TsoWindowBackend>,
        clock: Arc<dyn ClockSource>,
        window_ms: u64,
    ) -> DbResult<Arc<Self>> {
        let (win_ms, prev) = (window_ms.max(500), backend.load_window_ms().await?);
        let phys = clock.now_ms().max(1).max(prev.saturating_add(1));
        let win = phys.saturating_add(win_ms).min(TSO_MAX_PHYSICAL_MS);
        ensure!(phys < win, unavail("TSO physical window exhausted"));
        ensure!(
            backend.advance_window_ms(prev, win).await?,
            unavail("TSO CAS failed")
        );
        let (stop, mut srx) = watch::channel(false);
        let (st, lock) = (
            Mutex::new(TsoState(phys, 0, win, GlobalTs::ZERO)),
            AsyncLock::new(()),
        );
        let cfg = TsoCfg(backend, clock, win_ms);
        let srv = Arc::new(Self(cfg, st, AtomicBool::new(false), lock, stop));
        let weak = Arc::downgrade(&srv);
        let mut tk = interval(Duration::from_millis((win_ms / 3).clamp(100, 1_000)));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = srx.changed() => break,
                    _ = tk.tick() => match weak.upgrade() {
                        Some(s) if !s.is_fenced() => { let _ = s.extend_window(0).await; }
                        _ => break,
                    }
                }
            }
        });
        Ok(srv)
    }
    async fn extend_window(&self, min_p: u64) -> DbResult<()> {
        let _rl = self.3.lock().await;
        ensure!(!self.is_fenced(), unavail("TSO fenced"));
        let (cur_p, prev_w) = {
            let g = self.1.lock();
            (g.0.max(g.3.physical_ms()), g.2)
        };
        let now = self.0.1.now_ms().max(cur_p).max(min_p);
        ensure!(
            now <= SAFE_MAX_PHYSICAL_MS,
            unavail("TSO physical clock limit reached")
        );
        if prev_w > min_p && prev_w.saturating_sub(now) > self.0.2 / 2 {
            return Ok(());
        }
        let target = now.saturating_add(self.0.2).max(prev_w.saturating_add(1));
        let target = target.min(TSO_MAX_PHYSICAL_MS);
        ensure!(target > prev_w, unavail("TSO physical window exhausted"));
        match self.0.0.advance_window_ms(prev_w, target).await {
            Ok(true) => {}
            Ok(false) => {
                self.shutdown();
                return Err(unavail("TSO lost window"));
            }
            Err(e @ (DbError::WriterFenced | DbError::ReadOnly)) => {
                self.shutdown();
                return Err(e);
            }
            Err(e) => return Err(e),
        }
        let mut g = self.1.lock();
        g.2 = g.2.max(target);
        Ok(())
    }
    /// Allocate `count` (`1..=65536`) strictly monotonic EVEN timestamps (`ts & 1 == 0`).
    pub async fn allocate_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> {
        let (count, max_e) = (count.clamp(1, 65_536), (TSO_MAX_LOGICAL & !1) as u64);
        let span = (count as u64) * 2;
        for _ in 0..4 {
            ensure!(!self.is_fenced(), unavail("TSO fenced"));
            let now = self.0.1.now_ms();
            let mp = {
                let mut g = self.1.lock();
                let floor = g.3;
                if let Some(mp) = Self::apply_floor(&mut g, floor) {
                    mp
                } else {
                    if now > g.0 && now < g.2 {
                        (g.0, g.1) = (now, 0);
                    }
                    let base = (g.1 as u64 + 1) & !1;
                    if base + span <= max_e && g.0 < g.2 {
                        g.1 = (base + span) as u32;
                        return Ok((GlobalTs::compose(g.0, (base + 2) as u32), count));
                    } else if g.0.saturating_add(1) < g.2 {
                        (g.0, g.1) = (g.0.saturating_add(1), span as u32);
                        return Ok((GlobalTs::compose(g.0, 2), count));
                    }
                    g.0.saturating_add(2)
                }
            };
            self.extend_window(mp).await?;
        }
        Err(unavail("TSO window extend failed"))
    }
}
impl Drop for TsoServer {
    fns! { fn drop(&mut self) => { let _ = self.4.send(true); }; }
}

struct AdvFlightGuard(Arc<(AtomicU64, AtomicBool)>, bool);
impl AdvFlightGuard {
    fn release(&mut self) {
        if self.1 {
            self.1 = false;
            self.0.1.store(false, Ordering::SeqCst);
        }
    }
    fn try_reacquire(&mut self) -> bool {
        if !self.0.1.swap(true, Ordering::SeqCst) {
            self.1 = true;
            true
        } else {
            false
        }
    }
}
impl Drop for AdvFlightGuard {
    fn drop(&mut self) {
        self.release();
    }
}
#[derive(Clone)]
struct RemoteTso(
    reqwest::Client,
    String,
    Option<String>,
    Arc<(AtomicU64, AtomicBool)>,
);
impl RemoteTso {
    fns! {
        async fn post(&self, path: &str, body: &impl Serialize, op: &str) -> DbResult<reqwest::Response> => { let r = self.0.post(format!("{}{path}", self.1)).json(body); self.2.as_deref().into_iter().fold(r, |r, t| r.bearer_auth(t)).send().await.map_err(|e| te(op, e)) };
        async fn alloc(&self, count: u32) -> DbResult<(GlobalTs, u32)> => { let r = self.post("/internal/tso/alloc", &TsoAllocRequest { count }, "rpc").await?; ensure!(r.status().is_success(), unavail(format!("tso http {}", r.status()))); let b: TsoAllocResponse = r.json().await.map_err(|e| te("dec", e))?; ensure!(b.count >= count, unavail(format!("short {}/{count}", b.count))); Ok((GlobalTs(b.first_ts), b.count)) };
        async fn advance(&self, min_ts: u64) -> DbResult<()> => { let st = self.post("/internal/tso/advance", &TsoAdvanceRequest { min_ts }, "adv").await?.status(); if st.is_success() { Ok(()) } else if st == reqwest::StatusCode::BAD_REQUEST { Err(DbError::SemanticError(format!("remote tso advance rejected ({st})"))) } else { Err(unavail(format!("remote tso advance unavailable ({st})"))) } };
    }
    fn advance_bg(&self, ts: u64) {
        if ts == 0 {
            return;
        }
        self.3.0.fetch_max(ts, Ordering::SeqCst);
        if self.3.1.swap(true, Ordering::SeqCst) {
            return;
        }
        let r = self.clone();
        tokio::spawn(async move {
            let (mut fg, mut sent) = (AdvFlightGuard(r.3.clone(), true), 0u64);
            loop {
                let target = r.3.0.load(Ordering::SeqCst);
                if target > sent {
                    sent = target;
                    if r.advance(target).await.is_err() {
                        break;
                    }
                } else {
                    fg.release();
                    if r.3.0.load(Ordering::SeqCst) > sent && fg.try_reacquire() {
                        continue;
                    }
                    break;
                }
            }
        });
    }
}

#[derive(Clone)]
enum TsoMode {
    Local(Arc<TsoServer>),
    Remote(mpsc::Sender<oneshot::Sender<DbResult<GlobalTs>>>, RemoteTso),
}
#[derive(Clone)]
pub struct TsoBatchClient(TsoMode);
impl TsoBatchClient {
    fns! {
        pub fn from_local(server: Arc<TsoServer>, _wait_us: u64) -> Self => Self(TsoMode::Local(server));
        pub fn local_server(&self) -> Option<&Arc<TsoServer>> => if let TsoMode::Local(s) = &self.0 { Some(s) } else { None };
        pub fn remote_endpoint(&self) -> Option<&str> => if let TsoMode::Remote(_, r) = &self.0 { Some(r.1.as_str()) } else { None };
        /// R2-STAB-2: Shut down embedded TsoServer immediately (revoking etcd TSO lease without TTL wait).
        pub fn shutdown(&self) => if let TsoMode::Local(s) = &self.0 { s.shutdown(); };
        pub async fn try_advance_at_least(&self, ts: u64) -> DbResult<()> => match &self.0 { TsoMode::Local(s) => s.advance_durable(GlobalTs(ts)).await, TsoMode::Remote(_, r) => r.advance(ts).await };
        pub fn advance_at_least(&self, ts: u64) => match &self.0 { TsoMode::Local(s) => s.advance_at_least(GlobalTs(ts)), TsoMode::Remote(_, r) => r.advance_bg(ts) };
        pub async fn allocate_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> => { let c = count.clamp(1, 65_536); match &self.0 { TsoMode::Local(s) => s.allocate_batch(c).await, TsoMode::Remote(_, r) => r.alloc(c).await } };
        pub async fn allocate(&self) -> DbResult<GlobalTs> => match &self.0 { TsoMode::Local(s) => s.allocate_one().await, TsoMode::Remote(tx, _) => { let (otx, orx) = oneshot::channel(); tx.send(otx).await.map_err(|_| unavail("batcher closed"))?; orx.await.map_err(|_| unavail("waiter dropped"))? } };
    }
    pub fn from_remote(
        client: reqwest::Client,
        endpoint: impl Into<String>,
        token: Option<String>,
        wait_us: u64,
    ) -> Self {
        let r = RemoteTso(
            client,
            endpoint.into().trim_end_matches('/').into(),
            token,
            Arc::default(),
        );
        let (tx, mut rx) = mpsc::channel::<oneshot::Sender<DbResult<GlobalTs>>>(4096);
        let (linger, bg) = (Duration::from_micros(wait_us.min(1_000)), r.clone());
        tokio::spawn(async move {
            let mut ws = Vec::with_capacity(256);
            while let Some(first) = rx.recv().await {
                ws.push(first);
                while ws.len() < 256
                    && let Ok(w) = rx.try_recv()
                {
                    ws.push(w);
                }
                if ws.len() < 64 && !linger.is_zero() {
                    let dl = TokioInstant::now() + linger;
                    while ws.len() < 256
                        && let Ok(Some(w)) = timeout_at(dl, rx.recv()).await
                    {
                        ws.push(w);
                    }
                }
                let res = bg.alloc(ws.len() as u32).await.map(|(ts, _)| ts);
                for (i, w) in ws.drain(..).enumerate() {
                    let _ = w.send(
                        res.clone()
                            .map(|t| t.saturating_add_logical((i as u32) * 2)),
                    );
                }
            }
        });
        Self(TsoMode::Remote(tx, r))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FixedClock(u64);
    impl ClockSource for FixedClock {
        fn now_ms(&self) -> u64 {
            self.0
        }
    }

    #[tokio::test]
    async fn r2_tso_advance_logical_rollover_boundary_does_not_poison_floor() {
        let backend = MemoryTsoBackend::new(SAFE_MAX_PHYSICAL_MS - 1_000);
        let clock = Arc::new(FixedClock(SAFE_MAX_PHYSICAL_MS - 10));
        let tso = TsoServer::start_with_clock(backend, clock, 500)
            .await
            .unwrap();
        // Rollover at SAFE_MAX_PHYSICAL_MS with max logical pushes next_phys = SAFE_MAX_PHYSICAL_MS + 1.
        let boundary = GlobalTs::compose(SAFE_MAX_PHYSICAL_MS, TSO_MAX_LOGICAL - 2);
        assert!(
            matches!(tso.try_advance_at_least(boundary), Err(DbError::SemanticError(_))),
            "rollover past SAFE_MAX_PHYSICAL_MS must be rejected"
        );
        // Floor `g.3` must NOT have been poisoned by the rejected advance.
        assert!(tso.1.lock().3 < boundary);
        let ok = tso.allocate_one().await.unwrap();
        assert!(ok.physical_ms() <= SAFE_MAX_PHYSICAL_MS);
    }
}
