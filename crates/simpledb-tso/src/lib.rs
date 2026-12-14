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

/// Maximum forward physical jump accepted by `advance_at_least` (1 year) to prevent DoS / overflow.
pub const MAX_TSO_ADVANCE_SKEW_MS: u64 = 365 * 24 * 60 * 60 * 1_000;
const SAFE_MAX_PHYSICAL_MS: u64 = TSO_MAX_PHYSICAL_MS - 60_000;

fn te(c: &str, e: impl std::fmt::Display) -> DbError {
    DbError::TsoUnavailable(format!("{c}: {e}"))
}

#[async_trait]
pub trait TsoWindowBackend: Send + Sync {
    async fn load_window_ms(&self) -> DbResult<u64>;
    async fn advance_window_ms(&self, exp: u64, next: u64) -> DbResult<bool>;
    fn is_healthy(&self) -> bool {
        true
    }
}

#[derive(Debug, Default)]
pub struct MemoryTsoBackend(AtomicU64);
impl MemoryTsoBackend {
    pub fn new(init: u64) -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(init)))
    }
    pub fn current_window_ms(&self) -> u64 {
        self.0.load(Ordering::Acquire)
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
pub struct EtcdTsoBackend {
    client: etcd_client::Client,
    window_key: String,
    leader_key: String,
    lease_id: AtomicU64,
    lease_lost: Arc<AtomicBool>,
    _stop: watch::Sender<bool>,
}
#[cfg(feature = "etcd")]
impl EtcdTsoBackend {
    fn connect_options(cfg: &simpledb_common::config::EtcdConfig) -> etcd_client::ConnectOptions {
        let mut opts = etcd_client::ConnectOptions::new()
            .with_connect_timeout(Duration::from_millis(cfg.connect_timeout_ms.max(500)))
            .with_timeout(Duration::from_millis(cfg.request_timeout_ms.max(500)));
        if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) {
            opts = opts.with_user(u.clone(), p.clone());
        }
        opts
    }
    pub async fn connect(
        cfg: &simpledb_common::config::EtcdConfig,
        url: &str,
        ttl: i64,
    ) -> DbResult<Arc<Self>> {
        use etcd_client::{Compare, CompareOp, PutOptions, Txn, TxnOp};
        let opts = Self::connect_options(cfg);
        let mut cli = etcd_client::Client::connect(&cfg.endpoints, Some(opts))
            .await
            .map_err(|e| te("etcd", e))?;
        let base = format!("{}/_global/tso", cfg.prefix.trim_end_matches('/'));
        let (wk, lk) = (format!("{base}/window"), format!("{base}/leader"));
        let lid = cli
            .lease_grant(ttl.max(3), None)
            .await
            .map_err(|e| te("lease", e))?
            .id();
        let claim = Txn::new()
            .when([Compare::create_revision(lk.as_str(), CompareOp::Equal, 0)])
            .and_then([TxnOp::put(
                lk.as_str(),
                url.as_bytes().to_vec(),
                Some(PutOptions::new().with_lease(lid)),
            )]);
        if !cli
            .txn(claim)
            .await
            .map_err(|e| te("claim", e))?
            .succeeded()
        {
            let _ = cli.lease_revoke(lid).await;
            return Err(DbError::TsoUnavailable(
                "another TSO leader holds lease".into(),
            ));
        }
        let (stx, mut srx) = watch::channel(false);
        let lease_lost = Arc::new(AtomicBool::new(false));
        let (mut kc, ki, lost_bg) = (
            cli.clone(),
            Duration::from_secs(((ttl.max(3) as u64) / 3).max(1)),
            lease_lost.clone(),
        );
        tokio::spawn(async move {
            let Ok((mut kp, mut st)) = kc.lease_keep_alive(lid).await else {
                lost_bg.store(true, Ordering::Release);
                return;
            };
            let mut tk = tokio::time::interval(ki);
            loop {
                tokio::select! {
                    _ = srx.changed() => { let _ = kc.lease_revoke(lid).await; break; }
                    _ = tk.tick() => if kp.keep_alive().await.is_err() || st.message().await.ok().flatten().is_none() {
                        lost_bg.store(true, Ordering::Release);
                        break;
                    },
                }
            }
        });
        Ok(Arc::new(Self {
            client: cli,
            window_key: wk,
            leader_key: lk,
            lease_id: AtomicU64::new(lid as u64),
            lease_lost,
            _stop: stx,
        }))
    }
    pub async fn read_leader_url(
        cfg: &simpledb_common::config::EtcdConfig,
    ) -> DbResult<Option<String>> {
        let mut c = etcd_client::Client::connect(&cfg.endpoints, Some(Self::connect_options(cfg)))
            .await
            .map_err(|e| te("etcd", e))?;
        let r = c
            .get(
                format!("{}/_global/tso/leader", cfg.prefix.trim_end_matches('/')),
                None,
            )
            .await
            .map_err(|e| te("leader", e))?;
        Ok(r.kvs()
            .first()
            .and_then(|kv| std::str::from_utf8(kv.value()).ok())
            .map(str::to_string))
    }
}
#[cfg(feature = "etcd")]
#[async_trait]
impl TsoWindowBackend for EtcdTsoBackend {
    fn is_healthy(&self) -> bool {
        !self.lease_lost.load(Ordering::Acquire)
    }
    async fn load_window_ms(&self) -> DbResult<u64> {
        let r = self
            .client
            .clone()
            .get(self.window_key.as_str(), None)
            .await
            .map_err(|e| te("win", e))?;
        match r.kvs().first() {
            Some(kv) => std::str::from_utf8(kv.value())
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| DbError::Corruption("bad TSO window".into())),
            None => Ok(0),
        }
    }
    async fn advance_window_ms(&self, exp: u64, next: u64) -> DbResult<bool> {
        use etcd_client::{Compare, CompareOp, Txn, TxnOp};
        let lid = self.lease_id.load(Ordering::Acquire) as i64;
        let cmp = if exp == 0 {
            Compare::create_revision(self.window_key.as_str(), CompareOp::Equal, 0)
        } else {
            Compare::value(self.window_key.as_str(), CompareOp::Equal, exp.to_string())
        };
        let txn = Txn::new()
            .when([
                Compare::lease(self.leader_key.as_str(), CompareOp::Equal, lid),
                cmp,
            ])
            .and_then([TxnOp::put(self.window_key.as_str(), next.to_string(), None)]);
        Ok(self
            .client
            .clone()
            .txn(txn)
            .await
            .map_err(|e| te("adv", e))?
            .succeeded())
    }
}

pub trait ClockSource: Send + Sync {
    fn now_ms(&self) -> u64;
}
#[derive(Debug, Default)]
pub struct SystemClock;
impl ClockSource for SystemClock {
    fn now_ms(&self) -> u64 {
        now_unix_ms()
    }
}

struct TsoState {
    phys: u64,
    log: u32,
    win: u64,
    floor: GlobalTs,
}

pub struct TsoServer {
    backend: Arc<dyn TsoWindowBackend>,
    clock: Arc<dyn ClockSource>,
    window_ms: u64,
    state: Mutex<TsoState>,
    fenced: AtomicBool,
    renew: tokio::sync::Mutex<()>,
    stop: watch::Sender<bool>,
}
impl TsoServer {
    pub async fn start(backend: Arc<dyn TsoWindowBackend>, window_ms: u64) -> DbResult<Arc<Self>> {
        Self::start_with_clock(backend, Arc::new(SystemClock), window_ms).await
    }
    pub async fn start_with_clock(
        backend: Arc<dyn TsoWindowBackend>,
        clock: Arc<dyn ClockSource>,
        window_ms: u64,
    ) -> DbResult<Arc<Self>> {
        let (window_ms, prev) = (window_ms.max(500), backend.load_window_ms().await?);
        let phys = clock.now_ms().max(1).max(prev.saturating_add(1));
        let win = phys.saturating_add(window_ms);
        if !backend.advance_window_ms(prev, win).await? {
            return Err(DbError::TsoUnavailable("TSO CAS failed".into()));
        }
        let (stop, mut srx) = watch::channel(false);
        let srv = Arc::new(Self {
            backend,
            clock,
            window_ms,
            state: Mutex::new(TsoState {
                phys,
                log: 0,
                win,
                floor: GlobalTs::ZERO,
            }),
            fenced: AtomicBool::new(false),
            renew: tokio::sync::Mutex::new(()),
            stop,
        });
        let (weak, every) = (
            Arc::downgrade(&srv),
            Duration::from_millis((window_ms / 3).clamp(100, 1_000)),
        );
        tokio::spawn(async move {
            let mut tk = tokio::time::interval(every);
            loop {
                tokio::select! {
                    _ = srx.changed() => break,
                    _ = tk.tick() => match weak.upgrade() { Some(s) if !s.is_fenced() => { let _ = s.extend_window(0).await; } _ => break }
                }
            }
        });
        Ok(srv)
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire) || !self.backend.is_healthy()
    }
    pub fn shutdown(&self) {
        let _ = self.stop.send(true);
    }
    pub fn peek_latest(&self) -> GlobalTs {
        let g = self.state.lock();
        GlobalTs::compose(g.phys, g.log).max(g.floor)
    }

    /// SEC-V20-5 + BUG-V20-10: Bounded watermark advance rejecting absurd future jumps & physical overflow.
    pub fn try_advance_at_least(&self, ts: GlobalTs) -> DbResult<()> {
        let fp = ts.physical_ms();
        let now = self.clock.now_ms();
        let mut g = self.state.lock();
        let max_ok = now
            .max(g.phys)
            .saturating_add(MAX_TSO_ADVANCE_SKEW_MS)
            .min(SAFE_MAX_PHYSICAL_MS);
        if fp > max_ok {
            return Err(DbError::SemanticError(format!(
                "TSO advance physical_ms {fp} exceeds safe bound {max_ok}"
            )));
        }
        if ts > g.floor {
            g.floor = ts;
        }
        let _ = Self::apply_floor(&mut g);
        Ok(())
    }
    pub fn advance_at_least(&self, ts: GlobalTs) {
        let _ = self.try_advance_at_least(ts);
    }
    fn apply_floor(g: &mut TsoState) -> Option<u64> {
        if g.floor <= GlobalTs::compose(g.phys, g.log) {
            return None;
        }
        let (fp, fl) = (
            g.floor.physical_ms(),
            (g.floor.logical().saturating_add(1)) & !1,
        );
        if fp >= g.win {
            return Some(fp.saturating_add(1));
        }
        if fl >= TSO_MAX_LOGICAL - 2 {
            if fp.saturating_add(1) < g.win {
                g.phys = fp.saturating_add(1);
                g.log = 0;
                None
            } else {
                Some(fp.saturating_add(2))
            }
        } else {
            g.phys = fp;
            g.log = fl;
            None
        }
    }
    async fn extend_window(&self, min_p: u64) -> DbResult<()> {
        let _rl = self.renew.lock().await;
        if self.is_fenced() {
            return Err(DbError::TsoUnavailable("TSO fenced".into()));
        }
        let (cur_p, prev_w) = {
            let g = self.state.lock();
            (g.phys.max(g.floor.physical_ms()), g.win)
        };
        let now = self.clock.now_ms().max(cur_p).max(min_p);
        if now > SAFE_MAX_PHYSICAL_MS {
            return Err(DbError::TsoUnavailable(
                "TSO physical clock limit reached".into(),
            ));
        }
        if prev_w > min_p && prev_w.saturating_sub(now) > self.window_ms / 2 {
            return Ok(());
        }
        let target = now
            .saturating_add(self.window_ms)
            .max(prev_w.saturating_add(1))
            .max(min_p.saturating_add(self.window_ms))
            .min(TSO_MAX_PHYSICAL_MS);
        if target <= prev_w {
            return Err(DbError::TsoUnavailable(
                "TSO physical window exhausted".into(),
            ));
        }
        if self.backend.advance_window_ms(prev_w, target).await? {
            let mut g = self.state.lock();
            g.win = g.win.max(target);
            Ok(())
        } else {
            self.fenced.store(true, Ordering::Release);
            Err(DbError::TsoUnavailable("TSO lost window".into()))
        }
    }
    /// Allocate `count` (`1..=65536`) strictly monotonic EVEN timestamps (`ts & 1 == 0`).
    pub async fn allocate_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> {
        let count = count.clamp(1, 65_536);
        let (span, max_e) = ((count as u64) * 2, (TSO_MAX_LOGICAL & !1) as u64);
        for _ in 0..4 {
            if self.is_fenced() {
                return Err(DbError::TsoUnavailable("TSO fenced".into()));
            }
            let now = self.clock.now_ms();
            let res = {
                let mut g = self.state.lock();
                if let Some(mp) = Self::apply_floor(&mut g) {
                    Err(mp)
                } else {
                    if now > g.phys && now < g.win {
                        g.phys = now;
                        g.log = 0;
                    }
                    let base = (g.log as u64 + 1) & !1;
                    if base + span <= max_e && g.phys < g.win {
                        g.log = (base + span) as u32;
                        Ok(GlobalTs::compose(g.phys, (base + 2) as u32))
                    } else if g.phys.saturating_add(1) < g.win {
                        g.phys = g.phys.saturating_add(1);
                        g.log = span as u32;
                        Ok(GlobalTs::compose(g.phys, 2))
                    } else {
                        Err(g.phys.saturating_add(2))
                    }
                }
            };
            match res {
                Ok(ts) => return Ok((ts, count)),
                Err(mp) => self.extend_window(mp).await?,
            }
        }
        Err(DbError::TsoUnavailable("TSO window extend failed".into()))
    }
    pub async fn allocate_one(&self) -> DbResult<GlobalTs> {
        Ok(self.allocate_batch(1).await?.0)
    }
}
impl Drop for TsoServer {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TsoAllocRequest {
    pub count: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TsoAllocResponse {
    pub first_ts: u64,
    pub count: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TsoAdvanceRequest {
    pub min_ts: u64,
}

#[derive(Clone)]
struct RemoteTso {
    client: reqwest::Client,
    endpoint: String,
    token: Option<String>,
}
impl RemoteTso {
    fn post<T: Serialize>(&self, path: &str, body: &T) -> reqwest::RequestBuilder {
        let mut r = self
            .client
            .post(format!("{}{path}", self.endpoint))
            .json(body);
        if let Some(ref t) = self.token {
            r = r.bearer_auth(t);
        }
        r
    }
    async fn alloc(&self, count: u32) -> DbResult<(GlobalTs, u32)> {
        let r = self
            .post("/internal/tso/alloc", &TsoAllocRequest { count })
            .send()
            .await
            .map_err(|e| te("rpc", e))?;
        if !r.status().is_success() {
            return Err(DbError::TsoUnavailable(format!("tso http {}", r.status())));
        }
        let b: TsoAllocResponse = r.json().await.map_err(|e| te("dec", e))?;
        Ok((GlobalTs(b.first_ts), b.count))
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
    pub fn from_local(server: Arc<TsoServer>, _wait_us: u64) -> Self {
        Self(TsoMode::Local(server))
    }
    pub fn from_remote(
        client: reqwest::Client,
        endpoint: impl Into<String>,
        token: Option<String>,
        wait_us: u64,
    ) -> Self {
        let r = RemoteTso {
            client,
            endpoint: endpoint.into().trim_end_matches('/').into(),
            token,
        };
        let (tx, mut rx) = mpsc::channel::<oneshot::Sender<DbResult<GlobalTs>>>(4096);
        let (linger, bg) = (Duration::from_micros(wait_us.min(1_000)), r.clone());
        tokio::spawn(async move {
            let mut ws = Vec::with_capacity(256);
            while let Some(first) = rx.recv().await {
                ws.clear();
                ws.push(first);
                while ws.len() < 256 {
                    if let Ok(w) = rx.try_recv() {
                        ws.push(w);
                    } else {
                        break;
                    }
                }
                if ws.len() < 64 && !linger.is_zero() {
                    let dl = tokio::time::Instant::now() + linger;
                    while ws.len() < 256 {
                        let rem = dl.saturating_duration_since(tokio::time::Instant::now());
                        if rem.is_zero() {
                            break;
                        }
                        match tokio::time::timeout(rem, rx.recv()).await {
                            Ok(Some(w)) => ws.push(w),
                            _ => break,
                        }
                    }
                }
                let n = ws.len() as u32;
                let res = bg.alloc(n).await.and_then(|(ts, g)| {
                    if g >= n {
                        Ok(ts)
                    } else {
                        Err(DbError::TsoUnavailable(format!("short {g}/{n}")))
                    }
                });
                for (i, w) in ws.drain(..).enumerate() {
                    let _ = w.send(
                        res.clone()
                            .map(|ts| ts.saturating_add_logical((i as u32) * 2)),
                    );
                }
            }
        });
        Self(TsoMode::Remote(tx, r))
    }
    pub fn local_server(&self) -> Option<&Arc<TsoServer>> {
        match &self.0 {
            TsoMode::Local(s) => Some(s),
            _ => None,
        }
    }
    /// R2-STAB-2: Shut down embedded TsoServer immediately (revoking etcd TSO lease without TTL wait).
    pub fn shutdown(&self) {
        if let TsoMode::Local(s) = &self.0 {
            s.shutdown();
        }
    }
    pub async fn try_advance_at_least(&self, ts: u64) -> DbResult<()> {
        match &self.0 {
            TsoMode::Local(s) => s.try_advance_at_least(GlobalTs(ts)),
            TsoMode::Remote(_, r) => {
                let resp = r
                    .post("/internal/tso/advance", &TsoAdvanceRequest { min_ts: ts })
                    .send()
                    .await
                    .map_err(|e| te("adv", e))?;
                if !resp.status().is_success() {
                    return Err(DbError::SemanticError(format!(
                        "remote tso advance rejected ({})",
                        resp.status()
                    )));
                }
                Ok(())
            }
        }
    }
    pub fn advance_at_least(&self, ts: u64) {
        match &self.0 {
            TsoMode::Local(s) => s.advance_at_least(GlobalTs(ts)),
            TsoMode::Remote(_, r) => {
                let r = r.clone();
                tokio::spawn(async move {
                    let _ = r
                        .post("/internal/tso/advance", &TsoAdvanceRequest { min_ts: ts })
                        .send()
                        .await;
                });
            }
        }
    }
    pub async fn allocate(&self) -> DbResult<GlobalTs> {
        match &self.0 {
            TsoMode::Local(s) => s.allocate_one().await,
            TsoMode::Remote(tx, _) => {
                let (otx, orx) = oneshot::channel();
                tx.send(otx)
                    .await
                    .map_err(|_| DbError::TsoUnavailable("batcher closed".into()))?;
                orx.await
                    .map_err(|_| DbError::TsoUnavailable("waiter dropped".into()))?
            }
        }
    }
    pub async fn allocate_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> {
        let count = count.clamp(1, 65_536);
        match &self.0 {
            TsoMode::Local(s) => s.allocate_batch(count).await,
            TsoMode::Remote(_, r) => {
                let (ts, g) = r.alloc(count).await?;
                if g < count {
                    return Err(DbError::TsoUnavailable(format!("short {g}/{count}")));
                }
                Ok((ts, g))
            }
        }
    }
}
