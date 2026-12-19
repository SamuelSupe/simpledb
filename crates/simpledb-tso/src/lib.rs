//! SimpleDB Global Hybrid Logical Timestamp Oracle (TSO).
pub mod native;
use async_trait::async_trait;
use parking_lot::Mutex;
use simpledb_common::timestamp::{GlobalTs, TSO_MAX_LOGICAL, TSO_MAX_PHYSICAL_MS};
use simpledb_common::{DbError, DbResult, now_unix_ms};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::interval;

pub const MAX_TSO_ADVANCE_SKEW_MS: u64 = 365 * 24 * 60 * 60 * 1_000;
const SAFE_MAX_PHYSICAL_MS: u64 = TSO_MAX_PHYSICAL_MS - 60_000;
macro_rules! ensure { ($c:expr, $e:expr) => { if !$c { return Err($e); } }; }
macro_rules! fns {
    () => {};
    ($(#[$m:meta])* $vis:vis fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => { $(#[$m])* $vis fn $f($($a)*) $(-> $r)? { $b } fns!($($t)*); };
    ($(#[$m:meta])* $vis:vis async fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => { $(#[$m])* $vis async fn $f($($a)*) $(-> $r)? { $b } fns!($($t)*); };
}
fns! {
    fn unavail(m: impl Into<String>) -> DbError => DbError::TsoUnavailable(m.into());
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

pub trait ClockSource: Send + Sync { fn now_ms(&self) -> u64; }
#[derive(Debug, Default)]
pub struct SystemClock;
impl ClockSource for SystemClock { fns! { fn now_ms(&self) -> u64 => now_unix_ms(); } }

struct TsoState(u64, u32, u64, GlobalTs);
struct TsoCfg(Arc<dyn TsoWindowBackend>, Arc<dyn ClockSource>, u64);
type AsyncLock = tokio::sync::Mutex<()>;
pub struct TsoServer(TsoCfg, Mutex<TsoState>, AtomicBool, AsyncLock, watch::Sender<bool>);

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

#[derive(Clone)]
pub struct TsoBatchClient(Arc<TsoServer>);
impl TsoBatchClient {
    fns! {
        pub fn from_local(server: Arc<TsoServer>, _wait_us: u64) -> Self => Self(server);
        pub fn local_server(&self) -> Option<&Arc<TsoServer>> => Some(&self.0);
        pub fn shutdown(&self) => self.0.shutdown();
        pub fn advance_at_least(&self, ts: u64) => self.0.advance_at_least(GlobalTs(ts));
        pub async fn allocate_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> => self.0.allocate_batch(count.clamp(1, 65_536)).await;
        pub async fn allocate(&self) -> DbResult<GlobalTs> => self.0.allocate_one().await;
        pub async fn try_advance_at_least(&self, ts: u64) -> DbResult<()> => self.0.advance_durable(GlobalTs(ts)).await;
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
}
