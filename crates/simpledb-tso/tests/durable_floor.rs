use async_trait::async_trait;
use simpledb_common::timestamp::{GlobalTs, TSO_MAX_LOGICAL, TSO_MAX_PHYSICAL_MS};
use simpledb_common::{DbError, DbResult};
use simpledb_tso::{ClockSource, MemoryTsoBackend, TsoBatchClient, TsoServer, TsoWindowBackend};
use std::sync::Arc;
use tokio::sync::Notify;

struct FixedClock;

impl ClockSource for FixedClock {
    fn now_ms(&self) -> u64 {
        1_000
    }
}

async fn start(backend: Arc<dyn TsoWindowBackend>) -> Arc<TsoServer> {
    TsoServer::start_with_clock(backend, Arc::new(FixedClock), 500)
        .await
        .unwrap()
}

#[tokio::test]
async fn acknowledged_floor_survives_restart_without_another_allocation() {
    for floor in [
        GlobalTs::compose(1_499, TSO_MAX_LOGICAL),
        GlobalTs::compose(1_500, 0),
        GlobalTs::compose(2_000, 1),
    ] {
        let backend = MemoryTsoBackend::new(0);
        let server = start(backend.clone()).await;
        let client = TsoBatchClient::from_local(server, 0);
        client.try_advance_at_least(floor.as_u64()).await.unwrap();
        client.shutdown();
        assert!(backend.current_window_ms() > floor.physical_ms());
        let restarted = start(backend).await;
        assert!(restarted.allocate_one().await.unwrap() > floor);
    }
}

#[tokio::test]
async fn synchronous_floor_requires_coverage_but_hint_can_defer() {
    let backend = MemoryTsoBackend::new(0);
    let server = start(backend.clone()).await;
    let floor = GlobalTs::compose(1_499, TSO_MAX_LOGICAL);
    assert!(matches!(
        server.try_advance_at_least(floor),
        Err(DbError::TsoUnavailable(_))
    ));
    server.advance_at_least(floor);
    let first = server.allocate_one().await.unwrap();
    assert!(first > floor && first.as_u64() % 2 == 0);
    assert!(backend.current_window_ms() > first.physical_ms());
}

// Hold the renewal while other calls inspect and update the current window.
struct GatedWindow {
    backend: Arc<MemoryTsoBackend>,
    entered: Notify,
    release: Notify,
    fail: bool,
}

#[async_trait]
impl TsoWindowBackend for GatedWindow {
    async fn load_window_ms(&self) -> DbResult<u64> {
        self.backend.load_window_ms().await
    }

    async fn advance_window_ms(&self, exp: u64, next: u64) -> DbResult<bool> {
        if exp != 0 {
            self.entered.notify_one();
            self.release.notified().await;
            if self.fail {
                return Err(DbError::TsoUnavailable("window write failed".into()));
            }
        }
        self.backend.advance_window_ms(exp, next).await
    }
}

#[tokio::test]
async fn window_io_precedes_confirmation_and_failed_advance_preserves_cursor() {
    for fail in [true, false] {
        let backend = Arc::new(GatedWindow {
            backend: MemoryTsoBackend::new(0),
            entered: Notify::new(),
            release: Notify::new(),
            fail,
        });
        let server = start(backend.clone()).await;
        let client = TsoBatchClient::from_local(server.clone(), 0);
        let floor = GlobalTs::compose(2_000, 1);
        let advance = client.try_advance_at_least(floor.as_u64());
        tokio::pin!(advance);
        tokio::select! {
            result = &mut advance => panic!("returned before renewal: {result:?}"),
            _ = backend.entered.notified() => {}
        }
        let smaller = GlobalTs::compose(1_100, 7);
        client.try_advance_at_least(smaller.as_u64()).await.unwrap();
        assert!(server.peek_latest() < floor);
        backend.release.notify_one();
        let outcome = advance.await;
        if fail {
            assert!(matches!(outcome, Err(DbError::TsoUnavailable(_))));
            let next = server.allocate_one().await.unwrap();
            assert!(smaller < next && next < floor);
        } else {
            outcome.unwrap();
            assert!(server.allocate_one().await.unwrap() > floor);
        }
    }
}

#[tokio::test]
async fn exhausted_clock_cannot_reissue_saturated_timestamps() {
    let backend = MemoryTsoBackend::new(TSO_MAX_PHYSICAL_MS);
    let result = TsoServer::start_with_clock(backend.clone(), Arc::new(FixedClock), 500).await;
    assert!(matches!(result, Err(DbError::TsoUnavailable(_))));
    assert_eq!(backend.current_window_ms(), TSO_MAX_PHYSICAL_MS);
}
