use std::sync::Arc; use std::sync::atomic::Ordering; use std::time::{Duration, Instant}; use serde_json::json;
use simpledb_common::NodeRole; use simpledb_common::config::HaConfig;
use simpledb_storage::{ClaimedLease, LeaseBackend, LeaseWatchEvent, PrimaryStorage, StorageEngine, build_lease_backend};
use tokio::sync::{mpsc, watch}; use crate::server::{AppState, build_node_runtime}; use crate::tls::build_http_client;
fn demote_primary(state: &AppState) { state.ha_demoted.store(true, Ordering::Release);
    if let Some(p) = state.primary_storage() { p.mark_fenced(); } }
pub(crate) async fn probe_primary_alive(client: &reqwest::Client, url: &str) -> bool {
    tokio::time::timeout(Duration::from_millis(400), async {
        let resp = client.get(format!("{}/v1/health", url.trim_end_matches('/'))).timeout(Duration::from_millis(400)).send().await.ok()?;
        resp.status().is_success().then_some(())?; let body: serde_json::Value = resp.json().await.ok()?;
        (body.get("role").and_then(|v| v.as_str()) == Some("primary")).then_some(()) }).await.ok().flatten().is_some() }
async fn recv_failover_opt(rx: &mut Option<mpsc::Receiver<LeaseWatchEvent>>) -> Option<LeaseWatchEvent> {
    match rx { Some(r) => r.recv().await, None => std::future::pending().await } }
pub fn spawn_primary_lease_loop(state: AppState, ha: HaConfig, advertise_url: String, initial_lease: Option<ClaimedLease>, shutdown_rx: watch::Receiver<bool>) {
    spawn_primary_lease_loop_with_backend(state, ha, advertise_url, initial_lease, None, shutdown_rx); }
pub(crate) fn spawn_primary_lease_loop_with_backend(
state: AppState, ha: HaConfig, advertise_url: String, initial_lease: Option<ClaimedLease>,
existing_coord: Option<Arc<dyn LeaseBackend>>, mut shutdown_rx: watch::Receiver<bool>, ) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move { let coord = match existing_coord { Some(c) => c,
            None => match build_lease_backend(&state.storage_cfg.coordinator, Some(&state.storage_cfg.object_store)).await {
            Ok(c) => c, Err(_) => { tracing::error!("HA primary failed to connect lease coordinator — self-fencing"); demote_primary(&state); return; }
            }, }; let ttl_ms = ha.lease_ttl_ms.max(600);
        let (fence_ttl, renew_every) = (Duration::from_millis(ttl_ms).mul_f64(0.8), Duration::from_millis((ttl_ms / 3).max(100)));
        let mut lease = match initial_lease { Some(l) => l, None => { let mut claimed = None; for _ in 0..8 {
            match coord.try_claim_next_term(ha.node_id.clone(), advertise_url.clone(), state.sql().storage().writer_epoch(), ttl_ms).await {
            Ok(Some(l)) => { claimed = Some(l); break; } Ok(None) => tokio::time::sleep(Duration::from_millis(50)).await,
            Err(e) => { tracing::warn!("HA initial lease claim failed: {e}"); break; } } }
            let Some(l) = claimed else { tracing::error!("HA primary failed to acquire initial lease term — self-fencing"); demote_primary(&state); return; };
            l } }; let term = lease.record.term; state.ha_term.store(term, Ordering::Release);
        { let (st, ha_c, adv) = (state.clone(), ha.clone(), advertise_url.clone()); tokio::spawn(async move { notify_router_primary(&st, &ha_c, &adv, term).await; }); }
        let (mut last_renew_ok, mut ticker) = (lease.claimed_at, tokio::time::interval(renew_every));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        async fn fence_primary(state: &AppState, rt: &crate::server::NodeRuntime, coord: &Arc<dyn LeaseBackend>, lease: &ClaimedLease) {
            demote_primary(state);
            let _ = tokio::time::timeout(Duration::from_secs(2), coord.revoke_lease(lease)).await;
            if let Some(p) = &rt.primary_storage { let _ = tokio::time::timeout(Duration::from_secs(2), p.graceful_shutdown()).await; }
        }
        loop {
            if *shutdown_rx.borrow() {
                let _ = tokio::time::timeout(Duration::from_secs(2), coord.revoke_lease(&lease)).await;
                break;
            }
            let eff_deadline = {
                let local_dl = last_renew_ok + fence_ttl;
                coord.fence_deadline(&lease).map_or(local_dl, |dl| dl.min(local_dl))
            };
            if Instant::now() >= eff_deadline {
                tracing::error!("HA lease fence deadline reached without renewal — self-fencing primary");
                let rt = state.current_runtime();
                fence_primary(&state, &rt, &coord, &lease).await;
                break;
            }
            tokio::select! {
            res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() { let _ = tokio::time::timeout(Duration::from_secs(2), coord.revoke_lease(&lease)).await; break; },
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(eff_deadline)) => {
                tracing::error!("HA lease fence deadline reached without renewal — self-fencing primary");
                let rt = state.current_runtime();
                fence_primary(&state, &rt, &coord, &lease).await;
                break;
            }
            _ = ticker.tick() => { let rt = state.current_runtime();
            if rt.role != NodeRole::Primary { let _ = tokio::time::timeout(Duration::from_secs(2), coord.revoke_lease(&lease)).await; break; }
            if rt.primary_storage.as_ref().is_some_and(|p| p.is_fenced()) { demote_primary(&state); let _ = tokio::time::timeout(Duration::from_secs(2), coord.revoke_lease(&lease)).await; break; }
            let eff_dl = {
                let local_dl = last_renew_ok + fence_ttl;
                coord.fence_deadline(&lease).map_or(local_dl, |dl| dl.min(local_dl))
            };
            let rem = eff_dl.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                tracing::error!("HA lease TTL approaching expiry without renewal — self-fencing primary");
                fence_primary(&state, &rt, &coord, &lease).await;
                break;
            }
            let renew_started = Instant::now();
            match tokio::time::timeout(rem, coord.renew_lease(&mut lease, rt.sql.storage().writer_epoch())).await {
                Ok(Ok(true)) => last_renew_ok = renew_started,
                Ok(Ok(false)) => { tracing::warn!("HA primary term {} preempted or lease expired — stepping down & fencing", lease.record.term);
                    fence_primary(&state, &rt, &coord, &lease).await; break; }
                Ok(Err(e)) => {
                    tracing::warn!("HA lease renewal error: {e}");
                    if Instant::now() >= eff_dl { tracing::error!("HA lease TTL approaching expiry without renewal — self-fencing primary"); fence_primary(&state, &rt, &coord, &lease).await; break; }
                }
                Err(_) => {
                    tracing::error!("HA lease renewal timed out past fence deadline — self-fencing primary");
                    fence_primary(&state, &rt, &coord, &lease).await; break;
                }
            } } } } }) }
pub fn spawn_standby_failover_loop(state: AppState, ha: HaConfig, advertise_url: String, follower_stop_tx: watch::Sender<bool>, mut shutdown_rx: watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client = match build_http_client(state.client_tls.as_ref(), 4, 2) {
            Ok(c) => c,
            Err(e) => { tracing::error!("HA standby HTTP client init failed: {e}"); return; }
        };
        let coord = loop {
            if *shutdown_rx.borrow() { return; }
            match build_lease_backend(&state.storage_cfg.coordinator, Some(&state.storage_cfg.object_store)).await {
                Ok(c) => break c,
                Err(e) => {
                    tracing::warn!("HA standby lease coordinator init failed (retrying): {e}");
                    tokio::select! {
                        res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() { return; },
                        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                    }
                }
            }
        };
        let ttl_ms = ha.lease_ttl_ms.max(600);
        let (ttl, mut ticker) = (Duration::from_millis(ttl_ms), tokio::time::interval(Duration::from_millis((ttl_ms / 4).clamp(100, 500))));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (mut failover_rx, mut last_seen_key, mut last_progress) = (coord.subscribe_failover_trigger(shutdown_rx.clone()).await.ok().flatten(), None::<(u64, u64)>, Instant::now());
        loop {
            if *shutdown_rx.borrow() || state.role() == NodeRole::Primary { break; }
            let immediate_trigger = tokio::select! {
            res = shutdown_rx.changed() => { if res.is_err() || *shutdown_rx.borrow() { break; } continue; }
            ev = recv_failover_opt(&mut failover_rx) => match ev { Some(LeaseWatchEvent::ExpiredOrDeleted) => true,
            Some(LeaseWatchEvent::Updated(rec)) => { last_seen_key = Some((rec.term, rec.lease_seq)); last_progress = Instant::now(); continue; }
            None => { failover_rx = None; continue; } }, _ = ticker.tick() => false, }; if *shutdown_rx.borrow() || state.role() == NodeRole::Primary { break; }
            let expected_term = if !immediate_trigger { let Ok(lease_opt) = coord.read_lease().await else { continue; };
            let (cur_key, leader_url) = match &lease_opt { Some(l) => (Some((l.term, l.lease_seq)), Some(l.advertise_url.as_str())), None => (None, None) };
            if cur_key != last_seen_key { last_seen_key = cur_key; last_progress = Instant::now(); continue; }
            if last_progress.elapsed() < ttl { continue; }
            if last_progress.elapsed() < ttl * 2 && let Some(url) = leader_url && url.trim_end_matches('/') != advertise_url.trim_end_matches('/') && probe_primary_alive(&client, url).await { continue; }
            Some(lease_opt.as_ref().map_or(0, |l| l.term))
            } else { None };
            let claim_res = match expected_term {
                Some(exp) => coord.try_claim_term_after(exp, ha.node_id.clone(), advertise_url.clone(), 0, ttl_ms).await,
                None => coord.try_claim_term_only(ha.node_id.clone(), advertise_url.clone(), 0, ttl_ms).await,
            };
            let claimed = match claim_res {
            Ok(Some(l)) => l, Ok(None) => { last_progress = Instant::now(); continue; } Err(e) => { tracing::warn!("HA term claim error: {e}"); continue; }
            };
            if *shutdown_rx.borrow() { let _ = coord.revoke_lease(&claimed).await; break; }
            match PrimaryStorage::open_with_lease_context(state.storage_cfg.clone(), claimed.record.term, claimed.backend_lease_id).await {
            Ok(primary) => { let (new_epoch, mut active_lease) = (primary.writer_epoch(), claimed);
            active_lease.record.writer_epoch = new_epoch;
            let _ = primary.clear_orphan_pins(&["migration_", "pitr_clone_", crate::dump::DUMP_PIN_PREFIX]).await;
            match build_node_runtime(state.cell_id.clone(), NodeRole::Primary, primary.clone(), Some(primary.clone()), &state.storage_cfg, state.txn_cfg.clone()).await {
            Ok(new_rt) => {
            if *shutdown_rx.borrow() {
                let _ = coord.revoke_lease(&active_lease).await; primary.mark_fenced(); let _ = primary.graceful_shutdown().await; break;
            }
            if matches!(coord.publish_lease(&mut active_lease).await, Ok(true)) {
            let _ha_guard = state.ha_lifecycle_lock.lock().await;
            if *shutdown_rx.borrow() {
                drop(_ha_guard);
                let _ = coord.revoke_lease(&active_lease).await; primary.mark_fenced(); let _ = primary.graceful_shutdown().await; break;
            }
            let _ = follower_stop_tx.send(true);
            state.ha_term.store(active_lease.record.term, Ordering::Release);
            state.ha_demoted.store(false, Ordering::Release);
            state.swap_runtime(new_rt);
            state.diagnostics.record_audit("ha.promote", &ha.node_id, None, &state.cell_id, "ok", format!("term={} writer_epoch={new_epoch} url={advertise_url}", active_lease.record.term));
            *state.ha_lease_handle.lock().await = Some(spawn_primary_lease_loop_with_backend(state.clone(), ha.clone(), advertise_url.clone(), Some(active_lease), Some(coord.clone()), state.lease_shutdown_rx.clone()));
            break; }
            tracing::warn!("HA promotion term {} preempted before publish — aborting promotion", active_lease.record.term);
            let _ = coord.revoke_lease(&active_lease).await; primary.mark_fenced(); let _ = primary.graceful_shutdown().await; last_progress = Instant::now();
            }
            Err(e) => { let _ = coord.revoke_lease(&active_lease).await; primary.mark_fenced(); let _ = primary.graceful_shutdown().await; tracing::error!("HA promotion runtime build failed: {e}"); }
            } } Err(e) => { let _ = coord.revoke_lease(&claimed).await; tracing::error!("HA promotion PrimaryStorage::open failed: {e}"); }
            } } }) }
async fn notify_router_primary(state: &AppState, ha: &HaConfig, advertise_url: &str, term: u64) {
    let Some(ref rurl) = ha.router_url else { return; };
    let Ok(client) = build_http_client(state.client_tls.as_ref(), 4, 2) else { return; };
    let url = format!("{}/v1/router/cells/{}/primary", rurl.trim_end_matches('/'), state.cell_id);
    for attempt in 0..5u32 {
        let mut rb = client.put(&url).timeout(Duration::from_secs(3)).json(&json!({ "primary_url": advertise_url, "term": term }));
        if let Some(ref tok) = ha.router_admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
        match rb.send().await {
            Ok(resp) if resp.status().is_success() => return,
            Ok(resp) => tracing::warn!(attempt, status = %resp.status(), "HA router notification returned non-success"),
            Err(e) => tracing::warn!(attempt, "HA router notification failed: {e}"),
        }
        if attempt + 1 < 5 { tokio::time::sleep(Duration::from_millis(100u64 << attempt)).await; }
    } }
