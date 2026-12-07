use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde_json::json;
use simpledb_common::NodeRole;
use simpledb_common::config::HaConfig;
use simpledb_storage::{
    ClaimedLease, LeaseBackend, LeaseWatchEvent, PrimaryStorage, StorageEngine, build_lease_backend,
};
use tokio::sync::{mpsc, watch};

use crate::server::{AppState, build_node_runtime};
use crate::tls::build_http_client;

fn demote_primary(state: &AppState) {
    state.ha_demoted.store(true, Ordering::Release);
    if let Some(p) = state.primary_storage() { p.mark_fenced(); }
}

async fn recv_failover_opt(rx: &mut Option<mpsc::Receiver<LeaseWatchEvent>>) -> Option<LeaseWatchEvent> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

/// Primary HA lease loop supporting both ObjectStore and etcd KeepAlive with local TTL self-fencing (INV-GA-02).
pub fn spawn_primary_lease_loop(
    state: AppState, ha: HaConfig, advertise_url: String,
    initial_lease: Option<ClaimedLease>, shutdown_rx: watch::Receiver<bool>,
) {
    spawn_primary_lease_loop_with_backend(state, ha, advertise_url, initial_lease, None, shutdown_rx);
}

pub(crate) fn spawn_primary_lease_loop_with_backend(
    state: AppState, ha: HaConfig, advertise_url: String,
    initial_lease: Option<ClaimedLease>, existing_coord: Option<Arc<dyn LeaseBackend>>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let coord = match existing_coord {
            Some(c) => c,
            None => match build_lease_backend(&state.storage_cfg.coordinator, Some(&state.storage_cfg.object_store)).await {
                Ok(c) => c,
                Err(_) => {
                    tracing::error!("HA primary failed to connect lease coordinator — self-fencing");
                    demote_primary(&state);
                    return;
                }
            },
        };
        let ttl_ms = ha.lease_ttl_ms.max(600);
        let ttl = Duration::from_millis(ttl_ms);
        let fence_ttl = ttl.mul_f64(0.8);
        let renew_every = Duration::from_millis((ttl_ms / 3).max(100));

        let mut lease = match initial_lease {
            Some(l) => l,
            None => {
                let mut claimed = None;
                for _ in 0..8 {
                    let epoch = state.sql().storage().writer_epoch();
                    match coord.try_claim_next_term(ha.node_id.clone(), advertise_url.clone(), epoch, ttl_ms).await {
                        Ok(Some(l)) => { claimed = Some(l); break; }
                        Ok(None) => tokio::time::sleep(Duration::from_millis(50)).await,
                        Err(e) => { tracing::warn!("HA initial lease claim failed: {e}"); break; }
                    }
                }
                let Some(l) = claimed else {
                    tracing::error!("HA primary failed to acquire initial lease term — self-fencing");
                    demote_primary(&state);
                    return;
                };
                l
            }
        };
        let term = lease.record.term;
        state.ha_term.store(term, Ordering::Release);
        {
            let (st, ha_c, adv) = (state.clone(), ha.clone(), advertise_url.clone());
            tokio::spawn(async move { notify_router_primary(&st, &ha_c, &adv, term).await; });
        }

        let mut last_renew_ok = Instant::now();
        let mut ticker = tokio::time::interval(renew_every);
        loop {
            tokio::select! {
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        // Voluntarily revoke lease on graceful shutdown for sub-100ms etcd failover!
                        let _ = coord.revoke_lease(&lease).await;
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let rt = state.current_runtime();
                    if rt.role != NodeRole::Primary {
                        let _ = coord.revoke_lease(&lease).await;
                        break;
                    }
                    if rt.primary_storage.as_ref().is_some_and(|p| p.is_fenced()) {
                        demote_primary(&state);
                        let _ = coord.revoke_lease(&lease).await;
                        break;
                    }
                    let epoch = rt.sql.storage().writer_epoch();
                    match coord.renew_lease(&mut lease, epoch).await {
                        Ok(true) => { last_renew_ok = Instant::now(); }
                        Ok(false) => {
                            tracing::warn!("HA primary term {} preempted or lease expired — stepping down & fencing", lease.record.term);
                            demote_primary(&state);
                            let _ = coord.revoke_lease(&lease).await;
                            if let Some(p) = &rt.primary_storage { let _ = p.graceful_shutdown().await; }
                            break;
                        }
                        Err(e) => {
                            tracing::warn!("HA lease renewal error: {e}");
                            // INV-GA-02 & Section 5.1: Self-fence if lease cannot be renewed within 0.8 * TTL!
                            if last_renew_ok.elapsed() >= fence_ttl {
                                tracing::error!("HA lease TTL approaching expiry without renewal — self-fencing primary");
                                demote_primary(&state);
                                let _ = coord.revoke_lease(&lease).await;
                                break;
                            }
                        }
                    }
                }
            }
        }
    })
}

/// Clock-skew-free Standby auto-failover loop supporting sub-100ms etcd Watch triggers + polling fallback (INV-GA-01A/B).
pub fn spawn_standby_failover_loop(
    state: AppState, ha: HaConfig, advertise_url: String,
    follower_stop_tx: watch::Sender<bool>, mut shutdown_rx: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let Ok(coord) = build_lease_backend(&state.storage_cfg.coordinator, Some(&state.storage_cfg.object_store)).await else { return; };
        let Ok(client) = build_http_client(state.client_tls.as_ref(), 4, 2) else { return; };
        let ttl = Duration::from_millis(ha.lease_ttl_ms.max(600));
        let poll = Duration::from_millis((ha.lease_ttl_ms / 4).clamp(100, 500));
        let mut failover_rx = coord.subscribe_failover_trigger(shutdown_rx.clone()).await.ok().flatten();

        let (mut last_seen_key, mut last_progress) = (None::<(u64, u64)>, Instant::now());
        let mut ticker = tokio::time::interval(poll);
        loop {
            let immediate_trigger = tokio::select! {
                res = shutdown_rx.changed() => { if res.is_err() || *shutdown_rx.borrow() { break; } continue; }
                ev = recv_failover_opt(&mut failover_rx) => match ev {
                    Some(LeaseWatchEvent::ExpiredOrDeleted) => true,
                    Some(LeaseWatchEvent::Updated(rec)) => {
                        last_seen_key = Some((rec.term, rec.lease_seq));
                        last_progress = Instant::now();
                        continue;
                    }
                    None => { failover_rx = None; continue; }
                },
                _ = ticker.tick() => false,
            };

            if state.role() == NodeRole::Primary { break; }
            if !immediate_trigger {
                let Ok(lease_opt) = coord.read_lease().await else { continue; };
                let (cur_key, leader_url) = match &lease_opt {
                    Some(l) => (Some((l.term, l.lease_seq)), Some(l.advertise_url.as_str())),
                    None => (None, None),
                };
                if cur_key != last_seen_key { last_seen_key = cur_key; last_progress = Instant::now(); continue; }
                if last_progress.elapsed() < ttl { continue; }
                if last_progress.elapsed() < ttl * 2
                    && let Some(url) = leader_url
                    && url.trim_end_matches('/') != advertise_url.trim_end_matches('/')
                    && tokio::time::timeout(Duration::from_millis(400), async {
                        let resp = client.get(format!("{}/v1/health", url.trim_end_matches('/'))).timeout(Duration::from_millis(400)).send().await.ok()?;
                        if !resp.status().is_success() { return None; }
                        let body: serde_json::Value = resp.json().await.ok()?;
                        (body.get("role").and_then(|v| v.as_str()) == Some("primary")).then_some(())
                    }).await.ok().flatten().is_some()
                { continue; }
            }

            let claimed = match coord.try_claim_term_only(ha.node_id.clone(), advertise_url.clone(), 0, ha.lease_ttl_ms).await {
                Ok(Some(l)) => l,
                Ok(None) => { last_progress = Instant::now(); continue; }
                Err(e) => { tracing::warn!("HA term claim error: {e}"); continue; }
            };

            // INV-GA-01A/B: Open PrimaryStorage + build runtime BEFORE publishing lease, with ha_demoted write-fence during swap!
            match PrimaryStorage::open_with_lease_context(state.storage_cfg.clone(), claimed.record.term, claimed.backend_lease_id).await {
                Ok(primary) => {
                    let new_epoch = primary.writer_epoch();
                    let mut active_lease = claimed;
                    active_lease.record.writer_epoch = new_epoch;
                    match build_node_runtime(state.cell_id.clone(), NodeRole::Primary, primary.clone(), Some(primary.clone()), &state.storage_cfg, state.txn_cfg.clone()).await {
                        Ok(new_rt) => {
                            let old_rt = state.current_runtime();
                            state.ha_demoted.store(true, Ordering::Release);
                            state.swap_runtime(new_rt);
                            match coord.publish_lease(&active_lease).await {
                                Ok(true) => {
                                    let _ = follower_stop_tx.send(true);
                                    state.ha_term.store(active_lease.record.term, Ordering::Release);
                                    state.ha_demoted.store(false, Ordering::Release);
                                    state.diagnostics.record_audit("ha.promote", &ha.node_id, None, &state.cell_id, "ok", format!("term={} writer_epoch={} url={advertise_url}", active_lease.record.term, new_epoch));
                                    let jh = spawn_primary_lease_loop_with_backend(state.clone(), ha.clone(), advertise_url.clone(), Some(active_lease), Some(coord.clone()), state.lease_shutdown_rx.clone());
                                    *state.ha_lease_handle.lock().await = Some(jh);
                                    break;
                                }
                                Ok(false) | Err(_) => {
                                    state.swap_runtime(old_rt);
                                    state.ha_demoted.store(false, Ordering::Release);
                                    tracing::warn!("HA promotion term {} preempted before publish — aborting promotion", active_lease.record.term);
                                    let _ = coord.revoke_lease(&active_lease).await;
                                    primary.mark_fenced();
                                    let _ = primary.graceful_shutdown().await;
                                    last_progress = Instant::now();
                                    continue;
                                }
                            }
                        }
                        Err(e) => {
                            let _ = coord.revoke_lease(&active_lease).await;
                            primary.mark_fenced();
                            let _ = primary.graceful_shutdown().await;
                            tracing::error!("HA promotion runtime build failed: {e}");
                        }
                    }
                }
                Err(e) => {
                    let _ = coord.revoke_lease(&claimed).await;
                    tracing::error!("HA promotion PrimaryStorage::open failed: {e}");
                }
            }
        }
    });
}

async fn notify_router_primary(state: &AppState, ha: &HaConfig, advertise_url: &str, term: u64) {
    let Some(ref rurl) = ha.router_url else { return; };
    let Ok(client) = build_http_client(state.client_tls.as_ref(), 4, 2) else { return; };
    let endpoint = format!("{}/v1/router/cells/{}/primary", rurl.trim_end_matches('/'), state.cell_id);
    let mut rb = client.put(&endpoint).timeout(Duration::from_secs(3)).json(&json!({ "primary_url": advertise_url, "term": term }));
    if let Some(ref tok) = ha.router_admin_token { rb = rb.header("authorization", format!("Bearer {tok}")); }
    if let Err(e) = rb.send().await { tracing::warn!("HA router notification failed: {e}"); }
}
