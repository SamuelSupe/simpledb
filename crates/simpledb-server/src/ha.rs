use crate::server::{AppState, NodeRuntime, build_node_runtime_with_resources};
use crate::tls::{build_http_client, wait_shutdown};
use crate::{busy_err, skip_interval, with_bearer};
use serde_json::json;
use simpledb_common::config::{ClientTlsConfig, CoordinatorConfig, HaConfig, StorageConfig};
use simpledb_common::{DbResult, NodeRole};
use simpledb_storage::{ClaimedLease, LeaseBackend, LeaseWatchEvent, PrimaryStorage, StorageEngine, StorageRuntimeHooks, build_lease_backend};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::{Duration, Instant};
use tokio::{sync::{mpsc, watch}, task::JoinHandle};
pub(crate) const ORPHAN_PINS: &[&str] = &["migration_", "pitr_clone_", crate::dump::DUMP_PIN_PREFIX];
fns! {
    fn demote_primary(s: &AppState, reason: &'static str) {
        s.ha_demoted.store(true, Ordering::Release);
        if let Some(p) = s.primary_storage() { p.mark_fenced_for(reason); }
    }
    fn eff_dl(c: &Arc<dyn LeaseBackend>, l: &ClaimedLease, local: Instant) -> Instant { c.fence_deadline(l).map_or(local, |dl| dl.min(local)) }
}
afns! {
    async fn revoke_2s(c: &Arc<dyn LeaseBackend>, l: &ClaimedLease) {
        match tokio::time::timeout(Duration::from_secs(2), c.revoke_lease(l)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(term=l.record.term, lease=?l.backend_lease_id, error=%e, "HA revoke failed"),
            Err(_) => tracing::warn!(term=l.record.term, lease=?l.backend_lease_id, "HA revoke timeout"),
        }
    }
    async fn fence_primary(s: &AppState, ha: &HaConfig, adv: &str, rt: &Arc<NodeRuntime>, c: &Arc<dyn LeaseBackend>, l: &ClaimedLease, reason: &'static str) {
        if !Arc::ptr_eq(&s.current_runtime(), rt) { revoke_2s(c, l).await; return; }
        demote_primary(s, reason);
        tracing::warn!(ls=%s.cell_id, node=%ha.node_id, term=l.record.term, lease=?l.backend_lease_id, seq=l.record.lease_seq, reason, "HA revoking primary lease");
        rt.control.shutdown(); revoke_2s(c, l).await;
        if ha.auto_promote && let Some(p) = &rt.primary_storage {
            p.retire_primary();
            // A session loss may outlast the first reopen attempt. Stay fenced and
            // keep trying until shutdown or another lifecycle transition wins.
            let mut stop = s.shutdown_rx.clone();
            while !*stop.borrow() && !*s.lease_shutdown_rx.borrow() && Arc::ptr_eq(&s.current_runtime(), rt) {
                let mut hooks = s.runtime_hooks.clone();
                if hooks.shared_cache.is_none() { hooks.shared_cache = Some(p.tiered_cache()); }
                let mut cfg = s.storage_cfg.clone();
                cfg.local_append_wal = false;
                let result = tokio::select! {
                    _ = wait_shutdown(&mut stop) => return,
                    result = simpledb_storage::ReplicaStorage::open_with_hooks(cfg, hooks) => result,
                };
                if let Ok(rep) = result {
                    if let Ok(new_rt) = build_node_runtime_with_resources(s.cell_id.clone(), NodeRole::Replica, rep.clone(), None, Some(rep.clone()), &s.storage_cfg, s.txn_cfg.clone(), s.runtime_hooks.mem_budget.clone(), s.shared_sql_plans.clone()).await {
                        let _hg = s.ha_lifecycle_lock.lock().await;
                        if *stop.borrow() || *s.lease_shutdown_rx.borrow() || !Arc::ptr_eq(&s.current_runtime(), rt) {
                            rep.stop_background_sync();
                            return;
                        }
                        s.swap_runtime(new_rt);
                        s.ha_demoted.store(false, Ordering::Release);
                        resume_standby(s, ha.clone(), adv.to_owned(), rep);
                        s.diagnostics.record_audit("ha.demote_to_replica", &ha.node_id, None, &s.cell_id, "ok", format!("term={} url={adv}", l.record.term));
                        return;
                    }
                    rep.stop_background_sync();
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            return;
        }
        if let Some(p) = &rt.primary_storage { let _ = tokio::time::timeout(Duration::from_secs(2), p.graceful_shutdown()).await; }
    }
    pub(crate) async fn abort_primary(p: &PrimaryStorage, c: &Arc<dyn LeaseBackend>, l: &ClaimedLease) {
        p.mark_fenced(); revoke_2s(c, l).await; let _ = tokio::time::timeout(Duration::from_secs(2), p.graceful_shutdown()).await;
    }
    async fn open_primary_for_lease_with_hooks(cfg: &StorageConfig, coord: &Arc<dyn LeaseBackend>, lease: &mut ClaimedLease, hooks: StorageRuntimeHooks) -> DbResult<Arc<PrimaryStorage>> {
        let p = match PrimaryStorage::open_with_hooks(cfg.clone(), lease.record.term, lease.backend_lease_id, hooks).await {
            Ok(p) => p, Err(e) => { revoke_2s(coord, lease).await; return Err(e); }
        }; lease.record.writer_epoch = p.writer_epoch(); let _ = p.clear_orphan_pins(ORPHAN_PINS).await; Ok(p)
    }
    async fn probe_primary_alive(cli: &reqwest::Client, url: &str) -> bool {
        tokio::time::timeout(Duration::from_millis(400), async {
            let r = cli.get(format!("{}/v1/health", url.trim_end_matches('/'))).timeout(Duration::from_millis(400)).send().await.ok()?;
            r.status().is_success().then_some(())?; let b: serde_json::Value = r.json().await.ok()?;
            (b.get("role").and_then(|v| v.as_str()) == Some("primary")).then_some(())
        }).await.ok().flatten().is_some()
    }
    async fn recv_failover(rx: &mut Option<mpsc::Receiver<LeaseWatchEvent>>) -> Option<LeaseWatchEvent> {
        match rx { Some(r) => r.recv().await, None => std::future::pending().await }
    }
    pub(crate) async fn connect_lease_until_shutdown(cfg: &StorageConfig, sd: &mut watch::Receiver<bool>) -> Option<Arc<dyn LeaseBackend>> {
        loop {
            ret_if!(*sd.borrow(), None); match build_lease_backend(&cfg.coordinator, Some(&cfg.object_store)).await {
                Ok(c) => return Some(c), Err(e) => {
                    tracing::warn!("HA coord init failed: {e}");
                    tokio::select! { _ = wait_shutdown(sd) => return None, _ = tokio::time::sleep(Duration::from_millis(500)) => {} }
                }
            }
        }
    }
    pub(crate) async fn claim_startup_primary(cfg: &StorageConfig, ha: &HaConfig, adv: &str, ctls: Option<&ClientTlsConfig>) -> DbResult<(Arc<PrimaryStorage>, ClaimedLease, Arc<dyn LeaseBackend>)> {
        claim_startup_primary_with_hooks(cfg, ha, adv, ctls, StorageRuntimeHooks::default()).await
    }
    pub(crate) async fn claim_startup_primary_with_hooks(cfg: &StorageConfig, ha: &HaConfig, adv: &str, ctls: Option<&ClientTlsConfig>, hooks: StorageRuntimeHooks) -> DbResult<(Arc<PrimaryStorage>, ClaimedLease, Arc<dyn LeaseBackend>)> {
        let coord = build_lease_backend(&cfg.coordinator, Some(&cfg.object_store)).await?;
        if matches!(cfg.coordinator, CoordinatorConfig::ObjectStore) && let Some(cur) = coord.read_lease().await?
            && cur.advertise_url.trim_end_matches('/') != adv.trim_end_matches('/')
            && let Ok(cli) = build_http_client(ctls, 2, 1) && probe_primary_alive(&cli, &cur.advertise_url).await
        { return Err(busy_err(format!("HA primary term {} is already active at {}", cur.term, cur.advertise_url))); }
        let (ttl_ms, mut claimed) = (ha.lease_ttl_ms.max(600), None); for _ in 0..8 {
            if let Some(l) = coord.try_claim_term_only(ha.node_id.clone(), adv.into(), 0, ttl_ms).await? { claimed = Some(l); break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut lease = claimed.ok_or_else(|| busy_err("HA primary failed to acquire initial lease term — another leader is active"))?;
        let primary = open_primary_for_lease_with_hooks(cfg, &coord, &mut lease, hooks).await?; if !matches!(coord.publish_lease(&mut lease).await, Ok(true)) {
            abort_primary(&primary, &coord, &lease).await;
            return Err(busy_err(format!("HA primary term {} preempted before publish", lease.record.term)));
        }
        let fence_ttl = Duration::from_millis(ttl_ms).mul_f64(0.8);
        if let Err(e) = primary.bind_lease_fence(coord.clone(), &lease, fence_ttl) { abort_primary(&primary, &coord, &lease).await; return Err(e); }
        Ok((primary, lease, coord))
    }
    async fn try_promote_standby(state: &AppState, ha: &HaConfig, adv: &str, coord: Arc<dyn LeaseBackend>, (exp, ttl_ms): (Option<u64>, u64), f_stop: &watch::Sender<bool>, sd: &watch::Receiver<bool>) -> bool {
        let cfg = state.storage_cfg.clone();
        #[cfg(feature = "managed")]
        let (mut cfg, mut coord) = (cfg, coord);
        #[cfg(feature = "managed")]
        if let CoordinatorConfig::Etcd(ec) = &cfg.coordinator && let Some(live) = simpledb_storage::coord::etcd::promotion_endpoints(ec).await {
            cfg.coordinator = CoordinatorConfig::Etcd(live); match build_lease_backend(&cfg.coordinator, Some(&cfg.object_store)).await {
                Ok(b) => coord = b, Err(e) => { tracing::warn!("HA takeover coord unavailable: {e}"); return false; }
            }
        }
        let start = Instant::now();
        let claim = match exp {
            Some(e) => coord.try_claim_term_after(e, ha.node_id.clone(), adv.into(), 0, ttl_ms).await,
            None => coord.try_claim_term_only(ha.node_id.clone(), adv.into(), 0, ttl_ms).await,
        }; let mut lease = match claim {
            Ok(Some(l)) => l, Ok(None) => return false, Err(e) => { tracing::warn!("HA term claim error: {e}"); return false; }
        }; if *sd.borrow() { revoke_2s(&coord, &lease).await; return true; }
        let claimed = Instant::now();
        let prev_replica = state.current_runtime().replica_storage.clone();
        let mut hooks = state.runtime_hooks.clone();
        let primary = if let Some(ref warm_rep) = prev_replica {
            if hooks.shared_cache.is_none() { hooks.shared_cache = Some(warm_rep.tiered_cache()); }
            match warm_rep.promote_in_place_with_hooks(cfg.clone(), lease.record.term, lease.backend_lease_id, hooks).await {
                Ok(p) => { lease.record.writer_epoch = p.writer_epoch(); let _ = p.clear_orphan_pins(ORPHAN_PINS).await; p }
                Err(e) => { revoke_2s(&coord, &lease).await; tracing::error!("HA warm in-place promotion failed: {e}"); return false; }
            }
        } else {
            match open_primary_for_lease_with_hooks(&cfg, &coord, &mut lease, hooks).await {
                Ok(p) => p, Err(e) => { tracing::error!("HA promotion PrimaryStorage::open failed: {e}"); return false; }
            }
        }; if *sd.borrow() { abort_primary(&primary, &coord, &lease).await; return true; }
        let opened = Instant::now();
        if let Some(t) = crate::datanode::build_sst_ref_tracker(&cfg, &primary, state.sst_refs.as_ref()) {
            primary.set_sst_ref_tracker(state.cell_id.clone(), t);
        }
        let new_ep = lease.record.writer_epoch;
        let new_rt = match build_node_runtime_with_resources(state.cell_id.clone(), NodeRole::Primary, primary.clone(), Some(primary.clone()), None, &cfg, state.txn_cfg.clone(), state.runtime_hooks.mem_budget.clone(), state.shared_sql_plans.clone()).await {
            Ok(rt) => rt,
            Err(e) => { abort_primary(&primary, &coord, &lease).await; tracing::error!("HA promotion runtime build failed: {e}"); return false; }
        }; let _hg = state.ha_lifecycle_lock.lock().await;
        let (now, fence_ttl) = (Instant::now(), Duration::from_millis(ttl_ms).mul_f64(0.8)); lease.claimed_at = now; let stop = *sd.borrow();
        if stop || coord.fence_deadline(&lease).is_some_and(|dl| now >= dl) || primary.bind_lease_fence(coord.clone(), &lease, fence_ttl).is_err() {
            drop(_hg); abort_primary(&primary, &coord, &lease).await; return stop;
        }
        if !matches!(coord.publish_lease(&mut lease).await, Ok(true)) || primary.confirm_lease_renewal(lease.claimed_at).is_err() {
            tracing::warn!("HA promotion term {} preempted before publish", lease.record.term);
            drop(_hg); abort_primary(&primary, &coord, &lease).await; return false;
        }
        if *sd.borrow() || *state.lease_shutdown_rx.borrow() { drop(_hg); abort_primary(&primary, &coord, &lease).await; return true; }
        tracing::info!(ls=%state.cell_id, term=lease.record.term, epoch=new_ep, warm=prev_replica.is_some(),
            claim_ms=(claimed-start).as_millis() as u64, open_ms=(opened-claimed).as_millis() as u64,
            runtime_ms=(now-opened).as_millis() as u64, publish_ms=now.elapsed().as_millis() as u64, "HA promotion phases");
        state.swap_runtime(new_rt); if let Some(ref warm_rep) = prev_replica { warm_rep.stop_background_sync(); }
        let _ = f_stop.send(true); state.ha_term.store(lease.record.term, Ordering::Release); state.ha_demoted.store(false, Ordering::Release);
        state.diagnostics.record_audit("ha.promote", &ha.node_id, None, &state.cell_id, "ok", format!("term={} writer_epoch={new_ep} url={adv}", lease.record.term));
        let h = spawn_primary_lease_loop(state.clone(), ha.clone(), adv.into(), lease, coord, state.lease_shutdown_rx.clone());
        *state.ha_lease_handle.lock().await = Some(h); true
    }
    async fn notify_router_primary(state: &AppState, ha: &HaConfig, adv: &str, term: u64) -> bool {
        let Some(ref rurl) = ha.router_url else { return true };
        let Ok(cli) = build_http_client(state.client_tls.as_ref(), 4, 2) else { return false };
        let url = format!("{}/v1/router/cells/{}/primary", rurl.trim_end_matches('/'), state.cell_id); for a in 0..5u32 {
            ret_if!(state.ha_demoted.load(Ordering::Acquire), false);
            let req = cli.put(&url).timeout(Duration::from_secs(3)).json(&json!({"primary_url": adv, "term": term}));
            match with_bearer(req, ha.router_admin_token.as_deref()).send().await {
                Ok(r) if r.status().is_success() => return true,
                Ok(r) => tracing::warn!(attempt = a, status = %r.status(), "HA router notify failed"),
                Err(e) => tracing::warn!(attempt = a, "HA router notify failed: {e}"),
            }
            if a + 1 < 5 { tokio::time::sleep(Duration::from_millis(100u64 << a)).await; }
        }
        false
    }
}
fns! {
    fn try_notify_router(st: &AppState, ha: &HaConfig, adv: &str, term: u64, ok: &Arc<AtomicBool>, busy: &Arc<AtomicBool>) -> bool {
        ret_if!(ok.load(Ordering::Acquire) || busy.swap(true, Ordering::AcqRel), false);
        let (st, ha, adv, ok, busy) = (st.clone(), ha.clone(), adv.to_owned(), ok.clone(), busy.clone());
        tokio::spawn(async move { if notify_router_primary(&st, &ha, &adv, term).await { ok.store(true, Ordering::Release); } busy.store(false, Ordering::Release); }); true
    }
    pub(crate) fn spawn_primary_lease_loop(state: AppState, ha: HaConfig, adv: String, mut lease: ClaimedLease, coord: Arc<dyn LeaseBackend>, mut sd: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let ttl_ms = ha.lease_ttl_ms.max(600); let (fence_ttl, term) = (Duration::from_millis(ttl_ms).mul_f64(0.8), lease.record.term);
            state.ha_term.store(term, Ordering::Release);
            let (router_ok, notify_busy, mut last_notify) = (Arc::new(AtomicBool::new(ha.router_url.is_none())), Arc::new(AtomicBool::new(false)), Instant::now());
            try_notify_router(&state, &ha, &adv, term, &router_ok, &notify_busy); let div = if lease.backend_lease_id.is_some() { 12 } else { 4 };
            let (mut tk, mut last_ok) = (skip_interval(Duration::from_millis((ttl_ms / div).max(100))), lease.claimed_at); while !*sd.borrow() {
                let local = last_ok + fence_ttl; let eff = eff_dl(&coord, &lease, local); if Instant::now() >= eff {
                    let reason = if eff < local { "keeper_deadline" } else { "renew_deadline" };
                    fence_primary(&state, &ha, &adv, &state.current_runtime(), &coord, &lease, reason).await; return;
                }
                tokio::select! {
                    _ = wait_shutdown(&mut sd) => break, _ = tokio::time::sleep_until(tokio::time::Instant::from_std(eff)) => continue,
                    tick = tk.tick() => {
                        let wake_ms = tick.elapsed().as_millis() as u64;
                        let rt = state.current_runtime(); when!(rt.role != NodeRole::Primary => break);
                        if rt.primary_storage.as_ref().is_some_and(|p| p.is_fenced()) { fence_primary(&state, &ha, &adv, &rt, &coord, &lease, "storage_fenced").await; return; }
                        let eff = eff_dl(&coord, &lease, local);
                        if Instant::now() >= eff {
                            let reason = if eff < local { "keeper_deadline" } else { "renew_deadline" };
                            fence_primary(&state, &ha, &adv, &rt, &coord, &lease, reason).await; return;
                        }
                        let (started, claim) = (Instant::now(), lease.clone()); let ren = {
                            let pending = coord.renew_lease(&mut lease, rt.sql.storage().writer_epoch()); tokio::pin!(pending);
                            let mut until = eff; loop {
                                let rep = tokio::time::timeout_at(tokio::time::Instant::from_std(until), &mut pending).await;
                                when!(matches!(rep, Ok(Ok(false))) => break Some(Ok(false))); let cur = eff_dl(&coord, &claim, local);
                                when!(Instant::now() >= cur => break None); if let Ok(r) = rep { break Some(r); }
                                when!(cur <= until => break None); until = cur;
                            }
                        }.filter(|r| !matches!(r, Ok(true)) || rt.primary_storage.as_ref().is_none_or(|p| p.confirm_lease_renewal(started).is_ok()));
                        if wake_ms >= 25 || started.elapsed() >= Duration::from_millis(50) {
                            tracing::info!(ls=%state.cell_id, term, seq=claim.record.lease_seq, wake_ms,
                                renewal_ms=started.elapsed().as_millis() as u64, budget_ms=eff.saturating_duration_since(started).as_millis() as u64,
                                accepted=matches!(ren, Some(Ok(true))), "HA slow renewal");
                        }
                        match ren {
                            Some(Ok(true)) => { last_ok = started; when!(!router_ok.load(Ordering::Acquire) && last_notify.elapsed() >= Duration::from_secs(5) && try_notify_router(&state, &ha, &adv, term, &router_ok, &notify_busy) => last_notify = Instant::now()); }
                            Some(Err(e)) if Instant::now() < eff_dl(&coord, &lease, local) => tracing::warn!("HA lease renewal error: {e}"),
                            result => {
                                let reason = match result {
                                    Some(Ok(false)) => "renew_rejected",
                                    _ if eff_dl(&coord, &lease, local) < local => "keeper_deadline",
                                    _ => "renew_deadline",
                                };
                                tracing::warn!(ls=%state.cell_id, term, reason, started_with_ms = eff.saturating_duration_since(started).as_millis() as u64,
                                    elapsed_ms = started.elapsed().as_millis() as u64, "HA renewal stopped");
                                fence_primary(&state, &ha, &adv, &rt, &coord, &lease, reason).await; return;
                            }
                        }
                    }
                }
            }
            revoke_2s(&coord, &lease).await;
        })
    }
    pub fn spawn_standby_failover_loop(state: AppState, ha: HaConfig, adv: String, f_stop: watch::Sender<bool>, mut sd: watch::Receiver<bool>) -> JoinHandle<()> {
        if state.ha_election_running.swap(true, Ordering::AcqRel) {
            return tokio::spawn(async {});
        }
        let guard = ElectionGuard(state.ha_election_running.clone());
        tokio::spawn(async move {
            let _guard = guard;
            let Ok(cli) = build_http_client(state.client_tls.as_ref(), 4, 2) else { return };
            let Some(coord) = connect_lease_until_shutdown(&state.storage_cfg, &mut sd).await else { return }; let ttl_ms = ha.lease_ttl_ms.max(600);
            let (ttl, mut tk) = (Duration::from_millis(ttl_ms), skip_interval(Duration::from_millis((ttl_ms / 4).clamp(100, 500))));
            let mut rx = coord.subscribe_failover_trigger(sd.clone()).await.ok().flatten();
            // M1.3: On all-replica managed boot, if no leader has claimed this LS yet, preferred primary
            // claims immediately while non-preferred waits `preferred_wait_ms` before competing.
            // If a leader is already active (e.g. old primary restarting with the exact same command),
            // stay as Replica and follow seamlessly without ever failing startup!
            let (mut last_key, mut last_prog) = (None::<(u64, u64)>, Instant::now());
            if let Ok(initial) = coord.read_lease().await {
                match initial {
                    Some(l) => { last_key = Some((l.term, l.lease_seq)); }
                    None => {
                        if ha.preferred_wait_ms > 0 {
                            let wait = Duration::from_millis(ha.preferred_wait_ms.min(ttl_ms.saturating_sub(200)));
                            tokio::select! {
                                _ = wait_shutdown(&mut sd) => return,
                                ev = recv_failover(&mut rx) => {
                                    if let Some(LeaseWatchEvent::Updated(r)) = ev {
                                        last_key = Some((r.term, r.lease_seq));
                                    }
                                }
                                _ = tokio::time::sleep(wait) => {}
                            }
                        }
                        if !*sd.borrow() && state.role() != NodeRole::Primary && last_key.is_none()
                            && matches!(coord.read_lease().await, Ok(None))
                            && try_promote_standby(&state, &ha, &adv, coord.clone(), (None, ttl_ms), &f_stop, &sd).await
                        {
                            return;
                        }
                        last_prog = Instant::now();
                    }
                }
            }
            // A failed recovery revokes its own claim and triggers the watcher.
            // Bound the resulting retries so a corrupt LS cannot flood etcd.
            let mut retry_after = Instant::now();
            while !*sd.borrow() && state.role() != NodeRole::Primary {
                let imm = tokio::select! {
                    _ = wait_shutdown(&mut sd) => break, ev = recv_failover(&mut rx) => match ev {
                        Some(LeaseWatchEvent::ExpiredOrDeleted) => true,
                        Some(LeaseWatchEvent::Updated(r)) => { (last_key, last_prog) = (Some((r.term, r.lease_seq)), Instant::now()); continue; }
                        None => { rx = None; continue; }
                    }, _ = tk.tick() => { if rx.is_none() { rx = coord.subscribe_failover_trigger(sd.clone()).await.ok().flatten(); } false }
                }; when!(*sd.borrow() || state.role() == NodeRole::Primary => break); let exp = if !imm {
                    let Ok(lo) = coord.read_lease().await else { continue }; let ck = lo.as_ref().map(|l| (l.term, l.lease_seq));
                    if ck != last_key { (last_key, last_prog) = (ck, Instant::now()); continue; }
                    when!(last_prog.elapsed() < ttl => continue);
                    if last_prog.elapsed() < ttl * 2 && let Some(l) = &lo && l.advertise_url.trim_end_matches('/') != adv.trim_end_matches('/') && probe_primary_alive(&cli, &l.advertise_url).await {
                        continue;
                    }
                    Some(lo.as_ref().map_or(0, |l| l.term))
                } else { None };
                if let Some(delay) = retry_after.checked_duration_since(Instant::now()) {
                    tokio::select! { _ = wait_shutdown(&mut sd) => break, _ = tokio::time::sleep(delay) => {} }
                }
                when!(try_promote_standby(&state, &ha, &adv, coord.clone(), (exp, ttl_ms), &f_stop, &sd).await => break);
                last_prog = Instant::now();
                retry_after = last_prog + Duration::from_millis(400);
            }
        })
    }
}


struct ElectionGuard(Arc<AtomicBool>);
impl Drop for ElectionGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Each demotion needs its own follower stop signal and a fresh election loop.
/// The previous signal was consumed by promotion and must never be reused.
pub(crate) fn resume_standby(s: &AppState, mut ha: HaConfig, adv: String, rep: Arc<simpledb_storage::ReplicaStorage>) {
    let (f_tx, f_rx) = watch::channel(false);
    let (mut sd, stop) = (s.shutdown_rx.clone(), f_tx.clone());
    tokio::spawn(async move {
        tokio::select! {
            _ = wait_shutdown(&mut sd) => { let _ = stop.send(true); }
            _ = stop.closed() => {}
        }
    });
    if let Ok(cli) = build_http_client(s.client_tls.as_ref(), 4, 3) {
        drop(crate::sse::spawn_ha_hybrid_follower_with_tls(
            None, adv.clone(), s.storage_cfg.clone(), rep, cli, s.client_tls.clone(), s.auth_cfg.admin_token.clone(), f_rx,
        ));
    }
    ha.auto_promote = true;
    drop(spawn_standby_failover_loop(s.clone(), ha, adv, f_tx, s.shutdown_rx.clone()));
}
