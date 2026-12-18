//! A managed route is valid only for a bounded time after a joint etcd
//! and DataNode observation. Always take topology before verification.
use super::*;
use simpledb_server::datanode::local::LocalTarget;

#[derive(Default)]
pub(super) struct Verification {
    invalidated: Option<Instant>,
    replicas_until: Option<Instant>,
    route: Option<(ManagedRoute, Instant)>,
    local: Option<LocalTarget>,
    refreshed: Arc<tokio::sync::Notify>,
    expired_waits: AtomicU64,
    expired_recovered: AtomicU64,
}

impl CellPool {
    pub(super) fn is_managed(&self) -> bool {
        self.verification.read().is_some()
    }

    /// Use one topology snapshot for both the admission decision and address.
    /// WriterFenced is a pre-dispatch rejection, never a transport outcome.
    pub fn require_primary(&self) -> DbResult<Arc<NodeTarget>> {
        let topo = self.topology.read();
        let primary = &topo.primary;
        if !self.has_leader.load(Ordering::Acquire) || primary.url.is_empty() {
            return Err(simpledb_common::DbError::WriterFenced);
        }
        if let Some(v) = self.verification.read().as_ref()
            && (!primary.healthy.load(Ordering::Acquire)
                || !v.route.as_ref().is_some_and(|(route, until)| {
                    Instant::now() < *until
                        && route.url == primary.url
                        && route.term == self.primary_term()
                }))
        {
            return Err(simpledb_common::DbError::WriterFenced);
        }
        Ok(primary.clone())
    }

    /// Only an expired observation can wait for the next shared probe.
    /// Never reuse its URL, or replay a request after dispatch.
    pub(crate) async fn primary_for_dispatch(
        &self,
        deadline: tokio::time::Instant,
    ) -> DbResult<Arc<NodeTarget>> {
        if let Ok(primary) = self.require_primary() {
            return Ok(primary);
        }
        let refresh = {
            let guard = self.verification.read();
            guard.as_ref().and_then(|v| {
                let (_, until) = v.route.as_ref()?;
                if Instant::now() < *until {
                    return None;
                }
                v.expired_waits.fetch_add(1, Ordering::Relaxed);
                Some(v.refreshed.clone().notified_owned())
            })
        };
        if let Some(refresh) = refresh {
            let until = deadline.min(tokio::time::Instant::now() + Duration::from_millis(500));
            let _ = tokio::time::timeout_at(until, refresh).await;
            let primary = self.require_primary()?;
            if let Some(v) = self.verification.read().as_ref() {
                v.expired_recovered.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(primary);
        }
        self.require_primary()
    }

    pub(crate) fn refresh_counts(&self) -> (u64, u64) {
        self.verification.read().as_ref().map_or((0, 0), |v| {
            (
                v.expired_waits.load(Ordering::Relaxed),
                v.expired_recovered.load(Ordering::Relaxed),
            )
        })
    }

    pub(crate) fn replica_snapshot(&self) -> Option<Arc<CellTopology>> {
        let topo = self.topology.read();
        if self
            .verification
            .read()
            .as_ref()
            .is_some_and(|v| v.replicas_until.is_none_or(|t| t <= Instant::now()))
        {
            return None;
        }
        Some(topo.clone())
    }

    pub(super) fn invalidate_leader(&self, higher_term: Option<u64>) {
        let topo = self.topology.write();
        if let Some(term) = higher_term {
            if term <= self.primary_term() {
                return;
            }
            self.primary_term.store(term, Ordering::Release);
        }
        if let Some(v) = self.verification.write().as_mut() {
            v.local = None;
            v.invalidated = Some(Instant::now());
            v.refreshed.notify_waiters();
            v.replicas_until = None;
            v.route = None;
        }
        self.has_leader.store(false, Ordering::Release);
        topo.primary.healthy.store(false, Ordering::Release);
    }

    /// Pair the exact chosen target with its proof under the same lock order
    /// used to install it. A reused URL alone cannot authorize execution.
    pub(crate) fn local_route(
        &self,
        selected: &Arc<NodeTarget>,
        replica: bool,
    ) -> DbResult<Option<LocalTarget>> {
        let topo = self.topology.read();
        let verification = self.verification.read();
        let Some(v) = verification.as_ref() else {
            return Ok(None);
        };
        let current = if replica {
            topo.replicas.iter().any(|r| Arc::ptr_eq(r, selected))
                && v.replicas_until.is_some_and(|t| Instant::now() < t)
        } else {
            Arc::ptr_eq(&topo.primary, selected)
                && self.has_leader()
                && v.route.as_ref().is_some_and(|(r, t)| {
                    Instant::now() < *t && r.term == self.primary_term() && r.url == selected.url
                })
        };
        if !current
            || !selected.healthy.load(Ordering::Acquire)
            || selected.draining.load(Ordering::Acquire)
        {
            return Err(crate::busy_err("selected read route changed"));
        }
        Ok(v.local
            .as_ref()
            .filter(|p| p.matches(&selected.url, replica))
            .cloned())
    }

    pub(crate) fn install_verified_route(
        &self,
        started: Instant,
        valid_for: Duration,
        route: Option<(ManagedRoute, &ShardHealth)>,
        replicas: Vec<(String, &ShardHealth)>,
        local: Option<LocalTarget>,
    ) -> Option<ManagedRoute> {
        let mut topo = self.topology.write();
        let mut verification = self.verification.write();
        let v = verification.as_mut()?;
        if v.invalidated.is_some_and(|t| t >= started) || started.elapsed() >= valid_for {
            return None;
        }
        let make = |url: String, health: &ShardHealth| {
            let node = NodeTarget::new(url);
            node.observe_lsn(health.visible_lsn);
            node.observe_safe_ts(health.safe_ts);
            node
        };
        v.local = local;
        v.replicas_until = Some(started + valid_for);
        let mut next = Vec::with_capacity(replicas.len());
        for (url, health) in replicas {
            if let Some(r) = topo.replicas.iter().find(|r| {
                r.url == url
                    && !r.draining.load(Ordering::Acquire)
                    && r.visible_lsn.load(Ordering::Acquire) <= health.visible_lsn
                    && r.safe_ts.load(Ordering::Acquire) <= health.safe_ts
            }) {
                r.healthy.store(true, Ordering::Release);
                r.observe_lsn(health.visible_lsn);
                r.observe_safe_ts(health.safe_ts);
                next.push(r.clone());
            } else {
                next.push(make(url, health));
            }
        }
        for old in &topo.replicas {
            if !next.iter().any(|n| Arc::ptr_eq(n, old)) {
                old.draining.store(true, Ordering::Release);
            }
        }
        let verified = route.filter(|(r, s)| {
            r.term >= self.primary_term()
                && s.writable(r.term, r.writer_epoch)
                && v.route
                    .as_ref()
                    .is_none_or(|(prev, _)| r.term > prev.term || prev == r)
        });
        let primary = if let Some((r, s)) = &verified {
            let primary = if v.route.as_ref().is_some_and(|(prev, _)| prev == r) {
                topo.primary.observe_lsn(s.visible_lsn);
                topo.primary.observe_safe_ts(s.safe_ts);
                topo.primary.healthy.store(true, Ordering::Release);
                topo.primary.clone()
            } else {
                make(r.url.clone(), s)
            };
            self.primary_term.store(r.term, Ordering::Release);
            v.route = Some((r.clone(), started + valid_for));
            primary
        } else {
            v.route = None;
            topo.primary.healthy.store(false, Ordering::Release);
            let empty = NodeTarget::new(String::new());
            empty.healthy.store(false, Ordering::Release);
            empty
        };
        *topo = Arc::new(CellTopology {
            primary,
            replicas: next,
        });
        self.has_leader.store(verified.is_some(), Ordering::Release);
        v.refreshed.notify_waiters();
        verified.map(|(r, _)| r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn a_waiting_request_uses_only_a_new_verified_primary() {
        let pool = CellPool::new("ls", String::new(), vec![]);
        *pool.verification.write() = Some(Verification::default());
        let install = |term, url: &str| {
            let h = ShardHealth {
                role: "primary".into(),
                ha_term: term,
                writer_epoch: term,
                write_ready: true,
                ..Default::default()
            };
            let r = ManagedRoute {
                url: url.into(),
                term,
                writer_epoch: term,
            };
            pool.install_verified_route(
                Instant::now(),
                Duration::from_secs(2),
                Some((r, &h)),
                vec![],
                None,
            )
            .unwrap();
        };
        install(1, "http://a");
        pool.verification
            .write()
            .as_mut()
            .unwrap()
            .route
            .as_mut()
            .unwrap()
            .1 = Instant::now();
        assert!(
            pool.primary_for_dispatch(tokio::time::Instant::now())
                .await
                .is_err()
        );
        let wait = pool.primary_for_dispatch(tokio::time::Instant::now() + Duration::from_secs(1));
        let (result, ()) = tokio::join!(biased; wait, async { install(2, "http://b") });
        assert_eq!(result.unwrap().url, "http://b");
        assert_eq!(pool.refresh_counts(), (2, 1));
        pool.mark_no_leader();
        assert!(
            pool.primary_for_dispatch(tokio::time::Instant::now())
                .await
                .is_err()
        );
        assert_eq!(pool.refresh_counts(), (2, 1));
    }

    #[test]
    fn a_late_probe_or_an_expired_observation_cannot_restore_write_routing() {
        let pool = CellPool::new("ls", String::new(), vec![]);
        *pool.verification.write() = Some(Verification::default());
        let route = ManagedRoute {
            url: "http://a/ls/ls".into(),
            term: 8,
            writer_epoch: 12,
        };
        let mut health = ShardHealth {
            role: "primary".into(),
            ha_term: 8,
            writer_epoch: 11,
            write_ready: true,
            ..Default::default()
        };
        let start = Instant::now();
        let ttl = Duration::from_secs(2);
        assert!(
            pool.install_verified_route(start, ttl, Some((route.clone(), &health)), vec![], None)
                .is_none()
        );
        health.writer_epoch = 12;
        assert!(
            pool.install_verified_route(start, ttl, Some((route.clone(), &health)), vec![], None)
                .is_some()
        );
        assert_eq!(pool.require_primary().unwrap().url, route.url);
        pool.mark_no_leader();
        assert!(
            pool.install_verified_route(start, ttl, Some((route.clone(), &health)), vec![], None)
                .is_none()
        );
        assert!(pool.require_primary().is_err());
        assert!(!pool.set_primary_with_term(route.url.clone(), Some(9)));
        pool.install_verified_route(
            Instant::now(),
            ttl,
            Some((route.clone(), &health)),
            vec![],
            None,
        );
        assert!(pool.has_leader());
        pool.verification
            .write()
            .as_mut()
            .unwrap()
            .route
            .as_mut()
            .unwrap()
            .1 = Instant::now();
        assert!(pool.require_primary().is_err());
        pool.invalidate_leader(Some(9));
        assert!(
            pool.install_verified_route(Instant::now(), ttl, Some((route, &health)), vec![], None)
                .is_none()
        );
    }

    #[test]
    fn local_dispatch_cannot_reuse_a_selected_address_after_reelection() {
        let pool = CellPool::new("ls", String::new(), vec![]);
        *pool.verification.write() = Some(Verification::default());
        let ttl = Duration::from_secs(1);
        let install = |term| {
            let health = ShardHealth {
                role: "primary".into(),
                ha_term: term,
                writer_epoch: term,
                write_ready: true,
                ..Default::default()
            };
            let route = ManagedRoute {
                url: "http://node/ls/ls".into(),
                term,
                writer_epoch: term,
            };
            let replica = ShardHealth {
                role: "replica".into(),
                election_running: true,
                ..Default::default()
            };
            pool.install_verified_route(
                Instant::now(),
                ttl,
                Some((route, &health)),
                vec![("http://backup/ls/ls".into(), &replica)],
                None,
            )
            .unwrap();
        };
        install(1);
        let primary = pool.require_primary().unwrap();
        let replica = pool.replica_snapshot().unwrap().replicas[0].clone();
        assert!(pool.local_route(&primary, false).is_ok());
        assert!(pool.local_route(&replica, true).is_ok());
        assert!(pool.local_route(&replica, false).is_err());
        pool.mark_no_leader();
        assert!(pool.local_route(&primary, false).is_err());
        assert!(pool.local_route(&replica, true).is_err());
        install(2);
        let replacement = pool.require_primary().unwrap();
        assert_eq!(primary.url, replacement.url);
        assert!(pool.local_route(&primary, false).is_err());
        assert!(pool.local_route(&replacement, false).is_ok());
        pool.verification
            .write()
            .as_mut()
            .unwrap()
            .route
            .as_mut()
            .unwrap()
            .1 = Instant::now();
        assert!(pool.local_route(&replacement, false).is_err());
    }
}
