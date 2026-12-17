//! A managed route is valid only for a bounded time after a joint etcd
//! and DataNode observation. Always take topology before verification.
use super::*;

#[derive(Default)]
pub(super) struct Verification {
    invalidated: Option<Instant>,
    replicas_until: Option<Instant>,
    route: Option<(ManagedRoute, Instant)>,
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
            v.invalidated = Some(Instant::now());
            v.replicas_until = None;
            v.route = None;
        }
        self.has_leader.store(false, Ordering::Release);
        topo.primary.healthy.store(false, Ordering::Release);
    }

    pub(crate) fn install_verified_route(
        &self,
        started: Instant,
        valid_for: Duration,
        route: Option<(ManagedRoute, &ShardHealth)>,
        replicas: Vec<(String, &ShardHealth)>,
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
        verified.map(|(r, _)| r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            pool.install_verified_route(start, ttl, Some((route.clone(), &health)), vec![])
                .is_none()
        );
        health.writer_epoch = 12;
        assert!(
            pool.install_verified_route(start, ttl, Some((route.clone(), &health)), vec![])
                .is_some()
        );
        assert_eq!(pool.require_primary().unwrap().url, route.url);
        pool.mark_no_leader();
        assert!(
            pool.install_verified_route(start, ttl, Some((route.clone(), &health)), vec![])
                .is_none()
        );
        assert!(pool.require_primary().is_err());
        assert!(!pool.set_primary_with_term(route.url.clone(), Some(9)));
        pool.install_verified_route(Instant::now(), ttl, Some((route.clone(), &health)), vec![]);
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
            pool.install_verified_route(Instant::now(), ttl, Some((route, &health)), vec![])
                .is_none()
        );
    }
}
