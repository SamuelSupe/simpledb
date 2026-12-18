//! Shared transport options. Control-plane requests stick to a member that
//! can complete linearizable reads, without replaying ambiguous writes.
use crate::{DbError, DbResult, config::EtcdConfig};
use etcd_client::{Certificate, Client, ConnectOptions, Identity, TlsOptions};
use std::time::Duration;
use std::sync::{Arc, OnceLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
pub fn options(cfg: &EtcdConfig) -> DbResult<ConnectOptions> {
    ensure!(!cfg.endpoints.is_empty() => DbError::Storage("etcd endpoints cannot be empty".into())); let mut opts = ConnectOptions::new()
        .with_connect_timeout(Duration::from_millis(cfg.connect_timeout_ms.max(500)))
        .with_timeout(Duration::from_millis(cfg.request_timeout_ms.max(500))).with_keep_alive(Duration::from_secs(10), Duration::from_secs(5))
        .with_keep_alive_while_idle(true);
    if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) { opts = opts.with_user(u.clone(), p.clone()); }
    if let Some(ref ct) = cfg.tls {
        let (ca, id) = ct.load_pem_parts()?; let mut tls = TlsOptions::new();
        if let Some(pem) = ca { tls = tls.ca_certificate(Certificate::from_pem(pem)); }
        if let Some((cert, key)) = id { tls = tls.identity(Identity::from_pem(cert, key)); }
        opts = opts.with_tls(tls);
    }
    Ok(opts)
}

#[derive(Clone)]
pub struct Member {
    pub id: u64,
    pub cluster: u64,
    pub client: Client,
}

struct Probe {
    endpoints: Vec<String>,
    opts: ConnectOptions,
    key: String,
}

#[derive(Clone)]
pub struct Members {
    primary: watch::Receiver<Member>,
    probe: Option<Arc<Probe>>,
    leases: Arc<OnceLock<watch::Receiver<Vec<Member>>>>,
    hedges: Arc<Semaphore>,
    proof_reads: Arc<Semaphore>,
}

impl std::fmt::Debug for Members {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Members") }
}

impl Members {
    pub fn fixed(client: Client) -> Self {
        Self::new(watch::channel(Member { client, cluster: 0, id: 0 }).1, None)
    }
    fn new(primary: watch::Receiver<Member>, probe: Option<Arc<Probe>>) -> Self {
        Self { primary, probe, leases: Arc::default(), hedges: Arc::new(Semaphore::new(8)), proof_reads: Arc::new(Semaphore::new(2)) }
    }
    pub fn active(&self) -> Client { self.primary.borrow().client.clone() }
    pub fn active_member(&self) -> Member { self.primary.borrow().clone() }
    pub fn lease_member(&self) -> Member {
        let primary = self.primary.borrow();
        if let Some(leases) = self.leases.get() {
            let live = leases.borrow();
            if let Some(m) = live.iter().find(|m| m.id == primary.id).or_else(|| live.first()) {
                return m.clone();
            }
        }
        primary.clone()
    }
    /// A different connection to the same etcd member is not failover.
    pub fn alternate(&self, avoid: u64) -> Option<(Member, OwnedSemaphorePermit)> {
        let other = self.leases.get()?.borrow().iter().find(|m| m.id != avoid).cloned()?;
        Some((other, self.proof_reads.clone().try_acquire_owned().ok()?))
    }

    /// During an election both early proposals can wait for the former
    /// leader past the lease deadline. Reserve the one duplicate CAS for a
    /// member that can complete a fresh linearizable read. This probe never
    /// grants a lease or authorizes a write.
    pub async fn ready_alternate(&self, avoid: u64, deadline: std::time::Instant) -> Option<(Member, OwnedSemaphorePermit)> {
        let routes = self.leases.get()?;
        let key = &self.probe.as_ref()?.key;
        let permit = self.hedges.clone().try_acquire_owned().ok()?;
        let mut failed = 0;
        let mut skip = avoid;
        loop {
            let mut m = {
                let live = routes.borrow();
                live.iter().find(|m| m.id != avoid && m.id != skip)
                    .or_else(|| live.iter().find(|m| m.id != avoid))?.clone()
            };
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() { return None; }
            let read = m.client.get(key.clone(), None);
            let result = tokio::time::timeout(left.min(Duration::from_millis(200)), read).await;
            if let Ok(Ok(r)) = result && r.header().is_some_and(|h| h.cluster_id() == m.cluster && h.member_id() == m.id) {
                return Some((m, permit));
            }
            failed += 1;
            if failed >= 8 { return None; }
            skip = m.id;
            let backoff = Duration::from_millis((10u64 << failed.min(3)) + m.id % 11);
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left <= backoff { return None; }
            tokio::time::sleep(backoff).await;
        }
    }
    /// Only managed processes need a dedicated connection per member. All
    /// their LSes share these channels and a single bounded probe loop.
    pub fn enable_lease_routes(&self) {
        let Some(probe) = self.probe.clone() else { return };
        if std::env::var("SIMPLEDB_HA_ALTERNATES").as_deref() == Ok("off") { return; }
        self.leases.get_or_init(|| {
            let cluster = self.primary.borrow().cluster;
            let (tx, rx) = watch::channel(Vec::new());
            tokio::spawn(async move {
                let mut clients = vec![None; probe.endpoints.len()];
                let mut cycle = cluster ^ u64::from(std::process::id());
                loop {
                    let mut checks = tokio::task::JoinSet::new();
                    for (i, ep) in probe.endpoints.iter().enumerate() {
                        let (old, ep, p) = (clients[i].take(), ep.clone(), probe.clone());
                        checks.spawn(async move {
                            let check = p.check(ep, old);
                            (i, tokio::time::timeout(Duration::from_millis(250), check).await.ok().and_then(Result::ok))
                        });
                    }
                    let mut live = Vec::new();
                    while let Some(result) = checks.join_next().await {
                        if let Ok((i, Some(m))) = result && m.cluster == cluster {
                            clients[i] = Some(m.client.clone());
                            if !live.iter().any(|v: &Member| v.id == m.id) { live.push(m); }
                        }
                    }
                    // A brief common stall must not discard the last known
                    // routes. Only an actual lease reply can extend a deadline.
                    if !live.is_empty() { tx.send_replace(live); }
                    cycle = cycle.wrapping_mul(6364136223846793005).wrapping_add(1);
                    tokio::select! {
                        _ = tx.closed() => return,
                        _ = tokio::time::sleep(Duration::from_millis(900 + cycle % 201)) => {}
                    }
                }
            });
            rx
        });
    }
    pub async fn connect(cfg: &EtcdConfig, probe: &str) -> DbResult<Self> {
        let p = Arc::new(Probe {
            endpoints: cfg.endpoints.clone(), opts: options(cfg)?,
            key: format!("{}/_global/{probe}", cfg.prefix.trim_end_matches('/')),
        });
        let mut active = p.select(None).await?;
        let (tx, rx) = watch::channel(active.clone());
        if p.endpoints.len() > 1 {
            let probe = p.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! { _ = tx.closed() => break, _ = tokio::time::sleep(Duration::from_millis(400)) => {} }
                    let check = active.client.get(probe.key.clone(), None);
                    let good = matches!(tokio::time::timeout(Duration::from_millis(400), check).await,
                        Ok(Ok(r)) if r.header().is_some_and(|h| h.cluster_id() == active.cluster && h.member_id() == active.id));
                    if !good && let Ok(next) = probe.select(Some(active.cluster)).await {
                        active = next;
                        tx.send_replace(active.clone());
                    }
                }
            });
        }
        Ok(Self::new(rx, Some(p)))
    }
}

impl Probe {
    async fn check(&self, ep: String, old: Option<Client>) -> DbResult<Member> {
        let mut client = match old {
            Some(cli) => cli,
            None => Client::connect([ep], Some(self.opts.clone())).await.map_err(|e| DbError::Storage(e.to_string()))?,
        };
        let response = client.get(self.key.clone(), None).await.map_err(|e| DbError::Storage(e.to_string()))?;
        let h = response.header().ok_or_else(|| DbError::Storage("missing etcd probe header".into()))?;
        ensure!(h.cluster_id() != 0 && h.member_id() != 0 => DbError::Storage("invalid etcd member identity".into()));
        Ok(Member { client, id: h.member_id(), cluster: h.cluster_id() })
    }
    async fn select(self: &Arc<Self>, expected: Option<u64>) -> DbResult<Member> {
        let mut attempts = tokio::task::JoinSet::new();
        for ep in self.endpoints.iter().cloned() {
            let probe = self.clone();
            attempts.spawn(async move { probe.check(ep, None).await });
        }
        let mut cause = String::new();
        while let Some(res) = attempts.join_next().await {
            match res {
                Ok(Ok(m)) if expected.is_none_or(|id| id == m.cluster) => return Ok(m),
                Ok(Ok(_)) => cause = "different etcd cluster".into(),
                Ok(Err(e)) => cause = e.to_string(),
                Err(e) => cause = e.to_string(),
            }
        }
        Err(DbError::ServerBusy(format!("no responsive etcd member: {cause}")))
    }
}
