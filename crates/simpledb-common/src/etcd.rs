//! Shared transport options. Control-plane requests stick to a member that
//! can complete linearizable reads, without replaying ambiguous writes.
use crate::{DbError, DbResult, config::EtcdConfig};
use etcd_client::{Certificate, Client, ConnectOptions, Identity, TlsOptions};
use std::time::Duration;
use tokio::sync::watch;
pub fn options(cfg: &EtcdConfig) -> DbResult<ConnectOptions> {
    ensure!(!cfg.endpoints.is_empty() => DbError::Storage("etcd endpoints cannot be empty".into()));
    let mut opts = ConnectOptions::new()
        .with_connect_timeout(Duration::from_millis(cfg.connect_timeout_ms.max(500)))
        .with_timeout(Duration::from_millis(cfg.request_timeout_ms.max(500)))
        .with_keep_alive(Duration::from_secs(10), Duration::from_secs(5))
        .with_keep_alive_while_idle(true);
    if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) {
        opts = opts.with_user(u.clone(), p.clone());
    }
    if let Some(ref ct) = cfg.tls {
        let (ca, id) = ct.load_pem_parts()?;
        let mut tls = TlsOptions::new();
        if let Some(pem) = ca {
            tls = tls.ca_certificate(Certificate::from_pem(pem));
        }
        if let Some((cert, key)) = id {
            tls = tls.identity(Identity::from_pem(cert, key));
        }
        opts = opts.with_tls(tls);
    }
    Ok(opts)
}
#[derive(Clone)]
pub struct Members(watch::Receiver<Client>);
impl Members {
    pub fn active(&self) -> Client {
        self.0.borrow().clone()
    }
    pub async fn connect(cfg: &EtcdConfig, probe: &str) -> DbResult<Self> {
        let (opts, endpoints) = (options(cfg)?, cfg.endpoints.clone());
        let key = format!("{}/_global/{probe}", cfg.prefix.trim_end_matches('/'));
        let mut active = select_member(&endpoints, &opts, &key).await?;
        let (tx, rx) = watch::channel(active.clone());
        if endpoints.len() > 1 {
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = tx.closed() => break,
                        _ = tokio::time::sleep(Duration::from_millis(400)) => {}
                    }
                    if active.get(key.clone(), None).await.is_err()
                        && let Ok(next) = select_member(&endpoints, &opts, &key).await
                    {
                        active = next;
                        tx.send_replace(active.clone());
                    }
                }
            });
        }
        Ok(Self(rx))
    }
}
async fn select_member(endpoints: &[String], opts: &ConnectOptions, key: &str) -> DbResult<Client> {
    let mut attempts = tokio::task::JoinSet::new();
    for ep in endpoints {
        let (ep, opts, key) = (ep.clone(), opts.clone(), key.to_owned());
        attempts.spawn(async move {
            let mut client = Client::connect([ep], Some(opts)).await?;
            client.get(key, None).await?;
            Ok::<_, etcd_client::Error>(client)
        });
    }
    let mut cause = String::new();
    while let Some(res) = attempts.join_next().await {
        match res {
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(e)) => cause = e.to_string(),
            Err(e) => cause = e.to_string(),
        }
    }
    Err(DbError::ServerBusy(format!(
        "no responsive etcd member: {cause}"
    )))
}
