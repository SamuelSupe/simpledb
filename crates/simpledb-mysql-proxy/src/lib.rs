pub mod auth;
pub mod cli;
pub mod config;
pub mod interceptor;
pub mod protocol;
pub mod route_cache;
pub mod session;
pub mod upstream;
pub use config::{MysqlProxyConfig, ProxyError, ProxyMetrics, ProxyResult, StaticUserEntry};

use auth::{RsaKeyPair, build_mysql_tls_acceptor, load_static_users};
use config::{ProxyError as E, ProxyOtelTracer, start_admin_server};
use session::handle_connection;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed},
};
use std::time::Duration;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinHandle,
};
use tokio_rustls::TlsAcceptor;
use upstream::UpstreamClient;

pub(crate) type ConnEntry = (String, String, bool, watch::Sender<bool>);

pub(crate) struct ServerCtx {
    pub cfg: MysqlProxyConfig,
    pub listen_port: u16,
    pub tls: Option<TlsAcceptor>,
    pub rsa: Arc<RsaKeyPair>,
    pub users: HashMap<String, StaticUserEntry>,
    pub upstream: UpstreamClient,
    pub metrics: Arc<ProxyMetrics>,
    pub otel: ProxyOtelTracer,
    pub pre_auth_sem: Arc<Semaphore>,
    /// F-03: `(tenant_slug, principal, is_ro, kill_tx)` per active proxy connection ID.
    pub conns: Mutex<HashMap<u32, ConnEntry>>,
    /// F-08: Global buffered cursor memory currently held across all proxy connections.
    pub buffered_cursor_bytes: Arc<AtomicUsize>,
}

pub struct RunningMysqlProxy {
    pub addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
    pub tls_enabled: bool,
    pub metrics: Arc<ProxyMetrics>,
    shutdown_tx: watch::Sender<bool>,
    accept_handle: JoinHandle<()>,
    admin_handle: Option<JoinHandle<()>>,
    otel_handle: Option<JoinHandle<()>>,
}
impl RunningMysqlProxy {
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let env = std::env::var("SIMPLEDB_SHUTDOWN_DRAIN_MS").ok();
        let ms = env.and_then(|v| v.parse().ok()).unwrap_or(1_500);
        let hs = std::iter::once((self.accept_handle, ms))
            .chain(self.admin_handle.map(|h| (h, 2_000)))
            .chain(self.otel_handle.map(|h| (h, 2_000)));
        for (mut h, t) in hs {
            let dt = Duration::from_millis(t);
            if tokio::time::timeout(dt, &mut h).await.is_err() {
                h.abort();
            }
        }
    }
}

pub async fn start_mysql_proxy(cfg: MysqlProxyConfig) -> ProxyResult<RunningMysqlProxy> {
    cfg.validate()?;
    let tls = cfg.tls.as_ref().map(build_mysql_tls_acceptor).transpose()?;
    let tls_enabled = tls.is_some();
    let rsa = Arc::new(RsaKeyPair::load_or_generate(
        cfg.rsa_private_key_path.as_deref(),
    )?);
    let users = load_static_users(cfg.users_file.as_deref(), &cfg.static_users)?;
    let metrics = Arc::new(ProxyMetrics::default());
    let up = UpstreamClient::new(&cfg)?.with_metrics(metrics.clone());
    let ln = TcpListener::bind(cfg.listen).await.map_err(E::cfg)?;
    let addr = ln.local_addr().map_err(E::cfg)?;
    let (shutdown_tx, sd_rx) = watch::channel(false);
    let (otel, otel_handle) = ProxyOtelTracer::spawn(&cfg, &metrics, sd_rx.clone());
    let (mut admin_addr, mut admin_handle) = (None, None);
    if let Some(a) = cfg.admin_listen {
        let (b, h) = start_admin_server(a, up.clone(), metrics.clone(), sd_rx.clone()).await?;
        (admin_addr, admin_handle) = (Some(b), Some(h));
    }
    let max_c = cfg.max_connections;
    let pre_auth_limit = ((max_c as usize) / 4).clamp(1, 256).min(max_c as usize);
    let ctx = Arc::new(ServerCtx {
        cfg,
        listen_port: addr.port(),
        tls,
        rsa,
        users,
        upstream: up,
        metrics: metrics.clone(),
        otel,
        pre_auth_sem: Arc::new(Semaphore::new(pre_auth_limit)),
        conns: Mutex::new(HashMap::new()),
        buffered_cursor_bytes: Arc::new(AtomicUsize::new(0)),
    });
    let mut sd = sd_rx.clone();
    let accept_handle = tokio::spawn(async move {
        let (sem, next_id) = (Arc::new(Semaphore::new(max_c as usize)), AtomicU32::new(1));
        loop {
            let next = async {
                let permit = match sem.clone().try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => {
                        ctx.metrics.rejected_max_connections.fetch_add(1, Relaxed);
                        sem.clone().acquire_owned().await.ok()?
                    }
                };
                Some((permit, ln.accept().await))
            };
            let Some((permit, acc)) = (tokio::select! {
                c = sd.changed() => { if c.is_err() || *sd.borrow() { break; } continue; }
                r = next => r
            }) else {
                break;
            };
            let Ok((tcp, peer)) = acc else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            let _ = tcp.set_nodelay(true);
            let id = next_id.fetch_add(1, Relaxed).max(1);
            let (c, sdc) = (ctx.clone(), sd_rx.clone());
            tokio::spawn(async move {
                let _p = permit;
                handle_connection(tcp, peer, id, c, sdc).await;
            });
        }
        let _ = sem.acquire_many(max_c).await;
    });
    Ok(RunningMysqlProxy {
        addr,
        admin_addr,
        tls_enabled,
        metrics,
        shutdown_tx,
        accept_handle,
        admin_handle,
        otel_handle,
    })
}
