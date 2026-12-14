use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as HyperAutoBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use simpledb_common::config::{ClientTlsConfig, TlsConfig};
use simpledb_common::{DbError, DbResult};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
pub fn ensure_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}
fn load_certs(label: &str, path: &str) -> DbResult<Vec<CertificateDer<'static>>> {
    let certs: Vec<_> = CertificateDer::pem_file_iter(path)
        .map_err(|e| DbError::Internal(format!("open {label} '{path}': {e}")))?
        .collect::<Result<_, _>>()
        .map_err(|e| DbError::Internal(format!("parse {label} '{path}': {e}")))?;
    if certs.is_empty() {
        return Err(DbError::Internal(format!(
            "no certificates found in '{path}'"
        )));
    }
    Ok(certs)
}
pub fn build_tls_acceptor(cfg: &TlsConfig) -> DbResult<TlsAcceptor> {
    ensure_crypto_provider();
    let cert_chain = load_certs("tls cert", &cfg.cert_path)?;
    let key = PrivateKeyDer::from_pem_file(&cfg.key_path)
        .map_err(|e| DbError::Internal(format!("parse tls private key '{}': {e}", cfg.key_path)))?;
    let mut scfg = if let Some(ca_path) = &cfg.client_ca_path {
        let mut roots = RootCertStore::empty();
        for c in load_certs("tls client CA", ca_path)? {
            roots
                .add(c)
                .map_err(|e| DbError::Internal(format!("add client CA cert: {e}")))?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|e| DbError::Internal(format!("build mTLS client verifier: {e}")))?;
        ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(cert_chain, key)
            .map_err(|e| DbError::Internal(format!("configure mTLS server cert: {e}")))?
    } else {
        ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(cert_chain, key)
            .map_err(|e| DbError::Internal(format!("configure TLS server cert: {e}")))?
    };
    scfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(scfg)))
}
pub fn build_http_client(
    client_tls: Option<&ClientTlsConfig>,
    pool_max_idle: usize,
    connect_timeout_secs: u64,
) -> DbResult<reqwest::Client> {
    ensure_crypto_provider();
    let mut b = reqwest::Client::builder()
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(15))
        .no_gzip()
        .no_zstd()
        .pool_max_idle_per_host(pool_max_idle)
        .connect_timeout(Duration::from_secs(connect_timeout_secs));
    if let Some(ct) = client_tls {
        let (ca, id) = ct.load_pem_parts()?;
        if let Some(pem) = ca {
            let certs = reqwest::Certificate::from_pem_bundle(&pem)
                .map_err(|e| DbError::Internal(format!("parse client CA: {e}")))?;
            if certs.is_empty() {
                return Err(DbError::Internal(
                    "client CA PEM contained no certificates".into(),
                ));
            }
            for cert in certs {
                b = b.add_root_certificate(cert);
            }
        }
        if let Some((mut cert, key)) = id {
            cert.push(b'\n');
            cert.extend_from_slice(&key);
            b = b.identity(
                reqwest::Identity::from_pem(&cert)
                    .map_err(|e| DbError::Internal(format!("parse mTLS client identity: {e}")))?,
            );
        }
    }
    b.build()
        .map_err(|e| DbError::Internal(format!("build HTTP client: {e}")))
}
async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}
async fn serve_io<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
    io: S,
    app: Router,
    mut conn_sd: watch::Receiver<bool>,
    label: &str,
    peer: std::net::SocketAddr,
) {
    let mut builder = HyperAutoBuilder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(15));
    let conn = builder.serve_connection(TokioIo::new(io), TowerToHyperService::new(app));
    let mut conn = std::pin::pin!(conn);
    tokio::select! { res = conn.as_mut() => if let Err(e) = res { tracing::debug!("{label} connection error from {peer}: {e}"); },
    _ = wait_shutdown(&mut conn_sd) => { conn.as_mut().graceful_shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), conn).await; } }
}
pub async fn serve_axum_with_optional_tls(
    listener: TcpListener,
    router: Router,
    tls: Option<TlsAcceptor>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    const MAX_CONNS: u32 = 4096;
    let conn_sem = Arc::new(tokio::sync::Semaphore::new(MAX_CONNS as usize));
    loop {
        let permit = tokio::select! { _ = wait_shutdown(&mut shutdown_rx) => break,
        p = conn_sem.clone().acquire_owned() => match p { Ok(p) => p, Err(_) => break }, };
        let accepted = tokio::select! { _ = wait_shutdown(&mut shutdown_rx) => { drop(permit); break; } res = listener.accept() => res };
        let (tcp, peer) = match accepted {
            Ok(p) => p,
            Err(e) => {
                drop(permit);
                tracing::warn!("HTTP listener accept error: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let _ = tcp.set_nodelay(true);
        let (tls_opt, app, conn_sd) = (tls.clone(), router.clone(), shutdown_rx.clone());
        tokio::spawn(async move {
            let _permit = permit;
            match tls_opt {
                Some(acc) => {
                    match tokio::time::timeout(Duration::from_secs(10), acc.accept(tcp)).await {
                        Ok(Ok(tls_stream)) => serve_io(tls_stream, app, conn_sd, "TLS", peer).await,
                        Ok(Err(e)) => tracing::debug!("TLS handshake rejected from {peer}: {e}"),
                        Err(_) => tracing::debug!("TLS handshake timed out from {peer}"),
                    }
                }
                None => serve_io(tcp, app, conn_sd, "HTTP", peer).await,
            }
        });
    }
    let _ = conn_sem.acquire_many(MAX_CONNS).await;
}
