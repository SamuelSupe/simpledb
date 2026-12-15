use crate::int_err;
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as HyperAutoBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use simpledb_common::{
    DbResult,
    config::{ClientTlsConfig, TlsConfig},
};
use std::sync::Arc;
use std::time::Duration;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
};
use tokio_rustls::TlsAcceptor;

fns! {
    pub fn ensure_crypto_provider() { let _ = rustls::crypto::aws_lc_rs::default_provider().install_default(); }
    fn load_certs(lbl: &str, path: &str) -> DbResult<Vec<CertificateDer<'static>>> {
        let certs: Vec<_> = CertificateDer::pem_file_iter(path).map_err(|e| int_err(format!("open {lbl} '{path}': {e}")))?.collect::<Result<_, _>>().map_err(|e| int_err(format!("parse {lbl} '{path}': {e}")))?;
        bail_if!(certs.is_empty(), int_err(format!("no certificates found in '{path}'")));
        Ok(certs)
    }
    pub fn build_tls_acceptor(cfg: &TlsConfig) -> DbResult<TlsAcceptor> {
        ensure_crypto_provider();
        let chain = load_certs("tls cert", &cfg.cert_path)?;
        let key = PrivateKeyDer::from_pem_file(&cfg.key_path).map_err(|e| int_err(format!("parse tls key '{}': {e}", cfg.key_path)))?;
        let builder = if let Some(ca) = &cfg.client_ca_path {
            let mut roots = RootCertStore::empty();
            for c in load_certs("tls client CA", ca)? { roots.add(c).map_err(|e| int_err(format!("add client CA: {e}")))?; }
            ServerConfig::builder().with_client_cert_verifier(WebPkiClientVerifier::builder(Arc::new(roots)).build().map_err(|e| int_err(format!("mTLS verifier: {e}")))?)
        } else { ServerConfig::builder().with_no_client_auth() };
        let mut scfg = builder.with_single_cert(chain, key).map_err(|e| int_err(format!("configure TLS cert: {e}")))?;
        scfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(TlsAcceptor::from(Arc::new(scfg)))
    }
    pub fn build_http_client(ctls: Option<&ClientTlsConfig>, max_idle: usize, conn_s: u64) -> DbResult<reqwest::Client> {
        ensure_crypto_provider();
        let mut b = reqwest::Client::builder().tcp_nodelay(true).tcp_keepalive(Duration::from_secs(15)).no_gzip().no_zstd().pool_max_idle_per_host(max_idle).connect_timeout(Duration::from_secs(conn_s));
        if let Some(ct) = ctls {
            let (ca, id) = ct.load_pem_parts()?;
            if let Some(pem) = ca {
                let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| int_err(format!("parse client CA: {e}")))?;
                bail_if!(certs.is_empty(), int_err("client CA PEM contained no certificates"));
                for c in certs { b = b.add_root_certificate(c); }
            }
            if let Some((mut cert, key)) = id {
                cert.push(b'\n'); cert.extend_from_slice(&key);
                b = b.identity(reqwest::Identity::from_pem(&cert).map_err(|e| int_err(format!("parse mTLS identity: {e}")))?);
            }
        }
        b.build().map_err(|e| int_err(format!("build HTTP client: {e}")))
    }
}
afns! {
    pub(crate) async fn wait_shutdown(rx: &mut watch::Receiver<bool>) { while !*rx.borrow() && rx.changed().await.is_ok() {} }
    pub async fn serve_axum_with_optional_tls(listener: TcpListener, router: Router, tls: Option<TlsAcceptor>, mut sd: watch::Receiver<bool>) {
        const MAX_CONNS: u32 = 4096;
        let sem = Arc::new(Semaphore::new(MAX_CONNS as usize));
        loop {
            let permit = tokio::select! { _ = wait_shutdown(&mut sd) => break, p = sem.clone().acquire_owned() => match p { Ok(p) => p, Err(_) => break } };
            let accepted = tokio::select! { _ = wait_shutdown(&mut sd) => { drop(permit); break; } res = listener.accept() => res };
            let (tcp, peer) = match accepted {
                Ok(p) => p,
                Err(e) => { drop(permit); tracing::warn!("HTTP listener accept error: {e}"); tokio::time::sleep(Duration::from_millis(50)).await; continue; }
            };
            let _ = tcp.set_nodelay(true);
            let (tls_opt, app, mut csd) = (tls.clone(), router.clone(), sd.clone());
            tokio::spawn(async move {
                let _p = permit;
                match tls_opt {
                    Some(acc) => {
                        let hs = tokio::select! {
                            _ = wait_shutdown(&mut csd) => return,
                            r = tokio::time::timeout(Duration::from_secs(10), acc.accept(tcp)) => r,
                        };
                        match hs {
                            Ok(Ok(s)) => serve_io(s, app, csd, "TLS", peer).await,
                            Ok(Err(e)) => tracing::debug!("TLS handshake rejected {peer}: {e}"),
                            Err(_) => tracing::debug!("TLS handshake timed out {peer}"),
                        }
                    }
                    None => serve_io(tcp, app, csd, "HTTP", peer).await,
                }
            });
        }
        let _ = sem.acquire_many(MAX_CONNS).await;
    }
}
async fn serve_io<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
    io: S,
    app: Router,
    mut sd: watch::Receiver<bool>,
    lbl: &str,
    peer: std::net::SocketAddr,
) {
    let mut b = HyperAutoBuilder::new(TokioExecutor::new());
    b.http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(15));
    b.http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(10))
        .max_concurrent_streams(256);
    let mut conn =
        std::pin::pin!(b.serve_connection(TokioIo::new(io), TowerToHyperService::new(app)));
    tokio::select! {
        r = conn.as_mut() => { if let Err(e) = r { tracing::debug!("{lbl} conn error {peer}: {e}"); } }
        _ = wait_shutdown(&mut sd) => {
            conn.as_mut().graceful_shutdown();
            let _ = tokio::time::timeout(Duration::from_secs(2), conn).await;
        }
    }
}
