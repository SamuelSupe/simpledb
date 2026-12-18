use crate::int_err;
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as HyperAutoBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use simpledb_common::{DbResult, config::{ClientTlsConfig, TlsConfig}};
use std::sync::Arc;
use std::time::Duration;
use tokio::{net::TcpListener, sync::{Semaphore, watch}};
use tokio_rustls::TlsAcceptor;
fns! {
    pub fn ensure_crypto_provider() { let _ = rustls::crypto::aws_lc_rs::default_provider().install_default(); }
    fn load_certs(lbl: &str, path: &str) -> DbResult<Vec<CertificateDer<'static>>> {
        let certs: Vec<_> = CertificateDer::pem_file_iter(path).map_err(|e| int_err(format!("open {lbl} '{path}': {e}")))?.collect::<Result<_, _>>().map_err(|e| int_err(format!("parse {lbl} '{path}': {e}")))?;
        bail_if!(certs.is_empty(), int_err(format!("no certificates found in '{path}'"))); Ok(certs)
    }
    pub fn build_tls_acceptor(cfg: &TlsConfig) -> DbResult<TlsAcceptor> {
        ensure_crypto_provider(); let chain = load_certs("tls cert", &cfg.cert_path)?;
        let key = PrivateKeyDer::from_pem_file(&cfg.key_path).map_err(|e| int_err(format!("parse tls key '{}': {e}", cfg.key_path)))?;
        let builder = if let Some(ca) = &cfg.client_ca_path {
            let mut roots = RootCertStore::empty();
            for c in load_certs("tls client CA", ca)? { roots.add(c).map_err(|e| int_err(format!("add client CA: {e}")))?; }
            ServerConfig::builder().with_client_cert_verifier(WebPkiClientVerifier::builder(Arc::new(roots)).build().map_err(|e| int_err(format!("mTLS verifier: {e}")))?)
        } else { ServerConfig::builder().with_no_client_auth() };
        let mut scfg = builder.with_single_cert(chain, key).map_err(|e| int_err(format!("configure TLS cert: {e}")))?;
        scfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()]; Ok(TlsAcceptor::from(Arc::new(scfg)))
    }
    pub(crate) fn apply_client_tls(mut b: reqwest::ClientBuilder, ctls: Option<&ClientTlsConfig>) -> DbResult<reqwest::ClientBuilder> {
        if let Some(ct) = ctls {
            let (ca, id) = ct.load_pem_parts()?; if let Some(pem) = ca {
                let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| int_err(format!("parse client CA: {e}")))?;
                bail_if!(certs.is_empty(), int_err("client CA PEM contained no certificates")); for c in certs { b = b.add_root_certificate(c); }
            }
            if let Some((mut cert, key)) = id {
                cert.push(b'\n'); cert.extend_from_slice(&key);
                b = b.identity(reqwest::Identity::from_pem(&cert).map_err(|e| int_err(format!("parse mTLS identity: {e}")))?);
            }
        }
        Ok(b)
    }
    pub fn build_http_client(ctls: Option<&ClientTlsConfig>, max_idle: usize, conn_s: u64) -> DbResult<reqwest::Client> {
        ensure_crypto_provider(); let b = reqwest::Client::builder().tcp_nodelay(true).tcp_keepalive(Duration::from_secs(15))
            .http2_adaptive_window(true).no_gzip().no_zstd().pool_max_idle_per_host(max_idle).connect_timeout(Duration::from_secs(conn_s));
        apply_client_tls(b, ctls)?.build().map_err(|e| int_err(format!("build HTTP client: {e}")))
    }
    pub fn build_internal_h2_client(
        ctls: Option<&ClientTlsConfig>, max_idle: usize, conn_s: u64, req_timeout: Option<Duration>,
    ) -> DbResult<reqwest::Client> {
        ensure_crypto_provider(); let mut b = reqwest::Client::builder().tcp_nodelay(true).tcp_keepalive(Duration::from_secs(15))
            .http2_adaptive_window(true).http2_keep_alive_interval(Some(Duration::from_secs(15)))
            .http2_keep_alive_timeout(Duration::from_secs(5)).http2_keep_alive_while_idle(true).no_gzip().no_zstd()
            .pool_max_idle_per_host(max_idle).connect_timeout(Duration::from_secs(conn_s));
        if ctls.is_none() { b = b.http2_prior_knowledge(); }
        if let Some(t) = req_timeout { b = b.timeout(t); }
        apply_client_tls(b, ctls)?.build().map_err(|e| int_err(format!("build internal H2 client: {e}")))
    }
}
afns! {
    pub(crate) async fn wait_shutdown(rx: &mut watch::Receiver<bool>) { while !*rx.borrow() && rx.changed().await.is_ok() {} }
    pub async fn serve_axum_with_optional_tls(listener: TcpListener, router: Router, tls: Option<TlsAcceptor>, sd: watch::Receiver<bool>) {
        serve_axum_and_grpc_with_optional_tls(listener, router, None, tls, sd).await;
    }
    pub async fn serve_axum_and_grpc_with_optional_tls(listener: TcpListener, router: Router, grpc_router: Option<Router>, tls: Option<TlsAcceptor>, mut sd: watch::Receiver<bool>) {
        const MAX_CONNS: u32 = 4096;
        let sem = Arc::new(Semaphore::new(MAX_CONNS as usize)); loop {
            let permit = tokio::select! { _ = wait_shutdown(&mut sd) => break, p = sem.clone().acquire_owned() => match p { Ok(p) => p, Err(_) => break } };
            let accepted = tokio::select! { _ = wait_shutdown(&mut sd) => { drop(permit); break; } res = listener.accept() => res };
            let (tcp, peer) = match accepted {
                Ok(p) => p,
                Err(e) => { drop(permit); tracing::warn!("HTTP listener accept error: {e}"); tokio::time::sleep(Duration::from_millis(50)).await; continue; }
            }; let _ = tcp.set_nodelay(true);
            let (tls_opt, app, gapp, mut csd) = (tls.clone(), router.clone(), grpc_router.clone(), sd.clone()); tokio::spawn(async move {
                let _p = permit; match tls_opt {
                    Some(acc) => {
                        let hs = tokio::select! {
                            _ = wait_shutdown(&mut csd) => return, r = tokio::time::timeout(Duration::from_secs(10), acc.accept(tcp)) => r,
                        }; match hs {
                            Ok(Ok(s)) => {
                                // Only the verified handshake can populate this extension.
                                let app = match s.get_ref().1.peer_certificates().and_then(|c| c.first()) {
                                    Some(leaf) => {
                                        use sha2::{Digest, Sha256};
                                        let digest: [u8; 32] = Sha256::digest(leaf.as_ref()).into();
                                        app.layer(axum::Extension(digest))
                                    }
                                    None => app,
                                };
                                serve_io(s, app, gapp, csd, "TLS", peer).await;
                            }
                            Ok(Err(e)) => tracing::debug!("TLS handshake rejected {peer}: {e}"),
                            Err(_) => tracing::debug!("TLS handshake timed out {peer}"),
                        }
                    }
                    None => serve_io(tcp, app, gapp, csd, "HTTP", peer).await,
                }
            });
        }
        let _ = sem.acquire_many(MAX_CONNS).await;
    }
}
struct WriteTimeoutIo<S> { inner: S, write_deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>> }
impl<S> WriteTimeoutIo<S> {
    fn new(inner: S) -> Self { Self { inner, write_deadline: None } }
    fn poll_stall(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        use std::future::Future;
        const WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(30);
        let dl = self.write_deadline.get_or_insert_with(|| Box::pin(tokio::time::sleep(WRITE_STALL_TIMEOUT))); if dl.as_mut().poll(cx).is_ready() {
            self.write_deadline = None;
            return std::task::Poll::Ready(Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "response write stalled")));
        }
        std::task::Poll::Pending
    }
}
impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for WriteTimeoutIo<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> { std::pin::Pin::new(&mut self.inner).poll_read(cx, buf) }
}
impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for WriteTimeoutIo<S> {
    fn poll_write(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &[u8]) -> std::task::Poll<std::io::Result<usize>> {
        match std::pin::Pin::new(&mut self.inner).poll_write(cx, buf) {
            std::task::Poll::Ready(r) => { self.write_deadline = None; std::task::Poll::Ready(r) }
            std::task::Poll::Pending => match self.poll_stall(cx) {
                std::task::Poll::Ready(Err(e)) => std::task::Poll::Ready(Err(e)), _ => std::task::Poll::Pending,
            },
        }
    }
    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        match std::pin::Pin::new(&mut self.inner).poll_flush(cx) {
            std::task::Poll::Ready(r) => { self.write_deadline = None; std::task::Poll::Ready(r) }
            std::task::Poll::Pending => self.poll_stall(cx),
        }
    }
    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> { std::pin::Pin::new(&mut self.inner).poll_shutdown(cx) }
}
#[derive(Clone)]
struct HybridHttpGrpcService { http: Router, grpc: Option<Router> }

impl tower::Service<axum::http::Request<hyper::body::Incoming>> for HybridHttpGrpcService {
    type Response = axum::response::Response;
    type Error = std::convert::Infallible;
    type Future = axum::routing::future::RouteFuture<std::convert::Infallible>;
    fn poll_ready(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
        type Req = axum::http::Request<hyper::body::Incoming>;
        let _ = <Router as tower::Service<Req>>::poll_ready(&mut self.http, cx);
        if let Some(g) = self.grpc.as_mut() { let _ = <Router as tower::Service<Req>>::poll_ready(g, cx); }
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: axum::http::Request<hyper::body::Incoming>) -> Self::Future {
        type Req = axum::http::Request<hyper::body::Incoming>;
        let is_grpc = self.grpc.is_some() && req.headers().get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()).is_some_and(|ct| ct.starts_with("application/grpc"));
        if is_grpc && let Some(g) = self.grpc.as_mut() { <Router as tower::Service<Req>>::call(g, req) } else { <Router as tower::Service<Req>>::call(&mut self.http, req) }
    }
}

async fn serve_io<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
    io: S, app: Router, grpc_app: Option<Router>, mut sd: watch::Receiver<bool>, lbl: &str, peer: std::net::SocketAddr,
) {
    let mut b = HyperAutoBuilder::new(TokioExecutor::new()); b.http1().timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(15));
    b.http2().timer(TokioTimer::new()).adaptive_window(true).keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(10)).max_concurrent_streams(1024);
    let svc = HybridHttpGrpcService { http: app, grpc: grpc_app };
    let mut conn = std::pin::pin!(b.serve_connection(TokioIo::new(WriteTimeoutIo::new(io)), TowerToHyperService::new(svc))); tokio::select! {
        r = conn.as_mut() => { if let Err(e) = r { tracing::debug!("{lbl} conn error {peer}: {e}"); } }
        _ = wait_shutdown(&mut sd) => { conn.as_mut().graceful_shutdown(); let _ = tokio::time::timeout(Duration::from_secs(2), conn).await; }
    }
}
