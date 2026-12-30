use crate::ServerCtx;
use crate::config::{ProxyError as E, ProxyResult as Res, StaticUserEntry, ensure};
use crate::protocol::*;
use crate::upstream::{AuthMeResp, QueryReq, UpstreamClient};
use aws_lc_rs::digest::{Algorithm, SHA1_FOR_LEGACY_USE_ONLY as SHA1, SHA256, digest};
use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der, PublicKeyX509Der};
use aws_lc_rs::rsa::{
    KeyPair as RsaKp, KeySize, OAEP_SHA1_MGF1SHA1, OaepPrivateDecryptingKey, PrivateDecryptingKey,
};
use base64::Engine as _;
use rand::Rng;
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use simpledb_common::{DEFAULT_DATABASE, ReadPreference as Rp, config::TlsConfig, const_time_eq};
use std::{
    collections::HashMap, io::Result as IoRes, pin::Pin, sync::Arc, task::*, time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

pub const AUTH_PLUGIN_CACHING_SHA2: &str = "caching_sha2_password";
pub const AUTH_PLUGIN_NATIVE: &str = "mysql_native_password";
pub const AUTH_PLUGIN_CLEARTEXT: &str = "mysql_clear_password";
// Clear unsupported bit 18 (CLIENT_PS_MULTI_RESULTS); CLIENT_LOCAL_FILES (0x0080) is gated by `cfg.local_infile`.
const SRV_CAPS_BASE: u32 = 0x01BB_A20F;

pub fn build_mysql_tls_acceptor(cfg: &TlsConfig) -> Res<TlsAcceptor> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certs = |p: &str| -> Res<Vec<CertificateDer<'static>>> {
        let it = CertificateDer::pem_file_iter(p).map_err(E::cfg)?;
        let cs: Vec<_> = it.collect::<Result<_, _>>().map_err(E::cfg)?;
        ensure!(!cs.is_empty(), E::cfg(format!("no certs in '{p}'")));
        Ok(cs)
    };
    let chain = certs(&cfg.cert_path)?;
    let key = PrivateKeyDer::from_pem_file(&cfg.key_path).map_err(E::cfg)?;
    let b = ServerConfig::builder();
    let scfg = if let Some(ca) = &cfg.client_ca_path {
        let mut r = RootCertStore::empty();
        for c in certs(ca)? {
            r.add(c).map_err(E::cfg)?;
        }
        let v = WebPkiClientVerifier::builder(r.into())
            .build()
            .map_err(E::cfg)?;
        b.with_client_cert_verifier(v).with_single_cert(chain, key)
    } else {
        b.with_no_client_auth().with_single_cert(chain, key)
    };
    Ok(TlsAcceptor::from(Arc::new(scfg.map_err(E::cfg)?)))
}

pub enum MysqlStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}
macro_rules! fwd {
    ($s:expr, $m:ident $(, $a:expr)*) => { match $s.get_mut() { Self::Plain(x) => Pin::new(x).$m($($a),*), Self::Tls(x) => Pin::new(x.as_mut()).$m($($a),*) } };
}
type Cx<'a> = Context<'a>;
impl AsyncRead for MysqlStream {
    fn poll_read(self: Pin<&mut Self>, c: &mut Cx<'_>, b: &mut ReadBuf<'_>) -> Poll<IoRes<()>> {
        fwd!(self, poll_read, c, b)
    }
}
impl AsyncWrite for MysqlStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> Poll<IoRes<usize>> {
        fwd!(self, poll_write, cx, b)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoRes<()>> {
        fwd!(self, poll_flush, cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoRes<()>> {
        fwd!(self, poll_shutdown, cx)
    }
}

pub struct AuthenticatedIdentity(
    pub String,
    pub Option<String>,
    pub Option<Rp>,
    pub bool,
    pub String,
    pub String,
);

pub struct RsaKeyPair {
    key: OaepPrivateDecryptingKey,
    pem: String,
}
impl RsaKeyPair {
    pub fn load_or_generate(path: Option<&str>) -> Res<Self> {
        let pk = match path {
            None => PrivateDecryptingKey::generate(KeySize::Rsa2048).map_err(|_| E::cfg("RSA"))?,
            Some(p) => match PrivateKeyDer::from_pem_file(p).map_err(E::cfg)? {
                PrivateKeyDer::Pkcs8(d) => PrivateDecryptingKey::from_pkcs8(d.secret_pkcs8_der()),
                PrivateKeyDer::Pkcs1(d) => {
                    let kp = RsaKp::from_der(d.secret_pkcs1_der()).map_err(|_| E::cfg("PKCS#1"))?;
                    let p8 = AsDer::<Pkcs8V1Der>::as_der(&kp).map_err(|_| E::cfg("PKCS#1->8"))?;
                    PrivateDecryptingKey::from_pkcs8(p8.as_ref())
                }
                _ => return Err(E::cfg("RSA key must be PKCS#8 or PKCS#1")),
            }
            .map_err(|_| E::cfg(format!("invalid RSA key '{p}'")))?,
        };
        let pubk = pk.public_key();
        let der = AsDer::<PublicKeyX509Der>::as_der(&pubk).map_err(|_| E::cfg("SPKI"))?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
        let mut pem = "-----BEGIN PUBLIC KEY-----\n".to_string();
        for c in b64.as_bytes().chunks(64) {
            pem.push_str(std::str::from_utf8(c).unwrap_or(""));
            pem.push('\n');
        }
        pem.push_str("-----END PUBLIC KEY-----\n");
        let key = OaepPrivateDecryptingKey::new(pk).map_err(|_| E::cfg("RSA-OAEP"))?;
        Ok(Self { key, pem })
    }
    pub fn decrypt_oaep_sha1(&self, ct: &[u8]) -> Res<Vec<u8>> {
        let mut out = vec![0u8; self.key.min_output_size()];
        let r = self.key.decrypt(&OAEP_SHA1_MGF1SHA1, ct, &mut out, None);
        Ok(r.map_err(|_| E::denied("Access denied"))?.to_vec())
    }
}

fn scramble(alg: &'static Algorithm, pw: &str, nonce: &[u8; 20], nf: bool) -> Vec<u8> {
    let (s1, n) = (digest(alg, pw.as_bytes()), nonce.as_slice());
    let s2 = digest(alg, s1.as_ref());
    let b = s2.as_ref();
    let c = if nf { [n, b] } else { [b, n] }.concat();
    s1.as_ref()
        .iter()
        .zip(digest(alg, &c).as_ref())
        .map(|(&a, &b)| a ^ b)
        .collect()
}
pub fn compute_native_scramble(pw: &str, nonce: &[u8; 20]) -> [u8; 20] {
    scramble(&SHA1, pw, nonce, true).try_into().unwrap()
}
pub fn compute_caching_sha2_scramble(pw: &str, nonce: &[u8; 20]) -> [u8; 32] {
    scramble(&SHA256, pw, nonce, false).try_into().unwrap()
}
/// Require trailing NUL terminator after XOR unmasking; return uniform Access Denied error.
pub fn unmask_rsa_password(dec: &[u8], nonce: &[u8; 20]) -> Res<String> {
    let mut out = Vec::with_capacity(dec.len());
    for (i, &b) in dec.iter().enumerate() {
        let p = b ^ nonce[i % 20];
        if p == 0 {
            return String::from_utf8(out).map_err(|_| E::denied("Access denied"));
        }
        out.push(p);
    }
    Err(E::denied("Access denied"))
}

type Users = HashMap<String, StaticUserEntry>;
pub(crate) fn load_static_users(file: Option<&str>, inline: &[StaticUserEntry]) -> Res<Users> {
    let mut entries: Vec<StaticUserEntry> = match file {
        Some(p) => {
            serde_json::from_str(&std::fs::read_to_string(p).map_err(E::cfg)?).map_err(E::cfg)?
        }
        None => vec![],
    };
    entries.extend_from_slice(inline);
    let mut m = HashMap::with_capacity(entries.len());
    for mut e in entries {
        let uname = e.username.trim().to_string();
        let tenant = e.tenant.trim().to_string();
        ensure!(
            !uname.is_empty() && !tenant.is_empty(),
            E::cfg("static user needs username and tenant")
        );
        let key = uname.to_ascii_lowercase();
        ensure!(
            !m.contains_key(&key),
            E::cfg(format!("duplicate static user '{uname}'"))
        );
        e.username = uname;
        e.tenant = tenant;
        m.insert(key, e);
    }
    Ok(m)
}

fn utf8_str(raw: &[u8]) -> Res<String> {
    String::from_utf8(raw.to_vec()).map_err(|_| E::denied("Access denied"))
}
async fn send_pkt(io: &mut PacketIo<MysqlStream>, p: &[u8]) -> Res<()> {
    io.write_packet(p).await?;
    io.flush().await
}

type Io = PacketIo<MysqlStream>;
type HsOut = (Io, AuthenticatedIdentity, u32, String, [u8; 20]);
type Up = UpstreamClient;
pub(crate) async fn perform_handshake(
    s: MysqlStream,
    cid: u32,
    ctx: &ServerCtx,
    up: &mut Up,
) -> Res<HsOut> {
    let _pre_auth_permit = match ctx.pre_auth_sem.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            ctx.metrics
                .rejected_pre_auth
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            ctx.pre_auth_sem
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| E::ConnectionClosed)?
        }
    };
    let mut nonce = [0u8; 20];
    {
        let mut rng = rand::rng();
        for b in &mut nonce {
            *b = rng.random_range(0x21u8..=0x7Eu8);
        }
    }
    let scaps = SRV_CAPS_BASE
        | (u32::from(ctx.cfg.local_infile) * CLIENT_LOCAL_FILES)
        | (u32::from(ctx.tls.is_some()) * CLIENT_SSL);
    let (rd_to, wr_to) = (
        Duration::from_secs(ctx.cfg.net_read_timeout_secs.max(1)),
        Duration::from_secs(ctx.cfg.net_write_timeout_secs.max(1)),
    );
    let (mut io, max) = (
        PacketIo::with_timeouts(s, rd_to, wr_to),
        ctx.cfg.max_allowed_packet.min(65_536),
    );
    let (c, st) = (scaps.to_le_bytes(), SERVER_STATUS_AUTOCOMMIT.to_le_bytes());
    let (ver, pl) = (
        ctx.cfg.server_version.as_bytes(),
        AUTH_PLUGIN_CACHING_SHA2.as_bytes(),
    );
    let f = [0, c[0], c[1], 45, st[0], st[1], c[2], c[3], 21];
    let init = [
        &[10u8][..],
        ver,
        &[0],
        &cid.to_le_bytes(),
        &nonce[..8],
        &f,
        &[0; 10],
        &nonce[8..20],
        &[0],
        pl,
        &[0],
    ]
    .concat();
    send_pkt(&mut io, &init).await?;

    let mut pkt = match io.read_packet_unbuffered(max).await {
        Ok(p) => p,
        Err(e) => {
            if !matches!(e, E::ConnectionClosed | E::Io(_)) {
                let _ = io.send_err(&e).await;
            }
            return Err(e);
        }
    };
    let ssl =
        pkt.len() == 32 && (u32::from_le_bytes(pkt[0..4].try_into().unwrap()) & CLIENT_SSL != 0);
    if ssl && let Some(acc) = ctx.tls.as_ref() {
        let (ns, MysqlStream::Plain(tcp)) = (io.w.seq, io.io) else {
            return Err(E::proto("TLS"));
        };
        let r = tokio::time::timeout(Duration::from_secs(10), acc.accept(tcp)).await;
        io = PacketIo::with_timeouts(
            MysqlStream::Tls(Box::new(r.map_err(|_| E::proto("TLS timeout"))??)),
            rd_to,
            wr_to,
        );
        io.w.seq = ns;
    }
    let res: Res<(AuthenticatedIdentity, u32, String)> = async {
        ensure!(!(ssl && ctx.tls.is_none()), E::proto("TLS not configured"));
        ensure!(ssl || !ctx.cfg.require_tls, E::denied("require_tls=true"));
        if ssl {
            pkt = io.read_packet(max).await?;
        }
        let d = &pkt[..];
        ensure!(d.len() >= 32, E::proto("HandshakeResponse41 < 32B"));
        let rcaps = u32::from_le_bytes(d[0..4].try_into().unwrap());
        ensure!(rcaps & CLIENT_PROTOCOL_41 != 0, E::proto("pre-4.1"));
        let mut p = 32;
        let user = utf8_str(read_nul_bytes(d, &mut p)?)?;
        let auth = if rcaps & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA != 0 {
            read_lenenc_bytes(d, &mut p)?.to_vec()
        } else if rcaps & CLIENT_SECURE_CONNECTION != 0 {
            let n = *d.get(p).ok_or_else(|| E::proto("auth len"))? as usize;
            let s = d
                .get(p + 1..p + 1 + n)
                .ok_or_else(|| E::proto("auth bytes"))?;
            p += 1 + n;
            s.to_vec()
        } else {
            read_nul_bytes(d, &mut p)?.to_vec()
        };
        let nul = |p: &mut usize, fl| -> Res<&[u8]> {
            Ok(if rcaps & fl != 0 && *p < d.len() {
                read_nul_bytes(d, p)?
            } else {
                &[]
            })
        };
        let rdb = nul(&mut p, CLIENT_CONNECT_WITH_DB)?;
        let req_db = (!rdb.is_empty()).then(|| utf8_str(rdb)).transpose()?;
        if let Some(ref rd) = req_db {
            ensure!(
                !rd.bytes().any(|b| b < 0x20 || b == 0x7F),
                E::mysql(1049, "42000", "Invalid database name")
            );
        }
        let mut plugin = std::str::from_utf8(nul(&mut p, CLIENT_PLUGIN_AUTH)?).unwrap_or("");
        if plugin.is_empty() {
            plugin = AUTH_PLUGIN_CACHING_SHA2;
        }
        let mut attr_tenant = None::<String>;
        if rcaps & CLIENT_CONNECT_ATTRS != 0
            && p < d.len()
            && let Ok(tot) = read_lenenc_int(d, &mut p)
        {
            let end = p.saturating_add(tot as usize).min(d.len());
            while p < end
                && let (Ok(k), Ok(v)) = (
                    read_lenenc_bytes(&d[..end], &mut p),
                    read_lenenc_bytes(&d[..end], &mut p),
                )
            {
                if matches!(k, b"tenant" | b"_tenant")
                    && let Ok(s) = std::str::from_utf8(v)
                    && !s.trim().is_empty()
                {
                    attr_tenant = Some(s.trim().into());
                }
            }
        }
        let caps = scaps & rcaps;
        let (id, db) = verify_and_bind_user(
            &mut io,
            ctx,
            up,
            caps,
            &nonce,
            user,
            auth,
            req_db,
            plugin,
            attr_tenant,
            true,
        )
        .await?;
        Ok((id, caps, db))
    }
    .await;
    match res {
        Ok((id, caps, db)) => {
            io.send_ok(caps, SERVER_STATUS_AUTOCOMMIT, None).await?;
            Ok((io, id, caps, db, nonce))
        }
        Err(e) => {
            let _ = io.send_err(&e).await;
            Err(e)
        }
    }
}

/// Handle MySQL `COM_CHANGE_USER` (`0x11`): verify new credentials, switch upstream identity
/// and optional target database cleanly. Auth failures are fatal per MySQL 8.0/8.4 spec.
pub(crate) async fn perform_change_user(
    io: &mut Io,
    d: &[u8],
    nonce: &[u8; 20],
    caps: u32,
    ctx: &ServerCtx,
    up: &mut Up,
) -> Res<(AuthenticatedIdentity, String, Option<simpledb_common::Collation>)> {
    let mut p = 0usize;
    let user = utf8_str(read_nul_bytes(d, &mut p)?)?;
    let auth = if caps & CLIENT_SECURE_CONNECTION != 0 {
        let n = *d.get(p).ok_or_else(|| E::proto("COM_CHANGE_USER auth len"))? as usize;
        let s = d
            .get(p + 1..p + 1 + n)
            .ok_or_else(|| E::proto("COM_CHANGE_USER auth bytes"))?;
        p += 1 + n;
        s.to_vec()
    } else {
        read_nul_bytes(d, &mut p)?.to_vec()
    };
    let req_db = if p < d.len() {
        let rdb = read_nul_bytes(d, &mut p)?;
        (!rdb.is_empty()).then(|| utf8_str(rdb)).transpose()?
    } else {
        None
    };
    if let Some(ref rd) = req_db {
        ensure!(
            !rd.bytes().any(|b| b < 0x20 || b == 0x7F),
            E::mysql(1049, "42000", "Invalid database name")
        );
    }
    // Optional 2-byte character set / collation ID
    let req_coll = if p + 2 <= d.len() {
        let cs_id = u16::from_le_bytes([d[p], d[p + 1]]);
        p += 2;
        if cs_id != 0 {
            simpledb_common::Collation::from_id(cs_id)
        } else {
            None
        }
    } else {
        None
    };
    // Optional auth plugin name
    let mut plugin = if caps & CLIENT_PLUGIN_AUTH != 0 && p < d.len() {
        std::str::from_utf8(read_nul_bytes(d, &mut p)?).unwrap_or("")
    } else {
        ""
    };
    if plugin.is_empty() {
        plugin = AUTH_PLUGIN_CACHING_SHA2;
    }
    // Optional connect_attrs
    let mut attr_tenant = None::<String>;
    if caps & CLIENT_CONNECT_ATTRS != 0
        && p < d.len()
        && let Ok(tot) = read_lenenc_int(d, &mut p)
    {
        let end = p.saturating_add(tot as usize).min(d.len());
        while p < end
            && let (Ok(k), Ok(v)) = (
                read_lenenc_bytes(&d[..end], &mut p),
                read_lenenc_bytes(&d[..end], &mut p),
            )
        {
            if matches!(k, b"tenant" | b"_tenant")
                && let Ok(s) = std::str::from_utf8(v)
                && !s.trim().is_empty()
            {
                attr_tenant = Some(s.trim().into());
            }
        }
    }
    let mut candidate_up = up.clone();
    match verify_and_bind_user(
        io,
        ctx,
        &mut candidate_up,
        caps,
        nonce,
        user,
        auth,
        req_db,
        plugin,
        attr_tenant,
        false,
    )
    .await
    {
        Ok((id, db)) => {
            *up = candidate_up;
            Ok((id, db, req_coll))
        }
        Err(E::Mysql {
            code: c @ (1045 | 1044),
            sql_state: st,
            message: msg,
            ..
        }) => Err(E::fatal(c, &st, msg)),
        Err(e) => Err(e),
    }
}

#[allow(clippy::too_many_arguments)]
async fn verify_and_bind_user(
    io: &mut Io,
    ctx: &ServerCtx,
    up: &mut Up,
    caps: u32,
    nonce: &[u8; 20],
    user: String,
    mut auth: Vec<u8>,
    req_db: Option<String>,
    mut plugin: &str,
    attr_tenant: Option<String>,
    bind_cluster: bool,
) -> Res<(AuthenticatedIdentity, String)> {
    let max = ctx.cfg.max_allowed_packet.min(65_536);
    let pl = AUTH_PLUGIN_CACHING_SHA2.as_bytes();
    // Enforce cleartext TLS policy uniformly BEFORE branching on user existence or empty auth.
    if plugin == AUTH_PLUGIN_CLEARTEXT {
        let is_tls = matches!(io.io, MysqlStream::Tls(_));
        ensure!(
            is_tls || ctx.cfg.allow_cleartext_without_tls,
            E::denied("mysql_clear_password requires TLS")
        );
    }
    let user_key = user.trim().to_ascii_lowercase();
    let su = ctx.users.get(&user_key);
    let empty = auth.is_empty() || auth == [0];
    let need_sw = (su.is_some() || !empty)
        && !matches!(plugin, AUTH_PLUGIN_CACHING_SHA2 | AUTH_PLUGIN_CLEARTEXT)
        && !(su.is_some() && plugin == AUTH_PLUGIN_NATIVE);
    if need_sw {
        let ok = caps & CLIENT_PLUGIN_AUTH != 0;
        ensure!(ok, E::denied("Access denied"));
        let sw = [&[0xFEu8][..], pl, &[0], nonce, &[0]].concat();
        send_pkt(io, &sw).await?;
        auth = io.read_packet(max).await?.to_vec();
        plugin = AUTH_PLUGIN_CACHING_SHA2;
    }
    let empty = auth.is_empty() || auth == [0];
    let (tenant, api_key, def_db, read_pref) = if let Some(su) = su {
        let (emp, ea) = (su.password.is_empty(), empty);
        let sha2_ok =
            !emp && const_time_eq(&compute_caching_sha2_scramble(&su.password, nonce), &auth);
        let ok = match plugin {
            AUTH_PLUGIN_NATIVE if emp => ea,
            AUTH_PLUGIN_NATIVE => {
                const_time_eq(&compute_native_scramble(&su.password, nonce), &auth)
            }
            AUTH_PLUGIN_CACHING_SHA2 if emp || ea => emp && ea,
            AUTH_PLUGIN_CACHING_SHA2 if sha2_ok => {
                send_pkt(io, &[0x01, 0x03]).await?;
                true
            }
            _ => {
                let pw = read_plain(io, ctx, (nonce, plugin, &auth)).await?;
                const_time_eq(pw.as_bytes(), su.password.as_bytes())
            }
        };
        ensure!(ok, E::denied(format!("Access denied for '{user}'")));
        let (t, k, d0) = (
            su.tenant.clone(),
            su.api_key.clone(),
            su.default_database.clone(),
        );
        (t, k, d0, su.read_preference)
    } else {
        ensure!(
            !ctx.cfg.static_users_only,
            E::denied(format!("Access denied for '{user}'"))
        );
        let t = attr_tenant.unwrap_or_else(|| ctx.cfg.resolve_tenant_for_user(&user));
        let tok = if empty {
            None
        } else {
            let pw = read_plain(io, ctx, (nonce, plugin, &auth)).await?;
            (!pw.is_empty()).then_some(pw)
        };
        (t, tok, None, None)
    };
    up.set_identity(&tenant, api_key.as_deref())?;
    if bind_cluster {
        up.bind_connection().await?;
    }
    let (me, _) = up.get_typed::<AuthMeResp>("/v1/auth/me").await?;
    let ro = me.role.eq_ignore_ascii_case("read_only");
    let def = def_db.as_deref().unwrap_or(&ctx.cfg.default_database);
    let mut db = req_db.as_deref().unwrap_or(def).to_string();
    if let Some(ref rd) = req_db
        && !(rd == DEFAULT_DATABASE && me.grants.is_empty())
    {
        let sql = format!("USE `{}`", rd.replace('`', "``"));
        let mut req = QueryReq {
            database: rd,
            sql: &sql,
            is_read_only: true,
            ..Default::default()
        };
        (req.durability, req.read_pref) = (ctx.cfg.durability, Rp::Primary);
        let r = up.query(&req).await?;
        db = r.new_database.unwrap_or_else(|| rd.clone());
    }
    let principal = if me.authenticated && !me.principal.is_empty() && me.principal != "anonymous" {
        me.principal.clone()
    } else {
        user.clone()
    };
    Ok((
        AuthenticatedIdentity(user, def_db, read_pref, ro, tenant, principal),
        db,
    ))
}

async fn read_plain(io: &mut Io, c: &ServerCtx, a: (&[u8; 20], &str, &[u8])) -> Res<String> {
    let ((n, pl, d), max) = (a, c.cfg.max_allowed_packet.min(65_536));
    let strip = |b: &[u8]| utf8_str(b.strip_suffix(&[0]).unwrap_or(b));
    let is_tls = matches!(io.io, MysqlStream::Tls(_));
    if pl == AUTH_PLUGIN_CLEARTEXT {
        let ok = is_tls || c.cfg.allow_cleartext_without_tls;
        ensure!(ok, E::denied("mysql_clear_password requires TLS"));
        return strip(d);
    }
    send_pkt(io, &[0x01, 0x04]).await?;
    let reply = io.read_packet(max).await?;
    if is_tls {
        return strip(&reply);
    }
    let enc = if reply.as_ref() == [0x02] {
        send_pkt(io, &[&[0x01u8][..], c.rsa.pem.as_bytes(), &[0]].concat()).await?;
        io.read_packet(max).await?
    } else {
        reply
    };
    let rsa = Arc::clone(&c.rsa);
    let nonce = *n;
    let dec = tokio::task::spawn_blocking(move || rsa.decrypt_oaep_sha1(&enc))
        .await
        .map_err(|_| E::denied("Access denied"))??;
    unmask_rsa_password(&dec, &nonce)
}
