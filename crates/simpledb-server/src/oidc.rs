use crate::unauth_err as unauth;
use aws_lc_rs::{hmac, rsa, signature};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures::StreamExt;
use moka::sync::Cache;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
use simpledb_common::{DbError, DbResult, RbacGrant, config::OidcConfig, now_unix_secs};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;
const MIN_JWKS_REFRESH: Duration = Duration::from_secs(10);
const OIDC_HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_OIDC_BYTES: usize = 1024 * 1024;

async fn read_capped_json<T: DeserializeOwned>(resp: reqwest::Response, max: usize, lbl: &str) -> DbResult<T> {
    let over = || unauth(format!("{lbl} response exceeds max size ({max} bytes)"));
    bail_if!(resp.content_length().is_some_and(|l| l > max as u64), over()); let (mut buf, mut st) = (Vec::new(), resp.bytes_stream());
    while let Some(c) = st.next().await {
        let bs = c.map_err(|e| unauth(format!("failed to read {lbl} response: {e}")))?; bail_if!(buf.len().saturating_add(bs.len()) > max, over());
        buf.extend_from_slice(&bs);
    }
    serde_json::from_slice(&buf).map_err(|e| unauth(format!("invalid {lbl} response: {e}")))
}
dto! {
    pub struct OidcPublicConfig { pub enabled: bool, pub issuer: String, #[serde(skip_serializing_if = "Option::is_none")] pub client_id: Option<String>, #[serde(skip_serializing_if = "Option::is_none")] pub authorization_endpoint: Option<String>, #[serde(skip_serializing_if = "Option::is_none")] pub token_endpoint: Option<String>, pub scopes: String }
    struct JwtHeader { alg: String, kid: Option<String> }
    struct JwkKey { kty: String, kid: Option<String>, alg: Option<String>, #[serde(rename = "use")] key_use: Option<String>, n: Option<String>, e: Option<String>, crv: Option<String>, x: Option<String>, y: Option<String> }
    #[derive(Default)] struct JwkSet { #[serde(default)] keys: Vec<JwkKey> }
    #[derive(Default)] struct OidcDiscoveryDoc { issuer: Option<String>, authorization_endpoint: Option<String>, token_endpoint: Option<String>, jwks_uri: Option<String> }
}
structs! {
    #[derive(Debug, Clone)] pub struct VerifiedJwtClaims { pub subject: String, pub email: Option<String>, pub tenant: Option<String>, pub roles: Vec<String>, pub grants: Vec<RbacGrant>, pub is_admin: bool, pub has_explicit_authz_claims: bool }
    #[derive(Clone)] struct ParsedJwk { kid: Option<String>, alg: Option<String>, mat: JwkMaterial }
    #[derive(Default)] struct CachedOidcMeta { discovery: Option<(Instant, OidcDiscoveryDoc)>, discovery_neg_until: Option<Instant>, jwks: Option<(Instant, Arc<Vec<ParsedJwk>>)>, jwks_neg_until: Option<Instant> }
    #[derive(Clone)] struct CachedJwt { claims: VerifiedJwtClaims, exp: u64, nbf: Option<u64> }
    pub struct OidcVerifier { cfg: OidcConfig, http: reqwest::Client, hs256_key: Option<hmac::Key>, static_jwks: Option<Result<Arc<Vec<ParsedJwk>>, String>>, cache: AsyncMutex<CachedOidcMeta>, discovery_lock: AsyncMutex<()>, jwks_lock: AsyncMutex<()>, verified_cache: Cache<[u8; 32], CachedJwt> }
}
#[derive(Clone)]
enum JwkMaterial { Rsa { n: Vec<u8>, e: Vec<u8> }, EcP256([u8; 65]) }
fns! {
    fn trim0(b: &[u8]) -> &[u8] { &b[b.iter().position(|&x| x != 0).unwrap_or(b.len())..] }
    fn classify_host(host: &str) -> (bool, bool, bool) {
        // Returns (is_loopback, is_forbidden_metadata_or_unspec, is_private_internal)
        let h = host.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = h.parse::<std::net::IpAddr>() {
            let check_v4 = |v4: std::net::Ipv4Addr| -> (bool, bool, bool) {
                let oct = v4.octets();
                let lo = v4.is_loopback();
                let meta = v4.is_link_local() || v4.is_unspecified() || v4.is_multicast() || v4.is_broadcast() || oct[0] == 0;
                let priv_ip = lo || v4.is_private() || (oct[0] == 100 && (oct[1] & 0xc0) == 64);
                (lo, meta, priv_ip)
            };
            return match ip {
                std::net::IpAddr::V4(v4) => check_v4(v4),
                std::net::IpAddr::V6(v6) => {
                    if let Some(v4) = v6.to_ipv4_mapped() {
                        return check_v4(v4);
                    }
                    let lo = v6.is_loopback();
                    let seg0 = v6.segments()[0];
                    let meta = v6.is_unspecified() || v6.is_multicast() || ((seg0 & 0xffc0) == 0xfe80);
                    let priv_ip = lo || ((seg0 & 0xfe00) == 0xfc00);
                    (lo, meta, priv_ip)
                }
            };
        }
        let lower = h.to_ascii_lowercase();
        let lo = lower == "localhost" || lower.ends_with(".localhost");
        let meta = lower == "metadata.google.internal" || lower == "metadata.goog" || lower == "instance-data";
        (lo, meta, lo)
    }
    /// SEC-10: Validate OIDC discovery & JWKS URLs against SSRF, plaintext remote HTTP,
    /// link-local/cloud-metadata endpoints, and embedded userinfo credentials.
    pub fn validate_oidc_url(url_str: &str, issuer_str: &str, is_discovered: bool) -> DbResult<()> {
        let parsed = reqwest::Url::parse(url_str.trim()).map_err(|_| unauth("invalid OIDC URL"))?;
        bail_if!(!parsed.username().is_empty() || parsed.password().is_some(), unauth("OIDC URL must not contain credentials"));
        let host = parsed.host_str().ok_or_else(|| unauth("OIDC URL missing host"))?;
        let (is_lo, is_meta, is_priv) = classify_host(host);
        bail_if!(is_meta, unauth("OIDC URL targets forbidden link-local or metadata address"));
        let issuer_trimmed = issuer_str.trim();
        let issuer_is_lo = reqwest::Url::parse(issuer_trimmed)
            .ok()
            .and_then(|u| u.host_str().map(|h| classify_host(h).0))
            .unwrap_or(false);
        match parsed.scheme() {
            "https" => {
                bail_if!(
                    is_discovered && !issuer_is_lo && (is_lo || is_priv),
                    unauth("OIDC discovered endpoint cannot target internal or loopback address")
                );
                Ok(())
            }
            "http" => {
                let allow_http = is_lo && (issuer_is_lo || (!is_discovered && issuer_trimmed.is_empty()));
                bail_if!(!allow_http, unauth("OIDC URL must use HTTPS"));
                Ok(())
            }
            _ => Err(unauth("OIDC URL scheme must be HTTPS")),
        }
    }
    fn parse_jwk_set(set: JwkSet) -> Arc<Vec<ParsedJwk>> {
        let dec = |s: Option<&str>| URL_SAFE_NO_PAD.decode(s?).ok();
        Arc::new(set.keys.into_iter().filter(|k| k.key_use.as_deref().is_none_or(|u| u.eq_ignore_ascii_case("sig"))).filter_map(|k| {
            let mat = match k.kty.as_str() {
                "RSA" => { let (nr, er) = (dec(k.n.as_deref())?, dec(k.e.as_deref())?); let (n, e) = (trim0(&nr), trim0(&er)); ret_if!(n.is_empty() || e.is_empty(), None); JwkMaterial::Rsa { n: n.to_vec(), e: e.to_vec() } }
                "EC" if k.crv.as_deref() == Some("P-256") => { let (x, y) = (dec(k.x.as_deref())?, dec(k.y.as_deref())?); ret_if!(x.len() != 32 || y.len() != 32, None); let mut u = [0u8; 65]; u[0] = 0x04; u[1..33].copy_from_slice(&x); u[33..65].copy_from_slice(&y); JwkMaterial::EcP256(u) }
                _ => return None,
            }; Some(ParsedJwk { kid: k.kid, alg: k.alg, mat })
        }).collect())
    }
    pub fn parse_numeric_date(v: &Value) -> Option<u64> {
        v.as_u64().or_else(|| { let f = v.as_f64()?; (f.is_finite() && f >= 0.0 && f < u64::MAX as f64).then(|| f.floor() as u64) })
    }
    pub fn sign_hs256_jwt(claims: &Value, secret: &str) -> String {
        let (hdr, pay) = (URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#), URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap_or_default()));
        let inp = format!("{hdr}.{pay}"); let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()), inp.as_bytes());
        format!("{inp}.{}", URL_SAFE_NO_PAD.encode(tag.as_ref()))
    }
}

impl OidcVerifier {
    fns! {
        pub fn new(cfg: OidcConfig, http: reqwest::Client) -> Arc<Self> {
            let hs256_key = cfg.hs256_secret.as_deref().filter(|s| !s.is_empty()).map(|s| hmac::Key::new(hmac::HMAC_SHA256, s.as_bytes()));
            let static_jwks = cfg.static_jwks.as_ref().map(|v| serde_json::from_value::<JwkSet>(v.clone()).map(parse_jwk_set).map_err(|e| format!("invalid oidc.static_jwks: {e}")));
            let jwt_ttl = Duration::from_secs(cfg.jwks_cache_ttl_secs.clamp(30, 60));
            let verified_cache = Cache::builder().max_capacity(4_096).time_to_live(jwt_ttl).build();
            Arc::new(Self { cfg, http, hs256_key, static_jwks, cache: Default::default(), discovery_lock: Default::default(), jwks_lock: Default::default(), verified_cache })
        }
        pub fn config(&self) -> &OidcConfig { &self.cfg }
        pub fn is_enabled(&self) -> bool { self.cfg.enabled }
        pub fn looks_like_jwt(tok: &str) -> bool { let t = tok.trim(); !t.starts_with("smdb_") && t.split('.').count() == 3 }
        fn ttl(&self) -> Duration { Duration::from_secs(self.cfg.jwks_cache_ttl_secs.max(30)) }
        fn cached_jwks(g: &CachedOidcMeta, force: bool, ttl: Duration) -> Option<DbResult<Arc<Vec<ParsedJwk>>>> {
            let win = if force { MIN_JWKS_REFRESH } else { ttl };
            if let Some((ts, ref s)) = g.jwks && ts.elapsed() < win { return Some(Ok(s.clone())); }
            if g.jwks_neg_until.is_some_and(|u| Instant::now() < u) {
                if let Some((ts, ref s)) = g.jwks && ts.elapsed() < ttl.saturating_mul(2) { return Some(Ok(s.clone())); }
                return Some(Err(unauth("OIDC JWKS temporarily unavailable")));
            }
            None
        }
    }
    afns! {
        async fn fetch_discovery(&self) -> Option<OidcDiscoveryDoc> {
            ret_if!(self.cfg.issuer.trim().is_empty(), None); let ttl = self.ttl();
            let check = |g: &CachedOidcMeta| -> Option<Option<OidcDiscoveryDoc>> {
                if let Some((ts, ref d)) = g.discovery && ts.elapsed() < ttl { return Some(Some(d.clone())); }
                g.discovery_neg_until.is_some_and(|u| Instant::now() < u).then_some(None)
            }; if let Some(hit) = check(&*self.cache.lock().await) { return hit; }
            let _rg = self.discovery_lock.lock().await; if let Some(hit) = check(&*self.cache.lock().await) { return hit; }
            let expected_iss = self.cfg.issuer.trim().trim_end_matches('/');
            let url = format!("{expected_iss}/.well-known/openid-configuration");
            let fetched = async {
                if validate_oidc_url(&url, &self.cfg.issuer, false).is_err() {
                    tracing::warn!("rejected unsafe OIDC discovery URL");
                    return None;
                }
                let r = self.http.get(&url).timeout(OIDC_HTTP_TIMEOUT).send().await.ok()?.error_for_status().ok()?;
                let doc = read_capped_json::<OidcDiscoveryDoc>(r, MAX_OIDC_BYTES, "OIDC discovery").await.ok()?;
                // SEC-10: OIDC Discovery 1.0 §4.3 — discovered issuer MUST match configured issuer.
                let got_iss = doc.issuer.as_deref()?.trim().trim_end_matches('/');
                if got_iss != expected_iss {
                    tracing::warn!(expected = %expected_iss, got = %got_iss, "OIDC discovery issuer mismatch");
                    return None;
                }
                for ep in [&doc.jwks_uri, &doc.authorization_endpoint, &doc.token_endpoint].into_iter().flatten() {
                    if validate_oidc_url(ep, &self.cfg.issuer, true).is_err() {
                        tracing::warn!("rejected unsafe OIDC discovered endpoint URL");
                        return None;
                    }
                }
                Some(doc)
            }.await; let mut g = self.cache.lock().await; match fetched {
                Some(doc) => { (g.discovery, g.discovery_neg_until) = (Some((Instant::now(), doc.clone())), None); Some(doc) }
                None => { g.discovery_neg_until = Some(Instant::now() + MIN_JWKS_REFRESH); None }
            }
        }
        pub async fn public_config(&self) -> OidcPublicConfig {
            let en = self.cfg.enabled;
            let disc = if en && (self.cfg.authorization_endpoint.is_none() || self.cfg.token_endpoint.is_none()) { self.fetch_discovery().await } else { None };
            let pick = |c: &Option<String>, d: Option<&String>| en.then(|| c.clone().or_else(|| d.cloned())).flatten(); OidcPublicConfig {
                enabled: en, issuer: if en { self.cfg.issuer.clone() } else { Default::default() },
                client_id: en.then(|| self.cfg.client_id.clone()).flatten(),
                authorization_endpoint: pick(&self.cfg.authorization_endpoint, disc.as_ref().and_then(|d| d.authorization_endpoint.as_ref())),
                token_endpoint: pick(&self.cfg.token_endpoint, disc.as_ref().and_then(|d| d.token_endpoint.as_ref())),
                scopes: self.cfg.scopes.clone(),
            }
        }
        async fn load_jwks(&self, force: bool) -> DbResult<Arc<Vec<ParsedJwk>>> {
            if let Some(ref res) = self.static_jwks { return res.clone().map_err(DbError::Internal); }
            let ttl = self.ttl(); if let Some(r) = Self::cached_jwks(&*self.cache.lock().await, force, ttl) { return r; }
            let _rg = self.jwks_lock.lock().await; if let Some(r) = Self::cached_jwks(&*self.cache.lock().await, force, ttl) { return r; }
            let fetched: DbResult<Arc<Vec<ParsedJwk>>> = async {
                let (url, is_discovered) = match self.cfg.jwks_uri.clone() {
                    Some(u) if !u.is_empty() => (u, false),
                    _ => (
                        self.fetch_discovery().await.and_then(|d| d.jwks_uri).ok_or_else(|| unauth("OIDC jwks_uri unavailable"))?,
                        true,
                    ),
                };
                validate_oidc_url(&url, &self.cfg.issuer, is_discovered)?;
                let r = self.http.get(&url).timeout(OIDC_HTTP_TIMEOUT).send().await.map_err(|e| {
                    tracing::warn!(url = %simpledb_common::config::redact_storage_uri(&url), err = ?e.without_url(), "failed to fetch OIDC JWKS");
                    unauth("OIDC JWKS fetch failed")
                })?.error_for_status().map_err(|e| {
                    tracing::warn!(url = %simpledb_common::config::redact_storage_uri(&url), status = ?e.status(), "OIDC JWKS HTTP error");
                    unauth("OIDC JWKS HTTP error")
                })?;
                Ok(parse_jwk_set(read_capped_json::<JwkSet>(r, MAX_OIDC_BYTES, "OIDC JWKS").await?))
            }.await; let mut g = self.cache.lock().await; match fetched {
                Ok(s) => { (g.jwks, g.jwks_neg_until) = (Some((Instant::now(), s.clone())), None); Ok(s) }
                Err(e) => {
                    g.jwks_neg_until = Some(Instant::now() + MIN_JWKS_REFRESH);
                    if let Some((ts, ref s)) = g.jwks && ts.elapsed() < ttl.saturating_mul(2) { return Ok(s.clone()); }
                    Err(e)
                }
            }
        }
        async fn verify_sig(&self, hdr: &JwtHeader, input: &[u8], sig: &[u8]) -> DbResult<()> {
            match hdr.alg.as_str() {
                "HS256" => {
                    let k = self.hs256_key.as_ref().ok_or_else(|| unauth("HS256 JWT rejected: oidc.hs256_secret not configured"))?;
                    hmac::verify(k, input, sig).map_err(|_| unauth("invalid JWT HS256 signature"))
                }
                "RS256" | "ES256" => {
                    for force in [false, true] {
                        when!(force && (self.static_jwks.is_some() || hdr.kid.is_none()) => break);
                        let (jwks, mut found, mut tried) = (self.load_jwks(force).await?, false, 0); for k in jwks.iter() {
                            if let Some(ref kid) = hdr.kid { when!(k.kid.as_deref() != Some(kid.as_str()) => continue); found = true; }
                            else { when!(tried >= 8 => break); tried += 1; }
                            when!(k.alg.as_deref().is_some_and(|a| !a.eq_ignore_ascii_case(&hdr.alg)) => continue);
                            let ok = match (hdr.alg.as_str(), &k.mat) {
                                ("RS256", JwkMaterial::Rsa { n, e }) => rsa::PublicKeyComponents { n: &n[..], e: &e[..] }.verify(&signature::RSA_PKCS1_2048_8192_SHA256, input, sig).is_ok(),
                                ("ES256", JwkMaterial::EcP256(u)) => signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, u.as_slice()).verify(input, sig).is_ok(),
                                _ => false,
                            }; ret_if!(ok, Ok(()));
                        }
                        when!(hdr.kid.is_some() && found => break);
                    }
                    Err(unauth(format!("invalid JWT {} signature", hdr.alg)))
                }
                other => Err(unauth(format!("unsupported JWT algorithm '{other}'"))),
            }
        }
        pub async fn verify_jwt(&self, token: &str) -> DbResult<VerifiedJwtClaims> {
            bail_if!(!self.cfg.enabled, unauth("OIDC/JWT authentication is not enabled"));
            let (trimmed, now, skew) = (token.trim(), now_unix_secs(), self.cfg.clock_skew_secs);
            let ckey: [u8; 32] = Sha256::digest(trimmed.as_bytes()).into(); if let Some(hit) = self.verified_cache.get(&ckey) {
                if now > hit.exp.saturating_add(skew) { self.verified_cache.invalidate(&ckey); return Err(unauth("JWT token expired")); }
                bail_if!(hit.nbf.is_some_and(|n| now.saturating_add(skew) < n), unauth("JWT token not yet valid (nbf)")); return Ok(hit.claims);
            }
            let mut segs = trimmed.split('.');
            let (Some(hb), Some(pb), Some(sb), None) = (segs.next(), segs.next(), segs.next(), segs.next()) else { return Err(unauth("malformed JWT token")); };
            let b64 = |s: &str, m| URL_SAFE_NO_PAD.decode(s).map_err(|_| unauth(m)); let inp = &trimmed[..hb.len() + 1 + pb.len()];
            let (hb, pb, sb) = (b64(hb, "invalid JWT header encoding")?, b64(pb, "invalid JWT payload encoding")?, b64(sb, "invalid JWT signature encoding")?);
            let hdr: JwtHeader = serde_json::from_slice(&hb).map_err(|_| unauth("invalid JWT header"))?;
            self.verify_sig(&hdr, inp.as_bytes(), &sb).await?;
            let claims: Value = serde_json::from_slice(&pb).map_err(|_| unauth("invalid JWT claims"))?;
            let exp = claims.get("exp").and_then(parse_numeric_date).filter(|&e| e > 0).ok_or_else(|| unauth("JWT missing or invalid 'exp' claim"))?;
            bail_if!(now > exp.saturating_add(skew), unauth("JWT token expired")); let nbf = match claims.get("nbf") {
                Some(v) if !v.is_null() => {
                    let n = parse_numeric_date(v).ok_or_else(|| unauth("JWT invalid 'nbf' claim"))?;
                    bail_if!(now.saturating_add(skew) < n, unauth("JWT token not yet valid (nbf)")); Some(n)
                }
                _ => None,
            }; let sc = |k: &str| claims.get(k).and_then(Value::as_str); if !self.cfg.issuer.trim().is_empty() {
                let (exp_iss, iss) = (self.cfg.issuer.trim().trim_end_matches('/'), sc("iss").unwrap_or(""));
                let got = iss.trim().trim_end_matches('/');
                bail_if!(exp_iss.is_empty() || got.is_empty() || got != exp_iss, unauth(format!("JWT issuer mismatch: expected '{}', got '{iss}'", self.cfg.issuer)));
            }
            let exp_aud = self.cfg.audience.as_deref().map(str::trim).filter(|s| !s.is_empty())
                .or_else(|| self.cfg.client_id.as_deref().map(str::trim).filter(|s| !s.is_empty()))
                .ok_or_else(|| unauth("OIDC audience or client_id must be configured"))?;
            let aud_ok = match claims.get("aud") {
                Some(Value::String(s)) => s == exp_aud, Some(Value::Array(a)) => a.iter().any(|v| v.as_str() == Some(exp_aud)), _ => false,
            };
            bail_if!(!aud_ok, unauth(format!("JWT audience mismatch (expected '{exp_aud}')")));
            let email = sc("email").map(String::from);
            // SEC-10: Require non-empty `sub` claim — never collapse missing `sub` to "unknown"
            // or unverified `email` (prevents cross-user principal aliasing).
            let subject = sc("sub")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| unauth("JWT missing or empty 'sub' claim"))?
                .to_string();
            let tenant = match claims.get(&self.cfg.tenant_claim) {
                None | Some(Value::Null) => None, Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().into()),
                Some(_) => return Err(unauth("malformed JWT tenant claim")),
            }; let (mut roles, mut has_explicit_authz_claims) = (Vec::new(), false);
            if let Some(rv) = claims.get(&self.cfg.roles_claim) && !rv.is_null() {
                has_explicit_authz_claims = true; match rv {
                    Value::Array(arr) => for item in arr {
                        let s = item.as_str().ok_or_else(|| unauth("JWT roles claim must contain strings"))?;
                        when!(!s.trim().is_empty() => roles.push(s.trim().into()));
                    },
                    Value::String(s) => roles.extend(s.split(|c: char| c == ',' || c.is_ascii_whitespace()).filter(|p| !p.is_empty()).map(String::from)),
                    _ => return Err(unauth("malformed JWT roles claim")),
                }
            }
            let grants: Vec<RbacGrant> = match claims.get(&self.cfg.grants_claim) {
                Some(v) if !v.is_null() => { has_explicit_authz_claims = true; serde_json::from_value(v.clone()).map_err(|e| unauth(format!("malformed JWT grants claim: {e}")))? }
                _ => Vec::new(),
            }; let is_admin = self.cfg.admin_role.as_deref().is_some_and(|ar| !ar.is_empty() && roles.iter().any(|r| r.eq_ignore_ascii_case(ar)));
            let verified = VerifiedJwtClaims { subject, email, tenant, roles, grants, is_admin, has_explicit_authz_claims };
            self.verified_cache.insert(ckey, CachedJwt { claims: verified.clone(), exp, nbf }); Ok(verified)
        }
    }
}
