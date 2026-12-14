use aws_lc_rs::{hmac, rsa, signature};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::StreamExt;
use moka::sync::Cache;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_common::config::OidcConfig;
use simpledb_common::{DbError, DbResult, RbacGrant, now_unix_secs};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;
const MIN_JWKS_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const OIDC_HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_OIDC_RESPONSE_BYTES: usize = 1024 * 1024;
const VERIFIED_JWT_CACHE_CAP: u64 = 4_096;
const VERIFIED_JWT_CACHE_TTL: Duration = Duration::from_secs(60);
async fn read_capped_json<T: DeserializeOwned>(
    resp: reqwest::Response,
    max_bytes: usize,
    label: &str,
) -> DbResult<T> {
    if resp.content_length().is_some_and(|l| l > max_bytes as u64) {
        return Err(DbError::Unauthorized(format!(
            "{label} response exceeds max size ({max_bytes} bytes)"
        )));
    }
    let (mut buf, mut stream) = (Vec::new(), resp.bytes_stream());
    while let Some(chunk) = stream.next().await {
        let bytes = chunk
            .map_err(|e| DbError::Unauthorized(format!("failed to read {label} response: {e}")))?;
        if buf.len().saturating_add(bytes.len()) > max_bytes {
            return Err(DbError::Unauthorized(format!(
                "{label} response exceeds max size ({max_bytes} bytes)"
            )));
        }
        buf.extend_from_slice(&bytes);
    }
    serde_json::from_slice(&buf)
        .map_err(|e| DbError::Unauthorized(format!("invalid {label} response: {e}")))
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcPublicConfig {
    pub enabled: bool,
    pub issuer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authorization_endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_endpoint: Option<String>,
    pub scopes: String,
}
#[derive(Debug, Clone)]
pub struct VerifiedJwtClaims {
    pub subject: String,
    pub email: Option<String>,
    pub tenant: Option<String>,
    pub roles: Vec<String>,
    pub grants: Vec<RbacGrant>,
    pub is_admin: bool,
    pub has_explicit_authz_claims: bool,
}
#[derive(Debug, Clone, Deserialize)]
struct JwtHeader {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
}
#[derive(Debug, Clone, Deserialize)]
struct JwkKey {
    kty: String,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(rename = "use", default)]
    key_use: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    crv: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}
#[derive(Debug, Clone, Deserialize, Default)]
struct JwkSet {
    #[serde(default)]
    keys: Vec<JwkKey>,
}
#[derive(Clone)]
enum ParsedJwkMaterial {
    Rsa { n: Vec<u8>, e: Vec<u8> },
    EcP256([u8; 65]),
}
#[derive(Clone)]
struct ParsedJwk {
    kid: Option<String>,
    alg: Option<String>,
    material: ParsedJwkMaterial,
}
fn trim0(b: &[u8]) -> &[u8] {
    &b[b.iter().position(|&x| x != 0).unwrap_or(b.len())..]
}
fn parse_jwk_set(set: JwkSet) -> Arc<Vec<ParsedJwk>> {
    let mut out = Vec::with_capacity(set.keys.len());
    for k in set.keys {
        if k.key_use
            .as_deref()
            .is_some_and(|u| !u.eq_ignore_ascii_case("sig"))
        {
            continue;
        }
        let material = match k.kty.as_str() {
            "RSA" => {
                let (Some(nb), Some(eb)) = (k.n.as_deref(), k.e.as_deref()) else {
                    continue;
                };
                let (Ok(nr), Ok(er)) = (URL_SAFE_NO_PAD.decode(nb), URL_SAFE_NO_PAD.decode(eb))
                else {
                    continue;
                };
                let (n, e) = (trim0(&nr), trim0(&er));
                if n.is_empty() || e.is_empty() {
                    continue;
                }
                ParsedJwkMaterial::Rsa {
                    n: n.to_vec(),
                    e: e.to_vec(),
                }
            }
            "EC" if k.crv.as_deref() == Some("P-256") => {
                let (Some(xb), Some(yb)) = (k.x.as_deref(), k.y.as_deref()) else {
                    continue;
                };
                let (Ok(x), Ok(y)) = (URL_SAFE_NO_PAD.decode(xb), URL_SAFE_NO_PAD.decode(yb))
                else {
                    continue;
                };
                if x.len() != 32 || y.len() != 32 {
                    continue;
                }
                let mut u = [0u8; 65];
                u[0] = 0x04;
                u[1..33].copy_from_slice(&x);
                u[33..65].copy_from_slice(&y);
                ParsedJwkMaterial::EcP256(u)
            }
            _ => continue,
        };
        out.push(ParsedJwk {
            kid: k.kid,
            alg: k.alg,
            material,
        });
    }
    Arc::new(out)
}
#[derive(Debug, Clone, Deserialize, Default)]
struct OidcDiscoveryDoc {
    #[serde(default)]
    authorization_endpoint: Option<String>,
    #[serde(default)]
    token_endpoint: Option<String>,
    #[serde(default)]
    jwks_uri: Option<String>,
}
#[derive(Default)]
struct CachedOidcMeta {
    discovery: Option<(Instant, OidcDiscoveryDoc)>,
    discovery_neg_until: Option<Instant>,
    jwks: Option<(Instant, Arc<Vec<ParsedJwk>>)>,
    jwks_neg_until: Option<Instant>,
}
#[derive(Clone)]
struct CachedVerifiedJwt {
    claims: VerifiedJwtClaims,
    exp: u64,
    nbf: Option<u64>,
}
pub fn parse_numeric_date(v: &serde_json::Value) -> Option<u64> {
    if let Some(u) = v.as_u64() {
        return Some(u);
    }
    let f = v.as_f64()?;
    // BUG-47b: reject >= 2^64 (u64::MAX as f64 rounds up to 2^64 and saturates `as u64`).
    if !f.is_finite() || f < 0.0 || f >= u64::MAX as f64 {
        return None;
    }
    Some(f.floor() as u64)
}
pub struct OidcVerifier {
    cfg: OidcConfig,
    http: reqwest::Client,
    hs256_key: Option<hmac::Key>,
    static_jwks: Option<Result<Arc<Vec<ParsedJwk>>, String>>,
    cache: AsyncMutex<CachedOidcMeta>,
    discovery_refresh_lock: AsyncMutex<()>,
    jwks_refresh_lock: AsyncMutex<()>,
    verified_cache: Cache<[u8; 32], CachedVerifiedJwt>,
}
impl OidcVerifier {
    pub fn new(cfg: OidcConfig, http: reqwest::Client) -> Arc<Self> {
        let hs256_key = cfg
            .hs256_secret
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|s| hmac::Key::new(hmac::HMAC_SHA256, s.as_bytes()));
        let static_jwks = cfg.static_jwks.as_ref().map(|v| {
            serde_json::from_value::<JwkSet>(v.clone())
                .map(parse_jwk_set)
                .map_err(|e| format!("invalid oidc.static_jwks: {e}"))
        });
        // BUG-85: clamp verified JWT cache TTL to configured JWKS TTL so rotated/revoked keys expire promptly.
        let jwt_cache_ttl =
            Duration::from_secs(cfg.jwks_cache_ttl_secs.max(30)).min(VERIFIED_JWT_CACHE_TTL);
        let verified_cache = Cache::builder()
            .max_capacity(VERIFIED_JWT_CACHE_CAP)
            .time_to_live(jwt_cache_ttl)
            .build();
        Arc::new(Self {
            cfg,
            http,
            hs256_key,
            static_jwks,
            cache: AsyncMutex::new(CachedOidcMeta::default()),
            discovery_refresh_lock: AsyncMutex::new(()),
            jwks_refresh_lock: AsyncMutex::new(()),
            verified_cache,
        })
    }
    pub fn config(&self) -> &OidcConfig {
        &self.cfg
    }
    pub fn is_enabled(&self) -> bool {
        self.cfg.enabled
    }
    pub fn looks_like_jwt(token: &str) -> bool {
        let t = token.trim();
        !t.starts_with("smdb_") && t.split('.').count() == 3
    }
    async fn fetch_discovery(&self) -> Option<OidcDiscoveryDoc> {
        if self.cfg.issuer.trim().is_empty() {
            return None;
        }
        let ttl = Duration::from_secs(self.cfg.jwks_cache_ttl_secs.max(30));
        let check = |g: &CachedOidcMeta| -> Option<Option<OidcDiscoveryDoc>> {
            if let Some((ts, ref doc)) = g.discovery
                && ts.elapsed() < ttl
            {
                return Some(Some(doc.clone()));
            }
            if g.discovery_neg_until.is_some_and(|u| Instant::now() < u) {
                return Some(None);
            }
            None
        };
        if let Some(hit) = check(&*self.cache.lock().await) {
            return hit;
        }
        let _rg = self.discovery_refresh_lock.lock().await;
        if let Some(hit) = check(&*self.cache.lock().await) {
            return hit;
        }
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.cfg.issuer.trim_end_matches('/')
        );
        let fetched = async {
            let resp = self
                .http
                .get(&url)
                .timeout(OIDC_HTTP_TIMEOUT)
                .send()
                .await
                .ok()?
                .error_for_status()
                .ok()?;
            read_capped_json::<OidcDiscoveryDoc>(resp, MAX_OIDC_RESPONSE_BYTES, "OIDC discovery")
                .await
                .ok()
        }
        .await;
        let mut g = self.cache.lock().await;
        match fetched {
            Some(doc) => {
                g.discovery = Some((Instant::now(), doc.clone()));
                g.discovery_neg_until = None;
                Some(doc)
            }
            None => {
                g.discovery_neg_until = Some(Instant::now() + MIN_JWKS_REFRESH_INTERVAL);
                None
            }
        }
    }
    pub async fn public_config(&self) -> OidcPublicConfig {
        if !self.cfg.enabled {
            return OidcPublicConfig {
                enabled: false,
                issuer: String::new(),
                client_id: None,
                authorization_endpoint: None,
                token_endpoint: None,
                scopes: self.cfg.scopes.clone(),
            };
        }
        let disc = if self.cfg.authorization_endpoint.is_none() || self.cfg.token_endpoint.is_none()
        {
            self.fetch_discovery().await
        } else {
            None
        };
        OidcPublicConfig {
            enabled: true,
            issuer: self.cfg.issuer.clone(),
            client_id: self.cfg.client_id.clone(),
            authorization_endpoint: self
                .cfg
                .authorization_endpoint
                .clone()
                .or_else(|| disc.as_ref().and_then(|d| d.authorization_endpoint.clone())),
            token_endpoint: self
                .cfg
                .token_endpoint
                .clone()
                .or_else(|| disc.as_ref().and_then(|d| d.token_endpoint.clone())),
            scopes: self.cfg.scopes.clone(),
        }
    }
    fn cached_jwks_or_neg(
        g: &CachedOidcMeta,
        force_refresh: bool,
        ttl: Duration,
    ) -> Option<DbResult<Arc<Vec<ParsedJwk>>>> {
        if let Some((ts, ref set)) = g.jwks
            && ((!force_refresh && ts.elapsed() < ttl)
                || (force_refresh && ts.elapsed() < MIN_JWKS_REFRESH_INTERVAL))
        {
            return Some(Ok(set.clone()));
        }
        if g.jwks_neg_until.is_some_and(|u| Instant::now() < u) {
            // BUG-47b: bound stale JWKS retention to 2*TTL during IdP outages.
            if let Some((ts, ref set)) = g.jwks
                && ts.elapsed() < ttl.saturating_mul(2)
            {
                return Some(Ok(set.clone()));
            }
            return Some(Err(DbError::Unauthorized(
                "OIDC JWKS temporarily unavailable".into(),
            )));
        }
        None
    }
    async fn load_jwks(&self, force_refresh: bool) -> DbResult<Arc<Vec<ParsedJwk>>> {
        if let Some(ref res) = self.static_jwks {
            return res.clone().map_err(DbError::Internal);
        }
        let ttl = Duration::from_secs(self.cfg.jwks_cache_ttl_secs.max(30));
        if let Some(r) = Self::cached_jwks_or_neg(&*self.cache.lock().await, force_refresh, ttl) {
            return r;
        }
        let _rg = self.jwks_refresh_lock.lock().await;
        if let Some(r) = Self::cached_jwks_or_neg(&*self.cache.lock().await, force_refresh, ttl) {
            return r;
        }
        let fetched: DbResult<Arc<Vec<ParsedJwk>>> = async {
            let jwks_url = match self.cfg.jwks_uri.clone() {
                Some(u) if !u.is_empty() => u,
                _ => self
                    .fetch_discovery()
                    .await
                    .and_then(|d| d.jwks_uri)
                    .ok_or_else(|| DbError::Unauthorized("OIDC jwks_uri unavailable".into()))?,
            };
            let resp = self
                .http
                .get(&jwks_url)
                .timeout(OIDC_HTTP_TIMEOUT)
                .send()
                .await
                .map_err(|e| DbError::Unauthorized(format!("failed to fetch OIDC JWKS: {e}")))?
                .error_for_status()
                .map_err(|e| DbError::Unauthorized(format!("OIDC JWKS HTTP error: {e}")))?;
            Ok(parse_jwk_set(
                read_capped_json::<JwkSet>(resp, MAX_OIDC_RESPONSE_BYTES, "OIDC JWKS").await?,
            ))
        }
        .await;
        let mut g = self.cache.lock().await;
        match fetched {
            Ok(set) => {
                g.jwks = Some((Instant::now(), set.clone()));
                g.jwks_neg_until = None;
                Ok(set)
            }
            Err(e) => {
                g.jwks_neg_until = Some(Instant::now() + MIN_JWKS_REFRESH_INTERVAL);
                // BUG-85: return still-eligible stale JWKS (< 2*TTL) on fetch failure to prevent 401 outage flaps.
                if let Some((ts, ref set)) = g.jwks
                    && ts.elapsed() < ttl.saturating_mul(2)
                {
                    return Ok(set.clone());
                }
                Err(e)
            }
        }
    }
    fn verify_with_parsed_jwk(alg: &str, k: &ParsedJwk, signing_input: &[u8], sig: &[u8]) -> bool {
        if k.alg
            .as_deref()
            .is_some_and(|a| !a.eq_ignore_ascii_case(alg))
        {
            return false;
        }
        match (alg, &k.material) {
            ("RS256", ParsedJwkMaterial::Rsa { n, e }) => rsa::PublicKeyComponents {
                n: n.as_slice(),
                e: e.as_slice(),
            }
            .verify(&signature::RSA_PKCS1_2048_8192_SHA256, signing_input, sig)
            .is_ok(),
            ("ES256", ParsedJwkMaterial::EcP256(u)) => {
                signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, u.as_slice())
                    .verify(signing_input, sig)
                    .is_ok()
            }
            _ => false,
        }
    }
    pub async fn verify_jwt(&self, token: &str) -> DbResult<VerifiedJwtClaims> {
        if !self.cfg.enabled {
            return Err(DbError::Unauthorized(
                "OIDC/JWT authentication is not enabled".into(),
            ));
        }
        let (trimmed, now, skew) = (token.trim(), now_unix_secs(), self.cfg.clock_skew_secs);
        let cache_key: [u8; 32] = Sha256::digest(trimmed.as_bytes()).into();
        if let Some(hit) = self.verified_cache.get(&cache_key) {
            if now > hit.exp.saturating_add(skew) {
                self.verified_cache.invalidate(&cache_key);
                return Err(DbError::Unauthorized("JWT token expired".into()));
            }
            if hit.nbf.is_some_and(|n| now.saturating_add(skew) < n) {
                return Err(DbError::Unauthorized(
                    "JWT token not yet valid (nbf)".into(),
                ));
            }
            return Ok(hit.claims);
        }
        let dot1 = trimmed
            .find('.')
            .ok_or_else(|| DbError::Unauthorized("malformed JWT token".into()))?;
        let dot2 = dot1
            + 1
            + trimmed[dot1 + 1..]
                .find('.')
                .ok_or_else(|| DbError::Unauthorized("malformed JWT token".into()))?;
        let (h_b64, p_b64, s_b64, signing_input) = (
            &trimmed[..dot1],
            &trimmed[dot1 + 1..dot2],
            &trimmed[dot2 + 1..],
            &trimmed[..dot2],
        );
        if s_b64.contains('.') {
            return Err(DbError::Unauthorized("malformed JWT token".into()));
        }
        let hb = URL_SAFE_NO_PAD
            .decode(h_b64)
            .map_err(|_| DbError::Unauthorized("invalid JWT header encoding".into()))?;
        let pb = URL_SAFE_NO_PAD
            .decode(p_b64)
            .map_err(|_| DbError::Unauthorized("invalid JWT payload encoding".into()))?;
        let sb = URL_SAFE_NO_PAD
            .decode(s_b64)
            .map_err(|_| DbError::Unauthorized("invalid JWT signature encoding".into()))?;
        let header: JwtHeader = serde_json::from_slice(&hb)
            .map_err(|_| DbError::Unauthorized("invalid JWT header JSON".into()))?;
        match header.alg.as_str() {
            "HS256" => {
                let key = self.hs256_key.as_ref().ok_or_else(|| {
                    DbError::Unauthorized(
                        "HS256 JWT rejected: oidc.hs256_secret not configured".into(),
                    )
                })?;
                hmac::verify(key, signing_input.as_bytes(), &sb)
                    .map_err(|_| DbError::Unauthorized("invalid JWT HS256 signature".into()))?;
            }
            "RS256" | "ES256" => {
                let mut verified = false;
                for force in [false, true] {
                    if force && (self.static_jwks.is_some() || header.kid.is_none()) {
                        break;
                    }
                    let (jwks, mut kid_found, mut kidless_tried) =
                        (self.load_jwks(force).await?, false, 0usize);
                    for k in jwks.iter() {
                        if let Some(ref kid) = header.kid {
                            if k.kid.as_deref() != Some(kid.as_str()) {
                                continue;
                            }
                            kid_found = true;
                        } else {
                            if kidless_tried >= 8 {
                                break;
                            }
                            kidless_tried += 1;
                        }
                        if Self::verify_with_parsed_jwk(
                            &header.alg,
                            k,
                            signing_input.as_bytes(),
                            &sb,
                        ) {
                            verified = true;
                            break;
                        }
                    }
                    if verified || (header.kid.is_some() && kid_found) {
                        break;
                    }
                }
                if !verified {
                    return Err(DbError::Unauthorized(format!(
                        "invalid JWT {} signature",
                        header.alg
                    )));
                }
            }
            other => {
                return Err(DbError::Unauthorized(format!(
                    "unsupported JWT algorithm '{other}'"
                )));
            }
        }
        let claims: serde_json::Value = serde_json::from_slice(&pb)
            .map_err(|_| DbError::Unauthorized("invalid JWT claims JSON".into()))?;
        let exp = claims
            .get("exp")
            .and_then(parse_numeric_date)
            .filter(|&e| e > 0)
            .ok_or_else(|| DbError::Unauthorized("JWT missing or invalid 'exp' claim".into()))?;
        if now > exp.saturating_add(skew) {
            return Err(DbError::Unauthorized("JWT token expired".into()));
        }
        let nbf = match claims.get("nbf") {
            Some(v) if !v.is_null() => {
                let n = parse_numeric_date(v)
                    .ok_or_else(|| DbError::Unauthorized("JWT invalid 'nbf' claim".into()))?;
                if now.saturating_add(skew) < n {
                    return Err(DbError::Unauthorized(
                        "JWT token not yet valid (nbf)".into(),
                    ));
                }
                Some(n)
            }
            _ => None,
        };
        // BUG-85: trim issuer and reject empty trimmed issuer (e.g. "/") so missing `iss` claims cannot bypass verification.
        if !self.cfg.issuer.trim().is_empty() {
            let exp_iss = self.cfg.issuer.trim().trim_end_matches('/');
            let iss = claims.get("iss").and_then(|v| v.as_str()).unwrap_or("");
            let got_iss = iss.trim().trim_end_matches('/');
            if exp_iss.is_empty() || got_iss.is_empty() || got_iss != exp_iss {
                return Err(DbError::Unauthorized(format!(
                    "JWT issuer mismatch: expected '{}', got '{iss}'",
                    self.cfg.issuer
                )));
            }
        }
        if let Some(exp_aud) = self
            .cfg
            .audience
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| self.cfg.client_id.as_deref().filter(|s| !s.is_empty()))
        {
            let ok = match claims.get("aud") {
                Some(serde_json::Value::String(s)) => s == exp_aud,
                Some(serde_json::Value::Array(a)) => a.iter().any(|v| v.as_str() == Some(exp_aud)),
                _ => false,
            };
            if !ok {
                return Err(DbError::Unauthorized(format!(
                    "JWT audience mismatch (expected '{exp_aud}')"
                )));
            }
        }
        let subject = claims
            .get("sub")
            .and_then(|v| v.as_str())
            .or_else(|| claims.get("email").and_then(|v| v.as_str()))
            .unwrap_or("unknown")
            .to_string();
        let email = claims
            .get("email")
            .and_then(|v| v.as_str())
            .map(String::from);
        let tenant = match claims.get(&self.cfg.tenant_claim) {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) if !s.trim().is_empty() => {
                Some(s.trim().to_string())
            }
            Some(_) => return Err(DbError::Unauthorized("malformed JWT tenant claim".into())),
        };
        let (mut roles, mut has_explicit_authz_claims) = (Vec::new(), false);
        if let Some(rv) = claims.get(&self.cfg.roles_claim)
            && !rv.is_null()
        {
            has_explicit_authz_claims = true;
            match rv {
                serde_json::Value::Array(arr) => {
                    for item in arr {
                        let s = item.as_str().ok_or_else(|| {
                            DbError::Unauthorized("JWT roles claim must contain strings".into())
                        })?;
                        if !s.trim().is_empty() {
                            roles.push(s.trim().to_string());
                        }
                    }
                }
                serde_json::Value::String(s) => roles.extend(
                    s.split(|c: char| c == ',' || c.is_ascii_whitespace())
                        .filter(|p| !p.is_empty())
                        .map(String::from),
                ),
                _ => return Err(DbError::Unauthorized("malformed JWT roles claim".into())),
            }
        }
        let grants: Vec<RbacGrant> = match claims.get(&self.cfg.grants_claim) {
            Some(v) if !v.is_null() => {
                has_explicit_authz_claims = true;
                serde_json::from_value(v.clone()).map_err(|e| {
                    DbError::Unauthorized(format!("malformed JWT grants claim: {e}"))
                })?
            }
            _ => Vec::new(),
        };
        let is_admin =
            self.cfg.admin_role.as_deref().is_some_and(|ar| {
                !ar.is_empty() && roles.iter().any(|r| r.eq_ignore_ascii_case(ar))
            });
        let verified = VerifiedJwtClaims {
            subject,
            email,
            tenant,
            roles,
            grants,
            is_admin,
            has_explicit_authz_claims,
        };
        self.verified_cache.insert(
            cache_key,
            CachedVerifiedJwt {
                claims: verified.clone(),
                exp,
                nbf,
            },
        );
        Ok(verified)
    }
}
pub fn sign_hs256_jwt(claims: &serde_json::Value, secret: &str) -> String {
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap_or_default())
    );
    let tag = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
        input.as_bytes(),
    );
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(tag.as_ref()))
}
