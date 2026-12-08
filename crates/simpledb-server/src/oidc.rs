use std::sync::Arc;
use std::time::{Duration, Instant};
use aws_lc_rs::{hmac, rsa, signature};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use simpledb_common::config::OidcConfig;
use simpledb_common::{DbError, DbResult, RbacGrant, now_unix_secs};
use tokio::sync::Mutex as AsyncMutex;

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
    jwks: Option<(Instant, JwkSet)>,
}

pub struct OidcVerifier {
    cfg: OidcConfig,
    http: reqwest::Client,
    cache: AsyncMutex<CachedOidcMeta>,
}

impl OidcVerifier {
    pub fn new(cfg: OidcConfig, http: reqwest::Client) -> Arc<Self> {
        Arc::new(Self { cfg, http, cache: AsyncMutex::new(CachedOidcMeta::default()) })
    }

    pub fn config(&self) -> &OidcConfig { &self.cfg }

    pub fn is_enabled(&self) -> bool { self.cfg.enabled }

    pub fn looks_like_jwt(token: &str) -> bool {
        let t = token.trim();
        !t.starts_with("smdb_") && t.split('.').count() == 3
    }

    async fn fetch_discovery(&self) -> Option<OidcDiscoveryDoc> {
        if self.cfg.issuer.trim().is_empty() { return None; }
        let ttl = Duration::from_secs(self.cfg.jwks_cache_ttl_secs.max(30));
        {
            let g = self.cache.lock().await;
            if let Some((ts, ref doc)) = g.discovery && ts.elapsed() < ttl {
                return Some(doc.clone());
            }
        }
        let url = format!("{}/.well-known/openid-configuration", self.cfg.issuer.trim_end_matches('/'));
        let doc = self.http.get(&url).send().await.ok()?.json::<OidcDiscoveryDoc>().await.ok()?;
        self.cache.lock().await.discovery = Some((Instant::now(), doc.clone()));
        Some(doc)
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
        let need_disc = self.cfg.authorization_endpoint.is_none() || self.cfg.token_endpoint.is_none();
        let disc = if need_disc { self.fetch_discovery().await } else { None };
        OidcPublicConfig {
            enabled: true,
            issuer: self.cfg.issuer.clone(),
            client_id: self.cfg.client_id.clone(),
            authorization_endpoint: self.cfg.authorization_endpoint.clone().or_else(|| disc.as_ref().and_then(|d| d.authorization_endpoint.clone())),
            token_endpoint: self.cfg.token_endpoint.clone().or_else(|| disc.as_ref().and_then(|d| d.token_endpoint.clone())),
            scopes: self.cfg.scopes.clone(),
        }
    }

    async fn load_jwks(&self, force_refresh: bool) -> DbResult<JwkSet> {
        if let Some(ref static_val) = self.cfg.static_jwks {
            return serde_json::from_value::<JwkSet>(static_val.clone())
                .map_err(|e| DbError::Internal(format!("invalid oidc.static_jwks: {e}")));
        }
        let ttl = Duration::from_secs(self.cfg.jwks_cache_ttl_secs.max(30));
        if !force_refresh {
            let g = self.cache.lock().await;
            if let Some((ts, ref set)) = g.jwks && ts.elapsed() < ttl {
                return Ok(set.clone());
            }
        }
        let jwks_url = match self.cfg.jwks_uri.clone() {
            Some(u) if !u.is_empty() => u,
            _ => self.fetch_discovery().await.and_then(|d| d.jwks_uri)
                .ok_or_else(|| DbError::Unauthorized("OIDC jwks_uri unavailable".into()))?,
        };
        let resp = self.http.get(&jwks_url).send().await
            .map_err(|e| DbError::Unauthorized(format!("failed to fetch OIDC JWKS: {e}")))?;
        let set = resp.json::<JwkSet>().await
            .map_err(|e| DbError::Unauthorized(format!("invalid OIDC JWKS response: {e}")))?;
        self.cache.lock().await.jwks = Some((Instant::now(), set.clone()));
        Ok(set)
    }

    fn verify_with_jwk(alg: &str, key: &JwkKey, signing_input: &[u8], sig: &[u8]) -> bool {
        if let Some(ref ka) = key.alg && !ka.eq_ignore_ascii_case(alg) {
            return false;
        }
        match (alg, key.kty.as_str()) {
            ("RS256", "RSA") => {
                let (Some(n_b64), Some(e_b64)) = (&key.n, &key.e) else { return false; };
                let (Ok(n), Ok(e)) = (URL_SAFE_NO_PAD.decode(n_b64), URL_SAFE_NO_PAD.decode(e_b64)) else { return false; };
                rsa::PublicKeyComponents { n, e }
                    .verify(&signature::RSA_PKCS1_2048_8192_SHA256, signing_input, sig)
                    .is_ok()
            }
            ("ES256", "EC") => {
                if !key.crv.as_deref().is_some_and(|c| c == "P-256") { return false; }
                let (Some(x_b64), Some(y_b64)) = (&key.x, &key.y) else { return false; };
                let (Ok(x), Ok(y)) = (URL_SAFE_NO_PAD.decode(x_b64), URL_SAFE_NO_PAD.decode(y_b64)) else { return false; };
                if x.len() != 32 || y.len() != 32 { return false; }
                let mut uncompressed = Vec::with_capacity(65);
                uncompressed.push(0x04);
                uncompressed.extend_from_slice(&x);
                uncompressed.extend_from_slice(&y);
                signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, &uncompressed)
                    .verify(signing_input, sig)
                    .is_ok()
            }
            _ => false,
        }
    }

    pub async fn verify_jwt(&self, token: &str) -> DbResult<VerifiedJwtClaims> {
        if !self.cfg.enabled {
            return Err(DbError::Unauthorized("OIDC/JWT authentication is not enabled".into()));
        }
        let mut parts = token.trim().split('.');
        let (Some(h_b64), Some(p_b64), Some(s_b64), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
            return Err(DbError::Unauthorized("malformed JWT token".into()));
        };
        let header_bytes = URL_SAFE_NO_PAD.decode(h_b64).map_err(|_| DbError::Unauthorized("invalid JWT header encoding".into()))?;
        let payload_bytes = URL_SAFE_NO_PAD.decode(p_b64).map_err(|_| DbError::Unauthorized("invalid JWT payload encoding".into()))?;
        let sig_bytes = URL_SAFE_NO_PAD.decode(s_b64).map_err(|_| DbError::Unauthorized("invalid JWT signature encoding".into()))?;
        let header: JwtHeader = serde_json::from_slice(&header_bytes).map_err(|_| DbError::Unauthorized("invalid JWT header JSON".into()))?;
        let signing_input = format!("{h_b64}.{p_b64}");

        match header.alg.as_str() {
            "HS256" => {
                let secret = self.cfg.hs256_secret.as_deref().filter(|s| !s.is_empty())
                    .ok_or_else(|| DbError::Unauthorized("HS256 JWT rejected: oidc.hs256_secret not configured".into()))?;
                let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
                hmac::verify(&key, signing_input.as_bytes(), &sig_bytes)
                    .map_err(|_| DbError::Unauthorized("invalid JWT HS256 signature".into()))?;
            }
            "RS256" | "ES256" => {
                let mut verified = false;
                for force in [false, true] {
                    if force && self.cfg.static_jwks.is_some() { break; }
                    let jwks = self.load_jwks(force).await?;
                    let cands: Vec<&JwkKey> = match &header.kid {
                        Some(kid) => jwks.keys.iter().filter(|k| k.kid.as_deref() == Some(kid.as_str())).collect(),
                        None => jwks.keys.iter().collect(),
                    };
                    if cands.iter().any(|k| Self::verify_with_jwk(&header.alg, k, signing_input.as_bytes(), &sig_bytes)) {
                        verified = true;
                        break;
                    }
                    if !cands.is_empty() { break; }
                }
                if !verified {
                    return Err(DbError::Unauthorized(format!("invalid JWT {} signature", header.alg)));
                }
            }
            other => return Err(DbError::Unauthorized(format!("unsupported JWT algorithm '{other}'"))),
        }

        let claims: serde_json::Value = serde_json::from_slice(&payload_bytes)
            .map_err(|_| DbError::Unauthorized("invalid JWT claims JSON".into()))?;
        let now = now_unix_secs();
        let skew = self.cfg.clock_skew_secs;

        let exp = claims.get("exp").and_then(|v| v.as_u64())
            .ok_or_else(|| DbError::Unauthorized("JWT missing required 'exp' claim".into()))?;
        if now > exp.saturating_add(skew) {
            return Err(DbError::Unauthorized("JWT token expired".into()));
        }
        if let Some(nbf) = claims.get("nbf").and_then(|v| v.as_u64()) && now.saturating_add(skew) < nbf {
            return Err(DbError::Unauthorized("JWT token not yet valid (nbf)".into()));
        }
        if !self.cfg.issuer.is_empty() {
            let iss = claims.get("iss").and_then(|v| v.as_str()).unwrap_or("");
            if iss.trim_end_matches('/') != self.cfg.issuer.trim_end_matches('/') {
                return Err(DbError::Unauthorized(format!("JWT issuer mismatch: expected '{}', got '{iss}'", self.cfg.issuer)));
            }
        }
        if let Some(ref exp_aud) = self.cfg.audience && !exp_aud.is_empty() {
            let aud_ok = match claims.get("aud") {
                Some(serde_json::Value::String(s)) => s == exp_aud,
                Some(serde_json::Value::Array(arr)) => arr.iter().any(|v| v.as_str() == Some(exp_aud.as_str())),
                _ => false,
            };
            if !aud_ok {
                return Err(DbError::Unauthorized(format!("JWT audience mismatch (expected '{exp_aud}')")));
            }
        }

        let subject = claims.get("sub").and_then(|v| v.as_str())
            .or_else(|| claims.get("email").and_then(|v| v.as_str()))
            .unwrap_or("unknown")
            .to_string();
        let email = claims.get("email").and_then(|v| v.as_str()).map(String::from);
        let tenant = claims.get(&self.cfg.tenant_claim).and_then(|v| v.as_str()).map(String::from);

        let mut roles = Vec::new();
        if let Some(rv) = claims.get(&self.cfg.roles_claim) {
            match rv {
                serde_json::Value::Array(arr) => {
                    for item in arr {
                        if let Some(s) = item.as_str() && !s.trim().is_empty() { roles.push(s.trim().to_string()); }
                    }
                }
                serde_json::Value::String(s) => {
                    for part in s.split(|c: char| c == ',' || c.is_ascii_whitespace()) {
                        if !part.is_empty() { roles.push(part.to_string()); }
                    }
                }
                _ => {}
            }
        }
        let grants: Vec<RbacGrant> = claims.get(&self.cfg.grants_claim)
            .and_then(|v| serde_json::from_value::<Vec<RbacGrant>>(v.clone()).ok())
            .unwrap_or_default();
        let is_admin = self.cfg.admin_role.as_deref().is_some_and(|ar| !ar.is_empty() && roles.iter().any(|r| r.eq_ignore_ascii_case(ar)));

        Ok(VerifiedJwtClaims { subject, email, tenant, roles, grants, is_admin })
    }
}

/// Sign an HS256 JWT (for testing and internal tooling).
pub fn sign_hs256_jwt(claims: &serde_json::Value, secret: &str) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap_or_default());
    let input = format!("{hdr}.{pay}");
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let tag = hmac::sign(&key, input.as_bytes());
    let sig = URL_SAFE_NO_PAD.encode(tag.as_ref());
    format!("{input}.{sig}")
}
