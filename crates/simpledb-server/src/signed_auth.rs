//! HMAC-SHA256 signed `TenantContext` propagation between Router and Cell nodes.
use aws_lc_rs::hmac;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use simpledb_common::{TenantContext, now_unix_ms};

pub const HDR_SIGNED_TENANT: &str = "x-db-signed-tenant";
const SIGNED_TENANT_TTL_MS: u64 = 5_000;
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SignedPayload { ctx: TenantContext, exp_unix_ms: u64 }

pub fn sign_tenant_context(secret: &str, ctx: &TenantContext) -> Option<String> {
    if secret.is_empty() { return None; }
    let raw = serde_json::to_vec(&SignedPayload { ctx: ctx.clone(), exp_unix_ms: now_unix_ms().saturating_add(SIGNED_TENANT_TTL_MS) }).ok()?;
    let b64 = URL_SAFE_NO_PAD.encode(&raw); let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()), b64.as_bytes());
    Some(format!("{b64}.{}", hex::encode(tag.as_ref())))
}

pub fn verify_signed_tenant_context(secret: &str, header_val: &str, expected_slug: &str) -> Option<TenantContext> {
    if secret.is_empty() { return None; }
    let (b64, sig_hex) = header_val.split_once('.')?; let sig = hex::decode(sig_hex).ok()?;
    hmac::verify(&hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()), b64.as_bytes(), &sig).ok()?;
    let payload: SignedPayload = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(b64).ok()?).ok()?;
    (now_unix_ms() <= payload.exp_unix_ms && payload.ctx.tenant_slug.eq_ignore_ascii_case(expected_slug)).then_some(payload.ctx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::{ApiKeyRole, TenantQuota};
    #[test]
    fn signed_tenant_context_roundtrip_and_tamper_rejection() {
        let ctx = TenantContext { tenant_id: 7, tenant_slug: "acme".into(), principal: "key-1".into(), role: ApiKeyRole::ReadWrite, quota: TenantQuota::default(), ..TenantContext::default_tenant() };
        let hdr = sign_tenant_context("top-secret-token", &ctx).unwrap();
        let ok = verify_signed_tenant_context("top-secret-token", &hdr, "acme").unwrap();
        assert_eq!((ok.tenant_id, ok.principal.as_str()), (7, "key-1"));
        assert!(verify_signed_tenant_context("wrong-secret", &hdr, "acme").is_none());
        assert!(verify_signed_tenant_context("top-secret-token", &hdr, "other").is_none());
        assert!(verify_signed_tenant_context("top-secret-token", &format!("{hdr}0"), "acme").is_none());
    }
}
