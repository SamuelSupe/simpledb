use axum::response::{IntoResponse, Response};
use axum::{body::Body, extract::Path, http::{HeaderMap, StatusCode, header}};
include!(concat!(env!("OUT_DIR"), "/ui_assets.rs"));
const FALLBACK_HTML: &str = "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\" /><title>SimpleDB Studio</title></head><body style=\"font-family:system-ui,sans-serif;background:#0b0f17;color:#e2e8f0;padding:40px;\"><h1>SimpleDB Studio UI not built</h1><p>Run <code>cd ui &amp;&amp; npm install &amp;&amp; npm run build</code> and rebuild <code>simpledb-server</code> to embed the web UI.</p><p><a href=\"/v1/docs\" style=\"color:#38bdf8;\">OpenAPI Docs (/v1/docs)</a></p></body></html>";
const UI_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'";
fns! {
    fn find_asset(rel: &str) -> Option<&'static EmbeddedUiAsset> { UI_ASSETS.binary_search_by_key(&rel, |a| a.path).ok().map(|i| &UI_ASSETS[i]) }
    fn etag_matches(h: &HeaderMap, etag: &str) -> bool {
        h.get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok()).is_some_and(|raw| raw.split(',').any(|c| matches!(c.trim().trim_start_matches("W/"), t if t == "*" || t == etag)))
    }
    fn asset_response(h: &HeaderMap, a: &'static EmbeddedUiAsset) -> Response {
        let cache = if a.immutable { "public, max-age=31536000, immutable" } else { "no-cache" };
        let b = Response::builder()
            .header(header::ETAG, a.etag)
            .header(header::CACHE_CONTROL, cache)
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .header(header::X_FRAME_OPTIONS, "DENY")
            .header(header::REFERRER_POLICY, "no-referrer")
            .header(header::CONTENT_SECURITY_POLICY, UI_CSP);
        ret_if!(etag_matches(h, a.etag), b.status(StatusCode::NOT_MODIFIED).body(Body::empty()).unwrap());
        b.status(StatusCode::OK).header(header::CONTENT_TYPE, a.mime).body(Body::from(a.bytes)).unwrap()
    }
    fn index_response(h: &HeaderMap) -> Response {
        if let Some(idx) = find_asset("index.html") { return asset_response(h, idx); }
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .header(header::X_FRAME_OPTIONS, "DENY")
            .header(header::REFERRER_POLICY, "no-referrer")
            .header(header::CONTENT_SECURITY_POLICY, UI_CSP)
            .body(Body::from(FALLBACK_HTML))
            .unwrap()
    }
}
afns! {
    pub async fn handle_ui_request(h: &HeaderMap, raw: &str) -> Response {
        let s = raw.strip_prefix("/ui/").or_else(|| raw.strip_prefix("/ui")).unwrap_or(raw).trim_start_matches('/');
        ret_if!(s.is_empty(), index_response(h));
        ret_if!(s.split('/').any(|p| p == ".." || p == "."), (StatusCode::BAD_REQUEST, "invalid ui asset path").into_response());
        if let Some(a) = find_asset(s) { return asset_response(h, a); }
        let missing_file = s.starts_with("assets/") || s.rsplit('/').next().unwrap_or("").contains('.');
        ret_if!(missing_file, (StatusCode::NOT_FOUND, "ui asset not found").into_response()); index_response(h)
    }
    pub async fn handle_ui_index(h: HeaderMap) -> Response { index_response(&h) }
    pub async fn handle_ui_wildcard(h: HeaderMap, Path(p): Path<String>) -> Response { handle_ui_request(&h, &p).await }
}
