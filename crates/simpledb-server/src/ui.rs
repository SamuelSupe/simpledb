use axum::body::Body;
use axum::extract::Path;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};

include!(concat!(env!("OUT_DIR"), "/ui_assets.rs"));

const FALLBACK_NOT_BUILT_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8" /><title>SimpleDB Studio</title></head>
<body style="font-family:system-ui,sans-serif;background:#0b0f17;color:#e2e8f0;padding:40px;">
  <h1>SimpleDB Studio UI not built</h1>
  <p>Run <code>cd ui &amp;&amp; npm install &amp;&amp; npm run build</code> and rebuild <code>simpledb-server</code> to embed the web UI.</p>
  <p><a href="/v1/docs" style="color:#38bdf8;">OpenAPI Docs (/v1/docs)</a></p>
</body>
</html>"#;

fn find_asset(rel: &str) -> Option<&'static EmbeddedUiAsset> {
    UI_ASSETS.binary_search_by_key(&rel, |a| a.path).ok().map(|idx| &UI_ASSETS[idx])
}

fn etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    let Some(raw) = headers.get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    raw.split(',').any(|cand| {
        let trimmed = cand.trim().trim_start_matches("W/");
        trimmed == "*" || trimmed == etag
    })
}

fn asset_response(headers: &HeaderMap, asset: &'static EmbeddedUiAsset) -> Response {
    let cache = if asset.immutable {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    if etag_matches(headers, asset.etag) {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, asset.etag)
            .header(header::CACHE_CONTROL, cache)
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .body(Body::empty())
            .unwrap();
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, asset.mime)
        .header(header::ETAG, asset.etag)
        .header(header::CACHE_CONTROL, cache)
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(Body::from(asset.bytes))
        .unwrap()
}

fn index_response(headers: &HeaderMap) -> Response {
    if let Some(index) = find_asset("index.html") {
        return asset_response(headers, index);
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(Body::from(FALLBACK_NOT_BUILT_HTML))
        .unwrap()
}

/// Serves embedded SimpleDB Studio assets for `/ui`, `/ui/`, and `/ui/<subpath>`.
pub async fn handle_ui_request(headers: &HeaderMap, raw_path: &str) -> Response {
    let stripped = raw_path
        .strip_prefix("/ui/")
        .or_else(|| raw_path.strip_prefix("/ui"))
        .unwrap_or(raw_path)
        .trim_start_matches('/');
    if stripped.is_empty() {
        return index_response(headers);
    }
    if stripped.split('/').any(|seg| seg == ".." || seg == ".") {
        return (StatusCode::BAD_REQUEST, "invalid ui asset path").into_response();
    }
    if let Some(asset) = find_asset(stripped) {
        return asset_response(headers, asset);
    }
    let last_seg = stripped.rsplit('/').next().unwrap_or("");
    if stripped.starts_with("assets/") || last_seg.contains('.') {
        return (StatusCode::NOT_FOUND, "ui asset not found").into_response();
    }
    index_response(headers)
}

pub async fn handle_ui_index(headers: HeaderMap) -> Response {
    index_response(&headers)
}

pub async fn handle_ui_wildcard(headers: HeaderMap, Path(path): Path<String>) -> Response {
    handle_ui_request(&headers, &path).await
}
