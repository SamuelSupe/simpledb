use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

pub const OPENAPI_JSON: &str = include_str!("../../../docs/openapi.json");
const DOCS_HTML: &str = include_str!("../../../docs/docs.html");
const DOCS_CSP: &str = "default-src 'self'; script-src 'self' 'unsafe-inline' https://unpkg.com; style-src 'self' 'unsafe-inline' https://unpkg.com; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'";
afns! {
    pub async fn handle_openapi_json() -> Response {
        (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/json; charset=utf-8"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            OPENAPI_JSON,
        )
            .into_response()
    }
    pub async fn handle_docs_html() -> Response {
        (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                (header::X_FRAME_OPTIONS, "DENY"),
                (header::REFERRER_POLICY, "no-referrer"),
                (header::CONTENT_SECURITY_POLICY, DOCS_CSP),
            ],
            DOCS_HTML,
        )
            .into_response()
    }
}
