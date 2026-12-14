use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
pub const OPENAPI_JSON: &str = include_str!("../../../docs/openapi.json");
const DOCS_HTML: &str = include_str!("../../../docs/docs.html");
pub async fn handle_openapi_json() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        OPENAPI_JSON,
    )
        .into_response()
}
pub async fn handle_docs_html() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        DOCS_HTML,
    )
        .into_response()
}
