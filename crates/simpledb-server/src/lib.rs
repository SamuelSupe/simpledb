pub mod audit_sink;
pub mod auth_quota;
pub mod diagnostics;
pub mod dump;
pub mod ha;
pub mod internal_dist;
pub mod metrics;
pub mod migration;
pub mod oidc;
pub mod openapi;
pub mod otel;
pub mod protocol;
pub mod server;
pub mod sse;
pub mod tls;
pub mod ui;
pub use audit_sink::{AuditSinkHandle, compute_hmac_sha256_hex};
pub use diagnostics::{AuditEvent, DiagnosticsStore, SlowQueryRecord};
pub use otel::{HDR_TRACE_ID, HDR_TRACEPARENT, OtelTracer, TraceContext};
pub use server::{
    AppState, NodeRuntime, RunningNode, ServerOptions, build_router, start_primary_node,
    start_primary_node_with_options, start_replica_node, start_replica_node_with_options,
};
