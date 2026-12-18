macro_rules! dto {
    ($($(#[$m:meta])* $vis:vis struct $n:ident { $( $(#[$fm:meta])* $fvis:vis $f:ident : $t:ty ),* $(,)? })*) => {
        $( #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)] $(#[$m])* $vis struct $n { $( $(#[$fm])* $fvis $f: $t ),* } )*
    };
}
macro_rules! structs {
    ($($(#[$m:meta])* $vis:vis struct $n:ident $(<$($lt:lifetime),*>)? { $( $(#[$fm:meta])* $fvis:vis $f:ident : $t:ty ),* $(,)? })*) => {
        $( $(#[$m])* $vis struct $n $(<$($lt),*>)? { $( $(#[$fm])* $fvis $f: $t ),* } )*
    };
}
macro_rules! bail_if { ($c:expr, $e:expr) => { if $c { return Err($e); } }; }
macro_rules! ret_if { ($c:expr, $v:expr) => { if $c { return $v; } }; }
macro_rules! when { ($c:expr => $e:expr) => { if $c { $e; } }; }
macro_rules! fns {
    ($($(#[$m:meta])* $vis:vis fn $n:ident ( $($args:tt)* ) $(-> $r:ty)? $b:block)*) => {
        $( $(#[$m])* $vis fn $n ( $($args)* ) $(-> $r)? $b )*
    };
}
macro_rules! afns {
    ($($(#[$m:meta])* $vis:vis async fn $n:ident ( $($args:tt)* ) $(-> $r:ty)? $b:block)*) => {
        $( $(#[$m])* $vis async fn $n ( $($args)* ) $(-> $r)? $b )*
    };
}
macro_rules! err_fns {
    ($($fn:ident => $v:ident),* $(,)?) => {
        $(pub(crate) fn $fn(m: impl std::fmt::Display) -> simpledb_common::DbError { simpledb_common::DbError::$v(m.to_string()) })*
    };
}
err_fns! {
    int_err => Internal, cor_err => Corruption, sem_err => SemanticError, busy_err => ServerBusy,
    unauth_err => Unauthorized, conflict_err => WriteConflict, unsup_err => Unsupported, sto_err => Storage,
}
fns! {
    pub(crate) fn with_bearer(rb: reqwest::RequestBuilder, tok: Option<&str>) -> reqwest::RequestBuilder {
        match tok { Some(t) => rb.header("authorization", format!("Bearer {t}")), None => rb }
    }
    pub(crate) fn truncate_chars(s: &str, max: usize) -> String {
        match s.char_indices().nth(max) { Some((i, _)) => format!("{}...", &s[..i]), None => s.into() }
    }
    pub(crate) fn match_secret(exp: Option<&str>, got: Option<&str>) -> bool {
        exp.is_some_and(|e| !e.is_empty() && got.is_some_and(|g| simpledb_common::const_time_eq(g.as_bytes(), e.as_bytes())))
    }
    pub(crate) fn next_key_after(pfx: &[u8], key: &[u8]) -> bytes::Bytes {
        let mut b = bytes::BytesMut::with_capacity(pfx.len() + key.len() + 1);
        b.extend_from_slice(pfx); b.extend_from_slice(key); b.extend_from_slice(&[0]); b.freeze()
    }
    pub(crate) fn skip_interval(d: std::time::Duration) -> tokio::time::Interval {
        let mut tk = tokio::time::interval(d); tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip); tk
    }
}
pub(crate) struct MapLockGuard<K: Eq + std::hash::Hash> {
    map: std::sync::Arc<dashmap::DashMap<K, std::sync::Arc<tokio::sync::Mutex<()>>>>, key: K, guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}
impl<K: Eq + std::hash::Hash> Drop for MapLockGuard<K> {
    fns! { fn drop(&mut self) { self.guard.take(); self.map.remove_if(&self.key, |_, a| std::sync::Arc::strong_count(a) <= 1); } }
}
pub(crate) async fn lock_map_key<K: Eq + std::hash::Hash + Clone>(
    map: &std::sync::Arc<dashmap::DashMap<K, std::sync::Arc<tokio::sync::Mutex<()>>>>, key: K,
) -> MapLockGuard<K> {
    let mut g = MapLockGuard { map: map.clone(), key: key.clone(), guard: None }; let mu = map
        .entry(key).or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(()))).value().clone();
    g.guard = Some(mu.lock_owned().await); g
}

pub mod audit_sink;
pub mod auth_quota;
pub mod datanode;
pub mod diagnostics;
pub mod dist_control;
pub mod dump;
pub mod grpc;
pub mod ha;
pub mod internal_dist;
pub mod metrics;
pub mod migration;
pub mod native;
pub mod oidc;
pub mod openapi;
pub mod otel;
pub mod protocol;
pub mod server;
pub mod signed_auth;
pub mod sse;
pub mod tls;
pub mod ui;

pub use audit_sink::{AuditSinkHandle, compute_hmac_sha256_hex};
pub use datanode::{
    DataNodeOptions, DataNodeState, DataNodeStatus, GlobalMemoryArbiter, HDR_LS_ID, LogStreamHost,
    LsMountConfig, MemoryArbiterSnapshot, RunningDataNode, attach_managed_dr_to_mounts,
    build_managed_datanode_mounts,
    build_single_managed_mount, start_datanode,
};
pub use diagnostics::{AuditEvent, DiagnosticsStore, SlowQueryRecord};
pub use otel::{HDR_TRACE_ID, HDR_TRACEPARENT, OtelTracer, TraceContext};
pub use server::{AppState, NodeRuntime, RunningNode, ServerOptions, build_router};
pub use server::{start_primary_node, start_primary_node_with_options};
pub use server::{start_replica_node, start_replica_node_with_options};
