macro_rules! dto {
    ($($(#[$m:meta])* $vis:vis struct $n:ident { $( $(#[$fm:meta])* $fvis:vis $f:ident : $t:ty ),* $(,)? })*) => {
        $( #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)] $(#[$m])* $vis struct $n { $( $(#[$fm])* $fvis $f: $t ),* } )*
    };
}
macro_rules! structs {
    ($($(#[$m:meta])* $vis:vis struct $n:ident $(<$lt:lifetime>)? { $( $(#[$fm:meta])* $fvis:vis $f:ident : $t:ty ),* $(,)? })*) => {
        $( $(#[$m])* $vis struct $n $(<$lt>)? { $( $(#[$fm])* $fvis $f: $t ),* } )*
    };
}
macro_rules! bail_if {
    ($c:expr, $e:expr) => {
        if $c {
            return Err($e);
        }
    };
}
macro_rules! ret_if {
    ($c:expr, $v:expr) => {
        if $c {
            return $v;
        }
    };
}
macro_rules! when {
    ($c:expr => $e:expr) => {
        if $c {
            $e;
        }
    };
}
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
macro_rules! with_guard {
    ($g:ident = $acq:expr; $ttl:expr => $body:expr) => {{
        let $g = $acq;
        let res = tokio::time::timeout($ttl, async { $body }).await;
        $g.release().await;
        res
    }};
}
macro_rules! err_fns {
    ($($fn:ident => $v:ident),* $(,)?) => {
        $(pub(crate) fn $fn(m: impl std::fmt::Display) -> simpledb_common::DbError {
            simpledb_common::DbError::$v(m.to_string())
        })*
    };
}
err_fns! {
    int_err => Internal, cor_err => Corruption, sem_err => SemanticError, busy_err => ServerBusy,
    conflict_err => WriteConflict, unsup_err => Unsupported, sto_err => Storage,
}
fns! { pub(crate) fn elapsed_ms(t: std::time::Instant) -> f64 { t.elapsed().as_secs_f64() * 1000.0 } }
pub(crate) async fn wait_shutdown(rx: &mut tokio::sync::watch::Receiver<bool>) {
    while !*rx.borrow() && rx.changed().await.is_ok() {}
}
pub(crate) fn spawn_poller<F, Fut>(
    mut sd: tokio::sync::watch::Receiver<bool>,
    dur: std::time::Duration,
    delayed: bool,
    mut f: F,
) -> tokio::task::JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    tokio::spawn(async move {
        let now = tokio::time::Instant::now();
        let mut tk = tokio::time::interval_at(if delayed { now + dur } else { now }, dur);
        tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if *sd.borrow() {
                break;
            }
            tokio::select! {
                biased;
                _ = wait_shutdown(&mut sd) => break,
                _ = tk.tick() => {
                    tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut sd) => break,
                        _ = f() => {}
                    }
                }
            }
        }
    })
}

mod archive;
mod control;
mod ddl;
pub mod dist_exec;
pub mod dist_txn;
mod generation;
mod join;
pub mod pool;
pub mod proxy;
mod replay;
pub mod write_set;
mod write_turn;

pub use dist_txn::DistributedRuntime;
pub use pool::router_topology_version_path;
pub use pool::{CellPool, CellTopology, CellTopologyView, NodeStatusView, NodeTarget};
pub use pool::{PersistedCellSpec, PersistedRouterTopology, RouterDirectory};
pub use pool::{ROUTER_TOPOLOGY_OBJECT_PATH, ROUTER_TOPOLOGY_VERSION_PREFIX};
pub use proxy::{RouterOptions, RouterState, RunningRouter, decide_routing};
pub use proxy::{start_router_node, start_router_node_with_options, start_router_node_with_tls};
