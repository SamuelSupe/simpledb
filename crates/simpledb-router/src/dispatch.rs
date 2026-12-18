//! Per-Router dispatch counters. Destination labels are indices in the managed
//! spec, never arbitrary addresses supplied by a client.
use dashmap::DashMap;
use simpledb_common::cluster::ManagedClusterSpec;
use simpledb_server::internal_dist::wire::{DistReadOp, DistRpcReq};
use std::{fmt::Write, sync::OnceLock, time::Instant};

pub(crate) fn classify(req: &DistRpcReq) -> &'static str {
    use DistRpcReq::*;
    match req {
        PartialRead(.., op) => match op {
            DistReadOp::Select(..) => "select",
            DistReadOp::SelectKeys(..) => "keys",
            DistReadOp::PartialAgg(..) => "aggregate",
            DistReadOp::CellTask(..) => "cell_task",
            DistReadOp::JoinPage(..) => "scan_page",
            _ => "other_read",
        },
        LocalBatch(..)
        | LocalBatchAt(..)
        | ExecPrewrite(..)
        | Stage(..)
        | Commit2pc(..)
        | Rollback2pc(..)
        | AcquirePessimisticLock { .. }
        | ReleasePessimisticLock(..) => "write",
        _ => "control",
    }
}

#[derive(Default)]
struct Totals {
    count: u64,
    micros: u64,
    encode_micros: u64,
    bytes: u64,
}

#[derive(Default)]
pub(crate) struct Metrics {
    origins: OnceLock<Vec<String>>,
    totals: DashMap<(&'static str, &'static str, Option<usize>), Totals>,
}

pub(crate) struct Timer<'a> {
    metrics: &'a Metrics,
    op: &'static str,
    pub path: &'static str,
    node: Option<usize>,
    started: Instant,
    encoded_us: u64,
    bytes: usize,
}

impl Metrics {
    pub fn configure(&self, spec: &ManagedClusterSpec) {
        let _ = self.origins.set(
            spec.nodes
                .iter()
                .map(|n| format!("{}/", n.origin.trim_end_matches('/')))
                .collect(),
        );
    }

    pub fn start(&self, op: &'static str, path: &'static str, target: &str) -> Timer<'_> {
        let node = self
            .origins
            .get()
            .and_then(|origins| origins.iter().position(|o| target.starts_with(o)));
        Timer {
            metrics: self,
            op,
            path,
            node,
            started: Instant::now(),
            encoded_us: 0,
            bytes: 0,
        }
    }

    pub fn render(&self, out: &mut String) {
        for row in &self.totals {
            let (op, path, node) = row.key();
            let node = node.map_or_else(|| "other".into(), |n| n.to_string());
            let labels = format!("op=\"{op}\",path=\"{path}\",node=\"{node}\"");
            let _ = writeln!(out, "simpledb_dispatch_total{{{labels}}} {}", row.count);
            let _ = writeln!(
                out,
                "simpledb_dispatch_seconds_total{{{labels}}} {}",
                row.micros as f64 / 1e6
            );
            let _ = writeln!(
                out,
                "simpledb_dispatch_encode_seconds_total{{{labels}}} {}",
                row.encode_micros as f64 / 1e6
            );
            let _ = writeln!(
                out,
                "simpledb_dispatch_request_bytes_total{{{labels}}} {}",
                row.bytes
            );
        }
    }
}

impl Timer<'_> {
    pub fn encoded(&mut self, bytes: usize) {
        self.encoded_us = self.started.elapsed().as_micros() as u64;
        self.bytes = bytes;
    }
}

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed().as_micros() as u64;
        if elapsed >= 10_000 {
            tracing::debug!(op = self.op, path = self.path, node = ?self.node, elapsed_us = elapsed,
                request_bytes = self.bytes, "slow distributed dispatch");
        }
        let mut t = self
            .metrics
            .totals
            .entry((self.op, self.path, self.node))
            .or_default();
        t.count += 1;
        t.micros += elapsed;
        t.encode_micros += self.encoded_us;
        t.bytes += self.bytes as u64;
    }
}
