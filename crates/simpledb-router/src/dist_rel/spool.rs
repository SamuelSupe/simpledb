//! Hybrid in-memory / spill-to-disk relational runs (`HybridRun`).
//!
//! Keeps runs strictly in RAM with zero `bincode` serialization and zero `tempfile()` syscalls
//! up to an adaptive per-run memory limit derived from `QueryQos`. Only spills to unlinked
//! 256 KiB paged tempfiles when a run exceeds its memory budget, and supports zero-copy
//! `Arc<Vec<Row>>` sharing for multi-consumer CTEs.
use crate::{cor_err, sto_err};
use simpledb_common::{DbError, DbResult, Row};
use simpledb_sql::{QueryQos, qos::approx_row_bytes};
use std::{
    fs::File,
    io::{Read, Seek, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

const SPILL_PAGE: usize = 256 * 1024;
const MAX_DISK: u64 = 1 << 30;
const MIN_MEM_RUN: u64 = 1 << 20;
const MAX_MEM_RUN: u64 = 12 << 20;

#[derive(Clone)]
pub(super) struct Budget {
    pub(super) qos: QueryQos,
    disk: Arc<AtomicU64>,
}
impl Budget {
    pub(super) fn new(qos: &QueryQos) -> Self {
        Self {
            qos: qos.clone(),
            disk: Arc::default(),
        }
    }
    pub(super) fn reserve(&self, n: u64) -> DbResult<Reservation> {
        self.qos.try_alloc(n)?;
        Ok(Reservation(self.qos.clone(), n))
    }
    fn run_mem_limit(&self) -> u64 {
        (self.qos.max_query_memory_bytes() / 4).clamp(MIN_MEM_RUN, MAX_MEM_RUN)
    }
}
pub(super) struct Reservation(QueryQos, u64);
impl Reservation {
    pub(super) fn grow(&mut self, bytes: u64) -> DbResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        self.0.try_alloc(bytes)?;
        self.1 += bytes;
        Ok(())
    }
    fn try_grow(&mut self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        if self.0.try_alloc(bytes).is_ok() {
            self.1 += bytes;
            true
        } else {
            false
        }
    }
    fn shrink_to(&mut self, target: u64) {
        if self.1 > target {
            let diff = self.1 - target;
            self.0.release_mem(diff);
            self.1 = target;
        }
    }
    fn detach(mut self) -> u64 {
        let held = self.1;
        self.1 = 0;
        held
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if self.1 > 0 {
            self.0.release_mem(self.1);
        }
    }
}

enum Storage {
    /// Zero-serialization in-memory row buffer (fast path for small/medium intermediates).
    Mem(Vec<Row>),
    /// Zero-copy shared CTE row buffer (read-only).
    Shared(Arc<Vec<Row>>),
    /// Spilled to unlinked tempfile in 256 KiB bincode pages.
    Spill {
        file: Option<File>,
        disk: u64,
        buf: Vec<u8>,
    },
}

pub(super) struct Run {
    budget: Budget,
    storage: Storage,
    mem: Reservation,
    mem_limit: u64,
    pub(super) count: usize,
    pub(super) bytes: u64,
}
impl Run {
    pub(super) fn new(budget: &Budget) -> DbResult<Self> {
        Ok(Self {
            budget: budget.clone(),
            storage: Storage::Mem(Vec::new()),
            mem: budget.reserve(0)?,
            mem_limit: budget.run_mem_limit(),
            count: 0,
            bytes: 0,
        })
    }
    pub(super) fn from_shared(budget: &Budget, rows: Arc<Vec<Row>>, bytes: u64) -> DbResult<Self> {
        let count = rows.len();
        Ok(Self {
            budget: budget.clone(),
            storage: Storage::Shared(rows),
            mem: budget.reserve(0)?,
            mem_limit: 0,
            count,
            bytes,
        })
    }
    pub(super) fn buckets(budget: &Budget, n: usize) -> DbResult<Vec<Self>> {
        // Divide the per-run in-memory allowance across fan-out buckets so N concurrent buckets
        // never exceed the query budget simultaneously.
        let per_bucket = if n <= 1 {
            budget.run_mem_limit()
        } else {
            (budget.run_mem_limit() / (n as u64)).max(SPILL_PAGE as u64)
        };
        (0..n)
            .map(|_| {
                Ok(Self {
                    budget: budget.clone(),
                    storage: Storage::Mem(Vec::new()),
                    mem: budget.reserve(0)?,
                    mem_limit: per_bucket,
                    count: 0,
                    bytes: 0,
                })
            })
            .collect()
    }
    #[inline]
    pub(super) fn push(&mut self, row: &Row) -> DbResult<()> {
        let row_bytes = approx_row_bytes(row);
        self.count += 1;
        self.bytes += row_bytes;
        if self.count & 1023 == 0 {
            self.budget.qos.check_deadline()?;
        }
        match &mut self.storage {
            Storage::Mem(rows) => {
                if self.bytes <= self.mem_limit && self.mem.try_grow(row_bytes) {
                    rows.push(row.clone());
                    self.budget.qos.profile().router_run_mem_rows.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                self.spill_mem_to_disk()?;
                self.push_spill(row, row_bytes)
            }
            Storage::Spill { .. } => self.push_spill(row, row_bytes),
            Storage::Shared(_) => Err(cor_err("cannot push into shared read-only relational run")),
        }
    }
    #[inline]
    pub(super) fn push_owned(&mut self, row: Row) -> DbResult<()> {
        let row_bytes = approx_row_bytes(&row);
        self.count += 1;
        self.bytes += row_bytes;
        if self.count & 1023 == 0 {
            self.budget.qos.check_deadline()?;
        }
        match &mut self.storage {
            Storage::Mem(rows) => {
                if self.bytes <= self.mem_limit && self.mem.try_grow(row_bytes) {
                    rows.push(row);
                    self.budget.qos.profile().router_run_mem_rows.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                self.spill_mem_to_disk()?;
                self.push_spill(&row, row_bytes)
            }
            Storage::Spill { .. } => self.push_spill(&row, row_bytes),
            Storage::Shared(_) => Err(cor_err("cannot push into shared read-only relational run")),
        }
    }
    fn spill_mem_to_disk(&mut self) -> DbResult<()> {
        let rows = match std::mem::replace(
            &mut self.storage,
            Storage::Spill {
                file: None,
                disk: 0,
                buf: Vec::new(),
            },
        ) {
            Storage::Mem(r) => r,
            other => {
                self.storage = other;
                return Ok(());
            }
        };
        // Release the in-memory row reservation before allocating the 256 KiB spill buffer.
        self.mem.shrink_to(0);
        for r in &rows {
            let rb = approx_row_bytes(r);
            self.push_spill(r, rb)?;
        }
        Ok(())
    }
    fn push_spill(&mut self, row: &Row, bytes: u64) -> DbResult<()> {
        let Storage::Spill { buf, .. } = &mut self.storage else {
            return Err(cor_err("expected spilled run storage"));
        };
        if buf.is_empty() && buf.capacity() == 0 {
            self.mem.grow(SPILL_PAGE as u64)?;
            buf.reserve_exact(SPILL_PAGE);
        }
        if buf.len() + bytes as usize > buf.capacity() {
            if !buf.is_empty() {
                self.flush_spill()?;
            }
            let Storage::Spill { buf, .. } = &mut self.storage else {
                unreachable!()
            };
            if bytes > buf.capacity() as u64 {
                self.mem.grow(bytes - buf.capacity() as u64)?;
                buf.reserve_exact(bytes as usize);
            }
        }
        let Storage::Spill { buf, .. } = &mut self.storage else {
            unreachable!()
        };
        bincode::serialize_into(buf, row).map_err(cor_err)?;
        Ok(())
    }
    fn flush_spill(&mut self) -> DbResult<()> {
        let Storage::Spill { file, disk, buf } = &mut self.storage else {
            return Ok(());
        };
        if buf.is_empty() {
            return Ok(());
        }
        let len = buf.len() as u64;
        let used = self.budget.disk.fetch_add(len + 8, Ordering::Relaxed) + len + 8;
        *disk += len + 8;
        if used > MAX_DISK {
            return Err(DbError::QueryLimitExceeded("relational temporary file limit exceeded".into()));
        }
        if file.is_none() {
            *file = Some(tempfile::tempfile().map_err(sto_err)?);
            self.budget.qos.profile().router_run_spill_files.fetch_add(1, Ordering::Relaxed);
        }
        self.budget.qos.profile().router_run_spill_bytes.fetch_add(len + 8, Ordering::Relaxed);
        let f = file.as_mut().unwrap();
        f.write_all(&len.to_le_bytes()).map_err(sto_err)?;
        f.write_all(buf).map_err(sto_err)?;
        buf.clear();
        Ok(())
    }
    pub(super) fn is_in_memory(&self) -> bool {
        matches!(self.storage, Storage::Mem(_) | Storage::Shared(_))
    }
    pub(super) fn mem_rows(&self) -> Option<&[Row]> {
        match &self.storage {
            Storage::Mem(rows) => Some(rows.as_slice()),
            Storage::Shared(rows) => Some(rows.as_slice()),
            Storage::Spill { .. } => None,
        }
    }
    pub(super) fn visit(mut self, mut f: impl FnMut(Row) -> DbResult<()>) -> DbResult<()> {
        match std::mem::replace(&mut self.storage, Storage::Mem(Vec::new())) {
            Storage::Mem(rows) => {
                for (i, row) in rows.into_iter().enumerate() {
                    if i & 1023 == 0 {
                        self.budget.qos.check_deadline()?;
                    }
                    f(row)?;
                }
                Ok(())
            }
            Storage::Shared(rows) => {
                match Arc::try_unwrap(rows) {
                    Ok(owned) => {
                        for (i, row) in owned.into_iter().enumerate() {
                            if i & 1023 == 0 {
                                self.budget.qos.check_deadline()?;
                            }
                            f(row)?;
                        }
                    }
                    Err(shared) => {
                        for (i, row) in shared.iter().enumerate() {
                            if i & 1023 == 0 {
                                self.budget.qos.check_deadline()?;
                            }
                            f(row.clone())?;
                        }
                    }
                }
                Ok(())
            }
            Storage::Spill { file, disk, buf } => {
                self.storage = Storage::Spill { file, disk, buf };
                if matches!(&self.storage, Storage::Spill { file: Some(_), .. }) {
                    self.flush_spill()?;
                    if let Storage::Spill { file: Some(f), .. } = &mut self.storage {
                        f.rewind().map_err(sto_err)?;
                    }
                }
                let Storage::Spill { file, disk, buf } = &mut self.storage else {
                    unreachable!()
                };
                let mut remaining = *disk;
                loop {
                    if let Some(f) = file.as_mut() {
                        if remaining == 0 {
                            break;
                        }
                        let mut len = [0u8; 8];
                        f.read_exact(&mut len).map_err(sto_err)?;
                        let len = u64::from_le_bytes(len);
                        if len > buf.capacity() as u64 || len + 8 > remaining {
                            return Err(cor_err("invalid relational run page"));
                        }
                        buf.resize(len as usize, 0);
                        f.read_exact(buf).map_err(sto_err)?;
                        remaining -= len + 8;
                    }
                    self.budget.qos.check_deadline()?;
                    let mut input = &buf[..];
                    while !input.is_empty() {
                        f(bincode::deserialize_from(&mut input).map_err(cor_err)?)?;
                    }
                    if file.is_none() {
                        break;
                    }
                }
                Ok(())
            }
        }
    }
    /// Materialize the run into an owned `Vec<Row>`, transferring the existing `QueryQos`
    /// memory reservation when already in RAM (zero double-charging and zero deserialization).
    pub(super) fn into_vec_charged(mut self) -> DbResult<Vec<Row>> {
        let storage = std::mem::replace(&mut self.storage, Storage::Mem(Vec::new()));
        match storage {
            Storage::Mem(rows) => {
                // Transfer reservation to caller's materialized RelTable without double-charging.
                let held = std::mem::replace(&mut self.mem, Reservation(self.budget.qos.clone(), 0)).detach();
                if self.bytes > held {
                    self.budget.qos.try_alloc(self.bytes - held)?;
                }
                Ok(rows)
            }
            Storage::Shared(arc_rows) => match Arc::try_unwrap(arc_rows) {
                Ok(rows) => Ok(rows),
                Err(shared) => {
                    self.budget.qos.try_alloc(self.bytes)?;
                    Ok((*shared).clone())
                }
            },
            Storage::Spill { file, disk, buf } => {
                self.storage = Storage::Spill { file, disk, buf };
                let bytes = self.bytes;
                let count = self.count;
                let qos = self.budget.qos.clone();
                let mut rows = Vec::with_capacity(count);
                self.visit(|r| {
                    rows.push(r);
                    Ok(())
                })?;
                qos.try_alloc(bytes)?;
                Ok(rows)
            }
        }
    }
}
impl Drop for Run {
    fn drop(&mut self) {
        if let Storage::Spill { disk, .. } = self.storage {
            self.budget.disk.fetch_sub(disk, Ordering::Relaxed);
        }
    }
}
