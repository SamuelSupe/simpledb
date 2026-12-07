use std::collections::{HashMap, VecDeque};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use crossbeam_skiplist::SkipMap;
use parking_lot::Mutex;
use simpledb_common::codec::{InternalKey, NS_TENANT, TENANT_NS_DATA, decode_mvcc_key, extract_tenant_id};
use simpledb_common::{Lsn, TenantId};

#[inline]
pub(crate) fn tenant_data_entry_bytes(user_key: &[u8], val: &EntryValue) -> Option<(TenantId, u64)> {
    if user_key.len() < 10 || user_key[0] != NS_TENANT || user_key[9] != TENANT_NS_DATA { return None; }
    let tid = extract_tenant_id(user_key)?;
    match val { EntryValue::Put(b) => Some((tid, (user_key.len() + b.len()) as u64)), EntryValue::Delete => None }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryValue { Put(Bytes), Delete }
impl EntryValue { pub fn approx_len(&self) -> usize { match self { Self::Put(b) => b.len() + 1, Self::Delete => 1 } } }

pub struct MemTable {
    map: SkipMap<InternalKey, EntryValue>,
    approx_bytes: AtomicUsize,
    tenant_bytes: Mutex<HashMap<TenantId, u64>>,
    max_wal_seq: AtomicU64,
    max_ts: AtomicU64,
}

impl MemTable {
    pub fn new() -> Self {
        Self { map: SkipMap::new(), approx_bytes: AtomicUsize::new(0), tenant_bytes: Mutex::new(HashMap::new()), max_wal_seq: AtomicU64::new(0), max_ts: AtomicU64::new(0) }
    }

    pub fn insert(&self, user_key: &[u8], ts: Lsn, val: EntryValue, wal_seq: u64) {
        if let Some((tid, tb)) = tenant_data_entry_bytes(user_key, &val) { *self.tenant_bytes.lock().entry(tid).or_insert(0) += tb; }
        self.insert_raw(user_key, ts, val, wal_seq);
    }

    pub(crate) fn insert_raw(&self, user_key: &[u8], ts: Lsn, val: EntryValue, wal_seq: u64) {
        let ikey = InternalKey::new(user_key, ts);
        let delta = ikey.as_bytes().len() + val.approx_len() + 32;
        self.map.insert(ikey, val);
        self.approx_bytes.fetch_add(delta, Ordering::Relaxed);
        self.max_wal_seq.fetch_max(wal_seq, Ordering::Relaxed);
        self.max_ts.fetch_max(ts, Ordering::Relaxed);
    }

    pub(crate) fn add_tenant_bytes_batch(&self, deltas: impl IntoIterator<Item = (TenantId, u64)>) {
        let mut g = self.tenant_bytes.lock();
        for (tid, b) in deltas { if b > 0 { *g.entry(tid).or_insert(0) += b; } }
    }

    pub fn approx_size(&self) -> usize { self.approx_bytes.load(Ordering::Relaxed) }
    pub fn tenant_bytes(&self, tid: TenantId) -> u64 { self.tenant_bytes.lock().get(&tid).copied().unwrap_or(0) }
    pub fn max_wal_seq(&self) -> u64 { self.max_wal_seq.load(Ordering::Relaxed) }
    pub fn max_ts(&self) -> Lsn { self.max_ts.load(Ordering::Relaxed) }
    pub fn is_empty(&self) -> bool { self.map.is_empty() }

    pub fn get_visible(&self, user_key: &[u8], read_ts: Lsn) -> Option<(Lsn, EntryValue)> {
        let entry = self.map.range((Bound::Included(InternalKey::new(user_key, read_ts)), Bound::Unbounded)).next()?;
        let (ek, ts) = decode_mvcc_key(entry.key().as_bytes()).ok()?;
        (ek == user_key).then(|| (ts, entry.value().clone()))
    }

    pub fn scan_range(&self, start: &[u8], end: &[u8], read_ts: Lsn) -> Vec<(Bytes, Lsn, EntryValue)> {
        self.scan_range_filtered(start, end, read_ts, None, false, |_, _| false)
    }

    /// Deduplicating MVCC range scan with optional early `limit` stop & predicate filtering (100x LIMIT pushdown!).
    pub fn scan_range_filtered(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
        puts_only: bool,
        mut skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> Vec<(Bytes, Lsn, EntryValue)> {
        if limit == Some(0) || start >= end { return Vec::new(); }
        let (lo, hi) = (InternalKey::new(start, u64::MAX), InternalKey::new(end, u64::MAX));
        let (mut out, mut last_uk): (Vec<(Bytes, Lsn, EntryValue)>, Option<Bytes>) = (Vec::with_capacity(limit.unwrap_or(0).min(1024)), None);
        for entry in self.map.range((Bound::Included(lo), Bound::Excluded(hi))) {
            let raw = &entry.key().0;
            if let Ok((uk, ts)) = decode_mvcc_key(raw) && uk >= start && uk < end && ts <= read_ts {
                if last_uk.as_deref() == Some(uk) { continue; }
                let sliced = raw.slice(..uk.len());
                last_uk = Some(sliced.clone());
                if skip(uk, ts) { continue; }
                if puts_only && matches!(entry.value(), EntryValue::Delete) { continue; }
                out.push((sliced, ts, entry.value().clone()));
                if limit.is_some_and(|l| out.len() >= l) { break; }
            }
        }
        out
    }

    pub fn iter_all_internal(&self) -> Vec<(Bytes, EntryValue)> { self.map.iter().map(|e| (e.key().0.clone(), e.value().clone())).collect() }

    pub fn cursor_range(self: Arc<Self>, start: &[u8], end: &[u8]) -> MemCursor {
        MemCursor {
            mem: self,
            lo: Bound::Included(InternalKey::new(start, u64::MAX)),
            hi: Some(InternalKey::new(end, u64::MAX)),
            buf: VecDeque::new(),
            exhausted: start >= end,
        }
    }

    pub fn cursor_all(self: Arc<Self>) -> MemCursor {
        let exhausted = self.is_empty();
        MemCursor { mem: self, lo: Bound::Unbounded, hi: None, buf: VecDeque::new(), exhausted }
    }
}

const MEM_CURSOR_CHUNK: usize = 64;

/// Send + 'static chunked SkipMap cursor for O(LIMIT) K-Way streaming merge across `.await` points.
pub struct MemCursor {
    mem: Arc<MemTable>,
    lo: Bound<InternalKey>,
    hi: Option<InternalKey>,
    buf: VecDeque<(Bytes, EntryValue)>,
    exhausted: bool,
}

impl MemCursor {
    pub fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> Option<(Bytes, EntryValue)> {
        loop {
            if let Some((ikey, val)) = self.buf.pop_front() {
                if let Some(s) = skip_uk && let Ok((uk, _)) = decode_mvcc_key(&ikey) && uk == s {
                    continue;
                }
                return Some((ikey, val));
            }
            if self.exhausted { return None; }
            if let Some(s) = skip_uk {
                // Jump directly past all remaining MVCC versions of `s` (ts=0 is the last internal key for user key `s`)!
                let after_skip = InternalKey::new(s, 0);
                let skip_ahead = match &self.lo {
                    Bound::Included(cur) | Bound::Excluded(cur) => cur <= &after_skip,
                    Bound::Unbounded => true,
                };
                if skip_ahead {
                    self.lo = Bound::Excluded(after_skip);
                }
            }
            let lo = match &self.lo {
                Bound::Included(k) => Bound::Included(k.clone()),
                Bound::Excluded(k) => Bound::Excluded(k.clone()),
                Bound::Unbounded => Bound::Unbounded,
            };
            if let Some(ref hi) = self.hi
                && let Bound::Included(ref k) | Bound::Excluded(ref k) = lo
                && k >= hi
            {
                self.exhausted = true;
                return None;
            }
            let hi_bound = match &self.hi {
                Some(h) => Bound::Excluded(h.clone()),
                None => Bound::Unbounded,
            };
            let mut last_k = None;
            for entry in self.mem.map.range((lo, hi_bound)).take(MEM_CURSOR_CHUNK) {
                last_k = Some(entry.key().clone());
                self.buf.push_back((entry.key().0.clone(), entry.value().clone()));
            }
            match last_k {
                Some(k) => {
                    if self.buf.len() < MEM_CURSOR_CHUNK { self.exhausted = true; }
                    self.lo = Bound::Excluded(k);
                }
                None => {
                    self.exhausted = true;
                    return None;
                }
            }
        }
    }
}

impl MemTable {

    pub fn retain_gt_copy(&self, flushed_ts: Lsn) -> Self {
        let next = Self::new();
        let mut tenant_deltas: HashMap<TenantId, u64> = HashMap::new();
        let mut total_bytes = 0usize;
        let mut max_ts = 0u64;
        for entry in self.map.iter() {
            let ts = entry.key().ts();
            if ts > flushed_ts {
                let (ikey, val) = (entry.key().clone(), entry.value().clone());
                total_bytes += ikey.as_bytes().len() + val.approx_len() + 32;
                if let Ok((uk, _)) = decode_mvcc_key(ikey.as_bytes()) && let Some((tid, tb)) = tenant_data_entry_bytes(uk, &val) {
                    *tenant_deltas.entry(tid).or_insert(0) += tb;
                }
                max_ts = max_ts.max(ts);
                next.map.insert(ikey, val);
            }
        }
        next.approx_bytes.store(total_bytes, Ordering::Relaxed);
        next.max_ts.store(max_ts, Ordering::Relaxed);
        next.max_wal_seq.store(self.max_wal_seq.load(Ordering::Relaxed), Ordering::Relaxed);
        if !tenant_deltas.is_empty() { next.add_tenant_bytes_batch(tenant_deltas); }
        next
    }

    pub fn prune_le(&self, flushed_ts: Lsn) {
        let (mut removed_bytes, mut removed_tenant) = (0usize, HashMap::<TenantId, u64>::new());
        for entry in self.map.iter() {
            if entry.key().ts() <= flushed_ts {
                removed_bytes += entry.key().as_bytes().len() + entry.value().approx_len() + 32;
                if let Ok((uk, _)) = decode_mvcc_key(entry.key().as_bytes()) && let Some((tid, tb)) = tenant_data_entry_bytes(uk, entry.value()) {
                    *removed_tenant.entry(tid).or_insert(0) += tb;
                }
                entry.remove();
            }
        }
        if removed_bytes > 0 { let _ = self.approx_bytes.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| Some(cur.saturating_sub(removed_bytes))); }
        if !removed_tenant.is_empty() {
            let mut tb = self.tenant_bytes.lock();
            for (tid, delta) in removed_tenant { if let Some(cur) = tb.get_mut(&tid) { *cur = cur.saturating_sub(delta); } }
        }
    }
}
impl Default for MemTable { fn default() -> Self { Self::new() } }
