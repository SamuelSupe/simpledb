use bytes::Bytes;
use crossbeam_skiplist::SkipMap;
use parking_lot::Mutex;
use simpledb_common::codec::{
    InternalKey, NS_TENANT, TENANT_NS_DATA, decode_mvcc_key, extract_tenant_id,
};
use simpledb_common::config::StorageConfig;
use simpledb_common::{Lsn, TenantId, fnv1a_64, splitmix64};
use std::collections::{HashMap, VecDeque};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
#[inline]
pub(crate) fn tenant_data_entry_bytes(
    user_key: &[u8],
    val: &EntryValue,
) -> Option<(TenantId, u64)> {
    if user_key.len() < 10 || user_key[0] != NS_TENANT || user_key[9] != TENANT_NS_DATA {
        return None;
    }
    let tid = extract_tenant_id(user_key)?;
    match val {
        EntryValue::Put(b) => Some((tid, (user_key.len() + b.len()) as u64)),
        EntryValue::Delete => None,
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryValue {
    Put(Bytes),
    Delete,
}
impl EntryValue {
    pub fn approx_len(&self) -> usize {
        match self {
            Self::Put(b) => b.len() + 1,
            Self::Delete => 1,
        }
    }
}
pub struct MemTable {
    map: SkipMap<InternalKey, EntryValue>,
    approx_bytes: AtomicUsize,
    key_filter: Box<[AtomicU64]>,
    tenant_bytes: Mutex<HashMap<TenantId, u64>>,
    max_wal_seq: AtomicU64,
    max_ts: AtomicU64,
    max_commit_ms: AtomicU64,
}
impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}
impl MemTable {
    pub fn new() -> Self {
        Self::with_filter(0)
    }
    pub(crate) fn for_storage(cfg: &StorageConfig) -> Self {
        Self::with_filter(
            (cfg.memtable_size_bytes / 1024)
                .clamp(1, 16_384)
                .next_power_of_two(),
        )
    }
    fn with_filter(words: usize) -> Self {
        Self {
            map: SkipMap::new(),
            key_filter: (0..words).map(|_| AtomicU64::new(0)).collect(),
            approx_bytes: AtomicUsize::new(0),
            tenant_bytes: Mutex::new(HashMap::new()),
            max_wal_seq: AtomicU64::new(0),
            max_ts: AtomicU64::new(0),
            max_commit_ms: AtomicU64::new(0),
        }
    }
    #[inline]
    fn filter_slot(&self, key: &[u8]) -> Option<(&AtomicU64, u64)> {
        if self.key_filter.is_empty() {
            return None;
        }
        let h = splitmix64(&mut fnv1a_64(key));
        Some((
            &self.key_filter[(h >> 12) as usize & (self.key_filter.len() - 1)],
            (1u64 << (h & 63)) | (1u64 << ((h >> 6) & 63)),
        ))
    }
    fn insert_entry(&self, key: InternalKey, val: EntryValue) {
        if let Some((word, mask)) = self.filter_slot(key.user_key()) {
            word.fetch_or(mask, Ordering::Release);
        }
        self.map.insert(key, val);
    }
    pub fn insert(&self, user_key: &[u8], ts: Lsn, val: EntryValue, wal_seq: u64) {
        if let Some((tid, tb)) = tenant_data_entry_bytes(user_key, &val) {
            *self.tenant_bytes.lock().entry(tid).or_insert(0) += tb;
        }
        self.insert_raw(user_key, ts, val, wal_seq);
    }
    pub(crate) fn insert_raw(&self, user_key: &[u8], ts: Lsn, val: EntryValue, wal_seq: u64) {
        let ikey = InternalKey::new(user_key, ts);
        let delta = ikey.as_bytes().len() + val.approx_len() + 32;
        self.insert_entry(ikey, val);
        self.approx_bytes.fetch_add(delta, Ordering::Relaxed);
        self.max_wal_seq.fetch_max(wal_seq, Ordering::Relaxed);
        self.max_ts.fetch_max(ts, Ordering::Relaxed);
    }
    pub(crate) fn add_tenant_bytes_batch(&self, deltas: impl IntoIterator<Item = (TenantId, u64)>) {
        let mut g = self.tenant_bytes.lock();
        for (tid, b) in deltas {
            if b > 0 {
                *g.entry(tid).or_insert(0) += b;
            }
        }
    }
    pub fn approx_size(&self) -> usize {
        self.approx_bytes.load(Ordering::Relaxed)
    }
    pub fn tenant_bytes(&self, tid: TenantId) -> u64 {
        self.tenant_bytes.lock().get(&tid).copied().unwrap_or(0)
    }
    pub(crate) fn add_tenant_bytes_into(&self, out: &mut HashMap<TenantId, u64>) {
        for (&tid, &b) in self.tenant_bytes.lock().iter() {
            let e = out.entry(tid).or_insert(0);
            *e = e.saturating_add(b);
        }
    }
    pub fn max_wal_seq(&self) -> u64 {
        self.max_wal_seq.load(Ordering::Relaxed)
    }
    pub fn max_ts(&self) -> Lsn {
        self.max_ts.load(Ordering::Relaxed)
    }
    pub fn max_commit_ms(&self) -> u64 {
        self.max_commit_ms.load(Ordering::Relaxed)
    }
    pub(crate) fn record_commit_ms(&self, commit_ms: u64) {
        self.max_commit_ms.fetch_max(commit_ms, Ordering::Relaxed);
    }
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
    pub fn get_visible(&self, user_key: &[u8], read_ts: Lsn) -> Option<(Lsn, EntryValue)> {
        if let Some((word, mask)) = self.filter_slot(user_key)
            && word.load(Ordering::Acquire) & mask != mask
        {
            return None;
        }
        let entry = self
            .map
            .lower_bound(Bound::Included(&InternalKey::new(user_key, read_ts)))?;
        let (ek, ts) = decode_mvcc_key(entry.key().as_bytes()).ok()?;
        (ek == user_key).then(|| (ts, entry.value().clone()))
    }
    pub fn count_visible_sorted(
        &self,
        sorted_keys: &[Bytes],
        read_ts: Lsn,
        skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> u64 {
        let refs: Vec<&[u8]> = sorted_keys.iter().map(Bytes::as_ref).collect();
        self.count_visible_sorted_slices(&refs, read_ts, skip)
    }
    pub fn count_visible_sorted_slices(
        &self,
        sorted_keys: &[&[u8]],
        read_ts: Lsn,
        mut skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> u64 {
        if sorted_keys.is_empty() {
            return 0;
        }
        // BUG-68: guard against unsorted slices so SkipMap::range never panics on lo > hi.
        let is_sorted = sorted_keys.windows(2).all(|w| w[0] <= w[1]);
        if !is_sorted
            || sorted_keys.len() <= 64
            || sorted_keys.len().saturating_mul(16) < self.map.len()
        {
            return sorted_keys.iter().filter(|&&k| matches!(self.get_visible(k, read_ts), Some((ts, EntryValue::Put(_))) if !skip(k, ts))).count() as u64;
        }
        let (lo, hi, mut cnt, mut ki) = (
            InternalKey::new(sorted_keys[0], u64::MAX),
            InternalKey::new(sorted_keys[sorted_keys.len() - 1], 0),
            0u64,
            0usize,
        );
        for entry in self.map.range((Bound::Included(lo), Bound::Included(hi))) {
            let Ok((uk, ts)) = decode_mvcc_key(&entry.key().0) else {
                continue;
            };
            while ki < sorted_keys.len() && sorted_keys[ki] < uk {
                ki += 1;
            }
            if ki >= sorted_keys.len() {
                break;
            }
            if sorted_keys[ki] == uk && ts <= read_ts {
                let is_put = matches!(entry.value(), EntryValue::Put(_));
                while ki < sorted_keys.len() && sorted_keys[ki] == uk {
                    if is_put && !skip(uk, ts) {
                        cnt += 1;
                    }
                    ki += 1;
                }
            }
        }
        cnt
    }
    // R2-11: unified O(K log N) MVCC visitor that jumps directly past superseded/future versions.
    pub(crate) fn visit_visible_filtered<E>(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        mut skip: impl FnMut(&[u8], Lsn) -> bool,
        mut on_entry: impl FnMut(&Bytes, usize, Lsn, &EntryValue) -> Result<bool, E>,
    ) -> Result<(), E> {
        if start >= end {
            return Ok(());
        }
        let mut cur = self
            .map
            .lower_bound(Bound::Included(&InternalKey::new(start, u64::MAX)));
        while let Some(entry) = cur {
            let raw = &entry.key().0;
            let Ok((uk, ts)) = decode_mvcc_key(raw) else {
                cur = entry.next();
                continue;
            };
            if uk >= end {
                break;
            }
            if ts > read_ts {
                let target = InternalKey::new(uk, read_ts);
                cur = match entry.next() {
                    Some(n) if n.key() < &target => self.map.lower_bound(Bound::Included(&target)),
                    other => other,
                };
                continue;
            }
            if !skip(uk, ts) && !on_entry(raw, uk.len(), ts, entry.value())? {
                break;
            }
            cur = match entry.next() {
                Some(n) if n.key().user_key() == uk => self
                    .map
                    .lower_bound(Bound::Excluded(&InternalKey::new(uk, 0))),
                other => other,
            };
        }
        Ok(())
    }
    pub fn visit_puts_filtered<E>(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        skip: impl FnMut(&[u8], Lsn) -> bool,
        mut on_put: impl FnMut(&Bytes, usize, &Bytes) -> Result<bool, E>,
    ) -> Result<(), E> {
        self.visit_visible_filtered(start, end, read_ts, skip, |raw, ulen, _, v| match v {
            EntryValue::Put(b) => on_put(raw, ulen, b),
            EntryValue::Delete => Ok(true),
        })
    }
    pub fn scan_puts_filtered(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
        skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> Vec<(Bytes, Bytes)> {
        if limit == Some(0) {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(limit.unwrap_or(0).min(1024));
        let _ = self.visit_puts_filtered::<()>(start, end, read_ts, skip, |raw, ulen, v| {
            out.push((raw.slice(..ulen), v.clone()));
            Ok(!limit.is_some_and(|l| out.len() >= l))
        });
        out
    }
    pub fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
    ) -> Vec<(Bytes, Lsn, EntryValue)> {
        self.scan_range_filtered(start, end, read_ts, None, false, |_, _| false)
    }
    pub fn scan_range_filtered(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
        limit: Option<usize>,
        puts_only: bool,
        skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> Vec<(Bytes, Lsn, EntryValue)> {
        if limit == Some(0) || start >= end {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(limit.unwrap_or(0).min(1024));
        let _ = self.visit_visible_filtered::<()>(start, end, read_ts, skip, |raw, ulen, ts, v| {
            if !(puts_only && matches!(v, EntryValue::Delete)) {
                out.push((raw.slice(..ulen), ts, v.clone()));
                if limit.is_some_and(|l| out.len() >= l) {
                    return Ok(false);
                }
            }
            Ok(true)
        });
        out
    }
    pub(crate) fn internal_entries(&self) -> impl Iterator<Item = (Bytes, EntryValue)> + '_ {
        self.map
            .iter()
            .map(|e| (e.key().0.clone(), e.value().clone()))
    }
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
        MemCursor {
            mem: self,
            lo: Bound::Unbounded,
            hi: None,
            buf: VecDeque::new(),
            exhausted,
        }
    }
    pub fn cursor_range_rev(
        self: Arc<Self>,
        start: &[u8],
        end: &[u8],
        read_ts: Lsn,
    ) -> MemRevCursor {
        MemRevCursor {
            mem: self,
            start: Bytes::copy_from_slice(start),
            hi_uk: Bytes::copy_from_slice(end),
            read_ts,
            buf: VecDeque::new(),
            exhausted: start >= end,
        }
    }
    pub fn approx_range_entries(&self, start: &[u8], end: &[u8]) -> u64 {
        if start >= end || self.is_empty() {
            return 0;
        }
        self.map
            .range((
                Bound::Included(InternalKey::new(start, u64::MAX)),
                Bound::Excluded(InternalKey::new(end, u64::MAX)),
            ))
            .take(4096)
            .count() as u64
    }
    pub fn retain_gt_copy(&self, flushed_ts: Lsn) -> Self {
        let (next, mut tenant_deltas, mut total_bytes, mut max_ts) = (
            Self::with_filter(self.key_filter.len()),
            HashMap::new(),
            0usize,
            0u64,
        );
        for entry in self.map.iter() {
            let ts = entry.key().ts();
            if ts > flushed_ts {
                let (ikey, val) = (entry.key().clone(), entry.value().clone());
                total_bytes += ikey.as_bytes().len() + val.approx_len() + 32;
                if let Ok((uk, _)) = decode_mvcc_key(ikey.as_bytes())
                    && let Some((tid, tb)) = tenant_data_entry_bytes(uk, &val)
                {
                    *tenant_deltas.entry(tid).or_insert(0) += tb;
                }
                max_ts = max_ts.max(ts);
                next.insert_entry(ikey, val);
            }
        }
        next.approx_bytes.store(total_bytes, Ordering::Relaxed);
        next.max_ts.store(max_ts, Ordering::Relaxed);
        if max_ts > 0 {
            next.max_wal_seq
                .store(self.max_wal_seq.load(Ordering::Relaxed), Ordering::Relaxed);
            next.max_commit_ms.store(
                self.max_commit_ms.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
        }
        if !tenant_deltas.is_empty() {
            next.add_tenant_bytes_batch(tenant_deltas);
        }
        next
    }
}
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
                if let Some(s) = skip_uk
                    && let Ok((uk, _)) = decode_mvcc_key(&ikey)
                    && uk == s
                {
                    continue;
                }
                return Some((ikey, val));
            }
            if self.exhausted {
                return None;
            }
            if let Some(s) = skip_uk {
                let after = InternalKey::new(s, 0);
                if match &self.lo {
                    Bound::Included(c) | Bound::Excluded(c) => c <= &after,
                    Bound::Unbounded => true,
                } {
                    self.lo = Bound::Excluded(after);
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
            let hi_b = self
                .hi
                .as_ref()
                .map_or(Bound::Unbounded, |h| Bound::Excluded(h.clone()));
            let mut last_k = None;
            for entry in self.mem.map.range((lo, hi_b)).take(256) {
                last_k = Some(entry.key().clone());
                self.buf
                    .push_back((entry.key().0.clone(), entry.value().clone()));
            }
            match last_k {
                Some(k) => {
                    if self.buf.len() < 256 {
                        self.exhausted = true;
                    }
                    self.lo = Bound::Excluded(k);
                }
                None => {
                    self.exhausted = true;
                    return None;
                }
            }
        }
    }
    #[inline]
    pub fn peek(&self) -> Option<(&[u8], &EntryValue)> {
        self.buf.front().map(|(k, v)| (k.as_ref(), v))
    }
    /// Zero-copy-of-old-versions cursor advance for `visit_puts`: skips `ts > read_ts` and older
    /// versions of the same user key before cloning `EntryValue` into `self.buf`.
    pub fn seek_next_visible(
        &mut self,
        read_ts: Lsn,
        skip_uk: Option<&[u8]>,
        step_first: bool,
    ) -> bool {
        if step_first {
            self.buf.pop_front();
        }
        loop {
            while let Some((ikey, _)) = self.buf.front() {
                if let Ok((uk, ts)) = decode_mvcc_key(ikey)
                    && ts <= read_ts
                    && !skip_uk.is_some_and(|s| uk == s)
                {
                    return true;
                }
                self.buf.pop_front();
            }
            if self.exhausted {
                return false;
            }
            if let Some(s) = skip_uk {
                let after = InternalKey::new(s, 0);
                if match &self.lo {
                    Bound::Included(c) | Bound::Excluded(c) => c <= &after,
                    Bound::Unbounded => true,
                } {
                    self.lo = Bound::Excluded(after);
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
                return false;
            }
            let hi_b = self
                .hi
                .as_ref()
                .map_or(Bound::Unbounded, |h| Bound::Excluded(h.clone()));
            let mut last_k = None;
            let mut visited = 0usize;
            for entry in self.mem.map.range((lo, hi_b)) {
                visited += 1;
                let k_raw = &entry.key().0;
                if let Ok((uk, ts)) = decode_mvcc_key(k_raw)
                    && ts <= read_ts
                    && !skip_uk.is_some_and(|s| uk == s)
                {
                    let same_as_prev = self
                        .buf
                        .back()
                        .and_then(|(pk, _)| decode_mvcc_key(pk).ok())
                        .is_some_and(|(puk, _)| puk == uk);
                    if !same_as_prev {
                        self.buf.push_back((k_raw.clone(), entry.value().clone()));
                    }
                }
                if self.buf.len() >= 256 || visited >= 1024 {
                    last_k = Some(entry.key().clone());
                    break;
                }
            }
            match last_k {
                Some(k) => {
                    self.lo = Bound::Excluded(k);
                }
                None => {
                    self.exhausted = true;
                }
            }
        }
    }
}
pub struct MemRevCursor {
    mem: Arc<MemTable>,
    start: Bytes,
    hi_uk: Bytes,
    read_ts: Lsn,
    buf: VecDeque<(Bytes, Lsn, EntryValue)>,
    exhausted: bool,
}
impl MemRevCursor {
    pub fn prev_visible(&mut self, below_uk: Option<&[u8]>) -> Option<(Bytes, Lsn, EntryValue)> {
        if let Some(b) = below_uk {
            while self.buf.front().is_some_and(|(uk, _, _)| uk.as_ref() >= b) {
                self.buf.pop_front();
            }
            if b < self.hi_uk.as_ref() {
                self.hi_uk = Bytes::copy_from_slice(b);
            }
        }
        if let Some(item) = self.buf.pop_front() {
            return Some(item);
        }
        if self.exhausted || self.hi_uk <= self.start {
            self.exhausted = true;
            return None;
        }
        let mut cur = self
            .mem
            .map
            .upper_bound(Bound::Excluded(&InternalKey::new(&self.hi_uk, u64::MAX)));
        let mut hit_cap = false;
        while let Some(entry) = cur {
            let raw = &entry.key().0;
            let Ok((uk, ts)) = decode_mvcc_key(raw) else {
                cur = entry.prev();
                continue;
            };
            if uk < self.start.as_ref() {
                break;
            }
            let uk_bytes = raw.slice(..uk.len());
            self.hi_uk = uk_bytes.clone();
            let prev = entry.prev();
            let (vis, next_cur) = match prev {
                Some(p) if p.key().user_key() == uk => (
                    self.mem.get_visible(uk, self.read_ts),
                    self.mem
                        .map
                        .upper_bound(Bound::Excluded(&InternalKey::new(uk, u64::MAX))),
                ),
                other => (
                    (ts <= self.read_ts).then(|| (ts, entry.value().clone())),
                    other,
                ),
            };
            if let Some((bts, bval)) = vis {
                self.buf.push_back((uk_bytes, bts, bval));
                if self.buf.len() >= 64 {
                    hit_cap = true;
                    break;
                }
            }
            cur = next_cur;
        }
        if !hit_cap {
            self.exhausted = true;
        }
        self.buf.pop_front()
    }
}
#[test]
fn replica_memtable_rebuild_keeps_tombstones_and_historical_versions_searchable() {
    let mem = MemTable::with_filter(128);
    for key in [b"pk".as_slice(), b"pk\0", b"pk\0\0"] {
        mem.insert(key, 3, EntryValue::Put(Bytes::from_static(b"old")), 1);
        mem.insert(key, 7, EntryValue::Put(Bytes::from_static(b"new")), 2);
        mem.insert(key, 9, EntryValue::Delete, 3);
    }
    let retained = mem.retain_gt_copy(3);
    for key in [b"pk".as_slice(), b"pk\0", b"pk\0\0"] {
        assert_eq!(
            mem.get_visible(key, 3),
            Some((3, EntryValue::Put(Bytes::from_static(b"old"))))
        );
        assert_eq!(retained.get_visible(key, 6), None);
        assert_eq!(
            retained.get_visible(key, 8),
            Some((7, EntryValue::Put(Bytes::from_static(b"new"))))
        );
        assert_eq!(retained.get_visible(key, 9), Some((9, EntryValue::Delete)));
    }
    assert_eq!(retained.get_visible(b"pk\0\x01", 9), None);
    assert_eq!(mem.retain_gt_copy(99).max_wal_seq(), 0);
}
