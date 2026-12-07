use std::collections::{HashMap, VecDeque}; use std::ops::Bound; use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering}; use bytes::Bytes; use crossbeam_skiplist::SkipMap; use parking_lot::Mutex;
use simpledb_common::codec::{InternalKey, NS_TENANT, TENANT_NS_DATA, decode_mvcc_key, extract_tenant_id};
use simpledb_common::{Lsn, TenantId};
#[inline] pub(crate) fn tenant_data_entry_bytes(user_key: &[u8], val: &EntryValue) -> Option<(TenantId, u64)> {
    if user_key.len() < 10 || user_key[0] != NS_TENANT || user_key[9] != TENANT_NS_DATA { return None; }
    let tid = extract_tenant_id(user_key)?;
    match val { EntryValue::Put(b) => Some((tid, (user_key.len() + b.len()) as u64)), EntryValue::Delete => None } }
#[derive(Debug, Clone, PartialEq, Eq)] pub enum EntryValue { Put(Bytes), Delete }
impl EntryValue { pub fn approx_len(&self) -> usize { match self { Self::Put(b) => b.len() + 1, Self::Delete => 1 } } }
pub struct MemTable { map: SkipMap<InternalKey, EntryValue>, approx_bytes: AtomicUsize,
    tenant_bytes: Mutex<HashMap<TenantId, u64>>, max_wal_seq: AtomicU64, max_ts: AtomicU64, }
impl Default for MemTable { fn default() -> Self { Self::new() } }
impl MemTable {
    pub fn new() -> Self { Self { map: SkipMap::new(), approx_bytes: AtomicUsize::new(0), tenant_bytes: Mutex::new(HashMap::new()), max_wal_seq: AtomicU64::new(0), max_ts: AtomicU64::new(0) } }
    pub fn insert(&self, user_key: &[u8], ts: Lsn, val: EntryValue, wal_seq: u64) {
        if let Some((tid, tb)) = tenant_data_entry_bytes(user_key, &val) { *self.tenant_bytes.lock().entry(tid).or_insert(0) += tb; }
        self.insert_raw(user_key, ts, val, wal_seq); }
    pub(crate) fn insert_raw(&self, user_key: &[u8], ts: Lsn, val: EntryValue, wal_seq: u64) { let ikey = InternalKey::new(user_key, ts);
        let delta = ikey.as_bytes().len() + val.approx_len() + 32; self.map.insert(ikey, val);
        self.approx_bytes.fetch_add(delta, Ordering::Relaxed); self.max_wal_seq.fetch_max(wal_seq, Ordering::Relaxed);
        self.max_ts.fetch_max(ts, Ordering::Relaxed); }
    pub(crate) fn add_tenant_bytes_batch(&self, deltas: impl IntoIterator<Item = (TenantId, u64)>) { let mut g = self.tenant_bytes.lock();
        for (tid, b) in deltas { if b > 0 { *g.entry(tid).or_insert(0) += b; } } }
    pub fn approx_size(&self) -> usize { self.approx_bytes.load(Ordering::Relaxed) }
    pub fn tenant_bytes(&self, tid: TenantId) -> u64 { self.tenant_bytes.lock().get(&tid).copied().unwrap_or(0) }
    pub fn max_wal_seq(&self) -> u64 { self.max_wal_seq.load(Ordering::Relaxed) }
    pub fn max_ts(&self) -> Lsn { self.max_ts.load(Ordering::Relaxed) } pub fn is_empty(&self) -> bool { self.map.is_empty() }
    pub fn get_visible(&self, user_key: &[u8], read_ts: Lsn) -> Option<(Lsn, EntryValue)> {
        let entry = self.map.range((Bound::Included(InternalKey::new(user_key, read_ts)), Bound::Unbounded)).next()?;
        let (ek, ts) = decode_mvcc_key(entry.key().as_bytes()).ok()?; (ek == user_key).then(|| (ts, entry.value().clone())) }
    pub fn count_visible_sorted(&self, sorted_keys: &[Bytes], read_ts: Lsn, skip: impl FnMut(&[u8], Lsn) -> bool) -> u64 {
        let refs: Vec<&[u8]> = sorted_keys.iter().map(Bytes::as_ref).collect(); self.count_visible_sorted_slices(&refs, read_ts, skip) }
    pub fn count_visible_sorted_slices(&self, sorted_keys: &[&[u8]], read_ts: Lsn, mut skip: impl FnMut(&[u8], Lsn) -> bool) -> u64 {
        if sorted_keys.is_empty() { return 0; }
        if sorted_keys.len() < 8 {
            return sorted_keys.iter().filter(|&&k| matches!(self.get_visible(k, read_ts), Some((ts, EntryValue::Put(_))) if !skip(k, ts))).count() as u64;
            } let (lo, hi) = (InternalKey::new(sorted_keys[0], u64::MAX), InternalKey::new(sorted_keys[sorted_keys.len() - 1], 0));
        let (mut cnt, mut ki) = (0u64, 0usize); for entry in self.map.range((Bound::Included(lo), Bound::Included(hi))) {
            let Ok((uk, ts)) = decode_mvcc_key(&entry.key().0) else { continue; };
            while ki < sorted_keys.len() && sorted_keys[ki] < uk { ki += 1; }
            if ki >= sorted_keys.len() { break; }
            if sorted_keys[ki] == uk && ts <= read_ts { if !skip(uk, ts) && matches!(entry.value(), EntryValue::Put(_)) { cnt += 1; }
            ki += 1; } } cnt }
    pub fn visit_puts_filtered<E>(&self, start: &[u8], end: &[u8], read_ts: Lsn, mut skip: impl FnMut(&[u8], Lsn) -> bool, mut on_put: impl FnMut(&Bytes, usize, &Bytes) -> Result<bool, E>) -> Result<(), E> {
        if start >= end { return Ok(()); }
        let (lo, hi, mut last_uk) = (InternalKey::new(start, u64::MAX), InternalKey::new(end, u64::MAX), Vec::with_capacity(32));
        for entry in self.map.range((Bound::Included(lo), Bound::Excluded(hi))) { let raw = &entry.key().0;
            if let Ok((uk, ts)) = decode_mvcc_key(raw) && uk >= start && uk < end && ts <= read_ts && last_uk.as_slice() != uk {
            last_uk.clear(); last_uk.extend_from_slice(uk);
            if !skip(uk, ts) && let EntryValue::Put(v) = entry.value() && !on_put(raw, uk.len(), v)? { break; } } } Ok(()) }
    pub fn scan_puts_filtered(&self, start: &[u8], end: &[u8], read_ts: Lsn, limit: Option<usize>, skip: impl FnMut(&[u8], Lsn) -> bool) -> Vec<(Bytes, Bytes)> {
        if limit == Some(0) { return Vec::new(); } let mut out = Vec::with_capacity(limit.unwrap_or(0).min(1024));
        let _ = self.visit_puts_filtered::<()>(start, end, read_ts, skip, |raw, ulen, v| { out.push((raw.slice(..ulen), v.clone()));
            Ok(!limit.is_some_and(|l| out.len() >= l)) }); out }
    pub fn scan_range(&self, start: &[u8], end: &[u8], read_ts: Lsn) -> Vec<(Bytes, Lsn, EntryValue)> {
        self.scan_range_filtered(start, end, read_ts, None, false, |_, _| false) }
    pub fn scan_range_filtered(&self, start: &[u8], end: &[u8], read_ts: Lsn, limit: Option<usize>, puts_only: bool, mut skip: impl FnMut(&[u8], Lsn) -> bool) -> Vec<(Bytes, Lsn, EntryValue)> {
        if limit == Some(0) || start >= end { return Vec::new(); }
        let (lo, hi) = (InternalKey::new(start, u64::MAX), InternalKey::new(end, u64::MAX));
        let (mut out, mut last_uk): (Vec<(Bytes, Lsn, EntryValue)>, Option<Bytes>) = (Vec::with_capacity(limit.unwrap_or(0).min(1024)), None);
        for entry in self.map.range((Bound::Included(lo), Bound::Excluded(hi))) { let raw = &entry.key().0;
            if let Ok((uk, ts)) = decode_mvcc_key(raw) && uk >= start && uk < end && ts <= read_ts && last_uk.as_deref() != Some(uk) {
            let sliced = raw.slice(..uk.len()); last_uk = Some(sliced.clone());
            if !skip(uk, ts) && !(puts_only && matches!(entry.value(), EntryValue::Delete)) { out.push((sliced, ts, entry.value().clone()));
            if limit.is_some_and(|l| out.len() >= l) { break; } } } } out }
    pub fn iter_all_internal(&self) -> Vec<(Bytes, EntryValue)> { self.map.iter().map(|e| (e.key().0.clone(), e.value().clone())).collect() }
    pub fn cursor_range(self: Arc<Self>, start: &[u8], end: &[u8]) -> MemCursor {
        MemCursor { mem: self, lo: Bound::Included(InternalKey::new(start, u64::MAX)), hi: Some(InternalKey::new(end, u64::MAX)), buf: VecDeque::new(), exhausted: start >= end }
        }
    pub fn cursor_all(self: Arc<Self>) -> MemCursor { let exhausted = self.is_empty(); MemCursor { mem: self, lo: Bound::Unbounded, hi: None, buf: VecDeque::new(), exhausted } }
    pub fn cursor_range_rev(self: Arc<Self>, start: &[u8], end: &[u8], read_ts: Lsn) -> MemRevCursor {
        MemRevCursor { mem: self, start: Bytes::copy_from_slice(start), hi_uk: Bytes::copy_from_slice(end), read_ts, exhausted: start >= end }
        } pub fn approx_range_entries(&self, start: &[u8], end: &[u8]) -> u64 { if start >= end || self.is_empty() { return 0; }
        self.map.range((Bound::Included(InternalKey::new(start, u64::MAX)), Bound::Excluded(InternalKey::new(end, u64::MAX)))).take(4096).count() as u64
        } pub fn retain_gt_copy(&self, flushed_ts: Lsn) -> Self {
        let (next, mut tenant_deltas, mut total_bytes, mut max_ts) = (Self::new(), HashMap::new(), 0usize, 0u64);
        for entry in self.map.iter() { let ts = entry.key().ts(); if ts > flushed_ts {
            let (ikey, val) = (entry.key().clone(), entry.value().clone()); total_bytes += ikey.as_bytes().len() + val.approx_len() + 32;
            if let Ok((uk, _)) = decode_mvcc_key(ikey.as_bytes()) && let Some((tid, tb)) = tenant_data_entry_bytes(uk, &val) { *tenant_deltas.entry(tid).or_insert(0) += tb; }
            max_ts = max_ts.max(ts); next.map.insert(ikey, val); } } next.approx_bytes.store(total_bytes, Ordering::Relaxed);
        next.max_ts.store(max_ts, Ordering::Relaxed); next.max_wal_seq.store(self.max_wal_seq.load(Ordering::Relaxed), Ordering::Relaxed);
        if !tenant_deltas.is_empty() { next.add_tenant_bytes_batch(tenant_deltas); } next } pub fn prune_le(&self, flushed_ts: Lsn) {
        let (mut removed_bytes, mut removed_tenant) = (0usize, HashMap::<TenantId, u64>::new()); for entry in self.map.iter() {
            if entry.key().ts() <= flushed_ts { removed_bytes += entry.key().as_bytes().len() + entry.value().approx_len() + 32;
            if let Ok((uk, _)) = decode_mvcc_key(entry.key().as_bytes()) && let Some((tid, tb)) = tenant_data_entry_bytes(uk, entry.value()) { *removed_tenant.entry(tid).or_insert(0) += tb; }
            entry.remove(); } }
        if removed_bytes > 0 { let _ = self.approx_bytes.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| Some(cur.saturating_sub(removed_bytes))); }
        if !removed_tenant.is_empty() { let mut tb = self.tenant_bytes.lock();
            for (tid, delta) in removed_tenant { if let Some(cur) = tb.get_mut(&tid) { *cur = cur.saturating_sub(delta); } } } } }
pub struct MemCursor { mem: Arc<MemTable>, lo: Bound<InternalKey>, hi: Option<InternalKey>, buf: VecDeque<(Bytes, EntryValue)>, exhausted: bool }
impl MemCursor { pub fn next_internal(&mut self, skip_uk: Option<&[u8]>) -> Option<(Bytes, EntryValue)> { loop {
            if let Some((ikey, val)) = self.buf.pop_front() {
            if let Some(s) = skip_uk && let Ok((uk, _)) = decode_mvcc_key(&ikey) && uk == s { continue; } return Some((ikey, val)); }
            if self.exhausted { return None; }
            if let Some(s) = skip_uk { let after_skip = InternalKey::new(s, 0);
            if match &self.lo { Bound::Included(cur) | Bound::Excluded(cur) => cur <= &after_skip, Bound::Unbounded => true } { self.lo = Bound::Excluded(after_skip); }
            }
            let lo = match &self.lo { Bound::Included(k) => Bound::Included(k.clone()), Bound::Excluded(k) => Bound::Excluded(k.clone()), Bound::Unbounded => Bound::Unbounded };
            if let Some(ref hi) = self.hi && let Bound::Included(ref k) | Bound::Excluded(ref k) = lo && k >= hi { self.exhausted = true; return None; }
            let hi_bound = self.hi.as_ref().map_or(Bound::Unbounded, |h| Bound::Excluded(h.clone())); let mut last_k = None;
            for entry in self.mem.map.range((lo, hi_bound)).take(64) { last_k = Some(entry.key().clone());
            self.buf.push_back((entry.key().0.clone(), entry.value().clone())); } match last_k {
            Some(k) => { if self.buf.len() < 64 { self.exhausted = true; } self.lo = Bound::Excluded(k); }
            None => { self.exhausted = true; return None; } } } } }
pub struct MemRevCursor { mem: Arc<MemTable>, start: Bytes, hi_uk: Bytes, read_ts: Lsn, exhausted: bool }
impl MemRevCursor { pub fn prev_visible(&mut self, below_uk: Option<&[u8]>) -> Option<(Bytes, Lsn, EntryValue)> {
        if self.exhausted { return None; }
        if let Some(b) = below_uk && b < self.hi_uk.as_ref() { self.hi_uk = Bytes::copy_from_slice(b); } loop {
            if self.hi_uk <= self.start { self.exhausted = true; return None; }
            let Some(back) = self.mem.map.range((Bound::Included(InternalKey::new(&self.start, u64::MAX)), Bound::Excluded(InternalKey::new(&self.hi_uk, u64::MAX)))).next_back() else {
            self.exhausted = true; return None; };
            let Ok((uk, _)) = decode_mvcc_key(&back.key().0) else { self.exhausted = true; return None; };
            let uk_bytes = back.key().0.slice(..uk.len()); self.hi_uk = uk_bytes.clone();
            if let Some((ts, val)) = self.mem.get_visible(&uk_bytes, self.read_ts) { return Some((uk_bytes, ts, val)); } } } }
