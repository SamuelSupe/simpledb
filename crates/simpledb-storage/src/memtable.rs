use crate::prelude::*;
use crossbeam_skiplist::SkipMap;
use parking_lot::Mutex;
use simpledb_common::codec::{InternalKey as Ik, NS_TENANT, TENANT_NS_DATA, decode_mvcc_key, extract_tenant_id, with_internal_key};
use simpledb_common::{TenantId as Tid, config::StorageConfig, fnv1a_64, splitmix64};
use std::collections::{HashMap, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize};
def_fns! {
    pub(crate) fn tenant_data_entry_bytes(uk: &[u8], val: &EntryValue) -> Option<(Tid, u64)> {
        ret_if!(uk.len() < 10 || uk[0] != NS_TENANT || uk[9] != TENANT_NS_DATA, None); let EntryValue::Put(b) = val else { return None };
        Some((extract_tenant_id(uk)?, (uk.len() + b.len()) as u64))
    }
}
def_enum! { #[derive(Debug, Clone, PartialEq, Eq)] pub enum EntryValue { Put(B), Delete } }
use EntryValue as Ev;
impl EntryValue { def_fns! { pub fn approx_len(&self) -> usize { pick!(let Self::Put(b) = self => b.len() + 1; 1) } } }
def_struct! {
    // 0: max_wal_seq, 1: max_ts, 2: max_commit_ms
    pub struct MemTable(SkipMap<Ik, Ev>, AtomicUsize, Box<[AtomicU64]>, Mutex<HashMap<Tid, u64>>, [AtomicU64; 3]);
}
impl Default for MemTable { def_fns! { fn default() -> Self { Self::new() } } }
impl MemTable {
    def_fns! {
        pub fn new() -> Self { Self::with_filter(0) }
        pub(crate) fn for_storage(cfg: &StorageConfig) -> Self { Self::with_filter((cfg.memtable_size_bytes / 1024).clamp(1, 16_384).next_power_of_two()) }
        fn with_filter(words: usize) -> Self { Self(SkipMap::new(), AtomicUsize::new(0), (0..words).map(|_| AtomicU64::new(0)).collect(), Mutex::new(HashMap::new()), [0, 0, 0].map(AtomicU64::new)) }
        pub fn approx_size(&self) -> usize { self.1.load(RLX) }
        pub fn tenant_bytes(&self, tid: Tid) -> u64 { self.3.lock().get(&tid).copied().unwrap_or(0) }
        pub fn max_wal_seq(&self) -> u64 { self.4[0].load(RLX) }
        pub fn max_ts(&self) -> Lsn { self.4[1].load(RLX) }
        pub fn max_commit_ms(&self) -> u64 { self.4[2].load(RLX) }
        pub(crate) fn record_commit_ms(&self, ms: u64) { self.4[2].fetch_max(ms, RLX); }
        pub fn is_empty(&self) -> bool { self.0.is_empty() }
        pub(crate) fn entry_count(&self) -> usize { self.0.len() }
        pub fn cursor_range(self: Arc<Self>, s: &[u8], e: &[u8]) -> MemCursor { MemCursor(self, Bound::Included(Ik::new(s, u64::MAX)), Some(Ik::new(e, u64::MAX)), VecDeque::new(), s >= e) }
        pub fn cursor_all(self: Arc<Self>) -> MemCursor { let d = self.is_empty(); MemCursor(self, Bound::Unbounded, None, VecDeque::new(), d) }
        pub fn cursor_range_rev(self: Arc<Self>, s: &[u8], e: &[u8], ts: Lsn) -> MemRevCursor { MemRevCursor(self, B::copy_from_slice(s), B::copy_from_slice(e), ts, VecDeque::new(), s >= e) }
        pub fn scan_range(&self, s: &[u8], e: &[u8], ts: Lsn) -> Vec<(B, Lsn, Ev)> { self.scan_range_filtered(s, e, ts, None, false, |_, _| false) }
        fn filter_slot(&self, key: &[u8]) -> Option<(&AtomicU64, u64)> {
            ret_if!(self.2.is_empty(), None); let h = splitmix64(&mut fnv1a_64(key));
            Some((&self.2[(h >> 12) as usize & (self.2.len() - 1)], (1u64 << (h & 63)) | (1u64 << ((h >> 6) & 63))))
        }
        fn insert_entry(&self, key: Ik, val: Ev) { when!(let Some((w, m)) = self.filter_slot(key.user_key()) => w.fetch_or(m, REL)); self.0.insert(key, val); }
        pub fn insert(&self, uk: &[u8], ts: Lsn, val: Ev, seq: u64) {
            when!(let Some((tid, tb)) = tenant_data_entry_bytes(uk, &val) => *self.3.lock().entry(tid).or_insert(0) += tb);
            self.insert_raw(uk, ts, val, seq);
        }
        pub(crate) fn insert_raw(&self, uk: &[u8], ts: Lsn, val: Ev, seq: u64) {
            let ik = Ik::new(uk, ts); let d = ik.as_bytes().len() + val.approx_len() + 32;
            self.insert_entry(ik, val); self.1.fetch_add(d, RLX); self.4[0].fetch_max(seq, RLX); self.4[1].fetch_max(ts, RLX);
        }
        pub(crate) fn add_tenant_bytes_batch(&self, deltas: impl IntoIterator<Item = (Tid, u64)>) {
            let mut g = self.3.lock(); deltas.into_iter().for_each(|(tid, b)| when!(b > 0 => *g.entry(tid).or_insert(0) += b));
        }
        pub(crate) fn add_tenant_bytes_into(&self, out: &mut HashMap<Tid, u64>) {
            for (&tid, &b) in self.3.lock().iter() { let e = out.entry(tid).or_insert(0); *e = e.saturating_add(b); }
        }
        pub fn get_visible(&self, uk: &[u8], ts: Lsn) -> Option<(Lsn, Ev)> {
            ret_if!(self.filter_slot(uk).is_some_and(|(w, m)| w.load(ACQ) & m != m), None);
            let e = with_internal_key(uk, ts, |k| self.0.lower_bound(Bound::Included(k)))?;
            let (ek, kts) = decode_mvcc_key(e.key().as_bytes()).ok()?;
            (ek == uk).then(|| (kts, e.value().clone()))
        }
        pub fn count_visible_sorted(&self, ks: &[B], ts: Lsn, skip: impl FnMut(&[u8], Lsn) -> bool) -> u64 {
            let refs: Vec<&[u8]> = ks.iter().map(B::as_ref).collect(); self.count_visible_sorted_slices(&refs, ts, skip)
        }
        pub fn scan_puts_filtered(&self, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, skip: impl FnMut(&[u8], Lsn) -> bool) -> Vec<(B, B)> {
            self.scan_range_filtered(s, e, ts, lim, true, skip).into_iter().filter_map(|(k, _, v)| pick!(let Ev::Put(b) = v => Some((k, b)) ; None)).collect()
        }
        pub(crate) fn internal_entries(&self) -> impl Iterator<Item = (B, Ev)> + '_ { self.0.iter().map(|e| (e.key().0.clone(), e.value().clone())) }
        pub(crate) fn snapshot_clone(&self) -> Arc<Self> {
            let cp = Self::with_filter(self.2.len()); for e in self.0.iter() { cp.insert_entry(e.key().clone(), e.value().clone()); }
            cp.1.store(self.1.load(RLX), RLX); *cp.3.lock() = self.3.lock().clone(); for i in 0..3 { cp.4[i].store(self.4[i].load(RLX), RLX); }
            Arc::new(cp)
        }
        pub fn has_any_in_range(&self, s: &[u8], e: &[u8]) -> bool {
            ret_if!(s >= e || self.is_empty(), false);
            self.0.range((Bound::Included(Ik::new(s, u64::MAX)), Bound::Excluded(Ik::new(e, u64::MAX)))).next().is_some()
        }
        pub fn approx_range_entries(&self, s: &[u8], e: &[u8]) -> u64 {
            ret_if!(s >= e || self.is_empty(), 0);
            self.0.range((Bound::Included(Ik::new(s, u64::MAX)), Bound::Excluded(Ik::new(e, u64::MAX)))).take(4096).count() as u64
        }
        pub fn sample_range_keys_into(&self, s: &[u8], e: &[u8], max_samples: usize, out: &mut Vec<B>) {
            ret_if!(s >= e || self.is_empty() || max_samples == 0, ());
            let mut all = Vec::new();
            let mut last_uk = Vec::<u8>::new();
            for ent in self.0.range((Bound::Included(Ik::new(s, u64::MAX)), Bound::Excluded(Ik::new(e, u64::MAX)))).take(16_384) {
                if let Ok((uk, _)) = decode_mvcc_key(ent.key().as_bytes()) && uk != last_uk.as_slice() {
                    last_uk.clear();
                    last_uk.extend_from_slice(uk);
                    all.push(B::copy_from_slice(uk));
                }
            }
            if all.len() <= max_samples {
                out.extend(all);
                return;
            }
            let n = all.len();
            for i in 0..max_samples {
                let idx = (i * (n - 1)) / (max_samples - 1).max(1);
                out.push(all[idx].clone());
            }
        }
    }
    pub fn count_visible_sorted_slices(&self, ks: &[&[u8]], ts: Lsn, mut skip: impl FnMut(&[u8], Lsn) -> bool) -> u64 {
        ret_if!(ks.is_empty(), 0);
        // BUG-68: guard against unsorted slices so SkipMap::range never panics on lo > hi.
        let sorted = ks.windows(2).all(|w| w[0] <= w[1]); if !sorted || ks.len() <= 64 || ks.len().saturating_mul(16) < self.0.len() {
            let hit = |&&k: &&&[u8]| matches!(self.get_visible(k, ts), Some((t, Ev::Put(_))) if !skip(k, t));
            return ks.iter().filter(hit).count() as u64;
        }
        let (lo, hi) = (Ik::new(ks[0], u64::MAX), Ik::new(ks[ks.len() - 1], 0)); let (mut cnt, mut ki) = (0u64, 0usize);
        for e in self.0.range((Bound::Included(lo), Bound::Included(hi))) {
            let (uk, kts) = ok_or!(decode_mvcc_key(&e.key().0) => continue); while ki < ks.len() && ks[ki] < uk { ki += 1; }
            brk_if!(ki >= ks.len()); if ks[ki] == uk && kts <= ts {
                let put = matches!(e.value(), Ev::Put(_)); while ki < ks.len() && ks[ki] == uk { cnt += u64::from(put && !skip(uk, kts)); ki += 1; }
            }
        }
        cnt
    }
    pub(crate) fn visit_visible_filtered<Err>(
        &self, s: &[u8], e: &[u8], ts: Lsn,
        skip: impl FnMut(&[u8], Lsn) -> bool, mut on_entry: impl FnMut(&B, usize, Lsn, &Ev) -> Result<bool, Err>,
    ) -> Result<(), Err> {
        let _ = self.visit_visible_filtered_seek(s, e, ts, skip, |raw, ul, kts, v, _| {
            Ok(if on_entry(raw, ul, kts, v)? { crate::VisitAction::Continue } else { crate::VisitAction::Stop })
        })?;
        Ok(())
    }
    pub(crate) fn visit_visible_filtered_seek<Err>(
        &self, s: &[u8], e: &[u8], ts: Lsn,
        mut skip: impl FnMut(&[u8], Lsn) -> bool,
        mut on_entry: impl FnMut(&B, usize, Lsn, &Ev, &mut Vec<u8>) -> Result<crate::VisitAction, Err>,
    ) -> Result<(u64, u64), Err> {
        ret_if!(s >= e, Ok((0, 0)));
        let (mut visited, mut jumps) = (0u64, 0u64);
        let mut seek_buf = Vec::with_capacity(64);
        let mut cur = with_internal_key(s, u64::MAX, |k| self.0.lower_bound(Bound::Included(k)));
        while let Some(en) = cur {
            let raw = &en.key().0; let (uk, kts) = ok_or!(decode_mvcc_key(raw) => { cur = en.next(); continue }); brk_if!(uk >= e);
            visited += 1;
            if kts > ts {
                cur = match en.next() {
                    Some(n) if simpledb_common::codec::cmp_internal_key_parts(n.key().as_bytes(), uk, ts).is_lt() => {
                        with_internal_key(uk, ts, |k| self.0.lower_bound(Bound::Included(k)))
                    }
                    o => o,
                };
                continue;
            }
            if !skip(uk, kts) {
                match on_entry(raw, uk.len(), kts, en.value(), &mut seek_buf)? {
                    crate::VisitAction::Stop => break,
                    crate::VisitAction::SeekTo if !seek_buf.is_empty() && seek_buf.as_slice() > uk => {
                        jumps += 1;
                        if seek_buf.as_slice() >= e { break; }
                        cur = with_internal_key(&seek_buf, u64::MAX, |k| self.0.lower_bound(Bound::Included(k)));
                        continue;
                    }
                    _ => {}
                }
            }
            cur = match en.next() {
                Some(n) if n.key().user_key() == uk => with_internal_key(uk, 0, |k| self.0.lower_bound(Bound::Excluded(k))),
                o => o,
            };
        }
        Ok((visited, jumps))
    }
    pub fn visit_puts_filtered<Err>(
        &self, s: &[u8], e: &[u8], ts: Lsn, skip: impl FnMut(&[u8], Lsn) -> bool, mut on_put: impl FnMut(&B, usize, &B) -> Result<bool, Err>,
    ) -> Result<(), Err> { self.visit_visible_filtered(s, e, ts, skip, |raw, ul, _, v| pick!(let Ev::Put(b) = v => on_put(raw, ul, b); Ok(true))) }
    pub fn scan_range_filtered(
        &self, s: &[u8], e: &[u8], ts: Lsn, lim: Option<usize>, puts: bool, skip: impl FnMut(&[u8], Lsn) -> bool,
    ) -> Vec<(B, Lsn, Ev)> {
        ret_if!(lim == Some(0) || s >= e, Vec::new()); let mut out = Vec::with_capacity(lim.unwrap_or(0).min(1024));
        let _ = self.visit_visible_filtered::<()>(s, e, ts, skip, |raw, ul, t, v| {
            if !(puts && matches!(v, Ev::Delete)) {
                out.push((raw.slice(..ul), t, v.clone())); ret_if!(lim.is_some_and(|l| out.len() >= l), Ok(false));
            }
            Ok(true)
        }); out
    }
    def_fns! {
    pub fn retain_gt_copy(&self, flushed_ts: Lsn) -> Self {
        let next = Self::with_filter(self.2.len()); let (mut td, mut bytes, mut max_ts) = (HashMap::new(), 0, 0u64);
        for e in self.0.iter().filter(|e| e.key().ts() > flushed_ts) {
            let (ik, val, ts) = (e.key().clone(), e.value().clone(), e.key().ts()); bytes += ik.as_bytes().len() + val.approx_len() + 32;
            if let Ok((uk, _)) = decode_mvcc_key(ik.as_bytes()) && let Some((tid, tb)) = tenant_data_entry_bytes(uk, &val)
            { *td.entry(tid).or_insert(0) += tb; }
            max_ts = max_ts.max(ts); next.insert_entry(ik, val);
        }
        next.1.store(bytes, RLX); next.4[1].store(max_ts, RLX);
        when!(max_ts > 0 => next.4[0].store(self.max_wal_seq(), RLX); next.4[2].store(self.max_commit_ms(), RLX));
        when!(!td.is_empty() => next.add_tenant_bytes_batch(td)); next
    }
    }
}
pub struct MemCursor(Arc<MemTable>, Bound<Ik>, Option<Ik>, VecDeque<(B, Ev)>, bool);
impl MemCursor {
    def_fns! {
        pub fn peek(&self) -> Option<(&[u8], &Ev)> { self.3.front().map(|(k, v)| (k.as_ref(), v)) }
        pub fn next_internal(&mut self, skip: Option<&[u8]>) -> Option<(B, Ev)> {
            loop {
                if let Some((ik, v)) = self.3.pop_front() {
                    ret_if!(!skip.is_some_and(|s| decode_mvcc_key(&ik).is_ok_and(|(uk, _)| uk == s)), Some((ik, v))); continue;
                }
                ret_if!(!self.refill(None, skip), None);
            }
        }
        pub fn seek_next_visible(&mut self, ts: Lsn, skip: Option<&[u8]>, step: bool) -> bool {
            when!(step => _ = self.3.pop_front()); loop {
                while let Some((ik, _)) = self.3.front() {
                    ret_if!(decode_mvcc_key(ik).is_ok_and(|(uk, t)| t <= ts && skip != Some(uk)), true); self.3.pop_front();
                }
                ret_if!(!self.refill(Some(ts), skip), false);
            }
        }
        /// R1: Jump forward to the first visible entry with `user_key >= target`.
        pub fn seek_ge(&mut self, target: &[u8], ts: Lsn) -> bool {
            if let Some((ik, _)) = self.3.front() && decode_mvcc_key(ik).is_ok_and(|(uk, t)| uk >= target && t <= ts) {
                return true;
            }
            if let Some((bik, _)) = self.3.back() && decode_mvcc_key(bik).is_ok_and(|(uk, _)| uk >= target) {
                while let Some((ik, _)) = self.3.front() {
                    if decode_mvcc_key(ik).is_ok_and(|(uk, t)| uk >= target && t <= ts) { return true; }
                    self.3.pop_front();
                }
            } else {
                self.3.clear();
                if self.2.as_ref().is_some_and(|hi| target >= hi.user_key()) {
                    self.4 = true;
                    return false;
                }
                let next_lo = Ik::new(target, u64::MAX);
                let adv = matches!(&self.1, Bound::Unbounded)
                    || matches!(&self.1, Bound::Included(c) | Bound::Excluded(c) if c < &next_lo);
                if adv { self.1 = Bound::Included(next_lo); }
            }
            self.seek_next_visible(ts, None, false)
        }
        fn refill(&mut self, ts: Option<Lsn>, skip: Option<&[u8]>) -> bool {
        ret_if!(self.4, false); if let Some(s) = skip {
            let after = Ik::new(s, 0); let adv = matches!(&self.1, Bound::Unbounded)
                || matches!(&self.1, Bound::Included(c) | Bound::Excluded(c) if c <= &after);
            when!(adv => self.1 = Bound::Excluded(after));
        }
        let lo = self.1.clone();
        when!(let Some(ref hi) = self.2, matches!(&lo, Bound::Included(k) | Bound::Excluded(k) if k >= hi) => self.4 = true; return false);
        let hi = self.2.as_ref().map_or(Bound::Unbounded, |h| Bound::Excluded(h.clone())); let (mut last, mut seen) = (None, 0usize);
        for e in self.0.0.range((lo, hi)) {
            seen += 1; let kr = &e.key().0; let keep = ts.is_none_or(|t| {
                decode_mvcc_key(kr).is_ok_and(|(uk, kts)| {
                    let dup = self.3.back().and_then(|(pk, _)| decode_mvcc_key(pk).ok()).is_some_and(|(p, _)| p == uk);
                    kts <= t && skip != Some(uk) && !dup
                })
            }); when!(keep => self.3.push_back((kr.clone(), e.value().clone())));
            when!(self.3.len() >= 256 || seen >= 1024 => last = Some(e.key().clone()); break);
        }
        pick!(let Some(k) = last => self.1 = Bound::Excluded(k) ; self.4 = true); !self.3.is_empty() || !self.4
    }
    }
}
pub struct MemRevCursor(Arc<MemTable>, B, B, Lsn, VecDeque<(B, Lsn, Ev)>, bool);
impl MemRevCursor {
    def_fns! {
    pub fn prev_visible(&mut self, below: Option<&[u8]>) -> Option<(B, Lsn, Ev)> {
        if let Some(b) = below {
            while self.4.front().is_some_and(|(uk, _, _)| uk.as_ref() >= b) { self.4.pop_front(); }
            when!(b < self.2.as_ref() => self.2 = B::copy_from_slice(b));
        }
        when!(let Some(it) = self.4.pop_front() => return Some(it)); when!(self.5 || self.2 <= self.1 => self.5 = true; return None);
        let mut cur = with_internal_key(&self.2, u64::MAX, |k| self.0.0.upper_bound(Bound::Excluded(k))); let mut cap = false; while let Some(e) = cur {
            let raw = &e.key().0; let (uk, kts) = ok_or!(decode_mvcc_key(raw) => { cur = e.prev(); continue });
            brk_if!(uk < self.1.as_ref()); let ukb = raw.slice(..uk.len()); self.2 = ukb.clone(); let (vis, next) = match e.prev() {
                Some(p) if p.key().user_key() == uk => (
                    self.0.get_visible(uk, self.3), with_internal_key(uk, u64::MAX, |k| self.0.0.upper_bound(Bound::Excluded(k))),
                ), other => ((kts <= self.3).then(|| (kts, e.value().clone())), other),
            }; if let Some((bt, bv)) = vis { self.4.push_back((ukb, bt, bv)); when!(self.4.len() >= 64 => cap = true; break); }
            cur = next;
        }
        self.5 |= !cap; self.4.pop_front()
    }
    }
}
#[test]
fn replica_memtable_rebuild_keeps_tombstones_and_historical_versions_searchable() {
    let mem = MemTable::with_filter(128); for key in [b"pk".as_slice(), b"pk\0", b"pk\0\0"] {
        mem.insert(key, 3, EntryValue::Put(Bytes::from_static(b"old")), 1); mem.insert(key, 7, EntryValue::Put(Bytes::from_static(b"new")), 2);
        mem.insert(key, 9, EntryValue::Delete, 3);
    }
    let retained = mem.retain_gt_copy(3); for key in [b"pk".as_slice(), b"pk\0", b"pk\0\0"] {
        assert_eq!(mem.get_visible(key, 3), Some((3, EntryValue::Put(Bytes::from_static(b"old"))))); assert_eq!(retained.get_visible(key, 6), None);
        assert_eq!(retained.get_visible(key, 8), Some((7, EntryValue::Put(Bytes::from_static(b"new")))));
        assert_eq!(retained.get_visible(key, 9), Some((9, EntryValue::Delete)));
    }
    assert_eq!(retained.get_visible(b"pk\0\x01", 9), None); assert_eq!(mem.retain_gt_copy(99).max_wal_seq(), 0);
}
