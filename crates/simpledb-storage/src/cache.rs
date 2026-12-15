use crate::prelude::*;
use crate::sstable::{DecodedBlock as Db, SstFooterMeta as Sfm, decode_data_block};
use moka::{notification::RemovalCause, sync::Cache};
use simpledb_common::fnv1a_64;
use std::path::{Path, PathBuf};
use std::sync::{OnceLock, Weak, atomic::AtomicU64};
use tokio::sync::Semaphore;
use ulid::Ulid;

static L2_TMP_SEQ: AtomicU64 = AtomicU64::new(1);
def_fns! {
    pub fn sst_id_key(id: &str) -> u128 { Ulid::from_string(id).map_or_else(|_| ((fnv1a_64(id.as_bytes()) as u128) << 64) | id.len() as u128, |u| u.0) }
    fn l2_rel(id: &str, off: u64) -> String { format!("{:02x}/{id}_{off}.blk", (fnv1a_64(id.as_bytes()) & 0xFF) as u8) }
    fn index_l2(path: &Path, name: &str, key: String, idx: &Cache<String, u32>) {
        if name.ends_with(".tmp") { let _ = std::fs::remove_file(path); }
        else if name.ends_with(".blk") && let Ok(m) = std::fs::metadata(path) { idx.insert(key, m.len().try_into().unwrap_or(u32::MAX)); }
    }
    fn hydrate_l2(root: &Path, idx: &Cache<String, u32>) {
        let _ = std::fs::create_dir_all(root);
        for e in ok_or!(std::fs::read_dir(root) => return).flatten() {
            let p = e.path();
            let name = some_or!(p.file_name().and_then(|n| n.to_str()) => continue);
            if p.is_dir() && name.len() == 2 && u8::from_str_radix(name, 16).is_ok() {
                for s in ok_or!(std::fs::read_dir(&p) => continue).flatten() {
                    let sp = s.path();
                    when!(let Some(sn) = sp.file_name().and_then(|n| n.to_str()) => index_l2(&sp, sn, format!("{name}/{sn}"), idx));
                }
            } else { index_l2(&p, name, name.to_string(), idx); }
        }
    }
}
def_struct! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct BlockCacheKey { pub sst_id: u128, pub offset: u64 }
    #[derive(Debug, Clone, Default)]
    pub struct CacheMetricsSnapshot {
        pub block_hits_l1: u64, pub block_hits_l2: u64, pub block_misses: u64,
        pub meta_hits: u64, pub meta_misses: u64,
    }
}
def_enum! { #[derive(Clone)] enum CachedBlock { Encoded(B), Decoded(Arc<ResidentBlock>) } }
struct ResidentBlock(Arc<Db>, OnceLock<Box<[u16]>>);
impl ResidentBlock {
    def_fns! {
        fn slots(&self) -> usize {
            let n = self.0.entries.len();
            pick!((16..=4096).contains(&n) && self.0.approx_bytes <= 512 << 10 => n.next_power_of_two() ; 0)
        }
    }
    fn hint(&self, hash: u64) -> Option<usize> {
        let slots = self.slots();
        ret_if!(slots == 0, None);
        let mask = slots - 1;
        let first = self.1.get_or_init(|| {
            let mut f = vec![0u16; slots];
            for (pos, (raw, _)) in self.0.entries.iter().enumerate() {
                if let Ok((key, _)) = simpledb_common::codec::decode_mvcc_key(raw) {
                    let s = crate::bloom::double_hash(key).0 as usize & mask;
                    when!(f[s] == 0 => f[s] = (pos + 1) as u16);
                }
            }
            f.into_boxed_slice()
        });
        (first[hash as usize & mask] as usize).checked_sub(1)
    }
}
def_struct! {
    #[derive(Clone)]
    pub struct TieredCache(Cache<BlockCacheKey, CachedBlock>, Cache<u128, Arc<Sfm>>, Option<PathBuf>, Option<Arc<Cache<String, u32>>>, Arc<Semaphore>, Arc<[AtomicU64; 5]>);
}
impl TieredCache {
    def_fns! {
        pub fn get_meta(&self, id: u128) -> Option<Arc<Sfm>> { let h = self.1.get(&id); self.5[pick!(h.is_some() => 3 ; 4)].fetch_add(1, RLX); h }
        pub fn put_meta(&self, id: u128, meta: Arc<Sfm>) { self.1.insert(id, meta); }
        pub(crate) fn put_encoded(&self, key: BlockCacheKey, data: B) { self.0.insert(key, CachedBlock::Encoded(data)); }
        pub(crate) fn get_block(&self, k: BlockCacheKey, h: Option<u64>) -> Option<(Arc<Db>, Option<usize>)> {
            let blk = match self.0.get(&k)? {
                CachedBlock::Decoded(b) => b,
                CachedBlock::Encoded(d) => {
                    let b = Arc::new(ResidentBlock(Arc::new(decode_data_block(&d).ok()?), OnceLock::new()));
                    self.0.insert(k, CachedBlock::Decoded(b.clone()));
                    b
                }
            };
            self.5[0].fetch_add(1, RLX);
            Some((blk.0.clone(), h.and_then(|h| blk.hint(h))))
        }
        pub async fn evict_l2(&self, id: &str, off: u64) {
            if let Some(dir) = &self.2 {
                for rel in [l2_rel(id, off), format!("{id}_{off}.blk")] {
                    when!(let Some(idx) = &self.3 => idx.invalidate(&rel));
                    let _ = tokio::fs::remove_file(dir.join(&rel)).await;
                }
            }
        }
        pub fn metrics(&self) -> CacheMetricsSnapshot {
            let g = |i: usize| self.5[i].load(RLX);
            CacheMetricsSnapshot { block_hits_l1: g(0), block_hits_l2: g(1), block_misses: g(2), meta_hits: g(3), meta_misses: g(4) }
        }
        fn new_inner(cap_bytes: u64, l2_dir: Option<String>) -> (Self, Option<tokio::task::JoinHandle<()>>) {
        let l1 = Cache::builder().max_capacity(cap_bytes.max(1 << 20))
            .weigher(|_: &BlockCacheKey, v: &CachedBlock| {
                let w = match v {
                    CachedBlock::Encoded(d) => d.len(),
                    CachedBlock::Decoded(b) => b.0.approx_bytes.saturating_add(size_of::<ResidentBlock>() + 2 * b.slots()),
                };
                w.try_into().unwrap_or(u32::MAX)
            }).build();
        let (l2, mut hyd) = (l2_dir.map(PathBuf::from), None);
        fn live(r: &OnceLock<Weak<Cache<String, u32>>>, k: &str) -> bool {
            r.get().and_then(Weak::upgrade).is_some_and(|c| c.contains_key(k))
        }
        let idx = l2.as_ref().map(|dir| {
            let (edir, cref) = (dir.clone(), Arc::new(OnceLock::new()));
            let (ev_tx, mut ev_rx) = tokio::sync::mpsc::channel::<(String, PathBuf)>(2048);
            let rt = tokio::runtime::Handle::try_current().ok();
            if let Some(h) = &rt {
                let r = cref.clone();
                h.spawn(async move {
                    while let Some((rel, p)) = ev_rx.recv().await {
                        when!(!live(&r, &rel) => tokio::fs::remove_file(p).await.ok());
                    }
                });
            }
            let (lr, cap) = (cref.clone(), cap_bytes.saturating_mul(4).clamp(64 << 20, 512 << 20));
            let c = Arc::new(Cache::builder().max_capacity(cap)
                .weigher(|_: &String, &sz: &u32| sz.max(1))
                .eviction_listener(move |rel: Arc<String>, _, cause| {
                    ret_if!(matches!(cause, RemovalCause::Replaced), ());
                    let p = edir.join(rel.as_str());
                    if ev_tx.try_send(((*rel).clone(), p.clone())).is_err() && !live(&lr, &rel) {
                        match tokio::runtime::Handle::try_current() {
                            Ok(h) => { h.spawn_blocking(move || _ = std::fs::remove_file(p)); }
                            Err(_) => { let _ = std::fs::remove_file(p); }
                        }
                    }
                }).build());
            let _ = cref.set(Arc::downgrade(&c));
            if let Some(h) = rt {
                let (hdir, hc) = (dir.clone(), c.clone());
                hyd = Some(h.spawn_blocking(move || hydrate_l2(&hdir, &hc)));
            } else {
                hydrate_l2(dir, &c);
            }
            c
        });
        (Self(l1, Cache::builder().max_capacity(16_384).build(), l2, idx, Arc::new(Semaphore::new(64)), Arc::new([0; 5].map(AtomicU64::new))), hyd)
    }
    pub fn new(cap_bytes: u64, l2_dir: Option<String>) -> Self { Self::new_inner(cap_bytes, l2_dir).0 }
    pub(crate) async fn open_async(cap_bytes: u64, l2_dir: Option<String>) -> Self {
        let (c, hyd) = Self::new_inner(cap_bytes, l2_dir);
        when!(let Some(jh) = hyd => _ = tokio::time::timeout(ms(50), jh).await);
        c
    }
    pub(crate) async fn retire_sst(&self, id: &str) -> usize {
        let sst_id = sst_id_key(id);
        let f = some_or!(self.1.remove(&sst_id) => return 0);
        let mut rm = 0;
        for (i, b) in f.index.iter().enumerate() {
            when!(i > 0 && i % 128 == 0 => tokio::task::yield_now().await);
            rm += usize::from(self.0.remove(&BlockCacheKey { sst_id, offset: b.offset }).is_some());
            self.evict_l2(id, b.offset).await; // BUG-68: evict retired SST blocks from L2.
        }
        rm
    }
    pub async fn get_raw_l2(&self, id: &str, off: u64) -> Option<B> {
        if let Some(dir) = &self.2 {
            for rel in [l2_rel(id, off), format!("{id}_{off}.blk")] {
                cont_if!(self.3.as_ref().is_some_and(|i| i.get(&rel).is_none()));
                when!(let Ok(raw) = tokio::fs::read(dir.join(&rel)).await =>
                    self.5[1].fetch_add(1, RLX); return Some(B::from(raw)));
                when!(let Some(idx) = &self.3 => idx.invalidate(&rel));
            }
        }
        self.5[2].fetch_add(1, RLX);
        None
    }
    pub fn put_decoded(&self, key: BlockCacheKey, id: &str, dec: Arc<Db>, raw_l2: Option<B>) {
        self.0.insert(key, CachedBlock::Decoded(Arc::new(ResidentBlock(dec, OnceLock::new()))));
        let (dir, raw) = some_or!(self.2.as_ref().zip(raw_l2) => return);
        let rel = l2_rel(id, key.offset);
        ret_if!(self.3.as_ref().is_some_and(|i| i.contains_key(&rel)), ());
        let permit = ok_or!(self.4.clone().try_acquire_owned() => return);
        let (fp, seq) = (dir.join(&rel), L2_TMP_SEQ.fetch_add(1, RLX));
        let (bdir, shard) = (fp.parent().map(Path::to_path_buf), (fnv1a_64(id.as_bytes()) & 0xFF) as u8);
        let tmp = dir.join(format!("{shard:02x}/.{id}_{}.{seq}.tmp", key.offset));
        let (idx, sz) = (self.3.clone(), raw.len().try_into().unwrap_or(u32::MAX));
        tokio::spawn(async move {
            let _p = permit;
            when!(let Some(d) = bdir => tokio::fs::create_dir_all(&d).await.ok());
            if tokio::fs::write(&tmp, raw.as_ref()).await.is_ok()
                && tokio::fs::rename(&tmp, &fp).await.is_ok()
            {
                when!(let Some(i) = idx => _ = i.entry(rel).or_insert(sz));
            } else {
                let _ = tokio::fs::remove_file(&tmp).await;
            }
        });
    }
    }
}
