use crate::prelude::*;
use bytes::{BufMut, BytesMut};
use simpledb_common::{fnv1a_64, splitmix64};
const BLOOM_PREFIX_FLAG: u8 = 0x80;
#[derive(Debug, Clone)]
pub struct BloomFilter(B, usize, u8, bool);
impl BloomFilter {
    def_fns! {
        pub fn build(keys: &[&[u8]], bpk: usize) -> Self { Self::from_hashes(keys.iter().map(|k| double_hash(k)), bpk) }
        #[inline] pub fn has_write_prefix_bloom(&self) -> bool { self.3 }
        #[inline] pub fn may_contain(&self, key: &[u8]) -> bool { self.may_contain_hashes(double_hash(key)) }
        #[inline] pub(crate) fn may_contain_hashes(&self, (h1, h2): (u64, u64)) -> bool {
            self.1 == 0 || (0..self.2 as u64).all(|i| { let p = h1.wrapping_add(i.wrapping_mul(h2)) as usize % self.1; (self.0[p / 8] & (1u8 << (p % 8))) != 0 })
        }
        pub fn encode(&self) -> B {
            let mut o = BytesMut::with_capacity(1 + self.0.len());
            o.put_u8(self.2 | if self.3 { BLOOM_PREFIX_FLAG } else { 0 });
            o.put_slice(&self.0);
            o.freeze()
        }
        pub fn decode(raw: B) -> R<Self> {
            bail_if!(raw.len() < 2, cor("bloom filter too short"));
            let has_pfx = (raw[0] & BLOOM_PREFIX_FLAG) != 0;
            let nh = raw[0] & !BLOOM_PREFIX_FLAG;
            let b = raw.slice(1..);
            Ok(Self(b.clone(), b.len() * 8, nh, has_pfx))
        }
        pub(crate) fn from_hashes(hashes: impl ExactSizeIterator<Item = (u64, u64)>, bpk: usize) -> Self {
            Self::from_hashes_with_prefix(hashes, bpk, false)
        }
        pub(crate) fn from_hashes_with_prefix(hashes: impl ExactSizeIterator<Item = (u64, u64)>, bpk: usize, has_prefix: bool) -> Self {
            let bpk = bpk.max(4); let nb = (hashes.len().max(1) * bpk).max(64).div_ceil(8);
            let (bits, nh) = (nb * 8, ((bpk as f64 * std::f64::consts::LN_2).round() as u8).clamp(1, 16)); let mut vec = vec![0u8; nb];
            for (h1, h2) in hashes {
                for i in 0..nh as u64 { let p = h1.wrapping_add(i.wrapping_mul(h2)) as usize % bits; vec[p / 8] |= 1u8 << (p % 8); }
            }
            Self(B::from(vec), bits, nh, has_prefix)
        }
    }
}
def_fns! {
    #[inline] pub(crate) fn double_hash(data: &[u8]) -> (u64, u64) {
        let h1 = splitmix64(&mut fnv1a_64(data)); (h1, splitmix64(&mut (h1 ^ 0x9e3779b97f4a7c15)) | 1)
    }
}
