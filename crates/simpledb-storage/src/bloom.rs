use bytes::{BufMut, Bytes, BytesMut};
use simpledb_common::{DbError, DbResult, fnv1a_64, splitmix64};
#[derive(Debug, Clone)]
pub struct BloomFilter {
    bits: Bytes,
    num_bits: usize,
    num_hashes: u8,
}
impl BloomFilter {
    pub fn build(keys: &[&[u8]], bits_per_key: usize) -> Self {
        Self::from_hashes(keys.iter().map(|key| double_hash(key)), bits_per_key)
    }
    pub(crate) fn from_hashes(
        hashes: impl ExactSizeIterator<Item = (u64, u64)>,
        bits_per_key: usize,
    ) -> Self {
        let bpk = bits_per_key.max(4);
        let num_bytes = (hashes.len().max(1) * bpk).max(64).div_ceil(8);
        let (actual_bits, num_hashes, mut vec) = (
            num_bytes * 8,
            (((bpk as f64) * std::f64::consts::LN_2).round() as u8).clamp(1, 16),
            vec![0u8; num_bytes],
        );
        for (h1, h2) in hashes {
            for i in 0..num_hashes as u64 {
                let pos = (h1.wrapping_add(i.wrapping_mul(h2))) as usize % actual_bits;
                vec[pos / 8] |= 1u8 << (pos % 8);
            }
        }
        Self {
            bits: Bytes::from(vec),
            num_bits: actual_bits,
            num_hashes,
        }
    }
    #[inline]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        self.may_contain_hashes(double_hash(key))
    }
    #[inline]
    pub(crate) fn may_contain_hashes(&self, (h1, h2): (u64, u64)) -> bool {
        if self.num_bits == 0 {
            return true;
        }
        (0..self.num_hashes as u64).all(|i| {
            let pos = (h1.wrapping_add(i.wrapping_mul(h2))) as usize % self.num_bits;
            (self.bits[pos / 8] & (1u8 << (pos % 8))) != 0
        })
    }
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(1 + self.bits.len());
        out.put_u8(self.num_hashes);
        out.put_slice(&self.bits);
        out.freeze()
    }
    pub fn decode(raw: Bytes) -> DbResult<Self> {
        if raw.len() < 2 {
            return Err(DbError::Corruption("bloom filter too short".into()));
        }
        let bits = raw.slice(1..);
        Ok(Self {
            num_bits: bits.len() * 8,
            num_hashes: raw[0],
            bits,
        })
    }
}
#[inline]
pub(crate) fn double_hash(data: &[u8]) -> (u64, u64) {
    let mut h = fnv1a_64(data);
    let h1 = splitmix64(&mut h);
    let mut h2 = h1 ^ 0x9e3779b97f4a7c15;
    (h1, splitmix64(&mut h2) | 1)
}
