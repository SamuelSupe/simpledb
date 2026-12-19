use crate::prelude::*;
use bytes::{BufMut, BytesMut};
use simpledb_common::{fnv1a_64, splitmix64};

/// Format header bit indicating CF_WRITE prefix hashes are included alongside full keys.
const BLOOM_PREFIX_FLAG: u8 = 0x80;
/// Cache-line blocked Bloom filter block size: 64 bytes = 512 bits = 1 CPU cache line.
const BLOCK_BYTES: usize = 64;
const BLOCK_BITS: usize = BLOCK_BYTES * 8;

/// Cache-line Blocked Bloom Filter (SST v4).
///
/// Each key probes strictly within a single 64-byte (512-bit) cache line chosen via
/// Lemire fast range reduction (`(h1 as u128 * num_blocks as u128) >> 64`), avoiding
/// both integer modulo and multi-cache-line random misses.
#[derive(Debug, Clone)]
pub struct BloomFilter {
    data: B,
    num_blocks: usize,
    num_probes: u8,
    has_write_prefix: bool,
}

impl BloomFilter {
    pub fn build(keys: &[&[u8]], bpk: usize) -> Self {
        Self::from_hashes(keys.iter().map(|k| double_hash(k)), bpk)
    }

    #[inline]
    pub fn has_write_prefix_bloom(&self) -> bool {
        self.has_write_prefix
    }

    #[inline]
    pub fn approx_bytes(&self) -> usize {
        self.data.len()
    }

    #[inline]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        self.may_contain_hashes(double_hash(key))
    }

    #[inline]
    pub(crate) fn may_contain_hashes(&self, (h1, h2): (u64, u64)) -> bool {
        if self.num_blocks == 0 {
            return true;
        }
        // Lemire fast range reduction: maps h1 uniformly into 0..num_blocks with zero division.
        let blk = ((h1 as u128 * self.num_blocks as u128) >> 64) as usize;
        let base = blk * BLOCK_BYTES;
        let slice = &self.data[base..base + BLOCK_BYTES];
        let mut h = h2;
        let step = h1.rotate_left(17) | 1;
        for _ in 0..self.num_probes {
            let bit = (h as usize) & (BLOCK_BITS - 1);
            if (slice[bit >> 3] & (1u8 << (bit & 7))) == 0 {
                return false;
            }
            h = h.wrapping_add(step);
        }
        true
    }

    pub fn encode(&self) -> B {
        let mut o = BytesMut::with_capacity(1 + self.data.len());
        o.put_u8(self.num_probes | if self.has_write_prefix { BLOOM_PREFIX_FLAG } else { 0 });
        o.put_slice(&self.data);
        o.freeze()
    }

    pub fn decode(raw: B) -> R<Self> {
        bail_if!(raw.len() < 1 + BLOCK_BYTES, cor("bloom filter too short"));
        let has_write_prefix = (raw[0] & BLOOM_PREFIX_FLAG) != 0;
        let num_probes = raw[0] & !BLOOM_PREFIX_FLAG;
        let data = raw.slice(1..);
        bail_if!(
            num_probes == 0 || num_probes > 16 || !data.len().is_multiple_of(BLOCK_BYTES),
            cor("invalid blocked bloom filter layout")
        );
        let num_blocks = data.len() / BLOCK_BYTES;
        Ok(Self {
            data,
            num_blocks,
            num_probes,
            has_write_prefix,
        })
    }

    pub(crate) fn from_hashes(
        hashes: impl ExactSizeIterator<Item = (u64, u64)>,
        bpk: usize,
    ) -> Self {
        Self::from_hashes_with_prefix(hashes, bpk, false)
    }

    pub(crate) fn from_hashes_with_prefix(
        hashes: impl ExactSizeIterator<Item = (u64, u64)>,
        bpk: usize,
        has_write_prefix: bool,
    ) -> Self {
        let bpk = bpk.max(4);
        let n = hashes.len().max(1);
        let total_bits = n.saturating_mul(bpk).max(BLOCK_BITS);
        let num_blocks = total_bits.div_ceil(BLOCK_BITS).max(1);
        // Slightly fewer probes than flat bloom minimizes cache-line saturation FPR.
        let num_probes = ((bpk as f64 * std::f64::consts::LN_2).round() as u8).clamp(2, 12);
        let mut buf = vec![0u8; num_blocks * BLOCK_BYTES];
        for (h1, h2) in hashes {
            let blk = ((h1 as u128 * num_blocks as u128) >> 64) as usize;
            let base = blk * BLOCK_BYTES;
            let slice = &mut buf[base..base + BLOCK_BYTES];
            let mut h = h2;
            let step = h1.rotate_left(17) | 1;
            for _ in 0..num_probes {
                let bit = (h as usize) & (BLOCK_BITS - 1);
                slice[bit >> 3] |= 1u8 << (bit & 7);
                h = h.wrapping_add(step);
            }
        }
        Self {
            data: B::from(buf),
            num_blocks,
            num_probes,
            has_write_prefix,
        }
    }
}

#[inline]
pub(crate) fn double_hash(data: &[u8]) -> (u64, u64) {
    let h1 = splitmix64(&mut fnv1a_64(data));
    (h1, splitmix64(&mut (h1 ^ 0x9e3779b97f4a7c15)) | 1)
}
