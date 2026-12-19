use super::*;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::task::JoinHandle;

// Bound both a single read and the compressed bytes retained by all cursors.
// Falling back to the existing single-block path must never wait on another cursor.
const MAX_SPAN: u64 = 2 << 20;
static SPAN_BYTES: Semaphore = Semaphore::const_new(64 << 20);

struct Payload(B, #[allow(dead_code)] SemaphorePermit<'static>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

pub(super) enum Pending {
    Single(JoinHandle<R<Arc<Db>>>),
    Span(usize, JoinHandle<R<B>>),
    Encoded(B),
}

impl Drop for Pending {
    fn drop(&mut self) {
        match self {
            Self::Single(h) => h.abort(),
            Self::Span(_, h) => h.abort(),
            Self::Encoded(_) => {}
        }
    }
}

impl Pending {
    fn count(&self) -> usize {
        match self {
            Self::Span(n, _) => *n,
            _ => 1,
        }
    }
}

impl CursorPrefetch {
    fn skip(&self, r: &SstReader, i: usize) -> bool {
        self.zone_preds
            .as_ref()
            .is_some_and(|p| r.0.zonemaps.get(i).is_some_and(|z| !z.may_match(p)))
    }

    pub(super) fn schedule(&mut self, r: &SstReader, first: usize, end: Option<&[u8]>) {
        let depth = if self.bypass_cache || self.seq_blocks >= 4 {
            COMPACT_PREFETCH_BLOCKS
        } else if self.seq_blocks >= 2 {
            4
        } else {
            return;
        };
        let cache_key = |b: &Bie| Bck {
            sst_id: r.0.sst_id_num,
            offset: b.offset,
        };
        let past =
            |b: &Bie| end.is_some_and(|e| !cmp_ik(&b.first_internal_key, e, u64::MAX).is_lt());
        let mut i = self
            .queue
            .back()
            .map_or(first, |(j, p)| j + p.count())
            .max(self.checked_up_to);
        let horizon = first.saturating_add(depth);
        let mut free = depth.saturating_sub(self.queue.iter().map(|(_, p)| p.count()).sum());
        // Always allow 2 MiB S3 range coalescing across contiguous blocks missing from BOTH L1 & L2,
        // while letting L2-resident blocks serve directly from NVMe without touching S3.
        let combine = depth == COMPACT_PREFETCH_BLOCKS;
        let is_locally_cached =
            |b: &Bie| r.2.has_l1_block(cache_key(b)) || (self.use_l2 && r.2.has_l2_block(cache_key(b)));
        while free > 0 && i < horizon {
            let Some(b) = r.0.index.get(i) else { break };
            if past(b) {
                break;
            }
            if self.skip(r, i) {
                i += 1;
                self.checked_up_to = self.checked_up_to.max(i);
                continue;
            }
            if r.2.has_l1_block(cache_key(b)) {
                // Wave 5C.3: Skip L1-resident blocks within the lookahead horizon (O(1) amortized via checked_up_to).
                i += 1;
                self.checked_up_to = self.checked_up_to.max(i);
                continue;
            }
            if combine && !(self.use_l2 && r.2.has_l2_block(cache_key(b))) {
                if free < depth / 2 {
                    break;
                }
                let mut n = 0;
                let mut hi = b.offset;
                for (j, x) in r.0.index.iter().enumerate().skip(i).take(free) {
                    if x.offset != hi || past(x) || self.skip(r, j) || is_locally_cached(x) {
                        break;
                    }
                    let Some(next) = hi.checked_add(x.len as u64) else {
                        break;
                    };
                    if next - b.offset > MAX_SPAN {
                        break;
                    }
                    n += 1;
                    hi = next;
                }
                let lo = b.offset;
                if n > 1
                    && let Ok(permit) = SPAN_BYTES.try_acquire_many((hi - lo) as u32)
                {
                    let (path, st) = (r.0.sst_path.clone(), r.1.clone());
                    let task = tokio::spawn(async move {
                        let data = st.get_range(&path, lo, hi).await?;
                        if data.len() as u64 != hi - lo {
                            return Err(cor("short SST range read"));
                        }
                        Ok(B::from_owner(Payload(data, permit)))
                    });
                    self.queue.push_back((i, Pending::Span(n, task)));
                    i += n;
                    self.checked_up_to = self.checked_up_to.max(i);
                    free -= n;
                    continue;
                }
            }
            let (sfm, st, ca, bypass, use_l2, bm) = (
                r.0.clone(),
                r.1.clone(),
                r.2.clone(),
                self.bypass_cache,
                self.use_l2,
                b.clone(),
            );
            let h = tokio::spawn(async move {
                if bypass {
                    sfm.read_block_bypass(&st, &ca, &bm, use_l2).await
                } else {
                    sfm.read_block(&st, &ca, &bm).await
                }
            });
            self.queue.push_back((i, Pending::Single(h)));
            i += 1;
            self.checked_up_to = self.checked_up_to.max(i);
            free -= 1;
        }
    }

    pub(super) async fn take(&mut self, i: usize, r: &SstReader) -> R<Option<Arc<Db>>> {
        while self.queue.front().is_some_and(|(j, _)| *j < i) {
            self.queue.pop_front();
        }
        if self.queue.front().is_none_or(|(j, _)| *j != i) {
            return Ok(None);
        }
        let (_, mut pending) = self.queue.pop_front().unwrap();
        let task_err = |e| int_err(format!("sst prefetch task: {e}"));
        let raw = match &mut pending {
            Pending::Single(h) => return Ok(Some(h.await.map_err(task_err)??)),
            Pending::Encoded(raw) => raw.clone(),
            Pending::Span(n, h) => {
                let raw = h.await.map_err(task_err)??;
                let base = r.0.index[i].offset;
                for j in (i + 1..i + *n).rev() {
                    let b = &r.0.index[j];
                    let off = (b.offset - base) as usize;
                    self.queue
                        .push_front((j, Pending::Encoded(raw.slice(off..off + b.len as usize))));
                }
                raw.slice(..r.0.index[i].len as usize)
            }
        };
        // Validate only the block actually visited. A seek/LIMIT may discard the tail.
        let key = Bck {
            sst_id: r.0.sst_id_num,
            offset: r.0.index[i].offset,
        };
        let decode_offload = |buf: B| async move {
            if buf.len() >= 8192 {
                crate::blocking("sst prefetch decode", move || decode_data_block(&buf).map(Arc::new))
                    .await?
            } else {
                decode_data_block(&buf).map(Arc::new)
            }
        };
        let dec = if self.bypass_cache {
            let raw_for_l2 = self.use_l2.then(|| raw.clone());
            let dec = decode_offload(raw).await?;
            if let Some(raw_l2) = raw_for_l2 {
                r.2.schedule_l2_write_raw(key, &r.0.sst_id, raw_l2);
            }
            dec
        } else {
            let raw_for_l2 = self.use_l2.then(|| raw.clone());
            r.2.get_or_load_block(key, &r.0.sst_id, || async {
                let dec = decode_offload(raw).await?;
                Ok((dec, raw_for_l2))
            })
            .await?
        };
        Ok(Some(dec))
    }
}
