//! Speculative uploads contain immutable blocks only. The in-memory reference
//! expires. Native object GC accepts sst/ only and cannot remove backup/ blocks.
//! Never delete a block on expiry: another publication may now reference it.
use super::*;
use parking_lot::Mutex;
use simpledb_consensus::Status;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

const KEEP: Duration = Duration::from_secs(5);
const MAX_CHUNKS: usize = 8;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ArchiveMetrics {
    pub staged_blocks: u64,
    pub staged_bytes: u64,
    pub staged_log_bytes: u64,
    pub staged_through: BTreeMap<u64, u64>,
    pub reused_blocks: u64,
    pub fallback_groups: u64,
    pub preupload_errors: u64,
    pub preupload_us: u64,
    pub sealed_rounds: u64,
    pub seal_us: u64,
    pub upload_us: u64,
    pub publish_us: u64,
    pub shadow_verified: u64,
    pub shadow_deferred: u64,
    pub shadow_sequence: u64,
    pub shadow_safe_ts: u64,
    pub shadow_transactions: u64,
    pub shadow_groups: BTreeMap<u64, ShadowProgress>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShadowProgress {
    pub applied: u64,
    pub uploaded: u64,
    pub protected: u64,
    pub safe_ts: u64,
    pub config_index: u64,
}

#[derive(Default)]
pub(in crate::backup) struct Staging {
    groups: Mutex<BTreeMap<u64, Prefix>>,
    staged_blocks: AtomicU64,
    staged_bytes: AtomicU64,
    staged_log_bytes: AtomicU64,
    reused_blocks: AtomicU64,
    fallback_groups: AtomicU64,
}

#[derive(Clone)]
struct Prefix {
    parent: Blob,
    publisher: Authority,
    owner: Owner,
    sequence: u64,
    round: u64,
    prior: Piece,
    replica: (u64, u64, u64),
    at: Position,
    chunks: Vec<Blob>,
    expires: Instant,
}

fn eligible(st: &Status) -> bool {
    st.is_leader()
        && st.serving
        && st.transferring_to.is_none()
        && st.outgoing.is_empty()
        && st.applied <= st.stable
        && st.applied <= st.committed
}

impl Prefix {
    fn current(&self, st: &Status) -> bool {
        eligible(st)
            && (st.peer, st.term, st.config_index) == self.replica
            && st.applied >= self.at.index
            && Instant::now() < self.expires
    }
    fn covers(&self, d: &Delta) -> bool {
        self.owner == d.owner
            && self.round == d.round
            && self.prior.content == d.prior
            && self.prior.position == d.from
            && self.at.group == d.through.group
            && self.at.index <= d.through.index
            && self.at.term <= d.through.term
            && (self.at.index < d.through.index || self.at.term == d.through.term)
            && self.prior.lsn <= d.lsn
    }
    fn matches(&self, head: &Head) -> bool {
        head.owner == self.owner
            && head.tip.as_ref() == Some(&self.parent)
            && self.sequence == head.sequence
            && head.publisher == self.publisher
            && head.lifecycle == Lifecycle::Active
    }
}

impl Repository {
    pub fn archive_metrics(&self) -> ArchiveMetrics {
        let s = &self.staging;
        ArchiveMetrics {
            staged_blocks: s.staged_blocks.load(Relaxed),
            staged_bytes: s.staged_bytes.load(Relaxed),
            staged_log_bytes: s.staged_log_bytes.load(Relaxed),
            staged_through: s
                .groups
                .lock()
                .iter()
                .filter(|(_, p)| Instant::now() < p.expires)
                .map(|(id, p)| (*id, p.at.index))
                .collect(),
            reused_blocks: s.reused_blocks.load(Relaxed),
            fallback_groups: s.fallback_groups.load(Relaxed),
            ..Default::default()
        }
    }

    /// At most one bounded Raft log read per call. A volatile prefix is never
    /// reported as published, even when it reaches the current applied index.
    /// Return a pacing charge for the uncompressed log plus S3 PUT/readback.
    pub async fn preupload(&self, peer: &Peer, round: u64, publication: u64) -> R<u64> {
        let st = peer.status();
        if !eligible(&st) || self.spec.dr.mode != Mode::Balanced {
            return Ok(0);
        }
        let existing = {
            let mut staged = self.staging.groups.lock();
            staged.retain(|_, p| Instant::now() < p.expires);
            staged
                .get(&st.group)
                .filter(|p| p.current(&st) && p.round == round && p.sequence == publication)
                .cloned()
        };
        let mut prefix = if let Some(p) = existing {
            p
        } else {
            let (head, base) = self.latest().await?;
            if head.lifecycle != Lifecycle::Active
                || head.sequence != publication
                || base.round.checked_add(1) != Some(round)
                || base.strict.is_some()
            {
                return Ok(0);
            }
            let prior = base.pieces.get(&st.group).ok_or(E::WriterFenced)?.clone();
            Prefix {
                parent: head.tip.ok_or(E::WriterFenced)?,
                publisher: head.publisher,
                owner: head.owner,
                sequence: head.sequence,
                round,
                at: prior.position,
                prior,
                chunks: Vec::new(),
                replica: (st.peer, st.term, st.config_index),
                expires: Instant::now() + KEEP,
            }
        };
        if Instant::now() + KEEP / 2 >= prefix.expires {
            // Remove before awaiting renewal. No concurrent cut can take a
            // lease while its backing root is being revalidated.
            self.staging.groups.lock().remove(&st.group);
            let (head, _) = self.read_head().await?.ok_or(E::WriterFenced)?;
            if !prefix.matches(&head) || !prefix.current(&peer.status()) {
                return Ok(0);
            }
            prefix.expires = Instant::now() + KEEP;
            self.staging.groups.lock().insert(st.group, prefix.clone());
        }
        if st.applied <= prefix.at.index || prefix.chunks.len() >= MAX_CHUNKS {
            return Ok(0);
        }
        let previous = prefix
            .chunks
            .last()
            .unwrap_or(&prefix.prior.content)
            .clone();
        let (at, blob, raw) = self
            .append_block(peer, prefix.at, st.applied, previous)
            .await?;
        let bytes = blob.bytes;
        prefix.chunks.push(blob);
        prefix.at = at;
        self.staging.staged_blocks.fetch_add(1, Relaxed);
        self.staging.staged_bytes.fetch_add(bytes, Relaxed);
        self.staging.staged_log_bytes.fetch_add(raw, Relaxed);
        if prefix.current(&peer.status()) {
            self.staging.groups.lock().insert(st.group, prefix);
        }
        Ok(raw + 2 * bytes)
    }

    // Revalidate the root and the readable bytes before converting volatile
    // metadata into a Delta. Missing objects, transfer or timeout => repack
    // the sealed prefix from the journal, without changing the seal.
    pub(super) async fn take_staged(
        &self,
        peer: &Peer,
        d: &Delta,
    ) -> Option<(Position, Vec<Blob>)> {
        let cache = &self.staging;
        if cache.staged_blocks.load(Relaxed) == 0 {
            return None;
        }
        let st = peer.status();
        let prefix = cache.groups.lock().remove(&st.group)?;
        let result = tokio::time::timeout(Duration::from_millis(100), async {
            if !prefix.covers(d) || !prefix.current(&st) {
                return None;
            }
            let (head, _) = self.read_head().await.ok()??;
            if !prefix.matches(&head) {
                return None;
            }
            for block in &prefix.chunks {
                self.get(block).await.ok()?;
            }
            prefix.current(&peer.status()).then_some(())
        })
        .await;
        if matches!(result, Ok(Some(()))) {
            cache
                .reused_blocks
                .fetch_add(prefix.chunks.len() as u64, Relaxed);
            Some((prefix.at, prefix.chunks))
        } else {
            cache.fallback_groups.fetch_add(1, Relaxed);
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_chain_cannot_cross_root_seal_or_replica_boundaries() {
        let spec = ClusterSpec::parse(include_bytes!(
            "../../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let owner = Owner::new(&spec, Uuid::new_v4());
        let base = Position {
            group: spec.groups().nth(1).unwrap().uuid,
            term: 2,
            index: 10,
        };
        let blob = Blob {
            digest: [1; 32],
            bytes: 3,
        };
        let publisher = Authority {
            node: 1,
            grant: Position {
                group: spec.groups().next().unwrap().uuid,
                ..base
            },
        };
        let mut prefix = Prefix {
            parent: blob.clone(),
            publisher,
            owner: owner.clone(),
            sequence: 2,
            round: 3,
            prior: Piece {
                position: base,
                first: 1,
                content: blob.clone(),
                lsn: 1,
            },
            replica: (1, 3, 5),
            at: Position {
                term: 3,
                index: 12,
                ..base
            },
            chunks: vec![blob.clone()],
            expires: Instant::now() + KEEP,
        };
        let mut st = Status {
            peer: 1,
            leader: 1,
            serving: true,
            term: 3,
            config_index: 5,
            applied: 14,
            stable: 14,
            committed: 14,
            ..Default::default()
        };
        let mut head = Head {
            version: VERSION,
            owner: owner.clone(),
            publisher,
            revision: 1,
            prior: [0; 32],
            limits: Limits::default(),
            tip: Some(blob.clone()),
            sequence: 2,
            lifecycle: Lifecycle::Active,
        };
        let mut cut = Delta {
            magic: MAGIC,
            owner,
            round: 3,
            prior: blob,
            from: base,
            through: Position {
                term: 3,
                index: 14,
                ..base
            },
            lsn: 2,
            chunks: vec![],
        };
        assert!(prefix.current(&st) && prefix.covers(&cut) && prefix.matches(&head));
        head.tip.as_mut().unwrap().digest[0] ^= 1;
        assert!(!prefix.matches(&head));
        cut.through.index = 11;
        assert!(!prefix.covers(&cut));
        cut.through.index = 14;
        cut.prior.digest[0] ^= 1;
        assert!(!prefix.covers(&cut));
        st.config_index += 1;
        assert!(!prefix.current(&st));
        st.config_index -= 1;
        st.term += 1;
        assert!(!prefix.current(&st));
        st.term -= 1;
        prefix.expires = Instant::now();
        assert!(!prefix.current(&st));
    }
}
