//! Portable log ranges. Every physical Raft index is accounted for, including
//! no-ops and membership records. No Raft voting state is imported by replay.
use super::*;
use simpledb_consensus::{Peer, Record, RecordKind, StateMachine};
mod staging;
mod witness;
pub(super) use staging::Staging;
pub use staging::{ArchiveMetrics, ShadowProgress};
pub use witness::ArchiveWitness;
const MAGIC: [u8; 4] = *b"SDA1";
const MAX_BLOCK: usize = 48 << 20;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Delta {
    magic: [u8; 4],
    owner: Owner,
    round: u64,
    prior: Blob,
    from: Position,
    through: Position,
    lsn: u64,
    chunks: Vec<Blob>,
}
#[derive(Serialize, Deserialize)]
struct Block {
    group: Uuid,
    previous: Blob,
    entries: Vec<Record>,
}
fn pack(block: Block) -> R<(B, u64)> {
    let raw = encode(&block)?;
    if raw.len() > MAX_BLOCK {
        return Err(cor("archive block above maximum"));
    }
    Ok((
        lz4_flex::compress_prepend_size(&raw).into(),
        raw.len() as u64,
    ))
}
fn unpack(buf: B) -> R<Block> {
    if buf.len() < 4 || u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize > MAX_BLOCK {
        return Err(cor("archive block length"));
    }
    decode(&lz4_flex::decompress_size_prepended(&buf).map_err(cor)?)
}
impl Repository {
    async fn append_block(
        &self,
        peer: &Peer,
        from: Position,
        through: u64,
        previous: Blob,
    ) -> R<(Position, Blob, u64)> {
        let entries = peer.log_range(from.index + 1, through).await?;
        let mut at = from;
        for e in &entries {
            if e.term < at.term || e.index != at.index + 1 || e.index > through {
                return Err(cor("non-contiguous local archive"));
            }
            at.index = e.index;
            at.term = e.term;
        }
        let (bytes, raw) = tokio::task::spawn_blocking(move || {
            pack(Block {
                group: from.group,
                previous,
                entries,
            })
        })
        .await
        .map_err(int_err)??;
        Ok((at, self.put(bytes).await?, raw))
    }

    pub async fn archive(
        &self,
        peer: &Peer,
        owner: &Owner,
        round: u64,
        prev: &Piece,
        through: Position,
        lsn: u64,
    ) -> R<Piece> {
        let from = prev.position;
        if round == 0
            || through.group != from.group
            || through.index <= from.index
            || through.term < from.term
            || lsn < prev.lsn
            || !self
                .spec
                .groups()
                .any(|g| g.uuid == from.group && g.id == peer.status().group)
        {
            return Err(cor("invalid sealed interval"));
        }
        let mut delta = Delta {
            magic: MAGIC,
            owner: owner.clone(),
            round,
            prior: prev.content.clone(),
            from,
            through,
            lsn,
            chunks: Vec::new(),
        };
        let mut at = from;
        if let Some((end, chunks)) = self.take_staged(peer, &delta).await {
            at = end;
            delta.chunks = chunks;
        }
        while at.index < through.index {
            let previous = delta.chunks.last().unwrap_or(&delta.prior).clone();
            let (end, blob, _) = self.append_block(peer, at, through.index, previous).await?;
            at = end;
            delta.chunks.push(blob);
        }
        if at != through {
            return Err(cor("sealed term changed"));
        }
        let content = self.put(encode(&delta)?).await?;
        Ok(Piece {
            position: through,
            first: from.index + 1,
            content,
            lsn,
        })
    }
    /// Fetch, authenticate and replay one complete interval. The caller stages
    /// into an isolated machine and discards it on any failure.
    pub async fn replay(
        &self,
        owner: &Owner,
        round: u64,
        prev: &Piece,
        piece: &Piece,
        machine: &dyn StateMachine,
    ) -> R<u64> {
        self.replay_inner(owner, round, prev, piece, machine, None)
            .await
    }

    async fn replay_inner(
        &self,
        owner: &Owner,
        round: u64,
        prev: &Piece,
        piece: &Piece,
        machine: &dyn StateMachine,
        mut journal: Option<&mut Sha256>,
    ) -> R<u64> {
        let d: Delta = decode(&self.get(&piece.content).await?)?;
        if d.magic != MAGIC
            || d.owner != *owner
            || d.round != round
            || d.prior != prev.content
            || d.from != prev.position
            || d.through != piece.position
            || d.through.group != d.from.group
            || d.lsn != piece.lsn
            || d.lsn < prev.lsn
            || d.chunks.is_empty()
            || d.from.index.checked_add(1) != Some(piece.first)
        {
            return Err(cor("mismatched archive ancestry"));
        }
        let mut previous = d.prior;
        let mut at = d.from;
        let mut bytes = 0;
        for blob in d.chunks {
            let data = self.get(&blob).await?;
            bytes += blob.bytes;
            let block = tokio::task::spawn_blocking(move || unpack(data))
                .await
                .map_err(int_err)??;
            if block.previous != previous || block.group != at.group || block.entries.is_empty() {
                return Err(cor("broken block chain"));
            }
            for e in block.entries {
                if let Some(hasher) = &mut journal {
                    witness::observe(hasher, &e)?;
                }
                if at.index.checked_add(1) != Some(e.index)
                    || e.term < at.term
                    || e.index > d.through.index
                {
                    return Err(cor("gap or order inversion in Raft prefix"));
                }
                at.index = e.index;
                at.term = e.term;
                match e.kind {
                    RecordKind::Command(data) if !data.is_empty() => {
                        machine.apply(at, &data).await?;
                    }
                    RecordKind::Noop => {}
                    RecordKind::Membership(bytes) if !bytes.is_empty() => {}
                    _ => return Err(cor("empty archive command")),
                }
            }
            previous = blob;
        }
        if at != d.through {
            return Err(cor("incomplete sealed archive"));
        }
        Ok(bytes)
    }
    pub async fn chain(&self, head: &Head) -> R<Vec<Manifest>> {
        self.read_chain(head, None).await
    }

    /// Extend an already verified immutable prefix. A different parent at
    /// the same sequence, a rollover or a change of ownership invalidates it.
    pub async fn descendants(&self, prior: &Head, head: &Head) -> R<Vec<Manifest>> {
        if prior.owner != head.owner
            || prior.sequence > head.sequence
            || prior.tip.is_none()
            || prior.limits.merge(head.limits) != head.limits
        {
            return Err(E::WriterFenced);
        }
        self.read_chain(head, Some(prior)).await
    }

    async fn read_chain(&self, head: &Head, prior: Option<&Head>) -> R<Vec<Manifest>> {
        let mut tip = head
            .tip
            .clone()
            .ok_or_else(|| cor("no committed recovery point"))?;
        let mut sequence = head.sequence;
        let mut all = Vec::new();
        loop {
            let m = self.get_manifest(&tip, &head.owner).await?;
            if m.sequence != sequence || m.safe_ts >= head.limits.timestamp {
                return Err(cor("broken manifest sequence"));
            }
            let anchored = prior.is_some_and(|p| p.sequence == sequence);
            if let Some(p) = prior
                && (anchored && p.tip.as_ref() != Some(&tip) || !anchored && m.base)
            {
                return Err(E::WriterFenced);
            }
            let stop = m.base || anchored;
            if !stop {
                tip = m
                    .parent
                    .clone()
                    .ok_or_else(|| cor("missing previous manifest"))?;
                sequence = sequence
                    .checked_sub(1)
                    .ok_or_else(|| cor("invalid manifest sequence"))?;
            }
            all.push(m);
            if stop {
                break;
            }
        }
        all.reverse();
        for pair in all.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            if !b.follows(a) {
                return Err(cor("non-contiguous global recovery rounds"));
            }
        }
        if prior.is_some() {
            all.remove(0);
        }
        Ok(all)
    }
}
