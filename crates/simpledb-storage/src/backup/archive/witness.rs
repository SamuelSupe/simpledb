//! Journal evidence for the offline shadow verifier. A witness is never a
//! publication, an acknowledgement or permission to discard a log.
use super::*;
use simpledb_consensus::{CopyBudget, Status};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ArchiveWitness {
    pub from: Position,
    pub through: Position,
    pub applied: u64,
    pub protected: u64,
    pub config_index: u64,
    pub voters: Vec<u64>,
    pub digest: [u8; 32],
}

fn stable(st: &Status, from: Position, through: Position) -> bool {
    st.fault.is_none()
        && st.snapshot <= from.index
        && st.config_index <= from.index
        && st.voters.contains(&st.peer)
        && st.outgoing.is_empty()
        && st.learners.is_empty()
        && st.applied.min(st.committed).min(st.stable) >= through.index
        && st.transferring_to.is_none()
}

// Hash the length-delimited record stream independent of S3 block boundaries.
// Refuse a changing configuration until a later cut provides a stable anchor.
pub(super) fn observe(h: &mut Sha256, e: &Record) -> R<u64> {
    if matches!(e.kind, RecordKind::Membership(_)) {
        return Err(E::WriterFenced);
    }
    let raw = encode(e)?;
    h.update((raw.len() as u64).to_be_bytes());
    h.update(&raw);
    Ok(raw.len() as u64)
}

impl Repository {
    /// Local groups restore directly from an independent journal read. A remote
    /// group returns only a digest over that same range, never plaintext values.
    pub async fn journal_witness(
        &self,
        peer: &Peer,
        from: Position,
        through: Position,
        protected: u64,
        budget: &CopyBudget,
        machine: Option<&dyn StateMachine>,
    ) -> R<ArchiveWitness> {
        let first = peer.status();
        if through.group != from.group
            || through.index <= from.index
            || through.index > protected
            || !stable(&first, from, through)
            || !self
                .spec
                .groups()
                .any(|g| g.id == first.group && g.uuid == from.group)
        {
            return Err(E::WriterFenced);
        }
        let mut at = from;
        let mut hash = Sha256::new();
        while at.index < through.index {
            let mut bytes = 0;
            let entries = peer.log_range(at.index + 1, through.index).await?;
            if entries.is_empty() {
                return Err(cor("empty shadow journal range"));
            }
            for e in entries {
                if e.index != at.index + 1 || e.term < at.term || e.index > through.index {
                    return Err(cor("shadow journal discontinuity"));
                }
                bytes += observe(&mut hash, &e)?;
                at.term = e.term;
                at.index = e.index;
                match e.kind {
                    RecordKind::Command(data) if !data.is_empty() => {
                        if let Some(m) = machine {
                            m.apply(at, &data).await?;
                        }
                    }
                    RecordKind::Noop => {}
                    _ => return Err(cor("unexpected shadow journal entry")),
                }
            }
            budget.charge(bytes).await;
        }
        let after = peer.status();
        if at != through
            || !stable(&after, from, through)
            || first.term != after.term
            || first.peer != after.peer
            || first.voters != after.voters
            || first.config_index != after.config_index
        {
            return Err(E::WriterFenced);
        }
        Ok(ArchiveWitness {
            from,
            through,
            applied: first.applied,
            protected,
            config_index: first.config_index,
            voters: first.voters,
            digest: hash.finalize().into(),
        })
    }

    /// A nonlocal candidate uses the independently attested bytes only after
    /// the canonical decoder has enforced the physical index and hash chain.
    pub async fn replay_witness(
        &self,
        owner: &Owner,
        round: u64,
        prev: &Piece,
        piece: &Piece,
        machine: &dyn StateMachine,
        witness: &ArchiveWitness,
    ) -> R<()> {
        if (witness.from, witness.through) != (prev.position, piece.position) {
            return Err(E::WriterFenced);
        }
        let mut hash = Sha256::new();
        self.replay_inner(owner, round, prev, piece, machine, Some(&mut hash))
            .await?;
        if <[u8; 32]>::from(hash.finalize()) != witness.digest {
            return Err(cor("shadow journal and archive disagree"));
        }
        Ok(())
    }
}
