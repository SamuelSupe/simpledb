//! Merge independent data prefixes without moving the global catalog/clock cut.
//! The Meta leader serializes only publication. Replication and apply continue.
use super::*;
use futures::{StreamExt, TryStreamExt, stream};
use simpledb_catalog::native::recovery::{Recovery, RecoveryOp};
use simpledb_common::native::Published;
use simpledb_storage::{
    backup::{Manifest, Publication, Publisher},
    engine::native::{Action, strict::select},
};
use std::collections::BTreeMap;

impl Cluster {
    pub(super) async fn accept_publication(&self, publication: Publication) -> DbResult<Published> {
        self.accept_publication_for(publication, None).await
    }
    pub(super) async fn accept_publication_for(
        &self,
        publication: Publication,
        dirty_groups: Option<&std::collections::BTreeSet<u64>>,
    ) -> DbResult<Published> {
        let new_seal = self.optimizations.seal_notify
            && self.spec.dr.mode == simpledb_common::native::Mode::Balanced
            && !publication.manifest.base
            && publication.manifest.strict.is_none();
        let accepted = self
            .recovery_op(RecoveryOp::Accepted(Box::new(publication)))
            .await?;
        let proof = accepted.active.ok_or(DbError::WriterFenced)?;
        self.protect_groups_for(&proof, new_seal, dirty_groups)
            .await?;
        Ok(proof)
    }
    /// A `None` result requests a normal fenced seal (DDL, checkpoint, or explicit drain).
    /// Returns `(published, stalled)` where `stalled` is `true` iff non-empty shard windows
    /// could not advance because an unsettled transaction (e.g. `AsyncOneRtt` prepare or
    /// incomplete decision) blocked every non-empty prefix at mark 0.
    pub(super) async fn strict_prefix(
        &self,
        r: &Recovery,
        p: &Publisher,
        force: bool,
    ) -> DbResult<Option<(Published, bool)>> {
        let old = r.active.as_ref().ok_or(DbError::WriterFenced)?;
        let round = old.round.checked_add(1).ok_or(DbError::WriterFenced)?;
        let ids = self.spec.groups().skip(1).collect::<Vec<_>>();
        let windows = stream::iter(ids)
            .map(|g| async move {
                let after = old.through[&g.uuid];
                let q = DataRead::StrictWindow { after, round };
                let DataReply::StrictWindow(window) = self.read_group(g.id, q).await? else {
                    return Err(DbError::WriterFenced);
                };
                if window.installed < after {
                    self.write_group(g.id, Action::Protect(old.clone())).await?;
                }
                Ok((g.id, window))
            })
            .buffer_unordered(16)
            .try_collect::<BTreeMap<_, _>>()
            .await?;
        let max_fast = if self.spec.dr.mode == simpledb_common::native::Mode::Strict {
            512
        } else {
            1024
        };
        let full = force || r.fast_batches >= max_fast;
        let catalog = windows.values().any(|w| w.needs_cut);
        let any_marks = windows.values().any(|w| !w.is_empty());
        if !full && !catalog && !any_marks {
            return Ok(Some((old.clone(), false)));
        }
        let (head, previous) = p.latest_cached().await?;
        let tip = head.tip.clone().ok_or(DbError::WriterFenced)?;
        if head.publisher != p.authority() || head.owner != r.owner {
            return Err(DbError::WriterFenced);
        }
        let proof = previous.proof(tip.digest);
        if old != &proof {
            // Previous CAS succeeded but its response or the M ACK was lost.
            // Adopt only its direct successor before proposing a different cut.
            if previous.parent.as_ref().map(|b| b.digest) != Some(old.manifest)
                || old.sequence.checked_add(1) != Some(previous.sequence)
            {
                return Err(DbError::WriterFenced);
            }
            return self
                .accept_publication(Publication {
                    proof,
                    head,
                    manifest: previous,
                })
                .await
                .map(|p| Some((p, false)));
        }
        let chosen = if self.baseline.strict {
            simpledb_storage::engine::native::strict::single(&windows, previous.strict.as_ref())?
        } else {
            let total_marks: usize = windows.values().map(|w| w.len()).sum();
            if total_marks > 256 {
                let prior_open = previous.strict.clone();
                let windows_owned = windows;
                tokio::task::spawn_blocking(move || select(&windows_owned, prior_open.as_ref()))
                    .await
                    .map_err(crate::int_err)??
            } else {
                select(&windows, previous.strict.as_ref())?
            }
        };
        if full || (catalog && chosen.ends.is_empty()) {
            tracing::debug!(
                full,
                catalog,
                any_marks,
                trimmed_async_1rtt = chosen.trimmed_async_1rtt,
                ends = chosen.ends.len(),
                fast_batches = r.fast_batches,
                round = old.round,
                seq = old.sequence,
                "strict_prefix requesting full fenced cut"
            );
            return Ok(None);
        }
        if chosen.ends.is_empty() {
            if any_marks {
                tracing::debug!(
                    trimmed_async_1rtt = chosen.trimmed_async_1rtt,
                    open = chosen.open.len(),
                    round = old.round,
                    seq = old.sequence,
                    "strict_prefix stalled on unsettled transaction at window head"
                );
            }
            return Ok(Some((old.clone(), any_marks)));
        }
        let prior = previous.pieces;
        let ends = &chosen.ends;
        let archive_conc = if self.spec.dr.mode == simpledb_common::native::Mode::Strict {
            8
        } else {
            3
        };
        let pieces = stream::iter(prior)
            .map(|(id, piece)| async move {
                let Some(&(end, lsn)) = ends.get(&id) else {
                    let mut v = piece.clone();
                    v.first = v
                        .position
                        .index
                        .checked_add(1)
                        .ok_or(DbError::WriterFenced)?;
                    return Ok((id, v));
                };
                let request = DataRead::StrictArchive {
                    prior: piece.clone(),
                    owner: r.owner.clone(),
                    round,
                    end,
                    lsn,
                };
                let DataReply::Captured(next) = self.read_group(id, request).await? else {
                    return Err(DbError::WriterFenced);
                };
                if next.position != end || next.lsn != lsn {
                    return Err(DbError::WriterFenced);
                }
                Ok((id, next))
            })
            .buffer_unordered(archive_conc)
            .try_collect()
            .await?;
        let manifest = Manifest {
            owner: r.owner.clone(),
            sequence: old.sequence.checked_add(1).ok_or(DbError::WriterFenced)?,
            parent: Some(tip),
            base: false,
            round: old.round,
            safe_ts: previous.safe_ts,
            pieces,
            strict: Some(chosen.open),
        };
        let meta_peer = self.net.peer(META).ok_or(DbError::WriterFenced)?;
        if !meta_peer.is_leader_fast() || meta_peer.current_term() != p.authority().grant.term {
            return Err(DbError::WriterFenced);
        }
        let dirty_groups: std::collections::BTreeSet<u64> = chosen.ends.keys().copied().collect();
        let publication = p.publish(manifest, r.limits).await?;
        self.accept_publication_for(publication, Some(&dirty_groups))
            .await
            .map(|p| Some((p, false)))
    }
}
