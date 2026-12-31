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
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct PrefixResult {
    pub published: Published,
    /// Data groups whose strict window was non-empty yet could not advance a single mark
    /// (e.g. blocked at mark 0 by an unsettled `AsyncOneRtt` prepare or incomplete decision).
    pub stalled_groups: BTreeSet<u64>,
    /// `true` iff at least one group reported `needs_cut = true` (e.g. trailing `Catalog`
    /// or window cap) while advancing a prefix, so the next cycle should run without coalescing.
    pub pending_cut: bool,
}

impl Cluster {
    pub(super) async fn accept_publication(&self, publication: Publication) -> DbResult<Published> {
        self.accept_publication_for(publication, None).await
    }
    /// Wait until a committed single-shard Raft position (`at`, `round`) is covered
    /// by a published S3 Strict archive proof (`Published`) accepted by Meta.
    ///
    /// Fails closed with [`DbError::CommitOutcomeUnknown`] on timeout or invalid
    /// coordinates; a `Mode::Strict` client write MUST NEVER be acknowledged without
    /// a valid proof returned here.
    pub async fn wait_strict_protected(
        &self,
        at: simpledb_common::native::Position,
        round: u64,
        budget: Duration,
    ) -> DbResult<Published> {
        let unknown = || {
            DbError::CommitOutcomeUnknown(format!(
                "strict archive proof pending for {}:{}",
                at.group, at.index
            ))
        };
        if at.index == 0 || at.term == 0 || round == 0 {
            return Err(unknown());
        }
        let mut published = self.publication_updates();
        self.wake_strict_publisher();
        let wait = async {
            loop {
                if let Ok(r) = self.recovery().await
                    && let Some(proof) = r.active
                    && position_covered(self.spec.identity, at, round, &proof)
                {
                    return Ok::<_, DbError>(proof);
                }
                self.wake_strict_publisher();
                let _ = tokio::time::timeout(Duration::from_millis(5), published.changed()).await;
            }
        };
        tokio::time::timeout(budget, wait)
            .await
            .map_err(|_| unknown())?
    }
    pub(super) async fn accept_publication_for(
        &self,
        publication: Publication,
        dirty_groups: Option<&BTreeSet<u64>>,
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
    /// A `None` result requests a normal fenced seal (DDL, overflow, checkpoint, or explicit drain).
    pub(super) async fn strict_prefix(
        &self,
        r: &Recovery,
        p: &Publisher,
        force: bool,
    ) -> DbResult<Option<PrefixResult>> {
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
        let non_empty_groups: BTreeSet<u64> = windows
            .iter()
            .filter_map(|(&id, w)| (!w.is_empty()).then_some(id))
            .collect();
        let needs_cut_groups: BTreeSet<u64> = windows
            .iter()
            .filter_map(|(&id, w)| w.needs_cut.then_some(id))
            .collect();
        let catalog = !needs_cut_groups.is_empty();
        let any_marks = !non_empty_groups.is_empty();
        if !full && !catalog && !any_marks {
            return Ok(Some(PrefixResult {
                published: old.clone(),
                stalled_groups: BTreeSet::new(),
                pending_cut: false,
            }));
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
                .map(|published| {
                    Some(PrefixResult {
                        published,
                        stalled_groups: BTreeSet::new(),
                        pending_cut: false,
                    })
                });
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
        // Never allow writes on unrelated shards to starve a shard blocked at a `Catalog`,
        // journal overflow, or prior-round rollback cut boundary.
        let (blocked_cut, stalled_groups, pending_cut) =
            classify_prefix(&non_empty_groups, &needs_cut_groups, &chosen.ends);
        if full || blocked_cut {
            tracing::debug!(
                full,
                catalog,
                blocked_cut,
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
            if !stalled_groups.is_empty() {
                tracing::debug!(
                    trimmed_async_1rtt = chosen.trimmed_async_1rtt,
                    stalled_groups = stalled_groups.len(),
                    open = chosen.open.len(),
                    round = old.round,
                    seq = old.sequence,
                    "strict_prefix stalled on unsettled transaction at window head"
                );
            }
            return Ok(Some(PrefixResult {
                published: old.clone(),
                stalled_groups,
                pending_cut: false,
            }));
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
        let dirty_groups: BTreeSet<u64> = chosen.ends.keys().copied().collect();
        let publication = p.publish(manifest, r.limits).await?;
        let published = self
            .accept_publication_for(publication, Some(&dirty_groups))
            .await?;
        Ok(Some(PrefixResult {
            published,
            stalled_groups,
            pending_cut,
        }))
    }
}

pub(crate) fn position_covered(
    identity: simpledb_common::native::Identity,
    at: simpledb_common::native::Position,
    round: u64,
    p: &Published,
) -> bool {
    p.identity == identity
        && (p.round >= round
            || (p.strict_delta && p.round.checked_add(1) == Some(round)))
        && p.manifest != [0; 32]
        && p.through.get(&at.group).is_some_and(|n| *n >= at.index)
}

fn classify_prefix(
    non_empty_groups: &BTreeSet<u64>,
    needs_cut_groups: &BTreeSet<u64>,
    ends: &BTreeMap<u64, (simpledb_common::native::Position, u64)>,
) -> (bool, BTreeSet<u64>, bool) {
    let blocked_cut = needs_cut_groups.iter().any(|id| !ends.contains_key(id));
    let stalled_groups = non_empty_groups
        .iter()
        .copied()
        .filter(|id| !ends.contains_key(id))
        .collect();
    let pending_cut = !needs_cut_groups.is_empty();
    (blocked_cut, stalled_groups, pending_cut)
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::native::Position;
    use uuid::Uuid;

    fn pos(idx: u64) -> (Position, u64) {
        (
            Position {
                group: Uuid::from_u128(4),
                index: idx,
                term: 1,
            },
            idx,
        )
    }

    #[test]
    fn classify_prefix_detects_partial_shard_stall_and_blocked_cut() {
        // Shard 2 blocked at Catalog/overflow (empty marks, needs_cut=true) while shard 4 advances:
        // MUST report blocked_cut=true so shard 4 cannot starve shard 2's full cut.
        let (blocked, stalled, pending) = classify_prefix(
            &BTreeSet::from([4]),
            &BTreeSet::from([2]),
            &BTreeMap::from([(4, pos(10))]),
        );
        assert!(blocked);
        assert!(stalled.is_empty());
        assert!(pending);

        // Shards 2 & 3 stalled at mark 0 (non-empty, omitted from ends) while shard 4 advances:
        // MUST report stalled_groups={2, 3} so publish_worker preserves their stall timer.
        let (blocked, stalled, pending) = classify_prefix(
            &BTreeSet::from([2, 3, 4]),
            &BTreeSet::new(),
            &BTreeMap::from([(4, pos(11))]),
        );
        assert!(!blocked);
        assert_eq!(stalled, BTreeSet::from([2, 3]));
        assert!(!pending);

        // Shard 2 has trailing Catalog after a Local prefix and DOES advance in ends:
        // allows draining the safe prefix immediately while flagging pending_cut=true.
        let (blocked, stalled, pending) = classify_prefix(
            &BTreeSet::from([2, 4]),
            &BTreeSet::from([2]),
            &BTreeMap::from([(2, pos(5)), (4, pos(12))]),
        );
        assert!(!blocked);
        assert!(stalled.is_empty());
        assert!(pending);
    }

    #[test]
    fn position_covered_enforces_strict_delta_full_cut_and_identity_invariants() {
        let id = simpledb_common::native::Identity {
            cluster_uuid: uuid::Uuid::from_u128(11),
            generation: 1,
        };
        let g = uuid::Uuid::from_u128(22);
        let at = Position {
            group: g,
            index: 15,
            term: 2,
        };
        let delta = Published {
            strict_delta: true,
            identity: id,
            sequence: 3,
            round: 0,
            manifest: [9; 32],
            through: BTreeMap::from([(g, 15)]),
        };
        assert!(position_covered(id, at, 1, &delta));
        assert!(!position_covered(id, at, 2, &delta));

        let mut below = delta.clone();
        below.through.insert(g, 14);
        assert!(!position_covered(id, at, 1, &below));

        let mut zero_manifest = delta.clone();
        zero_manifest.manifest = [0; 32];
        assert!(!position_covered(id, at, 1, &zero_manifest));

        let mut wrong_id = delta.clone();
        wrong_id.identity.generation = 2;
        assert!(!position_covered(id, at, 1, &wrong_id));

        let full_cut = Published {
            strict_delta: false,
            round: 1,
            ..delta
        };
        assert!(position_covered(id, at, 1, &full_cut));
        assert!(!position_covered(id, at, 2, &full_cut));
    }
}
