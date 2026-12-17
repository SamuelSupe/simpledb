//! Choose one strictly improving handoff only after all permanent replicas
//! are available. Primary counts take precedence over placement preferences.
use super::{
    ManagedClusterSpec, ManagedInitState, ManagedOpKind, ManagedReconcileAction, ReconcileInput,
};
use std::collections::BTreeMap;

fn score(counts: &BTreeMap<&str, usize>, off_preferred: usize) -> (usize, usize, usize) {
    let max = counts.values().max().copied().unwrap_or(0);
    let min = counts.values().min().copied().unwrap_or(0);
    (max, max - min, off_preferred)
}

pub(super) fn next_handoff(
    spec: &ManagedClusterSpec,
    input: &ReconcileInput,
) -> Option<ManagedReconcileAction> {
    let mut counts = BTreeMap::new();
    for node in &spec.nodes {
        let id = &node.id;
        if input.live_nodes.get(id)?.maintenance
            || input
                .now_ms
                .saturating_sub(*input.node_online_since_ms.get(id)?)
                < spec.balance.stable_ms
        {
            return None;
        }
        counts.insert(id.as_str(), 0);
    }
    let mut candidates = Vec::new();
    let mut off_preferred = 0;
    for stream in &spec.streams {
        let ls = &stream.id;
        let pl = input.placements.get(ls)?;
        let (from, durable) = input.leaders.get(ls)?;
        if pl.init_state != ManagedInitState::Ready
            || pl.permanent_members != stream.members
            || !pl.temp_members.is_empty()
            || !pl.eligible_temp_members.is_empty()
            || !stream.members.contains(from)
        {
            return None;
        }
        let to = stream.members.iter().find(|id| *id != from)?;
        let standby = (ls.clone(), to.clone());
        let (healthy, applied) = input.member_health.get(&standby)?;
        if !healthy || applied < durable || input.member_offline_since_ms.contains_key(&standby) {
            return None;
        }
        *counts.get_mut(from.as_str())? += 1;
        off_preferred += usize::from(from != &stream.preferred_primary);
        if input.available_capacity.contains(to)
            && (pl.last_migration_unix_ms == 0
                || input.now_ms.saturating_sub(pl.last_migration_unix_ms)
                    >= spec.balance.cooldown_ms)
        {
            candidates.push((stream, from, to));
        }
    }
    let current = score(&counts, off_preferred);
    let mut best = None;
    for (stream, from, to) in candidates {
        *counts.get_mut(from.as_str())? -= 1;
        *counts.get_mut(to.as_str())? += 1;
        let next = score(
            &counts,
            off_preferred - usize::from(from != &stream.preferred_primary)
                + usize::from(to != &stream.preferred_primary),
        );
        *counts.get_mut(from.as_str())? += 1;
        *counts.get_mut(to.as_str())? -= 1;
        let candidate = (next, &stream.id, from, to);
        if next < current && best.is_none_or(|prev| candidate < prev) {
            best = Some(candidate);
        }
    }
    let (_, ls, from, to) = best?;
    Some(ManagedReconcileAction::StartHandoff {
        ls_id: ls.clone(),
        from_node_id: from.clone(),
        to_node_id: to.clone(),
        reason: ManagedOpKind::BalanceHandoff,
    })
}
