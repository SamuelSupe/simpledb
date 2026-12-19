//! Inspect only an already queued neighbour, before requesting Ready. No
//! lookahead across a tick, an election, a read context or a control event.
use super::*;

pub(super) enum First {
    Follower { leader: u64, term: u64, tail: u64 },
    Leader { term: u64, committed: u64 },
}
fn ordinary(m: &Message, leader: u64, term: u64, tail: u64) -> Option<u64> {
    if m.from != leader
        || leader == 0
        || m.term != term
        || m.reject
        || !m.get_context().is_empty()
        || m.has_snapshot()
        || m.request_snapshot != 0
    {
        return None;
    }
    match m.get_msg_type() {
        MessageType::MsgHeartbeat if m.get_entries().is_empty() && m.commit <= tail => Some(tail),
        MessageType::MsgAppend if m.index == tail => {
            let mut last = tail;
            for e in m.get_entries() {
                last = last.checked_add(1)?;
                if e.index != last || e.term != term || e.get_entry_type() != EntryType::EntryNormal
                {
                    return None;
                }
            }
            Some(last)
        }
        _ => None,
    }
}
impl Driver {
    fn plain_replication(&self) -> bool {
        let r = &self.node.raft;
        self.reads.is_empty()
            && r.lead_transferee.is_none()
            && !r.has_pending_conf()
            && r.prs().conf().to_conf_state().voters_outgoing.is_empty()
    }
    fn follower_tail(&self, m: &Message) -> Option<u64> {
        let r = &self.node.raft;
        let tail = ordinary(m, r.leader_id, r.term, r.raft_log.last_index())?;
        if m.get_msg_type() == MessageType::MsgAppend && !r.raft_log.match_term(m.index, m.log_term)
        {
            return None;
        }
        Some(tail)
    }
    pub(super) fn adjacent_start(&self, m: &Message) -> Option<First> {
        let r = &self.node.raft;
        if r.term != m.term || m.reject || !m.get_context().is_empty() || !self.plain_replication()
        {
            return None;
        }
        match r.state {
            StateRole::Follower if self.applied == r.raft_log.last_index() => {
                Some(First::Follower {
                    leader: r.leader_id,
                    term: r.term,
                    tail: self.follower_tail(m)?,
                })
            }
            StateRole::Leader
                if m.get_msg_type() == MessageType::MsgAppendResponse
                    && m.request_snapshot == 0
                    && m.index > r.raft_log.committed
                    && m.index <= r.raft_log.last_index()
                    && r.prs().get(m.from).is_some() =>
            {
                Some(First::Leader {
                    term: r.term,
                    committed: r.raft_log.committed,
                })
            }
            _ => None,
        }
    }
    pub(super) fn adjacent_end(&self, first: First, next: &Event) -> bool {
        let r = &self.node.raft;
        if !self.plain_replication() {
            return false;
        }
        match (first, next) {
            (First::Follower { leader, term, tail }, Event::Received(m, _)) => {
                r.state == StateRole::Follower
                    && r.leader_id == leader
                    && r.term == term
                    && r.raft_log.last_index() == tail
                    && self.follower_tail(m).is_some()
            }
            (First::Leader { term, committed }, Event::Proposals { guard: Some(g), .. }) => {
                !g.require_applied
                    && r.term == term
                    && r.raft_log.committed > committed
                    && g.allows(self)
            }
            _ => false,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn context_rejection_gaps_and_membership_end_a_pair() {
        let mut m = Message::default();
        m.from = 1;
        m.term = 5;
        m.index = 20;
        m.set_msg_type(MessageType::MsgHeartbeat);
        assert_eq!(ordinary(&m, 1, 5, 20), Some(20));
        m.set_context(vec![1].into());
        assert_eq!(ordinary(&m, 1, 5, 20), None);
        m.clear_context();
        m.set_msg_type(MessageType::MsgAppend);
        let mut e = Entry::default();
        e.index = 21;
        e.term = 5;
        m.mut_entries().push(e);
        assert_eq!(ordinary(&m, 1, 5, 20), Some(21));
        assert_eq!(ordinary(&m, 1, 5, 19), None);
        assert_eq!(ordinary(&m, 2, 5, 20), None);
        assert_eq!(ordinary(&m, 1, 4, 20), None);
        m.reject = true;
        assert_eq!(ordinary(&m, 1, 5, 20), None);
        m.reject = false;
        m.mut_entries()[0].set_entry_type(EntryType::EntryConfChangeV2);
        assert_eq!(ordinary(&m, 1, 5, 20), None);
    }
}
