use super::{Journal, JournalState, Reply, Request, State, append_record, record};
use crate::prelude::*;
use crate::wal_voter::{Job, decode_body};
use parking_lot::Mutex;
use std::{collections::{BTreeMap, BTreeSet}, fs::File, io::{self, Write}, path::Path};

#[cfg(test)]
mod tests;
pub(in crate::wal_voter) type SharedJournal = Journal<Streams>;
#[derive(Default, Clone, Copy, PartialEq, Debug)]
pub(in crate::wal_voter) struct Counters { pub syncs: u64, pub streams: u64, pub merged: u64 }
pub(in crate::wal_voter) struct Streams(BTreeMap<u16, State>);

impl Streams {
    fn apply_verified(&mut self, port: u16, req: &Request, verified: bool) -> io::Result<(Reply, bool)> {
        // Different virtual volumes on one device can never provide two votes
        // for the same Cell, even on first bootstrap with no pinned volume yet.
        if let Request::Prepare { scope, .. } = req && self.0.iter().any(|(&p, s)| p != port && &s.scope == scope)
        { return Ok((Reply::Rejected, false)); }
        let state = self.0.get_mut(&port).ok_or_else(|| inv("unknown WAL stream"))?; Ok(state.apply_record_verified(req, verified))
    }
    fn apply(&mut self, port: u16, req: &Request) -> io::Result<(Reply, bool)> { self.apply_verified(port, req, false) }
}

impl JournalState for Streams {
    const FORMAT: &'static [u8] = b"SMDBVOT3";
    fn write_checkpoint(&self, f: &mut File) -> io::Result<()> {
        f.write_all(&record(&(self.0.len() as u16))?)?; for (&port, state) in &self.0 { f.write_all(&record(&(port, state))?)?; }
        Ok(())
    }
    fn restore(&mut self, mut record: impl FnMut() -> io::Result<Vec<u8>>) -> io::Result<()> {
        let count: u16 = decode_body(&record()?)?; let mismatch = || inv("shared WAL listener ports differ from checkpoint");
        if usize::from(count) != self.0.len() { return Err(mismatch()); }
        let mut volumes = BTreeSet::new(); let mut scopes = BTreeSet::new(); for (&port, dst) in &mut self.0 {
            let (saved, state): (u16, State) = decode_body(&record()?)?; if port != saved { return Err(mismatch()); }
            if state.volume == 0 || !volumes.insert(state.volume) || (!state.scope.is_empty() && !scopes.insert(state.scope.clone()))
            { return Err(inv("invalid shared WAL stream identity")); }
            *dst = state;
        }
        Ok(())
    }
    fn replay(&mut self, raw: &[u8]) -> io::Result<Reply> { let (port, req): (u16, Request) = decode_body(raw)?; Ok(self.apply(port, &req)?.0) }
    fn rotation(&self, checkpoint_bytes: u64) -> u64 {
        // Full unindexed tails can together exceed the normal rotation size.
        // Leave room for new records after *every* checkpoint in that case.
        checkpoint_bytes + self.0.first_key_value().unwrap().1.rotation(0)
    }
}

impl SharedJournal {
    pub(in crate::wal_voter) fn open_shared(dir: &Path, ports: impl IntoIterator<Item = u16>) -> io::Result<Self> {
        let mut streams = BTreeMap::new(); for port in ports {
            if port == 0 || streams.insert(port, State::fresh()).is_some() { return Err(inv("shared WAL requires unique, nonzero listener ports")); }
        }
        if !(1..=32).contains(&streams.len()) { return Err(inv("shared WAL requires one to 32 listener ports")); }
        Self::load(dir, Streams(streams))
    }
    /// On any I/O error the caller must exit, dropping this journal. Nothing
    /// referencing the tentative prefix may escape before the shared sync.
    pub(in crate::wal_voter) fn execute_group(&mut self, jobs: &mut Vec<Job>, stats: &Mutex<Counters>) -> io::Result<()> {
        let mut data = Vec::new(); let mut changed = BTreeSet::new();
        let mut replies = Vec::with_capacity(jobs.len()); for (port, batch, done) in jobs.drain(..) {
            let mut reply = Reply::Rejected; for frame in batch {
                let (req, verified) = (frame.request, frame.verified); let mutated;
                (reply, mutated) = self.state.apply_verified(port, &req, verified)?;
                if let Reply::Promised { ref mut proof, .. } = reply { proof.disk_binding = self.disk_binding; }
                if matches!(reply, Reply::Gap | Reply::Rejected) { break; }
                if mutated { append_record(&mut data, &(port, req))?; changed.insert(port); }
            }
            replies.push((done, reply));
        }
        if !data.is_empty() {
            self.persist(data)?; let mut totals = stats.lock(); totals.syncs += 1; totals.streams += changed.len() as u64;
            totals.merged += u64::from(changed.len() > 1);
        }
        for (done, reply) in replies { let _ = done.send(reply); }
        Ok(())
    }
}
