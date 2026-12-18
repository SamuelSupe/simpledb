//! Phase 2.2: Single-port Multi-LS Shared Log Service.
use super::journal::Journal;
use super::{MAX_FRAME, Reply, Request, STREAM, VolumeId, VoterProof, encode, read_body_budgeted, read_len};
use crate::prelude::*;
use serde::{Deserialize, Serialize};
use simpledb_common::fnv1a_64;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_rustls::TlsAcceptor;

pub const DEFAULT_MULTI_LS_SHARDS: usize = 8;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MultiLsOp { Voter(Request), DeleteLs, ListLs, InspectLs, RetireLs { retired_epoch: u64, min_archived_seq: u64 } }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultiLsRequest { pub ls_id: String, pub op: MultiLsOp }
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MultiLsReply { Voter(Reply), Deleted(bool), LsList(Vec<String>), Error(String), Inspected { volume: VolumeId, proof: VoterProof } }

fn sanitize_ls_id(ls_id: &str) -> io::Result<String> {
    if ls_id.is_empty() || ls_id.len() > 128 || !ls_id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')) || ls_id == "." || ls_id == ".." || ls_id.contains("..") {
        return Err(inv("invalid ls_id"));
    }
    Ok(ls_id.to_owned())
}

struct ShardJob { ls_id: String, op: MultiLsOp, verified: bool, done: oneshot::Sender<MultiLsReply> }
#[derive(Default)]
struct Shards {
    senders: Vec<mpsc::Sender<ShardJob>>,
    workers: Vec<std::thread::JoinHandle<()>>,
}

impl Drop for Shards {
    fn drop(&mut self) {
        // Closing every queue lets the workers drain accepted requests and
        // release their journal locks before this directory can be reopened.
        self.senders.clear();
        for worker in self.workers.drain(..) {
            if worker.join().is_err() {
                tracing::error!("multi-LS journal worker panicked");
            }
        }
    }
}

#[derive(Clone)]
pub struct MultiLsLogService { shards: Arc<Shards> }

impl MultiLsLogService {
    pub fn open(directory: &Path, shard_count: usize) -> io::Result<Self> {
        Self::open_with_quarantine(directory, shard_count, false)
    }
    /// M0.3: When `quarantine_read_only == true`, this voter refuses all Prepare/Append/Delete
    /// requests so restored/cloned snapshots can only be inspected safely offline.
    pub fn open_with_quarantine(directory: &Path, shard_count: usize, quarantine_read_only: bool) -> io::Result<Self> {
        let count = shard_count.clamp(1, 64); let root = directory.join("ls_shards");
        std::fs::create_dir_all(&root)?;
        if let Ok(df) = std::fs::File::open(directory) { let _ = df.sync_all(); }
        let meta_path = root.join("shards.meta"); if meta_path.exists() {
            let raw = std::fs::read_to_string(&meta_path)?;
            let persisted: usize = raw.trim().parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("corrupt multi-ls shards.meta: '{raw}'")))?;
            if persisted != count {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("multi-ls shard_count mismatch: configured {count} != persisted {persisted} in {}", meta_path.display())));
            }
        } else {
            let tmp = root.join("shards.meta.tmp"); let mut f = std::fs::File::create(&tmp)?;
            std::io::Write::write_all(&mut f, format!("{count}\n").as_bytes())?; f.sync_all()?;
            std::fs::rename(&tmp, &meta_path)?; if let Ok(df) = std::fs::File::open(&root) { let _ = df.sync_all(); }
        }
        let mut shards = Shards::default(); for idx in 0..count {
            let sdir = root.join(format!("shard_{idx:02}"));
            let created = !sdir.exists();
            std::fs::create_dir_all(&sdir)?;
            if created && let Ok(rf) = std::fs::File::open(&root) { let _ = rf.sync_all(); }
            let (tx, mut rx) = mpsc::channel::<ShardJob>(256);
            let worker = std::thread::Builder::new().name(format!("multi-ls-log-{idx}")).spawn(move || {
                let mut journals: HashMap<String, Journal> = HashMap::new();
                let mut batch: Vec<ShardJob> = Vec::with_capacity(32);
                while let Some(first) = rx.blocking_recv() {
                    batch.push(first);
                    while batch.len() < 32 {
                        match rx.try_recv() {
                            Ok(next) => batch.push(next),
                            Err(_) => break,
                        }
                    }
                    Self::exec_batch_on_shard(&sdir, &mut journals, &mut batch, quarantine_read_only);
                }
            }).map_err(io::Error::other)?;
            shards.senders.push(tx);
            shards.workers.push(worker);
        }
        Ok(Self { shards: Arc::new(shards) })
    }
    #[inline] fn shard_idx(&self, ls_id: &str) -> usize { (fnv1a_64(ls_id.as_bytes()) as usize) % self.shard_count() }
    pub fn shard_count(&self) -> usize { self.shards.senders.len() }
    fn ensure_journal<'a>(sdir: &Path, journals: &'a mut HashMap<String, Journal>, ls_id: &str) -> Result<&'a mut Journal, String> {
        if !journals.contains_key(ls_id) {
            let j = Journal::open(&sdir.join(ls_id)).map_err(|e| format!("open LS '{ls_id}': {e}"))?;
            journals.insert(ls_id.to_owned(), j);
        }
        Ok(journals.get_mut(ls_id).unwrap())
    }
    fn exec_batch_on_shard(sdir: &Path, journals: &mut HashMap<String, Journal>, batch: &mut Vec<ShardJob>, quarantine: bool) {
        // Coalesce consecutive Voter(Append) jobs targeting the same `ls_id` into one
        // `execute_batch_verified` call (single fdatasync instead of N fdatasyncs).
        let mut jobs = batch.drain(..).peekable();
        while let Some(job) = jobs.next() {
            if !quarantine && matches!(job.op, MultiLsOp::Voter(Request::Append { .. })) {
                let ls_id = job.ls_id.clone();
                let mut group = vec![job];
                while let Some(next) = jobs.peek() {
                    if next.ls_id == ls_id && matches!(next.op, MultiLsOp::Voter(Request::Append { .. })) {
                        group.push(jobs.next().unwrap());
                    } else { break; }
                }
                let contiguous = group.len() > 1 && group.windows(2).all(|w| matches!((&w[0].op, &w[1].op), (MultiLsOp::Voter(a), MultiLsOp::Voter(b)) if b.follows(a)));
                if contiguous {
                    match Self::ensure_journal(sdir, journals, &ls_id) {
                        Err(msg) => { for g in group { let _ = g.done.send(MultiLsReply::Error(msg.clone())); } }
                        Ok(j) => {
                            let reqs: Vec<(&Request, bool)> = group.iter().map(|g| match &g.op { MultiLsOp::Voter(r) => (r, g.verified), _ => unreachable!() }).collect();
                            match j.execute_batch_verified_per_req(reqs) {
                                Ok(replies) => {
                                    let tail_err = replies.last().cloned().unwrap_or(Reply::Rejected);
                                    for (i, g) in group.into_iter().enumerate() {
                                        let _ = g.done.send(MultiLsReply::Voter(replies.get(i).cloned().unwrap_or_else(|| tail_err.clone())));
                                    }
                                }
                                Err(e) => {
                                    journals.remove(&ls_id);
                                    let msg = format!("exec LS '{ls_id}': {e}");
                                    for g in group { let _ = g.done.send(MultiLsReply::Error(msg.clone())); }
                                }
                            }
                        }
                    }
                    continue;
                }
                for g in group { let _ = g.done.send(Self::exec_on_shard(sdir, journals, g.ls_id, g.op, g.verified, quarantine)); }
            } else {
                let _ = job.done.send(Self::exec_on_shard(sdir, journals, job.ls_id, job.op, job.verified, quarantine));
            }
        }
    }
    fn exec_on_shard(sdir: &Path, journals: &mut HashMap<String, Journal>, ls_id: String, op: MultiLsOp, verified: bool, quarantine: bool) -> MultiLsReply {
        match op {
            MultiLsOp::DeleteLs => {
                // R1.5: Disable unprotected DeleteLs on wire protocol; callers MUST use RetireLs
                // with verified `(retired_epoch, min_archived_seq)` to prevent deleting live WALs.
                MultiLsReply::Error("unsafe DeleteLs is disabled; use RetireLs with retired_epoch and min_archived_seq".into())
            }
            MultiLsOp::RetireLs { retired_epoch, min_archived_seq } => {
                if quarantine { return MultiLsReply::Error("quarantine voter is read-only".into()); }
                let dir = sdir.join(&ls_id);
                if !journals.contains_key(&ls_id) && !dir.exists() { return MultiLsReply::Deleted(false); }
                let j = match Self::ensure_journal(sdir, journals, &ls_id) { Ok(j) => j, Err(m) => return MultiLsReply::Error(m) };
                if !j.can_retire(retired_epoch, min_archived_seq) {
                    let (_, p) = j.inspect();
                    return MultiLsReply::Error(format!(
                        "cannot retire active LS '{ls_id}': promised={} > retired_epoch={retired_epoch} or max_seq={} > min_archived_seq={min_archived_seq}",
                        p.prev_promised, p.max_seq
                    ));
                }
                journals.remove(&ls_id);
                if dir.exists() && let Err(e) = std::fs::remove_dir_all(&dir) {
                    return MultiLsReply::Error(format!("remove retired LS '{ls_id}': {e}"));
                }
                MultiLsReply::Deleted(true)
            }
            MultiLsOp::InspectLs => {
                let dir = sdir.join(&ls_id);
                if !journals.contains_key(&ls_id) && !dir.exists() {
                    return MultiLsReply::Error(format!("LS '{ls_id}' does not exist"));
                }
                let j = match Self::ensure_journal(sdir, journals, &ls_id) { Ok(j) => j, Err(m) => return MultiLsReply::Error(m) };
                let (volume, proof) = j.inspect();
                MultiLsReply::Inspected { volume, proof }
            }
            MultiLsOp::ListLs => {
                let mut names: Vec<String> = journals.keys().cloned().collect(); if let Ok(rd) = std::fs::read_dir(sdir) {
                    for ent in rd.flatten() {
                        if ent.path().is_dir() && let Some(n) = ent.file_name().to_str() && !names.iter().any(|x| x == n) { names.push(n.to_owned()); }
                    }
                }
                names.sort(); MultiLsReply::LsList(names)
            }
            MultiLsOp::Voter(ref req) => {
                if quarantine { return MultiLsReply::Voter(Reply::Rejected); }
                let j = match Self::ensure_journal(sdir, journals, &ls_id) { Ok(j) => j, Err(m) => return MultiLsReply::Error(m) };
                match j.execute_batch_verified(std::iter::once((req, verified))) {
                    Ok(rep) => MultiLsReply::Voter(rep), Err(e) => { journals.remove(&ls_id); MultiLsReply::Error(format!("exec LS '{ls_id}': {e}")) }
                }
            }
        }
    }
    pub async fn submit(&self, req: MultiLsRequest) -> oneshot::Receiver<MultiLsReply> {
        let (done, rx) = oneshot::channel();
        if matches!(req.op, MultiLsOp::ListLs) {
            let svc = self.clone();
            tokio::spawn(async move {
                let mut all = Vec::new();
                for tx in &svc.shards.senders {
                    let (d, r) = oneshot::channel();
                    if tx.send(ShardJob { ls_id: String::new(), op: MultiLsOp::ListLs, verified: true, done: d }).await.is_ok()
                        && let Ok(MultiLsReply::LsList(list)) = r.await
                    { all.extend(list); }
                }
                drop(svc);
                all.sort(); all.dedup();
                let _ = done.send(MultiLsReply::LsList(all));
            });
            return rx;
        }
        let ls_id = match sanitize_ls_id(&req.ls_id) {
            Ok(id) => id,
            Err(e) => { let _ = done.send(MultiLsReply::Error(e.to_string())); return rx; }
        };
        let verified = match &req.op { MultiLsOp::Voter(r @ Request::Append { .. }) => r.preverify_entries(), _ => true };
        if self.shards.senders[self.shard_idx(&ls_id)].send(ShardJob { ls_id, op: req.op, verified, done }).await.is_err() {
            let (d2, r2) = oneshot::channel();
            let _ = d2.send(MultiLsReply::Error("shard writer closed".into()));
            return r2;
        }
        rx
    }
    pub async fn execute(&self, req: MultiLsRequest) -> MultiLsReply {
        self.submit(req).await.await.unwrap_or_else(|_| MultiLsReply::Error("shard sync failed".into()))
    }
}

pub async fn serve_multi_ls(addr: SocketAddr, directory: &Path, shard_count: usize, tls: TlsAcceptor) -> io::Result<()> {
    serve_multi_ls_with_quarantine(addr, directory, shard_count, tls, false).await
}
pub async fn serve_multi_ls_with_quarantine(addr: SocketAddr, directory: &Path, shard_count: usize, tls: TlsAcceptor, quarantine_read_only: bool) -> io::Result<()> {
    let svc = MultiLsLogService::open_with_quarantine(directory, shard_count, quarantine_read_only)?; let listener = TcpListener::bind(addr).await?;
    let mut cfg = (**tls.config()).clone(); cfg.alpn_protocols = vec![STREAM.to_vec()];
    let tls = TlsAcceptor::from(Arc::new(cfg)); let (budget, conns) = (Arc::new(Semaphore::new(MAX_FRAME * 2)), Arc::new(Semaphore::new(4096)));
    tracing::info!(%addr, shards = svc.shard_count(), "Multi-LS Shared Log Service listening"); loop {
        let (tcp, peer) = match listener.accept().await {
            Ok(conn) => conn, Err(e) => { tracing::warn!("multi-ls log accept error: {e}"); tokio::time::sleep(ms(50)).await; continue; }
        }; let permit = ok_or!(conns.clone().try_acquire_owned() => continue);
        let (svc, tls, budget) = (svc.clone(), tls.clone(), budget.clone()); tokio::spawn(async move {
            let _p = permit; let res: io::Result<()> = async {
                tcp.set_nodelay(true)?; let s = tokio::time::timeout(Duration::from_secs(5), tls.accept(tcp)).await??;
                let (mut rd, mut wr) = tokio::io::split(s);
                // Phase F3 + Step 1b: Submit pipelined requests directly to shard writers as they
                // arrive so contiguous appends coalesce into 1 fdatasync while multiplexed DataNode
                // lanes can keep up to 32 concurrent frames in flight per shared TLS connection.
                let (pend_tx, mut pend_rx) = mpsc::channel::<(oneshot::Receiver<MultiLsReply>, tokio::sync::OwnedSemaphorePermit)>(32);
                let reader = async {
                    while let Ok(slot) = pend_tx.reserve().await {
                        let n = tokio::time::timeout(Duration::from_secs(60), read_len(&mut rd)).await??;
                        let (req, mem) = tokio::time::timeout(Duration::from_secs(60), read_body_budgeted(&mut rd, n, &budget)).await??;
                        let reply_rx = svc.submit(req).await;
                        slot.send((reply_rx, mem));
                    }
                    Ok::<_, io::Error>(())
                };
                let responder = async {
                    while let Some((reply_rx, _mem)) = pend_rx.recv().await {
                        let rep = reply_rx.await.unwrap_or_else(|_| MultiLsReply::Error("shard sync failed".into()));
                        let close = matches!(rep, MultiLsReply::Voter(Reply::Gap | Reply::Rejected));
                        let enc = encode(&rep)?;
                        tokio::time::timeout(Duration::from_secs(5), wr.write_all(&enc)).await??;
                        if close { break; }
                    }
                    Ok::<_, io::Error>(())
                };
                tokio::select! { r = reader => r, r = responder => r }
            }.await; when!(let Err(error) = res => tracing::debug!(%peer, %error, "multi-ls log session ended"));
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{TxnWalRecord, WalSegment, WriteOp};
    #[tokio::test]
    async fn phase2_multi_ls_log_service_scales_beyond_32_dynamic_streams() {
        let dir = tempfile::tempdir().unwrap(); let svc = MultiLsLogService::open(dir.path(), 4).unwrap();
        assert_eq!(svc.shard_count(), 4); for idx in 0..48u64 {
            let ls_id = format!("ls-{idx:03}");
            let volume = match svc.execute(MultiLsRequest { ls_id: ls_id.clone(), op: MultiLsOp::Voter(Request::Prepare { scope: format!("scope-{ls_id}"), epoch: 1, previous: 0, after: 0, expected: None }) }).await {
                MultiLsReply::Voter(Reply::Promised { volume, tail, .. }) => { assert!(tail.is_empty()); volume }
                other => panic!("unexpected prepare reply for {ls_id}: {other:?}"),
            };
            let enc = WalSegment { writer_epoch: 1, wal_seq: 1, min_ts: 1, max_ts: 1, records: vec![TxnWalRecord { commit_ts: 1, tenant_id: 1, ops: vec![WriteOp::put(B::from(format!("k-{idx}")), B::from_static(b"v"))] }], ..Default::default() }.encode().unwrap();
            assert_eq!(svc.execute(MultiLsRequest { ls_id, op: MultiLsOp::Voter(Request::Append { epoch: 1, volume, indexed: 0, first: 1, entries: vec![enc] }) }).await, MultiLsReply::Voter(Reply::Synced(1)));
        }
        match svc.execute(MultiLsRequest { ls_id: String::new(), op: MultiLsOp::ListLs }).await {
            MultiLsReply::LsList(v) => assert_eq!(v.len(), 48), other => panic!("expected LsList, got {other:?}"),
        }
        assert!(matches!(svc.execute(MultiLsRequest { ls_id: "ls-007".into(), op: MultiLsOp::DeleteLs }).await, MultiLsReply::Error(_)));
        assert_eq!(svc.execute(MultiLsRequest { ls_id: "ls-007".into(), op: MultiLsOp::RetireLs { retired_epoch: 1, min_archived_seq: 1 } }).await, MultiLsReply::Deleted(true));
        match svc.execute(MultiLsRequest { ls_id: String::new(), op: MultiLsOp::ListLs }).await {
            MultiLsReply::LsList(v) => { assert_eq!(v.len(), 47); assert!(!v.contains(&"ls-007".to_string())); }
            other => panic!("expected LsList after delete, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn phase_f3a_multi_ls_voter_contiguous_batch_and_partial_error() {
        let dir = tempfile::tempdir().unwrap();
        let svc = MultiLsLogService::open(dir.path(), 1).unwrap();
        let ls_id = "ls-batch".to_string();
        let volume = match svc.execute(MultiLsRequest {
            ls_id: ls_id.clone(),
            op: MultiLsOp::Voter(Request::Prepare { scope: "scope-batch".into(), epoch: 1, previous: 0, after: 0, expected: None }),
        }).await {
            MultiLsReply::Voter(Reply::Promised { volume, tail, .. }) => { assert!(tail.is_empty()); volume }
            other => panic!("unexpected prepare reply: {other:?}"),
        };
        let mk_seg = |epoch: u64, seq: u64| WalSegment {
            writer_epoch: epoch, wal_seq: seq, min_ts: seq, max_ts: seq,
            records: vec![TxnWalRecord { commit_ts: seq, tenant_id: 1, ops: vec![WriteOp::put(B::from(format!("k-{seq}")), B::from_static(b"v"))] }],
            ..Default::default()
        }.encode().unwrap();
        // Submit 3 contiguous ascending appends pipelined into the same shard writer.
        let r1 = svc.submit(MultiLsRequest { ls_id: ls_id.clone(), op: MultiLsOp::Voter(Request::Append { epoch: 1, volume, indexed: 0, first: 1, entries: vec![mk_seg(1, 1)] }) }).await;
        let r2 = svc.submit(MultiLsRequest { ls_id: ls_id.clone(), op: MultiLsOp::Voter(Request::Append { epoch: 1, volume, indexed: 0, first: 2, entries: vec![mk_seg(1, 2)] }) }).await;
        let r3 = svc.submit(MultiLsRequest { ls_id: ls_id.clone(), op: MultiLsOp::Voter(Request::Append { epoch: 1, volume, indexed: 0, first: 3, entries: vec![mk_seg(1, 3)] }) }).await;
        assert_eq!(r1.await.unwrap(), MultiLsReply::Voter(Reply::Synced(1)));
        assert_eq!(r2.await.unwrap(), MultiLsReply::Voter(Reply::Synced(2)));
        assert_eq!(r3.await.unwrap(), MultiLsReply::Voter(Reply::Synced(3)));
        // Submit a valid append (seq=4) followed immediately by a stale-epoch append (epoch=0) and a gap append (first=99):
        // seq=4 MUST still receive `Synced(4)` (persisted prefix never misreported as failed), while invalid ones get Rejected/Gap.
        let r4 = svc.submit(MultiLsRequest { ls_id: ls_id.clone(), op: MultiLsOp::Voter(Request::Append { epoch: 1, volume, indexed: 0, first: 4, entries: vec![mk_seg(1, 4)] }) }).await;
        let r_bad = svc.submit(MultiLsRequest { ls_id: ls_id.clone(), op: MultiLsOp::Voter(Request::Append { epoch: 0, volume, indexed: 0, first: 5, entries: vec![mk_seg(1, 5)] }) }).await;
        let r_gap = svc.submit(MultiLsRequest { ls_id, op: MultiLsOp::Voter(Request::Append { epoch: 1, volume, indexed: 0, first: 99, entries: vec![mk_seg(1, 99)] }) }).await;
        assert_eq!(r4.await.unwrap(), MultiLsReply::Voter(Reply::Synced(4)));
        assert_eq!(r_bad.await.unwrap(), MultiLsReply::Voter(Reply::Rejected));
        assert_eq!(r_gap.await.unwrap(), MultiLsReply::Voter(Reply::Gap));
    }

    /// M0.3: Verify snapshot rollback detection (in-place + cloned disk binding), quarantine read-only
    /// mode, and safe `RetireLs` guard blocking premature deletion of active unarchived streams.
    #[tokio::test]
    async fn m0_3_voter_snapshot_rollback_disk_binding_quarantine_and_safe_retire() {
        use super::super::VolumeAnchor;
        let dir = tempfile::tempdir().unwrap();
        let ls_id = "ls-rollback";
        let mk_seg = |epoch: u64, seq: u64| WalSegment {
            writer_epoch: epoch, wal_seq: seq, min_ts: seq, max_ts: seq,
            records: vec![TxnWalRecord { commit_ts: seq, tenant_id: 1, ops: vec![WriteOp::put(B::from(format!("k-{seq}")), B::from_static(b"X"))] }],
            ..Default::default()
        }.encode().unwrap();

        // 1. Open voter, Prepare epoch=1, take pre-append snapshot, then Append seq=1.
        let svc = MultiLsLogService::open(dir.path(), 1).unwrap();
        let (vol, initial_proof) = match svc.execute(MultiLsRequest {
            ls_id: ls_id.into(),
            op: MultiLsOp::Voter(Request::Prepare { scope: "scope-rb".into(), epoch: 1, previous: 0, after: 0, expected: None }),
        }).await {
            MultiLsReply::Voter(Reply::Promised { volume, proof, .. }) => (volume, proof),
            other => panic!("unexpected prepare reply: {other:?}"),
        };
        let journal_dir = dir.path().join("ls_shards").join("shard_00").join(ls_id);
        let pre_append_snapshot = std::fs::read(journal_dir.join("journal")).unwrap();
        assert_eq!(
            svc.execute(MultiLsRequest {
                ls_id: ls_id.into(),
                op: MultiLsOp::Voter(Request::Append { epoch: 1, volume: vol, indexed: 0, first: 1, entries: vec![mk_seg(1, 1)] }),
            }).await,
            MultiLsReply::Voter(Reply::Synced(1))
        );
        let post_proof = match svc.execute(MultiLsRequest { ls_id: ls_id.into(), op: MultiLsOp::InspectLs }).await {
            MultiLsReply::Inspected { volume, proof } => { assert_eq!(volume, vol); proof }
            other => panic!("unexpected inspect reply: {other:?}"),
        };
        assert_eq!(post_proof.max_seq, 1);
        assert_eq!(post_proof.disk_binding, initial_proof.disk_binding);
        assert_ne!(post_proof.disk_binding, 0);

        // Safe RetireLs MUST refuse while active (retired_epoch < promised or min_archived_seq < max_seq).
        assert!(matches!(
            svc.execute(MultiLsRequest { ls_id: ls_id.into(), op: MultiLsOp::RetireLs { retired_epoch: 1, min_archived_seq: 0 } }).await,
            MultiLsReply::Error(_)
        ));
        drop(svc);

        // Build anchored high-water record persisted externally in etcd at seq=1.
        let anchor = VolumeAnchor {
            volume_id: vol,
            disk_binding: post_proof.disk_binding,
            min_promised_epoch: 1,
            min_synced_seq: 1,
            min_indexed_seq: 0,
        };

        // 2a. Clone snapshot into a brand-new directory (simulating EBS/VM snapshot restore to a new disk):
        //     `disk_binding` MUST differ and fail external anchor verification!
        let clone_dir = tempfile::tempdir().unwrap();
        std::fs::write(clone_dir.path().join("journal"), &pre_append_snapshot).unwrap();
        let cloned_j = Journal::open(clone_dir.path()).unwrap();
        let clone_err = cloned_j.verify_external_anchor(&anchor).unwrap_err();
        assert!(clone_err.to_string().contains("disk binding mismatch"), "expected disk binding mismatch, got: {clone_err}");
        drop(cloned_j);

        // 2b. In-place rollback of `journal` inside the exact same directory (review.md §4.1 scenario):
        //     Same VolumeId AND same disk_binding, but `max_seq=0 < min_synced_seq=1` MUST be caught!
        std::fs::write(journal_dir.join("journal"), &pre_append_snapshot).unwrap();
        let rolled_j = Journal::open(&journal_dir).unwrap();
        let rb_err = rolled_j.verify_external_anchor(&anchor).unwrap_err();
        assert!(rb_err.to_string().contains("rollback detected"), "expected rollback detected, got: {rb_err}");
        drop(rolled_j);

        // 3. Quarantine read-only mode refuses Prepare/Append/DeleteLs/RetireLs while allowing InspectLs & ListLs.
        let qsvc = MultiLsLogService::open_with_quarantine(dir.path(), 1, true).unwrap();
        assert_eq!(
            qsvc.execute(MultiLsRequest {
                ls_id: ls_id.into(),
                op: MultiLsOp::Voter(Request::Prepare { scope: "scope-rb".into(), epoch: 2, previous: 1, after: 0, expected: Some(vol) }),
            }).await,
            MultiLsReply::Voter(Reply::Rejected)
        );
        assert!(matches!(qsvc.execute(MultiLsRequest { ls_id: ls_id.into(), op: MultiLsOp::DeleteLs }).await, MultiLsReply::Error(_)));
        assert!(matches!(qsvc.execute(MultiLsRequest { ls_id: ls_id.into(), op: MultiLsOp::InspectLs }).await, MultiLsReply::Inspected { volume, .. } if volume == vol));
        drop(qsvc);

        // 4. Normal RetireLs succeeds once retired_epoch >= promised && min_archived_seq >= max_seq.
        let svc2 = MultiLsLogService::open(dir.path(), 1).unwrap();
        assert_eq!(
            svc2.execute(MultiLsRequest { ls_id: ls_id.into(), op: MultiLsOp::RetireLs { retired_epoch: 1, min_archived_seq: 1 } }).await,
            MultiLsReply::Deleted(true)
        );
    }
}
