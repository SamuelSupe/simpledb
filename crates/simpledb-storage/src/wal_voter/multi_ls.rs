//! Phase 2.2: Single-port Multi-LS Shared Log Service.
use super::journal::Journal;
use super::{MAX_FRAME, Reply, Request, STREAM, encode, read_body_budgeted, read_len};
use crate::prelude::*;
use serde::{Deserialize, Serialize};
use simpledb_common::fnv1a_64;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_rustls::TlsAcceptor;

pub const DEFAULT_MULTI_LS_SHARDS: usize = 8;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MultiLsOp { Voter(Request), DeleteLs, ListLs }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultiLsRequest { pub ls_id: String, pub op: MultiLsOp }
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MultiLsReply { Voter(Reply), Deleted(bool), LsList(Vec<String>), Error(String) }

fn sanitize_ls_id(ls_id: &str) -> io::Result<String> {
    if ls_id.is_empty() || ls_id.len() > 128 || !ls_id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')) || ls_id == "." || ls_id == ".." || ls_id.contains("..") {
        return Err(inv("invalid ls_id"));
    }
    Ok(ls_id.to_owned())
}

struct ShardJob { ls_id: String, op: MultiLsOp, verified: bool, done: oneshot::Sender<MultiLsReply> }
#[derive(Clone)]
pub struct MultiLsLogService { shards: Arc<Vec<mpsc::Sender<ShardJob>>>, root: PathBuf }

impl MultiLsLogService {
    pub fn open(directory: &Path, shard_count: usize) -> io::Result<Self> {
        let count = shard_count.clamp(1, 64); let root = directory.join("ls_shards");
        std::fs::create_dir_all(&root)?; let meta_path = root.join("shards.meta"); if meta_path.exists() {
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
        let mut shards = Vec::with_capacity(count); for idx in 0..count {
            let sdir = root.join(format!("shard_{idx:02}")); std::fs::create_dir_all(&sdir)?;
            let (tx, mut rx) = mpsc::channel::<ShardJob>(256); std::thread::Builder::new().name(format!("multi-ls-log-{idx}")).spawn(move || {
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
                    Self::exec_batch_on_shard(&sdir, &mut journals, &mut batch);
                }
            }).map_err(io::Error::other)?; shards.push(tx);
        }
        Ok(Self { shards: Arc::new(shards), root })
    }
    #[inline] fn shard_idx(&self, ls_id: &str) -> usize { (fnv1a_64(ls_id.as_bytes()) as usize) % self.shards.len() }
    pub fn shard_count(&self) -> usize { self.shards.len() }
    #[allow(dead_code)] pub fn root(&self) -> &Path { &self.root }
    fn exec_batch_on_shard(sdir: &Path, journals: &mut HashMap<String, Journal>, batch: &mut Vec<ShardJob>) {
        // Coalesce consecutive Voter(Append) jobs targeting the same `ls_id` into one
        // `execute_batch_verified` call (single fdatasync instead of N fdatasyncs).
        let mut jobs = batch.drain(..).peekable();
        while let Some(job) = jobs.next() {
            if matches!(job.op, MultiLsOp::Voter(Request::Append { .. })) {
                let ls_id = job.ls_id.clone();
                let mut group = vec![job];
                while let Some(next) = jobs.peek() {
                    if next.ls_id == ls_id && matches!(next.op, MultiLsOp::Voter(Request::Append { .. })) {
                        group.push(jobs.next().unwrap());
                    } else {
                        break;
                    }
                }
                if group.len() > 1 {
                    if !journals.contains_key(&ls_id) {
                        match Journal::open(&sdir.join(&ls_id)) {
                            Ok(j) => { journals.insert(ls_id.clone(), j); }
                            Err(e) => {
                                let msg = format!("open LS '{ls_id}': {e}");
                                for g in group { let _ = g.done.send(MultiLsReply::Error(msg.clone())); }
                                continue;
                            }
                        }
                    }
                    // Phase F3: Check ascending append continuity (`next.follows(prev)` -> `b.follows(a)`)
                    // and return per-request replies so any persisted leading prefix is acknowledged
                    // accurately even when a later frame in the batch hits Gap/Rejected.
                    let contiguous = group.windows(2).all(|w| match (&w[0].op, &w[1].op) {
                        (MultiLsOp::Voter(a), MultiLsOp::Voter(b)) => b.follows(a),
                        _ => false,
                    });
                    if contiguous {
                        let reqs: Vec<(&Request, bool)> = group.iter().map(|g| match &g.op {
                            MultiLsOp::Voter(r) => (r, g.verified),
                            _ => unreachable!(),
                        }).collect();
                        match journals.get_mut(&ls_id).unwrap().execute_batch_verified_per_req(reqs) {
                            Ok(replies) => {
                                let tail_err = replies.last().cloned().unwrap_or(Reply::Rejected);
                                for (i, g) in group.into_iter().enumerate() {
                                    let rep = replies.get(i).cloned().unwrap_or_else(|| tail_err.clone());
                                    let _ = g.done.send(MultiLsReply::Voter(rep));
                                }
                                continue;
                            }
                            Err(e) => {
                                journals.remove(&ls_id);
                                let msg = format!("exec LS '{ls_id}': {e}");
                                for g in group { let _ = g.done.send(MultiLsReply::Error(msg.clone())); }
                                continue;
                            }
                        }
                    }
                    for g in group {
                        let _ = g.done.send(Self::exec_on_shard(sdir, journals, g.ls_id, g.op, g.verified));
                    }
                    continue;
                }
                let single = group.pop().unwrap();
                let _ = single.done.send(Self::exec_on_shard(sdir, journals, single.ls_id, single.op, single.verified));
            } else {
                let _ = job.done.send(Self::exec_on_shard(sdir, journals, job.ls_id, job.op, job.verified));
            }
        }
    }
    fn exec_on_shard(sdir: &Path, journals: &mut HashMap<String, Journal>, ls_id: String, op: MultiLsOp, verified: bool) -> MultiLsReply {
        match op {
            MultiLsOp::DeleteLs => {
                let existed = journals.remove(&ls_id).is_some(); let dir = sdir.join(&ls_id);
                let disk_existed = dir.exists(); if disk_existed { let _ = std::fs::remove_dir_all(&dir); }
                MultiLsReply::Deleted(existed || disk_existed)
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
                if !journals.contains_key(&ls_id) {
                    match Journal::open(&sdir.join(&ls_id)) {
                        Ok(j) => { journals.insert(ls_id.clone(), j); }
                        Err(e) => return MultiLsReply::Error(format!("open LS '{ls_id}': {e}")),
                    }
                }
                match journals.get_mut(&ls_id).unwrap().execute_batch_verified(std::iter::once((req, verified))) {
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
                for tx in svc.shards.iter() {
                    let (d, r) = oneshot::channel();
                    if tx.send(ShardJob { ls_id: String::new(), op: MultiLsOp::ListLs, verified: true, done: d }).await.is_ok()
                        && let Ok(MultiLsReply::LsList(list)) = r.await
                    { all.extend(list); }
                }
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
        if self.shards[self.shard_idx(&ls_id)].send(ShardJob { ls_id, op: req.op, verified, done }).await.is_err() {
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
    let svc = MultiLsLogService::open(directory, shard_count)?; let listener = TcpListener::bind(addr).await?;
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
                MultiLsReply::Voter(Reply::Promised { volume, tail }) => { assert!(tail.is_empty()); volume }
                other => panic!("unexpected prepare reply for {ls_id}: {other:?}"),
            };
            let enc = WalSegment { writer_epoch: 1, wal_seq: 1, min_ts: 1, max_ts: 1, records: vec![TxnWalRecord { commit_ts: 1, tenant_id: 1, ops: vec![WriteOp::put(B::from(format!("k-{idx}")), B::from_static(b"v"))] }], ..Default::default() }.encode().unwrap();
            assert_eq!(svc.execute(MultiLsRequest { ls_id, op: MultiLsOp::Voter(Request::Append { epoch: 1, volume, indexed: 0, first: 1, entries: vec![enc] }) }).await, MultiLsReply::Voter(Reply::Synced(1)));
        }
        match svc.execute(MultiLsRequest { ls_id: String::new(), op: MultiLsOp::ListLs }).await {
            MultiLsReply::LsList(v) => assert_eq!(v.len(), 48), other => panic!("expected LsList, got {other:?}"),
        }
        assert_eq!(svc.execute(MultiLsRequest { ls_id: "ls-007".into(), op: MultiLsOp::DeleteLs }).await, MultiLsReply::Deleted(true));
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
            MultiLsReply::Voter(Reply::Promised { volume, tail }) => { assert!(tail.is_empty()); volume }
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
}
