use super::*;
use crate::coord::WalUploadBackend;
use futures::stream;
use std::future::Future;
type PRes<T> = Result<T, Cpe>;
type PreparedWal = (PendingWal, PRes<(B, Option<Wref>)>, Instant);
type CommitLoop = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

/// Under foreground pressure, combine small packs, but restore polling promptly when
/// the observed debt grows. A full pack with a remaining suffix never sleeps.
fn archive_delay(
    poll: Duration, phase: Duration, limit: u64, archived: u64,
    previous: u64, oldest_ms: u64, io_pct: u32,
) -> Duration {
    let coalesce = poll.saturating_mul(5).saturating_sub(phase);
    if archived == 0 || archived.saturating_mul(4) >= limit
        || u128::from(oldest_ms) >= poll.as_millis().saturating_mul(10)
        || (archived >= crate::wal_archive::PACK_ENTRIES as u64 / 2 && archived > previous)
    {
        return poll;
    }
    if archived >= 12 { coalesce }
    else if io_pct <= 50 { poll.saturating_mul(2) }
    else { poll }
}

pub(super) async fn retry<T, F: Future<Output = PRes<T>>>(inner: &PrimaryInner, max: u32, mut attempt: impl FnMut() -> F) -> PRes<T> {
    for r in 0..=max {
        if inner.check_unfenced().is_err() {
            return Err(Cpe::Other(E::WriterFenced));
        }
        match attempt().await {
            // R2.1: Never retry after a post-dispatch `CommitOutcomeUnknown`; retrying across
            // failover could hit a closed lease and wrongly downgrade an ambiguous commit
            // to retryable `WriterFenced` (`rejected`).
            Err(Cpe::Other(e)) if matches!(e, E::CommitOutcomeUnknown(_) | E::WriterFenced) => return Err(Cpe::Other(e)),
            Err(Cpe::Other(_)) if r < max => {
                tokio::time::sleep(ms(10 << r)).await;
            }
            res => return res,
        }
    }
    unreachable!()
}
def_fns! {
    async fn prepare(mut p: PendingWal, inner: &PrimaryInner, up: Option<&dyn WalUploadBackend>) -> PreparedWal {
        let bytes = p.2.take().map(Ok).unwrap_or_else(|| {
            let s = Instant::now(); let r = p.1.take().ok_or_else(|| int_err("missing unencoded WAL")).and_then(|seg| seg.encode());
            inner.commit_queue.record_encode(s); r.map_err(Cpe::Other)
        }); let started = Instant::now(); let data = match (bytes, up) {
            (Ok(b), Some(u)) => retry(inner, 4, || u.upload(&p.0, b.clone(), inner.writer_epoch)).await.map(|e| (b, Some(e))),
            (b, _) => b.map(|b| (b, None)),
        }; (p, data, started)
    }
    async fn finish(((wref, _, _, mid, sync_w, ack, permits), data, started): PreparedWal, inner: &PrimaryInner, up: Option<&dyn WalUploadBackend>) {
        let res = match data {
            Ok((bytes, uploaded)) => {
                let (ep, cfg) = (inner.writer_epoch, &inner.core.cfg); let r = if let Some(entry) = uploaded {
                    match up {
                        Some(u) => retry(inner, 4, || u.publish(&entry, ep)).await, None => Err(Cpe::Other(int_err("missing WAL upload backend"))),
                    }
                } else if cfg.replicated_wal && (cfg.wal_voters.is_none() || ack.is_none()) {
                    match inner.meta_backend.replicated_backend() {
                        Some(b) => {
                            let can_send = || inner.check_unfenced().is_ok();
                            retry(inner, 4, || b.replicate_guarded(&wref, bytes.clone(), ep, &can_send)).await
                        },
                        None => Err(Cpe::Other(int_err("missing replicated WAL backend"))),
                    }
                } else { retry(inner, 4, || inner.meta_backend.commit_wal_segment(&wref, bytes.clone(), ep)).await };
                r.and_then(|()| inner.check_unfenced().map(|()| bytes).map_err(|_| {
                    Cpe::Other(E::CommitOutcomeUnknown(format!("primary fenced after durable WAL persist at epoch {ep} seq {}", wref.wal_seq)))
                }))
            }
            Err(e) => Err(e),
        }; inner.commit_queue.record_persist(started, res.is_ok()); inner.update_io_pressure(); drop(permits);
        if let Err(ref err) = res {
            let reason = match err {
                Cpe::AlreadyExists => "wal_cas_rejected",
                Cpe::Other(E::CommitOutcomeUnknown(_)) => "wal_unknown",
                Cpe::Other(E::WriterFenced) if inner.fenced.load(ACQ) => "wal_already_fenced",
                Cpe::Other(E::WriterFenced) => "wal_writer_fenced",
                Cpe::Other(_) => "wal_persist_failed",
            };
            if ack.is_none() || matches!(err, Cpe::AlreadyExists | Cpe::Other(E::CommitOutcomeUnknown(_))) {
                let first = inner.fence_once(reason, Some(wref.wal_seq));
                tracing::error!(wal_seq = wref.wal_seq, epoch = inner.writer_epoch, reason, first,
                    elapsed_ms = started.elapsed().as_millis() as u64, pipelined = ack.is_none(), "WAL persist failed; fencing primary");
            }
        }
        if let Some(tx) = ack { when!(res.is_err() => inner.durable_notify.notify_waiters()); let _ = tx.send(res.map(|_| ())); return; }
        match res {
            Ok(bytes) => {
                let pub_start = Instant::now();
                inner.publish_durable_wal(wref.wal_seq, wref.max_ts, wref.commit_unix_ms, mid, bytes);
                inner.commit_queue.record_sync_confirmed(sync_w.into_iter().map(|(tx, ts)| usize::from(tx.send(Ok(ts)).is_ok())).sum());
                inner.commit_queue.record_post_quorum_publish(pub_start);
            }
            Err(err) => {
                fail_waiters(sync_w, &pick!(let Cpe::Other(e) = err => e ; E::WriterFenced));
            }
        }
    }
    pub(super) async fn prepare_worker(meta: Arc<dyn Mcb>) -> R<oneshot::Sender<CommitLoop>> {
        let ((ptx, prx), (stx, srx)) = (oneshot::channel(), oneshot::channel::<CommitLoop>());
        std::thread::Builder::new().name("simpledb-wal".into()).spawn(move || {
            match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Err(e) => _ = ptx.send(Err(sto(format!("WAL runtime: {e}")))), Ok(rt) => rt.block_on(async move {
                    let res = match meta.replicated_backend() { Some(b) => b.check_members().await, None => Err(sto("replicated WAL requires etcd full")) };
                    if ptx.send(res).is_ok() && let Ok(c) = srx.await { c.await; }
                }),
            }
        }).map_err(|e| sto(format!("start WAL worker: {e}")))?; prx.await.map_err(|_| int_err("WAL worker stopped before open"))??; Ok(stx)
    }
    pub(super) async fn run_archiver(weak: Weak<PrimaryInner>) {
        let (poll, phase, limit, isolate) = weak.upgrade().and_then(|i| match &i.core.cfg.coordinator {
            simpledb_common::config::CoordinatorConfig::Etcd(ec) => ec.managed.as_ref().map(|s| {
                let poll = ms(s.archive_pack_interval_ms);
                let phase = if s.pace_archive { ms(simpledb_common::fnv1a_64(ec.cell_id.as_bytes()) % s.archive_pack_interval_ms.max(1)) }
                    else { Duration::ZERO };
                (poll, phase, if s.pace_archive { s.max_pending_batches } else { 0 }, s.isolate_wal_io && s.pace_archive)
            }),
            _ => None,
        }).unwrap_or((ms(150), Duration::ZERO, 0, false));
        let mut previous = 0;
        let (coal, mut delay) = (poll.saturating_mul(5), poll.saturating_add(phase)); loop {
            tokio::time::sleep(delay).await; let inner = some_or!(weak.upgrade().filter(|i| !i.compaction_cancelled()) => break);
            let b = some_or!(inner.meta_backend.replicated_backend() => break); let s = Instant::now();
            delay = match b.archive(inner.writer_epoch).await {
                Ok(p) if p.remaining > 0 || (p.archived > 0 && s.elapsed() >= coal) => {
                    previous = p.archived as u64 + p.remaining as u64;
                    Duration::ZERO
                }
                Ok(p) if isolate => {
                    let next = archive_delay(poll, phase, limit, p.archived as u64, previous,
                        b.archive_backlog().1, inner.io_limiter.pressure_pct());
                    previous = p.archived as u64;
                    next
                }
                Ok(p) if limit > 0 && (p.archived as u64).saturating_mul(4) >= limit => poll,
                Ok(p) if p.archived >= 12 => coal.saturating_sub(phase),
                Ok(_) => poll, Err(E::WriterFenced) => { inner.fence_once("archive_cas_failed", None); break; }
                Err(e) => { tracing::warn!("WAL archive deferred: {e}"); ms(500) }
            };
        }
    }
    pub(super) async fn run_indexer(weak: Weak<PrimaryInner>) {
        // M0.3: Publish confirmed WAL prefixes and monotonic voter slot anchors every 50ms (or 16 batches)
        // when dirty to shrink the unanchored window, while emitting idle PITR barriers every 3s.
        let (mut next, mut pub_seq, batch) = (Instant::now(), 0u64, 16u64); let mut last_barrier = Instant::now();
        loop {
            tokio::time::sleep(ms(10)).await; let inner = some_or!(weak.upgrade().filter(|i| !i.compaction_cancelled()) => break);
            let b = some_or!(inner.meta_backend.replicated_backend() => break); let dur = inner.p(P_DUR_WAL);
            let dirty = dur > pub_seq; let now = Instant::now();
            if dirty { cont_if!(now < next && dur.saturating_sub(pub_seq) < batch); } else { cont_if!(now.duration_since(last_barrier) < Duration::from_secs(3)); }
            match b.publish_prefix(inner.writer_epoch, true).await {
                Ok(()) => { let done = Instant::now(); (pub_seq, next, last_barrier) = (dur, done + ms(50), done); }
                Err(E::WriterFenced) => { inner.fence_once("voter_index_failed", None); break; }
                Err(e) => { tracing::warn!(error = %e, "WAL index publication deferred"); tokio::time::sleep(ms(70)).await; }
            }
        }
    }
    pub(super) async fn run(inner: Arc<PrimaryInner>, mut rx: mpsc::Receiver<PersistJob>) {
    let mut fg = FenceGuard::new(inner.clone()); let lim = inner.core.cfg.wal_upload_concurrency;
    // BUG-96: never bypass replicated_wal / wal_voters via the parallel S3 uploader path.
    let up = (!inner.core.cfg.replicated_wal && lim > 1).then(|| inner.meta_backend.wal_upload_backend()).flatten();
    let inner = &*inner; if up.is_none() {
        while let Some(job) = rx.recv().await {
            match job {
                PersistJob::Wal(p) => finish(prepare(p, inner, None).await, inner, None).await, PersistJob::Drain(done) => {
                    let res = if inner.core.cfg.wal_voters.is_some() && let Some(b) = inner.meta_backend.replicated_backend()
                        && let Err(e) = b.publish_prefix(inner.writer_epoch, false).await
                    { tracing::error!(%e, "cannot drain direct WAL index"); inner.fence_once("voter_index_drain", None); Err(E::WriterFenced) } else { Ok(()) };
                    let _ = done.send(res);
                }
            }
        }
        fg.disarm(); return;
    }
    let (ready, mut prepared) = mpsc::channel(lim); let upload = async move {
        let jobs = stream::unfold(rx, |mut rx| async { rx.recv().await.map(|j| (j, rx)) }); let ordered = jobs.map(|job| async move {
            match job { PersistJob::Wal(p) => Ok(prepare(p, inner, up).await), PersistJob::Drain(d) => Err(d) }
        }).buffered(lim); futures::pin_mut!(ordered); while let Some(job) = ordered.next().await { brk_if!(ready.send(job).await.is_err()); }
    }; let publish = async move {
        while let Some(job) = prepared.recv().await { match job { Ok(w) => finish(w, inner, up).await, Err(d) => _ = d.send(Ok(())) } }
    }; tokio::join!(upload, publish); fg.disarm(); }
}

#[cfg(test)]
mod pacing_tests {
    use super::*;

    #[test]
    fn low_rate_archiving_yields_to_commits_but_age_and_growth_restore_service() {
        let poll = ms(150);
        let schedule = |n, prior, age, pct| archive_delay(poll, ms(80), 2048, n, prior, age, pct);
        assert_eq!(schedule(5, 5, 100, 100), poll);
        assert!(schedule(5, 5, 100, 25) > poll);
        assert!(schedule(80, 70, 500, 25) > poll);
        assert_eq!(schedule(80, 70, 1500, 25), poll);
        assert_eq!(schedule(150, 120, 800, 25), poll);
        assert_eq!(archive_delay(poll, Duration::ZERO, 32, 8, 8, 200, 25), poll);
    }
}
