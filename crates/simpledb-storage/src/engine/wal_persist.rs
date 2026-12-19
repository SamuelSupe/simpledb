use super::*;
use std::future::Future;
type PRes<T> = Result<T, Cpe>;
type PreparedWal = (PendingWal, PRes<B>, Instant);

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
    async fn prepare(mut p: PendingWal, inner: &PrimaryInner) -> PreparedWal {
        let bytes = match p.2.take() {
            Some(b) => Ok(b),
            None => {
                let s = Instant::now();
                let r = match p.1.take() {
                    None => Err(int_err("missing unencoded WAL")),
                    Some(seg) => {
                        let est: usize = seg
                            .records
                            .iter()
                            .flat_map(|r| &r.ops)
                            .map(|op| op.approx_bytes())
                            .sum();
                        if est >= 64 << 10 {
                            blocking("wal persist encode", move || seg.encode())
                                .await
                                .and_then(|res| res)
                        } else {
                            seg.encode()
                        }
                    }
                };
                inner.commit_queue.record_encode(s);
                r.map_err(Cpe::Other)
            }
        };
        (p, bytes, Instant::now())
    }
    async fn finish(((wref, _, _, mid, sync_w, ack, permits), data, started): PreparedWal, inner: &PrimaryInner) {
        let res = match data {
            Ok(bytes) => {
                let ep = inner.writer_epoch;
                let r = retry(inner, 4, || inner.meta_backend.commit_wal_segment(&wref, bytes.clone(), ep)).await;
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
    pub(super) async fn run(inner: Arc<PrimaryInner>, mut rx: mpsc::Receiver<PersistJob>) {
        let mut fg = FenceGuard::new(inner.clone());
        let inner = &*inner;
        while let Some(job) = rx.recv().await {
            match job {
                PersistJob::Wal(p) => finish(prepare(p, inner).await, inner).await,
                PersistJob::Drain(done) => { let _ = done.send(Ok(())); }
            }
        }
        fg.disarm();
    }
}
