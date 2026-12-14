use super::*;
use crate::coord::WalUploadBackend;
use std::future::Future;
type PersistResult<T> = Result<T, ConditionalPutError>;
async fn retry<T, F: Future<Output = PersistResult<T>>>(
    inner: &PrimaryInner,
    mut attempt: impl FnMut() -> F,
) -> PersistResult<T> {
    for retries in 0..=4u32 {
        if inner.check_unfenced().is_err() {
            return Err(ConditionalPutError::AlreadyExists);
        }
        match attempt().await {
            Err(ConditionalPutError::Other(_)) if retries < 4 => {
                tokio::time::sleep(Duration::from_millis(10 << retries)).await
            }
            r => return r,
        }
    }
    unreachable!()
}
struct PreparedWal {
    pending: PendingWal,
    data: PersistResult<(Bytes, Option<WalEntryRef>)>,
    started: Instant,
}
async fn prepare(
    mut pending: PendingWal,
    inner: &PrimaryInner,
    uploader: Option<&dyn WalUploadBackend>,
) -> PreparedWal {
    let bytes = match pending.encoded.take() {
        Some(b) => Ok(b),
        None => {
            let s = Instant::now();
            let r = pending.seg.take().expect("unencoded WAL").encode();
            inner.commit_queue.record_encode(s);
            r.map_err(ConditionalPutError::Other)
        }
    };
    let started = Instant::now();
    let data = match (bytes, uploader) {
        (Ok(b), Some(u)) => retry(inner, || {
            u.upload(&pending.wref, b.clone(), inner.writer_epoch)
        })
        .await
        .map(|up| (b, Some(up))),
        (b, _) => b.map(|b| (b, None)),
    };
    PreparedWal {
        pending,
        data,
        started,
    }
}
async fn finish(
    prepared: PreparedWal,
    inner: &PrimaryInner,
    uploader: Option<&dyn WalUploadBackend>,
) {
    let PreparedWal {
        pending:
            PendingWal {
                wref,
                manifest_id,
                sync_waiters,
                ack,
                permits,
                ..
            },
        data,
        started,
    } = prepared;
    let result = match data {
        Ok((bytes, uploaded)) => {
            let res = if let Some(entry) = uploaded {
                let u = uploader.expect("backend");
                retry(inner, || u.publish(&entry, inner.writer_epoch)).await
            } else if inner.core.cfg.replicated_wal
                && (inner.core.cfg.wal_voters.is_none() || ack.is_none())
            {
                let b = inner
                    .meta_backend
                    .replicated_backend()
                    .expect("replicated backend");
                retry(inner, || {
                    b.replicate(&wref, bytes.clone(), inner.writer_epoch)
                })
                .await
            } else {
                retry(inner, || {
                    inner
                        .meta_backend
                        .commit_wal_segment(&wref, bytes.clone(), inner.writer_epoch)
                })
                .await
            };
            res.and_then(|()| {
                if inner.check_unfenced().is_err() {
                    Err(ConditionalPutError::AlreadyExists)
                } else {
                    Ok(bytes)
                }
            })
        }
        Err(e) => Err(e),
    };
    inner.commit_queue.record_persist(started, result.is_ok());
    drop(permits);
    if matches!(result, Err(ConditionalPutError::AlreadyExists)) {
        inner.fenced.store(true, Ordering::Release);
    }
    if let Some(tx) = ack {
        if result.is_err() {
            inner.durable_notify.notify_waiters();
        }
        let _ = tx.send(result.map(|_| ()));
        return;
    }
    match result {
        Ok(bytes) => {
            inner.publish_durable_wal(
                wref.wal_seq,
                wref.max_ts,
                wref.commit_unix_ms,
                manifest_id,
                bytes,
            );
            let confirmed = sync_waiters
                .into_iter()
                .map(|(tx, ts)| usize::from(tx.send(Ok(ts)).is_ok()))
                .sum();
            inner.commit_queue.record_sync_confirmed(confirmed);
        }
        Err(err) => {
            tracing::error!(
                wal_seq = wref.wal_seq,
                "pipelined WAL persist failed; fencing primary"
            );
            inner.fenced.store(true, Ordering::Release);
            inner.durable_notify.notify_waiters();
            let e = match err {
                ConditionalPutError::AlreadyExists => DbError::WriterFenced,
                ConditionalPutError::Other(e) => e,
            };
            for (tx, _) in sync_waiters {
                let _ = tx.send(Err(e.clone()));
            }
        }
    }
}
type CommitLoop = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;
pub(super) async fn prepare_worker(
    meta: Arc<dyn MetadataCommitBackend>,
) -> DbResult<oneshot::Sender<CommitLoop>> {
    let ((prepared, ready), (start, receive)) =
        (oneshot::channel(), oneshot::channel::<CommitLoop>());
    std::thread::Builder::new()
        .name("simpledb-wal".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = prepared.send(Err(DbError::Storage(format!("WAL runtime: {e}"))));
                    return;
                }
            };
            rt.block_on(async move {
                let res = match meta.replicated_backend() {
                    Some(b) => b.check_members().await,
                    None => Err(DbError::Storage("replicated WAL requires etcd full".into())),
                };
                if prepared.send(res).is_ok()
                    && let Ok(commits) = receive.await
                {
                    commits.await;
                }
            });
        })
        .map_err(|e| DbError::Storage(format!("start WAL worker: {e}")))?;
    ready
        .await
        .map_err(|_| DbError::Internal("WAL worker stopped before open".into()))??;
    Ok(start)
}
pub(super) async fn run(inner: Arc<PrimaryInner>, mut rx: mpsc::Receiver<PersistJob>) {
    let limit = inner.core.cfg.wal_upload_concurrency;
    // BUG-96: never bypass replicated_wal / wal_voters via the parallel S3 uploader path.
    let uploader = (!inner.core.cfg.replicated_wal && limit > 1)
        .then(|| inner.meta_backend.wal_upload_backend())
        .flatten();
    let inner = &*inner;
    if uploader.is_none() {
        while let Some(job) = rx.recv().await {
            match job {
                PersistJob::Wal(p) => finish(prepare(p, inner, None).await, inner, None).await,
                PersistJob::Drain(done) => {
                    if inner.core.cfg.wal_voters.is_some()
                        && let Some(b) = inner.meta_backend.replicated_backend()
                        && let Err(e) = b.publish_prefix(inner.writer_epoch, false).await
                    {
                        tracing::error!(%e, "cannot drain direct WAL index");
                        inner.fenced.store(true, Ordering::Release);
                        inner.durable_notify.notify_waiters();
                    }
                    let _ = done.send(());
                }
            }
        }
        return;
    }
    let (ready, mut prepared) = mpsc::channel(limit);
    let upload = async move {
        let jobs = stream::unfold(rx, |mut rx| async { rx.recv().await.map(|j| (j, rx)) });
        let ordered = jobs
            .map(|job| async move {
                match job {
                    PersistJob::Wal(p) => Ok(prepare(p, inner, uploader).await),
                    PersistJob::Drain(d) => Err(d),
                }
            })
            .buffered(limit);
        futures::pin_mut!(ordered);
        while let Some(job) = ordered.next().await {
            if ready.send(job).await.is_err() {
                break;
            }
        }
    };
    let publish = async move {
        while let Some(job) = prepared.recv().await {
            match job {
                Ok(wal) => finish(wal, inner, uploader).await,
                Err(d) => {
                    let _ = d.send(());
                }
            }
        }
    };
    tokio::join!(upload, publish);
}
pub(super) async fn run_archiver(weak: std::sync::Weak<PrimaryInner>) {
    const POLL: Duration = Duration::from_millis(150);
    const COALESCE: Duration = Duration::from_millis(750);
    let mut delay = POLL;
    loop {
        tokio::time::sleep(delay).await;
        let Some(inner) = weak.upgrade() else {
            break;
        };
        if inner.shutdown.load(Ordering::Acquire) || inner.check_unfenced().is_err() {
            break;
        }
        let Some(b) = inner.meta_backend.replicated_backend() else {
            break;
        };
        let started = Instant::now();
        delay = match b.archive(inner.writer_epoch).await {
            Ok(p) if p.remaining > 0 || (p.archived > 0 && started.elapsed() >= COALESCE) => {
                Duration::ZERO
            }
            Ok(p) if p.archived >= 12 => COALESCE,
            Ok(_) => POLL,
            Err(DbError::WriterFenced) => {
                inner.fenced.store(true, Ordering::Release);
                break;
            }
            Err(e) => {
                tracing::warn!("WAL archive deferred: {e}");
                Duration::from_millis(500)
            }
        };
    }
}
pub(super) async fn run_indexer(weak: std::sync::Weak<PrimaryInner>) {
    let (mut next_barrier, mut published) = (Instant::now(), 0u64);
    loop {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let Some(inner) = weak.upgrade() else {
            break;
        };
        if inner.shutdown.load(Ordering::Acquire) || inner.check_unfenced().is_err() {
            break;
        }
        let Some(b) = inner.meta_backend.replicated_backend() else {
            break;
        };
        let durable = inner.durable_wal_seq.load(Ordering::Acquire);
        if Instant::now() < next_barrier
            && durable.saturating_sub(published) < (2 * crate::wal_archive::PAGE) as u64
        {
            continue;
        }
        match b.publish_prefix(inner.writer_epoch, true).await {
            Ok(()) => {
                published = durable;
                next_barrier = Instant::now() + Duration::from_millis(250);
            }
            Err(DbError::WriterFenced) => {
                inner.fenced.store(true, Ordering::Release);
                inner.durable_notify.notify_waiters();
                break;
            }
            Err(e) => {
                tracing::warn!(error=%e, "WAL index publication deferred");
                tokio::time::sleep(Duration::from_millis(70)).await;
            }
        }
    }
}
