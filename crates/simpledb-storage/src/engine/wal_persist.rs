use super::*;
use crate::coord::WalUploadBackend;
use std::future::Future;

type PersistResult<T> = Result<T, ConditionalPutError>;

async fn retry<T, F: Future<Output = PersistResult<T>>>(
    inner: &PrimaryInner,
    mut attempt: impl FnMut() -> F,
) -> PersistResult<T> {
    let mut retries = 0;
    loop {
        if inner.check_unfenced().is_err() {
            return Err(ConditionalPutError::AlreadyExists);
        }
        match attempt().await {
            Err(ConditionalPutError::Other(_)) if retries < 4 => {
                tokio::time::sleep(Duration::from_millis(10 << retries)).await;
                retries += 1;
            }
            result => return result,
        }
    }
}

struct PreparedWal {
    pending: PendingWal,
    data: PersistResult<(Bytes, Option<WalEntryRef>)>,
    started: Instant,
    worker_wait_us: u64,
}

async fn prepare(
    mut pending: PendingWal,
    inner: &PrimaryInner,
    uploader: Option<&dyn WalUploadBackend>,
) -> PreparedWal {
    let worker_wait_us = pending.queued_at.elapsed().as_micros() as u64;
    let bytes = match pending.encoded.take() {
        Some(bytes) => Ok(bytes),
        None => {
            let start = Instant::now();
            let result = pending.seg.take().expect("unencoded WAL payload").encode();
            inner.commit_queue.record_encode(start);
            result.map_err(ConditionalPutError::Other)
        }
    };
    let started = Instant::now();
    let data = match (bytes, uploader) {
        (Ok(bytes), Some(backend)) => retry(inner, || {
            backend.upload(&pending.wref, bytes.clone(), inner.writer_epoch)
        })
        .await
        .map(|uploaded| (bytes, Some(uploaded))),
        (bytes, _) => bytes.map(|bytes| (bytes, None)),
    };
    PreparedWal {
        pending,
        data,
        started,
        worker_wait_us,
    }
}

async fn finish(
    prepared: PreparedWal,
    inner: &PrimaryInner,
    uploader: Option<&dyn WalUploadBackend>,
) {
    let PreparedWal {
        pending,
        data,
        started,
        worker_wait_us,
    } = prepared;
    let PendingWal {
        wref,
        manifest_id,
        sync_waiters,
        ack,
        permits,
        ..
    } = pending;
    let result = match data {
        Ok((bytes, uploaded)) => {
            let result = if let Some(entry) = uploaded {
                let backend = uploader.expect("backend for prepared WAL");
                retry(inner, || backend.publish(&entry, inner.writer_epoch)).await
            } else if inner.core.cfg.replicated_wal
                && (inner.core.cfg.wal_voters.is_none() || ack.is_none())
            {
                let backend = inner
                    .meta_backend
                    .replicated_backend()
                    .expect("validated replicated backend");
                retry(inner, || {
                    backend.replicate(&wref, bytes.clone(), inner.writer_epoch)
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
            result.and_then(|()| {
                if inner.check_unfenced().is_err() {
                    Err(ConditionalPutError::AlreadyExists)
                } else {
                    Ok(bytes)
                }
            })
        }
        Err(e) => Err(e),
    };
    let persist_us = started.elapsed().as_micros() as u64;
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
            let publish = Instant::now();
            inner.publish_durable_wal(
                wref.wal_seq,
                wref.max_ts,
                wref.commit_unix_ms,
                manifest_id,
                bytes,
            );
            let waiters = sync_waiters.len();
            let confirmed = sync_waiters
                .into_iter()
                .map(|(tx, ts)| usize::from(tx.send(Ok(ts)).is_ok()))
                .sum();
            inner.commit_queue.record_sync_confirmed(confirmed);
            if confirmed < waiters {
                tracing::debug!(target: "simpledb_wal_timing", wal_seq = wref.wal_seq,
                    waiters, dropped = waiters - confirmed, persist_us, "wal_receivers_gone");
            }
            if confirmed > 0 {
                tracing::debug!(target: "simpledb_wal_timing", wal_seq = wref.wal_seq, confirmed, worker_wait_us,
                    persist_us, notify_us = publish.elapsed().as_micros() as u64, "wal_confirmed");
            }
        }
        Err(err) => {
            tracing::error!(
                wal_seq = wref.wal_seq,
                "pipelined WAL persist failed; fencing primary"
            );
            inner.fenced.store(true, Ordering::Release);
            inner.durable_notify.notify_waiters();
            let error = match err {
                ConditionalPutError::AlreadyExists => DbError::WriterFenced,
                ConditionalPutError::Other(e) => e,
            };
            for (tx, _) in sync_waiters {
                let _ = tx.send(Err(error.clone()));
            }
        }
    }
}

// Keep the gRPC stream that carries ordinary WAL proposals, collection
// and acknowledgements on a single poller. A burst of SQL, SSE or archive
// work on the request runtime should not delay an already readable reply.
// The worker exits if open fails or all senders of commit requests drop.
type CommitLoop = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

pub(super) async fn prepare_worker(
    meta: Arc<dyn MetadataCommitBackend>,
) -> DbResult<oneshot::Sender<CommitLoop>> {
    let (prepared, ready) = oneshot::channel();
    let (start, receive) = oneshot::channel::<CommitLoop>();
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
                let result = match meta.replicated_backend() {
                    Some(backend) => backend.check_members().await,
                    None => Err(DbError::Storage("replicated WAL requires etcd full".into())),
                };
                if prepared.send(result).is_err() {
                    return;
                }
                if let Ok(commits) = receive.await {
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

pub(super) async fn run(inner: Arc<PrimaryInner>, rx: mpsc::Receiver<PersistJob>) {
    let limit = inner.core.cfg.wal_upload_concurrency;
    let uploader = if limit > 1 {
        inner.meta_backend.wal_upload_backend()
    } else {
        None
    };
    let inner = &*inner;
    if uploader.is_none() {
        let mut rx = rx;
        while let Some(job) = rx.recv().await {
            match job {
                PersistJob::Wal(pending) => {
                    finish(prepare(pending, inner, None).await, inner, None).await
                }
                PersistJob::Drain(done) => {
                    if inner.core.cfg.wal_voters.is_some()
                        && let Some(backend) = inner.meta_backend.replicated_backend()
                        && let Err(error) = backend.publish_prefix(inner.writer_epoch, false).await
                    {
                        tracing::error!(%error, "cannot drain direct WAL index");
                        inner.fenced.store(true, Ordering::Release);
                        inner.durable_notify.notify_waiters();
                    }
                    let _ = done.send(());
                }
            }
        }
        return;
    }

    // Keep polling the bounded PUT stream while the ordered publisher awaits etcd.
    // One window of ready jobs absorbs index stalls. The publisher
    // alone advances durability, acknowledges waiters and passes drain barriers.
    let (ready, mut prepared) = mpsc::channel(limit);
    let upload = async move {
        let jobs = stream::unfold(rx, |mut rx| async { rx.recv().await.map(|job| (job, rx)) });
        let ordered = jobs
            .map(|job| async move {
                match job {
                    PersistJob::Wal(pending) => Ok(prepare(pending, inner, uploader).await),
                    PersistJob::Drain(done) => Err(done),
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
                Err(done) => {
                    let _ = done.send(());
                }
            }
        }
    };
    tokio::join!(upload, publish);
}

pub(super) async fn run_archiver(weak: std::sync::Weak<PrimaryInner>) {
    // Poll a quiet tail promptly, coalesce sustained traffic into larger
    // objects, and never wait to drain a known backlog or an epoch boundary.
    const POLL: Duration = Duration::from_millis(150);
    const COALESCE: Duration = Duration::from_millis(750);
    let mut delay = POLL;
    loop {
        tokio::time::sleep(delay).await;
        let Some(inner) = weak.upgrade() else {
            break;
        };
        if inner.shutdown.load(Ordering::Acquire) || inner.fenced.load(Ordering::Acquire) {
            break;
        }
        let Some(backend) = inner.meta_backend.replicated_backend() else {
            break;
        };
        let started = Instant::now();
        delay = match backend.archive(inner.writer_epoch).await {
            // The pending count was read before uploading the object. After a
            // slow upload, recheck immediately for arrivals during that PUT.
            Ok(progress)
                if progress.remaining > 0
                    || (progress.archived > 0 && started.elapsed() >= COALESCE) =>
            {
                Duration::ZERO
            }
            Ok(progress) if progress.archived >= 12 => COALESCE,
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

/// Combine a bounded voter prefix with its PITR barrier. Idle databases
/// still advance the barrier so readers can distinguish idle from fenced.
pub(super) async fn run_indexer(weak: std::sync::Weak<PrimaryInner>) {
    let mut next_barrier = Instant::now();
    let mut published = 0;
    loop {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let Some(inner) = weak.upgrade() else {
            break;
        };
        if inner.shutdown.load(Ordering::Acquire) || inner.check_unfenced().is_err() {
            break;
        }
        let Some(backend) = inner.meta_backend.replicated_backend() else {
            break;
        };
        let durable = inner.durable_wal_seq.load(Ordering::Acquire);
        // Small packs compete with journal syncs on shared volumes. Reuse
        // the idle PITR deadline and leave over half the journal available
        // to absorb arrivals while a busy prefix is being uploaded.
        if Instant::now() < next_barrier
            && durable.saturating_sub(published) < (2 * crate::wal_archive::PAGE) as u64
        {
            continue;
        }
        match backend.publish_prefix(inner.writer_epoch, true).await {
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
