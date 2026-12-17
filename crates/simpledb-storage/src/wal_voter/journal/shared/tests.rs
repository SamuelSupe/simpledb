use super::*;
use crate::wal::WalSegment;
use crate::wal_voter::{Frame, VolumeId, oneshot};

fn prepare(scope: &str, epoch: u64, previous: u64, expected: Option<VolumeId>) -> Request {
    Request::Prepare { scope: scope.into(), epoch, previous, after: 0, expected }
}

fn entry(epoch: u64, seq: u64) -> Bytes {
    let mut s = WalSegment::fence_marker_at(epoch, seq, seq, 0); s.is_fence_marker = false; s.encode().unwrap()
}

fn append(volume: VolumeId, epoch: u64, first: u64) -> Request {
    Request::Append { volume, epoch, indexed: 0, first, entries: vec![entry(epoch, first)] }
}

fn job(port: u16, req: Request) -> (Job, oneshot::Receiver<Reply>) {
    let (tx, rx) = oneshot::channel();
    let frame = Frame { request: req, bytes: Arc::new(tokio::sync::Semaphore::new(1)).try_acquire_owned().unwrap(), verified: false };
    ((port, vec![frame], tx), rx)
}

fn group<const N: usize>(j: &mut SharedJournal, stats: &Mutex<Counters>, requests: [(u16, Request); N]) -> Vec<Reply> {
    let (mut jobs, replies): (Vec<_>, Vec<_>) = requests.into_iter().map(|(p, r)| job(p, r)).unzip();
    j.execute_group(&mut jobs, stats).unwrap(); replies.into_iter().map(|mut rx| rx.try_recv().unwrap()).collect()
}

fn start(dir: &Path) -> (SharedJournal, VolumeId, VolumeId) {
    let mut j = SharedJournal::open_shared(dir, [1, 2]).unwrap();
    let replies = group(&mut j, &Mutex::default(), [(1, prepare("a", 3, 0, None)), (2, prepare("b", 7, 0, None))]);
    let [Reply::Promised { volume: a,.. }, Reply::Promised { volume: b,.. }] = replies.as_slice() else { panic!("initial promises rejected"); };
    assert_ne!(a, b); (j, *a, *b)
}

#[test]
fn one_sync_recovers_two_prefixes_and_separate_epoch_fences() {
    let dir = tempfile::tempdir().unwrap(); let (mut j, a, b) = start(dir.path()); let stats = Mutex::default();
    assert_eq!(group(&mut j, &stats, [(1, append(a, 3, 1)), (2, append(b, 7, 1))]), [Reply::Synced(1), Reply::Synced(1)]);
    assert_eq!(*stats.lock(), Counters { syncs: 1, streams: 2, merged: 1 }); drop(j);
    assert!(SharedJournal::open_shared(dir.path(), [1, 3]).is_err()); assert!(SharedJournal::open_shared(dir.path(), [1]).is_err());
    assert!(Journal::open(dir.path()).is_err()); let mut j = SharedJournal::open_shared(dir.path(), [2, 1]).unwrap();
    j.length = j.rotate_threshold();
    let r1 = group(&mut j, &stats, [(1, prepare("a", 4, 3, Some(a))), (1, append(a, 3, 2)), (2, append(a, 7, 2)), (2, append(b, 7, 3)), (2, append(b, 7, 2))]);
    assert!(matches!(&r1[0], Reply::Promised { volume, tail, proof } if *volume == a && *tail == vec![(1, entry(3, 1))] && proof.prev_promised == 3 && proof.max_seq == 1 && proof.disk_binding != 0));
    assert_eq!(&r1[1..], &[Reply::Rejected, Reply::Rejected, Reply::Gap, Reply::Synced(2)]);
    drop(j); let mut j = SharedJournal::open_shared(dir.path(), [1, 2]).unwrap();
    let r2 = group(&mut j, &stats, [(1, append(a, 3, 2)), (1, prepare("a", 4, 3, Some(a))), (2, prepare("b", 8, 7, Some(b)))]);
    assert_eq!(r2[0], Reply::Rejected);
    assert!(matches!(&r2[1], Reply::Promised { volume, tail, .. } if *volume == a && *tail == vec![(1, entry(3, 1))]));
    assert!(matches!(&r2[2], Reply::Promised { volume, tail, .. } if *volume == b && *tail == vec![(1, entry(7, 1)), (2, entry(7, 2))]));
}

#[test]
fn one_device_cannot_bootstrap_two_votes_for_the_same_scope() {
    let dir = tempfile::tempdir().unwrap(); let mut j = SharedJournal::open_shared(dir.path(), [1, 2]).unwrap();
    let replies = group(&mut j, &Mutex::default(), [(1, prepare("a", 1, 0, None)), (2, prepare("a", 1, 0, None))]);
    assert!(matches!(replies.as_slice(), [Reply::Promised {.. }, Reply::Rejected])); drop(j);
    let mut j = SharedJournal::open_shared(dir.path(), [1, 2]).unwrap();
    let replies = group(&mut j, &Mutex::default(), [(2, prepare("a", 2, 1, None)), (2, prepare("b", 1, 0, None))]);
    assert!(matches!(replies.as_slice(), [Reply::Rejected, Reply::Promised {.. }]));
}

#[test]
fn shared_io_failure_drops_every_reply_and_keeps_acknowledged_prefixes() {
    assert_failed_group(|dir| File::open(dir.join("journal")).unwrap(), None);
}
#[cfg(target_os = "linux")]
#[test]
fn shared_sync_failure_after_successful_write_drops_every_reply() {
    // Linux accepts writes to /dev/null but rejects fdatasync with EINVAL.
    assert_failed_group(|_| File::options().write(true).open("/dev/null").unwrap(), Some(io::ErrorKind::InvalidInput));
}

fn assert_failed_group(file: impl FnOnce(&Path) -> File, expected: Option<io::ErrorKind>) {
    let dir = tempfile::tempdir().unwrap(); let (mut j, a, b) = start(dir.path());
    let stats = Mutex::default(); group(&mut j, &stats, [(1, append(a, 3, 1)), (2, append(b, 7, 1))]);
    j.data = file(dir.path()); let (ja, mut ra) = job(1, append(a, 3, 2));
    let (jb, mut rb) = job(2, append(b, 7, 2)); let err = j.execute_group(&mut vec![ja, jb], &stats).unwrap_err();
    if let Some(kind) = expected { assert_eq!(err.kind(), kind); }
    assert_eq!(ra.try_recv(), Err(oneshot::error::TryRecvError::Closed)); assert_eq!(rb.try_recv(), Err(oneshot::error::TryRecvError::Closed));
    drop(j); assert_eq!(stats.lock().syncs, 1); let mut j = SharedJournal::open_shared(dir.path(), [1, 2]).unwrap();
    let r3 = group(&mut j, &stats, [(1, prepare("a", 4, 3, Some(a))), (2, prepare("b", 8, 7, Some(b)))]);
    assert!(matches!(&r3[0], Reply::Promised { volume, tail, .. } if *volume == a && *tail == vec![(1, entry(3, 1))]));
    assert!(matches!(&r3[1], Reply::Promised { volume, tail, .. } if *volume == b && *tail == vec![(1, entry(7, 1))]));
}

#[test]
fn shared_recovery_trims_an_incomplete_last_stream_but_rejects_corruption() {
    let dir = tempfile::tempdir().unwrap(); let (mut j, a, b) = start(dir.path());
    let stats = Mutex::default(); group(&mut j, &stats, [(1, append(a, 3, 1)), (2, append(b, 7, 1))]);
    let end = j.length; let mut next = record(&(2u16, append(b, 7, 2))).unwrap();
    j.data.write_all(&next[..next.len() - 4]).unwrap(); j.data.sync_data().unwrap();
    drop(j); let mut j = SharedJournal::open_shared(dir.path(), [1, 2]).unwrap(); assert_eq!(j.length, end); next[12] ^= 1;
    j.data.write_all(&next).unwrap(); j.data.sync_data().unwrap();
    drop(j); assert!(matches!(SharedJournal::open_shared(dir.path(), [1, 2]), Err(e) if e.kind() == io::ErrorKind::InvalidData));
}
