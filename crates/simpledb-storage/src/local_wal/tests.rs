use super::*;
use crate::wal::WalSegment;
use tempfile::tempdir;

fn frame(seq: u64) -> Bytes {
    WalSegment::fence_marker_at(3, seq, 10, 50)
        .encode()
        .unwrap()
}
fn encoded(seq: u64) -> Vec<u8> {
    let data = frame(seq);
    let h = header(seq, 3, &data);
    [h.as_slice(), data.as_ref(), &footer(&h)].concat()
}

#[test]
fn recovery_discards_only_an_incomplete_final_frame() {
    let good = encoded(1);
    let next = encoded(2);
    for cut in [
        1,
        HEADER - 1,
        HEADER,
        HEADER + 1,
        next.len() - FOOTER,
        next.len() - 1,
        next.len(),
    ] {
        let dir = tempdir().unwrap();
        drop(LocalWal::open(dir.path()).unwrap());
        let path = dir.path().join("wal");
        fs::write(&path, [&good[..], &next[..cut]].concat()).unwrap();
        let wal = LocalWal::open(dir.path()).unwrap();
        assert_eq!(wal.get(1).unwrap(), Some(frame(1)));
        assert_eq!(wal.get(2).unwrap(), (cut == next.len()).then(|| frame(2)));
    }
    for i in [0, 24, HEADER, good.len() - 1] {
        let dir = tempdir().unwrap();
        drop(LocalWal::open(dir.path()).unwrap());
        let mut raw = [good.as_slice(), &next].concat();
        raw[i] ^= 1;
        fs::write(dir.path().join("wal"), &raw).unwrap();
        assert!(LocalWal::open(dir.path()).is_err());
        assert_eq!(fs::read(dir.path().join("wal")).unwrap(), raw);
    }
    let dir = tempdir().unwrap();
    drop(LocalWal::open(dir.path()).unwrap());
    fs::write(dir.path().join("wal"), [&good[..], &encoded(3)].concat()).unwrap();
    assert!(LocalWal::open(dir.path()).is_err());
}

#[test]
fn checkpoint_restart_export_and_gc_preserve_history() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("wal")).unwrap();
    fs::write(root.join(wal_path(1)), frame(1)).unwrap();
    let mut wal = LocalWal::open(root).unwrap();
    assert!(LocalWal::open(root).is_err());
    assert!(LocalWal::finish(root).is_err());
    assert!(!wal.append(1, 3, frame(1)).unwrap());
    assert!(wal.append(2, 3, frame(2)).unwrap());
    assert!(wal.append(3, 3, frame(3)).unwrap());
    // The durable journal owns both a torn and a missing unsynced compatibility copy.
    fs::write(wal.object_path(2), b"partial").unwrap();

    drop(wal);
    let mut wal = LocalWal::open(root).unwrap();
    assert_eq!(wal.list().unwrap().len(), 3);
    assert!(wal.append(4, 3, frame(4)).unwrap());
    wal.delete(4).unwrap();
    drop(wal);
    LocalWal::finish(root).unwrap();
    LocalWal::finish(root).unwrap();
    for i in 1..4 {
        assert_eq!(fs::read(root.join(wal_path(i))).unwrap(), frame(i).as_ref());
    }
    assert!(!root.join(wal_path(4)).exists());
}

#[test]
fn interrupted_conversion_resumes_but_missing_journal_fails_closed() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let mut wal = LocalWal::open(root).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    wal.seal().unwrap();
    drop(wal);
    fs::rename(root.join("wal"), root.join(TRANSITION)).unwrap();
    LocalWal::finish(root).unwrap();
    assert_eq!(fs::read(root.join(wal_path(1))).unwrap(), frame(1).as_ref());
    let mut wal = LocalWal::open(root).unwrap();
    wal.append(2, 3, frame(2)).unwrap();
    drop(wal);
    fs::remove_file(root.join("wal")).unwrap();
    assert!(LocalWal::open(root).is_err());
    assert!(LocalWal::finish(root).is_err());
}

#[test]
fn import_rejects_epoch_indexed_history_before_changing_the_volume() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("wal")).unwrap();
    fs::create_dir(root.join("manifest")).unwrap();
    let manifest = root.join(crate::manifest::epoch_manifest_path(1, 1));
    fs::write(&manifest, b"etcd history").unwrap();
    assert!(LocalWal::open(root).is_err());
    assert!(root.join("wal").is_dir());
    assert!(!LocalWal::marked(root).unwrap());
    assert_eq!(fs::read(manifest).unwrap(), b"etcd history");
}

#[test]
fn corrupted_synced_tail_cannot_fall_back_to_its_copy() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    let size = wal.length;
    fs::write(wal.object_path(1), frame(1)).unwrap();
    wal.log.set_len(size - 1).unwrap();
    drop(wal);
    assert!(LocalWal::open(dir.path()).is_err());
    assert_eq!(
        fs::metadata(dir.path().join("wal")).unwrap().len(),
        size - 1
    );
}

#[test]
fn recovery_refuses_a_different_valid_legacy_object() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    let path = wal.object_path(1);
    drop(wal);
    let different = WalSegment::fence_marker_at(4, 1, 12, 99).encode().unwrap();
    fs::write(&path, &different).unwrap();
    assert!(LocalWal::open(dir.path()).is_err());
    assert_eq!(fs::read(path).unwrap(), different.as_ref());
}

#[test]
fn failed_append_stops_further_publication() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    wal.log = File::open(dir.path().join("wal")).unwrap();
    assert!(wal.append(2, 3, frame(2)).is_err());
    assert!(wal.get(2).unwrap().is_none());
    assert!(wal.append(3, 3, frame(3)).is_err());
    drop(wal);
    assert_eq!(
        LocalWal::open(dir.path()).unwrap().get(1).unwrap(),
        Some(frame(1))
    );
}

#[test]
fn interrupted_seal_and_partial_export_recover_once_and_keep_suffix() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let mut wal = LocalWal::open(root).unwrap();
    for seq in 1..=3 {
        wal.append(seq, 3, frame(seq)).unwrap();
    }
    let sealed = root
        .join(OBJECTS)
        .join(format!("{PACK_PREFIX}{:020}_{:020}", 1, 3));
    fs::hard_link(root.join("wal"), &sealed).unwrap();
    drop(wal);
    let mut wal = LocalWal::open(root).unwrap();
    for seq in 4..=6 {
        wal.append(seq, 3, frame(seq)).unwrap();
    }
    wal.seal().unwrap();
    fs::write(wal.object_path(5), frame(5)).unwrap();
    drop(wal);
    let mut wal = LocalWal::open(root).unwrap();
    assert_eq!(wal.list().unwrap().len(), 6);
    for seq in 1..=6 {
        assert_eq!(wal.get(seq).unwrap(), Some(frame(seq)));
    }
    wal.prune(4).unwrap();
    assert!(!sealed.exists());
    wal.delete(4).unwrap();
    assert_eq!(wal.list().unwrap().len(), 2);
    drop(wal);
    LocalWal::finish(root).unwrap();
    for seq in 1..=4 {
        assert!(!root.join(wal_path(seq)).exists());
    }
    for seq in 5..=6 {
        assert_eq!(
            fs::read(root.join(wal_path(seq))).unwrap(),
            frame(seq).as_ref()
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn active_file_requires_synchronous_data_writes_after_rotation_and_restart() {
    use rustix::fs::{OFlags, fcntl_getfl};

    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    assert!(fcntl_getfl(&wal.log).unwrap().contains(OFlags::DSYNC));
    wal.append(1, 3, frame(1)).unwrap();
    wal.seal().unwrap();
    assert!(fcntl_getfl(&wal.log).unwrap().contains(OFlags::DSYNC));
    drop(wal);
    let reopened = LocalWal::open(dir.path()).unwrap();
    assert!(fcntl_getfl(&reopened.log).unwrap().contains(OFlags::DSYNC));
}

#[test]
fn truncated_sealed_file_is_never_repaired_as_an_active_tail() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    wal.seal().unwrap();
    let path = wal.packs[&1].path.clone();
    drop(wal);
    let size = fs::metadata(&path).unwrap().len() - 1;
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(size)
        .unwrap();
    assert!(LocalWal::open(dir.path()).is_err());
    assert_eq!(fs::metadata(path).unwrap().len(), size);
}
