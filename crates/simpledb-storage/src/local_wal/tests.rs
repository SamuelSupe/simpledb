use super::*;
use crate::wal::WalSegment;
use tempfile::tempdir;
fn frame(seq: u64) -> Bytes {
    WalSegment::fence_marker_at(3, seq, 10, 50)
        .encode()
        .unwrap()
}
fn encoded(seq: u64) -> Vec<u8> {
    let d = frame(seq);
    let h = header(seq, 3, &d);
    [h.as_slice(), d.as_ref(), &footer(&h)].concat()
}
#[test]
fn recovery_discards_only_an_incomplete_final_frame() {
    let (good, next) = (encoded(1), encoded(2));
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
        fs::write(dir.path().join("wal"), [&good[..], &next[..cut]].concat()).unwrap();
        let wal = LocalWal::open(dir.path()).unwrap();
        assert_eq!(wal.get(1).unwrap(), Some(frame(1)));
        assert_eq!(wal.get(2).unwrap(), (cut == next.len()).then(|| frame(2)));
    }
    // BUG-23: power-loss zeroed EOF tail is safely truncated, while non-zero corruption still fails closed.
    let zdir = tempdir().unwrap();
    drop(LocalWal::open(zdir.path()).unwrap());
    fs::write(zdir.path().join("wal"), [&good[..], &[0u8; 512]].concat()).unwrap();
    assert_eq!(
        LocalWal::open(zdir.path()).unwrap().get(1).unwrap(),
        Some(frame(1))
    );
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
    let m = root.join(crate::manifest::epoch_manifest_path(1, 1));
    fs::write(&m, b"etcd history").unwrap();
    assert!(LocalWal::open(root).is_err());
    assert!(root.join("wal").is_dir());
    assert!(!LocalWal::marked(root).unwrap());
    assert_eq!(fs::read(m).unwrap(), b"etcd history");
}
#[test]
fn corrupted_synced_tail_cannot_fall_back_to_its_copy() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    let sz = wal.length;
    fs::write(wal.object_path(1), frame(1)).unwrap();
    wal.log.set_len(sz - 1).unwrap();
    drop(wal);
    assert!(LocalWal::open(dir.path()).is_err());
    assert_eq!(fs::metadata(dir.path().join("wal")).unwrap().len(), sz - 1);
}
#[test]
fn recovery_refuses_a_different_valid_legacy_object() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    let p = wal.object_path(1);
    drop(wal);
    let diff = WalSegment::fence_marker_at(4, 1, 12, 99).encode().unwrap();
    fs::write(&p, &diff).unwrap();
    assert!(LocalWal::open(dir.path()).is_err());
    assert_eq!(fs::read(p).unwrap(), diff.as_ref());
}
#[test]
fn failed_append_stops_further_publication() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    // Validation error must NOT brick future valid appends (BUG-23).
    assert!(wal.append(5, 3, frame(5)).is_err());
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
    for s in 1..=3 {
        wal.append(s, 3, frame(s)).unwrap();
    }
    let sealed = root
        .join(OBJECTS)
        .join(format!("{PACK_PREFIX}{:020}_{:020}", 1, 3));
    fs::hard_link(root.join("wal"), &sealed).unwrap();
    drop(wal);
    let mut wal = LocalWal::open(root).unwrap();
    for s in 4..=6 {
        wal.append(s, 3, frame(s)).unwrap();
    }
    wal.seal().unwrap();
    fs::write(wal.object_path(5), frame(5)).unwrap();
    drop(wal);
    let mut wal = LocalWal::open(root).unwrap();
    assert_eq!(wal.list().unwrap().len(), 6);
    for s in 1..=6 {
        assert_eq!(wal.get(s).unwrap(), Some(frame(s)));
    }
    wal.prune(4).unwrap();
    assert!(!sealed.exists());
    wal.delete(4).unwrap();
    assert_eq!(wal.list().unwrap().len(), 2);
    drop(wal);
    LocalWal::finish(root).unwrap();
    for s in 1..=4 {
        assert!(!root.join(wal_path(s)).exists());
    }
    for s in 5..=6 {
        assert_eq!(fs::read(root.join(wal_path(s))).unwrap(), frame(s).as_ref());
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
    assert!(
        fcntl_getfl(&LocalWal::open(dir.path()).unwrap().log)
            .unwrap()
            .contains(OFlags::DSYNC)
    );
}
#[test]
fn truncated_sealed_file_is_never_repaired_as_an_active_tail() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 3, frame(1)).unwrap();
    wal.seal().unwrap();
    let p = wal.packs[&1].path.clone();
    drop(wal);
    let sz = fs::metadata(&p).unwrap().len() - 1;
    OpenOptions::new()
        .write(true)
        .open(&p)
        .unwrap()
        .set_len(sz)
        .unwrap();
    assert!(LocalWal::open(dir.path()).is_err());
    assert_eq!(fs::metadata(p).unwrap().len(), sz);
}
#[test]
fn test_bug129_local_wal_sector_straddling_header_and_footer_torn_writes() {
    let (good, next) = (encoded(1), encoded(2));
    // 1) Header magic straddling sector boundary (`SDBA\0\0\0\0` + zeros to EOF).
    {
        let dir = tempdir().unwrap();
        drop(LocalWal::open(dir.path()).unwrap());
        let mut torn = next.clone();
        torn[4..].fill(0);
        fs::write(
            dir.path().join("wal"),
            [&good[..], &torn, &[0u8; 64]].concat(),
        )
        .unwrap();
        let wal = LocalWal::open(dir.path()).unwrap();
        assert_eq!(wal.get(1).unwrap(), Some(frame(1)));
        assert_eq!(wal.get(2).unwrap(), None);
    }
    // 2) Header fields straddling sector boundary (bytes 0..20 written, bytes 20..40 + rest zeros).
    {
        let dir = tempdir().unwrap();
        drop(LocalWal::open(dir.path()).unwrap());
        let mut torn = next.clone();
        torn[20..].fill(0);
        fs::write(
            dir.path().join("wal"),
            [&good[..], &torn, &[0u8; 64]].concat(),
        )
        .unwrap();
        let wal = LocalWal::open(dir.path()).unwrap();
        assert_eq!(wal.get(1).unwrap(), Some(frame(1)));
        assert_eq!(wal.get(2).unwrap(), None);
    }
    // 3) 20-byte completion footer straddling sector boundary (`SDBE\0...` + zeros to EOF).
    {
        let dir = tempdir().unwrap();
        drop(LocalWal::open(dir.path()).unwrap());
        let mut torn = next.clone();
        let fstart = torn.len() - FOOTER;
        torn[fstart + 4..].fill(0);
        fs::write(
            dir.path().join("wal"),
            [&good[..], &torn, &[0u8; 64]].concat(),
        )
        .unwrap();
        let wal = LocalWal::open(dir.path()).unwrap();
        assert_eq!(wal.get(1).unwrap(), Some(frame(1)));
        assert_eq!(wal.get(2).unwrap(), None);
    }
    // 4) Non-zero corruption in completion footer of a complete frame MUST still fail closed.
    {
        let dir = tempdir().unwrap();
        drop(LocalWal::open(dir.path()).unwrap());
        let mut bad = next;
        let fstart = bad.len() - FOOTER;
        bad[fstart + 2] ^= 0x10;
        fs::write(dir.path().join("wal"), [&good[..], &bad].concat()).unwrap();
        assert!(LocalWal::open(dir.path()).is_err());
    }
}

#[test]
fn r2_failed_local_wal_list_has_no_duplicates_and_get_stays_consistent() {
    let dir = tempdir().unwrap();
    let mut wal = LocalWal::open(dir.path()).unwrap();
    wal.append(1, 1, frame(1)).unwrap();
    wal.seal().unwrap();
    // Simulate interrupted replace_active where pack 1..=1 and entries[1] both exist.
    wal.entries.insert(1, frame(1));
    wal.failed = true;
    let listed = wal.list().unwrap();
    assert_eq!(listed.len(), 1, "list() must deduplicate pack/entries overlap: {listed:?}");
    assert_eq!(wal.get(1).unwrap(), Some(frame(1)));
    assert!(wal.append(2, 1, frame(2)).is_err(), "failed WAL must still reject mutations");
}
