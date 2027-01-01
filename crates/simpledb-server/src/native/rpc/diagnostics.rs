//! Keep the positional v1 status payload intact.
//!
//! Older servers may append a legacy trailing overlap diagnostics extension
//! after the v1 `DbResult<Reply::Info>` bincode frame. `decode_info` accepts
//! and gracefully ignores any such legacy trailing bytes during rolling upgrades,
//! while new servers emit only the clean v1 frame.
use super::*;
use bincode::Options as _;

pub(super) fn encode_info(result: &DbResult<Reply>) -> DbResult<Vec<u8>> {
    encode(result)
}

pub(super) fn decode_info(mut bytes: &[u8]) -> DbResult<DbResult<Reply>> {
    let result: DbResult<Reply> = bincode::options()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(crate::internal_dist::MAX_DIST_RPC_BYTES)
        .deserialize_from(&mut bytes)
        .map_err(crate::cor_err)?;
    if !bytes.is_empty() && !matches!(result, Ok(Reply::Info(_))) {
        return Err(wrong());
    }
    Ok(result)
}

#[test]
fn status_codec_round_trips_and_ignores_legacy_trailing_overlap_bytes() {
    let id = uuid::Uuid::new_v4();
    let mut info: Info = serde_json::from_value(serde_json::json!({
        "node": 1, "native_format": 1, "store_id": id, "instance": id, "revision": 1,
        "available": 1, "disk": 2, "copy": simpledb_consensus::CopyStats::default(),
        "bytes": {}, "restoring": [], "mount_errors": {},
        "identity": {"cluster_uuid": id, "generation": 1}, "groups": [],
        "baseline": Baseline::default(), "read_replies": 123,
        "clock": {"batches": 0, "requests": 0, "proposals": 0, "queue_us": 0, "wait_us": 0},
        "objects": simpledb_storage::store::ObjectStoreMetricsSnapshot::default(),
        "pipelines": {}, "lsm": {}, "streams": {}, "meta_initialized": true, "sql_ready": true,
    }))
    .unwrap();
    info.optimizations = Optimizations::parse("ready,point").unwrap();
    for group in [3, 2] {
        info.groups.push(Status {
            group,
            ..Default::default()
        });
    }
    let reply = Ok(Reply::Info(Box::new(info)));
    let clean = encode_info(&reply).unwrap();

    // Simulate an older peer appending the retired Diagnostics::Overlap tail after Reply::Info.
    #[derive(Serialize)]
    struct LegacyOverlapStats {
        fields: [u64; 12],
    }
    #[derive(Serialize)]
    enum LegacyDiagnostics {
        Overlap {
            ready_read_overlap: bool,
            overlap_commit_hint: bool,
            groups: BTreeMap<u64, LegacyOverlapStats>,
        },
    }
    let legacy_wire = encode(&(
        &reply,
        LegacyDiagnostics::Overlap {
            ready_read_overlap: true,
            overlap_commit_hint: true,
            groups: BTreeMap::from([
                (3, LegacyOverlapStats { fields: [15; 12] }),
                (2, LegacyOverlapStats { fields: [10; 12] }),
            ]),
        },
    ))
    .unwrap();
    assert!(legacy_wire.len() > clean.len());

    for wire in [&clean, &legacy_wire] {
        let Reply::Info(status) = decode_info(wire).unwrap().unwrap() else {
            panic!("expected Info reply")
        };
        assert!(status.optimizations.ready && status.optimizations.point);
        assert!(status.sql_ready && status.read_replies == 123);
        assert_eq!(status.groups.len(), 2);
        let cli = serde_json::to_value(status).unwrap();
        assert!(cli["optimizations"].get("ready_read_overlap").is_none());
        assert!(cli["optimizations"].get("overlap_commit_hint").is_none());
        assert!(cli["groups"][0].get("overlap").is_none());
    }

    // Truncated v1 payload must still be rejected.
    assert!(decode_info(&clean[..clean.len() - 1]).is_err());

    // Non-Info replies with unexpected trailing bytes must still be rejected.
    let mut non_info = encode(&Ok::<Reply, DbError>(Reply::Confirmed)).unwrap();
    non_info.extend_from_slice(&[1, 2, 3, 4]);
    assert!(decode_info(&non_info).is_err());
}
