//! Keep the positional v1 status payload intact. Older bincode readers accept
//! a trailing extension, and a pre-extension server sends only the prefix.
//! Both pieces are covered by the same authenticated response.
use super::*;
use bincode::Options as _;
use serde::Serializer;
use simpledb_consensus::OverlapStats;

#[derive(Serialize, Deserialize)]
enum Diagnostics {
    Overlap {
        ready_read_overlap: bool,
        overlap_commit_hint: bool,
        groups: BTreeMap<u64, OverlapStats>,
    },
}

pub(super) fn encode_info(result: &DbResult<Reply>, info: &Info) -> DbResult<Vec<u8>> {
    let tail = Diagnostics::Overlap {
        ready_read_overlap: info.optimizations.ready_read_overlap,
        overlap_commit_hint: info.optimizations.overlap_commit_hint,
        groups: info.groups.iter().map(|g| (g.group, g.overlap)).collect(),
    };
    encode(&(result, tail))
}

pub(super) fn decode_info(mut bytes: &[u8]) -> DbResult<DbResult<Reply>> {
    let mut result = bincode::options()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(crate::internal_dist::MAX_DIST_RPC_BYTES)
        .deserialize_from(&mut bytes)
        .map_err(crate::cor_err)?;
    if bytes.is_empty() {
        return Ok(result);
    }
    let Ok(Reply::Info(info)) = &mut result else {
        return Err(wrong());
    };
    let Diagnostics::Overlap {
        ready_read_overlap,
        overlap_commit_hint,
        mut groups,
    } = bincode::options()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(crate::internal_dist::MAX_DIST_RPC_BYTES)
        .deserialize(bytes)
        .map_err(crate::cor_err)?;
    info.optimizations.ready_read_overlap = ready_read_overlap;
    info.optimizations.overlap_commit_hint = overlap_commit_hint;
    if groups.len() != info.groups.len() {
        return Err(wrong());
    }
    for g in &mut info.groups {
        g.overlap = groups.remove(&g.group).ok_or_else(wrong)?;
    }
    Ok(result)
}

// native-status renders diagnostics alongside their original group/flags.
pub(super) fn groups<S: Serializer>(value: &[Status], s: S) -> Result<S::Ok, S::Error> {
    if !s.is_human_readable() {
        return value.serialize(s);
    }
    #[derive(Serialize)]
    struct Group<'a> {
        #[serde(flatten)]
        status: &'a Status,
        overlap: OverlapStats,
    }
    s.collect_seq(value.iter().map(|status| Group {
        status,
        overlap: status.overlap,
    }))
}

pub(super) fn options<S: Serializer>(value: &Optimizations, s: S) -> Result<S::Ok, S::Error> {
    if !s.is_human_readable() {
        return value.serialize(s);
    }
    #[derive(Serialize)]
    struct Flags<'a> {
        #[serde(flatten)]
        options: &'a Optimizations,
        ready_read_overlap: bool,
        overlap_commit_hint: bool,
    }
    Flags {
        options: value,
        ready_read_overlap: value.ready_read_overlap,
        overlap_commit_hint: value.overlap_commit_hint,
    }
    .serialize(s)
}

#[test]
fn extended_status_preserves_legacy_fields_and_round_trips_per_group_diagnostics() {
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
    info.optimizations =
        Optimizations::parse("ready,point,ready_read_overlap,overlap_commit_hint").unwrap();
    for group in [3, 2] {
        let mut s = Status {
            group,
            ..Default::default()
        };
        s.overlap.points = group * 5;
        info.groups.push(s);
    }
    let reply = Ok(Reply::Info(Box::new(info)));
    let Ok(Reply::Info(info)) = &reply else {
        unreachable!()
    };
    let old = encode(&reply).unwrap();
    let new = encode_info(&reply, info).unwrap();
    // Simulate a pre-extension legacy reader (which allowed trailing bytes on v1 replies).
    let legacy_decoded: DbResult<Reply> = bincode::options()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(crate::internal_dist::MAX_DIST_RPC_BYTES)
        .deserialize(&new)
        .unwrap();
    for decoded in [decode_info(&old).unwrap(), legacy_decoded] {
        let Reply::Info(status) = decoded.unwrap() else {
            panic!()
        };
        assert!(status.optimizations.ready && !status.optimizations.ready_read_overlap);
        assert!(status.sql_ready && status.read_replies == 123);
    }
    let Reply::Info(status) = decode_info(&new).unwrap().unwrap() else {
        panic!()
    };
    assert_eq!(status.optimizations, info.optimizations);
    let cli = serde_json::to_value(status).unwrap();
    assert_eq!(cli["optimizations"]["overlap_commit_hint"], true);
    assert_eq!(cli["groups"][0]["overlap"]["points"], 15);
    assert_eq!(cli["groups"][1]["overlap"]["points"], 10);
    assert!(decode_info(&new[..new.len() - 1]).is_err());
}
