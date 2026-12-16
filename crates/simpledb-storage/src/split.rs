use crate::engine::{PrimaryStorage, StorageEngine};
use crate::manifest::{SstClipMeta, SstMeta};
use crate::prelude::*;
use crate::{prefix_end_ok, wal::WriteOp};
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    DATA_TAG_MVCC_WRITE, TENANT_NS_DATA,
    encode_mvcc_data_table_prefix as data_pfx, encode_mvcc_lock_table_prefix as lock_pfx,
    encode_mvcc_write_key_prefix as write_key_pfx, encode_mvcc_write_table_prefix as write_pfx,
    encode_table_all_data_prefix as all_pfx, parse_mvcc_lock_key, prefix_end,
    tenant_key_bounds_stack,
};
use simpledb_common::{Durability, config::ObjectStoreConfig as Ocfg};
use std::collections::{BTreeMap, HashSet};

def_struct! {
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SplitSnapshotDescriptor {
        pub split_id: String, pub source_cell_id: String, pub tenant_id: TenantId,
        pub table_id: TableId, pub cutover_lsn: Lsn, pub clip_start: Option<B>,
        pub clip_end: Option<B>, pub shared_ssts: Vec<SstMeta>,
        #[serde(default)] pub source_object_store_json: Option<String>,
        #[serde(default)] pub per_sst_clips: BTreeMap<String, (Option<B>, Option<B>)>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct SplitDeltaBatch {
        pub split_id: String, pub tenant_id: TenantId, pub from_lsn: Lsn,
        pub up_to_lsn: Lsn, pub ops: Vec<WriteOp>,
    }
}
fn bound_opt<T: Ord>(a: Option<T>, b: Option<T>, max: bool) -> Option<T> {
    match (a, b) {
        (Some(x), Some(y)) => Some(pick!(max => x.max(y) ; x.min(y))),
        (x, y) => x.or(y),
    }
}
def_fns! {
    // SEC-V20-6: Strict validation for split SST relative paths.
    pub fn is_valid_sst_path(p: &str) -> bool {
        p.starts_with("sst/") && p.ends_with(".sst") && !p.contains("..") && !p.contains('\\') && !p.contains('\0')
            && p.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'.'))
    }
    pub fn sst_overlaps_split_clip(s: &SstMeta, tid: TenantId, tbl: TableId, cs: Option<&[u8]>, ce: Option<&[u8]>) -> bool {
        let hit = |a: &[u8], b: &[u8]| a < b && s.max_user_key.as_ref() >= a && s.min_user_key.as_ref() < b;
        let (ts, ds) = (all_pfx(tid, tbl), data_pfx(tid, tbl));
        let cs = cs.map_or(ts.as_ref(), |c| ts.as_ref().max(c));
        ret_if!(prefix_end(&ts).is_some_and(|te| hit(cs, ce.map_or(&te, |c| te.as_ref().min(c)))), true);
        prefix_end(&ds).is_some_and(|de| hit(&ds, &de))
    }
    fn to_op(k: B, v: Option<B>) -> WriteOp { pick!(let Some(val) = v => WriteOp::put(k, val) ; WriteOp::del(k)) }
    // R2-SEC-6: Clamp `SstClipMeta` to `(desc.tenant_id, desc.table_id)`'s exact MVCC_WRITE `[ws, we)`.
    pub fn build_clip_meta(desc: &SplitSnapshotDescriptor, sst_id: &str) -> SstClipMeta {
        let ws = write_pfx(desc.tenant_id, desc.table_id);
        let (ps, pe) = desc.per_sst_clips.get(sst_id).map_or((None, None), |(s, e)| (s.clone(), e.clone()));
        SstClipMeta {
            clip_start: bound_opt(Some(ws.clone()), bound_opt(desc.clip_start.clone(), ps, true), true),
            clip_end: bound_opt(prefix_end(&ws), bound_opt(desc.clip_end.clone(), pe, false), false),
            shared_ref_id: Some(format!("{}:{}", desc.split_id, sst_id)),
        }
    }
}
impl PrimaryStorage {
    def_fns! {
    pub async fn export_zero_copy_split_snapshot(
        &self, sid: String, src_cell: String, tid: TenantId, tbl: TableId, cs: Option<B>, ce: Option<B>,
    ) -> R<SplitSnapshotDescriptor> {
        self.flush_memtable().await?;
        let (mut cutover_lsn, mut shared_ssts, mut per_sst_clips) = (0, Vec::new(), BTreeMap::new());
        self.try_update_split_manifest(|m| {
            (cutover_lsn, shared_ssts, per_sst_clips) = (m.last_flushed_ts, Vec::new(), BTreeMap::new());
            for s in m.l0_ssts.iter().chain(m.levels.iter().flatten()) {
                // STOR-P1-2: Respect per-SST `sst_clips` on cascaded splits without narrowing sibling SSTs.
                let ex = m.sst_clips.get(&s.id);
                let s0 = bound_opt(cs.clone(), ex.and_then(|c| c.clip_start.clone()), true);
                let e0 = bound_opt(ce.clone(), ex.and_then(|c| c.clip_end.clone()), false);
                cont_if!(s0.as_ref().zip(e0.as_ref()).is_some_and(|(a, b)| a >= b)
                    || !sst_overlaps_split_clip(s, tid, tbl, s0.as_deref(), e0.as_deref()));
                when!(ex.is_some() => _ = per_sst_clips.insert(s.id.clone(), (s0, e0)));
                shared_ssts.push(s.clone());
            }
            ret_if!(shared_ssts.is_empty(), false);
            m.retired_objects.retain(|o| !shared_ssts.iter().any(|s| s.path == o.path));
            for s in &shared_ssts {
                let e = m.sst_clips.entry(s.id.clone()).or_default();
                when!(e.shared_ref_id.is_none() => e.shared_ref_id = Some(format!("{sid}:src:{}", s.id)));
            }
            true
        }).await?;
        let cfg = self.object_store_config();
        let src_json = matches!(cfg, Ocfg::LocalFs { .. }).then(|| serde_json::to_string(cfg).ok()).flatten();
        Ok(SplitSnapshotDescriptor {
            split_id: sid, source_cell_id: src_cell, tenant_id: tid, table_id: tbl, cutover_lsn,
            clip_start: cs, clip_end: ce, shared_ssts, source_object_store_json: src_json, per_sst_clips,
        })
    }
    pub async fn install_zero_copy_split_ssts(&self, desc: &SplitSnapshotDescriptor) -> R<usize> {
        ret_if!(desc.shared_ssts.is_empty(), Ok(0));
        for s in &desc.shared_ssts {
            bail_if!(!is_valid_sst_path(&s.path), E::Forbidden(format!("invalid SST '{}'", s.path)));
        }
        let src = desc.source_object_store_json.as_deref()
            .and_then(|s| serde_json::from_str::<Ocfg>(s).ok())
            .filter(|c| matches!(c, Ocfg::LocalFs { .. }));
        let mut max_ts = desc.cutover_lsn;
        for s in &desc.shared_ssts {
            self.object_store().ensure_sst_from_source(&s.path, src.as_ref()).await?;
            max_ts = max_ts.max(s.max_ts);
        }
        // Advance LSN past shared split SSTs FIRST, then flush pre-existing lower-LSN MemTable
        // entries so no concurrent write can land in active MemTable with LSN <= max_ts.
        when!(max_ts > 0 => _ = self.advance_lsn_at_least(max_ts).await?);
        self.flush_memtable().await?;
        self.install_shared_split_ssts(desc).await?;
        Ok(desc.shared_ssts.len())
    }
    pub async fn export_split_delta(
        &self, split_id: String, tid: TenantId, tbl: TableId, after_lsn: Lsn,
        cs: Option<&[u8]>, ce: Option<&[u8]>,
    ) -> R<SplitDeltaBatch> {
        let up_to_lsn = self.visible_lsn();
        self.ensure_external_read_durable(up_to_lsn).await?;
        let (ws, ds, ls) = (write_pfx(tid, tbl), data_pfx(tid, tbl), lock_pfx(tid, tbl));
        let (we, de, le) = (prefix_end_ok(&ws)?, prefix_end_ok(&ds)?, prefix_end_ok(&ls)?);
        let (es, ee) = (cs.map_or(ws.as_ref(), |c| ws.as_ref().max(c)), ce.map_or(we.as_ref(), |c| we.as_ref().min(c)));
        let (ds_c, de_c) = {
            let mut d_lo = ds.to_vec();
            if es.len() > 15 && es[14] == DATA_TAG_MVCC_WRITE {
                d_lo.extend_from_slice(&es[15..]);
            }
            let d_hi = if ee.len() >= 15 && ee[14] == DATA_TAG_MVCC_WRITE {
                let mut v = ds.to_vec();
                v.extend_from_slice(&ee[15..]);
                v
            } else {
                de.to_vec()
            };
            (d_lo, d_hi)
        };
        let mut ops = Vec::new();
        if es < ee {
            if up_to_lsn > after_lsn {
                for (s, e) in [(es, ee), (ds_c.as_slice(), de_c.as_slice())] {
                    if s < e {
                        let ch = self.scan_changes_since(s, e, after_lsn, up_to_lsn).await?;
                        ops.extend(ch.into_iter().map(|(k, v)| to_op(k, v)));
                    }
                }
            }
            // STOR-P1-2: Emit all live locks in `[es, ee)` at `up_to_lsn` plus post-cutover deletes.
            let in_clip = |k: &[u8]| {
                parse_mvcc_lock_key(k).is_none_or(|(_, _, lk)| {
                    let wp = write_key_pfx(tid, tbl, lk);
                    prefix_end(&wp).as_deref().is_none_or(|p| p > es) && wp.as_ref() < ee
                })
            };
            let mut live = HashSet::new();
            for (k, v) in self.scan_raw(&ls, &le, up_to_lsn).await? {
                cont_if!(!in_clip(&k));
                live.insert(k.clone());
                ops.push(WriteOp::put(k, v));
            }
            if up_to_lsn > after_lsn {
                for (k, v) in self.scan_changes_since(&ls, &le, after_lsn, up_to_lsn).await? {
                    cont_if!(v.is_some() || !in_clip(&k) || !live.insert(k.clone()));
                    ops.push(WriteOp::del(k));
                }
            }
        }
        Ok(SplitDeltaBatch { split_id, tenant_id: tid, from_lsn: after_lsn, up_to_lsn, ops })
    }
    pub async fn apply_split_delta(&self, batch: SplitDeltaBatch) -> R<Lsn> {
        ret_if!(batch.ops.is_empty(), Ok(self.visible_lsn()));
        let (pfx, end, elen) = tenant_key_bounds_stack(batch.tenant_id);
        for op in &batch.ops {
            let k = op.key().as_ref();
            bail_if!(
                k < pfx.as_slice() || k >= &end[..elen] || k.len() <= 9 || k[9] != TENANT_NS_DATA,
                E::Forbidden(format!("cross-tenant or non-data split delta for {}", batch.tenant_id))
            );
        }
        self.commit_batch(batch.tenant_id, batch.ops, Durability::Sync).await
    }
    }
}
