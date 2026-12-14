//! P3 Cloud-Native Zero-Copy S3 Online Partition Split primitives.

use crate::engine::{PrimaryStorage, StorageEngine};
use crate::manifest::{SstClipMeta, SstMeta};
use crate::wal::WriteOp;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    encode_mvcc_data_table_prefix, encode_mvcc_lock_table_prefix, encode_mvcc_write_table_prefix,
    encode_table_all_data_prefix, is_mvcc_lock_key, prefix_end, tenant_key_bounds_stack,
};
use simpledb_common::config::ObjectStoreConfig;
use simpledb_common::{DbError, DbResult, Durability, Lsn, TableId, TenantId};

/// SEC-V20-6: Strict validation for split SST relative paths (`sst/.../*.sst`, no traversal/NUL).
pub fn is_valid_sst_path(path: &str) -> bool {
    path.starts_with("sst/")
        && path.ends_with(".sst")
        && !path.contains("..")
        && !path.contains('\\')
        && !path.contains('\0')
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'.'))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitSnapshotDescriptor {
    pub split_id: String,
    pub source_cell_id: String,
    pub tenant_id: TenantId,
    pub table_id: TableId,
    pub cutover_lsn: Lsn,
    pub clip_start: Option<Bytes>,
    pub clip_end: Option<Bytes>,
    pub shared_ssts: Vec<SstMeta>,
    #[serde(default)]
    pub source_object_store_json: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitDeltaBatch {
    pub split_id: String,
    pub tenant_id: TenantId,
    pub from_lsn: Lsn,
    pub up_to_lsn: Lsn,
    pub ops: Vec<WriteOp>,
}

/// BUG-V20-4c: Overlaps `[eff_start, eff_end)` OR this table's `DATA_TAG_MVCC_DATA` (`0x07`) range.
pub fn sst_overlaps_split_clip(
    sst: &SstMeta,
    tid: TenantId,
    tbl: TableId,
    cs: Option<&[u8]>,
    ce: Option<&[u8]>,
) -> bool {
    let hit = |s: &[u8], e: &[u8]| {
        s < e && sst.max_user_key.as_ref() >= s && sst.min_user_key.as_ref() < e
    };
    let ts = encode_table_all_data_prefix(tid, tbl);
    if let Some(te) = prefix_end(&ts)
        && hit(
            cs.map_or(&ts, |c| ts.as_ref().max(c)),
            ce.map_or(&te, |c| te.as_ref().min(c)),
        )
    {
        return true;
    }
    let ds = encode_mvcc_data_table_prefix(tid, tbl);
    prefix_end(&ds).is_some_and(|de| hit(&ds, &de))
}

impl PrimaryStorage {
    pub async fn export_zero_copy_split_snapshot(
        &self,
        split_id: String,
        source_cell_id: String,
        tenant_id: TenantId,
        table_id: TableId,
        clip_start: Option<Bytes>,
        clip_end: Option<Bytes>,
    ) -> DbResult<SplitSnapshotDescriptor> {
        self.flush_memtable().await?;
        let (cutover_lsn, m) = (self.visible_lsn(), self.current_manifest_snapshot());
        let shared_ssts = m
            .l0_ssts
            .iter()
            .chain(m.levels.iter().flatten())
            .filter(|s| {
                sst_overlaps_split_clip(
                    s,
                    tenant_id,
                    table_id,
                    clip_start.as_deref(),
                    clip_end.as_deref(),
                )
            })
            .cloned()
            .collect();
        Ok(SplitSnapshotDescriptor {
            split_id,
            source_cell_id,
            tenant_id,
            table_id,
            cutover_lsn,
            clip_start,
            clip_end,
            shared_ssts,
            // SEC-V20-6: Only serialize LocalFs root for same-host O(1) hardlink; never transmit cloud credentials over RPC.
            source_object_store_json: match self.object_store_config() {
                ObjectStoreConfig::LocalFs { .. } => {
                    serde_json::to_string(self.object_store_config()).ok()
                }
                _ => None,
            },
        })
    }
    pub async fn install_zero_copy_split_ssts(
        &self,
        desc: &SplitSnapshotDescriptor,
    ) -> DbResult<usize> {
        if desc.shared_ssts.is_empty() {
            return Ok(0);
        }
        for sst in &desc.shared_ssts {
            if !is_valid_sst_path(&sst.path) {
                return Err(DbError::Forbidden(format!(
                    "invalid split SST path '{}'",
                    sst.path
                )));
            }
        }
        let src_cfg: Option<ObjectStoreConfig> = desc
            .source_object_store_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<ObjectStoreConfig>(s).ok())
            .filter(|c| matches!(c, ObjectStoreConfig::LocalFs { .. }));
        let mut max_ts = desc.cutover_lsn;
        for sst in &desc.shared_ssts {
            self.object_store()
                .ensure_sst_from_source(&sst.path, src_cfg.as_ref())
                .await?;
            max_ts = max_ts.max(sst.max_ts);
        }
        self.install_shared_split_ssts(desc).await?;
        if max_ts > 0 {
            let _ = self.advance_lsn_at_least(max_ts).await?;
        }
        Ok(desc.shared_ssts.len())
    }
    pub async fn export_split_delta(
        &self,
        split_id: String,
        tenant_id: TenantId,
        table_id: TableId,
        after_lsn: Lsn,
        cs: Option<&[u8]>,
        ce: Option<&[u8]>,
    ) -> DbResult<SplitDeltaBatch> {
        let up_to_lsn = self.visible_lsn();
        let (ws, ds, ls) = (
            encode_mvcc_write_table_prefix(tenant_id, table_id),
            encode_mvcc_data_table_prefix(tenant_id, table_id),
            encode_mvcc_lock_table_prefix(tenant_id, table_id),
        );
        let pe =
            |p: &Bytes| prefix_end(p).ok_or_else(|| DbError::Internal("prefix overflow".into()));
        let (we, de, le) = (pe(&ws)?, pe(&ds)?, pe(&ls)?);
        let (es, ee) = (
            cs.map_or(ws.as_ref(), |c| ws.as_ref().max(c)),
            ce.map_or(we.as_ref(), |c| we.as_ref().min(c)),
        );
        let mut ops = Vec::new();
        if es < ee && up_to_lsn > after_lsn {
            for (s, e) in [(es, ee), (ds.as_ref(), de.as_ref())] {
                for (key, v) in self.scan_changes_since(s, e, after_lsn, up_to_lsn).await? {
                    ops.push(match v {
                        Some(value) => WriteOp::Put { key, value },
                        None => WriteOp::Delete { key },
                    });
                }
            }
        }
        for (key, value) in self.scan_raw(&ls, &le, up_to_lsn).await? {
            ops.push(WriteOp::Put { key, value });
        }
        Ok(SplitDeltaBatch {
            split_id,
            tenant_id,
            from_lsn: after_lsn,
            up_to_lsn,
            ops,
        })
    }
    pub async fn apply_split_delta(&self, batch: SplitDeltaBatch) -> DbResult<Lsn> {
        if batch.ops.is_empty() {
            return Ok(self.visible_lsn());
        }
        // SEC-V20-6: Enforce strict tenant key-prefix boundary before committing split delta ops.
        let (prefix, end, end_len) = tenant_key_bounds_stack(batch.tenant_id);
        for op in &batch.ops {
            let k = op.key().as_ref();
            if k < prefix.as_slice() || k >= &end[..end_len] {
                return Err(DbError::Forbidden(format!(
                    "cross-tenant split delta key denied for tenant {}",
                    batch.tenant_id
                )));
            }
        }
        let locks: Vec<_> = batch
            .ops
            .iter()
            .filter(|o| is_mvcc_lock_key(o.key()))
            .map(|o| match o {
                WriteOp::Put { key, value } => (key.clone(), Some(value.clone())),
                WriteOp::Delete { key } => (key.clone(), None),
            })
            .collect();
        let lsn = self
            .commit_batch(batch.tenant_id, batch.ops, Durability::Sync)
            .await?;
        if let Some(lt) = self.lock_table() {
            for (k, v) in locks {
                lt.apply_wal_lock_op(&k, v.as_ref());
            }
        }
        Ok(lsn)
    }
}

/// R2-SEC-6: Always clamp `SstClipMeta` to `(desc.tenant_id, desc.table_id)`'s exact `MVCC_WRITE`
/// range `[ws, we)` so a shared multi-table/multi-tenant SST can NEVER leak sibling tables or tenants
/// even when `clip_end` is `None` (`MAXVALUE`) or `clip_start` is `None` (non-leading PK split).
pub fn build_clip_meta(desc: &SplitSnapshotDescriptor, sst_id: &str) -> SstClipMeta {
    let ws = encode_mvcc_write_table_prefix(desc.tenant_id, desc.table_id);
    let we = prefix_end(&ws);
    let eff_start = Some(desc.clip_start.as_ref().map_or_else(
        || ws.clone(),
        |c| {
            if c.as_ref() > ws.as_ref() {
                c.clone()
            } else {
                ws.clone()
            }
        },
    ));
    let eff_end = match (&desc.clip_end, we) {
        (Some(c), Some(w)) => Some(if c.as_ref() < w.as_ref() {
            c.clone()
        } else {
            w
        }),
        (Some(c), None) => Some(c.clone()),
        (None, Some(w)) => Some(w),
        (None, None) => None,
    };
    SstClipMeta {
        clip_start: eff_start,
        clip_end: eff_end,
        shared_ref_id: Some(format!("{}:{}", desc.split_id, sst_id)),
    }
}
