//! One point-in-time domain per distributed catalog.
use crate::dist_txn::meta_target;
use crate::{DistributedRuntime, conflict_err, int_err, sem_err, sto_err};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{DbError, DbResult};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use simpledb_storage::RowVersion;
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

pub(crate) const LIMIT: usize = 64 << 20;
const MAGIC: &[u8] = b"SDB2PIT1";
dto! {
    struct TableHistory { meta: GlobalTableMeta, versions: Vec<RowVersion> }
    struct Archive { tenant: String, first: u64, last: u64, tables: Vec<TableHistory> }
}
fns! {
    fn mk_arch(tenant: &str, first: u64, last: u64) -> Archive { Archive { tenant: tenant.into(), first, last, tables: Vec::new() } }
    fn mk_hist(meta: GlobalTableMeta, versions: Vec<RowVersion>) -> TableHistory { TableHistory { meta, versions } }
    fn decode_archive(body: &[u8], at: Option<u64>) -> DbResult<(Archive, u64)> {
        let bad_hdr = body.len() <= 40 || body.len() > LIMIT || !body.starts_with(MAGIC) || Sha256::digest(&body[40..])[..] != body[8..40];
        bail_if!(bad_hdr, sem_err("invalid archive format or checksum"));
        let arch: Archive = bincode_decode_rpc(&body[40..])?;
        let ts = at.unwrap_or(arch.last);
        let bad_arch = arch.first == 0 || !(arch.first..=arch.last).contains(&ts) || arch.tables.is_empty() || arch.tables.len() > 100;
        bail_if!(bad_arch, sem_err("invalid archive or restore timestamp outside window"));
        Ok((arch, ts))
    }
    fn decode_table_rows(m: &GlobalTableMeta, versions: Vec<RowVersion>, last: u64, ts: u64) -> DbResult<Vec<simpledb_common::Row>> {
        let mut vers = BTreeMap::<Bytes, (u64, Option<Bytes>)>::new();
        for v in versions {
            bail_if!(v.key.first() != Some(&simpledb_common::codec::MVCC_SUBTAG_ROW) || v.commit_ts > last, sem_err("bad archived row"));
            if v.commit_ts <= ts {
                let slot = vers.entry(v.key).or_insert((0, None));
                bail_if!(slot.0 == v.commit_ts, sem_err("duplicate version"));
                when!(v.commit_ts > slot.0 => *slot = (v.commit_ts, v.value));
            }
        }
        vers.into_values().filter_map(|(_, v)| v).map(|v| simpledb_sql::dist_cell::decode_row_inline(&m.schema, &v)).collect()
    }
}

impl DistributedRuntime {
    afns! {
        pub(crate) async fn backup(&self, tenant: &str) -> DbResult<(Bytes, u64, u64)> {
            with_guard!(_g = self.acquire(None, true).await?; Duration::from_secs(90) => {
                let ver = self.catalog.refresh().await?;
                let mut tables = self.catalog.cached_tables();
                tables.retain(|m| m.tenant_slug.eq_ignore_ascii_case(tenant));
                tables.sort_by_key(|m| m.schema.table_id);
                bail_if!(tables.is_empty() || tables.len() > 100, sem_err("backup requires 1..100 distributed tables, incl. global indexes"));
                self.drain_prewrites(&tables).await?;
                let last = self.tso.allocate().await?.as_u64();
                let fence = self.tso.bootstrap.number(Control::HistoryFence(ver, 0)).await?;
                let gc = self.tso.bootstrap.number(Control::Gc(0)).await?;
                let mut first = if fence == 0 { last } else { fence.max(gc.saturating_add(1)) };
                for m in &tables { first = first.max(m.schema.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?.readable_since); }
                bail_if!(first > last, sem_err("no retained snapshot"));
                let (mut arch, mut rem) = (mk_arch(tenant, first, last), LIMIT - 40);
                for meta in tables {
                    let mut versions = Vec::new();
                    for cid in meta.schema.partition.as_ref().unwrap().distinct_cell_ids() {
                        let req = DistRpcReq::History(meta_target(&meta), first, last, rem as u64);
                        let DistRpcResp::History(mut vals) = self.rpc_cell(&cid, &req).await? else { return Err(int_err("missing table history")) };
                        let sz = bincode::serialized_size(&vals).map_err(|_| sem_err("unencodable history"))? as usize;
                        rem = rem.checked_sub(sz).ok_or_else(|| sem_err("archive too large"))?;
                        versions.append(&mut vals);
                    }
                    arch.tables.push(mk_hist((*meta).clone(), versions));
                }
                let mut out = Vec::from(MAGIC);
                out.resize(40, 0);
                bincode::serialize_into(&mut out, &arch).map_err(sto_err)?;
                bail_if!(out.len() > LIMIT, sem_err("archive exceeds 64 MiB"));
                let digest = Sha256::digest(&out[40..]);
                out[8..40].copy_from_slice(&digest);
                Ok((Bytes::from(out), first, last))
            }).map_err(|_| DbError::LockWaitTimeout)?
        }
        pub(crate) async fn restore(&self, body: &[u8], at: Option<u64>) -> DbResult<serde_json::Value> {
            let (arch, ts) = decode_archive(body, at)?;
            with_guard!(g = self.acquire(None, true).await?; Duration::from_secs(90) => self.install_archive(&g, arch, ts).await).map_err(|_| DbError::LockWaitTimeout)?
        }
        async fn install_archive(&self, guard: &crate::control::Access, mut arch: Archive, ts: u64) -> DbResult<serde_json::Value> {
            self.catalog.refresh().await?;
            let slug = &arch.tenant;
            bail_if!(self.catalog.cached_tables().iter().any(|m| m.tenant_slug.eq_ignore_ascii_case(slug)), conflict_err("restore requires an empty distributed tenant"));
            let (cells, mut names, mut ids) = (self.cell_ids(), HashSet::new(), HashSet::new());
            for entry in &arch.tables {
                let m = &entry.meta;
                let p = m.schema.partition.as_ref().ok_or_else(|| sem_err("not partitioned"))?;
                p.validate_against_schema(&m.schema)?;
                let bad = !m.tenant_slug.eq_ignore_ascii_case(slug) || m.schema.primary_key.is_empty() || m.db_name.is_empty() || m.schema.name.is_empty() || p.readable_since > ts || !ids.insert(m.schema.table_id) || !names.insert((m.db_name.to_lowercase(), m.schema.name.to_lowercase()));
                bail_if!(bad, sem_err("invalid archive table identity"));
                for c in p.distinct_cell_ids() { self.cell_pool(&c)?; }
            }
            let mut renames = BTreeMap::new();
            for entry in &mut arch.tables {
                let m = &mut entry.meta;
                let gid = self.catalog.store().alloc_global_table_id().await?;
                for idx in m.schema.indexes.iter().filter(|i| i.is_global) {
                    let old = Self::global_index_table_name(m.schema.table_id, &idx.name);
                    bail_if!(!names.contains(&(m.db_name.to_lowercase(), old.clone())), sem_err("missing global index"));
                    renames.insert(old, Self::global_index_table_name(gid, &idx.name));
                }
                m.schema.table_id = gid;
                let p = m.schema.partition.as_mut().unwrap();
                (p.storage_id, p.previous_storage_id) = (0, 0);
            }
            let mut targets = Vec::with_capacity(arch.tables.len());
            for e in &mut arch.tables {
                let m = &mut e.meta;
                if m.schema.name.starts_with("__gidx_") { m.schema.name = renames.remove(&m.schema.name).ok_or_else(|| sem_err("unowned index table"))?; }
                targets.push((m.db_name.clone(), m.schema.name.clone()));
            }
            let mut tenant_id = None;
            for c in &cells {
                let DistRpcResp::Ok(id, _) = self.rpc_cell(c, &DistRpcReq::RestoreCheck(slug.clone(), targets.clone())).await? else { return Err(sem_err("restore preflight failed")); };
                tenant_id.get_or_insert(id);
            }
            let job = self.prepare_ddl(guard, arch.tables.iter().map(|e| (&e.meta, false))).await?;
            let (mut ready, mut count) = (Vec::with_capacity(arch.tables.len()), 0);
            for entry in arch.tables {
                let mut m = entry.meta;
                m.tenant_id = tenant_id.ok_or_else(|| sem_err("no destination"))?;
                let rows = decode_table_rows(&m, entry.versions, arch.last, ts)?;
                when!(!m.schema.name.starts_with("__gidx_") => count += rows.len());
                self.load_generation(job.id, slug, &mut m.schema, rows).await?;
                ready.push(m);
            }
            let cut = self.tso.allocate().await?.as_u64();
            for m in &mut ready { m.schema.partition.as_mut().unwrap().readable_since = cut; }
            self.publish_ddl(guard, &job, ready).await?;
            Ok(serde_json::json!({ "tenant": slug, "restored_ts": ts, "rows": count, "readable_since": cut }))
        }
    }
}
