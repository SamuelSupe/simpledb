use crate::server::{AppState, NodeRuntime};
use base64::Engine as _;
use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Serialize, Serializer};
use simpledb_catalog::{TableSchema, TriggerSchema, ViewSchema};
use simpledb_common::codec::{
    BlobRef, decode_datum_memcomparable, decode_row_into, encode_blob_key, encode_table_row_prefix,
    prefix_end,
};
use simpledb_common::jsonb::Jsonb;
use simpledb_common::{
    Datum, DbError, DbResult, Epoch, Lsn, NodeRole, Privilege, TenantContext, TenantId,
    now_unix_ms, short_id,
};
use simpledb_sql::QueryQos;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
pub const DUMP_PIN_PREFIX: &str = "dump_";
const DEFAULT_DUMP_SESSION_IDLE_TTL_SECS: u64 = 60;
const MAX_DUMP_SESSION_IDLE_TTL_SECS: u64 = 3600;
const MAX_DUMP_SESSIONS_PER_TENANT: usize = 32;
const MAX_DUMP_SESSIONS_GLOBAL: usize = 256;
const DEFAULT_DUMP_BATCH_ROWS: usize = 500;
const MAX_DUMP_BATCH_ROWS: usize = 4096;
const DEFAULT_DUMP_BATCH_BYTES: usize = 4 * 1024 * 1024;
const MAX_DUMP_BATCH_BYTES: usize = 8 * 1024 * 1024;
const MIN_DUMP_BATCH_BYTES: usize = 16 * 1024;
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct CreateDumpSessionRequest {
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub as_of_lsn: Option<Lsn>,
    #[serde(default)]
    pub ttl_secs: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DumpColumnInfo {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DumpTableInfo {
    pub name: String,
    pub ddl: String,
    pub columns: Vec<DumpColumnInfo>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DumpViewInfo {
    pub name: String,
    pub ddl: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DumpTriggerInfo {
    pub name: String,
    pub ddl: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DumpDdlItem {
    pub table: String,
    pub sql: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateDumpSessionResponse {
    pub session_id: String,
    pub as_of_lsn: Lsn,
    pub expires_in_secs: u64,
    pub tables: Vec<DumpTableInfo>,
    #[serde(default)]
    pub sequence_ddls: Vec<DumpDdlItem>,
    #[serde(default)]
    pub foreign_key_ddls: Vec<DumpDdlItem>,
    pub views: Vec<DumpViewInfo>,
    pub triggers: Vec<DumpTriggerInfo>,
    pub node_role: NodeRole,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DumpScanRequest {
    pub table: String,
    #[serde(default)]
    pub after_key_b64: Option<String>,
    #[serde(default)]
    pub max_rows: Option<usize>,
    #[serde(default)]
    pub max_bytes: Option<usize>,
}
pub struct DumpScanOutput {
    pub body: Bytes,
    pub row_count: u64,
    pub as_of_lsn: Lsn,
    pub database: String,
}
/// BUG-41c & BUG-81: disambiguate JSON `null` and real `{"$smdb_json_null": ...}` / `{"$smdb_json": ...}` objects on dump wire.
pub struct DumpDatum<'a>(pub &'a Datum);
impl Serialize for DumpDatum<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if let Datum::Jsonb(j) = self.0 {
            let r = j.as_ref();
            if r.tag() == 0 {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("$smdb_json_null", &true)?;
                return SerializeMap::end(m);
            }
            if r.object_len() == Some(1)
                && (r.get_field("$smdb_json_null").is_some() || r.get_field("$smdb_json").is_some())
            {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("$smdb_json", &r.to_serde_value())?;
                return SerializeMap::end(m);
            }
        }
        self.0.serialize(s)
    }
}
struct DumpSession {
    session_id: String,
    pin_name: String,
    tenant_id: TenantId,
    principal: String,
    database: String,
    snap_lsn: Lsn,
    writer_epoch: Epoch,
    tables: HashMap<String, Arc<TableSchema>>,
    idle_ttl_ms: u64,
    last_active_ms: AtomicU64,
    in_flight: AtomicUsize,
    closed: AtomicBool,
}
struct InFlightGuard {
    session: Arc<DumpSession>,
}
impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.session
            .last_active_ms
            .store(now_unix_ms(), Ordering::Release);
        self.session.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}
#[derive(Default)]
pub struct DumpSessionManager {
    sessions: DashMap<String, Arc<DumpSession>>,
}
impl DumpSessionManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn active_count(&self) -> usize {
        self.sessions.len()
    }
    fn check_limits(&self, tenant: &TenantContext) -> DbResult<()> {
        if self.sessions.len() >= MAX_DUMP_SESSIONS_GLOBAL {
            return Err(DbError::ServerBusy(format!(
                "too many concurrent dump sessions (limit {MAX_DUMP_SESSIONS_GLOBAL})"
            )));
        }
        if self
            .sessions
            .iter()
            .filter(|e| e.value().tenant_id == tenant.tenant_id)
            .count()
            >= MAX_DUMP_SESSIONS_PER_TENANT
        {
            return Err(DbError::RateLimited(format!(
                "tenant '{}' exceeded max concurrent dump sessions ({MAX_DUMP_SESSIONS_PER_TENANT})",
                tenant.tenant_slug
            )));
        }
        Ok(())
    }
    pub async fn create_session(
        &self,
        rt: &NodeRuntime,
        tenant: &TenantContext,
        database: String,
        as_of_lsn: Option<Lsn>,
        ttl_secs: Option<u64>,
    ) -> DbResult<CreateDumpSessionResponse> {
        if rt.role != NodeRole::Primary {
            return Err(DbError::ReadOnly);
        }
        if !tenant.can_see_database(&database) {
            return Err(DbError::Forbidden(format!(
                "access denied to database '{database}'"
            )));
        }
        self.check_limits(tenant)?;
        let storage = rt.sql.storage();
        let snap_lsn = match as_of_lsn {
            Some(a) => {
                let (vis, min_gc) = (storage.visible_lsn(), storage.min_retained_gc_ts());
                if a > vis {
                    return Err(DbError::SemanticError(format!(
                        "as_of_lsn {a} exceeds current visible_lsn {vis}"
                    )));
                }
                if a < min_gc {
                    return Err(DbError::Storage(format!(
                        "as_of_lsn {a} precedes compacted GC watermark {min_gc} (historical MVCC versions were pruned)"
                    )));
                }
                storage.ensure_external_read_durable(a).await?;
                a
            }
            None => {
                let vis = storage.visible_lsn();
                storage.ensure_external_read_durable(vis).await?;
                storage.durable_lsn()
            }
        };
        let (session_id, idle_ttl) = (short_id("dmp", 16), resolve_idle_ttl(ttl_secs));
        let pin_name = format!("{DUMP_PIN_PREFIX}{session_id}");
        storage.pin_snapshot(pin_name.clone(), snap_lsn).await?;
        let init_res: DbResult<(CreateDumpSessionResponse, HashMap<String, Arc<TableSchema>>)> = async {
            let post_gc = storage.min_retained_gc_ts();
            if snap_lsn < post_gc { return Err(DbError::Storage(format!("as_of_lsn {snap_lsn} precedes compacted GC watermark {post_gc} (historical MVCC versions were pruned)"))); }
            let (catalog, tid) = (rt.sql.catalog(), tenant.tenant_id);
            if catalog.get_database_at(tid, &database, None, Some(snap_lsn)).await?.is_none() { return Err(DbError::DatabaseNotFound(database.clone())); }
            let (raw_tables, raw_views, raw_triggers) = tokio::try_join!(
                catalog.list_tables_at(tid, &database, None, Some(snap_lsn)), catalog.list_views_at(tid, &database, None, Some(snap_lsn)), catalog.list_triggers_at(tid, &database, None, Some(snap_lsn)) )?;
            let mut visible_tables = Vec::with_capacity(raw_tables.len());
            for t in raw_tables { if tenant.can_see_table(&database, &t.name) { tenant.check_privilege(&database, Some(&t.name), Privilege::Select)?; visible_tables.push(t); } }
            let ordered = topo_sort_table_schemas(visible_tables);
            let (mut tmap, mut tables, mut sequence_ddls, mut foreign_key_ddls) = (HashMap::with_capacity(ordered.len()), Vec::with_capacity(ordered.len()), Vec::new(), Vec::new());
            for t in ordered {
                let columns = export_columns(&t).into_iter().map(|(_, c)| DumpColumnInfo { name: c.name.clone(), data_type: c.data_type.to_string() }).collect();
                if t.visible_columns().iter().any(|(_, c)| c.auto_increment) {
                    let hi = catalog.get_auto_increment_persisted_hi_at(tid, t.table_id, snap_lsn).await?;
                    if hi > 0 { sequence_ddls.push(DumpDdlItem { table: t.name.clone(), sql: format!("ALTER TABLE {} AUTO_INCREMENT = {}", quote_ident(&t.name), hi.saturating_add(1)) }); } }
                for sql in t.show_add_foreign_key_ddls() { foreign_key_ddls.push(DumpDdlItem { table: t.name.clone(), sql }); }
                tables.push(DumpTableInfo { name: t.name.clone(), ddl: t.show_create_table_without_fks(), columns });
                tmap.insert(t.name.to_ascii_lowercase(), Arc::new(t)); }
            let mut views = Vec::new();
            for v in raw_views { if tenant.can_see_table(&database, &v.name) { tenant.check_privilege(&database, Some(&v.name), Privilege::Select)?; views.push(DumpViewInfo { ddl: format_view_ddl(&v), name: v.name }); } }
            let triggers = raw_triggers.into_iter().filter(|tr| tenant.can_see_table(&database, &tr.table_name)).map(|tr| DumpTriggerInfo { ddl: format_trigger_ddl(&tr), name: tr.name }).collect();
            Ok((CreateDumpSessionResponse { session_id: session_id.clone(), as_of_lsn: snap_lsn, expires_in_secs: idle_ttl.as_secs(), tables, sequence_ddls, foreign_key_ddls, views, triggers, node_role: rt.role }, tmap)) }.await;
        let (resp, tables) = match init_res.and_then(|v| {
            self.check_limits(tenant)?;
            Ok(v)
        }) {
            Ok(v) => v,
            Err(e) => {
                let _ = storage.unpin_snapshot(&pin_name).await;
                return Err(e);
            }
        };
        self.sessions.insert(
            session_id.clone(),
            Arc::new(DumpSession {
                session_id,
                pin_name,
                tenant_id: tenant.tenant_id,
                principal: tenant.principal.clone(),
                database,
                snap_lsn,
                writer_epoch: storage.writer_epoch(),
                tables,
                idle_ttl_ms: idle_ttl.as_millis() as u64,
                last_active_ms: AtomicU64::new(now_unix_ms()),
                in_flight: AtomicUsize::new(0),
                closed: AtomicBool::new(false),
            }),
        );
        Ok(resp)
    }
    pub async fn scan_batch(
        &self,
        rt: &NodeRuntime,
        tenant: &TenantContext,
        session_id: &str,
        req: &DumpScanRequest,
    ) -> DbResult<DumpScanOutput> {
        if rt.role != NodeRole::Primary {
            return Err(DbError::ReadOnly);
        }
        let session = self
            .sessions
            .get(session_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| {
                DbError::TransactionNotFound(format!(
                    "dump session '{session_id}' not found or expired"
                ))
            })?;
        if session.tenant_id != tenant.tenant_id || session.principal != tenant.principal {
            return Err(DbError::Forbidden(format!(
                "principal '{}' does not own dump session '{session_id}'",
                tenant.principal
            )));
        }
        if session.writer_epoch != rt.sql.storage().writer_epoch() {
            self.remove_and_unpin(rt, session_id).await;
            return Err(DbError::TransactionNotFound(format!(
                "dump session '{session_id}' invalidated by primary epoch change"
            )));
        }
        session.in_flight.fetch_add(1, Ordering::AcqRel);
        let _guard = InFlightGuard {
            session: session.clone(),
        };
        if session.closed.load(Ordering::Acquire) || !self.sessions.contains_key(session_id) {
            return Err(DbError::TransactionNotFound(format!(
                "dump session '{session_id}' not found or expired"
            )));
        }
        let now_ms = now_unix_ms();
        if now_ms.saturating_sub(session.last_active_ms.load(Ordering::Acquire))
            >= session.idle_ttl_ms
        {
            drop(_guard);
            self.remove_and_unpin(rt, session_id).await;
            return Err(DbError::TransactionNotFound(format!(
                "dump session '{session_id}' expired after idle timeout"
            )));
        }
        session.last_active_ms.store(now_ms, Ordering::Release);
        let schema = session
            .tables
            .get(&req.table.to_ascii_lowercase())
            .cloned()
            .ok_or_else(|| DbError::TableNotFound(req.table.clone()))?;
        tenant.check_privilege(&session.database, Some(&schema.name), Privilege::Select)?;
        let (snap_lsn, storage) = (session.snap_lsn, rt.sql.storage());
        let min_gc = storage.min_retained_gc_ts();
        if snap_lsn < min_gc {
            return Err(DbError::Storage(format!(
                "as_of_lsn {snap_lsn} precedes compacted GC watermark {min_gc} (historical MVCC versions were pruned)"
            )));
        }
        let after_epk = match req.after_key_b64.as_deref() {
            Some(b) if !b.is_empty() => Some(
                base64::engine::general_purpose::STANDARD
                    .decode(b)
                    .map_err(|e| {
                        DbError::SemanticError(format!("invalid after_key_b64 cursor: {e}"))
                    })?,
            ),
            _ => None,
        };
        let eff_mem = tenant
            .quota
            .max_query_memory_bytes
            .min(tenant.quota.max_tenant_memory_bytes)
            .max(64 * 1024) as usize;
        let max_rows = req
            .max_rows
            .unwrap_or(DEFAULT_DUMP_BATCH_ROWS)
            .clamp(1, MAX_DUMP_BATCH_ROWS);
        let budget = req
            .max_bytes
            .map(|b| b.clamp(MIN_DUMP_BATCH_BYTES, MAX_DUMP_BATCH_BYTES.min(eff_mem)))
            .unwrap_or_else(|| {
                DEFAULT_DUMP_BATCH_BYTES
                    .min(eff_mem / 2)
                    .max(MIN_DUMP_BATCH_BYTES)
            });
        let (page_qos, scoped) = (
            QueryQos::new(
                tenant,
                Duration::from_millis(tenant.quota.max_query_timeout_ms.max(1)),
                rt.sql.tenant_mem_counter(tenant.tenant_id),
            ),
            rt.sql.txn_manager().scoped_storage(tenant.tenant_id),
        );
        let pfx = encode_table_row_prefix(tenant.tenant_id, schema.table_id);
        let end =
            prefix_end(&pfx).ok_or_else(|| DbError::Internal("table prefix overflow".into()))?;
        let start = match after_epk.as_deref() {
            Some(epk) => {
                let mut b = BytesMut::with_capacity(pfx.len() + epk.len() + 1);
                b.put_slice(&pfx);
                b.put_slice(epk);
                b.put_u8(0);
                b.freeze()
            }
            None => pfx.clone(),
        };
        let scan_page = scoped
            .scan_budgeted(&start, &end, snap_lsn, max_rows, (budget / 3).max(8 * 1024))
            .await?;
        if scan_page.entries.len() == 1 {
            let (k, v) = &scan_page.entries[0];
            if let Err(e) = page_qos.try_alloc(
                (k.len() as u64)
                    .saturating_add(v.len() as u64)
                    .saturating_add(64),
            ) {
                return Err(single_row_budget_err(
                    &schema,
                    k.get(pfx.len()..).unwrap_or(&[]),
                    v,
                    &e,
                ));
            }
        } else if !scan_page.entries.is_empty() {
            page_qos.try_alloc(
                scan_page
                    .entries
                    .iter()
                    .map(|(k, v)| {
                        (k.len() as u64)
                            .saturating_add(v.len() as u64)
                            .saturating_add(64)
                    })
                    .sum(),
            )?;
        }
        let exp_idx: Vec<usize> = export_columns(&schema)
            .into_iter()
            .map(|(i, _)| i)
            .collect();
        let mut mask = vec![false; schema.columns.len()];
        for &ci in &exp_idx {
            mask[ci] = true;
        }
        let mut out_buf = Vec::with_capacity(budget.min(256 * 1024));
        out_buf.extend_from_slice(format!("{{\"as_of_lsn\":{snap_lsn},\"rows\":[").as_bytes());
        let (mut row_buf, mut blobs_buf, mut row_json) = (
            Vec::with_capacity(schema.columns.len()),
            Vec::<(usize, BlobRef)>::new(),
            Vec::with_capacity(4096),
        );
        let (mut emitted, mut last_epk, mut stopped) = (0u64, None::<Vec<u8>>, false);
        macro_rules! alloc_or_stop {
            ($bytes:expr, $mult:expr, $epk:expr, $v:expr) => {{
                let b = $bytes;
                if emitted > 0
                    && (page_qos.used_bytes() as usize)
                        .saturating_add((b as usize).saturating_mul($mult))
                        > budget
                {
                    stopped = true;
                    break;
                }
                if let Err(e) = page_qos.try_alloc(b) {
                    if emitted == 0 {
                        return Err(single_row_budget_err(&schema, $epk, $v, &e));
                    }
                    stopped = true;
                    break;
                }
            }};
        }
        for (k, v) in &scan_page.entries {
            page_qos.check_deadline()?;
            let epk = k
                .get(pfx.len()..)
                .ok_or_else(|| DbError::Corruption("row key shorter than table prefix".into()))?;
            if emitted > 0 && (page_qos.used_bytes() as usize >= budget || out_buf.len() >= budget)
            {
                stopped = true;
                break;
            }
            alloc_or_stop!(
                (v.len() as u64)
                    .saturating_add((schema.columns.len() as u64).saturating_mul(24))
                    .saturating_add(32),
                2,
                epk,
                v
            );
            decode_row_into(
                v,
                schema.columns.len(),
                Some(&mask),
                &mut row_buf,
                &mut blobs_buf,
            )?;
            if !blobs_buf.is_empty() {
                alloc_or_stop!(
                    blobs_buf
                        .iter()
                        .map(|(_, r)| r.byte_len as u64)
                        .sum::<u64>(),
                    2,
                    epk,
                    v
                );
                for &(col_idx, ref bref) in &blobs_buf {
                    let bkey = encode_blob_key(tenant.tenant_id, schema.table_id, epk, bref.col_id);
                    let blob = scoped.get(&bkey, snap_lsn).await?.ok_or_else(|| {
                        DbError::Corruption(format!(
                            "missing off-page blob for table '{}' col_id {}",
                            schema.name, bref.col_id
                        ))
                    })?;
                    row_buf[col_idx] = Datum::Jsonb(Jsonb::from_trusted_bytes(blob));
                }
            }
            let est_ser: u64 = 2
                + (exp_idx.len() as u64).saturating_mul(2)
                + exp_idx
                    .iter()
                    .map(|&ci| estimate_datum_json_bytes(&row_buf[ci]))
                    .sum::<u64>();
            alloc_or_stop!(est_ser, 1, epk, v);
            row_json.clear();
            {
                let mut ser = serde_json::Serializer::new(&mut row_json);
                let mut seq = ser
                    .serialize_seq(Some(exp_idx.len()))
                    .map_err(|e| DbError::Internal(format!("serialize dump row: {e}")))?;
                for &ci in &exp_idx {
                    seq.serialize_element(&DumpDatum(&row_buf[ci]))
                        .map_err(|e| DbError::Internal(format!("serialize dump row: {e}")))?;
                }
                SerializeSeq::end(seq)
                    .map_err(|e| DbError::Internal(format!("serialize dump row: {e}")))?;
            }
            let extra = (row_json.len() as u64).saturating_sub(est_ser);
            if extra > 0
                && let Err(e) = page_qos.try_alloc(extra)
            {
                if emitted == 0 {
                    return Err(single_row_budget_err(&schema, epk, v, &e));
                }
                stopped = true;
                break;
            }
            if emitted > 0 && out_buf.len().saturating_add(row_json.len()) > budget {
                stopped = true;
                break;
            }
            if emitted > 0 {
                out_buf.push(b',');
            }
            out_buf.extend_from_slice(&row_json);
            emitted += 1;
            last_epk = Some(epk.to_vec());
        }
        let post_gc = storage.min_retained_gc_ts();
        if snap_lsn < post_gc {
            return Err(DbError::Storage(format!(
                "as_of_lsn {snap_lsn} precedes compacted GC watermark {post_gc} (historical MVCC versions were pruned)"
            )));
        }
        let has_more = stopped || scan_page.has_more;
        let next_key_b64 = has_more
            .then(|| {
                last_epk
                    .as_deref()
                    .map(|k| base64::engine::general_purpose::STANDARD.encode(k))
            })
            .flatten();
        let peak_mem = page_qos.used_bytes();
        out_buf.extend_from_slice(
            format!("],\"row_count\":{emitted},\"has_more\":{has_more}").as_bytes(),
        );
        if let Some(ref nk) = next_key_b64 {
            out_buf.extend_from_slice(format!(",\"next_key_b64\":\"{nk}\"").as_bytes());
        }
        out_buf.extend_from_slice(format!(",\"peak_batch_memory_bytes\":{peak_mem}}}").as_bytes());
        drop((scan_page, row_buf, row_json, page_qos));
        Ok(DumpScanOutput {
            body: Bytes::from(out_buf),
            row_count: emitted,
            as_of_lsn: snap_lsn,
            database: session.database.clone(),
        })
    }
    pub async fn close_session(
        &self,
        rt: &NodeRuntime,
        tenant: &TenantContext,
        session_id: &str,
    ) -> DbResult<bool> {
        let Some(ex) = self.sessions.get(session_id).map(|e| e.value().clone()) else {
            return Ok(false);
        };
        if ex.tenant_id != tenant.tenant_id || ex.principal != tenant.principal {
            return Err(DbError::Forbidden(format!(
                "principal '{}' does not own dump session '{session_id}'",
                tenant.principal
            )));
        }
        Ok(self.remove_and_unpin(rt, session_id).await)
    }
    pub async fn close_tenant_sessions(&self, rt: &NodeRuntime, tid: TenantId) {
        let ids: Vec<String> = self
            .sessions
            .iter()
            .filter(|e| e.value().tenant_id == tid)
            .map(|e| e.key().clone())
            .collect();
        for id in ids {
            self.remove_and_unpin(rt, &id).await;
        }
    }
    pub async fn close_all_sessions(&self, rt: &NodeRuntime) {
        let ids: Vec<String> = self.sessions.iter().map(|e| e.key().clone()).collect();
        for id in ids {
            self.remove_and_unpin(rt, &id).await;
        }
    }
    pub async fn reap_expired(&self, rt: &NodeRuntime) -> usize {
        let (now_ms, cur_epoch) = (now_unix_ms(), rt.sql.storage().writer_epoch());
        let is_exp = |s: &Arc<DumpSession>, ts: u64| {
            s.in_flight.load(Ordering::Acquire) == 0
                && (s.writer_epoch != cur_epoch
                    || ts.saturating_sub(s.last_active_ms.load(Ordering::Acquire)) >= s.idle_ttl_ms)
        };
        let ids: Vec<String> = self
            .sessions
            .iter()
            .filter(|e| is_exp(e.value(), now_ms))
            .map(|e| e.key().clone())
            .collect();
        let mut reaped = 0;
        for id in ids {
            if let Some((_, sess)) = self
                .sessions
                .remove_if(&id, |_, s| is_exp(s, now_unix_ms()))
            {
                release_session_pin(rt, &sess).await;
                reaped += 1;
            }
        }
        reaped
    }
    async fn remove_and_unpin(&self, rt: &NodeRuntime, session_id: &str) -> bool {
        let Some((_, sess)) = self.sessions.remove(session_id) else {
            return false;
        };
        if !sess.closed.swap(true, Ordering::AcqRel) {
            let dl = tokio::time::Instant::now() + Duration::from_secs(5);
            while sess.in_flight.load(Ordering::Acquire) > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            if rt.role == NodeRole::Primary
                && let Err(e) = rt.sql.storage().unpin_snapshot(&sess.pin_name).await
            {
                tracing::warn!(session_id = %sess.session_id, pin = %sess.pin_name, "failed to unpin dump snapshot: {e}");
            }
        }
        true
    }
}
async fn release_session_pin(rt: &NodeRuntime, sess: &DumpSession) {
    if !sess.closed.swap(true, Ordering::AcqRel)
        && rt.role == NodeRole::Primary
        && let Err(e) = rt.sql.storage().unpin_snapshot(&sess.pin_name).await
    {
        tracing::warn!(session_id = %sess.session_id, pin = %sess.pin_name, "failed to unpin dump snapshot: {e}");
    }
}
pub fn spawn_dump_session_reaper(
    state: AppState,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { r = shutdown_rx.changed() => if r.is_err() || *shutdown_rx.borrow() { break; }, _ = ticker.tick() => { let rt = state.current_runtime(); let _ = state.dump_sessions.reap_expired(&rt).await; } }
        }
    })
}
fn resolve_idle_ttl(req: Option<u64>) -> Duration {
    let def = std::env::var("SIMPLEDB_DUMP_SESSION_IDLE_TTL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_DUMP_SESSION_IDLE_TTL_SECS);
    Duration::from_secs(req.unwrap_or(def).clamp(1, MAX_DUMP_SESSION_IDLE_TTL_SECS))
}
fn export_columns(schema: &TableSchema) -> Vec<(usize, &simpledb_catalog::ColumnDef)> {
    schema
        .visible_columns()
        .into_iter()
        .filter(|(_, c)| c.generated.is_none())
        .collect()
}
fn estimate_datum_json_bytes(d: &Datum) -> u64 {
    match d {
        Datum::Null => 4,
        Datum::Bool(_) => 5,
        Datum::UInt64(_) | Datum::Int64(_) | Datum::Float64(_) | Datum::Date(_) => 20,
        Datum::WideDecimal(d) => d.digits() + 4,
        Datum::Decimal(_) | Datum::Timestamp(_) => 32,
        Datum::Enum(_, s) | Datum::String(s) => (s.len() as u64).saturating_add(2),
        Datum::Bytes(b) => (b.len() as u64).saturating_mul(2).saturating_add(2),
        Datum::Jsonb(j) => (j.len() as u64).saturating_add(24),
    }
}
fn format_datum_brief(d: &Datum) -> String {
    match d {
        Datum::Null => "NULL".into(),
        Datum::Bool(b) => b.to_string(),
        Datum::Int64(i) => i.to_string(),
        Datum::Float64(f) => f.to_string(),
        Datum::Decimal(dec) => dec.to_string(),
        Datum::WideDecimal(d) => d.to_plain_string(),
        Datum::UInt64(u) => u.to_string(),
        Datum::Enum(_, s) | Datum::String(s) => {
            if let Some((idx, _)) = s.char_indices().nth(64) {
                format!("'{}...'", &s[..idx])
            } else {
                format!("'{s}'")
            }
        }
        Datum::Bytes(b) => format!(
            "X'{}'{}",
            hex::encode(&b[..b.len().min(32)]),
            if b.len() > 32 { "..." } else { "" }
        ),
        Datum::Date(_) | Datum::Timestamp(_) => d.to_string_lossy().unwrap_or_default(),
        Datum::Jsonb(j) => {
            if j.len() > 256 {
                format!("<jsonb {}B>", j.len())
            } else {
                let s = j.as_ref().to_json_string();
                if let Some((idx, _)) = s.char_indices().nth(64) {
                    format!("{}...", &s[..idx])
                } else {
                    s
                }
            }
        }
    }
}
fn format_row_pk(schema: &TableSchema, epk: &[u8], raw: &Bytes) -> String {
    let pk_indices = schema.pk_col_indices();
    if pk_indices
        .iter()
        .any(|&i| schema.columns[i].collation.is_case_insensitive())
    {
        let mut mask = vec![false; schema.columns.len()];
        for &i in &pk_indices {
            mask[i] = true;
        }
        let mut row = Vec::new();
        if decode_row_into(raw, mask.len(), Some(&mask), &mut row, &mut Vec::new()).is_ok() {
            return pk_indices
                .iter()
                .map(|&i| format!("{}={}", schema.columns[i].name, format_datum_brief(&row[i])))
                .collect::<Vec<_>>()
                .join(", ");
        }
    }
    let (mut rem, mut parts) = (epk, Vec::with_capacity(schema.primary_key.len()));
    for pk_col in &schema.primary_key {
        match decode_datum_memcomparable(rem) {
            Ok((d, next)) => {
                parts.push(format!("{pk_col}={}", format_datum_brief(&d)));
                rem = next;
            }
            Err(_) => return format!("key=0x{}", hex::encode(&epk[..epk.len().min(32)])),
        }
    }
    if parts.is_empty() {
        format!("key=0x{}", hex::encode(&epk[..epk.len().min(32)]))
    } else {
        parts.join(", ")
    }
}
fn single_row_budget_err(
    schema: &TableSchema,
    epk: &[u8],
    raw: &Bytes,
    inner: &DbError,
) -> DbError {
    DbError::QueryLimitExceeded(format!(
        "dump row in table '{}' ({}) exceeds memory budget: {inner}",
        schema.name,
        format_row_pk(schema, epk, raw)
    ))
}
fn quote_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}
fn format_view_ddl(v: &ViewSchema) -> String {
    let cols = if v.columns.is_empty() {
        String::new()
    } else {
        format!(
            " ({})",
            v.columns
                .iter()
                .map(|c| quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    format!(
        "CREATE VIEW {}{cols} AS {}",
        quote_ident(&v.name),
        v.query_sql
    )
}
// BUG-81: format trigger timing/event directly without string `.replace` that corrupts body literals/identifiers.
pub fn format_trigger_ddl(tr: &TriggerSchema) -> String {
    let timing = match tr.timing {
        simpledb_catalog::TriggerTiming::Before => "BEFORE",
        simpledb_catalog::TriggerTiming::After => "AFTER",
    };
    let event = match tr.event {
        simpledb_catalog::TriggerEvent::Insert => "INSERT",
        simpledb_catalog::TriggerEvent::Update => "UPDATE",
        simpledb_catalog::TriggerEvent::Delete => "DELETE",
    };
    format!(
        "CREATE TRIGGER {} {timing} {event} ON {} FOR EACH ROW BEGIN {}; END",
        quote_ident(&tr.name),
        quote_ident(&tr.table_name),
        tr.body_sql.trim().trim_end_matches(';').trim()
    )
}
fn topo_sort_table_schemas(tables: Vec<TableSchema>) -> Vec<TableSchema> {
    let lower_to_orig: BTreeMap<String, String> = tables
        .iter()
        .map(|t| (t.name.to_ascii_lowercase(), t.name.clone()))
        .collect();
    let mut table_map: BTreeMap<String, TableSchema> =
        tables.into_iter().map(|t| (t.name.clone(), t)).collect();
    let mut indeg: BTreeMap<String, usize> = table_map.keys().map(|k| (k.clone(), 0)).collect();
    let mut children: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (tbl, schema) in &table_map {
        let mut seen = HashSet::new();
        for fk in &schema.foreign_keys {
            if let Some(parent) = lower_to_orig.get(&fk.ref_table.to_ascii_lowercase())
                && parent != tbl
                && seen.insert(parent.clone())
            {
                children
                    .entry(parent.clone())
                    .or_default()
                    .push(tbl.clone());
                *indeg.entry(tbl.clone()).or_default() += 1;
            }
        }
    }
    let mut ready: BTreeSet<String> = indeg
        .iter()
        .filter(|&(_, &d)| d == 0)
        .map(|(k, _)| k.clone())
        .collect();
    let mut ordered = Vec::with_capacity(table_map.len());
    while let Some(name) = ready.pop_first() {
        if let Some(s) = table_map.remove(&name) {
            ordered.push(s);
        }
        if let Some(ch) = children.remove(&name) {
            for c in ch {
                if let Some(d) = indeg.get_mut(&c) {
                    *d = d.saturating_sub(1);
                    if *d == 0 {
                        ready.insert(c);
                    }
                }
            }
        }
    }
    ordered.extend(table_map.into_values());
    ordered
}
