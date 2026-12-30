use crate::{busy_err, cor_err, int_err, migration::check_gc_watermark, next_key_after};
use crate::{protocol::{format_view_ddl, quote_ident}, sem_err, server::{AppState, NodeRuntime}};
use crate::{skip_interval, tls::wait_shutdown, truncate_chars};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use dashmap::{DashMap, DashSet};
use serde::{Serialize, Serializer, ser::{SerializeMap, SerializeSeq}};
use simpledb_catalog::{TableSchema, TriggerEvent, TriggerSchema, TriggerTiming};
use simpledb_common::codec::{BlobRef, decode_datum_memcomparable, decode_row_into};
use simpledb_common::codec::{encode_blob_key, encode_table_row_prefix, prefix_end};
use simpledb_common::{Datum, DbError, DbResult, Epoch, Lsn, NodeRole, Privilege};
use simpledb_common::{TenantContext, TenantId, jsonb::Jsonb, now_unix_ms, short_id};
use simpledb_sql::QueryQos;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write as _;
use std::sync::{Arc, atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering}};
use std::time::Duration;
use tokio::{sync::watch, task::JoinHandle};

pub const DUMP_PIN_PREFIX: &str = "dump_";
pub const DEFAULT_MAX_DUMP_SESSIONS_TENANT: usize = 32;
pub const DEFAULT_MAX_DUMP_SESSIONS_GLOBAL: usize = 256;
const MIN_BATCH_BYTES: usize = 16 * 1024;
dto! {
    #[derive(Default)] #[serde(default)] pub struct CreateDumpSessionRequest { pub database: Option<String>, pub as_of_lsn: Option<Lsn>, pub ttl_secs: Option<u64> }
    pub struct DumpColumnInfo { pub name: String, #[serde(rename = "type")] pub data_type: String }
    pub struct DumpTableInfo { pub name: String, pub ddl: String, pub columns: Vec<DumpColumnInfo> }
    pub struct DumpViewInfo { pub name: String, pub ddl: String }
    pub struct DumpTriggerInfo { pub name: String, pub ddl: String }
    pub struct DumpDdlItem { pub table: String, pub sql: String }
    pub struct CreateDumpSessionResponse { pub session_id: String, pub as_of_lsn: Lsn, pub expires_in_secs: u64, pub tables: Vec<DumpTableInfo>, #[serde(default)] pub sequence_ddls: Vec<DumpDdlItem>, #[serde(default)] pub foreign_key_ddls: Vec<DumpDdlItem>, pub views: Vec<DumpViewInfo>, pub triggers: Vec<DumpTriggerInfo>, pub node_role: NodeRole }
    pub struct DumpScanRequest { pub table: String, pub after_key_b64: Option<String>, pub max_rows: Option<usize>, pub max_bytes: Option<usize> }
}
#[derive(Default)]
struct DumpSlotCounters {
    global: usize,
    per_tenant: HashMap<TenantId, usize>,
}
struct DumpSlotGuard {
    counters: Arc<parking_lot::Mutex<DumpSlotCounters>>,
    tenant_id: TenantId,
    active: bool,
}
impl Drop for DumpSlotGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let mut c = self.counters.lock();
            c.global = c.global.saturating_sub(1);
            if let Some(v) = c.per_tenant.get_mut(&self.tenant_id) {
                *v = v.saturating_sub(1);
                if *v == 0 {
                    c.per_tenant.remove(&self.tenant_id);
                }
            }
        }
    }
}
structs! {
    pub struct DumpScanOutput { pub body: Bytes, pub row_count: u64, pub as_of_lsn: Lsn, pub database: String }
    struct DumpSession { session_id: String, pin_name: String, tenant_id: TenantId, principal: String, database: String, snap_lsn: Lsn, writer_epoch: Epoch, tables: HashMap<String, Arc<TableSchema>>, created_at_ms: u64, idle_ttl_ms: u64, max_lifetime_ms: u64, last_active_ms: AtomicU64, in_flight: AtomicUsize, closed: AtomicBool, _slot: DumpSlotGuard }
    pub struct DumpSessionManager { sessions: DashMap<String, Arc<DumpSession>>, pending_unpins: Arc<DashSet<String>>, slot_counters: Arc<parking_lot::Mutex<DumpSlotCounters>>, max_sessions_global: usize, max_sessions_tenant: usize }
}
impl Default for DumpSessionManager {
    fn default() -> Self {
        Self {
            sessions: DashMap::new(),
            pending_unpins: Arc::new(DashSet::new()),
            slot_counters: Arc::new(parking_lot::Mutex::new(DumpSlotCounters::default())),
            max_sessions_global: DEFAULT_MAX_DUMP_SESSIONS_GLOBAL,
            max_sessions_tenant: DEFAULT_MAX_DUMP_SESSIONS_TENANT,
        }
    }
}
/// Canonical predicate identifying internal engine-managed shadow tables (e.g. global index
/// shadow tables whose `__gidx_` prefix is reserved against user DDL by `R2-SEC-2` / `SEC-6`).
pub(crate) fn is_internal_shadow_table(t: &TableSchema) -> bool {
    simpledb_sql::is_internal_gidx_table(&t.name)
}

pub struct DumpDatum<'a>(pub &'a Datum);
fn ser_one<S: Serializer, V: Serialize>(s: S, k: &str, v: &V) -> Result<S::Ok, S::Error> {
    let mut m = s.serialize_map(Some(1))?; m.serialize_entry(k, v)?; SerializeMap::end(m)
}
impl Serialize for DumpDatum<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Datum::Float64(f) if !f.is_finite() => ser_one(
                s, "$smdb_f64", &if f.is_nan() { "NaN" } else if f.is_sign_positive() { "Infinity" } else { "-Infinity" },
            ), Datum::Jsonb(j) => {
                let r = j.as_ref(); ret_if!(r.tag() == 0, ser_one(s, "$smdb_json_null", &true));
                let wrap = r.object_len() == Some(1) && r.object_iter().next().is_some_and(|(k, _)| k.starts_with("$smdb_"));
                ret_if!(wrap, ser_one(s, "$smdb_json", &r.to_serde_value())); self.0.serialize(s)
            }
            d => d.serialize(s),
        }
    }
}
struct InFlightGuard(Arc<DumpSession>);
impl Drop for InFlightGuard {
    fns! { fn drop(&mut self) { self.0.last_active_ms.store(now_unix_ms(), Ordering::Release); self.0.in_flight.fetch_sub(1, Ordering::AcqRel); } }
}
struct PinGuard { st: Arc<dyn simpledb_storage::StorageEngine>, pending: Arc<DashSet<String>>, pin: Option<String> }
impl Drop for PinGuard {
    fns! {
        fn drop(&mut self) {
            if let Some(pin) = self.pin.take() {
                self.pending.insert(pin.clone()); let (st, pending) = (self.st.clone(), self.pending.clone());
                if let Ok(h) = tokio::runtime::Handle::try_current() {
                    h.spawn(async move { when!(st.unpin_snapshot(&pin).await.is_ok() => pending.remove(&pin)); });
                }
            }
        }
    }
}

impl DumpSessionManager {
    fns! {
        pub fn new() -> Arc<Self> { Arc::new(Self::default()) }
        pub fn with_limits(max_global: usize, max_tenant: usize) -> Arc<Self> {
            Arc::new(Self {
                sessions: DashMap::new(),
                pending_unpins: Arc::new(DashSet::new()),
                slot_counters: Arc::new(parking_lot::Mutex::new(DumpSlotCounters::default())),
                max_sessions_global: if max_global > 0 { max_global } else { DEFAULT_MAX_DUMP_SESSIONS_GLOBAL },
                max_sessions_tenant: if max_tenant > 0 { max_tenant } else { DEFAULT_MAX_DUMP_SESSIONS_TENANT },
            })
        }
        pub fn active_count(&self) -> usize { self.sessions.len() }
        fn reserve_slot(&self, t: &TenantContext) -> DbResult<DumpSlotGuard> {
            let (mg, mt) = (self.max_sessions_global, self.max_sessions_tenant);
            let mut c = self.slot_counters.lock();
            bail_if!(c.global >= mg, busy_err(format!("too many concurrent dump sessions (limit {mg})")));
            let cnt = c.per_tenant.get(&t.tenant_id).copied().unwrap_or(0);
            bail_if!(cnt >= mt, DbError::RateLimited(format!("tenant '{}' exceeded max concurrent dump sessions ({mt})", t.tenant_slug)));
            c.global += 1;
            *c.per_tenant.entry(t.tenant_id).or_insert(0) += 1;
            Ok(DumpSlotGuard { counters: self.slot_counters.clone(), tenant_id: t.tenant_id, active: true })
        }
        fn check_owner(s: &DumpSession, t: &TenantContext, sid: &str) -> DbResult<()> {
            bail_if!(s.tenant_id != t.tenant_id || s.principal != t.principal, DbError::Forbidden(format!("principal '{}' does not own dump session '{sid}'", t.principal)));
            Ok(())
        }
    }
    afns! {
        pub async fn create_session(&self, rt: &NodeRuntime, tenant: &TenantContext, database: String, as_of_lsn: Option<Lsn>, ttl_secs: Option<u64>) -> DbResult<CreateDumpSessionResponse> {
            bail_if!(rt.role != NodeRole::Primary, DbError::ReadOnly);
            bail_if!(!tenant.can_see_database(&database), DbError::Forbidden(format!("access denied to database '{database}'")));
            // F-09: Atomically reserve global and per-tenant dump session slots BEFORE pinning a snapshot.
            let slot_guard = self.reserve_slot(tenant)?;
            let st = rt.sql.storage(); let snap_lsn = match as_of_lsn {
                Some(a) => {
                    let vis = st.visible_lsn(); bail_if!(a > vis, sem_err(format!("as_of_lsn {a} exceeds visible_lsn {vis}")));
                    check_gc_watermark(a, st.min_retained_gc_ts())?; st.ensure_external_read_durable(a).await?; a
                }
                None => { st.ensure_external_read_durable(st.visible_lsn()).await?; st.durable_lsn() }
            }; let (sid, ttl) = (short_id("dmp", 16), resolve_idle_ttl(ttl_secs));
            let pin = format!("{DUMP_PIN_PREFIX}{sid}"); st.pin_snapshot(pin.clone(), snap_lsn).await?;
            let mut pin_guard = PinGuard { st: st.clone(), pending: self.pending_unpins.clone(), pin: Some(pin.clone()) };
            let init: DbResult<(CreateDumpSessionResponse, HashMap<String, Arc<TableSchema>>)> = async {
                check_gc_watermark(snap_lsn, st.min_retained_gc_ts())?; let (cat, tid) = (rt.sql.catalog(), tenant.tenant_id);
                bail_if!(cat.get_database_at(tid, &database, None, Some(snap_lsn)).await?.is_none(), DbError::DatabaseNotFound(database.clone()));
                let (raw_t, raw_v, raw_tr) = tokio::try_join!(
                    cat.list_tables_with_partition_at(tid, &database, None, Some(snap_lsn)), cat.list_views_at(tid, &database, None, Some(snap_lsn)),
                    cat.list_triggers_at(tid, &database, None, Some(snap_lsn)),
                )?; let chk_vis = |name: &str| -> DbResult<bool> {
                    ret_if!(!tenant.can_see_table(&database, name), Ok(false)); tenant.check_privilege(&database, Some(name), Privilege::Select)?;
                    Ok(true)
                }; let mut vis_t = Vec::with_capacity(raw_t.len()); for t in raw_t {
                    if chk_vis(&t.name)? && !is_internal_shadow_table(&t) {
                        vis_t.push(t);
                    }
                }
                let ord = topo_sort_tables(vis_t); let n = ord.len();
                let (mut tmap, mut tables, mut seq_ddls, mut fk_ddls) = (HashMap::with_capacity(n), Vec::with_capacity(n), vec![], vec![]);
                for t in ord {
                    let columns = export_cols(&t).into_iter().map(|(_, c)| DumpColumnInfo { name: c.name.clone(), data_type: c.sql_type() }).collect();
                    if t.has_visible_auto_increment() {
                        let hi = cat.get_auto_increment_persisted_hi_at(tid, t.table_id, snap_lsn).await?;
                        if hi > 0 { seq_ddls.push(DumpDdlItem { table: t.name.clone(), sql: format!("ALTER TABLE {} AUTO_INCREMENT = {}", quote_ident(&t.name), hi.saturating_add(1)) }); }
                    }
                    fk_ddls.extend(t.show_add_foreign_key_ddls().into_iter().map(|sql| DumpDdlItem { table: t.name.clone(), sql }));
                    let ddl = t.show_create_table_without_fks(); tables.push(DumpTableInfo { name: t.name.clone(), ddl, columns });
                    tmap.insert(t.name.to_ascii_lowercase(), Arc::new(t));
                }
                let mut views = Vec::new();
                for v in raw_v { when!(chk_vis(&v.name)? => views.push(DumpViewInfo { ddl: format_view_ddl(&v), name: v.name })); }
                // F-09: Enforce `Privilege::Select` on triggers matching tables and views.
                let mut triggers = Vec::new();
                for tr in raw_tr {
                    when!(chk_vis(&tr.table_name)? => triggers.push(DumpTriggerInfo { ddl: format_trigger_ddl(&tr), name: tr.name }));
                }
                let resp = CreateDumpSessionResponse { session_id: sid.clone(), as_of_lsn: snap_lsn, expires_in_secs: ttl.as_secs(), tables, sequence_ddls: seq_ddls, foreign_key_ddls: fk_ddls, views, triggers, node_role: rt.role };
                Ok((resp, tmap))
            }.await; let (resp, tables) = match init {
                Ok(v) => v, Err(e) => { when!(st.unpin_snapshot(&pin).await.is_ok() => pin_guard.pin = None); return Err(e); }
            };
            let now_ms = now_unix_ms();
            let idle_ttl_ms = ttl.as_millis() as u64;
            let max_lifetime_ms = (resolve_max_lifetime().as_millis() as u64).max(idle_ttl_ms);
            let sess = DumpSession { session_id: sid.clone(), pin_name: pin, tenant_id: tenant.tenant_id, principal: tenant.principal.clone(), database, snap_lsn, writer_epoch: st.writer_epoch(), tables, created_at_ms: now_ms, idle_ttl_ms, max_lifetime_ms, last_active_ms: AtomicU64::new(now_ms), in_flight: AtomicUsize::new(0), closed: AtomicBool::new(false), _slot: slot_guard };
            self.sessions.insert(sid, Arc::new(sess)); pin_guard.pin = None; Ok(resp)
        }
        pub async fn scan_batch(&self, rt: &NodeRuntime, tenant: &TenantContext, sid: &str, req: &DumpScanRequest) -> DbResult<DumpScanOutput> {
            bail_if!(rt.role != NodeRole::Primary, DbError::ReadOnly);
            let nf = |why: &str| DbError::TransactionNotFound(format!("dump session '{sid}' {why}"));
            let sess = self.sessions.get(sid).map(|e| e.value().clone()).ok_or_else(|| nf("not found or expired"))?;
            Self::check_owner(&sess, tenant, sid)?; if sess.writer_epoch != rt.sql.storage().writer_epoch() {
                self.remove_and_unpin(rt, sid).await; return Err(nf("invalidated by primary epoch change"));
            }
            sess.in_flight.fetch_add(1, Ordering::AcqRel); let _guard = InFlightGuard(sess.clone());
            bail_if!(sess.closed.load(Ordering::Acquire) || !self.sessions.contains_key(sid), nf("not found or expired")); let now_ms = now_unix_ms();
            if now_ms.saturating_sub(sess.created_at_ms) >= sess.max_lifetime_ms {
                drop(_guard); self.remove_and_unpin(rt, sid).await; return Err(nf("expired after max session lifetime"));
            }
            if now_ms.saturating_sub(sess.last_active_ms.load(Ordering::Acquire)) >= sess.idle_ttl_ms {
                drop(_guard); self.remove_and_unpin(rt, sid).await; return Err(nf("expired after idle timeout"));
            }
            sess.last_active_ms.store(now_ms, Ordering::Release);
            let schema = sess.tables.get(&req.table.to_ascii_lowercase()).cloned().ok_or_else(|| DbError::TableNotFound(req.table.clone()))?;
            tenant.check_privilege(&sess.database, Some(&schema.name), Privilege::Select)?; let (snap_lsn, st) = (sess.snap_lsn, rt.sql.storage());
            check_gc_watermark(snap_lsn, st.min_retained_gc_ts())?;
            let after_epk = req.after_key_b64.as_deref().filter(|b| !b.is_empty()).map(|b| B64.decode(b).map_err(|e| sem_err(format!("invalid after_key_b64: {e}")))).transpose()?;
            let q = &tenant.quota; let eff_mem = q.max_query_memory_bytes.min(q.max_tenant_memory_bytes).max(64 * 1024) as usize;
            let max_rows = req.max_rows.unwrap_or(500).clamp(1, 4096);
            let budget = req.max_bytes.map_or_else(|| (4 * 1024 * 1024).min(eff_mem / 2).max(MIN_BATCH_BYTES), |b| b.clamp(MIN_BATCH_BYTES, (8 * 1024 * 1024).min(eff_mem)));
            let qos = QueryQos::new_with_global(tenant, Duration::from_millis(q.max_query_timeout_ms.clamp(1, 86_400_000)), rt.sql.tenant_mem_counter(tenant.tenant_id), rt.sql.global_mem_budget());
            let scoped = rt.sql.txn_manager().scoped_storage(tenant.tenant_id); let pfx = encode_table_row_prefix(tenant.tenant_id, schema.table_id);
            let end = prefix_end(&pfx).ok_or_else(|| int_err("table prefix overflow"))?;
            let start = after_epk.as_deref().map_or_else(|| pfx.clone(), |e| next_key_after(&pfx, e));
            let page = scoped.scan_budgeted(&start, &end, snap_lsn, max_rows, (budget / 3).max(8192)).await?;
            let esz = |(k, v): &(Bytes, Bytes)| (k.len() as u64).saturating_add(v.len() as u64 + 64); if !page.entries.is_empty() {
                qos.try_alloc(page.entries.iter().map(esz).sum()).map_err(|e| match page.entries.as_slice() {
                    [(k, v)] => single_row_err(&schema, k.get(pfx.len()..).unwrap_or(&[]), v, &e), _ => e,
                })?;
            }
            let exp_idx: Vec<usize> = export_cols(&schema).into_iter().map(|(i, _)| i).collect(); let mut mask = vec![false; schema.columns.len()];
            for &ci in &exp_idx { mask[ci] = true; }
            // Phase-2 opt: single-buffer `out_buf` serialization and lazy `last_epk` borrow.
            let mut out_buf = Vec::with_capacity(budget.min(256 * 1024)); let _ = write!(out_buf, "{{\"as_of_lsn\":{snap_lsn},\"rows\":[");
            let (mut row_buf, mut blobs) = (Vec::with_capacity(schema.columns.len()), Vec::<(usize, BlobRef)>::new());
            let (mut emitted, mut last_epk, mut stopped) = (0u64, None::<&[u8]>, false); for (k, v) in &page.entries {
                qos.check_deadline()?; let epk = k.get(pfx.len()..).ok_or_else(|| cor_err("row key shorter than table prefix"))?;
                if emitted > 0 && (qos.used_bytes() as usize >= budget || out_buf.len() >= budget) { stopped = true; break; }
                let dec_b = (v.len() as u64).saturating_add((schema.columns.len() as u64).saturating_mul(24)).saturating_add(32);
                if !try_row_alloc(&qos, (budget, emitted), (dec_b, 2), (&schema, epk, v))? { stopped = true; break; }
                decode_row_into(v, schema.columns.len(), Some(&mask), &mut row_buf, &mut blobs)?; if !blobs.is_empty() {
                    let bsum: u64 = blobs.iter().map(|(_, r)| r.byte_len as u64).sum();
                    if !try_row_alloc(&qos, (budget, emitted), (bsum, 2), (&schema, epk, v))? { stopped = true; break; }
                    for &(ci, ref br) in &blobs {
                        let bkey = encode_blob_key(tenant.tenant_id, schema.table_id, epk, br.col_id);
                        let blob = scoped.get(&bkey, snap_lsn).await?.ok_or_else(|| cor_err(format!("missing blob for '{}' col_id {}", schema.name, br.col_id)))?;
                        row_buf[ci] = Datum::Jsonb(Jsonb::from_trusted_bytes(blob));
                    }
                }
                let est_ser = 2 + (exp_idx.len() as u64).saturating_mul(2) + exp_idx.iter().map(|&ci| est_datum_bytes(&row_buf[ci])).sum::<u64>();
                if !try_row_alloc(&qos, (budget, emitted), (est_ser, 1), (&schema, epk, v))? { stopped = true; break; }
                let saved = out_buf.len(); when!(emitted > 0 => out_buf.push(b','));
                let row_start = out_buf.len(); let serr = |e: serde_json::Error| int_err(format!("serialize dump row: {e}")); {
                    let mut ser = serde_json::Serializer::new(&mut out_buf); let mut seq = ser.serialize_seq(Some(exp_idx.len())).map_err(serr)?;
                    for &ci in &exp_idx { seq.serialize_element(&DumpDatum(&row_buf[ci])).map_err(serr)?; }
                    SerializeSeq::end(seq).map_err(serr)?;
                }
                let extra = ((out_buf.len() - row_start) as u64).saturating_sub(est_ser);
                let alloc_err = (extra > 0).then(|| qos.try_alloc(extra).err()).flatten();
                if alloc_err.is_some() || (emitted > 0 && out_buf.len() > budget) {
                    out_buf.truncate(saved); if let Some(e) = alloc_err { bail_if!(emitted == 0, single_row_err(&schema, epk, v, &e)); }
                    stopped = true; break;
                }
                emitted += 1; last_epk = Some(epk);
            }
            check_gc_watermark(snap_lsn, st.min_retained_gc_ts())?; let has_more = stopped || page.has_more;
            let _ = write!(out_buf, "],\"row_count\":{emitted},\"has_more\":{has_more}");
            if has_more && let Some(k) = last_epk { let _ = write!(out_buf, ",\"next_key_b64\":\"{}\"", B64.encode(k)); }
            let _ = write!(out_buf, ",\"peak_batch_memory_bytes\":{}}}", qos.used_bytes()); drop((page, row_buf, qos));
            Ok(mk_scan_out(Bytes::from(out_buf), emitted, snap_lsn, sess.database.clone()))
        }
        pub async fn close_session(&self, rt: &NodeRuntime, t: &TenantContext, sid: &str) -> DbResult<bool> {
            let Some(ex) = self.sessions.get(sid).map(|e| e.value().clone()) else { return Ok(false); }; Self::check_owner(&ex, t, sid)?;
            Ok(self.remove_and_unpin(rt, sid).await)
        }
        async fn close_where(&self, rt: &NodeRuntime, pred: impl Fn(&DumpSession) -> bool) {
            let ids: Vec<_> = self.sessions.iter().filter(|e| pred(e.value())).map(|e| e.key().clone()).collect();
            for id in ids { self.remove_and_unpin(rt, &id).await; }
        }
        pub async fn close_tenant_sessions(&self, rt: &NodeRuntime, tid: TenantId) { self.close_where(rt, |s| s.tenant_id == tid).await; }
        pub async fn close_all_sessions(&self, rt: &NodeRuntime) { self.close_where(rt, |_| true).await; }
        pub async fn reap_expired(&self, rt: &NodeRuntime) -> usize {
            let (now, ep) = (now_unix_ms(), rt.sql.storage().writer_epoch());
            let exp = |s: &Arc<DumpSession>, ts: u64| {
                s.in_flight.load(Ordering::Acquire) == 0
                    && (s.writer_epoch != ep
                        || ts.saturating_sub(s.created_at_ms) >= s.max_lifetime_ms
                        || ts.saturating_sub(s.last_active_ms.load(Ordering::Acquire)) >= s.idle_ttl_ms)
            };
            let ids: Vec<_> = self.sessions.iter().filter(|e| exp(e.value(), now)).map(|e| e.key().clone()).collect(); let mut n = 0;
            for id in ids { if let Some((_, sess)) = self.sessions.remove_if(&id, |_, s| exp(s, now_unix_ms())) { release_pin(rt, &self.pending_unpins, sess, false).await; n += 1; } }
            if rt.role == NodeRole::Primary && !self.pending_unpins.is_empty() {
                let pins: Vec<_> = self.pending_unpins.iter().map(|p| p.key().clone()).collect();
                for pin in pins { when!(rt.sql.storage().unpin_snapshot(&pin).await.is_ok() => self.pending_unpins.remove(&pin)); }
            }
            n
        }
        async fn remove_and_unpin(&self, rt: &NodeRuntime, sid: &str) -> bool {
            let Some((_, sess)) = self.sessions.remove(sid) else { return false; }; release_pin(rt, &self.pending_unpins, sess, true).await; true
        }
    }
}
afns! {
    async fn release_pin(rt: &NodeRuntime, pending: &Arc<DashSet<String>>, sess: Arc<DumpSession>, wait: bool) {
        if sess.closed.swap(true, Ordering::AcqRel) { return; }
        let (is_primary, st, pending) = (rt.role == NodeRole::Primary, rt.sql.storage().clone(), pending.clone()); let h = tokio::spawn(async move {
            if wait {
                let dl = tokio::time::Instant::now() + Duration::from_secs(5);
                while sess.in_flight.load(Ordering::Acquire) > 0 && tokio::time::Instant::now() < dl { tokio::time::sleep(Duration::from_millis(5)).await; }
            }
            if is_primary && let Err(e) = st.unpin_snapshot(&sess.pin_name).await {
                tracing::warn!(session_id = %sess.session_id, pin = %sess.pin_name, "unpin dump failed: {e}"); pending.insert(sess.pin_name.clone());
            }
        }); let _ = h.await;
    }
}
fns! {
    fn try_row_alloc(qos: &QueryQos, (budget, emitted): (usize, u64), (b, mult): (u64, usize), (s, epk, v): (&TableSchema, &[u8], &Bytes)) -> DbResult<bool> {
        ret_if!(emitted > 0 && (qos.used_bytes() as usize).saturating_add((b as usize).saturating_mul(mult)) > budget, Ok(false));
        if let Err(e) = qos.try_alloc(b) { bail_if!(emitted == 0, single_row_err(s, epk, v, &e)); return Ok(false); }
        Ok(true)
    }
    fn mk_scan_out(body: Bytes, row_count: u64, as_of_lsn: Lsn, database: String) -> DumpScanOutput { DumpScanOutput { body, row_count, as_of_lsn, database } }
    pub fn spawn_dump_session_reaper(state: AppState, mut sd: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let (mut tk, mut ticks, mut prev_live) = (skip_interval(Duration::from_secs(1)), 0u64, HashSet::<TenantId>::new()); loop {
                tokio::select! {
                    _ = wait_shutdown(&mut sd) => break, _ = tk.tick() => {
                        let rt = state.current_runtime(); let _ = state.dump_sessions.reap_expired(&rt).await;
                        ticks = ticks.wrapping_add(1); if ticks.is_multiple_of(10) {
                            if let Ok(list) = rt.sql.tenants().list_tenants_arc().await {
                                let live: HashSet<TenantId> = list.iter().map(|t| t.tenant_id).collect();
                                let live_slugs: HashSet<&str> = list.iter().map(|t| t.slug.as_str()).collect(); state.quotas.prune_tenants(&live);
                                state.metrics.prune_tenants(&live_slugs); for &tid in prev_live.difference(&live) {
                                    if tid != simpledb_common::DEFAULT_TENANT_ID {
                                        rt.sql.remove_tenant_state(tid); state.idem_locks.retain(|(t, _), _| *t != tid);
                                    }
                                }
                                prev_live = live;
                            }
                            rt.sql.sessions.reap_expired();
                            state.session_no_bs.retain(|id, _| rt.sql.sessions.has_session(*id));
                        }
                    }
                }
            }
        })
    }
    fn resolve_idle_ttl(req: Option<u64>) -> Duration {
        let def = std::env::var("SIMPLEDB_DUMP_SESSION_IDLE_TTL_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(60);
        Duration::from_secs(req.unwrap_or(def).clamp(1, 3600))
    }
    fn resolve_max_lifetime() -> Duration {
        let def = std::env::var("SIMPLEDB_DUMP_SESSION_MAX_LIFETIME_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(3600);
        Duration::from_secs(def.clamp(60, 86_400))
    }
    fn export_cols(s: &TableSchema) -> Vec<(usize, &simpledb_catalog::ColumnDef)> { s.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).collect() }
    fn est_datum_bytes(d: &Datum) -> u64 {
        match d {
            Datum::Null => 4, Datum::Bool(_) => 5, Datum::UInt64(_) | Datum::Int64(_) | Datum::Float64(_) | Datum::Date(_) => 20,
            Datum::WideDecimal(d) => d.digits() + 4, Datum::Decimal(_) | Datum::Timestamp(_) | Datum::Time(_) => 32,
            Datum::Enum(_, s) | Datum::String(s) => (s.len() as u64).saturating_add(2),
            Datum::Bytes(b) => (b.len() as u64).saturating_mul(2).saturating_add(2), Datum::Jsonb(j) => (j.len() as u64).saturating_add(24),
        }
    }
    fn fmt_datum_brief(d: &Datum) -> String {
        match d {
            Datum::Null => "NULL".into(), Datum::Bool(b) => b.to_string(),
            Datum::Enum(_, s) | Datum::String(s) => format!("'{}'", truncate_chars(s, 64)),
            Datum::Bytes(b) => format!("X'{}'{}", hex::encode(&b[..b.len().min(32)]), if b.len() > 32 { "..." } else { "" }),
            Datum::Jsonb(j) if j.len() > 256 => format!("<jsonb {}B>", j.len()), Datum::Jsonb(j) => truncate_chars(&j.as_ref().to_json_string(), 64),
            _ => d.to_string_lossy().unwrap_or_default(),
        }
    }
    fn fmt_row_pk(s: &TableSchema, epk: &[u8], raw: &Bytes) -> String {
        let pks = s.pk_col_indices(); if pks.iter().any(|&i| s.columns[i].collation.normalizes_keys()) {
            let mut mask = vec![false; s.columns.len()]; for &i in &pks { mask[i] = true; }
            let mut row = Vec::new(); if decode_row_into(raw, mask.len(), Some(&mask), &mut row, &mut Vec::new()).is_ok() {
                return pks.iter().map(|&i| format!("{}={}", s.columns[i].name, fmt_datum_brief(&row[i]))).collect::<Vec<_>>().join(", ");
            }
        }
        let hex_fb = || format!("key=0x{}", hex::encode(&epk[..epk.len().min(32)]));
        let (mut rem, mut parts) = (epk, Vec::with_capacity(s.primary_key.len())); for pk in &s.primary_key {
            let Ok((d, next)) = decode_datum_memcomparable(rem) else { return hex_fb(); }; parts.push(format!("{pk}={}", fmt_datum_brief(&d)));
            rem = next;
        }
        if parts.is_empty() { hex_fb() } else { parts.join(", ") }
    }
    fn single_row_err(s: &TableSchema, epk: &[u8], raw: &Bytes, inner: &DbError) -> DbError {
        DbError::QueryLimitExceeded(format!("dump row in table '{}' ({}) exceeds memory budget: {inner}", s.name, fmt_row_pk(s, epk, raw)))
    }
    pub fn format_trigger_ddl(tr: &TriggerSchema) -> String {
        let t = match tr.timing { TriggerTiming::Before => "BEFORE", TriggerTiming::After => "AFTER" };
        let e = match tr.event { TriggerEvent::Insert => "INSERT", TriggerEvent::Update => "UPDATE", TriggerEvent::Delete => "DELETE" };
        let body = simpledb_sql::triggers::format_trigger_body_compound(&tr.body_sql);
        format!("CREATE TRIGGER {} {t} {e} ON {} FOR EACH ROW {body}", quote_ident(&tr.name), quote_ident(&tr.table_name))
    }
    fn topo_sort_tables(tables: Vec<TableSchema>) -> Vec<TableSchema> {
        let lo: BTreeMap<_, _> = tables.iter().map(|t| (t.name.to_ascii_lowercase(), t.name.clone())).collect();
        let mut map: BTreeMap<_, _> = tables.into_iter().map(|t| (t.name.clone(), t)).collect();
        let mut indeg: BTreeMap<_, usize> = map.keys().map(|k| (k.clone(), 0)).collect(); let mut ch: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (tbl, sch) in &map {
            let mut seen = HashSet::new(); for fk in &sch.foreign_keys {
                if let Some(p) = lo.get(&fk.ref_table.to_ascii_lowercase()) && p != tbl && seen.insert(p.clone()) {
                    ch.entry(p.clone()).or_default().push(tbl.clone()); *indeg.entry(tbl.clone()).or_default() += 1;
                }
            }
        }
        let mut ready: BTreeSet<_> = indeg.iter().filter(|&(_, &d)| d == 0).map(|(k, _)| k.clone()).collect();
        let mut out = Vec::with_capacity(map.len()); while let Some(name) = ready.pop_first() {
            out.extend(map.remove(&name)); for c in ch.remove(&name).unwrap_or_default() {
                if let Some(d) = indeg.get_mut(&c) { *d = d.saturating_sub(1); if *d == 0 { ready.insert(c); } }
            }
        }
        out.extend(map.into_values()); out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_catalog::partition::{HashAlgo, PartitionPlacement, PartitionSpec, PartitionState, PartitionStrategy};
    use simpledb_common::config::{AuthConfig, StorageConfig, TxnConfig};
    use simpledb_common::jsonb::Jsonb;

    #[test]
    fn inv_v6_dump_datum_escapes_all_smdb_sentinels() {
        for sentinel in ["$smdb_json_null", "$smdb_json", "$smdb_f64", "$smdb_hex", "$smdb_i64", "$smdb_decimal", "$smdb_date", "$smdb_timestamp"] {
            let raw = serde_json::json!({ sentinel: "42" }); let d = Datum::Jsonb(Jsonb::from_serde_value(&raw));
            let dumped = serde_json::to_value(DumpDatum(&d)).unwrap();
            assert!(dumped.get("$smdb_json").is_some(), "DumpDatum must escape sentinel key {sentinel}: got {dumped}");
            let restored = Datum::from_json_param(&dumped); assert_eq!(restored, d, "round-trip failed for sentinel {sentinel}");
        }
    }

    #[tokio::test]
    async fn dump_allows_partitioned_table_and_preserves_partition_ddl() {
        let node = crate::server::start_primary_node(
            "127.0.0.1:0".parse().unwrap(),
            "default",
            StorageConfig::default(),
            TxnConfig::default(),
            AuthConfig::default(),
        )
        .await
        .unwrap();
        let rt = node.state.current_runtime();
        let tctx = TenantContext::default_tenant();
        rt.sql
            .execute(&tctx, simpledb_sql::QueryRequestOpts::default(), "CREATE TABLE part_t (id INT PRIMARY KEY, v VARCHAR(32))", &[])
            .await
            .unwrap();
        rt.sql
            .execute(&tctx, simpledb_sql::QueryRequestOpts::default(), "INSERT INTO part_t VALUES (1, 'a'), (2, 'b')", &[])
            .await
            .unwrap();

        // Attach a HASH partition specification to the table in catalog and commit.
        let mut schema = rt
            .sql
            .catalog()
            .get_table(tctx.tenant_id, "default", "part_t", None)
            .await
            .unwrap()
            .unwrap();
        schema.partition = Some(PartitionSpec {
            strategy: PartitionStrategy::Hash {
                columns: vec!["id".into()],
                algo: HashAlgo::ModInt,
                num_partitions: 2,
            },
            placements: vec![
                PartitionPlacement { partition_id: 0, name: "p0".into(), cell_id: "default".into(), state: PartitionState::Active },
                PartitionPlacement { partition_id: 1, name: "p1".into(), cell_id: "default".into(), state: PartitionState::Active },
            ],
            epoch: 1,
            storage_id: 0,
            previous_storage_id: 0,
            readable_since: 0,
        });
        let mut tx = rt
            .sql
            .txn_manager()
            .begin_ephemeral(&tctx, simpledb_common::IsolationLevel::RepeatableRead, false)
            .unwrap();
        rt.sql
            .catalog()
            .save_table_schema(tctx.tenant_id, &schema, &mut tx, rt.sql.txn_manager().lock_manager())
            .await
            .unwrap();
        rt.sql
            .txn_manager()
            .commit_ephemeral(tx, simpledb_common::Durability::Sync, None)
            .await
            .unwrap();

        // Dump session MUST allow the partitioned table, emit PARTITION BY in DDL, and scan all rows.
        let sess = node
            .state
            .dump_sessions
            .create_session(&rt, &tctx, "default".into(), None, Some(60))
            .await
            .expect("dump session must allow partitioned table");
        let tbl = sess.tables.iter().find(|t| t.name == "part_t").expect("part_t missing from dump");
        assert!(
            tbl.ddl.to_ascii_uppercase().contains("PARTITION BY"),
            "dump DDL must preserve PARTITION BY: {}",
            tbl.ddl
        );
        let scan = node
            .state
            .dump_sessions
            .scan_batch(
                &rt,
                &tctx,
                &sess.session_id,
                &DumpScanRequest {
                    table: "part_t".into(),
                    after_key_b64: None,
                    max_rows: Some(100),
                    max_bytes: Some(1024 * 1024),
                },
            )
            .await
            .unwrap();
        assert_eq!(scan.row_count, 2);
        let parsed: serde_json::Value = serde_json::from_slice(&scan.body).unwrap();
        assert_eq!(parsed["rows"].as_array().unwrap().len(), 2);

        node.shutdown().await;
    }

    #[test]
    fn format_trigger_ddl_avoids_double_begin_and_internal_signal() {
        let compound = TriggerSchema {
            db_id: 1,
            name: "tr_comp".into(),
            table_name: "orders".into(),
            timing: TriggerTiming::Before,
            event: TriggerEvent::Insert,
            body_sql: "BEGIN SET NEW.v = 1; INSERT INTO log VALUES (NEW.id); END".into(),
            definer_role: None,
            definer_enforce_rbac: false,
            definer_grants: Vec::new(),
        };
        let ddl = format_trigger_ddl(&compound);
        assert!(
            !ddl.to_ascii_uppercase().contains("BEGIN BEGIN"),
            "compound trigger DDL must not double-wrap BEGIN: {ddl}"
        );
        assert!(ddl.contains("CREATE TRIGGER `tr_comp` BEFORE INSERT ON `orders` FOR EACH ROW BEGIN"));

        let single = TriggerSchema {
            db_id: 1,
            name: "tr_single".into(),
            table_name: "orders".into(),
            timing: TriggerTiming::After,
            event: TriggerEvent::Update,
            body_sql: "INSERT INTO audit VALUES (NEW.id)".into(),
            definer_role: None,
            definer_enforce_rbac: false,
            definer_grants: Vec::new(),
        };
        let ddl_single = format_trigger_ddl(&single);
        assert!(
            ddl_single.contains("FOR EACH ROW BEGIN INSERT INTO audit VALUES (NEW.id); END"),
            "single-statement trigger DDL must wrap cleanly: {ddl_single}"
        );
    }

    #[tokio::test]
    async fn server_configurable_body_limits_ephemeral_session_headers_and_sdm2_batch() {
        use crate::protocol::{HDR_ERROR_KIND, WIRE_MULTI_BIN_CONTENT_TYPE_V2};
        use crate::server::{ServerOptions, start_primary_node_with_options};

        let opts = ServerOptions {
            max_query_body_bytes: 3 * 1024 * 1024,
            max_compressed_body_bytes: 2 * 1024 * 1024,
            ..ServerOptions::default()
        };
        let node = start_primary_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            "default",
            StorageConfig::default(),
            TxnConfig::default(),
            AuthConfig::default(),
            opts,
        )
        .await
        .unwrap();
        let client = reqwest::Client::new();
        let base = node.url();

        // 1. >2 MiB body on `/v1/execute` succeeds past the old hardcoded 2 MiB cliff; >3 MiB returns 413 + payload_too_large.
        let prep_resp = client
            .post(format!("{base}/v1/prepare"))
            .json(&serde_json::json!({"sql": "SELECT ? AS big"}))
            .send()
            .await
            .unwrap();
        assert!(prep_resp.status().is_success());
        let prep_v: serde_json::Value = prep_resp.json().await.unwrap();
        let stmt_id = prep_v["stmt_id"].as_str().unwrap().to_string();

        let big_ok = "a".repeat(2_200_000);
        let exec_ok = client
            .post(format!("{base}/v1/execute"))
            .json(&serde_json::json!({"stmt_id": stmt_id, "params": [big_ok]}))
            .send()
            .await
            .unwrap();
        assert_eq!(exec_ok.status(), 200, "2.2 MiB /v1/execute must succeed when max_query_body_bytes=3 MiB");

        let too_big = "b".repeat(3_300_000);
        let exec_413 = client
            .post(format!("{base}/v1/query"))
            .json(&serde_json::json!({"sql": "SELECT ?", "params": [too_big]}))
            .send()
            .await
            .unwrap();
        assert_eq!(exec_413.status(), 413);
        assert_eq!(
            exec_413.headers().get(HDR_ERROR_KIND).and_then(|v| v.to_str().ok()),
            Some("payload_too_large")
        );
        let err_v: serde_json::Value = exec_413.json().await.unwrap();
        assert_eq!(err_v["error"]["kind"], "payload_too_large");

        // 2. Stateless `/v1/query` WITHOUT x-db-session-id still honors session headers (ephemeral session).
        let gc = client
            .post(format!("{base}/v1/query"))
            .header("x-db-group-concat-max-len", "5")
            .json(&serde_json::json!({
                "sql": "SELECT GROUP_CONCAT(v ORDER BY v SEPARATOR ',') FROM (SELECT 'abcd' AS v UNION ALL SELECT 'efgh' AS v) t"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(gc.status(), 200);
        let gc_v: serde_json::Value = gc.json().await.unwrap();
        assert_eq!(gc_v["rows"][0][0], "abcd,");

        // 3. Multi-statement `/v1/query` and `/v1/tx/batch` honor `Accept: SDM2` (`rows_changed`) and session headers.
        client
            .post(format!("{base}/v1/query"))
            .json(&serde_json::json!({"sql": "CREATE TABLE bm_t (id INT PRIMARY KEY, v INT)"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{base}/v1/query"))
            .json(&serde_json::json!({"sql": "INSERT INTO bm_t VALUES (1, 10)"}))
            .send()
            .await
            .unwrap();
        let multi_q = client
            .post(format!("{base}/v1/query"))
            .header("accept", WIRE_MULTI_BIN_CONTENT_TYPE_V2)
            .header("x-db-group-concat-max-len", "5")
            .json(&serde_json::json!({
                "sql": "UPDATE bm_t SET v = 10 WHERE id = 1; SELECT GROUP_CONCAT(v ORDER BY v SEPARATOR ',') FROM (SELECT 'abcd' AS v UNION ALL SELECT 'efgh' AS v) t"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(multi_q.status(), 200);
        assert_eq!(
            multi_q.headers().get("content-type").and_then(|v| v.to_str().ok()),
            Some(WIRE_MULTI_BIN_CONTENT_TYPE_V2)
        );
        let dec_mq = simpledb_common::codec::decode_binary_multi_resp_v2(&multi_q.bytes().await.unwrap()).unwrap();
        assert_eq!(dec_mq.results.len(), 2);
        assert_eq!(dec_mq.results[0].rows_affected, 1);
        assert_eq!(dec_mq.results[0].rows_changed, Some(0));
        assert_eq!(dec_mq.results[1].rows[0][0], simpledb_common::Datum::String("abcd,".into()));

        let batch_resp = client
            .post(format!("{base}/v1/tx/batch"))
            .header("accept", WIRE_MULTI_BIN_CONTENT_TYPE_V2)
            .header("x-db-group-concat-max-len", "5")
            .json(&serde_json::json!({
                "statements": [
                    {"sql": "UPDATE bm_t SET v = 10 WHERE id = 1"},
                    {"sql": "SELECT GROUP_CONCAT(v ORDER BY v SEPARATOR ',') FROM (SELECT 'abcd' AS v UNION ALL SELECT 'efgh' AS v) t"}
                ]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(batch_resp.status(), 200);
        assert_eq!(
            batch_resp.headers().get("content-type").and_then(|v| v.to_str().ok()),
            Some(WIRE_MULTI_BIN_CONTENT_TYPE_V2)
        );
        let raw_sdm2 = batch_resp.bytes().await.unwrap();
        let dec = simpledb_common::codec::decode_binary_multi_resp_v2(&raw_sdm2).unwrap();
        assert_eq!(dec.results.len(), 2);
        assert_eq!(dec.results[0].rows_affected, 1);
        assert_eq!(dec.results[0].rows_changed, Some(0));
        assert_eq!(dec.results[1].rows[0][0], simpledb_common::Datum::String("abcd,".into()));

        // Stateless `/v1/tx/batch` (no session headers) also harvests per-statement rows_changed & warnings in SDM2.
        let stateless_batch = client
            .post(format!("{base}/v1/tx/batch"))
            .header("accept", WIRE_MULTI_BIN_CONTENT_TYPE_V2)
            .json(&serde_json::json!({
                "statements": [
                    {"sql": "UPDATE bm_t SET v = 10 WHERE id = 1"},
                    {"sql": "INSERT IGNORE INTO bm_t VALUES (1, 99)"},
                    {"sql": "UPDATE bm_t SET v = 20 WHERE id = 1"}
                ]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(stateless_batch.status(), 200);
        let dec_sl = simpledb_common::codec::decode_binary_multi_resp_v2(&stateless_batch.bytes().await.unwrap()).unwrap();
        assert_eq!(dec_sl.results.len(), 3);
        assert_eq!(dec_sl.results[0].rows_affected, 1);
        assert_eq!(dec_sl.results[0].rows_changed, Some(0));
        assert_eq!(dec_sl.results[1].rows_affected, 0);
        assert!(
            !dec_sl.results[1].warnings.is_empty(),
            "INSERT IGNORE duplicate in stateless /v1/tx/batch must emit warning in SDM2"
        );
        assert_eq!(dec_sl.results[2].rows_affected, 1);
        assert_eq!(dec_sl.results[2].rows_changed, Some(1));

        // 4. `/v1/sessions/{id}/config`: atomic validation (bad charset+collation rejects without partial apply)
        //    and valid config applies sql_mode, independent charsets, collation_connection, and client_host cleanly.
        let s_resp: serde_json::Value = client
            .post(format!("{base}/v1/sessions"))
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let sid = s_resp["session_id"].as_str().unwrap();

        let bad_cfg = client
            .post(format!("{base}/v1/sessions/{sid}/config"))
            .json(&serde_json::json!({
                "sql_mode": "NO_BACKSLASH_ESCAPES",
                "character_set_connection": "latin1",
                "collation_connection": "utf8mb4_bin"
            }))
            .send()
            .await
            .unwrap();
        assert_ne!(bad_cfg.status(), 200, "mismatched charset/collation must be rejected");

        let ok_cfg = client
            .post(format!("{base}/v1/sessions/{sid}/config"))
            .json(&serde_json::json!({
                "sql_mode": "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES",
                "character_set_client": "latin1",
                "character_set_connection": "utf8mb4",
                "character_set_results": "ascii",
                "collation_connection": "utf8mb4_bin",
                "client_host": "10.20.30.40"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(ok_cfg.status(), 200, "valid session config must succeed");

        let coll_q: serde_json::Value = client
            .post(format!("{base}/v1/query"))
            .header("x-db-session-id", sid)
            .json(&serde_json::json!({"sql": "SHOW VARIABLES LIKE 'collation_connection'"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(coll_q["rows"][0][1], "utf8mb4_bin");
        let cs_client_q: serde_json::Value = client
            .post(format!("{base}/v1/query"))
            .header("x-db-session-id", sid)
            .json(&serde_json::json!({"sql": "SHOW VARIABLES LIKE 'character_set_client'"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cs_client_q["rows"][0][1], "latin1");
        let cs_res_q: serde_json::Value = client
            .post(format!("{base}/v1/query"))
            .header("x-db-session-id", sid)
            .json(&serde_json::json!({"sql": "SHOW VARIABLES LIKE 'character_set_results'"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cs_res_q["rows"][0][1], "ascii");
        let mode_q: serde_json::Value = client
            .post(format!("{base}/v1/query"))
            .header("x-db-session-id", sid)
            .json(&serde_json::json!({"sql": "SHOW VARIABLES LIKE 'sql_mode'"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(mode_q["rows"][0][1], "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES");
        let user_q: serde_json::Value = client
            .post(format!("{base}/v1/query"))
            .header("x-db-session-id", sid)
            .json(&serde_json::json!({"sql": "SELECT USER(), CURRENT_USER()"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(user_q["rows"][0][0], "anonymous@10.20.30.40");
        assert_eq!(user_q["rows"][0][1], "anonymous@%");

        // 5. `/v1/prepare` uses the AST + Schema Binder (validates columns with 1054 and expands info_schema).
        let bad_col = client
            .post(format!("{base}/v1/prepare"))
            .json(&serde_json::json!({"sql": "SELECT nonexistent_col FROM bm_t", "describe_only": true}))
            .send()
            .await
            .unwrap();
        assert!(!bad_col.status().is_success());
        let bad_col_v: serde_json::Value = bad_col.json().await.unwrap();
        assert_eq!(bad_col_v["error"]["code"], 1054);

        let ok_prep = client
            .post(format!("{base}/v1/prepare"))
            .json(&serde_json::json!({"sql": "SELECT id + 1 AS next_id, v FROM bm_t WHERE id = ?", "describe_only": true}))
            .send()
            .await
            .unwrap();
        assert_eq!(ok_prep.status(), 201);
        let ok_prep_v: serde_json::Value = ok_prep.json().await.unwrap();
        assert_eq!(ok_prep_v["param_count"], 1);
        assert_eq!(ok_prep_v["columns"][0]["name"], "next_id");
        assert_eq!(ok_prep_v["columns"][0]["type"], "BIGINT");
        assert_eq!(ok_prep_v["columns"][1]["name"], "v");
        assert_eq!(ok_prep_v["columns"][1]["type"], "INT");

        // 6. B5-12: Stateless `/v1/query`, `/v1/query/batch`, and `/v1/tx/batch` (no `x-db-session-id`)
        //    must honor `x-db-client-host` and `x-db-conn-id` via ephemeral session headers.
        let stateless_q: serde_json::Value = client
            .post(format!("{base}/v1/query"))
            .header("x-db-client-host", "192.0.2.77")
            .header("x-db-conn-id", "4242")
            .json(&serde_json::json!({"sql": "SELECT USER(), CURRENT_USER(), CONNECTION_ID()"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(stateless_q["rows"][0][0], "anonymous@192.0.2.77");
        assert_eq!(stateless_q["rows"][0][1], "anonymous@%");
        assert_eq!(stateless_q["rows"][0][2], 4242);

        let stateless_qb: serde_json::Value = client
            .post(format!("{base}/v1/query/batch"))
            .header("x-db-client-host", "198.51.100.9")
            .header("x-db-conn-id", "5151")
            .json(&serde_json::json!({
                "queries": [{"sql": "SELECT USER(), CURRENT_USER(), CONNECTION_ID()"}]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(stateless_qb["results"][0]["rows"][0][0], "anonymous@198.51.100.9");
        assert_eq!(stateless_qb["results"][0]["rows"][0][1], "anonymous@%");
        assert_eq!(stateless_qb["results"][0]["rows"][0][2], 5151);

        let stateless_txb: serde_json::Value = client
            .post(format!("{base}/v1/tx/batch"))
            .header("x-db-client-host", "203.0.113.88")
            .header("x-db-conn-id", "7777")
            .json(&serde_json::json!({
                "statements": [{"sql": "SELECT USER(), CURRENT_USER(), CONNECTION_ID()"}]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(stateless_txb["results"][0]["rows"][0][0], "anonymous@203.0.113.88");
        assert_eq!(stateless_txb["results"][0]["rows"][0][1], "anonymous@%");
        assert_eq!(stateless_txb["results"][0]["rows"][0][2], 7777);

        node.shutdown().await;
    }

    #[tokio::test]
    async fn f09_dump_session_slot_reservation_atomic_and_trigger_rbac() {
        use crate::server::{ServerOptions, start_primary_node_with_options};
        use simpledb_common::{ApiKeyRole, RbacGrant};

        let opts = ServerOptions {
            max_dump_sessions_global: 3,
            max_dump_sessions_per_tenant: 2,
            ..ServerOptions::default()
        };
        let node = start_primary_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            "default",
            StorageConfig::default(),
            TxnConfig::default(),
            AuthConfig::default(),
            opts,
        )
        .await
        .unwrap();
        let rt = node.state.current_runtime();
        let admin = TenantContext::default_tenant();
        rt.sql
            .execute(
                &admin,
                simpledb_sql::QueryRequestOpts::default(),
                "CREATE TABLE trig_t (id INT PRIMARY KEY, v INT)",
                &[],
            )
            .await
            .unwrap();
        rt.sql
            .execute(
                &admin,
                simpledb_sql::QueryRequestOpts::default(),
                "CREATE TABLE trig_log (id INT PRIMARY KEY)",
                &[],
            )
            .await
            .unwrap();
        rt.sql
            .execute(
                &admin,
                simpledb_sql::QueryRequestOpts::default(),
                "CREATE TRIGGER tr_ins AFTER INSERT ON trig_t FOR EACH ROW INSERT INTO trig_log VALUES (NEW.id)",
                &[],
            )
            .await
            .unwrap();

        // 1. Atomic slot reservation under concurrent burst: 16 parallel create_session calls
        //    must allow AT MOST `max_dump_sessions_per_tenant` (2), never bypassing via TOCTOU.
        let futs = (0..16).map(|_| {
            let mgr = node.state.dump_sessions.clone();
            let rt_c = rt.clone();
            let t_c = admin.clone();
            async move { mgr.create_session(&rt_c, &t_c, "default".into(), None, Some(60)).await }
        });
        let results = futures::future::join_all(futs).await;
        let ok_ids: Vec<String> = results
            .into_iter()
            .filter_map(|r| r.ok().map(|s| s.session_id))
            .collect();
        assert_eq!(ok_ids.len(), 2, "concurrent burst must not bypass max_sessions_tenant=2");
        assert_eq!(node.state.dump_sessions.active_count(), 2);

        for sid in ok_ids {
            assert!(node.state.dump_sessions.close_session(&rt, &admin, &sid).await.unwrap());
        }
        assert_eq!(node.state.dump_sessions.active_count(), 0);

        // Slot guard released cleanly: creating a new session succeeds again.
        let s_again = node
            .state
            .dump_sessions
            .create_session(&rt, &admin, "default".into(), None, Some(60))
            .await
            .unwrap();
        assert!(s_again.triggers.iter().any(|tr| tr.name == "tr_ins"));
        node.state
            .dump_sessions
            .close_session(&rt, &admin, &s_again.session_id)
            .await
            .unwrap();

        // 2. Trigger RBAC: principal with INSERT-only on `trig_t` (no SELECT) MUST be rejected!
        let mut insert_only = TenantContext::default_tenant();
        insert_only.principal = "writer_no_select".into();
        insert_only.role = ApiKeyRole::ReadWrite;
        insert_only.enforce_rbac = true;
        insert_only.grants = vec![RbacGrant {
            database: "default".into(),
            table: "trig_t".into(),
            privileges: vec![Privilege::Insert],
        }];
        let err = node
            .state
            .dump_sessions
            .create_session(&rt, &insert_only, "default".into(), None, Some(60))
            .await
            .unwrap_err();
        assert!(
            matches!(err, DbError::Forbidden(_)),
            "F-09: INSERT-only principal must be forbidden from dumping triggers, got {err:?}"
        );
        // Verify failed create_session released its reserved slot (still 0 active / can create 2 more).
        let s1 = node
            .state
            .dump_sessions
            .create_session(&rt, &admin, "default".into(), None, Some(60))
            .await
            .unwrap();
        let s2 = node
            .state
            .dump_sessions
            .create_session(&rt, &admin, "default".into(), None, Some(60))
            .await
            .unwrap();
        node.state.dump_sessions.close_session(&rt, &admin, &s1.session_id).await.unwrap();
        node.state.dump_sessions.close_session(&rt, &admin, &s2.session_id).await.unwrap();

        node.shutdown().await;
    }
}
