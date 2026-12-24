use dashmap::DashMap;
use parking_lot::Mutex;
use simpledb_catalog::table_locks::{SESSION_ID, TableLocks};
use simpledb_common::{Datum, Datum::Int64 as I, DbError as E, DbResult, Row, TenantContext, TenantId};
use simpledb_txn::{LockMode, Transaction};
use std::collections::{BTreeMap, HashMap as H};
use std::sync::atomic::{AtomicBool, Ordering as AO};
use std::{sync::Arc, time::Duration, time::Instant};
use uuid::Uuid;
const IDLE: Duration = Duration::from_secs(3600);
const MAX_LOCKS: usize = 64;
const MAX_MODE_BYTES: usize = 256;
pub(crate) const MAX_TEMP_TABLE_BYTES: u64 = 64 << 20;
const M: &str = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES,ERROR_FOR_DIVISION_BY_ZERO,DIV_BY_ZERO_NULL,ONLY_FULL_GROUP_BY,NO_ZERO_IN_DATE,NO_ZERO_DATE,TRADITIONAL,NO_AUTO_VALUE_ON_ZERO,ANSI_QUOTES,NO_UNSIGNED_SUBTRACTION,PIPES_AS_CONCAT,REAL_AS_FLOAT,ANSI,HIGH_NOT_PRECEDENCE,IGNORE_SPACE,NO_BACKSLASH_ESCAPES,NO_DIR_IN_CREATE,PAD_CHAR_TO_FULL_LENGTH,TIME_TRUNCATE_FRACTIONAL,ALLOW_INVALID_DATES";
type TempTable = (simpledb_catalog::TableSchema, Vec<Row>);
struct TempEntry {
    id: Uuid,
    revision: u64,
    writer: Option<Uuid>,
    auto_inc_hi: u64,
    schema: simpledb_catalog::TableSchema,
    rows: Vec<Row>,
    bytes: u64,
}
struct Sess {
    mu: Arc<tokio::sync::Mutex<()>>,
    owner: (TenantId, String),
    tenant_mem_limit: u64,
    touched: Instant,
    locks: H<String, u32>,
    sql_mode: String,
    last_insert_id: u64,
    temp_tables: H<(String, String), TempEntry>,
    temp_bytes: u64,
}
pub(crate) struct SessSlot {
    div_by_zero_null: AtomicBool,
    inner: Mutex<Sess>,
}
#[derive(Default)]
pub struct Sessions(DashMap<Uuid, Arc<SessSlot>>, Arc<TableLocks>, Arc<crate::qos::TenantMemRegistry>, Mutex<()>);
struct G<'a>(&'a TableLocks, Uuid, bool);
impl Drop for G<'_> { fn drop(&mut self) { let _ = (!self.2).then(|| self.0.release(self.1)); } }
fn invalid() -> E { E::SemanticError("invalid or expired SQL session".into()) }
impl Sessions {
    pub(crate) fn new(locks: Arc<TableLocks>, tmem: Arc<crate::qos::TenantMemRegistry>) -> Self {
        Self(DashMap::new(), locks, tmem, Mutex::new(()))
    }
    pub fn active_count(&self) -> usize {
        self.0.len()
    }
    pub fn reap_expired(&self) {
        self.0.retain(|id, slot| {
            let mut s = slot.inner.lock();
            if s.touched.elapsed() < IDLE {
                true
            } else {
                let bytes = std::mem::take(&mut s.temp_bytes);
                s.temp_tables.clear();
                self.1.release(*id);
                self.2.release_tenant(s.owner.0, bytes);
                false
            }
        });
    }
    pub fn open(&self, t: &TenantContext) -> DbResult<Uuid> {
        self.reap_expired();
        let active_for_tenant = self.0.iter().filter(|e| e.value().inner.lock().owner.0 == t.tenant_id).count();
        if active_for_tenant >= t.quota.max_active_txns as usize {
            return Err(E::QueryLimitExceeded("tenant SQL session limit reached".into()));
        }
        let (id, owner) = (Uuid::new_v4(), (t.tenant_id, t.principal.clone()));
        let s = Sess { mu: Arc::default(), owner, tenant_mem_limit: t.quota.max_tenant_memory_bytes, touched: Instant::now(), locks: H::new(), sql_mode: M[..42].into(), last_insert_id: 0, temp_tables: H::new(), temp_bytes: 0 };
        let slot = Arc::new(SessSlot { div_by_zero_null: AtomicBool::new(false), inner: Mutex::new(s) });
        self.0.insert(id, slot);
        Ok(id)
    }
    fn touch(&self, t: &TenantContext, id: Uuid) -> DbResult<(Arc<tokio::sync::Mutex<()>>, Arc<SessSlot>)> {
        let slot = self.0.get(&id).map(|e| e.value().clone()).ok_or_else(invalid)?;
        let o = (t.tenant_id, &t.principal);
        let mut s = slot.inner.lock();
        if (s.owner.0, &s.owner.1) != o || s.touched.elapsed() >= IDLE {
            return Err(invalid());
        }
        s.tenant_mem_limit = t.quota.max_tenant_memory_bytes;
        s.touched = Instant::now();
        let mu = s.mu.clone();
        let exp = s.touched + IDLE;
        drop(s);
        self.1.refresh(id, exp);
        Ok((mu, slot))
    }
    pub(crate) async fn run<T>(
        self: &Arc<Self>, t: &TenantContext, id: Uuid, timeout: Duration, f: impl Future<Output = DbResult<T>>,
    ) -> DbResult<T> {
        let (s, _) = self.touch(t, id)?; let to = || E::QueryLimitExceeded("query execution timeout exceeded".into());
        let _r = tokio::time::timeout(timeout, s.lock()).await.map_err(|_| to())?;
        let (_, slot) = self.touch(t, id)?; let fut = ACTIVE.scope((self.clone(), id, slot), Box::pin(f));
        let mut g = G(&self.1, id, false);
        let res = SESSION_ID.scope(id, fut).await;
        // Normal completion (whether Ok or Err) keeps LOCK TABLES locks; only task cancellation/panic releases them.
        g.2 = true;
        res
    }
    pub fn close(&self, t: &TenantContext, id: Uuid) -> DbResult<()> {
        let o = (t.tenant_id, &t.principal);
        if let Some(slot) = self.0.get(&id).map(|e| e.value().clone()) {
            let s = slot.inner.lock();
            if (s.owner.0, &s.owner.1) != o {
                return Err(invalid());
            }
        }
        if let Some((_, removed)) = self.0.remove(&id) {
            let mut s = removed.inner.lock();
            let bytes = std::mem::take(&mut s.temp_bytes);
            s.temp_tables.clear();
            self.2.release_tenant(s.owner.0, bytes);
        }
        self.1.release(id); Ok(())
    }
    pub fn remove_tenant(&self, tid: TenantId) {
        self.0.retain(|id, slot| {
            let mut s = slot.inner.lock();
            if s.owner.0 != tid {
                true
            } else {
                let bytes = std::mem::take(&mut s.temp_bytes);
                s.temp_tables.clear();
                self.1.release(*id);
                self.2.release_tenant(tid, bytes);
                false
            }
        });
    }
}
tokio::task_local! {
    pub(crate) static ACTIVE: (Arc<Sessions>, Uuid, Arc<SessSlot>);
    static DIV_BY_ZERO_OVERRIDE: bool;
}
pub async fn scope_div_by_zero<F: std::future::Future>(val: bool, f: F) -> F::Output {
    DIV_BY_ZERO_OVERRIDE.scope(val, f).await
}
fn with_s<T>(f: impl FnOnce(&Sessions, &mut Sess, Uuid, &SessSlot) -> DbResult<T>) -> DbResult<T> {
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    let r = ACTIVE.try_with(|(r, id, slot)| {
        if !r.0.contains_key(id) {
            return Err(invalid());
        }
        let mut sess = slot.inner.lock();
        f(r, &mut sess, *id, slot)
    });
    r.map_err(e)?
}
pub(crate) fn set_table_locks(db: &str, t: BTreeMap<String, LockMode>) -> DbResult<()> {
    with_s(|r, sess, id, _| { if t.is_empty() { r.1.release(id); Ok(()) } else { r.1.install(id, sess.owner.0, db, t, sess.touched + IDLE) } })
}
pub(crate) fn sql_mode() -> String { with_s(|_, sess, _, _| Ok(sess.sql_mode.clone())).unwrap_or_else(|_| M[..42].into()) }
#[inline]
pub fn div_by_zero_returns_null() -> bool {
    DIV_BY_ZERO_OVERRIDE
        .try_with(|&b| b)
        .unwrap_or_else(|_| ACTIVE.try_with(|(_, _, slot)| slot.div_by_zero_null.load(AO::Relaxed)).unwrap_or(false))
}
pub(crate) fn set_last_insert_id(val: u64) {
    let _ = crate::qos::SCRIPT_LAST_INSERT_ID.try_with(|a| a.store(val, AO::Relaxed));
    let _ = with_s(|_, sess, _, _| { sess.last_insert_id = val; Ok(()) });
}
pub(crate) fn get_last_insert_id() -> u64 {
    if let Ok(v) = with_s(|_, sess, _, _| Ok(sess.last_insert_id)) && v > 0 { return v; }
    crate::qos::SCRIPT_LAST_INSERT_ID.try_with(|a| a.load(AO::Relaxed)).unwrap_or(0)
}
pub(crate) fn create_temp_table(db: &str, schema: simpledb_catalog::TableSchema, if_not_exists: bool, start: Option<u64>) -> DbResult<bool> {
    with_s(|_, sess, _, _| {
        let key = (db.to_ascii_lowercase(), schema.name.to_ascii_lowercase());
        if sess.temp_tables.contains_key(&key) {
            return if if_not_exists { Ok(false) } else { Err(E::TableExists(schema.name)) };
        }
        if sess.temp_tables.len() >= 64 {
            return Err(E::QueryLimitExceeded("session temporary table limit exceeded (max 64)".into()));
        }
        sess.temp_tables.insert(key, TempEntry {
            id: Uuid::new_v4(), revision: 0, writer: None, auto_inc_hi: start.unwrap_or(1).saturating_sub(1), schema, rows: Vec::new(), bytes: 0,
        });
        Ok(true)
    })
}
pub(crate) fn has_temp_table(db: &str, name: &str) -> bool {
    ACTIVE
        .try_with(|(r, id, slot)| {
            if !r.0.contains_key(id) {
                return false;
            }
            let sess = slot.inner.lock();
            !sess.temp_tables.is_empty()
                && sess.temp_tables.contains_key(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
        })
        .unwrap_or(false)
}
// Distributed plans and persisted view definitions cannot resolve session rows.
// Inspect the current session at execution time, even for a cached statement.
pub(crate) fn query_uses_temp(db: &str, q: &sqlparser::ast::Query) -> bool {
    use sqlparser::ast::{ObjectName, Query, Visit, Visitor};
    use std::ops::ControlFlow::{self, Break, Continue};
    if !ACTIVE.try_with(|(_, _, slot)| !slot.inner.lock().temp_tables.is_empty()).unwrap_or(false) {
        return false;
    }
    struct References<'a> {
        db: &'a str,
        // A non-recursive alias becomes visible after its defining query.
        aliases: Vec<(String, Option<*const Query>)>,
    }
    impl Visitor for References<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            if let Some(w) = &q.with {
                for cte in &w.cte_tables {
                    self.aliases.push((cte.alias.name.value.clone(), (!w.recursive).then_some(&*cte.query)));
                }
            }
            Continue(())
        }
        fn post_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            if let Some(w) = &q.with {
                self.aliases.truncate(self.aliases.len() - w.cte_tables.len());
            }
            for (_, pending) in &mut self.aliases {
                if pending.is_some_and(|p| std::ptr::eq(p, q)) { *pending = None; }
            }
            Continue(())
        }
        fn pre_visit_relation(&mut self, name: &ObjectName) -> ControlFlow<()> {
            if let Ok((db, tn)) = crate::executor::resolve_db_and_table(self.db, name)
                && !(name.0.len() == 1 && self.aliases.iter().any(|(n, p)| p.is_none() && n.eq_ignore_ascii_case(&tn)))
                && has_temp_table(&db, &tn)
            { return Break(()); }
            Continue(())
        }
    }
    q.visit(&mut References { db, aliases: Vec::new() }).is_break()
}
pub(crate) fn temp_table_revision(db: &str, name: &str) -> DbResult<(Uuid, u64)> {
    with_s(|_, sess, _, _| {
        let entry = sess.temp_tables.get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .ok_or_else(|| E::TableNotFound(name.into()))?;
        Ok((entry.id, entry.revision))
    })
}
pub(crate) fn temp_table_size(db: &str, name: &str) -> Option<usize> {
    with_s(|_, sess, _, _| {
        Ok(sess
            .temp_tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .map(|e| e.rows.len()))
    })
    .ok()
    .flatten()
}
pub(crate) fn get_temp_table_schema(db: &str, name: &str) -> Option<simpledb_catalog::TableSchema> {
    with_s(|_, sess, _, _| {
        Ok(sess
            .temp_tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .map(|e| e.schema.clone()))
    })
    .ok()
    .flatten()
}
pub(crate) fn inspect_temp_rows<T>(
    db: &str, name: &str, tx: &Transaction, f: impl FnOnce(&[Row], u64) -> DbResult<T>,
) -> DbResult<T> {
    with_s(|_, sess, _, _| {
        let entry = sess.temp_tables.get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .ok_or_else(|| E::TableNotFound(name.into()))?;
        if entry.writer.is_some_and(|id| id != tx.tx_id) { return Err(E::LockWaitTimeout); }
        f(&entry.rows, entry.auto_inc_hi)
    })
}
pub(crate) fn get_temp_table_qos(db: &str, name: &str, qos: &crate::qos::QueryQos, tx: Option<&Transaction>) -> DbResult<Option<TempTable>> {
    match with_s(|_, sess, _, _| {
        let Some(e) = sess.temp_tables.get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase())) else {
            return Ok(None);
        };
        // HTTP can use the same SQL session with distinct transaction IDs.
        // Don't materialize indices that another transaction can roll back.
        if e.writer.is_some() && e.writer != tx.map(|t| t.tx_id) {
            return Err(E::LockWaitTimeout);
        }
        qos.try_alloc(e.bytes)?;
        Ok(Some((e.schema.clone(), e.rows.clone())))
    }) {
        Ok(v) => Ok(v),
        Err(e @ (E::QueryLimitExceeded(_) | E::LockWaitTimeout)) => Err(e),
        Err(_) => Ok(None),
    }
}
// Retain only replaced/deleted rows. Appends need just the old length.
pub(crate) enum TempUndo {
    Write(usize, Vec<(usize, Row)>),
    // REPLACE can delete several rows before appending the replacement.
    Delete(usize, Vec<(usize, Row)>),
    Truncate(Vec<Row>, u64),
}

impl TempUndo {
    fn bytes(&self) -> u64 {
        match self {
            Self::Write(_, rows) | Self::Delete(_, rows) =>
                128 + rows.iter().map(|(_, row)| crate::qos::approx_row_bytes(row) + 32).sum::<u64>(),
            // TRUNCATE moves the existing allocation into the undo log.
            Self::Truncate(rows, _) => rows.iter().map(|row| crate::qos::approx_row_bytes(row)).sum::<u64>().max(128),
        }
    }

    fn restore(self, store: &mut Vec<Row>, hi: &mut u64) {
        match self {
            Self::Truncate(rows, prev) => {
                *store = rows;
                *hi = prev;
            }
            Self::Write(len, replaced) => {
                store.truncate(len);
                for (i, old) in replaced.into_iter().rev() {
                    store[i] = old;
                }
            }
            Self::Delete(kept, deleted) => {
                store.truncate(kept);
                let len = store.len() + deleted.len();
                let mut keep = std::mem::take(store).into_iter();
                let mut deleted = deleted.into_iter().peekable();
                store.reserve(len);
                for i in 0..len {
                    let row = match deleted.next_if(|(index, _)| *index == i) {
                        Some((_, old)) => old,
                        None => keep.next().unwrap(),
                    };
                    store.push(row);
                }
            }
        }
    }
}

pub(crate) struct TempMemGuard<'a> {
    pub(crate) undo: Option<TempUndo>,
    pub(crate) auto_inc_hi: u64,
    tmem: &'a crate::qos::TenantMemRegistry,
    tid: TenantId,
    tenant_lim: u64,
    eff_limit: u64,
    cur_total: u64,
    reserved: u64,
}
impl TempMemGuard<'_> {
    pub(crate) fn cur_total(&self) -> u64 { self.cur_total }
    pub(crate) fn set_total(&mut self, next_total: u64) -> DbResult<()> {
        if next_total > self.eff_limit {
            return Err(E::QueryLimitExceeded(format!(
                "temporary table memory limit exceeded ({} bytes)",
                self.eff_limit
            )));
        }
        if next_total > self.reserved {
            let grow = next_total - self.reserved;
            self.tmem.try_reserve_tenant(self.tid, self.tenant_lim, grow)?;
            self.reserved = next_total;
        }
        self.cur_total = next_total;
        Ok(())
    }
}
pub(crate) fn with_temp_table_budgeted<T>(
    tx: Option<&mut Transaction>,
    db: &str,
    name: &str,
    limit_bytes: u64,
    f: impl FnOnce(&mut simpledb_catalog::TableSchema, &mut Vec<Row>, &mut TempMemGuard<'_>) -> DbResult<T>,
) -> Option<DbResult<T>> {
    with_s(|r, sess, _, _| {
        let tid = sess.owner.0;
        let tenant_lim = sess.tenant_mem_limit;
        let key = (db.to_ascii_lowercase(), name.to_ascii_lowercase());
        let old_sess_bytes = sess.temp_bytes;
        let Some(entry) = sess.temp_tables.get_mut(&key) else {
            return Ok(None);
        };
        if let Some(writer) = entry.writer && tx.as_ref().is_none_or(|t| t.tx_id != writer) {
            return Ok(Some(Err(E::LockWaitTimeout)));
        }
        let other_bytes = old_sess_bytes.saturating_sub(entry.bytes);
        let eff_limit = limit_bytes.min(MAX_TEMP_TABLE_BYTES);
        let mut guard = TempMemGuard {
            undo: None,
            auto_inc_hi: entry.auto_inc_hi,
            tmem: &r.2,
            tid,
            tenant_lim,
            eff_limit,
            cur_total: old_sess_bytes,
            reserved: old_sess_bytes,
        };
        let mut res = f(&mut entry.schema, &mut entry.rows, &mut guard);
        let mut actual_table_bytes: u64 = entry.rows.iter().map(|row| crate::qos::approx_row_bytes(row)).sum();
        let mut retained = 0;
        if let (Some(tx), Some(undo)) = (tx, guard.undo.take()) {
            let bytes = undo.bytes();
            if let Err(e) = guard.set_total(other_bytes + actual_table_bytes + bytes) {
                undo.restore(&mut entry.rows, &mut entry.auto_inc_hi);
                actual_table_bytes = entry.bytes;
                res = Err(e);
            } else {
                retained = bytes;
                entry.revision = entry.revision.wrapping_add(1);
                let (id, old_bytes, prev) = (entry.id, entry.bytes, entry.writer.replace(tx.tx_id));
                let slot = ACTIVE.with(|(_, _, slot)| Arc::downgrade(slot));
                let registry = r.2.clone();
                tx.on_session_change(move |commit| {
                    let Some(slot) = slot.upgrade() else { return };
                    let mut s = slot.inner.lock();
                    // Closing a session already released both live and undo bytes.
                    if s.temp_bytes == 0 { return; }
                    let mut release = bytes;
                    if let Some(table) = s.temp_tables.get_mut(&key).filter(|t| t.id == id) {
                        table.writer = prev;
                        if !commit {
                            undo.restore(&mut table.rows, &mut table.auto_inc_hi);
                            release = bytes + table.bytes - old_bytes;
                            table.bytes = old_bytes;
                        }
                    }
                    s.temp_bytes -= release;
                    registry.release_tenant(tid, release);
                });
            }
        }
        // Ordinary row rollback leaves allocated IDs consumed. Only undoing
        // TRUNCATE restores the sequence that existed before the reset.
        if res.is_ok() { entry.auto_inc_hi = guard.auto_inc_hi; }
        let new_sess_bytes = other_bytes.saturating_add(actual_table_bytes).saturating_add(retained);
        let final_reserved = if guard.reserved > new_sess_bytes {
            r.2.release_tenant(tid, guard.reserved - new_sess_bytes);
            new_sess_bytes
        } else if new_sess_bytes > guard.reserved {
            if r.2.try_reserve_tenant(tid, tenant_lim, new_sess_bytes - guard.reserved).is_ok() {
                new_sess_bytes
            } else {
                // Never record unreserved bytes into `entry.bytes`/`sess.temp_bytes`, preventing
                // over-release and tenant counter underflow on drop/close.
                guard.reserved
            }
        } else {
            guard.reserved
        };
        entry.bytes = final_reserved.saturating_sub(other_bytes + retained);
        sess.temp_bytes = final_reserved;
        Ok(Some(res))
    })
    .ok()
    .flatten()
}
pub(crate) fn truncate_temp_table(tx: &mut Transaction, db: &str, name: &str) -> Option<DbResult<()>> {
    with_temp_table_budgeted(Some(tx), db, name, MAX_TEMP_TABLE_BYTES, |_, rows, mem| {
        if !rows.is_empty() || mem.auto_inc_hi != 0 {
            mem.undo = Some(TempUndo::Truncate(std::mem::take(rows), mem.auto_inc_hi));
        }
        mem.auto_inc_hi = 0;
        Ok(())
    })
}
pub(crate) fn drop_temp_table(db: &str, name: &str) -> bool {
    with_s(|r, sess, _, _| {
        let tid = sess.owner.0;
        if let Some(removed) = sess.temp_tables.remove(&(db.to_ascii_lowercase(), name.to_ascii_lowercase())) {
            sess.temp_bytes = sess.temp_bytes.saturating_sub(removed.bytes);
            r.2.release_tenant(tid, removed.bytes);
            Ok(true)
        } else {
            Ok(false)
        }
    })
    .unwrap_or(false)
}
pub(crate) fn set_mode(value: &str) -> DbResult<()> {
    if value.len() > MAX_MODE_BYTES { return Err(E::SemanticError("sql_mode exceeds maximum length".into())); }
    let mut norm = Vec::new(); for t in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Some(c) = M.split(',').find(|x| x.eq_ignore_ascii_case(t)) else { return Err(E::Unsupported(format!("unsupported SQL mode {value}"))); };
        if !norm.contains(&c) { norm.push(c); }
    }
    let div_null = norm.iter().any(|m| m.eq_ignore_ascii_case("DIV_BY_ZERO_NULL"));
    with_s(|_, sess, _, slot| {
        sess.sql_mode = norm.join(",");
        slot.div_by_zero_null.store(div_null, AO::Relaxed);
        Ok(())
    })
}
pub(crate) fn named_lock(acq: bool, args: &[Datum]) -> DbResult<Datum> {
    let (s, u) = (E::SemanticError, E::Unsupported); let name = match (args, args.first().and_then(Datum::as_str)) {
        _ if args.len() != 1 + acq as usize => Err(s("invalid named lock arguments".into())),
        _ if args.iter().any(Datum::is_null) => return Ok(Datum::Null),
        ([_, t], _) if t.as_i64() != Some(0) => Err(u("GET_LOCK supports a zero timeout".into())),
        (_, Some(n)) if !n.is_empty() && n.chars().count() <= 64 => Ok(n.to_lowercase()),
        _ => Err(s("lock name must contain 1 to 64 characters".into())),
    }?;
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    ACTIVE.try_with(|(r, id, slot)| {
        let _nl = r.3.lock();
        if !r.0.contains_key(id) { return Err(invalid()); }
        let owner_tid = slot.inner.lock().owner.0;
        let busy = r.0.iter().any(|entry| {
            if *entry.key() == *id { return false; }
            let other = entry.value().inner.lock();
            other.owner.0 == owner_tid && other.touched.elapsed() < IDLE && other.locks.contains_key(&name)
        });
        let mut sess = slot.inner.lock();
        let l = &mut sess.locks;
        match (busy, acq, l.get(&name).copied().unwrap_or(0)) {
            (true, _, _) => Ok(I(0)),
            (_, true, 0) if l.len() >= MAX_LOCKS => Err(E::QueryLimitExceeded("session named lock limit exceeded".into())),
            (_, true, u32::MAX) => Err(E::DataOutOfRange("lock count overflow".into())),
            (_, false, 0) => Ok(Datum::Null),
            (_, false, 1) => Ok((l.remove(&name), I(1)).1),
            (_, a, c) => Ok((l.insert(name, if a { c + 1 } else { c - 1 }), I(1)).1),
        }
    }).map_err(e)?
}
