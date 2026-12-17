use parking_lot::Mutex;
use simpledb_catalog::table_locks::{SESSION_ID, TableLocks};
use simpledb_common::{Datum, Datum::Int64 as I, DbError as E, DbResult, TenantContext, TenantId};
use simpledb_txn::LockMode;
use std::collections::{BTreeMap, HashMap as H};
use std::{sync::Arc, time::Duration, time::Instant};
use uuid::Uuid;
const IDLE: Duration = Duration::from_secs(3600);
const MAX_LOCKS: usize = 64;
const MAX_MODE_BYTES: usize = 256;
const M: &str = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES,ERROR_FOR_DIVISION_BY_ZERO,DIV_BY_ZERO_NULL";
struct Sess {
    mu: Arc<tokio::sync::Mutex<()>>,
    owner: (TenantId, String),
    touched: Instant,
    locks: H<String, u32>,
    sql_mode: String,
    last_insert_id: u64,
    temp_tables: H<(String, String), (simpledb_catalog::TableSchema, Vec<Vec<Datum>>)>,
}
#[derive(Default)]
pub struct Sessions(Mutex<H<Uuid, Sess>>, Arc<TableLocks>);
struct G<'a>(&'a TableLocks, Uuid, bool);
impl Drop for G<'_> { fn drop(&mut self) { let _ = (!self.2).then(|| self.0.release(self.1)); } }
fn invalid() -> E { E::SemanticError("invalid or expired SQL session".into()) }
impl Sessions {
    pub(crate) fn new(locks: Arc<TableLocks>) -> Self { Self(Mutex::default(), locks) }
    pub fn reap_expired(&self) { self.0.lock().retain(|id, s| s.touched.elapsed() < IDLE || (self.1.release(*id), false).1); }
    pub fn open(&self, t: &TenantContext) -> DbResult<Uuid> {
        self.reap_expired(); let mut m = self.0.lock(); if m.values().filter(|s| s.owner.0 == t.tenant_id).count() >= t.quota.max_active_txns as usize {
            return Err(E::QueryLimitExceeded("tenant SQL session limit reached".into()));
        }
        let (id, owner) = (Uuid::new_v4(), (t.tenant_id, t.principal.clone()));
        let s = Sess { mu: Arc::default(), owner, touched: Instant::now(), locks: H::new(), sql_mode: M[..42].into(), last_insert_id: 0, temp_tables: H::new() };
        (m.insert(id, s), Ok(id)).1
    }
    fn touch(&self, t: &TenantContext, id: Uuid) -> DbResult<Arc<tokio::sync::Mutex<()>>> {
        let (mut m, o) = (self.0.lock(), (t.tenant_id, &t.principal)); let ok = |s: &&mut Sess| (s.owner.0, &s.owner.1) == o && s.touched.elapsed() < IDLE;
        let s = m.get_mut(&id).filter(ok).ok_or_else(invalid)?; s.touched = Instant::now(); (self.1.refresh(id, s.touched + IDLE), Ok(s.mu.clone())).1
    }
    pub(crate) async fn run<T>(
        self: &Arc<Self>, t: &TenantContext, id: Uuid, timeout: Duration, f: impl Future<Output = DbResult<T>>,
    ) -> DbResult<T> {
        let s = self.touch(t, id)?; let to = || E::QueryLimitExceeded("query execution timeout exceeded".into());
        let _r = tokio::time::timeout(timeout, s.lock()).await.map_err(|_| to())?;
        let _ = self.touch(t, id)?; let fut = ACTIVE.scope((self.clone(), id), Box::pin(f));
        let (mut g, res) = (G(&self.1, id, false), SESSION_ID.scope(id, fut).await); (g.2 = res.is_ok(), res).1
    }
    pub fn close(&self, t: &TenantContext, id: Uuid) -> DbResult<()> {
        let (mut m, o) = (self.0.lock(), (t.tenant_id, &t.principal)); let ok = m.get(&id).is_none_or(|s| (s.owner.0, &s.owner.1) == o);
        let _ = (ok.then_some(()).ok_or_else(invalid)?, m.remove(&id)); self.1.release(id); Ok(())
    }
    pub fn remove_tenant(&self, tid: TenantId) { let mut m = self.0.lock(); m.retain(|id, s| s.owner.0 != tid || (self.1.release(*id), false).1); }
}
tokio::task_local! { pub(crate) static ACTIVE: (Arc<Sessions>, Uuid); }
fn with_s<T>(f: impl FnOnce(&Sessions, &mut H<Uuid, Sess>, Uuid) -> DbResult<T>) -> DbResult<T> {
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    let r = ACTIVE.try_with(|(r, id)| { let mut s = r.0.lock(); s.contains_key(id).then_some(()).ok_or_else(invalid)?; f(r, &mut s, *id) });
    r.map_err(e)?
}
pub(crate) fn set_table_locks(db: &str, t: BTreeMap<String, LockMode>) -> DbResult<()> {
    with_s(|r, s, id| { if t.is_empty() { r.1.release(id); Ok(()) } else { r.1.install(id, s[&id].owner.0, db, t, s[&id].touched + IDLE) } })
}
pub(crate) fn sql_mode() -> String { with_s(|_, s, id| Ok(s[&id].sql_mode.clone())).unwrap_or_else(|_| M[..42].into()) }
pub(crate) fn div_by_zero_returns_null() -> bool {
    sql_mode().split(',').any(|m| m.trim().eq_ignore_ascii_case("DIV_BY_ZERO_NULL"))
}
pub(crate) fn set_last_insert_id(val: u64) {
    let _ = crate::qos::SCRIPT_LAST_INSERT_ID.try_with(|a| a.store(val, std::sync::atomic::Ordering::Relaxed));
    let _ = with_s(|_, s, id| { s.get_mut(&id).unwrap().last_insert_id = val; Ok(()) });
}
pub(crate) fn get_last_insert_id() -> u64 {
    if let Ok(v) = with_s(|_, s, id| Ok(s[&id].last_insert_id)) && v > 0 { return v; }
    crate::qos::SCRIPT_LAST_INSERT_ID.try_with(|a| a.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(0)
}
#[allow(dead_code)]
pub(crate) fn has_active_session() -> bool { ACTIVE.try_with(|_| ()).is_ok() }
pub(crate) fn create_temp_table(db: &str, schema: simpledb_catalog::TableSchema, if_not_exists: bool) -> DbResult<()> {
    with_s(|_, s, id| {
        let sess = s.get_mut(&id).unwrap();
        let key = (db.to_ascii_lowercase(), schema.name.to_ascii_lowercase());
        if sess.temp_tables.contains_key(&key) {
            return if if_not_exists { Ok(()) } else { Err(E::TableExists(schema.name)) };
        }
        if sess.temp_tables.len() >= 64 {
            return Err(E::QueryLimitExceeded("session temporary table limit exceeded (max 64)".into()));
        }
        sess.temp_tables.insert(key, (schema, Vec::new()));
        Ok(())
    })
}
pub(crate) fn get_temp_table(db: &str, name: &str) -> Option<(simpledb_catalog::TableSchema, Vec<Vec<Datum>>)> {
    with_s(|_, s, id| Ok(s[&id].temp_tables.get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase())).cloned())).ok().flatten()
}
pub(crate) fn with_temp_table_mut<T>(db: &str, name: &str, f: impl FnOnce(&mut simpledb_catalog::TableSchema, &mut Vec<Vec<Datum>>) -> DbResult<T>) -> Option<DbResult<T>> {
    with_s(|_, s, id| {
        let key = (db.to_ascii_lowercase(), name.to_ascii_lowercase());
        Ok(s.get_mut(&id).unwrap().temp_tables.get_mut(&key).map(|(sc, rows)| f(sc, rows)))
    }).ok().flatten()
}
pub(crate) fn drop_temp_table(db: &str, name: &str) -> bool {
    with_s(|_, s, id| Ok(s.get_mut(&id).unwrap().temp_tables.remove(&(db.to_ascii_lowercase(), name.to_ascii_lowercase())).is_some())).unwrap_or(false)
}
pub(crate) fn set_mode(value: &str) -> DbResult<()> {
    if value.len() > MAX_MODE_BYTES { return Err(E::SemanticError("sql_mode exceeds maximum length".into())); }
    let mut norm = Vec::new(); for t in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Some(c) = M.split(',').find(|x| x.eq_ignore_ascii_case(t)) else { return Err(E::Unsupported(format!("unsupported SQL mode {value}"))); };
        if !norm.contains(&c) { norm.push(c); }
    }
    with_s(|_, s, id| { s.get_mut(&id).unwrap().sql_mode = norm.join(","); Ok(()) })
}
pub(crate) fn named_lock(acq: bool, args: &[Datum]) -> DbResult<Datum> {
    let (s, u) = (E::SemanticError, E::Unsupported); let name = match (args, args.first().and_then(Datum::as_str)) {
        _ if args.len() != 1 + acq as usize => Err(s("invalid named lock arguments".into())),
        _ if args.iter().any(Datum::is_null) => return Ok(Datum::Null),
        ([_, t], _) if t.as_i64() != Some(0) => Err(u("GET_LOCK supports a zero timeout".into())),
        (_, Some(n)) if !n.is_empty() && n.chars().count() <= 64 => Ok(n.to_lowercase()),
        _ => Err(s("lock name must contain 1 to 64 characters".into())),
    }?; with_s(|_, m, id| {
        let busy = m.iter().any(|(&k, v)| { k != id && v.owner.0 == m[&id].owner.0 && v.touched.elapsed() < IDLE && v.locks.contains_key(&name) });
        let l = &mut m.get_mut(&id).unwrap().locks; match (busy, acq, l.get(&name).copied().unwrap_or(0)) {
            (true, _, _) => Ok(I(0)), (_, true, 0) if l.len() >= MAX_LOCKS => Err(E::QueryLimitExceeded("session named lock limit exceeded".into())),
            (_, true, u32::MAX) => Err(E::DataOutOfRange("lock count overflow".into())), (_, false, 0) => Ok(Datum::Null),
            (_, false, 1) => Ok((l.remove(&name), I(1)).1), (_, a, c) => Ok((l.insert(name, if a { c + 1 } else { c - 1 }), I(1)).1),
        }
    })
}
