use dashmap::DashMap;
use parking_lot::Mutex;
use simpledb_catalog::table_locks::{SESSION_ID, TableLocks};
use simpledb_common::{
    Collation, Datum, Datum::Int64 as I, DbError as E, DbResult, Row, SqlWarning, TenantContext,
    TenantId, TimeZoneSpec, parse_time_zone,
};
use simpledb_txn::{LockMode, SESSION_LOCK_WAIT_TIMEOUT_MS, Transaction};
use std::collections::{BTreeMap, HashMap as H};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering as AO};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use uuid::Uuid;

const IDLE: Duration = Duration::from_secs(3600);
const MAX_LOCKS: usize = 64;
const MAX_MODE_BYTES: usize = 256;
const MAX_USER_VARS: usize = 256;
pub(crate) const MAX_USER_VARS_BYTES: u64 = 8 << 20;
const MAX_WARNINGS: usize = 1024;
const DEFAULT_GROUP_CONCAT_MAX_LEN: usize = 1024;
const MAX_GROUP_CONCAT_MAX_LEN: usize = 16 << 20;
/// Configurable upper bound (seconds) for unbounded/negative `GET_LOCK(name, -1)` waits.
pub const DEFAULT_MAX_GET_LOCK_WAIT_SECS: u64 = 86_400;
/// Default MySQL `sql_mode` restored by new sessions and `SET sql_mode = DEFAULT`.
pub const DEFAULT_SQL_MODE: &str = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION";
/// Unified default collation for `utf8mb4` across session, DDL, and metadata catalogs.
pub const DEFAULT_UTF8MB4_COLLATION: Collation = Collation::MysqlGeneralCi;
pub(crate) const MAX_TEMP_TABLE_BYTES: u64 = 64 << 20;

/// Resolve the default collation for a MySQL character set consistently with SimpleDB's
/// `DEFAULT_UTF8MB4_COLLATION` (`utf8mb4_general_ci`).
pub fn default_collation_for_charset(charset: &str) -> DbResult<Collation> {
    let stripped = charset.trim().trim_matches(['`', '\'']);
    if stripped.eq_ignore_ascii_case("utf8mb4") {
        return Ok(DEFAULT_UTF8MB4_COLLATION);
    }
    Collation::default_for_charset(stripped)
}

const M: &str = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES,ERROR_FOR_DIVISION_BY_ZERO,DIV_BY_ZERO_NULL,ONLY_FULL_GROUP_BY,NO_ZERO_IN_DATE,NO_ZERO_DATE,TRADITIONAL,NO_AUTO_VALUE_ON_ZERO,ANSI_QUOTES,NO_UNSIGNED_SUBTRACTION,PIPES_AS_CONCAT,REAL_AS_FLOAT,ANSI,HIGH_NOT_PRECEDENCE,IGNORE_SPACE,NO_BACKSLASH_ESCAPES,NO_DIR_IN_CREATE,PAD_CHAR_TO_FULL_LENGTH,TIME_TRUNCATE_FRACTIONAL,ALLOW_INVALID_DATES";

const MODE_STRICT_TRANS_TABLES: u32 = 1 << 0;
const MODE_NO_ENGINE_SUBSTITUTION: u32 = 1 << 1;
const MODE_STRICT_ALL_TABLES: u32 = 1 << 2;
const MODE_ERROR_FOR_DIVISION_BY_ZERO: u32 = 1 << 3;
const MODE_DIV_BY_ZERO_NULL: u32 = 1 << 4;
const MODE_ONLY_FULL_GROUP_BY: u32 = 1 << 5;
const MODE_NO_ZERO_IN_DATE: u32 = 1 << 6;
const MODE_NO_ZERO_DATE: u32 = 1 << 7;
const MODE_TRADITIONAL: u32 = 1 << 8;
const MODE_NO_AUTO_VALUE_ON_ZERO: u32 = 1 << 9;
const MODE_ANSI_QUOTES: u32 = 1 << 10;
const MODE_NO_UNSIGNED_SUBTRACTION: u32 = 1 << 11;
const MODE_PIPES_AS_CONCAT: u32 = 1 << 12;
const MODE_REAL_AS_FLOAT: u32 = 1 << 13;
const MODE_ANSI: u32 = 1 << 14;
const MODE_HIGH_NOT_PRECEDENCE: u32 = 1 << 15;
const MODE_IGNORE_SPACE: u32 = 1 << 16;
const MODE_NO_BACKSLASH_ESCAPES: u32 = 1 << 17;
const MODE_NO_DIR_IN_CREATE: u32 = 1 << 18;
const MODE_PAD_CHAR_TO_FULL_LENGTH: u32 = 1 << 19;
const MODE_TIME_TRUNCATE_FRACTIONAL: u32 = 1 << 20;
const MODE_ALLOW_INVALID_DATES: u32 = 1 << 21;

const DEFAULT_MODE_FLAGS: u32 = MODE_STRICT_TRANS_TABLES | MODE_NO_ENGINE_SUBSTITUTION;
/// Default MySQL `lock_wait_timeout` (seconds, 1 year) reported before an explicit session override.
pub const DEFAULT_LOCK_WAIT_TIMEOUT_SECS: u64 = 31_536_000;

const STORED_ONLY_MODES: &[(u32, &str)] = &[
    (MODE_ANSI_QUOTES, "ANSI_QUOTES"),
    (MODE_REAL_AS_FLOAT, "REAL_AS_FLOAT"),
    (MODE_HIGH_NOT_PRECEDENCE, "HIGH_NOT_PRECEDENCE"),
    (MODE_IGNORE_SPACE, "IGNORE_SPACE"),
    (MODE_NO_DIR_IN_CREATE, "NO_DIR_IN_CREATE"),
    (MODE_ALLOW_INVALID_DATES, "ALLOW_INVALID_DATES"),
];

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

fn mode_bit(flag: &str) -> u32 {
    match flag.trim().to_ascii_uppercase().as_str() {
        "STRICT_TRANS_TABLES" => MODE_STRICT_TRANS_TABLES,
        "NO_ENGINE_SUBSTITUTION" => MODE_NO_ENGINE_SUBSTITUTION,
        "STRICT_ALL_TABLES" => MODE_STRICT_ALL_TABLES,
        "ERROR_FOR_DIVISION_BY_ZERO" => MODE_ERROR_FOR_DIVISION_BY_ZERO,
        "DIV_BY_ZERO_NULL" => MODE_DIV_BY_ZERO_NULL,
        "ONLY_FULL_GROUP_BY" => MODE_ONLY_FULL_GROUP_BY,
        "NO_ZERO_IN_DATE" => MODE_NO_ZERO_IN_DATE,
        "NO_ZERO_DATE" => MODE_NO_ZERO_DATE,
        "TRADITIONAL" => MODE_TRADITIONAL,
        "NO_AUTO_VALUE_ON_ZERO" => MODE_NO_AUTO_VALUE_ON_ZERO,
        "ANSI_QUOTES" => MODE_ANSI_QUOTES,
        "NO_UNSIGNED_SUBTRACTION" => MODE_NO_UNSIGNED_SUBTRACTION,
        "PIPES_AS_CONCAT" => MODE_PIPES_AS_CONCAT,
        "REAL_AS_FLOAT" => MODE_REAL_AS_FLOAT,
        "ANSI" => MODE_ANSI,
        "HIGH_NOT_PRECEDENCE" => MODE_HIGH_NOT_PRECEDENCE,
        "IGNORE_SPACE" => MODE_IGNORE_SPACE,
        "NO_BACKSLASH_ESCAPES" => MODE_NO_BACKSLASH_ESCAPES,
        "NO_DIR_IN_CREATE" => MODE_NO_DIR_IN_CREATE,
        "PAD_CHAR_TO_FULL_LENGTH" => MODE_PAD_CHAR_TO_FULL_LENGTH,
        "TIME_TRUNCATE_FRACTIONAL" => MODE_TIME_TRUNCATE_FRACTIONAL,
        "ALLOW_INVALID_DATES" => MODE_ALLOW_INVALID_DATES,
        _ => 0,
    }
}

fn flags_from_modes(modes: &[&str]) -> u32 {
    let mut bits = 0u32;
    for &m in modes {
        bits |= mode_bit(m);
    }
    if bits & MODE_TRADITIONAL != 0 {
        bits |= MODE_STRICT_TRANS_TABLES
            | MODE_STRICT_ALL_TABLES
            | MODE_NO_ZERO_IN_DATE
            | MODE_NO_ZERO_DATE
            | MODE_ERROR_FOR_DIVISION_BY_ZERO
            | MODE_NO_ENGINE_SUBSTITUTION;
    }
    if bits & MODE_ANSI != 0 {
        bits |= MODE_REAL_AS_FLOAT
            | MODE_PIPES_AS_CONCAT
            | MODE_ANSI_QUOTES
            | MODE_IGNORE_SPACE
            | MODE_ONLY_FULL_GROUP_BY;
    }
    bits
}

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

struct TempState {
    tables: H<(String, String), TempEntry>,
    bytes: u64,
}

struct Sess {
    mu: Arc<tokio::sync::Mutex<()>>,
    owner: (TenantId, String),
    touched: Instant,
    locks: H<String, u32>,
    sql_mode: String,
    last_insert_id: u64,
    foreign_key_checks: bool,
    time_zone: TimeZoneSpec,
    innodb_lock_wait_timeout_secs: Option<u64>,
    group_concat_max_len: usize,
    user_vars: H<String, Datum>,
    user_vars_bytes: u64,
    warnings: Vec<SqlWarning>,
    last_affected_rows: i64,
    last_rows_changed: Option<u64>,
    tx_committed_implicitly: bool,
    conn_id: u64,
    client_user: String,
    client_host: Option<String>,
    collation_connection: Collation,
    character_set_client: String,
    character_set_connection: String,
    character_set_results: String,
    autocommit: bool,
    transaction_read_only: bool,
    max_execution_time_ms: Option<u64>,
    information_schema_stats_expiry: u64,
    lc_time_names: String,
    wait_timeout: u64,
    interactive_timeout: u64,
    net_read_timeout: u64,
    net_write_timeout: u64,
    sql_auto_is_null: bool,
    lock_wait_timeout_secs: Option<u64>,
    div_precision_increment: u8,
}

pub(crate) struct SessSlot {
    owner_tid: TenantId,
    tenant_mem_limit: AtomicU64,
    query_mem_limit: AtomicU64,
    div_by_zero_null: AtomicBool,
    foreign_key_checks: AtomicBool,
    sql_mode_flags: AtomicU32,
    div_precision_increment: AtomicU8,
    inner: Mutex<Sess>,
    temp: Mutex<TempState>,
}

#[derive(Default)]
pub struct Sessions(
    DashMap<Uuid, Arc<SessSlot>>,
    Arc<TableLocks>,
    Arc<crate::qos::TenantMemRegistry>,
    Mutex<()>,
    Arc<Notify>,
    AtomicU64,
);

struct G<'a>(&'a TableLocks, Uuid, bool);
impl Drop for G<'_> {
    fn drop(&mut self) {
        let _ = (!self.2).then(|| self.0.release(self.1));
    }
}

fn invalid() -> E {
    E::SessionExpired("session not found or expired".into())
}

struct SessionScopeFut<F> {
    active: (Arc<Sessions>, Uuid, Arc<SessSlot>),
    id: Uuid,
    fut: std::pin::Pin<Box<F>>,
}

impl<F: Future> Future for SessionScopeFut<F> {
    type Output = F::Output;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let active = self.active.clone();
        let id = self.id;
        let lock_wait_ms = active
            .2
            .inner
            .lock()
            .innodb_lock_wait_timeout_secs
            .map(|secs| secs.saturating_mul(1000));
        let fut = self.fut.as_mut();
        ACTIVE.sync_scope(active, || {
            SESSION_ID.sync_scope(id, || match lock_wait_ms {
                Some(ms) => SESSION_LOCK_WAIT_TIMEOUT_MS.sync_scope(ms, || fut.poll(cx)),
                None => fut.poll(cx),
            })
        })
    }
}

impl Sessions {
    pub(crate) fn new(locks: Arc<TableLocks>, tmem: Arc<crate::qos::TenantMemRegistry>) -> Self {
        Self(
            DashMap::new(),
            locks,
            tmem,
            Mutex::new(()),
            Arc::new(Notify::new()),
            AtomicU64::new(DEFAULT_MAX_GET_LOCK_WAIT_SECS),
        )
    }
    pub fn max_get_lock_wait_secs(&self) -> u64 {
        let v = self.5.load(AO::Relaxed);
        if v == 0 {
            DEFAULT_MAX_GET_LOCK_WAIT_SECS
        } else {
            v
        }
    }
    pub fn set_max_get_lock_wait_secs(&self, secs: u64) {
        self.5.store(secs.max(1), AO::Relaxed);
    }
    pub fn active_count(&self) -> usize {
        self.0.len()
    }
    pub fn reap_expired(&self) {
        let mut released_locks = false;
        self.0.retain(|id, slot| {
            let expired_var_bytes = {
                let mut s = slot.inner.lock();
                if s.touched.elapsed() < IDLE {
                    None
                } else {
                    if !s.locks.is_empty() {
                        s.locks.clear();
                        released_locks = true;
                    }
                    s.user_vars.clear();
                    Some(std::mem::take(&mut s.user_vars_bytes))
                }
            };
            let Some(var_bytes) = expired_var_bytes else {
                return true;
            };
            let bytes = {
                let mut tmp = slot.temp.lock();
                tmp.tables.clear();
                std::mem::take(&mut tmp.bytes)
            };
            self.1.release(*id);
            self.2.release_tenant(slot.owner_tid, bytes.saturating_add(var_bytes));
            false
        });
        if released_locks {
            self.4.notify_waiters();
        }
    }
    pub fn open(&self, t: &TenantContext) -> DbResult<Uuid> {
        self.reap_expired();
        let active_for_tenant = self
            .0
            .iter()
            .filter(|e| e.value().owner_tid == t.tenant_id)
            .count();
        if active_for_tenant >= t.quota.max_active_txns as usize {
            return Err(E::QueryLimitExceeded("tenant SQL session limit reached".into()));
        }
        let (id, owner) = (Uuid::new_v4(), (t.tenant_id, t.principal.clone()));
        let conn_id = NEXT_CONN_ID.fetch_add(1, AO::Relaxed);
        let s = Sess {
            mu: Arc::default(),
            owner,
            touched: Instant::now(),
            locks: H::new(),
            sql_mode: DEFAULT_SQL_MODE.into(),
            last_insert_id: 0,
            foreign_key_checks: true,
            time_zone: TimeZoneSpec::Utc,
            innodb_lock_wait_timeout_secs: None,
            group_concat_max_len: DEFAULT_GROUP_CONCAT_MAX_LEN,
            user_vars: H::new(),
            user_vars_bytes: 0,
            warnings: Vec::new(),
            last_affected_rows: -1,
            last_rows_changed: None,
            tx_committed_implicitly: false,
            conn_id,
            client_user: t.principal.clone(),
            client_host: None,
            collation_connection: DEFAULT_UTF8MB4_COLLATION,
            character_set_client: "utf8mb4".into(),
            character_set_connection: "utf8mb4".into(),
            character_set_results: "utf8mb4".into(),
            autocommit: true,
            transaction_read_only: false,
            max_execution_time_ms: None,
            information_schema_stats_expiry: 86_400,
            lc_time_names: "en_US".into(),
            wait_timeout: 28_800,
            interactive_timeout: 28_800,
            net_read_timeout: 30,
            net_write_timeout: 60,
            sql_auto_is_null: false,
            lock_wait_timeout_secs: None,
            div_precision_increment: 4,
        };
        let slot = Arc::new(SessSlot {
            owner_tid: t.tenant_id,
            tenant_mem_limit: AtomicU64::new(t.quota.max_tenant_memory_bytes),
            query_mem_limit: AtomicU64::new(t.quota.max_query_memory_bytes),
            div_by_zero_null: AtomicBool::new(false),
            foreign_key_checks: AtomicBool::new(true),
            sql_mode_flags: AtomicU32::new(DEFAULT_MODE_FLAGS),
            div_precision_increment: AtomicU8::new(4),
            inner: Mutex::new(s),
            temp: Mutex::new(TempState {
                tables: H::new(),
                bytes: 0,
            }),
        });
        self.0.insert(id, slot);
        Ok(id)
    }
    fn touch(
        &self,
        t: &TenantContext,
        id: Uuid,
    ) -> DbResult<(Arc<tokio::sync::Mutex<()>>, Arc<SessSlot>)> {
        let slot = self.0.get(&id).map(|e| e.value().clone()).ok_or_else(invalid)?;
        let o = (t.tenant_id, &t.principal);
        let mut s = slot.inner.lock();
        if (s.owner.0, &s.owner.1) != o || s.touched.elapsed() >= IDLE {
            return Err(invalid());
        }
        slot.tenant_mem_limit.store(t.quota.max_tenant_memory_bytes, AO::Relaxed);
        slot.query_mem_limit.store(t.quota.max_query_memory_bytes, AO::Relaxed);
        s.touched = Instant::now();
        let mu = s.mu.clone();
        let exp = s.touched + IDLE;
        drop(s);
        self.1.refresh(id, exp);
        Ok((mu, slot))
    }
    fn with_slot<T>(
        &self,
        t: &TenantContext,
        id: Uuid,
        f: impl FnOnce(&mut Sess, &SessSlot) -> DbResult<T>,
    ) -> DbResult<T> {
        let (_, slot) = self.touch(t, id)?;
        let mut sess = slot.inner.lock();
        f(&mut sess, &slot)
    }
    pub(crate) async fn run<T>(
        self: &Arc<Self>,
        t: &TenantContext,
        id: Uuid,
        timeout: Duration,
        f: impl Future<Output = DbResult<T>>,
    ) -> DbResult<T> {
        let (s, _) = self.touch(t, id)?;
        let to = || E::QueryLimitExceeded("query execution timeout exceeded".into());
        let _r = tokio::time::timeout(timeout, s.lock()).await.map_err(|_| to())?;
        let (_, slot) = self.touch(t, id)?;
        let fut = SessionScopeFut {
            active: (self.clone(), id, slot),
            id,
            fut: Box::pin(f),
        };
        let mut g = G(&self.1, id, false);
        let res = fut.await;
        // Normal completion (whether Ok or Err) keeps LOCK TABLES locks; only task cancellation/panic releases them.
        g.2 = true;
        res
    }
    /// Scope `ACTIVE` read-only for metadata inspection (`describe_prepared_sql`) without
    /// acquiring the per-session execution mutex or failing on missing/expired sessions.
    pub(crate) async fn scope_readonly<T>(
        self: &Arc<Self>,
        t: &TenantContext,
        id: Uuid,
        f: impl Future<Output = T>,
    ) -> T {
        let slot = self.0.get(&id).map(|e| e.value().clone()).filter(|slot| {
            let s = slot.inner.lock();
            s.owner.0 == t.tenant_id && s.owner.1 == t.principal && s.touched.elapsed() < IDLE
        });
        match slot {
            Some(slot) => ACTIVE.scope((self.clone(), id, slot), f).await,
            None => f.await,
        }
    }
    pub fn close(&self, t: &TenantContext, id: Uuid) -> DbResult<()> {
        let o = (t.tenant_id, &t.principal);
        if let Some(slot) = self.0.get(&id).map(|e| e.value().clone()) {
            let s = slot.inner.lock();
            if (s.owner.0, &s.owner.1) != o {
                return Err(invalid());
            }
        }
        let mut released_locks = false;
        if let Some((_, removed)) = self.0.remove(&id) {
            let var_bytes = {
                let mut s = removed.inner.lock();
                if !s.locks.is_empty() {
                    s.locks.clear();
                    released_locks = true;
                }
                s.user_vars.clear();
                std::mem::take(&mut s.user_vars_bytes)
            };
            let bytes = {
                let mut tmp = removed.temp.lock();
                tmp.tables.clear();
                std::mem::take(&mut tmp.bytes)
            };
            self.2.release_tenant(removed.owner_tid, bytes.saturating_add(var_bytes));
        }
        if released_locks {
            self.4.notify_waiters();
        }
        self.1.release(id);
        Ok(())
    }
    pub fn remove_tenant(&self, tid: TenantId) {
        let mut released_locks = false;
        self.0.retain(|id, slot| {
            if slot.owner_tid != tid {
                true
            } else {
                let var_bytes = {
                    let mut s = slot.inner.lock();
                    if !s.locks.is_empty() {
                        s.locks.clear();
                        released_locks = true;
                    }
                    s.user_vars.clear();
                    std::mem::take(&mut s.user_vars_bytes)
                };
                let bytes = {
                    let mut tmp = slot.temp.lock();
                    tmp.tables.clear();
                    std::mem::take(&mut tmp.bytes)
                };
                self.1.release(*id);
                self.2.release_tenant(tid, bytes.saturating_add(var_bytes));
                false
            }
        });
        if released_locks {
            self.4.notify_waiters();
        }
    }

    // Direct session configuration/inspection helpers for HTTP/server/proxy integration.
    pub fn set_foreign_key_checks(
        &self,
        t: &TenantContext,
        id: Uuid,
        enabled: bool,
    ) -> DbResult<()> {
        self.with_slot(t, id, |sess, slot| {
            sess.foreign_key_checks = enabled;
            slot.foreign_key_checks.store(enabled, AO::Relaxed);
            Ok(())
        })
    }
    pub fn foreign_key_checks(&self, t: &TenantContext, id: Uuid) -> DbResult<bool> {
        self.with_slot(t, id, |sess, _| Ok(sess.foreign_key_checks))
    }
    pub fn set_time_zone(
        &self,
        t: &TenantContext,
        id: Uuid,
        raw: &str,
    ) -> DbResult<TimeZoneSpec> {
        let tz = parse_time_zone(raw)?;
        self.with_slot(t, id, |sess, _| {
            sess.time_zone = tz.clone();
            Ok(tz)
        })
    }
    pub fn time_zone(&self, t: &TenantContext, id: Uuid) -> DbResult<TimeZoneSpec> {
        self.with_slot(t, id, |sess, _| Ok(sess.time_zone.clone()))
    }
    pub fn set_innodb_lock_wait_timeout(
        &self,
        t: &TenantContext,
        id: Uuid,
        secs: u64,
    ) -> DbResult<()> {
        if !(1..=107_374_182).contains(&secs) {
            return Err(E::DataOutOfRange(format!(
                "innodb_lock_wait_timeout {secs} out of valid range (1..=107374182)"
            )));
        }
        self.with_slot(t, id, |sess, _| {
            sess.innodb_lock_wait_timeout_secs = Some(secs);
            Ok(())
        })
    }
    pub fn set_group_concat_max_len(
        &self,
        t: &TenantContext,
        id: Uuid,
        len: usize,
    ) -> DbResult<()> {
        if !(4..=MAX_GROUP_CONCAT_MAX_LEN).contains(&len) {
            return Err(E::DataOutOfRange(format!(
                "group_concat_max_len {len} out of valid range (4..={MAX_GROUP_CONCAT_MAX_LEN})"
            )));
        }
        self.with_slot(t, id, |sess, _| {
            sess.group_concat_max_len = len;
            Ok(())
        })
    }
    pub fn set_conn_id(&self, t: &TenantContext, id: Uuid, conn_id: u64) -> DbResult<()> {
        let _guard = self.3.lock();
        let (_, slot) = self.touch(t, id)?;
        for entry in self.0.iter() {
            if *entry.key() == id || entry.value().owner_tid != t.tenant_id {
                continue;
            }
            let other = entry.value().inner.lock();
            if other.touched.elapsed() < IDLE && other.conn_id == conn_id {
                return Err(E::Forbidden(format!(
                    "connection id {conn_id} is already in use in this tenant"
                )));
            }
        }
        let mut sess = slot.inner.lock();
        sess.conn_id = conn_id;
        Ok(())
    }
    pub fn has_no_backslash_escapes(&self, tid: TenantId, sid: Uuid) -> bool {
        let Some(slot) = self.0.get(&sid).map(|e| e.value().clone()) else {
            return false;
        };
        if slot.owner_tid != tid {
            return false;
        }
        if slot.inner.lock().touched.elapsed() >= IDLE {
            return false;
        }
        (slot.sql_mode_flags.load(AO::Relaxed) & MODE_NO_BACKSLASH_ESCAPES) != 0
    }
    pub fn conn_id(&self, t: &TenantContext, id: Uuid) -> DbResult<u64> {
        self.with_slot(t, id, |sess, _| Ok(sess.conn_id))
    }
    pub fn set_client_user(&self, t: &TenantContext, id: Uuid, user: String) -> DbResult<()> {
        self.with_slot(t, id, |sess, _| {
            sess.client_user = user;
            Ok(())
        })
    }
    pub fn set_client_host(
        &self,
        t: &TenantContext,
        id: Uuid,
        host: Option<String>,
    ) -> DbResult<()> {
        self.with_slot(t, id, |sess, _| {
            sess.client_host = host;
            Ok(())
        })
    }
    pub fn client_host(&self, t: &TenantContext, id: Uuid) -> DbResult<Option<String>> {
        self.with_slot(t, id, |sess, _| Ok(sess.client_host.clone()))
    }
    pub fn set_mode(&self, t: &TenantContext, id: Uuid, value: &str) -> DbResult<()> {
        let (canonical, bits, div_null) = parse_sql_mode(value)?;
        self.with_slot(t, id, |sess, slot| {
            sess.sql_mode = canonical;
            slot.div_by_zero_null.store(div_null, AO::Relaxed);
            slot.sql_mode_flags.store(bits, AO::Relaxed);
            Ok(())
        })
    }
    pub fn set_collation_connection(
        &self,
        t: &TenantContext,
        id: Uuid,
        charset: &str,
        coll: Collation,
    ) -> DbResult<()> {
        self.set_charset_vars(t, id, None, Some(charset), None, Some(coll))
    }
    /// Atomically update any subset of the 3 MySQL session character set variables and
    /// `collation_connection` (validating charset names and charset/collation compatibility).
    pub fn set_charset_vars(
        &self,
        t: &TenantContext,
        id: Uuid,
        client: Option<&str>,
        connection: Option<&str>,
        results: Option<&str>,
        collation_connection: Option<Collation>,
    ) -> DbResult<()> {
        let norm_client = match client {
            Some(cs) => Some(default_collation_for_charset(cs)?.charset().to_owned()),
            None => None,
        };
        let norm_conn = match connection {
            Some(cs) => {
                let def_coll = default_collation_for_charset(cs)?;
                Some((def_coll.charset().to_owned(), def_coll))
            }
            None => None,
        };
        let norm_results = match results {
            Some(cs) if cs.trim().is_empty() => Some(String::new()),
            Some(cs) => Some(default_collation_for_charset(cs)?.charset().to_owned()),
            None => None,
        };
        if let (Some((conn_cs, _)), Some(coll)) = (&norm_conn, collation_connection) {
            let norm_cs = |s: &str| match s.to_ascii_lowercase().as_str() {
                "utf8" | "utf8mb3" => "utf8mb4".to_owned(),
                other => other.to_owned(),
            };
            if norm_cs(conn_cs) != norm_cs(coll.charset()) {
                return Err(E::UnknownCollation(format!(
                    "COLLATION '{}' is not valid for CHARACTER SET '{conn_cs}'",
                    coll.sql_name()
                )));
            }
        }
        self.with_slot(t, id, |sess, _| {
            if let Some(c) = norm_client {
                sess.character_set_client = c;
            }
            match (norm_conn, collation_connection) {
                (Some((cs, _)), Some(coll)) => {
                    sess.character_set_connection = cs;
                    sess.collation_connection = coll;
                }
                (Some((cs, def_coll)), None) => {
                    sess.character_set_connection = cs;
                    sess.collation_connection = def_coll;
                }
                (None, Some(coll)) => {
                    sess.character_set_connection = coll.charset().to_owned();
                    sess.collation_connection = coll;
                }
                (None, None) => {}
            }
            if let Some(r) = norm_results {
                sess.character_set_results = r;
            }
            Ok(())
        })
    }
    /// Non-mutating lookup of a session temporary table schema for AST schema binding (`PREPARE`).
    pub(crate) fn lookup_temp_table_schema(
        &self,
        t: &TenantContext,
        id: Uuid,
        db: &str,
        name: &str,
    ) -> Option<simpledb_catalog::TableSchema> {
        let slot = self.0.get(&id).map(|e| e.value().clone())?;
        {
            let s = slot.inner.lock();
            if s.owner.0 != t.tenant_id || s.owner.1 != t.principal || s.touched.elapsed() >= IDLE {
                return None;
            }
        }
        let tmp = slot.temp.lock();
        tmp.tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .map(|e| e.schema.clone())
    }
    pub fn set_user_var(
        &self,
        t: &TenantContext,
        id: Uuid,
        name: &str,
        val: Datum,
    ) -> DbResult<()> {
        let key = normalize_user_var_name(name)?;
        self.with_slot(t, id, |sess, slot| {
            set_user_var_locked(&self.2, slot, sess, key, val)
        })
    }
    pub fn get_user_var(
        &self,
        t: &TenantContext,
        id: Uuid,
        name: &str,
    ) -> DbResult<Option<Datum>> {
        let key = name.trim().trim_start_matches('@').to_ascii_lowercase();
        self.with_slot(t, id, |sess, _| Ok(sess.user_vars.get(&key).cloned()))
    }
    pub fn get_warnings(&self, t: &TenantContext, id: Uuid) -> DbResult<Vec<SqlWarning>> {
        self.with_slot(t, id, |sess, _| Ok(sess.warnings.clone()))
    }
    pub fn clear_warnings(&self, t: &TenantContext, id: Uuid) -> DbResult<()> {
        self.with_slot(t, id, |sess, _| {
            sess.warnings.clear();
            Ok(())
        })
    }
    pub fn take_rows_changed(&self, t: &TenantContext, id: Uuid) -> DbResult<Option<u64>> {
        self.with_slot(t, id, |sess, _| Ok(sess.last_rows_changed.take()))
    }
    pub fn has_session(&self, id: Uuid) -> bool {
        self.0.contains_key(&id)
    }
    pub fn kill_by_conn_id(
        &self,
        tid: TenantId,
        caller_principal: &str,
        can_kill_others: bool,
        conn_id: u64,
    ) -> DbResult<Option<Uuid>> {
        let mut target: Option<(Uuid, String)> = None;
        for entry in self.0.iter() {
            if entry.value().owner_tid != tid {
                continue;
            }
            let s = entry.value().inner.lock();
            if s.conn_id == conn_id {
                target = Some((*entry.key(), s.owner.1.clone()));
                break;
            }
        }
        let Some((sid, owner_principal)) = target else {
            return Ok(None);
        };
        if !can_kill_others && owner_principal != caller_principal {
            return Err(E::Forbidden(format!(
                "principal '{caller_principal}' cannot kill connection {conn_id}"
            )));
        }
        let mut released_locks = false;
        if let Some((_, removed)) = self.0.remove(&sid) {
            let var_bytes = {
                let mut s = removed.inner.lock();
                if !s.locks.is_empty() {
                    s.locks.clear();
                    released_locks = true;
                }
                s.user_vars.clear();
                std::mem::take(&mut s.user_vars_bytes)
            };
            let bytes = {
                let mut tmp = removed.temp.lock();
                tmp.tables.clear();
                std::mem::take(&mut tmp.bytes)
            };
            self.2.release_tenant(removed.owner_tid, bytes.saturating_add(var_bytes));
        }
        if released_locks {
            self.4.notify_waiters();
        }
        self.1.release(sid);
        Ok(Some(sid))
    }
    pub fn take_tx_committed_implicitly(&self, t: &TenantContext, id: Uuid) -> DbResult<bool> {
        self.with_slot(t, id, |sess, _| {
            Ok(std::mem::replace(&mut sess.tx_committed_implicitly, false))
        })
    }
}

fn normalize_user_var_name(raw: &str) -> DbResult<String> {
    let key = raw
        .trim()
        .trim_start_matches('@')
        .trim_matches('`')
        .to_ascii_lowercase();
    if key.is_empty() || key.len() > 64 {
        return Err(E::SemanticError(format!(
            "invalid user variable name '{raw}'"
        )));
    }
    Ok(key)
}

#[derive(Default)]
pub(crate) struct StatelessStmtMeta {
    pub warnings: Vec<SqlWarning>,
    pub rows_changed: Option<u64>,
    pub tx_committed_implicitly: bool,
}

tokio::task_local! {
    pub(crate) static ACTIVE: (Arc<Sessions>, Uuid, Arc<SessSlot>);
    static DIV_BY_ZERO_OVERRIDE: bool;
    static SQL_MODE_FLAGS_OVERRIDE: u32;
    static DML_WRITE_CONTEXT: bool;
    pub(crate) static STATELESS_META: Arc<Mutex<StatelessStmtMeta>>;
}

#[derive(Clone, Default)]
pub(crate) struct SessionTaskScope {
    active: Option<(Arc<Sessions>, Uuid, Arc<SessSlot>)>,
    div_by_zero_override: Option<bool>,
    sql_mode_flags_override: Option<u32>,
    dml_write_context: Option<bool>,
    stateless_meta: Option<Arc<Mutex<StatelessStmtMeta>>>,
}

impl SessionTaskScope {
    pub(crate) fn capture() -> Self {
        Self {
            active: ACTIVE.try_with(Clone::clone).ok(),
            div_by_zero_override: DIV_BY_ZERO_OVERRIDE.try_with(|&b| b).ok(),
            sql_mode_flags_override: SQL_MODE_FLAGS_OVERRIDE.try_with(|&f| f).ok(),
            dml_write_context: DML_WRITE_CONTEXT.try_with(|&b| b).ok(),
            stateless_meta: STATELESS_META.try_with(Clone::clone).ok(),
        }
    }

    pub(crate) async fn run<F: std::future::Future>(self, f: F) -> F::Output {
        let f = async move {
            match self.stateless_meta {
                Some(m) => STATELESS_META.scope(m, f).await,
                None => f.await,
            }
        };
        let f = async move {
            match self.dml_write_context {
                Some(v) => DML_WRITE_CONTEXT.scope(v, f).await,
                None => f.await,
            }
        };
        let f = async move {
            match self.sql_mode_flags_override {
                Some(v) => SQL_MODE_FLAGS_OVERRIDE.scope(v, f).await,
                None => f.await,
            }
        };
        let f = async move {
            match self.div_by_zero_override {
                Some(v) => DIV_BY_ZERO_OVERRIDE.scope(v, f).await,
                None => f.await,
            }
        };
        match self.active {
            Some(a) => ACTIVE.scope(a, f).await,
            None => f.await,
        }
    }
}

thread_local! {
    static CAPTURED_WARNINGS: std::cell::RefCell<Option<Vec<SqlWarning>>> = const { std::cell::RefCell::new(None) };
}

/// Intercept synchronous `push_warning` calls into `out` so speculative vectorized fallback
/// flushes never emit duplicate warnings if a later batch triggers full scalar replay.
pub(crate) fn with_captured_warnings<R>(out: &mut Vec<SqlWarning>, f: impl FnOnce() -> R) -> R {
    struct Guard(Option<Vec<SqlWarning>>);
    impl Drop for Guard {
        fn drop(&mut self) {
            let prev = self.0.take();
            CAPTURED_WARNINGS.with(|c| *c.borrow_mut() = prev);
        }
    }
    let prev = CAPTURED_WARNINGS.with(|c| c.borrow_mut().replace(Vec::new()));
    let _guard = Guard(prev);
    let res = f();
    CAPTURED_WARNINGS.with(|c| {
        if let Some(mut v) = c.borrow_mut().take() {
            let room = MAX_WARNINGS.saturating_sub(out.len());
            if room > 0 {
                v.truncate(room);
                out.append(&mut v);
            }
        }
    });
    res
}

pub(crate) async fn scope_stateless_meta<F: std::future::Future>(
    meta: Arc<Mutex<StatelessStmtMeta>>,
    f: F,
) -> F::Output {
    STATELESS_META.scope(meta, f).await
}

pub(crate) async fn scope_dml_write<F: std::future::Future>(val: bool, f: F) -> F::Output {
    DML_WRITE_CONTEXT.scope(val, f).await
}

#[inline]
pub fn in_dml_write_context() -> bool {
    DML_WRITE_CONTEXT.try_with(|&b| b).unwrap_or(false)
}

pub async fn scope_div_by_zero<F: std::future::Future>(val: bool, f: F) -> F::Output {
    DIV_BY_ZERO_OVERRIDE.scope(val, f).await
}

pub async fn scope_sql_mode_flags<F: std::future::Future>(flags: u32, f: F) -> F::Output {
    SQL_MODE_FLAGS_OVERRIDE.scope(flags, f).await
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
    with_s(|r, sess, id, _| {
        if t.is_empty() {
            r.1.release(id);
            Ok(())
        } else {
            r.1.install(id, sess.owner.0, db, t, sess.touched + IDLE)
        }
    })
}

pub fn sql_mode() -> String {
    with_s(|_, sess, _, _| Ok(sess.sql_mode.clone())).unwrap_or_else(|_| DEFAULT_SQL_MODE.into())
}

#[inline]
pub fn sql_mode_flags() -> u32 {
    SQL_MODE_FLAGS_OVERRIDE.try_with(|&f| f).unwrap_or_else(|_| {
        ACTIVE
            .try_with(|(_, _, slot)| slot.sql_mode_flags.load(AO::Relaxed))
            .unwrap_or(DEFAULT_MODE_FLAGS)
    })
}

#[inline]
pub fn has_sql_mode(flag: &str) -> bool {
    let bit = mode_bit(flag);
    if bit == 0 {
        return false;
    }
    (sql_mode_flags() & bit) != 0
}

#[inline]
pub fn is_strict_sql_mode() -> bool {
    (sql_mode_flags() & (MODE_STRICT_TRANS_TABLES | MODE_STRICT_ALL_TABLES | MODE_TRADITIONAL)) != 0
}

#[inline]
pub fn div_by_zero_returns_null() -> bool {
    DIV_BY_ZERO_OVERRIDE.try_with(|&b| b).unwrap_or_else(|_| {
        if let Ok(flags) = SQL_MODE_FLAGS_OVERRIDE.try_with(|&f| f) {
            return (flags & MODE_DIV_BY_ZERO_NULL) != 0;
        }
        ACTIVE
            .try_with(|(_, _, slot)| slot.div_by_zero_null.load(AO::Relaxed))
            .unwrap_or(false)
    })
}

/// MySQL 8.0/8.4 `ERROR_FOR_DIVISION_BY_ZERO` honesty:
/// returns `true` only during non-IGNORE DML writes (`INSERT`/`UPDATE`) when both a strict
/// SQL mode (`STRICT_TRANS_TABLES` / `STRICT_ALL_TABLES` / `TRADITIONAL`) and
/// `ERROR_FOR_DIVISION_BY_ZERO` are enabled, unless `DIV_BY_ZERO_NULL` overrides to `NULL`.
#[inline]
pub fn error_for_division_by_zero_active() -> bool {
    if div_by_zero_returns_null() || !in_dml_write_context() {
        return false;
    }
    let flags = sql_mode_flags();
    let strict = (flags & (MODE_STRICT_TRANS_TABLES | MODE_STRICT_ALL_TABLES | MODE_TRADITIONAL)) != 0;
    let err_div0 = (flags & MODE_ERROR_FOR_DIVISION_BY_ZERO) != 0;
    strict && err_div0
}

/// Return the canonical names of any stored-only (unenforced) `sql_mode` flags enabled by `value`
/// (including via composite modes such as `ANSI`).
pub fn stored_only_sql_mode_flags(value: &str) -> Vec<&'static str> {
    let Ok((_, bits, _)) = parse_sql_mode(value) else {
        return Vec::new();
    };
    STORED_ONLY_MODES
        .iter()
        .filter_map(|&(bit, name)| ((bits & bit) != 0).then_some(name))
        .collect()
}

#[inline]
pub fn foreign_key_checks() -> bool {
    ACTIVE
        .try_with(|(_, _, slot)| slot.foreign_key_checks.load(AO::Relaxed))
        .unwrap_or(true)
}

pub fn set_foreign_key_checks(enabled: bool) -> DbResult<()> {
    with_s(|_, sess, _, slot| {
        sess.foreign_key_checks = enabled;
        slot.foreign_key_checks.store(enabled, AO::Relaxed);
        Ok(())
    })
}

pub fn time_zone() -> TimeZoneSpec {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().time_zone.clone())
        .unwrap_or(TimeZoneSpec::Utc)
}

pub fn set_time_zone(raw: &str) -> DbResult<TimeZoneSpec> {
    let tz = parse_time_zone(raw)?;
    with_s(|_, sess, _, _| {
        sess.time_zone = tz.clone();
        Ok(tz)
    })
}

pub fn innodb_lock_wait_timeout_secs() -> Option<u64> {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().innodb_lock_wait_timeout_secs)
        .ok()
        .flatten()
}

pub fn set_innodb_lock_wait_timeout(secs: u64) -> DbResult<()> {
    if !(1..=107_374_182).contains(&secs) {
        return Err(E::DataOutOfRange(format!(
            "innodb_lock_wait_timeout {secs} out of valid range (1..=107374182)"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.innodb_lock_wait_timeout_secs = Some(secs);
        Ok(())
    })
}

pub fn group_concat_max_len() -> usize {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().group_concat_max_len)
        .unwrap_or(DEFAULT_GROUP_CONCAT_MAX_LEN)
}

pub fn set_group_concat_max_len(len: usize) -> DbResult<()> {
    if !(4..=MAX_GROUP_CONCAT_MAX_LEN).contains(&len) {
        return Err(E::DataOutOfRange(format!(
            "group_concat_max_len {len} out of valid range (4..={MAX_GROUP_CONCAT_MAX_LEN})"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.group_concat_max_len = len;
        Ok(())
    })
}

pub fn get_user_var(name: &str) -> Option<Datum> {
    let key = name
        .trim()
        .trim_start_matches('@')
        .trim_matches('`')
        .to_ascii_lowercase();
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().user_vars.get(&key).cloned())
        .ok()
        .flatten()
}

fn user_var_entry_bytes(key: &str, val: &Datum) -> u64 {
    (key.len() as u64).saturating_add(crate::qos::approx_row_bytes(std::slice::from_ref(val)))
}

fn set_user_var_locked(
    tmem: &crate::qos::TenantMemRegistry,
    slot: &SessSlot,
    sess: &mut Sess,
    key: String,
    val: Datum,
) -> DbResult<()> {
    let old_bytes = sess
        .user_vars
        .get(&key)
        .map_or(0, |old| user_var_entry_bytes(&key, old));
    if old_bytes == 0 && sess.user_vars.len() >= MAX_USER_VARS {
        return Err(E::QueryLimitExceeded(format!(
            "session user variable limit exceeded (max {MAX_USER_VARS})"
        )));
    }
    let new_bytes = user_var_entry_bytes(&key, &val);
    let next_total = sess
        .user_vars_bytes
        .saturating_sub(old_bytes)
        .saturating_add(new_bytes);
    let eff_cap = MAX_USER_VARS_BYTES.min(slot.query_mem_limit.load(AO::Relaxed).max(64u64 << 10));
    if next_total > eff_cap {
        return Err(E::QueryLimitExceeded(format!(
            "session user variable memory limit exceeded ({next_total} > {eff_cap} bytes)"
        )));
    }
    let tenant_lim = slot.tenant_mem_limit.load(AO::Relaxed);
    if next_total > sess.user_vars_bytes {
        let grow = next_total - sess.user_vars_bytes;
        tmem.try_reserve_tenant(slot.owner_tid, tenant_lim, grow)?;
    } else if sess.user_vars_bytes > next_total {
        tmem.release_tenant(slot.owner_tid, sess.user_vars_bytes - next_total);
    }
    sess.user_vars_bytes = next_total;
    sess.user_vars.insert(key, val);
    Ok(())
}

pub fn set_user_var(name: &str, val: Datum) -> DbResult<()> {
    let key = normalize_user_var_name(name)?;
    with_s(|r, sess, _, slot| set_user_var_locked(&r.2, slot, sess, key, val))
}

pub fn push_warning(warning: SqlWarning) {
    let captured = CAPTURED_WARNINGS.with(|c| {
        if let Some(buf) = c.borrow_mut().as_mut() {
            if buf.len() < MAX_WARNINGS {
                buf.push(warning.clone());
            }
            true
        } else {
            false
        }
    });
    if captured {
        return;
    }
    if with_s(|_, sess, _, _| {
        if sess.warnings.len() < MAX_WARNINGS {
            sess.warnings.push(warning.clone());
        }
        Ok(())
    })
    .is_err()
    {
        let _ = STATELESS_META.try_with(|m| {
            let mut g = m.lock();
            if g.warnings.len() < MAX_WARNINGS {
                g.warnings.push(warning);
            }
        });
    }
}

pub fn get_warnings() -> Vec<SqlWarning> {
    if let Ok(ws) = ACTIVE.try_with(|(_, _, slot)| slot.inner.lock().warnings.clone()) {
        return ws;
    }
    STATELESS_META
        .try_with(|m| m.lock().warnings.clone())
        .unwrap_or_default()
}

pub fn clear_warnings() {
    if with_s(|_, sess, _, _| {
        sess.warnings.clear();
        Ok(())
    })
    .is_err()
    {
        let _ = STATELESS_META.try_with(|m| m.lock().warnings.clear());
    }
}

pub fn warning_count() -> usize {
    if let Ok(n) = ACTIVE.try_with(|(_, _, slot)| slot.inner.lock().warnings.len()) {
        return n;
    }
    STATELESS_META
        .try_with(|m| m.lock().warnings.len())
        .unwrap_or(0)
}

pub fn error_count() -> usize {
    if let Ok(n) = ACTIVE.try_with(|(_, _, slot)| {
        slot.inner
            .lock()
            .warnings
            .iter()
            .filter(|w| w.level.eq_ignore_ascii_case("Error"))
            .count()
    }) {
        return n;
    }
    STATELESS_META
        .try_with(|m| {
            m.lock()
                .warnings
                .iter()
                .filter(|w| w.level.eq_ignore_ascii_case("Error"))
                .count()
        })
        .unwrap_or(0)
}

pub fn record_affected_rows(n: i64) {
    let _ = with_s(|_, sess, _, _| {
        sess.last_affected_rows = n;
        Ok(())
    });
}

pub fn last_affected_rows() -> i64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().last_affected_rows)
        .unwrap_or(-1)
}

pub fn record_rows_changed(n: u64) {
    if with_s(|_, sess, _, _| {
        sess.last_rows_changed = Some(n);
        Ok(())
    })
    .is_err()
    {
        let _ = STATELESS_META.try_with(|m| m.lock().rows_changed = Some(n));
    }
}

pub fn last_rows_changed() -> Option<u64> {
    if let Ok(v) = ACTIVE.try_with(|(_, _, slot)| slot.inner.lock().last_rows_changed) {
        return v;
    }
    STATELESS_META
        .try_with(|m| m.lock().rows_changed)
        .ok()
        .flatten()
}

pub fn take_rows_changed() -> Option<u64> {
    if let Ok(v) = ACTIVE.try_with(|(_, _, slot)| slot.inner.lock().last_rows_changed.take()) {
        return v;
    }
    STATELESS_META
        .try_with(|m| m.lock().rows_changed.take())
        .ok()
        .flatten()
}

pub fn set_tx_committed_implicitly(committed: bool) {
    if with_s(|_, sess, _, _| {
        sess.tx_committed_implicitly = committed;
        Ok(())
    })
    .is_err()
    {
        let _ = STATELESS_META.try_with(|m| m.lock().tx_committed_implicitly = committed);
    }
}

pub fn take_tx_committed_implicitly() -> bool {
    if let Ok(v) = ACTIVE.try_with(|(_, _, slot)| {
        std::mem::replace(&mut slot.inner.lock().tx_committed_implicitly, false)
    }) {
        return v;
    }
    STATELESS_META
        .try_with(|m| std::mem::replace(&mut m.lock().tx_committed_implicitly, false))
        .unwrap_or(false)
}

pub fn conn_id() -> u64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().conn_id)
        .unwrap_or(0)
}

pub fn set_conn_id(id: u64) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.conn_id = id;
        Ok(())
    })
}

pub fn client_user() -> Option<String> {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().client_user.clone())
        .ok()
}

pub fn set_client_user(user: String) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.client_user = user;
        Ok(())
    })
}

pub fn client_host() -> Option<String> {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().client_host.clone())
        .ok()
        .flatten()
}

pub fn set_client_host(host: Option<String>) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.client_host = host;
        Ok(())
    })
}

pub fn collation_connection() -> Collation {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().collation_connection)
        .unwrap_or(DEFAULT_UTF8MB4_COLLATION)
}

pub fn character_set_client() -> String {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().character_set_client.clone())
        .unwrap_or_else(|_| "utf8mb4".into())
}

pub fn character_set_connection() -> String {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().character_set_connection.clone())
        .unwrap_or_else(|_| "utf8mb4".into())
}

pub fn character_set_results() -> String {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().character_set_results.clone())
        .unwrap_or_else(|_| "utf8mb4".into())
}

pub fn set_character_set_client(charset: &str) -> DbResult<()> {
    let cs = default_collation_for_charset(charset)?.charset().to_owned();
    with_s(|_, sess, _, _| {
        sess.character_set_client = cs;
        Ok(())
    })
}

pub fn set_character_set_connection(charset: &str, coll: Option<Collation>) -> DbResult<()> {
    let def_coll = default_collation_for_charset(charset)?;
    let eff_coll = coll.unwrap_or(def_coll);
    let cs = def_coll.charset().to_owned();
    with_s(|_, sess, _, _| {
        sess.character_set_connection = cs;
        sess.collation_connection = eff_coll;
        Ok(())
    })
}

pub fn set_character_set_results(charset: &str) -> DbResult<()> {
    let cs = if charset.trim().is_empty() {
        String::new()
    } else {
        default_collation_for_charset(charset)?.charset().to_owned()
    };
    with_s(|_, sess, _, _| {
        sess.character_set_results = cs;
        Ok(())
    })
}

pub fn set_names(charset: &str, coll: Collation) -> DbResult<()> {
    let cs = default_collation_for_charset(charset)?.charset().to_owned();
    with_s(|_, sess, _, _| {
        sess.character_set_client = cs.clone();
        sess.character_set_connection = cs.clone();
        sess.character_set_results = cs;
        sess.collation_connection = coll;
        Ok(())
    })
}

pub fn set_collation_connection(charset: &str, coll: Collation) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.character_set_connection = charset.to_ascii_lowercase();
        sess.collation_connection = coll;
        Ok(())
    })
}

pub fn autocommit() -> bool {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().autocommit)
        .unwrap_or(true)
}

pub fn set_autocommit(enabled: bool) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.autocommit = enabled;
        Ok(())
    })
}

pub fn transaction_read_only() -> bool {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().transaction_read_only)
        .unwrap_or(false)
}

pub fn set_transaction_read_only(enabled: bool) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.transaction_read_only = enabled;
        Ok(())
    })
}

pub fn max_execution_time_ms() -> Option<u64> {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().max_execution_time_ms)
        .ok()
        .flatten()
}

pub fn set_max_execution_time_ms(ms: Option<u64>) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.max_execution_time_ms = ms;
        Ok(())
    })
}

pub fn information_schema_stats_expiry() -> u64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().information_schema_stats_expiry)
        .unwrap_or(86_400)
}

pub fn set_information_schema_stats_expiry(secs: u64) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.information_schema_stats_expiry = secs;
        Ok(())
    })
}

pub fn lc_time_names() -> String {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().lc_time_names.clone())
        .unwrap_or_else(|_| "en_US".into())
}

pub fn set_lc_time_names(locale: &str) -> DbResult<()> {
    let trimmed = locale.trim();
    if trimmed.is_empty() || trimmed.len() > 32 {
        return Err(E::TypeError(format!(
            "Variable 'lc_time_names' can't be set to the value of '{locale}'"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.lc_time_names = trimmed.to_owned();
        Ok(())
    })
}

pub fn wait_timeout() -> u64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().wait_timeout)
        .unwrap_or(28_800)
}

pub fn set_wait_timeout(secs: u64) -> DbResult<()> {
    if !(1..=31_536_000).contains(&secs) {
        return Err(E::DataOutOfRange(format!(
            "wait_timeout {secs} out of valid range (1..=31536000)"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.wait_timeout = secs;
        Ok(())
    })
}

pub fn interactive_timeout() -> u64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().interactive_timeout)
        .unwrap_or(28_800)
}

pub fn set_interactive_timeout(secs: u64) -> DbResult<()> {
    if !(1..=31_536_000).contains(&secs) {
        return Err(E::DataOutOfRange(format!(
            "interactive_timeout {secs} out of valid range (1..=31536000)"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.interactive_timeout = secs;
        Ok(())
    })
}

pub fn net_read_timeout() -> u64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().net_read_timeout)
        .unwrap_or(30)
}

pub fn set_net_read_timeout(secs: u64) -> DbResult<()> {
    if !(1..=31_536_000).contains(&secs) {
        return Err(E::DataOutOfRange(format!(
            "net_read_timeout {secs} out of valid range (1..=31536000)"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.net_read_timeout = secs;
        Ok(())
    })
}

pub fn net_write_timeout() -> u64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().net_write_timeout)
        .unwrap_or(60)
}

pub fn set_net_write_timeout(secs: u64) -> DbResult<()> {
    if !(1..=31_536_000).contains(&secs) {
        return Err(E::DataOutOfRange(format!(
            "net_write_timeout {secs} out of valid range (1..=31536000)"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.net_write_timeout = secs;
        Ok(())
    })
}

pub fn sql_auto_is_null() -> bool {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().sql_auto_is_null)
        .unwrap_or(false)
}

pub fn set_sql_auto_is_null(enabled: bool) -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.sql_auto_is_null = enabled;
        Ok(())
    })
}

pub fn lock_wait_timeout() -> u64 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().lock_wait_timeout_secs)
        .ok()
        .flatten()
        .unwrap_or(DEFAULT_LOCK_WAIT_TIMEOUT_SECS)
}

/// Returns the explicit session `lock_wait_timeout` override in seconds, or `None` when the
/// session is still using the default (`DEFAULT_LOCK_WAIT_TIMEOUT_SECS`).
pub fn lock_wait_timeout_override_secs() -> Option<u64> {
    ACTIVE
        .try_with(|(_, _, slot)| slot.inner.lock().lock_wait_timeout_secs)
        .ok()
        .flatten()
}

pub fn set_lock_wait_timeout(secs: u64) -> DbResult<()> {
    if !(1..=31_536_000).contains(&secs) {
        return Err(E::DataOutOfRange(format!(
            "lock_wait_timeout {secs} out of valid range (1..=31536000)"
        )));
    }
    with_s(|_, sess, _, _| {
        sess.lock_wait_timeout_secs = Some(secs);
        Ok(())
    })
}

pub fn reset_lock_wait_timeout() -> DbResult<()> {
    with_s(|_, sess, _, _| {
        sess.lock_wait_timeout_secs = None;
        Ok(())
    })
}

#[inline]
pub fn div_precision_increment() -> u8 {
    ACTIVE
        .try_with(|(_, _, slot)| slot.div_precision_increment.load(AO::Relaxed))
        .unwrap_or(4)
}

pub fn set_div_precision_increment(inc: u8) -> DbResult<()> {
    if inc > 30 {
        return Err(E::DataOutOfRange(format!(
            "div_precision_increment {inc} out of valid range (0..=30)"
        )));
    }
    with_s(|_, sess, _, slot| {
        sess.div_precision_increment = inc;
        slot.div_precision_increment.store(inc, AO::Relaxed);
        Ok(())
    })
}

pub(crate) fn set_last_insert_id(val: u64) {
    let _ = crate::qos::SCRIPT_LAST_INSERT_ID.try_with(|a| a.store(val, AO::Relaxed));
    let _ = with_s(|_, sess, _, _| {
        sess.last_insert_id = val;
        Ok(())
    });
}

pub(crate) fn get_last_insert_id() -> u64 {
    if let Ok(v) = with_s(|_, sess, _, _| Ok(sess.last_insert_id))
        && v > 0
    {
        return v;
    }
    crate::qos::SCRIPT_LAST_INSERT_ID
        .try_with(|a| a.load(AO::Relaxed))
        .unwrap_or(0)
}

fn with_temp<T>(
    f: impl FnOnce(&Sessions, &mut TempState, Uuid, &SessSlot) -> DbResult<T>,
) -> DbResult<T> {
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    let r = ACTIVE.try_with(|(r, id, slot)| {
        if !r.0.contains_key(id) {
            return Err(invalid());
        }
        let mut tmp = slot.temp.lock();
        f(r, &mut tmp, *id, slot)
    });
    r.map_err(e)?
}

pub(crate) fn create_temp_table(
    db: &str,
    schema: simpledb_catalog::TableSchema,
    if_not_exists: bool,
    start: Option<u64>,
) -> DbResult<bool> {
    with_temp(|_, tmp, _, _| {
        let key = (db.to_ascii_lowercase(), schema.name.to_ascii_lowercase());
        if tmp.tables.contains_key(&key) {
            return if if_not_exists {
                Ok(false)
            } else {
                Err(E::TableExists(schema.name))
            };
        }
        if tmp.tables.len() >= 64 {
            return Err(E::QueryLimitExceeded(
                "session temporary table limit exceeded (max 64)".into(),
            ));
        }
        tmp.tables.insert(
            key,
            TempEntry {
                id: Uuid::new_v4(),
                revision: 0,
                writer: None,
                auto_inc_hi: start.unwrap_or(1).saturating_sub(1),
                schema,
                rows: Vec::new(),
                bytes: 0,
            },
        );
        Ok(true)
    })
}

pub(crate) fn has_temp_table(db: &str, name: &str) -> bool {
    ACTIVE
        .try_with(|(r, id, slot)| {
            if !r.0.contains_key(id) {
                return false;
            }
            let tmp = slot.temp.lock();
            !tmp.tables.is_empty()
                && tmp
                    .tables
                    .contains_key(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
        })
        .unwrap_or(false)
}

pub(crate) fn find_temp_index_table(db: &str, idx_name: &str) -> Option<String> {
    let ldb = db.to_ascii_lowercase();
    ACTIVE
        .try_with(|(r, id, slot)| {
            if !r.0.contains_key(id) {
                return None;
            }
            let tmp = slot.temp.lock();
            tmp.tables.iter().find_map(|((d, _), entry)| {
                (*d == ldb
                    && entry
                        .schema
                        .indexes
                        .iter()
                        .any(|i| i.name.eq_ignore_ascii_case(idx_name)))
                .then(|| entry.schema.name.clone())
            })
        })
        .ok()
        .flatten()
}

pub(crate) fn rename_temp_table(db: &str, old_name: &str, new_name: &str) -> DbResult<()> {
    with_temp(|_, tmp, _, _| {
        let old_key = (db.to_ascii_lowercase(), old_name.to_ascii_lowercase());
        let new_key = (db.to_ascii_lowercase(), new_name.to_ascii_lowercase());
        if old_key == new_key {
            return Ok(());
        }
        if !tmp.tables.contains_key(&old_key) {
            return Err(E::TableNotFound(old_name.into()));
        }
        if tmp.tables.contains_key(&new_key) {
            return Err(E::TableExists(new_name.into()));
        }
        let mut entry = tmp.tables.remove(&old_key).unwrap();
        entry.schema.name = new_name.to_ascii_lowercase();
        entry.revision = entry.revision.wrapping_add(1);
        tmp.tables.insert(new_key, entry);
        Ok(())
    })
}

// Distributed plans and persisted view definitions cannot resolve session rows.
// Inspect the current session at execution time, even for a cached statement.
pub(crate) fn query_uses_temp(db: &str, q: &sqlparser::ast::Query) -> bool {
    use sqlparser::ast::{ObjectName, Query, Visit, Visitor};
    use std::ops::ControlFlow::{self, Break, Continue};
    if !ACTIVE
        .try_with(|(_, _, slot)| !slot.temp.lock().tables.is_empty())
        .unwrap_or(false)
    {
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
                    self.aliases.push((
                        cte.alias.name.value.clone(),
                        (!w.recursive).then_some(&*cte.query),
                    ));
                }
            }
            Continue(())
        }
        fn post_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            if let Some(w) = &q.with {
                self.aliases.truncate(self.aliases.len() - w.cte_tables.len());
            }
            for (_, pending) in &mut self.aliases {
                if pending.is_some_and(|p| std::ptr::eq(p, q)) {
                    *pending = None;
                }
            }
            Continue(())
        }
        fn pre_visit_relation(&mut self, name: &ObjectName) -> ControlFlow<()> {
            if let Ok((db, tn)) = crate::executor::resolve_db_and_table(self.db, name)
                && !(name.0.len() == 1
                    && self
                        .aliases
                        .iter()
                        .any(|(n, p)| p.is_none() && n.eq_ignore_ascii_case(&tn)))
                && has_temp_table(&db, &tn)
            {
                return Break(());
            }
            Continue(())
        }
    }
    q.visit(&mut References {
        db,
        aliases: Vec::new(),
    })
    .is_break()
}

pub(crate) fn temp_table_revision(db: &str, name: &str) -> DbResult<(Uuid, u64)> {
    with_temp(|_, tmp, _, _| {
        let entry = tmp
            .tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .ok_or_else(|| E::TableNotFound(name.into()))?;
        Ok((entry.id, entry.revision))
    })
}

pub(crate) fn temp_table_size(db: &str, name: &str) -> Option<usize> {
    with_temp(|_, tmp, _, _| {
        Ok(tmp
            .tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .map(|e| e.rows.len()))
    })
    .ok()
    .flatten()
}

pub(crate) fn get_temp_table_schema(db: &str, name: &str) -> Option<simpledb_catalog::TableSchema> {
    with_temp(|_, tmp, _, _| {
        Ok(tmp
            .tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .map(|e| e.schema.clone()))
    })
    .ok()
    .flatten()
}

pub(crate) fn inspect_temp_rows<T>(
    db: &str,
    name: &str,
    tx: &Transaction,
    f: impl FnOnce(&[Row], u64) -> DbResult<T>,
) -> DbResult<T> {
    with_temp(|_, tmp, _, _| {
        let entry = tmp
            .tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .ok_or_else(|| E::TableNotFound(name.into()))?;
        if entry.writer.is_some_and(|id| id != tx.tx_id) {
            return Err(E::LockWaitTimeout);
        }
        f(&entry.rows, entry.auto_inc_hi)
    })
}

pub(crate) fn get_temp_table_qos(
    db: &str,
    name: &str,
    qos: &crate::qos::QueryQos,
    tx: Option<&Transaction>,
) -> DbResult<Option<TempTable>> {
    match with_temp(|_, tmp, _, _| {
        let Some(e) = tmp
            .tables
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
        else {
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
            Self::Write(_, rows) | Self::Delete(_, rows) => {
                128 + rows
                    .iter()
                    .map(|(_, row)| crate::qos::approx_row_bytes(row) + 32)
                    .sum::<u64>()
            }
            // TRUNCATE moves the existing allocation into the undo log.
            Self::Truncate(rows, _) => rows
                .iter()
                .map(|row| crate::qos::approx_row_bytes(row))
                .sum::<u64>()
                .max(128),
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
    other_bytes: u64,
    cur_total: u64,
    reserved: u64,
}

impl TempMemGuard<'_> {
    pub(crate) fn cur_total(&self) -> u64 {
        self.cur_total
    }
    pub(crate) fn other_bytes(&self) -> u64 {
        self.other_bytes
    }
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
    f: impl FnOnce(
        &mut simpledb_catalog::TableSchema,
        &mut Vec<Row>,
        &mut TempMemGuard<'_>,
    ) -> DbResult<T>,
) -> Option<DbResult<T>> {
    with_temp(|r, tmp, _, slot| {
        let tid = slot.owner_tid;
        let tenant_lim = slot.tenant_mem_limit.load(AO::Relaxed);
        let key = (db.to_ascii_lowercase(), name.to_ascii_lowercase());
        let old_sess_bytes = tmp.bytes;
        let Some(entry) = tmp.tables.get_mut(&key) else {
            return Ok(None);
        };
        if let Some(writer) = entry.writer
            && tx.as_ref().is_none_or(|t| t.tx_id != writer)
        {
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
            other_bytes,
            cur_total: old_sess_bytes,
            reserved: old_sess_bytes,
        };
        let mut res = f(&mut entry.schema, &mut entry.rows, &mut guard);
        let mut actual_table_bytes: u64 = entry
            .rows
            .iter()
            .map(|row| crate::qos::approx_row_bytes(row))
            .sum();
        let mut retained = 0;
        let mut pending_undo = guard.undo.take();
        if res.is_ok() {
            let undo_bytes = match (&tx, &pending_undo) {
                (Some(_), Some(u)) => u.bytes(),
                _ => 0,
            };
            let needed = other_bytes
                .saturating_add(actual_table_bytes)
                .saturating_add(undo_bytes);
            if let Err(e) = guard.set_total(needed) {
                if let Some(u) = pending_undo.take() {
                    u.restore(&mut entry.rows, &mut entry.auto_inc_hi);
                    actual_table_bytes = entry.bytes;
                }
                res = Err(e);
            } else if let (Some(tx), Some(undo)) = (tx, pending_undo.take()) {
                retained = undo_bytes;
                entry.revision = entry.revision.wrapping_add(1);
                let (id, old_bytes, prev) =
                    (entry.id, entry.bytes, entry.writer.replace(tx.tx_id));
                let slot_w = ACTIVE.with(|(_, _, slot)| Arc::downgrade(slot));
                let registry = r.2.clone();
                tx.on_session_change(move |commit| {
                    let Some(slot) = slot_w.upgrade() else { return };
                    let mut tmp = slot.temp.lock();
                    // Closing a session already released both live and undo bytes.
                    if tmp.bytes == 0 {
                        return;
                    }
                    let mut release = undo_bytes;
                    if let Some(table) = tmp.tables.get_mut(&key).filter(|t| t.id == id) {
                        table.writer = prev;
                        if !commit {
                            undo.restore(&mut table.rows, &mut table.auto_inc_hi);
                            release = undo_bytes + table.bytes - old_bytes;
                            table.bytes = old_bytes;
                        }
                    }
                    tmp.bytes -= release;
                    registry.release_tenant(tid, release);
                });
            }
        }
        // Ordinary row rollback leaves allocated IDs consumed. Only undoing
        // TRUNCATE restores the sequence that existed before the reset.
        if res.is_ok() {
            entry.auto_inc_hi = guard.auto_inc_hi;
        }
        let new_sess_bytes = other_bytes
            .saturating_add(actual_table_bytes)
            .saturating_add(retained);
        let final_reserved = if guard.reserved > new_sess_bytes {
            r.2.release_tenant(tid, guard.reserved - new_sess_bytes);
            new_sess_bytes
        } else if new_sess_bytes > guard.reserved {
            if r.2
                .try_reserve_tenant(tid, tenant_lim, new_sess_bytes - guard.reserved)
                .is_ok()
            {
                new_sess_bytes
            } else {
                // Never record unreserved bytes into `entry.bytes`/`tmp.bytes`, preventing
                // over-release and tenant counter underflow on drop/close.
                guard.reserved
            }
        } else {
            guard.reserved
        };
        entry.bytes = final_reserved.saturating_sub(other_bytes + retained);
        tmp.bytes = final_reserved;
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
    with_temp(|r, tmp, _, slot| {
        let tid = slot.owner_tid;
        if let Some(removed) = tmp
            .tables
            .remove(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
        {
            tmp.bytes = tmp.bytes.saturating_sub(removed.bytes);
            r.2.release_tenant(tid, removed.bytes);
            Ok(true)
        } else {
            Ok(false)
        }
    })
    .unwrap_or(false)
}

fn parse_sql_mode(value: &str) -> DbResult<(String, u32, bool)> {
    if value.len() > MAX_MODE_BYTES {
        return Err(E::SemanticError("sql_mode exceeds maximum length".into()));
    }
    let mut norm = Vec::new();
    for t in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Some(c) = M.split(',').find(|x| x.eq_ignore_ascii_case(t)) else {
            return Err(E::Unsupported(format!("unsupported SQL mode {value}")));
        };
        if !norm.contains(&c) {
            norm.push(c);
        }
    }
    let bits = flags_from_modes(&norm);
    let div_null = (bits & MODE_DIV_BY_ZERO_NULL) != 0;
    Ok((norm.join(","), bits, div_null))
}

pub fn validate_sql_mode(value: &str) -> DbResult<()> {
    parse_sql_mode(value).map(|_| ())
}

pub fn set_mode(value: &str) -> DbResult<()> {
    let (canonical, bits, div_null) = parse_sql_mode(value)?;
    with_s(|_, sess, _, slot| {
        sess.sql_mode = canonical;
        slot.div_by_zero_null.store(div_null, AO::Relaxed);
        slot.sql_mode_flags.store(bits, AO::Relaxed);
        Ok(())
    })
}

fn parse_lock_name(arg: &Datum) -> DbResult<Option<String>> {
    if arg.is_null() {
        return Ok(None);
    }
    match arg.as_str() {
        Some(n) if !n.is_empty() && n.chars().count() <= 64 => Ok(Some(n.to_lowercase())),
        _ => Err(E::SemanticError(
            "lock name must contain 1 to 64 characters".into(),
        )),
    }
}

fn parse_lock_timeout(arg: &Datum, max_wait_secs: u64) -> DbResult<Option<Duration>> {
    if arg.is_null() {
        return Ok(None);
    }
    let Some(t) = arg.as_f64() else {
        return Err(E::SemanticError("invalid GET_LOCK timeout".into()));
    };
    if t.is_nan() {
        return Ok(None);
    }
    if t == 0.0 {
        return Ok(Some(Duration::ZERO));
    }
    let cap = max_wait_secs.max(1);
    if t < 0.0 || t.is_infinite() {
        return Ok(Some(Duration::from_secs(cap)));
    }
    Ok(Some(Duration::from_secs_f64(t.min(cap as f64))))
}

fn try_acquire_lock_once(
    r: &Sessions,
    id: Uuid,
    slot: &SessSlot,
    name: &str,
) -> DbResult<Option<Datum>> {
    let _nl = r.3.lock();
    if !r.0.contains_key(&id) {
        return Err(invalid());
    }
    let owner_tid = slot.inner.lock().owner.0;
    let busy = r.0.iter().any(|entry| {
        if *entry.key() == id {
            return false;
        }
        let other = entry.value().inner.lock();
        other.owner.0 == owner_tid
            && other.touched.elapsed() < IDLE
            && other.locks.contains_key(name)
    });
    if busy {
        return Ok(None);
    }
    let mut sess = slot.inner.lock();
    let l = &mut sess.locks;
    match l.get(name).copied().unwrap_or(0) {
        0 if l.len() >= MAX_LOCKS => Err(E::QueryLimitExceeded(
            "session named lock limit exceeded".into(),
        )),
        u32::MAX => Err(E::DataOutOfRange("lock count overflow".into())),
        c => {
            l.insert(name.to_owned(), c + 1);
            Ok(Some(I(1)))
        }
    }
}

async fn get_lock_wait_loop(
    r: Arc<Sessions>,
    id: Uuid,
    slot: Arc<SessSlot>,
    name: String,
    wait: Duration,
) -> DbResult<Datum> {
    if wait.is_zero() {
        return Ok(try_acquire_lock_once(&r, id, &slot, &name)?.unwrap_or(I(0)));
    }
    let deadline = Instant::now() + wait;
    loop {
        let notified = r.4.notified();
        tokio::pin!(notified);
        // Enable waiter before checking lock state so no release notification can be missed.
        notified.as_mut().enable();
        if let Some(acquired) = try_acquire_lock_once(&r, id, &slot, &name)? {
            return Ok(acquired);
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Ok(I(0));
        }
        let poll_slice = rem.min(Duration::from_millis(250));
        tokio::select! {
            _ = &mut notified => {}
            _ = tokio::time::sleep(poll_slice) => {}
        }
    }
}

pub async fn get_lock_async(args: &[Datum]) -> DbResult<Datum> {
    if args.len() != 2 {
        return Err(E::SemanticError("invalid named lock arguments".into()));
    }
    let Some(name) = parse_lock_name(&args[0])? else {
        return Ok(Datum::Null);
    };
    let (r, id, slot) = ACTIVE
        .try_with(|(r, id, slot)| (r.clone(), *id, slot.clone()))
        .map_err(|_| E::SemanticError("this operation requires X-DB-Session-ID".into()))?;
    let Some(wait) = parse_lock_timeout(&args[1], r.max_get_lock_wait_secs())? else {
        return Ok(Datum::Null);
    };
    get_lock_wait_loop(r, id, slot, name, wait).await
}

pub fn is_free_lock_name(name: &str) -> DbResult<Option<i64>> {
    if name.is_empty() || name.chars().count() > 64 {
        return Err(E::SemanticError(
            "lock name must contain 1 to 64 characters".into(),
        ));
    }
    let lname = name.to_lowercase();
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    ACTIVE
        .try_with(|(r, id, slot)| {
            let _nl = r.3.lock();
            if !r.0.contains_key(id) {
                return Err(invalid());
            }
            let owner_tid = slot.inner.lock().owner.0;
            let held = r.0.iter().any(|entry| {
                let other = entry.value().inner.lock();
                other.owner.0 == owner_tid
                    && other.touched.elapsed() < IDLE
                    && other.locks.contains_key(&lname)
            });
            Ok(Some(i64::from(!held)))
        })
        .map_err(e)?
}

pub fn is_free_lock(args: &[Datum]) -> DbResult<Datum> {
    if args.len() != 1 {
        return Err(E::SemanticError("invalid IS_FREE_LOCK arguments".into()));
    }
    let Some(name) = parse_lock_name(&args[0])? else {
        return Ok(Datum::Null);
    };
    Ok(is_free_lock_name(&name)?.map_or(Datum::Null, I))
}

pub fn is_used_lock_name(name: &str) -> DbResult<Option<u64>> {
    if name.is_empty() || name.chars().count() > 64 {
        return Err(E::SemanticError(
            "lock name must contain 1 to 64 characters".into(),
        ));
    }
    let lname = name.to_lowercase();
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    ACTIVE
        .try_with(|(r, id, slot)| {
            let _nl = r.3.lock();
            if !r.0.contains_key(id) {
                return Err(invalid());
            }
            let owner_tid = slot.inner.lock().owner.0;
            let holder = r.0.iter().find_map(|entry| {
                let other = entry.value().inner.lock();
                (other.owner.0 == owner_tid
                    && other.touched.elapsed() < IDLE
                    && other.locks.contains_key(&lname))
                .then_some(other.conn_id)
            });
            Ok(holder)
        })
        .map_err(e)?
}

pub fn is_used_lock(args: &[Datum]) -> DbResult<Datum> {
    if args.len() != 1 {
        return Err(E::SemanticError("invalid IS_USED_LOCK arguments".into()));
    }
    let Some(name) = parse_lock_name(&args[0])? else {
        return Ok(Datum::Null);
    };
    Ok(is_used_lock_name(&name)?.map_or(Datum::Null, |cid| I(cid as i64)))
}

pub fn release_all_locks_count() -> DbResult<u64> {
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    ACTIVE
        .try_with(|(r, id, slot)| {
            let count = {
                let _nl = r.3.lock();
                if !r.0.contains_key(id) {
                    return Err(invalid());
                }
                let mut sess = slot.inner.lock();
                let total: u64 = sess.locks.values().map(|&c| u64::from(c)).sum();
                sess.locks.clear();
                total
            };
            if count > 0 {
                r.4.notify_waiters();
            }
            Ok(count)
        })
        .map_err(e)?
}

pub fn release_all_locks() -> DbResult<Datum> {
    Ok(I(release_all_locks_count()? as i64))
}

pub(crate) fn named_lock(acq: bool, args: &[Datum]) -> DbResult<Datum> {
    if args.len() != 1 + acq as usize {
        return Err(E::SemanticError("invalid named lock arguments".into()));
    }
    let Some(name) = parse_lock_name(&args[0])? else {
        return Ok(Datum::Null);
    };
    let e = |_| E::SemanticError("this operation requires X-DB-Session-ID".into());
    if acq {
        let (r, id, slot) = ACTIVE
            .try_with(|(r, id, slot)| (r.clone(), *id, slot.clone()))
            .map_err(e)?;
        let Some(wait) = parse_lock_timeout(&args[1], r.max_get_lock_wait_secs())? else {
            return Ok(Datum::Null);
        };
        if let Some(acquired) = try_acquire_lock_once(&r, id, &slot, &name)? {
            return Ok(acquired);
        }
        if wait.is_zero() {
            return Ok(I(0));
        }
        return Err(E::Unsupported(
            "GET_LOCK with non-zero timeout requires async evaluation context".into(),
        ));
    }
    ACTIVE
        .try_with(|(r, id, slot)| {
            let mut released_fully = false;
            let res = {
                let _nl = r.3.lock();
                if !r.0.contains_key(id) {
                    return Err(invalid());
                }
                let owner_tid = slot.inner.lock().owner.0;
                let busy = r.0.iter().any(|entry| {
                    if *entry.key() == *id {
                        return false;
                    }
                    let other = entry.value().inner.lock();
                    other.owner.0 == owner_tid
                        && other.touched.elapsed() < IDLE
                        && other.locks.contains_key(&name)
                });
                let mut sess = slot.inner.lock();
                let l = &mut sess.locks;
                match (busy, l.get(&name).copied().unwrap_or(0)) {
                    (true, _) => Ok(I(0)),
                    (_, 0) => Ok(Datum::Null),
                    (_, 1) => {
                        l.remove(&name);
                        released_fully = true;
                        Ok(I(1))
                    }
                    (_, c) => {
                        l.insert(name, c - 1);
                        Ok(I(1))
                    }
                }
            };
            if released_fully {
                r.4.notify_waiters();
            }
            res
        })
        .map_err(e)?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_sessions() -> Arc<Sessions> {
        Arc::new(Sessions::new(
            Arc::default(),
            crate::qos::TenantMemRegistry::new(),
        ))
    }

    #[tokio::test]
    async fn session_vars_and_sql_mode_flags() {
        let sessions = mk_sessions();
        let t = TenantContext::default_tenant();
        let sid = sessions.open(&t).unwrap();

        // Default outside session
        assert!(foreign_key_checks());
        assert_eq!(time_zone(), TimeZoneSpec::Utc);
        assert!(has_sql_mode("STRICT_TRANS_TABLES"));
        assert!(!has_sql_mode("ONLY_FULL_GROUP_BY"));

        sessions
            .run(&t, sid, Duration::from_secs(5), async {
                assert!(foreign_key_checks());
                set_foreign_key_checks(false)?;
                assert!(!foreign_key_checks());

                assert!(set_time_zone("not_a_tz").is_err());
                let err = set_time_zone("not_a_tz").unwrap_err();
                assert_eq!(err.mysql_errno(), 1298);
                set_time_zone("+08:00")?;
                assert_eq!(time_zone(), TimeZoneSpec::FixedOffset(8 * 3600));

                set_group_concat_max_len(4096)?;
                assert_eq!(group_concat_max_len(), 4096);

                set_user_var("@MyVar", Datum::Int64(42))?;
                assert_eq!(get_user_var("myvar"), Some(Datum::Int64(42)));

                push_warning(SqlWarning::warning(1265, "Data truncated"));
                push_warning(SqlWarning::error(1366, "Incorrect integer"));
                assert_eq!(warning_count(), 2);
                assert_eq!(error_count(), 1);
                clear_warnings();
                assert_eq!(warning_count(), 0);

                set_mode("ANSI,TIME_TRUNCATE_FRACTIONAL,NO_AUTO_VALUE_ON_ZERO")?;
                assert!(has_sql_mode("PIPES_AS_CONCAT"));
                assert!(has_sql_mode("ONLY_FULL_GROUP_BY"));
                assert!(has_sql_mode("TIME_TRUNCATE_FRACTIONAL"));
                assert!(has_sql_mode("NO_AUTO_VALUE_ON_ZERO"));
                assert!(!is_strict_sql_mode());

                set_mode("TRADITIONAL")?;
                assert!(is_strict_sql_mode());
                assert!(has_sql_mode("ERROR_FOR_DIVISION_BY_ZERO"));

                set_innodb_lock_wait_timeout(3)?;
                assert_eq!(innodb_lock_wait_timeout_secs(), Some(3));

                // div_precision_increment atomic read/write + bounds
                assert_eq!(div_precision_increment(), 4);
                set_div_precision_increment(0)?;
                assert_eq!(div_precision_increment(), 0);
                set_div_precision_increment(30)?;
                assert_eq!(div_precision_increment(), 30);
                assert!(set_div_precision_increment(31).is_err());

                // lock_wait_timeout default, override, reset, bounds
                assert_eq!(lock_wait_timeout(), DEFAULT_LOCK_WAIT_TIMEOUT_SECS);
                assert_eq!(lock_wait_timeout_override_secs(), None);
                set_lock_wait_timeout(2)?;
                assert_eq!(lock_wait_timeout(), 2);
                assert_eq!(lock_wait_timeout_override_secs(), Some(2));
                reset_lock_wait_timeout()?;
                assert_eq!(lock_wait_timeout(), DEFAULT_LOCK_WAIT_TIMEOUT_SECS);
                assert_eq!(lock_wait_timeout_override_secs(), None);
                assert!(set_lock_wait_timeout(0).is_err());
                assert!(set_lock_wait_timeout(31_536_001).is_err());

                // ERROR_FOR_DIVISION_BY_ZERO truth table across SELECT vs DML & sql_modes
                set_mode(DEFAULT_SQL_MODE)?;
                assert!(!error_for_division_by_zero_active());
                assert!(!scope_dml_write(true, async { error_for_division_by_zero_active() }).await);

                set_mode("STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO")?;
                assert!(!error_for_division_by_zero_active());
                assert!(scope_dml_write(true, async { error_for_division_by_zero_active() }).await);
                assert!(
                    !scope_dml_write(true, scope_div_by_zero(true, async {
                        error_for_division_by_zero_active()
                    }))
                    .await
                );

                set_mode("STRICT_ALL_TABLES,ERROR_FOR_DIVISION_BY_ZERO")?;
                assert!(scope_dml_write(true, async { error_for_division_by_zero_active() }).await);

                set_mode("TRADITIONAL")?;
                assert!(scope_dml_write(true, async { error_for_division_by_zero_active() }).await);

                set_mode("ERROR_FOR_DIVISION_BY_ZERO")?;
                assert!(!scope_dml_write(true, async { error_for_division_by_zero_active() }).await);

                set_mode("STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,DIV_BY_ZERO_NULL")?;
                assert!(!scope_dml_write(true, async { error_for_division_by_zero_active() }).await);

                // stored_only_sql_mode_flags audit
                assert!(stored_only_sql_mode_flags(DEFAULT_SQL_MODE).is_empty());
                assert!(stored_only_sql_mode_flags("TRADITIONAL").is_empty());
                assert!(stored_only_sql_mode_flags("STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,PIPES_AS_CONCAT").is_empty());
                assert_eq!(
                    stored_only_sql_mode_flags("ALLOW_INVALID_DATES,REAL_AS_FLOAT"),
                    vec!["REAL_AS_FLOAT", "ALLOW_INVALID_DATES"]
                );
                assert_eq!(
                    stored_only_sql_mode_flags("ANSI"),
                    vec!["ANSI_QUOTES", "REAL_AS_FLOAT", "IGNORE_SPACE"]
                );
                Ok(())
            })
            .await
            .unwrap();

        // Next `run` scopes SESSION_LOCK_WAIT_TIMEOUT_MS = 3000ms!
        sessions
            .run(&t, sid, Duration::from_secs(5), async {
                let scoped = SESSION_LOCK_WAIT_TIMEOUT_MS.try_with(|v| *v).ok();
                assert_eq!(scoped, Some(3000));
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn advisory_locks_async_wait_reentrant_and_helpers() {
        let sessions = mk_sessions();
        let t = TenantContext::default_tenant();
        let s1 = sessions.open(&t).unwrap();
        let s2 = sessions.open(&t).unwrap();
        let cid1 = sessions.conn_id(&t, s1).unwrap();

        // s1 acquires lock twice (reentrant)
        sessions
            .run(&t, s1, Duration::from_secs(5), async {
                assert_eq!(
                    get_lock_async(&[Datum::String("mig".into()), Datum::Int64(5)]).await?,
                    Datum::Int64(1)
                );
                assert_eq!(
                    get_lock_async(&[Datum::String("mig".into()), Datum::Int64(0)]).await?,
                    Datum::Int64(1)
                );
                assert_eq!(
                    is_free_lock(&[Datum::String("mig".into())])?,
                    Datum::Int64(0)
                );
                assert_eq!(
                    is_used_lock(&[Datum::String("mig".into())])?,
                    Datum::Int64(cid1 as i64)
                );
                Ok(())
            })
            .await
            .unwrap();

        // s2 waits with positive timeout while s1 releases both reentrant counts after 40ms
        let sess_rel = sessions.clone();
        let t_rel = t.clone();
        let rel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            sess_rel
                .run(&t_rel, s1, Duration::from_secs(5), async {
                    assert_eq!(release_all_locks()?, Datum::Int64(2));
                    Ok(())
                })
                .await
                .unwrap();
        });

        let got = sessions
            .run(&t, s2, Duration::from_secs(5), async {
                get_lock_async(&[Datum::String("mig".into()), Datum::Float64(2.0)]).await
            })
            .await
            .unwrap();
        rel_task.await.unwrap();
        assert_eq!(got, Datum::Int64(1));

        // s1 times out with short timeout while s2 holds it
        let timed_out = sessions
            .run(&t, s1, Duration::from_secs(5), async {
                get_lock_async(&[Datum::String("mig".into()), Datum::Float64(0.05)]).await
            })
            .await
            .unwrap();
        assert_eq!(timed_out, Datum::Int64(0));

        // Closing s2 wakes up / frees the lock
        sessions.close(&t, s2).unwrap();
        sessions
            .run(&t, s1, Duration::from_secs(5), async {
                assert_eq!(
                    is_free_lock(&[Datum::String("mig".into())])?,
                    Datum::Int64(1)
                );
                assert_eq!(is_used_lock(&[Datum::String("mig".into())])?, Datum::Null);
                Ok(())
            })
            .await
            .unwrap();
    }
}
