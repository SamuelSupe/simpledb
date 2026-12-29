use crate::config::{ProxyError as E, ProxyResult as Res, ensure};
use simpledb_common::{
    Collation, ColumnMeta, Datum as D, IsolationLevel as Iso, SqlWarning, TimeZoneSpec,
    parse_time_zone,
};
use sqlparser::{dialect::MySqlDialect, parser::Parser};
use std::borrow::Cow;
use std::collections::HashMap;

pub const DEFAULT_SQL_MODE: &str = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION";
pub const UP_RO: u8 = 1;
pub const UP_DDL: u8 = 2;
pub const UP_COMMIT: u8 = 4;
pub const UP_SESS: u8 = 8;
pub const UP_TX: u8 = 16;
pub const UP_NO_BATCH: u8 = 32;
type LocalRs = (Vec<ColumnMeta>, Vec<Vec<D>>);

const DEF_STR: &str = "version_comment=SimpleDB MySQL-Compatible Proxy|sql_mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION|version_compile_os=Linux|version_compile_machine=x86_64|license=Apache-2.0|system_time_zone=UTC|time_zone=UTC|character_set_server=utf8mb4|character_set_database=utf8mb4|character_set_system=utf8mb4|character_set_filesystem=binary|character_set_client=utf8mb4|character_set_connection=utf8mb4|character_set_results=utf8mb4|collation_server=utf8mb4_general_ci|collation_database=utf8mb4_general_ci|collation_connection=utf8mb4_general_ci|default_collation_for_utf8mb4=utf8mb4_general_ci|init_connect=|default_storage_engine=SimpleDB|storage_engine=SimpleDB|query_cache_type=OFF|gtid_mode=OFF|gtid_executed=|gtid_purged=|binlog_format=ROW|innodb_version=8.4.4";
const DEF_INT: &str = "lower_case_table_names=1|auto_increment_increment=1|auto_increment_offset=1|performance_schema=0|sql_auto_is_null=0|query_cache_size=0|net_buffer_length=16384|div_precision_increment=4|net_write_timeout=60|net_read_timeout=30|foreign_key_checks=1|unique_checks=1|information_schema_stats_expiry=86400|sql_notes=1|sql_quote_show_create=1|sql_big_selects=1|sql_buffer_result=0|sql_safe_updates=0|sql_log_bin=0|sql_warnings=0|sql_require_primary_key=0|max_execution_time=30000|wait_timeout=0|interactive_timeout=0|read_only=0|super_read_only=0|innodb_read_only=0|warning_count=0|error_count=0|log_bin=0|max_connections=1000|innodb_lock_wait_timeout=50|group_concat_max_len=1024|explicit_defaults_for_timestamp=1|server_id=1";
const READONLY_VARS: &[&str] = &[
    "version",
    "version_comment",
    "version_compile_os",
    "version_compile_machine",
    "license",
    "lower_case_table_names",
    "gtid_mode",
    "gtid_executed",
    "gtid_purged",
    "log_bin",
    "binlog_format",
    "innodb_version",
    "max_connections",
    "hostname",
    "port",
    "server_id",
    "system_time_zone",
    "explicit_defaults_for_timestamp",
    "default_collation_for_utf8mb4",
    "character_set_server",
    "collation_server",
    "character_set_system",
    "character_set_filesystem",
    "warning_count",
    "error_count",
    "performance_schema",
    "read_only",
    "super_read_only",
    "innodb_read_only",
];
const COMPAT_SESSION_HINTS: &[&str] = &[
    "information_schema_stats_expiry",
    "sql_quote_show_create",
    "sql_notes",
    "sql_auto_is_null",
    "sql_big_selects",
    "sql_buffer_result",
    "sql_safe_updates",
    "sql_log_bin",
    "sql_warnings",
    "sql_require_primary_key",
    "net_buffer_length",
    "div_precision_increment",
    "auto_increment_increment",
    "auto_increment_offset",
    "wait_timeout",
    "interactive_timeout",
    "net_read_timeout",
    "net_write_timeout",
    "max_execution_time",
    "character_set_client",
    "character_set_connection",
    "character_set_results",
    "collation_connection",
    "character_set_database",
    "collation_database",
    "default_storage_engine",
    "storage_engine",
    "query_cache_type",
    "query_cache_size",
    "init_connect",
    "last_insert_id",
    "timestamp",
];
const OVERLAY: &str = "version|version_comment|autocommit|transaction_isolation|tx_isolation|sql_mode|time_zone|system_time_zone|max_allowed_packet|character_set_client|character_set_connection|character_set_results|collation_connection|foreign_key_checks|unique_checks|information_schema_stats_expiry|innodb_lock_wait_timeout|group_concat_max_len|gtid_mode|gtid_executed|gtid_purged|innodb_version|max_connections|log_bin|binlog_format|explicit_defaults_for_timestamp|default_collation_for_utf8mb4|character_set_database|collation_database|hostname|port|server_id|sql_require_primary_key";
const LFN: &str =
    "DATABASE|SCHEMA|USER|VERSION|ROW_COUNT|SESSION_USER|SYSTEM_USER|CURRENT_USER|CONNECTION_ID";
const DDL_KW: &[&str] = &["CREATE", "DROP", "ALTER", "TRUNCATE", "RENAME", "ANALYZE"];
const EXT_KW: &[&str] = &["SHOW", "LOCK", "UNLOCK", "DESCRIBE", "DESC", "EXPLAIN"];

fn ci(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}
fn eq_any(w: &str, xs: &[&str]) -> bool {
    xs.iter().any(|&k| k.len() == w.len() && ci(w, k))
}
/// Verify that `s` is a single quote-delimited token whose opening quote closes at the final byte.
fn is_q(s: &str, qs: &[u8]) -> bool {
    let b = s.as_bytes();
    if b.len() < 2 || !qs.contains(&b[0]) || b[0] != b[b.len() - 1] {
        return false;
    }
    let q = b[0];
    let mut i = 1;
    while i < b.len() {
        if b[i] == b'\\' && q != b'`' {
            i += 2;
            if i >= b.len() {
                return false;
            }
        } else if b[i] == q {
            if i + 1 == b.len() {
                return true;
            }
            if b.get(i + 1) == Some(&q) {
                i += 2;
            } else {
                return false;
            }
        } else {
            i += 1;
        }
    }
    false
}
fn kv_find(tbl: &'static str, key: &str) -> Option<&'static str> {
    tbl.split('|')
        .filter_map(|p| p.split_once('='))
        .find(|t| t.0 == key)
        .map(|t| t.1)
}
fn body_after_kw(sql: &str) -> Cow<'_, str> {
    match strip_lead(sql) {
        Cow::Borrowed(s) => {
            let mut b = strip_trail(next_ident(s).1);
            while let Some(r) = b.strip_suffix(';') {
                b = strip_trail(r);
            }
            Cow::Borrowed(strip_comments(b))
        }
        Cow::Owned(s) => {
            let mut b = strip_trail(next_ident(&s).1);
            while let Some(r) = b.strip_suffix(';') {
                b = strip_trail(r);
            }
            Cow::Owned(strip_comments(b).to_string())
        }
    }
}
fn digits6(b: &[u8]) -> usize {
    b.iter().take(6).take_while(|c| c.is_ascii_digit()).count()
}
/// SEC-5: Align conditional comment handling with upstream `simpledb-sql/src/parser.rs`,
/// which executes all `/*!<digits> ... */` blocks regardless of numeric version tag.
fn cond_ver_enabled(b: &[u8]) -> (usize, bool) {
    (digits6(b), true)
}
fn set_tx<T>(sess: bool, cur: &mut T, nxt: &mut Option<T>, v: Option<T>) {
    if let Some(v) = v {
        if sess {
            *cur = v;
        } else {
            *nxt = Some(v);
        }
    }
}
fn datum_mem_bytes(d: &D) -> usize {
    match d {
        D::String(s) | D::Enum(_, s) => s.len(),
        D::Bytes(b) => b.len(),
        D::Jsonb(j) => j.as_bytes().len(),
        _ => 16,
    }
}

#[derive(Debug, Clone)]
pub struct SessionVars {
    pub conn_id: u32,
    pub user_host: String,
    pub ver: String,
    pub max_pkt: usize,
    pub idle: u64,
    pub port: u16,
    pub hostname: String,
    pub database: String,
    pub autocommit: bool,
    pub iso: Iso,
    pub tx_ro: bool,
    pub next_iso: Option<Iso>,
    pub next_ro: Option<bool>,
    pub last_insert_id: u64,
    pub last_affected: i64,
    pub ro_user: bool,
    pub fk_checks: bool,
    pub tz_spec: TimeZoneSpec,
    pub lock_wait_timeout_secs: u64,
    pub group_concat_max_len: u64,
    pub warning_count: u64,
    pub error_count: u64,
    pub bag: HashMap<String, D>,
    pub bag_bytes: usize,
    pub user_var_count: usize,
}

impl Default for SessionVars {
    fn default() -> Self {
        Self {
            conn_id: 0,
            user_host: String::new(),
            ver: String::new(),
            max_pkt: 64 * 1024 * 1024,
            idle: 28_800,
            port: 3306,
            hostname: "localhost".into(),
            database: String::new(),
            autocommit: true,
            iso: Iso::default(),
            tx_ro: false,
            next_iso: None,
            next_ro: None,
            last_insert_id: 0,
            last_affected: 0,
            ro_user: false,
            fk_checks: true,
            tz_spec: TimeZoneSpec::Utc,
            lock_wait_timeout_secs: 50,
            group_concat_max_len: 1024,
            warning_count: 0,
            error_count: 0,
            bag: HashMap::new(),
            bag_bytes: 0,
            user_var_count: 0,
        }
    }
}

pub struct StagedSet {
    pub autocommit: bool,
    pub iso: Iso,
    pub tx_ro: bool,
    pub next_iso: Option<Iso>,
    pub next_ro: Option<bool>,
    pub commit_tx: bool,
    pub sql_mode: Option<String>,
    pub fk_checks: Option<bool>,
    pub time_zone: Option<(String, TimeZoneSpec)>,
    pub innodb_lock_wait_timeout: Option<u64>,
    pub group_concat_max_len: Option<u64>,
    pub pending_user_evals: Vec<(String, String)>,
    pub warnings: Vec<SqlWarning>,
    deltas: Vec<(String, Option<D>)>,
    new_bag_bytes: usize,
    new_user_var_count: usize,
}

impl SessionVars {
    pub fn reset(&mut self, db: &str) {
        self.database = db.into();
        (
            self.autocommit,
            self.iso,
            self.tx_ro,
            self.next_iso,
            self.next_ro,
        ) = (true, Iso::default(), false, None, None);
        (self.last_insert_id, self.last_affected) = (0, 0);
        self.fk_checks = true;
        self.tz_spec = TimeZoneSpec::Utc;
        self.lock_wait_timeout_secs = 50;
        self.group_concat_max_len = 1024;
        self.warning_count = 0;
        self.error_count = 0;
        self.bag.clear();
        self.bag_bytes = 0;
        self.user_var_count = 0;
    }
    pub fn effective_sql_mode(&self) -> &str {
        self.bag
            .get("sql_mode")
            .and_then(D::as_str)
            .unwrap_or(DEFAULT_SQL_MODE)
    }
    pub fn has_no_backslash_escapes(&self) -> bool {
        self.effective_sql_mode()
            .split(',')
            .any(|m| m.trim().eq_ignore_ascii_case("NO_BACKSLASH_ESCAPES"))
    }
    pub fn effective_time_zone_str(&self) -> &str {
        self.bag
            .get("time_zone")
            .and_then(D::as_str)
            .unwrap_or("UTC")
    }
    pub fn max_exec_ms(&self) -> Option<u64> {
        self.bag
            .get("max_execution_time")
            .and_then(D::as_i64)
            .filter(|&v| v > 0)
            .map(|v| v as u64)
    }
    pub(crate) fn get_global_sys_var_norm(&self, k: &str) -> Option<D> {
        Some(match k {
            "version" => D::String(self.ver.clone()),
            "autocommit" => D::Int64(1),
            "transaction_isolation" | "tx_isolation" => D::String(iso_str(Iso::default()).into()),
            "transaction_read_only" | "tx_read_only" => D::Int64(0),
            "max_allowed_packet" => D::Int64(self.max_pkt as i64),
            "read_only" => D::Int64(i64::from(self.ro_user)),
            "hostname" => D::String(self.hostname.clone()),
            "port" => D::Int64(i64::from(self.port)),
            "wait_timeout" | "interactive_timeout" => D::Int64(self.idle as i64),
            _ if let Some(v) = kv_find(DEF_STR, k) => D::String(v.into()),
            _ if let Some(v) = kv_find(DEF_INT, k) => D::Int64(v.parse().unwrap_or(0)),
            "sql_select_limit" => D::UInt64(u64::MAX),
            _ => return None,
        })
    }
    pub(crate) fn get_sys_var_norm(&self, k: &str) -> Option<D> {
        Some(match k {
            "version" => D::String(self.ver.clone()),
            "autocommit" => D::Int64(i64::from(self.autocommit)),
            "transaction_isolation" | "tx_isolation" => D::String(iso_str(self.iso).into()),
            "transaction_read_only" | "tx_read_only" => D::Int64(i64::from(self.tx_ro)),
            "max_allowed_packet" => D::Int64(self.max_pkt as i64),
            "last_insert_id" => D::UInt64(self.last_insert_id),
            "read_only" => D::Int64(i64::from(self.ro_user)),
            "foreign_key_checks" => D::Int64(i64::from(self.fk_checks)),
            "innodb_lock_wait_timeout" => D::Int64(self.lock_wait_timeout_secs as i64),
            "group_concat_max_len" => D::UInt64(self.group_concat_max_len),
            "warning_count" => D::UInt64(self.warning_count),
            "error_count" => D::UInt64(self.error_count),
            "hostname" => D::String(self.hostname.clone()),
            "port" => D::Int64(i64::from(self.port)),
            _ if let Some(v) = self.bag.get(k) => v.clone(),
            "wait_timeout" | "interactive_timeout" => D::Int64(self.idle as i64),
            _ if let Some(v) = kv_find(DEF_STR, k) => D::String(v.into()),
            _ if let Some(v) = kv_find(DEF_INT, k) => D::Int64(v.parse().unwrap_or(0)),
            "sql_select_limit" => D::UInt64(u64::MAX),
            _ => return None,
        })
    }

    pub fn stage_resolved_user_var(
        &self,
        st: &mut StagedSet,
        key: String,
        val: D,
        max_user_vars: usize,
        max_user_vars_bytes: usize,
    ) -> Res<()> {
        stage_bag_put(self, st, key, Some(val), max_user_vars, max_user_vars_bytes)
    }

    pub fn apply_staged(&mut self, st: StagedSet) {
        self.autocommit = st.autocommit;
        self.iso = st.iso;
        self.tx_ro = st.tx_ro;
        self.next_iso = st.next_iso;
        self.next_ro = st.next_ro;
        if let Some(fk) = st.fk_checks {
            self.fk_checks = fk;
        }
        if let Some((_, spec)) = st.time_zone {
            self.tz_spec = spec;
        }
        if let Some(lwt) = st.innodb_lock_wait_timeout {
            self.lock_wait_timeout_secs = lwt;
        }
        if let Some(gc) = st.group_concat_max_len {
            self.group_concat_max_len = gc;
        }
        for (k, v) in st.deltas {
            match v {
                Some(d) => {
                    self.bag.insert(k, d);
                }
                None => {
                    self.bag.remove(&k);
                }
            }
        }
        self.bag_bytes = st.new_bag_bytes;
        self.user_var_count = st.new_user_var_count;
    }

    /// Stage all `SET` mutations into compact deltas (no O(N) bag clone), enforcing user-var limits.
    pub fn stage_set(
        &self,
        sql: &str,
        params: &[D],
        max_user_vars: usize,
        max_user_vars_bytes: usize,
    ) -> Res<StagedSet> {
        let s_cow = body_after_kw(sql);
        let s = s_cow.as_ref();
        let mut out = StagedSet {
            autocommit: self.autocommit,
            iso: self.iso,
            tx_ro: self.tx_ro,
            next_iso: self.next_iso,
            next_ro: self.next_ro,
            commit_tx: false,
            sql_mode: None,
            fk_checks: None,
            time_zone: None,
            innodb_lock_wait_timeout: None,
            group_concat_max_len: None,
            pending_user_evals: Vec::new(),
            warnings: Vec::new(),
            deltas: Vec::new(),
            new_bag_bytes: self.bag_bytes,
            new_user_var_count: self.user_var_count,
        };
        let (w1, r1) = next_tok(s);
        let (w2, r2) = next_tok(r1);
        if ci(w1, "GLOBAL") && ci(w2, "TRANSACTION") {
            return Err(set_global_denied());
        }
        if ci(w1, "TRANSACTION") || (eq_any(w1, &["SESSION", "LOCAL"]) && ci(w2, "TRANSACTION")) {
            let sess = !ci(w1, "TRANSACTION");
            let (iso, ro) = parse_tx_clauses(if sess { r2 } else { r1 })?;
            set_tx(sess, &mut out.iso, &mut out.next_iso, iso);
            set_tx(sess, &mut out.tx_ro, &mut out.next_ro, ro);
            return Ok(out);
        }
        if eq_any(w1, &["NAMES", "CHARSET"]) || (ci(w1, "CHARACTER") && ci(w2, "SET")) {
            let rest = if ci(w1, "CHARACTER") { r2 } else { r1 };
            let (cs_raw, after_cs) = next_quoted_or_ident(rest);
            let cs = unquote(if cs_raw.is_empty() { "utf8mb4" } else { cs_raw }, false)
                .to_ascii_lowercase();
            let ok = eq_any(
                &cs,
                &[
                    "utf8mb4", "utf8", "utf8mb3", "ascii", "latin1", "binary", "gbk", "default",
                ],
            );
            ensure!(ok, E::mysql(1115, "42000", format!("Bad charset '{cs}'")));
            let eff = D::String(if cs == "default" { "utf8mb4" } else { &cs }.into());
            for k in ["client", "connection", "results"] {
                stage_bag_put(
                    self,
                    &mut out,
                    format!("character_set_{k}"),
                    Some(eff.clone()),
                    max_user_vars,
                    max_user_vars_bytes,
                )?;
            }
            let (cw, after_cw) = next_tok(after_cs);
            if ci(w1, "NAMES") && ci(cw, "COLLATE") {
                let (c_raw, _) = next_quoted_or_ident(after_cw);
                if !c_raw.is_empty() {
                    let cname = unquote(c_raw, false);
                    if !cname.eq_ignore_ascii_case("default") {
                        Collation::try_from_name(&cname)
                            .map_err(|e| E::mysql(1273, "HY000", e.to_string()))?;
                    }
                    let v = D::String(if cname.eq_ignore_ascii_case("default") {
                        "utf8mb4_general_ci".into()
                    } else {
                        cname.to_ascii_lowercase()
                    });
                    stage_bag_put(
                        self,
                        &mut out,
                        "collation_connection".into(),
                        Some(v),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
            }
            return Ok(out);
        }
        let parts = if ci(w1, "TIME") && ci(w2, "ZONE") {
            vec![("time_zone", strip_trail(strip_comments(r2)))]
        } else {
            split_top(s, b',')
                .into_iter()
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .map(split_assign)
                .collect::<Res<_>>()?
        };
        let mut ph = 0usize;
        for (lraw, rraw) in parts {
            let (sw, sr) = next_tok(lraw);
            let sc = eq_any(sw, &["SESSION", "GLOBAL", "LOCAL"]) && !strip_comments(sr).is_empty();
            if sc && ci(sw, "GLOBAL") {
                return Err(set_global_denied());
            }
            let (lhs, sess) = if sc {
                (strip_trail(strip_comments(sr)), true)
            } else {
                (strip_trail(strip_comments(lraw)), true)
            };
            let rhs = strip_trail(strip_comments(rraw));
            let def = ci(rhs, "DEFAULT");
            if let Some(u) = lhs.strip_prefix('@').filter(|u| !u.starts_with('@')) {
                let k = format!("@{}", unquote(u, false).to_ascii_lowercase());
                if def {
                    stage_bag_put(
                        self,
                        &mut out,
                        k,
                        Some(D::Null),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                } else if let Some(v) =
                    eval_expr_with_stage(rhs, self, Some(&out), params, &mut ph)?
                {
                    stage_bag_put(
                        self,
                        &mut out,
                        k,
                        Some(v),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                } else {
                    // NEVER silently turn unevaluated SQL expressions like `1 + 2` into raw text!
                    // Mark for upstream `SELECT (<rhs>)` evaluation in `session.rs`.
                    out.pending_user_evals.push((k, rhs.to_owned()));
                }
                continue;
            }
            let (is_global_prefix, key) = parse_var_scope(lhs);
            if is_global_prefix {
                return Err(set_global_denied());
            }
            let val = if def {
                D::Null
            } else if let Some(v) = eval_expr_with_stage(rhs, self, Some(&out), params, &mut ph)? {
                v
            } else if is_bare_sysval_ident(rhs) {
                D::String(unquote(rhs, false))
            } else {
                return Err(E::mysql(
                    1231,
                    "42000",
                    format!("Variable '{key}' can't be set to the value of '{rhs}'"),
                ));
            };
            let sv = || val.to_string_lossy().unwrap_or_default();
            match key.as_str() {
                "max_allowed_packet" => {
                    return Err(E::mysql(
                        1621,
                        "HY000",
                        "Variable 'max_allowed_packet' is a read only variable",
                    ));
                }
                k if READONLY_VARS.contains(&k) => {
                    return Err(E::mysql(
                        1238,
                        "HY000",
                        format!("Variable '{k}' is a read only variable"),
                    ));
                }
                "unique_checks" => {
                    let on = def || to_bool(&val)?;
                    if !on {
                        out.warnings.push(SqlWarning::note(
                            1235,
                            "SET unique_checks = 0 accepted as compatibility no-op; unique constraints remain enforced",
                        ));
                    }
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::Int64(i64::from(on))),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                "autocommit" => {
                    out.autocommit = def || to_bool(&val)?;
                    out.commit_tx |= !self.autocommit && out.autocommit;
                }
                "transaction_isolation" | "tx_isolation" => {
                    let l = if def {
                        Iso::default()
                    } else {
                        parse_iso(&sv())?
                    };
                    set_tx(sess, &mut out.iso, &mut out.next_iso, Some(l));
                }
                "transaction_read_only" | "tx_read_only" => {
                    let r = !def && to_bool(&val)?;
                    set_tx(sess, &mut out.tx_ro, &mut out.next_ro, Some(r));
                }
                "sql_mode" => {
                    let m = if def { DEFAULT_SQL_MODE.into() } else { sv() };
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::String(m.to_ascii_uppercase())),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                    out.sql_mode = Some(m);
                }
                "foreign_key_checks" => {
                    let fk = def || to_bool(&val)?;
                    out.fk_checks = Some(fk);
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::Int64(i64::from(fk))),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                "time_zone" => {
                    let (disp, spec) = if def {
                        ("UTC".to_owned(), TimeZoneSpec::Utc)
                    } else {
                        let raw_tz = sv();
                        let spec = parse_time_zone(&raw_tz)
                            .map_err(|e| E::mysql(1298, "HY000", e.to_string()))?;
                        let disp = if raw_tz.trim().eq_ignore_ascii_case("SYSTEM") {
                            "SYSTEM".to_owned()
                        } else {
                            spec.canonical_name()
                        };
                        (disp, spec)
                    };
                    out.time_zone = Some((disp.clone(), spec));
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::String(disp)),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                "innodb_lock_wait_timeout" => {
                    let secs = if def {
                        50u64
                    } else {
                        let n = val.as_i64().ok_or_else(|| {
                            E::mysql(1232, "42000", "Incorrect argument type to variable 'innodb_lock_wait_timeout'")
                        })?;
                        ensure!(
                            (1..=107_374_182).contains(&n),
                            E::mysql(1231, "42000", format!("Variable 'innodb_lock_wait_timeout' can't be set to {n}"))
                        );
                        n as u64
                    };
                    out.innodb_lock_wait_timeout = Some(secs);
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::Int64(secs as i64)),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                "group_concat_max_len" => {
                    let len = if def {
                        1024u64
                    } else {
                        let n = match &val {
                            D::UInt64(u) => *u,
                            D::Int64(i) if *i >= 0 => *i as u64,
                            _ => val
                                .as_i64()
                                .filter(|&i| i >= 0)
                                .map(|i| i as u64)
                                .ok_or_else(|| {
                                    E::mysql(1232, "42000", "Incorrect argument type to variable 'group_concat_max_len'")
                                })?,
                        };
                        n.max(4)
                    };
                    out.group_concat_max_len = Some(len);
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::UInt64(len)),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                "character_set_results" if def || val.is_null() => {
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::Null),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                "sql_select_limit" => {
                    let n = (!def).then(|| val.as_i64().filter(|&x| x >= 0)).flatten();
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::UInt64(n.map_or(u64::MAX, |x| x as u64))),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                k if COMPAT_SESSION_HINTS.contains(&k) => {
                    if def || val.is_null() {
                        stage_bag_put(
                            self,
                            &mut out,
                            k.to_string(),
                            None,
                            max_user_vars,
                            max_user_vars_bytes,
                        )?;
                    } else if kv_find(DEF_INT, k).is_some() {
                        let b = i64::from(to_bool(&val).unwrap_or(true));
                        stage_bag_put(
                            self,
                            &mut out,
                            key,
                            Some(D::Int64(val.as_i64().unwrap_or(b))),
                            max_user_vars,
                            max_user_vars_bytes,
                        )?;
                    } else {
                        stage_bag_put(
                            self,
                            &mut out,
                            key,
                            Some(D::String(sv())),
                            max_user_vars,
                            max_user_vars_bytes,
                        )?;
                    }
                }
                k => {
                    return Err(E::mysql(
                        1193,
                        "HY000",
                        format!("Unknown system variable '{k}'"),
                    ));
                }
            }
        }
        Ok(out)
    }

    pub fn eval_local_select(&self, sql: &str, ps: &[D]) -> Res<Option<LocalRs>> {
        let proj_cow = body_after_kw(sql);
        let (mut proj, mut empty_lim) = (proj_cow.as_ref(), false);
        // Strip trailing `LIMIT n`, `LIMIT n OFFSET m`, or MySQL `LIMIT offset, count`.
        if let Some((a, tail)) = proj.rsplit_once(char::is_whitespace) {
            if let Ok(k) = tail.parse::<u64>() {
                let a_tr = a.trim_end();
                if let Some((b, kw)) = a_tr.rsplit_once(char::is_whitespace) {
                    if ci(kw, "LIMIT") {
                        (proj, empty_lim) = (strip_trail(b), k == 0);
                    } else if ci(kw, "OFFSET")
                        && let Some((c, cnt_s)) = b.trim_end().rsplit_once(char::is_whitespace)
                        && let Ok(cnt) = cnt_s.parse::<u64>()
                        && let Some((d, lkw)) = c.trim_end().rsplit_once(char::is_whitespace)
                        && ci(lkw, "LIMIT")
                    {
                        (proj, empty_lim) = (strip_trail(d), cnt == 0 || k > 0);
                    } else if let Some(off_s) = kw.strip_suffix(',')
                        && let Ok(off) = off_s.parse::<u64>()
                        && let Some((d, lkw)) = b.trim_end().rsplit_once(char::is_whitespace)
                        && ci(lkw, "LIMIT")
                    {
                        (proj, empty_lim) = (strip_trail(d), k == 0 || off > 0);
                    }
                }
            } else if let Some((off_s, cnt_s)) = tail.split_once(',')
                && let (Ok(off), Ok(cnt)) = (off_s.parse::<u64>(), cnt_s.parse::<u64>())
                && let Some((d, lkw)) = a.trim_end().rsplit_once(char::is_whitespace)
                && ci(lkw, "LIMIT")
            {
                (proj, empty_lim) = (strip_trail(d), cnt == 0 || off > 0);
            }
        }
        // Strip trailing `FROM DUAL` if present at top level.
        if let Some(before_dual) = strip_trailing_from_dual(proj) {
            proj = before_dual;
        }
        let (mut meta, mut row, mut has_proxy, mut ph) = (vec![], vec![], false, 0);
        for item in split_top(proj, b',') {
            let t = strip_trail(strip_comments(item));
            if t.is_empty() {
                return Ok(None);
            }
            let (es, alias) = split_alias(t);
            let e = strip_trail(strip_comments(es));
            let Some(v) = eval_expr_with_stage(e, self, None, ps, &mut ph)? else {
                return Ok(None);
            };
            has_proxy |= e.starts_with('@') || e.contains('(') || ci(e, "CURRENT_USER");
            let name = alias.unwrap_or_else(|| e.into());
            meta.push(ColumnMeta::simple(name, ""));
            row.push(v);
        }
        let rows = if empty_lim { vec![] } else { vec![row] };
        Ok(has_proxy.then_some((meta, rows)))
    }

    /// Derive column metadata for `COM_STMT_PREPARE` on local-only `SELECT` statements.
    pub fn describe_local_select_cols(&self, sql: &str) -> Vec<ColumnMeta> {
        let proj_cow = body_after_kw(sql);
        let mut proj = proj_cow.as_ref();
        if let Some(before_dual) = strip_trailing_from_dual(proj) {
            proj = before_dual;
        }
        let mut cols = Vec::new();
        for item in split_top(proj, b',') {
            let t = strip_trail(strip_comments(item));
            if t.is_empty() {
                continue;
            }
            let (es, alias) = split_alias(t);
            let e = strip_trail(strip_comments(es));
            let name = alias.unwrap_or_else(|| e.into());
            cols.push(ColumnMeta::simple(name, "VARCHAR"));
        }
        cols
    }

    /// Substitute proxy-managed `@@sysvar` and `@user_var` references in SQL queries that fall
    /// through to upstream (e.g., `SELECT @@autocommit, NOW()`, `SELECT @x + 1`,
    /// `WHERE id = @x`, `EXECUTE s USING @p5`), and strip standalone `FROM DUAL`.
    /// Never rewrites statements containing `:=` or `INTO @` so upstream variable assignment
    /// semantics remain untouched.
    pub fn rewrite_proxy_vars_in_sql(&self, sql: &str) -> Res<Option<String>> {
        let b = sql.as_bytes();
        // Skip rewrite if SQL uses `:=` or `INTO @` (upstream variable assignment).
        if has_unquoted_colon_eq_or_into_var(sql) {
            return Ok(None);
        }
        let mut out = String::with_capacity(sql.len() + 32);
        let (mut i, mut last, mut changed, mut tok) = (0usize, 0usize, false, false);
        while i < b.len() {
            if matches!(b[i], b'\'' | b'"' | b'`' | b'#' | b'-' | b'/') {
                let n = skip_non_code(b, i, &mut tok);
                if n > i {
                    i = n;
                    continue;
                }
            }
            if b[i] == b'@' {
                let prev_is_ident = i > 0
                    && (b[i - 1].is_ascii_alphanumeric()
                        || matches!(b[i - 1], b'_' | b'\'' | b'"' | b'`'));
                if !prev_is_ident {
                    if b.get(i + 1) == Some(&b'@') {
                        let st = i;
                        let mut j = i + 2;
                        while j < b.len()
                            && (b[j].is_ascii_alphanumeric() || matches!(b[j], b'_' | b'.' | b'`'))
                        {
                            j += 1;
                        }
                        if j > st + 2 {
                            let raw_var = &sql[st..j];
                            let (is_global, k) = parse_var_scope(raw_var);
                            if !k.is_empty()
                                && k.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                            {
                                let val = if is_global {
                                    self.get_global_sys_var_norm(&k)
                                } else {
                                    self.get_sys_var_norm(&k)
                                }
                                .ok_or_else(|| {
                                    E::mysql(1193, "HY000", format!("Unknown system variable '{k}'"))
                                })?;
                                out.push_str(&sql[last..st]);
                                out.push_str(&datum_to_sql_literal(&val));
                                last = j;
                                i = j;
                                changed = true;
                                continue;
                            }
                        }
                    } else {
                        let st = i;
                        let mut j = i + 1;
                        if j < b.len() && matches!(b[j], b'`' | b'\'' | b'"') {
                            let mut d = false;
                            j = skip_non_code(b, j, &mut d);
                        } else {
                            while j < b.len()
                                && (b[j].is_ascii_alphanumeric() || matches!(b[j], b'_' | b'.' | b'$'))
                            {
                                j += 1;
                            }
                        }
                        if j > st + 1 {
                            let k = format!("@{}", unquote(&sql[st + 1..j], false).to_ascii_lowercase());
                            if let Some(val) = self.bag.get(&k) {
                                out.push_str(&sql[last..st]);
                                out.push_str(&datum_to_sql_literal(val));
                                last = j;
                                i = j;
                                changed = true;
                                continue;
                            }
                        }
                    }
                }
            }
            i += 1;
        }
        if !changed {
            return Ok(None);
        }
        out.push_str(&sql[last..]);
        Ok(Some(out))
    }

    pub fn overlay_show_variables(
        &self,
        rows: &mut Vec<Vec<D>>,
        like: Option<&str>,
        has_where: bool,
    ) {
        for key in OVERLAY.split('|') {
            if like.is_some_and(|p| !sql_like_ci(key, p)) {
                continue;
            }
            let val = if key == "autocommit" {
                if self.autocommit { "ON" } else { "OFF" }.into()
            } else {
                self.get_sys_var_norm(key)
                    .and_then(|d| d.to_string_lossy())
                    .unwrap_or_default()
            };
            let is_k = |r: &&mut Vec<D>| r.first().and_then(D::as_str).is_some_and(|k| ci(k, key));
            if let Some(r) = rows.iter_mut().find(is_k) {
                if r.len() >= 2 {
                    r[1] = D::String(val);
                }
            } else if !has_where {
                rows.push(vec![D::String(key.into()), D::String(val)]);
            }
        }
    }
}

fn stage_bag_put(
    base: &SessionVars,
    st: &mut StagedSet,
    key: String,
    val: Option<D>,
    max_user_vars: usize,
    max_user_vars_bytes: usize,
) -> Res<()> {
    let is_user = key.starts_with('@');
    let prev = st
        .deltas
        .iter()
        .rev()
        .find(|(k, _)| k == &key)
        .map(|(_, v)| v.as_ref())
        .unwrap_or_else(|| base.bag.get(&key));
    let old_bytes = prev.map_or(0, |d| key.len() + datum_mem_bytes(d));
    let new_bytes = val.as_ref().map_or(0, |d| key.len() + datum_mem_bytes(d));
    let next_bytes = st
        .new_bag_bytes
        .saturating_sub(old_bytes)
        .saturating_add(new_bytes);
    let next_uvar_cnt = match (is_user, prev.is_some(), val.is_some()) {
        (true, false, true) => st.new_user_var_count + 1,
        (true, true, false) => st.new_user_var_count.saturating_sub(1),
        _ => st.new_user_var_count,
    };
    if is_user && val.is_some() {
        ensure!(
            next_uvar_cnt <= max_user_vars,
            E::mysql(1105, "HY000", "max user variables per connection exceeded")
        );
        ensure!(
            next_bytes <= max_user_vars_bytes,
            E::mysql(1105, "HY000", "max user variable memory exceeded")
        );
    }
    st.new_bag_bytes = next_bytes;
    st.new_user_var_count = next_uvar_cnt;
    st.deltas.push((key, val));
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyAction {
    Empty,
    TxBegin,
    TxEnd(bool, bool),
    UseDb,
    Set,
    LocalSelect,
    ShowWarnings(bool),
    ShowCount(bool),
    ShowVars(bool),
    LockTables,
    UnlockTables,
    LoadDataLocal,
    Kill(u32, bool),
    Upstream { f: u8 },
}
use ProxyAction as A;

fn split_assign(p: &str) -> Res<(&str, &str)> {
    let mut eq = None;
    scan_top(p, |i, c| {
        if c == b'=' || (c == b':' && p.as_bytes().get(i + 1) == Some(&b'=')) {
            eq = Some((&p[..i], &p[i + 1 + usize::from(c == b':')..]));
            return true;
        }
        false
    });
    eq.ok_or_else(|| E::syntax(format!("invalid SET: '{p}'")))
}

/// Check whether `seg` starts (outside leading comments/quotes) with `CREATE [DEFINER=...] TRIGGER`
/// and contains the token sequence `FOR EACH ROW` followed by `BEGIN`.
fn is_create_trigger_begin(seg: &str) -> bool {
    let lead = strip_lead(seg);
    let (w1, mut r) = next_tok(&lead);
    if !ci(w1, "CREATE") {
        return false;
    }
    // Allow optional `DEFINER = user@host` before `TRIGGER`.
    let (w, nr) = next_tok(r);
    if ci(w, "DEFINER") {
        // Advance to `TRIGGER` token outside quotes/comments.
        let mut found_trig = false;
        let b = nr.as_bytes();
        let (mut i, mut d) = (0, false);
        while i < b.len() {
            if matches!(b[i], b'\'' | b'"' | b'`' | b'#' | b'-' | b'/') {
                let n = skip_non_code(b, i, &mut d);
                if n > i {
                    i = n;
                    continue;
                }
            }
            if b[i].is_ascii_alphabetic() || b[i] == b'_' {
                let st = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                if b[st..i].eq_ignore_ascii_case(b"TRIGGER") {
                    r = &nr[i..];
                    found_trig = true;
                    break;
                }
                continue;
            }
            i += 1;
        }
        if !found_trig {
            return false;
        }
    } else if ci(w, "TRIGGER") {
        r = nr;
    } else {
        return false;
    }
    // Scan tokens outside quotes/comments for `FOR`, `EACH`, `ROW`, then `BEGIN`.
    let b = r.as_bytes();
    let (mut i, mut d, mut stage) = (0, false, 0u8);
    while i < b.len() {
        if matches!(b[i], b'\'' | b'"' | b'`' | b'#' | b'-' | b'/') {
            let n = skip_non_code(b, i, &mut d);
            if n > i {
                i = n;
                continue;
            }
        }
        if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            let st = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            let tok = &b[st..i];
            match stage {
                0 if tok.eq_ignore_ascii_case(b"FOR") => stage = 1,
                1 if tok.eq_ignore_ascii_case(b"EACH") => stage = 2,
                2 if tok.eq_ignore_ascii_case(b"ROW") => stage = 3,
                1 | 2 => stage = u8::from(tok.eq_ignore_ascii_case(b"FOR")),
                3 if tok.eq_ignore_ascii_case(b"BEGIN") => return true,
                _ => {}
            }
            continue;
        }
        i += 1;
    }
    false
}

/// Update compound-statement nesting depth inside a trigger body (`BEGIN`/`IF`/`CASE`/`LOOP`/`WHILE`/`REPEAT` vs `END`).
fn trigger_depth_delta(seg: &str) -> i32 {
    let b = seg.as_bytes();
    let (mut i, mut d, mut delta, mut after_end) = (0, false, 0i32, false);
    while i < b.len() {
        if matches!(b[i], b'\'' | b'"' | b'`' | b'#' | b'-' | b'/') {
            let n = skip_non_code(b, i, &mut d);
            if n > i {
                i = n;
                continue;
            }
        }
        if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            let st = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            let tok = &b[st..i];
            if after_end {
                after_end = false;
                if tok.eq_ignore_ascii_case(b"IF")
                    || tok.eq_ignore_ascii_case(b"CASE")
                    || tok.eq_ignore_ascii_case(b"LOOP")
                    || tok.eq_ignore_ascii_case(b"WHILE")
                    || tok.eq_ignore_ascii_case(b"REPEAT")
                {
                    continue;
                }
            }
            if tok.eq_ignore_ascii_case(b"IF") {
                // Scalar `IF(cond, a, b)` and `IF [NOT] EXISTS` are NOT compound `IF ... THEN ... END IF` blocks.
                let after_ws = strip_comments(&seg[i..]);
                let (nxt, _) = next_tok(after_ws);
                if after_ws.starts_with('(') || ci(nxt, "EXISTS") || ci(nxt, "NOT") {
                    continue;
                }
                delta += 1;
            } else if tok.eq_ignore_ascii_case(b"BEGIN")
                || tok.eq_ignore_ascii_case(b"CASE")
                || tok.eq_ignore_ascii_case(b"LOOP")
                || tok.eq_ignore_ascii_case(b"WHILE")
                || tok.eq_ignore_ascii_case(b"REPEAT")
            {
                delta += 1;
            } else if tok.eq_ignore_ascii_case(b"END") {
                delta -= 1;
                after_end = true;
            }
            continue;
        }
        i += 1;
    }
    delta
}

pub fn split_sql_statements(sql: &str) -> Vec<&str> {
    let (b, mut out, mut i, mut st, mut tok, mut trig_depth, mut sub_st) =
        (sql.as_bytes(), vec![], 0, 0, false, 0i32, 0usize);
    while i < b.len() {
        let n = skip_non_code(b, i, &mut tok);
        if n > i {
            i = n;
            continue;
        }
        match b[i] {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'*' if b.get(i + 1) == Some(&b'/') => i += 2,
            b';' => {
                let seg = sql[st..i].trim();
                let piece = &sql[sub_st..i];
                i += 1;
                sub_st = i;
                if !tok {
                    st = i;
                    continue;
                }
                if trig_depth == 0 {
                    if is_create_trigger_begin(seg) {
                        trig_depth = trigger_depth_delta(piece);
                        if trig_depth > 0 {
                            continue;
                        }
                        trig_depth = 0;
                    }
                } else {
                    trig_depth += trigger_depth_delta(piece);
                    if trig_depth > 0 {
                        continue;
                    }
                    trig_depth = 0;
                }
                if !seg.is_empty() {
                    out.push(seg);
                }
                (st, tok) = (i, false);
            }
            _ => (tok, i) = (true, i + 1),
        }
    }
    if tok && !sql[st..].trim().is_empty() {
        out.push(sql[st..].trim());
    }
    out
}

pub fn count_placeholders(sql: &str) -> usize {
    let (b, mut i, mut cnt, mut d) = (sql.as_bytes(), 0, 0, false);
    while i < b.len() {
        let n = skip_non_code(b, i, &mut d);
        if n > i {
            i = n;
        } else {
            cnt += usize::from(b[i] == b'?');
            i += 1;
        }
    }
    cnt
}

#[inline]
fn has_session_fn_hint(s: &str) -> bool {
    let b = s.as_bytes();
    b.windows(5).any(|w| w.eq_ignore_ascii_case(b"_lock"))
        || b.windows(14)
            .any(|w| w.eq_ignore_ascii_case(b"last_insert_id"))
}

#[inline]
pub(crate) fn has_last_insert_id_hint(s: &str) -> bool {
    s.as_bytes()
        .windows(14)
        .any(|w| w.eq_ignore_ascii_case(b"last_insert_id"))
}

/// Returns `true` if a `SELECT` statement contains locking reads, writes, or `LAST_INSERT_ID(arg)`.
pub(crate) fn is_select_write(raw_sql: &str) -> bool {
    let lead = strip_lead(raw_sql);
    let (_, after) = next_ident(&lead);
    scan_select(after, false).3
}

/// Ultra-fast zero-alloc SQL classifier (>100x faster than AST parsing on OLTP hot paths).
#[inline]
pub fn classify_statement(raw_sql: &str) -> Res<A> {
    let b = raw_sql.as_bytes();
    if b.is_empty() {
        return Ok(A::Empty);
    }
    let s_cow = if b[0].is_ascii_alphabetic() {
        Cow::Borrowed(raw_sql)
    } else {
        strip_lead(raw_sql)
    };
    let s = s_cow.as_ref();
    if s.is_empty() {
        return Ok(A::Empty);
    }
    if s.as_bytes()[0] == b'(' {
        let (_, _, sess, wr) = scan_select(s, false);
        let sess = sess || has_last_insert_id_hint(s);
        return Ok(A::Upstream {
            f: UP_TX | (u8::from(!wr && !sess) * UP_RO) | (u8::from(sess) * UP_SESS),
        });
    }
    let (kw, after) = next_ident(s);
    let sfn =
        |x: &str| has_session_fn_hint(x) && (scan_select(x, false).2 || has_last_insert_id_hint(x));
    let up = |f| Ok(A::Upstream { f });
    match (kw.len(), kw.as_bytes().first().copied().unwrap_or(0) | 0x20) {
        (6, b's') if ci(kw, "SELECT") => {
            let (from, proxy, sess, wr) = scan_select(after, false);
            if !from && proxy && !sess {
                return Ok(A::LocalSelect);
            }
            let sess = sess || has_last_insert_id_hint(after);
            up(UP_TX | (u8::from(!wr && !sess) * UP_RO) | (u8::from(sess) * UP_SESS))
        }
        (5, b'b') if ci(kw, "BEGIN") => Ok(A::TxBegin),
        (6, b'c') if ci(kw, "COMMIT") => Ok(parse_tx_end(true, after)),
        (8, b'r') if ci(kw, "ROLLBACK") => Ok(parse_tx_end(false, after)),
        (4..=6, b'w' | b't' | b'v') if eq_any(kw, &["WITH", "TABLE", "VALUES"]) => {
            let (_, _, sess, wr) = scan_select(after, ci(kw, "WITH"));
            let sess = sess || has_last_insert_id_hint(after);
            up(UP_TX | (u8::from(!wr && !sess) * UP_RO) | (u8::from(sess) * UP_SESS))
        }
        (4..=8, b'c' | b'd' | b'a' | b't' | b'r') if eq_any(kw, DDL_KW) => {
            up(ddl_flags(kw, after))
        }
        (4, b'l') if ci(kw, "LOCK") => Ok(A::LockTables),
        (6, b'u') if ci(kw, "UNLOCK") => Ok(A::UnlockTables),
        (4, b'l') if ci(kw, "LOAD") => classify_load_data(after),
        (4, b'k') if ci(kw, "KILL") => Ok(classify_kill(after)),
        (4 | 7 | 8, b'd' | b'e') if eq_any(kw, &["DESCRIBE", "DESC", "EXPLAIN"]) => {
            if ci(kw, "EXPLAIN") {
                let (t1, r1) = next_tok(after);
                if ci(t1, "ANALYZE") {
                    let (t2, r2) = next_tok(r1);
                    if eq_any(t2, DDL_KW) {
                        up(ddl_flags(t2, r2))
                    } else {
                        up(UP_TX)
                    }
                } else {
                    up(UP_RO)
                }
            } else {
                up(UP_RO)
            }
        }
        (7 | 9, b's' | b'r') if eq_any(kw, &["SAVEPOINT", "RELEASE"]) => up(UP_TX | UP_NO_BATCH),
        (7 | 10, b'p' | b'e' | b'd') if eq_any(kw, &["PREPARE", "EXECUTE", "DEALLOCATE"]) => {
            up(UP_TX | UP_SESS | UP_NO_BATCH)
        }
        (5, b's') if ci(kw, "START") && ci(next_tok(after).0, "TRANSACTION") => Ok(A::TxBegin),
        (3, b'u') if ci(kw, "USE") => Ok(A::UseDb),
        (4, b's') if ci(kw, "SHOW") => Ok(classify_show(after)),
        (3, b's') if ci(kw, "SET") => Ok(A::Set),
        _ => up(UP_TX | (u8::from(sfn(after)) * UP_SESS)),
    }
}

pub fn validate_prepared_sql(sql: &str) -> Res<A> {
    let act = classify_statement(sql)?;
    let s = strip_lead(sql);
    if matches!(act, A::Upstream { .. }) {
        // Normalize `UPDATE IGNORE` / `DELETE IGNORE` before stock `MySqlDialect` parse.
        let (w1, rest) = next_ident(&s);
        let (w2, after_w2) = next_tok(rest);
        let parse_src: Cow<'_, str> = if eq_any(w1, &["UPDATE", "DELETE"]) && ci(w2, "IGNORE") {
            Cow::Owned(format!("{w1} {after_w2}"))
        } else {
            Cow::Borrowed(&s)
        };
        match Parser::parse_sql(&MySqlDialect {}, &parse_src) {
            Ok(stmts) => {
                ensure!(stmts.len() == 1, E::syntax("PREPARE expects 1 stmt"));
            }
            Err(err) => {
                let u = rest.to_ascii_uppercase();
                let ex_ddl = "TRIGGER|INDEX|INVERTED|VECTOR|PARTITION|GLOBAL|DROP CHECK"
                    .split('|')
                    .any(|k| u.contains(k))
                    || (ci(w1, "ALTER")
                        && "COMMENT|ENGINE|CHARSET|CHARACTER|COLLATE|ROW_FORMAT|DISABLE|ENABLE|CONVERT|FORCE"
                            .split('|')
                            .any(|k| u.contains(k)));
                let ex_expr = u.contains("MEMBER OF")
                    || u.contains("FILTER")
                    || u.contains(" MOD ")
                    || u.contains("BINARY ")
                    || rest.contains('!');
                let as_of = ci(w1, "SELECT") && u.contains("AS OF");
                let ok = (eq_any(w1, &DDL_KW[..5]) && ex_ddl)
                    || eq_any(w1, EXT_KW)
                    || as_of
                    || (eq_any(
                        w1,
                        &["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "REPLACE"],
                    ) && ex_expr);
                ensure!(ok, E::syntax(err.to_string()));
            }
        }
    }
    Ok(act)
}

fn show_vars_rest(s: &str) -> Option<&str> {
    let (mut w, mut r) = next_tok(s);
    if eq_any(w, &["SESSION", "GLOBAL", "LOCAL"]) {
        (w, r) = next_tok(r);
    }
    ci(w, "VARIABLES").then_some(r)
}
fn classify_show(after: &str) -> A {
    let (w2, r2) = next_tok(after);
    if eq_any(w2, &["WARNINGS", "ERRORS"]) {
        return A::ShowWarnings(ci(w2, "ERRORS"));
    }
    let parens = strip_comments(r2)
        .strip_prefix('(')
        .and_then(|s| s.split_once(')'));
    if ci(w2, "COUNT")
        && let Some((a, t)) = parens
        && a.trim() == "*"
    {
        let w3 = next_tok(t).0;
        if eq_any(w3, &["WARNINGS", "ERRORS"]) {
            return A::ShowCount(ci(w3, "ERRORS"));
        }
    }
    if let Some(r) = show_vars_rest(after) {
        let w = next_tok(r).0;
        if w.is_empty() || ci(w, "LIKE") || ci(w, "WHERE") {
            return A::ShowVars(ci(w, "WHERE"));
        }
    }
    A::Upstream { f: UP_RO }
}
pub fn parse_show_vars_like(sql: &str, params: &[D]) -> Option<String> {
    let body = body_after_kw(sql);
    let (wl, rl) = next_tok(show_vars_rest(&body)?);
    let t = strip_trail(strip_comments(rl));
    if !ci(wl, "LIKE") {
        return None;
    }
    if t == "?" {
        params.first().and_then(D::to_string_lossy)
    } else {
        is_q(t, b"'\"").then(|| unquote_like(t))
    }
}
pub fn parse_tx_begin(sql: &str) -> Res<(Option<Iso>, Option<bool>)> {
    let (iso, ro, _) = parse_tx_begin_ex(sql)?;
    Ok((iso, ro))
}
pub fn parse_tx_begin_ex(sql: &str) -> Res<(Option<Iso>, Option<bool>, bool)> {
    let lead = strip_lead(sql);
    let (w1, r1) = next_tok(&lead);
    if ci(w1, "START") {
        parse_tx_clauses_ex(next_tok(r1).1)
    } else {
        Ok((None, None, false))
    }
}
pub fn parse_use(sql: &str) -> Res<String> {
    let body = body_after_kw(sql);
    let mut s = body.as_ref();
    let (w, r) = next_tok(s);
    if eq_any(w, &["DATABASE", "SCHEMA"]) && !strip_comments(r).is_empty() {
        s = strip_trail(strip_comments(r));
    }
    let ok = !s.is_empty();
    ensure!(ok, E::mysql(1049, "42000", "Unknown database ''"));
    let db = if matches!(s.as_bytes()[0], b'`' | b'"') {
        ensure!(is_q(s, b"`\""), E::syntax("unterminated USE"));
        unquote(s, false)
    } else {
        ensure!(
            !s.contains(char::is_whitespace),
            E::syntax("unexpected token in USE")
        );
        s.into()
    };
    let clean = !db.is_empty() && !db.bytes().any(|b| b < 0x20 || b == 0x7F);
    ensure!(clean, E::mysql(1049, "42000", "Invalid database name"));
    Ok(db)
}

/// Return whether `s` is wrapped by a single balanced pair of outer `(...)`.
fn is_wrapped_parens(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 2 || b[0] != b'(' || b[b.len() - 1] != b')' {
        return false;
    }
    let (mut i, mut depth, mut tok) = (0usize, 0usize, false);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => i = skip_non_code(b, i, &mut tok),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
                if depth == 0 && i < b.len() {
                    return false;
                }
            }
            _ => i += 1,
        }
    }
    depth == 0
}

/// Single-pass O(N) quote-aware unwrapping of balanced outer parentheses.
fn unwrap_outer_parens(mut s: &str) -> &str {
    for _ in 0..64 {
        if !is_wrapped_parens(s) {
            break;
        }
        s = s[1..s.len() - 1].trim();
    }
    s
}

fn ddl_flags(kw: &str, after: &str) -> u8 {
    if eq_any(kw, &["CREATE", "DROP"]) && ci(next_tok(after).0, "TEMPORARY") {
        UP_DDL | UP_SESS
    } else {
        UP_DDL | UP_COMMIT
    }
}

fn iso_str(iso: Iso) -> &'static str {
    match iso {
        Iso::ReadCommitted => "READ-COMMITTED",
        Iso::RepeatableRead => "REPEATABLE-READ",
        Iso::StrictSnapshot => "SERIALIZABLE",
    }
}

fn eval_expr_with_stage(
    raw: &str,
    v: &SessionVars,
    staged: Option<&StagedSet>,
    params: &[D],
    ph: &mut usize,
) -> Res<Option<D>> {
    eval_expr_inner(raw, v, staged, params, ph, 0)
}

fn eval_expr_inner(
    raw: &str,
    v: &SessionVars,
    staged: Option<&StagedSet>,
    params: &[D],
    ph: &mut usize,
    depth: u8,
) -> Res<Option<D>> {
    if depth > 16 {
        return Ok(None);
    }
    let s = unwrap_outer_parens(raw.trim());
    if s == "?" {
        *ph += 1;
        return Ok(Some(params.get(*ph - 1).cloned().unwrap_or(D::Null)));
    }
    if is_q(s, b"'\"") {
        return Ok(Some(D::String(unquote(s, true))));
    }
    // Evaluate `CONCAT(a, b, ...)` (used by Rails/ActiveRecord `SET sql_mode = CONCAT(@@sql_mode, ...)`).
    if s.len() >= 8
        && s.as_bytes()[..6].eq_ignore_ascii_case(b"CONCAT")
        && let rest = s[6..].trim_start()
        && is_wrapped_parens(rest)
    {
        let inner = &rest[1..rest.len() - 1];
        let mut out = String::new();
        let mut saw_null = false;
        let parts = split_top(inner, b',');
        if !parts.is_empty() {
            for part in parts {
                let Some(val) = eval_expr_inner(part, v, staged, params, ph, depth + 1)? else {
                    return Ok(None);
                };
                if val.is_null() {
                    saw_null = true;
                } else if !saw_null {
                    out.push_str(&val.to_string_lossy().unwrap_or_default());
                }
            }
            return Ok(Some(if saw_null { D::Null } else { D::String(out) }));
        }
    }
    // Evaluate `REPLACE(str, from, to)` (used by Laravel/WordPress/Django `SET sql_mode = REPLACE(@@sql_mode, ...)`).
    if s.len() >= 9
        && s.as_bytes()[..7].eq_ignore_ascii_case(b"REPLACE")
        && let rest = s[7..].trim_start()
        && is_wrapped_parens(rest)
    {
        let inner = &rest[1..rest.len() - 1];
        let parts = split_top(inner, b',');
        if parts.len() == 3 {
            let Some(v0) = eval_expr_inner(parts[0], v, staged, params, ph, depth + 1)? else {
                return Ok(None);
            };
            let Some(v1) = eval_expr_inner(parts[1], v, staged, params, ph, depth + 1)? else {
                return Ok(None);
            };
            let Some(v2) = eval_expr_inner(parts[2], v, staged, params, ph, depth + 1)? else {
                return Ok(None);
            };
            if v0.is_null() || v1.is_null() || v2.is_null() {
                return Ok(Some(D::Null));
            }
            let (s0, s1, s2) = (
                v0.to_string_lossy().unwrap_or_default(),
                v1.to_string_lossy().unwrap_or_default(),
                v2.to_string_lossy().unwrap_or_default(),
            );
            let res = if s1.is_empty() { s0 } else { s0.replace(&s1, &s2) };
            return Ok(Some(D::String(res)));
        }
    }
    // Evaluate `TRIM(x)` / `TRIM([BOTH|LEADING|TRAILING] [pat] FROM x)`.
    if s.len() >= 6
        && s.as_bytes()[..4].eq_ignore_ascii_case(b"TRIM")
        && let rest = s[4..].trim_start()
        && is_wrapped_parens(rest)
    {
        let inner = rest[1..rest.len() - 1].trim();
        let (mode, pat_expr, src_expr) = parse_trim_args(inner);
        let Some(src) = eval_expr_inner(src_expr, v, staged, params, ph, depth + 1)? else {
            return Ok(None);
        };
        let pat = match pat_expr {
            Some(pe) => {
                let Some(pv) = eval_expr_inner(pe, v, staged, params, ph, depth + 1)? else {
                    return Ok(None);
                };
                if pv.is_null() {
                    return Ok(Some(D::Null));
                }
                pv.to_string_lossy().unwrap_or_default()
            }
            None => " ".to_owned(),
        };
        if src.is_null() {
            return Ok(Some(D::Null));
        }
        let s0 = src.to_string_lossy().unwrap_or_default();
        let mut cur = s0.as_str();
        if !pat.is_empty() {
            if matches!(mode, 0 | 1) {
                while let Some(r) = cur.strip_prefix(&pat) {
                    cur = r;
                }
            }
            if matches!(mode, 0 | 2) {
                while let Some(r) = cur.strip_suffix(&pat) {
                    cur = r;
                }
            }
        }
        return Ok(Some(D::String(cur.to_owned())));
    }
    if let Some(rest) = s.strip_prefix('@') {
        if let Some(sys) = rest.strip_prefix('@') {
            let (is_global, k) = parse_var_scope(sys);
            if k.is_empty() || !k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Ok(None);
            }
            if is_global {
                if let Some(val) = v.get_global_sys_var_norm(&k) {
                    return Ok(Some(val));
                }
            } else if let Some(st) = staged {
                if let Some(val) = get_staged_sys_var(v, st, &k) {
                    return Ok(Some(val));
                }
            } else if let Some(val) = v.get_sys_var_norm(&k) {
                return Ok(Some(val));
            }
            return Err(E::mysql(
                1193,
                "HY000",
                format!("Unknown system variable '{k}'"),
            ));
        }
        let valid_uvar = !rest.is_empty()
            && (is_q(rest, b"`\"'")
                || rest
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'$')));
        if !valid_uvar {
            return Ok(None);
        }
        let k = format!("@{}", unquote(rest, false).to_ascii_lowercase());
        if let Some(st) = staged
            && let Some((_, dv)) = st.deltas.iter().rev().find(|(dk, _)| dk == &k)
        {
            return Ok(Some(dv.clone().unwrap_or(D::Null)));
        }
        return Ok(Some(v.bag.get(&k).cloned().unwrap_or(D::Null)));
    }
    if let Ok(n) = s.parse() {
        return Ok(Some(D::Int64(n)));
    }
    if let Ok(n) = s.parse() {
        return Ok(Some(D::UInt64(n)));
    }
    if let Ok(f) = s.parse::<f64>()
        && f.is_finite()
    {
        return Ok(Some(D::Float64(f)));
    }
    let k = s.replace(char::is_whitespace, "").to_ascii_uppercase();
    Ok(Some(match k.as_str() {
        "NULL" => D::Null,
        "TRUE" => D::Bool(true),
        "FALSE" => D::Bool(false),
        "DATABASE()" | "SCHEMA()" if v.database.is_empty() => D::Null,
        "DATABASE()" | "SCHEMA()" => D::String(v.database.clone()),
        "USER()" | "SESSION_USER()" | "SYSTEM_USER()" | "CURRENT_USER()" | "CURRENT_USER" => {
            D::String(v.user_host.clone())
        }
        "CONNECTION_ID()" => D::UInt64(u64::from(v.conn_id)),
        "LAST_INSERT_ID()" => D::UInt64(v.last_insert_id),
        "ROW_COUNT()" => D::Int64(v.last_affected),
        "VERSION()" => D::String(v.ver.clone()),
        _ => return Ok(None),
    }))
}

fn get_staged_sys_var(base: &SessionVars, st: &StagedSet, k: &str) -> Option<D> {
    match k {
        "autocommit" => Some(D::Int64(i64::from(st.autocommit))),
        "transaction_isolation" | "tx_isolation" => Some(D::String(iso_str(st.iso).into())),
        "transaction_read_only" | "tx_read_only" => Some(D::Int64(i64::from(st.tx_ro))),
        "foreign_key_checks" => Some(D::Int64(i64::from(st.fk_checks.unwrap_or(base.fk_checks)))),
        "innodb_lock_wait_timeout" => Some(D::Int64(
            st.innodb_lock_wait_timeout
                .unwrap_or(base.lock_wait_timeout_secs) as i64,
        )),
        "group_concat_max_len" => Some(D::UInt64(
            st.group_concat_max_len.unwrap_or(base.group_concat_max_len),
        )),
        _ => {
            if let Some((_, v)) = st.deltas.iter().rev().find(|(dk, _)| dk == k) {
                return v.clone().or_else(|| base.get_sys_var_norm(k));
            }
            base.get_sys_var_norm(k)
        }
    }
}

fn set_global_denied() -> E {
    E::mysql(
        1227,
        "42000",
        "Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation",
    )
}

fn is_bare_sysval_ident(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn to_bool(val: &D) -> Res<bool> {
    match val {
        D::Bool(b) => Ok(*b),
        D::Int64(0) | D::UInt64(0) => Ok(false),
        D::Int64(1) | D::UInt64(1) => Ok(true),
        D::String(s) => match s.trim().to_ascii_uppercase().as_str() {
            "1" | "ON" | "TRUE" | "DEFAULT" => Ok(true),
            "0" | "OFF" | "FALSE" => Ok(false),
            _ => Err(E::mysql(1231, "42000", format!("Invalid boolean '{s}'"))),
        },
        _ => Err(E::mysql(1232, "42000", "Incorrect argument type")),
    }
}
fn parse_iso(s: &str) -> Res<Iso> {
    let k = s.trim().trim_matches(['\'', '"']).to_ascii_uppercase();
    match k.replace(['_', ' '], "-").as_str() {
        "READ-UNCOMMITTED" | "READ-COMMITTED" => Ok(Iso::ReadCommitted),
        "REPEATABLE-READ" => Ok(Iso::RepeatableRead),
        "SERIALIZABLE" => Err(E::mysql(
            1235,
            "42000",
            "SERIALIZABLE isolation is not supported; use REPEATABLE READ or READ COMMITTED",
        )),
        "STRICT-SNAPSHOT" => Ok(Iso::StrictSnapshot),
        _ => Err(E::mysql(1231, "42000", format!("Invalid isolation '{s}'"))),
    }
}
fn parse_tx_clauses(s: &str) -> Res<(Option<Iso>, Option<bool>)> {
    let (iso, ro, _) = parse_tx_clauses_ex(s)?;
    Ok((iso, ro))
}
fn parse_tx_clauses_ex(s: &str) -> Res<(Option<Iso>, Option<bool>, bool)> {
    let (mut iso, mut ro, mut snap) = (None, None, false);
    for c in split_top(strip_trail(s), b',') {
        let (w1, r1) = next_tok(c);
        let (w2, r2) = next_tok(r1);
        if ci(w1, "ISOLATION") && ci(w2, "LEVEL") {
            let (l1, lr1) = next_tok(r2);
            let (l2, _) = next_tok(lr1);
            let lvl = if l2.is_empty() {
                strip_trail(strip_comments(r2)).into()
            } else {
                format!("{l1}-{l2}")
            };
            iso = Some(parse_iso(&lvl)?);
        } else if ci(w1, "READ") && eq_any(w2, &["ONLY", "WRITE"]) {
            ro = Some(ci(w2, "ONLY"));
        } else if ci(w1, "WITH") && ci(w2, "CONSISTENT") {
            let (w3, _) = next_tok(r2);
            if ci(w3, "SNAPSHOT") {
                snap = true;
            }
        }
    }
    Ok((iso, ro, snap))
}
fn parse_tx_end(commit: bool, after: &str) -> A {
    let a = strip_comments(after);
    if a.is_empty() || a == ";" {
        return A::TxEnd(commit, false);
    }
    let (w1, r1) = next_tok(a);
    let tail_ok = |x: &str| strip_trail(x).trim_end_matches(';').is_empty();
    if w1.is_empty() {
        return if tail_ok(a) {
            A::TxEnd(commit, false)
        } else {
            A::Upstream { f: 0 }
        };
    }
    if !commit && ci(w1, "TO") {
        return A::Upstream { f: 0 };
    }
    let (w1, r1) = if ci(w1, "WORK") {
        next_tok(r1)
    } else {
        (w1, r1)
    };
    if w1.is_empty() && tail_ok(r1) {
        return A::TxEnd(commit, false);
    }
    let (w2, r2) = next_tok(r1);
    let (w3, r3) = next_tok(r2);
    if ci(w1, "AND") && ci(w2, "CHAIN") && tail_ok(r2) {
        A::TxEnd(commit, true)
    } else if ci(w1, "AND") && ci(w2, "NO") && ci(w3, "CHAIN") && tail_ok(r3) {
        A::TxEnd(commit, false)
    } else {
        A::Upstream { f: 0 }
    }
}
fn parse_var_scope(raw: &str) -> (bool, String) {
    let mut s = raw.trim().trim_start_matches("@@");
    let mut is_global = false;
    for (p, glob) in [("global.", true), ("session.", false), ("local.", false)] {
        // UTF-8 safe ASCII byte-prefix match (prevents panics when byte index lands inside multi-byte UTF-8).
        if s.as_bytes()
            .get(..p.len())
            .is_some_and(|h| h.eq_ignore_ascii_case(p.as_bytes()))
        {
            s = &s[p.len()..];
            is_global = glob;
            break;
        }
    }
    (is_global, unquote(s, false).to_ascii_lowercase())
}

fn parse_trim_args(inner: &str) -> (u8, Option<&str>, &str) {
    // 0 = BOTH, 1 = LEADING, 2 = TRAILING
    let (w1, r1) = next_tok(inner);
    let (mode, rest) = if ci(w1, "BOTH") {
        (0u8, r1.trim_start())
    } else if ci(w1, "LEADING") {
        (1u8, r1.trim_start())
    } else if ci(w1, "TRAILING") {
        (2u8, r1.trim_start())
    } else {
        (0u8, inner)
    };
    // Look for top-level `FROM` keyword.
    let b = rest.as_bytes();
    let (mut i, mut depth, mut tok) = (0usize, 0usize, false);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' | b'#' | b'-' | b'/' => {
                let n = skip_non_code(b, i, &mut tok);
                i = if n > i { n } else { i + 1 };
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ if depth == 0 && (b[i].is_ascii_alphabetic() || b[i] == b'_') => {
                let st = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                if b[st..i].eq_ignore_ascii_case(b"FROM") {
                    let pat = rest[..st].trim();
                    let src = rest[i..].trim();
                    return (mode, (!pat.is_empty()).then_some(pat), src);
                }
            }
            _ => i += 1,
        }
    }
    (0, None, inner)
}

fn strip_trailing_from_dual(proj: &str) -> Option<&str> {
    let b = proj.as_bytes();
    let (mut i, mut depth, mut tok) = (0usize, 0usize, false);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' | b'#' | b'-' | b'/' => {
                let n = skip_non_code(b, i, &mut tok);
                i = if n > i { n } else { i + 1 };
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ if depth == 0 && (b[i].is_ascii_alphabetic() || b[i] == b'_') => {
                let st = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                if b[st..i].eq_ignore_ascii_case(b"FROM") {
                    let (w_dual, after_dual) = next_tok(&proj[i..]);
                    if ci(w_dual, "DUAL") && strip_trail(strip_comments(after_dual)).is_empty() {
                        return Some(strip_trail(&proj[..st]));
                    }
                    return None;
                }
            }
            _ => i += 1,
        }
    }
    None
}

fn has_unquoted_colon_eq_or_into_var(sql: &str) -> bool {
    let b = sql.as_bytes();
    let (mut i, mut tok) = (0usize, false);
    while i < b.len() {
        if matches!(b[i], b'\'' | b'"' | b'`' | b'#' | b'-' | b'/') {
            let n = skip_non_code(b, i, &mut tok);
            if n > i {
                i = n;
                continue;
            }
        }
        if b[i] == b':' && b.get(i + 1) == Some(&b'=') {
            return true;
        }
        if b[i].is_ascii_alphabetic() {
            let st = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            if b[st..i].eq_ignore_ascii_case(b"INTO")
                && strip_comments(&sql[i..]).starts_with('@')
            {
                return true;
            }
            continue;
        }
        i += 1;
    }
    false
}

fn datum_to_sql_literal(d: &D) -> String {
    match d {
        D::Null => "NULL".into(),
        D::Bool(true) => "TRUE".into(),
        D::Bool(false) => "FALSE".into(),
        D::Int64(n) => n.to_string(),
        D::UInt64(n) => n.to_string(),
        D::Float64(f) if f.is_finite() => format!("{f:?}"),
        D::Decimal(dec) => dec.to_string(),
        D::WideDecimal(dec) => dec.to_plain_string(),
        D::Bytes(b) => format!("X'{}'", hex::encode(b)),
        _ => {
            let s = d.to_string_lossy().unwrap_or_default();
            format!("'{}'", crate::session::escape_mysql_str(&s))
        }
    }
}

fn classify_kill(after: &str) -> A {
    let (w1, r1) = next_tok(after);
    let (is_query, id_str) = if ci(w1, "QUERY") {
        (true, strip_trail(strip_comments(r1)))
    } else if ci(w1, "CONNECTION") {
        (false, strip_trail(strip_comments(r1)))
    } else {
        (false, strip_trail(strip_comments(after)))
    };
    if let Ok(id) = id_str.trim_end_matches(';').trim().parse::<u32>() {
        A::Kill(id, is_query)
    } else {
        A::Upstream { f: 0 }
    }
}

fn classify_load_data(after: &str) -> Res<A> {
    let (w1, r1) = next_tok(after);
    if !ci(w1, "DATA") {
        return Ok(A::Upstream { f: UP_TX });
    }
    let (mut w, mut r) = next_tok(r1);
    if eq_any(w, &["LOW_PRIORITY", "CONCURRENT"]) {
        (w, r) = next_tok(r);
    }
    if ci(w, "LOCAL") && ci(next_tok(r).0, "INFILE") {
        Ok(A::LoadDataLocal)
    } else if ci(w, "INFILE") {
        Err(E::mysql(
            1235,
            "42000",
            "server-side LOAD DATA INFILE is not supported; use LOAD DATA LOCAL INFILE",
        ))
    } else {
        Ok(A::Upstream { f: UP_TX })
    }
}

/// Validate DDL statement syntax locally before committing an active transaction.
pub fn validate_ddl_syntax(sql: &str) -> Res<()> {
    let s = strip_lead(sql);
    // Reject unterminated string/backtick quotes or unbalanced parentheses immediately.
    let b = s.as_bytes();
    let (mut i, mut depth) = (0usize, 0i32);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => {
                let q = b[i];
                i += 1;
                let mut closed = false;
                while i < b.len() {
                    if b[i] == b'\\' && q != b'`' {
                        i = (i + 2).min(b.len());
                    } else if b[i] == q && b.get(i + 1) == Some(&q) {
                        i += 2;
                    } else if b[i] == q {
                        i += 1;
                        closed = true;
                        break;
                    } else {
                        i += 1;
                    }
                }
                ensure!(closed, E::syntax("unterminated quoted literal in DDL"));
            }
            b'#' | b'-' | b'/' => {
                let mut d = false;
                let n = skip_non_code(b, i, &mut d);
                i = if n > i { n } else { i + 1 };
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                ensure!(depth >= 0, E::syntax("unmatched ')' in DDL"));
                i += 1;
            }
            _ => i += 1,
        }
    }
    ensure!(depth == 0, E::syntax("unclosed '(' in DDL"));
    let _ = validate_prepared_sql(sql)?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct LoadDataSpec {
    pub filename: String,
    pub replace: bool,
    pub ignore: bool,
    pub table: String,
    pub field_term: Vec<u8>,
    pub field_enclosed: Option<u8>,
    pub field_escaped: Option<u8>,
    pub line_start: Vec<u8>,
    pub line_term: Vec<u8>,
    pub ignore_lines: usize,
    pub columns: Vec<String>,
}

fn unquote_load_bytes(tok: &str) -> Res<Vec<u8>> {
    ensure!(is_q(tok, b"'\""), E::syntax(format!("expected quoted string, found '{tok}'")));
    let q = tok.as_bytes()[0];
    let inner = &tok.as_bytes()[1..tok.len() - 1];
    let mut out = Vec::with_capacity(inner.len());
    let mut i = 0;
    while i < inner.len() {
        if inner[i] == b'\\' && i + 1 < inner.len() {
            i += 1;
            out.push(match inner[i] {
                b't' => b'\t',
                b'n' => b'\n',
                b'r' => b'\r',
                b'0' => 0,
                b'b' => 0x08,
                b'Z' => 0x1A,
                other => other,
            });
            i += 1;
        } else if inner[i] == q && inner.get(i + 1) == Some(&q) {
            out.push(q);
            i += 2;
        } else {
            out.push(inner[i]);
            i += 1;
        }
    }
    Ok(out)
}

pub fn parse_load_data_local(sql: &str) -> Res<LoadDataSpec> {
    let lead = strip_lead(sql);
    let (w0, r0) = next_tok(&lead);
    ensure!(ci(w0, "LOAD"), E::syntax("expected LOAD"));
    let (w1, r1) = next_tok(r0);
    ensure!(ci(w1, "DATA"), E::syntax("expected DATA"));
    let (mut w, mut r) = next_tok(r1);
    if eq_any(w, &["LOW_PRIORITY", "CONCURRENT"]) {
        (w, r) = next_tok(r);
    }
    ensure!(ci(w, "LOCAL"), E::syntax("expected LOCAL"));
    let (wi, ri) = next_tok(r);
    ensure!(ci(wi, "INFILE"), E::syntax("expected INFILE"));
    let (fn_tok, mut rest) = next_quoted_or_ident(ri);
    ensure!(is_q(fn_tok, b"'\""), E::syntax("expected quoted filename in LOAD DATA LOCAL INFILE"));
    let filename = unquote(fn_tok, true);
    let (mut replace, mut ignore) = (false, false);
    let (mut w, mut nr) = next_tok(rest);
    if ci(w, "REPLACE") {
        replace = true;
        rest = nr;
        (w, nr) = next_tok(rest);
    } else if ci(w, "IGNORE") {
        ignore = true;
        rest = nr;
        (w, nr) = next_tok(rest);
    }
    ensure!(ci(w, "INTO"), E::syntax("expected INTO TABLE"));
    let (wt, rt) = next_tok(nr);
    ensure!(ci(wt, "TABLE"), E::syntax("expected TABLE"));
    // Parse optional `db.tbl` or `tbl`
    let (t1, after_t1) = next_quoted_or_ident(rt);
    ensure!(!t1.is_empty(), E::syntax("missing table name in LOAD DATA"));
    let after_t1_tr = strip_comments(after_t1);
    let (table, mut rem) = if let Some(after_dot) = after_t1_tr.strip_prefix('.') {
        let (t2, after_t2) = next_quoted_or_ident(after_dot);
        ensure!(!t2.is_empty(), E::syntax("missing table name after '.'"));
        (
            format!(
                "`{}`.`{}`",
                unquote(t1, false).replace('`', "``"),
                unquote(t2, false).replace('`', "``")
            ),
            after_t2,
        )
    } else {
        (
            format!("`{}`", unquote(t1, false).replace('`', "``")),
            after_t1,
        )
    };
    let mut spec = LoadDataSpec {
        filename,
        replace,
        ignore,
        table,
        field_term: b"\t".to_vec(),
        field_enclosed: None,
        field_escaped: Some(b'\\'),
        line_start: Vec::new(),
        line_term: b"\n".to_vec(),
        ignore_lines: 0,
        columns: Vec::new(),
    };
    loop {
        rem = strip_comments(rem);
        if rem.is_empty() || rem == ";" {
            break;
        }
        if rem.starts_with('(') {
            let mut depth = 0usize;
            let mut end_idx = None;
            let mut tok = false;
            let rb = rem.as_bytes();
            let mut i = 0;
            while i < rb.len() {
                match rb[i] {
                    b'\'' | b'"' | b'`' => i = skip_non_code(rb, i, &mut tok),
                    b'(' => {
                        depth += 1;
                        i += 1;
                    }
                    b')' => {
                        depth -= 1;
                        if depth == 0 {
                            end_idx = Some(i);
                            break;
                        }
                        i += 1;
                    }
                    _ => i += 1,
                }
            }
            let close = end_idx.ok_or_else(|| E::syntax("unclosed column list in LOAD DATA"))?;
            let inner = &rem[1..close];
            for col in split_top(inner, b',') {
                let c = unquote(col.trim(), false);
                if !c.is_empty() {
                    spec.columns.push(c);
                }
            }
            rem = &rem[close + 1..];
            continue;
        }
        let (kw, after_kw) = next_tok(rem);
        if ci(kw, "CHARACTER") {
            let (ws, rs) = next_tok(after_kw);
            ensure!(ci(ws, "SET"), E::syntax("expected SET after CHARACTER"));
            let (_, after_cs) = next_quoted_or_ident(rs);
            rem = after_cs;
        } else if eq_any(kw, &["FIELDS", "COLUMNS"]) {
            rem = after_kw;
            loop {
                let (fk, fr) = next_tok(rem);
                if ci(fk, "TERMINATED") {
                    let (wb, rb) = next_tok(fr);
                    ensure!(ci(wb, "BY"), E::syntax("expected BY after TERMINATED"));
                    let (lit, next_r) = next_quoted_or_ident(rb);
                    spec.field_term = unquote_load_bytes(lit)?;
                    rem = next_r;
                } else if ci(fk, "OPTIONALLY") {
                    let (we, re) = next_tok(fr);
                    ensure!(ci(we, "ENCLOSED"), E::syntax("expected ENCLOSED after OPTIONALLY"));
                    let (wb, rb) = next_tok(re);
                    ensure!(ci(wb, "BY"), E::syntax("expected BY after ENCLOSED"));
                    let (lit, next_r) = next_quoted_or_ident(rb);
                    let bytes = unquote_load_bytes(lit)?;
                    spec.field_enclosed = bytes.first().copied();
                    rem = next_r;
                } else if ci(fk, "ENCLOSED") {
                    let (wb, rb) = next_tok(fr);
                    ensure!(ci(wb, "BY"), E::syntax("expected BY after ENCLOSED"));
                    let (lit, next_r) = next_quoted_or_ident(rb);
                    let bytes = unquote_load_bytes(lit)?;
                    spec.field_enclosed = bytes.first().copied();
                    rem = next_r;
                } else if ci(fk, "ESCAPED") {
                    let (wb, rb) = next_tok(fr);
                    ensure!(ci(wb, "BY"), E::syntax("expected BY after ESCAPED"));
                    let (lit, next_r) = next_quoted_or_ident(rb);
                    let bytes = unquote_load_bytes(lit)?;
                    spec.field_escaped = bytes.first().copied();
                    rem = next_r;
                } else {
                    break;
                }
            }
        } else if ci(kw, "LINES") {
            rem = after_kw;
            loop {
                let (lk, lr) = next_tok(rem);
                if ci(lk, "STARTING") {
                    let (wb, rb) = next_tok(lr);
                    ensure!(ci(wb, "BY"), E::syntax("expected BY after STARTING"));
                    let (lit, next_r) = next_quoted_or_ident(rb);
                    spec.line_start = unquote_load_bytes(lit)?;
                    rem = next_r;
                } else if ci(lk, "TERMINATED") {
                    let (wb, rb) = next_tok(lr);
                    ensure!(ci(wb, "BY"), E::syntax("expected BY after TERMINATED"));
                    let (lit, next_r) = next_quoted_or_ident(rb);
                    spec.line_term = unquote_load_bytes(lit)?;
                    rem = next_r;
                } else {
                    break;
                }
            }
        } else if ci(kw, "IGNORE") {
            let (n_tok, rn) = next_tok(after_kw);
            let n: usize = n_tok
                .parse()
                .map_err(|_| E::syntax(format!("invalid IGNORE count '{n_tok}'")))?;
            let (unit, ru) = next_tok(rn);
            ensure!(eq_any(unit, &["LINES", "ROWS"]), E::syntax("expected LINES or ROWS after IGNORE n"));
            spec.ignore_lines = n;
            rem = ru;
        } else {
            return Err(E::syntax(format!("unexpected clause '{kw}' in LOAD DATA LOCAL INFILE")));
        }
    }
    Ok(spec)
}

/// Parse delimited client-streamed bytes according to `LoadDataSpec` into rows of `Datum`.
pub fn parse_delimited_rows(data: &[u8], spec: &LoadDataSpec) -> Res<Vec<Vec<D>>> {
    let mut rows = Vec::new();
    let mut pos = 0usize;
    let mut skipped = 0usize;
    let fterm = spec.field_term.as_slice();
    let lterm = spec.line_term.as_slice();
    let enc = spec.field_enclosed;
    let esc = spec.field_escaped;

    while pos < data.len() {
        if !spec.line_start.is_empty() {
            if let Some(rel) = data[pos..]
                .windows(spec.line_start.len())
                .position(|w| w == spec.line_start.as_slice())
            {
                pos += rel + spec.line_start.len();
            } else {
                break;
            }
        }
        let mut row = Vec::new();
        loop {
            let mut quoted = false;
            if let Some(q) = enc && data.get(pos) == Some(&q) {
                quoted = true;
                pos += 1;
            }
            let mut field_bytes = Vec::new();
            let mut is_null = false;
            if quoted {
                let q = enc.unwrap();
                while pos < data.len() {
                    if let Some(e) = esc && data[pos] == e && pos + 1 < data.len() {
                        pos += 1;
                        field_bytes.push(unescape_load_byte(data[pos]));
                        pos += 1;
                    } else if data[pos] == q {
                        if data.get(pos + 1) == Some(&q) {
                            field_bytes.push(q);
                            pos += 2;
                        } else {
                            pos += 1;
                            break;
                        }
                    } else {
                        field_bytes.push(data[pos]);
                        pos += 1;
                    }
                }
                // Advance past delimiter or line terminator after closing quote.
                let hit_line = if !lterm.is_empty() && data[pos..].starts_with(lterm) {
                    pos += lterm.len();
                    true
                } else if !fterm.is_empty() && data[pos..].starts_with(fterm) {
                    pos += fterm.len();
                    false
                } else {
                    pos >= data.len()
                };
                row.push(bytes_to_load_datum(field_bytes));
                if hit_line || pos >= data.len() {
                    break;
                }
            } else {
                let mut hit_line = false;
                let mut saw_escape_n = false;
                while pos < data.len() {
                    if !lterm.is_empty() && data[pos..].starts_with(lterm) {
                        pos += lterm.len();
                        hit_line = true;
                        break;
                    }
                    if !fterm.is_empty() && data[pos..].starts_with(fterm) {
                        pos += fterm.len();
                        break;
                    }
                    if let Some(e) = esc && data[pos] == e && pos + 1 < data.len() {
                        if field_bytes.is_empty() && data[pos + 1] == b'N' {
                            let after = pos + 2;
                            let at_end = after >= data.len()
                                || (!fterm.is_empty() && data[after..].starts_with(fterm))
                                || (!lterm.is_empty() && data[after..].starts_with(lterm));
                            if at_end {
                                saw_escape_n = true;
                                pos += 2;
                                continue;
                            }
                        }
                        pos += 1;
                        field_bytes.push(unescape_load_byte(data[pos]));
                        pos += 1;
                    } else {
                        field_bytes.push(data[pos]);
                        pos += 1;
                    }
                }
                if saw_escape_n && field_bytes.is_empty() {
                    is_null = true;
                }
                row.push(if is_null {
                    D::Null
                } else {
                    bytes_to_load_datum(field_bytes)
                });
                if hit_line || pos >= data.len() {
                    break;
                }
            }
        }
        if skipped < spec.ignore_lines {
            skipped += 1;
        } else if !row.is_empty() {
            rows.push(row);
        }
    }
    Ok(rows)
}

fn unescape_load_byte(b: u8) -> u8 {
    match b {
        b't' => b'\t',
        b'n' => b'\n',
        b'r' => b'\r',
        b'0' => 0,
        b'b' => 0x08,
        b'Z' => 0x1A,
        other => other,
    }
}

fn bytes_to_load_datum(bytes: Vec<u8>) -> D {
    match String::from_utf8(bytes) {
        Ok(s) => D::String(s),
        Err(err) => D::Bytes(bytes::Bytes::from(err.into_bytes())),
    }
}

#[inline]
fn scan_select(after: &str, in_with: bool) -> (bool, bool, bool, bool) {
    let b = after.as_bytes();
    let (mut from, mut proxy, mut sess, mut wr, mut i, mut d) =
        (false, false, false, false, 0, false);
    let nw = |x| next_ident(strip_comments(x));
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_alphabetic() || c == b'_' || c == b'`' {
            let (word_slice, next_i, quoted) = if c == b'`' {
                let end = skip_non_code(b, i, &mut d);
                let inner = if end >= i + 2 && b[end - 1] == b'`' {
                    &after[i + 1..end - 1]
                } else {
                    ""
                };
                (inner, end, true)
            } else {
                let s = i;
                i += 1;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                (&after[s..i], i, false)
            };
            i = next_i;
            let follows_paren = strip_comments(&after[i..]).starts_with('(');
            let tok = word_slice.as_bytes();
            if !quoted {
                match (tok.len(), tok.first().copied().unwrap_or(0) | 0x20) {
                    (4, b'f') if tok.eq_ignore_ascii_case(b"FROM") => {
                        let (w_dual, after_dual) = nw(&after[i..]);
                        let after_dual_tok = nw(after_dual).0;
                        let only_dual = ci(w_dual, "DUAL")
                            && (after_dual_tok.is_empty() || ci(after_dual_tok, "LIMIT"));
                        if !only_dual {
                            from = true;
                        }
                        continue;
                    }
                    (4, b'i') if tok.eq_ignore_ascii_case(b"INTO") => {
                        wr = true;
                        continue;
                    }
                    (4, b'd') if tok.eq_ignore_ascii_case(b"DROP") => {
                        wr = true;
                        continue;
                    }
                    (5, b'a') if tok.eq_ignore_ascii_case(b"ALTER") => {
                        wr = true;
                        continue;
                    }
                    (6, b'c') if tok.eq_ignore_ascii_case(b"CREATE") => {
                        wr = true;
                        continue;
                    }
                    (8, b't') if tok.eq_ignore_ascii_case(b"TRUNCATE") => {
                        wr = true;
                        continue;
                    }
                    (6, b'i' | b'u' | b'd')
                        if !follows_paren
                            && (in_with || !from)
                            && (tok.eq_ignore_ascii_case(b"INSERT")
                                || tok.eq_ignore_ascii_case(b"UPDATE")
                                || tok.eq_ignore_ascii_case(b"DELETE")) =>
                    {
                        wr = true;
                        continue;
                    }
                    (7, b'r')
                        if !follows_paren && in_with && tok.eq_ignore_ascii_case(b"REPLACE") =>
                    {
                        wr = true;
                        continue;
                    }
                    (3, b'f') if tok.eq_ignore_ascii_case(b"FOR") => {
                        wr |= eq_any(nw(&after[i..]).0, &["UPDATE", "SHARE"]);
                        continue;
                    }
                    (4, b'l') if tok.eq_ignore_ascii_case(b"LOCK") => {
                        let (w1, r1) = nw(&after[i..]);
                        let (w2, r2) = nw(r1);
                        wr |= ci(w1, "IN") && ci(w2, "SHARE") && ci(nw(r2).0, "MODE");
                        continue;
                    }
                    _ => {}
                }
            }
            if tok.len() >= 4 && follows_paren {
                if eq_any(word_slice, &["GET_LOCK", "RELEASE_LOCK", "RELEASE_ALL_LOCKS"]) {
                    (sess, wr) = (true, true);
                } else if eq_any(word_slice, &["IS_FREE_LOCK", "IS_USED_LOCK"]) {
                    sess = true;
                } else if ci(word_slice, "LAST_INSERT_ID") {
                    let after_p = strip_comments(&after[i..])
                        .strip_prefix('(')
                        .map(strip_comments)
                        .unwrap_or("");
                    if after_p.starts_with(')') {
                        (proxy, wr) = (true, true);
                    } else {
                        // `LAST_INSERT_ID(expr)` mutates session last_insert_id -> run upstream in session.
                        (sess, wr) = (true, true);
                    }
                } else if LFN
                    .split('|')
                    .any(|k| k.len() == word_slice.len() && ci(k, word_slice))
                {
                    proxy = true;
                }
            }
        } else if c == b'@' {
            (proxy, i) = (true, i + 1);
        } else if matches!(c, b'\'' | b'"' | b'#' | b'-' | b'/') {
            let n = skip_non_code(b, i, &mut d);
            i = if n > i { n } else { i + 1 };
        } else {
            i += 1;
        }
    }
    (from, proxy, sess, wr)
}

fn scan_top(s: &str, mut f: impl FnMut(usize, u8) -> bool) {
    let (b, mut i, mut d, mut t) = (s.as_bytes(), 0, 0usize, false);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => i = skip_non_code(b, i, &mut t),
            b'#' | b'-' | b'/' => {
                let n = skip_non_code(b, i, &mut t);
                if n > i {
                    i = n;
                } else {
                    if d == 0 && f(i, b[i]) {
                        return;
                    }
                    i += 1;
                }
            }
            b'*' if b.get(i + 1) == Some(&b'/') => i += 2,
            b'(' => (d, i) = (d + 1, i + 1),
            b')' => (d, i) = (d.saturating_sub(1), i + 1),
            c if d == 0 && f(i, c) => return,
            _ => i += 1,
        }
    }
}
fn split_top(s: &str, sep: u8) -> Vec<&str> {
    let (mut out, mut st) = (vec![], 0);
    scan_top(s, |i, c| {
        if c == sep {
            out.push(&s[st..i]);
            st = i + 1;
        }
        false
    });
    out.push(&s[st..]);
    out
}
fn split_alias(s: &str) -> (&str, Option<String>) {
    let mut ws = None;
    scan_top(s, |i, c| {
        if c.is_ascii_whitespace() {
            ws = Some(i);
        }
        false
    });
    let Some(p) = ws else {
        return (s, None);
    };
    let (pre, tail) = (s[..p].trim_end(), s[p..].trim());
    if let Some((e, kw)) = pre.rsplit_once(char::is_whitespace)
        && ci(kw, "AS")
    {
        return (e.trim_end(), Some(unquote(tail, false)));
    }
    const KW: &[&str] = &[
        "WHERE", "UNION", "HAVING", "ORDER", "GROUP", "LIMIT", "OFFSET", "INTO", "AND", "OR", "IS",
        "IN", "NOT", "LIKE", "FROM",
    ];
    let op_end = pre.ends_with([
        '+', '-', '*', '/', '=', '<', '>', '!', '|', '&', '^', '%', ':',
    ]);
    let id_ok = is_q(tail, b"`\"'")
        || (tail
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
            && !eq_any(tail, KW));
    if !op_end && id_ok {
        return (pre, Some(unquote(tail, false)));
    }
    (s, None)
}
fn unquote_inner(s: &str, qs: &[u8], bs: bool, keep_like_esc: bool) -> String {
    let t = s.trim();
    if !is_q(t, qs) {
        return t.into();
    }
    let q = t.as_bytes()[0] as char;
    let (mut out, mut cs) = (String::new(), t[1..t.len() - 1].chars());
    while let Some(c) = cs.next() {
        if bs
            && c == '\\'
            && let Some(n) = cs.next()
        {
            match n {
                '%' | '_' | '\\' if keep_like_esc => {
                    out.push('\\');
                    out.push(n);
                }
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                '0' => out.push('\0'),
                'b' if !keep_like_esc => out.push('\x08'),
                'Z' if !keep_like_esc => out.push('\x1A'),
                other => out.push(other),
            }
        } else if c == q && cs.as_str().starts_with(q) {
            out.push(q);
            cs.next();
        } else {
            out.push(c);
        }
    }
    out
}
fn unquote(s: &str, bs: bool) -> String {
    unquote_inner(s, b"`\"'", bs, false)
}
/// Unquote a SQL `LIKE` pattern literal while preserving `\%` and `\_` escape sequences.
fn unquote_like(s: &str) -> String {
    unquote_inner(s, b"'\"", true, true)
}
#[inline]
fn next_ident(s: &str) -> (&str, &str) {
    let t = s.trim_ascii_start();
    let (b, mut n) = (t.as_bytes(), 0);
    while n < b.len() && (b[n].is_ascii_alphanumeric() || b[n] == b'_') {
        n += 1;
    }
    (&t[..n], &t[n..])
}
#[inline]
fn next_tok(s: &str) -> (&str, &str) {
    let t = s.trim_ascii_start();
    let t = if t
        .as_bytes()
        .first()
        .is_some_and(|c| matches!(c, b'/' | b'-' | b'#' | b'*'))
    {
        strip_comments(t)
    } else {
        t
    };
    next_ident(t)
}
fn next_quoted_or_ident(s: &str) -> (&str, &str) {
    let t = strip_comments(s);
    let b = t.as_bytes();
    if b.is_empty() {
        return ("", "");
    }
    if matches!(b[0], b'\'' | b'"' | b'`') {
        let mut d = false;
        let end = skip_non_code(b, 0, &mut d);
        (&t[..end], &t[end..])
    } else {
        next_ident(t)
    }
}
/// Find the closing `*/` of a conditional comment while skipping quoted string/identifier
/// literals so `/*!80000 SELECT '*/' */ INSERT ...` cannot truncate early inside a string.
fn find_comment_close_quote_aware(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    let (mut i, mut d) = (0usize, false);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => i = skip_non_code(b, i, &mut d),
            b'*' if b.get(i + 1) == Some(&b'/') => return Some(i),
            _ => i += 1,
        }
    }
    None
}
fn strip_plain_comments(s: &str) -> &str {
    let mut s = s.trim_ascii_start();
    while !s.is_empty() && !s.starts_with("/*!") && !matches!(s.as_bytes()[0], b'\'' | b'"' | b'`')
    {
        let mut had_tok = false;
        let n = skip_non_code(s.as_bytes(), 0, &mut had_tok);
        if n == 0 || had_tok {
            break;
        }
        s = s[n..].trim_ascii_start();
    }
    s
}
fn strip_lead(sql: &str) -> Cow<'_, str> {
    let mut s = strip_plain_comments(sql);
    if !s.starts_with("/*!") {
        return Cow::Borrowed(s);
    }
    loop {
        s = strip_plain_comments(s);
        let Some(after_open) = s.strip_prefix("/*!") else {
            return Cow::Borrowed(s);
        };
        let Some(close_rel) = find_comment_close_quote_aware(after_open) else {
            // Unclosed leading conditional comment: unwrap opener so tokens remain visible.
            let (d, _) = cond_ver_enabled(after_open.as_bytes());
            return Cow::Borrowed(after_open[d..].trim_ascii_start());
        };
        let inner = &after_open[..close_rel];
        let rest = &after_open[close_rel + 2..];
        let (d, _) = cond_ver_enabled(inner.as_bytes());
        let body = inner[d..].trim();
        let tail = rest.trim_ascii_start();
        if tail.is_empty() || tail == ";" {
            s = body;
            continue;
        }
        // Partial leading conditional comment (e.g. `/*!40101 COMMIT */ AND CHAIN`):
        // unwrap the prefix and preserve trailing SQL tokens.
        let mut combined = String::with_capacity(body.len() + 1 + tail.len());
        combined.push_str(body);
        combined.push(' ');
        combined.push_str(tail);
        return Cow::Owned(combined);
    }
}
fn strip_trail(s: &str) -> &str {
    let (b, mut i, mut end, mut d) = (s.as_bytes(), 0, 0, false);
    while i < b.len() {
        match b[i] {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'\'' | b'"' | b'`' => {
                i = skip_non_code(b, i, &mut d);
                end = i;
            }
            b'*' if b.get(i + 1) == Some(&b'/') => i += 2,
            b'#' | b'-' | b'/' => {
                let mut had_tok = false;
                let n = skip_non_code(b, i, &mut had_tok);
                if n > i && !had_tok {
                    i = n;
                } else {
                    i += 1;
                    end = i;
                }
            }
            _ => {
                i += 1;
                end = i;
            }
        }
    }
    &s[..end]
}
fn strip_comments(s: &str) -> &str {
    let mut s = s.trim_ascii_start();
    while !s.is_empty() && !matches!(s.as_bytes()[0], b'\'' | b'"' | b'`') {
        if let Some(after) = s.strip_prefix("/*!") {
            let (d, _) = cond_ver_enabled(after.as_bytes());
            s = after[d..].trim_ascii_start();
            continue;
        }
        if let Some(after) = s.strip_prefix("*/") {
            s = after.trim_ascii_start();
            continue;
        }
        let mut had_tok = false;
        let n = skip_non_code(s.as_bytes(), 0, &mut had_tok);
        if n == 0 || had_tok {
            break;
        }
        s = s[n..].trim_ascii_start();
    }
    s
}
fn skip_non_code(b: &[u8], mut i: usize, tok: &mut bool) -> usize {
    let eol = || {
        b[i..]
            .iter()
            .position(|&c| c == b'\n')
            .map_or(b.len(), |k| i + k)
    };
    match b[i] {
        b'\'' | b'"' | b'`' => {
            let q = b[i];
            (*tok, i) = (true, i + 1);
            while i < b.len() {
                if b[i] == b'\\' && q != b'`' {
                    i = (i + 2).min(b.len());
                } else if b[i] == q && b.get(i + 1) == Some(&q) {
                    i += 2;
                } else if b[i] == q {
                    return i + 1;
                } else {
                    i += 1;
                }
            }
            i
        }
        b'#' => eol(),
        b'-' if b.get(i + 1) == Some(&b'-') && b.get(i + 2).is_none_or(|&c| c <= b' ') => eol(),
        b'/' if b.get(i + 1) == Some(&b'*') => {
            if b.get(i + 2) == Some(&b'!') {
                let (d, enabled) = cond_ver_enabled(&b[i + 3..]);
                if enabled {
                    *tok = true;
                    return i + 3 + d;
                }
            }
            match b[i + 2..].windows(2).position(|w| w == b"*/") {
                Some(k) => i + k + 4,
                None => {
                    *tok = true;
                    b.len()
                }
            }
        }
        _ => i,
    }
}

/// Char-based ASCII case-insensitive SQL `LIKE` matcher with exclusive `\` escape handling.
pub fn sql_like_ci(val: &str, pat: &str) -> bool {
    let vc: Vec<char> = val.chars().map(|c| c.to_ascii_lowercase()).collect();
    let mut pc: Vec<(char, bool)> = Vec::new();
    let mut it = pat.chars();
    while let Some(c) = it.next() {
        if c == '\\' {
            if let Some(n) = it.next() {
                pc.push((n.to_ascii_lowercase(), true));
            } else {
                pc.push(('\\', true));
            }
        } else {
            pc.push((c.to_ascii_lowercase(), false));
        }
    }
    let (mut vi, mut pi, mut sp, mut mv) = (0usize, 0usize, None::<usize>, 0usize);
    while vi < vc.len() {
        if pi < pc.len() && !pc[pi].1 && pc[pi].0 == '%' {
            (sp, pi, mv) = (Some(pi), pi + 1, vi);
        } else if pi < pc.len() && ((!pc[pi].1 && pc[pi].0 == '_') || pc[pi].0 == vc[vi]) {
            (vi, pi) = (vi + 1, pi + 1);
        } else if let Some(s) = sp {
            (pi, mv, vi) = (s + 1, mv + 1, mv + 1);
        } else {
            return false;
        }
    }
    pc[pi..].iter().all(|&(c, esc)| !esc && c == '%')
}

#[cfg(test)]
mod tx_begin_tests {
    use super::*;

    #[test]
    fn parses_begin_and_consistent_snapshot_flags() {
        assert_eq!(parse_tx_begin_ex("BEGIN").unwrap(), (None, None, false));
        assert_eq!(
            parse_tx_begin_ex("START TRANSACTION").unwrap(),
            (None, None, false)
        );
        assert_eq!(
            parse_tx_begin_ex("START TRANSACTION READ ONLY").unwrap(),
            (None, Some(true), false)
        );
        assert_eq!(
            parse_tx_begin_ex("START TRANSACTION READ WRITE").unwrap(),
            (None, Some(false), false)
        );
        assert_eq!(
            parse_tx_begin_ex("START TRANSACTION WITH CONSISTENT SNAPSHOT").unwrap(),
            (None, None, true)
        );
        assert_eq!(
            parse_tx_begin_ex("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY").unwrap(),
            (None, Some(true), true)
        );
    }

    #[test]
    fn sec5_conditional_comment_parser_alignment() {
        // High-version conditional comments execute upstream in parser.rs -> MUST classify as write!
        let a1 = classify_statement("/*!90000 INSERT INTO t VALUES (1) */ SELECT 1").unwrap();
        assert!(matches!(a1, A::Upstream { f } if f & UP_RO == 0), "got {a1:?}");
        // Quote-aware closing `*/` inside string literal in leading conditional comment:
        let a2 = classify_statement("/*!80000 SELECT '*/' */ INSERT INTO t VALUES (1)").unwrap();
        assert!(matches!(a2, A::Upstream { f } if f & UP_RO == 0), "got {a2:?}");
        // Mid-statement conditional comments hiding ANALYZE / UPDATE / TEMPORARY:
        let a3 = classify_statement("EXPLAIN /*!80000 ANALYZE */ DELETE FROM t").unwrap();
        assert!(matches!(a3, A::Upstream { f } if f & UP_RO == 0), "got {a3:?}");
        let a4 = classify_statement("SELECT * FROM t FOR /*!80000 UPDATE */").unwrap();
        assert!(matches!(a4, A::Upstream { f } if f & UP_RO == 0), "got {a4:?}");
        let a5 = classify_statement("CREATE /*!80000 TEMPORARY */ TABLE tmp_c (id INT)").unwrap();
        assert_eq!(a5, A::Upstream { f: UP_DDL | UP_SESS });
        let a6 = classify_statement("COMMIT /*!80000 AND CHAIN */").unwrap();
        assert_eq!(a6, A::TxEnd(true, true));
    }
}
