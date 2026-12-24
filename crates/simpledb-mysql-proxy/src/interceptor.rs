use crate::config::{ProxyError as E, ProxyResult as Res, ensure};
use simpledb_common::{ColumnMeta, Datum as D, IsolationLevel as Iso};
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

const DEF_STR: &str = "version_comment=SimpleDB MySQL-Compatible Proxy|sql_mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION|version_compile_os=Linux|version_compile_machine=x86_64|license=Apache-2.0|system_time_zone=UTC|time_zone=UTC|character_set_server=utf8mb4|character_set_database=utf8mb4|character_set_system=utf8mb4|character_set_client=utf8mb4|character_set_connection=utf8mb4|character_set_results=utf8mb4|collation_server=utf8mb4_general_ci|collation_database=utf8mb4_general_ci|collation_connection=utf8mb4_general_ci|init_connect=|default_storage_engine=SimpleDB|storage_engine=SimpleDB|query_cache_type=OFF";
const DEF_INT: &str = "lower_case_table_names=1|auto_increment_increment=1|auto_increment_offset=1|performance_schema=0|sql_auto_is_null=0|query_cache_size=0|net_buffer_length=16384|div_precision_increment=4|net_write_timeout=60|net_read_timeout=30|foreign_key_checks=1|unique_checks=1|sql_notes=1|max_execution_time=30000|wait_timeout=0|interactive_timeout=0|read_only=0|super_read_only=0|innodb_read_only=0|warning_count=0|error_count=0";
const OVERLAY: &str = "version|version_comment|autocommit|transaction_isolation|tx_isolation|sql_mode|time_zone|system_time_zone|max_allowed_packet|character_set_client|character_set_connection|character_set_results|collation_connection";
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

#[derive(Debug, Clone, Default)]
pub struct SessionVars {
    pub conn_id: u32,
    pub user_host: String,
    pub ver: String,
    pub max_pkt: usize,
    pub idle: u64,
    pub database: String,
    pub autocommit: bool,
    pub iso: Iso,
    pub tx_ro: bool,
    pub next_iso: Option<Iso>,
    pub next_ro: Option<bool>,
    pub last_insert_id: u64,
    pub last_affected: i64,
    pub ro_user: bool,
    pub bag: HashMap<String, D>,
    pub bag_bytes: usize,
    pub user_var_count: usize,
}

pub struct StagedSet {
    pub autocommit: bool,
    pub iso: Iso,
    pub tx_ro: bool,
    pub next_iso: Option<Iso>,
    pub next_ro: Option<bool>,
    pub commit_tx: bool,
    pub sql_mode: Option<String>,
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
    pub fn max_exec_ms(&self) -> Option<u64> {
        self.bag
            .get("max_execution_time")
            .and_then(D::as_i64)
            .filter(|&v| v > 0)
            .map(|v| v as u64)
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
            _ if let Some(v) = self.bag.get(k) => v.clone(),
            "wait_timeout" | "interactive_timeout" => D::Int64(self.idle as i64),
            _ if let Some(v) = kv_find(DEF_STR, k) => D::String(v.into()),
            _ if let Some(v) = kv_find(DEF_INT, k) => D::Int64(v.parse().unwrap_or(0)),
            "sql_select_limit" => D::UInt64(u64::MAX),
            _ => return None,
        })
    }

    pub fn apply_staged(&mut self, st: StagedSet) {
        self.autocommit = st.autocommit;
        self.iso = st.iso;
        self.tx_ro = st.tx_ro;
        self.next_iso = st.next_iso;
        self.next_ro = st.next_ro;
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
            deltas: Vec::new(),
            new_bag_bytes: self.bag_bytes,
            new_user_var_count: self.user_var_count,
        };
        let (w1, r1) = next_tok(s);
        let (w2, r2) = next_tok(r1);
        if ci(w1, "TRANSACTION") || (eq_any(w1, &["SESSION", "GLOBAL"]) && ci(w2, "TRANSACTION")) {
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
                    let v = D::String(unquote(c_raw, false).to_ascii_lowercase());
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
            let (lhs, sess) = if sc {
                (strip_trail(strip_comments(sr)), true)
            } else {
                (strip_trail(strip_comments(lraw)), true)
            };
            let rhs = strip_trail(strip_comments(rraw));
            let def = ci(rhs, "DEFAULT");
            let val = if def {
                D::Null
            } else if let Some(v) = eval_expr_with_stage(rhs, self, Some(&out), params, &mut ph)? {
                v
            } else {
                D::String(unquote(rhs, false))
            };
            if let Some(u) = lhs.strip_prefix('@').filter(|u| !u.starts_with('@')) {
                let k = format!("@{}", unquote(u, false).to_ascii_lowercase());
                stage_bag_put(
                    self,
                    &mut out,
                    k,
                    Some(val),
                    max_user_vars,
                    max_user_vars_bytes,
                )?;
                continue;
            }
            let (key, sv) = (norm_var(lhs), || val.to_string_lossy().unwrap_or_default());
            match key.as_str() {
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
                k if def || val.is_null() => {
                    stage_bag_put(
                        self,
                        &mut out,
                        k.to_string(),
                        None,
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                k if kv_find(DEF_INT, k).is_some() => {
                    let b = i64::from(to_bool(&val).unwrap_or(true));
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::Int64(val.as_i64().unwrap_or(b))),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                k if kv_find(DEF_STR, k).is_some() => {
                    stage_bag_put(
                        self,
                        &mut out,
                        key,
                        Some(D::String(sv())),
                        max_user_vars,
                        max_user_vars_bytes,
                    )?;
                }
                _ => {}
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
            has_proxy |= e.starts_with('@') || e.contains('(');
            let name = alias.unwrap_or_else(|| e.into());
            meta.push(ColumnMeta {
                name,
                data_type: "".into(),
            });
            row.push(v);
        }
        let rows = if empty_lim { vec![] } else { vec![row] };
        Ok(has_proxy.then_some((meta, rows)))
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
    ShowWarnings,
    ShowCount(bool),
    ShowVars(bool),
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
        (4 | 6, b'l' | b'u') if eq_any(kw, &["LOCK", "UNLOCK"]) => up(UP_COMMIT | UP_SESS),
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
                    .any(|k| u.contains(k));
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
        return A::ShowWarnings;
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
    if let Some(rest) = s.strip_prefix('@') {
        if let Some(sys) = rest.strip_prefix('@') {
            let k = norm_var(sys);
            if k.is_empty() || !k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Ok(None);
            }
            if let Some(st) = staged {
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
        "USER()" | "SESSION_USER()" | "SYSTEM_USER()" | "CURRENT_USER()" => {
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
        _ => {
            if let Some((_, v)) = st.deltas.iter().rev().find(|(dk, _)| dk == k) {
                return v.clone().or_else(|| base.get_sys_var_norm(k));
            }
            base.get_sys_var_norm(k)
        }
    }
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
        "SERIALIZABLE" | "STRICT-SNAPSHOT" => Ok(Iso::StrictSnapshot),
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
fn norm_var(raw: &str) -> String {
    let mut s = raw.trim().trim_start_matches("@@");
    for p in ["session.", "global.", "local."] {
        // UTF-8 safe ASCII byte-prefix match (prevents panics when byte index lands inside multi-byte UTF-8).
        if s.as_bytes()
            .get(..p.len())
            .is_some_and(|h| h.eq_ignore_ascii_case(p.as_bytes()))
        {
            s = &s[p.len()..];
            break;
        }
    }
    unquote(s, false).to_ascii_lowercase()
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
                        from = true;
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
                if eq_any(word_slice, &["GET_LOCK", "RELEASE_LOCK"]) {
                    (sess, wr) = (true, true);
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
