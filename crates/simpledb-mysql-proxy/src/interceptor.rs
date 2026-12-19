use crate::config::{ProxyError as E, ProxyResult as Res, ensure};
use simpledb_common::{ColumnMeta, Datum as D, IsolationLevel as Iso};
use sqlparser::{dialect::MySqlDialect, parser::Parser};
use std::collections::HashMap;

pub const DEFAULT_SQL_MODE: &str = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION";
pub const UP_RO: u8 = 1;
pub const UP_DDL: u8 = 2;
pub const UP_COMMIT: u8 = 4;
pub const UP_SESS: u8 = 8;
pub const UP_TX: u8 = 16;
type LocalRs = (Vec<ColumnMeta>, Vec<Vec<D>>);

const DEF_STR: &str = "version_comment=SimpleDB MySQL-Compatible Proxy|sql_mode=STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION|version_compile_os=Linux|version_compile_machine=x86_64|license=Apache-2.0|system_time_zone=UTC|time_zone=UTC|character_set_server=utf8mb4|character_set_database=utf8mb4|character_set_system=utf8mb4|character_set_client=utf8mb4|character_set_connection=utf8mb4|character_set_results=utf8mb4|collation_server=utf8mb4_general_ci|collation_database=utf8mb4_general_ci|collation_connection=utf8mb4_general_ci|init_connect=|default_storage_engine=SimpleDB|storage_engine=SimpleDB|query_cache_type=OFF";
const DEF_INT: &str = "lower_case_table_names=1|auto_increment_increment=1|auto_increment_offset=1|performance_schema=0|sql_auto_is_null=0|query_cache_size=0|net_buffer_length=16384|div_precision_increment=4|net_write_timeout=60|net_read_timeout=30|foreign_key_checks=1|unique_checks=1|sql_notes=1|max_execution_time=30000|wait_timeout=0|interactive_timeout=0";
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
fn is_q(s: &str, qs: &[u8]) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && b[0] == b[b.len() - 1] && qs.contains(&b[0])
}
fn kv_find(tbl: &'static str, key: &str) -> Option<&'static str> {
    tbl.split('|')
        .filter_map(|p| p.split_once('='))
        .find(|t| t.0 == key)
        .map(|t| t.1)
}
fn body_after_kw(sql: &str) -> &str {
    let mut b = strip_trail(next_ident(strip_lead(sql)).1);
    while let Some(r) = b.strip_suffix(';') {
        b = strip_trail(r);
    }
    strip_comments(b)
}
fn digits6(b: &[u8]) -> usize {
    b.iter().take(6).take_while(|c| c.is_ascii_digit()).count()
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
    pub bag: HashMap<String, D>,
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
    }
    pub fn max_exec_ms(&self) -> Option<u64> {
        self.bag
            .get("max_execution_time")
            .and_then(D::as_i64)
            .filter(|&v| v > 0)
            .map(|v| v as u64)
    }
    pub fn get_sys_var(&self, raw: &str) -> Option<D> {
        let k = norm_var(raw);
        let iso = match self.iso {
            Iso::ReadCommitted => "READ-COMMITTED",
            Iso::RepeatableRead => "REPEATABLE-READ",
            Iso::StrictSnapshot => "SERIALIZABLE",
        };
        Some(match k.as_str() {
            "version" => D::String(self.ver.clone()),
            "autocommit" => D::Int64(i64::from(self.autocommit)),
            "transaction_isolation" | "tx_isolation" => D::String(iso.into()),
            "transaction_read_only" | "tx_read_only" => D::Int64(i64::from(self.tx_ro)),
            "max_allowed_packet" => D::Int64(self.max_pkt as i64),
            "last_insert_id" => D::UInt64(self.last_insert_id),
            _ if let Some(v) = self.bag.get(&k) => v.clone(),
            "wait_timeout" | "interactive_timeout" => D::Int64(self.idle as i64),
            _ if let Some(v) = kv_find(DEF_STR, &k) => D::String(v.into()),
            _ if let Some(v) = kv_find(DEF_INT, &k) => D::Int64(v.parse().unwrap_or(0)),
            "sql_select_limit" => D::UInt64(u64::MAX),
            _ => return None,
        })
    }

    /// BUG-03 fix: stage all `SET` mutations on a clone and evaluate RHS expressions (`@var`, `?`).
    pub fn stage_set(&self, sql: &str, params: &[D]) -> Res<(Self, bool, Option<String>)> {
        let s = body_after_kw(sql);
        let (mut st, mut commit, mut sql_mode, mut ph) = (self.clone(), false, None, 0);
        let (w1, r1) = next_tok(s);
        let (w2, r2) = next_tok(r1);
        if ci(w1, "TRANSACTION") || (eq_any(w1, &["SESSION", "GLOBAL"]) && ci(w2, "TRANSACTION")) {
            let sess = !ci(w1, "TRANSACTION");
            let (iso, ro) = parse_tx_clauses(if sess { r2 } else { r1 })?;
            set_tx(sess, &mut st.iso, &mut st.next_iso, iso);
            set_tx(sess, &mut st.tx_ro, &mut st.next_ro, ro);
            return Ok((st, false, None));
        }
        if eq_any(w1, &["NAMES", "CHARSET"]) || (ci(w1, "CHARACTER") && ci(w2, "SET")) {
            let mut it = strip_trail(if ci(w1, "CHARACTER") { r2 } else { r1 }).split_whitespace();
            let cs = unquote(it.next().unwrap_or("utf8mb4"), false).to_ascii_lowercase();
            let ok = eq_any(
                &cs,
                &[
                    "utf8mb4", "utf8", "utf8mb3", "ascii", "latin1", "binary", "gbk", "default",
                ],
            );
            ensure!(ok, E::mysql(1115, "42000", format!("Bad charset '{cs}'")));
            let eff = D::String(if cs == "default" { "utf8mb4" } else { &cs }.into());
            for k in ["client", "connection", "results"] {
                st.bag.insert(format!("character_set_{k}"), eff.clone());
            }
            let has_col = ci(w1, "NAMES") && it.next().is_some_and(|w| ci(w, "COLLATE"));
            if has_col && let Some(c) = it.next() {
                let v = D::String(unquote(c, false).to_ascii_lowercase());
                st.bag.insert("collation_connection".into(), v);
            }
            return Ok((st, false, None));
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
            } else if let Some(v) = eval_expr(rhs, &st, params, &mut ph)? {
                v
            } else {
                D::String(unquote(rhs, false))
            };
            if let Some(u) = lhs.strip_prefix('@').filter(|u| !u.starts_with('@')) {
                let k = format!("@{}", unquote(u, false).to_ascii_lowercase());
                st.bag.insert(k, val);
                continue;
            }
            let (key, sv) = (norm_var(lhs), || val.to_string_lossy().unwrap_or_default());
            match key.as_str() {
                "autocommit" => {
                    st.autocommit = def || to_bool(&val)?;
                    commit |= !self.autocommit && st.autocommit;
                }
                "transaction_isolation" | "tx_isolation" => {
                    let l = if def {
                        Iso::default()
                    } else {
                        parse_iso(&sv())?
                    };
                    set_tx(sess, &mut st.iso, &mut st.next_iso, Some(l));
                }
                "transaction_read_only" | "tx_read_only" => {
                    let r = !def && to_bool(&val)?;
                    set_tx(sess, &mut st.tx_ro, &mut st.next_ro, Some(r));
                }
                "sql_mode" => {
                    let m = if def { DEFAULT_SQL_MODE.into() } else { sv() };
                    st.bag.insert(key, D::String(m.to_ascii_uppercase()));
                    sql_mode = Some(m);
                }
                "character_set_results" if def || val.is_null() => {
                    st.bag.insert(key, D::Null);
                }
                "sql_select_limit" => {
                    let n = (!def).then(|| val.as_i64().filter(|&x| x >= 0)).flatten();
                    st.bag
                        .insert(key, D::UInt64(n.map_or(u64::MAX, |x| x as u64)));
                }
                k if def || val.is_null() => {
                    st.bag.remove(k);
                }
                k if kv_find(DEF_INT, k).is_some() => {
                    let b = i64::from(to_bool(&val).unwrap_or(true));
                    st.bag.insert(key, D::Int64(val.as_i64().unwrap_or(b)));
                }
                k if kv_find(DEF_STR, k).is_some() => {
                    st.bag.insert(key, D::String(sv()));
                }
                _ => {}
            }
        }
        Ok((st, commit, sql_mode))
    }

    pub fn eval_local_select(&self, sql: &str, ps: &[D]) -> Res<Option<LocalRs>> {
        let (mut proj, mut empty_lim) = (body_after_kw(sql), false);
        if let Some((a, n)) = proj.rsplit_once(char::is_whitespace)
            && let Ok(k) = n.parse::<u64>()
            && let Some((b, kw)) = a.trim_end().rsplit_once(char::is_whitespace)
        {
            if ci(kw, "LIMIT") {
                (proj, empty_lim) = (strip_trail(b), k == 0);
            } else if ci(kw, "OFFSET")
                && let Some((c, cnt_s)) = b.trim_end().rsplit_once(char::is_whitespace)
                && let Ok(cnt) = cnt_s.parse::<u64>()
                && let Some((d, lkw)) = c.trim_end().rsplit_once(char::is_whitespace)
                && ci(lkw, "LIMIT")
            {
                (proj, empty_lim) = (strip_trail(d), cnt == 0 || k > 0);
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
            let Some(v) = eval_expr(e, self, ps, &mut ph)? else {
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
                self.get_sys_var(key)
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

pub fn split_sql_statements(sql: &str) -> Vec<&str> {
    let (b, mut out, mut i, mut st, mut tok, mut trig, mut tseen) =
        (sql.as_bytes(), vec![], 0, 0, false, false, false);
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
                i += 1;
                if !tok {
                    st = i;
                    continue;
                }
                if !trig && !tseen {
                    let u = seg.to_ascii_uppercase();
                    trig = "CREATE|TRIGGER|FOR EACH ROW|BEGIN"
                        .split('|')
                        .all(|k| u.contains(k));
                    tseen = trig;
                }
                if trig {
                    trig = !ci(next_tok(&sql[i..]).0, "END");
                    continue;
                }
                if !seg.is_empty() {
                    out.push(seg);
                }
                (st, tok, tseen) = (i, false, false);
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

/// Ultra-fast zero-alloc SQL classifier (>100x faster than AST parsing on OLTP hot paths).
#[inline]
pub fn classify_statement(raw_sql: &str) -> Res<A> {
    let b = raw_sql.as_bytes();
    if b.is_empty() {
        return Ok(A::Empty);
    }
    let s = if b[0].is_ascii_alphabetic() {
        raw_sql
    } else {
        strip_lead(raw_sql)
    };
    if s.is_empty() {
        return Ok(A::Empty);
    }
    let (kw, after) = next_ident(s);
    let sfn = |x: &str| x.as_bytes().contains(&b'_') && scan_select(x).2;
    let up = |f| Ok(A::Upstream { f });
    match (kw.len(), kw.as_bytes().first().copied().unwrap_or(0) | 0x20) {
        (6, b's') if ci(kw, "SELECT") => {
            let (from, proxy, sess, wr) = scan_select(after);
            if !from && proxy && !sess {
                return Ok(A::LocalSelect);
            }
            up(UP_TX | (u8::from(!wr && !sess) * UP_RO) | (u8::from(sess) * UP_SESS))
        }
        (5, b'b') if ci(kw, "BEGIN") => Ok(A::TxBegin),
        (6, b'c') if ci(kw, "COMMIT") => Ok(parse_tx_end(true, after)),
        (8, b'r') if ci(kw, "ROLLBACK") => Ok(parse_tx_end(false, after)),
        (4..=6, b'w' | b't' | b'v') if eq_any(kw, &["WITH", "TABLE", "VALUES"]) => {
            let (_, _, sess, wr) = scan_select(after);
            up(UP_TX | (u8::from(!wr && !sess) * UP_RO) | (u8::from(sess) * UP_SESS))
        }
        (4..=8, b'c' | b'd' | b'a' | b't' | b'r') if eq_any(kw, DDL_KW) => {
            if eq_any(kw, &["CREATE", "DROP"]) && ci(next_tok(after).0, "TEMPORARY") {
                up(UP_DDL | UP_SESS)
            } else {
                up(UP_DDL | UP_COMMIT)
            }
        }
        (4 | 6, b'l' | b'u') if eq_any(kw, &["LOCK", "UNLOCK"]) => up(UP_COMMIT | UP_SESS),
        (4 | 7 | 8, b'd' | b'e') if eq_any(kw, &["DESCRIBE", "DESC", "EXPLAIN"]) => {
            if ci(kw, "EXPLAIN") && ci(next_tok(after).0, "ANALYZE") {
                up(UP_TX)
            } else {
                up(UP_RO)
            }
        }
        (7 | 9, b's' | b'r') if eq_any(kw, &["SAVEPOINT", "RELEASE"]) => up(0),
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
    if matches!(act, A::Upstream { .. })
        && let Err(err) = Parser::parse_sql(&MySqlDialect {}, s)
    {
        let (w1, rest) = next_ident(s);
        let u = rest.to_ascii_uppercase();
        let ex = "TRIGGER|INDEX|INVERTED|VECTOR|PARTITION|GLOBAL"
            .split('|')
            .any(|k| u.contains(k));
        let ok = (eq_any(w1, &DDL_KW[..5]) && ex) || eq_any(w1, EXT_KW);
        ensure!(ok, E::syntax(err.to_string()));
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
    let (wl, rl) = next_tok(show_vars_rest(body_after_kw(sql))?);
    let t = strip_trail(strip_comments(rl));
    if !ci(wl, "LIKE") {
        return None;
    }
    if t == "?" {
        params.first().and_then(D::to_string_lossy)
    } else {
        is_q(t, b"'\"").then(|| unquote(t, true))
    }
}
pub fn parse_tx_begin(sql: &str) -> Res<(Option<Iso>, Option<bool>)> {
    let (w1, r1) = next_tok(strip_lead(sql));
    if ci(w1, "START") {
        parse_tx_clauses(next_tok(r1).1)
    } else {
        Ok((None, None))
    }
}
pub fn parse_use(sql: &str) -> Res<String> {
    let mut s = body_after_kw(sql);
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
        s.split_whitespace().next().unwrap_or("").into()
    };
    let clean = !db.is_empty() && !db.bytes().any(|b| b < 0x20 || b == 0x7F);
    ensure!(clean, E::mysql(1049, "42000", "Invalid database name"));
    Ok(db)
}

fn eval_expr(raw: &str, v: &SessionVars, params: &[D], ph: &mut usize) -> Res<Option<D>> {
    let mut s = raw.trim();
    while let Some(i) = s.strip_prefix('(').and_then(|x| x.strip_suffix(')')) {
        if i.bytes().filter(|&b| b == b'(').count() != i.bytes().filter(|&b| b == b')').count() {
            break;
        }
        s = i.trim();
    }
    if s == "?" {
        *ph += 1;
        return Ok(Some(params.get(*ph - 1).cloned().unwrap_or(D::Null)));
    }
    if is_q(s, b"'\"") {
        return Ok(Some(D::String(unquote(s, true))));
    }
    if let Some(rest) = s.strip_prefix('@') {
        if let Some(sys) = rest.strip_prefix('@') {
            let k = norm_var(sys);
            if k.is_empty() || !k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Ok(None);
            }
            let e = || E::mysql(1193, "HY000", format!("Unknown system variable '{k}'"));
            return Ok(Some(v.get_sys_var(&k).ok_or_else(e)?));
        }
        if rest.is_empty() || rest.contains(char::is_whitespace) {
            return Ok(None);
        }
        let k = format!("@{}", unquote(rest, false).to_ascii_lowercase());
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
    let (mut iso, mut ro) = (None, None);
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
        }
    }
    Ok((iso, ro))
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
        if s.len() > p.len() && ci(&s[..p.len()], p) {
            s = &s[p.len()..];
            break;
        }
    }
    unquote(s, false).to_ascii_lowercase()
}

#[inline]
fn scan_select(after: &str) -> (bool, bool, bool, bool) {
    let b = after.as_bytes();
    let (mut from, mut proxy, mut sess, mut wr, mut i, mut d) =
        (false, false, false, false, 0, false);
    let nw = |x| next_ident(strip_comments(x));
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_alphabetic() || c == b'_' {
            let s = i;
            i += 1;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            let tok = &b[s..i];
            match (i - s, c | 0x20) {
                (4, b'f') if tok.eq_ignore_ascii_case(b"FROM") => from = true,
                (4, b'i') if tok.eq_ignore_ascii_case(b"INTO") => wr = true,
                (6, b'i' | b'u' | b'd')
                    if tok.eq_ignore_ascii_case(b"INSERT")
                        || tok.eq_ignore_ascii_case(b"UPDATE")
                        || tok.eq_ignore_ascii_case(b"DELETE") =>
                {
                    wr = true
                }
                (7, b'r') if tok.eq_ignore_ascii_case(b"REPLACE") => wr = true,
                (3, b'f') if tok.eq_ignore_ascii_case(b"FOR") => {
                    wr |= eq_any(nw(&after[i..]).0, &["UPDATE", "SHARE"])
                }
                (4, b'l') if tok.eq_ignore_ascii_case(b"LOCK") => {
                    let (w1, r1) = nw(&after[i..]);
                    let (w2, r2) = nw(r1);
                    wr |= ci(w1, "IN") && ci(w2, "SHARE") && ci(nw(r2).0, "MODE");
                }
                _ if i - s >= 4
                    && b.get(i)
                        .is_some_and(|&x| x == b'(' || x.is_ascii_whitespace())
                    && b[i..].iter().find(|x| !x.is_ascii_whitespace()) == Some(&b'(') =>
                {
                    let w = std::str::from_utf8(tok).unwrap_or("");
                    if eq_any(w, &["GET_LOCK", "RELEASE_LOCK"]) {
                        (sess, wr) = (true, true);
                    } else if ci(w, "LAST_INSERT_ID") {
                        (proxy, wr) = (true, true);
                    } else if LFN.split('|').any(|k| k.len() == w.len() && ci(k, w)) {
                        proxy = true;
                    }
                }
                _ => {}
            }
        } else if c == b'@' {
            (proxy, i) = (true, i + 1);
        } else if matches!(c, b'\'' | b'"' | b'`' | b'#' | b'-' | b'/') {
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
fn unquote(s: &str, bs: bool) -> String {
    let t = s.trim();
    if !is_q(t, b"`\"'") {
        return t.into();
    }
    let q = t.as_bytes()[0] as char;
    let (mut out, mut cs) = (String::new(), t[1..t.len() - 1].chars());
    while let Some(c) = cs.next() {
        if bs
            && c == '\\'
            && let Some(n) = cs.next()
        {
            let i = b"nrt".iter().position(|&x| x == n as u8);
            out.push(i.map_or(n, |k| ['\n', '\r', '\t'][k]));
        } else if c == q && cs.as_str().starts_with(q) {
            out.push(q);
            cs.next();
        } else {
            out.push(c);
        }
    }
    out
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
        .is_some_and(|c| matches!(c, b'/' | b'-' | b'#'))
    {
        strip_comments(t)
    } else {
        t
    };
    next_ident(t)
}
fn strip_lead(mut s: &str) -> &str {
    loop {
        s = strip_comments(s);
        if !s.starts_with("/*!") {
            return s;
        }
        let u = unwrap_cond(strip_trail(s).trim_end_matches(';').trim_end());
        if u.len() == s.len() {
            return u;
        }
        s = u;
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
            b'#' | b'-' | b'/' => {
                let n = skip_non_code(b, i, &mut d);
                if n > i && !b[i..].starts_with(b"/*!") {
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
fn unwrap_cond(sql: &str) -> &str {
    let t = sql.trim();
    if let Some(i) = t.strip_prefix("/*!").and_then(|r| r.strip_suffix("*/")) {
        let d = digits6(i.as_bytes());
        let skip = d > 0 && i[..d].parse::<u32>().is_ok_and(|v| v > 80_404);
        return if skip { "" } else { i[d..].trim() };
    }
    t
}
fn strip_comments(s: &str) -> &str {
    let (mut s, mut d) = (s.trim_ascii_start(), false);
    while !s.is_empty() && !s.starts_with("/*!") && !matches!(s.as_bytes()[0], b'\'' | b'"' | b'`')
    {
        let n = skip_non_code(s.as_bytes(), 0, &mut d);
        if n == 0 {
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
                *tok = true;
                return i + 3 + digits6(&b[i + 3..]);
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
pub fn sql_like_ci(val: &str, pat: &str) -> bool {
    let (v, p) = (val.to_ascii_lowercase(), pat.to_ascii_lowercase());
    let (vb, pb, mut vi, mut pi, mut sp, mut mv) = (v.as_bytes(), p.as_bytes(), 0, 0, None, 0);
    while vi < vb.len() {
        if pi + 1 < pb.len() && pb[pi] == b'\\' && vb[vi] == pb[pi + 1] {
            (vi, pi) = (vi + 1, pi + 2);
        } else if pi < pb.len() && pb[pi] == b'%' {
            (sp, pi, mv) = (Some(pi), pi + 1, vi);
        } else if pi < pb.len() && (pb[pi] == b'_' || pb[pi] == vb[vi]) {
            (vi, pi) = (vi + 1, pi + 1);
        } else if let Some(s) = sp {
            (pi, mv, vi) = (s + 1, mv + 1, mv + 1);
        } else {
            return false;
        }
    }
    pb[pi..].iter().all(|&c| c == b'%')
}
