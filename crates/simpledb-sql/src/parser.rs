use sqlparser::ast::{LockType, Statement}; use sqlparser::dialect::MySqlDialect; use sqlparser::parser::Parser;
use simpledb_common::{DbError, DbResult};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind { ReadOnly, Write, Ddl, TxBegin { read_only: bool }, TxCommit, TxRollback, UseDatabase }
struct SqlWords<'a> { bytes: &'a [u8], pos: usize }
impl<'a> SqlWords<'a> { fn new(sql: &'a str) -> Self { Self { bytes: sql.as_bytes(), pos: 0 } }
    fn next_word(&mut self) -> Option<(usize, usize, &'a str)> { let b = self.bytes; while self.pos < b.len() { match b[self.pos] {
            c if c.is_ascii_whitespace() => self.pos += 1,
            b'#' => { self.pos += 1; while self.pos < b.len() && b[self.pos] != b'\n' { self.pos += 1; } }
            b'-' if self.pos + 1 < b.len() && b[self.pos + 1] == b'-' => { self.pos += 2; while self.pos < b.len() && b[self.pos] != b'\n' { self.pos += 1; } }
            b'/' if self.pos + 1 < b.len() && b[self.pos + 1] == b'*' => { self.pos += 2; if self.pos < b.len() && b[self.pos] == b'!' {
            self.pos += 1; let mut d = 0; while d < 6 && self.pos < b.len() && b[self.pos].is_ascii_digit() { self.pos += 1; d += 1; }
            } else { while self.pos + 1 < b.len() && !(b[self.pos] == b'*' && b[self.pos + 1] == b'/') { self.pos += 1; }
            self.pos = (self.pos + 2).min(b.len()); } } b'*' if self.pos + 1 < b.len() && b[self.pos + 1] == b'/' => self.pos += 2,
            q @ (b'\'' | b'"' | b'`') => { self.pos += 1; while self.pos < b.len() {
            if b[self.pos] == b'\\' && q != b'`' { self.pos = (self.pos + 2).min(b.len()); continue; }
            if b[self.pos] == q { self.pos += 1; if self.pos < b.len() && b[self.pos] == q { self.pos += 1; continue; } break; }
            self.pos += 1; } } c if c.is_ascii_alphanumeric() || c == b'_' => { let s = self.pos;
            while self.pos < b.len() && (b[self.pos].is_ascii_alphanumeric() || b[self.pos] == b'_') { self.pos += 1; }
            return Some((s, self.pos, std::str::from_utf8(&b[s..self.pos]).unwrap_or(""))); } _ => self.pos += 1, } } None } }
fn find_keyword_seq_span(sql: &str, seq: &[&str]) -> Option<(usize, usize)> {
    let (mut w, mut m, mut start) = (SqlWords::new(sql), 0usize, 0usize); while let Some((s, e, tok)) = w.next_word() {
        if tok.eq_ignore_ascii_case(seq[m]) { if m == 0 { start = s; } m += 1; if m == seq.len() { return Some((start, e)); }
            } else if tok.eq_ignore_ascii_case(seq[0]) { start = s; m = 1; } else { m = 0; } } None }
fn has_kw(sql: &str, seq: &[&str]) -> bool { find_keyword_seq_span(sql, seq).is_some() }
pub fn classify_sql(sql: &str) -> StatementKind {
    let Some((_, _, first)) = SqlWords::new(sql).next_word() else { return StatementKind::ReadOnly; };
    if first.eq_ignore_ascii_case("SELECT") || first.eq_ignore_ascii_case("WITH") {
        let dml_cte = first.eq_ignore_ascii_case("WITH") && ["INSERT", "UPDATE", "DELETE", "REPLACE"].iter().any(|k| has_kw(sql, &[k]));
        if dml_cte || has_kw(sql, &["FOR", "UPDATE"]) || has_kw(sql, &["FOR", "SHARE"]) || has_kw(sql, &["LOCK", "IN", "SHARE", "MODE"]) || has_kw(sql, &["LAST_INSERT_ID"]) { StatementKind::Write } else { StatementKind::ReadOnly }
        } else if ["INSERT", "UPDATE", "DELETE", "REPLACE", "SAVEPOINT", "RELEASE"].iter().any(|k| first.eq_ignore_ascii_case(k)) { StatementKind::Write }
    else if ["CREATE", "DROP", "ALTER", "TRUNCATE"].iter().any(|k| first.eq_ignore_ascii_case(k)) { StatementKind::Ddl }
    else if ["SHOW", "DESCRIBE", "DESC", "EXPLAIN"].iter().any(|k| first.eq_ignore_ascii_case(k)) { StatementKind::ReadOnly }
    else if first.eq_ignore_ascii_case("BEGIN") || first.eq_ignore_ascii_case("START") { StatementKind::TxBegin { read_only: has_kw(sql, &["READ", "ONLY"]) } }
    else if first.eq_ignore_ascii_case("COMMIT") { StatementKind::TxCommit }
    else if first.eq_ignore_ascii_case("ROLLBACK") { if has_kw(sql, &["TO"]) { StatementKind::Write } else { StatementKind::TxRollback } }
    else if first.eq_ignore_ascii_case("USE") { StatementKind::UseDatabase }
    else { parse_sql(sql).ok().and_then(|s| s.first().map(classify_statement)).unwrap_or(StatementKind::Write) } }
pub fn classify_statement(stmt: &Statement) -> StatementKind { match stmt {
        Statement::Query(q) => if q.locks.iter().any(|l| matches!(l.lock_type, LockType::Update | LockType::Share)) { StatementKind::Write } else { StatementKind::ReadOnly },
        Statement::Explain { .. } | Statement::ShowTables { .. } | Statement::ShowDatabases { .. } | Statement::ShowCreate { .. } | Statement::ShowColumns { .. } => StatementKind::ReadOnly,
        Statement::Use(_) => StatementKind::UseDatabase,
        Statement::StartTransaction { modes, .. } => StatementKind::TxBegin { read_only: modes.iter().any(|m| format!("{m:?}").to_ascii_uppercase().contains("READONLY")) },
        Statement::Commit { .. } => StatementKind::TxCommit, Statement::Rollback { savepoint: None, .. } => StatementKind::TxRollback,
        Statement::CreateTable(_) | Statement::CreateDatabase { .. } | Statement::CreateIndex(_) | Statement::CreateView(_)
        | Statement::CreateTrigger(_) | Statement::DropTrigger(_) | Statement::Drop { .. } | Statement::AlterTable(_) => StatementKind::Ddl,
        _ => StatementKind::Write, } }
#[derive(Debug, Clone)] pub struct ParsedSql { pub statements: Vec<Statement>, pub inverted_index_hint: bool }
pub fn parse_mysql_sql(sql: &str) -> DbResult<ParsedSql> { let (rewritten, inverted_index_hint) = preprocess_extended_mysql(sql);
    Ok(ParsedSql { statements: parse_sql(&rewritten)?, inverted_index_hint }) }
pub fn parse_sql(sql: &str) -> DbResult<Vec<Statement>> { Parser::parse_sql(&MySqlDialect {}, sql).map_err(|e| DbError::SyntaxError(e.to_string())) }
fn preprocess_extended_mysql(sql: &str) -> (String, bool) { let (mut hint, mut out) = (false, sql.trim().to_string());
    if out.as_bytes().get(..22).is_some_and(|b| b.eq_ignore_ascii_case(b"CREATE INVERTED INDEX ")) { hint = true; out = format!("CREATE INDEX {}", &out[22..]); }
    let tr = out.trim_end().trim_end_matches(';').trim_end();
    if has_kw(tr, &["CREATE", "INDEX"]) || has_kw(tr, &["CREATE", "UNIQUE", "INDEX"]) { for sfx in [" USING INVERTED", " USING GIN"] {
            if tr.len() > sfx.len() && tr.as_bytes().get(tr.len() - sfx.len()..).is_some_and(|b| b.eq_ignore_ascii_case(sfx.as_bytes())) { hint = true; out = tr[..tr.len() - sfx.len()].to_string(); break; }
            } }
    if has_kw(&out, &["MEMBER", "OF"]) { out = rewrite_member_of(&out); }
    if (has_kw(&out, &["CREATE", "TRIGGER"]) || has_kw(&out, &["CREATE", "OR", "REPLACE", "TRIGGER"])) && let Some((_, end_pos)) = find_keyword_seq_span(&out, &["FOR", "EACH", "ROW"]) {
        let body = out[end_pos..].trim().trim_end_matches(';').trim(); let ub = body.to_ascii_uppercase();
        if !body.is_empty() && !ub.starts_with("BEGIN") && !ub.starts_with("EXECUTE") { out = format!("{} BEGIN {}; END", &out[..end_pos], body); }
        } (out, hint) }
fn rewrite_member_of(sql: &str) -> String {
    let Some((ms, me)) = find_keyword_seq_span(sql, &["MEMBER", "OF"]) else { return sql.to_string(); };
    let (before, after) = (&sql[..ms], sql[me..].trim_start()); if !after.starts_with('(') { return sql.to_string(); }
    let lhs_s = find_lhs_start(before);
    let (mut depth, mut in_q, mut close, mut chars) = (0i32, false, None, after.char_indices().peekable());
    while let Some((i, ch)) = chars.next() { if in_q { if ch == '\\' { let _ = chars.next(); }
            else if ch == '\'' { if chars.peek().is_some_and(|&(_, nc)| nc == '\'') { let _ = chars.next(); } else { in_q = false; } }
            } else if ch == '\'' { in_q = true; } else if ch == '(' { depth += 1; }
        else if ch == ')' { depth -= 1; if depth == 0 { close = Some(i); break; } } } let Some(c) = close else { return sql.to_string(); };
    rewrite_member_of(&format!("{} __json_member_of({}, {}) {}", &before[..lhs_s], before[lhs_s..].trim(), &after[1..c], &after[c + 1..])) }
fn find_lhs_start(before: &str) -> usize { let (b, mut i, mut in_q, mut depth) = (before.as_bytes(), before.len(), false, 0i32);
    while i > 0 && b[i - 1].is_ascii_whitespace() { i -= 1; } while i > 0 { let ch = b[i - 1] as char; if ch == '\'' { in_q = !in_q; }
        else if !in_q { if ch == ')' { depth += 1; } else if ch == '(' { if depth == 0 { return i; } depth -= 1; }
            else if depth == 0 && matches!(ch, ',' | ';') { return i; } else if depth == 0 && ch.is_ascii_whitespace() {
            let pfx = before[..i].trim_end(); for kw in ["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "SELECT", "WHEN"] {
            if pfx.len() >= kw.len() && pfx.as_bytes().get(pfx.len() - kw.len()..).is_some_and(|x| x.eq_ignore_ascii_case(kw.as_bytes()))
            && (pfx.len() == kw.len() || !pfx.as_bytes()[pfx.len() - kw.len() - 1].is_ascii_alphanumeric()) { return i; } } } } i -= 1; } 0
    }
