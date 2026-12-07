use sqlparser::ast::{LockType, Statement};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

use simpledb_common::{DbError, DbResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind { ReadOnly, Write, Ddl, TxBegin { read_only: bool }, TxCommit, TxRollback, UseDatabase }

/// Zero-allocation SQL lexer yielding `(start, end, word)` outside quotes/comments,
/// handling `#` MySQL line comments AND lexing inside `/*! ... */` executable comments (P1-10 / INV-NEW-05!).
struct SqlWords<'a> { bytes: &'a [u8], pos: usize }

impl<'a> SqlWords<'a> {
    fn new(sql: &'a str) -> Self { Self { bytes: sql.as_bytes(), pos: 0 } }
    fn next_word(&mut self) -> Option<(usize, usize, &'a str)> {
        let b = self.bytes;
        while self.pos < b.len() {
            match b[self.pos] {
                c if c.is_ascii_whitespace() => self.pos += 1,
                b'#' => {
                    self.pos += 1;
                    while self.pos < b.len() && b[self.pos] != b'\n' { self.pos += 1; }
                }
                b'-' if self.pos + 1 < b.len() && b[self.pos + 1] == b'-' => {
                    self.pos += 2;
                    while self.pos < b.len() && b[self.pos] != b'\n' { self.pos += 1; }
                }
                b'/' if self.pos + 1 < b.len() && b[self.pos + 1] == b'*' => {
                    self.pos += 2;
                    if self.pos < b.len() && b[self.pos] == b'!' {
                        // MySQL executable comment `/*!50000 ... */`: lex tokens inside!
                        self.pos += 1;
                        let mut digits = 0;
                        while digits < 6 && self.pos < b.len() && b[self.pos].is_ascii_digit() { self.pos += 1; digits += 1; }
                    } else {
                        while self.pos + 1 < b.len() && !(b[self.pos] == b'*' && b[self.pos + 1] == b'/') { self.pos += 1; }
                        self.pos = (self.pos + 2).min(b.len());
                    }
                }
                b'*' if self.pos + 1 < b.len() && b[self.pos + 1] == b'/' => self.pos += 2,
                q @ (b'\'' | b'"' | b'`') => {
                    self.pos += 1;
                    while self.pos < b.len() {
                        if b[self.pos] == b'\\' && q != b'`' { self.pos = (self.pos + 2).min(b.len()); continue; }
                        if b[self.pos] == q {
                            self.pos += 1;
                            if self.pos < b.len() && b[self.pos] == q { self.pos += 1; continue; }
                            break;
                        }
                        self.pos += 1;
                    }
                }
                c if c.is_ascii_alphanumeric() || c == b'_' => {
                    let start = self.pos;
                    while self.pos < b.len() && (b[self.pos].is_ascii_alphanumeric() || b[self.pos] == b'_') { self.pos += 1; }
                    return Some((start, self.pos, std::str::from_utf8(&b[start..self.pos]).unwrap_or("")));
                }
                _ => self.pos += 1,
            }
        }
        None
    }
}

fn find_keyword_seq_span(sql: &str, seq: &[&str]) -> Option<(usize, usize)> {
    let (mut w, mut matched, mut start) = (SqlWords::new(sql), 0usize, 0usize);
    while let Some((s, e, tok)) = w.next_word() {
        if tok.eq_ignore_ascii_case(seq[matched]) {
            if matched == 0 { start = s; }
            matched += 1;
            if matched == seq.len() { return Some((start, e)); }
        } else if tok.eq_ignore_ascii_case(seq[0]) { start = s; matched = 1; }
        else { matched = 0; }
    }
    None
}
fn has_keyword_seq(sql: &str, seq: &[&str]) -> bool { find_keyword_seq_span(sql, seq).is_some() }

/// Zero-allocation, quote/comment/MySQL-hint-safe SQL classifier (P1-10 / INV-GA-23 / INV-NEW-05).
pub fn classify_sql(sql: &str) -> StatementKind {
    let mut w = SqlWords::new(sql);
    let Some((_, _, first)) = w.next_word() else { return StatementKind::ReadOnly; };
    if first.eq_ignore_ascii_case("SELECT") || first.eq_ignore_ascii_case("WITH") {
        let is_dml_cte = first.eq_ignore_ascii_case("WITH") && (has_keyword_seq(sql, &["INSERT"]) || has_keyword_seq(sql, &["UPDATE"]) || has_keyword_seq(sql, &["DELETE"]) || has_keyword_seq(sql, &["REPLACE"]));
        if is_dml_cte || has_keyword_seq(sql, &["FOR", "UPDATE"]) || has_keyword_seq(sql, &["FOR", "SHARE"])
            || has_keyword_seq(sql, &["LOCK", "IN", "SHARE", "MODE"]) || has_keyword_seq(sql, &["LAST_INSERT_ID"])
        { StatementKind::Write } else { StatementKind::ReadOnly }
    } else if first.eq_ignore_ascii_case("INSERT") || first.eq_ignore_ascii_case("UPDATE") || first.eq_ignore_ascii_case("DELETE")
        || first.eq_ignore_ascii_case("REPLACE") || first.eq_ignore_ascii_case("SAVEPOINT") || first.eq_ignore_ascii_case("RELEASE")
    { StatementKind::Write }
    else if first.eq_ignore_ascii_case("CREATE") || first.eq_ignore_ascii_case("DROP") || first.eq_ignore_ascii_case("ALTER") || first.eq_ignore_ascii_case("TRUNCATE") { StatementKind::Ddl }
    else if first.eq_ignore_ascii_case("SHOW") || first.eq_ignore_ascii_case("DESCRIBE") || first.eq_ignore_ascii_case("DESC") || first.eq_ignore_ascii_case("EXPLAIN") { StatementKind::ReadOnly }
    else if first.eq_ignore_ascii_case("BEGIN") || first.eq_ignore_ascii_case("START") { StatementKind::TxBegin { read_only: has_keyword_seq(sql, &["READ", "ONLY"]) } }
    else if first.eq_ignore_ascii_case("COMMIT") { StatementKind::TxCommit }
    else if first.eq_ignore_ascii_case("ROLLBACK") { if has_keyword_seq(sql, &["TO"]) { StatementKind::Write } else { StatementKind::TxRollback } }
    else if first.eq_ignore_ascii_case("USE") { StatementKind::UseDatabase }
    else { parse_sql(sql).ok().and_then(|s| s.first().map(classify_statement)).unwrap_or(StatementKind::Write) }
}

pub fn classify_statement(stmt: &Statement) -> StatementKind {
    match stmt {
        Statement::Query(q) => if q.locks.iter().any(|l| matches!(l.lock_type, LockType::Update | LockType::Share)) { StatementKind::Write } else { StatementKind::ReadOnly },
        Statement::Explain { .. } | Statement::ShowTables { .. } | Statement::ShowDatabases { .. } | Statement::ShowCreate { .. } | Statement::ShowColumns { .. } => StatementKind::ReadOnly,
        Statement::Use(_) => StatementKind::UseDatabase,
        Statement::StartTransaction { modes, .. } => StatementKind::TxBegin { read_only: modes.iter().any(|m| format!("{m:?}").to_ascii_uppercase().contains("READONLY")) },
        Statement::Commit { .. } => StatementKind::TxCommit,
        Statement::Rollback { savepoint: None, .. } => StatementKind::TxRollback,
        Statement::CreateTable(_) | Statement::CreateDatabase { .. } | Statement::CreateIndex(_) | Statement::CreateView(_)
        | Statement::CreateTrigger(_) | Statement::DropTrigger(_) | Statement::Drop { .. } | Statement::AlterTable(_) => StatementKind::Ddl,
        _ => StatementKind::Write,
    }
}

#[derive(Debug, Clone)]
pub struct ParsedSql { pub statements: Vec<Statement>, pub inverted_index_hint: bool }

pub fn parse_mysql_sql(sql: &str) -> DbResult<ParsedSql> {
    let (rewritten, inverted_index_hint) = preprocess_extended_mysql(sql);
    Ok(ParsedSql { statements: parse_sql(&rewritten)?, inverted_index_hint })
}
pub fn parse_sql(sql: &str) -> DbResult<Vec<Statement>> { Parser::parse_sql(&MySqlDialect {}, sql).map_err(|e| DbError::SyntaxError(e.to_string())) }

fn preprocess_extended_mysql(sql: &str) -> (String, bool) {
    let (mut inverted_hint, mut out) = (false, sql.trim().to_string());
    if out.as_bytes().get(..22).is_some_and(|b| b.eq_ignore_ascii_case(b"CREATE INVERTED INDEX ")) {
        inverted_hint = true; out = format!("CREATE INDEX {}", &out[22..]);
    }
    let trimmed = out.trim_end().trim_end_matches(';').trim_end();
    if has_keyword_seq(trimmed, &["CREATE", "INDEX"]) || has_keyword_seq(trimmed, &["CREATE", "UNIQUE", "INDEX"]) {
        for suffix in [" USING INVERTED", " USING GIN"] {
            if trimmed.len() > suffix.len() && trimmed.as_bytes().get(trimmed.len() - suffix.len()..).is_some_and(|b| b.eq_ignore_ascii_case(suffix.as_bytes())) {
                inverted_hint = true; out = trimmed[..trimmed.len() - suffix.len()].to_string(); break;
            }
        }
    }
    if has_keyword_seq(&out, &["MEMBER", "OF"]) { out = rewrite_member_of(&out); }
    if (has_keyword_seq(&out, &["CREATE", "TRIGGER"]) || has_keyword_seq(&out, &["CREATE", "OR", "REPLACE", "TRIGGER"]))
        && let Some((_, end_pos)) = find_keyword_seq_span(&out, &["FOR", "EACH", "ROW"])
    {
        let body = out[end_pos..].trim().trim_end_matches(';').trim();
        let ub = body.to_ascii_uppercase();
        if !body.is_empty() && !ub.starts_with("BEGIN") && !ub.starts_with("EXECUTE") { out = format!("{} BEGIN {}; END", &out[..end_pos], body); }
    }
    (out, inverted_hint)
}

fn rewrite_member_of(sql: &str) -> String {
    let Some((m_start, m_end)) = find_keyword_seq_span(sql, &["MEMBER", "OF"]) else { return sql.to_string(); };
    let (before, after) = (&sql[..m_start], sql[m_end..].trim_start());
    if !after.starts_with('(') { return sql.to_string(); }
    let lhs_start = find_lhs_start(before);
    let (mut depth, mut in_q, mut close, mut chars) = (0i32, false, None, after.char_indices().peekable());
    while let Some((i, ch)) = chars.next() {
        if in_q {
            if ch == '\\' { let _ = chars.next(); }
            else if ch == '\'' { if chars.peek().is_some_and(|&(_, nc)| nc == '\'') { let _ = chars.next(); } else { in_q = false; } }
        } else if ch == '\'' { in_q = true; }
        else if ch == '(' { depth += 1; }
        else if ch == ')' { depth -= 1; if depth == 0 { close = Some(i); break; } }
    }
    let Some(c) = close else { return sql.to_string(); };
    rewrite_member_of(&format!("{} __json_member_of({}, {}) {}", &before[..lhs_start], before[lhs_start..].trim(), &after[1..c], &after[c + 1..]))
}

fn find_lhs_start(before: &str) -> usize {
    let b = before.as_bytes();
    let (mut i, mut in_q, mut depth) = (b.len(), false, 0i32);
    while i > 0 && b[i - 1].is_ascii_whitespace() { i -= 1; }
    while i > 0 {
        let ch = b[i - 1] as char;
        if ch == '\'' { in_q = !in_q; }
        else if !in_q {
            if ch == ')' { depth += 1; }
            else if ch == '(' { if depth == 0 { return i; } depth -= 1; }
            else if depth == 0 && matches!(ch, ',' | ';') { return i; }
            else if depth == 0 && ch.is_ascii_whitespace() {
                let pfx = before[..i].trim_end();
                for kw in ["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "SELECT", "WHEN"] {
                    if pfx.len() >= kw.len() && pfx.as_bytes().get(pfx.len() - kw.len()..).is_some_and(|b| b.eq_ignore_ascii_case(kw.as_bytes()))
                        && (pfx.len() == kw.len() || !pfx.as_bytes()[pfx.len() - kw.len() - 1].is_ascii_alphanumeric())
                    { return i; }
                }
            }
        }
        i -= 1;
    }
    0
}
