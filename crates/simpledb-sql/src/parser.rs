use std::ops::ControlFlow;
use sqlparser::ast::{Expr, LockType, Statement, Value, visit_expressions, visit_expressions_mut};
use sqlparser::dialect::{BindPlaceholderStyle, Dialect, MySqlDialect};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use simpledb_common::{DbError, DbResult};
use crate::expr::object_name_last;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind { ReadOnly, Write, Ddl, TxBegin { read_only: bool }, TxCommit, TxRollback, UseDatabase, Prepared }

#[derive(Debug, Clone)]
pub enum ExtendedCommand {
    RenameIndex { database: Option<String>, table: String, old_name: String, new_name: String },
    ShowIndexes { table: String, database: Option<String> },
    ShowTableStatus { database: Option<String>, like: Option<String> },
    ShowTriggers { database: Option<String>, like: Option<String> },
    ShowEngines,
    ShowCreateDatabase { database: String },
}

struct SqlWords<'a> { sql: &'a str, bytes: &'a [u8], pos: usize }
impl<'a> SqlWords<'a> {
    fn new(sql: &'a str) -> Self { Self { sql, bytes: sql.as_bytes(), pos: 0 } }
    fn next_word(&mut self) -> Option<(usize, usize, &'a str, bool, bool)> {
        let b = self.bytes;
        let (mut gap_had_punct, mut after_dot) = (false, false);
        while self.pos < b.len() {
            match b[self.pos] {
                c if c.is_ascii_whitespace() => self.pos += 1,
                b'#' => { self.pos += 1; while self.pos < b.len() && b[self.pos] != b'\n' { self.pos += 1; } }
                b'-' if self.pos + 1 < b.len() && b[self.pos + 1] == b'-' && b.get(self.pos + 2).is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control()) => { self.pos += 2; while self.pos < b.len() && b[self.pos] != b'\n' { self.pos += 1; } }
                b'/' if self.pos + 1 < b.len() && b[self.pos + 1] == b'*' => {
                    self.pos += 2;
                    if self.pos < b.len() && b[self.pos] == b'!' {
                        self.pos += 1;
                        let mut d = 0;
                        while d < 6 && self.pos < b.len() && b[self.pos].is_ascii_digit() { self.pos += 1; d += 1; }
                    } else {
                        while self.pos + 1 < b.len() && !(b[self.pos] == b'*' && b[self.pos + 1] == b'/') { self.pos += 1; }
                        self.pos = (self.pos + 2).min(b.len());
                    }
                }
                b'*' if self.pos + 1 < b.len() && b[self.pos + 1] == b'/' => self.pos += 2,
                q @ (b'\'' | b'"' | b'`') => {
                    gap_had_punct = true; after_dot = false;
                    self.pos += 1;
                    while self.pos < b.len() {
                        if b[self.pos] == b'\\' && q != b'`' {
                            self.pos += 1;
                            if self.pos < b.len() { self.pos += self.sql[self.pos..].chars().next().map_or(1, char::len_utf8); }
                            continue;
                        }
                        if b[self.pos] == q {
                            self.pos += 1;
                            if self.pos < b.len() && b[self.pos] == q { self.pos += 1; continue; }
                            break;
                        }
                        self.pos += self.sql[self.pos..].chars().next().map_or(1, char::len_utf8);
                    }
                }
                c if c.is_ascii_alphanumeric() || c == b'_' => {
                    let s = self.pos;
                    while self.pos < b.len() && (b[self.pos].is_ascii_alphanumeric() || b[self.pos] == b'_') { self.pos += 1; }
                    return Some((s, self.pos, std::str::from_utf8(&b[s..self.pos]).unwrap_or(""), gap_had_punct, after_dot));
                }
                b'.' => { gap_had_punct = true; after_dot = true; self.pos += 1; }
                _ => { gap_had_punct = true; after_dot = false; self.pos += self.sql[self.pos..].chars().next().map_or(1, char::len_utf8); }
            }
        }
        None
    }
}

fn find_keyword_seq_span(sql: &str, seq: &[&str]) -> Option<(usize, usize)> {
    let (mut w, mut m, mut start) = (SqlWords::new(sql), 0usize, 0usize);
    while let Some((s, e, tok, gap_had_punct, after_dot)) = w.next_word() {
        if m > 0 && gap_had_punct { m = 0; }
        if m == 0 && after_dot { continue; }
        if tok.eq_ignore_ascii_case(seq[m]) {
            if m == 0 { start = s; }
            m += 1;
            if m == seq.len() { return Some((start, e)); }
        } else if !after_dot && tok.eq_ignore_ascii_case(seq[0]) { start = s; m = 1; } else { m = 0; }
    }
    None
}
fn has_kw(sql: &str, seq: &[&str]) -> bool { find_keyword_seq_span(sql, seq).is_some() }

fn extract_max_execution_time_hint(sql: &str) -> Option<u64> {
    let b = sql.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"' | b'`') => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\\' && q != b'`' { i = (i + 2).min(b.len()); continue; }
                    if b[i] == q { i += 1; if i < b.len() && b[i] == q { i += 1; continue; } break; }
                    i += 1;
                }
            }
            b'#' => { i += 1; while i < b.len() && b[i] != b'\n' { i += 1; } }
            b'-' if i + 1 < b.len() && b[i + 1] == b'-' && b.get(i + 2).is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control()) => { i += 2; while i < b.len() && b[i] != b'\n' { i += 1; } }
            b'/' if i + 2 < b.len() && b[i + 1] == b'*' && b[i + 2] == b'+' => {
                let start = i + 3;
                let mut end = start;
                while end + 1 < b.len() && !(b[end] == b'*' && b[end + 1] == b'/') { end += 1; }
                if !(end + 1 < b.len() && b[end] == b'*' && b[end + 1] == b'/') {
                    break;
                }
                let hint = &sql[start..end];
                let up = hint.to_ascii_uppercase();
                if let Some(pos) = up.find("MAX_EXECUTION_TIME") {
                    let after = hint[pos + "MAX_EXECUTION_TIME".len()..].trim_start();
                    if let Some(rest) = after.strip_prefix('(')
                        && let Some(close) = rest.find(')')
                        && let Ok(ms) = rest[..close].trim().parse::<u64>()
                    {
                        return Some(ms);
                    }
                }
                i = end + 2;
            }
            _ => i += 1,
        }
    }
    None
}

// All lock clauses and CTE writes can be recognized in the same token
// stream. Comments preserve adjacency, quoted text and punctuation break
// it, and a qualified column is never the start of a keyword sequence.
fn query_requires_writer(mut words: SqlWords<'_>, with: bool) -> bool {
    let mut prev = [""; 3];
    while let Some((_, _, token, punct, qualified)) = words.next_word() {
        if punct { prev = [""; 3]; }
        if qualified { continue; }
        if token.eq_ignore_ascii_case("LAST_INSERT_ID")
            || (with && ["INSERT", "UPDATE", "DELETE", "REPLACE"].iter().any(|k| token.eq_ignore_ascii_case(k)))
            || (prev[2].eq_ignore_ascii_case("FOR")
                && (token.eq_ignore_ascii_case("UPDATE") || token.eq_ignore_ascii_case("SHARE")))
            || (token.eq_ignore_ascii_case("MODE") && prev[2].eq_ignore_ascii_case("SHARE")
                && prev[1].eq_ignore_ascii_case("IN") && prev[0].eq_ignore_ascii_case("LOCK"))
        {
            return true;
        }
        prev = [prev[1], prev[2], token];
    }
    false
}

pub fn classify_sql(sql: &str) -> StatementKind {
    let mut words = SqlWords::new(sql);
    let Some((_, _, first, _, _)) = words.next_word() else { return StatementKind::ReadOnly; };
    if first.eq_ignore_ascii_case("SELECT") || first.eq_ignore_ascii_case("WITH") {
        if query_requires_writer(words, first.eq_ignore_ascii_case("WITH")) { StatementKind::Write } else { StatementKind::ReadOnly }
    } else if ["INSERT", "UPDATE", "DELETE", "REPLACE", "SAVEPOINT", "RELEASE"].iter().any(|k| first.eq_ignore_ascii_case(k)) { StatementKind::Write }
    else if ["CREATE", "DROP", "ALTER", "TRUNCATE", "ANALYZE", "RENAME"].iter().any(|k| first.eq_ignore_ascii_case(k)) { StatementKind::Ddl }
    else if ["SHOW", "DESCRIBE", "DESC", "EXPLAIN"].iter().any(|k| first.eq_ignore_ascii_case(k)) { StatementKind::ReadOnly }
    else if first.eq_ignore_ascii_case("PREPARE") || first.eq_ignore_ascii_case("DEALLOCATE") || first.eq_ignore_ascii_case("EXECUTE") || first.eq_ignore_ascii_case("EXEC") { StatementKind::Prepared }
    else if first.eq_ignore_ascii_case("BEGIN") || first.eq_ignore_ascii_case("START") { StatementKind::TxBegin { read_only: has_kw(sql, &["READ", "ONLY"]) } }
    else if first.eq_ignore_ascii_case("COMMIT") { StatementKind::TxCommit }
    else if first.eq_ignore_ascii_case("ROLLBACK") { if has_kw(sql, &["TO"]) { StatementKind::Write } else { StatementKind::TxRollback } }
    else if first.eq_ignore_ascii_case("USE") { StatementKind::UseDatabase }
    else { parse_sql(sql).ok().and_then(|s| s.first().map(classify_statement)).unwrap_or(StatementKind::Write) }
}

fn set_expr_has_locks(body: &sqlparser::ast::SetExpr) -> bool {
    match body {
        sqlparser::ast::SetExpr::Query(q) => query_has_locks(q),
        sqlparser::ast::SetExpr::SetOperation { left, right, .. } => set_expr_has_locks(left) || set_expr_has_locks(right),
        _ => false,
    }
}

fn query_has_locks(q: &sqlparser::ast::Query) -> bool {
    q.locks.iter().any(|l| matches!(l.lock_type, LockType::Update | LockType::Share)) || set_expr_has_locks(&q.body)
}

pub fn classify_statement(stmt: &Statement) -> StatementKind {
    match stmt {
        Statement::Query(q) => if query_has_locks(q) { StatementKind::Write } else { StatementKind::ReadOnly },
        Statement::Explain { .. } | Statement::ExplainTable { .. } | Statement::ShowTables { .. } | Statement::ShowDatabases { .. }
        | Statement::ShowSchemas { .. } | Statement::ShowCreate { .. } | Statement::ShowColumns { .. } | Statement::ShowVariables { .. }
        | Statement::ShowStatus { .. } | Statement::ShowVariable { .. } | Statement::ShowViews { .. } | Statement::ShowCollation { .. } => StatementKind::ReadOnly,
        Statement::Prepare { .. } | Statement::Deallocate { .. } | Statement::Execute { .. } => StatementKind::Prepared,
        Statement::Use(_) => StatementKind::UseDatabase,
        Statement::StartTransaction { modes, .. } => StatementKind::TxBegin { read_only: modes.iter().any(|m| format!("{m:?}").to_ascii_uppercase().contains("READONLY")) },
        Statement::Commit { .. } => StatementKind::TxCommit,
        Statement::Rollback { savepoint: None, .. } => StatementKind::TxRollback,
        Statement::CreateTable(_) | Statement::CreateDatabase { .. } | Statement::CreateIndex(_) | Statement::CreateView(_)
        | Statement::CreateTrigger(_) | Statement::DropTrigger(_) | Statement::Drop { .. } | Statement::AlterTable(_)
        | Statement::AlterIndex { .. } | Statement::RenameTable(_) | Statement::Analyze(_) => StatementKind::Ddl,
        _ => StatementKind::Write,
    }
}

#[derive(Debug, Clone)]
pub struct ParsedSql {
    pub statements: Vec<Statement>,
    pub inverted_index_hint: bool,
    pub max_execution_time_ms: Option<u64>,
    pub extended: Option<ExtendedCommand>,
}

pub fn parse_mysql_sql(sql: &str) -> DbResult<ParsedSql> {
    let max_execution_time_ms = extract_max_execution_time_hint(sql);
    if let Some(ext) = try_parse_extended_command(sql) {
        return Ok(ParsedSql { statements: Vec::new(), inverted_index_hint: false, max_execution_time_ms, extended: Some(ext) });
    }
    let (rewritten, inverted_index_hint) = preprocess_extended_mysql(sql)?;
    let mut statements = parse_sql(&rewritten)?;
    for stmt in &mut statements {
        let _ = visit_expressions_mut(stmt, |e| {
            if let Expr::Identifier(id) = e
                && id.quote_style.is_none()
                && let Some(num) = id.value.strip_prefix('$')
                && !num.is_empty()
                && num.bytes().all(|b| b.is_ascii_digit())
            {
                *e = Expr::Value(Value::Placeholder(id.value.clone()).into());
            }
            ControlFlow::<()>::Continue(())
        });
        if visit_expressions(stmt, |e| {
            if let Expr::Function(f) = e && object_name_last(&f.name).eq_ignore_ascii_case("__smdb_in_set") {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }).is_break() {
            return Err(DbError::Forbidden("internal function '__smdb_in_set' cannot be invoked directly".into()));
        }
    }
    Ok(ParsedSql { statements, inverted_index_hint, max_execution_time_ms, extended: None })
}

/// MySQL dialect extended with ANSI SQL `FILTER (WHERE ...)` support for aggregates and window functions.
#[derive(Debug, Default)]
struct SimpleDbDialect(MySqlDialect);

impl Dialect for SimpleDbDialect {
    fn dialect(&self) -> std::any::TypeId { self.0.dialect() }
    fn supports_filter_during_aggregation(&self) -> bool { true }
    fn supports_string_literal_table_alias(&self, explicit: bool) -> bool { self.0.supports_string_literal_table_alias(explicit) }
    fn is_identifier_start(&self, ch: char) -> bool { self.0.is_identifier_start(ch) }
    fn is_identifier_part(&self, ch: char) -> bool { self.0.is_identifier_part(ch) }
    fn is_delimited_identifier_start(&self, ch: char) -> bool { self.0.is_delimited_identifier_start(ch) }
    fn identifier_quote_style(&self, identifier: &str) -> Option<char> { self.0.identifier_quote_style(identifier) }
    fn ordered_bind_placeholder_style(&self) -> Option<BindPlaceholderStyle> { self.0.ordered_bind_placeholder_style() }
    fn supports_string_literal_backslash_escape(&self) -> bool { self.0.supports_string_literal_backslash_escape() }
    fn supports_string_literal_concatenation(&self) -> bool { self.0.supports_string_literal_concatenation() }
    fn ignores_wildcard_escapes(&self) -> bool { self.0.ignores_wildcard_escapes() }
    fn supports_numeric_prefix(&self) -> bool { self.0.supports_numeric_prefix() }
    fn supports_literal_prefix_in_qualified_name(&self) -> bool { self.0.supports_literal_prefix_in_qualified_name() }
    fn supports_bitwise_shift_operators(&self) -> bool { self.0.supports_bitwise_shift_operators() }
    fn supports_singular_value_keyword(&self) -> bool { self.0.supports_singular_value_keyword() }
    fn supports_multiline_comment_hints(&self) -> bool { self.0.supports_multiline_comment_hints() }
    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        if parser.parse_keyword(Keyword::BINARY) {
            return Some(parser.parse_subexpr(self.prec_value(sqlparser::dialect::Precedence::MulDivModOp)).map(|e| Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast, expr: Box::new(e), data_type: sqlparser::ast::DataType::Binary(None), format: None,
            }));
        }
        self.0.parse_prefix(parser)
    }
    fn parse_infix(&self, parser: &mut Parser, expr: &Expr, precedence: u8) -> Option<Result<Expr, ParserError>> { self.0.parse_infix(parser, expr, precedence) }
    fn parse_statement(&self, parser: &mut Parser) -> Option<Result<Statement, ParserError>> { self.0.parse_statement(parser) }
    fn require_interval_qualifier(&self) -> bool { self.0.require_interval_qualifier() }
    fn supports_limit_comma(&self) -> bool { self.0.supports_limit_comma() }
    fn supports_create_table_select(&self) -> bool { self.0.supports_create_table_select() }
    fn supports_insert_set(&self) -> bool { self.0.supports_insert_set() }
    fn supports_user_host_grantee(&self) -> bool { self.0.supports_user_host_grantee() }
    fn is_table_factor_alias(&self, explicit: bool, kw: &Keyword, parser: &mut Parser) -> bool { self.0.is_table_factor_alias(explicit, kw, parser) }
    fn supports_table_hints(&self) -> bool { self.0.supports_table_hints() }
    fn requires_single_line_comment_whitespace(&self) -> bool { self.0.requires_single_line_comment_whitespace() }
    fn supports_hash_comment(&self) -> bool { self.0.supports_hash_comment() }
    fn supports_match_against(&self) -> bool { self.0.supports_match_against() }
    fn supports_select_modifiers(&self) -> bool { self.0.supports_select_modifiers() }
    fn supports_set_names(&self) -> bool { self.0.supports_set_names() }
    fn supports_comma_separated_set_assignments(&self) -> bool { self.0.supports_comma_separated_set_assignments() }
    fn supports_alter_column_position(&self) -> bool { self.0.supports_alter_column_position() }
    fn supports_update_order_by(&self) -> bool { self.0.supports_update_order_by() }
    fn supports_data_type_signed_suffix(&self) -> bool { self.0.supports_data_type_signed_suffix() }
    fn supports_data_type_zerofill_suffix(&self) -> bool { self.0.supports_data_type_zerofill_suffix() }
    fn supports_cross_join_constraint(&self) -> bool { self.0.supports_cross_join_constraint() }
    fn supports_double_ampersand_operator(&self) -> bool { self.0.supports_double_ampersand_operator() }
    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> { self.0.get_next_precedence(parser) }
    fn supports_binary_kw_as_cast(&self) -> bool { self.0.supports_binary_kw_as_cast() }
    fn supports_table_partitions(&self) -> bool { self.0.supports_table_partitions() }
    fn supports_comment_optimizer_hint(&self) -> bool { self.0.supports_comment_optimizer_hint() }
    fn supports_constraint_keyword_without_name(&self) -> bool { self.0.supports_constraint_keyword_without_name() }
    fn supports_key_column_option(&self) -> bool { self.0.supports_key_column_option() }
    fn supports_group_by_with_modifier(&self) -> bool { self.0.supports_group_by_with_modifier() }
    fn supports_left_associative_joins_without_parens(&self) -> bool { self.0.supports_left_associative_joins_without_parens() }
}

const MAX_SQL_PAREN_DEPTH: usize = 64;
const MAX_SQL_SET_OP_CHAIN: usize = 64;
const MAX_SQL_EXPR_OP_CHAIN: usize = 512;

fn check_sql_token_complexity(tokens: &[TokenWithSpan]) -> DbResult<()> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum NestKind { Paren, Case }
    let mut nest_stack: Vec<NestKind> = Vec::new();
    let mut expr_ops: Vec<usize> = vec![0];
    let mut set_ops: Vec<usize> = vec![0];
    let bump_op = |expr_ops: &mut [usize]| -> DbResult<()> {
        if let Some(top) = expr_ops.last_mut() {
            *top += 1;
            if *top > MAX_SQL_EXPR_OP_CHAIN {
                return Err(DbError::SyntaxError(format!(
                    "SQL expression operator chain exceeds limit ({MAX_SQL_EXPR_OP_CHAIN})"
                )));
            }
        }
        Ok(())
    };
    for tw in tokens {
        match &tw.token {
            Token::LParen | Token::LBracket => {
                if nest_stack.len() >= MAX_SQL_PAREN_DEPTH {
                    return Err(DbError::SyntaxError(format!(
                        "SQL nesting depth exceeds limit ({MAX_SQL_PAREN_DEPTH})"
                    )));
                }
                nest_stack.push(NestKind::Paren);
                expr_ops.push(0);
                set_ops.push(0);
            }
            Token::RParen | Token::RBracket => {
                while let Some(NestKind::Case) = nest_stack.last() {
                    nest_stack.pop();
                    expr_ops.pop();
                }
                if matches!(nest_stack.last(), Some(NestKind::Paren)) {
                    nest_stack.pop();
                    expr_ops.pop();
                    set_ops.pop();
                }
            }
            Token::Comma | Token::SemiColon => {
                if let Some(top) = expr_ops.last_mut() { *top = 0; }
                if matches!(tw.token, Token::SemiColon) && let Some(top) = set_ops.last_mut() {
                    *top = 0;
                }
            }
            Token::Word(w) => match w.keyword {
                Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT => {
                    if let Some(top) = expr_ops.last_mut() { *top = 0; }
                    if let Some(top) = set_ops.last_mut() {
                        *top += 1;
                        if *top > MAX_SQL_SET_OP_CHAIN {
                            return Err(DbError::SyntaxError(format!(
                                "SQL set-operation chain exceeds limit ({MAX_SQL_SET_OP_CHAIN})"
                            )));
                        }
                    }
                }
                Keyword::CASE => {
                    if nest_stack.len() >= MAX_SQL_PAREN_DEPTH {
                        return Err(DbError::SyntaxError(format!(
                            "SQL nesting depth exceeds limit ({MAX_SQL_PAREN_DEPTH})"
                        )));
                    }
                    nest_stack.push(NestKind::Case);
                    expr_ops.push(0);
                }
                Keyword::WHEN | Keyword::THEN | Keyword::ELSE => {
                    if matches!(nest_stack.last(), Some(NestKind::Case))
                        && let Some(top) = expr_ops.last_mut()
                    {
                        *top = 0;
                    }
                }
                Keyword::END => {
                    if matches!(nest_stack.last(), Some(NestKind::Case)) {
                        nest_stack.pop();
                        expr_ops.pop();
                    }
                }
                Keyword::SELECT | Keyword::FROM | Keyword::WHERE | Keyword::SET | Keyword::VALUES
                | Keyword::HAVING | Keyword::ORDER | Keyword::GROUP | Keyword::ON | Keyword::JOIN
                | Keyword::LIMIT | Keyword::OFFSET => {
                    if let Some(top) = expr_ops.last_mut() { *top = 0; }
                }
                Keyword::AND | Keyword::OR | Keyword::XOR | Keyword::NOT | Keyword::LIKE
                | Keyword::ILIKE | Keyword::BETWEEN | Keyword::IS | Keyword::IN
                | Keyword::COLLATE | Keyword::DIV | Keyword::MOD | Keyword::REGEXP
                | Keyword::RLIKE => {
                    bump_op(&mut expr_ops)?;
                }
                _ => {}
            },
            Token::Plus | Token::Minus | Token::Mul | Token::Div | Token::Mod | Token::Eq
            | Token::DoubleEq | Token::Spaceship | Token::Neq | Token::Lt | Token::LtEq
            | Token::Gt | Token::GtEq | Token::Arrow | Token::LongArrow | Token::StringConcat
            | Token::Ampersand | Token::Pipe | Token::Caret | Token::ShiftLeft
            | Token::ShiftRight | Token::Tilde | Token::ExclamationMark => {
                bump_op(&mut expr_ops)?;
            }
            _ => {}
        }
    }
    Ok(())
}

pub fn parse_sql(sql: &str) -> DbResult<Vec<Statement>> {
    let dialect = SimpleDbDialect::default();
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| DbError::SyntaxError(e.to_string()))?;
    check_sql_token_complexity(&tokens)?;
    Parser::new(&dialect)
        .with_recursion_limit(MAX_SQL_PAREN_DEPTH)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|e| DbError::SyntaxError(e.to_string()))
}

fn unquote_ident(tok: &str) -> String {
    let t = tok.trim();
    if t.len() >= 2 && ((t.starts_with('`') && t.ends_with('`')) || (t.starts_with('"') && t.ends_with('"'))) {
        let inner = &t[1..t.len() - 1];
        if t.starts_with('`') { inner.replace("``", "`") } else { inner.replace("\"\"", "\"") }
    } else {
        t.to_string()
    }
}

fn unquote_sql_string(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.len() < 2 { return None; }
    let q = s.as_bytes()[0];
    if (q != b'\'' && q != b'"') || s.as_bytes()[s.len() - 1] != q { return None; }
    let inner = &s[1..s.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(n) = chars.next() {
                match n {
                    'n' => out.push('\n'), 'r' => out.push('\r'), 't' => out.push('\t'),
                    '0' => out.push('\0'), other => out.push(other),
                }
            }
        } else if c as u32 == q as u32 && chars.peek().copied() == Some(q as char) {
            chars.next();
            out.push(q as char);
        } else {
            out.push(c);
        }
    }
    Some(out)
}

fn split_simple_tokens(sql: &str) -> Vec<String> {
    let mut toks = Vec::new();
    let b = sql.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i].is_ascii_whitespace() || b[i] == b';' { i += 1; continue; }
        if b[i] == b'`' || b[i] == b'\'' || b[i] == b'"' {
            let q = b[i];
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\\' && q != b'`' { i = (i + 2).min(b.len()); continue; }
                if b[i] == q { i += 1; if i < b.len() && b[i] == q { i += 1; continue; } break; }
                i += 1;
            }
            toks.push(sql[s..i].to_string());
            continue;
        }
        let s = i;
        while i < b.len() && !b[i].is_ascii_whitespace() && b[i] != b';' { i += 1; }
        toks.push(sql[s..i].to_string());
    }
    toks
}

fn try_parse_extended_command(sql: &str) -> Option<ExtendedCommand> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() { return None; }
    let toks = split_simple_tokens(trimmed);
    if toks.len() < 2 { return None; }
    // ALTER TABLE <tbl> RENAME INDEX|KEY <old> TO <new>
    if toks.len() == 8
        && toks[0].eq_ignore_ascii_case("ALTER")
        && toks[1].eq_ignore_ascii_case("TABLE")
        && toks[3].eq_ignore_ascii_case("RENAME")
        && (toks[4].eq_ignore_ascii_case("INDEX") || toks[4].eq_ignore_ascii_case("KEY"))
        && toks[6].eq_ignore_ascii_case("TO")
    {
        let (database, table) = if let Some((d, t)) = toks[2].split_once('.') {
            if t.contains('.') { return None; }
            (Some(unquote_ident(d)), unquote_ident(t))
        } else {
            (None, unquote_ident(&toks[2]))
        };
        return Some(ExtendedCommand::RenameIndex {
            database,
            table,
            old_name: unquote_ident(&toks[5]),
            new_name: unquote_ident(&toks[7]),
        });
    }
    if !toks[0].eq_ignore_ascii_case("SHOW") { return None; }
    // SHOW ENGINES
    if toks.len() == 2 && toks[1].eq_ignore_ascii_case("ENGINES") {
        return Some(ExtendedCommand::ShowEngines);
    }
    // SHOW CREATE DATABASE|SCHEMA <db>
    if toks.len() == 4
        && toks[1].eq_ignore_ascii_case("CREATE")
        && (toks[2].eq_ignore_ascii_case("DATABASE") || toks[2].eq_ignore_ascii_case("SCHEMA"))
    {
        return Some(ExtendedCommand::ShowCreateDatabase { database: unquote_ident(&toks[3]) });
    }
    // SHOW INDEX|INDEXES|KEYS FROM|IN <tbl> [FROM|IN <db>]
    if toks.len() >= 4
        && (toks[1].eq_ignore_ascii_case("INDEX") || toks[1].eq_ignore_ascii_case("INDEXES") || toks[1].eq_ignore_ascii_case("KEYS"))
        && (toks[2].eq_ignore_ascii_case("FROM") || toks[2].eq_ignore_ascii_case("IN"))
    {
        let (db_from_qual, tbl) = if let Some((d, t)) = toks[3].split_once('.') {
            (Some(unquote_ident(d)), unquote_ident(t))
        } else {
            (None, unquote_ident(&toks[3]))
        };
        let db = if toks.len() >= 6 && (toks[4].eq_ignore_ascii_case("FROM") || toks[4].eq_ignore_ascii_case("IN")) {
            Some(unquote_ident(&toks[5]))
        } else {
            db_from_qual
        };
        return Some(ExtendedCommand::ShowIndexes { table: tbl, database: db });
    }
    let parse_from_like = |slice: &[String]| {
        let (mut db, mut like, mut i) = (None, None, 0);
        while i < slice.len() {
            if (slice[i].eq_ignore_ascii_case("FROM") || slice[i].eq_ignore_ascii_case("IN")) && i + 1 < slice.len() {
                db = Some(unquote_ident(&slice[i + 1])); i += 2;
            } else if slice[i].eq_ignore_ascii_case("LIKE") && i + 1 < slice.len() {
                like = unquote_sql_string(&slice[i + 1]); i += 2;
            } else { i += 1; }
        }
        (db, like)
    };
    if toks.len() >= 3 && toks[1].eq_ignore_ascii_case("TABLE") && toks[2].eq_ignore_ascii_case("STATUS") {
        let (database, like) = parse_from_like(&toks[3..]);
        return Some(ExtendedCommand::ShowTableStatus { database, like });
    }
    if toks.len() >= 2 && toks[1].eq_ignore_ascii_case("TRIGGERS") {
        let (database, like) = parse_from_like(&toks[2..]);
        return Some(ExtendedCommand::ShowTriggers { database, like });
    }
    None
}

fn rewrite_mysql_prepare(sql: &str) -> DbResult<Option<(String, bool)>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let toks = split_simple_tokens(trimmed);
    if toks.len() < 4 || !toks[0].eq_ignore_ascii_case("PREPARE") || !toks[2].eq_ignore_ascii_case("FROM") {
        return Ok(None);
    }
    let name = unquote_ident(&toks[1]);
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$') {
        return Err(DbError::SyntaxError(format!("invalid PREPARE statement name '{name}'")));
    }
    let inner_tok = toks[3..].join(" ");
    let inner = unquote_sql_string(&inner_tok).ok_or_else(|| DbError::SyntaxError("PREPARE ... FROM expects a SQL string literal".into()))?;
    let (inner_rw, hint) = preprocess_mysql_body(&inner);
    Ok(Some((format!("PREPARE `{name}` AS {inner_rw}"), hint)))
}

fn preprocess_mysql_body(sql: &str) -> (String, bool) {
    let (mut hint, mut out) = (false, sql.trim().to_string());
    if out.as_bytes().get(..22).is_some_and(|b| b.eq_ignore_ascii_case(b"CREATE INVERTED INDEX ")) { hint = true; out = format!("CREATE INDEX {}", &out[22..]); }
    let tr = out.trim_end().trim_end_matches(';').trim_end();
    if has_kw(tr, &["CREATE", "INDEX"]) || has_kw(tr, &["CREATE", "UNIQUE", "INDEX"]) {
        for sfx in [" USING INVERTED", " USING GIN"] {
            if tr.len() > sfx.len() && tr.as_bytes().get(tr.len() - sfx.len()..).is_some_and(|b| b.eq_ignore_ascii_case(sfx.as_bytes())) {
                hint = true; out = tr[..tr.len() - sfx.len()].to_string(); break;
            }
        }
    }
    if has_kw(&out, &["MEMBER", "OF"]) { out = rewrite_member_of(&out); }
    if (has_kw(&out, &["CREATE", "TRIGGER"]) || has_kw(&out, &["CREATE", "OR", "REPLACE", "TRIGGER"])) && let Some((_, end_pos)) = find_keyword_seq_span(&out, &["FOR", "EACH", "ROW"]) {
        let body = out[end_pos..].trim().trim_end_matches(';').trim();
        let ub = body.to_ascii_uppercase();
        if !body.is_empty() && !ub.starts_with("BEGIN") && !ub.starts_with("EXECUTE") { out = format!("{} BEGIN {}; END", &out[..end_pos], body); }
    }
    (out, hint)
}

fn preprocess_extended_mysql(sql: &str) -> DbResult<(String, bool)> {
    if let Some((rewritten_prep, hint)) = rewrite_mysql_prepare(sql)? {
        return Ok((rewritten_prep, hint));
    }
    Ok(preprocess_mysql_body(sql))
}

fn rewrite_member_of(sql: &str) -> String {
    let mut cur = sql.to_string();
    loop {
        let Some((ms, me)) = find_keyword_seq_span(&cur, &["MEMBER", "OF"]) else { return cur; };
        let (before, after) = (&cur[..ms], cur[me..].trim_start());
        if !after.starts_with('(') { return cur; }
        let lhs_s = find_lhs_start(before);
        let (mut depth, mut in_q, mut close, mut chars) = (0i32, false, None, after.char_indices().peekable());
        while let Some((i, ch)) = chars.next() {
            if in_q {
                if ch == '\\' { let _ = chars.next(); }
                else if ch == '\'' { if chars.peek().is_some_and(|&(_, nc)| nc == '\'') { let _ = chars.next(); } else { in_q = false; } }
            } else if ch == '\'' { in_q = true; }
            else if ch == '(' { depth += 1; }
            else if ch == ')' { depth -= 1; if depth == 0 { close = Some(i); break; } }
        }
        let Some(c) = close else { return cur; };
        cur = format!("{} __json_member_of({}, {}) {}", &before[..lhs_s], before[lhs_s..].trim(), &after[1..c], &after[c + 1..]);
    }
}

fn find_lhs_start(before: &str) -> usize {
    let (b, mut i, mut in_q, mut depth) = (before.as_bytes(), before.len(), false, 0i32);
    while i > 0 && b[i - 1].is_ascii_whitespace() { i -= 1; }
    while i > 0 {
        let ch = b[i - 1];
        if ch == b'\'' {
            let mut bs = 0usize;
            let mut j = i - 1;
            while j > 0 && b[j - 1] == b'\\' { bs += 1; j -= 1; }
            if bs.is_multiple_of(2) { in_q = !in_q; }
        } else if !in_q {
            if ch == b')' { depth += 1; }
            else if ch == b'(' { if depth == 0 { return i; } depth -= 1; }
            else if depth == 0 && matches!(ch, b',' | b';') { return i; }
            else if depth == 0 && ch.is_ascii_whitespace() {
                let pfx = before[..i].trim_end();
                for kw in ["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "SELECT", "WHEN", "THEN", "ELSE"] {
                    if pfx.len() >= kw.len()
                        && pfx.as_bytes().get(pfx.len() - kw.len()..).is_some_and(|x| x.eq_ignore_ascii_case(kw.as_bytes()))
                        && (pfx.len() == kw.len() || !(pfx.as_bytes()[pfx.len() - kw.len() - 1].is_ascii_alphanumeric() || pfx.as_bytes()[pfx.len() - kw.len() - 1] == b'_'))
                    {
                        return i;
                    }
                }
            }
        }
        i -= 1;
    }
    0
}
