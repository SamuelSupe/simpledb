use crate::expr::object_name_last;
use simpledb_common::{DbError, DbResult};
use sqlparser::ast::{
    Expr, LockType, SetExpr, Statement, Value, visit_expressions, visit_expressions_mut,
};
use sqlparser::dialect::{BindPlaceholderStyle, Dialect, MySqlDialect, Precedence};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use std::ops::ControlFlow;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind {
    ReadOnly,
    Write,
    Ddl,
    TxBegin { read_only: bool },
    TxCommit,
    TxRollback,
    UseDatabase,
    Prepared,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedPartitionKind {
    Hash {
        columns: Vec<String>,
        algo: simpledb_catalog::HashAlgo,
        num_partitions: u32,
    },
    Key {
        columns: Vec<String>,
        num_partitions: u32,
    },
    Range {
        column: String,
        /// `(partition_name, Some(expr_sql) | None for MAXVALUE)`
        ranges: Vec<(String, Option<String>)>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedPartitionClause {
    pub kind: ParsedPartitionKind,
    pub partition_group: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ExtendedCommand {
    RenameIndex {
        database: Option<String>,
        table: String,
        old_name: String,
        new_name: String,
    },
    ShowIndexes {
        table: String,
        database: Option<String>,
    },
    ShowTableStatus {
        database: Option<String>,
        like: Option<String>,
    },
    ShowTriggers {
        database: Option<String>,
        like: Option<String>,
    },
    ShowEngines,
    ShowCreateDatabase {
        database: String,
    },
    ShowPartitions {
        database: Option<String>,
        table: String,
    },
    ExplainDistributed {
        inner_sql: String,
    },
    SplitPartition {
        database: Option<String>,
        table: String,
        target_partition: String,
        split_at_sql: String,
        left_name: String,
        right_name: String,
        target_cell: Option<String>,
    },
    CreateGlobalIndex {
        unique: bool,
        index_name: String,
        database: Option<String>,
        table: String,
        columns: Vec<String>,
    },
}
#[derive(Debug, Clone)]
pub struct ParsedSql {
    pub statements: Vec<Statement>,
    pub inverted_index_hint: bool,
    pub max_execution_time_ms: Option<u64>,
    pub extended: Option<ExtendedCommand>,
    pub partition_clause: Option<ParsedPartitionClause>,
}
fn skip_quoted(sql: &str, mut pos: usize) -> usize {
    let (b, q) = (sql.as_bytes(), sql.as_bytes()[pos]);
    pos += 1;
    while pos < b.len() {
        if b[pos] == b'\\' && q != b'`' {
            pos += 1;
            if pos < b.len() {
                pos += sql[pos..].chars().next().map_or(1, char::len_utf8);
            }
            continue;
        }
        if b[pos] == q {
            pos += 1;
            if b.get(pos) == Some(&q) {
                pos += 1;
                continue;
            }
            break;
        }
        pos += sql[pos..].chars().next().map_or(1, char::len_utf8);
    }
    pos
}
#[inline]
fn is_dash_comment(b: &[u8], i: usize) -> bool {
    b[i] == b'-'
        && b.get(i + 1) == Some(&b'-')
        && b.get(i + 2)
            .is_none_or(|&c| c.is_ascii_whitespace() || c.is_ascii_control())
}
struct SqlWords<'a> {
    sql: &'a str,
    bytes: &'a [u8],
    pos: usize,
}
impl<'a> SqlWords<'a> {
    fn new(sql: &'a str) -> Self {
        Self {
            sql,
            bytes: sql.as_bytes(),
            pos: 0,
        }
    }
    fn next_word(&mut self) -> Option<(usize, usize, &'a str, bool, bool)> {
        let (b, mut punct, mut after_dot) = (self.bytes, false, false);
        while self.pos < b.len() {
            match b[self.pos] {
                c if c.is_ascii_whitespace() => self.pos += 1,
                b'#' => {
                    self.pos += 1;
                    while self.pos < b.len() && b[self.pos] != b'\n' {
                        self.pos += 1;
                    }
                }
                b'-' if is_dash_comment(b, self.pos) => {
                    self.pos += 2;
                    while self.pos < b.len() && b[self.pos] != b'\n' {
                        self.pos += 1;
                    }
                }
                b'/' if b.get(self.pos + 1) == Some(&b'*') => {
                    self.pos += 2;
                    if b.get(self.pos) == Some(&b'!') {
                        self.pos += 1;
                        let mut d = 0;
                        while d < 6 && b.get(self.pos).is_some_and(u8::is_ascii_digit) {
                            self.pos += 1;
                            d += 1;
                        }
                    } else {
                        while self.pos + 1 < b.len()
                            && !(b[self.pos] == b'*' && b[self.pos + 1] == b'/')
                        {
                            self.pos += 1;
                        }
                        self.pos = (self.pos + 2).min(b.len());
                    }
                }
                b'*' if b.get(self.pos + 1) == Some(&b'/') => self.pos += 2,
                b'\'' | b'"' | b'`' => {
                    punct = true;
                    after_dot = false;
                    self.pos = skip_quoted(self.sql, self.pos);
                }
                c if c.is_ascii_alphanumeric() || c == b'_' => {
                    let s = self.pos;
                    while self.pos < b.len()
                        && (b[self.pos].is_ascii_alphanumeric() || b[self.pos] == b'_')
                    {
                        self.pos += 1;
                    }
                    return Some((
                        s,
                        self.pos,
                        std::str::from_utf8(&b[s..self.pos]).unwrap_or(""),
                        punct,
                        after_dot,
                    ));
                }
                b'.' => {
                    punct = true;
                    after_dot = true;
                    self.pos += 1;
                }
                _ => {
                    punct = true;
                    after_dot = false;
                    self.pos += self.sql[self.pos..]
                        .chars()
                        .next()
                        .map_or(1, char::len_utf8);
                }
            }
        }
        None
    }
}
fn find_keyword_seq_span(sql: &str, seq: &[&str]) -> Option<(usize, usize)> {
    let (mut w, mut m, mut start) = (SqlWords::new(sql), 0usize, 0usize);
    while let Some((s, e, tok, punct, after_dot)) = w.next_word() {
        if m > 0 && punct {
            m = 0;
        }
        if m == 0 && after_dot {
            continue;
        }
        if tok.eq_ignore_ascii_case(seq[m]) {
            if m == 0 {
                start = s;
            }
            m += 1;
            if m == seq.len() {
                return Some((start, e));
            }
        } else if !after_dot && tok.eq_ignore_ascii_case(seq[0]) {
            start = s;
            m = 1;
        } else {
            m = 0;
        }
    }
    None
}
#[inline]
fn has_kw(sql: &str, seq: &[&str]) -> bool {
    find_keyword_seq_span(sql, seq).is_some()
}
fn extract_max_execution_time_hint(sql: &str) -> Option<u64> {
    let (b, mut i) = (sql.as_bytes(), 0);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(sql, i),
            b'#' => {
                i += 1;
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'-' if is_dash_comment(b, i) => {
                i += 2;
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') && b.get(i + 2) == Some(&b'+') => {
                let start = i + 3;
                let Some(rel) = sql[start..].find("*/") else {
                    break;
                };
                let hint = &sql[start..start + rel];
                if let Some(pos) = hint.to_ascii_uppercase().find("MAX_EXECUTION_TIME")
                    && let Some(rest) = hint[pos + 18..].trim_start().strip_prefix('(')
                    && let Some(close) = rest.find(')')
                    && let Ok(ms) = rest[..close].trim().parse::<u64>()
                {
                    return Some(ms);
                }
                i = start + rel + 2;
            }
            _ => i += 1,
        }
    }
    None
}
// BUG-40b: Classify GET_LOCK / RELEASE_LOCK / LAST_INSERT_ID as writer queries.
#[inline]
fn is_writer_fn(name: &str) -> bool {
    name.eq_ignore_ascii_case("LAST_INSERT_ID")
        || name.eq_ignore_ascii_case("GET_LOCK")
        || name.eq_ignore_ascii_case("RELEASE_LOCK")
}
fn query_requires_writer(mut words: SqlWords<'_>, with: bool) -> bool {
    let mut prev = [""; 3];
    while let Some((_, _, tok, punct, qualified)) = words.next_word() {
        if punct {
            prev = [""; 3];
        }
        if qualified {
            continue;
        }
        if is_writer_fn(tok)
            || (with
                && ["INSERT", "UPDATE", "DELETE", "REPLACE"]
                    .iter()
                    .any(|k| tok.eq_ignore_ascii_case(k)))
            || (prev[2].eq_ignore_ascii_case("FOR")
                && (tok.eq_ignore_ascii_case("UPDATE") || tok.eq_ignore_ascii_case("SHARE")))
            || (tok.eq_ignore_ascii_case("MODE")
                && prev[2].eq_ignore_ascii_case("SHARE")
                && prev[1].eq_ignore_ascii_case("IN")
                && prev[0].eq_ignore_ascii_case("LOCK"))
        {
            return true;
        }
        prev = [prev[1], prev[2], tok];
    }
    false
}
/// Limit the number of results a single request can retain, just like /v1/query/batch.
pub const MAX_BATCH_STATEMENTS: usize = 4096;

/// Return slices of the original SQL. Each slice still goes through the normal
/// parser, including its MySQL extensions, hints and per-statement limits.
pub fn split_sql_statements(sql: &str) -> DbResult<Option<Vec<&str>>> {
    if !sql.contains(';') {
        return Ok(None);
    }
    let mut parts = statement_slices(sql);
    let (Some(first), Some(second)) = (parts.next(), parts.next()) else {
        return Ok(None);
    };
    let mut statements = vec![first, second];
    for part in parts {
        if statements.len() == MAX_BATCH_STATEMENTS {
            return Err(DbError::QueryLimitExceeded(format!(
                "query exceeds maximum statement limit ({MAX_BATCH_STATEMENTS})"
            )));
        }
        statements.push(part);
    }
    Ok(Some(statements))
}

fn statement_slices(sql: &str) -> impl Iterator<Item = &str> {
    let (b, mut i) = (sql.as_bytes(), 0);
    std::iter::from_fn(move || {
        let (mut start, mut has_token) = (i, false);
        let mut trigger_body = None;
        while i < b.len() {
            match b[i] {
                b' ' | b'\t' | b'\r' | b'\n' => i += 1,
                b'\'' | b'"' | b'`' => {
                    has_token = true;
                    i = skip_quoted(sql, i);
                }
                b'#' | b'-' if b[i] == b'#' || is_dash_comment(b, i) => {
                    while i < b.len() && b[i] != b'\n' {
                        i += 1;
                    }
                }
                b'/' if b.get(i + 1) == Some(&b'*') => {
                    if let Some(end) = sql[i + 2..].find("*/") {
                        i += end + 4;
                    } else {
                        // Let the parser report the unterminated comment.
                        has_token = true;
                        i = b.len();
                    }
                }
                b';' => {
                    let end = i;
                    i += 1;
                    if !has_token {
                        start = i;
                        continue;
                    }
                    // Keep the separators inside CREATE TRIGGER ... BEGIN ... END.
                    // END in a CASE expression does not follow a statement separator.
                    if *trigger_body.get_or_insert_with(|| {
                        find_keyword_seq_span(&sql[start..end], &["FOR", "EACH", "ROW", "BEGIN"])
                            .is_some()
                    }) {
                        if matches!(SqlWords::new(&sql[i..]).next_word(),
                            Some((_, _, word, false, false)) if word.eq_ignore_ascii_case("END"))
                        {
                            trigger_body = Some(false);
                        }
                        continue;
                    }
                    return Some(sql[start..end].trim());
                }
                _ => {
                    has_token = true;
                    i += 1;
                }
            }
        }
        has_token.then(|| sql[start..].trim())
    })
}

pub fn classify_sql(sql: &str) -> StatementKind {
    // A read prefix must never route a later mutation to a replica.
    if sql.contains(';') {
        let mut parts = statement_slices(sql);
        if let (Some(first), Some(second)) = (parts.next(), parts.next()) {
            return if [first, second]
                .into_iter()
                .chain(parts)
                .all(|s| classify_single(s) == StatementKind::ReadOnly)
            {
                StatementKind::ReadOnly
            } else {
                StatementKind::Write
            };
        }
    }
    classify_single(sql)
}
fn classify_single(sql: &str) -> StatementKind {
    let mut words = SqlWords::new(sql);
    let Some((_, _, first, _, _)) = words.next_word() else {
        return StatementKind::ReadOnly;
    };
    if first.eq_ignore_ascii_case("SELECT") || first.eq_ignore_ascii_case("WITH") {
        if query_requires_writer(words, first.eq_ignore_ascii_case("WITH")) {
            StatementKind::Write
        } else {
            StatementKind::ReadOnly
        }
    } else if [
        "INSERT",
        "UPDATE",
        "DELETE",
        "REPLACE",
        "SAVEPOINT",
        "RELEASE",
    ]
    .iter()
    .any(|k| first.eq_ignore_ascii_case(k))
    {
        StatementKind::Write
    } else if ["CREATE", "DROP", "ALTER", "TRUNCATE", "ANALYZE", "RENAME"]
        .iter()
        .any(|k| first.eq_ignore_ascii_case(k))
    {
        StatementKind::Ddl
    } else if ["SHOW", "DESCRIBE", "DESC", "EXPLAIN"]
        .iter()
        .any(|k| first.eq_ignore_ascii_case(k))
    {
        StatementKind::ReadOnly
    } else if ["PREPARE", "DEALLOCATE", "EXECUTE", "EXEC"]
        .iter()
        .any(|k| first.eq_ignore_ascii_case(k))
    {
        StatementKind::Prepared
    } else if first.eq_ignore_ascii_case("BEGIN") || first.eq_ignore_ascii_case("START") {
        StatementKind::TxBegin {
            read_only: has_kw(sql, &["READ", "ONLY"]),
        }
    } else if first.eq_ignore_ascii_case("COMMIT") {
        StatementKind::TxCommit
    } else if first.eq_ignore_ascii_case("ROLLBACK") {
        if has_kw(sql, &["TO"]) {
            StatementKind::Write
        } else {
            StatementKind::TxRollback
        }
    } else if first.eq_ignore_ascii_case("USE") {
        StatementKind::UseDatabase
    } else {
        parse_sql(sql)
            .ok()
            .and_then(|s| s.first().map(classify_statement))
            .unwrap_or(StatementKind::Write)
    }
}
fn query_has_locks(q: &sqlparser::ast::Query) -> bool {
    fn tf(f: &sqlparser::ast::TableFactor) -> bool {
        match f {
            sqlparser::ast::TableFactor::Derived { subquery, .. } => query_has_locks(subquery),
            sqlparser::ast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                tf(&table_with_joins.relation)
                    || table_with_joins.joins.iter().any(|j| tf(&j.relation))
            }
            _ => false,
        }
    }
    fn se(b: &SetExpr) -> bool {
        match b {
            SetExpr::Query(q) => query_has_locks(q),
            SetExpr::SetOperation { left, right, .. } => se(left) || se(right),
            SetExpr::Select(s) => s
                .from
                .iter()
                .any(|t| tf(&t.relation) || t.joins.iter().any(|j| tf(&j.relation))),
            _ => false,
        }
    }
    let expr_locked = visit_expressions(q, |e| match e {
        Expr::Subquery(sq) | Expr::Exists { subquery: sq, .. } if query_has_locks(sq) => {
            ControlFlow::Break(())
        }
        Expr::In {
            target: sqlparser::ast::InTarget::Subquery(sq),
            ..
        } if query_has_locks(sq) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break();
    q.locks
        .iter()
        .any(|l| matches!(l.lock_type, LockType::Update | LockType::Share))
        || q.with
            .as_ref()
            .is_some_and(|w| w.cte_tables.iter().any(|c| query_has_locks(&c.query)))
        || se(&q.body)
        || expr_locked
}
pub fn classify_statement(stmt: &Statement) -> StatementKind {
    match stmt {
        Statement::Query(q) => {
            let wfn = visit_expressions(q, |e| {
                if let Expr::Function(f) = e
                    && is_writer_fn(&object_name_last(&f.name))
                {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            })
            .is_break();
            if query_has_locks(q) || wfn {
                StatementKind::Write
            } else {
                StatementKind::ReadOnly
            }
        }
        Statement::Explain { .. }
        | Statement::ExplainTable { .. }
        | Statement::ShowTables { .. }
        | Statement::ShowDatabases { .. }
        | Statement::ShowSchemas { .. }
        | Statement::ShowCreate { .. }
        | Statement::ShowColumns { .. }
        | Statement::Set(sqlparser::ast::Set::SetNames { .. })
        | Statement::ShowVariables { .. }
        | Statement::ShowStatus { .. }
        | Statement::ShowVariable { .. }
        | Statement::ShowViews { .. }
        | Statement::ShowCollation { .. } => StatementKind::ReadOnly,
        Statement::Prepare { .. } | Statement::Deallocate { .. } | Statement::Execute { .. } => {
            StatementKind::Prepared
        }
        Statement::Use(_) => StatementKind::UseDatabase,
        Statement::StartTransaction { modes, .. } => StatementKind::TxBegin {
            read_only: modes
                .iter()
                .any(|m| format!("{m:?}").to_ascii_uppercase().contains("READONLY")),
        },
        Statement::Commit { .. } => StatementKind::TxCommit,
        Statement::Rollback {
            savepoint: None, ..
        } => StatementKind::TxRollback,
        Statement::CreateTable(_)
        | Statement::CreateDatabase { .. }
        | Statement::CreateIndex(_)
        | Statement::CreateView(_)
        | Statement::CreateTrigger(_)
        | Statement::DropTrigger(_)
        | Statement::Drop { .. }
        | Statement::AlterTable(_)
        | Statement::AlterIndex { .. }
        | Statement::RenameTable(_)
        | Statement::Truncate(_)
        | Statement::Analyze(_) => StatementKind::Ddl,
        _ => StatementKind::Write,
    }
}
pub fn parse_mysql_sql(sql: &str) -> DbResult<ParsedSql> {
    let mut max_execution_time_ms = extract_max_execution_time_hint(sql);
    if let Some(ext) = try_parse_extended_command(sql) {
        return Ok(ParsedSql {
            statements: Vec::new(),
            inverted_index_hint: false,
            max_execution_time_ms,
            extended: Some(ext),
            partition_clause: None,
        });
    }
    let (sql_no_part, partition_clause) = extract_partition_clause(sql)?;
    let (rewritten, inverted_index_hint) = preprocess_extended_mysql(&sql_no_part)?;
    if max_execution_time_ms.is_none() {
        max_execution_time_ms = extract_max_execution_time_hint(&rewritten);
    }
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
            if let Expr::Function(f) = e
                && object_name_last(&f.name).eq_ignore_ascii_case("__smdb_in_set")
            {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .is_break()
        {
            return Err(DbError::Forbidden(
                "internal function '__smdb_in_set' cannot be invoked directly".into(),
            ));
        }
    }
    Ok(ParsedSql {
        statements,
        inverted_index_hint,
        max_execution_time_ms,
        extended: None,
        partition_clause,
    })
}
#[derive(Debug, Default)]
struct SimpleDbDialect(MySqlDialect);
macro_rules! fwd_bool { ($($m:ident),*) => { $(fn $m(&self) -> bool { self.0.$m() })* }; }
impl Dialect for SimpleDbDialect {
    fn dialect(&self) -> std::any::TypeId {
        self.0.dialect()
    }
    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }
    fn supports_string_literal_table_alias(&self, e: bool) -> bool {
        self.0.supports_string_literal_table_alias(e)
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        self.0.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        self.0.is_identifier_part(ch)
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.0.is_delimited_identifier_start(ch)
    }
    fn identifier_quote_style(&self, i: &str) -> Option<char> {
        self.0.identifier_quote_style(i)
    }
    fn ordered_bind_placeholder_style(&self) -> Option<BindPlaceholderStyle> {
        self.0.ordered_bind_placeholder_style()
    }
    fn is_table_factor_alias(&self, e: bool, k: &Keyword, p: &mut Parser) -> bool {
        self.0.is_table_factor_alias(e, k, p)
    }
    fn parse_infix(&self, p: &mut Parser, e: &Expr, pr: u8) -> Option<Result<Expr, ParserError>> {
        self.0.parse_infix(p, e, pr)
    }
    fn parse_statement(&self, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
        self.0.parse_statement(p)
    }
    fn get_next_precedence(&self, p: &Parser) -> Option<Result<u8, ParserError>> {
        self.0.get_next_precedence(p)
    }
    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        if parser.parse_keyword(Keyword::BINARY) {
            return Some(
                parser
                    .parse_subexpr(self.prec_value(Precedence::MulDivModOp))
                    .map(|e| Expr::Cast {
                        kind: sqlparser::ast::CastKind::Cast,
                        expr: Box::new(e),
                        data_type: sqlparser::ast::DataType::Binary(None),
                        format: None,
                    }),
            );
        }
        self.0.parse_prefix(parser)
    }
    fwd_bool!(
        supports_string_literal_backslash_escape,
        supports_string_literal_concatenation,
        ignores_wildcard_escapes,
        supports_numeric_prefix,
        supports_literal_prefix_in_qualified_name,
        supports_bitwise_shift_operators,
        supports_singular_value_keyword,
        supports_multiline_comment_hints,
        require_interval_qualifier,
        supports_limit_comma,
        supports_create_table_select,
        supports_insert_set,
        supports_user_host_grantee,
        supports_table_hints,
        requires_single_line_comment_whitespace,
        supports_hash_comment,
        supports_match_against,
        supports_select_modifiers,
        supports_set_names,
        supports_comma_separated_set_assignments,
        supports_alter_column_position,
        supports_update_order_by,
        supports_data_type_signed_suffix,
        supports_data_type_zerofill_suffix,
        supports_cross_join_constraint,
        supports_double_ampersand_operator,
        supports_binary_kw_as_cast,
        supports_table_partitions,
        supports_comment_optimizer_hint,
        supports_constraint_keyword_without_name,
        supports_key_column_option,
        supports_group_by_with_modifier,
        supports_left_associative_joins_without_parens
    );
}
const MAX_SQL_PAREN_DEPTH: usize = 64;
const MAX_SQL_SET_OP_CHAIN: usize = 64;
const MAX_SQL_EXPR_OP_CHAIN: usize = 512;
fn check_sql_token_complexity(tokens: &[TokenWithSpan]) -> DbResult<()> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Nest {
        Paren,
        Case,
    }
    let (mut nest, mut expr_ops, mut set_ops) = (Vec::new(), vec![0usize], vec![0usize]);
    let bump = |ops: &mut [usize]| {
        if let Some(t) = ops.last_mut() {
            *t += 1;
            if *t > MAX_SQL_EXPR_OP_CHAIN {
                return Err(DbError::SyntaxError(format!(
                    "SQL expression operator chain exceeds limit ({MAX_SQL_EXPR_OP_CHAIN})"
                )));
            }
            Ok(())
        } else {
            Ok(())
        }
    };
    for tw in tokens {
        match &tw.token {
            Token::LParen | Token::LBracket => {
                if nest.len() >= MAX_SQL_PAREN_DEPTH {
                    return Err(DbError::SyntaxError(format!(
                        "SQL nesting depth exceeds limit ({MAX_SQL_PAREN_DEPTH})"
                    )));
                }
                nest.push(Nest::Paren);
                expr_ops.push(0);
                set_ops.push(0);
            }
            Token::RParen | Token::RBracket => {
                while nest.last() == Some(&Nest::Case) {
                    nest.pop();
                    expr_ops.pop();
                }
                if nest.last() == Some(&Nest::Paren) {
                    nest.pop();
                    expr_ops.pop();
                    set_ops.pop();
                }
            }
            Token::Comma | Token::SemiColon => {
                if let Some(t) = expr_ops.last_mut() {
                    *t = 0;
                }
                if matches!(tw.token, Token::SemiColon)
                    && let Some(t) = set_ops.last_mut()
                {
                    *t = 0;
                }
            }
            Token::Word(w) => match w.keyword {
                Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT => {
                    if let Some(t) = expr_ops.last_mut() {
                        *t = 0;
                    }
                    if let Some(t) = set_ops.last_mut() {
                        *t += 1;
                        if *t > MAX_SQL_SET_OP_CHAIN {
                            return Err(DbError::SyntaxError(format!(
                                "SQL set-operation chain exceeds limit ({MAX_SQL_SET_OP_CHAIN})"
                            )));
                        }
                    }
                }
                Keyword::CASE => {
                    if nest.len() >= MAX_SQL_PAREN_DEPTH {
                        return Err(DbError::SyntaxError(format!(
                            "SQL nesting depth exceeds limit ({MAX_SQL_PAREN_DEPTH})"
                        )));
                    }
                    nest.push(Nest::Case);
                    expr_ops.push(0);
                }
                Keyword::WHEN | Keyword::THEN | Keyword::ELSE => {
                    if nest.last() == Some(&Nest::Case)
                        && let Some(t) = expr_ops.last_mut()
                    {
                        *t = 0;
                    }
                }
                Keyword::END => {
                    if nest.last() == Some(&Nest::Case) {
                        nest.pop();
                        expr_ops.pop();
                    }
                }
                Keyword::SELECT
                | Keyword::FROM
                | Keyword::WHERE
                | Keyword::SET
                | Keyword::VALUES
                | Keyword::HAVING
                | Keyword::ORDER
                | Keyword::GROUP
                | Keyword::ON
                | Keyword::JOIN
                | Keyword::LIMIT
                | Keyword::OFFSET => {
                    if let Some(t) = expr_ops.last_mut() {
                        *t = 0;
                    }
                }
                Keyword::AND
                | Keyword::OR
                | Keyword::XOR
                | Keyword::NOT
                | Keyword::LIKE
                | Keyword::ILIKE
                | Keyword::BETWEEN
                | Keyword::IS
                | Keyword::IN
                | Keyword::COLLATE
                | Keyword::DIV
                | Keyword::MOD
                | Keyword::REGEXP
                | Keyword::RLIKE => bump(&mut expr_ops)?,
                _ => {}
            },
            Token::Plus
            | Token::Minus
            | Token::Mul
            | Token::Div
            | Token::Mod
            | Token::Eq
            | Token::DoubleEq
            | Token::Spaceship
            | Token::Neq
            | Token::Lt
            | Token::LtEq
            | Token::Gt
            | Token::GtEq
            | Token::Arrow
            | Token::LongArrow
            | Token::StringConcat
            | Token::Ampersand
            | Token::Pipe
            | Token::Caret
            | Token::ShiftLeft
            | Token::ShiftRight
            | Token::Tilde
            | Token::ExclamationMark => bump(&mut expr_ops)?,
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
    if t.len() >= 2 && t.starts_with('`') && t.ends_with('`') {
        t[1..t.len() - 1].replace("``", "`")
    } else if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        t[1..t.len() - 1].replace("\"\"", "\"")
    } else {
        t.to_string()
    }
}
fn unquote_sql_string(raw: &str) -> Option<String> {
    let s = raw.trim();
    let q = *s.as_bytes().first()?;
    if s.len() < 2 || (q != b'\'' && q != b'"') || *s.as_bytes().last()? != q {
        return None;
    }
    let (mut out, mut chars) = (
        String::with_capacity(s.len() - 2),
        s[1..s.len() - 1].chars().peekable(),
    );
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(n) = chars.next() {
                out.push(match n {
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    '0' => '\0',
                    o => o,
                });
            }
        } else if c as u32 == q as u32 && chars.peek() == Some(&(q as char)) {
            chars.next();
            out.push(q as char);
        } else {
            out.push(c);
        }
    }
    Some(out)
}
// BUG-77: reject unquoted mid-statement `;` (prevents smuggling like `SHOW TRIGGERS; DROP TABLE t;`) and skip comments.
fn split_simple_tokens(sql: &str) -> Option<Vec<String>> {
    let (mut toks, b, mut i, mut seen_semi) = (Vec::new(), sql.as_bytes(), 0, false);
    while i < b.len() {
        match b[i] {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'#' => {
                i += 1;
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'-' if is_dash_comment(b, i) => {
                i += 2;
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i = sql[i + 2..].find("*/").map_or(b.len(), |r| i + 2 + r + 2);
            }
            b';' => {
                seen_semi = true;
                i += 1;
            }
            _ => {
                if seen_semi {
                    return None;
                }
                let s = i;
                if matches!(b[i], b'`' | b'\'' | b'"') {
                    i = skip_quoted(sql, i);
                } else {
                    while i < b.len()
                        && !b[i].is_ascii_whitespace()
                        && b[i] != b';'
                        && b[i] != b'#'
                        && !is_dash_comment(b, i)
                        && !(b[i] == b'/' && b.get(i + 1) == Some(&b'*'))
                    {
                        i += 1;
                    }
                }
                toks.push(sql[s..i].to_string());
            }
        }
    }
    Some(toks)
}
fn try_parse_extended_command(sql: &str) -> Option<ExtendedCommand> {
    let toks = split_simple_tokens(sql)?;
    if toks.len() < 2 {
        return None;
    }
    let eq = |idx: usize, s: &str| toks.get(idx).is_some_and(|t| t.eq_ignore_ascii_case(s));
    let split_qual = |s: &str| {
        s.split_once('.')
            .map_or((None, unquote_ident(s)), |(d, t)| {
                (Some(unquote_ident(d)), unquote_ident(t))
            })
    };
    if eq(0, "EXPLAIN") && eq(1, "DISTRIBUTED") {
        if let Some((_, end_pos)) = find_keyword_seq_span(sql, &["EXPLAIN", "DISTRIBUTED"]) {
            let inner = sql[end_pos..].trim().trim_end_matches(';').trim();
            if !inner.is_empty() {
                return Some(ExtendedCommand::ExplainDistributed {
                    inner_sql: inner.to_string(),
                });
            }
        }
    }
    // ALTER TABLE [db.]tbl SPLIT PARTITION p0 AT (<expr>) INTO (PARTITION p0_a, PARTITION p0_b [ON CELL 'c2'])
    if toks.len() >= 10 && eq(0, "ALTER") && eq(1, "TABLE") && eq(3, "SPLIT") && eq(4, "PARTITION")
    {
        if let Some(cmd) = parse_split_partition_cmd(sql) {
            return Some(cmd);
        }
    }
    // CREATE GLOBAL [UNIQUE] INDEX idx ON [db.]tbl (c1, c2)
    if toks.len() >= 6
        && eq(0, "CREATE")
        && eq(1, "GLOBAL")
        && ((eq(2, "INDEX")) || (eq(2, "UNIQUE") && eq(3, "INDEX")))
    {
        if let Some(cmd) = parse_create_global_index_cmd(sql) {
            return Some(cmd);
        }
    }
    if toks.len() == 8
        && eq(0, "ALTER")
        && eq(1, "TABLE")
        && eq(3, "RENAME")
        && (eq(4, "INDEX") || eq(4, "KEY"))
        && eq(6, "TO")
    {
        let (database, table) = split_qual(&toks[2]);
        return (!table.contains('.')).then(|| ExtendedCommand::RenameIndex {
            database,
            table,
            old_name: unquote_ident(&toks[5]),
            new_name: unquote_ident(&toks[7]),
        });
    }
    if !eq(0, "SHOW") {
        return None;
    }
    if toks.len() >= 4 && eq(1, "PARTITIONS") && (eq(2, "FROM") || eq(2, "IN")) {
        let (db_q, table) = split_qual(&toks[3]);
        return Some(ExtendedCommand::ShowPartitions {
            database: if toks.len() >= 6 && (eq(4, "FROM") || eq(4, "IN")) {
                Some(unquote_ident(&toks[5]))
            } else {
                db_q
            },
            table,
        });
    }
    if toks.len() == 2 && eq(1, "ENGINES") {
        return Some(ExtendedCommand::ShowEngines);
    }
    if toks.len() == 4 && eq(1, "CREATE") && (eq(2, "DATABASE") || eq(2, "SCHEMA")) {
        return Some(ExtendedCommand::ShowCreateDatabase {
            database: unquote_ident(&toks[3]),
        });
    }
    if toks.len() >= 4
        && (eq(1, "INDEX") || eq(1, "INDEXES") || eq(1, "KEYS"))
        && (eq(2, "FROM") || eq(2, "IN"))
    {
        let (db_q, table) = split_qual(&toks[3]);
        return Some(ExtendedCommand::ShowIndexes {
            table,
            database: if toks.len() >= 6 && (eq(4, "FROM") || eq(4, "IN")) {
                Some(unquote_ident(&toks[5]))
            } else {
                db_q
            },
        });
    }
    let parse_fl = |slice: &[String]| {
        let (mut db, mut like, mut i) = (None, None, 0);
        while i + 1 < slice.len() {
            if slice[i].eq_ignore_ascii_case("FROM") || slice[i].eq_ignore_ascii_case("IN") {
                db = Some(unquote_ident(&slice[i + 1]));
                i += 2;
            } else if slice[i].eq_ignore_ascii_case("LIKE") {
                like = unquote_sql_string(&slice[i + 1]);
                i += 2;
            } else {
                i += 1;
            }
        }
        (db, like)
    };
    if toks.len() >= 3 && eq(1, "TABLE") && eq(2, "STATUS") {
        let (database, like) = parse_fl(&toks[3..]);
        return Some(ExtendedCommand::ShowTableStatus { database, like });
    }
    if eq(1, "TRIGGERS") {
        let (database, like) = parse_fl(&toks[2..]);
        return Some(ExtendedCommand::ShowTriggers { database, like });
    }
    None
}
fn preprocess_mysql_body(sql: &str) -> (String, bool) {
    let (mut hint, mut out) = (false, sql.trim().to_string());
    if out
        .as_bytes()
        .get(..22)
        .is_some_and(|b| b.eq_ignore_ascii_case(b"CREATE INVERTED INDEX "))
    {
        hint = true;
        out = format!("CREATE INDEX {}", &out[22..]);
    }
    let tr = out.trim_end().trim_end_matches(';').trim_end();
    if has_kw(tr, &["CREATE", "INDEX"]) || has_kw(tr, &["CREATE", "UNIQUE", "INDEX"]) {
        for sfx in [" USING INVERTED", " USING GIN"] {
            if tr.len() > sfx.len()
                && tr.as_bytes()[tr.len() - sfx.len()..].eq_ignore_ascii_case(sfx.as_bytes())
            {
                hint = true;
                out = tr[..tr.len() - sfx.len()].to_string();
                break;
            }
        }
    }
    if has_kw(&out, &["MEMBER", "OF"]) {
        out = rewrite_member_of(&out);
    }
    if (has_kw(&out, &["CREATE", "TRIGGER"])
        || has_kw(&out, &["CREATE", "OR", "REPLACE", "TRIGGER"]))
        && let Some((_, end_pos)) = find_keyword_seq_span(&out, &["FOR", "EACH", "ROW"])
    {
        let body = out[end_pos..].trim().trim_end_matches(';').trim();
        let ub = body.to_ascii_uppercase();
        if !body.is_empty() && !ub.starts_with("BEGIN") && !ub.starts_with("EXECUTE") {
            out = format!("{} BEGIN {}; END", &out[..end_pos], body);
        }
    }
    (out, hint)
}
fn preprocess_extended_mysql(sql: &str) -> DbResult<(String, bool)> {
    if let Some(toks) = split_simple_tokens(sql)
        && toks.len() >= 4
        && toks[0].eq_ignore_ascii_case("PREPARE")
        && toks[2].eq_ignore_ascii_case("FROM")
    {
        let name = unquote_ident(&toks[1]);
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
        {
            return Err(DbError::SyntaxError(format!(
                "invalid PREPARE statement name '{name}'"
            )));
        }
        let inner = unquote_sql_string(&toks[3..].join(" ")).ok_or_else(|| {
            DbError::SyntaxError("PREPARE ... FROM expects a SQL string literal".into())
        })?;
        let (inner_rw, hint) = preprocess_mysql_body(&inner);
        return Ok((format!("PREPARE `{name}` AS {inner_rw}"), hint));
    }
    Ok(preprocess_mysql_body(sql))
}
// BUG-77: handle `'`, `"`, and `` ` `` quotes, continue past non-`(` occurrences, and stop at BY/AS/CASE/BETWEEN/VALUES.
fn rewrite_member_of(sql: &str) -> String {
    let (mut cur, mut search_from) = (sql.to_string(), 0usize);
    while let Some((rms, rme)) = find_keyword_seq_span(&cur[search_from..], &["MEMBER", "OF"]) {
        let (ms, me) = (search_from + rms, search_from + rme);
        let (before, after) = (&cur[..ms], cur[me..].trim_start());
        if !after.starts_with('(') {
            search_from = me;
            continue;
        }
        let (lhs_s, mut depth, mut quote, mut close, mut chars) = (
            find_lhs_start(before),
            0i32,
            None::<char>,
            None,
            after.char_indices().peekable(),
        );
        while let Some((i, ch)) = chars.next() {
            if let Some(q) = quote {
                if ch == '\\' && q != '`' {
                    let _ = chars.next();
                } else if ch == q {
                    if chars.peek().is_some_and(|&(_, nc)| nc == q) {
                        let _ = chars.next();
                    } else {
                        quote = None;
                    }
                }
            } else if matches!(ch, '\'' | '"' | '`') {
                quote = Some(ch);
            } else if ch == '(' {
                depth += 1;
            } else if ch == ')' {
                depth -= 1;
                if depth == 0 {
                    close = Some(i);
                    break;
                }
            }
        }
        let Some(c) = close else {
            search_from = me;
            continue;
        };
        let replacement = format!(
            " __json_member_of({}, {}) ",
            before[lhs_s..].trim(),
            &after[1..c]
        );
        search_from = lhs_s + replacement.len();
        cur = format!("{}{}{}", &before[..lhs_s], replacement, &after[c + 1..]);
    }
    cur
}
fn find_lhs_start(before: &str) -> usize {
    let (b, mut i, mut quote, mut depth) = (before.as_bytes(), before.len(), None::<u8>, 0i32);
    while i > 0 && b[i - 1].is_ascii_whitespace() {
        i -= 1;
    }
    while i > 0 {
        let ch = b[i - 1];
        if let Some(q) = quote {
            if ch == q {
                let (mut bs, mut j) = (0usize, i - 1);
                while q != b'`' && j > 0 && b[j - 1] == b'\\' {
                    bs += 1;
                    j -= 1;
                }
                if bs.is_multiple_of(2) {
                    if i >= 2 && b[i - 2] == q {
                        i -= 2;
                        continue;
                    }
                    quote = None;
                }
            }
        } else if matches!(ch, b'\'' | b'"' | b'`') {
            quote = Some(ch);
        } else if ch == b')' {
            depth += 1;
        } else if ch == b'(' {
            if depth == 0 {
                return i;
            }
            depth -= 1;
        }
        // BUG-40a: Stop at comparison/bang operators while preserving JSON -> and ->> operators.
        else if depth == 0
            && (matches!(ch, b',' | b';' | b'=' | b'<' | b'!')
                || (ch == b'>'
                    && !(i >= 2 && b[i - 2] == b'-')
                    && !(i >= 3 && b[i - 2] == b'>' && b[i - 3] == b'-')))
        {
            return i;
        } else if depth == 0 && ch.is_ascii_whitespace() {
            let pfx = before[..i].trim_end();
            for kw in [
                "WHERE", "AND", "OR", "NOT", "XOR", "ON", "HAVING", "SELECT", "WHEN", "THEN",
                "ELSE", "SET", "IS", "BY", "AS", "CASE", "BETWEEN", "VALUES", "RETURN", "LIMIT",
                "OFFSET",
            ] {
                if pfx.len() >= kw.len()
                    && pfx.as_bytes()[pfx.len() - kw.len()..].eq_ignore_ascii_case(kw.as_bytes())
                    && (pfx.len() == kw.len()
                        || !(pfx.as_bytes()[pfx.len() - kw.len() - 1].is_ascii_alphanumeric()
                            || pfx.as_bytes()[pfx.len() - kw.len() - 1] == b'_'))
                {
                    return i;
                }
            }
        }
        i -= 1;
    }
    0
}

fn find_matching_paren(s: &str, open_idx: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(open_idx) != Some(&b'(') {
        return None;
    }
    let (mut depth, mut i) = (0i32, open_idx);
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(s, i),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

fn split_top_level_csv(s: &str) -> Vec<String> {
    let (mut parts, bytes, mut start, mut depth, mut i) = (Vec::new(), s.as_bytes(), 0, 0i32, 0);
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(s, i),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                i += 1;
            }
            b',' if depth == 0 => {
                let p = s[start..i].trim();
                if !p.is_empty() {
                    parts.push(p.to_string());
                }
                start = i + 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    let tail = s[start..].trim();
    if !tail.is_empty() {
        parts.push(tail.to_string());
    }
    parts
}

/// Extract trailing `PARTITION GROUP <g>` and/or `PARTITION BY HASH|KEY|RANGE ...` from CREATE TABLE SQL.
pub fn extract_partition_clause(sql: &str) -> DbResult<(String, Option<ParsedPartitionClause>)> {
    if !has_kw(sql, &["CREATE", "TABLE"]) && !has_kw(sql, &["CREATE", "TEMPORARY", "TABLE"]) {
        return Ok((sql.to_string(), None));
    }
    let trimmed = sql.trim().trim_end_matches(';').trim();
    // Locate the closing `)` of the column definition list so we never touch column definitions.
    let Some(first_open) = trimmed.find('(') else {
        return Ok((sql.to_string(), None));
    };
    let Some(cols_close) = find_matching_paren(trimmed, first_open) else {
        return Ok((sql.to_string(), None));
    };
    let tail = &trimmed[cols_close + 1..];
    let pg_span = find_keyword_seq_span(tail, &["PARTITION", "GROUP"]);
    let pb_span = find_keyword_seq_span(tail, &["PARTITION", "BY"]);
    if pg_span.is_none() && pb_span.is_none() {
        return Ok((sql.to_string(), None));
    }

    let mut cut_at = tail.len();
    let mut partition_group = None;
    if let Some((ps, pe)) = pg_span {
        cut_at = cut_at.min(ps);
        let rest = tail[pe..].trim_start();
        let end_tok = rest
            .find(|c: char| c.is_ascii_whitespace() || c == ';')
            .unwrap_or(rest.len());
        let raw_g = &rest[..end_tok];
        partition_group = Some(unquote_sql_string(raw_g).unwrap_or_else(|| unquote_ident(raw_g)));
    }

    let Some((bs, be)) = pb_span else {
        return Err(DbError::SyntaxError(
            "PARTITION GROUP requires a PARTITION BY clause".into(),
        ));
    };
    cut_at = cut_at.min(bs);
    let after_by = tail[be..].trim();
    let kind = parse_partition_by_tail(after_by)?;
    let clean_sql = format!("{}{}", &trimmed[..=cols_close], tail[..cut_at].trim_end());
    Ok((
        clean_sql,
        Some(ParsedPartitionClause {
            kind,
            partition_group,
        }),
    ))
}

fn parse_partition_by_tail(tail: &str) -> DbResult<ParsedPartitionKind> {
    let mut w = SqlWords::new(tail);
    let Some((_, kind_end, kind_tok, _, _)) = w.next_word() else {
        return Err(DbError::SyntaxError(
            "expected HASH, KEY, or RANGE after PARTITION BY".into(),
        ));
    };
    let rest = tail[kind_end..].trim_start();
    // Optional HASH_FMIX / HASH_CONSISTENT or standard HASH
    if kind_tok.eq_ignore_ascii_case("HASH") || kind_tok.eq_ignore_ascii_case("KEY") {
        let Some(open) = rest.find('(') else {
            return Err(DbError::SyntaxError(
                "PARTITION BY HASH/KEY requires (column_list)".into(),
            ));
        };
        let Some(close) = find_matching_paren(rest, open) else {
            return Err(DbError::SyntaxError(
                "unclosed parenthesis in PARTITION BY HASH/KEY".into(),
            ));
        };
        let cols: Vec<String> = split_top_level_csv(&rest[open + 1..close])
            .into_iter()
            .map(|c| unquote_ident(c.trim()))
            .filter(|c| !c.is_empty())
            .collect();
        if cols.is_empty() {
            return Err(DbError::SyntaxError(
                "PARTITION BY HASH/KEY requires at least one column".into(),
            ));
        }
        let after_cols = rest[close + 1..].trim();
        let num_partitions =
            if let Some((_, pe)) = find_keyword_seq_span(after_cols, &["PARTITIONS"]) {
                let mut nw = SqlWords::new(&after_cols[pe..]);
                let Some((_, _, num_s, _, _)) = nw.next_word() else {
                    return Err(DbError::SyntaxError(
                        "expected integer count after PARTITIONS".into(),
                    ));
                };
                num_s.parse::<u32>().map_err(|_| {
                    DbError::SyntaxError(format!("invalid PARTITIONS count '{num_s}'"))
                })?
            } else {
                16
            };
        if kind_tok.eq_ignore_ascii_case("KEY") {
            Ok(ParsedPartitionKind::Key {
                columns: cols,
                num_partitions,
            })
        } else {
            let algo = if has_kw(after_cols, &["CONSISTENT"]) {
                simpledb_catalog::HashAlgo::ConsistentFmix
            } else {
                simpledb_catalog::HashAlgo::ModInt
            };
            Ok(ParsedPartitionKind::Hash {
                columns: cols,
                algo,
                num_partitions,
            })
        }
    } else if kind_tok.eq_ignore_ascii_case("RANGE") {
        // Support `RANGE (col)` and `RANGE COLUMNS (col)` (R2-SEC-4: UTF-8 boundary safe!)
        let rest_r = if rest
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("COLUMNS"))
        {
            rest[7..].trim_start()
        } else {
            rest
        };
        let Some(open) = rest_r.find('(') else {
            return Err(DbError::SyntaxError(
                "PARTITION BY RANGE requires (column)".into(),
            ));
        };
        let Some(close) = find_matching_paren(rest_r, open) else {
            return Err(DbError::SyntaxError(
                "unclosed parenthesis in PARTITION BY RANGE column".into(),
            ));
        };
        let col = unquote_ident(rest_r[open + 1..close].trim());
        let defs_part = rest_r[close + 1..].trim_start();
        let Some(d_open) = defs_part.find('(') else {
            return Err(DbError::SyntaxError(
                "PARTITION BY RANGE requires (PARTITION ... VALUES LESS THAN (...))".into(),
            ));
        };
        let Some(d_close) = find_matching_paren(defs_part, d_open) else {
            return Err(DbError::SyntaxError(
                "unclosed parenthesis in RANGE partition definitions".into(),
            ));
        };
        let mut ranges = Vec::new();
        for item in split_top_level_csv(&defs_part[d_open + 1..d_close]) {
            let mut iw = SqlWords::new(&item);
            let Some((_, _, kw, _, _)) = iw.next_word() else {
                continue;
            };
            if !kw.eq_ignore_ascii_case("PARTITION") {
                return Err(DbError::SyntaxError(format!(
                    "expected PARTITION in RANGE list, got '{kw}'"
                )));
            }
            let Some((_, name_end, pname_raw, _, _)) = iw.next_word() else {
                return Err(DbError::SyntaxError("missing RANGE partition name".into()));
            };
            let pname = unquote_ident(pname_raw);
            let rem = item[name_end..].trim();
            let Some((_, vlt_end)) = find_keyword_seq_span(rem, &["VALUES", "LESS", "THAN"]) else {
                return Err(DbError::SyntaxError(format!(
                    "RANGE partition '{pname}' missing VALUES LESS THAN"
                )));
            };
            let bound_str = rem[vlt_end..].trim();
            if bound_str.eq_ignore_ascii_case("MAXVALUE")
                || bound_str.eq_ignore_ascii_case("(MAXVALUE)")
            {
                ranges.push((pname, None));
            } else if bound_str.starts_with('(')
                && let Some(bc) = find_matching_paren(bound_str, 0)
            {
                let inner = bound_str[1..bc].trim();
                if inner.eq_ignore_ascii_case("MAXVALUE") {
                    ranges.push((pname, None));
                } else {
                    ranges.push((pname, Some(inner.to_string())));
                }
            } else {
                ranges.push((pname, Some(bound_str.to_string())));
            }
        }
        if ranges.is_empty() {
            return Err(DbError::SyntaxError(
                "PARTITION BY RANGE requires at least one partition".into(),
            ));
        }
        Ok(ParsedPartitionKind::Range {
            column: col,
            ranges,
        })
    } else {
        Err(DbError::Unsupported(format!(
            "unsupported PARTITION BY strategy '{kind_tok}' (expected HASH, KEY, or RANGE)"
        )))
    }
}

fn parse_split_partition_cmd(sql: &str) -> Option<ExtendedCommand> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let (_, sp_end) = find_keyword_seq_span(trimmed, &["SPLIT", "PARTITION"])?;
    let before = trimmed[..find_keyword_seq_span(trimmed, &["SPLIT", "PARTITION"])?.0].trim();
    let btoks = split_simple_tokens(before)?;
    if btoks.len() != 3
        || !btoks[0].eq_ignore_ascii_case("ALTER")
        || !btoks[1].eq_ignore_ascii_case("TABLE")
    {
        return None;
    }
    let (database, table) = btoks[2]
        .split_once('.')
        .map_or((None, unquote_ident(&btoks[2])), |(d, t)| {
            (Some(unquote_ident(d)), unquote_ident(t))
        });
    let after = trimmed[sp_end..].trim();
    let mut w = SqlWords::new(after);
    let (_, p_end, target_raw, _, _) = w.next_word()?;
    let target_partition = unquote_ident(target_raw);
    let rest = after[p_end..].trim();
    let (_, at_end) = find_keyword_seq_span(rest, &["AT"])?;
    let after_at = rest[at_end..].trim_start();
    let at_close = find_matching_paren(after_at, 0)?;
    let split_at_sql = after_at[1..at_close].trim().to_string();
    let after_val = after_at[at_close + 1..].trim();
    let (_, into_end) = find_keyword_seq_span(after_val, &["INTO"])?;
    let into_rest = after_val[into_end..].trim_start();
    let into_close = find_matching_paren(into_rest, 0)?;
    let parts = split_top_level_csv(&into_rest[1..into_close]);
    if parts.len() != 2 {
        return None;
    }
    let extract_part = |s: &str| -> Option<(String, Option<String>)> {
        let mut pw = SqlWords::new(s);
        let (_, _, kw, _, _) = pw.next_word()?;
        if !kw.eq_ignore_ascii_case("PARTITION") {
            return None;
        }
        let (_, ne, name, _, _) = pw.next_word()?;
        let rem = s[ne..].trim();
        let cell = find_keyword_seq_span(rem, &["ON", "CELL"]).and_then(|(_, ce)| {
            let cs = rem[ce..].trim();
            unquote_sql_string(cs).or_else(|| Some(unquote_ident(cs)))
        });
        Some((unquote_ident(name), cell))
    };
    let (left_name, _) = extract_part(&parts[0])?;
    let (right_name, target_cell) = extract_part(&parts[1])?;
    Some(ExtendedCommand::SplitPartition {
        database,
        table,
        target_partition,
        split_at_sql,
        left_name,
        right_name,
        target_cell,
    })
}

fn parse_create_global_index_cmd(sql: &str) -> Option<ExtendedCommand> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let open = trimmed.find('(')?;
    let close = find_matching_paren(trimmed, open)?;
    let header = trimmed[..open].trim();
    let htoks = split_simple_tokens(header)?;
    let (unique, idx_pos) = if htoks.len() >= 5
        && htoks[0].eq_ignore_ascii_case("CREATE")
        && htoks[1].eq_ignore_ascii_case("GLOBAL")
        && htoks[2].eq_ignore_ascii_case("UNIQUE")
        && htoks[3].eq_ignore_ascii_case("INDEX")
    {
        (true, 4usize)
    } else if htoks.len() >= 4
        && htoks[0].eq_ignore_ascii_case("CREATE")
        && htoks[1].eq_ignore_ascii_case("GLOBAL")
        && htoks[2].eq_ignore_ascii_case("INDEX")
    {
        (false, 3usize)
    } else {
        return None;
    };
    if htoks.len() != idx_pos + 3 || !htoks[idx_pos + 1].eq_ignore_ascii_case("ON") {
        return None;
    }
    let index_name = unquote_ident(&htoks[idx_pos]);
    let (database, table) = htoks[idx_pos + 2]
        .split_once('.')
        .map_or((None, unquote_ident(&htoks[idx_pos + 2])), |(d, t)| {
            (Some(unquote_ident(d)), unquote_ident(t))
        });
    let columns: Vec<String> = split_top_level_csv(&trimmed[open + 1..close])
        .into_iter()
        .map(|c| unquote_ident(c.trim()))
        .filter(|c| !c.is_empty())
        .collect();
    if columns.is_empty() {
        return None;
    }
    Some(ExtendedCommand::CreateGlobalIndex {
        unique,
        index_name,
        database,
        table,
        columns,
    })
}
