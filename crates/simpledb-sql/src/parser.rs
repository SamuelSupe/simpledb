use crate::expr::object_name_last as last_name;
use simpledb_catalog::HashAlgo;
use simpledb_common::{DbError, DbResult};
use sqlparser::ast::{
    CastKind, DataType, Expr as E, InTarget, LockType, Query, Set::SetNames, SetExpr as Se,
    Statement as S, TableFactor as Tf, Value as V, Visit, VisitMut, visit_expressions, visit_expressions_mut,
};
use sqlparser::dialect::{BindPlaceholderStyle, Dialect, MySqlDialect, Precedence};
use sqlparser::keywords::Keyword as Kw;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token as Tk, TokenWithSpan, Tokenizer};
use std::ops::ControlFlow::{self, Break, Continue};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind { ReadOnly, Write, Ddl, TxBegin { read_only: bool }, TxCommit, TxRollback, UseDatabase, Prepared }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedPartitionKind {
    Hash { columns: Vec<String>, algo: HashAlgo, num_partitions: u32 }, Key { columns: Vec<String>, num_partitions: u32 },
    Range { column: String, ranges: Vec<(String, Option<String>)> },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedPartitionClause { pub kind: ParsedPartitionKind, pub partition_group: Option<String> }
/// Extended partition strategies (Wave 2) matching Wave 1 `PartitionStrategy::{RangeColumns, List}`
/// without breaking external exhaustive matches on `ParsedPartitionKind`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtendedPartitionKind {
    RangeColumns { columns: Vec<String>, ranges: Vec<(String, Vec<Option<String>>)> },
    List { columns: Vec<String>, is_columns: bool, lists: Vec<(String, Vec<Vec<String>>, bool)> },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedExtendedPartitionClause { pub kind: ExtendedPartitionKind, pub partition_group: Option<String> }
/// Partition addition spec parsed from `ALTER TABLE ... ADD PARTITION (...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedPartitionAdd {
    Range { name: String, bounds: Vec<Option<String>> },
    List { name: String, tuples: Vec<Vec<String>>, is_default: bool },
}
/// Additional MySQL 8.0/8.4 utility/SHOW/DDL commands parsed alongside `ExtendedCommand`.
#[derive(Debug, Clone)]
pub enum ExtraCommand {
    AlterTableKeys { database: Option<String>, table: String, enable: bool },
    AlterTableConvertCharset { database: Option<String>, table: String, charset: String, collation: Option<String> },
    AlterTableIndexVisibility { database: Option<String>, table: String, index_name: String, visible: bool },
    AlterTableTruncatePartition { database: Option<String>, table: String, partitions: Vec<String> },
    AlterTableDropPartition { database: Option<String>, table: String, partitions: Vec<String>, if_exists: bool },
    AlterTableAddPartition { database: Option<String>, table: String, if_not_exists: bool, partitions: Vec<ParsedPartitionAdd> },
    AnalyzeTables { tables: Vec<(Option<String>, String)> },
    ShowGrants { for_user: Option<String> },
    ShowProcedureStatus { like: Option<String>, where_expr: Option<E> },
    ShowFunctionStatus { like: Option<String>, where_expr: Option<E> },
    ShowEvents { database: Option<String>, like: Option<String>, where_expr: Option<E> },
    ShowWarnings { errors_only: bool, count_only: bool, limit: Option<usize>, offset: usize },
    ShowCreateTrigger { database: Option<String>, name: String },
}
type ExtendedParseOut = (Option<ExtendedCommand>, Option<E>, bool, Option<ExtraCommand>);

#[derive(Debug, Clone)]
pub enum ExtendedCommand {
    RenameIndex { database: Option<String>, table: String, old_name: String, new_name: String },
    ShowIndexes { table: String, database: Option<String> }, ShowTableStatus { database: Option<String>, like: Option<String> },
    ShowTriggers { database: Option<String>, like: Option<String> }, ShowEngines,
    ShowProcesslist { full: bool }, KillQuery { query_id: u64 },
    ShowCreateDatabase { database: String }, ShowPartitions { database: Option<String>, table: String },
    ExplainDistributed { inner_sql: String }, SplitPartition {
        database: Option<String>, table: String, target_partition: String, split_at_sql: String,
        left_name: String, right_name: String, target_cell: Option<String>,
    }, CreateGlobalIndex { unique: bool, index_name: String, database: Option<String>, table: String, columns: Vec<String> },
}
#[derive(Debug, Clone)]
pub struct ParsedSql {
    pub statements: Vec<S>, pub inverted_index_hint: bool, pub dml_ignore: bool, pub max_execution_time_ms: Option<u64>, pub extended: Option<ExtendedCommand>,
    pub partition_clause: Option<ParsedPartitionClause>,
    pub show_where: Option<E>,
    pub kill_connection: bool,
    pub extra_command: Option<ExtraCommand>,
    pub extended_partition: Option<ParsedExtendedPartitionClause>,
}
pub const MAX_BATCH_STATEMENTS: usize = 4096;
const MAX_SQL_PAREN_DEPTH: usize = 64;
const MAX_SQL_SET_OP_CHAIN: usize = 64;
const MAX_SQL_EXPR_OP_CHAIN: usize = 224;
const MAX_SQL_STMT_OPS: usize = 2048;
const MAX_MEMBER_OF_REWRITES: usize = 512;
const fn parse_mysql_numeric_version(v: &str) -> u32 {
    let b = v.as_bytes();
    let (mut i, mut p) = (0usize, 0usize);
    let mut parts = [0u32; 3];
    while i < b.len() && p < 3 {
        let c = b[i];
        if c.is_ascii_digit() {
            parts[p] = parts[p] * 10 + (c - b'0') as u32;
        } else if c == b'.' {
            p += 1;
        } else {
            break;
        }
        i += 1;
    }
    parts[0] * 10_000 + parts[1] * 100 + parts[2]
}
pub(crate) const MYSQL_NUMERIC_VERSION: u32 = parse_mysql_numeric_version(crate::info_schema::MYSQL_VERSION);
const LHS_STOP_KW: &[&str] = &[
    "WHERE", "AND", "OR", "NOT", "XOR", "ON", "HAVING", "SELECT", "WHEN", "THEN", "ELSE", "SET",
    "IS", "BY", "AS", "CASE", "BETWEEN", "VALUES", "RETURN", "LIMIT", "OFFSET",
];
type Pr<T> = Option<Result<T, ParserError>>;
macro_rules! g {
    (r $c:expr => $v:expr) => { if $c { return $v; } }; (e $c:expr => $v:expr) => { if $c { return Err($v); } };
    (c $c:expr) => { if $c { continue; } }; (s $e:expr => $v:expr) => { match $e { Some(x) => x, None => return $v } };
    (sc $e:expr) => { match $e { Some(x) => x, None => continue } }; (b $c:expr => $t:expr; $f:expr) => { if $c { $t } else { $f } };
    (m $($t:ident)::+ => $($f:ident $(: $v:expr)?),* $(,)?) => { $($t)::+ { $($f $(: $v)?),* } };
}
macro_rules! fns {
    ($($(#[$m:meta])* $v:vis fn $n:ident ($($p:tt)*) $(-> $r:ty)? => $b:expr;)*) => {
        $($(#[$m])* $v fn $n($($p)*) $(-> $r)? { $b })*
    };
}
fn any_expr<T: Visit>(n: &T, f: impl Fn(&E) -> bool) -> bool { visit_expressions(n, |e| g!(b f(e) => Break(()); Continue(()))).is_break() }
/// Unified SQL lexical scanner (`mode`: 0=slices, 1=words/hints, 2=simple-tokens).
struct SqlLexer<'a> {
    sql: &'a str,
    pos: usize,
    mode: u8,
    in_cond_comment: bool,
    no_bs: bool,
}
impl<'a> SqlLexer<'a> {
    fn new(sql: &'a str, pos: usize, mode: u8) -> Self {
        Self::new_ext(sql, pos, mode, crate::expr::no_backslash_escapes())
    }
    fn new_ext(sql: &'a str, pos: usize, mode: u8, no_bs: bool) -> Self {
        Self { sql, pos, mode, in_cond_comment: false, no_bs }
    }
    fn clone_peek(&self) -> Self {
        Self {
            sql: self.sql,
            pos: self.pos,
            mode: self.mode,
            in_cond_comment: self.in_cond_comment,
            no_bs: self.no_bs,
        }
    }
    fn next_raw(&mut self) -> Option<(u8, usize, usize)> {
        let b = self.sql.as_bytes();
        while self.pos < b.len() {
            let i = self.pos;
            let dash = b[i..].starts_with(b"--")
                && b.get(i + 2).is_none_or(|x| x.is_ascii_whitespace() || x.is_ascii_control());
            match b[i] {
                c if c.is_ascii_whitespace() => self.pos += 1,
                b'#' | b'-' if b[i] == b'#' || dash => {
                    self.pos = self.sql[i..].find('\n').map_or(b.len(), |p| i + p);
                }
                b'/' if b[i..].starts_with(b"/*") => match (self.mode, b.get(i + 2)) {
                    (1 | 2, Some(b'!')) => {
                        let s = &b[i + 3..(i + 9).min(b.len())];
                        let n_digits = s.iter().take_while(|x| x.is_ascii_digit()).count();
                        let ver_ok = if n_digits == 0 {
                            true
                        } else {
                            std::str::from_utf8(&s[..n_digits])
                                .ok()
                                .and_then(|v| v.parse::<u32>().ok())
                                .is_some_and(|v| v <= MYSQL_NUMERIC_VERSION)
                        };
                        if ver_ok {
                            self.pos = i + 3 + n_digits;
                            self.in_cond_comment = true;
                        } else {
                            self.pos = self.sql[i + 2..].find("*/").map_or(b.len(), |r| i + r + 4);
                        }
                    }
                    (0, Some(b'!')) => {
                        // SQL-P1-1: Keep conditional comment `/*!50000 ... */` as live SQL.
                        let mut j = i + 3;
                        while j < b.len() && !b[j..].starts_with(b"*/") {
                            j = skip_quoted_ext(self.sql, j, self.no_bs);
                        }
                        let e = (j + 2).min(b.len());
                        self.pos = e;
                        return Some((0, i, e));
                    }
                    _ => match self.sql[i + 2..].find("*/") {
                        Some(r) => {
                            self.pos = i + r + 4;
                            let h = self.mode != 2 && b.get(i + 2) == Some(&b'+');
                            g!(r h => Some((b'h', i + 3, i + r + 2)));
                        }
                        None => {
                            self.pos = b.len();
                            return (self.mode == 0).then_some((0, i, b.len()));
                        }
                    },
                },
                b'*' if self.in_cond_comment && self.mode >= 1 && b[i..].starts_with(b"*/") => {
                    self.pos += 2;
                    self.in_cond_comment = false;
                }
                c => {
                    let ok = |y: &&u8| y.is_ascii_alphanumeric() || **y == b'_';
                    let (k, e) = match c {
                        b'\'' | b'"' | b'`' => (b'q', skip_quoted_ext(self.sql, i, self.no_bs)),
                        x if ok(&&x) => (b'w', i + b[i..].iter().take_while(ok).count()),
                        x => (x, i + self.sql[i..].chars().next().map_or(1, char::len_utf8)),
                    };
                    self.pos = e;
                    return Some((k, i, e));
                }
            }
        }
        None
    }
    fn next_non_hint(&mut self) -> Option<(u8, usize, usize)> {
        while let Some(t) = self.next_raw() {
            if t.0 != b'h' {
                return Some(t);
            }
        }
        None
    }
    fn next_word(&mut self) -> Option<(usize, usize, &'a str, bool, bool)> {
        let (mut p, mut dot) = (false, false);
        while let Some((k, s, e)) = self.next_raw() {
            g!(r k == b'w' => Some((s, e, &self.sql[s..e], p, dot)));
            let _ = (k != b'h').then(|| (p, dot) = (true, k == b'.'));
        }
        None
    }
    fn next_tok(&mut self) -> Option<(usize, &'a str)> {
        self.next_word().map(|(_, e, w, _, _)| (e, w))
    }
    fn next_ident_tok(&mut self) -> Option<(usize, &'a str)> {
        while let Some((k, s, e)) = self.next_non_hint() {
            let raw = &self.sql[s..e];
            if k == b'w' || (k == b'q' && (raw.starts_with('`') || raw.starts_with('"'))) {
                return Some((e, raw));
            }
        }
        None
    }
}
#[derive(Clone, Copy, Debug)]
struct Tok<'a> {
    kind: u8,
    start: usize,
    #[allow(dead_code)]
    end: usize,
    text: &'a str,
}
/// Lex a single statement into `SqlLexer` tokens, rejecting unquoted mid-statement `;` (BUG-77).
fn lex_stmt_tokens(sql: &str) -> Option<Vec<Tok<'_>>> {
    let mut lex = SqlLexer::new(sql, 0, 1);
    let mut out = Vec::new();
    let mut saw_semi = false;
    while let Some((k, s, e)) = lex.next_non_hint() {
        if k == b';' {
            saw_semi = true;
            continue;
        }
        if saw_semi {
            return None;
        }
        out.push(Tok { kind: k, start: s, end: e, text: &sql[s..e] });
    }
    Some(out)
}
struct TokCursor<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    pos: usize,
}
impl<'a> TokCursor<'a> {
    fn from_sql(sql: &'a str) -> Option<Self> {
        Some(Self { sql, toks: lex_stmt_tokens(sql)?, pos: 0 })
    }
    fn eof(&self) -> bool { self.pos >= self.toks.len() }
    fn peek(&self) -> Option<Tok<'a>> { self.toks.get(self.pos).copied() }
    fn next(&mut self) -> Option<Tok<'a>> {
        let t = self.toks.get(self.pos).copied()?;
        self.pos += 1;
        Some(t)
    }
    fn is_kw(&self, kw: &str) -> bool {
        self.peek().is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case(kw))
    }
    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.is_kw(kw) { self.pos += 1; true } else { false }
    }
    fn eat_char(&mut self, ch: u8) -> bool {
        if self.peek().is_some_and(|t| t.kind == ch) { self.pos += 1; true } else { false }
    }
    fn parse_ident(&mut self) -> Option<String> {
        let t = self.peek()?;
        if t.kind == b'w' || (t.kind == b'q' && (t.text.starts_with('`') || t.text.starts_with('"'))) {
            self.pos += 1;
            Some(unquote_ident(t.text))
        } else {
            None
        }
    }
    fn parse_ident_or_str(&mut self) -> Option<String> {
        let t = self.peek()?;
        if t.kind == b'w' || t.kind == b'q' {
            self.pos += 1;
            Some(unquote_any(t.text))
        } else {
            None
        }
    }
    fn parse_string_lit(&mut self) -> Option<String> {
        let t = self.peek()?;
        if t.kind == b'q' {
            let s = unquote_sql_string(t.text)?;
            self.pos += 1;
            Some(s)
        } else {
            None
        }
    }
    fn parse_qual_ident(&mut self) -> Option<(Option<String>, String)> {
        let first = self.parse_ident()?;
        if self.eat_char(b'.') {
            let second = self.parse_ident()?;
            Some((Some(first), second))
        } else {
            Some((None, first))
        }
    }
    fn parse_u64(&mut self) -> Option<u64> {
        let t = self.peek()?;
        if t.kind == b'w' {
            let v = t.text.parse::<u64>().ok()?;
            self.pos += 1;
            Some(v)
        } else {
            None
        }
    }
    fn remaining_sql(&self) -> &'a str {
        self.peek().map_or("", |t| trim_sql(&self.sql[t.start..]))
    }
}
fn first_word(sql: &str) -> Option<&str> {
    let mut lex = SqlLexer::new(sql, 0, 1);
    match lex.next_non_hint() {
        Some((b'w', s, e)) => Some(&sql[s..e]),
        _ => None,
    }
}
fn first_word_eq(sql: &str, kw: &str) -> bool {
    first_word(sql).is_some_and(|w| w.eq_ignore_ascii_case(kw))
}
fn strip_outer_parens(s: &str) -> &str {
    let mut lex = SqlLexer::new(s, 0, 1);
    if let Some((b'(', o, _)) = lex.next_non_hint()
        && let Some(c) = scan_parens(s, o, true).0
        && SqlLexer::new(s, c + 1, 1).next_non_hint().is_none()
    {
        return s[o + 1..c].trim();
    }
    s.trim()
}
fn sql_mentions_internal_trigger_signal(sql: &str) -> bool {
    let mut lex = SqlLexer::new(sql, 0, 1);
    while let Some((k, s, e)) = lex.next_non_hint() {
        let tok = &sql[s..e];
        if k == b'w' && tok.eq_ignore_ascii_case("__trigger_signal") {
            return true;
        }
        if k == b'q'
            && (tok.starts_with('`') || tok.starts_with('"'))
            && unquote_ident(tok).eq_ignore_ascii_case("__trigger_signal")
        {
            return true;
        }
    }
    false
}
fns! {
fn syn(m: impl Into<String>) -> DbError => DbError::SyntaxError(m.into());
fn trim_sql(s: &str) -> &str => s.trim().trim_end_matches(';').trim();
fn has_kw(sql: &str, seq: &[&str]) -> bool => find_kw_span(sql, seq).is_some();
fn has_kw_ext(sql: &str, seq: &[&str], no_bs: bool) -> bool => find_kw_span_ext(sql, seq, no_bs).is_some();
fn is_writer_fn(n: &str) -> bool => ["LAST_INSERT_ID", "GET_LOCK", "RELEASE_LOCK", "RELEASE_ALL_LOCKS"].iter().any(|k| n.eq_ignore_ascii_case(k));
fn unquote_any(s: &str) -> String => unquote_sql_string(s).unwrap_or_else(|| unquote_ident(s));
fn split_paren(s: &str) -> Option<(&str, &str, &str)> => {
    let mut lex = SqlLexer::new(s, 0, 1);
    while let Some((k, o, _)) = lex.next_non_hint() {
        if k == b'(' {
            return scan_parens(s, o, true).0.map(|c| (&s[..o], &s[o + 1..c], &s[c + 1..]));
        }
    }
    None
};
fn parse_col_list(s: &str) -> Vec<String> => scan_parens(s, 0, false)
    .1
    .into_iter()
    .filter_map(|seg| SqlLexer::new(seg, 0, 1).next_ident_tok().map(|(_, t)| unquote_ident(t)))
    .filter(|c| !c.is_empty())
    .collect();
fn unquote_ident(tok: &str) -> String => match (tok.trim(), tok.trim().as_bytes()) {
    (t, [b'`', .., b'`']) => t[1..t.len() - 1].replace("``", "`"), (t, [b'"', .., b'"']) => t[1..t.len() - 1].replace("\"\"", "\""),
    (t, _) => t.into(),
};
fn skip_quoted_ext(s: &str, mut i: usize, no_bs: bool) -> usize => {
    let (b, q) = (s.as_bytes(), s.as_bytes()[i]);
    let step = |k: usize| s.get(k..).and_then(|r| r.chars().next()).map_or(1, char::len_utf8);
    g!(r !matches!(q, b'\'' | b'"' | b'`') => i + step(i));
    i += 1;
    while let Some(&c) = b.get(i) {
        match c {
            b'\\' if q != b'`' && !no_bs => { i = (i + 1 + g!(b i + 1 < b.len() => step(i + 1); 0)).min(b.len()); }
            _ if c == q && b.get(i + 1) == Some(&q) => i += 2,
            _ if c == q => return i + 1,
            _ => i += step(i),
        }
    }
    i
};
fn find_kw_span_ext(sql: &str, seq: &[&str], no_bs: bool) -> Option<(usize, usize)> => {
    let (mut w, mut m, mut st) = (SqlLexer::new_ext(sql, 0, 1, no_bs), 0usize, 0usize); while let Some((s, e, tok, p, dot)) = w.next_word() {
        let _ = (m > 0 && p).then(|| m = 0); g!(c m == 0 && dot); (st, m) = g!(b tok.eq_ignore_ascii_case(seq[m]) => (g!(b m == 0 => s; st), m + 1);
            g!(b !dot && tok.eq_ignore_ascii_case(seq[0]) => (s, 1); (0, 0)));
        g!(r m == seq.len() => Some((st, e)));
    }
    None
};
fn find_kw_span(sql: &str, seq: &[&str]) -> Option<(usize, usize)> => find_kw_span_ext(sql, seq, crate::expr::no_backslash_escapes());
fn extract_max_execution_time_hint(sql: &str) -> Option<u64> => {
    let mut lex = SqlLexer::new(sql, 0, 1); std::iter::from_fn(|| lex.next_raw()).filter(|&(k, _, _)| k == b'h').find_map(|(_, s, e)| {
        let p = sql[s..e].to_ascii_uppercase().find("MAX_EXECUTION_TIME")?; let r = sql[s + p + 18..e].trim_start().strip_prefix('(')?;
        r[..r.find(')')?].trim().parse().ok()
    })
};
fn next_is_lparen(mut peek: SqlLexer<'_>) -> bool => peek.next_non_hint().is_some_and(|(k, _, _)| k == b'(');
fn query_requires_writer(mut w: SqlLexer<'_>, with: bool) -> bool => {
    let (mut p, mut qual, eq) = ([""; 3], false, str::eq_ignore_ascii_case); while let Some((k, s, e)) = w.next_raw() {
        g!(c k == b'h'); if k == b'q' {
            let raw = &w.sql[s..e]; g!(r raw.starts_with('`') && is_writer_fn(&unquote_ident(raw)) && next_is_lparen(w.clone_peek()) => true);
            (p, qual) = ([""; 3], false); continue;
        }
        if k != b'w' { (p, qual) = ([""; 3], k == b'.'); continue; }
        let t = &w.sql[s..e]; g!(r is_writer_fn(t) && next_is_lparen(w.clone_peek()) => true); let was_qual = qual; qual = false;
        g!(c was_qual); let dml = with && ["INSERT", "UPDATE", "DELETE", "REPLACE"].iter().any(|k| eq(t, k));
        let fl = eq(p[2], "FOR") && (eq(t, "UPDATE") || eq(t, "SHARE"));
        let sm = eq(p[0], "LOCK") && eq(p[1], "IN") && eq(p[2], "SHARE") && eq(t, "MODE"); g!(r dml || fl || sm => true); p = [p[1], p[2], t];
    }
    false
};
fn is_compound_trigger_header_ext(slice: &str, no_bs: bool) -> bool => {
    let Some((_, body_start)) = find_kw_span_ext(slice, &["FOR", "EACH", "ROW"], no_bs) else { return false; };
    if !has_kw_ext(&slice[..body_start], &["TRIGGER"], no_bs) {
        return false;
    }
    let mut lex = SqlLexer::new_ext(&slice[body_start..], 0, 1, no_bs);
    let Some((b'w', s1, e1)) = lex.next_non_hint() else { return false; };
    let mut kw = &slice[body_start + s1..body_start + e1];
    if let Some((b':', _, _)) = lex.clone_peek().next_non_hint() {
        let _ = lex.next_non_hint();
        let Some((b'w', s2, e2)) = lex.next_non_hint() else { return false; };
        kw = &slice[body_start + s2..body_start + e2];
    }
    ["BEGIN", "IF", "CASE", "LOOP", "WHILE", "REPEAT"]
        .iter()
        .any(|k| kw.eq_ignore_ascii_case(k))
};
/// Count unclosed compound trigger blocks (`BEGIN`, `IF`, `CASE`, `LOOP`, `WHILE`, `REPEAT`)
/// while preserving `;` boundaries so `END; IF` is never confused with `END IF`.
fn trigger_open_begin_depth_ext(slice: &str, no_bs: bool) -> usize => {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Block { Begin, If, CaseStmt, CaseExpr, Loop, While, Repeat }
    #[derive(Clone, Copy)]
    enum TTok<'a> { Semi, Colon, Word(&'a str), Other }

    let Some((_, body_start)) = find_kw_span_ext(slice, &["FOR", "EACH", "ROW"], no_bs) else { return 0; };
    let body = &slice[body_start..];
    let mut lex = SqlLexer::new_ext(body, 0, 1, no_bs);
    let mut toks: Vec<TTok<'_>> = Vec::new();
    let mut prev_dot = false;
    while let Some((k, s, e)) = lex.next_non_hint() {
        match k {
            b';' => { toks.push(TTok::Semi); prev_dot = false; }
            b':' => { toks.push(TTok::Colon); prev_dot = false; }
            b'.' => { toks.push(TTok::Other); prev_dot = true; }
            b'w' => {
                if !prev_dot { toks.push(TTok::Word(&body[s..e])); } else { toks.push(TTok::Other); }
                prev_dot = false;
            }
            _ => { toks.push(TTok::Other); prev_dot = false; }
        }
    }
    let mut stack: Vec<Block> = Vec::new();
    let mut at_stmt_start = true;
    let mut i = 0usize;
    while i < toks.len() {
        match toks[i] {
            TTok::Semi => {
                at_stmt_start = true;
                i += 1;
            }
            TTok::Colon => {
                at_stmt_start = true;
                i += 1;
            }
            TTok::Other => {
                at_stmt_start = false;
                i += 1;
            }
            TTok::Word(cur) => {
                if cur.eq_ignore_ascii_case("BEGIN") {
                    stack.push(Block::Begin);
                    at_stmt_start = true;
                } else if cur.eq_ignore_ascii_case("IF") && at_stmt_start {
                    stack.push(Block::If);
                    at_stmt_start = false;
                } else if cur.eq_ignore_ascii_case("LOOP") && at_stmt_start {
                    stack.push(Block::Loop);
                    at_stmt_start = true;
                } else if cur.eq_ignore_ascii_case("WHILE") && at_stmt_start {
                    stack.push(Block::While);
                    at_stmt_start = false;
                } else if cur.eq_ignore_ascii_case("REPEAT") && at_stmt_start {
                    stack.push(Block::Repeat);
                    at_stmt_start = true;
                } else if cur.eq_ignore_ascii_case("CASE") {
                    stack.push(if at_stmt_start { Block::CaseStmt } else { Block::CaseExpr });
                    at_stmt_start = false;
                } else if cur.eq_ignore_ascii_case("END") {
                    // Only treat `END <KW>` as a compound closer when NO `;` or punctuation separates them.
                    let next_word = match toks.get(i + 1) {
                        Some(TTok::Word(w)) => Some(*w),
                        _ => None,
                    };
                    if let Some(nw) = next_word {
                        let target = if nw.eq_ignore_ascii_case("IF") {
                            Some(Block::If)
                        } else if nw.eq_ignore_ascii_case("CASE") {
                            Some(Block::CaseStmt)
                        } else if nw.eq_ignore_ascii_case("LOOP") {
                            Some(Block::Loop)
                        } else if nw.eq_ignore_ascii_case("WHILE") {
                            Some(Block::While)
                        } else if nw.eq_ignore_ascii_case("REPEAT") {
                            Some(Block::Repeat)
                        } else {
                            None
                        };
                        if let Some(tb) = target {
                            if let Some(pos) = stack.iter().rposition(|&b| b == tb) {
                                stack.truncate(pos);
                            }
                            at_stmt_start = false;
                            i += 2;
                            continue;
                        }
                    }
                    if matches!(stack.last(), Some(Block::CaseExpr)) {
                        stack.pop();
                    } else if let Some(pos) = stack.iter().rposition(|&b| b == Block::Begin) {
                        stack.truncate(pos);
                    } else {
                        let _ = stack.pop();
                    }
                    at_stmt_start = false;
                } else if cur.eq_ignore_ascii_case("THEN")
                    || cur.eq_ignore_ascii_case("ELSE")
                    || cur.eq_ignore_ascii_case("DO")
                {
                    at_stmt_start = !matches!(stack.last(), Some(Block::CaseExpr));
                } else if matches!(toks.get(i + 1), Some(TTok::Colon)) && at_stmt_start {
                    // Labeled block (`lbl: BEGIN ...`) keeps `at_stmt_start` across `:`.
                    i += 2;
                    continue;
                } else {
                    at_stmt_start = false;
                }
                i += 1;
            }
        }
    }
    stack.len()
};
fn statement_slices_ext(sql: &str, no_bs: bool) -> impl Iterator<Item = &str> => {
    let mut lex = SqlLexer::new_ext(sql, 0, 0, no_bs);
    std::iter::from_fn(move || {
        let (mut st, mut has, mut trig) = (lex.pos, false, None::<bool>);
        while let Some((k, s, _)) = lex.next_raw() {
            match k {
                b'h' => {}
                b';' if !has => st = lex.pos,
                b';' => {
                    let is_trig = *trig.get_or_insert_with(|| is_compound_trigger_header_ext(&sql[st..s], no_bs));
                    if !is_trig || trigger_open_begin_depth_ext(&sql[st..s], no_bs) == 0 {
                        return Some(sql[st..s].trim());
                    }
                }
                _ => has = true,
            }
        }
        has.then(|| sql[st..].trim())
    })
};
fn classify_single_ext(sql: &str, no_bs: bool) -> StatementKind => {
    use StatementKind as K;
    let mut w = SqlLexer::new_ext(sql, 0, 1, no_bs); let (_, _, first, _, _) = g!(s w.next_word() => K::ReadOnly); match first.to_ascii_uppercase().as_str() {
        "SELECT" | "WITH" => [K::ReadOnly, K::Write][usize::from(query_requires_writer(w, first.len() == 4))],
        "EXPLAIN" => {
            if w.next_word().is_some_and(|(_, _, kw, _, _)| kw.eq_ignore_ascii_case("ANALYZE")) {
                parse_sql_ext(sql, no_bs).ok().and_then(|s| s.first().map(classify_statement)).unwrap_or(K::Write)
            } else {
                K::ReadOnly
            }
        }
        "SHOW" | "DESCRIBE" | "DESC" | "KILL" => K::ReadOnly, "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "SAVEPOINT" | "RELEASE" => K::Write,
        "CREATE" | "DROP" | "ALTER" | "TRUNCATE" | "ANALYZE" | "RENAME" => K::Ddl, "PREPARE" | "DEALLOCATE" | "EXECUTE" | "EXEC" => K::Prepared,
        "BEGIN" | "START" => g!(m K::TxBegin => read_only: has_kw_ext(sql, &["READ", "ONLY"], no_bs)), "COMMIT" => K::TxCommit,
        "ROLLBACK" => [K::TxRollback, K::Write][usize::from(has_kw_ext(sql, &["TO"], no_bs))], "USE" => K::UseDatabase,
        _ => parse_sql_ext(sql, no_bs).ok().and_then(|s| s.first().map(classify_statement)).unwrap_or(K::Write),
    }
};
fn tf_locks(f: &Tf) -> bool => match f {
    Tf::Derived { subquery, .. } => query_has_locks(subquery), Tf::NestedJoin { table_with_joins: t, .. } =>
        tf_locks(&t.relation) || t.joins.iter().any(|j| tf_locks(&j.relation)),
    _ => false,
};
fn se_locks(b: &Se) -> bool => match b {
    Se::Query(q) => query_has_locks(q), Se::SetOperation { left, right, .. } => se_locks(left) || se_locks(right),
    Se::Select(s) => s.from.iter().any(|t| tf_locks(&t.relation) || t.joins.iter().any(|j| tf_locks(&j.relation))), _ => false,
};
fn query_has_locks(q: &Query) -> bool => q.locks.iter().any(|l| matches!(l.lock_type, LockType::Update | LockType::Share))
    || q.with.as_ref().is_some_and(|w| w.cte_tables.iter().any(|c| query_has_locks(&c.query))) || se_locks(&q.body) || any_expr(q, |e| match e {
        E::Subquery(s) | E::Exists { subquery: s, .. } => query_has_locks(s), E::In { target: InTarget::Subquery(s), .. } => query_has_locks(s),
        _ => false,
    });
fn unquote_sql_string(raw: &str) -> Option<String> => {
    let &[q @ (b'\'' | b'"'), .., q2] = raw.trim().as_bytes() else { return None }; g!(r q != q2 => None);
    let no_bs = crate::expr::no_backslash_escapes();
    let (s, qc, mut out) = (raw.trim(), q as char, String::with_capacity(raw.len())); let mut cs = s[1..s.len() - 1].chars().peekable();
    while let Some(c) = cs.next() {
        match c {
            '\\' if !no_bs => out.extend(cs.next().map(|n| "nrt0".find(n).map_or(n, |i| b"\n\r\t\0"[i] as char))),
            c if c == qc && cs.peek() == Some(&qc) => (cs.next(), out.push(qc)).1, c => out.push(c),
        }
    }
    Some(out)
};
fn scan_parens(s: &str, start: usize, close_only: bool) -> (Option<usize>, Vec<&str>) => {
    let mut out = Vec::new();
    g!(r close_only && s.as_bytes().get(start) != Some(&b'(') => (None, out));
    let mut lex = SqlLexer::new(s, start, 1);
    let (mut d, mut seg) = (0i32, start);
    while let Some((k, ts, te)) = lex.next_non_hint() {
        match k {
            b'(' => d += 1,
            b')' if close_only && d == 1 => return (Some(ts), out),
            b')' => d -= 1,
            b',' if !close_only && d == 0 => {
                let p = s[seg..ts].trim();
                if !p.is_empty() { out.push(p); }
                seg = te;
            }
            _ => {}
        }
    }
    if !close_only {
        let p = s[seg..].trim();
        if !p.is_empty() { out.push(p); }
    }
    (None, out)
};
fn rewrite_member_of(sql: &str) -> String => {
    let (mut out, mut pos, mut n) = (String::with_capacity(sql.len() + 32), 0usize, 0usize);
    while n < MAX_MEMBER_OF_REWRITES
        && let Some((rs, re)) = find_kw_span(&sql[pos..], &["MEMBER", "OF"])
    {
        n += 1;
        out.push_str(&sql[pos..pos + rs]);
        let after = &sql[pos + re..];
        if let Some((b'(', open_rel, _)) = SqlLexer::new(after, 0, 1).next_non_hint()
            && let Some(close_rel) = scan_parens(after, open_rel, true).0
        {
            let l = find_lhs_start(&out);
            let lhs = out[l..].trim().to_owned();
            out.truncate(l);
            out.extend([" __json_member_of(", lhs.as_str(), ", ", &after[open_rel + 1..close_rel], ") "]);
            pos += re + close_rel + 1;
        } else {
            out.push_str(&sql[pos + rs..pos + re]);
            pos += re;
        }
    }
    out.push_str(&sql[pos..]);
    out
};
fn find_lhs_start(before: &str) -> usize => {
    let mut i = before.trim_end_matches(|c: char| c.is_ascii_whitespace()).len(); let (b, mut q, mut d) = (before.as_bytes(), None::<u8>, 0i32);
    while i > 0 {
        let (ch, p) = (b[i - 1], &b[..i - 1]); match (q, ch) {
            (Some(qt), c) if c == qt => {
                let bs = i - 1 - before[..i - 1].trim_end_matches('\\').len(); let ev = qt == b'`' || bs.is_multiple_of(2);
                let _ = ev.then(|| g!(b p.ends_with(&[qt]) => i -= 1; q = None));
            }
            (Some(_), _) => {}
            (None, b'\'' | b'"' | b'`') => q = Some(ch), (None, b')') => d += 1,
            (None, b'(' | b',' | b';' | b'=' | b'<' | b'!') if d == 0 => return i, (None, b'(') => d -= 1,
            (None, b'>') if d == 0 && !p.ends_with(b"-") && !p.ends_with(b"->") => return i, (None, c) if d == 0 && c.is_ascii_whitespace() => {
                let t = before[..i].trim_end(); let w = t.trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
                g!(r LHS_STOP_KW.iter().any(|k| t[w.len()..].eq_ignore_ascii_case(k)) => i);
            }
            _ => {}
        }
        i -= 1;
    }
    0
};
fn check_sql_token_complexity(tokens: &[TokenWithSpan]) -> DbResult<()> => {
    use Tk::*;
    // Each stack frame tracks `(is_paren, logical_chain_ops, sub_expr_ops)`.
    // Logical operators (`AND`/`OR`/`XOR`) terminate any prior higher-precedence
    // comparison/arithmetic sub-chain (`sub_expr_ops = 0`), so wide predicate lists like
    // `c0 = 0 OR c0 = 1 OR ... OR c0 = 199` reflect their true AST depth (~201) rather
    // than double-counting `=` + `OR` (~401), while deep flat chains (`1 + 1 + ...`) and
    // cumulative nested chains remain strictly bounded by `MAX_SQL_EXPR_OP_CHAIN`.
    let (mut st, mut set, mut ops) = (vec![(true, 0usize, 0usize)], vec![0usize], 0usize); let (mut pop, mut pval) = (false, false);
    let r = |s: &mut [(bool, usize, usize)]| { let top = s.last_mut().unwrap(); top.1 = 0; top.2 = 0; };
    let bump = |v: &mut usize, n, l| (*v < n).then(|| *v += 1)
        .ok_or_else(|| syn(format!("SQL {l} exceeds limit ({n})")));
    let ast_depth = |s: &[(bool, usize, usize)]| (s.len() - 1).saturating_add(s.iter().map(|&(_, l, sub)| l.saturating_add(sub)).sum::<usize>());
    let b_logical = |s: &mut [(bool, usize, usize)], ops: &mut usize| -> DbResult<()> {
        s.last_mut().unwrap().2 = 0;
        if ast_depth(s) >= MAX_SQL_EXPR_OP_CHAIN {
            return Err(syn(format!("SQL expression operator chain exceeds limit ({MAX_SQL_EXPR_OP_CHAIN})")));
        }
        bump(&mut s.last_mut().unwrap().1, MAX_SQL_EXPR_OP_CHAIN, "expression operator chain")?;
        bump(ops, MAX_SQL_STMT_OPS, "statement operator count")
    };
    let b = |s: &mut [(bool, usize, usize)], ops: &mut usize| -> DbResult<()> {
        if ast_depth(s) >= MAX_SQL_EXPR_OP_CHAIN {
            return Err(syn(format!("SQL expression operator chain exceeds limit ({MAX_SQL_EXPR_OP_CHAIN})")));
        }
        bump(&mut s.last_mut().unwrap().2, MAX_SQL_EXPR_OP_CHAIN, "expression operator chain")?;
        bump(ops, MAX_SQL_STMT_OPS, "statement operator count")
    }; let push = |st: &mut Vec<(bool, usize, usize)>, set: &mut Vec<usize>, p: bool| -> DbResult<()> {
        bump(&mut (st.len() - 1), MAX_SQL_PAREN_DEPTH, "nesting depth")?;
        if ast_depth(st) >= MAX_SQL_EXPR_OP_CHAIN {
            return Err(syn(format!("SQL expression nesting depth exceeds limit ({MAX_SQL_EXPR_OP_CHAIN})")));
        }
        st.push((p, 0, 0)); if p { set.push(0); } Ok(())
    }; for tw in tokens {
        (pop, pval) = match &tw.token {
            Whitespace(_) | EOF => continue, LParen | LBracket => { push(&mut st, &mut set, true)?; (true, false) }
            RParen | RBracket => {
                while st.len() > 1 && !st.last().unwrap().0 { st.pop(); }
                let _ = (st.len() > 1).then(|| (st.pop(), set.pop())); (false, true)
            }
            Comma => (r(&mut st), (true, false)).1,
            SemiColon => { r(&mut st); *set.last_mut().unwrap() = 0; if st.len() == 1 { ops = 0; } (false, false) }
            Period => {
                if ast_depth(&st) >= MAX_SQL_EXPR_OP_CHAIN {
                    return Err(syn(format!("SQL expression operator chain exceeds limit ({MAX_SQL_EXPR_OP_CHAIN})")));
                }
                bump(&mut st.last_mut().unwrap().2, MAX_SQL_EXPR_OP_CHAIN, "expression operator chain")?; (true, false)
            }
            LBrace | RBrace | Backslash | CopyData { .. } | Char(_) | RArrow => (false, false),
            Number(..) | Placeholder(_) | SingleQuotedString(_) | DoubleQuotedString(_)
            | TripleSingleQuotedString(_) | TripleDoubleQuotedString(_) | DollarQuotedString(_)
            | SingleQuotedByteStringLiteral(_) | DoubleQuotedByteStringLiteral(_)
            | TripleSingleQuotedByteStringLiteral(_) | TripleDoubleQuotedByteStringLiteral(_)
            | SingleQuotedRawStringLiteral(_) | DoubleQuotedRawStringLiteral(_)
            | TripleSingleQuotedRawStringLiteral(_) | TripleDoubleQuotedRawStringLiteral(_)
            | NationalStringLiteral(_) | QuoteDelimitedStringLiteral(_)
            | NationalQuoteDelimitedStringLiteral(_) | EscapedStringLiteral(_)
            | UnicodeStringLiteral(_) | HexStringLiteral(_) => (false, true), Word(w) => match w.keyword {
                Kw::UNION | Kw::INTERSECT | Kw::EXCEPT => {
                    r(&mut st); bump(set.last_mut().unwrap(), MAX_SQL_SET_OP_CHAIN, "set-operation chain")?; (false, false)
                }
                Kw::CASE => { push(&mut st, &mut set, false)?; (false, false) }
                Kw::WHEN | Kw::THEN | Kw::ELSE if !st.last().unwrap().0 => { let _ = (!pop).then(|| r(&mut st)); (false, false) }
                Kw::END if !st.last().unwrap().0 => (st.pop(), (false, true)).1,
                Kw::SELECT | Kw::FROM | Kw::WHERE | Kw::SET | Kw::VALUES | Kw::HAVING | Kw::ORDER
                | Kw::GROUP | Kw::ON | Kw::JOIN | Kw::LIMIT | Kw::OFFSET => { let _ = (st.len() == 1 && !pop).then(|| r(&mut st)); (false, false) }
                Kw::AND | Kw::OR | Kw::XOR => { b_logical(&mut st, &mut ops)?; (true, false) }
                Kw::NOT | Kw::NOTNULL | Kw::LIKE | Kw::ILIKE
                | Kw::BETWEEN | Kw::IS | Kw::IN | Kw::COLLATE | Kw::DIV | Kw::MOD | Kw::REGEXP
                | Kw::RLIKE | Kw::AT | Kw::SIMILAR | Kw::OVERLAPS | Kw::MATCH | Kw::GLOB
                | Kw::MEMBER | Kw::OPERATOR => { b(&mut st, &mut ops)?; (true, false) }
                _ => (false, true),
            }, Question if !pval => (false, true), _ => { b(&mut st, &mut ops)?; (true, false) }
        };
    }
    Ok(())
};
fn parse_where_tail(sql: &str, after_pos: usize) -> DbResult<(usize, Option<E>)> => {
    let tail = &sql[after_pos..];
    let Some((ws, we)) = find_kw_span(tail, &["WHERE"]) else { return Ok((sql.len(), None)); };
    let expr_sql = trim_sql(&tail[we..]);
    if expr_sql.is_empty() {
        return Err(syn("SHOW ... WHERE missing filter expression"));
    }
    if sql_mentions_internal_trigger_signal(expr_sql) {
        return Err(DbError::Forbidden("internal procedure cannot be invoked directly".into()));
    }
    let wrapped = format!("SELECT {expr_sql}");
    let (rw, _, _) = preprocess_extended_mysql_inner(&wrapped, false)?;
    let mut stmts = parse_sql(&rw)?;
    if stmts.len() != 1 {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    }
    norm_stmt(&mut stmts[0])?;
    let Some(S::Query(q)) = stmts.into_iter().next() else {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    };
    if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return Err(syn(format!("unexpected trailing clause in SHOW WHERE expression: {expr_sql}")));
    }
    let Se::Select(sel) = *q.body else {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    };
    let empty_gb = matches!(&sel.group_by, sqlparser::ast::GroupByExpr::Expressions(v, _) if v.is_empty());
    if sel.projection.len() != 1
        || !sel.from.is_empty()
        || sel.selection.is_some()
        || sel.having.is_some()
        || sel.distinct.is_some()
        || !empty_gb
    {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    }
    let Some(sqlparser::ast::SelectItem::UnnamedExpr(expr)) = sel.projection.into_iter().next() else {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    };
    Ok((after_pos + ws, Some(expr)))
};
fn parse_show_limit_tail(cur: &mut TokCursor<'_>) -> DbResult<(usize, Option<usize>)> => {
    if cur.eof() { return Ok((0, None)); }
    if !cur.eat_kw("LIMIT") {
        return Err(syn(format!("unexpected token '{}' in SHOW WARNINGS/ERRORS", cur.peek().unwrap().text)));
    }
    let n1 = cur.parse_u64().ok_or_else(|| syn("expected non-negative integer after LIMIT"))? as usize;
    if cur.eof() {
        return Ok((0, Some(n1)));
    }
    if cur.eat_char(b',') {
        let n2 = cur.parse_u64().ok_or_else(|| syn("expected row count after LIMIT offset,"))? as usize;
        if !cur.eof() {
            return Err(syn(format!("unexpected trailing token '{}' after LIMIT", cur.peek().unwrap().text)));
        }
        return Ok((n1, Some(n2)));
    }
    if cur.eat_kw("OFFSET") {
        let off = cur.parse_u64().ok_or_else(|| syn("expected non-negative integer after OFFSET"))? as usize;
        if !cur.eof() {
            return Err(syn(format!("unexpected trailing token '{}' after OFFSET", cur.peek().unwrap().text)));
        }
        return Ok((off, Some(n1)));
    }
    Err(syn(format!("unexpected token '{}' in LIMIT clause", cur.peek().unwrap().text)))
};
/// Returns `true` when `sql` is `KILL <id>` or `KILL CONNECTION <id>` (as opposed to `KILL QUERY <id>`).
pub fn is_kill_connection(sql: &str) -> bool => {
    let Some(mut cur) = TokCursor::from_sql(sql) else { return false; };
    if !cur.eat_kw("KILL") { return false; }
    let _ = cur.eat_kw("CONNECTION");
    cur.parse_u64().is_some() && cur.eof()
};
fn parse_show_like_or_where(sql: &str, cur: &mut TokCursor<'_>) -> DbResult<(Option<String>, Option<E>)> => {
    if cur.eof() {
        return Ok((None, None));
    }
    if cur.eat_kw("LIKE") {
        let pat = cur.parse_string_lit().ok_or_else(|| syn("SHOW ... LIKE requires a string literal"))?;
        if !cur.eof() {
            return Err(syn(format!("unexpected token '{}' after SHOW ... LIKE", cur.peek().unwrap().text)));
        }
        return Ok((Some(pat), None));
    }
    if cur.is_kw("WHERE") {
        let ws = cur.peek().unwrap().start;
        let (_, we) = parse_where_tail(sql, ws)?;
        return Ok((None, we));
    }
    Err(syn(format!("unexpected token '{}' in SHOW statement", cur.peek().unwrap().text)))
};
fn try_parse_extended_full(sql: &str) -> DbResult<ExtendedParseOut> => {
    use ExtendedCommand as Ec;
    let Some(mut cur) = TokCursor::from_sql(sql) else { return Ok((None, None, false, None)); };
    let (Some(t0), Some(t1)) = (cur.toks.first().copied(), cur.toks.get(1).copied()) else {
        return Ok((None, None, false, None));
    };
    if t0.kind != b'w' { return Ok((None, None, false, None)); }
    let none = || Ok((None, None, false, None));
    let some_ec = |c| Ok((Some(c), None, false, None));
    let some_ex = |c| Ok((None, None, false, Some(c)));
    let (w0, w1) = (t0.text.to_ascii_uppercase(), if t1.kind == b'w' { t1.text.to_ascii_uppercase() } else { String::new() });
    match (w0.as_str(), w1.as_str()) {
        ("EXPLAIN", "DISTRIBUTED") => {
            cur.pos = 2;
            let s = cur.remaining_sql();
            if s.is_empty() { none() } else { some_ec(g!(m Ec::ExplainDistributed => inner_sql: s.into())) }
        }
        ("ALTER", "TABLE") => {
            cur.pos = 2;
            let Some((database, table)) = cur.parse_qual_ident() else { return none(); };
            let saved = cur.pos;
            // `ALTER TABLE [db.]tbl ENABLE|DISABLE KEYS`
            if (cur.eat_kw("ENABLE") || cur.eat_kw("DISABLE")) && cur.eat_kw("KEYS") && cur.eof() {
                let enable = cur.toks[saved].text.eq_ignore_ascii_case("ENABLE");
                return some_ex(ExtraCommand::AlterTableKeys { database, table, enable });
            }
            cur.pos = saved;
            // `ALTER TABLE [db.]tbl CONVERT TO {CHARACTER SET | CHARSET} <cs> [COLLATE <coll>]`
            if cur.eat_kw("CONVERT") && cur.eat_kw("TO") {
                let has_cs = (cur.eat_kw("CHARACTER") && cur.eat_kw("SET")) || cur.eat_kw("CHARSET");
                if has_cs && let Some(charset) = cur.parse_ident_or_str() {
                    let collation = if cur.eat_kw("COLLATE") { cur.parse_ident_or_str() } else { None };
                    if cur.eof() && (!cur.toks[saved..].iter().any(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("COLLATE")) || collation.is_some()) {
                        return some_ex(ExtraCommand::AlterTableConvertCharset { database, table, charset, collation });
                    }
                }
            }
            cur.pos = saved;
            // `ALTER TABLE [db.]tbl ALTER {INDEX | KEY} <idx> {VISIBLE | INVISIBLE}`
            if cur.eat_kw("ALTER") && (cur.eat_kw("INDEX") || cur.eat_kw("KEY"))
                && let Some(index_name) = cur.parse_ident()
            {
                let vis = if cur.eat_kw("VISIBLE") { Some(true) } else if cur.eat_kw("INVISIBLE") { Some(false) } else { None };
                if let Some(visible) = vis && cur.eof() {
                    return some_ex(ExtraCommand::AlterTableIndexVisibility { database, table, index_name, visible });
                }
            }
            cur.pos = saved;
            // `ALTER TABLE [db.]tbl TRUNCATE PARTITION p0 [, p1 ...]`
            if cur.eat_kw("TRUNCATE") && cur.eat_kw("PARTITION") {
                let mut parts = Vec::new();
                while let Some(p) = cur.parse_ident() {
                    parts.push(p);
                    if !cur.eat_char(b',') { break; }
                }
                if !parts.is_empty() && cur.eof() {
                    return some_ex(ExtraCommand::AlterTableTruncatePartition { database, table, partitions: parts });
                }
            }
            cur.pos = saved;
            // `ALTER TABLE [db.]tbl DROP PARTITION [IF EXISTS] p0 [, p1 ...]`
            if cur.eat_kw("DROP") && cur.eat_kw("PARTITION") {
                let if_exists = cur.is_kw("IF") && cur.toks.get(cur.pos + 1).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("EXISTS"));
                if if_exists { cur.pos += 2; }
                let mut parts = Vec::new();
                while let Some(p) = cur.parse_ident() {
                    parts.push(p);
                    if !cur.eat_char(b',') { break; }
                }
                if !parts.is_empty() && cur.eof() {
                    return some_ex(ExtraCommand::AlterTableDropPartition { database, table, partitions: parts, if_exists });
                }
            }
            cur.pos = saved;
            // `ALTER TABLE [db.]tbl ADD PARTITION [IF NOT EXISTS] (...)`
            if cur.eat_kw("ADD") && cur.eat_kw("PARTITION") {
                let if_not_exists = cur.is_kw("IF")
                    && cur.toks.get(cur.pos + 1).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("NOT"))
                    && cur.toks.get(cur.pos + 2).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("EXISTS"));
                if if_not_exists { cur.pos += 3; }
                if let Some(lp) = cur.peek() && lp.kind == b'(' {
                    let rest = &sql[lp.start..];
                    if let Some(close) = scan_parens(rest, 0, true).0
                        && SqlLexer::new(rest, close + 1, 1)
                            .next_non_hint()
                            .is_none_or(|(k, _, _)| k == b';')
                    {
                        let inner = rest[1..close].trim();
                        let mut additions = Vec::new();
                        for item in scan_parens(inner, 0, false).1 {
                            let mut iw = SqlLexer::new(item, 0, 1);
                            let Some((_, kw)) = iw.next_tok() else { continue; };
                            if !kw.eq_ignore_ascii_case("PARTITION") {
                                return Err(syn(format!("expected PARTITION in ADD PARTITION list, got '{kw}'")));
                            }
                            let Some((p, raw)) = iw.next_ident_tok() else {
                                return Err(syn("missing partition name in ADD PARTITION"));
                            };
                            let (pn, rem) = (unquote_ident(raw), item[p..].trim());
                            if let Some((_, vlt)) = find_kw_span(rem, &["VALUES", "LESS", "THAN"]) {
                                let inner_b = strip_outer_parens(rem[vlt..].trim());
                                let bounds: Vec<Option<String>> = scan_parens(inner_b, 0, false).1.into_iter()
                                    .map(|v| (!v.eq_ignore_ascii_case("MAXVALUE")).then(|| v.into()))
                                    .collect();
                                if bounds.is_empty() {
                                    return Err(syn(format!("ADD PARTITION '{pn}' missing VALUES LESS THAN bound")));
                                }
                                additions.push(ParsedPartitionAdd::Range { name: pn, bounds });
                            } else if let Some((_, vin)) = find_kw_span(rem, &["VALUES", "IN"]) {
                                let inner_b = strip_outer_parens(rem[vin..].trim());
                                if inner_b.eq_ignore_ascii_case("DEFAULT") {
                                    additions.push(ParsedPartitionAdd::List { name: pn, tuples: Vec::new(), is_default: true });
                                } else {
                                    let raw_items = scan_parens(inner_b, 0, false).1;
                                    if raw_items.is_empty() {
                                        return Err(syn(format!("ADD PARTITION '{pn}' VALUES IN cannot be empty")));
                                    }
                                    let mut tuples = Vec::with_capacity(raw_items.len());
                                    for ri in raw_items {
                                        let stripped = strip_outer_parens(ri);
                                        if stripped.len() < ri.trim().len() {
                                            let vals: Vec<String> = scan_parens(stripped, 0, false).1.into_iter().map(str::to_owned).collect();
                                            tuples.push(vals);
                                        } else {
                                            tuples.push(vec![ri.to_owned()]);
                                        }
                                    }
                                    additions.push(ParsedPartitionAdd::List { name: pn, tuples, is_default: false });
                                }
                            } else {
                                return Err(syn(format!("ADD PARTITION '{pn}' requires VALUES LESS THAN or VALUES IN")));
                            }
                        }
                        if !additions.is_empty() {
                            return some_ex(ExtraCommand::AlterTableAddPartition { database, table, if_not_exists, partitions: additions });
                        }
                    }
                }
            }
            cur.pos = saved;
            // `ALTER TABLE [db.]tbl SPLIT PARTITION <target> AT (<expr>) INTO (PARTITION <l>, PARTITION <r> [ON CELL <c>])`
            if cur.eat_kw("SPLIT") && cur.eat_kw("PARTITION") {
                fn kp<'a>(s: &'a str, kw: &str) -> Option<(&'a str, &'a str)> {
                    find_kw_span(s, &[kw]).and_then(|(_, e)| {
                        let r = &s[e..];
                        let (b'(', o, _) = SqlLexer::new(r, 0, 1).next_non_hint()? else { return None; };
                        scan_parens(r, o, true).0.map(|c| (r[o + 1..c].trim(), r[c + 1..].trim()))
                    })
                }
                if let Some(target) = cur.parse_ident() {
                    let after = cur.remaining_sql();
                    if let Some((split_at_sql, av)) = kp(after, "AT")
                        && let Some((into_inner, trailing)) = kp(av, "INTO")
                        && SqlLexer::new(trailing, 0, 1).next_non_hint().is_none()
                    {
                        let parts = scan_parens(into_inner, 0, false).1;
                        if parts.len() == 2 {
                            let part = |s: &str| {
                                let mut w = SqlLexer::new(s, 0, 1);
                                g!(r !w.next_tok()?.1.eq_ignore_ascii_case("PARTITION") => None);
                                let (ne, nm) = w.next_ident_tok()?;
                                let r = s[ne..].trim();
                                let c = find_kw_span(r, &["ON", "CELL"]).map(|(_, e)| {
                                    SqlLexer::new(&r[e..], 0, 1).next_non_hint()
                                        .map(|(_, s2, e2)| unquote_any(&r[e + s2..e + e2]))
                                        .unwrap_or_else(|| unquote_any(&r[e..]))
                                });
                                Some((unquote_ident(nm), c))
                            };
                            if let (Some((left_name, _)), Some((right_name, target_cell))) = (part(parts[0]), part(parts[1])) {
                                return some_ec(g!(m Ec::SplitPartition => database, table, target_partition: target,
                                    split_at_sql: split_at_sql.into(), left_name, right_name, target_cell));
                            }
                        }
                    }
                }
            }
            cur.pos = saved;
            // `ALTER TABLE [db.]tbl RENAME {INDEX | KEY} <old> TO <new>`
            if cur.eat_kw("RENAME") && (cur.eat_kw("INDEX") || cur.eat_kw("KEY"))
                && let Some(old_name) = cur.parse_ident()
                && cur.eat_kw("TO")
                && let Some(new_name) = cur.parse_ident()
                && cur.eof()
            {
                return some_ec(g!(m Ec::RenameIndex => database, table, old_name, new_name));
            }
            none()
        }
        ("ANALYZE", _) if !has_kw(sql, &["HISTOGRAM"]) => {
            cur.pos = 1;
            let _ = cur.eat_kw("LOCAL") || cur.eat_kw("NO_WRITE_TO_BINLOG");
            if !cur.eat_kw("TABLE") { return none(); }
            let mut tables = Vec::new();
            while let Some(q) = cur.parse_qual_ident() {
                tables.push(q);
                if !cur.eat_char(b',') { break; }
            }
            if tables.is_empty() || !cur.eof() { none() } else { some_ex(ExtraCommand::AnalyzeTables { tables }) }
        }
        ("CREATE", "GLOBAL") => {
            cur.pos = 2;
            let unique = cur.eat_kw("UNIQUE");
            if !cur.eat_kw("INDEX") { return none(); }
            let Some(index_name) = cur.parse_ident() else { return none(); };
            if !cur.eat_kw("ON") { return none(); }
            let Some((database, table)) = cur.parse_qual_ident() else { return none(); };
            if !cur.eat_char(b'(') { return none(); }
            let mut columns = Vec::new();
            while let Some(c) = cur.parse_ident() {
                columns.push(c);
                if !cur.eat_char(b',') { break; }
            }
            if !cur.eat_char(b')') || columns.is_empty() || !cur.eof() {
                none()
            } else {
                some_ec(g!(m Ec::CreateGlobalIndex => unique, index_name, database, table, columns))
            }
        }
        ("SHOW", "ENGINES") => {
            cur.pos = 2;
            if cur.eof() { some_ec(Ec::ShowEngines) } else { Err(syn(format!("unexpected token '{}' after SHOW ENGINES", cur.peek().unwrap().text))) }
        }
        ("SHOW", "PROCESSLIST") => {
            cur.pos = 2;
            if cur.eof() { some_ec(Ec::ShowProcesslist { full: false }) } else { Err(syn(format!("unexpected token '{}' after SHOW PROCESSLIST", cur.peek().unwrap().text))) }
        }
        ("SHOW", "FULL") if cur.toks.get(2).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("PROCESSLIST")) => {
            cur.pos = 3;
            if cur.eof() { some_ec(Ec::ShowProcesslist { full: true }) } else { Err(syn(format!("unexpected token '{}' after SHOW FULL PROCESSLIST", cur.peek().unwrap().text))) }
        }
        ("SHOW", "GRANTS") => {
            cur.pos = 2;
            let for_user = if cur.eof() {
                None
            } else if cur.eat_kw("FOR") {
                if cur.eat_kw("CURRENT_USER") {
                    if cur.eat_char(b'(') && !cur.eat_char(b')') {
                        return Err(syn("expected ')' after CURRENT_USER("));
                    }
                    if !cur.eof() {
                        return Err(syn(format!("unexpected token '{}' in SHOW GRANTS", cur.peek().unwrap().text)));
                    }
                    Some("CURRENT_USER()".into())
                } else {
                    let u = cur.next().filter(|t| t.kind == b'w' || t.kind == b'q')
                        .ok_or_else(|| syn("SHOW GRANTS FOR requires a user specification"))?;
                    let spec = if cur.eat_char(b'@') {
                        let h = cur.next().filter(|t| t.kind == b'w' || t.kind == b'q')
                            .ok_or_else(|| syn("SHOW GRANTS FOR missing host after '@'"))?;
                        format!("{}@{}", u.text, h.text)
                    } else {
                        u.text.to_owned()
                    };
                    if !cur.eof() {
                        return Err(syn(format!("unexpected token '{}' in SHOW GRANTS", cur.peek().unwrap().text)));
                    }
                    Some(spec)
                }
            } else {
                return Err(syn(format!("unexpected token '{}' in SHOW GRANTS", cur.peek().unwrap().text)));
            };
            some_ex(ExtraCommand::ShowGrants { for_user })
        }
        ("SHOW", "WARNINGS" | "ERRORS") => {
            let errors_only = w1 == "ERRORS";
            cur.pos = 2;
            let (offset, limit) = parse_show_limit_tail(&mut cur)?;
            some_ex(ExtraCommand::ShowWarnings { errors_only, count_only: false, limit, offset })
        }
        ("SHOW", "COUNT") => {
            cur.pos = 2;
            if cur.eat_char(b'(') && cur.eat_char(b'*') && cur.eat_char(b')') {
                let errors_only = if cur.eat_kw("ERRORS") {
                    Some(true)
                } else if cur.eat_kw("WARNINGS") {
                    Some(false)
                } else {
                    None
                };
                if let Some(errors_only) = errors_only && cur.eof() {
                    return some_ex(ExtraCommand::ShowWarnings { errors_only, count_only: true, limit: None, offset: 0 });
                }
            }
            none()
        }
        ("SHOW", "PROCEDURE" | "FUNCTION") if cur.toks.get(2).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("STATUS")) => {
            let is_proc = w1 == "PROCEDURE";
            cur.pos = 3;
            let (like, where_expr) = parse_show_like_or_where(sql, &mut cur)?;
            some_ex(if is_proc {
                ExtraCommand::ShowProcedureStatus { like, where_expr }
            } else {
                ExtraCommand::ShowFunctionStatus { like, where_expr }
            })
        }
        ("SHOW", "EVENTS") => {
            cur.pos = 2;
            let database = if cur.eat_kw("FROM") || cur.eat_kw("IN") {
                Some(cur.parse_ident().ok_or_else(|| syn("SHOW EVENTS FROM/IN requires database name"))?)
            } else {
                None
            };
            let (like, where_expr) = parse_show_like_or_where(sql, &mut cur)?;
            some_ex(ExtraCommand::ShowEvents { database, like, where_expr })
        }
        ("KILL", _) => {
            cur.pos = 1;
            let is_conn = if cur.eat_kw("QUERY") {
                false
            } else {
                let _ = cur.eat_kw("CONNECTION");
                true
            };
            match cur.parse_u64() {
                Some(query_id) if cur.eof() => Ok((Some(Ec::KillQuery { query_id }), None, is_conn, None)),
                _ => none(),
            }
        }
        ("SHOW", "CREATE") if cur.toks.get(2).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("TRIGGER")) => {
            cur.pos = 3;
            let (database, name) = cur.parse_qual_ident().ok_or_else(|| syn("SHOW CREATE TRIGGER requires trigger name"))?;
            if !cur.eof() {
                return Err(syn(format!("unexpected token '{}' after SHOW CREATE TRIGGER", cur.peek().unwrap().text)));
            }
            some_ex(ExtraCommand::ShowCreateTrigger { database, name })
        }
        ("SHOW", "CREATE") if cur.toks.get(2).is_some_and(|t| t.kind == b'w' && (t.text.eq_ignore_ascii_case("DATABASE") || t.text.eq_ignore_ascii_case("SCHEMA"))) => {
            cur.pos = 3;
            if cur.is_kw("IF")
                && cur.toks.get(cur.pos + 1).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("NOT"))
                && cur.toks.get(cur.pos + 2).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("EXISTS"))
            {
                cur.pos += 3;
            }
            let Some(database) = cur.parse_ident() else { return none(); };
            if !cur.eof() {
                return Err(syn(format!("unexpected token '{}' after SHOW CREATE DATABASE", cur.peek().unwrap().text)));
            }
            some_ec(g!(m Ec::ShowCreateDatabase => database))
        }
        ("SHOW", "PARTITIONS" | "INDEX" | "INDEXES" | "KEYS") => {
            let is_part = w1 == "PARTITIONS";
            cur.pos = 2;
            if !(cur.eat_kw("FROM") || cur.eat_kw("IN")) {
                return Err(syn("SHOW INDEX/PARTITIONS requires FROM or IN"));
            }
            let (d, table) = cur.parse_qual_ident().ok_or_else(|| syn("SHOW INDEX/PARTITIONS requires table name"))?;
            let explicit_db = if cur.eat_kw("FROM") || cur.eat_kw("IN") {
                Some(cur.parse_ident().ok_or_else(|| syn("SHOW INDEX/PARTITIONS FROM/IN requires database name"))?)
            } else {
                None
            };
            let database = explicit_db.or(d);
            let where_expr = if is_part {
                if !cur.eof() {
                    return Err(syn(format!("unexpected token '{}' in SHOW PARTITIONS", cur.peek().unwrap().text)));
                }
                None
            } else if cur.eof() {
                None
            } else if cur.is_kw("WHERE") {
                let ws = cur.peek().unwrap().start;
                parse_where_tail(sql, ws)?.1
            } else {
                return Err(syn(format!("unexpected token '{}' in SHOW INDEX", cur.peek().unwrap().text)));
            };
            let ec = g!(b is_part => Ec::ShowPartitions { database, table }; Ec::ShowIndexes { table, database });
            Ok((Some(ec), where_expr, false, None))
        }
        ("SHOW", "TABLE") if cur.toks.get(2).is_some_and(|t| t.kind == b'w' && t.text.eq_ignore_ascii_case("STATUS")) => {
            cur.pos = 3;
            let database = if cur.eat_kw("FROM") || cur.eat_kw("IN") {
                Some(cur.parse_ident().ok_or_else(|| syn("SHOW TABLE STATUS FROM/IN requires database name"))?)
            } else {
                None
            };
            let (like, where_expr) = parse_show_like_or_where(sql, &mut cur)?;
            Ok((Some(Ec::ShowTableStatus { database, like }), where_expr, false, None))
        }
        ("SHOW", "TRIGGERS") => {
            cur.pos = 2;
            let database = if cur.eat_kw("FROM") || cur.eat_kw("IN") {
                Some(cur.parse_ident().ok_or_else(|| syn("SHOW TRIGGERS FROM/IN requires database name"))?)
            } else {
                None
            };
            let (like, where_expr) = parse_show_like_or_where(sql, &mut cur)?;
            Ok((Some(Ec::ShowTriggers { database, like }), where_expr, false, None))
        }
        _ => none(),
    }
};
fn rewrite_bit_literals(sql: &str) -> String => {
    let mut lex = SqlLexer::new(sql, 0, 1);
    let mut reps: Vec<(usize, usize, String)> = Vec::new();
    let mut prev_dot = false;
    while let Some((k, s, e)) = lex.next_non_hint() {
        if k == b'w' && !prev_dot {
            let tok = &sql[s..e];
            // Per MySQL 8.0/8.4 spec, bit literals strictly use lowercase `0b`; uppercase `0B...` is a legal identifier.
            if tok.len() >= 3
                && tok.starts_with("0b")
                && tok.as_bytes()[2..].iter().all(|&b| b == b'0' || b == b'1')
            {
                reps.push((s, e, format!("b'{}'", &tok[2..])));
            }
        }
        prev_dot = k == b'.';
    }
    if reps.is_empty() { return sql.to_owned(); }
    let mut out = String::with_capacity(sql.len() + reps.len() * 2);
    let mut pos = 0usize;
    for (s, e, rep) in reps {
        out.push_str(&sql[pos..s]);
        out.push_str(&rep);
        pos = e;
    }
    out.push_str(&sql[pos..]);
    out
};
/// Structurally skip optional `EXPLAIN [ANALYZE | EXTENDED | PARTITIONS | FORMAT = <fmt>]`
/// and optional `WITH [RECURSIVE] <cte> [(cols)] AS [[NOT] MATERIALIZED] (<query>) [, ...]`
/// and return the byte span and keyword of the statement's top-level DML verb (`UPDATE`/`DELETE`).
fn locate_head_dml(sql: &str) -> Option<(usize, usize, &str)> => {
    let mut lex = SqlLexer::new(sql, 0, 1);
    let mut cur = lex.next_non_hint()?;
    // 1. Optional `EXPLAIN [...]` prefix
    if cur.0 == b'w' && sql[cur.1..cur.2].eq_ignore_ascii_case("EXPLAIN") {
        loop {
            cur = lex.next_non_hint()?;
            if cur.0 != b'w' { return None; }
            let w = &sql[cur.1..cur.2];
            if w.eq_ignore_ascii_case("ANALYZE")
                || w.eq_ignore_ascii_case("EXTENDED")
                || w.eq_ignore_ascii_case("PARTITIONS")
            {
                continue;
            }
            if w.eq_ignore_ascii_case("FORMAT") {
                let eq_or_val = lex.next_non_hint()?;
                if eq_or_val.0 == b'=' {
                    let _ = lex.next_non_hint()?;
                }
                continue;
            }
            break;
        }
    }
    // 2. Optional `WITH [RECURSIVE] <cte_list>`
    if cur.0 == b'w' && sql[cur.1..cur.2].eq_ignore_ascii_case("WITH") {
        let mut next = lex.next_non_hint()?;
        if next.0 == b'w' && sql[next.1..next.2].eq_ignore_ascii_case("RECURSIVE") {
            next = lex.next_non_hint()?;
        }
        loop {
            // CTE name (`w` or quoted ident `q`)
            if next.0 != b'w' && next.0 != b'q' { return None; }
            // Optional `(col_list)` before `AS`
            let mut tok = lex.next_non_hint()?;
            if tok.0 == b'(' {
                let mut depth = 1i32;
                while depth > 0 {
                    let (tk, _, _) = lex.next_non_hint()?;
                    match tk { b'(' => depth += 1, b')' => depth -= 1, _ => {} }
                }
                tok = lex.next_non_hint()?;
            }
            if tok.0 != b'w' || !sql[tok.1..tok.2].eq_ignore_ascii_case("AS") { return None; }
            tok = lex.next_non_hint()?;
            // Optional `[NOT] MATERIALIZED`
            if tok.0 == b'w' && sql[tok.1..tok.2].eq_ignore_ascii_case("NOT") {
                tok = lex.next_non_hint()?;
            }
            if tok.0 == b'w' && sql[tok.1..tok.2].eq_ignore_ascii_case("MATERIALIZED") {
                tok = lex.next_non_hint()?;
            }
            // CTE body `(...)`
            if tok.0 != b'(' { return None; }
            let mut depth = 1i32;
            while depth > 0 {
                let (tk, _, _) = lex.next_non_hint()?;
                match tk { b'(' => depth += 1, b')' => depth -= 1, _ => {} }
            }
            cur = lex.next_non_hint()?;
            if cur.0 == b',' {
                next = lex.next_non_hint()?;
                continue;
            }
            break;
        }
    }
    if cur.0 == b'w' {
        let w = &sql[cur.1..cur.2];
        if w.eq_ignore_ascii_case("UPDATE") || w.eq_ignore_ascii_case("DELETE") {
            return Some((cur.1, cur.2, w));
        }
    }
    None
};
fn rewrite_update_comma_joins(sql: &str) -> String => {
    let Some((_, upd_end, kw)) = locate_head_dml(sql) else { return sql.to_owned(); };
    if !kw.eq_ignore_ascii_case("UPDATE") { return sql.to_owned(); }
    let mut lex = SqlLexer::new(sql, upd_end, 1);
    let (mut depth, mut prev_as, mut prev_dot) = (0i32, false, false);
    let mut set_start: Option<usize> = None;
    let mut commas: Vec<usize> = Vec::new();
    while let Some((k, s, e)) = lex.next_non_hint() {
        match k {
            b'(' => { depth += 1; prev_as = false; prev_dot = false; }
            b')' => { depth -= 1; prev_as = false; prev_dot = false; }
            b',' if depth == 0 => { commas.push(s); prev_as = false; prev_dot = false; }
            b'.' if depth == 0 => { prev_dot = true; prev_as = false; }
            b'w' if depth == 0 => {
                let w = &sql[s..e];
                if !prev_as && !prev_dot && w.eq_ignore_ascii_case("SET") {
                    set_start = Some(s);
                    break;
                }
                prev_as = w.eq_ignore_ascii_case("AS");
                prev_dot = false;
            }
            _ => { prev_as = false; prev_dot = false; }
        }
    }
    if commas.is_empty() || set_start.is_none() { return sql.to_owned(); }
    let mut out = String::with_capacity(sql.len() + commas.len() * 11);
    let mut pos = 0usize;
    for cpos in commas {
        out.push_str(&sql[pos..cpos]);
        out.push_str(" CROSS JOIN ");
        pos = cpos + 1;
    }
    out.push_str(&sql[pos..]);
    out
};
fn strip_dml_ignore(sql: &mut String) -> bool => {
    let Some((_, dml_end, _)) = locate_head_dml(sql) else { return false; };
    let mut lex = SqlLexer::new(sql, dml_end, 1);
    let mut ignore_span: Option<(usize, usize)> = None;
    while let Some((k, s, e)) = lex.next_non_hint() {
        if k != b'w' { break; }
        let w = &sql[s..e];
        if w.eq_ignore_ascii_case("IGNORE") {
            ignore_span = Some((s, e));
            break;
        }
        if w.eq_ignore_ascii_case("LOW_PRIORITY") || w.eq_ignore_ascii_case("QUICK") {
            continue;
        }
        break;
    }
    if let Some((s, e)) = ignore_span {
        sql.replace_range(s..e, " ");
        true
    } else {
        false
    }
};
fn parse_alter_table_option_clause(clause: &str) -> DbResult<Option<String>> => {
    let mut lex = SqlLexer::new(clause, 0, 1);
    let mut toks: Vec<(u8, &str)> = Vec::new();
    while let Some((k, s, e)) = lex.next_non_hint() {
        toks.push((k, &clause[s..e]));
    }
    if toks.is_empty() { return Ok(None); }
    let mut i = 0usize;
    let mut props: Vec<String> = Vec::new();
    let mut extra_ops: Vec<String> = Vec::new();
    let mut seen_charset: Option<String> = None;
    let mut seen_collation: Option<String> = None;
    while i < toks.len() {
        let (k, w) = toks[i];
        if k != b'w' { return Ok(None); }
        let up = w.to_ascii_uppercase();
        let (norm_key, need_val) = match up.as_str() {
            "DEFAULT" => {
                i += 1;
                let Some(&(k2, w2)) = toks.get(i) else { return Ok(None); };
                if k2 != b'w' { return Ok(None); }
                match w2.to_ascii_uppercase().as_str() {
                    "CHARSET" => ("DEFAULT CHARSET", true),
                    "COLLATE" => ("DEFAULT COLLATE", true),
                    "CHARACTER" => {
                        i += 1;
                        let Some(&(k3, w3)) = toks.get(i) else { return Ok(None); };
                        if k3 != b'w' || !w3.eq_ignore_ascii_case("SET") { return Ok(None); }
                        ("DEFAULT CHARACTER SET", true)
                    }
                    _ => return Ok(None),
                }
            }
            "CHARACTER" => {
                i += 1;
                let Some(&(k2, w2)) = toks.get(i) else { return Ok(None); };
                if k2 != b'w' || !w2.eq_ignore_ascii_case("SET") { return Ok(None); }
                ("CHARACTER SET", true)
            }
            "ENABLE" | "DISABLE" => {
                i += 1;
                let Some(&(k2, w2)) = toks.get(i) else { return Ok(None); };
                if k2 != b'w' || !w2.eq_ignore_ascii_case("KEYS") { return Ok(None); }
                if up == "ENABLE" { ("ENABLE KEYS", false) } else { ("DISABLE KEYS", false) }
            }
            "CHARSET" => ("CHARSET", true),
            "COLLATE" => ("COLLATE", true),
            "COMMENT" => ("COMMENT", true),
            "ENGINE" => ("ENGINE", true),
            "ROW_FORMAT" => ("ROW_FORMAT", true),
            "STATS_PERSISTENT" => ("STATS_PERSISTENT", true),
            "STATS_AUTO_RECALC" => ("STATS_AUTO_RECALC", true),
            "STATS_SAMPLE_PAGES" => ("STATS_SAMPLE_PAGES", true),
            "PACK_KEYS" => ("PACK_KEYS", true),
            "CHECKSUM" => ("CHECKSUM", true),
            "DELAY_KEY_WRITE" => ("DELAY_KEY_WRITE", true),
            "COMPRESSION" => ("COMPRESSION", true),
            "ENCRYPTION" => ("ENCRYPTION", true),
            "KEY_BLOCK_SIZE" => ("KEY_BLOCK_SIZE", true),
            "AVG_ROW_LENGTH" => ("AVG_ROW_LENGTH", true),
            "MIN_ROWS" => ("MIN_ROWS", true),
            "MAX_ROWS" => ("MAX_ROWS", true),
            "AUTO_INCREMENT" => ("AUTO_INCREMENT", true),
            "ALGORITHM" => ("ALGORITHM", true),
            "LOCK" => ("LOCK", true),
            "FORCE" => ("FORCE", false),
            _ => return Ok(None),
        };
        i += 1;
        if !need_val {
            props.push(format!("`{norm_key}` = '1'"));
            continue;
        }
        if toks.get(i).is_some_and(|&(tk, _)| tk == b'=') {
            i += 1;
        }
        let Some(&(vk, vw)) = toks.get(i) else { return Ok(None); };
        if norm_key == "COMMENT" {
            if vk != b'q' || !(vw.starts_with('\'') || vw.starts_with('"')) { return Ok(None); }
        } else if vk != b'w' && vk != b'q' {
            return Ok(None);
        }
        let val_str = unquote_any(vw);
        match norm_key {
            "AUTO_INCREMENT" => {
                if val_str.is_empty() || !val_str.bytes().all(|b| b.is_ascii_digit()) { return Ok(None); }
                extra_ops.push(format!("AUTO_INCREMENT = {val_str}"));
            }
            "ALGORITHM" => {
                let u = val_str.to_ascii_uppercase();
                if !matches!(u.as_str(), "DEFAULT" | "INSTANT" | "INPLACE" | "COPY") { return Ok(None); }
                extra_ops.push(format!("ALGORITHM = {u}"));
            }
            "LOCK" => {
                let u = val_str.to_ascii_uppercase();
                if !matches!(u.as_str(), "DEFAULT" | "NONE" | "SHARED" | "EXCLUSIVE") { return Ok(None); }
                extra_ops.push(format!("LOCK = {u}"));
            }
            _ => {
                if matches!(norm_key, "CHARSET" | "DEFAULT CHARSET" | "CHARACTER SET" | "DEFAULT CHARACTER SET") {
                    seen_charset = Some(val_str.clone());
                } else if matches!(norm_key, "COLLATE" | "DEFAULT COLLATE") {
                    seen_collation = Some(val_str.clone());
                }
                props.push(format!("`{norm_key}` = {}", quote_mysql_string(&val_str, '\'')));
            }
        }
        i += 1;
    }
    if let (Some(cs), Some(coll)) = (seen_charset, seen_collation)
        && let (Ok(cs_def), Ok(c_val)) = (
            simpledb_common::Collation::default_for_charset(&cs),
            simpledb_common::Collation::try_from_name(&coll),
        )
        && !cs_def.charset().eq_ignore_ascii_case(c_val.charset())
    {
        return Err(DbError::UnknownCollation(format!(
            "COLLATION '{}' is not valid for CHARACTER SET '{}'",
            c_val.sql_name(),
            cs
        )));
    }
    if props.is_empty() && extra_ops.len() <= 1 {
        // Standalone `AUTO_INCREMENT = N`, `ALGORITHM = ...`, or `LOCK = ...` is parsed natively by sqlparser.
        return Ok(None);
    }
    let mut parts: Vec<String> = Vec::with_capacity(extra_ops.len() + 1);
    if !props.is_empty() {
        parts.push(format!("SET TBLPROPERTIES ({})", props.join(", ")));
    }
    parts.extend(extra_ops);
    Ok(Some(parts.join(", ")))
};
fn rewrite_drop_check_clause(clause: &str) -> Option<String> => {
    let mut lex = SqlLexer::new(clause, 0, 1);
    let (b'w', s1, e1) = lex.next_non_hint()? else { return None; };
    if !clause[s1..e1].eq_ignore_ascii_case("DROP") { return None; }
    let (b'w', s2, e2) = lex.next_non_hint()? else { return None; };
    if !clause[s2..e2].eq_ignore_ascii_case("CHECK") { return None; }
    // Only rewrite `DROP CHECK <constraint_name>` when followed by a constraint identifier
    // (NOT `ALTER TABLE t DROP check` or `ALTER TABLE t DROP check CASCADE/RESTRICT` dropping column `check`).
    let (k3, s3, e3) = lex.next_non_hint()?;
    let w3 = &clause[s3..e3];
    let is_ident3 = k3 == b'w' || (k3 == b'q' && (w3.starts_with('`') || w3.starts_with('"')));
    if !is_ident3 { return None; }
    if k3 == b'w' && (w3.eq_ignore_ascii_case("CASCADE") || w3.eq_ignore_ascii_case("RESTRICT")) {
        return None;
    }
    let mut out = String::with_capacity(clause.len() + 5);
    out.push_str(&clause[..s1]);
    out.push_str("DROP CONSTRAINT");
    out.push_str(&clause[e2..]);
    Some(out)
};
fn rewrite_alter_table_options(sql: &str) -> DbResult<String> => {
    let mut lex = SqlLexer::new(sql, 0, 1);
    let Some((b'w', s1, e1)) = lex.next_non_hint() else { return Ok(sql.to_owned()); };
    if !sql[s1..e1].eq_ignore_ascii_case("ALTER") { return Ok(sql.to_owned()); }
    let Some((b'w', s2, e2)) = lex.next_non_hint() else { return Ok(sql.to_owned()); };
    if !sql[s2..e2].eq_ignore_ascii_case("TABLE") { return Ok(sql.to_owned()); }
    let Some((kt, _, mut tbl_end)) = lex.next_non_hint() else { return Ok(sql.to_owned()); };
    if kt != b'w' && kt != b'q' { return Ok(sql.to_owned()); }
    if let Some((b'.', _, _)) = lex.clone_peek().next_non_hint() {
        let _ = lex.next_non_hint();
        if let Some((kt2, _, e_t2)) = lex.next_non_hint() && (kt2 == b'w' || kt2 == b'q') {
            tbl_end = e_t2;
        } else {
            return Ok(sql.to_owned());
        }
    }
    let tail_trimmed = trim_sql(&sql[tbl_end..]);
    if tail_trimmed.is_empty() { return Ok(sql.to_owned()); }
    let clauses = scan_parens(tail_trimmed, 0, false).1;
    if clauses.is_empty() { return Ok(sql.to_owned()); }
    let mut any_changed = false;
    let mut rewritten: Vec<String> = Vec::with_capacity(clauses.len());
    for cl in clauses {
        if let Some(rep) = rewrite_drop_check_clause(cl) {
            rewritten.push(rep);
            any_changed = true;
        } else if let Some(rep) = parse_alter_table_option_clause(cl)? {
            rewritten.push(rep);
            any_changed = true;
        } else {
            rewritten.push(cl.to_owned());
        }
    }
    if !any_changed { return Ok(sql.to_owned()); }
    Ok(format!("{} {}", &sql[..tbl_end], rewritten.join(", ")))
};
fn rewrite_create_inverted_index(sql: &str) -> Option<String> => {
    let mut lex = SqlLexer::new(sql, 0, 1);
    let (b'w', s1, e1) = lex.next_non_hint()? else { return None; };
    if !sql[s1..e1].eq_ignore_ascii_case("CREATE") { return None; }
    let (b'w', s2, e2) = lex.next_non_hint()? else { return None; };
    if !sql[s2..e2].eq_ignore_ascii_case("INVERTED") { return None; }
    let (b'w', s3, e3) = lex.next_non_hint()? else { return None; };
    if !sql[s3..e3].eq_ignore_ascii_case("INDEX") { return None; }
    let mut out = String::with_capacity(sql.len());
    out.push_str(&sql[..s2]);
    out.push_str(&sql[e2..]);
    Some(out)
};
fn preprocess_extended_mysql(sql: &str) -> DbResult<(String, bool, bool)> => {
    preprocess_extended_mysql_inner(sql, false)
};
fn preprocess_extended_mysql_inner(sql: &str, allow_trigger_signal: bool) -> DbResult<(String, bool, bool)> => {
    let body = |raw: &str| -> DbResult<(String, bool, bool)> {
        if !allow_trigger_signal && sql_mentions_internal_trigger_signal(raw) {
            return Err(DbError::Forbidden("internal procedure cannot be invoked directly".into()));
        }
        let (mut hint, mut out) = (false, raw.trim().to_string());
        let dml_ignore = strip_dml_ignore(&mut out);
        // Rewrite `ALTER TABLE ... DROP CHECK <name>` and MySQL table-option clauses.
        if first_word_eq(&out, "ALTER") && has_kw(&out, &["ALTER", "TABLE"]) {
            out = rewrite_alter_table_options(&out)?;
        }
        // Rewrite ALL `LOCK IN SHARE MODE` -> `FOR SHARE` outside quotes/comments
        {
            let mut pos = 0usize;
            while let Some((ls, le)) = find_kw_span(&out[pos..], &["LOCK", "IN", "SHARE", "MODE"]) {
                let (as_, ae) = (pos + ls, pos + le);
                out.replace_range(as_..ae, "FOR SHARE");
                pos = as_ + "FOR SHARE".len();
            }
        }
        // Rewrite comma-join multi-table `[EXPLAIN ...] [WITH ...] UPDATE t1, t2 SET ...`
        if has_kw(&out, &["UPDATE"]) {
            out = rewrite_update_comma_joins(&out);
        }
        // Rewrite lowercase `0b...` bit literals -> `b'...'`
        if out.contains("0b") {
            out = rewrite_bit_literals(&out);
        }
        if let Some(rewritten) = rewrite_create_inverted_index(&out) {
            hint = true;
            out = rewritten;
        }
        let tr = trim_sql(&out);
        let ci = first_word_eq(tr, "CREATE")
            && (has_kw(tr, &["CREATE", "INDEX"]) || has_kw(tr, &["CREATE", "UNIQUE", "INDEX"]));
        if ci && let Some(s) = [" USING INVERTED", " USING GIN"].iter().find(|s| tr.len()
            > s.len() && tr.as_bytes()[tr.len() - s.len()..].eq_ignore_ascii_case(s.as_bytes()))
        { let nw = tr[..tr.len() - s.len()].into(); (hint, out) = (true, nw); }
        let _ = has_kw(&out, &["MEMBER", "OF"]).then(|| out = rewrite_member_of(&out));
        let is_cv = first_word_eq(&out, "CREATE") && has_kw(&out, &["VIEW"]) && has_kw(&out, &["AS"]);
        if is_cv
            && (has_kw(&out, &["WITH", "CHECK", "OPTION"])
                || has_kw(&out, &["WITH", "CASCADED", "CHECK", "OPTION"])
                || has_kw(&out, &["WITH", "LOCAL", "CHECK", "OPTION"]))
        {
            return Err(DbError::Unsupported("CREATE VIEW ... WITH CHECK OPTION is not supported".into()));
        }
        let ct = first_word_eq(&out, "CREATE")
            && has_kw(&out, &["TRIGGER"])
            && has_kw(&out, &["FOR", "EACH", "ROW"]);
        if ct {
            out = crate::triggers::rewrite_trigger_signal_sql(&out)?;
            if let Some((_, ep)) = find_kw_span(&out, &["FOR", "EACH", "ROW"]) {
                let b = trim_sql(&out[ep..]);
                let already_wrapped = first_word(b).is_some_and(|w| {
                    w.eq_ignore_ascii_case("BEGIN") || w.eq_ignore_ascii_case("EXECUTE")
                });
                if !b.is_empty() && !already_wrapped {
                    out = format!("{} BEGIN {}; END", &out[..ep], b);
                }
            }
        }
        Ok((out, hint, dml_ignore))
    };
    if let Some(mut cur) = TokCursor::from_sql(sql)
        && cur.eat_kw("PREPARE")
        && let Some(name) = cur.parse_ident()
        && cur.eat_kw("FROM")
    {
        let ok = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$');
        g!(e !ok => syn(format!("invalid PREPARE statement name '{name}'")));
        let inner = cur.parse_string_lit()
            .filter(|_| cur.eof())
            .ok_or_else(|| syn("PREPARE ... FROM expects a SQL string literal"))?;
        let (rw, hint, dml_ignore) = body(&inner)?;
        return Ok((format!("PREPARE `{name}` AS {rw}"), hint, dml_ignore));
    }
    body(sql)
};
fn parse_partition_by_any(tail: &str) -> DbResult<(Option<ParsedPartitionKind>, Option<ExtendedPartitionKind>)> => {
    use ParsedPartitionKind as K;
    fn need<'a>(s: &'a str, m: &str) -> DbResult<(&'a str, &'a str, &'a str)> { split_paren(s).ok_or_else(|| syn(m)) }
    fn tok<'a>(s: &'a str, m: &str) -> DbResult<(usize, &'a str)> { SqlLexer::new(s, 0, 1).next_tok().ok_or_else(|| syn(m)) }
    let ne = |n: usize, m: &str| (n > 0).then_some(()).ok_or_else(|| syn(m));
    let (ke, ks) = tok(tail, "expected HASH, KEY, RANGE, or LIST after PARTITION BY")?; let rest = tail[ke..].trim_start();
    match ks.to_ascii_uppercase().as_str() {
        "HASH" | "KEY" => {
            let (_, cs, after) = need(rest, "PARTITION BY HASH/KEY requires (column_list)")?; let columns = parse_col_list(cs);
            ne(columns.len(), "PARTITION BY HASH/KEY requires at least one column")?;
            let num_partitions = find_kw_span(after, &["PARTITIONS"]).map(|(_, pe)| {
                let (_, n) = tok(&after[pe..], "expected integer count after PARTITIONS")?;
                n.parse().map_err(|_| syn(format!("invalid PARTITIONS count '{n}'")))
            }).transpose()?.unwrap_or(16); let algo = [HashAlgo::ModInt, HashAlgo::ConsistentFmix]
                [usize::from(has_kw(after, &["CONSISTENT"]))];
            let kind = g!(b ks.eq_ignore_ascii_case("KEY") => g!(m K::Key => columns, num_partitions); g!(m K::Hash => columns, algo, num_partitions));
            Ok((Some(kind), None))
        }
        "RANGE" => {
            // R2-SEC-4: UTF-8 boundary-safe optional `COLUMNS` keyword strip (skipping comments via SqlLexer).
            let (is_cols, r) = match SqlLexer::new(rest, 0, 1).next_non_hint() {
                Some((b'w', s, e)) if rest[s..e].eq_ignore_ascii_case("COLUMNS") => (true, rest[e..].trim_start()),
                _ => (false, rest),
            };
            let (_, cs, defs) = need(r, "PARTITION BY RANGE requires (column)")?;
            let (_, ds, _) = need(defs.trim_start(), "PARTITION BY RANGE requires (PARTITION ... VALUES LESS THAN (...))")?;
            let cols = parse_col_list(cs);
            if is_cols && cols.len() > 1 {
                let mut ranges = Vec::new();
                for item in scan_parens(ds, 0, false).1 {
                    let mut iw = SqlLexer::new(item, 0, 1); let (_, kw) = g!(sc iw.next_tok());
                    g!(e !kw.eq_ignore_ascii_case("PARTITION") => syn(format!("expected PARTITION in RANGE COLUMNS list, got '{kw}'")));
                    let (p, raw) = g!(s iw.next_ident_tok() => Err(syn("missing RANGE COLUMNS partition name")));
                    let (pn, rem) = (unquote_ident(raw), item[p..].trim());
                    let (_, vlt) = find_kw_span(rem, &["VALUES", "LESS", "THAN"])
                        .ok_or_else(|| syn(format!("RANGE COLUMNS partition '{pn}' missing VALUES LESS THAN")))?;
                    let inner = strip_outer_parens(rem[vlt..].trim());
                    let vals: Vec<Option<String>> = scan_parens(inner, 0, false).1.into_iter()
                        .map(|v| (!v.eq_ignore_ascii_case("MAXVALUE")).then(|| v.into()))
                        .collect();
                    g!(e vals.len() != cols.len() => syn(format!(
                        "RANGE COLUMNS partition '{pn}' bound count ({}) != column count ({})", vals.len(), cols.len()
                    )));
                    ranges.push((pn, vals));
                }
                ne(ranges.len(), "PARTITION BY RANGE COLUMNS requires at least one partition")?;
                return Ok((None, Some(ExtendedPartitionKind::RangeColumns { columns: cols, ranges })));
            }
            let column = if !is_cols && let Some((expr_kind, inner_col)) = simpledb_catalog::RangeExpr::parse_column_expr(cs.trim()) {
                format!("{}({inner_col})", expr_kind.sql_name())
            } else {
                unquote_ident(cs.trim())
            };
            let mut ranges = Vec::new(); for item in scan_parens(ds, 0, false).1 {
                let mut iw = SqlLexer::new(item, 0, 1); let (_, kw) = g!(sc iw.next_tok());
                g!(e !kw.eq_ignore_ascii_case("PARTITION") => syn(format!("expected PARTITION in RANGE list, got '{kw}'")));
                let (p, raw) = g!(s iw.next_ident_tok() => Err(syn("missing RANGE partition name")));
                let (pn, rem) = (unquote_ident(raw), item[p..].trim()); let (_, vlt) = find_kw_span(rem, &["VALUES", "LESS", "THAN"]).ok_or_else(||
                    syn(format!("RANGE partition '{pn}' missing VALUES LESS THAN")))?;
                let b = strip_outer_parens(rem[vlt..].trim());
                ranges.push((pn, (!b.eq_ignore_ascii_case("MAXVALUE")).then(|| b.into())));
            }
            ne(ranges.len(), "PARTITION BY RANGE requires at least one partition")?;
            Ok((Some(g!(m K::Range => column, ranges)), None))
        }
        "LIST" => {
            let (is_columns, r) = match SqlLexer::new(rest, 0, 1).next_non_hint() {
                Some((b'w', s, e)) if rest[s..e].eq_ignore_ascii_case("COLUMNS") => (true, rest[e..].trim_start()),
                _ => (false, rest),
            };
            let (_, cs, defs) = need(r, "PARTITION BY LIST requires (column_list)")?;
            let columns = parse_col_list(cs);
            ne(columns.len(), "PARTITION BY LIST requires at least one column")?;
            g!(e !is_columns && columns.len() != 1 => syn("PARTITION BY LIST requires a single column; use LIST COLUMNS for multiple columns"));
            let (_, ds, _) = need(defs.trim_start(), "PARTITION BY LIST requires (PARTITION ... VALUES IN (...))")?;
            let mut lists = Vec::new();
            for item in scan_parens(ds, 0, false).1 {
                let mut iw = SqlLexer::new(item, 0, 1); let (_, kw) = g!(sc iw.next_tok());
                g!(e !kw.eq_ignore_ascii_case("PARTITION") => syn(format!("expected PARTITION in LIST definition, got '{kw}'")));
                let (p, raw) = g!(s iw.next_ident_tok() => Err(syn("missing LIST partition name")));
                let (pn, rem) = (unquote_ident(raw), item[p..].trim());
                let (_, vin) = find_kw_span(rem, &["VALUES", "IN"])
                    .ok_or_else(|| syn(format!("LIST partition '{pn}' missing VALUES IN")))?;
                let inner = strip_outer_parens(rem[vin..].trim());
                if inner.eq_ignore_ascii_case("DEFAULT") {
                    lists.push((pn, Vec::new(), true));
                    continue;
                }
                let raw_items = scan_parens(inner, 0, false).1;
                ne(raw_items.len(), &format!("LIST partition '{pn}' VALUES IN cannot be empty"))?;
                let mut tuples = Vec::with_capacity(raw_items.len());
                for ri in raw_items {
                    if columns.len() == 1 {
                        tuples.push(vec![strip_outer_parens(ri).to_owned()]);
                    } else {
                        let stripped = strip_outer_parens(ri);
                        if stripped.len() >= ri.trim().len() {
                            return Err(syn(format!("LIST COLUMNS partition '{pn}' expects tuple values")));
                        }
                        let vals: Vec<String> = scan_parens(stripped, 0, false).1.into_iter().map(str::to_owned).collect();
                        g!(e vals.len() != columns.len() => syn(format!(
                            "LIST COLUMNS partition '{pn}' tuple width ({}) != column count ({})", vals.len(), columns.len()
                        )));
                        tuples.push(vals);
                    }
                }
                lists.push((pn, tuples, false));
            }
            ne(lists.len(), "PARTITION BY LIST requires at least one partition")?;
            Ok((None, Some(ExtendedPartitionKind::List { columns, is_columns, lists })))
        }
        _ => Err(DbError::Unsupported(format!("unsupported PARTITION BY strategy '{ks}' (expected HASH, KEY, RANGE, or LIST)"))),
    }
};
fn check_stmt_no_internal_call(stmt: &S, allow_trigger_signal: bool) -> DbResult<()> => {
    match stmt {
        S::Call(f) if !allow_trigger_signal && last_name(&f.name).eq_ignore_ascii_case("__trigger_signal") => {
            Err(DbError::Forbidden("internal procedure cannot be invoked directly".into()))
        }
        S::If(if_stmt) => {
            for s in if_stmt.if_block.statements() { check_stmt_no_internal_call(s, allow_trigger_signal)?; }
            for eb in &if_stmt.elseif_blocks {
                for s in eb.statements() { check_stmt_no_internal_call(s, allow_trigger_signal)?; }
            }
            if let Some(el) = &if_stmt.else_block {
                for s in el.statements() { check_stmt_no_internal_call(s, allow_trigger_signal)?; }
            }
            Ok(())
        }
        S::Prepare { statement, .. } | S::Explain { statement, .. } => {
            check_stmt_no_internal_call(statement, allow_trigger_signal)
        }
        S::CreateTrigger(ct) if !allow_trigger_signal => {
            if let Some(body) = &ct.statements {
                for s in body.statements() { check_stmt_no_internal_call(s, false)?; }
            }
            Ok(())
        }
        _ => Ok(()),
    }
};
fn norm_stmt_inner(stmt: &mut S, allow_trigger_signal: bool) -> DbResult<()> => {
    check_stmt_no_internal_call(stmt, allow_trigger_signal)?;
    let bad = visit_expressions_mut(stmt, |e| {
        let ph = |s: &str| s.strip_prefix('$').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        if let E::Identifier(id) = e && id.quote_style.is_none() && ph(&id.value) {
            *e = E::Value(V::Placeholder(id.value.clone()).into());
        } else if let E::Function(f) = e {
            let ln = last_name(&f.name);
            g!(r ln.len() >= 7 && ln[..7].eq_ignore_ascii_case("__smdb_") => Break(()));
        }
        Continue(())
    });
    g!(e bad.is_break() => DbError::Forbidden("internal function cannot be invoked directly".into()));
    Ok(())
};
fn norm_stmt(stmt: &mut S) -> DbResult<()> => {
    let allow = matches!(stmt, S::CreateTrigger(_));
    norm_stmt_inner(stmt, allow)
};
/// Internal entry point used by `triggers.rs` to parse stored trigger bodies that may contain
/// internal `CALL __trigger_signal(...)` statements produced by `rewrite_trigger_signal_sql`.
pub(crate) fn parse_trigger_body_sql(body_sql: &str) -> DbResult<Vec<S>> => {
    let (rw, _, _) = preprocess_extended_mysql_inner(body_sql, true)?;
    let mut stmts = parse_sql(&rw)?;
    stmts.iter_mut().try_for_each(|s| norm_stmt_inner(s, true))?;
    Ok(stmts)
};
pub fn split_sql_statements(sql: &str) -> DbResult<Option<Vec<&str>>> =>
    split_sql_statements_ext(sql, crate::expr::no_backslash_escapes());
pub fn split_sql_statements_ext(sql: &str, no_backslash_escapes: bool) -> DbResult<Option<Vec<&str>>> => {
    g!(r !sql.contains(';') => Ok(None)); let mut parts = statement_slices_ext(sql, no_backslash_escapes);
    let (a, b) = (g!(s parts.next() => Ok(None)), g!(s parts.next() => Ok(None))); let mut out = vec![a, b]; for p in parts {
        g!(e out.len() == MAX_BATCH_STATEMENTS => DbError::QueryLimitExceeded(
            format!("query exceeds maximum statement limit ({MAX_BATCH_STATEMENTS})")));
        out.push(p);
    }
    Ok(Some(out))
};
/// Exact UTF-8 byte length that [`quote_mysql_string`] will allocate for `(s, quote)`.
pub fn quote_mysql_string_len(s: &str, quote: char) -> usize => {
    let qlen = quote.len_utf8();
    let mut total = qlen.saturating_mul(2);
    for c in s.chars() {
        let step = if matches!(c, '\0' | '\n' | '\r' | '\\') || c == quote {
            1usize.saturating_add(c.len_utf8())
        } else {
            c.len_utf8()
        };
        total = total.saturating_add(step);
    }
    total
};
/// SQL-P0-1: Lossless MySQL single/double-quoted string literal escaping.
pub fn quote_mysql_string(s: &str, quote: char) -> String => {
    let mut out = String::with_capacity(s.len() + 4); out.push(quote); for c in s.chars() {
        match "\0\n\r".find(c) {
            Some(i) => out.extend(['\\', b"0nr"[i] as char]), None if c == '\\' || c == quote => out.extend(['\\', c]), None => out.push(c),
        }
    }
    out.push(quote); out
};
pub fn classify_sql(sql: &str) -> StatementKind => classify_sql_ext(sql, crate::expr::no_backslash_escapes());
pub fn classify_sql_ext(sql: &str, no_backslash_escapes: bool) -> StatementKind => {
    use StatementKind as K;
    // SRV-P1-1: Allow `USE db` alongside read-only statements; never route writes to a replica.
    if sql.contains(';') {
        let mut ps = statement_slices_ext(sql, no_backslash_escapes); if let (Some(a), Some(b)) = (ps.next(), ps.next()) {
            let (mut any_ddl, mut all_ro) = (false, true); for s in [a, b].into_iter().chain(ps) {
                match classify_single_ext(s, no_backslash_escapes) { K::ReadOnly | K::UseDatabase => {} K::Ddl => { any_ddl = true; all_ro = false; } _ => all_ro = false }
            }
            return if any_ddl { K::Ddl } else if all_ro { K::ReadOnly } else { K::Write };
        }
    }
    classify_single_ext(sql, no_backslash_escapes)
};
pub fn classify_statement(stmt: &S) -> StatementKind => {
    use S::*;
    use StatementKind as K;
    match stmt {
        Query(q) => {
            let wf = |e: &E| matches!(e, E::Function(f) if is_writer_fn(&last_name(&f.name)));
            let body_dml = matches!(&*q.body, Se::Insert(_) | Se::Update(_) | Se::Delete(_));
            [K::ReadOnly, K::Write][usize::from(body_dml || query_has_locks(q) || any_expr(q, wf))]
        }
        Explain { analyze: true, statement, .. } => classify_statement(statement),
        Explain { .. } | ExplainTable { .. } | ShowTables { .. } | ShowViews { .. } => K::ReadOnly,
        ShowDatabases { .. } | ShowSchemas { .. } | ShowCreate { .. } | ShowCatalogs { .. } => K::ReadOnly,
        ShowColumns { .. } | ShowVariables { .. } | ShowVariable { .. } | ShowFunctions { .. } => K::ReadOnly,
        ShowStatus { .. } | ShowCollation { .. } | ShowCharset(_) | ShowObjects(_) | ShowProcessList { .. } => K::ReadOnly,
        Set(SetNames { .. }) => K::ReadOnly,
        Set(sqlparser::ast::Set::SingleAssignment { variable, .. })
            if last_name(variable).eq_ignore_ascii_case("sql_mode") => K::ReadOnly,
        Prepare { .. } | Deallocate { .. } | Execute { .. } => K::Prepared, Use(_) => K::UseDatabase,
        StartTransaction { modes, .. } => g!(m K::TxBegin => read_only: format!("{modes:?}").to_ascii_uppercase().contains("READONLY")),
        Commit { .. } => K::TxCommit, Rollback { savepoint: None, .. } => K::TxRollback,
        CreateTable(_) | CreateDatabase { .. } | CreateIndex(_) | CreateView(_) => K::Ddl,
        CreateTrigger(_) | DropTrigger(_) | Drop { .. } | AlterTable(_) => K::Ddl,
        AlterIndex { .. } | RenameTable(_) | Truncate(_) | Analyze(_) => K::Ddl, _ => K::Write,
    }
};
pub fn parse_mysql_sql(sql: &str) -> DbResult<ParsedSql> => {
    let (extended, show_where, kill_connection, extra_command) = try_parse_extended_full(sql)?;
    let mut out = ParsedSql {
        statements: Vec::new(), inverted_index_hint: false, dml_ignore: false,
        max_execution_time_ms: extract_max_execution_time_hint(sql), extended, partition_clause: None,
        show_where, kill_connection, extra_command, extended_partition: None,
    };
    g!(r out.extended.is_some() || out.extra_command.is_some() => Ok(out));
    let (sql_no_part, pc, epc) = extract_partition_clause_extended(sql)?;
    let (rw, hint, dml_ignore) = preprocess_extended_mysql(&sql_no_part)?;
    let (mut stmts, ms) = (parse_sql_ext(&rw, crate::expr::no_backslash_escapes())?, out.max_execution_time_ms);
    stmts.iter_mut().try_for_each(norm_stmt)?; out.max_execution_time_ms = ms.or_else(|| extract_max_execution_time_hint(&rw));
    (out.statements, out.inverted_index_hint, out.dml_ignore, out.partition_clause, out.extended_partition) = (stmts, hint, dml_ignore, pc, epc);
    Ok(out)
};
pub fn parse_sql(sql: &str) -> DbResult<Vec<S>> => parse_sql_ext(sql, false);
fn parse_sql_ext(sql: &str, no_backslash_escapes: bool) -> DbResult<Vec<S>> => {
    let d = SimpleDbDialect { inner: MySqlDialect {}, no_bs: no_backslash_escapes };
    let toks = Tokenizer::new(&d, sql).tokenize_with_location().map_err(|e| syn(e.to_string()))?;
    check_sql_token_complexity(&toks)?; Parser::new(&d).with_recursion_limit(MAX_SQL_PAREN_DEPTH)
        .with_tokens_with_locations(toks).parse_statements().map_err(|e| syn(e.to_string()))
};
/// Extract trailing `PARTITION GROUP <g>` and/or `PARTITION BY HASH|KEY|RANGE ...`.
pub fn extract_partition_clause(sql: &str) -> DbResult<(String, Option<ParsedPartitionClause>)> => {
    let (clean, pc, epc) = extract_partition_clause_extended(sql)?;
    if pc.is_none() && epc.is_some() {
        return Err(DbError::Unsupported("extended PARTITION BY (LIST / multi-column RANGE COLUMNS) requires extract_partition_clause_extended".into()));
    }
    Ok((clean, pc))
};
/// Extract trailing `PARTITION GROUP <g>` and/or `PARTITION BY HASH|KEY|RANGE [COLUMNS]|LIST [COLUMNS] ...`.
pub fn extract_partition_clause_extended(sql: &str) -> DbResult<(String, Option<ParsedPartitionClause>, Option<ParsedExtendedPartitionClause>)> => {
    let ct = has_kw(sql, &["CREATE", "TABLE"]) || has_kw(sql, &["CREATE", "TEMPORARY", "TABLE"]); let (pfx, cols, tail) =
        g!(s ct.then(|| split_paren(trim_sql(sql))).flatten() => Ok((sql.into(), None, None)));
    let (pg, pb) = (find_kw_span(tail, &["PARTITION", "GROUP"]), find_kw_span(tail, &["PARTITION", "BY"]));
    g!(r pg.is_none() && pb.is_none() => Ok((sql.into(), None, None))); let (cut, partition_group) = pg.map_or((tail.len(), None), |(ps, pe)| {
        let r = tail[pe..].trim_start(); let g = r.split(|c: char| c.is_ascii_whitespace() || c == ';').next().unwrap_or("");
        (ps, Some(unquote_any(g)))
    }); let (bs, be) = pb.ok_or_else(|| syn("PARTITION GROUP requires a PARTITION BY clause"))?;
    let clean = format!("{pfx}({cols}){}", tail[..cut.min(bs)].trim_end());
    let (kind, ext_kind) = parse_partition_by_any(tail[be..].trim())?;
    let pc = kind.map(|k| ParsedPartitionClause { kind: k, partition_group: partition_group.clone() });
    let epc = ext_kind.map(|k| ParsedExtendedPartitionClause { kind: k, partition_group });
    Ok((clean, pc, epc))
};
}
/// SQL-P0-1: Safely serialize any `sqlparser` AST node under `MySqlDialect` backslash/quote rules.
pub fn format_mysql_node<T: Visit + VisitMut + std::fmt::Display + Clone>(node: &T) -> String {
    let q_of = |v: &V| match v {
        V::SingleQuotedString(s)
            if s.bytes().any(|b| matches!(b, b'\\' | b'\0' | b'\'' | b'\n' | b'\r')) => { Some('\'') }
        V::DoubleQuotedString(s)
            if s.bytes().any(|b| matches!(b, b'\\' | b'\0' | b'"' | b'\n' | b'\r')) => { Some('"') }
        _ => None,
    }; let has = |e: &E| matches!(e, E::Value(v) if q_of(&v.value).is_some()); let raw = node.to_string(); g!(r !any_expr(node, has) => raw);
    let pfx = (0u64..).map(|n| format!("__SDB_MLIT_{n}_")).find(|c| !raw.contains(&**c)).unwrap();
    let (mut cloned, mut reps) = (node.clone(), Vec::new()); let _ = visit_expressions_mut(&mut cloned, |e| {
        if let E::Value(v) = e && let Some(q) = q_of(&v.value)
            && let V::SingleQuotedString(s) | V::DoubleQuotedString(s) = std::mem::replace(&mut v.value, V::Null)
        { let tok = format!("{pfx}{}__", reps.len()); v.value = V::Placeholder(tok); reps.push(quote_mysql_string(&s, q)); }
        ControlFlow::<()>::Continue(())
    }); let (rendered, mut pos) = (cloned.to_string(), 0usize);
    let mut out = String::with_capacity(rendered.len() + reps.iter().map(String::len).sum::<usize>());
    while let Some(rel) = rendered[pos..].find(&pfx) {
        let (start, a) = (pos + rel, pos + rel + pfx.len()); out.push_str(&rendered[pos..start]);
        if let Some(e) = rendered[a..].find("__") && let Some(lit) = rendered[a..a + e].parse::<usize>().ok().and_then(|i| reps.get(i))
        { out.push_str(lit); pos = a + e + 2; } else { out.push_str(&pfx); pos = a; }
    }
    (out.push_str(&rendered[pos..]), out).1
}
#[derive(Debug, Default)]
struct SimpleDbDialect {
    inner: MySqlDialect,
    no_bs: bool,
}
macro_rules! impl_dialect {
    (t: $($t:ident)+; c: $($c:ident)+; b: $($b:ident)+; $(fn $m:ident($($a:ident: $ty:ty),*) -> $r:ty;)*) => { impl Dialect for SimpleDbDialect {
        fn parse_prefix(&self, p: &mut Parser) -> Pr<E> {
            g!(r !p.parse_keyword(Kw::BINARY) => self.inner.parse_prefix(p));
            let mk = |e| g!(m E::Cast => kind: CastKind::Cast, expr: Box::new(e), data_type: DataType::Binary(None), format: None);
            Some(p.parse_subexpr(self.prec_value(Precedence::MulDivModOp)).map(mk))
        }
        fn parse_infix(&self, p: &mut Parser, e: &E, pr: u8) -> Pr<E> {
            if p.parse_keyword(Kw::MOD) {
                return Some(p.parse_subexpr(pr).map(|r| E::BinaryOp {
                    left: Box::new(e.clone()), op: sqlparser::ast::BinaryOperator::Modulo, right: Box::new(r),
                }));
            }
            self.inner.parse_infix(p, e, pr)
        }
        fn get_next_precedence(&self, p: &Parser) -> Pr<u8> {
            if matches!(p.peek_token().token, Tk::Word(ref w) if w.keyword == Kw::MOD) {
                return Some(Ok(self.prec_value(Precedence::MulDivModOp)));
            }
            self.inner.get_next_precedence(p)
        }
        fn supports_string_literal_backslash_escape(&self) -> bool { !self.no_bs }
        $(fn $t(&self) -> bool { true })+
        $(fn $c(&self, c: char) -> bool { self.inner.$c(c) })+
        $(fn $b(&self) -> bool { self.inner.$b() })+
        $(fn $m(&self, $($a: $ty),*) -> $r { self.inner.$m($($a),*) })*
    } };
}
impl_dialect! {
    t: supports_filter_during_aggregation supports_bang_not_operator; c: is_identifier_start is_identifier_part is_delimited_identifier_start;
    b: supports_string_literal_concatenation
       ignores_wildcard_escapes supports_numeric_prefix supports_bitwise_shift_operators
       supports_literal_prefix_in_qualified_name supports_singular_value_keyword
       supports_multiline_comment_hints require_interval_qualifier supports_limit_comma
       supports_create_table_select supports_insert_set supports_user_host_grantee
       supports_table_hints requires_single_line_comment_whitespace supports_hash_comment
       supports_match_against supports_select_modifiers supports_set_names supports_table_partitions
       supports_comma_separated_set_assignments supports_alter_column_position
       supports_update_order_by supports_data_type_signed_suffix supports_binary_kw_as_cast
       supports_data_type_zerofill_suffix supports_cross_join_constraint
       supports_double_ampersand_operator supports_comment_optimizer_hint
       supports_constraint_keyword_without_name supports_key_column_option
       supports_group_by_with_modifier supports_left_associative_joins_without_parens;
    fn dialect() -> std::any::TypeId;
    fn identifier_quote_style(i: &str) -> Option<char>;
    fn supports_string_literal_table_alias(e: bool) -> bool;
    fn ordered_bind_placeholder_style() -> Option<BindPlaceholderStyle>;
    fn is_table_factor_alias(e: bool, k: &Kw, p: &mut Parser) -> bool;
    fn parse_statement(p: &mut Parser) -> Pr<S>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn h1_1_star_before_block_comment_never_rewrites_inside_comment() {
        let q1 = "SELECT 1*/* LOCK IN SHARE MODE */2";
        assert_eq!(classify_sql(q1), StatementKind::ReadOnly);
        let (rw1, _, _) = preprocess_extended_mysql(q1).unwrap();
        assert!(rw1.contains("/* LOCK IN SHARE MODE */"), "comment corrupted: {rw1}");
        assert!(!rw1.contains("FOR SHARE"), "false rewrite inside block comment: {rw1}");
        let p1 = parse_mysql_sql(q1).unwrap();
        assert_eq!(p1.statements.len(), 1);

        let q2 = "SELECT a*/* 0b10 */b FROM t";
        let (rw2, _, _) = preprocess_extended_mysql(q2).unwrap();
        assert!(rw2.contains("/* 0b10 */"), "bit literal rewritten inside block comment: {rw2}");
        assert!(parse_mysql_sql(q2).is_ok());

        // Executable conditional comment still works
        assert_eq!(classify_sql("/*!50000 UPDATE t SET x = 1 */"), StatementKind::Write);
    }

    #[test]
    fn h1_2_backtick_qualified_idents_and_user_host_specs() {
        // ALTER TABLE `db`.`t` DISABLE KEYS
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` DISABLE KEYS").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::AlterTableKeys { database: Some(ref d), ref table, enable: false }) if d == "db" && table == "t"
        ));

        // Identifier containing literal dot inside backticks (`my.table`)
        let p = parse_mysql_sql("ALTER TABLE `my.table` DISABLE KEYS").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::AlterTableKeys { database: None, ref table, enable: false }) if table == "my.table"
        ));

        // CONVERT TO CHARACTER SET
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::AlterTableConvertCharset {
                database: Some(ref d), ref table, ref charset, collation: Some(ref c)
            }) if d == "db" && table == "t" && charset == "utf8mb4" && c == "utf8mb4_0900_ai_ci"
        ));

        // ALTER INDEX INVISIBLE
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` ALTER INDEX idx INVISIBLE").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::AlterTableIndexVisibility {
                database: Some(ref d), ref table, ref index_name, visible: false
            }) if d == "db" && table == "t" && index_name == "idx"
        ));

        // TRUNCATE / DROP / ADD / SPLIT PARTITION & RENAME INDEX
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` TRUNCATE PARTITION p0").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::AlterTableTruncatePartition { database: Some(ref d), ref table, ref partitions })
                if d == "db" && table == "t" && partitions == &["p0"]
        ));
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` DROP PARTITION IF EXISTS p0, p1").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::AlterTableDropPartition { database: Some(ref d), ref table, ref partitions, if_exists: true })
                if d == "db" && table == "t" && partitions == &["p0", "p1"]
        ));
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` ADD PARTITION (PARTITION `p1` VALUES LESS THAN (10)) /* ok */").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::AlterTableAddPartition { database: Some(ref d), ref table, ref partitions, .. })
                if d == "db" && table == "t" && matches!(partitions.as_slice(), [ParsedPartitionAdd::Range { name, bounds }] if name == "p1" && bounds == &[Some("10".to_owned())])
        ));
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` SPLIT PARTITION p0 AT (5) INTO (PARTITION p0a, PARTITION p0b)").unwrap();
        assert!(matches!(
            p.extended,
            Some(ExtendedCommand::SplitPartition { database: Some(ref d), ref table, ref target_partition, .. })
                if d == "db" && table == "t" && target_partition == "p0"
        ));
        let p = parse_mysql_sql("ALTER TABLE `db`.`t` RENAME INDEX a TO b").unwrap();
        assert!(matches!(
            p.extended,
            Some(ExtendedCommand::RenameIndex { database: Some(ref d), ref table, ref old_name, ref new_name })
                if d == "db" && table == "t" && old_name == "a" && new_name == "b"
        ));

        // CREATE GLOBAL INDEX ON `db`.`t`
        let p = parse_mysql_sql("CREATE GLOBAL UNIQUE INDEX idx ON `db`.`t`(c1, `c2`)").unwrap();
        assert!(matches!(
            p.extended,
            Some(ExtendedCommand::CreateGlobalIndex { unique: true, ref index_name, database: Some(ref d), ref table, ref columns })
                if index_name == "idx" && d == "db" && table == "t" && columns == &["c1", "c2"]
        ));

        // SHOW CREATE TRIGGER / SHOW INDEX / SHOW PARTITIONS / SHOW GRANTS
        let p = parse_mysql_sql("SHOW CREATE TRIGGER `db`.`tr`").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::ShowCreateTrigger { database: Some(ref d), ref name }) if d == "db" && name == "tr"
        ));
        let p = parse_mysql_sql("SHOW INDEX FROM `db`.`t`").unwrap();
        assert!(matches!(
            p.extended,
            Some(ExtendedCommand::ShowIndexes { database: Some(ref d), ref table }) if d == "db" && table == "t"
        ));
        let p = parse_mysql_sql("SHOW PARTITIONS FROM `db`.`t`").unwrap();
        assert!(matches!(
            p.extended,
            Some(ExtendedCommand::ShowPartitions { database: Some(ref d), ref table }) if d == "db" && table == "t"
        ));
        let p = parse_mysql_sql("SHOW GRANTS FOR 'u'@'h'").unwrap();
        assert!(matches!(
            p.extra_command,
            Some(ExtraCommand::ShowGrants { for_user: Some(ref u) }) if u == "'u'@'h'"
        ));
    }

    #[test]
    fn h1_3_comments_inside_parens_in_alter_partition_and_member_of() {
        let p1 = parse_mysql_sql("ALTER TABLE t ADD COLUMN c INT /* a, b */, COMMENT = 'hi'").unwrap();
        let S::AlterTable(at) = &p1.statements[0] else { panic!("expected AlterTable") };
        assert_eq!(at.operations.len(), 2);

        let p2 = parse_mysql_sql("CREATE TABLE /* (note) */ t (id INT) PARTITION BY HASH(/* c */ id) PARTITIONS 4").unwrap();
        assert!(matches!(
            p2.partition_clause,
            Some(ParsedPartitionClause { kind: ParsedPartitionKind::Hash { ref columns, num_partitions: 4, .. }, .. })
                if columns == &["id"]
        ));

        let p3 = parse_mysql_sql("SELECT 1 MEMBER OF (/* ) */ '[1, 2]')").unwrap();
        assert_eq!(p3.statements.len(), 1);
    }

    #[test]
    fn h1_4_alter_table_auto_increment_order_algorithm_lock_and_drop_check() {
        let p1 = parse_mysql_sql("ALTER TABLE t AUTO_INCREMENT = 100 ENGINE = InnoDB").unwrap();
        let S::AlterTable(at1) = &p1.statements[0] else { panic!("expected AlterTable") };
        assert_eq!(at1.operations.len(), 2);

        let p2 = parse_mysql_sql("ALTER TABLE t ENGINE = InnoDB ALGORITHM = INPLACE LOCK = NONE").unwrap();
        let S::AlterTable(at2) = &p2.statements[0] else { panic!("expected AlterTable") };
        assert_eq!(at2.operations.len(), 3);

        let p3 = parse_mysql_sql("ALTER TABLE t ADD COLUMN b INT, ENABLE KEYS").unwrap();
        let S::AlterTable(at3) = &p3.statements[0] else { panic!("expected AlterTable") };
        assert_eq!(at3.operations.len(), 2);

        // Dropping a column named `check` MUST NOT be rewritten to DROP CONSTRAINT
        let p4 = parse_mysql_sql("ALTER TABLE t DROP check").unwrap();
        let S::AlterTable(at4) = &p4.statements[0] else { panic!("expected AlterTable") };
        assert!(matches!(
            &at4.operations[0],
            sqlparser::ast::AlterTableOperation::DropColumn { column_names, .. }
                if column_names.len() == 1 && column_names[0].value.eq_ignore_ascii_case("check")
        ), "got: {:?}", at4.operations);

        // Dropping a named CHECK constraint IS rewritten to DROP CONSTRAINT
        let p5 = parse_mysql_sql("ALTER TABLE t DROP CHECK chk_pos").unwrap();
        let S::AlterTable(at5) = &p5.statements[0] else { panic!("expected AlterTable") };
        assert!(matches!(
            &at5.operations[0],
            sqlparser::ast::AlterTableOperation::DropConstraint { name, .. } if name.value == "chk_pos"
        ));

        // Incompatible charset/collation pair rejected
        let err = parse_mysql_sql("ALTER TABLE t DEFAULT CHARSET=latin1 COLLATE=utf8mb4_bin").unwrap_err();
        assert!(matches!(err, DbError::UnknownCollation(_)), "expected UnknownCollation, got: {err:?}");
    }

    #[test]
    fn h1_5_h1_6_update_comma_joins_and_dml_ignore_with_cte_and_explain() {
        // Trigger containing WITH c1, c2 must NOT be corrupted by rewrite_update_comma_joins
        let trig = "CREATE TRIGGER tr BEFORE UPDATE ON t FOR EACH ROW BEGIN WITH c1 AS (SELECT 1), c2 AS (SELECT 2) INSERT INTO log SELECT * FROM c1; SET NEW.x = 1; END";
        let (rw, _, _) = preprocess_extended_mysql(trig).unwrap();
        assert!(!rw.contains("CROSS JOIN"), "trigger CTE corrupted: {rw}");
        assert!(parse_mysql_sql(trig).is_ok());

        // EXPLAIN UPDATE comma join works
        let p_exp = parse_mysql_sql("EXPLAIN UPDATE t1, t2 SET t1.a = 1 WHERE t1.id = t2.id").unwrap();
        assert_eq!(p_exp.statements.len(), 1);

        // CTE named `delete` + UPDATE IGNORE
        let p_cte = parse_mysql_sql(
            "WITH delete AS (SELECT 1 AS id) UPDATE IGNORE t SET x = 1 WHERE id IN (SELECT id FROM delete)",
        )
        .unwrap();
        assert!(p_cte.dml_ignore);
        assert_eq!(p_cte.statements.len(), 1);

        // EXPLAIN UPDATE/DELETE IGNORE
        let p_eu = parse_mysql_sql("EXPLAIN UPDATE IGNORE t SET x = 1").unwrap();
        assert!(p_eu.dml_ignore);
        let p_ed = parse_mysql_sql("EXPLAIN DELETE IGNORE FROM t WHERE id = 1").unwrap();
        assert!(p_ed.dml_ignore);
    }

    #[test]
    fn h1_7_h1_8_trigger_statement_slicing_and_multiline_create() {
        // Single-statement IF ... END IF; trigger without outer BEGIN
        let s1 = "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW IF NEW.x < 0 THEN SIGNAL SQLSTATE '45000'; END IF; SELECT 1;";
        let parts = split_sql_statements(s1).unwrap().unwrap();
        assert_eq!(parts.len(), 2, "unexpected split: {parts:?}");
        assert!(parts[0].contains("END IF"));
        assert_eq!(parts[1], "SELECT 1");
        assert!(parse_mysql_sql(parts[0]).is_ok());

        // Nested BEGIN...END; followed by IF...END IF; must NOT confuse `END; IF` with `END IF`
        let s2 = "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN BEGIN SET NEW.x = 1; END; IF NEW.y < 0 THEN SET NEW.y = 0; END IF; END; SELECT 1;";
        let parts2 = split_sql_statements(s2).unwrap().unwrap();
        assert_eq!(parts2.len(), 2, "END; IF misparsed: {parts2:?}");
        assert_eq!(parts2[1], "SELECT 1");

        // Multiline CREATE\nDEFINER=... TRIGGER
        let s3 = "CREATE\nDEFINER='root'@'%' TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SIGNAL SQLSTATE '45000'";
        assert!(parse_mysql_sql(s3).is_ok());

        // Comment before BEGIN must NOT double-wrap
        let s4 = "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW /* guard */ BEGIN SET NEW.x = 1; END";
        assert!(parse_mysql_sql(s4).is_ok());

        // Multiline WITH\nCHECK\nOPTION rejected
        let s5 = "CREATE VIEW v AS SELECT 1 WITH\nCHECK\nOPTION";
        assert!(matches!(parse_mysql_sql(s5), Err(DbError::Unsupported(_))));
    }

    #[test]
    fn h1_9_h1_10_h1_11_signal_guard_show_strictness_and_bit_literals() {
        // H1-9: direct CALL __trigger_signal blocked
        assert!(matches!(parse_mysql_sql("CALL __trigger_signal('45000', 'boom')"), Err(DbError::Forbidden(_))));
        assert!(matches!(parse_mysql_sql("CALL `__trigger_signal`('45000', 'boom')"), Err(DbError::Forbidden(_))));
        assert!(matches!(
            parse_mysql_sql("CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW CALL __trigger_signal('45000', 'x')"),
            Err(DbError::Forbidden(_))
        ));

        // H1-10: strict SHOW WHERE & trailing garbage rejection & LIMIT 10 ,5
        assert!(matches!(parse_mysql_sql("SHOW TABLE STATUS WHERE Name = 't' LIMIT 1"), Err(DbError::SyntaxError(_))));
        assert!(matches!(parse_mysql_sql("SHOW TABLE STATUS WHERE 1 = 1, 2"), Err(DbError::SyntaxError(_))));
        assert!(matches!(parse_mysql_sql("SHOW TABLE STATUS FOO BAR BAZ 123"), Err(DbError::SyntaxError(_))));
        let p_w = parse_mysql_sql("SHOW WARNINGS LIMIT 10 ,5").unwrap();
        assert!(matches!(
            p_w.extra_command,
            Some(ExtraCommand::ShowWarnings { offset: 10, limit: Some(5), .. })
        ));
        let p_bit = parse_mysql_sql("SHOW TABLE STATUS WHERE Engine = 0b1").unwrap();
        assert!(p_bit.show_where.is_some());

        // H1-11: uppercase 0B... is an identifier, NOT a bit literal
        let p_id = parse_mysql_sql("SELECT 1 AS 0B10").unwrap();
        assert_eq!(p_id.statements.len(), 1);
        let p_tbl = parse_mysql_sql("CREATE TABLE 0B11 (id INT)").unwrap();
        assert_eq!(p_tbl.statements.len(), 1);
        let (rw_b, _, _) = preprocess_extended_mysql("SELECT 0b101, 0B101").unwrap();
        assert!(rw_b.contains("b'101'"));
        assert!(rw_b.contains("0B101"));
    }
}
