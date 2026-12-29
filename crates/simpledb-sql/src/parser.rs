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
/// Unified SQL lexical scanner (`self.2`: 0=slices, 1=words/hints, 2=simple-tokens).
struct SqlLexer<'a>(&'a str, usize, u8);
impl<'a> SqlLexer<'a> {
    fn next_raw(&mut self) -> Option<(u8, usize, usize)> {
        let b = self.0.as_bytes(); while self.1 < b.len() {
            let i = self.1; let dash = b[i..].starts_with(b"--") && b.get(i + 2).is_none_or(|x| x.is_ascii_whitespace() || x.is_ascii_control());
            match b[i] {
                c if c.is_ascii_whitespace() => self.1 += 1,
                b'#' | b'-' if b[i] == b'#' || dash => { self.1 = self.0[i..].find('\n').map_or(b.len(), |p| i + p); }
                b'/' if b[i..].starts_with(b"/*") => match (self.2, b.get(i + 2)) {
                    (1 | 2, Some(b'!')) => {
                        let s = &b[i + 3..(i + 9).min(b.len())];
                        let n_digits = s.iter().take_while(|x| x.is_ascii_digit()).count();
                        let ver_ok = if n_digits == 0 {
                            true
                        } else {
                            std::str::from_utf8(&s[..n_digits])
                                .ok()
                                .and_then(|v| v.parse::<u32>().ok())
                                .is_some_and(|v| v <= 80499)
                        };
                        if ver_ok {
                            self.1 = i + 3 + n_digits;
                        } else {
                            self.1 = self.0[i + 2..].find("*/").map_or(b.len(), |r| i + r + 4);
                        }
                    }
                    (0, Some(b'!')) => {
                        // SQL-P1-1: Keep conditional comment `/*!50000 ... */` as live SQL.
                        let mut j = i + 3; while j < b.len() && !b[j..].starts_with(b"*/") { j = skip_quoted(self.0, j); }
                        let e = (j + 2).min(b.len()); self.1 = e; return Some((0, i, e));
                    }
                    _ => match self.0[i + 2..].find("*/") {
                        Some(r) => {
                            self.1 = i + r + 4; let h = self.2 != 2 && b.get(i + 2) == Some(&b'+'); g!(r h => Some((b'h', i + 3, i + r + 2)));
                        }
                        None => { self.1 = b.len(); return (self.2 == 0).then_some((0, i, b.len())); }
                    },
                }, b'*' if self.2 >= 1 && b[i..].starts_with(b"*/") => self.1 += 2, c => {
                    let ok = |y: &&u8| y.is_ascii_alphanumeric() || **y == b'_'; let (k, e) = match c {
                        b'\'' | b'"' | b'`' => (b'q', skip_quoted(self.0, i)), x if ok(&&x) => (b'w', i + b[i..].iter().take_while(ok).count()),
                        x => (x, i + self.0[i..].chars().next().map_or(1, char::len_utf8)),
                    }; self.1 = e; return Some((k, i, e));
                }
            }
        }
        None
    }
    fn next_word(&mut self) -> Option<(usize, usize, &'a str, bool, bool)> {
        let (mut p, mut dot) = (false, false); while let Some((k, s, e)) = self.next_raw() {
            g!(r k == b'w' => Some((s, e, &self.0[s..e], p, dot))); let _ = (k != b'h').then(|| (p, dot) = (true, k == b'.'));
        }
        None
    }
    fn next_tok(&mut self) -> Option<(usize, &'a str)> { self.next_word().map(|(_, e, w, _, _)| (e, w)) }
}
fns! {
fn syn(m: impl Into<String>) -> DbError => DbError::SyntaxError(m.into());
fn trim_sql(s: &str) -> &str => s.trim().trim_end_matches(';').trim();
fn has_kw(sql: &str, seq: &[&str]) -> bool => find_kw_span(sql, seq).is_some();
fn pfx(s: &str, p: &str) -> bool => s.get(..p.len()).is_some_and(|x| x.eq_ignore_ascii_case(p));
fn is_writer_fn(n: &str) -> bool => ["LAST_INSERT_ID", "GET_LOCK", "RELEASE_LOCK", "RELEASE_ALL_LOCKS"].iter().any(|k| n.eq_ignore_ascii_case(k));
fn unquote_any(s: &str) -> String => unquote_sql_string(s).unwrap_or_else(|| unquote_ident(s));
fn split_qual(s: &str) -> (Option<String>, String) => s.split_once('.')
    .map_or((None, unquote_ident(s)), |(d, t)| (Some(unquote_ident(d)), unquote_ident(t)));
fn split_paren(s: &str) -> Option<(&str, &str, &str)> => s.find('(')
    .and_then(|o| scan_parens(s, o, true).0.map(|c| (&s[..o], &s[o + 1..c], &s[c + 1..])));
fn parse_col_list(s: &str) -> Vec<String> => scan_parens(s, 0, false).1.into_iter().map(unquote_ident).filter(|c| !c.is_empty()).collect();
fn unquote_ident(tok: &str) -> String => match (tok.trim(), tok.trim().as_bytes()) {
    (t, [b'`', .., b'`']) => t[1..t.len() - 1].replace("``", "`"), (t, [b'"', .., b'"']) => t[1..t.len() - 1].replace("\"\"", "\""),
    (t, _) => t.into(),
};
fn skip_quoted(s: &str, mut i: usize) -> usize => {
    let (b, q) = (s.as_bytes(), s.as_bytes()[i]); let step = |k: usize| s.get(k..).and_then(|r| r.chars().next()).map_or(1, char::len_utf8);
    g!(r !matches!(q, b'\'' | b'"' | b'`') => i + step(i)); i += 1; while let Some(&c) = b.get(i) {
        match c {
            b'\\' if q != b'`' => { i = (i + 1 + g!(b i + 1 < b.len() => step(i + 1); 0)).min(b.len()); }
            _ if c == q && b.get(i + 1) == Some(&q) => i += 2, _ if c == q => return i + 1, _ => i += step(i),
        }
    }
    i
};
fn find_kw_span(sql: &str, seq: &[&str]) -> Option<(usize, usize)> => {
    let (mut w, mut m, mut st) = (SqlLexer(sql, 0, 1), 0usize, 0usize); while let Some((s, e, tok, p, dot)) = w.next_word() {
        let _ = (m > 0 && p).then(|| m = 0); g!(c m == 0 && dot); (st, m) = g!(b tok.eq_ignore_ascii_case(seq[m]) => (g!(b m == 0 => s; st), m + 1);
            g!(b !dot && tok.eq_ignore_ascii_case(seq[0]) => (s, 1); (0, 0)));
        g!(r m == seq.len() => Some((st, e)));
    }
    None
};
fn extract_max_execution_time_hint(sql: &str) -> Option<u64> => {
    let mut lex = SqlLexer(sql, 0, 1); std::iter::from_fn(|| lex.next_raw()).filter(|&(k, _, _)| k == b'h').find_map(|(_, s, e)| {
        let p = sql[s..e].to_ascii_uppercase().find("MAX_EXECUTION_TIME")?; let r = sql[s + p + 18..e].trim_start().strip_prefix('(')?;
        r[..r.find(')')?].trim().parse().ok()
    })
};
fn next_is_lparen(mut peek: SqlLexer<'_>) -> bool => { while let Some((k, _, _)) = peek.next_raw() { g!(c k == b'h'); return k == b'('; } false };
fn query_requires_writer(mut w: SqlLexer<'_>, with: bool) -> bool => {
    let (mut p, mut qual, eq) = ([""; 3], false, str::eq_ignore_ascii_case); while let Some((k, s, e)) = w.next_raw() {
        g!(c k == b'h'); if k == b'q' {
            let raw = &w.0[s..e]; g!(r raw.starts_with('`') && is_writer_fn(&unquote_ident(raw)) && next_is_lparen(SqlLexer(w.0, w.1, w.2)) => true);
            (p, qual) = ([""; 3], false); continue;
        }
        if k != b'w' { (p, qual) = ([""; 3], k == b'.'); continue; }
        let t = &w.0[s..e]; g!(r is_writer_fn(t) && next_is_lparen(SqlLexer(w.0, w.1, w.2)) => true); let was_qual = qual; qual = false;
        g!(c was_qual); let dml = with && ["INSERT", "UPDATE", "DELETE", "REPLACE"].iter().any(|k| eq(t, k));
        let fl = eq(p[2], "FOR") && (eq(t, "UPDATE") || eq(t, "SHARE"));
        let sm = eq(p[0], "LOCK") && eq(p[1], "IN") && eq(p[2], "SHARE") && eq(t, "MODE"); g!(r dml || fl || sm => true); p = [p[1], p[2], t];
    }
    false
};
fn trigger_open_begin_depth(slice: &str) -> usize => {
    let Some((_, body_start)) = find_kw_span(slice, &["FOR", "EACH", "ROW"]) else { return 0; };
    let mut w = SqlLexer(&slice[body_start..], 0, 1);
    let mut words: Vec<&str> = Vec::new();
    while let Some((_, _, tok, _, dot)) = w.next_word() {
        if !dot { words.push(tok); }
    }
    let (mut begin_d, mut case_d, mut i) = (0usize, 0usize, 0usize);
    while i < words.len() {
        let cur = words[i];
        if cur.eq_ignore_ascii_case("BEGIN") {
            begin_d += 1;
        } else if cur.eq_ignore_ascii_case("CASE") {
            case_d += 1;
        } else if cur.eq_ignore_ascii_case("END") {
            let nxt = words.get(i + 1).copied();
            if nxt.is_some_and(|n| {
                n.eq_ignore_ascii_case("IF")
                    || n.eq_ignore_ascii_case("LOOP")
                    || n.eq_ignore_ascii_case("WHILE")
                    || n.eq_ignore_ascii_case("REPEAT")
                    || n.eq_ignore_ascii_case("CASE")
            }) {
                if nxt.is_some_and(|n| n.eq_ignore_ascii_case("CASE")) {
                    case_d = case_d.saturating_sub(1);
                }
                i += 2;
                continue;
            }
            if case_d > 0 {
                case_d -= 1;
            } else {
                begin_d = begin_d.saturating_sub(1);
            }
        }
        i += 1;
    }
    begin_d
};
fn statement_slices(sql: &str) -> impl Iterator<Item = &str> => {
    let (mut lex, mut la) = (SqlLexer(sql, 0, 0), None::<(usize, bool)>); let tr = |s: &str| has_kw(s, &["FOR", "EACH", "ROW", "BEGIN"]);
    std::iter::from_fn(move || {
        let (mut st, mut has, mut trig) = (lex.1, false, None); while let Some((k, s, _)) = lex.next_raw() {
            match k {
                b'h' => {}
                b';' if !has => st = lex.1, b';' => {
                    let t = trig.get_or_insert_with(|| tr(&sql[st..s])); g!(r !*t => Some(sql[st..s].trim())); if la.is_none_or(|(p, _)| p < lex.1) {
                        let mut w = SqlLexer(sql, lex.1, 1);
                        let first = std::iter::from_fn(|| w.next_raw()).find(|&(tk, _, _)| tk != b'h');
                        la = Some(match first {
                            Some((b'w', a, b)) if sql[a..b].eq_ignore_ascii_case("END") => {
                                let second = std::iter::from_fn(|| w.next_raw()).find(|&(tk, _, _)| tk != b'h');
                                let is_compound_end = matches!(second, Some((b'w', sa, sb)) if {
                                    let kw = &sql[sa..sb];
                                    kw.eq_ignore_ascii_case("IF")
                                        || kw.eq_ignore_ascii_case("LOOP")
                                        || kw.eq_ignore_ascii_case("WHILE")
                                        || kw.eq_ignore_ascii_case("REPEAT")
                                        || kw.eq_ignore_ascii_case("CASE")
                                });
                                (a, !is_compound_end)
                            }
                            Some((_, a, _)) => (a, false),
                            None => (sql.len(), false),
                        });
                    }
                    if la.is_some_and(|(_, e)| e) && trigger_open_begin_depth(&sql[st..s]) <= 1 {
                        *t = false;
                    }
                }
                _ => has = true,
            }
        }
        has.then(|| sql[st..].trim())
    })
};
fn classify_single(sql: &str) -> StatementKind => {
    use StatementKind as K;
    let mut w = SqlLexer(sql, 0, 1); let (_, _, first, _, _) = g!(s w.next_word() => K::ReadOnly); match first.to_ascii_uppercase().as_str() {
        "SELECT" | "WITH" => [K::ReadOnly, K::Write][usize::from(query_requires_writer(w, first.len() == 4))],
        "EXPLAIN" => {
            if w.next_word().is_some_and(|(_, _, kw, _, _)| kw.eq_ignore_ascii_case("ANALYZE")) {
                parse_sql(sql).ok().and_then(|s| s.first().map(classify_statement)).unwrap_or(K::Write)
            } else {
                K::ReadOnly
            }
        }
        "SHOW" | "DESCRIBE" | "DESC" | "KILL" => K::ReadOnly, "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "SAVEPOINT" | "RELEASE" => K::Write,
        "CREATE" | "DROP" | "ALTER" | "TRUNCATE" | "ANALYZE" | "RENAME" => K::Ddl, "PREPARE" | "DEALLOCATE" | "EXECUTE" | "EXEC" => K::Prepared,
        "BEGIN" | "START" => g!(m K::TxBegin => read_only: has_kw(sql, &["READ", "ONLY"])), "COMMIT" => K::TxCommit,
        "ROLLBACK" => [K::TxRollback, K::Write][usize::from(has_kw(sql, &["TO"]))], "USE" => K::UseDatabase,
        _ => parse_sql(sql).ok().and_then(|s| s.first().map(classify_statement)).unwrap_or(K::Write),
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
    let (s, qc, mut out) = (raw.trim(), q as char, String::with_capacity(raw.len())); let mut cs = s[1..s.len() - 1].chars().peekable();
    while let Some(c) = cs.next() {
        match c {
            '\\' => out.extend(cs.next().map(|n| "nrt0".find(n).map_or(n, |i| b"\n\r\t\0"[i] as char))),
            c if c == qc && cs.peek() == Some(&qc) => (cs.next(), out.push(qc)).1, c => out.push(c),
        }
    }
    Some(out)
};
// BUG-77: reject unquoted mid-statement `;` and skip comments.
fn split_simple_tokens(sql: &str) -> Option<Vec<&str>> => {
    let (mut lex, mut ts, mut semi, mut mg) = (SqlLexer(sql, 0, 2), Vec::new(), false, None); while let Some((k, s, e)) = lex.next_raw() {
        match k {
            b';' => (semi, mg) = (true, None), _ if semi => return None,
            b'q' if mg != Some(s) => (ts.push((s, e)), mg = None).1, _ if mg == Some(s) => (ts.last_mut().unwrap().1 = e, mg = Some(e)).1,
            _ => (ts.push((s, e)), mg = Some(e)).1,
        }
    }
    Some(ts.into_iter().map(|(s, e)| &sql[s..e]).collect())
};
fn scan_parens(s: &str, start: usize, close_only: bool) -> (Option<usize>, Vec<&str>) => {
    let (b, mut i, mut d, mut seg, mut out) = (s.as_bytes(), start, 0i32, start, Vec::new());
    g!(r close_only && b.get(start) != Some(&b'(') => (None, out)); while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(s, i), b'(' => (d, i) = (d + 1, i + 1),
            b')' if close_only && d == 1 => return (Some(i), out), b')' => (d, i) = (d - 1, i + 1),
            b',' if !close_only && d == 0 => { out.extend(Some(s[seg..i].trim()).filter(|p| !p.is_empty())); (seg, i) = (i + 1, i + 1); }
            _ => i += 1,
        }
    }
    out.extend((!close_only).then(|| s[seg..].trim()).filter(|p| !p.is_empty())); (None, out)
};
fn rewrite_member_of(sql: &str) -> String => {
    let (mut out, mut pos, mut n) = (String::with_capacity(sql.len() + 32), 0usize, 0usize); while n < MAX_MEMBER_OF_REWRITES
        && let Some((rs, re)) = find_kw_span(&sql[pos..], &["MEMBER", "OF"])
    {
        n += 1; out.push_str(&sql[pos..pos + rs]);
        let (aft_raw, aft) = (&sql[pos + re..], sql[pos + re..].trim_start()); let ws = aft_raw.len() - aft.len();
        if let Some(c) = scan_parens(aft, 0, true).0 {
            let l = find_lhs_start(&out); let lhs = out[l..].trim().to_owned();
            out.truncate(l); out.extend([" __json_member_of(", lhs.as_str(), ", ", &aft[1..c], ") "]); pos += re + ws + c + 1;
        } else { out.push_str(&sql[pos + rs..pos + re]); pos += re; }
    }
    out.push_str(&sql[pos..]); out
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
    let stmts = parse_sql(&format!("SELECT {expr_sql}"))?;
    let Some(S::Query(q)) = stmts.into_iter().next() else {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    };
    let Se::Select(sel) = *q.body else {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    };
    let Some(sqlparser::ast::SelectItem::UnnamedExpr(expr)) = sel.projection.into_iter().next() else {
        return Err(syn(format!("invalid SHOW WHERE expression: {expr_sql}")));
    };
    Ok((after_pos + ws, Some(expr)))
};
fn parse_show_limit_tail(toks: &[&str], idx: usize) -> Option<(usize, Option<usize>)> => {
    if idx >= toks.len() { return Some((0, None)); }
    if !toks[idx].eq_ignore_ascii_case("LIMIT") { return None; }
    let rest = &toks[idx + 1..];
    match rest {
        [cnt] => {
            if let Some((off_s, cnt_s)) = cnt.split_once(',') {
                Some((off_s.parse().ok()?, Some(cnt_s.parse().ok()?)))
            } else {
                Some((0, Some(cnt.parse().ok()?)))
            }
        }
        [off_s, cnt_s] if off_s.ends_with(',') => {
            Some((off_s.trim_end_matches(',').parse().ok()?, Some(cnt_s.parse().ok()?)))
        }
        [off_s, ",", cnt_s] => Some((off_s.parse().ok()?, Some(cnt_s.parse().ok()?))),
        [cnt_s, kw, off_s] if kw.eq_ignore_ascii_case("OFFSET") => {
            Some((off_s.parse().ok()?, Some(cnt_s.parse().ok()?)))
        }
        _ => None,
    }
};
/// Returns `true` when `sql` is `KILL <id>` or `KILL CONNECTION <id>` (as opposed to `KILL QUERY <id>`).
pub fn is_kill_connection(sql: &str) -> bool => {
    let Some(toks) = split_simple_tokens(sql) else { return false; };
    if toks.is_empty() || !toks[0].eq_ignore_ascii_case("KILL") { return false; }
    (toks.len() == 2 && toks[1].parse::<u64>().is_ok())
        || (toks.len() == 3 && toks[1].eq_ignore_ascii_case("CONNECTION") && toks[2].parse::<u64>().is_ok())
};
fn try_parse_extended_full(sql: &str) -> DbResult<(Option<ExtendedCommand>, Option<E>, bool, Option<ExtraCommand>)> => {
    use ExtendedCommand as Ec;
    let Some(toks) = split_simple_tokens(sql) else { return Ok((None, None, false, None)); };
    g!(r toks.len() < 2 => Ok((None, None, false, None)));
    let eq = |i: usize, s: &str| toks.get(i).is_some_and(|t| t.eq_ignore_ascii_case(s));
    let (fi, unq) = (|i: usize| eq(i, "FROM") || eq(i, "IN"), unquote_ident);
    let none = || Ok((None, None, false, None));
    let some_ec = |c| Ok((Some(c), None, false, None));
    let some_ex = |c| Ok((None, None, false, Some(c)));
    match (toks[0].to_ascii_uppercase().as_str(), toks[1].to_ascii_uppercase().as_str()) {
        ("EXPLAIN", "DISTRIBUTED") => {
            let Some((_, e)) = find_kw_span(sql, &["EXPLAIN", "DISTRIBUTED"]) else { return none(); };
            let s = trim_sql(&sql[e..]);
            if s.is_empty() { none() } else { some_ec(g!(m Ec::ExplainDistributed => inner_sql: s.into())) }
        }
        ("ALTER", "TABLE") if toks.len() == 5 && (eq(3, "DISABLE") || eq(3, "ENABLE")) && eq(4, "KEYS") => {
            let (database, table) = split_qual(toks[2]);
            some_ex(ExtraCommand::AlterTableKeys { database, table, enable: eq(3, "ENABLE") })
        }
        ("ALTER", "TABLE") if eq(3, "CONVERT") && eq(4, "TO") && (
            (eq(5, "CHARACTER") && eq(6, "SET") && (toks.len() == 8 || (toks.len() == 10 && eq(8, "COLLATE"))))
            || (eq(5, "CHARSET") && (toks.len() == 7 || (toks.len() == 9 && eq(7, "COLLATE"))))
        ) => {
            let (database, table) = split_qual(toks[2]);
            let cs_idx = if eq(5, "CHARSET") { 6 } else { 7 };
            let charset = unquote_any(toks[cs_idx]);
            let collation = toks.get(cs_idx + 2).map(|t| unquote_any(t));
            some_ex(ExtraCommand::AlterTableConvertCharset { database, table, charset, collation })
        }
        ("ALTER", "TABLE") if toks.len() == 7 && eq(3, "ALTER") && (eq(4, "INDEX") || eq(4, "KEY")) && (eq(6, "VISIBLE") || eq(6, "INVISIBLE")) => {
            let (database, table) = split_qual(toks[2]);
            some_ex(ExtraCommand::AlterTableIndexVisibility {
                database,
                table,
                index_name: unq(toks[5]),
                visible: eq(6, "VISIBLE"),
            })
        }
        ("ALTER", "TABLE") if toks.len() >= 6 && eq(3, "TRUNCATE") && eq(4, "PARTITION") => {
            let Some((_, pe)) = find_kw_span(sql, &["TRUNCATE", "PARTITION"]) else { return none(); };
            let rest = trim_sql(&sql[pe..]);
            let parts: Vec<String> = scan_parens(rest, 0, false).1.into_iter().map(unq).filter(|s| !s.is_empty()).collect();
            if parts.is_empty() { return none(); }
            let (database, table) = split_qual(toks[2]);
            some_ex(ExtraCommand::AlterTableTruncatePartition { database, table, partitions: parts })
        }
        ("ALTER", "TABLE") if toks.len() >= 6 && eq(3, "DROP") && eq(4, "PARTITION") => {
            let Some((_, pe)) = find_kw_span(sql, &["DROP", "PARTITION"]) else { return none(); };
            let mut rest = trim_sql(&sql[pe..]);
            let if_exists = if let Some((is, ie)) = find_kw_span(rest, &["IF", "EXISTS"]) && rest[..is].trim().is_empty() {
                rest = rest[ie..].trim();
                true
            } else {
                false
            };
            let parts: Vec<String> = scan_parens(rest, 0, false).1.into_iter().map(unq).filter(|s| !s.is_empty()).collect();
            if parts.is_empty() { return none(); }
            let (database, table) = split_qual(toks[2]);
            some_ex(ExtraCommand::AlterTableDropPartition { database, table, partitions: parts, if_exists })
        }
        ("ALTER", "TABLE") if toks.len() >= 6 && eq(3, "ADD") && eq(4, "PARTITION") => {
            let Some((_, pe)) = find_kw_span(sql, &["ADD", "PARTITION"]) else { return none(); };
            let mut rest = trim_sql(&sql[pe..]);
            let if_not_exists = if let Some((is, ie)) = find_kw_span(rest, &["IF", "NOT", "EXISTS"]) && rest[..is].trim().is_empty() {
                rest = rest[ie..].trim();
                true
            } else {
                false
            };
            let Some(close) = scan_parens(rest, 0, true).0 else { return none(); };
            let inner = rest[1..close].trim();
            if !rest[close + 1..].trim().is_empty() { return none(); }
            let mut additions = Vec::new();
            for item in scan_parens(inner, 0, false).1 {
                let mut iw = SqlLexer(item, 0, 1);
                let Some((_, kw)) = iw.next_tok() else { continue; };
                if !kw.eq_ignore_ascii_case("PARTITION") {
                    return Err(syn(format!("expected PARTITION in ADD PARTITION list, got '{kw}'")));
                }
                let Some((p, raw)) = iw.next_tok() else {
                    return Err(syn("missing partition name in ADD PARTITION"));
                };
                let (pn, rem) = (unq(raw), item[p..].trim());
                if let Some((_, vlt)) = find_kw_span(rem, &["VALUES", "LESS", "THAN"]) {
                    let b = rem[vlt..].trim();
                    let inner_b = scan_parens(b, 0, true).0.map_or(b, |c| b[1..c].trim());
                    let bounds: Vec<Option<String>> = scan_parens(inner_b, 0, false).1.into_iter()
                        .map(|v| (!v.eq_ignore_ascii_case("MAXVALUE")).then(|| v.into()))
                        .collect();
                    if bounds.is_empty() {
                        return Err(syn(format!("ADD PARTITION '{pn}' missing VALUES LESS THAN bound")));
                    }
                    additions.push(ParsedPartitionAdd::Range { name: pn, bounds });
                } else if let Some((_, vin)) = find_kw_span(rem, &["VALUES", "IN"]) {
                    let b = rem[vin..].trim();
                    let inner_b = scan_parens(b, 0, true).0.map_or(b, |c| b[1..c].trim());
                    if inner_b.eq_ignore_ascii_case("DEFAULT") {
                        additions.push(ParsedPartitionAdd::List { name: pn, tuples: Vec::new(), is_default: true });
                    } else {
                        let raw_items = scan_parens(inner_b, 0, false).1;
                        if raw_items.is_empty() {
                            return Err(syn(format!("ADD PARTITION '{pn}' VALUES IN cannot be empty")));
                        }
                        let mut tuples = Vec::with_capacity(raw_items.len());
                        for ri in raw_items {
                            if let Some(c) = scan_parens(ri, 0, true).0 && ri[c + 1..].trim().is_empty() {
                                let vals: Vec<String> = scan_parens(&ri[1..c], 0, false).1.into_iter().map(str::to_owned).collect();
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
            if additions.is_empty() { return none(); }
            let (database, table) = split_qual(toks[2]);
            some_ex(ExtraCommand::AlterTableAddPartition { database, table, if_not_exists, partitions: additions })
        }
        ("ANALYZE", _) if (eq(1, "TABLE") || ((eq(1, "LOCAL") || eq(1, "NO_WRITE_TO_BINLOG")) && eq(2, "TABLE")))
            && !has_kw(sql, &["HISTOGRAM"]) => {
            let Some((_, te)) = find_kw_span(sql, &["TABLE"]) else { return none(); };
            let rest = trim_sql(&sql[te..]);
            let tables: Vec<(Option<String>, String)> = scan_parens(rest, 0, false).1.into_iter()
                .map(|item| split_qual(item.trim()))
                .filter(|(_, t)| !t.is_empty())
                .collect();
            if tables.is_empty() { return none(); }
            some_ex(ExtraCommand::AnalyzeTables { tables })
        }
        ("ALTER", "TABLE") if toks.len() >= 10 && eq(3, "SPLIT") && eq(4, "PARTITION") => {
            fn kp<'a>(s: &'a str, kw: &str) -> Option<(&'a str, &'a str)> {
                find_kw_span(s, &[kw]).and_then(|(_, e)| {
                    let r = s[e..].trim_start(); scan_parens(r, 0, true).0.map(|c| (r[1..c].trim(), r[c + 1..].trim()))
                })
            }
            let tr = trim_sql(sql);
            let Some((_, sp_end)) = find_kw_span(tr, &["SPLIT", "PARTITION"]) else { return none(); };
            let after = tr[sp_end..].trim();
            let Some((pe, target)) = SqlLexer(after, 0, 1).next_tok() else { return none(); };
            let Some((split_at_sql, av)) = kp(after[pe..].trim(), "AT") else { return none(); };
            let Some((into_inner, _)) = kp(av, "INTO") else { return none(); };
            let parts = scan_parens(into_inner, 0, false).1; g!(r parts.len() != 2 => none()); let part = |s: &str| {
                let mut w = SqlLexer(s, 0, 1); g!(r !w.next_tok()?.1.eq_ignore_ascii_case("PARTITION") => None);
                let (ne, nm) = w.next_tok()?; let r = s[ne..].trim();
                let c = find_kw_span(r, &["ON", "CELL"]).map(|(_, e)| unquote_any(&r[e..])); Some((unq(nm), c))
            };
            let (Some((left_name, _)), Some((right_name, target_cell))) = (part(parts[0]), part(parts[1])) else { return none(); };
            let (database, table) = split_qual(toks[2]);
            some_ec(g!(m Ec::SplitPartition => database, table, target_partition: unq(target),
                split_at_sql: split_at_sql.into(), left_name, right_name, target_cell))
        }
        ("ALTER", "TABLE") if toks.len() == 8 && eq(3, "RENAME") && eq(6, "TO") => {
            g!(r !eq(4, "INDEX") && !eq(4, "KEY") => none()); let (database, table) = split_qual(toks[2]);
            if table.contains('.') { none() } else { some_ec(g!(m Ec::RenameIndex => database, table, old_name: unq(toks[5]), new_name: unq(toks[7]))) }
        }
        ("CREATE", "GLOBAL") if toks.len() >= 6 => {
            let Some((hdr, cols_raw, _)) = split_paren(trim_sql(sql)) else { return none(); };
            let Some(h) = split_simple_tokens(hdr.trim()) else { return none(); };
            let unique = h.get(2).is_some_and(|t| t.eq_ignore_ascii_case("UNIQUE")); let i = 3 + usize::from(unique);
            g!(r h.len() != i + 3 || !h[i - 1].eq_ignore_ascii_case("INDEX") || !h[i + 1].eq_ignore_ascii_case("ON") => none());
            let ((database, table), columns) = (split_qual(h[i + 2]), parse_col_list(cols_raw));
            if columns.is_empty() { none() } else { some_ec(g!(m Ec::CreateGlobalIndex => unique, index_name: unq(h[i]), database, table, columns)) }
        }
        ("SHOW", "ENGINES") if toks.len() == 2 => some_ec(Ec::ShowEngines),
        ("SHOW", "PROCESSLIST") if toks.len() == 2 => some_ec(Ec::ShowProcesslist { full: false }),
        ("SHOW", "FULL") if toks.len() == 3 && eq(2, "PROCESSLIST") => some_ec(Ec::ShowProcesslist { full: true }),
        ("SHOW", "GRANTS") => {
            let for_user = if toks.len() >= 4 && eq(2, "FOR") {
                Some(toks[3..].join(" "))
            } else if toks.len() == 2 {
                None
            } else {
                return none();
            };
            some_ex(ExtraCommand::ShowGrants { for_user })
        }
        ("SHOW", "WARNINGS" | "ERRORS") => {
            let errors_only = eq(1, "ERRORS");
            let Some((offset, limit)) = parse_show_limit_tail(&toks, 2) else { return none(); };
            some_ex(ExtraCommand::ShowWarnings { errors_only, count_only: false, limit, offset })
        }
        ("SHOW", _) if has_kw(sql, &["SHOW", "COUNT"]) => {
            let mut lex = SqlLexer(sql, 0, 1);
            let _ = lex.next_raw(); // SHOW
            let _ = lex.next_raw(); // COUNT
            if matches!(lex.next_raw(), Some((b'(', _, _)))
                && matches!(lex.next_raw(), Some((b'*', _, _)))
                && matches!(lex.next_raw(), Some((b')', _, _)))
                && let Some((b'w', s, e)) = lex.next_raw()
                && lex.next_raw().is_none_or(|(k, _, _)| k == b';')
            {
                let kw = &sql[s..e];
                if kw.eq_ignore_ascii_case("WARNINGS") || kw.eq_ignore_ascii_case("ERRORS") {
                    return some_ex(ExtraCommand::ShowWarnings {
                        errors_only: kw.eq_ignore_ascii_case("ERRORS"),
                        count_only: true,
                        limit: None,
                        offset: 0,
                    });
                }
            }
            none()
        }
        ("SHOW", "PROCEDURE" | "FUNCTION") if eq(2, "STATUS") => {
            let is_proc = eq(1, "PROCEDURE");
            let (_, where_expr) = parse_where_tail(sql, 0)?;
            let mut like = None;
            let mut i = 3;
            while i < toks.len() {
                if eq(i, "WHERE") { break; }
                if eq(i, "LIKE") && i + 1 < toks.len() {
                    like = unquote_sql_string(toks[i + 1]);
                    i += 2;
                } else { i += 1; }
            }
            some_ex(if is_proc {
                ExtraCommand::ShowProcedureStatus { like, where_expr }
            } else {
                ExtraCommand::ShowFunctionStatus { like, where_expr }
            })
        }
        ("SHOW", "EVENTS") => {
            let (_, where_expr) = parse_where_tail(sql, 0)?;
            let (mut database, mut like, mut i) = (None, None, 2);
            while i < toks.len() {
                if eq(i, "WHERE") { break; }
                if (eq(i, "FROM") || eq(i, "IN")) && i + 1 < toks.len() {
                    database = Some(unq(toks[i + 1]));
                    i += 2;
                } else if eq(i, "LIKE") && i + 1 < toks.len() {
                    like = unquote_sql_string(toks[i + 1]);
                    i += 2;
                } else { i += 1; }
            }
            some_ex(ExtraCommand::ShowEvents { database, like, where_expr })
        }
        ("KILL", _) => {
            let (id_tok, is_conn) = if toks.len() == 2 {
                (Some(toks[1]), true)
            } else if toks.len() == 3 && eq(1, "CONNECTION") {
                (Some(toks[2]), true)
            } else if toks.len() == 3 && eq(1, "QUERY") {
                (Some(toks[2]), false)
            } else {
                (None, false)
            };
            match id_tok.and_then(|t| t.parse::<u64>().ok()) {
                Some(query_id) => Ok((Some(Ec::KillQuery { query_id }), None, is_conn, None)),
                None => none(),
            }
        }
        ("SHOW", "CREATE") if toks.len() == 4 && eq(2, "TRIGGER") => {
            let (database, name) = split_qual(toks[3]);
            some_ex(ExtraCommand::ShowCreateTrigger { database, name })
        }
        ("SHOW", "CREATE") if (eq(2, "DATABASE") || eq(2, "SCHEMA")) && (
            toks.len() == 4
            || (toks.len() == 7 && eq(3, "IF") && eq(4, "NOT") && eq(5, "EXISTS"))
        ) => {
            let db_tok = if toks.len() == 7 { toks[6] } else { toks[3] };
            some_ec(g!(m Ec::ShowCreateDatabase => database: unq(db_tok)))
        }
        ("SHOW", "PARTITIONS" | "INDEX" | "INDEXES" | "KEYS") if toks.len() >= 4 && fi(2) => {
            let (d, table) = split_qual(toks[3]);
            let database = (toks.len() >= 6 && fi(4) && !eq(4, "WHERE")).then(|| unq(toks[5])).or(d);
            let (_, where_expr) = if eq(1, "PARTITIONS") { (sql.len(), None) } else { parse_where_tail(sql, 0)? };
            let ec = g!(b eq(1, "PARTITIONS") => Ec::ShowPartitions { database, table }; Ec::ShowIndexes { table, database });
            Ok((Some(ec), where_expr, false, None))
        }
        ("SHOW", "TABLE" | "TRIGGERS") if eq(1, "TRIGGERS") || eq(2, "STATUS") => {
            let (trig, mut database, mut like) = (eq(1, "TRIGGERS"), None, None);
            let (_, where_expr) = parse_where_tail(sql, 0)?;
            let mut i = 3 - usize::from(trig);
            while i < toks.len() {
                if eq(i, "WHERE") { break; }
                match toks[i].to_ascii_uppercase().as_str() {
                    "FROM" | "IN" if i + 1 < toks.len() => (database, i) = (Some(unq(toks[i + 1])), i + 2),
                    "LIKE" if i + 1 < toks.len() => (like, i) = (unquote_sql_string(toks[i + 1]), i + 2),
                    _ => i += 1,
                }
            }
            let ec = g!(b trig => Ec::ShowTriggers { database, like }; Ec::ShowTableStatus { database, like });
            Ok((Some(ec), where_expr, false, None))
        }
        _ => none(),
    }
};
fn rewrite_bit_literals(sql: &str) -> String => {
    let mut lex = SqlLexer(sql, 0, 1);
    let mut reps: Vec<(usize, usize, String)> = Vec::new();
    let mut prev_dot = false;
    while let Some((k, s, e)) = lex.next_raw() {
        if k == b'h' { continue; }
        if k == b'w' && !prev_dot {
            let tok = &sql[s..e];
            if tok.len() >= 3
                && (tok.starts_with("0b") || tok.starts_with("0B"))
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
fn rewrite_update_comma_joins(sql: &str) -> String => {
    // Locate top-level `UPDATE [LOW_PRIORITY] [IGNORE]` (either at start or after `WITH ... (...)`).
    let mut lex = SqlLexer(sql, 0, 1);
    let mut depth = 0i32;
    let mut upd_end: Option<usize> = None;
    let mut set_start: Option<usize> = None;
    let mut commas: Vec<usize> = Vec::new();
    while let Some((k, s, e)) = lex.next_raw() {
        if k == b'h' { continue; }
        match k {
            b'(' => depth += 1,
            b')' => depth -= 1,
            b'w' if depth == 0 => {
                let w = &sql[s..e];
                if upd_end.is_none() {
                    if w.eq_ignore_ascii_case("UPDATE") {
                        upd_end = Some(e);
                    } else if !w.eq_ignore_ascii_case("WITH") && !w.eq_ignore_ascii_case("RECURSIVE") && !w.eq_ignore_ascii_case("AS") {
                        // Continue scanning only if we saw `WITH` earlier; otherwise bail out immediately.
                        if !has_kw(sql, &["WITH"]) { break; }
                    }
                } else if w.eq_ignore_ascii_case("SET") {
                    set_start = Some(s);
                    break;
                }
            }
            b',' if depth == 0 && upd_end.is_some() => commas.push(s),
            _ => {}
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
    let mut lex = SqlLexer(sql, 0, 1);
    let mut depth = 0i32;
    let mut prev_dml = false;
    let mut saw_with = false;
    let mut first_word = true;
    let mut ignore_span: Option<(usize, usize)> = None;
    while let Some((k, s, e)) = lex.next_raw() {
        if k == b'h' { continue; }
        match k {
            b'(' => { depth += 1; prev_dml = false; }
            b')' => { depth -= 1; prev_dml = false; }
            b'w' if depth == 0 => {
                let w = &sql[s..e];
                if first_word {
                    first_word = false;
                    if w.eq_ignore_ascii_case("WITH") {
                        saw_with = true;
                        continue;
                    }
                    if w.eq_ignore_ascii_case("UPDATE") || w.eq_ignore_ascii_case("DELETE") {
                        prev_dml = true;
                        continue;
                    }
                    break;
                }
                if prev_dml {
                    if w.eq_ignore_ascii_case("IGNORE") {
                        ignore_span = Some((s, e));
                    } else if w.eq_ignore_ascii_case("LOW_PRIORITY") || w.eq_ignore_ascii_case("QUICK") {
                        continue;
                    }
                    break;
                }
                if saw_with && (w.eq_ignore_ascii_case("UPDATE") || w.eq_ignore_ascii_case("DELETE")) {
                    prev_dml = true;
                }
            }
            _ => { prev_dml = false; }
        }
    }
    if let Some((s, e)) = ignore_span {
        sql.replace_range(s..e, " ");
        true
    } else {
        false
    }
};
fn parse_alter_table_option_clause(clause: &str) -> Option<String> => {
    let mut lex = SqlLexer(clause, 0, 1);
    let mut toks: Vec<(u8, &str)> = Vec::new();
    while let Some((k, s, e)) = lex.next_raw() {
        if k == b'h' { continue; }
        toks.push((k, &clause[s..e]));
    }
    if toks.is_empty() { return None; }
    let mut i = 0usize;
    let mut props: Vec<String> = Vec::new();
    while i < toks.len() {
        let (k, w) = toks[i];
        if k != b'w' { return None; }
        let up = w.to_ascii_uppercase();
        let (norm_key, need_val) = match up.as_str() {
            "DEFAULT" => {
                i += 1;
                let (k2, w2) = *toks.get(i)?;
                if k2 != b'w' { return None; }
                match w2.to_ascii_uppercase().as_str() {
                    "CHARSET" => ("DEFAULT CHARSET", true),
                    "COLLATE" => ("DEFAULT COLLATE", true),
                    "CHARACTER" => {
                        i += 1;
                        let (k3, w3) = *toks.get(i)?;
                        if k3 != b'w' || !w3.eq_ignore_ascii_case("SET") { return None; }
                        ("DEFAULT CHARACTER SET", true)
                    }
                    _ => return None,
                }
            }
            "CHARACTER" => {
                i += 1;
                let (k2, w2) = *toks.get(i)?;
                if k2 != b'w' || !w2.eq_ignore_ascii_case("SET") { return None; }
                ("CHARACTER SET", true)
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
            "AUTO_INCREMENT" if !props.is_empty() => ("AUTO_INCREMENT", true),
            "FORCE" => ("FORCE", false),
            _ => return None,
        };
        i += 1;
        if !need_val {
            props.push(format!("`{norm_key}` = '1'"));
            continue;
        }
        if toks.get(i).is_some_and(|&(tk, _)| tk == b'=') {
            i += 1;
        }
        let (vk, vw) = *toks.get(i)?;
        if norm_key == "COMMENT" {
            if vk != b'q' || !(vw.starts_with('\'') || vw.starts_with('"')) { return None; }
        } else if vk != b'w' && vk != b'q' {
            return None;
        }
        let val_str = unquote_any(vw);
        if norm_key == "AUTO_INCREMENT" {
            if !val_str.bytes().all(|b| b.is_ascii_digit()) { return None; }
            props.push(format!("`AUTO_INCREMENT` = {val_str}"));
        } else {
            props.push(format!("`{norm_key}` = {}", quote_mysql_string(&val_str, '\'')));
        }
        i += 1;
    }
    (!props.is_empty()).then(|| format!("SET TBLPROPERTIES ({})", props.join(", ")))
};
fn rewrite_alter_table_options(sql: &str) -> String => {
    let mut lex = SqlLexer(sql, 0, 1);
    let next_non_hint = |l: &mut SqlLexer<'_>| -> Option<(u8, usize, usize)> {
        while let Some((k, s, e)) = l.next_raw() {
            if k != b'h' { return Some((k, s, e)); }
        }
        None
    };
    let Some((b'w', s1, e1)) = next_non_hint(&mut lex) else { return sql.to_owned(); };
    if !sql[s1..e1].eq_ignore_ascii_case("ALTER") { return sql.to_owned(); }
    let Some((b'w', s2, e2)) = next_non_hint(&mut lex) else { return sql.to_owned(); };
    if !sql[s2..e2].eq_ignore_ascii_case("TABLE") { return sql.to_owned(); }
    let Some((kt, _, mut tbl_end)) = next_non_hint(&mut lex) else { return sql.to_owned(); };
    if kt != b'w' && kt != b'q' { return sql.to_owned(); }
    if let Some((b'.', _, _)) = next_non_hint(&mut lex) {
        if let Some((kt2, _, e_t2)) = next_non_hint(&mut lex) && (kt2 == b'w' || kt2 == b'q') {
            tbl_end = e_t2;
        } else {
            return sql.to_owned();
        }
    }
    let tail_raw = &sql[tbl_end..];
    let tail_trimmed = trim_sql(tail_raw);
    if tail_trimmed.is_empty() { return sql.to_owned(); }
    let clauses = scan_parens(tail_trimmed, 0, false).1;
    if clauses.is_empty() { return sql.to_owned(); }
    let mut any_changed = false;
    let mut rewritten: Vec<String> = Vec::with_capacity(clauses.len());
    for cl in clauses {
        if let Some(rep) = parse_alter_table_option_clause(cl) {
            rewritten.push(rep);
            any_changed = true;
        } else {
            rewritten.push(cl.to_owned());
        }
    }
    if !any_changed { return sql.to_owned(); }
    format!("{} {}", &sql[..tbl_end], rewritten.join(", "))
};
fn preprocess_extended_mysql(sql: &str) -> DbResult<(String, bool, bool)> => {
    let body = |raw: &str| -> DbResult<(String, bool, bool)> {
        let (mut hint, mut out) = (false, raw.trim().to_string());
        let dml_ignore = strip_dml_ignore(&mut out);
        // Rewrite ALL `ALTER TABLE ... DROP CHECK <name>` to `DROP CONSTRAINT <name>`
        // and MySQL table-option clauses (`COMMENT=`, `ENGINE=`, `DEFAULT CHARSET=`, `COLLATE=`, ...).
        if has_kw(&out, &["ALTER", "TABLE"]) {
            let mut pos = 0usize;
            while let Some((ds, de)) = find_kw_span(&out[pos..], &["DROP", "CHECK"]) {
                let (as_, ae) = (pos + ds, pos + de);
                out.replace_range(as_..ae, "DROP CONSTRAINT");
                pos = as_ + "DROP CONSTRAINT".len();
            }
            out = rewrite_alter_table_options(&out);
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
        // Rewrite comma-join multi-table `UPDATE t1, t2 SET ...` -> `UPDATE t1 CROSS JOIN t2 SET ...`
        if has_kw(&out, &["UPDATE"]) {
            out = rewrite_update_comma_joins(&out);
        }
        // Rewrite `0b...` bit literals -> `b'...'`
        if out.contains("0b") || out.contains("0B") {
            out = rewrite_bit_literals(&out);
        }
        let _ = pfx(&out, "CREATE INVERTED INDEX ")
            .then(|| (hint, out) = (true, format!("CREATE INDEX {}", &out[22..])));
        let tr = trim_sql(&out); let ci = has_kw(tr, &["CREATE", "INDEX"]) || has_kw(tr, &["CREATE", "UNIQUE", "INDEX"]);
        if ci && let Some(s) = [" USING INVERTED", " USING GIN"].iter().find(|s| tr.len()
            > s.len() && tr.as_bytes()[tr.len() - s.len()..].eq_ignore_ascii_case(s.as_bytes()))
        { let nw = tr[..tr.len() - s.len()].into(); (hint, out) = (true, nw); }
        let _ = has_kw(&out, &["MEMBER", "OF"]).then(|| out = rewrite_member_of(&out));
        let is_cv = has_kw(&out, &["CREATE", "VIEW"])
            || has_kw(&out, &["CREATE", "OR", "REPLACE", "VIEW"])
            || (pfx(&out, "CREATE ") && has_kw(&out, &["VIEW"]) && has_kw(&out, &["AS"]));
        if is_cv
            && (has_kw(&out, &["WITH", "CHECK", "OPTION"])
                || has_kw(&out, &["WITH", "CASCADED", "CHECK", "OPTION"])
                || has_kw(&out, &["WITH", "LOCAL", "CHECK", "OPTION"]))
        {
            crate::executor::check_view_no_check_option(&out)?;
        }
        let ct = has_kw(&out, &["CREATE", "TRIGGER"])
            || has_kw(&out, &["CREATE", "OR", "REPLACE", "TRIGGER"])
            || (pfx(&out, "CREATE ") && has_kw(&out, &["DEFINER"]) && has_kw(&out, &["TRIGGER"]) && has_kw(&out, &["FOR", "EACH", "ROW"]));
        if ct {
            out = crate::triggers::rewrite_trigger_signal_sql(&out)?;
            if let Some((_, ep)) = find_kw_span(&out, &["FOR", "EACH", "ROW"]) {
                let b = trim_sql(&out[ep..]);
                if !b.is_empty() && !pfx(b, "BEGIN") && !pfx(b, "EXECUTE") { out = format!("{} BEGIN {}; END", &out[..ep], b); }
            }
        }
        Ok((out, hint, dml_ignore))
    }; if let Some(toks) = split_simple_tokens(sql) && toks.len() >= 4
        && toks[0].eq_ignore_ascii_case("PREPARE") && toks[2].eq_ignore_ascii_case("FROM")
    {
        let name = unquote_ident(toks[1]); let ok = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$');
        g!(e !ok => syn(format!("invalid PREPARE statement name '{name}'"))); let inner = unquote_sql_string(&toks[3..].join(" "))
            .ok_or_else(|| syn("PREPARE ... FROM expects a SQL string literal"))?;
        let (rw, hint, dml_ignore) = body(&inner)?; return Ok((format!("PREPARE `{name}` AS {rw}"), hint, dml_ignore));
    }
    body(sql)
};
fn parse_partition_by_any(tail: &str) -> DbResult<(Option<ParsedPartitionKind>, Option<ExtendedPartitionKind>)> => {
    use ParsedPartitionKind as K;
    fn need<'a>(s: &'a str, m: &str) -> DbResult<(&'a str, &'a str, &'a str)> { split_paren(s).ok_or_else(|| syn(m)) }
    fn tok<'a>(s: &'a str, m: &str) -> DbResult<(usize, &'a str)> { SqlLexer(s, 0, 1).next_tok().ok_or_else(|| syn(m)) }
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
            // R2-SEC-4: UTF-8 boundary-safe optional `COLUMNS` keyword strip.
            let is_cols = pfx(rest, "COLUMNS") && rest.as_bytes().get(7).is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
            let r = g!(b is_cols => rest[7..].trim_start(); rest);
            let (_, cs, defs) = need(r, "PARTITION BY RANGE requires (column)")?;
            let (_, ds, _) = need(defs.trim_start(), "PARTITION BY RANGE requires (PARTITION ... VALUES LESS THAN (...))")?;
            let cols = parse_col_list(cs);
            if is_cols && cols.len() > 1 {
                let mut ranges = Vec::new();
                for item in scan_parens(ds, 0, false).1 {
                    let mut iw = SqlLexer(item, 0, 1); let (_, kw) = g!(sc iw.next_tok());
                    g!(e !kw.eq_ignore_ascii_case("PARTITION") => syn(format!("expected PARTITION in RANGE COLUMNS list, got '{kw}'")));
                    let (p, raw) = g!(s iw.next_tok() => Err(syn("missing RANGE COLUMNS partition name")));
                    let (pn, rem) = (unquote_ident(raw), item[p..].trim());
                    let (_, vlt) = find_kw_span(rem, &["VALUES", "LESS", "THAN"])
                        .ok_or_else(|| syn(format!("RANGE COLUMNS partition '{pn}' missing VALUES LESS THAN")))?;
                    let b = rem[vlt..].trim();
                    let inner = scan_parens(b, 0, true).0.map_or(b, |c| b[1..c].trim());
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
                let mut iw = SqlLexer(item, 0, 1); let (_, kw) = g!(sc iw.next_tok());
                g!(e !kw.eq_ignore_ascii_case("PARTITION") => syn(format!("expected PARTITION in RANGE list, got '{kw}'")));
                let (p, raw) = g!(s iw.next_tok() => Err(syn("missing RANGE partition name")));
                let (pn, rem) = (unquote_ident(raw), item[p..].trim()); let (_, vlt) = find_kw_span(rem, &["VALUES", "LESS", "THAN"]).ok_or_else(||
                    syn(format!("RANGE partition '{pn}' missing VALUES LESS THAN")))?;
                let b = rem[vlt..].trim(); let b = scan_parens(b, 0, true).0.map_or(b, |c| b[1..c].trim());
                ranges.push((pn, (!b.eq_ignore_ascii_case("MAXVALUE")).then(|| b.into())));
            }
            ne(ranges.len(), "PARTITION BY RANGE requires at least one partition")?;
            Ok((Some(g!(m K::Range => column, ranges)), None))
        }
        "LIST" => {
            let is_columns = pfx(rest, "COLUMNS") && rest.as_bytes().get(7).is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
            let r = g!(b is_columns => rest[7..].trim_start(); rest);
            let (_, cs, defs) = need(r, "PARTITION BY LIST requires (column_list)")?;
            let columns = parse_col_list(cs);
            ne(columns.len(), "PARTITION BY LIST requires at least one column")?;
            g!(e !is_columns && columns.len() != 1 => syn("PARTITION BY LIST requires a single column; use LIST COLUMNS for multiple columns"));
            let (_, ds, _) = need(defs.trim_start(), "PARTITION BY LIST requires (PARTITION ... VALUES IN (...))")?;
            let mut lists = Vec::new();
            for item in scan_parens(ds, 0, false).1 {
                let mut iw = SqlLexer(item, 0, 1); let (_, kw) = g!(sc iw.next_tok());
                g!(e !kw.eq_ignore_ascii_case("PARTITION") => syn(format!("expected PARTITION in LIST definition, got '{kw}'")));
                let (p, raw) = g!(s iw.next_tok() => Err(syn("missing LIST partition name")));
                let (pn, rem) = (unquote_ident(raw), item[p..].trim());
                let (_, vin) = find_kw_span(rem, &["VALUES", "IN"])
                    .ok_or_else(|| syn(format!("LIST partition '{pn}' missing VALUES IN")))?;
                let b = rem[vin..].trim();
                let inner = scan_parens(b, 0, true).0.map_or(b, |c| b[1..c].trim());
                if inner.eq_ignore_ascii_case("DEFAULT") {
                    lists.push((pn, Vec::new(), true));
                    continue;
                }
                let raw_items = scan_parens(inner, 0, false).1;
                ne(raw_items.len(), &format!("LIST partition '{pn}' VALUES IN cannot be empty"))?;
                let mut tuples = Vec::with_capacity(raw_items.len());
                for ri in raw_items {
                    if columns.len() == 1 {
                        let v = scan_parens(ri, 0, true).0.map_or(ri, |c| ri[1..c].trim());
                        tuples.push(vec![v.to_owned()]);
                    } else {
                        let Some(c) = scan_parens(ri, 0, true).0 else {
                            return Err(syn(format!("LIST COLUMNS partition '{pn}' expects tuple values")));
                        };
                        let vals: Vec<String> = scan_parens(&ri[1..c], 0, false).1.into_iter().map(str::to_owned).collect();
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
fn norm_stmt(stmt: &mut S) -> DbResult<()> => {
    let bad = visit_expressions_mut(stmt, |e| {
        let ph = |s: &str| s.strip_prefix('$').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        if let E::Identifier(id) = e && id.quote_style.is_none() && ph(&id.value) {
            *e = E::Value(V::Placeholder(id.value.clone()).into());
        } else if let E::Function(f) = e {
            let ln = last_name(&f.name);
            g!(r ln.len() >= 7 && ln[..7].eq_ignore_ascii_case("__smdb_") => Break(()));
        }
        Continue(())
    }); g!(e bad.is_break() => DbError::Forbidden("internal function cannot be invoked directly".into())); Ok(())
};
pub fn split_sql_statements(sql: &str) -> DbResult<Option<Vec<&str>>> => {
    g!(r !sql.contains(';') => Ok(None)); let mut parts = statement_slices(sql);
    let (a, b) = (g!(s parts.next() => Ok(None)), g!(s parts.next() => Ok(None))); let mut out = vec![a, b]; for p in parts {
        g!(e out.len() == MAX_BATCH_STATEMENTS => DbError::QueryLimitExceeded(
            format!("query exceeds maximum statement limit ({MAX_BATCH_STATEMENTS})")));
        out.push(p);
    }
    Ok(Some(out))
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
pub fn classify_sql(sql: &str) -> StatementKind => {
    use StatementKind as K;
    // SRV-P1-1: Allow `USE db` alongside read-only statements; never route writes to a replica.
    if sql.contains(';') {
        let mut ps = statement_slices(sql); if let (Some(a), Some(b)) = (ps.next(), ps.next()) {
            let (mut any_ddl, mut all_ro) = (false, true); for s in [a, b].into_iter().chain(ps) {
                match classify_single(s) { K::ReadOnly | K::UseDatabase => {} K::Ddl => { any_ddl = true; all_ro = false; } _ => all_ro = false }
            }
            return if any_ddl { K::Ddl } else if all_ro { K::ReadOnly } else { K::Write };
        }
    }
    classify_single(sql)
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
    let (rw, hint, dml_ignore) = preprocess_extended_mysql(&sql_no_part)?; let (mut stmts, ms) = (parse_sql(&rw)?, out.max_execution_time_ms);
    stmts.iter_mut().try_for_each(norm_stmt)?; out.max_execution_time_ms = ms.or_else(|| extract_max_execution_time_hint(&rw));
    (out.statements, out.inverted_index_hint, out.dml_ignore, out.partition_clause, out.extended_partition) = (stmts, hint, dml_ignore, pc, epc);
    Ok(out)
};
pub fn parse_sql(sql: &str) -> DbResult<Vec<S>> => {
    let d = SimpleDbDialect::default(); let toks = Tokenizer::new(&d, sql).tokenize_with_location().map_err(|e| syn(e.to_string()))?;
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
struct SimpleDbDialect(MySqlDialect);
macro_rules! impl_dialect {
    (t: $($t:ident)+; c: $($c:ident)+; b: $($b:ident)+; $(fn $m:ident($($a:ident: $ty:ty),*) -> $r:ty;)*) => { impl Dialect for SimpleDbDialect {
        fn parse_prefix(&self, p: &mut Parser) -> Pr<E> {
            g!(r !p.parse_keyword(Kw::BINARY) => self.0.parse_prefix(p));
            let mk = |e| g!(m E::Cast => kind: CastKind::Cast, expr: Box::new(e), data_type: DataType::Binary(None), format: None);
            Some(p.parse_subexpr(self.prec_value(Precedence::MulDivModOp)).map(mk))
        }
        fn parse_infix(&self, p: &mut Parser, e: &E, pr: u8) -> Pr<E> {
            if p.parse_keyword(Kw::MOD) {
                return Some(p.parse_subexpr(pr).map(|r| E::BinaryOp {
                    left: Box::new(e.clone()), op: sqlparser::ast::BinaryOperator::Modulo, right: Box::new(r),
                }));
            }
            self.0.parse_infix(p, e, pr)
        }
        fn get_next_precedence(&self, p: &Parser) -> Pr<u8> {
            if matches!(p.peek_token().token, Tk::Word(ref w) if w.keyword == Kw::MOD) {
                return Some(Ok(self.prec_value(Precedence::MulDivModOp)));
            }
            self.0.get_next_precedence(p)
        }
        $(fn $t(&self) -> bool { true })+
        $(fn $c(&self, c: char) -> bool { self.0.$c(c) })+
        $(fn $b(&self) -> bool { self.0.$b() })+
        $(fn $m(&self, $($a: $ty),*) -> $r { self.0.$m($($a),*) })*
    } };
}
impl_dialect! {
    t: supports_filter_during_aggregation supports_bang_not_operator; c: is_identifier_start is_identifier_part is_delimited_identifier_start;
    b: supports_string_literal_backslash_escape supports_string_literal_concatenation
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
