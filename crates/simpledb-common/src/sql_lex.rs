//! Unified, zero-allocation, UTF-8-safe MySQL-compatible SQL lexer.
//!
//! All tokens carry exact byte spans (`start..end`) into the input `&str` so hot-path
//! consumers (`normalize_oltp_literals`, `try_parse_fast_batch_insert`,
//! `extract_literal_point_template`, `interceptor`, `route_cache`) can inspect slices
//! with zero heap allocation.

use std::borrow::Cow;
use std::ops::Range;

/// Lexer configuration controlling MySQL dialect nuances.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LexConfig {
    /// When `true`, `\` is treated as a literal character inside `'...'` and `"..."` strings
    /// (MySQL `NO_BACKSLASH_ESCAPES` SQL mode). Doubled quotes (`''`, `""`) still escape.
    pub no_backslash_escapes: bool,
    /// When `true`, MySQL conditional comments (`/*!<digits> ... */`) are unwrapped so their
    /// inner tokens are yielded as regular SQL tokens and closing `*/` markers are skipped.
    pub unwrap_conditional_comments: bool,
    /// When `true`, comment tokens (`LineComment`, `BlockComment`) are yielded instead of skipped.
    pub emit_comments: bool,
}

impl LexConfig {
    pub const fn new() -> Self {
        Self {
            no_backslash_escapes: false,
            unwrap_conditional_comments: false,
            emit_comments: false,
        }
    }

    pub const fn with_no_backslash_escapes(mut self, yes: bool) -> Self {
        self.no_backslash_escapes = yes;
        self
    }

    pub const fn with_unwrap_conditional_comments(mut self, yes: bool) -> Self {
        self.unwrap_conditional_comments = yes;
        self
    }

    pub const fn with_emit_comments(mut self, yes: bool) -> Self {
        self.emit_comments = yes;
        self
    }
}

/// SQL operators recognized by [`SqlLexer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Eq,         // =
    Neq,        // != or <>
    Lt,         // <
    Le,         // <=
    Gt,         // >
    Ge,         // >=
    NullSafeEq, // <=>
    Assign,     // :=
    Arrow,      // ->
    Arrow2,     // ->>
    Plus,       // +
    Minus,      // -
    Star,       // *
    Slash,      // /
    Percent,    // %
    Bang,       // !
    Tilde,      // ~
    Amp,        // &
    Amp2,       // &&
    Pipe,       // |
    Pipe2,      // ||
    Caret,      // ^
    Shl,        // <<
    Shr,        // >>
}

/// SQL punctuation recognized by [`SqlLexer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Punct {
    LParen,   // (
    RParen,   // )
    Comma,    // ,
    Semi,     // ;
    Dot,      // .
    Colon,    // :
    At,       // @
    Dollar,   // $
    LBracket, // [
    RBracket, // ]
    LBrace,   // {
    RBrace,   // }
}

/// Token classification emitted by [`SqlLexer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenKind {
    Word,
    Number,
    SingleQuoted { terminated: bool },
    DoubleQuoted { terminated: bool },
    BacktickIdent { terminated: bool },
    Placeholder, // ?
    Op(Op),
    Punct(Punct),
    LineComment,
    BlockComment { terminated: bool },
    /// Any other single UTF-8 scalar (e.g., stray `\`).
    Other,
}

/// A zero-allocation token carrying exact UTF-8 byte offsets `start..end` into the SQL source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Token {
    pub kind: TokenKind,
    pub start: usize,
    pub end: usize,
}

impl Token {
    #[inline]
    pub fn slice<'a>(&self, sql: &'a str) -> &'a str {
        &sql[self.start..self.end]
    }

    #[inline]
    pub fn span(&self) -> Range<usize> {
        self.start..self.end
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.end - self.start
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }

    #[inline]
    pub fn is_word_ci(&self, sql: &str, kw: &str) -> bool {
        self.kind == TokenKind::Word && self.slice(sql).eq_ignore_ascii_case(kw)
    }

    #[inline]
    pub fn is_comment(&self) -> bool {
        matches!(
            self.kind,
            TokenKind::LineComment | TokenKind::BlockComment { .. }
        )
    }
}

/// Length of up to 6 leading ASCII digits (MySQL conditional comment version tag `/*!50003 ... */`).
#[inline]
pub fn conditional_digits_len(bytes: &[u8]) -> usize {
    bytes.iter().take(6).take_while(|c| c.is_ascii_digit()).count()
}

/// If `rest` starts with `/*!`, returns the byte length of `/*!` plus up to 6 version digits.
#[inline]
pub fn conditional_comment_prefix_len(rest: &str) -> Option<usize> {
    let b = rest.as_bytes();
    if b.len() >= 3 && b[0] == b'/' && b[1] == b'*' && b[2] == b'!' {
        Some(3 + conditional_digits_len(&b[3..]))
    } else {
        None
    }
}

/// UTF-8-safe quoted token scanner for `'...'`, `"..."`, or `` `...` `` starting at `start`.
///
/// Backslash escapes apply only to `'` and `"` when `!no_backslash_escapes` (never to backticks).
/// Doubled quotes (`''`, `""`, `` `` ``) always escape. Returns `(end_byte_offset, terminated)`.
#[inline]
pub fn scan_quoted(sql: &str, start: usize, quote: u8, no_backslash_escapes: bool) -> (usize, bool) {
    let b = sql.as_bytes();
    debug_assert!(start < b.len() && b[start] == quote);
    let bs_active = !no_backslash_escapes && quote != b'`';
    let mut i = start + 1;
    while i < b.len() {
        let c = b[i];
        if bs_active && c == b'\\' {
            i += 1;
            if i < b.len() {
                // Advance by full UTF-8 character so `'\中'` never splits a multi-byte scalar!
                let ch_len = if b[i] < 0x80 {
                    1
                } else {
                    sql[i..].chars().next().map_or(1, char::len_utf8)
                };
                i += ch_len;
            }
            continue;
        }
        if c == quote {
            if b.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            }
            return (i + 1, true);
        }
        if c < 0x80 {
            i += 1;
        } else {
            i += sql[i..].chars().next().map_or(1, char::len_utf8);
        }
    }
    (b.len(), false)
}

/// Scan a plain SQL comment (`#...`, `-- ...`, or `/*...*/`) starting at `start`.
/// Does NOT unwrap conditional comments (`/*!...*/` is scanned as a block comment up to `*/`).
/// Returns `Some((end_byte_offset, terminated))` if a comment begins at `start`.
#[inline]
pub fn scan_comment(sql: &str, start: usize) -> Option<(usize, bool)> {
    let b = sql.as_bytes();
    let &first = b.get(start)?;
    match first {
        b'#' => {
            let end = b[start..]
                .iter()
                .position(|&c| c == b'\n')
                .map_or(b.len(), |k| start + k);
            Some((end, true))
        }
        b'-' if b.get(start + 1) == Some(&b'-')
            && b.get(start + 2).is_none_or(|&c| c <= b' ') =>
        {
            let end = b[start..]
                .iter()
                .position(|&c| c == b'\n')
                .map_or(b.len(), |k| start + k);
            Some((end, true))
        }
        b'/' if b.get(start + 1) == Some(&b'*') => {
            if let Some(rel) = b[start + 2..].windows(2).position(|w| w == b"*/") {
                Some((start + 2 + rel + 2, true))
            } else {
                Some((b.len(), false))
            }
        }
        _ => None,
    }
}

/// Advance `pos` past any ASCII whitespace and comments according to `config`.
/// When `config.unwrap_conditional_comments` is `true`, also skips `/*!<digits>` openers and
/// stray `*/` closers.
pub fn skip_ws_and_comments(sql: &str, mut pos: usize, config: LexConfig) -> usize {
    let b = sql.as_bytes();
    while pos < b.len() {
        let c = b[pos];
        if c.is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        if config.unwrap_conditional_comments {
            if c == b'/' && b.get(pos + 1) == Some(&b'*') && b.get(pos + 2) == Some(&b'!') {
                pos += 3 + conditional_digits_len(&b[pos + 3..]);
                continue;
            }
            if c == b'*' && b.get(pos + 1) == Some(&b'/') {
                pos += 2;
                continue;
            }
        }
        if let Some((end, _)) = scan_comment(sql, pos) {
            pos = end;
            continue;
        }
        break;
    }
    pos
}

/// Find the closing `*/` of a conditional comment while skipping quoted string/identifier
/// literals so `/*!80000 SELECT '*/' */ INSERT ...` never truncates early inside a string.
pub fn find_conditional_comment_close(sql: &str, no_backslash_escapes: bool) -> Option<usize> {
    let b = sql.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"' | b'`') => {
                let (end, _) = scan_quoted(sql, i, q, no_backslash_escapes);
                i = end;
            }
            b'*' if b.get(i + 1) == Some(&b'/') => return Some(i),
            c if c < 0x80 => i += 1,
            _ => i += sql[i..].chars().next().map_or(1, char::len_utf8),
        }
    }
    None
}

/// Strip leading whitespace, plain SQL comments (`-- ...`, `# ...`, `/* ... */`), and unwrap
/// leading MySQL conditional comments (`/*!<digits> ... */`) in a quote-aware manner.
/// Returns `Cow::Borrowed` in the common zero-allocation case and `Cow::Owned` only when a
/// partial leading conditional comment is followed by trailing SQL tokens (e.g.
/// `/*!40101 COMMIT */ AND CHAIN`).
pub fn strip_leading_comments(sql: &str, no_backslash_escapes: bool) -> Cow<'_, str> {
    fn skip_plain(s: &str) -> &str {
        let mut p = 0usize;
        let b = s.as_bytes();
        while p < b.len() {
            if b[p].is_ascii_whitespace() {
                p += 1;
                continue;
            }
            if b[p] == b'/' && b.get(p + 1) == Some(&b'*') && b.get(p + 2) == Some(&b'!') {
                break;
            }
            if let Some((end, _)) = scan_comment(s, p) {
                p = end;
                continue;
            }
            break;
        }
        &s[p..]
    }

    let mut s = skip_plain(sql);
    if !s.starts_with("/*!") {
        return Cow::Borrowed(s);
    }
    loop {
        s = skip_plain(s);
        let Some(after_open) = s.strip_prefix("/*!") else {
            return Cow::Borrowed(s);
        };
        let Some(close_rel) = find_conditional_comment_close(after_open, no_backslash_escapes)
        else {
            let d = conditional_digits_len(after_open.as_bytes());
            return Cow::Borrowed(after_open[d..].trim_ascii_start());
        };
        let inner = &after_open[..close_rel];
        let rest = &after_open[close_rel + 2..];
        let d = conditional_digits_len(inner.as_bytes());
        let body = inner[d..].trim();
        let tail = rest.trim_ascii_start();
        if tail.is_empty() || tail == ";" {
            s = body;
            continue;
        }
        let mut combined = String::with_capacity(body.len() + 1 + tail.len());
        combined.push_str(body);
        combined.push(' ');
        combined.push_str(tail);
        return Cow::Owned(combined);
    }
}

/// Check whether `s` is a single properly closed quoted token whose quote byte is in `quotes`.
pub fn is_single_quoted_token(s: &str, quotes: &[u8], no_backslash_escapes: bool) -> bool {
    let b = s.as_bytes();
    if b.len() < 2 || !quotes.contains(&b[0]) || b[0] != b[b.len() - 1] {
        return false;
    }
    let (end, terminated) = scan_quoted(s, 0, b[0], no_backslash_escapes);
    terminated && end == b.len()
}

/// Unquote a single-quoted string token (`'...'`), returning `Cow::Borrowed` when there are no
/// escape sequences. Returns `None` if `raw` is not a valid terminated single-quoted token.
pub fn unquote_single<'a>(raw: &'a str, no_backslash_escapes: bool) -> Option<Cow<'a, str>> {
    unquote_quoted_slice(raw, b'\'', no_backslash_escapes)
}

/// Unquote a double-quoted string/identifier token (`"..."`), returning `Cow::Borrowed` when there
/// are no escape sequences. Returns `None` if `raw` is not a valid terminated double-quoted token.
pub fn unquote_double<'a>(raw: &'a str, no_backslash_escapes: bool) -> Option<Cow<'a, str>> {
    unquote_quoted_slice(raw, b'"', no_backslash_escapes)
}

/// Unquote a backtick-quoted identifier token (`` `...` ``), unescaping `` `` `` -> `` ` ``.
/// Returns `Cow::Borrowed` when there are no doubled backticks.
pub fn unquote_backtick<'a>(raw: &'a str) -> Option<Cow<'a, str>> {
    unquote_quoted_slice(raw, b'`', true)
}

/// Unquote an identifier token (backtick-quoted, double-quoted, or bare word).
pub fn unquote_ident<'a>(raw: &'a str) -> Option<Cow<'a, str>> {
    let b = raw.as_bytes();
    if b.is_empty() {
        return None;
    }
    match b[0] {
        b'`' => unquote_backtick(raw),
        b'"' => unquote_double(raw, true),
        _ => Some(Cow::Borrowed(raw)),
    }
}

fn unquote_quoted_slice<'a>(
    raw: &'a str,
    quote: u8,
    no_backslash_escapes: bool,
) -> Option<Cow<'a, str>> {
    let b = raw.as_bytes();
    if b.len() < 2 || b[0] != quote || b[b.len() - 1] != quote {
        return None;
    }
    let (end, terminated) = scan_quoted(raw, 0, quote, no_backslash_escapes);
    if !terminated || end != b.len() {
        return None;
    }
    let inner = &raw[1..raw.len() - 1];
    let bs_active = !no_backslash_escapes && quote != b'`';
    let q_ch = quote as char;
    let has_esc = inner.bytes().any(|c| c == quote || (bs_active && c == b'\\'));
    if !has_esc {
        return Some(Cow::Borrowed(inner));
    }
    let mut out = String::with_capacity(inner.len());
    let mut cs = inner.chars();
    while let Some(c) = cs.next() {
        if bs_active && c == '\\' {
            match cs.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('0') => out.push('\0'),
                Some('b') => out.push('\x08'),
                Some('Z') => out.push('\x1A'),
                Some(other) => out.push(other),
                None => return None,
            }
        } else if c == q_ch && cs.as_str().starts_with(q_ch) {
            out.push(q_ch);
            cs.next();
        } else {
            out.push(c);
        }
    }
    Some(Cow::Owned(out))
}

/// Count `?` placeholders in SQL outside quotes and plain comments (unwrapping conditional comments).
pub fn count_placeholders(sql: &str, no_backslash_escapes: bool) -> usize {
    let cfg = LexConfig {
        no_backslash_escapes,
        unwrap_conditional_comments: true,
        emit_comments: false,
    };
    SqlLexer::with_config(sql, cfg)
        .filter(|t| t.kind == TokenKind::Placeholder)
        .count()
}

/// Zero-allocation, UTF-8-safe pull lexer over a SQL string slice.
#[derive(Clone, Copy, Debug)]
pub struct SqlLexer<'a> {
    sql: &'a str,
    pos: usize,
    config: LexConfig,
    cond_depth: u16,
    had_unterminated_comment: bool,
}

impl<'a> SqlLexer<'a> {
    #[inline]
    pub fn new(sql: &'a str) -> Self {
        Self::with_config(sql, LexConfig::default())
    }

    #[inline]
    pub fn with_config(sql: &'a str, config: LexConfig) -> Self {
        Self {
            sql,
            pos: 0,
            config,
            cond_depth: 0,
            had_unterminated_comment: false,
        }
    }

    #[inline]
    pub fn from_offset(sql: &'a str, pos: usize, config: LexConfig) -> Self {
        debug_assert!(sql.is_char_boundary(pos));
        Self {
            sql,
            pos,
            config,
            cond_depth: 0,
            had_unterminated_comment: false,
        }
    }

    #[inline]
    pub fn source(&self) -> &'a str {
        self.sql
    }

    #[inline]
    pub fn pos(&self) -> usize {
        self.pos
    }

    #[inline]
    pub fn remaining(&self) -> &'a str {
        &self.sql[self.pos..]
    }

    #[inline]
    pub fn config(&self) -> LexConfig {
        self.config
    }

    #[inline]
    pub fn had_unterminated_comment(&self) -> bool {
        self.had_unterminated_comment
    }

    /// Zero-allocation 1-token lookahead.
    #[inline]
    pub fn peek(&self) -> Option<Token> {
        let mut copy = *self;
        copy.next_token()
    }

    /// Zero-allocation 2-token lookahead.
    #[inline]
    pub fn peek2(&self) -> (Option<Token>, Option<Token>) {
        let mut copy = *self;
        let t1 = copy.next_token();
        let t2 = copy.next_token();
        (t1, t2)
    }

    /// Advance and return the next token, or `None` at EOF.
    pub fn next_token(&mut self) -> Option<Token> {
        let b = self.sql.as_bytes();
        let len = b.len();

        loop {
            while self.pos < len && b[self.pos].is_ascii_whitespace() {
                self.pos += 1;
            }
            if self.pos >= len {
                return None;
            }
            let start = self.pos;
            let c = b[start];

            // Conditional comment closer `*/` when unwrapping conditional comments.
            if self.config.unwrap_conditional_comments
                && c == b'*'
                && b.get(start + 1) == Some(&b'/')
            {
                self.cond_depth = self.cond_depth.saturating_sub(1);
                self.pos = start + 2;
                continue;
            }

            // Block comments & conditional comments (`/* ... */`, `/*!<digits> ... */`).
            if c == b'/' && b.get(start + 1) == Some(&b'*') {
                if self.config.unwrap_conditional_comments && b.get(start + 2) == Some(&b'!') {
                    let d = conditional_digits_len(&b[start + 3..]);
                    self.cond_depth = self.cond_depth.saturating_add(1);
                    self.pos = start + 3 + d;
                    continue;
                }
                let (end, terminated) = scan_comment(self.sql, start).unwrap();
                self.pos = end;
                if !terminated {
                    self.had_unterminated_comment = true;
                }
                if self.config.emit_comments {
                    return Some(Token {
                        kind: TokenKind::BlockComment { terminated },
                        start,
                        end,
                    });
                }
                continue;
            }

            // Line comments: `# ...` and `-- <ws|ctrl|eof> ...`
            if c == b'#'
                || (c == b'-'
                    && b.get(start + 1) == Some(&b'-')
                    && b.get(start + 2).is_none_or(|&x| x <= b' '))
            {
                let (end, _) = scan_comment(self.sql, start).unwrap();
                self.pos = end;
                if self.config.emit_comments {
                    return Some(Token {
                        kind: TokenKind::LineComment,
                        start,
                        end,
                    });
                }
                continue;
            }

            // Quoted strings & backtick identifiers.
            if matches!(c, b'\'' | b'"' | b'`') {
                let (end, terminated) =
                    scan_quoted(self.sql, start, c, self.config.no_backslash_escapes);
                self.pos = end;
                let kind = match c {
                    b'\'' => TokenKind::SingleQuoted { terminated },
                    b'"' => TokenKind::DoubleQuoted { terminated },
                    _ => TokenKind::BacktickIdent { terminated },
                };
                return Some(Token { kind, start, end });
            }

            // Numbers: hex `0x...`, integer `123`, decimal `12.34` or `.5`, scientific `1e-5`.
            if c.is_ascii_digit()
                || (c == b'.' && b.get(start + 1).is_some_and(u8::is_ascii_digit))
            {
                let end = scan_number(b, start);
                self.pos = end;
                return Some(Token {
                    kind: TokenKind::Number,
                    start,
                    end,
                });
            }

            // Words / unquoted identifiers (ASCII `[A-Za-z_][A-Za-z0-9_]*` or UTF-8 non-ASCII).
            if c.is_ascii_alphabetic() || c == b'_' || c >= 0x80 {
                let end = scan_word(self.sql, start);
                self.pos = end;
                return Some(Token {
                    kind: TokenKind::Word,
                    start,
                    end,
                });
            }

            // Placeholder `?`
            if c == b'?' {
                self.pos = start + 1;
                return Some(Token {
                    kind: TokenKind::Placeholder,
                    start,
                    end: start + 1,
                });
            }

            // Multi-char & single-char operators and punctuation.
            let next1 = b.get(start + 1).copied();
            let next2 = b.get(start + 2).copied();
            let (kind, width) = match (c, next1, next2) {
                (b'<', Some(b'='), Some(b'>')) => (TokenKind::Op(Op::NullSafeEq), 3),
                (b'-', Some(b'>'), Some(b'>')) => (TokenKind::Op(Op::Arrow2), 3),
                (b'-', Some(b'>'), _) => (TokenKind::Op(Op::Arrow), 2),
                (b'!', Some(b'='), _) => (TokenKind::Op(Op::Neq), 2),
                (b'<', Some(b'>'), _) => (TokenKind::Op(Op::Neq), 2),
                (b'<', Some(b'='), _) => (TokenKind::Op(Op::Le), 2),
                (b'>', Some(b'='), _) => (TokenKind::Op(Op::Ge), 2),
                (b'<', Some(b'<'), _) => (TokenKind::Op(Op::Shl), 2),
                (b'>', Some(b'>'), _) => (TokenKind::Op(Op::Shr), 2),
                (b':', Some(b'='), _) => (TokenKind::Op(Op::Assign), 2),
                (b'&', Some(b'&'), _) => (TokenKind::Op(Op::Amp2), 2),
                (b'|', Some(b'|'), _) => (TokenKind::Op(Op::Pipe2), 2),
                (b'=', _, _) => (TokenKind::Op(Op::Eq), 1),
                (b'<', _, _) => (TokenKind::Op(Op::Lt), 1),
                (b'>', _, _) => (TokenKind::Op(Op::Gt), 1),
                (b'+', _, _) => (TokenKind::Op(Op::Plus), 1),
                (b'-', _, _) => (TokenKind::Op(Op::Minus), 1),
                (b'*', _, _) => (TokenKind::Op(Op::Star), 1),
                (b'/', _, _) => (TokenKind::Op(Op::Slash), 1),
                (b'%', _, _) => (TokenKind::Op(Op::Percent), 1),
                (b'!', _, _) => (TokenKind::Op(Op::Bang), 1),
                (b'~', _, _) => (TokenKind::Op(Op::Tilde), 1),
                (b'&', _, _) => (TokenKind::Op(Op::Amp), 1),
                (b'|', _, _) => (TokenKind::Op(Op::Pipe), 1),
                (b'^', _, _) => (TokenKind::Op(Op::Caret), 1),
                (b'(', _, _) => (TokenKind::Punct(Punct::LParen), 1),
                (b')', _, _) => (TokenKind::Punct(Punct::RParen), 1),
                (b',', _, _) => (TokenKind::Punct(Punct::Comma), 1),
                (b';', _, _) => (TokenKind::Punct(Punct::Semi), 1),
                (b'.', _, _) => (TokenKind::Punct(Punct::Dot), 1),
                (b':', _, _) => (TokenKind::Punct(Punct::Colon), 1),
                (b'@', _, _) => (TokenKind::Punct(Punct::At), 1),
                (b'$', _, _) => (TokenKind::Punct(Punct::Dollar), 1),
                (b'[', _, _) => (TokenKind::Punct(Punct::LBracket), 1),
                (b']', _, _) => (TokenKind::Punct(Punct::RBracket), 1),
                (b'{', _, _) => (TokenKind::Punct(Punct::LBrace), 1),
                (b'}', _, _) => (TokenKind::Punct(Punct::RBrace), 1),
                _ => {
                    let w = self.sql[start..].chars().next().map_or(1, char::len_utf8);
                    (TokenKind::Other, w)
                }
            };
            self.pos = start + width;
            return Some(Token {
                kind,
                start,
                end: self.pos,
            });
        }
    }
}

impl Iterator for SqlLexer<'_> {
    type Item = Token;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.next_token()
    }
}

#[inline]
fn scan_number(b: &[u8], start: usize) -> usize {
    let len = b.len();
    let mut i = start;
    // Hex literal `0x...` / `0X...`
    if b[i] == b'0'
        && matches!(b.get(i + 1), Some(b'x' | b'X'))
        && b.get(i + 2).is_some_and(u8::is_ascii_hexdigit)
    {
        i += 3;
        while i < len && b[i].is_ascii_hexdigit() {
            i += 1;
        }
        return i;
    }
    if b[i] == b'.' {
        i += 1;
        while i < len && b[i].is_ascii_digit() {
            i += 1;
        }
    } else {
        while i < len && b[i].is_ascii_digit() {
            i += 1;
        }
        if i + 1 < len && b[i] == b'.' && b[i + 1].is_ascii_digit() {
            i += 2;
            while i < len && b[i].is_ascii_digit() {
                i += 1;
            }
        }
    }
    // Optional scientific exponent `(e|E)[+-]?[0-9]+`
    if i < len && matches!(b[i], b'e' | b'E') {
        let mut j = i + 1;
        if j < len && matches!(b[j], b'+' | b'-') {
            j += 1;
        }
        if j < len && b[j].is_ascii_digit() {
            j += 1;
            while j < len && b[j].is_ascii_digit() {
                j += 1;
            }
            i = j;
        }
    }
    i
}

#[inline]
fn scan_word(sql: &str, start: usize) -> usize {
    let b = sql.as_bytes();
    let len = b.len();
    let mut i = start;
    while i < len {
        let c = b[i];
        if c < 0x80 {
            if c.is_ascii_alphanumeric() || c == b'_' {
                i += 1;
            } else {
                break;
            }
        } else {
            let ch = sql[i..].chars().next().unwrap();
            // Treat non-ASCII Unicode letters/digits/marks as identifier characters; stop at
            // non-ASCII whitespace or punctuation.
            if ch.is_whitespace() {
                break;
            }
            i += ch.len_utf8();
        }
    }
    i
}

#[cfg(test)]
mod tests {
    use super::*;

    fn toks(sql: &str, cfg: LexConfig) -> Vec<(TokenKind, &str)> {
        SqlLexer::with_config(sql, cfg)
            .map(|t| (t.kind, t.slice(sql)))
            .collect()
    }

    #[test]
    fn tokenizes_basic_oltp_operators_and_punctuation() {
        let sql = "SELECT `u`.`id`, doc->>'$.a', @x := 1 FROM users u WHERE id >= ? AND v != 2 <> 3 <=> NULL;";
        let out = toks(sql, LexConfig::default());
        assert_eq!(
            out,
            vec![
                (TokenKind::Word, "SELECT"),
                (TokenKind::BacktickIdent { terminated: true }, "`u`"),
                (TokenKind::Punct(Punct::Dot), "."),
                (TokenKind::BacktickIdent { terminated: true }, "`id`"),
                (TokenKind::Punct(Punct::Comma), ","),
                (TokenKind::Word, "doc"),
                (TokenKind::Op(Op::Arrow2), "->>"),
                (TokenKind::SingleQuoted { terminated: true }, "'$.a'"),
                (TokenKind::Punct(Punct::Comma), ","),
                (TokenKind::Punct(Punct::At), "@"),
                (TokenKind::Word, "x"),
                (TokenKind::Op(Op::Assign), ":="),
                (TokenKind::Number, "1"),
                (TokenKind::Word, "FROM"),
                (TokenKind::Word, "users"),
                (TokenKind::Word, "u"),
                (TokenKind::Word, "WHERE"),
                (TokenKind::Word, "id"),
                (TokenKind::Op(Op::Ge), ">="),
                (TokenKind::Placeholder, "?"),
                (TokenKind::Word, "AND"),
                (TokenKind::Word, "v"),
                (TokenKind::Op(Op::Neq), "!="),
                (TokenKind::Number, "2"),
                (TokenKind::Op(Op::Neq), "<>"),
                (TokenKind::Number, "3"),
                (TokenKind::Op(Op::NullSafeEq), "<=>"),
                (TokenKind::Word, "NULL"),
                (TokenKind::Punct(Punct::Semi), ";"),
            ]
        );
    }

    #[test]
    fn handles_utf8_multibyte_chars_and_backslash_before_multibyte() {
        // Multi-byte identifiers, string literals, and `\'` / `\中` escapes must never slice mid-char.
        let sql = "SELECT 价格, '中文\\中''测试🚀', `表``名` FROM 订单 WHERE 名称 = 'café'";
        let out = toks(sql, LexConfig::default());
        assert_eq!(
            out,
            vec![
                (TokenKind::Word, "SELECT"),
                (TokenKind::Word, "价格"),
                (TokenKind::Punct(Punct::Comma), ","),
                (
                    TokenKind::SingleQuoted { terminated: true },
                    "'中文\\中''测试🚀'"
                ),
                (TokenKind::Punct(Punct::Comma), ","),
                (TokenKind::BacktickIdent { terminated: true }, "`表``名`"),
                (TokenKind::Word, "FROM"),
                (TokenKind::Word, "订单"),
                (TokenKind::Word, "WHERE"),
                (TokenKind::Word, "名称"),
                (TokenKind::Op(Op::Eq), "="),
                (TokenKind::SingleQuoted { terminated: true }, "'café'"),
            ]
        );
        assert_eq!(
            unquote_single("'中文\\中''测试🚀'", false).as_deref(),
            Some("中文中'测试🚀")
        );
        assert_eq!(unquote_backtick("`表``名`").as_deref(), Some("表`名"));
    }

    #[test]
    fn honors_no_backslash_escapes_mode() {
        // With standard backslash escapes, `'a\'b'` is one string containing `a'b`.
        let sql = r"SELECT 'a\'b', 'c\\', ? FROM t";
        let std_toks = toks(sql, LexConfig::default());
        assert_eq!(
            std_toks,
            vec![
                (TokenKind::Word, "SELECT"),
                (TokenKind::SingleQuoted { terminated: true }, r"'a\'b'"),
                (TokenKind::Punct(Punct::Comma), ","),
                (TokenKind::SingleQuoted { terminated: true }, r"'c\\'"),
                (TokenKind::Punct(Punct::Comma), ","),
                (TokenKind::Placeholder, "?"),
                (TokenKind::Word, "FROM"),
                (TokenKind::Word, "t"),
            ]
        );

        // With NO_BACKSLASH_ESCAPES, `'c\'` terminates at the second `'`, so `?` is outside!
        let sql2 = r"SELECT 'c\', ? FROM t";
        assert_eq!(count_placeholders(sql2, false), 0);
        assert_eq!(count_placeholders(sql2, true), 1);

        let nbs_toks = toks(sql2, LexConfig::new().with_no_backslash_escapes(true));
        assert_eq!(
            nbs_toks,
            vec![
                (TokenKind::Word, "SELECT"),
                (TokenKind::SingleQuoted { terminated: true }, r"'c\'"),
                (TokenKind::Punct(Punct::Comma), ","),
                (TokenKind::Placeholder, "?"),
                (TokenKind::Word, "FROM"),
                (TokenKind::Word, "t"),
            ]
        );
        assert_eq!(unquote_single(r"'c\'", true).as_deref(), Some(r"c\"));
    }

    #[test]
    fn handles_comments_sqlcommenter_and_conditional_comments() {
        let sc = "/*traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'*/ -- lead\n# hash\nSELECT /* inline */ id FROM t WHERE id = 1";
        let out = toks(sc, LexConfig::default());
        assert_eq!(
            out.iter().map(|(_, s)| *s).collect::<Vec<_>>(),
            vec!["SELECT", "id", "FROM", "t", "WHERE", "id", "=", "1"]
        );

        // Conditional comments: skipped when unwrap=false, unwrapped when unwrap=true.
        let cc = "/*!50003 SELECT */ /*+ MAX_EXECUTION_TIME(100) */ '*/' /*!80000 FROM t */";
        let skipped = toks(cc, LexConfig::default());
        assert_eq!(
            skipped,
            vec![(TokenKind::SingleQuoted { terminated: true }, "'*/'")]
        );

        let unwrapped = toks(cc, LexConfig::new().with_unwrap_conditional_comments(true));
        assert_eq!(
            unwrapped,
            vec![
                (TokenKind::Word, "SELECT"),
                (TokenKind::SingleQuoted { terminated: true }, "'*/'"),
                (TokenKind::Word, "FROM"),
                (TokenKind::Word, "t"),
            ]
        );

        // Quote-aware conditional comment containing `*/` inside single quotes.
        let trick = "/*!80000 SELECT '*/' */ INSERT INTO t VALUES (1)";
        assert_eq!(
            strip_leading_comments(trick, false),
            "SELECT '*/' INSERT INTO t VALUES (1)"
        );
        assert_eq!(
            strip_leading_comments("/* plain */ /*!40101 COMMIT */ AND CHAIN", false),
            "COMMIT AND CHAIN"
        );
    }

    #[test]
    fn handles_unterminated_and_mysql_comment_edge_cases() {
        // Unterminated block comment sets flag and emits BlockComment { terminated: false }.
        let mut lex = SqlLexer::with_config(
            "SELECT /* unclosed",
            LexConfig::new().with_emit_comments(true),
        );
        assert_eq!(lex.next_token().unwrap().kind, TokenKind::Word);
        assert_eq!(
            lex.next_token().unwrap().kind,
            TokenKind::BlockComment { terminated: false }
        );
        assert!(lex.had_unterminated_comment());
        assert!(lex.next_token().is_none());

        // MySQL block comments do NOT nest: first `*/` closes the comment.
        let nested = "/* outer /* inner */ SELECT 1";
        assert_eq!(
            toks(nested, LexConfig::default()),
            vec![(TokenKind::Word, "SELECT"), (TokenKind::Number, "1")]
        );

        // `--` without following whitespace/control is two Minus operators, NOT a comment!
        let expr = "SELECT 1--2";
        assert_eq!(
            toks(expr, LexConfig::default()),
            vec![
                (TokenKind::Word, "SELECT"),
                (TokenKind::Number, "1"),
                (TokenKind::Op(Op::Minus), "-"),
                (TokenKind::Op(Op::Minus), "-"),
                (TokenKind::Number, "2"),
            ]
        );

        // Unterminated quotes report `terminated: false`.
        let uq = toks("SELECT 'abc", LexConfig::default());
        assert_eq!(
            uq,
            vec![
                (TokenKind::Word, "SELECT"),
                (TokenKind::SingleQuoted { terminated: false }, "'abc"),
            ]
        );
    }

    #[test]
    fn tokenizes_numbers_variants_cleanly() {
        let sql = "0 42 12.5 .25 1e5 1.5e-3 0xFF 12.a";
        let out = toks(sql, LexConfig::default());
        assert_eq!(
            out,
            vec![
                (TokenKind::Number, "0"),
                (TokenKind::Number, "42"),
                (TokenKind::Number, "12.5"),
                (TokenKind::Number, ".25"),
                (TokenKind::Number, "1e5"),
                (TokenKind::Number, "1.5e-3"),
                (TokenKind::Number, "0xFF"),
                (TokenKind::Number, "12"),
                (TokenKind::Punct(Punct::Dot), "."),
                (TokenKind::Word, "a"),
            ]
        );
    }
}
