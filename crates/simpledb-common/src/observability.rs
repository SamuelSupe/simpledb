//! Zero-dependency observability primitives shared across server, router, storage, and MySQL proxy:
//! - Lock-free fixed-bucket Prometheus `LatencyHistogram`
//! - Spec-compliant Prometheus text exposition `PromWriter` (`# HELP`, `# TYPE`, label escaping)
//! - W3C `traceparent` + `sqlcommenter` parsing/formatting
//! - Fast single-pass SQL digest normalization (strips literals to protect PII and bound cardinality)

use crate::{fnv1a_64, splitmix64};
use std::cell::Cell;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use uuid::Uuid;

/// Default SQL / HTTP latency bucket upper bounds in microseconds (0.5ms .. 30s).
pub const SQL_LATENCY_BUCKETS_US: &[u64] = &[
    500,
    1_000,
    2_500,
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    30_000_000,
];

/// Default storage / consensus / RPC latency bucket upper bounds in microseconds (0.1ms .. 5s).
pub const STORAGE_LATENCY_BUCKETS_US: &[u64] = &[
    100,
    500,
    1_000,
    2_500,
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    5_000_000,
];

/// Snapshot of a fixed-bucket latency histogram.
#[derive(Debug, Clone)]
pub struct HistogramSnapshot {
    pub bounds_us: &'static [u64],
    /// Cumulative bucket counts aligned with `bounds_us` (length == `bounds_us.len()`).
    pub cumulative_buckets: Vec<u64>,
    pub count: u64,
    pub sum_us: u64,
}

impl HistogramSnapshot {
    /// Approximate quantile (`0.0..=1.0`) in microseconds using linear bucket interpolation.
    pub fn quantile_us(&self, q: f64) -> f64 {
        if self.count == 0 || self.bounds_us.is_empty() {
            return 0.0;
        }
        let target = (q.clamp(0.0, 1.0) * self.count as f64).ceil().max(1.0) as u64;
        let mut prev_bound = 0u64;
        let mut prev_count = 0u64;
        for (&bound, &cum) in self.bounds_us.iter().zip(&self.cumulative_buckets) {
            if cum >= target {
                let in_bucket = cum.saturating_sub(prev_count);
                if in_bucket == 0 {
                    return bound as f64;
                }
                let frac = (target.saturating_sub(prev_count)) as f64 / in_bucket as f64;
                return prev_bound as f64 + frac * (bound.saturating_sub(prev_bound)) as f64;
            }
            prev_bound = bound;
            prev_count = cum;
        }
        *self.bounds_us.last().unwrap_or(&0) as f64
    }
}

/// Lock-free, zero-allocation fixed-bucket histogram storing counts per bucket + total sum/count.
///
/// Recording is `O(log B)` / `O(B)` over a tiny static slice (`<= 16` elements) with a single
/// `Relaxed` atomic increment per bucket (exact bucket only; cumulative sums are computed on scrape).
pub struct LatencyHistogram {
    bounds_us: &'static [u64],
    buckets: Box<[AtomicU64]>,
    overflow: AtomicU64,
    count: AtomicU64,
    sum_us: AtomicU64,
}

impl std::fmt::Debug for LatencyHistogram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LatencyHistogram")
            .field("count", &self.count.load(Relaxed))
            .field("sum_us", &self.sum_us.load(Relaxed))
            .finish()
    }
}

impl LatencyHistogram {
    pub fn new(bounds_us: &'static [u64]) -> Self {
        let buckets = (0..bounds_us.len())
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            bounds_us,
            buckets,
            overflow: AtomicU64::new(0),
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
        }
    }

    pub fn new_sql() -> Self {
        Self::new(SQL_LATENCY_BUCKETS_US)
    }

    pub fn new_storage() -> Self {
        Self::new(STORAGE_LATENCY_BUCKETS_US)
    }

    #[inline]
    pub fn observe_us(&self, us: u64) {
        self.count.fetch_add(1, Relaxed);
        self.sum_us.fetch_add(us, Relaxed);
        // Linear scan over <= 16 u64s in L1 cache is branch-predictor friendly and faster than bsearch.
        for (i, &bound) in self.bounds_us.iter().enumerate() {
            if us <= bound {
                self.buckets[i].fetch_add(1, Relaxed);
                return;
            }
        }
        self.overflow.fetch_add(1, Relaxed);
    }

    #[inline]
    pub fn count(&self) -> u64 {
        self.count.load(Relaxed)
    }

    #[inline]
    pub fn sum_us(&self) -> u64 {
        self.sum_us.load(Relaxed)
    }

    pub fn snapshot(&self) -> HistogramSnapshot {
        let mut cum = 0u64;
        let mut cumulative_buckets = Vec::with_capacity(self.buckets.len());
        for b in &self.buckets {
            cum = cum.saturating_add(b.load(Relaxed));
            cumulative_buckets.push(cum);
        }
        let overflow = self.overflow.load(Relaxed);
        let total_from_buckets = cum.saturating_add(overflow);
        let count = self.count.load(Relaxed).max(total_from_buckets);
        HistogramSnapshot {
            bounds_us: self.bounds_us,
            cumulative_buckets,
            count,
            sum_us: self.sum_us.load(Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricType {
    Counter,
    Gauge,
    Histogram,
}

impl MetricType {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

struct MetricFamily {
    name: &'static str,
    kind: MetricType,
    help: String,
    samples: String,
}

/// Prometheus text exposition writer guaranteeing strict spec compliance:
/// - `# HELP` and `# TYPE` emitted exactly once per metric family
/// - All samples belonging to the same metric family grouped contiguously (never interleaved)
/// - Deterministic insertion order of families and proper label/help escaping
pub struct PromWriter {
    families: Vec<MetricFamily>,
    index: HashMap<&'static str, usize>,
    capacity_hint: usize,
}

impl PromWriter {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            families: Vec::with_capacity(64),
            index: HashMap::with_capacity(64),
            capacity_hint: cap,
        }
    }

    pub fn finish(self) -> String {
        let total: usize = self
            .families
            .iter()
            .map(|f| f.name.len() * 2 + f.help.len() + f.samples.len() + 32)
            .sum();
        let mut out = String::with_capacity(total.max(self.capacity_hint));
        for f in self.families {
            if f.samples.is_empty() {
                continue;
            }
            let _ = writeln!(out, "# HELP {} {}", f.name, f.help);
            let _ = writeln!(out, "# TYPE {} {}", f.name, f.kind.as_str());
            out.push_str(&f.samples);
        }
        out
    }

    fn family_samples(&mut self, name: &'static str, kind: MetricType, help: &str) -> &mut String {
        if let Some(&idx) = self.index.get(name) {
            return &mut self.families[idx].samples;
        }
        let idx = self.families.len();
        self.index.insert(name, idx);
        self.families.push(MetricFamily {
            name,
            kind,
            help: escape_help(help),
            samples: String::with_capacity(128),
        });
        &mut self.families[idx].samples
    }

    fn write_labels(dst: &mut String, labels: &[(&str, &str)], extra: Option<(&str, &str)>) {
        if labels.is_empty() && extra.is_none() {
            return;
        }
        dst.push('{');
        let mut first = true;
        for &(k, v) in labels {
            if !first {
                dst.push(',');
            }
            first = false;
            dst.push_str(k);
            dst.push_str("=\"");
            push_escaped_label(dst, v);
            dst.push('"');
        }
        if let Some((ek, ev)) = extra {
            if !first {
                dst.push(',');
            }
            dst.push_str(ek);
            dst.push_str("=\"");
            push_escaped_label(dst, ev);
            dst.push('"');
        }
        dst.push('}');
    }

    pub fn write_u64(
        &mut self,
        name: &'static str,
        kind: MetricType,
        help: &str,
        labels: &[(&str, &str)],
        val: u64,
    ) {
        let dst = self.family_samples(name, kind, help);
        dst.push_str(name);
        Self::write_labels(dst, labels, None);
        let _ = writeln!(dst, " {val}");
    }

    pub fn write_f64(
        &mut self,
        name: &'static str,
        kind: MetricType,
        help: &str,
        labels: &[(&str, &str)],
        val: f64,
    ) {
        let dst = self.family_samples(name, kind, help);
        dst.push_str(name);
        Self::write_labels(dst, labels, None);
        if val.is_finite() {
            let _ = writeln!(dst, " {val:.6}");
        } else {
            let _ = writeln!(dst, " 0");
        }
    }

    pub fn write_histogram(
        &mut self,
        name: &'static str,
        help: &str,
        labels: &[(&str, &str)],
        snap: &HistogramSnapshot,
    ) {
        let dst = self.family_samples(name, MetricType::Histogram, help);
        for (&bound_us, &cum) in snap.bounds_us.iter().zip(&snap.cumulative_buckets) {
            let le = format_seconds_bound(bound_us);
            dst.push_str(name);
            dst.push_str("_bucket");
            Self::write_labels(dst, labels, Some(("le", &le)));
            let _ = writeln!(dst, " {cum}");
        }
        dst.push_str(name);
        dst.push_str("_bucket");
        Self::write_labels(dst, labels, Some(("le", "+Inf")));
        let _ = writeln!(dst, " {}", snap.count);

        dst.push_str(name);
        dst.push_str("_sum");
        Self::write_labels(dst, labels, None);
        let _ = writeln!(dst, " {:.6}", snap.sum_us as f64 / 1_000_000.0);

        dst.push_str(name);
        dst.push_str("_count");
        Self::write_labels(dst, labels, None);
        let _ = writeln!(dst, " {}", snap.count);
    }
}

fn format_seconds_bound(us: u64) -> String {
    if us.is_multiple_of(1_000_000) {
        return format!("{}", us / 1_000_000);
    }
    let s = format!("{:.6}", us as f64 / 1_000_000.0);
    s.trim_end_matches('0').trim_end_matches('.').to_string()
}

fn escape_help(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

pub fn push_escaped_label(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => {}
            other => out.push(other),
        }
    }
}

// ============================================================================
// W3C traceparent & sqlcommenter utilities
// ============================================================================

pub const HDR_TRACEPARENT: &str = "traceparent";
pub const HDR_TRACE_ID: &str = "x-db-trace-id";
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

thread_local! {
    static OBS_TRACE_RNG: Cell<u64> = Cell::new({
        let r = Uuid::new_v4().as_u128();
        let s = (r as u64) ^ ((r >> 64) as u64);
        if s == 0 { 0x9e3779b97f4a7c15 } else { s }
    });
}

#[inline]
pub fn next_trace_rand_u64() -> u64 {
    OBS_TRACE_RNG.with(|c| {
        let mut s = c.get();
        let v = splitmix64(&mut s);
        c.set(s);
        v
    })
}

#[inline]
fn write_hex_u64(v: u64, dst: &mut [u8]) {
    for (i, &b) in v.to_be_bytes().iter().enumerate() {
        dst[i * 2] = HEX_LOWER[(b >> 4) as usize];
        dst[i * 2 + 1] = HEX_LOWER[(b & 0x0f) as usize];
    }
}

#[inline]
pub fn new_trace_id_bytes() -> [u8; 32] {
    let hi = next_trace_rand_u64();
    let lo = next_trace_rand_u64();
    let mut out = [0u8; 32];
    write_hex_u64(hi, &mut out[..16]);
    write_hex_u64(if hi == 0 && lo == 0 { 1 } else { lo }, &mut out[16..]);
    out
}

#[inline]
pub fn new_span_id_bytes() -> [u8; 16] {
    let mut out = [0u8; 16];
    write_hex_u64(next_trace_rand_u64().max(1), &mut out);
    out
}

#[inline]
pub fn format_traceparent_bytes(trace_id: &[u8; 32], span_id: &[u8; 16], sampled: bool) -> [u8; 55] {
    let mut b = [0u8; 55];
    b[..3].copy_from_slice(b"00-");
    b[3..35].copy_from_slice(trace_id);
    b[35] = b'-';
    b[36..52].copy_from_slice(span_id);
    b[52..54].copy_from_slice(b"-0");
    b[54] = if sampled { b'1' } else { b'0' };
    b
}

fn is_nonzero_hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit()) && !s.bytes().all(|b| b == b'0')
}

pub fn parse_traceparent_bytes(raw: &str) -> Option<([u8; 32], [u8; 16], u8)> {
    let mut p = raw.trim().split('-');
    let (ver, tid, pid, fl) = (p.next()?, p.next()?, p.next()?, p.next()?);
    let bad = ver.len() != 2
        || !ver.bytes().all(|b| b.is_ascii_hexdigit())
        || ver.eq_ignore_ascii_case("ff")
        || (ver == "00" && p.next().is_some())
        || !is_nonzero_hex(tid, 32)
        || !is_nonzero_hex(pid, 16)
        || fl.len() != 2
        || !fl.bytes().all(|b| b.is_ascii_hexdigit());
    if bad {
        return None;
    }
    let (mut tb, mut pb) = ([0u8; 32], [0u8; 16]);
    for (d, b) in tb.iter_mut().zip(tid.bytes()) {
        *d = b.to_ascii_lowercase();
    }
    for (d, b) in pb.iter_mut().zip(pid.bytes()) {
        *d = b.to_ascii_lowercase();
    }
    Some((tb, pb, u8::from_str_radix(fl, 16).ok()?))
}

pub fn parse_traceparent(raw: &str) -> Option<(String, String, u8)> {
    let (t, p, f) = parse_traceparent_bytes(raw)?;
    Some((
        String::from_utf8(t.to_vec()).unwrap(),
        String::from_utf8(p.to_vec()).unwrap(),
        f,
    ))
}

/// Extract a valid W3C `traceparent` from SQL comments following the Google/OTel `sqlcommenter`
/// convention, skipping quoted string/identifier literals so user data cannot spoof trace IDs:
/// `SELECT * FROM users /*traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'*/`
pub fn extract_sqlcommenter_traceparent(sql: &str) -> Option<String> {
    if !sql.contains("/*") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        // Skip quoted literals (`'...'`, `"..."`, `` `...` ``) so comment-like strings never spoof traceparent.
        if matches!(b, b'\'' | b'"' | b'`') {
            let q = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && q != b'`' && i + 1 < bytes.len() {
                    i += 2;
                } else if bytes[i] == q {
                    i += 1;
                    if i < bytes.len() && bytes[i] == q {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            let start = i + 2;
            let mut end = start;
            while end + 1 < bytes.len() && !(bytes[end] == b'*' && bytes[end + 1] == b'/') {
                end += 1;
            }
            if end + 1 >= bytes.len() {
                break;
            }
            let comment = &sql[start..end];
            if let Some(tp) = parse_traceparent_from_comment(comment) {
                return Some(tp);
            }
            i = end + 2;
        } else {
            i += 1;
        }
    }
    None
}

fn parse_traceparent_from_comment(comment: &str) -> Option<String> {
    for part in comment.split(',') {
        let Some((k, v)) = part.split_once('=') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("traceparent") {
            continue;
        }
        let val = v.trim().trim_matches('\'').trim_matches('"');
        let decoded = val.replace("%2D", "-").replace("%2d", "-");
        if let Some((tid, pid, fl)) = parse_traceparent_bytes(&decoded) {
            let formatted = format_traceparent_bytes(&tid, &pid, (fl & 0x01) != 0);
            return std::str::from_utf8(&formatted).ok().map(str::to_owned);
        }
    }
    None
}

// ============================================================================
// Fast single-pass SQL digest normalizer (PII-safe, bounded)
// ============================================================================

const MAX_DIGEST_LEN: usize = 512;

/// Normalize SQL into a literal-free template and deterministic 64-bit FNV-1a digest.
///
/// - Strips `-- ...` and `/* ... */` comments
/// - Replaces single-quoted strings, numeric/hex literals, and `$1`/`?` params with `?`
/// - Collapses repeated `IN (?, ?, ...)` and `VALUES (?, ?), (?, ?)` value lists
/// - Normalizes whitespace and caps output length at 512 bytes
pub fn normalize_sql_digest(sql: &str) -> (u64, String) {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len().min(MAX_DIGEST_LEN));
    let mut i = 0usize;
    let mut prev_space = true;

    let push_space = |out: &mut String, prev_space: &mut bool| {
        if !*prev_space && out.len() < MAX_DIGEST_LEN {
            out.push(' ');
            *prev_space = true;
        }
    };
    let push_str = |out: &mut String, prev_space: &mut bool, s: &str| {
        for ch in s.chars() {
            if out.len() + ch.len_utf8() > MAX_DIGEST_LEN {
                break;
            }
            out.push(ch);
            *prev_space = false;
        }
    };

    while i < bytes.len() && out.len() < MAX_DIGEST_LEN {
        let b = bytes[i];
        // Whitespace
        if b.is_ascii_whitespace() {
            push_space(&mut out, &mut prev_space);
            i += 1;
            continue;
        }
        // Line comment `-- ` (or `--` at EOF/control) or `#`
        let is_dash_comment = b == b'-'
            && i + 1 < bytes.len()
            && bytes[i + 1] == b'-'
            && bytes
                .get(i + 2)
                .is_none_or(|c| c.is_ascii_whitespace() || c.is_ascii_control());
        if is_dash_comment || b == b'#' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            push_space(&mut out, &mut prev_space);
            continue;
        }
        // Block comment `/* ... */`
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            push_space(&mut out, &mut prev_space);
            continue;
        }
        // Single-quoted or MySQL double-quoted string literal (PII redaction)
        if b == b'\'' || b == b'"' {
            let q = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    i += 2;
                } else if bytes[i] == q {
                    i += 1;
                    if i < bytes.len() && bytes[i] == q {
                        i += 1; // escaped '' or ""
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            push_str(&mut out, &mut prev_space, "?");
            continue;
        }
        let prev_is_ident = out
            .as_bytes()
            .last()
            .is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_' || c == b'`');
        // Hex / binary literals: 0x..., 0b..., X'...', B'...'
        if !prev_is_ident
            && ((b == b'0' && i + 1 < bytes.len() && matches!(bytes[i + 1], b'x' | b'X' | b'b' | b'B'))
                || (matches!(b, b'x' | b'X' | b'b' | b'B')
                    && i + 1 < bytes.len()
                    && bytes[i + 1] == b'\''))
        {
            if bytes[i + 1] == b'\'' {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
                i = (i + 1).min(bytes.len());
            } else if matches!(bytes[i + 1], b'b' | b'B') {
                i += 2;
                while i < bytes.len() && matches!(bytes[i], b'0' | b'1') {
                    i += 1;
                }
            } else {
                i += 2;
                while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                    i += 1;
                }
            }
            push_str(&mut out, &mut prev_space, "?");
            continue;
        }
        // Numeric literal (only when not part of an identifier)
        if b.is_ascii_digit() && !prev_is_ident {
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_digit()
                    || bytes[i] == b'.'
                    || matches!(bytes[i], b'e' | b'E')
                    || ((bytes[i] == b'+' || bytes[i] == b'-')
                        && i > 0
                        && matches!(bytes[i - 1], b'e' | b'E')))
            {
                i += 1;
            }
            push_str(&mut out, &mut prev_space, "?");
            continue;
        }
        // Positional placeholder $1, $2 -> ?
        if b == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            push_str(&mut out, &mut prev_space, "?");
            continue;
        }
        // Identifiers / keywords (uppercase ASCII keywords for consistent grouping)
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if is_sql_keyword(word) {
                for ch in word.bytes() {
                    if out.len() >= MAX_DIGEST_LEN {
                        break;
                    }
                    out.push(ch.to_ascii_uppercase() as char);
                    prev_space = false;
                }
            } else {
                push_str(&mut out, &mut prev_space, word);
            }
            continue;
        }
        // Backtick-quoted identifier
        if b == b'`' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'`' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'`' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            push_str(&mut out, &mut prev_space, &sql[start..i]);
            continue;
        }
        // UTF-8 multi-byte character or punctuation
        let ch = sql[i..].chars().next().unwrap();
        if out.len() + ch.len_utf8() <= MAX_DIGEST_LEN {
            out.push(ch);
            prev_space = false;
        }
        i += ch.len_utf8();
    }

    let trimmed = out.trim();
    let collapsed = collapse_placeholder_lists(trimmed);
    let digest = fnv1a_64(collapsed.as_bytes());
    (digest, collapsed)
}

fn collapse_placeholder_lists(s: &str) -> String {
    // Collapse `(?, ?, ...)` into `(?+)` when there are 2+ repeated `?` elements inside parens,
    // and collapse repeated `(?), (?)` tuples after VALUES into `(?+)`.
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'('
            && let Some((end, count)) = match_placeholder_tuple(bytes, i)
            && count >= 2
        {
            out.push_str("(?+)");
            i = end;
            continue;
        }
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    // Also collapse repeated `(?), (?)` or `(?+), (?+)` value tuples after `VALUES` (with or without space before `(`)
    if let Some(pos) = out.find("VALUES") {
        let after_kw = &out[pos + 6..];
        let trim_ws = after_kw.trim_start();
        if trim_ws.starts_with('(') {
            let head = &out[..pos + 6];
            let collapsed_tail = collapse_repeated_tuples(trim_ws);
            return format!("{head} {collapsed_tail}");
        }
    }
    out
}

fn match_placeholder_tuple(bytes: &[u8], open: usize) -> Option<(usize, usize)> {
    let mut i = open + 1;
    let mut count = 0usize;
    loop {
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'?' {
            return None;
        }
        count += 1;
        i += 1;
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i < bytes.len() && bytes[i] == b',' {
            i += 1;
            continue;
        }
        if i < bytes.len() && bytes[i] == b')' {
            return Some((i + 1, count));
        }
        return None;
    }
}

fn collapse_repeated_tuples(tail: &str) -> String {
    // If tail starts with `(...) , (...)`, collapse consecutive identical parenthesized groups.
    let mut out = String::with_capacity(tail.len());
    let mut rest = tail;
    let mut prev_tuple: Option<&str> = None;
    let mut collapsed_flag = false;
    while !rest.is_empty() {
        let trimmed = rest.trim_start();
        if trimmed.starts_with('(')
            && let Some(close) = trimmed.find(')')
        {
            let tup = &trimmed[..=close];
            let after = trimmed[close + 1..].trim_start();
            if prev_tuple == Some(tup) {
                if !collapsed_flag {
                    out.push_str(", ...");
                    collapsed_flag = true;
                }
            } else {
                if prev_tuple.is_some() {
                    out.push_str(", ");
                }
                out.push_str(tup);
                prev_tuple = Some(tup);
                collapsed_flag = false;
            }
            if let Some(next) = after.strip_prefix(',') {
                rest = next;
                continue;
            } else {
                if !after.is_empty() {
                    out.push(' ');
                    out.push_str(after);
                }
                break;
            }
        } else {
            if prev_tuple.is_some() {
                out.push(' ');
            }
            out.push_str(trimmed);
            break;
        }
    }
    out
}

fn is_sql_keyword(w: &str) -> bool {
    matches!(
        w.to_ascii_uppercase().as_str(),
        "SELECT"
            | "FROM"
            | "WHERE"
            | "AND"
            | "OR"
            | "NOT"
            | "IN"
            | "IS"
            | "NULL"
            | "TRUE"
            | "FALSE"
            | "INSERT"
            | "INTO"
            | "VALUES"
            | "UPDATE"
            | "SET"
            | "DELETE"
            | "CREATE"
            | "ALTER"
            | "DROP"
            | "TABLE"
            | "INDEX"
            | "VIEW"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "OUTER"
            | "ON"
            | "GROUP"
            | "BY"
            | "ORDER"
            | "ASC"
            | "DESC"
            | "LIMIT"
            | "OFFSET"
            | "HAVING"
            | "DISTINCT"
            | "AS"
            | "UNION"
            | "ALL"
            | "CASE"
            | "WHEN"
            | "THEN"
            | "ELSE"
            | "END"
            | "BETWEEN"
            | "LIKE"
            | "EXISTS"
            | "BEGIN"
            | "COMMIT"
            | "ROLLBACK"
            | "SHOW"
            | "EXPLAIN"
            | "ANALYZE"
            | "WITH"
            | "FOR"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_records_buckets_and_renders_prometheus() {
        let h = LatencyHistogram::new_sql();
        h.observe_us(400); // <= 500us
        h.observe_us(1_500); // <= 2500us
        h.observe_us(50_000_000); // > 30s (+Inf)

        let snap = h.snapshot();
        assert_eq!(snap.count, 3);
        assert_eq!(snap.sum_us, 50_001_900);
        assert_eq!(snap.cumulative_buckets[0], 1); // 0.0005s
        assert_eq!(snap.cumulative_buckets[1], 1); // 0.001s
        assert_eq!(snap.cumulative_buckets[2], 2); // 0.0025s
        assert_eq!(*snap.cumulative_buckets.last().unwrap(), 2);

        let mut pw = PromWriter::with_capacity(512);
        pw.write_histogram(
            "simpledb_test_duration_seconds",
            "Test latency histogram",
            &[("role", "primary"), ("kind", "read")],
            &snap,
        );
        let text = pw.finish();
        assert!(text.contains("# HELP simpledb_test_duration_seconds Test latency histogram\n"));
        assert!(text.contains("# TYPE simpledb_test_duration_seconds histogram\n"));
        assert!(text.contains(
            "simpledb_test_duration_seconds_bucket{role=\"primary\",kind=\"read\",le=\"0.0005\"} 1\n"
        ));
        assert!(text.contains(
            "simpledb_test_duration_seconds_bucket{role=\"primary\",kind=\"read\",le=\"+Inf\"} 3\n"
        ));
        assert!(text.contains(
            "simpledb_test_duration_seconds_count{role=\"primary\",kind=\"read\"} 3\n"
        ));
    }

    #[test]
    fn prom_writer_groups_interleaved_families_contiguously() {
        let mut pw = PromWriter::with_capacity(256);
        pw.write_u64("fam_a_total", MetricType::Counter, "help\nline", &[("t", "a\"b\\c\nd")], 1);
        pw.write_u64("fam_b_gauge", MetricType::Gauge, "second", &[("k", "1")], 10);
        pw.write_u64("fam_a_total", MetricType::Counter, "help\nline", &[("t", "ok")], 2);
        pw.write_u64("fam_b_gauge", MetricType::Gauge, "second", &[("k", "2")], 20);
        let out = pw.finish();
        assert_eq!(out.matches("# TYPE fam_a_total counter").count(), 1);
        assert_eq!(out.matches("# TYPE fam_b_gauge gauge").count(), 1);
        // Samples of fam_a_total must appear contiguously BEFORE # HELP fam_b_gauge!
        let pos_a1 = out.find("fam_a_total{t=\"a\\\"b\\\\c\\nd\"} 1\n").unwrap();
        let pos_a2 = out.find("fam_a_total{t=\"ok\"} 2\n").unwrap();
        let pos_b_hdr = out.find("# HELP fam_b_gauge second\n").unwrap();
        let pos_b1 = out.find("fam_b_gauge{k=\"1\"} 10\n").unwrap();
        let pos_b2 = out.find("fam_b_gauge{k=\"2\"} 20\n").unwrap();
        assert!(pos_a1 < pos_a2 && pos_a2 < pos_b_hdr && pos_b_hdr < pos_b1 && pos_b1 < pos_b2);
    }

    #[test]
    fn sqlcommenter_extracts_valid_traceparent_and_ignores_quoted_strings() {
        let sql = "SELECT * FROM t WHERE id = 1 /*action='get',traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'*/";
        assert_eq!(
            extract_sqlcommenter_traceparent(sql).as_deref(),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );
        let encoded = "/*traceparent='00%2D4bf92f3577b34da6a3ce929d0e0e4736%2D00f067aa0ba902b7%2D00'*/ SELECT 1";
        assert_eq!(
            extract_sqlcommenter_traceparent(encoded).as_deref(),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
        );
        assert!(extract_sqlcommenter_traceparent("SELECT 1 /*traceparent='bad'*/").is_none());
        // Quoted string literal containing comment-like text must NOT spoof traceparent!
        let spoof = "INSERT INTO logs VALUES ('/*traceparent=''00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01''*/')";
        assert!(extract_sqlcommenter_traceparent(spoof).is_none());
    }

    #[test]
    fn sql_digest_normalizes_literals_and_lists() {
        let (d1, t1) = normalize_sql_digest("select * from users where id = 42 and email = 'alice@example.com' -- secret");
        let (d2, t2) = normalize_sql_digest("SELECT * FROM users WHERE id = 999 AND email = \"bob@example.com\"");
        assert_eq!(d1, d2);
        assert_eq!(t1, t2);
        assert!(!t1.contains("alice"));
        assert!(!t1.contains("bob"));
        assert!(!t1.contains("42"));
        assert_eq!(t1, "SELECT * FROM users WHERE id = ? AND email = ?");

        let (_, tb) = normalize_sql_digest("SELECT * FROM t WHERE flags = 0b101010 AND mask = b'1100' AND raw = 0xdeadbeef");
        assert!(!tb.contains("101010") && !tb.contains("1100") && !tb.contains("deadbeef"));
        assert_eq!(tb, "SELECT * FROM t WHERE flags = ? AND mask = ? AND raw = ?");

        let (di1, ti1) = normalize_sql_digest("SELECT * FROM t WHERE id IN (1, 2, 3)");
        let (di2, ti2) = normalize_sql_digest("SELECT * FROM t WHERE id IN (10, 20, 30, 40, 50)");
        assert_eq!(di1, di2);
        assert_eq!(ti1, ti2);
        assert_eq!(ti1, "SELECT * FROM t WHERE id IN (?+)");

        let (dv1, tv1) = normalize_sql_digest("INSERT INTO t VALUES(1, 'a'), (2, 'b'), (3, 'c')");
        let (dv2, tv2) = normalize_sql_digest("INSERT INTO t VALUES (9, 'x'), (8, 'y')");
        assert_eq!(dv1, dv2);
        assert_eq!(tv1, tv2);
    }
}
