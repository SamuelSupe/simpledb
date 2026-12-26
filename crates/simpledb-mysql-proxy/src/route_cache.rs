//! Lightweight Native-cluster partition-leader routing cache for `simpledb-mysql-proxy`.
//!
//! Periodically refreshes `/v1/topology/routes` in the background and performs a zero-AST
//! (<200ns) SQL probe on stateless auto-commit queries (`SELECT`/`UPDATE`/`DELETE`/`INSERT`)
//! to route requests directly to the current Raft leader node for the target partition,
//! eliminating the 66.7% leader-forwarding hop on 3-node Native clusters.

use crate::upstream::EndpointUrls;
use bytes::BytesMut;
use simpledb_common::Datum;
use simpledb_common::codec::{encode_datum_memcomparable, partition_hash_fmix64};
use simpledb_common::native::{RouteHints, RouteStrategyHint};
use std::collections::HashMap;
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

const REFRESH_INTERVAL_MS: u64 = 3_000;
const ERROR_BACKOFF_MS: u64 = 5_000;

struct TableRouteEntry {
    col_lower: String,
    unsigned_bigint: bool,
    strategy: RouteStrategyHint,
    cell_by_part: HashMap<u32, String>,
}

impl TableRouteEntry {
    fn route_i64(&self, key: i64) -> Option<u32> {
        match &self.strategy {
            RouteStrategyHint::Hash {
                algo_mod_int,
                num_partitions,
            } => {
                let n = *num_partitions;
                if n == 0 {
                    return None;
                }
                if *algo_mod_int {
                    if self.unsigned_bigint {
                        let u = u64::try_from(key).ok()?;
                        Some((u % u64::from(n)) as u32)
                    } else {
                        Some(key.rem_euclid(i64::from(n)) as u32)
                    }
                } else {
                    let mut buf = BytesMut::with_capacity(16);
                    if self.unsigned_bigint {
                        let u = u64::try_from(key).ok()?;
                        encode_datum_memcomparable(&Datum::UInt64(u), &mut buf);
                    } else {
                        encode_datum_memcomparable(&Datum::Int64(key), &mut buf);
                    }
                    Some((partition_hash_fmix64(&buf) % u64::from(n)) as u32)
                }
            }
            RouteStrategyHint::Range {
                bounds,
                max_partition,
            } => {
                // `bounds` is ascending `(upper_bound_exclusive, partition_id)`.
                // Partition covers `key < upper_bound_exclusive`.
                let idx = bounds.partition_point(|&(ub, _)| ub <= key);
                if let Some(&(_, pid)) = bounds.get(idx) {
                    Some(pid)
                } else {
                    *max_partition
                }
            }
        }
    }

    fn cell_for_i64(&self, key: i64) -> Option<&str> {
        let pid = self.route_i64(key)?;
        self.cell_by_part.get(&pid).map(String::as_str)
    }
}

struct RouteSnapshot {
    nodes: HashMap<u64, Arc<EndpointUrls>>,
    cell_leaders: HashMap<String, u64>,
    tables: HashMap<(String, String), TableRouteEntry>,
}

struct TenantSlot {
    state: RwLock<Option<Arc<RouteSnapshot>>>,
    next_refresh_ms: AtomicU64,
    refreshing: AtomicBool,
}

impl TenantSlot {
    fn new() -> Self {
        Self {
            state: RwLock::new(None),
            next_refresh_ms: AtomicU64::new(0),
            refreshing: AtomicBool::new(false),
        }
    }
}

pub(crate) struct RefreshClaim {
    slot: Arc<TenantSlot>,
    completed: bool,
}

impl RefreshClaim {
    pub(crate) fn complete_err(mut self, now_ms: u64) {
        self.completed = true;
        self.slot
            .next_refresh_ms
            .store(now_ms.saturating_add(ERROR_BACKOFF_MS), Ordering::Release);
        self.slot.refreshing.store(false, Ordering::Release);
    }
}

impl Drop for RefreshClaim {
    fn drop(&mut self) {
        if !self.completed {
            self.slot.refreshing.store(false, Ordering::Release);
        }
    }
}

pub(crate) struct RouteCache {
    primary_base: String,
    primary_scheme: String,
    tenants: RwLock<HashMap<String, Arc<TenantSlot>>>,
    cooldowns: RwLock<HashMap<u64, u64>>,
    ep_cooldowns: RwLock<HashMap<String, u64>>,
}

impl RouteCache {
    pub(crate) fn new(primary_base: &str) -> Self {
        let primary_base = primary_base.trim().trim_end_matches('/').to_string();
        let primary_scheme = if primary_base.starts_with("https://") {
            "https"
        } else {
            "http"
        }
        .to_string();
        Self {
            primary_base,
            primary_scheme,
            tenants: RwLock::new(HashMap::new()),
            cooldowns: RwLock::new(HashMap::new()),
            ep_cooldowns: RwLock::new(HashMap::new()),
        }
    }

    fn slot_for(&self, tenant: &str) -> Option<Arc<TenantSlot>> {
        if let Some(s) = self.tenants.read().ok()?.get(tenant).cloned() {
            return Some(s);
        }
        let mut g = self.tenants.write().ok()?;
        if g.len() >= 256 && !g.contains_key(tenant) {
            return None;
        }
        Some(
            g.entry(tenant.to_owned())
                .or_insert_with(|| Arc::new(TenantSlot::new()))
                .clone(),
        )
    }

    pub(crate) fn try_claim_refresh(&self, tenant: &str, now_ms: u64) -> Option<RefreshClaim> {
        let slot = self.slot_for(tenant)?;
        let next = slot.next_refresh_ms.load(Ordering::Acquire);
        if now_ms < next {
            return None;
        }
        slot.refreshing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| RefreshClaim {
                slot,
                completed: false,
            })
    }

    fn update_slot(&self, slot: &TenantSlot, hints: RouteHints, now_ms: u64) {
        let mut nodes = HashMap::with_capacity(hints.nodes.len());
        for (nid, raw_url) in hints.nodes {
            if let Some(norm) = normalize_peer_url(&raw_url, &self.primary_scheme)
                && let Ok(ep) = EndpointUrls::new(&norm)
            {
                nodes.insert(nid, Arc::new(ep));
            }
        }
        let cell_leaders: HashMap<String, u64> = hints.cell_leaders.into_iter().collect();
        let mut tables = HashMap::with_capacity(hints.tables.len());
        for t in hints.tables {
            let cell_by_part: HashMap<u32, String> = t.placements.into_iter().collect();
            tables.insert(
                (t.db.to_ascii_lowercase(), t.table.to_ascii_lowercase()),
                TableRouteEntry {
                    col_lower: t.col.to_ascii_lowercase(),
                    unsigned_bigint: t.unsigned_bigint,
                    strategy: t.strategy,
                    cell_by_part,
                },
            );
        }
        let snap = Arc::new(RouteSnapshot {
            nodes,
            cell_leaders,
            tables,
        });
        if let Ok(mut g) = slot.state.write() {
            *g = Some(snap);
        }
        slot.next_refresh_ms
            .store(now_ms.saturating_add(REFRESH_INTERVAL_MS), Ordering::Release);
    }

    pub(crate) fn apply_claimed(&self, mut claim: RefreshClaim, hints: RouteHints, now_ms: u64) {
        self.update_slot(&claim.slot, hints, now_ms);
        claim.completed = true;
        claim.slot.refreshing.store(false, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn update(&self, tenant: &str, hints: RouteHints, now_ms: u64) {
        let Some(slot) = self.slot_for(tenant) else {
            return;
        };
        self.update_slot(&slot, hints, now_ms);
        slot.refreshing.store(false, Ordering::Release);
    }

    fn invalidate_refresh_timers(&self) {
        if let Ok(g) = self.tenants.read() {
            for slot in g.values() {
                slot.next_refresh_ms.store(0, Ordering::Release);
            }
        }
    }

    pub(crate) fn mark_cooldown(&self, node_id: u64, until_ms: u64) {
        if let Ok(mut g) = self.cooldowns.write() {
            g.insert(node_id, until_ms);
        }
        let mut matched_base = None;
        if let Ok(tenants) = self.tenants.read() {
            for slot in tenants.values() {
                if let Ok(state) = slot.state.read()
                    && let Some(ref snap) = *state
                    && let Some(ep) = snap.nodes.get(&node_id)
                {
                    matched_base = Some(ep.base.clone());
                    break;
                }
            }
        }
        if let Some(base) = matched_base
            && let Ok(mut g) = self.ep_cooldowns.write()
        {
            g.insert(base, until_ms);
        }
        self.invalidate_refresh_timers();
    }

    pub(crate) fn mark_endpoint_cooldown(&self, base_url: &str, until_ms: u64) {
        if let Ok(mut g) = self.ep_cooldowns.write() {
            g.insert(base_url.to_owned(), until_ms);
        }
        let mut matched_ids = Vec::new();
        if let Ok(tenants) = self.tenants.read() {
            for slot in tenants.values() {
                if let Ok(state) = slot.state.read()
                    && let Some(ref snap) = *state
                {
                    for (&nid, ep) in &snap.nodes {
                        if ep.base == base_url && !matched_ids.contains(&nid) {
                            matched_ids.push(nid);
                        }
                    }
                }
            }
        }
        if !matched_ids.is_empty()
            && let Ok(mut g) = self.cooldowns.write()
        {
            for nid in matched_ids {
                g.insert(nid, until_ms);
            }
        }
        self.invalidate_refresh_timers();
    }

    pub(crate) fn is_endpoint_cooled_down(&self, base_url: &str, now_ms: u64) -> bool {
        self.ep_cooldowns
            .read()
            .ok()
            .and_then(|g| g.get(base_url).copied())
            .is_some_and(|until| now_ms < until)
    }

    pub(crate) fn clear_endpoint_cooldown(&self, base_url: &str) {
        if let Ok(mut g) = self.ep_cooldowns.write() {
            g.remove(base_url);
        }
        let mut matched_ids = Vec::new();
        if let Ok(tenants) = self.tenants.read() {
            for slot in tenants.values() {
                if let Ok(state) = slot.state.read()
                    && let Some(ref snap) = *state
                {
                    for (&nid, ep) in &snap.nodes {
                        if ep.base == base_url && !matched_ids.contains(&nid) {
                            matched_ids.push(nid);
                        }
                    }
                }
            }
        }
        if !matched_ids.is_empty()
            && let Ok(mut g) = self.cooldowns.write()
        {
            for nid in matched_ids {
                g.remove(&nid);
            }
        }
    }

    fn is_cooled_down(&self, node_id: u64, now_ms: u64) -> bool {
        self.cooldowns
            .read()
            .ok()
            .and_then(|g| g.get(&node_id).copied())
            .is_some_and(|until| now_ms < until)
    }

    /// Return cached cluster peer endpoints (excluding `exclude_base`) split into
    /// `(healthy_rotated, cooled_down)` so failover always tries healthy peers first
    /// while still falling back to cooled-down peers if all healthy peers are down.
    pub(crate) fn partition_peers(
        &self,
        tenant: Option<&str>,
        exclude_base: &str,
        now_ms: u64,
        rr_seed: usize,
    ) -> (Vec<Arc<EndpointUrls>>, Vec<Arc<EndpointUrls>>) {
        let mut entries: Vec<(u64, Arc<EndpointUrls>)> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let collect_snap =
            |snap: &RouteSnapshot,
             seen: &mut std::collections::HashSet<String>,
             entries: &mut Vec<(u64, Arc<EndpointUrls>)>| {
                for (&nid, ep) in &snap.nodes {
                    if ep.base == exclude_base || !seen.insert(ep.base.clone()) {
                        continue;
                    }
                    entries.push((nid, ep.clone()));
                }
            };
        if let Ok(tenants) = self.tenants.read() {
            if let Some(t) = tenant
                && let Some(slot) = tenants.get(t)
                && let Ok(state) = slot.state.read()
                && let Some(ref snap) = *state
            {
                collect_snap(snap, &mut seen, &mut entries);
            }
            if entries.is_empty() {
                for slot in tenants.values() {
                    if let Ok(state) = slot.state.read()
                        && let Some(ref snap) = *state
                    {
                        collect_snap(snap, &mut seen, &mut entries);
                    }
                }
            }
        }
        entries.sort_by_key(|(nid, _)| *nid);
        let mut healthy = Vec::with_capacity(entries.len());
        let mut cooled = Vec::new();
        for (nid, ep) in entries {
            if !self.is_cooled_down(nid, now_ms) && !self.is_endpoint_cooled_down(&ep.base, now_ms)
            {
                healthy.push(ep);
            } else {
                cooled.push(ep);
            }
        }
        if healthy.len() > 1 {
            let rot = rr_seed % healthy.len();
            healthy.rotate_left(rot);
        }
        (healthy, cooled)
    }

    #[cfg(test)]
    pub(crate) fn healthy_peers(
        &self,
        tenant: Option<&str>,
        exclude_base: &str,
        now_ms: u64,
        rr_seed: usize,
    ) -> Vec<Arc<EndpointUrls>> {
        self.partition_peers(tenant, exclude_base, now_ms, rr_seed).0
    }

    /// Resolve a non-primary leader `EndpointUrls` for a stateless query, or `None` to use primary.
    pub(crate) fn resolve_leader(
        &self,
        tenant: &str,
        default_db: &str,
        sql: &str,
        params: &[Datum],
        now_ms: u64,
    ) -> Option<(u64, Arc<EndpointUrls>)> {
        let slot = self.tenants.read().ok()?.get(tenant).cloned()?;
        let snap = slot.state.read().ok()?.clone()?;
        if snap.tables.is_empty() || snap.nodes.len() <= 1 {
            return None;
        }
        let probe = extract_route_probe(sql, default_db, params)?;
        let cell = match probe {
            SqlRouteProbe::Point {
                db,
                table,
                col,
                key,
            } => {
                let entry = snap.tables.get(&(db, table))?;
                if entry.col_lower != col {
                    return None;
                }
                entry.cell_for_i64(key)?
            }
            SqlRouteProbe::Range {
                db,
                table,
                col,
                lo,
                hi_incl,
            } => {
                if lo > hi_incl {
                    return None;
                }
                let entry = snap.tables.get(&(db, table))?;
                if entry.col_lower != col || !matches!(entry.strategy, RouteStrategyHint::Range { .. })
                {
                    return None;
                }
                let c_lo = entry.cell_for_i64(lo)?;
                let c_hi = entry.cell_for_i64(hi_incl)?;
                if c_lo != c_hi {
                    return None;
                }
                c_lo
            }
            SqlRouteProbe::Insert {
                db,
                table,
                cols,
                rows,
            } => {
                let entry = snap.tables.get(&(db, table))?;
                let pos = match cols {
                    Some(cs) => cs.iter().position(|c| c == &entry.col_lower)?,
                    None => 0,
                };
                let first_key = (*rows.first()?.get(pos)?)?;
                let first_cell = entry.cell_for_i64(first_key)?;
                for row in rows.iter().skip(1) {
                    let k = (*row.get(pos)?)?;
                    if entry.cell_for_i64(k)? != first_cell {
                        return None;
                    }
                }
                first_cell
            }
        };
        let &leader_id = snap.cell_leaders.get(cell)?;
        if self.is_cooled_down(leader_id, now_ms) {
            return None;
        }
        let ep = snap.nodes.get(&leader_id)?;
        if ep.base == self.primary_base || self.is_endpoint_cooled_down(&ep.base, now_ms) {
            return None;
        }
        Some((leader_id, ep.clone()))
    }
}

fn normalize_peer_url(raw: &str, required_scheme: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let with_scheme = if let Some((scheme, _)) = trimmed.split_once("://") {
        if !scheme.eq_ignore_ascii_case(required_scheme) {
            return None;
        }
        trimmed.to_string()
    } else {
        format!("{required_scheme}://{trimmed}")
    };
    let parsed = reqwest::Url::parse(&with_scheme).ok()?;
    if parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return None;
    }
    Some(parsed.origin().ascii_serialization())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SqlRouteProbe {
    Point {
        db: String,
        table: String,
        col: String,
        key: i64,
    },
    Range {
        db: String,
        table: String,
        col: String,
        lo: i64,
        hi_incl: i64,
    },
    Insert {
        db: String,
        table: String,
        cols: Option<Vec<String>>,
        rows: Vec<Vec<Option<i64>>>,
    },
}

fn skip_ws(b: &[u8], i: &mut usize) {
    while *i < b.len() && b[*i].is_ascii_whitespace() {
        *i += 1;
    }
}

fn read_word(b: &[u8], i: &mut usize) -> Option<String> {
    skip_ws(b, i);
    if *i >= b.len() {
        return None;
    }
    if b[*i] == b'`' || b[*i] == b'"' {
        let q = b[*i];
        *i += 1;
        let start = *i;
        while *i < b.len() && b[*i] != q {
            *i += 1;
        }
        if *i >= b.len() {
            return None;
        }
        let s = std::str::from_utf8(&b[start..*i]).ok()?.to_ascii_lowercase();
        *i += 1;
        return Some(s);
    }
    let start = *i;
    while *i < b.len() && (b[*i].is_ascii_alphanumeric() || b[*i] == b'_') {
        *i += 1;
    }
    if *i == start {
        return None;
    }
    Some(std::str::from_utf8(&b[start..*i]).ok()?.to_ascii_lowercase())
}

fn read_table_name(b: &[u8], i: &mut usize, default_db: &str) -> Option<(String, String)> {
    let first = read_word(b, i)?;
    skip_ws(b, i);
    if *i < b.len() && b[*i] == b'.' {
        *i += 1;
        let second = read_word(b, i)?;
        Some((first, second))
    } else {
        Some((default_db.to_ascii_lowercase(), first))
    }
}

/// Find keyword (ASCII case-insensitive) outside single/double/backtick quotes and parens,
/// returning `(byte_offset_after_keyword, qmarks_seen_before_keyword)`.
fn find_top_keyword(b: &[u8], start: usize, kw: &[u8]) -> Option<(usize, usize)> {
    let mut i = start;
    let mut depth = 0usize;
    let mut qmarks = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => {
                let q = b[i];
                i += 1;
                while i < b.len() {
                    if b[i] == b'\\' && q == b'\'' {
                        i += 2;
                        continue;
                    }
                    if b[i] == q {
                        if i + 1 < b.len() && b[i + 1] == q {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                continue;
            }
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b'?' => qmarks += 1,
            _ if depth == 0 && i + kw.len() <= b.len() => {
                let prev_ok = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_');
                let next_ok = i + kw.len() == b.len()
                    || !(b[i + kw.len()].is_ascii_alphanumeric() || b[i + kw.len()] == b'_');
                if prev_ok && next_ok && b[i..i + kw.len()].eq_ignore_ascii_case(kw) {
                    return Some((i + kw.len(), qmarks));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn read_int_or_param(b: &[u8], i: &mut usize, params: &[Datum], pidx: &mut usize) -> Option<i64> {
    skip_ws(b, i);
    if *i >= b.len() {
        return None;
    }
    if b[*i] == b'?' {
        *i += 1;
        let p = params.get(*pidx)?;
        *pidx += 1;
        return match p {
            Datum::Int64(v) => Some(*v),
            Datum::UInt64(u) => i64::try_from(*u).ok(),
            _ => None,
        };
    }
    let start = *i;
    if b[*i] == b'-' || b[*i] == b'+' {
        *i += 1;
    }
    let digits = *i;
    while *i < b.len() && b[*i].is_ascii_digit() {
        *i += 1;
    }
    if *i == digits {
        return None;
    }
    // Reject decimal/scientific literals like 12.5 or 1e5.
    if *i < b.len() && matches!(b[*i], b'.' | b'e' | b'E') {
        return None;
    }
    std::str::from_utf8(&b[start..*i]).ok()?.parse::<i64>().ok()
}

fn parse_where_probe(
    b: &[u8],
    mut i: usize,
    db: String,
    table: String,
    params: &[Datum],
    mut pidx: usize,
) -> Option<SqlRouteProbe> {
    // Bail out on top-level OR so disjunctions never misroute.
    if find_top_keyword(b, i, b"OR").is_some() {
        return None;
    }
    let col = read_word(b, &mut i)?;
    // Handle `table.col` qualifier cleanly.
    let col = {
        skip_ws(b, &mut i);
        if i < b.len() && b[i] == b'.' {
            i += 1;
            read_word(b, &mut i)?
        } else {
            col
        }
    };
    skip_ws(b, &mut i);
    if i >= b.len() {
        return None;
    }
    if b[i] == b'=' {
        i += 1;
        let key = read_int_or_param(b, &mut i, params, &mut pidx)?;
        return Some(SqlRouteProbe::Point {
            db,
            table,
            col,
            key,
        });
    }
    // Range: `col >= lo AND col < hi` (or `>` / `<=`).
    let lo_inc = if b[i..].starts_with(b">=") {
        i += 2;
        true
    } else if b[i] == b'>' {
        i += 1;
        false
    } else {
        return None;
    };
    let lo_raw = read_int_or_param(b, &mut i, params, &mut pidx)?;
    let lo = if lo_inc { lo_raw } else { lo_raw.checked_add(1)? };
    let and_kw = read_word(b, &mut i)?;
    if and_kw != "and" {
        return None;
    }
    let col2 = read_word(b, &mut i)?;
    let col2 = {
        skip_ws(b, &mut i);
        if i < b.len() && b[i] == b'.' {
            i += 1;
            read_word(b, &mut i)?
        } else {
            col2
        }
    };
    if col2 != col {
        return None;
    }
    skip_ws(b, &mut i);
    if i >= b.len() {
        return None;
    }
    let hi_inc = if b[i..].starts_with(b"<=") {
        i += 2;
        true
    } else if b[i] == b'<' {
        i += 1;
        false
    } else {
        return None;
    };
    let hi_raw = read_int_or_param(b, &mut i, params, &mut pidx)?;
    let hi_incl = if hi_inc { hi_raw } else { hi_raw.checked_sub(1)? };
    Some(SqlRouteProbe::Range {
        db,
        table,
        col,
        lo,
        hi_incl,
    })
}

fn parse_insert_probe(
    b: &[u8],
    mut i: usize,
    default_db: &str,
    params: &[Datum],
) -> Option<SqlRouteProbe> {
    let into_or_tbl = read_word(b, &mut i)?;
    let (db, table) = if into_or_tbl == "into" {
        read_table_name(b, &mut i, default_db)?
    } else {
        skip_ws(b, &mut i);
        if i < b.len() && b[i] == b'.' {
            i += 1;
            (into_or_tbl, read_word(b, &mut i)?)
        } else {
            (default_db.to_ascii_lowercase(), into_or_tbl)
        }
    };
    skip_ws(b, &mut i);
    let cols = if i < b.len() && b[i] == b'(' {
        i += 1;
        let mut cs = Vec::new();
        loop {
            cs.push(read_word(b, &mut i)?);
            skip_ws(b, &mut i);
            if i < b.len() && b[i] == b',' {
                i += 1;
                continue;
            }
            if i < b.len() && b[i] == b')' {
                i += 1;
                break;
            }
            return None;
        }
        Some(cs)
    } else {
        None
    };
    let kw = read_word(b, &mut i)?;
    if kw != "values" && kw != "value" {
        return None;
    }
    let mut rows = Vec::new();
    let mut pidx = 0usize;
    loop {
        skip_ws(b, &mut i);
        if i >= b.len() || b[i] != b'(' || rows.len() >= 512 {
            return None;
        }
        i += 1;
        let mut vals = Vec::new();
        loop {
            skip_ws(b, &mut i);
            if i >= b.len() {
                return None;
            }
            let saved = i;
            let saved_pidx = pidx;
            if let Some(v) = read_int_or_param(b, &mut i, params, &mut pidx) {
                skip_ws(b, &mut i);
                if i < b.len() && matches!(b[i], b',' | b')') {
                    vals.push(Some(v));
                } else {
                    // Expression starting with int/param -> rewind both cursor and param index
                    i = saved;
                    pidx = saved_pidx;
                    skip_value_token(b, &mut i, &mut pidx)?;
                    vals.push(None);
                }
            } else {
                i = saved;
                pidx = saved_pidx;
                skip_value_token(b, &mut i, &mut pidx)?;
                vals.push(None);
            }
            skip_ws(b, &mut i);
            if i < b.len() && b[i] == b',' {
                i += 1;
                continue;
            }
            if i < b.len() && b[i] == b')' {
                i += 1;
                break;
            }
            return None;
        }
        rows.push(vals);
        skip_ws(b, &mut i);
        if i < b.len() && b[i] == b',' {
            i += 1;
            continue;
        }
        break;
    }
    if i < b.len() && b[i] == b';' {
        i += 1;
        skip_ws(b, &mut i);
    }
    if i != b.len() {
        return None;
    }
    Some(SqlRouteProbe::Insert {
        db,
        table,
        cols,
        rows,
    })
}

fn skip_value_token(b: &[u8], i: &mut usize, pidx: &mut usize) -> Option<()> {
    let mut depth = 0usize;
    while *i < b.len() {
        match b[*i] {
            b'\'' | b'"' => {
                let q = b[*i];
                *i += 1;
                while *i < b.len() {
                    if b[*i] == b'\\' && q == b'\'' {
                        *i += 2;
                        continue;
                    }
                    if b[*i] == q {
                        if *i + 1 < b.len() && b[*i + 1] == q {
                            *i += 2;
                            continue;
                        }
                        *i += 1;
                        break;
                    }
                    *i += 1;
                }
                continue;
            }
            b'(' => depth += 1,
            b')' if depth > 0 => depth -= 1,
            b',' | b')' if depth == 0 => return Some(()),
            b'?' => *pidx += 1,
            _ => {}
        }
        *i += 1;
    }
    None
}

pub(crate) fn extract_route_probe(
    sql: &str,
    default_db: &str,
    params: &[Datum],
) -> Option<SqlRouteProbe> {
    let b = sql.as_bytes();
    if b.len() > 8192 {
        return None;
    }
    let mut i = 0usize;
    let first = read_word(b, &mut i)?;
    match first.as_str() {
        "select" => {
            let (after_from, pre_from_q) = find_top_keyword(b, i, b"FROM")?;
            if pre_from_q > 0 {
                return None;
            }
            let mut pos = after_from;
            let (db, table) = read_table_name(b, &mut pos, default_db)?;
            // Reject joins/multi-table queries.
            if find_top_keyword(b, pos, b"JOIN").is_some() {
                return None;
            }
            let (after_where, pre_where_q) = find_top_keyword(b, pos, b"WHERE")?;
            if pre_where_q > 0 {
                return None;
            }
            parse_where_probe(b, after_where, db, table, params, 0)
        }
        "update" => {
            let (db, table) = read_table_name(b, &mut i, default_db)?;
            let (after_where, pre_where_q) = find_top_keyword(b, i, b"WHERE")?;
            parse_where_probe(b, after_where, db, table, params, pre_where_q)
        }
        "delete" => {
            let next = read_word(b, &mut i)?;
            if next != "from" {
                return None;
            }
            let (db, table) = read_table_name(b, &mut i, default_db)?;
            let (after_where, pre_where_q) = find_top_keyword(b, i, b"WHERE")?;
            if pre_where_q > 0 {
                return None;
            }
            parse_where_probe(b, after_where, db, table, params, 0)
        }
        "insert" => parse_insert_probe(b, i, default_db, params),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::native::TableRouteHint;
    use std::collections::BTreeMap;

    #[test]
    fn extracts_point_range_update_delete_and_insert_probes() {
        assert_eq!(
            extract_route_probe(
                "SELECT id, val FROM bench_kv WHERE id = ?",
                "bench",
                &[Datum::Int64(42)],
            ),
            Some(SqlRouteProbe::Point {
                db: "bench".into(),
                table: "bench_kv".into(),
                col: "id".into(),
                key: 42,
            })
        );
        assert_eq!(
            extract_route_probe(
                "UPDATE `bench`.`bench_kv` SET val = ?, cnt = cnt + 1 WHERE id = ?",
                "other",
                &[Datum::String("hello".into()), Datum::Int64(999)],
            ),
            Some(SqlRouteProbe::Point {
                db: "bench".into(),
                table: "bench_kv".into(),
                col: "id".into(),
                key: 999,
            })
        );
        assert_eq!(
            extract_route_probe("DELETE FROM bench_kv WHERE id = 77", "bench", &[]),
            Some(SqlRouteProbe::Point {
                db: "bench".into(),
                table: "bench_kv".into(),
                col: "id".into(),
                key: 77,
            })
        );
        assert_eq!(
            extract_route_probe(
                "SELECT id, grp FROM bench_kv WHERE id >= ? AND id < ? ORDER BY id ASC LIMIT 100",
                "bench",
                &[Datum::Int64(100), Datum::Int64(200)],
            ),
            Some(SqlRouteProbe::Range {
                db: "bench".into(),
                table: "bench_kv".into(),
                col: "id".into(),
                lo: 100,
                hi_incl: 199,
            })
        );
        assert_eq!(
            extract_route_probe(
                "INSERT INTO bench_kv (grp, id, val) VALUES (3, ?, 'x')",
                "bench",
                &[Datum::Int64(55)],
            ),
            Some(SqlRouteProbe::Insert {
                db: "bench".into(),
                table: "bench_kv".into(),
                cols: Some(vec!["grp".into(), "id".into(), "val".into()]),
                rows: vec![vec![Some(3), Some(55), None]],
            })
        );
        // OR predicate and JOIN must return None.
        assert_eq!(
            extract_route_probe(
                "SELECT id FROM bench_kv WHERE id = 1 OR id = 2",
                "bench",
                &[],
            ),
            None
        );
        assert_eq!(
            extract_route_probe(
                "SELECT a.id FROM bench_kv a JOIN bench_orders b ON a.id = b.id WHERE a.id = 1",
                "bench",
                &[],
            ),
            None
        );
    }

    #[test]
    fn routes_range_and_hash_partitions_to_cached_leader_with_cooldown_fallback() {
        let cache = RouteCache::new("http://127.0.0.1:8001");
        let hints = RouteHints {
            catalog_version: 5,
            nodes: BTreeMap::from([
                (1, "http://127.0.0.1:8001".into()),
                (2, "http://127.0.0.1:8002".into()),
                (3, "http://127.0.0.1:8003".into()),
            ]),
            cell_leaders: BTreeMap::from([
                ("c0".into(), 1),
                ("c1".into(), 2),
                ("c2".into(), 3),
            ]),
            tables: vec![
                TableRouteHint {
                    db: "bench".into(),
                    table: "bench_kv".into(),
                    col: "id".into(),
                    unsigned_bigint: false,
                    strategy: RouteStrategyHint::Range {
                        bounds: vec![(1000, 0), (2000, 1)],
                        max_partition: Some(2),
                    },
                    placements: vec![(0, "c0".into()), (1, "c1".into()), (2, "c2".into())],
                },
                TableRouteHint {
                    db: "bench".into(),
                    table: "bench_hash".into(),
                    col: "id".into(),
                    unsigned_bigint: false,
                    strategy: RouteStrategyHint::Hash {
                        algo_mod_int: true,
                        num_partitions: 3,
                    },
                    placements: vec![(0, "c0".into()), (1, "c1".into()), (2, "c2".into())],
                },
            ],
        };
        cache.update("default", hints, 100);

        // id = 500 -> p0 (c0, leader 1 == primary) -> returns None (use primary directly)
        assert!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE id = 500",
                    &[],
                    150,
                )
                .is_none()
        );
        // Other tenant must stay completely isolated from "default".
        assert!(
            cache
                .resolve_leader(
                    "other_tenant",
                    "bench",
                    "SELECT id FROM bench_kv WHERE id = 1500",
                    &[],
                    150,
                )
                .is_none()
        );
        // id = 1500 -> p1 (c1, leader 2) -> routes to node 2 (8002)
        let (nid, ep) = cache
            .resolve_leader(
                "default",
                "bench",
                "UPDATE bench_kv SET val = ? WHERE id = ?",
                &[Datum::String("v".into()), Datum::Int64(1500)],
                150,
            )
            .expect("should route to node 2");
        assert_eq!(nid, 2);
        assert_eq!(ep.base, "http://127.0.0.1:8002");

        // Same-partition range [2100, 2200) -> p2 (c2, leader 3) -> routes to node 3 (8003)
        let (nid3, ep3) = cache
            .resolve_leader(
                "default",
                "bench",
                "SELECT id FROM bench_kv WHERE id >= ? AND id < ? ORDER BY id ASC LIMIT 100",
                &[Datum::Int64(2100), Datum::Int64(2200)],
                150,
            )
            .expect("should route range to node 3");
        assert_eq!(nid3, 3);
        assert_eq!(ep3.base, "http://127.0.0.1:8003");

        // Cross-partition range [900, 1100) -> returns None (use primary)
        assert!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE id >= 900 AND id < 1100",
                    &[],
                    150,
                )
                .is_none()
        );

        // Same-partition multi-row INSERT -> routes directly to partition leader (node 2)
        let (bnid, _) = cache
            .resolve_leader(
                "default",
                "bench",
                "INSERT INTO bench_kv VALUES (1100, 'a'), (1200, 'b'), (1999, 'c')",
                &[],
                150,
            )
            .expect("same-partition batch insert should route to node 2");
        assert_eq!(bnid, 2);

        // Cross-partition multi-row INSERT -> returns None (use primary)
        assert!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "INSERT INTO bench_kv VALUES (1100, 'a'), (2100, 'b')",
                    &[],
                    150,
                )
                .is_none()
        );

        // Hash ModInt: 7 % 3 == 1 -> c1 (node 2)
        let (hnid, _) = cache
            .resolve_leader(
                "default",
                "bench",
                "SELECT id FROM bench_hash WHERE id = 7",
                &[],
                150,
            )
            .expect("hash route");
        assert_eq!(hnid, 2);

        // Cooldown suppresses leader 2 until expiry, falling back cleanly to primary.
        cache.mark_cooldown(2, 5000);
        assert!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_hash WHERE id = 7",
                    &[],
                    200,
                )
                .is_none()
        );
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_hash WHERE id = 7",
                    &[],
                    5000,
                )
                .map(|(id, _)| id),
            Some(2)
        );
    }

    #[test]
    fn peer_url_normalization_enforces_scheme_and_origin() {
        assert_eq!(
            normalize_peer_url("https://10.0.0.2:8002", "https").as_deref(),
            Some("https://10.0.0.2:8002")
        );
        // Downgrade from https to http must be rejected.
        assert_eq!(normalize_peer_url("http://10.0.0.2:8002", "https"), None);
        // Embedded credentials or path must be rejected.
        assert_eq!(
            normalize_peer_url("http://user:pass@10.0.0.2:8002", "http"),
            None
        );
        assert_eq!(
            normalize_peer_url("http://10.0.0.2:8002/evil", "http"),
            None
        );
    }

    // MEDIUM-3 & HIGH-3: INSERT VALUES (? + k, ?) never double-increments `pidx`, and
    // UnsignedBigInt HASH routing encodes with Datum::UInt64 matching PartitionSpec::route_values.
    #[test]
    fn insert_expr_param_rewind_and_unsigned_bigint_hash_routing() {
        for v in [0i64, 1, 42, 999, 123_456_789] {
            let probe = extract_route_probe(
                "INSERT INTO t (a, id) VALUES (? + 1, ?)",
                "bench",
                &[Datum::Int64(7), Datum::Int64(v)],
            );
            assert_eq!(
                probe,
                Some(SqlRouteProbe::Insert {
                    db: "bench".into(),
                    table: "t".into(),
                    cols: Some(vec!["a".into(), "id".into()]),
                    rows: vec![vec![None, Some(v)]],
                }),
                "MEDIUM-3: pidx must rewind when `? + 1` is not a bare placeholder"
            );
        }
        let cache = RouteCache::new("http://127.0.0.1:8001");
        let hints = RouteHints {
            catalog_version: 1,
            nodes: BTreeMap::from([
                (1, "http://127.0.0.1:8001".into()),
                (2, "http://127.0.0.1:8002".into()),
            ]),
            cell_leaders: BTreeMap::from([("c0".into(), 1), ("c1".into(), 2)]),
            tables: vec![TableRouteHint {
                db: "d".into(),
                table: "ub".into(),
                col: "id".into(),
                unsigned_bigint: true,
                strategy: RouteStrategyHint::Hash {
                    algo_mod_int: false,
                    num_partitions: 2,
                },
                placements: vec![(0, "c0".into()), (1, "c1".into())],
            }],
        };
        cache.update("default", hints, 100);
        for key in 0..32i64 {
            let mut buf = BytesMut::with_capacity(16);
            encode_datum_memcomparable(&Datum::UInt64(key as u64), &mut buf);
            let exp_pid = (partition_hash_fmix64(&buf) % 2) as u32;
            let resolved = cache
                .resolve_leader(
                    "default",
                    "d",
                    "SELECT id FROM ub WHERE id = ?",
                    &[Datum::Int64(key)],
                    200,
                )
                .map(|(nid, _)| nid);
            let exp_nid = if exp_pid == 1 { Some(2) } else { None };
            assert_eq!(resolved, exp_nid, "HIGH-3: UnsignedBigInt route mismatch for key={key}");
        }
    }

    #[test]
    fn refresh_claim_drop_guard_and_cooldown_accelerates_refresh_and_filters_peers() {
        let cache = RouteCache::new("http://127.0.0.1:8001");
        // Dropping an unfinished RefreshClaim (e.g. task panic/abort) must release `refreshing`.
        let claim = cache.try_claim_refresh("default", 100).expect("claim 1");
        assert!(cache.try_claim_refresh("default", 100).is_none());
        drop(claim);
        let claim2 = cache
            .try_claim_refresh("default", 100)
            .expect("drop guard must release refreshing flag");
        let hints = RouteHints {
            catalog_version: 2,
            nodes: BTreeMap::from([
                (1, "http://127.0.0.1:8001".into()),
                (2, "http://127.0.0.1:8002".into()),
                (3, "http://127.0.0.1:8003".into()),
            ]),
            cell_leaders: BTreeMap::from([("c0".into(), 1), ("c1".into(), 2)]),
            tables: vec![TableRouteHint {
                db: "d".into(),
                table: "t".into(),
                col: "id".into(),
                unsigned_bigint: false,
                strategy: RouteStrategyHint::Hash {
                    algo_mod_int: true,
                    num_partitions: 2,
                },
                placements: vec![(0, "c0".into()), (1, "c1".into())],
            }],
        };
        cache.apply_claimed(claim2, hints, 100);
        // Normal refresh window suppresses immediate re-claim (100 + 3000 = 3100).
        assert!(cache.try_claim_refresh("default", 200).is_none());
        // Healthy peers excluding primary should return nodes 2 and 3.
        let peers = cache.healthy_peers(Some("default"), "http://127.0.0.1:8001", 200, 0);
        assert_eq!(
            peers.iter().map(|p| p.base.as_str()).collect::<Vec<_>>(),
            vec!["http://127.0.0.1:8002", "http://127.0.0.1:8003"]
        );
        // Marking node 2 cooled down accelerates refresh (`next_refresh_ms = 0`) and excludes it.
        cache.mark_cooldown(2, 5_200);
        assert!(
            cache.try_claim_refresh("default", 200).is_some(),
            "cooldown must accelerate topology refresh immediately"
        );
        assert!(cache.is_endpoint_cooled_down("http://127.0.0.1:8002", 200));
        let peers_after = cache.healthy_peers(Some("default"), "http://127.0.0.1:8001", 200, 0);
        assert_eq!(
            peers_after.iter().map(|p| p.base.as_str()).collect::<Vec<_>>(),
            vec!["http://127.0.0.1:8003"]
        );
        // Endpoint cooldown by URL also blocks resolve_leader for that node.
        cache.mark_endpoint_cooldown("http://127.0.0.1:8003", 5_200);
        assert!(
            cache
                .healthy_peers(Some("default"), "http://127.0.0.1:8001", 200, 0)
                .is_empty()
        );
    }
}
