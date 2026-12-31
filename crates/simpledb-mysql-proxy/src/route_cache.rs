//! Lightweight Native-cluster partition-leader routing cache for `simpledb-mysql-proxy`.
//!
//! Periodically refreshes `/v1/topology/routes` in the background and resolves the current
//! Raft leader for stateless auto-commit queries and 0-RTT transaction affinity either:
//! - in O(1) directly from an AST-bound [`RouteTemplate`] cached on `PreparedStmt` (zero SQL
//!   re-parsing on `COM_STMT_EXECUTE`), or
//! - via a zero-AST [`simpledb_common::sql_lex::SqlLexer`] probe for `COM_QUERY` and fallback
//!   prepared statements.

use crate::upstream::EndpointUrls;
use simpledb_common::Datum;
use simpledb_common::native::{
    RouteHints, RouteKeySlot, RouteTemplate, RouteTemplateKind, TableRouteHint,
    partition_for_hint, partition_range_ids_for_hint,
};
use simpledb_common::sql_lex::{
    LexConfig, Op, Punct, SqlLexer, Token, TokenKind, unquote_backtick, unquote_double,
    unquote_single,
};
use std::collections::HashMap;
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

const REFRESH_INTERVAL_MS: u64 = 3_000;
const ERROR_BACKOFF_MS: u64 = 5_000;
const MAX_MULTI_POINT_COMBINATIONS: usize = 64;
const MAX_INSERT_PROBE_ROWS: usize = 512;

struct TableRouteEntry {
    hint: TableRouteHint,
    cols_lower: Vec<String>,
    cell_by_part: HashMap<u32, String>,
}

impl TableRouteEntry {
    fn from_hint(hint: TableRouteHint) -> Self {
        let cols_lower = hint
            .effective_columns()
            .into_iter()
            .map(str::to_ascii_lowercase)
            .collect();
        let cell_by_part: HashMap<u32, String> = hint.placements.iter().cloned().collect();
        Self {
            hint,
            cols_lower,
            cell_by_part,
        }
    }

    fn cell_for_values(&self, vals: &[Datum]) -> Option<&str> {
        let pid = partition_for_hint(&self.hint, vals)?;
        self.cell_by_part.get(&pid).map(String::as_str)
    }

    fn cell_for_range(
        &self,
        lo: &Datum,
        lo_inclusive: bool,
        hi: &Datum,
        hi_inclusive: bool,
    ) -> Option<&str> {
        let pids = partition_range_ids_for_hint(&self.hint, lo, lo_inclusive, hi, hi_inclusive)?;
        let first_pid = *pids.first()?;
        let first_cell = self.cell_by_part.get(&first_pid)?.as_str();
        for pid in pids.iter().skip(1) {
            if self.cell_by_part.get(pid).map(String::as_str) != Some(first_cell) {
                return None;
            }
        }
        Some(first_cell)
    }

    fn cell_for_where(&self, preds: &[ColPredicate]) -> Option<&str> {
        let arity = self.cols_lower.len();
        if arity == 0 {
            return None;
        }
        let mut eq_vals: Vec<Option<&Datum>> = vec![None; arity];
        let mut in_vals: Vec<Option<&[Datum]>> = vec![None; arity];
        let mut range_lo: Option<(&Datum, bool)> = None;
        let mut range_hi: Option<(&Datum, bool)> = None;

        for p in preds {
            match p {
                ColPredicate::Eq { col, val } => {
                    if let Some(idx) = self.cols_lower.iter().position(|c| c == col)
                        && eq_vals[idx].is_none()
                    {
                        eq_vals[idx] = Some(val);
                    }
                }
                ColPredicate::In { col, vals } => {
                    if !vals.is_empty()
                        && vals.len() <= MAX_MULTI_POINT_COMBINATIONS
                        && let Some(idx) = self.cols_lower.iter().position(|c| c == col)
                        && in_vals[idx].is_none()
                    {
                        in_vals[idx] = Some(vals.as_slice());
                    }
                }
                ColPredicate::Lower {
                    col,
                    val,
                    inclusive,
                } if arity == 1 && self.cols_lower[0] == *col && range_lo.is_none() => {
                    range_lo = Some((val, *inclusive));
                }
                ColPredicate::Upper {
                    col,
                    val,
                    inclusive,
                } if arity == 1 && self.cols_lower[0] == *col && range_hi.is_none() => {
                    range_hi = Some((val, *inclusive));
                }
                _ => {}
            }
        }

        // 1. Exact point match across all partition columns.
        if eq_vals.iter().all(Option::is_some) {
            if arity == 1 {
                return self.cell_for_values(std::slice::from_ref(eq_vals[0].unwrap()));
            }
            let tuple: Vec<Datum> = eq_vals.into_iter().map(|v| v.unwrap().clone()).collect();
            return self.cell_for_values(&tuple);
        }

        // 2. Same-cell multi-point (`IN` or composite `Eq` + `IN`).
        if eq_vals
            .iter()
            .zip(in_vals.iter())
            .all(|(eq, ins)| eq.is_some() || ins.is_some())
        {
            let mut total = 1usize;
            let mut domains: Vec<Vec<&Datum>> = Vec::with_capacity(arity);
            for (eq, ins) in eq_vals.into_iter().zip(in_vals) {
                let dom: Vec<&Datum> = match eq {
                    Some(v) => vec![v],
                    None => ins?.iter().collect(),
                };
                total = total.checked_mul(dom.len())?;
                if total == 0 || total > MAX_MULTI_POINT_COMBINATIONS {
                    return None;
                }
                domains.push(dom);
            }
            if arity == 1 {
                let mut cell: Option<&str> = None;
                for v in &domains[0] {
                    let c = self.cell_for_values(std::slice::from_ref(v))?;
                    match cell {
                        None => cell = Some(c),
                        Some(prev) if prev != c => return None,
                        _ => {}
                    }
                }
                return cell;
            }
            let mut tuples: Vec<Vec<Datum>> = vec![Vec::with_capacity(arity)];
            for dom in domains {
                let mut next = Vec::with_capacity(tuples.len() * dom.len());
                for pfx in &tuples {
                    for &d in &dom {
                        let mut row = pfx.clone();
                        row.push(d.clone());
                        next.push(row);
                    }
                }
                tuples = next;
            }
            let first_cell = self.cell_for_values(tuples.first()?)?;
            for t in tuples.iter().skip(1) {
                if self.cell_for_values(t)? != first_cell {
                    return None;
                }
            }
            return Some(first_cell);
        }

        // 3. Single-column bounded range (`>=`/`>` + `<=`/`<` or `BETWEEN`).
        if arity == 1
            && let (Some((lo, lo_inc)), Some((hi, hi_inc))) = (range_lo, range_hi)
        {
            return self.cell_for_range(lo, lo_inc, hi, hi_inc);
        }

        None
    }

    fn cell_for_insert(
        &self,
        cols: Option<&[String]>,
        rows: &[Vec<Option<Datum>>],
    ) -> Option<&str> {
        let arity = self.cols_lower.len();
        if arity == 0 || rows.is_empty() {
            return None;
        }
        let positions: Vec<usize> = match cols {
            Some(cs) => self
                .cols_lower
                .iter()
                .map(|pc| cs.iter().position(|c| c == pc))
                .collect::<Option<Vec<_>>>()?,
            None if arity == 1 => vec![0],
            None => return None,
        };
        let mut first_cell: Option<&str> = None;
        let mut tuple = Vec::with_capacity(arity);
        for row in rows {
            let cell = if arity == 1 {
                let val = row.get(positions[0])?.as_ref()?;
                self.cell_for_values(std::slice::from_ref(val))?
            } else {
                tuple.clear();
                for &p in &positions {
                    tuple.push(row.get(p)?.as_ref()?.clone());
                }
                self.cell_for_values(&tuple)?
            };
            match first_cell {
                None => first_cell = Some(cell),
                Some(prev) if prev != cell => return None,
                _ => {}
            }
        }
        first_cell
    }

    fn cell_for_template(&self, tpl: &RouteTemplate, params: &[Datum]) -> Option<&str> {
        let arity = self.cols_lower.len();
        if arity == 0 {
            return None;
        }
        if !tpl.columns.is_empty()
            && (tpl.columns.len() != arity
                || !tpl
                    .columns
                    .iter()
                    .zip(self.cols_lower.iter())
                    .all(|(a, b)| a.eq_ignore_ascii_case(b)))
        {
            return None;
        }
        fn eval_slot<'a>(slot: &'a RouteKeySlot, params: &'a [Datum]) -> Option<&'a Datum> {
            match slot {
                RouteKeySlot::Param(idx) => params.get(*idx),
                RouteKeySlot::Literal(d) => Some(d),
            }
        }
        match tpl.kind {
            RouteTemplateKind::Point => {
                if tpl.key_slots.len() != arity {
                    return None;
                }
                if arity == 1 {
                    let v = eval_slot(&tpl.key_slots[0], params)?;
                    self.cell_for_values(std::slice::from_ref(v))
                } else {
                    let tuple: Vec<Datum> = tpl
                        .key_slots
                        .iter()
                        .map(|s| eval_slot(s, params).cloned())
                        .collect::<Option<Vec<_>>>()?;
                    self.cell_for_values(&tuple)
                }
            }
            RouteTemplateKind::SameCellMultiPoint { arity: tpl_arity } => {
                if tpl_arity != arity
                    || tpl.key_slots.is_empty()
                    || !tpl.key_slots.len().is_multiple_of(arity)
                {
                    return None;
                }
                let mut first_cell: Option<&str> = None;
                let mut tuple = Vec::with_capacity(arity);
                for chunk in tpl.key_slots.chunks_exact(arity) {
                    let cell = if arity == 1 {
                        let v = eval_slot(&chunk[0], params)?;
                        self.cell_for_values(std::slice::from_ref(v))?
                    } else {
                        tuple.clear();
                        for s in chunk {
                            tuple.push(eval_slot(s, params)?.clone());
                        }
                        self.cell_for_values(&tuple)?
                    };
                    match first_cell {
                        None => first_cell = Some(cell),
                        Some(prev) if prev != cell => return None,
                        _ => {}
                    }
                }
                first_cell
            }
            RouteTemplateKind::Range {
                lo_inclusive,
                hi_inclusive,
            } => {
                if arity != 1 || tpl.key_slots.len() != 2 {
                    return None;
                }
                let lo = eval_slot(&tpl.key_slots[0], params)?;
                let hi = eval_slot(&tpl.key_slots[1], params)?;
                self.cell_for_range(lo, lo_inclusive, hi, hi_inclusive)
            }
        }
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
            let key = (t.db.to_ascii_lowercase(), t.table.to_ascii_lowercase());
            tables.insert(key, TableRouteEntry::from_hint(t));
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

    fn finish_cell_route(
        &self,
        snap: &RouteSnapshot,
        cell: &str,
        now_ms: u64,
    ) -> Option<(u64, Arc<EndpointUrls>)> {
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

    /// Resolve a non-primary leader `EndpointUrls` in O(1) directly from an AST-bound
    /// [`RouteTemplate`] cached on `PreparedStmt` (zero SQL re-parsing!).
    pub(crate) fn resolve_leader_from_template(
        &self,
        tenant: &str,
        tpl: &RouteTemplate,
        params: &[Datum],
        now_ms: u64,
    ) -> Option<(u64, Arc<EndpointUrls>)> {
        let slot = self.tenants.read().ok()?.get(tenant).cloned()?;
        let snap = slot.state.read().ok()?.clone()?;
        if snap.tables.is_empty() || snap.nodes.len() <= 1 {
            return None;
        }
        let entry = snap
            .tables
            .get(&(tpl.db.to_ascii_lowercase(), tpl.table.to_ascii_lowercase()))?;
        let cell = entry.cell_for_template(tpl, params)?;
        self.finish_cell_route(&snap, cell, now_ms)
    }

    /// Resolve a non-primary leader `EndpointUrls` for a stateless query via lexical SQL probing,
    /// or `None` to use primary.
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
            SqlRouteProbe::Where { db, table, preds } => {
                let entry = snap.tables.get(&(db, table))?;
                entry.cell_for_where(&preds)?
            }
            SqlRouteProbe::Insert {
                db,
                table,
                cols,
                rows,
            } => {
                let entry = snap.tables.get(&(db, table))?;
                entry.cell_for_insert(cols.as_deref(), &rows)?
            }
        };
        self.finish_cell_route(&snap, cell, now_ms)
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

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ColPredicate {
    Eq { col: String, val: Datum },
    In { col: String, vals: Vec<Datum> },
    Lower { col: String, val: Datum, inclusive: bool },
    Upper { col: String, val: Datum, inclusive: bool },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SqlRouteProbe {
    Where {
        db: String,
        table: String,
        preds: Vec<ColPredicate>,
    },
    Insert {
        db: String,
        table: String,
        cols: Option<Vec<String>>,
        rows: Vec<Vec<Option<Datum>>>,
    },
}

fn read_ident(lex: &mut SqlLexer<'_>, sql: &str) -> Option<String> {
    let tok = lex.next_token()?;
    match tok.kind {
        TokenKind::Word => Some(tok.slice(sql).to_ascii_lowercase()),
        TokenKind::BacktickIdent { terminated: true } => {
            unquote_backtick(tok.slice(sql)).map(|s| s.to_ascii_lowercase())
        }
        TokenKind::DoubleQuoted { terminated: true } => {
            unquote_double(tok.slice(sql), false).map(|s| s.to_ascii_lowercase())
        }
        _ => None,
    }
}

fn read_table_name(lex: &mut SqlLexer<'_>, sql: &str, default_db: &str) -> Option<(String, String)> {
    let first = read_ident(lex, sql)?;
    if matches!(lex.peek().map(|t| t.kind), Some(TokenKind::Punct(Punct::Dot))) {
        let _ = lex.next_token();
        let second = read_ident(lex, sql)?;
        Some((first, second))
    } else {
        Some((default_db.to_ascii_lowercase(), first))
    }
}

fn is_clause_end_kw(w: &str) -> bool {
    w.eq_ignore_ascii_case("ORDER")
        || w.eq_ignore_ascii_case("GROUP")
        || w.eq_ignore_ascii_case("HAVING")
        || w.eq_ignore_ascii_case("LIMIT")
        || w.eq_ignore_ascii_case("FOR")
        || w.eq_ignore_ascii_case("LOCK")
        || w.eq_ignore_ascii_case("INTO")
        || w.eq_ignore_ascii_case("UNION")
        || w.eq_ignore_ascii_case("INTERSECT")
        || w.eq_ignore_ascii_case("EXCEPT")
        || w.eq_ignore_ascii_case("WINDOW")
}

fn is_table_alias_stop_kw(w: &str) -> bool {
    w.eq_ignore_ascii_case("WHERE")
        || w.eq_ignore_ascii_case("SET")
        || w.eq_ignore_ascii_case("JOIN")
        || w.eq_ignore_ascii_case("INNER")
        || w.eq_ignore_ascii_case("LEFT")
        || w.eq_ignore_ascii_case("RIGHT")
        || w.eq_ignore_ascii_case("CROSS")
        || w.eq_ignore_ascii_case("STRAIGHT_JOIN")
        || w.eq_ignore_ascii_case("NATURAL")
        || w.eq_ignore_ascii_case("USE")
        || w.eq_ignore_ascii_case("FORCE")
        || w.eq_ignore_ascii_case("IGNORE")
        || w.eq_ignore_ascii_case("ON")
        || is_clause_end_kw(w)
}

fn read_opt_alias(lex: &mut SqlLexer<'_>, sql: &str) -> Option<String> {
    let saved = *lex;
    let tok = lex.next_token()?;
    if tok.is_word_ci(sql, "AS") {
        return read_ident(lex, sql);
    }
    if tok.kind == TokenKind::Word && !is_table_alias_stop_kw(tok.slice(sql)) {
        return Some(tok.slice(sql).to_ascii_lowercase());
    }
    if matches!(tok.kind, TokenKind::BacktickIdent { terminated: true }) {
        return unquote_backtick(tok.slice(sql)).map(|s| s.to_ascii_lowercase());
    }
    *lex = saved;
    None
}

fn read_col_ref(
    lex: &mut SqlLexer<'_>,
    sql: &str,
    table: &str,
    alias: Option<&str>,
) -> Option<String> {
    let saved = *lex;
    let first = read_ident(lex, sql)?;
    // Reject SQL keywords that cannot be bare column names in predicate position.
    if first == "not"
        || first == "null"
        || first == "true"
        || first == "false"
        || first == "and"
        || first == "or"
        || first == "exists"
        || first == "case"
        || first == "date"
        || first == "timestamp"
    {
        *lex = saved;
        return None;
    }
    if matches!(lex.peek().map(|t| t.kind), Some(TokenKind::Punct(Punct::Dot))) {
        let _ = lex.next_token();
        let second = read_ident(lex, sql)?;
        if matches!(lex.peek().map(|t| t.kind), Some(TokenKind::Punct(Punct::Dot))) {
            // 3-part `db.table.col`
            let _ = lex.next_token();
            let third = read_ident(lex, sql)?;
            if second == table || alias.is_some_and(|a| second == a) {
                return Some(third);
            }
            *lex = saved;
            return None;
        }
        if first == table || alias.is_some_and(|a| first == a) {
            return Some(second);
        }
        *lex = saved;
        return None;
    }
    // Reject function calls like `fn(x) = 1`.
    if matches!(
        lex.peek().map(|t| t.kind),
        Some(TokenKind::Punct(Punct::LParen))
    ) {
        *lex = saved;
        return None;
    }
    Some(first)
}

fn is_expr_continuation(tok: Option<Token>) -> bool {
    matches!(
        tok.map(|t| t.kind),
        Some(
            TokenKind::Op(
                Op::Plus
                    | Op::Minus
                    | Op::Star
                    | Op::Slash
                    | Op::Percent
                    | Op::Pipe2
                    | Op::Amp2
                    | Op::Amp
                    | Op::Pipe
                    | Op::Caret
                    | Op::Shl
                    | Op::Shr
                    | Op::Arrow
                    | Op::Arrow2
            ) | TokenKind::Punct(Punct::Dot | Punct::LParen)
        )
    )
}

fn parse_int_literal(sql: &str, bytes: &[u8], start: usize, end: usize) -> Option<Datum> {
    let s = &sql[start..end];
    let body = s.strip_prefix('-').or_else(|| s.strip_prefix('+')).unwrap_or(s);
    if body.is_empty()
        || !body.bytes().all(|c| c.is_ascii_digit())
        || bytes
            .get(end)
            .is_some_and(|&c| c == b'.' || c.is_ascii_alphanumeric() || c == b'_')
    {
        return None;
    }
    if let Ok(v) = s.parse::<i64>() {
        Some(Datum::Int64(v))
    } else if !s.starts_with('-')
        && let Ok(u) = body.parse::<u64>()
    {
        Some(Datum::UInt64(u))
    } else {
        None
    }
}

fn read_datum_or_param(
    lex: &mut SqlLexer<'_>,
    sql: &str,
    params: &[Datum],
    pidx: &mut usize,
) -> Option<Datum> {
    let saved_lex = *lex;
    let saved_pidx = *pidx;
    let bytes = sql.as_bytes();
    let tok = lex.next_token()?;
    let val = match tok.kind {
        TokenKind::Placeholder => {
            let p = params.get(*pidx)?.clone();
            *pidx += 1;
            p
        }
        TokenKind::SingleQuoted { terminated: true } => {
            // Reject adjacent string concatenation `'a' 'b'`.
            if matches!(
                lex.peek().map(|t| t.kind),
                Some(TokenKind::SingleQuoted { .. })
            ) {
                *lex = saved_lex;
                *pidx = saved_pidx;
                return None;
            }
            Datum::String(unquote_single(tok.slice(sql), false)?.into_owned())
        }
        TokenKind::Number => parse_int_literal(sql, bytes, tok.start, tok.end)?,
        TokenKind::Op(Op::Minus | Op::Plus) => {
            let num = lex.next_token()?;
            if num.kind != TokenKind::Number {
                *lex = saved_lex;
                *pidx = saved_pidx;
                return None;
            }
            parse_int_literal(sql, bytes, tok.start, num.end)?
        }
        TokenKind::Word => {
            let w = tok.slice(sql);
            if w.eq_ignore_ascii_case("NULL") {
                Datum::Null
            } else if w.eq_ignore_ascii_case("TRUE") {
                Datum::Bool(true)
            } else if w.eq_ignore_ascii_case("FALSE") {
                Datum::Bool(false)
            } else if (w.eq_ignore_ascii_case("DATE") || w.eq_ignore_ascii_case("TIMESTAMP"))
                && let Some(str_tok) = lex.peek()
                && matches!(str_tok.kind, TokenKind::SingleQuoted { terminated: true })
            {
                let _ = lex.next_token();
                Datum::String(unquote_single(str_tok.slice(sql), false)?.into_owned())
            } else {
                *lex = saved_lex;
                *pidx = saved_pidx;
                return None;
            }
        }
        _ => {
            *lex = saved_lex;
            *pidx = saved_pidx;
            return None;
        }
    };
    // Reject compound expressions like `? + 1` or `1 * 2`.
    if is_expr_continuation(lex.peek()) {
        *lex = saved_lex;
        *pidx = saved_pidx;
        return None;
    }
    Some(val)
}

fn is_conjunct_boundary(tok: Option<Token>, sql: &str, stop_at_rparen: bool) -> bool {
    match tok {
        None => true,
        Some(t) => match t.kind {
            TokenKind::Punct(Punct::Semi) => true,
            TokenKind::Punct(Punct::RParen) => stop_at_rparen,
            TokenKind::Word => {
                let w = t.slice(sql);
                w.eq_ignore_ascii_case("AND") || is_clause_end_kw(w)
            }
            _ => false,
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn try_parse_atomic_predicate(
    lex: &mut SqlLexer<'_>,
    sql: &str,
    table: &str,
    alias: Option<&str>,
    params: &[Datum],
    pidx: &mut usize,
    stop_at_rparen: bool,
    out: &mut Vec<ColPredicate>,
) -> bool {
    let saved_lex = *lex;
    let saved_pidx = *pidx;

    // Form A: `<col> <op> <val>` | `<col> BETWEEN <lo> AND <hi>` | `<col> IN (<v1>, ...)`
    if let Some(col) = read_col_ref(lex, sql, table, alias)
        && let Some(op_tok) = lex.next_token()
    {
        match op_tok.kind {
            TokenKind::Op(op @ (Op::Eq | Op::Lt | Op::Le | Op::Gt | Op::Ge)) => {
                if let Some(val) = read_datum_or_param(lex, sql, params, pidx)
                    && is_conjunct_boundary(lex.peek(), sql, stop_at_rparen)
                {
                    let pred = match op {
                        Op::Eq => ColPredicate::Eq { col, val },
                        Op::Gt => ColPredicate::Lower {
                            col,
                            val,
                            inclusive: false,
                        },
                        Op::Ge => ColPredicate::Lower {
                            col,
                            val,
                            inclusive: true,
                        },
                        Op::Lt => ColPredicate::Upper {
                            col,
                            val,
                            inclusive: false,
                        },
                        Op::Le => ColPredicate::Upper {
                            col,
                            val,
                            inclusive: true,
                        },
                        _ => unreachable!(),
                    };
                    out.push(pred);
                    return true;
                }
            }
            TokenKind::Word if op_tok.slice(sql).eq_ignore_ascii_case("BETWEEN") => {
                if let Some(lo) = read_datum_or_param(lex, sql, params, pidx)
                    && lex.next_token().is_some_and(|t| t.is_word_ci(sql, "AND"))
                    && let Some(hi) = read_datum_or_param(lex, sql, params, pidx)
                    && is_conjunct_boundary(lex.peek(), sql, stop_at_rparen)
                {
                    out.push(ColPredicate::Lower {
                        col: col.clone(),
                        val: lo,
                        inclusive: true,
                    });
                    out.push(ColPredicate::Upper {
                        col,
                        val: hi,
                        inclusive: true,
                    });
                    return true;
                }
            }
            TokenKind::Word if op_tok.slice(sql).eq_ignore_ascii_case("IN") => {
                if matches!(
                    lex.next_token().map(|t| t.kind),
                    Some(TokenKind::Punct(Punct::LParen))
                ) {
                    let mut vals = Vec::new();
                    let mut ok = true;
                    loop {
                        if vals.len() >= MAX_MULTI_POINT_COMBINATIONS {
                            ok = false;
                            break;
                        }
                        let Some(v) = read_datum_or_param(lex, sql, params, pidx) else {
                            ok = false;
                            break;
                        };
                        vals.push(v);
                        match lex.next_token().map(|t| t.kind) {
                            Some(TokenKind::Punct(Punct::Comma)) => continue,
                            Some(TokenKind::Punct(Punct::RParen)) => break,
                            _ => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok
                        && !vals.is_empty()
                        && is_conjunct_boundary(lex.peek(), sql, stop_at_rparen)
                    {
                        out.push(ColPredicate::In { col, vals });
                        return true;
                    }
                }
            }
            _ => {}
        }
    }

    // Rewind and try Form B (flipped operand order): `<val> <op> <col>` (e.g. `42 = id`, `? <= id`).
    *lex = saved_lex;
    *pidx = saved_pidx;
    if let Some(val) = read_datum_or_param(lex, sql, params, pidx)
        && let Some(op_tok) = lex.next_token()
        && let TokenKind::Op(op @ (Op::Eq | Op::Lt | Op::Le | Op::Gt | Op::Ge)) = op_tok.kind
        && let Some(col) = read_col_ref(lex, sql, table, alias)
        && is_conjunct_boundary(lex.peek(), sql, stop_at_rparen)
    {
        let pred = match op {
            Op::Eq => ColPredicate::Eq { col, val },
            // `val < col`  <=>  `col > val`
            Op::Lt => ColPredicate::Lower {
                col,
                val,
                inclusive: false,
            },
            // `val <= col` <=>  `col >= val`
            Op::Le => ColPredicate::Lower {
                col,
                val,
                inclusive: true,
            },
            // `val > col`  <=>  `col < val`
            Op::Gt => ColPredicate::Upper {
                col,
                val,
                inclusive: false,
            },
            // `val >= col` <=>  `col <= val`
            Op::Ge => ColPredicate::Upper {
                col,
                val,
                inclusive: true,
            },
            _ => unreachable!(),
        };
        out.push(pred);
        return true;
    }

    *lex = saved_lex;
    *pidx = saved_pidx;
    false
}

/// Skip an unrecognized conjunct up to the next top-level `AND`, closing `)` (if inside a
/// paren group), or end of `WHERE` clause, while accurately counting skipped `?` placeholders.
fn skip_conjunct(lex: &mut SqlLexer<'_>, sql: &str, pidx: &mut usize, stop_at_rparen: bool) {
    let mut depth = 0usize;
    let mut pending_between_and = false;
    while let Some(tok) = lex.peek() {
        match tok.kind {
            TokenKind::Punct(Punct::LParen) => {
                depth += 1;
                let _ = lex.next_token();
            }
            TokenKind::Punct(Punct::RParen) => {
                if depth == 0 {
                    if stop_at_rparen {
                        break;
                    }
                    let _ = lex.next_token();
                    break;
                }
                depth -= 1;
                let _ = lex.next_token();
            }
            TokenKind::Punct(Punct::Semi) if depth == 0 => break,
            TokenKind::Word if depth == 0 => {
                let w = tok.slice(sql);
                if w.eq_ignore_ascii_case("BETWEEN") {
                    pending_between_and = true;
                    let _ = lex.next_token();
                } else if w.eq_ignore_ascii_case("AND") {
                    if pending_between_and {
                        pending_between_and = false;
                        let _ = lex.next_token();
                    } else {
                        break;
                    }
                } else if is_clause_end_kw(w) {
                    break;
                } else {
                    let _ = lex.next_token();
                }
            }
            TokenKind::Placeholder => {
                *pidx += 1;
                let _ = lex.next_token();
            }
            _ => {
                let _ = lex.next_token();
            }
        }
    }
}

/// Check whether a parenthesized group (starting right after `(`) contains any top-level
/// `OR`/`XOR` before its matching `)`. Returns `Some(true)` if pure `AND`-conjunction,
/// `Some(false)` if it contains `OR`/`XOR`, or `None` if unbalanced.
fn check_paren_group_has_no_or(lex: SqlLexer<'_>, sql: &str) -> Option<bool> {
    let mut scan = lex;
    let mut depth = 0usize;
    while let Some(tok) = scan.next_token() {
        match tok.kind {
            TokenKind::Punct(Punct::LParen) => depth += 1,
            TokenKind::Punct(Punct::RParen) => {
                if depth == 0 {
                    return Some(true);
                }
                depth -= 1;
            }
            TokenKind::Word if depth == 0 => {
                let w = tok.slice(sql);
                if w.eq_ignore_ascii_case("OR") || w.eq_ignore_ascii_case("XOR") {
                    return Some(false);
                }
            }
            _ => {}
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn parse_conjunction_stream(
    lex: &mut SqlLexer<'_>,
    sql: &str,
    table: &str,
    alias: Option<&str>,
    params: &[Datum],
    pidx: &mut usize,
    stop_at_rparen: bool,
    out: &mut Vec<ColPredicate>,
    depth_limit: u8,
) {
    while let Some(tok) = lex.peek() {
        if tok.kind == TokenKind::Punct(Punct::Semi)
            || (stop_at_rparen && tok.kind == TokenKind::Punct(Punct::RParen))
            || (tok.kind == TokenKind::Word && is_clause_end_kw(tok.slice(sql)))
        {
            break;
        }
        if tok.kind == TokenKind::Punct(Punct::LParen) && depth_limit > 0 {
            let saved_lex = *lex;
            let saved_pidx = *pidx;
            let _ = lex.next_token(); // consume `(`
            if check_paren_group_has_no_or(*lex, sql) == Some(true) {
                let before_len = out.len();
                parse_conjunction_stream(
                    lex,
                    sql,
                    table,
                    alias,
                    params,
                    pidx,
                    true,
                    out,
                    depth_limit - 1,
                );
                if matches!(
                    lex.next_token().map(|t| t.kind),
                    Some(TokenKind::Punct(Punct::RParen))
                ) && is_conjunct_boundary(lex.peek(), sql, stop_at_rparen)
                {
                    if let Some(next) = lex.peek()
                        && next.is_word_ci(sql, "AND")
                    {
                        let _ = lex.next_token();
                        continue;
                    }
                    break;
                }
                // Paren group was followed by an operator (e.g. `(a + b) = 1`) -> rewind & skip!
                out.truncate(before_len);
            }
            *lex = saved_lex;
            *pidx = saved_pidx;
            skip_conjunct(lex, sql, pidx, stop_at_rparen);
        } else if !try_parse_atomic_predicate(
            lex,
            sql,
            table,
            alias,
            params,
            pidx,
            stop_at_rparen,
            out,
        ) {
            skip_conjunct(lex, sql, pidx, stop_at_rparen);
        }
        if let Some(next) = lex.peek()
            && next.is_word_ci(sql, "AND")
        {
            let _ = lex.next_token();
            continue;
        }
        break;
    }
}

fn parse_where_probe(
    lex: &mut SqlLexer<'_>,
    sql: &str,
    db: String,
    table: String,
    alias: Option<&str>,
    params: &[Datum],
    mut pidx: usize,
) -> Option<SqlRouteProbe> {
    // Reject top-level OR / XOR inside WHERE and any top-level set operation (`UNION`/`INTERSECT`/`EXCEPT`).
    {
        let mut scan = *lex;
        let mut depth = 0usize;
        let mut in_where = true;
        while let Some(tok) = scan.next_token() {
            match tok.kind {
                TokenKind::Punct(Punct::LParen) => depth += 1,
                TokenKind::Punct(Punct::RParen) => {
                    depth = depth.checked_sub(1)?;
                }
                TokenKind::Word if depth == 0 => {
                    let w = tok.slice(sql);
                    if w.eq_ignore_ascii_case("UNION")
                        || w.eq_ignore_ascii_case("INTERSECT")
                        || w.eq_ignore_ascii_case("EXCEPT")
                    {
                        return None;
                    }
                    if in_where {
                        if w.eq_ignore_ascii_case("OR") || w.eq_ignore_ascii_case("XOR") {
                            return None;
                        }
                        if is_clause_end_kw(w) {
                            in_where = false;
                        }
                    }
                }
                _ => {}
            }
        }
        if depth != 0 || scan.had_unterminated_comment() {
            return None;
        }
    }

    let mut preds = Vec::new();
    parse_conjunction_stream(lex, sql, &table, alias, params, &mut pidx, false, &mut preds, 8);
    if preds.is_empty() || lex.had_unterminated_comment() {
        return None;
    }
    Some(SqlRouteProbe::Where { db, table, preds })
}

fn skip_insert_value_expr(lex: &mut SqlLexer<'_>, pidx: &mut usize) -> Option<()> {
    let mut depth = 0usize;
    while let Some(tok) = lex.peek() {
        match tok.kind {
            TokenKind::Punct(Punct::LParen) => {
                depth += 1;
                let _ = lex.next_token();
            }
            TokenKind::Punct(Punct::RParen) => {
                if depth == 0 {
                    return Some(());
                }
                depth -= 1;
                let _ = lex.next_token();
            }
            TokenKind::Punct(Punct::Comma) if depth == 0 => return Some(()),
            TokenKind::Placeholder => {
                *pidx += 1;
                let _ = lex.next_token();
            }
            TokenKind::SingleQuoted { terminated: false }
            | TokenKind::DoubleQuoted { terminated: false }
            | TokenKind::BacktickIdent { terminated: false } => return None,
            _ => {
                let _ = lex.next_token();
            }
        }
    }
    None
}

fn parse_insert_probe(
    lex: &mut SqlLexer<'_>,
    sql: &str,
    default_db: &str,
    params: &[Datum],
) -> Option<SqlRouteProbe> {
    // Optional modifiers: LOW_PRIORITY | DELAYED | HIGH_PRIORITY, IGNORE, INTO
    while let Some(tok) = lex.peek() {
        if tok.kind == TokenKind::Word
            && (tok.is_word_ci(sql, "LOW_PRIORITY")
                || tok.is_word_ci(sql, "DELAYED")
                || tok.is_word_ci(sql, "HIGH_PRIORITY")
                || tok.is_word_ci(sql, "IGNORE"))
        {
            let _ = lex.next_token();
        } else {
            break;
        }
    }
    if lex.peek().is_some_and(|t| t.is_word_ci(sql, "INTO")) {
        let _ = lex.next_token();
    }
    let (db, table) = read_table_name(lex, sql, default_db)?;

    // Form A: `INSERT [IGNORE] [INTO] t SET c1 = v1, c2 = v2 [ON DUPLICATE KEY UPDATE ...]`
    if lex.peek().is_some_and(|t| t.is_word_ci(sql, "SET")) {
        let _ = lex.next_token();
        let mut cols = Vec::new();
        let mut vals = Vec::new();
        let mut pidx = 0usize;
        loop {
            let col = read_ident(lex, sql)?;
            if !matches!(lex.next_token().map(|t| t.kind), Some(TokenKind::Op(Op::Eq))) {
                return None;
            }
            let saved_lex = *lex;
            let saved_pidx = pidx;
            let val = if let Some(v) = read_datum_or_param(lex, sql, params, &mut pidx)
                && (matches!(
                    lex.peek().map(|t| t.kind),
                    None | Some(TokenKind::Punct(Punct::Comma | Punct::Semi))
                ) || lex.peek().is_some_and(|t| t.is_word_ci(sql, "ON")))
            {
                Some(v)
            } else {
                *lex = saved_lex;
                pidx = saved_pidx;
                let mut depth = 0usize;
                while let Some(tok) = lex.peek() {
                    match tok.kind {
                        TokenKind::Punct(Punct::LParen) => {
                            depth += 1;
                            let _ = lex.next_token();
                        }
                        TokenKind::Punct(Punct::RParen) => {
                            depth = depth.checked_sub(1)?;
                            let _ = lex.next_token();
                        }
                        TokenKind::Punct(Punct::Comma | Punct::Semi) if depth == 0 => break,
                        TokenKind::Word if depth == 0 && tok.is_word_ci(sql, "ON") => break,
                        TokenKind::Placeholder => {
                            pidx += 1;
                            let _ = lex.next_token();
                        }
                        _ => {
                            let _ = lex.next_token();
                        }
                    }
                }
                None
            };
            cols.push(col);
            vals.push(val);
            if matches!(lex.peek().map(|t| t.kind), Some(TokenKind::Punct(Punct::Comma))) {
                let _ = lex.next_token();
                continue;
            }
            break;
        }
        if !insert_tail_ok(lex, sql) {
            return None;
        }
        return Some(SqlRouteProbe::Insert {
            db,
            table,
            cols: Some(cols),
            rows: vec![vals],
        });
    }

    // Form B: `INSERT [IGNORE] [INTO] t [(cols)] VALUES (...), (...) [ON DUPLICATE KEY UPDATE ...]`
    let cols = if matches!(
        lex.peek().map(|t| t.kind),
        Some(TokenKind::Punct(Punct::LParen))
    ) {
        let _ = lex.next_token();
        let mut cs = Vec::new();
        loop {
            cs.push(read_ident(lex, sql)?);
            match lex.next_token()?.kind {
                TokenKind::Punct(Punct::Comma) => continue,
                TokenKind::Punct(Punct::RParen) => break,
                _ => return None,
            }
        }
        Some(cs)
    } else {
        None
    };

    let kw = lex.next_token()?;
    if !(kw.is_word_ci(sql, "VALUES") || kw.is_word_ci(sql, "VALUE")) {
        return None;
    }

    let mut rows = Vec::new();
    let mut pidx = 0usize;
    loop {
        if rows.len() >= MAX_INSERT_PROBE_ROWS
            || !matches!(
                lex.next_token().map(|t| t.kind),
                Some(TokenKind::Punct(Punct::LParen))
            )
        {
            return None;
        }
        let mut vals = Vec::new();
        loop {
            let saved_lex = *lex;
            let saved_pidx = pidx;
            if let Some(v) = read_datum_or_param(lex, sql, params, &mut pidx)
                && matches!(
                    lex.peek().map(|t| t.kind),
                    Some(TokenKind::Punct(Punct::Comma | Punct::RParen))
                )
            {
                vals.push(Some(v));
            } else {
                *lex = saved_lex;
                pidx = saved_pidx;
                skip_insert_value_expr(lex, &mut pidx)?;
                vals.push(None);
            }
            match lex.next_token()?.kind {
                TokenKind::Punct(Punct::Comma) => continue,
                TokenKind::Punct(Punct::RParen) => break,
                _ => return None,
            }
        }
        rows.push(vals);
        if matches!(lex.peek().map(|t| t.kind), Some(TokenKind::Punct(Punct::Comma))) {
            let _ = lex.next_token();
            continue;
        }
        break;
    }

    if !insert_tail_ok(lex, sql) || lex.had_unterminated_comment() {
        return None;
    }
    Some(SqlRouteProbe::Insert {
        db,
        table,
        cols,
        rows,
    })
}

fn insert_tail_ok(lex: &mut SqlLexer<'_>, sql: &str) -> bool {
    let Some(tok) = lex.peek() else {
        return true;
    };
    if tok.kind == TokenKind::Punct(Punct::Semi) {
        let _ = lex.next_token();
        return lex.next_token().is_none();
    }
    // MySQL 8.0+ `INSERT ... VALUES (...) AS new_alias ON DUPLICATE KEY UPDATE ...`
    if tok.is_word_ci(sql, "AS") {
        let _ = lex.next_token();
        if read_ident(lex, sql).is_none() {
            return false;
        }
        // Optional column alias list `(c1, c2)`
        if matches!(
            lex.peek().map(|t| t.kind),
            Some(TokenKind::Punct(Punct::LParen))
        ) {
            let _ = lex.next_token();
            let mut depth = 1usize;
            while let Some(t) = lex.next_token() {
                match t.kind {
                    TokenKind::Punct(Punct::LParen) => depth += 1,
                    TokenKind::Punct(Punct::RParen) => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                }
            }
            if depth != 0 {
                return false;
            }
        }
    }
    // Accept `ON DUPLICATE KEY UPDATE ...` cleanly.
    if let Some(t) = lex.peek()
        && t.is_word_ci(sql, "ON")
    {
        let _ = lex.next_token();
        return lex.next_token().is_some_and(|t2| t2.is_word_ci(sql, "DUPLICATE"));
    }
    false
}

/// Scan forward at paren depth 0 until `target_kw`, counting all `?` placeholders into `pidx`
/// and bailing if `reject_kw` or `,` (when `reject_comma`) appears at depth 0.
fn scan_to_top_keyword(
    lex: &mut SqlLexer<'_>,
    sql: &str,
    target_kw: &str,
    pidx: &mut usize,
    reject_comma: bool,
    reject_join: bool,
) -> Option<()> {
    let mut depth = 0usize;
    while let Some(tok) = lex.next_token() {
        match tok.kind {
            TokenKind::Punct(Punct::LParen) => depth += 1,
            TokenKind::Punct(Punct::RParen) => depth = depth.checked_sub(1)?,
            TokenKind::Placeholder => *pidx += 1,
            TokenKind::Punct(Punct::Comma) if depth == 0 && reject_comma => return None,
            TokenKind::Punct(Punct::Semi) if depth == 0 => return None,
            TokenKind::Word if depth == 0 => {
                let w = tok.slice(sql);
                if w.eq_ignore_ascii_case(target_kw) {
                    return Some(());
                }
                if w.eq_ignore_ascii_case("UNION")
                    || w.eq_ignore_ascii_case("INTERSECT")
                    || w.eq_ignore_ascii_case("EXCEPT")
                {
                    return None;
                }
                if reject_join
                    && (w.eq_ignore_ascii_case("JOIN") || w.eq_ignore_ascii_case("STRAIGHT_JOIN"))
                {
                    return None;
                }
            }
            _ => {}
        }
    }
    None
}

pub(crate) fn extract_route_probe(
    sql: &str,
    default_db: &str,
    params: &[Datum],
) -> Option<SqlRouteProbe> {
    if sql.len() > 8192 {
        return None;
    }
    let cfg = LexConfig::new().with_unwrap_conditional_comments(true);
    let mut lex = SqlLexer::with_config(sql, cfg);
    let first = lex.next_token()?;
    if lex.had_unterminated_comment() || first.kind != TokenKind::Word {
        return None;
    }
    let head = first.slice(sql);
    if head.eq_ignore_ascii_case("SELECT") {
        let mut pidx = 0usize;
        scan_to_top_keyword(&mut lex, sql, "FROM", &mut pidx, false, false)?;
        let (db, table) = read_table_name(&mut lex, sql, default_db)?;
        let alias = read_opt_alias(&mut lex, sql);
        // Reject comma-joins (`FROM a, b`) and `JOIN`s between table name and `WHERE`.
        scan_to_top_keyword(&mut lex, sql, "WHERE", &mut pidx, true, true)?;
        parse_where_probe(&mut lex, sql, db, table, alias.as_deref(), params, pidx)
    } else if head.eq_ignore_ascii_case("UPDATE") {
        while let Some(tok) = lex.peek() {
            if tok.is_word_ci(sql, "LOW_PRIORITY") || tok.is_word_ci(sql, "IGNORE") {
                let _ = lex.next_token();
            } else {
                break;
            }
        }
        let (db, table) = read_table_name(&mut lex, sql, default_db)?;
        let alias = read_opt_alias(&mut lex, sql);
        // Require `SET` immediately after single table target (rejects multi-table `UPDATE t1, t2` / `JOIN`).
        if !lex.next_token().is_some_and(|t| t.is_word_ci(sql, "SET")) {
            return None;
        }
        let mut pidx = 0usize;
        scan_to_top_keyword(&mut lex, sql, "WHERE", &mut pidx, false, false)?;
        parse_where_probe(&mut lex, sql, db, table, alias.as_deref(), params, pidx)
    } else if head.eq_ignore_ascii_case("DELETE") {
        while let Some(tok) = lex.peek() {
            if tok.is_word_ci(sql, "LOW_PRIORITY")
                || tok.is_word_ci(sql, "QUICK")
                || tok.is_word_ci(sql, "IGNORE")
            {
                let _ = lex.next_token();
            } else {
                break;
            }
        }
        if !lex.next_token().is_some_and(|t| t.is_word_ci(sql, "FROM")) {
            return None;
        }
        let (db, table) = read_table_name(&mut lex, sql, default_db)?;
        let alias = read_opt_alias(&mut lex, sql);
        let mut pidx = 0usize;
        scan_to_top_keyword(&mut lex, sql, "WHERE", &mut pidx, true, true)?;
        parse_where_probe(&mut lex, sql, db, table, alias.as_deref(), params, pidx)
    } else if head.eq_ignore_ascii_case("INSERT") {
        parse_insert_probe(&mut lex, sql, default_db, params)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;
    use simpledb_common::Collation;
    use simpledb_common::codec::{encode_datum_memcomparable, partition_hash_fmix64};
    use simpledb_common::native::{
        RouteKeyType, RouteStrategyHint, TableRouteHint, encode_route_datum_bytes,
    };
    use std::collections::BTreeMap;

    #[test]
    fn extracts_point_range_update_delete_and_insert_probes() {
        assert_eq!(
            extract_route_probe(
                "SELECT id, val FROM bench_kv WHERE id = ?",
                "bench",
                &[Datum::Int64(42)],
            ),
            Some(SqlRouteProbe::Where {
                db: "bench".into(),
                table: "bench_kv".into(),
                preds: vec![ColPredicate::Eq {
                    col: "id".into(),
                    val: Datum::Int64(42),
                }],
            })
        );
        assert_eq!(
            extract_route_probe(
                "UPDATE `bench`.`bench_kv` SET val = ?, cnt = cnt + 1 WHERE id = ?",
                "other",
                &[Datum::String("hello".into()), Datum::Int64(999)],
            ),
            Some(SqlRouteProbe::Where {
                db: "bench".into(),
                table: "bench_kv".into(),
                preds: vec![ColPredicate::Eq {
                    col: "id".into(),
                    val: Datum::Int64(999),
                }],
            })
        );
        assert_eq!(
            extract_route_probe("DELETE FROM bench_kv WHERE id = 77", "bench", &[]),
            Some(SqlRouteProbe::Where {
                db: "bench".into(),
                table: "bench_kv".into(),
                preds: vec![ColPredicate::Eq {
                    col: "id".into(),
                    val: Datum::Int64(77),
                }],
            })
        );
        assert_eq!(
            extract_route_probe(
                "SELECT id, grp FROM bench_kv WHERE id >= ? AND id < ? ORDER BY id ASC LIMIT 100",
                "bench",
                &[Datum::Int64(100), Datum::Int64(200)],
            ),
            Some(SqlRouteProbe::Where {
                db: "bench".into(),
                table: "bench_kv".into(),
                preds: vec![
                    ColPredicate::Lower {
                        col: "id".into(),
                        val: Datum::Int64(100),
                        inclusive: true,
                    },
                    ColPredicate::Upper {
                        col: "id".into(),
                        val: Datum::Int64(200),
                        inclusive: false,
                    },
                ],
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
                rows: vec![vec![
                    Some(Datum::Int64(3)),
                    Some(Datum::Int64(55)),
                    Some(Datum::String("x".into())),
                ]],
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
    fn handles_comments_reordered_and_flipped_parens_between_in_symmetric_range_and_insert_ignore_odku() {
        let cache = RouteCache::new("http://127.0.0.1:8001");
        let hints = RouteHints {
            catalog_version: 10,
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
            tables: vec![TableRouteHint {
                db: "bench".into(),
                table: "bench_kv".into(),
                col: "id".into(),
                unsigned_bigint: false,
                strategy: RouteStrategyHint::Range {
                    bounds: vec![(1000, 0), (2000, 1)],
                    max_partition: Some(2),
                },
                placements: vec![(0, "c0".into()), (1, "c1".into()), (2, "c2".into())],
            }],
        };
        cache.update("default", hints, 100);

        // Leading SQLCommenter + inline comments + reordered AND predicates (`status = 1 AND id = 1500`)
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "/*traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'*/ SELECT /* c */ id FROM bench_kv WHERE status = 1 AND id = 1500",
                    &[],
                    150,
                )
                .map(|(n, _)| n),
            Some(2)
        );

        // Flipped literal = column (`1500 = id`) and parenthesized predicate (`WHERE (id = 1500)`)
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE (status = 1) AND (1500 = id)",
                    &[],
                    150,
                )
                .map(|(n, _)| n),
            Some(2)
        );

        // Skipped complex conjunct containing `?` before partition predicate preserves param index
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE COALESCE(val, ?) = ? AND id = ?",
                    &[
                        Datum::String("a".into()),
                        Datum::String("b".into()),
                        Datum::Int64(2500),
                    ],
                    150,
                )
                .map(|(n, _)| n),
            Some(3)
        );

        // BETWEEN within single partition p1 [1100, 1999] -> node 2
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE id BETWEEN ? AND ?",
                    &[Datum::Int64(1100), Datum::Int64(1999)],
                    150,
                )
                .map(|(n, _)| n),
            Some(2)
        );
        // BETWEEN spanning p1..p2 -> None
        assert!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE id BETWEEN 1500 AND 2000",
                    &[],
                    150,
                )
                .is_none()
        );

        // IN (?, ?) same-cell -> routes to node 3; cross-cell -> None
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE status = 1 AND id IN (?, ?)",
                    &[Datum::Int64(2100), Datum::Int64(2900)],
                    150,
                )
                .map(|(n, _)| n),
            Some(3)
        );
        assert!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE id IN (?, ?)",
                    &[Datum::Int64(1500), Datum::Int64(2500)],
                    150,
                )
                .is_none()
        );

        // Symmetric reversed range: `id < ? AND id >= ?`
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "SELECT id FROM bench_kv WHERE id < ? AND id >= ?",
                    &[Datum::Int64(2000), Datum::Int64(1000)],
                    150,
                )
                .map(|(n, _)| n),
            Some(2)
        );

        // INSERT IGNORE + ON DUPLICATE KEY UPDATE
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "bench",
                    "/*cmt*/ INSERT IGNORE INTO bench_kv (val, id) VALUES ('v', ?) ON DUPLICATE KEY UPDATE val = ?",
                    &[Datum::Int64(1500), Datum::String("v2".into())],
                    150,
                )
                .map(|(n, _)| n),
            Some(2)
        );
    }

    #[test]
    fn routes_string_date_uint64_composite_keys_and_route_template_in_o1() {
        let cache = RouteCache::new("http://127.0.0.1:8001");
        let d2024 = simpledb_common::types::parse_date_str("2024-01-01").unwrap();
        let d2025 = simpledb_common::types::parse_date_str("2025-01-01").unwrap();
        let comp_hint = TableRouteHint {
            db: "app".into(),
            table: "events".into(),
            col: "tenant".into(),
            unsigned_bigint: false,
            strategy: RouteStrategyHint::HashMulti {
                columns: vec!["tenant".into(), "uid".into()],
                col_types: vec![
                    RouteKeyType::String {
                        collation_id: Collation::MysqlGeneralCi.id(),
                    },
                    RouteKeyType::UInt64,
                ],
                algo_mod_int: false,
                num_partitions: 3,
            },
            placements: vec![(0, "c0".into()), (1, "c1".into()), (2, "c2".into())],
        };
        let date_hint = TableRouteHint {
            db: "app".into(),
            table: "logs".into(),
            col: "dt".into(),
            unsigned_bigint: false,
            strategy: RouteStrategyHint::RangeBytes {
                columns: vec!["dt".into()],
                col_types: vec![RouteKeyType::Date],
                bounds: vec![
                    (vec![Some(encode_route_datum_bytes(&Datum::Date(d2024)))], 0),
                    (vec![Some(encode_route_datum_bytes(&Datum::Date(d2025)))], 1),
                ],
                max_partition: Some(2),
            },
            placements: vec![(0, "c0".into()), (1, "c1".into()), (2, "c2".into())],
        };
        // Find a UInt64 > i64::MAX whose composite hash with "acme" maps to partition 1 or 2 (non-primary).
        let big_u = (u64::MAX - 100..=u64::MAX)
            .find(|&u| {
                let p = partition_for_hint(
                    &comp_hint,
                    &[Datum::String("acme".into()), Datum::UInt64(u)],
                )
                .unwrap();
                p == 1 || p == 2
            })
            .unwrap();
        let expected_part = partition_for_hint(
            &comp_hint,
            &[Datum::String("acme".into()), Datum::UInt64(big_u)],
        )
        .unwrap();
        let expected_nid = u64::from(expected_part) + 1;

        let hints = RouteHints {
            catalog_version: 2,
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
            tables: vec![comp_hint, date_hint],
        };
        cache.update("default", hints, 100);

        // Lexical probe on composite (VARCHAR CI, UInt64 > i64::MAX)
        let sql = format!("SELECT payload FROM events WHERE uid = {big_u} AND tenant = 'ACME'");
        assert_eq!(
            cache
                .resolve_leader("default", "app", &sql, &[], 150)
                .map(|(n, _)| n),
            Some(expected_nid)
        );

        // Lexical probe on DATE range `[2024-02-01, 2024-12-31]` -> p1 -> node 2
        assert_eq!(
            cache
                .resolve_leader(
                    "default",
                    "app",
                    "SELECT * FROM logs WHERE dt >= '2024-02-01' AND dt < '2025-01-01'",
                    &[],
                    150,
                )
                .map(|(n, _)| n),
            Some(2)
        );

        // O(1) RouteTemplate resolution directly from binary params WITHOUT SQL text!
        let tpl = RouteTemplate {
            db: "app".into(),
            table: "events".into(),
            columns: vec!["tenant".into(), "uid".into()],
            kind: RouteTemplateKind::Point,
            key_slots: vec![
                RouteKeySlot::Literal(Datum::String("ACME".into())),
                RouteKeySlot::Param(1),
            ],
        };
        assert_eq!(
            cache
                .resolve_leader_from_template(
                    "default",
                    &tpl,
                    &[Datum::String("ignored".into()), Datum::UInt64(big_u)],
                    150,
                )
                .map(|(n, _)| n),
            Some(expected_nid)
        );

        // RouteTemplate Range for DATE table
        let date_tpl = RouteTemplate {
            db: "app".into(),
            table: "logs".into(),
            columns: vec!["dt".into()],
            kind: RouteTemplateKind::Range {
                lo_inclusive: true,
                hi_inclusive: false,
            },
            key_slots: vec![
                RouteKeySlot::Param(0),
                RouteKeySlot::Literal(Datum::Date(d2025)),
            ],
        };
        assert_eq!(
            cache
                .resolve_leader_from_template(
                    "default",
                    &date_tpl,
                    &[Datum::Date(d2024)],
                    150,
                )
                .map(|(n, _)| n),
            Some(2)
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
                    rows: vec![vec![None, Some(Datum::Int64(v))]],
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
