//! Public HTTP entrance. The Raft transport has a separate listener and credentials.
use super::{
    executor::NativeQueries,
    store::{CURRENT, Store},
    *,
};
use axum::{
    Json, Router,
    body::{Body, HttpBody},
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use simpledb_common::{
    config::{AuthConfig, TlsConfig},
    native::{
        GENERATION_MISMATCH, HEADER_CLUSTER, HEADER_GENERATION, Identity, RouteHints,
        RouteKeyType, RouteStrategyHint, TableRouteHint, encode_route_datum_bytes,
        encode_route_tuple_bytes,
    },
};
use simpledb_server::{AppState, ServerOptions, native::Running, protocol::ApiError, server, tls};
use std::net::SocketAddr;
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};

const READY_CHECK_TIMEOUT: Duration = Duration::from_secs(2);
const STARTUP_POLL_INTERVAL: Duration = Duration::from_millis(250);
const SHUTDOWN_JOIN_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_LIST_ROUTE_HINT_BOUNDS: usize = 4096;

fn allowed(path: &str) -> bool {
    matches!(
        path,
        "/v1/query"
            | "/v1/query/batch"
            | "/v1/query/stream"
            | "/v1/execute"
            | "/v1/schema"
            | "/v1/prepare"
            | "/v1/sessions"
            | "/v1/dump/sessions"
            | "/v1/metrics"
            | "/v1/auth/me"
            | "/v1/auth/oidc/config"
            | "/v1/recovery/lookup"
            | "/v1/topology/routes"
            | "/v1/admin/tenants"
    ) || [
        "/v1/prepare/",
        "/v1/tx/",
        "/v1/sessions/",
        "/v1/dump/sessions/",
        "/v1/admin/tenants/",
        "/v1/admin/diagnostics/",
        "/v1/admin/cluster/",
    ]
    .iter()
    .any(|p| path.starts_with(p))
}
fn bound(h: &HeaderMap, i: Identity) -> bool {
    let unique = |name: &'static str| {
        let mut values = h.get_all(name).iter();
        let first = values.next()?.to_str().ok()?;
        values.next().is_none().then_some(first)
    };
    i.matches(unique(HEADER_CLUSTER), unique(HEADER_GENERATION))
}
#[derive(Clone)]
struct IdentityHeaders {
    id: Identity,
    cluster: HeaderValue,
    generation: HeaderValue,
}
impl IdentityHeaders {
    fn new(id: Identity) -> Self {
        Self {
            id,
            cluster: id.cluster_uuid.to_string().parse().unwrap(),
            generation: id.generation.into(),
        }
    }
}
fn identify(mut res: Response, hdrs: &IdentityHeaders) -> Response {
    let h = res.headers_mut();
    h.insert(HEADER_CLUSTER, hdrs.cluster.clone());
    h.insert(HEADER_GENERATION, hdrs.generation.clone());
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}
async fn route_hints(
    State((app, store)): State<(AppState, Arc<Store>)>,
    h: HeaderMap,
) -> Result<Response, Response> {
    let tenant = server::native_authenticate_tenant(&app, &h)
        .await
        .map_err(IntoResponse::into_response)?;
    let c = &store.tx.cluster;
    // I-4 + HIGH-3: Use live cluster directory (falling back to bootstrap spec) so node URLs
    // stay fresh after membership replacements.
    let mut meta_reachable = true;
    let nodes = match c.directory().await {
        Ok(dir) => dir
            .nodes
            .into_iter()
            .map(|(id, n)| (id, n.sql))
            .collect(),
        Err(_) => {
            meta_reachable = false;
            c.spec
                .nodes
                .iter()
                .map(|n| (n.id, n.sql.clone()))
                .collect()
        }
    };
    let mut cell_leaders = std::collections::BTreeMap::new();
    for g in c.spec.groups().skip(1) {
        if let Some(peer) = c.net.peer(g.id) {
            let lid = peer.leader_id();
            if lid != 0 {
                cell_leaders.insert(g.name.clone(), lid);
            }
        }
    }
    let mut catalog_version = 0u64;
    let mut tables = Vec::new();
    // Refresh the catalog snapshot via the active frame when Meta is reachable so
    // `/v1/topology/routes` never serves an indefinitely stale catalog after DDL or
    // partition splits executed on another node (even under `allow_lazy`).
    let cat = if let Ok(f) = store::frame() {
        if let Ok(r) = f.read() {
            Some(r.cat.clone())
        } else if meta_reachable {
            match f.ensure_read().await {
                Ok(r) => Some(r.cat.clone()),
                Err(_) => store.cached_catalog(),
            }
        } else {
            store.cached_catalog()
        }
    } else {
        store.cached_catalog()
    };
    if let Some(cat) = cat {
        catalog_version = cat.version;
        for ((tid, _), meta) in &cat.by_id {
            if *tid != tenant.tenant_id {
                continue;
            }
            // I-4: Enforce RBAC database/table visibility so restricted principals cannot
            // enumerate unrelated schemas, RANGE boundaries, or partition placements.
            if !tenant.can_see_database(&meta.db_name)
                || !tenant.can_see_table(&meta.db_name, &meta.schema.name)
            {
                continue;
            }
            if let Some(hint) = build_table_route_hint(meta) {
                tables.push(hint);
            }
        }
    }
    Ok(Json(RouteHints {
        catalog_version,
        nodes,
        cell_leaders,
        tables,
    })
    .into_response())
}
const MYSQL_TO_DAYS_UNIX_EPOCH: i64 = 719_528;
const MYSQL_TO_SECONDS_UNIX_EPOCH: i64 = MYSQL_TO_DAYS_UNIX_EPOCH * 86_400;
const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SEC;

fn collation_normalizes_to_bytes(col: simpledb_common::Collation) -> bool {
    matches!(col.normalize_str(""), simpledb_common::Datum::Bytes(_))
}

/// Coerce a partition bound or list value stored in `PartitionSpec` into the exact canonical
/// `Datum` form expected by `partition_for_hint` before `encode_datum_memcomparable`.
fn coerce_spec_datum(
    d: &simpledb_common::Datum,
    kt: &RouteKeyType,
    allow_null: bool,
) -> Option<simpledb_common::Datum> {
    if d.is_null() {
        return allow_null.then_some(simpledb_common::Datum::Null);
    }
    if let RouteKeyType::String { collation_id } = kt {
        let col = simpledb_common::Collation::from_id(*collation_id)
            .unwrap_or(simpledb_common::Collation::Utf8mb4Bin);
        if matches!(d, simpledb_common::Datum::Bytes(_)) && collation_normalizes_to_bytes(col) {
            // DDL (`eval_range_bound_sql`) already normalized string bounds/list entries
            // into canonical collation sort-key `Datum::Bytes`.
            return Some(d.clone());
        }
    }
    kt.coerce_datum(d)
}

/// Returns `true` iff `PartitionSpec::route_values` for a single-column `HashAlgo::ModInt`
/// always falls through to `partition_hash_fmix64` for every coerced value of `kt`.
fn mod_int_single_col_matches_fmix(kt: &RouteKeyType) -> bool {
    match kt {
        RouteKeyType::Date | RouteKeyType::Timestamp | RouteKeyType::Bytes => true,
        RouteKeyType::String { collation_id } => {
            let col = simpledb_common::Collation::from_id(*collation_id)
                .unwrap_or(simpledb_common::Collation::Utf8mb4Bin);
            collation_normalizes_to_bytes(col)
        }
        // `Datum::String("42").as_i64()`, `Datum::Decimal(_).as_i64()`, and `Datum::Bool(_).as_i64()`
        // return `Some(_)` in `PartitionSpec::route_values`, whereas `HashMulti` hashes them.
        RouteKeyType::Int64
        | RouteKeyType::UInt64
        | RouteKeyType::Decimal
        | RouteKeyType::Bool => false,
    }
}

fn cmp_opt_bound_bytes(a: &Option<Vec<u8>>, b: &Option<Vec<u8>>) -> std::cmp::Ordering {
    match (a, b) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Greater, // MAXVALUE > any concrete value
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some(x), Some(y)) => x.as_slice().cmp(y.as_slice()),
    }
}

fn cmp_bound_bytes_tuples(a: &[Option<Vec<u8>>], b: &[Option<Vec<u8>>]) -> std::cmp::Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = cmp_opt_bound_bytes(x, y);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

/// Exact inverse of `civil_from_unix_days` for January 1 of `year` (Howard Hinnant's algorithm).
fn unix_days_from_year_start(year: i64) -> Option<i64> {
    if !(-5_000_000..=5_000_000).contains(&year) {
        return None;
    }
    let y = year - 1;
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + 306;
    Some(era * 146_097 + (doe as i64) - 719_468)
}

/// Smallest integer `q` such that `q * d >= n` (for `d > 0`), without intermediate overflow.
fn ceil_div_i64(n: i64, d: i64) -> Option<i64> {
    debug_assert!(d > 0);
    n.div_euclid(d)
        .checked_add(i64::from(n.rem_euclid(d) != 0))
}

/// Convert an integer `RANGE(expr(col))` exclusive upper bound `bound` into an exact equivalent
/// raw-column exclusive upper bound `Datum` for `kt`, such that `expr(x) < bound` iff `x < result`.
fn translate_range_expr_bound(
    expr: simpledb_catalog::RangeExpr,
    kt: &RouteKeyType,
    bound: i64,
) -> Option<simpledb_common::Datum> {
    use simpledb_catalog::RangeExpr;
    match (expr, kt) {
        (RangeExpr::Year, RouteKeyType::Date) => {
            let days = i32::try_from(unix_days_from_year_start(bound)?).ok()?;
            Some(simpledb_common::Datum::Date(days))
        }
        (RangeExpr::Year, RouteKeyType::Timestamp) => {
            let days = unix_days_from_year_start(bound)?;
            let us = days.checked_mul(MICROS_PER_DAY)?;
            Some(simpledb_common::Datum::Timestamp(us))
        }
        (RangeExpr::ToDays, RouteKeyType::Date) => {
            let days = i32::try_from(bound.checked_sub(MYSQL_TO_DAYS_UNIX_EPOCH)?).ok()?;
            Some(simpledb_common::Datum::Date(days))
        }
        (RangeExpr::ToDays, RouteKeyType::Timestamp) => {
            let days = bound.checked_sub(MYSQL_TO_DAYS_UNIX_EPOCH)?;
            let us = days.checked_mul(MICROS_PER_DAY)?;
            Some(simpledb_common::Datum::Timestamp(us))
        }
        (RangeExpr::ToSeconds, RouteKeyType::Date) => {
            let mysql_days = ceil_div_i64(bound, 86_400)?;
            let days = i32::try_from(mysql_days.checked_sub(MYSQL_TO_DAYS_UNIX_EPOCH)?).ok()?;
            Some(simpledb_common::Datum::Date(days))
        }
        (RangeExpr::ToSeconds, RouteKeyType::Timestamp) => {
            let unix_secs = bound.checked_sub(MYSQL_TO_SECONDS_UNIX_EPOCH)?;
            let us = unix_secs.checked_mul(MICROS_PER_SEC)?;
            Some(simpledb_common::Datum::Timestamp(us))
        }
        (RangeExpr::UnixTimestamp, RouteKeyType::Date) => {
            let days = i32::try_from(ceil_div_i64(bound, 86_400)?).ok()?;
            Some(simpledb_common::Datum::Date(days))
        }
        (RangeExpr::UnixTimestamp, RouteKeyType::Timestamp) => {
            let us = bound.checked_mul(MICROS_PER_SEC)?;
            Some(simpledb_common::Datum::Timestamp(us))
        }
        // `RangeExpr::Month` is non-monotonic; other combinations are unsupported.
        _ => None,
    }
}

fn resolve_route_columns(
    schema: &simpledb_catalog::TableSchema,
    columns: &[String],
) -> Option<(Vec<RouteKeyType>, bool)> {
    if columns.is_empty() {
        return None;
    }
    let mut col_types = Vec::with_capacity(columns.len());
    for c in columns {
        let ci = schema.column_index(c)?;
        let col_def = &schema.columns[ci];
        col_types.push(RouteKeyType::from_data_type(
            &col_def.data_type,
            col_def.collation,
        )?);
    }
    let unsigned_bigint = matches!(col_types[0], RouteKeyType::UInt64);
    Some((col_types, unsigned_bigint))
}

type IntRangeBounds = (Vec<(i64, u32)>, Option<u32>);

fn build_int_range_bounds(
    ranges: &[simpledb_catalog::RangePartitionDef],
) -> Option<IntRangeBounds> {
    if ranges.is_empty() {
        return None;
    }
    let mut bounds = Vec::with_capacity(ranges.len());
    let mut max_partition = None;
    for r in ranges {
        if max_partition.is_some() {
            return None;
        }
        match &r.upper_bound {
            Some(d) => {
                if d.is_null() {
                    return None;
                }
                let simpledb_common::Datum::Int64(v) = RouteKeyType::Int64.coerce_datum(d)? else {
                    return None;
                };
                bounds.push((v, r.partition_id));
            }
            None => max_partition = Some(r.partition_id),
        }
    }
    bounds.sort_by_key(|&(ub, _)| ub);
    Some((bounds, max_partition))
}

/// Decompose a single-column `Int64` LIST spec with a `DEFAULT` partition into legacy
/// `RouteStrategyHint::Range` exclusive upper-bound intervals when 100% exact parity holds
/// across all `i64` values and `NULL`. Returns `None` to fall back to `ListBytes`.
fn try_build_legacy_int_list_range_hint(
    lists: &[simpledb_catalog::ListPartitionDef],
) -> Option<RouteStrategyHint> {
    let mut pairs: Vec<(i64, u32)> = Vec::new();
    let mut default_pid = None;
    for l in lists {
        if l.is_default {
            if default_pid.is_some() {
                return None;
            }
            default_pid = Some(l.partition_id);
        }
        for tup in &l.values {
            if tup.len() != 1 {
                return None;
            }
            if tup[0].is_null() {
                if !l.is_default {
                    return None;
                }
                continue;
            }
            let simpledb_common::Datum::Int64(v) = RouteKeyType::Int64.coerce_datum(&tup[0])?
            else {
                return None;
            };
            if v == i64::MIN && !l.is_default {
                // `RouteStrategyHint::Range` routes `NULL` to `bounds[0]`, which would collide
                // with `i64::MIN`'s partition instead of `DEFAULT`.
                return None;
            }
            pairs.push((v, l.partition_id));
        }
    }
    let dp = default_pid?;
    pairs.sort_unstable_by_key(|&(v, _)| v);
    if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
        return None;
    }
    let mut bounds: Vec<(i64, u32)> = Vec::new();
    let mut max_partition = Some(dp);
    let mut i = 0;
    while i < pairs.len() {
        let (start_v, pid) = pairs[i];
        let mut end_v = start_v;
        while i + 1 < pairs.len()
            && pairs[i + 1].1 == pid
            && end_v.checked_add(1) == Some(pairs[i + 1].0)
        {
            i += 1;
            end_v = pairs[i].0;
        }
        // Gap before `start_v` routes to `DEFAULT` (no gap exists below `i64::MIN`).
        if start_v > i64::MIN && bounds.last().is_none_or(|&(prev_ub, _)| prev_ub < start_v) {
            bounds.push((start_v, dp));
        }
        if let Some(ub) = end_v.checked_add(1) {
            bounds.push((ub, pid));
        } else {
            max_partition = Some(pid);
        }
        if bounds.len() > MAX_LIST_ROUTE_HINT_BOUNDS {
            return None;
        }
        i += 1;
    }
    Some(RouteStrategyHint::Range {
        bounds,
        max_partition,
    })
}

fn build_list_bytes_hint(
    columns: &[String],
    col_types: Vec<RouteKeyType>,
    lists: &[simpledb_catalog::ListPartitionDef],
) -> Option<RouteStrategyHint> {
    if lists.is_empty() {
        return None;
    }
    let arity = columns.len();
    let mut entries: Vec<(Vec<u8>, u32)> = Vec::new();
    let mut default_partition = None;
    for l in lists {
        if l.is_default {
            if default_partition.is_some() {
                return None;
            }
            default_partition = Some(l.partition_id);
        }
        for tup in &l.values {
            if tup.len() != arity {
                return None;
            }
            let mut coerced = Vec::with_capacity(arity);
            for (d, kt) in tup.iter().zip(col_types.iter()) {
                coerced.push(coerce_spec_datum(d, kt, true)?);
            }
            entries.push((encode_route_tuple_bytes(&coerced), l.partition_id));
            if entries.len() > MAX_LIST_ROUTE_HINT_BOUNDS {
                return None;
            }
        }
    }
    if entries.is_empty() && default_partition.is_none() {
        return None;
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    if entries
        .windows(2)
        .any(|w| w[0].0 == w[1].0 && w[0].1 != w[1].1)
    {
        return None;
    }
    entries.dedup_by(|a, b| a.0 == b.0);
    Some(RouteStrategyHint::ListBytes {
        columns: columns.to_vec(),
        col_types,
        entries,
        default_partition,
    })
}

pub(crate) fn build_table_route_hint(
    meta: &simpledb_catalog::GlobalTableMeta,
) -> Option<TableRouteHint> {
    let part = meta.schema.partition.as_ref()?;
    let (col, unsigned_bigint, strategy) = match &part.strategy {
        simpledb_catalog::PartitionStrategy::Hash {
            columns,
            algo,
            num_partitions,
        } => {
            if *num_partitions == 0 {
                return None;
            }
            let (col_types, unsigned_bigint) = resolve_route_columns(&meta.schema, columns)?;
            let col = columns[0].clone();
            if columns.len() == 1
                && matches!(col_types[0], RouteKeyType::Int64 | RouteKeyType::UInt64)
            {
                (
                    col,
                    unsigned_bigint,
                    RouteStrategyHint::Hash {
                        algo_mod_int: *algo == simpledb_catalog::HashAlgo::ModInt,
                        num_partitions: *num_partitions,
                    },
                )
            } else {
                if columns.len() == 1
                    && *algo == simpledb_catalog::HashAlgo::ModInt
                    && !mod_int_single_col_matches_fmix(&col_types[0])
                {
                    return None;
                }
                (
                    col,
                    unsigned_bigint,
                    RouteStrategyHint::HashMulti {
                        columns: columns.clone(),
                        col_types,
                        algo_mod_int: false,
                        num_partitions: *num_partitions,
                    },
                )
            }
        }
        simpledb_catalog::PartitionStrategy::Key {
            columns,
            num_partitions,
        } => {
            if *num_partitions == 0 {
                return None;
            }
            let (col_types, unsigned_bigint) = resolve_route_columns(&meta.schema, columns)?;
            let col = columns[0].clone();
            if columns.len() == 1
                && matches!(col_types[0], RouteKeyType::Int64 | RouteKeyType::UInt64)
            {
                (
                    col,
                    unsigned_bigint,
                    RouteStrategyHint::Hash {
                        algo_mod_int: false,
                        num_partitions: *num_partitions,
                    },
                )
            } else {
                (
                    col,
                    unsigned_bigint,
                    RouteStrategyHint::HashMulti {
                        columns: columns.clone(),
                        col_types,
                        algo_mod_int: false,
                        num_partitions: *num_partitions,
                    },
                )
            }
        }
        simpledb_catalog::PartitionStrategy::Range { column, ranges } => {
            let (col_types, unsigned_bigint) =
                resolve_route_columns(&meta.schema, std::slice::from_ref(column))?;
            if matches!(col_types[0], RouteKeyType::Int64) {
                let (bounds, max_partition) = build_int_range_bounds(ranges)?;
                (
                    column.clone(),
                    false,
                    RouteStrategyHint::Range {
                        bounds,
                        max_partition,
                    },
                )
            } else {
                if ranges.is_empty() {
                    return None;
                }
                let mut bounds = Vec::with_capacity(ranges.len());
                let mut max_partition = None;
                for r in ranges {
                    if max_partition.is_some() {
                        return None;
                    }
                    match &r.upper_bound {
                        Some(d) => {
                            let coerced = coerce_spec_datum(d, &col_types[0], false)?;
                            bounds.push((
                                vec![Some(encode_route_datum_bytes(&coerced))],
                                r.partition_id,
                            ));
                        }
                        None => max_partition = Some(r.partition_id),
                    }
                }
                bounds.sort_by(|a, b| cmp_bound_bytes_tuples(&a.0, &b.0));
                (
                    column.clone(),
                    unsigned_bigint,
                    RouteStrategyHint::RangeBytes {
                        columns: vec![column.clone()],
                        col_types,
                        bounds,
                        max_partition,
                    },
                )
            }
        }
        simpledb_catalog::PartitionStrategy::RangeExpr {
            column,
            expr,
            ranges,
        } => {
            let (col_types, unsigned_bigint) =
                resolve_route_columns(&meta.schema, std::slice::from_ref(column))?;
            if *expr == simpledb_catalog::RangeExpr::Year
                && matches!(col_types[0], RouteKeyType::Int64 | RouteKeyType::UInt64)
            {
                // Identity mapping for `YEAR(col)` when `col` is `YEAR` or integer-typed.
                let (bounds, max_partition) = build_int_range_bounds(ranges)?;
                (
                    column.clone(),
                    unsigned_bigint,
                    RouteStrategyHint::Range {
                        bounds,
                        max_partition,
                    },
                )
            } else if matches!(col_types[0], RouteKeyType::Date | RouteKeyType::Timestamp) {
                let (raw_bounds, max_partition) = build_int_range_bounds(ranges)?;
                let mut bounds: Vec<(Vec<Option<Vec<u8>>>, u32)> =
                    Vec::with_capacity(raw_bounds.len());
                for (raw_ub, pid) in raw_bounds {
                    let translated = translate_range_expr_bound(*expr, &col_types[0], raw_ub)?;
                    let enc = vec![Some(encode_route_datum_bytes(&translated))];
                    // If two distinct sub-day integer bounds (e.g. `TO_SECONDS` on `DATE`)
                    // collapse onto the exact same discrete column bound, the later partition
                    // is unreachable and omitting it preserves exact point & range parity.
                    if bounds
                        .last()
                        .is_some_and(|(prev, _)| prev.as_slice() == enc.as_slice())
                    {
                        continue;
                    }
                    bounds.push((enc, pid));
                }
                (
                    column.clone(),
                    false,
                    RouteStrategyHint::RangeBytes {
                        columns: vec![column.clone()],
                        col_types,
                        bounds,
                        max_partition,
                    },
                )
            } else {
                return None;
            }
        }
        simpledb_catalog::PartitionStrategy::RangeColumns { columns, ranges } => {
            if ranges.is_empty() {
                return None;
            }
            let (col_types, unsigned_bigint) = resolve_route_columns(&meta.schema, columns)?;
            let col = columns[0].clone();
            if columns.len() == 1 && matches!(col_types[0], RouteKeyType::Int64) {
                let mut bounds = Vec::with_capacity(ranges.len());
                let mut max_partition = None;
                for r in ranges {
                    if r.upper_bounds.len() != 1 || max_partition.is_some() {
                        return None;
                    }
                    match &r.upper_bounds[0] {
                        Some(d) => {
                            if d.is_null() {
                                return None;
                            }
                            let simpledb_common::Datum::Int64(v) =
                                RouteKeyType::Int64.coerce_datum(d)?
                            else {
                                return None;
                            };
                            bounds.push((v, r.partition_id));
                        }
                        None => max_partition = Some(r.partition_id),
                    }
                }
                bounds.sort_by_key(|&(ub, _)| ub);
                (
                    col,
                    false,
                    RouteStrategyHint::Range {
                        bounds,
                        max_partition,
                    },
                )
            } else {
                let arity = columns.len();
                let mut bounds = Vec::with_capacity(ranges.len());
                let mut max_partition = None;
                for r in ranges {
                    if r.upper_bounds.len() != arity || max_partition.is_some() {
                        return None;
                    }
                    if r.upper_bounds.iter().all(Option::is_none) {
                        max_partition = Some(r.partition_id);
                    } else {
                        let mut enc_tuple = Vec::with_capacity(arity);
                        for (opt_d, kt) in r.upper_bounds.iter().zip(col_types.iter()) {
                            match opt_d {
                                None => enc_tuple.push(None),
                                Some(d) => {
                                    let coerced = coerce_spec_datum(d, kt, false)?;
                                    enc_tuple.push(Some(encode_route_datum_bytes(&coerced)));
                                }
                            }
                        }
                        bounds.push((enc_tuple, r.partition_id));
                    }
                }
                bounds.sort_by(|a, b| cmp_bound_bytes_tuples(&a.0, &b.0));
                (
                    col,
                    unsigned_bigint,
                    RouteStrategyHint::RangeBytes {
                        columns: columns.clone(),
                        col_types,
                        bounds,
                        max_partition,
                    },
                )
            }
        }
        simpledb_catalog::PartitionStrategy::List { columns, lists, .. } => {
            let (col_types, unsigned_bigint) = resolve_route_columns(&meta.schema, columns)?;
            let col = columns[0].clone();
            let strategy = if columns.len() == 1 && matches!(col_types[0], RouteKeyType::Int64) {
                if let Some(legacy_range) = try_build_legacy_int_list_range_hint(lists) {
                    legacy_range
                } else {
                    build_list_bytes_hint(columns, col_types, lists)?
                }
            } else {
                build_list_bytes_hint(columns, col_types, lists)?
            };
            (col, unsigned_bigint, strategy)
        }
    };
    let placements = part
        .ordered_active_placements()
        .into_iter()
        .map(|p| (p.partition_id, p.cell_id.clone()))
        .collect();
    Some(TableRouteHint {
        db: meta.db_name.clone(),
        table: meta.schema.name.clone(),
        col,
        unsigned_bigint,
        strategy,
        placements,
    })
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lookup {
    source: Identity,
    scope: String,
    key: String,
    digest: String,
}
async fn lookup(
    State((app, id)): State<(AppState, Identity)>,
    h: HeaderMap,
    body: Body,
) -> Result<Response, Response> {
    server::native_authenticate(&app, &h, false)
        .await
        .map_err(IntoResponse::into_response)?;
    let raw = server::read_body_limited(body, 64 << 10)
        .await
        .map_err(IntoResponse::into_response)?;
    let q: Lookup = Json::<Lookup>::from_bytes(&raw)
        .map(|j| j.0)
        .map_err(IntoResponse::into_response)?;
    if q.source.cluster_uuid != id.cluster_uuid
        || q.source.generation == 0
        || q.source.generation > id.generation
    {
        return Err(ApiError(DbError::SemanticError(
            "unrecognized receipt source".into(),
        ))
        .into_response());
    }
    let found = server::native_receipt(q.source, &app, &h, &q.scope, &q.key, &q.digest)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok(Json(match found {
        Some((lsn, body)) => {
            json!({"source":q.source,"state":"found","source_lsn":lsn,"result":body})
        }
        None => json!({"source":q.source,"state":"unknown"}),
    })
    .into_response())
}
fn record_gate_reject(
    app: &AppState,
    path: &str,
    method: &str,
    t0: std::time::Instant,
    resp: Response,
    err_cat: Option<&'static str>,
) -> Response {
    let route = simpledb_server::metrics::normalize_http_route(path);
    let dur_us = t0.elapsed().as_micros() as u64;
    app.metrics
        .record_http_request(route, method, resp.status().as_u16(), dur_us);
    if let Some(cat) = err_cat.or_else(|| {
        resp.extensions()
            .get::<simpledb_server::protocol::ErrorMetricCategory>()
            .map(|c| c.0)
    }) {
        app.metrics.record_error(cat);
    }
    resp
}
async fn gate(
    State((store, app, hdrs)): State<(Arc<Store>, AppState, IdentityHeaders)>,
    mut req: Request,
    next: Next,
) -> Response {
    let gate_t0 = std::time::Instant::now();
    let id = hdrs.id;
    req.headers_mut()
        .remove(simpledb_server::signed_auth::HDR_SIGNED_TENANT);
    let path = req.uri().path().to_owned();
    let method_str = req.method().as_str().to_owned();
    if req.method() == Method::GET && path == "/v1/ready" {
        let check = tokio::time::timeout(READY_CHECK_TIMEOUT, store.tx.cluster.recovery()).await;
        if !matches!(check, Ok(Ok(ref r)) if r.retirement.is_none() && store.tx.cluster.accepts_sql() && r.active.is_some() && r.ready.is_some())
        {
            let resp = record_gate_reject(
                &app,
                &path,
                &method_str,
                gate_t0,
                StatusCode::SERVICE_UNAVAILABLE.into_response(),
                Some("busy"),
            );
            return identify(resp, &hdrs);
        }
    }
    if req.method() == Method::OPTIONS
        || (req.method() == Method::GET
            && (matches!(
                path.as_str(),
                "/v1/identity"
                    | "/v1/health"
                    | "/v1/ready"
                    | "/v1/metrics"
                    | "/v1/openapi.json"
                    | "/v1/docs"
                    | "/ui"
            ) || path.starts_with("/ui/")))
    {
        return identify(next.run(req).await, &hdrs);
    }
    if !allowed(&path) {
        let resp = record_gate_reject(
            &app,
            &path,
            &method_str,
            gate_t0,
            StatusCode::NOT_FOUND.into_response(),
            None,
        );
        return identify(resp, &hdrs);
    }
    if !bound(req.headers(), id) {
        if app.auth_cfg.auth_enabled || app.auth_cfg.admin_token.is_some() || app.oidc.is_some() {
            let is_admin = path.starts_with("/v1/admin/");
            if let Err(e) = server::native_precheck_auth_async(&app, req.headers(), &path).await {
                let resp = record_gate_reject(&app, &path, &method_str, gate_t0, e.into_response(), None);
                return identify(resp, &hdrs);
            }
            let f = match store.begin().await {
                Ok(v) => v,
                Err(e) => {
                    let resp = record_gate_reject(&app, &path, &method_str, gate_t0, ApiError(e).into_response(), None);
                    return identify(resp, &hdrs);
                }
            };
            if let Err(e) = CURRENT
                .scope(
                    f,
                    server::native_authenticate(&app, req.headers(), is_admin),
                )
                .await
            {
                let resp = record_gate_reject(&app, &path, &method_str, gate_t0, e.into_response(), None);
                return identify(resp, &hdrs);
            }
        }
        let resp = record_gate_reject(
            &app,
            &path,
            &method_str,
            gate_t0,
            (
                StatusCode::CONFLICT,
                Json(json!({"error":{"code":GENERATION_MISMATCH,
            "message":"Reconnect and bind the current cluster identity","retryable":false}})),
            )
                .into_response(),
            Some("conflict"),
        );
        return identify(resp, &hdrs);
    }
    if !store.tx.cluster.accepts_sql()
        && !matches!(
            path.as_str(),
            "/v1/tx/commit" | "/v1/tx/rollback" | "/v1/recovery/lookup"
        )
    {
        let resp = record_gate_reject(
            &app,
            &path,
            &method_str,
            gate_t0,
            ApiError(DbError::ServerBusy("node draining".into())).into_response(),
            None,
        );
        return identify(resp, &hdrs);
    }
    if path == "/v1/auth/oidc/config" {
        return identify(next.run(req).await, &hdrs);
    }
    if let Err(e) = server::native_precheck_auth_async(&app, req.headers(), &path).await {
        let resp = record_gate_reject(&app, &path, &method_str, gate_t0, e.into_response(), None);
        return identify(resp, &hdrs);
    }
    // P0-1 / SEC-2: `Store::can_lazy_begin()` enforces a valid, non-invalidated bounded
    // metadata lease (`security_epoch` + `catalog_version`) backed by 2-phase push invalidation
    // on every tenant/API-key/RBAC mutation — safely unlocking 0-Meta-TSO lazy frames for
    // Auth/OIDC, all tenants, and non-Meta data nodes.
    let allow_lazy = matches!(
        path.as_str(),
        "/v1/query" | "/v1/topology/routes" | "/v1/tx/commit" | "/v1/tx/rollback"
    ) && store.can_lazy_begin();
    let f = if allow_lazy {
        store.begin_lazy()
    } else {
        match store.begin().await {
            Ok(v) => v,
            Err(e) => {
                let resp = record_gate_reject(&app, &path, &method_str, gate_t0, ApiError(e).into_response(), None);
                return identify(resp, &hdrs);
            }
        }
    };
    let dispatch = |req| {
        CURRENT.scope(
            f.clone(),
            simpledb_server::native::receipt::scope_with_placement(
                store::receipt_placement_bucket,
                next.run(req),
            ),
        )
    };
    let r = if (store.tx.cluster.optimizations.trace
        || tracing::enabled!(target: "simpledb::protection", tracing::Level::DEBUG))
        && let Some((trace, _, _)) = req
            .headers()
            .get("traceparent")
            .and_then(|h| h.to_str().ok())
            .and_then(simpledb_server::otel::parse_traceparent)
    {
        TRACE_ID.scope(trace, dispatch(req)).await
    } else {
        dispatch(req).await
    };
    let (head, body) = r.into_parts();
    if body.size_hint().exact().is_some() {
        return identify(Response::from_parts(head, body), &hdrs);
    }
    // Streaming work can be polled after the handler has returned and on a
    // different executor thread. Keep the same snapshot pinned until EOF/drop.
    let b = futures::stream::unfold((f, body.into_data_stream()), |(f, mut stream)| async move {
        let v = CURRENT.scope(f.clone(), stream.next()).await?;
        Some((v, (f, stream)))
    });
    identify(Response::from_parts(head, Body::from_stream(b)), &hdrs)
}
async fn build(
    c: Arc<Cluster>,
    auth: AuthConfig,
    opts: ServerOptions,
    stop: watch::Receiver<bool>,
) -> DbResult<(Router, AppState, Vec<JoinHandle<()>>)> {
    c.check_sql_bootstrap().await?;
    let store = Store::new(c.clone()).await?;
    let f = store.begin().await?;
    f.read()?.all().await?;
    let cell = format!("native-{}", c.net.local());
    let dispatcher = Arc::new(NativeQueries::default());
    let (app, bg) = CURRENT
        .scope(
            f,
            server::native_sql_state_with_options(
                c.spec.identity,
                Some(c.clone()),
                store.clone(),
                cell,
                auth,
                dispatcher.clone(),
                c.query_memory(),
                c.copr_cache(),
                opts,
                stop.clone(),
            ),
        )
        .await?;
    dispatcher.bind(&app.sql())?;
    store.bind_txn_manager(app.sql().txn_manager());
    let tenants_weak = Arc::downgrade(app.sql().tenants());
    c.register_security_invalidation_hook(Arc::new(move || {
        if let Some(tenants) = tenants_weak.upgrade() {
            tenants.invalidate_security_cache();
        }
    }));
    let rt_weak = Arc::downgrade(&app.runtime);
    let dump_weak = Arc::downgrade(&app.dump_sessions);
    let quotas_weak = Arc::downgrade(&app.quotas);
    let idem_weak = Arc::downgrade(&app.idem_locks);
    c.register_tenant_fence_hook(Arc::new(move |tid| {
        let rt_w = rt_weak.clone();
        let dump_w = dump_weak.clone();
        let quotas_w = quotas_weak.clone();
        let idem_w = idem_weak.clone();
        Box::pin(async move {
            if let Some(rt_lock) = rt_w.upgrade() {
                let rt = rt_lock.read().clone();
                rt.sql.tenants().evict_tenant_id(tid);
                rt.sql.cancel_tenant_queries(tid);
                rt.sql.cancel_tenant_index_jobs(tid);
                if let Some(ds) = dump_w.upgrade() {
                    ds.close_tenant_sessions(&rt, tid).await;
                }
                rt.sql.txn_manager().abort_tenant_txns(tid).await;
                rt.sql.remove_tenant_state(tid);
            }
            if let Some(q) = quotas_w.upgrade() {
                q.remove_tenant(tid);
            }
            if let Some(il) = idem_w.upgrade() {
                il.retain(|(t, _), _| *t != tid);
            }
        })
    }));
    let _ = c.renew_meta_lease().await;
    let _ = stop;
    let id = c.spec.identity;
    let hdrs = IdentityHeaders::new(id);
    let extra = Router::new()
        .route("/v1/recovery/lookup", post(lookup))
        .with_state((app.clone(), id))
        .merge(
            Router::new()
                .route("/v1/topology/routes", get(route_hints))
                .with_state((app.clone(), store.clone())),
        )
        .route("/v1/identity", get(move || async move { Json(id) }));
    let router = server::build_router_no_cors_with_extra(app.clone(), extra)
        .layer(middleware::from_fn_with_state((store, app.clone(), hdrs), gate))
        .layer(server::build_cors_layer(
            &[
                HEADER_CLUSTER,
                HEADER_GENERATION,
                "x-db-lsn",
                "x-db-durable-lsn",
                "x-db-trace-id",
                "traceparent",
                "x-tx-id",
                "x-simpledb-tx-id",
                "x-simpledb-outcome",
                "x-db-node-role",
                "x-idempotency-replayed",
            ]
            .map(axum::http::HeaderName::from_static),
        ));
    Ok((router, app, bg))
}
pub async fn start(
    service: &Running,
    bind: Option<SocketAddr>,
    tls_cfg: Option<TlsConfig>,
    auth: AuthConfig,
) -> DbResult<JoinHandle<DbResult<()>>> {
    start_with_options(service, bind, tls_cfg, auth, ServerOptions::default()).await
}
pub async fn start_with_options(
    service: &Running,
    bind: Option<SocketAddr>,
    tls_cfg: Option<TlsConfig>,
    auth: AuthConfig,
    opts: ServerOptions,
) -> DbResult<JoinHandle<DbResult<()>>> {
    let c = service.cluster.clone();
    let n = &c.member;
    let url = reqwest::Url::parse(&n.sql).map_err(|e| DbError::SemanticError(e.to_string()))?;
    let accept = tls_cfg.as_ref().map(tls::build_tls_acceptor).transpose()?;
    if (url.scheme() == "https") != accept.is_some() {
        return Err(DbError::SemanticError("SQL TLS mismatch".into()));
    }
    let addr = bind
        .map(|a| a.to_string())
        .unwrap_or_else(|| n.sql.split_once("://").unwrap().1.into());
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| DbError::Storage(e.to_string()))?;
    if !listener.local_addr().is_ok_and(|a| a.ip().is_loopback())
        && (accept.is_none()
            || !auth.auth_enabled
            || auth.admin_token.as_ref().is_none_or(|k| k.is_empty()))
    {
        return Err(DbError::SemanticError(
            "non-loopback SQL requires TLS and authentication".into(),
        ));
    }
    let mut stop = service.subscribe_shutdown();
    let metrics_slot = server::NativeMetricsSlot::new();
    let metrics_handle = match opts.metrics_bind {
        Some(mbind) => {
            let mln = TcpListener::bind(mbind)
                .await
                .map_err(|e| DbError::Storage(format!("bind metrics listener {mbind}: {e}")))?;
            let max_groups = if opts.max_prometheus_groups > 0 {
                opts.max_prometheus_groups
            } else {
                std::env::var("SIMPLEDB_MAX_PROMETHEUS_GROUPS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(128)
            };
            let (_, mh) = server::serve_native_metrics_listener(
                mln,
                c.clone(),
                metrics_slot.clone(),
                opts.metrics_auth_token.clone(),
                max_groups,
                stop.clone(),
            )?;
            Some(mh)
        }
        None => None,
    };
    Ok(tokio::spawn(async move {
        let mut delay = tokio::time::interval(STARTUP_POLL_INTERVAL);
        delay.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tries = 0;
        let (router, app, mut bg) = loop {
            tokio::select! {
                _ = stop.changed() => {
                    if let Some(mut mh) = metrics_handle
                        && tokio::time::timeout(SHUTDOWN_JOIN_TIMEOUT, &mut mh).await.is_err()
                    {
                        mh.abort();
                    }
                    return Ok(());
                }
                _ = delay.tick() => {}
            }
            match build(c.clone(), auth.clone(), opts.clone(), stop.clone()).await {
                Ok(built) => break built,
                Err(e) => {
                    tries += 1;
                    if tries % 20 == 0 {
                        tracing::warn!(%e,"SQL admission pending")
                    }
                }
            }
        };
        if let Some(mh) = metrics_handle {
            metrics_slot.set(app);
            bg.push(mh);
        }
        c.mark_sql_ready(true);
        tracing::info!(node = c.net.local(), "native SQL ready");
        tls::serve_axum_with_optional_tls(listener, router, accept, stop).await;
        c.mark_sql_ready(false);
        for mut h in bg {
            if tokio::time::timeout(SHUTDOWN_JOIN_TIMEOUT, &mut h).await.is_err() {
                h.abort();
            }
        }
        Ok(())
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowed_paths_include_dump_sessions_and_exclude_unknown() {
        assert!(allowed("/v1/dump/sessions"));
        assert!(allowed("/v1/dump/sessions/abc-123"));
        assert!(allowed("/v1/dump/sessions/abc-123/scan"));
        assert!(allowed("/v1/query"));
        assert!(!allowed("/v1/dump"));
        assert!(!allowed("/v1/nonexistent"));
        assert!(!allowed(locks::INTERNAL_LOCKS_PATH));
        assert!(!allowed(simpledb_server::native::INTERNAL_SECURITY_PATH));
    }

    #[test]
    fn http1_route_hints_support_mediumint_range_columns_range_expr_and_list() {
        use simpledb_catalog::{ColumnDef, GlobalTableMeta, HashAlgo, PartitionSpec, RangeExpr, TableSchema};
        use simpledb_common::{Collation, DataType, Datum};

        let mk_meta = |dt: DataType, part: PartitionSpec| GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "default".into(),
            db_id: 1,
            schema: TableSchema {
                default_collation: Collation::Utf8mb4Bin,
                table_id: 10,
                db_id: 1,
                name: "t".into(),
                columns: vec![ColumnDef {
                    col_id: 1,
                    name: "k".into(),
                    data_type: dt,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                }],
                primary_key: vec!["k".into()],
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id: 2,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: Some(part),
                schema_version: 1,
                partition_group: None,
                comment: None,
                created_at_unix: 0,
            },
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
            state: Default::default(),
            index_states: Default::default(),
        };
        let cells = vec!["c0".into(), "c1".into()];

        // MediumInt & UnsignedMediumInt HASH hints
        for dt in [DataType::MediumInt, DataType::UnsignedMediumInt] {
            let part = PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ModInt, 4, &cells).unwrap();
            let hint = build_table_route_hint(&mk_meta(dt.clone(), part))
                .unwrap_or_else(|| panic!("expected route hint for {dt:?}"));
            assert!(matches!(hint.strategy, RouteStrategyHint::Hash { algo_mod_int: true, num_partitions: 4 }));
        }

        // Single-column RangeColumns hint
        let rc = PartitionSpec::new_range_columns(
            vec!["k".into()],
            vec![("p0".into(), vec![Some(Datum::Int64(100))]), ("p1".into(), vec![None])],
            &cells,
        )
        .unwrap();
        let rc_hint = build_table_route_hint(&mk_meta(DataType::MediumInt, rc)).unwrap();
        assert_eq!(
            rc_hint.strategy,
            RouteStrategyHint::Range {
                bounds: vec![(100, 0)],
                max_partition: Some(1),
            }
        );

        // RangeExpr YEAR on YEAR column hint
        let re = PartitionSpec::new_range_expr(
            "k".into(),
            RangeExpr::Year,
            vec![("p2024".into(), Some(Datum::Int64(2025))), ("pmax".into(), None)],
            &cells,
        )
        .unwrap();
        let re_hint = build_table_route_hint(&mk_meta(DataType::Year, re)).unwrap();
        assert_eq!(
            re_hint.strategy,
            RouteStrategyHint::Range {
                bounds: vec![(2025, 0)],
                max_partition: Some(1),
            }
        );

        // Single-column LIST with DEFAULT decomposes into exact exclusive upper-bound intervals
        let list = PartitionSpec::new_list(
            vec!["k".into()],
            false,
            vec![
                ("p0".into(), vec![vec![Datum::Int64(1)], vec![Datum::Int64(10)]], false),
                ("p1".into(), vec![vec![Datum::Int64(5)]], false),
                ("pdef".into(), vec![], true),
            ],
            &cells,
        )
        .unwrap();
        let l_hint = build_table_route_hint(&mk_meta(DataType::Int, list)).unwrap();
        let RouteStrategyHint::Range { bounds, max_partition } = l_hint.strategy else {
            panic!("expected Range interval hint for LIST");
        };
        let route = |key: i64| -> Option<u32> {
            let idx = bounds.partition_point(|&(ub, _)| ub <= key);
            bounds.get(idx).map(|&(_, pid)| pid).or(max_partition)
        };
        assert_eq!(route(0), Some(2));
        assert_eq!(route(1), Some(0));
        assert_eq!(route(3), Some(2));
        assert_eq!(route(5), Some(1));
        assert_eq!(route(7), Some(2));
        assert_eq!(route(10), Some(0));
        assert_eq!(route(11), Some(2));
    }

    #[test]
    fn route_hints_parity_single_col_integers_and_unsigned_bigint() {
        use simpledb_catalog::{ColumnDef, GlobalTableMeta, HashAlgo, PartitionSpec, TableSchema};
        use simpledb_common::native::{partition_for_hint, partition_range_ids_for_hint};
        use simpledb_common::{Collation, DataType, Datum};

        let mk_meta = |dt: DataType, part: PartitionSpec| GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "app".into(),
            db_id: 1,
            schema: TableSchema {
                default_collation: Collation::Utf8mb4Bin,
                table_id: 100,
                db_id: 1,
                name: "t_int".into(),
                columns: vec![ColumnDef {
                    col_id: 1,
                    name: "id".into(),
                    data_type: dt,
                    declared_type: None,
                    nullable: true,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                }],
                primary_key: vec!["id".into()],
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id: 2,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: Some(part),
                schema_version: 1,
                partition_group: None,
                comment: None,
                created_at_unix: 0,
            },
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
            state: Default::default(),
            index_states: Default::default(),
        };
        let cells = vec!["c0".into(), "c1".into(), "c2".into()];
        let signed_samples = [
            Datum::Null,
            Datum::Int64(i64::MIN),
            Datum::Int64(-1000),
            Datum::Int64(-1),
            Datum::Int64(0),
            Datum::Int64(1),
            Datum::Int64(7),
            Datum::Int64(99),
            Datum::Int64(100),
            Datum::Int64(101),
            Datum::Int64(i64::MAX),
        ];

        // 1. Single-col signed INT HASH (ModInt & ConsistentFmix) + KEY -> legacy Hash
        for algo in [HashAlgo::ModInt, HashAlgo::ConsistentFmix] {
            let spec = PartitionSpec::new_hash(vec!["id".into()], algo, 7, &cells).unwrap();
            let meta = mk_meta(DataType::BigInt, spec.clone());
            let hint = build_table_route_hint(&meta).expect("legacy Hash hint");
            assert_eq!(hint.col, "id");
            assert!(!hint.unsigned_bigint);
            assert_eq!(
                hint.strategy,
                RouteStrategyHint::Hash {
                    algo_mod_int: algo == HashAlgo::ModInt,
                    num_partitions: 7,
                }
            );
            for v in &signed_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "Hash({algo:?}) mismatch on {v:?}"
                );
            }
        }
        {
            let spec = PartitionSpec::new_key(vec!["id".into()], 5, &cells).unwrap();
            let hint = build_table_route_hint(&mk_meta(DataType::Int, spec.clone())).unwrap();
            assert_eq!(
                hint.strategy,
                RouteStrategyHint::Hash {
                    algo_mod_int: false,
                    num_partitions: 5,
                }
            );
            for v in &signed_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "KEY mismatch on {v:?}"
                );
            }
        }

        // 2. Single-col signed INT RANGE (with and without MAXVALUE) -> legacy Range
        for with_max in [true, false] {
            let mut defs = vec![
                ("p0".into(), Some(Datum::Int64(0))),
                ("p1".into(), Some(Datum::Int64(100))),
            ];
            if with_max {
                defs.push(("pmax".into(), None));
            }
            let spec = PartitionSpec::new_range("id".into(), defs, &cells).unwrap();
            let hint = build_table_route_hint(&mk_meta(DataType::BigInt, spec.clone())).unwrap();
            assert!(matches!(hint.strategy, RouteStrategyHint::Range { .. }));
            for v in &signed_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "RANGE(with_max={with_max}) mismatch on {v:?}"
                );
            }
        }

        // 3. Single-col signed INT LIST: with DEFAULT -> legacy Range; without DEFAULT or with
        //    explicit NULL / i64::MIN -> ListBytes with 100% parity (including Err <-> None!)
        {
            let spec = PartitionSpec::new_list(
                vec!["id".into()],
                false,
                vec![
                    ("p0".into(), vec![vec![Datum::Int64(-1)], vec![Datum::Int64(0)], vec![Datum::Int64(100)]], false),
                    ("p1".into(), vec![vec![Datum::Int64(7)], vec![Datum::Int64(i64::MAX)]], false),
                    ("pdef".into(), vec![], true),
                ],
                &cells,
            )
            .unwrap();
            let hint = build_table_route_hint(&mk_meta(DataType::BigInt, spec.clone())).unwrap();
            assert!(matches!(hint.strategy, RouteStrategyHint::Range { .. }));
            for v in &signed_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "INT LIST+DEFAULT mismatch on {v:?}"
                );
            }
        }
        {
            let spec_no_def = PartitionSpec::new_list(
                vec!["id".into()],
                false,
                vec![
                    ("p0".into(), vec![vec![Datum::Int64(1)], vec![Datum::Int64(100)]], false),
                    ("p1".into(), vec![vec![Datum::Int64(7)], vec![Datum::Null]], false),
                ],
                &cells,
            )
            .unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::BigInt, spec_no_def.clone())).unwrap();
            assert!(matches!(hint.strategy, RouteStrategyHint::ListBytes { .. }));
            for v in &signed_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec_no_def.route_values(std::slice::from_ref(v)).ok(),
                    "INT LIST no-default mismatch on {v:?}"
                );
            }
        }
        {
            let spec_min = PartitionSpec::new_list(
                vec!["id".into()],
                false,
                vec![
                    ("p0".into(), vec![vec![Datum::Int64(i64::MIN)]], false),
                    ("pdef".into(), vec![], true),
                ],
                &cells,
            )
            .unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::BigInt, spec_min.clone())).unwrap();
            assert!(matches!(hint.strategy, RouteStrategyHint::ListBytes { .. }));
            for v in &signed_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec_min.route_values(std::slice::from_ref(v)).ok(),
                    "INT LIST i64::MIN+DEFAULT mismatch on {v:?}"
                );
            }
        }

        // 4. UnsignedBigInt (> i64::MAX) across HASH (ModInt & ConsistentFmix), KEY, RANGE, LIST
        let big1 = (i64::MAX as u64) + 1;
        let big2 = u64::MAX - 5;
        let u64_samples = [
            Datum::Null,
            Datum::UInt64(0),
            Datum::UInt64(1),
            Datum::UInt64(999),
            Datum::UInt64(1000),
            Datum::UInt64(i64::MAX as u64),
            Datum::UInt64(big1),
            Datum::UInt64(big2),
            Datum::UInt64(u64::MAX),
        ];
        for algo in [HashAlgo::ModInt, HashAlgo::ConsistentFmix] {
            let spec = PartitionSpec::new_hash(vec!["id".into()], algo, 7, &cells).unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::UnsignedBigInt, spec.clone())).unwrap();
            assert!(hint.unsigned_bigint);
            assert_eq!(
                hint.strategy,
                RouteStrategyHint::Hash {
                    algo_mod_int: algo == HashAlgo::ModInt,
                    num_partitions: 7,
                }
            );
            for v in &u64_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "UnsignedBigInt Hash({algo:?}) mismatch on {v:?}"
                );
            }
        }
        {
            let spec = PartitionSpec::new_key(vec!["id".into()], 6, &cells).unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::UnsignedBigInt, spec.clone())).unwrap();
            assert!(hint.unsigned_bigint);
            assert_eq!(
                hint.strategy,
                RouteStrategyHint::Hash {
                    algo_mod_int: false,
                    num_partitions: 6,
                }
            );
            for v in &u64_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "UnsignedBigInt KEY mismatch on {v:?}"
                );
            }
        }
        {
            let spec = PartitionSpec::new_range(
                "id".into(),
                vec![
                    ("p0".into(), Some(Datum::UInt64(1000))),
                    ("p1".into(), Some(Datum::UInt64(big2))),
                    ("pmax".into(), None),
                ],
                &cells,
            )
            .unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::UnsignedBigInt, spec.clone())).unwrap();
            assert!(hint.unsigned_bigint);
            assert!(matches!(
                hint.strategy,
                RouteStrategyHint::RangeBytes { ref col_types, .. }
                    if col_types == &[RouteKeyType::UInt64]
            ));
            for v in &u64_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "UnsignedBigInt RANGE mismatch on {v:?}"
                );
            }
            assert_eq!(
                partition_range_ids_for_hint(
                    &hint,
                    &Datum::UInt64(big1),
                    true,
                    &Datum::UInt64(big2),
                    false,
                ),
                Some(vec![1])
            );
            assert_eq!(
                partition_range_ids_for_hint(
                    &hint,
                    &Datum::UInt64(big1),
                    true,
                    &Datum::UInt64(big2),
                    true,
                ),
                Some(vec![1, 2])
            );
        }
        {
            let spec = PartitionSpec::new_list(
                vec!["id".into()],
                false,
                vec![
                    ("p0".into(), vec![vec![Datum::UInt64(0)], vec![Datum::UInt64(big1)]], false),
                    ("p1".into(), vec![vec![Datum::UInt64(u64::MAX)]], false),
                    ("pdef".into(), vec![], true),
                ],
                &cells,
            )
            .unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::UnsignedBigInt, spec.clone())).unwrap();
            assert!(hint.unsigned_bigint);
            assert!(matches!(
                hint.strategy,
                RouteStrategyHint::ListBytes { ref col_types, default_partition: Some(2), .. }
                    if col_types == &[RouteKeyType::UInt64]
            ));
            for v in &u64_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "UnsignedBigInt LIST mismatch on {v:?}"
                );
            }
        }
    }

    #[test]
    fn route_hints_parity_strings_date_timestamp_and_decimal() {
        use simpledb_catalog::{ColumnDef, GlobalTableMeta, HashAlgo, PartitionSpec, TableSchema};
        use simpledb_common::native::{partition_for_hint, partition_range_ids_for_hint};
        use simpledb_common::{Collation, DataType, Datum, Decimal};

        let mk_meta = |dt: DataType, col_coll: Collation, part: PartitionSpec| GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "app".into(),
            db_id: 1,
            schema: TableSchema {
                default_collation: col_coll,
                table_id: 101,
                db_id: 1,
                name: "t_typed".into(),
                columns: vec![ColumnDef {
                    col_id: 1,
                    name: "k".into(),
                    data_type: dt,
                    declared_type: None,
                    nullable: true,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: col_coll,
                    comment: None,
                }],
                primary_key: vec!["k".into()],
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id: 2,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: Some(part),
                schema_version: 1,
                partition_group: None,
                comment: None,
                created_at_unix: 0,
            },
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
            state: Default::default(),
            index_states: Default::default(),
        };
        let cells = vec!["c0".into(), "c1".into(), "c2".into()];

        // 1. String collations: utf8mb4_general_ci (MysqlGeneralCi), utf8mb4_0900_ai_ci
        //    (Utf8mb4GeneralCi, byte-key), utf8mb4_bin (MysqlBin), utf8mb4_0900_bin (Utf8mb4Bin)
        let str_samples = [
            Datum::Null,
            Datum::String("".into()),
            Datum::String("42".into()),
            Datum::String("alice".into()),
            Datum::String("ALICE".into()),
            Datum::String("alice   ".into()),
            Datum::String("middle".into()),
            Datum::String("MIDDLE".into()),
            Datum::String("zebra".into()),
            Datum::String("ZEBRA ".into()),
        ];
        let norm = |d: &Datum, col: Collation| -> Datum {
            match d {
                Datum::String(s) => col.normalize_str(s),
                other => other.clone(),
            }
        };
        for col in [
            Collation::MysqlGeneralCi,   // utf8mb4_general_ci (String-normalized)
            Collation::Utf8mb4GeneralCi, // utf8mb4_0900_ai_ci (Bytes-normalized)
            Collation::MysqlBin,         // utf8mb4_bin (PAD SPACE)
            Collation::Utf8mb4Bin,       // utf8mb4_0900_bin (NO PAD)
        ] {
            // HASH (ConsistentFmix) & KEY
            for spec in [
                PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ConsistentFmix, 8, &cells)
                    .unwrap(),
                PartitionSpec::new_key(vec!["k".into()], 8, &cells).unwrap(),
            ] {
                let meta = mk_meta(DataType::Varchar(Some(64)), col, spec.clone());
                let hint = build_table_route_hint(&meta).expect("string HashMulti hint");
                assert_eq!(
                    hint.strategy,
                    RouteStrategyHint::HashMulti {
                        columns: vec!["k".into()],
                        col_types: vec![RouteKeyType::String {
                            collation_id: col.id(),
                        }],
                        algo_mod_int: false,
                        num_partitions: 8,
                    }
                );
                for v in &str_samples {
                    let server_val = norm(v, col);
                    assert_eq!(
                        partition_for_hint(&hint, std::slice::from_ref(v)),
                        spec.route_values(&[server_val]).ok(),
                        "String({col:?}) HASH/KEY parity failed on {v:?}"
                    );
                }
            }

            // Single-col HASH(ModInt): safe ONLY when collation normalizes to Bytes (so "42"
            // never hits `Datum::as_i64()` in `PartitionSpec::route_values`).
            let mod_spec =
                PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ModInt, 8, &cells).unwrap();
            let mod_hint =
                build_table_route_hint(&mk_meta(DataType::Varchar(Some(64)), col, mod_spec.clone()));
            if collation_normalizes_to_bytes(col) {
                let hint = mod_hint.expect("byte-normalized collation ModInt safe");
                for v in &str_samples {
                    let server_val = norm(v, col);
                    assert_eq!(
                        partition_for_hint(&hint, std::slice::from_ref(v)),
                        mod_spec.route_values(&[server_val]).ok(),
                        "String({col:?}) ModInt parity failed on {v:?}"
                    );
                }
            } else {
                assert!(
                    mod_hint.is_none(),
                    "String({col:?}) single-col ModInt must return None to avoid numeric-string drift"
                );
            }

            // RANGE with DDL-normalized bounds (matching `eval_range_bound_sql`)
            let range_spec = PartitionSpec::new_range(
                "k".into(),
                vec![
                    ("p0".into(), Some(col.normalize_str("f"))),
                    ("p1".into(), Some(col.normalize_str("m"))),
                    ("pmax".into(), None),
                ],
                &cells,
            )
            .unwrap();
            let range_hint = build_table_route_hint(&mk_meta(
                DataType::Varchar(Some(64)),
                col,
                range_spec.clone(),
            ))
            .expect("string RangeBytes hint");
            assert!(matches!(
                range_hint.strategy,
                RouteStrategyHint::RangeBytes { ref col_types, max_partition: Some(2), .. }
                    if col_types == &[RouteKeyType::String { collation_id: col.id() }]
            ));
            for v in &str_samples {
                let server_val = norm(v, col);
                assert_eq!(
                    partition_for_hint(&range_hint, std::slice::from_ref(v)),
                    range_spec.route_values(&[server_val]).ok(),
                    "String({col:?}) RANGE parity failed on {v:?}"
                );
            }

            // LIST with DDL-normalized values + DEFAULT
            let list_spec = PartitionSpec::new_list(
                vec!["k".into()],
                true,
                vec![
                    ("p0".into(), vec![vec![col.normalize_str("alice")]], false),
                    (
                        "p1".into(),
                        vec![vec![col.normalize_str("middle")], vec![Datum::Null]],
                        false,
                    ),
                    ("pdef".into(), vec![], true),
                ],
                &cells,
            )
            .unwrap();
            let list_hint = build_table_route_hint(&mk_meta(
                DataType::Varchar(Some(64)),
                col,
                list_spec.clone(),
            ))
            .expect("string ListBytes hint");
            assert!(matches!(
                list_hint.strategy,
                RouteStrategyHint::ListBytes { default_partition: Some(2), .. }
            ));
            for v in &str_samples {
                let server_val = norm(v, col);
                assert_eq!(
                    partition_for_hint(&list_hint, std::slice::from_ref(v)),
                    list_spec.route_values(&[server_val]).ok(),
                    "String({col:?}) LIST parity failed on {v:?}"
                );
            }
        }

        // 2. DATE: HASH (ModInt & ConsistentFmix), KEY, RANGE, LIST
        let d2023 = simpledb_common::types::parse_date_str("2023-12-31").unwrap();
        let d2024 = simpledb_common::types::parse_date_str("2024-01-01").unwrap();
        let d2024_mid = simpledb_common::types::parse_date_str("2024-06-15").unwrap();
        let d2025 = simpledb_common::types::parse_date_str("2025-01-01").unwrap();
        let date_samples = [
            Datum::Null,
            Datum::Date(-1),
            Datum::Date(0),
            Datum::Date(d2023),
            Datum::Date(d2024),
            Datum::Date(d2024_mid),
            Datum::Date(d2025),
        ];
        for spec in [
            PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ModInt, 6, &cells).unwrap(),
            PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ConsistentFmix, 6, &cells).unwrap(),
            PartitionSpec::new_key(vec!["k".into()], 6, &cells).unwrap(),
        ] {
            let hint =
                build_table_route_hint(&mk_meta(DataType::Date, Collation::Utf8mb4Bin, spec.clone()))
                    .expect("DATE HashMulti");
            assert!(matches!(
                hint.strategy,
                RouteStrategyHint::HashMulti { ref col_types, .. } if col_types == &[RouteKeyType::Date]
            ));
            for v in &date_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "DATE HASH/KEY mismatch on {v:?}"
                );
            }
            // String date coercion matches Datum::Date
            assert_eq!(
                partition_for_hint(&hint, &[Datum::String("2024-06-15".into())]),
                spec.route_values(&[Datum::Date(d2024_mid)]).ok()
            );
        }
        {
            let spec = PartitionSpec::new_range(
                "k".into(),
                vec![
                    ("p0".into(), Some(Datum::Date(d2024))),
                    ("p1".into(), Some(Datum::Date(d2025))),
                    ("pmax".into(), None),
                ],
                &cells,
            )
            .unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::Date, Collation::Utf8mb4Bin, spec.clone()))
                    .expect("DATE RangeBytes");
            assert!(matches!(hint.strategy, RouteStrategyHint::RangeBytes { .. }));
            for v in &date_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "DATE RANGE mismatch on {v:?}"
                );
            }
            assert_eq!(
                partition_range_ids_for_hint(
                    &hint,
                    &Datum::String("2024-01-01".into()),
                    true,
                    &Datum::String("2025-01-01".into()),
                    false,
                ),
                Some(vec![1])
            );
        }
        {
            let spec = PartitionSpec::new_list(
                vec!["k".into()],
                true,
                vec![
                    ("p0".into(), vec![vec![Datum::Date(d2024)]], false),
                    ("p1".into(), vec![vec![Datum::Date(d2025)]], false),
                    ("pdef".into(), vec![], true),
                ],
                &cells,
            )
            .unwrap();
            let hint =
                build_table_route_hint(&mk_meta(DataType::Date, Collation::Utf8mb4Bin, spec.clone()))
                    .expect("DATE ListBytes");
            assert!(matches!(hint.strategy, RouteStrategyHint::ListBytes { .. }));
            for v in &date_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "DATE LIST mismatch on {v:?}"
                );
            }
        }

        // 3. TIMESTAMP: HASH (ModInt & ConsistentFmix), KEY, RANGE, LIST
        let ts0 = simpledb_common::types::parse_timestamp_str("2024-01-01 00:00:00").unwrap();
        let ts1 = simpledb_common::types::parse_timestamp_str("2024-06-15 12:34:56.789012").unwrap();
        let ts2 = simpledb_common::types::parse_timestamp_str("2025-01-01 00:00:00").unwrap();
        let ts_samples = [
            Datum::Null,
            Datum::Timestamp(-1_000_001),
            Datum::Timestamp(0),
            Datum::Timestamp(ts0 - 1),
            Datum::Timestamp(ts0),
            Datum::Timestamp(ts1),
            Datum::Timestamp(ts2),
        ];
        for spec in [
            PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ModInt, 5, &cells).unwrap(),
            PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ConsistentFmix, 5, &cells).unwrap(),
            PartitionSpec::new_key(vec!["k".into()], 5, &cells).unwrap(),
        ] {
            let hint = build_table_route_hint(&mk_meta(
                DataType::Timestamp,
                Collation::Utf8mb4Bin,
                spec.clone(),
            ))
            .expect("TIMESTAMP HashMulti");
            assert!(matches!(
                hint.strategy,
                RouteStrategyHint::HashMulti { ref col_types, .. }
                    if col_types == &[RouteKeyType::Timestamp]
            ));
            for v in &ts_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "TIMESTAMP HASH/KEY mismatch on {v:?}"
                );
            }
            assert_eq!(
                partition_for_hint(
                    &hint,
                    &[Datum::String("2024-06-15 12:34:56.789012".into())]
                ),
                spec.route_values(&[Datum::Timestamp(ts1)]).ok()
            );
        }
        {
            let spec = PartitionSpec::new_range(
                "k".into(),
                vec![
                    ("p0".into(), Some(Datum::Timestamp(ts0))),
                    ("p1".into(), Some(Datum::Timestamp(ts2))),
                    ("pmax".into(), None),
                ],
                &cells,
            )
            .unwrap();
            let hint = build_table_route_hint(&mk_meta(
                DataType::DateTimeFsp(6),
                Collation::Utf8mb4Bin,
                spec.clone(),
            ))
            .expect("TIMESTAMP RangeBytes");
            for v in &ts_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "TIMESTAMP RANGE mismatch on {v:?}"
                );
            }
        }
        {
            let spec = PartitionSpec::new_list(
                vec!["k".into()],
                true,
                vec![
                    ("p0".into(), vec![vec![Datum::Timestamp(ts0)]], false),
                    ("p1".into(), vec![vec![Datum::Timestamp(ts1)]], false),
                ],
                &cells,
            )
            .unwrap();
            let hint = build_table_route_hint(&mk_meta(
                DataType::Timestamp,
                Collation::Utf8mb4Bin,
                spec.clone(),
            ))
            .expect("TIMESTAMP ListBytes");
            for v in &ts_samples {
                assert_eq!(
                    partition_for_hint(&hint, std::slice::from_ref(v)),
                    spec.route_values(std::slice::from_ref(v)).ok(),
                    "TIMESTAMP LIST mismatch on {v:?}"
                );
            }
        }

        // 4. DECIMAL(10, 2) ConsistentFmix/RANGE/LIST (while ModInt & precision > 28 return None)
        let dec_spec = PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ConsistentFmix, 4, &cells).unwrap();
        let dec_hint = build_table_route_hint(&mk_meta(
            DataType::Decimal { precision: 10, scale: 2 },
            Collation::Utf8mb4Bin,
            dec_spec.clone(),
        ))
        .expect("DECIMAL(10,2) HashMulti");
        for s in ["-12.50", "0.00", "42.00", "99.99"] {
            let d = Datum::Decimal(Decimal::from_str_exact(s).unwrap());
            assert_eq!(
                partition_for_hint(&dec_hint, std::slice::from_ref(&d)),
                dec_spec.route_values(&[d]).ok()
            );
        }
        let dec_mod = PartitionSpec::new_hash(vec!["k".into()], HashAlgo::ModInt, 4, &cells).unwrap();
        assert!(
            build_table_route_hint(&mk_meta(
                DataType::Decimal { precision: 10, scale: 2 },
                Collation::Utf8mb4Bin,
                dec_mod,
            ))
            .is_none()
        );
        assert!(
            build_table_route_hint(&mk_meta(
                DataType::Decimal { precision: 38, scale: 10 },
                Collation::Utf8mb4Bin,
                dec_spec,
            ))
            .is_none()
        );
    }

    #[test]
    fn route_hints_parity_composite_hash_key_range_columns_and_list_columns() {
        use simpledb_catalog::{ColumnDef, GlobalTableMeta, HashAlgo, PartitionSpec, TableSchema};
        use simpledb_common::native::partition_for_hint;
        use simpledb_common::{Collation, DataType, Datum};

        let mk_col = |id: u16, name: &str, dt: DataType, coll: Collation| ColumnDef {
            col_id: id,
            name: name.into(),
            data_type: dt,
            declared_type: None,
            nullable: true,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: coll,
            comment: None,
        };
        let mk_meta = |cols: Vec<ColumnDef>, part: PartitionSpec| GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "app".into(),
            db_id: 1,
            schema: TableSchema {
                default_collation: Collation::Utf8mb4Bin,
                table_id: 202,
                db_id: 1,
                name: "t_comp".into(),
                primary_key: cols.iter().map(|c| c.name.clone()).collect(),
                next_col_id: (cols.len() as u16) + 1,
                columns: cols,
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: Some(part),
                schema_version: 1,
                partition_group: None,
                comment: None,
                created_at_unix: 0,
            },
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
            state: Default::default(),
            index_states: Default::default(),
        };
        let cells = vec!["c0".into(), "c1".into(), "c2".into()];

        // 1. Multi-column composite HASH (both ModInt & ConsistentFmix) and KEY
        let hash_cols = vec![
            mk_col(1, "tenant", DataType::Varchar(Some(32)), Collation::MysqlGeneralCi),
            mk_col(2, "uid", DataType::UnsignedBigInt, Collation::Utf8mb4Bin),
            mk_col(3, "dt", DataType::Date, Collation::Utf8mb4Bin),
        ];
        let d2024 = simpledb_common::types::parse_date_str("2024-01-01").unwrap();
        let big_u = u64::MAX - 17;
        for spec in [
            PartitionSpec::new_hash(
                vec!["tenant".into(), "uid".into(), "dt".into()],
                HashAlgo::ModInt,
                12,
                &cells,
            )
            .unwrap(),
            PartitionSpec::new_hash(
                vec!["tenant".into(), "uid".into(), "dt".into()],
                HashAlgo::ConsistentFmix,
                12,
                &cells,
            )
            .unwrap(),
            PartitionSpec::new_key(vec!["tenant".into(), "uid".into(), "dt".into()], 12, &cells)
                .unwrap(),
        ] {
            let hint = build_table_route_hint(&mk_meta(hash_cols.clone(), spec.clone()))
                .expect("composite HashMulti");
            assert_eq!(hint.col, "tenant");
            assert!(!hint.unsigned_bigint);
            assert_eq!(hint.effective_columns(), vec!["tenant", "uid", "dt"]);
            assert_eq!(
                hint.effective_col_types(),
                vec![
                    RouteKeyType::String {
                        collation_id: Collation::MysqlGeneralCi.id(),
                    },
                    RouteKeyType::UInt64,
                    RouteKeyType::Date,
                ]
            );
            for (raw_t, u, d) in [
                ("acme", 1u64, d2024),
                ("ACME  ", 1u64, d2024),
                ("42", big_u, 0),
                ("beta", u64::MAX, -100),
            ] {
                let raw_vals = vec![
                    Datum::String(raw_t.into()),
                    Datum::UInt64(u),
                    Datum::Date(d),
                ];
                let norm_vals = vec![
                    Collation::MysqlGeneralCi.normalize_str(raw_t),
                    Datum::UInt64(u),
                    Datum::Date(d),
                ];
                assert_eq!(
                    partition_for_hint(&hint, &raw_vals),
                    spec.route_values(&norm_vals).ok(),
                    "composite HASH/KEY mismatch on {raw_vals:?}"
                );
            }
            // Wrong arity returns None
            assert_eq!(partition_for_hint(&hint, &[Datum::String("acme".into())]), None);
        }

        // 2. Multi-column RANGE COLUMNS(a, b) with partial MAXVALUE `(10, MAXVALUE)`
        let rc_cols = vec![
            mk_col(1, "a", DataType::Int, Collation::Utf8mb4Bin),
            mk_col(2, "b", DataType::Int, Collation::Utf8mb4Bin),
        ];
        for with_full_max in [true, false] {
            let mut defs = vec![
                ("p0".into(), vec![Some(Datum::Int64(10)), Some(Datum::Int64(5))]),
                ("p1".into(), vec![Some(Datum::Int64(10)), None]), // partial MAXVALUE
                ("p2".into(), vec![Some(Datum::Int64(20)), Some(Datum::Int64(5))]),
            ];
            if with_full_max {
                defs.push(("pmax".into(), vec![None, None]));
            }
            let spec =
                PartitionSpec::new_range_columns(vec!["a".into(), "b".into()], defs, &cells)
                    .unwrap();
            let hint = build_table_route_hint(&mk_meta(rc_cols.clone(), spec.clone()))
                .expect("composite RangeBytes");
            assert!(matches!(
                hint.strategy,
                RouteStrategyHint::RangeBytes { ref bounds, max_partition, .. }
                    if bounds.len() == 3 && max_partition == with_full_max.then_some(3)
            ));
            let tuples = [
                vec![Datum::Null, Datum::Int64(999)],
                vec![Datum::Int64(10), Datum::Null],
                vec![Datum::Int64(10), Datum::Int64(4)],
                vec![Datum::Int64(10), Datum::Int64(5)],
                vec![Datum::Int64(10), Datum::Int64(i64::MAX)],
                vec![Datum::Int64(11), Datum::Null],
                vec![Datum::Int64(11), Datum::Int64(0)],
                vec![Datum::Int64(20), Datum::Int64(4)],
                vec![Datum::Int64(20), Datum::Int64(5)],
                vec![Datum::Int64(999), Datum::Int64(-1)],
            ];
            for tup in &tuples {
                assert_eq!(
                    partition_for_hint(&hint, tup),
                    spec.route_values(tup).ok(),
                    "RANGE COLUMNS(with_full_max={with_full_max}) mismatch on {tup:?}"
                );
            }
        }

        // 3. Multi-column heterogeneous RANGE COLUMNS(region VARCHAR 0900_ai_ci, dt DATE)
        let rc_mixed_cols = vec![
            mk_col(1, "region", DataType::Varchar(Some(16)), Collation::Utf8mb4GeneralCi),
            mk_col(2, "dt", DataType::Date, Collation::Utf8mb4Bin),
        ];
        let rc_mixed_spec = PartitionSpec::new_range_columns(
            vec!["region".into(), "dt".into()],
            vec![
                (
                    "p0".into(),
                    vec![
                        Some(Collation::Utf8mb4GeneralCi.normalize_str("eu")),
                        Some(Datum::Date(d2024)),
                    ],
                ),
                (
                    "p1".into(),
                    vec![Some(Collation::Utf8mb4GeneralCi.normalize_str("eu")), None],
                ),
                ("pmax".into(), vec![None, None]),
            ],
            &cells,
        )
        .unwrap();
        let rc_mixed_hint =
            build_table_route_hint(&mk_meta(rc_mixed_cols, rc_mixed_spec.clone()))
                .expect("mixed composite RangeBytes");
        for (reg, d) in [
            ("ap", d2024 + 500),
            ("EU", d2024 - 1),
            ("eu", d2024),
            ("EU", d2024 + 999),
            ("us", d2024 - 500),
        ] {
            let raw = vec![Datum::String(reg.into()), Datum::Date(d)];
            let norm = vec![Collation::Utf8mb4GeneralCi.normalize_str(reg), Datum::Date(d)];
            assert_eq!(
                partition_for_hint(&rc_mixed_hint, &raw),
                rc_mixed_spec.route_values(&norm).ok(),
                "mixed RANGE COLUMNS mismatch on {raw:?}"
            );
        }

        // 4. Multi-column LIST COLUMNS(region VARCHAR general_ci, tier INT) with & without DEFAULT
        let lc_cols = vec![
            mk_col(1, "region", DataType::Varchar(Some(16)), Collation::MysqlGeneralCi),
            mk_col(2, "tier", DataType::Int, Collation::Utf8mb4Bin),
        ];
        for with_default in [true, false] {
            let mut defs = vec![
                (
                    "p0".into(),
                    vec![
                        vec![Collation::MysqlGeneralCi.normalize_str("us"), Datum::Int64(1)],
                        vec![Collation::MysqlGeneralCi.normalize_str("us"), Datum::Null],
                    ],
                    false,
                ),
                (
                    "p1".into(),
                    vec![vec![
                        Collation::MysqlGeneralCi.normalize_str("eu"),
                        Datum::Int64(2),
                    ]],
                    false,
                ),
            ];
            if with_default {
                defs.push(("pdef".into(), vec![], true));
            }
            let spec =
                PartitionSpec::new_list(vec!["region".into(), "tier".into()], true, defs, &cells)
                    .unwrap();
            let hint = build_table_route_hint(&mk_meta(lc_cols.clone(), spec.clone()))
                .expect("composite ListBytes");
            assert!(matches!(
                hint.strategy,
                RouteStrategyHint::ListBytes { default_partition, .. }
                    if default_partition == with_default.then_some(2)
            ));
            for (reg, tier) in [
                ("US", Datum::Int64(1)),
                ("us  ", Datum::Null),
                ("Eu", Datum::Int64(2)),
                ("ap", Datum::Int64(9)),
                ("us", Datum::Int64(2)),
            ] {
                let raw = vec![Datum::String(reg.into()), tier.clone()];
                let norm = vec![Collation::MysqlGeneralCi.normalize_str(reg), tier];
                assert_eq!(
                    partition_for_hint(&hint, &raw),
                    spec.route_values(&norm).ok(),
                    "LIST COLUMNS(with_default={with_default}) mismatch on {raw:?}"
                );
            }
        }

        // 5. MAX_LIST_ROUTE_HINT_BOUNDS cap returns None cleanly
        let too_many_vals: Vec<Vec<Datum>> = (0..=MAX_LIST_ROUTE_HINT_BOUNDS)
            .map(|i| vec![Datum::String(format!("r{i}")), Datum::Int64(i as i64)])
            .collect();
        let big_list = PartitionSpec::new_list(
            vec!["region".into(), "tier".into()],
            true,
            vec![("p0".into(), too_many_vals, false)],
            &cells,
        )
        .unwrap();
        assert!(build_table_route_hint(&mk_meta(lc_cols, big_list)).is_none());
    }

    #[test]
    fn route_hints_parity_range_expr_and_unsupported_fallbacks() {
        use simpledb_catalog::{
            ColumnDef, GlobalTableMeta, HashAlgo, PartitionSpec, RangeExpr, TableSchema,
        };
        use simpledb_common::native::{partition_for_hint, partition_range_ids_for_hint};
        use simpledb_common::{Collation, DataType, Datum};

        let mk_meta = |dt: DataType, part: PartitionSpec| GlobalTableMeta {
            tenant_slug: "default".into(),
            tenant_id: 1,
            db_name: "app".into(),
            db_id: 1,
            schema: TableSchema {
                default_collation: Collation::Utf8mb4Bin,
                table_id: 303,
                db_id: 1,
                name: "t_expr".into(),
                columns: vec![ColumnDef {
                    col_id: 1,
                    name: "dt".into(),
                    data_type: dt,
                    declared_type: None,
                    nullable: true,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                }],
                primary_key: vec!["dt".into()],
                has_implicit_rowid: false,
                indexes: vec![],
                foreign_keys: vec![],
                check_constraints: vec![],
                has_inbound_fks: false,
                has_triggers: false,
                next_col_id: 2,
                next_index_id: 1,
                blob_inline_threshold_bytes: 4096,
                partition: Some(part),
                schema_version: 1,
                partition_group: None,
                comment: None,
                created_at_unix: 0,
            },
            schema_version: 1,
            partition_epoch: 1,
            updated_at_ms: 0,
            state: Default::default(),
            index_states: Default::default(),
        };
        let cells = vec!["c0".into(), "c1".into(), "c2".into()];

        let dates = [
            Datum::Null,
            Datum::Date(simpledb_common::types::parse_date_str("1969-12-31").unwrap()),
            Datum::Date(simpledb_common::types::parse_date_str("1970-01-01").unwrap()),
            Datum::Date(simpledb_common::types::parse_date_str("2000-02-29").unwrap()),
            Datum::Date(simpledb_common::types::parse_date_str("2023-12-31").unwrap()),
            Datum::Date(simpledb_common::types::parse_date_str("2024-01-01").unwrap()),
            Datum::Date(simpledb_common::types::parse_date_str("2024-12-31").unwrap()),
            Datum::Date(simpledb_common::types::parse_date_str("2025-01-01").unwrap()),
            Datum::Date(simpledb_common::types::parse_date_str("2026-06-15").unwrap()),
        ];
        let timestamps = [
            Datum::Null,
            Datum::Timestamp(-1),
            Datum::Timestamp(0),
            Datum::Timestamp(
                simpledb_common::types::parse_timestamp_str("2024-12-31 23:59:59.999999").unwrap(),
            ),
            Datum::Timestamp(
                simpledb_common::types::parse_timestamp_str("2025-01-01 00:00:00.000000").unwrap(),
            ),
            Datum::Timestamp(
                simpledb_common::types::parse_timestamp_str("2025-12-31 23:59:59.999999").unwrap(),
            ),
            Datum::Timestamp(
                simpledb_common::types::parse_timestamp_str("2026-01-01 00:00:00.000000").unwrap(),
            ),
        ];

        // 1. RANGE(YEAR(dt)) on DATE and TIMESTAMP
        let yr_spec = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::Year,
            vec![
                ("p2024".into(), Some(Datum::Int64(2025))),
                ("p2025".into(), Some(Datum::Int64(2026))),
                ("pmax".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let yr_date_hint =
            build_table_route_hint(&mk_meta(DataType::Date, yr_spec.clone())).expect("YEAR(DATE)");
        for v in &dates {
            assert_eq!(
                partition_for_hint(&yr_date_hint, std::slice::from_ref(v)),
                yr_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(YEAR(DATE)) mismatch on {v:?}"
            );
        }
        assert_eq!(
            partition_range_ids_for_hint(
                &yr_date_hint,
                &Datum::String("2025-01-01".into()),
                true,
                &Datum::String("2025-12-31".into()),
                true,
            ),
            Some(vec![1])
        );

        let yr_ts_hint = build_table_route_hint(&mk_meta(DataType::Timestamp, yr_spec.clone()))
            .expect("YEAR(TIMESTAMP)");
        for v in &timestamps {
            assert_eq!(
                partition_for_hint(&yr_ts_hint, std::slice::from_ref(v)),
                yr_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(YEAR(TIMESTAMP)) mismatch on {v:?}"
            );
        }

        // 2. RANGE(TO_DAYS(dt)) on DATE and TIMESTAMP
        let d2025 = i64::from(simpledb_common::types::parse_date_str("2025-01-01").unwrap());
        let to_days_spec = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::ToDays,
            vec![
                ("p0".into(), Some(Datum::Int64(MYSQL_TO_DAYS_UNIX_EPOCH))),
                ("p1".into(), Some(Datum::Int64(d2025 + MYSQL_TO_DAYS_UNIX_EPOCH))),
                ("pmax".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let td_date_hint = build_table_route_hint(&mk_meta(DataType::Date, to_days_spec.clone()))
            .expect("TO_DAYS(DATE)");
        for v in &dates {
            assert_eq!(
                partition_for_hint(&td_date_hint, std::slice::from_ref(v)),
                to_days_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(TO_DAYS(DATE)) mismatch on {v:?}"
            );
        }
        let td_ts_hint =
            build_table_route_hint(&mk_meta(DataType::Timestamp, to_days_spec.clone()))
                .expect("TO_DAYS(TIMESTAMP)");
        for v in &timestamps {
            assert_eq!(
                partition_for_hint(&td_ts_hint, std::slice::from_ref(v)),
                to_days_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(TO_DAYS(TIMESTAMP)) mismatch on {v:?}"
            );
        }

        // 3. RANGE(TO_SECONDS(dt)) on TIMESTAMP and DATE (including collapsed sub-day bounds)
        let ts_2025_sec = d2025 * 86_400 + MYSQL_TO_SECONDS_UNIX_EPOCH;
        let to_sec_spec = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::ToSeconds,
            vec![
                ("p0".into(), Some(Datum::Int64(ts_2025_sec))),
                ("p1".into(), Some(Datum::Int64(ts_2025_sec + 1))),
                ("p2".into(), Some(Datum::Int64(ts_2025_sec + 43_200))),
                ("pmax".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let ts_sec_hint =
            build_table_route_hint(&mk_meta(DataType::Timestamp, to_sec_spec.clone()))
                .expect("TO_SECONDS(TIMESTAMP)");
        for v in &timestamps {
            assert_eq!(
                partition_for_hint(&ts_sec_hint, std::slice::from_ref(v)),
                to_sec_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(TO_SECONDS(TIMESTAMP)) mismatch on {v:?}"
            );
        }
        let d_sec_hint = build_table_route_hint(&mk_meta(DataType::Date, to_sec_spec.clone()))
            .expect("TO_SECONDS(DATE)");
        for v in &dates {
            assert_eq!(
                partition_for_hint(&d_sec_hint, std::slice::from_ref(v)),
                to_sec_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(TO_SECONDS(DATE)) mismatch on {v:?}"
            );
        }

        // 4. RANGE(UNIX_TIMESTAMP(dt)) on TIMESTAMP and DATE
        let unix_spec = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::UnixTimestamp,
            vec![
                ("p0".into(), Some(Datum::Int64(0))),
                ("p1".into(), Some(Datum::Int64(d2025 * 86_400))),
                ("pmax".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let u_ts_hint = build_table_route_hint(&mk_meta(DataType::Timestamp, unix_spec.clone()))
            .expect("UNIX_TIMESTAMP(TIMESTAMP)");
        for v in &timestamps {
            assert_eq!(
                partition_for_hint(&u_ts_hint, std::slice::from_ref(v)),
                unix_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(UNIX_TIMESTAMP(TIMESTAMP)) mismatch on {v:?}"
            );
        }
        let u_d_hint = build_table_route_hint(&mk_meta(DataType::Date, unix_spec.clone()))
            .expect("UNIX_TIMESTAMP(DATE)");
        for v in &dates {
            assert_eq!(
                partition_for_hint(&u_d_hint, std::slice::from_ref(v)),
                unix_spec.route_values(std::slice::from_ref(v)).ok(),
                "RANGE(UNIX_TIMESTAMP(DATE)) mismatch on {v:?}"
            );
        }

        // 5. Non-monotonic RANGE(MONTH(dt)) MUST return None so proxy falls back safely!
        let month_spec = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::Month,
            vec![
                ("h1".into(), Some(Datum::Int64(7))),
                ("h2".into(), None),
            ],
            &cells,
        )
        .unwrap();
        assert!(build_table_route_hint(&mk_meta(DataType::Date, month_spec.clone())).is_none());
        assert!(build_table_route_hint(&mk_meta(DataType::Timestamp, month_spec)).is_none());

        // 6. Unsupported column types (ENUM, FLOAT, DOUBLE, JSON, TIME, BIT) MUST return None
        let hash_spec =
            PartitionSpec::new_hash(vec!["dt".into()], HashAlgo::ConsistentFmix, 4, &cells)
                .unwrap();
        for bad_dt in [
            DataType::Enum(vec!["a".into(), "b".into()]),
            DataType::Float,
            DataType::Double,
            DataType::Json,
            DataType::Time,
            DataType::Bit(8),
        ] {
            assert!(
                build_table_route_hint(&mk_meta(bad_dt.clone(), hash_spec.clone())).is_none(),
                "unsupported type {bad_dt:?} must not emit a route hint"
            );
        }

        // 7. Single-column RangeColumns on non-integer (DATE, UnsignedBigInt) + VARBINARY/BOOL
        //    + serde JSON wire round-trip over `/v1/topology/routes`
        let rc_date = PartitionSpec::new_range_columns(
            vec!["dt".into()],
            vec![
                ("p0".into(), vec![Some(Datum::Date(d2025 as i32))]),
                ("pmax".into(), vec![None]),
            ],
            &cells,
        )
        .unwrap();
        let rc_date_hint =
            build_table_route_hint(&mk_meta(DataType::Date, rc_date.clone())).expect("1-col DATE RC");
        let rt_hint: TableRouteHint =
            serde_json::from_str(&serde_json::to_string(&rc_date_hint).unwrap()).unwrap();
        assert_eq!(rt_hint, rc_date_hint);
        for v in &dates {
            assert_eq!(
                partition_for_hint(&rt_hint, std::slice::from_ref(v)),
                rc_date.route_values(std::slice::from_ref(v)).ok()
            );
        }

        let big_u = (i64::MAX as u64) + 12345;
        let rc_u64 = PartitionSpec::new_range_columns(
            vec!["dt".into()],
            vec![
                ("p0".into(), vec![Some(Datum::UInt64(big_u))]),
                ("pmax".into(), vec![None]),
            ],
            &cells,
        )
        .unwrap();
        let rc_u64_hint = build_table_route_hint(&mk_meta(DataType::UnsignedBigInt, rc_u64.clone()))
            .expect("1-col UnsignedBigInt RC");
        assert!(rc_u64_hint.unsigned_bigint);
        for v in [
            Datum::Null,
            Datum::UInt64(0),
            Datum::UInt64(big_u - 1),
            Datum::UInt64(big_u),
            Datum::UInt64(u64::MAX),
        ] {
            assert_eq!(
                partition_for_hint(&rc_u64_hint, std::slice::from_ref(&v)),
                rc_u64.route_values(std::slice::from_ref(&v)).ok()
            );
        }

        let bin_spec =
            PartitionSpec::new_hash(vec!["dt".into()], HashAlgo::ModInt, 4, &cells).unwrap();
        let bin_hint = build_table_route_hint(&mk_meta(DataType::Varbinary(16), bin_spec.clone()))
            .expect("VARBINARY ModInt HashMulti");
        for b in [
            Datum::Null,
            Datum::Bytes(bytes::Bytes::from_static(b"42")),
            Datum::Bytes(bytes::Bytes::from_static(b"\x00\xff")),
        ] {
            assert_eq!(
                partition_for_hint(&bin_hint, std::slice::from_ref(&b)),
                bin_spec.route_values(std::slice::from_ref(&b)).ok()
            );
        }

        // BOOLEAN: ConsistentFmix/KEY emit HashMulti; single-col ModInt returns None safely
        let bool_mod =
            PartitionSpec::new_hash(vec!["dt".into()], HashAlgo::ModInt, 2, &cells).unwrap();
        assert!(build_table_route_hint(&mk_meta(DataType::Boolean, bool_mod)).is_none());
        let bool_fmix =
            PartitionSpec::new_hash(vec!["dt".into()], HashAlgo::ConsistentFmix, 4, &cells)
                .unwrap();
        let bool_hint =
            build_table_route_hint(&mk_meta(DataType::Boolean, bool_fmix.clone())).unwrap();
        for b in [Datum::Null, Datum::Bool(false), Datum::Bool(true)] {
            assert_eq!(
                partition_for_hint(&bool_hint, std::slice::from_ref(&b)),
                bool_fmix.route_values(std::slice::from_ref(&b)).ok()
            );
        }
    }
}
