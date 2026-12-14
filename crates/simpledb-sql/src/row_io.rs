use crate::executor::{ExecCtx, classify_functional_or_mv_index};
use crate::expr::{
    RowScope, cmp_datum_collation, datum_to_jsonb, eval_expr, expr_collation, ident_name,
    normalize_datum_for_collation, object_name_last,
};
use crate::parser::parse_sql;
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use rust_decimal::prelude::ToPrimitive;
use simpledb_catalog::{
    ColumnDef, IndexDef, IndexKind, IndexState, InvertedIndexOptions, TableSchema,
};
use simpledb_common::codec::{
    BlobRef, StoredCell, decode_row_datums, encode_blob_key, encode_datum_memcomparable,
    encode_index_key, encode_inverted_index_key, encode_pk_suffix, encode_row_cells,
    encode_row_key_from_pk_bytes, encode_table_row_prefix, prefix_end,
};
use simpledb_common::jsonb::{CanonicalJsonVal, Jsonb};
use simpledb_common::types::CanonicalNum;
use simpledb_common::{Collation, DataType, Datum, DbError, DbResult, Lsn, Row};
use simpledb_txn::{LockMode, Transaction};
use sqlparser::ast::{CreateIndex, Expr, visit_expressions};
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashSet, VecDeque};
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};
static EXPR_PARSE_CACHE: OnceLock<DashMap<String, Arc<Expr>>> = OnceLock::new();
pub fn parse_single_expr(expr_sql: &str) -> DbResult<Arc<Expr>> {
    let cache = EXPR_PARSE_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(expr_sql) {
        return Ok(hit.value().clone());
    }
    if let Some(sqlparser::ast::Statement::Query(q)) =
        parse_sql(&format!("SELECT {expr_sql}"))?.into_iter().next()
        && let sqlparser::ast::SetExpr::Select(sel) = *q.body
        && let Some(sqlparser::ast::SelectItem::UnnamedExpr(e)) = sel.projection.into_iter().next()
    {
        let arc = Arc::new(e);
        if cache.len() < 8_192 {
            cache.insert(expr_sql.to_string(), arc.clone());
        }
        return Ok(arc);
    }
    Err(DbError::SyntaxError(format!(
        "invalid SQL expression: {expr_sql}"
    )))
}
/// Shared column-aware cast (BUG-39d: handles CI ENUM matching & non-strict SQL mode across DML, triggers, and FK cascades).
pub fn cast_column(value: &Datum, col: &ColumnDef) -> DbResult<Datum> {
    if let DataType::Enum(labels) = &col.data_type
        && !value.is_null()
    {
        if let Some(s) = value.as_str() {
            if let Some((i, label)) = labels.iter().enumerate().find(|(_, l)| {
                cmp_datum_collation(
                    &Datum::String((*l).clone()),
                    &Datum::String(s.into()),
                    col.collation,
                ) == Ordering::Equal
            }) {
                return Ok(Datum::Enum((i + 1) as u16, label.clone()));
            }
            if let Ok(n) = s.parse::<i64>()
                && let Ok(v) = Datum::Int64(n).cast_to(&col.data_type)
            {
                return Ok(v);
            }
        }
        let cast = value.cast_to(&col.data_type);
        return if cast.is_err()
            && !crate::session::sql_mode()
                .split(',')
                .any(|m| m.trim().starts_with("STRICT_"))
        {
            Ok(Datum::Enum(0, String::new()))
        } else {
            cast
        };
    }
    value.cast_to(&col.data_type)
}
pub fn parse_inverted_index_options(
    opts: &[sqlparser::ast::IndexOption],
) -> DbResult<InvertedIndexOptions> {
    for o in opts {
        if let sqlparser::ast::IndexOption::Comment(c) = o
            && let Some(raw) = c.strip_prefix("smdb_inv:")
        {
            return serde_json::from_str(raw).map_err(|e| {
                DbError::SemanticError(format!("invalid inverted index options: {e}"))
            });
        }
    }
    Ok(InvertedIndexOptions::default())
}
pub fn build_index_def(
    schema: &TableSchema,
    ci: &CreateIndex,
    inverted_hint: bool,
    state: IndexState,
) -> DbResult<IndexDef> {
    let idx_name = ci
        .name
        .as_ref()
        .map(object_name_last)
        .unwrap_or_else(|| format!("idx_{}", schema.next_index_id));
    let is_inv = inverted_hint
        || ci.using.as_ref().is_some_and(|u| {
            let s = u.to_string().to_ascii_uppercase();
            s.contains("INVERTED") || s.contains("GIN")
        });
    let (kind, columns) = if is_inv || ci.columns.len() != 1 {
        let cols: Vec<String> = ci
            .columns
            .iter()
            .map(|c| c.column.expr.to_string().trim_matches('`').into())
            .collect();
        for (i, c) in cols.iter().enumerate() {
            if schema.column_index(c).is_none() {
                return Err(DbError::ColumnNotFound(c.clone()));
            }
            if cols[..i].iter().any(|p| p.eq_ignore_ascii_case(c)) {
                return Err(DbError::SemanticError(format!(
                    "duplicate column '{c}' in index '{idx_name}'"
                )));
            }
        }
        if is_inv {
            if cols.len() != 1 {
                return Err(DbError::Unsupported(
                    "inverted index must reference a single JSON column".into(),
                ));
            }
            let ci_col = schema.column_index(&cols[0]).unwrap();
            if schema.columns[ci_col].data_type != DataType::Json {
                return Err(DbError::SemanticError(format!(
                    "inverted index requires a JSON column, got {} for '{}'",
                    schema.columns[ci_col].data_type, cols[0]
                )));
            }
        }
        (
            if is_inv {
                IndexKind::Inverted(InvertedIndexOptions::default())
            } else {
                IndexKind::BTree
            },
            cols,
        )
    } else {
        match &ci.columns[0].column.expr {
            Expr::Identifier(id) => {
                let cn = ident_name(id);
                if schema.column_index(&cn).is_none() {
                    return Err(DbError::ColumnNotFound(cn));
                }
                (IndexKind::BTree, vec![cn])
            }
            Expr::Nested(inner) => classify_functional_or_mv_index(inner)?,
            other => classify_functional_or_mv_index(other)?,
        }
    };
    if ci.unique && matches!(kind, IndexKind::Inverted(_) | IndexKind::MultiValued { .. }) {
        return Err(DbError::Unsupported(
            "UNIQUE is not supported on inverted or multi-valued indexes".into(),
        ));
    }
    Ok(IndexDef {
        index_id: schema.next_index_id,
        name: idx_name,
        columns,
        is_unique: ci.unique,
        is_global: false,
        kind,
        state,
    })
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobReadMode {
    Snapshot,
    Latest,
    At(Lsn),
}
impl From<bool> for BlobReadMode {
    #[inline]
    fn from(cur: bool) -> Self {
        if cur { Self::Latest } else { Self::Snapshot }
    }
}
pub fn generated_col_eval_order(columns: &[ColumnDef]) -> DbResult<Vec<usize>> {
    let gen_indices: Vec<usize> = columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| c.generated.is_some().then_some(i))
        .collect();
    if gen_indices.is_empty() {
        return Ok(Vec::new());
    }
    let (n, is_gen) = (
        columns.len(),
        columns
            .iter()
            .map(|c| c.generated.is_some())
            .collect::<Vec<_>>(),
    );
    let (mut rev, mut indeg) = (vec![Vec::new(); n], vec![0usize; n]);
    for &gi in &gen_indices {
        let pe = parse_single_expr(&columns[gi].generated.as_ref().unwrap().expr_sql)?;
        let mut seen = HashSet::new();
        if let ControlFlow::Break(err) = visit_expressions(&*pe, |e| {
            let cname = match e {
                Expr::Identifier(id) => Some(id.value.as_str()),
                Expr::CompoundIdentifier(ids) => ids.last().map(|id| id.value.as_str()),
                _ => None,
            };
            if let Some(cn) = cname
                && let Some(di) = columns.iter().position(|c| c.name.eq_ignore_ascii_case(cn))
            {
                if di == gi {
                    return ControlFlow::Break(DbError::SemanticError(format!(
                        "generated column '{}' cannot reference itself",
                        columns[gi].name
                    )));
                }
                if is_gen[di] && seen.insert(di) {
                    rev[di].push(gi);
                    indeg[gi] += 1;
                }
            }
            ControlFlow::Continue(())
        }) {
            return Err(err);
        }
    }
    let (mut q, mut order) = (
        gen_indices
            .iter()
            .copied()
            .filter(|&gi| indeg[gi] == 0)
            .collect::<VecDeque<_>>(),
        Vec::with_capacity(gen_indices.len()),
    );
    while let Some(u) = q.pop_front() {
        order.push(u);
        for &v in &rev[u] {
            indeg[v] -= 1;
            if indeg[v] == 0 {
                q.push_back(v);
            }
        }
    }
    if order.len() != gen_indices.len() {
        return Err(DbError::SemanticError(
            "circular dependency in generated columns".into(),
        ));
    }
    Ok(order)
}
pub fn table_scope(schema: &TableSchema, alias: Option<&str>) -> RowScope {
    RowScope::from_names_with_collations(
        Some(alias.unwrap_or(&schema.name).into()),
        &schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.collation))
            .collect::<Vec<_>>(),
    )
}
pub fn encode_table_pk_suffix(schema: &TableSchema, row: &Row) -> Bytes {
    encode_pk_suffix(
        &schema
            .pk_col_indices()
            .iter()
            .map(|&i| normalize_datum_for_collation(&row[i], schema.columns[i].collation))
            .collect::<Vec<_>>(),
    )
}
// R2-08: Precompiled per-table generated-column topological order, RowScope, and parsed ASTs.
struct CompiledTableEval {
    scope: RowScope,
    gen_steps: Vec<(usize, u16, bool, Arc<Expr>)>,
}
type TableEvalKey = (u32, u64, u64);
fn table_eval_key(schema: &TableSchema) -> TableEvalKey {
    let (mut h1, mut h2) = (
        simpledb_common::fnv1a_64(&schema.table_id.to_le_bytes()),
        0x9e37_79b9_7f4a_7c15u64 ^ (schema.columns.len() as u64),
    );
    let mut mix = |b: &[u8]| {
        for &x in b {
            h1 = (h1 ^ u64::from(x)).wrapping_mul(0x1000_0000_01b3);
            h2 = (h2.rotate_left(5) ^ u64::from(x)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
        h2 = h2.wrapping_add(b.len() as u64);
    };
    for c in &schema.columns {
        mix(&c.col_id.to_le_bytes());
        mix(c.name.as_bytes());
        mix(&[c.collation as u8]);
        if let Some(g) = &c.generated {
            mix(&[u8::from(g.stored)]);
            mix(g.expr_sql.as_bytes());
        }
    }
    (schema.table_id, h1, h2)
}
fn compiled_table_eval(schema: &TableSchema) -> DbResult<Arc<CompiledTableEval>> {
    use std::cell::RefCell;
    use std::sync::OnceLock;
    static CACHE: OnceLock<moka::sync::Cache<TableEvalKey, Arc<CompiledTableEval>>> =
        OnceLock::new();
    thread_local! {
        static LAST: RefCell<Option<(TableEvalKey, Arc<CompiledTableEval>)>> = const { RefCell::new(None) };
    }
    let key = table_eval_key(schema);
    if let Some(hit) = LAST.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(k, v)| (*k == key).then(|| v.clone()))
    }) {
        return Ok(hit);
    }
    let cache = CACHE.get_or_init(|| moka::sync::Cache::new(1024));
    let compiled = if let Some(v) = cache.get(&key) {
        v
    } else {
        let scope = table_scope(schema, None);
        let gen_steps = if schema.has_generated_columns() {
            let order = generated_col_eval_order(&schema.columns)?;
            let mut steps = Vec::new();
            for i in order {
                let col = &schema.columns[i];
                if let Some(g) = &col.generated {
                    steps.push((i, col.col_id, g.stored, parse_single_expr(&g.expr_sql)?));
                }
            }
            steps
        } else {
            Vec::new()
        };
        let v = Arc::new(CompiledTableEval { scope, gen_steps });
        cache.insert(key, v.clone());
        v
    };
    LAST.with(|c| *c.borrow_mut() = Some((key, compiled.clone())));
    Ok(compiled)
}
fn eval_generated_cols(
    schema: &TableSchema,
    row: &mut Row,
    only_virtual: bool,
    check_nn: bool,
    include: impl Fn(usize, u16) -> bool,
) -> DbResult<()> {
    if only_virtual
        && !schema
            .columns
            .iter()
            .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored))
    {
        return Ok(());
    }
    if !only_virtual && !schema.has_generated_columns() {
        return Ok(());
    }
    let compiled = compiled_table_eval(schema)?;
    for &(i, cid, stored, ref expr) in &compiled.gen_steps {
        if (!only_virtual || !stored) && include(i, cid) {
            let col = &schema.columns[i];
            let casted = cast_column(&eval_expr(expr, row, &compiled.scope)?, col)?;
            if check_nn && !col.nullable && casted.is_null() {
                return Err(DbError::NotNullViolation(col.name.clone()));
            }
            row[i] = casted;
        }
    }
    Ok(())
}
pub fn populate_generated_columns(schema: &TableSchema, row: &mut Row) -> DbResult<()> {
    eval_generated_cols(schema, row, false, true, |_, _| true)
}
async fn resolve_blob(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table_id: u32,
    epk: &[u8],
    col_id: u16,
    mode: BlobReadMode,
) -> DbResult<Datum> {
    let bkey = encode_blob_key(ctx.scoped.tenant_id(), table_id, epk, col_id);
    let bytes = match (mode, tx) {
        (BlobReadMode::Latest, Some(t)) => match t.write_buffer.get(&bkey)? {
            Some(b) => b,
            None => {
                let vis = ctx.engine.visible_lsn();
                t.observe_read_ts(vis);
                ctx.scoped.get(&bkey, vis).await?
            }
        },
        (BlobReadMode::Latest, None) => ctx.scoped.get(&bkey, ctx.engine.visible_lsn()).await?,
        (BlobReadMode::At(ts), Some(t)) => {
            t.observe_read_ts(ts);
            t.get_at(ctx.scoped, &bkey, ts).await?
        }
        (BlobReadMode::At(ts), None) => ctx.scoped.get(&bkey, ts).await?,
        (BlobReadMode::Snapshot, Some(t)) => t.get_snapshot(ctx.engine, ctx.scoped, &bkey).await?,
        (BlobReadMode::Snapshot, None) => ctx.scoped.get(&bkey, ctx.snapshot_lsn).await?,
    };
    Ok(bytes.map_or(Datum::Null, |b| Datum::Jsonb(Jsonb::from_trusted_bytes(b))))
}
pub async fn decode_row_from_cells(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    epk: &[u8],
    cells: &[StoredCell],
    needed: Option<&HashSet<u16>>,
    mode: impl Into<BlobReadMode>,
) -> DbResult<Row> {
    let (mode, mut row) = (mode.into(), Vec::with_capacity(schema.columns.len()));
    for idx in 0..schema.columns.len() {
        row.push(match cells.get(idx) {
            Some(StoredCell::Inline(d)) => d.clone(),
            Some(StoredCell::BlobRef(r)) if needed.is_none_or(|s| s.contains(&r.col_id)) => {
                resolve_blob(ctx, tx, schema.table_id, epk, r.col_id, mode).await?
            }
            _ => Datum::Null,
        });
    }
    eval_generated_cols(schema, &mut row, true, false, |_, cid| {
        needed.is_none_or(|s| s.contains(&cid))
    })?;
    Ok(row)
}
async fn decode_row_raw(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    epk: &[u8],
    raw_val: &Bytes,
    mask: Option<&[bool]>,
    mode: BlobReadMode,
) -> DbResult<Row> {
    let (mut row, blobs) = decode_row_datums(raw_val, schema.columns.len(), mask)?;
    for (idx, r) in blobs {
        row[idx] = resolve_blob(ctx, tx, schema.table_id, epk, r.col_id, mode).await?;
    }
    eval_generated_cols(schema, &mut row, true, false, |i, _| {
        mask.is_none_or(|m| m.get(i).copied().unwrap_or(true))
    })?;
    Ok(row)
}
pub async fn decode_row_with_mask(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    epk: &[u8],
    raw_val: &Bytes,
    mask: &[bool],
    mode: impl Into<BlobReadMode>,
) -> DbResult<Row> {
    decode_row_raw(ctx, tx, schema, epk, raw_val, Some(mask), mode.into()).await
}
pub async fn decode_row_with_pruning(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    schema: &TableSchema,
    epk: &[u8],
    raw_val: &Bytes,
    needed: Option<&HashSet<u16>>,
    mode: impl Into<BlobReadMode>,
) -> DbResult<Row> {
    let mask = needed.map(|ids| {
        schema
            .columns
            .iter()
            .map(|c| ids.contains(&c.col_id))
            .collect::<Vec<_>>()
    });
    decode_row_raw(ctx, tx, schema, epk, raw_val, mask.as_deref(), mode.into()).await
}
// BUG-36: ON DUPLICATE KEY UPDATE checks Ready | WriteOnly unique indexes; REPLACE INTO checks Ready ONLY.
pub async fn find_unique_conflict_pk(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
) -> DbResult<Option<Bytes>> {
    Ok(find_unique_conflict_pks_scoped(ctx, tx, schema, row, true)
        .await?
        .into_iter()
        .next())
}
pub async fn find_all_unique_conflict_pks(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
) -> DbResult<Vec<Bytes>> {
    find_unique_conflict_pks_scoped(ctx, tx, schema, row, false).await
}
async fn find_unique_conflict_pks_scoped(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
    include_wo: bool,
) -> DbResult<Vec<Bytes>> {
    let (tid, mut out) = (ctx.scoped.tenant_id(), Vec::new());
    for idx in &schema.indexes {
        if !(if include_wo {
            matches!(idx.state, IndexState::Ready | IndexState::WriteOnly)
        } else {
            idx.state == IndexState::Ready
        }) || !idx.is_unique
            || !matches!(idx.kind, IndexKind::BTree | IndexKind::Functional { .. })
        {
            continue;
        }
        let (vals, _) = eval_index_values(schema, idx, row)?;
        if vals.iter().any(Datum::is_null) {
            continue;
        }
        if let Some(ex) = tx
            .lock_and_get_latest(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                encode_index_key(tid, schema.table_id, idx.index_id, &vals, None),
                LockMode::Exclusive,
            )
            .await?
            && !out.contains(&ex)
        {
            out.push(ex);
        }
    }
    Ok(out)
}
pub async fn apply_row_update(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    old_epk: &[u8],
    old_row: &Row,
    old_cells: &[StoredCell],
    new_row: &Row,
) -> DbResult<i64> {
    let new_epk = encode_table_pk_suffix(schema, new_row);
    if new_epk.as_ref() != old_epk {
        if tx
            .lock_and_get_latest(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                encode_row_key_from_pk_bytes(ctx.tenant.tenant_id, schema.table_id, &new_epk),
                LockMode::Exclusive,
            )
            .await?
            .is_some()
        {
            return Err(DbError::DuplicateKey("PRIMARY".into()));
        }
        delete_row_and_indexes(ctx, tx, schema, old_row, old_cells).await?;
        write_row_and_indexes_with_epk(ctx, tx, schema, new_row, None, Some(&new_epk)).await
    } else {
        write_row_and_indexes_with_epk(
            ctx,
            tx,
            schema,
            new_row,
            Some((old_row, old_cells)),
            Some(old_epk),
        )
        .await
    }
}
pub async fn write_row_and_indexes(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
    old_row: Option<(&Row, &[StoredCell])>,
) -> DbResult<i64> {
    write_row_and_indexes_with_epk(ctx, tx, schema, row, old_row, None).await
}
pub async fn write_row_and_indexes_with_epk(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
    old_row: Option<(&Row, &[StoredCell])>,
    pre_epk: Option<&[u8]>,
) -> DbResult<i64> {
    let (tid, owned_epk) = (
        ctx.scoped.tenant_id(),
        pre_epk
            .is_none()
            .then(|| encode_table_pk_suffix(schema, row)),
    );
    let epk: &[u8] = pre_epk.unwrap_or_else(|| owned_epk.as_deref().unwrap());
    let (mut delta, mut cells) = (0i64, Vec::with_capacity(schema.columns.len()));
    for (i, col) in schema.columns.iter().enumerate() {
        if col.generated.as_ref().is_some_and(|g| !g.stored) {
            cells.push(StoredCell::Inline(Datum::Null));
            continue;
        }
        match &row[i] {
            Datum::Jsonb(jb) if jb.len() > schema.blob_inline_threshold_bytes => {
                let nr = BlobRef {
                    col_id: col.col_id,
                    byte_len: jb.len() as u32,
                    fingerprint: jb.fingerprint(),
                };
                if !old_row.is_some_and(|(or, oc)| {
                    matches!(oc.get(i), Some(StoredCell::BlobRef(r)) if r == &nr)
                        && matches!(&or[i], Datum::Jsonb(oj) if oj.as_bytes() == jb.as_bytes())
                }) {
                    delta += jb.len() as i64;
                    tx.put(
                        ctx.engine,
                        ctx.scoped,
                        ctx.lock_mgr,
                        encode_blob_key(tid, schema.table_id, epk, col.col_id),
                        jb.as_bytes().clone(),
                    )
                    .await?;
                }
                cells.push(StoredCell::BlobRef(nr));
            }
            val => {
                if let Some((_, oc)) = old_row
                    && let Some(StoredCell::BlobRef(r)) = oc.get(i)
                {
                    delta -= r.byte_len as i64;
                    tx.delete(
                        ctx.engine,
                        ctx.scoped,
                        ctx.lock_mgr,
                        encode_blob_key(tid, schema.table_id, epk, r.col_id),
                    )
                    .await?;
                }
                cells.push(StoredCell::Inline(val.clone()));
            }
        }
    }
    for idx in &schema.indexes {
        maintain_index_entry(
            ctx,
            tx,
            schema,
            idx,
            epk,
            Some(row),
            old_row.map(|(r, _)| r),
        )
        .await?;
    }
    let payload = encode_row_cells(&cells);
    delta += payload.len() as i64;
    tx.put(
        ctx.engine,
        ctx.scoped,
        ctx.lock_mgr,
        encode_row_key_from_pk_bytes(tid, schema.table_id, epk),
        payload,
    )
    .await?;
    Ok(delta)
}
pub async fn delete_row_and_indexes(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    row: &Row,
    old_cells: &[StoredCell],
) -> DbResult<()> {
    let (tid, epk) = (ctx.scoped.tenant_id(), encode_table_pk_suffix(schema, row));
    for cell in old_cells {
        if let StoredCell::BlobRef(r) = cell {
            tx.delete(
                ctx.engine,
                ctx.scoped,
                ctx.lock_mgr,
                encode_blob_key(tid, schema.table_id, &epk, r.col_id),
            )
            .await?;
        }
    }
    for idx in &schema.indexes {
        maintain_index_entry(ctx, tx, schema, idx, &epk, None, Some(row)).await?;
    }
    tx.delete(
        ctx.engine,
        ctx.scoped,
        ctx.lock_mgr,
        encode_row_key_from_pk_bytes(tid, schema.table_id, &epk),
    )
    .await
}
pub async fn maintain_index_entry(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    idx: &IndexDef,
    epk: &[u8],
    new_row: Option<&Row>,
    old_row: Option<&Row>,
) -> DbResult<()> {
    let tid = ctx.scoped.tenant_id();
    match &idx.kind {
        IndexKind::BTree | IndexKind::Functional { .. } => {
            // For single-column non-unique normalized string B-Tree indexes, store a compact
            // original-value payload (`[1]` when exact match with normalized key, `[2]||orig` otherwise)
            // so covering B-Tree queries (`SELECT id, city WHERE city = ?`) preserve the original text
            // without any primary-table lookup (while legacy empty-value SSTs fall back cleanly).
            let normalized_str_col =
                if matches!(idx.kind, IndexKind::BTree) && !idx.is_unique && idx.columns.len() == 1
                {
                    schema.column_index(&idx.columns[0]).filter(|&ci| {
                        let c = &schema.columns[ci];
                        matches!(c.data_type, DataType::Varchar(_) | DataType::Text)
                            && c.collation.normalizes_keys()
                    })
                } else {
                    None
                };
            let mk = |r: Option<&Row>| -> DbResult<Option<(Bytes, Bytes)>> {
                let Some(row) = r else {
                    return Ok(None);
                };
                let (vals, originals) = eval_index_values(schema, idx, row)?;
                if idx.is_unique && vals.iter().any(Datum::is_null) {
                    return Ok(None);
                }
                let key = encode_index_key(
                    tid,
                    schema.table_id,
                    idx.index_id,
                    &vals,
                    (!idx.is_unique).then_some(epk),
                );
                let val = if idx.is_unique {
                    Bytes::copy_from_slice(epk)
                } else if let Some(ci) = normalized_str_col {
                    match (&row[ci], vals.first()) {
                        (Datum::String(orig), Some(Datum::String(norm))) => {
                            if orig == norm {
                                Bytes::from_static(&[1])
                            } else {
                                let mut b = Vec::with_capacity(1 + orig.len());
                                b.push(2);
                                b.extend_from_slice(orig.as_bytes());
                                Bytes::from(b)
                            }
                        }
                        _ => Bytes::new(),
                    }
                } else {
                    originals
                };
                Ok(Some((key, val)))
            };
            let (old_kv, new_kv) = (mk(old_row)?, mk(new_row)?);
            if old_kv == new_kv {
                return Ok(());
            }
            let same_key = old_kv
                .as_ref()
                .zip(new_kv.as_ref())
                .is_some_and(|((ok, _), (nk, _))| ok == nk);
            if !same_key
                && let Some((ok, _)) = old_kv
                && (!idx.is_unique
                    || tx
                        .lock_and_get_latest(
                            ctx.engine,
                            ctx.scoped,
                            ctx.lock_mgr,
                            ok.clone(),
                            LockMode::Exclusive,
                        )
                        .await?
                        .is_some_and(|ex| ex.as_ref() == epk))
            {
                tx.delete(ctx.engine, ctx.scoped, ctx.lock_mgr, ok).await?;
            }
            if let Some((nk, nv)) = new_kv {
                if idx.is_unique
                    && let Some(ex) = tx
                        .lock_and_get_latest(
                            ctx.engine,
                            ctx.scoped,
                            ctx.lock_mgr,
                            nk.clone(),
                            LockMode::Exclusive,
                        )
                        .await?
                    && ex.as_ref() != epk
                {
                    return Err(DbError::DuplicateKey(idx.name.clone()));
                }
                tx.put(ctx.engine, ctx.scoped, ctx.lock_mgr, nk, nv).await?;
            }
        }
        IndexKind::MultiValued {
            expr_sql,
            elem_type,
        } => {
            let (old_e, new_e) = (
                old_row
                    .map(|r| eval_multivalued_elems(schema, expr_sql, elem_type, r))
                    .transpose()?
                    .unwrap_or_default(),
                new_row
                    .map(|r| eval_multivalued_elems(schema, expr_sql, elem_type, r))
                    .transpose()?
                    .unwrap_or_default(),
            );
            for rem in old_e.difference(&new_e) {
                tx.delete(
                    ctx.engine,
                    ctx.scoped,
                    ctx.lock_mgr,
                    encode_inverted_index_key(tid, schema.table_id, idx.index_id, 0, rem, epk),
                )
                .await?;
            }
            for add in new_e.difference(&old_e) {
                tx.put(
                    ctx.engine,
                    ctx.scoped,
                    ctx.lock_mgr,
                    encode_inverted_index_key(tid, schema.table_id, idx.index_id, 0, add, epk),
                    Bytes::new(),
                )
                .await?;
            }
        }
        IndexKind::Inverted(opts) => {
            let Some(ci) = idx.columns.first().and_then(|c| schema.column_index(c)) else {
                return Ok(());
            };
            let (oj, nj) = (
                old_row.and_then(|r| match &r[ci] {
                    Datum::Jsonb(j) => Some(j),
                    _ => None,
                }),
                new_row.and_then(|r| match &r[ci] {
                    Datum::Jsonb(j) => Some(j),
                    _ => None,
                }),
            );
            let (removed, added) = match (oj, nj) {
                (Some(o), Some(n)) => {
                    if o.as_bytes() == n.as_bytes() {
                        return Ok(());
                    } else {
                        Jsonb::diff_leaves(o, n, opts.max_depth, &opts.exclude_paths)
                    }
                }
                (Some(o), None) => (
                    o.extract_leaves(opts.max_depth, &opts.exclude_paths)
                        .into_iter()
                        .collect(),
                    Vec::new(),
                ),
                (None, Some(n)) => (
                    Vec::new(),
                    n.extract_leaves(opts.max_depth, &opts.exclude_paths)
                        .into_iter()
                        .collect(),
                ),
                (None, None) => return Ok(()),
            };
            for (path, val) in removed {
                if let Some(pid) = ctx
                    .catalog
                    .lookup_path_id(tid, schema.table_id, idx.index_id, &path, Some(tx))
                    .await?
                {
                    tx.delete(
                        ctx.engine,
                        ctx.scoped,
                        ctx.lock_mgr,
                        encode_inverted_index_key(
                            tid,
                            schema.table_id,
                            idx.index_id,
                            pid,
                            &val,
                            epk,
                        ),
                    )
                    .await?;
                }
            }
            if !added.is_empty() {
                let pids = ctx
                    .catalog
                    .get_or_alloc_path_ids_batch(
                        tid,
                        schema.table_id,
                        idx.index_id,
                        &added.iter().map(|(p, _)| p.as_str()).collect::<Vec<_>>(),
                    )
                    .await?;
                for ((_, val), pid) in added.into_iter().zip(pids) {
                    tx.put(
                        ctx.engine,
                        ctx.scoped,
                        ctx.lock_mgr,
                        encode_inverted_index_key(
                            tid,
                            schema.table_id,
                            idx.index_id,
                            pid,
                            &val,
                            epk,
                        ),
                        Bytes::new(),
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}
pub async fn backfill_index(
    ctx: &ExecCtx<'_>,
    tx: &mut Transaction,
    schema: &TableSchema,
    idx: &IndexDef,
) -> DbResult<()> {
    let pfx = encode_table_row_prefix(ctx.scoped.tenant_id(), schema.table_id);
    for (k, v) in tx
        .scan_at(
            ctx.scoped,
            &pfx,
            &prefix_end(&pfx).unwrap(),
            ctx.engine.visible_lsn(),
        )
        .await?
    {
        let epk = &k[pfx.len()..];
        let row = decode_row_with_pruning(ctx, Some(tx), schema, epk, &v, None, true).await?;
        maintain_index_entry(ctx, tx, schema, idx, epk, Some(&row), None).await?;
    }
    Ok(())
}
pub(crate) fn canonicalize_functional_datum(val: Datum) -> Datum {
    match val {
        Datum::Float64(f) if f.is_finite() => {
            if f == 0.0 {
                Datum::Int64(0)
            } else if f.fract() == 0.0 && f >= (i64::MIN as f64) && f < 9_223_372_036_854_775_808.0
            {
                Datum::Int64(f as i64)
            } else if let Ok(dec) = rust_decimal::Decimal::try_from(f)
                && CanonicalNum::from_decimal(dec) == CanonicalNum::from_f64(f)
            {
                Datum::Decimal(dec.normalize())
            } else {
                Datum::Float64(f)
            }
        }
        Datum::WideDecimal(d) => match Datum::exact_decimal(d.normalized()) {
            Datum::Decimal(n) => canonicalize_functional_datum(Datum::Decimal(n)),
            w => w,
        },
        Datum::UInt64(u) => canonicalize_functional_datum(Datum::Decimal(u.into())),
        Datum::Decimal(dec) => {
            if dec.fract().is_zero()
                && let Some(i) = dec.to_i64()
            {
                Datum::Int64(i)
            } else {
                Datum::Decimal(dec.normalize())
            }
        }
        o => o,
    }
}
fn eval_index_values(
    schema: &TableSchema,
    idx: &IndexDef,
    row: &Row,
) -> DbResult<(Vec<Datum>, Bytes)> {
    let mut originals = BytesMut::new();
    let values = match &idx.kind {
        IndexKind::BTree => {
            let mut values = Vec::with_capacity(idx.columns.len());
            for (slot, c) in idx.columns.iter().enumerate() {
                let ci = schema
                    .column_index(c)
                    .ok_or_else(|| DbError::ColumnNotFound(c.clone()))?;
                let collation = schema.columns[ci].collation;
                // Composite non-unique keys have a spare value. Store (slot, original)
                // only for padded strings so index-only scans can return exact text.
                if !idx.is_unique
                    && idx.columns.len() > 1
                    && collation == Collation::MysqlBin
                    && matches!(&row[ci], Datum::String(s) if s.ends_with(' '))
                {
                    originals.extend_from_slice(&(slot as u32).to_be_bytes());
                    encode_datum_memcomparable(&row[ci], &mut originals);
                }
                values.push(normalize_datum_for_collation(&row[ci], collation));
            }
            values
        }
        IndexKind::Functional { expr_sql } => {
            let (parsed, compiled) = (parse_single_expr(expr_sql)?, compiled_table_eval(schema)?);
            let mut val = eval_expr(&parsed, row, &compiled.scope)?;
            if let Datum::Jsonb(ref j) = val
                && j.as_ref().object_len().is_none()
                && j.as_ref().array_len().is_none()
            {
                val = j.as_ref().to_datum();
            }
            vec![normalize_datum_for_collation(
                &canonicalize_functional_datum(val),
                expr_collation(&parsed, &compiled.scope),
            )]
        }
        _ => Vec::new(),
    };
    Ok((values, originals.freeze()))
}
fn eval_multivalued_elems(
    schema: &TableSchema,
    expr_sql: &str,
    elem_type: &DataType,
    row: &Row,
) -> DbResult<BTreeSet<CanonicalJsonVal>> {
    fn collect(
        node: simpledb_common::jsonb::JsonbRef<'_>,
        ty: &DataType,
        depth: usize,
        out: &mut BTreeSet<CanonicalJsonVal>,
    ) -> DbResult<()> {
        if depth > 32 {
            return Ok(());
        }
        for e in node.array_iter() {
            if e.array_len().is_some() {
                collect(e, ty, depth + 1, out)?;
            } else if e.object_len().is_none() {
                let casted = if depth == 0 {
                    e.to_datum().cast_to(ty)?
                } else if let Ok(c) = e.to_datum().cast_to(ty) {
                    c
                } else {
                    continue;
                };
                if let Some(cv) = CanonicalJsonVal::from_datum(&casted) {
                    out.insert(cv);
                }
            }
        }
        Ok(())
    }
    let compiled = compiled_table_eval(schema)?;
    let val = eval_expr(&*parse_single_expr(expr_sql)?, row, &compiled.scope)?;
    let mut out = BTreeSet::new();
    if !val.is_null() {
        collect(datum_to_jsonb(&val)?.as_ref(), elem_type, 0, &mut out)?;
    }
    Ok(out)
}
