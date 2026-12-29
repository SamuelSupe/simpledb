//! True backpressured streaming execution for single-table `SELECT` queries (`/v1/query/stream`).
use crate::engine::{QueryRequestOpts, SqlEngine};
use crate::executor::{ExecCtx, resolve_db_and_table};
use crate::expr::{CompiledExpr, CompiledPred, RowScope, bind_params, eval_expr, eval_predicate, expr_contains_agg, expr_has_subquery, ident_name};
use crate::parser::StatementKind;
use crate::qos::{QueryQos, STATEMENT_MICROS, approx_row_bytes};
use crate::row_io::{decode_row_with_mask, decode_row_with_pruning};
use bytes::Bytes;
use simpledb_catalog::{CatalogManager, TableSchema, TenantRegistry};
use simpledb_common::{ColumnMeta, Datum, DbError, DbResult, Lsn, Privilege, Row, TenantContext, codec};
use simpledb_storage::StorageEngine;
use simpledb_txn::TxnManager;
use sqlparser::ast::{Expr, GroupByExpr, LimitClause, SelectItem, SetExpr, Statement, TableFactor, visit_expressions};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
const STREAM_BATCH_ROWS: usize = 64;
const STREAM_SCAN_PAGE: usize = 4096;
const STREAM_CHANNEL_CAP: usize = 4;

struct StreamBatchMemGuard {
    query_used: Arc<AtomicU64>,
    counter: Arc<AtomicU64>,
    global: Option<Arc<simpledb_common::GlobalMemoryBudget>>,
    bytes: u64,
}
impl Drop for StreamBatchMemGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.query_used.fetch_sub(self.bytes, Ordering::AcqRel);
            self.counter.fetch_sub(self.bytes, Ordering::AcqRel);
            if let Some(ref gb) = self.global { gb.release_sql(self.bytes); }
        }
    }
}

fn reserve_batch_mem(
    query_used: &Arc<AtomicU64>,
    counter: &Arc<AtomicU64>,
    global: Option<Arc<simpledb_common::GlobalMemoryBudget>>,
    tenant_slug: &str,
    max_query_bytes: u64,
    max_tenant_bytes: u64,
    bytes: u64,
) -> DbResult<StreamBatchMemGuard> {
    if bytes == 0 {
        return Ok(StreamBatchMemGuard { query_used: query_used.clone(), counter: counter.clone(), global, bytes: 0 });
    }
    if let Err(cur) = query_used.try_update(Ordering::AcqRel, Ordering::Relaxed, |c| {
        let n = c.saturating_add(bytes);
        (n <= max_query_bytes).then_some(n)
    }) {
        return Err(DbError::QueryLimitExceeded(format!(
            "query memory quota exceeded ({} > {max_query_bytes} bytes)",
            cur.saturating_add(bytes)
        )));
    }
    match counter.try_update(Ordering::AcqRel, Ordering::Relaxed, |c| { let n = c.saturating_add(bytes); (n <= max_tenant_bytes).then_some(n) }) {
        Ok(_) => {
            if let Some(ref gb) = global && !gb.try_reserve_sql(bytes) {
                counter.fetch_sub(bytes, Ordering::AcqRel);
                query_used.fetch_sub(bytes, Ordering::AcqRel);
                return Err(DbError::QueryLimitExceeded(format!(
                    "node global SQL memory budget exceeded ({} + {bytes} > {} bytes)",
                    gb.sql_qos_in_use_bytes(), gb.sql_qos_budget_bytes()
                )));
            }
            Ok(StreamBatchMemGuard { query_used: query_used.clone(), counter: counter.clone(), global, bytes })
        }
        Err(cur) => {
            query_used.fetch_sub(bytes, Ordering::AcqRel);
            Err(DbError::QueryLimitExceeded(format!(
                "tenant '{tenant_slug}' working memory quota exceeded ({} > {max_tenant_bytes} bytes)",
                cur.saturating_add(bytes)
            )))
        }
    }
}

pub struct StreamBatch { pub rows: Vec<Row>, _mem: StreamBatchMemGuard }
pub struct StreamSelectHandle {
    pub columns: Vec<ColumnMeta>, pub lsn: Lsn, pub first_batch: Option<StreamBatch>,
    pub rx: mpsc::Receiver<DbResult<StreamBatch>>,
    terminal_err: Arc<parking_lot::Mutex<Option<DbError>>>,
    done: bool,
    driver: tokio::task::JoinHandle<()>,
}
impl StreamSelectHandle {
    /// Receive the next batch, guaranteeing any producer cancellation, timeout, or terminal
    /// error is surfaced even when the bounded channel was full under client backpressure.
    pub async fn next_batch(&mut self) -> Option<DbResult<StreamBatch>> {
        if self.done {
            return None;
        }
        if let Some(e) = self.terminal_err.lock().take() {
            self.done = true;
            return Some(Err(e));
        }
        if let Some(b) = self.first_batch.take() {
            return Some(Ok(b));
        }
        match self.rx.recv().await {
            Some(Ok(b)) => {
                if let Some(e) = self.terminal_err.lock().take() {
                    self.done = true;
                    return Some(Err(e));
                }
                Some(Ok(b))
            }
            Some(Err(e)) => {
                self.done = true;
                Some(Err(e))
            }
            None => {
                self.done = true;
                self.terminal_err.lock().take().map(Err)
            }
        }
    }
}
impl Drop for StreamSelectHandle { fn drop(&mut self) { self.driver.abort(); } }
#[derive(Clone)]
enum StreamProj { AllVisible, Col(usize), Compiled(CompiledExpr), Expr(Box<Expr>) }

fn is_window_or_unsafe_expr(expr: &Expr) -> bool {
    let mut bad = false;
    let _ = visit_expressions(expr, |e| if matches!(e, Expr::Function(f) if f.over.is_some()) { bad = true; ControlFlow::Break(()) } else { ControlFlow::Continue(()) });
    bad || expr_has_subquery(expr) || expr_contains_agg(expr)
}

fn all_cols_in_scope(expr: &Expr, scope: &RowScope) -> bool {
    let mut ok = true; let _ = visit_expressions(expr, |e| {
        match e {
            Expr::Identifier(id) if !scope.bindings.iter().any(|b| b.col_name.eq_ignore_ascii_case(&id.value)) => { ok = false; return ControlFlow::Break(()); }
            Expr::CompoundIdentifier(p) if p.len() != 2 || !scope.bindings.iter().any(|b| b.table_alias.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(&p[0].value)) && b.col_name.eq_ignore_ascii_case(&p[1].value)) => { ok = false; return ControlFlow::Break(()); }
            _ => {}
        }
        ControlFlow::Continue(())
    }); ok
}

fn parse_const_usize(expr: &Expr) -> Option<usize> {
    eval_expr(expr, &[], &RowScope::default()).ok()?.as_i64().and_then(|n| (n >= 0).then_some(n as usize))
}

fn next_key_after(k: &[u8]) -> Vec<u8> { let mut out = Vec::with_capacity(k.len() + 1); out.extend_from_slice(k); out.push(0); out }

fn compile_proj_expr(e: &Expr, scope: &RowScope) -> Option<StreamProj> {
    if is_window_or_unsafe_expr(e) || !all_cols_in_scope(e, scope) { return None; }
    Some(if let Some(ci) = crate::expr::try_resolve_col(e, scope) { StreamProj::Col(ci) }
        else if let Some(ce) = CompiledExpr::try_compile(e, scope) { StreamProj::Compiled(ce) } else { StreamProj::Expr(Box::new(e.clone())) })
}

fn build_scope_and_cols(schema: &TableSchema, table_alias: Option<&str>, projection: &[SelectItem]) -> Option<(RowScope, Vec<StreamProj>, Vec<ColumnMeta>)> {
    let scope = crate::row_io::table_scope(schema, table_alias); let eff_name = table_alias.unwrap_or(&schema.name);
    let (mut projs, mut cols) = (Vec::new(), Vec::new()); let push_all = |projs: &mut Vec<StreamProj>, cols: &mut Vec<ColumnMeta>| {
        projs.push(StreamProj::AllVisible);
        cols.extend(
            schema
                .visible_columns()
                .into_iter()
                .map(|(i, c)| crate::expr::schema_col_meta(schema, i, Some(eff_name), c.name.clone())),
        );
    }; for item in projection {
        match item {
            SelectItem::Wildcard(_) => push_all(&mut projs, &mut cols),
            SelectItem::QualifiedWildcard(sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(n), _)
                if crate::expr::object_name_last(n).eq_ignore_ascii_case(eff_name) => push_all(&mut projs, &mut cols),
            SelectItem::UnnamedExpr(e) => {
                projs.push(compile_proj_expr(e, &scope)?);
                if let Some(ci) = crate::expr::try_resolve_col(e, &scope) {
                    cols.push(crate::expr::schema_col_meta(schema, ci, Some(eff_name), schema.columns[ci].name.clone()));
                } else {
                    let (name, data_type) = infer_expr_col(e, schema);
                    cols.push(ColumnMeta::simple(name, data_type));
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                projs.push(compile_proj_expr(expr, &scope)?);
                if let Some(ci) = crate::expr::try_resolve_col(expr, &scope) {
                    cols.push(crate::expr::schema_col_meta(schema, ci, Some(eff_name), alias.value.clone()));
                } else {
                    cols.push(ColumnMeta::simple(alias.value.clone(), infer_expr_col(expr, schema).1));
                }
            }
            _ => return None,
        }
    }
    Some((scope, projs, cols))
}

fn infer_expr_col(mut expr: &Expr, schema: &TableSchema) -> (String, String) {
    while let Expr::Nested(inner) = expr { expr = inner; }
    let col_str = match expr { Expr::Identifier(id) => Some(id.value.as_str()), Expr::CompoundIdentifier(p) => p.last().map(|x| x.value.as_str()), _ => None };
    if let Some(name) = col_str {
        if let Some(i) = schema.column_index(name) { let c = &schema.columns[i]; return (c.name.clone(), c.sql_type()); }
        return (name.to_owned(), "ANY".into());
    }
    (expr.to_string(), "ANY".into())
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_start_stream_select(
    eng: &Arc<dyn StorageEngine>, txn: &Arc<TxnManager>, cat: &Arc<CatalogManager>, ten: &Arc<TenantRegistry>,
    tmem: &Arc<crate::qos::TenantMemRegistry>, blob_inline: usize, lsn_wait: Duration, engine: &SqlEngine,
    tenant: &TenantContext, opts: &QueryRequestOpts, sql: &str, params: &[Datum],
) -> DbResult<Option<StreamSelectHandle>> {
    if opts.session_id.is_some() || opts.tx_id.is_some() { return Ok(None); }
    let plan = engine.parse_cached_for_stream(sql)?;
    if plan.0.extended.is_some() || plan.1 != StatementKind::ReadOnly || plan.0.statements.len() != 1 { return Ok(None); }
    crate::dist_plan::check_parsed_not_internal_gidx(&plan.0)?; let mut stmt = plan.0.statements[0].clone();
    if !params.is_empty() { let mut c = 0; bind_params(&mut stmt, params, &mut c)?; }
    let Statement::Query(q) = stmt else { return Ok(None); };
    if q.with.is_some() || q.order_by.is_some() || !q.locks.is_empty() || q.fetch.is_some() || q.for_clause.is_some() || q.settings.is_some() || q.format_clause.is_some() || !q.pipe_operators.is_empty() { return Ok(None); }
    let (limit, offset) = match &q.limit_clause {
        None => (None, 0usize), Some(LimitClause::LimitOffset { limit, offset, limit_by }) => {
            if !limit_by.is_empty() { return Ok(None); }
            let lim = match limit { Some(e) => Some(match parse_const_usize(e) { Some(v) => v, None => return Ok(None) }), None => None };
            let off = match offset { Some(o) => match parse_const_usize(&o.value) { Some(v) => v, None => return Ok(None) }, None => 0 }; (lim, off)
        }
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => {
            let (Some(off), Some(lim)) = (parse_const_usize(offset), parse_const_usize(limit)) else { return Ok(None); }; (Some(lim), off)
        }
    }; let SetExpr::Select(sel) = q.body.as_ref() else { return Ok(None); };
    if sel.distinct.is_some() || sel.having.is_some() || sel.qualify.is_some() || sel.top.is_some() || sel.prewhere.is_some() || sel.into.is_some()
        || !sel.named_window.is_empty() || !sel.lateral_views.is_empty() || !sel.cluster_by.is_empty() || !sel.distribute_by.is_empty() || !sel.sort_by.is_empty()
        || !matches!(&sel.group_by, GroupByExpr::Expressions(v, m) if v.is_empty() && m.is_empty())
        || sel.from.len() != 1 || !sel.from[0].joins.is_empty()
    { return Ok(None); }
    let TableFactor::Table { name, alias, args, .. } = &sel.from[0].relation else { return Ok(None); };
    if args.is_some() || alias.as_ref().is_some_and(|a| !a.columns.is_empty()) { return Ok(None); }
    let (eff_db, tbl_name) = resolve_db_and_table(&opts.database, name)?;
    if eff_db.eq_ignore_ascii_case("information_schema") || eff_db.eq_ignore_ascii_case("performance_schema") { return Ok(None); }
    tenant.check_privilege(&eff_db, Some(&tbl_name), Privilege::Select)?;
    if sel.selection.as_ref().is_some_and(is_window_or_unsafe_expr) { return Ok(None); }
    if let Some(m) = opts.min_lsn { eng.wait_for_lsn(m, lsn_wait).await?; }
    let snap_pin = txn.pin_read_snapshot_owned(); let (snap_lsn, is_as_of) = if let Some(as_of) = opts.as_of_lsn {
        let g = eng.min_retained_gc_ts();
        if as_of < g { return Err(DbError::Storage(format!("as_of_lsn {as_of} precedes compacted GC watermark {g}"))); }
        if as_of > eng.visible_lsn() { eng.wait_for_lsn(as_of, lsn_wait).await?; }
        (as_of, true)
    } else { (snap_pin.read_ts(), false) }; eng.ensure_external_read_durable(snap_lsn).await?;
    let Some(schema) = cat.get_local_table_arc_at(tenant.tenant_id, &eff_db, &tbl_name, None, is_as_of.then_some(snap_lsn)).await? else { return Ok(None); };
    cat.table_locks.check(tenant.tenant_id, &eff_db, &schema.name, false)?;
    tenant.check_privilege(&eff_db, Some(&schema.name), Privilege::Select)?; let table_alias = alias.as_ref().map(|a| ident_name(&a.name));
    let Some((scope, projs, columns)) = build_scope_and_cols(&schema, table_alias.as_deref(), &sel.projection) else { return Ok(None); };
    if sel.selection.as_ref().is_some_and(|p| !all_cols_in_scope(p, &scope)) { return Ok(None); }
    let selection = sel.selection.clone(); let compiled_pred = selection.as_ref().and_then(|p| CompiledPred::try_compile(p, &scope));
    let needed_mask: Option<Vec<bool>> = if projs.iter().any(|p| matches!(p, StreamProj::AllVisible)) || schema.has_generated_columns() { None } else {
        let mut m = vec![false; schema.columns.len()]; let mark = |e: &Expr, m: &mut [bool]| {
            let _ = visit_expressions(e, |sub| { if let Some(ci) = crate::expr::try_resolve_col(sub, &scope) && ci < m.len() { m[ci] = true; } ControlFlow::Continue::<()>(()) });
        }; for item in &sel.projection { if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item { mark(e, &mut m); } }
        if let Some(ref pred) = selection { mark(pred, &mut m); }
        m.iter().any(|&v| !v).then_some(m)
    }; let simple_inline = !schema.has_generated_columns() && schema.columns.iter().all(|c| c.default_expr_sql.is_none());
    let timeout = Duration::from_millis([opts.timeout_ms, plan.0.max_execution_time_ms].into_iter().flatten().filter(|&m| m > 0).fold(tenant.quota.max_query_timeout_ms.clamp(1, 86_400_000), u64::min));
    let (tx, mut rx) = mpsc::channel::<DbResult<StreamBatch>>(STREAM_CHANNEL_CAP);
    let (eng_c, txn_c, cat_c, ten_c, tmem_c, tenant_c, eff_db_c) = (eng.clone(), txn.clone(), cat.clone(), ten.clone(), tmem.clone(), tenant.clone(), eff_db.into_owned());
    let visible_indices: Vec<usize> = schema.visible_columns().into_iter().map(|(i, _)| i).collect();
    let aq = engine.active_queries().register(crate::qos::ActiveQueryMeta {
        tenant_id: tenant.tenant_id,
        tenant_slug: tenant.tenant_slug.clone(),
        database: eff_db_c.clone(),
        principal: tenant.principal.clone(),
        session_id: opts.session_id.map(|id| id.to_string()),
        tx_id: opts.tx_id.map(|id| id.to_string()),
        trace_id: crate::qos::current_trace_id(),
        sql: sql.to_owned(),
    });
    let terminal_err: Arc<parking_lot::Mutex<Option<DbError>>> = Arc::new(parking_lot::Mutex::new(None));
    let terminal_err_c = terminal_err.clone();
    let driver = eng.spawn_reader(snap_lsn, Box::pin(async move {
        let _snap_pin = snap_pin; let tmem_counter = tmem_c.counter_for(tenant_c.tenant_id);
        let (max_q_mem, max_t_mem) = (tenant_c.quota.max_query_memory_bytes.max(64 << 10), tenant_c.quota.max_tenant_memory_bytes.max(64 << 10));
        let global_budget = tmem_c.global_budget();
        let query_used = Arc::new(AtomicU64::new(0));
        let qos = QueryQos::new_with_global(&tenant_c, timeout, tmem_counter.clone(), global_budget.clone())
            .with_cancel(aq.cancel.clone());
        aq.attach_mem(qos.mem_tracker());
        let _aq_guard = aq;
        let notified = _aq_guard.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let deadline_sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(qos.deadline));
        tokio::pin!(deadline_sleep);
        let pack_batch = |rows: Vec<Row>| -> DbResult<StreamBatch> {
            let bytes = rows.iter().map(|r| approx_row_bytes(r)).sum::<u64>().max(64);
            Ok(StreamBatch { rows, _mem: reserve_batch_mem(&query_used, &tmem_counter, global_budget.clone(), &tenant_c.tenant_slug, max_q_mem, max_t_mem, bytes)? })
        };
        let run_fut = crate::qos::CURRENT_DATABASE.scope(eff_db_c.clone(), STATEMENT_MICROS.scope(qos.statement_micros, async {
            if limit == Some(0) { return Ok(()); }
            let scoped = txn_c.scoped_storage(tenant_c.tenant_id);
            let ctx = ExecCtx {
                engine: &eng_c, scoped: &scoped, lock_mgr: txn_c.lock_manager(), catalog: &cat_c, tenants: &ten_c,
                tenant: &tenant_c, database: &eff_db_c, snapshot_lsn: snap_lsn, is_as_of, blob_inline_threshold: blob_inline,
                inverted_index_hint: false, dml_ignore: false, view_depth: 0, trigger_depth: 0, query_depth: 0,
                qos: &qos, auto_analyze: None, active_queries: None, statement_stats: None,
                active_txns: txn_c.active_txn_count(), plan_cache_stats: (0, 0),
            };
            let prefix = codec::encode_table_row_prefix(tenant_c.tenant_id, schema.table_id);
            let ap = crate::planner::choose_access_path_for(&schema, table_alias.as_deref(), selection.as_ref());
            let raw_preds = if simple_inline {
                selection.as_ref().map(|e| crate::vec_batch::extract_raw_preds(e, &schema, &scope))
            } else {
                None
            };
            let (mut scanned, mut skipped, mut emitted) = (0u64, 0usize, 0usize);
            let batch_byte_cap = (max_q_mem / 16).min(max_t_mem / 16).clamp(16 << 10, 512 << 10);
            let (mut batch, mut batch_bytes, mut row_buf, mut blob_buf, ncols) =
                (Vec::with_capacity(STREAM_BATCH_ROWS), 0u64, Vec::with_capacity(schema.columns.len()), Vec::new(), schema.columns.len());
            macro_rules! process_kv {
                ($rk:expr, $rv:expr) => {{
                    scanned += 1;
                    if (scanned & 255) == 0 { qos.check_deadline()?; }
                    if tenant_c.quota.max_scan_rows > 0 && scanned > tenant_c.quota.max_scan_rows {
                        return Err(DbError::QueryLimitExceeded(format!("scan row limit exceeded ({scanned} > {})", tenant_c.quota.max_scan_rows)));
                    }
                    let mut fast_ok = false;
                    if simple_inline {
                        if let Some(ref rp) = raw_preds && !rp.is_empty()
                            && !codec::eval_raw_row_preds($rv, &rp.preds, rp.max_col)?
                        {
                            continue;
                        }
                        codec::decode_row_into($rv, ncols, needed_mask.as_deref(), &mut row_buf, &mut blob_buf)?;
                        fast_ok = blob_buf.is_empty();
                    }
                    if !fast_ok {
                        row_buf = match needed_mask.as_deref() {
                            Some(m) => decode_row_with_mask(&ctx, None, &schema, &$rk[prefix.len()..], $rv, m, false).await?,
                            None => decode_row_with_pruning(&ctx, None, &schema, &$rk[prefix.len()..], $rv, None, false).await?,
                        };
                    }
                    let row_ref = &row_buf[..];
                    if let Some(ref cp) = compiled_pred { if !cp.eval(row_ref)? { continue; } }
                    else if let Some(ref pred) = selection && !eval_predicate(pred, row_ref, &scope)? { continue; }
                    if skipped < offset { skipped += 1; continue; }
                    let mut out_row = Vec::with_capacity(projs.len());
                    for p in &projs {
                        match p {
                            StreamProj::AllVisible => out_row.extend(visible_indices.iter().map(|&vi| row_ref[vi].clone())),
                            StreamProj::Col(ci) => out_row.push(row_ref.get(*ci).cloned().unwrap_or(Datum::Null)),
                            StreamProj::Compiled(ce) => out_row.push(ce.eval(row_ref)?),
                            StreamProj::Expr(e) => out_row.push(eval_expr(e, row_ref, &scope)?),
                        }
                    }
                    batch_bytes = batch_bytes.saturating_add(approx_row_bytes(&out_row));
                    batch.push(out_row);
                    emitted += 1;
                    if batch.len() >= STREAM_BATCH_ROWS || batch_bytes >= batch_byte_cap {
                        let send_b = std::mem::replace(&mut batch, Vec::with_capacity(STREAM_BATCH_ROWS));
                        batch_bytes = 0;
                        if tx.send(Ok(pack_batch(send_b)?)).await.is_err() { return Ok(()); }
                    }
                    if limit.is_some_and(|l| emitted >= l) {
                        if !batch.is_empty() { let _ = tx.send(Ok(pack_batch(std::mem::take(&mut batch))?)).await; }
                        return Ok(());
                    }
                }};
            }
            match &ap {
                crate::planner::AccessPath::PkPointGet { pk_vals } => {
                    let rk = codec::encode_row_key(tenant_c.tenant_id, schema.table_id, pk_vals);
                    if let Some(rv) = scoped.get(&rk, snap_lsn).await? {
                        for (rk, rv) in std::iter::once((rk, rv)) {
                            process_kv!(rk.as_ref(), &rv);
                        }
                    }
                }
                crate::planner::AccessPath::PkMultiPointGet { pk_vals_list } => {
                    for chunk in pk_vals_list.chunks(256) {
                        qos.check_deadline()?; if tx.is_closed() { break; }
                        let keys: Vec<Bytes> = chunk.iter().map(|pk| codec::encode_row_key(tenant_c.tenant_id, schema.table_id, pk)).collect();
                        let vals = scoped.multi_get(&keys, snap_lsn).await?;
                        for (rk, rv_opt) in keys.into_iter().zip(vals) {
                            if let Some(rv) = rv_opt { process_kv!(rk.as_ref(), &rv); }
                        }
                    }
                }
                _ => {
                    let range_plan = crate::executor::scan_ap_key_ranges(&ctx, &schema, &ap);
                    let (scan_pfx, ranges, idx_info) = match range_plan {
                        Some((p, rs, ii)) => (p, rs, ii),
                        None => {
                            let end = codec::prefix_end(&prefix).ok_or_else(|| DbError::Corruption("invalid table row prefix".into()))?;
                            (prefix.clone(), vec![(prefix.clone(), end)], None)
                        }
                    };
                    for (r_start, r_end) in ranges {
                        if r_start >= r_end { continue; }
                        let mut cursor = r_start.to_vec();
                        loop {
                            qos.check_deadline()?; if tx.is_closed() { break; }
                            if is_as_of {
                                let g = eng_c.min_retained_gc_ts();
                                if snap_lsn < g { return Err(DbError::Storage(format!("as_of_lsn {snap_lsn} precedes compacted GC watermark {g}"))); }
                            }
                            let page_byte_cap = ((max_q_mem / 4).min(max_t_mem / 4) as usize).clamp(64 << 10, 2 << 20);
                            let (mut raw_page, mut has_more, mut page_bytes) = (Vec::<(Vec<u8>, Bytes)>::with_capacity(STREAM_SCAN_PAGE.min(512)), false, 0usize);
                            scoped.visit_puts(&cursor, &r_end, snap_lsn, &mut |k, v| {
                                let eb = k.len().saturating_add(v.len()).saturating_add(48);
                                if !raw_page.is_empty() && page_bytes.saturating_add(eb) > page_byte_cap {
                                    has_more = true;
                                    return Ok(false);
                                }
                                page_bytes = page_bytes.saturating_add(eb);
                                raw_page.push((k.to_vec(), v.clone()));
                                if raw_page.len() >= STREAM_SCAN_PAGE || page_bytes >= page_byte_cap {
                                    has_more = true;
                                    return Ok(false);
                                }
                                Ok(true)
                            }).await?;
                            if raw_page.is_empty() { break; }
                            let _page_mem = reserve_batch_mem(&query_used, &tmem_counter, global_budget.clone(), &tenant_c.tenant_slug, max_q_mem, max_t_mem, page_bytes as u64)?;
                            let last_key = raw_page.last().unwrap().0.clone();
                            if let Some((idx, nc)) = idx_info {
                                let mut row_keys = Vec::with_capacity(raw_page.len());
                                for (ik, iv) in raw_page {
                                    let ikb = Bytes::from(ik);
                                    if let Some(epk) = crate::executor::scan_btree_epk(idx, scan_pfx.len(), nc, &ikb, &iv) {
                                        row_keys.push(codec::encode_row_key_from_pk_bytes(tenant_c.tenant_id, schema.table_id, &epk));
                                    }
                                }
                                for chunk in row_keys.chunks(256) {
                                    qos.check_deadline()?; if tx.is_closed() { break; }
                                    let vals = scoped.multi_get(chunk, snap_lsn).await?;
                                    for (rk, rv_opt) in chunk.iter().zip(vals) {
                                        if let Some(rv) = rv_opt { process_kv!(rk.as_ref(), &rv); }
                                    }
                                }
                            } else {
                                for (rk, rv) in raw_page {
                                    process_kv!(rk.as_slice(), &rv);
                                }
                            }
                            if !has_more { break; }
                            cursor = next_key_after(&last_key);
                        }
                    }
                }
            }
            if !batch.is_empty() { let _ = tx.send(Ok(pack_batch(batch)?)).await; }
            Ok(())
        }));
        let outcome: DbResult<()> = if _aq_guard.cancel.load(Ordering::Acquire) {
            Err(DbError::QueryCancelled("query execution was interrupted".into()))
        } else {
            tokio::select! {
                biased;
                _ = &mut notified => Err(DbError::QueryCancelled("query execution was interrupted".into())),
                _ = &mut deadline_sleep => Err(DbError::QueryLimitExceeded("query execution timeout exceeded".into())),
                res = run_fut => res,
            }
        };
        if let Err(e) = outcome {
            match e {
                DbError::QueryCancelled(_) | DbError::QueryLimitExceeded(_) => {
                    // Store out-of-band so backpressured consumers wake with error instead of
                    // draining stale buffered batches or observing silent EOF truncation.
                    let _ = terminal_err_c.lock().get_or_insert(e);
                }
                other => {
                    if let Err(mpsc::error::TrySendError::Full(Err(err))) = tx.try_send(Err(other)) {
                        let _ = terminal_err_c.lock().get_or_insert(err);
                    }
                }
            }
        }
    })).await?;
    let first_batch = match rx.recv().await {
        Some(Ok(b)) => {
            if let Some(e) = terminal_err.lock().take() {
                driver.abort();
                return Err(e);
            }
            Some(b)
        }
        Some(Err(e)) => { driver.abort(); return Err(e); }
        None => {
            if let Some(e) = terminal_err.lock().take() {
                driver.abort();
                return Err(e);
            }
            None
        }
    };
    Ok(Some(StreamSelectHandle { columns, lsn: snap_lsn, first_batch, rx, terminal_err, done: false, driver }))
}
