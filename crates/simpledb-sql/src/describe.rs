//! AST + Schema Binder for `PREPARE` metadata description (`describe_prepared_sql`),
//! view column inference (`DESCRIBE <view>` / `INFORMATION_SCHEMA.COLUMNS`), and
//! static expression type inference.
use crate::engine::SqlEngine;
use crate::executor::{ExecCtx, resolve_db_and_table};
use crate::expr::{
    RowScope, data_type_flags_and_collation, fn_arg_exprs, ident_name, object_name_last,
    object_name_part, schema_col_meta, sql_type_to_data_type,
};
use crate::parser::{ExtendedCommand as EC, ExtraCommand as XC, ParsedSql, parse_mysql_sql};
use simpledb_catalog::{CatalogManager, PartitionStrategy, RangeExpr, TableSchema, ViewSchema};
use simpledb_common::native::{RouteKeySlot, RouteTemplate, RouteTemplateKind};
use simpledb_common::{
    Collation, ColumnFlags, ColumnMeta, DataType, Datum, DbError as E, DbResult, Lsn, Privilege,
    TenantContext, TxId,
};
use simpledb_txn::Transaction;
use sqlparser::ast::{
    Assignment, AssignmentTarget, BinaryOperator as Bo, Delete, Expr, FromTable,
    FunctionArguments, GroupByExpr, Insert, JoinConstraint as Jc, JoinOperator as Jo,
    JsonTableColumn as Jtc, LimitClause, ObjectName, OnInsert, OrderByKind, Query, Select,
    SelectItem as Si, SelectItemQualifiedWildcardKind, SetExpr as Se, ShowCreateObject,
    Statement as St, TableFactor as Tf, TableObject, TableWithJoins as Twj, UnaryOperator as Uo,
    Value, visit_expressions,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AO};
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_BIND_VIEW_DEPTH: usize = 16;
const MAX_BIND_QUERY_DEPTH: usize = 32;
const MAX_EXPR_BIND_DEPTH: usize = 96;
const MAX_BIND_COLS: usize = 16_384;
const MAX_BIND_VIEW_EXPANSIONS: usize = 64;

type ViewColCache = HashMap<(String, String), Arc<Vec<BoundCol>>>;

pub(crate) struct BindBudget {
    deadline: Instant,
    cols_allocated: AtomicUsize,
    view_expansions: AtomicUsize,
    view_cache: parking_lot::Mutex<ViewColCache>,
}

impl BindBudget {
    pub(crate) fn with_deadline(deadline: Instant) -> Self {
        Self {
            deadline,
            cols_allocated: AtomicUsize::new(0),
            view_expansions: AtomicUsize::new(0),
            view_cache: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    fn check_deadline(&self) -> DbResult<()> {
        if Instant::now() >= self.deadline {
            return Err(E::QueryLimitExceeded(
                "query execution timeout exceeded".into(),
            ));
        }
        Ok(())
    }

    fn charge_cols(&self, n: usize) -> DbResult<()> {
        self.check_deadline()?;
        if n == 0 {
            return Ok(());
        }
        let prev = self.cols_allocated.fetch_add(n, AO::Relaxed);
        if prev.saturating_add(n) > MAX_BIND_COLS {
            return Err(E::QueryLimitExceeded(format!(
                "prepared statement schema binding exceeded maximum column budget ({MAX_BIND_COLS})"
            )));
        }
        Ok(())
    }

    fn charge_view_expansion(&self) -> DbResult<()> {
        self.check_deadline()?;
        let prev = self.view_expansions.fetch_add(1, AO::Relaxed);
        if prev >= MAX_BIND_VIEW_EXPANSIONS {
            return Err(E::QueryLimitExceeded(format!(
                "view expansion limit ({MAX_BIND_VIEW_EXPANSIONS}) exceeded during schema binding"
            )));
        }
        Ok(())
    }

    fn get_cached_view(&self, db: &str, name: &str) -> Option<Arc<Vec<BoundCol>>> {
        self.view_cache
            .lock()
            .get(&(db.to_ascii_lowercase(), name.to_ascii_lowercase()))
            .cloned()
    }

    fn put_cached_view(&self, db: &str, name: &str, cols: Arc<Vec<BoundCol>>) {
        self.view_cache
            .lock()
            .insert((db.to_ascii_lowercase(), name.to_ascii_lowercase()), cols);
    }
}

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Bound column metadata + static type information.
#[derive(Clone, Debug)]
pub(crate) struct BoundCol {
    pub meta: ColumnMeta,
    pub data_type: Option<DataType>,
    pub collation: Collation,
    pub nullable: bool,
    pub hidden_in_star: bool,
}

impl BoundCol {
    fn from_data_type(
        name: impl Into<String>,
        dt: DataType,
        collation: Collation,
        nullable: bool,
    ) -> Self {
        let (mut flags, collation_id) = data_type_flags_and_collation(&dt, collation);
        if !nullable {
            flags |= ColumnFlags::NOT_NULL;
        }
        Self {
            meta: ColumnMeta {
                name: name.into(),
                data_type: dt.to_string(),
                table: None,
                org_table: None,
                org_name: None,
                flags,
                collation_id,
            },
            data_type: Some(dt),
            collation,
            nullable,
            hidden_in_star: false,
        }
    }

    fn null_col(name: impl Into<String>) -> Self {
        Self {
            meta: ColumnMeta {
                name: name.into(),
                data_type: "NULL".into(),
                table: None,
                org_table: None,
                org_name: None,
                flags: 0,
                collation_id: 63,
            },
            data_type: None,
            collation: Collation::Binary,
            nullable: true,
            hidden_in_star: false,
        }
    }

    fn unknown_varchar(name: impl Into<String>, collation: Collation) -> Self {
        Self {
            meta: ColumnMeta {
                name: name.into(),
                data_type: "VARCHAR".into(),
                table: None,
                org_table: None,
                org_name: None,
                flags: 0,
                collation_id: collation.id(),
            },
            data_type: None,
            collation,
            nullable: true,
            hidden_in_star: false,
        }
    }

    fn mark_nullable(&mut self) {
        self.nullable = true;
        self.meta.flags &= !ColumnFlags::NOT_NULL;
    }

    fn with_output_name(mut self, name: String) -> Self {
        self.meta.name = name;
        self
    }
}

#[derive(Clone, Debug)]
struct BoundRel {
    db_name: Option<String>,
    org_table: Option<String>,
    alias: String,
    cols: Vec<BoundCol>,
    is_dual: bool,
}

impl BoundRel {
    fn from_schema(
        db: &str,
        schema: &TableSchema,
        alias_override: Option<&str>,
        col_aliases: &[String],
    ) -> DbResult<Self> {
        let alias = alias_override.unwrap_or(&schema.name).to_owned();
        let vis = schema.visible_columns();
        if !col_aliases.is_empty() && col_aliases.len() != vis.len() {
            return Err(E::ColumnCountMismatch(format!(
                "table '{}' has {} columns but {} column aliases were specified",
                alias,
                vis.len(),
                col_aliases.len()
            )));
        }
        let cols = vis
            .into_iter()
            .enumerate()
            .map(|(pos, (ci, cdef))| {
                let out_name = col_aliases
                    .get(pos)
                    .cloned()
                    .unwrap_or_else(|| cdef.name.clone());
                let meta = schema_col_meta(schema, ci, Some(&alias), out_name);
                BoundCol {
                    meta,
                    data_type: Some(cdef.data_type.clone()),
                    collation: cdef.collation,
                    nullable: cdef.nullable,
                    hidden_in_star: false,
                }
            })
            .collect();
        Ok(Self {
            db_name: Some(db.to_owned()),
            org_table: Some(schema.name.clone()),
            alias,
            cols,
            is_dual: false,
        })
    }

    fn from_cols(
        db_name: Option<String>,
        org_table: Option<String>,
        alias: String,
        mut cols: Vec<BoundCol>,
        col_aliases: &[String],
    ) -> DbResult<Self> {
        if !col_aliases.is_empty() && col_aliases.len() != cols.len() {
            return Err(E::ColumnCountMismatch(format!(
                "relation '{}' has {} columns but {} column aliases were specified",
                alias,
                cols.len(),
                col_aliases.len()
            )));
        }
        for (i, c) in cols.iter_mut().enumerate() {
            if let Some(ca) = col_aliases.get(i) {
                c.meta.name = ca.clone();
            }
            c.meta.table = Some(alias.clone());
            if c.meta.org_table.is_none() {
                c.meta.org_table = org_table.clone();
            }
            if c.meta.org_name.is_none() {
                c.meta.org_name = Some(c.meta.name.clone());
            }
            c.hidden_in_star = false;
        }
        Ok(Self {
            db_name,
            org_table,
            alias,
            cols,
            is_dual: false,
        })
    }

    fn dual() -> Self {
        Self {
            db_name: None,
            org_table: None,
            alias: "DUAL".into(),
            cols: Vec::new(),
            is_dual: true,
        }
    }
}

type CteEnv = HashMap<String, Arc<Vec<BoundCol>>>;

#[derive(Clone, Copy)]
struct BindEnv<'a> {
    catalog: &'a CatalogManager,
    sessions: Option<&'a crate::session::Sessions>,
    tenant: &'a TenantContext,
    session_id: Option<Uuid>,
    tx: Option<&'a Transaction>,
    catalog_lsn: Option<Lsn>,
    budget: &'a BindBudget,
}

#[derive(Clone, Copy)]
struct BindState<'a> {
    env: BindEnv<'a>,
    db: &'a str,
    view_depth: usize,
    query_depth: usize,
}

impl<'a> BindState<'a> {
    fn deeper_query(&self) -> DbResult<Self> {
        if self.query_depth >= MAX_BIND_QUERY_DEPTH {
            return Err(E::QueryLimitExceeded(
                "maximum query nesting depth exceeded".into(),
            ));
        }
        Ok(Self {
            query_depth: self.query_depth + 1,
            ..*self
        })
    }

    fn deeper_view<'b>(&self, db: &'b str) -> DbResult<BindState<'b>>
    where
        'a: 'b,
    {
        if self.view_depth >= MAX_BIND_VIEW_DEPTH {
            return Err(E::QueryLimitExceeded(
                "maximum view nesting depth exceeded".into(),
            ));
        }
        Ok(BindState {
            db,
            view_depth: self.view_depth + 1,
            ..*self
        })
    }
}

fn default_session_collation() -> Collation {
    crate::session::collation_connection()
}

fn count_placeholders_in_expr(e: &Expr, qm: &mut usize, mx: &mut usize) {
    let _ = visit_expressions(e, |sub| {
        if let Expr::Value(v) = sub
            && let Value::Placeholder(p) = &v.value
        {
            if p == "?" {
                *qm += 1;
            } else if let Some(idx) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok()) {
                *mx = (*mx).max(idx);
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

fn count_placeholders_in_parsed(parsed: &ParsedSql) -> usize {
    let (mut qm, mut mx) = (0usize, 0usize);
    for stmt in &parsed.statements {
        let _ = visit_expressions(stmt, |e| {
            if let Expr::Value(v) = e
                && let Value::Placeholder(p) = &v.value
            {
                if p == "?" {
                    qm += 1;
                } else if let Some(idx) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok()) {
                    mx = mx.max(idx);
                }
            }
            ControlFlow::<()>::Continue(())
        });
    }
    if let Some(ref w) = parsed.show_where {
        count_placeholders_in_expr(w, &mut qm, &mut mx);
    }
    if let Some(
        XC::ShowProcedureStatus { where_expr: Some(w), .. }
        | XC::ShowFunctionStatus { where_expr: Some(w), .. }
        | XC::ShowEvents { where_expr: Some(w), .. },
    ) = &parsed.extra_command
    {
        count_placeholders_in_expr(w, &mut qm, &mut mx);
    }
    qm.max(mx)
}

/// Rich metadata returned by [`SqlEngine::describe_prepared_sql_full`], including optional
/// AST-bound [`RouteTemplate`] for O(1) partition-leader routing on `COM_STMT_EXECUTE`.
#[derive(Clone, Debug)]
pub struct PreparedSqlDescription {
    pub param_count: usize,
    pub columns: Vec<ColumnMeta>,
    pub route_template: Option<RouteTemplate>,
}

/// Skip leading whitespace and SQL comments (`-- ...`, `# ...`, `/* ... */`) and return
/// the byte span of the first bare keyword token if present.
fn first_leading_keyword(sql: &str) -> Option<(usize, usize)> {
    use simpledb_common::sql_lex::{LexConfig, SqlLexer, TokenKind};
    let mut lexer = SqlLexer::with_config(sql, LexConfig::new());
    let tok = lexer.next_token()?;
    if lexer.had_unterminated_comment() || tok.kind != TokenKind::Word {
        return None;
    }
    Some((tok.start, tok.end))
}

/// Parse SQL for `describe_prepared_sql`, handling MySQL 8.0 standalone `TABLE [db.]t`
/// statements which `sqlparser`'s `MySqlDialect` does not accept at top-level.
fn parse_for_describe(sql: &str) -> DbResult<ParsedSql> {
    match parse_mysql_sql(sql) {
        Ok(p) => Ok(p),
        Err(orig_err) => {
            if let Some((s, e)) = first_leading_keyword(sql)
                && sql[s..e].eq_ignore_ascii_case("TABLE")
            {
                let rewritten = format!("{}SELECT * FROM{}", &sql[..s], &sql[e..]);
                if let Ok(parsed) = parse_mysql_sql(&rewritten)
                    && parsed.extended.is_none()
                    && parsed.extra_command.is_none()
                    && parsed.statements.len() == 1
                    && let St::Query(q) = &parsed.statements[0]
                    && q.with.is_none()
                    && let Se::Select(sel) = q.body.as_ref()
                    && sel.from.len() == 1
                    && sel.from[0].joins.is_empty()
                    && sel.selection.is_none()
                    && sel.having.is_none()
                    && matches!(sel.from[0].relation, Tf::Table { alias: None, .. })
                {
                    return Ok(parsed);
                }
            }
            Err(orig_err)
        }
    }
}

/// Public entry point called by `SqlEngine::describe_prepared_sql_full`.
pub(crate) async fn describe_prepared_sql_inner(
    engine: &SqlEngine,
    tenant: &TenantContext,
    db: &str,
    sql: &str,
    session_id: Option<Uuid>,
    tx_id: Option<TxId>,
) -> DbResult<PreparedSqlDescription> {
    let timeout_ms = tenant.quota.max_query_timeout_ms.clamp(1, 86_400_000);
    let timeout_dur = Duration::from_millis(timeout_ms);
    let deadline = Instant::now()
        .checked_add(timeout_dur)
        .unwrap_or_else(Instant::now);

    tokio::time::timeout(timeout_dur, async move {
        let parsed = parse_for_describe(sql)?;
        if parsed.extended.is_none()
            && parsed.extra_command.is_none()
            && parsed.statements.len() != 1
        {
            return Err(E::SemanticError(
                "PREPARE expects a single SQL statement".into(),
            ));
        }
        crate::dist_plan::check_parsed_not_internal_gidx(&parsed)?;
        let param_count = count_placeholders_in_parsed(&parsed);

        let tx_guard = match tx_id {
            Some(id) => engine.txn_manager().lock_tx(tenant.tenant_id, id).await.ok(),
            None => None,
        };
        let budget = BindBudget::with_deadline(deadline);
        let env = BindEnv {
            catalog: engine.catalog().as_ref(),
            sessions: Some(engine.sessions.as_ref()),
            tenant,
            session_id,
            tx: tx_guard.as_deref(),
            catalog_lsn: None,
            budget: &budget,
        };
        let st = BindState {
            env,
            db,
            view_depth: 0,
            query_depth: 0,
        };

        let cols = describe_parsed(st, &parsed).await?;
        let route_template = extract_route_template(st, &parsed).await.unwrap_or(None);
        Ok(PreparedSqlDescription {
            param_count,
            columns: cols,
            route_template,
        })
    })
    .await
    .map_err(|_| E::QueryLimitExceeded("query execution timeout exceeded".into()))?
}

/// Public entry point used by `DESCRIBE <view>` and `SHOW [FULL] COLUMNS FROM <view>`.
pub(crate) async fn describe_view_columns(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db: &str,
    view: &ViewSchema,
) -> DbResult<Vec<BoundCol>> {
    let budget = BindBudget::with_deadline(ctx.qos.deadline);
    describe_view_columns_with_budget(ctx, tx, db, view, &budget).await
}

/// Shared-budget variant used by `INFORMATION_SCHEMA.COLUMNS` so DAG views across a
/// database are memoized once and never trigger exponential re-expansion.
pub(crate) async fn describe_view_columns_with_budget(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    db: &str,
    view: &ViewSchema,
    budget: &BindBudget,
) -> DbResult<Vec<BoundCol>> {
    ctx.check_timeout()?;
    budget.check_deadline()?;
    let mut cols = if let Some(cached) = budget.get_cached_view(db, &view.name) {
        budget.charge_cols(cached.len())?;
        (*cached).clone()
    } else {
        budget.charge_view_expansion()?;
        let parsed = parse_mysql_sql(&view.query_sql)?;
        let Some(St::Query(vq)) = parsed.statements.into_iter().next() else {
            return Err(E::Corruption(format!(
                "view '{}' has invalid SQL",
                view.name
            )));
        };
        let env = BindEnv {
            catalog: ctx.catalog.as_ref(),
            sessions: None,
            tenant: ctx.tenant,
            session_id: None,
            tx,
            catalog_lsn: ctx.catalog_lsn(tx),
            budget,
        };
        let st = BindState {
            env,
            db,
            view_depth: ctx.view_depth + 1,
            query_depth: ctx.query_depth,
        };
        let mut bound = bind_query(st, &vq, &CteEnv::new(), &[]).await?;
        if !view.columns.is_empty() && view.columns.len() == bound.len() {
            for (c, vn) in bound.iter_mut().zip(&view.columns) {
                c.meta.name = vn.clone();
                c.meta.org_name = Some(vn.clone());
            }
        }
        budget.put_cached_view(db, &view.name, Arc::new(bound.clone()));
        bound
    };
    if !view.columns.is_empty() && view.columns.len() == cols.len() {
        for (c, vn) in cols.iter_mut().zip(&view.columns) {
            c.meta.name = vn.clone();
            c.meta.org_name = Some(vn.clone());
        }
    }
    for c in &mut cols {
        c.meta.table = Some(view.name.clone());
        c.meta.org_table = Some(view.name.clone());
    }
    Ok(cols)
}

/// Static expression type inference for executor projection enrichment (`project` / `group_agg` / CTAS)
/// when an expression does not directly map to a single base column.
pub(crate) fn infer_expr_type_for_scope(
    expr: &Expr,
    scope: &RowScope,
    col_types: &[DataType],
) -> Option<(DataType, Collation, bool)> {
    let mut rel_cols: Vec<BoundCol> = Vec::with_capacity(scope.bindings.len());
    for b in &scope.bindings {
        let clean_name = b.col_name.strip_prefix('\0').unwrap_or(&b.col_name);
        let dt = col_types.get(b.index).cloned();
        let mut bc = match dt {
            Some(d) => BoundCol::from_data_type(clean_name, d, b.collation, true),
            None => BoundCol::unknown_varchar(clean_name, b.collation),
        };
        bc.meta.table = b.table_alias.clone();
        rel_cols.push(bc);
    }
    let rels = if rel_cols.is_empty() {
        Vec::new()
    } else {
        vec![BoundRel {
            db_name: None,
            org_table: None,
            alias: String::new(),
            cols: rel_cols,
            is_dual: false,
        }]
    };
    let bc = infer_expr_sync(expr, &rels, &[], None).ok()?;
    bc.data_type.map(|dt| (dt, bc.collation, bc.nullable))
}

async fn describe_parsed(st: BindState<'_>, parsed: &ParsedSql) -> DbResult<Vec<ColumnMeta>> {
    if let Some(ref xc) = parsed.extra_command {
        return describe_extra_command(st, xc).await;
    }
    if let Some(ref ec) = parsed.extended {
        return describe_extended_command(st, ec).await;
    }
    let Some(stmt) = parsed.statements.first() else {
        return Ok(Vec::new());
    };
    describe_statement(st, stmt).await
}

fn describe_statement<'a>(st: BindState<'a>, stmt: &'a St) -> BoxFut<'a, DbResult<Vec<ColumnMeta>>> {
    Box::pin(async move {
        match stmt {
            St::Query(q) => {
                let bound = bind_query(st, q, &CteEnv::new(), &[]).await?;
                Ok(bound.into_iter().map(|b| b.meta).collect())
            }
            St::Insert(ins) => bind_insert(st, ins, &CteEnv::new()).await,
            St::Update(upd) => bind_update(st, upd, &CteEnv::new()).await,
            St::Delete(del) => bind_delete(st, del, &CteEnv::new()).await,
            St::ExplainTable { table_name, .. } => {
                let _ = resolve_named_relation(st, table_name, None, &[], Privilege::Select, &CteEnv::new()).await?;
                Ok(describe_table_columns(false))
            }
            St::ShowColumns { full, show_options, .. } => {
                if let Some(obj) = show_options.show_in.as_ref().and_then(|s| s.parent_name.as_ref()) {
                    let _ = resolve_named_relation(st, obj, None, &[], Privilege::Select, &CteEnv::new()).await?;
                }
                Ok(describe_table_columns(*full))
            }
            St::Explain { analyze, format, statement, .. } => {
                let _ = describe_statement(st.deeper_query()?, statement).await?;
                if *analyze {
                    return Ok(vec![ColumnMeta::simple("EXPLAIN", "TEXT")]);
                }
                if let Some(f) = format {
                    let u = format!("{f:?}").to_ascii_uppercase();
                    if u.contains("JSON") {
                        return Ok(vec![ColumnMeta::simple("EXPLAIN", "JSON")]);
                    }
                    if u.contains("TREE") {
                        return Ok(vec![ColumnMeta::simple("EXPLAIN", "TEXT")]);
                    }
                }
                Ok(explain_traditional_columns())
            }
            St::ShowDatabases { .. } | St::ShowSchemas { .. } => {
                Ok(vec![ColumnMeta::simple("Database", "VARCHAR")])
            }
            St::ShowTables { full, show_options, .. } => {
                let target_db = show_options
                    .show_in
                    .as_ref()
                    .and_then(|s| s.parent_name.as_ref())
                    .map(object_name_last)
                    .unwrap_or_else(|| st.db.to_owned());
                if !st.env.tenant.can_see_database(&target_db) {
                    return Err(E::Forbidden(format!(
                        "access denied to database '{target_db}'"
                    )));
                }
                let mut cols = vec![ColumnMeta::simple(format!("Tables_in_{target_db}"), "VARCHAR")];
                if *full {
                    cols.push(ColumnMeta::simple("Table_type", "VARCHAR"));
                }
                Ok(cols)
            }
            St::ShowViews { show_options, .. } => {
                let target_db = show_options
                    .show_in
                    .as_ref()
                    .and_then(|s| s.parent_name.as_ref())
                    .map(object_name_last)
                    .unwrap_or_else(|| st.db.to_owned());
                if !st.env.tenant.can_see_database(&target_db) {
                    return Err(E::Forbidden(format!(
                        "access denied to database '{target_db}'"
                    )));
                }
                Ok(vec![ColumnMeta::simple("View", "VARCHAR")])
            }
            St::ShowVariables { .. } | St::ShowStatus { .. } => Ok(vec![
                ColumnMeta::simple("Variable_name", "VARCHAR"),
                ColumnMeta::simple("Value", "VARCHAR"),
            ]),
            St::ShowCharset(_) => Ok(vec![
                ColumnMeta::simple("Charset", "VARCHAR"),
                ColumnMeta::simple("Description", "VARCHAR"),
                ColumnMeta::simple("Default collation", "VARCHAR"),
                ColumnMeta::simple("Maxlen", "INT"),
            ]),
            St::ShowCollation { .. } => Ok(simple_spec_cols(
                "Collation Charset Id:BIGINT Default Compiled Sortlen:BIGINT Pad_attribute",
            )),
            St::ShowProcessList { .. } => Ok(simple_spec_cols(
                "Id:BIGINT User Host db Command Time:BIGINT State Info:TEXT",
            )),
            St::ShowCreate { obj_type, obj_name } => {
                let (eff_db, tn) = resolve_db_and_table(st.db, obj_name)?;
                st.env.tenant.check_privilege(&eff_db, Some(&tn), Privilege::Select)?;
                match obj_type {
                    ShowCreateObject::View => Ok(vec![
                        ColumnMeta::simple("View", "VARCHAR"),
                        ColumnMeta::simple("Create View", "TEXT"),
                        ColumnMeta::simple("character_set_client", "VARCHAR"),
                        ColumnMeta::simple("collation_connection", "VARCHAR"),
                    ]),
                    ShowCreateObject::Trigger => Ok(show_create_trigger_columns()),
                    _ => Ok(vec![
                        ColumnMeta::simple("Table", "VARCHAR"),
                        ColumnMeta::simple("Create Table", "TEXT"),
                    ]),
                }
            }
            St::ShowVariable { variable } => {
                let words: Vec<String> = variable
                    .iter()
                    .map(|i| ident_name(i).to_ascii_uppercase())
                    .collect();
                let refs: Vec<&str> = words.iter().map(String::as_str).collect();
                match refs.as_slice() {
                    ["WARNINGS"] | ["ERRORS"] => {
                        Ok(simple_spec_cols("Level Code:INT Message:TEXT"))
                    }
                    ["COUNT", "WARNINGS"] => {
                        Ok(vec![ColumnMeta::simple("@@session.warning_count", "BIGINT")])
                    }
                    ["COUNT", "ERRORS"] => {
                        Ok(vec![ColumnMeta::simple("@@session.error_count", "BIGINT")])
                    }
                    ["GRANTS"] | ["GRANTS", "FOR", ..] => {
                        Ok(vec![ColumnMeta::simple("Grants", "VARCHAR")])
                    }
                    ["EVENTS"] => Ok(show_events_columns()),
                    ["PROCEDURE", "STATUS"] | ["FUNCTION", "STATUS"] => {
                        Ok(show_routine_status_columns())
                    }
                    _ => Ok(Vec::new()),
                }
            }
            St::Analyze(_) => Ok(simple_spec_cols("Table Op Msg_type Msg_text")),
            _ => Ok(Vec::new()),
        }
    })
}

async fn describe_extended_command(st: BindState<'_>, cmd: &EC) -> DbResult<Vec<ColumnMeta>> {
    match cmd {
        EC::ShowIndexes { table, database } => {
            let eff_db = database.as_deref().unwrap_or(st.db);
            let _ = resolve_rel_by_parts(
                st,
                Some(eff_db),
                table,
                None,
                &[],
                Privilege::Select,
                &CteEnv::new(),
            )
            .await?;
            Ok(simple_spec_cols(
                "Table Non_unique:INT Key_name Seq_in_index:INT Column_name Collation \
                 Cardinality:BIGINT Sub_part:BIGINT Packed Null Index_type Comment \
                 Index_comment Visible Expression:TEXT",
            ))
        }
        EC::ShowTableStatus { database, .. } => {
            let eff_db = database.as_deref().unwrap_or(st.db);
            if !st.env.tenant.can_see_database(eff_db) {
                return Err(E::Forbidden(format!(
                    "access denied to database '{eff_db}'"
                )));
            }
            Ok(simple_spec_cols(
                "Name Engine Version:BIGINT Row_format Rows:BIGINT Avg_row_length:BIGINT \
                 Data_length:BIGINT Max_data_length:BIGINT Index_length:BIGINT Data_free:BIGINT \
                 Auto_increment:BIGINT Create_time:TIMESTAMP Update_time:TIMESTAMP \
                 Check_time:TIMESTAMP Collation Checksum:BIGINT Create_options Comment",
            ))
        }
        EC::ShowTriggers { database, .. } => {
            let eff_db = database.as_deref().unwrap_or(st.db);
            if !st.env.tenant.can_see_database(eff_db) {
                return Err(E::Forbidden(format!(
                    "access denied to database '{eff_db}'"
                )));
            }
            Ok(vec![
                ColumnMeta::simple("Trigger", "VARCHAR"),
                ColumnMeta::simple("Event", "VARCHAR"),
                ColumnMeta::simple("Table", "VARCHAR"),
                ColumnMeta::simple("Statement", "TEXT"),
                ColumnMeta::simple("Timing", "VARCHAR"),
                ColumnMeta::simple("Created", "TIMESTAMP"),
                ColumnMeta::simple("sql_mode", "VARCHAR"),
                ColumnMeta::simple("Definer", "VARCHAR"),
                ColumnMeta::simple("character_set_client", "VARCHAR"),
                ColumnMeta::simple("collation_connection", "VARCHAR"),
                ColumnMeta::simple("Database Collation", "VARCHAR"),
            ])
        }
        EC::ShowEngines => Ok(simple_spec_cols(
            "Engine Support Comment Transactions XA Savepoints",
        )),
        EC::ShowProcesslist { .. } => Ok(simple_spec_cols(
            "Id:BIGINT User Host db Command Time:BIGINT State Info:TEXT",
        )),
        EC::ShowCreateDatabase { database } => {
            if !st.env.tenant.can_see_database(database) {
                return Err(E::Forbidden(format!(
                    "access denied to database '{database}'"
                )));
            }
            Ok(vec![
                ColumnMeta::simple("Database", "VARCHAR"),
                ColumnMeta::simple("Create Database", "TEXT"),
            ])
        }
        EC::ShowPartitions { database, table } => {
            let eff_db = database.as_deref().unwrap_or(st.db);
            let _ = resolve_rel_by_parts(
                st,
                Some(eff_db),
                table,
                None,
                &[],
                Privilege::Select,
                &CteEnv::new(),
            )
            .await?;
            Ok(simple_spec_cols(
                "partition_id:BIGINT partition_name cell_id state epoch:BIGINT",
            ))
        }
        EC::ExplainDistributed { inner_sql } => {
            let inner = parse_mysql_sql(inner_sql)?;
            let _ = Box::pin(describe_parsed(st.deeper_query()?, &inner)).await?;
            Ok(explain_traditional_columns())
        }
        EC::RenameIndex { .. }
        | EC::KillQuery { .. }
        | EC::SplitPartition { .. }
        | EC::CreateGlobalIndex { .. } => Ok(Vec::new()),
    }
}

async fn describe_extra_command(st: BindState<'_>, cmd: &XC) -> DbResult<Vec<ColumnMeta>> {
    match cmd {
        XC::ShowGrants { for_user } => {
            let header = match for_user {
                Some(u) if !u.trim().is_empty() => format!("Grants for {}", u.trim().replace('\'', "")),
                _ => format!("Grants for {}@%", st.env.tenant.principal),
            };
            Ok(vec![ColumnMeta::simple(header, "VARCHAR")])
        }
        XC::ShowProcedureStatus { .. } | XC::ShowFunctionStatus { .. } => {
            Ok(show_routine_status_columns())
        }
        XC::ShowEvents { database, .. } => {
            if let Some(d) = database
                && !st.env.tenant.can_see_database(d)
            {
                return Err(E::Forbidden(format!("access denied to database '{d}'")));
            }
            Ok(show_events_columns())
        }
        XC::ShowWarnings {
            errors_only,
            count_only,
            ..
        } => {
            if *count_only {
                let col = if *errors_only {
                    "@@session.error_count"
                } else {
                    "@@session.warning_count"
                };
                Ok(vec![ColumnMeta::simple(col, "BIGINT")])
            } else {
                Ok(simple_spec_cols("Level Code:INT Message:TEXT"))
            }
        }
        XC::ShowCreateTrigger { database, .. } => {
            let eff_db = database.as_deref().unwrap_or(st.db);
            if !st.env.tenant.can_see_database(eff_db) {
                return Err(E::Forbidden(format!(
                    "access denied to database '{eff_db}'"
                )));
            }
            Ok(show_create_trigger_columns())
        }
        XC::AnalyzeTables { .. } => Ok(simple_spec_cols("Table Op Msg_type Msg_text")),
        XC::AlterTableKeys { .. }
        | XC::AlterTableConvertCharset { .. }
        | XC::AlterTableIndexVisibility { .. }
        | XC::AlterTableTruncatePartition { .. }
        | XC::AlterTableDropPartition { .. }
        | XC::AlterTableAddPartition { .. } => Ok(Vec::new()),
    }
}

fn simple_spec_cols(spec: &str) -> Vec<ColumnMeta> {
    spec.split_whitespace()
        .map(|s| {
            let (n, t) = s.split_once(':').unwrap_or((s, "VARCHAR"));
            ColumnMeta::simple(n, t)
        })
        .collect()
}

fn describe_table_columns(full: bool) -> Vec<ColumnMeta> {
    if full {
        simple_spec_cols("Field Type Collation Null Key Default Extra Privileges Comment")
    } else {
        simple_spec_cols("Field Type Null Key Default Extra")
    }
}

fn explain_traditional_columns() -> Vec<ColumnMeta> {
    simple_spec_cols(
        "id:BIGINT select_type table partitions type possible_keys key key_len ref rows:BIGINT filtered:DOUBLE Extra",
    )
}

fn show_create_trigger_columns() -> Vec<ColumnMeta> {
    vec![
        ColumnMeta::simple("Trigger", "VARCHAR"),
        ColumnMeta::simple("sql_mode", "VARCHAR"),
        ColumnMeta::simple("SQL Original Statement", "TEXT"),
        ColumnMeta::simple("character_set_client", "VARCHAR"),
        ColumnMeta::simple("collation_connection", "VARCHAR"),
        ColumnMeta::simple("Database Collation", "VARCHAR"),
        ColumnMeta::simple("Created", "TIMESTAMP"),
    ]
}

fn show_routine_status_columns() -> Vec<ColumnMeta> {
    vec![
        ColumnMeta::simple("Db", "VARCHAR"),
        ColumnMeta::simple("Name", "VARCHAR"),
        ColumnMeta::simple("Type", "VARCHAR"),
        ColumnMeta::simple("Definer", "VARCHAR"),
        ColumnMeta::simple("Modified", "TIMESTAMP"),
        ColumnMeta::simple("Created", "TIMESTAMP"),
        ColumnMeta::simple("Security_type", "VARCHAR"),
        ColumnMeta::simple("Comment", "TEXT"),
        ColumnMeta::simple("character_set_client", "VARCHAR"),
        ColumnMeta::simple("collation_connection", "VARCHAR"),
        ColumnMeta::simple("Database Collation", "VARCHAR"),
    ]
}

fn show_events_columns() -> Vec<ColumnMeta> {
    vec![
        ColumnMeta::simple("Db", "VARCHAR"),
        ColumnMeta::simple("Name", "VARCHAR"),
        ColumnMeta::simple("Definer", "VARCHAR"),
        ColumnMeta::simple("Time zone", "VARCHAR"),
        ColumnMeta::simple("Type", "VARCHAR"),
        ColumnMeta::simple("Execute at", "TIMESTAMP"),
        ColumnMeta::simple("Interval value", "VARCHAR"),
        ColumnMeta::simple("Interval field", "VARCHAR"),
        ColumnMeta::simple("Starts", "TIMESTAMP"),
        ColumnMeta::simple("Ends", "TIMESTAMP"),
        ColumnMeta::simple("Status", "VARCHAR"),
        ColumnMeta::simple("Originator", "BIGINT"),
        ColumnMeta::simple("character_set_client", "VARCHAR"),
        ColumnMeta::simple("collation_connection", "VARCHAR"),
        ColumnMeta::simple("Database Collation", "VARCHAR"),
    ]
}

// ---------------------------------------------------------------------------
// Query / CTE / SetExpr / FROM / JOIN / DML Binding
// ---------------------------------------------------------------------------

fn bind_query<'a>(
    st: BindState<'a>,
    q: &'a Query,
    outer_ctes: &'a CteEnv,
    outer_rels: &'a [BoundRel],
) -> BoxFut<'a, DbResult<Vec<BoundCol>>> {
    Box::pin(async move {
        st.env.budget.check_deadline()?;
        let mut ctes = outer_ctes.clone();
        if let Some(ref w) = q.with {
            for cte in &w.cte_tables {
                st.env.budget.check_deadline()?;
                let cte_name = ident_name(&cte.alias.name).to_ascii_lowercase();
                let col_aliases: Vec<String> = cte
                    .alias
                    .columns
                    .iter()
                    .map(|c| ident_name(&c.name))
                    .collect();

                let mut cols = if w.recursive {
                    bind_recursive_cte(st.deeper_query()?, &cte_name, &cte.query, &col_aliases, &ctes, outer_rels).await?
                } else {
                    bind_query(st.deeper_query()?, &cte.query, &ctes, outer_rels).await?
                };
                if !col_aliases.is_empty() {
                    if col_aliases.len() != cols.len() {
                        return Err(E::ColumnCountMismatch(format!(
                            "CTE '{}' column alias count ({}) != query column count ({})",
                            cte.alias.name.value,
                            col_aliases.len(),
                            cols.len()
                        )));
                    }
                    for (c, al) in cols.iter_mut().zip(&col_aliases) {
                        c.meta.name = al.clone();
                    }
                }
                ctes.insert(cte_name, Arc::new(cols));
            }
        }

        let cols = match q.body.as_ref() {
            Se::Select(sel) => {
                bind_select(st, sel, q.order_by.as_ref(), &ctes, outer_rels).await?
            }
            Se::Insert(St::Insert(ins)) => {
                let metas = bind_insert(st, ins, &ctes).await?;
                metas
                    .into_iter()
                    .map(|m| BoundCol {
                        collation: Collation::from_id(m.collation_id).unwrap_or_else(default_session_collation),
                        data_type: None,
                        nullable: m.flags & ColumnFlags::NOT_NULL == 0,
                        hidden_in_star: false,
                        meta: m,
                    })
                    .collect()
            }
            Se::Update(St::Update(upd)) => {
                let _ = bind_update(st, upd, &ctes).await?;
                Vec::new()
            }
            Se::Delete(St::Delete(del)) => {
                let _ = bind_delete(st, del, &ctes).await?;
                Vec::new()
            }
            other => {
                let cols = bind_set_expr(st, other, &ctes, outer_rels).await?;
                if let Some(ref ob) = q.order_by
                    && let OrderByKind::Expressions(exprs) = &ob.kind
                {
                    let out_rel = BoundRel {
                        db_name: None,
                        org_table: None,
                        alias: String::new(),
                        cols: cols.clone(),
                        is_dual: false,
                    };
                    for oe in exprs {
                        if !is_ordinal_expr(&oe.expr) {
                            let _ = bind_expr(
                                st,
                                &oe.expr,
                                std::slice::from_ref(&out_rel),
                                outer_rels,
                                &ctes,
                                Some(&cols),
                            )
                            .await?;
                        }
                    }
                }
                cols
            }
        };

        // Validate LIMIT / OFFSET expressions if present.
        if let Some(ref lc) = q.limit_clause {
            match lc {
                LimitClause::LimitOffset { limit, offset, .. } => {
                    if let Some(e) = limit {
                        let _ = bind_expr(st, e, &[], outer_rels, &ctes, None).await?;
                    }
                    if let Some(o) = offset {
                        let _ = bind_expr(st, &o.value, &[], outer_rels, &ctes, None).await?;
                    }
                }
                LimitClause::OffsetCommaLimit { offset, limit } => {
                    let _ = bind_expr(st, offset, &[], outer_rels, &ctes, None).await?;
                    let _ = bind_expr(st, limit, &[], outer_rels, &ctes, None).await?;
                }
            }
        }

        Ok(cols)
    })
}

fn bind_recursive_cte<'a>(
    st: BindState<'a>,
    cte_name: &'a str,
    q: &'a Query,
    col_aliases: &'a [String],
    ctes: &'a CteEnv,
    outer_rels: &'a [BoundRel],
) -> BoxFut<'a, DbResult<Vec<BoundCol>>> {
    Box::pin(async move {
        if let Se::SetOperation { left, right, .. } = q.body.as_ref() {
            let mut anchor_cols = bind_set_expr(st, left, ctes, outer_rels).await?;
            let mut rec_ctes = ctes.clone();
            st.env.budget.charge_cols(anchor_cols.len())?;
            let mut seeded = anchor_cols.clone();
            if !col_aliases.is_empty() && col_aliases.len() == seeded.len() {
                for (c, al) in seeded.iter_mut().zip(col_aliases) {
                    c.meta.name = al.clone();
                }
            }
            rec_ctes.insert(cte_name.to_owned(), Arc::new(seeded));
            let right_cols = bind_set_expr(st, right, &rec_ctes, outer_rels).await?;
            if anchor_cols.len() != right_cols.len() {
                return Err(E::ColumnCountMismatch(format!(
                    "recursive CTE '{cte_name}' column count mismatch: {} vs {}",
                    anchor_cols.len(),
                    right_cols.len()
                )));
            }
            for (l, r) in anchor_cols.iter_mut().zip(&right_cols) {
                *l = widen_bound_cols(l, r);
            }
            Ok(anchor_cols)
        } else {
            bind_query(st, q, ctes, outer_rels).await
        }
    })
}

fn bind_set_expr<'a>(
    st: BindState<'a>,
    body: &'a Se,
    ctes: &'a CteEnv,
    outer_rels: &'a [BoundRel],
) -> BoxFut<'a, DbResult<Vec<BoundCol>>> {
    Box::pin(async move {
        match body {
            Se::Select(sel) => bind_select(st, sel, None, ctes, outer_rels).await,
            Se::Query(q) => bind_query(st.deeper_query()?, q, ctes, outer_rels).await,
            Se::SetOperation { left, right, .. } => {
                let next = st.deeper_query()?;
                let mut lcols = bind_set_expr(next, left, ctes, outer_rels).await?;
                let rcols = bind_set_expr(next, right, ctes, outer_rels).await?;
                if lcols.len() != rcols.len() {
                    return Err(E::ColumnCountMismatch(format!(
                        "set operation column count mismatch: {} vs {}",
                        lcols.len(),
                        rcols.len()
                    )));
                }
                for (l, r) in lcols.iter_mut().zip(&rcols) {
                    *l = widen_bound_cols(l, r);
                }
                Ok(lcols)
            }
            Se::Values(vals) => {
                if vals.rows.is_empty() {
                    return Ok(Vec::new());
                }
                let width = vals.rows[0].len();
                let mut acc: Vec<BoundCol> = Vec::with_capacity(width);
                for (ri, row) in vals.rows.iter().enumerate() {
                    if row.len() != width {
                        return Err(E::ColumnCountMismatch(format!(
                            "VALUES row {ri} has {} columns, expected {width}",
                            row.len()
                        )));
                    }
                    for (ci, expr) in row.iter().enumerate() {
                        let bc = bind_expr(st, expr, &[], outer_rels, ctes, None)
                            .await?
                            .with_output_name(format!("column_{ci}"));
                        if ri == 0 {
                            acc.push(bc);
                        } else {
                            acc[ci] = widen_bound_cols(&acc[ci], &bc);
                        }
                    }
                }
                Ok(acc)
            }
            Se::Table(tbl) => {
                let tname = tbl
                    .table_name
                    .as_ref()
                    .map(|i| i.value.as_str())
                    .ok_or_else(|| E::SyntaxError("TABLE missing table name".into()))?;
                let sname = tbl.schema_name.as_ref().map(|i| i.value.as_str());
                let rel = resolve_rel_by_parts(
                    st,
                    sname,
                    tname,
                    None,
                    &[],
                    Privilege::Select,
                    ctes,
                )
                .await?;
                Ok(rel.cols)
            }
            other => Err(E::Unsupported(format!("query body {other}"))),
        }
    })
}

fn bind_select<'a>(
    st: BindState<'a>,
    sel: &'a Select,
    order_by: Option<&'a sqlparser::ast::OrderBy>,
    ctes: &'a CteEnv,
    outer_rels: &'a [BoundRel],
) -> BoxFut<'a, DbResult<Vec<BoundCol>>> {
    Box::pin(async move {
        let mut rels: Vec<BoundRel> = Vec::new();
        for twj in &sel.from {
            let mut joined = bind_table_with_joins(st, twj, ctes, outer_rels, &rels).await?;
            rels.append(&mut joined);
        }

        // Enforce MySQL DUAL rules (matching executor/join.rs).
        let has_dual = rels.iter().any(|r| r.is_dual);
        if has_dual {
            let multi_or_join = sel.from.len() > 1
                || sel.from.first().is_some_and(|f| !f.joins.is_empty())
                || sel.from.first().is_some_and(|f| matches!(f.relation, Tf::NestedJoin { .. }));
            if multi_or_join {
                return Err(E::SyntaxError(
                    "You have an error in your SQL syntax; virtual table DUAL cannot be used in a JOIN or multi-table FROM clause".into(),
                ));
            }
            if sel
                .projection
                .iter()
                .any(|it| matches!(it, Si::Wildcard(_) | Si::QualifiedWildcard(..)))
            {
                return Err(E::SqlSignal {
                    errno: 1096,
                    sql_state: "HY000".into(),
                    message: "No tables used".into(),
                });
            }
        }

        // Bind projection list.
        let mut out_cols: Vec<BoundCol> = Vec::new();
        for item in &sel.projection {
            match item {
                Si::Wildcard(_) => {
                    let non_dual: Vec<&BoundRel> = rels.iter().filter(|r| !r.is_dual).collect();
                    if non_dual.is_empty() {
                        return Err(E::SqlSignal {
                            errno: 1096,
                            sql_state: "HY000".into(),
                            message: "No tables used".into(),
                        });
                    }
                    let add_cnt: usize = non_dual
                        .iter()
                        .map(|r| r.cols.iter().filter(|c| !c.hidden_in_star).count())
                        .sum();
                    st.env.budget.charge_cols(add_cnt)?;
                    for rel in non_dual {
                        for c in &rel.cols {
                            if !c.hidden_in_star {
                                out_cols.push(c.clone());
                            }
                        }
                    }
                }
                Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(obj), _) => {
                    let matched = match_qualified_wildcard(obj, &rels)?;
                    let add_cnt: usize = matched.iter().map(|r| r.cols.len()).sum();
                    st.env.budget.charge_cols(add_cnt)?;
                    for rel in matched {
                        for c in &rel.cols {
                            out_cols.push(c.clone());
                        }
                    }
                }
                Si::UnnamedExpr(e) => {
                    st.env.budget.charge_cols(1)?;
                    let name = default_expr_col_name(e);
                    let bc = bind_expr(st, e, &rels, outer_rels, ctes, None)
                        .await?
                        .with_output_name(name);
                    out_cols.push(bc);
                }
                Si::ExprWithAlias { expr, alias } => {
                    st.env.budget.charge_cols(1)?;
                    let bc = bind_expr(st, expr, &rels, outer_rels, ctes, None)
                        .await?
                        .with_output_name(ident_name(alias));
                    out_cols.push(bc);
                }
                Si::ExprWithAliases { expr, aliases } => {
                    st.env.budget.charge_cols(1)?;
                    let name = aliases
                        .first()
                        .map(ident_name)
                        .unwrap_or_else(|| default_expr_col_name(expr));
                    let bc = bind_expr(st, expr, &rels, outer_rels, ctes, None)
                        .await?
                        .with_output_name(name);
                    out_cols.push(bc);
                }
                other => {
                    return Err(E::Unsupported(format!(
                        "unsupported projection item: {other}"
                    )));
                }
            }
        }

        // Validate WHERE clause (including subqueries & column existence).
        if let Some(ref w) = sel.selection {
            let _ = bind_expr(st, w, &rels, outer_rels, ctes, None).await?;
        }

        // Validate GROUP BY.
        if let GroupByExpr::Expressions(exprs, _) = &sel.group_by {
            for ge in exprs {
                if !is_ordinal_expr(ge) {
                    let _ = bind_expr(st, ge, &rels, outer_rels, ctes, Some(&out_cols)).await?;
                }
            }
        }

        // Validate HAVING (allows SELECT aliases as well as FROM cols).
        if let Some(ref h) = sel.having {
            let _ = bind_expr(st, h, &rels, outer_rels, ctes, Some(&out_cols)).await?;
        }

        // Validate QUALIFY if present.
        if let Some(ref qual) = sel.qualify {
            let _ = bind_expr(st, qual, &rels, outer_rels, ctes, Some(&out_cols)).await?;
        }

        // Validate named WINDOW definitions.
        for def in &sel.named_window {
            if let sqlparser::ast::NamedWindowExpr::WindowSpec(ws) = &def.1 {
                for pe in &ws.partition_by {
                    let _ = bind_expr(st, pe, &rels, outer_rels, ctes, Some(&out_cols)).await?;
                }
                for oe in &ws.order_by {
                    if !is_ordinal_expr(&oe.expr) {
                        let _ = bind_expr(st, &oe.expr, &rels, outer_rels, ctes, Some(&out_cols)).await?;
                    }
                }
            }
        }

        // Validate ORDER BY.
        if let Some(ob) = order_by
            && let OrderByKind::Expressions(exprs) = &ob.kind
        {
            for oe in exprs {
                if !is_ordinal_expr(&oe.expr) {
                    let _ = bind_expr(st, &oe.expr, &rels, outer_rels, ctes, Some(&out_cols)).await?;
                }
            }
        }

        Ok(out_cols)
    })
}

fn bind_table_with_joins<'a>(
    st: BindState<'a>,
    twj: &'a Twj,
    ctes: &'a CteEnv,
    outer_rels: &'a [BoundRel],
    preceding_rels: &'a [BoundRel],
) -> BoxFut<'a, DbResult<Vec<BoundRel>>> {
    Box::pin(async move {
        st.env.budget.check_deadline()?;
        let needs_outer = |tf: &Tf| {
            matches!(
                tf,
                Tf::Derived { lateral: true, .. } | Tf::JsonTable { .. } | Tf::NestedJoin { .. }
            )
        };
        let mut combined_outer: Vec<BoundRel> = Vec::new();
        let mut combined_built = false;
        let mut rels = if needs_outer(&twj.relation) {
            combined_outer = outer_rels.to_vec();
            combined_outer.extend_from_slice(preceding_rels);
            combined_built = true;
            bind_table_factor(st, &twj.relation, ctes, &combined_outer, Privilege::Select).await?
        } else {
            bind_table_factor(st, &twj.relation, ctes, &[], Privilege::Select).await?
        };

        for join in &twj.joins {
            st.env.budget.check_deadline()?;
            let mut right_rels = if needs_outer(&join.relation) {
                if !combined_built {
                    combined_outer = outer_rels.to_vec();
                    combined_outer.extend_from_slice(preceding_rels);
                    combined_built = true;
                }
                let mut lateral_outer = combined_outer.clone();
                lateral_outer.extend_from_slice(&rels);
                bind_table_factor(st, &join.relation, ctes, &lateral_outer, Privilege::Select).await?
            } else {
                bind_table_factor(st, &join.relation, ctes, &[], Privilege::Select).await?
            };

            // Apply outer join nullability.
            let (null_left, null_right) = match &join.join_operator {
                Jo::Left(_) | Jo::LeftOuter(_) => (false, true),
                Jo::Right(_) | Jo::RightOuter(_) => (true, false),
                Jo::FullOuter(_) => (true, true),
                _ => (false, false),
            };
            if null_left {
                for r in &mut rels {
                    for c in &mut r.cols {
                        c.mark_nullable();
                    }
                }
            }
            if null_right {
                for r in &mut right_rels {
                    for c in &mut r.cols {
                        c.mark_nullable();
                    }
                }
            }

            // Handle USING / NATURAL join column validation & coalescing for `*`.
            match join_constraint_of(&join.join_operator) {
                Some(Jc::Using(ucols)) => {
                    for uc in ucols {
                        let cname = object_name_last(uc);
                        let in_left = rels
                            .iter()
                            .any(|r| r.cols.iter().any(|c| c.meta.name.eq_ignore_ascii_case(&cname)));
                        let in_right = right_rels
                            .iter()
                            .any(|r| r.cols.iter().any(|c| c.meta.name.eq_ignore_ascii_case(&cname)));
                        if !in_left || !in_right {
                            return Err(E::ColumnNotFound(cname));
                        }
                        for r in &mut right_rels {
                            for c in &mut r.cols {
                                if c.meta.name.eq_ignore_ascii_case(&cname) {
                                    c.hidden_in_star = true;
                                }
                            }
                        }
                    }
                }
                Some(Jc::Natural) => {
                    let left_names: HashSet<String> = rels
                        .iter()
                        .flat_map(|r| r.cols.iter().map(|c| c.meta.name.to_ascii_lowercase()))
                        .collect();
                    for r in &mut right_rels {
                        for c in &mut r.cols {
                            if left_names.contains(&c.meta.name.to_ascii_lowercase()) {
                                c.hidden_in_star = true;
                            }
                        }
                    }
                }
                _ => {}
            }

            rels.append(&mut right_rels);

            // Validate ON expression against all joined relations + outer scope.
            if let Some(Jc::On(on_expr)) = join_constraint_of(&join.join_operator) {
                let _ = bind_expr(st, on_expr, &rels, outer_rels, ctes, None).await?;
            }
        }

        Ok(rels)
    })
}

fn join_constraint_of(op: &Jo) -> Option<&Jc> {
    match op {
        Jo::Join(c)
        | Jo::Inner(c)
        | Jo::Left(c)
        | Jo::LeftOuter(c)
        | Jo::Right(c)
        | Jo::RightOuter(c)
        | Jo::FullOuter(c)
        | Jo::CrossJoin(c)
        | Jo::Semi(c)
        | Jo::LeftSemi(c)
        | Jo::RightSemi(c)
        | Jo::Anti(c)
        | Jo::LeftAnti(c)
        | Jo::RightAnti(c)
        | Jo::StraightJoin(c) => Some(c),
        _ => None,
    }
}

fn bind_table_factor<'a>(
    st: BindState<'a>,
    tf: &'a Tf,
    ctes: &'a CteEnv,
    outer_rels: &'a [BoundRel],
    req_priv: Privilege,
) -> BoxFut<'a, DbResult<Vec<BoundRel>>> {
    Box::pin(async move {
        match tf {
            Tf::Table { name, alias, .. } => {
                let alias_name = alias.as_ref().map(|a| ident_name(&a.name));
                let col_aliases: Vec<String> = alias
                    .as_ref()
                    .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect())
                    .unwrap_or_default();
                let rel = resolve_named_relation(
                    st,
                    name,
                    alias_name.as_deref(),
                    &col_aliases,
                    req_priv,
                    ctes,
                )
                .await?;
                Ok(vec![rel])
            }
            Tf::Derived {
                lateral,
                subquery,
                alias,
                ..
            } => {
                let sub_outer: &[BoundRel] = if *lateral { outer_rels } else { &[] };
                let cols = bind_query(st.deeper_query()?, subquery, ctes, sub_outer).await?;
                let alias_name = alias
                    .as_ref()
                    .map(|a| ident_name(&a.name))
                    .unwrap_or_default();
                let col_aliases: Vec<String> = alias
                    .as_ref()
                    .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect())
                    .unwrap_or_default();
                Ok(vec![BoundRel::from_cols(
                    None,
                    None,
                    alias_name,
                    cols,
                    &col_aliases,
                )?])
            }
            Tf::NestedJoin {
                table_with_joins, ..
            } => bind_table_with_joins(st, table_with_joins, ctes, outer_rels, &[]).await,
            Tf::JsonTable {
                json_expr,
                columns,
                alias,
                ..
            } => {
                // JSON_TABLE is implicitly LATERAL; validate json_expr against outer/preceding rels.
                let _ = bind_expr(st, json_expr, outer_rels, &[], ctes, None).await?;
                let mut cols = Vec::new();
                collect_json_table_bound_cols(columns, &mut cols)?;
                let alias_name = alias
                    .as_ref()
                    .map(|a| ident_name(&a.name))
                    .unwrap_or_default();
                let col_aliases: Vec<String> = alias
                    .as_ref()
                    .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect())
                    .unwrap_or_default();
                Ok(vec![BoundRel::from_cols(
                    None,
                    None,
                    alias_name,
                    cols,
                    &col_aliases,
                )?])
            }
            other => Err(E::Unsupported(format!(
                "unsupported table factor: {other}"
            ))),
        }
    })
}

fn collect_json_table_bound_cols(cols: &[Jtc], out: &mut Vec<BoundCol>) -> DbResult<()> {
    let conn_coll = default_session_collation();
    for c in cols {
        match c {
            Jtc::ForOrdinality(id) => {
                out.push(BoundCol::from_data_type(
                    ident_name(id),
                    DataType::UnsignedBigInt,
                    Collation::Binary,
                    false,
                ));
            }
            Jtc::Named(nc) => {
                let dt = sql_type_to_data_type(&nc.r#type)?;
                let coll = match dt {
                    DataType::Varchar(_) | DataType::Text | DataType::Enum(_) => conn_coll,
                    DataType::Binary(_) | DataType::Varbinary(_) | DataType::Blob => Collation::Binary,
                    _ => Collation::Binary,
                };
                out.push(BoundCol::from_data_type(
                    ident_name(&nc.name),
                    dt,
                    coll,
                    true,
                ));
            }
            Jtc::Nested(nest) => collect_json_table_bound_cols(&nest.columns, out)?,
        }
    }
    Ok(())
}

async fn resolve_named_relation(
    st: BindState<'_>,
    name: &ObjectName,
    alias: Option<&str>,
    col_aliases: &[String],
    req_priv: Privilege,
    ctes: &CteEnv,
) -> DbResult<BoundRel> {
    let (ref_db, tbl) = match name.0.len() {
        0 => return Err(E::SyntaxError("empty object name".into())),
        1 => (None, object_name_last(name)),
        2 => (
            Some(object_name_part(&name.0[0])),
            object_name_part(&name.0[1]),
        ),
        _ => return Err(E::Unsupported(format!("unsupported multi-part object name '{name}'"))),
    };
    resolve_rel_by_parts(st, ref_db.as_deref(), &tbl, alias, col_aliases, req_priv, ctes).await
}

fn resolve_rel_by_parts<'a>(
    st: BindState<'a>,
    ref_db: Option<&'a str>,
    tbl: &'a str,
    alias: Option<&'a str>,
    col_aliases: &'a [String],
    req_priv: Privilege,
    ctes: &'a CteEnv,
) -> BoxFut<'a, DbResult<BoundRel>> {
    Box::pin(async move {
        st.env.budget.check_deadline()?;
        // 1. CTE lookup (unqualified names only).
        if ref_db.is_none()
            && let Some(cte_cols) = ctes.get(&tbl.to_ascii_lowercase())
        {
            st.env.budget.charge_cols(cte_cols.len())?;
            return BoundRel::from_cols(
                None,
                None,
                alias.unwrap_or(tbl).to_owned(),
                (**cte_cols).clone(),
                col_aliases,
            );
        }

        // 2. Virtual DUAL table (unqualified only).
        if ref_db.is_none() && tbl.eq_ignore_ascii_case("dual") {
            return Ok(BoundRel::dual());
        }

        crate::dist_plan::check_not_internal_gidx(tbl)?;

        let eff_db = ref_db.unwrap_or(st.db);

        // 3. Built-in `information_schema.<tbl>` validation & exact column expansion.
        if eff_db.eq_ignore_ascii_case("information_schema") {
            st.env
                .tenant
                .check_privilege("information_schema", Some(tbl), req_priv)?;
            let is_cols = crate::info_schema::information_schema_columns(tbl)
                .ok_or_else(|| E::TableNotFound(format!("information_schema.{tbl}")))?;
            st.env.budget.charge_cols(is_cols.len())?;
            let bound_cols: Vec<BoundCol> = is_cols
                .into_iter()
                .map(|(cname, dt, coll)| BoundCol::from_data_type(cname, dt, coll, true))
                .collect();
            return BoundRel::from_cols(
                Some("information_schema".into()),
                Some(tbl.to_ascii_uppercase()),
                alias.unwrap_or(tbl).to_owned(),
                bound_cols,
                col_aliases,
            );
        }

        // 4. Enforce RBAC privilege BEFORE probing catalog/temp table existence so unauthorized
        //    users cannot enumerate table names or schemas via `PREPARE`.
        st.env
            .tenant
            .check_privilege(eff_db, Some(tbl), req_priv)?;

        // 5. Session temporary tables (top-level queries only; views cannot reference temp tables).
        if st.view_depth == 0 {
            let temp_schema = if let (Some(sessions), Some(sid)) = (st.env.sessions, st.env.session_id) {
                sessions.lookup_temp_table_schema(st.env.tenant, sid, eff_db, tbl)
            } else {
                crate::session::get_temp_table_schema(eff_db, tbl)
            };
            if let Some(schema) = temp_schema {
                st.env.budget.charge_cols(schema.columns.len())?;
                return BoundRel::from_schema(eff_db, &schema, alias, col_aliases);
            }
        }

        // 6. Persistent catalog base table.
        let tid = st.env.tenant.tenant_id;
        if let Some(schema) = st
            .env
            .catalog
            .get_table_arc_at(tid, eff_db, tbl, st.env.tx, st.env.catalog_lsn)
            .await?
        {
            st.env.budget.charge_cols(schema.columns.len())?;
            return BoundRel::from_schema(eff_db, &schema, alias, col_aliases);
        }

        // 7. Catalog view (expanded recursively up to MAX_BIND_VIEW_DEPTH with DAG memoization).
        if let Some(view) = st
            .env
            .catalog
            .get_view_at(tid, eff_db, tbl, st.env.tx, st.env.catalog_lsn)
            .await?
        {
            let vcols = if let Some(cached) = st.env.budget.get_cached_view(eff_db, &view.name) {
                st.env.budget.charge_cols(cached.len())?;
                (*cached).clone()
            } else {
                st.env.budget.charge_view_expansion()?;
                let vparsed = parse_mysql_sql(&view.query_sql)?;
                let Some(St::Query(vq)) = vparsed.statements.into_iter().next() else {
                    return Err(E::Corruption(format!("view '{}' has invalid SQL", view.name)));
                };
                let vst = st.deeper_view(eff_db)?;
                let mut bound = bind_query(vst, &vq, &CteEnv::new(), &[]).await?;
                if !view.columns.is_empty() && view.columns.len() == bound.len() {
                    for (c, vn) in bound.iter_mut().zip(&view.columns) {
                        c.meta.name = vn.clone();
                    }
                }
                st.env
                    .budget
                    .put_cached_view(eff_db, &view.name, Arc::new(bound.clone()));
                bound
            };
            return BoundRel::from_cols(
                Some(eff_db.to_owned()),
                Some(view.name.clone()),
                alias.unwrap_or(&view.name).to_owned(),
                vcols,
                col_aliases,
            );
        }

        Err(E::TableNotFound(tbl.to_owned()))
    })
}

// ---------------------------------------------------------------------------
// DML Binding (INSERT / UPDATE / DELETE)
// ---------------------------------------------------------------------------

async fn bind_insert(st: BindState<'_>, ins: &Insert, ctes: &CteEnv) -> DbResult<Vec<ColumnMeta>> {
    let TableObject::TableName(ref tn) = ins.table else {
        return Err(E::Unsupported("unsupported INSERT target".into()));
    };
    let target_rel =
        resolve_named_relation(st, tn, None, &[], Privilege::Insert, &CteEnv::new()).await?;

    // Validate target column list if specified.
    for col in &ins.columns {
        let cname = object_name_last(col);
        if !target_rel
            .cols
            .iter()
            .any(|c| c.meta.name.eq_ignore_ascii_case(&cname))
        {
            return Err(E::ColumnNotFound(cname));
        }
    }

    // Validate `INSERT INTO t SET c = e, ...` assignments if present.
    for a in &ins.assignments {
        validate_assignment_target(a, std::slice::from_ref(&target_rel))?;
        let _ = bind_expr(st, &a.value, std::slice::from_ref(&target_rel), &[], ctes, None).await?;
    }

    // Validate source query (`VALUES (...)` or `SELECT ...`), including RBAC & missing tables!
    if let Some(ref src) = ins.source {
        let _ = bind_query(st.deeper_query()?, src, ctes, &[]).await?;
    }

    // Validate `ON DUPLICATE KEY UPDATE` assignments.
    if let Some(OnInsert::DuplicateKeyUpdate(ref asgs)) = ins.on {
        let rels = [target_rel.clone()];
        for a in asgs {
            validate_assignment_target(a, &rels)?;
            let _ = bind_expr(st, &a.value, &rels, &[], ctes, None).await?;
        }
    }

    if let Some(ref ret_items) = ins.returning {
        let mut out = Vec::new();
        let rels = [target_rel];
        for item in ret_items {
            match item {
                Si::Wildcard(_) => out.extend(rels[0].cols.iter().map(|c| c.meta.clone())),
                Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _) => {
                    for r in match_qualified_wildcard(o, &rels)? {
                        out.extend(r.cols.iter().map(|c| c.meta.clone()));
                    }
                }
                Si::UnnamedExpr(e) => {
                    let bc = bind_expr(st, e, &rels, &[], ctes, None)
                        .await?
                        .with_output_name(default_expr_col_name(e));
                    out.push(bc.meta);
                }
                Si::ExprWithAlias { expr, alias } => {
                    let bc = bind_expr(st, expr, &rels, &[], ctes, None)
                        .await?
                        .with_output_name(ident_name(alias));
                    out.push(bc.meta);
                }
                _ => {}
            }
        }
        return Ok(out);
    }

    Ok(Vec::new())
}

async fn bind_update(st: BindState<'_>, upd: &sqlparser::ast::Update, ctes: &CteEnv) -> DbResult<Vec<ColumnMeta>> {
    // Determine which tables are updated vs read. For single-table UPDATE, require Update on target.
    // For multi-table UPDATE, bind all tables in `upd.table` and `upd.from`, checking Update on
    // modified tables and Select on all joined tables.
    let is_multi = !upd.table.joins.is_empty() || upd.from.is_some();
    let mut rels = if is_multi {
        bind_table_with_joins(st, &upd.table, ctes, &[], &[]).await?
    } else {
        let mut r = bind_table_factor(st, &upd.table.relation, ctes, &[], Privilege::Update).await?;
        // Ensure Select is also allowed if there is a WHERE clause or RHS reading columns.
        if let Tf::Table { name, .. } = &upd.table.relation {
            let (eff_db, tn) = resolve_db_and_table(st.db, name)?;
            st.env
                .tenant
                .check_privilege(&eff_db, Some(&tn), Privilege::Update)?;
        }
        r.shrink_to_fit();
        r
    };

    if let Some(ref from_kind) = upd.from {
        let from_twjs = match from_kind {
            sqlparser::ast::UpdateTableFromKind::BeforeSet(v)
            | sqlparser::ast::UpdateTableFromKind::AfterSet(v) => v,
        };
        for twj in from_twjs {
            let mut extra = bind_table_with_joins(st, twj, ctes, &[], &rels).await?;
            rels.append(&mut extra);
        }
    }

    // Validate all assignments and check Update privilege on modified tables in multi-table UPDATE.
    for a in &upd.assignments {
        let tgt_rel = validate_assignment_target(a, &rels)?;
        if is_multi
            && let (Some(d), Some(tn)) = (&tgt_rel.db_name, &tgt_rel.org_table)
        {
            st.env
                .tenant
                .check_privilege(d, Some(tn), Privilege::Update)?;
        }
        let _ = bind_expr(st, &a.value, &rels, &[], ctes, None).await?;
    }

    if let Some(ref w) = upd.selection {
        let _ = bind_expr(st, w, &rels, &[], ctes, None).await?;
    }
    if let Some(ref lim) = upd.limit {
        let _ = bind_expr(st, lim, &rels, &[], ctes, None).await?;
    }

    Ok(Vec::new())
}

async fn bind_delete(st: BindState<'_>, del: &Delete, ctes: &CteEnv) -> DbResult<Vec<ColumnMeta>> {
    let from_twjs = match &del.from {
        FromTable::WithFromKeyword(v) | FromTable::WithoutKeyword(v) => v,
    };
    let is_multi = !del.tables.is_empty()
        || from_twjs.len() > 1
        || from_twjs.first().is_some_and(|f| !f.joins.is_empty())
        || del.using.is_some();

    let mut rels = Vec::new();
    for twj in from_twjs {
        if !is_multi && twj.joins.is_empty() {
            let mut r = bind_table_factor(st, &twj.relation, ctes, &[], Privilege::Delete).await?;
            rels.append(&mut r);
        } else {
            let mut r = bind_table_with_joins(st, twj, ctes, &[], &rels).await?;
            rels.append(&mut r);
        }
    }
    if let Some(ref using) = del.using {
        for twj in using {
            let mut r = bind_table_with_joins(st, twj, ctes, &[], &rels).await?;
            rels.append(&mut r);
        }
    }

    // For multi-table DELETE `DELETE t1, t2 FROM ...`, validate target table aliases & Delete priv.
    for tgt in &del.tables {
        let tname = object_name_last(tgt);
        let found = rels.iter().find(|r| {
            r.alias.eq_ignore_ascii_case(&tname)
                || r.org_table
                    .as_deref()
                    .is_some_and(|o| o.eq_ignore_ascii_case(&tname))
        });
        let Some(rel) = found else {
            return Err(E::TableNotFound(tname));
        };
        if let (Some(d), Some(tn)) = (&rel.db_name, &rel.org_table) {
            st.env
                .tenant
                .check_privilege(d, Some(tn), Privilege::Delete)?;
        }
    }

    if let Some(ref w) = del.selection {
        let _ = bind_expr(st, w, &rels, &[], ctes, None).await?;
    }
    for oe in &del.order_by {
        if !is_ordinal_expr(&oe.expr) {
            let _ = bind_expr(st, &oe.expr, &rels, &[], ctes, None).await?;
        }
    }
    if let Some(ref lim) = del.limit {
        let _ = bind_expr(st, lim, &rels, &[], ctes, None).await?;
    }

    Ok(Vec::new())
}

fn validate_assignment_target<'a>(
    a: &Assignment,
    rels: &'a [BoundRel],
) -> DbResult<&'a BoundRel> {
    let AssignmentTarget::ColumnName(obj) = &a.target else {
        return Err(E::Unsupported(format!("assignment target {}", a.target)));
    };
    let (rel, _) = resolve_col_parts(
        &obj.0.iter().map(object_name_part).collect::<Vec<_>>(),
        rels,
        &[],
        None,
    )?;
    rel.ok_or_else(|| E::ColumnNotFound(obj.to_string()))
}

// ---------------------------------------------------------------------------
// Qualified Wildcard & Column Resolution (1-, 2-, and 3-part names)
// ---------------------------------------------------------------------------

fn match_qualified_wildcard<'a>(
    obj: &ObjectName,
    rels: &'a [BoundRel],
) -> DbResult<Vec<&'a BoundRel>> {
    let parts: Vec<String> = obj.0.iter().map(object_name_part).collect();
    let matched: Vec<&BoundRel> = match parts.as_slice() {
        [t] => rels
            .iter()
            .filter(|r| !r.is_dual && r.alias.eq_ignore_ascii_case(t))
            .collect(),
        [db, t] => rels
            .iter()
            .filter(|r| {
                !r.is_dual
                    && r.db_name
                        .as_deref()
                        .is_some_and(|d| d.eq_ignore_ascii_case(db))
                    && (r.alias.eq_ignore_ascii_case(t)
                        || r.org_table
                            .as_deref()
                            .is_some_and(|o| o.eq_ignore_ascii_case(t)))
            })
            .collect(),
        _ => {
            return Err(E::Unsupported(format!(
                "unsupported qualified wildcard '{obj}.*'"
            )));
        }
    };
    if matched.is_empty() {
        return Err(E::TableNotFound(obj.to_string()));
    }
    Ok(matched)
}

fn resolve_col_in_rels<'a>(
    parts: &[String],
    rels: &'a [BoundRel],
) -> DbResult<Option<(&'a BoundRel, BoundCol)>> {
    match parts {
        [col] => {
            let mut found: Option<(&BoundRel, &BoundCol)> = None;
            let mut visible_matches = 0usize;
            for r in rels {
                if r.is_dual {
                    continue;
                }
                for c in &r.cols {
                    if c.meta.name.eq_ignore_ascii_case(col) {
                        if !c.hidden_in_star {
                            visible_matches += 1;
                            found = Some((r, c));
                        } else if found.is_none() {
                            found = Some((r, c));
                        }
                    }
                }
            }
            if visible_matches > 1 {
                return Err(E::AmbiguousColumn(col.clone()));
            }
            Ok(found.map(|(r, c)| (r, c.clone())))
        }
        [tbl, col] => {
            let mut found: Option<(&BoundRel, &BoundCol)> = None;
            let mut matches = 0usize;
            for r in rels {
                if r.is_dual {
                    continue;
                }
                let rel_match = if r.alias.is_empty() {
                    r.cols.iter().any(|c| {
                        c.meta.name.eq_ignore_ascii_case(col)
                            && c.meta
                                .table
                                .as_deref()
                                .is_some_and(|t| t.eq_ignore_ascii_case(tbl))
                    })
                } else {
                    r.alias.eq_ignore_ascii_case(tbl)
                };
                if !rel_match {
                    continue;
                }
                for c in &r.cols {
                    if c.meta.name.eq_ignore_ascii_case(col)
                        && (!r.alias.is_empty()
                            || c.meta
                                .table
                                .as_deref()
                                .is_some_and(|t| t.eq_ignore_ascii_case(tbl)))
                    {
                        matches += 1;
                        found = Some((r, c));
                    }
                }
            }
            if matches > 1 {
                return Err(E::AmbiguousColumn(format!("{tbl}.{col}")));
            }
            Ok(found.map(|(r, c)| (r, c.clone())))
        }
        [db, tbl, col] => {
            let mut found: Option<(&BoundRel, &BoundCol)> = None;
            let mut matches = 0usize;
            for r in rels {
                if r.is_dual {
                    continue;
                }
                if r.db_name
                    .as_deref()
                    .is_some_and(|d| d.eq_ignore_ascii_case(db))
                    && (r.alias.eq_ignore_ascii_case(tbl)
                        || r.org_table
                            .as_deref()
                            .is_some_and(|o| o.eq_ignore_ascii_case(tbl)))
                {
                    for c in &r.cols {
                        if c.meta.name.eq_ignore_ascii_case(col) {
                            matches += 1;
                            found = Some((r, c));
                        }
                    }
                }
            }
            if matches > 1 {
                return Err(E::AmbiguousColumn(format!("{db}.{tbl}.{col}")));
            }
            Ok(found.map(|(r, c)| (r, c.clone())))
        }
        _ => Err(E::ColumnNotFound(parts.join("."))),
    }
}

fn resolve_col_parts<'a>(
    parts: &[String],
    rels: &'a [BoundRel],
    outer_rels: &'a [BoundRel],
    select_aliases: Option<&[BoundCol]>,
) -> DbResult<(Option<&'a BoundRel>, BoundCol)> {
    if let Some((r, c)) = resolve_col_in_rels(parts, rels)? {
        return Ok((Some(r), c));
    }
    if parts.len() == 1
        && let Some(aliases) = select_aliases
        && let Some(c) = aliases
            .iter()
            .find(|c| c.meta.name.eq_ignore_ascii_case(&parts[0]))
    {
        return Ok((None, c.clone()));
    }
    if !outer_rels.is_empty()
        && let Some((r, c)) = resolve_col_in_rels(parts, outer_rels)?
    {
        return Ok((Some(r), c));
    }
    Err(E::ColumnNotFound(parts.join(".")))
}

fn default_expr_col_name(e: &Expr) -> String {
    match e {
        Expr::Identifier(id) => id.value.clone(),
        Expr::CompoundIdentifier(ids) => ids
            .last()
            .map_or_else(|| e.to_string(), |i| i.value.clone()),
        other => other.to_string(),
    }
}

fn is_ordinal_expr(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Value(vw) if matches!(&vw.value, Value::Number(s, false) if s.parse::<usize>().is_ok())
    )
}

// ---------------------------------------------------------------------------
// Expression Binding & Static Type Inference
// ---------------------------------------------------------------------------

enum ExprEvalStep<'a> {
    Eval(&'a Expr),
    ApplyCollate(&'a ObjectName),
    ApplyUnary(&'a Uo),
    ApplyBinary(&'a Bo),
}

fn bind_expr<'a>(
    st: BindState<'a>,
    expr: &'a Expr,
    rels: &'a [BoundRel],
    outer_rels: &'a [BoundRel],
    ctes: &'a CteEnv,
    select_aliases: Option<&'a [BoundCol]>,
) -> BoxFut<'a, DbResult<BoundCol>> {
    bind_expr_depth(st, expr, rels, outer_rels, ctes, select_aliases, 0)
}

fn bind_expr_depth<'a>(
    st: BindState<'a>,
    root: &'a Expr,
    rels: &'a [BoundRel],
    outer_rels: &'a [BoundRel],
    ctes: &'a CteEnv,
    select_aliases: Option<&'a [BoundCol]>,
    expr_depth: usize,
) -> BoxFut<'a, DbResult<BoundCol>> {
    Box::pin(async move {
        if expr_depth >= MAX_EXPR_BIND_DEPTH {
            return Err(E::QueryLimitExceeded(
                "maximum expression nesting depth exceeded".into(),
            ));
        }
        let conn_coll = default_session_collation();
        let next_depth = expr_depth + 1;
        let mut work: Vec<ExprEvalStep<'a>> = vec![ExprEvalStep::Eval(root)];
        let mut vals: Vec<BoundCol> = Vec::new();

        while let Some(step) = work.pop() {
            match step {
                ExprEvalStep::ApplyCollate(collation) => {
                    let mut bc = vals.pop().ok_or_else(|| {
                        E::Internal("binder stack underflow in COLLATE".into())
                    })?;
                    let coll = Collation::try_from_name(&collation.to_string())?;
                    bc.collation = coll;
                    if matches!(
                        bc.data_type,
                        Some(DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) | None
                    ) {
                        bc.meta.collation_id = coll.id();
                    }
                    vals.push(bc);
                }
                ExprEvalStep::ApplyUnary(op) => {
                    let bc = vals.pop().ok_or_else(|| {
                        E::Internal("binder stack underflow in UnaryOp".into())
                    })?;
                    vals.push(infer_unary_op(op, &bc));
                }
                ExprEvalStep::ApplyBinary(op) => {
                    let rb = vals.pop().ok_or_else(|| {
                        E::Internal("binder stack underflow in BinaryOp rhs".into())
                    })?;
                    let lb = vals.pop().ok_or_else(|| {
                        E::Internal("binder stack underflow in BinaryOp lhs".into())
                    })?;
                    vals.push(infer_binary_op(op, &lb, &rb, conn_coll));
                }
                ExprEvalStep::Eval(mut expr) => {
                    // Iteratively unwrap arbitrarily deep parenthesized expressions in O(1) stack.
                    while let Expr::Nested(inner) = expr {
                        expr = inner;
                    }
                    match expr {
                        Expr::Collate { expr: inner, collation } => {
                            work.push(ExprEvalStep::ApplyCollate(collation));
                            work.push(ExprEvalStep::Eval(inner));
                        }
                        Expr::UnaryOp { op, expr: inner } => {
                            work.push(ExprEvalStep::ApplyUnary(op));
                            work.push(ExprEvalStep::Eval(inner));
                        }
                        Expr::BinaryOp { left, op, right } => {
                            work.push(ExprEvalStep::ApplyBinary(op));
                            work.push(ExprEvalStep::Eval(right));
                            work.push(ExprEvalStep::Eval(left));
                        }
                        Expr::Value(vw) => vals.push(infer_value_literal(&vw.value, conn_coll)?),
                        Expr::TypedString(ts) => {
                            let dt = sql_type_to_data_type(&ts.data_type)?;
                            vals.push(BoundCol::from_data_type("", dt, Collation::Binary, false));
                        }
                        Expr::Prefixed { prefix, value } => {
                            let _ = bind_expr_depth(
                                st,
                                value,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let cs = prefix.value.to_ascii_lowercase();
                            if cs == "_binary" {
                                vals.push(BoundCol::from_data_type(
                                    "",
                                    DataType::Blob,
                                    Collation::Binary,
                                    false,
                                ));
                            } else {
                                let coll = crate::session::default_collation_for_charset(
                                    cs.trim_start_matches('_'),
                                )?;
                                vals.push(BoundCol::from_data_type(
                                    "",
                                    DataType::Varchar(None),
                                    coll,
                                    false,
                                ));
                            }
                        }
                        Expr::Identifier(id) => {
                            if let Some(bc) = infer_special_ident(id, conn_coll) {
                                vals.push(bc);
                            } else {
                                let (_, bc) = resolve_col_parts(
                                    std::slice::from_ref(&id.value),
                                    rels,
                                    outer_rels,
                                    select_aliases,
                                )?;
                                vals.push(bc);
                            }
                        }
                        Expr::CompoundIdentifier(ids) => {
                            if let Some(bc) = infer_special_compound_ident(ids, conn_coll) {
                                vals.push(bc);
                            } else {
                                let parts: Vec<String> = ids.iter().map(ident_name).collect();
                                let (_, bc) =
                                    resolve_col_parts(&parts, rels, outer_rels, select_aliases)?;
                                vals.push(bc);
                            }
                        }
                        Expr::Cast { expr: inner, data_type, .. } => {
                            let ib = bind_expr_depth(
                                st,
                                inner,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let dt = sql_type_to_data_type(data_type)?;
                            let coll = match dt {
                                DataType::Varchar(_) | DataType::Text | DataType::Enum(_) => {
                                    conn_coll
                                }
                                _ => Collation::Binary,
                            };
                            vals.push(BoundCol::from_data_type("", dt, coll, ib.nullable));
                        }
                        Expr::Convert { expr: inner, data_type, charset, .. } => {
                            let ib = bind_expr_depth(
                                st,
                                inner,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let out = if let Some(dt_ast) = data_type {
                                let dt = sql_type_to_data_type(dt_ast)?;
                                let coll = match dt {
                                    DataType::Varchar(_) | DataType::Text | DataType::Enum(_) => {
                                        conn_coll
                                    }
                                    _ => Collation::Binary,
                                };
                                BoundCol::from_data_type("", dt, coll, ib.nullable)
                            } else if let Some(cs) = charset {
                                let coll = crate::session::default_collation_for_charset(
                                    &object_name_last(cs),
                                )?;
                                let dt = if coll.charset() == "binary" {
                                    DataType::Blob
                                } else {
                                    DataType::Varchar(None)
                                };
                                BoundCol::from_data_type("", dt, coll, ib.nullable)
                            } else {
                                ib
                            };
                            vals.push(out);
                        }
                        Expr::IsNull(e)
                        | Expr::IsNotNull(e)
                        | Expr::IsTrue(e)
                        | Expr::IsFalse(e)
                        | Expr::IsNotTrue(e)
                        | Expr::IsNotFalse(e)
                        | Expr::IsUnknown(e)
                        | Expr::IsNotUnknown(e) => {
                            let _ = bind_expr_depth(
                                st,
                                e,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Boolean,
                                Collation::Binary,
                                false,
                            ));
                        }
                        Expr::Between { expr: t, low, high, .. } => {
                            let _ = bind_expr_depth(
                                st,
                                t,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let _ = bind_expr_depth(
                                st,
                                low,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let _ = bind_expr_depth(
                                st,
                                high,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Boolean,
                                Collation::Binary,
                                true,
                            ));
                        }
                        Expr::Like { expr: t, pattern: p, escape_char, .. }
                        | Expr::ILike { expr: t, pattern: p, escape_char, .. } => {
                            let _ = bind_expr_depth(
                                st,
                                t,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let _ = bind_expr_depth(
                                st,
                                p,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            if let Some(esc) = escape_char {
                                let _ = bind_expr_depth(
                                    st,
                                    esc,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                            }
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Boolean,
                                Collation::Binary,
                                true,
                            ));
                        }
                        Expr::RLike { expr: t, pattern: p, .. } => {
                            let _ = bind_expr_depth(
                                st,
                                t,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let _ = bind_expr_depth(
                                st,
                                p,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Boolean,
                                Collation::Binary,
                                true,
                            ));
                        }
                        Expr::In { expr: lhs, target, .. } => {
                            let _ = bind_expr_depth(
                                st,
                                lhs,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            match target {
                                sqlparser::ast::InTarget::List(items) => {
                                    for it in items {
                                        let _ = bind_expr_depth(
                                            st,
                                            it,
                                            rels,
                                            outer_rels,
                                            ctes,
                                            select_aliases,
                                            next_depth,
                                        )
                                        .await?;
                                    }
                                }
                                sqlparser::ast::InTarget::Subquery(sq) => {
                                    let mut sub_outer = outer_rels.to_vec();
                                    sub_outer.extend_from_slice(rels);
                                    let _ =
                                        bind_query(st.deeper_query()?, sq, ctes, &sub_outer).await?;
                                }
                                sqlparser::ast::InTarget::Unnest(u) => {
                                    let _ = bind_expr_depth(
                                        st,
                                        u,
                                        rels,
                                        outer_rels,
                                        ctes,
                                        select_aliases,
                                        next_depth,
                                    )
                                    .await?;
                                }
                                sqlparser::ast::InTarget::Table { name, .. } => {
                                    let _ = resolve_named_relation(
                                        st,
                                        name,
                                        None,
                                        &[],
                                        Privilege::Select,
                                        ctes,
                                    )
                                    .await?;
                                }
                            }
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Boolean,
                                Collation::Binary,
                                true,
                            ));
                        }
                        Expr::Exists { subquery, .. } => {
                            let mut sub_outer = outer_rels.to_vec();
                            sub_outer.extend_from_slice(rels);
                            let _ =
                                bind_query(st.deeper_query()?, subquery, ctes, &sub_outer).await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Boolean,
                                Collation::Binary,
                                false,
                            ));
                        }
                        Expr::Subquery(sq) => {
                            let mut sub_outer = outer_rels.to_vec();
                            sub_outer.extend_from_slice(rels);
                            let cols =
                                bind_query(st.deeper_query()?, sq, ctes, &sub_outer).await?;
                            if cols.len() != 1 {
                                return Err(E::ColumnCountMismatch(format!(
                                    "scalar subquery must return 1 column, got {}",
                                    cols.len()
                                )));
                            }
                            let mut bc = cols.into_iter().next().unwrap();
                            bc.mark_nullable();
                            bc.meta.table = None;
                            bc.meta.org_table = None;
                            bc.meta.org_name = None;
                            vals.push(bc);
                        }
                        Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
                            let _ = bind_expr_depth(
                                st,
                                left,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let _ = bind_expr_depth(
                                st,
                                right,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Boolean,
                                Collation::Binary,
                                true,
                            ));
                        }
                        Expr::Case {
                            operand,
                            conditions,
                            else_result,
                            ..
                        } => {
                            if let Some(op) = operand {
                                let _ = bind_expr_depth(
                                    st,
                                    op,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                            }
                            let mut branch_cols = Vec::with_capacity(conditions.len() + 1);
                            for cw in conditions {
                                let _ = bind_expr_depth(
                                    st,
                                    &cw.condition,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                                branch_cols.push(
                                    bind_expr_depth(
                                        st,
                                        &cw.result,
                                        rels,
                                        outer_rels,
                                        ctes,
                                        select_aliases,
                                        next_depth,
                                    )
                                    .await?,
                                );
                            }
                            if let Some(er) = else_result {
                                branch_cols.push(
                                    bind_expr_depth(
                                        st,
                                        er,
                                        rels,
                                        outer_rels,
                                        ctes,
                                        select_aliases,
                                        next_depth,
                                    )
                                    .await?,
                                );
                            }
                            let mut out = widen_many(&branch_cols, conn_coll);
                            if else_result.is_none() {
                                out.mark_nullable();
                            }
                            vals.push(out);
                        }
                        Expr::Extract { expr: inner, .. } => {
                            let ib = bind_expr_depth(
                                st,
                                inner,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::BigInt,
                                Collation::Binary,
                                ib.nullable,
                            ));
                        }
                        Expr::Position { expr: sub, r#in: hay } => {
                            let sb = bind_expr_depth(
                                st,
                                sub,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let hb = bind_expr_depth(
                                st,
                                hay,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::BigInt,
                                Collation::Binary,
                                sb.nullable || hb.nullable,
                            ));
                        }
                        Expr::Substring {
                            expr: inner,
                            substring_from,
                            substring_for,
                            ..
                        } => {
                            let ib = bind_expr_depth(
                                st,
                                inner,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            if let Some(f) = substring_from {
                                let _ = bind_expr_depth(
                                    st,
                                    f,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                            }
                            if let Some(l) = substring_for {
                                let _ = bind_expr_depth(
                                    st,
                                    l,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                            }
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Varchar(None),
                                ib.collation,
                                ib.nullable,
                            ));
                        }
                        Expr::Trim {
                            expr: inner,
                            trim_what,
                            ..
                        } => {
                            let ib = bind_expr_depth(
                                st,
                                inner,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            if let Some(w) = trim_what {
                                let _ = bind_expr_depth(
                                    st,
                                    w,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                            }
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Varchar(None),
                                ib.collation,
                                ib.nullable,
                            ));
                        }
                        Expr::Floor { expr: inner, .. } | Expr::Ceil { expr: inner, .. } => {
                            let ib = bind_expr_depth(
                                st,
                                inner,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            let dt = match ib.data_type {
                                Some(DataType::Float | DataType::Double) => DataType::Double,
                                Some(DataType::Decimal { precision, scale }) => DataType::Decimal {
                                    precision: precision.saturating_sub(scale).max(1),
                                    scale: 0,
                                },
                                _ => DataType::BigInt,
                            };
                            vals.push(BoundCol::from_data_type(
                                "",
                                dt,
                                Collation::Binary,
                                ib.nullable,
                            ));
                        }
                        Expr::JsonAccess { value, .. } => {
                            let _ = bind_expr_depth(
                                st,
                                value,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Json,
                                Collation::Binary,
                                true,
                            ));
                        }
                        Expr::Tuple(elems) => {
                            for el in elems {
                                let _ = bind_expr_depth(
                                    st,
                                    el,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                            }
                            vals.push(BoundCol::unknown_varchar("", conn_coll));
                        }
                        Expr::Interval(iv) => {
                            let _ = bind_expr_depth(
                                st,
                                &iv.value,
                                rels,
                                outer_rels,
                                ctes,
                                select_aliases,
                                next_depth,
                            )
                            .await?;
                            vals.push(BoundCol::unknown_varchar("", conn_coll));
                        }
                        Expr::GroupingSets(sets) | Expr::Rollup(sets) | Expr::Cube(sets) => {
                            for grp in sets {
                                for e in grp {
                                    let _ = bind_expr_depth(
                                        st,
                                        e,
                                        rels,
                                        outer_rels,
                                        ctes,
                                        select_aliases,
                                        next_depth,
                                    )
                                    .await?;
                                }
                            }
                            vals.push(BoundCol::unknown_varchar("", conn_coll));
                        }
                        Expr::Function(func) => {
                            let fn_name = object_name_last(&func.name).to_ascii_uppercase();
                            let arg_exprs = fn_arg_exprs(&func.args);
                            let mut bound_args = Vec::with_capacity(arg_exprs.len());
                            for ae in &arg_exprs {
                                bound_args.push(
                                    bind_expr_depth(
                                        st,
                                        ae,
                                        rels,
                                        outer_rels,
                                        ctes,
                                        select_aliases,
                                        next_depth,
                                    )
                                    .await?,
                                );
                            }
                            if let Some(ref flt) = func.filter {
                                let _ = bind_expr_depth(
                                    st,
                                    flt,
                                    rels,
                                    outer_rels,
                                    ctes,
                                    select_aliases,
                                    next_depth,
                                )
                                .await?;
                            }
                            if let Some(sqlparser::ast::WindowType::WindowSpec(ws)) = &func.over {
                                for pe in &ws.partition_by {
                                    let _ = bind_expr_depth(
                                        st,
                                        pe,
                                        rels,
                                        outer_rels,
                                        ctes,
                                        select_aliases,
                                        next_depth,
                                    )
                                    .await?;
                                }
                                for oe in &ws.order_by {
                                    if !is_ordinal_expr(&oe.expr) {
                                        let _ = bind_expr_depth(
                                            st,
                                            &oe.expr,
                                            rels,
                                            outer_rels,
                                            ctes,
                                            select_aliases,
                                            next_depth,
                                        )
                                        .await?;
                                    }
                                }
                            }
                            vals.push(infer_function_type(
                                &fn_name,
                                &func.args,
                                &bound_args,
                                conn_coll,
                            ));
                        }
                        _ => vals.push(BoundCol::unknown_varchar("", conn_coll)),
                    }
                }
            }
        }

        vals.pop()
            .ok_or_else(|| E::Internal("binder produced empty expression stack".into()))
    })
}

/// Pure synchronous expression type inference (no catalog/subquery I/O) used by executor
/// projection enrichment (`project` / `group_agg`) where relations are already resolved.
/// Evaluates arbitrarily deep `Nested` / `Collate` / `UnaryOp` / `BinaryOp` chains in O(1)
/// call-stack depth using an explicit heap work stack.
fn infer_expr_sync(
    expr: &Expr,
    rels: &[BoundRel],
    outer_rels: &[BoundRel],
    select_aliases: Option<&[BoundCol]>,
) -> DbResult<BoundCol> {
    infer_expr_sync_depth(expr, rels, outer_rels, select_aliases, 0)
}

fn infer_expr_sync_depth(
    root: &Expr,
    rels: &[BoundRel],
    outer_rels: &[BoundRel],
    select_aliases: Option<&[BoundCol]>,
    depth: usize,
) -> DbResult<BoundCol> {
    let conn_coll = default_session_collation();
    if depth >= MAX_EXPR_BIND_DEPTH {
        return Ok(BoundCol::unknown_varchar("", conn_coll));
    }
    let next_depth = depth + 1;
    let mut work: Vec<ExprEvalStep<'_>> = vec![ExprEvalStep::Eval(root)];
    let mut vals: Vec<BoundCol> = Vec::new();

    while let Some(step) = work.pop() {
        match step {
            ExprEvalStep::ApplyCollate(collation) => {
                let Some(mut bc) = vals.pop() else {
                    return Ok(BoundCol::unknown_varchar("", conn_coll));
                };
                if let Ok(coll) = Collation::try_from_name(&collation.to_string()) {
                    bc.collation = coll;
                    if matches!(
                        bc.data_type,
                        Some(DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) | None
                    ) {
                        bc.meta.collation_id = coll.id();
                    }
                }
                vals.push(bc);
            }
            ExprEvalStep::ApplyUnary(op) => {
                let Some(bc) = vals.pop() else {
                    return Ok(BoundCol::unknown_varchar("", conn_coll));
                };
                vals.push(infer_unary_op(op, &bc));
            }
            ExprEvalStep::ApplyBinary(op) => {
                let (Some(rb), Some(lb)) = (vals.pop(), vals.pop()) else {
                    return Ok(BoundCol::unknown_varchar("", conn_coll));
                };
                vals.push(infer_binary_op(op, &lb, &rb, conn_coll));
            }
            ExprEvalStep::Eval(mut expr) => {
                while let Expr::Nested(inner) = expr {
                    expr = inner;
                }
                match expr {
                    Expr::Collate { expr: inner, collation } => {
                        work.push(ExprEvalStep::ApplyCollate(collation));
                        work.push(ExprEvalStep::Eval(inner));
                    }
                    Expr::UnaryOp { op, expr: inner } => {
                        work.push(ExprEvalStep::ApplyUnary(op));
                        work.push(ExprEvalStep::Eval(inner));
                    }
                    Expr::BinaryOp { left, op, right } => {
                        work.push(ExprEvalStep::ApplyBinary(op));
                        work.push(ExprEvalStep::Eval(right));
                        work.push(ExprEvalStep::Eval(left));
                    }
                    Expr::Value(vw) => vals.push(infer_value_literal(&vw.value, conn_coll)?),
                    Expr::TypedString(ts) => {
                        let dt = sql_type_to_data_type(&ts.data_type)?;
                        vals.push(BoundCol::from_data_type("", dt, Collation::Binary, false));
                    }
                    Expr::Prefixed { prefix, .. } => {
                        let cs = prefix.value.to_ascii_lowercase();
                        if cs == "_binary" {
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Blob,
                                Collation::Binary,
                                false,
                            ));
                        } else {
                            let coll = crate::session::default_collation_for_charset(
                                cs.trim_start_matches('_'),
                            )
                            .unwrap_or(conn_coll);
                            vals.push(BoundCol::from_data_type(
                                "",
                                DataType::Varchar(None),
                                coll,
                                false,
                            ));
                        }
                    }
                    Expr::Identifier(id) => {
                        if let Some(bc) = infer_special_ident(id, conn_coll) {
                            vals.push(bc);
                        } else {
                            let (_, bc) = resolve_col_parts(
                                std::slice::from_ref(&id.value),
                                rels,
                                outer_rels,
                                select_aliases,
                            )?;
                            vals.push(bc);
                        }
                    }
                    Expr::CompoundIdentifier(ids) => {
                        if let Some(bc) = infer_special_compound_ident(ids, conn_coll) {
                            vals.push(bc);
                        } else {
                            let parts: Vec<String> = ids.iter().map(ident_name).collect();
                            let (_, bc) =
                                resolve_col_parts(&parts, rels, outer_rels, select_aliases)?;
                            vals.push(bc);
                        }
                    }
                    Expr::Cast { expr: inner, data_type, .. } => {
                        let ib = infer_expr_sync_depth(
                            inner,
                            rels,
                            outer_rels,
                            select_aliases,
                            next_depth,
                        )
                        .unwrap_or_else(|_| BoundCol::unknown_varchar("", conn_coll));
                        let dt = sql_type_to_data_type(data_type)?;
                        let coll = match dt {
                            DataType::Varchar(_) | DataType::Text | DataType::Enum(_) => conn_coll,
                            _ => Collation::Binary,
                        };
                        vals.push(BoundCol::from_data_type("", dt, coll, ib.nullable));
                    }
                    Expr::Convert { expr: inner, data_type, charset, .. } => {
                        let ib = infer_expr_sync_depth(
                            inner,
                            rels,
                            outer_rels,
                            select_aliases,
                            next_depth,
                        )
                        .unwrap_or_else(|_| BoundCol::unknown_varchar("", conn_coll));
                        let out = if let Some(dt_ast) = data_type {
                            let dt = sql_type_to_data_type(dt_ast)?;
                            let coll = match dt {
                                DataType::Varchar(_) | DataType::Text | DataType::Enum(_) => {
                                    conn_coll
                                }
                                _ => Collation::Binary,
                            };
                            BoundCol::from_data_type("", dt, coll, ib.nullable)
                        } else if let Some(cs) = charset {
                            let coll = crate::session::default_collation_for_charset(
                                &object_name_last(cs),
                            )
                            .unwrap_or(conn_coll);
                            let dt = if coll.charset() == "binary" {
                                DataType::Blob
                            } else {
                                DataType::Varchar(None)
                            };
                            BoundCol::from_data_type("", dt, coll, ib.nullable)
                        } else {
                            ib
                        };
                        vals.push(out);
                    }
                    Expr::IsNull(_)
                    | Expr::IsNotNull(_)
                    | Expr::IsTrue(_)
                    | Expr::IsFalse(_)
                    | Expr::IsNotTrue(_)
                    | Expr::IsNotFalse(_)
                    | Expr::IsUnknown(_)
                    | Expr::IsNotUnknown(_)
                    | Expr::Between { .. }
                    | Expr::Like { .. }
                    | Expr::ILike { .. }
                    | Expr::RLike { .. }
                    | Expr::In { .. }
                    | Expr::Exists { .. }
                    | Expr::AnyOp { .. }
                    | Expr::AllOp { .. } => vals.push(BoundCol::from_data_type(
                        "",
                        DataType::Boolean,
                        Collation::Binary,
                        true,
                    )),
                    Expr::Case {
                        conditions,
                        else_result,
                        ..
                    } => {
                        let mut branch_cols = Vec::with_capacity(conditions.len() + 1);
                        for cw in conditions {
                            if let Ok(b) = infer_expr_sync_depth(
                                &cw.result,
                                rels,
                                outer_rels,
                                select_aliases,
                                next_depth,
                            ) {
                                branch_cols.push(b);
                            }
                        }
                        if let Some(er) = else_result
                            && let Ok(b) = infer_expr_sync_depth(
                                er,
                                rels,
                                outer_rels,
                                select_aliases,
                                next_depth,
                            )
                        {
                            branch_cols.push(b);
                        }
                        let mut out = widen_many(&branch_cols, conn_coll);
                        if else_result.is_none() {
                            out.mark_nullable();
                        }
                        vals.push(out);
                    }
                    Expr::Extract { .. } | Expr::Position { .. } => vals.push(
                        BoundCol::from_data_type("", DataType::BigInt, Collation::Binary, true),
                    ),
                    Expr::Substring { expr: inner, .. } | Expr::Trim { expr: inner, .. } => {
                        let coll = infer_expr_sync_depth(
                            inner,
                            rels,
                            outer_rels,
                            select_aliases,
                            next_depth,
                        )
                        .map_or(conn_coll, |b| b.collation);
                        vals.push(BoundCol::from_data_type(
                            "",
                            DataType::Varchar(None),
                            coll,
                            true,
                        ));
                    }
                    Expr::Floor { expr: inner, .. } | Expr::Ceil { expr: inner, .. } => {
                        let ib = infer_expr_sync_depth(
                            inner,
                            rels,
                            outer_rels,
                            select_aliases,
                            next_depth,
                        )
                        .unwrap_or_else(|_| BoundCol::unknown_varchar("", conn_coll));
                        let dt = match ib.data_type {
                            Some(DataType::Float | DataType::Double) => DataType::Double,
                            Some(DataType::Decimal { precision, scale }) => DataType::Decimal {
                                precision: precision.saturating_sub(scale).max(1),
                                scale: 0,
                            },
                            _ => DataType::BigInt,
                        };
                        vals.push(BoundCol::from_data_type(
                            "",
                            dt,
                            Collation::Binary,
                            ib.nullable,
                        ));
                    }
                    Expr::JsonAccess { .. } => vals.push(BoundCol::from_data_type(
                        "",
                        DataType::Json,
                        Collation::Binary,
                        true,
                    )),
                    Expr::Function(func) => {
                        let fn_name = object_name_last(&func.name).to_ascii_uppercase();
                        let arg_exprs = fn_arg_exprs(&func.args);
                        let mut bound_args = Vec::with_capacity(arg_exprs.len());
                        for ae in &arg_exprs {
                            bound_args.push(
                                infer_expr_sync_depth(
                                    ae,
                                    rels,
                                    outer_rels,
                                    select_aliases,
                                    next_depth,
                                )
                                .unwrap_or_else(|_| BoundCol::unknown_varchar("", conn_coll)),
                            );
                        }
                        vals.push(infer_function_type(
                            &fn_name,
                            &func.args,
                            &bound_args,
                            conn_coll,
                        ));
                    }
                    _ => vals.push(BoundCol::unknown_varchar("", conn_coll)),
                }
            }
        }
    }

    Ok(vals
        .pop()
        .unwrap_or_else(|| BoundCol::unknown_varchar("", conn_coll)))
}

fn infer_special_ident(id: &sqlparser::ast::Ident, conn_coll: Collation) -> Option<BoundCol> {
    if id.quote_style.is_some() {
        return None;
    }
    let raw = id.value.as_str();
    if raw.starts_with("@@") {
        let var = raw.trim_start_matches("@@");
        return Some(infer_sysvar_type(var, conn_coll));
    }
    if raw.starts_with('@') {
        return Some(BoundCol::unknown_varchar(raw, conn_coll));
    }
    match raw.to_ascii_uppercase().as_str() {
        "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" | "UTC_TIMESTAMP" => {
            Some(BoundCol::from_data_type(raw, DataType::DateTime, Collation::Binary, false))
        }
        "CURRENT_DATE" | "UTC_DATE" => {
            Some(BoundCol::from_data_type(raw, DataType::Date, Collation::Binary, false))
        }
        "CURRENT_TIME" | "UTC_TIME" => {
            Some(BoundCol::from_data_type(raw, DataType::Time, Collation::Binary, false))
        }
        "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" => {
            Some(BoundCol::from_data_type(raw, DataType::Varchar(None), conn_coll, false))
        }
        "DEFAULT" => Some(BoundCol::null_col(raw)),
        _ => None,
    }
}

fn infer_special_compound_ident(
    ids: &[sqlparser::ast::Ident],
    conn_coll: Collation,
) -> Option<BoundCol> {
    if let [p, n] = ids
        && p.quote_style.is_none()
        && (p.value.eq_ignore_ascii_case("@@session")
            || p.value.eq_ignore_ascii_case("@@global")
            || p.value.eq_ignore_ascii_case("@@local"))
    {
        return Some(infer_sysvar_type(&n.value, conn_coll));
    }
    None
}

fn infer_sysvar_type(var: &str, conn_coll: Collation) -> BoundCol {
    let lo = var.to_ascii_lowercase();
    let stripped = lo
        .strip_prefix("session.")
        .or_else(|| lo.strip_prefix("global."))
        .or_else(|| lo.strip_prefix("local."))
        .unwrap_or(&lo);
    match stripped {
        "autocommit"
        | "foreign_key_checks"
        | "unique_checks"
        | "transaction_read_only"
        | "tx_read_only"
        | "sql_auto_is_null"
        | "innodb_lock_wait_timeout"
        | "lock_wait_timeout"
        | "group_concat_max_len"
        | "max_allowed_packet"
        | "max_connections"
        | "max_execution_time"
        | "wait_timeout"
        | "interactive_timeout"
        | "net_read_timeout"
        | "net_write_timeout"
        | "information_schema_stats_expiry"
        | "div_precision_increment"
        | "warning_count"
        | "error_count"
        | "last_insert_id"
        | "lower_case_table_names" => {
            BoundCol::from_data_type(var, DataType::BigInt, Collation::Binary, false)
        }
        _ => BoundCol::from_data_type(var, DataType::Varchar(None), conn_coll, false),
    }
}

fn infer_value_literal(val: &Value, conn_coll: Collation) -> DbResult<BoundCol> {
    Ok(match val {
        Value::Null => BoundCol::null_col("NULL"),
        Value::Boolean(_) => BoundCol::from_data_type(
            val.to_string(),
            DataType::Boolean,
            Collation::Binary,
            false,
        ),
        Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => BoundCol::from_data_type(
            s.clone(),
            DataType::Varchar(Some(s.chars().count().min(u32::MAX as usize) as u32)),
            conn_coll,
            false,
        ),
        Value::HexStringLiteral(_) => BoundCol::from_data_type(
            val.to_string(),
            DataType::Blob,
            Collation::Binary,
            false,
        ),
        Value::SingleQuotedByteStringLiteral(b) => {
            let trimmed = b.trim_start_matches('0');
            let bits = trimmed.len().clamp(1, 64) as u8;
            BoundCol::from_data_type(val.to_string(), DataType::Bit(bits), Collation::Binary, false)
        }
        Value::Placeholder(_) => BoundCol::unknown_varchar("?", conn_coll),
        Value::Number(s, _) => {
            let dt = if s.contains(['e', 'E']) {
                DataType::Double
            } else if let Some((int_p, frac_p)) = s.split_once('.') {
                let int_digits = int_p.trim_start_matches('-').len();
                let scale = frac_p.len().min(30) as u8;
                let precision = (int_digits + scale as usize).clamp(scale as usize + 1, 65) as u8;
                DataType::Decimal { precision, scale }
            } else if s.parse::<i64>().is_ok() {
                DataType::BigInt
            } else if s.parse::<u64>().is_ok() {
                DataType::UnsignedBigInt
            } else {
                let digits = s.trim_start_matches('-').len().clamp(1, 65) as u8;
                DataType::Decimal {
                    precision: digits,
                    scale: 0,
                }
            };
            BoundCol::from_data_type(s.clone(), dt, Collation::Binary, false)
        }
        _ => BoundCol::unknown_varchar(val.to_string(), conn_coll),
    })
}

fn decimal_prec_scale(dt: &DataType) -> (u8, u8) {
    match dt {
        DataType::Decimal { precision, scale } => (*precision, *scale),
        DataType::Boolean | DataType::TinyInt | DataType::UnsignedTinyInt => (3, 0),
        DataType::SmallInt | DataType::UnsignedSmallInt => (5, 0),
        DataType::MediumInt | DataType::UnsignedMediumInt => (8, 0),
        DataType::Int | DataType::UnsignedInt => (10, 0),
        DataType::BigInt => (19, 0),
        DataType::UnsignedBigInt => (20, 0),
        _ => (20, 0),
    }
}

fn is_unsigned_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::UnsignedTinyInt
            | DataType::UnsignedSmallInt
            | DataType::UnsignedMediumInt
            | DataType::UnsignedInt
            | DataType::UnsignedBigInt
            | DataType::Bit(_)
    )
}

fn is_signed_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::TinyInt
            | DataType::SmallInt
            | DataType::MediumInt
            | DataType::Int
            | DataType::BigInt
            | DataType::Year
    )
}

fn is_any_int(dt: &DataType) -> bool {
    is_signed_int(dt) || is_unsigned_int(dt)
}

fn infer_unary_op(op: &Uo, bc: &BoundCol) -> BoundCol {
    match op {
        Uo::Not | Uo::BangNot => {
            BoundCol::from_data_type("", DataType::Boolean, Collation::Binary, bc.nullable)
        }
        Uo::BitwiseNot => {
            BoundCol::from_data_type("", DataType::UnsignedBigInt, Collation::Binary, bc.nullable)
        }
        Uo::Plus | Uo::Minus => {
            let dt = match &bc.data_type {
                Some(DataType::Float | DataType::Double) => DataType::Double,
                Some(DataType::Decimal { precision, scale }) => DataType::Decimal {
                    precision: *precision,
                    scale: *scale,
                },
                Some(d) if is_signed_int(d) => DataType::BigInt,
                Some(d) if is_unsigned_int(d) => {
                    if matches!(op, Uo::Minus) {
                        DataType::BigInt
                    } else {
                        DataType::UnsignedBigInt
                    }
                }
                _ => DataType::Double,
            };
            BoundCol::from_data_type("", dt, Collation::Binary, bc.nullable)
        }
        _ => bc.clone(),
    }
}

fn infer_binary_op(op: &Bo, lb: &BoundCol, rb: &BoundCol, conn_coll: Collation) -> BoundCol {
    let nullable = lb.nullable || rb.nullable;
    match op {
        Bo::Eq
        | Bo::NotEq
        | Bo::Lt
        | Bo::LtEq
        | Bo::Gt
        | Bo::GtEq
        | Bo::And
        | Bo::Or
        | Bo::Xor => BoundCol::from_data_type("", DataType::Boolean, Collation::Binary, nullable),
        Bo::Spaceship => BoundCol::from_data_type("", DataType::Boolean, Collation::Binary, false),
        Bo::StringConcat => {
            if crate::expr::pipes_as_concat() {
                BoundCol::from_data_type("", DataType::Varchar(None), conn_coll, nullable)
            } else {
                BoundCol::from_data_type("", DataType::Boolean, Collation::Binary, nullable)
            }
        }
        Bo::Arrow => BoundCol::from_data_type("", DataType::Json, Collation::Binary, true),
        Bo::LongArrow => BoundCol::from_data_type("", DataType::Text, conn_coll, true),
        Bo::BitwiseAnd
        | Bo::BitwiseOr
        | Bo::BitwiseXor
        | Bo::PGBitwiseShiftLeft
        | Bo::PGBitwiseShiftRight => {
            BoundCol::from_data_type("", DataType::UnsignedBigInt, Collation::Binary, nullable)
        }
        Bo::MyIntegerDivide => {
            let dt = match (&lb.data_type, &rb.data_type) {
                (Some(l), Some(r)) if is_unsigned_int(l) && is_unsigned_int(r) => {
                    DataType::UnsignedBigInt
                }
                _ => DataType::BigInt,
            };
            BoundCol::from_data_type("", dt, Collation::Binary, true)
        }
        Bo::Divide => {
            let dt = match (&lb.data_type, &rb.data_type) {
                (Some(DataType::Float | DataType::Double), _)
                | (_, Some(DataType::Float | DataType::Double)) => DataType::Double,
                (l, r) => {
                    let (p1, s1) = l.as_ref().map_or((19, 0), decimal_prec_scale);
                    let (_, s2) = r.as_ref().map_or((19, 0), decimal_prec_scale);
                    let inc = crate::session::div_precision_increment();
                    let scale = s1.saturating_add(inc).max(s2).min(30);
                    let int_d = p1.saturating_sub(s1).saturating_add(s2);
                    let precision = int_d.saturating_add(scale).clamp(scale + 1, 65);
                    DataType::Decimal { precision, scale }
                }
            };
            BoundCol::from_data_type("", dt, Collation::Binary, true)
        }
        Bo::Plus | Bo::Minus | Bo::Multiply | Bo::Modulo => {
            let dt = match (&lb.data_type, &rb.data_type) {
                (Some(DataType::Float | DataType::Double), _)
                | (_, Some(DataType::Float | DataType::Double)) => DataType::Double,
                (Some(DataType::Decimal { .. }), other)
                | (other, Some(DataType::Decimal { .. })) => {
                    let (p1, s1) = lb.data_type.as_ref().map_or((19, 0), decimal_prec_scale);
                    let (p2, s2) = rb.data_type.as_ref().map_or((19, 0), decimal_prec_scale);
                    let _ = other;
                    match op {
                        Bo::Multiply => {
                            let scale = s1.saturating_add(s2).min(30);
                            let precision = p1.saturating_add(p2).clamp(scale + 1, 65);
                            DataType::Decimal { precision, scale }
                        }
                        Bo::Modulo => {
                            let scale = s1.max(s2).min(30);
                            let precision = p1.max(p2).clamp(scale + 1, 65);
                            DataType::Decimal { precision, scale }
                        }
                        _ => {
                            let scale = s1.max(s2).min(30);
                            let i1 = p1.saturating_sub(s1);
                            let i2 = p2.saturating_sub(s2);
                            let precision =
                                i1.max(i2).saturating_add(1).saturating_add(scale).clamp(scale + 1, 65);
                            DataType::Decimal { precision, scale }
                        }
                    }
                }
                (Some(l), Some(r)) if is_unsigned_int(l) && is_unsigned_int(r) => {
                    if matches!(op, Bo::Minus) && crate::expr::no_unsigned_subtraction() {
                        DataType::BigInt
                    } else {
                        DataType::UnsignedBigInt
                    }
                }
                (Some(l), Some(r)) if is_any_int(l) && is_any_int(r) => DataType::BigInt,
                (Some(l), None) if is_any_int(l) => DataType::BigInt,
                (None, Some(r)) if is_any_int(r) => DataType::BigInt,
                _ => DataType::Double,
            };
            let is_null = nullable || matches!(op, Bo::Modulo);
            BoundCol::from_data_type("", dt, Collation::Binary, is_null)
        }
        _ => BoundCol::unknown_varchar("", conn_coll),
    }
}

fn infer_function_type(
    name: &str,
    raw_args: &FunctionArguments,
    args: &[BoundCol],
    conn_coll: Collation,
) -> BoundCol {
    let any_null = args.iter().any(|a| a.nullable);
    match name {
        // Aggregates
        "COUNT" | "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" => {
            BoundCol::from_data_type("", DataType::BigInt, Collation::Binary, false)
        }
        "SUM" => {
            let dt = match args.first().and_then(|a| a.data_type.as_ref()) {
                Some(DataType::Float | DataType::Double) => DataType::Double,
                Some(DataType::Decimal { precision, scale }) => DataType::Decimal {
                    precision: precision.saturating_add(22).min(65),
                    scale: *scale,
                },
                _ => DataType::Decimal {
                    precision: 32,
                    scale: 0,
                },
            };
            BoundCol::from_data_type("", dt, Collation::Binary, true)
        }
        "AVG" => {
            let dt = match args.first().and_then(|a| a.data_type.as_ref()) {
                Some(DataType::Float | DataType::Double) => DataType::Double,
                Some(DataType::Decimal { precision, scale }) => {
                    let s = scale.saturating_add(4).min(30);
                    let p = precision.saturating_add(4).clamp(s + 1, 65);
                    DataType::Decimal {
                        precision: p,
                        scale: s,
                    }
                }
                _ => DataType::Decimal {
                    precision: 36,
                    scale: 4,
                },
            };
            BoundCol::from_data_type("", dt, Collation::Binary, true)
        }
        "MIN" | "MAX" | "ANY_VALUE" | "FIRST_VALUE" | "LAST_VALUE" | "NTH_VALUE" | "LAG"
        | "LEAD" | "VALUES" | "DEFAULT" => {
            if let Some(a0) = args.first() {
                let mut out = a0.clone();
                out.meta.table = None;
                out.meta.org_table = None;
                out.meta.org_name = None;
                out.mark_nullable();
                out
            } else {
                BoundCol::unknown_varchar("", conn_coll)
            }
        }
        "GROUP_CONCAT" => BoundCol::from_data_type("", DataType::Text, conn_coll, true),
        "BIT_AND" | "BIT_OR" | "BIT_XOR" => {
            BoundCol::from_data_type("", DataType::UnsignedBigInt, Collation::Binary, false)
        }

        // Branching / coalescing
        "COALESCE" | "IFNULL" => {
            let mut out = widen_many(args, conn_coll);
            if args.iter().any(|a| !a.nullable && a.data_type.is_some()) {
                out.nullable = false;
                out.meta.flags |= ColumnFlags::NOT_NULL;
            }
            out
        }
        "IF" => {
            let branches: Vec<BoundCol> = args.iter().skip(1).cloned().collect();
            widen_many(&branches, conn_coll)
        }
        "NULLIF" => {
            let mut out = args
                .first()
                .cloned()
                .unwrap_or_else(|| BoundCol::unknown_varchar("", conn_coll));
            out.mark_nullable();
            out
        }
        "LEAST" | "GREATEST" => widen_many(args, conn_coll),

        // Numeric passthrough
        "ABS" | "ROUND" | "TRUNCATE" => {
            let dt = match args.first().and_then(|a| a.data_type.as_ref()) {
                Some(DataType::Float | DataType::Double) => DataType::Double,
                Some(DataType::Decimal { precision, scale }) => DataType::Decimal {
                    precision: *precision,
                    scale: *scale,
                },
                Some(d) if is_unsigned_int(d) => DataType::UnsignedBigInt,
                Some(d) if is_signed_int(d) => DataType::BigInt,
                _ => DataType::Double,
            };
            BoundCol::from_data_type("", dt, Collation::Binary, any_null)
        }
        "CEIL" | "CEILING" | "FLOOR" => {
            let dt = match args.first().and_then(|a| a.data_type.as_ref()) {
                Some(DataType::Float | DataType::Double) => DataType::Double,
                Some(DataType::Decimal { precision, scale }) => DataType::Decimal {
                    precision: precision.saturating_sub(*scale).max(1),
                    scale: 0,
                },
                _ => DataType::BigInt,
            };
            BoundCol::from_data_type("", dt, Collation::Binary, any_null)
        }

        // Floating-point math & stats
        "RAND" | "SQRT" | "POW" | "POWER" | "EXP" | "LN" | "LOG" | "LOG2" | "LOG10" | "SIN"
        | "COS" | "TAN" | "ASIN" | "ACOS" | "ATAN" | "ATAN2" | "COT" | "PI" | "RADIANS"
        | "DEGREES" | "STD" | "STDDEV" | "STDDEV_POP" | "STDDEV_SAMP" | "VAR_POP" | "VAR_SAMP"
        | "VARIANCE" | "CUME_DIST" | "PERCENT_RANK" => {
            BoundCol::from_data_type("", DataType::Double, Collation::Binary, true)
        }
        "MOD" => {
            let lb = args.first().cloned().unwrap_or_else(|| BoundCol::null_col(""));
            let rb = args.get(1).cloned().unwrap_or_else(|| BoundCol::null_col(""));
            infer_binary_op(&Bo::Modulo, &lb, &rb, conn_coll)
        }

        // Integer-returning functions
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" | "OCTET_LENGTH" | "BIT_LENGTH"
        | "INSTR" | "LOCATE" | "POSITION" | "FIELD" | "FIND_IN_SET" | "ORD" | "ASCII" | "SIGN"
        | "YEAR" | "MONTH" | "DAY" | "DAYOFMONTH" | "DAYOFWEEK" | "DAYOFYEAR" | "HOUR"
        | "MINUTE" | "SECOND" | "MICROSECOND" | "QUARTER" | "WEEK" | "WEEKDAY" | "WEEKOFYEAR"
        | "YEARWEEK" | "TO_DAYS" | "TO_SECONDS" | "DATEDIFF" | "TIMESTAMPDIFF" | "TIME_TO_SEC"
        | "UNIX_TIMESTAMP" | "ROW_COUNT" | "FOUND_ROWS" | "IS_FREE_LOCK" | "IS_USED_LOCK"
        | "GET_LOCK" | "RELEASE_LOCK" | "RELEASE_ALL_LOCKS" | "JSON_DEPTH" | "JSON_LENGTH"
        | "JSON_STORAGE_SIZE" | "STRCMP" | "INET_ATON" | "CRC32" | "COERCIBILITY"
        | "BIT_COUNT" | "PERIOD_ADD" | "PERIOD_DIFF" => {
            BoundCol::from_data_type("", DataType::BigInt, Collation::Binary, any_null)
        }
        "LAST_INSERT_ID" | "CONNECTION_ID" => {
            BoundCol::from_data_type("", DataType::UnsignedBigInt, Collation::Binary, false)
        }

        // Boolean-returning functions
        "JSON_VALID" | "JSON_CONTAINS" | "JSON_CONTAINS_PATH" | "JSON_OVERLAPS"
        | "JSON_SCHEMA_VALID" | "__JSON_MEMBER_OF" | "IS_IPV4" | "IS_IPV6" | "IS_IPV4_COMPAT"
        | "IS_IPV4_MAPPED" | "IS_UUID" | "ISNULL" | "REGEXP_LIKE" => {
            BoundCol::from_data_type("", DataType::Boolean, Collation::Binary, any_null)
        }

        // JSON-returning functions
        "JSON_OBJECT" | "JSON_ARRAY" | "JSON_EXTRACT" | "JSON_SET" | "JSON_INSERT"
        | "JSON_REPLACE" | "JSON_REMOVE" | "JSON_MERGE" | "JSON_MERGE_PATCH"
        | "JSON_MERGE_PRESERVE" | "JSON_ARRAY_APPEND" | "JSON_ARRAY_INSERT" | "JSON_KEYS"
        | "JSON_SEARCH" | "JSON_PRETTY" | "JSON_ARRAYAGG" | "JSON_OBJECTAGG"
        | "JSON_SCHEMA_VALIDATION_REPORT" => {
            BoundCol::from_data_type("", DataType::Json, Collation::Binary, true)
        }
        "JSON_UNQUOTE" | "JSON_TYPE" | "JSON_QUOTE" => {
            BoundCol::from_data_type("", DataType::Text, conn_coll, true)
        }

        // Temporal functions
        "NOW" | "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" | "SYSDATE"
        | "UTC_TIMESTAMP" | "FROM_UNIXTIME" | "TIMESTAMP" | "CONVERT_TZ" | "DATE_ADD"
        | "DATE_SUB" | "ADDDATE" | "SUBDATE" | "TIMESTAMPADD" => {
            let fsp = extract_fsp_arg(raw_args);
            let dt = match fsp {
                Some(p) if p > 0 => DataType::DateTimeFsp(p.min(6)),
                _ => DataType::DateTime,
            };
            BoundCol::from_data_type("", dt, Collation::Binary, !matches!(name, "NOW" | "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" | "SYSDATE" | "UTC_TIMESTAMP"))
        }
        "CURDATE" | "CURRENT_DATE" | "UTC_DATE" | "DATE" | "LAST_DAY" | "MAKEDATE"
        | "FROM_DAYS" => {
            BoundCol::from_data_type("", DataType::Date, Collation::Binary, !matches!(name, "CURDATE" | "CURRENT_DATE" | "UTC_DATE"))
        }
        "CURTIME" | "CURRENT_TIME" | "UTC_TIME" | "TIME" | "MAKETIME" | "SEC_TO_TIME"
        | "TIMEDIFF" | "ADDTIME" | "SUBTIME" => {
            let fsp = extract_fsp_arg(raw_args);
            let dt = match fsp {
                Some(p) if p > 0 => DataType::TimeFsp(p.min(6)),
                _ => DataType::Time,
            };
            BoundCol::from_data_type("", dt, Collation::Binary, !matches!(name, "CURTIME" | "CURRENT_TIME" | "UTC_TIME"))
        }

        // Binary/Blob functions
        "UNHEX" | "AES_ENCRYPT" | "AES_DECRYPT" | "COMPRESS" | "UNCOMPRESS" | "RANDOM_BYTES"
        | "UUID_TO_BIN" | "INET6_ATON" | "FROM_BASE64" => {
            BoundCol::from_data_type("", DataType::Blob, Collation::Binary, true)
        }

        // String functions & default fallback
        _ => BoundCol::from_data_type("", DataType::Varchar(None), conn_coll, any_null || args.is_empty()),
    }
}

fn extract_fsp_arg(raw_args: &FunctionArguments) -> Option<u8> {
    let args = fn_arg_exprs(raw_args);
    if args.len() != 1 {
        return None;
    }
    if let Expr::Value(vw) = args[0]
        && let Value::Number(s, false) = &vw.value
    {
        return s.parse::<u8>().ok();
    }
    None
}

// ---------------------------------------------------------------------------
// Type Widening (CASE / COALESCE / IF / UNION / VALUES)
// ---------------------------------------------------------------------------

fn widen_many(cols: &[BoundCol], conn_coll: Collation) -> BoundCol {
    let mut acc: Option<BoundCol> = None;
    for c in cols {
        acc = Some(match acc {
            None => c.clone(),
            Some(prev) => widen_bound_cols(&prev, c),
        });
    }
    acc.unwrap_or_else(|| BoundCol::null_col(""))
        .with_default_coll_if_str(conn_coll)
}

impl BoundCol {
    fn with_default_coll_if_str(mut self, conn_coll: Collation) -> Self {
        if matches!(
            self.data_type,
            Some(DataType::Varchar(_) | DataType::Text | DataType::Enum(_))
        ) && self.meta.collation_id == 63
        {
            self.collation = conn_coll;
            self.meta.collation_id = conn_coll.id();
        }
        self
    }
}

fn widen_bound_cols(a: &BoundCol, b: &BoundCol) -> BoundCol {
    let name = a.meta.name.clone();
    let nullable = a.nullable || b.nullable;
    match (&a.data_type, &b.data_type) {
        (None, None) => BoundCol::null_col(name),
        (Some(dt), None) => BoundCol::from_data_type(name, dt.clone(), a.collation, true),
        (None, Some(dt)) => BoundCol::from_data_type(name, dt.clone(), b.collation, true),
        (Some(da), Some(db)) => {
            let dt = widen_data_types(da, db);
            let coll = match &dt {
                DataType::Varchar(_) | DataType::Text | DataType::Enum(_) => {
                    if a.collation != Collation::Binary {
                        a.collation
                    } else if b.collation != Collation::Binary {
                        b.collation
                    } else {
                        default_session_collation()
                    }
                }
                _ => Collation::Binary,
            };
            BoundCol::from_data_type(name, dt, coll, nullable)
        }
    }
}

fn int_rank(dt: &DataType) -> Option<(u8, bool)> {
    match dt {
        DataType::Boolean => Some((1, false)),
        DataType::TinyInt => Some((2, false)),
        DataType::UnsignedTinyInt => Some((2, true)),
        DataType::SmallInt => Some((3, false)),
        DataType::UnsignedSmallInt => Some((3, true)),
        DataType::MediumInt => Some((4, false)),
        DataType::UnsignedMediumInt => Some((4, true)),
        DataType::Int => Some((5, false)),
        DataType::UnsignedInt => Some((5, true)),
        DataType::BigInt => Some((6, false)),
        DataType::UnsignedBigInt => Some((6, true)),
        DataType::Year => Some((3, true)),
        _ => None,
    }
}

fn widen_data_types(a: &DataType, b: &DataType) -> DataType {
    if a == b {
        return a.clone();
    }
    use DataType as Dt;
    match (a, b) {
        // Float / Double with any numeric
        (Dt::Double, x) | (x, Dt::Double)
            if is_any_int(x) || matches!(x, Dt::Float | Dt::Double | Dt::Decimal { .. }) =>
        {
            Dt::Double
        }
        (Dt::Float, x) | (x, Dt::Float)
            if is_any_int(x) || matches!(x, Dt::Float | Dt::Decimal { .. }) =>
        {
            Dt::Double
        }
        // Decimal with Decimal or Integer
        (Dt::Decimal { .. }, x) | (x, Dt::Decimal { .. })
            if is_any_int(x) || matches!(x, Dt::Decimal { .. }) =>
        {
            let (p1, s1) = decimal_prec_scale(a);
            let (p2, s2) = decimal_prec_scale(b);
            let scale = s1.max(s2).min(30);
            let int_d = p1.saturating_sub(s1).max(p2.saturating_sub(s2));
            let precision = int_d.saturating_add(scale).clamp(scale + 1, 65);
            Dt::Decimal { precision, scale }
        }
        // Integer widening
        (x, y) if int_rank(x).is_some() && int_rank(y).is_some() => {
            let (rx, ux) = int_rank(x).unwrap();
            let (ry, uy) = int_rank(y).unwrap();
            if ux == uy {
                if rx >= ry { x.clone() } else { y.clone() }
            } else {
                let max_r = rx.max(ry);
                if max_r >= 6 {
                    // Signed BIGINT + UNSIGNED BIGINT -> DECIMAL(20,0)
                    Dt::Decimal {
                        precision: 20,
                        scale: 0,
                    }
                } else {
                    Dt::BigInt
                }
            }
        }
        // Temporal widening
        (Dt::Date, Dt::DateTime | Dt::Timestamp) | (Dt::DateTime | Dt::Timestamp, Dt::Date) => {
            Dt::DateTime
        }
        (Dt::Date, Dt::DateTimeFsp(p) | Dt::TimestampFsp(p))
        | (Dt::DateTimeFsp(p) | Dt::TimestampFsp(p), Dt::Date) => Dt::DateTimeFsp(*p),
        (Dt::DateTime | Dt::Timestamp, Dt::DateTime | Dt::Timestamp) => Dt::DateTime,
        (Dt::DateTime | Dt::Timestamp, Dt::DateTimeFsp(p) | Dt::TimestampFsp(p))
        | (Dt::DateTimeFsp(p) | Dt::TimestampFsp(p), Dt::DateTime | Dt::Timestamp) => {
            Dt::DateTimeFsp(*p)
        }
        (Dt::DateTimeFsp(p1) | Dt::TimestampFsp(p1), Dt::DateTimeFsp(p2) | Dt::TimestampFsp(p2)) => {
            Dt::DateTimeFsp((*p1).max(*p2))
        }
        (Dt::Time, Dt::TimeFsp(p)) | (Dt::TimeFsp(p), Dt::Time) => Dt::TimeFsp(*p),
        (Dt::TimeFsp(p1), Dt::TimeFsp(p2)) => Dt::TimeFsp((*p1).max(*p2)),
        // String widening
        (Dt::Varchar(n1), Dt::Varchar(n2)) => match (n1, n2) {
            (Some(a), Some(b)) => Dt::Varchar(Some((*a).max(*b))),
            _ => Dt::Varchar(None),
        },
        (Dt::Text, Dt::Varchar(_) | Dt::Enum(_)) | (Dt::Varchar(_) | Dt::Enum(_), Dt::Text) => {
            Dt::Text
        }
        (Dt::Varchar(_), Dt::Enum(_)) | (Dt::Enum(_), Dt::Varchar(_)) => Dt::Varchar(None),
        // Binary widening
        (Dt::Binary(n1) | Dt::Varbinary(n1), Dt::Binary(n2) | Dt::Varbinary(n2)) => {
            Dt::Varbinary((*n1).max(*n2))
        }
        (Dt::Blob, Dt::Binary(_) | Dt::Varbinary(_))
        | (Dt::Binary(_) | Dt::Varbinary(_), Dt::Blob) => Dt::Blob,
        // Incompatible families widen to VARCHAR per MySQL standard
        _ => Dt::Varchar(None),
    }
}

// ---------------------------------------------------------------------------
// AST-Bound RouteTemplate Extraction for `/v1/prepare`
// ---------------------------------------------------------------------------

const MAX_ROUTE_TEMPLATE_MULTI_POINTS: usize = 64;
const MAX_ROUTE_TEMPLATE_INSERT_ROWS: usize = 512;

fn build_placeholder_index_map(stmt: &St) -> HashMap<usize, usize> {
    let mut map = HashMap::new();
    let mut cur = 0usize;
    let _ = visit_expressions(stmt, |e| {
        if let Expr::Value(vw) = e
            && let Value::Placeholder(p) = &vw.value
        {
            if p == "?" {
                map.insert(e as *const Expr as usize, cur);
                cur += 1;
            } else if let Some(n) = p.strip_prefix('$').and_then(|s| s.parse::<usize>().ok())
                && n > 0
            {
                map.insert(e as *const Expr as usize, n - 1);
            }
        }
        ControlFlow::<()>::Continue(())
    });
    map
}

fn unwrap_nested_expr(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    e
}

fn flatten_and_conjuncts<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match unwrap_nested_expr(e) {
        Expr::BinaryOp {
            left,
            op: Bo::And,
            right,
        } => {
            flatten_and_conjuncts(left, out);
            flatten_and_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

fn match_route_col_idx(
    e: &Expr,
    eff_db: &str,
    tbl_name: &str,
    rel_alias: &str,
    pcols: &[&str],
) -> Option<usize> {
    let col_name = match unwrap_nested_expr(e) {
        Expr::Identifier(id) => ident_name(id),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [c] => ident_name(c),
            [t, c] => {
                let tn = ident_name(t);
                if tn.eq_ignore_ascii_case(rel_alias) || tn.eq_ignore_ascii_case(tbl_name) {
                    ident_name(c)
                } else {
                    return None;
                }
            }
            [d, t, c] => {
                let dn = ident_name(d);
                let tn = ident_name(t);
                if dn.eq_ignore_ascii_case(eff_db)
                    && (tn.eq_ignore_ascii_case(rel_alias) || tn.eq_ignore_ascii_case(tbl_name))
                {
                    ident_name(c)
                } else {
                    return None;
                }
            }
            _ => return None,
        },
        _ => return None,
    };
    pcols.iter().position(|pc| pc.eq_ignore_ascii_case(&col_name))
}

fn expr_to_route_slot(
    e: &Expr,
    ph_map: &HashMap<usize, usize>,
    col: &simpledb_catalog::ColumnDef,
) -> Option<RouteKeySlot> {
    let cur = unwrap_nested_expr(e);
    if let Some(&idx) = ph_map.get(&(cur as *const Expr as usize)) {
        return Some(RouteKeySlot::Param(idx));
    }
    if crate::planner::explicit_collation_conflicts(cur, col.collation) {
        return None;
    }
    let val = crate::planner::eval_const(cur)?;
    if val.is_null() {
        return Some(RouteKeySlot::Literal(Datum::Null));
    }
    let casted = crate::row_io::cast_column(&val, col).ok()?;
    Some(RouteKeySlot::Literal(casted))
}

fn is_partition_range_strategy_routable(schema: &TableSchema) -> bool {
    let Some(spec) = schema.partition.as_ref() else {
        return false;
    };
    match &spec.strategy {
        PartitionStrategy::Range { .. } => true,
        PartitionStrategy::RangeColumns { columns, .. } => columns.len() == 1,
        PartitionStrategy::RangeExpr {
            column,
            expr: RangeExpr::Year,
            ..
        } => schema.column_index(column).is_some_and(|ci| {
            matches!(
                schema.columns[ci].data_type,
                DataType::TinyInt
                    | DataType::SmallInt
                    | DataType::MediumInt
                    | DataType::Int
                    | DataType::BigInt
                    | DataType::UnsignedTinyInt
                    | DataType::UnsignedSmallInt
                    | DataType::UnsignedMediumInt
                    | DataType::UnsignedInt
                    | DataType::UnsignedBigInt
                    | DataType::Year
            )
        }),
        _ => false,
    }
}

fn is_partition_strategy_routable(schema: &TableSchema) -> bool {
    let Some(spec) = schema.partition.as_ref() else {
        return false;
    };
    match &spec.strategy {
        PartitionStrategy::Hash { .. }
        | PartitionStrategy::Key { .. }
        | PartitionStrategy::Range { .. }
        | PartitionStrategy::RangeColumns { .. }
        | PartitionStrategy::List { .. } => true,
        PartitionStrategy::RangeExpr { .. } => is_partition_range_strategy_routable(schema),
    }
}

async fn load_partitioned_table_for_route(
    st: BindState<'_>,
    name: &ObjectName,
) -> DbResult<Option<(String, TableSchema)>> {
    let (eff_db, tbl) = resolve_db_and_table(st.db, name)?;
    if eff_db.eq_ignore_ascii_case("information_schema") || tbl.eq_ignore_ascii_case("dual") {
        return Ok(None);
    }
    // Skip session temporary tables (they are never distributed/partitioned).
    if let (Some(sessions), Some(sid)) = (st.env.sessions, st.env.session_id)
        && sessions
            .lookup_temp_table_schema(st.env.tenant, sid, &eff_db, &tbl)
            .is_some()
    {
        return Ok(None);
    }
    let tid = st.env.tenant.tenant_id;
    let Some(schema) = st
        .env
        .catalog
        .get_table_with_partition_at(tid, &eff_db, &tbl, st.env.tx, st.env.catalog_lsn)
        .await?
    else {
        return Ok(None);
    };
    if !is_partition_strategy_routable(&schema) {
        return Ok(None);
    }
    Ok(Some((eff_db.into_owned(), schema)))
}

fn extract_where_route_template(
    eff_db: &str,
    schema: &TableSchema,
    rel_alias: &str,
    selection: &Expr,
    ph_map: &HashMap<usize, usize>,
) -> Option<RouteTemplate> {
    let spec = schema.partition.as_ref()?;
    let pcols = spec.partition_columns();
    if pcols.is_empty() {
        return None;
    }
    let col_defs: Vec<&simpledb_catalog::ColumnDef> = pcols
        .iter()
        .map(|pc| schema.column_index(pc).map(|ci| &schema.columns[ci]))
        .collect::<Option<Vec<_>>>()?;
    let columns_lower: Vec<String> = pcols.iter().map(|c| c.to_ascii_lowercase()).collect();

    let mut conjuncts = Vec::new();
    flatten_and_conjuncts(selection, &mut conjuncts);

    let mut eq_slots: Vec<Option<RouteKeySlot>> = vec![None; pcols.len()];
    let mut in_slots: Vec<Option<Vec<RouteKeySlot>>> = vec![None; pcols.len()];
    let mut composite_in_tuples: Option<Vec<RouteKeySlot>> = None;
    let mut range_lo: Option<(RouteKeySlot, bool)> = None;
    let mut range_hi: Option<(RouteKeySlot, bool)> = None;
    let range_ok = pcols.len() == 1 && is_partition_range_strategy_routable(schema);

    for cur in conjuncts {
        match unwrap_nested_expr(cur) {
            Expr::BinaryOp { left, op, right } => {
                let (pc_idx, val_expr, col_on_left) = if let Some(idx) =
                    match_route_col_idx(left, eff_db, &schema.name, rel_alias, &pcols)
                {
                    (idx, right.as_ref(), true)
                } else if let Some(idx) =
                    match_route_col_idx(right, eff_db, &schema.name, rel_alias, &pcols)
                {
                    (idx, left.as_ref(), false)
                } else {
                    continue;
                };
                match (op, col_on_left) {
                    (Bo::Eq, _) => {
                        if eq_slots[pc_idx].is_none()
                            && let Some(slot) = expr_to_route_slot(val_expr, ph_map, col_defs[pc_idx])
                        {
                            eq_slots[pc_idx] = Some(slot);
                        }
                    }
                    (Bo::Gt, true) | (Bo::Lt, false) if range_ok && pc_idx == 0 => {
                        if range_lo.is_none()
                            && let Some(slot) = expr_to_route_slot(val_expr, ph_map, col_defs[0])
                        {
                            range_lo = Some((slot, false));
                        }
                    }
                    (Bo::GtEq, true) | (Bo::LtEq, false) if range_ok && pc_idx == 0 => {
                        if range_lo.is_none()
                            && let Some(slot) = expr_to_route_slot(val_expr, ph_map, col_defs[0])
                        {
                            range_lo = Some((slot, true));
                        }
                    }
                    (Bo::Lt, true) | (Bo::Gt, false) if range_ok && pc_idx == 0 => {
                        if range_hi.is_none()
                            && let Some(slot) = expr_to_route_slot(val_expr, ph_map, col_defs[0])
                        {
                            range_hi = Some((slot, false));
                        }
                    }
                    (Bo::LtEq, true) | (Bo::GtEq, false) if range_ok && pc_idx == 0 => {
                        if range_hi.is_none()
                            && let Some(slot) = expr_to_route_slot(val_expr, ph_map, col_defs[0])
                        {
                            range_hi = Some((slot, true));
                        }
                    }
                    _ => {}
                }
            }
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } if pcols.len() == 1
                && match_route_col_idx(expr, eff_db, &schema.name, rel_alias, &pcols) == Some(0) =>
            {
                if let (Some(lo_slot), Some(hi_slot)) = (
                    expr_to_route_slot(low, ph_map, col_defs[0]),
                    expr_to_route_slot(high, ph_map, col_defs[0]),
                ) {
                    if range_lo.is_none() {
                        range_lo = Some((lo_slot, true));
                    }
                    if range_hi.is_none() {
                        range_hi = Some((hi_slot, true));
                    }
                }
            }
            Expr::In {
                expr,
                negated: false,
                target: sqlparser::ast::InTarget::List(list),
                ..
            } if !list.is_empty() && list.len() <= MAX_ROUTE_TEMPLATE_MULTI_POINTS => {
                if let Some(pc_idx) =
                    match_route_col_idx(expr, eff_db, &schema.name, rel_alias, &pcols)
                {
                    if in_slots[pc_idx].is_none()
                        && let Some(vals) = list
                            .iter()
                            .map(|item| expr_to_route_slot(item, ph_map, col_defs[pc_idx]))
                            .collect::<Option<Vec<_>>>()
                    {
                        in_slots[pc_idx] = Some(vals);
                    }
                } else if pcols.len() > 1
                    && composite_in_tuples.is_none()
                    && let Expr::Tuple(cols) = unwrap_nested_expr(expr)
                    && cols.len() == pcols.len()
                {
                    // Composite tuple IN: `(c1, c2) IN ((?, ?), (?, ?))`
                    let col_map: Option<Vec<usize>> = cols
                        .iter()
                        .map(|c| match_route_col_idx(c, eff_db, &schema.name, rel_alias, &pcols))
                        .collect();
                    if let Some(map) = col_map {
                        let mut uniq = vec![false; pcols.len()];
                        if map.iter().all(|&i| {
                            let fresh = !uniq[i];
                            uniq[i] = true;
                            fresh
                        }) {
                            let mut flat = Vec::with_capacity(list.len() * pcols.len());
                            let mut ok = true;
                            for item in list {
                                let Expr::Tuple(vals) = unwrap_nested_expr(item) else {
                                    ok = false;
                                    break;
                                };
                                if vals.len() != pcols.len() {
                                    ok = false;
                                    break;
                                }
                                let mut ordered: Vec<Option<RouteKeySlot>> = vec![None; pcols.len()];
                                for (pos, v) in vals.iter().enumerate() {
                                    let pc_idx = map[pos];
                                    let Some(slot) = expr_to_route_slot(v, ph_map, col_defs[pc_idx])
                                    else {
                                        ok = false;
                                        break;
                                    };
                                    ordered[pc_idx] = Some(slot);
                                }
                                if !ok {
                                    break;
                                }
                                for s in ordered {
                                    flat.push(s?);
                                }
                            }
                            if ok && !flat.is_empty() {
                                composite_in_tuples = Some(flat);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    // 1. Exact Point: every partition column has an equality slot.
    if eq_slots.iter().all(Option::is_some) {
        let key_slots = eq_slots.into_iter().map(Option::unwrap).collect();
        return Some(RouteTemplate {
            db: eff_db.to_ascii_lowercase(),
            table: schema.name.to_ascii_lowercase(),
            columns: columns_lower,
            kind: RouteTemplateKind::Point,
            key_slots,
        });
    }

    // 2. Composite tuple IN list.
    if let Some(flat) = composite_in_tuples {
        let arity = pcols.len();
        let kind = if flat.len() == arity {
            RouteTemplateKind::Point
        } else {
            RouteTemplateKind::SameCellMultiPoint { arity }
        };
        return Some(RouteTemplate {
            db: eff_db.to_ascii_lowercase(),
            table: schema.name.to_ascii_lowercase(),
            columns: columns_lower,
            kind,
            key_slots: flat,
        });
    }

    // 3. Per-column Eq / IN Cartesian product (capped at MAX_ROUTE_TEMPLATE_MULTI_POINTS tuples).
    if eq_slots
        .iter()
        .zip(in_slots.iter())
        .all(|(eq, ins)| eq.is_some() || ins.is_some())
    {
        let mut total = 1usize;
        let mut domains: Vec<Vec<RouteKeySlot>> = Vec::with_capacity(pcols.len());
        for (eq, ins) in eq_slots.into_iter().zip(in_slots) {
            let dom = match eq {
                Some(s) => vec![s],
                None => ins?,
            };
            total = total.checked_mul(dom.len())?;
            if total == 0 || total > MAX_ROUTE_TEMPLATE_MULTI_POINTS {
                return None;
            }
            domains.push(dom);
        }
        let mut tuples: Vec<Vec<RouteKeySlot>> = vec![Vec::with_capacity(pcols.len())];
        for dom in domains {
            let mut next = Vec::with_capacity(tuples.len() * dom.len());
            for prefix in &tuples {
                for slot in &dom {
                    let mut row = prefix.clone();
                    row.push(slot.clone());
                    next.push(row);
                }
            }
            tuples = next;
        }
        let arity = pcols.len();
        let kind = if tuples.len() == 1 {
            RouteTemplateKind::Point
        } else {
            RouteTemplateKind::SameCellMultiPoint { arity }
        };
        let key_slots = tuples.into_iter().flatten().collect();
        return Some(RouteTemplate {
            db: eff_db.to_ascii_lowercase(),
            table: schema.name.to_ascii_lowercase(),
            columns: columns_lower,
            kind,
            key_slots,
        });
    }

    // 4. Single-column bounded range `[lo, hi]`.
    if pcols.len() == 1
        && let (Some((lo_slot, lo_inclusive)), Some((hi_slot, hi_inclusive))) = (range_lo, range_hi)
    {
        return Some(RouteTemplate {
            db: eff_db.to_ascii_lowercase(),
            table: schema.name.to_ascii_lowercase(),
            columns: columns_lower,
            kind: RouteTemplateKind::Range {
                lo_inclusive,
                hi_inclusive,
            },
            key_slots: vec![lo_slot, hi_slot],
        });
    }

    None
}

fn default_slot_for_col(col: &simpledb_catalog::ColumnDef) -> Option<RouteKeySlot> {
    if col.generated.is_some() || col.auto_increment {
        return None;
    }
    if let Some(ref def_sql) = col.default_expr_sql {
        let parsed = parse_mysql_sql(&format!("SELECT {def_sql}")).ok()?;
        let St::Query(q) = parsed.statements.into_iter().next()? else {
            return None;
        };
        let Se::Select(sel) = q.body.as_ref() else {
            return None;
        };
        let Si::UnnamedExpr(e) = sel.projection.first()? else {
            return None;
        };
        let val = crate::planner::eval_const(e)?;
        if val.is_null() {
            return Some(RouteKeySlot::Literal(Datum::Null));
        }
        let casted = crate::row_io::cast_column(&val, col).ok()?;
        Some(RouteKeySlot::Literal(casted))
    } else if col.nullable {
        Some(RouteKeySlot::Literal(Datum::Null))
    } else {
        None
    }
}

fn extract_insert_route_template(
    eff_db: &str,
    schema: &TableSchema,
    ins: &Insert,
    ph_map: &HashMap<usize, usize>,
) -> Option<RouteTemplate> {
    let spec = schema.partition.as_ref()?;
    let pcols = spec.partition_columns();
    if pcols.is_empty() {
        return None;
    }
    let pcol_indices: Vec<usize> = pcols
        .iter()
        .map(|pc| schema.column_index(pc))
        .collect::<Option<Vec<_>>>()?;
    let columns_lower: Vec<String> = pcols.iter().map(|c| c.to_ascii_lowercase()).collect();

    // Form A: `INSERT [IGNORE] INTO t SET c1 = e1, c2 = e2 [ON DUPLICATE KEY UPDATE ...]`
    if !ins.assignments.is_empty() && ins.source.is_none() {
        let mut by_ci: HashMap<usize, &Expr> = HashMap::with_capacity(ins.assignments.len());
        for a in &ins.assignments {
            let AssignmentTarget::ColumnName(obj) = &a.target else {
                return None;
            };
            let cname = object_name_last(obj);
            let ci = schema.column_index(&cname)?;
            by_ci.insert(ci, &a.value);
        }
        let mut key_slots = Vec::with_capacity(pcol_indices.len());
        for &ci in &pcol_indices {
            let col = &schema.columns[ci];
            let slot = match by_ci.get(&ci) {
                Some(&expr) => expr_to_route_slot(expr, ph_map, col)?,
                None => default_slot_for_col(col)?,
            };
            key_slots.push(slot);
        }
        return Some(RouteTemplate {
            db: eff_db.to_ascii_lowercase(),
            table: schema.name.to_ascii_lowercase(),
            columns: columns_lower,
            kind: RouteTemplateKind::Point,
            key_slots,
        });
    }

    // Form B: `INSERT [IGNORE] INTO t [(cols)] VALUES (...), (...) [ON DUPLICATE KEY UPDATE ...]`
    let src = ins.source.as_ref()?;
    if src.with.is_some() {
        return None;
    }
    let Se::Values(vals) = src.body.as_ref() else {
        return None;
    };
    if vals.rows.is_empty() || vals.rows.len() > MAX_ROUTE_TEMPLATE_INSERT_ROWS {
        return None;
    }
    let target_cols: Vec<usize> = if ins.columns.is_empty() {
        schema.visible_columns().into_iter().map(|(i, _)| i).collect()
    } else {
        ins.columns
            .iter()
            .map(|c| schema.column_index(&object_name_last(c)))
            .collect::<Option<Vec<_>>>()?
    };
    let pcol_pos: Vec<Option<usize>> = pcol_indices
        .iter()
        .map(|&ci| target_cols.iter().position(|&tc| tc == ci))
        .collect();

    let mut key_slots = Vec::with_capacity(vals.rows.len() * pcol_indices.len());
    for row in &vals.rows {
        if row.len() != target_cols.len() {
            return None;
        }
        for (&ci, &pos_opt) in pcol_indices.iter().zip(pcol_pos.iter()) {
            let col = &schema.columns[ci];
            let slot = match pos_opt {
                Some(pos) => {
                    let e = &row[pos];
                    let is_def = matches!(
                        unwrap_nested_expr(e),
                        Expr::Identifier(id)
                            if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("default")
                    );
                    if is_def {
                        default_slot_for_col(col)?
                    } else {
                        expr_to_route_slot(e, ph_map, col)?
                    }
                }
                None => default_slot_for_col(col)?,
            };
            key_slots.push(slot);
        }
    }
    let arity = pcol_indices.len();
    let kind = if vals.rows.len() == 1 {
        RouteTemplateKind::Point
    } else {
        RouteTemplateKind::SameCellMultiPoint { arity }
    };
    Some(RouteTemplate {
        db: eff_db.to_ascii_lowercase(),
        table: schema.name.to_ascii_lowercase(),
        columns: columns_lower,
        kind,
        key_slots,
    })
}

async fn extract_route_template(
    st: BindState<'_>,
    parsed: &ParsedSql,
) -> DbResult<Option<RouteTemplate>> {
    if parsed.extended.is_some()
        || parsed.extra_command.is_some()
        || parsed.statements.len() != 1
    {
        return Ok(None);
    }
    let stmt = &parsed.statements[0];
    match stmt {
        St::Query(q) => {
            if q.with.is_some() {
                return Ok(None);
            }
            let Se::Select(sel) = q.body.as_ref() else {
                return Ok(None);
            };
            if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
                return Ok(None);
            }
            let Tf::Table { name, alias, .. } = &sel.from[0].relation else {
                return Ok(None);
            };
            let Some(ref selection) = sel.selection else {
                return Ok(None);
            };
            let Some((eff_db, schema)) = load_partitioned_table_for_route(st, name).await? else {
                return Ok(None);
            };
            let ph_map = build_placeholder_index_map(stmt);
            let rel_alias = alias
                .as_ref()
                .map(|a| ident_name(&a.name))
                .unwrap_or_else(|| schema.name.clone());
            Ok(extract_where_route_template(
                &eff_db, &schema, &rel_alias, selection, &ph_map,
            ))
        }
        St::Update(upd) => {
            if !upd.table.joins.is_empty() || upd.from.is_some() {
                return Ok(None);
            }
            let Tf::Table { name, alias, .. } = &upd.table.relation else {
                return Ok(None);
            };
            let Some(ref selection) = upd.selection else {
                return Ok(None);
            };
            let Some((eff_db, schema)) = load_partitioned_table_for_route(st, name).await? else {
                return Ok(None);
            };
            let ph_map = build_placeholder_index_map(stmt);
            let rel_alias = alias
                .as_ref()
                .map(|a| ident_name(&a.name))
                .unwrap_or_else(|| schema.name.clone());
            Ok(extract_where_route_template(
                &eff_db, &schema, &rel_alias, selection, &ph_map,
            ))
        }
        St::Delete(del) => {
            if !del.tables.is_empty() || del.using.is_some() {
                return Ok(None);
            }
            let from_twjs = match &del.from {
                FromTable::WithFromKeyword(v) | FromTable::WithoutKeyword(v) => v,
            };
            if from_twjs.len() != 1 || !from_twjs[0].joins.is_empty() {
                return Ok(None);
            }
            let Tf::Table { name, alias, .. } = &from_twjs[0].relation else {
                return Ok(None);
            };
            let Some(ref selection) = del.selection else {
                return Ok(None);
            };
            let Some((eff_db, schema)) = load_partitioned_table_for_route(st, name).await? else {
                return Ok(None);
            };
            let ph_map = build_placeholder_index_map(stmt);
            let rel_alias = alias
                .as_ref()
                .map(|a| ident_name(&a.name))
                .unwrap_or_else(|| schema.name.clone());
            Ok(extract_where_route_template(
                &eff_db, &schema, &rel_alias, selection, &ph_map,
            ))
        }
        St::Insert(ins) => {
            let TableObject::TableName(ref tn) = ins.table else {
                return Ok(None);
            };
            let Some((eff_db, schema)) = load_partitioned_table_for_route(st, tn).await? else {
                return Ok(None);
            };
            let ph_map = build_placeholder_index_map(stmt);
            Ok(extract_insert_route_template(&eff_db, &schema, ins, &ph_map))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod route_template_tests {
    use super::*;
    use crate::engine::QueryRequestOpts;
    use simpledb_catalog::{HashAlgo, PartitionSpec, TenantRegistry};
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
    use simpledb_common::{Durability, IsolationLevel};
    use simpledb_storage::PrimaryStorage;
    use simpledb_txn::TxnManager;

    async fn setup_engine_with_partitioned_tables() -> (tempfile::TempDir, Arc<SqlEngine>, TenantContext) {
        let dir = tempfile::tempdir().unwrap();
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: dir.path().to_string_lossy().into(),
            },
            ..Default::default()
        };
        let storage = PrimaryStorage::open(scfg).await.unwrap();
        let ten = TenantRegistry::new(storage.clone());
        ten.bootstrap().await.unwrap();
        let cat = CatalogManager::new(storage.clone());
        let txn = TxnManager::new("cell-rt", TxnConfig::default(), storage.clone());
        let sql = SqlEngine::new(storage, txn.clone(), cat.clone(), ten, 4096, 100);
        let admin = TenantContext::default_tenant();

        sql.execute(&admin, QueryRequestOpts::default(), "CREATE DATABASE app", &[])
            .await
            .unwrap();
        let opts = QueryRequestOpts {
            database: "app".into(),
            ..Default::default()
        };
        sql.execute(
            &admin,
            opts.clone(),
            "CREATE TABLE orders (id BIGINT PRIMARY KEY, status INT NOT NULL, val VARCHAR(64))",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &admin,
            opts,
            "CREATE TABLE events (tenant VARCHAR(32) NOT NULL, dt DATE NOT NULL, payload TEXT, PRIMARY KEY (tenant, dt))",
            &[],
        )
        .await
        .unwrap();

        // Attach PartitionSpecs to `orders` and `events` via catalog schema update.
        let mut orders = cat
            .get_table(admin.tenant_id, "app", "orders", None)
            .await
            .unwrap()
            .unwrap();
        orders.partition = Some(
            PartitionSpec::new_range(
                "id".into(),
                vec![
                    ("p0".into(), Some(Datum::Int64(1000))),
                    ("p1".into(), Some(Datum::Int64(2000))),
                    ("p2".into(), None),
                ],
                &["c0".into(), "c1".into(), "c2".into()],
            )
            .unwrap(),
        );
        let mut events = cat
            .get_table(admin.tenant_id, "app", "events", None)
            .await
            .unwrap()
            .unwrap();
        events.partition = Some(
            PartitionSpec::new_hash(
                vec!["tenant".into(), "dt".into()],
                HashAlgo::ConsistentFmix,
                4,
                &["c0".into(), "c1".into()],
            )
            .unwrap(),
        );
        let mut tx = txn
            .begin_ephemeral(&admin, IsolationLevel::RepeatableRead, false)
            .unwrap();
        cat.save_table_schema(admin.tenant_id, &orders, &mut tx, txn.lock_manager())
            .await
            .unwrap();
        cat.save_table_schema(admin.tenant_id, &events, &mut tx, txn.lock_manager())
            .await
            .unwrap();
        txn.commit_ephemeral(tx, Durability::Sync, None)
            .await
            .unwrap();
        (dir, sql, admin)
    }

    #[tokio::test]
    async fn describe_extracts_route_templates_for_complex_predicates_and_dml() {
        let (_dir, sql, admin) = setup_engine_with_partitioned_tables().await;

        // Reordered AND + comment + flipped literal/param + leading projection placeholder
        let d1 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "/*traceparent='00-abc'*/ SELECT ? AS tag, val FROM orders o WHERE o.status = ? AND (? = o.id)",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(d1.param_count, 3);
        assert_eq!(
            d1.route_template,
            Some(RouteTemplate {
                db: "app".into(),
                table: "orders".into(),
                columns: vec!["id".into()],
                kind: RouteTemplateKind::Point,
                key_slots: vec![RouteKeySlot::Param(2)],
            })
        );

        // Symmetric reversed range: `id < ? AND id >= ?`
        let d2 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "SELECT id FROM orders WHERE status = 1 AND id < ? AND id >= ?",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            d2.route_template,
            Some(RouteTemplate {
                db: "app".into(),
                table: "orders".into(),
                columns: vec!["id".into()],
                kind: RouteTemplateKind::Range {
                    lo_inclusive: true,
                    hi_inclusive: false,
                },
                key_slots: vec![RouteKeySlot::Param(1), RouteKeySlot::Param(0)],
            })
        );

        // BETWEEN
        let d3 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "SELECT id FROM orders WHERE id BETWEEN ? AND 1999",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            d3.route_template,
            Some(RouteTemplate {
                db: "app".into(),
                table: "orders".into(),
                columns: vec!["id".into()],
                kind: RouteTemplateKind::Range {
                    lo_inclusive: true,
                    hi_inclusive: true,
                },
                key_slots: vec![RouteKeySlot::Param(0), RouteKeySlot::Literal(Datum::Int64(1999))],
            })
        );

        // IN list (SameCellMultiPoint)
        let d4 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "DELETE FROM orders WHERE status = ? AND id IN (?, 42)",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            d4.route_template,
            Some(RouteTemplate {
                db: "app".into(),
                table: "orders".into(),
                columns: vec!["id".into()],
                kind: RouteTemplateKind::SameCellMultiPoint { arity: 1 },
                key_slots: vec![RouteKeySlot::Param(1), RouteKeySlot::Literal(Datum::Int64(42))],
            })
        );

        // UPDATE with SET params before WHERE param
        let d5 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "UPDATE orders SET val = ?, status = ? WHERE id = ?",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            d5.route_template,
            Some(RouteTemplate {
                db: "app".into(),
                table: "orders".into(),
                columns: vec!["id".into()],
                kind: RouteTemplateKind::Point,
                key_slots: vec![RouteKeySlot::Param(2)],
            })
        );

        // Composite key (tenant VARCHAR, dt DATE) with INSERT IGNORE + ON DUPLICATE KEY UPDATE
        let d6 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "INSERT IGNORE INTO events (payload, dt, tenant) VALUES (?, '2024-05-01', ?) ON DUPLICATE KEY UPDATE payload = ?",
                None,
                None,
            )
            .await
            .unwrap();
        let expected_date = simpledb_common::types::parse_date_str("2024-05-01").unwrap();
        assert_eq!(
            d6.route_template,
            Some(RouteTemplate {
                db: "app".into(),
                table: "events".into(),
                columns: vec!["tenant".into(), "dt".into()],
                kind: RouteTemplateKind::Point,
                key_slots: vec![
                    RouteKeySlot::Param(1),
                    RouteKeySlot::Literal(Datum::Date(expected_date)),
                ],
            })
        );

        // Multi-row INSERT -> SameCellMultiPoint with arity 2
        let d7 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "INSERT INTO events (tenant, dt, payload) VALUES (?, ?, 'a'), (?, ?, 'b')",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            d7.route_template,
            Some(RouteTemplate {
                db: "app".into(),
                table: "events".into(),
                columns: vec!["tenant".into(), "dt".into()],
                kind: RouteTemplateKind::SameCellMultiPoint { arity: 2 },
                key_slots: vec![
                    RouteKeySlot::Param(0),
                    RouteKeySlot::Param(1),
                    RouteKeySlot::Param(2),
                    RouteKeySlot::Param(3),
                ],
            })
        );

        // Disjunction `OR` at top level must NOT produce a route template
        let d8 = sql
            .describe_prepared_sql_full(
                &admin,
                "app",
                "SELECT id FROM orders WHERE id = ? OR id = ?",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(d8.route_template, None);
    }
}
