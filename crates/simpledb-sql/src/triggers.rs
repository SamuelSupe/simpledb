use crate::executor::{ExecCtx, execute_statement};
use crate::expr::{
    ColumnBinding, RowScope, datum_to_ast_expr, eval_expr, object_name_last, wrap_column_collation,
};
use crate::parser::parse_mysql_sql;
use crate::row_io::cast_column;
use dashmap::DashMap;
use simpledb_catalog::{TableSchema, TriggerEvent, TriggerTiming};
use simpledb_common::{Datum, DbError, DbResult, Row};
use simpledb_txn::Transaction;
use sqlparser::ast::{Expr, ObjectName, Set, Statement, visit_expressions_mut};
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
pub const MAX_TRIGGER_DEPTH: usize = 16;
static TRIGGER_BODY_CACHE: OnceLock<DashMap<String, Arc<Vec<Statement>>>> = OnceLock::new();
fn parse_trigger_body_cached(body_sql: &str) -> DbResult<Arc<Vec<Statement>>> {
    let cache = TRIGGER_BODY_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(body_sql) {
        return Ok(hit.value().clone());
    }
    let parsed = Arc::new(parse_mysql_sql(body_sql)?.statements);
    if cache.len() < 4_096 {
        cache.insert(body_sql.to_string(), parsed.clone());
    }
    Ok(parsed)
}
pub fn validate_trigger_statements(
    stmts: &[Statement],
    timing: TriggerTiming,
    event: TriggerEvent,
) -> DbResult<()> {
    if stmts.is_empty() {
        return Err(DbError::SyntaxError(
            "CREATE TRIGGER missing body statement(s)".into(),
        ));
    }
    for stmt in stmts {
        match stmt {
            Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Query(_) => {}
            Statement::Set(_)
                if timing == TriggerTiming::Before && event != TriggerEvent::Delete => {}
            Statement::Set(_) => {
                return Err(DbError::SemanticError(
                    "SET NEW.col is only allowed in BEFORE INSERT/UPDATE triggers".into(),
                ));
            }
            o => {
                return Err(DbError::Unsupported(format!(
                    "statement not allowed inside trigger body: {o}"
                )));
            }
        }
    }
    Ok(())
}
pub fn fire_triggers<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: &'a mut Transaction,
    schema: &'a TableSchema,
    timing: TriggerTiming,
    event: TriggerEvent,
    old_row: Option<&'a Row>,
    mut new_row: Option<&'a mut Row>,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        if !schema.has_triggers {
            return Ok(());
        }
        if ctx.trigger_depth >= MAX_TRIGGER_DEPTH {
            return Err(DbError::SemanticError(format!(
                "trigger recursion depth limit ({MAX_TRIGGER_DEPTH}) exceeded on '{}'",
                schema.name
            )));
        }
        for trig in ctx
            .catalog
            .list_triggers_for_dml(ctx.tenant.tenant_id, ctx.database, &schema.name, tx)
            .await?
            .iter()
            .filter(|t| t.timing == timing && t.event == event)
        {
            let stmts = parse_trigger_body_cached(&trig.body_sql)?;
            validate_trigger_statements(&stmts, timing, event)?;
            for mut stmt in stmts.iter().cloned() {
                if timing == TriggerTiming::Before
                    && let Statement::Set(ref s) = stmt
                    && let Some(nr) = new_row.as_deref_mut()
                {
                    match s {
                        Set::SingleAssignment {
                            variable, values, ..
                        } => apply_single_new_assignment(
                            schema,
                            variable,
                            values
                                .first()
                                .ok_or_else(|| DbError::SyntaxError("SET missing value".into()))?,
                            old_row,
                            nr,
                        )?,
                        Set::MultipleAssignments { assignments } => {
                            for a in assignments {
                                apply_single_new_assignment(
                                    schema, &a.name, &a.value, old_row, nr,
                                )?;
                            }
                        }
                        o => return Err(DbError::Unsupported(format!("trigger SET form: {o}"))),
                    }
                    continue;
                }
                substitute_new_old_refs(&mut stmt, schema, old_row, new_row.as_deref())?;
                let mut child_ctx = *ctx;
                child_ctx.trigger_depth += 1;
                execute_statement(&child_ctx, Some(tx), stmt, &[]).await?;
            }
        }
        Ok(())
    })
}
fn apply_single_new_assignment(
    schema: &TableSchema,
    var: &ObjectName,
    val_expr: &Expr,
    old_row: Option<&Row>,
    new_row: &mut Row,
) -> DbResult<()> {
    let parts: Vec<String> = var
        .0
        .iter()
        .map(|p| p.to_string().trim_matches('`').into())
        .collect();
    if parts.len() == 2 && parts[0].eq_ignore_ascii_case("OLD") {
        return Err(DbError::SemanticError(
            "cannot assign to OLD row in trigger".into(),
        ));
    }
    let col_name = if parts.len() == 2 && parts[0].eq_ignore_ascii_case("NEW") {
        parts[1].clone()
    } else {
        object_name_last(var)
    };
    let ci = schema
        .column_index(&col_name)
        .ok_or(DbError::ColumnNotFound(col_name))?;
    // BUG-133: Triggers must not mutate hidden implicit `_rowid` or generated columns.
    if schema.has_implicit_rowid && schema.columns[ci].name.eq_ignore_ascii_case("_rowid") {
        return Err(DbError::SemanticError(format!(
            "cannot modify implicit '_rowid' column in trigger on '{}'",
            schema.name
        )));
    }
    if schema.columns[ci].generated.is_some() {
        return Err(DbError::SemanticError(format!(
            "the value specified for generated column '{}' in table '{}' is not allowed",
            schema.columns[ci].name, schema.name
        )));
    }
    let (mut bindings, mut combined) = (Vec::new(), Vec::new());
    for (alias, opt_r) in [("new", Some(&*new_row)), ("old", old_row)] {
        if let Some(r) = opt_r {
            for (i, c) in schema.columns.iter().enumerate() {
                bindings.push(ColumnBinding {
                    table_alias: Some(alias.into()),
                    col_name: c.name.clone(),
                    index: combined.len(),
                    collation: c.collation,
                });
                combined.push(r.get(i).cloned().unwrap_or(Datum::Null));
            }
        }
    }
    new_row[ci] = cast_column(
        &eval_expr(val_expr, &combined, &RowScope { bindings })?,
        &schema.columns[ci],
    )?;
    Ok(())
}
fn substitute_new_old_refs(
    stmt: &mut Statement,
    schema: &TableSchema,
    old_row: Option<&Row>,
    new_row: Option<&Row>,
) -> DbResult<()> {
    match visit_expressions_mut(stmt, |e| {
        if let Expr::CompoundIdentifier(ids) = e
            && ids.len() == 2
        {
            let (p, col) = (&ids[0].value, &ids[1].value);
            if let Some((opt_r, tag, bad)) = p
                .eq_ignore_ascii_case("NEW")
                .then_some((new_row, "NEW", "DELETE"))
                .or_else(|| {
                    p.eq_ignore_ascii_case("OLD")
                        .then_some((old_row, "OLD", "INSERT"))
                })
            {
                let Some(r) = opt_r else {
                    return ControlFlow::Break(DbError::SemanticError(format!(
                        "{tag} row is not available in {bad} trigger"
                    )));
                };
                let Some(ci) = schema.column_index(col) else {
                    return ControlFlow::Break(DbError::ColumnNotFound(format!("{tag}.{col}")));
                };
                let (val, lit) = (
                    r.get(ci).unwrap_or(&Datum::Null),
                    datum_to_ast_expr(r.get(ci).unwrap_or(&Datum::Null)),
                );
                *e = if matches!(val, Datum::String(_)) {
                    wrap_column_collation(lit, schema.columns[ci].collation)
                } else {
                    lit
                };
            }
        }
        ControlFlow::Continue(())
    }) {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(()),
    }
}
