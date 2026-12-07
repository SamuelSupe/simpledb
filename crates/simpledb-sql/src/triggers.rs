use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};

use dashmap::DashMap;
use simpledb_catalog::{TableSchema, TriggerEvent, TriggerTiming};
use simpledb_common::{Datum, DbError, DbResult, Row};
use simpledb_txn::Transaction;
use sqlparser::ast::{Expr, ObjectName, Set, Statement, visit_expressions_mut};

use crate::executor::{ExecCtx, execute_statement};
use crate::expr::{ColumnBinding, RowScope, datum_to_ast_expr, eval_expr, object_name_last};
use crate::parser::parse_mysql_sql;

pub const MAX_TRIGGER_DEPTH: usize = 16;
static TRIGGER_BODY_CACHE: OnceLock<DashMap<String, Arc<Vec<Statement>>>> = OnceLock::new();

fn parse_trigger_body_cached(body_sql: &str) -> DbResult<Arc<Vec<Statement>>> {
    let cache = TRIGGER_BODY_CACHE.get_or_init(DashMap::new);
    if let Some(hit) = cache.get(body_sql) { return Ok(hit.value().clone()); }
    let parsed = Arc::new(parse_mysql_sql(body_sql)?.statements);
    if cache.len() < 4_096 { cache.insert(body_sql.to_string(), parsed.clone()); }
    Ok(parsed)
}

pub async fn fire_triggers(ctx: &ExecCtx<'_>, tx: &mut Transaction, schema: &TableSchema, timing: TriggerTiming, event: TriggerEvent, old_row: Option<&Row>, mut new_row: Option<&mut Row>) -> DbResult<()> {
    if !schema.has_triggers { return Ok(()); }
    if ctx.trigger_depth >= MAX_TRIGGER_DEPTH { return Err(DbError::SemanticError(format!("trigger recursion depth limit ({MAX_TRIGGER_DEPTH}) exceeded on '{}'", schema.name))); }
    for trig in ctx.catalog.list_triggers_for_table_arc(ctx.tenant.tenant_id, ctx.database, &schema.name, Some(tx)).await?.iter() {
        if trig.timing != timing || trig.event != event { continue; }
        for mut stmt in parse_trigger_body_cached(&trig.body_sql)?.iter().cloned() {
            if timing == TriggerTiming::Before && let Statement::Set(ref set_stmt) = stmt && let Some(nr) = new_row.as_deref_mut() {
                apply_before_trigger_set(schema, set_stmt, old_row, nr)?;
                continue;
            }
            substitute_new_old_refs(&mut stmt, schema, old_row, new_row.as_deref())?;
            let mut child_ctx = *ctx; child_ctx.trigger_depth += 1;
            execute_statement(&child_ctx, Some(tx), stmt, &[]).await?;
        }
    }
    Ok(())
}

fn build_trigger_scope_and_row(schema: &TableSchema, old_row: Option<&Row>, new_row: Option<&Row>) -> (RowScope, Row) {
    let (mut bindings, mut row) = (Vec::new(), Vec::new());
    for (alias, opt_r) in [("new", new_row), ("old", old_row)] {
        if let Some(r) = opt_r {
            for (i, c) in schema.columns.iter().enumerate() {
                bindings.push(ColumnBinding { table_alias: Some(alias.into()), col_name: c.name.clone(), index: row.len(), collation: c.collation });
                row.push(r.get(i).cloned().unwrap_or(Datum::Null));
            }
        }
    }
    (RowScope { bindings }, row)
}

fn apply_single_new_assignment(schema: &TableSchema, var: &ObjectName, val_expr: &Expr, old_row: Option<&Row>, new_row: &mut Row) -> DbResult<()> {
    let parts: Vec<String> = var.0.iter().map(|p| p.to_string().trim_matches('`').to_string()).collect();
    if parts.len() == 2 && parts[0].eq_ignore_ascii_case("OLD") { return Err(DbError::SemanticError("cannot assign to OLD row in trigger".into())); }
    let col_name = if parts.len() == 2 && parts[0].eq_ignore_ascii_case("NEW") { parts[1].clone() } else { object_name_last(var) };
    let ci = schema.column_index(&col_name).ok_or_else(|| DbError::ColumnNotFound(col_name.clone()))?;
    let (scope, combined) = build_trigger_scope_and_row(schema, old_row, Some(new_row));
    new_row[ci] = eval_expr(val_expr, &combined, &scope)?.cast_to(&schema.columns[ci].data_type)?;
    Ok(())
}

fn apply_before_trigger_set(schema: &TableSchema, set_stmt: &Set, old_row: Option<&Row>, new_row: &mut Row) -> DbResult<()> {
    match set_stmt {
        Set::SingleAssignment { variable, values, .. } => apply_single_new_assignment(schema, variable, values.first().ok_or_else(|| DbError::SyntaxError("SET missing value".into()))?, old_row, new_row),
        Set::MultipleAssignments { assignments } => { for a in assignments { apply_single_new_assignment(schema, &a.name, &a.value, old_row, new_row)?; } Ok(()) }
        other => Err(DbError::Unsupported(format!("trigger SET form: {other}"))),
    }
}

fn substitute_new_old_refs(stmt: &mut Statement, schema: &TableSchema, old_row: Option<&Row>, new_row: Option<&Row>) -> DbResult<()> {
    match visit_expressions_mut(stmt, |e| {
        if let Expr::CompoundIdentifier(ids) = e && ids.len() == 2 {
            let (prefix, col) = (&ids[0].value, &ids[1].value);
            let target = if prefix.eq_ignore_ascii_case("NEW") { Some((new_row, "NEW", "DELETE")) } else if prefix.eq_ignore_ascii_case("OLD") { Some((old_row, "OLD", "INSERT")) } else { None };
            if let Some((opt_r, tag, bad_evt)) = target {
                let Some(r) = opt_r else { return ControlFlow::Break(DbError::SemanticError(format!("{tag} row is not available in {bad_evt} trigger"))); };
                let Some(ci) = schema.column_index(col) else { return ControlFlow::Break(DbError::ColumnNotFound(format!("{tag}.{col}"))); };
                *e = datum_to_ast_expr(r.get(ci).unwrap_or(&Datum::Null));
            }
        }
        ControlFlow::Continue(())
    }) { ControlFlow::Break(err) => Err(err), ControlFlow::Continue(()) => Ok(()) }
}
