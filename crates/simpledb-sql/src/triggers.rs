use crate::expr::{self, RowScope, eval_expr as eval, wrap_column_collation as wcol};
use crate::{executor::ExecCtx, executor::execute_statement, row_io::table_scope};
use simpledb_catalog::{TableSchema, TriggerEvent, TriggerTiming};
use simpledb_common::{Datum as D, DbError as E, DbResult, Row};
use sqlparser::ast::{Expr::CompoundIdentifier as Ci, Set, Statement, Statement as S};
use std::{ops::ControlFlow::*, pin::Pin, sync::Arc, sync::OnceLock};
pub const MAX_TRIGGER_DEPTH: usize = if cfg!(debug_assertions) { 3 } else { 12 };
const MAX_CACHE_KEY_BYTES: usize = 8 << 10;
static CACHE: OnceLock<dashmap::DashMap<String, Arc<Vec<Statement>>>> = OnceLock::new();
macro_rules! sem { ($($t:tt)*) => { Err(E::SemanticError(format!($($t)*))) }; }
pub fn validate_trigger_statements(stmts: &[Statement], timing: TriggerTiming, event: TriggerEvent) -> DbResult<()> {
    let ok = timing == TriggerTiming::Before && event != TriggerEvent::Delete;
    let e = || E::SyntaxError("CREATE TRIGGER missing body statement(s)".into()); stmts.first().ok_or_else(e)?;
    stmts.iter().try_for_each(|s| match s {
        S::Set(_) if !ok => sem!("SET NEW.col is only allowed in BEFORE INSERT/UPDATE triggers"),
        S::Insert(_) | S::Update(_) | S::Delete(_) | S::Query(_) | S::Set(_) => Ok(()),
        o => Err(E::Unsupported(format!("statement not allowed inside trigger body: {o}"))),
    })
}
/// SEC-3: Statically verify at `CREATE TRIGGER` time that the creator holds required privileges
/// on all tables referenced by the trigger body (and blocks `__gidx_*` internal tables).
pub fn authorize_trigger_statements(ctx: &ExecCtx<'_>, eff_db: &str, stmts: &[Statement]) -> DbResult<()> {
    use simpledb_common::Privilege as P;
    use sqlparser::ast::{TableFactor, TableObject, visit_relations};
    let chk_rel = |n: &sqlparser::ast::ObjectName, priv_req: P| -> DbResult<()> {
        let (d, t) = crate::executor::resolve_db_and_table(eff_db, n)?;
        crate::dist_plan::check_not_internal_gidx(&t)?;
        ctx.tenant.check_privilege(&d, Some(&t), priv_req)
    };
    for s in stmts {
        match s {
            S::Set(_) => {}
            S::Insert(ins) => {
                if let TableObject::TableName(ref tn) = ins.table { chk_rel(tn, P::Insert)?; }
                if let Some(ref src) = ins.source
                    && let Break(err) = visit_relations(src.as_ref(), |n| match chk_rel(n, P::Select) { Err(e) => Break(e), Ok(()) => Continue(()) })
                {
                    return Err(err);
                }
            }
            S::Update(u) => {
                if let TableFactor::Table { ref name, .. } = u.table.relation { chk_rel(name, P::Update)?; }
                if let Break(err) = visit_relations(u, |n| match chk_rel(n, P::Select) { Err(e) => Break(e), Ok(()) => Continue(()) }) {
                    return Err(err);
                }
            }
            S::Delete(d) => {
                for ft in crate::dist_plan::delete_from(d) {
                    if let TableFactor::Table { ref name, .. } = ft.relation { chk_rel(name, P::Delete)?; }
                }
                if let Break(err) = visit_relations(d, |n| match chk_rel(n, P::Select) { Err(e) => Break(e), Ok(()) => Continue(()) }) {
                    return Err(err);
                }
            }
            S::Query(q) => {
                if let Break(err) = visit_relations(q.as_ref(), |n| match chk_rel(n, P::Select) { Err(e) => Break(e), Ok(()) => Continue(()) }) {
                    return Err(err);
                }
            }
            _ => {}
        }
    }
    Ok(())
}
pub fn fire_triggers<'a>(
    ctx: &'a ExecCtx<'a>, tx: &'a mut simpledb_txn::Transaction, schema: &'a TableSchema, timing: TriggerTiming,
    event: TriggerEvent, old_row: Option<&'a Row>, mut new_row: Option<&'a mut Row>,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        let (d, t, ok) = (MAX_TRIGGER_DEPTH, &schema.name, (timing, event)); match (schema.has_triggers, ctx.trigger_depth >= d) {
            (false, _) => return Ok(()), (_, true) => return sem!("trigger recursion depth limit ({d}) exceeded on '{t}'"), _ => {}
        }
        ctx.check_timeout()?; let c = CACHE.get_or_init(dashmap::DashMap::new);
        let (tid, db) = (ctx.tenant.tenant_id, ctx.database);
        let ts = ctx.catalog.list_triggers_for_dml(tid, db, t, tx).await?; for tr in ts.iter().filter(|x| (x.timing, x.event) == ok) {
            ctx.check_timeout()?;
            // SEC-3: Intersect invoker privileges with trigger definer's privilege snapshot
            // so a low-privileged trigger author can NEVER escalate privileges via a higher-privileged invoker.
            let eff_tenant = if tr.definer_role.is_some() || tr.definer_enforce_rbac || !tr.definer_grants.is_empty() {
                let mut def = simpledb_common::TenantContext::default_tenant();
                def.tenant_id = tid;
                def.tenant_slug = ctx.tenant.tenant_slug.clone();
                def.role = tr.definer_role.unwrap_or(simpledb_common::ApiKeyRole::ReadWrite);
                def.principal = format!("trigger_definer:{}", tr.name);
                def.enforce_rbac = tr.definer_enforce_rbac;
                def.grants = tr.definer_grants.clone();
                Some(ctx.tenant.with_privilege_ceiling(def))
            } else {
                None
            };
            let mut ch = *ctx;
            ch.trigger_depth += 1;
            if let Some(ref et) = eff_tenant {
                ch.tenant = et;
            }
            let stmts = if tr.body_sql.len() <= MAX_CACHE_KEY_BYTES && let Some(h) = c.get(&tr.body_sql)
            { h.value().clone() } else {
                let p = Arc::new(crate::parser::parse_mysql_sql(&tr.body_sql)?.statements);
                if tr.body_sql.len() <= MAX_CACHE_KEY_BYTES { if c.len() >= 4_096 { c.clear(); } c.insert(tr.body_sql.clone(), p.clone()); }
                p
            }; validate_trigger_statements(&stmts, timing, event)?; for mut stmt in stmts.iter().cloned() {
                ctx.check_timeout()?;
                if let (S::Set(s), Some(nr)) = (&stmt, new_row.as_deref_mut()) { apply_set(schema, s, old_row, nr)?; } else { sub_refs(&mut stmt, schema, [new_row.as_deref(), old_row])?; execute_statement(&ch, Some(tx), stmt, &[]).await?; }
            }
        }
        Ok(())
    })
}
fn apply_set(s: &TableSchema, set: &Set, old: Option<&Row>, new: &mut Row) -> DbResult<()> {
    use Set::*;
    let e = || E::SyntaxError("SET missing value".into()); for (v, val) in match set {
        SingleAssignment { variable: v, values: vs,.. } => vec![(v, vs.first().ok_or_else(e)?)],
        MultipleAssignments { assignments: a } => a.iter().map(|x| (&x.name, &x.value)).collect(),
        o => return Err(E::Unsupported(format!("trigger SET form: {o}"))),
    } {
        let p0 = v.0.first().map_or_else(String::new, ToString::to_string);
        if v.0.len() == 2 && p0.trim_matches('`').eq_ignore_ascii_case("OLD") { return sem!("cannot assign to OLD row in trigger"); }
        if v.0.len() > 2 || (v.0.len() == 2 && !p0.trim_matches('`').eq_ignore_ascii_case("NEW"))
        { return sem!("invalid trigger SET target '{v}'; only NEW.<column> can be assigned"); }
        let col = expr::object_name_last(v); let ci = s.column_index(&col).ok_or(E::ColumnNotFound(col))?;
        let (c, g) = (&s.columns[ci], "the value specified for generated column"); if s.has_implicit_rowid && c.name.eq_ignore_ascii_case("_rowid") {
            return sem!("cannot modify implicit '_rowid' column in trigger on '{}'", s.name);
        } else if c.generated.is_some() { return sem!("{g} '{}' in table '{}' is not allowed", c.name, s.name); }
        let (mut bs, mut vals) = (Vec::new(), Vec::new()); for (al, r) in [("new", Some(&*new)), ("old", old)] {
            let Some(r) = r else { continue }; let (mut b, off) = (table_scope(s, Some(al)).bindings, vals.len());
            vals.extend((0..b.len()).map(|i| r.get(i).cloned().unwrap_or(D::Null))); b.iter_mut().for_each(|x| x.index += off); bs.extend(b);
        }
        new[ci] = crate::row_io::cast_column(&eval(val, &vals, &RowScope { bindings: bs })?, c)?;
    }
    crate::row_io::populate_generated_columns(s, new)?; Ok(())
}
fn shadowed_trigger_refs(st: &Statement) -> (bool, bool) {
    use sqlparser::ast::{TableFactor, Visit, Visitor};
    struct ShadowVisitor { new: bool, old: bool }
    impl Visitor for ShadowVisitor {
        type Break = ();
        fn pre_visit_table_factor(&mut self, tf: &TableFactor) -> std::ops::ControlFlow<()> {
            let mut check = |name: &str| {
                if name.eq_ignore_ascii_case("new") { self.new = true; } else if name.eq_ignore_ascii_case("old") { self.old = true; }
            }; match tf {
                TableFactor::Table { name, alias, .. } => {
                    if let Some(a) = alias { check(&a.name.value); } else if let Some(last) = name.0.last() { check(last.to_string().trim_matches('`')); }
                }
                TableFactor::Derived { alias: Some(a), .. }
                | TableFactor::NestedJoin { alias: Some(a), .. } => { check(&a.name.value); }
                _ => {}
            }
            Continue(())
        }
    }
    let mut vis = ShadowVisitor { new: false, old: false }; let _ = st.visit(&mut vis); (vis.new, vis.old)
}
fn sub_refs(st: &mut Statement, s: &TableSchema, rows: [Option<&Row>; 2]) -> DbResult<()> {
    let (shadow_new, shadow_old) = shadowed_trigger_refs(st); let res = sqlparser::ast::visit_expressions_mut(st, |e| {
        let Ci(v) = e else { return Continue(()) }; let (i, t, bad, col) = match v.as_slice() {
            [p, c] if p.value.eq_ignore_ascii_case("NEW") && !shadow_new => (0, "NEW", "DELETE", &c.value),
            [p, c] if p.value.eq_ignore_ascii_case("OLD") && !shadow_old => (1, "OLD", "INSERT", &c.value), _ => return Continue(()),
        }; match (rows[i], s.column_index(col)) {
            (None, _) => Break(sem!("{t} row is not available in {bad} trigger")),
            (Some(_), None) => Break(Err(E::ColumnNotFound(format!("{t}.{col}")))), (Some(r), Some(ci)) => {
                let (v, c) = (r.get(ci).unwrap_or(&D::Null), s.columns[ci].collation);
                let (l, is) = (expr::datum_to_ast_expr(v), matches!(v, D::String(_) | D::Enum(_, _)));
                (*e = if is { wcol(l, c) } else { l }, Continue(())).1
            }
        }
    }); res.break_value().unwrap_or(Ok(()))
}
