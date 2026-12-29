use crate::expr::{self, RowScope, eval_expr as eval, fn_arg_exprs, wrap_column_collation as wcol};
use crate::{executor::ExecCtx, executor::execute_statement, row_io::table_scope};
use simpledb_catalog::{TableSchema, TriggerEvent, TriggerTiming};
use simpledb_common::{Datum as D, DbError as E, DbResult, Row, SqlWarning};
use sqlparser::ast::{
    Expr, Expr::CompoundIdentifier as Ci, Function, IfStatement, Set, Statement, Statement as S,
};
use std::{ops::ControlFlow::*, pin::Pin, sync::Arc, sync::OnceLock};

pub const MAX_TRIGGER_DEPTH: usize = if cfg!(debug_assertions) { 3 } else { 12 };
const MAX_CACHE_KEY_BYTES: usize = 8 << 10;
const TRIGGER_SIGNAL_FN: &str = "__trigger_signal";
static CACHE: OnceLock<dashmap::DashMap<String, Arc<Vec<Statement>>>> = OnceLock::new();

macro_rules! sem {
    ($($t:tt)*) => { Err(E::SemanticError(format!($($t)*))) };
}

/// Format a stored trigger body as a valid MySQL compound `BEGIN ...; END` block
/// so `SHOW TRIGGERS`, `SHOW CREATE TRIGGER`, and `INFORMATION_SCHEMA.TRIGGERS` always
/// emit syntactically valid SQL that restores cleanly via `mysqldump` / `mysql`.
pub fn format_trigger_body_compound(body_sql: &str) -> String {
    let mut inner = body_sql.trim();
    if inner.len() >= 5
        && inner[..5].eq_ignore_ascii_case("BEGIN")
        && inner.as_bytes().get(5).is_none_or(|b| b.is_ascii_whitespace())
    {
        let after_begin = inner[5..].trim();
        if after_begin.len() >= 3
            && after_begin[after_begin.len() - 3..].eq_ignore_ascii_case("END")
            && after_begin
                .as_bytes()
                .get(after_begin.len().saturating_sub(4))
                .is_none_or(|b| b.is_ascii_whitespace() || *b == b';')
        {
            inner = after_begin[..after_begin.len() - 3].trim();
        }
    }
    let inner = inner.trim_end_matches(';').trim_end();
    format!("BEGIN {inner}; END")
}

fn is_signal_call(f: &Function) -> bool {
    expr::object_name_last(&f.name).eq_ignore_ascii_case(TRIGGER_SIGNAL_FN)
}

fn validate_sqlstate(state: &str) -> DbResult<()> {
    let ok = state.len() == 5
        && state.bytes().all(|b| b.is_ascii_alphanumeric())
        && !state.starts_with("00");
    if !ok {
        return sem!("Bad SQLSTATE: '{state}'");
    }
    Ok(())
}

/// Skip a single-, double-, or backtick-quoted SQL token starting at `i`.
fn skip_quoted(s: &str, mut i: usize) -> usize {
    let b = s.as_bytes();
    let q = b[i];
    i += 1;
    while i < b.len() {
        let c = b[i];
        if c == b'\\' && q != b'`' {
            i = (i + 2).min(b.len());
        } else if c == q && b.get(i + 1) == Some(&q) {
            i += 2;
        } else if c == q {
            return i + 1;
        } else {
            i += 1;
        }
    }
    i
}

/// Read the next SQL word or single-character punctuation token skipping whitespace and comments.
fn next_sql_tok(s: &str, mut i: usize) -> Option<(usize, usize, u8)> {
    let b = s.as_bytes();
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'#'
            || (c == b'-'
                && b.get(i + 1) == Some(&b'-')
                && b.get(i + 2).is_none_or(|x| x.is_ascii_whitespace() || x.is_ascii_control()))
        {
            i = s[i..].find('\n').map_or(b.len(), |p| i + p + 1);
        } else if c == b'/' && b.get(i + 1) == Some(&b'*') {
            i = s[i + 2..].find("*/").map_or(b.len(), |p| i + 2 + p + 2);
        } else if matches!(c, b'\'' | b'"' | b'`') {
            let e = skip_quoted(s, i);
            return Some((i, e, b'q'));
        } else if c.is_ascii_alphanumeric() || c == b'_' {
            let mut e = i + 1;
            while e < b.len() && (b[e].is_ascii_alphanumeric() || b[e] == b'_') {
                e += 1;
            }
            return Some((i, e, b'w'));
        } else {
            return Some((i, i + 1, c));
        }
    }
    None
}

fn unquote_literal_str(raw: &str) -> Option<String> {
    let b = raw.as_bytes();
    if b.len() < 2 {
        return None;
    }
    let q = b[0];
    if !matches!(q, b'\'' | b'"') || b[b.len() - 1] != q {
        return None;
    }
    let qc = q as char;
    let mut out = String::with_capacity(raw.len());
    let mut cs = raw[1..raw.len() - 1].chars().peekable();
    while let Some(c) = cs.next() {
        if c == '\\' {
            if let Some(n) = cs.next() {
                out.push(match n {
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    '0' => '\0',
                    other => other,
                });
            }
        } else if c == qc && cs.peek() == Some(&qc) {
            cs.next();
            out.push(qc);
        } else {
            out.push(c);
        }
    }
    Some(out)
}

/// Scan a SIGNAL `SET item = <expr>` value expression up to `,`, `;`, or top-level `END`/`ELSE`/`ELSEIF`.
fn scan_signal_value_end(s: &str, start: usize) -> usize {
    let b = s.as_bytes();
    let mut i = start;
    let mut depth = 0i32;
    while i < b.len() {
        let Some((ts, te, kind)) = next_sql_tok(s, i) else {
            return b.len();
        };
        match kind {
            b'(' => {
                depth += 1;
                i = te;
            }
            b')' if depth > 0 => {
                depth -= 1;
                i = te;
            }
            b',' | b';' if depth == 0 => return ts,
            b'w' if depth == 0 => {
                let w = &s[ts..te];
                if w.eq_ignore_ascii_case("END")
                    || w.eq_ignore_ascii_case("ELSE")
                    || w.eq_ignore_ascii_case("ELSEIF")
                {
                    return ts;
                }
                i = te;
            }
            _ => i = te,
        }
    }
    b.len()
}

/// Rewrite MySQL `SIGNAL SQLSTATE [VALUE] '<5-char>' [SET MESSAGE_TEXT = <expr> [, ...]]`
/// statements inside trigger SQL into `CALL __trigger_signal('<state>', <msg_expr>)` so
/// `sqlparser` can parse the surrounding `CREATE TRIGGER` / `IF ... THEN ... END IF` blocks.
pub fn rewrite_trigger_signal_sql(sql: &str) -> DbResult<String> {
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copy_from = 0usize;
    let mut cur = 0usize;
    let mut prev_is_dot = false;

    while let Some((ts, te, kind)) = next_sql_tok(sql, cur) {
        if kind == b'w' && !prev_is_dot && sql[ts..te].eq_ignore_ascii_case("SIGNAL") {
            let Some((s2, e2, k2)) = next_sql_tok(sql, te) else {
                break;
            };
            if k2 == b'w' && sql[s2..e2].eq_ignore_ascii_case("SQLSTATE") {
                let Some((mut s3, mut e3, mut k3)) = next_sql_tok(sql, e2) else {
                    return Err(E::SyntaxError("SIGNAL SQLSTATE missing state literal".into()));
                };
                if k3 == b'w' && sql[s3..e3].eq_ignore_ascii_case("VALUE") {
                    let Some(nxt) = next_sql_tok(sql, e3) else {
                        return Err(E::SyntaxError("SIGNAL SQLSTATE VALUE missing state literal".into()));
                    };
                    (s3, e3, k3) = nxt;
                }
                if k3 != b'q' {
                    return Err(E::SyntaxError("SIGNAL SQLSTATE requires a 5-character string literal".into()));
                }
                let state = unquote_literal_str(&sql[s3..e3]).ok_or_else(|| {
                    E::SyntaxError("SIGNAL SQLSTATE requires a quoted 5-character literal".into())
                })?;
                validate_sqlstate(&state)?;

                let mut end_pos = e3;
                let mut msg_expr: Option<String> = None;
                let mut errno_expr: Option<String> = None;

                if let Some((ss, se, sk)) = next_sql_tok(sql, end_pos)
                    && sk == b'w'
                    && sql[ss..se].eq_ignore_ascii_case("SET")
                {
                    let mut p = se;
                    loop {
                        let Some((is, ie, ik)) = next_sql_tok(sql, p) else {
                            return Err(E::SyntaxError("SIGNAL SET missing condition item".into()));
                        };
                        if ik != b'w' {
                            return Err(E::SyntaxError(format!(
                                "invalid SIGNAL SET item '{}'",
                                &sql[is..ie]
                            )));
                        }
                        let item_name = sql[is..ie].to_ascii_uppercase();
                        let valid_item = matches!(
                            item_name.as_str(),
                            "MESSAGE_TEXT"
                                | "MYSQL_ERRNO"
                                | "CLASS_ORIGIN"
                                | "SUBCLASS_ORIGIN"
                                | "CONSTRAINT_CATALOG"
                                | "CONSTRAINT_SCHEMA"
                                | "CONSTRAINT_NAME"
                                | "CATALOG_NAME"
                                | "SCHEMA_NAME"
                                | "TABLE_NAME"
                                | "COLUMN_NAME"
                                | "CURSOR_NAME"
                        );
                        if !valid_item {
                            return Err(E::SyntaxError(format!(
                                "unknown SIGNAL condition information item '{item_name}'"
                            )));
                        }
                        let Some((_, eq_e, eq_k)) = next_sql_tok(sql, ie) else {
                            return Err(E::SyntaxError("SIGNAL SET missing '='".into()));
                        };
                        if eq_k != b'=' {
                            return Err(E::SyntaxError("SIGNAL SET expected '='".into()));
                        }
                        let val_end = scan_signal_value_end(sql, eq_e);
                        let val_sql = sql[eq_e..val_end].trim();
                        if val_sql.is_empty() {
                            return Err(E::SyntaxError(format!(
                                "SIGNAL SET {item_name} missing value"
                            )));
                        }
                        if item_name == "MESSAGE_TEXT" {
                            msg_expr = Some(val_sql.to_owned());
                        } else if item_name == "MYSQL_ERRNO" {
                            errno_expr = Some(val_sql.to_owned());
                        }
                        end_pos = val_end;
                        if let Some((_, ce, ck)) = next_sql_tok(sql, val_end)
                            && ck == b','
                        {
                            p = ce;
                            continue;
                        }
                        break;
                    }
                }

                out.push_str(&sql[copy_from..ts]);
                let esc_state = state.replace('\'', "''");
                match (msg_expr, errno_expr) {
                    (Some(m), Some(en)) => {
                        out.push_str(&format!("CALL {TRIGGER_SIGNAL_FN}('{esc_state}', ({m}), ({en}))"));
                    }
                    (Some(m), None) => {
                        out.push_str(&format!("CALL {TRIGGER_SIGNAL_FN}('{esc_state}', ({m}))"));
                    }
                    (None, Some(en)) => {
                        out.push_str(&format!("CALL {TRIGGER_SIGNAL_FN}('{esc_state}', NULL, ({en}))"));
                    }
                    (None, None) => {
                        out.push_str(&format!("CALL {TRIGGER_SIGNAL_FN}('{esc_state}', NULL)"));
                    }
                }
                copy_from = end_pos;
                cur = end_pos;
                prev_is_dot = false;
                continue;
            }
        }
        prev_is_dot = kind == b'.';
        cur = te;
    }

    out.push_str(&sql[copy_from..]);
    Ok(out)
}

fn validate_signal_call(f: &Function) -> DbResult<()> {
    let args = fn_arg_exprs(&f.args);
    if args.is_empty() || args.len() > 3 {
        return Err(E::SyntaxError("SIGNAL requires SQLSTATE and optional MESSAGE_TEXT/MYSQL_ERRNO".into()));
    }
    if let Ok(d) = eval(args[0], &[], &RowScope::default())
        && let Some(st) = d.as_str()
    {
        validate_sqlstate(st)?;
    }
    Ok(())
}

pub fn validate_trigger_statements(
    stmts: &[Statement],
    timing: TriggerTiming,
    event: TriggerEvent,
) -> DbResult<()> {
    let ok = timing == TriggerTiming::Before && event != TriggerEvent::Delete;
    let e = || E::SyntaxError("CREATE TRIGGER missing body statement(s)".into());
    stmts.first().ok_or_else(e)?;
    for s in stmts {
        match s {
            S::Set(_) if !ok => {
                return sem!("SET NEW.col is only allowed in BEFORE INSERT/UPDATE triggers");
            }
            S::Insert(_) | S::Update(_) | S::Delete(_) | S::Query(_) | S::Set(_) => {}
            S::If(if_stmt) => {
                if if_stmt.if_block.condition.is_none() {
                    return Err(E::SyntaxError("IF statement missing condition".into()));
                }
                validate_trigger_statements(if_stmt.if_block.statements(), timing, event)?;
                for eb in &if_stmt.elseif_blocks {
                    if eb.condition.is_none() {
                        return Err(E::SyntaxError("ELSEIF statement missing condition".into()));
                    }
                    validate_trigger_statements(eb.statements(), timing, event)?;
                }
                if let Some(else_blk) = &if_stmt.else_block {
                    validate_trigger_statements(else_blk.statements(), timing, event)?;
                }
            }
            S::Call(f) if is_signal_call(f) => validate_signal_call(f)?,
            o => {
                return Err(E::Unsupported(format!(
                    "statement not allowed inside trigger body: {o}"
                )));
            }
        }
    }
    Ok(())
}

/// SEC-3: Statically verify at `CREATE TRIGGER` time that the creator holds required privileges
/// on all tables referenced by the trigger body (and blocks `__gidx_*` internal tables).
pub fn authorize_trigger_statements(
    ctx: &ExecCtx<'_>,
    eff_db: &str,
    stmts: &[Statement],
) -> DbResult<()> {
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
            S::Call(f) if is_signal_call(f) => {}
            S::If(if_stmt) => {
                authorize_trigger_statements(ctx, eff_db, if_stmt.if_block.statements())?;
                for eb in &if_stmt.elseif_blocks {
                    authorize_trigger_statements(ctx, eff_db, eb.statements())?;
                }
                if let Some(else_blk) = &if_stmt.else_block {
                    authorize_trigger_statements(ctx, eff_db, else_blk.statements())?;
                }
            }
            S::Insert(ins) => {
                if let TableObject::TableName(ref tn) = ins.table {
                    chk_rel(tn, P::Insert)?;
                }
                if let Some(ref src) = ins.source
                    && let Break(err) = visit_relations(src.as_ref(), |n| match chk_rel(n, P::Select) {
                        Err(e) => Break(e),
                        Ok(()) => Continue(()),
                    })
                {
                    return Err(err);
                }
            }
            S::Update(u) => {
                if let TableFactor::Table { ref name, .. } = u.table.relation {
                    chk_rel(name, P::Update)?;
                }
                if let Break(err) = visit_relations(u, |n| match chk_rel(n, P::Select) {
                    Err(e) => Break(e),
                    Ok(()) => Continue(()),
                }) {
                    return Err(err);
                }
            }
            S::Delete(d) => {
                for ft in crate::dist_plan::delete_from(d) {
                    if let TableFactor::Table { ref name, .. } = ft.relation {
                        chk_rel(name, P::Delete)?;
                    }
                }
                if let Break(err) = visit_relations(d, |n| match chk_rel(n, P::Select) {
                    Err(e) => Break(e),
                    Ok(()) => Continue(()),
                }) {
                    return Err(err);
                }
            }
            S::Query(q) => {
                if let Break(err) = visit_relations(q.as_ref(), |n| match chk_rel(n, P::Select) {
                    Err(e) => Break(e),
                    Ok(()) => Continue(()),
                }) {
                    return Err(err);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub fn fire_triggers<'a>(
    ctx: &'a ExecCtx<'a>,
    tx: &'a mut simpledb_txn::Transaction,
    schema: &'a TableSchema,
    timing: TriggerTiming,
    event: TriggerEvent,
    old_row: Option<&'a Row>,
    mut new_row: Option<&'a mut Row>,
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'a>> {
    Box::pin(async move {
        let (d, t, ok) = (MAX_TRIGGER_DEPTH, &schema.name, (timing, event));
        match (schema.has_triggers, ctx.trigger_depth >= d) {
            (false, _) => return Ok(()),
            (_, true) => return sem!("trigger recursion depth limit ({d}) exceeded on '{t}'"),
            _ => {}
        }
        ctx.check_timeout()?;
        let c = CACHE.get_or_init(dashmap::DashMap::new);
        let (tid, db) = (ctx.tenant.tenant_id, ctx.database);
        let ts = ctx.catalog.list_triggers_for_dml(tid, db, t, tx).await?;
        for tr in ts.iter().filter(|x| (x.timing, x.event) == ok) {
            ctx.check_timeout()?;
            // SEC-3: Intersect invoker privileges with trigger definer's privilege snapshot
            // so a low-privileged trigger author can NEVER escalate privileges via a higher-privileged invoker.
            let eff_tenant = if tr.definer_role.is_some()
                || tr.definer_enforce_rbac
                || !tr.definer_grants.is_empty()
            {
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
            let stmts = if tr.body_sql.len() <= MAX_CACHE_KEY_BYTES
                && let Some(h) = c.get(&tr.body_sql)
            {
                h.value().clone()
            } else {
                let rewritten = rewrite_trigger_signal_sql(&tr.body_sql)?;
                let p = Arc::new(crate::parser::parse_mysql_sql(&rewritten)?.statements);
                if tr.body_sql.len() <= MAX_CACHE_KEY_BYTES {
                    if c.len() >= 4_096 {
                        c.clear();
                    }
                    c.insert(tr.body_sql.clone(), p.clone());
                }
                p
            };
            validate_trigger_statements(&stmts, timing, event)?;
            exec_trigger_stmts(ctx, &ch, tx, schema, old_row, new_row.as_deref_mut(), &stmts).await?;
        }
        Ok(())
    })
}

fn exec_trigger_stmts<'a, 'b>(
    ctx: &'b ExecCtx<'a>,
    ch: &'b ExecCtx<'b>,
    tx: &'b mut simpledb_txn::Transaction,
    schema: &'b TableSchema,
    old_row: Option<&'b Row>,
    mut new_row: Option<&'b mut Row>,
    stmts: &'b [Statement],
) -> Pin<Box<dyn Future<Output = DbResult<()>> + Send + 'b>> {
    Box::pin(async move {
        for stmt in stmts {
            ctx.check_timeout()?;
            match stmt {
                S::Set(s) => {
                    if let Some(nr) = new_row.as_deref_mut() {
                        apply_set(schema, s, old_row, nr)?;
                    } else {
                        return sem!("SET NEW.col is only allowed in BEFORE INSERT/UPDATE triggers");
                    }
                }
                S::If(if_stmt) => {
                    exec_trigger_if(ctx, ch, tx, schema, old_row, new_row.as_deref_mut(), if_stmt)
                        .await?;
                }
                S::Call(f) if is_signal_call(f) => {
                    exec_trigger_signal(schema, f, old_row, new_row.as_deref())?;
                }
                other => {
                    let mut cloned = other.clone();
                    sub_refs(&mut cloned, schema, [new_row.as_deref(), old_row])?;
                    execute_statement(ch, Some(tx), cloned, &[]).await?;
                }
            }
        }
        Ok(())
    })
}

async fn exec_trigger_if<'a, 'b>(
    ctx: &'b ExecCtx<'a>,
    ch: &'b ExecCtx<'b>,
    tx: &'b mut simpledb_txn::Transaction,
    schema: &'b TableSchema,
    old_row: Option<&'b Row>,
    new_row: Option<&'b mut Row>,
    if_stmt: &'b IfStatement,
) -> DbResult<()> {
    let cond = if_stmt
        .if_block
        .condition
        .as_ref()
        .ok_or_else(|| E::SyntaxError("IF statement missing condition".into()))?;
    if eval_trigger_expr(schema, cond, old_row, new_row.as_deref())?.as_bool() == Some(true) {
        return exec_trigger_stmts(
            ctx,
            ch,
            tx,
            schema,
            old_row,
            new_row,
            if_stmt.if_block.statements(),
        )
        .await;
    }
    for eb in &if_stmt.elseif_blocks {
        let econd = eb
            .condition
            .as_ref()
            .ok_or_else(|| E::SyntaxError("ELSEIF statement missing condition".into()))?;
        if eval_trigger_expr(schema, econd, old_row, new_row.as_deref())?.as_bool() == Some(true) {
            return exec_trigger_stmts(ctx, ch, tx, schema, old_row, new_row, eb.statements()).await;
        }
    }
    if let Some(else_blk) = &if_stmt.else_block {
        return exec_trigger_stmts(ctx, ch, tx, schema, old_row, new_row, else_blk.statements())
            .await;
    }
    Ok(())
}

fn exec_trigger_signal(
    schema: &TableSchema,
    f: &Function,
    old_row: Option<&Row>,
    new_row: Option<&Row>,
) -> DbResult<()> {
    let args = fn_arg_exprs(&f.args);
    let state_d = eval_trigger_expr(schema, args[0], old_row, new_row)?;
    let state = state_d
        .as_str()
        .ok_or_else(|| E::SyntaxError("SIGNAL SQLSTATE must evaluate to a string".into()))?;
    validate_sqlstate(state)?;

    let msg = if let Some(msg_e) = args.get(1) {
        let d = eval_trigger_expr(schema, msg_e, old_row, new_row)?;
        if d.is_null() {
            None
        } else {
            Some(d.to_string_lossy().unwrap_or_default())
        }
    } else {
        None
    };

    let custom_errno = if let Some(en_e) = args.get(2) {
        let d = eval_trigger_expr(schema, en_e, old_row, new_row)?;
        d.as_i64().and_then(|v| u16::try_from(v).ok())
    } else {
        None
    };

    if state.starts_with("01") {
        let code = custom_errno.unwrap_or(1642);
        let text = msg.unwrap_or_else(|| "Unhandled user-defined warning condition".into());
        crate::session::push_warning(SqlWarning::warning(code, text));
        return Ok(());
    }

    let (default_errno, default_msg) = if state.starts_with("02") {
        (1643u16, "Unhandled user-defined not found condition")
    } else {
        (1644u16, "Unhandled user-defined exception condition")
    };
    let errno = custom_errno.unwrap_or(default_errno);
    let message = msg.unwrap_or_else(|| default_msg.to_owned());
    Err(E::SqlSignal {
        errno,
        sql_state: state.into(),
        message: message.into_boxed_str(),
    })
}

fn eval_trigger_expr(
    s: &TableSchema,
    e: &Expr,
    old: Option<&Row>,
    new: Option<&Row>,
) -> DbResult<D> {
    // Validate NEW/OLD column references before evaluating so DELETE/INSERT triggers fail cleanly.
    let res = sqlparser::ast::visit_expressions(e, |sub| {
        let Ci(v) = sub else {
            return Continue(());
        };
        let (row_opt, label, bad_ev, col) = match v.as_slice() {
            [p, c] if p.value.eq_ignore_ascii_case("NEW") => (new, "NEW", "DELETE", &c.value),
            [p, c] if p.value.eq_ignore_ascii_case("OLD") => (old, "OLD", "INSERT", &c.value),
            _ => return Continue(()),
        };
        match (row_opt, s.column_index(col)) {
            (None, _) => Break(sem!("{label} row is not available in {bad_ev} trigger")),
            (Some(_), None) => Break(Err(E::ColumnNotFound(format!("{label}.{col}")))),
            (Some(_), Some(_)) => Continue(()),
        }
    });
    if let Some(err) = res.break_value() {
        return err;
    }

    let (mut bs, mut vals) = (Vec::new(), Vec::new());
    for (al, r) in [("new", new), ("old", old)] {
        let Some(r) = r else { continue };
        let (mut b, off) = (table_scope(s, Some(al)).bindings, vals.len());
        vals.extend((0..b.len()).map(|i| r.get(i).cloned().unwrap_or(D::Null)));
        b.iter_mut().for_each(|x| x.index += off);
        bs.extend(b);
    }
    eval(e, &vals, &RowScope { bindings: bs })
}

fn apply_set(s: &TableSchema, set: &Set, old: Option<&Row>, new: &mut Row) -> DbResult<()> {
    use Set::*;
    let e = || E::SyntaxError("SET missing value".into());
    for (v, val) in match set {
        SingleAssignment {
            variable: v,
            values: vs,
            ..
        } => vec![(v, vs.first().ok_or_else(e)?)],
        MultipleAssignments { assignments: a } => a.iter().map(|x| (&x.name, &x.value)).collect(),
        o => return Err(E::Unsupported(format!("trigger SET form: {o}"))),
    } {
        let p0 = v.0.first().map_or_else(String::new, ToString::to_string);
        if v.0.len() == 2 && p0.trim_matches('`').eq_ignore_ascii_case("OLD") {
            return sem!("cannot assign to OLD row in trigger");
        }
        if v.0.len() > 2 || (v.0.len() == 2 && !p0.trim_matches('`').eq_ignore_ascii_case("NEW")) {
            return sem!("invalid trigger SET target '{v}'; only NEW.<column> can be assigned");
        }
        let col = expr::object_name_last(v);
        let ci = s.column_index(&col).ok_or(E::ColumnNotFound(col))?;
        let (c, g) = (&s.columns[ci], "the value specified for generated column");
        if s.has_implicit_rowid && c.name.eq_ignore_ascii_case("_rowid") {
            return sem!("cannot modify implicit '_rowid' column in trigger on '{}'", s.name);
        } else if c.generated.is_some() {
            return sem!("{g} '{}' in table '{}' is not allowed", c.name, s.name);
        }
        let evaluated = eval_trigger_expr(s, val, old, Some(new))?;
        new[ci] = crate::row_io::cast_column(&evaluated, c)?;
    }
    crate::row_io::populate_generated_columns(s, new)?;
    Ok(())
}

fn shadowed_trigger_refs(st: &Statement) -> (bool, bool) {
    use sqlparser::ast::{TableFactor, Visit, Visitor};
    struct ShadowVisitor {
        new: bool,
        old: bool,
    }
    impl Visitor for ShadowVisitor {
        type Break = ();
        fn pre_visit_table_factor(&mut self, tf: &TableFactor) -> std::ops::ControlFlow<()> {
            let mut check = |name: &str| {
                if name.eq_ignore_ascii_case("new") {
                    self.new = true;
                } else if name.eq_ignore_ascii_case("old") {
                    self.old = true;
                }
            };
            match tf {
                TableFactor::Table { name, alias, .. } => {
                    if let Some(a) = alias {
                        check(&a.name.value);
                    } else if let Some(last) = name.0.last() {
                        check(last.to_string().trim_matches('`'));
                    }
                }
                TableFactor::Derived { alias: Some(a), .. }
                | TableFactor::NestedJoin { alias: Some(a), .. } => {
                    check(&a.name.value);
                }
                _ => {}
            }
            Continue(())
        }
    }
    let mut vis = ShadowVisitor {
        new: false,
        old: false,
    };
    let _ = st.visit(&mut vis);
    (vis.new, vis.old)
}

fn sub_refs(st: &mut Statement, s: &TableSchema, rows: [Option<&Row>; 2]) -> DbResult<()> {
    let (shadow_new, shadow_old) = shadowed_trigger_refs(st);
    let res = sqlparser::ast::visit_expressions_mut(st, |e| {
        let Ci(v) = e else { return Continue(()) };
        let (i, t, bad, col) = match v.as_slice() {
            [p, c] if p.value.eq_ignore_ascii_case("NEW") && !shadow_new => {
                (0, "NEW", "DELETE", &c.value)
            }
            [p, c] if p.value.eq_ignore_ascii_case("OLD") && !shadow_old => {
                (1, "OLD", "INSERT", &c.value)
            }
            _ => return Continue(()),
        };
        match (rows[i], s.column_index(col)) {
            (None, _) => Break(sem!("{t} row is not available in {bad} trigger")),
            (Some(_), None) => Break(Err(E::ColumnNotFound(format!("{t}.{col}")))),
            (Some(r), Some(ci)) => {
                let (v, c) = (r.get(ci).unwrap_or(&D::Null), s.columns[ci].collation);
                let (l, is) = (
                    expr::datum_to_ast_expr(v),
                    matches!(v, D::String(_) | D::Enum(_, _)),
                );
                (*e = if is { wcol(l, c) } else { l }, Continue(())).1
            }
        }
    });
    res.break_value().unwrap_or(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrite_signal_in_if_body_and_validate() {
        let body = "IF NEW.amount < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'negative amount'; ELSEIF NEW.amount = 0 THEN SET NEW.amount = 1; ELSE SIGNAL SQLSTATE VALUE '01000' SET MESSAGE_TEXT = 'ok', MYSQL_ERRNO = 1642; END IF";
        let rewritten = rewrite_trigger_signal_sql(body).unwrap();
        assert!(rewritten.contains("CALL __trigger_signal('45000', ('negative amount'))"));
        assert!(rewritten.contains("CALL __trigger_signal('01000', ('ok'), (1642))"));
        let parsed = crate::parser::parse_mysql_sql(&rewritten).unwrap();
        validate_trigger_statements(&parsed.statements, TriggerTiming::Before, TriggerEvent::Insert)
            .unwrap();
    }

    #[test]
    fn reject_invalid_signal_sqlstate() {
        assert!(rewrite_trigger_signal_sql("SIGNAL SQLSTATE '00000'").is_err());
        assert!(rewrite_trigger_signal_sql("SIGNAL SQLSTATE '450'").is_err());
    }
}
