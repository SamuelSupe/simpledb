//! Join planning (INLJ, CBO join ordering) and physical join execution.
use super::*;
use crate::expr::{datum_to_jsonb, get_compiled_json_path};

pub(super) fn pad_char_rows_if_needed(schema: &Schema, rows: &mut [Row]) {
    if rows.is_empty() || !crate::expr::pad_char_to_full_length() {
        return;
    }
    let char_cols: Vec<(usize, usize)> = schema
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| fixed_char_len(c).map(|n| (i, n)))
        .collect();
    if char_cols.is_empty() {
        return;
    }
    for r in rows {
        for &(ci, width) in &char_cols {
            if let Some(D::String(s)) = r.get_mut(ci) {
                let cur = s.chars().count();
                if cur < width {
                    s.extend(std::iter::repeat_n(' ', width - cur));
                }
            }
        }
    }
}
pub(super) fn is_correlated_factor(f: &Tf) -> bool {
    matches!(f, Tf::Derived { lateral: true, .. } | Tf::JsonTable { .. })
}
fn jt_col_names_and_types(cols: &[sqlparser::ast::JsonTableColumn], out: &mut Vec<(String, Dt)>) -> Res<()> {
    use sqlparser::ast::JsonTableColumn as Jtc;
    for c in cols {
        match c {
            Jtc::ForOrdinality(id) => out.push((ident_name(id), Dt::UnsignedBigInt)),
            Jtc::Named(nc) => out.push((ident_name(&nc.name), sql_type_to_data_type(&nc.r#type)?)),
            Jtc::Nested(nest) => jt_col_names_and_types(&nest.columns, out)?,
        }
    }
    Ok(())
}
pub(super) fn json_table_col_names(cols: &[sqlparser::ast::JsonTableColumn]) -> Vec<String> {
    use sqlparser::ast::JsonTableColumn as Jtc;
    let mut out = Vec::new();
    fn walk(cols: &[Jtc], out: &mut Vec<String>) {
        for c in cols {
            match c {
                Jtc::ForOrdinality(id) => out.push(ident_name(id)),
                Jtc::Named(nc) => out.push(ident_name(&nc.name)),
                Jtc::Nested(nest) => walk(&nest.columns, out),
            }
        }
    }
    walk(cols, &mut out);
    out
}
fn jt_path_str(vw: &sqlparser::ast::ValueWithSpan) -> Res<String> {
    match &vw.value {
        Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(s.clone()),
        other => Err(DbError::InvalidJson(format!("JSON_TABLE path must be a string literal, got {other}"))),
    }
}
const MAX_JSON_TABLE_DEPTH: usize = 64;
const MAX_JSON_TABLE_ITEMS: usize = 100_000;
const MAX_JSON_TABLE_ARRAY_BYTES: usize = 16 << 20;
const MAX_LATERAL_STATIC_COLS: usize = 16_384;

fn jt_estimate_json_bytes(v: &serde_json::Value, limit: usize) -> Res<usize> {
    fn walk(v: &serde_json::Value, acc: &mut usize, limit: usize, depth: usize) -> Res<()> {
        if depth > MAX_JSON_TABLE_DEPTH {
            return Err(DbError::QueryLimitExceeded(format!(
                "JSON_TABLE value exceeded maximum nesting depth ({MAX_JSON_TABLE_DEPTH})"
            )));
        }
        let add = match v {
            serde_json::Value::Null | serde_json::Value::Bool(_) => 8,
            serde_json::Value::Number(_) => 16,
            serde_json::Value::String(s) => s.len().saturating_add(4),
            serde_json::Value::Array(_) | serde_json::Value::Object(_) => 16,
        };
        *acc = acc.saturating_add(add);
        if *acc > limit {
            return Err(DbError::QueryLimitExceeded(format!(
                "JSON_TABLE JSON column value exceeds maximum size ({limit} bytes)"
            )));
        }
        match v {
            serde_json::Value::Array(a) => {
                for item in a {
                    walk(item, acc, limit, depth + 1)?;
                }
            }
            serde_json::Value::Object(m) => {
                for (k, val) in m {
                    *acc = acc.saturating_add(k.len().saturating_add(4));
                    if *acc > limit {
                        return Err(DbError::QueryLimitExceeded(format!(
                            "JSON_TABLE JSON column value exceeds maximum size ({limit} bytes)"
                        )));
                    }
                    walk(val, acc, limit, depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut acc = 0usize;
    walk(v, &mut acc, limit, 0)?;
    Ok(acc)
}

fn jt_extract_items<'a>(
    qos: &QueryQos,
    node: &'a serde_json::Value,
    jp: &simpledb_common::jsonb::JsonPath,
) -> Res<Vec<&'a serde_json::Value>> {
    use simpledb_common::jsonb::PathSegment as Ps;
    fn walk<'a>(
        qos: &QueryQos,
        cur: &'a serde_json::Value,
        segs: &[Ps],
        out: &mut Vec<&'a serde_json::Value>,
        depth: usize,
        steps: &mut usize,
    ) -> Res<()> {
        *steps = steps.saturating_add(1);
        if (*steps & 63) == 0 {
            qos.check_deadline()?;
        }
        if depth > MAX_JSON_TABLE_DEPTH {
            return Err(DbError::QueryLimitExceeded(format!(
                "JSON_TABLE path evaluation exceeded maximum nesting depth ({MAX_JSON_TABLE_DEPTH})"
            )));
        }
        let Some((seg, rest)) = segs.split_first() else {
            if out.len() >= MAX_JSON_TABLE_ITEMS {
                return Err(DbError::QueryLimitExceeded(format!(
                    "JSON_TABLE exceeded maximum extracted item limit ({MAX_JSON_TABLE_ITEMS})"
                )));
            }
            qos.try_alloc(std::mem::size_of::<&serde_json::Value>() as u64)?;
            out.push(cur);
            return Ok(());
        };
        match seg {
            Ps::Field(k) => {
                if let serde_json::Value::Object(m) = cur && let Some(v) = m.get(k) {
                    walk(qos, v, rest, out, depth + 1, steps)?;
                }
            }
            Ps::Index(i) => {
                if let serde_json::Value::Array(a) = cur {
                    if let Some(v) = a.get(*i) { walk(qos, v, rest, out, depth + 1, steps)?; }
                } else if *i == 0 {
                    walk(qos, cur, rest, out, depth + 1, steps)?;
                }
            }
            Ps::LastIndex(off) => {
                if let serde_json::Value::Array(a) = cur && !a.is_empty() && *off < a.len() {
                    walk(qos, &a[a.len() - 1 - *off], rest, out, depth + 1, steps)?;
                }
            }
            Ps::WildcardArray => {
                if let serde_json::Value::Array(a) = cur {
                    for v in a { walk(qos, v, rest, out, depth + 1, steps)?; }
                }
            }
            Ps::WildcardObject => {
                if let serde_json::Value::Object(m) = cur {
                    for v in m.values() { walk(qos, v, rest, out, depth + 1, steps)?; }
                }
            }
            Ps::DoubleStar => {
                walk(qos, cur, rest, out, depth + 1, steps)?;
                match cur {
                    serde_json::Value::Array(a) => for v in a { walk(qos, v, segs, out, depth + 1, steps)?; },
                    serde_json::Value::Object(m) => for v in m.values() { walk(qos, v, segs, out, depth + 1, steps)?; },
                    _ => {}
                }
            }
            Ps::Range(start, end) => {
                if let serde_json::Value::Array(a) = cur
                    && let Some(range) = simpledb_common::jsonb::IndexBound::resolve_range(*start, *end, a.len())
                {
                    for v in &a[range] { walk(qos, v, rest, out, depth + 1, steps)?; }
                }
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    let mut steps = 0usize;
    walk(qos, node, &jp.segments, &mut out, 0, &mut steps)?;
    Ok(out)
}
fn jt_check_str_len(s: &str, dt: &Dt) -> Res<()> {
    match dt {
        Dt::Varchar(Some(lim)) if s.chars().count() > *lim as usize => {
            Err(DbError::DataTooLong(format!("value exceeds VARCHAR({lim})")))
        }
        Dt::Binary(lim) if s.len() > *lim as usize => {
            Err(DbError::DataTooLong(format!("value exceeds BINARY({lim})")))
        }
        Dt::Varbinary(lim) if s.len() > *lim as usize => {
            Err(DbError::DataTooLong(format!("value exceeds VARBINARY({lim})")))
        }
        _ => Ok(()),
    }
}
fn jt_json_val_to_datum(v: &serde_json::Value, dt: &Dt) -> Res<D> {
    if matches!(dt, Dt::Json) {
        return Ok(D::Jsonb(Jsonb::try_from_serde_value(v)?));
    }
    match v {
        serde_json::Value::Null => Ok(D::Null),
        serde_json::Value::Bool(b) => D::Bool(*b).cast_to(dt),
        serde_json::Value::Number(n) => {
            let d = if let Some(i) = n.as_i64() {
                D::Int64(i)
            } else if let Some(u) = n.as_u64() {
                D::UInt64(u)
            } else {
                D::Float64(n.as_f64().unwrap_or(0.0))
            };
            d.cast_to(dt)
        }
        serde_json::Value::String(s) => {
            jt_check_str_len(s, dt)?;
            D::String(s.clone()).cast_to(dt)
        }
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            Err(DbError::TypeError(format!("cannot convert JSON object/array to {dt}")))
        }
    }
}
fn jt_apply_handler(
    h: Option<&sqlparser::ast::JsonTableColumnErrorHandling>,
    dt: &Dt,
    err: DbError,
) -> Res<D> {
    use sqlparser::ast::JsonTableColumnErrorHandling as Eh;
    match h.unwrap_or(&Eh::Null) {
        Eh::Null => Ok(D::Null),
        Eh::Error => Err(err),
        Eh::Default(vw) => {
            if matches!(dt, Dt::Json) {
                if let Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) = &vw.value {
                    let jv: serde_json::Value = serde_json::from_str(s).map_err(|e| {
                        DbError::InvalidJson(format!("invalid JSON DEFAULT in JSON_TABLE: {e}"))
                    })?;
                    return jt_json_val_to_datum(&jv, dt);
                }
                let dv = crate::expr::eval_value(&vw.value)?;
                return Ok(D::Jsonb(datum_to_jsonb(&dv)?));
            }
            let dv = crate::expr::eval_value(&vw.value)?;
            if let D::String(ref s) = dv {
                jt_check_str_len(s, dt)?;
            }
            dv.cast_to(dt)
        }
    }
}
fn jt_eval_columns(
    ctx: &Ctx<'_>,
    node: &serde_json::Value,
    ord: u64,
    cols: &[sqlparser::ast::JsonTableColumn],
) -> Res<Vec<Row>> {
    use sqlparser::ast::JsonTableColumn as Jtc;
    let mut widths: Vec<usize> = Vec::with_capacity(cols.len());
    for c in cols {
        let mut tmp = Vec::new();
        jt_col_names_and_types(std::slice::from_ref(c), &mut tmp)?;
        widths.push(tmp.len());
    }
    let total_w: usize = widths.iter().sum();
    let mut base_vals: Vec<Option<D>> = Vec::with_capacity(cols.len());
    let mut nested_indices: Vec<usize> = Vec::new();
    for (ci, c) in cols.iter().enumerate() {
        match c {
            Jtc::ForOrdinality(_) => base_vals.push(Some(D::UInt64(ord))),
            Jtc::Named(nc) => {
                let dt = sql_type_to_data_type(&nc.r#type)?;
                let jp = get_compiled_json_path(&jt_path_str(&nc.path)?)?;
                let matches = jt_extract_items(ctx.qos, node, &jp)?;
                let val = if nc.exists {
                    D::Int64(i64::from(!matches.is_empty())).cast_to(&dt)?
                } else if matches.is_empty() {
                    jt_apply_handler(
                        nc.on_empty.as_ref(),
                        &dt,
                        DbError::InvalidJson(format!("Missing value for JSON_TABLE column '{}'", nc.name)),
                    )?
                } else if matches.len() > 1 {
                    if matches!(dt, Dt::Json) {
                        let mut est_total = 0usize;
                        for (mi, &m) in matches.iter().enumerate() {
                            ctx.tick(mi)?;
                            let sz = jt_estimate_json_bytes(m, MAX_JSON_TABLE_ARRAY_BYTES.saturating_sub(est_total))?;
                            est_total = est_total.saturating_add(sz);
                            ctx.charge_mem(sz as u64)?;
                        }
                        let owned: Vec<serde_json::Value> = matches.into_iter().cloned().collect();
                        D::Jsonb(Jsonb::try_from_serde_value(&serde_json::Value::Array(owned))?)
                    } else {
                        jt_apply_handler(
                            nc.on_error.as_ref(),
                            &dt,
                            DbError::InvalidJson(format!("Multiple matches for JSON_TABLE column '{}'", nc.name)),
                        )?
                    }
                } else {
                    match jt_json_val_to_datum(matches[0], &dt) {
                        Ok(d) => d,
                        Err(e) => jt_apply_handler(nc.on_error.as_ref(), &dt, e)?,
                    }
                };
                base_vals.push(Some(val));
            }
            Jtc::Nested(_) => {
                base_vals.push(None);
                nested_indices.push(ci);
            }
        }
    }
    if nested_indices.is_empty() {
        let row: Row = base_vals.into_iter().map(|v| v.unwrap_or(D::Null)).collect();
        ctx.charge_row(&row)?;
        return Ok(vec![row]);
    }
    let build_row = |active_nested: Option<(usize, &[D])>| -> Row {
        let mut r = Vec::with_capacity(total_w);
        for (ci, w) in widths.iter().enumerate() {
            if let Some(ref d) = base_vals[ci] {
                r.push(d.clone());
            } else if let Some((ani, sub)) = active_nested && ani == ci {
                r.extend_from_slice(sub);
            } else {
                r.extend(std::iter::repeat_n(D::Null, *w));
            }
        }
        r
    };
    let mut out = Vec::new();
    for ni in nested_indices {
        let Jtc::Nested(nest) = &cols[ni] else { unreachable!() };
        let jp = get_compiled_json_path(&jt_path_str(&nest.path)?)?;
        let items = jt_extract_items(ctx.qos, node, &jp)?;
        for (idx, item) in items.iter().enumerate() {
            ctx.tick(idx)?;
            let sub_rows = jt_eval_columns(ctx, item, (idx + 1) as u64, &nest.columns)?;
            for sr in sub_rows {
                let combined = build_row(Some((ni, &sr)));
                ctx.charge_row(&combined)?;
                out.push(combined);
            }
        }
    }
    if out.is_empty() {
        let row = build_row(None);
        ctx.charge_row(&row)?;
        out.push(row);
    }
    Ok(out)
}
pub(super) fn eval_json_table_rows(
    ctx: &Ctx<'_>,
    doc_val: &D,
    json_path: &sqlparser::ast::ValueWithSpan,
    columns: &[sqlparser::ast::JsonTableColumn],
) -> Res<Vec<Row>> {
    if doc_val.is_null() {
        return Ok(Vec::new());
    }
    let jb = datum_to_jsonb(doc_val)?;
    let root = jb.as_ref().to_serde_value();
    let jp = get_compiled_json_path(&jt_path_str(json_path)?)?;
    let items = jt_extract_items(ctx.qos, &root, &jp)?;
    let mut out = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        ctx.tick(idx)?;
        out.extend(jt_eval_columns(ctx, item, (idx + 1) as u64, columns)?);
    }
    Ok(out)
}
fn json_table_scope_and_types(
    columns: &[sqlparser::ast::JsonTableColumn],
    alias: Option<&TableAlias>,
) -> Res<(Scope, Vec<Dt>)> {
    let mut nt = Vec::new();
    jt_col_names_and_types(columns, &mut nt)?;
    let ta = alias.map(|a| ident_name(&a.name));
    let conn_coll = crate::session::collation_connection();
    let mut bindings = Vec::with_capacity(nt.len());
    let mut types = Vec::with_capacity(nt.len());
    for (i, (nm, dt)) in nt.into_iter().enumerate() {
        let coll = match dt {
            Dt::Varchar(_) | Dt::Text => conn_coll,
            _ => Coll::Utf8mb4Bin,
        };
        bindings.push(col_bind(ta.clone(), nm, i, coll));
        types.push(dt);
    }
    Ok((Scope { bindings }, types))
}
fn infer_static_expr_dt(e: &E, sc: &Scope, types: &[Dt]) -> Dt {
    if let Some(ci) = try_resolve_col(e, sc)
        && let Some(dt) = types.get(ci)
    {
        return dt.clone();
    }
    match e {
        E::Nested(inner) | E::Collate { expr: inner, .. } => infer_static_expr_dt(inner, sc, types),
        E::Cast { data_type, .. } => sql_type_to_data_type(data_type).unwrap_or(Dt::Varchar(None)),
        E::Value(v) => match &v.value {
            Value::Number(n, _) => {
                if n.contains('.') || n.contains('e') || n.contains('E') {
                    Dt::Double
                } else {
                    Dt::BigInt
                }
            }
            Value::Boolean(_) => Dt::Boolean,
            _ => Dt::Varchar(None),
        },
        E::UnaryOp { op, expr } => match op {
            sqlparser::ast::UnaryOperator::Not => Dt::Boolean,
            _ => infer_static_expr_dt(expr, sc, types),
        },
        E::BinaryOp { left, op, right } => match op {
            Bo::Eq | Bo::NotEq | Bo::Lt | Bo::LtEq | Bo::Gt | Bo::GtEq | Bo::Spaceship | Bo::And | Bo::Or | Bo::Xor => {
                Dt::Boolean
            }
            Bo::Divide => Dt::Double,
            Bo::Plus | Bo::Minus | Bo::Multiply | Bo::Modulo => {
                let lt = infer_static_expr_dt(left, sc, types);
                let rt = infer_static_expr_dt(right, sc, types);
                if matches!(lt, Dt::Double | Dt::Float) || matches!(rt, Dt::Double | Dt::Float) {
                    Dt::Double
                } else if matches!(lt, Dt::Decimal { .. }) || matches!(rt, Dt::Decimal { .. }) {
                    Dt::Decimal { precision: 38, scale: 6 }
                } else {
                    Dt::BigInt
                }
            }
            _ => Dt::Varchar(None),
        },
        E::Function(f) => {
            let fn_name = object_name_last(&f.name).to_ascii_uppercase();
            match fn_name.as_str() {
                "COUNT" | "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" | "LENGTH" | "CHAR_LENGTH" => Dt::BigInt,
                "AVG" | "SUM" | "STD" | "STDDEV" | "VARIANCE" => Dt::Double,
                "MIN" | "MAX" | "COALESCE" | "IFNULL" | "ANY_VALUE" => fn_arg_exprs(&f.args)
                    .first()
                    .map_or(Dt::Varchar(None), |a| infer_static_expr_dt(a, sc, types)),
                _ => Dt::Varchar(None),
            }
        }
        _ => Dt::Varchar(None),
    }
}
fn derive_lateral_schema_static<'a>(
    ctx: Ctx<'a>,
    tx: OptTx<'a>,
    ctes: &'a CteMap,
    outer_scope: &'a Scope,
    outer_types: &'a [Dt],
    subquery: &'a Query,
    alias: Option<&'a TableAlias>,
) -> BoxFut<'a, Res<(Scope, Vec<Dt>)>> {
    Box::pin(async move {
        ctx.check_timeout()?;
        ctx.check_query_depth()?;
        let ca: Vec<String> = alias
            .as_ref()
            .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect())
            .unwrap_or_default();
        let al_name = alias.as_ref().map(|a| ident_name(&a.name));

        type LocalCteSchema = (Vec<String>, Vec<Coll>, Vec<Dt>);
        let mut local_ctes: HashMap<String, LocalCteSchema> = HashMap::new();
        if let Some(w) = &subquery.with {
            for cte in &w.cte_tables {
                ctx.check_timeout()?;
                let cn = lc(&ident_name(&cte.alias.name));
                let (cs, ct) = derive_lateral_schema_static(
                    ctx.deeper(),
                    tx,
                    ctes,
                    outer_scope,
                    outer_types,
                    &cte.query,
                    Some(&cte.alias),
                )
                .await?;
                ensure!(
                    ct.len() <= MAX_LATERAL_STATIC_COLS,
                    DbError::QueryLimitExceeded(format!(
                        "LATERAL schema derivation exceeded maximum column limit ({MAX_LATERAL_STATIC_COLS})"
                    ))
                );
                let names: Vec<String> = cs.bindings.iter().map(|b| b.col_name.clone()).collect();
                let colls: Vec<Coll> = cs.bindings.iter().map(|b| b.collation).collect();
                local_ctes.insert(cn, (names, colls, ct));
            }
        }

        let mut body = &*subquery.body;
        loop {
            match body {
                Se::Query(q) => body = &*q.body,
                Se::SetOperation { left, .. } => body = left,
                _ => break,
            }
        }

        let mut out_names: Vec<String> = Vec::new();
        let mut out_colls: Vec<Coll> = Vec::new();
        let mut out_types: Vec<Dt> = Vec::new();

        match body {
            Se::Select(sel) => {
                let mut inner_bindings: Vec<ColumnBinding> = Vec::new();
                let mut inner_types: Vec<Dt> = Vec::new();
                let factors = factors_recursive(&sel.from);
                for f in factors {
                    ctx.check_timeout()?;
                    let base_off = inner_types.len();
                    match f {
                        Tf::Table { name, alias: fal, .. } => {
                            let fal_name = fal.as_ref().map(|a| ident_name(&a.name));
                            if let Some(info_tbl) = is_info_schema_name(&ctx, name) {
                                ctx.priv_check("information_schema", Some(&info_tbl), P::Select)?;
                                if let Some(is_cols) = crate::info_schema::information_schema_columns(&info_tbl) {
                                    let ta = Some(fal_name.unwrap_or(info_tbl));
                                    for (i, (cname, dt, coll)) in is_cols.into_iter().enumerate() {
                                        inner_bindings.push(col_bind(ta.clone(), cname, base_off + i, coll));
                                        inner_types.push(dt);
                                    }
                                }
                                continue;
                            }
                            let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?;
                            if name.0.len() == 1 && let Some((ns, cs, ts)) = local_ctes.get(&lc(&tn)) {
                                ensure!(
                                    inner_types.len().saturating_add(ts.len()) <= MAX_LATERAL_STATIC_COLS,
                                    DbError::QueryLimitExceeded(format!(
                                        "LATERAL schema derivation exceeded maximum column limit ({MAX_LATERAL_STATIC_COLS})"
                                    ))
                                );
                                let ta = Some(fal_name.unwrap_or(tn));
                                for (i, nm) in ns.iter().enumerate() {
                                    inner_bindings.push(col_bind(
                                        ta.clone(),
                                        nm.clone(),
                                        base_off + i,
                                        cs.get(i).copied().unwrap_or(Coll::Utf8mb4Bin),
                                    ));
                                }
                                inner_types.extend(ts.iter().cloned());
                            } else if name.0.len() == 1 && let Some(entry) = ctes.get(&lc(&tn)) {
                                let (cols, colls, rows) = entry.as_ref();
                                ensure!(
                                    inner_types.len().saturating_add(cols.len()) <= MAX_LATERAL_STATIC_COLS,
                                    DbError::QueryLimitExceeded(format!(
                                        "LATERAL schema derivation exceeded maximum column limit ({MAX_LATERAL_STATIC_COLS})"
                                    ))
                                );
                                let sc = scope_from_cols(Some(fal_name.unwrap_or(tn)), cols, colls);
                                inner_bindings.extend(sc.bindings.into_iter().map(|mut b| {
                                    b.index += base_off;
                                    b
                                }));
                                inner_types.extend(infer_col_types_from_meta(cols, rows));
                            } else if ctx.view_depth == 0
                                && let Some(ts) = crate::session::get_temp_table_schema(&eff_db, &tn)
                            {
                                let sc = table_scope(&ts, fal_name.as_deref());
                                inner_bindings.extend(sc.bindings.into_iter().map(|mut b| {
                                    b.index += base_off;
                                    b
                                }));
                                inner_types.extend(table_col_types(&ts));
                            } else {
                                check_not_internal_gidx(&tn)?;
                                let is_virtual_dual = name.0.len() == 1 && eq_ci(&tn, "DUAL");
                                if !is_virtual_dual {
                                    ctx.priv_check(&eff_db, Some(&tn), P::Select)?;
                                }
                                if let Some(s) = ctx.table_arc_at(&eff_db, &tn, tx).await? {
                                    if is_virtual_dual {
                                        ctx.priv_check(&eff_db, Some(&s.name), P::Select)?;
                                    }
                                    let sc = table_scope(&s, fal_name.as_deref());
                                    inner_bindings.extend(sc.bindings.into_iter().map(|mut b| {
                                        b.index += base_off;
                                        b
                                    }));
                                    inner_types.extend(table_col_types(&s));
                                } else if let Some(view) = ctx.view_at(&eff_db, &tn, tx).await? {
                                    if is_virtual_dual {
                                        ctx.priv_check(&eff_db, Some(&view.name), P::Select)?;
                                    }
                                    ensure!(
                                        ctx.view_depth < MAX_VIEW_DEPTH,
                                        sem_err!("view recursion depth limit ({MAX_VIEW_DEPTH}) exceeded on '{tn}'")
                                    );
                                    let vq = parse_view_query_cached(&tn, &view.query_sql)?;
                                    let mut vctx = ctx.with_db(&eff_db);
                                    vctx.view_depth += 1;
                                    vctx.query_depth += 1;
                                    let empty_ctes = CteMap::new();
                                    let empty_scope = Scope::default();
                                    let (vs, vt) = derive_lateral_schema_static(
                                        vctx,
                                        tx,
                                        &empty_ctes,
                                        &empty_scope,
                                        &[],
                                        &vq,
                                        None,
                                    )
                                    .await?;
                                    ensure!(
                                        inner_types.len().saturating_add(vt.len()) <= MAX_LATERAL_STATIC_COLS,
                                        DbError::QueryLimitExceeded(format!(
                                            "LATERAL schema derivation exceeded maximum column limit ({MAX_LATERAL_STATIC_COLS})"
                                        ))
                                    );
                                    let ta = Some(fal_name.unwrap_or(tn));
                                    for (i, mut b) in vs.bindings.into_iter().enumerate() {
                                        if let Some(vc) = view.columns.get(i) {
                                            b.col_name = vc.clone();
                                        }
                                        b.table_alias = ta.clone();
                                        b.index = base_off + i;
                                        inner_bindings.push(b);
                                    }
                                    inner_types.extend(vt);
                                }
                            }
                        }
                        Tf::JsonTable { columns, alias: jal, .. } => {
                            let (js, jt) = json_table_scope_and_types(columns, jal.as_ref())?;
                            inner_bindings.extend(js.bindings.into_iter().map(|mut b| {
                                b.index += base_off;
                                b
                            }));
                            inner_types.extend(jt);
                        }
                        Tf::Derived { subquery: inner_sq, alias: dal, .. } => {
                            let (ds, dt) = derive_lateral_schema_static(
                                ctx.deeper(),
                                tx,
                                ctes,
                                outer_scope,
                                outer_types,
                                inner_sq,
                                dal.as_ref(),
                            )
                            .await?;
                            ensure!(
                                inner_types.len().saturating_add(dt.len()) <= MAX_LATERAL_STATIC_COLS,
                                DbError::QueryLimitExceeded(format!(
                                    "LATERAL schema derivation exceeded maximum column limit ({MAX_LATERAL_STATIC_COLS})"
                                ))
                            );
                            inner_bindings.extend(ds.bindings.into_iter().map(|mut b| {
                                b.index += base_off;
                                b
                            }));
                            inner_types.extend(dt);
                        }
                        _ => {}
                    }
                }
                let inner_scope = Scope { bindings: inner_bindings };
                let lookup_scope = combine_scopes(&inner_scope, outer_scope, inner_types.len());
                let mut lookup_types = inner_types.clone();
                lookup_types.extend_from_slice(outer_types);

                for item in &sel.projection {
                    match item {
                        Si::Wildcard(_) => {
                            for b in vis_binds(&inner_scope, None) {
                                let clean = b.col_name.strip_prefix('\0').unwrap_or(&b.col_name).to_owned();
                                out_names.push(clean);
                                out_colls.push(b.collation);
                                out_types.push(inner_types.get(b.index).cloned().unwrap_or(Dt::Varchar(None)));
                            }
                        }
                        Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _) => {
                            let q = object_name_last(o);
                            let mut matched = false;
                            for b in vis_binds(&inner_scope, Some(&q)) {
                                matched = true;
                                let clean = b.col_name.strip_prefix('\0').unwrap_or(&b.col_name).to_owned();
                                out_names.push(clean);
                                out_colls.push(b.collation);
                                out_types.push(inner_types.get(b.index).cloned().unwrap_or(Dt::Varchar(None)));
                            }
                            if !matched {
                                for b in vis_binds(outer_scope, Some(&q)) {
                                    let clean = b.col_name.strip_prefix('\0').unwrap_or(&b.col_name).to_owned();
                                    out_names.push(clean);
                                    out_colls.push(b.collation);
                                    out_types.push(outer_types.get(b.index).cloned().unwrap_or(Dt::Varchar(None)));
                                }
                            }
                        }
                        _ if select_item_expr(item).is_some() => {
                            let e = select_item_expr(item).unwrap();
                            let nm = select_item_name(item).unwrap();
                            let coll = expr_collation_info(e, &lookup_scope).0;
                            let dt = infer_static_expr_dt(e, &lookup_scope, &lookup_types);
                            out_names.push(nm);
                            out_colls.push(coll);
                            out_types.push(dt);
                        }
                        _ => {}
                    }
                }
            }
            Se::Values(v) => {
                let ncols = v.rows.first().map_or(0, |r| r.len());
                for i in 0..ncols {
                    out_names.push(format!("column_{i}"));
                    out_colls.push(Coll::Utf8mb4Bin);
                    let dt = v
                        .rows
                        .first()
                        .and_then(|r| r.get(i))
                        .map_or(Dt::Varchar(None), |e| infer_static_expr_dt(e, outer_scope, outer_types));
                    out_types.push(dt);
                }
            }
            _ => {}
        }

        ensure!(
            ca.is_empty() || ca.len() == out_names.len(),
            sem_err!("derived table alias column count ({}) != column count ({})", ca.len(), out_names.len())
        );
        for (dst, ac) in out_names.iter_mut().zip(&ca) {
            *dst = ac.clone();
        }
        let bindings = out_names
            .into_iter()
            .enumerate()
            .map(|(i, nm)| col_bind(al_name.clone(), nm, i, out_colls.get(i).copied().unwrap_or(Coll::Utf8mb4Bin)))
            .collect();
        Ok((Scope { bindings }, out_types))
    })
}
pub(super) fn factors_recursive(from: &[Twj]) -> Vec<&Tf> {
    fn push_twj<'a>(t: &'a Twj, out: &mut Vec<&'a Tf>) {
        push_tf(&t.relation, out);
        for j in &t.joins {
            push_tf(&j.relation, out);
        }
    }
    fn push_tf<'a>(f: &'a Tf, out: &mut Vec<&'a Tf>) {
        if let Tf::NestedJoin { table_with_joins, .. } = f {
            push_twj(table_with_joins, out);
        } else {
            out.push(f);
        }
    }
    let mut out = Vec::new();
    for t in from {
        push_twj(t, &mut out);
    }
    out
}
fn collect_query_inner_aliases(q: &Query, out: &mut StrSet) {
    if let Some(w) = &q.with {
        for c in &w.cte_tables {
            out.insert(lc(&ident_name(&c.alias.name)));
            collect_query_inner_aliases(&c.query, out);
        }
    }
    collect_set_expr_inner_aliases(&q.body, out);
}
fn collect_set_expr_inner_aliases(se: &Se, out: &mut StrSet) {
    match se {
        Se::Select(sel) => {
            for f in factors_recursive(&sel.from) {
                match f {
                    Tf::Table { name, alias, .. } => {
                        let nm = alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name));
                        out.insert(lc(&nm));
                    }
                    Tf::Derived { subquery, alias, .. } => {
                        if let Some(a) = alias { out.insert(lc(&ident_name(&a.name))); }
                        collect_query_inner_aliases(subquery, out);
                    }
                    Tf::JsonTable { alias: Some(a), .. } => {
                        out.insert(lc(&ident_name(&a.name)));
                    }
                    _ => {}
                }
            }
        }
        Se::Query(q) => collect_query_inner_aliases(q, out),
        Se::SetOperation { left, right, .. } => {
            collect_set_expr_inner_aliases(left, out);
            collect_set_expr_inner_aliases(right, out);
        }
        _ => {}
    }
}
fn subquery_needs_outer_star(se: &Se, inner_aliases: &StrSet) -> bool {
    match se {
        Se::Select(sel) => {
            for item in &sel.projection {
                match item {
                    Si::Wildcard(_) if sel.from.is_empty() => return true,
                    Si::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _)
                        if !inner_aliases.contains(&lc(&object_name_last(o))) =>
                    {
                        return true;
                    }
                    _ => {}
                }
            }
            false
        }
        Se::Query(q) => subquery_needs_outer_star(&q.body, inner_aliases),
        Se::SetOperation { left, right, .. } => {
            subquery_needs_outer_star(left, inner_aliases) || subquery_needs_outer_star(right, inner_aliases)
        }
        _ => false,
    }
}
/// Refine `(star, refs)` from `collect_select_ref_exprs` for queries with `LATERAL` / `JSON_TABLE`,
/// collecting exact outer-column references instead of disabling column/BLOB pruning via blind `star = true`.
/// Returns `(star, borrowed_refs, owned_extra_refs)` so callers can combine both into a single `&[&E]`.
pub(super) fn refine_select_ref_exprs<'a>(sel: &'a Select, prev: (bool, Vec<&'a E>)) -> (bool, Vec<&'a E>, Vec<E>) {
    let has_proj_star = sel
        .projection
        .iter()
        .any(|it| matches!(it, Si::Wildcard(_) | Si::QualifiedWildcard(..)));
    let mut has_corr = false;
    let mut has_nested_or_using = false;
    for t in &sel.from {
        if matches!(t.relation, Tf::NestedJoin { .. }) { has_nested_or_using = true; }
        if is_correlated_factor(&t.relation) { has_corr = true; }
        for j in &t.joins {
            if matches!(j.relation, Tf::NestedJoin { .. }) || join_using_cols(&j.join_operator).is_some() {
                has_nested_or_using = true;
            }
            if is_correlated_factor(&j.relation) { has_corr = true; }
        }
    }
    if !has_corr || has_proj_star || has_nested_or_using {
        return (prev.0, prev.1, Vec::new());
    }
    let mut refs = prev.1;
    let mut owned_refs = Vec::new();
    let mut star = false;
    for f in from_factors(&sel.from) {
        match f {
            Tf::JsonTable { json_expr, .. } => refs.push(json_expr),
            Tf::Derived { lateral: true, subquery, .. } => {
                let mut inner_aliases = StrSet::new();
                collect_query_inner_aliases(subquery, &mut inner_aliases);
                if subquery_needs_outer_star(&subquery.body, &inner_aliases) {
                    star = true;
                }
                let _ = visit_expressions(subquery.as_ref(), |sub| {
                    match sub {
                        E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                            if !inner_aliases.contains(&lc(&ids[ids.len() - 2].value)) {
                                owned_refs.push(sub.clone());
                            }
                        }
                        E::Identifier(_) => {
                            owned_refs.push(sub.clone());
                        }
                        _ => {}
                    }
                    Cf::<()>::Continue(())
                });
            }
            _ => {}
        }
    }
    (star, refs, owned_refs)
}
pub(super) async fn check_virtual_dual_constraints(
    ctx: &Ctx<'_>,
    tx: OptTx<'_>,
    ctes: &CteMap,
    sel: &Select,
) -> Res<()> {
    let factors = factors_recursive(&sel.from);
    let mut has_virtual_dual = false;
    for f in &factors {
        let Tf::Table { name, .. } = f else { continue };
        if name.0.len() != 1 { continue; }
        let tn = object_name_last(name);
        if !eq_ci(&tn, "DUAL") { continue; }
        if ctes.contains_key(&lc(&tn)) { continue; }
        if ctx.view_depth == 0 && crate::session::has_temp_table(ctx.database, &tn) { continue; }
        if ctx.table_arc_at(ctx.database, &tn, tx).await?.is_some() { continue; }
        if ctx.view_at(ctx.database, &tn, tx).await?.is_some() { continue; }
        has_virtual_dual = true;
        break;
    }
    if !has_virtual_dual {
        return Ok(());
    }
    let multi_or_join = sel.from.len() > 1
        || !sel.from[0].joins.is_empty()
        || matches!(sel.from[0].relation, Tf::NestedJoin { .. });
    if multi_or_join {
        return Err(DbError::SyntaxError(
            "You have an error in your SQL syntax; virtual table DUAL cannot be used in a JOIN or multi-table FROM clause".into(),
        ));
    }
    if sel
        .projection
        .iter()
        .any(|it| matches!(it, Si::Wildcard(_) | Si::QualifiedWildcard(..)))
    {
        return Err(DbError::SqlSignal {
            errno: 1096,
            sql_state: "HY000".into(),
            message: "No tables used".into(),
        });
    }
    Ok(())
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Jk { Inner, Left, Right, Full }
impl Jk {
    fns! {
        pub(super) fn preserves_left(self) -> bool { matches!(self, Self::Left | Self::Full) }
        pub(super) fn preserves_right(self) -> bool { matches!(self, Self::Right | Self::Full) }
    }
}
pub(super) fn join_kind_and_on(op: &Jo) -> (Option<Jk>, Option<&E>) {
    match op {
        Jo::Inner(Jc::On(e)) | Jo::Join(Jc::On(e)) | Jo::CrossJoin(Jc::On(e)) => { (Some(Jk::Inner), Some(e)) }
        Jo::Inner(Jc::None) | Jo::Join(Jc::None) | Jo::CrossJoin(Jc::None) => { (Some(Jk::Inner), None) }
        Jo::LeftOuter(Jc::On(e)) | Jo::Left(Jc::On(e)) => (Some(Jk::Left), Some(e)),
        Jo::RightOuter(Jc::On(e)) | Jo::Right(Jc::On(e)) => (Some(Jk::Right), Some(e)), Jo::FullOuter(Jc::On(e)) => (Some(Jk::Full), Some(e)),
        _ => (None, None),
    }
}
pub(super) fn join_using_cols(op: &Jo) -> Option<(Jk, &[ObjectName])> {
    match op {
        Jo::Inner(Jc::Using(cs)) | Jo::Join(Jc::Using(cs)) | Jo::CrossJoin(Jc::Using(cs)) => Some((Jk::Inner, cs)),
        Jo::LeftOuter(Jc::Using(cs)) | Jo::Left(Jc::Using(cs)) => Some((Jk::Left, cs)),
        Jo::RightOuter(Jc::Using(cs)) | Jo::Right(Jc::Using(cs)) => Some((Jk::Right, cs)),
        Jo::FullOuter(Jc::Using(cs)) => Some((Jk::Full, cs)),
        _ => None,
    }
}
/// Lift pure column-to-column equality predicates from `WHERE` into comma-join `ON` clauses so
/// `FROM a, b WHERE a.id = b.a_id` runs O(N+M) Hash Join / INLJ instead of O(N*M) Cartesian product.
pub(super) fn extract_comma_equi_on(l_scope: &Scope, r_scope: &Scope, conjuncts: &[&E]) -> Option<E> {
    let side_col = |e: &E, sc: &Scope| -> bool {
        match e {
            E::Identifier(id) => sc.resolve(None, &id.value).is_ok(),
            E::CompoundIdentifier(ids) if ids.len() == 2 => {
                sc.resolve(Some(&ids[0].value), &ids[1].value).is_ok()
            }
            _ => false,
        }
    };
    let mut acc: Option<E> = None;
    for &c in conjuncts {
        let E::BinaryOp { left, op: Bo::Eq, right } = c else { continue };
        let lr = side_col(left, l_scope) && !side_col(left, r_scope)
            && side_col(right, r_scope) && !side_col(right, l_scope);
        let rl = side_col(right, l_scope) && !side_col(right, r_scope)
            && side_col(left, r_scope) && !side_col(left, l_scope);
        if lr || rl {
            acc = Some(acc.map_or_else(|| c.clone(), |prev| and_expr(prev, c.clone())));
        }
    }
    acc
}
pub(super) type PendingJoin<'a> = (&'a Tf, Jk, Option<&'a E>);
fns! {
    pub(super) fn push_joins<'a>(pending: &mut Vec<PendingJoin<'a>>, joins: &'a [Join]) -> Res<()> {
        for j in joins {
            let (Some(k), on) = join_kind_and_on(&j.join_operator) else { return Err(unsup!("join type: {:?}", j.join_operator)); };
            pending.push((&j.relation, k, on));
        }
        Ok(())
    }
    // BUG-72 + R5-Q8: Allowlist strictly non-error-raising expressions for JOIN filter pushdown.
    pub(super) fn extract_pushed_join_filter(factor: &Tf, sel: Option<&E>, uniq: &StrSet) -> Option<E> {
        extract_pushed_join_filter_ex(factor, sel, uniq, None, None, None)
    }
    pub(super) fn extract_pushed_join_filter_ex(
        factor: &Tf,
        sel: Option<&E>,
        uniq: &StrSet,
        unique_cols: Option<&HashMap<String, String>>,
        using_cols: Option<&StrSet>,
        schema: Option<&Schema>,
    ) -> Option<E> {
        use sqlparser::ast::UnaryOperator as Uo;
        let (we, Tf::Table { name, alias, .. }) = (sel?, factor) else { return None; };
        let eff = lc(&alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name))); ret_if!(!uniq.contains(&eff) => None);
        let col_is_json = |e: &E| -> bool {
            let Some(sc) = schema else { return false; };
            let col_name = match e {
                E::CompoundIdentifier(ids) if ids.len() == 2 && eq_ci(&ids[0].value, &eff) => &ids[1].value,
                E::Identifier(id) if unique_cols.and_then(|m| m.get(&lc(&id.value))).is_some_and(|o| o == &eff) => &id.value,
                _ => return false,
            };
            sc.column_index(col_name).is_some_and(|ci| matches!(sc.columns[ci].data_type, Dt::Json))
        };
        let mut conjs = Vec::new(); collect_top_and_conjuncts(we, &mut conjs); conjs.into_iter().filter(|c| {
                ret_if!(expr_has_subquery(c) || !is_deterministic_expr(c) => false); let mut has_ref = false; visit_expressions(*c, |sub| match sub {
                    E::BinaryOp { op: Bo::And | Bo::Or | Bo::Eq | Bo::NotEq | Bo::Lt | Bo::LtEq | Bo::Gt | Bo::GtEq | Bo::Spaceship,.. }
                    | E::UnaryOp { op: Uo::Not, .. }
                    | E::IsNull(_) | E::IsNotNull(_)
                    | E::IsTrue(_) | E::IsNotTrue(_)
                    | E::IsFalse(_) | E::IsNotFalse(_)
                    | E::Between { .. } | E::In { target: InTarget::List(_), .. }
                    | E::Like { escape_char: None, .. } | E::ILike { escape_char: None, .. }
                    | E::Nested(_) | E::Collate { .. } | E::Value(_) => Cf::Continue(()),
                    E::TypedString { .. } if crate::planner::eval_const(sub).is_some() => Cf::Continue(()),
                    E::Function(f) if crate::expr::parse_in_set_call(sub).is_some() => {
                        let _ = f; Cf::Continue(())
                    }
                    E::Function(f) if object_name_last(&f.name).eq_ignore_ascii_case("JSON_EXTRACT") => {
                        let args = fn_arg_exprs(&f.args);
                        let valid_path = args.get(1).and_then(|p| crate::planner::eval_const(p))
                            .is_some_and(|d| matches!(d, D::String(s) if simpledb_common::jsonb::JsonPath::parse(&s).is_ok()));
                        if args.len() == 2 && col_is_json(args[0]) && valid_path { Cf::Continue(()) } else { Cf::Break(()) }
                    }
                    E::UnaryOp { op: Uo::Plus | Uo::Minus, expr } if matches!(expr.as_ref(), E::Value(_)) => { Cf::Continue(()) }
                    E::CompoundIdentifier(ids) if ids.len() == 2 && eq_ci(&ids[0].value, &eff) => { has_ref = true; Cf::Continue(()) }
                    E::Identifier(id) => {
                        let k = lc(&id.value);
                        if using_cols.is_some_and(|uc| uc.contains(&k))
                            || unique_cols.and_then(|m| m.get(&k)).is_some_and(|owner| owner == &eff)
                        {
                            has_ref = true; Cf::Continue(())
                        } else {
                            Cf::Break(())
                        }
                    }
                    _ => Cf::Break(()),
                }).is_continue() && has_ref
            }).cloned().reduce(and_expr)
    }
}
#[derive(Debug, Clone)]
pub(super) enum JoinIndexPlan { PkPoint(Vec<(usize, usize)>), PkPrefix(Vec<(usize, usize)>), SecondaryIndex(Idx, Vec<(usize, usize)>) }
impl JoinIndexPlan {
    pub(super) fn describe(&self, table: &str) -> String {
        match self {
            Self::PkPoint(_) => format!("PkLookupJoin({table})"), Self::PkPrefix(_) => format!("PkPrefixLookupJoin({table})"),
            Self::SecondaryIndex(i, _) => format!("IndexNestedLoopJoin({table} USING {})", i.name),
        }
    }
    pub(super) fn pairs(&self) -> &[(usize, usize)] { match self { Self::PkPoint(p) | Self::PkPrefix(p) | Self::SecondaryIndex(_, p) => p } }
    pub(super) fn is_unique(&self) -> bool {
        match self { Self::PkPoint(_) => true, Self::SecondaryIndex(i, p) => i.is_unique && p.len() == i.columns.len(), Self::PkPrefix(_) => false }
    }
}
fns! {
    pub(super) fn choose_inlj_from_eqs(rs: &Schema, eqs: &[JoinEq<'_>]) -> Option<JoinIndexPlan> {
        let mut eq_by_rcol = HashMap::new(); for &(ls, rside, col) in eqs {
            // BUG-32: Require exact collation equality when join collation is case-insensitive.
            if let (JoinKeySide::Col(li), JoinKeySide::Col(ri)) = (ls, rside)
                && let Some(rcol) = rs.columns.get(ri) && !matches!(rcol.data_type, Dt::Json | Dt::Blob)
                && (!col.normalizes_keys() || rcol.collation == col)
            { eq_by_rcol.entry(ri).or_insert(li); }
        }
        ret_if!(eq_by_rcol.is_empty() => None); let match_pfx = |cols: &[String]| -> Vec<(usize, usize)> {
            cols.iter().map_while(|cn| { rs.column_index(cn).and_then(|ri| Some((*eq_by_rcol.get(&ri)?, ri))) }).collect()
        }; let pk_pairs = if !rs.has_implicit_rowid && !rs.primary_key.is_empty() {
            let p = match_pfx(&rs.primary_key); ret_if!(p.len() == rs.primary_key.len() => Some(JoinIndexPlan::PkPoint(p))); p
        } else { Vec::new() };
        #[allow(clippy::type_complexity)] let mut best_sec: Option<(Idx, Vec<(usize, usize)>, (usize, usize))> = None;
        for idx in rs.indexes.iter().filter(|i| i.state == Is::Ready && i.visible && matches!(i.kind, Ik::BTree))
        {
            let pairs = match_pfx(&idx.columns); if !pairs.is_empty() && unique_btree_null_complete(rs, idx, pairs.len()) {
                let full_u = idx.is_unique && pairs.len() == idx.columns.len() && !idx.columns.is_empty();
                let score = (usize::from(full_u), pairs.len());
                if best_sec.as_ref().is_none_or(|b| score > b.2) { best_sec = Some((idx.clone(), pairs, score)); }
            }
        }
        if let Some((idx, pairs, (fu, sl))) = best_sec && (fu == 1 || sl > pk_pairs.len())
        { return Some(JoinIndexPlan::SecondaryIndex(idx, pairs)); }
        (!pk_pairs.is_empty()).then_some(JoinIndexPlan::PkPrefix(pk_pairs))
    }
    pub(super) fn choose_inlj(rs: &Schema, l: Side<'_>, r: Side<'_>, cs: &Scope, on: &E) -> Option<JoinIndexPlan> {
        let mut sp = (Vec::new(), Vec::new()); split_join_equi(on, (l, r), cs, &mut sp); choose_inlj_from_eqs(rs, &sp.0)
    }
}
items! {
    pub(super) struct CboNode<'a> {
        pub(super) factor: &'a Tf, pub(super) table_name: String, pub(super) schema: ArcSchema, pub(super) scope: Scope, pub(super) types: Vec<Dt>, pub(super) pushed_filter: Option<E>, pub(super) est_rows: u64,
    }
    pub(super) struct CboJoinStep(pub(super) usize, pub(super) Option<E>);
    pub(super) struct CboPlan<'a> { pub(super) nodes: Vec<CboNode<'a>>, pub(super) driving_idx: usize, pub(super) steps: Vec<CboJoinStep> }
}
pub(super) async fn estimate_filtered_rows_cbo(ctx: &Ctx<'_>, s: &Schema, filter: Option<&E>) -> u64 {
    let (stats, base) = table_stats_and_rows(ctx, s).await; match filter {
        Some(f) if !expr_has_subquery(f) => match stats {
            Some(ref st) => ((base as f64) * estimate_filter_selectivity(s, Some(st), None, f)).round().max(1.0) as u64,
            None => choose_access_path_cbo(s, None, Some(f), None, base, |_| false).est_rows,
        }, _ => base,
    }
}
items! { type CboIn<'a> = (&'a Tf, &'a [PendingJoin<'a>], Option<&'a E>, &'a StrSet, &'a StrSet); }
afns! {
    pub(super) async fn plan_cbo_joins<'a>(cx: &Ctx<'_>, tx: OptTx<'_>, i: CboIn<'a>) -> Res<Option<CboPlan<'a>>> {
        plan_cbo_joins_ex(cx, tx, i, false).await
    }
    pub(super) async fn plan_cbo_joins_ex<'a>(cx: &Ctx<'_>, tx: OptTx<'_>, i: CboIn<'a>, force_comma: bool) -> Res<Option<CboPlan<'a>>> {
        let (ctx, (first_rel, pending, sel, ual, ctes)) = (cx, i);
        ret_if!(pending.is_empty() || pending.len() > 6 || pending.iter().any(|(_, k, _)| *k != Jk::Inner)); let n = 1 + pending.len();
        let (mut raw_nodes, mut alias_map) = (Vec::with_capacity(n), HashMap::with_capacity(n));
        let mut col_owners: HashMap<String, Option<String>> = HashMap::new();
        for (idx, factor) in std::iter::once(first_rel).chain(pending.iter().map(|(r, _, _)| *r)).enumerate()
        {
            let Tf::Table { name, alias, index_directives, .. } = factor else { return Ok(None); };
            ret_if!(!index_directives.is_empty());
            ret_if!(is_info_schema_name(ctx, name).is_some());
            let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?; ret_if!(name.0.len() == 1 && (ctes.contains(&lc(&tn)) || eq_ci(&tn, "DUAL")));
            let al = alias.as_ref().map(|a| ident_name(&a.name)); let eff = lc(al.as_deref().unwrap_or(&tn));
            ret_if!(!ual.contains(&eff) || (ctx.view_depth == 0 && crate::session::has_temp_table(&eff_db, &tn)));
            ctx.priv_check(&eff_db, Some(&tn), P::Select)?;
            let Some(schema) = ctx.table_arc_at(&eff_db, &tn, tx).await? else { return Ok(None); };
            ensure!(schema.partition.is_none(), unsup!("partitioned table '{}' must be queried through a distributed Router", schema.name));
            for col in &schema.columns {
                if schema.has_implicit_rowid && col.name == "_rowid" { continue; }
                let ck = lc(&col.name);
                col_owners.entry(ck).and_modify(|v| *v = None).or_insert_with(|| Some(eff.clone()));
            }
            alias_map.insert(eff, idx);
            raw_nodes.push((factor, tn, schema, al));
        }
        let unique_cols: HashMap<String, String> = col_owners.into_iter().filter_map(|(k, v)| v.map(|o| (k, o))).collect();
        let mut nodes = Vec::with_capacity(n);
        for (factor, tn, schema, al) in raw_nodes {
            let pushed_filter = extract_pushed_join_filter_ex(factor, sel, ual, Some(&unique_cols), None, Some(&schema));
            let est_rows = estimate_filtered_rows_cbo(ctx, &schema, pushed_filter.as_ref()).await;
            let (scope, types) = (table_scope(&schema, al.as_deref()), table_col_types(&schema));
            nodes.push(CboNode { factor, table_name: tn, schema, scope, types, pushed_filter, est_rows });
        }
        let mut conjuncts = Vec::new(); for &(_, _, on_opt) in pending {
            let Some(on_e) = on_opt else { continue }; ret_if!(expr_has_subquery(on_e));
            let mut parts = Vec::new(); collect_top_and_conjuncts(on_e, &mut parts); for p in parts {
                let mut mask = 0u8; let ok = visit_expressions(p, |sub| match sub {
                    E::CompoundIdentifier(ids) => {
                        ret_if!(ids.len() != 2 => Cf::Break(())); let Some(&ti) = alias_map.get(&lc(&ids[0].value)) else { return Cf::Break(()) };
                        ret_if!(nodes[ti].schema.column_index(&ids[1].value).is_none() => Cf::Break(())); mask |= 1u8 << ti; Cf::Continue(())
                    }
                    E::Identifier(id) => {
                        let mut hits = nodes.iter().enumerate().filter(|(_, nd)| nd.schema.column_index(&id.value).is_some());
                        match (hits.next(), hits.next()) { (Some((ti, _)), None) => { mask |= 1u8 << ti; Cf::Continue(()) } _ => Cf::Break(()) }
                    }
                    _ => Cf::Continue(()),
                }).is_continue(); ret_if!(!ok); conjuncts.push((p.clone(), mask));
            }
        }
        // For comma joins, also lift non-subquery multi-table WHERE join predicates into CBO edges.
        if force_comma && let Some(we) = sel {
            let mut wparts = Vec::new();
            collect_top_and_conjuncts(we, &mut wparts);
            for p in wparts {
                if expr_has_subquery(p) { continue; }
                let mut mask = 0u8;
                let ok = visit_expressions(p, |sub| match sub {
                    E::CompoundIdentifier(ids) => {
                        if ids.len() != 2 { return Cf::Break(()); }
                        let Some(&ti) = alias_map.get(&lc(&ids[0].value)) else { return Cf::Break(()) };
                        if nodes[ti].schema.column_index(&ids[1].value).is_none() { return Cf::Break(()); }
                        mask |= 1u8 << ti; Cf::Continue(())
                    }
                    E::Identifier(id) => {
                        let mut hits = nodes.iter().enumerate().filter(|(_, nd)| nd.schema.column_index(&id.value).is_some());
                        match (hits.next(), hits.next()) { (Some((ti, _)), None) => { mask |= 1u8 << ti; Cf::Continue(()) } _ => Cf::Break(()) }
                    }
                    _ => Cf::Continue(()),
                }).is_continue();
                if ok && mask.count_ones() >= 2 {
                    conjuncts.push((p.clone(), mask));
                }
            }
        }
        let driving_idx = (0..nodes.len()).min_by_key(|&i| (nodes[i].est_rows, i)).unwrap();
        let (mut joined, mut used) = (1u8 << driving_idx, vec![false; conjuncts.len()]);
        let (mut cur_sc, mut cur_ty) = (nodes[driving_idx].scope.clone(), nodes[driving_idx].types.clone());
        let mut steps = Vec::with_capacity(nodes.len() - 1); for _ in 1..nodes.len() {
            #[allow(clippy::type_complexity)] let mut best: Option<(usize, Option<E>, Vec<usize>, (u8, u64, usize))> = None;
            for (cand, cn) in nodes.iter().enumerate() {
                cont_if!((joined & (1u8 << cand)) != 0);
                let (nm, mut step_on, mut newly, mut conn) = (joined | (1u8 << cand), None, Vec::new(), false);
                for (ci, (ce, cm)) in conjuncts.iter().enumerate() {
                    if !used[ci] && (*cm & !nm) == 0 {
                        conn |= (*cm & joined) != 0 && (*cm & (1u8 << cand)) != 0; newly.push(ci);
                        step_on = Some(step_on.map_or_else(|| ce.clone(), |acc| and_expr(acc, ce.clone())));
                    }
                }
                let cs = combine_scopes(&cur_sc, &cn.scope, cur_ty.len());
                let (tier, est) = if conn && let Some(ref oe) = step_on && let Some(jp) = choose_inlj(
                        &cn.schema, (&cur_ty, &cur_sc), (&cn.types, &cn.scope), &cs, oe,
                    ) {
                    match jp.is_unique() { true => (0u8, 1u64), false => (1u8, (cn.est_rows / 8).max(2)) }
                } else if conn { (2u8, cn.est_rows) } else { (3u8, 1_000_000 + cn.est_rows) }; let score = (tier, est, cand);
                if best.as_ref().is_none_or(|b| score < b.3) { best = Some((cand, step_on, newly, score)); }
            }
            let (chosen, step_on, newly, _) = best.unwrap(); newly.into_iter().for_each(|ci| used[ci] = true);
            joined |= 1u8 << chosen; cur_sc = combine_scopes(&cur_sc, &nodes[chosen].scope, cur_ty.len());
            cur_ty.extend(nodes[chosen].types.iter().cloned()); steps.push(CboJoinStep(chosen, step_on));
        }
        ret_if!(!force_comma && driving_idx == 0 && steps.iter().enumerate().all(|(i, st)| st.0 == i + 1)); Ok(Some(CboPlan { nodes, driving_idx, steps }))
    }
}
items! {
    pub(super) type OrderPushHint<'a> = (&'a [Obe], OptU, StrSet);
    pub(super) type JoinStep<'a> = (&'a Tf, Jk, Option<&'a E>, Option<&'a E>);
    pub(super) type FromHints<'a> = (OptU, OptU, Option<(&'a [Obe], OptU)>);
    pub(super) type TwjHints<'a> = (OptU, OptU, Option<OrderPushHint<'a>>);
    pub(super) type TwjIn<'a> = (&'a Twj, Option<&'a E>, bool, &'a StrSet, TwjHints<'a>);
    pub(super) type FactorIn<'a> = (&'a Tf, Option<&'a E>, OptU, Option<OrderPushHint<'a>>);
    pub(super) type FromOut = (Rel, bool, bool);
    #[derive(Clone, Copy)]
    pub(super) struct FromCtx<'a>(pub(super) &'a Ctx<'a>, pub(super) Option<&'a RowLock>, pub(super) Option<(bool, &'a [&'a E])>, pub(super) &'a CteMap);
}
impl<'a> FromCtx<'a> {
    #[inline(never)]
    fn load_r_fast_boxed<'b>(self, tx: OptMutTx<'b>, sp: JoinStep<'b>, l: &'b Rel) -> BoxFut<'b, Res<Option<Rel>>> where 'a: 'b {
        Box::pin(self.load_r_fast(tx, sp, l))
    }
    #[inline(never)]
    fn eval_twj_boxed<'b>(self, tx: OptMutTx<'b>, inp: TwjIn<'b>) -> BoxFut<'b, Res<FromOut>> where 'a: 'b {
        Box::pin(self.eval_twj(tx, inp))
    }
    #[inline(never)]
    pub(super) fn eval_from_boxed<'b>(self, tx: OptMutTx<'b>, sel: &'b Select, h: FromHints<'b>) -> BoxFut<'b, Res<FromOut>> where 'a: 'b {
        Box::pin(self.eval_from(tx, sel, h))
    }
    #[inline(never)]
    fn load_factor_boxed<'b>(self, tx: OptMutTx<'b>, inp: FactorIn<'b>) -> BoxFut<'b, Res<FromOut>> where 'a: 'b {
        Box::pin(self.load_factor(tx, inp))
    }
    #[inline(never)]
    fn load_info_schema_boxed<'b>(
        ctx: &'b Ctx<'b>,
        tx: OptTx<'b>,
        info_tbl: &'b str,
        alias_name: Option<&'b str>,
    ) -> BoxFut<'b, Res<Rel>> {
        Box::pin(load_information_schema_table(ctx, tx, info_tbl, alias_name))
    }
    #[inline(never)]
    fn scan_by_ap_boxed<'b>(
        so: ScanCtx<'b>,
        tx: OptMutTx<'b>,
        ap: &'b Ap,
        rev: bool,
    ) -> BoxFut<'b, Res<Vec<Row>>> {
        Box::pin(async move { so.by_ap(tx, ap, rev).await })
    }
    #[inline(never)]
    fn eval_mat_boxed<'b>(
        ctx: &'b Ctx<'b>,
        tx: OptTx<'b>,
        e: &'b E,
        r: &'b [D],
        s: &'b Scope,
        c: &'b CteMap,
    ) -> BoxFut<'b, Res<D>> {
        Box::pin(ctx.eval_mat(tx, e, r, s, c))
    }
    #[inline(never)]
    fn eval_extra_comma_joins_boxed<'b>(self, tx: OptMutTx<'b>, sel: &'b Select, ual: &'b StrSet, l: Rel) -> BoxFut<'b, Res<Rel>> where 'a: 'b {
        Box::pin(self.eval_extra_comma_joins(tx, sel, ual, l))
    }
    #[inline(never)]
    fn eval_twj_using_boxed<'b>(self, tx: OptMutTx<'b>, item: &'b Twj, sel: Option<&'b E>, ual: &'b StrSet, join_limit: OptU) -> BoxFut<'b, Res<FromOut>> where 'a: 'b {
        Box::pin(self.eval_twj_using(tx, item, sel, ual, join_limit))
    }
    #[inline(never)]
    fn eval_cbo_joins_boxed<'b>(
        self, tx: OptMutTx<'b>, target: (&'b Tf, &'b [PendingJoin<'b>], Option<&'b E>, &'b StrSet), final_jlim: OptU, force_comma: bool,
    ) -> BoxFut<'b, Res<Option<FromOut>>> where 'a: 'b {
        Box::pin(self.eval_cbo_joins(tx, target, final_jlim, force_comma))
    }
    #[inline(never)]
    fn eval_comma_cbo_boxed<'b>(self, tx: OptMutTx<'b>, sel: &'b Select, ual: &'b StrSet) -> BoxFut<'b, Res<Option<FromOut>>> where 'a: 'b {
        Box::pin(async move {
            let pending: Vec<PendingJoin<'_>> = sel.from.iter().skip(1).map(|f| (&f.relation, Jk::Inner, None)).collect();
            self.eval_cbo_joins(tx, (&sel.from[0].relation, &pending, sel.selection.as_ref(), ual), None, true).await
        })
    }
    afns! {
        async fn load_r_fast(self, tx: OptMutTx<'_>, sp: JoinStep<'_>, l: &Rel) -> Res<Option<Rel>> {
            let (rel, kind, on_expr, r_pushed) = sp; ret_if!(self.1.is_some() || !matches!(kind, Jk::Inner | Jk::Left));
            if let Tf::Table { index_directives, .. } = rel && !index_directives.is_empty() {
                return Ok(None);
            }
            let Some((rs, alias_name)) = self.0.base_table(tx.as_deref(), rel, self.3).await? else { return Ok(None); };
            let (l_rows, l_scope, l_types) = l; let (r_scope, r_types) = (table_scope(&rs, alias_name.as_deref()), table_col_types(&rs));
            ret_if!(l_rows.is_empty() => Ok(Some((Vec::new(), r_scope, r_types))));
            let Some(on_e) = on_expr.filter(|_| l_rows.len() <= INLJ_MAX_DRIVING_ROWS) else { return Ok(None); };
            if l_rows.len() > 256 {
                let (_, r_est) = table_stats_and_rows(self.0, &rs).await;
                ret_if!(r_est < (l_rows.len() as u64).saturating_mul(4));
            }
            ret_if!(r_pushed.is_some() && matches!(choose_access_path(&rs, r_pushed), Ap::PkPointGet { .. }));
            let cs = combine_scopes(l_scope, &r_scope, l_types.len());
            let Some(plan) = choose_inlj(&rs, (l_types, l_scope), (&r_types, &r_scope), &cs, on_e) else { return Ok(None); };
            let (mut seen, mut key_tuples) = (HashSet::with_capacity(l_rows.len()), Vec::with_capacity(l_rows.len())); 'lr: for lr in l_rows {
                let mut tup = Vec::with_capacity(plan.pairs().len()); for &(li, ri) in plan.pairs() {
                    let (lv, rcol) = (&lr[li], &rs.columns[ri]); if lv.is_null() { continue 'lr; }
                    let same = matches!(
                        (&rcol.data_type, lv), (
                            Dt::TinyInt | Dt::SmallInt | Dt::Int | Dt::BigInt
                                | Dt::Decimal { .. } | Dt::Float | Dt::Double,
                            D::Int64(_) | D::Decimal(_) | D::Float64(_)
                        ) | (Dt::Varchar(_) | Dt::Text, D::String(_)) | (Dt::Date, D::Date(_))
                            | (Dt::DateTime | Dt::Timestamp, D::Timestamp(_)) | (Dt::Boolean, D::Bool(_))
                    ); ret_if!(!same);
                    // BUG-73: collation-aware exact cast so PAD SPACE trailing spaces match VARCHAR(N).
                    let Some(c) = exact_eq_cast_for_collation(lv, &rcol.data_type, rcol.collation) else { continue 'lr; };
                    tup.push(normalize_datum_for_collation(&c, rcol.collation));
                }
                if seen.insert(tup.clone()) { key_tuples.push(tup); }
            }
            ret_if!(key_tuples.is_empty() => Ok(Some((Vec::new(), r_scope, r_types))));
            let needed = self.2.and_then(|(st, ex)| collect_referenced_col_ids(&rs, ex, st));
            let so = ScanCtx::new(self.0, &rs, (None, needed.as_ref(), &r_scope, r_pushed, None)); let mut out_rows = match plan {
                JoinIndexPlan::PkPoint(_) => { so.by_ap(tx, &Ap::PkMultiPointGet { pk_vals_list: key_tuples }, false).await? }
                JoinIndexPlan::SecondaryIndex(index, _) => { so.by_ap(tx, &Ap::IndexMultiPointScan { index, prefix_list: key_tuples }, false).await? }
                JoinIndexPlan::PkPrefix(_) => {
                    let pfx = self.0.row_pfx(rs.table_id); let ranges = key_tuples.iter()
                        .map(|t| prefixed_range_bounds(&pfx, t, &Rb::Unbounded, &Rb::Unbounded)).collect();
                    so.key_ranges(tx, (&pfx, ranges, None, false)).await?
                }
            };
            pad_char_rows_if_needed(&rs, &mut out_rows);
            Ok(Some((out_rows, r_scope, r_types)))
        }
        async fn exec_lateral_join(
            self,
            tx: OptMutTx<'_>,
            kind: Jk,
            l: Rel,
            factor: &Tf,
            on_expr: Option<&E>,
            lim: OptU,
        ) -> Res<Rel> {
            ensure!(
                matches!(kind, Jk::Inner | Jk::Left),
                sem_err!("LATERAL / JSON_TABLE is only supported with INNER, CROSS, comma, or LEFT JOIN")
            );
            let ctx = self.0;
            let (lrows, lscope, mut ltypes) = l;
            let lw = ltypes.len();
            let qe = QEnv(ctx, tx.as_deref(), self.3);
            match factor {
                Tf::JsonTable { json_expr, json_path, columns, alias } => {
                    let (rscope, rtypes) = json_table_scope_and_types(columns, alias.as_ref())?;
                    let rw = rtypes.len();
                    let out_scope = combine_scopes(&lscope, &rscope, lw);
                    let mut out_rows = Vec::new();
                    for (li, lr) in lrows.iter().enumerate() {
                        ctx.tick(li)?;
                        if lim.is_some_and(|m| out_rows.len() >= m) { break; }
                        let doc_val = ctx.eval_mat(tx.as_deref(), json_expr, lr, &lscope, self.3).await?;
                        let rrows = eval_json_table_rows(ctx, &doc_val, json_path, columns)?;
                        let mut matched = false;
                        for rr in rrows {
                            let mut combined = Vec::with_capacity(lw + rw);
                            combined.extend_from_slice(lr);
                            combined.extend(rr);
                            if let Some(oe) = on_expr && !eval_predicate(oe, &combined, &out_scope)? {
                                continue;
                            }
                            ctx.charge_row(&combined)?;
                            out_rows.push(combined);
                            matched = true;
                            if lim.is_some_and(|m| out_rows.len() >= m) { break; }
                        }
                        if !matched && kind.preserves_left() && !lim.is_some_and(|m| out_rows.len() >= m) {
                            let mut combined = Vec::with_capacity(lw + rw);
                            combined.extend_from_slice(lr);
                            combined.resize(lw + rw, D::Null);
                            ctx.charge_row(&combined)?;
                            out_rows.push(combined);
                        }
                    }
                    ltypes.extend(rtypes);
                    Ok((out_rows, out_scope, ltypes))
                }
                Tf::Derived { subquery, alias, .. } => {
                    ctx.check_query_depth()?;
                    let ca: Vec<String> = alias
                        .as_ref()
                        .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect())
                        .unwrap_or_default();
                    let al_name = alias.as_ref().map(|a| ident_name(&a.name));
                    let run_one = |outer_row: &[D]| {
                        let sq_orig = (**subquery).clone();
                        let outer_owned = outer_row.to_vec();
                        let lsc = &lscope;
                        let ca_ref = &ca;
                        let al_ref = &al_name;
                        async move {
                            let mut sq = sq_orig;
                            let (ec, ea, ecols) = (HashMap::new(), HashSet::new(), HashSet::new());
                            let bound_bytes = std::sync::atomic::AtomicUsize::new(0);
                            OuterBind(qe, &outer_owned, lsc, &bound_bytes).query(&mut sq, (&ec, &ea, &ecols)).await?;
                            let qout = Box::pin(qe.exec_ro(sq)).await?;
                            let (al, cl) = (ca_ref.len(), qout.out.columns.len());
                            ensure!(al == 0 || al == cl, sem_err!("derived table alias column count ({al}) != column count ({cl})"));
                            Ok::<Rel, DbError>(finish_sq_factor(qout, al_ref.clone(), ca_ref).0)
                        }
                    };
                    if lrows.is_empty() {
                        let (rscope, rtypes) = derive_lateral_schema_static(
                            ctx.deeper(),
                            tx.as_deref(),
                            self.3,
                            &lscope,
                            &ltypes,
                            subquery,
                            alias.as_ref(),
                        )
                        .await?;
                        let out_scope = combine_scopes(&lscope, &rscope, lw);
                        ltypes.extend(rtypes);
                        return Ok((Vec::new(), out_scope, ltypes));
                    }
                    let mut out_scope_opt: Option<Scope> = None;
                    let mut rtypes_opt: Option<Vec<Dt>> = None;
                    let mut out_rows = Vec::new();
                    for (li, lr) in lrows.iter().enumerate() {
                        ctx.tick(li)?;
                        if lim.is_some_and(|m| out_rows.len() >= m) { break; }
                        let (rrows, rscope, rtypes) = run_one(lr).await?;
                        let rw = rtypes.len();
                        let out_scope = out_scope_opt.get_or_insert_with(|| combine_scopes(&lscope, &rscope, lw));
                        if rtypes_opt.is_none() { rtypes_opt = Some(rtypes); }
                        let mut matched = false;
                        for rr in rrows {
                            let mut combined = Vec::with_capacity(lw + rw);
                            combined.extend_from_slice(lr);
                            combined.extend(rr);
                            if let Some(oe) = on_expr && !eval_predicate(oe, &combined, out_scope)? {
                                continue;
                            }
                            ctx.charge_row(&combined)?;
                            out_rows.push(combined);
                            matched = true;
                            if lim.is_some_and(|m| out_rows.len() >= m) { break; }
                        }
                        if !matched && kind.preserves_left() && !lim.is_some_and(|m| out_rows.len() >= m) {
                            let mut combined = Vec::with_capacity(lw + rw);
                            combined.extend_from_slice(lr);
                            combined.resize(lw + rw, D::Null);
                            ctx.charge_row(&combined)?;
                            out_rows.push(combined);
                        }
                    }
                    let out_scope = out_scope_opt.unwrap_or(lscope);
                    ltypes.extend(rtypes_opt.unwrap_or_default());
                    Ok((out_rows, out_scope, ltypes))
                }
                _ => unreachable!(),
            }
        }
        async fn join_step(self, mut t: OptMutTx<'_>, sp: JoinStep<'_>, lim: OptU, l: Rel) -> Res<Rel> {
            if is_correlated_factor(sp.0) {
                return Box::pin(self.exec_lateral_join(t, sp.1, l, sp.0, sp.2, lim)).await;
            }
            let r = match self.load_r_fast_boxed(t.as_deref_mut(), sp, &l).await? {
                Some(fast) => fast, None => { self.load_factor_boxed(t, (sp.0, sp.3, None, None)).await?.0 }
            }; exec_join(self.0, sp.1, l, r, sp.2, lim)
        }
        async fn eval_cbo_joins(
            self, mut tx: OptMutTx<'_>, (first_rel, pending, sel, ual): (&Tf, &[PendingJoin<'_>], Option<&E>, &StrSet), final_jlim: OptU, force_comma: bool,
        ) -> Res<Option<FromOut>> {
            let cte_keys: StrSet = self.3.keys().cloned().collect();
            let Some(cbo) = plan_cbo_joins_ex(self.0, tx.as_deref(), (first_rel, pending, sel, ual, &cte_keys), force_comma).await? else {
                return Ok(None);
            };
            let drv = &cbo.nodes[cbo.driving_idx];
            let mut l = self.load_factor_boxed(tx.as_deref_mut(), (drv.factor, drv.pushed_filter.as_ref(), None, None)).await?.0;
            let (mut offs, n_steps) = (vec![0usize; cbo.nodes.len()], cbo.steps.len());
            for (si, step) in cbo.steps.iter().enumerate() {
                let rn = &cbo.nodes[step.0];
                offs[step.0] = l.2.len();
                let step_lim = (si + 1 == n_steps).then_some(final_jlim).flatten();
                let spec = (rn.factor, Jk::Inner, step.1.as_ref(), rn.pushed_filter.as_ref());
                l = self.join_step(tx.as_deref_mut(), spec, step_lim, l).await?;
            }
            let (mut orig_b, mut orig_t, mut perm) = (Vec::new(), Vec::new(), Vec::new());
            for (ti, n) in cbo.nodes.iter().enumerate() {
                let (base, roff) = (orig_t.len(), offs[ti]);
                orig_b.extend(n.scope.bindings.iter().cloned().map(|mut b| { b.index += base; b }));
                perm.extend((0..n.types.len()).map(|c| roff + c));
                orig_t.extend(n.types.iter().cloned());
            }
            let remapped = l.0.into_iter().map(|mut r| { perm.iter().map(|&s| std::mem::replace(&mut r[s], D::Null)).collect() }).collect();
            Ok(Some(((remapped, Scope { bindings: orig_b }, orig_t), false, false)))
        }
        async fn eval_twj_using(self, mut tx: OptMutTx<'_>, item: &Twj, sel: Option<&E>, ual: &StrSet, join_limit: OptU) -> Res<FromOut> {
            let final_jlim = sel.is_none().then_some(join_limit).flatten();
            let last_right = item.joins.iter().rposition(|j| {
                join_using_cols(&j.join_operator).map(|(k, _)| k)
                    .or_else(|| join_kind_and_on(&j.join_operator).0)
                    .is_some_and(Jk::preserves_right)
            });
            let all_inner_using = item.joins.iter().all(|j| matches!(join_using_cols(&j.join_operator), Some((Jk::Inner, _))));
            let first_using_cols: Option<StrSet> = (last_right.is_none()).then(|| {
                item.joins.iter()
                    .filter_map(|j| join_using_cols(&j.join_operator))
                    .filter(|(k, _)| matches!(k, Jk::Inner | Jk::Left))
                    .flat_map(|(_, cs)| cs.iter().map(|c| lc(&object_name_last(c))))
                    .collect()
            });
            let first_pushed = (last_right.is_none()).then(|| {
                extract_pushed_join_filter_ex(&item.relation, sel, ual, None, first_using_cols.as_ref(), None)
            }).flatten();
            let (mut l, _, _) = self.load_factor_boxed(tx.as_deref_mut(), (&item.relation, first_pushed.as_ref(), None, None)).await?;
            let n = item.joins.len();
            for (ji, j) in item.joins.iter().enumerate() {
                let step_lim = (ji + 1 == n).then_some(final_jlim).flatten();
                if let Some((k, ucols)) = join_using_cols(&j.join_operator) {
                    let u_set: Option<StrSet> = (all_inner_using && !k.preserves_left() && last_right.is_none_or(|lr| lr <= ji))
                        .then(|| ucols.iter().map(|c| lc(&object_name_last(c))).collect());
                    let r_pushed = (!k.preserves_left() && last_right.is_none_or(|lr| lr <= ji))
                        .then(|| extract_pushed_join_filter_ex(&j.relation, sel, ual, None, u_set.as_ref(), None))
                        .flatten();
                    let r_eff = match &j.relation {
                        Tf::Table { name, alias, .. } => Some(alias.as_ref().map_or_else(|| object_name_last(name), |a| ident_name(&a.name))),
                        _ => None,
                    };
                    let synth_on = r_eff.and_then(|re| {
                        ucols.iter().map(|uc| {
                            let uname = object_name_last(uc);
                            let uid = Ident::new(uname.clone());
                            let l_bind = l.1.bindings.iter().find(|b| eq_ci(&b.col_name, &uname))?;
                            let l_expr = match &l_bind.table_alias {
                                Some(la) => E::CompoundIdentifier(vec![Ident::new(la.clone()), uid.clone()]),
                                None => E::Identifier(uid.clone()),
                            };
                            let r_expr = E::CompoundIdentifier(vec![Ident::new(re.clone()), uid]);
                            Some(E::BinaryOp { left: Box::new(l_expr), op: Bo::Eq, right: Box::new(r_expr) })
                        }).collect::<Option<Vec<_>>>()?.into_iter().reduce(and_expr)
                    });
                    let r = match self.load_r_fast_boxed(tx.as_deref_mut(), (&j.relation, k, synth_on.as_ref(), r_pushed.as_ref()), &l).await? {
                        Some(fast) => fast,
                        None => self.load_factor_boxed(tx.as_deref_mut(), (&j.relation, r_pushed.as_ref(), None, None)).await?.0,
                    };
                    l = exec_join_using(self.0, k, l, r, ucols, step_lim)?;
                } else {
                    let (Some(k), on_expr) = join_kind_and_on(&j.join_operator) else { return Err(unsup!("join type: {:?}", j.join_operator)); };
                    let r_pushed = (!k.preserves_left() && last_right.is_none_or(|lr| lr <= ji))
                        .then(|| extract_pushed_join_filter(&j.relation, sel, ual)).flatten();
                    l = self.join_step(tx.as_deref_mut(), (&j.relation, k, on_expr, r_pushed.as_ref()), step_lim, l).await?;
                }
            }
            Ok((l, false, false))
        }
        async fn eval_twj(self, mut tx: OptMutTx<'_>, inp: TwjIn<'_>) -> Res<FromOut> {
            let (item, sel, single, ual, (early_limit, join_limit, order_hint)) = inp;
            if item.joins.iter().any(|j| join_using_cols(&j.join_operator).is_some()) {
                return self.eval_twj_using_boxed(tx, item, sel, ual, join_limit).await;
            }
            let mut pending = Vec::new();
            push_joins(&mut pending, &item.joins)?; let final_jlim = sel.is_none().then_some(join_limit).flatten();
            if !single && self.1.is_none()
                && let Some(out) = self.eval_cbo_joins_boxed(tx.as_deref_mut(), (&item.relation, &pending, sel, ual), final_jlim, false).await?
            {
                return Ok(out);
            }
            let last_right = pending.iter().rposition(|(_, k, _)| k.preserves_right()); let first_pushed = (!single && last_right.is_none())
                .then(|| extract_pushed_join_filter(&item.relation, sel, ual)).flatten();
            let (flt, oh) = match single { true => (sel, order_hint), false => (first_pushed.as_ref(), None) };
            let (mut l, filter_applied, order_sat) = self.load_factor_boxed(tx.as_deref_mut(), (&item.relation, flt, early_limit, oh)).await?;
            let n_pending = pending.len(); for (j_idx, (rel, kind, on_expr)) in pending.into_iter().enumerate() {
                let r_pushed = (!kind.preserves_left() && last_right.is_none_or(|lr| lr <= j_idx))
                    .then(|| extract_pushed_join_filter(rel, sel, ual)).flatten();
                let step_lim = (j_idx + 1 == n_pending).then_some(final_jlim).flatten();
                l = self.join_step(tx.as_deref_mut(), (rel, kind, on_expr, r_pushed.as_ref()), step_lim, l).await?;
            }
            Ok((l, filter_applied && single, order_sat && single))
        }
        pub(super) async fn eval_from(self, mut tx: OptMutTx<'_>, sel: &Select, h: FromHints<'_>) -> Res<FromOut> {
            check_virtual_dual_constraints(self.0, tx.as_deref(), self.3, sel).await?;
            let refined_storage = self.2.map(|(st, ex)| refine_select_ref_exprs(sel, (st, ex.to_vec())));
            let combined_refs: Vec<&E> = match &refined_storage {
                Some((_, brefs, orefs)) => brefs.iter().copied().chain(orefs.iter()).collect(),
                None => Vec::new(),
            };
            let fc = match &refined_storage {
                Some((st, _, _)) => FromCtx(self.0, self.1, Some((*st, combined_refs.as_slice())), self.3),
                None => self,
            };
            let (early_lim, join_lim, order_hint) = h; let (first, single) = (&sel.from[0], sel.from.len() == 1 && sel.from[0].joins.is_empty());
            let ual = if !single { collect_unique_table_aliases_from(&sel.from) } else { Default::default() };
            if sel.from.len() > 1 && fc.1.is_none() && sel.from.iter().all(|f| f.joins.is_empty())
                && let Some(out) = fc.eval_comma_cbo_boxed(tx.as_deref_mut(), sel, &ual).await?
            {
                return Ok(out);
            }
            let oh = if single && let Some((oe, lim)) = order_hint {
                let mut ab = Vec::new(); if let Tf::Table { name, alias, .. } = &first.relation
                    && let Ok((db, tn)) = resolve_db_and_table(fc.0.database, name)
                    && let Ok(Some(s)) = fc.0.table_arc_at(&db, &tn, tx.as_deref()).await
                { ab = table_scope(&s, alias.as_ref().map(|a| ident_name(&a.name)).as_deref()).bindings; }
                Some((oe, lim, collect_shadowing_aliases(&sel.projection, &Scope { bindings: ab })))
            } else { None }; let (mut l, flt_app, osat) = fc.eval_twj_boxed(
                tx.as_deref_mut(), (first, sel.selection.as_ref(), single, &ual, (early_lim, join_lim, oh)),
            ).await?;
            if sel.from.len() > 1 {
                l = fc.eval_extra_comma_joins_boxed(tx, sel, &ual, l).await?;
            }
            Ok((l, flt_app && single, osat && single))
        }
        async fn eval_extra_comma_joins(self, mut tx: OptMutTx<'_>, sel: &Select, ual: &StrSet, mut l: Rel) -> Res<Rel> {
            let mut where_conjuncts = Vec::new();
            if let Some(we) = sel.selection.as_ref() {
                collect_top_and_conjuncts(we, &mut where_conjuncts);
                where_conjuncts.retain(|c| !expr_has_subquery(c));
            }
            for extra in sel.from.iter().skip(1) {
                if extra.joins.is_empty() && is_correlated_factor(&extra.relation) {
                    l = Box::pin(self.exec_lateral_join(tx.as_deref_mut(), Jk::Inner, l, &extra.relation, None, None)).await?;
                } else if extra.joins.is_empty() && self.1.is_none()
                    && let Some((rs, r_alias)) = self.0.base_table(tx.as_deref(), &extra.relation, self.3).await?
                {
                    let r_scope = table_scope(&rs, r_alias.as_deref());
                    let lifted_on = extract_comma_equi_on(&l.1, &r_scope, &where_conjuncts);
                    let r_pushed = extract_pushed_join_filter(&extra.relation, sel.selection.as_ref(), ual);
                    l = self.join_step(tx.as_deref_mut(), (&extra.relation, Jk::Inner, lifted_on.as_ref(), r_pushed.as_ref()), None, l).await?;
                } else {
                    let r = self.eval_twj_boxed(tx.as_deref_mut(), (extra, sel.selection.as_ref(), false, ual, (None, None, None))).await?.0;
                    let lifted_on = extract_comma_equi_on(&l.1, &r.1, &where_conjuncts);
                    l = exec_join(self.0, Jk::Inner, l, r, lifted_on.as_ref(), None)?;
                }
            }
            Ok(l)
        }
        async fn load_factor(self, mut tx: OptMutTx<'_>, inp: FactorIn<'_>) -> Res<FromOut> {
            let (factor, flt, early_lim, oh) = inp; let ctx = self.0; match factor {
                Tf::Table { name, alias, index_directives, .. } => {
                    let alias_name = alias.as_ref().map(|a| ident_name(&a.name)); if let Some(info_tbl) = is_info_schema_name(ctx, name) {
                        let rel = Self::load_info_schema_boxed(ctx, tx.as_deref(), &info_tbl, alias_name.as_deref()).await?;
                        return Ok((rel, false, false));
                    }
                    let (eff_db, tn) = resolve_db_and_table(ctx.database, name)?; if name.0.len() == 1 && let Some(entry) = self.3.get(&lc(&tn))
                    {
                        let (cols, colls, rows) = entry.as_ref();
                        // R6-Q1: Charge QoS memory and check deadline BEFORE cloning CTE rows.
                        for (i, r) in rows.iter().enumerate() { ctx.tick(i)?; ctx.charge_row(r)?; }
                        let sc = scope_from_cols(Some(alias_name.unwrap_or(tn)), cols, colls);
                        let types = infer_col_types_from_meta(cols, rows);
                        return Ok(((rows.clone(), sc, types), false, false));
                    }
                    // Persistent view definitions resolve their own base tables
                    // independently of the caller's temporary tables.
                    if ctx.view_depth == 0
                        && let Some((ts, mut trows)) = crate::session::get_temp_table_qos(&eff_db, &tn, ctx.qos, tx.as_deref())? {
                        let _ = crate::planner::parse_and_validate_index_hints(&ts, index_directives)?;
                        pad_char_rows_if_needed(&ts, &mut trows);
                        let (sc, types) = (table_scope(&ts, alias_name.as_deref()), table_col_types(&ts));
                        return Ok(((trows, sc, types), false, false));
                    }
                    let is_virtual_dual = name.0.len() == 1 && eq_ci(&tn, "DUAL");
                    if !is_virtual_dual {
                        ctx.priv_check(&eff_db, Some(&tn), P::Select)?;
                    }
                    let eff_lock = self.1.filter(|rl| rl.applies_to(&tn, alias_name.as_deref()));
                    let table_opt = if eff_lock.is_some() {
                        let t = match tx.as_deref_mut() {
                            Some(t) if !t.read_only => t,
                            Some(_) => return Err(DbError::ReadOnlyTx),
                            None => return Err(DbError::ReadOnly),
                        };
                        ctx.table_for_dml(&eff_db, &tn, t).await?
                    } else { ctx.table_arc_at(&eff_db, &tn, tx.as_deref()).await? }; if let Some(s) = table_opt {
                        ctx.priv_check(&eff_db, Some(&s.name), P::Select)?;
                        ensure!(s.partition.is_none(), unsup!("partitioned table '{}' must be queried through a distributed Router", s.name));
                        let eff_rel = alias_name.as_deref().unwrap_or(&s.name);
                        let hints = crate::planner::parse_and_validate_index_hints(&s, index_directives)?;
                        let (scope, types) = (table_scope(&s, alias_name.as_deref()), table_col_types(&s));
                        let needed = self.2.and_then(|(st, ex)| collect_referenced_col_ids(&s, ex, st));
                        let filter_applied = flt.is_some_and(|f| !expr_has_subquery(f));
                        let base_ap = cbo_ap_with_hints(ctx, &s, (Some(eff_rel), flt, needed.as_ref()), hints.as_ref()).await.path;
                        let (ap, rev, osat, eff_lim) = if let Some((oe, lim_cap, ref shadow)) = oh && (flt.is_none() || filter_applied)
                        {
                            let (ca, r, sat) = ordered_ap_with_hints(&s, &scope, base_ap, (Some(oe), shadow, lim_cap.is_some()), hints.as_ref());
                            (ca, r, sat, if sat { lim_cap } else { early_lim })
                        } else { (base_ap, false, false, early_lim) };
                        let so = ScanCtx::new(ctx, &s, (eff_lock, needed.as_ref(), &scope, flt, eff_lim));
                        let mut rows = Self::scan_by_ap_boxed(so, tx, &ap, rev).await?;
                        pad_char_rows_if_needed(&s, &mut rows);
                        return Ok(((rows, scope, types), filter_applied, osat));
                    }
                    if let Some(view) = ctx.view_at(&eff_db, &tn, tx.as_deref()).await? {
                        ctx.priv_check(&eff_db, Some(&view.name), P::Select)?;
                        ensure!(ctx.view_depth < MAX_VIEW_DEPTH, sem_err!("view recursion depth limit ({MAX_VIEW_DEPTH}) exceeded on '{tn}'"));
                        ctx.check_query_depth()?;
                        let vq = parse_view_query_cached(&tn, &view.query_sql)?; let (mut vctx, empty) = (ctx.with_db(&eff_db), CteMap::new());
                        vctx.view_depth += 1; let qout = QEnv(&vctx, tx.as_deref(), &empty).exec_ro_boxed((*vq).clone()).await?;
                        let (al, cl) = (view.columns.len(), qout.out.columns.len());
                        ensure!(al == 0 || al == cl, sem_err!("view '{}' column list count ({al}) != query column count ({cl})", view.name));
                        return Ok(finish_sq_factor(qout, Some(alias_name.unwrap_or(tn)), &view.columns));
                    }
                    // Virtual 1-row MySQL `DUAL` table (only when no real table/view/temp/CTE named `dual` exists).
                    if name.0.len() == 1 && eq_ci(&tn, "DUAL") {
                        return Ok(((vec![Vec::new()], Scope::default(), Vec::new()), false, false));
                    }
                    Err(DbError::TableNotFound(tn))
                }
                Tf::JsonTable { json_expr, json_path, columns, alias } => {
                    let (scope, types) = json_table_scope_and_types(columns, alias.as_ref())?;
                    let empty_sc = Scope::default();
                    let doc_val = Self::eval_mat_boxed(ctx, tx.as_deref(), json_expr, &[], &empty_sc, self.3).await?;
                    let rows = eval_json_table_rows(ctx, &doc_val, json_path, columns)?;
                    Ok(((rows, scope, types), false, false))
                }
                Tf::Derived { subquery, alias,.. } => {
                    // Cloning the remaining AST can exhaust the stack before exec_query checks the limit.
                    ctx.check_query_depth()?;
                    let qout = QEnv(ctx, tx.as_deref(), self.3).exec_ro_boxed((**subquery).clone()).await?; let ca: Vec<_> = alias.as_ref()
                        .map(|a| a.columns.iter().map(|c| ident_name(&c.name)).collect()).unwrap_or_default();
                    let (al, cl) = (ca.len(), qout.out.columns.len());
                    ensure!(al == 0 || al == cl, sem_err!("derived table alias column count ({al}) != column count ({cl})"));
                    Ok(finish_sq_factor(qout, alias.as_ref().map(|a| ident_name(&a.name)), &ca))
                }
                Tf::NestedJoin { table_with_joins, .. } => {
                    let ual = collect_unique_table_aliases_from(std::slice::from_ref(table_with_joins.as_ref()));
                    let (rel, _, _) = self.eval_twj_boxed(tx, (table_with_joins, None, false, &ual, (None, None, None))).await?;
                    Ok((rel, false, false))
                }
                other => Err(unsup!("FROM clause: {other}")),
            }
        }
    }
}
items! {
    #[derive(Clone, Copy)]
    pub(super) enum JoinKeySide<'a> { Col(usize), Expr(&'a E) }
    pub(super) type JoinEq<'a> = (JoinKeySide<'a>, JoinKeySide<'a>, Coll);
    pub(super) type SplitOut<'a> = (Vec<JoinEq<'a>>, Vec<&'a E>);
}
fns! {
    pub(super) fn expr_resolves_only_in(expr: &E, target: &Scope, cs: &Scope) -> bool {
        ret_if!(!is_deterministic_expr(expr) || expr_has_subquery(expr) => false); let mut has_ref = false; visit_expressions(expr, |sub| {
            let ok = match sub {
                E::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    let (t, c) = (&ids[ids.len() - 2].value, &ids[ids.len() - 1].value);
                    cs.resolve(Some(t), c).is_ok() && target.resolve(Some(t), c).is_ok()
                }
                E::Identifier(id) => { cs.resolve(None, &id.value).is_ok() && target.resolve(None, &id.value).is_ok() }
                _ => return Cf::Continue(()),
            }; if ok { has_ref = true; Cf::Continue(()) } else { Cf::Break(()) }
        }).is_continue() && has_ref
    }
    pub(super) fn split_join_equi<'a>(e: &'a E, lr: (Side<'_>, Side<'_>), cs: &Scope, out: &mut SplitOut<'a>) {
        let (l, r) = lr; match e {
            E::Nested(i) => split_join_equi(i, lr, cs, out),
            E::BinaryOp { left, op: Bo::And, right } => { split_join_equi(left, lr, cs, out); split_join_equi(right, lr, cs, out); }
            E::BinaryOp { left, op: Bo::Eq, right } => {
                let unres = |x: &E| match x {
                    E::Identifier(id) => cs.resolve(None, &id.value).is_err(), E::CompoundIdentifier(ids) if ids.len() >= 2 => cs
                        .resolve(Some(&ids[ids.len() - 2].value), &ids[ids.len() - 1].value).is_err(),
                    _ => false,
                }; if unres(left) || unres(right) { out.1.push(e); return; }
                let col = combine_collation_info(expr_collation_info(left, cs), expr_collation_info(right, cs)).0;
                if let Some((li, ri)) = try_resolve_col(left, l.1).zip(try_resolve_col(right, r.1))
                    .or_else(|| try_resolve_col(right, l.1).zip(try_resolve_col(left, r.1)))
                {
                    if l.0.get(li) != Some(&Dt::Json) && r.0.get(ri) != Some(&Dt::Json) {
                        out.0.push((JoinKeySide::Col(li), JoinKeySide::Col(ri), col)); return;
                    }
                } else if expr_resolves_only_in(left, l.1, cs) && expr_resolves_only_in(right, r.1, cs)
                {
                    out.0.push((JoinKeySide::Expr(left), JoinKeySide::Expr(right), col)); return;
                } else if expr_resolves_only_in(right, l.1, cs) && expr_resolves_only_in(left, r.1, cs)
                { out.0.push((JoinKeySide::Expr(right), JoinKeySide::Expr(left), col)); return; }
                out.1.push(e);
            }
            other => out.1.push(other),
        }
    }
}
pub(super) type JoinKey = Vec<EqKey>;
pub(super) type SideKeys = (Vec<Option<JoinKey>>, bool, bool, bool, bool);
pub(super) type KeyExtract<'a> = (&'a [Row], &'a [JoinEq<'a>], bool, &'a Scope, bool);
fns! {
    pub(super) fn cmp_join_key(a: &[EqKey], b: &[EqKey]) -> Ord {
        a.iter().zip(b).map(|(x, y)| x.cmp_key(y)).find(|&c| c != Ord::Equal).unwrap_or_else(|| a.len().cmp(&b.len()))
    }
    pub(super) fn extract_join_keys(ctx: &Ctx<'_>, k: KeyExtract<'_>) -> Res<Option<SideKeys>> {
        let (rows, eqs, is_left, scope, has_rest) = k;
        let (mut keys, mut has_bytes, mut has_str, mut has_temporal, mut has_num) = (Vec::with_capacity(rows.len()), false, false, false, false);
        for (ri, r) in rows.iter().enumerate() {
            ctx.tick(ri)?; let (mut kv, mut has_null, mut kb) = (Vec::with_capacity(eqs.len()), false, 0u64); for &(ls, rs, col) in eqs {
                let val_cow = match if is_left { ls } else { rs } {
                    JoinKeySide::Col(ci) => Cow::Borrowed(&r[ci]), JoinKeySide::Expr(e) => match eval_expr(e, r, scope) {
                        Ok(v) => Cow::Owned(v), Err(_) if has_rest || eqs.len() > 1 => return Ok(None), Err(e) => return Err(e),
                    },
                }; let v = val_cow.as_ref(); ret_if!(matches!(v, D::Jsonb(_))); has_bytes |= matches!(v, D::Bytes(_));
                has_str |= matches!(v, D::String(_) | D::Enum(_, _));
                has_temporal |= matches!(v, D::Date(_) | D::Timestamp(_) | D::Time(_));
                has_num |= matches!(v, D::Bool(_) | D::Int64(_) | D::UInt64(_) | D::Float64(_) | D::Decimal(_) | D::WideDecimal(_));
                if v.is_null() { has_null = true; break; }
                kb = kb.saturating_add(approx_row_bytes(std::slice::from_ref(v)));
                kv.push(EqKey::from_datum(v, col));
            }
            if !has_null { ctx.charge_mem(kb.saturating_add(32))?; }
            keys.push((!has_null).then_some(kv));
        }
        Ok(Some((keys, has_bytes, has_str, has_temporal, has_num)))
    }
}
items! {
    pub(super) type OutRm<'a> = (&'a mut Vec<Row>, &'a mut [bool]);
    pub(super) type SideSort = (Vec<Option<JoinKey>>, bool);
    pub(super) struct JoinCtx<'a> {
        ctx: &'a Ctx<'a>,
        kind: Jk,
        rows: (&'a [Row], &'a [Row]),
        widths: (usize, usize),
        preds: Vec<crate::collated_ops::PredStep>,
        scope: &'a Scope,
        lim: OptU,
        scratch: Row,
    }
}
impl<'a> JoinCtx<'a> {
    fn new(ctx: &'a Ctx<'a>, kind: Jk, rows: (&'a [Row], &'a [Row]), widths: (usize, usize), rest: &[&E], scope: &'a Scope, lim: OptU) -> Self {
        let preds = rest.iter().map(|e| crate::collated_ops::PredStep::compile(e, scope)).collect();
        Self { ctx, kind, rows, widths, preds, scope, lim, scratch: Vec::with_capacity(widths.0 + widths.1) }
    }
    fns! {
        fn hit_lim(&self, o: &[Row]) -> bool { self.lim.is_some_and(|l| o.len() >= l) }
        fn push_pair(&mut self, out: &mut Vec<Row>, lr: &[D], rr: &[D]) -> Res<bool> {
            self.scratch.clear();
            self.scratch.extend_from_slice(lr);
            self.scratch.extend_from_slice(rr);
            for p in &self.preds { ret_if!(!p.eval(&self.scratch, self.scope)? => Ok(false)); }
            self.ctx.charge_row(&self.scratch)?;
            out.push(self.scratch.clone());
            Ok(true)
        }
        fn push_pad(&self, out: &mut Vec<Row>, side: &[D], pad_right: bool) -> Res<()> {
            let mut c = Vec::with_capacity(self.widths.0 + self.widths.1); if pad_right {
                c.extend_from_slice(side); c.resize(self.widths.0 + self.widths.1, D::Null);
            } else { c.resize(self.widths.0, D::Null); c.extend_from_slice(side); }
            self.ctx.charge_row(&c)?; out.push(c); Ok(())
        }
        fn pad_iter(&self, out: &mut Vec<Row>, it: impl Iterator<Item = usize>, right: bool) -> Res<()> {
            let rs = if right { self.rows.0 } else { self.rows.1 };
            for i in it { ret_if!(self.hit_lim(out) => Ok(())); self.push_pad(out, &rs[i], right)?; }
            Ok(())
        }
        fn finish_right(&self, out: &mut Vec<Row>, rm: &[bool]) -> Res<()> {
            if self.kind.preserves_right() { self.pad_iter(out, (0..self.rows.1.len()).filter(|&i| !rm[i]), false)?; }
            Ok(())
        }
        fn probe(&mut self, or: OutRm<'_>, lr: &[D], c: impl Iterator<Item = (usize, usize)>) -> Res<bool> {
            let ((out, rm), mut lm) = (or, false); for (step, (ri, mslot)) in c.enumerate() {
                self.ctx.tick(step)?; if self.push_pair(out, lr, &self.rows.1[ri])? {
                    lm = true; if self.kind.preserves_right() { rm[mslot] = true; }
                    ret_if!(self.hit_lim(out) => Ok(true));
                }
            }
            if !lm && self.kind.preserves_left() { self.push_pad(out, lr, true)?; ret_if!(self.hit_lim(out) => Ok(true)); }
            Ok(false)
        }
        fn merge_join(&mut self, (lkeys, ls): SideSort, (rkeys, rs): SideSort) -> Res<Vec<Row>> {
            type SplitKeys = (Vec<(JoinKey, usize)>, Vec<usize>);
            let split_sort = |ks: Vec<Option<JoinKey>>, sorted: bool| -> Res<SplitKeys> {
                let (mut v, mut n) = (Vec::with_capacity(ks.len()), Vec::new());
                for (i, k) in ks.into_iter().enumerate() {
                    self.ctx.tick(i)?;
                    match k { Some(k) => v.push((k, i)), None => n.push(i) }
                }
                if !sorted || !v.is_sorted_by(|a, b| cmp_join_key(&a.0, &b.0) != Ord::Greater) {
                    v.sort_by(|a, b| cmp_join_key(&a.0, &b.0));
                }
                self.ctx.qos.check_deadline()?;
                Ok((v, n))
            };
            let run_end = |v: &[(JoinKey, usize)], i: usize| -> Res<usize> {
                let mut e = i + 1;
                while e < v.len() && cmp_join_key(&v[e].0, &v[i].0) == Ord::Equal {
                    if (e & 1023) == 0 { self.ctx.qos.check_deadline()?; }
                    e += 1;
                }
                Ok(e)
            };
            let ((lv, ln), (rv, rn)) = (split_sort(lkeys, ls)?, split_sort(rkeys, rs)?);
            self.ctx.charge_mem(((lv.len() + rv.len()) as u64) * 48)?; let (mut out, mut li, mut ri, mut steps) = (Vec::new(), 0usize, 0usize, 0usize);
            while li < lv.len() && ri < rv.len() {
                ret_if!(self.hit_lim(&out) => Ok(out)); steps += 1; self.ctx.tick(steps)?; match cmp_join_key(&lv[li].0, &rv[ri].0) {
                    Ord::Less => { if self.kind.preserves_left() { self.push_pad(&mut out, &self.rows.0[lv[li].1], true)?; } li += 1; }
                    Ord::Greater => { if self.kind.preserves_right() { self.push_pad(&mut out, &self.rows.1[rv[ri].1], false)?; } ri += 1; }
                    Ord::Equal => {
                        let (l_end, r_end) = (run_end(&lv, li)?, run_end(&rv, ri)?);
                        let mut rm = vec![false; usize::from(self.kind.preserves_right()) * (r_end - ri)]; for lp in li..l_end {
                            let cands = (0..r_end - ri).map(|o| (rv[ri + o].1, o));
                            ret_if!(self.probe((&mut out, &mut rm), &self.rows.0[lv[lp].1], cands)? => Ok(out));
                        }
                        let unm = rm.iter().enumerate().filter_map(|(o, &m)| (!m).then_some(rv[ri + o].1)); self.pad_iter(&mut out, unm, false)?;
                        ret_if!(self.hit_lim(&out) => Ok(out)); (li, ri) = (l_end, r_end);
                    }
                }
            }
            if self.kind.preserves_left() { self.pad_iter(&mut out, lv[li..].iter().map(|&(_, i)| i).chain(ln), true)?; }
            if self.kind.preserves_right() { self.pad_iter(&mut out, rv[ri..].iter().map(|&(_, i)| i).chain(rn), false)?; }
            Ok(out)
        }
    }
}
fns! {
    pub(super) fn exec_join_using(ctx: &Ctx<'_>, kind: Jk, l: Rel, r: Rel, using_cols: &[ObjectName], lim: OptU) -> Res<Rel> {
        let ((lrows, ls, ltypes), (rrows, rs, rtypes)) = (l, r);
        let lw = ltypes.len();
        let rw = rtypes.len();
        let mut pairs: Vec<(usize, usize, Coll, String)> = Vec::with_capacity(using_cols.len());
        let mut used_l: Vec<usize> = Vec::with_capacity(using_cols.len());
        let mut used_r: Vec<usize> = Vec::with_capacity(using_cols.len());
        for u in using_cols {
            let cn = object_name_last(u);
            let li = ls.resolve(None, &cn)?;
            let ri = rs.resolve(None, &cn)?;
            let lcol = ls.bindings.iter().find(|b| b.index == li && !b.col_name.starts_with('\0')).map_or(Coll::Utf8mb4Bin, |b| b.collation);
            let rcol = rs.bindings.iter().find(|b| b.index == ri && !b.col_name.starts_with('\0')).map_or(Coll::Utf8mb4Bin, |b| b.collation);
            let col = crate::expr::combine_collation(lcol, rcol);
            let canon = ls.bindings.iter().find(|b| b.index == li && !b.col_name.starts_with('\0')).map_or_else(|| cn.clone(), |b| b.col_name.clone());
            pairs.push((li, ri, col, canon));
            if !used_l.contains(&li) { used_l.push(li); }
            if !used_r.contains(&ri) { used_r.push(ri); }
        }
        // Output layout matching MySQL 8.0 standard JOIN ... USING:
        // 1. Coalesced USING columns FIRST (indices 0..k)
        // 2. Remaining non-USING left columns
        // 3. Remaining non-USING right columns
        // 4. Trailing raw left USING values + raw right USING values (for qualified `t1.col` / `t2.col`)
        let mut out_types: Vec<Dt> = Vec::with_capacity(lw + rw + pairs.len());
        let mut out_bindings: Vec<ColumnBinding> = Vec::with_capacity(ls.bindings.len() + rs.bindings.len() + pairs.len());
        for (p_idx, &(li, _, col, ref canon)) in pairs.iter().enumerate() {
            out_types.push(ltypes[li].clone());
            out_bindings.push(col_bind(None, canon.clone(), p_idx, col));
        }
        let mut l_non_using: Vec<usize> = Vec::with_capacity(lw);
        let mut l_slot_map = vec![0usize; lw];
        for i in 0..lw {
            if !used_l.contains(&i) {
                l_slot_map[i] = out_types.len();
                out_types.push(ltypes[i].clone());
                l_non_using.push(i);
            }
        }
        let mut r_non_using: Vec<usize> = Vec::with_capacity(rw);
        let mut r_slot_map = vec![0usize; rw];
        for i in 0..rw {
            if !used_r.contains(&i) {
                r_slot_map[i] = out_types.len();
                out_types.push(rtypes[i].clone());
                r_non_using.push(i);
            }
        }
        for &li in &used_l {
            l_slot_map[li] = out_types.len();
            out_types.push(ltypes[li].clone());
        }
        for &ri in &used_r {
            r_slot_map[ri] = out_types.len();
            out_types.push(rtypes[ri].clone());
        }
        for mut b in ls.bindings {
            let orig_idx = b.index;
            b.index = l_slot_map[orig_idx];
            if used_l.contains(&orig_idx) {
                if b.table_alias.is_some() {
                    if !b.col_name.starts_with('\0') {
                        b.col_name = format!("\0{}", b.col_name);
                    }
                    out_bindings.push(b);
                }
            } else {
                out_bindings.push(b);
            }
        }
        for mut b in rs.bindings {
            let orig_idx = b.index;
            b.index = r_slot_map[orig_idx];
            if used_r.contains(&orig_idx) {
                if b.table_alias.is_some() {
                    if !b.col_name.starts_with('\0') {
                        b.col_name = format!("\0{}", b.col_name);
                    }
                    out_bindings.push(b);
                }
            } else {
                out_bindings.push(b);
            }
        }
        let mut col_flags = vec![0u8; pairs.len()];
        let colls: Vec<Coll> = pairs.iter().map(|&(_, _, c, _)| c).collect();
        let mut exact_scan = false;
        let mut scratch_k: Vec<D> = Vec::with_capacity(pairs.len());
        for (ri_idx, rr) in rrows.iter().enumerate() {
            ctx.tick(ri_idx)?;
            scratch_k.clear();
            for &(_, ri, _, _) in &pairs { scratch_k.push(rr[ri].clone()); }
            if update_exact_col_flags(&scratch_k, &colls, &mut col_flags) { exact_scan = true; break; }
        }
        if !exact_scan {
            for (li_idx, lr) in lrows.iter().enumerate() {
                ctx.tick(li_idx)?;
                scratch_k.clear();
                for &(li, _, _, _) in &pairs { scratch_k.push(lr[li].clone()); }
                if update_exact_col_flags(&scratch_k, &colls, &mut col_flags) { exact_scan = true; break; }
            }
        }
        let out_w = out_types.len();
        let mut joined_rows = Vec::new();
        let mut r_matched = vec![false; usize::from(kind.preserves_right()) * rrows.len()];
        let mk_out = |lr: &[D], rr: &[D]| -> Row {
            let mut row = Vec::with_capacity(out_w);
            for &(li, ri, _, _) in &pairs {
                if !lr[li].is_null() {
                    row.push(lr[li].clone());
                } else {
                    row.push(rr[ri].clone());
                }
            }
            for &i in &l_non_using { row.push(lr[i].clone()); }
            for &i in &r_non_using { row.push(rr[i].clone()); }
            for &li in &used_l { row.push(lr[li].clone()); }
            for &ri in &used_r { row.push(rr[ri].clone()); }
            row
        };
        let null_l = vec![D::Null; lw];
        let null_r = vec![D::Null; rw];
        if exact_scan {
            for (li_idx, lr) in lrows.iter().enumerate() {
                ctx.tick(li_idx)?;
                if lim.is_some_and(|m| joined_rows.len() >= m) { break; }
                let mut matched = false;
                let has_null = pairs.iter().any(|&(li, _, _, _)| lr[li].is_null());
                if !has_null {
                    for (ri_idx, rr) in rrows.iter().enumerate() {
                        ctx.tick(ri_idx)?;
                        let exact = pairs.iter().all(|&(li, ri, c, _)| !rr[ri].is_null() && cmp_datum_collation(&lr[li], &rr[ri], c) == Ord::Equal);
                        if exact {
                            let row = mk_out(lr, rr);
                            ctx.charge_row(&row)?;
                            joined_rows.push(row);
                            matched = true;
                            if kind.preserves_right() { r_matched[ri_idx] = true; }
                            if lim.is_some_and(|m| joined_rows.len() >= m) { break; }
                        }
                    }
                }
                if !matched && kind.preserves_left() && !lim.is_some_and(|m| joined_rows.len() >= m) {
                    let row = mk_out(lr, &null_r);
                    ctx.charge_row(&row)?;
                    joined_rows.push(row);
                }
            }
        } else {
            let eq_key = |row: &[D], cols: &[(usize, Coll)]| -> Option<Vec<EqKey>> {
                let mut ks = Vec::with_capacity(cols.len());
                for &(idx, c) in cols {
                    if row[idx].is_null() { return None; }
                    ks.push(EqKey::from_datum(&row[idx], c));
                }
                Some(ks)
            };
            let l_cols: Vec<(usize, Coll)> = pairs.iter().map(|&(li, _, c, _)| (li, c)).collect();
            let r_cols: Vec<(usize, Coll)> = pairs.iter().map(|&(_, ri, c, _)| (ri, c)).collect();
            let mut ht: HashMap<Vec<EqKey>, Vec<usize>> = HashMap::with_capacity(rrows.len().min(4096));
            for (ri_idx, rr) in rrows.iter().enumerate() {
                ctx.tick(ri_idx)?;
                if let Some(k) = eq_key(rr, &r_cols) {
                    let entry = ht.entry(k);
                    if matches!(entry, std::collections::hash_map::Entry::Vacant(_)) {
                        let kb: u64 = r_cols.iter().map(|&(idx, _)| crate::qos::approx_row_bytes(std::slice::from_ref(&rr[idx]))).sum();
                        ctx.charge_mem(kb + 64)?;
                    } else {
                        ctx.charge_mem(8)?;
                    }
                    entry.or_default().push(ri_idx);
                }
            }
            for (li_idx, lr) in lrows.iter().enumerate() {
                ctx.tick(li_idx)?;
                if lim.is_some_and(|m| joined_rows.len() >= m) { break; }
                let mut matched = false;
                if let Some(lk) = eq_key(lr, &l_cols) && let Some(cands) = ht.get(&lk) {
                    for (ci_idx, &ri_idx) in cands.iter().enumerate() {
                        ctx.tick(ci_idx)?;
                        let rr = &rrows[ri_idx];
                        let exact = pairs.iter().all(|&(li, ri, c, _)| !lr[li].is_null() && !rr[ri].is_null() && cmp_datum_collation(&lr[li], &rr[ri], c) == Ord::Equal);
                        if exact {
                            let row = mk_out(lr, rr);
                            ctx.charge_row(&row)?;
                            joined_rows.push(row);
                            matched = true;
                            if kind.preserves_right() { r_matched[ri_idx] = true; }
                            if lim.is_some_and(|m| joined_rows.len() >= m) { break; }
                        }
                    }
                }
                if !matched && kind.preserves_left() && !lim.is_some_and(|m| joined_rows.len() >= m) {
                    let row = mk_out(lr, &null_r);
                    ctx.charge_row(&row)?;
                    joined_rows.push(row);
                }
            }
        }
        if kind.preserves_right() {
            for (ri_idx, rr) in rrows.iter().enumerate() {
                if lim.is_some_and(|m| joined_rows.len() >= m) { break; }
                if !r_matched[ri_idx] {
                    let row = mk_out(&null_l, rr);
                    ctx.charge_row(&row)?;
                    joined_rows.push(row);
                }
            }
        }
        Ok((joined_rows, Scope { bindings: out_bindings }, out_types))
    }
    pub(super) fn exec_join(ctx: &Ctx<'_>, kind: Jk, l: Rel, r: Rel, on: Option<&E>, lim: OptU) -> Res<Rel> {
        let ((lrows, ls, mut ltypes), (rrows, rs, rtypes)) = (l, r);
        let (w, cs) = ((ltypes.len(), rtypes.len()), combine_scopes(&ls, &rs, ltypes.len()));
        let mk_rm = || vec![false; usize::from(kind.preserves_right()) * rrows.len()]; let mut out_opt = None;
        if lim == Some(0) { out_opt = Some(Vec::new()); } else if lrows.is_empty() || rrows.is_empty() {
            let (jc, mut out) = (JoinCtx::new(ctx, kind, (&lrows, &rrows), w, &[], &cs, lim), Vec::new()); if kind.preserves_left() && rrows.is_empty() {
                jc.pad_iter(&mut out, 0..lrows.len(), true)?;
            } else if kind.preserves_right() && lrows.is_empty() { jc.pad_iter(&mut out, 0..rrows.len(), false)?; }
            out_opt = Some(out);
        } else if let Some(on_e) = on {
            let mut sp = (Vec::new(), Vec::new()); split_join_equi(on_e, ((&ltypes, &ls), (&rtypes, &rs)), &cs, &mut sp);
            let (eqs, rest) = sp; if !eqs.is_empty() && let Some((lkeys, lb, ls_str, lt, lnum)) =
                    extract_join_keys(ctx, (&lrows, &eqs, true, &ls, !rest.is_empty()))? && let Some((rkeys, rb, rs_str, rt, rnum)) =
                    extract_join_keys(ctx, (&rrows, &eqs, false, &rs, !rest.is_empty()))?
                    && !((lb && (rs_str || rt)) || (rb && (ls_str || lt)) || (lt && rs_str) || (rt && ls_str) || (lnum && rs_str) || (rnum && ls_str))
            {
                let is_sorted = |ks: &[Option<JoinKey>]| {
                    ks.iter().flatten().is_sorted_by(|a, b| cmp_join_key(a.as_slice(), b.as_slice()) != Ord::Greater)
                }; let mut jc = JoinCtx::new(ctx, kind, (&lrows, &rrows), w, &rest, &cs, lim); let phys = choose_physical_join(
                    true, false, false, kind == Jk::Inner,
                    lrows.len() as u64, rrows.len() as u64, lrows.len() >= 16 && is_sorted(&lkeys), rrows.len() >= 16 && is_sorted(&rkeys),
                    false, (ctx.tenant.quota.max_query_memory_bytes / 128).max(64),
                ); let out = if let PhysicalJoinKind::MergeJoin { left_sorted: lsf, right_sorted: rsf } = phys
                { jc.merge_join((lkeys, lsf), (rkeys, rsf))? } else {
                    let build_ht = |keys: Vec<Option<JoinKey>>| -> Res<HashMap<JoinKey, Vec<usize>>> {
                        let mut ht: HashMap<JoinKey, Vec<usize>> = HashMap::with_capacity(keys.len()); for (i, k) in keys.into_iter().enumerate() {
                            ctx.tick(i)?; if let Some(k) = k { ctx.charge_mem(64)?; ht.entry(k).or_default().push(i); }
                        }
                        Ok(ht)
                    }; let mut out = Vec::new(); if kind == Jk::Inner && lrows.len() < rrows.len() {
                        let ht = build_ht(lkeys)?; 'probe: for (ridx, k) in rkeys.into_iter().enumerate() {
                            ctx.tick(ridx)?; for (mi, &lidx) in
                                k.and_then(|k| ht.get(&k)).into_iter().flatten().enumerate()
                            { ctx.tick(mi)?; if jc.push_pair(&mut out, &lrows[lidx], &rrows[ridx])? && jc.hit_lim(&out) { break 'probe; } }
                        }
                    } else if kind == Jk::Left && lim.is_none() && lrows.len().saturating_mul(4) < rrows.len() {
                        // Build smaller hash table on left side and track matched left rows!
                        let ht = build_ht(lkeys)?;
                        let mut l_matched = vec![false; lrows.len()];
                        for (ridx, k) in rkeys.into_iter().enumerate() {
                            ctx.tick(ridx)?;
                            for (mi, &lidx) in k.and_then(|k| ht.get(&k)).into_iter().flatten().enumerate() {
                                ctx.tick(mi)?;
                                if jc.push_pair(&mut out, &lrows[lidx], &rrows[ridx])? {
                                    l_matched[lidx] = true;
                                }
                            }
                        }
                        jc.pad_iter(&mut out, (0..lrows.len()).filter(|&i| !l_matched[i]), true)?;
                    } else {
                        let (ht, mut rm) = (build_ht(rkeys)?, mk_rm()); for (lidx, k) in lkeys.into_iter().enumerate() {
                            ctx.tick(lidx)?; let cands = k.and_then(|k| ht.get(&k)).into_iter().flatten().map(|&ri| (ri, ri));
                            brk_if!(jc.probe((&mut out, &mut rm), &lrows[lidx], cands)?);
                        }
                        jc.finish_right(&mut out, &rm)?;
                    }
                    out
                }; out_opt = Some(out);
            }
        }
        let out = match out_opt {
            Some(o) => o, None => {
                let on_s = on.as_slice(); let (mut jc, mut out, mut rm) = (JoinCtx::new(ctx, kind, (&lrows, &rrows), w, on_s, &cs, lim), Vec::new(), mk_rm());
                for (lidx, lr) in lrows.iter().enumerate() {
                    ctx.tick(lidx)?; brk_if!(jc.probe((&mut out, &mut rm), lr, (0..rrows.len()).map(|ri| (ri, ri)))?);
                }
                jc.finish_right(&mut out, &rm)?; out
            }
        }; ltypes.extend(rtypes); Ok((out, cs, ltypes))
    }
}

#[cfg(test)]
mod tests {
    use crate::{QueryRequestOpts, SqlEngine};
    use simpledb_catalog::{CatalogManager, TenantRegistry};
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
    use simpledb_common::{ColumnFlags, Datum, DbError, TenantContext};
    use simpledb_storage::PrimaryStorage;
    use simpledb_txn::TxnManager;
    use std::sync::Arc;

    async fn setup_sql() -> (Arc<SqlEngine>, TenantContext) {
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..Default::default()
        };
        let engine = PrimaryStorage::open(scfg).await.unwrap();
        let tenants = TenantRegistry::new(engine.clone());
        tenants.bootstrap().await.unwrap();
        let (_, key) = tenants.create_tenant("join_test".into(), None).await.unwrap();
        let tenant = tenants.authenticate("join_test", Some(&key), true).await.unwrap();
        let catalog = CatalogManager::new(engine.clone());
        let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
        let sql = SqlEngine::new(engine, txn_mgr, catalog, tenants, 8192, 500);
        (sql, tenant)
    }

    async fn exec(sql: &SqlEngine, t: &TenantContext, q: &str) -> crate::ExecutionOutput {
        sql.execute(t, QueryRequestOpts::default(), q, &[])
            .await
            .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
    }

    #[tokio::test]
    async fn h4_3_derived_table_and_cte_preserve_real_column_types() {
        let (sql, t) = setup_sql().await;
        // Derived literal query carries BIGINT (NUM flag, binary collation 63, NO BLOB flag)
        let d1 = exec(&sql, &t, "SELECT * FROM (SELECT 1 AS a) d").await;
        assert_eq!(d1.columns[0].name, "a");
        assert_eq!(d1.columns[0].data_type, "BIGINT");
        assert_ne!(d1.columns[0].flags & ColumnFlags::NUM, 0);
        assert_eq!(d1.columns[0].flags & ColumnFlags::BLOB, 0);
        assert_eq!(d1.columns[0].collation_id, 63);

        // Derived table and CTE from an EMPTY base table still preserve INT wire metadata
        exec(&sql, &t, "CREATE TABLE users (id INT PRIMARY KEY, score DECIMAL(10, 2))").await;
        let d2 = exec(&sql, &t, "SELECT id, score FROM (SELECT id, score FROM users) d").await;
        assert_eq!(d2.columns[0].data_type, "INT");
        assert_eq!(d2.columns[0].flags & ColumnFlags::BLOB, 0);
        assert_eq!(d2.columns[0].collation_id, 63);
        assert_eq!(d2.columns[1].data_type, "DECIMAL(10,2)");
        assert_eq!(d2.columns[1].flags & ColumnFlags::BLOB, 0);

        let c1 = exec(&sql, &t, "WITH c AS (SELECT id FROM users) SELECT id FROM c").await;
        assert_eq!(c1.columns[0].data_type, "INT");
        assert_eq!(c1.columns[0].flags & ColumnFlags::BLOB, 0);
        assert_eq!(c1.columns[0].collation_id, 63);
    }

    #[tokio::test]
    async fn h4_4_lateral_empty_outer_json_table_defaults_limits_and_pruning() {
        let (sql, t) = setup_sql().await;
        let sid = sql.sessions.open(&t).unwrap();
        let sess_opts = || QueryRequestOpts { session_id: Some(sid), ..Default::default() };

        // 1. Empty outer table MUST NOT probe LATERAL with fake NULL rows (no div-by-zero / no JSON_TABLE ERROR ON EMPTY)
        exec(&sql, &t, "CREATE TABLE empty_t (id INT PRIMARY KEY, x INT, doc JSON, big_blob BLOB)").await;
        sql.execute(&t, sess_opts(), "SET sql_mode = 'STRICT_ALL_TABLES,ERROR_FOR_DIVISION_BY_ZERO'", &[])
            .await
            .unwrap();
        let r1 = sql
            .execute(
                &t,
                sess_opts(),
                "SELECT t.id, x.v FROM empty_t t, LATERAL (SELECT 1 / COALESCE(t.x, 0) AS v) x",
                &[],
            )
            .await
            .unwrap();
        assert!(r1.rows.is_empty());
        assert_eq!(r1.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), vec!["id", "v"]);

        let r2 = sql
            .execute(
                &t,
                sess_opts(),
                "SELECT t.id, x.v FROM empty_t t, LATERAL (SELECT v FROM JSON_TABLE(t.doc, '$' COLUMNS (v INT PATH '$.a' ERROR ON EMPTY)) jt) x",
                &[],
            )
            .await
            .unwrap();
        assert!(r2.rows.is_empty());

        // 2. JSON_TABLE VARCHAR DEFAULT preserves quotes (NOT JSON-decoded); JSON DEFAULT IS JSON-decoded
        let jt_def = exec(
            &sql,
            &t,
            r#"SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (
                s VARCHAR(20) PATH '$.x' DEFAULT '"quoted"' ON EMPTY,
                j JSON PATH '$.y' DEFAULT '{"k":1}' ON EMPTY
            )) jt"#,
        )
        .await;
        assert_eq!(jt_def.rows[0][0], Datum::String("\"quoted\"".into()));
        assert!(matches!(jt_def.rows[0][1], Datum::Jsonb(_)));

        // 3. JSON_TABLE exceeding 100_000 extracted items returns QueryLimitExceeded (no silent truncation)
        let big_arr: Vec<serde_json::Value> = (0..100_005).map(serde_json::Value::from).collect();
        let jp = simpledb_common::jsonb::JsonPath::parse("$[*]").unwrap();
        let qos = crate::qos::QueryQos::new(&t, std::time::Duration::from_secs(5), Arc::default());
        let err = super::jt_extract_items(&qos, &serde_json::Value::Array(big_arr), &jp).unwrap_err();
        assert!(matches!(err, DbError::QueryLimitExceeded(_)), "expected QueryLimitExceeded, got: {err:?}");

        // 4. LATERAL / JSON_TABLE prunes unreferenced outer BLOB columns instead of blind star=true
        let exp_jt = exec(
            &sql,
            &t,
            "EXPLAIN SELECT t.id, jt.v FROM empty_t t, JSON_TABLE(t.doc, '$' COLUMNS (v INT PATH '$.a')) jt",
        )
        .await;
        assert!(
            exp_jt.rows[0][11].to_string_lossy().unwrap_or_default().contains("Pruned blobs=1"),
            "expected Pruned blobs=1 on JSON_TABLE query, got: {:?}",
            exp_jt.rows
        );

        let exp_lat = exec(
            &sql,
            &t,
            "EXPLAIN SELECT t.id, d.v FROM empty_t t, LATERAL (SELECT t.x * 2 AS v) d",
        )
        .await;
        assert!(
            exp_lat.rows[0][11].to_string_lossy().unwrap_or_default().contains("Pruned blobs=2"),
            "expected Pruned blobs=2 (doc + big_blob) on LATERAL query, got: {:?}",
            exp_lat.rows
        );

        sql.close_session(&t, sid).unwrap();
    }

    #[tokio::test]
    async fn h4_5_dual_rejects_wildcard_and_joins_while_allowing_real_table_shadow() {
        let (sql, t) = setup_sql().await;
        exec(&sql, &t, "CREATE TABLE t (id INT PRIMARY KEY)").await;

        // SELECT * FROM DUAL -> MySQL 1096 No tables used
        let err_star = sql.execute(&t, QueryRequestOpts::default(), "SELECT * FROM DUAL", &[]).await.unwrap_err();
        assert_eq!(err_star.mysql_errno(), 1096, "expected 1096, got: {err_star}");

        // DUAL JOIN t / t JOIN DUAL / DUAL, t -> SyntaxError
        assert!(sql.execute(&t, QueryRequestOpts::default(), "SELECT 1 FROM DUAL JOIN t ON 1=1", &[]).await.is_err());
        assert!(sql.execute(&t, QueryRequestOpts::default(), "SELECT 1 FROM t JOIN DUAL ON 1=1", &[]).await.is_err());
        assert!(sql.execute(&t, QueryRequestOpts::default(), "SELECT 1 FROM DUAL, t", &[]).await.is_err());

        // EXPLAIN also rejects SELECT * FROM DUAL
        let exp_err = sql.execute(&t, QueryRequestOpts::default(), "EXPLAIN SELECT * FROM DUAL", &[]).await.unwrap_err();
        assert_eq!(exp_err.mysql_errno(), 1096);

        // Plain SELECT 1 FROM DUAL still works
        let ok = exec(&sql, &t, "SELECT 1 + 2 FROM DUAL").await;
        assert_eq!(ok.rows, vec![vec![Datum::Int64(3)]]);

        // Real table named `dual` shadows virtual DUAL and supports SELECT *
        exec(&sql, &t, "CREATE TABLE dual (v INT PRIMARY KEY)").await;
        exec(&sql, &t, "INSERT INTO dual VALUES (42)").await;
        let real = exec(&sql, &t, "SELECT * FROM dual").await;
        assert_eq!(real.rows, vec![vec![Datum::Int64(42)]]);
    }
}
