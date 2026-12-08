use simpledb_catalog::{IndexKind, IndexState};
use simpledb_common::{Collation, ColumnMeta, DataType, Datum, DbError, DbResult, Lsn, Row};
use simpledb_txn::Transaction;
use sqlparser::ast::ShowStatementFilter;
use crate::executor::{ExecCtx, ExecutionOutput};
use crate::expr::RowScope;

fn simple_out(cols: Vec<(&str, &str)>, rows: Vec<Row>, lsn: Lsn) -> ExecutionOutput {
    ExecutionOutput {
        columns: cols.into_iter().map(|(n, t)| ColumnMeta { name: n.into(), data_type: t.into() }).collect(),
        rows,
        rows_affected: 0,
        last_insert_id: None,
        lsn,
        new_database: None,
    }
}

pub fn match_show_like(val: &str, pat: Option<&str>) -> bool {
    let Some(p) = pat else { return true; };
    let v: Vec<char> = val.to_ascii_lowercase().chars().collect();
    let pat_c: Vec<char> = p.to_ascii_lowercase().chars().collect();
    let (mut vi, mut pi, mut star_pi, mut star_vi) = (0usize, 0usize, None::<usize>, 0usize);
    while vi < v.len() {
        if pi < pat_c.len() && pat_c[pi] == '\\' && pi + 1 < pat_c.len() {
            if v[vi] == pat_c[pi + 1] { vi += 1; pi += 2; continue; }
        } else if pi < pat_c.len() && (pat_c[pi] == '_' || pat_c[pi] == v[vi]) {
            vi += 1; pi += 1; continue;
        } else if pi < pat_c.len() && pat_c[pi] == '%' {
            star_pi = Some(pi); pi += 1; star_vi = vi; continue;
        }
        if let Some(sp) = star_pi { pi = sp + 1; star_vi += 1; vi = star_vi; } else { return false; }
    }
    while pi < pat_c.len() && pat_c[pi] == '%' { pi += 1; }
    pi == pat_c.len()
}

pub fn extract_show_like_pattern(filter: &Option<ShowStatementFilter>) -> Option<String> {
    match filter {
        Some(ShowStatementFilter::Like(s)) | Some(ShowStatementFilter::ILike(s)) => Some(s.clone()),
        _ => None,
    }
}

/// Load a virtual `information_schema.<table_name>` relation respecting tenant isolation,
/// `as_of_lsn` snapshots, active transaction writes, `TableStats`, and RBAC visibility.
pub async fn load_information_schema_table(
    ctx: &ExecCtx<'_>,
    tx: Option<&Transaction>,
    table_name: &str,
    alias: Option<&str>,
) -> DbResult<(Vec<Row>, RowScope, Vec<DataType>)> {
    let tid = ctx.tenant.tenant_id;
    let as_of = ctx.catalog_as_of();
    let dbs = ctx.catalog.list_databases_at(tid, tx, as_of).await?;
    let vis_dbs: Vec<_> = dbs.into_iter().filter(|d| ctx.tenant.can_see_database(&d.name)).collect();

    let (col_defs, rows): (Vec<(&str, DataType)>, Vec<Row>) = match table_name.to_ascii_lowercase().as_str() {
        "schemata" => {
            let cols = vec![
                ("CATALOG_NAME", DataType::Varchar(Some(64))),
                ("SCHEMA_NAME", DataType::Varchar(Some(64))),
                ("DEFAULT_CHARACTER_SET_NAME", DataType::Varchar(Some(32))),
                ("DEFAULT_COLLATION_NAME", DataType::Varchar(Some(64))),
            ];
            let rows = vis_dbs.iter().map(|d| vec![
                Datum::String("def".into()),
                Datum::String(d.name.clone()),
                Datum::String("utf8mb4".into()),
                Datum::String("utf8mb4_bin".into()),
            ]).collect();
            (cols, rows)
        }
        "tables" => {
            let cols = vec![
                ("TABLE_CATALOG", DataType::Varchar(Some(64))),
                ("TABLE_SCHEMA", DataType::Varchar(Some(64))),
                ("TABLE_NAME", DataType::Varchar(Some(64))),
                ("TABLE_TYPE", DataType::Varchar(Some(32))),
                ("ENGINE", DataType::Varchar(Some(32))),
                ("TABLE_ROWS", DataType::BigInt),
                ("DATA_LENGTH", DataType::BigInt),
                ("TABLE_COLLATION", DataType::Varchar(Some(64))),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for t in ctx.catalog.list_tables_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &t.name) { continue; }
                    let stats = ctx.catalog.get_table_stats(tid, t.db_id, t.table_id).await.ok().flatten();
                    let row_est = stats.as_ref().map_or(0i64, |s| s.row_count as i64);
                    rows.push(vec![
                        Datum::String("def".into()),
                        Datum::String(d.name.clone()),
                        Datum::String(t.name.clone()),
                        Datum::String("BASE TABLE".into()),
                        Datum::String("SimpleDB-LSM".into()),
                        Datum::Int64(row_est),
                        Datum::Int64(row_est.saturating_mul(128)),
                        Datum::String("utf8mb4_bin".into()),
                    ]);
                }
                for v in ctx.catalog.list_views_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &v.name) { continue; }
                    rows.push(vec![
                        Datum::String("def".into()),
                        Datum::String(d.name.clone()),
                        Datum::String(v.name.clone()),
                        Datum::String("VIEW".into()),
                        Datum::Null,
                        Datum::Int64(0),
                        Datum::Int64(0),
                        Datum::Null,
                    ]);
                }
            }
            (cols, rows)
        }
        "columns" => {
            let cols = vec![
                ("TABLE_CATALOG", DataType::Varchar(Some(64))),
                ("TABLE_SCHEMA", DataType::Varchar(Some(64))),
                ("TABLE_NAME", DataType::Varchar(Some(64))),
                ("COLUMN_NAME", DataType::Varchar(Some(64))),
                ("ORDINAL_POSITION", DataType::Int),
                ("COLUMN_DEFAULT", DataType::Text),
                ("IS_NULLABLE", DataType::Varchar(Some(8))),
                ("DATA_TYPE", DataType::Varchar(Some(64))),
                ("COLUMN_TYPE", DataType::Varchar(Some(128))),
                ("COLUMN_KEY", DataType::Varchar(Some(8))),
                ("EXTRA", DataType::Varchar(Some(64))),
                ("COLLATION_NAME", DataType::Varchar(Some(64))),
                ("GENERATION_EXPRESSION", DataType::Text),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for t in ctx.catalog.list_tables_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &t.name) { continue; }
                    for (ord, (_, c)) in t.visible_columns().into_iter().enumerate() {
                        let key = if !t.has_implicit_rowid && t.primary_key.iter().any(|p| p.eq_ignore_ascii_case(&c.name)) {
                            "PRI"
                        } else if t.indexes.iter().any(|i| i.state == IndexState::Ready && i.is_unique && i.columns.len() == 1 && i.columns[0].eq_ignore_ascii_case(&c.name)) {
                            "UNI"
                        } else if t.indexes.iter().any(|i| i.state == IndexState::Ready && i.columns.first().is_some_and(|fc| fc.eq_ignore_ascii_case(&c.name))) {
                            "MUL"
                        } else {
                            ""
                        };
                        let extra = if c.auto_increment { "auto_increment" } else if let Some(g) = &c.generated { if g.stored { "STORED GENERATED" } else { "VIRTUAL GENERATED" } } else { "" };
                        let dt_full = c.data_type.to_string();
                        let dt_base = dt_full.split('(').next().unwrap_or(&dt_full).to_ascii_lowercase();
                        rows.push(vec![
                            Datum::String("def".into()),
                            Datum::String(d.name.clone()),
                            Datum::String(t.name.clone()),
                            Datum::String(c.name.clone()),
                            Datum::Int64((ord + 1) as i64),
                            c.default_expr_sql.clone().map(Datum::String).unwrap_or(Datum::Null),
                            Datum::String(if c.nullable { "YES" } else { "NO" }.into()),
                            Datum::String(dt_base),
                            Datum::String(dt_full),
                            Datum::String(key.into()),
                            Datum::String(extra.into()),
                            Datum::String(c.collation.sql_name().into()),
                            Datum::String(c.generated.as_ref().map_or_else(String::new, |g| g.expr_sql.clone())),
                        ]);
                    }
                }
            }
            (cols, rows)
        }
        "statistics" => {
            let cols = vec![
                ("TABLE_CATALOG", DataType::Varchar(Some(64))),
                ("TABLE_SCHEMA", DataType::Varchar(Some(64))),
                ("TABLE_NAME", DataType::Varchar(Some(64))),
                ("NON_UNIQUE", DataType::Int),
                ("INDEX_SCHEMA", DataType::Varchar(Some(64))),
                ("INDEX_NAME", DataType::Varchar(Some(64))),
                ("SEQ_IN_INDEX", DataType::Int),
                ("COLUMN_NAME", DataType::Varchar(Some(64))),
                ("COLLATION", DataType::Varchar(Some(4))),
                ("CARDINALITY", DataType::BigInt),
                ("INDEX_TYPE", DataType::Varchar(Some(32))),
                ("EXPRESSION", DataType::Text),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for t in ctx.catalog.list_tables_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &t.name) { continue; }
                    let stats = ctx.catalog.get_table_stats(tid, t.db_id, t.table_id).await.ok().flatten();
                    if !t.has_implicit_rowid {
                        for (seq, pkc) in t.primary_key.iter().enumerate() {
                            let card = stats.as_ref().and_then(|s| s.columns.get(&pkc.to_ascii_lowercase())).map_or(0i64, |c| c.ndv as i64);
                            rows.push(vec![
                                Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(t.name.clone()),
                                Datum::Int64(0), Datum::String(d.name.clone()), Datum::String("PRIMARY".into()),
                                Datum::Int64((seq + 1) as i64), Datum::String(pkc.clone()), Datum::String("A".into()),
                                Datum::Int64(card), Datum::String("BTREE".into()), Datum::Null,
                            ]);
                        }
                    }
                    for idx in t.indexes.iter().filter(|i| i.state == IndexState::Ready) {
                        let (itype, expr_col) = match &idx.kind {
                            IndexKind::BTree => ("BTREE", None),
                            IndexKind::Functional { expr_sql } => ("BTREE", Some(expr_sql.clone())),
                            IndexKind::MultiValued { expr_sql, .. } => ("MULTIVALUED", Some(expr_sql.clone())),
                            IndexKind::Inverted(_) => ("INVERTED", None),
                        };
                        if idx.columns.is_empty() {
                            rows.push(vec![
                                Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(t.name.clone()),
                                Datum::Int64(if idx.is_unique { 0 } else { 1 }), Datum::String(d.name.clone()), Datum::String(idx.name.clone()),
                                Datum::Int64(1), Datum::Null, Datum::String("A".into()), Datum::Int64(0),
                                Datum::String(itype.into()), expr_col.map(Datum::String).unwrap_or(Datum::Null),
                            ]);
                        } else {
                            for (seq, col) in idx.columns.iter().enumerate() {
                                let card = stats.as_ref().and_then(|s| s.columns.get(&col.to_ascii_lowercase())).map_or(0i64, |c| c.ndv as i64);
                                rows.push(vec![
                                    Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(t.name.clone()),
                                    Datum::Int64(if idx.is_unique { 0 } else { 1 }), Datum::String(d.name.clone()), Datum::String(idx.name.clone()),
                                    Datum::Int64((seq + 1) as i64), Datum::String(col.clone()), Datum::String("A".into()),
                                    Datum::Int64(card), Datum::String(itype.into()), expr_col.clone().map(Datum::String).unwrap_or(Datum::Null),
                                ]);
                            }
                        }
                    }
                }
            }
            (cols, rows)
        }
        "table_constraints" => {
            let cols = vec![
                ("CONSTRAINT_CATALOG", DataType::Varchar(Some(64))),
                ("CONSTRAINT_SCHEMA", DataType::Varchar(Some(64))),
                ("CONSTRAINT_NAME", DataType::Varchar(Some(64))),
                ("TABLE_SCHEMA", DataType::Varchar(Some(64))),
                ("TABLE_NAME", DataType::Varchar(Some(64))),
                ("CONSTRAINT_TYPE", DataType::Varchar(Some(32))),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for t in ctx.catalog.list_tables_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &t.name) { continue; }
                    if !t.has_implicit_rowid && !t.primary_key.is_empty() {
                        rows.push(vec![Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String("PRIMARY".into()), Datum::String(d.name.clone()), Datum::String(t.name.clone()), Datum::String("PRIMARY KEY".into())]);
                    }
                    for idx in t.indexes.iter().filter(|i| i.is_unique && i.state == IndexState::Ready) {
                        rows.push(vec![Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(idx.name.clone()), Datum::String(d.name.clone()), Datum::String(t.name.clone()), Datum::String("UNIQUE".into())]);
                    }
                    for fk in &t.foreign_keys {
                        rows.push(vec![Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(fk.name.clone()), Datum::String(d.name.clone()), Datum::String(t.name.clone()), Datum::String("FOREIGN KEY".into())]);
                    }
                    for ck in &t.check_constraints {
                        rows.push(vec![Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(ck.name.clone()), Datum::String(d.name.clone()), Datum::String(t.name.clone()), Datum::String("CHECK".into())]);
                    }
                }
            }
            (cols, rows)
        }
        "key_column_usage" => {
            let cols = vec![
                ("CONSTRAINT_CATALOG", DataType::Varchar(Some(64))),
                ("CONSTRAINT_SCHEMA", DataType::Varchar(Some(64))),
                ("CONSTRAINT_NAME", DataType::Varchar(Some(64))),
                ("TABLE_CATALOG", DataType::Varchar(Some(64))),
                ("TABLE_SCHEMA", DataType::Varchar(Some(64))),
                ("TABLE_NAME", DataType::Varchar(Some(64))),
                ("COLUMN_NAME", DataType::Varchar(Some(64))),
                ("ORDINAL_POSITION", DataType::Int),
                ("REFERENCED_TABLE_SCHEMA", DataType::Varchar(Some(64))),
                ("REFERENCED_TABLE_NAME", DataType::Varchar(Some(64))),
                ("REFERENCED_COLUMN_NAME", DataType::Varchar(Some(64))),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for t in ctx.catalog.list_tables_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &t.name) { continue; }
                    if !t.has_implicit_rowid {
                        for (i, c) in t.primary_key.iter().enumerate() {
                            rows.push(vec![Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String("PRIMARY".into()), Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(t.name.clone()), Datum::String(c.clone()), Datum::Int64((i + 1) as i64), Datum::Null, Datum::Null, Datum::Null]);
                        }
                    }
                    for fk in &t.foreign_keys {
                        for (i, c) in fk.columns.iter().enumerate() {
                            let rc = fk.ref_columns.get(i).cloned().map(Datum::String).unwrap_or(Datum::Null);
                            rows.push(vec![Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(fk.name.clone()), Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(t.name.clone()), Datum::String(c.clone()), Datum::Int64((i + 1) as i64), Datum::String(d.name.clone()), Datum::String(fk.ref_table.clone()), rc]);
                        }
                    }
                }
            }
            (cols, rows)
        }
        "referential_constraints" => {
            let cols = vec![
                ("CONSTRAINT_CATALOG", DataType::Varchar(Some(64))),
                ("CONSTRAINT_SCHEMA", DataType::Varchar(Some(64))),
                ("CONSTRAINT_NAME", DataType::Varchar(Some(64))),
                ("UNIQUE_CONSTRAINT_NAME", DataType::Varchar(Some(64))),
                ("UPDATE_RULE", DataType::Varchar(Some(32))),
                ("DELETE_RULE", DataType::Varchar(Some(32))),
                ("TABLE_NAME", DataType::Varchar(Some(64))),
                ("REFERENCED_TABLE_NAME", DataType::Varchar(Some(64))),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for t in ctx.catalog.list_tables_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &t.name) { continue; }
                    for fk in &t.foreign_keys {
                        rows.push(vec![
                            Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(fk.name.clone()),
                            Datum::String("PRIMARY".into()), Datum::String(fk.on_update.sql_name().into()),
                            Datum::String(fk.on_delete.sql_name().into()), Datum::String(t.name.clone()), Datum::String(fk.ref_table.clone()),
                        ]);
                    }
                }
            }
            (cols, rows)
        }
        "views" => {
            let cols = vec![
                ("TABLE_CATALOG", DataType::Varchar(Some(64))),
                ("TABLE_SCHEMA", DataType::Varchar(Some(64))),
                ("TABLE_NAME", DataType::Varchar(Some(64))),
                ("VIEW_DEFINITION", DataType::Text),
                ("IS_UPDATABLE", DataType::Varchar(Some(8))),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for v in ctx.catalog.list_views_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &v.name) { continue; }
                    rows.push(vec![Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(v.name.clone()), Datum::String(v.query_sql.clone()), Datum::String("NO".into())]);
                }
            }
            (cols, rows)
        }
        "triggers" => {
            let cols = vec![
                ("TRIGGER_CATALOG", DataType::Varchar(Some(64))),
                ("TRIGGER_SCHEMA", DataType::Varchar(Some(64))),
                ("TRIGGER_NAME", DataType::Varchar(Some(64))),
                ("EVENT_MANIPULATION", DataType::Varchar(Some(16))),
                ("EVENT_OBJECT_SCHEMA", DataType::Varchar(Some(64))),
                ("EVENT_OBJECT_TABLE", DataType::Varchar(Some(64))),
                ("ACTION_STATEMENT", DataType::Text),
                ("ACTION_TIMING", DataType::Varchar(Some(16))),
            ];
            let mut rows = Vec::new();
            for d in &vis_dbs {
                for tr in ctx.catalog.list_triggers_at(tid, &d.name, tx, as_of).await? {
                    if !ctx.tenant.can_see_table(&d.name, &tr.table_name) { continue; }
                    rows.push(vec![
                        Datum::String("def".into()), Datum::String(d.name.clone()), Datum::String(tr.name.clone()),
                        Datum::String(format!("{:?}", tr.event).to_ascii_uppercase()), Datum::String(d.name.clone()),
                        Datum::String(tr.table_name.clone()), Datum::String(tr.body_sql.clone()),
                        Datum::String(format!("{:?}", tr.timing).to_ascii_uppercase()),
                    ]);
                }
            }
            (cols, rows)
        }
        "engines" => {
            let cols = vec![
                ("ENGINE", DataType::Varchar(Some(32))),
                ("SUPPORT", DataType::Varchar(Some(16))),
                ("COMMENT", DataType::Varchar(Some(255))),
                ("TRANSACTIONS", DataType::Varchar(Some(8))),
                ("XA", DataType::Varchar(Some(8))),
                ("SAVEPOINTS", DataType::Varchar(Some(8))),
            ];
            let rows = vec![vec![
                Datum::String("SimpleDB-LSM".into()),
                Datum::String("DEFAULT".into()),
                Datum::String("Cloud-Native S3/Multi-Cloud Multi-Level LSM MVCC Engine".into()),
                Datum::String("YES".into()),
                Datum::String("NO".into()),
                Datum::String("YES".into()),
            ]];
            (cols, rows)
        }
        other => return Err(DbError::TableNotFound(format!("information_schema.{other}"))),
    };

    let pairs: Vec<(String, Collation)> = col_defs.iter().map(|(n, _)| ((*n).to_string(), Collation::Utf8mb4GeneralCi)).collect();
    let types: Vec<DataType> = col_defs.into_iter().map(|(_, dt)| dt).collect();
    let scope = RowScope::from_names_with_collations(Some(alias.unwrap_or(table_name).to_string()), &pairs);
    Ok((rows, scope, types))
}

pub async fn execute_show_indexes(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, table: &str, db_opt: Option<&str>, lsn: Lsn) -> DbResult<ExecutionOutput> {
    let db = db_opt.unwrap_or(ctx.database);
    ctx.tenant.check_privilege(db, Some(table), simpledb_common::Privilege::Select)?;
    let s = ctx.catalog.get_table_at(ctx.tenant.tenant_id, db, table, tx, ctx.catalog_as_of()).await?.ok_or_else(|| DbError::TableNotFound(table.into()))?;
    let stats = ctx.catalog.get_table_stats(ctx.tenant.tenant_id, s.db_id, s.table_id).await.ok().flatten();
    let mut rows = Vec::new();
    if !s.has_implicit_rowid {
        for (seq, pkc) in s.primary_key.iter().enumerate() {
            let card = stats.as_ref().and_then(|st| st.columns.get(&pkc.to_ascii_lowercase())).map_or(0i64, |c| c.ndv as i64);
            rows.push(vec![
                Datum::String(s.name.clone()), Datum::Int64(0), Datum::String("PRIMARY".into()),
                Datum::Int64((seq + 1) as i64), Datum::String(pkc.clone()), Datum::String("A".into()),
                Datum::Int64(card), Datum::String("BTREE".into()), Datum::Null,
            ]);
        }
    }
    for idx in s.indexes.iter().filter(|i| i.state == IndexState::Ready) {
        let (itype, expr_s) = match &idx.kind {
            IndexKind::BTree => ("BTREE", None),
            IndexKind::Functional { expr_sql } => ("BTREE", Some(expr_sql.clone())),
            IndexKind::MultiValued { expr_sql, .. } => ("MULTIVALUED", Some(expr_sql.clone())),
            IndexKind::Inverted(_) => ("INVERTED", None),
        };
        if idx.columns.is_empty() {
            rows.push(vec![
                Datum::String(s.name.clone()), Datum::Int64(if idx.is_unique { 0 } else { 1 }), Datum::String(idx.name.clone()),
                Datum::Int64(1), Datum::Null, Datum::String("A".into()), Datum::Int64(0),
                Datum::String(itype.into()), expr_s.map(Datum::String).unwrap_or(Datum::Null),
            ]);
        } else {
            for (seq, col) in idx.columns.iter().enumerate() {
                let card = stats.as_ref().and_then(|st| st.columns.get(&col.to_ascii_lowercase())).map_or(0i64, |c| c.ndv as i64);
                rows.push(vec![
                    Datum::String(s.name.clone()), Datum::Int64(if idx.is_unique { 0 } else { 1 }), Datum::String(idx.name.clone()),
                    Datum::Int64((seq + 1) as i64), Datum::String(col.clone()), Datum::String("A".into()),
                    Datum::Int64(card), Datum::String(itype.into()), expr_s.clone().map(Datum::String).unwrap_or(Datum::Null),
                ]);
            }
        }
    }
    Ok(simple_out(
        vec![("Table","VARCHAR"),("Non_unique","INT"),("Key_name","VARCHAR"),("Seq_in_index","INT"),("Column_name","VARCHAR"),("Collation","VARCHAR"),("Cardinality","BIGINT"),("Index_type","VARCHAR"),("Expression","TEXT")],
        rows,
        lsn,
    ))
}

pub async fn execute_show_table_status(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, db_opt: Option<&str>, like: Option<&str>, lsn: Lsn) -> DbResult<ExecutionOutput> {
    let db = db_opt.unwrap_or(ctx.database);
    let tables = ctx.catalog.list_tables_at(ctx.tenant.tenant_id, db, tx, ctx.catalog_as_of()).await?;
    let mut rows = Vec::new();
    for t in tables {
        if !ctx.tenant.can_see_table(db, &t.name) || !match_show_like(&t.name, like) { continue; }
        let stats = ctx.catalog.get_table_stats(ctx.tenant.tenant_id, t.db_id, t.table_id).await.ok().flatten();
        let rc = stats.as_ref().map_or(0i64, |s| s.row_count as i64);
        rows.push(vec![
            Datum::String(t.name), Datum::String("SimpleDB-LSM".into()), Datum::Int64(rc),
            Datum::Int64(rc.saturating_mul(128)), Datum::String("utf8mb4_bin".into()),
        ]);
    }
    Ok(simple_out(vec![("Name","VARCHAR"),("Engine","VARCHAR"),("Rows","BIGINT"),("Data_length","BIGINT"),("Collation","VARCHAR")], rows, lsn))
}

pub async fn execute_show_triggers(ctx: &ExecCtx<'_>, tx: Option<&Transaction>, db_opt: Option<&str>, like: Option<&str>, lsn: Lsn) -> DbResult<ExecutionOutput> {
    let db = db_opt.unwrap_or(ctx.database);
    let trigs = ctx.catalog.list_triggers_at(ctx.tenant.tenant_id, db, tx, ctx.catalog_as_of()).await?;
    let mut rows = Vec::new();
    for tr in trigs {
        if !ctx.tenant.can_see_table(db, &tr.table_name) || !match_show_like(&tr.table_name, like) { continue; }
        rows.push(vec![
            Datum::String(tr.name), Datum::String(format!("{:?}", tr.event).to_ascii_uppercase()),
            Datum::String(tr.table_name), Datum::String(tr.body_sql),
            Datum::String(format!("{:?}", tr.timing).to_ascii_uppercase()),
        ]);
    }
    Ok(simple_out(vec![("Trigger","VARCHAR"),("Event","VARCHAR"),("Table","VARCHAR"),("Statement","TEXT"),("Timing","VARCHAR")], rows, lsn))
}

pub fn execute_show_variables(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let vars = [
        ("version", "8.0.36-SimpleDB-1.3.0".to_string()),
        ("version_comment", "SimpleDB Cloud-Native OLTP SQL & JSON Database".to_string()),
        ("character_set_server", "utf8mb4".to_string()),
        ("character_set_client", "utf8mb4".to_string()),
        ("character_set_connection", "utf8mb4".to_string()),
        ("character_set_results", "utf8mb4".to_string()),
        ("collation_server", "utf8mb4_bin".to_string()),
        ("collation_connection", "utf8mb4_bin".to_string()),
        ("transaction_isolation", "REPEATABLE-READ".to_string()),
        ("autocommit", "ON".to_string()),
        ("sql_mode", "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION".to_string()),
        ("max_execution_time", ctx.tenant.quota.max_query_timeout_ms.to_string()),
        ("max_query_memory_bytes", ctx.tenant.quota.max_query_memory_bytes.to_string()),
        ("max_tenant_memory_bytes", ctx.tenant.quota.max_tenant_memory_bytes.to_string()),
        ("max_scan_rows", ctx.tenant.quota.max_scan_rows.to_string()),
        ("lower_case_table_names", "1".to_string()),
        ("time_zone", "UTC".to_string()),
    ];
    let rows = vars
        .into_iter()
        .filter(|(k, _)| match_show_like(k, like))
        .map(|(k, v)| vec![Datum::String(k.into()), Datum::String(v)])
        .collect();
    simple_out(vec![("Variable_name", "VARCHAR"), ("Value", "VARCHAR")], rows, lsn)
}

pub fn execute_show_status(ctx: &ExecCtx<'_>, like: Option<&str>, lsn: Lsn) -> ExecutionOutput {
    let snap = ctx.engine.metrics_snapshot();
    let pairs = [
        ("Visible_lsn", snap.visible_lsn.to_string()),
        ("Durable_lsn", snap.durable_lsn.to_string()),
        ("Writer_epoch", snap.writer_epoch.to_string()),
        ("Manifest_id", snap.manifest_id.to_string()),
        ("Active_memtable_bytes", snap.active_memtable_bytes.to_string()),
        ("L0_sst_count", snap.l0_sst_count.to_string()),
        ("L1_sst_count", snap.l1_sst_count.to_string()),
        ("L2_plus_sst_count", snap.l2_plus_sst_count.to_string()),
        ("Group_commit_batches", snap.group_commit_batches.to_string()),
        ("Group_commit_txns", snap.group_commit_txns.to_string()),
        ("Object_store_gets", snap.object_store.gets.to_string()),
        ("Object_store_puts", (snap.object_store.puts + snap.object_store.conditional_puts).to_string()),
    ];
    let rows = pairs
        .into_iter()
        .filter(|(k, _)| match_show_like(k, like))
        .map(|(k, v)| vec![Datum::String(k.into()), Datum::String(v)])
        .collect();
    simple_out(vec![("Variable_name", "VARCHAR"), ("Value", "VARCHAR")], rows, lsn)
}
