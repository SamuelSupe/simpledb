//! DDL execution: CREATE TABLE, ALTER TABLE, constraints, and column rewrites.
use super::*;
use simpledb_catalog::PartitionSpec;
use simpledb_common::codec::encode_seq_key;

fns! {
    pub(super) fn is_pk_col(s: &Schema, name: &str) -> bool { s.primary_key.iter().any(|p| eq_ci(p, name)) }
    pub(super) fn fk_refs_table_col(f: &ForeignKeyDef, tbl: &str, col: Option<&str>) -> bool {
        eq_ci(&f.ref_table, tbl) && col.is_none_or(|c| f.ref_columns.iter().any(|rc| eq_ci(rc, c)))
    }
    pub(super) fn expr_idx_refs_col(i: &Idx, col: &str) -> bool {
        matches!(&i.kind, Ik::Functional { expr_sql } | Ik::MultiValued { expr_sql, .. } if expr_sql_refs_col(expr_sql, col))
    }
    pub(super) fn index_refs_col(i: &Idx, col: &str) -> bool { i.columns.iter().any(|c| eq_ci(c, col)) || expr_idx_refs_col(i, col) }
    pub(super) fn mk_check(name: Option<Ident>, pfx: &str, n: usize, expr: &E, enforced: Option<bool>) -> CheckConstraintDef {
        let name = name.map_or_else(|| format!("chk_{pfx}_{n}"), |id| ident_name(&id));
        CheckConstraintDef { name, expr_sql: format_mysql_node(expr), enforced: enforced.unwrap_or(true) }
    }
    pub(super) fn mk_index(index_id: u32, name: String, columns: Vec<String>, is_unique: bool, kind: Ik) -> Idx {
        Idx { index_id, name, columns, is_unique, is_global: false, kind, state: Is::Ready, col_desc: Vec::new(), prefix_lens: Vec::new(), visible: true }
    }
    pub(super) fn mk_index_ext(
        index_id: u32, name: String, columns: Vec<String>, is_unique: bool, kind: Ik, col_desc: Vec<bool>, prefix_lens: Vec<Option<u32>>,
    ) -> Idx {
        Idx { index_id, name, columns, is_unique, is_global: false, kind, state: Is::Ready, col_desc, prefix_lens, visible: true }
    }
    fn normalize_charset_name(cs: &str) -> String {
        let s = cs.trim().trim_matches(['`', '\'']).to_ascii_lowercase();
        match s.as_str() {
            "utf8" | "utf8mb3" => "utf8mb4".into(),
            _ => s,
        }
    }
    pub(super) fn check_charset_collation_compat(charset: &str, coll: Coll) -> Res<()> {
        let norm_cs = normalize_charset_name(charset);
        let coll_cs = normalize_charset_name(coll.charset());
        ensure!(
            norm_cs == coll_cs,
            DbError::UnknownCollation(format!(
                "COLLATION '{}' is not valid for CHARACTER SET '{}'",
                coll.sql_name(),
                charset.trim().trim_matches(['`', '\''])
            ))
        );
        Ok(())
    }
    fn extract_option_str(e: &E) -> String {
        match e {
            E::Value(v) => match &v.value {
                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
                other => other.to_string(),
            },
            E::Identifier(id) => ident_name(id),
            E::CompoundIdentifier(ids) => ids.iter().map(ident_name).collect::<Vec<_>>().join("."),
            other => other.to_string().trim_matches(['`', '\'', '"']).to_owned(),
        }
    }
    fn parse_on_update_precision(dt: &Dt, e: &E) -> Res<u8> {
        let ts = matches!(dt, Dt::Timestamp | Dt::DateTime | Dt::TimestampFsp(_) | Dt::DateTimeFsp(_));
        let raw = uc(&e.to_string()).replace(' ', "");
        let parsed = ts.then(|| match raw.as_str() {
            "CURRENT_TIMESTAMP" | "CURRENT_TIMESTAMP()"
            | "NOW()" | "LOCALTIME" | "LOCALTIME()"
            | "LOCALTIMESTAMP" | "LOCALTIMESTAMP()" => Some(0),
            s => {
                for pfx in ["CURRENT_TIMESTAMP(", "NOW(", "LOCALTIME(", "LOCALTIMESTAMP("] {
                    if let Some(rest) = s.strip_prefix(pfx).and_then(|r| r.strip_suffix(')')) {
                        return rest.parse::<u8>().ok().filter(|&p| p <= 6);
                    }
                }
                None
            }
        });
        parsed.flatten().ok_or_else(|| sem_err!("invalid ON UPDATE {e} for {dt}"))
    }
    /// InnoDB automatically creates a non-unique B-Tree index on the child table's FK columns
    /// when no existing PRIMARY KEY or B-Tree index has those columns as an unprefixed leading prefix.
    fn has_supporting_fk_index(pk: &[String], has_implicit_rowid: bool, indexes: &[Idx], fk_cols: &[String]) -> bool {
        if fk_cols.is_empty() { return true; }
        let prefix_match = |cols: &[String]| {
            cols.len() >= fk_cols.len() && fk_cols.iter().zip(cols.iter()).all(|(a, b)| eq_ci(a, b))
        };
        if !has_implicit_rowid && prefix_match(pk) { return true; }
        indexes.iter().any(|idx| {
            idx.state == Is::Ready
                && matches!(idx.kind, Ik::BTree)
                && prefix_match(&idx.columns)
                && (0..fk_cols.len()).all(|i| idx.col_prefix_len(i).is_none())
        })
    }
    fn ensure_fk_child_index(
        pk: &[String], has_implicit_rowid: bool, indexes: &mut Vec<Idx>, next_iid: &mut u32, fk: &ForeignKeyDef,
    ) -> Option<Idx> {
        if has_supporting_fk_index(pk, has_implicit_rowid, indexes, &fk.columns) {
            return None;
        }
        let mut name = fk.name.clone();
        if eq_ci(&name, "PRIMARY") || indexes.iter().any(|i| eq_ci(&i.name, &name)) {
            name = format!("idx_{}", fk.name);
        }
        let mut suffix = 1u32;
        while indexes.iter().any(|i| eq_ci(&i.name, &name)) {
            name = format!("idx_{}_{suffix}", fk.name);
            suffix += 1;
        }
        let idx = mk_index(*next_iid, name, fk.columns.clone(), false, Ik::BTree);
        *next_iid += 1;
        indexes.push(idx.clone());
        Some(idx)
    }
    fn ddl_sql_type_to_data_type(dt: &AstDt) -> Res<Dt> {
        match dt {
            AstDt::MediumInt(_) => Ok(Dt::MediumInt),
            AstDt::MediumIntUnsigned(_) => Ok(Dt::UnsignedMediumInt),
            AstDt::Binary(n) => {
                let len = n.unwrap_or(1);
                ensure!(len <= 255, sem_err!("BINARY length {len} exceeds maximum 255"));
                Ok(Dt::Binary(len as u32))
            }
            AstDt::Varbinary(n) => {
                let len = match n {
                    Some(sqlparser::ast::BinaryLength::IntegerLength { length }) => *length,
                    _ => 65_535,
                };
                ensure!(len <= 65_535, sem_err!("VARBINARY length {len} exceeds maximum 65535"));
                Ok(Dt::Varbinary(len as u32))
            }
            other => sql_type_to_data_type(other),
        }
    }
    fn data_type_to_ast_dt(dt: &Dt) -> AstDt {
        use sqlparser::ast::{BinaryLength, CharacterLength, EnumMember, ExactNumberInfo, TimezoneInfo};
        match dt {
            Dt::Boolean => AstDt::Boolean,
            Dt::TinyInt => AstDt::TinyInt(None),
            Dt::SmallInt => AstDt::SmallInt(None),
            Dt::MediumInt => AstDt::MediumInt(None),
            Dt::Int => AstDt::Int(None),
            Dt::BigInt => AstDt::BigInt(None),
            Dt::UnsignedTinyInt => AstDt::TinyIntUnsigned(None),
            Dt::UnsignedSmallInt => AstDt::SmallIntUnsigned(None),
            Dt::UnsignedMediumInt => AstDt::MediumIntUnsigned(None),
            Dt::UnsignedInt => AstDt::IntUnsigned(None),
            Dt::UnsignedBigInt => AstDt::BigIntUnsigned(None),
            Dt::Float => AstDt::Float(ExactNumberInfo::None),
            Dt::Double => AstDt::Double(ExactNumberInfo::None),
            Dt::Decimal { precision, scale } => {
                AstDt::Decimal(ExactNumberInfo::PrecisionAndScale(u64::from(*precision), i64::from(*scale)))
            }
            Dt::Varchar(Some(n)) => AstDt::Varchar(Some(CharacterLength::IntegerLength {
                length: u64::from(*n),
                unit: None,
            })),
            Dt::Varchar(None) => AstDt::Varchar(None),
            Dt::Text => AstDt::Text,
            Dt::Binary(n) => AstDt::Binary(Some(u64::from(*n))),
            Dt::Varbinary(n) => AstDt::Varbinary(Some(BinaryLength::IntegerLength { length: u64::from(*n) })),
            Dt::Blob => AstDt::Blob(None),
            Dt::Date => AstDt::Date,
            Dt::DateTime => AstDt::Datetime(None),
            Dt::DateTimeFsp(p) => AstDt::Datetime(Some(u64::from(*p))),
            Dt::Timestamp => AstDt::Timestamp(None, TimezoneInfo::None),
            Dt::TimestampFsp(p) => AstDt::Timestamp(Some(u64::from(*p)), TimezoneInfo::None),
            Dt::Time => AstDt::Time(None, TimezoneInfo::None),
            Dt::TimeFsp(p) => AstDt::Time(Some(u64::from(*p)), TimezoneInfo::None),
            Dt::Year => AstDt::Custom(
                ObjectName(vec![sqlparser::ast::ObjectNamePart::Identifier(Ident::new("YEAR"))]),
                Vec::new(),
            ),
            Dt::Bit(m) => AstDt::Bit(Some(u64::from(*m))),
            Dt::Json => AstDt::JSON,
            Dt::Enum(ms) if !ms.is_empty() => AstDt::Enum(
                ms.iter().map(|s| EnumMember::Name(s.clone())).collect(),
                None,
            ),
            Dt::Enum(_) => AstDt::Text,
        }
    }
    pub(super) fn infer_dt_from_meta_and_rows(meta_ty: &str, rows: &[Row], col_idx: usize) -> AstDt {
        // 1. Prefer concrete type metadata from the SELECT's `ColumnMeta` (preserving exact
        //    `DECIMAL(M,D)`, `VARCHAR(N)`, `DATE`, `TIME`, `DATETIME`, `BIGINT`, etc. even on empty results!).
        if let Some(dt) = parse_col_meta_data_type(meta_ty) {
            // If `ColumnMeta` carries `ENUM(...)` members, parse them cleanly; otherwise `Text`.
            if matches!(dt, Dt::Enum(ref ms) if ms.is_empty()) {
                if let Some(inner) = meta_ty
                    .find('(')
                    .and_then(|o| meta_ty.rfind(')').map(|c| &meta_ty[o + 1..c]))
                    && !inner.trim().is_empty()
                {
                    let members: Vec<String> = inner
                        .split(',')
                        .map(|s| s.trim().trim_matches('\'').replace("''", "'"))
                        .filter(|s| !s.is_empty())
                        .collect();
                    if !members.is_empty() {
                        return data_type_to_ast_dt(&Dt::Enum(members));
                    }
                }
                return AstDt::Text;
            }
            return data_type_to_ast_dt(&dt);
        }
        // 2. Fallback to inspecting actual result rows when `meta_ty` is empty/`ANY`/`NULL`.
        let mut max_dec_int = 0u8;
        let mut max_dec_scale = 0u8;
        let mut saw_dec = false;
        let mut first_non_dec: Option<AstDt> = None;
        for r in rows {
            let Some(d) = r.get(col_idx) else { continue };
            match d {
                D::Null => continue,
                D::Decimal(dec) => {
                    saw_dec = true;
                    let sc = dec.scale().min(30) as u8;
                    let s = dec.to_string();
                    let int_len = s
                        .split('.')
                        .next()
                        .unwrap_or("")
                        .trim_start_matches('-')
                        .len()
                        .min(65) as u8;
                    max_dec_int = max_dec_int.max(int_len);
                    max_dec_scale = max_dec_scale.max(sc);
                }
                D::WideDecimal(w) => {
                    saw_dec = true;
                    let sc = w.fractional_digit_count().clamp(0, 30) as u8;
                    let int_d = (w.digits() as i64 - w.fractional_digit_count()).clamp(1, 65) as u8;
                    max_dec_int = max_dec_int.max(int_d);
                    max_dec_scale = max_dec_scale.max(sc);
                }
                other if first_non_dec.is_none() => {
                    first_non_dec = Some(match other {
                        D::Bool(_) => AstDt::Boolean,
                        D::Int64(_) => AstDt::BigInt(None),
                        D::UInt64(_) => AstDt::BigIntUnsigned(None),
                        D::Float64(_) => AstDt::Double(sqlparser::ast::ExactNumberInfo::None),
                        D::Date(_) => AstDt::Date,
                        D::Timestamp(_) => AstDt::Timestamp(None, sqlparser::ast::TimezoneInfo::None),
                        D::Time(_) => AstDt::Time(None, sqlparser::ast::TimezoneInfo::None),
                        D::Bytes(_) => AstDt::Blob(None),
                        D::Jsonb(_) => AstDt::JSON,
                        D::String(_) | D::Enum(..) => AstDt::Text,
                        D::Null | D::Decimal(_) | D::WideDecimal(_) => unreachable!(),
                    });
                }
                _ => {}
            }
        }
        if saw_dec {
            let prec = max_dec_int.saturating_add(max_dec_scale).clamp(max_dec_scale + 1, 65);
            return AstDt::Decimal(sqlparser::ast::ExactNumberInfo::PrecisionAndScale(
                u64::from(prec),
                i64::from(max_dec_scale),
            ));
        }
        first_non_dec.unwrap_or(AstDt::Text)
    }
}
items! {
    pub(super) type PendingFk = (Option<String>, Vec<String>, sqlparser::ast::ForeignKeyConstraint);
    pub(super) type ColExtra<'a> = (&'a mut Vec<CheckConstraintDef>, &'a mut Vec<PendingFk>);
    pub(super) type ColOptIn<'a> = (&'a str, &'a Dt, Coll, bool, bool);
    #[derive(Default)]
    pub(super) struct ParsedColOpts {
        nullable: bool, def_sql: Option<String>, on_upd: Option<u8>, auto_inc: bool,
        is_pk: bool, is_uk: bool, generated: Option<GeneratedColumnDef>, collation: Coll, explicit_coll: bool,
        comment: Option<String>,
    }
}
fns! {
    fn fk_type_family(dt: &Dt) -> u8 {
        match dt {
            Dt::TinyInt | Dt::SmallInt | Dt::MediumInt | Dt::Int | Dt::BigInt => 1,
            Dt::UnsignedTinyInt | Dt::UnsignedSmallInt | Dt::UnsignedMediumInt | Dt::UnsignedInt | Dt::UnsignedBigInt => 2,
            Dt::Varchar(_) | Dt::Text => 3,
            Dt::Binary(_) | Dt::Varbinary(_) | Dt::Blob => 4,
            Dt::Float | Dt::Double => 5,
            Dt::Decimal { .. } => 6,
            Dt::Date | Dt::DateTime | Dt::Timestamp | Dt::DateTimeFsp(_) | Dt::TimestampFsp(_) => 7,
            Dt::Time | Dt::TimeFsp(_) => 8,
            Dt::Boolean => 9,
            Dt::Bit(_) => 10,
            Dt::Year => 11,
            Dt::Enum(_) => 12,
            Dt::Json => 13,
        }
    }
    fn fk_modify_types_compatible(a: &Dt, b: &Dt) -> bool {
        a == b || fk_type_family(a) == fk_type_family(b)
    }
    pub(super) fn parse_col_opts(
        (cname, dt, coll, is_pk, allow_ai): ColOptIn<'_>, opts: impl IntoIterator<Item = (Option<Ident>, Co)>, mut extra: Option<ColExtra<'_>>,
    ) -> Res<ParsedColOpts> {
        let mut o = ParsedColOpts { nullable: !is_pk, collation: coll, ..Default::default() };
        let mut explicit_charset: Option<(String, Coll)> = None;
        let mut explicit_collation: Option<Coll> = None;
        for (name, opt) in opts {
            match opt {
                Co::Null if !is_pk => o.nullable = true,
                Co::Null => {}
                Co::CharacterSet(cs) => {
                    let cs_str = cs.to_string();
                    let def_c = crate::session::default_collation_for_charset(&cs_str)?;
                    explicit_charset = Some((cs_str, def_c));
                }
                Co::Comment(c) => o.comment = Some(c),
                Co::NotNull => o.nullable = false,
                Co::Default(e) => o.def_sql = Some(format_mysql_node(&e)),
                Co::OnUpdate(e) => {
                    o.on_upd = Some(parse_on_update_precision(dt, &e)?);
                }
                Co::Collation(c) => {
                    explicit_collation = Some(Coll::try_from_name(&c.to_string())?);
                }
                // BUG-38: Never match AUTO_INCREMENT via `.to_string().contains(...)`.
                Co::DialectSpecific(toks)
                    if allow_ai && toks.iter().any(|t| eq_ci(&t.to_string(), "AUTO_INCREMENT")) => { o.auto_inc = true; }
                Co::Identity(_) if allow_ai => o.auto_inc = true,
                Co::PrimaryKey(_) if extra.is_some() => (o.is_pk, o.nullable) = (true, false),
                Co::Unique(_) if extra.is_some() => o.is_uk = true,
                Co::Check(chk) if extra.is_some() => {
                    let chks = &mut extra.as_mut().unwrap().0;
                    chks.push(mk_check(name, cname, chks.len() + 1, &chk.expr, chk.enforced));
                }
                Co::ForeignKey(fk) if extra.is_some() => {
                    let n = name.map(|x| ident_name(&x));
                    extra.as_mut().unwrap().1.push((n, vec![cname.into()], fk));
                }
                Co::Generated { generation_expr: Some(ge), generation_expr_mode,.. } if extra.is_some() => {
                    let stored = generation_expr_mode.is_some_and(|m| uc(&format!("{m:?}")).contains("STORED"));
                    o.generated = Some(GeneratedColumnDef { expr_sql: format_mysql_node(&ge), stored });
                }
                _ if extra.is_some() => {}
                other => return Err(unsup!("ALTER TABLE column option: {other}")),
            }
        }
        match (explicit_charset, explicit_collation) {
            (Some((cs, _)), Some(c)) => {
                check_charset_collation_compat(&cs, c)?;
                (o.collation, o.explicit_coll) = (c, true);
            }
            (Some((_, def_c)), None) => {
                (o.collation, o.explicit_coll) = (def_c, true);
            }
            (None, Some(c)) => {
                (o.collation, o.explicit_coll) = (c, true);
            }
            (None, None) => {}
        }
        if o.auto_inc {
            ensure!(
                matches!(
                    dt,
                    Dt::TinyInt | Dt::SmallInt | Dt::MediumInt | Dt::Int | Dt::BigInt
                        | Dt::UnsignedTinyInt | Dt::UnsignedSmallInt | Dt::UnsignedMediumInt
                        | Dt::UnsignedInt | Dt::UnsignedBigInt
                ),
                sem_err!("incorrect column specifier for column '{cname}': AUTO_INCREMENT requires an integer type")
            );
            ensure!(o.generated.is_none(), sem_err!("generated column '{cname}' cannot be AUTO_INCREMENT"));
        }
        Ok(o)
    }
    pub(super) fn make_col_def(col_id: u16, name: String, data_type: Dt, sdt: &AstDt, o: ParsedColOpts) -> Col {
        let declared_type = matches!(
            sdt,
            AstDt::Char(_)
                | AstDt::Character(_)
                | AstDt::TinyText
                | AstDt::MediumText
                | AstDt::LongText
                | AstDt::TinyBlob
                | AstDt::MediumBlob
                | AstDt::LongBlob
                | AstDt::Binary(_)
                | AstDt::Varbinary(_)
                | AstDt::FloatUnsigned(_)
                | AstDt::RealUnsigned
                | AstDt::DoubleUnsigned(_)
                | AstDt::DoublePrecisionUnsigned
                | AstDt::DecimalUnsigned(_)
                | AstDt::DecUnsigned(_)
                | AstDt::Zerofill(_)
        )
        .then(|| sdt.to_string()); Col {
            col_id, name, data_type, declared_type,
            nullable: o.nullable, default_expr_sql: o.def_sql, on_update_precision: o.on_upd, auto_increment: o.auto_inc,
            generated: o.generated, collation: o.collation, comment: o.comment,
        }
    }
}
pub(super) type FkSelf<'a> = (&'a str, &'a [String], &'a [Col]);
afns! {
    pub(super) async fn resolve_fk(ctx: &Ctx<'_>, tx: &Tx, s: FkSelf<'_>, f: PendingFk) -> Res<ForeignKeyDef> {
        let ((self_table, self_pks, self_cols), (opt_name, cols, fk)) = (s, f); let has_self = |n: &str| self_cols.iter().any(|c| eq_ci(&c.name, n));
        for fc in &cols { ensure!(has_self(fc), DbError::ColumnNotFound(fc.clone())); }
        let (fk_db, ref_table) = resolve_db_and_table(ctx.database, &fk.foreign_table)?;
        check_not_internal_gidx(&ref_table)?;
        ensure!(eq_ci(&fk_db, ctx.database), unsup!("cross-database FOREIGN KEY is not supported"));
        ctx.priv_check(ctx.database, Some(&ref_table), P::Select)?; let is_self = eq_ci(&ref_table, self_table);
        let parent = if is_self { None } else { ctx.catalog.get_table_arc(ctx.tid(), ctx.database, &ref_table, Some(tx)).await? };
        let ref_columns: Vec<String> = if !fk.referred_columns.is_empty() {
            fk.referred_columns.iter().map(ident_name).collect()
        } else if is_self && !self_pks.is_empty() { self_pks.to_vec() } else if let Some(ref p) = parent && !p.has_implicit_rowid
        { p.primary_key.clone() } else { cols.clone() }; let (cl, rl) = (cols.len(), ref_columns.len());
        ensure!(rl == cl, sem_err!("FOREIGN KEY column count ({cl}) != referenced column count ({rl})")); for rc in &ref_columns {
            if let Some(ref p) = parent {
                ensure!(p.column_index(rc).is_some(), DbError::ColumnNotFound(format!("{}.{rc}", p.name)));
            } else if is_self { ensure!(has_self(rc), DbError::ColumnNotFound(rc.clone())); }
        }
        let act = |a| -> Res<ReferentialAction> {
            match a {
                Some(sqlparser::ast::ReferentialAction::Cascade) => Ok(ReferentialAction::Cascade),
                Some(sqlparser::ast::ReferentialAction::SetNull) => Ok(ReferentialAction::SetNull),
                Some(sqlparser::ast::ReferentialAction::NoAction) => Ok(ReferentialAction::NoAction),
                Some(sqlparser::ast::ReferentialAction::SetDefault) => {
                    Err(unsup!("FOREIGN KEY ON DELETE/UPDATE SET DEFAULT is not supported"))
                }
                _ => Ok(ReferentialAction::Restrict),
            }
        };
        let name = opt_name.unwrap_or_else(|| format!("fk_{self_table}_{}", cols.join("_")));
        let (on_delete, on_update) = (act(fk.on_delete)?, act(fk.on_update)?);
        Ok(ForeignKeyDef { name, columns: cols, ref_table, ref_columns, on_delete, on_update })
    }
}
fns! {
    fn primary_key_columns(pk: &sqlparser::ast::PrimaryKeyConstraint) -> Vec<String> {
        pk.columns.iter().map(|c| match &c.column.expr {
            E::Identifier(id) => ident_name(id),
            expr => expr.to_string(),
        }).collect()
    }
    pub(super) fn check_idx_cols(cols: &[String], what: &str, columns: &[Col]) -> Res<()> {
        for (i, icn) in cols.iter().enumerate() {
            ensure!(columns.iter().any(|c| eq_ci(&c.name, icn)), DbError::ColumnNotFound(icn.clone()));
            ensure!(!cols[..i].iter().any(|p| eq_ci(p, icn)), sem_err!("duplicate column '{icn}' in {what}"));
        }
        Ok(())
    }
    pub(super) fn index_from_constraint(c: Tc, columns: &[Col], next_id: u32) -> Res<Idx> {
        let (name, keys, unique, inverted) = match c {
            Tc::Unique(uk) => (uk.name.or(uk.index_name), uk.columns, true, None), Tc::Index(ic) => {
                let is_inv = |s: String| { let u = uc(&s); u.contains("INVERTED") || u.contains("GIN") };
                let inv = (ic.index_type.as_ref().is_some_and(|t| is_inv(t.to_string())) || ic.index_options.iter().any(|o| is_inv(o.to_string())))
                .then(|| parse_inverted_index_options(&ic.index_options)).transpose()?; (ic.name, ic.columns, false, inv)
            }
            Tc::FulltextOrSpatial(_) => return Err(unsup!("FULLTEXT and SPATIAL indexes are not supported")),
            other => return Err(unsup!("ALTER TABLE ADD CONSTRAINT {other}")),
        };
        let single_non_col = inverted.is_none() && keys.len() == 1 && crate::row_io::extract_col_and_prefix(columns, &keys[0].column.expr).is_none();
        let (kind, cols, col_desc, prefix_lens) = if single_non_col {
            let key = &keys[0];
            let (k, cs) = match &key.column.expr {
                E::Nested(i) => classify_functional_or_mv_index(i)?,
                other => classify_functional_or_mv_index(other)?,
            };
            (k, cs, Vec::new(), Vec::new())
        } else {
            let mut cols = Vec::with_capacity(keys.len());
            let mut descs = Vec::with_capacity(keys.len());
            let mut pfxs = Vec::with_capacity(keys.len());
            for k in &keys {
                let (cn, plen) = crate::row_io::extract_col_and_prefix(columns, &k.column.expr)
                    .unwrap_or_else(|| (k.column.expr.to_string().trim_matches('`').into(), None));
                cols.push(cn);
                descs.push(matches!(k.column.options.sort, Some(OrderBySort::Desc)));
                pfxs.push(plen);
            }
            let cd = if descs.iter().any(|&b| b) { descs } else { Vec::new() };
            let pl = if pfxs.iter().any(Option::is_some) { pfxs } else { Vec::new() };
            (inverted.map_or(Ik::BTree, Ik::Inverted), cols, cd, pl)
        }; let label = if unique { "UNIQUE constraint" } else { "INDEX" };
        check_idx_cols(&cols, label, columns)?; let bad_mv = unique && matches!(kind, Ik::MultiValued { .. });
        ensure!(!bad_mv, unsup!("UNIQUE is not supported on multi-valued indexes")); if matches!(kind, Ik::Inverted(_)) {
            let [col] = cols.as_slice() else { return Err(unsup!("inverted index must reference a single JSON column")); };
            let cd = columns.iter().find(|c| eq_ci(&c.name, col)).unwrap();
            let err = sem_err!("inverted index requires a JSON column, got {} for '{col}'", cd.data_type); ensure!(cd.data_type == Dt::Json, err);
        }
        let pfx = if unique { "uk" } else { "idx" }; let nm = name.map_or_else(|| format!("{pfx}_{next_id}"), |n| ident_name(&n));
        Ok(mk_index_ext(next_id, nm, cols, unique, kind, col_desc, prefix_lens))
    }
    pub(super) fn parse_auto_increment(value: &Value) -> Res<u64> {
        if let Value::Number(s, _) = value && let Ok(n) = s.parse::<u64>()
        { return Ok(n.max(1)); }
        Err(sem_err!("invalid AUTO_INCREMENT value '{value}' (must be a non-negative integer)"))
    }
    fn parse_table_options(opts: &[sqlparser::ast::SqlOption]) -> Res<(Option<Coll>, Option<u64>, Option<String>)> {
        let (mut explicit_cs, mut explicit_coll, mut ai_start, mut tbl_comment) = (None::<(String, Coll)>, None::<Coll>, None::<u64>, None::<String>);
        for opt in opts {
            match opt {
                sqlparser::ast::SqlOption::KeyValue { key, value } => {
                    let k = uc(&key.to_string()).replace('`', "");
                    match k.as_str() {
                        "COLLATE" | "DEFAULT COLLATE" => {
                            let val_s = extract_option_str(value);
                            explicit_coll = Some(Coll::try_from_name(&val_s)?);
                        }
                        "CHARSET" | "DEFAULT CHARSET" | "CHARACTER SET" | "DEFAULT CHARACTER SET" => {
                            let val_s = extract_option_str(value);
                            let def_c = crate::session::default_collation_for_charset(&val_s)?;
                            explicit_cs = Some((val_s, def_c));
                        }
                        "AUTO_INCREMENT" => {
                            let E::Value(v) = value else { return Err(sem_err!("invalid AUTO_INCREMENT value '{value}'")); };
                            ai_start = Some(parse_auto_increment(&v.value)?);
                        }
                        "COMMENT" => {
                            tbl_comment = Some(extract_option_str(value));
                        }
                        _ => {}
                    }
                }
                sqlparser::ast::SqlOption::Comment(c) => {
                    tbl_comment = Some(match c {
                        sqlparser::ast::CommentDef::WithEq(s) | sqlparser::ast::CommentDef::WithoutEq(s) => s.clone(),
                    });
                }
                _ => {}
            }
        }
        let resolved_coll = match (explicit_cs, explicit_coll) {
            (Some((cs, _)), Some(c)) => {
                check_charset_collation_compat(&cs, c)?;
                Some(c)
            }
            (Some((_, def_c)), None) => Some(def_c),
            (None, Some(c)) => Some(c),
            (None, None) => None,
        };
        Ok((resolved_coll, ai_start, tbl_comment))
    }
    /// Apply a table-level MySQL `ALTER TABLE` option (e.g. `COMMENT`, `COLLATE`, `DEFAULT CHARSET`,
    /// `ENGINE`, `ROW_FORMAT`, `ENABLE KEYS`, `DISABLE KEYS`). Returns `Ok(true)` if schema metadata changed.
    pub fn apply_alter_table_option(schema: &mut Schema, key: &str, value: Option<&str>) -> Res<bool> {
        let k = uc(key).trim().replace('`', "");
        match k.as_str() {
            "COMMENT" => {
                schema.comment = value.map(ToOwned::to_owned);
                Ok(true)
            }
            "COLLATE" | "DEFAULT COLLATE" => {
                let v = value.ok_or_else(|| sem_err!("ALTER TABLE COLLATE requires a collation name"))?;
                schema.default_collation = Coll::try_from_name(v)?;
                Ok(true)
            }
            "CHARSET" | "DEFAULT CHARSET" | "CHARACTER SET" | "DEFAULT CHARACTER SET" => {
                let v = value.ok_or_else(|| sem_err!("ALTER TABLE CHARSET requires a character set name"))?;
                schema.default_collation = crate::session::default_collation_for_charset(v)?;
                Ok(true)
            }
            "ENGINE" => {
                if let Some(v) = value {
                    let eng = v.trim().trim_matches(['`', '\'', '"']);
                    let ok = eq_ci(eng, "InnoDB")
                        || eq_ci(eng, "SimpleDB")
                        || eq_ci(eng, "SimpleDB-LSM")
                        || eq_ci(eng, "MEMORY")
                        || eq_ci(eng, "MyISAM");
                    ensure!(ok, unsup!("unsupported storage engine '{eng}'"));
                    if !eq_ci(eng, "SimpleDB") && !eq_ci(eng, "SimpleDB-LSM") {
                        crate::session::push_warning(simpledb_common::SqlWarning::note(
                            1286,
                            format!("Storage engine '{eng}' accepted as compatibility no-op; SimpleDB-LSM remains active"),
                        ));
                    }
                }
                Ok(false)
            }
            "ROW_FORMAT" | "STATS_PERSISTENT" | "STATS_AUTO_RECALC" | "STATS_SAMPLE_PAGES"
            | "PACK_KEYS" | "CHECKSUM" | "DELAY_KEY_WRITE" | "COMPRESSION" | "ENCRYPTION"
            | "KEY_BLOCK_SIZE" | "AVG_ROW_LENGTH" | "MIN_ROWS" | "MAX_ROWS"
            | "ENABLE KEYS" | "DISABLE KEYS" | "FORCE" => Ok(false),
            _ => Err(unsup!("ALTER TABLE option '{key}'")),
        }
    }
}
afns! {
    /// Stage an exact AUTO_INCREMENT next value (`floor >= max(col) + 1`), allowing lowering
    /// as well as raising while staying transactionally consistent and invalidating caches.
    async fn set_table_auto_increment(ctx: &Ctx<'_>, tx: &mut Tx, schema: &Schema, requested_next: u64) -> Res<()> {
        let ai_col = schema.visible_columns()
            .into_iter().find_map(|(i, c)| c.auto_increment.then_some(i))
            .or_else(|| schema.columns.iter().position(|c| c.auto_increment));
        let Some(ci) = ai_col else { return Ok(()); };
        let floor = requested_next.max(max_auto_inc(ctx, tx, schema, ci).await?.saturating_add(1)).max(1);
        let tid_tenant = ctx.tid();
        let table_id = schema.table_id;
        let persisted_hi = floor.saturating_sub(1);
        tx.put_metadata_unchecked(
            ctx.lock_mgr,
            encode_seq_key(tid_tenant, table_id),
            Bytes::copy_from_slice(&persisted_hi.to_le_bytes()),
        ).await?;
        let cat = ctx.catalog.clone();
        cat.invalidate_table_caches(tid_tenant, table_id);
        tx.on_session_change(move |_| {
            cat.invalidate_table_caches(tid_tenant, table_id);
        });
        Ok(())
    }
    async fn rebuild_table_pk(ctx: &Ctx<'_>, tx: &mut Tx, schema: &mut Schema, new_pk: Option<Vec<String>>) -> Res<()> {
        let pfx = ctx.row_pfx(schema.table_id);
        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
        let mut all_rows = Vec::new();
        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
            for (rk, rv) in pg {
                let row = ctx.dec_row(Some(tx), schema, &rk[pfx.len()..], &rv).await?;
                ctx.charge_row(&row)?;
                all_rows.push(row);
            }
        }
        crate::table_data::clear(ctx, tx, schema.table_id).await?;
        if let Some(pk_cols) = new_pk {
            // Drop implicit _rowid column if present
            let rowid_pos = schema.has_implicit_rowid.then(|| schema.column_index("_rowid")).flatten();
            if let Some(rp) = rowid_pos {
                schema.columns.remove(rp);
                for r in &mut all_rows { if rp < r.len() { r.remove(rp); } }
            }
            for p in &pk_cols {
                let ci = schema.column_index(p).ok_or_else(|| DbError::ColumnNotFound(p.clone()))?;
                for r in &all_rows { ensure!(!r[ci].is_null(), DbError::NotNullViolation(p.clone())); }
                schema.columns[ci].nullable = false;
            }
            schema.primary_key = pk_cols;
            schema.has_implicit_rowid = false;
        } else {
            // Add implicit _rowid column
            let rid = schema.next_col_id;
            schema.next_col_id = rid.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?;
            let o = ParsedColOpts { collation: Coll::Utf8mb4Bin, auto_inc: true, ..Default::default() };
            schema.columns.push(make_col_def(rid, "_rowid".into(), Dt::BigInt, &AstDt::BigInt(None), o));
            schema.primary_key = vec!["_rowid".into()];
            schema.has_implicit_rowid = true;
            for (idx, r) in all_rows.iter_mut().enumerate() { r.push(D::Int64(idx as i64 + 1)); }
            if !all_rows.is_empty() {
                alloc_auto_inc(ctx, tx, schema.table_id, Some(all_rows.len() as u64)).await?;
            }
        }
        let mut seen_pks = HashSet::with_capacity(all_rows.len());
        for mut row in all_rows {
            populate_generated_columns(schema, &mut row)?;
            let epk = encode_table_pk_suffix(schema, &row);
            ensure!(seen_pks.insert(epk.clone()), DbError::DuplicateKey("PRIMARY".into()));
            write_row_and_indexes_with_epk(ctx, tx, schema, &row, None, Some(&epk)).await?;
        }
        Ok(())
    }
    pub(super) async fn execute_create_table(ctx: &Ctx<'_>, tx: &mut Tx, mut ct: CreateTable) -> Res<Out> {
        ensure!(ct.clone.is_none(), unsup!("CREATE TABLE ... CLONE is not supported"));
        let (eff_db, table_name) = ctx.res_priv(&ct.name, P::Ddl)?; let lctx = ctx.with_db(&eff_db);
        let orig_ctx = ctx; let ctx = &lctx;
        if let Some(like_kind) = ct.like.take() {
            let src_name = match like_kind {
                sqlparser::ast::CreateTableLikeKind::Plain(l) | sqlparser::ast::CreateTableLikeKind::Parenthesized(l) => l.name,
            };
            let (src_db, src_tbl) = resolve_db_and_table(orig_ctx.database, &src_name)?;
            check_not_internal_gidx(&src_tbl)?;
            ctx.priv_check(&src_db, Some(&src_tbl), P::Select)?;
            let mut cloned = match crate::session::get_temp_table_schema(&src_db, &src_tbl) {
                Some(schema) => schema,
                None => orig_ctx.table_at(&src_db, &src_tbl, Some(tx)).await?.ok_or(DbError::TableNotFound(src_tbl))?,
            };
            cloned.table_id = 0; cloned.db_id = 0; cloned.name = table_name;
            cloned.indexes.retain(|i| i.state == Is::Ready);
            for idx in &mut cloned.indexes { idx.is_global = false; }
            cloned.foreign_keys.clear(); cloned.has_inbound_fks = false; cloned.has_triggers = false;
            cloned.partition = None; cloned.partition_group = None; cloned.schema_version = 0;
            cloned.created_at_unix = simpledb_common::now_unix_secs();
            if ct.temporary {
                crate::session::create_temp_table(ctx.database, cloned, ct.if_not_exists, None)?;
                return Ok(Out::empty_ok(tx.read_ts));
            }
            ctx.catalog.create_table_with_auto_increment(ctx.tid(), ctx.database, cloned, ct.if_not_exists, None, tx, ctx.lock_mgr).await?;
            return Ok(Out::empty_ok(tx.read_ts));
        }
        let ctas_rows = if let Some(q) = ct.query.take() {
            let qout = exec_query((orig_ctx, Some(tx), &CteMap::new()), *q).await?;
            if ct.columns.is_empty() {
                let mut seen_n = HashSet::new();
                for (ci, cm) in qout.out.columns.iter().enumerate() {
                    let cname = if cm.name.is_empty() { format!("col_{ci}") } else { cm.name.clone() };
                    ensure!(seen_n.insert(lc(&cname)), sem_err!("duplicate column '{cname}'"));
                    let inferred = infer_dt_from_meta_and_rows(&cm.data_type, &qout.out.rows, ci);
                    ct.columns.push(sqlparser::ast::ColumnDef { name: Ident::new(cname), data_type: inferred, options: Vec::new() });
                }
            }
            Some(qout.out.rows)
        } else { None };
        const MAX_TABLE_COLUMNS: usize = 4_096;
        let empty_err = || DbError::SyntaxError("CREATE TABLE must define at least one column".into()); ensure!(!ct.columns.is_empty(), empty_err());
        ensure!(ct.columns.len() <= MAX_TABLE_COLUMNS, sem_err!("too many columns in table (max {MAX_TABLE_COLUMNS})"));
        let (mut tbl_col, mut ai_start, mut tbl_comment) = (crate::session::DEFAULT_UTF8MB4_COLLATION, None, None::<String>);
        if let Some(ref c) = ct.comment {
            tbl_comment = Some(match c {
                sqlparser::ast::CommentDef::WithEq(s) | sqlparser::ast::CommentDef::WithoutEq(s) => s.clone(),
            });
        }
        let raw_opts = match &ct.table_options {
            sqlparser::ast::CreateTableOptions::Plain(o)
            | sqlparser::ast::CreateTableOptions::With(o)
            | sqlparser::ast::CreateTableOptions::Options(o)
            | sqlparser::ast::CreateTableOptions::TableProperties(o) => o.as_slice(),
            sqlparser::ast::CreateTableOptions::None => &[],
        };
        let (opt_coll, opt_ai, opt_comment) = parse_table_options(raw_opts)?;
        if let Some(c) = opt_coll { tbl_col = c; }
        if let Some(ai) = opt_ai { ai_start = Some(ai); }
        if let Some(cm) = opt_comment { tbl_comment = Some(cm); }

        let (mut columns, mut pk_cols, mut indexes, mut foreign_keys, mut chks) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut next_cid, mut next_iid, mut seen, mut pfks) = (1u16, 1u32, HashSet::with_capacity(ct.columns.len()), Vec::new());
        for col in ct.columns {
            let (cname, dt) = (ident_name(&col.name), ddl_sql_type_to_data_type(&col.data_type)?);
            // BUG-131: Reserve `_rowid` in CREATE TABLE.
            ensure!(!eq_ci(&cname, "_rowid"), sem_err!("column name '_rowid' is reserved"));
            ensure!(seen.insert(lc(&cname)), sem_err!("duplicate column '{cname}'")); let opts = col.options.into_iter().map(|x| (x.name, x.option));
            let dc = def_col_collation(&dt, tbl_col); let o = parse_col_opts((&cname, &dt, dc, false, true), opts, Some((&mut chks, &mut pfks)))?;
            if o.is_pk { pk_cols.push(cname.clone()); } else if o.is_uk { indexes.push(mk_index(next_iid, format!("uk_{cname}"), vec![cname.clone()], true, Ik::BTree)); next_iid += 1; }
            columns.push(make_col_def(next_cid, cname, dt, &col.data_type, o));
            next_cid = next_cid.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?;
        }
        generated_col_eval_order(&columns)?;
        for c in ct.constraints {
            match c {
                Tc::PrimaryKey(pk) => {
                    pk_cols = primary_key_columns(&pk);
                    check_idx_cols(&pk_cols, "PRIMARY KEY", &columns)?;
                    pk_cols.iter().for_each(|p| { columns.iter_mut().find(|c| eq_ci(&c.name, p)).unwrap().nullable = false });
                }
                idx @ (Tc::Unique(_) | Tc::Index(_)) => { indexes.push(index_from_constraint(idx, &columns, next_iid)?); next_iid += 1; }
                Tc::FulltextOrSpatial(_) => return Err(unsup!("FULLTEXT and SPATIAL indexes are not supported")),
                Tc::ForeignKey(fk) => {
                    let nm = fk.name.clone().map(|n| ident_name(&n)); pfks.push((nm, fk.columns.iter().map(ident_name).collect(), fk));
                }
                Tc::Check(chk) => chks.push(mk_check(chk.name, &table_name, chks.len() + 1, &chk.expr, chk.enforced)),
                _ => {}
            }
        }
        for pfk in pfks { foreign_keys.push(resolve_fk(ctx, tx, (&table_name, &pk_cols, &columns), pfk).await?); }
        columns.iter().try_for_each(validate_enum_definition)?; let has_implicit_rowid = pk_cols.is_empty(); if has_implicit_rowid {
            let o = ParsedColOpts { collation: Coll::Utf8mb4Bin, auto_inc: true, ..Default::default() };
            columns.push(make_col_def(next_cid, "_rowid".into(), Dt::BigInt, &AstDt::BigInt(None), o));
            next_cid = next_cid.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?; pk_cols.push("_rowid".into());
        }
        // Auto-create non-unique child B-Tree indexes for FKs lacking a suitable leading index (InnoDB behavior).
        for fk in &foreign_keys {
            ensure_fk_child_index(&pk_cols, has_implicit_rowid, &mut indexes, &mut next_iid, fk);
        }
        ensure!(
            columns.iter().filter(|c| c.auto_increment).count() <= 1,
            sem_err!("incorrect table definition; there can be only one auto column and it must be defined as a key")
        ); let db = ctx.catalog.get_database(ctx.tid(), ctx.database, Some(tx)).await?;
        let db_id = db.ok_or_else(|| DbError::DatabaseNotFound(ctx.database.into()))?.db_id;
        let mut self_ref = false;
        // A session-local table does not own its namesake's catalog key.
        if !ct.temporary {
            let lock_keys: BTreeSet<Bytes> = std::iter::once(&table_name).chain(foreign_keys.iter().map(|fk| &fk.ref_table))
                .map(|n| encode_table_key(ctx.tid(), db_id, &lc(n))).collect();
            for lk in lock_keys { tx.acquire_lock(ctx.lock_mgr, lk, Lm::Exclusive).await?; }
            self_ref = ctx.list_tables_ddl(ctx.database, tx).await?.iter()
                .any(|ex| { ex.foreign_keys.iter().any(|f| fk_refs_table_col(f, &table_name, None)) });
            for fk in &foreign_keys {
                if eq_ci(&fk.ref_table, &table_name) {
                    self_ref = true;
                } else if let Some(mut p) = ctx.table_for_upd(ctx.database, &fk.ref_table, tx).await? {
                    p.has_inbound_fks = true; ctx.save_schema(&p, tx).await?;
                }
            }
        }
        let schema = Schema {
            default_collation: tbl_col, table_id: 0, db_id: 0, name: table_name.clone(), columns, primary_key: pk_cols, has_implicit_rowid, indexes,
            foreign_keys, check_constraints: chks, has_inbound_fks: self_ref, has_triggers: false,
            next_col_id: next_cid, next_index_id: next_iid, blob_inline_threshold_bytes: ctx.blob_inline_threshold, partition: None,
            schema_version: 0, partition_group: None, comment: tbl_comment, created_at_unix: simpledb_common::now_unix_secs(),
        };
        if ct.temporary {
            let mut tmp_schema = schema;
            tmp_schema.table_id = u32::MAX - 1;
            let created_new = crate::session::create_temp_table(ctx.database, tmp_schema, ct.if_not_exists, ai_start)?;
            if created_new && let Some(rows_in) = ctas_rows {
                let tmp_lim = ctx.tenant.quota.max_query_memory_bytes.min(crate::session::MAX_TEMP_TABLE_BYTES);
                let fill = crate::session::with_temp_table_budgeted(None, ctx.database, &table_name, tmp_lim, |sc, store, mem| {
                    let vis_idxs: Vec<usize> = sc.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).map(|(i, _)| i).collect();
                    let mut keys = temp::UniqueKeys::default();
                    for (ri, raw) in rows_in.into_iter().enumerate() {
                        if (ri & 255) == 0 { ctx.check_timeout()?; }
                        ensure!(raw.len() == vis_idxs.len(), sem_err!("column count ({}) != value count ({})", vis_idxs.len(), raw.len()));
                        let mut row = vec![D::Null; sc.columns.len()];
                        for (&ci, val) in vis_idxs.iter().zip(raw) { row[ci] = cast_column(&val, &sc.columns[ci])?; }
                        temp::assign_id(sc, &mut row, &mut mem.auto_inc_hi)?;
                        populate_generated_columns(sc, &mut row)?; validate_row(sc, &row)?;
                        keys.add(sc, &row, ri)?;
                        let next_total = mem.cur_total().saturating_add(crate::qos::approx_row_bytes(&row));
                        mem.set_total(next_total)?;
                        store.push(row);
                    }
                    Ok(())
                }).transpose();
                if let Err(e) = fill {
                    crate::session::drop_temp_table(ctx.database, &table_name);
                    return Err(e);
                }
            }
            return Ok(Out::empty_ok(tx.read_ts));
        }
        ctx.catalog.create_table_with_auto_increment(ctx.tid(), ctx.database, schema, ct.if_not_exists, ai_start, tx, ctx.lock_mgr).await?;
        if let Some(rows_in) = ctas_rows {
            let created = ctx.need_tbl_dml(ctx.database, &table_name, tx).await?;
            ctx.check_storage_quota(0)?;
            let vis_idxs: Vec<usize> = created.visible_columns().into_iter().filter(|(_, c)| c.generated.is_none()).map(|(i, _)| i).collect();
            let mut seen_pks: HashSet<Bytes> = HashSet::with_capacity(rows_in.len());
            let mut wb = 0u64;
            for (ri, raw) in rows_in.into_iter().enumerate() {
                if (ri & 255) == 0 { ctx.check_timeout()?; }
                ensure!(raw.len() == vis_idxs.len(), sem_err!("column count ({}) != value count ({})", vis_idxs.len(), raw.len()));
                let mut row = vec![D::Null; created.columns.len()];
                for (&ci, val) in vis_idxs.iter().zip(raw) { row[ci] = cast_column(&val, &created.columns[ci])?; }
                for (i, c) in created.columns.iter().enumerate() {
                    if c.generated.is_none() && c.auto_increment && row[i].is_null() {
                        let next = alloc_auto_inc(ctx, tx, created.table_id, None).await?;
                        row[i] = D::UInt64(next).cast_to(&c.data_type)?;
                    }
                }
                populate_generated_columns(&created, &mut row)?; validate_row(&created, &row)?;
                let epk = encode_table_pk_suffix(&created, &row);
                ensure!(seen_pks.insert(epk.clone()), DbError::DuplicateKey("PRIMARY".into()));
                validate_child_foreign_keys(ctx, tx, &created, &row).await?;
                let d = write_row_and_indexes_with_epk(ctx, tx, &created, &row, None, Some(&epk)).await?.max(0) as u64;
                ctx.add_quota(&mut wb, d)?;
            }
        }
        Ok(Out::empty_ok(tx.read_ts))
    }
    pub(super) async fn execute_create_index(ctx: &Ctx<'_>, tx: &mut Tx, ci: CreateIndex) -> Res<Out> {
        let (eff_db, tname) = ctx.res_priv(&ci.table_name, P::Ddl)?; let lctx = ctx.with_db(&eff_db);
        let ctx = &lctx;
        if crate::session::has_temp_table(ctx.database, &tname) {
            create_temp_index(ctx.database, &tname, &ci, ctx.inverted_index_hint)?;
            return Ok(Out::empty_ok(tx.read_ts));
        }
        let mut schema = ctx.need_tbl_upd(ctx.database, &tname, tx).await?;
        ctx.no_concurrent_writes(tx, schema.table_id, &schema.name).await?; let idx_name = ci.name
            .as_ref().map_or_else(|| format!("idx_{}", schema.next_index_id), object_name_last);
        if schema.indexes.iter().any(|i| eq_ci(&i.name, &idx_name)) {
            ret_if!(ci.if_not_exists => Ok(Out::empty_ok(tx.read_ts))); return Err(DbError::IndexExists(idx_name));
        }
        let idx = build_index_def(&schema, &ci, ctx.inverted_index_hint, Is::Ready)?; schema.next_index_id += 1;
        schema.indexes.push(idx.clone()); let sp = tx.savepoint();
        let res = async { ctx.save_schema(&schema, tx).await?; backfill_index(ctx, tx, &schema, &idx).await }.await;
        finish_sp(tx, sp, res)?; Ok(Out::empty_ok(tx.read_ts))
    }
}

/// Create an index on a session-local `TEMPORARY TABLE`, validating existing rows if `UNIQUE`.
pub(crate) fn create_temp_index(db: &str, tbl: &str, ci: &CreateIndex, inv_hint: bool) -> DbResult<()> {
    let lim = crate::session::MAX_TEMP_TABLE_BYTES;
    crate::session::with_temp_table_budgeted(None, db, tbl, lim, |schema, store, _| {
        let idx_name = ci
            .name
            .as_ref()
            .map_or_else(|| format!("idx_{}", schema.next_index_id), object_name_last);
        if schema.indexes.iter().any(|i| eq_ci(&i.name, &idx_name)) {
            if ci.if_not_exists {
                return Ok(());
            }
            return Err(DbError::IndexExists(idx_name));
        }
        let idx = build_index_def(schema, ci, inv_hint, Is::Ready)?;
        let mut candidate = schema.clone();
        candidate.next_index_id += 1;
        candidate.indexes.push(idx);
        if candidate.indexes.last().is_some_and(|i| i.is_unique) {
            let mut keys = temp::UniqueKeys::default();
            for (ri, row) in store.iter().enumerate() {
                keys.add(&candidate, row, ri)?;
            }
        }
        *schema = candidate;
        Ok(())
    })
    .ok_or_else(|| DbError::TableNotFound(tbl.into()))?
}

/// Drop an index on a session-local `TEMPORARY TABLE`. Returns `Ok(true)` if the temp table existed.
pub(crate) fn drop_temp_index(db: &str, tbl: &str, idx_name: &str, if_exists: bool) -> DbResult<bool> {
    let lim = crate::session::MAX_TEMP_TABLE_BYTES;
    match crate::session::with_temp_table_budgeted(None, db, tbl, lim, |schema, _, _| {
        let Some(pos) = schema.indexes.iter().position(|i| eq_ci(&i.name, idx_name)) else {
            ensure!(if_exists, DbError::IndexNotFound(idx_name.into()));
            return Ok(());
        };
        schema.indexes.remove(pos);
        Ok(())
    }) {
        Some(res) => res.map(|()| true),
        None => Ok(false),
    }
}

/// Rename an index on a session-local `TEMPORARY TABLE`. Returns `Ok(true)` if the temp table existed.
pub(crate) fn rename_temp_index(db: &str, tbl: &str, old_name: &str, new_name: &str) -> DbResult<bool> {
    let lim = crate::session::MAX_TEMP_TABLE_BYTES;
    match crate::session::with_temp_table_budgeted(None, db, tbl, lim, |schema, _, _| {
        ensure!(
            !schema.indexes.iter().any(|i| eq_ci(&i.name, new_name)),
            DbError::IndexExists(new_name.into())
        );
        let ix = schema
            .indexes
            .iter_mut()
            .find(|i| eq_ci(&i.name, old_name))
            .ok_or_else(|| DbError::IndexNotFound(old_name.into()))?;
        ix.name = new_name.into();
        Ok(())
    }) {
        Some(res) => res.map(|()| true),
        None => Ok(false),
    }
}

pub(crate) fn classify_functional_or_mv_index(expr: &Expr) -> DbResult<(IndexKind, Vec<String>)> {
    if let E::Cast { expr: inner, data_type,.. } = expr && uc(&data_type.to_string()).ends_with(" ARRAY")
    {
        let dt = uc(&data_type.to_string()); let elem_type = match data_type {
            AstDt::Array(
                sqlparser::ast::ArrayElemTypeDef::AngleBracket(t)
                | sqlparser::ast::ArrayElemTypeDef::SquareBracket(t, _)
                | sqlparser::ast::ArrayElemTypeDef::Parenthesis(t),
            ) => ddl_sql_type_to_data_type(t)?, _ if dt.contains("SIGNED") || dt.contains("INT") => Dt::BigInt,
            _ if dt.contains("DOUBLE") || dt.contains("FLOAT") => Dt::Double, _ => Dt::Varchar(None),
        }; return Ok((Ik::MultiValued { expr_sql: format_mysql_node(inner), elem_type }, Vec::new()));
    }
    Ok((Ik::Functional { expr_sql: format_mysql_node(expr) }, Vec::new()))
}
pub(crate) fn truncate_target(tr: &sqlparser::ast::Truncate) -> DbResult<&ObjectName> {
    let ok = tr.table_names.len() == 1 && tr.partitions.is_none() && !tr.if_exists && tr.identity.is_none()
        && tr.cascade.is_none() && tr.on_cluster.is_none() && !tr.table_names[0].only && !tr.table_names[0].has_asterisk;
    ensure!(ok, unsup!("TRUNCATE options: {tr}")); Ok(&tr.table_names[0].name)
}
pub(super) type DropArgs = (ObjectType, bool, Vec<ObjectName>, Option<ObjectName>, bool);
afns! {
    pub(super) async fn execute_drop(ctx: &Ctx<'_>, tx: &mut Tx, d: DropArgs) -> Res<Out> {
        let (ot, ie, names, table, temporary) = d; let (tid, lm) = (ctx.tid(), ctx.lock_mgr); match ot {
            ObjectType::Database | ObjectType::Schema => {
                for n in names {
                    let dbn = object_name_last(&n); ctx.priv_check(&dbn, None, P::Ddl)?;
                    if let Some(pt) = ctx.list_tables_ddl(&dbn, tx).await?.into_iter().find(|t| t.partition.is_some()) {
                        return Err(unsup!("database '{dbn}' contains partitioned table '{}' and cannot be dropped locally", pt.name));
                    }
                    let tids = ctx.catalog.drop_database_returning_table_ids(tid, &dbn, ie, tx, lm).await?;
                    for t in tids { ctx.drop_tbl_storage(tx, t, t).await?; }
                }
            }
            ObjectType::Table => {
                for n in names {
                    let (db, tn) = ctx.res_priv(&n, P::Ddl)?; check_not_internal_gidx(&tn)?;
                    if crate::session::drop_temp_table(&db, &tn) { continue; }
                    if temporary {
                        if !ie { return Err(DbError::TableNotFound(tn)); }
                        continue;
                    }
                    if ctx.table_for_upd(&db, &tn, tx).await?.is_some() { ctx.check_refs(&db, &tn, None, tx, "drop").await?; }
                    if let Some(s) = ctx.catalog.drop_table(tid, &db, &tn, ie, tx, lm).await? {
                        let phys = s.partition.as_ref().map_or(s.table_id, |p| p.physical_id(s.table_id));
                        ctx.drop_tbl_storage(tx, phys, s.table_id).await?;
                    }
                }
            }
            ObjectType::View => {
                for n in names { let (db, vn) = ctx.res_priv(&n, P::Ddl)?; ctx.catalog.drop_view(tid, &db, &vn, ie, tx, lm).await?; }
            }
            ObjectType::Index => {
                // BUG-130: Honor `ON [db.]table` when present.
                let tgt = table.as_ref().map(|t| ctx.res_priv(t, P::Ddl)).transpose()?;
                if let Some((_, ref tn)) = tgt { check_not_internal_gidx(tn)?; }
                for n in names {
                    let (db, t_opt, inm) = if let Some((ref tdb, ref tn)) = tgt {
                        let (idb, inm) = resolve_db_and_table(tdb, &n)?;
                        let m = format!("conflicting database qualifiers '{idb}' and '{tdb}' in DROP INDEX");
                        ensure!(eq_ci(&idb, tdb), DbError::SemanticError(m)); (tdb.clone(), Some(tn.clone()), inm)
                    } else {
                        let (edb, inm) = resolve_db_and_table(ctx.database, &n)?;
                        ctx.can_see_db(&edb)?;
                        if let Some(temp_tbl) = crate::session::find_temp_index_table(&edb, &inm) {
                            drop_temp_index(&edb, &temp_tbl, &inm, ie)?;
                            continue;
                        }
                        let has_db_ddl = ctx.priv_check(&edb, None, P::Ddl).is_ok();
                        let tn = ctx.find_idx_table(&edb, &inm, tx).await?;
                        if tn.is_none() && !has_db_ddl {
                            return Err(DbError::Forbidden(format!(
                                "principal '{}' lacks Ddl privilege on '{edb}.{inm}'",
                                ctx.tenant.principal
                            )));
                        }
                        (edb, tn, inm)
                    };
                    let Some(tn) = t_opt else { ensure!(ie, DbError::IndexNotFound(inm)); continue; };
                    if drop_temp_index(&db, &tn, &inm, ie)? {
                        continue;
                    }
                    let Some(mut s) = ctx.table_for_upd(&db, &tn, tx).await? else { ensure!(ie, DbError::TableNotFound(tn)); continue; };
                    let Some(pos) = s.indexes.iter().position(|i| eq_ci(&i.name, &inm)) else { ensure!(ie, DbError::IndexNotFound(inm)); continue; };
                    let rem = s.indexes.remove(pos); ctx.drop_idx_data(tx, s.table_id, rem.index_id, &rem.kind).await?;
                    ctx.save_schema(&s, tx).await?;
                }
            }
            other => return Err(unsup!("DROP {other:?}")),
        }
        Ok(Out::empty_ok(tx.read_ts))
    }
}
fns! {
    pub(super) fn expr_sql_refs_col(sql_e: &str, col_name: &str) -> bool {
        parse_single_expr(sql_e).ok().is_some_and(|pe| {
            visit_expressions(&*pe, |e| match e {
                E::Identifier(id) if eq_ci(&id.value, col_name) => Cf::Break(()), E::CompoundIdentifier(ids)
                    if ids.last().is_some_and(|id| eq_ci(&id.value, col_name)) => { Cf::Break(()) }
                _ => Cf::Continue(()),
            }).is_break()
        })
    }
    pub(super) fn check_col_expr_refs(s: &Schema, col: &str, skip: &str, action: &str, expr_idx: bool) -> Res<()> {
        let err = |w: &str, nm: &str| sem_err!("cannot {action} column '{col}': referenced by {w} '{nm}'");
        if let Some(ck) = s.check_constraints.iter().find(|c| expr_sql_refs_col(&c.expr_sql, col))
        { return Err(err("CHECK constraint", &ck.name)); }
        if let Some(gc) = s.columns.iter().find(|c| {
            !eq_ci(&c.name, skip) && c.generated.as_ref().is_some_and(|g| expr_sql_refs_col(&g.expr_sql, col))
        }) { return Err(err("generated column", &gc.name)); }
        if expr_idx && let Some(idx) = s.indexes.iter().find(|i| expr_idx_refs_col(i, col)) { return Err(err("expression index", &idx.name)); }
        Ok(())
    }
    pub(super) fn check_col_rename_target(s: &Schema, old: &str, new: &str, verb: &str) -> Res<usize> {
        let imp = s.has_implicit_rowid && eq_ci(old, "_rowid"); ensure!(!imp, sem_err!("cannot {verb} implicit '_rowid' column"));
        let pos = s.column_index(old).ok_or_else(|| DbError::ColumnNotFound(old.into()))?;
        let dup = !eq_ci(old, new) && (eq_ci(new, "_rowid") || s.column_index(new).is_some());
        ensure!(!dup, sem_err!("invalid or duplicate column '{new}'")); Ok(pos)
    }
}
afns! {
    pub(super) async fn rename_col_refs(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, o: &str, n: &str) -> Res<()> {
        check_col_expr_refs(s, o, n, "rename", true)?; let ren = |v: &mut [String]| -> bool {
            let mut hit = false; for c in v.iter_mut().filter(|c| eq_ci(c, o)) { (*c, hit) = (n.into(), true); }
            hit
        }; ren(&mut s.primary_key); s.indexes.iter_mut().for_each(|idx| { ren(&mut idx.columns); }); let tbl_name = s.name.clone();
        for fk in &mut s.foreign_keys { ren(&mut fk.columns); if eq_ci(&fk.ref_table, &tbl_name) { ren(&mut fk.ref_columns); } }
        let mut ckeys: Vec<Bytes> = ctx.scan_latest(tx, &encode_table_db_prefix(ctx.tid(), s.db_id)).await?.into_iter().filter_map(|(ck, cv)| {
                let cs: Schema = dec_json(&cv).ok()?; let refs = cs.foreign_keys.iter().any(|fk| fk_refs_table_col(fk, &tbl_name, Some(o)));
                (cs.table_id != s.table_id && refs).then_some(ck)
            }).collect();
        ckeys.sort(); for ck in ckeys {
            if let Some(cv) = ctx.lock_get(tx, ck.clone(), Lm::Exclusive).await? {
                let (mut cs, mut changed) = (dec_json::<Schema>(&cv)?, false);
                for fk in cs.foreign_keys.iter_mut().filter(|f| eq_ci(&f.ref_table, &tbl_name))
                { changed |= ren(&mut fk.ref_columns); }
                if changed { ctx.put(tx, ck, enc_json(&cs)?).await?; }
            }
        }
        Ok(())
    }
}
pub(super) type CellRef<'a> = (&'a [u8], u16, Option<&'a StoredCell>, &'a D);
afns! {
    pub(super) async fn write_blob(ctx: &Ctx<'_>, tx: &mut Tx, s: &Schema, c: CellRef<'_>) -> Res<StoredCell> {
        let (epk, col_id, old_cell, datum) = c;
        if let Some(StoredCell::BlobRef(old_br)) = old_cell { ctx.del(tx, encode_blob_key(ctx.tid(), s.table_id, epk, old_br.col_id)).await?; }
        Ok(match datum {
            D::Jsonb(jb) if jb.len() > s.blob_inline_threshold_bytes => {
                let nr = BlobRef { col_id, byte_len: jb.len() as u32, fingerprint: jb.fingerprint() };
                let bk = encode_blob_key(ctx.tid(), s.table_id, epk, col_id); ctx.put(tx, bk, jb.as_bytes().clone()).await?; StoredCell::BlobRef(nr)
            }
            d => StoredCell::Inline(d.clone()),
        })
    }
}
items! { type ModColSpec<'a> = (&'a str, &'a str, &'a AstDt, Option<Vec<Co>>, Option<MySQLColumnPosition>); }
afns! {
    pub(super) async fn modify_col(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, sp: ModColSpec<'_>) -> Res<()> {
        let (old_name, new_name, declared_dt, options, position) = sp;
        let (new_dt, pfx) = (ddl_sql_type_to_data_type(declared_dt)?, ctx.row_pfx(s.table_id));
        let pos = check_col_rename_target(s, old_name, new_name, "modify")?;
        ensure!(s.columns[pos].generated.is_none(), unsup!("cannot MODIFY/CHANGE generated column '{old_name}'"));
        let (renaming, is_pk) = (!eq_ci(old_name, new_name), is_pk_col(s, old_name));
        let (old_coll, old_null, old_ai, cid) = { let c = &s.columns[pos]; (c.collation, c.nullable, c.auto_increment, c.col_id) };
        let mut o = match options {
            Some(raw) => parse_col_opts((new_name, &new_dt, old_coll, is_pk, true), raw.into_iter().map(|x| (None, x)), None)?, None => {
                let c = &s.columns[pos]; ParsedColOpts {
                    nullable: old_null && !is_pk, def_sql: c.default_expr_sql.clone(), on_upd: c.on_update_precision, auto_inc: old_ai,
                    collation: old_coll,..Default::default()
                }
            }
        }; if !o.explicit_coll {
            let base = matches!(s.columns[pos].data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)).then_some(old_coll).unwrap_or(s.default_collation);
            o.collation = def_col_collation(&new_dt, base);
        }
        let (nullable, auto_inc, collation) = (o.nullable, o.auto_inc, o.collation); if auto_inc {
            ensure!(s.columns[pos].generated.is_none(), sem_err!("generated column '{old_name}' cannot be AUTO_INCREMENT")); ensure!(
                !s.columns.iter().enumerate().any(|(i, c)| i != pos && c.auto_increment),
                sem_err!("incorrect table definition; there can be only one auto column and it must be defined as a key")
            );
        }
        let old_dt = s.columns[pos].data_type.clone();
        let old_unsigned = crate::row_io::is_unsigned_declared(&s.columns[pos]);
        let new_unsigned = matches!(
            declared_dt,
            AstDt::FloatUnsigned(_)
                | AstDt::RealUnsigned
                | AstDt::DoubleUnsigned(_)
                | AstDt::DoublePrecisionUnsigned
                | AstDt::DecimalUnsigned(_)
                | AstDt::DecUnsigned(_)
                | AstDt::Zerofill(_)
        );
        let tc_changed = old_dt != new_dt || old_coll != collation || old_unsigned != new_unsigned; let pk_chg = is_pk && tc_changed;
        ensure!(!pk_chg, sem_err!("cannot change data type or collation of PRIMARY KEY column '{old_name}'"));
        // BUG-38b: Reject changing a JSON column to non-JSON while an inverted index references it.
        let inv_hit = new_dt != Dt::Json && s.indexes.iter().any(|i| matches!(i.kind, Ik::Inverted(_)) && index_refs_col(i, old_name));
        let im = format!("cannot change column '{old_name}' from JSON to {new_dt} while referenced by an inverted index");
        ensure!(!inv_hit, DbError::SemanticError(im)); if tc_changed && let Some(gp) = s.primary_key.iter().find(|pkn| {
                s.column_index(pkn).and_then(|i| s.columns[i].generated.as_ref()).is_some_and(|g| expr_sql_refs_col(&g.expr_sql, old_name))
            })
        { return Err(unsup!("cannot change column '{old_name}' referenced by generated PRIMARY KEY '{gp}'")); }
        if old_dt != new_dt && crate::session::foreign_key_checks() {
            if s.has_inbound_fks {
                for child in ctx.list_tables_ddl(ctx.database, tx).await? {
                    for fk in &child.foreign_keys {
                        if !eq_ci(&fk.ref_table, &s.name) { continue; }
                        for (cc, rc) in fk.columns.iter().zip(&fk.ref_columns) {
                            if eq_ci(rc, old_name)
                                && let Some(ci) = child.column_index(cc)
                                && !fk_modify_types_compatible(&new_dt, &child.columns[ci].data_type)
                            {
                                return Err(sem_err!(
                                    "referencing column '{cc}' and referenced column '{old_name}' in foreign key constraint '{}' are incompatible",
                                    fk.name
                                ));
                            }
                        }
                    }
                }
            }
            for fk in &s.foreign_keys {
                for (cc, rc) in fk.columns.iter().zip(&fk.ref_columns) {
                    if !eq_ci(cc, old_name) { continue; }
                    let parent_dt = if eq_ci(&fk.ref_table, &s.name) {
                        s.column_index(rc).map(|pi| if pi == pos { new_dt.clone() } else { s.columns[pi].data_type.clone() })
                    } else {
                        ctx.catalog.get_table_arc(ctx.tid(), ctx.database, &fk.ref_table, Some(tx)).await?
                            .and_then(|p| p.column_index(rc).map(|pi| p.columns[pi].data_type.clone()))
                    };
                    if let Some(pdt) = parent_dt && !fk_modify_types_compatible(&pdt, &new_dt) {
                        return Err(sem_err!(
                            "referencing column '{old_name}' and referenced column '{rc}' in foreign key constraint '{}' are incompatible",
                            fk.name
                        ));
                    }
                }
            }
        }
        if renaming { rename_col_refs(ctx, tx, s, old_name, new_name).await?; }
        s.columns[pos] = make_col_def(cid, new_name.into(), new_dt, declared_dt, o); validate_enum_definition(&s.columns[pos])?;
        let (mut max_ai, mut scanned_ai) = (0u64, false); if tc_changed || (old_null && !nullable) {
            ctx.check_storage_quota(0)?; scanned_ai = true;
            let (has_gen, has_fk) = (s.has_generated_columns(), !s.foreign_keys.is_empty() || s.has_inbound_fks);
            let gen_s = s.columns.iter().enumerate().filter_map(|(i, c)| c.generated.as_ref().is_some_and(|g| g.stored).then_some(i));
            let ridxs: Vec<usize> = std::iter::once(pos).chain(gen_s).collect(); let mut fk_rows = Vec::new();
            let (mut cur, end, vis, mut wb) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn(), 0u64);
            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                for (rk, rv) in pg {
                    let epk = &rk[pfx.len()..]; let mut row = ctx.dec_row(Some(tx), s, epk, &rv).await?;
                    let old_row = (tc_changed && has_fk).then(|| row.clone()); let val = cast_column(&row[pos], &s.columns[pos])?;
                    ensure!(nullable || !val.is_null(), DbError::NotNullViolation(new_name.into()));
                    if auto_inc && !old_ai && let Some(v) = val.as_decimal().and_then(|d| d.to_u64())
                    { max_ai = max_ai.max(v); }
                    row[pos] = val; if has_gen {
                        populate_generated_columns(s, &mut row)?; ensure!(
                            encode_table_pk_suffix(s, &row).as_ref() == epk,
                            unsup!("cannot modify column '{old_name}' in a way that changes a generated PRIMARY KEY value")
                        );
                    }
                    check_table_constraints(s, &row)?; let mut cells = decoded_cells(&rv, s.columns.len())?; for &ci in &ridxs {
                        let cell = write_blob(ctx, tx, s, (epk, s.columns[ci].col_id, Some(&cells[ci]), &row[ci])).await?;
                        if let StoredCell::BlobRef(r) = &cell { wb = wb.saturating_add(r.byte_len as u64); } cells[ci] = cell;
                    }
                    let enc = try_encode_row_cells(&cells)?; ctx.add_quota(&mut wb, enc.len() as u64)?; ctx.put(tx, rk, enc).await?;
                    if let Some(o) = old_row { ctx.charge_row(&row)?; fk_rows.push((o, row)); }
                }
            }
            if tc_changed {
                let idxs: Vec<_> = s.indexes.iter().filter(|i| index_refs_col(i, new_name) || has_gen).cloned().collect();
                for idx in idxs { ctx.drop_idx_data(tx, s.table_id, idx.index_id, &idx.kind).await?; backfill_index(ctx, tx, s, &idx).await?; }
                if has_fk { ctx.save_schema(s, tx).await?; }
                if old_coll != collation && s.has_inbound_fks && crate::session::foreign_key_checks() {
                    for child in ctx.list_tables_ddl(ctx.database, tx).await? {
                        cont_if!(!child.foreign_keys.iter().any(|fk| fk_refs_table_col(fk, &s.name, Some(new_name))));
                        let Some(lc) = ctx.table_for_dml(ctx.database, &child.name, tx).await? else { continue; };
                        let cpfx = ctx.row_pfx(lc.table_id); let (mut cur, cend, vis) = (cpfx.clone(), pend(&cpfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &cend, vis).await? {
                            for (crk, crv) in pg {
                                let crow = ctx.dec_row(Some(tx), &lc, &crk[cpfx.len()..], &crv).await?;
                                validate_child_foreign_keys(ctx, tx, &lc, &crow).await?;
                            }
                        }
                    }
                }
                if !fk_rows.is_empty() && crate::session::foreign_key_checks() {
                    let trans: Vec<_> = fk_rows.iter().map(|(o, n)| (o, n)).collect();
                    enforce_parent_foreign_keys_batch(ctx, tx, s, &trans, 0).await?;
                    for (_, nrow) in &fk_rows { validate_child_foreign_keys(ctx, tx, s, nrow).await?; }
                }
            }
        }
        if auto_inc && !old_ai {
            let max_v = match scanned_ai { true => max_ai, false => max_auto_inc(ctx, tx, s, pos).await? };
            if max_v > 0 { alloc_auto_inc(ctx, tx, s.table_id, Some(max_v)).await?; }
        }
        reposition_col(ctx, tx, s, new_name, position).await
    }
    pub(super) async fn max_auto_inc(ctx: &Ctx<'_>, tx: &Tx, s: &Schema, ci: usize) -> Res<u64> {
        let (pfx, ts, mut mask) = (ctx.row_pfx(s.table_id), ctx.engine.visible_lsn(), vec![false; s.columns.len()]); mask[ci] = true;
        let one_pk = !s.has_implicit_rowid && s.primary_key.len() == 1 && eq_ci(&s.primary_key[0], &s.columns[ci].name);
        let (mut max_v, end) = (0u64, pend(&pfx)); if one_pk {
            for (rk, rv) in ctx.scan_ord(Some(tx), (&pfx, &end), ts, (Some(1), true)).await? {
                let row = decode_row_with_mask(ctx, Some(tx), s, &rk[pfx.len()..], &rv, &mask, true).await?;
                max_v = max_v.max(row[ci].as_decimal().and_then(|d| d.to_u64()).unwrap_or(0));
            }
        } else {
            let mut cur = pfx.clone(); while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, ts).await? {
                for (rk, rv) in pg {
                    let row = decode_row_with_mask(ctx, Some(tx), s, &rk[pfx.len()..], &rv, &mask, true).await?;
                    max_v = max_v.max(row[ci].as_decimal().and_then(|d| d.to_u64()).unwrap_or(0));
                }
            }
        }
        Ok(max_v)
    }
    pub(super) async fn reposition_col(ctx: &Ctx<'_>, tx: &mut Tx, s: &mut Schema, name: &str, pos: Option<MySQLColumnPosition>) -> Res<()> {
        let Some(pos) = pos else { return Ok(()) }; let from = s.column_index(name).ok_or_else(|| DbError::ColumnNotFound(name.into()))?;
        let to = match pos {
            MySQLColumnPosition::First => 0, MySQLColumnPosition::After(id) => {
                let a = s.column_index(&id.value).filter(|&i| i != from); let a = a.ok_or_else(|| DbError::ColumnNotFound(id.value.clone()))?;
                if a < from { a + 1 } else { a }
            }
        }; ret_if!(to == from => Ok(())); ctx.check_storage_quota(0)?; let pfx = ctx.row_pfx(s.table_id);
        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
            for (key, raw) in pg {
                let mut cells = decoded_cells(&raw, s.columns.len())?; let moved = cells.remove(from);
                cells.insert(to, moved); ctx.put(tx, key, try_encode_row_cells(&cells)?).await?;
            }
        }
        let moved = s.columns.remove(from); s.columns.insert(to, moved); Ok(())
    }
    /// Execute `ALTER TABLE tbl CONVERT TO CHARACTER SET <charset> [COLLATE <coll>]`.
    pub async fn execute_alter_table_convert_charset(
        ctx: &Ctx<'_>, tx: &mut Tx, tbl: &str, charset: &str, collation: Option<&str>,
    ) -> Res<Out> {
        check_not_internal_gidx(tbl)?;
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?;
        let target_coll = match collation {
            Some(c) => {
                let parsed = Coll::try_from_name(c)?;
                check_charset_collation_compat(charset, parsed)?;
                parsed
            }
            None => crate::session::default_collation_for_charset(charset)?,
        };
        if crate::session::has_temp_table(ctx.database, tbl) {
            let lim = ctx.tenant.quota.max_query_memory_bytes.min(crate::session::MAX_TEMP_TABLE_BYTES);
            crate::session::with_temp_table_budgeted(None, ctx.database, tbl, lim, |s, store, _| {
                let mut cand = s.clone();
                cand.default_collation = target_coll;
                for c in &mut cand.columns {
                    if matches!(c.data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)) {
                        c.collation = target_coll;
                        validate_enum_definition(c)?;
                    }
                }
                let mut keys = temp::UniqueKeys::default();
                for (ri, r) in store.iter().enumerate() {
                    keys.add(&cand, r, ri)?;
                }
                *s = cand;
                Ok(())
            })
            .ok_or_else(|| DbError::TableNotFound(tbl.into()))??;
            return Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) });
        }
        let mut schema = ctx.need_tbl_upd(ctx.database, tbl, tx).await?;
        ctx.no_concurrent_writes(tx, schema.table_id, &schema.name).await?;
        schema.default_collation = target_coll;
        let mut changed_cols = Vec::new();
        let mut pk_coll_changed = false;
        for c in &mut schema.columns {
            if matches!(c.data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)) && c.collation != target_coll {
                c.collation = target_coll;
                validate_enum_definition(c)?;
                changed_cols.push(c.name.clone());
                if schema.primary_key.iter().any(|p| eq_ci(p, &c.name)) {
                    pk_coll_changed = true;
                }
            }
        }
        if pk_coll_changed && !schema.has_implicit_rowid {
            let pk = schema.primary_key.clone();
            rebuild_table_pk(ctx, tx, &mut schema, Some(pk)).await?;
        } else if !changed_cols.is_empty() {
            let idxs: Vec<_> = schema
                .indexes
                .iter()
                .filter(|i| i.state == Is::Ready && changed_cols.iter().any(|c| index_refs_col(i, c)))
                .cloned()
                .collect();
            for idx in idxs {
                ctx.drop_idx_data(tx, schema.table_id, idx.index_id, &idx.kind).await?;
                backfill_index(ctx, tx, &schema, &idx).await?;
            }
        }
        ctx.save_schema(&schema, tx).await?;
        ctx.catalog.delete_table_stats_in_tx(ctx.tid(), schema.db_id, schema.table_id, tx, ctx.lock_mgr).await?;
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
    /// Execute `ALTER TABLE tbl ALTER INDEX idx { VISIBLE | INVISIBLE }`.
    pub async fn execute_alter_table_index_visibility(
        ctx: &Ctx<'_>, tx: &mut Tx, tbl: &str, index_name: &str, visible: bool,
    ) -> Res<Out> {
        check_not_internal_gidx(tbl)?;
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?;
        ensure!(!eq_ci(index_name, "PRIMARY"), sem_err!("A primary key index cannot be invisible"));
        if crate::session::has_temp_table(ctx.database, tbl) {
            let lim = crate::session::MAX_TEMP_TABLE_BYTES;
            crate::session::with_temp_table_budgeted(None, ctx.database, tbl, lim, |s, _, _| {
                let ix = s
                    .indexes
                    .iter_mut()
                    .find(|i| eq_ci(&i.name, index_name))
                    .ok_or_else(|| DbError::IndexNotFound(index_name.into()))?;
                ix.visible = visible;
                Ok(())
            })
            .ok_or_else(|| DbError::TableNotFound(tbl.into()))??;
            return Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) });
        }
        let mut schema = ctx.need_tbl_upd(ctx.database, tbl, tx).await?;
        let ix = schema
            .indexes
            .iter_mut()
            .find(|i| eq_ci(&i.name, index_name))
            .ok_or_else(|| DbError::IndexNotFound(index_name.into()))?;
        ix.visible = visible;
        ctx.save_schema(&schema, tx).await?;
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
    /// Execute `ALTER TABLE tbl TRUNCATE PARTITION <part_name> [, ...]`.
    pub async fn execute_alter_table_truncate_partition(
        ctx: &Ctx<'_>, tx: &mut Tx, tbl: &str, part_names: &[String],
    ) -> Res<Out> {
        check_not_internal_gidx(tbl)?;
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?;
        temp::require_persistent(ctx.database, tbl)?;
        let Some(mut schema) = ctx.catalog.get_table_with_partition_at(ctx.tid(), ctx.database, tbl, Some(tx), None).await? else {
            return Err(DbError::TableNotFound(tbl.into()));
        };
        let tk = encode_table_key(ctx.tid(), schema.db_id, &lc(&schema.name));
        tx.acquire_lock(ctx.lock_mgr, tk, Lm::Exclusive).await?;
        let Some(mut spec) = schema.partition.clone() else {
            return Err(sem_err!("partition management on a not partitioned table is not possible"));
        };
        let mut target_pids = HashSet::new();
        for pn in part_names {
            if eq_ci(pn, "ALL") {
                for pl in spec.all_active_placements() {
                    target_pids.insert(pl.partition_id);
                }
                spec.epoch = spec.epoch.saturating_add(1);
            } else {
                let pl = spec.truncate_partition(pn)?;
                target_pids.insert(pl.partition_id);
            }
        }
        purge_local_partition_rows(ctx, tx, &schema, &spec, &target_pids).await?;
        schema.partition = Some(spec);
        ctx.save_schema(&schema, tx).await?;
        ctx.catalog.delete_table_stats_in_tx(ctx.tid(), schema.db_id, schema.table_id, tx, ctx.lock_mgr).await?;
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
    /// Execute `ALTER TABLE tbl DROP PARTITION <part_name> [, ...]`.
    pub async fn execute_alter_table_drop_partition(
        ctx: &Ctx<'_>, tx: &mut Tx, tbl: &str, part_names: &[String], if_exists: bool,
    ) -> Res<Out> {
        check_not_internal_gidx(tbl)?;
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?;
        temp::require_persistent(ctx.database, tbl)?;
        let Some(mut schema) = ctx.catalog.get_table_with_partition_at(ctx.tid(), ctx.database, tbl, Some(tx), None).await? else {
            return Err(DbError::TableNotFound(tbl.into()));
        };
        let tk = encode_table_key(ctx.tid(), schema.db_id, &lc(&schema.name));
        tx.acquire_lock(ctx.lock_mgr, tk, Lm::Exclusive).await?;
        let Some(mut spec) = schema.partition.clone() else {
            return Err(sem_err!("partition management on a not partitioned table is not possible"));
        };
        let orig_spec = spec.clone();
        let mut dropped_pids = HashSet::new();
        for pn in part_names {
            if if_exists && spec.find_partition(pn).is_none() {
                continue;
            }
            let pl = spec.drop_partition(pn)?;
            dropped_pids.insert(pl.partition_id);
        }
        spec.validate_against_schema(&schema)?;
        if !dropped_pids.is_empty() {
            purge_local_partition_rows(ctx, tx, &schema, &orig_spec, &dropped_pids).await?;
            schema.partition = Some(spec);
            ctx.save_schema(&schema, tx).await?;
            ctx.catalog.delete_table_stats_in_tx(ctx.tid(), schema.db_id, schema.table_id, tx, ctx.lock_mgr).await?;
        }
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
    /// Execute `ALTER TABLE tbl ADD PARTITION (...)` wired to Wave 1 `PartitionSpec`.
    pub async fn execute_alter_table_add_partition(
        ctx: &Ctx<'_>,
        tx: &mut Tx,
        tbl: &str,
        additions: Vec<(String, PartitionAddSpec)>,
        if_not_exists: bool,
    ) -> Res<Out> {
        check_not_internal_gidx(tbl)?;
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?;
        temp::require_persistent(ctx.database, tbl)?;
        let Some(mut schema) = ctx.catalog.get_table_with_partition_at(ctx.tid(), ctx.database, tbl, Some(tx), None).await? else {
            return Err(DbError::TableNotFound(tbl.into()));
        };
        let tk = encode_table_key(ctx.tid(), schema.db_id, &lc(&schema.name));
        tx.acquire_lock(ctx.lock_mgr, tk, Lm::Exclusive).await?;
        let Some(mut spec) = schema.partition.clone() else {
            return Err(sem_err!("partition management on a not partitioned table is not possible"));
        };
        let default_cell = spec
            .placements
            .first()
            .map_or_else(|| "cell-0".into(), |p| p.cell_id.clone());
        let mut mutated = false;
        for (name, def) in additions {
            if if_not_exists && spec.find_partition(&name).is_some() {
                continue;
            }
            let cell = default_cell.clone();
            match def {
                PartitionAddSpec::Range(ub) => {
                    spec.add_range_partition(name, ub, cell)?;
                }
                PartitionAddSpec::RangeColumns(ubs) => {
                    spec.add_range_columns_partition(name, ubs, cell)?;
                }
                PartitionAddSpec::List { values, is_default } => {
                    spec.add_list_partition(name, values, is_default, cell)?;
                }
            }
            mutated = true;
        }
        if mutated {
            spec.validate_against_schema(&schema)?;
            schema.partition = Some(spec);
            ctx.save_schema(&schema, tx).await?;
        }
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
    async fn purge_local_partition_rows(
        ctx: &Ctx<'_>, tx: &mut Tx, schema: &Schema, spec: &PartitionSpec, target_pids: &HashSet<u32>,
    ) -> Res<()> {
        if target_pids.is_empty() { return Ok(()); }
        let pfx = ctx.row_pfx(schema.table_id);
        let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
            for (rk, rv) in pg {
                let epk = &rk[pfx.len()..];
                if let Ok(pid) = spec.route_pk_bytes(schema, epk) && target_pids.contains(&pid) {
                    let (cells, row) = ctx.dec_cells(Some(tx), schema, epk, &rv).await?;
                    delete_row_and_indexes(ctx, tx, schema, &row, &cells).await?;
                }
            }
        }
        Ok(())
    }
    pub(super) async fn execute_alter_table(ctx: &Ctx<'_>, tx: &mut Tx, tbl: &str, ops: Vec<Ato>) -> Res<Out> {
        check_not_internal_gidx(tbl)?;
        ctx.priv_check(ctx.database, Some(tbl), P::Ddl)?;
        if crate::session::has_temp_table(ctx.database, tbl) {
            return execute_alter_temp_table(ctx, tx, tbl, ops);
        }
        // Fast-path native AST partition mutations (`DropPartitions` / `AddPartitions`) on partitioned tables.
        if !ops.is_empty() && ops.iter().all(|o| matches!(o, Ato::DropPartitions { .. } | Ato::AddPartitions { .. } | Ato::Algorithm { .. } | Ato::Lock { .. })) {
            let mut out = Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) };
            for op in ops {
                match op {
                    Ato::Algorithm { .. } | Ato::Lock { .. } => {}
                    Ato::DropPartitions { partitions, if_exists } => {
                        let names: Vec<String> = partitions.iter().map(extract_option_str).collect();
                        out = execute_alter_table_drop_partition(ctx, tx, tbl, &names, if_exists).await?;
                    }
                    Ato::AddPartitions { .. } => {
                        return Err(unsup!(
                            "ALTER TABLE ... ADD PARTITION requires explicit partition bounds (VALUES LESS THAN / VALUES IN)"
                        ));
                    }
                    _ => {}
                }
            }
            return Ok(out);
        }
        let mut schema = ctx.need_tbl_upd(ctx.database, tbl, tx).await?;
        ctx.no_concurrent_writes(tx, schema.table_id, &schema.name).await?;
        let (pfx, mut renamed_to, mut changed) = (ctx.row_pfx(schema.table_id), None, false);
        for op in ops {
            match op {
                Ato::Algorithm { .. } | Ato::Lock { .. } => {}
                Ato::SetTblProperties { table_properties } => {
                    for opt in table_properties {
                        changed |= apply_sql_option_to_schema(ctx, tx, &mut schema, &opt).await?;
                    }
                }
                Ato::SetOptionsParens { options } => {
                    for opt in options {
                        changed |= apply_sql_option_to_schema(ctx, tx, &mut schema, &opt).await?;
                    }
                }
                Ato::GenericOptions { options } => {
                    for opt in options {
                        match opt {
                            sqlparser::ast::AlterGenericOption::Add { option, .. }
                            | sqlparser::ast::AlterGenericOption::Set(option) => {
                                let k = ident_name(&option.key);
                                changed |= apply_alter_table_option(&mut schema, &k, Some(option.value.value.as_str()))?;
                            }
                            sqlparser::ast::AlterGenericOption::Drop(key) => {
                                changed |= apply_alter_table_option(&mut schema, &ident_name(&key), None)?;
                            }
                        }
                    }
                }
                Ato::AddColumn { column_def, column_position,.. } => {
                    changed = true;
                    const MAX_TABLE_COLUMNS: usize = 4_096;
                    let cname = ident_name(&column_def.name); let ok = !eq_ci(&cname, "_rowid") && schema.column_index(&cname).is_none();
                    ensure!(ok, sem_err!("invalid or duplicate column '{cname}'")); ensure!(
                        schema.columns.len() < MAX_TABLE_COLUMNS, sem_err!("too many columns in table '{}' (max {MAX_TABLE_COLUMNS})", schema.name)
                    ); let next_cid = schema.next_col_id.checked_add(1).ok_or_else(|| {
                        sem_err!("too many columns in table '{}' (column ID limit exceeded)", schema.name)
                    })?; let dt = ddl_sql_type_to_data_type(&column_def.data_type)?;
                    let opts = column_def.options.into_iter().map(|x| (x.name, x.option)); let dc = def_col_collation(&dt, schema.default_collation);
                    let can_ai = !schema.columns.iter().any(|c| c.auto_increment && !(schema.has_implicit_rowid && c.name == "_rowid"));
                    let (mut add_chks, mut add_fks) = (Vec::new(), Vec::new());
                    let o = parse_col_opts((&cname, &dt, dc, false, can_ai), opts, Some((&mut add_chks, &mut add_fks)))?;
                    let (is_uk, is_pk_opt, is_gen) = (o.is_uk, o.is_pk, o.generated.is_some());
                    ensure!(!is_pk_opt || schema.has_implicit_rowid, sem_err!("multiple primary key defined"));
                    if o.auto_inc && schema.has_implicit_rowid && !is_pk_opt {
                        return Err(sem_err!("incorrect table definition; AUTO_INCREMENT column '{cname}' must be defined as a key"));
                    }
                    let col = make_col_def(schema.next_col_id, cname.clone(), dt, &column_def.data_type, o); validate_enum_definition(&col)?;
                    let (def_val, end, vis) = (if is_gen { D::Null } else { default_column_value(&col)? }, pend(&pfx), ctx.engine.visible_lsn());
                    if !is_gen && !col.nullable && def_val.is_null() && !col.auto_increment {
                        let any = !tx.scan_at_limit(ctx.scoped, &pfx, &end, vis, 1).await?.is_empty();
                        ensure!(!any, DbError::NotNullViolation(cname));
                    } else if !is_gen && (!def_val.is_null() || col.auto_increment) {
                        ctx.check_storage_quota(0)?; let (pre_len, mut cur, mut wb) = (schema.columns.len(), pfx.clone(), 0u64);
                        let mut next_ai = 1u64;
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let mut cells = decoded_cells(&rv, pre_len)?;
                                let v = if col.auto_increment { let x = D::UInt64(next_ai).cast_to(&col.data_type)?; next_ai += 1; x } else { def_val.clone() };
                                let cell = write_blob(ctx, tx, &schema, (&rk[pfx.len()..], col.col_id, None, &v)).await?;
                                if let StoredCell::BlobRef(r) = &cell { wb = wb.saturating_add(r.byte_len as u64); } cells.push(cell);
                                let enc = try_encode_row_cells(&cells)?; ctx.add_quota(&mut wb, enc.len() as u64)?; ctx.put(tx, rk, enc).await?;
                            }
                        }
                        if col.auto_increment && next_ai > 1 {
                            alloc_auto_inc(ctx, tx, schema.table_id, Some(next_ai - 1)).await?;
                        }
                    }
                    schema.columns.push(col); schema.next_col_id = next_cid; reposition_col(ctx, tx, &mut schema, &cname, column_position).await?;
                    if is_gen {
                        generated_col_eval_order(&schema.columns)?;
                        let added_col = schema.columns.iter().find(|c| eq_ci(&c.name, &cname)).cloned();
                        let need_stored = added_col.as_ref().is_some_and(|c| c.generated.as_ref().is_some_and(|g| g.stored));
                        let need_not_null_check = added_col.as_ref().is_some_and(|c| !c.nullable);
                        if need_stored || need_not_null_check {
                            let added_idx = schema.column_index(&cname);
                            let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                                for (rk, rv) in pg {
                                    let epk = &rk[pfx.len()..];
                                    let mut r = ctx.dec_row(Some(tx), &schema, epk, &rv).await?;
                                    populate_generated_columns(&schema, &mut r)?;
                                    if need_not_null_check && let Some(ci) = added_idx && r[ci].is_null() {
                                        return Err(DbError::NotNullViolation(cname));
                                    }
                                    if need_stored {
                                        write_row_and_indexes_with_epk(ctx, tx, &schema, &r, None, Some(epk)).await?;
                                    }
                                }
                            }
                        }
                    }
                    if is_uk {
                        let idx = mk_index(schema.next_index_id, format!("uk_{cname}"), vec![cname.clone()], true, Ik::BTree);
                        backfill_index(ctx, tx, &schema, &idx).await?;
                        schema.next_index_id += 1; schema.indexes.push(idx);
                    }
                    for chk in add_chks {
                        let enf = chk.enforced;
                        schema.check_constraints.push(chk);
                        if enf {
                            let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                                for (rk, rv) in pg {
                                    let r = ctx.dec_row(Some(tx), &schema, &rk[pfx.len()..], &rv).await?; check_table_constraints(&schema, &r)?;
                                }
                            }
                        }
                    }
                    for pfk in add_fks {
                        let sf = (&*schema.name, schema.primary_key.as_slice(), schema.columns.as_slice());
                        let new_fk = resolve_fk(ctx, tx, sf, pfk).await?;
                        let parent_s = if eq_ci(&new_fk.ref_table, &schema.name) { schema.has_inbound_fks = true; None } else {
                            let mut p = ctx.table_for_upd(ctx.database, &new_fk.ref_table, tx).await?
                                .ok_or_else(|| DbError::ForeignKeyViolation(format!("{}: referenced table '{}' not found", new_fk.name, new_fk.ref_table)))?;
                            p.has_inbound_fks = true; ctx.save_schema(&p, tx).await?; Some(p)
                        };
                        let ps = parent_s.as_ref().unwrap_or(&schema);
                        validate_fk_for_existing_rows_batched(ctx, tx, &schema, ps, &new_fk).await?;
                        if let Some(auto_idx) = ensure_fk_child_index(&schema.primary_key, schema.has_implicit_rowid, &mut schema.indexes, &mut schema.next_index_id, &new_fk) {
                            backfill_index(ctx, tx, &schema, &auto_idx).await?;
                        }
                        schema.foreign_keys.push(new_fk);
                    }
                    if is_pk_opt { rebuild_table_pk(ctx, tx, &mut schema, Some(vec![cname])).await?; }
                }
                Ato::ModifyColumn { col_name, data_type, options, column_position } => {
                    changed = true;
                    let cn = ident_name(&col_name); modify_col(ctx, tx, &mut schema, (&cn, &cn, &data_type, Some(options), column_position)).await?;
                }
                Ato::ChangeColumn { old_name, new_name, data_type, options, column_position } => {
                    changed = true;
                    let (on, nn) = (ident_name(&old_name), ident_name(&new_name));
                    modify_col(ctx, tx, &mut schema, (&on, &nn, &data_type, Some(options), column_position)).await?;
                }
                Ato::RenameColumn { old_column_name, new_column_name } => {
                    changed = true;
                    let (on, nn) = (ident_name(&old_column_name), ident_name(&new_column_name));
                    let pos = check_col_rename_target(&schema, &on, &nn, "rename")?; rename_col_refs(ctx, tx, &mut schema, &on, &nn).await?;
                    schema.columns[pos].name = nn;
                }
                Ato::AlterColumn { column_name, op } => {
                    changed = true;
                    let cname = ident_name(&column_name);
                    ensure!(!(schema.has_implicit_rowid && eq_ci(&cname, "_rowid")), sem_err!("cannot alter implicit '_rowid' column"));
                    let pos = schema.column_index(&cname).ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?; match op {
                        Aco::SetDefault { value } => {
                            ensure!(schema.columns[pos].generated.is_none(), sem_err!("cannot set DEFAULT on generated column '{cname}'"));
                            schema.columns[pos].default_expr_sql = Some(format_mysql_node(&value));
                        }
                        Aco::DropDefault => {
                            ensure!(schema.columns[pos].generated.is_none(), sem_err!("cannot drop DEFAULT on generated column '{cname}'"));
                            schema.columns[pos].default_expr_sql = None;
                        }
                        Aco::DropNotNull => {
                            ensure!(!is_pk_col(&schema, &cname), sem_err!("PRIMARY KEY column '{cname}' cannot be nullable"));
                            schema.columns[pos].nullable = true;
                        }
                        Aco::SetNotNull => {
                            let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                            while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                                for (rk, rv) in pg {
                                    let r = ctx.dec_row(Some(tx), &schema, &rk[pfx.len()..], &rv).await?;
                                    ensure!(!r[pos].is_null(), DbError::NotNullViolation(cname));
                                }
                            }
                            schema.columns[pos].nullable = false;
                        }
                        Aco::SetDataType { data_type, .. } => { modify_col(ctx, tx, &mut schema, (&cname, &cname, &data_type, None, None)).await?; }
                        other => return Err(unsup!("ALTER COLUMN {other}")),
                    }
                    validate_enum_definition(&schema.columns[pos])?;
                }
                Ato::RenameTable { table_name: target } => {
                    changed = true;
                    let (new_db, new_t) = match target {
                        RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => resolve_db_and_table(ctx.database, &n)?,
                    }; ensure!(eq_ci(&new_db, ctx.database), unsup!("cross-database RENAME TABLE is not supported"));
                    check_not_internal_gidx(&new_t)?; ctx.priv_check(ctx.database, Some(&new_t), P::Ddl)?; renamed_to = Some(new_t);
                }
                Ato::RenameConstraint { old_name, new_name } => {
                    changed = true;
                    let (on, nn) = (ident_name(&old_name), ident_name(&new_name));
                    if let Some(pos) = schema.indexes.iter().position(|i| eq_ci(&i.name, &on)) {
                        ensure!(!schema.indexes.iter().any(|i| eq_ci(&i.name, &nn)), DbError::IndexExists(nn));
                        schema.indexes[pos].name = nn;
                    } else if let Some(fk) = schema.foreign_keys.iter_mut().find(|f| eq_ci(&f.name, &on)) {
                        fk.name = nn;
                    } else if let Some(ck) = schema.check_constraints.iter_mut().find(|c| eq_ci(&c.name, &on)) {
                        ck.name = nn;
                    } else {
                        return Err(sem_err!("constraint or index '{on}' not found"));
                    }
                }
                Ato::DropColumn { column_names, if_exists,.. } => {
                    changed = true;
                    for cn in column_names {
                        let cname = ident_name(&cn);
                        let Some(pos) = schema.column_index(&cname) else { ensure!(if_exists, DbError::ColumnNotFound(cname)); continue; };
                        ensure!(!is_pk_col(&schema, &cname), sem_err!("cannot drop PRIMARY KEY column '{cname}'")); ensure!(
                            schema.visible_columns().len() > 1,
                            sem_err!("cannot drop the only remaining column '{cname}' from table '{}'", schema.name)
                        ); let fk_hit = schema.foreign_keys.iter().any(|f| f.columns.iter().any(|c| eq_ci(c, &cname)));
                        ensure!(!fk_hit, sem_err!("cannot drop foreign key column '{cname}': drop constraint first"));
                        ctx.check_refs(ctx.database, &schema.name, Some(&cname), tx, "drop").await?;
                        check_col_expr_refs(&schema, &cname, &cname, "drop", false)?; let (drop_idxs, keep): (Vec<_>, _) = schema.indexes
                            .drain(..).partition(|i| index_refs_col(i, &cname));
                        schema.indexes = keep; for i in drop_idxs { ctx.drop_idx_data(tx, schema.table_id, i.index_id, &i.kind).await?; }
                        let rem_col = schema.columns.remove(pos); let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                        while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                            for (rk, rv) in pg {
                                let mut cells = decode_row_cells_bytes(&rv)?; if pos < cells.len() {
                                    if let StoredCell::BlobRef(_) = cells.remove(pos) {
                                        let bk = encode_blob_key(ctx.tid(), schema.table_id, &rk[pfx.len()..], rem_col.col_id);
                                        ctx.del(tx, bk).await?;
                                    }
                                    ctx.put(tx, rk, try_encode_row_cells(&cells)?).await?;
                                }
                            }
                        }
                    }
                }
                Ato::DropIndex { name } => {
                    changed = true;
                    let name = ident_name(&name); let pos = schema.indexes.iter().position(|i| eq_ci(&i.name, &name));
                    let idx = schema.indexes.remove(pos.ok_or(DbError::IndexNotFound(name))?);
                    ctx.drop_idx_data(tx, schema.table_id, idx.index_id, &idx.kind).await?;
                }
                Ato::AddConstraint { constraint, .. } => {
                    changed = true;
                    match constraint {
                        index @ (Tc::Index(_) | Tc::Unique(_)) => {
                            let idx = index_from_constraint(index, &schema.columns, schema.next_index_id)?; let dup = eq_ci(&idx.name, "PRIMARY")
                                || schema.indexes.iter().any(|i| eq_ci(&i.name, &idx.name));
                            ensure!(!dup, DbError::IndexExists(idx.name)); backfill_index(ctx, tx, &schema, &idx).await?;
                            schema.next_index_id += 1; schema.indexes.push(idx);
                        }
                        Tc::FulltextOrSpatial(_) => return Err(unsup!("FULLTEXT and SPATIAL indexes are not supported")),
                        Tc::Check(chk) => {
                            let n = schema.check_constraints.len() + 1;
                            let def = mk_check(chk.name, &schema.name, n, &chk.expr, chk.enforced);
                            let enf = def.enforced;
                            schema.check_constraints.push(def);
                            if enf {
                                let (mut cur, end, vis) = (pfx.clone(), pend(&pfx), ctx.engine.visible_lsn());
                                while let Some(pg) = ctx.scan_latest_page(tx, &mut cur, &end, vis).await? {
                                    for (rk, rv) in pg {
                                        let r = ctx.dec_row(Some(tx), &schema, &rk[pfx.len()..], &rv).await?; check_table_constraints(&schema, &r)?;
                                    }
                                }
                            }
                        }
                        Tc::ForeignKey(fk) => {
                            let cols: Vec<_> = fk.columns.iter().map(ident_name).collect(); let opt = fk.name.clone().map(|n| ident_name(&n));
                            let sf = (&*schema.name, schema.primary_key.as_slice(), schema.columns.as_slice());
                            let new_fk = resolve_fk(ctx, tx, sf, (opt, cols, fk)).await?;
                            let parent_s = if eq_ci(&new_fk.ref_table, &schema.name) { schema.has_inbound_fks = true; None } else {
                                let mut p = ctx.table_for_upd(ctx.database, &new_fk.ref_table, tx).await?.ok_or_else(|| {
                                        let m = format!("{}: referenced table '{}' not found", new_fk.name, new_fk.ref_table);
                                        DbError::ForeignKeyViolation(m)
                                    })?;
                                ctx.no_concurrent_writes(tx, p.table_id, &p.name).await?; p.has_inbound_fks = true;
                                ctx.save_schema(&p, tx).await?; Some(p)
                            }; let ps = parent_s.as_ref().unwrap_or(&schema);
                            validate_fk_for_existing_rows_batched(ctx, tx, &schema, ps, &new_fk).await?;
                            if let Some(auto_idx) = ensure_fk_child_index(&schema.primary_key, schema.has_implicit_rowid, &mut schema.indexes, &mut schema.next_index_id, &new_fk) {
                                backfill_index(ctx, tx, &schema, &auto_idx).await?;
                            }
                            schema.foreign_keys.push(new_fk);
                        }
                        Tc::PrimaryKey(pk) => {
                            ensure!(schema.has_implicit_rowid, sem_err!("multiple primary key defined"));
                            let pk_cols = primary_key_columns(&pk);
                            check_idx_cols(&pk_cols, "PRIMARY KEY", &schema.columns)?;
                            rebuild_table_pk(ctx, tx, &mut schema, Some(pk_cols)).await?;
                        }
                        other => return Err(unsup!("ALTER TABLE ADD CONSTRAINT {other}")),
                    }
                }
                Ato::DropPrimaryKey { .. } => {
                    changed = true;
                    ensure!(!schema.has_implicit_rowid, sem_err!("table '{}' has no explicit PRIMARY KEY", schema.name));
                    for pkc in &schema.primary_key {
                        ctx.check_refs(ctx.database, &schema.name, Some(pkc), tx, "drop PRIMARY KEY on").await?;
                    }
                    if let Some(ai_col) = schema.columns.iter().find(|c| c.auto_increment) {
                        return Err(sem_err!("incorrect table definition; AUTO_INCREMENT column '{}' must be defined as a key", ai_col.name));
                    }
                    rebuild_table_pk(ctx, tx, &mut schema, None).await?;
                }
                Ato::DropForeignKey { name, .. } => {
                    changed = true;
                    let cname = ident_name(&name);
                    let b_fk = schema.foreign_keys.len();
                    schema.foreign_keys.retain(|f| !eq_ci(&f.name, &cname));
                    ensure!(schema.foreign_keys.len() < b_fk, sem_err!("foreign key '{cname}' not found"));
                }
                Ato::DropConstraint { name, if_exists,.. } => {
                    changed = true;
                    let (cname, b_fk, b_ck) = (ident_name(&name), schema.foreign_keys.len(), schema.check_constraints.len());
                    schema.foreign_keys.retain(|f| !eq_ci(&f.name, &cname)); schema.check_constraints.retain(|c| !eq_ci(&c.name, &cname));
                    let miss = schema.foreign_keys.len() == b_fk && schema.check_constraints.len() == b_ck;
                    ensure!(!(miss && !if_exists), sem_err!("constraint '{cname}' not found"));
                }
                Ato::AutoIncrement { value, .. } => {
                    let next_v = parse_auto_increment(&value.value)?;
                    set_table_auto_increment(ctx, tx, &schema, next_v).await?;
                }
                other => return Err(unsup!("ALTER TABLE {other}")),
            }
        }
        if changed {
            ctx.save_schema(&schema, tx).await?;
            if let Some(new_t) = renamed_to { ctx.catalog.rename_table(ctx.tid(), ctx.database, &schema.name, &new_t, tx, ctx.lock_mgr).await?; }
            let (db_id, tid) = (schema.db_id, schema.table_id); ctx.catalog.delete_table_stats_in_tx(ctx.tid(), db_id, tid, tx, ctx.lock_mgr).await?;
        }
        Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
    }
    async fn apply_sql_option_to_schema(ctx: &Ctx<'_>, tx: &mut Tx, schema: &mut Schema, opt: &sqlparser::ast::SqlOption) -> Res<bool> {
        match opt {
            sqlparser::ast::SqlOption::KeyValue { key, value } => {
                let k = uc(&key.to_string()).replace('`', "");
                if k == "AUTO_INCREMENT" {
                    let E::Value(v) = value else { return Err(sem_err!("invalid AUTO_INCREMENT value '{value}'")); };
                    let next_v = parse_auto_increment(&v.value)?;
                    set_table_auto_increment(ctx, tx, schema, next_v).await?;
                    return Ok(false);
                }
                let val_s = extract_option_str(value);
                apply_alter_table_option(schema, &k, Some(&val_s))
            }
            sqlparser::ast::SqlOption::Comment(c) => {
                let s = match c {
                    sqlparser::ast::CommentDef::WithEq(s) | sqlparser::ast::CommentDef::WithoutEq(s) => s.as_str(),
                };
                apply_alter_table_option(schema, "COMMENT", Some(s))
            }
            sqlparser::ast::SqlOption::Ident(id) => {
                apply_alter_table_option(schema, &id.to_string(), None)
            }
            other => Err(unsup!("ALTER TABLE option: {other}")),
        }
    }
}

/// Partition addition descriptor for `execute_alter_table_add_partition`.
#[derive(Debug, Clone)]
pub enum PartitionAddSpec {
    Range(Option<D>),
    RangeColumns(Vec<Option<D>>),
    List { values: Vec<Vec<D>>, is_default: bool },
}

/// Execute `ALTER TABLE` on a session-local `TEMPORARY TABLE` atomically (mutates a clone,
/// commits only if all operations and constraint checks succeed).
fn execute_alter_temp_table(ctx: &Ctx<'_>, tx: &Tx, tbl: &str, ops: Vec<Ato>) -> Res<Out> {
    let lim = ctx.tenant.quota.max_query_memory_bytes.min(crate::session::MAX_TEMP_TABLE_BYTES);
    let mut renamed_to: Option<String> = None;
    crate::session::with_temp_table_budgeted(None, ctx.database, tbl, lim, |orig_schema, orig_store, mem| {
        ctx.check_timeout()?;
        let other_bytes = mem.other_bytes();
        let orig_table_bytes: u64 = orig_store.iter().map(|r| approx_row_bytes(r)).sum();
        let mut running_total = orig_table_bytes;
        ctx.charge_mem(orig_table_bytes)?;
        let mut s = orig_schema.clone();
        let mut rows = orig_store.clone();
        let mut ai_hi = mem.auto_inc_hi;

        let reposition_temp = |s: &mut Schema, rows: &mut [Row], name: &str, pos: Option<MySQLColumnPosition>| -> Res<()> {
            let Some(pos) = pos else { return Ok(()); };
            let from = s.column_index(name).ok_or_else(|| DbError::ColumnNotFound(name.into()))?;
            let to = match pos {
                MySQLColumnPosition::First => 0,
                MySQLColumnPosition::After(id) => {
                    let a = s.column_index(&id.value).filter(|&i| i != from)
                        .ok_or_else(|| DbError::ColumnNotFound(id.value.clone()))?;
                    if a < from { a + 1 } else { a }
                }
            };
            if to == from { return Ok(()); }
            let moved = s.columns.remove(from);
            s.columns.insert(to, moved);
            for (ri, r) in rows.iter_mut().enumerate() {
                ctx.tick(ri)?;
                if from < r.len() {
                    let v = r.remove(from);
                    r.insert(to.min(r.len()), v);
                }
            }
            Ok(())
        };

        for op in ops {
            match op {
                Ato::Algorithm { .. } | Ato::Lock { .. } => {}
                Ato::SetTblProperties { table_properties } => {
                    for opt in table_properties {
                        match opt {
                            sqlparser::ast::SqlOption::KeyValue { key, value } => {
                                let k = uc(&key.to_string()).replace('`', "");
                                let v = extract_option_str(&value);
                                apply_alter_table_option(&mut s, &k, Some(&v))?;
                            }
                            sqlparser::ast::SqlOption::Comment(c) => {
                                let sv = match c {
                                    sqlparser::ast::CommentDef::WithEq(x) | sqlparser::ast::CommentDef::WithoutEq(x) => x,
                                };
                                apply_alter_table_option(&mut s, "COMMENT", Some(&sv))?;
                            }
                            sqlparser::ast::SqlOption::Ident(id) => {
                                apply_alter_table_option(&mut s, &id.to_string(), None)?;
                            }
                            other => return Err(unsup!("ALTER TABLE option: {other}")),
                        }
                    }
                }
                Ato::SetOptionsParens { options } => {
                    for opt in options {
                        if let sqlparser::ast::SqlOption::KeyValue { key, value } = opt {
                            let k = uc(&key.to_string()).replace('`', "");
                            let v = extract_option_str(&value);
                            apply_alter_table_option(&mut s, &k, Some(&v))?;
                        }
                    }
                }
                Ato::GenericOptions { options } => {
                    for opt in options {
                        match opt {
                            sqlparser::ast::AlterGenericOption::Add { option, .. }
                            | sqlparser::ast::AlterGenericOption::Set(option) => {
                                let k = ident_name(&option.key);
                                apply_alter_table_option(&mut s, &k, Some(option.value.value.as_str()))?;
                            }
                            sqlparser::ast::AlterGenericOption::Drop(key) => {
                                apply_alter_table_option(&mut s, &ident_name(&key), None)?;
                            }
                        }
                    }
                }
                Ato::AddColumn { column_def, column_position, .. } => {
                    let cname = ident_name(&column_def.name);
                    ensure!(!eq_ci(&cname, "_rowid") && s.column_index(&cname).is_none(), sem_err!("invalid or duplicate column '{cname}'"));
                    let next_cid = s.next_col_id.checked_add(1).ok_or_else(|| sem_err!("too many columns in table"))?;
                    let dt = ddl_sql_type_to_data_type(&column_def.data_type)?;
                    let dc = def_col_collation(&dt, s.default_collation);
                    let can_ai = !s.columns.iter().any(|c| c.auto_increment && !(s.has_implicit_rowid && c.name == "_rowid"));
                    let (mut add_chks, mut add_fks) = (Vec::new(), Vec::new());
                    let o = parse_col_opts((&cname, &dt, dc, false, can_ai), column_def.options.into_iter().map(|x| (x.name, x.option)), Some((&mut add_chks, &mut add_fks)))?;
                    ensure!(add_fks.is_empty(), unsup!("FOREIGN KEY is not supported on temporary tables"));
                    let (is_uk, is_pk_opt, is_gen) = (o.is_uk, o.is_pk, o.generated.is_some());
                    ensure!(!is_pk_opt || s.has_implicit_rowid, sem_err!("multiple primary key defined"));
                    let col = make_col_def(s.next_col_id, cname.clone(), dt, &column_def.data_type, o);
                    validate_enum_definition(&col)?;
                    let def_val = if is_gen { D::Null } else { default_column_value(&col)? };
                    if !is_gen && !col.nullable && def_val.is_null() && !col.auto_increment {
                        ensure!(rows.is_empty(), DbError::NotNullViolation(cname));
                    }
                    if !col.auto_increment && !rows.is_empty() {
                        let per_row_add = approx_row_bytes(std::slice::from_ref(&def_val)).saturating_sub(64);
                        let projected = running_total.saturating_add(per_row_add.saturating_mul(rows.len() as u64));
                        mem.set_total(other_bytes.saturating_add(projected))?;
                    }
                    let mut next_ai = 1u64;
                    for (ri, r) in rows.iter_mut().enumerate() {
                        ctx.tick(ri)?;
                        let old_b = approx_row_bytes(r);
                        let v = if col.auto_increment {
                            let x = D::UInt64(next_ai).cast_to(&col.data_type)?;
                            ai_hi = ai_hi.max(next_ai);
                            next_ai += 1;
                            x
                        } else {
                            def_val.clone()
                        };
                        r.push(v);
                        let new_b = approx_row_bytes(r);
                        running_total = running_total.saturating_sub(old_b).saturating_add(new_b);
                        mem.set_total(other_bytes.saturating_add(running_total))?;
                    }
                    s.columns.push(col);
                    s.next_col_id = next_cid;
                    reposition_temp(&mut s, &mut rows, &cname, column_position)?;
                    if is_gen {
                        generated_col_eval_order(&s.columns)?;
                        let ci = s.column_index(&cname).unwrap();
                        for (ri, r) in rows.iter_mut().enumerate() {
                            ctx.tick(ri)?;
                            let old_b = approx_row_bytes(r);
                            populate_generated_columns(&s, r)?;
                            ensure!(s.columns[ci].nullable || !r[ci].is_null(), DbError::NotNullViolation(cname.clone()));
                            let new_b = approx_row_bytes(r);
                            running_total = running_total.saturating_sub(old_b).saturating_add(new_b);
                            mem.set_total(other_bytes.saturating_add(running_total))?;
                        }
                    }
                    if is_uk {
                        let idx = mk_index(s.next_index_id, format!("uk_{cname}"), vec![cname.clone()], true, Ik::BTree);
                        s.next_index_id += 1;
                        s.indexes.push(idx);
                    }
                    for chk in add_chks { s.check_constraints.push(chk); }
                    if is_pk_opt {
                        if let Some(rp) = s.has_implicit_rowid.then(|| s.column_index("_rowid")).flatten() {
                            s.columns.remove(rp);
                            for r in &mut rows { if rp < r.len() { r.remove(rp); } }
                        }
                        if let Some(ci) = s.column_index(&cname) { s.columns[ci].nullable = false; }
                        s.primary_key = vec![cname];
                        s.has_implicit_rowid = false;
                    }
                }
                Ato::DropColumn { column_names, if_exists, .. } => {
                    for cn in column_names {
                        let cname = ident_name(&cn);
                        let Some(pos) = s.column_index(&cname) else { ensure!(if_exists, DbError::ColumnNotFound(cname)); continue; };
                        ensure!(!is_pk_col(&s, &cname), sem_err!("cannot drop PRIMARY KEY column '{cname}'"));
                        ensure!(s.visible_columns().len() > 1, sem_err!("cannot drop the only remaining column '{cname}'"));
                        check_col_expr_refs(&s, &cname, &cname, "drop", false)?;
                        s.indexes.retain(|i| !index_refs_col(i, &cname));
                        s.columns.remove(pos);
                        for (ri, r) in rows.iter_mut().enumerate() {
                            ctx.tick(ri)?;
                            if pos < r.len() {
                                let old_b = approx_row_bytes(r);
                                r.remove(pos);
                                running_total = running_total.saturating_sub(old_b).saturating_add(approx_row_bytes(r));
                            }
                        }
                    }
                }
                Ato::ModifyColumn { col_name, data_type, options, column_position } => {
                    let cn = ident_name(&col_name);
                    let pos = check_col_rename_target(&s, &cn, &cn, "modify")?;
                    ensure!(s.columns[pos].generated.is_none(), unsup!("cannot MODIFY generated column '{cn}'"));
                    let new_dt = ddl_sql_type_to_data_type(&data_type)?;
                    let is_pk = is_pk_col(&s, &cn);
                    let old_coll = s.columns[pos].collation;
                    let cid = s.columns[pos].col_id;
                    let mut o = parse_col_opts((&cn, &new_dt, old_coll, is_pk, true), options.into_iter().map(|x| (None, x)), None)?;
                    if !o.explicit_coll {
                        let base = matches!(s.columns[pos].data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)).then_some(old_coll).unwrap_or(s.default_collation);
                        o.collation = def_col_collation(&new_dt, base);
                    }
                    s.columns[pos] = make_col_def(cid, cn.clone(), new_dt, &data_type, o);
                    validate_enum_definition(&s.columns[pos])?;
                    for (ri, r) in rows.iter_mut().enumerate() {
                        ctx.tick(ri)?;
                        let old_b = approx_row_bytes(r);
                        r[pos] = cast_column(&r[pos], &s.columns[pos])?;
                        ensure!(s.columns[pos].nullable || !r[pos].is_null(), DbError::NotNullViolation(cn.clone()));
                        populate_generated_columns(&s, r)?;
                        let new_b = approx_row_bytes(r);
                        running_total = running_total.saturating_sub(old_b).saturating_add(new_b);
                        mem.set_total(other_bytes.saturating_add(running_total))?;
                    }
                    reposition_temp(&mut s, &mut rows, &cn, column_position)?;
                }
                Ato::ChangeColumn { old_name, new_name, data_type, options, column_position } => {
                    let (on, nn) = (ident_name(&old_name), ident_name(&new_name));
                    let pos = check_col_rename_target(&s, &on, &nn, "modify")?;
                    ensure!(s.columns[pos].generated.is_none(), unsup!("cannot CHANGE generated column '{on}'"));
                    let new_dt = ddl_sql_type_to_data_type(&data_type)?;
                    let is_pk = is_pk_col(&s, &on);
                    let old_coll = s.columns[pos].collation;
                    let cid = s.columns[pos].col_id;
                    let mut o = parse_col_opts((&nn, &new_dt, old_coll, is_pk, true), options.into_iter().map(|x| (None, x)), None)?;
                    if !o.explicit_coll {
                        let base = matches!(s.columns[pos].data_type, Dt::Varchar(_) | Dt::Text | Dt::Enum(_)).then_some(old_coll).unwrap_or(s.default_collation);
                        o.collation = def_col_collation(&new_dt, base);
                    }
                    if !eq_ci(&on, &nn) {
                        check_col_expr_refs(&s, &on, &nn, "rename", true)?;
                        for c in &mut s.primary_key { if eq_ci(c, &on) { *c = nn.clone(); } }
                        for idx in &mut s.indexes { for c in &mut idx.columns { if eq_ci(c, &on) { *c = nn.clone(); } } }
                    }
                    s.columns[pos] = make_col_def(cid, nn.clone(), new_dt, &data_type, o);
                    validate_enum_definition(&s.columns[pos])?;
                    for (ri, r) in rows.iter_mut().enumerate() {
                        ctx.tick(ri)?;
                        let old_b = approx_row_bytes(r);
                        r[pos] = cast_column(&r[pos], &s.columns[pos])?;
                        ensure!(s.columns[pos].nullable || !r[pos].is_null(), DbError::NotNullViolation(nn.clone()));
                        populate_generated_columns(&s, r)?;
                        let new_b = approx_row_bytes(r);
                        running_total = running_total.saturating_sub(old_b).saturating_add(new_b);
                        mem.set_total(other_bytes.saturating_add(running_total))?;
                    }
                    reposition_temp(&mut s, &mut rows, &nn, column_position)?;
                }
                Ato::RenameColumn { old_column_name, new_column_name } => {
                    let (on, nn) = (ident_name(&old_column_name), ident_name(&new_column_name));
                    let pos = check_col_rename_target(&s, &on, &nn, "rename")?;
                    check_col_expr_refs(&s, &on, &nn, "rename", true)?;
                    for c in &mut s.primary_key { if eq_ci(c, &on) { *c = nn.clone(); } }
                    for idx in &mut s.indexes { for c in &mut idx.columns { if eq_ci(c, &on) { *c = nn.clone(); } } }
                    s.columns[pos].name = nn;
                }
                Ato::AlterColumn { column_name, op } => {
                    let cname = ident_name(&column_name);
                    let pos = s.column_index(&cname).ok_or_else(|| DbError::ColumnNotFound(cname.clone()))?;
                    match op {
                        Aco::SetDefault { value } => s.columns[pos].default_expr_sql = Some(format_mysql_node(&value)),
                        Aco::DropDefault => s.columns[pos].default_expr_sql = None,
                        Aco::DropNotNull => {
                            ensure!(!is_pk_col(&s, &cname), sem_err!("PRIMARY KEY column '{cname}' cannot be nullable"));
                            s.columns[pos].nullable = true;
                        }
                        Aco::SetNotNull => {
                            for (ri, r) in rows.iter().enumerate() {
                                ctx.tick(ri)?;
                                ensure!(!r[pos].is_null(), DbError::NotNullViolation(cname.clone()));
                            }
                            s.columns[pos].nullable = false;
                        }
                        Aco::SetDataType { data_type, .. } => {
                            let new_dt = ddl_sql_type_to_data_type(&data_type)?;
                            s.columns[pos].data_type = new_dt;
                            for (ri, r) in rows.iter_mut().enumerate() {
                                ctx.tick(ri)?;
                                let old_b = approx_row_bytes(r);
                                r[pos] = cast_column(&r[pos], &s.columns[pos])?;
                                let new_b = approx_row_bytes(r);
                                running_total = running_total.saturating_sub(old_b).saturating_add(new_b);
                                mem.set_total(other_bytes.saturating_add(running_total))?;
                            }
                        }
                        other => return Err(unsup!("ALTER COLUMN {other}")),
                    }
                    validate_enum_definition(&s.columns[pos])?;
                }
                Ato::AddConstraint { constraint, .. } => match constraint {
                    index @ (Tc::Index(_) | Tc::Unique(_)) => {
                        let idx = index_from_constraint(index, &s.columns, s.next_index_id)?;
                        ensure!(!eq_ci(&idx.name, "PRIMARY") && !s.indexes.iter().any(|i| eq_ci(&i.name, &idx.name)), DbError::IndexExists(idx.name));
                        s.next_index_id += 1;
                        s.indexes.push(idx);
                    }
                    Tc::Check(chk) => {
                        let n = s.check_constraints.len() + 1;
                        s.check_constraints.push(mk_check(chk.name, &s.name, n, &chk.expr, chk.enforced));
                    }
                    Tc::PrimaryKey(pk) => {
                        ensure!(s.has_implicit_rowid, sem_err!("multiple primary key defined"));
                        let pk_cols = primary_key_columns(&pk);
                        check_idx_cols(&pk_cols, "PRIMARY KEY", &s.columns)?;
                        if let Some(rp) = s.column_index("_rowid") {
                            s.columns.remove(rp);
                            for r in &mut rows { if rp < r.len() { r.remove(rp); } }
                        }
                        for p in &pk_cols {
                            let ci = s.column_index(p).unwrap();
                            for r in &rows { ensure!(!r[ci].is_null(), DbError::NotNullViolation(p.clone())); }
                            s.columns[ci].nullable = false;
                        }
                        s.primary_key = pk_cols;
                        s.has_implicit_rowid = false;
                    }
                    other => return Err(unsup!("ALTER TEMPORARY TABLE ADD CONSTRAINT {other}")),
                },
                Ato::DropIndex { name } => {
                    let nm = ident_name(&name);
                    let pos = s.indexes.iter().position(|i| eq_ci(&i.name, &nm)).ok_or(DbError::IndexNotFound(nm))?;
                    s.indexes.remove(pos);
                }
                Ato::DropConstraint { name, if_exists, .. } => {
                    let nm = ident_name(&name);
                    let before = s.check_constraints.len();
                    s.check_constraints.retain(|c| !eq_ci(&c.name, &nm));
                    ensure!(s.check_constraints.len() < before || if_exists, sem_err!("constraint '{nm}' not found"));
                }
                Ato::RenameTable { table_name: target } => {
                    let (new_db, new_t) = match target {
                        RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => resolve_db_and_table(ctx.database, &n)?,
                    };
                    ensure!(eq_ci(&new_db, ctx.database), unsup!("cross-database RENAME TABLE is not supported"));
                    check_not_internal_gidx(&new_t)?;
                    renamed_to = Some(new_t);
                }
                Ato::AutoIncrement { value, .. } => {
                    let req = parse_auto_increment(&value.value)?;
                    let max_cur = s.columns.iter().position(|c| c.auto_increment).map_or(0, |ci| {
                        rows.iter().filter_map(|r| r[ci].as_decimal().and_then(|d| d.to_u64())).max().unwrap_or(0)
                    });
                    ai_hi = req.max(max_cur.saturating_add(1)).saturating_sub(1);
                }
                other => return Err(unsup!("ALTER TEMPORARY TABLE {other}")),
            }
        }

        // Validate all constraints and unique/PK keys across all rows before committing.
        let mut keys = temp::UniqueKeys::default();
        let mut total = 0u64;
        for (ri, r) in rows.iter().enumerate() {
            ctx.tick(ri)?;
            validate_row(&s, r)?;
            keys.add(&s, r, ri)?;
            total = total.saturating_add(approx_row_bytes(r));
        }
        mem.set_total(other_bytes.saturating_add(total))?;
        mem.auto_inc_hi = ai_hi;
        *orig_schema = s;
        *orig_store = rows;
        Ok(())
    })
    .ok_or_else(|| DbError::TableNotFound(tbl.into()))??;

    if let Some(new_t) = renamed_to {
        crate::session::rename_temp_table(ctx.database, tbl, &new_t)?;
    }
    Ok(Out { executed_ddl: true, ..Out::empty_ok(tx.read_ts) })
}

fns! {
    pub(super) fn default_column_value(col: &Col) -> Res<D> {
        if let Some(sql) = &col.default_expr_sql {
            let parsed = parse_single_expr(sql)?;
            let raw = eval_expr(&parsed, &[], &Scope::default())?;
            if matches!(col.data_type, Dt::Timestamp | Dt::TimestampFsp(_))
                && parse_on_update_precision(&col.data_type, &parsed).is_ok()
                && let D::Timestamp(local_us) = raw
            {
                let tz = crate::session::time_zone();
                let utc_us = tz.local_to_utc_micros(local_us);
                return cast_column(&D::Timestamp(utc_us), col);
            }
            return cast_column(&raw, col);
        }
        if !col.nullable && let Dt::Enum(members) = &col.data_type
        { return Ok(D::Enum(1, members[0].clone())); }
        Ok(D::Null)
    }
    pub(super) fn validate_enum_definition(col: &Col) -> Res<()> {
        let Dt::Enum(members) = &col.data_type else { return Ok(()); }; let mut seen = HashSet::new(); for label in members {
            let key = normalize_datum_for_collation(&D::String(label.clone()), col.collation);
            ensure!(seen.insert(key), sem_err!("duplicate ENUM member '{label}'"));
        }
        let v = default_column_value(col)?; let bad = matches!(v, D::Enum(0, _)) || (!col.nullable && v.is_null());
        ensure!(!bad, sem_err!("invalid default for '{}'", col.name)); Ok(())
    }
}
