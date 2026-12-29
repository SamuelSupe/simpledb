use serde::{Deserialize, Serialize};
use simpledb_common::{
    ApiKeyRole, Collation, DataType, DatabaseId, Datum, IndexId, Lsn, RbacGrant, RbacRole, TableId, TenantId, TenantQuota, TenantStatus,
};
use std::collections::HashMap;
use std::fmt::Write;
macro_rules! dto {
    ($($(#[$a:meta])* $name:ident { $($(#[$fa:meta])* $f:ident: $t:ty),* $(,)? };)*) => {
        $(
            #[derive(Debug, Clone, Serialize, Deserialize)]
            $(#[$a])*
            pub struct $name { $( $(#[$fa])* pub $f: $t, )* }
        )*
    };
}
macro_rules! ts_fns { ($s:ident; $($n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr;)*) => { $(pub fn $n(&$s $(, $a: $t)*) -> $r { $b })* }; }
fn default_true() -> bool { true }
pub(crate) mod typed_datum {
    use bytes::BytesMut;
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
    use simpledb_common::Datum;
    use simpledb_common::codec::{decode_datum_memcomparable, encode_datum_memcomparable};
    #[derive(Serialize)]
    struct Tagged {
        #[serde(rename = "$smdb_datum")]
        hex: String,
    }
    fn tag(d: &Datum) -> Tagged { let mut b = BytesMut::with_capacity(24); encode_datum_memcomparable(d, &mut b); Tagged { hex: hex::encode(&b) } }
    pub fn from_val(v: serde_json::Value) -> Result<Datum, String> {
        if let Some(h) = v.get("$smdb_datum").and_then(|x| x.as_str()) {
            let b = hex::decode(h).map_err(|e| format!("bad datum hex: {e}"))?; return decode_datum_memcomparable(&b)
                .map(|(d, _)| d).map_err(|e| e.to_string());
        }
        serde_json::from_value(v).map_err(|e| e.to_string())
    }
    macro_rules! datum_serde {
        ($st:ty, $dt:ty, $sv:ident => $se:expr, $dv:ident => $de:expr) => {
            pub fn serialize<S: Serializer>($sv: $st, s: S) -> Result<S::Ok, S::Error> {
                if s.is_human_readable() { $se.serialize(s) } else { $sv.serialize(s) }
            }
            pub fn deserialize<'de, D: Deserializer<'de>>($dv: D) -> Result<$dt, D::Error> {
                if !$dv.is_human_readable() { return Deserialize::deserialize($dv); }
                $de
            }
        };
    }
    datum_serde! { &Datum, Datum, d => tag(d), de => from_val(Deserialize::deserialize(de)?).map_err(Error::custom) }
    pub mod opt {
        use super::*;
        datum_serde! { &Option<Datum>, Option<Datum>, v => v.as_ref().map(tag), de => match Option::<serde_json::Value>::deserialize(de)? { None | Some(serde_json::Value::Null) => Ok(None), Some(v) => from_val(v).map(Some).map_err(Error::custom) } }
    }
    pub mod mcv {
        use super::*;
        datum_serde! { &[(Datum, u64)], Vec<(Datum, u64)>, v => v.iter().map(|(d, c)| (tag(d), *c)).collect::<Vec<_>>(), de => Vec::<(serde_json::Value, u64)>::deserialize(de)?.into_iter().map(|(v, c)| from_val(v).map(|dt| (dt, c)).map_err(Error::custom)).collect() }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum IndexState {
    WriteOnly,
    #[default]
    Ready,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexKind { BTree, Functional { expr_sql: String }, MultiValued { expr_sql: String, elem_type: DataType }, Inverted(InvertedIndexOptions) }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ReferentialAction {
    #[default]
    Restrict, NoAction, Cascade, SetNull,
}
impl ReferentialAction {
    pub fn sql_name(self) -> &'static str {
        match self { Self::Restrict => "RESTRICT", Self::NoAction => "NO ACTION", Self::Cascade => "CASCADE", Self::SetNull => "SET NULL" }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerTiming { Before, After }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerEvent { Insert, Update, Delete }
// Keep field order intact for positional bincode RPCs.
dto! {
    ApiKeyRecord { key_id: String, key_hash: String, role: ApiKeyRole, created_at_unix: u64, #[serde(default)] rbac_roles: Vec<String>, #[serde(default)] grants: Vec<RbacGrant> };
    TenantMeta { tenant_id: TenantId, slug: String, status: TenantStatus, quota: TenantQuota, api_keys: Vec<ApiKeyRecord>, created_at_unix: u64, #[serde(default)] rbac_roles: Vec<RbacRole> };
    HistBucket { #[serde(with = "typed_datum")] lower: Datum, #[serde(with = "typed_datum")] upper: Datum, count: u64, ndv: u64 };
    #[derive(Default)] #[serde(default)] ColumnStats { ndv: u64, null_count: u64, #[serde(with = "typed_datum::opt")] min_val: Option<Datum>, #[serde(with = "typed_datum::opt")] max_val: Option<Datum>, #[serde(with = "typed_datum::mcv")] mcv: Vec<(Datum, u64)>, histogram: Vec<HistBucket> };
    TableStats { db_id: DatabaseId, table_id: TableId, row_count: u64, sample_rows: u64, updated_at_unix: u64, analyzed_lsn: Lsn, #[serde(default)] columns: HashMap<String, ColumnStats> };
    DatabaseSchema { db_id: DatabaseId, name: String };
    #[derive(PartialEq, Eq)] GeneratedColumnDef { expr_sql: String, stored: bool };
    #[derive(PartialEq, Eq)] ColumnDef { col_id: u16, name: String, data_type: DataType, #[serde(default)] declared_type: Option<String>, nullable: bool, default_expr_sql: Option<String>, #[serde(default)] on_update_precision: Option<u8>, auto_increment: bool, generated: Option<GeneratedColumnDef>, #[serde(default)] collation: Collation, #[serde(default)] comment: Option<String> };
    #[derive(PartialEq, Eq)] #[serde(default)] InvertedIndexOptions { max_depth: usize, exclude_paths: Vec<String> };
    #[derive(PartialEq, Eq)] IndexDef { index_id: IndexId, name: String, columns: Vec<String>, is_unique: bool, #[serde(default)] is_global: bool, kind: IndexKind, #[serde(default)] state: IndexState, #[serde(default)] col_desc: Vec<bool>, #[serde(default)] prefix_lens: Vec<Option<u32>>, #[serde(default = "default_true")] visible: bool };
    #[derive(PartialEq, Eq)] ForeignKeyDef { name: String, columns: Vec<String>, ref_table: String, ref_columns: Vec<String>, #[serde(default)] on_delete: ReferentialAction, #[serde(default)] on_update: ReferentialAction };
    #[derive(PartialEq, Eq)] CheckConstraintDef { name: String, expr_sql: String, #[serde(default = "default_true")] enforced: bool };
    ViewSchema { db_id: DatabaseId, name: String, query_sql: String, #[serde(default)] columns: Vec<String> };
    TriggerSchema { db_id: DatabaseId, name: String, table_name: String, timing: TriggerTiming, event: TriggerEvent, body_sql: String, #[serde(default)] definer_role: Option<ApiKeyRole>, #[serde(default)] definer_enforce_rbac: bool, #[serde(default)] definer_grants: Vec<RbacGrant> };
    TableSchema { #[serde(default)] default_collation: Collation, table_id: TableId, db_id: DatabaseId, name: String, columns: Vec<ColumnDef>, primary_key: Vec<String>, has_implicit_rowid: bool, indexes: Vec<IndexDef>, #[serde(default)] foreign_keys: Vec<ForeignKeyDef>, #[serde(default)] check_constraints: Vec<CheckConstraintDef>, #[serde(default)] has_inbound_fks: bool, #[serde(default)] has_triggers: bool, next_col_id: u16, next_index_id: IndexId, blob_inline_threshold_bytes: usize, #[serde(default)] partition: Option<crate::partition::PartitionSpec>, #[serde(default)] schema_version: u64, #[serde(default)] partition_group: Option<String>, #[serde(default)] comment: Option<String>, #[serde(default)] created_at_unix: u64 };
}

impl Default for InvertedIndexOptions { fn default() -> Self { Self { max_depth: 12, exclude_paths: Vec::new() } } }
impl IndexDef {
    ts_fns! { self;
        is_col_desc(i: usize) -> bool => self.col_desc.get(i).copied().unwrap_or(false);
        col_prefix_len(i: usize) -> Option<u32> => self.prefix_lens.get(i).copied().flatten();
        has_desc() -> bool => self.col_desc.iter().any(|&b| b);
        has_prefix() -> bool => self.prefix_lens.iter().any(Option::is_some);
    }
}
impl ColumnDef {
    ts_fns! { self;
        collation_name() -> &'static str => if self.collation == Collation::Utf8mb4Bin && !matches!(self.data_type, DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) { "utf8mb4_bin" } else { self.collation.sql_name() };
        sql_type() -> String => self.declared_type.clone().unwrap_or_else(|| self.data_type.to_string());
    }
    /// MySQL-accurate column collation: `Some(collation)` for string/enum types,
    /// `Some("binary")` for `BINARY`/`VARBINARY`/`BLOB`, and `None` for non-string/non-binary types.
    pub fn sql_collation_name(&self) -> Option<&'static str> {
        match self.data_type {
            DataType::Varchar(_) | DataType::Text | DataType::Enum(_) => Some(self.collation.sql_name()),
            DataType::Binary(_) | DataType::Varbinary(_) | DataType::Blob => Some("binary"),
            _ => None,
        }
    }
}

fn q_ident(s: &str) -> String { format!("`{}`", s.replace('`', "``")) }
fn fmt_cols(v: &[String]) -> String { v.iter().map(|c| q_ident(c)).collect::<Vec<_>>().join(", ") }
fn fmt_fk(fk: &ForeignKeyDef) -> String {
    format!(
        "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({}) ON DELETE {} ON UPDATE {}", q_ident(&fk.name),
        fmt_cols(&fk.columns), q_ident(&fk.ref_table), fmt_cols(&fk.ref_columns), fk.on_delete.sql_name(), fk.on_update.sql_name()
    )
}

impl TableSchema {
    ts_fns! { self;
        column_index(name: &str) -> Option<usize> => self.columns.iter().position(|c| c.name.eq_ignore_ascii_case(name));
        pk_col_indices() -> Vec<usize> => self.primary_key.iter().filter_map(|pk| self.column_index(pk)).collect();
        visible_columns() -> Vec<(usize, &ColumnDef)> => self.columns.iter().enumerate().filter(|(_, c)| !(self.has_implicit_rowid && c.name == "_rowid")).collect();
        has_generated_columns() -> bool => self.columns.iter().any(|c| c.generated.is_some());
        has_ci_pk() -> bool => self.pk_col_indices().into_iter().any(|i| self.columns[i].collation.is_case_insensitive());
        is_partitioned() -> bool => self.partition.is_some();
        has_visible_auto_increment() -> bool => self.columns.iter().any(|c| c.auto_increment && !(self.has_implicit_rowid && c.name == "_rowid"));
        has_normalized_pk() -> bool => self.pk_col_indices().into_iter().any(|i| self.columns[i].collation.normalizes_keys());
        show_create_table() -> String => self.show_create_table_opts_ext(true, None);
        show_create_table_with_auto_increment(auto_increment: Option<u64>) -> String => self.show_create_table_opts_ext(true, auto_increment);
        show_create_table_without_fks() -> String => self.show_create_table_opts_ext(false, None);
        show_add_foreign_key_ddls() -> Vec<String> => self.foreign_keys.iter().map(|fk| format!("ALTER TABLE {} ADD {}", q_ident(&self.name), fmt_fk(fk))).collect();
        partition_info_rows() -> Vec<crate::partition::PartitionInfoRow> => self.partition.as_ref().map_or_else(Vec::new, crate::partition::PartitionSpec::info_rows);
        partition_info_rows_with_stats(stats: &HashMap<u32, (u64, u64)>) -> Vec<crate::partition::PartitionInfoRow> => self.partition.as_ref().map_or_else(Vec::new, |p| p.info_rows_with_stats(stats));
    }
    fn show_create_table_opts_ext(&self, include_fks: bool, auto_increment: Option<u64>) -> String {
        let mut parts: Vec<String> = self.visible_columns().into_iter().map(|(_, c)| {
                let mut s = format!("{} {}", q_ident(&c.name), c.sql_type());
                if matches!(c.data_type, DataType::Varchar(_) | DataType::Text | DataType::Enum(_)) && c.collation != self.default_collation
                { let _ = write!(s, " COLLATE {}", c.collation.sql_name()); }
                if let Some(g) = &c.generated {
                    let kind = if g.stored { "STORED" } else { "VIRTUAL" }; let _ = write!(s, " GENERATED ALWAYS AS ({}) {kind}", g.expr_sql);
                }
                if !c.nullable { s.push_str(" NOT NULL"); }
                if c.auto_increment { s.push_str(" AUTO_INCREMENT"); }
                if let Some(d) = &c.default_expr_sql { let _ = write!(s, " DEFAULT {d}"); }
                if let Some(p) = c.on_update_precision {
                    if p == 0 {
                        s.push_str(" ON UPDATE CURRENT_TIMESTAMP");
                    } else {
                        let _ = write!(s, " ON UPDATE CURRENT_TIMESTAMP({p})");
                    }
                }
                if let Some(ref cm) = c.comment { let _ = write!(s, " COMMENT '{}'", cm.replace('\\', "\\\\").replace('\'', "''")); }
                s
            }).collect();
        if !self.has_implicit_rowid && !self.primary_key.is_empty() { parts.push(format!("PRIMARY KEY ({})", fmt_cols(&self.primary_key))); }
        for idx in self.indexes.iter().filter(|i| i.state == IndexState::Ready) {
            let (u, nm) = (if idx.is_unique { "UNIQUE " } else { "" }, q_ident(&idx.name));
            let vis_suffix = if idx.visible { "" } else { " /*!80000 INVISIBLE */" };
            parts.push(match &idx.kind {
                IndexKind::BTree => {
                    let cols = idx.columns.iter().enumerate().map(|(i, c)| {
                        let mut s = q_ident(c);
                        if let Some(n) = idx.col_prefix_len(i) { let _ = write!(s, "({n})"); }
                        if idx.is_col_desc(i) { s.push_str(" DESC"); }
                        s
                    }).collect::<Vec<_>>().join(", ");
                    format!("{u}KEY {nm} ({cols}){vis_suffix}")
                }
                IndexKind::Functional { expr_sql } => format!("{u}KEY {nm} (({expr_sql})){vis_suffix}"),
                IndexKind::MultiValued { expr_sql, elem_type } => { format!("{u}KEY {nm} ((CAST({expr_sql} AS {elem_type} ARRAY))){vis_suffix}") }
                // BUG-63 + BUG-106a: preserve non-default InvertedIndexOptions with \\ & '' esc.
                IndexKind::Inverted(opts) => {
                    let base = format!("KEY {nm} ({}) USING INVERTED", fmt_cols(&idx.columns));
                    if *opts == InvertedIndexOptions::default() { format!("{base}{vis_suffix}") } else {
                        let js = serde_json::to_string(opts).unwrap_or_default().replace('\\', "\\\\").replace('\'', "''");
                        format!("{base} COMMENT 'smdb_inv:{js}'{vis_suffix}")
                    }
                }
            });
        }
        if include_fks { parts.extend(self.foreign_keys.iter().map(fmt_fk)); }
        for ck in &self.check_constraints {
            let enf_suffix = if ck.enforced { "" } else { " /*!80016 NOT ENFORCED */" };
            parts.push(format!("CONSTRAINT {} CHECK ({}){enf_suffix}", q_ident(&ck.name), ck.expr_sql));
        }
        let charset = self.default_collation.charset();
        let mut ddl = format!("CREATE TABLE {} (\n  {}\n)", q_ident(&self.name), parts.join(",\n  "));
        if let Some(next_ai) = auto_increment {
            let _ = write!(ddl, " AUTO_INCREMENT={next_ai}");
        }
        let _ = write!(ddl, " DEFAULT CHARSET={charset} COLLATE={}", self.default_collation.sql_name());
        if let Some(ref cm) = self.comment { let _ = write!(ddl, " COMMENT='{}'", cm.replace('\\', "\\\\").replace('\'', "''")); }
        if let Some(ref pg) = self.partition_group { let _ = write!(ddl, " PARTITION GROUP {}", q_ident(pg)); }
        if let Some(ref p) = self.partition { let _ = write!(ddl, " {}", p.show_partition_clause()); }
        ddl
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_schema() -> TableSchema {
        TableSchema {
            default_collation: Collation::MysqlGeneralCi,
            table_id: 10,
            db_id: 1,
            name: "events".into(),
            columns: vec![
                ColumnDef {
                    col_id: 1,
                    name: "id".into(),
                    data_type: DataType::BigInt,
                    declared_type: None,
                    nullable: false,
                    default_expr_sql: None,
                    on_update_precision: None,
                    auto_increment: true,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                },
                ColumnDef {
                    col_id: 2,
                    name: "updated_at".into(),
                    data_type: DataType::Timestamp,
                    declared_type: None,
                    nullable: true,
                    default_expr_sql: Some("CURRENT_TIMESTAMP".into()),
                    on_update_precision: Some(0),
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                },
                ColumnDef {
                    col_id: 3,
                    name: "precise_at".into(),
                    data_type: DataType::TimestampFsp(3),
                    declared_type: None,
                    nullable: true,
                    default_expr_sql: None,
                    on_update_precision: Some(3),
                    auto_increment: false,
                    generated: None,
                    collation: Collation::Utf8mb4Bin,
                    comment: None,
                },
            ],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![IndexDef {
                index_id: 1,
                name: "idx_inv".into(),
                columns: vec!["updated_at".into()],
                is_unique: false,
                is_global: false,
                kind: IndexKind::BTree,
                state: IndexState::Ready,
                col_desc: vec![],
                prefix_lens: vec![],
                visible: false,
            }],
            foreign_keys: vec![],
            check_constraints: vec![CheckConstraintDef {
                name: "chk_id".into(),
                expr_sql: "id > 0".into(),
                enforced: false,
            }],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 4,
            next_index_id: 2,
            blob_inline_threshold_bytes: 4096,
            partition: Some(
                crate::partition::PartitionSpec::new_hash(
                    vec!["id".into()],
                    crate::partition::HashAlgo::ModInt,
                    4,
                    &["c1".into(), "c2".into()],
                )
                .unwrap(),
            ),
            schema_version: 1,
            partition_group: None,
            comment: Some("audit log".into()),
            created_at_unix: 0,
        }
    }

    #[test]
    fn show_create_table_mysql8_formatting_and_serde_defaults() {
        let s = base_schema();
        let ddl = s.show_create_table_with_auto_increment(Some(42));
        assert!(ddl.contains("ON UPDATE CURRENT_TIMESTAMP,"), "must strip (0): {ddl}");
        assert!(!ddl.contains("CURRENT_TIMESTAMP(0)"), "must not emit (0): {ddl}");
        assert!(ddl.contains("ON UPDATE CURRENT_TIMESTAMP(3)"), "must preserve >0 fsp: {ddl}");
        assert!(ddl.contains("DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"), "{ddl}");
        assert!(ddl.contains("/*!80000 INVISIBLE */"), "{ddl}");
        assert!(ddl.contains("/*!80016 NOT ENFORCED */"), "{ddl}");
        let ai_pos = ddl.find("AUTO_INCREMENT=42").expect("AUTO_INCREMENT=42");
        let cs_pos = ddl.find("DEFAULT CHARSET=utf8mb4").expect("DEFAULT CHARSET");
        let cm_pos = ddl.find("COMMENT='audit log'").expect("COMMENT");
        let pt_pos = ddl.find("PARTITION BY HASH").expect("PARTITION BY");
        assert!(ai_pos < cs_pos && cs_pos < cm_pos && cm_pos < pt_pos, "wrong option order: {ddl}");

        // Backward-compatible serde defaults for visible & enforced when omitted from legacy JSON.
        let legacy_idx = r#"{"index_id":1,"name":"i","columns":["a"],"is_unique":false,"kind":"BTree"}"#;
        let idx: IndexDef = serde_json::from_str(legacy_idx).unwrap();
        assert!(idx.visible);
        let legacy_chk = r#"{"name":"c","expr_sql":"a > 0"}"#;
        let chk: CheckConstraintDef = serde_json::from_str(legacy_chk).unwrap();
        assert!(chk.enforced);

        // partition_info_rows exposes 4 rows with 1-based ordinal positions.
        let info = s.partition_info_rows();
        assert_eq!(info.len(), 4);
        assert_eq!(info[0].partition_ordinal_position, 1);
        assert_eq!(info[0].partition_method, "HASH");
        assert_eq!(info[0].partition_expression, "`id`");
    }

    #[test]
    fn schema1_sql_collation_name_matches_mysql_semantics() {
        let mk = |dt: DataType, coll: Collation| ColumnDef {
            col_id: 1,
            name: "c".into(),
            data_type: dt,
            declared_type: None,
            nullable: true,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            generated: None,
            collation: coll,
            comment: None,
        };
        assert_eq!(mk(DataType::Int, Collation::Utf8mb4Bin).sql_collation_name(), None);
        assert_eq!(mk(DataType::BigInt, Collation::Utf8mb4Bin).sql_collation_name(), None);
        assert_eq!(mk(DataType::Date, Collation::Utf8mb4Bin).sql_collation_name(), None);
        assert_eq!(mk(DataType::Decimal { precision: 10, scale: 2 }, Collation::Utf8mb4Bin).sql_collation_name(), None);
        assert_eq!(mk(DataType::Binary(16), Collation::Utf8mb4Bin).sql_collation_name(), Some("binary"));
        assert_eq!(mk(DataType::Varbinary(32), Collation::Utf8mb4Bin).sql_collation_name(), Some("binary"));
        assert_eq!(mk(DataType::Blob, Collation::Utf8mb4Bin).sql_collation_name(), Some("binary"));
        assert_eq!(mk(DataType::Varchar(Some(64)), Collation::MysqlGeneralCi).sql_collation_name(), Some("utf8mb4_general_ci"));
        assert_eq!(mk(DataType::Text, Collation::Utf8mb4GeneralCi).sql_collation_name(), Some("utf8mb4_0900_ai_ci"));
    }
}
