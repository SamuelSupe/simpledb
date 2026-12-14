use serde::{Deserialize, Serialize};
use simpledb_common::{
    ApiKeyRole, Collation, DataType, DatabaseId, Datum, IndexId, Lsn, RbacGrant, RbacRole, TableId,
    TenantId, TenantQuota, TenantStatus,
};
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub key_id: String,
    pub key_hash: String,
    pub role: ApiKeyRole,
    pub created_at_unix: u64,
    #[serde(default)]
    pub rbac_roles: Vec<String>,
    #[serde(default)]
    pub grants: Vec<RbacGrant>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantMeta {
    pub tenant_id: TenantId,
    pub slug: String,
    pub status: TenantStatus,
    pub quota: TenantQuota,
    pub api_keys: Vec<ApiKeyRecord>,
    pub created_at_unix: u64,
    #[serde(default)]
    pub rbac_roles: Vec<RbacRole>,
}
pub(crate) mod typed_datum {
    use bytes::BytesMut;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use simpledb_common::{
        Datum,
        codec::{decode_datum_memcomparable, encode_datum_memcomparable},
    };
    #[derive(Serialize, Deserialize)]
    struct Tagged {
        #[serde(rename = "$smdb_datum")]
        hex: String,
    }
    fn enc_hex(d: &Datum) -> String {
        let mut b = BytesMut::with_capacity(24);
        encode_datum_memcomparable(d, &mut b);
        hex::encode(&b)
    }
    pub fn from_val(v: serde_json::Value) -> Result<Datum, String> {
        if let Some(h) = v
            .as_object()
            .and_then(|o| o.get("$smdb_datum"))
            .and_then(|x| x.as_str())
        {
            return decode_datum_memcomparable(
                &hex::decode(h).map_err(|e| format!("bad datum hex: {e}"))?,
            )
            .map(|(d, _)| d)
            .map_err(|e| e.to_string());
        }
        serde_json::from_value(v).map_err(|e| e.to_string())
    }
    pub fn serialize<S: Serializer>(d: &Datum, s: S) -> Result<S::Ok, S::Error> {
        if !s.is_human_readable() {
            return d.serialize(s);
        }
        Tagged { hex: enc_hex(d) }.serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Datum, D::Error> {
        if !d.is_human_readable() {
            return Datum::deserialize(d);
        }
        from_val(serde_json::Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }
    pub mod opt {
        use super::*;
        pub fn serialize<S: Serializer>(v: &Option<Datum>, s: S) -> Result<S::Ok, S::Error> {
            if !s.is_human_readable() {
                return v.serialize(s);
            }
            match v {
                Some(d) => super::serialize(d, s),
                None => s.serialize_none(),
            }
        }
        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Datum>, D::Error> {
            if !d.is_human_readable() {
                return Option::<Datum>::deserialize(d);
            }
            match Option::<serde_json::Value>::deserialize(d)? {
                None | Some(serde_json::Value::Null) => Ok(None),
                Some(v) => from_val(v).map(Some).map_err(serde::de::Error::custom),
            }
        }
    }
    pub mod mcv {
        use super::*;
        pub fn serialize<S: Serializer>(v: &[(Datum, u64)], s: S) -> Result<S::Ok, S::Error> {
            if !s.is_human_readable() {
                return v.serialize(s);
            }
            v.iter()
                .map(|(d, c)| (Tagged { hex: enc_hex(d) }, *c))
                .collect::<Vec<_>>()
                .serialize(s)
        }
        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<(Datum, u64)>, D::Error> {
            if !d.is_human_readable() {
                return Vec::<(Datum, u64)>::deserialize(d);
            }
            Vec::<(serde_json::Value, u64)>::deserialize(d)?
                .into_iter()
                .map(|(v, c)| {
                    from_val(v)
                        .map(|dt| (dt, c))
                        .map_err(serde::de::Error::custom)
                })
                .collect()
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistBucket {
    #[serde(with = "typed_datum")]
    pub lower: Datum,
    #[serde(with = "typed_datum")]
    pub upper: Datum,
    pub count: u64,
    pub ndv: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ColumnStats {
    pub ndv: u64,
    pub null_count: u64,
    #[serde(with = "typed_datum::opt")]
    pub min_val: Option<Datum>,
    #[serde(with = "typed_datum::opt")]
    pub max_val: Option<Datum>,
    #[serde(with = "typed_datum::mcv")]
    pub mcv: Vec<(Datum, u64)>,
    pub histogram: Vec<HistBucket>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableStats {
    pub db_id: DatabaseId,
    pub table_id: TableId,
    pub row_count: u64,
    pub sample_rows: u64,
    pub updated_at_unix: u64,
    pub analyzed_lsn: Lsn,
    #[serde(default)]
    pub columns: std::collections::HashMap<String, ColumnStats>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseSchema {
    pub db_id: DatabaseId,
    pub name: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedColumnDef {
    pub expr_sql: String,
    pub stored: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub col_id: u16,
    pub name: String,
    pub data_type: DataType,
    /// MySQL declaration when multiple SQL types share the same storage type.
    // Cell RPCs use positional bincode. Even None must occupy its field.
    #[serde(default)]
    pub declared_type: Option<String>,
    pub nullable: bool,
    pub default_expr_sql: Option<String>,
    #[serde(default)]
    pub on_update_precision: Option<u8>,
    pub auto_increment: bool,
    pub generated: Option<GeneratedColumnDef>,
    #[serde(default)]
    pub collation: Collation,
}
impl ColumnDef {
    pub fn collation_name(&self) -> &'static str {
        // Non-text columns use the binary placeholder in existing schema responses.
        if self.collation == Collation::Utf8mb4Bin
            && !matches!(
                self.data_type,
                DataType::Varchar(_) | DataType::Text | DataType::Enum(_)
            )
        {
            "utf8mb4_bin"
        } else {
            self.collation.sql_name()
        }
    }
    pub fn sql_type(&self) -> String {
        self.declared_type
            .clone()
            .unwrap_or_else(|| self.data_type.to_string())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct InvertedIndexOptions {
    pub max_depth: usize,
    pub exclude_paths: Vec<String>,
}
impl Default for InvertedIndexOptions {
    fn default() -> Self {
        Self {
            max_depth: 12,
            exclude_paths: Vec::new(),
        }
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
pub enum IndexKind {
    BTree,
    Functional {
        expr_sql: String,
    },
    MultiValued {
        expr_sql: String,
        elem_type: DataType,
    },
    Inverted(InvertedIndexOptions),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub index_id: IndexId,
    pub name: String,
    pub columns: Vec<String>,
    pub is_unique: bool,
    #[serde(default)]
    pub is_global: bool,
    pub kind: IndexKind,
    #[serde(default)]
    pub state: IndexState,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ReferentialAction {
    #[default]
    Restrict,
    NoAction,
    Cascade,
    SetNull,
}
impl ReferentialAction {
    pub fn sql_name(self) -> &'static str {
        match self {
            Self::Restrict => "RESTRICT",
            Self::NoAction => "NO ACTION",
            Self::Cascade => "CASCADE",
            Self::SetNull => "SET NULL",
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKeyDef {
    pub name: String,
    pub columns: Vec<String>,
    pub ref_table: String,
    pub ref_columns: Vec<String>,
    #[serde(default)]
    pub on_delete: ReferentialAction,
    #[serde(default)]
    pub on_update: ReferentialAction,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckConstraintDef {
    pub name: String,
    pub expr_sql: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViewSchema {
    pub db_id: DatabaseId,
    pub name: String,
    pub query_sql: String,
    #[serde(default)]
    pub columns: Vec<String>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerTiming {
    Before,
    After,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerSchema {
    pub db_id: DatabaseId,
    pub name: String,
    pub table_name: String,
    pub timing: TriggerTiming,
    pub event: TriggerEvent,
    pub body_sql: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableSchema {
    #[serde(default)]
    pub default_collation: Collation,
    pub table_id: TableId,
    pub db_id: DatabaseId,
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub primary_key: Vec<String>,
    pub has_implicit_rowid: bool,
    pub indexes: Vec<IndexDef>,
    #[serde(default)]
    pub foreign_keys: Vec<ForeignKeyDef>,
    #[serde(default)]
    pub check_constraints: Vec<CheckConstraintDef>,
    #[serde(default)]
    pub has_inbound_fks: bool,
    #[serde(default)]
    pub has_triggers: bool,
    pub next_col_id: u16,
    pub next_index_id: IndexId,
    pub blob_inline_threshold_bytes: usize,
    #[serde(default)]
    pub partition: Option<crate::partition::PartitionSpec>,
    #[serde(default)]
    pub schema_version: u64,
    #[serde(default)]
    pub partition_group: Option<String>,
}
fn q_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}
fn fmt_cols(v: &[String]) -> String {
    v.iter().map(|c| q_ident(c)).collect::<Vec<_>>().join(", ")
}
fn fmt_fk_clause(fk: &ForeignKeyDef) -> String {
    format!(
        "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({}) ON DELETE {} ON UPDATE {}",
        q_ident(&fk.name),
        fmt_cols(&fk.columns),
        q_ident(&fk.ref_table),
        fmt_cols(&fk.ref_columns),
        fk.on_delete.sql_name(),
        fk.on_update.sql_name()
    )
}
impl TableSchema {
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
    }
    pub fn pk_col_indices(&self) -> Vec<usize> {
        self.primary_key
            .iter()
            .filter_map(|pk| self.column_index(pk))
            .collect()
    }
    pub fn visible_columns(&self) -> Vec<(usize, &ColumnDef)> {
        self.columns
            .iter()
            .enumerate()
            .filter(|(_, c)| !(self.has_implicit_rowid && c.name == "_rowid"))
            .collect()
    }
    pub fn has_generated_columns(&self) -> bool {
        self.columns.iter().any(|c| c.generated.is_some())
    }
    pub fn has_ci_pk(&self) -> bool {
        self.pk_col_indices()
            .into_iter()
            .any(|i| self.columns[i].collation.is_case_insensitive())
    }
    #[inline]
    pub fn is_partitioned(&self) -> bool {
        self.partition.is_some()
    }
    pub fn has_visible_auto_increment(&self) -> bool {
        self.columns
            .iter()
            .any(|c| c.auto_increment && !(self.has_implicit_rowid && c.name == "_rowid"))
    }
    pub fn has_normalized_pk(&self) -> bool {
        self.pk_col_indices()
            .into_iter()
            .any(|i| self.columns[i].collation.normalizes_keys())
    }
    pub fn show_create_table(&self) -> String {
        self.show_create_table_opts(true)
    }
    pub fn show_create_table_without_fks(&self) -> String {
        self.show_create_table_opts(false)
    }
    pub fn show_add_foreign_key_ddls(&self) -> Vec<String> {
        self.foreign_keys
            .iter()
            .map(|fk| {
                format!(
                    "ALTER TABLE {} ADD {}",
                    q_ident(&self.name),
                    fmt_fk_clause(fk)
                )
            })
            .collect()
    }
    fn show_create_table_opts(&self, include_fks: bool) -> String {
        let mut parts: Vec<String> = self
            .visible_columns()
            .into_iter()
            .map(|(_, c)| {
                let mut s = format!("{} {}", q_ident(&c.name), c.sql_type());
                if matches!(
                    c.data_type,
                    DataType::Varchar(_) | DataType::Text | DataType::Enum(_)
                ) && c.collation != self.default_collation
                {
                    s.push_str(&format!(" COLLATE {}", c.collation.sql_name()));
                }
                if let Some(g) = &c.generated {
                    s.push_str(&format!(
                        " GENERATED ALWAYS AS ({}) {}",
                        g.expr_sql,
                        if g.stored { "STORED" } else { "VIRTUAL" }
                    ));
                }
                if !c.nullable {
                    s.push_str(" NOT NULL");
                }
                if c.auto_increment {
                    s.push_str(" AUTO_INCREMENT");
                }
                if let Some(d) = &c.default_expr_sql {
                    s.push_str(&format!(" DEFAULT {d}"));
                }
                if let Some(p) = c.on_update_precision {
                    s.push_str(&format!(" ON UPDATE CURRENT_TIMESTAMP({p})"));
                }
                s
            })
            .collect();
        if !self.has_implicit_rowid && !self.primary_key.is_empty() {
            parts.push(format!("PRIMARY KEY ({})", fmt_cols(&self.primary_key)));
        }
        for idx in self.indexes.iter().filter(|i| i.state == IndexState::Ready) {
            let u = if idx.is_unique { "UNIQUE " } else { "" };
            parts.push(match &idx.kind {
                IndexKind::BTree => {
                    format!("{u}KEY {} ({})", q_ident(&idx.name), fmt_cols(&idx.columns))
                }
                IndexKind::Functional { expr_sql } => {
                    format!("{u}KEY {} (({expr_sql}))", q_ident(&idx.name))
                }
                IndexKind::MultiValued {
                    expr_sql,
                    elem_type,
                } => format!(
                    "{u}KEY {} ((CAST({expr_sql} AS {elem_type} ARRAY)))",
                    q_ident(&idx.name)
                ),
                // BUG-63: preserve non-default InvertedIndexOptions on SHOW CREATE TABLE round-trip.
                IndexKind::Inverted(opts) => {
                    let base = format!(
                        "KEY {} ({}) USING INVERTED",
                        q_ident(&idx.name),
                        fmt_cols(&idx.columns)
                    );
                    if *opts == InvertedIndexOptions::default() {
                        base
                    } else {
                        let js = serde_json::to_string(opts).unwrap_or_default();
                        // BUG-106a: escape backslashes as well as single quotes for MySQL-dialect DDL round-trip.
                        format!(
                            "{base} COMMENT 'smdb_inv:{}'",
                            js.replace('\\', "\\\\").replace('\'', "''")
                        )
                    }
                }
            });
        }
        if include_fks {
            for fk in &self.foreign_keys {
                parts.push(fmt_fk_clause(fk));
            }
        }
        for ck in &self.check_constraints {
            parts.push(format!(
                "CONSTRAINT {} CHECK ({})",
                q_ident(&ck.name),
                ck.expr_sql
            ));
        }
        let mut ddl = format!(
            "CREATE TABLE {} (\n  {}\n) COLLATE={}",
            q_ident(&self.name),
            parts.join(",\n  "),
            self.default_collation.sql_name()
        );
        if let Some(ref pg) = self.partition_group {
            ddl.push_str(&format!(" PARTITION GROUP {}", q_ident(pg)));
        }
        if let Some(ref p) = self.partition {
            ddl.push(' ');
            ddl.push_str(&p.show_partition_clause());
        }
        ddl
    }
}
