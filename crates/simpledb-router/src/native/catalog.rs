//! SQL catalog cells are versioned in M. The same decision contains the physical
//! table definition, logical partitioning, ID allocation and optional DDL receipt.
use super::*;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{
    GlobalCatalogCache, GlobalTableMeta, MemoryGlobalCatalog, PartitionSpec, RangeExpr, TableSchema,
    native::admission::{Change, Definitions, Query, Reply},
};
use simpledb_common::Datum;
use simpledb_sql::{
    dist_plan,
    parser::{ExtendedPartitionKind, ParsedExtendedPartitionClause, ParsedPartitionClause, ParsedPartitionKind},
};
use std::collections::HashMap;

/// Maximum number of retained historical versions for high-churn metadata slots (`seq/`, `jpath/`, `idem/`).
const MAX_CHURN_SLOT_VERSIONS: usize = 32;

/// Partition DDL mutations (`ADD PARTITION`, `DROP PARTITION`, `TRUNCATE PARTITION`) applied
/// atomically to a partitioned table's logical `GlobalTableMeta` in Meta-Raft.
#[derive(Clone, Debug)]
pub enum PartitionMutation {
    AddRange {
        name: String,
        upper_bound: Option<Datum>,
        cell_id: Option<String>,
    },
    AddRangeColumns {
        name: String,
        upper_bounds: Vec<Option<Datum>>,
        cell_id: Option<String>,
    },
    AddList {
        name: String,
        values: Vec<Vec<Datum>>,
        is_default: bool,
        cell_id: Option<String>,
    },
    Drop {
        name: String,
    },
    Truncate {
        name: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionMutationResult {
    pub partition_id: u32,
    pub name: String,
    pub cell_id: String,
    pub new_epoch: u64,
    pub new_schema_version: u64,
}

fn corrupt(c: impl std::fmt::Display) -> DbError {
    DbError::Corruption(c.to_string())
}
pub(super) fn metadata(k: &[u8]) -> bool {
    k.first() == Some(&codec::NS_CLUSTER_META)
        || (k.get(9) == Some(&codec::TENANT_NS_CATALOG)
            && !codec::is_idem_key(k)
            && k.get(10..14) != Some(b"seq/")
            && !jpath(k))
}
pub(super) fn sequence(k: &[u8]) -> bool {
    k.first() == Some(&codec::NS_TENANT)
        && k.get(9) == Some(&codec::TENANT_NS_CATALOG)
        && k.get(10..14) == Some(b"seq/")
}
pub(super) fn jpath(k: &[u8]) -> bool {
    k.first() == Some(&codec::NS_TENANT)
        && k.get(9) == Some(&codec::TENANT_NS_CATALOG)
        && (k.get(10..16) == Some(b"jpath/") || k.get(10..20) == Some(b"jpath_seq/"))
}
pub(super) fn table_stats(k: &[u8]) -> bool {
    k.len() == 24
        && k[0] == codec::NS_TENANT
        && k[9] == codec::TENANT_NS_CATALOG
        && &k[10..16] == b"stats/"
}
fn slot(k: &[u8]) -> u64 {
    u64::from_be_bytes(Sha256::digest(k)[..8].try_into().unwrap())
}

#[derive(Clone)]
pub(super) enum DraftSpec {
    Standard(ParsedPartitionClause),
    Extended(ParsedExtendedPartitionClause),
}

#[derive(Clone)]
pub(super) struct Draft {
    pub slug: String,
    pub tenant_id: simpledb_common::TenantId,
    pub db: String,
    pub table: String,
    pub spec: DraftSpec,
}
impl Draft {
    fn complete(
        &self,
        key: &[u8],
        value: &[u8],
        cells: &[String],
        version: u64,
    ) -> DbResult<GlobalTableMeta> {
        let mut schema: TableSchema = serde_json::from_slice(value).map_err(corrupt)?;
        let (part, partition_group) = match &self.spec {
            DraftSpec::Standard(std_spec) => {
                let p = match std_spec.kind.clone() {
                    ParsedPartitionKind::Hash {
                        columns,
                        algo,
                        num_partitions,
                    } => PartitionSpec::new_hash(columns, algo, num_partitions, cells)?,
                    ParsedPartitionKind::Key {
                        columns,
                        num_partitions,
                    } => PartitionSpec::new_key(columns, num_partitions, cells)?,
                    ParsedPartitionKind::Range { column, ranges } => {
                        if let Some((expr_kind, inner_col)) = RangeExpr::parse_column_expr(&column) {
                            let ci = schema
                                .column_index(&inner_col)
                                .ok_or_else(|| DbError::ColumnNotFound(inner_col.clone()))?;
                            let inner_dt = &schema.columns[ci].data_type;
                            let compatible = match expr_kind {
                                RangeExpr::Year => matches!(
                                    inner_dt,
                                    simpledb_common::DataType::Date
                                        | simpledb_common::DataType::DateTime
                                        | simpledb_common::DataType::DateTimeFsp(_)
                                        | simpledb_common::DataType::Timestamp
                                        | simpledb_common::DataType::TimestampFsp(_)
                                        | simpledb_common::DataType::Year
                                        | simpledb_common::DataType::TinyInt
                                        | simpledb_common::DataType::SmallInt
                                        | simpledb_common::DataType::MediumInt
                                        | simpledb_common::DataType::Int
                                        | simpledb_common::DataType::BigInt
                                        | simpledb_common::DataType::UnsignedTinyInt
                                        | simpledb_common::DataType::UnsignedSmallInt
                                        | simpledb_common::DataType::UnsignedMediumInt
                                        | simpledb_common::DataType::UnsignedInt
                                        | simpledb_common::DataType::UnsignedBigInt
                                ),
                                RangeExpr::Month
                                | RangeExpr::ToDays
                                | RangeExpr::ToSeconds
                                | RangeExpr::UnixTimestamp => matches!(
                                    inner_dt,
                                    simpledb_common::DataType::Date
                                        | simpledb_common::DataType::DateTime
                                        | simpledb_common::DataType::DateTimeFsp(_)
                                        | simpledb_common::DataType::Timestamp
                                        | simpledb_common::DataType::TimestampFsp(_)
                                ),
                            };
                            if !compatible {
                                return Err(DbError::SemanticError(format!(
                                    "partition expression {} cannot be applied to column '{}' of type {}",
                                    expr_kind.sql_name(),
                                    inner_col,
                                    inner_dt
                                )));
                            }
                            let int_col = simpledb_catalog::ColumnDef {
                                col_id: 0,
                                name: inner_col.clone(),
                                data_type: simpledb_common::DataType::BigInt,
                                declared_type: None,
                                nullable: false,
                                default_expr_sql: None,
                                on_update_precision: None,
                                auto_increment: false,
                                generated: None,
                                collation: simpledb_common::Collation::Utf8mb4Bin,
                                comment: None,
                            };
                            let defs = ranges
                                .into_iter()
                                .map(|(name, upper)| {
                                    Ok((
                                        name,
                                        upper
                                            .map(|e| dist_plan::eval_range_bound_sql(&e, &int_col))
                                            .transpose()?,
                                    ))
                                })
                                .collect::<DbResult<Vec<_>>>()?;
                            PartitionSpec::new_range_expr(inner_col, expr_kind, defs, cells)?
                        } else {
                            let ci = schema
                                .column_index(&column)
                                .ok_or_else(|| DbError::ColumnNotFound(column.clone()))?;
                            let defs = ranges
                                .into_iter()
                                .map(|(name, upper)| {
                                    Ok((
                                        name,
                                        upper
                                            .map(|e| dist_plan::eval_range_bound_sql(&e, &schema.columns[ci]))
                                            .transpose()?,
                                    ))
                                })
                                .collect::<DbResult<Vec<_>>>()?;
                            PartitionSpec::new_range(column, defs, cells)?
                        }
                    }
                };
                (p, std_spec.partition_group.clone())
            }
            DraftSpec::Extended(ext_spec) => {
                let p = match ext_spec.kind.clone() {
                    ExtendedPartitionKind::RangeColumns { columns, ranges } => {
                        let col_indices: Vec<usize> = columns
                            .iter()
                            .map(|c| {
                                schema
                                    .column_index(c)
                                    .ok_or_else(|| DbError::ColumnNotFound(c.clone()))
                            })
                            .collect::<DbResult<_>>()?;
                        let defs = ranges
                            .into_iter()
                            .map(|(name, uppers)| {
                                let bounds = uppers
                                    .into_iter()
                                    .zip(&col_indices)
                                    .map(|(u, &ci)| {
                                        u.map(|e| dist_plan::eval_range_bound_sql(&e, &schema.columns[ci]))
                                            .transpose()
                                    })
                                    .collect::<DbResult<Vec<_>>>()?;
                                Ok((name, bounds))
                            })
                            .collect::<DbResult<Vec<_>>>()?;
                        PartitionSpec::new_range_columns(columns, defs, cells)?
                    }
                    ExtendedPartitionKind::List {
                        columns,
                        is_columns,
                        lists,
                    } => {
                        let col_indices: Vec<usize> = columns
                            .iter()
                            .map(|c| {
                                schema
                                    .column_index(c)
                                    .ok_or_else(|| DbError::ColumnNotFound(c.clone()))
                            })
                            .collect::<DbResult<_>>()?;
                        let defs = lists
                            .into_iter()
                            .map(|(name, tuples, is_default)| {
                                let vals = tuples
                                    .into_iter()
                                    .map(|tup| {
                                        tup.into_iter()
                                            .zip(&col_indices)
                                            .map(|(e, &ci)| {
                                                dist_plan::eval_range_bound_sql(&e, &schema.columns[ci])
                                            })
                                            .collect::<DbResult<Vec<_>>>()
                                    })
                                    .collect::<DbResult<Vec<_>>>()?;
                                Ok((name, vals, is_default))
                            })
                            .collect::<DbResult<Vec<_>>>()?;
                        PartitionSpec::new_list(columns, is_columns, defs, cells)?
                    }
                };
                (p, ext_spec.partition_group.clone())
            }
        };
        part.validate_against_schema(&schema)?;
        let epoch = part.epoch;
        schema.partition = Some(part);
        schema.partition_group = partition_group;
        schema.schema_version = version;
        Ok(GlobalTableMeta {
            tenant_slug: self.slug.clone(),
            tenant_id: codec::extract_tenant_id(key).ok_or(DbError::WriterFenced)?,
            db_name: self.db.clone(),
            db_id: schema.db_id,
            schema,
            schema_version: version,
            partition_epoch: epoch,
            updated_at_ms: now_unix_ms(),
            state: Default::default(),
            index_states: Default::default(),
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Entry {
    key: Bytes,
    versions: Vec<(u64, Option<Bytes>)>,
    // TableSchema and Datum have JSON wire representations, not bincode tags.
    logical: Option<Vec<u8>>,
}
type History = Vec<(u64, Option<GlobalTableMeta>)>;
impl Entry {
    fn history(&self) -> DbResult<History> {
        let Some(bytes) = self.logical.as_ref() else {
            return Ok(vec![]);
        };
        if bytes.first() == Some(&b'{') {
            // A table with only an initial placement stores just that placement.
            let ts = self
                .versions
                .last()
                .ok_or_else(|| corrupt("missing table version"))?
                .0;
            return Ok(vec![(
                ts,
                Some(serde_json::from_slice(bytes).map_err(corrupt)?),
            )]);
        }
        serde_json::from_slice(bytes).map_err(corrupt)
    }
}
pub(super) struct Catalog {
    pub version: u64,
    pub latest: u64,
    entries: Arc<BTreeMap<Bytes, Arc<Entry>>>,
    pub by_id: HashMap<(u64, u32), GlobalTableMeta>,
    pub global: Arc<GlobalCatalogCache>,
}
impl Catalog {
    /// Load SQL catalog at `version`, using incremental delta sync from `prior` when available.
    pub async fn load_from(c: &Cluster, version: u64, prior: Option<&Catalog>) -> DbResult<Self> {
        let cursor = prior
            .filter(|p| p.version <= version)
            .map(|p| (c.spec.identity, p.version));
        let Reply::Catalog(feed) = c
            .admission_query(Query::Catalog {
                cursor,
                tables: Default::default(),
            })
            .await?
        else {
            return Err(DbError::WriterFenced);
        };
        if feed.identity != c.spec.identity || feed.version != version {
            return Err(DbError::WriterFenced);
        }
        let incremental = match (feed.from, prior) {
            (Some(from_v), Some(prev)) if from_v == prev.version => Some(prev),
            (None, _) if feed.updates.len() == 1 => None,
            _ => return Err(DbError::WriterFenced),
        };
        Self::apply_deltas(
            version,
            feed.updates.into_iter().map(|u| u.values),
            incremental,
        )
    }
    fn apply_deltas(
        version: u64,
        updates: impl IntoIterator<Item = Definitions>,
        prior: Option<&Catalog>,
    ) -> DbResult<Self> {
        let (mut entries, mut latest, mut incremental_by_id) = match prior {
            Some(prev) => ((*prev.entries).clone(), prev.latest, Some(prev.by_id.clone())),
            None => (BTreeMap::new(), 0, None),
        };
        let mut changed_logical = false;
        for delta in updates {
            // Two-pass `by_id` update per delta so same-batch table renames work regardless
            // of SHA-256 `slot(new_key)` vs `slot(old_key)` ordering.
            let mut pending_logical: Vec<Arc<Entry>> = Vec::new();
            for (id, data) in delta.0 {
                match data {
                    Some(raw) => {
                        let entry: Entry = {
                            use bincode::Options as _;
                            bincode::options()
                                .with_fixint_encoding()
                                .allow_trailing_bytes()
                                .with_limit(simpledb_server::internal_dist::MAX_DIST_RPC_BYTES)
                                .deserialize(&raw)
                                .map_err(corrupt)?
                        };
                        if slot(&entry.key) != id || entry.versions.is_empty() {
                            return Err(corrupt("bad SQL catalog slot"));
                        }
                        latest = latest.max(entry.versions.last().unwrap().0);
                        let key = entry.key.clone();
                        let entry_arc = Arc::new(entry);
                        let old_entry = entries.insert(key, entry_arc.clone());
                        if let Some(ref mut by_id) = incremental_by_id {
                            if let Some(prev_e) = &old_entry
                                && prev_e.logical.is_some()
                            {
                                if let Some((_, Some(old_meta))) =
                                    prev_e.history()?.into_iter().next_back()
                                {
                                    by_id.remove(&(old_meta.tenant_id, old_meta.schema.table_id));
                                }
                                changed_logical = true;
                            }
                            if entry_arc.logical.is_some() {
                                changed_logical = true;
                                pending_logical.push(entry_arc);
                            }
                        }
                    }
                    None => {
                        let mut removed_logical = false;
                        entries.retain(|k, e| {
                            if slot(k) == id {
                                if e.logical.is_some() {
                                    removed_logical = true;
                                }
                                false
                            } else {
                                true
                            }
                        });
                        if removed_logical {
                            // Full rebuild only when a table slot is deleted (rare DDL).
                            incremental_by_id = None;
                        }
                    }
                }
            }
            if let Some(ref mut by_id) = incremental_by_id {
                for entry_arc in pending_logical {
                    if let Some((_, Some(meta))) = entry_arc.history()?.into_iter().next_back()
                        && by_id
                            .insert((meta.tenant_id, meta.schema.table_id), meta)
                            .is_some()
                    {
                        return Err(corrupt("duplicate SQL catalog table"));
                    }
                }
            }
        }
        if let Some(by_id) = incremental_by_id {
            let global = if !changed_logical && let Some(prev) = prior {
                prev.global.clone()
            } else {
                let g = GlobalCatalogCache::new(MemoryGlobalCatalog::new());
                g.replace_snapshot(version, by_id.values().cloned().collect());
                g
            };
            return Ok(Self {
                version,
                latest,
                entries: Arc::new(entries),
                by_id,
                global,
            });
        }
        Self::at(version, latest, Arc::new(entries), u64::MAX)
    }
    pub fn historical(&self, ts: u64) -> DbResult<Self> {
        Self::at(self.version, self.latest, self.entries.clone(), ts)
    }
    fn at(
        version: u64,
        latest: u64,
        entries: Arc<BTreeMap<Bytes, Arc<Entry>>>,
        ts: u64,
    ) -> DbResult<Self> {
        let mut by_id = HashMap::new();
        for entry in entries.values().filter(|e| e.logical.is_some()) {
            if let Some((_, Some(meta))) = entry
                .history()?
                .into_iter()
                .rev()
                .find(|(start, _)| *start <= ts)
                && by_id
                    .insert((meta.tenant_id, meta.schema.table_id), meta)
                    .is_some()
            {
                return Err(corrupt("duplicate SQL catalog table"));
            }
        }
        let global = GlobalCatalogCache::new(MemoryGlobalCatalog::new());
        global.replace_snapshot(version, by_id.values().cloned().collect());
        Ok(Self {
            version,
            latest,
            entries,
            by_id,
            global,
        })
    }
    pub fn get(&self, k: &[u8], ts: u64) -> Option<(u64, Option<Bytes>)> {
        self.entries
            .get(k)?
            .versions
            .iter()
            .rev()
            .find(|v| v.0 <= ts)
            .cloned()
    }
    pub fn scan(&self, s: &[u8], e: &[u8], ts: u64) -> Vec<(Bytes, Bytes)> {
        self.entries
            .range::<[u8], _>((std::ops::Bound::Included(s), std::ops::Bound::Excluded(e)))
            .filter_map(|(k, _)| self.get(k, ts)?.1.map(|v| (k.clone(), v)))
            .collect()
    }
    pub fn get_logical_table(
        &self,
        tid: TenantId,
        db: &str,
        table: &str,
    ) -> Option<&GlobalTableMeta> {
        self.by_id.values().find(|m| {
            m.tenant_id == tid
                && m.db_name.eq_ignore_ascii_case(db)
                && m.schema.name.eq_ignore_ascii_case(table)
        })
    }
    #[allow(dead_code)] // Wave 2 catalog lookup hook by table_id
    pub fn get_logical_table_by_id(&self, tid: TenantId, table_id: u32) -> Option<&GlobalTableMeta> {
        self.by_id.get(&(tid, table_id))
    }
    /// Render `SHOW CREATE TABLE` from the logical `GlobalTableMeta` so `PARTITION BY ...`
    /// is never dropped on Native Multi-Raft partitioned tables.
    pub fn show_create_table_sql(
        &self,
        tid: TenantId,
        db: &str,
        table: &str,
        auto_increment: Option<u64>,
    ) -> Option<String> {
        let meta = self.get_logical_table(tid, db, table)?;
        Some(meta.schema.show_create_table_with_auto_increment(auto_increment))
    }
    /// Apply `ADD PARTITION`, `DROP PARTITION`, or `TRUNCATE PARTITION` to an existing
    /// partitioned table's Meta-Raft catalog entry atomically.
    #[allow(dead_code)] // Wave 2 ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION hook
    pub fn apply_partition_mutation(
        &self,
        tid: TenantId,
        db_id: u32,
        table: &str,
        mutation: PartitionMutation,
        ts: u64,
        cells: &[String],
    ) -> DbResult<(Change, PartitionMutationResult)> {
        if ts <= self.latest {
            return Err(DbError::WriterFenced);
        }
        if cells.is_empty() {
            return Err(DbError::SemanticError("no cluster cells available".into()));
        }
        let tbl_key = codec::encode_table_key(tid, db_id, &table.to_ascii_lowercase());
        let mut entry = self
            .entries
            .get(&tbl_key)
            .map(|e| (**e).clone())
            .ok_or_else(|| DbError::TableNotFound(table.to_owned()))?;
        let mut history = entry.history()?;
        let mut meta = history
            .last()
            .and_then(|(_, m)| m.clone())
            .ok_or_else(|| {
                DbError::Unsupported(format!("table '{table}' is not partitioned"))
            })?;
        let part = meta
            .schema
            .partition
            .as_mut()
            .ok_or_else(|| DbError::Unsupported(format!("table '{table}' is not partitioned")))?;
        let pick_cell = |explicit: Option<String>, count: usize| -> String {
            explicit.unwrap_or_else(|| cells[count % cells.len()].clone())
        };
        let (partition_id, part_name, cell_id) = match mutation {
            PartitionMutation::AddRange {
                name,
                upper_bound,
                cell_id,
            } => {
                let target_cell = pick_cell(cell_id, part.placements.len());
                let pid = part.add_range_partition(name.clone(), upper_bound, target_cell.clone())?;
                (pid, name, target_cell)
            }
            PartitionMutation::AddRangeColumns {
                name,
                upper_bounds,
                cell_id,
            } => {
                let target_cell = pick_cell(cell_id, part.placements.len());
                let pid =
                    part.add_range_columns_partition(name.clone(), upper_bounds, target_cell.clone())?;
                (pid, name, target_cell)
            }
            PartitionMutation::AddList {
                name,
                values,
                is_default,
                cell_id,
            } => {
                let target_cell = pick_cell(cell_id, part.placements.len());
                let pid =
                    part.add_list_partition(name.clone(), values, is_default, target_cell.clone())?;
                (pid, name, target_cell)
            }
            PartitionMutation::Drop { name } => {
                let removed = part.drop_partition(&name)?;
                (removed.partition_id, removed.name, removed.cell_id)
            }
            PartitionMutation::Truncate { name } => {
                let pl = part.truncate_partition(&name)?;
                (pl.partition_id, pl.name, pl.cell_id)
            }
        };
        let new_epoch = part.epoch;
        let check_part = part.clone();
        check_part.validate_against_schema(&meta.schema)?;
        let new_schema_version = self.version + 1;
        meta.partition_epoch = new_epoch;
        meta.schema_version = new_schema_version;
        meta.schema.schema_version = new_schema_version;
        meta.updated_at_ms = now_unix_ms();

        // Keep physical `entry.versions` with `partition: None` while bumping `schema_version`.
        let mut phys_schema = meta.schema.clone();
        phys_schema.partition = None;
        phys_schema.partition_group = None;
        let phys_bytes = Bytes::from(serde_json::to_vec(&phys_schema).map_err(corrupt)?);
        entry.versions.push((ts, Some(phys_bytes)));
        history.push((ts, Some(meta)));
        entry.logical = Some(serde_json::to_vec(&history).map_err(corrupt)?);

        let mut deltas = BTreeMap::new();
        deltas.insert(slot(&tbl_key), Some(bincode::serialize(&entry).map_err(corrupt)?));
        Ok((
            Change::Schema {
                expected: self.version,
                definitions: Definitions(deltas),
            },
            PartitionMutationResult {
                partition_id,
                name: part_name,
                cell_id,
                new_epoch,
                new_schema_version,
            },
        ))
    }
    pub fn change(
        &self,
        ops: Vec<WriteOp>,
        ts: u64,
        cells: &[String],
        mut draft: Option<Draft>,
    ) -> DbResult<Change> {
        let mut deltas = BTreeMap::new();
        if ts <= self.latest {
            return Err(DbError::WriterFenced);
        }
        let target_tbl_key = if let Some(ref plan) = draft {
            let db_key = codec::encode_db_key(plan.tenant_id, &plan.db);
            let db_bytes = ops
                .iter()
                .rev()
                .find_map(|op| match op {
                    WriteOp::Put { key, value } if *key == db_key => Some(value.clone()),
                    _ => None,
                })
                .or_else(|| self.get(&db_key, u64::MAX).and_then(|(_, v)| v));
            if let Some(raw_db) = db_bytes {
                let db_schema: simpledb_catalog::DatabaseSchema =
                    serde_json::from_slice(&raw_db).map_err(corrupt)?;
                Some(codec::encode_table_key(
                    plan.tenant_id,
                    db_schema.db_id,
                    &plan.table,
                ))
            } else {
                None
            }
        } else {
            None
        };
        // CD-11: Collect prior `GlobalTableMeta` AND physical `table_id`s from EVERY touched
        // `tbl/` key in `ops` (both `Delete` and `Put`) so multi-table `RENAME TABLE` atomic
        // swaps (including partitioned <-> unpartitioned swaps and 3-way swaps) preserve exact
        // `PartitionSpec` ownership per `(tenant_id, table_id)`.
        let mut renamed_metas: HashMap<(u64, u32), GlobalTableMeta> = HashMap::new();
        let mut touched_prior_ids: std::collections::HashSet<(u64, u32)> =
            std::collections::HashSet::new();
        let mut put_table_keys: HashMap<(u64, u32), Bytes> = HashMap::new();
        for op in &ops {
            let key = op.key();
            if key.get(10..14) == Some(b"tbl/") {
                if let Some(prev_e) = self.entries.get(key) {
                    if prev_e.logical.is_some()
                        && let Some((_, Some(old_meta))) = prev_e.history()?.into_iter().next_back()
                    {
                        renamed_metas
                            .insert((old_meta.tenant_id, old_meta.schema.table_id), old_meta);
                    }
                    if let Some((_, Some(raw_prev))) = prev_e.versions.last()
                        && let Ok(prev_schema) = serde_json::from_slice::<TableSchema>(raw_prev)
                        && let Some(tid) = codec::extract_tenant_id(key)
                    {
                        touched_prior_ids.insert((tid, prev_schema.table_id));
                    }
                }
                if let WriteOp::Put { value, .. } = op
                    && let Ok(put_schema) = serde_json::from_slice::<TableSchema>(value)
                    && let Some(tid) = codec::extract_tenant_id(key)
                {
                    put_table_keys.insert((tid, put_schema.table_id), key.clone());
                }
            }
        }
        let apply_meta_update = |mut meta: GlobalTableMeta,
                                 mut schema: TableSchema,
                                 next_ver: u64|
         -> DbResult<(GlobalTableMeta, Bytes)> {
            // CD-10: When `ALTER TABLE ... ADD/DROP/TRUNCATE PARTITION` writes an updated
            // `PartitionSpec` in `schema.partition`, validate it against `schema` and active
            // cluster `cells`, update `meta.schema.partition` + `meta.partition_epoch`, and
            // strip `phys.partition = None; phys.partition_group = None;` before storing into
            // `entry.versions`!
            if let Some(new_part) = schema.partition.take() {
                new_part.validate_against_schema(&schema)?;
                for pl in new_part.all_active_placements() {
                    if !cells.iter().any(|c| c == &pl.cell_id) {
                        return Err(DbError::SemanticError(format!(
                            "partition '{}' references unknown cell '{}'",
                            pl.name, pl.cell_id
                        )));
                    }
                }
                meta.partition_epoch = new_part.epoch;
                let new_pg = schema
                    .partition_group
                    .take()
                    .or_else(|| meta.schema.partition_group.take());
                schema.partition = Some(new_part);
                schema.partition_group = new_pg;
            } else {
                if let Some(part) = &meta.schema.partition {
                    part.validate_against_schema(&schema)?;
                }
                schema.partition = meta.schema.partition.take();
                schema.partition_group = meta.schema.partition_group.take();
            }
            schema.schema_version = next_ver;
            meta.db_id = schema.db_id;
            meta.schema = schema;
            meta.schema_version = next_ver;
            meta.updated_at_ms = now_unix_ms();
            let mut phys = meta.schema.clone();
            phys.partition = None;
            phys.partition_group = None;
            let phys_bytes = Bytes::from(serde_json::to_vec(&phys).map_err(corrupt)?);
            Ok((meta, phys_bytes))
        };
        for op in ops {
            let (key, mut v) = match op {
                WriteOp::Put { key, value } => (key, Some(value)),
                WriteOp::Delete { key } => (key, None),
            };
            if !metadata(&key) && !codec::is_idem_key(&key) && !sequence(&key) && !jpath(&key) {
                return Err(DbError::Unsupported(
                    "mixed catalog and data writes require separate transactions".into(),
                ));
            }
            let id = slot(&key);
            // Deleting a tenant slug key physically purges its entire Meta slot (including
            // embedded API key hashes and custom RBAC roles/grants) and triggers security_epoch bump.
            if v.is_none() && key.starts_with(codec::encode_tenant_slug_prefix().as_ref()) {
                if deltas.insert(id, None).is_some() {
                    return Err(corrupt("duplicate catalog slot"));
                }
                continue;
            }
            let mut entry = self
                .entries
                .get(&key)
                .map(|e| (**e).clone())
                .unwrap_or_else(|| Entry {
                    key: key.clone(),
                    versions: vec![],
                    logical: None,
                });
            if entry.versions.is_empty() && self.entries.keys().any(|k| slot(k) == id) {
                return Err(corrupt("catalog key collision"));
            }
            if key.get(10..14) == Some(b"tbl/") {
                let mut history = entry.history()?;
                let prior = history.last().and_then(|(_, meta)| meta.as_ref());
                let matches_draft = draft.is_some() && target_tbl_key.as_ref() == Some(&key);
                let next = match (v.as_ref(), matches_draft, prior) {
                    (None, _, _) => None,
                    (Some(value), true, None) => {
                        let plan = draft.take().unwrap();
                        let meta = plan.complete(&key, value, cells, self.version + 1)?;
                        let mut phys = meta.schema.clone();
                        phys.partition = None;
                        phys.partition_group = None;
                        v = Some(Bytes::from(serde_json::to_vec(&phys).map_err(corrupt)?));
                        Some(meta)
                    }
                    (Some(value), _, Some(old)) => {
                        let schema: TableSchema =
                            serde_json::from_slice(value).map_err(corrupt)?;
                        let tid = codec::extract_tenant_id(&key).ok_or(DbError::WriterFenced)?;
                        let same_table = old.schema.table_id == schema.table_id;
                        // A `TRUNCATE TABLE` replaces `old` in-place with a freshly allocated
                        // `table_id` absent from `by_id`, `renamed_metas`, and `touched_prior_ids`,
                        // while `old`'s ID is not moved to any other table key in this batch.
                        let is_truncate = !same_table
                            && !self.by_id.contains_key(&(tid, schema.table_id))
                            && !renamed_metas.contains_key(&(tid, schema.table_id))
                            && !touched_prior_ids.contains(&(tid, schema.table_id))
                            && !put_table_keys.contains_key(&(tid, old.schema.table_id));
                        if same_table || is_truncate {
                            let (meta, phys_bytes) =
                                apply_meta_update(old.clone(), schema, self.version + 1)?;
                            v = Some(phys_bytes);
                            Some(meta)
                        } else if let Some(meta) = renamed_metas.remove(&(tid, schema.table_id)) {
                            let (meta, phys_bytes) =
                                apply_meta_update(meta, schema, self.version + 1)?;
                            v = Some(phys_bytes);
                            Some(meta)
                        } else {
                            None
                        }
                    }
                    (Some(value), false, None) => {
                        let schema: TableSchema =
                            serde_json::from_slice(value).map_err(corrupt)?;
                        let tid = codec::extract_tenant_id(&key).ok_or(DbError::WriterFenced)?;
                        if let Some(meta) = renamed_metas.remove(&(tid, schema.table_id)) {
                            let (meta, phys_bytes) =
                                apply_meta_update(meta, schema, self.version + 1)?;
                            v = Some(phys_bytes);
                            Some(meta)
                        } else {
                            None
                        }
                    }
                };
                entry.logical = if history.is_empty() {
                    next.map(|v| serde_json::to_vec(&v).map_err(corrupt))
                        .transpose()?
                } else {
                    history.push((ts, next));
                    Some(serde_json::to_vec(&history).map_err(corrupt)?)
                };
            }
            entry.versions.push((ts, v));
            // Cap high-churn sequence, jpath & idempotency slot version history to prevent unbounded
            // Meta-Raft definition growth (table/DDL keys preserve full history for AS OF queries).
            if (sequence(&key) || jpath(&key) || codec::is_idem_key(&key))
                && entry.versions.len() > MAX_CHURN_SLOT_VERSIONS
            {
                let drop_n = entry.versions.len() - MAX_CHURN_SLOT_VERSIONS;
                entry.versions.drain(..drop_n);
            }
            if deltas
                .insert(id, Some(bincode::serialize(&entry).map_err(corrupt)?))
                .is_some()
            {
                return Err(corrupt("duplicate catalog slot"));
            }
        }
        Ok(Change::Schema {
            expected: self.version,
            definitions: Definitions(deltas),
        })
    }
    /// Build an atomic Meta `Change::Schema` removing every catalog slot belonging to `tid`
    /// (`db/`, `tbl/`, `GlobalTableMeta`, `view/`, `trig/`, `seq/`, `jpath/`, `stats/`, `meta/`, `idem/`).
    /// Returns `None` if no catalog entries remain for `tid` (idempotent retry).
    pub fn purge_tenant(&self, tid: TenantId) -> Option<Change> {
        let mut deltas = BTreeMap::new();
        for key in self.entries.keys() {
            if codec::extract_tenant_id(key) == Some(tid) {
                deltas.insert(slot(key), None);
            }
        }
        if deltas.is_empty() {
            return None;
        }
        Some(Change::Schema {
            expected: self.version,
            definitions: Definitions(deltas),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_catalog::{ColumnDef, DatabaseSchema};
    use simpledb_common::{Collation, DataType};
    use simpledb_sql::parser::{ParsedPartitionClause, ParsedPartitionKind};

    fn mk_table(db_id: u32, table_id: u32, name: &str) -> TableSchema {
        TableSchema {
            table_id,
            db_id,
            name: name.into(),
            columns: vec![ColumnDef {
                col_id: 1,
                name: "id".into(),
                data_type: DataType::BigInt,
                declared_type: None,
                nullable: false,
                default_expr_sql: None,
                on_update_precision: None,
                auto_increment: false,
                collation: Collation::Utf8mb4Bin,
                generated: None,
                comment: None,
            }],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 2,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 0,
            partition_group: None,
            default_collation: Collation::MysqlGeneralCi,
            comment: None,
            created_at_unix: 0,
        }
    }

    #[test]
    fn draft_only_stamps_exact_target_db_and_table_never_fk_parent() {
        let tid = 1u64;
        let def_db_key = codec::encode_db_key(tid, "default");
        let other_db_key = codec::encode_db_key(tid, "analytics");
        let def_db = serde_json::to_vec(&DatabaseSchema { db_id: 1, name: "default".into() }).unwrap();
        let other_db = serde_json::to_vec(&DatabaseSchema { db_id: 2, name: "analytics".into() }).unwrap();

        let mut entries = BTreeMap::new();
        for (k, v) in [(def_db_key, def_db), (other_db_key, other_db)] {
            entries.insert(
                k.clone(),
                Arc::new(Entry {
                    key: k,
                    versions: vec![(10, Some(Bytes::from(v)))],
                    logical: None,
                }),
            );
        }
        let cat = Catalog {
            version: 1,
            latest: 10,
            entries: Arc::new(entries),
            by_id: HashMap::new(),
            global: GlobalCatalogCache::new(MemoryGlobalCatalog::new()),
        };

        let parent_key = codec::encode_table_key(tid, 1, "parent");
        let child_key = codec::encode_table_key(tid, 1, "child");
        let mut parent = mk_table(1, 10, "parent");
        parent.has_inbound_fks = true;
        let child = mk_table(1, 11, "child");

        let draft = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "default".into(),
            table: "child".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 2,
                },
                partition_group: None,
            }),
        };
        let ops = vec![
            WriteOp::Put {
                key: parent_key.clone(),
                value: Bytes::from(serde_json::to_vec(&parent).unwrap()),
            },
            WriteOp::Put {
                key: child_key.clone(),
                value: Bytes::from(serde_json::to_vec(&child).unwrap()),
            },
        ];
        let cells = vec!["c1".into(), "c2".into()];
        let Change::Schema { definitions, .. } = cat.change(ops, 20, &cells, Some(draft)).unwrap() else {
            panic!("expected Change::Schema");
        };
        let parent_entry: Entry =
            bincode::deserialize(definitions.0.get(&slot(&parent_key)).unwrap().as_ref().unwrap()).unwrap();
        let child_entry: Entry =
            bincode::deserialize(definitions.0.get(&slot(&child_key)).unwrap().as_ref().unwrap()).unwrap();
        assert!(parent_entry.logical.is_none(), "FK parent table must NEVER inherit child PartitionSpec!");
        let child_meta: GlobalTableMeta = serde_json::from_slice(child_entry.logical.as_ref().unwrap()).unwrap();
        assert_eq!(child_meta.db_name, "default");
        assert_eq!(child_meta.schema.name, "child");
        assert!(child_meta.schema.partition.is_some());

        // Qualified `CREATE TABLE analytics.events PARTITION BY ...` resolves db_id=2 and records db_name="analytics".
        let ev_key = codec::encode_table_key(tid, 2, "events");
        let ev = mk_table(2, 12, "events");
        let qdraft = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "analytics".into(),
            table: "events".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 2,
                },
                partition_group: None,
            }),
        };
        let Change::Schema { definitions, .. } = cat
            .change(
                vec![WriteOp::Put {
                    key: ev_key.clone(),
                    value: Bytes::from(serde_json::to_vec(&ev).unwrap()),
                }],
                30,
                &cells,
                Some(qdraft),
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let ev_entry: Entry =
            bincode::deserialize(definitions.0.get(&slot(&ev_key)).unwrap().as_ref().unwrap()).unwrap();
        let ev_meta: GlobalTableMeta = serde_json::from_slice(ev_entry.logical.as_ref().unwrap()).unwrap();
        assert_eq!(ev_meta.db_name, "analytics");
        assert_eq!(ev_meta.db_id, 2);
        assert!(ev_meta.schema.partition.is_some());
    }

    #[test]
    fn b2_b4_b5_rename_preserves_partition_schema_version_and_jpath_data_route() {
        let tid = 1u64;
        let db_key = codec::encode_db_key(tid, "default");
        let db_val = serde_json::to_vec(&DatabaseSchema { db_id: 1, name: "default".into() }).unwrap();
        let mut entries = BTreeMap::new();
        entries.insert(
            db_key.clone(),
            Arc::new(Entry { key: db_key, versions: vec![(10, Some(Bytes::from(db_val)))], logical: None }),
        );
        let cat = Catalog {
            version: 1,
            latest: 10,
            entries: Arc::new(entries),
            by_id: HashMap::new(),
            global: GlobalCatalogCache::new(MemoryGlobalCatalog::new()),
        };

        // B5: jpath keys must NOT be classified as Meta-Raft metadata!
        let jp_key = codec::encode_jpath_key(tid, 10, 1, "$.a");
        assert!(jpath(&jp_key));
        assert!(!metadata(&jp_key), "jpath/ keys must route to data group, not Meta-Raft");

        // Create partitioned table `old_t` (B2 checks schema_version stamped to version = 2).
        let old_key = codec::encode_table_key(tid, 1, "old_t");
        let old_tbl = mk_table(1, 55, "old_t");
        let draft = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "default".into(),
            table: "old_t".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 2,
                },
                partition_group: None,
            }),
        };
        let cells = vec!["c1".into(), "c2".into()];
        let Change::Schema { definitions: def1, .. } = cat
            .change(
                vec![WriteOp::Put { key: old_key.clone(), value: Bytes::from(serde_json::to_vec(&old_tbl).unwrap()) }],
                20,
                &cells,
                Some(draft),
            )
            .unwrap()
        else {
            panic!("expected Change::Schema")
        };
        let cat2 = Catalog::apply_deltas(2, [def1], Some(&cat)).unwrap();
        let created_meta = cat2.by_id.get(&(tid, 55)).expect("global table must exist");
        assert_eq!(created_meta.schema.schema_version, 2, "B2: schema_version must be stamped");
        assert!(created_meta.schema.partition.is_some());

        // B4: Rename `old_t` -> `new_t` with same table_id=55 in one batch.
        let new_key = codec::encode_table_key(tid, 1, "new_t");
        let mut renamed_tbl = mk_table(1, 55, "new_t");
        renamed_tbl.partition = None; // simulate SQL catalog rename omitting partition metadata
        let Change::Schema { definitions: def2, .. } = cat2
            .change(
                vec![
                    WriteOp::Delete { key: old_key.clone() },
                    WriteOp::Put { key: new_key.clone(), value: Bytes::from(serde_json::to_vec(&renamed_tbl).unwrap()) },
                ],
                30,
                &cells,
                None,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema")
        };
        let cat3 = Catalog::apply_deltas(3, [def2], Some(&cat2)).unwrap();
        let renamed_meta = cat3.by_id.get(&(tid, 55)).expect("renamed global table must exist");
        assert_eq!(renamed_meta.schema.name, "new_t");
        assert!(renamed_meta.schema.partition.is_some(), "B4: RENAME must preserve PartitionSpec");
        assert_eq!(renamed_meta.schema.schema_version, 3, "B2: RENAME must bump schema_version");
    }

    #[test]
    fn show_create_table_preserves_partition_by_auto_inc_and_partition_ddl() {
        let tid = 1u64;
        let db_key = codec::encode_db_key(tid, "default");
        let db_val = serde_json::to_vec(&DatabaseSchema { db_id: 1, name: "default".into() }).unwrap();
        let mut entries = BTreeMap::new();
        entries.insert(
            db_key.clone(),
            Arc::new(Entry {
                key: db_key,
                versions: vec![(10, Some(Bytes::from(db_val)))],
                logical: None,
            }),
        );
        let cat = Catalog {
            version: 1,
            latest: 10,
            entries: Arc::new(entries),
            by_id: HashMap::new(),
            global: GlobalCatalogCache::new(MemoryGlobalCatalog::new()),
        };

        // Partitioned table WITH AUTO_INCREMENT + RANGE(YEAR(created_at)) or RANGE(id).
        let mut tbl = mk_table(1, 77, "orders");
        tbl.columns[0].auto_increment = true;
        let tbl_key = codec::encode_table_key(tid, 1, "orders");
        let draft = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "default".into(),
            table: "orders".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Range {
                    column: "id".into(),
                    ranges: vec![
                        ("p0".into(), Some("100".into())),
                        ("p1".into(), Some("200".into())),
                    ],
                },
                partition_group: None,
            }),
        };
        let cells = vec!["c1".into(), "c2".into()];
        let Change::Schema { definitions: def1, .. } = cat
            .change(
                vec![WriteOp::Put {
                    key: tbl_key.clone(),
                    value: Bytes::from(serde_json::to_vec(&tbl).unwrap()),
                }],
                20,
                &cells,
                Some(draft),
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat2 = Catalog::apply_deltas(2, [def1], Some(&cat)).unwrap();

        // SHOW CREATE TABLE via logical catalog preserves PARTITION BY, DEFAULT CHARSET, AUTO_INCREMENT.
        let ddl = cat2
            .show_create_table_sql(tid, "default", "orders", Some(50))
            .expect("logical SHOW CREATE TABLE");
        assert!(ddl.contains("AUTO_INCREMENT=50"), "{ddl}");
        assert!(ddl.contains("DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"), "{ddl}");
        assert!(
            ddl.contains("PARTITION BY RANGE (`id`) (PARTITION `p0` VALUES LESS THAN (100), PARTITION `p1` VALUES LESS THAN (200))"),
            "{ddl}"
        );

        // ADD PARTITION p2 VALUES LESS THAN (300)
        let (Change::Schema { definitions: def_add, .. }, add_res) = cat2
            .apply_partition_mutation(
                tid,
                1,
                "orders",
                PartitionMutation::AddRange {
                    name: "p2".into(),
                    upper_bound: Some(Datum::Int64(300)),
                    cell_id: None,
                },
                30,
                &cells,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        assert_eq!(add_res.name, "p2");
        assert_eq!(add_res.new_epoch, 2);
        let cat3 = Catalog::apply_deltas(3, [def_add], Some(&cat2)).unwrap();
        let ddl3 = cat3.show_create_table_sql(tid, "default", "orders", None).unwrap();
        assert!(ddl3.contains("PARTITION `p2` VALUES LESS THAN (300)"), "{ddl3}");

        // TRUNCATE PARTITION p1
        let (Change::Schema { definitions: def_tr, .. }, tr_res) = cat3
            .apply_partition_mutation(
                tid,
                1,
                "orders",
                PartitionMutation::Truncate { name: "p1".into() },
                40,
                &cells,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        assert_eq!(tr_res.name, "p1");
        assert_eq!(tr_res.new_epoch, 3);
        let cat4 = Catalog::apply_deltas(4, [def_tr], Some(&cat3)).unwrap();

        // DROP PARTITION p0
        let (Change::Schema { definitions: def_dr, .. }, dr_res) = cat4
            .apply_partition_mutation(
                tid,
                1,
                "orders",
                PartitionMutation::Drop { name: "p0".into() },
                50,
                &cells,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        assert_eq!(dr_res.name, "p0");
        assert_eq!(dr_res.new_epoch, 4);
        let cat5 = Catalog::apply_deltas(5, [def_dr], Some(&cat4)).unwrap();
        let ddl5 = cat5.show_create_table_sql(tid, "default", "orders", None).unwrap();
        assert!(!ddl5.contains("PARTITION `p0`"), "{ddl5}");
        assert!(ddl5.contains("PARTITION `p1`"), "{ddl5}");
        assert!(ddl5.contains("PARTITION `p2`"), "{ddl5}");

        // RangeExpr YEAR(dt) via Draft::complete!
        let mut ts_tbl = mk_table(1, 78, "events_y");
        ts_tbl.columns[0] = ColumnDef {
            col_id: 1,
            name: "created_at".into(),
            data_type: DataType::Date,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment: false,
            collation: Collation::Utf8mb4Bin,
            generated: None,
            comment: None,
        };
        ts_tbl.primary_key = vec!["created_at".into()];
        let ts_key = codec::encode_table_key(tid, 1, "events_y");
        let y_draft = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "default".into(),
            table: "events_y".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Range {
                    column: "YEAR(created_at)".into(),
                    ranges: vec![
                        ("p2024".into(), Some("2025".into())),
                        ("pmax".into(), None),
                    ],
                },
                partition_group: None,
            }),
        };
        let Change::Schema { definitions: def_y, .. } = cat5
            .change(
                vec![WriteOp::Put {
                    key: ts_key,
                    value: Bytes::from(serde_json::to_vec(&ts_tbl).unwrap()),
                }],
                60,
                &cells,
                Some(y_draft),
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat6 = Catalog::apply_deltas(6, [def_y], Some(&cat5)).unwrap();
        let ddl_y = cat6.show_create_table_sql(tid, "default", "events_y", None).unwrap();
        assert!(ddl_y.contains("PARTITION BY RANGE (YEAR(`created_at`))"), "{ddl_y}");

        // RCAT-1: RangeExpr on incompatible column type (e.g. VARCHAR) MUST be rejected at CREATE TABLE!
        let mut bad_tbl = mk_table(1, 79, "bad_expr");
        bad_tbl.columns[0].name = "s".into();
        bad_tbl.columns[0].data_type = DataType::Varchar(Some(32));
        bad_tbl.primary_key = vec!["s".into()];
        let bad_key = codec::encode_table_key(tid, 1, "bad_expr");
        let bad_draft = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "default".into(),
            table: "bad_expr".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Range {
                    column: "YEAR(s)".into(),
                    ranges: vec![("p0".into(), Some("2025".into()))],
                },
                partition_group: None,
            }),
        };
        let bad_res = cat6.change(
            vec![WriteOp::Put {
                key: bad_key,
                value: Bytes::from(serde_json::to_vec(&bad_tbl).unwrap()),
            }],
            70,
            &cells,
            Some(bad_draft),
        );
        assert!(
            matches!(bad_res, Err(DbError::SemanticError(_))),
            "RCAT-1: YEAR(VARCHAR) must fail at CREATE TABLE, got {bad_res:?}"
        );
    }

    #[test]
    fn cd10_cd11_cd12_alter_partition_strips_physical_and_multitable_rename_swaps_preserve_specs() {
        let tid = 1u64;
        let db_key = codec::encode_db_key(tid, "default");
        let db_val = serde_json::to_vec(&DatabaseSchema { db_id: 1, name: "default".into() }).unwrap();
        let mut entries = BTreeMap::new();
        entries.insert(
            db_key.clone(),
            Arc::new(Entry {
                key: db_key,
                versions: vec![(10, Some(Bytes::from(db_val)))],
                logical: None,
            }),
        );
        let cat = Catalog {
            version: 1,
            latest: 10,
            entries: Arc::new(entries),
            by_id: HashMap::new(),
            global: GlobalCatalogCache::new(MemoryGlobalCatalog::new()),
        };
        let cells = vec!["c1".into(), "c2".into()];

        // CD-12: `jpath_seq/` must be classified as `jpath` (data-routed), NOT Meta-Raft `metadata`.
        let jp_seq = simpledb_catalog::encode_jpath_seq_key(tid, 10, 1);
        assert!(jpath(&jp_seq));
        assert!(!metadata(&jp_seq));

        // Create partitioned `orders` (id=10, RANGE p0<100, p1<200) and `orders_new` (id=11, HASH 4)
        // and unpartitioned `staging` (id=12).
        let orders_key = codec::encode_table_key(tid, 1, "orders");
        let orders_new_key = codec::encode_table_key(tid, 1, "orders_new");
        let staging_key = codec::encode_table_key(tid, 1, "staging");
        let d_orders = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "default".into(),
            table: "orders".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Range {
                    column: "id".into(),
                    ranges: vec![
                        ("p0".into(), Some("100".into())),
                        ("p1".into(), Some("200".into())),
                    ],
                },
                partition_group: None,
            }),
        };
        let Change::Schema { definitions: def1, .. } = cat
            .change(
                vec![
                    WriteOp::Put {
                        key: orders_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 10, "orders")).unwrap()),
                    },
                    WriteOp::Put {
                        key: staging_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 12, "staging")).unwrap()),
                    },
                ],
                20,
                &cells,
                Some(d_orders),
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat2 = Catalog::apply_deltas(2, [def1], Some(&cat)).unwrap();

        let d_new = Draft {
            slug: "default".into(),
            tenant_id: tid,
            db: "default".into(),
            table: "orders_new".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 4,
                },
                partition_group: None,
            }),
        };
        let Change::Schema { definitions: def2, .. } = cat2
            .change(
                vec![WriteOp::Put {
                    key: orders_new_key.clone(),
                    value: Bytes::from(serde_json::to_vec(&mk_table(1, 11, "orders_new")).unwrap()),
                }],
                30,
                &cells,
                Some(d_new),
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat3 = Catalog::apply_deltas(3, [def2], Some(&cat2)).unwrap();

        // CD-10: Simulate `ALTER TABLE orders ADD PARTITION (p2 < 300)` saving `schema.partition = Some(new_spec)`
        // through `Catalog::change`: MUST update logical `GlobalTableMeta` + `partition_epoch`,
        // AND strip `partition = None` in physical `entry.versions`!
        let mut altered = cat3.by_id[&(tid, 10)].schema.clone();
        altered
            .partition
            .as_mut()
            .unwrap()
            .add_range_partition("p2".into(), Some(Datum::Int64(300)), "c2".into())
            .unwrap();
        let expected_epoch = altered.partition.as_ref().unwrap().epoch;
        let Change::Schema { definitions: def3, .. } = cat3
            .change(
                vec![WriteOp::Put {
                    key: orders_key.clone(),
                    value: Bytes::from(serde_json::to_vec(&altered).unwrap()),
                }],
                40,
                &cells,
                None,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat4 = Catalog::apply_deltas(4, [def3], Some(&cat3)).unwrap();
        let phys_raw = cat4.get(&orders_key, u64::MAX).unwrap().1.unwrap();
        let phys_schema: TableSchema = serde_json::from_slice(&phys_raw).unwrap();
        assert!(
            phys_schema.partition.is_none() && phys_schema.partition_group.is_none(),
            "CD-10: physical entry.versions must have partition stripped so CatalogManager::check_local succeeds"
        );
        let logical_meta = &cat4.by_id[&(tid, 10)];
        assert_eq!(logical_meta.partition_epoch, expected_epoch);
        assert!(
            logical_meta
                .schema
                .partition
                .as_ref()
                .unwrap()
                .find_partition("p2")
                .is_some(),
            "CD-10: ADD PARTITION must persist into GlobalTableMeta"
        );

        // CD-10: Invalid cell_id in updated PartitionSpec MUST be rejected!
        let mut bad_cell = logical_meta.schema.clone();
        bad_cell
            .partition
            .as_mut()
            .unwrap()
            .add_range_partition("p_bad".into(), Some(Datum::Int64(400)), "ghost-cell".into())
            .unwrap();
        assert!(matches!(
            cat4.change(
                vec![WriteOp::Put {
                    key: orders_key.clone(),
                    value: Bytes::from(serde_json::to_vec(&bad_cell).unwrap()),
                }],
                45,
                &cells,
                None,
            ),
            Err(DbError::SemanticError(_))
        ));

        // CD-11 (Case 1): Atomic swap `RENAME TABLE orders(10, RANGE) TO orders_old, orders_new(11, HASH 4) TO orders`
        let orders_old_key = codec::encode_table_key(tid, 1, "orders_old");
        let Change::Schema { definitions: def4, .. } = cat4
            .change(
                vec![
                    WriteOp::Put {
                        key: orders_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 11, "orders")).unwrap()),
                    },
                    WriteOp::Put {
                        key: orders_old_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 10, "orders_old")).unwrap()),
                    },
                    WriteOp::Delete {
                        key: orders_new_key.clone(),
                    },
                ],
                50,
                &cells,
                None,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat5 = Catalog::apply_deltas(5, [def4], Some(&cat4)).unwrap();
        let m11 = cat5.by_id.get(&(tid, 11)).expect("orders (id=11) must retain HASH 4");
        assert_eq!(m11.schema.name, "orders");
        assert!(matches!(
            m11.schema.partition.as_ref().unwrap().strategy,
            simpledb_catalog::PartitionStrategy::Hash { num_partitions: 4, .. }
        ));
        let m10 = cat5.by_id.get(&(tid, 10)).expect("orders_old (id=10) must retain RANGE");
        assert_eq!(m10.schema.name, "orders_old");
        assert!(matches!(
            m10.schema.partition.as_ref().unwrap().strategy,
            simpledb_catalog::PartitionStrategy::Range { .. }
        ));

        // CD-11 (Case 2): 3-way swap `RENAME TABLE orders(11) TO tmp, orders_old(10) TO orders, tmp TO orders_old`
        // Coalesced ops: Put(orders, id=10), Put(orders_old, id=11)
        let Change::Schema { definitions: def5, .. } = cat5
            .change(
                vec![
                    WriteOp::Put {
                        key: orders_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 10, "orders")).unwrap()),
                    },
                    WriteOp::Put {
                        key: orders_old_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 11, "orders_old")).unwrap()),
                    },
                ],
                60,
                &cells,
                None,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat6 = Catalog::apply_deltas(6, [def5], Some(&cat5)).unwrap();
        assert_eq!(cat6.by_id[&(tid, 10)].schema.name, "orders");
        assert!(matches!(
            cat6.by_id[&(tid, 10)].schema.partition.as_ref().unwrap().strategy,
            simpledb_catalog::PartitionStrategy::Range { .. }
        ));
        assert_eq!(cat6.by_id[&(tid, 11)].schema.name, "orders_old");
        assert!(matches!(
            cat6.by_id[&(tid, 11)].schema.partition.as_ref().unwrap().strategy,
            simpledb_catalog::PartitionStrategy::Hash { num_partitions: 4, .. }
        ));

        // CD-11 (Case 3): Swap partitioned `orders(10)` with UNPARTITIONED `staging(12)`!
        // `orders` becomes unpartitioned (12), `orders_bak` gets partitioned (10)!
        let orders_bak_key = codec::encode_table_key(tid, 1, "orders_bak");
        let Change::Schema { definitions: def6, .. } = cat6
            .change(
                vec![
                    WriteOp::Put {
                        key: orders_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 12, "orders")).unwrap()),
                    },
                    WriteOp::Put {
                        key: orders_bak_key.clone(),
                        value: Bytes::from(serde_json::to_vec(&mk_table(1, 10, "orders_bak")).unwrap()),
                    },
                    WriteOp::Delete {
                        key: staging_key,
                    },
                ],
                70,
                &cells,
                None,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat7 = Catalog::apply_deltas(7, [def6], Some(&cat6)).unwrap();
        assert!(
            !cat7.by_id.contains_key(&(tid, 12)),
            "CD-11: unpartitioned table swapped onto partitioned name must NOT inherit PartitionSpec"
        );
        assert_eq!(cat7.by_id[&(tid, 10)].schema.name, "orders_bak");

        // TRUNCATE TABLE `orders_old` (id=11 -> freshly allocated id=99) STILL preserves PartitionSpec!
        let Change::Schema { definitions: def7, .. } = cat7
            .change(
                vec![WriteOp::Put {
                    key: orders_old_key,
                    value: Bytes::from(serde_json::to_vec(&mk_table(1, 99, "orders_old")).unwrap()),
                }],
                80,
                &cells,
                None,
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat8 = Catalog::apply_deltas(8, [def7], Some(&cat7)).unwrap();
        assert!(cat8.by_id.contains_key(&(tid, 99)), "TRUNCATE TABLE must preserve PartitionSpec");
        assert!(!cat8.by_id.contains_key(&(tid, 11)));
    }

    #[test]
    fn purge_tenant_and_slug_delete_physically_remove_all_tenant_slots() {
        let cells = vec!["c1".into(), "c2".into()];
        let empty = Catalog {
            version: 1,
            latest: 0,
            entries: Arc::new(BTreeMap::new()),
            by_id: HashMap::new(),
            global: GlobalCatalogCache::new(MemoryGlobalCatalog::new()),
        };

        let slug_a = codec::encode_tenant_slug_key("tenant_a");
        let slug_b = codec::encode_tenant_slug_key("tenant_b");
        let db_a = codec::encode_db_key(2, "default");
        let db_b = codec::encode_db_key(3, "default");
        let tbl_a = codec::encode_table_key(2, 1, "orders");
        let tbl_b = codec::encode_table_key(3, 1, "orders");
        let seq_a = codec::encode_seq_key(2, 10);
        let jpath_a = codec::encode_jpath_key(2, 10, 1, "$.tag");
        let stats_a = codec::encode_table_stats_key(2, 1, 10);
        let catver_a = codec::encode_catalog_version_key(2);

        let db_val = Bytes::from(serde_json::to_vec(&DatabaseSchema { db_id: 1, name: "default".into() }).unwrap());
        let tbl_a_val = Bytes::from(serde_json::to_vec(&mk_table(1, 10, "orders")).unwrap());
        let tbl_b_val = Bytes::from(serde_json::to_vec(&mk_table(1, 10, "orders")).unwrap());
        let draft_a = Draft {
            slug: "tenant_a".into(),
            tenant_id: 2,
            db: "default".into(),
            table: "orders".into(),
            spec: DraftSpec::Standard(ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 2,
                },
                partition_group: None,
            }),
        };
        let Change::Schema { definitions: def1, .. } = empty
            .change(
                vec![
                    WriteOp::Put { key: slug_a.clone(), value: Bytes::from_static(b"{\"tenant_id\":2,\"api_keys\":[\"k1\"]}") },
                    WriteOp::Put { key: slug_b.clone(), value: Bytes::from_static(b"{\"tenant_id\":3}") },
                    WriteOp::Put { key: db_a.clone(), value: db_val.clone() },
                    WriteOp::Put { key: db_b.clone(), value: db_val },
                    WriteOp::Put { key: tbl_a.clone(), value: tbl_a_val },
                    WriteOp::Put { key: tbl_b.clone(), value: tbl_b_val },
                    WriteOp::Put { key: seq_a.clone(), value: Bytes::from_static(b"1") },
                    WriteOp::Put { key: jpath_a.clone(), value: Bytes::from_static(b"1") },
                    WriteOp::Put { key: stats_a.clone(), value: Bytes::from_static(b"{}") },
                    WriteOp::Put { key: catver_a.clone(), value: Bytes::from_static(b"1") },
                ],
                10,
                &cells,
                Some(draft_a),
            )
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        let cat2 = Catalog::apply_deltas(2, [def1], Some(&empty)).unwrap();
        assert!(cat2.by_id.contains_key(&(2, 10)));
        assert!(cat2.get(&tbl_a, 10).is_some());
        assert!(cat2.get(&slug_a, 10).is_some());

        // 1. Catalog::purge_tenant(2) removes ALL `extract_tenant_id(k) == Some(2)` slots.
        let Change::Schema { definitions: purge_def, .. } =
            cat2.purge_tenant(2).expect("tenant 2 must have catalog slots")
        else {
            panic!("expected Change::Schema");
        };
        assert!(purge_def.0.values().all(Option::is_none));
        let cat3 = Catalog::apply_deltas(3, [purge_def], Some(&cat2)).unwrap();
        assert!(!cat3.by_id.contains_key(&(2, 10)));
        assert!(cat3.purge_tenant(2).is_none(), "second purge_tenant(2) is idempotent None");
        for k in [&db_a, &tbl_a, &seq_a, &jpath_a, &stats_a, &catver_a] {
            assert!(cat3.get(k, 100).is_none(), "tenant 2 catalog key must be purged");
        }
        // Tenant 3 remains untouched.
        assert!(cat3.get(&db_b, 100).is_some());
        assert!(cat3.get(&tbl_b, 100).is_some());
        assert!(cat3.get(&slug_b, 100).is_some());

        // 2. Deleting `tenant/by_slug/tenant_a` physically drops the slot (None delta).
        let Change::Schema { definitions: del_slug, .. } = cat3
            .change(vec![WriteOp::Delete { key: slug_a.clone() }], 20, &cells, None)
            .unwrap()
        else {
            panic!("expected Change::Schema");
        };
        assert_eq!(del_slug.0.get(&slot(&slug_a)), Some(&None));
        let cat4 = Catalog::apply_deltas(4, [del_slug], Some(&cat3)).unwrap();
        assert!(cat4.get(&slug_a, 100).is_none());
        assert!(!cat4.entries.contains_key(&slug_a));
        assert!(cat4.entries.contains_key(&slug_b));
    }
}
