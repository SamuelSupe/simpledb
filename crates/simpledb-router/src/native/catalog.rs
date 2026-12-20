//! SQL catalog cells are versioned in M. The same decision contains the physical
//! table definition, logical partitioning, ID allocation and optional DDL receipt.
use super::*;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{
    GlobalCatalogCache, GlobalTableMeta, MemoryGlobalCatalog, PartitionSpec, TableSchema,
    native::admission::{Change, Definitions, Query, Reply},
};
use simpledb_sql::{
    dist_plan,
    parser::{ParsedPartitionClause, ParsedPartitionKind},
};
use std::collections::HashMap;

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
        && k.get(10..16) == Some(b"jpath/")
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
pub(super) struct Draft {
    pub slug: String,
    pub tenant_id: simpledb_common::TenantId,
    pub db: String,
    pub table: String,
    pub spec: ParsedPartitionClause,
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
        let part = match self.spec.kind.clone() {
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
        };
        part.validate_against_schema(&schema)?;
        let epoch = part.epoch;
        schema.partition = Some(part);
        schema.partition_group = self.spec.partition_group.clone();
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
        // Detect same-batch table renames (`Delete(old_tbl_key)` + `Put(new_tbl_key)` sharing
        // `(tenant_id, table_id)`) so `PartitionSpec` and `GlobalTableMeta` are preserved across
        // `ALTER TABLE ... RENAME TO` / `RENAME TABLE`.
        let mut renamed_metas: HashMap<(u64, u32), GlobalTableMeta> = HashMap::new();
        for op in &ops {
            if let WriteOp::Delete { key } = op
                && key.get(10..14) == Some(b"tbl/")
                && let Some(prev_e) = self.entries.get(key)
                && prev_e.logical.is_some()
                && let Some((_, Some(old_meta))) = prev_e.history()?.into_iter().next_back()
            {
                renamed_metas.insert((old_meta.tenant_id, old_meta.schema.table_id), old_meta);
            }
        }
        for op in ops {
            let (key, v) = match op {
                WriteOp::Put { key, value } => (key, Some(value)),
                WriteOp::Delete { key } => (key, None),
            };
            if !metadata(&key) && !codec::is_idem_key(&key) && !sequence(&key) && !jpath(&key) {
                return Err(DbError::Unsupported(
                    "mixed catalog and data writes require separate transactions".into(),
                ));
            }
            let id = slot(&key);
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
                        Some(plan.complete(&key, value, cells, self.version + 1)?)
                    }
                    (Some(value), _, Some(old)) => {
                        let mut meta = old.clone();
                        let mut schema: TableSchema =
                            serde_json::from_slice(value).map_err(corrupt)?;
                        if let Some(part) = &meta.schema.partition {
                            part.validate_against_schema(&schema)?;
                        }
                        schema.partition = meta.schema.partition.take();
                        schema.partition_group = meta.schema.partition_group.take();
                        schema.schema_version = self.version + 1;
                        meta.schema = schema;
                        meta.schema_version = self.version + 1;
                        Some(meta)
                    }
                    (Some(value), false, None) => {
                        let mut schema: TableSchema =
                            serde_json::from_slice(value).map_err(corrupt)?;
                        let tid = codec::extract_tenant_id(&key).ok_or(DbError::WriterFenced)?;
                        if let Some(mut meta) = renamed_metas.remove(&(tid, schema.table_id)) {
                            if let Some(part) = &meta.schema.partition {
                                part.validate_against_schema(&schema)?;
                            }
                            schema.partition = meta.schema.partition.take();
                            schema.partition_group = meta.schema.partition_group.take();
                            schema.schema_version = self.version + 1;
                            meta.db_id = schema.db_id;
                            meta.schema = schema;
                            meta.schema_version = self.version + 1;
                            meta.updated_at_ms = now_unix_ms();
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
            if (sequence(&key) || jpath(&key) || codec::is_idem_key(&key)) && entry.versions.len() > 32 {
                let drop_n = entry.versions.len() - 32;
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
            spec: ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 2,
                },
                partition_group: None,
            },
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
            spec: ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 2,
                },
                partition_group: None,
            },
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
            spec: ParsedPartitionClause {
                kind: ParsedPartitionKind::Hash {
                    columns: vec!["id".into()],
                    algo: simpledb_catalog::HashAlgo::ConsistentFmix,
                    num_partitions: 2,
                },
                partition_group: None,
            },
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
}
