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
            && k.get(10..14) != Some(b"seq/"))
}
pub(super) fn sequence(k: &[u8]) -> bool {
    k.first() == Some(&codec::NS_TENANT)
        && k.get(9) == Some(&codec::TENANT_NS_CATALOG)
        && k.get(10..14) == Some(b"seq/")
}
fn slot(k: &[u8]) -> u64 {
    u64::from_be_bytes(Sha256::digest(k)[..8].try_into().unwrap())
}

#[derive(Clone)]
pub(super) struct Draft {
    pub slug: String,
    pub db: String,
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
    entries: Arc<BTreeMap<Bytes, Entry>>,
    pub by_id: HashMap<(u64, u32), GlobalTableMeta>,
    pub global: Arc<GlobalCatalogCache>,
}
impl Catalog {
    pub async fn load(c: &Cluster, version: u64) -> DbResult<Self> {
        let Reply::Catalog(feed) = c
            .admission_query(Query::Catalog {
                cursor: None,
                tables: Default::default(),
            })
            .await?
        else {
            return Err(DbError::WriterFenced);
        };
        if feed.identity != c.spec.identity || feed.version != version || feed.updates.len() != 1 {
            return Err(DbError::WriterFenced);
        }
        let mut entries = BTreeMap::new();

        let mut latest = 0;
        for (id, data) in feed.updates.into_iter().next().unwrap().values.0 {
            let entry: Entry =
                bincode::deserialize(&data.ok_or(DbError::WriterFenced)?).map_err(corrupt)?;
            if slot(&entry.key) != id || entry.versions.is_empty() {
                return Err(corrupt("bad SQL catalog slot"));
            }
            latest = latest.max(entry.versions.last().unwrap().0);
            entries.insert(entry.key.clone(), entry);
        }
        Self::at(version, latest, Arc::new(entries), u64::MAX)
    }
    pub fn historical(&self, ts: u64) -> DbResult<Self> {
        Self::at(self.version, self.latest, self.entries.clone(), ts)
    }
    fn at(
        version: u64,
        latest: u64,
        entries: Arc<BTreeMap<Bytes, Entry>>,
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
        draft: Option<Draft>,
    ) -> DbResult<Change> {
        let mut deltas = BTreeMap::new();
        if ts <= self.latest {
            return Err(DbError::WriterFenced);
        }
        for op in ops {
            let (key, v) = match op {
                WriteOp::Put { key, value } => (key, Some(value)),
                WriteOp::Delete { key } => (key, None),
            };
            if !metadata(&key) && !codec::is_idem_key(&key) && !sequence(&key) {
                return Err(DbError::Unsupported(
                    "mixed catalog and data writes require separate transactions".into(),
                ));
            }
            let id = slot(&key);
            let mut entry = self.entries.get(&key).cloned().unwrap_or_else(|| Entry {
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
                let next = match (v.as_ref(), draft.as_ref(), prior) {
                    (None, _, _) => None,
                    (Some(value), Some(plan), None) => {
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
                        meta.schema = schema;
                        meta.schema_version = self.version + 1;
                        Some(meta)
                    }
                    _ => None,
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
