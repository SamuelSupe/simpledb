//! Distributed table partitioning specification, deterministic routing, pruning, and online split.

use crate::TableSchema;
use bytes::BytesMut;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{encode_datum_memcomparable, partition_hash_fmix64};
use simpledb_common::{Datum, DbError, DbResult};
use std::collections::BTreeSet;
use std::ops::Bound;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum HashAlgo {
    #[default]
    ConsistentFmix,
    ModInt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangePartitionDef {
    pub partition_id: u32,
    pub name: String,
    pub upper_bound: Option<Datum>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionStrategy {
    Hash {
        columns: Vec<String>,
        algo: HashAlgo,
        num_partitions: u32,
    },
    Key {
        columns: Vec<String>,
        num_partitions: u32,
    },
    Range {
        column: String,
        ranges: Vec<RangePartitionDef>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum PartitionState {
    #[default]
    Active,
    Splitting,
    CatchingUp,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionPlacement {
    pub partition_id: u32,
    pub name: String,
    pub cell_id: String,
    #[serde(default)]
    pub state: PartitionState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSpec {
    pub strategy: PartitionStrategy,
    pub placements: Vec<PartitionPlacement>,
    pub epoch: u64,
}

fn sem(m: impl Into<String>) -> DbError {
    DbError::SemanticError(m.into())
}

fn build_uniform(cols: &[String], n: u32, cells: &[String]) -> DbResult<Vec<PartitionPlacement>> {
    let mut seen = BTreeSet::new();
    if cols.is_empty()
        || cols.iter().any(|c| !seen.insert(c.to_ascii_lowercase()))
        || n == 0
        || n > 4096
        || cells.is_empty()
    {
        return Err(sem("invalid partition columns, count, or cells"));
    }
    Ok((0..n)
        .map(|i| PartitionPlacement {
            partition_id: i,
            name: format!("p{i}"),
            cell_id: cells[(i as usize) % cells.len()].clone(),
            state: PartitionState::Active,
        })
        .collect())
}

fn hash_datums(vals: &[Datum], n: u32) -> DbResult<u32> {
    if n == 0 {
        return Err(sem("invalid partition count 0"));
    }
    let mut buf = BytesMut::with_capacity(vals.len() * 16);
    for v in vals {
        encode_datum_memcomparable(v, &mut buf);
    }
    Ok((partition_hash_fmix64(&buf) % (n as u64)) as u32)
}

impl PartitionSpec {
    pub fn new_hash(
        columns: Vec<String>,
        algo: HashAlgo,
        num_partitions: u32,
        cells: &[String],
    ) -> DbResult<Self> {
        let placements = build_uniform(&columns, num_partitions, cells)?;
        Ok(Self {
            strategy: PartitionStrategy::Hash {
                columns,
                algo,
                num_partitions,
            },
            placements,
            epoch: 1,
        })
    }
    pub fn new_key(columns: Vec<String>, num_partitions: u32, cells: &[String]) -> DbResult<Self> {
        let placements = build_uniform(&columns, num_partitions, cells)?;
        Ok(Self {
            strategy: PartitionStrategy::Key {
                columns,
                num_partitions,
            },
            placements,
            epoch: 1,
        })
    }
    pub fn new_range(
        column: String,
        defs: Vec<(String, Option<Datum>)>,
        cells: &[String],
    ) -> DbResult<Self> {
        if defs.is_empty() || defs.len() > 4096 || cells.is_empty() {
            return Err(sem("invalid RANGE partition count or cells"));
        }
        let (mut ranges, mut placements, mut seen, mut saw_max, mut prev) = (
            Vec::with_capacity(defs.len()),
            Vec::with_capacity(defs.len()),
            BTreeSet::new(),
            false,
            None::<Datum>,
        );
        for (i, (name, ub)) in defs.into_iter().enumerate() {
            if name.trim().is_empty() || !seen.insert(name.to_ascii_lowercase()) || saw_max {
                return Err(sem(format!("invalid/dup RANGE '{name}'")));
            }
            match &ub {
                Some(b) if b.is_null() || prev.as_ref().is_some_and(|p| b <= p) => {
                    return Err(sem(format!("bad RANGE bound on '{name}'")));
                }
                Some(b) => prev = Some(b.clone()),
                None => saw_max = true,
            }
            let pid = i as u32;
            placements.push(PartitionPlacement {
                partition_id: pid,
                name: name.clone(),
                cell_id: cells[i % cells.len()].clone(),
                state: PartitionState::Active,
            });
            ranges.push(RangePartitionDef {
                partition_id: pid,
                name,
                upper_bound: ub,
            });
        }
        Ok(Self {
            strategy: PartitionStrategy::Range { column, ranges },
            placements,
            epoch: 1,
        })
    }

    pub fn partition_columns(&self) -> Vec<&str> {
        match &self.strategy {
            PartitionStrategy::Hash { columns, .. } | PartitionStrategy::Key { columns, .. } => {
                columns.iter().map(String::as_str).collect()
            }
            PartitionStrategy::Range { column, .. } => vec![column.as_str()],
        }
    }
    pub fn validate_against_schema(&self, schema: &TableSchema) -> DbResult<()> {
        if !schema.foreign_keys.is_empty() {
            return Err(DbError::Unsupported(
                "FOREIGN KEY not supported on partitioned tables".into(),
            ));
        }
        if schema.has_implicit_rowid {
            return Err(sem("partitioned table requires explicit PRIMARY KEY"));
        }
        let (pcols, pk) = (self.partition_columns(), schema.pk_col_indices());
        for pc in &pcols {
            let ci = schema
                .column_index(pc)
                .ok_or_else(|| DbError::ColumnNotFound((*pc).into()))?;
            if !pk.contains(&ci) {
                return Err(sem(format!("PRIMARY KEY must include '{pc}'")));
            }
        }
        for idx in schema
            .indexes
            .iter()
            .filter(|i| i.is_unique && !i.is_global)
        {
            if let Some(m) = pcols
                .iter()
                .find(|pc| !idx.columns.iter().any(|c| c.eq_ignore_ascii_case(pc)))
            {
                return Err(sem(format!(
                    "local UNIQUE '{}' must include '{m}'",
                    idx.name
                )));
            }
        }
        Ok(())
    }
    /// BUG-V20-11a: Strict strategy + placement equality for Co-located Join soundness.
    pub fn is_colocated_with(&self, o: &Self) -> bool {
        self.placements.len() == o.placements.len()
            && self
                .placements
                .iter()
                .zip(&o.placements)
                .all(|(a, b)| a.partition_id == b.partition_id && a.cell_id == b.cell_id)
            && match (&self.strategy, &o.strategy) {
                (
                    PartitionStrategy::Hash {
                        algo: a1,
                        num_partitions: n1,
                        ..
                    },
                    PartitionStrategy::Hash {
                        algo: a2,
                        num_partitions: n2,
                        ..
                    },
                ) => a1 == a2 && n1 == n2,
                (
                    PartitionStrategy::Key {
                        num_partitions: n1, ..
                    },
                    PartitionStrategy::Key {
                        num_partitions: n2, ..
                    },
                ) => n1 == n2,
                (
                    PartitionStrategy::Range { ranges: r1, .. },
                    PartitionStrategy::Range { ranges: r2, .. },
                ) => {
                    r1.len() == r2.len()
                        && r1.iter().zip(r2).all(|(x, y)| {
                            x.partition_id == y.partition_id && x.upper_bound == y.upper_bound
                        })
                }
                _ => false,
            }
    }
    pub fn route_values(&self, vals: &[Datum]) -> DbResult<u32> {
        match &self.strategy {
            PartitionStrategy::Hash {
                columns,
                algo,
                num_partitions,
            } => {
                if *num_partitions == 0 {
                    return Err(sem("invalid HASH num_partitions=0"));
                }
                if vals.len() != columns.len() {
                    return Err(sem("HASH arity mismatch"));
                }
                if *algo == HashAlgo::ModInt
                    && vals.len() == 1
                    && let Some(n) = vals[0].as_i64()
                {
                    return Ok(n.rem_euclid(*num_partitions as i64) as u32);
                }
                hash_datums(vals, *num_partitions)
            }
            PartitionStrategy::Key {
                columns,
                num_partitions,
            } => {
                if *num_partitions == 0 {
                    return Err(sem("invalid KEY num_partitions=0"));
                }
                if vals.len() != columns.len() {
                    return Err(sem("KEY arity mismatch"));
                }
                hash_datums(vals, *num_partitions)
            }
            PartitionStrategy::Range { ranges, .. } => {
                let first = ranges.first().ok_or_else(|| sem("empty RANGE spec"))?;
                let v = vals.first().ok_or_else(|| sem("missing RANGE value"))?;
                if v.is_null() {
                    return Ok(first.partition_id);
                }
                let i =
                    ranges.partition_point(|r| r.upper_bound.as_ref().is_some_and(|ub| ub <= v));
                ranges
                    .get(i)
                    .map(|r| r.partition_id)
                    .ok_or_else(|| sem(format!("no RANGE partition covers {v:?}")))
            }
        }
    }
    pub fn route_row(&self, schema: &TableSchema, row: &[Datum]) -> DbResult<u32> {
        let cols = self.partition_columns();
        if cols.len() == 1 {
            let ci = schema
                .column_index(cols[0])
                .ok_or_else(|| DbError::ColumnNotFound(cols[0].into()))?;
            return self.route_values(std::slice::from_ref(row.get(ci).unwrap_or(&Datum::Null)));
        }
        let vs: Vec<_> = cols
            .into_iter()
            .map(|pc| {
                Ok(row
                    .get(
                        schema
                            .column_index(pc)
                            .ok_or_else(|| DbError::ColumnNotFound(pc.into()))?,
                    )
                    .cloned()
                    .unwrap_or(Datum::Null))
            })
            .collect::<DbResult<_>>()?;
        self.route_values(&vs)
    }
    pub fn placement_for(&self, pid: u32) -> Option<&PartitionPlacement> {
        self.placements
            .get(pid as usize)
            .filter(|p| p.partition_id == pid)
            .or_else(|| self.placements.iter().find(|p| p.partition_id == pid))
    }
    pub fn placement_by_name(&self, name: &str) -> Option<&PartitionPlacement> {
        self.placements
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(name))
    }
    pub fn all_active_placements(&self) -> Vec<&PartitionPlacement> {
        self.placements
            .iter()
            .filter(|p| p.state != PartitionState::Retired)
            .collect()
    }
    pub fn distinct_cell_ids(&self) -> Vec<String> {
        self.all_active_placements()
            .into_iter()
            .map(|p| p.cell_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
    pub fn prune_range(&self, lower: Bound<&Datum>, upper: Bound<&Datum>) -> Vec<u32> {
        let empty = match (lower, upper) {
            (Bound::Included(lo), Bound::Included(hi)) => lo > hi,
            (
                Bound::Included(lo) | Bound::Excluded(lo),
                Bound::Included(hi) | Bound::Excluded(hi),
            ) => lo >= hi,
            _ => false,
        };
        if empty {
            return Vec::new();
        }
        match &self.strategy {
            PartitionStrategy::Hash { .. } | PartitionStrategy::Key { .. } => {
                if let (Bound::Included(lo), Bound::Included(hi)) = (lower, upper)
                    && lo == hi
                    && let Ok(pid) = self.route_values(&[lo.clone()])
                {
                    return vec![pid];
                }
                self.all_active_placements()
                    .into_iter()
                    .map(|p| p.partition_id)
                    .collect()
            }
            PartitionStrategy::Range { ranges, .. } => {
                let (mut out, mut lo_p) = (Vec::new(), None::<&Datum>);
                for r in ranges {
                    let below = matches!((&r.upper_bound, lower), (Some(ub), Bound::Included(l) | Bound::Excluded(l)) if ub <= l);
                    let above = matches!((lo_p, upper), (Some(p), Bound::Included(h)) if p > h)
                        || matches!((lo_p, upper), (Some(p), Bound::Excluded(h)) if p >= h);
                    if !below && !above {
                        out.push(r.partition_id);
                    }
                    lo_p = r.upper_bound.as_ref();
                }
                out
            }
        }
    }
    pub fn prune_in_set(&self, tuples: &[Vec<Datum>]) -> DbResult<Vec<u32>> {
        let mut s = BTreeSet::new();
        for t in tuples {
            s.insert(self.route_values(t)?);
        }
        Ok(s.into_iter().collect())
    }
    pub fn split_range_partition(
        &mut self,
        target: &str,
        bound: Datum,
        left: String,
        right: String,
        dst: String,
    ) -> DbResult<(u32, u32)> {
        if bound.is_null()
            || left.trim().is_empty()
            || right.trim().is_empty()
            || left.eq_ignore_ascii_case(&right)
        {
            return Err(sem("invalid SPLIT bound/names"));
        }
        let PartitionStrategy::Range { ref mut ranges, .. } = self.strategy else {
            return Err(DbError::Unsupported("SPLIT requires RANGE".into()));
        };
        let pos = ranges
            .iter()
            .position(|r| r.name.eq_ignore_ascii_case(target))
            .ok_or_else(|| sem(format!("partition '{target}' not found")))?;
        if ranges.iter().enumerate().any(|(i, r)| {
            i != pos && (r.name.eq_ignore_ascii_case(&left) || r.name.eq_ignore_ascii_case(&right))
        }) {
            return Err(sem("child name collides"));
        }
        if (pos > 0
            && ranges[pos - 1]
                .upper_bound
                .as_ref()
                .is_some_and(|p| &bound <= p))
            || ranges[pos]
                .upper_bound
                .as_ref()
                .is_some_and(|u| &bound >= u)
        {
            return Err(sem("split point out of bounds"));
        }
        let (lpid, rpid) = (
            ranges[pos].partition_id,
            self.placements
                .iter()
                .map(|p| p.partition_id)
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| sem("partition id overflow"))?,
        );
        let orig = ranges[pos].upper_bound.replace(bound);
        ranges[pos].name = left.clone();
        ranges.insert(
            pos + 1,
            RangePartitionDef {
                partition_id: rpid,
                name: right.clone(),
                upper_bound: orig,
            },
        );
        if let Some(pl) = self.placements.iter_mut().find(|p| p.partition_id == lpid) {
            pl.name = left;
            pl.state = PartitionState::Active;
        }
        self.placements.push(PartitionPlacement {
            partition_id: rpid,
            name: right,
            cell_id: dst,
            state: PartitionState::Active,
        });
        self.epoch = self.epoch.saturating_add(1);
        Ok((lpid, rpid))
    }
    pub fn show_partition_clause(&self) -> String {
        let esc = |s: &str| s.replace('`', "``");
        let cols = |cs: &[String]| {
            cs.iter()
                .map(|c| format!("`{}`", esc(c)))
                .collect::<Vec<_>>()
                .join(", ")
        };
        match &self.strategy {
            PartitionStrategy::Hash {
                columns,
                num_partitions,
                ..
            } => format!(
                "PARTITION BY HASH ({}) PARTITIONS {num_partitions}",
                cols(columns)
            ),
            PartitionStrategy::Key {
                columns,
                num_partitions,
            } => format!(
                "PARTITION BY KEY ({}) PARTITIONS {num_partitions}",
                cols(columns)
            ),
            PartitionStrategy::Range { column, ranges } => {
                let ds = ranges
                    .iter()
                    .map(|r| {
                        let rn = esc(&r.name);
                        match &r.upper_bound {
                            Some(Datum::Int64(n)) => {
                                format!("PARTITION `{rn}` VALUES LESS THAN ({n})")
                            }
                            Some(Datum::UInt64(n)) => {
                                format!("PARTITION `{rn}` VALUES LESS THAN ({n})")
                            }
                            Some(Datum::String(s)) => format!(
                                "PARTITION `{rn}` VALUES LESS THAN ('{}')",
                                s.replace('\'', "''")
                            ),
                            Some(d) => format!("PARTITION `{rn}` VALUES LESS THAN ({d:?})"),
                            None => format!("PARTITION `{rn}` VALUES LESS THAN MAXVALUE"),
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("PARTITION BY RANGE (`{}`) ({ds})", esc(column))
            }
        }
    }
}
