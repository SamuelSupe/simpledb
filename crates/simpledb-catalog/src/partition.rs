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
macro_rules! p_dto {
    ($($n:ident { $($(#[$a:meta])* $f:ident: $t:ty),* };)*) => {
        $(
            #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
            pub struct $n { $( $(#[$a])* pub $f: $t, )* }
        )*
    };
}
p_dto! {
    RangePartitionDef { partition_id: u32, name: String, upper_bound: Option<Datum> };
    PartitionPlacement { partition_id: u32, name: String, cell_id: String, #[serde(default)] state: PartitionState };
    PartitionSpec { strategy: PartitionStrategy, placements: Vec<PartitionPlacement>, epoch: u64, #[serde(default)] storage_id: u32, #[serde(default)] previous_storage_id: u32, #[serde(default)] readable_since: u64 };
}

#[inline]
pub fn cmp_partition_datum(a: &Datum, b: &Datum) -> std::cmp::Ordering {
    match (a, b) {
        (Datum::Enum(oa, _), Datum::Enum(ob, _)) => oa.cmp(ob),
        _ => a.cmp_total(b),
    }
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
fn validate_range_order(ranges: &[RangePartitionDef]) -> DbResult<()> {
    if ranges.is_empty() {
        return Err(sem("invalid RANGE partition count"));
    }
    let (mut saw_max, mut prev) = (false, None::<&Datum>);
    for r in ranges {
        if saw_max {
            return Err(sem(format!("invalid/dup RANGE '{}'", r.name)));
        }
        match &r.upper_bound {
            Some(b) if b.is_null() || prev.is_some_and(|p| cmp_partition_datum(b, p).is_le()) => {
                return Err(sem(format!("bad RANGE bound on '{}'", r.name)));
            }
            Some(b) => prev = Some(b),
            None => saw_max = true,
        }
    }
    Ok(())
}
fn hash_datums(vals: &[Datum], n: u32) -> DbResult<u32> {
    if n == 0 {
        return Err(sem("invalid partition count 0"));
    }
    let mut buf = BytesMut::with_capacity(vals.len() * 16);
    vals.iter()
        .for_each(|v| encode_datum_memcomparable(v, &mut buf));
    Ok((partition_hash_fmix64(&buf) % (n as u64)) as u32)
}

macro_rules! part_fns {
    ($s:ident;) => {};
    ($s:ident; static $v:vis fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        $v fn $n($($a: $t),*) -> $r { $b }
        part_fns!($s; $($rest)*);
    };
    ($s:ident; $v:vis fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr; $($rest:tt)*) => {
        #[allow(clippy::possible_missing_else)] $v fn $n(&$s $(, $a: $t)*) -> $r { $b }
        part_fns!($s; $($rest)*);
    };
}

impl PartitionSpec {
    part_fns! { self;
        static fn init(strategy: PartitionStrategy, placements: Vec<PartitionPlacement>) -> Self => Self { strategy, placements, epoch: 1, storage_id: 0, previous_storage_id: 0, readable_since: 0 };
        static pub fn new_hash(columns: Vec<String>, algo: HashAlgo, num_partitions: u32, cells: &[String]) -> DbResult<Self> => { let p = build_uniform(&columns, num_partitions, cells)?; Ok(Self::init(PartitionStrategy::Hash { columns, algo, num_partitions }, p)) };
        static pub fn new_key(columns: Vec<String>, num_partitions: u32, cells: &[String]) -> DbResult<Self> => { let p = build_uniform(&columns, num_partitions, cells)?; Ok(Self::init(PartitionStrategy::Key { columns, num_partitions }, p)) };
        pub fn physical_id(logical: u32) -> u32 => if self.storage_id == 0 { logical } else { self.storage_id };
        pub fn partition_columns() -> Vec<&str> => match &self.strategy { PartitionStrategy::Hash { columns, .. } | PartitionStrategy::Key { columns, .. } => columns.iter().map(String::as_str).collect(), PartitionStrategy::Range { column, .. } => vec![column.as_str()] };
        pub fn placement_for(pid: u32) -> Option<&PartitionPlacement> => self.placements.get(pid as usize).filter(|p| p.partition_id == pid).or_else(|| self.placements.iter().find(|p| p.partition_id == pid));
        pub fn placement_by_name(name: &str) -> Option<&PartitionPlacement> => self.placements.iter().find(|p| p.name.eq_ignore_ascii_case(name));
        pub fn all_active_placements() -> Vec<&PartitionPlacement> => self.placements.iter().filter(|p| p.state != PartitionState::Retired).collect();
        pub fn distinct_cell_ids() -> Vec<String> => self.all_active_placements().into_iter().map(|p| p.cell_id.clone()).collect::<BTreeSet<_>>().into_iter().collect();
        pub fn prune_in_set(tuples: &[Vec<Datum>]) -> DbResult<Vec<u32>> => Ok(tuples.iter().map(|t| self.route_values(t)).collect::<DbResult<BTreeSet<_>>>()?.into_iter().collect());
        pub fn validate_against_schema(schema: &TableSchema) -> DbResult<()> => { if !schema.foreign_keys.is_empty() { return Err(DbError::Unsupported("FOREIGN KEY not supported on partitioned tables".into())); } if let Some(bad) = schema.indexes.iter().find(|i| !matches!(i.kind, crate::IndexKind::BTree)) { return Err(DbError::Unsupported(format!("non-BTree index '{}' is not supported on partitioned tables", bad.name))); } if schema.has_implicit_rowid { return Err(sem("partitioned table requires explicit PRIMARY KEY")); } let (pcols, pk) = (self.partition_columns(), schema.pk_col_indices()); if pcols.is_empty() { return Err(sem("partition specification requires at least one column")); } let mut seen_cols = BTreeSet::new(); for pc in &pcols { if !seen_cols.insert(pc.to_ascii_lowercase()) { return Err(sem(format!("duplicate partition column '{pc}'"))); } let ci = schema.column_index(pc).ok_or_else(|| DbError::ColumnNotFound((*pc).into()))?; if !pk.contains(&ci) { return Err(sem(format!("PRIMARY KEY must include '{pc}'"))); } } for idx in schema.indexes.iter().filter(|i| i.is_unique && !i.is_global) { if let Some(m) = pcols.iter().find(|pc| !idx.columns.iter().any(|c| c.eq_ignore_ascii_case(pc))) { return Err(sem(format!("local UNIQUE '{}' must include '{m}'", idx.name))); } } if self.placements.is_empty() { return Err(sem("partition specification requires at least one placement")); } let mut seen_pids = BTreeSet::new(); for pl in &self.placements { if !seen_pids.insert(pl.partition_id) { return Err(sem(format!("duplicate placement for partition {}", pl.partition_id))); } if pl.cell_id.trim().is_empty() { return Err(sem(format!("empty cell_id for partition {}", pl.partition_id))); } } match &self.strategy { PartitionStrategy::Hash { num_partitions: n, .. } | PartitionStrategy::Key { num_partitions: n, .. } => { if *n == 0 || *n > 4096 { return Err(sem("invalid partition count")); } for pid in 0..*n { if !self.placement_for(pid).is_some_and(|p| p.state != PartitionState::Retired) { return Err(sem(format!("missing active placement for partition {pid}"))); } } } PartitionStrategy::Range { ranges, .. } => { if ranges.len() > 4096 { return Err(sem("invalid RANGE partition count")); } validate_range_order(ranges)?; let mut seen_names = BTreeSet::new(); for r in ranges { if r.name.trim().is_empty() || !seen_names.insert(r.name.to_ascii_lowercase()) { return Err(sem(format!("invalid/dup RANGE '{}'", r.name))); } if !self.placement_for(r.partition_id).is_some_and(|p| p.state != PartitionState::Retired) { return Err(sem(format!("missing active placement for RANGE partition '{}'", r.name))); } } } } Ok(()) };
        pub fn is_colocated_with(o: &Self) -> bool => self.placements.len() == o.placements.len() && self.placements.iter().zip(&o.placements).all(|(a, b)| a.partition_id == b.partition_id && a.cell_id == b.cell_id) && match (&self.strategy, &o.strategy) { (PartitionStrategy::Hash { algo: a1, num_partitions: n1, .. }, PartitionStrategy::Hash { algo: a2, num_partitions: n2, .. }) => a1 == a2 && n1 == n2, (PartitionStrategy::Key { num_partitions: n1, .. }, PartitionStrategy::Key { num_partitions: n2, .. }) => n1 == n2, (PartitionStrategy::Range { ranges: r1, .. }, PartitionStrategy::Range { ranges: r2, .. }) => r1.len() == r2.len() && r1.iter().zip(r2).all(|(x, y)| x.partition_id == y.partition_id && x.upper_bound == y.upper_bound), _ => false };
        pub fn route_row(schema: &TableSchema, row: &[Datum]) -> DbResult<u32> => { let cols = self.partition_columns(); let val = |pc: &str| -> DbResult<&Datum> { let ci = schema.column_index(pc).ok_or_else(|| DbError::ColumnNotFound(pc.into()))?; Ok(row.get(ci).unwrap_or(&Datum::Null)) }; if cols.len() == 1 { return self.route_values(std::slice::from_ref(val(cols[0])?)); } let vs: Vec<_> = cols.into_iter().map(|pc| val(pc).cloned()).collect::<DbResult<_>>()?; self.route_values(&vs) };
        pub fn show_partition_clause() -> String => {
            let esc = |s: &str| s.replace('`', "``");
            let esc_str = |s: &str| {
                let mut out = String::with_capacity(s.len());
                for ch in s.chars() {
                    match ch {
                        '\\' => out.push_str("\\\\"),
                        '\'' => out.push_str("\\'"),
                        '\n' => out.push_str("\\n"),
                        '\r' => out.push_str("\\r"),
                        '\0' => out.push_str("\\0"),
                        _ => out.push(ch),
                    }
                }
                out
            };
            let cols = |cs: &[String]| cs.iter().map(|c| format!("`{}`", esc(c))).collect::<Vec<_>>().join(", ");
            match &self.strategy {
                PartitionStrategy::Hash { columns, num_partitions: n, .. } => format!("PARTITION BY HASH ({}) PARTITIONS {n}", cols(columns)),
                PartitionStrategy::Key { columns, num_partitions: n } => format!("PARTITION BY KEY ({}) PARTITIONS {n}", cols(columns)),
                PartitionStrategy::Range { column, ranges } => {
                    let ds = ranges.iter().map(|r| {
                        let v = match &r.upper_bound {
                            Some(Datum::Int64(n)) => format!("({n})"),
                            Some(Datum::UInt64(n)) => format!("({n})"),
                            Some(Datum::Float64(f)) => format!("({f})"),
                            Some(Datum::Decimal(d)) => format!("({d})"),
                            Some(Datum::WideDecimal(d)) => format!("({d})"),
                            Some(Datum::Bool(b)) => format!("({})", i32::from(*b)),
                            Some(Datum::String(s) | Datum::Enum(_, s)) => format!("('{}')", esc_str(s)),
                            Some(Datum::Bytes(b)) => {
                                let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
                                format!("(X'{hex}')")
                            }
                            Some(d) => format!("('{}')", esc_str(&d.to_string_lossy().unwrap_or_default())),
                            None => "MAXVALUE".into(),
                        };
                        format!("PARTITION `{}` VALUES LESS THAN {v}", esc(&r.name))
                    }).collect::<Vec<_>>().join(", ");
                    format!("PARTITION BY RANGE (`{}`) ({ds})", esc(column))
                }
            }
        };
    }
    pub fn new_range_raw(
        column: String,
        defs: Vec<(String, Option<Datum>)>,
        cells: &[String],
    ) -> DbResult<Self> {
        if defs.is_empty() || defs.len() > 4096 || cells.is_empty() {
            return Err(sem("invalid RANGE partition count or cells"));
        }
        let (mut ranges, mut placements, mut seen, mut saw_max) = (
            Vec::with_capacity(defs.len()),
            Vec::with_capacity(defs.len()),
            BTreeSet::new(),
            false,
        );
        for (i, (name, ub)) in defs.into_iter().enumerate() {
            if name.trim().is_empty() || !seen.insert(name.to_ascii_lowercase()) || saw_max {
                return Err(sem(format!("invalid/dup RANGE '{name}'")));
            }
            match &ub {
                Some(b) if b.is_null() => return Err(sem(format!("bad RANGE bound on '{name}'"))),
                None => saw_max = true,
                _ => {}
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
        Ok(Self::init(
            PartitionStrategy::Range { column, ranges },
            placements,
        ))
    }
    pub fn new_range(
        column: String,
        defs: Vec<(String, Option<Datum>)>,
        cells: &[String],
    ) -> DbResult<Self> {
        let spec = Self::new_range_raw(column, defs, cells)?;
        if let PartitionStrategy::Range { ref ranges, .. } = spec.strategy {
            validate_range_order(ranges)?;
        }
        Ok(spec)
    }
    pub fn route_values(&self, vals: &[Datum]) -> DbResult<u32> {
        match &self.strategy {
            PartitionStrategy::Hash {
                columns,
                algo,
                num_partitions: n,
            } => {
                if *n == 0 || vals.len() != columns.len() {
                    return Err(sem("invalid HASH partition count or arity mismatch"));
                }
                if *algo == HashAlgo::ModInt
                    && vals.len() == 1
                    && let Some(v) = vals[0].as_i64()
                {
                    return Ok(v.rem_euclid(*n as i64) as u32);
                }
                hash_datums(vals, *n)
            }
            PartitionStrategy::Key {
                columns,
                num_partitions: n,
            } => {
                if *n == 0 || vals.len() != columns.len() {
                    return Err(sem("invalid KEY partition count or arity mismatch"));
                }
                hash_datums(vals, *n)
            }
            PartitionStrategy::Range { ranges, .. } => {
                let first = ranges.first().ok_or_else(|| sem("empty RANGE spec"))?;
                let v = vals.first().ok_or_else(|| sem("missing RANGE value"))?;
                if v.is_null() {
                    return Ok(first.partition_id);
                }
                let i = ranges.partition_point(|r| {
                    r.upper_bound
                        .as_ref()
                        .is_some_and(|u| cmp_partition_datum(u, v).is_le())
                });
                ranges
                    .get(i)
                    .map(|r| r.partition_id)
                    .ok_or_else(|| sem(format!("no RANGE partition covers {v:?}")))
            }
        }
    }
    pub fn prune_range(&self, lower: Bound<&Datum>, upper: Bound<&Datum>) -> Vec<u32> {
        let empty = match (lower, upper) {
            (Bound::Included(lo), Bound::Included(hi)) => cmp_partition_datum(lo, hi).is_gt(),
            (
                Bound::Included(lo) | Bound::Excluded(lo),
                Bound::Included(hi) | Bound::Excluded(hi),
            ) => cmp_partition_datum(lo, hi).is_ge(),
            _ => false,
        };
        if empty {
            return Vec::new();
        }
        match &self.strategy {
            PartitionStrategy::Hash { .. } | PartitionStrategy::Key { .. } => {
                if let (Bound::Included(lo), Bound::Included(hi)) = (lower, upper)
                    && cmp_partition_datum(lo, hi).is_eq()
                    && let Ok(pid) = self.route_values(std::slice::from_ref(lo))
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
                    let below = matches!(
                        (&r.upper_bound, lower),
                        (Some(ub), Bound::Included(l) | Bound::Excluded(l))
                            if cmp_partition_datum(ub, l).is_le()
                    );
                    let above = matches!((lo_p, upper), (Some(p), Bound::Included(h)) if cmp_partition_datum(p, h).is_gt())
                        || matches!((lo_p, upper), (Some(p), Bound::Excluded(h)) if cmp_partition_datum(p, h).is_ge());
                    if !below && !above {
                        out.push(r.partition_id);
                    }
                    lo_p = r.upper_bound.as_ref();
                }
                out
            }
        }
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
            || dst.trim().is_empty()
            || left.eq_ignore_ascii_case(&right)
        {
            return Err(sem("invalid SPLIT bound/names"));
        }
        let PartitionStrategy::Range { ref mut ranges, .. } = self.strategy else {
            return Err(DbError::Unsupported("SPLIT requires RANGE".into()));
        };
        if ranges.len() >= 4096 {
            return Err(sem("invalid RANGE partition count"));
        }
        let pos = ranges
            .iter()
            .position(|r| r.name.eq_ignore_ascii_case(target))
            .ok_or_else(|| sem(format!("partition '{target}' not found")))?;
        let dup = ranges.iter().enumerate().any(|(i, r)| {
            i != pos && (r.name.eq_ignore_ascii_case(&left) || r.name.eq_ignore_ascii_case(&right))
        });
        if dup {
            return Err(sem("child name collides"));
        }
        let lo_bad = pos > 0
            && ranges[pos - 1]
                .upper_bound
                .as_ref()
                .is_some_and(|p| cmp_partition_datum(&bound, p).is_le());
        let hi_bad = ranges[pos]
            .upper_bound
            .as_ref()
            .is_some_and(|u| cmp_partition_datum(&bound, u).is_ge());
        if lo_bad || hi_bad {
            return Err(sem("split point out of bounds"));
        }
        let lpid = ranges[pos].partition_id;
        let rpid = self
            .placements
            .iter()
            .map(|p| p.partition_id)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| sem("partition id overflow"))?;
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
            (pl.name, pl.state) = (left, PartitionState::Active);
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
}
