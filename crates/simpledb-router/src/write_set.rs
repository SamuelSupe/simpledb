//! Order is resolved while executing the statement; placement forms commit batches.
use crate::{busy_err, conflict_err, int_err};
use bytes::Bytes;
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::DbResult;
use simpledb_storage::{MutationKind, PercolatorMutation};
use std::collections::{BTreeMap, BTreeSet, HashMap};
type LogicalKey = (u32, Bytes);
type Target = (String, String, String);
pub(crate) type Batches = BTreeMap<Target, Vec<(u32, PercolatorMutation, u64)>>;
fns! {
    #[inline] fn fnv_mix(mut h: u64, s: &str, lower: bool) -> u64 {
        for b in s.bytes() { h = (h ^ if lower { b.to_ascii_lowercase() } else { b } as u64).wrapping_mul(0x100000001b3); }
        (h ^ 0x1fu64).wrapping_mul(0x100000001b3)
    }
    #[inline] fn target_hash(db: &str, tbl: &str, cid: &str) -> u64 { fnv_mix(fnv_mix(fnv_mix(0xcbf29ce484222325, db, true), tbl, true), cid, false) }
    fn mutation_bytes(m: &PercolatorMutation) -> usize { m.logical_key.len() + match &m.kind { MutationKind::Put(v) => v.len(), _ => 0 } }
}
structs! {
    #[derive(Debug, Clone)] struct Intent { target: Target, partition: u32, mutation: PercolatorMutation, conflict_ts: u64 }
    #[derive(Debug, Clone, Default)] pub struct WriteSet { entries: BTreeMap<LogicalKey, Intent>, by_target: HashMap<u64, BTreeSet<LogicalKey>>, undo: Vec<(LogicalKey, Option<Intent>)>, depth: usize, bytes: usize, stmt_ts: u64, stmt_key_ts: HashMap<LogicalKey, u64> }
    pub(crate) struct Statement<'a> { pub writes: &'a mut WriteSet, mark: usize, committed: bool }
}
impl Statement<'_> { fns! { pub fn accept(mut self) { self.committed = true; } } }
impl Drop for Statement<'_> {
    fns! { fn drop(&mut self) { self.writes.stmt_ts = 0; self.writes.stmt_key_ts.clear(); self.writes.depth = 1; self.writes.finish(self.mark, self.committed); } }
}
impl WriteSet {
    fns! {
        pub fn new() -> Self { Self::default() }
        pub(crate) fn is_empty(&self) -> bool { self.entries.is_empty() }
        pub(crate) fn writes_table(&self, table_id: u32) -> bool {
            self.entries.range((table_id, Bytes::new())..).next().is_some_and(|((id, _), _)| *id == table_id)
        }
        pub(crate) fn has_key(&self, table_id: u32, key: &Bytes) -> bool {
            self.entries.contains_key(&(table_id, key.clone()))
        }
        pub(crate) fn stmt_key_ts_for(&self, table_id: u32, key: &Bytes) -> Option<u64> {
            self.stmt_key_ts.get(&(table_id, key.clone())).copied()
        }
        pub(crate) fn add_stmt_key_ts(&mut self, table_id: u32, key: Bytes, ts: u64) {
            self.stmt_key_ts.entry((table_id, key)).and_modify(|v| *v = (*v).max(ts)).or_insert(ts);
        }
        pub fn checkpoint(&mut self) -> usize { self.depth += 1; self.undo.len() }
        pub(crate) fn first_cell(&self) -> Option<String> { self.entries.values().next().map(|i| i.target.2.clone()) }
        pub fn decision(&mut self, cell: &str, m: PercolatorMutation) -> DbResult<()> { self.put(0, (String::new(), String::new(), cell.into()), 0, m, 0) }
        pub(crate) fn statement_with_locks(&mut self, base_conflict_ts: u64, locked: &HashMap<(u32, Bytes), u64>) -> Statement<'_> {
            debug_assert_eq!(self.depth, 0); self.stmt_ts = base_conflict_ts; self.stmt_key_ts = locked.clone(); let mark = self.checkpoint();
            Statement { writes: self, mark, committed: false }
        }
        pub fn finish(&mut self, mark: usize, success: bool) {
            if !success {
                while self.undo.len() > mark {
                    let (key, old) = self.undo.pop().unwrap(); if let Some(cur) = self.entries.get(&key) {
                        self.bytes -= mutation_bytes(&cur.mutation); let h = target_hash(&cur.target.0, &cur.target.1, &cur.target.2);
                        if let Some(set) = self.by_target.get_mut(&h) { set.remove(&key); when!(set.is_empty() => { self.by_target.remove(&h); }); }
                    }
                    if let Some(old) = old {
                        self.bytes += mutation_bytes(&old.mutation);
                        self.by_target.entry(target_hash(&old.target.0, &old.target.1, &old.target.2)).or_default().insert(key.clone());
                        self.entries.insert(key, old);
                    } else { self.entries.remove(&key); }
                }
            }
            self.depth -= 1; when!(self.depth == 0 => self.undo.clear());
        }
        fn put(&mut self, id: u32, target: Target, partition: u32, m: PercolatorMutation, c_ts: u64) -> DbResult<()> {
            let key = (id, m.logical_key.clone()); let prev = self.entries.get(&key);
            if let Some(p) = prev { bail_if!(p.target != target, conflict_err("placement changed while staging")); }
            else { bail_if!(self.entries.len() >= 200_000, busy_err("distributed transaction mutation limit exceeded")); }
            let conflict_ts = prev.map_or(c_ts, |p| p.conflict_ts);
            let next = self.bytes - prev.map_or(0, |i| mutation_bytes(&i.mutation)) + mutation_bytes(&m);
            bail_if!(next > simpledb_server::internal_dist::MAX_DIST_RPC_BYTES as usize, busy_err("distributed write set exceeds 64 MiB"));
            self.bytes = next; let th = target_hash(&target.0, &target.1, &target.2);
            let old = self.entries.insert(key.clone(), Intent { target, partition, mutation: m, conflict_ts });
            when!(old.is_none() => { self.by_target.entry(th).or_default().insert(key.clone()); });
            when!(self.depth != 0 => self.undo.push((key, old))); Ok(())
        }
        pub fn stage(&mut self, meta: &GlobalTableMeta, cell: &str, pid: u32, muts: Vec<PercolatorMutation>) -> DbResult<()> {
            self.stage_with_override_ts(meta, cell, pid, muts, None)
        }
        pub(crate) fn stage_with_override_ts(
            &mut self, meta: &GlobalTableMeta, cell: &str, mut pid: u32, muts: Vec<PercolatorMutation>, override_ts: Option<u64>,
        ) -> DbResult<()> {
            let spec = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?;
            let target = (meta.db_name.clone(), meta.schema.name.clone(), cell.to_owned());
            let mut cur_row_lock_ts: Option<u64> = override_ts;
            for m in muts {
                let first_tag = m.logical_key.first().copied();
                if first_tag == Some(simpledb_common::codec::MVCC_SUBTAG_ROW) {
                    pid = simpledb_sql::dist_plan::partition_for_pk(&meta.schema, &m.logical_key[1..])?;
                    cur_row_lock_ts = override_ts.or_else(|| self.stmt_key_ts.get(&(meta.schema.table_id, m.logical_key.clone())).copied());
                }
                bail_if!(!spec.placement_for(pid).is_some_and(|p| p.cell_id == cell), conflict_err("mutation outside owning partition"));
                let direct_ts = override_ts.or_else(|| self.stmt_key_ts.get(&(meta.schema.table_id, m.logical_key.clone())).copied());
                let inherited_ts = if direct_ts.is_none() && first_tag == Some(simpledb_common::codec::MVCC_SUBTAG_INDEX) {
                    let is_unique_idx = m.logical_key.len() >= 5 && {
                        let iid = u32::from_be_bytes([m.logical_key[1], m.logical_key[2], m.logical_key[3], m.logical_key[4]]);
                        meta.schema.indexes.iter().any(|i| i.index_id == iid && i.is_unique)
                    };
                    if !is_unique_idx || matches!(m.kind, MutationKind::Delete) { cur_row_lock_ts } else { None }
                } else { None };
                let c_ts = direct_ts.or(inherited_ts).map_or(self.stmt_ts, |fts| fts.max(self.stmt_ts));
                self.put(meta.schema.table_id, target.clone(), pid, m, c_ts)?;
            }
            Ok(())
        }
        pub fn overlay(&self, db: &str, tbl: &str, cid: &str) -> Vec<PercolatorMutation> {
            let Some(keys) = self.by_target.get(&target_hash(db, tbl, cid)) else { return Vec::new() };
            keys.iter().filter_map(|k| self.entries.get(k)).filter(|i| i.target.0.eq_ignore_ascii_case(db) && i.target.1.eq_ignore_ascii_case(tbl) && i.target.2 == cid).map(|i| i.mutation.clone()).collect()
        }
        pub(crate) fn batches(self) -> Batches {
            let mut out = Batches::new();
            for i in self.entries.into_values() { out.entry(i.target).or_default().push((i.partition, i.mutation, i.conflict_ts)); }
            out
        }
    }
}
