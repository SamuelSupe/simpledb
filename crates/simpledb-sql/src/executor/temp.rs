//! Session-local writes use the same key encodings and duplicate expressions as persistent tables.
use super::*;
use crate::session::{TempUndo, inspect_temp_rows, with_temp_table_budgeted};
use sqlparser::ast::InsertAliases;

type Key = (usize, Bytes);

pub(super) fn require_persistent(db: &str, name: &str) -> Res<()> {
    ensure!(
        !crate::session::has_temp_table(db, name),
        unsup!("operation not supported on temporary table '{db}.{name}'")
    );
    Ok(())
}

#[derive(Default)]
pub(super) struct UniqueKeys(HashMap<Key, usize>);

fn keys(s: &Schema, row: &[D]) -> Res<Vec<Key>> {
    let mut out = vec![(0, encode_table_pk_suffix(s, row))];
    for (i, index) in s.indexes.iter().enumerate() {
        if index.is_unique {
            let (values, _) = crate::row_io::eval_idx(s, index, row)?;
            if !values.iter().any(D::is_null) {
                out.push((i + 1, encode_pk_suffix(&values)));
            }
        }
    }
    Ok(out)
}

fn duplicate(s: &Schema, index: usize) -> DbError {
    DbError::DuplicateKey(if index == 0 {
        "PRIMARY".into()
    } else {
        s.indexes[index - 1].name.clone()
    })
}

impl UniqueKeys {
    pub(super) fn from_rows(ctx: &Ctx<'_>, s: &Schema, rows: &[Row]) -> Res<Self> {
        let mut index = Self::default();
        for (i, row) in rows.iter().enumerate() {
            ctx.tick(i)?;
            index.add(s, row, i)?;
        }
        Ok(index)
    }

    // Check all keys before removing any. UPDATE IGNORE must leave the old
    // keys in place for later inputs if even one of the new keys conflicts.
    pub(super) fn update(&mut self, s: &Schema, pos: usize, old: &[D], new: &mut Row) -> Res<()> {
        populate_generated_columns(s, new)?;
        validate_row(s, new)?;
        let incoming = keys(s, new)?;
        if let Some(k) = incoming
            .iter()
            .find(|k| self.0.get(k).is_some_and(|&owner| owner != pos))
        {
            return Err(duplicate(s, k.0));
        }
        for k in keys(s, old)? {
            self.0.remove(&k);
        }
        for k in incoming {
            self.0.insert(k, pos);
        }
        Ok(())
    }

    pub(super) fn add(&mut self, s: &Schema, row: &Row, pos: usize) -> Res<()> {
        for key in keys(s, row)? {
            let index = key.0;
            if self.0.insert(key, pos).is_some() {
                return Err(duplicate(s, index));
            }
        }
        Ok(())
    }
}

pub(super) fn observe_id(s: &Schema, row: &[D], hi: &mut u64) {
    if let Some(i) = s.columns.iter().position(|c| c.auto_increment)
        && let Some(id) = row[i].as_decimal().and_then(|v| v.to_u64())
    {
        *hi = (*hi).max(id);
    }
}

pub(super) fn assign_id(s: &Schema, row: &mut [D], hi: &mut u64) -> Res<Option<u64>> {
    let Some(i) = s.columns.iter().position(|c| c.auto_increment) else {
        return Ok(None);
    };
    if !is_auto_inc_trigger(&row[i]) {
        observe_id(s, row, hi);
        return Ok(None);
    }
    let next = hi
        .checked_add(1)
        .ok_or_else(|| DbError::DataOutOfRange("AUTO_INCREMENT sequence exhausted".into()))?;
    row[i] = D::UInt64(next).cast_to(&s.columns[i].data_type)?;
    *hi = next;
    Ok(Some(next))
}

pub(super) enum Changes {
    Update(HashMap<usize, Row>),
    Delete(HashSet<usize>),
}

impl Changes {
    pub(super) fn apply(self, ctx: &Ctx<'_>, tx: &mut Tx, db: &str, name: &str) -> Res<u64> {
        let limit = ctx.tenant.quota.max_query_memory_bytes;
        with_temp_table_budgeted(Some(tx), db, name, limit, |s, store, mem| match self {
            Self::Update(updated) => {
                if updated.is_empty() {
                    return Ok(0);
                }
                let mut keys = UniqueKeys::default();
                let mut total = mem.cur_total();
                for (i, row) in store.iter().enumerate() {
                    ctx.tick(i)?;
                    let candidate = updated.get(&i);
                    if !ctx.dml_ignore {
                        keys.add(s, candidate.unwrap_or(row), i)?;
                    }
                    if let Some(new) = candidate {
                        observe_id(s, new, &mut mem.auto_inc_hi);
                        total = total - approx_row_bytes(row) + approx_row_bytes(new);
                    }
                }
                mem.set_total(total)?;
                let affected = updated.len();
                let mut changed = 0u64;
                let replaced = updated
                    .into_iter()
                    .map(|(i, row)| {
                        if store[i] != row { changed += 1; }
                        (i, std::mem::replace(&mut store[i], row))
                    })
                    .collect();
                mem.undo = Some(TempUndo::Write(store.len(), replaced));
                crate::session::record_rows_changed(changed);
                Ok(affected as u64)
            }
            Self::Delete(positions) => {
                if positions.is_empty() {
                    return Ok(0);
                }
                let mut keep = Vec::with_capacity(store.len() - positions.len());
                let mut removed = Vec::with_capacity(positions.len());
                for (i, row) in store.drain(..).enumerate() {
                    if positions.contains(&i) {
                        removed.push((i, row));
                    } else {
                        keep.push(row);
                    }
                }
                *store = keep;
                mem.undo = Some(TempUndo::Delete(store.len(), removed));
                Ok(positions.len() as u64)
            }
        })
        .ok_or_else(|| DbError::TableNotFound(name.into()))?
    }
}

pub(super) struct InsertPlan<'a> {
    pub targets: Vec<usize>,
    pub replace: bool,
    pub ignore: bool,
    pub returning: bool,
    pub on_dup: Option<&'a [Assignment]>,
    pub alias: Option<&'a InsertAliases>,
}

impl InsertPlan<'_> {
    pub async fn execute(
        self,
        ctx: &Ctx<'_>,
        tx: &mut Tx,
        db: &str,
        s: &Schema,
        rows: Vec<Row>,
        ctes: &CteMap,
    ) -> Res<DmlOut> {
        // SQL requests in a session are serialized. Stage changes by stable row position
        // so later inputs see earlier changes without holding a session lock across await.
        let (mut index, mut next, mut hi) = inspect_temp_rows(db, &s.name, tx, |store, hi| {
            Ok((UniqueKeys::from_rows(ctx, s, store)?, store.len(), hi))
        })?;
        let mut staged = BTreeMap::<usize, Row>::new();
        let mut deleted = HashSet::new();
        let mut provided = vec![false; s.columns.len()];
        for &i in &self.targets {
            provided[i] = true;
        }
        let auto = s.columns.iter().position(|c| c.auto_increment);
        let (mut ret, mut affected, mut first, mut last) = (Vec::new(), 0, None, None);
        for (n, input) in rows.into_iter().enumerate() {
            ctx.tick(n)?;
            let input_bytes = approx_row_bytes(&input);
            let (tl, rl) = (self.targets.len(), input.len());
            ensure!(
                tl == rl,
                sem_err!("column count ({tl}) != value count ({rl})")
            );
            let make_row = || -> Res<Row> {
                let mut row = vec![D::Null; s.columns.len()];
                for (&i, v) in self.targets.iter().zip(input) {
                    row[i] = cast_column_dml(&v, &s.columns[i])?;
                }
                for (i, col) in s.columns.iter().enumerate() {
                    if !provided[i] && col.generated.is_none() && !col.auto_increment {
                        row[i] = cast_column_dml(&default_column_value(col)?, col)?;
                    }
                }
                Ok(row)
            };
            let candidate = make_row().and_then(|mut row| {
                // Match persistent INSERT: resolve an existing secondary key
                // before allocating an ID, even if the sequence is exhausted.
                if self.on_dup.is_some() && auto.is_some_and(|i| is_auto_inc_trigger(&row[i])) {
                    let mut probe_row = row.clone();
                    if let Some(i) = auto { probe_row[i] = D::Null; }
                    populate_generated_columns_best_effort(s, &mut probe_row);
                    let probe: Vec<Key> = keys(s, &probe_row)?.into_iter().filter(|k| k.0 != 0).collect();
                    if probe.iter().any(|k| index.0.contains_key(k)) {
                        populate_generated_columns_best_effort(s, &mut row);
                        return Ok((row, None, probe));
                    }
                }
                let generated = assign_id(s, &mut row, &mut hi)?;
                populate_generated_columns(s, &mut row)?;
                let incoming = keys(s, &row)?;
                if self.on_dup.is_none() || !incoming.iter().any(|k| index.0.contains_key(k)) {
                    validate_insert_row(s, &row, &provided)?;
                }
                Ok((row, generated, incoming))
            });
            let (mut row, generated, incoming) = match candidate {
                Err(ref e) if self.ignore && ignorable_insert_error(e) => {
                    crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                    continue;
                }
                other => other?,
            };
            let conflicts: Vec<_> = incoming
                .iter()
                .filter_map(|k| index.0.get(k).map(|&pos| (k.0, pos)))
                .collect();
            let old_row = |pos: usize| -> Res<Row> {
                if let Some(old) = staged.get(&pos) {
                    return Ok(old.clone());
                }
                inspect_temp_rows(db, &s.name, tx, |store, _| Ok(store[pos].clone()))
            };
            let pos = if let Some(&(key, pos)) = conflicts.first()
                && !self.replace
            {
                let Some(assigns) = self.on_dup else {
                    if self.ignore {
                        crate::session::push_warning(simpledb_common::SqlWarning::warning(1062, duplicate(s, key).to_string()));
                        continue;
                    }
                    return Err(duplicate(s, key));
                };
                let old = old_row(pos)?;
                let update = RowMut(ctx, s)
                    .duplicate_row(tx, (&old, &row), &self.targets, assigns, self.alias, ctes)
                    .await
                    .and_then(|mut new| {
                        index.update(s, pos, &old, &mut new)?;
                        Ok(new)
                    });
                row = match update {
                    Err(ref e) if self.ignore && ignorable_insert_error(e) => {
                        crate::session::push_warning(simpledb_common::SqlWarning::warning(e.mysql_errno(), e.to_string()));
                        continue;
                    }
                    other => other?,
                };
                if row == old {
                    continue;
                }
                observe_id(s, &row, &mut hi);
                affected += 2;
                pos
            } else {
                // Distinct UNIQUE keys can each point at a different row. REPLACE
                // removes every conflicting row once, including earlier inputs.
                let victims: HashSet<_> = conflicts.into_iter().map(|(_, pos)| pos).collect();
                for &pos in &victims {
                    for k in keys(s, &old_row(pos)?)? {
                        index.0.remove(&k);
                    }
                }
                for pos in victims {
                    if staged.remove(&pos).is_none() {
                        deleted.insert(pos);
                    }
                    affected += 1;
                }
                first = first.or(generated);
                if generated.is_none()
                    && let Some(i) = auto
                    && let Some(v) = row[i]
                        .as_decimal()
                        .and_then(|v| v.to_u64())
                        .filter(|v| *v > 0)
                {
                    last = Some(v);
                }
                for k in incoming {
                    index.0.insert(k, next);
                }
                affected += 1;
                next += 1;
                next - 1
            };
            // Raw VALUES have already been charged. Account for defaults,
            // generated values and materialized updates before staging them.
            ctx.charge_mem(approx_row_bytes(&row).saturating_sub(input_bytes))?;
            if self.returning {
                ctx.charge_row(&row)?;
                ret.push(row.clone());
            }
            staged.insert(pos, row);
        }
        if !staged.is_empty() {
            let limit = ctx.tenant.quota.max_query_memory_bytes;
            with_temp_table_budgeted(Some(tx), db, &s.name, limit, |_, store, mem| {
                let len = store.len();
                let mut total = mem.cur_total();
                for &pos in &deleted {
                    total -= approx_row_bytes(&store[pos]);
                }
                for (&pos, row) in &staged {
                    if pos < len {
                        total -= approx_row_bytes(&store[pos]);
                    }
                    total += approx_row_bytes(row);
                }
                mem.set_total(total)?;
                mem.auto_inc_hi = hi;
                if deleted.is_empty() {
                    let mut replaced = Vec::new();
                    for (pos, row) in staged {
                        if pos < len {
                            replaced.push((pos, std::mem::replace(&mut store[pos], row)));
                        } else {
                            store.push(row);
                        }
                    }
                    mem.undo = Some(TempUndo::Write(len, replaced));
                } else {
                    let mut removed = Vec::with_capacity(deleted.len());
                    let mut keep = Vec::with_capacity(len - deleted.len() + staged.len());
                    for (i, row) in store.drain(..).enumerate() {
                        if deleted.contains(&i) {
                            removed.push((i, row));
                        } else {
                            keep.push(row);
                        }
                    }
                    mem.undo = Some(TempUndo::Delete(keep.len(), removed));
                    keep.extend(staged.into_values());
                    *store = keep;
                }
                Ok(())
            })
            .ok_or_else(|| DbError::TableNotFound(s.name.clone()))??;
        }
        Ok((ret, affected, first.or(last)))
    }
}
