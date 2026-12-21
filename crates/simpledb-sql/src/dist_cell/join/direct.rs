//! Project and filter one page on a D replica after the caller has obtained
//! the native read barrier. The continuation is a physical row key, never a
//! commit timestamp. Validate its tenant/table and make it exclusive.
use super::*;
use simpledb_storage::{ScanOpts, VisitAction};

const MAX_SCANNED: usize = 131_072;
const PROJECTED_BYTES: u64 = 2 << 20;

struct Charge(CellBudget);
impl Drop for Charge {
    fn drop(&mut self) {
        self.0.release_mem(self.0.mem);
    }
}

fn physical_bound(tid: TenantId, table: TableId, end: &Bytes, logical: &[u8]) -> DbResult<Bytes> {
    if logical == [MVCC_SUBTAG_ROW + 1] {
        return Ok(end.clone());
    }
    let pk = logical
        .strip_prefix(&[MVCC_SUBTAG_ROW])
        .ok_or(DbError::WriterFenced)?;
    Ok(encode_row_key_from_pk_bytes(tid, table, pk))
}

impl CompiledJoinScan {
    pub async fn direct_page(
        &self,
        engine: &dyn Engine,
        schema: &Schema,
        tid: TenantId,
        ts: u64,
        after: Option<&Bytes>,
        budget: CellBudget,
    ) -> DbResult<(Vec<Row>, Option<Bytes>)> {
        if !engine.direct_cell_rows() {
            return Err(DbError::WriterFenced);
        }
        let table = schema.table_id;
        let prefix = encode_table_row_prefix(tid, table);
        let upper = prefix_end(&prefix).ok_or(DbError::WriterFenced)?;
        let (mut start, end) = match self.pk_range() {
            Some((lo, hi)) => (
                physical_bound(tid, table, &upper, lo)?,
                physical_bound(tid, table, &upper, hi)?,
            ),
            None => (prefix.clone(), upper),
        };
        if let Some(last) = after {
            if !last.starts_with(&prefix) || last < &start || last >= &end {
                return Err(DbError::WriterFenced);
            }
            let mut next = last.to_vec();
            next.push(0);
            start = next.into();
        }
        let mut charge = Charge(budget);
        charge.0.check_deadline()?;
        if start >= end {
            return Ok((Vec::new(), None));
        }
        let has_virt = schema
            .columns
            .iter()
            .any(|c| c.generated.as_ref().is_some_and(|g| !g.stored));
        let zps = if has_virt {
            Vec::new()
        } else {
            crate::vec_batch::raw_preds_to_zone_preds(self.raw_preds())
        };
        let needed = (!has_virt).then(|| self.needed_mask()).flatten();
        let opts = ScanOpts {
            bypass_cache: engine.approx_range_entries(&start, &end) >= 32_768,
            zone_preds: (!zps.is_empty()).then(|| std::sync::Arc::from(zps)),
            zonemap_blocks_skipped: None,
            unordered: false,
            col_mask: needed.map(std::sync::Arc::from),
        };
        let mut rows = Vec::with_capacity(512);
        let mut row_buf = Vec::with_capacity(schema.columns.len());
        let mut blobs = Vec::new();
        type PendingDirectBlob = (usize, Vec<u8>, Vec<Datum>, Vec<(usize, simpledb_common::codec::BlobRef)>);
        let mut pending_blobs: Vec<PendingDirectBlob> = Vec::new();
        let mut scanned = 0usize;
        let mut next = None;

        // Wave 5B.3/5B.4: Try direct PAX columnar page scan first (avoids full row reconstruction
        // and only decodes the single boundary key via `pax.user_key_at` when stopping a page!).
        let used_pax = if !has_virt {
            let mut pax_sel: Vec<u32> = Vec::with_capacity(256);
            let mut pax_fb: Vec<u32> = Vec::new();
            let mut pax_scratch: Vec<u8> = Vec::with_capacity(256);
            let raw_preds = self.raw_preds();
            engine
                .try_visit_pax_or_kv_opts(&start, &end, ts, &opts, None, &mut |item| match item {
                    simpledb_storage::PaxOrKv::Pax(pax, vis_rows) => {
                        for chunk in vis_rows.chunks(256) {
                            if chunk.is_empty() {
                                continue;
                            }
                            scanned += chunk.len();
                            charge.0.tick(scanned)?;
                            pax_sel.clear();
                            pax_fb.clear();
                            pax_sel.extend_from_slice(chunk);
                            if !raw_preds.is_empty() {
                                crate::cell_task::CompiledCellScan::filter_pax_preds(
                                    pax,
                                    raw_preds,
                                    &mut pax_sel,
                                    &mut pax_fb,
                                )?;
                            }
                            if pax_fb.len() > 1 {
                                pax_fb.sort_unstable();
                            }
                            // Preserve strict key order by merging `pax_sel` and `pax_fb` in ascending row index order.
                            let (mut si, mut fi) = (0usize, 0usize);
                            while si < pax_sel.len() || fi < pax_fb.len() {
                                let take_sel = fi >= pax_fb.len()
                                    || (si < pax_sel.len() && pax_sel[si] <= pax_fb[fi]);
                                if take_sel {
                                    let ri = pax_sel[si] as usize;
                                    si += 1;
                                    if pax.col_count() >= schema.columns.len() {
                                        row_buf.resize(schema.columns.len(), Datum::Null);
                                        let mut direct_ok = true;
                                        for ci in 0..schema.columns.len() {
                                            if needed.is_some_and(|m| !m[ci]) {
                                                continue;
                                            }
                                            if let Some(d) = crate::cell_task::CompiledCellScan::decode_pax_cell(pax, ci, ri) {
                                                row_buf[ci] = d;
                                            } else {
                                                direct_ok = false;
                                                break;
                                            }
                                        }
                                        if direct_ok {
                                            if let Some(projected) = self.project_out(&mut row_buf)? {
                                                charge.0.charge_row(&projected)?;
                                                rows.push(projected);
                                            }
                                            continue;
                                        }
                                    }
                                    pax.reconstruct_raw_row_into(ri, &mut pax_scratch)?;
                                    blobs.clear();
                                    simpledb_common::codec::decode_row_into_slice(
                                        &pax_scratch,
                                        schema.columns.len(),
                                        needed,
                                        &mut row_buf,
                                        &mut blobs,
                                    )?;
                                    row_buf.truncate(schema.columns.len());
                                    if !blobs.is_empty() {
                                        let uk = pax.user_key_at(ri)?;
                                        let epk = uk.get(15..).unwrap_or(&[]).to_vec();
                                        charge.0.charge_mem(approx_row_bytes(&row_buf) + epk.len() as u64 + 64)?;
                                        let slot = rows.len();
                                        rows.push(Vec::new());
                                        pending_blobs.push((slot, epk, row_buf.clone(), std::mem::take(&mut blobs)));
                                    } else if let Some(projected) = self.project_out(&mut row_buf)? {
                                        charge.0.charge_row(&projected)?;
                                        rows.push(projected);
                                    }
                                } else {
                                    let ri = pax_fb[fi] as usize;
                                    fi += 1;
                                    pax.reconstruct_raw_row_into(ri, &mut pax_scratch)?;
                                    if self.eval_raw(&pax_scratch)? {
                                        blobs.clear();
                                        simpledb_common::codec::decode_row_into_slice(
                                            &pax_scratch,
                                            schema.columns.len(),
                                            needed,
                                            &mut row_buf,
                                            &mut blobs,
                                        )?;
                                        row_buf.truncate(schema.columns.len());
                                        if !blobs.is_empty() {
                                            let uk = pax.user_key_at(ri)?;
                                            let epk = uk.get(15..).unwrap_or(&[]).to_vec();
                                            charge.0.charge_mem(approx_row_bytes(&row_buf) + epk.len() as u64 + 64)?;
                                            let slot = rows.len();
                                            rows.push(Vec::new());
                                            pending_blobs.push((slot, epk, row_buf.clone(), std::mem::take(&mut blobs)));
                                        } else if let Some(projected) = self.project_out(&mut row_buf)? {
                                            charge.0.charge_row(&projected)?;
                                            rows.push(projected);
                                        }
                                    }
                                }
                            }
                            if scanned >= MAX_SCANNED || charge.0.mem >= PROJECTED_BYTES {
                                let last_ri = *chunk.last().unwrap() as usize;
                                next = Some(Bytes::from(pax.user_key_at(last_ri)?));
                                return Ok(false);
                            }
                        }
                        Ok(true)
                    }
                    simpledb_storage::PaxOrKv::Kv(key, raw, _) => {
                        scanned += 1;
                        charge.0.tick(scanned)?;
                        if self.eval_raw(raw)? {
                            blobs.clear();
                            simpledb_common::codec::decode_row_into_slice(
                                raw,
                                schema.columns.len(),
                                needed,
                                &mut row_buf,
                                &mut blobs,
                            )?;
                            row_buf.truncate(schema.columns.len());
                            if !blobs.is_empty() {
                                let epk = key.get(15..).unwrap_or(&[]).to_vec();
                                charge.0.charge_mem(approx_row_bytes(&row_buf) + epk.len() as u64 + 64)?;
                                let slot = rows.len();
                                rows.push(Vec::new());
                                pending_blobs.push((slot, epk, row_buf.clone(), std::mem::take(&mut blobs)));
                            } else if let Some(projected) = self.project_out(&mut row_buf)? {
                                charge.0.charge_row(&projected)?;
                                rows.push(projected);
                            }
                        }
                        if scanned >= MAX_SCANNED || charge.0.mem >= PROJECTED_BYTES {
                            next = Some(Bytes::copy_from_slice(key));
                            Ok(false)
                        } else {
                            Ok(true)
                        }
                    }
                })
                .await?
        } else {
            false
        };

        if !used_pax {
            engine
                .visit_raw_puts_seek_opts(&start, &end, ts, &opts, &mut |key, raw, _| {
                    scanned += 1;
                    charge.0.tick(scanned)?;
                    if has_virt || self.eval_raw(raw)? {
                        blobs.clear();
                        simpledb_common::codec::decode_row_into_slice(
                            raw,
                            schema.columns.len(),
                            needed,
                            &mut row_buf,
                            &mut blobs,
                        )?;
                        row_buf.truncate(schema.columns.len());
                        if !blobs.is_empty() {
                            let epk = key.get(15..).unwrap_or(&[]).to_vec();
                            charge.0.charge_mem(approx_row_bytes(&row_buf) + epk.len() as u64 + 64)?;
                            let slot = rows.len();
                            rows.push(Vec::new());
                            pending_blobs.push((slot, epk, row_buf.clone(), std::mem::take(&mut blobs)));
                        } else {
                            if has_virt {
                                crate::row_io::populate_generated_columns(schema, &mut row_buf)?;
                            }
                            if let Some(projected) = self.project_out(&mut row_buf)? {
                                charge.0.charge_row(&projected)?;
                                rows.push(projected);
                            }
                        }
                    }
                    // A fully rejected page must still advance its cursor.
                    if scanned >= MAX_SCANNED || charge.0.mem >= PROJECTED_BYTES {
                        next = Some(Bytes::copy_from_slice(key));
                        Ok(VisitAction::Stop)
                    } else {
                        Ok(VisitAction::Continue)
                    }
                })
                .await?;
        }
        if !pending_blobs.is_empty() {
            let mut drop_slots = false;
            for (pbi, (slot, epk, mut rb, row_blobs)) in pending_blobs.into_iter().enumerate() {
                charge.0.tick(pbi)?;
                for (bi, br) in row_blobs {
                    let bk = simpledb_common::codec::encode_blob_key(tid, table, &epk, br.col_id);
                    rb[bi] = engine
                        .get_raw(&bk, ts)
                        .await?
                        .map_or(Datum::Null, |b| Datum::Jsonb(simpledb_common::jsonb::Jsonb::from_trusted_bytes(b)));
                }
                if has_virt {
                    crate::row_io::populate_generated_columns(schema, &mut rb)?;
                }
                if let Some(projected) = self.project_out(&mut rb)? {
                    charge.0.charge_row(&projected)?;
                    rows[slot] = projected;
                } else {
                    drop_slots = true;
                }
            }
            if drop_slots {
                rows.retain(|r| !r.is_empty());
            }
        }
        Ok((rows, next))
    }
}
