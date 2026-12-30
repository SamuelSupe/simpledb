//! Table & index access-path scanning, covering index decoding, and key-range bounds.
use super::*;

pub(super) type CovMap = (Vec<OptU>, Vec<OptU>);
fns! {
    pub(super) fn is_covering_lossless_col(col: &Col) -> bool {
        !col.generated.as_ref().is_some_and(|g| !g.stored) && match &col.data_type {
                Dt::TinyInt | Dt::SmallInt | Dt::MediumInt | Dt::Int | Dt::BigInt
                | Dt::UnsignedBigInt | Dt::Boolean | Dt::Date | Dt::DateTime
                | Dt::Timestamp | Dt::TimestampFsp(_) => true, Dt::Varchar(_) | Dt::Text => !col.collation.normalizes_keys(), _ => false,
            }
    }
    pub(super) fn covering_map(s: &Schema, idx: &Idx, nd: ColSet<'_>, flt: Option<&E>) -> Option<CovMap> {
        ret_if!(!matches!(idx.kind, Ik::BTree) || idx.has_prefix() || idx.has_desc() => None);
        let all_vis = || { s.columns.iter().filter(|c| !(s.has_implicit_rowid && c.name == "_rowid")).map(|c| c.col_id) };
        let mut req: HashSet<u16> = nd.cloned().unwrap_or_else(|| all_vis().collect());
        if let Some(f) = flt { match collect_referenced_col_ids(s, &[f], false) { Some(ids) => req.extend(ids), None => req.extend(all_vis()) } }
        let (mut cov, orig_ok) = (HashSet::new(), !idx.is_unique && idx.columns.len() > 1);
        let mut map_cols = |cols: &[String], is_idx: bool| -> Option<Vec<OptU>> {
            cols.iter().map(|cn| {
                    let ci = s.column_index(cn)?; let col = &s.columns[ci];
                    let orig = is_idx && orig_ok && col.collation == Coll::MysqlBin && matches!(col.data_type, Dt::Varchar(_) | Dt::Text)
                        && !col.generated.as_ref().is_some_and(|g| !g.stored);
                    let take = req.contains(&col.col_id) && (is_idx || !cov.contains(&ci)) && (is_covering_lossless_col(col) || orig);
                    Some(take.then(|| { cov.insert(ci); ci }))
                }).collect()
        }; let idx_to_col = map_cols(&idx.columns, true)?;
        // PERF-23: cover PK-less tables by decoding `_rowid` directly from the index key PK suffix.
        let pk_to_col = map_cols(&s.primary_key, false)?;
        req.iter().all(|&cid| { s.columns.iter().position(|c| c.col_id == cid).is_some_and(|i| cov.contains(&i)) }).then_some((idx_to_col, pk_to_col))
    }
    pub(super) fn decode_cov_row(s: &Schema, idx: &Idx, pl: usize, kv: (&[u8], &[u8]), m: &CovMap) -> Res<Row> {
        let ((k, v), (i2c, p2c), mut row) = (kv, m, vec![D::Null; s.columns.len()]);
        fn fill<'a>(row: &mut [D], mut src: &'a [u8], slots: &[OptU]) -> Res<&'a [u8]> {
            for &slot in slots { let (d, next) = decode_datum_memcomparable(src)?; src = next; if let Some(ci) = slot { row[ci] = d; } }
            Ok(src)
        }
        let rem = fill(&mut row, k.get(pl..).ok_or_else(|| DbError::Corruption("short index key".into()))?, i2c)?;
        if !idx.is_unique && idx.columns.len() > 1 {
            let mut orig = v; while !orig.is_empty() {
                let err = || DbError::Corruption("short composite index payload".into());
                let (slot, bytes) = orig.split_first_chunk::<4>().ok_or_else(err)?; let ci = i2c.get(u32::from_be_bytes(*slot) as usize)
                    .ok_or_else(|| DbError::Corruption("invalid composite index slot".into()))?;
                let (val, next) = decode_datum_memcomparable(bytes)?; if let Some(ci) = ci { row[*ci] = val; }
                orig = next;
            }
        }
        if p2c.iter().any(Option::is_some) { fill(&mut row, if idx.is_unique { v } else { rem }, p2c)?; }
        Ok(row)
    }
    pub(crate) fn btree_epk(idx: &Idx, pfx_len: usize, nc: usize, k: &Bytes, v: &Bytes) -> Option<Bytes> {
        ret_if!(idx.is_unique => Some(v.clone())); let mut rem = k.get(pfx_len..)?;
        for i in 0..nc {
            rem = if idx.is_col_desc(i) { simpledb_common::codec::decode_datum_memcomparable_desc(rem).ok()?.1 }
            else { decode_datum_memcomparable(rem).ok()?.1 };
        }
        Some(k.slice(k.len() - rem.len()..))
    }
    pub(super) fn access_path_satisfies_order_dirs(schema: &Schema, ap: &Ap, order_cols: &[(usize, bool)]) -> Option<bool> {
        let pk_ok = !schema.has_implicit_rowid && !schema.primary_key.is_empty();
        let (key_cols, key_descs, eq_len): (Vec<usize>, Vec<bool>, usize) = match ap {
            Ap::PkPointGet { .. } => return Some(false),
            Ap::TableScan if pk_ok => { let pk = schema.pk_col_indices(); let d = vec![false; pk.len()]; (pk, d, 0) }
            Ap::PkRangeScan { eq_prefix, .. } if pk_ok => { let pk = schema.pk_col_indices(); let d = vec![false; pk.len()]; (pk, d, eq_prefix.len()) }
            Ap::IndexScan { index, eq_prefix, .. } if matches!(index.kind, Ik::BTree) && !index.has_prefix() => {
                let mut kc: Vec<_> = index.columns.iter().filter_map(|c| schema.column_index(c)).collect();
                ret_if!(kc.len() != index.columns.len() => None);
                let mut kd: Vec<bool> = (0..index.columns.len()).map(|i| index.is_col_desc(i)).collect();
                if !index.is_unique && !schema.has_implicit_rowid {
                    for pk_i in schema.pk_col_indices() { if !kc.contains(&pk_i) { kc.push(pk_i); kd.push(false); } }
                }
                (kc, kd, eq_prefix.len())
            }
            _ => return None,
        };
        let pinned_end = eq_len.min(key_cols.len());
        let (pinned, mut cursor) = (&key_cols[..pinned_end], pinned_end);
        let mut chosen_rev: Option<bool> = None;
        for &(oc, want_desc) in order_cols {
            cont_if!(pinned.contains(&oc));
            ret_if!(key_cols.get(cursor) != Some(&oc) => None);
            let need_rev = key_descs[cursor] ^ want_desc;
            if let Some(prev) = chosen_rev { ret_if!(prev != need_rev => None); } else { chosen_rev = Some(need_rev); }
            cursor += 1;
        }
        Some(chosen_rev.unwrap_or(false))
    }
}
pub(super) type OrdIn<'a> = (Option<&'a [Obe]>, &'a StrSet, bool);
fns! {
    pub(super) fn ordered_ap(s: &Schema, sc: &Scope, base: Ap, ord_in: OrdIn<'_>) -> (Ap, bool, bool) {
        ordered_ap_with_hints(s, sc, base, ord_in, None)
    }
    pub(super) fn ordered_ap_with_hints(
        s: &Schema, sc: &Scope, base: Ap, (oe, sh, has_lim): OrdIn<'_>, hints: Option<&crate::planner::IndexHintFilter>,
    ) -> (Ap, bool, bool) {
        let Some(oe) = oe.filter(|oe| !oe.is_empty()) else { return (base, false, false); };
        let Some(order_cols) = oe.iter().map(|o| {
                let want_desc = matches!(o.options.sort, Some(OrderBySort::Desc));
                let asc = !want_desc;
                ret_if!(matches!(&o.expr, E::Identifier(id) if sh.contains(&lc(&id.value))) => None); let ci = try_resolve_col(&o.expr, sc)?;
                let col = s.columns.get(ci)?; (!(matches!(col.data_type, Dt::Json)
                    || explicit_collation_conflicts(&o.expr, col.collation)
                    || (col.nullable && o.options.nulls_first.unwrap_or(asc) != asc))).then_some((ci, want_desc))
            }).collect::<Option<Vec<_>>>() else { return (base, false, false); };
        if let Some(reverse) = access_path_satisfies_order_dirs(s, &base, &order_cols) { return (base, reverse, true); }
        if has_lim && matches!(base, Ap::TableScan) {
            for idx in s.indexes.iter().filter(|i| {
                i.state == Is::Ready
                    && i.visible
                    && hints.is_none_or(|h| h.allows_index(&i.name))
                    && matches!(i.kind, Ik::BTree)
                    && !i.has_prefix()
                    && unique_btree_null_complete(s, i, 0)
            }) {
                let cand = Ap::IndexScan { index: idx.clone(), eq_prefix: Vec::new(), low: Rb::Unbounded, high: Rb::Unbounded };
                if let Some(reverse) = access_path_satisfies_order_dirs(s, &cand, &order_cols) { return (cand, reverse, true); }
            }
        }
        (base, false, false)
    }
    pub(super) fn parse_col_meta_data_type(s: &str) -> Option<Dt> {
        let u = s.trim().to_ascii_uppercase();
        if u.is_empty() || u == "ANY" {
            return None;
        }
        let unsigned = u.contains("UNSIGNED");
        let (base, args) = match u.find('(') {
            Some(o) => {
                let close = u[o + 1..].find(')').map(|c| o + 1 + c).unwrap_or(u.len());
                (u[..o].trim(), Some(u[o + 1..close].trim()))
            }
            None => (u.split_whitespace().next().unwrap_or(""), None),
        };
        let parse_u32 = || args.and_then(|a| a.split(',').next()?.trim().parse::<u32>().ok());
        let parse_u8 = || args.and_then(|a| a.split(',').next()?.trim().parse::<u8>().ok());
        match base {
            "BOOL" | "BOOLEAN" => Some(Dt::Boolean),
            "TINYINT" => Some(if unsigned { Dt::UnsignedTinyInt } else { Dt::TinyInt }),
            "SMALLINT" => Some(if unsigned { Dt::UnsignedSmallInt } else { Dt::SmallInt }),
            "MEDIUMINT" => Some(if unsigned { Dt::UnsignedMediumInt } else { Dt::MediumInt }),
            "INT" | "INTEGER" => Some(if unsigned { Dt::UnsignedInt } else { Dt::Int }),
            "BIGINT" => Some(if unsigned { Dt::UnsignedBigInt } else { Dt::BigInt }),
            "FLOAT" => Some(Dt::Float),
            "DOUBLE" | "REAL" => Some(Dt::Double),
            "DECIMAL" | "NUMERIC" | "DEC" => {
                let (p, sc) = args
                    .map(|a| {
                        let mut ps = a.split(',').map(|x| x.trim().parse::<u8>().ok());
                        (ps.next().flatten().unwrap_or(38), ps.next().flatten().unwrap_or(0))
                    })
                    .unwrap_or((38, 10));
                Some(Dt::Decimal { precision: p, scale: sc })
            }
            "DATE" => Some(Dt::Date),
            "DATETIME" => Some(match parse_u8().filter(|&f| f > 0) {
                Some(f) => Dt::DateTimeFsp(f.min(6)),
                None => Dt::DateTime,
            }),
            "TIMESTAMP" => Some(match parse_u8().filter(|&f| f > 0) {
                Some(f) => Dt::TimestampFsp(f.min(6)),
                None => Dt::Timestamp,
            }),
            "TIME" => Some(match parse_u8().filter(|&f| f > 0) {
                Some(f) => Dt::TimeFsp(f.min(6)),
                None => Dt::Time,
            }),
            "YEAR" => Some(Dt::Year),
            "BIT" => Some(Dt::Bit(parse_u8().unwrap_or(1).clamp(1, 64))),
            "BINARY" => Some(Dt::Binary(parse_u32().unwrap_or(1))),
            "VARBINARY" => Some(Dt::Varbinary(parse_u32().unwrap_or(255))),
            "BLOB" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" => Some(Dt::Blob),
            "JSON" => Some(Dt::Json),
            "ENUM" => Some(Dt::Enum(Vec::new())),
            "VARCHAR" | "CHAR" => Some(Dt::Varchar(parse_u32())),
            "TEXT" | "TINYTEXT" | "MEDIUMTEXT" | "LONGTEXT" => Some(Dt::Text),
            _ => None,
        }
    }
    pub(super) fn infer_datum_data_type(d: &D) -> Option<Dt> {
        match d {
            D::Null => None,
            D::Bool(_) => Some(Dt::Boolean),
            D::Int64(_) => Some(Dt::BigInt),
            D::UInt64(_) => Some(Dt::UnsignedBigInt),
            D::Float64(_) => Some(Dt::Double),
            D::Decimal(dec) => Some(Dt::Decimal { precision: 38, scale: dec.scale().min(30) as u8 }),
            D::WideDecimal(w) => {
                let sc = w.fractional_digit_count().clamp(0, 30) as u8;
                Some(Dt::Decimal { precision: 65, scale: sc })
            }
            D::Date(_) => Some(Dt::Date),
            D::Timestamp(_) => Some(Dt::DateTime),
            D::Time(_) => Some(Dt::Time),
            D::Bytes(_) => Some(Dt::Blob),
            D::Jsonb(_) => Some(Dt::Json),
            D::String(_) | D::Enum(_, _) => Some(Dt::Varchar(None)),
        }
    }
    pub(super) fn infer_col_types_from_meta(cols: &[ColumnMeta], rows: &[Row]) -> Vec<Dt> {
        cols.iter()
            .enumerate()
            .map(|(ci, cm)| {
                if let Some(dt) = parse_col_meta_data_type(&cm.data_type) {
                    return dt;
                }
                for r in rows {
                    if let Some(d) = r.get(ci)
                        && let Some(dt) = infer_datum_data_type(d)
                    {
                        return dt;
                    }
                }
                Dt::Varchar(None)
            })
            .collect()
    }
    pub(super) fn finish_sq_factor(mut q: QueryOut, al: Option<String>, ca: &[String]) -> FromOut {
        q.out.columns.iter_mut().zip(ca).for_each(|(c, ac)| c.name = ac.clone());
        let sc = scope_from_cols(al, &q.out.columns, &q.collations);
        let types = infer_col_types_from_meta(&q.out.columns, &q.out.rows);
        ((q.out.rows, sc, types), false, false)
    }
    pub(super) fn resolve_scan_ts(ctx: &Ctx<'_>, tx: OptTx<'_>, locking_or_dml: bool) -> Lsn {
        match tx { Some(t) if locking_or_dml => t.dml_scan_ts(ctx.engine), Some(t) => t.effective_read_ts(ctx.engine), None => ctx.snapshot_lsn }
    }
}
pub(crate) type KeyRangePlan<'a> = (Bytes, Vec<Kv>, Option<(&'a Idx, usize)>);
fns! {
    pub(crate) fn ap_key_ranges<'a>(ctx: &Ctx<'_>, schema: &Schema, ap: &'a Ap) -> Option<KeyRangePlan<'a>> {
        let rng = |p: &Bytes, ep: &[D], lo, hi| prefixed_range_bounds(p, ep, lo, hi);
        let nc = |i: &Idx| { matches!(i.kind, Ik::BTree).then_some(i.columns.len()).unwrap_or(1) };
        let ipfx = |i: &Idx| encode_index_prefix(ctx.tid(), schema.table_id, i.index_id); match ap {
            Ap::TableScan => { let p = ctx.row_pfx(schema.table_id); let e = pend(&p); Some((p.clone(), vec![(p, e)], None)) }
            Ap::PkRangeScan { eq_prefix, low, high } => { let p = ctx.row_pfx(schema.table_id); Some((p.clone(), vec![rng(&p, eq_prefix, low, high)], None)) }
            Ap::IndexScan { index, eq_prefix, low, high } => {
                let p = ipfx(index);
                // Prefix truncation is performed before collation normalization in planner.rs.
                Some((p.clone(), vec![prefixed_range_bounds_ordered(&p, eq_prefix, low, high, &index.col_desc)], Some((index, nc(index)))))
            }
            Ap::IndexMultiPointScan { index, prefix_list } => {
                let (p, u) = (ipfx(index), &Rb::Unbounded);
                let rs = prefix_list.iter().map(|ep| {
                    prefixed_range_bounds_ordered(&p, ep, u, u, &index.col_desc)
                }).collect();
                Some((p, rs, Some((index, nc(index)))))
            }
            _ => None,
        }
    }
}
items! {
    pub(super) type ScanSpec<'a> = (Option<&'a RowLock>, ColSet<'a>, &'a Scope, Option<&'a E>, OptU);
    pub(super) type LockKv<'a> = (&'a Bytes, &'a [u8], &'a Bytes, &'a RowLock, Option<&'a [bool]>, Lsn);
    pub(super) type RangeIn<'a> = (&'a Bytes, Vec<Kv>, Option<(&'a Idx, usize)>, bool);
    #[derive(Clone, Copy)]
    pub(super) struct ScanCtx<'a>(&'a Ctx<'a>, &'a Schema, Option<&'a RowLock>, ColSet<'a>, &'a Scope, Option<&'a E>, OptU);
}
impl<'a> ScanCtx<'a> {
    fns! {
        pub(super) fn new(ctx: &'a Ctx<'a>, s: &'a Schema, (lm, nd, sc, flt, lim): ScanSpec<'a>) -> Self {
            Self(ctx, s, lm, nd, sc, flt.filter(|f| !expr_has_subquery(f)), lim)
        }
        fn push(self, rows: &mut Vec<Row>, r: Row) -> Res<bool> { self.0.charge_row(&r)?; rows.push(r); Ok(self.6.is_some_and(|l| rows.len() >= l)) }
    }
    afns! {
        async fn lock_verify(self, t: &mut Tx, kv: LockKv<'_>) -> Res<Option<Row>> {
            let (rk, epk, cv, rl, mask, ts) = kv; if let Some(we) = self.5 {
                let d = (self.1, epk, cv, mask); let pre = self.0.dec_mask(Some(&*t), d, BlobReadMode::At(ts)).await?;
                ret_if!(!eval_predicate(we, &pre, self.4)?);
            }
            let (lv_opt, vts, newly) = match rl.wait {
                LockWait::Wait => self.0.lock_get_prov_ts(t, rk.clone(), rl.mode).await?,
                LockWait::NoWait => match self.0.try_lock_get_prov_ts(t, rk.clone(), rl.mode).await? {
                    Some(v) => v,
                    None => return Err(DbError::LockNoWait),
                },
                LockWait::SkipLocked => match self.0.try_lock_get_prov_ts(t, rk.clone(), rl.mode).await? {
                    Some(v) => v,
                    None => return Ok(None),
                },
            };
            if let Some(lv) = lv_opt {
                let r = self.0.dec_mask(Some(&*t), (self.1, epk, &lv, mask), true).await?;
                if self.5.map_or(Ok(true), |we| eval_predicate(we, &r, self.4))? {
                    t.record_explicit_lock(rk.clone(), rl.mode, vts);
                    return Ok(Some(r));
                }
            }
            if newly { t.unlock_provisional_async(self.0.lock_mgr, rk).await; }
            Ok(None)
        }
        pub(super) async fn key_ranges(self, mut tx: OptMutTx<'_>, r: RangeIn<'_>) -> Res<Vec<Row>> {
            let ((pfx, ranges, sec, rev), (cx, s, cur)) = (r, (self.0, self.1, self.2.is_some()));
            let (max_s, ts) = (cx.max_scan(), resolve_scan_ts(cx, tx.as_deref(), cur));
            let (fp, mask) = (self.5.and_then(|w| CompiledPred::try_compile(w, self.4)), col_mask(s, self.3));
            let cov = sec.and_then(|(idx, _)| covering_map(s, idx, self.3, self.5));
            let (mut rows, mut scanned, pl) = (Vec::new(), 0usize, pfx.len()); for (mut lo, mut hi) in ranges {
                let mut page = if cur { 1024 } else { self.6.map_or(1024, |n| n.clamp(1, 256)) }; loop {
                    let cap = page.min(max_s.saturating_sub(scanned).saturating_add(1));
                    let kvs = cx.scan_ord(tx.as_deref(), (&lo, &hi), ts, (Some(cap), rev)).await?;
                    // PERF-6c: Batch non-covering secondary-index base-row fetches via `multi_get` when read-only/auto-commit.
                    if let Some((idx, nc)) = sec && cov.is_none() && tx.is_none() && kvs.len() > 1 {
                        let epks: Vec<Option<Bytes>> = kvs.iter().map(|(k, v)| btree_epk(idx, pl, nc, k, v)).collect();
                        let rks: Vec<Bytes> = epks.iter().flatten().map(|epk| cx.row_key(s.table_id, epk)).collect();
                        let mut vals = cx.scoped.multi_get(&rks, cx.snapshot_lsn).await?.into_iter();
                        for epk_opt in epks {
                            scanned += 1; cx.check_scan(scanned, max_s)?;
                            if let Some(epk) = epk_opt && let Some(Some(rv)) = vals.next() {
                                let r = cx.dec_mask(None, (s, &epk, &rv, mask.as_deref()), false).await?;
                                if eval_opt_pred(fp.as_ref(), self.5, &r, self.4)? { ret_if!(self.push(&mut rows, r)? => Ok(rows)); }
                            }
                        }
                    } else {
                        for (k, v) in &kvs {
                            scanned += 1; cx.check_scan(scanned, max_s)?; let r_opt = if let Some((idx, nc)) = sec {
                                if let Some(cmap) = cov.as_ref() {
                                    Some(decode_cov_row(s, idx, pl, (k, v), cmap)?)
                                } else if let Some(epk) = btree_epk(idx, pl, nc, k, v) && let Some(rv) = cx
                                        .get_snap(tx.as_deref(), &cx.row_key(s.table_id, &epk)).await? {
                                    Some(cx.dec_mask(tx.as_deref(), (s, &epk, &rv, mask.as_deref()), false).await?)
                                } else { None }
                            } else if let (Some(lm), Some(t)) = (self.2, tx.as_deref_mut()) {
                                self.lock_verify(t, (k, &k[pl..], v, lm, mask.as_deref(), ts)).await?
                            } else { let d = (s, &k[pl..], v, mask.as_deref()); Some(cx.dec_mask(tx.as_deref(), d, BlobReadMode::At(ts)).await?) };
                            if let Some(r) = r_opt && (cur || eval_opt_pred(fp.as_ref(), self.5, &r, self.4)?)
                            { ret_if!(self.push(&mut rows, r)? => Ok(rows)); }
                        }
                    }
                    brk_if!(kvs.len() < cap); let last = &kvs.last().unwrap().0;
                    if rev { hi = last.clone(); } else { let mut next = last.to_vec(); next.push(0); lo = Bytes::from(next); }
                    page = page.saturating_mul(4).clamp(16, 1024);
                }
            }
            Ok(rows)
        }
        pub(super) async fn by_ap(self, mut tx: OptMutTx<'_>, ap: &Ap, reverse: bool) -> Res<Vec<Row>> {
            ret_if!(self.6 == Some(0) => Ok(Vec::new())); ensure!(self.2.is_none() || tx.as_deref().is_some_and(|t| !t.read_only), DbError::ReadOnly);
            let (cx, s, cur, max_s) = (self.0, self.1, self.2.is_some(), self.0.max_scan());
            let rev = !matches!(ap, Ap::IndexMultiPointScan { .. }) && reverse;
            if let Some((pfx, ranges, sec)) = ap_key_ranges(cx, s, ap) && (sec.is_none() || !cur) {
                return self.key_ranges(tx, (&pfx, ranges, sec, rev)).await;
            }
            let ts = resolve_scan_ts(cx, tx.as_deref(), cur);
            let (fp, mask) = (self.5.and_then(|w| CompiledPred::try_compile(w, self.4)), col_mask(s, self.3)); let (pks, count_scan) = match ap {
                Ap::PkMultiPointGet { pk_vals_list } if !cur => (pk_vals_list.iter().map(|v| encode_pk_suffix(v)).collect::<Vec<_>>(), true),
                _ => (cx.scan_pks(tx.as_deref(), s, ap, (ts, self.5.is_none().then_some(self.6).flatten()), rev).await?, false),
            };
            let mut rows = Vec::with_capacity(self.6.unwrap_or(pks.len()).min(pks.len()));
            if !cur && tx.is_none() && pks.len() > 1 {
                let chunk_sz = if count_scan { 256.min(max_s.saturating_add(1)).max(1) } else { 256 };
                for (ci, chunk) in pks.chunks(chunk_sz).enumerate() {
                    let rks: Vec<Bytes> = chunk.iter().map(|epk| cx.row_key(s.table_id, epk)).collect();
                    let vals = cx.scoped.multi_get(&rks, cx.snapshot_lsn).await?;
                    for (j, (epk, rv_opt)) in chunk.iter().zip(vals).enumerate() {
                        let idx_i = ci * chunk_sz + j;
                        if count_scan { cx.check_scan(idx_i + 1, max_s)?; } else { cx.tick(idx_i)?; }
                        if let Some(rv) = rv_opt {
                            let r = cx.dec_mask(None, (s, epk, &rv, mask.as_deref()), false).await?;
                            if eval_opt_pred(fp.as_ref(), self.5, &r, self.4)? { ret_if!(self.push(&mut rows, r)? => Ok(rows)); }
                        }
                    }
                }
            } else {
                for (i, epk) in pks.into_iter().enumerate() {
                    if count_scan { cx.check_scan(i + 1, max_s)?; } else { cx.tick(i)?; }
                    let rk = cx.row_key(s.table_id, &epk); let r_opt = if let (Some(lm), Some(t)) = (self.2, tx.as_deref_mut()) {
                        match t.get_at(cx.scoped, &rk, ts).await? {
                            Some(cv) => { self.lock_verify(t, (&rk, &epk, &cv, lm, mask.as_deref(), ts)).await? }
                            None => None,
                        }
                    } else if let Some(rv) = cx.get_snap(tx.as_deref(), &rk).await? {
                        let r = cx.dec_mask(tx.as_deref(), (s, &epk, &rv, mask.as_deref()), false).await?;
                        eval_opt_pred(fp.as_ref(), self.5, &r, self.4)?.then_some(r)
                    } else { None }; if let Some(r) = r_opt { ret_if!(self.push(&mut rows, r)? => Ok(rows)); }
                }
            }
            Ok(rows)
        }
    }
}
impl<'a> ExecCtx<'a> {
    afns! {
        pub(super) async fn scan_pks(&self, t: OptTx<'_>, s: &Schema, a: &Ap, o: (Lsn, OptU), rev: bool) -> Res<Vec<Bytes>> {
            use InvertedPred as Ip;
            let ((ts, lim), tid, tbl, max_s) = (o, self.tid(), s.table_id, self.max_scan());
            if let Some((pfx, mut ranges, sec)) = ap_key_ranges(self, s, a) {
                if rev { ranges.reverse(); }
                let (mut pks, mut total, pl) = (Vec::new(), 0usize, pfx.len()); for (mut lo, mut hi) in ranges {
                    loop {
                        self.check_timeout()?; let cap = 1024usize.min(max_s.saturating_sub(total).saturating_add(1));
                        let kvs = self.scan_ord(t, (&lo, &hi), ts, (Some(cap), rev)).await?; total += kvs.len();
                        check_scan_limit(total, max_s)?; let last = (kvs.len() >= cap).then(|| kvs.last().unwrap().0.clone()); match sec {
                            Some((i, nc)) => pks.extend(kvs.into_iter().filter_map(|(k, v)| btree_epk(i, pl, nc, &k, &v))),
                            None => pks.extend(kvs.into_iter().map(|(k, _)| k.slice(pl..))),
                        }
                        let Some(lk) = last else { break }; if rev { hi = lk; } else { lo = Bytes::from([&lk[..], &[0u8]].concat()); }
                    }
                }
                return Ok(pks);
            }
            let inv_pk = |k: &Bytes| { extract_pk_from_inverted_key(k).ok().map(|pk| k.slice_ref(pk)) };
            let jrng = |p: &[u8], lo: &Rb<Jv>, hi: &Rb<Jv>| range_bounds(p, (lo, hi), |b, v| encode_canonical_json_val(v, b)); match a {
                Ap::PkPointGet { pk_vals } => Ok(vec![encode_pk_suffix(pk_vals)]), Ap::PkMultiPointGet { pk_vals_list } => {
                    check_scan_limit(pk_vals_list.len(), max_s)?; Ok(pk_vals_list.iter().map(|v| encode_pk_suffix(v)).collect())
                }
                Ap::MultiValuedIndexScan { index, low, high } => {
                    let (lo, hi) = jrng(&encode_inverted_path_prefix(tid, tbl, index.index_id, 0), low, high);
                    let kvs = self.scan_ord(t, (&lo, &hi), ts, (Some(max_s.saturating_add(1)), false)).await?; check_scan_limit(kvs.len(), max_s)?;
                    let set: BTreeSet<_> = kvs.into_iter().filter_map(|(k, _)| inv_pk(&k)).collect(); Ok(set.into_iter().collect())
                }
                Ap::InvertedIndexScan { index, preds } => {
                    let mut ordered: Vec<&Ip> = preds.iter().collect(); ordered.sort_by_key(|p| usize::from(!matches!(p, Ip::Eq { .. })));
                    let (mut cur, as_of, iid) = (None::<Vec<Bytes>>, self.catalog_as_of(), index.index_id); for pred in ordered {
                        let (path, also_wc) = match pred {
                            Ip::Eq { norm_path, also_array_wildcard, .. } | Ip::Range {
                                norm_path, also_array_wildcard,..
                            } => (norm_path, *also_array_wildcard),
                        }; let wc = also_wc.then(|| format!("{path}[*]"));
                        let mut pids = Vec::with_capacity(2); for p in std::iter::once(path.as_str()).chain(wc.as_deref()) {
                            pids.extend(self.catalog.lookup_path_id_at(tid, tbl, iid, p, t, as_of).await?);
                        }
                        ret_if!(pids.is_empty() => Ok(Vec::new())); let (mut multi, mut is_eq, mut ppks) = (pids.len() > 1, true, Vec::new());
                        for pid in pids {
                            let eq_s = |v: &Jv| { let p = encode_inverted_val_prefix(tid, tbl, iid, pid, v); let e = pend(&p); Ok((p, e, true)) };
                            let scans = crate::collated_ops::expand_inverted_pred_scans(
                                pred,
                                eq_s,
                                |low, nhi| { let (a, b) = jrng(&encode_inverted_path_prefix(tid, tbl, iid, pid), low, nhi); Ok(Some((a, b, false))) },
                            )?;
                            multi |= scans.len() > 1; for (lo, hi, eq_f) in scans {
                                is_eq &= eq_f;
                                // Item 5: push early_limit down for single exact pure-object Eq predicate.
                                let push_l = preds.len() == 1 && !multi && eq_f && !path.contains("[*]"); let cap = push_l.then_some(lim)
                                    .flatten().map_or(max_s.saturating_sub(ppks.len()).saturating_add(1), |l| { l.min(max_s.saturating_add(1)) });
                                let kvs = self.scan_ord(t, (&lo, &hi), ts, (Some(cap), false)).await?;
                                check_scan_limit(ppks.len() + kvs.len(), max_s)?; let ll = lo.len(); ppks.extend(kvs.into_iter().filter_map(|(k, _)| {
                                    (eq_f && k.len() >= ll).then(|| k.slice(ll..)).or_else(|| inv_pk(&k))
                                }));
                            }
                        }
                        if let Some(prev) = cur.as_mut() {
                            let set: HashSet<Bytes> = ppks.into_iter().collect(); prev.retain(|pk| set.contains(pk));
                        } else { if !is_eq || multi { ppks.sort(); ppks.dedup(); } cur = Some(ppks); }
                        ret_if!(cur.as_ref().is_some_and(Vec::is_empty) => Ok(Vec::new()));
                    }
                    Ok(cur.unwrap_or_default())
                }
                Ap::IndexMerge { branches } => {
                    let mut merged = BTreeSet::new();
                    for br in branches {
                        let sub_pks = Box::pin(self.scan_pks(t, s, br, (ts, None), false)).await?;
                        for pk in sub_pks {
                            merged.insert(pk);
                            check_scan_limit(merged.len(), max_s)?;
                        }
                    }
                    Ok(merged.into_iter().collect())
                }
                _ => unreachable!(),
            }
        }
    }
}
pub(super) fn prefixed_range_bounds(base: &[u8], eq: &[D], lo: &Rb<D>, hi: &Rb<D>) -> Kv {
    prefixed_range_bounds_ordered(base, eq, lo, hi, &[])
}
pub(super) fn prefixed_range_bounds_ordered(base: &[u8], eq: &[D], lo: &Rb<D>, hi: &Rb<D>, desc: &[bool]) -> Kv {
    let mut pfx = BytesMut::with_capacity(base.len() + eq.len() * 12); pfx.extend_from_slice(base);
    for (i, v) in eq.iter().enumerate() {
        if desc.get(i).copied().unwrap_or(false) { simpledb_common::codec::encode_datum_memcomparable_desc(v, &mut pfx); }
        else { encode_datum_memcomparable(v, &mut pfx); }
    }
    if desc.get(eq.len()).copied().unwrap_or(false) {
        range_bounds(&pfx, (hi, lo), |b, d| simpledb_common::codec::encode_datum_memcomparable_desc(d, b))
    } else {
        range_bounds(&pfx, (lo, hi), |b, d| encode_datum_memcomparable(d, b))
    }
}
items! {
    pub(super) fn range_bounds<T>(pfx: &[u8], (lo, hi): (&Rb<T>, &Rb<T>), f: impl Fn(&mut BytesMut, &T)) -> Kv {
        let enc_buf = |v: &T| { let mut b = BytesMut::from(pfx); f(&mut b, v); b };
        let end_or = |b: &BytesMut| prefix_end(b).unwrap_or_else(|| pend(pfx)); let start = match lo {
            Rb::Unbounded => Bytes::copy_from_slice(pfx), Rb::Included(v) => enc_buf(v).freeze(), Rb::Excluded(v) => end_or(&enc_buf(v)),
        }; let end = match hi { Rb::Unbounded => pend(pfx), Rb::Included(v) => end_or(&enc_buf(v)), Rb::Excluded(v) => enc_buf(v).freeze() };
        (start, end)
    }
}
