//! Percolator lock inspection, Async Commit secondary recovery, and orphan lock fencing.
use super::{
    DistributedRuntime, PRIMARY_V1, decode_secondary_v2, meta_target, orphan_target, sleep_ms,
};
use crate::{busy_err, cor_err, int_err};
use bytes::Bytes;
use futures::future::{join_all, try_join_all};
use simpledb_catalog::GlobalTableMeta;
use simpledb_common::{DbError, DbResult};
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, TableTarget};
use simpledb_storage::{SecondaryLockCheck, TxnStatusResult};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

impl DistributedRuntime {
    pub(crate) async fn resolve_decision_lock(
        &self,
        slug: &str,
        cid: &str,
        pk: &Bytes,
        start_ts: u64,
        force_rollback: bool,
        tmo: Option<Duration>,
    ) -> DbResult<()> {
        let tgt = TableTarget::new(slug, "", "");
        let req = DistRpcReq::CheckTxnStatus(tgt.clone(), pk.clone(), start_ts, 0, force_rollback);
        let resp = self.rpc_tmo(cid, &req, tmo).await?;
        if let DistRpcResp::TxnStatus(TxnStatusResult::Locked {
            ttl_remaining_ms: 0,
            min_commit_ts,
            use_async_commit: true,
            secondaries,
        }) = resp
        {
            self.resolve_async_secondaries(&tgt, cid, pk, start_ts, min_commit_ts, secondaries, None, tmo).await?;
        }
        Ok(())
    }

    pub(super) async fn resolve_commit_lock(
        &self,
        loc: (&str, &str, &str, &str),
        lk: (&str, u32, u64, u32),
        ctx: (u64, usize),
    ) -> bool {
        let ((slug, db, tbl, cid), (pk_hex, lpp, lts, ttl_rem_ms), (sts, attempt)) = (loc, lk, ctx);
        if let Some(meta) = self.catalog.get_cached(slug, db, tbl) {
            let _ = self.resolve_encountered_lock_ttl(&meta, pk_hex, lpp, lts, sts, ttl_rem_ms, Some(cid)).await;
            return true;
        }
        if db.is_empty() && tbl.is_empty() && let Ok(pk) = hex::decode(pk_hex) {
            let _ = self.resolve_decision_lock(slug, cid, &pk.into(), lts, ttl_rem_ms == 0, None).await;
            sleep_ms(2 << attempt.min(5)).await;
            return true;
        }
        false
    }

    pub(super) async fn inspect_locks(&self) -> DbResult<Option<u64>> {
        let (mut tables, mut refreshed) = (self.catalog.cached_tables(), false);
        let mut cells: HashSet<_> = self.all_cells().into_iter().map(|c| c.cell_id.clone()).collect();
        for t in &tables {
            if let Some(s) = &t.schema.partition {
                cells.extend(s.distinct_cell_ids());
            }
        }
        let all_cids: Vec<String> = cells.into_iter().collect();
        let tmo = Duration::from_secs(3);
        let reports = join_all(all_cids.iter().cloned().map(|cid| async move {
            let r = match self.rpc_cell_timeout(&cid, &DistRpcReq::InspectLocks, tmo).await {
                Ok(DistRpcResp::Locks(min, locks)) => Ok((min, locks)),
                Ok(_) => Err(int_err("expected lock inventory")),
                Err(e) => Err(e),
            };
            (cid, r)
        }))
        .await;
        let all_ok = reports.iter().all(|(_, r)| r.is_ok());
        let (mut oldest, mut first_err, mut refresh_err) = (None, None, None::<DbError>);
        let mut dead_cells: HashSet<String> = reports.iter().filter(|(_, r)| r.is_err()).map(|(c, _)| c.clone()).collect();
        let deadline = Instant::now() + Duration::from_secs(6);
        for (cid, res) in reports {
            let (min, locks) = match res {
                Ok(v) => v,
                Err(e) => {
                    first_err.get_or_insert(e);
                    continue;
                }
            };
            oldest = oldest.into_iter().chain(min).min();
            if Instant::now() >= deadline { continue; }
            for l in locks {
                if Instant::now() >= deadline || dead_cells.contains(&cid) { break; }
                let find_m = |ts: &[Arc<GlobalTableMeta>]| {
                    ts.iter()
                        .find(|m| {
                            m.physical_id() == l.table_id
                                && if !l.tenant_slug.is_empty() {
                                    m.tenant_slug.eq_ignore_ascii_case(&l.tenant_slug)
                                } else {
                                    m.tenant_id == l.tenant_id
                                }
                        })
                        .cloned()
                };
                let mut matched = (l.table_id != 0).then(|| find_m(&tables)).flatten();
                if l.table_id != 0 && matched.is_none() && !refreshed {
                    refreshed = true;
                    match self.catalog.refresh().await {
                        Ok(_) => {
                            tables = self.catalog.cached_tables();
                            matched = find_m(&tables);
                        }
                        Err(e) => {
                            first_err.get_or_insert(e.clone());
                            refresh_err = Some(e);
                        }
                    }
                }
                if l.table_id != 0 && matched.is_none() && refresh_err.is_some() { continue; }
                let slug = (!l.tenant_slug.is_empty())
                    .then_some(l.tenant_slug.as_str())
                    .or_else(|| tables.iter().find(|m| m.tenant_id == l.tenant_id).map(|m| m.tenant_slug.as_str()));
                if let Some(m) = matched {
                    let p_cid = l
                        .primary_key
                        .strip_prefix(PRIMARY_V1)
                        .and_then(|raw| bincode_decode_rpc::<(TableTarget, String, Bytes)>(raw).ok().map(|(_, c, _)| c))
                        .or_else(|| m.schema.partition.as_ref().and_then(|s| s.placement_for(l.primary_partition)).map(|p| p.cell_id.clone()));
                    if p_cid.as_deref().is_some_and(|c| dead_cells.contains(c)) { continue; }
                    if let Err(e) = self.resolve_lock_with_tmo(&m, &hex::encode(&l.primary_key), l.primary_partition, l.start_ts, 0, 0, Some(&cid), Some(tmo)).await {
                        if matches!(e, DbError::ServerBusy(_)) && let Some(c) = p_cid {
                            dead_cells.insert(c);
                        }
                        tracing::warn!(cell = %cid, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks resolve failed: {e}");
                    }
                } else if let Some(raw) = l.primary_key.strip_prefix(PRIMARY_V1)
                    && let Ok((ptgt, p_cid, p_key)) = bincode_decode_rpc::<(TableTarget, String, Bytes)>(raw)
                {
                    // RTR-P1-2 + Phase 2.4: Resolve orphaned expired PRIMARY_V1 locks (classic + cross-table async commit).
                    if dead_cells.contains(&p_cid) { continue; }
                    match self.rpc_cell_timeout(&p_cid, &DistRpcReq::CheckTxnStatus(ptgt.clone(), p_key.clone(), l.start_ts, 0, true), tmo).await {
                        Ok(DistRpcResp::TxnStatus(st @ (TxnStatusResult::Committed { .. } | TxnStatusResult::RolledBack))) => {
                            let cts = match st {
                                TxnStatusResult::Committed { commit_ts } => commit_ts,
                                _ => 0,
                            };
                            let rtgt = orphan_target(slug.unwrap_or(&ptgt.tenant), l.tenant_id, l.table_id);
                            if let Err(e) = self.rpc_cell_timeout(&cid, &DistRpcReq::ResolveLock(rtgt, l.start_ts, cts, vec![]), tmo).await {
                                if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(cid.clone()); }
                                tracing::warn!(cell = %cid, start_ts = l.start_ts, "inspect_locks resolve PRIMARY_V1 failed: {e}");
                            }
                        }
                        Ok(DistRpcResp::TxnStatus(TxnStatusResult::Locked {
                            ttl_remaining_ms: 0,
                            min_commit_ts,
                            use_async_commit: true,
                            secondaries,
                        })) => {
                            if let Err(e) = self.resolve_async_secondaries(&ptgt, &p_cid, &p_key, l.start_ts, min_commit_ts, secondaries, None, Some(tmo)).await {
                                tracing::warn!(cell = %p_cid, start_ts = l.start_ts, "inspect_locks async PRIMARY_V1 failed: {e}");
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(p_cid.clone()); }
                            tracing::warn!(cell = %p_cid, start_ts = l.start_ts, "inspect_locks check PRIMARY_V1 failed: {e}");
                        }
                    }
                } else if l.table_id != 0 {
                    let rtgt = orphan_target(slug.unwrap_or(""), l.tenant_id, l.table_id);
                    let (mut decision, mut active, mut check_err, mut all_nf, mut expired_p_cid) = (None, false, false, true, None);
                    for pc in &all_cids {
                        if Instant::now() >= deadline { check_err = true; break; }
                        if dead_cells.contains(pc) { check_err = true; continue; }
                        match self.rpc_cell_timeout(pc, &DistRpcReq::CheckTxnStatus(rtgt.clone(), l.primary_key.clone(), l.start_ts, 0, false), tmo).await {
                            Ok(DistRpcResp::TxnStatus(TxnStatusResult::Committed { commit_ts })) => { decision = Some(commit_ts); break; }
                            Ok(DistRpcResp::TxnStatus(TxnStatusResult::RolledBack)) => { decision = Some(0); break; }
                            Ok(DistRpcResp::TxnStatus(TxnStatusResult::Locked { ttl_remaining_ms, use_async_commit, min_commit_ts, secondaries })) => {
                                if ttl_remaining_ms > 0 {
                                    active = true;
                                } else if !use_async_commit {
                                    decision = Some(0);
                                    expired_p_cid = Some(pc.as_str());
                                } else {
                                    let (mut max_min, mut abort, mut sec_err) = (min_commit_ts, false, false);
                                    'probe: for (_, sk) in secondaries {
                                        if let Some((stgt, scid, skey)) = decode_secondary_v2(&sk) {
                                            if Instant::now() >= deadline || dead_cells.contains(&scid) { sec_err = true; continue; }
                                            match self.rpc_cell_timeout(&scid, &DistRpcReq::CheckSecondaries(stgt, l.start_ts, vec![skey]), tmo).await {
                                                Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AlreadyCommitted { commit_ts })) => {
                                                    decision = Some(commit_ts);
                                                    break 'probe;
                                                }
                                                Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AllLocked { max_min_commit_ts })) => {
                                                    max_min = max_min.max(max_min_commit_ts);
                                                }
                                                Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::Aborted)) => {
                                                    abort = true;
                                                    break 'probe;
                                                }
                                                Ok(_) => { sec_err = true; }
                                                Err(e) => {
                                                    if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(scid); }
                                                    sec_err = true;
                                                }
                                            }
                                            continue;
                                        }
                                        let (mut found, mut e_flag) = (false, false);
                                        for sc in &all_cids {
                                            if Instant::now() >= deadline || dead_cells.contains(sc) {
                                                sec_err = true;
                                                e_flag = true;
                                                continue;
                                            }
                                            match self.rpc_cell_timeout(sc, &DistRpcReq::CheckSecondaries(rtgt.clone(), l.start_ts, vec![sk.clone()]), tmo).await {
                                                Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AlreadyCommitted { commit_ts })) => {
                                                    decision = Some(commit_ts);
                                                    break 'probe;
                                                }
                                                Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::AllLocked { max_min_commit_ts })) => {
                                                    max_min = max_min.max(max_min_commit_ts);
                                                    found = true;
                                                }
                                                Ok(DistRpcResp::SecondaryCheck(SecondaryLockCheck::Aborted)) => {}
                                                Ok(_) => { sec_err = true; e_flag = true; }
                                                Err(e) => {
                                                    if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(sc.clone()); }
                                                    sec_err = true;
                                                    e_flag = true;
                                                }
                                            }
                                        }
                                        if !found && !e_flag { abort = true; break; }
                                    }
                                    if decision.is_some() {
                                        expired_p_cid = Some(pc.as_str());
                                    } else if sec_err {
                                        active = true;
                                    } else if abort {
                                        decision = Some(0);
                                        expired_p_cid = Some(pc.as_str());
                                    } else if let Err(e) = self.tso.try_advance_at_least(max_min).await {
                                        active = true;
                                        tracing::warn!(table_id = l.table_id, start_ts = l.start_ts, "inspect_locks TSO advance failed: {e}");
                                    } else {
                                        decision = Some(max_min);
                                        expired_p_cid = Some(pc.as_str());
                                    }
                                }
                                all_nf = false;
                                break;
                            }
                            Ok(DistRpcResp::TxnStatus(TxnStatusResult::LockNotFound)) => {}
                            Ok(_) => { check_err = true; }
                            Err(e) => {
                                if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(pc.clone()); }
                                tracing::warn!(cell = %pc, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks check orphan failed: {e}");
                                check_err = true;
                            }
                        }
                    }
                    if decision.is_none() && !active && !check_err && all_nf && all_ok && !all_cids.is_empty() && Instant::now() < deadline {
                        // Fence EVERY cell for an orphan lock before declaring RolledBack, since
                        // the dropped table's primary cell may not be `cid`.
                        let mut all_fenced_rb = true;
                        for fc in &all_cids {
                            if Instant::now() >= deadline || dead_cells.contains(fc) { all_fenced_rb = false; break; }
                            match self.rpc_cell_timeout(fc, &DistRpcReq::CheckTxnStatus(rtgt.clone(), l.primary_key.clone(), l.start_ts, 0, true), tmo).await {
                                Ok(DistRpcResp::TxnStatus(TxnStatusResult::Committed { commit_ts })) => {
                                    decision = Some(commit_ts);
                                    all_fenced_rb = false;
                                    break;
                                }
                                Ok(DistRpcResp::TxnStatus(TxnStatusResult::RolledBack)) => {}
                                Ok(_) => { all_fenced_rb = false; break; }
                                Err(e) => {
                                    if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(fc.clone()); }
                                    tracing::warn!(cell = %fc, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks rb orphan failed: {e}");
                                    all_fenced_rb = false;
                                    break;
                                }
                            }
                        }
                        if decision.is_none() && all_fenced_rb {
                            decision = Some(0);
                        }
                    }
                    if let Some(cts) = decision {
                        // An empty sweep can succeed after another resolver removed
                        // the lock. Only an explicit primary key can arbitrate the race.
                        if let Some(pc) = expired_p_cid {
                            let decide = DistRpcReq::ResolveLock(rtgt.clone(), l.start_ts, cts, vec![l.primary_key.clone()]);
                            if !matches!(self.rpc_cell_timeout(pc, &decide, tmo).await, Ok(DistRpcResp::Resolved(1))) {
                                continue;
                            }
                        }
                        let req = DistRpcReq::ResolveLock(rtgt, l.start_ts, cts, vec![]);
                        for rc in expired_p_cid.into_iter().chain(all_cids.iter().map(String::as_str).filter(|c| expired_p_cid != Some(*c))) {
                            if Instant::now() >= deadline || dead_cells.contains(rc) {
                                if cts == 0 && expired_p_cid == Some(rc) { break; }
                                continue;
                            }
                            if let Err(e) = self.rpc_cell_timeout(rc, &req, tmo).await {
                                if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(rc.to_string()); }
                                tracing::warn!(cell = %rc, table_id = l.table_id, start_ts = l.start_ts, "inspect_locks resolve orphan failed: {e}");
                                if cts == 0 && expired_p_cid == Some(rc) { break; }
                            }
                        }
                    }
                } else if l.table_id == 0
                    && let Some(slug) = slug
                    && let Err(e) = self.resolve_decision_lock(slug, &cid, &l.primary_key, l.start_ts, true, Some(tmo)).await
                {
                    if matches!(e, DbError::ServerBusy(_)) { dead_cells.insert(cid.clone()); }
                    tracing::warn!(cell = %cid, start_ts = l.start_ts, "inspect_locks check decision lock failed: {e}");
                }
            }
        }
        if let Some(e) = first_err { return Err(e); }
        Ok(oldest)
    }

    pub async fn resolve_encountered_lock(
        &self,
        meta: &GlobalTableMeta,
        pk_hex: &str,
        p_part: u32,
        lock_ts: u64,
        caller_ts: u64,
        enc_cid: Option<&str>,
    ) -> DbResult<()> {
        let ttl = if caller_ts == 0 { 0 } else { 1 };
        self.resolve_encountered_lock_ttl(meta, pk_hex, p_part, lock_ts, caller_ts, ttl, enc_cid).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn resolve_encountered_lock_ttl(
        &self,
        meta: &GlobalTableMeta,
        pk_hex: &str,
        p_part: u32,
        lock_ts: u64,
        caller_ts: u64,
        ttl_rem_ms: u32,
        enc_cid: Option<&str>,
    ) -> DbResult<()> {
        self.resolve_lock_with_tmo(meta, pk_hex, p_part, lock_ts, caller_ts, ttl_rem_ms, enc_cid, None).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn resolve_async_secondaries(
        &self,
        p_tgt: &TableTarget,
        p_cid: &str,
        p_key: &Bytes,
        lock_ts: u64,
        min_commit_ts: u64,
        secondaries: Vec<(u32, Bytes)>,
        fallback_meta: Option<&GlobalTableMeta>,
        tmo: Option<Duration>,
    ) -> DbResult<()> {
        let mut sec_groups: BTreeMap<(String, String, String), (TableTarget, Vec<Bytes>)> = BTreeMap::new();
        for (pid, raw_k) in secondaries {
            if let Some((stgt, scid, skey)) = decode_secondary_v2(&raw_k) {
                sec_groups
                    .entry((scid, stgt.db.clone(), stgt.table.clone()))
                    .or_insert_with(|| (stgt, Vec::new()))
                    .1
                    .push(skey);
            } else if let Some(meta) = fallback_meta
                && let Some(spec) = meta.schema.partition.as_ref()
                && let Some(pl) = spec.placement_for(pid)
            {
                let stgt = meta_target(meta);
                sec_groups
                    .entry((pl.cell_id.clone(), stgt.db.clone(), stgt.table.clone()))
                    .or_insert_with(|| (stgt, Vec::new()))
                    .1
                    .push(raw_k);
            } else {
                return Err(int_err("unknown async secondary target"));
            }
        }
        let checks = try_join_all(sec_groups.iter().map(|((scid, _, _), (stgt, ks))| {
            let (scid, req) = (scid.clone(), DistRpcReq::CheckSecondaries(stgt.clone(), lock_ts, ks.clone()));
            async move {
                match self.rpc_tmo(&scid, &req, tmo).await? {
                    DistRpcResp::SecondaryCheck(c) => Ok(c),
                    _ => Err(int_err("expected SecondaryCheck")),
                }
            }
        }))
        .await?;
        let (mut max_min, mut auth, mut abort) = (min_commit_ts, None, false);
        for c in checks {
            match c {
                SecondaryLockCheck::AllLocked { max_min_commit_ts } => max_min = max_min.max(max_min_commit_ts),
                SecondaryLockCheck::AlreadyCommitted { commit_ts } => auth = Some(commit_ts),
                SecondaryLockCheck::Aborted => { abort = true; break; }
            }
        }
        let eff_cts = if abort { 0 } else { auth.unwrap_or(max_min) };
        // RTR-P0-4: Advance TSO past recovered async-commit timestamp BEFORE committing.
        if eff_cts > 0 {
            self.tso.try_advance_at_least(eff_cts).await?;
        }
        let p_group_key = (p_cid.to_string(), p_tgt.db.clone(), p_tgt.table.clone());
        let mut p_keys = sec_groups.remove(&p_group_key).map_or_else(Vec::new, |(_, ks)| ks);
        if !p_keys.contains(p_key) {
            p_keys.push(p_key.clone());
        }
        let expected = p_keys.len();
        let decide = DistRpcReq::ResolveLock(p_tgt.clone(), lock_ts, eff_cts, p_keys);
        let DistRpcResp::Resolved(n) = self.rpc_tmo(p_cid, &decide, tmo).await? else {
            return Err(cor_err("missing primary lock result"));
        };
        bail_if!(n != expected, busy_err("incomplete primary lock resolution"));
        let resps = try_join_all(sec_groups.into_iter().map(|((scid, _, _), (stgt, ks))| async move {
            self.rpc_tmo(&scid, &DistRpcReq::ResolveLock(stgt, lock_ts, eff_cts, ks), tmo).await
        }))
        .await?;
        let total = n + resps.into_iter().map(|r| match r { DistRpcResp::Resolved(x) => x, _ => 0 }).sum::<usize>();
        self.locks_resolved_total.fetch_add(total as u64, Ordering::Relaxed);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn resolve_lock_with_tmo(
        &self,
        meta: &GlobalTableMeta,
        pk_hex: &str,
        p_part: u32,
        lock_ts: u64,
        caller_ts: u64,
        ttl_rem_ms: u32,
        enc_cid: Option<&str>,
        tmo: Option<Duration>,
    ) -> DbResult<()> {
        let pk = Bytes::from(hex::decode(pk_hex).map_err(cor_err)?);
        let spec = meta.schema.partition.as_ref().ok_or_else(|| int_err("missing partition spec"))?;
        let rb_miss = caller_ts == 0 || ttl_rem_ms == 0;
        if let Some(raw) = pk.strip_prefix(PRIMARY_V1) {
            let (tgt, cell, key): (TableTarget, String, Bytes) = bincode_decode_rpc(raw).map_err(cor_err)?;
            bail_if!(!tgt.tenant.eq_ignore_ascii_case(&meta.tenant_slug), cor_err("primary tenant mismatch"));
            // This is a secondary. Pushing a remote primary's timestamp cannot let this read
            // bypass the secondary, and may abort the winner between timestamp selection and primary commit.
            let chk = DistRpcReq::CheckTxnStatus(tgt.clone(), key.clone(), lock_ts, 0, rb_miss);
            let cts = match self.rpc_tmo(&cell, &chk, tmo).await? {
                DistRpcResp::TxnStatus(TxnStatusResult::Committed { commit_ts }) => commit_ts,
                DistRpcResp::TxnStatus(TxnStatusResult::RolledBack) => 0,
                DistRpcResp::TxnStatus(TxnStatusResult::Locked { ttl_remaining_ms, min_commit_ts, use_async_commit: true, secondaries }) => {
                    if ttl_remaining_ms > 0 {
                        sleep_ms(ttl_remaining_ms.min(8)).await;
                        return Ok(());
                    }
                    return self.resolve_async_secondaries(&tgt, &cell, &key, lock_ts, min_commit_ts, secondaries, None, tmo).await;
                }
                DistRpcResp::TxnStatus(TxnStatusResult::Locked { .. } | TxnStatusResult::LockNotFound) => {
                    sleep_ms(4).await;
                    return Ok(());
                }
                _ => return Err(busy_err("unknown primary decision")),
            };
            let clean_tgt = TableTarget::new(&meta.tenant_slug, &meta.db_name, &meta.schema.name);
            let req = DistRpcReq::ResolveLock(clean_tgt, lock_ts, cts, vec![]);
            for cid in enc_cid.map_or_else(|| spec.distinct_cell_ids(), |c| vec![c.into()]) {
                self.rpc_tmo(&cid, &req, tmo).await?;
            }
            self.locks_resolved_total.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        let p_cid = spec.placement_for(p_part).ok_or_else(|| int_err("unknown primary"))?.cell_id.clone();
        sleep_ms(2).await;
        // Phase F1: Strip mutable `stamp` so stale partition_epoch never stalls lock recovery,
        // and pass `caller = 0` when reading a remote Secondary Cell so readers never push
        // Primary's `min_commit_ts` above an in-flight classic 2PC commit_ts.
        let clean_tgt = TableTarget::new(&meta.tenant_slug, &meta.db_name, &meta.schema.name);
        let eff_caller = if enc_cid.is_some_and(|c| c != p_cid) { 0 } else { caller_ts };
        let chk = DistRpcReq::CheckTxnStatus(clean_tgt.clone(), pk.clone(), lock_ts, eff_caller, rb_miss);
        let DistRpcResp::TxnStatus(status) = self.rpc_tmo(&p_cid, &chk, tmo).await? else {
            return Err(int_err("expected TxnStatus"));
        };
        let (cts, ks, sweep_enc) = match status {
            TxnStatusResult::Committed { commit_ts } => (commit_ts, vec![(p_part, pk)], true),
            TxnStatusResult::RolledBack => (0, vec![(p_part, pk)], true),
            TxnStatusResult::LockNotFound => {
                sleep_ms(3).await;
                return Ok(());
            }
            TxnStatusResult::Locked { ttl_remaining_ms, min_commit_ts, use_async_commit: true, secondaries } => {
                if ttl_remaining_ms > 0 {
                    sleep_ms(ttl_remaining_ms.min(8)).await;
                    return Ok(());
                }
                return self.resolve_async_secondaries(&clean_tgt, &p_cid, &pk, lock_ts, min_commit_ts, secondaries, Some(meta), tmo).await;
            }
            TxnStatusResult::Locked { ttl_remaining_ms, .. } => {
                sleep_ms(ttl_remaining_ms.min(10)).await;
                return Ok(());
            }
        };
        let mut by_c: HashMap<String, Vec<Bytes>> = HashMap::new();
        for (pid, k) in ks {
            if let Some(pl) = spec.placement_for(pid) {
                by_c.entry(pl.cell_id.clone()).or_default().push(k);
            }
        }
        // The observed lock set is only a proposal. Serialize it with rollback
        // under the primary key latch and wait for the primary's synchronous WAL.
        // Never fan out a stale proposal if the primary rejects it or is offline.
        let keys = by_c.remove(&p_cid).ok_or_else(|| cor_err("unplaced primary lock"))?;
        let expected = keys.len();
        let decide = DistRpcReq::ResolveLock(clean_tgt.clone(), lock_ts, cts, keys);
        let DistRpcResp::Resolved(n) = self.rpc_tmo(&p_cid, &decide, tmo).await? else {
            return Err(cor_err("missing primary lock result"));
        };
        bail_if!(n != expected, busy_err("incomplete primary lock resolution"));
        let resps = try_join_all(by_c.into_iter().map(|(c, ks)| {
            let tgt = clean_tgt.clone();
            async move {
                self.rpc_tmo(&c, &DistRpcReq::ResolveLock(tgt, lock_ts, cts, ks), tmo).await
            }
        }))
        .await?;
        let n = n + resps.into_iter().map(|r| match r { DistRpcResp::Resolved(x) => x, _ => 0 }).sum::<usize>();
        self.locks_resolved_total.fetch_add(n as u64, Ordering::Relaxed);
        if sweep_enc {
            let req = DistRpcReq::ResolveLock(clean_tgt, lock_ts, cts, vec![]);
            for cid in enc_cid.map_or_else(|| spec.distinct_cell_ids(), |c| vec![c.into()]) {
                let _ = self.rpc_tmo(&cid, &req, tmo).await;
            }
        }
        Ok(())
    }
}
