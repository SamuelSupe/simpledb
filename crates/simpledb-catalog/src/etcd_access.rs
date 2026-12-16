//! Access and GC decisions share one etcd revision domain with the catalog.
use super::{
    EtcdGlobalCatalog, GlobalCatalogCache, GlobalCatalogStore, GlobalGcSafePoint, GlobalTableMeta,
    dec_json, enc_json, parse_u64,
};
use crate::ddl::{DdlAction, DdlJob};
use etcd_client::{
    Compare, CompareOp, GetOptions, GetResponse, PutOptions, SortOrder, SortTarget, Txn, TxnOp,
    TxnOpResponse, WatchOptions,
};
use simpledb_common::{DbError, DbResult, now_unix_ms};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) fn storage(e: etcd_client::Error) -> DbError {
    match &e {
        etcd_client::Error::GRpcStatus(s) if matches!(s.code() as i32, 1 | 4 | 14) => {
            DbError::ServerBusy("etcd temporarily unavailable".into())
        }
        etcd_client::Error::TransportError(_) | etcd_client::Error::IoError(_) => {
            DbError::ServerBusy("etcd transport unavailable".into())
        }
        _ => DbError::Storage(e.to_string()),
    }
}
pub(super) async fn retry_access<T, F: Future<Output = Result<T, etcd_client::Error>>>(
    mut req: impl FnMut() -> F,
) -> DbResult<T> {
    for ms in [60, 400] {
        match req().await.map_err(storage) {
            Err(DbError::ServerBusy(_)) => tokio::time::sleep(Duration::from_millis(ms)).await,
            other => return other,
        }
    }
    req().await.map_err(storage)
}
fn reader_value(ts: u64) -> String {
    format!("~{ts:020}")
}
fn gc_floor(resp: &GetResponse) -> DbResult<u64> {
    let sp = resp
        .kvs()
        .first()
        .map(|kv| dec_json::<GlobalGcSafePoint>(kv.value()))
        .transpose()?;
    Ok(sp.unwrap_or_default().safe_ts)
}

macro_rules! ea_fns {
    ($s:ident; $($v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $b:expr;)*) => {
        $($v async fn $n(&$s $(, $a: $t)*) -> $r { $b })*
    };
}

impl EtcdGlobalCatalog {
    ea_fns! { self;
        async fn lease() -> DbResult<i64> => { let mut l = self.lease.lock().await; if let Some((id, when)) = *l && when.elapsed() < Duration::from_secs(30) { return Ok(id); } let (id, now) = retry_access(|| async { let now = Instant::now(); Ok((self.client.active().lease_grant(160, None).await?.id(), now)) }).await?; *l = Some((id, now)); Ok(id) };
        async fn access_txn(txn: Txn) -> DbResult<etcd_client::TxnResponse> => retry_access(|| async { self.client.active().txn(txn.clone()).await }).await;
        pub async fn leave(id: &str) -> DbResult<()> => { let ops = ["pin", "request/w", "request/r", "wait"].map(|k| TxnOp::delete(self.k(&format!("access/{k}/{id}")), None)); self.access_txn(Txn::new().and_then(ops)).await?; Ok(()) };
        pub async fn history_fence(version: u64, ts: u64) -> DbResult<u64> => { let key = self.k("history"); if ts == 0 { let (v, t) = self.get_raw(&key, false).await?.first().map(|b| dec_json::<(u64, u64)>(b)).transpose()?.unwrap_or_default(); return Ok(if v == version { t } else { 0 }); } self.cas_txn(&self.k("schema_version"), |old| { if old.map_or(0, parse_u64) != version { return Err(DbError::WriteConflict("catalog changed".into())); } Ok((vec![TxnOp::put(key.clone(), enc_json(&(version, ts))?, None)], ts)) }).await };
        pub async fn pending_ddl() -> DbResult<Option<DdlJob>> => self.get_raw(&self.k("ddl"), false).await?.first().map(|v| dec_json(v)).transpose();
    }
    /// Admit a scoped request under the original DDL owner. Its normal reader
    /// lease also blocks a replacement owner if the migration is interrupted.
    pub async fn enter_copy(&self, id: &str) -> DbResult<Option<DdlJob>> {
        let key = self.k("copy_owner");
        let Some(owner) = self.get_raw(&key, false).await?.into_iter().next() else {
            return Ok(None);
        };
        let owner = String::from_utf8(owner).map_err(|e| DbError::Corruption(e.to_string()))?;
        let mut attempt = 0u8;
        let res = loop {
            let txn = Txn::new()
                .when([
                    Compare::value(key.clone(), CompareOp::Equal, owner.clone()),
                    Compare::version(
                        self.k(&format!("access/request/w/{owner}")),
                        CompareOp::Greater,
                        0,
                    ),
                ])
                .and_then([
                    TxnOp::get(self.k("ddl"), None),
                    TxnOp::put(
                        self.k(&format!("access/request/r/{id}")),
                        reader_value(0),
                        Some(PutOptions::new().with_lease(self.lease().await?)),
                    ),
                ]);
            match self.access_txn(txn).await {
                Ok(r) => break r,
                Err(e) if attempt == 0 && e.to_string().contains("lease not found") => {
                    *self.lease.lock().await = None;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        };
        if !res.succeeded() {
            return Ok(None);
        }
        let ops = res.op_responses();
        let Some(TxnOpResponse::Get(job)) = ops.first() else {
            return Err(DbError::Corruption("missing copy lease result".into()));
        };
        let kv = job
            .kvs()
            .first()
            .ok_or_else(|| DbError::Corruption("missing copy job".into()))?;
        dec_json(kv.value()).map(Some)
    }
    pub async fn copy_drained(&self) -> DbResult<bool> {
        let opts = GetOptions::new().with_prefix().with_count_only();
        let r = self
            .client
            .active()
            .get(self.k("access/request/r/"), Some(opts))
            .await
            .map_err(storage)?;
        Ok(r.count() == 0)
    }
    /// Pick the first writer's Cell once. A lost response or concurrent first writer
    /// must always converge on that same decision record.
    pub async fn replay_owner(&self, bucket: u16, preferred: &str) -> DbResult<String> {
        let key = self.k(&format!("replay_owner/{bucket}"));
        let txn = Txn::new()
            .when([Compare::version(key.clone(), CompareOp::Equal, 0)])
            .and_then([TxnOp::put(key.clone(), preferred, None)])
            .or_else([TxnOp::get(key, None)]);
        let r = self.access_txn(txn).await?;
        if r.succeeded() {
            return Ok(preferred.to_owned());
        }
        if let Some(TxnOpResponse::Get(get)) = r.op_responses().first()
            && let Some(kv) = get.kvs().first()
        {
            return std::str::from_utf8(kv.value())
                .map(str::to_owned)
                .map_err(|e| DbError::Corruption(e.to_string()));
        }
        Err(DbError::Corruption(
            "missing replay bucket assignment".into(),
        ))
    }

    pub async fn register(
        &self,
        id: &str,
        ts: Option<u64>,
        exclusive: Option<bool>,
    ) -> DbResult<(u64, u64, bool)> {
        let root = self.k("access/");
        let kind = match exclusive {
            None => "pin",
            Some(true) => "request/w",
            Some(false) => "request/r",
        };
        let checks = match exclusive {
            None => vec![],
            Some(true) => {
                vec![Compare::version(format!("{root}request/"), CompareOp::Equal, 0).with_prefix()]
            }
            Some(false) => vec![
                Compare::version(format!("{root}request/w/"), CompareOp::Equal, 0).with_prefix(),
                Compare::version(format!("{root}wait/"), CompareOp::Equal, 0).with_prefix(),
            ],
        };
        // STOR-P1-5: Invalidate cached lease and retry once on NotFound / lease not found.
        let mut attempt = 0u8;
        let result = loop {
            let opts = PutOptions::new().with_lease(self.lease().await?);
            let mut ops = vec![
                TxnOp::get(self.k("schema_version"), None),
                TxnOp::get(self.k("gc/safepoint"), None),
                TxnOp::get(self.k("ddl"), Some(GetOptions::new().with_count_only())),
                TxnOp::put(
                    format!("{root}{kind}/{id}"),
                    reader_value(ts.unwrap_or(0)),
                    Some(opts),
                ),
            ];
            if exclusive == Some(true) {
                ops.push(TxnOp::delete(format!("{root}wait/{id}"), None));
            }
            let txn = Txn::new().when(checks.clone()).and_then(ops);
            let res: Result<_, (bool, DbError)> = if exclusive == Some(true) {
                self.client.active().txn(txn).await.map_err(|e| {
                    let nf =
                        matches!(&e, etcd_client::Error::GRpcStatus(s) if s.code() as i32 == 5);
                    (nf, storage(e))
                })
            } else {
                self.access_txn(txn)
                    .await
                    .map_err(|e| (e.to_string().contains("lease not found"), e))
            };
            match res {
                Ok(r) => break r,
                Err((true, _)) if attempt == 0 => {
                    *self.lease.lock().await = None;
                    attempt += 1;
                }
                Err((_, e)) => {
                    if exclusive == Some(true) {
                        let _ = self.leave(id).await;
                    }
                    return Err(e);
                }
            }
        };
        if !result.succeeded() {
            if exclusive == Some(true)
                && let Ok(l) = self.client.active().lease_grant(5, None).await
            {
                let wtxn = Txn::new()
                    .when([
                        Compare::version(format!("{root}request/w/"), CompareOp::Equal, 0)
                            .with_prefix(),
                        Compare::version(format!("{root}wait/"), CompareOp::Equal, 0).with_prefix(),
                    ])
                    .and_then([TxnOp::put(
                        format!("{root}wait/{id}"),
                        reader_value(u64::MAX),
                        Some(PutOptions::new().with_lease(l.id())),
                    )]);
                let _ = self.client.active().txn(wtxn).await;
            }
            return Err(DbError::WriteConflict("distributed DDL in progress".into()));
        }
        let ops = result.op_responses();
        let [
            TxnOpResponse::Get(ver),
            TxnOpResponse::Get(gc),
            TxnOpResponse::Get(job),
            _,
            ..,
        ] = ops.as_slice()
        else {
            return Err(DbError::Corruption("missing lease result".into()));
        };
        let floor = gc_floor(gc)?;
        // RTR-P0-5: Reject stale explicit snapshots (`ts <= floor`) on BOTH Pin and Enter.
        if (exclusive.is_none() && ts.is_none()) || ts.is_some_and(|t| t <= floor) {
            self.leave(id).await?;
            return Err(DbError::TransactionAborted(
                "snapshot already collected".into(),
            ));
        }
        let v = ver.kvs().first().map_or(0, |v| parse_u64(v.value()));
        Ok((floor, v, job.count() > 0))
    }
    /// Read the current cap before inspecting locks. Publishing repeats the
    /// lease check so snapshots registered during the inventory are protected.
    pub async fn gc_limit(&self, candidate: u64) -> DbResult<u64> {
        self.gc_bound(candidate, false).await
    }

    pub async fn collect_until(&self, candidate: u64) -> DbResult<u64> {
        self.gc_bound(candidate, true).await
    }

    async fn gc_bound(&self, candidate: u64, publish: bool) -> DbResult<u64> {
        if candidate == 0 {
            return self.get_gc_safepoint().await.map(|v| v.safe_ts);
        }
        let (root, gc) = (self.k("access/"), self.k("gc/safepoint"));
        let mut cli = self.client.active();
        for _ in 0..8 {
            // O(1) min-timestamp lookup via SortTarget::Value + Ascend + limit(1).
            let opts = GetOptions::new()
                .with_prefix()
                .with_sort(SortTarget::Value, SortOrder::Ascend)
                .with_limit(1);
            let txn = Txn::new().and_then([
                TxnOp::get(root.clone(), Some(opts)),
                TxnOp::get(gc.clone(), None),
            ]);
            let view = cli.txn(txn).await.map_err(storage)?;
            let rev = view
                .header()
                .ok_or_else(|| DbError::Storage("missing etcd revision".into()))?
                .revision();
            let replies = view.op_responses();
            let [TxnOpResponse::Get(active), TxnOpResponse::Get(old)] = replies.as_slice() else {
                return Err(DbError::Corruption("missing GC response".into()));
            };
            let prev = gc_floor(old)?;
            let next = active.kvs().iter().fold(candidate, |v, k| {
                let raw = k.value().strip_prefix(b"~").unwrap_or(k.value());
                v.min(parse_u64(raw).saturating_sub(1))
            });
            if !publish || next <= prev {
                return Ok(next.max(prev));
            }
            let sp = GlobalGcSafePoint {
                safe_ts: next,
                updated_at_ms: now_unix_ms(),
            };
            let legacy = active.kvs().is_empty()
                || active.kvs().iter().any(|kv| !kv.value().starts_with(b"~"));
            let readers = if legacy {
                Compare::mod_revision(root.clone(), CompareOp::Less, rev + 1)
            } else {
                Compare::value(root.clone(), CompareOp::Greater, reader_value(next))
            };
            let cas = Txn::new()
                .when([
                    readers.with_prefix(),
                    Compare::mod_revision(gc.clone(), CompareOp::Less, rev + 1),
                ])
                .and_then([TxnOp::put(gc.clone(), enc_json(&sp)?, None)]);
            if cli.txn(cas).await.map_err(storage)?.succeeded() {
                return Ok(next);
            }
        }
        Err(DbError::ServerBusy("concurrent GC registration".into()))
    }
    // Restore creates only absent tables. Their metadata can be written in
    // small transactions at the *next* version and exposed by one version CAS.
    // Read the version and rows at the same revision, including on cold start.
    pub(super) async fn published_tables(
        &self,
        key: String,
        all: bool,
    ) -> DbResult<Vec<GlobalTableMeta>> {
        Ok(self.published_tables_with_version(key, all).await?.1)
    }
    pub(super) async fn published_tables_with_version(
        &self,
        key: String,
        all: bool,
    ) -> DbResult<(u64, Vec<GlobalTableMeta>)> {
        let opts = all.then(|| GetOptions::new().with_prefix());
        let txn = Txn::new().and_then([
            TxnOp::get(self.k("schema_version"), None),
            TxnOp::get(key, opts),
        ]);
        let ops = self.access_txn(txn).await?.op_responses();
        let [TxnOpResponse::Get(ver), TxnOpResponse::Get(tables)] = ops.as_slice() else {
            return Err(DbError::Corruption("missing catalog response".into()));
        };
        let version = ver.kvs().first().map_or(0, |v| parse_u64(v.value()));
        let mut found = Vec::new();
        for kv in tables.kvs() {
            let meta: GlobalTableMeta = dec_json(kv.value())?;
            if meta.schema_version <= version {
                found.push(meta);
            }
        }
        Ok((version, found))
    }

    async fn apply_ddl(&self, checks: Vec<Compare>, ops: Vec<TxnOp>) -> DbResult<()> {
        let txn = Txn::new().when(checks).and_then(ops);
        if !self
            .client
            .active()
            .txn(txn)
            .await
            .map_err(storage)?
            .succeeded()
        {
            return Err(DbError::WriteConflict(
                "stale DDL owner or catalog version".into(),
            ));
        }
        Ok(())
    }

    async fn discard_unpublished(&self, job: &DdlJob, checks: &[Compare]) -> DbResult<()> {
        let version = self.schema_version().await?;
        if job.published(version)? {
            return Ok(());
        }
        for group in job.entries.chunks(32) {
            let keys = group.iter().map(|e| self.tk(&e.tenant, &e.db, &e.name));
            let read = Txn::new().and_then(keys.map(|k| TxnOp::get(k, None)).collect::<Vec<_>>());
            let responses = self.access_txn(read).await?.op_responses();
            let mut conditions = checks.to_vec();
            conditions.push(self.version_check(version));
            let mut deletes = Vec::new();
            for (entry, response) in group.iter().zip(responses) {
                let TxnOpResponse::Get(get) = response else {
                    return Err(DbError::Corruption("missing staged table".into()));
                };
                if let Some(kv) = get.kvs().first() {
                    let m: GlobalTableMeta = dec_json(kv.value())?;
                    // A create conflict may have prevented this batch from
                    // staging. Never discard an already published table.
                    if m.schema_version <= version {
                        continue;
                    }
                    if m.schema_version != version + 1 || m.schema.table_id != entry.table_id {
                        return Err(DbError::Corruption("staged table identity changed".into()));
                    }
                    conditions.push(Compare::mod_revision(
                        kv.key(),
                        CompareOp::Equal,
                        kv.mod_revision(),
                    ));
                    deletes.push(TxnOp::delete(kv.key(), None));
                }
            }
            if !deletes.is_empty() {
                self.apply_ddl(conditions, deletes).await?;
            }
        }
        Ok(())
    }

    fn version_check(&self, version: u64) -> Compare {
        let key = self.k("schema_version");
        if version == 0 {
            Compare::version(key, CompareOp::Equal, 0)
        } else {
            Compare::value(key, CompareOp::Equal, version.to_string())
        }
    }

    pub async fn ddl(&self, owner: &str, job: &DdlJob, action: DdlAction) -> DbResult<()> {
        let (key, vk) = (self.k("ddl"), self.k("schema_version"));
        let ok = self.k(&format!("access/request/w/{owner}"));
        let mut checks = vec![Compare::version(ok.clone(), CompareOp::Greater, 0)];
        if !matches!(action, DdlAction::Finish | DdlAction::Renew) {
            checks.push(self.version_check(job.version));
        }
        checks.push(if matches!(action, DdlAction::Prepare) {
            Compare::version(key.clone(), CompareOp::Equal, 0)
        } else {
            Compare::value(key.clone(), CompareOp::Equal, enc_json(job)?)
        });
        let mut ops = Vec::new();
        if matches!(action, DdlAction::Prepare | DdlAction::Renew) {
            let ttl = crate::ddl::OWNER_TTL_SECS as i64;
            let lease = self
                .client
                .active()
                .lease_grant(ttl, None)
                .await
                .map_err(storage)?
                .id();
            ops.push(TxnOp::put(
                ok,
                reader_value(0),
                Some(PutOptions::new().with_lease(lease)),
            ));
        }
        let staged =
            job.entries.len() > 32 && job.entries.iter().all(|e| e.before == 0 && e.after != 0);
        match action {
            DdlAction::Renew => {}
            DdlAction::Prepare => ops.push(TxnOp::put(key, enc_json(job)?, None)),
            DdlAction::OpenCopy => ops.push(TxnOp::put(self.k("copy_owner"), owner, None)),
            DdlAction::CloseCopy => ops.push(TxnOp::delete(self.k("copy_owner"), None)),
            DdlAction::Finish => {
                checks.push(
                    Compare::version(self.k("access/request/r/"), CompareOp::Equal, 0)
                        .with_prefix(),
                );
                ops.push(TxnOp::delete(self.k("copy_owner"), None));
                if staged {
                    self.discard_unpublished(job, &checks).await?;
                }
                ops.push(TxnOp::delete(key, None));
            }
            DdlAction::Publish(tables, ts) => {
                checks.push(Compare::version(self.k("copy_owner"), CompareOp::Equal, 0));
                checks.push(
                    Compare::version(self.k("access/request/r/"), CompareOp::Equal, 0)
                        .with_prefix(),
                );
                job.validate(&tables)?;
                let ver = job.version + 1;
                let mut stage_checks = checks.clone();
                let mut bytes = 0;
                for mut m in tables {
                    (m.schema_version, m.updated_at_ms) = (ver, now_unix_ms());
                    let tk = self.tk(&m.tenant_slug, &m.db_name, &m.schema.name);
                    let payload = enc_json(&m)?;
                    if staged {
                        if !ops.is_empty() && (ops.len() >= 32 || bytes + payload.len() > 512 << 10)
                        {
                            self.apply_ddl(stage_checks, std::mem::take(&mut ops))
                                .await?;
                            stage_checks = checks.clone();
                            bytes = 0;
                        }
                        stage_checks.push(Compare::version(tk.clone(), CompareOp::Equal, 0));
                        bytes += payload.len();
                    }
                    ops.push(TxnOp::put(tk, payload, None));
                }
                if staged {
                    self.apply_ddl(stage_checks, std::mem::take(&mut ops))
                        .await?;
                }
                ops.push(TxnOp::put(vk, ver.to_string(), None));
                ops.push(TxnOp::put(self.k("history"), enc_json(&(ver, ts))?, None));
                for e in job.entries.iter().filter(|e| e.after == 0) {
                    ops.push(TxnOp::delete(self.tk(&e.tenant, &e.db, &e.name), None));
                }
            }
        }
        self.apply_ddl(checks, ops).await
    }
    pub fn subscribe(
        self: &Arc<Self>,
        cache: &Arc<GlobalCatalogCache>,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_subscribe(cache, None)
    }
    pub fn subscribe_with_shutdown(
        self: &Arc<Self>,
        cache: &Arc<GlobalCatalogCache>,
        stop_rx: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_subscribe(cache, Some(stop_rx))
    }
    fn spawn_subscribe(
        self: &Arc<Self>,
        cache: &Arc<GlobalCatalogCache>,
        mut stop_rx: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> tokio::task::JoinHandle<()> {
        let (store, cache) = (self.clone(), Arc::downgrade(cache));
        tokio::spawn(async move {
            while cache.strong_count() > 0 && !is_stopped(&stop_rx) {
                let run = async {
                    let (mut cli, key) = (store.client.active(), store.k("schema_version"));
                    let r = cli.get(key.clone(), None).await.map_err(storage)?;
                    let start = r
                        .header()
                        .ok_or_else(|| DbError::Storage("watch revision".into()))?
                        .revision()
                        + 1;
                    let wopt = WatchOptions::new().with_start_revision(start);
                    let mut stream = cli.watch(key, Some(wopt)).await.map_err(storage)?;
                    while let Some(c) = cache.upgrade() {
                        c.refresh().await?;
                        drop(c);
                        let mut idle = 0u8;
                        loop {
                            match tokio::time::timeout(Duration::from_secs(2), stream.message())
                                .await
                            {
                                Ok(Ok(Some(ev))) if !ev.canceled() => break,
                                Ok(_) => return Ok::<_, DbError>(()),
                                Err(_) => {
                                    if cache.strong_count() == 0 {
                                        return Ok(());
                                    }
                                    idle += 1;
                                    if idle >= 15 {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    Ok::<_, DbError>(())
                };
                tokio::select! {
                    biased;
                    _ = wait_stop(&mut stop_rx) => break,
                    _ = run => {}
                }
                if cache.strong_count() == 0 || is_stopped(&stop_rx) {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = wait_stop(&mut stop_rx) => break,
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
            }
        })
    }
}

async fn wait_stop(rx: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    match rx {
        Some(r) => while !*r.borrow() && r.changed().await.is_ok() {},
        None => std::future::pending().await,
    }
}
fn is_stopped(rx: &Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    rx.as_ref().is_some_and(|r| *r.borrow())
}
