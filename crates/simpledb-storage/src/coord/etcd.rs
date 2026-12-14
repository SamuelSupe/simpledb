mod direct;
mod renewal;
mod replicated;
use crate::coord::{
    ClaimedLease, CoordBootstrapReport, LeaseBackend, LeaseDeadline, LeaseWatchEvent,
    ManifestEntryRef, MetadataCommitBackend, WalEntryRef, WalUploadBackend,
};
use crate::lease::{LeaseCoordinator, LeaseRecord};
use crate::manifest::{EpochWalRange, Manifest, epoch_manifest_path_unique};
use crate::pitr::discover_offline_history;
use crate::store::{ConditionalPutError, ObjectStoreClient};
use crate::wal::{WalSegment, epoch_wal_path_unique};
use async_trait::async_trait;
use bytes::Bytes;
use etcd_client::{
    Certificate, Client, Compare, CompareOp, ConnectOptions, DeleteOptions, EventType, GetOptions,
    Identity, PutOptions, SortOrder, SortTarget, TlsOptions, Txn, TxnOp, TxnOpResponse,
    WatchOptions,
};
use futures::stream::{self, StreamExt};
use parking_lot::Mutex as SyncMutex;
use simpledb_common::codec::prefix_end;
use simpledb_common::config::{EtcdConfig, ObjectStoreConfig};
use simpledb_common::{DbError, DbResult, Epoch, dec_json, enc_json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
#[derive(Clone)]
struct EtcdKeys {
    base: String,
}
impl EtcdKeys {
    fn new(cfg: &EtcdConfig) -> Self {
        Self {
            base: format!(
                "{}/{}",
                cfg.prefix.trim_end_matches('/'),
                cfg.cell_id.trim_matches('/')
            ),
        }
    }
    fn k(&self, s: &str) -> String {
        format!("{}/{s}", self.base)
    }
    fn ha_term(&self) -> String {
        self.k("ha/term")
    }
    fn ha_leader_claim(&self) -> String {
        self.k("ha/leader_claim")
    }
    fn ha_leader(&self) -> String {
        self.k("ha/leader")
    }
    fn meta_epoch(&self) -> String {
        self.k("meta/epoch")
    }
    fn meta_manifest_head(&self) -> String {
        self.k("meta/manifest/head")
    }
    fn meta_manifest_log_prefix(&self) -> String {
        self.k("meta/manifest/log/")
    }
    fn meta_manifest_log(&self, id: u64) -> String {
        format!("{}/meta/manifest/log/{id:020}", self.base)
    }
    fn meta_wal_head(&self) -> String {
        self.k("meta/wal/head")
    }
    fn meta_wal_log_prefix(&self) -> String {
        self.k("meta/wal/log/")
    }
    fn meta_wal_log(&self, seq: u64) -> String {
        format!("{}/meta/wal/log/{seq:020}", self.base)
    }
    fn meta_prefix(&self) -> String {
        self.k("meta/")
    }
}
fn map_etcd_err(ctx: &str, e: etcd_client::Error) -> DbError {
    DbError::Storage(format!("etcd {ctx}: {e}"))
}
pub async fn connect_etcd(cfg: &EtcdConfig) -> DbResult<Client> {
    if cfg.endpoints.is_empty() {
        return Err(DbError::Storage(
            "etcd endpoints list cannot be empty".into(),
        ));
    }
    let mut opts = ConnectOptions::new()
        .with_connect_timeout(Duration::from_millis(cfg.connect_timeout_ms.max(500)))
        .with_timeout(Duration::from_millis(cfg.request_timeout_ms.max(500)))
        .with_keep_alive(Duration::from_secs(10), Duration::from_secs(5))
        .with_keep_alive_while_idle(true);
    if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) {
        opts = opts.with_user(u.clone(), p.clone());
    }
    if let Some(ref ct) = cfg.tls {
        let (ca, id) = ct.load_pem_parts()?;
        let mut tls = TlsOptions::new();
        if let Some(pem) = ca {
            tls = tls.ca_certificate(Certificate::from_pem(pem));
        }
        if let Some((cert, key)) = id {
            tls = tls.identity(Identity::from_pem(cert, key));
        }
        opts = opts.with_tls(tls);
    }
    Client::connect(&cfg.endpoints, Some(opts))
        .await
        .map_err(|e| map_etcd_err("connect", e))
}
// BUG-95: reorder responsive etcd endpoints first without permanently dropping slow/recovering members.
pub async fn promotion_endpoints(cfg: &EtcdConfig) -> Option<EtcdConfig> {
    if cfg.endpoints.len() < 2 {
        return None;
    }
    let checks = cfg.endpoints.clone().into_iter().map(|ep| {
        let mut single = cfg.clone();
        single.endpoints = vec![ep.clone()];
        async move {
            let ok = tokio::time::timeout(Duration::from_millis(400), async {
                let mut c = connect_etcd(&single).await.ok()?;
                c.status().await.ok()?;
                Some(())
            })
            .await
            .ok()
            .flatten()
            .is_some();
            (ep, ok)
        }
    });
    let (mut responsive, mut other) = (Vec::new(), Vec::new());
    for (ep, ok) in futures::future::join_all(checks).await {
        if ok {
            responsive.push(ep);
        } else {
            other.push(ep);
        }
    }
    if responsive.is_empty() || other.is_empty() {
        return None;
    }
    responsive.extend(other);
    (responsive != cfg.endpoints).then(|| EtcdConfig {
        endpoints: responsive,
        ..cfg.clone()
    })
}
enum WatchMode {
    Leader(watch::Sender<Option<LeaseRecord>>),
    Failover(mpsc::Sender<LeaseWatchEvent>),
    MetaNotify(mpsc::Sender<()>),
}
async fn sleep_or_exit(rx: &mut watch::Receiver<bool>, ms: u64) -> bool {
    tokio::select! { r = rx.changed() => r.is_err() || *rx.borrow(), _ = tokio::time::sleep(Duration::from_millis(ms)) => false }
}
async fn send_failover(
    tx: &mpsc::Sender<LeaseWatchEvent>,
    shutdown_rx: &mut watch::Receiver<bool>,
    ev: LeaseWatchEvent,
) -> bool {
    tokio::select! {
        r = tx.send(ev) => r.is_ok(),
        r = shutdown_rx.changed() => !(r.is_err() || *shutdown_rx.borrow()),
    }
}
fn spawn_etcd_watcher(
    mut cli: Client,
    key: String,
    mut last_rev: i64,
    mut shutdown_rx: watch::Receiver<bool>,
    mode: WatchMode,
) {
    tokio::spawn(async move {
        let mut first = true;
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            if !first {
                match cli.get(key.as_str(), None).await {
                    Ok(full) => {
                        last_rev = full.header().map_or(0, |h| h.revision());
                        match &mode {
                            WatchMode::Leader(tx) => {
                                let cur = full.kvs().first().and_then(|kv| {
                                    serde_json::from_slice::<LeaseRecord>(kv.value()).ok()
                                });
                                if *tx.borrow() != cur {
                                    let _ = tx.send(cur);
                                }
                            }
                            WatchMode::Failover(tx) => {
                                // BUG-68: await delivery so ExpiredOrDeleted is never dropped, and emit Updated on reconnect.
                                let ev = match full.kvs().first().and_then(|kv| {
                                    serde_json::from_slice::<LeaseRecord>(kv.value()).ok()
                                }) {
                                    Some(rec) => LeaseWatchEvent::Updated(rec),
                                    None => LeaseWatchEvent::ExpiredOrDeleted,
                                };
                                if !send_failover(tx, &mut shutdown_rx, ev).await {
                                    return;
                                }
                            }
                            WatchMode::MetaNotify(tx) => {
                                let _ = tx.try_send(());
                            }
                        }
                    }
                    Err(_) => {
                        if sleep_or_exit(&mut shutdown_rx, 150).await {
                            break;
                        }
                        continue;
                    }
                }
            }
            first = false;
            let mut wopts = WatchOptions::new();
            if last_rev > 0 {
                wopts = wopts.with_start_revision(last_rev + 1);
            }
            let Ok(mut stream) = cli.watch(key.as_str(), Some(wopts)).await else {
                if sleep_or_exit(&mut shutdown_rx, 200).await {
                    break;
                }
                continue;
            };
            loop {
                tokio::select! { r = shutdown_rx.changed() => if r.is_err() || *shutdown_rx.borrow() { return; },
                msg = stream.message() => match msg { Ok(Some(resp)) => { if resp.canceled() { break; }
                        if let Some(h) = resp.header() && h.revision() > 0 { last_rev = h.revision(); } match &mode {
                            WatchMode::Leader(tx) => for ev in resp.events() { match ev.event_type() {
                                EventType::Put => if let Some(kv) = ev.kv() && let Ok(rec) = serde_json::from_slice::<LeaseRecord>(kv.value()) { let _ = tx.send(Some(rec)); },
                                EventType::Delete => { let _ = tx.send(None); } } },
                            WatchMode::Failover(tx) => for ev in resp.events() {
                                let fe = match ev.event_type() {
                                    EventType::Delete => Some(LeaseWatchEvent::ExpiredOrDeleted),
                                    EventType::Put => ev.kv().and_then(|kv| serde_json::from_slice::<LeaseRecord>(kv.value()).ok()).map(LeaseWatchEvent::Updated),
                                };
                                if let Some(fe) = fe && !send_failover(tx, &mut shutdown_rx, fe).await { return; }
                            },
                            WatchMode::MetaNotify(tx) => if !resp.events().is_empty() { let _ = tx.try_send(()); } } }
                    _ => { if sleep_or_exit(&mut shutdown_rx, 150).await { return; } break; } } }
            }
        }
    });
}
struct ActiveKeeper {
    deadline: Arc<LeaseDeadline>,
    stop_tx: watch::Sender<bool>,
}
impl ActiveKeeper {
    fn is_healthy(&self) -> bool {
        self.deadline.get() > Instant::now()
    }
}
impl Drop for ActiveKeeper {
    fn drop(&mut self) {
        self.deadline.expire();
        let _ = self.stop_tx.send(true);
    }
}
pub struct EtcdLeaseBackend {
    client: Client,
    cfg: EtcdConfig,
    keys: EtcdKeys,
    keepers: Arc<SyncMutex<HashMap<i64, ActiveKeeper>>>,
}
impl EtcdLeaseBackend {
    pub async fn connect(cfg: EtcdConfig) -> DbResult<Self> {
        Ok(Self {
            keys: EtcdKeys::new(&cfg),
            client: connect_etcd(&cfg).await?,
            cfg,
            keepers: Arc::new(SyncMutex::new(HashMap::new())),
        })
    }
    fn stop_keeper(&self, lease_id: i64) {
        self.keepers.lock().remove(&lease_id);
    }
    async fn put_leader_if_held(&self, lid: i64, rec: &LeaseRecord, ctx: &str) -> DbResult<bool> {
        let txn = Txn::new()
            .when([
                Compare::lease(self.keys.ha_leader_claim(), CompareOp::Equal, lid),
                Compare::value(self.keys.ha_term(), CompareOp::Equal, rec.term.to_string()),
            ])
            .and_then([TxnOp::put(
                self.keys.ha_leader(),
                enc_json(rec)?.to_vec(),
                Some(PutOptions::new().with_lease(lid)),
            )]);
        Ok(self
            .client
            .clone()
            .txn(txn)
            .await
            .map_err(|e| map_etcd_err(ctx, e))?
            .succeeded())
    }
}
#[async_trait]
impl LeaseBackend for EtcdLeaseBackend {
    async fn try_claim_term_only(
        &self,
        leader_id: String,
        advertise_url: String,
        writer_epoch: Epoch,
        ttl_ms: u64,
    ) -> DbResult<Option<ClaimedLease>> {
        let (ttl_ms, mut cli, claimed_at) =
            (ttl_ms.max(2_000), self.client.clone(), Instant::now());
        let lid = cli
            .lease_grant(ttl_ms.div_ceil(1000).max(2) as i64, None)
            .await
            .map_err(|e| map_etcd_err("lease_grant", e))?
            .id();
        let (tk, ck, lk) = (
            self.keys.ha_term(),
            self.keys.ha_leader_claim(),
            self.keys.ha_leader(),
        );
        let term_resp = match cli.get(tk.as_str(), None).await {
            Ok(r) => r,
            Err(e) => {
                let _ = cli.lease_revoke(lid).await;
                return Err(map_etcd_err("get ha/term", e));
            }
        };
        let (cur_term, t_rev) = term_resp.kvs().first().map_or((0, 0), |kv| {
            (
                kv.value_str().unwrap_or("0").parse().unwrap_or(0),
                kv.mod_revision(),
            )
        });
        let rec = LeaseRecord {
            term: cur_term + 1,
            lease_seq: 1,
            leader_id,
            advertise_url,
            writer_epoch,
            ttl_ms,
        };
        let cjson = match enc_json(&rec) {
            Ok(b) => b.to_vec(),
            Err(e) => {
                let _ = cli.lease_revoke(lid).await;
                return Err(e);
            }
        };
        let txn = Txn::new()
            .when([
                Compare::create_revision(ck.as_str(), CompareOp::Equal, 0),
                Compare::mod_revision(tk.as_str(), CompareOp::Equal, t_rev),
            ])
            .and_then([
                TxnOp::put(tk.as_str(), rec.term.to_string(), None),
                TxnOp::put(ck.as_str(), cjson, Some(PutOptions::new().with_lease(lid))),
                TxnOp::delete(lk.as_str(), None),
            ]);
        let resp = match cli.txn(txn).await {
            Ok(r) => r,
            Err(e) => {
                let _ = cli.lease_revoke(lid).await;
                return Err(map_etcd_err("txn claim_term", e));
            }
        };
        if !resp.succeeded() {
            let _ = cli.lease_revoke(lid).await;
            return Ok(None);
        }
        if let Err(e) = self.start_keeper(lid, ttl_ms, claimed_at).await {
            let _ = cli.lease_revoke(lid).await;
            return Err(e);
        }
        Ok(Some(ClaimedLease {
            record: rec,
            backend_lease_id: Some(lid),
            claimed_at,
        }))
    }
    async fn publish_lease(&self, c: &mut ClaimedLease) -> DbResult<bool> {
        let Some(lid) = c.backend_lease_id else {
            return Ok(false);
        };
        let t = Instant::now();
        let ok = self
            .put_leader_if_held(lid, &c.record, "txn publish_lease")
            .await?;
        if ok {
            c.claimed_at = t;
        }
        Ok(ok)
    }
    async fn renew_lease(&self, c: &mut ClaimedLease, ep: Epoch) -> DbResult<bool> {
        let Some(lid) = c.backend_lease_id else {
            return Ok(false);
        };
        let kstate = self.keepers.lock().get(&lid).map(ActiveKeeper::is_healthy);
        match kstate {
            Some(false) => {
                self.stop_keeper(lid);
                return Ok(false);
            }
            None => {
                self.start_keeper(lid, c.record.ttl_ms, c.claimed_at)
                    .await?
            }
            Some(true) => {}
        }
        let mut next = c.record.clone();
        next.lease_seq += 1;
        next.writer_epoch = ep;
        if self.renew_if_held(lid, &c.record, &next).await? {
            c.record = next;
            Ok(true)
        } else {
            self.stop_keeper(lid);
            Ok(false)
        }
    }
    fn fence_deadline(&self, c: &ClaimedLease) -> Option<Instant> {
        let lid = c.backend_lease_id?;
        Some(
            self.keepers
                .lock()
                .get(&lid)
                .map_or_else(Instant::now, |k| k.deadline.get()),
        )
    }
    fn shared_fence_deadline(&self, c: &ClaimedLease) -> Option<Arc<LeaseDeadline>> {
        self.keepers
            .lock()
            .get(&c.backend_lease_id?)
            .map(|k| k.deadline.clone())
    }
    async fn revoke_lease(&self, c: &ClaimedLease) -> DbResult<()> {
        if let Some(lid) = c.backend_lease_id {
            self.stop_keeper(lid);
            let _ = self.client.clone().lease_revoke(lid).await;
        }
        Ok(())
    }
    async fn read_published_lease(&self) -> DbResult<Option<LeaseRecord>> {
        self.client
            .clone()
            .get(self.keys.ha_leader(), None)
            .await
            .map_err(|e| map_etcd_err("get ha/leader", e))?
            .kvs()
            .first()
            .map(|kv| dec_json(kv.value()))
            .transpose()
    }
    async fn read_lease(&self) -> DbResult<Option<LeaseRecord>> {
        if let Some(r) = self.read_published_lease().await? {
            return Ok(Some(r));
        }
        self.client
            .clone()
            .get(self.keys.ha_leader_claim(), None)
            .await
            .map_err(|e| map_etcd_err("get ha/leader_claim", e))?
            .kvs()
            .first()
            .map(|kv| dec_json(kv.value()))
            .transpose()
    }
    async fn watch_published_lease(
        &self,
        shutdown_rx: watch::Receiver<bool>,
    ) -> DbResult<watch::Receiver<Option<LeaseRecord>>> {
        let key = self.keys.ha_leader();
        let init = self
            .client
            .clone()
            .get(key.as_str(), None)
            .await
            .map_err(|e| map_etcd_err("init get ha/leader", e))?;
        let (tx, rx) = watch::channel(
            init.kvs()
                .first()
                .and_then(|kv| serde_json::from_slice::<LeaseRecord>(kv.value()).ok()),
        );
        spawn_etcd_watcher(
            self.client.clone(),
            key,
            init.header().map_or(0, |h| h.revision()),
            shutdown_rx,
            WatchMode::Leader(tx),
        );
        Ok(rx)
    }
    async fn subscribe_failover_trigger(
        &self,
        shutdown_rx: watch::Receiver<bool>,
    ) -> DbResult<Option<mpsc::Receiver<LeaseWatchEvent>>> {
        let key = self.keys.ha_leader_claim();
        let init = self
            .client
            .clone()
            .get(key.as_str(), None)
            .await
            .map_err(|e| map_etcd_err("init get ha/leader_claim", e))?;
        let (tx, rx) = mpsc::channel(32);
        spawn_etcd_watcher(
            self.client.clone(),
            key,
            init.header().map_or(0, |h| h.revision()),
            shutdown_rx,
            WatchMode::Failover(tx),
        );
        Ok(Some(rx))
    }
}
pub struct EtcdMetadataBackend {
    client: Client,
    store: ObjectStoreClient,
    keys: EtcdKeys,
    cfg: EtcdConfig,
    proposal: SyncMutex<replicated::ProposalRoute>,
    voter_config: std::sync::OnceLock<(simpledb_common::config::WalVoters, bool)>,
    voters: std::sync::OnceLock<crate::wal_voter::Group>,
    last_manifest_path: SyncMutex<Option<(u64, String)>>,
    archive_cursor: std::sync::atomic::AtomicU64,
}
impl EtcdMetadataBackend {
    async fn list_index<T: serde::de::DeserializeOwned>(
        &self,
        first: String,
        prefix: String,
        ctx: &str,
    ) -> DbResult<Vec<T>> {
        const GRPC_UNAVAILABLE: i32 = 14;
        let (mut cli, end, mut cursor, mut entries, mut rev, mut limit, mut restarted, mut retries) = (
            self.client.clone(),
            prefix_end(prefix.as_bytes()).unwrap_or_else(|| Bytes::from_static(&[0])),
            first.as_bytes().to_vec(),
            Vec::new(),
            0,
            256,
            false,
            0,
        );
        loop {
            let opts = GetOptions::new()
                .with_range(end.to_vec())
                .with_limit(limit)
                .with_sort(SortTarget::Key, SortOrder::Ascend)
                .with_revision(rev);
            let page = match cli.get(cursor.clone(), Some(opts)).await {
                Ok(p) => p,
                Err(etcd_client::Error::GRpcStatus(s))
                    if limit > 1 && s.message().contains("decoded message length too large") =>
                {
                    limit /= 2;
                    continue;
                }
                Err(etcd_client::Error::GRpcStatus(s))
                    if rev > 0
                        && !restarted
                        && s.message().contains("required revision has been compacted") =>
                {
                    entries.clear();
                    cursor = first.as_bytes().to_vec();
                    rev = 0;
                    restarted = true;
                    continue;
                }
                Err(etcd_client::Error::GRpcStatus(s))
                    if s.code() as i32 == GRPC_UNAVAILABLE && retries < 6 =>
                {
                    tokio::time::sleep(Duration::from_millis(10 << retries)).await;
                    retries += 1;
                    continue;
                }
                Err(e) => return Err(map_etcd_err(ctx, e)),
            };
            retries = 0;
            for kv in page.kvs() {
                entries.push(dec_json(kv.value())?);
            }
            if !page.more() {
                return Ok(entries);
            }
            if rev == 0 {
                rev = page
                    .header()
                    .ok_or_else(|| DbError::Storage(format!("etcd {ctx}: missing revision")))?
                    .revision();
            }
            cursor = page
                .kvs()
                .last()
                .ok_or_else(|| DbError::Storage(format!("etcd {ctx}: empty non-final page")))?
                .key()
                .to_vec();
            cursor.push(0);
        }
    }
    pub async fn connect(cfg: EtcdConfig, store: ObjectStoreClient) -> DbResult<Self> {
        Ok(Self {
            client: connect_etcd(&cfg).await?,
            store,
            keys: EtcdKeys::new(&cfg),
            cfg,
            voter_config: Default::default(),
            voters: Default::default(),
            proposal: Default::default(),
            last_manifest_path: SyncMutex::new(None),
            archive_cursor: Default::default(),
        })
    }
    async fn read_epoch_and_head(
        &self,
    ) -> DbResult<((Epoch, i64), (Option<ManifestEntryRef>, i64))> {
        let resp = self
            .client
            .clone()
            .txn(Txn::new().and_then([
                TxnOp::get(self.keys.meta_epoch(), None),
                TxnOp::get(self.keys.meta_manifest_head(), None),
            ]))
            .await
            .map_err(|e| map_etcd_err("txn read epoch+head", e))?;
        let mut ops = resp.op_responses().into_iter();
        let ep = match ops.next() {
            Some(TxnOpResponse::Get(g)) => g.kvs().first().map_or((0, 0), |kv| {
                (
                    kv.value_str().unwrap_or("0").parse().unwrap_or(0),
                    kv.mod_revision(),
                )
            }),
            _ => (0, 0),
        };
        let head = match ops.next() {
            Some(TxnOpResponse::Get(g)) => match g.kvs().first() {
                Some(kv) => (Some(dec_json(kv.value())?), kv.mod_revision()),
                None => (None, 0),
            },
            _ => (None, 0),
        };
        Ok((ep, head))
    }
    // BUG-92: removed cleanup_uncommitted_manifest on ambiguous gRPC timeout because a delayed
    // Raft proposal can still commit after GET returns old mod_revision; run_gc_cycle safely reaps orphans.
    // BUG-66: always verify ManifestEntryRef::content_digest before decoding.
    async fn load_manifest_ref(&self, href: &ManifestEntryRef) -> DbResult<Manifest> {
        let raw = self.store.get(&href.object_path).await?.ok_or_else(|| {
            DbError::Storage(format!("manifest blob missing: {}", href.object_path))
        })?;
        if let Some(exp) = href.content_digest
            && crate::coord::blob_digest(&raw) != exp
        {
            return Err(DbError::Corruption(format!(
                "manifest content digest mismatch for {}",
                href.object_path
            )));
        }
        Manifest::decode(&raw)
    }
    async fn stage_manifest_blob(
        &self,
        m: &Manifest,
        ep: Epoch,
    ) -> DbResult<(String, u64, Vec<u8>)> {
        let enc = m.encode()?;
        let (digest, path) = (
            crate::coord::blob_digest(&enc),
            epoch_manifest_path_unique(ep, m.manifest_id),
        );
        self.store.put(&path, enc).await?;
        let rj = enc_json(&ManifestEntryRef {
            manifest_id: m.manifest_id,
            writer_epoch: m.writer_epoch,
            lease_term: m.lease_term,
            object_path: path.clone(),
            last_flushed_wal_seq: m.last_flushed_wal_seq,
            last_flushed_ts: m.last_flushed_ts,
            content_digest: Some(digest),
        })?
        .to_vec();
        Ok((path, digest, rj))
    }
    // BUG-19 / BUG-71: shared guarded meta/wal/head put preventing head rewinds across publish/replicate/index_pages.
    pub(super) fn wal_head_put_op(&self, seq: u64, head_json: Vec<u8>) -> TxnOp {
        let log_end = prefix_end(self.keys.meta_wal_log_prefix().as_bytes())
            .unwrap_or_else(|| Bytes::from_static(&[0]));
        if let Some(next_seq) = seq.checked_add(1) {
            TxnOp::txn(
                Txn::new()
                    .when([
                        Compare::version(self.keys.meta_wal_log(next_seq), CompareOp::Equal, 0)
                            .with_range(log_end.to_vec()),
                    ])
                    .and_then([TxnOp::put(self.keys.meta_wal_head(), head_json, None)]),
            )
        } else {
            TxnOp::put(self.keys.meta_wal_head(), head_json, None)
        }
    }
    async fn prune_range_chunked(
        &self,
        mut start: Vec<u8>,
        stop: Vec<u8>,
        expected_epoch: Epoch,
        ctx: &str,
    ) -> DbResult<()> {
        const CHUNK: i64 = 1024;
        let mut cli = self.client.clone();
        loop {
            let page = cli
                .get(
                    start.clone(),
                    Some(
                        GetOptions::new()
                            .with_range(stop.clone())
                            .with_limit(CHUNK + 1)
                            .with_keys_only(),
                    ),
                )
                .await
                .map_err(|e| map_etcd_err(ctx, e))?;
            let end = page
                .kvs()
                .get(CHUNK as usize)
                .map_or_else(|| stop.clone(), |kv| kv.key().to_vec());
            let txn = Txn::new()
                .when([Compare::value(
                    self.keys.meta_epoch(),
                    CompareOp::Equal,
                    expected_epoch.to_string(),
                )])
                .and_then([TxnOp::delete(
                    start,
                    Some(DeleteOptions::new().with_range(end.clone())),
                )]);
            if !cli
                .txn(txn)
                .await
                .map_err(|e| map_etcd_err(ctx, e))?
                .succeeded()
            {
                return Err(DbError::WriterFenced);
            }
            if end == stop {
                break;
            }
            start = end;
        }
        Ok(())
    }
}
// BUG-94: preserve disjoint per-epoch WAL ranges instead of collapsing all spans of an epoch into (min, max).
pub fn merge_epoch_wal_history(
    existing: &[EpochWalRange],
    wal_refs: &[WalEntryRef],
) -> Vec<EpochWalRange> {
    let mut items: Vec<EpochWalRange> = existing
        .iter()
        .filter(|r| r.writer_epoch > 0 && r.first_wal_seq > 0 && r.last_wal_seq >= r.first_wal_seq)
        .cloned()
        .collect();
    for w in wal_refs {
        if w.writer_epoch > 0 && w.wal_seq > 0 {
            items.push(EpochWalRange {
                writer_epoch: w.writer_epoch,
                first_wal_seq: w.wal_seq,
                last_wal_seq: w.wal_seq,
            });
        }
    }
    items.sort_by_key(|r| (r.first_wal_seq, r.last_wal_seq, r.writer_epoch));
    let mut m = Manifest::initial();
    for r in items {
        m.record_epoch_wal_range(r.writer_epoch, r.first_wal_seq, r.last_wal_seq);
    }
    m.epoch_wal_history
}
fn parse_or_else_epoch_and_kv(resp: &etcd_client::TxnResponse) -> (Epoch, Option<(i64, Vec<u8>)>) {
    let ops = resp.op_responses();
    let mut it = ops.iter();
    let ep = match it.next() {
        Some(TxnOpResponse::Get(g)) => g
            .kvs()
            .first()
            .and_then(|kv| kv.value_str().ok()?.parse().ok())
            .unwrap_or(0),
        _ => 0,
    };
    let kv = match it.next() {
        Some(TxnOpResponse::Get(g)) => g
            .kvs()
            .first()
            .map(|kv| (kv.mod_revision(), kv.value().to_vec())),
        _ => None,
    };
    (ep, kv)
}
#[async_trait]
impl WalUploadBackend for EtcdMetadataBackend {
    async fn upload(
        &self,
        seg: &WalEntryRef,
        enc: Bytes,
        expected_epoch: Epoch,
    ) -> Result<WalEntryRef, ConditionalPutError> {
        let (digest, path) = (
            crate::coord::blob_digest(&enc),
            epoch_wal_path_unique(expected_epoch, seg.wal_seq),
        );
        self.store
            .put(&path, enc)
            .await
            .map_err(ConditionalPutError::Other)?;
        let mut s = seg.clone();
        s.object_path = path;
        s.content_digest = Some(digest);
        Ok(s)
    }
    async fn publish(
        &self,
        stamped: &WalEntryRef,
        expected_epoch: Epoch,
    ) -> Result<(), ConditionalPutError> {
        let (ref_json, log_key) = (
            enc_json(stamped)
                .map_err(ConditionalPutError::Other)?
                .to_vec(),
            self.keys.meta_wal_log(stamped.wal_seq),
        );
        let head_op = self.wal_head_put_op(stamped.wal_seq, ref_json.clone());
        let txn = Txn::new()
            .when([
                Compare::value(
                    self.keys.meta_epoch(),
                    CompareOp::Equal,
                    expected_epoch.to_string(),
                ),
                Compare::create_revision(log_key.as_str(), CompareOp::Equal, 0),
            ])
            .and_then([TxnOp::put(log_key.as_str(), ref_json, None), head_op])
            .or_else([
                TxnOp::get(self.keys.meta_epoch(), None),
                TxnOp::get(log_key.as_str(), None),
            ]);
        let resp = self
            .client
            .clone()
            .txn(txn)
            .await
            .map_err(|e| ConditionalPutError::Other(map_etcd_err("txn commit_wal", e)))?;
        if resp.succeeded() {
            return Ok(());
        }
        let (epoch, existing) = parse_or_else_epoch_and_kv(&resp);
        if let Some((_, val)) = existing {
            let canonical: WalEntryRef = dec_json(&val).map_err(ConditionalPutError::Other)?;
            if canonical.object_path != stamped.object_path {
                let _ = self.store.delete(&stamped.object_path).await;
            }
            if epoch == expected_epoch
                && canonical.writer_epoch == stamped.writer_epoch
                && canonical.wal_seq == stamped.wal_seq
                && canonical.max_ts == stamped.max_ts
                && canonical.content_digest == stamped.content_digest
            {
                return Ok(());
            }
        }
        Err(ConditionalPutError::AlreadyExists)
    }
}
#[async_trait]
impl MetadataCommitBackend for EtcdMetadataBackend {
    fn uses_epoch_paths(&self) -> bool {
        true
    }
    async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> {
        self.load_latest_manifest_after(0).await
    }
    async fn open_and_fence_manifest(
        &self,
        lease_term: u64,
        ha_lease_id: Option<i64>,
    ) -> DbResult<(Manifest, u64)> {
        let (mut cli, mut fenced_ep) = (self.client.clone(), None);
        for _ in 0..16 {
            let ((prev_ep, ep_rev), (prev_head, _)) = self.read_epoch_and_head().await?;
            if let Some(ref href) = prev_head
                && href.lease_term > 0
                && lease_term < href.lease_term
            {
                return Err(DbError::WriterFenced);
            }
            let next_ep = prev_ep.max(prev_head.as_ref().map_or(0, |h| h.writer_epoch)) + 1;
            let mut cmps = vec![Compare::mod_revision(
                self.keys.meta_epoch(),
                CompareOp::Equal,
                ep_rev,
            )];
            if self.voter_config.get().is_none() {
                cmps.push(Compare::create_revision(
                    self.keys.active_voters(),
                    CompareOp::Equal,
                    0,
                ));
            }
            if let Some(lid) = ha_lease_id {
                cmps.push(Compare::lease(
                    self.keys.ha_leader_claim(),
                    CompareOp::Equal,
                    lid,
                ));
            }
            if cli
                .txn(Txn::new().when(cmps).and_then([TxnOp::put(
                    self.keys.meta_epoch(),
                    next_ep.to_string(),
                    None,
                )]))
                .await
                .map_err(|e| map_etcd_err("txn fence_epoch", e))?
                .succeeded()
            {
                fenced_ep = Some(next_ep);
                break;
            }
            if self.voter_config.get().is_none()
                && !cli
                    .get(self.keys.active_voters(), None)
                    .await
                    .map_err(|e| map_etcd_err("check active voters", e))?
                    .kvs()
                    .is_empty()
            {
                return Err(DbError::Storage(
                    "active WAL voters required to recover or disable the direct log".into(),
                ));
            }
            if let Some(lid) = ha_lease_id
                && cli
                    .get(self.keys.ha_leader_claim(), None)
                    .await
                    .map_err(|e| map_etcd_err("check ha lease", e))?
                    .kvs()
                    .first()
                    .is_none_or(|kv| kv.lease() != lid)
            {
                return Err(DbError::WriterFenced);
            }
        }
        let next_ep = fenced_ep.ok_or(DbError::WriterFenced)?;
        self.recover_voters(next_ep, ha_lease_id).await?;
        let ((cur_ep, _), (prev_head, head_rev)) = self.read_epoch_and_head().await?;
        if cur_ep != next_ep {
            return Err(DbError::WriterFenced);
        }
        let next = match prev_head {
            None => Manifest {
                writer_epoch: next_ep,
                lease_term,
                ..Manifest::initial()
            },
            Some(href) => {
                if href.lease_term > 0 && lease_term < href.lease_term {
                    return Err(DbError::WriterFenced);
                }
                let mut prev = self.load_manifest_ref(&href).await?;
                prev.epoch_wal_history = merge_epoch_wal_history(
                    &prev.epoch_wal_history,
                    &self.list_wal_refs_after(prev.last_flushed_wal_seq).await?,
                );
                prev.manifest_id += 1;
                prev.writer_epoch = next_ep;
                prev.lease_term = prev.lease_term.max(lease_term);
                prev.prev_manifest_path = Some(href.object_path);
                prev
            }
        };
        let (path, _, rj) = self.stage_manifest_blob(&next, next.writer_epoch).await?;
        let mut cmps = vec![
            Compare::value(
                self.keys.meta_epoch(),
                CompareOp::Equal,
                next_ep.to_string(),
            ),
            Compare::mod_revision(self.keys.meta_manifest_head(), CompareOp::Equal, head_rev),
        ];
        if let Some(lid) = ha_lease_id {
            cmps.push(Compare::lease(
                self.keys.ha_leader_claim(),
                CompareOp::Equal,
                lid,
            ));
        }
        let resp = match cli
            .txn(Txn::new().when(cmps).and_then([
                TxnOp::put(self.keys.meta_manifest_head(), rj.clone(), None),
                TxnOp::put(self.keys.meta_manifest_log(next.manifest_id), rj, None),
            ]))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                // BUG-92: do not delete staged manifest blob on ambiguous transport/timeout error.
                return Err(map_etcd_err("txn publish_fenced_manifest", e));
            }
        };
        if resp.succeeded() {
            *self.last_manifest_path.lock() = Some((next.manifest_id, path));
            return Ok((next, resp.header().map_or(0, |h| h.revision() as u64)));
        }
        let _ = self.store.delete(&path).await;
        Err(DbError::WriterFenced)
    }
    async fn commit_manifest(
        &self,
        next: &Manifest,
        expected_epoch: Epoch,
        expected_rev: u64,
    ) -> Result<u64, ConditionalPutError> {
        // BUG-18 / BUG-89 / BUG-128: flush pending voter entries; classify `WriterFenced` as
        // `AlreadyExists` so the primary fences immediately even before the new leader commits manifest `m+1`.
        if let Some(g) = self.voters.get()
            && next.last_flushed_wal_seq > g.indexed()
        {
            self.flush_voters().await.map_err(direct::classify)?;
            let idx = g.indexed();
            if next.last_flushed_wal_seq > idx
                && (g.has_pending() || next.last_flushed_wal_seq > idx.saturating_add(1))
            {
                return Err(ConditionalPutError::AlreadyExists);
            }
        }
        let mut to_store = next.clone();
        if let Some((pid, pp)) = self.last_manifest_path.lock().clone()
            && pid.saturating_add(1) == to_store.manifest_id
        {
            to_store.prev_manifest_path = Some(pp);
        }
        let (path, digest, rj) = self
            .stage_manifest_blob(&to_store, expected_epoch)
            .await
            .map_err(ConditionalPutError::Other)?;
        let txn = Txn::new()
            .when([
                Compare::value(
                    self.keys.meta_epoch(),
                    CompareOp::Equal,
                    expected_epoch.to_string(),
                ),
                Compare::mod_revision(
                    self.keys.meta_manifest_head(),
                    CompareOp::Equal,
                    expected_rev as i64,
                ),
            ])
            .and_then([
                TxnOp::put(self.keys.meta_manifest_head(), rj.clone(), None),
                TxnOp::put(self.keys.meta_manifest_log(to_store.manifest_id), rj, None),
            ])
            .or_else([
                TxnOp::get(self.keys.meta_epoch(), None),
                TxnOp::get(self.keys.meta_manifest_head(), None),
            ]);
        let resp = match self.client.clone().txn(txn).await {
            Ok(r) => r,
            Err(e) => {
                // BUG-92: do not delete staged manifest blob on ambiguous transport/timeout error.
                return Err(ConditionalPutError::Other(map_etcd_err(
                    "txn commit_manifest",
                    e,
                )));
            }
        };
        if resp.succeeded() {
            *self.last_manifest_path.lock() = Some((to_store.manifest_id, path));
            return Ok(resp.header().map_or(0, |h| h.revision() as u64));
        }
        let (ep, kv) = parse_or_else_epoch_and_kv(&resp);
        if ep == expected_epoch
            && let Some((mrev, val)) = kv
            && let Ok(ex) = serde_json::from_slice::<ManifestEntryRef>(&val)
            && ex.manifest_id == to_store.manifest_id
            && ex.writer_epoch == to_store.writer_epoch
            && ex.content_digest == Some(digest)
        {
            if ex.object_path != path {
                let _ = self.store.delete(&path).await;
            }
            *self.last_manifest_path.lock() = Some((ex.manifest_id, ex.object_path));
            return Ok(mrev as u64);
        }
        let _ = self.store.delete(&path).await;
        Err(ConditionalPutError::AlreadyExists)
    }
    async fn load_latest_manifest_after(&self, after_id: u64) -> DbResult<Option<Manifest>> {
        let resp = self
            .client
            .clone()
            .get(self.keys.meta_manifest_head(), None)
            .await
            .map_err(|e| map_etcd_err("get manifest/head", e))?;
        let Some(kv) = resp.kvs().first() else {
            return Ok(None);
        };
        let href: ManifestEntryRef = dec_json(kv.value())?;
        if href.manifest_id <= after_id {
            return Ok(None);
        }
        Ok(Some(self.load_manifest_ref(&href).await?))
    }
    async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> {
        let p = self.keys.meta_manifest_log_prefix();
        self.list_index(p.clone(), p, "list manifest/log").await
    }
    fn replicated_backend(&self) -> Option<&dyn crate::coord::ReplicatedWal> {
        Some(self)
    }
    async fn pitr_barrier(&self) -> DbResult<()> {
        self.wait_voter_index().await
    }
    fn wal_upload_backend(&self) -> Option<&dyn WalUploadBackend> {
        Some(self)
    }
    async fn commit_wal_segment(
        &self,
        entry: &WalEntryRef,
        bytes: Bytes,
        epoch: Epoch,
    ) -> Result<(), ConditionalPutError> {
        self.flush_voters().await.map_err(direct::classify)?;
        let uploaded = self.upload(entry, bytes, epoch).await?;
        self.publish(&uploaded, epoch).await?;
        if let Some(g) = self.voters.get() {
            g.indexed_through(entry.wal_seq).map_err(direct::classify)?;
        }
        Ok(())
    }
    async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
        let Some(first) = after_seq.checked_add(1) else {
            return Ok(Vec::new());
        };
        self.list_index(
            self.keys.meta_wal_log(first),
            self.keys.meta_wal_log_prefix(),
            "list wal/log",
        )
        .await
    }
    async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> {
        self.client
            .clone()
            .get(self.keys.meta_wal_log(seq), None)
            .await
            .map_err(|e| map_etcd_err("get wal/log", e))?
            .kvs()
            .first()
            .map(|kv| dec_json(kv.value()))
            .transpose()
    }
    async fn prune_wal_index_le(&self, max_wal_seq: u64, expected_epoch: Epoch) -> DbResult<()> {
        let pending = self
            .client
            .clone()
            .get(
                self.keys.pending(0),
                Some(
                    GetOptions::new()
                        .with_range(self.keys.pending(max_wal_seq.saturating_add(1)))
                        .with_limit(1)
                        .with_keys_only(),
                ),
            )
            .await
            .map_err(|e| map_etcd_err("check pending archive", e))?;
        if !pending.kvs().is_empty() {
            return Err(DbError::Storage("WAL archive still pending".into()));
        }
        self.prune_range_chunked(
            self.keys.meta_wal_log(0).into_bytes(),
            self.keys
                .meta_wal_log(max_wal_seq.saturating_add(1))
                .into_bytes(),
            expected_epoch,
            "txn prune wal/log",
        )
        .await
    }
    async fn prune_manifest_index_le(&self, max_mid: u64, expected_epoch: Epoch) -> DbResult<()> {
        if max_mid > 0 {
            self.prune_range_chunked(
                self.keys.meta_manifest_log(0).into_bytes(),
                self.keys
                    .meta_manifest_log(max_mid.saturating_add(1))
                    .into_bytes(),
                expected_epoch,
                "txn prune manifest/log",
            )
            .await?;
        }
        Ok(())
    }
    async fn metadata_heads(&self) -> DbResult<Option<(u64, u64)>> {
        let resp = self
            .client
            .clone()
            .txn(Txn::new().and_then([
                TxnOp::get(self.keys.meta_manifest_head(), None),
                TxnOp::get(self.keys.meta_wal_head(), None),
            ]))
            .await
            .map_err(|e| map_etcd_err("read metadata heads", e))?;
        let ops = resp.op_responses();
        let [TxnOpResponse::Get(m), TxnOpResponse::Get(w)] = ops.as_slice() else {
            return Err(DbError::Storage("incomplete metadata head response".into()));
        };
        Ok(Some((
            m.kvs()
                .first()
                .map(|kv| dec_json::<ManifestEntryRef>(kv.value()))
                .transpose()?
                .map_or(0, |m| m.manifest_id),
            w.kvs()
                .first()
                .map(|kv| dec_json::<WalEntryRef>(kv.value()))
                .transpose()?
                .map_or(0, |w| w.wal_seq),
        )))
    }
    async fn watch_metadata_notify(
        &self,
        shutdown_rx: watch::Receiver<bool>,
    ) -> DbResult<Option<mpsc::Receiver<()>>> {
        let init = self
            .client
            .clone()
            .get(
                self.keys.meta_prefix(),
                Some(
                    GetOptions::new()
                        .with_prefix()
                        .with_keys_only()
                        .with_limit(1),
                ),
            )
            .await
            .map_err(|e| map_etcd_err("init watch meta/", e))?;
        let ((tx, rx), rev) = (mpsc::channel(1), init.header().map_or(0, |h| h.revision()));
        for k in [self.keys.meta_wal_head(), self.keys.meta_manifest_head()] {
            spawn_etcd_watcher(
                self.client.clone(),
                k,
                rev,
                shutdown_rx.clone(),
                WatchMode::MetaNotify(tx.clone()),
            );
        }
        Ok(Some(rx))
    }
}
pub async fn bootstrap_etcd_from_object_store_impl(
    store_cfg: &ObjectStoreConfig,
    etcd_cfg: &EtcdConfig,
    force: bool,
) -> DbResult<CoordBootstrapReport> {
    let (store, mut cli, keys) = (
        ObjectStoreClient::offline_source(store_cfg)?,
        connect_etcd(etcd_cfg).await?,
        EtcdKeys::new(etcd_cfg),
    );
    if !force
        && !cli
            .get(keys.meta_epoch(), None)
            .await
            .map_err(|e| map_etcd_err("check existing epoch", e))?
            .kvs()
            .is_empty()
    {
        return Err(DbError::Storage(format!(
            "etcd coordinator keyspace '{}' is already initialized (pass --force to overwrite)",
            keys.base
        )));
    }
    // BUG-71: validate and load the full source store BEFORE wiping live etcd keyspace on --force.
    let (m_paths, w_paths) = discover_offline_history(&store).await?;
    if m_paths.is_empty() {
        return Err(DbError::Storage(
            "source object store has no manifest to bootstrap".into(),
        ));
    }
    let m_loaded: Vec<(u64, String, Manifest)> = stream::iter(m_paths)
        .map(|(id, path)| {
            let s = store.clone();
            async move {
                s.get(&path)
                    .await?
                    .map(|r| Manifest::decode(&r).map(|m| (id, path, m)))
                    .transpose()
            }
        })
        .buffered(32)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<DbResult<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect();
    let Some((latest_mid, latest_mpath, latest_m)) = m_loaded.last().cloned() else {
        return Err(DbError::Storage(
            "source object store has no manifest to bootstrap".into(),
        ));
    };
    let w_loaded: Vec<WalEntryRef> = stream::iter(w_paths)
        .map(|(seq, path)| {
            let s = store.clone();
            async move {
                s.get_wal(&path)
                    .await?
                    .map(|r| {
                        let d = crate::coord::blob_digest(&r);
                        WalSegment::decode(&r).map(|seg| WalEntryRef {
                            wal_seq: seq,
                            writer_epoch: seg.writer_epoch,
                            max_ts: seg.max_ts,
                            commit_unix_ms: seg.commit_unix_ms,
                            object_path: path,
                            is_fence_marker: seg.is_fence_marker,
                            content_digest: Some(d),
                        })
                    })
                    .transpose()
            }
        })
        .buffered(32)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<DbResult<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect();
    let ha_term = latest_m
        .lease_term
        .max(LeaseCoordinator::new(store).latest_claimed_term().await?);
    if force {
        cli.delete(
            format!("{}/", keys.base),
            Some(DeleteOptions::new().with_prefix()),
        )
        .await
        .map_err(|e| map_etcd_err("wipe keyspace", e))?;
    }
    let mut log_ops: Vec<(String, Vec<u8>)> = Vec::with_capacity(m_loaded.len() + w_loaded.len());
    for (id, path, m) in &m_loaded {
        log_ops.push((
            keys.meta_manifest_log(*id),
            enc_json(&ManifestEntryRef {
                manifest_id: *id,
                writer_epoch: m.writer_epoch,
                lease_term: m.lease_term,
                object_path: path.clone(),
                last_flushed_wal_seq: m.last_flushed_wal_seq,
                last_flushed_ts: m.last_flushed_ts,
                content_digest: None,
            })?
            .to_vec(),
        ));
    }
    let mut latest_wal_seq = latest_m.last_flushed_wal_seq;
    for w in &w_loaded {
        log_ops.push((keys.meta_wal_log(w.wal_seq), enc_json(w)?.to_vec()));
        latest_wal_seq = latest_wal_seq.max(w.wal_seq);
    }
    let bs_txn = || {
        if force {
            Txn::new()
        } else {
            Txn::new().when([Compare::create_revision(
                keys.meta_epoch(),
                CompareOp::Equal,
                0,
            )])
        }
    };
    for chunk in log_ops.chunks(128) {
        let resp = cli
            .txn(
                bs_txn().and_then(
                    chunk
                        .iter()
                        .map(|(k, v)| TxnOp::put(k.as_str(), v.clone(), None))
                        .collect::<Vec<_>>(),
                ),
            )
            .await
            .map_err(|e| map_etcd_err("bootstrap log txn", e))?;
        if !force && !resp.succeeded() {
            return Err(DbError::Storage(format!(
                "etcd coordinator keyspace '{}' was concurrently initialized during bootstrap",
                keys.base
            )));
        }
    }
    let mut head_ops = vec![(
        keys.meta_manifest_head(),
        enc_json(&ManifestEntryRef {
            manifest_id: latest_mid,
            writer_epoch: latest_m.writer_epoch,
            lease_term: latest_m.lease_term,
            object_path: latest_mpath,
            last_flushed_wal_seq: latest_m.last_flushed_wal_seq,
            last_flushed_ts: latest_m.last_flushed_ts,
            content_digest: None,
        })?
        .to_vec(),
    )];
    if let Some(lw) = w_loaded.last() {
        head_ops.push((keys.meta_wal_head(), enc_json(lw)?.to_vec()));
    }
    if ha_term > 0 {
        head_ops.push((keys.ha_term(), ha_term.to_string().into_bytes()));
    }
    head_ops.push((
        keys.meta_epoch(),
        latest_m.writer_epoch.to_string().into_bytes(),
    ));
    let final_resp = cli
        .txn(
            bs_txn().and_then(
                head_ops
                    .iter()
                    .map(|(k, v)| TxnOp::put(k.as_str(), v.clone(), None))
                    .collect::<Vec<_>>(),
            ),
        )
        .await
        .map_err(|e| map_etcd_err("bootstrap head txn", e))?;
    if !force && !final_resp.succeeded() {
        return Err(DbError::Storage(format!(
            "etcd coordinator keyspace '{}' was concurrently initialized during bootstrap",
            keys.base
        )));
    }
    Ok(CoordBootstrapReport {
        writer_epoch: latest_m.writer_epoch,
        manifest_id: latest_mid,
        manifests_registered: m_loaded.len(),
        wals_registered: w_loaded.len(),
        latest_wal_seq,
    })
}
