mod direct;
mod renewal;
mod replicated;
use std::collections::{BTreeMap, HashMap}; use std::sync::Arc; use std::sync::atomic::Ordering;
use std::time::{Duration, Instant}; use async_trait::async_trait; use bytes::Bytes;
use etcd_client::{Certificate, Client, Compare, CompareOp, ConnectOptions, DeleteOptions, EventType, GetOptions, Identity, PutOptions, SortOrder, SortTarget, TlsOptions, Txn, TxnOp, TxnOpResponse, WatchOptions};
use futures::stream::{self, StreamExt}; use parking_lot::Mutex as SyncMutex; use simpledb_common::codec::prefix_end;
use simpledb_common::config::{EtcdConfig, ObjectStoreConfig}; use simpledb_common::{DbError, DbResult, Epoch, dec_json, enc_json};
use tokio::sync::{mpsc, watch};
use crate::coord::{LeaseDeadline, ClaimedLease, CoordBootstrapReport, LeaseBackend, LeaseWatchEvent, ManifestEntryRef, MetadataCommitBackend, WalUploadBackend, WalEntryRef};
use crate::lease::{LeaseCoordinator, LeaseRecord};
use crate::manifest::{EpochWalRange, Manifest, epoch_manifest_path_unique, parse_epoch_manifest_path, parse_manifest_id};
use crate::pitr::discover_offline_epoch_history; use crate::store::{ConditionalPutError, ObjectStoreClient};
use crate::wal::{WalSegment, epoch_wal_path_unique, parse_wal_seq};
#[derive(Clone)] struct EtcdKeys { base: String } impl EtcdKeys {
    fn new(cfg: &EtcdConfig) -> Self { Self { base: format!("{}/{}", cfg.prefix.trim_end_matches('/'), cfg.cell_id.trim_matches('/')) } }
    fn k(&self, suffix: &str) -> String { format!("{}/{suffix}", self.base) } fn ha_term(&self) -> String { self.k("ha/term") }
    fn ha_leader_claim(&self) -> String { self.k("ha/leader_claim") } fn ha_leader(&self) -> String { self.k("ha/leader") }
    fn meta_epoch(&self) -> String { self.k("meta/epoch") } fn meta_manifest_head(&self) -> String { self.k("meta/manifest/head") }
    fn meta_manifest_log_prefix(&self) -> String { self.k("meta/manifest/log/") }
    fn meta_manifest_log(&self, id: u64) -> String { format!("{}/meta/manifest/log/{id:020}", self.base) }
    fn meta_wal_head(&self) -> String { self.k("meta/wal/head") } fn meta_wal_log_prefix(&self) -> String { self.k("meta/wal/log/") }
    fn meta_wal_log(&self, seq: u64) -> String { format!("{}/meta/wal/log/{seq:020}", self.base) }
    fn meta_prefix(&self) -> String { self.k("meta/") } }
fn map_etcd_err(ctx: &str, e: etcd_client::Error) -> DbError { DbError::Storage(format!("etcd {ctx}: {e}")) }
pub async fn connect_etcd(cfg: &EtcdConfig) -> DbResult<Client> {
    if cfg.endpoints.is_empty() { return Err(DbError::Storage("etcd endpoints list cannot be empty".into())); }
    let mut opts = ConnectOptions::new().with_connect_timeout(Duration::from_millis(cfg.connect_timeout_ms.max(500))).with_timeout(Duration::from_millis(cfg.request_timeout_ms.max(500))).with_keep_alive(Duration::from_secs(10), Duration::from_secs(5)).with_keep_alive_while_idle(true);
    if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) { opts = opts.with_user(u.clone(), p.clone()); }
    if let Some(ref ct) = cfg.tls { let (ca, id) = ct.load_pem_parts()?; let mut tls = TlsOptions::new();
        if let Some(pem) = ca { tls = tls.ca_certificate(Certificate::from_pem(pem)); }
        if let Some((cert, key)) = id { tls = tls.identity(Identity::from_pem(cert, key)); } opts = opts.with_tls(tls); }
    Client::connect(&cfg.endpoints, Some(opts)).await.map_err(|e| map_etcd_err("connect", e)) }
/// Pick live client endpoints for a takeover attempt. This never changes Raft
/// membership. Re-probe the original configuration on the next attempt.
pub async fn promotion_endpoints(cfg: &EtcdConfig) -> Option<EtcdConfig> {
    if cfg.endpoints.len() < 2 { return None; }
    let checks = cfg.endpoints.clone().into_iter().map(|endpoint| {
        let mut single = cfg.clone();
        single.endpoints = vec![endpoint.clone()];
        async move {
            let probe = async {
                let mut client = connect_etcd(&single).await.ok()?;
                client.status().await.ok()?;
                Some(endpoint)
            };
            tokio::time::timeout(Duration::from_millis(400), probe).await.ok().flatten()
        }
    });
    let endpoints: Vec<_> = futures::future::join_all(checks).await.into_iter().flatten().collect();
    if endpoints.is_empty() || endpoints.len() == cfg.endpoints.len() { return None; }
    Some(EtcdConfig { endpoints, ..cfg.clone() })
}

enum WatchMode { Leader(watch::Sender<Option<LeaseRecord>>), Failover(mpsc::Sender<LeaseWatchEvent>), MetaNotify(mpsc::Sender<()>) }
async fn sleep_or_exit(rx: &mut watch::Receiver<bool>, ms: u64) -> bool {
    tokio::select! { res = rx.changed() => res.is_err() || *rx.borrow(), _ = tokio::time::sleep(Duration::from_millis(ms)) => false } }
fn spawn_etcd_watcher(mut cli: Client, key: String, mut last_rev: i64, mut shutdown_rx: watch::Receiver<bool>, mode: WatchMode) {
    tokio::spawn(async move { let mut first = true; loop { if *shutdown_rx.borrow() { break; }
            if !first { match cli.get(key.as_str(), None).await {
            Ok(full) => { last_rev = full.header().map_or(0, |h| h.revision()); match &mode {
            WatchMode::Leader(tx) => { let cur = full.kvs().first().and_then(|kv| serde_json::from_slice::<LeaseRecord>(kv.value()).ok()); if *tx.borrow() != cur { let _ = tx.send(cur); } }
            WatchMode::Failover(tx) => if full.kvs().is_empty() { let _ = tx.try_send(LeaseWatchEvent::ExpiredOrDeleted); },
            WatchMode::MetaNotify(tx) => { let _ = tx.try_send(()); } } }
            Err(_) => { if sleep_or_exit(&mut shutdown_rx, 150).await { break; } continue; } } } first = false;
            let mut wopts = WatchOptions::new();
            if last_rev > 0 { wopts = wopts.with_start_revision(last_rev + 1); }
            let Ok(mut stream) = cli.watch(key.as_str(), Some(wopts)).await else { if sleep_or_exit(&mut shutdown_rx, 200).await { break; } continue; };
            loop { tokio::select! { res = shutdown_rx.changed() => if res.is_err() || *shutdown_rx.borrow() { return; },
            msg = stream.message() => match msg { Ok(Some(resp)) => { if resp.canceled() { break; }
            if let Some(h) = resp.header() && h.revision() > 0 { last_rev = h.revision(); } match &mode {
            WatchMode::Leader(tx) => for ev in resp.events() { match ev.event_type() {
            EventType::Put => if let Some(kv) = ev.kv() && let Ok(rec) = serde_json::from_slice::<LeaseRecord>(kv.value()) { let _ = tx.send(Some(rec)); },
            EventType::Delete => { let _ = tx.send(None); } } }, WatchMode::Failover(tx) => for ev in resp.events() {
            match ev.event_type() { EventType::Delete => { let _ = tx.try_send(LeaseWatchEvent::ExpiredOrDeleted); }
            EventType::Put => if let Some(kv) = ev.kv() && let Ok(rec) = serde_json::from_slice::<LeaseRecord>(kv.value()) { let _ = tx.try_send(LeaseWatchEvent::Updated(rec)); },
            } },
            WatchMode::MetaNotify(tx) => if !resp.events().is_empty() { let _ = tx.try_send(()); },
            } } _ => { if sleep_or_exit(&mut shutdown_rx, 150).await { return; } break; } } } } } }); }
struct ActiveKeeper { deadline: Arc<LeaseDeadline>, stop_tx: watch::Sender<bool> }
impl ActiveKeeper { fn is_healthy(&self) -> bool { self.deadline.get() > Instant::now() } }
impl Drop for ActiveKeeper {
    fn drop(&mut self) {
        self.deadline.expire();
        let _ = self.stop_tx.send(true);
    }
}
pub struct EtcdLeaseBackend { client: Client, cfg: EtcdConfig, keys: EtcdKeys, keepers: Arc<SyncMutex<HashMap<i64, ActiveKeeper>>> }
impl EtcdLeaseBackend {
    pub async fn connect(cfg: EtcdConfig) -> DbResult<Self> { Ok(Self { keys: EtcdKeys::new(&cfg), client: connect_etcd(&cfg).await?, cfg, keepers: Arc::new(SyncMutex::new(HashMap::new())) }) }
    fn stop_keeper(&self, lease_id: i64) { self.keepers.lock().remove(&lease_id); }
    async fn put_leader_if_held(&self, lease_id: i64, rec: &LeaseRecord, ctx: &str) -> DbResult<bool> {
        let txn = Txn::new().when([Compare::lease(self.keys.ha_leader_claim(), CompareOp::Equal, lease_id), Compare::value(self.keys.ha_term(), CompareOp::Equal, rec.term.to_string())]).and_then([TxnOp::put(self.keys.ha_leader(), enc_json(rec)?.to_vec(), Some(PutOptions::new().with_lease(lease_id)))]);
        Ok(self.client.clone().txn(txn).await.map_err(|e| map_etcd_err(ctx, e))?.succeeded()) } }
#[async_trait] impl LeaseBackend for EtcdLeaseBackend {
    async fn try_claim_term_only(&self, leader_id: String, advertise_url: String, writer_epoch: Epoch, ttl_ms: u64) -> DbResult<Option<ClaimedLease>> {
        let ttl_ms = ttl_ms.max(2_000); let mut cli = self.client.clone();
        let claimed_at = Instant::now();
        let lease_id = cli.lease_grant(ttl_ms.div_ceil(1000).max(2) as i64, None).await.map_err(|e| map_etcd_err("lease_grant", e))?.id();
        let (term_key, claim_key, leader_key) = (self.keys.ha_term(), self.keys.ha_leader_claim(), self.keys.ha_leader());
        let term_resp = match cli.get(term_key.as_str(), None).await { Ok(r) => r, Err(e) => { let _ = cli.lease_revoke(lease_id).await; return Err(map_etcd_err("get ha/term", e)); } };
        let (cur_term, term_mod_rev) = term_resp.kvs().first().map_or((0, 0), |kv| (kv.value_str().unwrap_or("0").parse().unwrap_or(0), kv.mod_revision()));
        let rec = LeaseRecord { term: cur_term + 1, lease_seq: 1, leader_id, advertise_url, writer_epoch, ttl_ms };
        let claim_json = match enc_json(&rec) { Ok(b) => b.to_vec(), Err(e) => { let _ = cli.lease_revoke(lease_id).await; return Err(e); } };
        let txn = Txn::new().when([Compare::create_revision(claim_key.as_str(), CompareOp::Equal, 0), Compare::mod_revision(term_key.as_str(), CompareOp::Equal, term_mod_rev)]).and_then([TxnOp::put(term_key.as_str(), rec.term.to_string(), None), TxnOp::put(claim_key.as_str(), claim_json, Some(PutOptions::new().with_lease(lease_id))), TxnOp::delete(leader_key.as_str(), None)]);
        let resp = match cli.txn(txn).await { Ok(r) => r, Err(e) => { let _ = cli.lease_revoke(lease_id).await; return Err(map_etcd_err("txn claim_term", e)); } };
        if !resp.succeeded() { let _ = cli.lease_revoke(lease_id).await; return Ok(None); }
        if let Err(e) = self.start_keeper(lease_id, ttl_ms, claimed_at).await { let _ = cli.lease_revoke(lease_id).await; return Err(e); }
        Ok(Some(ClaimedLease { record: rec, backend_lease_id: Some(lease_id), claimed_at })) }
    async fn publish_lease(&self, claimed: &mut ClaimedLease) -> DbResult<bool> {
        let Some(lid) = claimed.backend_lease_id else { return Ok(false); };
        let pub_started = Instant::now();
        let ok = self.put_leader_if_held(lid, &claimed.record, "txn publish_lease").await?;
        if ok { claimed.claimed_at = pub_started; }
        Ok(ok) }
    async fn renew_lease(&self, claimed: &mut ClaimedLease, writer_epoch: Epoch) -> DbResult<bool> {
        let Some(lid) = claimed.backend_lease_id else { return Ok(false); };
        let kstate = self.keepers.lock().get(&lid).map(ActiveKeeper::is_healthy); match kstate {
            Some(false) => { self.stop_keeper(lid); return Ok(false); } None => self.start_keeper(lid, claimed.record.ttl_ms, claimed.claimed_at).await?,
            Some(true) => {} }
        let mut next = claimed.record.clone();
        next.lease_seq += 1;
        next.writer_epoch = writer_epoch;
        if self.renew_if_held(lid, &claimed.record, &next).await? {
            claimed.record = next;
            Ok(true)
        } else {
            self.stop_keeper(lid);
            Ok(false)
        }
    }
    fn fence_deadline(&self, claimed: &ClaimedLease) -> Option<Instant> {
        let lid = claimed.backend_lease_id?;
        Some(self.keepers.lock().get(&lid).map_or_else(Instant::now, |k| k.deadline.get()))
    }
    fn shared_fence_deadline(&self, claimed: &ClaimedLease) -> Option<Arc<LeaseDeadline>> {
        let lid = claimed.backend_lease_id?;
        self.keepers.lock().get(&lid).map(|k| k.deadline.clone())
    }
    async fn revoke_lease(&self, claimed: &ClaimedLease) -> DbResult<()> {
        if let Some(lid) = claimed.backend_lease_id { self.stop_keeper(lid); let _ = self.client.clone().lease_revoke(lid).await; } Ok(()) }
    async fn read_published_lease(&self) -> DbResult<Option<LeaseRecord>> {
        self.client.clone().get(self.keys.ha_leader(), None).await.map_err(|e| map_etcd_err("get ha/leader", e))?.kvs().first().map(|kv| dec_json(kv.value())).transpose()
        } async fn read_lease(&self) -> DbResult<Option<LeaseRecord>> {
        if let Some(rec) = self.read_published_lease().await? { return Ok(Some(rec)); }
        self.client.clone().get(self.keys.ha_leader_claim(), None).await.map_err(|e| map_etcd_err("get ha/leader_claim", e))?.kvs().first().map(|kv| dec_json(kv.value())).transpose()
        } async fn watch_published_lease(&self, shutdown_rx: watch::Receiver<bool>) -> DbResult<watch::Receiver<Option<LeaseRecord>>> {
        let key = self.keys.ha_leader();
        let init = self.client.clone().get(key.as_str(), None).await.map_err(|e| map_etcd_err("init get ha/leader", e))?;
        let (tx, rx) = watch::channel(init.kvs().first().and_then(|kv| serde_json::from_slice::<LeaseRecord>(kv.value()).ok()));
        spawn_etcd_watcher(self.client.clone(), key, init.header().map_or(0, |h| h.revision()), shutdown_rx, WatchMode::Leader(tx));
        Ok(rx) }
    async fn subscribe_failover_trigger(&self, shutdown_rx: watch::Receiver<bool>) -> DbResult<Option<mpsc::Receiver<LeaseWatchEvent>>> {
        let key = self.keys.ha_leader_claim();
        let init = self.client.clone().get(key.as_str(), None).await.map_err(|e| map_etcd_err("init get ha/leader_claim", e))?;
        let (tx, rx) = mpsc::channel(32);
        spawn_etcd_watcher(self.client.clone(), key, init.header().map_or(0, |h| h.revision()), shutdown_rx, WatchMode::Failover(tx));
        Ok(Some(rx)) } }
pub struct EtcdMetadataBackend {
    client: Client, store: ObjectStoreClient, keys: EtcdKeys,
    cfg: EtcdConfig,
    proposal: SyncMutex<replicated::ProposalRoute>,
    voter_config: std::sync::OnceLock<(simpledb_common::config::WalVoters, bool)>,
    voters: std::sync::OnceLock<crate::wal_voter::Group>,
    last_manifest_path: SyncMutex<Option<(u64, String)>>,
    archive_cursor: std::sync::atomic::AtomicU64,
}
impl EtcdMetadataBackend {
    async fn list_index<T: serde::de::DeserializeOwned>(
        &self, first: String, prefix: String, context: &str,
    ) -> DbResult<Vec<T>> {
        // etcd-client exposes the gRPC status but does not re-export tonic::Code.
        const GRPC_UNAVAILABLE: i32 = 14;
        let mut client = self.client.clone();
        let end = prefix_end(prefix.as_bytes()).unwrap_or_else(|| Bytes::from_static(&[0]));
        let mut cursor = first.as_bytes().to_vec();
        let mut entries = Vec::new();
        let mut revision = 0;
        let mut limit = 256;
        let mut restarted = false;
        let mut transient_retries = 0;
        loop {
            // Pin the first page's revision so concurrent pruning cannot leave a hole.
            let options = GetOptions::new().with_range(end.to_vec()).with_limit(limit)
                .with_sort(SortTarget::Key, SortOrder::Ascend).with_revision(revision);
            let page = match client.get(cursor.clone(), Some(options)).await {
                Ok(page) => page,
                Err(etcd_client::Error::GRpcStatus(status))
                    if limit > 1 && status.message().contains("decoded message length too large") => {
                    limit /= 2;
                    continue;
                }
                Err(etcd_client::Error::GRpcStatus(status))
                    if revision > 0 && !restarted && status.message().contains("required revision has been compacted") => {
                    entries.clear();
                    cursor = first.as_bytes().to_vec();
                    revision = 0;
                    restarted = true;
                    continue;
                }
                // A balanced client may pick the failed member during takeover. Retry this
                // read at the same revision and cursor without discarding earlier pages.
                Err(etcd_client::Error::GRpcStatus(status))
                    if status.code() as i32 == GRPC_UNAVAILABLE && transient_retries < 6 => {
                    tokio::time::sleep(Duration::from_millis(10 << transient_retries)).await;
                    transient_retries += 1;
                    continue;
                }
                Err(e) => return Err(map_etcd_err(context, e)),
            };
            transient_retries = 0;
            for kv in page.kvs() {
                entries.push(dec_json(kv.value())?);
            }
            if !page.more() { return Ok(entries); }
            if revision == 0 {
                revision = page.header().ok_or_else(|| DbError::Storage(format!("etcd {context}: missing revision")))?.revision();
            }
            let last = page.kvs().last().ok_or_else(|| DbError::Storage(format!("etcd {context}: empty non-final page")))?;
            cursor = last.key().to_vec();
            cursor.push(0);
        }
    }
    pub async fn connect(cfg: EtcdConfig, store: ObjectStoreClient) -> DbResult<Self> {
        Ok(Self { client: connect_etcd(&cfg).await?, store, keys: EtcdKeys::new(&cfg),
            cfg, voter_config: Default::default(), voters: Default::default(), proposal: Default::default(),
            last_manifest_path: SyncMutex::new(None), archive_cursor: Default::default() })
    }
    async fn read_epoch_and_head(&self) -> DbResult<((Epoch, i64), (Option<ManifestEntryRef>, i64))> {
        let resp = self.client.clone().txn(Txn::new().and_then([TxnOp::get(self.keys.meta_epoch(), None), TxnOp::get(self.keys.meta_manifest_head(), None)])).await.map_err(|e| map_etcd_err("txn read epoch+head", e))?;
        let mut ops = resp.op_responses().into_iter();
        let ep = match ops.next() { Some(TxnOpResponse::Get(g)) => g.kvs().first().map_or((0, 0), |kv| (kv.value_str().unwrap_or("0").parse().unwrap_or(0), kv.mod_revision())), _ => (0, 0) };
        let head = match ops.next() { Some(TxnOpResponse::Get(g)) => match g.kvs().first() { Some(kv) => (Some(dec_json(kv.value())?), kv.mod_revision()), None => (None, 0) }, _ => (None, 0) };
        Ok((ep, head)) } }
fn merge_epoch_wal_history(existing: &[EpochWalRange], wal_refs: &[WalEntryRef]) -> Vec<EpochWalRange> {
    let mut by_ep: BTreeMap<Epoch, (u64, u64)> = BTreeMap::new();
    for r in existing { by_ep.entry(r.writer_epoch).and_modify(|(f, l)| { *f = (*f).min(r.first_wal_seq); *l = (*l).max(r.last_wal_seq); }).or_insert((r.first_wal_seq, r.last_wal_seq)); }
    for w in wal_refs { if w.writer_epoch > 0 { by_ep.entry(w.writer_epoch).and_modify(|(f, l)| { *f = (*f).min(w.wal_seq); *l = (*l).max(w.wal_seq); }).or_insert((w.wal_seq, w.wal_seq)); } }
    by_ep.into_iter().map(|(writer_epoch, (first_wal_seq, last_wal_seq))| EpochWalRange { writer_epoch, first_wal_seq, last_wal_seq }).collect()
    }
fn parse_or_else_epoch_and_kv(resp: &etcd_client::TxnResponse) -> (Epoch, Option<(i64, Vec<u8>)>) { let op_resps = resp.op_responses();
    let mut ops = op_resps.iter();
    let ep = match ops.next() { Some(TxnOpResponse::Get(g)) => g.kvs().first().and_then(|kv| kv.value_str().ok()?.parse().ok()).unwrap_or(0), _ => 0 };
    let kv = match ops.next() { Some(TxnOpResponse::Get(g)) => g.kvs().first().map(|kv| (kv.mod_revision(), kv.value().to_vec())), _ => None };
    (ep, kv) }
#[async_trait]
impl WalUploadBackend for EtcdMetadataBackend {
    async fn upload(&self, seg_meta: &WalEntryRef, encoded_bytes: Bytes, expected_epoch: Epoch) -> Result<WalEntryRef, ConditionalPutError> {
        let (digest, obj_path) = (crate::coord::blob_digest(&encoded_bytes), epoch_wal_path_unique(expected_epoch, seg_meta.wal_seq));
        tracing::debug!(target: "simpledb_wal_timing", wal_seq = seg_meta.wal_seq, "wal_put_start");
        let put_started = Instant::now();
        let put = self.store.put(&obj_path, encoded_bytes).await;
        tracing::debug!(target: "simpledb_wal_timing", wal_seq = seg_meta.wal_seq,
            put_us = put_started.elapsed().as_micros() as u64, ok = put.is_ok(), "wal_object_put");
        put.map_err(ConditionalPutError::Other)?;
        let mut stamped = seg_meta.clone();
        stamped.object_path = obj_path; stamped.content_digest = Some(digest);
        Ok(stamped)
    }

    async fn publish(&self, stamped: &WalEntryRef, expected_epoch: Epoch) -> Result<(), ConditionalPutError> {
        let (ref_json, log_key) = (enc_json(stamped).map_err(ConditionalPutError::Other)?.to_vec(), self.keys.meta_wal_log(stamped.wal_seq));
        let txn = Txn::new().when([Compare::value(self.keys.meta_epoch(), CompareOp::Equal, expected_epoch.to_string()), Compare::create_revision(log_key.as_str(), CompareOp::Equal, 0)]).and_then([TxnOp::put(log_key.as_str(), ref_json.clone(), None), TxnOp::put(self.keys.meta_wal_head(), ref_json, None)]).or_else([TxnOp::get(self.keys.meta_epoch(), None), TxnOp::get(log_key.as_str(), None)]);
        let index_started = Instant::now();
        let result = self.client.clone().txn(txn).await;
        tracing::debug!(target: "simpledb_wal_timing", wal_seq = stamped.wal_seq,
            index_us = index_started.elapsed().as_micros() as u64,
            committed = result.as_ref().is_ok_and(|r| r.succeeded()), "wal_index_txn");
        // A lost reply may already have committed this exact object. Keep it available for
        // an idempotent retry, including when another epoch takes over before that retry.
        let resp = result.map_err(|e| ConditionalPutError::Other(map_etcd_err("txn commit_wal", e)))?;
        if resp.succeeded() { return Ok(()); }
        let (epoch, existing) = parse_or_else_epoch_and_kv(&resp);
        if let Some((_, value)) = existing {
            let canonical: WalEntryRef = dec_json(&value).map_err(ConditionalPutError::Other)?;
            if canonical.object_path != stamped.object_path {
                let _ = self.store.delete(&stamped.object_path).await;
            }
            if epoch == expected_epoch && canonical.writer_epoch == stamped.writer_epoch
                && canonical.wal_seq == stamped.wal_seq && canonical.max_ts == stamped.max_ts
                && canonical.content_digest == stamped.content_digest {
                return Ok(());
            }
        }
        Err(ConditionalPutError::AlreadyExists)
    }
}
#[async_trait] impl MetadataCommitBackend for EtcdMetadataBackend { fn uses_epoch_paths(&self) -> bool { true }
    async fn load_latest_manifest(&self) -> DbResult<Option<Manifest>> { self.load_latest_manifest_after(0).await }
    async fn open_and_fence_manifest(&self, lease_term: u64, ha_lease_id: Option<i64>) -> DbResult<(Manifest, u64)> {
        let mut cli = self.client.clone();
        // Phase 1: Fast etcd-only epoch bump (zero S3 I/O in CAS window) to immediately fence any active old primary's WAL/manifest commits.
        let mut fenced_epoch = None;
        for _ in 0..16 {
            let ((prev_epoch, epoch_rev), (prev_head, _)) = self.read_epoch_and_head().await?;
            if let Some(ref href) = prev_head && href.lease_term > 0 && lease_term < href.lease_term {
                return Err(DbError::WriterFenced);
            }
            let next_epoch = prev_epoch.max(prev_head.as_ref().map_or(0, |h| h.writer_epoch)) + 1;
            let mut compares = vec![Compare::mod_revision(self.keys.meta_epoch(), CompareOp::Equal, epoch_rev)];
            // An opener without the voter configuration cannot prove that
            // every previously confirmed slot has reached the shared index.
            if self.voter_config.get().is_none() {
                compares.push(Compare::create_revision(self.keys.active_voters(), CompareOp::Equal, 0));
            }
            if let Some(lid) = ha_lease_id { compares.push(Compare::lease(self.keys.ha_leader_claim(), CompareOp::Equal, lid)); }
            let resp = cli.txn(Txn::new().when(compares).and_then([TxnOp::put(self.keys.meta_epoch(), next_epoch.to_string(), None)])).await.map_err(|e| map_etcd_err("txn fence_epoch", e))?;
            if resp.succeeded() { fenced_epoch = Some(next_epoch); break; }
            if self.voter_config.get().is_none() && !cli.get(self.keys.active_voters(), None).await
                .map_err(|e| map_etcd_err("check active voters", e))?.kvs().is_empty() {
                return Err(DbError::Storage("active WAL voters required to recover or disable the direct log".into()));
            }
            if let Some(lid) = ha_lease_id && cli.get(self.keys.ha_leader_claim(), None).await.map_err(|e| map_etcd_err("check ha lease", e))?.kvs().first().is_none_or(|kv| kv.lease() != lid) {
                return Err(DbError::WriterFenced);
            }
        }
        let next_epoch = fenced_epoch.ok_or(DbError::WriterFenced)?;
        self.recover_voters(next_epoch, ha_lease_id).await?;
        // Phase 2: With `meta/epoch == next_epoch` blocking all prior-epoch writes, read manifest + WAL refs and publish new manifest head.
        let ((cur_epoch, _), (prev_head, head_rev)) = self.read_epoch_and_head().await?;
        if cur_epoch != next_epoch { return Err(DbError::WriterFenced); }
        let next = match prev_head {
            None => Manifest { writer_epoch: next_epoch, lease_term, ..Manifest::initial() },
            Some(href) => {
                if href.lease_term > 0 && lease_term < href.lease_term { return Err(DbError::WriterFenced); }
                let mut prev = Manifest::decode(&self.store.get(&href.object_path).await?.ok_or_else(|| DbError::Storage(format!("manifest blob missing: {}", href.object_path)))?)?;
                prev.epoch_wal_history = merge_epoch_wal_history(&prev.epoch_wal_history, &self.list_wal_refs_after(prev.last_flushed_wal_seq).await?);
                prev.manifest_id += 1; prev.writer_epoch = next_epoch; prev.lease_term = prev.lease_term.max(lease_term); prev.prev_manifest_path = Some(href.object_path);
                prev
            }
        };
        let encoded = next.encode()?;
        let (digest, obj_path) = (crate::coord::blob_digest(&encoded), epoch_manifest_path_unique(next.writer_epoch, next.manifest_id));
        self.store.put(&obj_path, encoded).await?;
        let ref_json = enc_json(&ManifestEntryRef { manifest_id: next.manifest_id, writer_epoch: next.writer_epoch, lease_term: next.lease_term, object_path: obj_path.clone(), last_flushed_wal_seq: next.last_flushed_wal_seq, last_flushed_ts: next.last_flushed_ts, content_digest: Some(digest) })?.to_vec();
        let mut compares = vec![
            Compare::value(self.keys.meta_epoch(), CompareOp::Equal, next_epoch.to_string()),
            Compare::mod_revision(self.keys.meta_manifest_head(), CompareOp::Equal, head_rev),
        ];
        if let Some(lid) = ha_lease_id { compares.push(Compare::lease(self.keys.ha_leader_claim(), CompareOp::Equal, lid)); }
        let resp = match cli.txn(Txn::new().when(compares).and_then([TxnOp::put(self.keys.meta_manifest_head(), ref_json.clone(), None), TxnOp::put(self.keys.meta_manifest_log(next.manifest_id), ref_json, None)])).await {
            Ok(r) => r,
            Err(e) => {
                if let Ok(probe) = self.client.clone().get(self.keys.meta_manifest_head(), None).await {
                    let not_committed = match probe.kvs().first() {
                        None => true,
                        Some(kv) => kv.mod_revision() == head_rev || dec_json::<ManifestEntryRef>(kv.value()).is_ok_and(|ex| ex.manifest_id <= next.manifest_id && ex.object_path != obj_path),
                    };
                    if not_committed { let _ = self.store.delete(&obj_path).await; }
                }
                return Err(map_etcd_err("txn publish_fenced_manifest", e));
            }
        };
        if resp.succeeded() {
            *self.last_manifest_path.lock() = Some((next.manifest_id, obj_path));
            return Ok((next, resp.header().map_or(0, |h| h.revision() as u64)));
        }
        let _ = self.store.delete(&obj_path).await;
        Err(DbError::WriterFenced) }
    async fn commit_manifest(&self, next: &Manifest, expected_epoch: Epoch, expected_rev: u64) -> Result<u64, ConditionalPutError> {
        if let Some(g) = self.voters.get() && next.last_flushed_wal_seq > g.indexed() {
            self.flush_voters().await.map_err(ConditionalPutError::Other)?;
            if next.last_flushed_wal_seq > g.indexed() { return Err(ConditionalPutError::AlreadyExists); }
        }
        let mut to_store = next.clone();
        if let Some((prev_id, prev_path)) = self.last_manifest_path.lock().clone() && prev_id.saturating_add(1) == to_store.manifest_id { to_store.prev_manifest_path = Some(prev_path); }
        let (obj_path, encoded) = (epoch_manifest_path_unique(expected_epoch, to_store.manifest_id), to_store.encode().map_err(ConditionalPutError::Other)?);
        let digest = crate::coord::blob_digest(&encoded); self.store.put(&obj_path, encoded).await.map_err(ConditionalPutError::Other)?;
        let ref_json = enc_json(&ManifestEntryRef { manifest_id: to_store.manifest_id, writer_epoch: to_store.writer_epoch, lease_term: to_store.lease_term, object_path: obj_path.clone(), last_flushed_wal_seq: to_store.last_flushed_wal_seq, last_flushed_ts: to_store.last_flushed_ts, content_digest: Some(digest) }).map_err(ConditionalPutError::Other)?.to_vec();
        let txn = Txn::new().when([Compare::value(self.keys.meta_epoch(), CompareOp::Equal, expected_epoch.to_string()), Compare::mod_revision(self.keys.meta_manifest_head(), CompareOp::Equal, expected_rev as i64)]).and_then([TxnOp::put(self.keys.meta_manifest_head(), ref_json.clone(), None), TxnOp::put(self.keys.meta_manifest_log(to_store.manifest_id), ref_json, None)]).or_else([TxnOp::get(self.keys.meta_epoch(), None), TxnOp::get(self.keys.meta_manifest_head(), None)]);
        let resp = match self.client.clone().txn(txn).await {
            Ok(r) => r,
            Err(e) => {
                if let Ok(probe) = self.client.clone().get(self.keys.meta_manifest_head(), None).await {
                    let not_committed = match probe.kvs().first() {
                        None => true,
                        Some(kv) => kv.mod_revision() == expected_rev as i64 || dec_json::<ManifestEntryRef>(kv.value()).is_ok_and(|ex| ex.manifest_id <= to_store.manifest_id && ex.object_path != obj_path),
                    };
                    if not_committed { let _ = self.store.delete(&obj_path).await; }
                }
                return Err(ConditionalPutError::Other(map_etcd_err("txn commit_manifest", e)));
            }
        };
        if resp.succeeded() { *self.last_manifest_path.lock() = Some((to_store.manifest_id, obj_path));
            return Ok(resp.header().map_or(0, |h| h.revision() as u64)); } let (ep, kv) = parse_or_else_epoch_and_kv(&resp);
        if ep == expected_epoch && let Some((mrev, val)) = kv && let Ok(ex) = serde_json::from_slice::<ManifestEntryRef>(&val) && ex.manifest_id == to_store.manifest_id && ex.writer_epoch == to_store.writer_epoch && ex.content_digest == Some(digest) {
            if ex.object_path != obj_path { let _ = self.store.delete(&obj_path).await; }
            *self.last_manifest_path.lock() = Some((ex.manifest_id, ex.object_path)); return Ok(mrev as u64); }
        let _ = self.store.delete(&obj_path).await; Err(ConditionalPutError::AlreadyExists) }
    async fn load_latest_manifest_after(&self, after_id: u64) -> DbResult<Option<Manifest>> {
        let resp = self.client.clone().get(self.keys.meta_manifest_head(), None).await.map_err(|e| map_etcd_err("get manifest/head", e))?;
        let Some(kv) = resp.kvs().first() else { return Ok(None); }; let href: ManifestEntryRef = dec_json(kv.value())?;
        if href.manifest_id <= after_id { return Ok(None); }
        Ok(Some(Manifest::decode(&self.store.get(&href.object_path).await?.ok_or_else(|| DbError::Storage(format!("manifest blob missing: {}", href.object_path)))?)?))
        } async fn list_manifest_refs(&self) -> DbResult<Vec<ManifestEntryRef>> {
        let prefix = self.keys.meta_manifest_log_prefix();
        self.list_index(prefix.clone(), prefix, "list manifest/log").await
        }
    fn replicated_backend(&self) -> Option<&dyn crate::coord::ReplicatedWal> { Some(self) }
    async fn pitr_barrier(&self) -> DbResult<()> { self.wait_voter_index().await }
    fn wal_upload_backend(&self) -> Option<&dyn WalUploadBackend> { Some(self) }
    async fn commit_wal_segment(&self, entry: &WalEntryRef, bytes: Bytes, epoch: Epoch) -> Result<(), ConditionalPutError> {
        self.flush_voters().await.map_err(ConditionalPutError::Other)?;
        let uploaded = self.upload(entry, bytes, epoch).await?;
        self.publish(&uploaded, epoch).await?;
        if let Some(group) = self.voters.get() {
            group.indexed_through(entry.wal_seq).map_err(ConditionalPutError::Other)?;
        }
        Ok(())
    }
    async fn list_wal_refs_after(&self, after_seq: u64) -> DbResult<Vec<WalEntryRef>> {
        let Some(first) = after_seq.checked_add(1) else { return Ok(Vec::new()); };
        self.list_index(self.keys.meta_wal_log(first), self.keys.meta_wal_log_prefix(), "list wal/log").await
        } async fn get_wal_ref(&self, seq: u64) -> DbResult<Option<WalEntryRef>> {
        self.client.clone().get(self.keys.meta_wal_log(seq), None).await.map_err(|e| map_etcd_err("get wal/log", e))?.kvs().first().map(|kv| dec_json(kv.value())).transpose()
        } async fn prune_wal_index_le(&self, max_wal_seq: u64, expected_epoch: Epoch) -> DbResult<()> {
        // A checkpoint can overtake an unhealthy archive writer. Never prune
        // the index needed to locate an unarchived committed payload.
        let pending = self.client.clone().get(self.keys.pending(0), Some(GetOptions::new()
            .with_range(self.keys.pending(max_wal_seq.saturating_add(1))).with_limit(1).with_keys_only()))
            .await.map_err(|e| map_etcd_err("check pending archive", e))?;
        if !pending.kvs().is_empty() { return Err(DbError::Storage("WAL archive still pending".into())); }
        // A single etcd range delete writes a tombstone for every key. Bound
        // each Raft apply, including after long checkpoints and sparse epochs.
        // The checkpoint already covers the prefix. On a partial failure the
        // caller keeps all objects and a later run resumes from the first key.
        const CHUNK: i64 = 1024;
        let mut client = self.client.clone();
        let mut start = self.keys.meta_wal_log(0).into_bytes();
        let stop = self.keys.meta_wal_log(max_wal_seq.saturating_add(1)).into_bytes();
        let mut deleted = 0;
        let started = Instant::now();
        loop {
            let page = client.get(start.clone(), Some(GetOptions::new()
                .with_range(stop.clone()).with_limit(CHUNK + 1).with_keys_only()))
                .await.map_err(|e| map_etcd_err("scan wal/log before pruning", e))?;
            let end = page.kvs().get(CHUNK as usize).map_or_else(|| stop.clone(), |kv| kv.key().to_vec());
            let txn = Txn::new()
                .when([Compare::value(self.keys.meta_epoch(), CompareOp::Equal, expected_epoch.to_string())])
                .and_then([TxnOp::delete(start, Some(DeleteOptions::new().with_range(end.clone())))]);
            let resp = client.txn(txn).await.map_err(|e| map_etcd_err("txn prune wal/log", e))?;
            if !resp.succeeded() { return Err(DbError::WriterFenced); }
            if let Some(TxnOpResponse::Delete(result)) = resp.op_responses().first() {
                deleted += result.deleted();
            }
            if end == stop { break; }
            start = end;
        }
        tracing::debug!(target: "simpledb_wal_timing", elapsed_ms = started.elapsed().as_millis() as u64,
            deleted, max_wal_seq, "gc_wal_index");
        Ok(())
    }
    async fn prune_manifest_index_le(&self, max_manifest_id: u64, expected_epoch: Epoch) -> DbResult<()> { if max_manifest_id > 0 {
            let txn = Txn::new()
                .when([Compare::value(self.keys.meta_epoch(), CompareOp::Equal, expected_epoch.to_string())])
                .and_then([TxnOp::delete(self.keys.meta_manifest_log(0), Some(DeleteOptions::new().with_range(self.keys.meta_manifest_log(max_manifest_id.saturating_add(1)))))]);
            let resp = self.client.clone().txn(txn).await.map_err(|e| map_etcd_err("txn prune manifest/log", e))?;
            if !resp.succeeded() { return Err(DbError::WriterFenced); }
            } Ok(()) }
    async fn metadata_heads(&self) -> DbResult<Option<(u64, u64)>> {
        let txn = Txn::new().and_then([
            TxnOp::get(self.keys.meta_manifest_head(), None),
            TxnOp::get(self.keys.meta_wal_head(), None),
        ]);
        let resp = self.client.clone().txn(txn).await.map_err(|e| map_etcd_err("read metadata heads", e))?;
        let ops = resp.op_responses();
        let [TxnOpResponse::Get(manifest), TxnOpResponse::Get(wal)] = ops.as_slice() else {
            return Err(DbError::Storage("incomplete metadata head response".into()));
        };
        let mid = manifest.kvs().first().map(|kv| dec_json::<ManifestEntryRef>(kv.value())).transpose()?.map_or(0, |m| m.manifest_id);
        let seq = wal.kvs().first().map(|kv| dec_json::<WalEntryRef>(kv.value())).transpose()?.map_or(0, |w| w.wal_seq);
        Ok(Some((mid, seq)))
    }
    async fn watch_metadata_notify(&self, shutdown_rx: watch::Receiver<bool>) -> DbResult<Option<mpsc::Receiver<()>>> {
        let prefix = self.keys.meta_prefix();
        let init = self.client.clone().get(prefix.as_str(), Some(GetOptions::new().with_prefix().with_keys_only().with_limit(1))).await.map_err(|e| map_etcd_err("init watch meta/", e))?;
        // Watch the two heads at the same revision. Watching the entire prefix
        // also sends every archived or pruned index entry to each follower.
        let (tx, rx) = mpsc::channel(1);
        let revision = init.header().map_or(0, |h| h.revision());
        for key in [self.keys.meta_wal_head(), self.keys.meta_manifest_head()] {
            spawn_etcd_watcher(self.client.clone(), key, revision, shutdown_rx.clone(), WatchMode::MetaNotify(tx.clone()));
        }
        Ok(Some(rx)) } }
pub async fn bootstrap_etcd_from_object_store_impl(store_cfg: &ObjectStoreConfig, etcd_cfg: &EtcdConfig, force: bool) -> DbResult<CoordBootstrapReport> {
    let (store, mut cli, keys) = (ObjectStoreClient::new(store_cfg)?, connect_etcd(etcd_cfg).await?, EtcdKeys::new(etcd_cfg)); if !force {
        if !cli.get(keys.meta_epoch(), None).await.map_err(|e| map_etcd_err("check existing epoch", e))?.kvs().is_empty() {
            return Err(DbError::Storage(format!("etcd coordinator keyspace '{}' is already initialized (pass --force to overwrite)", keys.base)));
            }
        } else { cli.delete(format!("{}/", keys.base), Some(DeleteOptions::new().with_prefix())).await.map_err(|e| map_etcd_err("wipe keyspace", e))?; }
    let raw_manifests = store.list_prefix("manifest/").await?;
    let (manifest_paths, wal_paths) = if raw_manifests.iter().any(|p| parse_epoch_manifest_path(p).is_some()) { discover_offline_epoch_history(&store, &raw_manifests).await? } else {
        let mut ms: Vec<(u64, String)> = raw_manifests.into_iter().filter_map(|p| parse_manifest_id(&p).map(|id| (id, p))).collect();
        let mut ws: Vec<(u64, String)> = store.list_prefix("wal/").await?.into_iter().filter_map(|p| parse_wal_seq(&p).map(|s| (s, p))).collect();
        ms.sort_by_key(|(id, _)| *id); ws.sort_by_key(|(s, _)| *s); (ms, ws) };
    if manifest_paths.is_empty() { return Err(DbError::Storage("source object store has no manifest to bootstrap".into())); }
    let m_loaded: Vec<(u64, String, Manifest)> = stream::iter(manifest_paths).map(|(id, path)| { let s = store.clone(); async move { s.get(&path).await?.map(|r| Manifest::decode(&r).map(|m| (id, path, m))).transpose() } }).buffered(32).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?.into_iter().flatten().collect();
    let Some((latest_mid, latest_mpath, latest_m)) = m_loaded.last().cloned() else { return Err(DbError::Storage("source object store has no manifest to bootstrap".into())); };
    let w_loaded: Vec<WalEntryRef> = stream::iter(wal_paths).map(|(seq, path)| { let s = store.clone(); async move {
            s.get_wal(&path).await?.map(|r| { let digest = crate::coord::blob_digest(&r);
            WalSegment::decode(&r).map(|seg| WalEntryRef { wal_seq: seq, writer_epoch: seg.writer_epoch, max_ts: seg.max_ts, commit_unix_ms: seg.commit_unix_ms, object_path: path, is_fence_marker: seg.is_fence_marker, content_digest: Some(digest) })
            }).transpose() }
        }).buffered(32).collect::<Vec<_>>().await.into_iter().collect::<DbResult<Vec<_>>>()?.into_iter().flatten().collect();
    let mut log_ops: Vec<(String, Vec<u8>)> = Vec::with_capacity(m_loaded.len() + w_loaded.len());
    for (id, path, m) in &m_loaded {
        log_ops.push((keys.meta_manifest_log(*id), enc_json(&ManifestEntryRef { manifest_id: *id, writer_epoch: m.writer_epoch, lease_term: m.lease_term, object_path: path.clone(), last_flushed_wal_seq: m.last_flushed_wal_seq, last_flushed_ts: m.last_flushed_ts, content_digest: None })?.to_vec()));
    }
    let mut latest_wal_seq = latest_m.last_flushed_wal_seq;
    for wref in &w_loaded {
        log_ops.push((keys.meta_wal_log(wref.wal_seq), enc_json(wref)?.to_vec()));
        latest_wal_seq = latest_wal_seq.max(wref.wal_seq);
    }
    let bootstrap_txn = || {
        let txn = Txn::new();
        if force { txn } else { txn.when([Compare::create_revision(keys.meta_epoch(), CompareOp::Equal, 0)]) }
    };
    for chunk in log_ops.chunks(128) {
        let txn = bootstrap_txn().and_then(chunk.iter().map(|(k, v)| TxnOp::put(k.as_str(), v.clone(), None)).collect::<Vec<_>>());
        let resp = cli.txn(txn).await.map_err(|e| map_etcd_err("bootstrap log txn", e))?;
        if !force && !resp.succeeded() {
            return Err(DbError::Storage(format!("etcd coordinator keyspace '{}' was concurrently initialized during bootstrap", keys.base)));
        }
    }
    let mut head_ops: Vec<(String, Vec<u8>)> = Vec::with_capacity(4);
    head_ops.push((keys.meta_manifest_head(), enc_json(&ManifestEntryRef { manifest_id: latest_mid, writer_epoch: latest_m.writer_epoch, lease_term: latest_m.lease_term, object_path: latest_mpath, last_flushed_wal_seq: latest_m.last_flushed_wal_seq, last_flushed_ts: latest_m.last_flushed_ts, content_digest: None })?.to_vec()));
    if let Some(last_w) = w_loaded.last() { head_ops.push((keys.meta_wal_head(), enc_json(last_w)?.to_vec())); }
    let ha_term = latest_m.lease_term.max(LeaseCoordinator::new(store).latest_claimed_term().await?);
    if ha_term > 0 { head_ops.push((keys.ha_term(), ha_term.to_string().into_bytes())); }
    head_ops.push((keys.meta_epoch(), latest_m.writer_epoch.to_string().into_bytes()));
    let final_txn = bootstrap_txn().and_then(head_ops.iter().map(|(k, v)| TxnOp::put(k.as_str(), v.clone(), None)).collect::<Vec<_>>());
    let final_resp = cli.txn(final_txn).await.map_err(|e| map_etcd_err("bootstrap head txn", e))?;
    if !force && !final_resp.succeeded() {
        return Err(DbError::Storage(format!("etcd coordinator keyspace '{}' was concurrently initialized during bootstrap", keys.base)));
    }
    Ok(CoordBootstrapReport { writer_epoch: latest_m.writer_epoch, manifest_id: latest_mid, manifests_registered: m_loaded.len(), wals_registered: w_loaded.len(), latest_wal_seq })
    }
