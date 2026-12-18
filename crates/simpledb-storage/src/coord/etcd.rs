mod direct;
mod managed;
mod renewal;
mod replicated;
use crate::coord::{
    ClaimedLease as Cl, CoordBootstrapReport as Cbr, LeaseBackend, LeaseDeadline, LeaseWatchEvent,
    ManifestEntryRef as Mref, MetadataCommitBackend, WalEntryRef as Wref, WalUploadBackend, blob_digest,
};
use crate::lease::{LeaseCoordinator, LeaseRecord as Lr};
use crate::manifest::{EpochWalRange as Ewr, Manifest as Mf, epoch_manifest_path_unique, load_manifest_history_from_store};
use crate::pitr::discover_offline_history;
use crate::prelude::*;
use crate::store::{ConditionalPutError as Cpe, ObjectStoreClient as Osc};
use crate::{load_parallel, wal::{WalSegment, epoch_wal_path_unique}};
use async_trait::async_trait;
use etcd_client::{
    Client, Compare, CompareOp, DeleteOptions, EventType, GetOptions, GetResponse, PutOptions,
    SortOrder, SortTarget, Txn, TxnOp, TxnOpResponse::Get as TGet, TxnResponse, WatchOptions,
};
use parking_lot::Mutex as SyncMutex;
use simpledb_common::etcd::Members;
use simpledb_common::codec::prefix_end;
use simpledb_common::config::{EtcdConfig as Ec, ObjectStoreConfig as Ocfg};
use simpledb_common::{dec_json, enc_json};
use std::collections::HashMap;
use std::sync::{OnceLock, atomic::AtomicU64};
use tokio::sync::{mpsc, watch};
#[derive(Clone)]
struct EtcdKeys(String);
macro_rules! key_getters {
    ($($f:ident => $s:literal),* ; $($g:ident => $p:literal),* $(,)?) => {
        impl EtcdKeys {
            fn new(c: &Ec) -> Self { Self(format!("{}/{}", c.prefix.trim_end_matches('/'), c.cell_id.trim_matches('/'))) }
            $(pub(super) fn $f(&self) -> String { format!("{}/{}", self.0, $s) })*
            $(pub(super) fn $g(&self, n: u64) -> String { format!("{}/{}{n:020}", self.0, $p) })*
        }
    };
}
key_getters! {
    term => "ha/term", claim => "ha/leader_claim", leader => "ha/leader", ep => "meta/epoch",
    mh => "meta/manifest/head", ml_pfx => "meta/manifest/log/", wh => "meta/wal/head",
    wl_pfx => "meta/wal/log/", meta => "meta/", voters => "replicated/active", anchors => "replicated/anchors", rt => "replicated/read-through";
    ml => "meta/manifest/log/", wl => "meta/wal/log/", pend => "replicated/pending/",
}
def_fns! {
    fn map_err(ctx: &str, e: etcd_client::Error) -> E { sto(format!("etcd {ctx}: {e}")) }
    fn cmp_eq(k: impl Into<Vec<u8>>, v: impl Into<Vec<u8>>) -> Compare { Compare::value(k, CompareOp::Equal, v) }
    fn cmp_absent(k: impl Into<Vec<u8>>) -> Compare { Compare::create_revision(k, CompareOp::Equal, 0) }
    fn cmp_mod(k: impl Into<Vec<u8>>, r: i64) -> Compare { Compare::mod_revision(k, CompareOp::Equal, r) }
    fn cmp_lease(k: impl Into<Vec<u8>>, l: i64) -> Compare { Compare::lease(k, CompareOp::Equal, l) }
    fn put_op(k: impl Into<Vec<u8>>, v: impl Into<Vec<u8>>) -> TxnOp { TxnOp::put(k, v, None) }
    fn put_lease(k: impl Into<Vec<u8>>, v: impl Into<Vec<u8>>, lid: i64) -> TxnOp { TxnOp::put(k, v, Some(PutOptions::new().with_lease(lid))) }
    fn get_op(k: impl Into<Vec<u8>>) -> TxnOp { TxnOp::get(k, None) }
    fn resp_rev(g: &GetResponse) -> i64 { g.header().map_or(0, |h| h.revision()) }
    fn kv_u64(g: &GetResponse) -> (u64, i64) { g.kvs().first().map_or((0, 0), |kv| (kv.value_str().unwrap_or("0").parse().unwrap_or(0), kv.mod_revision())) }
    fn parse_lease_kv(kv: &etcd_client::KeyValue) -> Option<Lr> { serde_json::from_slice(kv.value()).ok() }
    fn wal_ref_matches(a: &Wref, b: &Wref, ep: Epoch) -> bool { a.writer_epoch == ep && a.wal_seq == b.wal_seq && a.max_ts == b.max_ts && a.content_digest == b.content_digest }
    async fn etcd_get(cli: &Client, k: impl Into<Vec<u8>>, o: Option<GetOptions>, ctx: &str) -> R<GetResponse> { cli.clone().get(k, o).await.map_err(|e| map_err(ctx, e)) }
    async fn etcd_txn(cli: &Client, t: Txn, ctx: &str) -> R<TxnResponse> { cli.clone().txn(t).await.map_err(|e| map_err(ctx, e)) }
    async fn get_pair(cli: &Client, k1: String, k2: String, ctx: &str) -> R<(GetResponse, GetResponse)> {
        let mut it = etcd_txn(cli, Txn::new().and_then([get_op(k1), get_op(k2)]), ctx).await?.op_responses().into_iter();
        match (it.next(), it.next()) { (Some(TGet(a)), Some(TGet(b))) => Ok((a, b)), _ => Err(sto(format!("incomplete {ctx} response"))) }
    }
    fn parse_or_else(resp: &TxnResponse) -> (Epoch, Option<(i64, Vec<u8>)>) {
        let ops = resp.op_responses(); let ep = match ops.first() { Some(TGet(g)) => kv_u64(g).0, _ => 0 };
        let kv = match ops.get(1) { Some(TGet(g)) => g.kvs().first().map(|kv| (kv.mod_revision(), kv.value().to_vec())), _ => None }; (ep, kv)
    }
    pub async fn connect_etcd(cfg: &Ec) -> R<Client> {
        Client::connect(&cfg.endpoints, Some(simpledb_common::etcd::options(cfg)?)).await.map_err(|e| map_err("connect", e))
    }
    // Managed LSes share the process registration's responsive member. A
    // round-robin channel may send a fraction of WAL/lease calls to a dead
    // endpoint even when etcd has a majority. Do not retry ambiguous writes.
    async fn members(cfg: &Ec) -> R<Members> {
        if let Some(s) = &cfg.managed { return Ok(s.members.clone()); }
        Ok(Members::fixed(connect_etcd(cfg).await?))
    }
    async fn sleep_or_exit(rx: &mut watch::Receiver<bool>, d: u64) -> bool {
        tokio::select! { r = rx.changed() => r.is_err() || *rx.borrow(), _ = tokio::time::sleep(ms(d)) => false }
    }
}
fn enc_vec<T: serde::Serialize>(v: &T) -> R<Vec<u8>> { Ok(enc_json(v)?.to_vec()) }
fn kv_json<T: serde::de::DeserializeOwned>(g: &GetResponse) -> R<Option<T>> { g.kvs().first().map(|kv| dec_json(kv.value())).transpose() }
async fn etcd_get_json<T: serde::de::DeserializeOwned>(cli: &Client, k: impl Into<Vec<u8>>, ctx: &str) -> R<Option<T>> { kv_json(&etcd_get(cli, k, None, ctx).await?) }
// BUG-95: reorder responsive etcd endpoints first without dropping slow members.
def_fns! {
    pub async fn promotion_endpoints(cfg: &Ec) -> Option<Ec> {
        ret_if!(cfg.managed.is_some() || cfg.endpoints.len() < 2, None); let checks = cfg.endpoints.clone().into_iter().map(|ep| {
            let single = Ec { endpoints: vec![ep.clone()], ..cfg.clone() };
            async move { (ep, tokio::time::timeout(ms(400), async { connect_etcd(&single).await.ok()?.status().await.ok() }).await.is_ok_and(|r| r.is_some())) }
        }); let (mut resp, mut other) = (Vec::new(), Vec::new());
        for (ep, ok) in futures::future::join_all(checks).await { pick!(ok => resp.push(ep) ; other.push(ep)); }
        ret_if!(resp.is_empty() || other.is_empty(), None); resp.extend(other); (resp != cfg.endpoints).then(|| Ec { endpoints: resp, ..cfg.clone() })
    }
    // BUG-94: preserve disjoint per-epoch WAL ranges.
    pub fn merge_epoch_wal_history(existing: &[Ewr], wals: &[Wref]) -> Vec<Ewr> {
        let mut items: Vec<_> = existing.iter().filter(|r| r.writer_epoch > 0 && r.first_wal_seq > 0 && r.last_wal_seq >= r.first_wal_seq).cloned().collect();
        items.extend(wals.iter().filter(|w| w.writer_epoch > 0 && w.wal_seq > 0).map(|w| Ewr { writer_epoch: w.writer_epoch, first_wal_seq: w.wal_seq, last_wal_seq: w.wal_seq }));
        items.sort_by_key(|r| (r.first_wal_seq, r.last_wal_seq, r.writer_epoch)); let mut m = Mf::initial();
        items.into_iter().for_each(|r| m.record_epoch_wal_range(r.writer_epoch, r.first_wal_seq, r.last_wal_seq)); m.epoch_wal_history
    }
}
def_enum! { enum WatchMode { Leader(watch::Sender<Option<Lr>>), Failover(mpsc::Sender<LeaseWatchEvent>), MetaNotify(mpsc::Sender<()>) } }
impl WatchMode {
    def_fns! {
        fn is_closed(&self) -> bool {
            match self { Self::Leader(tx) => tx.is_closed(), Self::Failover(tx) => tx.is_closed(), Self::MetaNotify(tx) => tx.is_closed() }
        }
        async fn emit(&self, cur: Option<Lr>, srx: &mut watch::Receiver<bool>) -> bool {
            ret_if!(self.is_closed(), false); match self {
                Self::Leader(tx) => { when!(*tx.borrow() != cur => _ = tx.send(cur)); !tx.is_closed() }
                Self::Failover(tx) => {
                    let ev = cur.map_or(LeaseWatchEvent::ExpiredOrDeleted, LeaseWatchEvent::Updated);
                    tokio::select! { r = tx.send(ev) => r.is_ok(), r = srx.changed() => !(r.is_err() || *srx.borrow()) }
                }
                Self::MetaNotify(tx) => !matches!(tx.try_send(()), Err(mpsc::error::TrySendError::Closed(_))),
            }
        }
    }
}
def_fns! {
    fn spawn_watcher(clients: Members, key: String, mut rev: i64, mut srx: watch::Receiver<bool>, mode: WatchMode) {
        tokio::spawn(async move {
            let mut first = true; while !*srx.borrow() && !mode.is_closed() {
                let mut cli = clients.active();
                if !first {
                    let full = ok_or!(cli.get(key.as_str(), None).await => { ret_if!(sleep_or_exit(&mut srx, 150).await, ()); continue });
                    rev = resp_rev(&full); ret_if!(!mode.emit(full.kvs().first().and_then(parse_lease_kv), &mut srx).await, ());
                }
                first = false; let mut wo = WatchOptions::new(); when!(rev > 0 => wo = wo.with_start_revision(rev + 1));
                let mut st = ok_or!(cli.watch(key.as_str(), Some(wo)).await => { ret_if!(sleep_or_exit(&mut srx, 200).await, ()); continue }); loop {
                    tokio::select! {
                        r = srx.changed() => ret_if!(r.is_err() || *srx.borrow(), ()), msg = st.message() => match msg {
                            Ok(Some(resp)) => {
                                if resp.canceled() { ret_if!(sleep_or_exit(&mut srx, 150).await, ()); break; }
                                when!(let Some(h) = resp.header(), h.revision() > 0 => rev = h.revision()); if let WatchMode::MetaNotify(tx) = &mode {
                                    ret_if!(tx.is_closed(), ());
                                    when!(!resp.events().is_empty() => ret_if!(matches!(tx.try_send(()), Err(mpsc::error::TrySendError::Closed(_))), ()));
                                } else {
                                    for ev in resp.events() {
                                        let val = match ev.event_type() { EventType::Delete => Some(None), EventType::Put => ev.kv().and_then(parse_lease_kv).map(Some) };
                                        ret_if!(val.is_some() && !mode.emit(val.unwrap(), &mut srx).await, ());
                                    }
                                }
                            }
                            _ => { ret_if!(sleep_or_exit(&mut srx, 150).await, ()); break; }
                        }
                    }
                }
            }
        });
    }
}
struct ActiveKeeper(Arc<LeaseDeadline>, watch::Sender<bool>, i64);
impl Drop for ActiveKeeper { def_fns! { fn drop(&mut self) { self.0.expire(); let _ = self.1.send(true); } } }
def_struct! {
    pub struct EtcdLeaseBackend { client: Members, cfg: Ec, keys: EtcdKeys, keepers: Arc<SyncMutex<HashMap<i64, ActiveKeeper>>> }
    pub struct EtcdMetadataBackend {
        client: Members, store: Osc, keys: EtcdKeys, cfg: Ec, proposal: SyncMutex<replicated::ProposalRoute>,
        voter_config: OnceLock<(simpledb_common::config::WalVoters, bool)>, voters: OnceLock<crate::wal_voter::Group>,
        active_lease_id: std::sync::atomic::AtomicI64,
        member_lease_id: std::sync::atomic::AtomicI64,
        last_manifest_path: SyncMutex<Option<(u64, String)>>, archive_cursor: AtomicU64, del_sem: Arc<tokio::sync::Semaphore>,
        dr_committer: OnceLock<crate::dr::DrStreamCommitter>,
        pending_stats: replicated::PendingStats,
    }
}
impl EtcdLeaseBackend {
    def_fns! {
        pub async fn connect(cfg: Ec) -> R<Self> {
            let (client, keys) = (members(&cfg).await?, EtcdKeys::new(&cfg));
            Ok(Self { client, cfg, keys, keepers: Arc::new(SyncMutex::new(HashMap::new())) })
        }
        fn stop_keeper(&self, lid: i64) { self.keepers.lock().remove(&lid); }
        async fn claim_term_impl(&self, leader_id: String, advertise_url: String, writer_epoch: Epoch, ttl_ms: u64) -> R<Option<Cl>> {
            let member_id = managed::session_id(&self.cfg)?;
            let (req_ttl_ms, mut cli, claimed_at) = (ttl_ms.max(2_000), self.client.active(), Instant::now());
            let grant = cli.lease_grant(req_ttl_ms.div_ceil(1000).max(2) as i64, None).await.map_err(|e| map_err("lease_grant", e))?;
            let lid = grant.id(); let granted_ttl_ms = (grant.ttl().max(0) as u64).saturating_mul(1000); if granted_ttl_ms < 1_000 {
                let _ = cli.lease_revoke(lid).await; return Err(sto(format!("etcd granted invalid lease ttl {}s", grant.ttl())));
            }
            let ttl_ms = req_ttl_ms.min(granted_ttl_ms); let res: R<Option<Cl>> = async {
                let (tk, ck, lk) = (self.keys.term(), self.keys.claim(), self.keys.leader());
                let (ct, trev) = kv_u64(&etcd_get(&cli, tk.as_str(), None, "get ha/term").await?);
                let rec = Lr { term: ct + 1, lease_seq: 1, leader_id, advertise_url, writer_epoch, ttl_ms };
                let ops = [put_op(tk.as_str(), rec.term.to_string()), put_lease(ck.as_str(), enc_vec(&rec)?, lid), TxnOp::delete(lk, None)];
                let mut cmps = vec![cmp_absent(ck), cmp_mod(tk, trev)];
                if !self.check_member(&rec, member_id, &mut cmps).await? { return Ok(None); }
                let txn = Txn::new().when(cmps).and_then(ops);
                ret_if!(!etcd_txn(&cli, txn, "txn claim_term").await?.succeeded(), Ok(None)); self.start_keeper(lid, ttl_ms, claimed_at, member_id).await?;
                Ok(Some(Cl { record: rec, backend_lease_id: Some(lid), claimed_at }))
            }.await; when!(!matches!(res, Ok(Some(_))) => cli.lease_revoke(lid).await.ok()); res
        }
        async fn publish_lease_impl(&self, c: &mut Cl) -> R<bool> {
            let lid = some_or!(c.backend_lease_id => return Ok(false)); let t = Instant::now();
            let mut cmps = vec![cmp_lease(self.keys.claim(), lid), cmp_eq(self.keys.term(), c.record.term.to_string())];
            let member_id = self.keepers.lock().get(&lid).map_or(0, |k| k.2);
            if !self.check_member(&c.record, member_id, &mut cmps).await? { return Ok(false); }
            let txn = Txn::new().when(cmps).and_then([put_lease(self.keys.leader(), enc_vec(&c.record)?, lid)]);
            let ok = etcd_txn(&self.client.active(), txn, "txn publish_lease").await?.succeeded(); when!(ok => c.claimed_at = t); Ok(ok)
        }
        async fn renew_lease_impl(&self, c: &mut Cl, ep: Epoch) -> R<bool> {
            let lid = some_or!(c.backend_lease_id => return Ok(false));
            // A transient registration check suspends new claims, but the
            // current lease is still bounded by its original local deadline.
            let member_id = match &self.cfg.managed {
                Some(s) => some_or!(s.lease_id() => return Ok(false)),
                None => 0,
            };
            let alive = self.keepers.lock().get(&lid).map(|k| k.0.get() > Instant::now() && k.2 == member_id);
            match alive {
                Some(false) => { self.stop_keeper(lid); return Ok(false); }
                None if self.cfg.managed.is_some() => return Ok(false),
                None => self.start_keeper(lid, c.record.ttl_ms, c.claimed_at, member_id).await?, Some(true) => {}
            }
            let mut next = c.record.clone(); (next.lease_seq, next.writer_epoch) = (next.lease_seq + 1, ep);
            let sent = Instant::now();
            let deadline = c.claimed_at + ms(c.record.ttl_ms).mul_f64(0.8);
            if sent < deadline && self.renew_if_held(lid, &c.record, &next, member_id, deadline).await?
                && Instant::now() < deadline && self.fence_deadline(c).is_some_and(|d| Instant::now() < d)
                && self.cfg.managed.as_ref().is_none_or(|s| s.lease_id() == Some(member_id)) {
                c.record = next; c.claimed_at = sent; return Ok(true);
            }
            self.stop_keeper(lid); Ok(false)
        }
    }
}
#[async_trait]
impl LeaseBackend for EtcdLeaseBackend {
    async fn try_claim_term_only(&self, lid: String, url: String, ep: Epoch, ttl: u64) -> R<Option<Cl>> { self.claim_term_impl(lid, url, ep, ttl).await }
    fn stop_keeper_sync(&self, c: &Cl) { when!(let Some(lid) = c.backend_lease_id => self.stop_keeper(lid)); }
    async fn publish_lease(&self, c: &mut Cl) -> R<bool> { self.publish_lease_impl(c).await }
    async fn renew_lease(&self, c: &mut Cl, ep: Epoch) -> R<bool> { self.renew_lease_impl(c, ep).await }
    fn fence_deadline(&self, c: &Cl) -> Option<Instant> {
        Some(self.keepers.lock().get(&c.backend_lease_id?).map_or_else(Instant::now, |k| k.0.get()))
    }
    fn shared_fence_deadline(&self, c: &Cl) -> Option<Arc<LeaseDeadline>> { self.keepers.lock().get(&c.backend_lease_id?).map(|k| k.0.clone()) }
    async fn revoke_lease(&self, c: &Cl) -> R<()> {
        if let Some(lid) = c.backend_lease_id {
            self.stop_keeper(lid);
            match self.client.lease_member().client.lease_revoke(lid).await {
                Ok(r) => tracing::info!(ls=%self.cfg.cell_id, lid, revision=?r.header().map(|h| h.revision()), "HA lease revoked"),
                Err(etcd_client::Error::GRpcStatus(status)) if status.code() as i32 == 5 => {
                    // gRPC NOT_FOUND: lease expiration raced local retirement.
                    tracing::info!(ls=%self.cfg.cell_id, lid, "HA lease already absent");
                }
                Err(e) => tracing::warn!(ls=%self.cfg.cell_id, lid, error=%e, "HA lease revoke unconfirmed"),
            }
        }
        Ok(())
    }
    async fn read_published_lease(&self) -> R<Option<Lr>> { etcd_get_json(&self.client.active(), self.keys.leader(), "get ha/leader").await }
    async fn read_lease(&self) -> R<Option<Lr>> {
        when!(let Some(r) = self.read_published_lease().await? => return Ok(Some(r)));
        etcd_get_json(&self.client.active(), self.keys.claim(), "get ha/leader_claim").await
    }
    async fn watch_published_lease(&self, srx: watch::Receiver<bool>) -> R<watch::Receiver<Option<Lr>>> {
        let key = self.keys.leader(); let init = etcd_get(&self.client.active(), key.as_str(), None, "init ha/leader").await?;
        let (tx, rx) = watch::channel(init.kvs().first().and_then(parse_lease_kv));
        spawn_watcher(self.client.clone(), key, resp_rev(&init), srx, WatchMode::Leader(tx)); Ok(rx)
    }
    async fn subscribe_failover_trigger(&self, srx: watch::Receiver<bool>) -> R<Option<mpsc::Receiver<LeaseWatchEvent>>> {
        let key = self.keys.claim(); let init = etcd_get(&self.client.active(), key.as_str(), None, "init ha/leader_claim").await?;
        let (tx, rx) = mpsc::channel(32); spawn_watcher(self.client.clone(), key, resp_rev(&init), srx, WatchMode::Failover(tx)); Ok(Some(rx))
    }
}
impl EtcdMetadataBackend {
    def_fns! {
        pub(super) fn cmp_ep(&self, ep: Epoch) -> Compare { cmp_eq(self.keys.ep(), ep.to_string()) }
        /// M1.2: Fence every managed WAL/Manifest/prune transaction by BOTH `meta/epoch` AND the
        /// active HA claim lease ID so a lease-expired old primary can never commit before epoch bump.
        pub(super) fn cmp_ep_and_lease(&self, ep: Epoch) -> Vec<Compare> {
            let mut cmps = vec![self.cmp_ep(ep)];
            let lid = self.active_lease_id.load(ACQ);
            when!(lid != 0 => cmps.push(cmp_lease(self.keys.claim(), lid)));
            managed::session_guards(&self.cfg, self.member_lease_id.load(ACQ), &mut cmps);
            cmps
        }
        pub(super) async fn get(&self, k: impl Into<Vec<u8>>, o: Option<GetOptions>, c: &str) -> R<GetResponse> { etcd_get(&self.client.active(), k, o, c).await }
        pub(super) async fn txn(&self, t: Txn, c: &str) -> R<TxnResponse> { etcd_txn(&self.client.active(), t, c).await }
        pub(super) async fn txn_fenced(&self, cmps: Vec<Compare>, ops: Vec<TxnOp>, c: &str) -> R<()> {
            bail_if!(!self.txn(Txn::new().when(cmps).and_then(ops), c).await?.succeeded(), E::WriterFenced); Ok(())
        }
        pub async fn connect(cfg: Ec, store: Osc) -> R<Self> {
            Self::verify_marker(&cfg, &store).await?;
            let (client, keys) = (members(&cfg).await?, EtcdKeys::new(&cfg)); Ok(Self {
                client, store, keys, cfg, voter_config: OnceLock::new(), voters: OnceLock::new(),
                active_lease_id: std::sync::atomic::AtomicI64::new(0),
                member_lease_id: std::sync::atomic::AtomicI64::new(0),
                proposal: SyncMutex::default(), last_manifest_path: SyncMutex::new(None), archive_cursor: AtomicU64::new(0),
                pending_stats: Default::default(),
                del_sem: Arc::new(tokio::sync::Semaphore::new(16)), dr_committer: OnceLock::new(),
            })
        }
        async fn read_ep_head(&self) -> R<((Epoch, i64), (Option<Mref>, i64))> {
            let (ep, hd) = get_pair(&self.client.active(), self.keys.ep(), self.keys.mh(), "epoch+head").await?;
            let head = match hd.kvs().first() { Some(kv) => (Some(dec_json(kv.value())?), kv.mod_revision()), None => (None, 0) };
            Ok((kv_u64(&ep), head))
        }
        // BUG-66: always verify ManifestEntryRef::content_digest before decoding.
        async fn load_mref(&self, r: &Mref) -> R<Mf> {
            let raw = self.store.get(&r.object_path).await?.ok_or_else(|| sto(format!("manifest blob missing: {}", r.object_path)))?;
            bail_if!(r.content_digest.is_some_and(|exp| blob_digest(&raw) != exp), cor(format!("manifest digest mismatch for {}", r.object_path)));
            crate::manifest::decode_manifest_with_store(&self.store, &raw).await
        }
        // BUG-19 / BUG-71: guarded meta/wal/head put preventing head rewinds.
        pub(super) fn wal_head_put(&self, seq: u64, head_json: Vec<u8>) -> TxnOp {
            let end = prefix_end(self.keys.wl_pfx().as_bytes()).unwrap_or_else(|| B::from_static(&[0])); match seq.checked_add(1) {
                Some(next) => TxnOp::txn(Txn::new().when([Compare::version(self.keys.wl(next), CompareOp::Equal, 0).with_range(end.to_vec())]).and_then([put_op(self.keys.wh(), head_json)])),
                None => put_op(self.keys.wh(), head_json),
            }
        }
        async fn prune_chunked(&self, mut s: Vec<u8>, stop: Vec<u8>, ep: Epoch, ctx: &str) -> R<()> {
            const CHUNK: i64 = 1024;
            loop {
                let o = GetOptions::new().with_range(stop.clone()).with_limit(CHUNK + 1).with_keys_only();
                let page = self.get(s.clone(), Some(o), ctx).await?;
                let end = page.kvs().get(CHUNK as usize).map_or_else(|| stop.clone(), |k| k.key().to_vec());
                self.txn_fenced(self.cmp_ep_and_lease(ep), vec![TxnOp::delete(s, Some(DeleteOptions::new().with_range(end.clone())))], ctx).await?;
                brk_if!(end == stop); s = end;
            }
            Ok(())
        }
        // BUG-92: do not delete staged manifest blob on ambiguous transport/timeout error.
        async fn publish_manifest_txn(&self, m: &Mf, ep: Epoch, hrev: i64, lid: Option<i64>, idemp: bool, ctx: &str) -> Result<u64, Cpe> {
            let enc = m.encode_for_store().map_err(Cpe::Other)?; let (dig, path) = (blob_digest(&enc), epoch_manifest_path_unique(ep, m.manifest_id));
            self.store.put(&path, enc).await.map_err(Cpe::Other)?;
            if let Some(dr) = self.dr_committer.get() && dr.is_strict() {
                dr.commit_manifest_slot(m, &path, dig).await?;
            }
            let rj = enc_vec(&Mref::from_manifest(m.manifest_id, m, path.clone(), Some(dig))).map_err(Cpe::Other)?;
            let mut cmps = vec![self.cmp_ep(ep), cmp_mod(self.keys.mh(), hrev)];
            when!(let Some(l) = lid => cmps.push(cmp_lease(self.keys.claim(), l)));
            managed::session_guards(&self.cfg, self.member_lease_id.load(ACQ), &mut cmps);
            let mut ops = vec![put_op(self.keys.mh(), rj.clone()), put_op(self.keys.ml(m.manifest_id), rj)];
            if hrev == 0 && self.cfg.managed.is_some() {
                self.finish_init(&mut cmps, &mut ops).await.map_err(Cpe::Other)?;
            }
            let mut txn = Txn::new().when(cmps).and_then(ops);
            when!(idemp => txn = txn.or_else([get_op(self.keys.ep()), get_op(self.keys.mh())]));
            let resp = self.txn(txn, ctx).await.map_err(Cpe::Other)?;
            if resp.succeeded() {
                if let Some(dr) = self.dr_committer.get() && !dr.is_strict()
                    && let Err(e) = dr.commit_manifest_slot(m, &path, dig).await
                {
                    tracing::warn!("async DR manifest commit slot failed for {} id {}: {e:?}", dr.ls_id, m.manifest_id);
                }
                *self.last_manifest_path.lock() = Some((m.manifest_id, path));
                return Ok(resp.header().map_or(0, |h| h.revision() as u64));
            }
            if idemp {
                let (cep, kv) = parse_or_else(&resp); if cep == ep && let Some((mr, val)) = kv && let Ok(ex) = serde_json::from_slice::<Mref>(&val)
                    && ex.manifest_id == m.manifest_id && ex.writer_epoch == m.writer_epoch && ex.content_digest == Some(dig)
                {
                    when!(ex.object_path != path => self.store.delete(&path).await.ok());
                    *self.last_manifest_path.lock() = Some((ex.manifest_id, ex.object_path)); return Ok(mr as u64);
                }
            }
            let _ = self.store.delete(&path).await; Err(Cpe::AlreadyExists)
        }
        // Fence markers and oversized segments bypass the pending-WAL archiver.
        // On retry only the canonical object survived the etcd CAS.
        async fn record_direct_wal(&self, entry: &Wref) {
            if let Some(dr) = self.dr_committer.get() && !dr.is_strict()
                && let Err(e) = dr.commit_wal_slot(std::slice::from_ref(entry), entry.writer_epoch, 0).await
            {
                tracing::warn!("async DR WAL commit slot failed for {} seq {}: {e:?}", dr.ls_id, entry.wal_seq);
            }
        }
        async fn publish_wal_impl(&self, stamped: &Wref, ep: Epoch) -> Result<(), Cpe> {
            if let Some(dr) = self.dr_committer.get() && dr.is_strict() {
                dr.commit_wal_slot(std::slice::from_ref(stamped), ep, 0).await?;
            }
            let (rj, lk) = (enc_vec(stamped).map_err(Cpe::Other)?, self.keys.wl(stamped.wal_seq));
            let mut cmps = self.cmp_ep_and_lease(ep);
            cmps.push(cmp_absent(lk.as_str()));
            let txn = Txn::new().when(cmps)
                .and_then([put_op(lk.as_str(), rj.clone()), self.wal_head_put(stamped.wal_seq, rj)])
                .or_else([get_op(self.keys.ep()), get_op(lk.as_str())]);
            let resp = match self.txn(txn, "txn commit_wal").await {
                Ok(resp) => resp,
                Err(err) => {
                    if let Ok(probe) = self.txn(Txn::new().and_then([get_op(self.keys.ep()), get_op(lk.as_str())]), "probe commit_wal").await {
                        let (_, existing) = parse_or_else(&probe);
                        if let Some((_, val)) = existing && let Ok(canon) = dec_json::<Wref>(&val) {
                            when!(canon.object_path != stamped.object_path => self.store.delete(&stamped.object_path).await.ok());
                            if wal_ref_matches(&canon, stamped, stamped.writer_epoch) {
                                self.record_direct_wal(&canon).await;
                                return Ok(());
                            }
                            return Err(Cpe::AlreadyExists);
                        }
                    }
                    return Err(Cpe::Other(E::CommitOutcomeUnknown(format!("etcd WAL publish outcome unknown at epoch {ep} seq {}: {err}", stamped.wal_seq))));
                }
            };
            if resp.succeeded() {
                self.record_direct_wal(stamped).await;
                return Ok(());
            }
            let (epoch, existing) = parse_or_else(&resp); if let Some((_, val)) = existing {
                let canon: Wref = dec_json(&val).map_err(Cpe::Other)?;
                when!(canon.object_path != stamped.object_path => self.store.delete(&stamped.object_path).await.ok());
                if epoch == ep && wal_ref_matches(&canon, stamped, stamped.writer_epoch) {
                    self.record_direct_wal(&canon).await;
                    return Ok(());
                }
            }
            Err(Cpe::AlreadyExists)
        }
        async fn open_fence_impl(&self, term: u64, lid: Option<i64>) -> R<(Mf, u64)> {
            let member_id = managed::session_id(&self.cfg)?;
            if self.cfg.managed.is_some() && lid.is_none() { return Err(E::WriterFenced); }
            Self::verify_marker(&self.cfg, &self.store).await?;
            let mut fenced_ep = None; for _ in 0..16 {
                let ((pep, erev), (ph, _)) = self.read_ep_head().await?;
                bail_if!(ph.as_ref().is_some_and(|h| h.lease_term > 0 && term < h.lease_term), E::WriterFenced);
                let nep = pep.max(ph.as_ref().map_or(0, |h| h.writer_epoch)) + 1; let mut cmps = vec![cmp_mod(self.keys.ep(), erev)];
                when!(self.voter_config.get().is_none() => cmps.push(cmp_absent(self.keys.voters())));
                when!(let Some(l) = lid => cmps.push(cmp_lease(self.keys.claim(), l)));
                let mut writes = vec![put_op(self.keys.ep(), nep.to_string())];
                self.guard_open(ph.is_some(), member_id, &mut cmps, &mut writes).await?;
                let txn = Txn::new().when(cmps).and_then(writes)
                    .or_else([get_op(self.keys.voters()), get_op(self.keys.claim())]);
                let resp = self.txn(txn, "txn fence_epoch").await?; when!(resp.succeeded() => fenced_ep = Some(nep); break);
                let ops = resp.op_responses();
                bail_if!(self.voter_config.get().is_none() && matches!(ops.first(), Some(TGet(g)) if !g.kvs().is_empty()), sto("active WAL voters required to recover or disable the direct log"));
                bail_if!(lid.is_some_and(|l| matches!(ops.get(1), Some(TGet(g)) if g.kvs().first().is_none_or(|k| k.lease() != l))), E::WriterFenced);
            }
            let nep = fenced_ep.ok_or(E::WriterFenced)?;
            self.member_lease_id.store(member_id, REL);
            self.active_lease_id.store(lid.unwrap_or(0), REL);
            self.recover_voters(nep, lid).await?;
            let ((cep, _), (ph, hrev)) = self.read_ep_head().await?; bail_if!(cep != nep, E::WriterFenced); let next = match ph {
                None => { let mut m = Mf::initial(); (m.writer_epoch, m.lease_term) = (nep, term); m }
                Some(hr) => {
                    bail_if!(hr.lease_term > 0 && term < hr.lease_term, E::WriterFenced); let mut prev = self.load_mref(&hr).await?;
                    let wals = self.list_wal_refs_after(prev.last_flushed_wal_seq).await?;
                    if self.cfg.managed.is_some() {
                        self.verify_managed_history(&hr, &prev, &wals).await?;
                    }
                    prev.epoch_wal_history = merge_epoch_wal_history(&prev.epoch_wal_history, &wals);
                    (prev.manifest_id, prev.writer_epoch, prev.lease_term) = (prev.manifest_id + 1, nep, prev.lease_term.max(term));
                    prev.prev_manifest_path = Some(hr.object_path); prev
                }
            }; let rev = self.publish_manifest_txn(&next, nep, hrev, lid, false, "publish_fenced").await
                .map_err(|e| pick!(let Cpe::Other(e) = e => e ; E::WriterFenced))?;
            Ok((next, rev))
        }
        async fn commit_mf_impl(&self, next: &Mf, ep: Epoch, rev: u64) -> Result<u64, Cpe> {
            if let Some(g) = self.voters.get() && next.last_flushed_wal_seq > g.indexed() {
                self.flush_voters().await.map_err(direct::classify)?; let idx = g.indexed();
                bail_if!(next.last_flushed_wal_seq > idx && (g.has_pending() || next.last_flushed_wal_seq > idx.saturating_add(1)), Cpe::AlreadyExists);
            }
            let mut ts = next.clone(); if let Some((pid, pp)) = self.last_manifest_path.lock().clone() && pid.saturating_add(1) == ts.manifest_id
            {
                ts.prev_manifest_path = Some(pp.clone()); if let Some(ref df) = ts.pending_delta {
                    let mut updated = (**df).clone(); updated.prev_manifest_path = pp; ts.pending_delta = Some(Arc::new(updated));
                }
            } else {
                // Unknown unique ULID predecessor path -> emit a full self-contained checkpoint.
                ts.pending_delta = None; ts.delta_chain_depth = 0;
            }
            let lid = self.active_lease_id.load(ACQ);
            self.publish_manifest_txn(&ts, ep, rev as i64, (lid != 0).then_some(lid), true, "commit_manifest").await
        }
        async fn prune_wal_impl(&self, max_s: u64, ep: Epoch) -> R<()> {
            let o = GetOptions::new().with_range(self.keys.pend(max_s.saturating_add(1))).with_limit(1).with_keys_only();
            bail_if!(!self.get(self.keys.pend(0), Some(o), "check pending").await?.kvs().is_empty(), sto("WAL archive still pending"));
            self.prune_chunked(self.keys.wl(0).into_bytes(), self.keys.wl(max_s.saturating_add(1)).into_bytes(), ep, "prune wal/log").await
        }
    }
    async fn list_index<T: serde::de::DeserializeOwned>(&self, f: String, p: String, c: &str) -> R<Vec<T>> {
        let end = prefix_end(p.as_bytes()).unwrap_or_else(|| B::from_static(&[0]));
        let (mut cli, mut cur, mut out) = (self.client.active(), f.as_bytes().to_vec(), vec![]);
        let (mut rev, mut lim, mut rest, mut ret) = (0, 256, false, 0); loop {
            let opts = GetOptions::new().with_range(end.to_vec()).with_limit(lim).with_sort(SortTarget::Key, SortOrder::Ascend).with_revision(rev);
            let page = match cli.get(cur.clone(), Some(opts)).await {
                Ok(p) => p, Err(etcd_client::Error::GRpcStatus(s))
                    if lim > 1 && s.message().contains("decoded message length too large") => { lim /= 2; continue; }
                Err(etcd_client::Error::GRpcStatus(s))
                    if rev > 0 && !rest && s.message().contains("required revision has been compacted") =>
                { out.clear(); (cur, rev, rest) = (f.as_bytes().to_vec(), 0, true); continue; }
                Err(etcd_client::Error::GRpcStatus(s)) if s.code() as i32 == 14 && ret < 6 => {
                    tokio::time::sleep(ms(10 << ret)).await; ret += 1; continue;
                }
                Err(e) => return Err(map_err(c, e)),
            }; ret = 0; for kv in page.kvs() { out.push(dec_json(kv.value())?); }
            ret_if!(!page.more(), Ok(out)); when!(rev == 0 => rev = page.header().ok_or_else(|| sto(format!("etcd {c}: no rev")))?.revision());
            let last = page.kvs().last().ok_or_else(|| sto(format!("etcd {c}: empty page")))?; cur = last.key().to_vec(); cur.push(0);
        }
    }
}
#[async_trait]
impl WalUploadBackend for EtcdMetadataBackend {
    async fn upload(&self, seg: &Wref, enc: B, ep: Epoch) -> Result<Wref, Cpe> {
        let (dig, path) = (blob_digest(&enc), epoch_wal_path_unique(ep, seg.wal_seq)); self.store.put(&path, enc).await.map_err(Cpe::Other)?;
        Ok(Wref { object_path: path, content_digest: Some(dig),..seg.clone() })
    }
    async fn publish(&self, s: &Wref, ep: Epoch) -> Result<(), Cpe> { self.publish_wal_impl(s, ep).await }
}
#[async_trait]
impl MetadataCommitBackend for EtcdMetadataBackend {
    fn uses_epoch_paths(&self) -> bool { true }
    fn replicated_backend(&self) -> Option<&dyn crate::coord::ReplicatedWal> { Some(self) }
    fn dr_committer(&self) -> Option<&crate::dr::DrStreamCommitter> { self.dr_committer.get() }
    fn configure_dr(&self, committer: crate::dr::DrStreamCommitter) -> R<()> {
        let _ = self.dr_committer.set(committer);
        Ok(())
    }
    fn wal_upload_backend(&self) -> Option<&dyn WalUploadBackend> { Some(self) }
    async fn pitr_barrier(&self) -> R<()> { self.wait_voter_index().await }
    async fn load_latest_manifest(&self) -> R<Option<Mf>> { self.load_latest_manifest_after(0).await }
    async fn open_and_fence_manifest(&self, term: u64, lid: Option<i64>) -> R<(Mf, u64)> { self.open_fence_impl(term, lid).await }
    async fn commit_manifest(&self, next: &Mf, ep: Epoch, rev: u64) -> Result<u64, Cpe> { self.commit_mf_impl(next, ep, rev).await }
    async fn load_latest_manifest_after(&self, after: u64) -> R<Option<Mf>> {
        let g = etcd_get_json::<Mref>(&self.client.active(), self.keys.mh(), "manifest/head").await?; let hr = some_or!(g => return Ok(None));
        ret_if!(hr.manifest_id <= after, Ok(None)); Ok(Some(self.load_mref(&hr).await?))
    }
    async fn list_manifest_refs(&self) -> R<Vec<Mref>> { let p = self.keys.ml_pfx(); self.list_index(p.clone(), p, "list manifest/log").await }
    async fn commit_wal_segment(&self, e: &Wref, b: B, ep: Epoch) -> Result<(), Cpe> {
        self.flush_voters().await.map_err(direct::classify)?; let up = self.upload(e, b, ep).await?;
        self.publish(&up, ep).await?; when!(let Some(g) = self.voters.get() => g.indexed_through(e.wal_seq).map_err(direct::classify)?); Ok(())
    }
    async fn list_wal_refs_after(&self, after: u64) -> R<Vec<Wref>> {
        let f = some_or!(after.checked_add(1) => return Ok(vec![])); self.list_index(self.keys.wl(f), self.keys.wl_pfx(), "list wal/log").await
    }
    async fn get_wal_ref(&self, seq: u64) -> R<Option<Wref>> { etcd_get_json(&self.client.active(), self.keys.wl(seq), "get wal/log").await }
    async fn prune_wal_index_le(&self, max_s: u64, ep: Epoch) -> R<()> { self.prune_wal_impl(max_s, ep).await }
    async fn prune_manifest_index_le(&self, max_id: u64, ep: Epoch) -> R<()> {
        ret_if!(max_id == 0, Ok(())); let (s, e) = (self.keys.ml(0).into_bytes(), self.keys.ml(max_id.saturating_add(1)).into_bytes());
        self.prune_chunked(s, e, ep, "prune manifest/log").await
    }
    async fn metadata_heads(&self) -> R<Option<(u64, u64)>> {
        let (m, w) = get_pair(&self.client.active(), self.keys.mh(), self.keys.wh(), "heads").await?;
        let mid = kv_json::<Mref>(&m)?.map_or(0, |r| r.manifest_id); let wseq = kv_json::<Wref>(&w)?.map_or(0, |r| r.wal_seq); Ok(Some((mid, wseq)))
    }
    async fn watch_metadata_notify(&self, srx: watch::Receiver<bool>) -> R<Option<mpsc::Receiver<()>>> {
        let o = GetOptions::new().with_prefix().with_keys_only().with_limit(1);
        let rev = resp_rev(&self.get(self.keys.meta(), Some(o), "init watch meta/").await?); let (tx, rx) = mpsc::channel(1);
        for k in [self.keys.wh(), self.keys.mh()] { spawn_watcher(self.client.clone(), k, rev, srx.clone(), WatchMode::MetaNotify(tx.clone())); }
        Ok(Some(rx))
    }
}
def_fns! {
pub async fn bootstrap_etcd_from_object_store_impl(scfg: &Ocfg, ecfg: &Ec, force: bool) -> R<Cbr> {
    let (store, mut cli, keys) = (Osc::offline_source(scfg)?, connect_etcd(ecfg).await?, EtcdKeys::new(ecfg));
    let init = !force && !etcd_get(&cli, keys.ep(), None, "check epoch").await?.kvs().is_empty();
    bail_if!(init, sto(format!("etcd '{}' already initialized (--force)", keys.0)));
    // BUG-71 & Phase A4: validate and load full + incremental SMDBMNF4 manifest history BEFORE wiping etcd on --force.
    let (mp, wp) = discover_offline_history(&store).await?;
    let ms = load_manifest_history_from_store(&store, &mp).await?;
    let (lmid, lmp, lm) = ms.last().cloned().ok_or_else(|| sto("source has no manifest"))?; let ws = load_parallel(wp, 32, |(seq, p)| {
        let s = store.clone(); async move {
            s.get_wal(&p).await?.map(|r| {
                let d = blob_digest(&r);
                WalSegment::decode(&r).map(|g| { Wref::new(seq, g.writer_epoch, g.max_ts, g.commit_unix_ms, p, g.is_fence_marker, Some(d)) })
            }).transpose()
        }
    }).await?; let ha_term = lm.lease_term.max(LeaseCoordinator::new(store).latest_claimed_term().await?); if force {
        let opts = Some(DeleteOptions::new().with_prefix()); cli.delete(format!("{}/", keys.0), opts).await.map_err(|e| map_err("wipe keyspace", e))?;
    }
    let mut ops = Vec::with_capacity(ms.len() + ws.len());
    for (id, p, m) in &ms { ops.push((keys.ml(*id), enc_vec(&Mref::from_manifest(*id, m, p.clone(), None))?)); }
    let mut lseq = lm.last_flushed_wal_seq; for w in &ws { ops.push((keys.wl(w.wal_seq), enc_vec(w)?)); lseq = lseq.max(w.wal_seq); }
    let run_bs = |batch: &[(String, Vec<u8>)], ctx: &'static str| {
        let (c, base, ek) = (cli.clone(), keys.0.clone(), keys.ep());
        let puts: Vec<_> = batch.iter().map(|(k, v)| put_op(k.as_str(), v.clone())).collect(); async move {
            let t = pick!(force => Txn::new() ; Txn::new().when([cmp_absent(ek)])); let ok = etcd_txn(&c, t.and_then(puts), ctx).await?.succeeded();
            bail_if!(!force && !ok, sto(format!("etcd '{base}' concurrently initialized"))); Ok::<(), E>(())
        }
    }; for c in ops.chunks(128) { run_bs(c, "bootstrap log txn").await?; }
    let mut hops = vec![(keys.mh(), enc_vec(&Mref::from_manifest(lmid, &lm, lmp, None))?)];
    when!(let Some(lw) = ws.last() => hops.push((keys.wh(), enc_vec(lw)?)));
    when!(ha_term > 0 => hops.push((keys.term(), ha_term.to_string().into_bytes())));
    hops.push((keys.ep(), lm.writer_epoch.to_string().into_bytes())); run_bs(&hops, "bootstrap head txn").await?;
    Ok(Cbr { writer_epoch: lm.writer_epoch, manifest_id: lmid, manifests_registered: ms.len(), wals_registered: ws.len(), latest_wal_seq: lseq })
}
}
