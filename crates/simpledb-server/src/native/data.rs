use super::rpc::{Call, Reply, decode, encode};
use super::*;
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_catalog::native::objects::{ObjectAction, Operation};
use simpledb_common::{
    config::StorageConfig,
    native::{Group, Position},
};
use simpledb_consensus::Peer;
use simpledb_storage::engine::native::gate::Access;
use simpledb_storage::engine::native::transaction::Status as TxStatus;
use simpledb_storage::{
    ObjectStoreClient, StorageEngine,
    cache::TieredCache,
    engine::native::{Action, BatchResult, DataMachine, Frontier, ResultData},
};
use std::collections::BTreeMap;
use tokio::sync::{Mutex, OnceCell};
use uuid::Uuid;

mod pipeline;
pub use pipeline::Measurements;
struct Slot {
    pipeline: pipeline::Writer,
    machine: Arc<DataMachine>,
    serial: Mutex<u64>,
    flush: Mutex<()>,
    upload: Mutex<Option<simpledb_storage::backup::Piece>>,
}
pub(super) struct Data {
    reserved: Arc<parking_lot::Mutex<u64>>,
    pub(super) queries: Arc<simpledb_sql::qos::TenantMemRegistry>,
    pool: OnceCell<Pool>,
    slots: RwLock<BTreeMap<u64, Arc<Slot>>>,
    cache: TieredCache,
    store: ObjectStoreClient,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum DataRead {
    Compute {
        access: Access,
        context: Bytes,
        request: Bytes,
    },
    Capture,
    StrictWindow {
        after: u64,
        round: u64,
    },
    StrictArchive {
        prior: simpledb_storage::backup::Piece,
        owner: simpledb_storage::backup::Owner,
        round: u64,
        end: Position,
        lsn: u64,
    },
    Archive {
        prior: simpledb_storage::backup::Piece,
        owner: simpledb_storage::backup::Owner,
        seal: simpledb_storage::backup::Seal,
    },
    Barrier(Access),
    PointBarrier(Access, Bytes),
    Progress,
    Resolve(Uuid),
    Transaction(Uuid),
    Unfinished,
    Version {
        access: Access,
        key: Bytes,
    },
    Page {
        access: Access,
        start: Bytes,
        end: Bytes,
        rows: usize,
        bytes: usize,
        reverse: bool,
    },
    Point {
        key: Bytes,
        ts: Option<u64>,
    },
}
#[derive(Serialize, Deserialize, Debug)]
pub enum DataReply {
    Computed(Bytes),
    StrictWindow(simpledb_storage::engine::native::strict::Window),
    Captured(simpledb_storage::backup::Piece),
    Progress(Position, Frontier),
    Barrier(Position, Frontier, u64),
    Applied(ResultData),
    Resolution(Option<BatchResult>),
    Transaction(Option<Box<TxStatus>>),
    Unfinished(Vec<TxStatus>),
    Version(Option<u64>),
    Page(Vec<(Bytes, Bytes)>, bool),
    Point(Option<(u64, Bytes)>),
}
impl Data {
    pub fn new(store: ObjectStoreClient) -> DbResult<Self> {
        Ok(Self {
            reserved: Default::default(),
            queries: simpledb_sql::qos::TenantMemRegistry::new(),
            pool: Default::default(),
            slots: Default::default(),
            cache: TieredCache::new(StorageConfig::default().block_cache_bytes, None),
            store,
        })
    }
    fn local(&self, id: u64) -> DbResult<Arc<Slot>> {
        self.slots
            .read()
            .get(&id)
            .cloned()
            .ok_or_else(|| crate::busy_err("stream not hosted"))
    }
    pub fn pipelines(&self) -> BTreeMap<u64, Measurements> {
        self.slots
            .read()
            .iter()
            .map(|(&id, s)| (id, s.pipeline.metrics()))
            .collect()
    }
    pub fn objects(&self) -> simpledb_storage::store::ObjectStoreMetricsSnapshot {
        self.store.metrics()
    }
    pub fn sync_stats(&self) -> Option<simpledb_consensus::SyncStats> {
        self.pool.get().map(|p| p.journal().sync_stats())
    }
    pub fn cursors(&self) -> BTreeMap<u64, Frontier> {
        self.slots
            .read()
            .iter()
            .map(|(g, s)| (*g, s.machine.cursor()))
            .collect()
    }
}
impl Cluster {
    pub fn local_machine(&self, id: u64) -> DbResult<Arc<DataMachine>> {
        Ok(self.data.local(id)?.machine.clone())
    }
    pub(super) async fn local_write(
        &self,
        id: u64,
        peer: &Peer,
        action: Action,
    ) -> DbResult<DataReply> {
        let slot = self.data.local(id)?;
        if let Action::Transaction(step) = action {
            return slot.pipeline.submit(*step, peer.status().term).await;
        }
        let mut seen = slot.serial.lock().await;
        let term = slot.enter(peer, &mut seen).await?;
        if let Action::Batch(b) = &action
            && slot.machine.receipt(b.request).is_none()
        {
            slot.machine.check_write(b.timestamp)?;
        }
        if let Action::Stage(b, _) | Action::Fence(b, None) = &action
            && let simpledb_storage::engine::native::gate::Operation::Rewrite { plan, .. } =
                &b.operation
            && !slot.machine.has_barrier(b.job)
        {
            slot.machine.check_write(plan.commit)?;
        }
        let incoming = match &action {
            Action::Batch(b) if slot.machine.receipt(b.request).is_none() => Some(&b.writes),
            Action::Stage(b, writes) if !slot.machine.has_barrier(b.job) => Some(writes),
            _ => None,
        };
        let _reservation = if let Some(ops) = incoming {
            let bytes = ops.iter().map(|w| w.approx_bytes() as u64).sum::<u64>();
            Some(
                self.data
                    .reserve(&slot, &self.spec.dr, &self.volume.path, bytes, 0)?,
            )
        } else {
            None
        };
        let quiet = matches!(action, Action::Seal(_) | Action::Protect(_));
        let cmd = slot.machine.command(term, action);
        let receipt = slot.ordered(peer, encode(&cmd)?, &mut seen).await?;
        let result = decode::<DbResult<ResultData>>(&receipt.result)??;
        if quiet && slot.machine.needs_freeze() && !slot.machine.waiting_for_publication(u64::MAX) {
            // The next round is not admitted yet. Freeze at this naturally
            // drained boundary so steady prewrites cannot starve a flush.
            let freeze = Action::Freeze {
                through: slot.machine.cursor().visible_lsn,
            };
            let cmd = slot.machine.command(term, freeze);
            let ack = slot.ordered(peer, encode(&cmd)?, &mut seen).await?;
            decode::<DbResult<ResultData>>(&ack.result)??;
        }
        Ok(DataReply::Applied(result))
    }
    pub(super) async fn local_read(
        &self,
        id: u64,
        peer: &Peer,
        q: &DataRead,
    ) -> DbResult<DataReply> {
        if let DataRead::Barrier(access) | DataRead::PointBarrier(access, _) = q {
            let slot = self.data.local(id)?;
            let m = &slot.machine;
            let mut at = peer.read_index().await?;
            let mut seen = slot.serial.lock().await;
            if slot.enter(peer, &mut seen).await? != at.term {
                return Err(DbError::WriterFenced);
            }
            // A write, resolution or Protect may have won the serial gate
            // while this reader was collecting its batched proof. Do not
            // pair that earlier index with a newer visibility frontier.
            if *m.subscribe().borrow() > at.index {
                at = peer.read_index().await?;
                if *seen != at.term || *m.subscribe().borrow() > at.index {
                    return Err(DbError::WriterFenced);
                }
            }
            let cur = m.cursor();
            m.check_access(access)?;
            if let DataRead::PointBarrier(_, key) = q {
                m.check_point_pending(access, key)?;
            } else if m.waiting_for_publication(access.ts) {
                return Err(crate::busy_err("read waiting for publication"));
            } else if m.has_pending_read(access) {
                return Err(crate::busy_err("read waiting for primary decision"));
            }
            if cur.read_floor < access.ts
                || cur
                    .clock
                    .is_none_or(|p| p.exclusive < access.proof.exclusive)
            {
                let cmd = m.command(
                    at.term,
                    Action::ReadFloor {
                        proof: access.proof,
                        observed: access.ts,
                    },
                );
                let receipt = slot.ordered(peer, encode(&cmd)?, &mut seen).await?;
                decode::<DbResult<ResultData>>(&receipt.result)??;
                at = receipt.position;
            }
            m.observe(access.ts);
            if peer.status().term != at.term || !peer.status().is_leader() {
                return Err(DbError::WriterFenced);
            }
            return Ok(DataReply::Barrier(at, m.cursor(), m.max_read()));
        }
        let machine = self.local_machine(id)?;
        let at = peer.read_index().await?;
        let reply = match q {
            DataRead::Compute {
                access,
                context,
                request,
            } => {
                machine.check_access(access)?;
                let view = machine.view();
                let out = self.compute(view, access, context, request).await?;
                DataReply::Computed(out)
            }
            DataRead::StrictWindow { after, round } => {
                DataReply::StrictWindow(machine.strict_window(*after, *round)?)
            }
            DataRead::StrictArchive {
                prior,
                owner,
                round,
                end,
                lsn,
            } => {
                if owner.identity != self.spec.identity {
                    return Err(DbError::WriterFenced);
                }
                machine.strict_target(prior.position.index, *round, *end, *lsn)?;
                let p = self
                    .backup
                    .repo
                    .archive(peer, owner, *round, prior, *end, *lsn)
                    .await?;
                DataReply::Captured(p)
            }
            DataRead::Archive { prior, owner, seal } => {
                if machine.cursor().sealed.as_ref() != Some(seal)
                    || owner.identity != self.spec.identity
                {
                    return Err(DbError::WriterFenced);
                }
                let slot = self.data.local(id)?;
                let mut cache = slot.upload.lock().await;
                let piece = if let Some(p) = cache
                    .as_ref()
                    .filter(|p| p.position == seal.at && p.first == prior.position.index + 1)
                {
                    p.clone()
                } else {
                    let piece = self
                        .backup
                        .repo
                        .archive(peer, owner, seal.round, prior, seal.at, seal.lsn)
                        .await?;
                    *cache = Some(piece.clone());
                    piece
                };
                DataReply::Captured(piece)
            }
            DataRead::Capture => {
                let snapshot = peer.capture().await?;
                let cursor = machine.cursor();
                if cursor.last_changed > snapshot.position.index {
                    return Err(crate::busy_err("base changed"));
                }
                let content = self.backup.repo.put(snapshot.result.into()).await?;
                DataReply::Captured(simpledb_storage::backup::Piece {
                    position: snapshot.position,
                    first: 0,
                    content,
                    lsn: cursor.lsn,
                })
            }
            DataRead::Barrier(_) | DataRead::PointBarrier(_, _) => unreachable!(),
            DataRead::Progress => DataReply::Progress(at, machine.cursor()),
            DataRead::Transaction(id) => {
                DataReply::Transaction(machine.transaction_status(*id).map(Box::new))
            }
            DataRead::Unfinished => DataReply::Unfinished(machine.unfinished()),
            DataRead::Resolve(key) => DataReply::Resolution(machine.receipt(*key)),
            DataRead::Version { access, key } => {
                machine.check_access(access)?;
                let view = machine.view();
                DataReply::Version(
                    view.get_latest_commit_ts(key, access.ts.min(view.limit()))
                        .await?,
                )
            }
            DataRead::Page {
                access,
                start,
                end,
                rows,
                bytes,
                reverse,
            } => {
                machine.check_access(access)?;
                let view = machine.view();
                let ts = access.ts.min(view.limit());
                let rows = (*rows).clamp(1, 8192);
                let bytes = (*bytes).clamp(1, 4 << 20);
                if *reverse {
                    let mut entries = view
                        .scan_raw_ordered(start, end, ts, Some(rows + 1), true)
                        .await?;
                    let mut used = 0usize;
                    let n = entries
                        .iter()
                        .take(rows)
                        .take_while(|(k, v)| {
                            let first = used == 0;
                            used = used.saturating_add(k.len() + v.len());
                            first || used <= bytes
                        })
                        .count();
                    let more = n < entries.len();
                    entries.truncate(n);
                    DataReply::Page(entries, more)
                } else {
                    let p = view.scan_raw_budgeted(start, end, ts, rows, bytes).await?;
                    DataReply::Page(p.entries, p.has_more)
                }
            }
            DataRead::Point { key, ts } => {
                let view = machine.view();
                DataReply::Point(
                    view.get_raw_with_ts(key, ts.unwrap_or(view.limit()).min(view.limit()))
                        .await?,
                )
            }
        };
        let current = peer.status();
        if !current.is_leader() || current.term != at.term {
            return Err(DbError::WriterFenced);
        }
        Ok(reply)
    }
    pub async fn read_barrier(
        &self,
        id: u64,
        snap: &Snapshot,
        tables: Vec<u64>,
    ) -> DbResult<(Position, Frontier)> {
        self.read_barrier_floor(id, snap, tables)
            .await
            .map(|(at, frontier, _)| (at, frontier))
    }
    pub async fn read_barrier_floor(
        &self,
        id: u64,
        snap: &Snapshot,
        tables: Vec<u64>,
    ) -> DbResult<(Position, Frontier, u64)> {
        self.read_barrier_for(id, snap, tables, None).await
    }
    pub async fn read_barrier_for(
        &self,
        id: u64,
        snap: &super::Snapshot,
        tables: Vec<u64>,
        key: Option<Bytes>,
    ) -> DbResult<(Position, Frontier, u64)> {
        let access = Access {
            instance: snap.instance,
            ts: snap.ts,
            proof: snap.ticket.guard,
            tables,
            schema: snap.ticket.schema,
            epoch: 1,
        };
        let q = match key {
            Some(k) => DataRead::PointBarrier(access, k),
            None => DataRead::Barrier(access),
        };
        match self.read_group(id, q).await? {
            DataReply::Barrier(at, cur, floor) => Ok((at, cur, floor)),
            _ => Err(crate::cor_err("missing read proof")),
        }
    }
    pub async fn read_group(&self, id: u64, q: DataRead) -> DbResult<DataReply> {
        match self.route(id, &Call::DataRead(id, q)).await? {
            Reply::Data(v) => Ok(v),
            _ => Err(crate::cor_err("unexpected data read reply")),
        }
    }
    pub async fn write_group(&self, id: u64, command: Action) -> DbResult<ResultData> {
        match self.route(id, &Call::DataWrite(id, command)).await? {
            Reply::Data(DataReply::Applied(v)) => Ok(v),
            _ => Err(crate::cor_err("unexpected data write reply")),
        }
    }
    async fn mount(&self, g: &Group) -> DbResult<()> {
        let id = g.id;
        let pool = self
            .data
            .pool
            .get_or_try_init(|| async {
                let p = Pool::open(&self.volume.path.join("data"), &self.net, false, 2)?;
                p.journal().merge_writes(!self.baseline.sync);
                Ok::<_, DbError>(p)
            })
            .await?;
        let machine = DataMachine::new(
            &self.spec,
            g.clone(),
            StorageConfig::default(),
            self.data.store.clone(),
            Some(self.data.cache.clone()),
        )
        .await?;
        let rep = Replica {
            identity: self.spec.identity,
            group: g.clone(),
            peer: self.net.local(),
            learner: false,
        };
        if !self.volume.exists(id) {
            restore::seed_replica(&self.backup.repo, pool, &rep, machine.as_ref()).await?;
        }
        let peer = pool
            .start(
                rep,
                !self.volume.exists(id),
                machine.clone(),
                self.baseline.settings(),
            )
            .await?;
        self.volume.bind(id)?;
        self.net.attach(g, peer.clone())?;
        self.data.slots.write().insert(
            id,
            Arc::new_cyclic(|slot| Slot {
                pipeline: pipeline::Writer::new(self, slot.clone(), peer),
                machine,
                serial: Mutex::new(0),
                flush: Mutex::new(()),
                upload: Mutex::new(None),
            }),
        );
        Ok(())
    }

    async fn flush(&self, id: u64, peer: &Peer, slot: &Slot) -> DbResult<()> {
        let Ok(_g) = slot.flush.try_lock() else {
            return Ok(());
        };
        let term = peer.status().term;
        let machine = &slot.machine;
        if !machine.has_frozen() && machine.needs_freeze() {
            self.local_write(
                id,
                peer,
                Action::Freeze {
                    through: machine.cursor().visible_lsn,
                },
            )
            .await?;
        }
        let Some(upload) = machine.plan_flush().await? else {
            return Ok(());
        };
        for (sst, v) in &upload.plan.files {
            let owner = ulid::Ulid::from_string(&sst.id).map_err(crate::cor_err)?;
            self.write_meta(MetaCommand::Object(ObjectAction {
                object: v.clone(),
                operation: Operation::Pin(Uuid::from_bytes(owner.to_bytes())),
            }))
            .await?;
        }
        upload.upload().await?;
        if peer.status().term != term {
            return Err(DbError::WriterFenced);
        }
        self.local_write(id, peer, Action::Install(upload.plan))
            .await?;
        Ok(())
    }

    pub(super) async fn serve_streams(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let provisioned = self
            .spec
            .groups()
            .filter(|g| g.id != META && g.voters.contains(&self.net.local()))
            .collect::<Vec<_>>();
        let mut tick = crate::skip_interval(Duration::from_millis(200));
        let mut authorized = false;
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut shutdown)=>break,_=tick.tick()=>{}}
            // An already bound stream starts independently of M. Only a new disk needs
            // a linearizable authorization from the initialized bootstrap directory.
            let mut missing = false;
            for group in &provisioned {
                if self.net.peer(group.id).is_some() {
                    continue;
                }
                if !self.volume.exists(group.id) && !authorized {
                    missing = true;
                    continue;
                }
                if let Err(e) = self.mount(group).await {
                    tracing::error!(group=group.id,%e,"stream could not mount");
                }
            }
            if missing
                && !authorized
                && let Ok(layout) = self.directory().await
            {
                authorized = provisioned.iter().all(|g| {
                    layout.placements.get(&g.id).is_some_and(|p| {
                        p.group == *g && p.peers.get(&self.net.local()) == Some(&self.net.local())
                    })
                });
            }
            for (id, cursor) in self.data.cursors() {
                let Some(peer) = self.net.peer(id).filter(|p| p.status().is_leader()) else {
                    continue;
                };
                if cursor.initialized.is_none() {
                    let init = Action::Initialize {
                        bootstrap: self.spec.bootstrap_id,
                        digest: self.spec.digest(),
                    };
                    if let Err(e) = self.local_write(id, &peer, init).await {
                        tracing::debug!(id,%e,"stream initialization pending");
                    }
                } else if let Ok(slot) = self.data.local(id)
                    && (slot.machine.needs_freeze() || slot.machine.has_frozen())
                {
                    let cluster = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = cluster.flush(id, &peer, &slot).await {
                            tracing::warn!(id,%e,"stream flush pending");
                        }
                    });
                }
            }
        }
    }
}
