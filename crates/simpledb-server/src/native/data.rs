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

struct Slot {
    machine: Arc<DataMachine>,
    serial: Mutex<u64>,
    flush: Mutex<()>,
    upload: Mutex<Option<simpledb_storage::backup::Piece>>,
}
pub(super) struct Data {
    pool: OnceCell<Pool>,
    slots: RwLock<BTreeMap<u64, Arc<Slot>>>,
    cache: TieredCache,
    store: ObjectStoreClient,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum DataRead {
    Capture,
    Archive {
        prior: simpledb_storage::backup::Piece,
        owner: simpledb_storage::backup::Owner,
        seal: simpledb_storage::backup::Seal,
    },
    Barrier(Access),
    Progress,
    Resolve(Uuid),
    Transaction(Uuid),
    Unfinished,
    Point {
        key: Bytes,
        ts: Option<u64>,
    },
}
#[derive(Serialize, Deserialize, Debug)]
pub enum DataReply {
    Captured(simpledb_storage::backup::Piece),
    Progress(Position, Frontier),
    Barrier(Position, Frontier),
    Applied(ResultData),
    Resolution(Option<BatchResult>),
    Transaction(Option<Box<TxStatus>>),
    Unfinished(Vec<TxStatus>),
    Point(Option<(u64, Bytes)>),
}
impl Data {
    pub fn new(store: ObjectStoreClient) -> DbResult<Self> {
        Ok(Self {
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
        mut action: Action,
    ) -> DbResult<DataReply> {
        let slot = self.data.local(id)?;
        let mut seen = slot.serial.lock().await;
        let status = peer.status();
        if !status.is_leader() {
            return Err(DbError::WriterFenced);
        }
        if *seen != status.term {
            let at = peer.read_index().await?;
            if at.term != status.term {
                return Err(DbError::WriterFenced);
            }
            slot.machine.observe(slot.machine.cursor().read_floor);
            *seen = at.term;
        }
        if let Action::Batch(b) = &action
            && slot.machine.receipt(b.request).is_none()
        {
            slot.machine.check_write(b.timestamp)?;
        }
        let incoming = match &action {
            Action::Transaction(s) => match &**s {
                simpledb_storage::engine::native::transaction::Step::Start {
                    plan, writes, ..
                } if slot.machine.transaction_status(plan.id).is_none() => Some(writes),
                _ => None,
            },
            Action::Batch(b) if slot.machine.receipt(b.request).is_none() => Some(&b.writes),
            _ => None,
        };
        if let Some(ops) = incoming {
            let incoming = ops.iter().map(|w| w.approx_bytes() as u64).sum::<u64>();
            let debt = self
                .data
                .slots
                .read()
                .values()
                .fold(0u64, |a, s| a.saturating_add(s.machine.cursor().debt));
            if incoming.saturating_add(debt) > self.spec.dr.max_unprotected_bytes
                || fs2::available_space(&self.volume.path).map_err(crate::sto_err)?
                    < self.spec.dr.reserve_disk_bytes.saturating_add(incoming)
                || !slot.machine.accepts_writes(incoming)
            {
                return Err(crate::busy_err(
                    "local backup, disk or flush capacity exhausted",
                ));
            }
        }
        if let Action::Transaction(step) = &mut action {
            slot.machine.validate_transaction(step).await?;
        }
        let cmd = slot.machine.command(status.term, action);
        let receipt = peer.propose(encode(&cmd)?).await?;
        Ok(DataReply::Applied(decode::<DbResult<ResultData>>(
            &receipt.result,
        )??))
    }
    pub(super) async fn local_read(
        &self,
        id: u64,
        peer: &Peer,
        q: &DataRead,
    ) -> DbResult<DataReply> {
        if let DataRead::Barrier(access) = q {
            let slot = self.data.local(id)?;
            let mut seen = slot.serial.lock().await;
            let m = &slot.machine;
            let mut at = peer.read_index().await?;
            let cur = m.cursor();
            if *seen != at.term {
                m.observe(cur.read_floor);
                *seen = at.term;
            }
            m.check_access(access)?;
            if m.has_pending_read(access) {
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
                let receipt = peer.propose(encode(&cmd)?).await?;
                decode::<DbResult<ResultData>>(&receipt.result)??;
                at = receipt.position;
            }
            m.observe(access.ts);
            if peer.status().term != at.term || !peer.status().is_leader() {
                return Err(DbError::WriterFenced);
            }
            return Ok(DataReply::Barrier(at, m.cursor()));
        }
        let machine = self.local_machine(id)?;
        let at = peer.read_index().await?;
        let reply = match q {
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
            DataRead::Barrier(_) => unreachable!(),
            DataRead::Progress => DataReply::Progress(at, machine.cursor()),
            DataRead::Transaction(id) => {
                DataReply::Transaction(machine.transaction_status(*id).map(Box::new))
            }
            DataRead::Unfinished => DataReply::Unfinished(machine.unfinished()),
            DataRead::Resolve(key) => DataReply::Resolution(machine.receipt(*key)),
            DataRead::Point { key, ts } => {
                let view = machine.view();
                DataReply::Point(
                    view.get_raw_with_ts(key, ts.unwrap_or(view.limit()))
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
        let access = Access {
            instance: snap.instance,
            ts: snap.ts,
            proof: snap.ticket.guard,
            tables,
            schema: snap.ticket.schema,
            epoch: 1,
        };
        match self.read_group(id, DataRead::Barrier(access)).await? {
            DataReply::Barrier(at, cur) => Ok((at, cur)),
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
                Pool::open(&self.volume.path.join("data"), &self.net, false, 2)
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
        let peer = pool
            .start(
                rep,
                !self.volume.exists(id),
                machine.clone(),
                Settings::default(),
            )
            .await?;
        self.volume.bind(id)?;
        self.net.attach(g, peer.clone())?;
        self.data.slots.write().insert(
            id,
            Arc::new(Slot {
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
