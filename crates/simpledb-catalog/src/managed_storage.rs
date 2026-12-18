//! Bind a managed namespace to one object root. A staged intent makes an interrupted
//! create resumable without granting a second namespace permission to adopt the root.
use super::etcd_access::{retry_access, storage};
use super::{EtcdGlobalCatalog, dec_json, enc_json};
use etcd_client::{Compare, CompareOp, GetOptions, Txn, TxnOp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_common::cluster::{
    ManagedClusterSpec, ManagedInitState, ManagedNodeRegistration, ManagedSession, STORAGE_MARKER,
};
use simpledb_common::config::{EtcdConfig, ObjectStoreConfig};
use simpledb_common::{DbError, DbResult};
use simpledb_storage::{
    ManifestEntryRef, ObjectStoreClient, coord::etcd::EtcdMetadataBackend,
    store::ConditionalPutError,
};
use std::collections::BTreeMap;
use uuid::Uuid;

fn default_gen_one() -> u64 { 1 }

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Binding {
    format: u32,
    cluster_id: String,
    cluster_uuid: Uuid,
    etcd_cluster_id: u64,
    namespace: String,
    root_digest: String,
    streams: BTreeMap<String, Uuid>,
    #[serde(default = "default_gen_one")]
    generation: u64,
}

/// Build an explicit generation-bound storage binding JSON for DR restore without mutating legacy markers.
pub(crate) fn build_restored_binding_json(
    cluster_id: &str,
    cluster_uuid: Uuid,
    etcd_cluster_id: u64,
    namespace: &str,
    root_digest: &str,
    streams: &BTreeMap<String, Uuid>,
    generation: u64,
) -> DbResult<Vec<u8>> {
    enc_json(&Binding {
        format: 1,
        cluster_id: cluster_id.to_owned(),
        cluster_uuid,
        etcd_cluster_id,
        namespace: namespace.to_owned(),
        root_digest: root_digest.to_owned(),
        streams: streams.clone(),
        generation,
    })
}

fn invalid(reason: &str) -> DbError {
    DbError::Storage(format!(
        "managed storage identity: {reason}; refusing to initialize or adopt data"
    ))
}

fn root(spec: &ManagedClusterSpec) -> DbResult<ObjectStoreConfig> {
    ObjectStoreConfig::from_uri(&spec.storage_root).map_err(DbError::SemanticError)
}

impl Binding {
    fn matches(&self, spec: &ManagedClusterSpec, base: &str, etcd_id: u64) -> DbResult<()> {
        let cfg = root(spec)?;
        let key = cfg
            .canonical_root_key()
            .ok_or_else(|| invalid("no canonical root"))?;
        if self.format != 1
            || self.cluster_id != spec.cluster_id
            || self.namespace != base
            || self.etcd_cluster_id != etcd_id
            || self.root_digest != hex::encode(Sha256::digest(key))
            || self.streams.len() != spec.streams.len()
            || !spec
                .streams
                .iter()
                .all(|s| self.streams.contains_key(&s.id))
        {
            return Err(invalid(
                "cluster, endpoint, stream or etcd namespace mismatch",
            ));
        }
        Ok(())
    }

    fn stream_markers(&self) -> DbResult<BTreeMap<String, Vec<u8>>> {
        self.streams
            .iter()
            .map(|(id, uuid)| {
                let raw = enc_json(&(self.format, self.cluster_uuid, id, uuid))?;
                Ok((id.clone(), raw))
            })
            .collect()
    }

    async fn check_objects(
        &self,
        store: &ObjectStoreClient,
        create: bool,
        all: bool,
    ) -> DbResult<()> {
        async fn check(
            store: &ObjectStoreClient,
            path: &str,
            raw: Vec<u8>,
            create: bool,
        ) -> DbResult<()> {
            if create {
                match store.put_if_not_exists(path, raw.clone().into()).await {
                    Ok(()) | Err(ConditionalPutError::AlreadyExists) => {}
                    Err(ConditionalPutError::Other(e)) => return Err(e),
                }
            }
            if store.get(path).await?.as_deref() != Some(raw.as_slice()) {
                return Err(invalid(&format!("missing or foreign marker at {path}")));
            }
            Ok(())
        }
        let root_marker = if self.generation > 1 {
            simpledb_common::dr::paths::generation_binding_marker(self.generation)
        } else {
            STORAGE_MARKER.to_owned()
        };
        check(store, &root_marker, enc_json(self)?, create).await?;
        if all {
            for (ls, marker) in self.stream_markers()? {
                check(store, &format!("{ls}/{STORAGE_MARKER}"), marker, create).await?;
            }
        }
        Ok(())
    }
}

/// Managed cluster identity loaded from `_global/ha/storage`.
#[derive(Debug, Clone)]
pub struct ManagedBindingIdentity {
    pub cluster_uuid: Uuid,
    pub etcd_cluster_id: u64,
    pub generation: u64,
    pub streams: BTreeMap<String, Uuid>,
}

/// Build the per-stream `_smdb_binding.json` marker payload matching `Binding::stream_markers`.
pub(crate) fn build_stream_marker_json(cluster_uuid: Uuid, ls_id: &str, ls_uuid: Uuid) -> DbResult<Vec<u8>> {
    enc_json(&(1u32, cluster_uuid, ls_id, ls_uuid))
}

impl EtcdGlobalCatalog {
    pub async fn read_managed_binding_identity(&self) -> DbResult<Option<ManagedBindingIdentity>> {
        let (_, binding) = self.read_binding(&self.k("ha/storage")).await?;
        Ok(binding.map(|(b, _)| ManagedBindingIdentity {
            cluster_uuid: b.cluster_uuid,
            etcd_cluster_id: b.etcd_cluster_id,
            generation: b.generation,
            streams: b.streams,
        }))
    }

    async fn read_binding(&self, key: &str) -> DbResult<(u64, Option<(Binding, i64)>)> {
        let r = retry_access(|| async { self.client.active().get(key, None).await }).await?;
        let id = r
            .header()
            .ok_or_else(|| invalid("missing etcd response header"))?
            .cluster_id();
        let binding = r
            .kvs()
            .first()
            .map(|kv| -> DbResult<_> { Ok((dec_json(kv.value())?, kv.mod_revision())) })
            .transpose()?;
        Ok((id, binding))
    }

    async fn verify_binding(
        &self,
        spec: &ManagedClusterSpec,
        all: bool,
    ) -> DbResult<(Binding, i64)> {
        let (etcd_id, existing) = self.read_binding(&self.k("ha/storage")).await?;
        let (binding, rev) = existing.ok_or_else(|| {
            invalid("missing binding (legacy deployments need offline --adopt-existing)")
        })?;
        let store = ObjectStoreClient::new(&root(spec)?)?;
        binding.matches(spec, &self.base, etcd_id)?;
        binding.check_objects(&store, false, all).await?;
        Ok((binding, rev))
    }

    /// Allows a combined node to keep serving its storage peers while the
    /// first Router waits for the default LS to publish its replay identity.
    pub async fn has_managed_replay_binding(&self) -> DbResult<bool> {
        Ok(!self.get_raw(&self.k("ha/replay_binding"), false).await?.is_empty())
    }

    /// Preserve the result of a successful BindReplay for cold Router restarts
    /// during a default-LS outage. Never manufacture a binding from the spec.
    pub async fn managed_replay_binding(
        &self,
        domain: &str,
        live: Option<(String, bool)>,
    ) -> DbResult<(String, bool)> {
        let (etcd_id, binding) = self.read_binding(&self.k("ha/storage")).await?;
        let (owner, rev) = binding.ok_or_else(|| invalid("missing replay storage binding"))?;
        if owner.etcd_cluster_id != etcd_id || owner.namespace != self.base {
            return Err(invalid("wrong replay namespace"));
        }
        let key = self.k("ha/replay_binding");
        let may_create = live.is_some();
        let (id, sharded) = match live {
            Some(pair) => pair,
            None => {
                let raw =
                    self.get_raw(&key, false).await?.pop().ok_or_else(|| {
                        invalid("first Router startup requires the default primary")
                    })?;
                let (saved_domain, saved_rev, id, sharded): (String, i64, String, bool) =
                    dec_json(&raw)?;
                if saved_domain != domain || saved_rev != rev {
                    return Err(invalid("replay domain or binding changed"));
                }
                (id, sharded)
            }
        };
        let raw = enc_json(&(domain, rev, &id, sharded))?;
        let guards = || {
            [
                Compare::mod_revision(self.k("ha/storage"), CompareOp::Equal, rev),
                Compare::value(self.k("bootstrap"), CompareOp::Equal, id.as_bytes()),
            ]
        };
        let matching = Txn::new().when(
            guards()
                .into_iter()
                .chain([Compare::value(key.as_str(), CompareOp::Equal, raw.clone())])
                .collect::<Vec<_>>(),
        );
        let create = Txn::new()
            .when(
                guards()
                    .into_iter()
                    .chain([Compare::create_revision(key.as_str(), CompareOp::Equal, 0)])
                    .collect::<Vec<_>>(),
            )
            .and_then([TxnOp::put(key, raw, None)]);
        let mut client = self.client.active();
        let created = may_create && client.txn(create).await.map_err(storage)?.succeeded();
        if !created && !client.txn(matching).await.map_err(storage)?.succeeded() {
            return Err(invalid("conflicting managed replay identity"));
        }
        if may_create && self.dr_meta().is_some() {
            self.record_dr(simpledb_common::dr::DrMetaOp::ReplayBinding {
                domain: domain.to_owned(), default_cell: id.clone(), sharded,
            }).await?;
        }
        Ok((id, sharded))
    }

    pub async fn managed_session(
        &self,
        spec: &ManagedClusterSpec,
        node: &ManagedNodeRegistration,
    ) -> DbResult<ManagedSession> {
        // Individual stream markers are checked when mounting, so one broken LS does not
        // prevent healthy siblings from being served.
        let (binding, rev) = self.verify_binding(spec, false).await?;
        self.client.enable_lease_routes();
        Ok(ManagedSession::new(
            node,
            self.client.clone(),
            rev,
            binding.stream_markers()?,
            &spec.wal_durability,
        ))
    }

    pub(super) async fn check_managed_storage(&self, spec: &ManagedClusterSpec) -> DbResult<i64> {
        self.verify_binding(spec, true).await.map(|(_, rev)| rev)
    }

    /// Only the explicit offline upgrade can bind an existing unmarked deployment.
    /// The old spec, all Manifest pointers and the absence of leaders are rechecked at commit.
    pub async fn adopt_managed_storage(
        &self,
        spec: &ManagedClusterSpec,
        expected: i64,
        config: &EtcdConfig,
    ) -> DbResult<i64> {
        if self.namespace() != config.prefix.trim_end_matches('/') {
            return Err(invalid("incorrect legacy namespace"));
        }
        let (old, rev) = self
            .get_ha_spec_with_rev()
            .await?
            .ok_or_else(|| invalid("missing legacy spec"))?;
        if rev != expected || old.spec != *spec || !self.list_ha_nodes().await?.is_empty() {
            return Err(invalid(
                "requires original spec, exact revision and stopped DataNodes",
            ));
        }
        let mut cmps = vec![Compare::mod_revision(
            self.k("ha/spec"),
            CompareOp::Equal,
            rev,
        )];
        cmps.push(Compare::version(self.k("ha/nodes/"), CompareOp::Equal, 0).with_prefix());
        cmps.push(Compare::version(
            self.k("ha/migration"),
            CompareOp::Equal,
            0,
        ));
        let mut ops = vec![];
        for s in &spec.streams {
            let (mut pl, rev) = self
                .get_ha_placement(&s.id)
                .await?
                .ok_or_else(|| invalid("missing placement"))?;
            let pk = self.k(&format!("ha/placement/{}", s.id));
            let ls = format!("{}/{}", self.namespace(), s.id);
            let mh = format!("{ls}/meta/manifest/head");
            let response = self
                .client
                .active()
                .get(mh.as_str(), None)
                .await
                .map_err(storage)?;
            let kv = response
                .kvs()
                .first()
                .ok_or_else(|| invalid("missing legacy Manifest"))?;
            let head: ManifestEntryRef = dec_json(kv.value())?;
            let store = ObjectStoreClient::new(&root(spec)?.with_sub_prefix(&s.id))?;
            if pl.ls_id != s.id
                || pl.permanent_members != s.members
                || pl.preferred_primary != s.preferred_primary
                || !pl.temp_members.is_empty()
                || !pl.eligible_temp_members.is_empty()
            {
                return Err(invalid(
                    "restore the original stable placement before adoption",
                ));
            }
            let ec = EtcdConfig {
                cell_id: s.id.clone(),
                ..config.clone()
            };
            let meta = EtcdMetadataBackend::connect(ec, store).await?;
            let wal_revision = meta.verify_offline_history(&head).await?;
            cmps.push(Compare::mod_revision(
                format!("{ls}/meta/wal/head"),
                CompareOp::Equal,
                wal_revision,
            ));
            let claim = format!("{ls}/ha/leader_claim");
            if !self.get_raw(&claim, false).await?.is_empty() {
                return Err(invalid("active legacy primary"));
            }
            cmps.extend([
                Compare::mod_revision(mh, CompareOp::Equal, kv.mod_revision()),
                Compare::mod_revision(pk.as_str(), CompareOp::Equal, rev),
                Compare::create_revision(claim, CompareOp::Equal, 0),
                Compare::value(
                    format!("{ls}/meta/epoch"),
                    CompareOp::Equal,
                    head.writer_epoch.to_string(),
                ),
            ]);
            pl.init_state = ManagedInitState::Ready;
            pl.placement_version = pl
                .placement_version
                .checked_add(1)
                .ok_or_else(|| invalid("placement version overflow"))?;
            ops.push(TxnOp::put(pk, enc_json(&pl)?, None));
        }
        self.prepare_storage(spec, true, &mut cmps, &mut ops)
            .await?;
        let result = self
            .client
            .active()
            .txn(Txn::new().when(cmps).and_then(ops))
            .await
            .map_err(storage)?;
        if !result.succeeded() {
            return Err(invalid("legacy state changed"));
        }
        Ok(rev)
    }

    pub(super) fn namespace(&self) -> &str {
        self.base
            .strip_suffix("/_global")
            .expect("catalog namespace")
    }

    pub(super) async fn prepare_storage(
        &self,
        spec: &ManagedClusterSpec,
        adopt: bool,
        cmps: &mut Vec<Compare>,
        ops: &mut Vec<TxnOp>,
    ) -> DbResult<()> {
        let intent = self.k("ha/bootstrap");
        let final_key = self.k("ha/storage");
        let (etcd_id, pending) = self.read_binding(&intent).await?;
        let cfg = root(spec)?;
        let store = ObjectStoreClient::new(&cfg)?;
        if !self.get_raw(&final_key, false).await?.is_empty() {
            return Err(invalid("existing storage binding"));
        }
        if !adopt {
            let options = || GetOptions::new().with_prefix().with_limit(1);
            let global = [
                "identity",
                "bootstrap",
                "schema_version",
                "tables/",
                "routes/",
                "nodes/",
                "ha/nodes/",
                "ha/placement/",
                "topology/",
                "ddl",
            ];
            let prefixes = global.iter().map(|k| self.k(k)).chain(
                spec.streams
                    .iter()
                    .map(|s| format!("{}/{}/", self.namespace(), s.id)),
            );
            for prefix in prefixes {
                if !self
                    .client
                    .active()
                    .get(prefix.clone(), Some(options()))
                    .await
                    .map_err(storage)?
                    .kvs()
                    .is_empty()
                {
                    return Err(invalid("existing catalog or stream metadata"));
                }
                cmps.push(Compare::version(prefix, CompareOp::Equal, 0).with_prefix());
            }
            if pending.is_none()
                && (store.exists(STORAGE_MARKER).await? || !store.list_prefix("").await?.is_empty())
            {
                return Err(invalid("nonempty root or foreign cluster marker"));
            }
        }
        let (binding, revision) = match pending {
            Some(pair) => pair,
            None => {
                let key = cfg
                    .canonical_root_key()
                    .ok_or_else(|| invalid("no canonical root"))?;
                let binding = Binding {
                    format: 1,
                    cluster_id: spec.cluster_id.clone(),
                    cluster_uuid: Uuid::new_v4(),
                    etcd_cluster_id: etcd_id,
                    namespace: self.base.clone(),
                    root_digest: hex::encode(Sha256::digest(key)),
                    streams: spec
                        .streams
                        .iter()
                        .map(|s| (s.id.clone(), Uuid::new_v4()))
                        .collect(),
                    generation: 1,
                };
                let tx = Txn::new()
                    .when([
                        Compare::create_revision(intent.as_str(), CompareOp::Equal, 0),
                        Compare::create_revision(final_key.as_str(), CompareOp::Equal, 0),
                    ])
                    .and_then([TxnOp::put(intent.as_str(), enc_json(&binding)?, None)]);
                let r = self.client.active().txn(tx).await.map_err(storage)?;
                if !r.succeeded() {
                    return Err(DbError::WriteConflict(
                        "concurrent managed bootstrap".into(),
                    ));
                }
                (
                    binding,
                    r.header()
                        .ok_or_else(|| invalid("missing bootstrap revision"))?
                        .revision(),
                )
            }
        };
        binding.matches(spec, &self.base, etcd_id)?;
        store.verify_conditional_put_support().await?;
        binding.check_objects(&store, true, true).await?;
        if !adopt {
            for path in store.list_prefix("").await? {
                if path != STORAGE_MARKER
                    && !store.is_conditional_put_probe(&path).await?
                    && !binding
                        .streams
                        .keys()
                        .any(|s| path == format!("{s}/{STORAGE_MARKER}"))
                {
                    return Err(invalid(&format!(
                        "unexpected object during bootstrap: {path}"
                    )));
                }
            }
        }
        cmps.extend([
            Compare::mod_revision(intent.as_str(), CompareOp::Equal, revision),
            Compare::create_revision(final_key.as_str(), CompareOp::Equal, 0),
        ]);
        ops.push(TxnOp::put(final_key, enc_json(&binding)?, None));
        ops.push(TxnOp::delete(intent, None));
        Ok(())
    }
}
