use serde::{Deserialize, Serialize};
use simpledb_common::{
    DbError, DbResult,
    native::{ClusterSpec, Identity, validate_store_path},
};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Binding {
    identity: Identity,
    node: u64,
    store: Uuid,
    #[serde(default)]
    pvc: Option<Uuid>,
    #[serde(default = "first_format")]
    format: u32,
    digest: [u8; 32],
    /// After a log has once been attached, its future absence means loss of the disk.
    bound: BTreeSet<u64>,
    #[serde(default)]
    instances: BTreeSet<Uuid>,
}
// The first native stamps predate the explicit format field. Never use
// the current binary version as a fallback when opening an old volume.
fn first_format() -> u32 {
    1
}
pub(super) struct Volume {
    pub path: PathBuf,
    dir: File,
    binding: parking_lot::Mutex<Binding>,
}

fn bad(s: impl std::fmt::Display) -> DbError {
    DbError::Storage(format!("native volume: {s}"))
}
impl Volume {
    #[cfg(test)]
    pub fn open(spec: &ClusterSpec, node: u64, path: &Path, bootstrap: bool) -> DbResult<Self> {
        Self::open_as(spec, spec.node(node)?, path, bootstrap, None)
    }
    pub fn open_as(
        spec: &ClusterSpec,
        n: &simpledb_common::native::Node,
        path: &Path,
        bootstrap: bool,
        pvc: Option<Uuid>,
    ) -> DbResult<Self> {
        let node = n.id;
        validate_store_path(path)?;
        if bootstrap {
            fs::create_dir_all(path).map_err(bad)?;
        }
        if path.canonicalize().map_err(bad)? != path {
            return Err(bad("use the real path of a private volume"));
        }
        let dir = File::open(path).map_err(bad)?;
        dir.try_lock().map_err(bad)?;
        let mut expected = Binding {
            identity: spec.identity,
            node,
            store: n.store_id,
            pvc,
            format: simpledb_catalog::native::membership::NATIVE_FORMAT,
            digest: spec.digest(),
            bound: BTreeSet::new(),
            instances: Default::default(),
        };
        let stamp = path.join("store.json");
        let new = !stamp.try_exists().map_err(bad)?;
        if new {
            if !bootstrap {
                return Err(bad(
                    "no local identity, use explicit bootstrap for a new cluster",
                ));
            }
            for file in fs::read_dir(path).map_err(bad)? {
                let file = file.map_err(bad)?;
                if file.file_name() != "store.pending" || !file.file_type().map_err(bad)?.is_file()
                {
                    return Err(bad("refusing to bootstrap nonempty volume"));
                }
            }
        } else {
            if !stamp.symlink_metadata().map_err(bad)?.is_file() {
                return Err(bad("invalid store binding"));
            }
            let found: Binding =
                serde_json::from_slice(&fs::read(&stamp).map_err(bad)?).map_err(bad)?;
            expected.bound = found.bound.clone();
            expected.instances = found.instances.clone();
            if expected != found {
                return Err(bad("wrong cluster, manifest, node or store"));
            }
        }
        for sub in ["meta", "data"] {
            let p = path.join(sub);
            if p.try_exists().map_err(bad)? && !p.symlink_metadata().map_err(bad)?.is_dir() {
                return Err(bad("invalid log directory"));
            }
        }
        let v = Self {
            path: path.to_owned(),
            dir,
            binding: parking_lot::Mutex::new(expected),
        };
        if new {
            v.write(&v.binding.lock())?;
        }
        Ok(v)
    }
    fn write(&self, state: &Binding) -> DbResult<()> {
        let tmp = self.path.join("store.pending");
        if tmp.try_exists().map_err(bad)? {
            fs::remove_file(&tmp).map_err(bad)?;
        }
        let mut file = File::create_new(&tmp).map_err(bad)?;
        file.write_all(&serde_json::to_vec(state).map_err(bad)?)
            .map_err(bad)?;
        file.sync_all().map_err(bad)?;
        fs::rename(tmp, self.path.join("store.json")).map_err(bad)?;
        self.dir.sync_all().map_err(bad)
    }
    /// A routing hint and list of already authorized local peer identities.
    /// It never grants permission to change a configuration.
    pub fn cached(
        spec: &ClusterSpec,
        path: &Path,
    ) -> DbResult<Option<simpledb_catalog::native::Directory>> {
        use sha2::{Digest, Sha256};
        let file = path.join("membership.bin");
        if !file.try_exists().map_err(bad)? {
            return Ok(None);
        }
        if !file.symlink_metadata().map_err(bad)?.is_file() {
            return Err(bad("invalid membership file"));
        }
        let data = fs::read(file).map_err(bad)?;
        if data.len() < 32 || Sha256::digest(&data[32..])[..] != data[..32] {
            return Err(bad("damaged membership hint"));
        }
        let d: simpledb_catalog::native::Directory = {
            use bincode::Options as _;
            bincode::options()
                .with_fixint_encoding()
                .allow_trailing_bytes()
                .with_limit(crate::internal_dist::MAX_DIST_RPC_BYTES)
                .deserialize(&data[32..])
                .map_err(bad)?
        };
        d.validate(spec)?;
        Ok(Some(d))
    }
    pub fn remember(&self, d: &simpledb_catalog::native::Directory) -> DbResult<()> {
        use sha2::{Digest, Sha256};
        let bytes = bincode::serialize(d).map_err(bad)?;
        let path = self.path.join("membership.pending");
        if path.try_exists().map_err(bad)? {
            fs::remove_file(&path).map_err(bad)?;
        }
        let mut file = File::create_new(&path).map_err(bad)?;
        file.write_all(&Sha256::digest(&bytes)).map_err(bad)?;
        file.write_all(&bytes).map_err(bad)?;
        file.sync_all().map_err(bad)?;
        fs::rename(path, self.path.join("membership.bin")).map_err(bad)?;
        self.dir.sync_all().map_err(bad)
    }
    pub fn track(&self, id: Uuid) -> DbResult<()> {
        self.update_instances(None, Some(id))
    }
    pub fn forget(&self, id: Uuid) -> DbResult<()> {
        self.update_instances(Some(id), None)
    }
    pub fn rotate(&self, old: Uuid, next: Uuid) -> DbResult<()> {
        self.update_instances(Some(old), Some(next))
    }
    pub fn previous(&self, current: Uuid) -> Vec<Uuid> {
        self.binding
            .lock()
            .instances
            .iter()
            .copied()
            .filter(|v| *v != current)
            .collect()
    }
    fn update_instances(&self, old: Option<Uuid>, next: Option<Uuid>) -> DbResult<()> {
        let mut state = self.binding.lock();
        let before = state.instances.clone();
        if let Some(old) = old {
            state.instances.remove(&old);
        }
        if let Some(next) = next {
            state.instances.insert(next);
        }
        if let Err(e) = self.write(&state) {
            state.instances = before;
            return Err(e);
        }
        Ok(())
    }
    pub fn exists(&self, id: u64) -> bool {
        self.binding.lock().bound.contains(&id)
    }
    pub fn bind(&self, id: u64) -> DbResult<()> {
        let mut state = self.binding.lock();
        if !state.bound.contains(&id) {
            state.bound.insert(id);
            if let Err(e) = self.write(&state) {
                state.bound.remove(&id);
                return Err(e);
            }
        }
        Ok(())
    }
    pub async fn remember_async(
        self: &std::sync::Arc<Self>,
        d: simpledb_catalog::native::Directory,
    ) -> DbResult<()> {
        let v = self.clone();
        tokio::task::spawn_blocking(move || v.remember(&d))
            .await
            .map_err(bad)?
    }
    pub async fn track_async(self: &std::sync::Arc<Self>, id: Uuid) -> DbResult<()> {
        let v = self.clone();
        tokio::task::spawn_blocking(move || v.track(id))
            .await
            .map_err(bad)?
    }
    pub async fn forget_async(self: &std::sync::Arc<Self>, id: Uuid) -> DbResult<()> {
        let v = self.clone();
        tokio::task::spawn_blocking(move || v.forget(id))
            .await
            .map_err(bad)?
    }
    pub async fn rotate_async(
        self: &std::sync::Arc<Self>,
        old: Uuid,
        next: Uuid,
    ) -> DbResult<()> {
        let v = self.clone();
        tokio::task::spawn_blocking(move || v.rotate(old, next))
            .await
            .map_err(bad)?
    }
    pub async fn bind_async(self: &std::sync::Arc<Self>, id: u64) -> DbResult<()> {
        let v = self.clone();
        tokio::task::spawn_blocking(move || v.bind(id))
            .await
            .map_err(bad)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exclusive_same_manifest_resume_only() {
        let mut s = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let temp = std::env::temp_dir().join(Uuid::new_v4().to_string());
        assert!(Volume::open(&s, 1, &temp, false).is_err());
        let v = Volume::open(&s, 1, &temp, true).unwrap();
        assert!(Volume::open(&s, 1, &temp, true).is_err());
        v.bind(1).unwrap();
        drop(v);
        assert!(Volume::open(&s, 1, &temp, false).unwrap().exists(1));
        assert!(Volume::open(&s, 2, &temp, true).is_err());
        assert!(
            Volume::open_as(&s, s.node(1).unwrap(), &temp, false, Some(Uuid::new_v4())).is_err()
        );
        s.bootstrap_id = Uuid::new_v4();
        assert!(Volume::open(&s, 1, &temp, true).is_err());
        fs::remove_dir_all(temp).unwrap();
    }
}
