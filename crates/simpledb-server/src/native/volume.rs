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
    digest: [u8; 32],
    /// After a log has once been attached, its future absence means loss of the disk.
    bound: BTreeSet<u64>,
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
    pub fn open(spec: &ClusterSpec, node: u64, path: &Path, bootstrap: bool) -> DbResult<Self> {
        validate_store_path(path)?;
        let n = spec.node(node)?;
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
            digest: spec.digest(),
            bound: BTreeSet::new(),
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
        s.bootstrap_id = Uuid::new_v4();
        assert!(Volume::open(&s, 1, &temp, true).is_err());
        fs::remove_dir_all(temp).unwrap();
    }
}
