use crate::{local_wal::LocalWal, prelude::*};
use opendal::{ErrorKind, Operator, layers::{RetryLayer, TimeoutLayer}, services::{Azblob, Fs, Gcs, Memory, Oss, S3}};
use parking_lot::Mutex;
use simpledb_common::config::ObjectStoreConfig as Ocfg;
use simpledb_common::observability::{HistogramSnapshot, LatencyHistogram};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::Instant;
def_enum! { #[derive(Debug)] pub enum ConditionalPutError { AlreadyExists, Other(E) } }
use ConditionalPutError as Cpe;
macro_rules! store_metrics {
    ($($f:ident),* $(,)?) => {
        #[derive(Debug)]
        pub struct ObjectStoreMetrics {
            $(pub $f: AtomicU64,)*
            pub get_errors: AtomicU64,
            pub put_errors: AtomicU64,
            pub delete_errors: AtomicU64,
            pub get_duration: LatencyHistogram,
            pub put_duration: LatencyHistogram,
            pub delete_duration: LatencyHistogram,
        }
        impl Default for ObjectStoreMetrics {
            fn default() -> Self {
                Self {
                    $($f: AtomicU64::new(0),)*
                    get_errors: AtomicU64::new(0),
                    put_errors: AtomicU64::new(0),
                    delete_errors: AtomicU64::new(0),
                    get_duration: LatencyHistogram::new_storage(),
                    put_duration: LatencyHistogram::new_storage(),
                    delete_duration: LatencyHistogram::new_storage(),
                }
            }
        }
        #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
        pub struct ObjectStoreMetricsSnapshot { $(pub $f: u64,)* }
        #[derive(Debug, Clone)]
        pub struct ObjectStoreExtSnapshot {
            pub get_errors: u64,
            pub put_errors: u64,
            pub delete_errors: u64,
            pub get_duration: HistogramSnapshot,
            pub put_duration: HistogramSnapshot,
            pub delete_duration: HistogramSnapshot,
        }
        impl ObjectStoreMetrics {
            pub fn snapshot(&self) -> ObjectStoreMetricsSnapshot { ObjectStoreMetricsSnapshot { $($f: self.$f.load(RLX),)* } }
            pub fn ext_snapshot(&self) -> ObjectStoreExtSnapshot {
                ObjectStoreExtSnapshot {
                    get_errors: self.get_errors.load(RLX),
                    put_errors: self.put_errors.load(RLX),
                    delete_errors: self.delete_errors.load(RLX),
                    get_duration: self.get_duration.snapshot(),
                    put_duration: self.put_duration.snapshot(),
                    delete_duration: self.delete_duration.snapshot(),
                }
            }
        }
    };
}
store_metrics!(gets, range_gets, puts, conditional_puts, deletes, bytes_read, bytes_written, version_stats);
def_fns! {
    fn local_wal_seq(p: &str) -> Option<u64> {
        let n = p.strip_prefix("wal/")?.strip_suffix(".wal")?;
        (n.len() == 20 && n.bytes().all(|b| b.is_ascii_digit())).then(|| n.parse().ok()).flatten()
    }
    fn op_err(op: &str, p: &str, e: impl std::fmt::Display) -> E { sto(format!("opendal {op} '{p}': {e}")) }
    fn resolve_local(root: &Path, rel: &str) -> R<PathBuf> {
        let mut out = root.to_path_buf(); for c in Path::new(rel.trim_start_matches('/')).components() {
            match c { Component::Normal(x) => out.push(x), Component::CurDir => {} _ => return Err(sto(format!("invalid object path '{rel}'"))) }
        }
        Ok(out)
    }
    fn sync_local_dir(dir: &Path) -> R<()> {
        std::fs::File::open(dir).and_then(|d| d.sync_all()).map_err(|e| sto(format!("sync directory '{}': {e}", dir.display())))
    }
    fn write_local(root: &Path, rel: &str, data: &[u8], nx: bool, sync_dir: impl FnOnce(&Path) -> R<()>) -> Result<(), Cpe> {
        let err = |m: String| Cpe::Other(sto(m)); let dst = resolve_local(root, rel).map_err(Cpe::Other)?;
        let par = dst.parent().ok_or_else(|| err(format!("invalid target path '{rel}'")))?;
        std::fs::create_dir_all(par).map_err(|e| err(format!("create dir '{rel}': {e}")))?;
        let tmp = par.join(format!(".smdb_tmp_{}", ulid::Ulid::new())); let wr = (|| -> std::io::Result<()> {
            let mut f = std::fs::OpenOptions::new().create_new(true).write(true).open(&tmp)?; f.write_all(data)?; f.sync_all()
        })(); when!(let Err(e) = wr => _ = std::fs::remove_file(&tmp); return Err(err(format!("local atomic write '{rel}': {e}"))));
        let commit = if nx { let r = std::fs::hard_link(&tmp, &dst); let _ = std::fs::remove_file(&tmp); r } else { std::fs::rename(&tmp, &dst).inspect_err(|_| _ = std::fs::remove_file(&tmp)) };
        let published = match commit {
            Ok(()) => Ok(()), Err(e) if nx && e.kind() == std::io::ErrorKind::AlreadyExists => Err(Cpe::AlreadyExists),
            Err(e) => return Err(err(format!("local atomic {} '{rel}': {e}", pick!(nx => "link" ; "rename")))),
        };
        // An earlier link may have succeeded but failed to sync. A retry can
        // accept identical bytes as durable only after this barrier succeeds.
        sync_dir(par).map_err(Cpe::Other)?; published
    }
    fn reject_symlink_components_if_present(root: &Path, rel: &str) -> R<PathBuf> {
        let mut cur = root.to_path_buf();
        for c in Path::new(rel.trim_start_matches('/')).components() {
            match c {
                Component::Normal(x) => {
                    cur.push(x);
                    match std::fs::symlink_metadata(&cur) {
                        Ok(meta) if meta.file_type().is_symlink() => {
                            return Err(E::Forbidden(format!("symlink rejected in object path '{rel}'")));
                        }
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(sto(format!("stat '{}': {e}", cur.display()))),
                    }
                }
                Component::CurDir => {}
                _ => return Err(sto(format!("invalid object path '{rel}'"))),
            }
        }
        Ok(cur)
    }
    fn validate_local_split_source_root(dst_root: &Path, src_root: &Path, allowed_base: Option<&Path>) -> R<PathBuf> {
        let meta = std::fs::symlink_metadata(src_root)
            .map_err(|e| E::Forbidden(format!("split source directory unavailable '{}': {e}", src_root.display())))?;
        bail_if!(meta.file_type().is_symlink(), E::Forbidden(format!("symlink split source root rejected '{}'", src_root.display())));
        bail_if!(!meta.file_type().is_dir(), E::Forbidden(format!("split source root is not a directory '{}'", src_root.display())));
        let dst_canon = std::fs::canonicalize(dst_root)
            .map_err(|e| sto(format!("canonicalize destination root '{}': {e}", dst_root.display())))?;
        let src_canon = std::fs::canonicalize(src_root)
            .map_err(|e| E::Forbidden(format!("canonicalize split source root '{}': {e}", src_root.display())))?;
        let base_canon = match allowed_base {
            Some(base) => std::fs::canonicalize(base)
                .map_err(|e| E::Forbidden(format!("canonicalize allowed split base '{}': {e}", base.display())))?,
            None => dst_canon
                .parent()
                .map(Path::to_path_buf)
                .ok_or_else(|| E::Forbidden("destination root has no parent allowlist".into()))?,
        };
        // Never treat the filesystem root (`/`) as an implicit sibling allowlist.
        bail_if!(
            allowed_base.is_none() && base_canon.parent().is_none(),
            E::Forbidden("refusing filesystem root as implicit split source allowlist".into())
        );
        let allowed = src_canon == dst_canon
            || (src_canon.starts_with(&base_canon) && src_canon != base_canon);
        bail_if!(
            !allowed,
            E::Forbidden(format!(
                "split source root '{}' outside allowed base '{}'",
                src_canon.display(),
                base_canon.display()
            ))
        );
        Ok(src_canon)
    }
    fn validate_local_split_source_file(src_canon: &Path, rel: &str) -> R<PathBuf> {
        let mut cur = src_canon.to_path_buf();
        let mut last_meta = None;
        for c in Path::new(rel.trim_start_matches('/')).components() {
            match c {
                Component::Normal(x) => {
                    cur.push(x);
                    let meta = std::fs::symlink_metadata(&cur)
                        .map_err(|e| sto(format!("source SST '{rel}' stat failed: {e}")))?;
                    bail_if!(
                        meta.file_type().is_symlink(),
                        E::Forbidden(format!("symlink rejected in split source SST '{rel}'"))
                    );
                    last_meta = Some(meta);
                }
                Component::CurDir => {}
                _ => return Err(E::Forbidden(format!("invalid split SST '{rel}'"))),
            }
        }
        let final_meta = last_meta.ok_or_else(|| E::Forbidden(format!("invalid split SST '{rel}'")))?;
        bail_if!(
            !final_meta.file_type().is_file(),
            E::Forbidden(format!("split source SST '{rel}' is not a regular file"))
        );
        let canon = std::fs::canonicalize(&cur)
            .map_err(|e| sto(format!("canonicalize source SST '{rel}': {e}")))?;
        bail_if!(
            !canon.starts_with(src_canon),
            E::Forbidden(format!("split source SST '{rel}' escaped source root"))
        );
        Ok(cur)
    }
    fn read_verified_local_file(path: &Path) -> R<B> {
        use std::io::Read as _;
        let pre = std::fs::symlink_metadata(path)
            .map_err(|e| sto(format!("stat source SST '{}': {e}", path.display())))?;
        bail_if!(
            pre.file_type().is_symlink() || !pre.file_type().is_file(),
            E::Forbidden(format!("non-regular or symlink source SST '{}'", path.display()))
        );
        let mut f = std::fs::File::open(path)
            .map_err(|e| sto(format!("open source SST '{}': {e}", path.display())))?;
        let post = f.metadata()
            .map_err(|e| sto(format!("fstat source SST '{}': {e}", path.display())))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            bail_if!(
                pre.dev() != post.dev() || pre.ino() != post.ino(),
                E::Forbidden(format!("source SST '{}' changed during open", path.display()))
            );
        }
        bail_if!(
            !post.file_type().is_file(),
            E::Forbidden(format!("source SST '{}' is not a regular file", path.display()))
        );
        let mut buf = Vec::with_capacity(post.len() as usize);
        f.read_to_end(&mut buf)
            .map_err(|e| sto(format!("read source SST '{}': {e}", path.display())))?;
        Ok(B::from(buf))
    }
    fn link_local_sst(root: &Path, source: Option<&Path>, rel: &str, allowed_base: Option<&Path>) -> R<LocalLinkOutcome> {
        // Always validate source root first so untrusted descriptors fail even if destination already has `rel`.
        let src_canon = source
            .map(|sr| validate_local_split_source_root(root, sr, allowed_base))
            .transpose()?;
        let dst = reject_symlink_components_if_present(root, rel)?;
        let par = dst.parent().ok_or_else(|| sto(format!("invalid SST path '{rel}'")))?;
        match std::fs::symlink_metadata(&dst) {
            Ok(meta) => {
                bail_if!(
                    meta.file_type().is_symlink(),
                    E::Forbidden(format!("symlink rejected at destination SST '{rel}'"))
                );
                sync_local_dir(par)?;
                return Ok(LocalLinkOutcome::Ready);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(sto(format!("stat '{rel}': {e}"))),
        }
        let Some(src_canon) = src_canon else { return Ok(LocalLinkOutcome::MissingSource); };
        let src_file = validate_local_split_source_file(&src_canon, rel)?;
        std::fs::create_dir_all(par).map_err(|e| sto(format!("split dir: {e}")))?;
        let par_meta = std::fs::symlink_metadata(par)
            .map_err(|e| sto(format!("stat split dir '{rel}': {e}")))?;
        bail_if!(
            par_meta.file_type().is_symlink(),
            E::Forbidden(format!("symlink rejected in destination dir '{rel}'"))
        );
        match std::fs::hard_link(&src_file, &dst) {
            Ok(()) => { sync_local_dir(par)?; Ok(LocalLinkOutcome::Ready) }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let meta = std::fs::symlink_metadata(&dst)
                    .map_err(|se| sto(format!("stat '{rel}': {se}")))?;
                bail_if!(
                    meta.file_type().is_symlink(),
                    E::Forbidden(format!("symlink rejected at destination SST '{rel}'"))
                );
                sync_local_dir(par)?;
                Ok(LocalLinkOutcome::Ready)
            }
            Err(_) => Ok(LocalLinkOutcome::CopyFrom(src_file)),
        }
    }
}
enum LocalLinkOutcome { Ready, CopyFrom(PathBuf), MissingSource }
async fn wal_task<T: Send + 'static>(w: impl FnOnce() -> std::io::Result<T> + Send + 'static) -> R<T> { blocking("append WAL worker", w).await?.map_err(|e| sto(format!("local append WAL: {e}"))) }

#[cfg(test)]
#[test]
fn local_publication_requires_parent_sync_even_on_retry() {
    let root = tempfile::tempdir().unwrap(); let path = "wal/entry";
    let dst = root.path().join(path); let fail = |dir: &Path| { assert_eq!(dir, dst.parent().unwrap()); Err(sto("injected directory sync failure")) };
    // The first hard link is visible despite the sync failure. Repeating the
    // same conditional put must not turn that failed write into a durable one.
    for _ in 0..2 {
        assert!(matches!(write_local(root.path(), path, b"first", true, fail), Err(Cpe::Other(E::Storage(_)))));
        assert_eq!(std::fs::read(&dst).unwrap(), b"first");
    }
    assert!(matches!(write_local(root.path(), path, b"first", true, sync_local_dir), Err(Cpe::AlreadyExists)));
    assert!(matches!(write_local(root.path(), path, b"second", false, fail), Err(Cpe::Other(E::Storage(_)))));
    assert_eq!(std::fs::read(&dst).unwrap(), b"second"); write_local(root.path(), path, b"second", false, sync_local_dir).unwrap();
}
def_struct! {
    #[derive(Clone)]
    pub struct ObjectStoreClient(
        Operator,
        Option<Arc<Mutex<LocalWal>>>,
        Option<Arc<PathBuf>>,
        Arc<ObjectStoreMetrics>,
        Arc<AtomicBool>,
        moka::sync::Cache<String, Arc<crate::manifest::Manifest>>,
        Operator,
        bool,
        Operator,
    );
}
type RemoteOpsTriple = (Operator, Operator, Operator);
static SHARED_REMOTE_OPS: std::sync::LazyLock<Mutex<std::collections::HashMap<String, RemoteOpsTriple>>> =
    std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));
impl ObjectStoreClient {
    def_fns! {
        pub fn new(cfg: &Ocfg) -> R<Self> { Self::open(cfg, false) }
        pub(crate) fn uses_append_wal(&self) -> bool { self.1.is_some() }
        pub fn with_conditional_put_disabled(&self) -> Self { Self(self.0.clone(), self.1.clone(), self.2.clone(), self.3.clone(), Arc::new(AtomicBool::new(true)), self.5.clone(), self.6.clone(), self.7, self.8.clone()) }
        /// A process can disappear between a successful probe PUT and DELETE.
        /// Ignore only an actual probe, never arbitrary data under the prefix.
        pub async fn is_conditional_put_probe(&self, path: &str) -> R<bool> {
            let Some(name) = path.strip_prefix(".smdb_probe/cas_") else { return Ok(false); };
            if name.parse::<ulid::Ulid>().is_err() { return Ok(false); }
            Ok(self.get(path).await?.is_none_or(|raw| raw.as_ref() == b"cas-probe"))
        }
        /// R2.4: Startup CAS probe for cloud object stores verifying `If-None-Match: *` is genuinely
        /// enforced before trusting `ObjectStoreMetadataBackend` for fencing.
        pub async fn verify_conditional_put_support(&self) -> R<()> {
            ret_if!(!self.7, Ok(()));
            let probe = format!(".smdb_probe/cas_{}", ulid::Ulid::new());
            let data = B::from_static(b"cas-probe");
            self.put_if_not_exists(&probe, data.clone()).await.map_err(|e| match e {
                Cpe::AlreadyExists => sto(format!("unexpected probe collision on '{probe}'")),
                Cpe::Other(err) => err,
            })?;
            let second = self.put_if_not_exists(&probe, data).await;
            let _ = self.delete(&probe).await;
            match second {
                Err(Cpe::AlreadyExists) => Ok(()),
                Ok(()) => Err(E::Unsupported("object store does not enforce conditional put (If-None-Match: *); cannot safely run ObjectStore coordination mode".into())),
                Err(Cpe::Other(err)) => Err(err),
            }
        }
        pub(crate) fn get_cached_manifest(&self, path: &str) -> Option<Arc<crate::manifest::Manifest>> { self.5.get(path) }
        pub(crate) fn put_cached_manifest(&self, path: String, m: Arc<crate::manifest::Manifest>) { self.5.insert(path, m); }
        pub fn export_local_wal(root: &Path) -> R<()> { LocalWal::finish(root).map_err(|e| sto(format!("local append WAL: {e}"))) }
        pub fn local_root(&self) -> Option<&Path> { self.2.as_deref().map(PathBuf::as_path) }
        pub fn metrics(&self) -> ObjectStoreMetricsSnapshot { self.3.snapshot() }
        pub fn ext_metrics(&self) -> ObjectStoreExtSnapshot { self.3.ext_snapshot() }
        pub(crate) fn offline_source(cfg: &Ocfg) -> R<Self> {
            let ap = matches!(cfg, Ocfg::LocalFs { root } if LocalWal::marked(Path::new(root)).map_err(|e| sto(format!("local WAL: {e}")))?);
            Self::open(cfg, ap)
        }
        pub(crate) async fn prune_local_wal(&self, through: u64) -> R<()> {
            when!(let Some(j) = self.1.clone() => wal_task(move || j.lock().prune(through)).await?); Ok(())
        }
        pub async fn exists(&self, path: &str) -> R<bool> {
            if let Some(root) = self.2.clone() {
                let rel = path.to_string(); return blocking("exists", move || resolve_local(&root, &rel).map(|p| p.exists())).await?;
            }
            self.8.exists(path).await.map_err(|e| op_err("exists", path, e))
        }
        pub async fn put_if_not_exists(&self, path: &str, data: B) -> Result<(), Cpe> {
            bail_if!(self.4.load(ACQ), Cpe::Other(sto(format!("conditional put disabled '{path}'")))); self.write_obj(path, data, true).await
        }
        pub async fn put(&self, path: &str, data: B) -> R<()> {
            self.write_obj(path, data, false).await.map_err(|e| pick!(let Cpe::Other(db) = e => db ; sto("unexpected AlreadyExists on put")))
        }
        pub async fn list_prefix(&self, prefix: &str) -> R<Vec<String>> { Ok(self.list_prefix_with_meta(prefix).await?.into_iter().map(|(p, _)| p).collect()) }
        pub async fn delete(&self, path: &str) -> R<()> {
            self.3.deletes.fetch_add(1, RLX);
            let t0 = Instant::now();
            let res = if let Some(j) = self.1.clone() && let Some(q) = local_wal_seq(path) { wal_task(move || j.lock().delete(q)).await } else {
                // R2.4: Use bounded, non-retrying `del_op` (`self.6`, 3s timeout, 0 retries) so a
                // lease-expired old primary cannot have an in-flight S3 DELETE retry for 15-60s.
                match self.6.delete(path).await { Ok(_) => Ok(()), Err(e) if e.kind() == ErrorKind::NotFound => Ok(()), Err(e) => Err(op_err("delete", path, e)) }
            };
            self.3.delete_duration.observe_us(t0.elapsed().as_micros() as u64);
            if res.is_err() { self.3.delete_errors.fetch_add(1, RLX); }
            res
        }
        pub(crate) fn open(cfg: &Ocfg, append: bool) -> R<Self> { Self::open_with_mode(cfg, append, true) }
        pub fn open_read_only(cfg: &Ocfg) -> R<Self> { Self::open_with_mode(cfg, false, false) }
        fn open_with_mode(cfg: &Ocfg, append: bool, create_dirs: bool) -> R<Self> {
        let werr = |e: std::io::Error| sto(format!("local append WAL: {e}")); let append_wal = match cfg {
            Ocfg::LocalFs { root } if append => Some(Arc::new(Mutex::new(LocalWal::open(Path::new(root)).map_err(werr)?))),
            Ocfg::LocalFs { root } if LocalWal::marked(Path::new(root)).map_err(werr)? => {
                return Err(sto("this volume requires local append WAL or offline wal-export"));
            }
            _ if append => return Err(sto("append WAL requires a private file:// volume")), _ => None,
        }; let wrap = |r: opendal::Result<Operator>, k: &str| -> R<(Operator, Operator, Operator)> {
            let base = r.map_err(|e| sto(format!("opendal {k} init: {e}")))?;
            // Split timeout classes: 60s bulk (SST/multipart PUT, full GET, LIST), 5s fast-read (block Range-GET & exists), 3s bounded non-retrying DELETE/CAS.
            let bulk_op = base.clone().layer(TimeoutLayer::new().with_timeout(Duration::from_secs(60)).with_io_timeout(Duration::from_secs(60))).layer(RetryLayer::new());
            let fast_op = base.clone().layer(TimeoutLayer::new().with_timeout(Duration::from_secs(5)).with_io_timeout(Duration::from_secs(5))).layer(RetryLayer::new());
            let del_op = base.layer(TimeoutLayer::new().with_timeout(Duration::from_secs(3)).with_io_timeout(Duration::from_secs(3)));
            Ok((bulk_op, del_op, fast_op))
        };
        fn ne(o: &Option<String>) -> Option<&str> { o.as_deref().filter(|s| !s.is_empty()) }
        macro_rules! build_op {
            ($b:expr, $k:expr, $pfx:expr, $(($m:ident, $v:expr)),* $(,)?) => {{
                let mut b = $b; when!(!$pfx.is_empty() => b = b.root(&$pfx)); $(when!(let Some(v) = ne(&$v) => b = b.$m(v));)*
                wrap(Operator::new(b), $k)?
            }};
        }
        let mut local_root = None;
        let is_remote = !matches!(cfg, Ocfg::Memory | Ocfg::LocalFs { .. });
        let cache_key = is_remote.then(|| serde_json::to_string(cfg).ok()).flatten();
        let (op, del_op, fast_op) = if let Some(cached) = cache_key.as_ref().and_then(|k| SHARED_REMOTE_OPS.lock().get(k).cloned()) {
            cached
        } else {
            let built = match cfg {
                Ocfg::Memory => wrap(Operator::new(Memory::default()), "memory")?, Ocfg::LocalFs { root } => {
                    if create_dirs {
                        std::fs::create_dir_all(root).map_err(|e| sto(format!("mkdir '{root}': {e}")))?;
                    } else {
                        let meta = std::fs::symlink_metadata(root)
                            .map_err(|e| sto(format!("read-only local store '{root}' unavailable: {e}")))?;
                        bail_if!(meta.file_type().is_symlink(), E::Forbidden(format!("symlink local store root rejected '{root}'")));
                        bail_if!(!meta.file_type().is_dir(), sto(format!("read-only local store '{root}' is not a directory")));
                    }
                    local_root = Some(Arc::new(PathBuf::from(root)));
                    wrap(Operator::new(Fs::default().root(root)), "fs")?
                }
                Ocfg::S3(s) => {
                    let mut b = S3::default().bucket(&s.bucket).region(&s.region);
                    when!(s.enable_virtual_host_style => b = b.enable_virtual_host_style());
                    build_op!(b, "s3", s.prefix, (endpoint, s.endpoint), (access_key_id, s.access_key_id), (secret_access_key, s.secret_access_key))
                }
                Ocfg::Gcs(g) => build_op!(
                    Gcs::default().bucket(&g.bucket), "gcs", g.prefix, (endpoint, g.endpoint),
                    (credential, g.credential), (credential_path, g.credential_path), (service_account, g.service_account), (scope, g.scope)
                ), Ocfg::Azblob(a) => {
                    let mut b = Azblob::default().container(&a.container); let ep = ne(&a.endpoint).map(String::from)
                        .or_else(|| ne(&a.account_name).map(|n| format!("https://{n}.blob.core.windows.net")));
                    when!(let Some(ep) = ep => b = b.endpoint(&ep));
                    build_op!(b, "azblob", a.prefix, (account_name, a.account_name), (account_key, a.account_key), (sas_token, a.sas_token))
                }
                Ocfg::Oss(o) => build_op!(
                    Oss::default().bucket(&o.bucket), "oss", o.prefix, (endpoint, o.endpoint),
                    (access_key_id, o.access_key_id), (access_key_secret, o.access_key_secret), (security_token, o.security_token)
                ), Ocfg::R2(r) => {
                    let ep = ne(&r.endpoint).map(String::from).or_else(|| ne(&r.account_id).map(|a| format!("https://{a}.r2.cloudflarestorage.com")))
                        .ok_or_else(|| sto("opendal r2 init: endpoint or account_id required"))?;
                    build_op!(S3::default().bucket(&r.bucket).region("auto").endpoint(&ep), "r2",
                        r.prefix, (access_key_id, r.access_key_id), (secret_access_key, r.secret_access_key))
                }
            };
            if let Some(k) = cache_key {
                let mut pool = SHARED_REMOTE_OPS.lock();
                if pool.len() >= 64 { pool.clear(); }
                pool.insert(k, built.clone());
            }
            built
        }; Ok(Self(op, append_wal, local_root, Arc::new(ObjectStoreMetrics::default()), Arc::new(AtomicBool::new(false)), moka::sync::Cache::new(256), del_op, is_remote, fast_op))
    }
    pub(crate) async fn put_wal(&self, wal: &crate::coord::WalEntryRef, data: B) -> Result<(), Cpe> {
        let j = some_or!(self.1.clone() => return self.put_if_not_exists(&wal.object_path, data).await);
        bail_if!(self.4.load(ACQ), Cpe::Other(sto("conditional WAL disabled")));
        let (seq, ep, len) = (wal.wal_seq, wal.writer_epoch, data.len() as u64); self.3.conditional_puts.fetch_add(1, RLX);
        let ok = wal_task(move || j.lock().append(seq, ep, data)).await.map_err(Cpe::Other)?; bail_if!(!ok, Cpe::AlreadyExists);
        self.3.bytes_written.fetch_add(len, RLX); Ok(())
    }
    pub async fn ensure_sst_from_source(&self, path: &str, src_cfg: Option<&Ocfg>) -> R<bool> {
        self.ensure_sst_from_source_in_base(path, src_cfg, None).await
    }
    pub async fn ensure_sst_from_source_in_base(&self, path: &str, src_cfg: Option<&Ocfg>, allowed_base: Option<&Path>) -> R<bool> {
        bail_if!(!crate::split::is_valid_sst_path(path), E::Forbidden(format!("invalid split SST '{path}'")));
        if let Some(dr) = self.2.clone() {
            let rel = path.to_string();
            let sr = match src_cfg { Some(Ocfg::LocalFs { root }) => Some(PathBuf::from(root)), _ => None };
            let ab = allowed_base.map(Path::to_path_buf);
            match blocking("hardlink", move || link_local_sst(&dr, sr.as_deref(), &rel, ab.as_deref())).await?? {
                LocalLinkOutcome::Ready => return Ok(true),
                LocalLinkOutcome::CopyFrom(src_file) => {
                    let data = blocking("read split source SST", move || read_verified_local_file(&src_file)).await??;
                    self.put(path, data).await?;
                    return Ok(false);
                }
                LocalLinkOutcome::MissingSource => {}
            }
        } else {
            bail_if!(
                matches!(src_cfg, Some(Ocfg::LocalFs { .. })),
                E::Forbidden("LocalFs split source forbidden for non-LocalFs destination".into())
            );
            if self.exists(path).await? { return Ok(true); }
        }
        let src = src_cfg.ok_or_else(|| sto(format!("split SST '{path}' missing source config")))?;
        bail_if!(
            matches!(src, Ocfg::LocalFs { .. }),
            E::Forbidden("unexpected LocalFs fallback in ensure_sst_from_source".into())
        );
        let data = Self::open_read_only(src)?.get(path).await?
            .ok_or_else(|| sto(format!("source SST '{path}' missing")))?;
        self.put(path, data).await?;
        Ok(false)
    }
    async fn write_obj(&self, path: &str, data: B, nx: bool) -> Result<(), Cpe> {
        let t0 = Instant::now();
        let len = data.len() as u64; pick!(nx => &self.3.conditional_puts ; &self.3.puts).fetch_add(1, RLX);
        let res = if let Some(root) = self.2.clone() {
            let rel = path.to_string();
            blocking("local atomic", move || write_local(&root, &rel, &data, nx, sync_local_dir)).await.map_err(Cpe::Other)?
        } else if nx {
            match self.6.write_with(path, data).if_not_exists(true).await {
                Ok(_) => Ok(()), Err(e) if matches!(e.kind(), ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists) => Err(Cpe::AlreadyExists),
                Err(e) => Err(Cpe::Other(op_err("conditional put", path, e))),
            }
        } else if self.7 && data.len() >= (16 << 20) {
            self.0.write_with(path, data).chunk(8 << 20).concurrent(4).await.map(|_| ()).map_err(|e| Cpe::Other(op_err("multipart put", path, e)))
        } else { self.0.write(path, data).await.map(|_| ()).map_err(|e| Cpe::Other(op_err("put", path, e))) };
        self.3.put_duration.observe_us(t0.elapsed().as_micros() as u64);
        match &res {
            Ok(()) => { self.3.bytes_written.fetch_add(len, RLX); }
            Err(Cpe::Other(_)) => { self.3.put_errors.fetch_add(1, RLX); }
            Err(Cpe::AlreadyExists) => {}
        }
        res
    }
    /// Read the bytes and the exact precondition token for that version. A racing
    /// replacement invalidates the GET rather than pairing old bytes with a new ETag.
    pub async fn read_version(&self, path: &str) -> R<Option<(B,String)>> {
        for attempt in 0..8 {
            self.3.version_stats.fetch_add(1, RLX);
            let stat = match self.6.stat(path).await {
                Ok(m) => m,
                Err(e) if e.kind()==ErrorKind::NotFound => return Ok(None),
                Err(e) if e.is_temporary() && attempt<3 => {
                    tokio::time::sleep(Duration::from_millis(10<<attempt)).await;
                    continue;
                }
                Err(e) => return Err(op_err("stat",path,e)),
            };
            let token=stat.etag().filter(|tag|!tag.is_empty()).ok_or_else(||E::Unsupported("S3 ETag required".into()))?.to_string();
            self.3.gets.fetch_add(1, RLX);
            match self.6.read_with(path).if_match(&token).await {
                Ok(b) => {
                    self.3.bytes_read.fetch_add(b.len() as u64, RLX);
                    return Ok(Some((b.to_bytes(),token)));
                }
                Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::ConditionNotMatch) => continue,
                Err(e) if e.is_temporary() && attempt<3 => {
                    tokio::time::sleep(Duration::from_millis(10<<attempt)).await;
                    continue;
                }
                Err(e) => return Err(op_err("get version",path,e)),
            }
        }
        Err(E::ServerBusy("object changed during read".into()))
    }
    /// No automatic retry on ambiguous success. The publisher must compare the new HEAD.
    pub async fn replace_version(&self,path:&str,expected:Option<&str>,bytes:B)->R<bool> {
        Ok(self.replace_version_etag(path, expected, bytes).await?.is_some())
    }
    /// CAS write returning `Ok(Some(new_etag))` on success or `Ok(None)` on condition mismatch,
    /// allowing `Publisher` to cache the new ETag and skip the pre-CAS `GET HEAD` RTT.
    pub async fn replace_version_etag(&self,path:&str,expected:Option<&str>,bytes:B)->R<Option<Option<String>>> {
        if self.4.load(ACQ) || !self.7 { return Err(E::Unsupported("remote conditional write required".into())); }
        self.3.conditional_puts.fetch_add(1,RLX);
        let len = bytes.len() as u64;
        let put=self.6.write_with(path,bytes);
        let put=match expected{Some(tag)=>put.if_match(tag), None=>put.if_not_exists(true)};
        match put.await {
            Ok(meta)=>{ self.3.bytes_written.fetch_add(len, RLX); Ok(Some(meta.etag().map(str::to_owned))) },
            Err(e) if matches!(e.kind(), ErrorKind::ConditionNotMatch|ErrorKind::AlreadyExists)=>Ok(None),
            Err(e)=>Err(op_err("compare and swap",path,e)),
        }
    }
    pub async fn get(&self, path: &str) -> R<Option<B>> {
        let t0 = Instant::now();
        self.3.gets.fetch_add(1, RLX);
        let res = if let Some(j) = self.1.clone() && let Some(q) = local_wal_seq(path) { wal_task(move || j.lock().get(q)).await } else {
            match self.0.read(path).await {
                Ok(buf) => Ok(Some(buf.to_bytes())), Err(e) if e.kind() == ErrorKind::NotFound => Ok(None), Err(e) => Err(op_err("get", path, e)),
            }
        };
        self.3.get_duration.observe_us(t0.elapsed().as_micros() as u64);
        match &res {
            Ok(Some(b)) => { self.3.bytes_read.fetch_add(b.len() as u64, RLX); }
            Err(_) => { self.3.get_errors.fetch_add(1, RLX); }
            Ok(None) => {}
        }
        res
    }
    pub async fn get_range_opt(&self, path: &str, start: u64, end: u64) -> R<Option<B>> {
        let t0 = Instant::now();
        self.3.range_gets.fetch_add(1, RLX); if self.1.is_some() && local_wal_seq(path).is_some() {
            let Some(data) = self.get(path).await? else { return Ok(None); };
            bail_if!(start > end || end > data.len() as u64, sto("invalid WAL byte range"));
            return Ok(Some(data.slice(start as usize..end as usize)));
        }
        let res = match self.8.read_with(path).range(start..end).await {
            Ok(buf) => Ok(Some(buf.to_bytes())), Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(op_err("range get", path, e)),
        };
        self.3.get_duration.observe_us(t0.elapsed().as_micros() as u64);
        match &res {
            Ok(Some(b)) => { self.3.bytes_read.fetch_add(b.len() as u64, RLX); }
            Err(_) => { self.3.get_errors.fetch_add(1, RLX); }
            Ok(None) => {}
        }
        res
    }
    pub async fn get_range(&self, path: &str, start: u64, end: u64) -> R<B> {
        self.get_range_opt(path, start, end).await?.ok_or_else(|| sto(format!("object not found during range get '{path}'")))
    }
    pub(crate) async fn delete_pruned_wals(&self, paths: &[&str], paced: bool, is_fenced: impl Fn() -> bool) -> R<usize> {
        if let Some(j) = self.1.clone() {
            bail_if!(is_fenced(), E::WriterFenced); let seqs: Vec<u64> = paths.iter().filter_map(|p| local_wal_seq(p)).collect();
            let del = wal_task(move || j.lock().delete_pruned(&seqs)).await.unwrap_or(0); self.3.deletes.fetch_add(del as u64, RLX); return Ok(del);
        }
        let batch = self.0.info().capability().delete_max_size.is_some_and(|n| n > 1); let (mut del, mut next) = (0, tokio::time::Instant::now());
        for c in paths.chunks(pick!(paced => 8 ; 64)) {
            bail_if!(is_fenced(), E::WriterFenced); when!(paced && next > tokio::time::Instant::now() => tokio::time::sleep_until(next).await);
            bail_if!(is_fenced(), E::WriterFenced); next = tokio::time::Instant::now() + ms(500);
            let ks: Vec<_> = c.iter().map(|&p| p.to_owned()).collect();
            if batch && c.len() > 1 && self.6.delete_iter(ks).await.is_ok() { self.3.deletes.fetch_add(c.len() as u64, RLX); del += c.len(); } else {
                for p in c { bail_if!(is_fenced(), E::WriterFenced); del += usize::from(self.delete(p).await.is_ok()); }
            }
        }
        Ok(del)
    }
    pub async fn list_prefix_with_meta(&self, pfx: &str) -> R<Vec<(String, Option<u64>)>> {
        let dir = pick!(pfx.is_empty() || pfx.ends_with('/') => pfx.to_string() ; format!("{pfx}/"));
        when!(let Some(j) = self.1.clone(), dir == "wal/" => return wal_task(move || j.lock().list()).await);
        let entries = match self.0.list_with(&dir).recursive(true).await {
            Ok(l) => l, Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()), Err(e) => return Err(op_err("list", &dir, e)),
        }; let local_root = self.2.as_deref();
        let mut out: Vec<_> = entries.into_iter().filter(|e| e.metadata().is_file() && !e.name().starts_with(".smdb_tmp_")).map(|e| {
                let p = e.path().to_string(); let mt = e.metadata().last_modified().map(|t| t.into_inner().as_second().max(0) as u64).or_else(|| {
                        let root = local_root?; let full = resolve_local(root, &p).ok()?;
                        std::fs::metadata(full).ok()?.modified().ok()?.duration_since(std::time::UNIX_EPOCH).ok().map(|d| d.as_secs())
                    });
                (p, mt)
            }).collect();
        out.sort_by(|a, b| a.0.cmp(&b.0)); Ok(out)
    }
    }
}
