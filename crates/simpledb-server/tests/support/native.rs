use simpledb_common::native::ClusterSpec;
use simpledb_server::native::{self, Options, Running};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

pub fn spec() -> Arc<ClusterSpec> {
    let mut s = ClusterSpec::parse(include_bytes!(
        "../../../../deploy/native/cluster.example.json"
    ))
    .unwrap();
    let mut n = s.nodes[0].clone();
    n.id = 4;
    n.store_id = Uuid::new_v4();
    n.host = "db-4".into();
    n.sql = "http://127.0.0.1:19004".into();
    n.meta = false;
    s.nodes.push(n);
    let ports = (0..4)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    for (n, socket) in s.nodes.iter_mut().zip(&ports) {
        n.internal = format!("http://{}", socket.local_addr().unwrap());
    }
    Arc::new(s)
}
pub fn config(spec: &Arc<ClusterSpec>, root: &Path, node: u64, bootstrap: bool) -> Options {
    Options {
        spec: spec.clone(),
        dir: root.join(node.to_string()),
        node,
        bootstrap,
        internal_bind: None,
        key: vec![27; 32],
        tls: None,
    }
}
pub async fn real_cluster(
    mode: simpledb_common::native::Mode,
) -> (std::path::PathBuf, Arc<ClusterSpec>, BTreeMap<u64, Running>) {
    configured(mode, |_| {}).await
}
pub async fn configured(
    mode: simpledb_common::native::Mode,
    configure: impl FnOnce(&mut ClusterSpec),
) -> (std::path::PathBuf, Arc<ClusterSpec>, BTreeMap<u64, Running>) {
    let mut s = (*spec()).clone();
    s.nodes.truncate(3);
    s.dr.mode = mode;
    s.dr.root = format!(
        "{}/{}",
        std::env::var("SIMPLEDB_TEST_S3").unwrap(),
        Uuid::new_v4()
    );
    configure(&mut s);
    let s = Arc::new(s);
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(
            id,
            native::start(config(&s, &root, id, true)).await.unwrap(),
        );
    }
    timeout(Duration::from_secs(35), async {
        loop {
            if let Ok(r) = nodes[&1].cluster.recovery().await
                && r.active.is_some()
            {
                break;
            }
            sleep(Duration::from_millis(100)).await
        }
    })
    .await
    .unwrap();
    (root, s, nodes)
}
pub async fn teardown(root: std::path::PathBuf, nodes: BTreeMap<u64, Running>) {
    for s in nodes.into_values() {
        s.shutdown().await;
    }
    std::fs::remove_dir_all(root).unwrap();
}
