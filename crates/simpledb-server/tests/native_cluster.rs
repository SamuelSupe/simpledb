use simpledb_common::native::{ClusterSpec, META};
use simpledb_server::native::{self, Options, Running};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

fn spec() -> Arc<ClusterSpec> {
    let mut s = ClusterSpec::parse(include_bytes!(
        "../../../deploy/native/cluster.example.json"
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
fn config(spec: &Arc<ClusterSpec>, root: &Path, node: u64, bootstrap: bool) -> Options {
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
async fn discover(service: &Running) -> simpledb_catalog::native::Directory {
    timeout(Duration::from_secs(14), async {
        loop {
            if let Ok(view) = service.cluster.directory().await {
                return view;
            }
            sleep(Duration::from_millis(70)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_quorum_remote_discovery_failover_and_missing_disk() {
    let spec = spec();
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut servers = BTreeMap::new();
    for id in [1, 4] {
        servers.insert(
            id,
            native::start(config(&spec, &root, id, true)).await.unwrap(),
        );
    }
    assert!(servers[&1].cluster.directory().await.is_err());
    assert!(servers[&4].cluster.net.peer(META).is_none());
    assert!(!servers[&1].cluster.info().sql_ready);
    for id in [2, 3] {
        servers.insert(
            id,
            native::start(config(&spec, &root, id, true)).await.unwrap(),
        );
    }
    let view = discover(&servers[&4]).await;
    assert_eq!(view.placements.len(), 4);
    assert_eq!(view, discover(&servers[&1]).await);
    let leader = servers
        .values()
        .find_map(|s| s.cluster.net.peer(META).filter(|p| p.status().is_leader()))
        .unwrap();
    let id = leader.status().peer;
    leader.checkpoint().await.unwrap();
    servers.remove(&id).unwrap().shutdown().await;
    assert_eq!(view, discover(&servers[&4]).await);
    let again = native::start(config(&spec, &root, id, false))
        .await
        .unwrap();
    assert_eq!(view, discover(&again).await);
    let info = native::inspect(&servers[&4].cluster.net, id).await.unwrap();
    assert_eq!(info.identity, view.identity);
    assert!(!info.sql_ready);
    let wrong = native::network(&spec, 4, &[17; 32], None).unwrap();
    assert!(native::inspect(&wrong, id).await.is_err());
    again.shutdown().await;
    for (_, node) in servers {
        node.shutdown().await;
    }
    std::fs::remove_dir_all(root.join(id.to_string()).join("meta")).unwrap();
    assert!(native::start(config(&spec, &root, id, true)).await.is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_group_commit_replay_and_read_barrier() {
    use native::{DataRead, DataReply};
    use simpledb_storage::{
        WriteOp,
        engine::native::{Action, BatchCommand, ResultData},
    };
    let spec = spec();
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut servers = BTreeMap::new();
    for id in 1..=4 {
        servers.insert(
            id,
            native::start(config(&spec, &root, id, true)).await.unwrap(),
        );
    }
    let router = servers[&4].cluster.clone();
    let ready = || async {
        timeout(Duration::from_secs(25), async {
            loop {
                if let Ok(DataReply::Progress(_, f)) =
                    router.read_group(2, DataRead::Progress).await
                    && f.initialized.is_some()
                {
                    break;
                }
                sleep(Duration::from_millis(80)).await;
            }
        })
        .await
        .unwrap();
    };
    ready().await;
    let input = BatchCommand {
        request: Uuid::new_v4(),
        tenant: 7,
        round: 1,
        schema: 1,
        epoch: 1,
        expected_lsn: 0,
        timestamp: 123,
        unix_ms: 42,
        writes: vec![WriteOp::Put {
            key: "record".into(),
            value: "first".into(),
        }],
    };
    let result = router
        .write_group(2, Action::Batch(input.clone()))
        .await
        .unwrap();
    let ResultData::Written(ack) = result else {
        panic!()
    };
    assert_eq!(ack.lsn, 1);
    let old = servers
        .iter()
        .find_map(|(&id, s)| {
            s.cluster
                .net
                .peer(2)
                .filter(|p| p.status().is_leader())
                .map(|_| id)
        })
        .unwrap();
    assert!(
        servers[&old]
            .cluster
            .net
            .peer(2)
            .unwrap()
            .checkpoint()
            .await
            .is_err()
    );
    servers.remove(&old).unwrap().shutdown().await;
    ready().await;
    let DataReply::Resolution(found) = router
        .read_group(2, DataRead::Resolve(input.request))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(found.as_ref(), Some(&ack));
    let ResultData::Written(retry) = router.write_group(2, Action::Batch(input)).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(retry, ack);
    let DataReply::Point(value) = router
        .read_group(
            2,
            DataRead::Point {
                key: "record".into(),
                ts: None,
            },
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(value, Some((123, "first".into())));
    servers.insert(
        old,
        native::start(config(&spec, &root, old, false))
            .await
            .unwrap(),
    );
    timeout(Duration::from_secs(15), async {
        while !servers[&old]
            .cluster
            .local_machine(2)
            .is_ok_and(|m| m.cursor().lsn == 1)
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    drop(router);
    for s in servers.into_values() {
        s.shutdown().await;
    }
    std::fs::remove_dir_all(root).unwrap();
}
