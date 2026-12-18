use simpledb_sdk::{SdkError, SimpleDbClient, TxOptions};
const HIGH: u64 = 471234935382867969;

#[tokio::test]
#[ignore = "run via sdks/native_contract.py"]
async fn retired_pool_cannot_roll_back_or_publish_an_old_response() {
    let url = std::env::var("SIMPLEDB_TEST_NATIVE_URL").unwrap();
    let builder = SimpleDbClient::builder(url);
    let old = builder.clone().build_native().await.unwrap();
    let first = old.cluster_identity().unwrap();
    assert_eq!(first.generation, 1);
    old.query("SELECT 1", vec![]).await.unwrap();
    old.query("SELECT check_floor", vec![]).await.unwrap();
    let mut rows = old.query_stream("SELECT 1", vec![]).await.unwrap();
    assert!(rows.next_row().await.unwrap().is_ok());
    let abandoned = old.begin_tx(TxOptions::default()).await.unwrap();
    let tx = old.begin_tx(TxOptions::default()).await.unwrap();
    let in_flight = tokio::spawn({
        let client = old.clone();
        async move { client.query("SELECT delayed", vec![]).await }
    });
    old.query("SELECT barrier", vec![]).await.unwrap();
    let key = match tx.commit().await.unwrap_err() {
        SdkError::GenerationMismatch {
            identity: Some(id),
            idempotency_key: Some(key),
        } if id == first => key,
        err => panic!("ambiguous commit lost its identity {err:?}"),
    };
    drop(abandoned);
    assert!(matches!(
        rows.next_row().await,
        Some(Err(SdkError::GenerationMismatch { .. }))
    ));
    assert!(rows.next_row().await.is_none());
    assert!(matches!(
        old.new_session().query("SELECT forbidden", vec![]).await,
        Err(SdkError::GenerationMismatch { .. })
    ));
    let fresh = builder.build_native().await.unwrap();
    assert_eq!(fresh.cluster_identity().unwrap().generation, 2);
    assert!(matches!(
        in_flight.await.unwrap(),
        Err(SdkError::GenerationMismatch { .. })
    ));
    let lookup = fresh
        .lookup_receipt(first, "tx_commit", &key, &"a".repeat(64))
        .await
        .unwrap();
    assert_eq!(lookup["source_lsn"], HIGH);
    assert_eq!(fresh.last_lsn(), 0);
    fresh.query("SELECT fresh", vec![]).await.unwrap();
    assert_eq!(fresh.last_lsn(), 7);
    assert_eq!(old.last_lsn(), HIGH);
}

#[tokio::test]
#[ignore = "run via native_restore.py --clients"]
async fn real_restore() {
    if std::env::var_os("SIMPLEDB_DR_URL").is_none() {
        return;
    }
    let read = |name: &str| std::env::var(format!("SIMPLEDB_DR_{name}")).unwrap();
    let builder = SimpleDbClient::builder(read("URL"));
    let old = builder.clone().build_native().await.unwrap();
    let source = old.cluster_identity().unwrap();
    old.query("SELECT k FROM t", vec![]).await.unwrap();
    std::fs::write(read("READY"), []).unwrap();
    let gate = std::path::PathBuf::from(read("RESUME"));
    tokio::time::timeout(std::time::Duration::from_secs(150), async {
        while !gate.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        old.query("UPDATE t SET v=0", vec![]).await,
        Err(SdkError::GenerationMismatch { .. })
    ));
    let fresh = builder.build_native().await.unwrap();
    let receipt = fresh
        .lookup_receipt(source, "query", "same", &read("DIGEST"))
        .await
        .unwrap();
    assert_eq!(receipt["source_lsn"], read("LSN").parse::<u64>().unwrap());
    assert_eq!(fresh.last_lsn(), 0);
    fresh.query("SELECT k FROM t", vec![]).await.unwrap();
}
