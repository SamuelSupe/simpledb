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
