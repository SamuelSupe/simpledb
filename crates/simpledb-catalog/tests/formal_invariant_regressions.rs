//! Regression tests reproducing disproved catalog and partition implicit invariants.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use simpledb_catalog::{
    CatalogManager, ColumnDef, GlobalCatalogCache, GlobalCatalogStore, GlobalTableMeta,
    MemoryGlobalCatalog, PartitionPlacement, PartitionSpec, PartitionState, PartitionStrategy,
    TableSchema,
};
use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
use simpledb_common::{Collation, DataType, Datum, DbError, Durability, IsolationLevel, TenantContext};
use simpledb_storage::PrimaryStorage;
use simpledb_txn::{EphemeralTxGuard, LockMode, TxnManager};

fn sample_col(col_id: u16, name: &str, data_type: DataType) -> ColumnDef {
    ColumnDef {
        col_id,
        name: name.into(),
        data_type,
        declared_type: None,
        nullable: false,
        default_expr_sql: None,
        on_update_precision: None,
        auto_increment: false,
        generated: None,
        collation: Collation::Utf8mb4Bin,
    }
}

fn sample_schema(name: &str, table_id: u32) -> TableSchema {
    TableSchema {
        default_collation: Collation::Utf8mb4Bin,
        table_id,
        db_id: 1,
        name: name.into(),
        columns: vec![sample_col(1, "id", DataType::Int)],
        primary_key: vec!["id".into()],
        has_implicit_rowid: false,
        indexes: vec![],
        foreign_keys: vec![],
        check_constraints: vec![],
        has_inbound_fks: false,
        has_triggers: false,
        next_col_id: 2,
        next_index_id: 1,
        blob_inline_threshold_bytes: 4096,
        partition: None,
        schema_version: 1,
        partition_group: None,
    }
}

/// INV-CAT-1: GlobalCatalogCache::refresh() reads `(version, tables)` atomically so
/// cached version and cached table map can never be torn across concurrent updates.
#[tokio::test]
async fn inv_cat1_global_catalog_cache_atomic_snapshot() {
    let store = MemoryGlobalCatalog::new();
    let cache = GlobalCatalogCache::new(store.clone());

    let writer_store = store.clone();
    let writer = tokio::spawn(async move {
        for i in 1..=200u32 {
            let meta = GlobalTableMeta {
                tenant_slug: "default".into(),
                tenant_id: 1,
                db_name: "default".into(),
                db_id: 1,
                schema: sample_schema(&format!("t_{i}"), (1 << 31) | i),
                schema_version: 0,
                partition_epoch: 1,
                updated_at_ms: 0,
            };
            writer_store.upsert_table(meta).await.unwrap();
        }
    });

    for _ in 0..200 {
        let ver = cache.refresh().await.unwrap();
        let tables = cache.cached_tables();
        assert_eq!(
            tables.len() as u64,
            ver,
            "torn GlobalCatalogCache snapshot: cached version {ver} != table count {}",
            tables.len()
        );
    }
    writer.await.unwrap();
    let final_ver = cache.refresh().await.unwrap();
    assert_eq!(final_ver, 200);
    assert_eq!(cache.cached_tables().len(), 200);
}

/// INV-CAT-2: Concurrent JSON PathId allocation interleaved with `invalidate_index_path_dict`
/// must never assign the same PathId to two distinct JSON paths.
#[tokio::test]
async fn inv_cat2_path_id_concurrent_invalidation_unique() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    let cat = CatalogManager::new(eng);

    let mut tasks = Vec::new();
    for worker in 0..6u32 {
        let c = cat.clone();
        tasks.push(tokio::spawn(async move {
            let mut allocated = Vec::new();
            for j in 0..20u32 {
                let p = format!("$.w{worker}.k{j}");
                let id = c
                    .get_or_alloc_path_ids_batch(1, 10, 1, &[p.as_str()])
                    .await
                    .unwrap()[0];
                allocated.push((p, id));
                if j % 3 == 0 {
                    c.invalidate_index_path_dict(1, 10, 1);
                }
            }
            allocated
        }));
    }
    let mut id_to_path: HashMap<u32, String> = HashMap::new();
    for t in tasks {
        for (p, id) in t.await.unwrap() {
            if let Some(prev) = id_to_path.insert(id, p.clone()) {
                assert_eq!(prev, p, "PathId {id} collided between '{prev}' and '{p}'");
            }
        }
    }
    assert_eq!(id_to_path.len(), 120);
}

/// INV-CAT-4: `get_table_for_dml` must release provisional Shared DB/table locks when
/// `table_locks.check` rejects the write.
#[tokio::test]
async fn inv_cat4_get_table_for_dml_releases_provisional_locks_on_table_lock_err() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    let tm = TxnManager::new("cat-inv4", TxnConfig::default(), eng.clone());
    let cat = CatalogManager::new(eng);
    let tc = TenantContext::default_tenant();

    // Create a custom DB and table so both DB and table locks are acquired.
    let mut tx = tm
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    cat.create_database(tc.tenant_id, "mydb", false, &mut tx, tm.lock_manager())
        .await
        .unwrap();
    cat.create_table(
        tc.tenant_id,
        "mydb",
        sample_schema("t1", 0),
        false,
        &mut tx,
        tm.lock_manager(),
    )
    .await
    .unwrap();
    tm.commit_ephemeral(tx, Durability::Sync, None)
        .await
        .unwrap();

    // Hold a READ table lock from another session so write check fails.
    let other_session = uuid::Uuid::new_v4();
    let mut tmap = BTreeMap::new();
    tmap.insert("t1".into(), LockMode::Shared);
    cat.table_locks
        .install(
            other_session,
            tc.tenant_id,
            "mydb",
            tmap,
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();

    let raw = tm
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let mut tx2 = EphemeralTxGuard::new(&tm, raw);
    let err = cat
        .get_table_for_dml(tc.tenant_id, "mydb", "t1", &mut tx2, tm.lock_manager())
        .await;
    assert!(err.is_err(), "expected table lock rejection");
    assert!(
        tx2.held_locks.is_empty(),
        "get_table_for_dml leaked provisional locks on table_locks.check error: {:?}",
        tx2.held_locks.keys().collect::<Vec<_>>()
    );
}

/// INV-CAT-5: `MemoryGlobalCatalog` IDs are strictly disjoint from local IDs (`>= 1 << 31`),
/// and explicit local `table_id` advances `next_object_id` so subsequent creations never collide.
#[tokio::test]
async fn inv_cat5_id_namespace_disjointness_and_explicit_table_id_floor() {
    let gcat = MemoryGlobalCatalog::new();
    let gid = gcat.alloc_global_table_id().await.unwrap();
    assert!(gid >= (1u32 << 31), "global table ID {gid} must have bit 31 set");

    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    let tm = TxnManager::new("cat-inv5", TxnConfig::default(), eng.clone());
    let cat = CatalogManager::new(eng);
    let tc = TenantContext::default_tenant();

    let mut tx = tm
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    let s1 = cat
        .create_table(
            tc.tenant_id,
            "default",
            sample_schema("explicit_t", 50),
            false,
            &mut tx,
            tm.lock_manager(),
        )
        .await
        .unwrap();
    assert_eq!(s1.table_id, 50);
    let s2 = cat
        .create_table(
            tc.tenant_id,
            "default",
            sample_schema("auto_t", 0),
            false,
            &mut tx,
            tm.lock_manager(),
        )
        .await
        .unwrap();
    assert!(
        s2.table_id > 50,
        "auto-allocated table_id {} collided with explicit 50",
        s2.table_id
    );
    tm.commit_ephemeral(tx, Durability::Sync, None)
        .await
        .unwrap();
}

/// INV-PART-3: `PartitionSpec::validate_against_schema` rejects invalid counts, missing placements,
/// duplicate placements, and `split_range_partition` rejects empty destination cells.
#[test]
fn inv_part3_partition_spec_validation_and_split_guard() {
    let sch = sample_schema("p_tbl", (1 << 31) | 1);
    let zero_hash = PartitionSpec {
        strategy: PartitionStrategy::Hash {
            columns: vec!["id".into()],
            algo: simpledb_catalog::HashAlgo::ConsistentFmix,
            num_partitions: 0,
        },
        placements: vec![],
        epoch: 1,
        storage_id: 0,
        previous_storage_id: 0,
        readable_since: 0,
    };
    assert!(matches!(
        zero_hash.validate_against_schema(&sch),
        Err(DbError::SemanticError(_))
    ));

    let missing_pl = PartitionSpec {
        strategy: PartitionStrategy::Key {
            columns: vec!["id".into()],
            num_partitions: 2,
        },
        placements: vec![PartitionPlacement {
            partition_id: 0,
            name: "p0".into(),
            cell_id: "c1".into(),
            state: PartitionState::Active,
        }],
        epoch: 1,
        storage_id: 0,
        previous_storage_id: 0,
        readable_since: 0,
    };
    assert!(matches!(
        missing_pl.validate_against_schema(&sch),
        Err(DbError::SemanticError(_))
    ));

    let mut range = PartitionSpec::new_range(
        "id".into(),
        vec![("p0".into(), Some(Datum::Int64(100))), ("p1".into(), None)],
        &["c1".into()],
    )
    .unwrap();
    assert!(range.validate_against_schema(&sch).is_ok());
    assert!(matches!(
        range.split_range_partition(
            "p0",
            Datum::Int64(50),
            "p0a".into(),
            "p0b".into(),
            " ".into()
        ),
        Err(DbError::SemanticError(_))
    ));
}

/// BUG-R2-06: `information_schema` is reserved and cannot be created or dropped.
#[tokio::test]
async fn r2_information_schema_create_and_drop_forbidden() {
    let dir = tempfile::tempdir().unwrap();
    let eng = PrimaryStorage::open(StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().into(),
        },
        group_commit_interval_ms: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    let tm = TxnManager::new("cat-r2-is", TxnConfig::default(), eng.clone());
    let cat = CatalogManager::new(eng);
    let tc = TenantContext::default_tenant();

    let mut tx = tm
        .begin_ephemeral(&tc, IsolationLevel::RepeatableRead, false)
        .unwrap();
    for name in ["information_schema", "INFORMATION_SCHEMA"] {
        assert!(matches!(
            cat.create_database(tc.tenant_id, name, false, &mut tx, tm.lock_manager())
                .await,
            Err(DbError::Forbidden(_))
        ));
        assert!(matches!(
            cat.create_database(tc.tenant_id, name, true, &mut tx, tm.lock_manager())
                .await,
            Err(DbError::Forbidden(_))
        ));
        assert!(matches!(
            cat.drop_database(tc.tenant_id, name, true, &mut tx, tm.lock_manager())
                .await,
            Err(DbError::Forbidden(_))
        ));
    }
}

/// R3-D9: `PartitionSpec::show_partition_clause` formats Date, Timestamp, Decimal, WideDecimal,
/// Float64, Enum, Bytes, and escaped String bounds as valid MySQL SQL (never Rust `Debug` syntax).
#[test]
fn r3_show_partition_clause_valid_mysql_sql_all_types() {
    use rust_decimal::Decimal;
    use std::str::FromStr;

    let cells = vec!["c1".to_string()];

    // Date bounds:
    let date_spec = PartitionSpec::new_range(
        "dt".into(),
        vec![("p0".into(), Some(Datum::Date(19_723))), ("pmax".into(), None)],
        &cells,
    )
    .unwrap();
    let date_sql = date_spec.show_partition_clause();
    assert!(
        date_sql.contains("VALUES LESS THAN ('2024-01-01')"),
        "expected MySQL date string, got: {date_sql}"
    );
    assert!(!date_sql.contains("Date("));

    // Decimal & Float bounds:
    let dec_spec = PartitionSpec::new_range(
        "amt".into(),
        vec![
            ("p0".into(), Some(Datum::Decimal(Decimal::from_str("123.45").unwrap()))),
            ("pmax".into(), None),
        ],
        &cells,
    )
    .unwrap();
    let dec_sql = dec_spec.show_partition_clause();
    assert!(
        dec_sql.contains("VALUES LESS THAN (123.45)"),
        "expected numeric decimal literal, got: {dec_sql}"
    );
    assert!(!dec_sql.contains("Decimal("));

    // String bounds with backslash, single-quote, and newline:
    let str_spec = PartitionSpec::new_range(
        "k".into(),
        vec![
            ("p0".into(), Some(Datum::String("a\\b'c\nd".into()))),
            ("pmax".into(), None),
        ],
        &cells,
    )
    .unwrap();
    let str_sql = str_spec.show_partition_clause();
    assert!(
        str_sql.contains("VALUES LESS THAN ('a\\\\b\\'c\\nd')"),
        "expected escaped MySQL string literal, got: {str_sql}"
    );

    // Bytes bounds:
    let bytes_spec = PartitionSpec::new_range(
        "raw".into(),
        vec![
            ("p0".into(), Some(Datum::Bytes(bytes::Bytes::from_static(b"\xde\xad")))),
            ("pmax".into(), None),
        ],
        &cells,
    )
    .unwrap();
    assert!(bytes_spec.show_partition_clause().contains("VALUES LESS THAN (X'dead')"));
}

/// R4-Q1: Partitioned tables reject Functional, Inverted, and MultiValued indexes at schema
/// validation time so DML cannot silently skip maintenance while IndexScan returns 0 rows.
#[test]
fn r4_q1_partitioned_table_rejects_non_btree_indexes() {
    use simpledb_catalog::{IndexDef, IndexKind, IndexState, InvertedIndexOptions};

    let spec = PartitionSpec::new_hash(
        vec!["id".into()],
        simpledb_catalog::HashAlgo::ConsistentFmix,
        2,
        &["c1".into()],
    )
    .unwrap();

    for (name, kind) in [
        ("idx_fn", IndexKind::Functional { expr_sql: "LOWER(s)".into() }),
        ("idx_inv", IndexKind::Inverted(InvertedIndexOptions::default())),
        (
            "idx_mv",
            IndexKind::MultiValued {
                expr_sql: "CAST(j AS SIGNED ARRAY)".into(),
                elem_type: DataType::BigInt,
            },
        ),
    ] {
        let mut sch = sample_schema("p_non_btree", (1 << 31) | 99);
        sch.indexes.push(IndexDef {
            index_id: 1,
            name: name.into(),
            columns: vec![],
            is_unique: false,
            is_global: false,
            kind,
            state: IndexState::Ready,
        });
        assert!(
            matches!(spec.validate_against_schema(&sch), Err(DbError::Unsupported(_))),
            "partitioned table MUST reject non-BTree index `{name}`"
        );
    }
}
