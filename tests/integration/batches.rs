use ceredb::{BatchOperation, KV2, api::api::AsyncKVEngine, storage::config::StorageConfig};

use crate::common::{assert_kv_get, open_temp_kv2 as open};

fn put_op(key: &[u8], value: &[u8]) -> BatchOperation {
    BatchOperation::Put {
        key: key.to_vec(),
        value: value.to_vec(),
    }
}

fn del_op(key: &[u8]) -> BatchOperation {
    BatchOperation::Delete { key: key.to_vec() }
}

#[tokio::test]
async fn batch_applies_mixed_operations_and_repeated_keys_in_order() {
    let (mut engine, _directory) = open().await;
    engine
        .write_batch(vec![
            put_op(b"a", b"first"),
            put_op(b"b", b"present"),
            del_op(b"a"),
            put_op(b"a", b"last"),
            del_op(b"b"),
        ])
        .await
        .unwrap();
    assert_kv_get(&engine, b"a", Some(b"last")).await;
    assert_kv_get(&engine, b"b", None).await;
    assert_eq!(
        engine.scan(..).await.unwrap(),
        vec![(b"a".to_vec(), b"last".to_vec())]
    );
}

#[tokio::test]
async fn empty_batch_is_a_noop_and_batch_recovers_before_and_after_flush() {
    let (mut engine, directory) = open().await;
    engine.write_batch(Vec::new()).await.unwrap();
    engine
        .write_batch(vec![put_op(b"k", b"v1"), del_op(b"gone"), put_op(b"gone", b"back")])
        .await
        .unwrap();
    drop(engine);
    let mut reopened = KV2::open_with_defaults(directory.path()).await.unwrap();
    assert_kv_get(&reopened, b"k", Some(b"v1")).await;
    assert_kv_get(&reopened, b"gone", Some(b"back")).await;
    reopened.write_batch(vec![del_op(b"k")]).await.unwrap();
    drop(reopened);
    let reopened = KV2::open_with_defaults(directory.path()).await.unwrap();
    assert_kv_get(&reopened, b"k", None).await;
}

#[tokio::test]
async fn batch_crossing_flush_threshold_is_fully_recovered() {
    let directory = tempfile::tempdir().unwrap();
    let config = StorageConfig {
        memtable_size_threshold: 1,
        ..StorageConfig::default()
    };
    let mut engine = KV2::open(directory.path(), config).await.unwrap();

    engine
        .write_batch(vec![
            put_op(b"kept", b"value"),
            del_op(b"removed"),
            put_op(b"removed", b"reinserted"),
        ])
        .await
        .unwrap();

    assert!(
        !std::fs::read_dir(directory.path().join("sstable/level-0"))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .is_empty()
    );
    drop(engine);

    let reopened = KV2::open_with_defaults(directory.path()).await.unwrap();
    assert_kv_get(&reopened, b"kept", Some(b"value")).await;
    assert_kv_get(&reopened, b"removed", Some(b"reinserted")).await;
}

#[tokio::test]
async fn oversized_later_operation_does_not_publish_earlier_operations() {
    let (mut engine, _directory) = open().await;
    let oversized_value = vec![0; 64 * 1024 * 1024 + 1];

    assert!(
        engine
            .write_batch(vec![
                put_op(b"must-not-appear", b"first"),
                put_op(b"oversized", &oversized_value),
            ])
            .await
            .is_err()
    );

    assert_kv_get(&engine, b"must-not-appear", None).await;
    assert!(engine.scan(..).await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_rotation_does_not_publish_batch_or_damage_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let config = StorageConfig {
        wal_segment_size: 1,
        ..StorageConfig::default()
    };
    let mut engine = KV2::open(directory.path(), config).await.unwrap();
    engine
        .put(b"prior".to_vec(), b"durable".to_vec())
        .await
        .unwrap();
    let obstruction = directory.path().join("wal/00000000000000000001.log");
    std::fs::create_dir(&obstruction).unwrap();
    assert!(
        engine
            .write_batch(vec![put_op(b"not-visible", b"value")])
            .await
            .is_err()
    );
    assert_kv_get(&engine, b"not-visible", None).await;
    std::fs::remove_dir(obstruction).unwrap();
    drop(engine);
    let reopened = KV2::open_with_defaults(directory.path()).await.unwrap();
    assert_kv_get(&reopened, b"prior", Some(b"durable")).await;
    assert_kv_get(&reopened, b"not-visible", None).await;
}

#[tokio::test]
async fn committed_batch_survives_flush_failure_and_flush_retries_later() {
    let directory = tempfile::tempdir().unwrap();
    let config = StorageConfig {
        memtable_size_threshold: 1,
        max_level0_files: usize::MAX,
        ..StorageConfig::default()
    };
    let mut engine = KV2::open(directory.path(), config.clone()).await.unwrap();
    let level0 = directory.path().join("sstable/level-0");
    std::fs::remove_dir(&level0).unwrap();
    std::fs::write(&level0, b"obstruction").unwrap();

    engine
        .write_batch(vec![put_op(b"committed", b"durable")])
        .await
        .unwrap();
    assert_kv_get(&engine, b"committed", Some(b"durable")).await;
    std::fs::remove_file(&level0).unwrap();
    drop(engine);

    let mut reopened = KV2::open(directory.path(), config).await.unwrap();
    assert_kv_get(&reopened, b"committed", Some(b"durable")).await;
    reopened
        .write_batch(vec![put_op(b"retry-trigger", b"also-durable")])
        .await
        .unwrap();
    assert!(!std::fs::read_dir(&level0).unwrap().next().is_none());
    drop(reopened);

    let recovered = KV2::open_with_defaults(directory.path()).await.unwrap();
    assert_kv_get(&recovered, b"committed", Some(b"durable")).await;
    assert_kv_get(&recovered, b"retry-trigger", Some(b"also-durable")).await;
}
