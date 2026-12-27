use ceredb::{
    KV2,
    api::api::{AsyncKVEngine, BatchOperation},
    storage::{
        config::StorageConfig, manifest_codec::ManifestManager, writemanager::write::WriteComponent,
    },
};
use std::{path::Path, sync::Arc};

use crate::common::{assert_kv_get, count_files_with_ext};

fn flush_every_put_config() -> StorageConfig {
    StorageConfig {
        memtable_size_threshold: 1,
        max_level0_files: usize::MAX,
        ..StorageConfig::default()
    }
}

async fn open_foreign_writer(root: &Path, database: &KV2, config: &StorageConfig) -> WriteComponent {
    let foreign_manifest = Arc::new(
        ManifestManager::load_or_create(root.join("foreign-MANIFEST"))
            .await
            .unwrap(),
    );
    tokio::fs::create_dir_all(root.join("foreign-sstable/level-0"))
        .await
        .unwrap();
    WriteComponent::new(
        root.join("foreign-sstable"),
        database.wal_manager(),
        foreign_manifest,
        0,
        Arc::new(config.clone()),
    )
}

#[tokio::test]
async fn large_batch_records_survive_checkpoint_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let config = flush_every_put_config();
    let operations = (0..850)
        .map(|index| BatchOperation::Put {
            key: format!("k{index:04}").into_bytes(),
            value: vec![(index % 251) as u8; 5000],
        })
        .collect();
    {
        let mut database = KV2::open(directory.path(), config.clone()).await.unwrap();
        database.write_batch(operations).await.unwrap();
        assert_eq!(
            count_files_with_ext(&directory.path().join("wal"), "log"),
            1,
            "covered WAL segments should be reclaimed after the large batch checkpoint"
        );
        database
            .put(b"after-bulk-flush".to_vec(), b"subsequent".to_vec())
            .await
            .unwrap();
    }

    let database = KV2::open(directory.path(), config).await.unwrap();
    for index in 0..850 {
        let val = vec![(index % 251) as u8; 5000];
        assert_kv_get(&database, format!("k{index:04}").as_bytes(), Some(&val)).await;
    }
    assert_kv_get(&database, b"after-bulk-flush", Some(b"subsequent")).await;
    assert_eq!(database.scan(..).await.unwrap().len(), 851);
}

#[tokio::test]
async fn first_checkpoint_in_new_nested_database_reclaims_only_after_durable_layout() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("new-parent").join("database");
    let config = flush_every_put_config();
    {
        let mut database = KV2::open(&base, config.clone()).await.unwrap();
        database
            .put(b"checkpointed".to_vec(), b"durable".to_vec())
            .await
            .unwrap();
        assert_eq!(count_files_with_ext(&base.join("wal"), "log"), 1);
        for path in [
            base.clone(),
            base.join("wal"),
            base.join("sstable"),
            base.join("sstable/level-0"),
        ] {
            assert!(path.is_dir(), "missing directory {}", path.display());
        }
        assert!(base.join("MANIFEST").is_file());
    }

    let database = KV2::open(&base, config).await.unwrap();
    assert_kv_get(&database, b"checkpointed", Some(b"durable")).await;
}

#[tokio::test]
async fn foreign_writer_mutation_withholds_future_reclamation_and_recovers() {
    let directory = tempfile::tempdir().unwrap();
    let config = flush_every_put_config();
    let mut database = KV2::open(directory.path(), config.clone()).await.unwrap();
    database
        .put(b"owner-before".to_vec(), b"baseline".to_vec())
        .await
        .unwrap();
    assert!(count_files_with_ext(&directory.path().join("wal"), "log") <= 2);

    let foreign = open_foreign_writer(directory.path(), &database, &config).await;
    foreign
        .write_batch(vec![BatchOperation::Put {
            key: b"foreign-after-checkpoint".to_vec(),
            value: b"must-remain-recoverable".to_vec(),
        }])
        .await
        .unwrap();
    database
        .put(b"owner-after".to_vec(), b"also-retained".to_vec())
        .await
        .unwrap();
    assert!(count_files_with_ext(&directory.path().join("wal"), "log") >= 2);
    drop(foreign);
    drop(database);

    let database = KV2::open(directory.path(), config).await.unwrap();
    assert_kv_get(
        &database,
        b"foreign-after-checkpoint",
        Some(b"must-remain-recoverable"),
    )
    .await;
    assert_kv_get(&database, b"owner-after", Some(b"also-retained")).await;
    assert_kv_get(&database, b"owner-before", Some(b"baseline")).await;
}

#[tokio::test]
async fn foreign_writer_before_first_checkpoint_is_replayed_without_gc() {
    let directory = tempfile::tempdir().unwrap();
    let config = flush_every_put_config();
    let mut database = KV2::open(directory.path(), config.clone()).await.unwrap();
    let foreign = open_foreign_writer(directory.path(), &database, &config).await;
    foreign
        .write_batch(vec![BatchOperation::Put {
            key: b"foreign-before-checkpoint".to_vec(),
            value: b"survives-first-floor".to_vec(),
        }])
        .await
        .unwrap();
    database
        .put(b"owner-first-checkpoint".to_vec(), b"owner".to_vec())
        .await
        .unwrap();
    assert!(count_files_with_ext(&directory.path().join("wal"), "log") >= 2);
    drop(foreign);
    drop(database);

    let database = KV2::open(directory.path(), config).await.unwrap();
    assert_kv_get(
        &database,
        b"foreign-before-checkpoint",
        Some(b"survives-first-floor"),
    )
    .await;
    assert_kv_get(&database, b"owner-first-checkpoint", Some(b"owner")).await;
}

#[tokio::test]
async fn oversized_delete_key_survives_checkpoint_without_resurrection() {
    let directory = tempfile::tempdir().unwrap();
    let config = flush_every_put_config();
    {
        let mut database = KV2::open(directory.path(), config.clone()).await.unwrap();
        let key = vec![b'x'; 5000];
        database.put(key.clone(), b"old".to_vec()).await.unwrap();
        database.delete(key.clone()).await.unwrap();
        assert_kv_get(&database, &key, None).await;
    }
    let database = KV2::open(directory.path(), config).await.unwrap();
    assert_kv_get(&database, &vec![b'x'; 5000], None).await;
}
