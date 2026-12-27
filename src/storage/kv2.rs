use std::{
    borrow::Cow,
    ops::RangeBounds,
    path::{Path, PathBuf},
    sync::Arc,
};

use crossbeam_skiplist::SkipMap;
use tokio::sync::mpsc::{Receiver, Sender};

use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::RwLock;

use crate::{
    api::api::{AsyncKVEngine, BatchOperation},
    error::DBError,
    storage::{
        compactionmanager::compaction::compact_levels,
        config::StorageConfig,
        experimental::{RootLock, ensure_not_experimental_storage},
        manifest_codec::ManifestManager,
        raft::{RaftConsensusLayer, RaftNodeConfig},
        readmanager::read::ReadManager,
        record::{MemtableRecord, RecordType},
        recovermanager::{
            log_store::LogCommand,
            wal::{WALManager, WALRecord},
        },
        writemanager::write::WriteComponent,
    },
};

/// Compaction trigger message sent from write path to compaction worker.
#[derive(Debug, Clone)]
pub enum CompactionTrigger {
    CompactLevel { level: u32 },
}

pub(crate) struct ReferenceIndexOptions {
    pub(crate) index_dir: PathBuf,
    pub(crate) wal_dir: PathBuf,
    pub(crate) wal_manager: Arc<WALManager>,
    pub(crate) recovered_memtable: SkipMap<(Vec<u8>, u64), MemtableRecord>,
    pub(crate) recovered_memtable_size: usize,
    pub(crate) recovered_sequence: u64,
    pub(crate) generation: u64,
    pub(crate) root_lock: Arc<RootLock>,
}

/// KV2 is the frontline orchestrator for storage managers.
///
/// Phase 1 scope:
/// - lifecycle wiring only (open/init)
/// - manager ownership topology
/// - KVEngine trait surface stubbed for later phases
pub struct KV2 {
    pub base_dir: PathBuf,
    pub wal_dir: PathBuf,
    pub sstable_dir: PathBuf,
    pub manifest_path: PathBuf,

    pub config: Arc<StorageConfig>,
    wal_manager: Arc<WALManager>,
    manifest: Arc<ManifestManager>, // Single source of truth (Arc) - shared with all components
    write_component: WriteComponent,
    read_manager: ReadManager,

    // Async compaction trigger channel (Step 1.3)
    pub compaction_sender: Sender<CompactionTrigger>,
    compaction_cancel: tokio_util::sync::CancellationToken,
    worker_stop: tokio_util::sync::CancellationToken,
    compaction_worker: Option<tokio::task::JoinHandle<()>>,
}

impl KV2 {
    pub async fn shutdown(&mut self) -> Result<(), DBError> {
        self.write_component.await_pending_writes().await;
        self.worker_stop.cancel();
        if let Some(worker) = self.compaction_worker.take() {
            worker
                .await
                .map_err(|error| DBError::StorageError(error.to_string()))?;
        }
        Ok(())
    }

    /// Open KV2 from a base directory with custom configuration.
    ///
    /// Directory layout:
    /// - {base}/wal
    /// - {base}/sstable/level-0
    /// - {base}/MANIFEST
    pub async fn open(base_dir: impl AsRef<Path>, config: StorageConfig) -> Result<Self, DBError> {
        let base_dir = base_dir.as_ref().to_path_buf();
        ensure_not_experimental_storage(&base_dir)?;
        let wal_dir = base_dir.join("wal");
        let sstable_dir = base_dir.join("sstable");
        let level0_dir = sstable_dir.join("level-0");
        let manifest_path = base_dir.join("MANIFEST");

        crate::storage::durable_dir::create_dir_all_durable(&base_dir).await?;
        crate::storage::durable_dir::create_dir_all_durable(&wal_dir).await?;
        crate::storage::durable_dir::create_dir_all_durable(&level0_dir).await?;

        let config = Arc::new(config);

        let manifest = Arc::new(ManifestManager::load_or_create(manifest_path.clone()).await?);
        let manifest_snapshot = manifest.snapshot().await;
        validate_manifest_tables(&manifest_snapshot).await?;
        let wal_manager = Arc::new(
            WALManager::new_with_checkpoint(
                wal_dir.clone(),
                config.wal_segment_size,
                manifest_snapshot.recovery_checkpoint,
            )
            .await?,
        );
        let recovered_wal_records = wal_manager.recover_records().await?;
        if let Some(checkpoint) = manifest_snapshot.recovery_checkpoint {
            if let Err(error) = wal_manager.reclaim_checkpointed_segments(checkpoint).await {
                log::warn!("WAL checkpoint reclamation will retry later: {error}");
            }
        }

        let (recovered_memtable, recovered_wal_sequence, recovered_memtable_size) =
            Self::build_recovered_memtable(recovered_wal_records);
        let recovered_sequence = recovered_wal_sequence.max(
            manifest_snapshot
                .recovery_checkpoint
                .map_or(0, |checkpoint| checkpoint.committed_sequence),
        );

        let write_component = WriteComponent::new(
            sstable_dir.clone(),
            Arc::clone(&wal_manager),
            Arc::clone(&manifest),
            recovered_sequence,
            Arc::clone(&config),
        );
        Ok(Self::finish_open(
            base_dir,
            wal_dir,
            sstable_dir,
            manifest_path,
            config,
            wal_manager,
            manifest,
            write_component,
            recovered_memtable,
            recovered_memtable_size,
            None,
        ))
    }

    pub(crate) async fn open_reference_index(
        options: ReferenceIndexOptions,
        config: StorageConfig,
    ) -> Result<Self, DBError> {
        config.validate()?;
        let ReferenceIndexOptions {
            index_dir,
            wal_dir,
            wal_manager,
            recovered_memtable,
            recovered_memtable_size,
            recovered_sequence,
            generation,
            root_lock,
        } = options;
        let sstable_dir = index_dir.join("sstable");
        let manifest_path = index_dir.join("MANIFEST");
        let config = Arc::new(config);
        let manifest = Arc::new(ManifestManager::load_or_create(manifest_path.clone()).await?);
        validate_manifest_tables(&manifest.snapshot().await).await?;

        let write_component = WriteComponent::new_reference_index(
            sstable_dir.clone(),
            Arc::clone(&wal_manager),
            Arc::clone(&manifest),
            recovered_sequence,
            Arc::clone(&config),
            generation,
            Arc::clone(&root_lock),
        );
        Ok(Self::finish_open(
            index_dir,
            wal_dir,
            sstable_dir,
            manifest_path,
            config,
            wal_manager,
            manifest,
            write_component,
            recovered_memtable,
            recovered_memtable_size,
            Some(root_lock),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_open(
        base_dir: PathBuf,
        wal_dir: PathBuf,
        sstable_dir: PathBuf,
        manifest_path: PathBuf,
        config: Arc<StorageConfig>,
        wal_manager: Arc<WALManager>,
        manifest: Arc<ManifestManager>,
        mut write_component: WriteComponent,
        recovered_memtable: SkipMap<(Vec<u8>, u64), MemtableRecord>,
        recovered_memtable_size: usize,
        root_lock: Option<Arc<RootLock>>,
    ) -> Self {
        write_component.restore_memtable(recovered_memtable, recovered_memtable_size);
        let read_manager = ReadManager::new(
            write_component.active_memtable_handle(),
            Arc::clone(&manifest),
        );
        let (compaction_sender, compaction_receiver) = tokio::sync::mpsc::channel(100);
        let cancel = tokio_util::sync::CancellationToken::new();
        let worker_stop = tokio_util::sync::CancellationToken::new();
        let compaction_worker = spawn_compaction_worker(
            compaction_receiver,
            Arc::clone(&manifest),
            Arc::clone(&config),
            cancel.child_token(),
            worker_stop.clone(),
            root_lock,
            "KV2",
        );

        Self {
            base_dir,
            wal_dir,
            sstable_dir,
            manifest_path,
            config,
            wal_manager,
            manifest,
            write_component,
            read_manager,
            compaction_sender,
            compaction_cancel: cancel,
            worker_stop,
            compaction_worker: Some(compaction_worker),
        }
    }

    pub(crate) fn current_sequence_number(&self) -> u64 {
        self.write_component.current_sequence_number()
    }

    pub(crate) async fn flush_reference_memtable(&mut self) -> Result<usize, DBError> {
        let result = self.write_component.flush_active_memtable().await?;
        Ok(result.record_count)
    }

    pub(crate) async fn get_record(&self, key: &[u8]) -> Result<Option<MemtableRecord>, DBError> {
        let sequence_number = self.write_component.current_sequence_number();
        self.read_manager.get(key.to_vec(), sequence_number).await
    }

    pub(crate) async fn scan_records(
        &self,
        range: impl RangeBounds<Vec<u8>> + Send,
    ) -> Result<Vec<(Vec<u8>, MemtableRecord)>, DBError> {
        let sequence_number = self.write_component.current_sequence_number();
        self.read_manager
            .scan_records_range(range, sequence_number)
            .await
    }

    /// Open KV2 with default configuration.
    ///
    /// Convenience wrapper for backward compatibility with existing code.
    pub async fn open_with_defaults(base_dir: impl AsRef<Path>) -> Result<Self, DBError> {
        Self::open(base_dir, StorageConfig::default()).await
    }

    pub(crate) async fn validate_manifest_sstable(
        table: &crate::storage::manifest_codec::SSTableMeta,
    ) -> Result<(), DBError> {
        use tokio::io::{AsyncSeekExt, BufReader};

        let metadata = tokio::fs::symlink_metadata(&table.path)
            .await
            .map_err(|error| {
                DBError::Corrupted(format!(
                    "cannot inspect manifest SSTable {}: {error}",
                    table.path
                ))
            })?;
        if !metadata.file_type().is_file() {
            return Err(DBError::Corrupted(format!(
                "manifest SSTable is not a regular file: {}",
                table.path
            )));
        }
        let mut file = tokio::fs::File::open(&table.path).await.map_err(|error| {
            DBError::Corrupted(format!(
                "cannot open manifest SSTable {}: {error}",
                table.path
            ))
        })?;
        let file_len = file.metadata().await?.len();
        if file_len < crate::storage::footer::FOOTER_SIZE {
            return Err(DBError::Corrupted(format!(
                "manifest SSTable is shorter than its footer: {}",
                table.path
            )));
        }

        let footer =
            crate::storage::sstable_codec::SSTableCodec::deserialize_footer(&mut file).await?;
        if footer.data_block_start != 0
            || footer.data_block_end != footer.index_block_start
            || footer.index_block_start > footer.index_block_end
            || footer.index_block_end != footer.bloom_block_start
            || footer.bloom_block_start > footer.bloom_block_end
            || footer
                .bloom_block_end
                .checked_add(crate::storage::footer::FOOTER_SIZE)
                != Some(file_len)
        {
            return Err(DBError::Corrupted(format!(
                "invalid SSTable section offsets: {}",
                table.path
            )));
        }

        let preflight_bytes = std::fs::read(&table.path)?;
        crate::storage::sstable_preflight::validate(&preflight_bytes, &footer)?;

        let mut checksum_file = std::fs::File::open(&table.path)?;
        let checked_index =
            crate::storage::footer::read_sstable_sparse_index(&mut checksum_file, &footer)?;
        crate::storage::footer::read_sstable_bloom(&mut checksum_file, &footer)?;

        file.seek(std::io::SeekFrom::Start(0)).await?;
        let mut reader = BufReader::new(file);
        let (decoded_footer, index, _) =
            crate::storage::sstable_codec::SSTableCodec::deserialize_sections(&mut reader).await?;
        let index_records = index
            .iter()
            .try_fold(0usize, |count, entry| {
                count.checked_add(entry.record_count as usize)
            })
            .ok_or_else(|| DBError::Corrupted("SSTable record count overflow".into()))?;
        if index.is_empty()
            || checked_index.len() != index.len()
            || index_records != table.record_count
            || index
                .first()
                .is_none_or(|entry| entry.first_key != table.smallest_key)
            || index
                .last()
                .is_none_or(|entry| entry.last_key != table.largest_key)
        {
            return Err(DBError::Corrupted(format!(
                "SSTable index does not match manifest metadata: {}",
                table.path
            )));
        }
        let blocks = crate::storage::sstable_codec::SSTableCodec::get_all_blocks(
            &mut reader,
            &decoded_footer,
            &index,
        )
        .await?;
        let mut actual_count = 0usize;
        for (entry, block) in index.iter().zip(blocks) {
            let records = block.data.ok_or_else(|| {
                DBError::Corrupted(format!("SSTable block has no records: {}", table.path))
            })?;
            if records.is_empty()
                || records.len() != entry.record_count as usize
                || records
                    .first()
                    .is_none_or(|record| record.key != entry.first_key)
                || records
                    .last()
                    .is_none_or(|record| record.key != entry.last_key)
                || block.first_key != entry.first_key
                || block.last_key != entry.last_key
            {
                return Err(DBError::Corrupted(format!(
                    "SSTable block does not match sparse index: {}",
                    table.path
                )));
            }
            actual_count = actual_count
                .checked_add(records.len())
                .ok_or_else(|| DBError::Corrupted("SSTable record count overflow".into()))?;
        }
        if actual_count != table.record_count {
            return Err(DBError::Corrupted(format!(
                "SSTable record count does not match manifest: {}",
                table.path
            )));
        }
        Ok(())
    }

    /// Blocking convenience wrapper for sync call sites with default config.
    pub fn open_blocking(base_dir: impl AsRef<Path>) -> Result<Self, DBError> {
        let runtime = tokio::runtime::Runtime::new()
            .map_err(|e| DBError::StorageError(format!("failed to create tokio runtime: {e}")))?;

        runtime.block_on(Self::open_with_defaults(base_dir))
    }

    fn build_recovered_memtable(
        records: Vec<WALRecord>,
    ) -> (SkipMap<(Vec<u8>, u64), MemtableRecord>, u64, usize) {
        let recovered = SkipMap::new();
        let mut max_lsn = 0u64;
        let mut total_size = 0usize;

        for record in records {
            let record_type = match record.record_type {
                1 => RecordType::Put,
                2 => RecordType::Delete,
                _ => continue,
            };

            max_lsn = max_lsn.max(record.lsn);

            let key = record.key;
            let value = if record_type == RecordType::Delete {
                Vec::new()
            } else {
                record.value
            };

            total_size += key.len() + value.len();
            recovered.insert(
                (key.clone(), record.lsn),
                MemtableRecord::new(value, record_type, record.lsn),
            );
        }

        (recovered, max_lsn, total_size)
    }

    pub fn wal_manager(&self) -> Arc<WALManager> {
        Arc::clone(&self.wal_manager)
    }

    async fn maybe_flush_and_compact(&mut self) -> Result<(), DBError> {
        log::info!(
            "Checking if flush is needed. Current memtable size: {} bytes",
            self.write_component.memtable_size_bytes()
        );
        if self.write_component.memtable_size_bytes() < self.config.memtable_size_threshold as usize
        {
            return Ok(());
        }

        let flush_result = self.write_component.flush_active_memtable().await?;
        let active_memtable = self.write_component.active_memtable_handle();

        log::debug!(
            "Flushed memtable to SSTable. Flushed size: {} bytes, SSTable path: {}",
            flush_result.data.len(),
            flush_result.sstable_path
        );
        self.read_manager.set_memtable(active_memtable);
        trigger_l0_compaction_if_needed(&self.manifest, &self.config, &self.compaction_sender)
            .await;

        Ok(())
    }

    async fn maintain_after_commit(&mut self) {
        if let Err(error) = self.maybe_flush_and_compact().await {
            log::error!("Post-commit flush or compaction maintenance failed: {error}");
        }
    }
}

async fn validate_manifest_tables(
    snapshot: &crate::storage::manifest_codec::ManifestSnapshot,
) -> Result<(), DBError> {
    for table in snapshot.levels.values().flatten() {
        KV2::validate_manifest_sstable(table).await?;
    }
    Ok(())
}

async fn trigger_l0_compaction_if_needed(
    manifest: &ManifestManager,
    config: &StorageConfig,
    sender: &Sender<CompactionTrigger>,
) {
    let snapshot = manifest.snapshot().await;
    if snapshot.levels.get(&0).map_or(0, |files| files.len()) >= config.max_level0_files {
        let _ = sender.send(CompactionTrigger::CompactLevel { level: 0 }).await;
    }
}

fn unwrap_get_record(record: Option<MemtableRecord>) -> Option<Cow<'static, Vec<u8>>> {
    match record {
        Some(rec) if rec.record_type != RecordType::Delete => Some(Cow::Owned(rec.value)),
        _ => None,
    }
}

fn spawn_compaction_worker(
    mut receiver: Receiver<CompactionTrigger>,
    manifest: Arc<ManifestManager>,
    config: Arc<StorageConfig>,
    cancel: tokio_util::sync::CancellationToken,
    worker_stop: tokio_util::sync::CancellationToken,
    root_lock: Option<Arc<RootLock>>,
    label: &'static str,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let _root_lock = root_lock;
        loop {
            tokio::select! {
                Some(CompactionTrigger::CompactLevel { level }) = receiver.recv() => {
                    log::info!("{label} received compaction trigger for level {level}");
                    if let Err(error) = compact_levels(
                        Arc::clone(&manifest),
                        level,
                        Arc::clone(&config),
                        cancel.child_token(),
                    )
                    .await
                    {
                        log::error!("{label} compaction failed for level {level}: {error}");
                    } else {
                        log::info!("{label} compaction completed for level {level}");
                    }
                }
                _ = worker_stop.cancelled() => {
                    log::info!("{label} compaction worker received shutdown signal");
                    receiver.close();
                    while let Some(CompactionTrigger::CompactLevel { level }) = receiver.recv().await {
                        if let Err(error) = compact_levels(
                            Arc::clone(&manifest),
                            level,
                            Arc::clone(&config),
                            cancel.child_token(),
                        )
                        .await
                        {
                            log::error!("{label} compaction failed for level {level}: {error}");
                        }
                    }
                    break;
                }
                else => break,
            }
        }
    })
}

impl Drop for KV2 {
    fn drop(&mut self) {
        self.compaction_cancel.cancel();
        self.worker_stop.cancel();
    }
}

impl AsyncKVEngine for KV2 {
    async fn get(&self, key: &[u8]) -> Result<Option<Cow<'_, Vec<u8>>>, DBError> {
        let sequence_number = self.write_component.current_sequence_number();
        Ok(unwrap_get_record(
            self.read_manager.get(key.to_vec(), sequence_number).await?,
        ))
    }

    async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), DBError> {
        self.write_component.put(key, value).await?;
        self.maintain_after_commit().await;

        Ok(())
    }

    async fn delete(&mut self, key: Vec<u8>) -> Result<(), DBError> {
        self.write_component.delete(key).await?;
        self.maintain_after_commit().await;

        Ok(())
    }

    async fn write_batch(&mut self, operations: Vec<BatchOperation>) -> Result<(), DBError> {
        if operations.is_empty() {
            return Ok(());
        }
        self.write_component.write_batch(operations).await?;
        self.maintain_after_commit().await;
        Ok(())
    }

    async fn await_pending_writes(&self) -> Result<(), DBError> {
        self.write_component.await_pending_writes().await;
        Ok(())
    }

    async fn scan(
        &self,
        range: impl RangeBounds<Vec<u8>> + Send,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        let sequence_number = self.write_component.current_sequence_number();
        self.read_manager.scan_range(range, sequence_number).await
    }
}

#[cfg(test)]
mod tests {
    use super::KV2;
    use crate::api::api::AsyncKVEngine;
    use crate::storage::record::{MemtableRecord, RecordType};
    use crate::{BatchOperation, Bm25Config, DocumentId, FtsIndex, FtsQuery, StorageConfig};
    use crossbeam_skiplist::SkipMap;
    use std::sync::Arc;

    async fn wal_files(directory: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut entries = tokio::fs::read_dir(directory).await.unwrap();
        let mut files = Vec::new();
        while let Some(entry) = entries.next_entry().await.unwrap() {
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.ends_with(".log"))
            {
                files.push(entry.path());
            }
        }
        files.sort();
        files
    }

    async fn open_temp_kv2() -> (tempfile::TempDir, KV2) {
        let dir = tempfile::tempdir().unwrap();
        let engine = KV2::open_with_defaults(dir.path()).await.unwrap();
        (dir, engine)
    }

    async fn wal_total_bytes(paths: &[std::path::PathBuf]) -> u64 {
        let mut total = 0;
        for path in paths {
            total += tokio::fs::metadata(path).await.unwrap().len();
        }
        total
    }

    async fn assert_all_wal_segments_at_least(wal_dir: &std::path::Path, min_id: u64) {
        assert!(wal_files(wal_dir).await.iter().all(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_suffix(".log"))
                .and_then(|id| id.parse::<u64>().ok())
                .is_none_or(|id| id >= min_id)
        }));
    }

    async fn put_and_flush(engine: &mut KV2, key: &[u8], value: &[u8]) {
        engine.put(key.to_vec(), value.to_vec()).await.unwrap();
        engine
            .write_component
            .flush_active_memtable()
            .await
            .unwrap();
    }

    fn partial_memtable(key: &[u8], value: &[u8], lsn: u64) -> Arc<SkipMap<(Vec<u8>, u64), MemtableRecord>> {
        let partial = SkipMap::new();
        partial.insert(
            (key.to_vec(), lsn),
            MemtableRecord::new(value.to_vec(), RecordType::Put, lsn),
        );
        Arc::new(partial)
    }

    async fn assert_get(engine: &KV2, key: &[u8], expected: &[u8]) {
        assert_eq!(engine.get(key).await.unwrap().unwrap().as_ref(), expected);
    }

    #[tokio::test]
    async fn open_initializes_storage_directories() {
        let (_dir, kv2) = open_temp_kv2().await;
        assert!(kv2.wal_dir.exists());
        assert!(kv2.sstable_dir.join("level-0").exists());
        assert!(kv2.manifest_path.exists());
    }

    #[tokio::test]
    async fn shutdown_joins_idle_compaction_worker_before_reopen() {
        let dir = tempfile::tempdir().unwrap();
        for _ in 0..3 {
            let mut engine = KV2::open_with_defaults(dir.path()).await.unwrap();
            assert!(!engine.compaction_worker.as_ref().unwrap().is_finished());
            engine.shutdown().await.unwrap();
            assert!(engine.compaction_worker.is_none());
        }
        let mut reopened = KV2::open_with_defaults(dir.path()).await.unwrap();
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn kvengine_put_get_delete_roundtrip() {
        let (_dir, mut kv2) = open_temp_kv2().await;
        kv2.put(b"k1".to_vec(), b"v1".to_vec()).await.unwrap();
        assert_get(&kv2, b"k1", b"v1").await;
        kv2.delete(b"k1".to_vec()).await.unwrap();
        assert!(kv2.get(b"k1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn open_recovers_written_value_from_wal_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut kv2 = KV2::open_with_defaults(dir.path()).await.unwrap();
            kv2.put(b"recovery-key".to_vec(), b"recovery-value".to_vec())
                .await
                .unwrap();
            kv2.shutdown().await.unwrap();
        }
        let reopened = KV2::open_with_defaults(dir.path()).await.unwrap();
        assert_get(&reopened, b"recovery-key", b"recovery-value").await;
    }

    #[tokio::test]
    async fn repeated_trusted_checkpoints_reclaim_prefix_and_restore_sstable_state() {
        let directory = tempfile::tempdir().unwrap();
        let mut engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        engine
            .put(b"keep".to_vec(), b"value".to_vec())
            .await
            .unwrap();
        engine.wal_manager.rotate_wal_file().await.unwrap();
        engine.wal_manager.rotate_wal_file().await.unwrap();
        let before = wal_files(&engine.wal_dir).await;
        let before_bytes = wal_total_bytes(&before).await;
        assert_eq!(before.len(), 3);
        engine
            .write_component
            .flush_active_memtable()
            .await
            .unwrap();
        let after_first = wal_files(&engine.wal_dir).await;
        assert!(after_first.len() < before.len());
        assert!(wal_total_bytes(&after_first).await < before_bytes);

        for (key, value) in [(b"replace".as_slice(), b"old".as_slice()), (b"delete", b"gone")] {
            put_and_flush(&mut engine, key, value).await;
        }
        let retained = wal_files(&engine.wal_dir).await;
        assert_eq!(retained.len(), 1);
        assert_eq!(
            tokio::fs::metadata(&retained[0]).await.unwrap().len(),
            crate::storage::constant::WAL_HEADER_SIZE as u64
        );
        assert_eq!(
            engine
                .manifest
                .snapshot()
                .await
                .recovery_checkpoint
                .unwrap()
                .replay_start_segment,
            5
        );

        engine
            .put(b"replace".to_vec(), b"new".to_vec())
            .await
            .unwrap();
        engine.delete(b"delete".to_vec()).await.unwrap();
        engine
            .write_component
            .flush_active_memtable()
            .await
            .unwrap();
        assert_eq!(wal_files(&engine.wal_dir).await.len(), 1);
        drop(engine);

        let mut engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        assert_eq!(engine.write_component.current_sequence_number(), 5);
        assert_get(&engine, b"keep", b"value").await;
        assert_get(&engine, b"replace", b"new").await;
        assert!(engine.get(b"delete").await.unwrap().is_none());
        engine
            .write_batch(vec![
                BatchOperation::Put {
                    key: b"after-reopen".to_vec(),
                    value: b"next".to_vec(),
                },
                BatchOperation::Put {
                    key: b"batch-second".to_vec(),
                    value: b"second".to_vec(),
                },
            ])
            .await
            .unwrap();
        assert_eq!(engine.write_component.current_sequence_number(), 7);
        engine
            .write_component
            .flush_active_memtable()
            .await
            .unwrap();
        drop(engine);

        let engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        assert_eq!(engine.write_component.current_sequence_number(), 7);
        assert_get(&engine, b"after-reopen", b"next").await;
        assert_get(&engine, b"batch-second", b"second").await;
        assert_eq!(wal_files(&directory.path().join("wal")).await.len(), 1);
    }

    #[tokio::test]
    async fn checkpoint_reopen_retries_stale_prefix_cleanup_and_ignores_covered_corruption() {
        let directory = tempfile::tempdir().unwrap();
        let mut engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        for sequence in 1..=2 {
            put_and_flush(&mut engine, &[b'k', sequence], &[b'v', sequence]).await;
        }
        let checkpoint = engine
            .manifest
            .snapshot()
            .await
            .recovery_checkpoint
            .unwrap();
        assert_eq!(checkpoint.replay_start_segment, 2);
        let old_file = engine.wal_dir.join("00000000000000000000.log");
        let blocked_file = engine.wal_dir.join("00000000000000000001.log");
        tokio::fs::write(&old_file, b"covered corrupt WAL")
            .await
            .unwrap();
        tokio::fs::create_dir(&blocked_file).await.unwrap();
        drop(engine);

        let engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        assert_get(&engine, &[b'k', 1], &[b'v', 1]).await;
        assert!(!old_file.exists());
        assert!(blocked_file.is_dir());
        drop(engine);

        tokio::fs::remove_dir(&blocked_file).await.unwrap();
        let engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        assert_all_wal_segments_at_least(&engine.wal_dir, checkpoint.replay_start_segment).await;
    }

    #[tokio::test]
    async fn partial_flush_and_untracked_append_preserve_post_checkpoint_wal() {
        let (_dir, mut engine) = open_temp_kv2().await;
        put_and_flush(&mut engine, b"base", b"value").await;
        let checkpoint = engine
            .manifest
            .snapshot()
            .await
            .recovery_checkpoint
            .unwrap();
        assert_eq!(checkpoint.replay_start_segment, 1);

        engine
            .wal_manager
            .write_log(
                &b"untracked".to_vec(),
                &b"raw".to_vec(),
                100,
                RecordType::Put,
            )
            .await
            .unwrap();
        engine
            .put(b"engine".to_vec(), b"tracked".to_vec())
            .await
            .unwrap();
        engine
            .write_component
            .flush(partial_memtable(b"provided", b"partial", 101))
            .await
            .unwrap();

        assert!(engine.wal_dir.join("00000000000000000001.log").exists());
        assert_eq!(
            engine
                .manifest
                .snapshot()
                .await
                .recovery_checkpoint
                .unwrap(),
            checkpoint
        );
    }

    #[tokio::test]
    async fn public_partial_flush_does_not_authorize_wal_reclamation() {
        let (_dir, mut engine) = open_temp_kv2().await;
        engine
            .put(b"engine".to_vec(), b"tracked".to_vec())
            .await
            .unwrap();
        engine
            .write_component
            .flush(partial_memtable(b"provided", b"partial", 100))
            .await
            .unwrap();
        assert!(engine.wal_dir.join("00000000000000000000.log").exists());
        assert!(
            engine
                .manifest
                .snapshot()
                .await
                .recovery_checkpoint
                .is_none()
        );

        engine
            .write_component
            .flush_active_memtable()
            .await
            .unwrap();
        assert_eq!(wal_files(&engine.wal_dir).await.len(), 1);
        assert!(!engine.wal_dir.join("00000000000000000000.log").exists());
    }

    #[tokio::test]
    async fn cancellation_after_checkpoint_publication_leaves_reopenable_cleanup() {
        let directory = tempfile::tempdir().unwrap();
        let mut engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        put_and_flush(&mut engine, b"durable", b"value").await;
        let checkpoint = engine
            .manifest
            .snapshot()
            .await
            .recovery_checkpoint
            .unwrap();
        let covered = engine
            .wal_dir
            .join(format!("{:020}.log", checkpoint.replay_start_segment - 1));
        tokio::fs::write(&covered, b"leftover covered segment")
            .await
            .unwrap();

        let wal_manager = Arc::clone(&engine.wal_manager);
        let mut cleanup = Box::pin(wal_manager.reclaim_checkpointed_segments(checkpoint));
        let mut cleanup_was_pending = false;
        let mut cleanup_completed = false;
        for _ in 0..3 {
            let result = std::future::poll_fn(|context| {
                match std::future::Future::poll(cleanup.as_mut(), context) {
                    std::task::Poll::Pending => std::task::Poll::Ready(None),
                    std::task::Poll::Ready(result) => std::task::Poll::Ready(Some(result)),
                }
            })
            .await;
            if let Some(result) = result {
                result.unwrap();
                cleanup_completed = true;
                break;
            }
            cleanup_was_pending = true;
        }
        assert!(cleanup_was_pending && !cleanup_completed);
        drop(cleanup);
        drop(engine);

        let engine = KV2::open_with_defaults(directory.path()).await.unwrap();
        assert_get(&engine, b"durable", b"value").await;
        let checkpoint = engine
            .manifest
            .snapshot()
            .await
            .recovery_checkpoint
            .unwrap();
        assert!(!covered.exists());
        assert_all_wal_segments_at_least(&engine.wal_dir, checkpoint.replay_start_segment).await;
    }

    #[tokio::test]
    async fn reclaimed_wal_reopens_fts_values_and_bm25_from_sstables() {
        let directory = tempfile::tempdir().unwrap();
        let config = StorageConfig {
            memtable_size_threshold: usize::MAX as u64,
            ..StorageConfig::default()
        };
        let engine = KV2::open(directory.path(), config.clone()).await.unwrap();
        let mut index = FtsIndex::open(engine).await.unwrap();
        index
            .put_document(DocumentId::new("alpha").unwrap(), b"rare common".to_vec())
            .await
            .unwrap();
        index
            .put_document(
                DocumentId::new("beta").unwrap(),
                b"rare rare common".to_vec(),
            )
            .await
            .unwrap();
        index
            .put_document(DocumentId::new("alpha").unwrap(), b"fresh rare".to_vec())
            .await
            .unwrap();
        index
            .delete_document(&DocumentId::new("beta").unwrap())
            .await
            .unwrap();
        let mut engine = index.into_inner();
        engine
            .write_component
            .flush_active_memtable()
            .await
            .unwrap();
        assert_eq!(wal_files(&engine.wal_dir).await.len(), 1);
        drop(engine);

        let engine = KV2::open(directory.path(), config).await.unwrap();
        let index = FtsIndex::open(engine).await.unwrap();
        assert_eq!(
            index
                .get_document(&DocumentId::new("alpha").unwrap())
                .await
                .unwrap()
                .unwrap(),
            b"fresh rare"
        );
        assert!(
            index
                .get_document(&DocumentId::new("beta").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        let ranked = index
            .search_ranked(FtsQuery::Or(vec!["rare".into()]), 10, Bm25Config::default())
            .await
            .unwrap();
        assert_eq!(ranked.len(), 1);
        assert_eq!(ranked[0].id.as_str(), "alpha");
        assert!(ranked[0].score.is_finite());
    }

    #[tokio::test]
    async fn reopen_uses_checkpoint_for_disk_values_tombstones_and_sequence() {
        let temp_dir = tempfile::tempdir().unwrap();
        {
            let mut database = KV2::open_with_defaults(temp_dir.path()).await.unwrap();
            database
                .put(b"kept".to_vec(), b"value".to_vec())
                .await
                .unwrap();
            database
                .put(b"gone".to_vec(), b"old".to_vec())
                .await
                .unwrap();
            database.delete(b"gone".to_vec()).await.unwrap();
            database
                .write_component
                .flush_active_memtable()
                .await
                .unwrap();
            assert_eq!(
                database
                    .manifest
                    .snapshot()
                    .await
                    .recovery_checkpoint
                    .unwrap()
                    .committed_sequence,
                3
            );
        }
        let mut database = KV2::open_with_defaults(temp_dir.path()).await.unwrap();
        assert_eq!(database.write_component.current_sequence_number(), 3);
        assert_get(&database, b"kept", b"value").await;
        assert!(database.get(b"gone").await.unwrap().is_none());
        database
            .put(b"next".to_vec(), b"write".to_vec())
            .await
            .unwrap();
        assert_eq!(database.write_component.current_sequence_number(), 4);
        let checkpoint = database
            .manifest
            .snapshot()
            .await
            .recovery_checkpoint
            .unwrap();
        let recovered = database.wal_manager.recover_records().await.unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].lsn, 4);
        assert!(
            checkpoint.next_physical_lsn
                < database.wal_manager.recovery_position().await.unwrap().1
        );
    }

    #[tokio::test]
    async fn open_fails_closed_when_checkpoint_sstable_is_missing() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut database = KV2::open_with_defaults(temp_dir.path()).await.unwrap();
        put_and_flush(&mut database, b"key", b"value").await;
        let path = database.manifest.snapshot().await.levels[&0][0]
            .path
            .clone();
        drop(database);
        tokio::fs::remove_file(path).await.unwrap();
        assert!(KV2::open_with_defaults(temp_dir.path()).await.is_err());
    }

    #[tokio::test]
    async fn invalid_checkpoint_sstable_preserves_restored_covered_wal() {
        let directory = tempfile::tempdir().unwrap();
        let mut database = KV2::open_with_defaults(directory.path()).await.unwrap();
        database
            .put(b"checkpoint-key".to_vec(), b"checkpoint-value".to_vec())
            .await
            .unwrap();
        let covered_wal = wal_files(&database.wal_dir).await[0].clone();
        let covered_bytes = tokio::fs::read(&covered_wal).await.unwrap();
        database.wal_manager.rotate_wal_file().await.unwrap();
        database.wal_manager.rotate_wal_file().await.unwrap();
        database
            .write_component
            .flush_active_memtable()
            .await
            .unwrap();
        let table_path = database.manifest.snapshot().await.levels[&0][0]
            .path
            .clone();
        drop(database);

        tokio::fs::write(&covered_wal, &covered_bytes)
            .await
            .unwrap();
        tokio::fs::write(&table_path, []).await.unwrap();

        assert!(KV2::open_with_defaults(directory.path()).await.is_err());
        assert_eq!(tokio::fs::read(covered_wal).await.unwrap(), covered_bytes);
    }

    #[tokio::test]
    async fn valid_checkpoint_sstable_still_reopens() {
        let directory = tempfile::tempdir().unwrap();
        let mut database = KV2::open_with_defaults(directory.path()).await.unwrap();
        put_and_flush(&mut database, b"checkpoint-key", b"checkpoint-value").await;
        drop(database);

        let reopened = KV2::open_with_defaults(directory.path()).await.unwrap();
        assert_get(&reopened, b"checkpoint-key", b"checkpoint-value").await;
    }

    #[tokio::test]
    async fn open_fails_closed_when_checkpoint_wal_segment_is_missing() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut database = KV2::open_with_defaults(temp_dir.path()).await.unwrap();
        put_and_flush(&mut database, b"key", b"value").await;
        let checkpoint = database
            .manifest
            .snapshot()
            .await
            .recovery_checkpoint
            .unwrap();
        drop(database);
        tokio::fs::remove_file(
            temp_dir
                .path()
                .join(format!("wal/{:020}.log", checkpoint.replay_start_segment)),
        )
        .await
        .unwrap();
        assert!(KV2::open_with_defaults(temp_dir.path()).await.is_err());
    }

    #[tokio::test]
    async fn open_with_custom_config() {
        let dir = tempfile::tempdir().unwrap();
        let custom_config = StorageConfig::builder()
            .memtable_size_threshold(8 * 1024 * 1024)
            .max_level0_files(4)
            .build()
            .unwrap();
        let kv2 = KV2::open(dir.path(), custom_config).await.unwrap();
        assert_eq!(kv2.config.memtable_size_threshold, 8 * 1024 * 1024);
        assert_eq!(kv2.config.max_level0_files, 4);
        assert_eq!(kv2.config.sstable_block_size, 4096);
    }

    #[tokio::test]
    async fn scan_returns_all_keys_in_range() {
        let (_dir, mut kv2) = open_temp_kv2().await;
        for (k, v) in [
            (b"alpha".as_slice(), b"value_a".as_slice()),
            (b"beta", b"value_b"),
            (b"gamma", b"value_c"),
        ] {
            kv2.put(k.to_vec(), v.to_vec()).await.unwrap();
        }
        let results = kv2.scan(..).await.unwrap();
        assert_eq!(
            results.iter().map(|(k, _)| k.as_slice()).collect::<Vec<_>>(),
            vec![b"alpha".as_slice(), b"beta", b"gamma"]
        );
        let results = kv2
            .scan(b"beta".to_vec()..=b"gamma".to_vec())
            .await
            .unwrap();
        assert_eq!(
            results.iter().map(|(k, _)| k.as_slice()).collect::<Vec<_>>(),
            vec![b"beta".as_slice(), b"gamma"]
        );
        assert!(kv2.scan(b"x".to_vec()..b"z".to_vec()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn scan_filters_tombstones_and_returns_newest_version() {
        let (_dir, mut kv2) = open_temp_kv2().await;
        kv2.put(b"keep".to_vec(), b"value".to_vec()).await.unwrap();
        kv2.put(b"remove".to_vec(), b"temp".to_vec()).await.unwrap();
        kv2.delete(b"remove".to_vec()).await.unwrap();
        let results = kv2.scan(..).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, b"keep");

        let (_dir, mut kv2) = open_temp_kv2().await;
        kv2.put(b"key".to_vec(), b"old_value".to_vec())
            .await
            .unwrap();
        kv2.put(b"key".to_vec(), b"new_value".to_vec())
            .await
            .unwrap();
        let results = kv2.scan(..).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1, b"new_value");
    }

    #[tokio::test]
    async fn scans_on_shared_memtable_observe_complete_batch_generations() {
        use tokio::sync::Barrier;

        let (_dir, kv2) = open_temp_kv2().await;
        let keys = 32;
        let operations = move |generation: usize| {
            (0..keys)
                .map(|index| BatchOperation::Put {
                    key: format!("key-{index:02}").into_bytes(),
                    value: generation.to_string().into_bytes(),
                })
                .collect::<Vec<_>>()
        };
        kv2.write_component
            .write_batch(operations(0))
            .await
            .unwrap();

        let writer = kv2.write_component.clone();
        let barrier = Arc::new(Barrier::new(2));
        let writer_barrier = Arc::clone(&barrier);
        let writer_task = tokio::spawn(async move {
            let mut sequences = Vec::new();
            for generation in 1..=16 {
                writer_barrier.wait().await;
                writer.write_batch(operations(generation)).await.unwrap();
                sequences.push(writer.current_sequence_number());
                writer_barrier.wait().await;
            }
            sequences
        });

        for _ in 1..=16 {
            let watermark = kv2.write_component.current_sequence_number();
            barrier.wait().await;
            barrier.wait().await;
            let scanned = kv2.read_manager.scan_range(.., watermark).await.unwrap();
            assert_eq!(scanned.len(), keys);
            let expected_generation = (watermark / keys as u64) - 1;
            assert!(
                scanned
                    .iter()
                    .all(|(_, value)| { value == expected_generation.to_string().as_bytes() })
            );
        }

        let sequences = writer_task.await.unwrap();
        assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(sequences.last().copied(), Some((keys * 17) as u64));
    }
}

// ============================================================================
// RaftKV2 — Raft-backed KV engine
// ============================================================================

/// Raft-backed KV engine.
///
/// Behaviour summary:
///
/// | Operation | Leader | Follower |
/// |-----------|--------|----------|
/// | `put`     | Propose to Raft -> apply on commit | Reject / redirect |
/// | `delete`  | Propose to Raft -> apply on commit | Reject / redirect |
/// | `get`     | Local read (state machine) | Local read (may lag slightly) |
/// | `scan`    | Local read | Local read (may lag slightly) |
pub struct RaftKV2 {
    config: Arc<StorageConfig>,
    _manifest: Arc<ManifestManager>,
    read_manager: ReadManager,
    compaction_sender: Sender<CompactionTrigger>,
    /// Shared sequence number — updated by both the leader propose path and
    /// the state machine apply path.
    sequence_number: Arc<AtomicU64>,
    raft_layer: RaftConsensusLayer,
    /// Shared handle to the write pipeline — same instance as in the state machine.
    write_handle: Arc<RwLock<WriteComponent>>,
    compaction_cancel: tokio_util::sync::CancellationToken,
    worker_stop: tokio_util::sync::CancellationToken,
    compaction_worker: Option<tokio::task::JoinHandle<()>>,
}

impl RaftKV2 {
    /// Open or create a Raft-backed KV store.
    pub async fn open(
        base_dir: impl AsRef<Path>,
        config: StorageConfig,
        raft_config: RaftNodeConfig,
    ) -> Result<Self, DBError> {
        let base_dir = base_dir.as_ref().to_path_buf();
        ensure_not_experimental_storage(&base_dir)?;
        let sstable_dir = base_dir.join("sstable");
        let level0_dir = sstable_dir.join("level-0");
        let manifest_path = base_dir.join("MANIFEST");

        tokio::fs::create_dir_all(&level0_dir).await?;

        let config = Arc::new(config);

        // --- Manifest ---
        let manifest = Arc::new(ManifestManager::load_or_create(manifest_path).await?);

        // --- Write component (no WAL needed; Raft log is the WAL) ---
        let wal_dir = base_dir.join("raft-wal");
        tokio::fs::create_dir_all(&wal_dir).await?;
        let dummy_wal = Arc::new(WALManager::new(wal_dir, config.wal_segment_size).await?);

        let write_component = WriteComponent::new(
            sstable_dir,
            dummy_wal,
            Arc::clone(&manifest),
            0,
            Arc::clone(&config),
        );
        let write_handle: Arc<RwLock<WriteComponent>> = Arc::new(RwLock::new(write_component));

        // --- Raft consensus layer (owns LogStore + KVStateMachine) ---
        let raft_layer = RaftConsensusLayer::start(raft_config, Arc::clone(&write_handle)).await?;

        // --- Read manager ---
        let active_memtable = write_handle.read().await.active_memtable_handle();
        let read_manager = ReadManager::new(active_memtable, Arc::clone(&manifest));

        // --- Compaction worker ---
        let (compaction_sender, compaction_receiver) = tokio::sync::mpsc::channel(100);
        let cancel = tokio_util::sync::CancellationToken::new();
        let worker_stop = tokio_util::sync::CancellationToken::new();
        let compaction_worker = spawn_compaction_worker(
            compaction_receiver,
            Arc::clone(&manifest),
            Arc::clone(&config),
            cancel.clone(),
            worker_stop.clone(),
            None,
            "RaftKV2",
        );

        let seq_arc = Arc::new(AtomicU64::new(0));

        log::info!("RaftKV2 opened at {:?}", base_dir);

        Ok(Self {
            config,
            _manifest: manifest,
            read_manager,
            compaction_sender,
            sequence_number: seq_arc,
            raft_layer,
            write_handle,
            compaction_cancel: cancel,
            worker_stop,
            compaction_worker: Some(compaction_worker),
        })
    }

    async fn maybe_flush(&mut self) -> Result<(), DBError> {
        {
            let wc = self.write_handle.read().await;
            if wc.memtable_size_bytes() < self.config.memtable_size_threshold as usize {
                return Ok(());
            }
        }
        let new_memtable = {
            let mut wc = self.write_handle.write().await;
            wc.flush_active_memtable().await?;
            wc.active_memtable_handle()
        };
        self.read_manager.set_memtable(new_memtable);
        trigger_l0_compaction_if_needed(&self._manifest, &self.config, &self.compaction_sender)
            .await;
        Ok(())
    }

    async fn require_leader_read(&self) -> Result<u64, DBError> {
        if !self.raft_layer.is_leader().await {
            return Err(DBError::StorageError(
                "not the leader; redirect reads to leader node".to_string(),
            ));
        }
        Ok(self.sequence_number.load(Ordering::Acquire))
    }

    async fn propose_write(
        &mut self,
        record_type: RecordType,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), DBError> {
        if !self.raft_layer.is_leader().await {
            let leader = self.raft_layer.current_leader().await;
            return Err(DBError::StorageError(format!(
                "not the leader; redirect to leader node {:?}",
                leader
            )));
        }
        let lsn = self.sequence_number.fetch_add(1, Ordering::SeqCst) + 1;
        let cmd = LogCommand::new(record_type, key, value, lsn);
        self.raft_layer.propose(cmd.serialize()).await?;
        self.write_handle
            .write()
            .await
            .apply_replicated_command(cmd)
            .await;
        self.maybe_flush().await
    }

    /// Return a reference to the Raft consensus layer.
    pub fn raft_layer(&self) -> &RaftConsensusLayer {
        &self.raft_layer
    }

    pub async fn shutdown(&mut self) -> Result<(), DBError> {
        self.worker_stop.cancel();
        if let Some(worker) = self.compaction_worker.take() {
            worker
                .await
                .map_err(|error| DBError::StorageError(error.to_string()))?;
        }
        self.raft_layer.shutdown().await;
        Ok(())
    }
}

impl Drop for RaftKV2 {
    fn drop(&mut self) {
        self.compaction_cancel.cancel();
        self.worker_stop.cancel();
    }
}

impl AsyncKVEngine for RaftKV2 {
    async fn get(&self, key: &[u8]) -> Result<Option<Cow<'_, Vec<u8>>>, DBError> {
        let seq = self.require_leader_read().await?;
        Ok(unwrap_get_record(
            self.read_manager.get(key.to_vec(), seq).await?,
        ))
    }

    async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), DBError> {
        self.propose_write(RecordType::Put, key, value).await
    }

    async fn delete(&mut self, key: Vec<u8>) -> Result<(), DBError> {
        self.propose_write(RecordType::Delete, key, Vec::new()).await
    }

    async fn write_batch(&mut self, _operations: Vec<BatchOperation>) -> Result<(), DBError> {
        Err(DBError::StorageError(
            "atomic batches are unsupported by RaftKV2 without multi-command proposals".into(),
        ))
    }

    async fn await_pending_writes(&self) -> Result<(), DBError> {
        Err(DBError::StorageError(
            "pending-write barriers are unsupported by RaftKV2".into(),
        ))
    }

    async fn scan(
        &self,
        range: impl RangeBounds<Vec<u8>> + Send,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        let seq = self.require_leader_read().await?;
        self.read_manager.scan_range(range, seq).await
    }
}

#[cfg(test)]
mod raft_tests {
    use super::*;
    use crate::storage::raft::RaftNodeConfig;

    fn test_config(node_id: u64, dir: &tempfile::TempDir) -> RaftNodeConfig {
        RaftNodeConfig {
            node_id,
            peers: vec![],
            http_bind: "127.0.0.1:0".parse().unwrap(),
            raft_dir: dir.path().join("raft"),
        }
    }

    async fn open_raft_node(config: StorageConfig) -> (tempfile::TempDir, RaftKV2) {
        let dir = tempfile::tempdir().unwrap();
        let node = RaftKV2::open(dir.path(), config, test_config(1, &dir))
            .await
            .unwrap();
        (dir, node)
    }

    async fn init_and_wait_leader(node: &RaftKV2) {
        node.raft_layer().initialize(&[1]).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !node.raft_layer().is_leader().await {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn raft_flush_triggers_single_file_promotion_into_deeper_levels() {
        let config = StorageConfig {
            memtable_size_threshold: 1,
            max_level0_files: 1,
            target_sstable_bytes: 64,
            level_base_bytes: 64,
            level_size_multiplier: 2,
            ..StorageConfig::default()
        };
        let (directory, mut database) = open_raft_node(config).await;
        init_and_wait_leader(&database).await;
        database
            .put(b"promoted".to_vec(), b"durable raft value".to_vec())
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), database.shutdown())
            .await
            .unwrap()
            .unwrap();
        let snapshot = ManifestManager::load_or_create(directory.path().join("MANIFEST"))
            .await
            .unwrap()
            .snapshot()
            .await;
        assert!(!snapshot.levels.contains_key(&0));
        assert!(snapshot.levels.keys().any(|level| *level >= 2));
        let reopened = KV2::open(directory.path(), StorageConfig::default())
            .await
            .unwrap();
        assert_eq!(
            reopened.get(b"promoted").await.unwrap().unwrap().as_ref(),
            b"durable raft value"
        );
    }

    #[tokio::test]
    async fn failed_flush_keeps_raft_writer_and_reader_on_the_same_table() {
        let config = StorageConfig {
            memtable_size_threshold: 1,
            max_level0_files: usize::MAX,
            ..StorageConfig::default()
        };
        let (directory, mut kv) = open_raft_node(config).await;
        let level0 = directory.path().join("sstable/level-0");
        tokio::fs::remove_dir(&level0).await.unwrap();
        tokio::fs::write(&level0, b"obstruction").await.unwrap();
        {
            let writer = kv.write_handle.write().await;
            writer
                .apply_replicated_command(LogCommand::new(
                    RecordType::Put,
                    b"old".to_vec(),
                    b"yes".to_vec(),
                    1,
                ))
                .await;
            writer
                .apply_replicated_command(LogCommand::new(
                    RecordType::Delete,
                    b"gone".to_vec(),
                    Vec::new(),
                    2,
                ))
                .await;
        }
        assert!(kv.maybe_flush().await.is_err());
        assert_eq!(
            kv.read_manager
                .get(b"old".to_vec(), 2)
                .await
                .unwrap()
                .unwrap()
                .value,
            b"yes"
        );
        tokio::fs::remove_file(&level0).await.unwrap();
        kv.write_handle
            .write()
            .await
            .apply_replicated_command(LogCommand::new(
                RecordType::Put,
                b"new".to_vec(),
                b"yes".to_vec(),
                3,
            ))
            .await;
        kv.maybe_flush().await.unwrap();
        for key in [b"old", b"new"] {
            assert_eq!(
                kv.read_manager
                    .get(key.to_vec(), 3)
                    .await
                    .unwrap()
                    .unwrap()
                    .value,
                b"yes"
            );
        }
        assert!(
            kv.read_manager
                .get(b"gone".to_vec(), 3)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(kv.write_handle.read().await.memtable_size_bytes(), 0);
        kv.raft_layer.shutdown().await;
    }

    #[tokio::test]
    async fn open_creates_directories() {
        let (dir, kv) = open_raft_node(StorageConfig::default()).await;
        assert!(dir.path().join("sstable/level-0").exists());
        assert!(dir.path().join("MANIFEST").exists());
        kv.raft_layer.shutdown().await;
    }

    #[tokio::test]
    async fn leader_reads_empty_store_and_non_leader_rejects_writes() {
        let (_dir, kv) = open_raft_node(StorageConfig::default()).await;
        init_and_wait_leader(&kv).await;
        assert!(kv.get(b"nonexistent").await.unwrap().is_none());
        assert!(kv.scan(..).await.unwrap().is_empty());
        kv.raft_layer.shutdown().await;

        let (_dir, mut kv) = open_raft_node(StorageConfig::default()).await;
        for result in [
            kv.put(b"k".to_vec(), b"v".to_vec()).await,
            kv.delete(b"k".to_vec()).await,
        ] {
            assert!(result.unwrap_err().to_string().contains("not the leader"));
        }
        kv.raft_layer.shutdown().await;
    }
}
