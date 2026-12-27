use crossbeam_skiplist::SkipMap;
use std::sync::Arc;

use crate::error::DBError;
use crate::storage::{
    manifest_codec::{ManifestManager, ManifestSnapshot, SSTableMeta},
    record::{MemtableRecord, RecordType},
    sstable_codec::SSTableCodec,
};
use std::collections::HashMap;
use std::ops::RangeBounds;

pub struct ReadManager {
    memtable: Arc<SkipMap<(Vec<u8>, u64), MemtableRecord>>,
    manifest: Arc<ManifestManager>,
}

impl ReadManager {
    pub fn new(
        memtable: Arc<SkipMap<(Vec<u8>, u64), MemtableRecord>>,
        manifest_manager: Arc<ManifestManager>,
    ) -> Self {
        Self {
            memtable,
            manifest: manifest_manager,
        }
    }

    pub fn set_memtable(&mut self, memtable: Arc<SkipMap<(Vec<u8>, u64), MemtableRecord>>) {
        self.memtable = memtable;
    }

    /// Scan all keys in the given range, merging memtable + SSTable sources.
    ///
    /// Returns sorted unique key-value pairs, newest version per key wins,
    /// tombstones are filtered out.
    pub async fn scan_range(
        &self,
        range: impl RangeBounds<Vec<u8>>,
        sequence_number: u64,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        Ok(self
            .scan_records_range(range, sequence_number)
            .await?
            .into_iter()
            .map(|(key, record)| (key, record.value))
            .collect())
    }

    pub(crate) async fn scan_records_range(
        &self,
        range: impl RangeBounds<Vec<u8>>,
        sequence_number: u64,
    ) -> Result<Vec<(Vec<u8>, MemtableRecord)>, DBError> {
        let _read_lease = self.manifest.read_lease().await;
        // Collect entries from memtable
        let mut merged: HashMap<Vec<u8>, MemtableRecord> = HashMap::new();

        // 1. Scan memtable
        // SkipMap::range() returns entries in key order. We iterate the range
        // and keep the highest LSN per key.
        for entry in self.memtable.range(collect_range_bounds(&range)) {
            let (key, lsn) = entry.key();
            if *lsn > sequence_number {
                continue;
            }
            merge_candidate(&mut merged, key.clone(), entry.value().clone());
        }

        // 2. Scan SSTable levels
        let manifest_snapshot = self.manifest.snapshot().await;
        self.scan_sstables(&manifest_snapshot, &range, sequence_number, &mut merged)
            .await?;

        // 3. Produce sorted output
        let mut results: Vec<(Vec<u8>, MemtableRecord)> = merged
            .into_iter()
            .filter(|(_, record)| record.record_type != RecordType::Delete)
            .collect();
        results.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(results)
    }

    async fn open_sstable_reader(
        &self,
        path: &str,
    ) -> Result<tokio::io::BufReader<tokio::fs::File>, DBError> {
        let template = self.manifest.get_or_open_file(path).await?;
        let file = template.try_clone().await?;
        Ok(tokio::io::BufReader::new(file))
    }

    async fn scan_sstables(
        &self,
        manifest_snapshot: &ManifestSnapshot,
        range: &impl RangeBounds<Vec<u8>>,
        sequence_number: u64,
        merged: &mut HashMap<Vec<u8>, MemtableRecord>,
    ) -> Result<(), DBError> {
        for (_level, files) in sorted_levels(manifest_snapshot) {
            for sstable in files {
                self.scan_single_sstable(sstable, range, sequence_number, merged)
                    .await?;
            }
        }
        Ok(())
    }

    async fn scan_single_sstable(
        &self,
        sstable: &SSTableMeta,
        range: &impl RangeBounds<Vec<u8>>,
        sequence_number: u64,
        merged: &mut HashMap<Vec<u8>, MemtableRecord>,
    ) -> Result<(), DBError> {
        if !ranges_overlap(range, &sstable.smallest_key, &sstable.largest_key) {
            return Ok(());
        }

        let mut reader = self.open_sstable_reader(&sstable.path).await?;
        let (footer, index, _bloom) = SSTableCodec::deserialize_sections(&mut reader).await?;

        for index_entry in &index {
            if !ranges_overlap(range, &index_entry.first_key, &index_entry.last_key) {
                continue;
            }

            let block =
                SSTableCodec::get_block(&mut reader, &footer, &index, &index_entry.first_key)
                    .await?;

            for record in block.data.into_iter().flatten() {
                if record.lsn > sequence_number || !key_in_range(&record.key, range) {
                    continue;
                }
                let key = record.key.clone();
                merge_candidate(merged, key, record);
            }
        }
        Ok(())
    }

    pub async fn get(
        &self,
        key: Vec<u8>,
        sequence_number: u64,
    ) -> Result<Option<MemtableRecord>, DBError> {
        let _read_lease = self.manifest.read_lease().await;
        let in_mem = self
            .memtable
            .range((key.clone(), 0)..=(key.clone(), sequence_number))
            .next_back()
            .map(|entry| entry.value().clone());

        log::info!(
            "Searching for key {:?} in memtable with sequence number <= {}: Found: {}",
            String::from_utf8_lossy(&key),
            sequence_number,
            in_mem.is_some()
        );
        if in_mem.is_some() {
            return Ok(in_mem);
        }

        let manifest_snapshot = self.manifest.snapshot().await;
        self.get_from_sstable(&manifest_snapshot, &key).await
    }

    async fn get_from_sstable(
        &self,
        manifest_snapshot: &ManifestSnapshot,
        key: &[u8],
    ) -> Result<Option<MemtableRecord>, DBError> {
        let levels = sorted_levels(manifest_snapshot);

        log::info!(
            "Searching for key {:?} in SSTables across levels: {:?}",
            String::from_utf8_lossy(key),
            levels
                .iter()
                .map(|(level, files)| {
                    let file_names: Vec<String> =
                        files.iter().map(|f| f.path.to_string()).collect();
                    format!("Level {}: [{}]", level, file_names.join(", "))
                })
                .collect::<Vec<String>>()
        );

        for (level, files) in levels {
            let found = if level == 0 {
                let mut best: Option<MemtableRecord> = None;
                for sstable in files {
                    if let Some(record) = self.get_from_single_sstable(sstable, key).await? {
                        if best.as_ref().is_none_or(|current| record.lsn > current.lsn) {
                            best = Some(record);
                        }
                    }
                }
                best
            } else {
                let mut found = None;
                for sstable in files.iter().rev() {
                    if let Some(record) = self.get_from_single_sstable(sstable, key).await? {
                        found = Some(record);
                        break;
                    }
                }
                found
            };

            if let Some(record) = found {
                return Ok((record.record_type != RecordType::Delete).then_some(record));
            }
        }

        Ok(None)
    }

    async fn get_from_single_sstable(
        &self,
        sstable: &SSTableMeta,
        key: &[u8],
    ) -> Result<Option<MemtableRecord>, DBError> {
        let mut reader = self.open_sstable_reader(&sstable.path).await?;
        let (footer, index, bloom) = SSTableCodec::deserialize_sections(&mut reader).await?;
        if !bloom.contains(key) {
            return Ok(None);
        }

        log::debug!(
            "Key {:?} passed Bloom filter for SSTable {:?}",
            String::from_utf8_lossy(key),
            sstable.path
        );

        for index_entry in &index {
            if key < index_entry.first_key.as_slice() || key > index_entry.last_key.as_slice() {
                continue;
            }

            let block =
                SSTableCodec::get_block(&mut reader, &footer, &index, &index_entry.first_key)
                    .await?;

            if let Some(record) = block
                .data
                .into_iter()
                .flatten()
                .find(|record| record.key == key)
            {
                return Ok(Some(record));
            }
        }

        Ok(None)
    }
}

fn sorted_levels(snapshot: &ManifestSnapshot) -> Vec<(u32, &[SSTableMeta])> {
    let mut levels: Vec<(u32, &[SSTableMeta])> = snapshot
        .levels
        .iter()
        .map(|(level, files)| (*level, files.as_slice()))
        .collect();
    levels.sort_by_key(|(level, _)| *level);
    levels
}

fn merge_candidate(
    merged: &mut HashMap<Vec<u8>, MemtableRecord>,
    key: Vec<u8>,
    candidate: MemtableRecord,
) {
    if merged
        .get(&key)
        .is_none_or(|current| is_newer_record(&candidate, current))
    {
        merged.insert(key, candidate);
    }
}

fn is_newer_record(candidate: &MemtableRecord, current: &MemtableRecord) -> bool {
    candidate.lsn > current.lsn
        || (candidate.lsn == current.lsn
            && candidate.record_type == RecordType::Delete
            && current.record_type != RecordType::Delete)
}

// ── Helper functions for range scan ──────────────────────────────

/// Convert a `RangeBounds<Vec<u8>>` to `(Bound<(Vec<u8>, u64)>, Bound<(Vec<u8>, u64)>)` for SkipMap.
/// Uses (key, 0) as the lower bound and (key, u64::MAX) as the upper bound to
/// capture all LSN versions of each key in the range.
fn collect_range_bounds(
    range: &impl RangeBounds<Vec<u8>>,
) -> (
    std::ops::Bound<(Vec<u8>, u64)>,
    std::ops::Bound<(Vec<u8>, u64)>,
) {
    use std::ops::Bound;

    let start: Bound<(Vec<u8>, u64)> = match range.start_bound() {
        Bound::Included(key) => Bound::Included((key.clone(), 0)),
        Bound::Excluded(key) => Bound::Excluded((key.clone(), u64::MAX)),
        Bound::Unbounded => Bound::Unbounded,
    };
    let end: Bound<(Vec<u8>, u64)> = match range.end_bound() {
        Bound::Included(key) => Bound::Included((key.clone(), u64::MAX)),
        Bound::Excluded(key) => Bound::Excluded((key.clone(), 0)),
        Bound::Unbounded => Bound::Unbounded,
    };

    (start, end)
}

fn ranges_overlap(range: &impl RangeBounds<Vec<u8>>, sst_start: &[u8], sst_end: &[u8]) -> bool {
    use std::ops::Bound;

    let before_start = match range.start_bound() {
        Bound::Included(start) | Bound::Excluded(start) => sst_end < start.as_slice(),
        Bound::Unbounded => false,
    };
    let after_end = match range.end_bound() {
        Bound::Included(end) | Bound::Excluded(end) => sst_start > end.as_slice(),
        Bound::Unbounded => false,
    };
    !before_start && !after_end
}

fn key_in_range(key: &[u8], range: &impl RangeBounds<Vec<u8>>) -> bool {
    use std::ops::Bound;

    let after_start = match range.start_bound() {
        Bound::Included(start) => key >= start.as_slice(),
        Bound::Excluded(start) => key > start.as_slice(),
        Bound::Unbounded => true,
    };
    let before_end = match range.end_bound() {
        Bound::Included(end) => key <= end.as_slice(),
        Bound::Excluded(end) => key < end.as_slice(),
        Bound::Unbounded => true,
    };
    after_start && before_end
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{recovermanager::wal::WALManager, writemanager::write::WriteComponent};
    use crate::testing::with_temp_dir;

    async fn setup_sstable_fixture(tag: &str) -> (Arc<ManifestManager>, WriteComponent) {
        let temp_dir = with_temp_dir(tag, |p| p);
        std::fs::create_dir_all(temp_dir.join("sstable/level-0")).unwrap();
        std::fs::create_dir_all(temp_dir.join("wal")).unwrap();
        let wal_manager = WALManager::new(temp_dir.join("wal"), 1024 * 1024)
            .await
            .unwrap();
        let manifest = Arc::new(
            ManifestManager::load_or_create(temp_dir.join("MANIFEST"))
                .await
                .unwrap(),
        );
        let write_component = WriteComponent::new(
            temp_dir.join("sstable"),
            Arc::new(wal_manager),
            Arc::clone(&manifest),
            0,
            Arc::new(crate::storage::config::StorageConfig::default()),
        );
        (manifest, write_component)
    }

    async fn flush_and_write(
        write_component: &mut WriteComponent,
        entries: &[(&[u8], &[u8], u64)],
    ) -> String {
        let memtable: SkipMap<(Vec<u8>, u64), MemtableRecord> = SkipMap::new();
        for &(key, value, lsn) in entries {
            memtable.insert(
                (key.to_vec(), lsn),
                MemtableRecord::new(value.to_vec(), RecordType::Put, lsn),
            );
        }
        let result = write_component.flush(Arc::new(memtable)).await.unwrap();
        let mut file = tokio::fs::File::create(&result.sstable_path).await.unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut file, &result.data)
            .await
            .unwrap();
        file.sync_all().await.unwrap();
        result.sstable_path
    }

    #[tokio::test]
    async fn get_returns_latest_visible_version_for_snapshot_sequence_number() {
        let temp_dir = with_temp_dir("readmanager-mvcc", |p| p);
        let memtable = Arc::new(SkipMap::new());
        let key = b"mvcc-key".to_vec();
        for (lsn, value) in [(1, b"value-v1"), (3, b"value-v3"), (5, b"value-v5")] {
            memtable.insert(
                (key.clone(), lsn),
                MemtableRecord::new(value.to_vec(), RecordType::Put, lsn),
            );
        }
        let manifest_manager = Arc::new(
            ManifestManager::load_or_create(temp_dir.join("MANIFEST"))
                .await
                .unwrap(),
        );
        let manager = ReadManager::new(memtable, manifest_manager);
        let record = manager.get(key, 4).await.unwrap().unwrap();
        assert_eq!(record.value, b"value-v3".to_vec());
        assert_eq!(record.lsn, 3);
    }

    #[tokio::test]
    async fn get_reads_from_sstable_when_memtable_misses() {
        let (manifest, mut write_component) = setup_sstable_fixture("readmanager-sstable").await;
        let key = b"sstable-key".to_vec();
        let sstable_path = flush_and_write(&mut write_component, &[(b"sstable-key", b"sstable-value", 7)]).await;

        let manager = ReadManager::new(Arc::new(SkipMap::new()), manifest);
        let record = manager.get(key, 7).await.unwrap().unwrap();
        assert_eq!(record.value, b"sstable-value".to_vec());
        assert_eq!(record.record_type, RecordType::Put);
        assert_eq!(record.lsn, 7);

        let read_lease = manager.manifest.read_lease().await;
        let snapshot = manager.manifest.snapshot().await;
        let meta = snapshot.levels[&0][0].clone();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let compaction_manifest = Arc::clone(&manager.manifest);
        let compaction_path = meta.path.clone();
        let compaction_snapshot = snapshot.clone();
        let compaction = tokio::spawn(async move {
            let _publication_lease = compaction_manifest.publication_lease().await;
            let _ = ready_tx.send(());
            compaction_manifest
                .publish_compaction(&compaction_snapshot, &[meta], None)
                .await
                .unwrap();
            compaction_manifest.evict_file(&compaction_path).await;
            tokio::fs::remove_file(compaction_path).await.unwrap();
        });
        tokio::task::yield_now().await;
        assert!(std::fs::metadata(&sstable_path).is_ok());
        let delayed_read = manager
            .get_from_single_sstable(&snapshot.levels[&0][0], b"sstable-key")
            .await
            .unwrap();
        assert_eq!(delayed_read.unwrap().value, b"sstable-value");
        drop(read_lease);
        ready_rx.await.unwrap();
        compaction.await.unwrap();
        assert!(std::fs::metadata(&sstable_path).is_err());
    }

    #[tokio::test]
    async fn l0_overlap_returns_highest_lsn() {
        let (manifest, mut write_component) = setup_sstable_fixture("readmanager-l0-overlap").await;
        flush_and_write(&mut write_component, &[(b"overlap-key", b"old-value", 5)]).await;
        flush_and_write(&mut write_component, &[(b"overlap-key", b"new-value", 10)]).await;

        let manager = ReadManager::new(Arc::new(SkipMap::new()), manifest);
        let record = manager
            .get(b"overlap-key".to_vec(), 10)
            .await
            .unwrap()
            .expect("Should find the key in overlapping L0 files");
        assert_eq!(record.value, b"new-value");
        assert_eq!(record.lsn, 10);
    }
}
