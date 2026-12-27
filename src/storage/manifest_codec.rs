use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    io::{Cursor, Read},
    path::{Path, PathBuf},
    sync::Arc,
};

use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncWriteExt, BufWriter},
    sync::Mutex,
};

use crate::error::DBError;
use crate::storage::durable_dir;

const ENTRY_KIND_ADD: u8 = 1;
const ENTRY_KIND_REMOVE: u8 = 2;
const ENTRY_KIND_CHECKPOINT: u8 = 3;
const ENTRY_KIND_COMPACTION: u8 = 4;
const ENTRY_KIND_RECOVERY_CHECKPOINT: u8 = 5;
const ENTRY_KIND_COMPACTION_OUTPUTS: u8 = 6;

const MANIFEST_VERSION: u32 = 1;

/// Default maximum number of file handles to keep in the LRU cache.
const DEFAULT_FILE_CACHE_CAPACITY: usize = 64;

/// LRU cache for SSTable file handles.
///
/// Keeps frequently accessed SSTable files open to benefit from OS page cache reuse.
/// Uses a HashMap for O(1) lookups and a VecDeque for LRU ordering.
///
/// The cache stores template `File` handles. Callers should use `try_clone()` to get
/// an independent handle with its own file position for concurrent reads.
pub struct LruFileCache {
    /// Template file handles keyed by path.
    handles: HashMap<String, Arc<File>>,
    /// LRU ordering: front = least recently used, back = most recently used.
    order: VecDeque<String>,
    /// Maximum number of handles to keep cached.
    capacity: usize,
}

impl LruFileCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            handles: HashMap::with_capacity(capacity),
            order: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    /// Get a cached template file handle, or open and cache a new one.
    ///
    /// Callers should use `handle.try_clone()` to get an independent handle
    /// with its own file position for reading.
    /// Updates LRU order on hit. Evicts oldest entry on miss if cache is full.
    pub async fn get_or_open(&mut self, path: &str) -> Result<Arc<File>, DBError> {
        if let Some(handle) = self.handles.get(path).cloned() {
            self.touch(path);
            return Ok(handle);
        }

        let handle = Arc::new(File::open(path).await?);
        if self.handles.len() >= self.capacity {
            self.evict_oldest();
        }
        self.handles.insert(path.to_string(), Arc::clone(&handle));
        self.order.push_back(path.to_string());
        Ok(handle)
    }

    /// Remove a file handle from the cache (called when SSTable is deleted).
    pub fn remove(&mut self, path: &str) {
        self.handles.remove(path);
        self.order.retain(|p| p != path);
    }

    /// Clear all cached handles.
    pub fn clear(&mut self) {
        self.handles.clear();
        self.order.clear();
    }

    /// Move a path to the back of the LRU order (most recently used).
    fn touch(&mut self, path: &str) {
        // Remove from current position if present
        self.order.retain(|p| p != path);
        // Add to back (most recently used)
        self.order.push_back(path.to_string());
    }

    /// Evict the least recently used handle.
    fn evict_oldest(&mut self) {
        if let Some(oldest) = self.order.pop_front() {
            self.handles.remove(&oldest);
        }
    }

    /// Current number of cached handles.
    pub fn len(&self) -> usize {
        self.handles.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SSTableMeta {
    pub file_id: u64,
    pub level: u32,
    pub path: String,
    pub record_count: usize,
    pub smallest_key: Vec<u8>,
    pub largest_key: Vec<u8>,
    /// Byte offset of the bloom filter within the SSTable file.
    /// Stores the start offset from `SSTableFooter::bloom_block_start`.
    pub bloom_offset: u64,
    /// Byte size of the bloom filter within the SSTable file.
    /// Computed as `bloom_block_end - bloom_block_start`.
    pub bloom_size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestSnapshot {
    pub version: u32,
    pub next_file_id: u64,
    pub active_wal_segment: u64,
    pub recovery_checkpoint: Option<RecoveryCheckpoint>,
    pub levels: HashMap<u32, Vec<SSTableMeta>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryCheckpoint {
    pub replay_start_segment: u64,
    pub next_physical_lsn: u64,
    pub committed_sequence: u64,
}

#[derive(Debug)]
struct ManifestState {
    version: u32,
    next_file_id: u64,
    checkpoint_lsn: u64,
    active_wal_segment: u64,
    recovery_checkpoint: Option<RecoveryCheckpoint>,
    levels: HashMap<u32, BTreeMap<u64, SSTableMeta>>,
}

impl Default for ManifestState {
    fn default() -> Self {
        Self {
            version: MANIFEST_VERSION,
            next_file_id: 1,
            checkpoint_lsn: 0,
            active_wal_segment: 0,
            recovery_checkpoint: None,
            levels: HashMap::new(),
        }
    }
}

/// Append-only SSTable manifest manager.
///
/// Owns internal synchronization to keep metadata updates atomic at component level.
/// Also manages an LRU cache of SSTable file handles for OS page cache reuse.
pub struct ManifestManager {
    manifest_path: PathBuf,
    state: Mutex<ManifestState>,
    file_cache: Mutex<LruFileCache>,
    read_lease: tokio::sync::RwLock<()>,
    compaction_lock: Mutex<()>,
}

impl ManifestManager {
    pub async fn load_or_create(manifest_path: PathBuf) -> Result<Self, DBError> {
        if let Some(parent) = manifest_path.parent() {
            durable_dir::create_dir_all_durable(parent).await?;
        }

        let bytes = match tokio::fs::read(&manifest_path).await {
            Ok(content) => content,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let file = tokio::fs::File::create(&manifest_path).await?;
                file.sync_all().await?;
                durable_dir::sync_parent(&manifest_path).await?;
                Vec::new()
            }
            Err(err) => return Err(DBError::IO(err)),
        };

        let state = replay_manifest(&bytes)?;

        Ok(Self {
            manifest_path,
            state: Mutex::new(state),
            file_cache: Mutex::new(LruFileCache::new(DEFAULT_FILE_CACHE_CAPACITY)),
            read_lease: tokio::sync::RwLock::new(()),
            compaction_lock: Mutex::new(()),
        })
    }

    pub(crate) async fn read_existing_snapshot(path: &Path) -> Result<ManifestSnapshot, DBError> {
        let metadata = tokio::fs::symlink_metadata(path).await?;
        if !metadata.file_type().is_file() {
            return Err(DBError::Corrupted(format!(
                "manifest is not a regular file: {}",
                path.display()
            )));
        }
        let bytes = tokio::fs::read(path).await?;
        Ok(snapshot_from_state(&replay_manifest(&bytes)?))
    }

    async fn append_entry(&self, kind: u8, payload: &[u8]) -> Result<(), DBError> {
        let entry = encode_entry(kind, payload)?;
        append_manifest_entry(&self.manifest_path, &entry).await
    }

    pub async fn allocate_file_id(&self) -> Result<u64, DBError> {
        let mut state = self.state.lock().await;
        let file_id = state.next_file_id;
        state.next_file_id = state
            .next_file_id
            .checked_add(1)
            .ok_or_else(|| DBError::StorageError("manifest file id overflow".to_string()))?;
        Ok(file_id)
    }

    pub async fn register_sstable(&self, meta: SSTableMeta) -> Result<(), DBError> {
        let mut state = self.state.lock().await;
        self.append_entry(ENTRY_KIND_ADD, &encode_add_payload(&meta)?)
            .await?;
        if meta.file_id >= state.next_file_id {
            state.next_file_id = meta
                .file_id
                .checked_add(1)
                .ok_or_else(|| DBError::StorageError("manifest file id overflow".to_string()))?;
        }
        insert_into_levels(&mut state, meta);
        Ok(())
    }

    pub(crate) async fn publish_compaction(
        self: &Arc<Self>,
        expected: &ManifestSnapshot,
        inputs: &[SSTableMeta],
        outputs: impl IntoIterator<Item = SSTableMeta>,
    ) -> Result<(), DBError> {
        let outputs: Vec<_> = outputs.into_iter().collect();
        let mut state = self.state.lock().await;
        let levels: HashMap<_, Vec<_>> = state
            .levels
            .iter()
            .map(|(level, files)| (*level, files.values().cloned().collect()))
            .collect();
        if levels != expected.levels {
            return Err(DBError::StorageError(
                "manifest changed during compaction".to_string(),
            ));
        }
        let removals: Vec<_> = inputs
            .iter()
            .map(|meta| (meta.level, meta.file_id))
            .collect();
        if outputs.len() <= 1 {
            let payload = encode_compaction_payload(&removals, outputs.first())?;
            self.append_entry(ENTRY_KIND_COMPACTION, &payload).await?;
        } else {
            let mut payload = encode_compaction_payload(&removals, None)?;
            let count = u32::try_from(outputs.len())
                .map_err(|_| DBError::StorageError("too many compaction outputs".into()))?;
            payload.extend_from_slice(&count.to_be_bytes());
            for meta in &outputs {
                push_bytes(&mut payload, &encode_add_payload(meta)?)?;
            }
            self.append_entry(ENTRY_KIND_COMPACTION_OUTPUTS, &payload)
                .await?;
        }
        apply_compaction(&mut state, &removals, outputs);
        Ok(())
    }

    pub async fn remove_sstable(&self, level: u32, file_id: u64) -> Result<(), DBError> {
        let mut state = self.state.lock().await;
        let path = state
            .levels
            .get(&level)
            .and_then(|files| files.get(&file_id))
            .map(|meta| meta.path.clone());
        self.append_entry(ENTRY_KIND_REMOVE, &encode_remove_payload(level, file_id))
            .await?;
        remove_from_levels(&mut state.levels, level, file_id);
        drop(state);
        if let Some(path) = path {
            self.evict_file(&path).await;
        }
        Ok(())
    }

    pub async fn mark_checkpoint(
        &self,
        checkpoint_lsn: u64,
        active_wal_segment: u64,
    ) -> Result<(), DBError> {
        let mut state = self.state.lock().await;
        let payload = encode_checkpoint_payload(checkpoint_lsn, active_wal_segment);
        self.append_entry(ENTRY_KIND_CHECKPOINT, &payload).await?;
        state.checkpoint_lsn = checkpoint_lsn;
        state.active_wal_segment = active_wal_segment;
        Ok(())
    }

    pub(crate) async fn publish_recovery_checkpoint(
        &self,
        checkpoint: RecoveryCheckpoint,
    ) -> Result<(), DBError> {
        let mut state = self.state.lock().await;
        let mut payload = Vec::with_capacity(24);
        payload.extend_from_slice(&checkpoint.replay_start_segment.to_be_bytes());
        payload.extend_from_slice(&checkpoint.next_physical_lsn.to_be_bytes());
        payload.extend_from_slice(&checkpoint.committed_sequence.to_be_bytes());
        self.append_entry(ENTRY_KIND_RECOVERY_CHECKPOINT, &payload)
            .await?;
        state.active_wal_segment = checkpoint.replay_start_segment;
        state.recovery_checkpoint = Some(checkpoint);
        Ok(())
    }

    // Get a consistent snapshot of the manifest state for external use (e.g. compaction).
    pub async fn snapshot(&self) -> ManifestSnapshot {
        let state = self.state.lock().await;
        snapshot_from_state(&state)
    }

    pub(crate) async fn read_lease(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.read_lease.read().await
    }

    pub(crate) async fn publication_lease(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.read_lease.write().await
    }

    pub(crate) async fn compaction_lease(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.compaction_lock.lock().await
    }

    /// Get a cached template file handle for an SSTable, or open and cache a new one.
    ///
    /// Callers should use `handle.try_clone()` to get an independent handle with its
    /// own file position for reading. This enables OS page cache reuse by keeping
    /// frequently accessed files open.
    pub async fn get_or_open_file(&self, path: &str) -> Result<Arc<File>, DBError> {
        let mut cache = self.file_cache.lock().await;
        cache.get_or_open(path).await
    }

    /// Evict a file handle from the cache (called when SSTable is deleted).
    pub async fn evict_file(&self, path: &str) {
        let mut cache = self.file_cache.lock().await;
        cache.remove(path);
    }

    /// Clear all cached file handles.
    pub async fn clear_file_cache(&self) {
        let mut cache = self.file_cache.lock().await;
        cache.clear();
    }

    /// Current number of cached file handles.
    pub async fn file_cache_len(&self) -> usize {
        let cache = self.file_cache.lock().await;
        cache.len()
    }
}

fn snapshot_from_state(state: &ManifestState) -> ManifestSnapshot {
    ManifestSnapshot {
        version: state.version,
        next_file_id: state.next_file_id,
        active_wal_segment: state.active_wal_segment,
        recovery_checkpoint: state.recovery_checkpoint,
        levels: state
            .levels
            .iter()
            .map(|(level, files)| (*level, files.values().cloned().collect()))
            .collect(),
    }
}

async fn append_manifest_entry(path: &PathBuf, entry: &[u8]) -> Result<(), DBError> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    let mut writer = BufWriter::new(file);
    writer.write_all(entry).await?;
    writer.flush().await?;
    writer.into_inner().sync_data().await?;
    durable_dir::sync_parent(path).await?;
    Ok(())
}

fn replay_manifest(data: &[u8]) -> Result<ManifestState, DBError> {
    let mut state = ManifestState::default();
    let mut offset = 0usize;

    while offset < data.len() {
        let (kind, payload, next_offset) = decode_entry(data, offset)?;
        match kind {
            ENTRY_KIND_ADD => {
                let meta = decode_add_payload(payload)?;
                insert_into_levels(&mut state, meta);
            }
            ENTRY_KIND_REMOVE => {
                let (level, file_id) = decode_remove_payload(payload)?;
                remove_from_levels(&mut state.levels, level, file_id);
            }
            ENTRY_KIND_COMPACTION => {
                let (removals, output) = decode_compaction_payload(payload)?;
                apply_compaction(&mut state, &removals, output);
            }
            ENTRY_KIND_COMPACTION_OUTPUTS => {
                let (removals, outputs) = decode_compaction_outputs(payload)?;
                apply_compaction(&mut state, &removals, outputs);
            }
            ENTRY_KIND_CHECKPOINT => {
                let (_checkpoint_lsn, active_wal_segment) = decode_checkpoint_payload(payload)?;
                state.active_wal_segment = active_wal_segment;
            }
            ENTRY_KIND_RECOVERY_CHECKPOINT => {
                if payload.len() != 24 {
                    return Err(DBError::Corrupted(
                        "recovery checkpoint payload length must be 24 bytes".into(),
                    ));
                }
                let checkpoint = RecoveryCheckpoint {
                    replay_start_segment: u64::from_be_bytes(payload[0..8].try_into().unwrap()),
                    next_physical_lsn: u64::from_be_bytes(payload[8..16].try_into().unwrap()),
                    committed_sequence: u64::from_be_bytes(payload[16..24].try_into().unwrap()),
                };
                state.active_wal_segment = checkpoint.replay_start_segment;
                state.recovery_checkpoint = Some(checkpoint);
            }
            _ => {
                return Err(DBError::Corrupted(format!(
                    "unknown manifest entry kind: {kind}"
                )));
            }
        }

        offset = next_offset;
    }

    Ok(state)
}

fn encode_entry(kind: u8, payload: &[u8]) -> Result<Vec<u8>, DBError> {
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| DBError::StorageError("manifest entry payload too large".to_string()))?;

    let mut bytes = Vec::with_capacity(1 + 4 + payload.len() + 4);
    bytes.push(kind);
    bytes.extend_from_slice(&payload_len.to_be_bytes());
    bytes.extend_from_slice(payload);

    let checksum = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&checksum.to_be_bytes());

    Ok(bytes)
}

fn decode_entry(data: &[u8], offset: usize) -> Result<(u8, &[u8], usize), DBError> {
    let header_end = offset
        .checked_add(5)
        .ok_or_else(|| DBError::Corrupted("manifest offset overflow".to_string()))?;
    if header_end > data.len() {
        return Err(DBError::Corrupted(
            "truncated manifest entry header".to_string(),
        ));
    }

    let kind = data[offset];
    let len = u32::from_be_bytes(data[offset + 1..offset + 5].try_into().unwrap()) as usize;
    let payload_end = header_end
        .checked_add(len)
        .ok_or_else(|| DBError::Corrupted("manifest payload overflow".to_string()))?;
    let checksum_end = payload_end
        .checked_add(4)
        .ok_or_else(|| DBError::Corrupted("manifest checksum overflow".to_string()))?;

    if checksum_end > data.len() {
        return Err(DBError::Corrupted(
            "truncated manifest entry payload".to_string(),
        ));
    }

    let stored_checksum = u32::from_be_bytes(data[payload_end..checksum_end].try_into().unwrap());
    let calculated_checksum = crc32fast::hash(&data[offset..payload_end]);

    if stored_checksum != calculated_checksum {
        return Err(DBError::Corrupted(format!(
            "manifest entry checksum mismatch: expected 0x{calculated_checksum:08X}, got 0x{stored_checksum:08X}"
        )));
    }

    Ok((kind, &data[header_end..payload_end], checksum_end))
}

fn encode_add_payload(meta: &SSTableMeta) -> Result<Vec<u8>, DBError> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&meta.level.to_be_bytes());
    payload.extend_from_slice(&meta.file_id.to_be_bytes());
    payload.extend_from_slice(&(meta.record_count as u64).to_be_bytes());

    push_bytes(&mut payload, meta.path.as_bytes())?;
    payload.extend_from_slice(&meta.bloom_offset.to_be_bytes());
    payload.extend_from_slice(&meta.bloom_size.to_be_bytes());
    push_bytes(&mut payload, &meta.smallest_key)?;
    push_bytes(&mut payload, &meta.largest_key)?;

    Ok(payload)
}

fn decode_add_payload(payload: &[u8]) -> Result<SSTableMeta, DBError> {
    let mut cursor = Cursor::new(payload);

    let level = read_u32(&mut cursor)?;
    let file_id = read_u64(&mut cursor)?;
    let record_count = read_u64(&mut cursor)?;

    let path = read_string(&mut cursor)?;

    // Backward compatibility: old payloads have full bloom bitmap inline;
    // new payloads store bloom offset + size (8 + 8 bytes) instead.
    let (bloom_offset, bloom_size) = if (cursor.position() as usize) + 16 <= payload.len() {
        (read_u64(&mut cursor)?, read_u64(&mut cursor)?)
    } else {
        (0u64, 0u64)
    };

    let (smallest_key, largest_key) = if (cursor.position() as usize) < payload.len() {
        (read_vec(&mut cursor)?, read_vec(&mut cursor)?)
    } else {
        (Vec::new(), Vec::new())
    };

    Ok(SSTableMeta {
        file_id,
        level,
        path,
        smallest_key,
        largest_key,
        record_count: usize::try_from(record_count)
            .map_err(|_| DBError::Corrupted("record count does not fit usize".to_string()))?,
        bloom_offset,
        bloom_size,
    })
}

fn encode_compaction_payload(
    removals: &[(u32, u64)],
    output: Option<&SSTableMeta>,
) -> Result<Vec<u8>, DBError> {
    let count = u32::try_from(removals.len())
        .map_err(|_| DBError::StorageError("too many compaction inputs".to_string()))?;
    let mut payload = count.to_be_bytes().to_vec();
    for (level, file_id) in removals {
        payload.extend_from_slice(&encode_remove_payload(*level, *file_id));
    }
    if let Some(meta) = output {
        payload.extend_from_slice(&encode_add_payload(meta)?);
    }
    Ok(payload)
}

fn decode_removals(
    cursor: &mut Cursor<&[u8]>,
    payload_len: usize,
    reserved_tail: usize,
) -> Result<Vec<(u32, u64)>, DBError> {
    let count = read_u32(cursor)? as usize;
    if count > payload_len.saturating_sub(reserved_tail) / 12 {
        return Err(DBError::Corrupted("invalid compaction input count".into()));
    }
    let mut removals = Vec::with_capacity(count);
    for _ in 0..count {
        removals.push((read_u32(cursor)?, read_u64(cursor)?));
    }
    Ok(removals)
}

fn decode_compaction_payload(
    payload: &[u8],
) -> Result<(Vec<(u32, u64)>, Option<SSTableMeta>), DBError> {
    let mut cursor = Cursor::new(payload);
    let removals = decode_removals(&mut cursor, payload.len(), 4)?;
    let remaining = &payload[cursor.position() as usize..];
    let output = (!remaining.is_empty())
        .then(|| decode_add_payload(remaining))
        .transpose()?;
    Ok((removals, output))
}

fn decode_compaction_outputs(
    payload: &[u8],
) -> Result<(Vec<(u32, u64)>, Vec<SSTableMeta>), DBError> {
    let mut cursor = Cursor::new(payload);
    let removals = decode_removals(&mut cursor, payload.len(), 8)?;
    let count = read_u32(&mut cursor)? as usize;
    if count > payload.len().saturating_sub(cursor.position() as usize) / 4 {
        return Err(DBError::Corrupted("invalid compaction output count".into()));
    }
    let mut outputs = Vec::with_capacity(count);
    for _ in 0..count {
        let len = read_u32(&mut cursor)? as usize;
        let start = cursor.position() as usize;
        let end = start
            .checked_add(len)
            .filter(|end| *end <= payload.len())
            .ok_or_else(|| DBError::Corrupted("truncated compaction output".into()))?;
        outputs.push(decode_add_payload(&payload[start..end])?);
        cursor.set_position(end as u64);
    }
    if cursor.position() as usize != payload.len() {
        return Err(DBError::Corrupted(
            "trailing compaction output bytes".into(),
        ));
    }
    Ok((removals, outputs))
}

fn remove_from_levels(
    levels: &mut HashMap<u32, BTreeMap<u64, SSTableMeta>>,
    level: u32,
    file_id: u64,
) {
    if let Some(files) = levels.get_mut(&level) {
        files.remove(&file_id);
        if files.is_empty() {
            levels.remove(&level);
        }
    }
}

fn insert_into_levels(state: &mut ManifestState, meta: SSTableMeta) {
    state.next_file_id = state.next_file_id.max(meta.file_id + 1);
    state
        .levels
        .entry(meta.level)
        .or_default()
        .insert(meta.file_id, meta);
}

fn apply_compaction(
    state: &mut ManifestState,
    removals: &[(u32, u64)],
    outputs: impl IntoIterator<Item = SSTableMeta>,
) {
    for (level, file_id) in removals {
        remove_from_levels(&mut state.levels, *level, *file_id);
    }
    for meta in outputs {
        insert_into_levels(state, meta);
    }
}

fn encode_remove_payload(level: u32, file_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(4 + 8);
    payload.extend_from_slice(&level.to_be_bytes());
    payload.extend_from_slice(&file_id.to_be_bytes());
    payload
}

fn decode_remove_payload(payload: &[u8]) -> Result<(u32, u64), DBError> {
    if payload.len() != 12 {
        return Err(DBError::Corrupted(
            "remove payload length must be 12 bytes".to_string(),
        ));
    }

    let level = u32::from_be_bytes(payload[0..4].try_into().unwrap());
    let file_id = u64::from_be_bytes(payload[4..12].try_into().unwrap());
    Ok((level, file_id))
}

fn encode_checkpoint_payload(checkpoint_lsn: u64, active_wal_segment: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(16);
    payload.extend_from_slice(&checkpoint_lsn.to_be_bytes());
    payload.extend_from_slice(&active_wal_segment.to_be_bytes());
    payload
}

fn decode_checkpoint_payload(payload: &[u8]) -> Result<(u64, u64), DBError> {
    if payload.len() != 16 {
        return Err(DBError::Corrupted(
            "checkpoint payload length must be 16 bytes".to_string(),
        ));
    }

    let checkpoint_lsn = u64::from_be_bytes(payload[0..8].try_into().unwrap());
    let active_wal_segment = u64::from_be_bytes(payload[8..16].try_into().unwrap());
    Ok((checkpoint_lsn, active_wal_segment))
}

fn push_bytes(buf: &mut Vec<u8>, value: &[u8]) -> Result<(), DBError> {
    let len = u32::try_from(value.len())
        .map_err(|_| DBError::StorageError("field length exceeds u32".to_string()))?;
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(value);
    Ok(())
}

fn read_vec(cursor: &mut Cursor<&[u8]>) -> Result<Vec<u8>, DBError> {
    let len = read_u32(cursor)? as usize;
    let mut bytes = vec![0u8; len];
    cursor.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn read_string(cursor: &mut Cursor<&[u8]>) -> Result<String, DBError> {
    let bytes = read_vec(cursor)?;
    String::from_utf8(bytes)
        .map_err(|err| DBError::Corrupted(format!("invalid UTF-8 in manifest path: {err}")))
}

fn read_u32(cursor: &mut Cursor<&[u8]>) -> Result<u32, DBError> {
    let mut b = [0u8; 4];
    cursor.read_exact(&mut b)?;
    Ok(u32::from_be_bytes(b))
}

fn read_u64(cursor: &mut Cursor<&[u8]>) -> Result<u64, DBError> {
    let mut b = [0u8; 8];
    cursor.read_exact(&mut b)?;
    Ok(u64::from_be_bytes(b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::bloom::BloomFilterWrapper;

    fn sample_meta(
        file_id: u64,
        level: u32,
        path: String,
        record_count: usize,
        smallest_key: &[u8],
        largest_key: &[u8],
    ) -> SSTableMeta {
        SSTableMeta {
            file_id,
            level,
            path,
            record_count,
            smallest_key: smallest_key.to_vec(),
            largest_key: largest_key.to_vec(),
            bloom_offset: 0,
            bloom_size: 0,
        }
    }

    fn temp_data_files(count: usize) -> (tempfile::TempDir, Vec<String>) {
        let dir = tempfile::tempdir().unwrap();
        let paths = (0..count)
            .map(|i| {
                let path = dir.path().join(format!("file{i}.dat"));
                std::fs::write(&path, b"data").unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect();
        (dir, paths)
    }

    fn assert_torn_and_corrupt(prefix_len: usize, complete: &[u8]) {
        for end in prefix_len + 1..complete.len() {
            assert!(
                replay_manifest(&complete[..end]).is_err(),
                "accepted torn entry ending at {end}"
            );
        }
        let mut corrupt = complete.to_vec();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert!(replay_manifest(&corrupt).is_err());
    }

    #[test]
    fn encode_and_decode_entry_roundtrip() {
        let meta = SSTableMeta {
            bloom_offset: 128,
            bloom_size: 256,
            ..sample_meta(42, 0, "data/level-0/42.sst".into(), 101, b"a", b"z")
        };
        let entry = encode_entry(ENTRY_KIND_ADD, &encode_add_payload(&meta).unwrap()).unwrap();
        let (kind, decoded_payload, next_offset) = decode_entry(&entry, 0).unwrap();
        assert_eq!(kind, ENTRY_KIND_ADD);
        assert_eq!(next_offset, entry.len());
        assert_eq!(decode_add_payload(decoded_payload).unwrap(), meta);
    }

    #[test]
    fn decode_add_payload_supports_legacy_without_range_fields() {
        let mut bloom = BloomFilterWrapper::with_rate(16, 0.01);
        bloom.insert(b"legacy");

        let mut legacy_payload = Vec::new();
        legacy_payload.extend_from_slice(&0u32.to_be_bytes());
        legacy_payload.extend_from_slice(&7u64.to_be_bytes());
        legacy_payload.extend_from_slice(&1u64.to_be_bytes());
        push_bytes(&mut legacy_payload, b"data/level-0/7.sst").unwrap();
        push_bytes(&mut legacy_payload, bloom.encode().as_slice()).unwrap();

        let decoded = decode_add_payload(&legacy_payload).unwrap();
        assert_eq!(decoded.file_id, 7);
        assert_eq!(decoded.level, 0);
        assert_eq!(decoded.path, "data/level-0/7.sst");
        assert_eq!(decoded.record_count, 1);
        assert!(decoded.smallest_key.is_empty());
        assert!(decoded.largest_key.is_empty());
    }

    #[tokio::test]
    async fn manager_replays_entries() {
        let dir = tempfile::tempdir().unwrap();
        let manifest_path = dir.path().join("MANIFEST");
        let manager = ManifestManager::load_or_create(manifest_path.clone())
            .await
            .unwrap();

        let file_id_1 = manager.allocate_file_id().await.unwrap();
        manager
            .register_sstable(SSTableMeta {
                bloom_offset: 4096,
                bloom_size: 1024,
                ..sample_meta(
                    file_id_1,
                    0,
                    format!("data/level-0/{file_id_1}.sst"),
                    9,
                    b"k1",
                    b"k9",
                )
            })
            .await
            .unwrap();

        let file_id_2 = manager.allocate_file_id().await.unwrap();
        manager
            .register_sstable(SSTableMeta {
                bloom_offset: 8192,
                bloom_size: 512,
                ..sample_meta(
                    file_id_2,
                    1,
                    format!("data/level-1/{file_id_2}.sst"),
                    2,
                    b"aa",
                    b"az",
                )
            })
            .await
            .unwrap();

        manager.remove_sstable(0, file_id_1).await.unwrap();
        manager.mark_checkpoint(77, 3).await.unwrap();

        let snapshot = ManifestManager::load_or_create(manifest_path)
            .await
            .unwrap()
            .snapshot()
            .await;
        assert_eq!(snapshot.active_wal_segment, 3);
        assert!(snapshot.levels.get(&0).is_none());
        assert_eq!(snapshot.levels.get(&1).unwrap().len(), 1);
        assert_eq!(snapshot.next_file_id, file_id_2 + 1);
    }

    #[tokio::test]
    async fn legacy_checkpoint_remains_informational_and_recovery_checkpoint_replays() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("MANIFEST");
        let manager = ManifestManager::load_or_create(path.clone()).await.unwrap();
        manager.mark_checkpoint(77, 3).await.unwrap();
        assert!(manager.snapshot().await.recovery_checkpoint.is_none());
        let checkpoint = RecoveryCheckpoint {
            replay_start_segment: 4,
            next_physical_lsn: 91,
            committed_sequence: 12,
        };
        manager
            .publish_recovery_checkpoint(checkpoint)
            .await
            .unwrap();
        let reopened = ManifestManager::load_or_create(path).await.unwrap();
        assert_eq!(
            reopened.snapshot().await.recovery_checkpoint,
            Some(checkpoint)
        );
    }

    #[test]
    fn decode_rejects_checksum_mismatch() {
        let mut entry =
            encode_entry(ENTRY_KIND_CHECKPOINT, &encode_checkpoint_payload(12, 8)).unwrap();
        let last = entry.len() - 1;
        entry[last] ^= 0xFF;
        assert!(matches!(decode_entry(&entry, 0), Err(DBError::Corrupted(_))));
    }

    #[tokio::test]
    async fn lru_cache_opens_and_caches_file() {
        let (_dir, paths) = temp_data_files(1);
        let mut cache = LruFileCache::new(4);
        let handle1 = cache.get_or_open(&paths[0]).await.unwrap();
        let handle2 = cache.get_or_open(&paths[0]).await.unwrap();
        assert!(Arc::ptr_eq(&handle1, &handle2));
        assert_eq!(cache.len(), 1);
    }

    #[tokio::test]
    async fn lru_cache_evicts_oldest_when_full() {
        let (_dir, paths) = temp_data_files(3);
        let mut cache = LruFileCache::new(2);
        let _h0 = cache.get_or_open(&paths[0]).await.unwrap();
        let h1 = cache.get_or_open(&paths[1]).await.unwrap();
        let h2 = cache.get_or_open(&paths[2]).await.unwrap();
        assert_eq!(cache.len(), 2);
        assert!(!cache.handles.contains_key(&paths[0]));
        assert!(Arc::ptr_eq(&h1, cache.handles.get(&paths[1]).unwrap()));
        assert!(Arc::ptr_eq(&h2, cache.handles.get(&paths[2]).unwrap()));
    }

    #[tokio::test]
    async fn lru_cache_touch_updates_order() {
        let (_dir, paths) = temp_data_files(3);
        let mut cache = LruFileCache::new(2);
        cache.get_or_open(&paths[0]).await.unwrap();
        cache.get_or_open(&paths[1]).await.unwrap();
        cache.get_or_open(&paths[0]).await.unwrap();
        cache.get_or_open(&paths[2]).await.unwrap();
        assert_eq!(cache.len(), 2);
        assert!(cache.handles.contains_key(&paths[0]));
        assert!(!cache.handles.contains_key(&paths[1]));
    }

    #[tokio::test]
    async fn lru_cache_remove_evicts_specific_file() {
        let (_dir, paths) = temp_data_files(3);
        let mut cache = LruFileCache::new(4);
        for path in &paths {
            cache.get_or_open(path).await.unwrap();
        }
        assert_eq!(cache.len(), 3);
        cache.remove(&paths[1]);
        assert_eq!(cache.len(), 2);
        assert!(!cache.handles.contains_key(&paths[1]));
    }

    #[tokio::test]
    async fn manifest_manager_evicts_file_from_cache_on_remove() {
        let dir = tempfile::tempdir().unwrap();
        let sstable_dir = dir.path().join("sstable/level-0");
        std::fs::create_dir_all(&sstable_dir).unwrap();
        let sstable_path = sstable_dir.join("test.dat");
        std::fs::write(&sstable_path, b"data").unwrap();
        let path_str = sstable_path.to_string_lossy().into_owned();

        let manager = ManifestManager::load_or_create(dir.path().join("MANIFEST"))
            .await
            .unwrap();
        let _handle = manager.get_or_open_file(&path_str).await.unwrap();
        assert_eq!(manager.file_cache_len().await, 1);

        let file_id = manager.allocate_file_id().await.unwrap();
        manager
            .register_sstable(SSTableMeta {
                bloom_offset: 4096,
                bloom_size: 1024,
                ..sample_meta(file_id, 0, path_str, 1, b"a", b"z")
            })
            .await
            .unwrap();
        manager.remove_sstable(0, file_id).await.unwrap();
        assert_eq!(manager.file_cache_len().await, 0);
    }

    #[tokio::test]
    async fn compaction_publication_rejects_stale_manifest_without_appending() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("MANIFEST");
        let manager = Arc::new(ManifestManager::load_or_create(path.clone()).await.unwrap());
        let expected = manager.snapshot().await;
        let meta = sample_meta(1, 0, "input".into(), 1, b"a", b"z");
        manager.register_sstable(meta.clone()).await.unwrap();
        let before = tokio::fs::read(&path).await.unwrap();
        assert!(
            manager
                .publish_compaction(&expected, &[], None)
                .await
                .is_err()
        );
        assert_eq!(tokio::fs::read(&path).await.unwrap(), before);
        let expected = manager.snapshot().await;
        manager
            .publish_compaction(&expected, &[meta], None)
            .await
            .unwrap();
        assert!(manager.snapshot().await.levels.is_empty());
        assert!(
            ManifestManager::load_or_create(path)
                .await
                .unwrap()
                .snapshot()
                .await
                .levels
                .is_empty()
        );
    }

    #[tokio::test]
    async fn multi_output_compaction_replays_atomically_after_legacy_single_output() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("MANIFEST");
        let manager = Arc::new(ManifestManager::load_or_create(path.clone()).await.unwrap());
        let input = SSTableMeta {
            bloom_offset: 32,
            bloom_size: 8,
            ..sample_meta(1, 0, "input".into(), 3, b"a", b"z")
        };
        manager.register_sstable(input.clone()).await.unwrap();
        let single = SSTableMeta {
            file_id: 2,
            level: 1,
            path: "single".into(),
            ..input.clone()
        };
        manager
            .publish_compaction(&manager.snapshot().await, &[input], Some(single.clone()))
            .await
            .unwrap();
        let legacy = tokio::fs::read(&path).await.unwrap();
        assert_eq!(
            ManifestManager::load_or_create(path.clone())
                .await
                .unwrap()
                .snapshot()
                .await
                .levels[&1],
            vec![single.clone()]
        );

        let outputs = vec![
            SSTableMeta {
                file_id: 3,
                level: 2,
                path: "left".into(),
                record_count: 2,
                largest_key: b"m".to_vec(),
                ..single.clone()
            },
            SSTableMeta {
                file_id: 4,
                level: 2,
                path: "right".into(),
                record_count: 1,
                smallest_key: b"n".to_vec(),
                ..single.clone()
            },
        ];
        manager
            .publish_compaction(&manager.snapshot().await, &[single], outputs.clone())
            .await
            .unwrap();
        let complete = tokio::fs::read(&path).await.unwrap();
        let reopened = ManifestManager::load_or_create(path)
            .await
            .unwrap()
            .snapshot()
            .await;
        assert_eq!(reopened.levels.len(), 1);
        assert_eq!(reopened.levels[&2], outputs);
        assert_eq!(reopened.next_file_id, 5);
        assert_torn_and_corrupt(legacy.len(), &complete);
    }

    #[test]
    fn compaction_manifest_entry_never_replays_a_partial_replacement() {
        let meta = sample_meta(1, 0, "input".into(), 1, b"a", b"z");
        let original = encode_entry(ENTRY_KIND_ADD, &encode_add_payload(&meta).unwrap()).unwrap();
        let replacement = encode_entry(
            ENTRY_KIND_COMPACTION,
            &encode_compaction_payload(&[(0, 1)], None).unwrap(),
        )
        .unwrap();
        let mut complete = original.clone();
        complete.extend_from_slice(&replacement);
        assert!(replay_manifest(&complete).unwrap().levels.is_empty());
        assert_torn_and_corrupt(original.len(), &complete);
    }
}
