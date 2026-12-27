use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use openraft::storage::{LogFlushed, RaftLogStorage};
use openraft::{
    ErrorSubject, ErrorVerb, LogId, LogState, OptionalSend, RaftLogId, RaftLogReader,
    RaftTypeConfig, StorageError, StorageIOError, Vote,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::DBError;
use crate::storage::checksum::{calculate_crc32, verify_crc32};

const WAL_MAGIC: &[u8; 4] = b"RFWL";
const FRAME_HEADER_SIZE: usize = 4 + 1 + 4;
const FRAME_CRC_SIZE: usize = 4;
const SEGMENT_DIGITS: usize = 20;
const SEGMENT_EXT: &str = ".rlog";
const META_FILE_NAME: &str = "META";
const META_TMP_FILE_NAME: &str = "META.tmp";
const META_VERSION: u32 = 1;
const DEFAULT_SEGMENT_SIZE: u64 = 16 * 1024 * 1024;
const ZERO_FILL_CHUNK: usize = 65536;

const KIND_ENTRY: u8 = 1;
const KIND_TRUNCATE: u8 = 2;
const TRUNCATE_PAYLOAD_LEN: usize = 8;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurabilityMode {
    #[default]
    Fsync,
    QuorumMemory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftWalConfig {
    pub enabled: bool,
    pub segment_size: u64,
    pub preallocate_enabled: bool,
    pub durability: DurabilityMode,
    pub inline_blocking: bool,
}

impl Default for RaftWalConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            segment_size: DEFAULT_SEGMENT_SIZE,
            preallocate_enabled: false,
            durability: DurabilityMode::Fsync,
            inline_blocking: false,
        }
    }
}

impl RaftWalConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            segment_size: DEFAULT_SEGMENT_SIZE,
            preallocate_enabled: false,
            durability: DurabilityMode::Fsync,
            inline_blocking: false,
        }
    }

    pub fn with_preallocate(mut self, enabled: bool) -> Self {
        self.preallocate_enabled = enabled;
        self
    }

    pub fn with_durability(mut self, durability: DurabilityMode) -> Self {
        self.durability = durability;
        self
    }

    pub fn with_inline_blocking(mut self, inline_blocking: bool) -> Self {
        self.inline_blocking = inline_blocking;
        self
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if !self.enabled {
            return Ok(());
        }
        if self.segment_size == 0 {
            return Err(DBError::StorageError(
                "raft WAL segment_size must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RaftWalMeta {
    version: u32,
    vote: Option<Vote<u64>>,
    last_purged_log_id: Option<LogId<u64>>,
    active_segment: u64,
    min_segment: u64,
}

impl Default for RaftWalMeta {
    fn default() -> Self {
        Self {
            version: META_VERSION,
            vote: None,
            last_purged_log_id: None,
            active_segment: 0,
            min_segment: 0,
        }
    }
}

enum DecodedFrame<E> {
    Entry(E),
    Truncate(u64),
}

struct RecoveredSegment<E> {
    frames: Vec<DecodedFrame<E>>,
    valid_end: u64,
}

struct RecoveredWal<E> {
    frames: Vec<(u64, DecodedFrame<E>)>,
    highest_segment: Option<u64>,
    highest_segment_valid_end: u64,
}

struct ActiveWalFile {
    segment_id: u64,
    file: File,
    write_offset: u64,
    allocated_len: u64,
    preallocate_enabled: bool,
    durability: DurabilityMode,
}

impl ActiveWalFile {
    fn open(
        dir: &Path,
        segment_id: u64,
        write_offset: u64,
        segment_size: u64,
        preallocate_enabled: bool,
        durability: DurabilityMode,
    ) -> Result<Self, DBError> {
        let path = segment_path(dir, segment_id);
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let current_len = file.metadata()?.len();
        let mut allocated_len = current_len;
        if preallocate_enabled && current_len < segment_size {
            write_zero_range(&mut file, current_len, segment_size - current_len)?;
            file.flush()?;
            file.sync_all()?;
            allocated_len = segment_size;
        }
        if !existed {
            sync_dir(dir)?;
        }
        file.seek(SeekFrom::Start(write_offset))?;
        Ok(Self {
            segment_id,
            file,
            write_offset,
            allocated_len,
            preallocate_enabled,
            durability,
        })
    }

    fn append_bytes(&mut self, bytes: &[u8]) -> Result<u64, DBError> {
        let prev_offset = self.write_offset;
        let prev_allocated = self.allocated_len;
        let new_offset = prev_offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| DBError::StorageError("raft WAL segment size overflow".to_string()))?;
        let extends_file = new_offset > prev_allocated;
        let write_result = (|| -> std::io::Result<()> {
            self.file.seek(SeekFrom::Start(prev_offset))?;
            self.file.write_all(bytes)?;
            if self.durability == DurabilityMode::Fsync {
                if self.preallocate_enabled && !extends_file {
                    self.file.sync_data()?;
                } else {
                    self.file.sync_all()?;
                }
            }
            Ok(())
        })();
        if let Err(err) = write_result {
            if self.preallocate_enabled {
                let zero_len = (bytes.len() as u64).min(prev_allocated.saturating_sub(prev_offset));
                let _ = write_zero_range(&mut self.file, prev_offset, zero_len);
                if extends_file {
                    let _ = self.file.set_len(prev_allocated);
                }
            } else {
                let _ = self.file.set_len(prev_offset);
            }
            let _ = self.file.sync_all();
            let _ = self.file.seek(SeekFrom::Start(prev_offset));
            return Err(err.into());
        }
        self.write_offset = new_offset;
        if extends_file {
            self.allocated_len = new_offset;
        }
        Ok(new_offset)
    }
}

struct WalState<C>
where
    C: RaftTypeConfig<NodeId = u64>,
{
    dir: PathBuf,
    config: RaftWalConfig,
    meta: RaftWalMeta,
    entries: BTreeMap<u64, C::Entry>,
    entry_segments: BTreeMap<u64, u64>,
    active_file: ActiveWalFile,
}

impl<C> WalState<C>
where
    C: RaftTypeConfig<NodeId = u64>,
    C::Entry: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn ensure_active_segment(&mut self, incoming_len: usize) -> Result<u64, DBError> {
        let incoming = incoming_len as u64;
        let needs_rotate = self.active_file.write_offset > 0
            && (self.active_file.write_offset >= self.config.segment_size
                || self
                    .active_file
                    .write_offset
                    .saturating_add(incoming)
                    > self.config.segment_size);
        if needs_rotate {
            let next_seg = self
                .meta
                .active_segment
                .checked_add(1)
                .ok_or_else(|| DBError::StorageError("raft WAL segment id overflow".to_string()))?;
            let next_file = ActiveWalFile::open(
                &self.dir,
                next_seg,
                0,
                self.config.segment_size,
                self.config.preallocate_enabled,
                self.config.durability,
            )?;
            let mut next_meta = self.meta.clone();
            next_meta.active_segment = next_seg;
            write_meta(&self.dir, &next_meta)?;
            self.meta = next_meta;
            self.active_file = next_file;
        }
        Ok(self.active_file.segment_id)
    }

    fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), DBError> {
        let mut next_meta = self.meta.clone();
        next_meta.vote = Some(*vote);
        write_meta(&self.dir, &next_meta)?;
        self.meta = next_meta;
        Ok(())
    }

    fn append_entries(&mut self, batch: Vec<C::Entry>) -> Result<(), DBError> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut encoded = Vec::new();
        for entry in &batch {
            let payload = serialize_value(entry, "raft WAL entry")?;
            encoded.extend_from_slice(&encode_raw_frame(KIND_ENTRY, &payload)?);
        }
        let seg_id = self.ensure_active_segment(encoded.len())?;
        self.active_file.append_bytes(&encoded)?;
        for entry in batch {
            let index = entry.get_log_id().index;
            self.entries.insert(index, entry);
            self.entry_segments.insert(index, seg_id);
        }
        Ok(())
    }

    fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), DBError> {
        let payload = log_id.index.to_be_bytes();
        let frame = encode_raw_frame(KIND_TRUNCATE, &payload)?;
        self.ensure_active_segment(frame.len())?;
        self.active_file.append_bytes(&frame)?;
        let _ = self.entries.split_off(&log_id.index);
        let _ = self.entry_segments.split_off(&log_id.index);
        Ok(())
    }

    fn purge(&mut self, log_id: LogId<u64>) -> Result<(), DBError> {
        if let Some(prev) = self.meta.last_purged_log_id
            && prev.index >= log_id.index
        {
            return Ok(());
        }
        let new_min_segment = self
            .entry_segments
            .range((Bound::Excluded(log_id.index), Bound::Unbounded))
            .next()
            .map(|(_, &seg)| seg)
            .unwrap_or(self.meta.active_segment)
            .max(self.meta.min_segment);
        let mut next_meta = self.meta.clone();
        next_meta.last_purged_log_id = Some(log_id);
        next_meta.min_segment = new_min_segment;
        write_meta(&self.dir, &next_meta)?;
        self.meta = next_meta;
        self.entries = self
            .entries
            .split_off(&log_id.index.saturating_add(1));
        self.entry_segments = self
            .entry_segments
            .split_off(&log_id.index.saturating_add(1));
        if log_id.index == u64::MAX {
            self.entries.clear();
            self.entry_segments.clear();
        }
        delete_segments_below(&self.dir, new_min_segment)?;
        Ok(())
    }

    fn log_state(&self) -> LogState<C> {
        let last_log_id = self
            .entries
            .values()
            .next_back()
            .map(|entry| *entry.get_log_id())
            .or(self.meta.last_purged_log_id);
        LogState {
            last_purged_log_id: self.meta.last_purged_log_id,
            last_log_id,
        }
    }

    fn get_entries<RB: RangeBounds<u64>>(&self, range: RB) -> Vec<C::Entry> {
        self.entries
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect()
    }
}

pub struct SegmentedRaftLogStore<C>
where
    C: RaftTypeConfig<NodeId = u64>,
{
    dir: PathBuf,
    config: RaftWalConfig,
    inline_blocking: bool,
    state: Arc<Mutex<WalState<C>>>,
    _marker: PhantomData<fn() -> C>,
}

impl<C> Clone for SegmentedRaftLogStore<C>
where
    C: RaftTypeConfig<NodeId = u64>,
{
    fn clone(&self) -> Self {
        Self {
            dir: self.dir.clone(),
            config: self.config,
            inline_blocking: self.inline_blocking,
            state: Arc::clone(&self.state),
            _marker: PhantomData,
        }
    }
}

pub struct SegmentedRaftLogReader<C>
where
    C: RaftTypeConfig<NodeId = u64>,
{
    state: Arc<Mutex<WalState<C>>>,
    _marker: PhantomData<fn() -> C>,
}

impl<C> Clone for SegmentedRaftLogReader<C>
where
    C: RaftTypeConfig<NodeId = u64>,
{
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            _marker: PhantomData,
        }
    }
}

impl<C> SegmentedRaftLogStore<C>
where
    C: RaftTypeConfig<NodeId = u64>,
    C::Entry: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub fn open(dir: impl AsRef<Path>, config: RaftWalConfig) -> Result<Self, DBError> {
        if !config.enabled {
            return Err(DBError::StorageError(
                "raft segmented WAL is disabled".to_string(),
            ));
        }
        config.validate()?;
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let meta_path = dir.join(META_FILE_NAME);
        let mut meta = if meta_path.exists() {
            read_meta(&dir)?
        } else {
            let initial = RaftWalMeta::default();
            write_meta(&dir, &initial)?;
            initial
        };

        let recovered: RecoveredWal<C::Entry> = recover_segments(&dir, meta.min_segment)?;
        let active_segment = meta
            .active_segment
            .max(recovered.highest_segment.unwrap_or(meta.min_segment));
        let active_valid_end = if recovered.highest_segment == Some(active_segment) {
            recovered.highest_segment_valid_end
        } else {
            0
        };

        let mut entries = BTreeMap::new();
        let mut entry_segments = BTreeMap::new();
        let purged_index = meta.last_purged_log_id.map(|id| id.index);

        for (seg_id, frame) in recovered.frames {
            match frame {
                DecodedFrame::Entry(entry) => {
                    let index = entry.get_log_id().index;
                    if purged_index.is_some_and(|purged| index <= purged) {
                        continue;
                    }
                    entries.insert(index, entry);
                    entry_segments.insert(index, seg_id);
                }
                DecodedFrame::Truncate(from_index) => {
                    let _ = entries.split_off(&from_index);
                    let _ = entry_segments.split_off(&from_index);
                }
            }
        }

        if recovered.highest_segment == Some(active_segment) {
            sanitize_tail(
                &segment_path(&dir, active_segment),
                active_valid_end,
                config.preallocate_enabled,
            )?;
        }

        let active_file = ActiveWalFile::open(
            &dir,
            active_segment,
            active_valid_end,
            config.segment_size,
            config.preallocate_enabled,
            config.durability,
        )?;

        if meta.active_segment != active_segment {
            meta.active_segment = active_segment;
            write_meta(&dir, &meta)?;
        }

        Ok(Self {
            dir: dir.clone(),
            config,
            inline_blocking: config.inline_blocking,
            state: Arc::new(Mutex::new(WalState {
                dir,
                config,
                meta,
                entries,
                entry_segments,
                active_file,
            })),
            _marker: PhantomData,
        })
    }

    pub fn config(&self) -> RaftWalConfig {
        self.config
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn verify_wal(&self) -> Result<(), DBError> {
        let _guard = lock_state(&self.state)?;
        let meta = read_meta(&self.dir)?;
        let _: RecoveredWal<C::Entry> = recover_segments(&self.dir, meta.min_segment)?;
        Ok(())
    }

    pub fn flush_durable(&self) -> Result<(), DBError> {
        let guard = lock_state(&self.state)?;
        guard.active_file.file.sync_all()?;
        sync_dir(&guard.dir)?;
        Ok(())
    }
}

impl<C> RaftLogReader<C> for SegmentedRaftLogStore<C>
where
    C: RaftTypeConfig<NodeId = u64>,
    C::Entry: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<u64>> {
        let guard = lock_state(&self.state)
            .map_err(|e| db_err_to_storage_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
        Ok(guard.get_entries(range))
    }
}

impl<C> RaftLogReader<C> for SegmentedRaftLogReader<C>
where
    C: RaftTypeConfig<NodeId = u64>,
    C::Entry: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<u64>> {
        let guard = lock_state(&self.state)
            .map_err(|e| db_err_to_storage_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
        Ok(guard.get_entries(range))
    }
}

impl<C> RaftLogStorage<C> for SegmentedRaftLogStore<C>
where
    C: RaftTypeConfig<NodeId = u64>,
    C::Entry: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    type LogReader = SegmentedRaftLogReader<C>;

    async fn get_log_state(&mut self) -> Result<LogState<C>, StorageError<u64>> {
        let guard = lock_state(&self.state)
            .map_err(|e| db_err_to_storage_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
        Ok(guard.log_state())
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        SegmentedRaftLogReader {
            state: Arc::clone(&self.state),
            _marker: PhantomData,
        }
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        let vote = *vote;
        if self.inline_blocking {
            let mut guard = lock_state(&self.state)
                .map_err(|e| db_err_to_storage_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
            return guard
                .save_vote(&vote)
                .map_err(|e| db_err_to_storage_err(ErrorSubject::Vote, ErrorVerb::Write, e));
        }
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let mut guard = lock_state(&state)?;
            guard.save_vote(&vote)
        })
        .await
        .map_err(|e| join_err_to_storage_err(ErrorSubject::Vote, ErrorVerb::Write, e))?
        .map_err(|e| db_err_to_storage_err(ErrorSubject::Vote, ErrorVerb::Write, e))
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        let guard = lock_state(&self.state)
            .map_err(|e| db_err_to_storage_err(ErrorSubject::Vote, ErrorVerb::Read, e))?;
        Ok(guard.meta.vote)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<C>,
    ) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = C::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let batch: Vec<C::Entry> = entries.into_iter().collect();
        let result = if self.inline_blocking {
            lock_state(&self.state).and_then(|mut guard| guard.append_entries(batch))
        } else {
            let state = Arc::clone(&self.state);
            tokio::task::spawn_blocking(move || {
                let mut guard = lock_state(&state)?;
                guard.append_entries(batch)
            })
            .await
            .map_err(|e| join_err_to_storage_err(ErrorSubject::Logs, ErrorVerb::Write, e))?
        };

        match result {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(err) => {
                let io_err = std::io::Error::other(err.to_string());
                callback.log_io_completed(Err(io_err));
                Err(db_err_to_storage_err(
                    ErrorSubject::Logs,
                    ErrorVerb::Write,
                    err,
                ))
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        if self.inline_blocking {
            let mut guard = lock_state(&self.state).map_err(|e| {
                db_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
            })?;
            return guard.truncate(log_id).map_err(|e| {
                db_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
            });
        }
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let mut guard = lock_state(&state)?;
            guard.truncate(log_id)
        })
        .await
        .map_err(|e| {
            join_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
        })?
        .map_err(|e| {
            db_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
        })
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        if self.inline_blocking {
            let mut guard = lock_state(&self.state).map_err(|e| {
                db_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
            })?;
            return guard.purge(log_id).map_err(|e| {
                db_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
            });
        }
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let mut guard = lock_state(&state)?;
            guard.purge(log_id)
        })
        .await
        .map_err(|e| {
            join_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
        })?
        .map_err(|e| {
            db_err_to_storage_err(ErrorSubject::LogIndex(log_id.index), ErrorVerb::Delete, e)
        })
    }
}

fn lock_state<C: RaftTypeConfig<NodeId = u64>>(
    state: &Arc<Mutex<WalState<C>>>,
) -> Result<std::sync::MutexGuard<'_, WalState<C>>, DBError> {
    state
        .lock()
        .map_err(|e| DBError::MutexPoisoned(e.to_string()))
}

fn db_err_to_storage_err(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    err: DBError,
) -> StorageError<u64> {
    StorageError::IO {
        source: StorageIOError::new(
            subject,
            verb,
            openraft::anyerror::AnyError::new(&std::io::Error::other(err.to_string())),
        ),
    }
}

fn join_err_to_storage_err(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    err: tokio::task::JoinError,
) -> StorageError<u64> {
    StorageError::IO {
        source: StorageIOError::new(
            subject,
            verb,
            openraft::anyerror::AnyError::new(&std::io::Error::other(err.to_string())),
        ),
    }
}

fn serialize_value<T: Serialize>(value: &T, label: &str) -> Result<Vec<u8>, DBError> {
    bincode::serialize(value)
        .map_err(|e| DBError::StorageError(format!("{label} serialize failed: {e}")))
}

fn deserialize_value<T: DeserializeOwned>(bytes: &[u8], label: &str) -> Result<T, DBError> {
    bincode::deserialize(bytes)
        .map_err(|e| DBError::Corrupted(format!("{label} deserialize failed: {e}")))
}

fn write_zero_range(file: &mut File, start: u64, len: u64) -> std::io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    let zeros = vec![0u8; ZERO_FILL_CHUNK.min(len as usize)];
    file.seek(SeekFrom::Start(start))?;
    let mut remaining = len;
    while remaining > 0 {
        let chunk = (zeros.len() as u64).min(remaining) as usize;
        file.write_all(&zeros[..chunk])?;
        remaining -= chunk as u64;
    }
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<(), DBError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn write_meta(dir: &Path, meta: &RaftWalMeta) -> Result<(), DBError> {
    let payload = serialize_value(meta, "raft WAL META")?;
    let crc = calculate_crc32(&payload);
    let mut bytes = Vec::with_capacity(payload.len() + FRAME_CRC_SIZE);
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&crc.to_be_bytes());

    let tmp_path = dir.join(META_TMP_FILE_NAME);
    let meta_path = dir.join(META_FILE_NAME);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        file.write_all(&bytes)?;
        file.flush()?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, &meta_path)?;
    sync_dir(dir)?;
    Ok(())
}

fn read_meta(dir: &Path) -> Result<RaftWalMeta, DBError> {
    let meta_path = dir.join(META_FILE_NAME);
    let bytes = fs::read(&meta_path)?;
    if bytes.len() < FRAME_CRC_SIZE {
        return Err(DBError::Corrupted("raft WAL META truncated".to_string()));
    }
    let body_len = bytes.len() - FRAME_CRC_SIZE;
    let expected_crc = u32::from_be_bytes(bytes[body_len..].try_into()?);
    verify_crc32(&bytes[..body_len], expected_crc)?;
    let meta: RaftWalMeta = deserialize_value(&bytes[..body_len], "raft WAL META")?;
    if meta.version != META_VERSION {
        return Err(DBError::Corrupted(format!(
            "unsupported raft WAL META version {}",
            meta.version
        )));
    }
    Ok(meta)
}

fn segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!("{segment_id:0SEGMENT_DIGITS$}{SEGMENT_EXT}"))
}

fn parse_segment_id(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(SEGMENT_EXT)?;
    if stem.len() != SEGMENT_DIGITS || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u64>().ok()
}

fn list_segments(dir: &Path) -> Result<Vec<u64>, DBError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            return Err(DBError::StorageError(format!(
                "non-UTF-8 entry in raft WAL directory: {}",
                entry.path().display()
            )));
        };
        if name_str == META_FILE_NAME || name_str == META_TMP_FILE_NAME {
            continue;
        }
        let Some(id) = parse_segment_id(name_str) else {
            return Err(DBError::StorageError(format!(
                "unexpected file in raft WAL directory: {name_str}"
            )));
        };
        if !entry.file_type()?.is_file() {
            return Err(DBError::StorageError(format!(
                "raft WAL entry is not a regular file: {name_str}"
            )));
        }
        ids.push(id);
    }
    ids.sort_unstable();
    Ok(ids)
}

fn delete_segments_below(dir: &Path, min_segment: u64) -> Result<(), DBError> {
    let mut removed = false;
    for seg_id in list_segments(dir)? {
        if seg_id < min_segment {
            fs::remove_file(segment_path(dir, seg_id))?;
            removed = true;
        }
    }
    if removed {
        sync_dir(dir)?;
    }
    Ok(())
}

fn encode_raw_frame(kind: u8, payload: &[u8]) -> Result<Vec<u8>, DBError> {
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| DBError::StorageError("raft WAL frame payload overflow".to_string()))?;
    let mut out = Vec::with_capacity(FRAME_HEADER_SIZE + payload.len() + FRAME_CRC_SIZE);
    out.extend_from_slice(WAL_MAGIC);
    out.push(kind);
    out.extend_from_slice(&payload_len.to_be_bytes());
    out.extend_from_slice(payload);
    let crc = calculate_crc32(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

fn has_valid_frame_after(tail: &[u8]) -> bool {
    let min_frame_size = FRAME_HEADER_SIZE + FRAME_CRC_SIZE;
    if tail.len() < min_frame_size {
        return false;
    }
    for pos in 0..=tail.len() - min_frame_size {
        if &tail[pos..pos + 4] != WAL_MAGIC {
            continue;
        }
        let kind = tail[pos + 4];
        if kind != KIND_ENTRY && kind != KIND_TRUNCATE {
            continue;
        }
        let Ok(len_bytes) = tail[pos + 5..pos + 9].try_into() else {
            continue;
        };
        let payload_len = u32::from_be_bytes(len_bytes) as usize;
        let Some(body_end) = pos
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|v| v.checked_add(payload_len))
        else {
            continue;
        };
        let Some(frame_end) = body_end.checked_add(FRAME_CRC_SIZE) else {
            continue;
        };
        if frame_end > tail.len() {
            continue;
        }
        let Ok(crc_bytes) = tail[body_end..frame_end].try_into() else {
            continue;
        };
        if verify_crc32(&tail[pos..body_end], u32::from_be_bytes(crc_bytes)).is_ok() {
            return true;
        }
    }
    false
}

fn decode_frame<E: DeserializeOwned>(kind: u8, payload: &[u8]) -> Result<DecodedFrame<E>, DBError> {
    match kind {
        KIND_ENTRY => {
            let entry: E = deserialize_value(payload, "raft WAL entry")?;
            Ok(DecodedFrame::Entry(entry))
        }
        KIND_TRUNCATE => {
            if payload.len() != TRUNCATE_PAYLOAD_LEN {
                return Err(DBError::Corrupted(
                    "invalid raft WAL TRUNCATE frame length".to_string(),
                ));
            }
            let from_index = u64::from_be_bytes(payload[0..8].try_into()?);
            Ok(DecodedFrame::Truncate(from_index))
        }
        other => Err(DBError::Corrupted(format!(
            "unknown raft WAL frame kind {other}"
        ))),
    }
}

fn recover_segment_bytes<E: DeserializeOwned>(
    segment_id: u64,
    bytes: &[u8],
    allow_torn_tail: bool,
) -> Result<RecoveredSegment<E>, DBError> {
    let mut frames = Vec::new();
    let mut offset = 0usize;

    while offset < bytes.len() {
        if bytes[offset] == 0 && bytes[offset..].iter().all(|&b| b == 0) {
            break;
        }
        let remaining = bytes.len() - offset;
        if remaining < FRAME_HEADER_SIZE {
            if allow_torn_tail {
                break;
            }
            return Err(DBError::Corrupted(format!(
                "truncated raft WAL header in segment {segment_id}"
            )));
        }
        let magic = &bytes[offset..offset + 4];
        let kind = bytes[offset + 4];
        let payload_len = usize::try_from(u32::from_be_bytes(
            bytes[offset + 5..offset + 9].try_into()?,
        ))
        .map_err(|_| DBError::Corrupted("raft WAL frame length exceeds usize".to_string()))?;
        let bad_header = magic != WAL_MAGIC || (kind != KIND_ENTRY && kind != KIND_TRUNCATE);
        let body_end = offset
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|v| v.checked_add(payload_len));
        let frame_end = body_end.and_then(|v| v.checked_add(FRAME_CRC_SIZE));
        let (body_end, frame_end) = match (bad_header, body_end, frame_end) {
            (false, Some(b), Some(e)) if e <= bytes.len() => (b, e),
            _ => {
                if allow_torn_tail && !has_valid_frame_after(&bytes[offset..]) {
                    break;
                }
                return Err(DBError::Corrupted(format!(
                    "corrupt raft WAL frame in segment {segment_id} at offset {offset}"
                )));
            }
        };
        let expected_crc = u32::from_be_bytes(bytes[body_end..frame_end].try_into()?);
        if verify_crc32(&bytes[offset..body_end], expected_crc).is_err() {
            if allow_torn_tail && !has_valid_frame_after(&bytes[offset..]) {
                break;
            }
            return Err(DBError::Corrupted(format!(
                "raft WAL CRC mismatch in segment {segment_id} at offset {offset}"
            )));
        }
        let frame = decode_frame(kind, &bytes[offset + FRAME_HEADER_SIZE..body_end])?;
        frames.push(frame);
        offset = frame_end;
    }

    Ok(RecoveredSegment {
        frames,
        valid_end: offset as u64,
    })
}

fn recover_segments<E: DeserializeOwned>(
    dir: &Path,
    min_segment: u64,
) -> Result<RecoveredWal<E>, DBError> {
    let segments: Vec<u64> = list_segments(dir)?
        .into_iter()
        .filter(|id| *id >= min_segment)
        .collect();
    let Some(&highest) = segments.last() else {
        return Ok(RecoveredWal {
            frames: Vec::new(),
            highest_segment: None,
            highest_segment_valid_end: 0,
        });
    };
    let mut frames = Vec::new();
    let mut highest_segment_valid_end = 0u64;
    for (idx, seg_id) in segments.iter().copied().enumerate() {
        let is_final = idx + 1 == segments.len();
        let bytes = fs::read(segment_path(dir, seg_id))?;
        let recovered = recover_segment_bytes(seg_id, &bytes, is_final)?;
        if is_final {
            highest_segment_valid_end = recovered.valid_end;
        }
        for frame in recovered.frames {
            frames.push((seg_id, frame));
        }
    }
    Ok(RecoveredWal {
        frames,
        highest_segment: Some(highest),
        highest_segment_valid_end,
    })
}

fn sanitize_tail(
    wal_path: &Path,
    valid_end: u64,
    preallocate_enabled: bool,
) -> Result<(), DBError> {
    if !wal_path.exists() {
        return Ok(());
    }
    let file_len = fs::metadata(wal_path)?.len();
    if file_len <= valid_end {
        return Ok(());
    }
    if !preallocate_enabled {
        let file = OpenOptions::new().write(true).open(wal_path)?;
        file.set_len(valid_end)?;
        file.sync_all()?;
        return Ok(());
    }
    let mut has_nonzero = false;
    {
        let mut reader = File::open(wal_path)?;
        reader.seek(SeekFrom::Start(valid_end))?;
        let mut buf = vec![0u8; ZERO_FILL_CHUNK.min((file_len - valid_end) as usize)];
        loop {
            let read = reader.read(&mut buf)?;
            if read == 0 {
                break;
            }
            if buf[..read].iter().any(|&b| b != 0) {
                has_nonzero = true;
                break;
            }
        }
    }
    if has_nonzero {
        let mut writer = OpenOptions::new().write(true).open(wal_path)?;
        write_zero_range(&mut writer, valid_end, file_len - valid_end)?;
        writer.flush()?;
        writer.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::config::StorageConfig;
    use crate::storage::manifest_codec::ManifestManager;
    use crate::storage::raft::network::RaftHttpNetwork;
    use crate::storage::raft::state_machine::KVStateMachine;
    use crate::storage::raft::types::TypeConfig;
    use crate::storage::recovermanager::wal::WALManager;
    use crate::storage::writemanager::write::WriteComponent;
    use openraft::impls::BasicNode;
    use openraft::storage::{RaftLogStorage, RaftLogStorageExt};
    use openraft::{Entry, EntryPayload, LeaderId, LogId, Raft, Vote};
    use std::time::Duration;
    use tokio::sync::RwLock;

    fn make_entry(term: u64, index: u64, data: Vec<u8>) -> Entry<TypeConfig> {
        Entry {
            log_id: LogId::new(LeaderId::new(term, 1), index),
            payload: EntryPayload::Normal(data),
        }
    }

    async fn append_batch(
        store: &mut SegmentedRaftLogStore<TypeConfig>,
        entries: Vec<Entry<TypeConfig>>,
    ) {
        store.blocking_append(entries).await.unwrap();
    }

    #[test]
    fn raft_wal_default_config_fails_closed_without_creating_dir() {
        let temp = tempfile::tempdir().unwrap();
        let wal_dir = temp.path().join("must_not_exist");
        let cfg = RaftWalConfig::default();
        assert!(!cfg.enabled);
        assert!(cfg.validate().is_ok());
        let err = SegmentedRaftLogStore::<TypeConfig>::open(&wal_dir, cfg);
        assert!(err.is_err());
        assert!(!wal_dir.exists());

        let bad_cfg = RaftWalConfig {
            enabled: true,
            segment_size: 0,
            preallocate_enabled: false,
            durability: DurabilityMode::Fsync,
            inline_blocking: false,
        };
        assert!(bad_cfg.validate().is_err());
    }

    #[tokio::test]
    async fn append_truncate_inclusive_purge_inclusive_and_reopen_roundtrip() {
        let temp = tempfile::tempdir().unwrap();
        let cfg = RaftWalConfig::enabled();
        let mut store = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();

        let vote = Vote::new(3, 7);
        store.save_vote(&vote).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));

        let entries = (1..=6)
            .map(|i| make_entry(1, i, format!("val-{i}").into_bytes()))
            .collect();
        append_batch(&mut store, entries).await;

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(state.last_log_id.map(|id| id.index), Some(6));

        let truncate_at = LogId::new(LeaderId::new(1, 1), 4);
        store.truncate(truncate_at).await.unwrap();
        let mut reader = store.get_log_reader().await;
        let remaining = reader.try_get_log_entries(1..=10).await.unwrap();
        assert_eq!(
            remaining.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        let extra = vec![
            make_entry(2, 4, b"new-4".to_vec()),
            make_entry(2, 5, b"new-5".to_vec()),
        ];
        append_batch(&mut store, extra).await;

        let purge_at = LogId::new(LeaderId::new(2, 1), 5);
        store.purge(purge_at).await.unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(purge_at));
        assert_eq!(state.last_log_id, Some(purge_at));
        assert!(store.try_get_log_entries(1..=10).await.unwrap().is_empty());

        drop(reader);
        drop(store);

        let mut reopened = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();
        reopened.verify_wal().unwrap();
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(purge_at));
        assert_eq!(state.last_log_id, Some(purge_at));
        assert!(reopened.try_get_log_entries(1..=10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn preallocated_zero_tail_torn_tail_and_mid_log_corruption_fail_closed() {
        let temp = tempfile::tempdir().unwrap();
        let cfg = RaftWalConfig {
            enabled: true,
            segment_size: 256,
            preallocate_enabled: true,
            durability: DurabilityMode::Fsync,
            inline_blocking: false,
        };
        let mut store = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();
        for i in 1..=8 {
            append_batch(&mut store, vec![make_entry(1, i, vec![b'x'; 80])]).await;
        }
        store.verify_wal().unwrap();
        drop(store);

        let segments = list_segments(temp.path()).unwrap();
        assert!(segments.len() >= 2);
        let final_seg = *segments.last().unwrap();
        let final_path = segment_path(temp.path(), final_seg);
        let mut final_bytes = fs::read(&final_path).unwrap();
        let valid_end = final_bytes
            .iter()
            .rposition(|&b| b != 0)
            .map(|p| p + 1)
            .unwrap();
        final_bytes[valid_end] = 0xAA;
        fs::write(&final_path, &final_bytes).unwrap();

        let reopened = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();
        reopened.verify_wal().unwrap();
        let sanitized = fs::read(&final_path).unwrap();
        assert_eq!(sanitized[valid_end], 0);
        drop(reopened);

        let non_final_seg = segments[0];
        let non_final_path = segment_path(temp.path(), non_final_seg);
        let mut corrupted = fs::read(&non_final_path).unwrap();
        corrupted[10] ^= 0xFF;
        fs::write(&non_final_path, &corrupted).unwrap();
        let snapshot_before = fs::read(&non_final_path).unwrap();

        let err = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg);
        assert!(matches!(err, Err(DBError::Corrupted(_))));
        assert_eq!(fs::read(&non_final_path).unwrap(), snapshot_before);
    }

    #[tokio::test]
    async fn randomized_differential_model_matches_openraft_wal_across_reopens() {
        for prealloc in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let cfg = RaftWalConfig {
                enabled: true,
                segment_size: 220,
                preallocate_enabled: prealloc,
                durability: DurabilityMode::Fsync,
                inline_blocking: false,
            };
            let mut store = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();
            let mut model_entries: BTreeMap<u64, Entry<TypeConfig>> = BTreeMap::new();
            let mut model_purged: Option<LogId<u64>> = None;
            let mut model_vote: Option<Vote<u64>> = None;
            let mut next_index = 1u64;
            let mut seed = if prealloc { 0x9E37_79B9_7F4A_7C15u64 } else { 0xD1B5_4A32_D192_ED03u64 };

            let mut next_rand = || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed
            };

            for step in 0..80 {
                let op = next_rand() % 5;
                match op {
                    0 | 1 => {
                        let count = (next_rand() % 3) + 1;
                        let term = (step / 10) as u64 + 1;
                        let mut batch = Vec::new();
                        for _ in 0..count {
                            let len = (next_rand() % 40) as usize + 8;
                            let entry = make_entry(term, next_index, vec![(next_index % 251) as u8; len]);
                            model_entries.insert(next_index, entry.clone());
                            batch.push(entry);
                            next_index += 1;
                        }
                        append_batch(&mut store, batch).await;
                    }
                    2 => {
                        if let Some((&first, _)) = model_entries.first_key_value() {
                            let last = *model_entries.last_key_value().unwrap().0;
                            let span = last - first + 1;
                            let cut = first + (next_rand() % span);
                            let cut_id = model_entries.get(&cut).unwrap().log_id;
                            store.truncate(cut_id).await.unwrap();
                            let _ = model_entries.split_off(&cut);
                            next_index = cut;
                        }
                    }
                    3 => {
                        if let Some((&first, _)) = model_entries.first_key_value() {
                            let last = *model_entries.last_key_value().unwrap().0;
                            let span = last - first + 1;
                            let purge_idx = first + (next_rand() % span);
                            let purge_id = model_entries.get(&purge_idx).unwrap().log_id;
                            store.purge(purge_id).await.unwrap();
                            model_purged = Some(purge_id);
                            model_entries = model_entries.split_off(&(purge_idx + 1));
                        }
                    }
                    _ => {
                        let vote = Vote::new((next_rand() % 20) + 1, (next_rand() % 5) + 1);
                        store.save_vote(&vote).await.unwrap();
                        model_vote = Some(vote);
                    }
                }

                if step % 9 == 0 {
                    drop(store);
                    store = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();
                    store.verify_wal().unwrap();
                }

                assert_eq!(store.read_vote().await.unwrap(), model_vote);
                let state = store.get_log_state().await.unwrap();
                let expected_last = model_entries
                    .values()
                    .next_back()
                    .map(|e| e.log_id)
                    .or(model_purged);
                assert_eq!(state.last_purged_log_id, model_purged);
                assert_eq!(state.last_log_id, expected_last);
                let actual = store.try_get_log_entries(..).await.unwrap();
                let expected: Vec<_> = model_entries.values().cloned().collect();
                assert_eq!(actual, expected);
            }
        }
    }

    #[tokio::test]
    async fn plugs_into_openraft_type_config_single_node() {
        let dir = tempfile::tempdir().unwrap();
        let wal_dir = dir.path().join("kv_wal");
        tokio::fs::create_dir_all(&wal_dir).await.unwrap();
        let dummy_wal = Arc::new(WALManager::new(wal_dir, 1024 * 1024).await.unwrap());
        let wc = Arc::new(RwLock::new(WriteComponent::new(
            dir.path().join("sstable"),
            dummy_wal,
            Arc::new(
                ManifestManager::load_or_create(dir.path().join("MANIFEST"))
                    .await
                    .unwrap(),
            ),
            0,
            Arc::new(StorageConfig::default()),
        )));

        let log_store = SegmentedRaftLogStore::<TypeConfig>::open(
            dir.path().join("raft_wal"),
            RaftWalConfig::enabled(),
        )
        .unwrap();
        let state_machine = KVStateMachine::new(wc);
        let network = RaftHttpNetwork::new(vec![]);
        let raft_config = Arc::new(
            openraft::Config {
                cluster_name: "wasm-kv-wal-test".to_string(),
                ..Default::default()
            }
            .validate()
            .unwrap(),
        );

        let raft = Raft::new(1, raft_config, network, log_store.clone(), state_machine)
            .await
            .unwrap();
        let mut nodes = BTreeMap::new();
        nodes.insert(1, BasicNode::default());
        raft.initialize(nodes).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        raft.client_write(b"segmented-wal-entry".to_vec())
            .await
            .unwrap();
        log_store.verify_wal().unwrap();
        raft.shutdown().await.unwrap();
    }

    #[test]
    fn durability_mode_defaults_to_fsync() {
        assert_eq!(DurabilityMode::default(), DurabilityMode::Fsync);
        assert_eq!(RaftWalConfig::default().durability, DurabilityMode::Fsync);
        assert_eq!(RaftWalConfig::enabled().durability, DurabilityMode::Fsync);
        assert_eq!(
            RaftWalConfig::enabled()
                .with_durability(DurabilityMode::QuorumMemory)
                .durability,
            DurabilityMode::QuorumMemory
        );
    }

    #[tokio::test]
    async fn quorum_memory_write_flush_durable_and_vote_reopen() {
        let temp = tempfile::tempdir().unwrap();
        let cfg = RaftWalConfig::enabled().with_durability(DurabilityMode::QuorumMemory);
        let mut store = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();

        let vote = Vote::new(5, 2);
        store.save_vote(&vote).await.unwrap();
        let entries: Vec<_> = (1..=10)
            .map(|i| make_entry(2, i, format!("qm-{i}").into_bytes()))
            .collect();
        append_batch(&mut store, entries.clone()).await;
        store.flush_durable().unwrap();
        drop(store);

        let mut reopened = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();
        reopened.verify_wal().unwrap();
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));
        assert_eq!(reopened.try_get_log_entries(1..=10).await.unwrap(), entries);
    }

    #[tokio::test]
    async fn inline_blocking_raft_wal_defaults_false_and_works_without_tokio_spawn() {
        assert!(!RaftWalConfig::default().inline_blocking);
        assert!(!RaftWalConfig::enabled().inline_blocking);

        let temp = tempfile::tempdir().unwrap();
        let cfg = RaftWalConfig::enabled().with_inline_blocking(true);
        assert!(cfg.inline_blocking);

        let mut store = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).unwrap();
        let vote = Vote::new(2, 1);
        store.save_vote(&vote).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));

        let entries = (1..=4)
            .map(|i| make_entry(2, i, format!("inline-{i}").into_bytes()))
            .collect();
        append_batch(&mut store, entries).await;
        assert_eq!(
            store.get_log_state().await.unwrap().last_log_id.map(|id| id.index),
            Some(4)
        );

        store.truncate(LogId::new(LeaderId::new(2, 1), 3)).await.unwrap();
        assert_eq!(
            store
                .try_get_log_entries(1..=10)
                .await
                .unwrap()
                .iter()
                .map(|e| e.log_id.index)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );

        let purge_at = LogId::new(LeaderId::new(2, 1), 2);
        store.purge(purge_at).await.unwrap();
        assert_eq!(
            store.get_log_state().await.unwrap().last_purged_log_id,
            Some(purge_at)
        );
        assert!(store.try_get_log_entries(1..=10).await.unwrap().is_empty());
    }
}
