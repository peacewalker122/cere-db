use std::collections::BTreeMap;
use std::fs;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use openraft::storage::{LogFlushed, RaftLogStorage};
use openraft::{
    ErrorSubject, ErrorVerb, LogId, LogState, OptionalSend, RaftLogId, RaftLogReader,
    RaftTypeConfig, StorageError, StorageIOError, Vote,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::DBError;
use crate::storage::checksum::{calculate_crc32, verify_crc32};
use crate::storage::wal_framing::{self, FRAME_CRC_SIZE, WalSegmentWriter};

const WAL_MAGIC: &[u8; 4] = b"RFWL";
const SEGMENT_EXT: &str = ".rlog";
const META_FILE_NAME: &str = "META";
const META_TMP_FILE_NAME: &str = "META.tmp";
const META_IGNORE: [&str; 2] = [META_FILE_NAME, META_TMP_FILE_NAME];
const META_VERSION: u32 = 1;
const DEFAULT_SEGMENT_SIZE: u64 = 16 * 1024 * 1024;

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
            ..Self::default()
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
        if self.enabled && self.segment_size == 0 {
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

struct RecoveredWal<E> {
    frames: Vec<(u64, DecodedFrame<E>)>,
    highest_segment: Option<u64>,
    highest_segment_valid_end: u64,
}

fn open_active_segment(
    dir: &Path,
    segment_id: u64,
    write_offset: u64,
    config: RaftWalConfig,
) -> Result<WalSegmentWriter, DBError> {
    WalSegmentWriter::open(
        dir,
        segment_id,
        SEGMENT_EXT,
        write_offset,
        config.segment_size,
        config.preallocate_enabled,
        config.durability == DurabilityMode::Fsync,
    )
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
    active_file: WalSegmentWriter,
}

impl<C> WalState<C>
where
    C: RaftTypeConfig<NodeId = u64>,
    C::Entry: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn ensure_active_segment(&mut self, incoming_len: usize) -> Result<u64, DBError> {
        let offset = self.active_file.write_offset();
        let needs_rotate = offset > 0
            && (offset >= self.config.segment_size
                || offset.saturating_add(incoming_len as u64) > self.config.segment_size);
        if needs_rotate {
            let next_seg = self
                .meta
                .active_segment
                .checked_add(1)
                .ok_or_else(|| DBError::StorageError("raft WAL segment id overflow".to_string()))?;
            let next_file = open_active_segment(&self.dir, next_seg, 0, self.config)?;
            let mut next_meta = self.meta.clone();
            next_meta.active_segment = next_seg;
            write_meta(&self.dir, &next_meta)?;
            self.meta = next_meta;
            self.active_file = next_file;
        }
        Ok(self.active_file.segment_id())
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
            wal_framing::encode_frame_with(
                &mut encoded,
                WAL_MAGIC,
                KIND_ENTRY,
                payload.len(),
                "raft WAL frame payload overflow",
                |buf| buf.extend_from_slice(&payload),
            )?;
        }
        let seg_id = self.ensure_active_segment(encoded.len())?;
        self.active_file
            .append_bytes(&encoded, "raft WAL segment size overflow")?;
        for entry in batch {
            let index = entry.get_log_id().index;
            self.entries.insert(index, entry);
            self.entry_segments.insert(index, seg_id);
        }
        Ok(())
    }

    fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), DBError> {
        let frame = wal_framing::encode_frame(
            WAL_MAGIC,
            KIND_TRUNCATE,
            &log_id.index.to_be_bytes(),
            "raft WAL frame payload overflow",
        )?;
        self.ensure_active_segment(frame.len())?;
        self.active_file
            .append_bytes(&frame, "raft WAL segment size overflow")?;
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
        if log_id.index == u64::MAX {
            self.entries.clear();
            self.entry_segments.clear();
        } else {
            let keep_from = log_id.index + 1;
            self.entries = self.entries.split_off(&keep_from);
            self.entry_segments = self.entry_segments.split_off(&keep_from);
        }
        wal_framing::delete_segments_below(
            &self.dir,
            SEGMENT_EXT,
            &META_IGNORE,
            new_min_segment,
            "raft WAL",
        )?;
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

        let mut meta = if dir.join(META_FILE_NAME).exists() {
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
            wal_framing::sanitize_tail(
                &segment_path(&dir, active_segment),
                active_valid_end,
                config.preallocate_enabled,
            )?;
        }

        let active_file = open_active_segment(&dir, active_segment, active_valid_end, config)?;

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
        guard.active_file.sync_all()?;
        wal_framing::sync_dir(&guard.dir)?;
        Ok(())
    }

    async fn run_blocking_raw<F>(
        &self,
        subject: ErrorSubject<u64>,
        verb: ErrorVerb,
        op: F,
    ) -> Result<Result<(), DBError>, StorageError<u64>>
    where
        F: FnOnce(&mut WalState<C>) -> Result<(), DBError> + Send + 'static,
    {
        if self.inline_blocking {
            let mut guard = lock_state(&self.state).map_err(|e| to_storage_err(subject, verb, e))?;
            return Ok(op(&mut guard));
        }
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let mut guard = lock_state(&state)?;
            op(&mut guard)
        })
        .await
        .map_err(|e| to_storage_err(subject, verb, e))
    }

    async fn run_blocking<F>(
        &self,
        subject: ErrorSubject<u64>,
        verb: ErrorVerb,
        op: F,
    ) -> Result<(), StorageError<u64>>
    where
        F: FnOnce(&mut WalState<C>) -> Result<(), DBError> + Send + 'static,
    {
        self.run_blocking_raw(subject.clone(), verb, op)
            .await?
            .map_err(|e| to_storage_err(subject, verb, e))
    }
}

fn read_entries_from_state<C, RB>(
    state: &Arc<Mutex<WalState<C>>>,
    range: RB,
) -> Result<Vec<C::Entry>, StorageError<u64>>
where
    C: RaftTypeConfig<NodeId = u64>,
    C::Entry: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    RB: RangeBounds<u64>,
{
    let guard =
        lock_state(state).map_err(|e| to_storage_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
    Ok(guard.get_entries(range))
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
        read_entries_from_state(&self.state, range)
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
        read_entries_from_state(&self.state, range)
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
            .map_err(|e| to_storage_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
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
        self.run_blocking(ErrorSubject::Vote, ErrorVerb::Write, move |guard| {
            guard.save_vote(&vote)
        })
        .await
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        let guard = lock_state(&self.state)
            .map_err(|e| to_storage_err(ErrorSubject::Vote, ErrorVerb::Read, e))?;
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
        let result = self
            .run_blocking_raw(ErrorSubject::Logs, ErrorVerb::Write, move |guard| {
                guard.append_entries(batch)
            })
            .await?;

        match result {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(err) => {
                callback.log_io_completed(Err(std::io::Error::other(err.to_string())));
                Err(to_storage_err(ErrorSubject::Logs, ErrorVerb::Write, err))
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        self.run_blocking(
            ErrorSubject::LogIndex(log_id.index),
            ErrorVerb::Delete,
            move |guard| guard.truncate(log_id),
        )
        .await
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        self.run_blocking(
            ErrorSubject::LogIndex(log_id.index),
            ErrorVerb::Delete,
            move |guard| guard.purge(log_id),
        )
        .await
    }
}

fn lock_state<C: RaftTypeConfig<NodeId = u64>>(
    state: &Arc<Mutex<WalState<C>>>,
) -> Result<MutexGuard<'_, WalState<C>>, DBError> {
    state
        .lock()
        .map_err(|e| DBError::MutexPoisoned(e.to_string()))
}

fn to_storage_err(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    err: impl std::fmt::Display,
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

fn write_meta(dir: &Path, meta: &RaftWalMeta) -> Result<(), DBError> {
    let payload = serialize_value(meta, "raft WAL META")?;
    let crc = calculate_crc32(&payload);
    let mut bytes = Vec::with_capacity(payload.len() + FRAME_CRC_SIZE);
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&crc.to_be_bytes());
    wal_framing::atomic_write_file(dir, META_TMP_FILE_NAME, META_FILE_NAME, &bytes)
}

fn read_meta(dir: &Path) -> Result<RaftWalMeta, DBError> {
    let bytes = fs::read(dir.join(META_FILE_NAME))?;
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
    wal_framing::segment_path(dir, segment_id, SEGMENT_EXT)
}

#[cfg(test)]
fn list_segments(dir: &Path) -> Result<Vec<u64>, DBError> {
    wal_framing::list_segments(dir, SEGMENT_EXT, &META_IGNORE, "raft WAL")
}

fn is_known_kind(kind: u8) -> bool {
    kind == KIND_ENTRY || kind == KIND_TRUNCATE
}

fn decode_frame<E: DeserializeOwned>(kind: u8, payload: &[u8]) -> Result<DecodedFrame<E>, DBError> {
    match kind {
        KIND_ENTRY => Ok(DecodedFrame::Entry(deserialize_value(
            payload,
            "raft WAL entry",
        )?)),
        KIND_TRUNCATE => {
            if payload.len() != TRUNCATE_PAYLOAD_LEN {
                return Err(DBError::Corrupted(
                    "invalid raft WAL TRUNCATE frame length".to_string(),
                ));
            }
            Ok(DecodedFrame::Truncate(u64::from_be_bytes(
                payload[0..8].try_into()?,
            )))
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
) -> Result<(Vec<(u64, DecodedFrame<E>)>, u64), DBError> {
    let mut frames = Vec::new();
    let label = format!("raft WAL segment {segment_id}");
    let valid_end = wal_framing::scan_frames(
        bytes,
        WAL_MAGIC,
        allow_torn_tail,
        true,
        &label,
        |kind, _| is_known_kind(kind),
        |kind, _| is_known_kind(kind),
        |kind, payload, _| {
            frames.push((segment_id, decode_frame(kind, payload)?));
            Ok(())
        },
    )?;
    Ok((frames, valid_end as u64))
}

fn recover_segments<E: DeserializeOwned>(
    dir: &Path,
    min_segment: u64,
) -> Result<RecoveredWal<E>, DBError> {
    let (frames, highest_segment, highest_segment_valid_end) = wal_framing::recover_segment_files(
        dir,
        SEGMENT_EXT,
        &META_IGNORE,
        min_segment,
        "raft WAL",
        recover_segment_bytes,
    )?;
    Ok(RecoveredWal {
        frames,
        highest_segment,
        highest_segment_valid_end,
    })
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

    fn make_entries(
        term: u64,
        range: std::ops::RangeInclusive<u64>,
        prefix: &str,
    ) -> Vec<Entry<TypeConfig>> {
        range
            .map(|i| make_entry(term, i, format!("{prefix}-{i}").into_bytes()))
            .collect()
    }

    fn open_store(dir: &Path, cfg: RaftWalConfig) -> SegmentedRaftLogStore<TypeConfig> {
        SegmentedRaftLogStore::<TypeConfig>::open(dir, cfg).unwrap()
    }

    async fn append_batch(
        store: &mut SegmentedRaftLogStore<TypeConfig>,
        entries: Vec<Entry<TypeConfig>>,
    ) {
        store.blocking_append(entries).await.unwrap();
    }

    async fn assert_log_state(
        store: &mut SegmentedRaftLogStore<TypeConfig>,
        expected_purged: Option<LogId<u64>>,
        expected_last: Option<LogId<u64>>,
    ) {
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, expected_purged);
        assert_eq!(state.last_log_id, expected_last);
    }

    #[test]
    fn raft_wal_default_config_fails_closed_without_creating_dir() {
        let temp = tempfile::tempdir().unwrap();
        let wal_dir = temp.path().join("must_not_exist");
        let cfg = RaftWalConfig::default();
        assert!(!cfg.enabled);
        assert!(cfg.validate().is_ok());
        assert!(SegmentedRaftLogStore::<TypeConfig>::open(&wal_dir, cfg).is_err());
        assert!(!wal_dir.exists());

        let bad_cfg = RaftWalConfig {
            enabled: true,
            segment_size: 0,
            ..RaftWalConfig::default()
        };
        assert!(bad_cfg.validate().is_err());
    }

    #[tokio::test]
    async fn append_truncate_inclusive_purge_inclusive_and_reopen_roundtrip() {
        let temp = tempfile::tempdir().unwrap();
        let cfg = RaftWalConfig::enabled();
        let mut store = open_store(temp.path(), cfg);

        let vote = Vote::new(3, 7);
        store.save_vote(&vote).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));

        append_batch(&mut store, make_entries(1, 1..=6, "val")).await;
        assert_log_state(&mut store, None, Some(LogId::new(LeaderId::new(1, 1), 6))).await;

        store
            .truncate(LogId::new(LeaderId::new(1, 1), 4))
            .await
            .unwrap();
        let mut reader = store.get_log_reader().await;
        let remaining = reader.try_get_log_entries(1..=10).await.unwrap();
        assert_eq!(
            remaining.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        append_batch(&mut store, make_entries(2, 4..=5, "new")).await;
        let purge_at = LogId::new(LeaderId::new(2, 1), 5);
        store.purge(purge_at).await.unwrap();
        assert_log_state(&mut store, Some(purge_at), Some(purge_at)).await;
        assert!(store.try_get_log_entries(1..=10).await.unwrap().is_empty());

        drop(reader);
        drop(store);

        let mut reopened = open_store(temp.path(), cfg);
        reopened.verify_wal().unwrap();
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));
        assert_log_state(&mut reopened, Some(purge_at), Some(purge_at)).await;
        assert!(reopened.try_get_log_entries(1..=10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn preallocated_zero_tail_torn_tail_and_mid_log_corruption_fail_closed() {
        let temp = tempfile::tempdir().unwrap();
        let cfg = RaftWalConfig {
            enabled: true,
            segment_size: 256,
            preallocate_enabled: true,
            ..RaftWalConfig::default()
        };
        let mut store = open_store(temp.path(), cfg);
        for i in 1..=8 {
            append_batch(&mut store, vec![make_entry(1, i, vec![b'x'; 80])]).await;
        }
        store.verify_wal().unwrap();
        drop(store);

        let segments = list_segments(temp.path()).unwrap();
        assert!(segments.len() >= 2);
        let final_path = segment_path(temp.path(), *segments.last().unwrap());
        let mut final_bytes = fs::read(&final_path).unwrap();
        let valid_end = final_bytes
            .iter()
            .rposition(|&b| b != 0)
            .map(|p| p + 1)
            .unwrap();
        final_bytes[valid_end] = 0xAA;
        fs::write(&final_path, &final_bytes).unwrap();

        let reopened = open_store(temp.path(), cfg);
        reopened.verify_wal().unwrap();
        assert_eq!(fs::read(&final_path).unwrap()[valid_end], 0);
        drop(reopened);

        let non_final_path = segment_path(temp.path(), segments[0]);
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
                ..RaftWalConfig::default()
            };
            let mut store = open_store(temp.path(), cfg);
            let mut model_entries: BTreeMap<u64, Entry<TypeConfig>> = BTreeMap::new();
            let mut model_purged: Option<LogId<u64>> = None;
            let mut model_vote: Option<Vote<u64>> = None;
            let mut next_index = 1u64;
            let mut seed = if prealloc {
                0x9E37_79B9_7F4A_7C15u64
            } else {
                0xD1B5_4A32_D192_ED03u64
            };
            let mut next_rand = || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed
            };

            for step in 0..80 {
                match next_rand() % 5 {
                    0 | 1 => {
                        let count = (next_rand() % 3) + 1;
                        let term = (step / 10) as u64 + 1;
                        let mut batch = Vec::new();
                        for _ in 0..count {
                            let len = (next_rand() % 40) as usize + 8;
                            let entry =
                                make_entry(term, next_index, vec![(next_index % 251) as u8; len]);
                            model_entries.insert(next_index, entry.clone());
                            batch.push(entry);
                            next_index += 1;
                        }
                        append_batch(&mut store, batch).await;
                    }
                    2 => {
                        if let Some((&first, _)) = model_entries.first_key_value() {
                            let last = *model_entries.last_key_value().unwrap().0;
                            let cut = first + (next_rand() % (last - first + 1));
                            store.truncate(model_entries[&cut].log_id).await.unwrap();
                            let _ = model_entries.split_off(&cut);
                            next_index = cut;
                        }
                    }
                    3 => {
                        if let Some((&first, _)) = model_entries.first_key_value() {
                            let last = *model_entries.last_key_value().unwrap().0;
                            let purge_idx = first + (next_rand() % (last - first + 1));
                            let purge_id = model_entries[&purge_idx].log_id;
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
                    store = open_store(temp.path(), cfg);
                    store.verify_wal().unwrap();
                }

                assert_eq!(store.read_vote().await.unwrap(), model_vote);
                let expected_last = model_entries
                    .values()
                    .next_back()
                    .map(|e| e.log_id)
                    .or(model_purged);
                assert_log_state(&mut store, model_purged, expected_last).await;
                let expected: Vec<_> = model_entries.values().cloned().collect();
                assert_eq!(store.try_get_log_entries(..).await.unwrap(), expected);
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

        let log_store = open_store(&dir.path().join("raft_wal"), RaftWalConfig::enabled());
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
        let mut store = open_store(temp.path(), cfg);

        let vote = Vote::new(5, 2);
        store.save_vote(&vote).await.unwrap();
        let entries = make_entries(2, 1..=10, "qm");
        append_batch(&mut store, entries.clone()).await;
        store.flush_durable().unwrap();
        drop(store);

        let mut reopened = open_store(temp.path(), cfg);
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

        let mut store = open_store(temp.path(), cfg);
        let vote = Vote::new(2, 1);
        store.save_vote(&vote).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));

        append_batch(&mut store, make_entries(2, 1..=4, "inline")).await;
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .map(|id| id.index),
            Some(4)
        );

        store
            .truncate(LogId::new(LeaderId::new(2, 1), 3))
            .await
            .unwrap();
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
