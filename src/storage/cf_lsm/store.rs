use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::{self, JoinHandle};

use crate::error::DBError;
use crate::storage::btree::SQL_ROOT_MARKER;
use crate::storage::cf_lsm::cache::{
    BlockCacheKey, BlockCacheMetrics, ClockRingBlockCache, NoopBlockCache, SstableBlockCache,
    estimate_records_bytes,
};
use crate::storage::cf_lsm::compaction::{
    apply_compaction_to_manifest, cf_dir, cleanup_compaction_inputs,
    compact_cf_if_needed_with_cache, execute_compaction_io, invalidate_compaction_inputs,
    plan_next_compaction, sstable_path,
};
use crate::storage::cf_lsm::manifest::{
    CfManifest, ManifestData, load_manifest, manifest_temp_path, save_manifest_atomic,
};
use crate::storage::cf_lsm::sstable::{
    CfSSTableMeta, SstableRangeIter, WrittenCachePayload, get_from_sstable_cached, verify_sstable,
    write_sstable_with_cache,
};
use crate::storage::cf_lsm::wal::{self, ActiveWalFile, WalOp};
use crate::storage::cf_lsm::{
    BackgroundMaintenanceMetrics, CATALOG_CF_ID, CF_LSM_ROOT_MARKER, CfId, CfLsmConfig,
    CfLsmSnapshot, CfLsmStats, CfStats,
};
use crate::storage::record::{MemtableRecord, RecordType};
use crate::storage::wal_framing::{
    self, SEGMENT_DIGITS, delete_segments_below, parse_fixed_digit_id, sync_dir, sync_parent_dir,
};

const WAL_DIR: &str = "wal";
const WAL_EXT: &str = ".log";
const SSTABLE_DIR: &str = "sstable";
const LOCK_FILE: &str = "LOCK";
const CF_PREFIX: &str = "cf-";
const LEVEL_PREFIX: &str = "level-";
const SST_PREFIX: &str = "sstable-";

const FOREIGN_ARTIFACTS: [&str; 6] = [
    SQL_ROOT_MARKER,
    "EXPERIMENTAL-WAL-VALUES",
    "CURRENT",
    "NEXT-GENERATION",
    "generations",
    "catalog.db",
];

#[derive(Debug, Default)]
pub struct CfLsmTxn {
    created_cfs: BTreeSet<CfId>,
    dropped_cfs: BTreeSet<CfId>,
    writes: BTreeMap<CfId, BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
}

impl CfLsmTxn {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create_cf(&mut self, cf_id: CfId) {
        self.dropped_cfs.remove(&cf_id);
        self.created_cfs.insert(cf_id);
    }

    pub fn drop_cf(&mut self, cf_id: CfId) {
        self.created_cfs.remove(&cf_id);
        self.writes.remove(&cf_id);
        self.dropped_cfs.insert(cf_id);
    }

    pub fn put(&mut self, cf_id: CfId, key: Vec<u8>, value: Vec<u8>) {
        self.writes
            .entry(cf_id)
            .or_default()
            .insert(key, Some(value));
    }

    pub fn delete(&mut self, cf_id: CfId, key: Vec<u8>) {
        self.writes.entry(cf_id).or_default().insert(key, None);
    }

    pub fn is_empty(&self) -> bool {
        self.created_cfs.is_empty() && self.dropped_cfs.is_empty() && self.writes.is_empty()
    }
}

#[derive(Default)]
struct CfMemtable {
    entries: BTreeMap<Vec<u8>, MemtableRecord>,
    bytes: usize,
    min_wal_segment: Option<u64>,
}

impl CfMemtable {
    fn apply(&mut self, key: Vec<u8>, record: MemtableRecord, segment_id: u64) {
        if self.min_wal_segment.is_none() {
            self.min_wal_segment = Some(segment_id);
        }
        let added = key.len() + record.value.len();
        if let Some(prev) = self.entries.insert(key.clone(), record) {
            self.bytes = self
                .bytes
                .saturating_sub(key.len() + prev.value.len())
                .saturating_add(added);
        } else {
            self.bytes = self.bytes.saturating_add(added);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
        self.min_wal_segment = None;
    }

    fn snapshot_records(&self) -> Vec<(Vec<u8>, MemtableRecord)> {
        self.entries
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

struct FrozenMemtable {
    id: u64,
    cf_id: CfId,
    entries: BTreeMap<Vec<u8>, MemtableRecord>,
    max_seq: u64,
    min_wal_segment: u64,
}

#[derive(Clone)]
struct FrozenCheckpoint {
    id: u64,
    items: Vec<Arc<FrozenMemtable>>,
    committed_sequence: u64,
    pending_dropped_cfs: Vec<CfId>,
}

struct LsmState {
    manifest: ManifestData,
    persisted_committed_sequence: u64,
    memtables: BTreeMap<CfId, CfMemtable>,
    frozen_memtables: BTreeMap<CfId, VecDeque<Arc<FrozenMemtable>>>,
    next_frozen_id: u64,
    pending_checkpoints: VecDeque<FrozenCheckpoint>,
    next_checkpoint_id: u64,
    pending_dropped_cfs: BTreeSet<CfId>,
}

#[derive(Default)]
struct WorkerControl {
    shutdown: bool,
    busy: bool,
    work_epoch: u64,
    processed_epoch: u64,
    progress_seq: u64,
    last_error: Option<DBError>,
}

#[derive(Default)]
struct BackgroundMetricsAtomic {
    flushes: AtomicU64,
    compactions: AtomicU64,
    wal_reclaims: AtomicU64,
}

struct BackgroundContext {
    root: PathBuf,
    wal_dir: PathBuf,
    config: CfLsmConfig,
    state: Arc<RwLock<LsmState>>,
    cache: Arc<dyn SstableBlockCache>,
    manifest_io_lock: Arc<Mutex<()>>,
    control: Arc<(Mutex<WorkerControl>, Condvar)>,
    metrics: Arc<BackgroundMetricsAtomic>,
}

struct FlushedSstable {
    cf_id: CfId,
    frozen_id: Option<u64>,
    max_seq: u64,
    meta: CfSSTableMeta,
    cached: Option<WrittenCachePayload>,
}

struct PendingSstableWrite {
    cf_id: CfId,
    frozen_id: Option<u64>,
    records: Vec<(Vec<u8>, MemtableRecord)>,
    max_seq: u64,
    file_id: u64,
}

pub struct CfLsmStore {
    root: PathBuf,
    wal_dir: PathBuf,
    config: CfLsmConfig,
    state: Arc<RwLock<LsmState>>,
    cache: Arc<dyn SstableBlockCache>,
    manifest_io_lock: Arc<Mutex<()>>,
    next_txn_id: u64,
    active_wal_offset: u64,
    active_wal: Option<ActiveWalFile>,
    bg_control: Option<Arc<(Mutex<WorkerControl>, Condvar)>>,
    bg_ctx: Option<Arc<BackgroundContext>>,
    bg_metrics: Arc<BackgroundMetricsAtomic>,
    bg_worker: Option<JoinHandle<()>>,
    _lock_file: File,
}

fn lock_read(lock: &RwLock<LsmState>) -> Result<RwLockReadGuard<'_, LsmState>, DBError> {
    lock.read()
        .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))
}

fn lock_write(lock: &RwLock<LsmState>) -> Result<RwLockWriteGuard<'_, LsmState>, DBError> {
    lock.write()
        .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))
}

fn lock_mutex<'a, T>(lock: &'a Mutex<T>, label: &str) -> Result<MutexGuard<'a, T>, DBError> {
    lock.lock()
        .map_err(|_| DBError::MutexPoisoned(format!("{label} poisoned")))
}

fn wait_cvar<'a>(
    cvar: &Condvar,
    guard: MutexGuard<'a, WorkerControl>,
) -> Result<MutexGuard<'a, WorkerControl>, DBError> {
    cvar.wait(guard)
        .map_err(|_| DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string()))
}

fn populate_cache_from_write(
    cache: &dyn SstableBlockCache,
    cf_id: CfId,
    file_id: u64,
    cached: Option<WrittenCachePayload>,
) {
    let Some((meta, blocks)) = cached else {
        return;
    };
    cache.insert_meta(cf_id, file_id, meta);
    for (block_offset, records) in blocks {
        let bytes = estimate_records_bytes(&records);
        cache.insert_block(
            BlockCacheKey {
                cf_id,
                file_id,
                block_offset,
            },
            records,
            bytes,
        );
    }
}

fn clone_db_error(error: &DBError) -> DBError {
    match error {
        DBError::IO(err) => DBError::IO(match err.raw_os_error() {
            Some(code) => std::io::Error::from_raw_os_error(code),
            None => std::io::Error::new(err.kind(), err.to_string()),
        }),
        DBError::TryIntoError(err) => DBError::Corrupted(err.to_string()),
        DBError::Corrupted(msg) => DBError::Corrupted(msg.clone()),
        DBError::MutexPoisoned(msg) => DBError::MutexPoisoned(msg.clone()),
        DBError::StorageError(msg) => DBError::StorageError(msg.clone()),
        DBError::NotFound => DBError::NotFound,
    }
}

fn path_entry_exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

fn validate_root(root: &Path) -> Result<bool, DBError> {
    match fs::symlink_metadata(root) {
        Ok(meta) => {
            if !meta.is_dir() {
                return Err(DBError::StorageError(format!(
                    "CF-LSM storage root is not a directory: {}",
                    root.display()
                )));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(err) => return Err(err.into()),
    }

    if fs::read_dir(root)?.next().transpose()?.is_none() {
        return Ok(true);
    }

    for artifact in FOREIGN_ARTIFACTS {
        if path_entry_exists(&root.join(artifact)) {
            return Err(DBError::StorageError(format!(
                "refusing to open foreign storage root {} containing {artifact}",
                root.display()
            )));
        }
    }
    if path_entry_exists(&root.join(SSTABLE_DIR).join("level-0")) {
        return Err(DBError::StorageError(format!(
            "refusing to open KV2 storage root {}",
            root.display()
        )));
    }

    let marker_path = root.join(CF_LSM_ROOT_MARKER);
    if !path_entry_exists(&marker_path) {
        return Err(DBError::StorageError(format!(
            "unknown non-empty storage root at {}",
            root.display()
        )));
    }
    if fs::read(&marker_path)? != CF_LSM_ROOT_MARKER.as_bytes() {
        return Err(DBError::Corrupted(format!(
            "invalid CF-LSM root marker at {}",
            marker_path.display()
        )));
    }
    Ok(false)
}

fn write_marker_durable(root: &Path) -> Result<(), DBError> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(root.join(CF_LSM_ROOT_MARKER))?;
    file.write_all(CF_LSM_ROOT_MARKER.as_bytes())?;
    file.flush()?;
    file.sync_all()?;
    sync_dir(root)
}

fn parse_cf_dir_id(name: &str) -> Option<CfId> {
    parse_fixed_digit_id(name, CF_PREFIX, "", SEGMENT_DIGITS)
}

fn parse_level_dir_id(name: &str) -> Option<u32> {
    let stem = name.strip_prefix(LEVEL_PREFIX)?;
    if stem.is_empty() || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u32>().ok()
}

fn parse_sstable_file_id(name: &str) -> Option<u64> {
    parse_fixed_digit_id(name, SST_PREFIX, ".dat", SEGMENT_DIGITS)
}

fn make_memtable_record(key: &[u8], value: Option<Vec<u8>>, lsn: u64) -> MemtableRecord {
    match value {
        Some(v) => MemtableRecord {
            record_type: RecordType::Put,
            lsn,
            key: key.to_vec(),
            value: v,
        },
        None => MemtableRecord {
            record_type: RecordType::Delete,
            lsn,
            key: key.to_vec(),
            value: Vec::new(),
        },
    }
}

fn record_value(record: &MemtableRecord) -> Option<Vec<u8>> {
    (record.record_type == RecordType::Put).then(|| record.value.clone())
}

fn ensure_cf_manifest(manifest: &mut ManifestData, cf_id: CfId) {
    manifest
        .column_families
        .entry(cf_id)
        .or_insert_with(|| CfManifest {
            cf_id,
            flushed_seq: 0,
            levels: BTreeMap::new(),
        });
}

fn apply_catalog_meta_locked(
    state: &mut LsmState,
    catalog_meta: Option<(&[u8], &[u8])>,
) -> Result<(), DBError> {
    let Some((key, value)) = catalog_meta else {
        return Ok(());
    };
    let next_seq = state
        .manifest
        .committed_sequence
        .checked_add(1)
        .ok_or_else(|| DBError::StorageError("sequence overflow".to_string()))?;
    state.manifest.committed_sequence = next_seq;
    let active_seg = state.manifest.active_wal_segment;
    let record = make_memtable_record(key, Some(value.to_vec()), next_seq);
    state
        .memtables
        .entry(CATALOG_CF_ID)
        .or_default()
        .apply(key.to_vec(), record, active_seg);
    Ok(())
}

fn apply_txn_to_state(
    state: &mut LsmState,
    created_cfs: &BTreeSet<CfId>,
    dropped_cfs: &BTreeSet<CfId>,
    assigned_writes: Vec<(CfId, u64, Vec<u8>, Option<Vec<u8>>)>,
    next_seq: u64,
    active_seg: u64,
    record_pending_drops: bool,
) -> BTreeSet<CfId> {
    state.manifest.committed_sequence = state.manifest.committed_sequence.max(next_seq);
    for &cf_id in created_cfs {
        ensure_cf_manifest(&mut state.manifest, cf_id);
        state.memtables.entry(cf_id).or_default();
    }
    let mut touched_cfs = BTreeSet::new();
    for (cf_id, seq, key, value) in assigned_writes {
        let record = make_memtable_record(&key, value, seq);
        state
            .memtables
            .entry(cf_id)
            .or_default()
            .apply(key, record, active_seg);
        touched_cfs.insert(cf_id);
    }
    for &cf_id in dropped_cfs {
        state.manifest.column_families.remove(&cf_id);
        state.memtables.remove(&cf_id);
        state.frozen_memtables.remove(&cf_id);
        state
            .manifest
            .dropped_cfs
            .entry(cf_id)
            .and_modify(|seg| *seg = (*seg).max(active_seg))
            .or_insert(active_seg);
        if record_pending_drops {
            state.pending_dropped_cfs.insert(cf_id);
        }
    }
    touched_cfs
}

fn replay_write_op(
    manifest: &mut ManifestData,
    memtables: &mut BTreeMap<CfId, CfMemtable>,
    segment_id: u64,
    cf_id: CfId,
    seq: u64,
    key: Vec<u8>,
    value: Option<Vec<u8>>,
    kind_label: &str,
) -> Result<(), DBError> {
    if seq > manifest.committed_sequence {
        manifest.committed_sequence = seq;
    }
    if manifest
        .dropped_cfs
        .get(&cf_id)
        .is_some_and(|&drop_seg| segment_id <= drop_seg)
    {
        return Ok(());
    }
    let Some(cf) = manifest.column_families.get(&cf_id) else {
        return Err(DBError::Corrupted(format!(
            "WAL {kind_label} references unknown CF {cf_id}"
        )));
    };
    if seq > cf.flushed_seq {
        let record = make_memtable_record(&key, value, seq);
        memtables
            .entry(cf_id)
            .or_default()
            .apply(key, record, segment_id);
    }
    Ok(())
}

fn freeze_memtable_returning_locked(
    state: &mut LsmState,
    cf_id: CfId,
) -> Option<Arc<FrozenMemtable>> {
    let mem = state.memtables.get_mut(&cf_id)?;
    if mem.entries.is_empty() {
        return None;
    }
    let taken = std::mem::take(mem);
    let max_seq = taken.entries.values().map(|r| r.lsn).max().unwrap_or(0);
    let min_wal_segment = taken
        .min_wal_segment
        .unwrap_or(state.manifest.active_wal_segment);
    let id = state.next_frozen_id;
    state.next_frozen_id = state.next_frozen_id.saturating_add(1);
    let frozen = Arc::new(FrozenMemtable {
        id,
        cf_id,
        entries: taken.entries,
        max_seq,
        min_wal_segment,
    });
    state
        .frozen_memtables
        .entry(cf_id)
        .or_default()
        .push_back(Arc::clone(&frozen));
    Some(frozen)
}

fn freeze_memtable_locked(state: &mut LsmState, cf_id: CfId) -> bool {
    freeze_memtable_returning_locked(state, cf_id).is_some()
}

fn remove_frozen_by_id(state: &mut LsmState, cf_id: CfId, frozen_id: u64) {
    if let Some(queue) = state.frozen_memtables.get_mut(&cf_id) {
        if queue.front().is_some_and(|f| f.id == frozen_id) {
            queue.pop_front();
        } else {
            queue.retain(|f| f.id != frozen_id);
        }
        if queue.is_empty() {
            state.frozen_memtables.remove(&cf_id);
        }
    }
}

fn frozen_count_for_cf(state: &LsmState, cf_id: CfId) -> usize {
    state.frozen_memtables.get(&cf_id).map_or(0, VecDeque::len)
}

fn total_frozen_count(state: &LsmState) -> usize {
    state.frozen_memtables.values().map(VecDeque::len).sum()
}

fn oldest_frozen_locked(state: &LsmState) -> Option<Arc<FrozenMemtable>> {
    state
        .frozen_memtables
        .values()
        .filter_map(VecDeque::front)
        .min_by_key(|f| f.id)
        .cloned()
}

fn compute_safe_wal_floor_locked(state: &LsmState) -> u64 {
    let mut floor = state.manifest.active_wal_segment;
    for mem in state.memtables.values() {
        if let Some(seg) = mem.min_wal_segment {
            floor = floor.min(seg);
        }
    }
    for frozen in state.frozen_memtables.values().flatten() {
        floor = floor.min(frozen.min_wal_segment);
    }
    floor
}

fn advance_wal_segment_and_find_cold_cfs(
    state: &mut LsmState,
    max_retained: u64,
) -> Result<(u64, Option<(u64, Vec<CfId>)>), DBError> {
    let next_seg = state
        .manifest
        .active_wal_segment
        .checked_add(1)
        .ok_or_else(|| DBError::StorageError("WAL segment id overflow".to_string()))?;
    state.manifest.active_wal_segment = next_seg;
    let retained = next_seg
        .saturating_sub(state.manifest.replay_start_segment)
        .saturating_add(1);
    let cold = if retained > max_retained {
        let target_floor = next_seg + 1 - max_retained;
        let cfs = state
            .memtables
            .iter()
            .filter_map(|(&cf_id, mem)| {
                mem.min_wal_segment
                    .filter(|&seg| seg < target_floor)
                    .map(|_| cf_id)
            })
            .collect();
        Some((target_floor, cfs))
    } else {
        None
    };
    Ok((retained, cold))
}

fn merge_monotonic_manifest(next: &mut ManifestData, current: &ManifestData) {
    next.committed_sequence = next.committed_sequence.max(current.committed_sequence);
    next.active_wal_segment = next.active_wal_segment.max(current.active_wal_segment);
    next.next_sstable_file_id = next.next_sstable_file_id.max(current.next_sstable_file_id);
}

fn next_sstable_id_locked(state: &mut LsmState) -> Result<u64, DBError> {
    let file_id = state.manifest.next_sstable_file_id;
    state.manifest.next_sstable_file_id = file_id
        .checked_add(1)
        .ok_or_else(|| DBError::StorageError("SSTable file_id overflow".to_string()))?;
    Ok(file_id)
}

fn alloc_sstable_file_id(state: &RwLock<LsmState>) -> Result<u64, DBError> {
    let mut guard = lock_write(state)?;
    next_sstable_id_locked(&mut guard)
}

fn cleanup_covered_wal_segments_at(wal_dir: &Path, replay_start_segment: u64) -> Result<(), DBError> {
    delete_segments_below(wal_dir, WAL_EXT, &[], replay_start_segment, "WAL")
}

fn remove_files_if_exist(paths: impl IntoIterator<Item = PathBuf>) {
    for path in paths {
        if path.exists() {
            let _ = fs::remove_file(path);
        }
    }
}

fn remove_cf_dirs(
    root: &Path,
    cache: &dyn SstableBlockCache,
    cf_ids: &[CfId],
) -> Result<(), DBError> {
    let mut removed_any = false;
    for &cf_id in cf_ids {
        cache.invalidate_cf(cf_id);
        let dir = cf_dir(root, cf_id);
        if dir.exists() {
            fs::remove_dir_all(dir)?;
            removed_any = true;
        }
    }
    if removed_any {
        sync_dir(&root.join(SSTABLE_DIR))?;
    }
    Ok(())
}

fn capture_cache_enabled(config: &CfLsmConfig) -> bool {
    config.block_cache.enabled && config.block_cache.write_through
}

fn write_sstable_batch(
    root: &Path,
    config: &CfLsmConfig,
    items: Vec<PendingSstableWrite>,
) -> Result<Vec<FlushedSstable>, DBError> {
    let capture_cache = capture_cache_enabled(config);
    let mut written_paths = Vec::with_capacity(items.len());
    let mut flushed = Vec::with_capacity(items.len());
    for item in items {
        let path = sstable_path(root, item.cf_id, 0, item.file_id);
        match write_sstable_with_cache(
            &path,
            item.file_id,
            0,
            &item.records,
            config.bloom_false_positive_rate,
            capture_cache,
        ) {
            Ok((meta, cached)) => {
                written_paths.push(path);
                flushed.push(FlushedSstable {
                    cf_id: item.cf_id,
                    frozen_id: item.frozen_id,
                    max_seq: item.max_seq,
                    meta,
                    cached,
                });
            }
            Err(err) => {
                remove_files_if_exist(written_paths);
                return Err(err);
            }
        }
    }
    Ok(flushed)
}

fn populate_cache_batch(
    cache: &dyn SstableBlockCache,
    entries: Vec<(CfId, u64, Option<WrittenCachePayload>)>,
) {
    for (cf_id, file_id, cached) in entries {
        populate_cache_from_write(cache, cf_id, file_id, cached);
    }
}

fn apply_flushed_to_manifest(
    root: &Path,
    manifest: &mut ManifestData,
    flushed: Vec<FlushedSstable>,
    capture_cache: bool,
) -> (
    Vec<CfId>,
    Vec<(CfId, u64, Option<WrittenCachePayload>)>,
    Vec<PathBuf>,
) {
    let mut surviving_cfs = Vec::with_capacity(flushed.len());
    let mut cache_entries = Vec::with_capacity(flushed.len());
    let mut removed_paths = Vec::new();
    for item in flushed {
        let file_id = item.meta.file_id;
        if let Some(cf) = manifest.column_families.get_mut(&item.cf_id) {
            cf.flushed_seq = cf.flushed_seq.max(item.max_seq);
            cf.levels.entry(0).or_default().push(item.meta);
            surviving_cfs.push(item.cf_id);
            if capture_cache {
                cache_entries.push((item.cf_id, file_id, item.cached));
            }
        } else {
            removed_paths.push(sstable_path(root, item.cf_id, 0, file_id));
        }
    }
    (surviving_cfs, cache_entries, removed_paths)
}

fn replay_wal_txns(
    manifest: &mut ManifestData,
    memtables: &mut BTreeMap<CfId, CfMemtable>,
    txns: Vec<wal::CommittedCfWalTxn>,
) -> Result<(u64, bool), DBError> {
    let mut next_txn_id = 1u64;
    let mut manifest_dirty = false;
    for txn in txns {
        next_txn_id = next_txn_id.max(txn.txn_id.saturating_add(1));
        for op in txn.ops {
            match op {
                WalOp::CreateCf { cf_id } => {
                    if manifest
                        .dropped_cfs
                        .get(&cf_id)
                        .is_some_and(|&drop_seg| txn.segment_id <= drop_seg)
                    {
                        continue;
                    }
                    manifest.dropped_cfs.remove(&cf_id);
                    ensure_cf_manifest(manifest, cf_id);
                    memtables.entry(cf_id).or_default();
                    manifest_dirty = true;
                }
                WalOp::DropCf { cf_id } => {
                    manifest.column_families.remove(&cf_id);
                    memtables.remove(&cf_id);
                    manifest
                        .dropped_cfs
                        .entry(cf_id)
                        .and_modify(|seg| *seg = (*seg).max(txn.segment_id))
                        .or_insert(txn.segment_id);
                    manifest_dirty = true;
                }
                WalOp::Put {
                    cf_id,
                    seq,
                    key,
                    value,
                } => replay_write_op(
                    manifest,
                    memtables,
                    txn.segment_id,
                    cf_id,
                    seq,
                    key,
                    Some(value),
                    "Put",
                )?,
                WalOp::Delete { cf_id, seq, key } => replay_write_op(
                    manifest,
                    memtables,
                    txn.segment_id,
                    cf_id,
                    seq,
                    key,
                    None,
                    "Delete",
                )?,
            }
        }
    }
    Ok((next_txn_id, manifest_dirty))
}

fn check_ctrl_error(ctrl: &WorkerControl) -> Result<(), DBError> {
    if let Some(err) = &ctrl.last_error {
        return Err(clone_db_error(err));
    }
    Ok(())
}

fn finish_worker_shutdown(ctrl: &mut WorkerControl, cvar: &Condvar) {
    ctrl.busy = false;
    ctrl.processed_epoch = ctrl.work_epoch;
    cvar.notify_all();
}

fn is_worker_shutdown(control: &(Mutex<WorkerControl>, Condvar)) -> bool {
    control
        .0
        .lock()
        .map(|ctrl| ctrl.shutdown)
        .unwrap_or(true)
}

fn bump_worker_progress(control: &(Mutex<WorkerControl>, Condvar)) {
    if let Ok(mut ctrl) = control.0.lock() {
        ctrl.progress_seq = ctrl.progress_seq.saturating_add(1);
        control.1.notify_all();
    }
}

fn record_worker_error(control: &(Mutex<WorkerControl>, Condvar), err: DBError) {
    if let Ok(mut ctrl) = control.0.lock() {
        ctrl.last_error = Some(err);
        ctrl.busy = false;
        ctrl.processed_epoch = ctrl.work_epoch;
        ctrl.progress_seq = ctrl.progress_seq.saturating_add(1);
        control.1.notify_all();
    }
}

fn compact_cf_background(
    ctx: &BackgroundContext,
    cf_id: CfId,
    pin_persisted_seq: bool,
) -> Result<(), DBError> {
    while !is_worker_shutdown(&ctx.control) {
        let manifest_snap = {
            let guard = lock_read(&ctx.state)?;
            if pin_persisted_seq && !guard.manifest.column_families.contains_key(&cf_id) {
                break;
            }
            guard.manifest.clone()
        };
        let Some(plan) = plan_next_compaction(&ctx.root, cf_id, &manifest_snap, &ctx.config)?
        else {
            break;
        };
        let new_outputs = execute_compaction_io(
            &ctx.root,
            &plan,
            &manifest_snap,
            &ctx.config,
            &mut || alloc_sstable_file_id(&ctx.state),
        )?;
        {
            let _io_guard = lock_mutex(&ctx.manifest_io_lock, "CF-LSM manifest I/O lock")?;
            let (persisted_seq, mut next_manifest) = {
                let guard = lock_read(&ctx.state)?;
                (guard.persisted_committed_sequence, guard.manifest.clone())
            };
            if !next_manifest.column_families.contains_key(&cf_id) {
                remove_files_if_exist(
                    new_outputs
                        .iter()
                        .map(|meta| sstable_path(&ctx.root, plan.cf_id, plan.target_level, meta.file_id)),
                );
                break;
            }
            apply_compaction_to_manifest(&plan, new_outputs, &mut next_manifest);
            if pin_persisted_seq {
                next_manifest.committed_sequence = persisted_seq;
            }
            save_manifest_atomic(&ctx.root, &next_manifest)?;
            {
                let mut guard = lock_write(&ctx.state)?;
                merge_monotonic_manifest(&mut next_manifest, &guard.manifest);
                guard.manifest = next_manifest;
            }
            cleanup_compaction_inputs(&ctx.root, &plan)?;
            invalidate_compaction_inputs(ctx.cache.as_ref(), &plan);
        }
        ctx.metrics.compactions.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

fn flush_frozen_items(
    ctx: &BackgroundContext,
    items: &[Arc<FrozenMemtable>],
    checkpoint: Option<&FrozenCheckpoint>,
) -> Result<(), DBError> {
    let mut pending = Vec::with_capacity(items.len());
    for frozen in items {
        let records = frozen
            .entries
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let file_id = alloc_sstable_file_id(&ctx.state)?;
        pending.push(PendingSstableWrite {
            cf_id: frozen.cf_id,
            frozen_id: Some(frozen.id),
            records,
            max_seq: frozen.max_seq,
            file_id,
        });
    }
    let flushed = write_sstable_batch(&ctx.root, &ctx.config, pending)?;
    let capture_cache = capture_cache_enabled(&ctx.config);
    let flushed_entries: Vec<(CfId, u64)> = flushed
        .iter()
        .filter_map(|item| item.frozen_id.map(|id| (item.cf_id, id)))
        .collect();
    let (compaction_cf_ids, cache_entries) = {
        let _io_guard = lock_mutex(&ctx.manifest_io_lock, "CF-LSM manifest I/O lock")?;
        let mut next_manifest = lock_read(&ctx.state)?.manifest.clone();
        let (compaction_cf_ids, cache_entries, removed_paths) =
            apply_flushed_to_manifest(&ctx.root, &mut next_manifest, flushed, capture_cache);
        if let Some(cp) = checkpoint {
            next_manifest.committed_sequence = cp.committed_sequence;
            next_manifest.dropped_cfs.clear();
        }
        let should_save = checkpoint.is_some() || !compaction_cf_ids.is_empty();
        if should_save {
            save_manifest_atomic(&ctx.root, &next_manifest)?;
        }
        {
            let mut guard = lock_write(&ctx.state)?;
            if should_save {
                merge_monotonic_manifest(&mut next_manifest, &guard.manifest);
                guard.manifest = next_manifest;
            }
            if let Some(cp) = checkpoint {
                guard.persisted_committed_sequence = guard
                    .persisted_committed_sequence
                    .max(cp.committed_sequence);
                if guard
                    .pending_checkpoints
                    .front()
                    .is_some_and(|cur| cur.id == cp.id)
                {
                    guard.pending_checkpoints.pop_front();
                } else {
                    guard.pending_checkpoints.retain(|cur| cur.id != cp.id);
                }
            }
            for &(cf_id, frozen_id) in &flushed_entries {
                remove_frozen_by_id(&mut guard, cf_id, frozen_id);
            }
        }
        remove_files_if_exist(removed_paths);
        if let Some(cp) = checkpoint {
            remove_cf_dirs(&ctx.root, ctx.cache.as_ref(), &cp.pending_dropped_cfs)?;
        }
        (compaction_cf_ids, cache_entries)
    };

    populate_cache_batch(ctx.cache.as_ref(), cache_entries);

    let flush_count = if checkpoint.is_some() {
        compaction_cf_ids.len() as u64
    } else {
        1
    };
    ctx.metrics.flushes.fetch_add(flush_count, Ordering::Relaxed);
    bump_worker_progress(&ctx.control);

    let pin_seq = checkpoint.is_some();
    for cf_id in compaction_cf_ids {
        compact_cf_background(ctx, cf_id, pin_seq)?;
    }
    Ok(())
}

fn try_reclaim_wal(ctx: &BackgroundContext) -> Result<bool, DBError> {
    let needs_reclaim = {
        let guard = lock_read(&ctx.state)?;
        compute_safe_wal_floor_locked(&guard) > guard.manifest.replay_start_segment
    };
    if !needs_reclaim {
        return Ok(false);
    }
    let reclaimed = {
        let _io_guard = lock_mutex(&ctx.manifest_io_lock, "CF-LSM manifest I/O lock")?;
        let (safe_floor, mut next_manifest) = {
            let guard = lock_read(&ctx.state)?;
            (compute_safe_wal_floor_locked(&guard), guard.manifest.clone())
        };
        if safe_floor <= next_manifest.replay_start_segment {
            return Ok(false);
        }
        next_manifest.replay_start_segment = next_manifest.replay_start_segment.max(safe_floor);
        let floor = next_manifest.replay_start_segment;
        next_manifest.dropped_cfs.retain(|_, seg| *seg >= floor);
        save_manifest_atomic(&ctx.root, &next_manifest)?;
        {
            let mut guard = lock_write(&ctx.state)?;
            merge_monotonic_manifest(&mut next_manifest, &guard.manifest);
            guard.manifest = next_manifest;
        }
        cleanup_covered_wal_segments_at(&ctx.wal_dir, floor)?;
        true
    };
    if reclaimed {
        ctx.metrics.wal_reclaims.fetch_add(1, Ordering::Relaxed);
        bump_worker_progress(&ctx.control);
    }
    Ok(reclaimed)
}

fn step_background_ctx_once(ctx: &BackgroundContext) -> Result<bool, DBError> {
    if ctx.config.external_wal.enabled {
        let checkpoint = lock_read(&ctx.state)?.pending_checkpoints.front().cloned();
        if let Some(cp) = checkpoint {
            flush_frozen_items(ctx, &cp.items, Some(&cp))?;
            return Ok(true);
        }
        return Ok(false);
    }
    let frozen = oldest_frozen_locked(&*lock_read(&ctx.state)?);
    if let Some(frozen) = frozen {
        flush_frozen_items(ctx, std::slice::from_ref(&frozen), None)?;
        return Ok(true);
    }
    try_reclaim_wal(ctx)
}

fn run_background_worker(ctx: Arc<BackgroundContext>) {
    loop {
        let seen_epoch = {
            let (lock, cvar) = &*ctx.control;
            let Ok(mut ctrl) = lock.lock() else {
                return;
            };
            while !ctrl.shutdown && ctrl.work_epoch == ctrl.processed_epoch && !ctrl.busy {
                let Ok(next) = cvar.wait(ctrl) else {
                    return;
                };
                ctrl = next;
            }
            if ctrl.shutdown {
                finish_worker_shutdown(&mut ctrl, cvar);
                return;
            }
            ctrl.busy = true;
            ctrl.work_epoch
        };

        match step_background_ctx_once(&ctx) {
            Ok(true) => continue,
            Ok(false) => {
                let (lock, cvar) = &*ctx.control;
                let Ok(mut ctrl) = lock.lock() else {
                    return;
                };
                if ctrl.shutdown {
                    finish_worker_shutdown(&mut ctrl, cvar);
                    return;
                }
                if ctrl.work_epoch == seen_epoch {
                    ctrl.processed_epoch = seen_epoch;
                    ctrl.busy = false;
                    cvar.notify_all();
                }
            }
            Err(err) => {
                record_worker_error(&ctx.control, err);
                return;
            }
        }
    }
}

fn resolve_cf_for_read<'a>(
    guard: &'a LsmState,
    txn: Option<&CfLsmTxn>,
    cf_id: CfId,
) -> Result<Option<&'a CfManifest>, DBError> {
    if let Some(t) = txn {
        if t.dropped_cfs.contains(&cf_id) {
            return Err(DBError::NotFound);
        }
        if t.created_cfs.contains(&cf_id) && !guard.manifest.column_families.contains_key(&cf_id) {
            return Ok(None);
        }
    }
    guard
        .manifest
        .column_families
        .get(&cf_id)
        .map(Some)
        .ok_or(DBError::NotFound)
}

fn range_is_empty(start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
    match (start, end) {
        (Bound::Included(s), Bound::Included(e)) => s > e,
        (Bound::Included(s), Bound::Excluded(e))
        | (Bound::Excluded(s), Bound::Included(e))
        | (Bound::Excluded(s), Bound::Excluded(e)) => s >= e,
        _ => false,
    }
}

enum RangeSource<'a> {
    TxnWrites(std::collections::btree_map::Range<'a, Vec<u8>, Option<Vec<u8>>>),
    Memtable(std::collections::btree_map::Range<'a, Vec<u8>, MemtableRecord>),
    Sstable(SstableRangeIter),
}

impl RangeSource<'_> {
    fn next_item(&mut self) -> Result<Option<(Vec<u8>, u8, u64, Option<Vec<u8>>)>, DBError> {
        match self {
            Self::TxnWrites(iter) => Ok(iter
                .next()
                .map(|(k, v)| (k.clone(), 1, u64::MAX, v.clone()))),
            Self::Memtable(iter) => Ok(iter
                .next()
                .map(|(k, r)| (k.clone(), 0, r.lsn, record_value(r)))),
            Self::Sstable(iter) => Ok(iter.next_entry()?.map(|(k, r)| {
                let val = (r.record_type == RecordType::Put).then_some(r.value);
                (k, 0, r.lsn, val)
            })),
        }
    }
}

fn push_next_source_item(
    idx: usize,
    source: &mut RangeSource<'_>,
    pending: &mut [Option<Option<Vec<u8>>>],
    heap: &mut BinaryHeap<Reverse<(Vec<u8>, Reverse<u8>, Reverse<u64>, usize)>>,
) -> Result<(), DBError> {
    if let Some((key, priority, lsn, value)) = source.next_item()? {
        pending[idx] = Some(value);
        heap.push(Reverse((key, Reverse(priority), Reverse(lsn), idx)));
    }
    Ok(())
}

impl CfLsmStore {
    pub fn open(root: impl AsRef<Path>, config: CfLsmConfig) -> Result<Self, DBError> {
        Self::open_with_cache(root, config, None)
    }

    pub fn open_with_cache(
        root: impl AsRef<Path>,
        config: CfLsmConfig,
        cache: Option<Arc<dyn SstableBlockCache>>,
    ) -> Result<Self, DBError> {
        config.validate()?;
        let cache: Arc<dyn SstableBlockCache> = match cache {
            Some(c) => c,
            None if config.block_cache.enabled => Arc::new(ClockRingBlockCache::new(
                config.block_cache.effective_capacity_bytes(),
            )),
            None => Arc::new(NoopBlockCache),
        };
        let root = root.as_ref().to_path_buf();
        let is_fresh = validate_root(&root)?;
        fs::create_dir_all(&root)?;
        let wal_dir = root.join(WAL_DIR);
        let sstable_dir = root.join(SSTABLE_DIR);
        fs::create_dir_all(&wal_dir)?;
        fs::create_dir_all(&sstable_dir)?;

        let lock_file = wal_framing::acquire_lock_file(
            &root.join(LOCK_FILE),
            "CF-LSM storage root is locked by another engine",
        )?;

        if is_fresh {
            write_marker_durable(&root)?;
            sync_dir(&wal_dir)?;
            sync_dir(&sstable_dir)?;
            sync_parent_dir(&root)?;
        }

        let tmp = manifest_temp_path(&root);
        if tmp.exists() {
            fs::remove_file(&tmp)?;
            sync_dir(&root)?;
        }

        let (mut manifest, manifest_created) = match load_manifest(&root)? {
            Some(data) => (data, false),
            None => (ManifestData::new(CATALOG_CF_ID), true),
        };

        for (&cf_id, cf) in &manifest.column_families {
            for (&level, files) in &cf.levels {
                for meta in files {
                    verify_sstable(&sstable_path(&root, cf_id, level, meta.file_id), meta)?;
                }
            }
        }

        let recovered = wal::recover_segments(&wal_dir, manifest.replay_start_segment)?;
        let mut memtables: BTreeMap<CfId, CfMemtable> = manifest
            .column_families
            .keys()
            .map(|&cf_id| (cf_id, CfMemtable::default()))
            .collect();

        let mut manifest_dirty = manifest_created;
        if recovered.highest_segment > manifest.active_wal_segment {
            manifest.active_wal_segment = recovered.highest_segment;
            manifest_dirty = true;
        }
        let (next_txn_id, replayed_dirty) =
            replay_wal_txns(&mut manifest, &mut memtables, recovered.txns)?;
        manifest_dirty |= replayed_dirty;

        if manifest_dirty {
            save_manifest_atomic(&root, &manifest)?;
        }

        let active_wal_path = wal::segment_path(&wal_dir, manifest.active_wal_segment);
        let active_wal_offset = if manifest.active_wal_segment == recovered.highest_segment
            && active_wal_path.exists()
        {
            wal::sanitize_tail(
                &active_wal_path,
                recovered.highest_segment_valid_end,
                config.wal_preallocate.enabled,
            )?;
            recovered.highest_segment_valid_end
        } else {
            0
        };

        let replay_start_segment = manifest.replay_start_segment;
        let persisted_committed_sequence = manifest.committed_sequence;
        let state = Arc::new(RwLock::new(LsmState {
            manifest,
            persisted_committed_sequence,
            memtables,
            frozen_memtables: BTreeMap::new(),
            next_frozen_id: 1,
            pending_checkpoints: VecDeque::new(),
            next_checkpoint_id: 1,
            pending_dropped_cfs: BTreeSet::new(),
        }));
        let manifest_io_lock = Arc::new(Mutex::new(()));
        let bg_metrics = Arc::new(BackgroundMetricsAtomic::default());

        let bg_enabled = (config.background_maintenance.enabled && !config.external_wal.enabled)
            || (config.external_wal.enabled && config.async_checkpoint.enabled);
        let is_manual = (config.external_wal.enabled && config.async_checkpoint.manual_step)
            || (!config.external_wal.enabled && config.background_maintenance.manual_step);

        let (bg_control, bg_ctx, bg_worker) = if bg_enabled {
            let control = Arc::new((Mutex::new(WorkerControl::default()), Condvar::new()));
            let ctx = Arc::new(BackgroundContext {
                root: root.clone(),
                wal_dir: wal_dir.clone(),
                config: config.clone(),
                state: Arc::clone(&state),
                cache: Arc::clone(&cache),
                manifest_io_lock: Arc::clone(&manifest_io_lock),
                control: Arc::clone(&control),
                metrics: Arc::clone(&bg_metrics),
            });
            let handle = if is_manual {
                None
            } else {
                let worker_ctx = Arc::clone(&ctx);
                Some(
                    thread::Builder::new()
                        .name("cf-lsm-bg".to_string())
                        .spawn(move || run_background_worker(worker_ctx))
                        .map_err(DBError::IO)?,
                )
            };
            (Some(control), Some(ctx), handle)
        } else {
            (None, None, None)
        };

        let store = Self {
            root,
            wal_dir,
            config,
            state,
            cache,
            manifest_io_lock,
            next_txn_id,
            active_wal_offset,
            active_wal: None,
            bg_control,
            bg_ctx,
            bg_metrics,
            bg_worker,
            _lock_file: lock_file,
        };
        store.cleanup_orphan_sstables()?;
        cleanup_covered_wal_segments_at(&store.wal_dir, replay_start_segment)?;
        Ok(store)
    }

    pub fn block_cache_metrics(&self) -> BlockCacheMetrics {
        self.cache.metrics()
    }

    pub fn begin_txn(&self) -> CfLsmTxn {
        CfLsmTxn::new()
    }

    pub fn background_maintenance_metrics(&self) -> BackgroundMaintenanceMetrics {
        let worker_active = self.bg_control.as_ref().is_some_and(|control| {
            control
                .0
                .lock()
                .is_ok_and(|ctrl| !ctrl.shutdown && ctrl.last_error.is_none())
        });
        BackgroundMaintenanceMetrics {
            worker_active,
            flushes: self.bg_metrics.flushes.load(Ordering::Relaxed),
            compactions: self.bg_metrics.compactions.load(Ordering::Relaxed),
            wal_reclaims: self.bg_metrics.wal_reclaims.load(Ordering::Relaxed),
        }
    }

    pub fn step_background_once(&self) -> Result<bool, DBError> {
        let Some(ctx) = &self.bg_ctx else {
            return Ok(false);
        };
        self.check_background_error()?;
        if self.bg_worker.is_some() {
            return Ok(false);
        }
        match step_background_ctx_once(ctx) {
            Ok(did_work) => {
                let (lock, cvar) = &*ctx.control;
                let mut ctrl = lock_mutex(lock, "CF-LSM worker control")?;
                if did_work {
                    ctrl.progress_seq = ctrl.progress_seq.saturating_add(1);
                } else {
                    ctrl.processed_epoch = ctrl.work_epoch;
                    ctrl.busy = false;
                }
                cvar.notify_all();
                Ok(did_work)
            }
            Err(err) => {
                record_worker_error(&ctx.control, clone_db_error(&err));
                Err(err)
            }
        }
    }

    pub fn wait_for_background_maintenance(&self) -> Result<(), DBError> {
        let Some(control) = &self.bg_control else {
            return Ok(());
        };
        if self.bg_worker.is_none() {
            while self.step_background_once()? {}
            return Ok(());
        }
        let (lock, cvar) = &**control;
        let mut ctrl = lock_mutex(lock, "CF-LSM worker control")?;
        let target_epoch = ctrl.work_epoch;
        while !ctrl.shutdown
            && ctrl.last_error.is_none()
            && (ctrl.busy || ctrl.processed_epoch < target_epoch)
        {
            ctrl = wait_cvar(cvar, ctrl)?;
        }
        check_ctrl_error(&ctrl)
    }

    fn check_background_error(&self) -> Result<(), DBError> {
        let Some(control) = &self.bg_control else {
            return Ok(());
        };
        check_ctrl_error(&*lock_mutex(&control.0, "CF-LSM worker control")?)
    }

    fn signal_background_worker(&self) {
        let Some(control) = &self.bg_control else {
            return;
        };
        if let Ok(mut ctrl) = control.0.lock() {
            ctrl.work_epoch = ctrl.work_epoch.saturating_add(1);
            ctrl.busy = true;
            control.1.notify_all();
        }
    }

    fn wait_for_backpressure(
        &self,
        is_pressured: impl Fn(&LsmState) -> bool,
    ) -> Result<(), DBError> {
        let Some(control) = &self.bg_control else {
            return Ok(());
        };
        if self.bg_worker.is_none() {
            loop {
                self.check_background_error()?;
                if !is_pressured(&*self.read_state()?) {
                    return Ok(());
                }
                if !self.step_background_once()? {
                    return Err(DBError::StorageError(
                        "background manual step made no progress while pressured".to_string(),
                    ));
                }
            }
        }
        loop {
            let observed = {
                let ctrl = lock_mutex(&control.0, "CF-LSM worker control")?;
                check_ctrl_error(&ctrl)?;
                if ctrl.shutdown {
                    return Ok(());
                }
                ctrl.progress_seq
            };
            if !is_pressured(&*self.read_state()?) {
                return Ok(());
            }
            let (lock, cvar) = &**control;
            let mut ctrl = lock_mutex(lock, "CF-LSM worker control")?;
            while ctrl.progress_seq == observed && !ctrl.shutdown && ctrl.last_error.is_none() {
                ctrl = wait_cvar(cvar, ctrl)?;
            }
            check_ctrl_error(&ctrl)?;
            if ctrl.shutdown {
                return Ok(());
            }
        }
    }

    fn read_state(&self) -> Result<RwLockReadGuard<'_, LsmState>, DBError> {
        lock_read(&self.state)
    }

    fn write_state(&self) -> Result<RwLockWriteGuard<'_, LsmState>, DBError> {
        lock_write(&self.state)
    }

    pub fn commit(&mut self, txn: CfLsmTxn) -> Result<(), DBError> {
        if txn.is_empty() {
            return Ok(());
        }
        self.check_background_error()?;
        if self.bg_control.is_some()
            && (!txn.dropped_cfs.is_empty()
                || (self.config.external_wal.enabled && !txn.created_cfs.is_empty()))
        {
            self.wait_for_background_maintenance()?;
        }

        let (base_seq, active_seg) = {
            let guard = self.read_state()?;
            for &cf_id in &txn.created_cfs {
                if guard.manifest.dropped_cfs.contains_key(&cf_id) {
                    return Err(DBError::StorageError(format!(
                        "cannot reuse recently dropped CF id {cf_id} before WAL reclamation"
                    )));
                }
            }
            for &cf_id in txn.writes.keys() {
                let exists = guard.manifest.column_families.contains_key(&cf_id)
                    || txn.created_cfs.contains(&cf_id);
                if !exists || txn.dropped_cfs.contains(&cf_id) {
                    return Err(DBError::StorageError(format!(
                        "write references missing or dropped CF {cf_id}"
                    )));
                }
            }
            (
                guard.manifest.committed_sequence,
                guard.manifest.active_wal_segment,
            )
        };

        let external_wal = self.config.external_wal.enabled;
        let mut next_seq = base_seq;
        let mut assigned_writes = Vec::new();
        for (cf_id, entries) in txn.writes {
            for (key, value) in entries {
                next_seq = next_seq
                    .checked_add(1)
                    .ok_or_else(|| DBError::StorageError("sequence overflow".to_string()))?;
                assigned_writes.push((cf_id, next_seq, key, value));
            }
        }

        let dropped_vec: Vec<CfId> = txn.dropped_cfs.iter().copied().collect();
        if external_wal {
            let mut guard = self.write_state()?;
            apply_txn_to_state(
                &mut guard,
                &txn.created_cfs,
                &txn.dropped_cfs,
                assigned_writes,
                next_seq,
                active_seg,
                true,
            );
            drop(guard);
            for cf_id in dropped_vec {
                self.cache.invalidate_cf(cf_id);
            }
            self.next_txn_id = self.next_txn_id.saturating_add(1);
            return Ok(());
        }

        let mut ops = Vec::with_capacity(
            txn.created_cfs.len() + assigned_writes.len() + txn.dropped_cfs.len(),
        );
        for &cf_id in &txn.created_cfs {
            ops.push(WalOp::CreateCf { cf_id });
        }
        for &(cf_id, seq, ref key, ref value) in &assigned_writes {
            ops.push(match value {
                Some(v) => WalOp::Put {
                    cf_id,
                    seq,
                    key: key.clone(),
                    value: v.clone(),
                },
                None => WalOp::Delete {
                    cf_id,
                    seq,
                    key: key.clone(),
                },
            });
        }
        for &cf_id in &txn.dropped_cfs {
            ops.push(WalOp::DropCf { cf_id });
        }

        let txn_id = self.next_txn_id;
        let new_wal_offset = if self.config.wal_preallocate.enabled {
            let need_open = self
                .active_wal
                .as_ref()
                .is_none_or(|wal_file| wal_file.segment_id() != active_seg);
            if need_open {
                self.active_wal = Some(ActiveWalFile::open_preallocated(
                    &self.wal_dir,
                    active_seg,
                    self.active_wal_offset,
                    self.config.wal_segment_size,
                )?);
            }
            let Some(active_wal) = self.active_wal.as_mut() else {
                return Err(DBError::StorageError(
                    "active preallocated WAL handle missing".to_string(),
                ));
            };
            active_wal.append_transaction(txn_id, &ops)?
        } else {
            let active_wal = wal::segment_path(&self.wal_dir, active_seg);
            wal::append_transaction(&active_wal, txn_id, &ops)?
        };
        self.active_wal_offset = new_wal_offset;
        self.next_txn_id = self.next_txn_id.saturating_add(1);

        let ddl_changed = !txn.created_cfs.is_empty() || !txn.dropped_cfs.is_empty();
        let touched_cfs = if ddl_changed {
            let _io_guard = lock_mutex(&self.manifest_io_lock, "CF-LSM manifest I/O lock")?;
            let (touched, manifest_snapshot) = {
                let mut guard = self.write_state()?;
                let touched = apply_txn_to_state(
                    &mut guard,
                    &txn.created_cfs,
                    &txn.dropped_cfs,
                    assigned_writes,
                    next_seq,
                    active_seg,
                    false,
                );
                (touched, guard.manifest.clone())
            };
            save_manifest_atomic(&self.root, &manifest_snapshot)?;
            remove_cf_dirs(&self.root, self.cache.as_ref(), &dropped_vec)?;
            touched
        } else {
            let mut guard = self.write_state()?;
            apply_txn_to_state(
                &mut guard,
                &txn.created_cfs,
                &txn.dropped_cfs,
                assigned_writes,
                next_seq,
                active_seg,
                false,
            )
        };

        if self.bg_control.is_some() {
            let max_frozen = self.config.background_maintenance.max_frozen_memtables;
            let mut froze_any = false;
            let mut need_bp = false;
            {
                let mut guard = self.write_state()?;
                for &cf_id in &touched_cfs {
                    let should_freeze = guard
                        .memtables
                        .get(&cf_id)
                        .is_some_and(|mem| mem.bytes >= self.config.memtable_size_threshold);
                    if should_freeze && freeze_memtable_locked(&mut guard, cf_id) {
                        froze_any = true;
                    }
                    if frozen_count_for_cf(&guard, cf_id) >= max_frozen {
                        need_bp = true;
                    }
                }
                if total_frozen_count(&guard) >= max_frozen {
                    need_bp = true;
                }
            }
            if froze_any {
                self.signal_background_worker();
            }
            if need_bp {
                self.wait_for_backpressure(|state| total_frozen_count(state) >= max_frozen)?;
            }
        } else {
            for cf_id in touched_cfs {
                let should_flush = self
                    .read_state()?
                    .memtables
                    .get(&cf_id)
                    .is_some_and(|mem| mem.bytes >= self.config.memtable_size_threshold);
                if should_flush {
                    self.flush_cf(cf_id)?;
                }
            }
        }

        if self.active_wal_offset >= self.config.wal_segment_size {
            self.active_wal = None;
            self.active_wal_offset = 0;
            if self.bg_control.is_some() {
                let max_retained = self.config.max_retained_wal_segments as u64;
                let hard_cap = max_retained.saturating_mul(2);
                let retained = {
                    let mut guard = self.write_state()?;
                    let (retained, cold) =
                        advance_wal_segment_and_find_cold_cfs(&mut guard, max_retained)?;
                    if let Some((_, cfs)) = cold {
                        for cf_id in cfs {
                            freeze_memtable_locked(&mut guard, cf_id);
                        }
                    }
                    retained
                };
                self.signal_background_worker();
                if retained > hard_cap {
                    self.wait_for_backpressure(|state| {
                        state
                            .manifest
                            .active_wal_segment
                            .saturating_sub(state.manifest.replay_start_segment)
                            .saturating_add(1)
                            > hard_cap
                    })?;
                }
            } else {
                self.rotate_wal_and_reclaim()?;
            }
        }

        Ok(())
    }

    pub fn active_memtable_bytes(&self) -> Result<usize, DBError> {
        Ok(self
            .read_state()?
            .memtables
            .values()
            .fold(0usize, |acc, mem| acc.saturating_add(mem.bytes)))
    }

    pub fn pending_checkpoint_count(&self) -> Result<usize, DBError> {
        Ok(self.read_state()?.pending_checkpoints.len())
    }

    pub fn wait_for_pending_checkpoints_below(&self, max_pending: usize) -> Result<(), DBError> {
        if max_pending == 0 {
            return Err(DBError::StorageError(
                "max_pending checkpoints must be at least 1".to_string(),
            ));
        }
        self.wait_for_backpressure(|state| state.pending_checkpoints.len() >= max_pending)
    }

    pub fn schedule_async_checkpoint_all_cfs(
        &mut self,
        catalog_meta: Option<(&[u8], &[u8])>,
    ) -> Result<usize, DBError> {
        if !self.config.external_wal.enabled
            || !self.config.async_checkpoint.enabled
            || self.bg_control.is_none()
        {
            return Err(DBError::StorageError(
                "async checkpointing is disabled".to_string(),
            ));
        }
        self.check_background_error()?;
        let (pending, scheduled) = {
            let mut guard = self.write_state()?;
            apply_catalog_meta_locked(&mut guard, catalog_meta)?;
            let cf_ids: Vec<CfId> = guard
                .memtables
                .iter()
                .filter(|(_, mem)| !mem.entries.is_empty())
                .map(|(&cf_id, _)| cf_id)
                .collect();
            let items: Vec<_> = cf_ids
                .into_iter()
                .filter_map(|cf_id| freeze_memtable_returning_locked(&mut guard, cf_id))
                .collect();
            let pending_dropped_cfs: Vec<CfId> =
                std::mem::take(&mut guard.pending_dropped_cfs)
                    .into_iter()
                    .collect();
            if items.is_empty() && pending_dropped_cfs.is_empty() {
                (guard.pending_checkpoints.len(), false)
            } else {
                let id = guard.next_checkpoint_id;
                guard.next_checkpoint_id = guard.next_checkpoint_id.saturating_add(1);
                let committed_sequence = guard.manifest.committed_sequence;
                guard.pending_checkpoints.push_back(FrozenCheckpoint {
                    id,
                    items,
                    committed_sequence,
                    pending_dropped_cfs,
                });
                (guard.pending_checkpoints.len(), true)
            }
        };
        if scheduled {
            self.signal_background_worker();
        }
        Ok(pending)
    }

    pub fn dirty_memtable_bytes(&self) -> Result<usize, DBError> {
        let guard = self.read_state()?;
        let active = guard
            .memtables
            .values()
            .fold(0usize, |acc, mem| acc.saturating_add(mem.bytes));
        let frozen = guard
            .frozen_memtables
            .values()
            .flatten()
            .flat_map(|f| f.entries.iter())
            .fold(0usize, |acc, (k, r)| {
                acc.saturating_add(k.len().saturating_add(r.value.len()))
            });
        Ok(active.saturating_add(frozen))
    }

    pub fn checkpoint_all_cfs(
        &mut self,
        catalog_meta: Option<(&[u8], &[u8])>,
    ) -> Result<(), DBError> {
        self.wait_for_background_maintenance()?;
        self.check_background_error()?;
        let _io_guard = lock_mutex(&self.manifest_io_lock, "CF-LSM manifest I/O lock")?;

        let (snapshots, pending_dropped) = {
            let mut guard = self.write_state()?;
            apply_catalog_meta_locked(&mut guard, catalog_meta)?;
            let cf_ids: Vec<CfId> = guard
                .memtables
                .iter()
                .filter(|(_, mem)| !mem.entries.is_empty())
                .map(|(&cf_id, _)| cf_id)
                .collect();
            let mut snapshots = Vec::with_capacity(cf_ids.len());
            for cf_id in cf_ids {
                let records = guard.memtables[&cf_id].snapshot_records();
                let max_seq = records.iter().map(|(_, r)| r.lsn).max().unwrap_or(0);
                let file_id = next_sstable_id_locked(&mut guard)?;
                snapshots.push(PendingSstableWrite {
                    cf_id,
                    frozen_id: None,
                    records,
                    max_seq,
                    file_id,
                });
            }
            let pending_dropped: Vec<CfId> = guard.pending_dropped_cfs.iter().copied().collect();
            (snapshots, pending_dropped)
        };

        let flushed = write_sstable_batch(&self.root, &self.config, snapshots)?;
        let capture_cache = capture_cache_enabled(&self.config);
        let flushed_cf_ids: Vec<CfId> = flushed.iter().map(|item| item.cf_id).collect();
        let (cache_entries, replay_start_segment) = {
            let mut guard = self.write_state()?;
            let mut next_manifest = guard.manifest.clone();
            let (_, cache_entries, _) =
                apply_flushed_to_manifest(&self.root, &mut next_manifest, flushed, capture_cache);
            if !self.config.external_wal.enabled {
                next_manifest.replay_start_segment = next_manifest
                    .replay_start_segment
                    .max(next_manifest.active_wal_segment);
            }
            next_manifest.dropped_cfs.clear();
            let replay_start = next_manifest.replay_start_segment;
            save_manifest_atomic(&self.root, &next_manifest)?;
            guard.persisted_committed_sequence = guard
                .persisted_committed_sequence
                .max(next_manifest.committed_sequence);
            guard.manifest = next_manifest;
            for &cf_id in &flushed_cf_ids {
                if let Some(mem) = guard.memtables.get_mut(&cf_id) {
                    mem.clear();
                }
            }
            guard.pending_dropped_cfs.clear();
            (cache_entries, replay_start)
        };

        populate_cache_batch(self.cache.as_ref(), cache_entries);
        remove_cf_dirs(&self.root, self.cache.as_ref(), &pending_dropped)?;
        if !self.config.external_wal.enabled {
            cleanup_covered_wal_segments_at(&self.wal_dir, replay_start_segment)?;
        }
        for cf_id in flushed_cf_ids {
            let mut guard = self.write_state()?;
            if guard.manifest.column_families.contains_key(&cf_id) {
                compact_cf_if_needed_with_cache(
                    &self.root,
                    cf_id,
                    &mut guard.manifest,
                    &self.config,
                    self.cache.as_ref(),
                )?;
            }
        }
        Ok(())
    }

    pub fn flush_cf(&mut self, cf_id: CfId) -> Result<(), DBError> {
        if self.bg_control.is_some() && !self.config.external_wal.enabled {
            if freeze_memtable_locked(&mut *self.write_state()?, cf_id) {
                self.signal_background_worker();
            }
            return self.wait_for_background_maintenance();
        }
        if self.config.external_wal.enabled && self.bg_control.is_some() {
            self.wait_for_background_maintenance()?;
        }
        let _io_guard = lock_mutex(&self.manifest_io_lock, "CF-LSM manifest I/O lock")?;
        self.flush_cf_inline_locked(cf_id)
    }

    fn flush_cf_inline_locked(&self, cf_id: CfId) -> Result<(), DBError> {
        let pending = {
            let mut guard = self.write_state()?;
            let Some(mem) = guard.memtables.get(&cf_id).filter(|m| !m.entries.is_empty()) else {
                return Ok(());
            };
            let records = mem.snapshot_records();
            let max_seq = records.iter().map(|(_, r)| r.lsn).max().unwrap_or(0);
            let file_id = next_sstable_id_locked(&mut guard)?;
            PendingSstableWrite {
                cf_id,
                frozen_id: None,
                records,
                max_seq,
                file_id,
            }
        };
        let flushed = write_sstable_batch(&self.root, &self.config, vec![pending])?;
        let mut guard = self.write_state()?;
        if !guard.manifest.column_families.contains_key(&cf_id) {
            return Err(DBError::Corrupted(format!("missing CF {cf_id} on flush")));
        }
        let (_, cache_entries, _) = apply_flushed_to_manifest(
            &self.root,
            &mut guard.manifest,
            flushed,
            capture_cache_enabled(&self.config),
        );
        save_manifest_atomic(&self.root, &guard.manifest)?;
        if let Some(mem) = guard.memtables.get_mut(&cf_id) {
            mem.clear();
        }
        populate_cache_batch(self.cache.as_ref(), cache_entries);
        compact_cf_if_needed_with_cache(
            &self.root,
            cf_id,
            &mut guard.manifest,
            &self.config,
            self.cache.as_ref(),
        )
    }

    fn rotate_wal_and_reclaim(&mut self) -> Result<(), DBError> {
        let _io_guard = lock_mutex(&self.manifest_io_lock, "CF-LSM manifest I/O lock")?;
        let (_, cold) = advance_wal_segment_and_find_cold_cfs(
            &mut *self.write_state()?,
            self.config.max_retained_wal_segments as u64,
        )?;
        if let Some((target_floor, cfs)) = cold {
            for cf_id in cfs {
                self.flush_cf_inline_locked(cf_id)?;
            }
            let mut guard = self.write_state()?;
            guard.manifest.replay_start_segment =
                guard.manifest.replay_start_segment.max(target_floor);
            let floor = guard.manifest.replay_start_segment;
            guard.manifest.dropped_cfs.retain(|_, seg| *seg >= floor);
        }
        let floor = {
            let guard = self.read_state()?;
            save_manifest_atomic(&self.root, &guard.manifest)?;
            guard.manifest.replay_start_segment
        };
        cleanup_covered_wal_segments_at(&self.wal_dir, floor)
    }

    fn cleanup_orphan_sstables(&self) -> Result<(), DBError> {
        let sstable_root = self.root.join(SSTABLE_DIR);
        if !sstable_root.exists() {
            return Ok(());
        }
        let guard = self.read_state()?;
        let mut removed_any_cf = false;
        for cf_entry in fs::read_dir(&sstable_root)? {
            let cf_entry = cf_entry?;
            let Some(cf_id) = cf_entry.file_name().to_str().and_then(parse_cf_dir_id) else {
                continue;
            };
            let Some(cf) = guard.manifest.column_families.get(&cf_id) else {
                fs::remove_dir_all(cf_entry.path())?;
                removed_any_cf = true;
                continue;
            };
            for level_entry in fs::read_dir(cf_entry.path())? {
                let level_entry = level_entry?;
                let Some(level) = level_entry.file_name().to_str().and_then(parse_level_dir_id)
                else {
                    continue;
                };
                let live_ids: BTreeSet<u64> = cf
                    .levels
                    .get(&level)
                    .map(|files| files.iter().map(|m| m.file_id).collect())
                    .unwrap_or_default();
                let mut removed_file = false;
                for file_entry in fs::read_dir(level_entry.path())? {
                    let file_entry = file_entry?;
                    if let Some(file_id) =
                        file_entry.file_name().to_str().and_then(parse_sstable_file_id)
                        && !live_ids.contains(&file_id)
                    {
                        fs::remove_file(file_entry.path())?;
                        removed_file = true;
                    }
                }
                if removed_file {
                    sync_dir(&level_entry.path())?;
                }
            }
        }
        if removed_any_cf {
            sync_dir(&sstable_root)?;
        }
        Ok(())
    }

    pub fn get(
        &self,
        txn: Option<&CfLsmTxn>,
        cf_id: CfId,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DBError> {
        let guard = self.read_state()?;
        if let Some(t) = txn {
            if t.dropped_cfs.contains(&cf_id) {
                return Err(DBError::NotFound);
            }
            if let Some(staged) = t.writes.get(&cf_id).and_then(|w| w.get(key)) {
                return Ok(staged.clone());
            }
        }
        let Some(cf) = resolve_cf_for_read(&guard, txn, cf_id)? else {
            return Ok(None);
        };

        if let Some(record) = guard.memtables.get(&cf_id).and_then(|m| m.entries.get(key)) {
            return Ok(record_value(record));
        }
        if let Some(frozen_queue) = guard.frozen_memtables.get(&cf_id) {
            for frozen in frozen_queue.iter().rev() {
                if let Some(record) = frozen.entries.get(key) {
                    return Ok(record_value(record));
                }
            }
        }

        let mut best: Option<MemtableRecord> = None;
        for (&level, files) in &cf.levels {
            let iter: Box<dyn Iterator<Item = _>> = if level == 0 {
                Box::new(files.iter().rev())
            } else {
                Box::new(files.iter())
            };
            for meta in iter {
                let path = sstable_path(&self.root, cf_id, level, meta.file_id);
                if let Some(record) =
                    get_from_sstable_cached(&path, cf_id, meta, key, self.cache.as_ref())?
                    && best.as_ref().is_none_or(|cur| record.lsn > cur.lsn)
                {
                    best = Some(record);
                }
            }
        }
        Ok(best.and_then(|r| record_value(&r)))
    }

    pub fn scan_range(
        &self,
        txn: Option<&CfLsmTxn>,
        cf_id: CfId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        self.scan_range_limit(txn, cf_id, start, end, None)
    }

    pub fn scan_range_limit(
        &self,
        txn: Option<&CfLsmTxn>,
        cf_id: CfId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        let guard = self.read_state()?;
        self.scan_range_locked(&guard, txn, cf_id, start, end, limit)
    }

    fn scan_range_locked(
        &self,
        guard: &LsmState,
        txn: Option<&CfLsmTxn>,
        cf_id: CfId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let cf_opt = resolve_cf_for_read(guard, txn, cf_id)?;
        if range_is_empty(start, end) {
            return Ok(Vec::new());
        }

        let mut sources: Vec<RangeSource<'_>> = Vec::new();
        if let Some(cf_writes) = txn.and_then(|t| t.writes.get(&cf_id)) {
            sources.push(RangeSource::TxnWrites(cf_writes.range::<[u8], _>((start, end))));
        }
        if let Some(cf) = cf_opt {
            if let Some(mem) = guard.memtables.get(&cf_id) {
                sources.push(RangeSource::Memtable(mem.entries.range::<[u8], _>((start, end))));
            }
            if let Some(frozen_queue) = guard.frozen_memtables.get(&cf_id) {
                for frozen in frozen_queue {
                    sources.push(RangeSource::Memtable(
                        frozen.entries.range::<[u8], _>((start, end)),
                    ));
                }
            }
            for (&level, files) in &cf.levels {
                for meta in files {
                    let path = sstable_path(&self.root, cf_id, level, meta.file_id);
                    sources.push(RangeSource::Sstable(SstableRangeIter::open_cached(
                        &path,
                        cf_id,
                        meta,
                        start,
                        end,
                        Arc::clone(&self.cache),
                    )?));
                }
            }
        }

        let mut pending: Vec<Option<Option<Vec<u8>>>> = vec![None; sources.len()];
        let mut heap = BinaryHeap::new();
        for (idx, source) in sources.iter_mut().enumerate() {
            push_next_source_item(idx, source, &mut pending, &mut heap)?;
        }

        let cap = limit.map_or(1024, |n| n.min(1024));
        let mut out = Vec::with_capacity(cap);
        while let Some(Reverse((key, _, _, first_idx))) = heap.pop() {
            let winner = pending[first_idx].take().flatten();
            push_next_source_item(first_idx, &mut sources[first_idx], &mut pending, &mut heap)?;
            while heap.peek().is_some_and(|Reverse((peek_key, _, _, _))| peek_key == &key) {
                if let Some(Reverse((_, _, _, dup_idx))) = heap.pop() {
                    pending[dup_idx] = None;
                    push_next_source_item(dup_idx, &mut sources[dup_idx], &mut pending, &mut heap)?;
                }
            }
            if let Some(val) = winner {
                out.push((key, val));
                if limit.is_some_and(|max| out.len() == max) {
                    break;
                }
            }
        }
        Ok(out)
    }

    pub fn export_full_snapshot(&self) -> Result<CfLsmSnapshot, DBError> {
        self.wait_for_background_maintenance()?;
        let guard = self.read_state()?;
        let mut cfs = BTreeMap::new();
        for &cf_id in guard.manifest.column_families.keys() {
            let entries = self.scan_range_locked(
                &guard,
                None,
                cf_id,
                Bound::Unbounded,
                Bound::Unbounded,
                None,
            )?;
            cfs.insert(cf_id, entries);
        }
        Ok(CfLsmSnapshot { cfs })
    }

    pub fn replace_all_from_snapshot(&mut self, snapshot: &CfLsmSnapshot) -> Result<(), DBError> {
        if !snapshot.cfs.contains_key(&CATALOG_CF_ID) {
            return Err(DBError::Corrupted(
                "CF-LSM snapshot missing catalog column family".to_string(),
            ));
        }
        self.wait_for_background_maintenance()?;
        self.check_background_error()?;

        if self.bg_control.is_some() && !self.config.external_wal.enabled {
            let should_signal = {
                let mut guard = self.write_state()?;
                let cf_ids: Vec<CfId> = guard.memtables.keys().copied().collect();
                let froze_any = cf_ids
                    .into_iter()
                    .fold(false, |acc, cf_id| freeze_memtable_locked(&mut guard, cf_id) || acc);
                froze_any || total_frozen_count(&guard) > 0
            };
            if should_signal {
                self.signal_background_worker();
            }
            self.wait_for_background_maintenance()?;
        }

        if self.config.external_wal.enabled {
            self.checkpoint_all_cfs(None)?;
        } else {
            let _io_guard = lock_mutex(&self.manifest_io_lock, "CF-LSM manifest I/O lock")?;
            let dirty_cfs: Vec<CfId> = self
                .read_state()?
                .memtables
                .iter()
                .filter(|(_, mem)| !mem.entries.is_empty())
                .map(|(&cf_id, _)| cf_id)
                .collect();
            for cf_id in dirty_cfs {
                self.flush_cf_inline_locked(cf_id)?;
            }
            self.active_wal = None;
            self.active_wal_offset = 0;
            let floor = {
                let mut guard = self.write_state()?;
                let next_seg = guard
                    .manifest
                    .active_wal_segment
                    .checked_add(1)
                    .ok_or_else(|| DBError::StorageError("WAL segment id overflow".to_string()))?;
                guard.manifest.active_wal_segment = next_seg;
                guard.manifest.replay_start_segment = next_seg;
                guard.manifest.dropped_cfs.clear();
                save_manifest_atomic(&self.root, &guard.manifest)?;
                next_seg
            };
            cleanup_covered_wal_segments_at(&self.wal_dir, floor)?;
        }

        let txn = {
            let guard = self.read_state()?;
            let existing: BTreeSet<CfId> =
                guard.manifest.column_families.keys().copied().collect();
            let mut txn = CfLsmTxn::new();
            for &cf_id in &existing {
                if cf_id != CATALOG_CF_ID && !snapshot.cfs.contains_key(&cf_id) {
                    txn.drop_cf(cf_id);
                }
            }
            for (&cf_id, entries) in &snapshot.cfs {
                let existed = existing.contains(&cf_id);
                if cf_id != CATALOG_CF_ID && !existed {
                    txn.create_cf(cf_id);
                }
                if existed {
                    let incoming_keys: BTreeSet<&[u8]> =
                        entries.iter().map(|(k, _)| k.as_slice()).collect();
                    let current = self.scan_range_locked(
                        &guard,
                        None,
                        cf_id,
                        Bound::Unbounded,
                        Bound::Unbounded,
                        None,
                    )?;
                    for (old_key, _) in current {
                        if !incoming_keys.contains(old_key.as_slice()) {
                            txn.delete(cf_id, old_key);
                        }
                    }
                }
                for (key, value) in entries {
                    txn.put(cf_id, key.clone(), value.clone());
                }
            }
            txn
        };

        self.commit(txn)?;
        if self.bg_control.is_some() {
            self.wait_for_background_maintenance()?;
        }
        Ok(())
    }

    pub fn gc_unreferenced_cfs(&mut self, live_cf_ids: &BTreeSet<CfId>) -> Result<usize, DBError> {
        self.wait_for_background_maintenance()?;
        let mut stale: Vec<CfId> = self
            .read_state()?
            .manifest
            .column_families
            .keys()
            .copied()
            .filter(|id| *id != CATALOG_CF_ID && !live_cf_ids.contains(id))
            .collect();
        stale.sort_unstable();
        if !stale.is_empty() {
            let mut txn = self.begin_txn();
            for &cf_id in &stale {
                txn.drop_cf(cf_id);
            }
            self.commit(txn)?;
        }
        let mut removed = stale.len();
        let sstable_root = self.root.join(SSTABLE_DIR);
        if sstable_root.exists() {
            let mut orphan_dirs = Vec::new();
            for entry in fs::read_dir(&sstable_root)? {
                let entry = entry?;
                if let Some(cf_id) = entry.file_name().to_str().and_then(parse_cf_dir_id)
                    && cf_id != CATALOG_CF_ID
                    && !live_cf_ids.contains(&cf_id)
                {
                    orphan_dirs.push(cf_id);
                }
            }
            removed += orphan_dirs.len();
            remove_cf_dirs(&self.root, self.cache.as_ref(), &orphan_dirs)?;
        }
        Ok(removed)
    }

    pub fn list_cf_ids(&self) -> Vec<CfId> {
        self.state
            .read()
            .map(|guard| {
                guard
                    .manifest
                    .column_families
                    .keys()
                    .copied()
                    .filter(|&id| id != CATALOG_CF_ID)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn list_sstable_cf_dirs(&self) -> Result<Vec<CfId>, DBError> {
        let sstable_root = self.root.join(SSTABLE_DIR);
        if !sstable_root.exists() {
            return Ok(Vec::new());
        }
        let mut ids = Vec::new();
        for entry in fs::read_dir(sstable_root)? {
            let entry = entry?;
            if let Some(cf_id) = entry.file_name().to_str().and_then(parse_cf_dir_id) {
                ids.push(cf_id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    pub fn wal_dir(&self) -> PathBuf {
        self.wal_dir.clone()
    }

    pub fn active_wal_path(&self) -> PathBuf {
        let seg = self
            .state
            .read()
            .map(|guard| guard.manifest.active_wal_segment)
            .unwrap_or(0);
        wal::segment_path(&self.wal_dir, seg)
    }

    pub fn wal_segment_count(&self) -> Result<usize, DBError> {
        Ok(wal::list_wal_segments(&self.wal_dir)?.len())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn verify_all(&self) -> Result<CfLsmStats, DBError> {
        self.wait_for_background_maintenance()?;
        let guard = self.read_state()?;
        let mut cf_stats = BTreeMap::new();
        for (&cf_id, cf) in &guard.manifest.column_families {
            let mut sstable_count = 0usize;
            for (&level, files) in &cf.levels {
                if level >= 1 {
                    for pair in files.windows(2) {
                        if pair[0].largest_key >= pair[1].smallest_key {
                            return Err(DBError::Corrupted(format!(
                                "CF {cf_id} level {level} SSTables overlap"
                            )));
                        }
                    }
                }
                for meta in files {
                    verify_sstable(&sstable_path(&self.root, cf_id, level, meta.file_id), meta)?;
                    sstable_count += 1;
                }
            }
            let active_entries = guard.memtables.get(&cf_id).map_or(0, |m| m.entries.len());
            let frozen_entries: usize = guard
                .frozen_memtables
                .get(&cf_id)
                .map_or(0, |q| q.iter().map(|f| f.entries.len()).sum());
            cf_stats.insert(
                cf_id,
                CfStats {
                    sstable_count,
                    level_count: cf.levels.len(),
                    memtable_entries: active_entries.saturating_add(frozen_entries),
                },
            );
        }

        let sstable_root = self.root.join(SSTABLE_DIR);
        if sstable_root.exists() {
            for cf_entry in fs::read_dir(&sstable_root)? {
                let cf_entry = cf_entry?;
                let Some(cf_id) = cf_entry.file_name().to_str().and_then(parse_cf_dir_id) else {
                    return Err(DBError::Corrupted(format!(
                        "unexpected entry in sstable root: {}",
                        cf_entry.path().display()
                    )));
                };
                if guard.pending_dropped_cfs.contains(&cf_id) {
                    continue;
                }
                let Some(cf) = guard.manifest.column_families.get(&cf_id) else {
                    return Err(DBError::Corrupted(format!(
                        "orphan CF directory on disk: cf-{cf_id}"
                    )));
                };
                for level_entry in fs::read_dir(cf_entry.path())? {
                    let level_entry = level_entry?;
                    let Some(level) = level_entry.file_name().to_str().and_then(parse_level_dir_id)
                    else {
                        return Err(DBError::Corrupted(format!(
                            "unexpected entry in CF dir: {}",
                            level_entry.path().display()
                        )));
                    };
                    let live_ids: BTreeSet<u64> = cf
                        .levels
                        .get(&level)
                        .map(|files| files.iter().map(|m| m.file_id).collect())
                        .unwrap_or_default();
                    for file_entry in fs::read_dir(level_entry.path())? {
                        let file_entry = file_entry?;
                        let Some(file_id) =
                            file_entry.file_name().to_str().and_then(parse_sstable_file_id)
                        else {
                            return Err(DBError::Corrupted(format!(
                                "unexpected file in level dir: {}",
                                file_entry.path().display()
                            )));
                        };
                        if !live_ids.contains(&file_id) {
                            return Err(DBError::Corrupted(format!(
                                "orphan SSTable file on disk: {}",
                                file_entry.path().display()
                            )));
                        }
                    }
                }
            }
        }

        wal::recover_segments(&self.wal_dir, guard.manifest.replay_start_segment)?;
        Ok(CfLsmStats {
            cf_stats,
            wal_segment_count: wal::list_wal_segments(&self.wal_dir)?.len(),
            committed_sequence: guard.manifest.committed_sequence,
        })
    }
}

impl Drop for CfLsmStore {
    fn drop(&mut self) {
        if let Some(control) = &self.bg_control {
            if let Ok(mut ctrl) = control.0.lock() {
                ctrl.shutdown = true;
                ctrl.progress_seq = ctrl.progress_seq.saturating_add(1);
                control.1.notify_all();
            }
        }
        if let Some(handle) = self.bg_worker.take() {
            let _ = handle.join();
        }
        self.active_wal = None;
        let _ = self._lock_file.unlock();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::cf_lsm::{
        AsyncCheckpointConfig, BlockCacheConfig, ExternalWalConfig, FaultInjectingBlockCache,
    };

    fn tight_config() -> CfLsmConfig {
        CfLsmConfig {
            memtable_size_threshold: 64,
            max_level0_files: 2,
            target_sstable_bytes: 128,
            level_base_bytes: 256,
            level_size_multiplier: 2,
            wal_segment_size: 256,
            max_retained_wal_segments: 2,
            bloom_false_positive_rate: 0.01,
            ..CfLsmConfig::default()
        }
    }

    fn external_wal_cfg(mem_bytes: usize) -> CfLsmConfig {
        CfLsmConfig {
            memtable_size_threshold: mem_bytes,
            external_wal: ExternalWalConfig::enabled(),
            ..tight_config()
        }
    }

    fn cache_cfg(mem_bytes: usize) -> CfLsmConfig {
        CfLsmConfig {
            memtable_size_threshold: mem_bytes,
            block_cache: BlockCacheConfig::enabled(4 * 1024 * 1024),
            ..tight_config()
        }
    }

    fn commit_with(store: &mut CfLsmStore, build: impl FnOnce(&mut CfLsmTxn)) {
        let mut txn = store.begin_txn();
        build(&mut txn);
        store.commit(txn).unwrap();
    }

    fn assert_gets(store: &CfLsmStore, cases: &[(CfId, &[u8], Option<&[u8]>)]) {
        for &(cf_id, key, expected) in cases {
            assert_eq!(store.get(None, cf_id, key).unwrap().as_deref(), expected);
        }
    }

    fn encode_put_txn(txn_id: u64, seq: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
        wal::encode_transaction(
            txn_id,
            &[WalOp::Put {
                cf_id: 0,
                seq,
                key: key.to_vec(),
                value: value.to_vec(),
            }],
        )
        .unwrap()
    }

    fn open_with_fault_cache(
        dir: &Path,
        cfg: CfLsmConfig,
    ) -> (CfLsmStore, Arc<FaultInjectingBlockCache<ClockRingBlockCache>>) {
        let fault_cache = Arc::new(FaultInjectingBlockCache::new(ClockRingBlockCache::new(
            4 * 1024 * 1024,
        )));
        let store = CfLsmStore::open_with_cache(
            dir,
            cfg,
            Some(Arc::clone(&fault_cache) as Arc<dyn SstableBlockCache>),
        )
        .unwrap();
        (store, fault_cache)
    }

    #[test]
    fn multi_cf_flush_compaction_tombstone_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = tight_config();
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();

        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            txn.create_cf(2);
            txn.put(1, b"a".to_vec(), vec![1; 40]);
            txn.put(1, b"b".to_vec(), vec![2; 40]);
            txn.put(2, b"".to_vec(), vec![]);
            txn.put(2, b"big".to_vec(), vec![7; 5000]);
        });
        for i in 0..8u8 {
            commit_with(&mut store, |txn| txn.put(1, vec![b'k', i], vec![i; 48]));
        }
        commit_with(&mut store, |txn| {
            txn.delete(1, b"a".to_vec());
            txn.put(1, b"c".to_vec(), vec![3; 80]);
        });

        let expected_b = vec![2; 40];
        let expected_big = vec![7; 5000];
        let expected = [
            (1, b"a".as_slice(), None),
            (1, b"b".as_slice(), Some(expected_b.as_slice())),
            (2, b"".as_slice(), Some(b"".as_slice())),
            (2, b"big".as_slice(), Some(expected_big.as_slice())),
        ];
        assert_gets(&store, &expected);
        assert!(store.verify_all().unwrap().cf_stats[&1].sstable_count > 0);
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_gets(&reopened, &expected);
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn drop_cf_removes_directory_and_cold_cf_wal_reclaims() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 4096,
            wal_segment_size: 200,
            max_retained_wal_segments: 2,
            ..tight_config()
        };
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            txn.create_cf(2);
            txn.put(1, b"cold".to_vec(), b"value".to_vec());
            txn.put(2, b"drop-me".to_vec(), vec![9; 128]);
        });
        for i in 0..6u8 {
            commit_with(&mut store, |txn| txn.put(2, vec![i], vec![i; 180]));
        }
        assert!(store.wal_segment_count().unwrap() <= 2);

        commit_with(&mut store, |txn| txn.drop_cf(2));
        assert!(!cf_dir(dir.path(), 2).exists());
        assert_eq!(store.list_cf_ids(), vec![1]);
        let _ = store.verify_all().unwrap();
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_gets(&reopened, &[(1, b"cold", Some(b"value"))]);
        assert!(!cf_dir(dir.path(), 2).exists());
        assert_eq!(reopened.list_cf_ids(), vec![1]);
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn mid_wal_corruption_before_commit_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir).unwrap();
        let mut combined = encode_put_txn(1, 1, b"a", b"1");
        combined.extend_from_slice(&encode_put_txn(2, 2, b"b", b"2"));
        combined[0] ^= 0xff;
        fs::write(wal::segment_path(&wal_dir, 0), &combined).unwrap();
        assert!(matches!(
            wal::recover_segments(&wal_dir, 0),
            Err(DBError::Corrupted(_))
        ));
    }

    #[test]
    fn torn_final_tail_recovers_prior_committed_txn() {
        let dir = tempfile::tempdir().unwrap();
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir).unwrap();
        let t1 = encode_put_txn(1, 1, b"a", b"1");
        let t2 = encode_put_txn(2, 2, b"b", b"2");
        let mut combined = t1.clone();
        combined.extend_from_slice(&t2[..t2.len() - 5]);
        fs::write(wal::segment_path(&wal_dir, 0), &combined).unwrap();
        let recovered = wal::recover_segments(&wal_dir, 0).unwrap();
        assert_eq!(recovered.highest_segment, 0);
        assert_eq!(recovered.txns.len(), 1);
        assert_eq!(recovered.txns[0].txn_id, 1);
        assert_eq!(recovered.highest_segment_valid_end, t1.len() as u64);
    }

    #[test]
    fn snapshot_export_install_drops_and_reuses_cf_ids_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = tight_config();
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();

        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            txn.create_cf(2);
            txn.put(CATALOG_CF_ID, b"meta".to_vec(), b"v1".to_vec());
            txn.put(1, b"k1".to_vec(), b"alpha".to_vec());
            txn.put(2, b"k2".to_vec(), b"beta".to_vec());
        });

        let snap = store.export_full_snapshot().unwrap();
        assert_eq!(snap.cfs.len(), 3);
        assert_eq!(snap.cfs[&1], vec![(b"k1".to_vec(), b"alpha".to_vec())]);
        assert_eq!(snap.cfs[&2], vec![(b"k2".to_vec(), b"beta".to_vec())]);

        commit_with(&mut store, |mutate| {
            mutate.drop_cf(2);
            mutate.create_cf(3);
            mutate.put(CATALOG_CF_ID, b"meta".to_vec(), b"v2".to_vec());
            mutate.put(CATALOG_CF_ID, b"extra".to_vec(), b"drop-me".to_vec());
            mutate.put(1, b"k1".to_vec(), b"mutated".to_vec());
            mutate.put(1, b"k3".to_vec(), b"extra".to_vec());
            mutate.put(3, b"k9".to_vec(), b"temp".to_vec());
        });

        let expected = [
            (CATALOG_CF_ID, b"meta".as_slice(), Some(b"v1".as_slice())),
            (CATALOG_CF_ID, b"extra".as_slice(), None),
            (1, b"k1".as_slice(), Some(b"alpha".as_slice())),
            (1, b"k3".as_slice(), None),
            (2, b"k2".as_slice(), Some(b"beta".as_slice())),
        ];
        store.replace_all_from_snapshot(&snap).unwrap();
        assert_eq!(store.list_cf_ids(), vec![1, 2]);
        assert_gets(&store, &expected);
        let _ = store.verify_all().unwrap();
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.list_cf_ids(), vec![1, 2]);
        assert_gets(&reopened, &expected);
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn external_wal_default_is_disabled() {
        assert!(!ExternalWalConfig::default().enabled);
        assert!(!CfLsmConfig::default().external_wal.enabled);
        assert!(ExternalWalConfig::enabled().enabled);
    }

    #[test]
    fn external_wal_skips_local_wal_and_checkpoints_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = external_wal_cfg(32);

        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            txn.put(CATALOG_CF_ID, b"ckpt".to_vec(), b"v1".to_vec());
            txn.put(1, b"k1".to_vec(), b"initial".to_vec());
        });
        assert_eq!(store.wal_segment_count().unwrap(), 0);
        assert!(store.dirty_memtable_bytes().unwrap() > 0);
        store.checkpoint_all_cfs(Some((b"raft_applied", b"10"))).unwrap();
        assert_eq!(store.dirty_memtable_bytes().unwrap(), 0);
        assert_eq!(store.wal_segment_count().unwrap(), 0);

        commit_with(&mut store, |txn| {
            txn.create_cf(2);
            txn.put(CATALOG_CF_ID, b"ckpt".to_vec(), b"v2".to_vec());
            txn.put(1, b"k1".to_vec(), vec![b'x'; 128]);
            txn.put(1, b"k2".to_vec(), vec![b'y'; 128]);
            txn.put(2, b"c2".to_vec(), b"unckpt".to_vec());
        });
        assert_eq!(store.wal_segment_count().unwrap(), 0);
        assert!(store.dirty_memtable_bytes().unwrap() > 0);
        drop(store);

        let mut reopened = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        assert_eq!(reopened.list_cf_ids(), vec![1]);
        assert_gets(
            &reopened,
            &[
                (CATALOG_CF_ID, b"ckpt", Some(b"v1")),
                (CATALOG_CF_ID, b"raft_applied", Some(b"10")),
                (1, b"k1", Some(b"initial")),
                (1, b"k2", None),
            ],
        );
        assert_eq!(reopened.wal_segment_count().unwrap(), 0);

        commit_with(&mut reopened, |txn| {
            txn.create_cf(2);
            txn.put(CATALOG_CF_ID, b"ckpt".to_vec(), b"v3".to_vec());
            txn.put(1, b"k1".to_vec(), b"committed".to_vec());
            txn.put(2, b"c2".to_vec(), b"saved".to_vec());
        });
        reopened.checkpoint_all_cfs(Some((b"raft_applied", b"20"))).unwrap();
        drop(reopened);

        let final_store = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(final_store.list_cf_ids(), vec![1, 2]);
        assert_gets(
            &final_store,
            &[
                (CATALOG_CF_ID, b"ckpt", Some(b"v3")),
                (CATALOG_CF_ID, b"raft_applied", Some(b"20")),
                (1, b"k1", Some(b"committed")),
                (2, b"c2", Some(b"saved")),
            ],
        );
        assert_eq!(final_store.wal_segment_count().unwrap(), 0);
        let _ = final_store.verify_all().unwrap();
    }

    #[test]
    fn scan_range_limit_matches_scan_range_across_layers_and_large_sstable() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 1024 * 1024,
            max_level0_files: 2,
            target_sstable_bytes: 256,
            level_base_bytes: 512,
            level_size_multiplier: 2,
            ..CfLsmConfig::default()
        };
        let mut store = CfLsmStore::open(dir.path(), cfg).unwrap();

        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            for i in 0..40u32 {
                txn.put(1, format!("k{i:03}").into_bytes(), format!("s1-{i}").into_bytes());
            }
        });
        store.flush_cf(1).unwrap();

        commit_with(&mut store, |txn| {
            for i in (0..40u32).step_by(3) {
                txn.delete(1, format!("k{i:03}").into_bytes());
            }
            for i in 10..20u32 {
                txn.put(1, format!("k{i:03}").into_bytes(), format!("s2-{i}").into_bytes());
            }
        });
        store.flush_cf(1).unwrap();

        commit_with(&mut store, |txn| {
            txn.put(1, b"k005".to_vec(), b"mem-5".to_vec());
            txn.delete(1, b"k008".to_vec());
        });
        freeze_memtable_locked(&mut *store.write_state().unwrap(), 1);
        commit_with(&mut store, |txn| {
            txn.put(1, b"k007".to_vec(), b"mem2-7".to_vec());
            txn.delete(1, b"k011".to_vec());
        });

        let mut overlay = store.begin_txn();
        overlay.put(1, b"k002".to_vec(), b"txn-2".to_vec());
        overlay.delete(1, b"k007".to_vec());
        overlay.put(1, b"k013".to_vec(), b"txn-13".to_vec());

        assert!(
            store
                .scan_range_limit(Some(&overlay), 1, Bound::Unbounded, Bound::Unbounded, Some(0))
                .unwrap()
                .is_empty()
        );

        let full = store
            .scan_range(Some(&overlay), 1, Bound::Unbounded, Bound::Unbounded)
            .unwrap();
        for lim in [1usize, 3, 5, 10, 25, 100] {
            let bounded = store
                .scan_range_limit(Some(&overlay), 1, Bound::Unbounded, Bound::Unbounded, Some(lim))
                .unwrap();
            assert_eq!(bounded, full.iter().take(lim).cloned().collect::<Vec<_>>());
        }
        assert_eq!(
            store
                .scan_range_limit(Some(&overlay), 1, Bound::Unbounded, Bound::Unbounded, None)
                .unwrap(),
            full
        );

        let sub_full = store
            .scan_range(
                Some(&overlay),
                1,
                Bound::Included(b"k005".as_slice()),
                Bound::Excluded(b"k020".as_slice()),
            )
            .unwrap();
        let sub_lim = store
            .scan_range_limit(
                Some(&overlay),
                1,
                Bound::Included(b"k005".as_slice()),
                Bound::Excluded(b"k020".as_slice()),
                Some(4),
            )
            .unwrap();
        assert_eq!(sub_lim, sub_full.into_iter().take(4).collect::<Vec<_>>());

        commit_with(&mut store, |txn| {
            txn.create_cf(2);
            for i in 0..10_000u32 {
                txn.put(2, format!("row-{i:05}").into_bytes(), format!("val-{i:05}").into_bytes());
            }
        });
        store.flush_cf(2).unwrap();

        let mid = store
            .scan_range_limit(
                None,
                2,
                Bound::Included(b"row-05432".as_slice()),
                Bound::Unbounded,
                Some(10),
            )
            .unwrap();
        let expected_mid: Vec<_> = (5432..5442u32)
            .map(|i| (format!("row-{i:05}").into_bytes(), format!("val-{i:05}").into_bytes()))
            .collect();
        assert_eq!(mid, expected_mid);
    }

    #[test]
    fn async_checkpoint_defaults_and_validation_fail_closed() {
        let defaults = AsyncCheckpointConfig::default();
        assert!(!defaults.enabled);
        assert_eq!(defaults.max_pending_checkpoints, 4);
        assert!(!CfLsmConfig::default().async_checkpoint.enabled);

        for invalid in [
            CfLsmConfig {
                async_checkpoint: AsyncCheckpointConfig::enabled(),
                ..CfLsmConfig::default()
            },
            CfLsmConfig {
                external_wal: ExternalWalConfig::enabled(),
                async_checkpoint: AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(0),
                ..CfLsmConfig::default()
            },
        ] {
            assert!(matches!(invalid.validate(), Err(DBError::StorageError(_))));
        }

        let dir = tempfile::tempdir().unwrap();
        let sync_cfg = CfLsmConfig {
            external_wal: ExternalWalConfig::enabled(),
            ..tight_config()
        };
        let mut store = CfLsmStore::open(dir.path(), sync_cfg).unwrap();
        assert!(matches!(
            store.schedule_async_checkpoint_all_cfs(Some((b"k", b"v"))),
            Err(DBError::StorageError(_))
        ));
    }

    #[test]
    fn async_checkpoint_concurrent_reads_reopen_and_ddl_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            async_checkpoint: AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(2),
            ..external_wal_cfg(64)
        };
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();

        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            txn.create_cf(2);
            txn.put(1, b"k1".to_vec(), vec![1u8; 48]);
            txn.put(2, b"c2".to_vec(), vec![2u8; 48]);
        });
        assert!(store.active_memtable_bytes().unwrap() > 0);
        assert!(store.schedule_async_checkpoint_all_cfs(Some((b"raft_applied", b"1"))).unwrap() >= 1);
        assert_eq!(store.active_memtable_bytes().unwrap(), 0);

        for i in 0..8u8 {
            commit_with(&mut store, |txn| {
                txn.put(1, format!("key-{i}").into_bytes(), vec![i; 64]);
            });
            assert_eq!(store.get(None, 1, b"k1").unwrap(), Some(vec![1u8; 48]));
            assert_eq!(
                store.get(None, 1, format!("key-{i}").as_bytes()).unwrap(),
                Some(vec![i; 64])
            );
            let pending_now = store
                .schedule_async_checkpoint_all_cfs(Some((
                    b"raft_applied",
                    format!("{}", i + 2).as_bytes(),
                )))
                .unwrap();
            if pending_now >= 2 {
                store.wait_for_pending_checkpoints_below(2).unwrap();
            }
        }

        commit_with(&mut store, |txn| {
            txn.drop_cf(2);
            txn.create_cf(3);
            txn.put(3, b"k3".to_vec(), b"v3".to_vec());
        });
        store
            .schedule_async_checkpoint_all_cfs(Some((b"raft_applied", b"100")))
            .unwrap();
        store.wait_for_background_maintenance().unwrap();
        assert_eq!(store.pending_checkpoint_count().unwrap(), 0);
        assert!(store.background_maintenance_metrics().flushes > 0);
        assert!(!cf_dir(dir.path(), 2).exists());
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.list_cf_ids(), vec![1, 3]);
        assert_gets(
            &reopened,
            &[
                (1, b"k1", Some(&[1u8; 48][..])),
                (3, b"k3", Some(b"v3")),
                (CATALOG_CF_ID, b"raft_applied", Some(b"100")),
            ],
        );
        for i in 0..8u8 {
            assert_eq!(
                reopened.get(None, 1, format!("key-{i}").as_bytes()).unwrap(),
                Some(vec![i; 64])
            );
        }
        assert_eq!(reopened.wal_segment_count().unwrap(), 0);
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn async_checkpoint_drop_before_flush_recovers_consistent_checkpoint_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            async_checkpoint: AsyncCheckpointConfig::enabled(),
            ..external_wal_cfg(64)
        };
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();

        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            txn.put(1, b"a".to_vec(), b"v1".to_vec());
        });
        store.checkpoint_all_cfs(Some((b"raft_applied", b"1"))).unwrap();

        commit_with(&mut store, |txn| {
            txn.create_cf(2);
            txn.put(1, b"a".to_vec(), b"v2".to_vec());
            txn.put(2, b"b".to_vec(), b"unflushed".to_vec());
        });
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.list_cf_ids(), vec![1]);
        assert_gets(
            &reopened,
            &[
                (1, b"a", Some(b"v1")),
                (CATALOG_CF_ID, b"raft_applied", Some(b"1")),
            ],
        );
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn block_cache_flush_write_through_serves_reads_from_ram() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cache_cfg(1024 * 1024);
        let mut store = CfLsmStore::open(dir.path(), cfg).unwrap();

        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            for i in 0..10u32 {
                txn.put(1, format!("k-{i:02}").into_bytes(), format!("v-{i:02}").into_bytes());
            }
        });
        store.flush_cf(1).unwrap();

        let after_flush = store.block_cache_metrics();
        assert!(after_flush.enabled);
        assert!(after_flush.entry_count >= 2);
        assert_eq!(after_flush.misses, 0);

        for i in 0..10u32 {
            assert_eq!(
                store.get(None, 1, format!("k-{i:02}").as_bytes()).unwrap(),
                Some(format!("v-{i:02}").into_bytes())
            );
        }
        let after_reads = store.block_cache_metrics();
        assert!(after_reads.hits >= 20);
        assert_eq!(after_reads.misses, 0);
        assert!(after_reads.bytes_used <= after_reads.capacity_bytes);
    }

    #[test]
    fn block_cache_invalidates_on_compaction_and_drop_cf() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cache_cfg(64);
        let (mut store, fault_cache) = open_with_fault_cache(dir.path(), cfg);

        commit_with(&mut store, |txn| txn.create_cf(1));
        for i in 0..6u8 {
            commit_with(&mut store, |txn| txn.put(1, vec![b'k', i], vec![i; 80]));
        }
        assert!(fault_cache.invalidated_sstables() > 0);

        commit_with(&mut store, |txn| txn.drop_cf(1));
        assert!(fault_cache.invalidated_cfs() >= 1);
        assert_eq!(store.block_cache_metrics().bytes_used, 0);
        assert_eq!(store.block_cache_metrics().entry_count, 0);
    }

    #[test]
    fn block_cache_miss_on_corrupt_sstable_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cache_cfg(1024 * 1024);
        let (mut store, fault_cache) = open_with_fault_cache(dir.path(), cfg);

        commit_with(&mut store, |txn| {
            txn.create_cf(1);
            txn.put(1, b"alpha".to_vec(), b"value".to_vec());
        });
        store.flush_cf(1).unwrap();

        let file_id = store.read_state().unwrap().manifest.column_families[&1].levels[&0][0].file_id;
        let path = sstable_path(dir.path(), 1, 0, file_id);
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(&path, &bytes).unwrap();

        fault_cache.set_force_miss(true);
        assert!(matches!(
            store.get(None, 1, b"alpha"),
            Err(DBError::Corrupted(_))
        ));
        assert!(fault_cache.forced_misses() > 0);
    }

    #[test]
    fn manual_step_async_checkpoint_and_compaction_without_bg_thread() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 64,
            max_level0_files: 2,
            target_sstable_bytes: 128,
            level_base_bytes: 256,
            level_size_multiplier: 2,
            external_wal: ExternalWalConfig::enabled(),
            async_checkpoint: AsyncCheckpointConfig::enabled()
                .with_max_pending_checkpoints(2)
                .with_manual_step(true),
            ..tight_config()
        };
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        assert!(store.bg_worker.is_none());
        assert!(store.background_maintenance_metrics().worker_active);

        commit_with(&mut store, |txn| txn.create_cf(1));
        for i in 0..5u8 {
            commit_with(&mut store, |txn| txn.put(1, vec![b'k', i], vec![i + 1; 80]));
            assert!(store.schedule_async_checkpoint_all_cfs(Some((b"applied", &[i]))).unwrap() >= 1);
            assert!(store.step_background_once().unwrap());
        }

        assert!(!store.step_background_once().unwrap());
        store.wait_for_background_maintenance().unwrap();
        let metrics = store.background_maintenance_metrics();
        assert!(metrics.worker_active);
        assert!(metrics.flushes >= 5);
        assert!(metrics.compactions >= 1);
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        for i in 0..5u8 {
            assert_eq!(
                reopened.get(None, 1, &[b'k', i]).unwrap(),
                Some(vec![i + 1; 80])
            );
        }
        assert_gets(&reopened, &[(CATALOG_CF_ID, b"applied", Some(&[4][..]))]);
        let _ = reopened.verify_all().unwrap();
    }
}
