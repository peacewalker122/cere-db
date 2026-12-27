use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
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
    SstableRangeIter, WrittenCachePayload, get_from_sstable_cached, scan_sstable_cached,
    verify_sstable, write_sstable_with_cache,
};
use crate::storage::cf_lsm::wal::{self, ActiveWalFile, WalOp};
use crate::storage::cf_lsm::{
    BackgroundMaintenanceMetrics, CATALOG_CF_ID, CF_LSM_ROOT_MARKER, CfId, CfLsmConfig,
    CfLsmSnapshot, CfLsmStats, CfStats,
};
use crate::storage::record::{MemtableRecord, RecordType};

const WAL_DIR: &str = "wal";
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

struct WorkerControl {
    shutdown: bool,
    busy: bool,
    work_epoch: u64,
    processed_epoch: u64,
    progress_seq: u64,
    last_error: Option<DBError>,
}

impl Default for WorkerControl {
    fn default() -> Self {
        Self {
            shutdown: false,
            busy: false,
            work_epoch: 0,
            processed_epoch: 0,
            progress_seq: 0,
            last_error: None,
        }
    }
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

fn sync_dir(path: &Path) -> Result<(), DBError> {
    File::open(path)?.sync_all()?;
    Ok(())
}

fn sync_parent_dir(path: &Path) -> Result<(), DBError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    sync_dir(parent)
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

    let mut entries = Vec::new();
    for entry in fs::read_dir(root)? {
        entries.push(entry?.file_name());
    }
    if entries.is_empty() {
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
    let contents = fs::read(&marker_path)?;
    if contents != CF_LSM_ROOT_MARKER.as_bytes() {
        return Err(DBError::Corrupted(format!(
            "invalid CF-LSM root marker at {}",
            marker_path.display()
        )));
    }
    Ok(false)
}

fn write_marker_durable(root: &Path) -> Result<(), DBError> {
    let marker = root.join(CF_LSM_ROOT_MARKER);
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&marker)?;
    file.write_all(CF_LSM_ROOT_MARKER.as_bytes())?;
    file.flush()?;
    file.sync_all()?;
    sync_dir(root)
}

fn parse_cf_dir_id(name: &str) -> Option<CfId> {
    let stem = name.strip_prefix(CF_PREFIX)?;
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<CfId>().ok()
}

fn parse_level_dir_id(name: &str) -> Option<u32> {
    let stem = name.strip_prefix(LEVEL_PREFIX)?;
    if stem.is_empty() || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u32>().ok()
}

fn parse_sstable_file_id(name: &str) -> Option<u64> {
    let stem = name.strip_prefix(SST_PREFIX)?.strip_suffix(".dat")?;
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u64>().ok()
}

fn key_in_bounds(key: &[u8], start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
    let start_ok = match start {
        Bound::Included(s) => key >= s,
        Bound::Excluded(s) => key > s,
        Bound::Unbounded => true,
    };
    let end_ok = match end {
        Bound::Included(e) => key <= e,
        Bound::Excluded(e) => key < e,
        Bound::Unbounded => true,
    };
    start_ok && end_ok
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

fn frozen_count_for_cf(state: &LsmState, cf_id: CfId) -> usize {
    state
        .frozen_memtables
        .get(&cf_id)
        .map_or(0, VecDeque::len)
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
    for queue in state.frozen_memtables.values() {
        for frozen in queue {
            floor = floor.min(frozen.min_wal_segment);
        }
    }
    floor
}

fn merge_monotonic_manifest(next: &mut ManifestData, current: &ManifestData) {
    next.committed_sequence = next.committed_sequence.max(current.committed_sequence);
    next.active_wal_segment = next.active_wal_segment.max(current.active_wal_segment);
    next.next_sstable_file_id = next.next_sstable_file_id.max(current.next_sstable_file_id);
}

fn alloc_sstable_file_id(state: &RwLock<LsmState>) -> Result<u64, DBError> {
    let mut guard = state
        .write()
        .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
    let file_id = guard.manifest.next_sstable_file_id;
    guard.manifest.next_sstable_file_id = guard
        .manifest
        .next_sstable_file_id
        .checked_add(1)
        .ok_or_else(|| DBError::StorageError("SSTable file_id overflow".to_string()))?;
    Ok(file_id)
}

fn cleanup_covered_wal_segments_at(wal_dir: &Path, replay_start_segment: u64) -> Result<(), DBError> {
    let mut removed = false;
    for seg_id in wal::list_wal_segments(wal_dir)? {
        if seg_id < replay_start_segment {
            let path = wal::segment_path(wal_dir, seg_id);
            if path.exists() {
                fs::remove_file(path)?;
                removed = true;
            }
        }
    }
    if removed {
        sync_dir(wal_dir)?;
    }
    Ok(())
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

fn process_frozen_memtable(
    ctx: &BackgroundContext,
    frozen: &Arc<FrozenMemtable>,
) -> Result<(), DBError> {
    let records: Vec<(Vec<u8>, MemtableRecord)> = frozen
        .entries
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let file_id = alloc_sstable_file_id(&ctx.state)?;
    let path = sstable_path(&ctx.root, frozen.cf_id, 0, file_id);
    let capture_cache = ctx.config.block_cache.enabled && ctx.config.block_cache.write_through;
    let (meta, cached_payload) = write_sstable_with_cache(
        &path,
        file_id,
        0,
        &records,
        ctx.config.bloom_false_positive_rate,
        capture_cache,
    )?;

    let cf_present = {
        let _io_guard = ctx
            .manifest_io_lock
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string()))?;
        let mut next_manifest = {
            let guard = ctx
                .state
                .read()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
            guard.manifest.clone()
        };
        let cf_present = if let Some(cf) = next_manifest.column_families.get_mut(&frozen.cf_id) {
            cf.flushed_seq = cf.flushed_seq.max(frozen.max_seq);
            cf.levels.entry(0).or_default().push(meta);
            true
        } else {
            false
        };
        if cf_present {
            save_manifest_atomic(&ctx.root, &next_manifest)?;
        }
        {
            let mut guard = ctx
                .state
                .write()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
            if cf_present {
                merge_monotonic_manifest(&mut next_manifest, &guard.manifest);
                guard.manifest = next_manifest;
            }
            if let Some(queue) = guard.frozen_memtables.get_mut(&frozen.cf_id) {
                if queue.front().is_some_and(|f| f.id == frozen.id) {
                    queue.pop_front();
                } else {
                    queue.retain(|f| f.id != frozen.id);
                }
                if queue.is_empty() {
                    guard.frozen_memtables.remove(&frozen.cf_id);
                }
            }
        }
        if !cf_present && path.exists() {
            let _ = fs::remove_file(&path);
        }
        cf_present
    };

    if cf_present && capture_cache {
        populate_cache_from_write(ctx.cache.as_ref(), frozen.cf_id, file_id, cached_payload);
    }

    ctx.metrics.flushes.fetch_add(1, Ordering::Relaxed);
    bump_worker_progress(&ctx.control);

    while !is_worker_shutdown(&ctx.control) {
        let manifest_snap = {
            let guard = ctx
                .state
                .read()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
            guard.manifest.clone()
        };
        let Some(plan) =
            plan_next_compaction(&ctx.root, frozen.cf_id, &manifest_snap, &ctx.config)?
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
            let _io_guard = ctx
                .manifest_io_lock
                .lock()
                .map_err(|_| {
                    DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string())
                })?;
            let mut next_manifest = {
                let guard = ctx
                    .state
                    .read()
                    .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
                guard.manifest.clone()
            };
            if !next_manifest.column_families.contains_key(&frozen.cf_id) {
                for meta in &new_outputs {
                    let out_path =
                        sstable_path(&ctx.root, plan.cf_id, plan.target_level, meta.file_id);
                    if out_path.exists() {
                        let _ = fs::remove_file(out_path);
                    }
                }
                break;
            }
            apply_compaction_to_manifest(&plan, new_outputs, &mut next_manifest);
            save_manifest_atomic(&ctx.root, &next_manifest)?;
            {
                let mut guard = ctx
                    .state
                    .write()
                    .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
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

fn try_reclaim_wal(ctx: &BackgroundContext) -> Result<bool, DBError> {
    let needs_reclaim = {
        let guard = ctx
            .state
            .read()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
        compute_safe_wal_floor_locked(&guard) > guard.manifest.replay_start_segment
    };
    if !needs_reclaim {
        return Ok(false);
    }
    let reclaimed = {
        let _io_guard = ctx
            .manifest_io_lock
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string()))?;
        let (safe_floor, mut next_manifest) = {
            let guard = ctx
                .state
                .read()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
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
            let mut guard = ctx
                .state
                .write()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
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

fn process_frozen_checkpoint(
    ctx: &BackgroundContext,
    checkpoint: &FrozenCheckpoint,
) -> Result<(), DBError> {
    let capture_cache = ctx.config.block_cache.enabled && ctx.config.block_cache.write_through;
    let mut written_paths = Vec::with_capacity(checkpoint.items.len());
    let mut flushed = Vec::with_capacity(checkpoint.items.len());
    for frozen in &checkpoint.items {
        let records: Vec<(Vec<u8>, MemtableRecord)> = frozen
            .entries
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let file_id = alloc_sstable_file_id(&ctx.state)?;
        let path = sstable_path(&ctx.root, frozen.cf_id, 0, file_id);
        match write_sstable_with_cache(
            &path,
            file_id,
            0,
            &records,
            ctx.config.bloom_false_positive_rate,
            capture_cache,
        ) {
            Ok((meta, cached_payload)) => {
                written_paths.push(path);
                flushed.push((frozen.cf_id, frozen.id, frozen.max_seq, meta, cached_payload));
            }
            Err(err) => {
                for created in written_paths {
                    if created.exists() {
                        let _ = fs::remove_file(created);
                    }
                }
                return Err(err);
            }
        }
    }

    let mut flushed_entries = Vec::with_capacity(flushed.len());
    let mut compaction_cf_ids = Vec::with_capacity(flushed.len());
    let mut cache_entries = Vec::with_capacity(flushed.len());
    {
        let _io_guard = ctx
            .manifest_io_lock
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string()))?;
        let mut next_manifest = {
            let guard = ctx
                .state
                .read()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
            guard.manifest.clone()
        };
        let mut removed_paths = Vec::new();
        for (cf_id, frozen_id, max_seq, meta, cached_payload) in flushed {
            let file_id = meta.file_id;
            if let Some(cf) = next_manifest.column_families.get_mut(&cf_id) {
                cf.flushed_seq = cf.flushed_seq.max(max_seq);
                cf.levels.entry(0).or_default().push(meta);
                compaction_cf_ids.push(cf_id);
                if capture_cache {
                    cache_entries.push((cf_id, file_id, cached_payload));
                }
            } else {
                removed_paths.push(sstable_path(&ctx.root, cf_id, 0, file_id));
            }
            flushed_entries.push((cf_id, frozen_id));
        }
        next_manifest.committed_sequence = checkpoint.committed_sequence;
        next_manifest.dropped_cfs.clear();
        save_manifest_atomic(&ctx.root, &next_manifest)?;
        {
            let mut guard = ctx
                .state
                .write()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
            merge_monotonic_manifest(&mut next_manifest, &guard.manifest);
            guard.manifest = next_manifest;
            guard.persisted_committed_sequence = guard
                .persisted_committed_sequence
                .max(checkpoint.committed_sequence);
            for &(cf_id, frozen_id) in &flushed_entries {
                if let Some(queue) = guard.frozen_memtables.get_mut(&cf_id) {
                    if queue.front().is_some_and(|f| f.id == frozen_id) {
                        queue.pop_front();
                    } else {
                        queue.retain(|f| f.id != frozen_id);
                    }
                    if queue.is_empty() {
                        guard.frozen_memtables.remove(&cf_id);
                    }
                }
            }
            if guard
                .pending_checkpoints
                .front()
                .is_some_and(|cp| cp.id == checkpoint.id)
            {
                guard.pending_checkpoints.pop_front();
            } else {
                guard.pending_checkpoints.retain(|cp| cp.id != checkpoint.id);
            }
        }
        for path in removed_paths {
            if path.exists() {
                let _ = fs::remove_file(path);
            }
        }
        let mut removed_any_dir = false;
        for &cf_id in &checkpoint.pending_dropped_cfs {
            ctx.cache.invalidate_cf(cf_id);
            let dir = cf_dir(&ctx.root, cf_id);
            if dir.exists() {
                fs::remove_dir_all(dir)?;
                removed_any_dir = true;
            }
        }
        if removed_any_dir {
            sync_dir(&ctx.root.join(SSTABLE_DIR))?;
        }
    }

    for (cf_id, file_id, cached_payload) in cache_entries {
        populate_cache_from_write(ctx.cache.as_ref(), cf_id, file_id, cached_payload);
    }

    ctx.metrics
        .flushes
        .fetch_add(compaction_cf_ids.len() as u64, Ordering::Relaxed);
    bump_worker_progress(&ctx.control);

    for cf_id in compaction_cf_ids {
        while !is_worker_shutdown(&ctx.control) {
            let manifest_snap = {
                let guard = ctx
                    .state
                    .read()
                    .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
                if !guard.manifest.column_families.contains_key(&cf_id) {
                    break;
                }
                guard.manifest.clone()
            };
            let Some(plan) =
                plan_next_compaction(&ctx.root, cf_id, &manifest_snap, &ctx.config)?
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
                let _io_guard = ctx.manifest_io_lock.lock().map_err(|_| {
                    DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string())
                })?;
                let (persisted_seq, mut next_manifest) = {
                    let guard = ctx.state.read().map_err(|_| {
                        DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string())
                    })?;
                    (guard.persisted_committed_sequence, guard.manifest.clone())
                };
                if !next_manifest.column_families.contains_key(&cf_id) {
                    for meta in &new_outputs {
                        let out_path =
                            sstable_path(&ctx.root, plan.cf_id, plan.target_level, meta.file_id);
                        if out_path.exists() {
                            let _ = fs::remove_file(out_path);
                        }
                    }
                    break;
                }
                apply_compaction_to_manifest(&plan, new_outputs, &mut next_manifest);
                next_manifest.committed_sequence = persisted_seq;
                save_manifest_atomic(&ctx.root, &next_manifest)?;
                {
                    let mut guard = ctx.state.write().map_err(|_| {
                        DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string())
                    })?;
                    merge_monotonic_manifest(&mut next_manifest, &guard.manifest);
                    guard.manifest = next_manifest;
                }
                cleanup_compaction_inputs(&ctx.root, &plan)?;
                invalidate_compaction_inputs(ctx.cache.as_ref(), &plan);
            }
            ctx.metrics.compactions.fetch_add(1, Ordering::Relaxed);
        }
    }

    Ok(())
}

fn step_background_ctx_once(ctx: &BackgroundContext) -> Result<bool, DBError> {
    if ctx.config.external_wal.enabled {
        let checkpoint = {
            let guard = ctx
                .state
                .read()
                .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
            guard.pending_checkpoints.front().cloned()
        };
        if let Some(cp) = checkpoint {
            process_frozen_checkpoint(ctx, &cp)?;
            return Ok(true);
        }
        return Ok(false);
    }
    let frozen = {
        let guard = ctx
            .state
            .read()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))?;
        oldest_frozen_locked(&guard)
    };
    if let Some(frozen) = frozen {
        process_frozen_memtable(ctx, &frozen)?;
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
                ctrl.busy = false;
                ctrl.processed_epoch = ctrl.work_epoch;
                cvar.notify_all();
                return;
            }
            ctrl.busy = true;
            ctrl.work_epoch
        };

        let result = step_background_ctx_once(&ctx);

        match result {
            Ok(did_work) => {
                if did_work {
                    continue;
                }
                let (lock, cvar) = &*ctx.control;
                let Ok(mut ctrl) = lock.lock() else {
                    return;
                };
                if ctrl.shutdown {
                    ctrl.busy = false;
                    ctrl.processed_epoch = ctrl.work_epoch;
                    cvar.notify_all();
                    return;
                }
                if ctrl.work_epoch == seen_epoch {
                    ctrl.processed_epoch = seen_epoch;
                    ctrl.busy = false;
                    cvar.notify_all();
                }
            }
            Err(err) => {
                let (lock, cvar) = &*ctx.control;
                if let Ok(mut ctrl) = lock.lock() {
                    ctrl.last_error = Some(err);
                    ctrl.busy = false;
                    ctrl.processed_epoch = ctrl.work_epoch;
                    ctrl.progress_seq = ctrl.progress_seq.saturating_add(1);
                    cvar.notify_all();
                }
                return;
            }
        }
    }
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

        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(root.join(LOCK_FILE))?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(DBError::StorageError(
                    "CF-LSM storage root is locked by another engine".to_string(),
                ));
            }
            Err(fs::TryLockError::Error(err)) => return Err(DBError::IO(err)),
        }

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
                    let path = sstable_path(&root, cf_id, level, meta.file_id);
                    verify_sstable(&path, meta)?;
                }
            }
        }

        let recovered = wal::recover_segments(&wal_dir, manifest.replay_start_segment)?;
        let mut memtables: BTreeMap<CfId, CfMemtable> = BTreeMap::new();
        for &cf_id in manifest.column_families.keys() {
            memtables.insert(cf_id, CfMemtable::default());
        }

        let mut next_txn_id = 1u64;
        let mut manifest_dirty = manifest_created;
        if recovered.highest_segment > manifest.active_wal_segment {
            manifest.active_wal_segment = recovered.highest_segment;
            manifest_dirty = true;
        }

        for txn in recovered.txns {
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
                        manifest
                            .column_families
                            .entry(cf_id)
                            .or_insert_with(|| CfManifest {
                                cf_id,
                                flushed_seq: 0,
                                levels: BTreeMap::new(),
                            });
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
                    } => {
                        if seq > manifest.committed_sequence {
                            manifest.committed_sequence = seq;
                        }
                        if manifest
                            .dropped_cfs
                            .get(&cf_id)
                            .is_some_and(|&drop_seg| txn.segment_id <= drop_seg)
                        {
                            continue;
                        }
                        let Some(cf) = manifest.column_families.get(&cf_id) else {
                            return Err(DBError::Corrupted(format!(
                                "WAL Put references unknown CF {cf_id}"
                            )));
                        };
                        if seq > cf.flushed_seq {
                            memtables.entry(cf_id).or_default().apply(
                                key.clone(),
                                MemtableRecord {
                                    record_type: RecordType::Put,
                                    lsn: seq,
                                    key,
                                    value,
                                },
                                txn.segment_id,
                            );
                        }
                    }
                    WalOp::Delete { cf_id, seq, key } => {
                        if seq > manifest.committed_sequence {
                            manifest.committed_sequence = seq;
                        }
                        if manifest
                            .dropped_cfs
                            .get(&cf_id)
                            .is_some_and(|&drop_seg| txn.segment_id <= drop_seg)
                        {
                            continue;
                        }
                        let Some(cf) = manifest.column_families.get(&cf_id) else {
                            return Err(DBError::Corrupted(format!(
                                "WAL Delete references unknown CF {cf_id}"
                            )));
                        };
                        if seq > cf.flushed_seq {
                            memtables.entry(cf_id).or_default().apply(
                                key.clone(),
                                MemtableRecord {
                                    record_type: RecordType::Delete,
                                    lsn: seq,
                                    key,
                                    value: Vec::new(),
                                },
                                txn.segment_id,
                            );
                        }
                    }
                }
            }
        }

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
            if is_manual {
                (Some(control), Some(ctx), None)
            } else {
                let worker_ctx = Arc::clone(&ctx);
                let handle = thread::Builder::new()
                    .name("cf-lsm-bg".to_string())
                    .spawn(move || run_background_worker(worker_ctx))
                    .map_err(DBError::IO)?;
                (Some(control), Some(ctx), Some(handle))
            }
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
            Ok(true) => {
                let (lock, cvar) = &*ctx.control;
                let mut ctrl = lock.lock().map_err(|_| {
                    DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string())
                })?;
                ctrl.progress_seq = ctrl.progress_seq.saturating_add(1);
                cvar.notify_all();
                Ok(true)
            }
            Ok(false) => {
                let (lock, cvar) = &*ctx.control;
                let mut ctrl = lock.lock().map_err(|_| {
                    DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string())
                })?;
                ctrl.processed_epoch = ctrl.work_epoch;
                ctrl.busy = false;
                cvar.notify_all();
                Ok(false)
            }
            Err(err) => {
                let (lock, cvar) = &*ctx.control;
                if let Ok(mut ctrl) = lock.lock() {
                    ctrl.last_error = Some(clone_db_error(&err));
                    ctrl.busy = false;
                    ctrl.processed_epoch = ctrl.work_epoch;
                    ctrl.progress_seq = ctrl.progress_seq.saturating_add(1);
                    cvar.notify_all();
                }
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
        let mut ctrl = lock
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string()))?;
        let target_epoch = ctrl.work_epoch;
        while !ctrl.shutdown && ctrl.last_error.is_none() && (ctrl.busy || ctrl.processed_epoch < target_epoch) {
            ctrl = cvar
                .wait(ctrl)
                .map_err(|_| DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string()))?;
        }
        if let Some(err) = &ctrl.last_error {
            return Err(clone_db_error(err));
        }
        Ok(())
    }

    fn check_background_error(&self) -> Result<(), DBError> {
        let Some(control) = &self.bg_control else {
            return Ok(());
        };
        let ctrl = control
            .0
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string()))?;
        if let Some(err) = &ctrl.last_error {
            return Err(clone_db_error(err));
        }
        Ok(())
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
                let pressured = {
                    let guard = self.read_state()?;
                    is_pressured(&guard)
                };
                if !pressured {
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
                let ctrl = control.0.lock().map_err(|_| {
                    DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string())
                })?;
                if let Some(err) = &ctrl.last_error {
                    return Err(clone_db_error(err));
                }
                if ctrl.shutdown {
                    return Ok(());
                }
                ctrl.progress_seq
            };
            let pressured = {
                let guard = self.read_state()?;
                is_pressured(&guard)
            };
            if !pressured {
                return Ok(());
            }
            let (lock, cvar) = &**control;
            let mut ctrl = lock.lock().map_err(|_| {
                DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string())
            })?;
            while ctrl.progress_seq == observed && !ctrl.shutdown && ctrl.last_error.is_none() {
                ctrl = cvar.wait(ctrl).map_err(|_| {
                    DBError::MutexPoisoned("CF-LSM worker control poisoned".to_string())
                })?;
            }
            if let Some(err) = &ctrl.last_error {
                return Err(clone_db_error(err));
            }
            if ctrl.shutdown {
                return Ok(());
            }
        }
    }

    fn read_state(&self) -> Result<RwLockReadGuard<'_, LsmState>, DBError> {
        self.state
            .read()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))
    }

    fn write_state(&self) -> Result<RwLockWriteGuard<'_, LsmState>, DBError> {
        self.state
            .write()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM state lock poisoned".to_string()))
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

        let mut ops = Vec::new();
        for &cf_id in &txn.created_cfs {
            ops.push(WalOp::CreateCf { cf_id });
        }

        let mut next_seq = base_seq;
        let mut assigned_writes = Vec::new();
        for (cf_id, entries) in txn.writes {
            for (key, value) in entries {
                next_seq = next_seq
                    .checked_add(1)
                    .ok_or_else(|| DBError::StorageError("sequence overflow".to_string()))?;
                match value {
                    Some(v) => {
                        ops.push(WalOp::Put {
                            cf_id,
                            seq: next_seq,
                            key: key.clone(),
                            value: v.clone(),
                        });
                        assigned_writes.push((cf_id, next_seq, key, Some(v)));
                    }
                    None => {
                        ops.push(WalOp::Delete {
                            cf_id,
                            seq: next_seq,
                            key: key.clone(),
                        });
                        assigned_writes.push((cf_id, next_seq, key, None));
                    }
                }
            }
        }

        for &cf_id in &txn.dropped_cfs {
            ops.push(WalOp::DropCf { cf_id });
        }

        if self.config.external_wal.enabled {
            let mut guard = self.write_state()?;
            guard.manifest.committed_sequence = guard.manifest.committed_sequence.max(next_seq);
            for &cf_id in &txn.created_cfs {
                guard
                    .manifest
                    .column_families
                    .entry(cf_id)
                    .or_insert_with(|| CfManifest {
                        cf_id,
                        flushed_seq: 0,
                        levels: BTreeMap::new(),
                    });
                guard.memtables.entry(cf_id).or_default();
            }
            for (cf_id, seq, key, value) in assigned_writes {
                let record = match value {
                    Some(v) => MemtableRecord {
                        record_type: RecordType::Put,
                        lsn: seq,
                        key: key.clone(),
                        value: v,
                    },
                    None => MemtableRecord {
                        record_type: RecordType::Delete,
                        lsn: seq,
                        key: key.clone(),
                        value: Vec::new(),
                    },
                };
                guard
                    .memtables
                    .entry(cf_id)
                    .or_default()
                    .apply(key, record, active_seg);
            }
            for &cf_id in &txn.dropped_cfs {
                guard.manifest.column_families.remove(&cf_id);
                guard.memtables.remove(&cf_id);
                guard.frozen_memtables.remove(&cf_id);
                guard
                    .manifest
                    .dropped_cfs
                    .entry(cf_id)
                    .and_modify(|seg| *seg = (*seg).max(active_seg))
                    .or_insert(active_seg);
                guard.pending_dropped_cfs.insert(cf_id);
            }
            drop(guard);
            for &cf_id in &txn.dropped_cfs {
                self.cache.invalidate_cf(cf_id);
            }
            self.next_txn_id = self.next_txn_id.saturating_add(1);
            return Ok(());
        }

        let txn_id = self.next_txn_id;
        let new_wal_offset = if self.config.wal_preallocate.enabled {
            let need_open = self
                .active_wal
                .as_ref()
                .is_none_or(|wal_file| wal_file.segment_id() != active_seg);
            if need_open {
                let opened = ActiveWalFile::open_preallocated(
                    &self.wal_dir,
                    active_seg,
                    self.active_wal_offset,
                    self.config.wal_segment_size,
                )?;
                self.active_wal = Some(opened);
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
        let mut touched_cfs = BTreeSet::new();
        if ddl_changed {
            let _io_guard = self.manifest_io_lock.lock().map_err(|_| {
                DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string())
            })?;
            let manifest_snapshot = {
                let mut guard = self.write_state()?;
                guard.manifest.committed_sequence =
                    guard.manifest.committed_sequence.max(next_seq);
                for &cf_id in &txn.created_cfs {
                    guard
                        .manifest
                        .column_families
                        .entry(cf_id)
                        .or_insert_with(|| CfManifest {
                            cf_id,
                            flushed_seq: 0,
                            levels: BTreeMap::new(),
                        });
                    guard.memtables.entry(cf_id).or_default();
                }
                for (cf_id, seq, key, value) in assigned_writes {
                    let record = match value {
                        Some(v) => MemtableRecord {
                            record_type: RecordType::Put,
                            lsn: seq,
                            key: key.clone(),
                            value: v,
                        },
                        None => MemtableRecord {
                            record_type: RecordType::Delete,
                            lsn: seq,
                            key: key.clone(),
                            value: Vec::new(),
                        },
                    };
                    guard
                        .memtables
                        .entry(cf_id)
                        .or_default()
                        .apply(key, record, active_seg);
                    touched_cfs.insert(cf_id);
                }
                for &cf_id in &txn.dropped_cfs {
                    guard.manifest.column_families.remove(&cf_id);
                    guard.memtables.remove(&cf_id);
                    guard.frozen_memtables.remove(&cf_id);
                    guard
                        .manifest
                        .dropped_cfs
                        .entry(cf_id)
                        .and_modify(|seg| *seg = (*seg).max(active_seg))
                        .or_insert(active_seg);
                }
                guard.manifest.clone()
            };
            save_manifest_atomic(&self.root, &manifest_snapshot)?;
            for cf_id in &txn.dropped_cfs {
                self.cache.invalidate_cf(*cf_id);
                let dir = cf_dir(&self.root, *cf_id);
                if dir.exists() {
                    fs::remove_dir_all(dir)?;
                }
            }
            if !txn.dropped_cfs.is_empty() {
                sync_dir(&self.root.join(SSTABLE_DIR))?;
            }
        } else {
            let mut guard = self.write_state()?;
            guard.manifest.committed_sequence = guard.manifest.committed_sequence.max(next_seq);
            for (cf_id, seq, key, value) in assigned_writes {
                let record = match value {
                    Some(v) => MemtableRecord {
                        record_type: RecordType::Put,
                        lsn: seq,
                        key: key.clone(),
                        value: v,
                    },
                    None => MemtableRecord {
                        record_type: RecordType::Delete,
                        lsn: seq,
                        key: key.clone(),
                        value: Vec::new(),
                    },
                };
                guard
                    .memtables
                    .entry(cf_id)
                    .or_default()
                    .apply(key, record, active_seg);
                touched_cfs.insert(cf_id);
            }
        }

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
                let should_flush = {
                    let guard = self.read_state()?;
                    guard
                        .memtables
                        .get(&cf_id)
                        .is_some_and(|mem| mem.bytes >= self.config.memtable_size_threshold)
                };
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
                    let next_seg = guard
                        .manifest
                        .active_wal_segment
                        .checked_add(1)
                        .ok_or_else(|| {
                            DBError::StorageError("WAL segment id overflow".to_string())
                        })?;
                    guard.manifest.active_wal_segment = next_seg;
                    let retained = next_seg
                        .saturating_sub(guard.manifest.replay_start_segment)
                        .saturating_add(1);
                    if retained > max_retained {
                        let target_floor = next_seg + 1 - max_retained;
                        let cfs_to_freeze: Vec<CfId> = guard
                            .memtables
                            .iter()
                            .filter_map(|(&cf_id, mem)| {
                                mem.min_wal_segment
                                    .filter(|&seg| seg < target_floor)
                                    .map(|_| cf_id)
                            })
                            .collect();
                        for cf_id in cfs_to_freeze {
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
        let guard = self.read_state()?;
        let mut total = 0usize;
        for mem in guard.memtables.values() {
            total = total.saturating_add(mem.bytes);
        }
        Ok(total)
    }

    pub fn pending_checkpoint_count(&self) -> Result<usize, DBError> {
        let guard = self.read_state()?;
        Ok(guard.pending_checkpoints.len())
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
            if let Some((key, value)) = catalog_meta {
                let next_seq = guard
                    .manifest
                    .committed_sequence
                    .checked_add(1)
                    .ok_or_else(|| DBError::StorageError("sequence overflow".to_string()))?;
                guard.manifest.committed_sequence = next_seq;
                let active_seg = guard.manifest.active_wal_segment;
                let record = MemtableRecord {
                    record_type: RecordType::Put,
                    lsn: next_seq,
                    key: key.to_vec(),
                    value: value.to_vec(),
                };
                guard
                    .memtables
                    .entry(CATALOG_CF_ID)
                    .or_default()
                    .apply(key.to_vec(), record, active_seg);
            }
            let cf_ids: Vec<CfId> = guard
                .memtables
                .iter()
                .filter(|(_, mem)| !mem.entries.is_empty())
                .map(|(&cf_id, _)| cf_id)
                .collect();
            let mut items = Vec::with_capacity(cf_ids.len());
            for cf_id in cf_ids {
                if let Some(frozen) = freeze_memtable_returning_locked(&mut guard, cf_id) {
                    items.push(frozen);
                }
            }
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
        let mut total = 0usize;
        for mem in guard.memtables.values() {
            total = total.saturating_add(mem.bytes);
        }
        for queue in guard.frozen_memtables.values() {
            for frozen in queue {
                for (key, record) in &frozen.entries {
                    total = total.saturating_add(key.len().saturating_add(record.value.len()));
                }
            }
        }
        Ok(total)
    }

    pub fn checkpoint_all_cfs(&mut self, catalog_meta: Option<(&[u8], &[u8])>) -> Result<(), DBError> {
        self.wait_for_background_maintenance()?;
        self.check_background_error()?;
        let _io_guard = self
            .manifest_io_lock
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string()))?;

        let (snapshots, pending_dropped) = {
            let mut guard = self.write_state()?;
            if let Some((key, value)) = catalog_meta {
                let next_seq = guard
                    .manifest
                    .committed_sequence
                    .checked_add(1)
                    .ok_or_else(|| DBError::StorageError("sequence overflow".to_string()))?;
                guard.manifest.committed_sequence = next_seq;
                let active_seg = guard.manifest.active_wal_segment;
                let record = MemtableRecord {
                    record_type: RecordType::Put,
                    lsn: next_seq,
                    key: key.to_vec(),
                    value: value.to_vec(),
                };
                guard
                    .memtables
                    .entry(CATALOG_CF_ID)
                    .or_default()
                    .apply(key.to_vec(), record, active_seg);
            }
            let mut snapshots = Vec::new();
            let cf_ids: Vec<CfId> = guard
                .memtables
                .iter()
                .filter(|(_, mem)| !mem.entries.is_empty())
                .map(|(&cf_id, _)| cf_id)
                .collect();
            for cf_id in cf_ids {
                let Some(mem) = guard.memtables.get(&cf_id) else {
                    continue;
                };
                let records: Vec<(Vec<u8>, MemtableRecord)> = mem
                    .entries
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let max_seq = records.iter().map(|(_, r)| r.lsn).max().unwrap_or(0);
                let file_id = guard.manifest.next_sstable_file_id;
                guard.manifest.next_sstable_file_id = guard
                    .manifest
                    .next_sstable_file_id
                    .checked_add(1)
                    .ok_or_else(|| DBError::StorageError("SSTable file_id overflow".to_string()))?;
                snapshots.push((cf_id, records, max_seq, file_id));
            }
            let pending_dropped: Vec<CfId> =
                guard.pending_dropped_cfs.iter().copied().collect();
            (snapshots, pending_dropped)
        };

        let capture_cache = self.config.block_cache.enabled && self.config.block_cache.write_through;
        let mut written_paths = Vec::with_capacity(snapshots.len());
        let mut flushed = Vec::with_capacity(snapshots.len());
        for (cf_id, records, max_seq, file_id) in snapshots {
            let path = sstable_path(&self.root, cf_id, 0, file_id);
            match write_sstable_with_cache(
                &path,
                file_id,
                0,
                &records,
                self.config.bloom_false_positive_rate,
                capture_cache,
            ) {
                Ok((meta, cached_payload)) => {
                    written_paths.push(path);
                    flushed.push((cf_id, max_seq, meta, cached_payload));
                }
                Err(err) => {
                    for created in written_paths {
                        if created.exists() {
                            let _ = fs::remove_file(created);
                        }
                    }
                    return Err(err);
                }
            }
        }

        let flushed_cf_ids: Vec<CfId> = flushed.iter().map(|(cf_id, _, _, _)| *cf_id).collect();
        let mut cache_entries = Vec::with_capacity(flushed.len());
        let replay_start_segment = {
            let mut guard = self.write_state()?;
            let mut next_manifest = guard.manifest.clone();
            for (cf_id, max_seq, meta, cached_payload) in flushed {
                let file_id = meta.file_id;
                if let Some(cf) = next_manifest.column_families.get_mut(&cf_id) {
                    cf.flushed_seq = cf.flushed_seq.max(max_seq);
                    cf.levels.entry(0).or_default().push(meta);
                    if capture_cache {
                        cache_entries.push((cf_id, file_id, cached_payload));
                    }
                }
            }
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
            replay_start
        };

        for (cf_id, file_id, cached_payload) in cache_entries {
            populate_cache_from_write(self.cache.as_ref(), cf_id, file_id, cached_payload);
        }

        let mut removed_any_dir = false;
        for cf_id in pending_dropped {
            self.cache.invalidate_cf(cf_id);
            let dir = cf_dir(&self.root, cf_id);
            if dir.exists() {
                fs::remove_dir_all(dir)?;
                removed_any_dir = true;
            }
        }
        if removed_any_dir {
            sync_dir(&self.root.join(SSTABLE_DIR))?;
        }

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
            let froze = {
                let mut guard = self.write_state()?;
                freeze_memtable_locked(&mut guard, cf_id)
            };
            if froze {
                self.signal_background_worker();
            }
            return self.wait_for_background_maintenance();
        }
        if self.config.external_wal.enabled && self.bg_control.is_some() {
            self.wait_for_background_maintenance()?;
        }
        let _io_guard = self
            .manifest_io_lock
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string()))?;
        self.flush_cf_inline_locked(cf_id)
    }

    fn flush_cf_inline_locked(&self, cf_id: CfId) -> Result<(), DBError> {
        let (records, file_id) = {
            let mut guard = self.write_state()?;
            let records: Vec<(Vec<u8>, MemtableRecord)> = match guard.memtables.get(&cf_id) {
                Some(mem) if !mem.entries.is_empty() => mem
                    .entries
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                _ => return Ok(()),
            };
            let file_id = guard.manifest.next_sstable_file_id;
            guard.manifest.next_sstable_file_id = guard
                .manifest
                .next_sstable_file_id
                .checked_add(1)
                .ok_or_else(|| DBError::StorageError("SSTable file_id overflow".to_string()))?;
            (records, file_id)
        };
        let max_seq = records.iter().map(|(_, r)| r.lsn).max().unwrap_or(0);
        let path = sstable_path(&self.root, cf_id, 0, file_id);
        let capture_cache = self.config.block_cache.enabled && self.config.block_cache.write_through;
        let (meta, cached_payload) = write_sstable_with_cache(
            &path,
            file_id,
            0,
            &records,
            self.config.bloom_false_positive_rate,
            capture_cache,
        )?;
        let mut guard = self.write_state()?;
        let cf = guard
            .manifest
            .column_families
            .get_mut(&cf_id)
            .ok_or_else(|| DBError::Corrupted(format!("missing CF {cf_id} on flush")))?;
        cf.flushed_seq = cf.flushed_seq.max(max_seq);
        cf.levels.entry(0).or_default().push(meta);
        save_manifest_atomic(&self.root, &guard.manifest)?;
        if let Some(mem) = guard.memtables.get_mut(&cf_id) {
            mem.clear();
        }
        if capture_cache {
            populate_cache_from_write(self.cache.as_ref(), cf_id, file_id, cached_payload);
        }
        compact_cf_if_needed_with_cache(
            &self.root,
            cf_id,
            &mut guard.manifest,
            &self.config,
            self.cache.as_ref(),
        )
    }

    fn rotate_wal_and_reclaim(&mut self) -> Result<(), DBError> {
        let _io_guard = self
            .manifest_io_lock
            .lock()
            .map_err(|_| DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string()))?;
        let cfs_to_flush = {
            let mut guard = self.write_state()?;
            let next_seg = guard
                .manifest
                .active_wal_segment
                .checked_add(1)
                .ok_or_else(|| DBError::StorageError("WAL segment id overflow".to_string()))?;
            guard.manifest.active_wal_segment = next_seg;
            let retained = next_seg.saturating_sub(guard.manifest.replay_start_segment) + 1;
            if retained > self.config.max_retained_wal_segments as u64 {
                let target_floor = next_seg + 1 - self.config.max_retained_wal_segments as u64;
                let cfs: Vec<CfId> = guard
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
            }
        };

        if let Some((target_floor, cfs)) = cfs_to_flush {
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
            let cf_name = cf_entry.file_name();
            let Some(cf_name_str) = cf_name.to_str() else {
                continue;
            };
            let Some(cf_id) = parse_cf_dir_id(cf_name_str) else {
                continue;
            };
            if !guard.manifest.column_families.contains_key(&cf_id) {
                fs::remove_dir_all(cf_entry.path())?;
                removed_any_cf = true;
                continue;
            }
            let cf = &guard.manifest.column_families[&cf_id];
            for level_entry in fs::read_dir(cf_entry.path())? {
                let level_entry = level_entry?;
                let level_name = level_entry.file_name();
                let Some(level_name_str) = level_name.to_str() else {
                    continue;
                };
                let Some(level) = parse_level_dir_id(level_name_str) else {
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
                    let fname = file_entry.file_name();
                    let Some(fname_str) = fname.to_str() else {
                        continue;
                    };
                    if let Some(file_id) = parse_sstable_file_id(fname_str)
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
            if let Some(cf_writes) = t.writes.get(&cf_id)
                && let Some(staged) = cf_writes.get(key)
            {
                return Ok(staged.clone());
            }
            if t.created_cfs.contains(&cf_id) && !guard.manifest.column_families.contains_key(&cf_id)
            {
                return Ok(None);
            }
        }

        if let Some(mem) = guard.memtables.get(&cf_id)
            && let Some(record) = mem.entries.get(key)
        {
            return Ok(match record.record_type {
                RecordType::Put => Some(record.value.clone()),
                RecordType::Delete => None,
            });
        }

        if let Some(frozen_queue) = guard.frozen_memtables.get(&cf_id) {
            for frozen in frozen_queue.iter().rev() {
                if let Some(record) = frozen.entries.get(key) {
                    return Ok(match record.record_type {
                        RecordType::Put => Some(record.value.clone()),
                        RecordType::Delete => None,
                    });
                }
            }
        }

        let Some(cf) = guard.manifest.column_families.get(&cf_id) else {
            return Err(DBError::NotFound);
        };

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
        Ok(match best {
            Some(record) if record.record_type == RecordType::Put => Some(record.value),
            _ => None,
        })
    }

    pub fn scan_range(
        &self,
        txn: Option<&CfLsmTxn>,
        cf_id: CfId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        let guard = self.read_state()?;
        self.scan_range_locked(&guard, txn, cf_id, start, end)
    }

    pub fn scan_range_limit(
        &self,
        txn: Option<&CfLsmTxn>,
        cf_id: CfId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        let Some(max_rows) = limit else {
            return self.scan_range(txn, cf_id, start, end);
        };
        if max_rows == 0 {
            return Ok(Vec::new());
        }

        let guard = self.read_state()?;
        let mut created_in_txn = false;
        if let Some(t) = txn {
            if t.dropped_cfs.contains(&cf_id) {
                return Err(DBError::NotFound);
            }
            created_in_txn = t.created_cfs.contains(&cf_id)
                && !guard.manifest.column_families.contains_key(&cf_id);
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
                    Self::Memtable(iter) => Ok(iter.next().map(|(k, r)| {
                        let val = (r.record_type == RecordType::Put).then(|| r.value.clone());
                        (k.clone(), 0, r.lsn, val)
                    })),
                    Self::Sstable(iter) => Ok(iter.next_entry()?.map(|(k, r)| {
                        let val = (r.record_type == RecordType::Put).then_some(r.value);
                        (k, 0, r.lsn, val)
                    })),
                }
            }
        }

        let mut sources: Vec<RangeSource<'_>> = Vec::new();
        if let Some(t) = txn
            && let Some(cf_writes) = t.writes.get(&cf_id)
        {
            sources.push(RangeSource::TxnWrites(cf_writes.range::<[u8], _>((start, end))));
        }

        if !created_in_txn {
            let Some(cf) = guard.manifest.column_families.get(&cf_id) else {
                return Err(DBError::NotFound);
            };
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
        let mut heap: BinaryHeap<Reverse<(Vec<u8>, Reverse<u8>, Reverse<u64>, usize)>> =
            BinaryHeap::new();

        for (idx, source) in sources.iter_mut().enumerate() {
            if let Some((key, priority, lsn, value)) = source.next_item()? {
                pending[idx] = Some(value);
                heap.push(Reverse((key, Reverse(priority), Reverse(lsn), idx)));
            }
        }

        let mut out = Vec::with_capacity(max_rows.min(1024));
        while let Some(Reverse((key, _, _, first_idx))) = heap.pop() {
            let winner = pending[first_idx].take().flatten();
            if let Some((next_key, next_prio, next_lsn, next_val)) = sources[first_idx].next_item()? {
                pending[first_idx] = Some(next_val);
                heap.push(Reverse((next_key, Reverse(next_prio), Reverse(next_lsn), first_idx)));
            }
            while let Some(Reverse((peek_key, _, _, _))) = heap.peek() {
                if peek_key != &key {
                    break;
                }
                if let Some(Reverse((_, _, _, dup_idx))) = heap.pop() {
                    pending[dup_idx] = None;
                    if let Some((next_key, next_prio, next_lsn, next_val)) =
                        sources[dup_idx].next_item()?
                    {
                        pending[dup_idx] = Some(next_val);
                        heap.push(Reverse((
                            next_key,
                            Reverse(next_prio),
                            Reverse(next_lsn),
                            dup_idx,
                        )));
                    }
                }
            }
            if let Some(val) = winner {
                out.push((key, val));
                if out.len() == max_rows {
                    break;
                }
            }
        }

        Ok(out)
    }

    fn scan_range_locked(
        &self,
        guard: &LsmState,
        txn: Option<&CfLsmTxn>,
        cf_id: CfId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        let mut created_in_txn = false;
        if let Some(t) = txn {
            if t.dropped_cfs.contains(&cf_id) {
                return Err(DBError::NotFound);
            }
            created_in_txn = t.created_cfs.contains(&cf_id)
                && !guard.manifest.column_families.contains_key(&cf_id);
        }

        let mut merged: BTreeMap<Vec<u8>, MemtableRecord> = BTreeMap::new();
        if !created_in_txn {
            let Some(cf) = guard.manifest.column_families.get(&cf_id) else {
                return Err(DBError::NotFound);
            };
            for (&level, files) in &cf.levels {
                for meta in files {
                    let path = sstable_path(&self.root, cf_id, level, meta.file_id);
                    for (key, record) in
                        scan_sstable_cached(&path, cf_id, meta, start, end, self.cache.as_ref())?
                    {
                        if merged.get(&key).is_none_or(|cur| record.lsn >= cur.lsn) {
                            merged.insert(key, record);
                        }
                    }
                }
            }
            if let Some(frozen_queue) = guard.frozen_memtables.get(&cf_id) {
                for frozen in frozen_queue {
                    for (key, record) in &frozen.entries {
                        if key_in_bounds(key, start, end)
                            && merged.get(key).is_none_or(|cur| record.lsn >= cur.lsn)
                        {
                            merged.insert(key.clone(), record.clone());
                        }
                    }
                }
            }
            if let Some(mem) = guard.memtables.get(&cf_id) {
                for (key, record) in &mem.entries {
                    if key_in_bounds(key, start, end)
                        && merged.get(key).is_none_or(|cur| record.lsn >= cur.lsn)
                    {
                        merged.insert(key.clone(), record.clone());
                    }
                }
            }
        }

        let mut live: BTreeMap<Vec<u8>, Vec<u8>> = merged
            .into_iter()
            .filter_map(|(k, r)| (r.record_type == RecordType::Put).then_some((k, r.value)))
            .collect();

        if let Some(t) = txn
            && let Some(cf_writes) = t.writes.get(&cf_id)
        {
            for (key, value) in cf_writes {
                if key_in_bounds(key, start, end) {
                    match value {
                        Some(v) => {
                            live.insert(key.clone(), v.clone());
                        }
                        None => {
                            live.remove(key);
                        }
                    }
                }
            }
        }

        Ok(live.into_iter().collect())
    }

    pub fn export_full_snapshot(&self) -> Result<CfLsmSnapshot, DBError> {
        self.wait_for_background_maintenance()?;
        let guard = self.read_state()?;
        let mut cfs = BTreeMap::new();
        for &cf_id in guard.manifest.column_families.keys() {
            let entries =
                self.scan_range_locked(&guard, None, cf_id, Bound::Unbounded, Bound::Unbounded)?;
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
                let mut froze_any = false;
                for cf_id in cf_ids {
                    if freeze_memtable_locked(&mut guard, cf_id) {
                        froze_any = true;
                    }
                }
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
            let _io_guard = self.manifest_io_lock.lock().map_err(|_| {
                DBError::MutexPoisoned("CF-LSM manifest I/O lock poisoned".to_string())
            })?;
            let dirty_cfs: Vec<CfId> = {
                let guard = self.read_state()?;
                guard
                    .memtables
                    .iter()
                    .filter(|(_, mem)| !mem.entries.is_empty())
                    .map(|(&cf_id, _)| cf_id)
                    .collect()
            };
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
                    .ok_or_else(|| {
                        DBError::StorageError("WAL segment id overflow".to_string())
                    })?;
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
        let mut stale: Vec<CfId> = {
            let guard = self.read_state()?;
            guard
                .manifest
                .column_families
                .keys()
                .copied()
                .filter(|id| *id != CATALOG_CF_ID && !live_cf_ids.contains(id))
                .collect()
        };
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
            let mut removed_dir = false;
            for entry in fs::read_dir(&sstable_root)? {
                let entry = entry?;
                let name = entry.file_name();
                if let Some(cf_id) = name.to_str().and_then(parse_cf_dir_id)
                    && cf_id != CATALOG_CF_ID
                    && !live_cf_ids.contains(&cf_id)
                {
                    self.cache.invalidate_cf(cf_id);
                    fs::remove_dir_all(entry.path())?;
                    removed += 1;
                    removed_dir = true;
                }
            }
            if removed_dir {
                sync_dir(&sstable_root)?;
            }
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
                    let path = sstable_path(&self.root, cf_id, level, meta.file_id);
                    verify_sstable(&path, meta)?;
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
                let cf_name = cf_entry.file_name();
                let Some(cf_id) = cf_name.to_str().and_then(parse_cf_dir_id) else {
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
                    let level_name = level_entry.file_name();
                    let Some(level) = level_name.to_str().and_then(parse_level_dir_id) else {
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
                        let fname = file_entry.file_name();
                        let Some(file_id) = fname.to_str().and_then(parse_sstable_file_id) else {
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
        let wal_segment_count = wal::list_wal_segments(&self.wal_dir)?.len();

        Ok(CfLsmStats {
            cf_stats,
            wal_segment_count,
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

    #[test]
    fn multi_cf_flush_compaction_tombstone_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = tight_config();
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();

        let mut txn = store.begin_txn();
        txn.create_cf(1);
        txn.create_cf(2);
        txn.put(1, b"a".to_vec(), vec![1; 40]);
        txn.put(1, b"b".to_vec(), vec![2; 40]);
        txn.put(2, b"".to_vec(), vec![]);
        txn.put(2, b"big".to_vec(), vec![7; 5000]);
        store.commit(txn).unwrap();

        for i in 0..8u8 {
            let mut txn = store.begin_txn();
            txn.put(1, vec![b'k', i], vec![i; 48]);
            store.commit(txn).unwrap();
        }

        let mut txn = store.begin_txn();
        txn.delete(1, b"a".to_vec());
        txn.put(1, b"c".to_vec(), vec![3; 80]);
        store.commit(txn).unwrap();

        assert_eq!(store.get(None, 1, b"a").unwrap(), None);
        assert_eq!(store.get(None, 1, b"b").unwrap(), Some(vec![2; 40]));
        assert_eq!(store.get(None, 2, b"").unwrap(), Some(vec![]));
        assert_eq!(store.get(None, 2, b"big").unwrap(), Some(vec![7; 5000]));

        let stats = store.verify_all().unwrap();
        assert!(stats.cf_stats[&1].sstable_count > 0);
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.get(None, 1, b"a").unwrap(), None);
        assert_eq!(reopened.get(None, 1, b"b").unwrap(), Some(vec![2; 40]));
        assert_eq!(reopened.get(None, 2, b"").unwrap(), Some(vec![]));
        assert_eq!(reopened.get(None, 2, b"big").unwrap(), Some(vec![7; 5000]));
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
        let mut txn = store.begin_txn();
        txn.create_cf(1);
        txn.create_cf(2);
        txn.put(1, b"cold".to_vec(), b"value".to_vec());
        txn.put(2, b"drop-me".to_vec(), vec![9; 128]);
        store.commit(txn).unwrap();

        for i in 0..6u8 {
            let mut txn = store.begin_txn();
            txn.put(2, vec![i], vec![i; 180]);
            store.commit(txn).unwrap();
        }
        assert!(store.wal_segment_count().unwrap() <= 2);

        let mut drop_txn = store.begin_txn();
        drop_txn.drop_cf(2);
        store.commit(drop_txn).unwrap();
        assert!(!cf_dir(dir.path(), 2).exists());
        assert_eq!(store.list_cf_ids(), vec![1]);
        let _ = store.verify_all().unwrap();
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.get(None, 1, b"cold").unwrap(), Some(b"value".to_vec()));
        assert!(!cf_dir(dir.path(), 2).exists());
        assert_eq!(reopened.list_cf_ids(), vec![1]);
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn mid_wal_corruption_before_commit_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir).unwrap();
        let t1 = wal::encode_transaction(
            1,
            &[WalOp::Put {
                cf_id: 0,
                seq: 1,
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            }],
        )
        .unwrap();
        let t2 = wal::encode_transaction(
            2,
            &[WalOp::Put {
                cf_id: 0,
                seq: 2,
                key: b"b".to_vec(),
                value: b"2".to_vec(),
            }],
        )
        .unwrap();
        let mut combined = Vec::new();
        combined.extend_from_slice(&t1);
        combined.extend_from_slice(&t2);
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
        let t1 = wal::encode_transaction(
            1,
            &[WalOp::Put {
                cf_id: 0,
                seq: 1,
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            }],
        )
        .unwrap();
        let t2 = wal::encode_transaction(
            2,
            &[WalOp::Put {
                cf_id: 0,
                seq: 2,
                key: b"b".to_vec(),
                value: b"2".to_vec(),
            }],
        )
        .unwrap();
        let mut combined = Vec::new();
        combined.extend_from_slice(&t1);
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

        let mut txn = store.begin_txn();
        txn.create_cf(1);
        txn.create_cf(2);
        txn.put(CATALOG_CF_ID, b"meta".to_vec(), b"v1".to_vec());
        txn.put(1, b"k1".to_vec(), b"alpha".to_vec());
        txn.put(2, b"k2".to_vec(), b"beta".to_vec());
        store.commit(txn).unwrap();

        let snap = store.export_full_snapshot().unwrap();
        assert_eq!(snap.cfs.len(), 3);
        assert_eq!(snap.cfs[&1], vec![(b"k1".to_vec(), b"alpha".to_vec())]);
        assert_eq!(snap.cfs[&2], vec![(b"k2".to_vec(), b"beta".to_vec())]);

        let mut mutate = store.begin_txn();
        mutate.drop_cf(2);
        mutate.create_cf(3);
        mutate.put(CATALOG_CF_ID, b"meta".to_vec(), b"v2".to_vec());
        mutate.put(CATALOG_CF_ID, b"extra".to_vec(), b"drop-me".to_vec());
        mutate.put(1, b"k1".to_vec(), b"mutated".to_vec());
        mutate.put(1, b"k3".to_vec(), b"extra".to_vec());
        mutate.put(3, b"k9".to_vec(), b"temp".to_vec());
        store.commit(mutate).unwrap();

        store.replace_all_from_snapshot(&snap).unwrap();
        assert_eq!(store.list_cf_ids(), vec![1, 2]);
        assert_eq!(
            store.get(None, CATALOG_CF_ID, b"meta").unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(store.get(None, CATALOG_CF_ID, b"extra").unwrap(), None);
        assert_eq!(store.get(None, 1, b"k1").unwrap(), Some(b"alpha".to_vec()));
        assert_eq!(store.get(None, 1, b"k3").unwrap(), None);
        assert_eq!(store.get(None, 2, b"k2").unwrap(), Some(b"beta".to_vec()));
        let _ = store.verify_all().unwrap();
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.list_cf_ids(), vec![1, 2]);
        assert_eq!(
            reopened.get(None, CATALOG_CF_ID, b"meta").unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(reopened.get(None, CATALOG_CF_ID, b"extra").unwrap(), None);
        assert_eq!(
            reopened.get(None, 1, b"k1").unwrap(),
            Some(b"alpha".to_vec())
        );
        assert_eq!(reopened.get(None, 1, b"k3").unwrap(), None);
        assert_eq!(
            reopened.get(None, 2, b"k2").unwrap(),
            Some(b"beta".to_vec())
        );
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn external_wal_default_is_disabled() {
        assert!(!crate::storage::cf_lsm::ExternalWalConfig::default().enabled);
        assert!(!CfLsmConfig::default().external_wal.enabled);
        assert!(crate::storage::cf_lsm::ExternalWalConfig::enabled().enabled);
    }

    #[test]
    fn external_wal_skips_local_wal_and_checkpoints_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 32,
            external_wal: crate::storage::cf_lsm::ExternalWalConfig::enabled(),
            ..tight_config()
        };

        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        let mut init_txn = store.begin_txn();
        init_txn.create_cf(1);
        init_txn.put(CATALOG_CF_ID, b"ckpt".to_vec(), b"v1".to_vec());
        init_txn.put(1, b"k1".to_vec(), b"initial".to_vec());
        store.commit(init_txn).unwrap();
        assert_eq!(store.wal_segment_count().unwrap(), 0);
        assert!(store.dirty_memtable_bytes().unwrap() > 0);
        store
            .checkpoint_all_cfs(Some((b"raft_applied", b"10")))
            .unwrap();
        assert_eq!(store.dirty_memtable_bytes().unwrap(), 0);
        assert_eq!(store.wal_segment_count().unwrap(), 0);

        let mut uncommitted_txn = store.begin_txn();
        uncommitted_txn.create_cf(2);
        uncommitted_txn.put(CATALOG_CF_ID, b"ckpt".to_vec(), b"v2".to_vec());
        uncommitted_txn.put(1, b"k1".to_vec(), vec![b'x'; 128]);
        uncommitted_txn.put(1, b"k2".to_vec(), vec![b'y'; 128]);
        uncommitted_txn.put(2, b"c2".to_vec(), b"unckpt".to_vec());
        store.commit(uncommitted_txn).unwrap();
        assert_eq!(store.wal_segment_count().unwrap(), 0);
        assert!(store.dirty_memtable_bytes().unwrap() > 0);
        drop(store);

        let mut reopened = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        assert_eq!(reopened.list_cf_ids(), vec![1]);
        assert_eq!(
            reopened.get(None, CATALOG_CF_ID, b"ckpt").unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            reopened.get(None, CATALOG_CF_ID, b"raft_applied").unwrap(),
            Some(b"10".to_vec())
        );
        assert_eq!(
            reopened.get(None, 1, b"k1").unwrap(),
            Some(b"initial".to_vec())
        );
        assert_eq!(reopened.get(None, 1, b"k2").unwrap(), None);
        assert_eq!(reopened.wal_segment_count().unwrap(), 0);

        let mut post_txn = reopened.begin_txn();
        post_txn.create_cf(2);
        post_txn.put(CATALOG_CF_ID, b"ckpt".to_vec(), b"v3".to_vec());
        post_txn.put(1, b"k1".to_vec(), b"committed".to_vec());
        post_txn.put(2, b"c2".to_vec(), b"saved".to_vec());
        reopened.commit(post_txn).unwrap();
        reopened
            .checkpoint_all_cfs(Some((b"raft_applied", b"20")))
            .unwrap();
        drop(reopened);

        let final_store = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(final_store.list_cf_ids(), vec![1, 2]);
        assert_eq!(
            final_store.get(None, CATALOG_CF_ID, b"ckpt").unwrap(),
            Some(b"v3".to_vec())
        );
        assert_eq!(
            final_store.get(None, CATALOG_CF_ID, b"raft_applied").unwrap(),
            Some(b"20".to_vec())
        );
        assert_eq!(
            final_store.get(None, 1, b"k1").unwrap(),
            Some(b"committed".to_vec())
        );
        assert_eq!(
            final_store.get(None, 2, b"c2").unwrap(),
            Some(b"saved".to_vec())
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

        let mut txn = store.begin_txn();
        txn.create_cf(1);
        for i in 0..40u32 {
            txn.put(1, format!("k{i:03}").into_bytes(), format!("s1-{i}").into_bytes());
        }
        store.commit(txn).unwrap();
        store.flush_cf(1).unwrap();

        let mut txn2 = store.begin_txn();
        for i in (0..40u32).step_by(3) {
            txn2.delete(1, format!("k{i:03}").into_bytes());
        }
        for i in 10..20u32 {
            txn2.put(1, format!("k{i:03}").into_bytes(), format!("s2-{i}").into_bytes());
        }
        store.commit(txn2).unwrap();
        store.flush_cf(1).unwrap();

        let mut active = store.begin_txn();
        active.put(1, b"k005".to_vec(), b"mem-5".to_vec());
        active.delete(1, b"k008".to_vec());
        store.commit(active).unwrap();

        {
            let mut guard = store.write_state().unwrap();
            freeze_memtable_locked(&mut guard, 1);
        }

        let mut active2 = store.begin_txn();
        active2.put(1, b"k007".to_vec(), b"mem2-7".to_vec());
        active2.delete(1, b"k011".to_vec());
        store.commit(active2).unwrap();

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
        let unlimited = store
            .scan_range_limit(Some(&overlay), 1, Bound::Unbounded, Bound::Unbounded, None)
            .unwrap();
        assert_eq!(unlimited, full);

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

        let mut large_txn = store.begin_txn();
        large_txn.create_cf(2);
        for i in 0..10_000u32 {
            large_txn.put(2, format!("row-{i:05}").into_bytes(), format!("val-{i:05}").into_bytes());
        }
        store.commit(large_txn).unwrap();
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
        let expected_mid: Vec<(Vec<u8>, Vec<u8>)> = (5432..5442u32)
            .map(|i| (format!("row-{i:05}").into_bytes(), format!("val-{i:05}").into_bytes()))
            .collect();
        assert_eq!(mid, expected_mid);
    }

    #[test]
    fn async_checkpoint_defaults_and_validation_fail_closed() {
        use crate::storage::cf_lsm::{AsyncCheckpointConfig, ExternalWalConfig};

        let defaults = AsyncCheckpointConfig::default();
        assert!(!defaults.enabled);
        assert_eq!(defaults.max_pending_checkpoints, 4);
        assert!(!CfLsmConfig::default().async_checkpoint.enabled);

        let without_external = CfLsmConfig {
            async_checkpoint: AsyncCheckpointConfig::enabled(),
            ..CfLsmConfig::default()
        };
        assert!(matches!(
            without_external.validate(),
            Err(DBError::StorageError(_))
        ));

        let zero_pending = CfLsmConfig {
            external_wal: ExternalWalConfig::enabled(),
            async_checkpoint: AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(0),
            ..CfLsmConfig::default()
        };
        assert!(matches!(
            zero_pending.validate(),
            Err(DBError::StorageError(_))
        ));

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
        use crate::storage::cf_lsm::{AsyncCheckpointConfig, ExternalWalConfig};

        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 64,
            external_wal: ExternalWalConfig::enabled(),
            async_checkpoint: AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(2),
            ..tight_config()
        };
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();

        let mut init_txn = store.begin_txn();
        init_txn.create_cf(1);
        init_txn.create_cf(2);
        init_txn.put(1, b"k1".to_vec(), vec![1u8; 48]);
        init_txn.put(2, b"c2".to_vec(), vec![2u8; 48]);
        store.commit(init_txn).unwrap();
        assert!(store.active_memtable_bytes().unwrap() > 0);
        let pending = store
            .schedule_async_checkpoint_all_cfs(Some((b"raft_applied", b"1")))
            .unwrap();
        assert!(pending >= 1);
        assert_eq!(store.active_memtable_bytes().unwrap(), 0);

        for i in 0..8u8 {
            let mut txn = store.begin_txn();
            txn.put(1, format!("key-{i}").into_bytes(), vec![i; 64]);
            store.commit(txn).unwrap();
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

        let mut drop_txn = store.begin_txn();
        drop_txn.drop_cf(2);
        drop_txn.create_cf(3);
        drop_txn.put(3, b"k3".to_vec(), b"v3".to_vec());
        store.commit(drop_txn).unwrap();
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
        assert_eq!(reopened.get(None, 1, b"k1").unwrap(), Some(vec![1u8; 48]));
        assert_eq!(reopened.get(None, 3, b"k3").unwrap(), Some(b"v3".to_vec()));
        assert_eq!(
            reopened.get(None, CATALOG_CF_ID, b"raft_applied").unwrap(),
            Some(b"100".to_vec())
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
        use crate::storage::cf_lsm::{AsyncCheckpointConfig, ExternalWalConfig};

        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 64,
            external_wal: ExternalWalConfig::enabled(),
            async_checkpoint: AsyncCheckpointConfig::enabled(),
            ..tight_config()
        };
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();

        let mut t1 = store.begin_txn();
        t1.create_cf(1);
        t1.put(1, b"a".to_vec(), b"v1".to_vec());
        store.commit(t1).unwrap();
        store
            .checkpoint_all_cfs(Some((b"raft_applied", b"1")))
            .unwrap();

        let mut t2 = store.begin_txn();
        t2.create_cf(2);
        t2.put(1, b"a".to_vec(), b"v2".to_vec());
        t2.put(2, b"b".to_vec(), b"unflushed".to_vec());
        store.commit(t2).unwrap();
        drop(store);

        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        assert_eq!(reopened.list_cf_ids(), vec![1]);
        assert_eq!(reopened.get(None, 1, b"a").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(
            reopened.get(None, CATALOG_CF_ID, b"raft_applied").unwrap(),
            Some(b"1".to_vec())
        );
        let _ = reopened.verify_all().unwrap();
    }

    #[test]
    fn block_cache_flush_write_through_serves_reads_from_ram() {
        use crate::storage::cf_lsm::BlockCacheConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 1024 * 1024,
            block_cache: BlockCacheConfig::enabled(4 * 1024 * 1024),
            ..tight_config()
        };
        let mut store = CfLsmStore::open(dir.path(), cfg).unwrap();

        let mut txn = store.begin_txn();
        txn.create_cf(1);
        for i in 0..10u32 {
            txn.put(1, format!("k-{i:02}").into_bytes(), format!("v-{i:02}").into_bytes());
        }
        store.commit(txn).unwrap();
        store.flush_cf(1).unwrap();

        let after_flush = store.block_cache_metrics();
        assert!(after_flush.enabled);
        assert!(after_flush.entry_count >= 2);
        assert_eq!(after_flush.misses, 0);

        for i in 0..10u32 {
            let val = store.get(None, 1, format!("k-{i:02}").as_bytes()).unwrap();
            assert_eq!(val, Some(format!("v-{i:02}").into_bytes()));
        }
        let after_reads = store.block_cache_metrics();
        assert!(after_reads.hits >= 20);
        assert_eq!(after_reads.misses, 0);
        assert!(after_reads.bytes_used <= after_reads.capacity_bytes);
    }

    #[test]
    fn block_cache_invalidates_on_compaction_and_drop_cf() {
        use crate::storage::cf_lsm::{BlockCacheConfig, FaultInjectingBlockCache};

        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 64,
            max_level0_files: 2,
            target_sstable_bytes: 128,
            level_base_bytes: 256,
            level_size_multiplier: 2,
            block_cache: BlockCacheConfig::enabled(4 * 1024 * 1024),
            ..tight_config()
        };
        let fault_cache = Arc::new(FaultInjectingBlockCache::new(ClockRingBlockCache::new(
            4 * 1024 * 1024,
        )));
        let mut store = CfLsmStore::open_with_cache(
            dir.path(),
            cfg,
            Some(Arc::clone(&fault_cache) as Arc<dyn SstableBlockCache>),
        )
        .unwrap();

        let mut create = store.begin_txn();
        create.create_cf(1);
        store.commit(create).unwrap();

        for i in 0..6u8 {
            let mut txn = store.begin_txn();
            txn.put(1, vec![b'k', i], vec![i; 80]);
            store.commit(txn).unwrap();
        }
        assert!(fault_cache.invalidated_sstables() > 0);

        let mut drop_txn = store.begin_txn();
        drop_txn.drop_cf(1);
        store.commit(drop_txn).unwrap();
        assert!(fault_cache.invalidated_cfs() >= 1);
        assert_eq!(store.block_cache_metrics().bytes_used, 0);
        assert_eq!(store.block_cache_metrics().entry_count, 0);
    }

    #[test]
    fn block_cache_miss_on_corrupt_sstable_fails_closed() {
        use crate::storage::cf_lsm::{BlockCacheConfig, FaultInjectingBlockCache};

        let dir = tempfile::tempdir().unwrap();
        let cfg = CfLsmConfig {
            memtable_size_threshold: 1024 * 1024,
            block_cache: BlockCacheConfig::enabled(4 * 1024 * 1024),
            ..tight_config()
        };
        let fault_cache = Arc::new(FaultInjectingBlockCache::new(ClockRingBlockCache::new(
            4 * 1024 * 1024,
        )));
        let mut store = CfLsmStore::open_with_cache(
            dir.path(),
            cfg,
            Some(Arc::clone(&fault_cache) as Arc<dyn SstableBlockCache>),
        )
        .unwrap();

        let mut txn = store.begin_txn();
        txn.create_cf(1);
        txn.put(1, b"alpha".to_vec(), b"value".to_vec());
        store.commit(txn).unwrap();
        store.flush_cf(1).unwrap();

        let file_id = {
            let guard = store.read_state().unwrap();
            guard.manifest.column_families[&1].levels[&0][0].file_id
        };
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
        use crate::storage::cf_lsm::{AsyncCheckpointConfig, ExternalWalConfig};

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

        let mut create = store.begin_txn();
        create.create_cf(1);
        store.commit(create).unwrap();

        for i in 0..5u8 {
            let mut txn = store.begin_txn();
            txn.put(1, vec![b'k', i], vec![i + 1; 80]);
            store.commit(txn).unwrap();
            let pending = store
                .schedule_async_checkpoint_all_cfs(Some((b"applied", &[i])))
                .unwrap();
            assert!(pending >= 1);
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
        assert_eq!(
            reopened.get(None, CATALOG_CF_ID, b"applied").unwrap(),
            Some(vec![4])
        );
        let _ = reopened.verify_all().unwrap();
    }
}
