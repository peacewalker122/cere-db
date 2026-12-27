use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crossbeam_skiplist::SkipMap;

use crate::error::DBError;
use crate::storage::bloom::BloomFilterWrapper;
use crate::storage::cf_lsm::CfId;
use crate::storage::footer::SSTableFooter;
use crate::storage::index::SparseIndexEntry;
use crate::storage::record::MemtableRecord;

pub const DEFAULT_CACHE_BYTES: usize = 256 * 1024 * 1024;
pub const MIN_AUTO_CACHE_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_AUTO_CACHE_BYTES: usize = 16 * 1024 * 1024 * 1024;
pub const MAX_USAGE_COUNT: u8 = 5;

const MIN_RING_SLOTS: usize = 64;
const MAX_RING_SLOTS: usize = 131_072;
const RING_SLOT_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockCacheConfig {
    pub enabled: bool,
    pub capacity_bytes: usize,
    pub auto_size: bool,
    pub write_through: bool,
}

impl Default for BlockCacheConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            capacity_bytes: DEFAULT_CACHE_BYTES,
            auto_size: false,
            write_through: true,
        }
    }
}

impl BlockCacheConfig {
    pub fn enabled(capacity_bytes: usize) -> Self {
        Self {
            enabled: true,
            capacity_bytes,
            auto_size: false,
            write_through: true,
        }
    }

    pub fn auto_sized() -> Self {
        Self {
            enabled: true,
            capacity_bytes: resolve_auto_cache_bytes(),
            auto_size: true,
            write_through: true,
        }
    }

    pub fn with_write_through(mut self, write_through: bool) -> Self {
        self.write_through = write_through;
        self
    }

    pub fn effective_capacity_bytes(&self) -> usize {
        if self.auto_size {
            resolve_auto_cache_bytes()
        } else {
            self.capacity_bytes
        }
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if self.enabled && self.effective_capacity_bytes() == 0 {
            return Err(DBError::StorageError(
                "block_cache capacity_bytes must be positive when enabled".to_string(),
            ));
        }
        Ok(())
    }
}

pub fn resolve_auto_cache_bytes_from_meminfo(meminfo: &str) -> Option<usize> {
    for line in meminfo.lines() {
        let Some(rest) = line.strip_prefix("MemTotal:") else {
            continue;
        };
        let mut parts = rest.split_whitespace();
        let kb_str = parts.next()?;
        let unit = parts.next()?;
        if !unit.eq_ignore_ascii_case("kB") {
            return None;
        }
        let kb = kb_str.parse::<usize>().ok()?;
        let total_bytes = kb.checked_mul(1024)?;
        let quarter = total_bytes / 4;
        return Some(quarter.clamp(MIN_AUTO_CACHE_BYTES, MAX_AUTO_CACHE_BYTES));
    }
    None
}

pub fn resolve_auto_cache_bytes() -> usize {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|contents| resolve_auto_cache_bytes_from_meminfo(&contents))
        .unwrap_or(DEFAULT_CACHE_BYTES)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockCacheKey {
    pub cf_id: CfId,
    pub file_id: u64,
    pub block_offset: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BlockCacheMetrics {
    pub enabled: bool,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub bytes_used: usize,
    pub capacity_bytes: usize,
    pub entry_count: usize,
}

#[derive(Clone)]
pub struct CachedSstableMeta {
    pub footer: SSTableFooter,
    pub index: Arc<[SparseIndexEntry]>,
    pub bloom: Arc<BloomFilterWrapper>,
    pub file: Arc<File>,
    pub estimated_bytes: usize,
}

pub fn estimate_records_bytes(records: &[MemtableRecord]) -> usize {
    let mut total = std::mem::size_of_val(records);
    for record in records {
        total = total
            .saturating_add(record.key.len())
            .saturating_add(record.value.len());
    }
    total.max(1)
}

pub fn estimate_meta_bytes(index: &[SparseIndexEntry], bloom: &BloomFilterWrapper) -> usize {
    let mut total = std::mem::size_of::<CachedSstableMeta>();
    for entry in index {
        total = total
            .saturating_add(std::mem::size_of::<SparseIndexEntry>())
            .saturating_add(entry.first_key.len())
            .saturating_add(entry.last_key.len());
    }
    total = total.saturating_add(bloom.encode().len());
    total.max(1)
}

pub trait SstableBlockCache: Send + Sync {
    fn get_block(&self, key: BlockCacheKey) -> Option<Arc<[MemtableRecord]>>;
    fn insert_block(&self, key: BlockCacheKey, records: Arc<[MemtableRecord]>, estimated_bytes: usize);
    fn get_meta(&self, cf_id: CfId, file_id: u64) -> Option<Arc<CachedSstableMeta>>;
    fn insert_meta(&self, cf_id: CfId, file_id: u64, meta: Arc<CachedSstableMeta>);
    fn invalidate_sstable(&self, cf_id: CfId, file_id: u64);
    fn invalidate_cf(&self, cf_id: CfId);
    fn metrics(&self) -> BlockCacheMetrics;
}

pub struct NoopBlockCache;

impl SstableBlockCache for NoopBlockCache {
    fn get_block(&self, _key: BlockCacheKey) -> Option<Arc<[MemtableRecord]>> {
        None
    }

    fn insert_block(
        &self,
        _key: BlockCacheKey,
        _records: Arc<[MemtableRecord]>,
        _estimated_bytes: usize,
    ) {
    }

    fn get_meta(&self, _cf_id: CfId, _file_id: u64) -> Option<Arc<CachedSstableMeta>> {
        None
    }

    fn insert_meta(&self, _cf_id: CfId, _file_id: u64, _meta: Arc<CachedSstableMeta>) {}

    fn invalidate_sstable(&self, _cf_id: CfId, _file_id: u64) {}

    fn invalidate_cf(&self, _cf_id: CfId) {}

    fn metrics(&self) -> BlockCacheMetrics {
        BlockCacheMetrics::default()
    }
}

struct BlockEntry {
    records: Arc<[MemtableRecord]>,
    bytes: usize,
    usage: AtomicU8,
    alive: AtomicBool,
}

struct MetaEntry {
    meta: Arc<CachedSstableMeta>,
    bytes: usize,
    usage: AtomicU8,
    alive: AtomicBool,
}

enum RingEntry {
    Block {
        key: BlockCacheKey,
        entry: Arc<BlockEntry>,
    },
    Meta {
        key: (CfId, u64),
        entry: Arc<MetaEntry>,
    },
}

impl RingEntry {
    fn is_alive(&self) -> bool {
        match self {
            Self::Block { entry, .. } => entry.alive.load(Ordering::Acquire),
            Self::Meta { entry, .. } => entry.alive.load(Ordering::Acquire),
        }
    }

    fn usage(&self) -> &AtomicU8 {
        match self {
            Self::Block { entry, .. } => &entry.usage,
            Self::Meta { entry, .. } => &entry.usage,
        }
    }
}

fn retire_entry(
    alive: &AtomicBool,
    bytes: usize,
    bytes_used: &AtomicUsize,
    entry_count: &AtomicUsize,
) -> bool {
    if alive.swap(false, Ordering::AcqRel) {
        bytes_used.fetch_sub(bytes, Ordering::AcqRel);
        entry_count.fetch_sub(1, Ordering::AcqRel);
        true
    } else {
        false
    }
}

fn bump_usage(usage: &AtomicU8) {
    let _ = usage.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |u| {
        Some(u.saturating_add(1).min(MAX_USAGE_COUNT))
    });
}

pub struct ClockRingBlockCache {
    capacity_bytes: usize,
    ring: Box<[Mutex<Option<RingEntry>>]>,
    clock_hand: AtomicUsize,
    blocks: SkipMap<BlockCacheKey, Arc<BlockEntry>>,
    metas: SkipMap<(CfId, u64), Arc<MetaEntry>>,
    bytes_used: AtomicUsize,
    entry_count: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

impl ClockRingBlockCache {
    pub fn new(capacity_bytes: usize) -> Self {
        let ring_slots = (capacity_bytes / RING_SLOT_BYTES).clamp(MIN_RING_SLOTS, MAX_RING_SLOTS);
        Self::new_with_slots(capacity_bytes, ring_slots)
    }

    pub fn new_with_slots(capacity_bytes: usize, ring_slots: usize) -> Self {
        let slots = ring_slots.max(1);
        let mut ring = Vec::with_capacity(slots);
        for _ in 0..slots {
            ring.push(Mutex::new(None));
        }
        Self {
            capacity_bytes,
            ring: ring.into_boxed_slice(),
            clock_hand: AtomicUsize::new(0),
            blocks: SkipMap::new(),
            metas: SkipMap::new(),
            bytes_used: AtomicUsize::new(0),
            entry_count: AtomicUsize::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    fn reserve_bytes(&self, bytes: usize) -> bool {
        loop {
            let cur = self.bytes_used.load(Ordering::Acquire);
            let Some(next) = cur.checked_add(bytes) else {
                return false;
            };
            if next > self.capacity_bytes {
                return false;
            }
            if self
                .bytes_used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    fn evict_ring_entry(&self, victim: RingEntry) {
        let retired = match victim {
            RingEntry::Block { key, entry } => {
                if let Some(cur) = self.blocks.get(&key)
                    && Arc::ptr_eq(cur.value(), &entry)
                {
                    self.blocks.remove(&key);
                }
                retire_entry(&entry.alive, entry.bytes, &self.bytes_used, &self.entry_count)
            }
            RingEntry::Meta { key, entry } => {
                if let Some(cur) = self.metas.get(&key)
                    && Arc::ptr_eq(cur.value(), &entry)
                {
                    self.metas.remove(&key);
                }
                retire_entry(&entry.alive, entry.bytes, &self.bytes_used, &self.entry_count)
            }
        };
        if retired {
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn place_in_ring(&self, bytes: usize, insert: impl FnOnce() -> RingEntry) -> bool {
        let max_steps = self.ring.len().saturating_mul(MAX_USAGE_COUNT as usize + 2);
        let mut reserved = self.reserve_bytes(bytes);

        for _ in 0..max_steps {
            let idx = self.clock_hand.fetch_add(1, Ordering::Relaxed) % self.ring.len();
            let Ok(mut slot) = self.ring[idx].try_lock() else {
                continue;
            };

            if slot.is_none() {
                if !reserved {
                    reserved = self.reserve_bytes(bytes);
                }
                if reserved {
                    self.entry_count.fetch_add(1, Ordering::AcqRel);
                    *slot = Some(insert());
                    return true;
                }
                continue;
            }

            let is_dead = slot.as_ref().is_some_and(|e| !e.is_alive());
            if is_dead {
                *slot = None;
                if !reserved {
                    reserved = self.reserve_bytes(bytes);
                }
                if reserved {
                    self.entry_count.fetch_add(1, Ordering::AcqRel);
                    *slot = Some(insert());
                    return true;
                }
                continue;
            }

            let old_usage = slot
                .as_ref()
                .map(|e| {
                    e.usage()
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |u| {
                            Some(u.saturating_sub(1))
                        })
                        .unwrap_or(0)
                })
                .unwrap_or(0);

            if old_usage == 0 {
                if let Some(victim) = slot.take() {
                    self.evict_ring_entry(victim);
                }
                if !reserved {
                    reserved = self.reserve_bytes(bytes);
                }
                if reserved {
                    self.entry_count.fetch_add(1, Ordering::AcqRel);
                    *slot = Some(insert());
                    return true;
                }
            }
        }

        if reserved {
            self.bytes_used.fetch_sub(bytes, Ordering::AcqRel);
        }
        false
    }
}

impl SstableBlockCache for ClockRingBlockCache {
    fn get_block(&self, key: BlockCacheKey) -> Option<Arc<[MemtableRecord]>> {
        let Some(entry) = self.blocks.get(&key) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        if !entry.value().alive.load(Ordering::Acquire) {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        bump_usage(&entry.value().usage);
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(Arc::clone(&entry.value().records))
    }

    fn insert_block(
        &self,
        key: BlockCacheKey,
        records: Arc<[MemtableRecord]>,
        estimated_bytes: usize,
    ) {
        if estimated_bytes == 0 || estimated_bytes > self.capacity_bytes {
            return;
        }
        if let Some(prev) = self.blocks.remove(&key) {
            retire_entry(
                &prev.value().alive,
                prev.value().bytes,
                &self.bytes_used,
                &self.entry_count,
            );
        }
        self.place_in_ring(estimated_bytes, || {
            let entry = Arc::new(BlockEntry {
                records,
                bytes: estimated_bytes,
                usage: AtomicU8::new(1),
                alive: AtomicBool::new(true),
            });
            self.blocks.insert(key, Arc::clone(&entry));
            RingEntry::Block { key, entry }
        });
    }

    fn get_meta(&self, cf_id: CfId, file_id: u64) -> Option<Arc<CachedSstableMeta>> {
        let key = (cf_id, file_id);
        let Some(entry) = self.metas.get(&key) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        if !entry.value().alive.load(Ordering::Acquire) {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        bump_usage(&entry.value().usage);
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(Arc::clone(&entry.value().meta))
    }

    fn insert_meta(&self, cf_id: CfId, file_id: u64, meta: Arc<CachedSstableMeta>) {
        let estimated_bytes = meta.estimated_bytes;
        if estimated_bytes == 0 || estimated_bytes > self.capacity_bytes {
            return;
        }
        let key = (cf_id, file_id);
        if let Some(prev) = self.metas.remove(&key) {
            retire_entry(
                &prev.value().alive,
                prev.value().bytes,
                &self.bytes_used,
                &self.entry_count,
            );
        }
        self.place_in_ring(estimated_bytes, || {
            let entry = Arc::new(MetaEntry {
                meta,
                bytes: estimated_bytes,
                usage: AtomicU8::new(1),
                alive: AtomicBool::new(true),
            });
            self.metas.insert(key, Arc::clone(&entry));
            RingEntry::Meta { key, entry }
        });
    }

    fn invalidate_sstable(&self, cf_id: CfId, file_id: u64) {
        let start = BlockCacheKey {
            cf_id,
            file_id,
            block_offset: 0,
        };
        let end = BlockCacheKey {
            cf_id,
            file_id,
            block_offset: u64::MAX,
        };
        let keys: Vec<BlockCacheKey> = self.blocks.range(start..=end).map(|e| *e.key()).collect();
        for key in keys {
            if let Some(removed) = self.blocks.remove(&key) {
                retire_entry(
                    &removed.value().alive,
                    removed.value().bytes,
                    &self.bytes_used,
                    &self.entry_count,
                );
            }
        }
        if let Some(removed) = self.metas.remove(&(cf_id, file_id)) {
            retire_entry(
                &removed.value().alive,
                removed.value().bytes,
                &self.bytes_used,
                &self.entry_count,
            );
        }
    }

    fn invalidate_cf(&self, cf_id: CfId) {
        let block_start = BlockCacheKey {
            cf_id,
            file_id: 0,
            block_offset: 0,
        };
        let block_end = BlockCacheKey {
            cf_id,
            file_id: u64::MAX,
            block_offset: u64::MAX,
        };
        let block_keys: Vec<BlockCacheKey> = self
            .blocks
            .range(block_start..=block_end)
            .map(|e| *e.key())
            .collect();
        for key in block_keys {
            if let Some(removed) = self.blocks.remove(&key) {
                retire_entry(
                    &removed.value().alive,
                    removed.value().bytes,
                    &self.bytes_used,
                    &self.entry_count,
                );
            }
        }

        let meta_keys: Vec<(CfId, u64)> = self
            .metas
            .range((cf_id, 0)..=(cf_id, u64::MAX))
            .map(|e| *e.key())
            .collect();
        for key in meta_keys {
            if let Some(removed) = self.metas.remove(&key) {
                retire_entry(
                    &removed.value().alive,
                    removed.value().bytes,
                    &self.bytes_used,
                    &self.entry_count,
                );
            }
        }
    }

    fn metrics(&self) -> BlockCacheMetrics {
        BlockCacheMetrics {
            enabled: true,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            bytes_used: self.bytes_used.load(Ordering::Acquire),
            capacity_bytes: self.capacity_bytes,
            entry_count: self.entry_count.load(Ordering::Acquire),
        }
    }
}

pub struct FaultInjectingBlockCache<C: SstableBlockCache> {
    inner: C,
    force_miss: AtomicBool,
    bypass_inserts: AtomicBool,
    invalidated_sstables: AtomicU64,
    invalidated_cfs: AtomicU64,
    forced_misses: AtomicU64,
}

impl<C: SstableBlockCache> FaultInjectingBlockCache<C> {
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            force_miss: AtomicBool::new(false),
            bypass_inserts: AtomicBool::new(false),
            invalidated_sstables: AtomicU64::new(0),
            invalidated_cfs: AtomicU64::new(0),
            forced_misses: AtomicU64::new(0),
        }
    }

    pub fn set_force_miss(&self, value: bool) {
        self.force_miss.store(value, Ordering::Release);
    }

    pub fn set_bypass_inserts(&self, value: bool) {
        self.bypass_inserts.store(value, Ordering::Release);
    }

    pub fn invalidated_sstables(&self) -> u64 {
        self.invalidated_sstables.load(Ordering::Acquire)
    }

    pub fn invalidated_cfs(&self) -> u64 {
        self.invalidated_cfs.load(Ordering::Acquire)
    }

    pub fn forced_misses(&self) -> u64 {
        self.forced_misses.load(Ordering::Acquire)
    }

    pub fn inner(&self) -> &C {
        &self.inner
    }
}

impl<C: SstableBlockCache> SstableBlockCache for FaultInjectingBlockCache<C> {
    fn get_block(&self, key: BlockCacheKey) -> Option<Arc<[MemtableRecord]>> {
        if self.force_miss.load(Ordering::Acquire) {
            self.forced_misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        self.inner.get_block(key)
    }

    fn insert_block(
        &self,
        key: BlockCacheKey,
        records: Arc<[MemtableRecord]>,
        estimated_bytes: usize,
    ) {
        if self.bypass_inserts.load(Ordering::Acquire) {
            return;
        }
        self.inner.insert_block(key, records, estimated_bytes);
    }

    fn get_meta(&self, cf_id: CfId, file_id: u64) -> Option<Arc<CachedSstableMeta>> {
        if self.force_miss.load(Ordering::Acquire) {
            self.forced_misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        self.inner.get_meta(cf_id, file_id)
    }

    fn insert_meta(&self, cf_id: CfId, file_id: u64, meta: Arc<CachedSstableMeta>) {
        if self.bypass_inserts.load(Ordering::Acquire) {
            return;
        }
        self.inner.insert_meta(cf_id, file_id, meta);
    }

    fn invalidate_sstable(&self, cf_id: CfId, file_id: u64) {
        self.invalidated_sstables.fetch_add(1, Ordering::Relaxed);
        self.inner.invalidate_sstable(cf_id, file_id);
    }

    fn invalidate_cf(&self, cf_id: CfId) {
        self.invalidated_cfs.fetch_add(1, Ordering::Relaxed);
        self.inner.invalidate_cf(cf_id);
    }

    fn metrics(&self) -> BlockCacheMetrics {
        self.inner.metrics()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::record::RecordType;
    use std::thread;

    fn sample_records(tag: u8, payload_len: usize) -> Arc<[MemtableRecord]> {
        Arc::from(vec![MemtableRecord {
            record_type: RecordType::Put,
            lsn: 1,
            key: vec![tag],
            value: vec![tag; payload_len],
        }])
    }

    #[test]
    fn default_config_is_disabled_and_validates() {
        let cfg = BlockCacheConfig::default();
        assert!(!cfg.enabled);
        assert_eq!(cfg.capacity_bytes, DEFAULT_CACHE_BYTES);
        assert!(!cfg.auto_size);
        assert!(cfg.write_through);
        assert!(cfg.validate().is_ok());

        let invalid = BlockCacheConfig::enabled(0);
        assert!(matches!(invalid.validate(), Err(DBError::StorageError(_))));
    }

    #[test]
    fn meminfo_parsing_and_clamping() {
        let small = "MemTotal:         102400 kB\nMemFree: 51200 kB\n";
        assert_eq!(
            resolve_auto_cache_bytes_from_meminfo(small),
            Some(MIN_AUTO_CACHE_BYTES)
        );

        let mid = "MemTotal:        4194304 kB\n";
        assert_eq!(
            resolve_auto_cache_bytes_from_meminfo(mid),
            Some(1024 * 1024 * 1024)
        );

        let huge = "MemTotal:       134217728 kB\n";
        assert_eq!(
            resolve_auto_cache_bytes_from_meminfo(huge),
            Some(MAX_AUTO_CACHE_BYTES)
        );

        assert_eq!(resolve_auto_cache_bytes_from_meminfo("MemFree: 1 kB\n"), None);
        assert_eq!(resolve_auto_cache_bytes_from_meminfo("MemTotal: bad kB\n"), None);
        assert_eq!(resolve_auto_cache_bytes_from_meminfo("MemTotal: 1024 MB\n"), None);
    }

    #[test]
    fn clock_sweep_evicts_and_respects_byte_budget() {
        let cache = ClockRingBlockCache::new_with_slots(300, 8);
        let oversize = sample_records(255, 500);
        cache.insert_block(
            BlockCacheKey {
                cf_id: 1,
                file_id: 1,
                block_offset: 99,
            },
            oversize,
            500,
        );
        assert_eq!(cache.metrics().entry_count, 0);
        assert_eq!(cache.metrics().bytes_used, 0);

        for i in 0..20u64 {
            let key = BlockCacheKey {
                cf_id: 1,
                file_id: 1,
                block_offset: i,
            };
            cache.insert_block(key, sample_records(i as u8, 16), 100);
            let m = cache.metrics();
            assert!(m.bytes_used <= m.capacity_bytes);
        }

        let m = cache.metrics();
        assert!(m.evictions > 0);
        assert!(m.bytes_used <= 300);
        assert!(m.entry_count <= 3);
    }

    #[test]
    fn concurrent_read_hits_and_bounded_budget() {
        let cache = Arc::new(ClockRingBlockCache::new_with_slots(4096, 64));
        for i in 0..16u64 {
            cache.insert_block(
                BlockCacheKey {
                    cf_id: 1,
                    file_id: 1,
                    block_offset: i,
                },
                sample_records(i as u8, 32),
                128,
            );
        }

        let mut handles = Vec::new();
        for t in 0..8usize {
            let c = Arc::clone(&cache);
            handles.push(thread::spawn(move || {
                for step in 0..500u64 {
                    let key = BlockCacheKey {
                        cf_id: 1,
                        file_id: 1,
                        block_offset: (step + t as u64) % 16,
                    };
                    let hit = c.get_block(key);
                    assert!(hit.is_some());
                    if step % 25 == 0 {
                        let wkey = BlockCacheKey {
                            cf_id: 2,
                            file_id: t as u64,
                            block_offset: step,
                        };
                        c.insert_block(wkey, sample_records(t as u8, 16), 128);
                    }
                    let m = c.metrics();
                    assert!(m.bytes_used <= m.capacity_bytes);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let m = cache.metrics();
        assert!(m.hits >= 4000);
        assert!(m.bytes_used <= m.capacity_bytes);
    }

    #[test]
    fn invalidate_sstable_and_cf_reclaim_bytes_once() {
        let cache = ClockRingBlockCache::new_with_slots(4096, 64);
        for file_id in [1u64, 2u64] {
            for offset in [0u64, 100u64] {
                cache.insert_block(
                    BlockCacheKey {
                        cf_id: 7,
                        file_id,
                        block_offset: offset,
                    },
                    sample_records(file_id as u8, 8),
                    100,
                );
            }
        }
        cache.insert_block(
            BlockCacheKey {
                cf_id: 8,
                file_id: 1,
                block_offset: 0,
            },
            sample_records(8, 8),
            100,
        );
        assert_eq!(cache.metrics().bytes_used, 500);
        assert_eq!(cache.metrics().entry_count, 5);

        cache.invalidate_sstable(7, 1);
        cache.invalidate_sstable(7, 1);
        assert_eq!(cache.metrics().bytes_used, 300);
        assert_eq!(cache.metrics().entry_count, 3);

        cache.invalidate_cf(7);
        cache.invalidate_cf(7);
        assert_eq!(cache.metrics().bytes_used, 100);
        assert_eq!(cache.metrics().entry_count, 1);
        assert!(
            cache
                .get_block(BlockCacheKey {
                    cf_id: 8,
                    file_id: 1,
                    block_offset: 0
                })
                .is_some()
        );
    }

    #[test]
    fn fault_injecting_cache_controls_misses_bypasses_and_counts() {
        let cache = FaultInjectingBlockCache::new(ClockRingBlockCache::new_with_slots(1024, 16));
        let key = BlockCacheKey {
            cf_id: 1,
            file_id: 1,
            block_offset: 0,
        };
        cache.set_bypass_inserts(true);
        cache.insert_block(key, sample_records(1, 8), 64);
        assert!(cache.get_block(key).is_none());

        cache.set_bypass_inserts(false);
        cache.insert_block(key, sample_records(1, 8), 64);
        assert!(cache.get_block(key).is_some());

        cache.set_force_miss(true);
        assert!(cache.get_block(key).is_none());
        assert_eq!(cache.forced_misses(), 1);

        cache.set_force_miss(false);
        assert!(cache.get_block(key).is_some());

        cache.invalidate_sstable(1, 1);
        cache.invalidate_cf(1);
        assert_eq!(cache.invalidated_sstables(), 1);
        assert_eq!(cache.invalidated_cfs(), 1);
    }
}
