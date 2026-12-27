use std::collections::BTreeMap;

use crate::error::DBError;

pub mod cache;
pub mod compaction;
pub mod manifest;
pub mod sstable;
pub mod store;
pub mod wal;

pub const CF_LSM_ROOT_MARKER: &str = "CEREDB-CF-LSM-V1";
pub const CATALOG_CF_ID: CfId = 0;

pub type CfId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackgroundMaintenanceConfig {
    pub enabled: bool,
    pub max_frozen_memtables: usize,
    pub manual_step: bool,
}

impl Default for BackgroundMaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_frozen_memtables: 4,
            manual_step: false,
        }
    }
}

impl BackgroundMaintenanceConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            max_frozen_memtables: 4,
            manual_step: false,
        }
    }

    pub fn with_manual_step(mut self, manual_step: bool) -> Self {
        self.manual_step = manual_step;
        self
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if self.enabled && self.max_frozen_memtables == 0 {
            return Err(DBError::StorageError(
                "background_maintenance max_frozen_memtables must be at least 1".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalPreallocateConfig {
    pub enabled: bool,
}

impl WalPreallocateConfig {
    pub fn enabled() -> Self {
        Self { enabled: true }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExternalWalConfig {
    pub enabled: bool,
}

impl ExternalWalConfig {
    pub fn enabled() -> Self {
        Self { enabled: true }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsyncCheckpointConfig {
    pub enabled: bool,
    pub max_pending_checkpoints: usize,
    pub manual_step: bool,
}

impl Default for AsyncCheckpointConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_pending_checkpoints: 4,
            manual_step: false,
        }
    }
}

impl AsyncCheckpointConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            max_pending_checkpoints: 4,
            manual_step: false,
        }
    }

    pub fn with_max_pending_checkpoints(mut self, max_pending_checkpoints: usize) -> Self {
        self.max_pending_checkpoints = max_pending_checkpoints;
        self
    }

    pub fn with_manual_step(mut self, manual_step: bool) -> Self {
        self.manual_step = manual_step;
        self
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if self.enabled && self.max_pending_checkpoints == 0 {
            return Err(DBError::StorageError(
                "async_checkpoint max_pending_checkpoints must be at least 1".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackgroundMaintenanceMetrics {
    pub worker_active: bool,
    pub flushes: u64,
    pub compactions: u64,
    pub wal_reclaims: u64,
}

#[derive(Debug, Clone)]
pub struct CfLsmConfig {
    pub memtable_size_threshold: usize,
    pub max_level0_files: usize,
    pub target_sstable_bytes: u64,
    pub level_base_bytes: u64,
    pub level_size_multiplier: u64,
    pub wal_segment_size: u64,
    pub max_retained_wal_segments: usize,
    pub bloom_false_positive_rate: f64,
    pub background_maintenance: BackgroundMaintenanceConfig,
    pub wal_preallocate: WalPreallocateConfig,
    pub external_wal: ExternalWalConfig,
    pub async_checkpoint: AsyncCheckpointConfig,
    pub block_cache: BlockCacheConfig,
}

impl Default for CfLsmConfig {
    fn default() -> Self {
        Self {
            memtable_size_threshold: 16 * 1024 * 1024,
            max_level0_files: 4,
            target_sstable_bytes: 16 * 1024 * 1024,
            level_base_bytes: 64 * 1024 * 1024,
            level_size_multiplier: 10,
            wal_segment_size: 16 * 1024 * 1024,
            max_retained_wal_segments: 4,
            bloom_false_positive_rate: 0.01,
            background_maintenance: BackgroundMaintenanceConfig::default(),
            wal_preallocate: WalPreallocateConfig::default(),
            external_wal: ExternalWalConfig::default(),
            async_checkpoint: AsyncCheckpointConfig::default(),
            block_cache: BlockCacheConfig::default(),
        }
    }
}

impl CfLsmConfig {
    pub fn validate(&self) -> Result<(), DBError> {
        if self.memtable_size_threshold == 0 {
            return Err(DBError::StorageError(
                "memtable_size_threshold must be positive".to_string(),
            ));
        }
        if self.max_level0_files == 0 {
            return Err(DBError::StorageError(
                "max_level0_files must be at least 1".to_string(),
            ));
        }
        if self.target_sstable_bytes == 0 || self.level_base_bytes == 0 {
            return Err(DBError::StorageError(
                "compaction byte targets must be positive".to_string(),
            ));
        }
        if self.level_size_multiplier < 2 {
            return Err(DBError::StorageError(
                "level_size_multiplier must be at least 2".to_string(),
            ));
        }
        if self.wal_segment_size == 0 {
            return Err(DBError::StorageError(
                "wal_segment_size must be positive".to_string(),
            ));
        }
        if self.max_retained_wal_segments == 0 {
            return Err(DBError::StorageError(
                "max_retained_wal_segments must be at least 1".to_string(),
            ));
        }
        if !self.bloom_false_positive_rate.is_finite()
            || self.bloom_false_positive_rate <= 0.0
            || self.bloom_false_positive_rate >= 1.0
        {
            return Err(DBError::StorageError(
                "bloom_false_positive_rate must be between 0 and 1".to_string(),
            ));
        }
        self.background_maintenance.validate()?;
        self.async_checkpoint.validate()?;
        self.block_cache.validate()?;
        if self.async_checkpoint.enabled && !self.external_wal.enabled {
            return Err(DBError::StorageError(
                "async_checkpoint requires external_wal".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CfStats {
    pub sstable_count: usize,
    pub level_count: usize,
    pub memtable_entries: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CfLsmStats {
    pub cf_stats: BTreeMap<CfId, CfStats>,
    pub wal_segment_count: usize,
    pub committed_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CfLsmSnapshot {
    pub cfs: BTreeMap<CfId, Vec<(Vec<u8>, Vec<u8>)>>,
}

pub use cache::{
    BlockCacheConfig, BlockCacheKey, BlockCacheMetrics, CachedSstableMeta, ClockRingBlockCache,
    DEFAULT_CACHE_BYTES, FaultInjectingBlockCache, MAX_AUTO_CACHE_BYTES, MAX_USAGE_COUNT,
    MIN_AUTO_CACHE_BYTES, NoopBlockCache, SstableBlockCache, estimate_meta_bytes,
    estimate_records_bytes, resolve_auto_cache_bytes, resolve_auto_cache_bytes_from_meminfo,
};
pub use store::{CfLsmStore, CfLsmTxn};
