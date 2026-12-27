use std::error::Error;
use std::fs;
use std::path::Path;
use std::str::FromStr;

use ceredb::{BackgroundMaintenanceConfig, BlockCacheConfig, CfLsmConfig, WalPreallocateConfig};
use tempfile::TempDir;

pub const LARGE_HEX_BYTES: usize = 6400;
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

pub const PG_WRITE_TPS: f64 = 582.18;
pub const PG_WRITE_SMALL_TPS: f64 = 543.53;

pub const OUTBOX_TABLE_DDL: &str = "CREATE TABLE outbox (id BIGINT NOT NULL, shard_key INT NOT NULL, txid BIGINT NOT NULL, event_type TEXT NOT NULL, record_key TEXT NULL, headers TEXT NULL, payload TEXT NOT NULL, created_at TIMESTAMP NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id)";

pub fn parse_arg<T: FromStr>(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> Result<T, Box<dyn Error>>
where
    T::Err: Error + 'static,
{
    let raw = args
        .next()
        .ok_or_else(|| format!("missing value for {flag}"))?;
    Ok(raw.parse::<T>()?)
}

pub fn create_temp_dir(
    work_dir: Option<&Path>,
    prefix: Option<&str>,
) -> Result<TempDir, Box<dyn Error>> {
    match (work_dir, prefix) {
        (Some(dir), Some(prefix)) => {
            fs::create_dir_all(dir)?;
            Ok(tempfile::Builder::new().prefix(prefix).tempdir_in(dir)?)
        }
        (Some(dir), None) => {
            fs::create_dir_all(dir)?;
            Ok(TempDir::new_in(dir)?)
        }
        (None, _) => Ok(TempDir::new()?),
    }
}

pub struct XorShift64 {
    state: u64,
}

impl XorShift64 {
    pub fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            },
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    pub fn fill_json_blob(&mut self, buf: &mut String) {
        buf.clear();
        buf.push_str("{\"blob\":\"");
        for _ in 0..(LARGE_HEX_BYTES / 8) {
            let mut val = self.next_u64();
            for _ in 0..16 {
                buf.push(HEX_DIGITS[(val & 0x0f) as usize] as char);
                val >>= 4;
            }
        }
        buf.push_str("\"}");
    }
}

pub fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

pub fn latency_avg_p99(lats: &mut [f64]) -> (f64, f64) {
    lats.sort_by(f64::total_cmp);
    let avg = if lats.is_empty() {
        0.0
    } else {
        lats.iter().sum::<f64>() / lats.len() as f64
    };
    (avg, percentile(lats, 0.99))
}

pub fn tuned_lsm_config(
    memtable_mb: u64,
    wal_mb: u64,
    bg_maint: bool,
    wal_prealloc: bool,
    block_cache_mb: Option<usize>,
) -> CfLsmConfig {
    CfLsmConfig {
        memtable_size_threshold: (memtable_mb as usize) * 1024 * 1024,
        target_sstable_bytes: memtable_mb * 1024 * 1024,
        level_base_bytes: memtable_mb * 4 * 1024 * 1024,
        wal_segment_size: wal_mb * 1024 * 1024,
        background_maintenance: if bg_maint {
            BackgroundMaintenanceConfig::enabled()
        } else {
            BackgroundMaintenanceConfig::default()
        },
        wal_preallocate: if wal_prealloc {
            WalPreallocateConfig::enabled()
        } else {
            WalPreallocateConfig::default()
        },
        block_cache: block_cache_mb
            .map(|mb| BlockCacheConfig::enabled(mb * 1024 * 1024))
            .unwrap_or_default(),
        ..CfLsmConfig::default()
    }
}

pub fn split_work(total: usize, clients: usize, client_idx: usize) -> usize {
    total / clients + usize::from(client_idx < total % clients)
}

pub fn rate_per_sec(count: usize, secs: f64) -> f64 {
    if secs > 0.0 {
        count as f64 / secs
    } else {
        0.0
    }
}
