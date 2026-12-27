use std::net::SocketAddr;

use clap::Parser;
use log::LevelFilter;

use crate::server::ServerConfig;
use crate::sql::{
    BinaryBatchConfig, BinaryRpcConfig, CommitDelayConfig, GroupCommitConfig, RaftSqlConfig,
    ReadConsistency, SecondaryIndexConfig, SingleWalApplyConfig, SqlConfig, SqlStorageBackend,
};
use crate::storage::cf_lsm::{
    AsyncCheckpointConfig, BackgroundMaintenanceConfig, BlockCacheConfig, CfLsmConfig,
    WalPreallocateConfig,
};
use crate::storage::config::StorageConfig;
use crate::storage::raft::RaftNodeConfig;
use crate::storage::raft_wal::{DurabilityMode, RaftWalConfig};

/// Configuration for the KV store
#[derive(Parser, Debug, Clone)]
#[command(name = "ceredb")]
#[command(about = "A persistent key-value store with WAL and SSTable", long_about = None)]
pub struct Config {
    /// Set the logging level (off, error, warn, info, debug, trace)
    #[arg(short, long, default_value = "info")]
    pub log_level: String,

    /// Enable verbose logging (equivalent to --log-level debug)
    #[arg(short, long)]
    pub verbose: bool,

    /// Data directory for storing database files
    #[arg(short, long, default_value = ".")]
    pub data_dir: String,

    /// Memtable size threshold in MB before triggering flush (default: 4)
    #[arg(long, default_value = "4")]
    pub memtable_size_mb: u64,

    /// SSTable data block size in KB (default: 4)
    #[arg(long, default_value = "4")]
    pub block_size_kb: usize,

    /// Maximum number of Level 0 files before compaction trigger (default: 2)
    #[arg(long, default_value = "2")]
    pub max_level0_files: usize,

    /// WAL segment size in MB before rotation (default: 1)
    #[arg(long, default_value = "1")]
    pub wal_segment_size_mb: u64,

    /// Bloom filter false positive rate as decimal (default: 0.01)
    #[arg(long, default_value = "0.01")]
    pub bloom_fp_rate: f64,

    // --- Raft consensus mode ---
    /// Enable Raft consensus mode (multi-node replication)
    #[arg(long, default_value = "false")]
    pub raft_mode: bool,

    /// Raft node identifier (numeric, used in raft-mode)
    #[arg(long, default_value = "1")]
    pub raft_node_id: u64,

    /// Comma-separated list of peer id:host:port (used in raft-mode, e.g. "2:127.0.0.1:21002,3:127.0.0.1:21003")
    #[arg(long, default_value = "")]
    pub raft_peers: String,

    /// HTTP bind address for Raft inter-node RPCs
    #[arg(long, default_value = "127.0.0.1:21001")]
    pub raft_http_bind: String,

    #[arg(long, default_value = "false")]
    pub raft_init: bool,

    #[arg(long, default_value = "false")]
    pub raft_single_wal: bool,

    #[arg(long, default_value_t = false)]
    pub raft_async_checkpoint: bool,

    #[arg(long, default_value_t = false)]
    pub raft_binary_rpc: bool,

    #[arg(long, default_value = "fsync")]
    pub raft_durability: String,

    #[arg(long, default_value = "false")]
    pub sql_mode: bool,

    #[arg(long, default_value = "false")]
    pub sql_read_local: bool,

    #[arg(long, default_value = "cf-lsm")]
    pub sql_backend: String,

    #[arg(long, default_value = "false")]
    pub sql_secondary_indexes: bool,

    #[arg(long, default_value = "false")]
    pub sql_binary_batch: bool,

    #[arg(long, default_value = "false")]
    pub sql_group_commit: bool,

    #[arg(long, default_value = "0")]
    pub sql_group_commit_delay_us: u64,

    #[arg(long, default_value = "false")]
    pub sql_bg_maintenance: bool,

    #[arg(long, default_value = "false")]
    pub sql_wal_prealloc: bool,

    #[arg(long, default_value_t = false)]
    pub sql_block_cache: bool,

    #[arg(long, default_value_t = 256)]
    pub sql_block_cache_mb: usize,

    #[arg(long, default_value_t = false)]
    pub sql_block_cache_auto: bool,

    #[arg(long, default_value = "false")]
    pub server_mode: bool,

    #[arg(long, default_value = "127.0.0.1:6380")]
    pub server_bind: String,

    #[arg(long, default_value = "128")]
    pub server_max_clients: usize,
}

impl Config {
    pub fn get_log_level(&self) -> LevelFilter {
        if self.verbose {
            return LevelFilter::Debug;
        }

        match self.log_level.to_lowercase().as_str() {
            "off" => LevelFilter::Off,
            "error" => LevelFilter::Error,
            "warn" => LevelFilter::Warn,
            "info" => LevelFilter::Info,
            "debug" => LevelFilter::Debug,
            "trace" => LevelFilter::Trace,
            _ => {
                eprintln!("Invalid log level '{}', using 'info'", self.log_level);
                LevelFilter::Info
            }
        }
    }

    pub fn init_logger(&self) {
        env_logger::Builder::from_default_env()
            .filter_level(self.get_log_level())
            .format_timestamp_millis()
            .init();
    }

    /// Convert CLI config to a StorageConfig for the storage engine.
    pub fn to_storage_config(&self) -> Result<StorageConfig, String> {
        let config = StorageConfig::builder()
            .memtable_size_threshold(self.memtable_size_mb * 1024 * 1024)
            .sstable_block_size(self.block_size_kb * 1024)
            .max_level0_files(self.max_level0_files)
            .wal_segment_size(self.wal_segment_size_mb * 1024 * 1024)
            .bloom_false_positive_rate(self.bloom_fp_rate)
            .build()
            .map_err(|e| format!("invalid storage config: {e}"))?;
        Ok(config)
    }

    fn build_block_cache_config(&self) -> Result<BlockCacheConfig, String> {
        if self.sql_block_cache_auto && !self.sql_block_cache {
            return Err("--sql-block-cache-auto requires --sql-block-cache".to_string());
        }
        if !self.sql_block_cache {
            return Ok(BlockCacheConfig::default());
        }
        if self.sql_block_cache_auto {
            return Ok(BlockCacheConfig::auto_sized());
        }
        if self.sql_block_cache_mb == 0 {
            return Err(
                "--sql-block-cache-mb must be greater than zero when --sql-block-cache is enabled"
                    .to_string(),
            );
        }
        let bytes = self
            .sql_block_cache_mb
            .checked_mul(1024 * 1024)
            .ok_or_else(|| "--sql-block-cache-mb overflows usize".to_string())?;
        Ok(BlockCacheConfig::enabled(bytes))
    }

    pub fn to_sql_config(&self) -> Result<SqlConfig, String> {
        let backend = match self.sql_backend.to_lowercase().as_str() {
            "cf-lsm" => SqlStorageBackend::ColumnFamilyLsm,
            "btree" => SqlStorageBackend::PagedBTree,
            other => {
                return Err(format!(
                    "invalid --sql-backend '{other}' (expected 'cf-lsm' or 'btree')"
                ));
            }
        };
        if self.sql_group_commit_delay_us > 0 && !self.sql_group_commit {
            return Err("--sql-group-commit-delay-us requires --sql-group-commit".to_string());
        }
        let lsm = CfLsmConfig {
            background_maintenance: if self.sql_bg_maintenance {
                BackgroundMaintenanceConfig::enabled()
            } else {
                BackgroundMaintenanceConfig::default()
            },
            wal_preallocate: if self.sql_wal_prealloc {
                WalPreallocateConfig::enabled()
            } else {
                WalPreallocateConfig::default()
            },
            block_cache: self.build_block_cache_config()?,
            ..CfLsmConfig::default()
        };
        lsm.validate().map_err(|err| err.to_string())?;
        let group_commit = if self.sql_group_commit {
            let base = GroupCommitConfig::enabled();
            if self.sql_group_commit_delay_us > 0 {
                base.with_commit_delay(CommitDelayConfig::enabled(self.sql_group_commit_delay_us))
            } else {
                base
            }
        } else {
            GroupCommitConfig::default()
        };
        group_commit.validate().map_err(|err| err.to_string())?;
        let secondary_indexes = if self.sql_secondary_indexes {
            SecondaryIndexConfig::enabled()
        } else {
            SecondaryIndexConfig::default()
        };
        let binary_batch = if self.sql_binary_batch {
            BinaryBatchConfig::enabled()
        } else {
            BinaryBatchConfig::default()
        };
        Ok(SqlConfig {
            enabled: self.sql_mode,
            backend,
            lsm,
            group_commit,
            secondary_indexes,
            binary_batch,
        })
    }

    pub fn parse_raft_durability(&self) -> Result<DurabilityMode, String> {
        match self.raft_durability.to_lowercase().as_str() {
            "fsync" => Ok(DurabilityMode::Fsync),
            "quorum-mem" => Ok(DurabilityMode::QuorumMemory),
            other => Err(format!(
                "invalid --raft-durability '{other}' (expected 'fsync' or 'quorum-mem')"
            )),
        }
    }

    pub fn to_server_config(&self) -> Result<ServerConfig, String> {
        let cfg = ServerConfig {
            enabled: self.server_mode,
            listen_addr: self.server_bind.clone(),
            max_clients: self.server_max_clients,
            ..ServerConfig::default()
        };
        if cfg.enabled {
            cfg.validate().map_err(|err| err.to_string())?;
        }
        Ok(cfg)
    }

    pub fn parse_raft_peers(&self) -> Result<Vec<(u64, String)>, String> {
        let mut peers = Vec::new();
        for raw in self.raft_peers.split(',') {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let parts: Vec<&str> = trimmed.split(':').collect();
            if parts.len() != 3 {
                return Err(format!(
                    "invalid --raft-peers entry '{trimmed}' (expected id:host:port)"
                ));
            }
            let id = parts[0]
                .parse::<u64>()
                .map_err(|e| format!("invalid peer id in '{trimmed}': {e}"))?;
            if id == 0 {
                return Err(format!("peer id must be greater than zero in '{trimmed}'"));
            }
            let host = parts[1];
            if host.is_empty() {
                return Err(format!("peer host must be non-empty in '{trimmed}'"));
            }
            let port = parts[2]
                .parse::<u16>()
                .map_err(|e| format!("invalid peer port in '{trimmed}': {e}"))?;
            peers.push((id, format!("{host}:{port}")));
        }
        Ok(peers)
    }

    pub fn to_raft_sql_config(&self) -> Result<RaftSqlConfig, String> {
        if !(self.sql_mode && self.raft_mode) {
            return Ok(RaftSqlConfig::default());
        }
        if self.sql_group_commit_delay_us > 0 && !self.sql_group_commit {
            return Err("--sql-group-commit-delay-us requires --sql-group-commit".to_string());
        }
        let http_bind: SocketAddr = self
            .raft_http_bind
            .parse()
            .map_err(|e| format!("invalid --raft-http-bind '{}': {e}", self.raft_http_bind))?;
        let peers = self.parse_raft_peers()?;
        let lsm = CfLsmConfig {
            background_maintenance: if self.sql_bg_maintenance {
                BackgroundMaintenanceConfig::enabled()
            } else {
                BackgroundMaintenanceConfig::default()
            },
            wal_preallocate: if self.sql_wal_prealloc {
                WalPreallocateConfig::enabled()
            } else {
                WalPreallocateConfig::default()
            },
            block_cache: self.build_block_cache_config()?,
            ..CfLsmConfig::default()
        };
        let durability = self.parse_raft_durability()?;
        let wal = RaftWalConfig::enabled()
            .with_preallocate(self.sql_wal_prealloc)
            .with_durability(durability);
        let group_commit = if self.sql_group_commit {
            let base = GroupCommitConfig::enabled();
            if self.sql_group_commit_delay_us > 0 {
                base.with_commit_delay(CommitDelayConfig::enabled(self.sql_group_commit_delay_us))
            } else {
                base
            }
        } else {
            GroupCommitConfig::default()
        };
        if self.raft_async_checkpoint && !self.raft_single_wal {
            return Err("--raft-async-checkpoint requires --raft-single-wal".to_string());
        }
        let single_wal_apply = if self.raft_single_wal {
            let base = SingleWalApplyConfig::enabled();
            if self.raft_async_checkpoint {
                base.with_async_checkpoint(AsyncCheckpointConfig::enabled())
            } else {
                base
            }
        } else {
            SingleWalApplyConfig::default()
        };
        let secondary_indexes = if self.sql_secondary_indexes {
            SecondaryIndexConfig::enabled()
        } else {
            SecondaryIndexConfig::default()
        };
        let binary_batch = if self.sql_binary_batch {
            BinaryBatchConfig::enabled()
        } else {
            BinaryBatchConfig::default()
        };
        let default_read_consistency = if self.sql_read_local {
            ReadConsistency::LocalStale
        } else {
            ReadConsistency::Linearizable
        };
        let cfg = RaftSqlConfig {
            enabled: true,
            node_id: self.raft_node_id,
            http_bind,
            peers,
            lsm,
            wal,
            group_commit,
            single_wal_apply,
            secondary_indexes,
            binary_batch,
            binary_rpc: if self.raft_binary_rpc {
                BinaryRpcConfig::enabled()
            } else {
                BinaryRpcConfig::default()
            },
            default_read_consistency,
            ..RaftSqlConfig::default()
        };
        cfg.validate().map_err(|err| err.to_string())?;
        Ok(cfg)
    }

    /// Build a RaftNodeConfig from CLI flags.
    ///
    /// Returns `None` if `--raft-mode` is not set.
    pub fn to_raft_node_config(&self) -> Option<RaftNodeConfig> {
        if !self.raft_mode {
            return None;
        }
        let peers: Vec<(u64, String)> = self
            .raft_peers
            .split(',')
            .filter(|s| !s.is_empty())
            .filter_map(|s| {
                let parts: Vec<&str> = s.trim().split(':').collect();
                if parts.len() == 3 {
                    let id = parts[0].parse().ok()?;
                    let addr = format!("{}:{}", parts[1], parts[2]);
                    Some((id, addr))
                } else {
                    eprintln!(
                        "WARN: skipping invalid peer spec '{}' (expected id:host:port)",
                        s
                    );
                    None
                }
            })
            .collect();
        let http_bind = self
            .raft_http_bind
            .parse()
            .unwrap_or_else(|_| panic!("invalid --raft-http-bind: {}", self.raft_http_bind));
        let raft_dir = std::path::PathBuf::from(&self.data_dir).join("raft");
        Some(RaftNodeConfig {
            node_id: self.raft_node_id,
            peers,
            http_bind,
            raft_dir,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> Config {
        Config {
            log_level: "info".to_string(),
            verbose: false,
            data_dir: ".".to_string(),
            memtable_size_mb: 4,
            block_size_kb: 4,
            max_level0_files: 2,
            wal_segment_size_mb: 1,
            bloom_fp_rate: 0.01,
            raft_mode: false,
            raft_node_id: 1,
            raft_peers: String::new(),
            raft_http_bind: "127.0.0.1:21001".to_string(),
            raft_init: false,
            raft_single_wal: false,
            raft_async_checkpoint: false,
            raft_binary_rpc: false,
            raft_durability: "fsync".to_string(),
            sql_mode: false,
            sql_read_local: false,
            sql_backend: "cf-lsm".to_string(),
            sql_secondary_indexes: false,
            sql_binary_batch: false,
            sql_group_commit: false,
            sql_group_commit_delay_us: 0,
            sql_bg_maintenance: false,
            sql_wal_prealloc: false,
            sql_block_cache: false,
            sql_block_cache_mb: 256,
            sql_block_cache_auto: false,
            server_mode: false,
            server_bind: "127.0.0.1:6380".to_string(),
            server_max_clients: 128,
        }
    }

    #[test]
    fn test_log_level_parsing() {
        let config = Config {
            log_level: "debug".to_string(),
            ..test_config()
        };
        assert_eq!(config.get_log_level(), LevelFilter::Debug);
    }

    #[test]
    fn test_verbose_flag() {
        let config = Config {
            log_level: "info".to_string(),
            verbose: true,
            ..test_config()
        };
        assert_eq!(config.get_log_level(), LevelFilter::Debug);
    }

    #[test]
    fn test_to_storage_config_defaults() {
        let config = test_config();
        let storage_config = config.to_storage_config().unwrap();
        assert_eq!(storage_config.memtable_size_threshold, 4 * 1024 * 1024);
        assert_eq!(storage_config.sstable_block_size, 4096);
        assert_eq!(storage_config.max_level0_files, 2);
        assert_eq!(storage_config.wal_segment_size, 1024 * 1024);
        assert!((storage_config.bloom_false_positive_rate - 0.01).abs() < 1e-6);
    }

    #[test]
    fn test_to_storage_config_custom() {
        let config = Config {
            memtable_size_mb: 8,
            block_size_kb: 8,
            max_level0_files: 4,
            wal_segment_size_mb: 2,
            bloom_fp_rate: 0.001,
            ..test_config()
        };
        let storage_config = config.to_storage_config().unwrap();
        assert_eq!(storage_config.memtable_size_threshold, 8 * 1024 * 1024);
        assert_eq!(storage_config.sstable_block_size, 8 * 1024);
        assert_eq!(storage_config.max_level0_files, 4);
        assert_eq!(storage_config.wal_segment_size, 2 * 1024 * 1024);
        assert!((storage_config.bloom_false_positive_rate - 0.001).abs() < 1e-6);
    }

    #[test]
    fn test_to_storage_config_invalid_bloom_fp() {
        let config = Config {
            bloom_fp_rate: 1.0,
            ..test_config()
        };
        assert!(config.to_storage_config().is_err());
    }

    #[test]
    fn test_raft_config_returns_none_when_not_raft_mode() {
        let config = test_config();
        assert!(config.to_raft_node_config().is_none());
    }

    #[test]
    fn test_raft_config_parses_peers() {
        let config = Config {
            raft_mode: true,
            raft_node_id: 2,
            raft_peers: "3:127.0.0.1:21002,4:127.0.0.1:21003".to_string(),
            raft_http_bind: "127.0.0.1:21004".to_string(),
            ..test_config()
        };
        let raft_cfg = config.to_raft_node_config().expect("should return Some");
        assert_eq!(raft_cfg.node_id, 2);
        assert_eq!(
            raft_cfg.peers,
            vec![
                (3, "127.0.0.1:21002".to_string()),
                (4, "127.0.0.1:21003".to_string())
            ]
        );
        assert_eq!(raft_cfg.http_bind.port(), 21004);
    }

    #[test]
    fn test_sql_config_defaults_disabled() {
        let config = test_config();
        assert!(!config.sql_mode);
        let sql_config = config.to_sql_config().unwrap();
        assert!(!sql_config.enabled);
        assert_eq!(sql_config.backend, SqlStorageBackend::ColumnFamilyLsm);
    }

    #[test]
    fn test_sql_backend_parsing() {
        let btree = Config {
            sql_mode: true,
            sql_backend: "btree".to_string(),
            ..test_config()
        };
        let btree_cfg = btree.to_sql_config().unwrap();
        assert!(btree_cfg.enabled);
        assert_eq!(btree_cfg.backend, SqlStorageBackend::PagedBTree);

        let invalid = Config {
            sql_backend: "unknown".to_string(),
            ..test_config()
        };
        assert!(invalid.to_sql_config().is_err());
    }

    #[test]
    fn test_server_and_group_commit_defaults_fail_closed() {
        let config = test_config();
        let sql_cfg = config.to_sql_config().unwrap();
        assert!(!sql_cfg.group_commit.enabled);
        let server_cfg = config.to_server_config().unwrap();
        assert!(!server_cfg.enabled);

        let enabled = Config {
            sql_mode: true,
            sql_group_commit: true,
            server_mode: true,
            server_bind: "127.0.0.1:0".to_string(),
            server_max_clients: 16,
            ..test_config()
        };
        let enabled_sql = enabled.to_sql_config().unwrap();
        assert!(enabled_sql.group_commit.enabled);
        let enabled_server = enabled.to_server_config().unwrap();
        assert!(enabled_server.enabled);
        assert_eq!(enabled_server.listen_addr, "127.0.0.1:0");
        assert_eq!(enabled_server.max_clients, 16);

        let zero_clients = Config {
            server_mode: true,
            server_max_clients: 0,
            ..test_config()
        };
        assert!(zero_clients.to_server_config().is_err());

        let base_sql = test_config().to_sql_config().unwrap();
        assert!(!base_sql.lsm.background_maintenance.enabled);
        assert!(!base_sql.lsm.wal_preallocate.enabled);
        assert!(!base_sql.group_commit.commit_delay.enabled);
        assert_eq!(base_sql.group_commit.commit_delay.delay_us, 0);

        let delay_without_gc = Config {
            sql_mode: true,
            sql_group_commit_delay_us: 500,
            ..test_config()
        };
        assert!(delay_without_gc.to_sql_config().is_err());

        let tuned = Config {
            sql_mode: true,
            sql_group_commit: true,
            sql_group_commit_delay_us: 500,
            sql_bg_maintenance: true,
            sql_wal_prealloc: true,
            ..test_config()
        };
        let tuned_sql = tuned.to_sql_config().unwrap();
        assert!(tuned_sql.lsm.background_maintenance.enabled);
        assert!(tuned_sql.lsm.wal_preallocate.enabled);
        assert!(tuned_sql.group_commit.commit_delay.enabled);
        assert_eq!(tuned_sql.group_commit.commit_delay.delay_us, 500);
    }

    #[test]
    fn test_raft_sql_config_fail_closed_and_validation() {
        let disabled = test_config().to_raft_sql_config().unwrap();
        assert!(!disabled.enabled);

        let sql_only = Config {
            sql_mode: true,
            ..test_config()
        };
        assert!(!sql_only.to_raft_sql_config().unwrap().enabled);

        let raft_only = Config {
            raft_mode: true,
            ..test_config()
        };
        assert!(!raft_only.to_raft_sql_config().unwrap().enabled);

        let valid = Config {
            sql_mode: true,
            raft_mode: true,
            raft_node_id: 1,
            raft_peers: "2:127.0.0.1:21002,3:127.0.0.1:21003".to_string(),
            raft_http_bind: "127.0.0.1:21001".to_string(),
            sql_read_local: true,
            sql_group_commit: true,
            sql_group_commit_delay_us: 250,
            sql_bg_maintenance: true,
            sql_wal_prealloc: true,
            ..test_config()
        };
        let cfg = valid.to_raft_sql_config().unwrap();
        assert!(cfg.enabled);
        assert_eq!(cfg.node_id, 1);
        assert_eq!(cfg.peers.len(), 2);
        assert_eq!(cfg.default_read_consistency, ReadConsistency::LocalStale);
        assert!(cfg.lsm.background_maintenance.enabled);
        assert!(cfg.lsm.wal_preallocate.enabled);
        assert!(cfg.wal.preallocate_enabled);
        assert!(cfg.group_commit.enabled);
        assert_eq!(cfg.group_commit.commit_delay.delay_us, 250);

        let linearizable = Config {
            sql_mode: true,
            raft_mode: true,
            sql_read_local: false,
            ..test_config()
        };
        assert_eq!(
            linearizable
                .to_raft_sql_config()
                .unwrap()
                .default_read_consistency,
            ReadConsistency::Linearizable
        );

        let bad_bind = Config {
            sql_mode: true,
            raft_mode: true,
            raft_http_bind: "not-a-socket-addr".to_string(),
            ..test_config()
        };
        assert!(bad_bind.to_raft_sql_config().is_err());

        let bad_peer = Config {
            sql_mode: true,
            raft_mode: true,
            raft_peers: "badpeer".to_string(),
            ..test_config()
        };
        assert!(bad_peer.to_raft_sql_config().is_err());

        let bad_delay = Config {
            sql_mode: true,
            raft_mode: true,
            sql_group_commit_delay_us: 100,
            ..test_config()
        };
        assert!(bad_delay.to_raft_sql_config().is_err());
    }

    #[test]
    fn test_index_binary_single_wal_and_durability_flags() {
        let defaults = Config::try_parse_from(["ceredb"]).unwrap();
        assert!(!defaults.sql_secondary_indexes);
        assert!(!defaults.sql_binary_batch);
        assert!(!defaults.raft_single_wal);
        assert!(!defaults.raft_async_checkpoint);
        assert_eq!(defaults.raft_durability, "fsync");

        let sql_defaults = defaults.to_sql_config().unwrap();
        assert!(!sql_defaults.secondary_indexes.enabled);
        assert!(!sql_defaults.binary_batch.enabled);

        let raft_defaults = Config {
            sql_mode: true,
            raft_mode: true,
            ..test_config()
        }
        .to_raft_sql_config()
        .unwrap();
        assert!(!raft_defaults.secondary_indexes.enabled);
        assert!(!raft_defaults.binary_batch.enabled);
        assert!(!raft_defaults.single_wal_apply.enabled);
        assert!(!raft_defaults.single_wal_apply.async_checkpoint.enabled);
        assert_eq!(raft_defaults.wal.durability, DurabilityMode::Fsync);

        let enabled = Config {
            sql_mode: true,
            raft_mode: true,
            sql_secondary_indexes: true,
            sql_binary_batch: true,
            raft_single_wal: true,
            raft_async_checkpoint: true,
            raft_durability: "QUORUM-MEM".to_string(),
            ..test_config()
        };
        let enabled_sql = enabled.to_sql_config().unwrap();
        assert!(enabled_sql.secondary_indexes.enabled);
        assert!(enabled_sql.binary_batch.enabled);

        let enabled_raft = enabled.to_raft_sql_config().unwrap();
        assert!(enabled_raft.secondary_indexes.enabled);
        assert!(enabled_raft.binary_batch.enabled);
        assert!(enabled_raft.single_wal_apply.enabled);
        assert!(enabled_raft.single_wal_apply.async_checkpoint.enabled);
        assert_eq!(enabled_raft.wal.durability, DurabilityMode::QuorumMemory);

        let async_without_single_wal = Config {
            sql_mode: true,
            raft_mode: true,
            raft_async_checkpoint: true,
            ..test_config()
        };
        let err = async_without_single_wal.to_raft_sql_config().unwrap_err();
        assert!(err.contains("--raft-async-checkpoint requires --raft-single-wal"));

        let invalid = Config {
            sql_mode: true,
            raft_mode: true,
            raft_durability: "async".to_string(),
            ..test_config()
        };
        let err = invalid.to_raft_sql_config().unwrap_err();
        assert!(err.contains("invalid --raft-durability 'async'"));
    }

    #[test]
    fn test_block_cache_and_binary_rpc_flags() {
        let defaults = Config::try_parse_from(["ceredb"]).unwrap();
        assert!(!defaults.raft_binary_rpc);
        assert!(!defaults.sql_block_cache);
        assert_eq!(defaults.sql_block_cache_mb, 256);
        assert!(!defaults.sql_block_cache_auto);

        let sql_defaults = defaults.to_sql_config().unwrap();
        assert!(!sql_defaults.lsm.block_cache.enabled);
        assert!(!sql_defaults.lsm.block_cache.auto_size);

        let raft_defaults = Config {
            sql_mode: true,
            raft_mode: true,
            ..test_config()
        }
        .to_raft_sql_config()
        .unwrap();
        assert!(!raft_defaults.lsm.block_cache.enabled);
        assert!(!raft_defaults.lsm.block_cache.auto_size);
        assert!(!raft_defaults.binary_rpc.enabled);

        let fixed = Config::try_parse_from([
            "ceredb",
            "--sql-mode",
            "--sql-block-cache",
            "--sql-block-cache-mb",
            "128",
        ])
        .unwrap();
        let fixed_sql = fixed.to_sql_config().unwrap();
        assert!(fixed_sql.lsm.block_cache.enabled);
        assert!(!fixed_sql.lsm.block_cache.auto_size);
        assert_eq!(
            fixed_sql.lsm.block_cache.capacity_bytes,
            128 * 1024 * 1024
        );

        let auto = Config::try_parse_from([
            "ceredb",
            "--sql-mode",
            "--sql-block-cache",
            "--sql-block-cache-auto",
        ])
        .unwrap();
        let auto_sql = auto.to_sql_config().unwrap();
        assert!(auto_sql.lsm.block_cache.enabled);
        assert!(auto_sql.lsm.block_cache.auto_size);

        let auto_without_cache =
            Config::try_parse_from(["ceredb", "--sql-mode", "--sql-block-cache-auto"]).unwrap();
        assert!(auto_without_cache.to_sql_config().is_err());

        let zero_mb = Config::try_parse_from([
            "ceredb",
            "--sql-mode",
            "--sql-block-cache",
            "--sql-block-cache-mb",
            "0",
        ])
        .unwrap();
        assert!(zero_mb.to_sql_config().is_err());

        let bin_rpc = Config::try_parse_from([
            "ceredb",
            "--sql-mode",
            "--raft-mode",
            "--raft-binary-rpc",
        ])
        .unwrap();
        let bin_rpc_cfg = bin_rpc.to_raft_sql_config().unwrap();
        assert!(bin_rpc_cfg.binary_rpc.enabled);
    }
}
