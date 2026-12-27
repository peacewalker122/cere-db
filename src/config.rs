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

fn toggle<T: Default>(enabled: bool, make: fn() -> T) -> T {
    if enabled { make() } else { T::default() }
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

    fn build_lsm_config(&self) -> Result<CfLsmConfig, String> {
        Ok(CfLsmConfig {
            background_maintenance: toggle(
                self.sql_bg_maintenance,
                BackgroundMaintenanceConfig::enabled,
            ),
            wal_preallocate: toggle(self.sql_wal_prealloc, WalPreallocateConfig::enabled),
            block_cache: self.build_block_cache_config()?,
            ..CfLsmConfig::default()
        })
    }

    fn build_group_commit_config(&self) -> Result<GroupCommitConfig, String> {
        if self.sql_group_commit_delay_us > 0 && !self.sql_group_commit {
            return Err("--sql-group-commit-delay-us requires --sql-group-commit".to_string());
        }
        if !self.sql_group_commit {
            return Ok(GroupCommitConfig::default());
        }
        let base = GroupCommitConfig::enabled();
        Ok(if self.sql_group_commit_delay_us > 0 {
            base.with_commit_delay(CommitDelayConfig::enabled(self.sql_group_commit_delay_us))
        } else {
            base
        })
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
        let lsm = self.build_lsm_config()?;
        lsm.validate().map_err(|err| err.to_string())?;
        let group_commit = self.build_group_commit_config()?;
        group_commit.validate().map_err(|err| err.to_string())?;
        Ok(SqlConfig {
            enabled: self.sql_mode,
            backend,
            lsm,
            group_commit,
            secondary_indexes: toggle(self.sql_secondary_indexes, SecondaryIndexConfig::enabled),
            binary_batch: toggle(self.sql_binary_batch, BinaryBatchConfig::enabled),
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
        let group_commit = self.build_group_commit_config()?;
        let http_bind: SocketAddr = self
            .raft_http_bind
            .parse()
            .map_err(|e| format!("invalid --raft-http-bind '{}': {e}", self.raft_http_bind))?;
        let peers = self.parse_raft_peers()?;
        let lsm = self.build_lsm_config()?;
        let wal = RaftWalConfig::enabled()
            .with_preallocate(self.sql_wal_prealloc)
            .with_durability(self.parse_raft_durability()?);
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
            secondary_indexes: toggle(self.sql_secondary_indexes, SecondaryIndexConfig::enabled),
            binary_batch: toggle(self.sql_binary_batch, BinaryBatchConfig::enabled),
            binary_rpc: toggle(self.raft_binary_rpc, BinaryRpcConfig::enabled),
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
        parse_cli(&[])
    }

    fn parse_cli(args: &[&str]) -> Config {
        Config::try_parse_from(std::iter::once("ceredb").chain(args.iter().copied())).unwrap()
    }

    #[test]
    fn test_log_level_and_storage_config() {
        for (args, expected) in [
            (&["--log-level", "debug"][..], LevelFilter::Debug),
            (&["--log-level", "info", "--verbose"][..], LevelFilter::Debug),
        ] {
            assert_eq!(parse_cli(args).get_log_level(), expected);
        }

        for (cfg, memtable_mb, block_kb, max_l0, wal_mb, fp) in [
            (test_config(), 4, 4, 2, 1, 0.01),
            (
                Config {
                    memtable_size_mb: 8,
                    block_size_kb: 8,
                    max_level0_files: 4,
                    wal_segment_size_mb: 2,
                    bloom_fp_rate: 0.001,
                    ..test_config()
                },
                8,
                8,
                4,
                2,
                0.001,
            ),
        ] {
            let storage = cfg.to_storage_config().unwrap();
            assert_eq!(storage.memtable_size_threshold, memtable_mb * 1024 * 1024);
            assert_eq!(storage.sstable_block_size, block_kb * 1024);
            assert_eq!(storage.max_level0_files, max_l0);
            assert_eq!(storage.wal_segment_size, wal_mb * 1024 * 1024);
            assert!((storage.bloom_false_positive_rate - fp).abs() < 1e-6);
        }

        let invalid_fp = Config {
            bloom_fp_rate: 1.0,
            ..test_config()
        };
        assert!(invalid_fp.to_storage_config().is_err());
    }

    #[test]
    fn test_raft_node_config() {
        assert!(test_config().to_raft_node_config().is_none());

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
    fn test_sql_and_server_config_flags() {
        let defaults = test_config();
        assert!(!defaults.sql_mode);
        assert!(!defaults.sql_secondary_indexes);
        assert!(!defaults.sql_binary_batch);
        assert!(!defaults.raft_single_wal);
        assert!(!defaults.raft_async_checkpoint);
        assert!(!defaults.raft_binary_rpc);
        assert!(!defaults.sql_block_cache);
        assert_eq!(defaults.sql_block_cache_mb, 256);
        assert!(!defaults.sql_block_cache_auto);
        assert_eq!(defaults.raft_durability, "fsync");

        let sql_defaults = defaults.to_sql_config().unwrap();
        assert!(!sql_defaults.enabled);
        assert_eq!(sql_defaults.backend, SqlStorageBackend::ColumnFamilyLsm);
        assert!(!sql_defaults.group_commit.enabled);
        assert!(!sql_defaults.lsm.background_maintenance.enabled);
        assert!(!sql_defaults.lsm.wal_preallocate.enabled);
        assert!(!sql_defaults.lsm.block_cache.enabled);
        assert!(!sql_defaults.lsm.block_cache.auto_size);
        assert!(!sql_defaults.group_commit.commit_delay.enabled);
        assert_eq!(sql_defaults.group_commit.commit_delay.delay_us, 0);
        assert!(!sql_defaults.secondary_indexes.enabled);
        assert!(!sql_defaults.binary_batch.enabled);
        assert!(!defaults.to_server_config().unwrap().enabled);

        let btree_cfg = Config {
            sql_mode: true,
            sql_backend: "btree".to_string(),
            ..test_config()
        }
        .to_sql_config()
        .unwrap();
        assert!(btree_cfg.enabled);
        assert_eq!(btree_cfg.backend, SqlStorageBackend::PagedBTree);

        let enabled = Config {
            sql_mode: true,
            sql_group_commit: true,
            sql_group_commit_delay_us: 500,
            sql_bg_maintenance: true,
            sql_wal_prealloc: true,
            sql_secondary_indexes: true,
            sql_binary_batch: true,
            server_mode: true,
            server_bind: "127.0.0.1:0".to_string(),
            server_max_clients: 16,
            ..test_config()
        };
        let enabled_sql = enabled.to_sql_config().unwrap();
        assert!(enabled_sql.group_commit.enabled);
        assert!(enabled_sql.lsm.background_maintenance.enabled);
        assert!(enabled_sql.lsm.wal_preallocate.enabled);
        assert!(enabled_sql.group_commit.commit_delay.enabled);
        assert_eq!(enabled_sql.group_commit.commit_delay.delay_us, 500);
        assert!(enabled_sql.secondary_indexes.enabled);
        assert!(enabled_sql.binary_batch.enabled);
        let enabled_server = enabled.to_server_config().unwrap();
        assert!(enabled_server.enabled);
        assert_eq!(enabled_server.listen_addr, "127.0.0.1:0");
        assert_eq!(enabled_server.max_clients, 16);

        let fixed_sql = parse_cli(&[
            "--sql-mode",
            "--sql-block-cache",
            "--sql-block-cache-mb",
            "128",
        ])
        .to_sql_config()
        .unwrap();
        assert!(fixed_sql.lsm.block_cache.enabled);
        assert!(!fixed_sql.lsm.block_cache.auto_size);
        assert_eq!(fixed_sql.lsm.block_cache.capacity_bytes, 128 * 1024 * 1024);

        let auto_sql = parse_cli(&["--sql-mode", "--sql-block-cache", "--sql-block-cache-auto"])
            .to_sql_config()
            .unwrap();
        assert!(auto_sql.lsm.block_cache.enabled);
        assert!(auto_sql.lsm.block_cache.auto_size);

        for invalid in [
            &["--sql-backend", "unknown"][..],
            &["--sql-mode", "--sql-group-commit-delay-us", "500"][..],
            &["--sql-mode", "--sql-block-cache-auto"][..],
            &[
                "--sql-mode",
                "--sql-block-cache",
                "--sql-block-cache-mb",
                "0",
            ][..],
        ] {
            assert!(parse_cli(invalid).to_sql_config().is_err(), "args: {invalid:?}");
        }
        assert!(
            parse_cli(&["--server-mode", "--server-max-clients", "0"])
                .to_server_config()
                .is_err()
        );
    }

    #[test]
    fn test_raft_sql_config_flags() {
        for args in [
            &[][..],
            &["--sql-mode"][..],
            &["--raft-mode"][..],
        ] {
            assert!(!parse_cli(args).to_raft_sql_config().unwrap().enabled);
        }

        let raft_defaults = parse_cli(&["--sql-mode", "--raft-mode"])
            .to_raft_sql_config()
            .unwrap();
        assert_eq!(
            raft_defaults.default_read_consistency,
            ReadConsistency::Linearizable
        );
        assert!(!raft_defaults.secondary_indexes.enabled);
        assert!(!raft_defaults.binary_batch.enabled);
        assert!(!raft_defaults.single_wal_apply.enabled);
        assert!(!raft_defaults.single_wal_apply.async_checkpoint.enabled);
        assert!(!raft_defaults.lsm.block_cache.enabled);
        assert!(!raft_defaults.lsm.block_cache.auto_size);
        assert!(!raft_defaults.binary_rpc.enabled);
        assert_eq!(raft_defaults.wal.durability, DurabilityMode::Fsync);

        let enabled = Config {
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
            sql_secondary_indexes: true,
            sql_binary_batch: true,
            raft_single_wal: true,
            raft_async_checkpoint: true,
            raft_binary_rpc: true,
            raft_durability: "QUORUM-MEM".to_string(),
            ..test_config()
        }
        .to_raft_sql_config()
        .unwrap();
        assert!(enabled.enabled);
        assert_eq!(enabled.node_id, 1);
        assert_eq!(enabled.peers.len(), 2);
        assert_eq!(enabled.default_read_consistency, ReadConsistency::LocalStale);
        assert!(enabled.lsm.background_maintenance.enabled);
        assert!(enabled.lsm.wal_preallocate.enabled);
        assert!(enabled.wal.preallocate_enabled);
        assert!(enabled.group_commit.enabled);
        assert_eq!(enabled.group_commit.commit_delay.delay_us, 250);
        assert!(enabled.secondary_indexes.enabled);
        assert!(enabled.binary_batch.enabled);
        assert!(enabled.single_wal_apply.enabled);
        assert!(enabled.single_wal_apply.async_checkpoint.enabled);
        assert!(enabled.binary_rpc.enabled);
        assert_eq!(enabled.wal.durability, DurabilityMode::QuorumMemory);

        for (args, expected_substr) in [
            (
                &["--sql-mode", "--raft-mode", "--raft-http-bind", "not-a-socket-addr"][..],
                "invalid --raft-http-bind",
            ),
            (
                &["--sql-mode", "--raft-mode", "--raft-peers", "badpeer"][..],
                "invalid --raft-peers",
            ),
            (
                &["--sql-mode", "--raft-mode", "--sql-group-commit-delay-us", "100"][..],
                "--sql-group-commit-delay-us requires --sql-group-commit",
            ),
            (
                &["--sql-mode", "--raft-mode", "--raft-async-checkpoint"][..],
                "--raft-async-checkpoint requires --raft-single-wal",
            ),
            (
                &["--sql-mode", "--raft-mode", "--raft-durability", "async"][..],
                "invalid --raft-durability 'async'",
            ),
        ] {
            let err = parse_cli(args).to_raft_sql_config().unwrap_err();
            assert!(
                err.contains(expected_substr),
                "expected '{expected_substr}' in '{err}' for {args:?}"
            );
        }
    }
}
