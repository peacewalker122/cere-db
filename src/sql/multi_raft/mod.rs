use std::collections::BTreeMap;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::RwLock;
use tokio::task::JoinSet;

use crate::error::DBError;
use crate::sql::executor::QueryResult;
use crate::sql::raft::{RaftSqlConfig, RaftSqlDatabase, ReadConsistency};
use crate::sql::types::{BinaryAppendBatch, BinaryIndexFetch, BinaryRow};

const MULTI_RAFT_ROOT_MARKER: &str = "CEREDB-MULTI-RAFT-V1";
const MULTI_RAFT_MARKER_CONTENT: &[u8] = b"ceredb-multi-raft-v1\n";
const DEFAULT_LEADER_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const FOLLOWER_TIMEOUT_MIN_OFFSET_MS: u64 = 120;
const FOLLOWER_TIMEOUT_MAX_OFFSET_MS: u64 = 200;

#[derive(Debug, Clone)]
pub struct MultiRaftConfig {
    pub enabled: bool,
    pub shard_count: usize,
    pub replication_factor: usize,
    pub base_raft_config: RaftSqlConfig,
}

impl Default for MultiRaftConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            shard_count: 4,
            replication_factor: 3,
            base_raft_config: RaftSqlConfig::default(),
        }
    }
}

impl MultiRaftConfig {
    pub fn enabled(
        shard_count: usize,
        replication_factor: usize,
        base_raft_config: RaftSqlConfig,
    ) -> Self {
        Self {
            enabled: true,
            shard_count,
            replication_factor,
            base_raft_config,
        }
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if !self.enabled {
            return Err(DBError::StorageError(
                "multi-raft cluster is disabled".to_string(),
            ));
        }
        if self.shard_count < 1 {
            return Err(DBError::StorageError(
                "multi-raft shard_count must be at least 1".to_string(),
            ));
        }
        if self.replication_factor < 1 {
            return Err(DBError::StorageError(
                "multi-raft replication_factor must be at least 1".to_string(),
            ));
        }
        if !self.base_raft_config.enabled {
            return Err(DBError::StorageError(
                "multi-raft base_raft_config must be enabled".to_string(),
            ));
        }
        self.base_raft_config.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiRaftShardStatus {
    pub shard_id: usize,
    pub leader_node_id: Option<u64>,
    pub live_node_ids: Vec<u64>,
}

struct ShardGroup {
    shard_id: usize,
    nodes: RwLock<BTreeMap<u64, Arc<RaftSqlDatabase>>>,
    node_addrs: BTreeMap<u64, SocketAddr>,
    node_dirs: BTreeMap<u64, PathBuf>,
    members: BTreeMap<u64, String>,
}

pub struct MultiRaftCluster {
    config: MultiRaftConfig,
    shards: Vec<ShardGroup>,
}

impl MultiRaftCluster {
    pub async fn start(root: impl AsRef<Path>, config: MultiRaftConfig) -> Result<Self, DBError> {
        if !config.enabled {
            return Err(DBError::StorageError(
                "multi-raft cluster is disabled".to_string(),
            ));
        }
        config.validate()?;

        let root = root.as_ref();
        fs::create_dir_all(root)?;
        ensure_multi_raft_marker(root)?;

        let mut shards = Vec::with_capacity(config.shard_count);
        for shard_id in 0..config.shard_count {
            let shard = match start_shard_group(root, shard_id, &config).await {
                Ok(shard) => shard,
                Err(err) => {
                    let _ = shutdown_shard_groups(shards).await;
                    return Err(err);
                }
            };
            shards.push(shard);
        }

        let cluster = Self { config, shards };
        if let Err(err) = cluster.wait_all_leaders(DEFAULT_LEADER_WAIT_TIMEOUT).await {
            let _ = cluster.shutdown().await;
            return Err(err);
        }
        Ok(cluster)
    }

    pub fn shard_count(&self) -> usize {
        self.config.shard_count
    }

    pub fn replication_factor(&self) -> usize {
        self.config.replication_factor
    }

    pub fn shard_for_key(&self, shard_key: i64) -> usize {
        shard_key.rem_euclid(self.config.shard_count as i64) as usize
    }

    pub async fn execute_ddl_all_shards(&self, sql: &str) -> Result<(), DBError> {
        let mut join_set = JoinSet::new();
        for shard_id in 0..self.shards.len() {
            let node = self.select_node(shard_id).await?;
            let owned_sql = sql.to_string();
            join_set.spawn(async move {
                node.execute_async(&owned_sql).await.map(|_| ()).map_err(|err| {
                    DBError::StorageError(format!("shard {shard_id} DDL failed: {err}"))
                })
            });
        }
        while let Some(res) = join_set.join_next().await {
            let shard_res = res.map_err(|err| {
                DBError::StorageError(format!("multi-raft DDL task join failed: {err}"))
            })?;
            shard_res?;
        }
        Ok(())
    }

    pub async fn execute_on_shard(
        &self,
        shard_key: i64,
        sql: &str,
    ) -> Result<QueryResult, DBError> {
        let shard_id = self.shard_for_key(shard_key);
        let node = self.select_node(shard_id).await?;
        node.execute_async(sql).await
    }

    pub async fn execute_transaction_on_shard(
        &self,
        shard_key: i64,
        statements: &[&str],
    ) -> Result<Vec<QueryResult>, DBError> {
        let shard_id = self.shard_for_key(shard_key);
        let node = self.select_node(shard_id).await?;
        node.execute_transaction_async(statements).await
    }

    pub async fn append_binary_batch(
        &self,
        shard_key: i64,
        batch: BinaryAppendBatch,
    ) -> Result<usize, DBError> {
        let shard_id = self.shard_for_key(shard_key);
        let node = self.select_node(shard_id).await?;
        node.append_binary_batch_async(batch).await
    }

    pub async fn fetch_binary_indexed(
        &self,
        shard_key: i64,
        req: BinaryIndexFetch,
        consistency: ReadConsistency,
    ) -> Result<Vec<BinaryRow>, DBError> {
        let shard_id = self.shard_for_key(shard_key);
        let node = self.select_node(shard_id).await?;
        node.fetch_binary_indexed_async(req, consistency).await
    }

    pub async fn kill_physical_node(&self, node_id: u64) -> Result<(), DBError> {
        self.validate_node_id(node_id)?;
        let mut removed = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let mut guard = shard.nodes.write().await;
            if let Some(node) = guard.remove(&node_id) {
                removed.push(node);
            }
        }
        let mut first_err = None;
        for node in removed {
            if let Err(err) = node.shutdown().await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    pub async fn restart_physical_node(&self, node_id: u64) -> Result<(), DBError> {
        self.validate_node_id(node_id)?;
        for shard in &self.shards {
            {
                let guard = shard.nodes.read().await;
                if guard.contains_key(&node_id) {
                    continue;
                }
            }
            let addr = shard.node_addrs.get(&node_id).copied().ok_or_else(|| {
                DBError::StorageError(format!(
                    "missing saved address for shard {} node {node_id}",
                    shard.shard_id
                ))
            })?;
            let dir = shard.node_dirs.get(&node_id).ok_or_else(|| {
                DBError::StorageError(format!(
                    "missing saved directory for shard {} node {node_id}",
                    shard.shard_id
                ))
            })?;
            let peers: Vec<(u64, String)> = shard
                .members
                .iter()
                .map(|(id, peer_addr)| (*id, peer_addr.clone()))
                .collect();
            let node_cfg = build_node_config(
                &self.config.base_raft_config,
                shard.shard_id,
                self.config.replication_factor,
                node_id,
                addr,
                peers,
            );
            let reopened = Arc::new(RaftSqlDatabase::open(dir, node_cfg).await?);
            let mut guard = shard.nodes.write().await;
            guard.insert(node_id, reopened);
        }
        self.wait_all_leaders(DEFAULT_LEADER_WAIT_TIMEOUT).await
    }

    pub async fn shard_statuses(&self) -> Vec<MultiRaftShardStatus> {
        let mut statuses = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let live_nodes: Vec<(u64, Arc<RaftSqlDatabase>)> = {
                let guard = shard.nodes.read().await;
                guard
                    .iter()
                    .map(|(id, node)| (*id, Arc::clone(node)))
                    .collect()
            };
            let live_node_ids: Vec<u64> = live_nodes.iter().map(|(id, _)| *id).collect();
            let mut leader_node_id = None;
            for (_, node) in &live_nodes {
                if let Some(leader) = node.current_leader().await
                    && live_node_ids.contains(&leader)
                {
                    leader_node_id = Some(leader);
                    break;
                }
            }
            statuses.push(MultiRaftShardStatus {
                shard_id: shard.shard_id,
                leader_node_id,
                live_node_ids,
            });
        }
        statuses
    }

    pub async fn verify_all_shards(&self) -> Result<(), DBError> {
        for shard in &self.shards {
            let live_nodes: Vec<Arc<RaftSqlDatabase>> = {
                let guard = shard.nodes.read().await;
                guard.values().cloned().collect()
            };
            if live_nodes.is_empty() {
                return Err(DBError::StorageError(format!(
                    "shard {} has no live nodes to verify",
                    shard.shard_id
                )));
            }
            for node in live_nodes {
                node.verify_local_storage()?;
            }
        }
        Ok(())
    }

    pub async fn wait_all_leaders(&self, timeout: Duration) -> Result<(), DBError> {
        let deadline = tokio::time::Instant::now() + timeout;
        for shard in &self.shards {
            loop {
                let live_nodes: BTreeMap<u64, Arc<RaftSqlDatabase>> = {
                    let guard = shard.nodes.read().await;
                    guard
                        .iter()
                        .map(|(id, node)| (*id, Arc::clone(node)))
                        .collect()
                };
                if live_nodes.is_empty() {
                    return Err(DBError::StorageError(format!(
                        "shard {} has no live nodes",
                        shard.shard_id
                    )));
                }
                let mut found_live_leader = false;
                for node in live_nodes.values() {
                    if let Some(leader_id) = node.current_leader().await
                        && live_nodes.contains_key(&leader_id)
                    {
                        found_live_leader = true;
                        break;
                    }
                }
                if found_live_leader {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(DBError::StorageError(format!(
                        "shard {} timed out waiting for live leader",
                        shard.shard_id
                    )));
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        Ok(())
    }

    pub async fn shutdown(self) -> Result<(), DBError> {
        shutdown_shard_groups(self.shards).await
    }

    fn validate_node_id(&self, node_id: u64) -> Result<(), DBError> {
        if node_id == 0 || node_id > self.config.replication_factor as u64 {
            return Err(DBError::StorageError(format!(
                "invalid physical node_id {node_id}; expected 1..={}",
                self.config.replication_factor
            )));
        }
        Ok(())
    }

    async fn select_node(&self, shard_id: usize) -> Result<Arc<RaftSqlDatabase>, DBError> {
        let shard = self.shards.get(shard_id).ok_or_else(|| {
            DBError::StorageError(format!("invalid shard_id {shard_id}"))
        })?;
        let live_nodes: BTreeMap<u64, Arc<RaftSqlDatabase>> = {
            let guard = shard.nodes.read().await;
            guard
                .iter()
                .map(|(id, node)| (*id, Arc::clone(node)))
                .collect()
        };
        if live_nodes.is_empty() {
            return Err(DBError::StorageError(format!(
                "shard {shard_id} has no live nodes"
            )));
        }
        for node in live_nodes.values() {
            if let Some(leader_id) = node.current_leader().await
                && let Some(leader_node) = live_nodes.get(&leader_id)
            {
                return Ok(Arc::clone(leader_node));
            }
        }
        live_nodes.values().next().cloned().ok_or_else(|| {
            DBError::StorageError(format!("shard {shard_id} has no live nodes"))
        })
    }
}

async fn start_shard_group(
    root: &Path,
    shard_id: usize,
    config: &MultiRaftConfig,
) -> Result<ShardGroup, DBError> {
    let shard_dir = root.join(format!("shard-{shard_id}"));
    let mut node_addrs = BTreeMap::new();
    let mut node_dirs = BTreeMap::new();
    let mut members = BTreeMap::new();

    for node_id in 1..=(config.replication_factor as u64) {
        let addr = allocate_loopback_addr()?;
        let dir = shard_dir.join(format!("node-{node_id}"));
        node_addrs.insert(node_id, addr);
        node_dirs.insert(node_id, dir);
        members.insert(node_id, addr.to_string());
    }

    let peers: Vec<(u64, String)> = members
        .iter()
        .map(|(id, addr)| (*id, addr.clone()))
        .collect();

    let mut nodes = BTreeMap::new();
    for node_id in 1..=(config.replication_factor as u64) {
        let addr = match node_addrs.get(&node_id).copied() {
            Some(addr) => addr,
            None => {
                let _ = shutdown_node_map(nodes).await;
                return Err(DBError::StorageError(format!(
                    "missing allocated address for shard {shard_id} node {node_id}"
                )));
            }
        };
        let dir = match node_dirs.get(&node_id) {
            Some(dir) => dir,
            None => {
                let _ = shutdown_node_map(nodes).await;
                return Err(DBError::StorageError(format!(
                    "missing directory for shard {shard_id} node {node_id}"
                )));
            }
        };
        let node_cfg = build_node_config(
            &config.base_raft_config,
            shard_id,
            config.replication_factor,
            node_id,
            addr,
            peers.clone(),
        );
        let db = match RaftSqlDatabase::open(dir, node_cfg).await {
            Ok(db) => Arc::new(db),
            Err(err) => {
                let _ = shutdown_node_map(nodes).await;
                return Err(err);
            }
        };
        nodes.insert(node_id, db);
    }

    let preferred_node_id = preferred_leader_node_id(shard_id, config.replication_factor);
    let init_node = match nodes.get(&preferred_node_id) {
        Some(node) => Arc::clone(node),
        None => {
            let _ = shutdown_node_map(nodes).await;
            return Err(DBError::StorageError(format!(
                "missing preferred leader node {preferred_node_id} for shard {shard_id}"
            )));
        }
    };
    if let Err(err) = init_node.initialize_cluster(members.clone()).await {
        let _ = shutdown_node_map(nodes).await;
        return Err(err);
    }

    Ok(ShardGroup {
        shard_id,
        nodes: RwLock::new(nodes),
        node_addrs,
        node_dirs,
        members,
    })
}

fn preferred_leader_node_id(shard_id: usize, replication_factor: usize) -> u64 {
    ((shard_id % replication_factor) + 1) as u64
}

fn build_node_config(
    base: &RaftSqlConfig,
    shard_id: usize,
    replication_factor: usize,
    node_id: u64,
    http_bind: SocketAddr,
    peers: Vec<(u64, String)>,
) -> RaftSqlConfig {
    let mut cfg = base.clone();
    cfg.enabled = true;
    cfg.node_id = node_id;
    cfg.http_bind = http_bind;
    cfg.peers = peers;
    if node_id != preferred_leader_node_id(shard_id, replication_factor) {
        cfg.election_timeout_min_ms = cfg
            .election_timeout_min_ms
            .saturating_add(FOLLOWER_TIMEOUT_MIN_OFFSET_MS);
        cfg.election_timeout_max_ms = cfg
            .election_timeout_max_ms
            .saturating_add(FOLLOWER_TIMEOUT_MAX_OFFSET_MS);
    }
    cfg
}

fn allocate_loopback_addr() -> Result<SocketAddr, DBError> {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let addr = listener.local_addr()?;
    drop(listener);
    Ok(addr)
}

fn ensure_multi_raft_marker(root: &Path) -> Result<(), DBError> {
    let marker_path = root.join(MULTI_RAFT_ROOT_MARKER);
    if marker_path.exists() {
        let existing = fs::read(&marker_path)?;
        if existing != MULTI_RAFT_MARKER_CONTENT {
            return Err(DBError::Corrupted(
                "unexpected CEREDB-MULTI-RAFT-V1 marker content".to_string(),
            ));
        }
        return Ok(());
    }
    fs::write(&marker_path, MULTI_RAFT_MARKER_CONTENT)?;
    Ok(())
}

async fn shutdown_node_map(nodes: BTreeMap<u64, Arc<RaftSqlDatabase>>) -> Result<(), DBError> {
    let mut first_err = None;
    for (_, node) in nodes {
        if let Err(err) = node.shutdown().await
            && first_err.is_none()
        {
            first_err = Some(err);
        }
    }
    first_err.map_or(Ok(()), Err)
}

async fn shutdown_shard_groups(shards: Vec<ShardGroup>) -> Result<(), DBError> {
    let mut first_err = None;
    for shard in shards {
        let nodes = {
            let mut guard = shard.nodes.write().await;
            std::mem::take(&mut *guard)
        };
        if let Err(err) = shutdown_node_map(nodes).await
            && first_err.is_none()
        {
            first_err = Some(err);
        }
    }
    first_err.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::executor::{BinaryBatchConfig, GroupCommitConfig, SecondaryIndexConfig};
    use crate::sql::raft::SingleWalApplyConfig;
    use crate::sql::types::SqlValue;
    use crate::storage::raft_wal::{DurabilityMode, RaftWalConfig};
    use tempfile::TempDir;

    fn test_base_raft_config() -> RaftSqlConfig {
        let mut cfg = RaftSqlConfig::enabled(1, SocketAddr::from(([127, 0, 0, 1], 0)), Vec::new());
        cfg.single_wal_apply = SingleWalApplyConfig::enabled();
        cfg.secondary_indexes = SecondaryIndexConfig::enabled();
        cfg.binary_batch = BinaryBatchConfig::enabled();
        cfg.wal = RaftWalConfig::enabled().with_durability(DurabilityMode::QuorumMemory);
        cfg.group_commit = GroupCommitConfig::enabled();
        cfg.heartbeat_interval_ms = 40;
        cfg.election_timeout_min_ms = 120;
        cfg.election_timeout_max_ms = 240;
        cfg
    }

    #[tokio::test]
    async fn multi_raft_default_config_fails_closed_without_creating_dir() {
        let parent = TempDir::new().expect("tempdir");
        let target = parent.path().join("must-not-exist");
        let cfg = MultiRaftConfig::default();
        assert!(!cfg.enabled);
        let err = MultiRaftCluster::start(&target, cfg)
            .await
            .err()
            .expect("disabled multi-raft config must fail");
        assert!(matches!(err, DBError::StorageError(_)));
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn four_shard_three_node_multi_raft_parallel_binary_failover_and_restart() {
        let root = TempDir::new().expect("tempdir");
        let cfg = MultiRaftConfig::enabled(4, 3, test_base_raft_config());
        let cluster = Arc::new(
            MultiRaftCluster::start(root.path(), cfg)
                .await
                .expect("start multi-raft cluster"),
        );

        assert_eq!(cluster.shard_count(), 4);
        assert_eq!(cluster.replication_factor(), 3);
        assert!(root.path().join(MULTI_RAFT_ROOT_MARKER).exists());

        let initial_statuses = cluster.shard_statuses().await;
        assert_eq!(initial_statuses.len(), 4);
        for status in &initial_statuses {
            assert!(status.leader_node_id.is_some());
            assert_eq!(status.live_node_ids, vec![1, 2, 3]);
        }

        cluster
            .execute_ddl_all_shards(
                "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key BIGINT NOT NULL, txid BIGINT NOT NULL, payload TEXT)",
            )
            .await
            .expect("create table on all shards");
        cluster
            .execute_ddl_all_shards(
                "CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)",
            )
            .await
            .expect("create index on all shards");

        let mut writers = JoinSet::new();
        for shard_key in 0i64..4 {
            let cluster_ref = Arc::clone(&cluster);
            writers.spawn(async move {
                let rows = (0i64..5)
                    .map(|idx| BinaryRow {
                        values: vec![
                            SqlValue::BigInt(shard_key * 100 + idx),
                            SqlValue::BigInt(shard_key),
                            SqlValue::BigInt(10 + idx),
                            SqlValue::Text(format!("msg-{shard_key}-{idx}")),
                        ],
                    })
                    .collect();
                let batch = BinaryAppendBatch {
                    table: "outbox".to_string(),
                    rows,
                };
                cluster_ref.append_binary_batch(shard_key, batch).await
            });
        }
        while let Some(res) = writers.join_next().await {
            assert_eq!(res.expect("writer join").expect("append batch"), 5);
        }

        for shard_key in 0i64..4 {
            let fetch = BinaryIndexFetch {
                table: "outbox".to_string(),
                index_name: "idx_outbox_poll".to_string(),
                prefix_values: vec![SqlValue::BigInt(shard_key)],
                after_cursor: Vec::new(),
                limit: 10,
            };
            let linear = cluster
                .fetch_binary_indexed(shard_key, fetch.clone(), ReadConsistency::Linearizable)
                .await
                .expect("linearizable fetch");
            assert_eq!(linear.len(), 5);

            let stale = cluster
                .fetch_binary_indexed(shard_key, fetch, ReadConsistency::LocalStale)
                .await
                .expect("local stale fetch");
            assert_eq!(stale.len(), 5);
        }

        cluster
            .kill_physical_node(1)
            .await
            .expect("kill physical node 1");
        cluster
            .wait_all_leaders(Duration::from_secs(10))
            .await
            .expect("wait leaders after node 1 kill");

        let degraded_statuses = cluster.shard_statuses().await;
        for status in &degraded_statuses {
            assert_eq!(status.live_node_ids, vec![2, 3]);
            assert!(status.leader_node_id.is_some());
            assert_ne!(status.leader_node_id, Some(1));
        }

        for shard_key in 0i64..4 {
            let batch = BinaryAppendBatch {
                table: "outbox".to_string(),
                rows: vec![BinaryRow {
                    values: vec![
                        SqlValue::BigInt(shard_key * 100 + 99),
                        SqlValue::BigInt(shard_key),
                        SqlValue::BigInt(99),
                        SqlValue::Text(format!("after-kill-{shard_key}")),
                    ],
                }],
            };
            assert_eq!(
                cluster
                    .append_binary_batch(shard_key, batch)
                    .await
                    .expect("append after kill"),
                1
            );
        }

        cluster
            .restart_physical_node(1)
            .await
            .expect("restart physical node 1");
        let recovered_statuses = cluster.shard_statuses().await;
        for status in &recovered_statuses {
            assert_eq!(status.live_node_ids, vec![1, 2, 3]);
            assert!(status.leader_node_id.is_some());
        }

        cluster
            .verify_all_shards()
            .await
            .expect("verify all shards");

        let owned_cluster = Arc::try_unwrap(cluster)
            .ok()
            .expect("single owner of cluster");
        owned_cluster.shutdown().await.expect("shutdown cluster");
    }
}
