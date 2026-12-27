use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use openraft::error::{CheckIsLeaderError, RaftError};
use openraft::{AsyncRuntime, BasicNode, Raft, ServerState, SnapshotPolicy};

use crate::error::DBError;
use crate::sim::network::{
    SimFaultConfig, SimForwardHandler, SimNetwork, SimNetworkMetrics, SimRaftTypeConfig,
    sim_node_addr,
};
use crate::sim::runtime::{
    SimConfig, SimRuntime, SimWorld, TRACE_CHECKPOINT, TRACE_CRASH, TRACE_RESTART,
};
use crate::sql::catalog::Catalog;
use crate::sql::executor::{
    QueryResult, SqlCommitMetrics, execute_binary_index_fetch, execute_read_statement,
    is_ddl_statement,
};
use crate::sql::parser::{SqlStatement, parse_sql, parse_sql_batch};
use crate::sql::raft::state_machine::SqlRaftStateMachine;
use crate::sql::raft::types::{
    ForwardPayload, ForwardRequest, ForwardResponse, RaftSqlRequest, RaftSqlResponse,
    ReadConsistency,
};
use crate::sql::storage_backend::{SqlStorageStats, SqlStore};
use crate::sql::types::{BinaryAppendBatch, BinaryIndexFetch, BinaryRow};
use crate::storage::cf_lsm::{
    AsyncCheckpointConfig, BlockCacheConfig, BlockCacheMetrics, CfLsmConfig, CfLsmStore,
    ClockRingBlockCache, ExternalWalConfig, FaultInjectingBlockCache, SstableBlockCache,
};
use crate::storage::raft_wal::{DurabilityMode, RaftWalConfig, SegmentedRaftLogStore};

const ELECTION_SLICE_MS: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashFault {
    CleanDrop,
    TornRaftWalTail { extra_bytes: usize },
    CorruptSstableByte,
}

impl CrashFault {
    fn trace_code(self) -> u64 {
        match self {
            Self::CleanDrop => 0,
            Self::TornRaftWalTail { extra_bytes } => 1_000_000u64.saturating_add(extra_bytes as u64),
            Self::CorruptSstableByte => 2,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SimClusterConfig {
    pub node_count: usize,
    pub faults: SimFaultConfig,
    pub durability: DurabilityMode,
    pub memtable_size_threshold: usize,
    pub block_cache_bytes: usize,
    pub snapshot_logs_since_last: u64,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub max_forward_hops: u8,
    pub max_pending_checkpoints: usize,
    pub op_timeout_ms: u64,
}

impl Default for SimClusterConfig {
    fn default() -> Self {
        Self {
            node_count: 3,
            faults: SimFaultConfig::reliable(),
            durability: DurabilityMode::Fsync,
            memtable_size_threshold: 4096,
            block_cache_bytes: 1024 * 1024,
            snapshot_logs_since_last: 500,
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            heartbeat_interval_ms: 50,
            max_forward_hops: 3,
            max_pending_checkpoints: 2,
            op_timeout_ms: 1_500,
        }
    }
}

struct SimNode {
    node_id: u64,
    dir: PathBuf,
    raft: Raft<SimRaftTypeConfig>,
    log_store: SegmentedRaftLogStore<SimRaftTypeConfig>,
    store: Arc<RwLock<SqlStore>>,
    state_machine: SqlRaftStateMachine<SimRaftTypeConfig>,
    cache: Arc<FaultInjectingBlockCache<ClockRingBlockCache>>,
}

struct SimForwardContext {
    node_id: u64,
    raft: Raft<SimRaftTypeConfig>,
    store: Arc<RwLock<SqlStore>>,
    network: SimNetwork,
    max_forward_hops: u8,
}

pub struct SimCluster {
    world: SimWorld,
    network: SimNetwork,
    config: SimClusterConfig,
    root_dir: PathBuf,
    node_ids: Vec<u64>,
    nodes: BTreeMap<u64, SimNode>,
    observed_leaders: BTreeMap<u64, u64>,
    corrupt_on_restart: BTreeSet<u64>,
}

impl SimCluster {
    pub fn start(
        root_dir: impl AsRef<Path>,
        sim_config: SimConfig,
        cluster_config: SimClusterConfig,
    ) -> Result<Self, DBError> {
        if cluster_config.node_count == 0 {
            return Err(DBError::StorageError(
                "simulation cluster requires node_count >= 1".to_string(),
            ));
        }
        if cluster_config.op_timeout_ms == 0 {
            return Err(DBError::StorageError(
                "simulation cluster requires op_timeout_ms >= 1".to_string(),
            ));
        }

        let world = SimWorld::new(sim_config)?;
        let network = SimNetwork::new(world.core(), cluster_config.faults);
        let root_dir = root_dir.as_ref().to_path_buf();
        fs::create_dir_all(&root_dir)?;

        let node_ids: Vec<u64> = (1..=cluster_config.node_count as u64).collect();
        let mut nodes = BTreeMap::new();
        for &node_id in &node_ids {
            let node = open_sim_node(
                &world,
                &network,
                &root_dir,
                node_id,
                &cluster_config,
                false,
            )?;
            nodes.insert(node_id, node);
        }

        let members: BTreeMap<u64, BasicNode> = node_ids
            .iter()
            .map(|&id| (id, BasicNode::new(sim_node_addr(id))))
            .collect();
        let first_node = nodes.get(&1).ok_or_else(|| {
            DBError::StorageError("simulation cluster missing initial node 1".to_string())
        })?;
        let init_raft = first_node.raft.clone();
        world
            .block_on_node(1, async move { init_raft.initialize(members).await })?
            .map_err(|e| DBError::StorageError(format!("sim raft initialize failed: {e}")))?;

        Ok(Self {
            world,
            network,
            config: cluster_config,
            root_dir,
            node_ids,
            nodes,
            observed_leaders: BTreeMap::new(),
            corrupt_on_restart: BTreeSet::new(),
        })
    }

    pub fn world(&self) -> &SimWorld {
        &self.world
    }

    pub fn network(&self) -> &SimNetwork {
        &self.network
    }

    pub fn node_ids(&self) -> Vec<u64> {
        self.node_ids.clone()
    }

    pub fn now_ns(&self) -> u64 {
        self.world.now_ns()
    }

    pub fn trace_hash(&self) -> u64 {
        self.world.trace_hash()
    }

    pub fn network_metrics(&self) -> SimNetworkMetrics {
        self.network.metrics()
    }

    pub fn observe_election_safety(&mut self) -> Result<(), DBError> {
        for (&node_id, node) in &self.nodes {
            let metrics = node.raft.metrics().borrow().clone();
            if metrics.state == ServerState::Leader {
                let term = metrics.current_term;
                if let Some(&prev_leader) = self.observed_leaders.get(&term) {
                    if prev_leader != node_id {
                        return Err(DBError::StorageError(format!(
                            "election safety violated in term {term}: leaders {prev_leader} and {node_id}"
                        )));
                    }
                } else {
                    self.observed_leaders.insert(term, node_id);
                }
            }
        }
        Ok(())
    }

    pub fn current_leader(&self) -> Option<u64> {
        for node in self.nodes.values() {
            let metrics = node.raft.metrics().borrow().clone();
            if metrics.state == ServerState::Leader {
                return Some(node.node_id);
            }
        }
        for node in self.nodes.values() {
            if let Some(leader) = node.raft.metrics().borrow().current_leader {
                return Some(leader);
            }
        }
        None
    }

    pub fn wait_for_leader(&mut self, max_virtual_ms: u64) -> Result<u64, DBError> {
        let mut elapsed = 0u64;
        while elapsed <= max_virtual_ms {
            self.observe_election_safety()?;
            if let Some(leader_id) = self.current_leader()
                && self.nodes.contains_key(&leader_id)
            {
                return Ok(leader_id);
            }
            let slice = ELECTION_SLICE_MS.min(max_virtual_ms.saturating_sub(elapsed).max(1));
            self.world.advance_time(Duration::from_millis(slice));
            elapsed = elapsed.saturating_add(slice);
        }
        self.observe_election_safety()?;
        Err(DBError::StorageError(format!(
            "no raft leader elected within {max_virtual_ms}ms virtual time"
        )))
    }

    pub fn execute_sql(
        &mut self,
        node_id: u64,
        sql: &str,
        consistency: ReadConsistency,
    ) -> Result<QueryResult, DBError> {
        let node = self.live_node(node_id)?;
        let raft = node.raft.clone();
        let store = Arc::clone(&node.store);
        let network = self.network.clone();
        let max_hops = self.config.max_forward_hops;
        let sql_owned = sql.to_string();

        let result = self.block_on_node_timed(node_id, async move {
            let statements = parse_sql_batch(&sql_owned)?;
            if statements.is_empty() {
                return Err(DBError::StorageError("empty SQL statement".to_string()));
            }
            if statements.len() == 1 {
                let stmt = statements.into_iter().next().ok_or_else(|| {
                    DBError::StorageError("missing parsed SQL statement".to_string())
                })?;
                return match stmt {
                    SqlStatement::Select(_) | SqlStatement::Explain(_) => {
                        execute_read_on_node(
                            node_id,
                            &raft,
                            &store,
                            &network,
                            &sql_owned,
                            consistency,
                            max_hops,
                        )
                        .await
                    }
                    SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback => {
                        Err(DBError::StorageError(
                            "BEGIN/COMMIT/ROLLBACK require a multi-statement batch".to_string(),
                        ))
                    }
                    ref other if is_ddl_statement(other) => {
                        let req = RaftSqlRequest::IndependentBatch {
                            statements: Arc::new(vec![sql_owned]),
                        };
                        match submit_write_checked(node_id, &raft, &network, req, 0, max_hops).await
                        {
                            ForwardResponse::WriteOk(RaftSqlResponse::Batch(mut results)) => results
                                .pop()
                                .unwrap_or_else(|| {
                                    Err("DDL execution returned no result".to_string())
                                })
                                .map_err(DBError::StorageError),
                            ForwardResponse::WriteOk(other) => Err(DBError::StorageError(format!(
                                "unexpected raft response for DDL: {other:?}"
                            ))),
                            ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                            ForwardResponse::NotLeader { leader_id, .. } => Err(
                                DBError::StorageError(format!(
                                    "DDL write reached non-leader; leader={leader_id:?}"
                                )),
                            ),
                            other => Err(DBError::StorageError(format!(
                                "unexpected forward response for DDL: {other:?}"
                            ))),
                        }
                    }
                    _ => {
                        let req = RaftSqlRequest::IndependentBatch {
                            statements: Arc::new(vec![sql_owned]),
                        };
                        match submit_write_checked(node_id, &raft, &network, req, 0, max_hops).await
                        {
                            ForwardResponse::WriteOk(RaftSqlResponse::Batch(mut results)) => results
                                .pop()
                                .unwrap_or_else(|| {
                                    Err("DML execution returned no result".to_string())
                                })
                                .map_err(DBError::StorageError),
                            ForwardResponse::WriteOk(other) => Err(DBError::StorageError(format!(
                                "unexpected raft response for DML: {other:?}"
                            ))),
                            ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                            ForwardResponse::NotLeader { leader_id, .. } => Err(
                                DBError::StorageError(format!(
                                    "DML write reached non-leader; leader={leader_id:?}"
                                )),
                            ),
                            other => Err(DBError::StorageError(format!(
                                "unexpected forward response for DML: {other:?}"
                            ))),
                        }
                    }
                };
            }

            let inner = split_explicit_transaction_batch(&sql_owned, &statements)?;
            let req = RaftSqlRequest::AtomicTxn {
                statements: Arc::new(inner),
            };
            match submit_write_checked(node_id, &raft, &network, req, 0, max_hops).await {
                ForwardResponse::WriteOk(RaftSqlResponse::TxnOk(results)) => {
                    Ok(results.into_iter().last().unwrap_or(QueryResult::DdlOk))
                }
                ForwardResponse::WriteOk(RaftSqlResponse::TxnErr(msg)) => {
                    Err(DBError::StorageError(msg))
                }
                ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                ForwardResponse::NotLeader { leader_id, .. } => Err(DBError::StorageError(
                    format!("atomic batch reached non-leader; leader={leader_id:?}"),
                )),
                other => Err(DBError::StorageError(format!(
                    "unexpected response for atomic batch: {other:?}"
                ))),
            }
        })?;
        self.observe_election_safety()?;
        result
    }

    pub fn append_binary_batch(
        &mut self,
        node_id: u64,
        batch: BinaryAppendBatch,
    ) -> Result<usize, DBError> {
        if batch.rows.is_empty() {
            return Ok(0);
        }
        let node = self.live_node(node_id)?;
        let raft = node.raft.clone();
        let network = self.network.clone();
        let max_hops = self.config.max_forward_hops;
        let req = RaftSqlRequest::BinaryAppend(Arc::new(batch));

        let result = self.block_on_node_timed(node_id, async move {
            match submit_write_checked(node_id, &raft, &network, req, 0, max_hops).await {
                ForwardResponse::WriteOk(RaftSqlResponse::BinaryAppendOk(count)) => Ok(count),
                ForwardResponse::WriteOk(RaftSqlResponse::TxnErr(msg)) => {
                    Err(DBError::StorageError(msg))
                }
                ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                ForwardResponse::NotLeader { leader_id, .. } => Err(DBError::StorageError(
                    format!("binary append reached non-leader; leader={leader_id:?}"),
                )),
                other => Err(DBError::StorageError(format!(
                    "unexpected response for binary append: {other:?}"
                ))),
            }
        })?;
        self.observe_election_safety()?;
        result
    }

    pub fn fetch_binary_indexed(
        &mut self,
        node_id: u64,
        req: BinaryIndexFetch,
        consistency: ReadConsistency,
    ) -> Result<Vec<BinaryRow>, DBError> {
        let node = self.live_node(node_id)?;
        let raft = node.raft.clone();
        let store = Arc::clone(&node.store);
        let network = self.network.clone();
        let max_hops = self.config.max_forward_hops;

        let result = self.block_on_node_timed(node_id, async move {
            execute_binary_fetch_on_node(node_id, &raft, &store, &network, req, consistency, max_hops)
                .await
        })?;
        self.observe_election_safety()?;
        result
    }

    pub fn trigger_snapshot(&mut self, node_id: u64) -> Result<(), DBError> {
        let node = self.live_node(node_id)?;
        let raft = node.raft.clone();
        let result = self.block_on_node_timed(node_id, async move {
            raft.trigger()
                .snapshot()
                .await
                .map_err(|e| DBError::StorageError(format!("trigger snapshot failed: {e}")))
        })?;
        self.observe_election_safety()?;
        result
    }

    pub fn step_node_background(&self, node_id: u64) -> Result<bool, DBError> {
        let node = self.live_node(node_id)?;
        let stepped = {
            let guard = node
                .store
                .read()
                .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
            guard.step_background_once()?
        };
        if stepped {
            self.world.record_trace(TRACE_CHECKPOINT, node_id, 1);
        }
        Ok(stepped)
    }

    pub fn step_all_background_once(&self) -> Result<usize, DBError> {
        let ids: Vec<u64> = self.nodes.keys().copied().collect();
        let mut count = 0usize;
        for node_id in ids {
            if self.step_node_background(node_id)? {
                count += 1;
            }
        }
        Ok(count)
    }

    pub fn crash_node(&mut self, node_id: u64, fault: CrashFault) -> Result<(), DBError> {
        self.network.unregister_node(node_id);
        self.world.cancel_node_tasks(node_id);
        let node = self.nodes.remove(&node_id).ok_or_else(|| {
            DBError::StorageError(format!("simulation node {node_id} is already offline"))
        })?;
        let dir = node.dir.clone();
        drop(node);

        match fault {
            CrashFault::CleanDrop => {}
            CrashFault::TornRaftWalTail { extra_bytes } => {
                inject_torn_raft_wal_tail(&self.world, &dir.join("raft-wal"), extra_bytes)?;
            }
            CrashFault::CorruptSstableByte => {
                inject_corrupt_sstable_byte(&self.world, &dir.join("state").join("sstable"))?;
                self.corrupt_on_restart.insert(node_id);
            }
        }
        self.world
            .record_trace(TRACE_CRASH, node_id, fault.trace_code());
        Ok(())
    }

    pub fn restart_node(&mut self, node_id: u64) -> Result<(), DBError> {
        if self.nodes.contains_key(&node_id) {
            return Err(DBError::StorageError(format!(
                "simulation node {node_id} is already running"
            )));
        }
        if !self.node_ids.contains(&node_id) {
            return Err(DBError::StorageError(format!(
                "unknown simulation node {node_id}"
            )));
        }
        let force_miss = self.corrupt_on_restart.contains(&node_id);
        let node = open_sim_node(
            &self.world,
            &self.network,
            &self.root_dir,
            node_id,
            &self.config,
            force_miss,
        )?;
        self.nodes.insert(node_id, node);
        self.world.record_trace(TRACE_RESTART, node_id, 1);
        Ok(())
    }

    pub fn partition_link(&self, from: u64, to: u64) {
        self.network.partition_link(from, to);
    }

    pub fn heal_link(&self, from: u64, to: u64) {
        self.network.heal_link(from, to);
    }

    pub fn isolate_node(&self, node_id: u64) {
        self.network.isolate_node(node_id);
    }

    pub fn split_network(&self, group_a: &[u64], group_b: &[u64]) {
        self.network.split_network(group_a, group_b);
    }

    pub fn heal_network(&self) {
        self.network.heal_all();
    }

    pub fn set_fault_config(&self, faults: SimFaultConfig) {
        self.network.set_fault_config(faults);
    }

    pub fn verify_node_storage(&self, node_id: u64) -> Result<SqlStorageStats, DBError> {
        let node = self.live_node(node_id)?;
        node.log_store.verify_wal()?;
        let guard = node
            .store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        let live_ids = Catalog::all_live_file_ids(&guard)?;
        guard.verify_storage(&live_ids)
    }

    pub fn block_cache_metrics(&self, node_id: u64) -> Result<BlockCacheMetrics, DBError> {
        let node = self.live_node(node_id)?;
        Ok(node.cache.metrics())
    }

    pub fn local_wal_segment_count(&self, node_id: u64) -> Result<usize, DBError> {
        let node = self.live_node(node_id)?;
        let wal_dir = node.dir.join("state").join("wal");
        if !wal_dir.exists() {
            return Ok(0);
        }
        let mut count = 0usize;
        for entry in fs::read_dir(wal_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("wal") {
                count += 1;
            }
        }
        Ok(count)
    }

    pub fn advance_virtual_ms(&mut self, ms: u64) -> Result<(), DBError> {
        let mut elapsed = 0u64;
        while elapsed < ms {
            let slice = ELECTION_SLICE_MS.min(ms - elapsed);
            self.world.advance_time(Duration::from_millis(slice));
            self.observe_election_safety()?;
            elapsed = elapsed.saturating_add(slice);
        }
        Ok(())
    }

    pub fn shutdown_all(mut self) -> Result<(), DBError> {
        let node_ids: Vec<u64> = self.nodes.keys().copied().collect();
        for node_id in node_ids {
            self.network.unregister_node(node_id);
            if let Some(node) = self.nodes.remove(&node_id) {
                let sm = node.state_machine.clone();
                let raft = node.raft.clone();
                let _ = self.world.block_on_node(node_id, async move {
                    let _ = sm.checkpoint_now().await;
                    let _ = raft.shutdown().await;
                });
                self.world.cancel_node_tasks(node_id);
            }
        }
        Ok(())
    }

    fn block_on_node_timed<T, F>(&self, node_id: u64, fut: F) -> Result<Result<T, DBError>, DBError>
    where
        F: std::future::Future<Output = Result<T, DBError>> + Send,
    {
        let timeout = Duration::from_millis(self.config.op_timeout_ms);
        self.world.block_on_node(node_id, async move {
            match SimRuntime::timeout(timeout, fut).await {
                Ok(res) => res,
                Err(_) => Err(DBError::StorageError(
                    "simulation operation timed out".to_string(),
                )),
            }
        })
    }

    fn live_node(&self, node_id: u64) -> Result<&SimNode, DBError> {
        self.nodes.get(&node_id).ok_or_else(|| {
            DBError::StorageError(format!("simulation node {node_id} is offline"))
        })
    }
}

fn open_sim_node(
    world: &SimWorld,
    network: &SimNetwork,
    root_dir: &Path,
    node_id: u64,
    cfg: &SimClusterConfig,
    force_cache_miss: bool,
) -> Result<SimNode, DBError> {
    let dir = root_dir.join(format!("node-{node_id}"));
    let wal_dir = dir.join("raft-wal");
    let state_dir = dir.join("state");
    let snapshot_dir = dir.join("raft-snapshots");
    fs::create_dir_all(&wal_dir)?;
    fs::create_dir_all(&state_dir)?;
    fs::create_dir_all(&snapshot_dir)?;

    let wal_cfg = RaftWalConfig::enabled()
        .with_durability(cfg.durability)
        .with_inline_blocking(true);
    let log_store = SegmentedRaftLogStore::<SimRaftTypeConfig>::open(&wal_dir, wal_cfg)?;

    let async_checkpoint = AsyncCheckpointConfig::enabled()
        .with_max_pending_checkpoints(cfg.max_pending_checkpoints)
        .with_manual_step(true);
    let mut lsm_cfg = CfLsmConfig::default();
    lsm_cfg.external_wal = ExternalWalConfig::enabled();
    lsm_cfg.async_checkpoint = async_checkpoint;
    lsm_cfg.memtable_size_threshold = cfg.memtable_size_threshold;
    lsm_cfg.block_cache = BlockCacheConfig::enabled(cfg.block_cache_bytes);

    let cache = Arc::new(FaultInjectingBlockCache::new(ClockRingBlockCache::new(
        cfg.block_cache_bytes,
    )));
    if force_cache_miss {
        cache.set_force_miss(true);
    }
    let cf_store = CfLsmStore::open_with_cache(&state_dir, lsm_cfg, Some(cache.clone()))?;
    let store = Arc::new(RwLock::new(SqlStore::ColumnFamilyLsm(cf_store)));
    let commit_metrics = Arc::new(SqlCommitMetrics::default());
    let state_machine = SqlRaftStateMachine::<SimRaftTypeConfig>::open_with_blocking_mode(
        Arc::clone(&store),
        snapshot_dir,
        commit_metrics,
        true,
        async_checkpoint,
        cfg.memtable_size_threshold,
        true,
        true,
    )?;

    let raft_cfg = Arc::new(
        openraft::Config {
            cluster_name: "ceredb-sim".to_string(),
            heartbeat_interval: cfg.heartbeat_interval_ms,
            election_timeout_min: cfg.election_timeout_min_ms,
            election_timeout_max: cfg.election_timeout_max_ms,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(cfg.snapshot_logs_since_last),
            ..Default::default()
        }
        .validate()
        .map_err(|e| DBError::StorageError(format!("invalid sim openraft config: {e}")))?,
    );

    let factory = network.factory_for_node(node_id);
    let log_store_clone = log_store.clone();
    let sm_clone = state_machine.clone();
    let raft = world
        .block_on_node(node_id, async move {
            Raft::new(node_id, raft_cfg, factory, log_store_clone, sm_clone).await
        })?
        .map_err(|e| DBError::StorageError(format!("failed to start sim raft node: {e}")))?;

    let fwd_ctx = Arc::new(SimForwardContext {
        node_id,
        raft: raft.clone(),
        store: Arc::clone(&store),
        network: network.clone(),
        max_forward_hops: cfg.max_forward_hops,
    });
    let forward_handler: SimForwardHandler = Arc::new(move |req| {
        let ctx = Arc::clone(&fwd_ctx);
        Box::pin(async move { handle_forwarded_request(ctx, req).await })
    });
    network.register_node(node_id, raft.clone(), forward_handler);

    Ok(SimNode {
        node_id,
        dir,
        raft,
        log_store,
        store,
        state_machine,
        cache,
    })
}

async fn handle_forwarded_request(ctx: Arc<SimForwardContext>, req: ForwardRequest) -> ForwardResponse {
    if req.hops > ctx.max_forward_hops {
        return ForwardResponse::Err(format!(
            "forward hop limit {} exceeded",
            ctx.max_forward_hops
        ));
    }
    match req.payload {
        ForwardPayload::Write(write_req) => {
            submit_write_checked(
                ctx.node_id,
                &ctx.raft,
                &ctx.network,
                write_req,
                req.hops,
                ctx.max_forward_hops,
            )
            .await
        }
        ForwardPayload::LinearizableRead { sql } => {
            match execute_read_on_node(
                ctx.node_id,
                &ctx.raft,
                &ctx.store,
                &ctx.network,
                &sql,
                ReadConsistency::Linearizable,
                ctx.max_forward_hops.saturating_sub(req.hops),
            )
            .await
            {
                Ok(res) => ForwardResponse::ReadOk(res),
                Err(err) => ForwardResponse::Err(err.to_string()),
            }
        }
        ForwardPayload::BinaryFetch(fetch) => {
            match execute_binary_fetch_on_node(
                ctx.node_id,
                &ctx.raft,
                &ctx.store,
                &ctx.network,
                fetch,
                ReadConsistency::Linearizable,
                ctx.max_forward_hops.saturating_sub(req.hops),
            )
            .await
            {
                Ok(rows) => ForwardResponse::BinaryFetchOk(rows),
                Err(err) => ForwardResponse::Err(err.to_string()),
            }
        }
    }
}

async fn submit_write_checked(
    from_node: u64,
    raft: &Raft<SimRaftTypeConfig>,
    network: &SimNetwork,
    req: RaftSqlRequest,
    hops: u8,
    max_hops: u8,
) -> ForwardResponse {
    match raft.client_write(req.clone()).await {
        Ok(resp) => ForwardResponse::WriteOk(resp.data),
        Err(RaftError::APIError(openraft::error::ClientWriteError::ForwardToLeader(fwd))) => {
            let Some(leader_id) = fwd.leader_id else {
                return ForwardResponse::NotLeader {
                    leader_id: None,
                    leader_addr: None,
                };
            };
            if leader_id == from_node || hops >= max_hops {
                return ForwardResponse::NotLeader {
                    leader_id: Some(leader_id),
                    leader_addr: Some(sim_node_addr(leader_id)),
                };
            }
            let fwd_req = ForwardRequest {
                hops: hops.saturating_add(1),
                payload: ForwardPayload::Write(req),
            };
            match network.forward_to_leader(from_node, leader_id, &fwd_req).await {
                Ok(resp) => resp,
                Err(err) => ForwardResponse::Err(err.to_string()),
            }
        }
        Err(err) => ForwardResponse::Err(err.to_string()),
    }
}

async fn execute_read_on_node(
    from_node: u64,
    raft: &Raft<SimRaftTypeConfig>,
    store: &Arc<RwLock<SqlStore>>,
    network: &SimNetwork,
    sql: &str,
    consistency: ReadConsistency,
    max_hops: u8,
) -> Result<QueryResult, DBError> {
    if consistency == ReadConsistency::LocalStale {
        let stmt = parse_sql(sql)?;
        let guard = store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        return execute_read_statement(&guard, stmt);
    }

    match raft.ensure_linearizable().await {
        Ok(_) => {
            let stmt = parse_sql(sql)?;
            let guard = store
                .read()
                .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
            execute_read_statement(&guard, stmt)
        }
        Err(RaftError::APIError(CheckIsLeaderError::ForwardToLeader(fwd))) => {
            let leader_id = fwd.leader_id.ok_or_else(|| {
                DBError::StorageError("linearizable read has no known leader".to_string())
            })?;
            if leader_id == from_node || max_hops == 0 {
                return Err(DBError::StorageError(format!(
                    "linearizable read could not forward to leader {leader_id}"
                )));
            }
            let fwd_req = ForwardRequest {
                hops: 1,
                payload: ForwardPayload::LinearizableRead {
                    sql: sql.to_string(),
                },
            };
            match network.forward_to_leader(from_node, leader_id, &fwd_req).await? {
                ForwardResponse::ReadOk(res) => Ok(res),
                ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                ForwardResponse::NotLeader { leader_id, .. } => Err(DBError::StorageError(
                    format!("forwarded read reached non-leader; leader={leader_id:?}"),
                )),
                other => Err(DBError::StorageError(format!(
                    "unexpected response for forwarded read: {other:?}"
                ))),
            }
        }
        Err(err) => Err(DBError::StorageError(format!(
            "linearizable read failed: {err}"
        ))),
    }
}

async fn execute_binary_fetch_on_node(
    from_node: u64,
    raft: &Raft<SimRaftTypeConfig>,
    store: &Arc<RwLock<SqlStore>>,
    network: &SimNetwork,
    req: BinaryIndexFetch,
    consistency: ReadConsistency,
    max_hops: u8,
) -> Result<Vec<BinaryRow>, DBError> {
    if consistency == ReadConsistency::LocalStale {
        let guard = store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        return execute_binary_index_fetch(&guard, &req);
    }

    match raft.ensure_linearizable().await {
        Ok(_) => {
            let guard = store
                .read()
                .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
            execute_binary_index_fetch(&guard, &req)
        }
        Err(RaftError::APIError(CheckIsLeaderError::ForwardToLeader(fwd))) => {
            let leader_id = fwd.leader_id.ok_or_else(|| {
                DBError::StorageError("linearizable binary fetch has no known leader".to_string())
            })?;
            if leader_id == from_node || max_hops == 0 {
                return Err(DBError::StorageError(format!(
                    "linearizable binary fetch could not forward to leader {leader_id}"
                )));
            }
            let fwd_req = ForwardRequest {
                hops: 1,
                payload: ForwardPayload::BinaryFetch(req),
            };
            match network.forward_to_leader(from_node, leader_id, &fwd_req).await? {
                ForwardResponse::BinaryFetchOk(rows) => Ok(rows),
                ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                ForwardResponse::NotLeader { leader_id, .. } => Err(DBError::StorageError(
                    format!("forwarded binary fetch reached non-leader; leader={leader_id:?}"),
                )),
                other => Err(DBError::StorageError(format!(
                    "unexpected response for forwarded binary fetch: {other:?}"
                ))),
            }
        }
        Err(err) => Err(DBError::StorageError(format!(
            "linearizable binary fetch failed: {err}"
        ))),
    }
}

fn split_explicit_transaction_batch(
    sql: &str,
    statements: &[SqlStatement],
) -> Result<Vec<String>, DBError> {
    let first_is_begin = matches!(statements.first(), Some(SqlStatement::Begin));
    let last_is_commit = matches!(statements.last(), Some(SqlStatement::Commit));
    let has_tx_control = statements.iter().any(|s| {
        matches!(
            s,
            SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback
        )
    });
    if has_tx_control && !(first_is_begin && last_is_commit) {
        return Err(DBError::StorageError(
            "multi-statement transaction control must start with BEGIN and end with COMMIT"
                .to_string(),
        ));
    }

    let parts: Vec<String> = sql
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if parts.len() != statements.len() {
        return Err(DBError::StorageError(
            "multi-statement SQL batch must use simple semicolon delimiters".to_string(),
        ));
    }

    if first_is_begin && last_is_commit {
        let inner = &parts[1..parts.len() - 1];
        for (part, stmt) in inner.iter().zip(&statements[1..statements.len() - 1]) {
            if matches!(
                stmt,
                SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback
            ) {
                return Err(DBError::StorageError(format!(
                    "nested transaction control statement is not allowed: {part}"
                )));
            }
        }
        return Ok(inner.to_vec());
    }

    Ok(parts)
}

fn inject_torn_raft_wal_tail(
    world: &SimWorld,
    wal_dir: &Path,
    extra_bytes: usize,
) -> Result<(), DBError> {
    if extra_bytes == 0 || !wal_dir.exists() {
        return Ok(());
    }
    let mut rlogs: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(wal_dir)? {
        let path = entry?.path();
        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("rlog") {
            rlogs.push(path);
        }
    }
    rlogs.sort();
    let Some(target) = rlogs.last() else {
        return Ok(());
    };
    let mut file = OpenOptions::new().append(true).open(target)?;
    let mut tail = Vec::with_capacity(extra_bytes);
    while tail.len() < extra_bytes {
        let bytes = world.next_u64().to_le_bytes();
        let take = (extra_bytes - tail.len()).min(bytes.len());
        tail.extend_from_slice(&bytes[..take]);
    }
    file.write_all(&tail)?;
    file.sync_all()?;
    Ok(())
}

fn collect_sstable_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), DBError> {
    if !dir.exists() {
        return Ok(());
    }
    let mut entries: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(dir)? {
        entries.push(entry?.path());
    }
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect_sstable_files(&path, out)?;
        } else if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("dat") {
            out.push(path);
        }
    }
    Ok(())
}

fn inject_corrupt_sstable_byte(world: &SimWorld, sstable_dir: &Path) -> Result<(), DBError> {
    let mut files = Vec::new();
    collect_sstable_files(sstable_dir, &mut files)?;
    let Some(target) = files.first() else {
        return Err(DBError::StorageError(
            "no SSTable .dat file available to corrupt".to_string(),
        ));
    };
    let mut file = OpenOptions::new().read(true).write(true).open(target)?;
    let len = file.metadata()?.len();
    if len == 0 {
        return Err(DBError::StorageError(
            "target SSTable .dat file is empty".to_string(),
        ));
    }
    let offset = world.gen_range_u64(0, len - 1);
    let mut byte = [0u8; 1];
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(&mut byte)?;
    byte[0] ^= 0xA5;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&byte)?;
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(1);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "wasm-kv-{prefix}-{}-{id}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp dir");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn run_three_node_scenario(seed: u64) -> (u64, u64, QueryResult, QueryResult, SimNetworkMetrics) {
        let dir = TempDir::new(&format!("sim3-{seed}"));
        let sim_cfg = SimConfig::enabled(seed).with_max_steps(2_000_000);
        let cluster_cfg = SimClusterConfig {
            node_count: 3,
            faults: SimFaultConfig::reliable(),
            memtable_size_threshold: 256,
            ..SimClusterConfig::default()
        };
        let mut cluster = SimCluster::start(dir.path(), sim_cfg, cluster_cfg).expect("start");
        let leader = cluster.wait_for_leader(2_000).expect("leader");

        cluster
            .execute_sql(
                leader,
                "CREATE TABLE items (id INT PRIMARY KEY, val INT)",
                ReadConsistency::Linearizable,
            )
            .expect("ddl");

        let follower = cluster
            .node_ids()
            .into_iter()
            .find(|&id| id != leader)
            .expect("follower");
        cluster
            .execute_sql(
                leader,
                "INSERT INTO items VALUES (1, 10)",
                ReadConsistency::Linearizable,
            )
            .expect("leader insert");
        cluster
            .execute_sql(
                follower,
                "INSERT INTO items VALUES (2, 20)",
                ReadConsistency::Linearizable,
            )
            .expect("follower insert");

        for i in 3..=20 {
            let sql = format!("INSERT INTO items VALUES ({i}, {})", i * 10);
            cluster
                .execute_sql(leader, &sql, ReadConsistency::Linearizable)
                .expect("bulk insert");
        }
        let _ = cluster.step_all_background_once().expect("step bg");

        let other_follower = cluster
            .node_ids()
            .into_iter()
            .find(|&id| id != leader && id != follower)
            .expect("other follower");

        cluster.isolate_node(other_follower);
        cluster
            .execute_sql(
                leader,
                "INSERT INTO items VALUES (21, 210)",
                ReadConsistency::Linearizable,
            )
            .expect("write during isolate");

        cluster
            .crash_node(other_follower, CrashFault::TornRaftWalTail { extra_bytes: 17 })
            .expect("crash");
        cluster.restart_node(other_follower).expect("restart");
        cluster.heal_network();
        cluster.advance_virtual_ms(500).expect("catchup");

        let r_leader = cluster
            .execute_sql(
                leader,
                "SELECT id, val FROM items ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .expect("read leader");
        let r_recovered = cluster
            .execute_sql(
                other_follower,
                "SELECT id, val FROM items ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .expect("read recovered");

        assert_eq!(r_leader, r_recovered);
        for id in cluster.node_ids() {
            cluster.verify_node_storage(id).expect("verify storage");
        }

        let trace_hash = cluster.trace_hash();
        let now_ns = cluster.now_ns();
        let net_metrics = cluster.network_metrics();
        cluster.shutdown_all().expect("shutdown");
        (trace_hash, now_ns, r_leader, r_recovered, net_metrics)
    }

    #[test]
    fn sim_three_node_same_seed_bit_for_bit_reproducible() {
        let a = run_three_node_scenario(20261227);
        let b = run_three_node_scenario(20261227);
        assert_eq!(a.0, b.0);
        assert_eq!(a.1, b.1);
        assert_eq!(a.2, b.2);
        assert_eq!(a.3, b.3);
        assert_eq!(a.4, b.4);
    }

    #[test]
    fn sim_five_node_partition_failover_and_snapshot_catchup() {
        let dir = TempDir::new("sim5-snap");
        let sim_cfg = SimConfig::enabled(424242).with_max_steps(3_000_000);
        let cluster_cfg = SimClusterConfig {
            node_count: 5,
            faults: SimFaultConfig::reliable(),
            snapshot_logs_since_last: 10,
            memtable_size_threshold: 256,
            ..SimClusterConfig::default()
        };
        let mut cluster = SimCluster::start(dir.path(), sim_cfg, cluster_cfg).expect("start");
        let initial_leader = cluster.wait_for_leader(3_000).expect("initial leader");

        cluster
            .execute_sql(
                initial_leader,
                "CREATE TABLE kv (id INT PRIMARY KEY, v INT)",
                ReadConsistency::Linearizable,
            )
            .expect("ddl");
        cluster
            .execute_sql(
                initial_leader,
                "INSERT INTO kv VALUES (1, 100)",
                ReadConsistency::Linearizable,
            )
            .expect("seed row");

        let minority: Vec<u64> = {
            let mut m = vec![initial_leader];
            if let Some(peer) = cluster.node_ids().into_iter().find(|&id| id != initial_leader) {
                m.push(peer);
            }
            m
        };
        let majority: Vec<u64> = cluster
            .node_ids()
            .into_iter()
            .filter(|id| !minority.contains(id))
            .collect();
        assert_eq!(minority.len(), 2);
        assert_eq!(majority.len(), 3);

        cluster.split_network(&minority, &majority);
        let mut new_leader = initial_leader;
        for _ in 0..400 {
            cluster.advance_virtual_ms(20).expect("advance");
            if let Some(candidate) = majority.iter().copied().find(|&id| {
                cluster
                    .nodes
                    .get(&id)
                    .map(|n| n.raft.metrics().borrow().state == ServerState::Leader)
                    .unwrap_or(false)
            }) {
                new_leader = candidate;
                break;
            }
        }
        assert!(majority.contains(&new_leader));
        assert_ne!(new_leader, initial_leader);

        for i in 2..=35 {
            let sql = format!("INSERT INTO kv VALUES ({i}, {})", i * 10);
            cluster
                .execute_sql(new_leader, &sql, ReadConsistency::Linearizable)
                .expect("majority write");
        }
        cluster.trigger_snapshot(new_leader).expect("snapshot");
        let _ = cluster.step_all_background_once().expect("step bg");

        cluster.heal_network();
        cluster.advance_virtual_ms(1_000).expect("heal catchup");

        let expected = cluster
            .execute_sql(
                new_leader,
                "SELECT id, v FROM kv ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .expect("read new leader");
        for id in cluster.node_ids() {
            let got = cluster
                .execute_sql(
                    id,
                    "SELECT id, v FROM kv ORDER BY id",
                    ReadConsistency::Linearizable,
                )
                .expect("read node");
            assert_eq!(got, expected);
            cluster.verify_node_storage(id).expect("verify");
        }
        cluster.shutdown_all().expect("shutdown");
    }

    #[test]
    fn sim_isolated_node_operation_times_out_within_budget() {
        let dir = TempDir::new("sim3-timeout");
        let sim_cfg = SimConfig::enabled(999).with_max_virtual_time_ms(10_000);
        let cluster_cfg = SimClusterConfig {
            op_timeout_ms: 500,
            ..SimClusterConfig::default()
        };
        let mut cluster = SimCluster::start(dir.path(), sim_cfg, cluster_cfg).expect("start");
        let leader = cluster.wait_for_leader(2_000).expect("leader");

        cluster
            .execute_sql(
                leader,
                "CREATE TABLE items (id INT PRIMARY KEY, val INT)",
                ReadConsistency::Linearizable,
            )
            .expect("ddl");

        cluster.isolate_node(leader);
        let err = cluster.execute_sql(
            leader,
            "INSERT INTO items VALUES (1, 1)",
            ReadConsistency::Linearizable,
        );
        assert!(matches!(err, Err(DBError::StorageError(_))), "got {err:?}");
        assert!(cluster.now_ns() < 5_000_000_000);

        cluster.heal_network();
        cluster.advance_virtual_ms(500).expect("settle heal");
        let new_leader = cluster.wait_for_leader(2_000).expect("leader after heal");
        cluster
            .execute_sql(
                new_leader,
                "INSERT INTO items VALUES (2, 2)",
                ReadConsistency::Linearizable,
            )
            .expect("insert after heal");
        let rows = cluster
            .execute_sql(
                new_leader,
                "SELECT id, val FROM items ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .expect("read after heal");
        assert!(matches!(rows, QueryResult::Rows { .. }));
        cluster.shutdown_all().expect("shutdown");
    }
}
