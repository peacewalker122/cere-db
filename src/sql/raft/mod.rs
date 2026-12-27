pub mod network;
pub mod server;
pub mod state_machine;
pub mod transport;
pub mod types;

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use openraft::error::{ClientWriteError, RaftError};
use openraft::{BasicNode, Raft, RaftMetrics, SnapshotPolicy};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::DBError;
use crate::sql::catalog::Catalog;
use crate::sql::executor::{
    BinaryBatchConfig, GroupCommitConfig, QueryResult, SecondaryIndexConfig, SqlCommitMetrics,
    SqlCommitMetricsSnapshot, execute_binary_index_fetch, execute_read_statement, is_ddl_statement,
};
use crate::sql::parser::{SqlStatement, parse_sql, parse_sql_batch};
use crate::sql::raft::network::SqlRaftNetwork;
use crate::sql::raft::server::{ForwardHandler, start_sql_raft_server};
use crate::sql::raft::state_machine::SqlRaftStateMachine;
pub use crate::sql::raft::transport::{
    BinaryRpcConfig, DecodedFrame, FLAG_ERR, FLAG_OK, FaultInjectingRaftTransport,
    RaftRpcTransport, RpcOp, TcpBinaryRaftTransport, decode_frame, encode_frame,
};
pub use crate::sql::raft::types::ReadConsistency;
use crate::sql::raft::types::{
    ForwardPayload, ForwardRequest, ForwardResponse, RaftSqlRequest, RaftSqlResponse,
    SqlRaftTypeConfig,
};
use crate::sql::storage_backend::{SqlStorageBackend, SqlStorageStats, SqlStore};
use crate::sql::types::{BinaryAppendBatch, BinaryIndexFetch, BinaryRow};
use crate::storage::cf_lsm::{
    AsyncCheckpointConfig, BackgroundMaintenanceMetrics, BlockCacheMetrics, CfLsmConfig,
    ExternalWalConfig,
};
use crate::storage::raft_wal::{RaftWalConfig, SegmentedRaftLogStore};

const RAFT_SQL_ROOT_MARKER: &str = "CEREDB-RAFT-SQL-V1";
const RAFT_SQL_MARKER_CONTENT: &[u8] = b"ceredb-raft-sql-v1\n";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SingleWalApplyConfig {
    pub enabled: bool,
    pub async_checkpoint: AsyncCheckpointConfig,
}

impl SingleWalApplyConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            async_checkpoint: AsyncCheckpointConfig::default(),
        }
    }

    pub fn with_async_checkpoint(mut self, cfg: AsyncCheckpointConfig) -> Self {
        self.async_checkpoint = cfg;
        self
    }

    pub fn validate(&self) -> Result<(), DBError> {
        self.async_checkpoint.validate()?;
        if self.async_checkpoint.enabled && !self.enabled {
            return Err(DBError::StorageError(
                "async_checkpoint requires single_wal_apply".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct RaftSqlConfig {
    pub enabled: bool,
    pub node_id: u64,
    pub http_bind: SocketAddr,
    pub peers: Vec<(u64, String)>,
    pub lsm: CfLsmConfig,
    pub wal: RaftWalConfig,
    pub group_commit: GroupCommitConfig,
    pub single_wal_apply: SingleWalApplyConfig,
    pub secondary_indexes: SecondaryIndexConfig,
    pub binary_batch: BinaryBatchConfig,
    pub binary_rpc: BinaryRpcConfig,
    pub default_read_consistency: ReadConsistency,
    pub snapshot_logs_since_last: u64,
    pub max_forward_hops: u8,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
}

impl Default for RaftSqlConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: 1,
            http_bind: SocketAddr::from(([127, 0, 0, 1], 21001)),
            peers: Vec::new(),
            lsm: CfLsmConfig::default(),
            wal: RaftWalConfig::enabled(),
            group_commit: GroupCommitConfig::default(),
            single_wal_apply: SingleWalApplyConfig::default(),
            secondary_indexes: SecondaryIndexConfig::default(),
            binary_batch: BinaryBatchConfig::default(),
            binary_rpc: BinaryRpcConfig::default(),
            default_read_consistency: ReadConsistency::Linearizable,
            snapshot_logs_since_last: 1000,
            max_forward_hops: 3,
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            heartbeat_interval_ms: 50,
        }
    }
}

impl RaftSqlConfig {
    pub fn enabled(node_id: u64, http_bind: SocketAddr, peers: Vec<(u64, String)>) -> Self {
        Self {
            enabled: true,
            node_id,
            http_bind,
            peers,
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if self.node_id == 0 {
            return Err(DBError::StorageError(
                "raft SQL node_id must be greater than zero".to_string(),
            ));
        }
        if !self.wal.enabled {
            return Err(DBError::StorageError(
                "raft WAL must be enabled when raft SQL is enabled".to_string(),
            ));
        }
        self.wal.validate()?;
        self.single_wal_apply.validate()?;
        self.lsm.validate()?;
        self.group_commit.validate()?;
        self.binary_rpc.validate()?;
        if self.heartbeat_interval_ms == 0 {
            return Err(DBError::StorageError(
                "heartbeat_interval_ms must be greater than zero".to_string(),
            ));
        }
        if self.election_timeout_min_ms <= self.heartbeat_interval_ms {
            return Err(DBError::StorageError(
                "election_timeout_min_ms must exceed heartbeat_interval_ms".to_string(),
            ));
        }
        if self.election_timeout_max_ms <= self.election_timeout_min_ms {
            return Err(DBError::StorageError(
                "election_timeout_max_ms must exceed election_timeout_min_ms".to_string(),
            ));
        }
        Ok(())
    }
}

struct QueuedRaftWrite {
    sql: String,
    bytes: usize,
    completion: oneshot::Sender<Result<QueryResult, DBError>>,
}

struct QueueState {
    requests: VecDeque<QueuedRaftWrite>,
    running: bool,
}

struct RaftSqlWriteQueue {
    config: GroupCommitConfig,
    state: Mutex<QueueState>,
    async_notify: Notify,
}

impl RaftSqlWriteQueue {
    fn new(config: GroupCommitConfig) -> Self {
        Self {
            config,
            state: Mutex::new(QueueState {
                requests: VecDeque::new(),
                running: false,
            }),
            async_notify: Notify::new(),
        }
    }

    fn batch_ready_locked(&self, state: &QueueState) -> bool {
        let mut count = 0usize;
        let mut total_bytes = 0usize;
        for item in &state.requests {
            if count > 0 && total_bytes.saturating_add(item.bytes) > self.config.max_batch_bytes {
                return true;
            }
            count += 1;
            total_bytes = total_bytes.saturating_add(item.bytes);
            if count >= self.config.max_batch_requests {
                return true;
            }
        }
        false
    }

    fn enqueue(
        &self,
        sql: String,
        completion: oneshot::Sender<Result<QueryResult, DBError>>,
    ) -> Result<bool, DBError> {
        let bytes = sql.len().max(64);
        let (should_start, should_notify) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| DBError::MutexPoisoned("raft write queue poisoned".to_string()))?;
            state.requests.push_back(QueuedRaftWrite {
                sql,
                bytes,
                completion,
            });
            let should_start = !state.running;
            state.running = true;
            let should_notify =
                self.config.commit_delay.enabled && self.batch_ready_locked(&state);
            (should_start, should_notify)
        };
        if should_notify {
            self.async_notify.notify_waiters();
        }
        Ok(should_start)
    }

    async fn wait_for_coalesce(&self) {
        if !self.config.commit_delay.enabled {
            return;
        }
        let deadline =
            tokio::time::Instant::now() + Duration::from_micros(self.config.commit_delay.delay_us);
        loop {
            let notified = self.async_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let Ok(state) = self.state.lock() else {
                    return;
                };
                if self.batch_ready_locked(&state) {
                    return;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return;
            }
        }
    }

    fn drain_batch(&self) -> Result<Option<Vec<QueuedRaftWrite>>, DBError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DBError::MutexPoisoned("raft write queue poisoned".to_string()))?;
        if state.requests.is_empty() {
            state.running = false;
            return Ok(None);
        }
        let mut batch = Vec::new();
        let mut total_bytes = 0usize;
        while batch.len() < self.config.max_batch_requests {
            let Some(next) = state.requests.front() else {
                break;
            };
            if !batch.is_empty()
                && total_bytes.saturating_add(next.bytes) > self.config.max_batch_bytes
            {
                break;
            }
            let Some(item) = state.requests.pop_front() else {
                break;
            };
            total_bytes = total_bytes.saturating_add(item.bytes);
            batch.push(item);
        }
        Ok(Some(batch))
    }
}

struct RaftQueueRunnerGuard {
    queue: Arc<RaftSqlWriteQueue>,
    finished: bool,
}

impl RaftQueueRunnerGuard {
    fn new(queue: Arc<RaftSqlWriteQueue>) -> Self {
        Self {
            queue,
            finished: false,
        }
    }

    fn mark_finished(&mut self) {
        self.finished = true;
    }
}

impl Drop for RaftQueueRunnerGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let stranded: Vec<QueuedRaftWrite> = match self.queue.state.lock() {
            Ok(mut state) => {
                state.running = false;
                state.requests.drain(..).collect()
            }
            Err(_) => Vec::new(),
        };
        for item in stranded {
            let _ = item.completion.send(Err(DBError::StorageError(
                "raft SQL commit runner stopped unexpectedly".to_string(),
            )));
        }
    }
}

struct QueuedBinaryWrite {
    batch: Arc<BinaryAppendBatch>,
    bytes: usize,
    completion: oneshot::Sender<Result<usize, DBError>>,
}

struct BinaryQueueState {
    requests: VecDeque<QueuedBinaryWrite>,
    running: bool,
}

struct BinaryWriteQueue {
    config: GroupCommitConfig,
    state: Mutex<BinaryQueueState>,
    async_notify: Notify,
}

impl BinaryWriteQueue {
    fn new(config: GroupCommitConfig) -> Self {
        Self {
            config,
            state: Mutex::new(BinaryQueueState {
                requests: VecDeque::new(),
                running: false,
            }),
            async_notify: Notify::new(),
        }
    }

    fn estimate_bytes(batch: &BinaryAppendBatch) -> usize {
        batch.table.len().saturating_add(batch.rows.len().saturating_mul(64)).max(64)
    }

    fn batch_ready_locked(&self, state: &BinaryQueueState) -> bool {
        let Some(first_table) = state.requests.front().map(|item| item.batch.table.as_str()) else {
            return false;
        };
        let mut count = 0usize;
        let mut total_bytes = 0usize;
        for item in &state.requests {
            if item.batch.table != first_table {
                return count > 0;
            }
            if count > 0 && total_bytes.saturating_add(item.bytes) > self.config.max_batch_bytes {
                return true;
            }
            count += 1;
            total_bytes = total_bytes.saturating_add(item.bytes);
            if count >= self.config.max_batch_requests {
                return true;
            }
        }
        false
    }

    fn enqueue(
        &self,
        batch: Arc<BinaryAppendBatch>,
        completion: oneshot::Sender<Result<usize, DBError>>,
    ) -> Result<bool, DBError> {
        let bytes = Self::estimate_bytes(&batch);
        let (should_start, should_notify) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| DBError::MutexPoisoned("raft binary write queue poisoned".to_string()))?;
            state.requests.push_back(QueuedBinaryWrite {
                batch,
                bytes,
                completion,
            });
            let should_start = !state.running;
            state.running = true;
            let should_notify =
                self.config.commit_delay.enabled && self.batch_ready_locked(&state);
            (should_start, should_notify)
        };
        if should_notify {
            self.async_notify.notify_waiters();
        }
        Ok(should_start)
    }

    async fn wait_for_coalesce(&self) {
        if !self.config.commit_delay.enabled {
            return;
        }
        let deadline =
            tokio::time::Instant::now() + Duration::from_micros(self.config.commit_delay.delay_us);
        loop {
            let notified = self.async_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let Ok(state) = self.state.lock() else {
                    return;
                };
                if self.batch_ready_locked(&state) {
                    return;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return;
            }
        }
    }

    fn drain_batch(&self) -> Result<Option<Vec<QueuedBinaryWrite>>, DBError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DBError::MutexPoisoned("raft binary write queue poisoned".to_string()))?;
        let Some(first_table) = state.requests.front().map(|item| item.batch.table.clone()) else {
            state.running = false;
            return Ok(None);
        };
        let mut batch = Vec::new();
        let mut total_bytes = 0usize;
        while batch.len() < self.config.max_batch_requests {
            let Some(next) = state.requests.front() else {
                break;
            };
            if next.batch.table != first_table {
                break;
            }
            if !batch.is_empty()
                && total_bytes.saturating_add(next.bytes) > self.config.max_batch_bytes
            {
                break;
            }
            let Some(item) = state.requests.pop_front() else {
                break;
            };
            total_bytes = total_bytes.saturating_add(item.bytes);
            batch.push(item);
        }
        Ok(Some(batch))
    }
}

struct BinaryQueueRunnerGuard {
    queue: Arc<BinaryWriteQueue>,
    finished: bool,
}

impl BinaryQueueRunnerGuard {
    fn new(queue: Arc<BinaryWriteQueue>) -> Self {
        Self {
            queue,
            finished: false,
        }
    }

    fn mark_finished(&mut self) {
        self.finished = true;
    }
}

impl Drop for BinaryQueueRunnerGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let stranded: Vec<QueuedBinaryWrite> = match self.queue.state.lock() {
            Ok(mut state) => {
                state.running = false;
                state.requests.drain(..).collect()
            }
            Err(_) => Vec::new(),
        };
        for item in stranded {
            let _ = item.completion.send(Err(DBError::StorageError(
                "raft binary append runner stopped unexpectedly".to_string(),
            )));
        }
    }
}

struct ForwardContext {
    raft: Raft<SqlRaftTypeConfig>,
    store: Arc<RwLock<SqlStore>>,
    network: SqlRaftNetwork,
    write_queue: Option<Arc<RaftSqlWriteQueue>>,
    binary_write_queue: Option<Arc<BinaryWriteQueue>>,
    binary_batch_enabled: bool,
    max_forward_hops: u8,
}

pub struct RaftSqlDatabase {
    node_id: u64,
    http_addr: SocketAddr,
    raft: Raft<SqlRaftTypeConfig>,
    store: Arc<RwLock<SqlStore>>,
    state_machine: SqlRaftStateMachine,
    log_store: SegmentedRaftLogStore<SqlRaftTypeConfig>,
    network: SqlRaftNetwork,
    peer_addrs: Arc<RwLock<BTreeMap<u64, String>>>,
    write_queue: Option<Arc<RaftSqlWriteQueue>>,
    binary_write_queue: Option<Arc<BinaryWriteQueue>>,
    single_wal_apply_enabled: bool,
    binary_batch_enabled: bool,
    commit_metrics: Arc<SqlCommitMetrics>,
    default_read_consistency: ReadConsistency,
    max_forward_hops: u8,
    server_cancel: Mutex<Option<CancellationToken>>,
    server_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl RaftSqlDatabase {
    pub async fn open(root: impl AsRef<Path>, config: RaftSqlConfig) -> Result<Self, DBError> {
        Self::open_with_transport(root, config, None).await
    }

    pub async fn open_with_transport(
        root: impl AsRef<Path>,
        config: RaftSqlConfig,
        transport: Option<Arc<dyn RaftRpcTransport>>,
    ) -> Result<Self, DBError> {
        if !config.enabled {
            return Err(DBError::StorageError(
                "raft SQL consensus layer is disabled".to_string(),
            ));
        }
        config.validate()?;

        let root = root.as_ref();
        fs::create_dir_all(root)?;
        ensure_root_marker(root)?;

        let wal_dir = root.join("raft-wal");
        let state_dir = root.join("state");
        let snapshot_dir = root.join("raft-snapshots");

        let mut lsm_config = config.lsm.clone();
        if config.single_wal_apply.enabled {
            lsm_config.external_wal = ExternalWalConfig::enabled();
            lsm_config.async_checkpoint = config.single_wal_apply.async_checkpoint;
        }

        let log_store =
            SegmentedRaftLogStore::<SqlRaftTypeConfig>::open(&wal_dir, config.wal)?;
        let store = Arc::new(RwLock::new(SqlStore::open(
            &state_dir,
            SqlStorageBackend::ColumnFamilyLsm,
            lsm_config,
        )?));
        let commit_metrics = Arc::new(SqlCommitMetrics::default());
        let state_machine = SqlRaftStateMachine::open(
            Arc::clone(&store),
            snapshot_dir,
            Arc::clone(&commit_metrics),
            config.single_wal_apply.enabled,
            config.single_wal_apply.async_checkpoint,
            config.lsm.memtable_size_threshold,
            config.secondary_indexes.enabled,
        )?;

        let peer_map: BTreeMap<u64, String> = config.peers.iter().cloned().collect();
        let peer_addrs = Arc::new(RwLock::new(peer_map));
        let effective_transport = transport.or_else(|| {
            config.binary_rpc.enabled.then(|| {
                Arc::new(TcpBinaryRaftTransport::new(config.binary_rpc)) as Arc<dyn RaftRpcTransport>
            })
        });
        let network = SqlRaftNetwork::with_transport(Arc::clone(&peer_addrs), effective_transport)?;

        let raft_config = Arc::new(
            openraft::Config {
                cluster_name: "ceredb-sql".to_string(),
                heartbeat_interval: config.heartbeat_interval_ms,
                election_timeout_min: config.election_timeout_min_ms,
                election_timeout_max: config.election_timeout_max_ms,
                snapshot_policy: SnapshotPolicy::LogsSinceLast(config.snapshot_logs_since_last),
                ..Default::default()
            }
            .validate()
            .map_err(|e| DBError::StorageError(format!("invalid openraft config: {e}")))?,
        );

        let raft = Raft::new(
            config.node_id,
            raft_config,
            network.clone(),
            log_store.clone(),
            state_machine.clone(),
        )
        .await
        .map_err(|e| DBError::StorageError(format!("failed to start raft node: {e}")))?;

        let write_queue = config
            .group_commit
            .enabled
            .then(|| Arc::new(RaftSqlWriteQueue::new(config.group_commit)));
        let binary_write_queue = (config.group_commit.enabled && config.binary_batch.enabled)
            .then(|| Arc::new(BinaryWriteQueue::new(config.group_commit)));

        let forward_ctx = Arc::new(ForwardContext {
            raft: raft.clone(),
            store: Arc::clone(&store),
            network: network.clone(),
            write_queue: write_queue.clone(),
            binary_write_queue: binary_write_queue.clone(),
            binary_batch_enabled: config.binary_batch.enabled,
            max_forward_hops: config.max_forward_hops,
        });
        let forward_handler: ForwardHandler = Arc::new(move |req| {
            let ctx = Arc::clone(&forward_ctx);
            Box::pin(async move { handle_forwarded_request(ctx, req).await })
        });

        let (http_addr, cancel, server_handle) = match start_sql_raft_server(
            raft.clone(),
            forward_handler,
            config.http_bind,
            config.binary_rpc,
        )
        .await
            {
                Ok(started) => started,
                Err(err) => {
                    let _ = raft.shutdown().await;
                    return Err(err);
                }
            };

        if let Ok(mut guard) = peer_addrs.write() {
            guard.entry(config.node_id).or_insert_with(|| http_addr.to_string());
        }

        Ok(Self {
            node_id: config.node_id,
            http_addr,
            raft,
            store,
            state_machine,
            log_store,
            network,
            peer_addrs,
            write_queue,
            binary_write_queue,
            single_wal_apply_enabled: config.single_wal_apply.enabled,
            binary_batch_enabled: config.binary_batch.enabled,
            commit_metrics,
            default_read_consistency: config.default_read_consistency,
            max_forward_hops: config.max_forward_hops,
            server_cancel: Mutex::new(Some(cancel)),
            server_handle: tokio::sync::Mutex::new(Some(server_handle)),
        })
    }

    pub async fn initialize_cluster(
        &self,
        members: BTreeMap<u64, String>,
    ) -> Result<(), DBError> {
        {
            let mut guard = self
                .peer_addrs
                .write()
                .map_err(|_| DBError::MutexPoisoned("peer_addrs lock poisoned".to_string()))?;
            for (id, addr) in &members {
                guard.insert(*id, addr.clone());
            }
        }
        let nodes: BTreeMap<u64, BasicNode> = members
            .into_iter()
            .map(|(id, addr)| (id, BasicNode::new(addr)))
            .collect();
        self.raft
            .initialize(nodes)
            .await
            .map_err(|e| DBError::StorageError(format!("raft initialize failed: {e}")))
    }

    pub async fn execute_async(&self, sql: &str) -> Result<QueryResult, DBError> {
        self.execute_with_consistency(sql, self.default_read_consistency)
            .await
    }

    pub async fn execute_with_consistency(
        &self,
        sql: &str,
        consistency: ReadConsistency,
    ) -> Result<QueryResult, DBError> {
        let statements = parse_sql_batch(sql)?;
        if statements.is_empty() {
            return Err(DBError::StorageError("empty SQL statement".to_string()));
        }

        if statements.len() == 1 {
            let stmt = statements.into_iter().next().ok_or_else(|| {
                DBError::StorageError("missing parsed SQL statement".to_string())
            })?;
            return match stmt {
                SqlStatement::Select(_) | SqlStatement::Explain(_) => {
                    self.execute_read_with_consistency(sql, consistency).await
                }
                SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback => {
                    Err(DBError::StorageError(
                        "BEGIN/COMMIT/ROLLBACK require a multi-statement batch or execute_transaction_async"
                            .to_string(),
                    ))
                }
                ref other if is_ddl_statement(other) => {
                    let req = RaftSqlRequest::IndependentBatch {
                        statements: Arc::new(vec![sql.to_string()]),
                    };
                    match self.submit_write(req).await? {
                        RaftSqlResponse::Batch(mut results) => results
                            .pop()
                            .unwrap_or_else(|| {
                                Err("DDL execution returned no result".to_string())
                            })
                            .map_err(DBError::StorageError),
                        other => Err(DBError::StorageError(format!(
                            "unexpected raft response for DDL: {other:?}"
                        ))),
                    }
                }
                _ => {
                    if let Some(queue) = &self.write_queue
                        && self.is_leader().await
                    {
                        return enqueue_raft_dml(
                            Arc::clone(queue),
                            self.raft.clone(),
                            self.network.clone(),
                            self.max_forward_hops,
                            sql.to_string(),
                        )
                        .await;
                    }
                    let req = RaftSqlRequest::IndependentBatch {
                        statements: Arc::new(vec![sql.to_string()]),
                    };
                    match self.submit_write(req).await? {
                        RaftSqlResponse::Batch(mut results) => results
                            .pop()
                            .unwrap_or_else(|| {
                                Err("DML execution returned no result".to_string())
                            })
                            .map_err(DBError::StorageError),
                        other => Err(DBError::StorageError(format!(
                            "unexpected raft response for DML: {other:?}"
                        ))),
                    }
                }
            };
        }

        let inner_stmts = split_explicit_transaction_batch(sql, &statements)?;
        let borrowed: Vec<&str> = inner_stmts.iter().map(String::as_str).collect();
        let results = self.execute_transaction_async(&borrowed).await?;
        Ok(results.into_iter().last().unwrap_or(QueryResult::DdlOk))
    }

    pub async fn execute_transaction_async(
        &self,
        statements: &[&str],
    ) -> Result<Vec<QueryResult>, DBError> {
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        let mut owned = Vec::with_capacity(statements.len());
        for sql in statements {
            let parsed = parse_sql(sql)?;
            if matches!(
                parsed,
                SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback
            ) {
                return Err(DBError::StorageError(
                    "BEGIN/COMMIT/ROLLBACK are not allowed inside execute_transaction_async"
                        .to_string(),
                ));
            }
            owned.push((*sql).to_string());
        }

        let req = RaftSqlRequest::AtomicTxn {
            statements: Arc::new(owned),
        };
        match self.submit_write(req).await? {
            RaftSqlResponse::TxnOk(results) => Ok(results),
            RaftSqlResponse::TxnErr(msg) => Err(DBError::StorageError(msg)),
            other => Err(DBError::StorageError(format!(
                "unexpected raft response for AtomicTxn: {other:?}"
            ))),
        }
    }

    pub async fn append_binary_batch_async(
        &self,
        batch: BinaryAppendBatch,
    ) -> Result<usize, DBError> {
        if !self.binary_batch_enabled {
            return Err(DBError::StorageError(
                "binary batch API is disabled".to_string(),
            ));
        }
        if batch.rows.is_empty() {
            return Ok(0);
        }
        let batch = Arc::new(batch);
        if let Some(queue) = &self.binary_write_queue
            && self.is_leader().await
        {
            return enqueue_binary_append(
                Arc::clone(queue),
                self.raft.clone(),
                self.network.clone(),
                self.max_forward_hops,
                batch,
            )
            .await;
        }
        match self.submit_write(RaftSqlRequest::BinaryAppend(batch)).await? {
            RaftSqlResponse::BinaryAppendOk(count) => Ok(count),
            RaftSqlResponse::TxnErr(msg) => Err(DBError::StorageError(msg)),
            other => Err(DBError::StorageError(format!(
                "unexpected raft response for BinaryAppend: {other:?}"
            ))),
        }
    }

    pub async fn fetch_binary_indexed_async(
        &self,
        req: BinaryIndexFetch,
        consistency: ReadConsistency,
    ) -> Result<Vec<BinaryRow>, DBError> {
        if !self.binary_batch_enabled {
            return Err(DBError::StorageError(
                "binary batch API is disabled".to_string(),
            ));
        }
        if consistency == ReadConsistency::LocalStale {
            return execute_local_binary_fetch(Arc::clone(&self.store), req).await;
        }
        match self.raft.ensure_linearizable().await {
            Ok(_) => execute_local_binary_fetch(Arc::clone(&self.store), req).await,
            Err(RaftError::APIError(check_err)) => {
                let fwd_addr = extract_leader_addr_from_check(check_err, &self.network)
                    .ok_or_else(|| {
                        DBError::StorageError("linearizable binary fetch has no known leader".to_string())
                    })?;
                let fwd_req = ForwardRequest {
                    hops: 1,
                    payload: ForwardPayload::BinaryFetch(req),
                };
                match self.network.forward_to_leader(&fwd_addr, &fwd_req).await? {
                    ForwardResponse::BinaryFetchOk(rows) => Ok(rows),
                    ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                    ForwardResponse::NotLeader { leader_id, .. } => Err(DBError::StorageError(
                        format!("forwarded binary fetch reached non-leader; leader={leader_id:?}"),
                    )),
                    ForwardResponse::WriteOk(_) | ForwardResponse::ReadOk(_) => {
                        Err(DBError::StorageError(
                            "unexpected response for forwarded binary fetch".to_string(),
                        ))
                    }
                }
            }
            Err(err) => Err(DBError::StorageError(format!(
                "linearizable binary fetch failed: {err}"
            ))),
        }
    }

    pub async fn checkpoint_local_state(&self) -> Result<(), DBError> {
        self.state_machine.checkpoint_now().await?;
        self.log_store.flush_durable()?;
        Ok(())
    }

    pub async fn trigger_snapshot(&self) -> Result<(), DBError> {
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|e| DBError::StorageError(format!("trigger snapshot failed: {e}")))
    }

    pub async fn wait_for_leader(&self, timeout: Duration) -> Result<u64, DBError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(leader_id) = self.current_leader().await {
                return Ok(leader_id);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(DBError::StorageError(
                    "timed out waiting for raft leader election".to_string(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn is_leader(&self) -> bool {
        self.current_leader().await == Some(self.node_id)
    }

    pub async fn current_leader(&self) -> Option<u64> {
        self.raft.current_leader().await
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    pub fn metrics(&self) -> RaftMetrics<u64, BasicNode> {
        self.raft.metrics().borrow().clone()
    }

    pub fn commit_metrics(&self) -> SqlCommitMetricsSnapshot {
        self.commit_metrics.snapshot()
    }

    pub fn storage_background_metrics(&self) -> Result<BackgroundMaintenanceMetrics, DBError> {
        let guard = self
            .store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        Ok(guard.background_maintenance_metrics())
    }

    pub fn block_cache_metrics(&self) -> Result<BlockCacheMetrics, DBError> {
        let guard = self
            .store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        Ok(guard.block_cache_metrics())
    }

    pub fn verify_local_storage(&self) -> Result<SqlStorageStats, DBError> {
        self.log_store.verify_wal()?;
        let guard = self
            .store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        let live_ids = Catalog::all_live_file_ids(&guard)?;
        guard.verify_storage(&live_ids)
    }

    pub async fn shutdown(&self) -> Result<(), DBError> {
        let cancel = self
            .server_cancel
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        if let Some(token) = cancel {
            token.cancel();
        }
        let handle = self.server_handle.lock().await.take();
        if let Some(jh) = handle {
            let _ = jh.await;
        }
        if self.single_wal_apply_enabled {
            self.state_machine.checkpoint_now().await?;
        }
        self.log_store.flush_durable()?;
        self.raft
            .shutdown()
            .await
            .map_err(|e| DBError::StorageError(format!("raft shutdown failed: {e}")))
    }

    async fn execute_read_with_consistency(
        &self,
        sql: &str,
        consistency: ReadConsistency,
    ) -> Result<QueryResult, DBError> {
        if consistency == ReadConsistency::LocalStale {
            return execute_local_read(Arc::clone(&self.store), sql.to_string()).await;
        }

        match self.raft.ensure_linearizable().await {
            Ok(_) => execute_local_read(Arc::clone(&self.store), sql.to_string()).await,
            Err(RaftError::APIError(check_err)) => {
                let fwd_addr = extract_leader_addr_from_check(check_err, &self.network)
                    .ok_or_else(|| {
                        DBError::StorageError("linearizable read has no known leader".to_string())
                    })?;
                let req = ForwardRequest {
                    hops: 1,
                    payload: ForwardPayload::LinearizableRead {
                        sql: sql.to_string(),
                    },
                };
                match self.network.forward_to_leader(&fwd_addr, &req).await? {
                    ForwardResponse::ReadOk(qr) => Ok(qr),
                    ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                    ForwardResponse::NotLeader { leader_id, .. } => Err(DBError::StorageError(
                        format!("forwarded read reached non-leader; leader={leader_id:?}"),
                    )),
                    ForwardResponse::WriteOk(_) | ForwardResponse::BinaryFetchOk(_) => {
                        Err(DBError::StorageError(
                            "unexpected response for forwarded read".to_string(),
                        ))
                    }
                }
            }
            Err(err) => Err(DBError::StorageError(format!(
                "linearizable read failed: {err}"
            ))),
        }
    }

    async fn submit_write(&self, req: RaftSqlRequest) -> Result<RaftSqlResponse, DBError> {
        match self.raft.client_write(req.clone()).await {
            Ok(resp) => Ok(resp.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                let addr = fwd
                    .leader_node
                    .as_ref()
                    .map(|n| n.addr.clone())
                    .filter(|a| !a.is_empty())
                    .or_else(|| fwd.leader_id.and_then(|id| self.network.lookup_peer_addr(id)))
                    .ok_or_else(|| {
                        DBError::StorageError("write has no known leader to forward to".to_string())
                    })?;
                let fwd_req = ForwardRequest {
                    hops: 1,
                    payload: ForwardPayload::Write(req),
                };
                match self.network.forward_to_leader(&addr, &fwd_req).await? {
                    ForwardResponse::WriteOk(resp) => Ok(resp),
                    ForwardResponse::Err(msg) => Err(DBError::StorageError(msg)),
                    ForwardResponse::NotLeader { leader_id, .. } => Err(DBError::StorageError(
                        format!("forwarded write reached non-leader; leader={leader_id:?}"),
                    )),
                    ForwardResponse::ReadOk(_) | ForwardResponse::BinaryFetchOk(_) => {
                        Err(DBError::StorageError(
                            "unexpected response for forwarded write".to_string(),
                        ))
                    }
                }
            }
            Err(err) => Err(DBError::StorageError(format!("raft write failed: {err}"))),
        }
    }
}

fn ensure_root_marker(root: &Path) -> Result<(), DBError> {
    let marker_path = root.join(RAFT_SQL_ROOT_MARKER);
    if marker_path.exists() {
        let existing = fs::read(&marker_path)?;
        if existing != RAFT_SQL_MARKER_CONTENT {
            return Err(DBError::Corrupted(
                "unexpected CEREDB-RAFT-SQL-V1 marker content".to_string(),
            ));
        }
        return Ok(());
    }
    fs::write(&marker_path, RAFT_SQL_MARKER_CONTENT)?;
    Ok(())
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

async fn execute_local_binary_fetch(
    store_arc: Arc<RwLock<SqlStore>>,
    req: BinaryIndexFetch,
) -> Result<Vec<BinaryRow>, DBError> {
    tokio::task::spawn_blocking(move || {
        let guard = store_arc
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        execute_binary_index_fetch(&guard, &req)
    })
    .await
    .map_err(|e| DBError::StorageError(format!("binary fetch task join failed: {e}")))?
}

async fn execute_local_read(
    store_arc: Arc<RwLock<SqlStore>>,
    sql: String,
) -> Result<QueryResult, DBError> {
    let stmt = parse_sql(&sql)?;
    tokio::task::spawn_blocking(move || {
        let guard = store_arc
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
        execute_read_statement(&guard, stmt)
    })
    .await
    .map_err(|e| DBError::StorageError(format!("read task join failed: {e}")))?
}

fn extract_leader_addr_from_check(
    err: openraft::error::CheckIsLeaderError<u64, BasicNode>,
    network: &SqlRaftNetwork,
) -> Option<String> {
    match err {
        openraft::error::CheckIsLeaderError::ForwardToLeader(fwd) => fwd
            .leader_node
            .map(|n| n.addr)
            .filter(|a| !a.is_empty())
            .or_else(|| fwd.leader_id.and_then(|id| network.lookup_peer_addr(id))),
        openraft::error::CheckIsLeaderError::QuorumNotEnough(_) => None,
    }
}

async fn enqueue_raft_dml(
    queue: Arc<RaftSqlWriteQueue>,
    raft: Raft<SqlRaftTypeConfig>,
    network: SqlRaftNetwork,
    max_forward_hops: u8,
    sql: String,
) -> Result<QueryResult, DBError> {
    let (tx, rx) = oneshot::channel();
    let should_start = queue.enqueue(sql, tx)?;
    if should_start {
        tokio::spawn(async move {
            run_raft_group_commit_loop(queue, raft, network, max_forward_hops).await;
        });
    }
    rx.await
        .map_err(|_| DBError::StorageError("raft DML write task stopped unexpectedly".to_string()))?
}

async fn run_raft_group_commit_loop(
    queue: Arc<RaftSqlWriteQueue>,
    raft: Raft<SqlRaftTypeConfig>,
    network: SqlRaftNetwork,
    max_forward_hops: u8,
) {
    let mut guard = RaftQueueRunnerGuard::new(Arc::clone(&queue));
    loop {
        queue.wait_for_coalesce().await;
        let batch = match queue.drain_batch() {
            Ok(Some(batch)) => batch,
            Ok(None) => {
                guard.mark_finished();
                return;
            }
            Err(err) => {
                let stranded: Vec<QueuedRaftWrite> = match queue.state.lock() {
                    Ok(mut state) => {
                        state.running = false;
                        state.requests.drain(..).collect()
                    }
                    Err(_) => Vec::new(),
                };
                let msg = err.to_string();
                for item in stranded {
                    let _ = item.completion.send(Err(DBError::StorageError(msg.clone())));
                }
                guard.mark_finished();
                return;
            }
        };

        let mut statements = Vec::with_capacity(batch.len());
        let mut completions = Vec::with_capacity(batch.len());
        for item in batch {
            statements.push(item.sql);
            completions.push(item.completion);
        }

        let req = RaftSqlRequest::IndependentBatch {
            statements: Arc::new(statements),
        };
        let resp = submit_write_with_forwarding(&raft, &network, req, 0, max_forward_hops).await;
        match resp {
            ForwardResponse::WriteOk(RaftSqlResponse::Batch(results)) => {
                for (completion, result) in completions.into_iter().zip(results) {
                    let _ = completion.send(result.map_err(DBError::StorageError));
                }
            }
            ForwardResponse::WriteOk(other) => {
                let msg = format!("unexpected raft batch response: {other:?}");
                for completion in completions {
                    let _ = completion.send(Err(DBError::StorageError(msg.clone())));
                }
            }
            ForwardResponse::Err(msg) => {
                for completion in completions {
                    let _ = completion.send(Err(DBError::StorageError(msg.clone())));
                }
            }
            ForwardResponse::NotLeader { leader_id, .. } => {
                let msg = format!("batch reached non-leader; leader={leader_id:?}");
                for completion in completions {
                    let _ = completion.send(Err(DBError::StorageError(msg.clone())));
                }
            }
            ForwardResponse::ReadOk(_) | ForwardResponse::BinaryFetchOk(_) => {
                for completion in completions {
                    let _ = completion.send(Err(DBError::StorageError(
                        "unexpected response for DML batch".to_string(),
                    )));
                }
            }
        }
    }
}

async fn enqueue_binary_append(
    queue: Arc<BinaryWriteQueue>,
    raft: Raft<SqlRaftTypeConfig>,
    network: SqlRaftNetwork,
    max_forward_hops: u8,
    batch: Arc<BinaryAppendBatch>,
) -> Result<usize, DBError> {
    let (tx, rx) = oneshot::channel();
    let should_start = queue.enqueue(batch, tx)?;
    if should_start {
        tokio::spawn(async move {
            run_binary_group_commit_loop(queue, raft, network, max_forward_hops).await;
        });
    }
    rx.await
        .map_err(|_| DBError::StorageError("raft binary append task stopped unexpectedly".to_string()))?
}

async fn run_binary_group_commit_loop(
    queue: Arc<BinaryWriteQueue>,
    raft: Raft<SqlRaftTypeConfig>,
    network: SqlRaftNetwork,
    max_forward_hops: u8,
) {
    let mut guard = BinaryQueueRunnerGuard::new(Arc::clone(&queue));
    loop {
        queue.wait_for_coalesce().await;
        let batch = match queue.drain_batch() {
            Ok(Some(batch)) => batch,
            Ok(None) => {
                guard.mark_finished();
                return;
            }
            Err(err) => {
                let stranded: Vec<QueuedBinaryWrite> = match queue.state.lock() {
                    Ok(mut state) => {
                        state.running = false;
                        state.requests.drain(..).collect()
                    }
                    Err(_) => Vec::new(),
                };
                let msg = err.to_string();
                for item in stranded {
                    let _ = item.completion.send(Err(DBError::StorageError(msg.clone())));
                }
                guard.mark_finished();
                return;
            }
        };

        let (req, callers) = if batch.len() == 1 {
            let mut single = batch;
            let Some(item) = single.pop() else {
                continue;
            };
            let count = item.batch.rows.len();
            (
                RaftSqlRequest::BinaryAppend(item.batch),
                vec![(count, item.completion)],
            )
        } else {
            let table = batch
                .first()
                .map(|item| item.batch.table.clone())
                .unwrap_or_default();
            let mut merged_rows = Vec::new();
            let mut callers = Vec::with_capacity(batch.len());
            for item in batch {
                callers.push((item.batch.rows.len(), item.completion));
                match Arc::try_unwrap(item.batch) {
                    Ok(owned) => merged_rows.extend(owned.rows),
                    Err(shared) => merged_rows.extend(shared.rows.iter().cloned()),
                }
            }
            (
                RaftSqlRequest::BinaryAppend(Arc::new(BinaryAppendBatch {
                    table,
                    rows: merged_rows,
                })),
                callers,
            )
        };
        let resp = submit_write_with_forwarding(&raft, &network, req, 0, max_forward_hops).await;
        match resp {
            ForwardResponse::WriteOk(RaftSqlResponse::BinaryAppendOk(_)) => {
                for (count, completion) in callers {
                    let _ = completion.send(Ok(count));
                }
            }
            ForwardResponse::WriteOk(RaftSqlResponse::TxnErr(msg)) => {
                for (_, completion) in callers {
                    let _ = completion.send(Err(DBError::StorageError(msg.clone())));
                }
            }
            ForwardResponse::WriteOk(other) => {
                let msg = format!("unexpected raft binary append response: {other:?}");
                for (_, completion) in callers {
                    let _ = completion.send(Err(DBError::StorageError(msg.clone())));
                }
            }
            ForwardResponse::Err(msg) => {
                for (_, completion) in callers {
                    let _ = completion.send(Err(DBError::StorageError(msg.clone())));
                }
            }
            ForwardResponse::NotLeader { leader_id, .. } => {
                let msg = format!("binary append batch reached non-leader; leader={leader_id:?}");
                for (_, completion) in callers {
                    let _ = completion.send(Err(DBError::StorageError(msg.clone())));
                }
            }
            ForwardResponse::ReadOk(_) | ForwardResponse::BinaryFetchOk(_) => {
                for (_, completion) in callers {
                    let _ = completion.send(Err(DBError::StorageError(
                        "unexpected response for binary append batch".to_string(),
                    )));
                }
            }
        }
    }
}

async fn handle_forwarded_request(
    ctx: Arc<ForwardContext>,
    req: ForwardRequest,
) -> ForwardResponse {
    if req.hops > ctx.max_forward_hops {
        return ForwardResponse::Err(format!(
            "exceeded max raft forward hops ({})",
            ctx.max_forward_hops
        ));
    }

    match req.payload {
        ForwardPayload::Write(raft_req) => {
            if matches!(raft_req, RaftSqlRequest::BinaryAppend(_)) && !ctx.binary_batch_enabled {
                return ForwardResponse::Err("binary batch API is disabled".to_string());
            }
            if let Some(queue) = &ctx.binary_write_queue
                && ctx.raft.current_leader().await == Some(ctx.raft.metrics().borrow().id)
                && matches!(raft_req, RaftSqlRequest::BinaryAppend(_))
            {
                let RaftSqlRequest::BinaryAppend(batch) = raft_req else {
                    return ForwardResponse::Err("unexpected non-binary raft request".to_string());
                };
                let res = enqueue_binary_append(
                    Arc::clone(queue),
                    ctx.raft.clone(),
                    ctx.network.clone(),
                    ctx.max_forward_hops,
                    batch,
                )
                .await;
                return match res {
                    Ok(count) => {
                        ForwardResponse::WriteOk(RaftSqlResponse::BinaryAppendOk(count))
                    }
                    Err(err) => ForwardResponse::Err(err.to_string()),
                };
            }
            if let Some(queue) = &ctx.write_queue
                && let RaftSqlRequest::IndependentBatch { ref statements } = raft_req
                && statements.len() == 1
                && let Ok(parsed) = parse_sql(&statements[0])
                && !is_ddl_statement(&parsed)
                && ctx.raft.current_leader().await == Some(ctx.raft.metrics().borrow().id)
            {
                let res = enqueue_raft_dml(
                    Arc::clone(queue),
                    ctx.raft.clone(),
                    ctx.network.clone(),
                    ctx.max_forward_hops,
                    statements[0].clone(),
                )
                .await;
                return match res {
                    Ok(qr) => ForwardResponse::WriteOk(RaftSqlResponse::Batch(vec![Ok(qr)])),
                    Err(err) => ForwardResponse::Err(err.to_string()),
                };
            }
            submit_write_with_forwarding(
                &ctx.raft,
                &ctx.network,
                raft_req,
                req.hops,
                ctx.max_forward_hops,
            )
            .await
        }
        ForwardPayload::LinearizableRead { sql } => match ctx.raft.ensure_linearizable().await {
            Ok(_) => match execute_local_read(Arc::clone(&ctx.store), sql).await {
                Ok(qr) => ForwardResponse::ReadOk(qr),
                Err(err) => ForwardResponse::Err(err.to_string()),
            },
            Err(RaftError::APIError(check_err)) => {
                let (leader_id, leader_addr) = match check_err {
                    openraft::error::CheckIsLeaderError::ForwardToLeader(fwd) => {
                        let addr = fwd
                            .leader_node
                            .map(|n| n.addr)
                            .filter(|a| !a.is_empty())
                            .or_else(|| fwd.leader_id.and_then(|id| ctx.network.lookup_peer_addr(id)));
                        (fwd.leader_id, addr)
                    }
                    openraft::error::CheckIsLeaderError::QuorumNotEnough(_) => (None, None),
                };
                if req.hops < ctx.max_forward_hops
                    && let Some(ref addr) = leader_addr
                {
                    let next = ForwardRequest {
                        hops: req.hops.saturating_add(1),
                        payload: ForwardPayload::LinearizableRead { sql },
                    };
                    match ctx.network.forward_to_leader(addr, &next).await {
                        Ok(resp) => resp,
                        Err(err) => ForwardResponse::Err(err.to_string()),
                    }
                } else {
                    ForwardResponse::NotLeader {
                        leader_id,
                        leader_addr,
                    }
                }
            }
            Err(err) => ForwardResponse::Err(err.to_string()),
        },
        ForwardPayload::BinaryFetch(fetch_req) => {
            if !ctx.binary_batch_enabled {
                return ForwardResponse::Err("binary batch API is disabled".to_string());
            }
            match ctx.raft.ensure_linearizable().await {
                Ok(_) => match execute_local_binary_fetch(Arc::clone(&ctx.store), fetch_req).await {
                    Ok(rows) => ForwardResponse::BinaryFetchOk(rows),
                    Err(err) => ForwardResponse::Err(err.to_string()),
                },
                Err(RaftError::APIError(check_err)) => {
                    let (leader_id, leader_addr) = match check_err {
                        openraft::error::CheckIsLeaderError::ForwardToLeader(fwd) => {
                            let addr = fwd
                                .leader_node
                                .map(|n| n.addr)
                                .filter(|a| !a.is_empty())
                                .or_else(|| {
                                    fwd.leader_id.and_then(|id| ctx.network.lookup_peer_addr(id))
                                });
                            (fwd.leader_id, addr)
                        }
                        openraft::error::CheckIsLeaderError::QuorumNotEnough(_) => (None, None),
                    };
                    if req.hops < ctx.max_forward_hops
                        && let Some(ref addr) = leader_addr
                    {
                        let next = ForwardRequest {
                            hops: req.hops.saturating_add(1),
                            payload: ForwardPayload::BinaryFetch(fetch_req),
                        };
                        match ctx.network.forward_to_leader(addr, &next).await {
                            Ok(resp) => resp,
                            Err(err) => ForwardResponse::Err(err.to_string()),
                        }
                    } else {
                        ForwardResponse::NotLeader {
                            leader_id,
                            leader_addr,
                        }
                    }
                }
                Err(err) => ForwardResponse::Err(err.to_string()),
            }
        }
    }
}

async fn submit_write_with_forwarding(
    raft: &Raft<SqlRaftTypeConfig>,
    network: &SqlRaftNetwork,
    req: RaftSqlRequest,
    hops: u8,
    max_forward_hops: u8,
) -> ForwardResponse {
    match raft.client_write(req.clone()).await {
        Ok(resp) => ForwardResponse::WriteOk(resp.data),
        Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
            let leader_addr = fwd
                .leader_node
                .map(|n| n.addr)
                .filter(|a| !a.is_empty())
                .or_else(|| fwd.leader_id.and_then(|id| network.lookup_peer_addr(id)));
            if hops < max_forward_hops
                && let Some(ref addr) = leader_addr
            {
                let next = ForwardRequest {
                    hops: hops.saturating_add(1),
                    payload: ForwardPayload::Write(req),
                };
                match network.forward_to_leader(addr, &next).await {
                    Ok(resp) => resp,
                    Err(err) => ForwardResponse::Err(err.to_string()),
                }
            } else {
                ForwardResponse::NotLeader {
                    leader_id: fwd.leader_id,
                    leader_addr,
                }
            }
        }
        Err(err) => ForwardResponse::Err(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::types::SqlValue;
    use tempfile::TempDir;

    fn make_node_config(
        node_id: u64,
        http_bind: SocketAddr,
        peers: Vec<(u64, String)>,
        snapshot_logs_since_last: u64,
    ) -> RaftSqlConfig {
        let mut cfg = RaftSqlConfig::enabled(node_id, http_bind, peers);
        cfg.snapshot_logs_since_last = snapshot_logs_since_last;
        cfg.election_timeout_min_ms = 120;
        cfg.election_timeout_max_ms = 240;
        cfg.heartbeat_interval_ms = 40;
        cfg
    }

    async fn open_three_node_cluster(
        snapshot_logs_since_last: u64,
    ) -> (Vec<TempDir>, Vec<RaftSqlDatabase>, BTreeMap<u64, String>) {
        open_three_node_cluster_with(snapshot_logs_since_last, |_| {}).await
    }

    async fn open_three_node_cluster_with<F>(
        snapshot_logs_since_last: u64,
        customize: F,
    ) -> (Vec<TempDir>, Vec<RaftSqlDatabase>, BTreeMap<u64, String>)
    where
        F: Fn(&mut RaftSqlConfig),
    {
        let mut dirs = Vec::new();
        let mut nodes = Vec::new();
        let mut members = BTreeMap::new();

        for node_id in 1u64..=3 {
            let dir = TempDir::new().expect("tempdir");
            let bind = SocketAddr::from(([127, 0, 0, 1], 0));
            let mut cfg = make_node_config(node_id, bind, Vec::new(), snapshot_logs_since_last);
            customize(&mut cfg);
            let db = RaftSqlDatabase::open(dir.path(), cfg)
                .await
                .expect("open raft node");
            members.insert(node_id, db.http_addr().to_string());
            dirs.push(dir);
            nodes.push(db);
        }

        for node in &nodes {
            let mut guard = node.peer_addrs.write().expect("peer_addrs lock");
            for (id, addr) in &members {
                guard.insert(*id, addr.clone());
            }
        }

        nodes[0]
            .initialize_cluster(members.clone())
            .await
            .expect("initialize cluster");

        for node in &nodes {
            node.wait_for_leader(Duration::from_secs(5))
                .await
                .expect("wait for leader");
        }

        (dirs, nodes, members)
    }

    async fn wait_for_applied_at_least(node: &RaftSqlDatabase, min_index: u64) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let applied = node.metrics().last_applied.map(|id| id.index).unwrap_or(0);
            if applied >= min_index {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node {} stuck at applied={}, expected >= {}",
                node.node_id(),
                applied,
                min_index
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn raft_sql_config_default_fails_closed() {
        let parent = TempDir::new().expect("tempdir");
        let target = parent.path().join("should-not-exist");
        let cfg = RaftSqlConfig::default();
        assert!(!cfg.enabled);
        let err = RaftSqlDatabase::open(&target, cfg)
            .await
            .err()
            .expect("default config must fail closed");
        assert!(matches!(err, DBError::StorageError(_)));
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn three_node_election_atomic_commit_rollback_and_forwarding() {
        let (_dirs, nodes, _members) = open_three_node_cluster(1000).await;

        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let follower_idx = nodes
            .iter()
            .position(|n| n.node_id() != leader_id)
            .expect("follower");
        let follower = &nodes[follower_idx];

        follower
            .execute_async(
                "CREATE TABLE accounts (id BIGINT NOT NULL, balance BIGINT NOT NULL, PRIMARY KEY (id))",
            )
            .await
            .expect("follower forwarded DDL");

        let commit_results = follower
            .execute_transaction_async(&[
                "INSERT INTO accounts (id, balance) VALUES (1, 100)",
                "INSERT INTO accounts (id, balance) VALUES (2, 200)",
            ])
            .await
            .expect("atomic txn commit");
        assert_eq!(commit_results.len(), 2);

        let rollback_err = follower
            .execute_transaction_async(&[
                "INSERT INTO accounts (id, balance) VALUES (3, 300)",
                "INSERT INTO accounts (id, balance) VALUES (1, 999)",
            ])
            .await
            .expect_err("duplicate PK must abort atomic txn");
        assert!(matches!(rollback_err, DBError::StorageError(_)));

        let leader_idx = nodes
            .iter()
            .position(|n| n.node_id() == leader_id)
            .expect("leader idx");
        let target_applied = nodes[leader_idx]
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("leader applied index");

        for node in &nodes {
            wait_for_applied_at_least(node, target_applied).await;
            let res = node
                .execute_with_consistency(
                    "SELECT id, balance FROM accounts ORDER BY id",
                    ReadConsistency::Linearizable,
                )
                .await
                .expect("linearizable select");
            assert_eq!(
                res,
                QueryResult::Rows {
                    columns: vec!["id".to_string(), "balance".to_string()],
                    rows: vec![
                        vec![SqlValue::BigInt(1), SqlValue::BigInt(100)],
                        vec![SqlValue::BigInt(2), SqlValue::BigInt(200)],
                    ],
                }
            );
        }

        for node in nodes {
            node.shutdown().await.expect("shutdown node");
        }
    }

    #[tokio::test]
    async fn three_node_snapshot_catchup_and_leader_failover() {
        let (dirs, mut nodes, members) = open_three_node_cluster(5).await;

        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let follower_idx = nodes
            .iter()
            .position(|n| n.node_id() != leader_id)
            .expect("follower");
        let follower_id = nodes[follower_idx].node_id();
        let follower_addr: SocketAddr = members[&follower_id].parse().expect("follower addr");

        let stopped_follower = nodes.remove(follower_idx);
        stopped_follower.shutdown().await.expect("stop follower");
        drop(stopped_follower);

        let leader_ref = nodes
            .iter()
            .find(|n| n.node_id() == leader_id)
            .expect("leader ref");

        leader_ref
            .execute_async("CREATE TABLE kv (id BIGINT NOT NULL, val TEXT NOT NULL, PRIMARY KEY (id))")
            .await
            .expect("create table");
        for i in 1..=12i64 {
            leader_ref
                .execute_async(&format!("INSERT INTO kv (id, val) VALUES ({i}, 'v{i}')"))
                .await
                .expect("insert row");
        }
        leader_ref
            .trigger_snapshot()
            .await
            .expect("trigger snapshot");
        for i in 13..=16i64 {
            leader_ref
                .execute_async(&format!("INSERT INTO kv (id, val) VALUES ({i}, 'v{i}')"))
                .await
                .expect("insert post-snapshot row");
        }
        let target_applied = leader_ref
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("leader last_applied");

        let follower_dir = dirs[(follower_id - 1) as usize].path().to_path_buf();
        let peers_vec: Vec<(u64, String)> = members
            .iter()
            .map(|(id, addr)| (*id, addr.clone()))
            .collect();
        let restarted_cfg = make_node_config(follower_id, follower_addr, peers_vec, 5);
        let restarted_follower = RaftSqlDatabase::open(&follower_dir, restarted_cfg)
            .await
            .expect("restart follower");

        wait_for_applied_at_least(&restarted_follower, target_applied).await;
        let caught_up = restarted_follower
            .execute_with_consistency(
                "SELECT id, val FROM kv ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("read caught-up follower");
        if let QueryResult::Rows { rows, .. } = caught_up {
            assert_eq!(rows.len(), 16);
        } else {
            panic!("expected rows from SELECT");
        }

        let old_leader_idx = nodes
            .iter()
            .position(|n| n.node_id() == leader_id)
            .expect("old leader idx");
        let old_leader = nodes.remove(old_leader_idx);
        old_leader.shutdown().await.expect("shutdown old leader");
        drop(old_leader);

        let mut survivors = nodes;
        survivors.push(restarted_follower);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let new_leader_id = loop {
            if let Some(id) = survivors[0].current_leader().await
                && id != leader_id
            {
                break id;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for new leader != {leader_id}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_ne!(new_leader_id, leader_id);

        survivors[0]
            .execute_transaction_async(&[
                "INSERT INTO kv (id, val) VALUES (17, 'post-failover-17')",
                "INSERT INTO kv (id, val) VALUES (18, 'post-failover-18')",
            ])
            .await
            .expect("post-failover atomic txn");

        let final_leader = survivors
            .iter()
            .find(|n| n.node_id() == new_leader_id)
            .expect("new leader");
        let final_applied = final_leader
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("new leader applied");

        for survivor in &survivors {
            wait_for_applied_at_least(survivor, final_applied).await;
            let res = survivor
                .execute_with_consistency(
                    "SELECT id FROM kv ORDER BY id",
                    ReadConsistency::Linearizable,
                )
                .await
                .expect("post-failover select");
            if let QueryResult::Rows { rows, .. } = res {
                assert_eq!(rows.len(), 18);
            } else {
                panic!("expected rows from post-failover SELECT");
            }
            survivor
                .verify_local_storage()
                .expect("verify surviving node storage");
        }

        for survivor in survivors {
            survivor.shutdown().await.expect("shutdown survivor");
        }
    }

    #[tokio::test]
    async fn new_streaming_flags_default_fail_closed() {
        use crate::storage::raft_wal::DurabilityMode;

        let cfg = RaftSqlConfig::default();
        assert!(!cfg.single_wal_apply.enabled);
        assert!(!cfg.secondary_indexes.enabled);
        assert!(!cfg.binary_batch.enabled);
        assert_eq!(cfg.wal.durability, DurabilityMode::Fsync);
        assert!(!SingleWalApplyConfig::default().enabled);
        assert!(!SecondaryIndexConfig::default().enabled);
        assert!(!BinaryBatchConfig::default().enabled);

        let dir = TempDir::new().expect("tempdir");
        let bind = SocketAddr::from(([127, 0, 0, 1], 0));
        let node_cfg = make_node_config(1, bind, Vec::new(), 1000);
        let node = RaftSqlDatabase::open(dir.path(), node_cfg)
            .await
            .expect("open node");

        let append_err = node
            .append_binary_batch_async(BinaryAppendBatch {
                table: "outbox".to_string(),
                rows: vec![BinaryRow {
                    values: vec![SqlValue::BigInt(1)],
                }],
            })
            .await
            .expect_err("binary append must fail closed");
        assert!(matches!(append_err, DBError::StorageError(_)));

        let fetch_err = node
            .fetch_binary_indexed_async(
                BinaryIndexFetch {
                    table: "outbox".to_string(),
                    index_name: "idx".to_string(),
                    prefix_values: Vec::new(),
                    after_cursor: Vec::new(),
                    limit: 10,
                },
                ReadConsistency::LocalStale,
            )
            .await
            .expect_err("binary fetch must fail closed");
        assert!(matches!(fetch_err, DBError::StorageError(_)));

        node.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn three_node_single_wal_crash_before_checkpoint_replays_exact_once() {
        let (dirs, mut nodes, members) = open_three_node_cluster_with(1000, |cfg| {
            cfg.single_wal_apply = SingleWalApplyConfig::enabled();
            cfg.lsm.memtable_size_threshold = 64 * 1024 * 1024;
        })
        .await;

        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let leader_idx = nodes
            .iter()
            .position(|n| n.node_id() == leader_id)
            .expect("leader idx");
        nodes[leader_idx]
            .execute_async("CREATE TABLE events (id BIGINT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (id))")
            .await
            .expect("create table");
        for i in 1..=5i64 {
            nodes[leader_idx]
                .execute_async(&format!(
                    "INSERT INTO events (id, payload) VALUES ({i}, 'p{i}')"
                ))
                .await
                .expect("insert initial row");
        }
        let initial_applied = nodes[leader_idx]
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("initial applied");
        for node in &nodes {
            wait_for_applied_at_least(node, initial_applied).await;
        }

        let follower_idx = nodes
            .iter()
            .position(|n| n.node_id() != leader_id)
            .expect("follower idx");
        let follower_id = nodes[follower_idx].node_id();
        let follower_addr: SocketAddr = members[&follower_id].parse().expect("follower addr");
        let crashed_follower = nodes.remove(follower_idx);
        if let Some(cancel) = crashed_follower
            .server_cancel
            .lock()
            .ok()
            .and_then(|mut slot| slot.take())
        {
            cancel.cancel();
        }
        if let Some(jh) = crashed_follower.server_handle.lock().await.take() {
            let _ = jh.await;
        }
        crashed_follower
            .raft
            .shutdown()
            .await
            .expect("simulated crash shutdown without checkpoint");
        drop(crashed_follower);

        let leader_ref = nodes
            .iter()
            .find(|n| n.node_id() == leader_id)
            .expect("leader ref");
        for i in 6..=10i64 {
            leader_ref
                .execute_async(&format!(
                    "INSERT INTO events (id, payload) VALUES ({i}, 'p{i}')"
                ))
                .await
                .expect("insert row while follower down");
        }
        let final_applied = leader_ref
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("final applied");

        let follower_dir = dirs[(follower_id - 1) as usize].path().to_path_buf();
        let peers_vec: Vec<(u64, String)> = members
            .iter()
            .map(|(id, addr)| (*id, addr.clone()))
            .collect();
        let mut restarted_cfg = make_node_config(follower_id, follower_addr, peers_vec, 1000);
        restarted_cfg.single_wal_apply = SingleWalApplyConfig::enabled();
        restarted_cfg.lsm.memtable_size_threshold = 64 * 1024 * 1024;
        let restarted = RaftSqlDatabase::open(&follower_dir, restarted_cfg)
            .await
            .expect("reopen crashed follower");
        wait_for_applied_at_least(&restarted, final_applied).await;

        let expected = leader_ref
            .execute_with_consistency(
                "SELECT id, payload FROM events ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("leader select");
        let actual = restarted
            .execute_with_consistency(
                "SELECT id, payload FROM events ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("restarted follower select");
        assert_eq!(actual, expected);
        if let QueryResult::Rows { rows, .. } = actual {
            assert_eq!(rows.len(), 10);
        } else {
            panic!("expected rows");
        }

        restarted.verify_local_storage().expect("verify follower");
        restarted.shutdown().await.expect("shutdown restarted");
        for node in nodes {
            node.verify_local_storage().expect("verify node");
            node.shutdown().await.expect("shutdown node");
        }
    }

    #[tokio::test]
    async fn three_node_quorum_mem_single_wal_index_and_binary_batch() {
        use crate::storage::raft_wal::DurabilityMode;

        let (_dirs, nodes, _members) = open_three_node_cluster_with(1000, |cfg| {
            cfg.wal = RaftWalConfig::enabled().with_durability(DurabilityMode::QuorumMemory);
            cfg.single_wal_apply = SingleWalApplyConfig::enabled();
            cfg.secondary_indexes = SecondaryIndexConfig::enabled();
            cfg.binary_batch = BinaryBatchConfig::enabled();
            cfg.group_commit = GroupCommitConfig::enabled();
        })
        .await;

        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let leader_idx = nodes
            .iter()
            .position(|n| n.node_id() == leader_id)
            .expect("leader idx");
        let follower_idx = nodes
            .iter()
            .position(|n| n.node_id() != leader_id)
            .expect("follower idx");

        let leader = &nodes[leader_idx];
        let follower = &nodes[follower_idx];

        leader
            .execute_async(
                "CREATE TABLE outbox (id BIGINT NOT NULL, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (id))",
            )
            .await
            .expect("create outbox");
        leader
            .execute_async("CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)")
            .await
            .expect("create index");

        let batch_leader = BinaryAppendBatch {
            table: "outbox".to_string(),
            rows: vec![
                BinaryRow {
                    values: vec![
                        SqlValue::BigInt(1),
                        SqlValue::Int(7),
                        SqlValue::BigInt(10),
                        SqlValue::Text("a".to_string()),
                    ],
                },
                BinaryRow {
                    values: vec![
                        SqlValue::BigInt(2),
                        SqlValue::Int(7),
                        SqlValue::BigInt(20),
                        SqlValue::Text("b".to_string()),
                    ],
                },
            ],
        };
        let batch_follower = BinaryAppendBatch {
            table: "outbox".to_string(),
            rows: vec![
                BinaryRow {
                    values: vec![
                        SqlValue::BigInt(3),
                        SqlValue::Int(7),
                        SqlValue::BigInt(30),
                        SqlValue::Text("c".to_string()),
                    ],
                },
                BinaryRow {
                    values: vec![
                        SqlValue::BigInt(4),
                        SqlValue::Int(8),
                        SqlValue::BigInt(5),
                        SqlValue::Text("other".to_string()),
                    ],
                },
            ],
        };

        let (r1, r2) = tokio::join!(
            leader.append_binary_batch_async(batch_leader),
            follower.append_binary_batch_async(batch_follower)
        );
        assert_eq!(r1.expect("leader append"), 2);
        assert_eq!(r2.expect("follower append"), 2);

        let page1 = follower
            .fetch_binary_indexed_async(
                BinaryIndexFetch {
                    table: "outbox".to_string(),
                    index_name: "idx_outbox_poll".to_string(),
                    prefix_values: vec![SqlValue::Int(7)],
                    after_cursor: Vec::new(),
                    limit: 2,
                },
                ReadConsistency::Linearizable,
            )
            .await
            .expect("linearizable follower binary fetch page1");
        assert_eq!(page1.len(), 2);
        assert_eq!(page1[0].values[0], SqlValue::BigInt(1));
        assert_eq!(page1[1].values[0], SqlValue::BigInt(2));

        let page2 = follower
            .fetch_binary_indexed_async(
                BinaryIndexFetch {
                    table: "outbox".to_string(),
                    index_name: "idx_outbox_poll".to_string(),
                    prefix_values: vec![SqlValue::Int(7)],
                    after_cursor: vec![SqlValue::BigInt(20), SqlValue::BigInt(2)],
                    limit: 2,
                },
                ReadConsistency::Linearizable,
            )
            .await
            .expect("linearizable follower binary fetch page2");
        assert_eq!(page2.len(), 1);
        assert_eq!(page2[0].values[0], SqlValue::BigInt(3));

        let target_applied = leader
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("leader applied");
        wait_for_applied_at_least(follower, target_applied).await;

        let stale = follower
            .fetch_binary_indexed_async(
                BinaryIndexFetch {
                    table: "outbox".to_string(),
                    index_name: "idx_outbox_poll".to_string(),
                    prefix_values: vec![SqlValue::Int(7)],
                    after_cursor: Vec::new(),
                    limit: 10,
                },
                ReadConsistency::LocalStale,
            )
            .await
            .expect("local stale binary fetch");
        assert_eq!(stale.len(), 3);

        let sql_res = follower
            .execute_with_consistency(
                "SELECT id, shard_key, txid, payload FROM outbox WHERE shard_key = 7 ORDER BY txid, id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("sql select");
        let stale_rows: Vec<Vec<SqlValue>> = stale.into_iter().map(|r| r.values).collect();
        assert_eq!(
            sql_res,
            QueryResult::Rows {
                columns: vec![
                    "id".to_string(),
                    "shard_key".to_string(),
                    "txid".to_string(),
                    "payload".to_string(),
                ],
                rows: stale_rows,
            }
        );

        for node in nodes {
            node.verify_local_storage().expect("verify storage");
            node.shutdown().await.expect("shutdown node");
        }
    }

    #[tokio::test]
    async fn three_node_single_wal_async_checkpoint_reads_and_crash_replay() {
        let (dirs, mut nodes, members) = open_three_node_cluster_with(1000, |cfg| {
            cfg.single_wal_apply = SingleWalApplyConfig::enabled()
                .with_async_checkpoint(AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(2));
            cfg.lsm.memtable_size_threshold = 256;
            cfg.secondary_indexes = SecondaryIndexConfig::enabled();
            cfg.binary_batch = BinaryBatchConfig::enabled();
        })
        .await;

        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let leader_idx = nodes
            .iter()
            .position(|n| n.node_id() == leader_id)
            .expect("leader idx");
        nodes[leader_idx]
            .execute_async("CREATE TABLE events (id BIGINT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (id))")
            .await
            .expect("create table");

        for batch_idx in 0..20i64 {
            let start = batch_idx * 4 + 1;
            let mut rows = Vec::new();
            for offset in 0..4i64 {
                let id = start + offset;
                rows.push(BinaryRow {
                    values: vec![
                        SqlValue::BigInt(id),
                        SqlValue::Text(format!("payload-{id:04}-{}", "x".repeat(48))),
                    ],
                });
            }
            let append_fut = nodes[leader_idx].append_binary_batch_async(BinaryAppendBatch {
                table: "events".to_string(),
                rows,
            });
            let read_fut = nodes[leader_idx].execute_with_consistency(
                "SELECT id FROM events",
                ReadConsistency::LocalStale,
            );
            let (appended, read_res) = tokio::join!(append_fut, read_fut);
            assert_eq!(appended.expect("append"), 4);
            assert!(matches!(read_res.expect("read"), QueryResult::Rows { .. }));
        }

        let target_applied = nodes[leader_idx]
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("target applied");
        for node in &nodes {
            wait_for_applied_at_least(node, target_applied).await;
        }
        assert!(
            nodes[leader_idx]
                .storage_background_metrics()
                .expect("bg metrics")
                .flushes
                > 0
        );

        let follower_idx = nodes
            .iter()
            .position(|n| n.node_id() != leader_id)
            .expect("follower idx");
        let follower_id = nodes[follower_idx].node_id();
        let follower_addr: SocketAddr = members[&follower_id].parse().expect("follower addr");
        let crashed_follower = nodes.remove(follower_idx);
        if let Some(cancel) = crashed_follower
            .server_cancel
            .lock()
            .ok()
            .and_then(|mut slot| slot.take())
        {
            cancel.cancel();
        }
        if let Some(jh) = crashed_follower.server_handle.lock().await.take() {
            let _ = jh.await;
        }
        crashed_follower
            .raft
            .shutdown()
            .await
            .expect("simulated crash");
        drop(crashed_follower);

        let leader_ref = nodes
            .iter()
            .find(|n| n.node_id() == leader_id)
            .expect("leader ref");
        for id in 81..=90i64 {
            leader_ref
                .append_binary_batch_async(BinaryAppendBatch {
                    table: "events".to_string(),
                    rows: vec![BinaryRow {
                        values: vec![
                            SqlValue::BigInt(id),
                            SqlValue::Text(format!("after-crash-{id:04}-{}", "y".repeat(48))),
                        ],
                    }],
                })
                .await
                .expect("post-crash append");
        }
        let final_applied = leader_ref
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("final applied");

        let follower_dir = dirs[(follower_id - 1) as usize].path().to_path_buf();
        let peers_vec: Vec<(u64, String)> = members
            .iter()
            .map(|(id, addr)| (*id, addr.clone()))
            .collect();
        let mut restarted_cfg = make_node_config(follower_id, follower_addr, peers_vec, 1000);
        restarted_cfg.single_wal_apply = SingleWalApplyConfig::enabled()
            .with_async_checkpoint(AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(2));
        restarted_cfg.lsm.memtable_size_threshold = 256;
        restarted_cfg.secondary_indexes = SecondaryIndexConfig::enabled();
        restarted_cfg.binary_batch = BinaryBatchConfig::enabled();
        let restarted = RaftSqlDatabase::open(&follower_dir, restarted_cfg)
            .await
            .expect("reopen follower");
        wait_for_applied_at_least(&restarted, final_applied).await;

        let expected = leader_ref
            .execute_with_consistency(
                "SELECT id, payload FROM events ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("leader select");
        let actual = restarted
            .execute_with_consistency(
                "SELECT id, payload FROM events ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("restarted select");
        assert_eq!(actual, expected);
        assert!(matches!(actual, QueryResult::Rows { rows, .. } if rows.len() == 90));

        restarted.verify_local_storage().expect("verify follower");
        restarted.shutdown().await.expect("shutdown follower");
        for node in nodes {
            node.verify_local_storage().expect("verify node");
            node.shutdown().await.expect("shutdown node");
        }
    }

    #[test]
    fn crft_frame_codec_round_trip_and_rejects_corruption() {
        let payload = b"hello-raft-frame".to_vec();
        let encoded = encode_frame(42, RpcOp::AppendEntries, FLAG_OK, &payload, 1024)
            .expect("encode frame");
        let decoded = decode_frame(&encoded, 1024).expect("decode frame");
        assert_eq!(decoded.req_id, 42);
        assert_eq!(decoded.op, RpcOp::AppendEntries);
        assert_eq!(decoded.flags, FLAG_OK);
        assert_eq!(decoded.payload, payload);

        let mut bad_crc = encoded.clone();
        bad_crc[14] ^= 0x01;
        assert!(matches!(decode_frame(&bad_crc, 1024), Err(DBError::Corrupted(_))));

        assert!(matches!(
            decode_frame(&encoded[..encoded.len() - 1], 1024),
            Err(DBError::Corrupted(_))
        ));
        assert!(matches!(decode_frame(&encoded[..5], 1024), Err(DBError::Corrupted(_))));

        let mut bad_op = encoded.clone();
        bad_op[8] = 99;
        assert!(matches!(decode_frame(&bad_op, 1024), Err(DBError::Corrupted(_))));

        assert!(matches!(
            encode_frame(1, RpcOp::Vote, FLAG_OK, &vec![0u8; 2048], 1024),
            Err(DBError::StorageError(_))
        ));
        assert!(matches!(
            decode_frame(&encoded, 4),
            Err(DBError::Corrupted(_))
        ));
    }

    #[test]
    fn arc_raft_sql_request_serde_round_trip_and_cheap_clone() {
        let statements = Arc::new(vec![
            "INSERT INTO t (id) VALUES (1)".to_string(),
            "INSERT INTO t (id) VALUES (2)".to_string(),
        ]);
        let req = RaftSqlRequest::AtomicTxn {
            statements: Arc::clone(&statements),
        };
        let cloned = req.clone();
        assert_eq!(Arc::strong_count(&statements), 3);
        let RaftSqlRequest::AtomicTxn {
            statements: cloned_stmts,
        } = &cloned
        else {
            panic!("expected AtomicTxn");
        };
        assert!(Arc::ptr_eq(&statements, cloned_stmts));

        let json = serde_json::to_vec(&req).expect("json serialize");
        let decoded_json: RaftSqlRequest = serde_json::from_slice(&json).expect("json deserialize");
        assert_eq!(decoded_json, req);

        let bin_req = RaftSqlRequest::BinaryAppend(Arc::new(BinaryAppendBatch {
            table: "events".to_string(),
            rows: vec![BinaryRow {
                values: vec![SqlValue::BigInt(1), SqlValue::Text("ok".to_string())],
            }],
        }));
        let bin_bytes = bincode::serialize(&bin_req).expect("bincode serialize");
        let decoded_bin: RaftSqlRequest =
            bincode::deserialize(&bin_bytes).expect("bincode deserialize");
        assert_eq!(decoded_bin, bin_req);
    }

    #[test]
    fn openraft_rpc_messages_bincode_round_trip() {
        use openraft::raft::{
            AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
            InstallSnapshotResponse, VoteRequest, VoteResponse,
        };
        use openraft::{LeaderId, LogId, SnapshotMeta, StoredMembership, Vote};

        let leader_id = LeaderId::new(1, 1);
        let vote = Vote::new(1, 1);
        let vote_req = VoteRequest::new(vote, Some(LogId::new(leader_id, 5)));
        let vote_bytes = bincode::serialize(&vote_req).expect("encode vote req");
        let vote_decoded: VoteRequest<u64> =
            bincode::deserialize(&vote_bytes).expect("decode vote req");
        assert_eq!(vote_decoded, vote_req);

        let vote_resp = VoteResponse::new(vote, Some(LogId::new(leader_id, 5)), true);
        let vote_resp_bytes = bincode::serialize(&vote_resp).expect("encode vote resp");
        let vote_resp_decoded: VoteResponse<u64> =
            bincode::deserialize(&vote_resp_bytes).expect("decode vote resp");
        assert_eq!(vote_resp_decoded, vote_resp);

        let append_req = AppendEntriesRequest::<SqlRaftTypeConfig> {
            vote,
            prev_log_id: Some(LogId::new(leader_id, 4)),
            entries: Vec::new(),
            leader_commit: Some(LogId::new(leader_id, 3)),
        };
        let append_bytes = bincode::serialize(&append_req).expect("encode append req");
        let append_decoded: AppendEntriesRequest<SqlRaftTypeConfig> =
            bincode::deserialize(&append_bytes).expect("decode append req");
        assert_eq!(append_decoded.vote, append_req.vote);
        assert_eq!(append_decoded.prev_log_id, append_req.prev_log_id);
        assert_eq!(append_decoded.entries.len(), append_req.entries.len());
        assert_eq!(append_decoded.leader_commit, append_req.leader_commit);

        let append_resp = AppendEntriesResponse::Success;
        let append_resp_bytes = bincode::serialize(&append_resp).expect("encode append resp");
        let append_resp_decoded: AppendEntriesResponse<u64> =
            bincode::deserialize(&append_resp_bytes).expect("decode append resp");
        assert_eq!(append_resp_decoded, append_resp);

        let snap_req = InstallSnapshotRequest::<SqlRaftTypeConfig> {
            vote,
            meta: SnapshotMeta {
                last_log_id: Some(LogId::new(leader_id, 1)),
                last_membership: StoredMembership::default(),
                snapshot_id: "1-1-1".to_string(),
            },
            offset: 0,
            data: vec![1, 2, 3, 4],
            done: true,
        };
        let snap_bytes = bincode::serialize(&snap_req).expect("encode snapshot req");
        let snap_decoded: InstallSnapshotRequest<SqlRaftTypeConfig> =
            bincode::deserialize(&snap_bytes).expect("decode snapshot req");
        assert_eq!(snap_decoded, snap_req);

        let snap_resp = InstallSnapshotResponse { vote };
        let snap_resp_bytes = bincode::serialize(&snap_resp).expect("encode snapshot resp");
        let snap_resp_decoded: InstallSnapshotResponse<u64> =
            bincode::deserialize(&snap_resp_bytes).expect("decode snapshot resp");
        assert_eq!(snap_resp_decoded, snap_resp);
    }

    #[tokio::test]
    async fn binary_rpc_default_disabled_and_server_drops_crft_magic() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cfg = BinaryRpcConfig::default();
        assert!(!cfg.enabled);
        assert!(cfg.validate().is_ok());
        assert!(BinaryRpcConfig::enabled().with_max_frame_bytes(512).validate().is_err());
        assert!(BinaryRpcConfig::enabled().with_rpc_timeout_ms(0).validate().is_err());

        let dir = TempDir::new().expect("tempdir");
        let node_cfg = make_node_config(1, SocketAddr::from(([127, 0, 0, 1], 0)), Vec::new(), 1000);
        assert!(!node_cfg.binary_rpc.enabled);
        let node = RaftSqlDatabase::open(dir.path(), node_cfg)
            .await
            .expect("open node");

        let mut stream = tokio::net::TcpStream::connect(node.http_addr())
            .await
            .expect("connect");
        stream.write_all(b"CRFT\x01").await.expect("write crft");
        stream.flush().await.expect("flush");
        let mut buf = [0u8; 16];
        let read_res = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
            .await
            .expect("read timeout");
        match read_res {
            Ok(0) => {}
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("expected server to drop CRFT connection, got {other:?}"),
        }

        let metrics_url = format!("http://{}/raft/metrics", node.http_addr());
        let resp = reqwest::get(&metrics_url).await.expect("get metrics");
        assert_eq!(resp.status(), reqwest::StatusCode::OK);

        node.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn three_node_binary_tcp_cluster_and_http_metrics_on_same_port() {
        let (_dirs, nodes, _members) = open_three_node_cluster_with(1000, |cfg| {
            cfg.binary_rpc = BinaryRpcConfig::enabled();
            cfg.binary_batch = BinaryBatchConfig::enabled();
        })
        .await;

        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let follower_idx = nodes
            .iter()
            .position(|n| n.node_id() != leader_id)
            .expect("follower idx");
        let leader_idx = nodes
            .iter()
            .position(|n| n.node_id() == leader_id)
            .expect("leader idx");

        nodes[follower_idx]
            .execute_async("CREATE TABLE items (id BIGINT NOT NULL, val TEXT NOT NULL, PRIMARY KEY (id))")
            .await
            .expect("forwarded create table");
        let appended = nodes[follower_idx]
            .append_binary_batch_async(BinaryAppendBatch {
                table: "items".to_string(),
                rows: vec![
                    BinaryRow {
                        values: vec![SqlValue::BigInt(1), SqlValue::Text("alpha".to_string())],
                    },
                    BinaryRow {
                        values: vec![SqlValue::BigInt(2), SqlValue::Text("beta".to_string())],
                    },
                ],
            })
            .await
            .expect("forwarded binary append");
        assert_eq!(appended, 2);

        let target_applied = nodes[leader_idx]
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("leader applied");
        for node in &nodes {
            wait_for_applied_at_least(node, target_applied).await;
            let metrics_url = format!("http://{}/raft/metrics", node.http_addr());
            let resp = reqwest::get(&metrics_url).await.expect("http metrics");
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
        }

        let res = nodes[follower_idx]
            .execute_with_consistency(
                "SELECT id, val FROM items ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("select");
        assert_eq!(
            res,
            QueryResult::Rows {
                columns: vec!["id".to_string(), "val".to_string()],
                rows: vec![
                    vec![SqlValue::BigInt(1), SqlValue::Text("alpha".to_string())],
                    vec![SqlValue::BigInt(2), SqlValue::Text("beta".to_string())],
                ],
            }
        );

        for node in nodes {
            node.shutdown().await.expect("shutdown");
        }
    }

    #[tokio::test]
    async fn fault_injecting_transport_recovers_after_disconnect_crc_and_partition() {
        let mut dirs = Vec::new();
        let mut nodes = Vec::new();
        let mut faults = Vec::new();
        let mut members = BTreeMap::new();

        for node_id in 1u64..=3 {
            let dir = TempDir::new().expect("tempdir");
            let mut cfg = make_node_config(
                node_id,
                SocketAddr::from(([127, 0, 0, 1], 0)),
                Vec::new(),
                1000,
            );
            cfg.binary_rpc = BinaryRpcConfig::enabled();
            let inner = Arc::new(TcpBinaryRaftTransport::new(cfg.binary_rpc));
            let fault = Arc::new(FaultInjectingRaftTransport::new(inner));
            let db = RaftSqlDatabase::open_with_transport(
                dir.path(),
                cfg,
                Some(Arc::clone(&fault) as Arc<dyn RaftRpcTransport>),
            )
            .await
            .expect("open node with fault transport");
            members.insert(node_id, db.http_addr().to_string());
            dirs.push(dir);
            nodes.push(db);
            faults.push(fault);
        }

        for node in &nodes {
            let mut guard = node.peer_addrs.write().expect("peer_addrs lock");
            for (id, addr) in &members {
                guard.insert(*id, addr.clone());
            }
        }

        nodes[0]
            .initialize_cluster(members.clone())
            .await
            .expect("initialize cluster");
        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let leader_idx = nodes
            .iter()
            .position(|n| n.node_id() == leader_id)
            .expect("leader idx");
        let follower_idx = nodes
            .iter()
            .position(|n| n.node_id() != leader_id)
            .expect("follower idx");
        let follower_addr = members[&nodes[follower_idx].node_id()].clone();

        nodes[leader_idx]
            .execute_async("CREATE TABLE fault_test (id BIGINT NOT NULL, PRIMARY KEY (id))")
            .await
            .expect("create table");
        nodes[leader_idx]
            .execute_async("INSERT INTO fault_test (id) VALUES (1)")
            .await
            .expect("initial insert");

        faults[leader_idx].fail_disconnect_next(1);
        faults[leader_idx].corrupt_request_crc_next(1);
        faults[leader_idx].corrupt_response_crc_next(1);
        faults[leader_idx].drop_next(1);
        faults[leader_idx].partition_peer(&follower_addr);

        nodes[leader_idx]
            .execute_async("INSERT INTO fault_test (id) VALUES (2)")
            .await
            .expect("quorum write during follower partition");

        faults[leader_idx].heal_peer(&follower_addr);
        let target_applied = nodes[leader_idx]
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("leader applied");
        wait_for_applied_at_least(&nodes[follower_idx], target_applied).await;

        assert!(faults[leader_idx].sent_frames() > 0);
        assert!(faults[leader_idx].failed_frames() > 0);
        assert!(faults[leader_idx].corrupted_frames() >= 1);

        let res = nodes[follower_idx]
            .execute_with_consistency(
                "SELECT id FROM fault_test ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("select after heal");
        assert_eq!(
            res,
            QueryResult::Rows {
                columns: vec!["id".to_string()],
                rows: vec![vec![SqlValue::BigInt(1)], vec![SqlValue::BigInt(2)]],
            }
        );

        for node in nodes {
            node.shutdown().await.expect("shutdown");
        }
    }
}
