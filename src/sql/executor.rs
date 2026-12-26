use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ops::Bound;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use tokio::sync::{Notify, oneshot};

use crate::error::DBError;
use crate::server::spawner::{TaskSpawner, TokioSpawner};
use crate::sql::catalog::Catalog;
use crate::sql::parser::{
    LiteralExpr, Predicate, ProjectionItem, RawPartitionBound, SelectStmt, SqlStatement, parse_sql,
};
use crate::sql::pruner::{
    ExplainPlan, PartitionScanPlan, ScanAccess, eval_predicate, plan_select, route_value,
    validate_predicate,
};
use crate::sql::storage_backend::{
    CATALOG_ID, SqlStorageBackend, SqlStorageStats, SqlStore, SqlTxn,
};
use crate::sql::types::{
    ColumnDef, KeyCodec, PartitionInfo, PartitionStrategy, RowCodec, SqlType, SqlValue,
    TableSchema, cmp_values, coerce_literal,
};
use crate::storage::btree::{BTreeStats, FileId};
use crate::storage::cf_lsm::CfLsmConfig;

const DEFAULT_MAX_BATCH_REQUESTS: usize = 64;
const DEFAULT_MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitDelayConfig {
    pub enabled: bool,
    pub delay_us: u64,
}

impl CommitDelayConfig {
    pub fn enabled(delay_us: u64) -> Self {
        Self {
            enabled: true,
            delay_us,
        }
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if self.enabled && self.delay_us == 0 {
            return Err(DBError::StorageError(
                "group_commit commit_delay delay_us must be at least 1 when enabled".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCommitConfig {
    pub enabled: bool,
    pub max_batch_requests: usize,
    pub max_batch_bytes: usize,
    pub commit_delay: CommitDelayConfig,
}

impl Default for GroupCommitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_batch_requests: DEFAULT_MAX_BATCH_REQUESTS,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
            commit_delay: CommitDelayConfig::default(),
        }
    }
}

impl GroupCommitConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }

    pub fn with_commit_delay(mut self, commit_delay: CommitDelayConfig) -> Self {
        self.commit_delay = commit_delay;
        self
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if !self.enabled {
            return Ok(());
        }
        if self.max_batch_requests == 0 {
            return Err(DBError::StorageError(
                "group_commit max_batch_requests must be at least 1".to_string(),
            ));
        }
        if self.max_batch_bytes == 0 {
            return Err(DBError::StorageError(
                "group_commit max_batch_bytes must be at least 1".to_string(),
            ));
        }
        self.commit_delay.validate()?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SqlCommitMetricsSnapshot {
    pub committed_batches: u64,
    pub committed_writes: u64,
    pub max_batch_size: usize,
}

#[derive(Default)]
pub(crate) struct SqlCommitMetrics {
    committed_batches: AtomicU64,
    committed_writes: AtomicU64,
    max_batch_size: AtomicUsize,
}

impl SqlCommitMetrics {
    pub(crate) fn record_batch(&self, write_count: usize) {
        self.committed_batches.fetch_add(1, AtomicOrdering::Relaxed);
        self.committed_writes
            .fetch_add(write_count as u64, AtomicOrdering::Relaxed);
        let mut current = self.max_batch_size.load(AtomicOrdering::Relaxed);
        while write_count > current {
            match self.max_batch_size.compare_exchange_weak(
                current,
                write_count,
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }

    pub(crate) fn snapshot(&self) -> SqlCommitMetricsSnapshot {
        SqlCommitMetricsSnapshot {
            committed_batches: self.committed_batches.load(AtomicOrdering::Relaxed),
            committed_writes: self.committed_writes.load(AtomicOrdering::Relaxed),
            max_batch_size: self.max_batch_size.load(AtomicOrdering::Relaxed),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SqlConfig {
    pub enabled: bool,
    pub backend: SqlStorageBackend,
    pub lsm: CfLsmConfig,
    pub group_commit: GroupCommitConfig,
}

impl Default for SqlConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            backend: SqlStorageBackend::ColumnFamilyLsm,
            lsm: CfLsmConfig::default(),
            group_commit: GroupCommitConfig::default(),
        }
    }
}

impl SqlConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }

    pub fn paged_btree() -> Self {
        Self {
            enabled: true,
            backend: SqlStorageBackend::PagedBTree,
            lsm: CfLsmConfig::default(),
            group_commit: GroupCommitConfig::default(),
        }
    }

    pub fn column_family_lsm() -> Self {
        Self {
            enabled: true,
            backend: SqlStorageBackend::ColumnFamilyLsm,
            lsm: CfLsmConfig::default(),
            group_commit: GroupCommitConfig::default(),
        }
    }

    pub fn column_family_lsm_with(lsm: CfLsmConfig) -> Self {
        Self {
            enabled: true,
            backend: SqlStorageBackend::ColumnFamilyLsm,
            lsm,
            group_commit: GroupCommitConfig::default(),
        }
    }

    pub fn with_group_commit(mut self, group_commit: GroupCommitConfig) -> Self {
        self.group_commit = group_commit;
        self
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum QueryResult {
    DdlOk,
    AffectedRows(usize),
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<SqlValue>>,
    },
    Explain(ExplainPlan),
}

enum WriteCompletion {
    Async(oneshot::Sender<Result<QueryResult, DBError>>),
    Sync(Arc<(Mutex<Option<Result<QueryResult, DBError>>>, Condvar)>),
}

impl WriteCompletion {
    fn resolve(self, result: Result<QueryResult, DBError>) {
        match self {
            WriteCompletion::Async(sender) => {
                let _ = sender.send(result);
            }
            WriteCompletion::Sync(pair) => {
                let (lock, condvar) = &*pair;
                if let Ok(mut slot) = lock.lock() {
                    *slot = Some(result);
                    condvar.notify_one();
                }
            }
        }
    }
}

struct QueuedWrite {
    statement: SqlStatement,
    bytes: usize,
    completion: WriteCompletion,
}

struct QueueState {
    requests: VecDeque<QueuedWrite>,
    running: bool,
}

struct SqlWriteQueue {
    config: GroupCommitConfig,
    state: Mutex<QueueState>,
    queue_notify: Condvar,
    async_notify: Notify,
}

impl SqlWriteQueue {
    fn new(config: GroupCommitConfig) -> Self {
        Self {
            config,
            state: Mutex::new(QueueState {
                requests: VecDeque::new(),
                running: false,
            }),
            queue_notify: Condvar::new(),
            async_notify: Notify::new(),
        }
    }

    fn batch_ready_locked(&self, state: &QueueState) -> bool {
        let Some(front) = state.requests.front() else {
            return true;
        };
        if is_ddl(&front.statement) {
            return true;
        }
        let mut count = 0usize;
        let mut total_bytes = 0usize;
        for item in &state.requests {
            if is_ddl(&item.statement) {
                return true;
            }
            if count > 0
                && total_bytes.saturating_add(item.bytes) > self.config.max_batch_bytes
            {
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
        statement: SqlStatement,
        bytes: usize,
        completion: WriteCompletion,
    ) -> Result<bool, DBError> {
        let (should_start_runner, should_notify) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| DBError::MutexPoisoned("SQL write queue poisoned".to_string()))?;
            state.requests.push_back(QueuedWrite {
                statement,
                bytes,
                completion,
            });
            let should_start_runner = !state.running;
            state.running = true;
            let should_notify =
                self.config.commit_delay.enabled && self.batch_ready_locked(&state);
            (should_start_runner, should_notify)
        };
        if should_notify {
            self.queue_notify.notify_all();
            self.async_notify.notify_waiters();
        }
        Ok(should_start_runner)
    }

    fn wait_for_coalesce_sync(&self) {
        if !self.config.commit_delay.enabled {
            return;
        }
        let deadline = std::time::Instant::now()
            + std::time::Duration::from_micros(self.config.commit_delay.delay_us);
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        while !self.batch_ready_locked(&state) {
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(now);
            let Ok((next_state, timeout)) = self.queue_notify.wait_timeout(state, remaining) else {
                return;
            };
            state = next_state;
            if timeout.timed_out() {
                break;
            }
        }
    }

    async fn wait_for_coalesce_async(&self) {
        if !self.config.commit_delay.enabled {
            return;
        }
        let deadline = tokio::time::Instant::now()
            + std::time::Duration::from_micros(self.config.commit_delay.delay_us);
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

    fn drain_batch(&self) -> Result<Option<Vec<QueuedWrite>>, DBError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DBError::MutexPoisoned("SQL write queue poisoned".to_string()))?;
        let Some(front) = state.requests.front() else {
            state.running = false;
            return Ok(None);
        };
        if is_ddl(&front.statement) {
            let Some(ddl) = state.requests.pop_front() else {
                state.running = false;
                return Ok(None);
            };
            return Ok(Some(vec![ddl]));
        }
        let mut batch = Vec::new();
        let mut total_bytes = 0usize;
        while batch.len() < self.config.max_batch_requests {
            let Some(next) = state.requests.front() else {
                break;
            };
            if is_ddl(&next.statement) {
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

struct RunnerGuard {
    queue: Arc<SqlWriteQueue>,
    finished: bool,
}

impl RunnerGuard {
    fn new(queue: Arc<SqlWriteQueue>) -> Self {
        Self {
            queue,
            finished: false,
        }
    }

    fn mark_finished(&mut self) {
        self.finished = true;
    }
}

impl Drop for RunnerGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let stranded: Vec<QueuedWrite> = match self.queue.state.lock() {
            Ok(mut state) => {
                state.running = false;
                state.requests.drain(..).collect()
            }
            Err(_) => Vec::new(),
        };
        for item in stranded {
            item.completion.resolve(Err(DBError::StorageError(
                "SQL commit runner stopped unexpectedly".to_string(),
            )));
        }
    }
}

enum StageOutcome<T> {
    Staged(T),
    Rejected(DBError),
    Fatal(DBError),
}

pub struct SqlDatabase {
    store: Arc<RwLock<SqlStore>>,
    write_queue: Option<Arc<SqlWriteQueue>>,
    spawner: Arc<dyn TaskSpawner>,
    metrics: Arc<SqlCommitMetrics>,
}

struct PlannedUpdate {
    old_file_id: FileId,
    old_pk: Vec<u8>,
    new_file_id: FileId,
    new_pk: Vec<u8>,
    new_row_bytes: Vec<u8>,
}

struct ValidatedSelect {
    schema: TableSchema,
    plan: ExplainPlan,
    projection: Vec<(usize, String)>,
    order_by: Vec<(usize, bool, bool)>,
}

impl SqlDatabase {
    pub fn open(root: impl AsRef<Path>, config: SqlConfig) -> Result<Self, DBError> {
        Self::open_with_spawner(root, config, Arc::new(TokioSpawner))
    }

    pub fn open_with_spawner(
        root: impl AsRef<Path>,
        config: SqlConfig,
        spawner: Arc<dyn TaskSpawner>,
    ) -> Result<Self, DBError> {
        if !config.enabled {
            return Err(DBError::StorageError("SQL engine is disabled".to_string()));
        }
        config.group_commit.validate()?;
        let mut store = SqlStore::open(root, config.backend, config.lsm)?;
        let live_ids = Catalog::all_live_file_ids(&store)?;
        store.gc_unreferenced(&live_ids)?;
        let write_queue = config
            .group_commit
            .enabled
            .then(|| Arc::new(SqlWriteQueue::new(config.group_commit)));
        Ok(Self {
            store: Arc::new(RwLock::new(store)),
            write_queue,
            spawner,
            metrics: Arc::new(SqlCommitMetrics::default()),
        })
    }

    pub fn commit_metrics(&self) -> SqlCommitMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn execute_transaction(&self, statements: &[&str]) -> Result<Vec<QueryResult>, DBError> {
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        let mut parsed = Vec::with_capacity(statements.len());
        for sql in statements {
            let stmt = parse_sql(sql)?;
            if matches!(
                stmt,
                SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback
            ) {
                return Err(DBError::StorageError(
                    "BEGIN/COMMIT/ROLLBACK are not allowed inside execute_transaction".to_string(),
                ));
            }
            parsed.push(stmt);
        }
        let mut store = self.write_store()?;
        execute_atomic_statements(&mut store, parsed, None)
    }

    pub fn execute(&self, sql: &str) -> Result<QueryResult, DBError> {
        let statement = parse_sql(sql)?;
        match statement {
            SqlStatement::Select(stmt) => {
                let store = self.read_store()?;
                execute_select(&store, None, stmt)
            }
            SqlStatement::Explain(stmt) => {
                let store = self.read_store()?;
                let validated = validate_and_plan_select(&store, None, &stmt)?;
                Ok(QueryResult::Explain(validated.plan))
            }
            SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback => {
                Err(DBError::StorageError(
                    "BEGIN/COMMIT/ROLLBACK require execute_transaction or a multi-client session"
                        .to_string(),
                ))
            }
            write_stmt => {
                if let Some(queue) = &self.write_queue {
                    let pair = Arc::new((Mutex::new(None), Condvar::new()));
                    let bytes = estimate_statement_bytes(&write_stmt);
                    let should_start = queue.enqueue(
                        write_stmt,
                        bytes,
                        WriteCompletion::Sync(Arc::clone(&pair)),
                    )?;
                    if should_start {
                        run_sync_commit_loop(
                            Arc::clone(&self.store),
                            Arc::clone(queue),
                            Arc::clone(&self.metrics),
                        );
                    }
                    let (lock, condvar) = &*pair;
                    let mut slot = lock.lock().map_err(|_| {
                        DBError::MutexPoisoned("SQL write completion poisoned".to_string())
                    })?;
                    while slot.is_none() {
                        slot = condvar.wait(slot).map_err(|_| {
                            DBError::MutexPoisoned("SQL write completion poisoned".to_string())
                        })?;
                    }
                    return slot.take().ok_or_else(|| {
                        DBError::StorageError("SQL write completion missing result".to_string())
                    })?;
                }
                let mut store = self.write_store()?;
                let mut results = execute_write_batch(&mut store, vec![write_stmt], None);
                results.pop().unwrap_or_else(|| {
                    Err(DBError::StorageError(
                        "SQL write execution returned no result".to_string(),
                    ))
                })
            }
        }
    }

    pub async fn execute_async(&self, sql: &str) -> Result<QueryResult, DBError> {
        let statement = parse_sql(sql)?;
        match statement {
            SqlStatement::Select(stmt) => {
                let store_arc = Arc::clone(&self.store);
                let (tx, rx) = oneshot::channel();
                self.spawner.spawn_blocking(Box::new(move || {
                    let result = match store_arc.read() {
                        Ok(store) => execute_select(&store, None, stmt),
                        Err(_) => Err(DBError::MutexPoisoned(
                            "SQL store read lock poisoned".to_string(),
                        )),
                    };
                    let _ = tx.send(result);
                }));
                rx.await.map_err(|_| {
                    DBError::StorageError("SQL read task stopped before completion".to_string())
                })?
            }
            SqlStatement::Explain(stmt) => {
                let store_arc = Arc::clone(&self.store);
                let (tx, rx) = oneshot::channel();
                self.spawner.spawn_blocking(Box::new(move || {
                    let result = match store_arc.read() {
                        Ok(store) => validate_and_plan_select(&store, None, &stmt)
                            .map(|validated| QueryResult::Explain(validated.plan)),
                        Err(_) => Err(DBError::MutexPoisoned(
                            "SQL store read lock poisoned".to_string(),
                        )),
                    };
                    let _ = tx.send(result);
                }));
                rx.await.map_err(|_| {
                    DBError::StorageError("SQL explain task stopped before completion".to_string())
                })?
            }
            SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback => {
                Err(DBError::StorageError(
                    "BEGIN/COMMIT/ROLLBACK require execute_transaction or a multi-client session"
                        .to_string(),
                ))
            }
            write_stmt => {
                if let Some(queue) = &self.write_queue {
                    let (tx, rx) = oneshot::channel();
                    let bytes = estimate_statement_bytes(&write_stmt);
                    let should_start = queue.enqueue(
                        write_stmt,
                        bytes,
                        WriteCompletion::Async(tx),
                    )?;
                    if should_start {
                        let store_arc = Arc::clone(&self.store);
                        let queue_arc = Arc::clone(queue);
                        let spawner_arc = Arc::clone(&self.spawner);
                        let metrics_arc = Arc::clone(&self.metrics);
                        self.spawner.spawn(Box::pin(async move {
                            run_async_commit_loop(store_arc, queue_arc, spawner_arc, metrics_arc)
                                .await;
                        }));
                    }
                    return rx.await.map_err(|_| {
                        DBError::StorageError(
                            "SQL write task stopped before completion".to_string(),
                        )
                    })?;
                }
                let store_arc = Arc::clone(&self.store);
                let (tx, rx) = oneshot::channel();
                self.spawner.spawn_blocking(Box::new(move || {
                    let result = match store_arc.write() {
                        Ok(mut store) => {
                            let mut results =
                                execute_write_batch(&mut store, vec![write_stmt], None);
                            results.pop().unwrap_or_else(|| {
                                Err(DBError::StorageError(
                                    "SQL write execution returned no result".to_string(),
                                ))
                            })
                        }
                        Err(_) => Err(DBError::MutexPoisoned(
                            "SQL store write lock poisoned".to_string(),
                        )),
                    };
                    let _ = tx.send(result);
                }));
                rx.await.map_err(|_| {
                    DBError::StorageError("SQL write task stopped before completion".to_string())
                })?
            }
        }
    }

    pub fn verify_all_trees(&self) -> Result<BTreeMap<FileId, BTreeStats>, DBError> {
        let store = self.read_store()?;
        let live_ids = Catalog::all_live_file_ids(&store)?;
        store.verify_all_trees(&live_ids)
    }

    pub fn verify_storage(&self) -> Result<SqlStorageStats, DBError> {
        let store = self.read_store()?;
        let live_ids = Catalog::all_live_file_ids(&store)?;
        store.verify_storage(&live_ids)
    }

    pub fn list_partition_files(&self) -> Result<Vec<FileId>, DBError> {
        let store = self.read_store()?;
        store.list_partition_files()
    }

    pub fn live_file_ids(&self) -> Result<BTreeSet<FileId>, DBError> {
        let store = self.read_store()?;
        Catalog::all_live_file_ids(&store)
    }

    fn read_store(&self) -> Result<RwLockReadGuard<'_, SqlStore>, DBError> {
        self.store
            .read()
            .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))
    }

    fn write_store(&self) -> Result<RwLockWriteGuard<'_, SqlStore>, DBError> {
        self.store
            .write()
            .map_err(|_| DBError::MutexPoisoned("SQL store write lock poisoned".to_string()))
    }
}

fn stage_create_table(
    store: &SqlStore,
    txn: &mut SqlTxn,
    name: String,
    columns: Vec<ColumnDef>,
    primary_key: Vec<String>,
    partition_strategy: Option<PartitionStrategy>,
) -> Result<QueryResult, DBError> {
    if columns.is_empty() {
        return Err(DBError::StorageError(
            "CREATE TABLE requires at least one column".to_string(),
        ));
    }
    let mut seen_cols = HashSet::new();
    for col in &columns {
        if !seen_cols.insert(col.name.as_str()) {
            return Err(DBError::StorageError(format!(
                "duplicate column name: {}",
                col.name
            )));
        }
    }
    if primary_key.is_empty() {
        return Err(DBError::StorageError(
            "CREATE TABLE requires a PRIMARY KEY".to_string(),
        ));
    }
    let mut seen_pk = HashSet::new();
    for pk_col in &primary_key {
        if !seen_pk.insert(pk_col.as_str()) {
            return Err(DBError::StorageError(format!(
                "duplicate PRIMARY KEY column: {pk_col}"
            )));
        }
        let col = columns
            .iter()
            .find(|c| c.name == *pk_col)
            .ok_or_else(|| {
                DBError::StorageError(format!("PRIMARY KEY references unknown column: {pk_col}"))
            })?;
        if col.data_type == SqlType::Double {
            return Err(DBError::StorageError(
                "DOUBLE cannot be used in PRIMARY KEY".to_string(),
            ));
        }
        if col.nullable {
            return Err(DBError::StorageError(format!(
                "PRIMARY KEY column {pk_col} must be NOT NULL"
            )));
        }
    }
    if let Some(strategy) = &partition_strategy {
        let part_col_name = match strategy {
            PartitionStrategy::Range { column } | PartitionStrategy::List { column } => {
                column.as_str()
            }
        };
        let col = columns
            .iter()
            .find(|c| c.name == part_col_name)
            .ok_or_else(|| {
                DBError::StorageError(format!(
                    "PARTITION BY references unknown column: {part_col_name}"
                ))
            })?;
        if col.data_type == SqlType::Double {
            return Err(DBError::StorageError(
                "DOUBLE cannot be used as partition key".to_string(),
            ));
        }
        if col.nullable {
            return Err(DBError::StorageError(format!(
                "partition key column {part_col_name} must be NOT NULL"
            )));
        }
        if !seen_pk.contains(part_col_name) {
            return Err(DBError::StorageError(format!(
                "PRIMARY KEY must include partition key column {part_col_name}"
            )));
        }
    }

    if Catalog::name_exists(store, Some(txn), &name)? {
        return Err(DBError::StorageError(format!(
            "table or partition already exists: {name}"
        )));
    }

    let schema = if partition_strategy.is_some() {
        TableSchema {
            name,
            schema_version: 1,
            columns,
            primary_key,
            partition_strategy,
            unpartitioned_file_id: None,
            partitions: Vec::new(),
        }
    } else {
        let file_id = Catalog::allocate_file_id(store, txn)?;
        store.init_partition(txn, file_id, 1)?;
        TableSchema {
            name,
            schema_version: 1,
            columns,
            primary_key,
            partition_strategy: None,
            unpartitioned_file_id: Some(file_id),
            partitions: Vec::new(),
        }
    };
    Catalog::put_table(store, txn, &schema)?;
    Ok(QueryResult::DdlOk)
}

fn stage_create_partition(
    store: &SqlStore,
    txn: &mut SqlTxn,
    name: String,
    parent_name: String,
    raw_bound: RawPartitionBound,
) -> Result<QueryResult, DBError> {
    let (mut parent, bound) =
        Catalog::validate_new_partition(store, Some(txn), &parent_name, &name, &raw_bound)?;
    let file_id = Catalog::allocate_file_id(store, txn)?;
    store.init_partition(txn, file_id, parent.schema_version)?;
    parent.partitions.push(PartitionInfo {
        name: name.clone(),
        file_id,
        bound,
    });
    Catalog::put_table(store, txn, &parent)?;
    Catalog::put_child_mapping(store, txn, &name, &parent.name)?;
    Ok(QueryResult::DdlOk)
}

fn stage_drop_table(
    store: &SqlStore,
    txn: &mut SqlTxn,
    name: String,
    cascade: bool,
    if_exists: bool,
) -> Result<QueryResult, DBError> {
    let Some((mut schema, target_child)) = Catalog::load_target(store, Some(txn), &name)? else {
        if if_exists {
            return Ok(QueryResult::DdlOk);
        }
        return Err(DBError::StorageError(format!(
            "table or partition does not exist: {name}"
        )));
    };

    if let Some(child_name) = target_child {
        let pos = schema
            .partitions
            .iter()
            .position(|part| part.name == child_name)
            .ok_or_else(|| {
                DBError::Corrupted(format!(
                    "parent table {} missing partition {child_name}",
                    schema.name
                ))
            })?;
        let removed = schema.partitions.remove(pos);
        Catalog::delete_child_mapping(store, txn, &child_name)?;
        Catalog::put_table(store, txn, &schema)?;
        store.drop_partition(txn, removed.file_id)?;
        return Ok(QueryResult::DdlOk);
    }

    if !schema.partitions.is_empty() && !cascade {
        return Err(DBError::StorageError(format!(
            "cannot drop partitioned table {} with existing partitions without CASCADE",
            schema.name
        )));
    }
    Catalog::delete_table(store, txn, &schema.name)?;
    if let Some(file_id) = schema.unpartitioned_file_id {
        store.drop_partition(txn, file_id)?;
    }
    for part in schema.partitions {
        Catalog::delete_child_mapping(store, txn, &part.name)?;
        store.drop_partition(txn, part.file_id)?;
    }
    Ok(QueryResult::DdlOk)
}

pub(crate) fn is_ddl_statement(statement: &SqlStatement) -> bool {
    is_ddl(statement)
}

fn is_ddl(statement: &SqlStatement) -> bool {
    matches!(
        statement,
        SqlStatement::CreateTable { .. }
            | SqlStatement::CreatePartition { .. }
            | SqlStatement::DropTable { .. }
    )
}

fn estimate_literal_bytes(literal: &LiteralExpr) -> usize {
    match literal {
        LiteralExpr::Null | LiteralExpr::Boolean(_) => 8,
        LiteralExpr::Int(_) | LiteralExpr::Float(_) => 16,
        LiteralExpr::String(s) => s.len().saturating_add(8),
        LiteralExpr::Blob(b) => b.len().saturating_add(8),
    }
}

fn estimate_statement_bytes(statement: &SqlStatement) -> usize {
    let raw = match statement {
        SqlStatement::Insert { rows, .. } => rows
            .iter()
            .flat_map(|row| row.iter())
            .map(estimate_literal_bytes)
            .sum::<usize>(),
        SqlStatement::Update { assignments, .. } => assignments
            .iter()
            .map(|(col, lit)| col.len().saturating_add(estimate_literal_bytes(lit)))
            .sum::<usize>(),
        SqlStatement::Delete { table, .. } => table.len().saturating_add(64),
        SqlStatement::CreateTable { name, .. }
        | SqlStatement::CreatePartition { name, .. }
        | SqlStatement::DropTable { name, .. } => name.len().saturating_add(64),
        SqlStatement::Select(_)
        | SqlStatement::Explain(_)
        | SqlStatement::Begin
        | SqlStatement::Commit
        | SqlStatement::Rollback => 64,
    };
    raw.max(64)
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

fn run_sync_commit_loop(
    store_arc: Arc<RwLock<SqlStore>>,
    queue: Arc<SqlWriteQueue>,
    metrics: Arc<SqlCommitMetrics>,
) {
    let mut guard = RunnerGuard::new(Arc::clone(&queue));
    loop {
        queue.wait_for_coalesce_sync();
        let batch = match queue.drain_batch() {
            Ok(Some(batch)) => batch,
            Ok(None) => {
                guard.mark_finished();
                return;
            }
            Err(err) => {
                let stranded: Vec<QueuedWrite> = match queue.state.lock() {
                    Ok(mut state) => {
                        state.running = false;
                        state.requests.drain(..).collect()
                    }
                    Err(_) => Vec::new(),
                };
                for item in stranded {
                    item.completion.resolve(Err(clone_db_error(&err)));
                }
                guard.mark_finished();
                return;
            }
        };
        let mut statements = Vec::with_capacity(batch.len());
        let mut completions = Vec::with_capacity(batch.len());
        for item in batch {
            statements.push(item.statement);
            completions.push(item.completion);
        }
        let results = match store_arc.write() {
            Ok(mut store) => execute_write_batch(&mut store, statements, Some(&metrics)),
            Err(_) => {
                let err = DBError::MutexPoisoned("SQL store write lock poisoned".to_string());
                completions
                    .iter()
                    .map(|_| Err(clone_db_error(&err)))
                    .collect()
            }
        };
        for (completion, result) in completions.into_iter().zip(results) {
            completion.resolve(result);
        }
    }
}

async fn run_async_commit_loop(
    store_arc: Arc<RwLock<SqlStore>>,
    queue: Arc<SqlWriteQueue>,
    spawner: Arc<dyn TaskSpawner>,
    metrics: Arc<SqlCommitMetrics>,
) {
    let mut guard = RunnerGuard::new(Arc::clone(&queue));
    loop {
        queue.wait_for_coalesce_async().await;
        let batch = match queue.drain_batch() {
            Ok(Some(batch)) => batch,
            Ok(None) => {
                guard.mark_finished();
                return;
            }
            Err(err) => {
                let stranded: Vec<QueuedWrite> = match queue.state.lock() {
                    Ok(mut state) => {
                        state.running = false;
                        state.requests.drain(..).collect()
                    }
                    Err(_) => Vec::new(),
                };
                for item in stranded {
                    item.completion.resolve(Err(clone_db_error(&err)));
                }
                guard.mark_finished();
                return;
            }
        };
        let mut statements = Vec::with_capacity(batch.len());
        let mut completions = Vec::with_capacity(batch.len());
        for item in batch {
            statements.push(item.statement);
            completions.push(item.completion);
        }
        let count = completions.len();
        let store_ref = Arc::clone(&store_arc);
        let metrics_ref = Arc::clone(&metrics);
        let (tx, rx) = oneshot::channel();
        spawner.spawn_blocking(Box::new(move || {
            let results = match store_ref.write() {
                Ok(mut store) => execute_write_batch(&mut store, statements, Some(&metrics_ref)),
                Err(_) => {
                    let err = DBError::MutexPoisoned("SQL store write lock poisoned".to_string());
                    (0..count).map(|_| Err(clone_db_error(&err))).collect()
                }
            };
            let _ = tx.send(results);
        }));
        let results = match rx.await {
            Ok(results) => results,
            Err(_) => {
                let err = DBError::StorageError("SQL commit task stopped unexpectedly".to_string());
                (0..count).map(|_| Err(clone_db_error(&err))).collect()
            }
        };
        for (completion, result) in completions.into_iter().zip(results) {
            completion.resolve(result);
        }
    }
}

pub(crate) fn execute_read_statement(
    store: &SqlStore,
    statement: SqlStatement,
) -> Result<QueryResult, DBError> {
    match statement {
        SqlStatement::Select(stmt) => execute_select(store, None, stmt),
        SqlStatement::Explain(stmt) => {
            let validated = validate_and_plan_select(store, None, &stmt)?;
            Ok(QueryResult::Explain(validated.plan))
        }
        _ => Err(DBError::StorageError(
            "expected SELECT or EXPLAIN statement".to_string(),
        )),
    }
}

pub(crate) fn execute_atomic_statements(
    store: &mut SqlStore,
    statements: Vec<SqlStatement>,
    extra_catalog_meta: Option<(&[u8], &[u8])>,
) -> Result<Vec<QueryResult>, DBError> {
    let mut txn = store.begin_txn();
    let mut results = Vec::with_capacity(statements.len());

    for stmt in statements {
        let result = match stmt {
            SqlStatement::CreateTable {
                name,
                columns,
                primary_key,
                partition_strategy,
            } => stage_create_table(store, &mut txn, name, columns, primary_key, partition_strategy),
            SqlStatement::CreatePartition {
                name,
                parent,
                bound,
            } => stage_create_partition(store, &mut txn, name, parent, bound),
            SqlStatement::DropTable {
                name,
                cascade,
                if_exists,
            } => stage_drop_table(store, &mut txn, name, cascade, if_exists),
            SqlStatement::Insert {
                table,
                columns,
                rows,
            } => match stage_insert(store, &mut txn, table, columns, rows) {
                StageOutcome::Staged(affected) => Ok(QueryResult::AffectedRows(affected)),
                StageOutcome::Rejected(err) | StageOutcome::Fatal(err) => Err(err),
            },
            SqlStatement::Update {
                table,
                assignments,
                filter,
            } => match stage_update(store, &mut txn, table, assignments, filter) {
                StageOutcome::Staged(affected) => Ok(QueryResult::AffectedRows(affected)),
                StageOutcome::Rejected(err) | StageOutcome::Fatal(err) => Err(err),
            },
            SqlStatement::Delete { table, filter } => {
                match stage_delete(store, &mut txn, table, filter) {
                    StageOutcome::Staged(affected) => Ok(QueryResult::AffectedRows(affected)),
                    StageOutcome::Rejected(err) | StageOutcome::Fatal(err) => Err(err),
                }
            }
            SqlStatement::Select(select) => execute_select(store, Some(&txn), select),
            SqlStatement::Explain(select) => {
                validate_and_plan_select(store, Some(&txn), &select)
                    .map(|validated| QueryResult::Explain(validated.plan))
            }
            SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback => {
                Err(DBError::StorageError(
                    "nested BEGIN/COMMIT/ROLLBACK is not supported".to_string(),
                ))
            }
        };
        match result {
            Ok(query_result) => results.push(query_result),
            Err(err) => return Err(err),
        }
    }

    if let Some((key, value)) = extra_catalog_meta {
        store.put(&mut txn, CATALOG_ID, key, value)?;
    }
    if !txn.is_empty() {
        store.commit(txn)?;
    }
    Ok(results)
}

fn execute_write_batch(
    store: &mut SqlStore,
    statements: Vec<SqlStatement>,
    metrics: Option<&SqlCommitMetrics>,
) -> Vec<Result<QueryResult, DBError>> {
    execute_independent_batch(store, statements, None, metrics)
}

pub(crate) fn execute_independent_batch(
    store: &mut SqlStore,
    mut statements: Vec<SqlStatement>,
    extra_catalog_meta: Option<(&[u8], &[u8])>,
    metrics: Option<&SqlCommitMetrics>,
) -> Vec<Result<QueryResult, DBError>> {
    if statements.len() == 1 && is_ddl(&statements[0]) {
        let Some(stmt) = statements.pop() else {
            return Vec::new();
        };
        let mut txn = store.begin_txn();
        let staged = match stmt {
            SqlStatement::CreateTable {
                name,
                columns,
                primary_key,
                partition_strategy,
            } => stage_create_table(store, &mut txn, name, columns, primary_key, partition_strategy),
            SqlStatement::CreatePartition {
                name,
                parent,
                bound,
            } => stage_create_partition(store, &mut txn, name, parent, bound),
            SqlStatement::DropTable {
                name,
                cascade,
                if_exists,
            } => stage_drop_table(store, &mut txn, name, cascade, if_exists),
            _ => Err(DBError::StorageError(
                "unexpected non-DDL statement".to_string(),
            )),
        };
        let result = match staged {
            Ok(qr) => {
                if let Some((key, value)) = extra_catalog_meta
                    && let Err(err) = store.put(&mut txn, CATALOG_ID, key, value)
                {
                    return vec![Err(err)];
                }
                if !txn.is_empty()
                    && let Err(err) = store.commit(txn)
                {
                    return vec![Err(err)];
                }
                Ok(qr)
            }
            Err(err) => Err(err),
        };
        if result.is_ok()
            && let Some(m) = metrics
        {
            m.record_batch(1);
        }
        return vec![result];
    }

    let mut batch_txn = store.begin_txn();
    let mut results: Vec<Result<QueryResult, DBError>> = Vec::with_capacity(statements.len());
    let mut fatal_error: Option<DBError> = None;

    for stmt in statements {
        if let Some(err) = &fatal_error {
            results.push(Err(clone_db_error(err)));
            continue;
        }
        let outcome = match stmt {
            SqlStatement::Insert {
                table,
                columns,
                rows,
            } => stage_insert(store, &mut batch_txn, table, columns, rows),
            SqlStatement::Update {
                table,
                assignments,
                filter,
            } => stage_update(store, &mut batch_txn, table, assignments, filter),
            SqlStatement::Delete { table, filter } => {
                stage_delete(store, &mut batch_txn, table, filter)
            }
            _ => StageOutcome::Rejected(DBError::StorageError(
                "unsupported statement in DML batch".to_string(),
            )),
        };
        match outcome {
            StageOutcome::Staged(affected) => results.push(Ok(QueryResult::AffectedRows(affected))),
            StageOutcome::Rejected(err) => results.push(Err(err)),
            StageOutcome::Fatal(err) => {
                results.push(Err(clone_db_error(&err)));
                fatal_error = Some(err);
            }
        }
    }

    if let Some(err) = fatal_error {
        for slot in &mut results {
            if slot.is_ok() {
                *slot = Err(clone_db_error(&err));
            }
        }
        return results;
    }

    if let Some((key, value)) = extra_catalog_meta
        && let Err(err) = store.put(&mut batch_txn, CATALOG_ID, key, value)
    {
        for slot in &mut results {
            if slot.is_ok() {
                *slot = Err(clone_db_error(&err));
            }
        }
        return results;
    }

    let ok_count = results.iter().filter(|r| r.is_ok()).count();
    if !batch_txn.is_empty() {
        if let Err(err) = store.commit(batch_txn) {
            for slot in &mut results {
                if slot.is_ok() {
                    *slot = Err(clone_db_error(&err));
                }
            }
            return results;
        }
        if let Some(m) = metrics {
            m.record_batch(ok_count.max(1));
        }
    } else if ok_count > 0
        && let Some(m) = metrics
    {
        m.record_batch(ok_count);
    }

    results
}

fn stage_insert(
    store: &SqlStore,
    txn: &mut SqlTxn,
    table: String,
    columns: Option<Vec<String>>,
    rows: Vec<Vec<LiteralExpr>>,
) -> StageOutcome<usize> {
    let schema = match require_writable_table(store, Some(txn), &table) {
        Ok(schema) => schema,
        Err(err) => return StageOutcome::Rejected(err),
    };
    let col_positions = match resolve_insert_columns(&schema, columns.as_deref()) {
        Ok(positions) => positions,
        Err(err) => return StageOutcome::Rejected(err),
    };

    let mut staged_writes = Vec::with_capacity(rows.len());
    let mut seen_pks = HashSet::with_capacity(rows.len());

    for raw_row in &rows {
        if raw_row.len() != col_positions.len() {
            return StageOutcome::Rejected(DBError::StorageError(format!(
                "INSERT row has {} values, expected {}",
                raw_row.len(),
                col_positions.len()
            )));
        }
        let mut values = vec![SqlValue::Null; schema.columns.len()];
        for (literal, &col_idx) in raw_row.iter().zip(&col_positions) {
            match coerce_literal(literal, schema.columns[col_idx].data_type) {
                Ok(val) => values[col_idx] = val,
                Err(err) => return StageOutcome::Rejected(err),
            }
        }
        if let Err(err) = enforce_not_null(&schema, &values) {
            return StageOutcome::Rejected(err);
        }
        let file_id = match resolve_row_file_id(&schema, &values) {
            Ok(file_id) => file_id,
            Err(err) => return StageOutcome::Rejected(err),
        };
        let pk_bytes = match encode_primary_key(&schema, &values) {
            Ok(pk) => pk,
            Err(err) => return StageOutcome::Rejected(err),
        };
        if !seen_pks.insert((file_id, pk_bytes.clone())) {
            return StageOutcome::Rejected(DBError::StorageError(format!(
                "duplicate primary key in table {}",
                schema.name
            )));
        }
        match store.get(Some(txn), file_id, &pk_bytes) {
            Ok(Some(_)) => {
                return StageOutcome::Rejected(DBError::StorageError(format!(
                    "duplicate primary key in table {}",
                    schema.name
                )));
            }
            Ok(None) => {}
            Err(err) => return StageOutcome::Rejected(err),
        }
        let row_bytes = match RowCodec::encode_row(schema.schema_version, &values) {
            Ok(bytes) => bytes,
            Err(err) => return StageOutcome::Rejected(err),
        };
        staged_writes.push((file_id, pk_bytes, row_bytes));
    }

    let row_count = staged_writes.len();
    for (file_id, pk_bytes, row_bytes) in staged_writes {
        if let Err(err) = store.put(txn, file_id, &pk_bytes, &row_bytes) {
            return StageOutcome::Fatal(err);
        }
    }
    StageOutcome::Staged(row_count)
}

fn stage_update(
    store: &SqlStore,
    txn: &mut SqlTxn,
    table: String,
    assignments: Vec<(String, LiteralExpr)>,
    filter: Option<Predicate>,
) -> StageOutcome<usize> {
    let schema = match require_writable_table(store, Some(txn), &table) {
        Ok(schema) => schema,
        Err(err) => return StageOutcome::Rejected(err),
    };
    let coerced_assignments = match validate_assignments(&schema, &assignments) {
        Ok(assignments) => assignments,
        Err(err) => return StageOutcome::Rejected(err),
    };
    let plan = match plan_select(&schema, None, filter.as_ref()) {
        Ok(plan) => plan,
        Err(err) => return StageOutcome::Rejected(err),
    };

    let mut planned = Vec::new();
    for part_plan in &plan.scanned_partitions {
        let rows = match scan_partition(store, Some(txn), &schema, part_plan, filter.as_ref()) {
            Ok(rows) => rows,
            Err(err) => return StageOutcome::Rejected(err),
        };
        for (old_pk, mut values) in rows {
            for (col_idx, new_value) in &coerced_assignments {
                values[*col_idx] = new_value.clone();
            }
            if let Err(err) = enforce_not_null(&schema, &values) {
                return StageOutcome::Rejected(err);
            }
            let new_file_id = match resolve_row_file_id(&schema, &values) {
                Ok(file_id) => file_id,
                Err(err) => return StageOutcome::Rejected(err),
            };
            let new_pk = match encode_primary_key(&schema, &values) {
                Ok(pk) => pk,
                Err(err) => return StageOutcome::Rejected(err),
            };
            let new_row_bytes = match RowCodec::encode_row(schema.schema_version, &values) {
                Ok(bytes) => bytes,
                Err(err) => return StageOutcome::Rejected(err),
            };
            planned.push(PlannedUpdate {
                old_file_id: part_plan.file_id,
                old_pk,
                new_file_id,
                new_pk,
                new_row_bytes,
            });
        }
    }

    if planned.is_empty() {
        return StageOutcome::Staged(0);
    }

    let old_keys: HashSet<(FileId, Vec<u8>)> = planned
        .iter()
        .map(|u| (u.old_file_id, u.old_pk.clone()))
        .collect();
    let mut new_keys: HashSet<(FileId, Vec<u8>)> = HashSet::with_capacity(planned.len());
    for update in &planned {
        let key = (update.new_file_id, update.new_pk.clone());
        if !new_keys.insert(key.clone()) {
            return StageOutcome::Rejected(DBError::StorageError(format!(
                "duplicate primary key in table {}",
                schema.name
            )));
        }
        if !old_keys.contains(&key) {
            match store.get(Some(txn), update.new_file_id, &update.new_pk) {
                Ok(Some(_)) => {
                    return StageOutcome::Rejected(DBError::StorageError(format!(
                        "duplicate primary key in table {}",
                        schema.name
                    )));
                }
                Ok(None) => {}
                Err(err) => return StageOutcome::Rejected(err),
            }
        }
    }

    let affected = planned.len();
    for update in &planned {
        if let Err(err) = store.delete(txn, update.old_file_id, &update.old_pk) {
            return StageOutcome::Fatal(err);
        }
    }
    for update in &planned {
        if let Err(err) = store.put(txn, update.new_file_id, &update.new_pk, &update.new_row_bytes)
        {
            return StageOutcome::Fatal(err);
        }
    }
    StageOutcome::Staged(affected)
}

fn stage_delete(
    store: &SqlStore,
    txn: &mut SqlTxn,
    table: String,
    filter: Option<Predicate>,
) -> StageOutcome<usize> {
    let schema = match require_writable_table(store, Some(txn), &table) {
        Ok(schema) => schema,
        Err(err) => return StageOutcome::Rejected(err),
    };
    let plan = match plan_select(&schema, None, filter.as_ref()) {
        Ok(plan) => plan,
        Err(err) => return StageOutcome::Rejected(err),
    };
    let mut targets = Vec::new();
    for part_plan in &plan.scanned_partitions {
        let rows = match scan_partition(store, Some(txn), &schema, part_plan, filter.as_ref()) {
            Ok(rows) => rows,
            Err(err) => return StageOutcome::Rejected(err),
        };
        for (pk_bytes, _) in rows {
            targets.push((part_plan.file_id, pk_bytes));
        }
    }
    let affected = targets.len();
    for (file_id, pk_bytes) in targets {
        if let Err(err) = store.delete(txn, file_id, &pk_bytes) {
            return StageOutcome::Fatal(err);
        }
    }
    StageOutcome::Staged(affected)
}

fn execute_select(
    store: &SqlStore,
    txn: Option<&SqlTxn>,
    stmt: SelectStmt,
) -> Result<QueryResult, DBError> {
    let validated = validate_and_plan_select(store, txn, &stmt)?;
    let mut matched = Vec::new();
    for part_plan in &validated.plan.scanned_partitions {
        matched.extend(scan_partition(
            store,
            txn,
            &validated.schema,
            part_plan,
            stmt.filter.as_ref(),
        )?);
    }
    if !validated.order_by.is_empty() {
        matched.sort_by(|(pk_a, row_a), (pk_b, row_b)| {
            for &(col_idx, asc, nulls_first) in &validated.order_by {
                let ord = cmp_order_value(&row_a[col_idx], &row_b[col_idx], asc, nulls_first);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            pk_a.cmp(pk_b)
        });
    }
    let columns = validated
        .projection
        .iter()
        .map(|(_, label)| label.clone())
        .collect();
    let iter = matched.into_iter().skip(stmt.offset);
    let rows = match stmt.limit {
        Some(limit) => iter
            .take(limit)
            .map(|(_, row)| {
                validated
                    .projection
                    .iter()
                    .map(|(col_idx, _)| row[*col_idx].clone())
                    .collect()
            })
            .collect(),
        None => iter
            .map(|(_, row)| {
                validated
                    .projection
                    .iter()
                    .map(|(col_idx, _)| row[*col_idx].clone())
                    .collect()
            })
            .collect(),
    };
    Ok(QueryResult::Rows { columns, rows })
}

fn require_writable_table(
    store: &SqlStore,
    txn: Option<&SqlTxn>,
    table: &str,
) -> Result<TableSchema, DBError> {
    let (schema, target_child) = Catalog::load_target(store, txn, table)?
        .ok_or_else(|| DBError::StorageError(format!("table does not exist: {table}")))?;
    if let Some(child_name) = target_child {
        return Err(DBError::StorageError(format!(
            "direct writes to child partition {child_name} are not allowed; write to parent table {}",
            schema.name
        )));
    }
    Ok(schema)
}

fn validate_and_plan_select(
    store: &SqlStore,
    txn: Option<&SqlTxn>,
    stmt: &SelectStmt,
) -> Result<ValidatedSelect, DBError> {
    let (schema, target_child) = Catalog::load_target(store, txn, &stmt.table)?.ok_or_else(|| {
        DBError::StorageError(format!("table or partition does not exist: {}", stmt.table))
    })?;
    if let Some(filter) = &stmt.filter {
        validate_predicate(&schema, filter)?;
    }
    let mut projection = Vec::new();
    for item in &stmt.projection {
        match item {
            ProjectionItem::All => {
                for (idx, col) in schema.columns.iter().enumerate() {
                    projection.push((idx, col.name.clone()));
                }
            }
            ProjectionItem::Column { name, alias } => {
                let idx = schema.column_index(name).ok_or_else(|| {
                    DBError::StorageError(format!("unknown column: {name}"))
                })?;
                projection.push((idx, alias.clone().unwrap_or_else(|| name.clone())));
            }
        }
    }
    let mut order_by = Vec::with_capacity(stmt.order_by.len());
    for item in &stmt.order_by {
        let idx = schema.column_index(&item.column).ok_or_else(|| {
            DBError::StorageError(format!("unknown column in ORDER BY: {}", item.column))
        })?;
        let nulls_first = item.nulls_first.unwrap_or(!item.asc);
        order_by.push((idx, item.asc, nulls_first));
    }
    let plan = plan_select(&schema, target_child.as_deref(), stmt.filter.as_ref())?;
    Ok(ValidatedSelect {
        schema,
        plan,
        projection,
        order_by,
    })
}

fn resolve_insert_columns(
    schema: &TableSchema,
    columns: Option<&[String]>,
) -> Result<Vec<usize>, DBError> {
    match columns {
        None => Ok((0..schema.columns.len()).collect()),
        Some(names) => {
            let mut seen = HashSet::new();
            let mut positions = Vec::with_capacity(names.len());
            for name in names {
                if !seen.insert(name.as_str()) {
                    return Err(DBError::StorageError(format!(
                        "duplicate column in INSERT: {name}"
                    )));
                }
                let idx = schema.column_index(name).ok_or_else(|| {
                    DBError::StorageError(format!("unknown column in INSERT: {name}"))
                })?;
                positions.push(idx);
            }
            Ok(positions)
        }
    }
}

fn validate_assignments(
    schema: &TableSchema,
    assignments: &[(String, LiteralExpr)],
) -> Result<Vec<(usize, SqlValue)>, DBError> {
    if assignments.is_empty() {
        return Err(DBError::StorageError(
            "UPDATE requires at least one assignment".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    let mut resolved = Vec::with_capacity(assignments.len());
    for (col_name, literal) in assignments {
        if !seen.insert(col_name.as_str()) {
            return Err(DBError::StorageError(format!(
                "duplicate column in UPDATE SET: {col_name}"
            )));
        }
        let idx = schema
            .column_index(col_name)
            .ok_or_else(|| DBError::StorageError(format!("unknown column: {col_name}")))?;
        let col = &schema.columns[idx];
        let value = coerce_literal(literal, col.data_type)?;
        if value.is_null() && !col.nullable {
            return Err(DBError::StorageError(format!(
                "NOT NULL constraint violated for column {}",
                col.name
            )));
        }
        resolved.push((idx, value));
    }
    Ok(resolved)
}

fn enforce_not_null(schema: &TableSchema, values: &[SqlValue]) -> Result<(), DBError> {
    for (col, value) in schema.columns.iter().zip(values) {
        if !col.nullable && value.is_null() {
            return Err(DBError::StorageError(format!(
                "NOT NULL constraint violated for column {}",
                col.name
            )));
        }
    }
    Ok(())
}

fn resolve_row_file_id(schema: &TableSchema, values: &[SqlValue]) -> Result<FileId, DBError> {
    if schema.partition_strategy.is_none() {
        return schema.unpartitioned_file_id.ok_or_else(|| {
            DBError::Corrupted(format!("table {} has no storage file", schema.name))
        });
    }
    let part_col_name = schema
        .partition_column()
        .ok_or_else(|| DBError::Corrupted("partitioned table missing partition column".into()))?;
    let part_col_idx = schema
        .column_index(part_col_name)
        .ok_or_else(|| DBError::Corrupted(format!("missing partition column {part_col_name}")))?;
    let part = route_value(&schema.partitions, &values[part_col_idx]).ok_or_else(|| {
        DBError::StorageError(format!(
            "no partition of table {} found for row key {:?}",
            schema.name, values[part_col_idx]
        ))
    })?;
    Ok(part.file_id)
}

fn encode_primary_key(schema: &TableSchema, values: &[SqlValue]) -> Result<Vec<u8>, DBError> {
    let mut pk_values = Vec::with_capacity(schema.primary_key.len());
    for pk_col in &schema.primary_key {
        let idx = schema
            .column_index(pk_col)
            .ok_or_else(|| DBError::Corrupted(format!("missing PRIMARY KEY column {pk_col}")))?;
        pk_values.push(values[idx].clone());
    }
    KeyCodec::encode_key(&pk_values)
}

fn scan_partition(
    store: &SqlStore,
    txn: Option<&SqlTxn>,
    schema: &TableSchema,
    part_plan: &PartitionScanPlan,
    filter: Option<&Predicate>,
) -> Result<Vec<(Vec<u8>, Vec<SqlValue>)>, DBError> {
    let raw_entries = match &part_plan.access {
        ScanAccess::PointLookup(key) => match store.get(txn, part_plan.file_id, key)? {
            Some(value) => vec![(key.clone(), value)],
            None => Vec::new(),
        },
        ScanAccess::RangeScan { start, end } => store.scan_range(
            txn,
            part_plan.file_id,
            start.as_ref().map(Vec::as_slice),
            end.as_ref().map(Vec::as_slice),
        )?,
        ScanAccess::FullScan => {
            store.scan_range(txn, part_plan.file_id, Bound::Unbounded, Bound::Unbounded)?
        }
    };
    let mut matched = Vec::with_capacity(raw_entries.len());
    for (pk_bytes, value_bytes) in raw_entries {
        let row = RowCodec::decode_row(schema, &value_bytes)?;
        let keep = match filter {
            Some(pred) => eval_predicate(schema, &row, pred)?,
            None => true,
        };
        if keep {
            matched.push((pk_bytes, row));
        }
    }
    Ok(matched)
}

fn cmp_order_value(a: &SqlValue, b: &SqlValue, asc: bool, nulls_first: bool) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = cmp_values(a, b);
            if asc { ord } else { ord.reverse() }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::btree::CATALOG_FILE_ID;

    fn enabled_db() -> (tempfile::TempDir, SqlDatabase) {
        let dir = tempfile::tempdir().unwrap();
        let db = SqlDatabase::open(dir.path(), SqlConfig::paged_btree()).unwrap();
        (dir, db)
    }

    #[test]
    fn disabled_config_fails_closed_without_creating_files() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("sql-data");
        let err = SqlDatabase::open(&target, SqlConfig::default());
        assert!(matches!(err, Err(DBError::StorageError(_))));
        assert!(!target.exists());
    }

    #[test]
    fn unpartitioned_crud_order_by_limit_offset() {
        let (_dir, db) = enabled_db();
        assert_eq!(
            db.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score INT)")
                .unwrap(),
            QueryResult::DdlOk
        );
        assert_eq!(
            db.execute(
                "INSERT INTO users (id, name, score) VALUES (1, 'alice', 20), (2, 'bob', NULL), (3, 'carol', 20), (4, 'dave', 10)"
            )
            .unwrap(),
            QueryResult::AffectedRows(4)
        );

        let asc = db
            .execute("SELECT name, score FROM users ORDER BY score ASC, name ASC")
            .unwrap();
        assert_eq!(
            asc,
            QueryResult::Rows {
                columns: vec!["name".into(), "score".into()],
                rows: vec![
                    vec![SqlValue::Text("dave".into()), SqlValue::Int(10)],
                    vec![SqlValue::Text("alice".into()), SqlValue::Int(20)],
                    vec![SqlValue::Text("carol".into()), SqlValue::Int(20)],
                    vec![SqlValue::Text("bob".into()), SqlValue::Null],
                ],
            }
        );

        let desc = db
            .execute("SELECT name AS user_name FROM users ORDER BY score DESC LIMIT 2 OFFSET 1")
            .unwrap();
        assert_eq!(
            desc,
            QueryResult::Rows {
                columns: vec!["user_name".into()],
                rows: vec![
                    vec![SqlValue::Text("alice".into())],
                    vec![SqlValue::Text("carol".into())],
                ],
            }
        );

        let nulls_first = db
            .execute("SELECT id FROM users ORDER BY score ASC NULLS FIRST LIMIT 1")
            .unwrap();
        assert_eq!(
            nulls_first,
            QueryResult::Rows {
                columns: vec!["id".into()],
                rows: vec![vec![SqlValue::Int(2)]],
            }
        );

        let nulls_last = db
            .execute("SELECT id FROM users ORDER BY score DESC NULLS LAST LIMIT 1 OFFSET 3")
            .unwrap();
        assert_eq!(
            nulls_last,
            QueryResult::Rows {
                columns: vec!["id".into()],
                rows: vec![vec![SqlValue::Int(2)]],
            }
        );

        let explain = db.execute("EXPLAIN SELECT * FROM users WHERE id = 3").unwrap();
        match explain {
            QueryResult::Explain(plan) => {
                assert_eq!(plan.scanned_partitions.len(), 1);
                assert!(matches!(
                    plan.scanned_partitions[0].access,
                    ScanAccess::PointLookup(_)
                ));
            }
            other => panic!("unexpected result: {other:?}"),
        }

        assert_eq!(
            db.execute("UPDATE users SET score = 30 WHERE id = 2").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("DELETE FROM users WHERE score = 20").unwrap(),
            QueryResult::AffectedRows(2)
        );
        assert_eq!(
            db.execute("SELECT id, score FROM users ORDER BY id ASC").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "score".into()],
                rows: vec![
                    vec![SqlValue::Int(2), SqlValue::Int(30)],
                    vec![SqlValue::Int(4), SqlValue::Int(10)],
                ],
            }
        );
    }

    #[test]
    fn range_and_list_partition_routing_explain_and_child_access() {
        let (_dir, db) = enabled_db();

        db.execute(
            "CREATE TABLE events (id BIGINT NOT NULL, ts BIGINT NOT NULL, PRIMARY KEY (ts, id)) PARTITION BY RANGE (ts)",
        )
        .unwrap();
        db.execute("CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200)")
            .unwrap();
        db.execute("CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (200) TO (300)")
            .unwrap();
        db.execute("CREATE TABLE events_def PARTITION OF events DEFAULT")
            .unwrap();
        db.execute("INSERT INTO events VALUES (1, 150), (2, 250), (3, 900)")
            .unwrap();

        match db
            .execute("EXPLAIN SELECT * FROM events WHERE ts >= 120 AND ts < 180")
            .unwrap()
        {
            QueryResult::Explain(plan) => {
                let scanned: Vec<&str> = plan
                    .scanned_partitions
                    .iter()
                    .map(|p| p.partition_name.as_str())
                    .collect();
                assert_eq!(scanned, vec!["events_p1"]);
                assert_eq!(plan.pruned_partitions, vec!["events_p2", "events_def"]);
            }
            other => panic!("unexpected result: {other:?}"),
        }

        assert_eq!(
            db.execute("SELECT id, ts FROM events_p1").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "ts".into()],
                rows: vec![vec![SqlValue::BigInt(1), SqlValue::BigInt(150)]],
            }
        );
        assert!(db.execute("INSERT INTO events_p1 VALUES (4, 160)").is_err());
        assert!(db.execute("UPDATE events_p1 SET ts = 160").is_err());
        assert!(db.execute("DELETE FROM events_p1 WHERE id = 1").is_err());

        db.execute(
            "CREATE TABLE audit (ts TIMESTAMP NOT NULL, id INT NOT NULL, PRIMARY KEY (ts, id)) PARTITION BY RANGE (ts)",
        )
        .unwrap();
        db.execute(
            "CREATE TABLE audit_jan PARTITION OF audit FOR VALUES FROM ('2025-01-01T00:00:00Z') TO ('2025-02-01T00:00:00Z')",
        )
        .unwrap();
        db.execute(
            "CREATE TABLE audit_feb PARTITION OF audit FOR VALUES FROM ('2025-02-01T00:00:00Z') TO ('2025-03-01T00:00:00Z')",
        )
        .unwrap();
        db.execute(
            "INSERT INTO audit VALUES ('2025-01-15T12:00:00Z', 1), ('2025-02-10T00:00:00Z', 2)",
        )
        .unwrap();
        match db
            .execute("EXPLAIN SELECT * FROM audit WHERE ts = '2025-01-15T12:00:00Z'")
            .unwrap()
        {
            QueryResult::Explain(plan) => {
                assert_eq!(plan.scanned_partitions.len(), 1);
                assert_eq!(plan.scanned_partitions[0].partition_name, "audit_jan");
                assert_eq!(plan.pruned_partitions, vec!["audit_feb"]);
            }
            other => panic!("unexpected result: {other:?}"),
        }

        db.execute(
            "CREATE TABLE docs (slug TEXT NOT NULL, id INT NOT NULL, PRIMARY KEY (slug, id)) PARTITION BY RANGE (slug)",
        )
        .unwrap();
        db.execute("CREATE TABLE docs_am PARTITION OF docs FOR VALUES FROM ('a') TO ('n')")
            .unwrap();
        db.execute("CREATE TABLE docs_nz PARTITION OF docs FOR VALUES FROM ('n') TO (MAXVALUE)")
            .unwrap();
        db.execute("INSERT INTO docs VALUES ('alpha', 1), ('zeta', 2)")
            .unwrap();
        assert_eq!(
            db.execute("SELECT slug FROM docs_nz").unwrap(),
            QueryResult::Rows {
                columns: vec!["slug".into()],
                rows: vec![vec![SqlValue::Text("zeta".into())]],
            }
        );

        db.execute(
            "CREATE TABLE regions (code TEXT NOT NULL, id INT NOT NULL, PRIMARY KEY (code, id)) PARTITION BY LIST (code)",
        )
        .unwrap();
        db.execute("CREATE TABLE regions_apac PARTITION OF regions FOR VALUES IN ('sg', 'jp')")
            .unwrap();
        db.execute("CREATE TABLE regions_other PARTITION OF regions DEFAULT")
            .unwrap();
        db.execute("INSERT INTO regions VALUES ('sg', 1), ('us', 2)")
            .unwrap();
        assert_eq!(
            db.execute("SELECT code FROM regions_other").unwrap(),
            QueryResult::Rows {
                columns: vec!["code".into()],
                rows: vec![vec![SqlValue::Text("us".into())]],
            }
        );
    }

    #[test]
    fn default_partition_conflict_and_overlap_rejected() {
        let (_dir, db) = enabled_db();
        db.execute(
            "CREATE TABLE logs (bucket BIGINT NOT NULL, id INT NOT NULL, PRIMARY KEY (bucket, id)) PARTITION BY RANGE (bucket)",
        )
        .unwrap();
        db.execute("CREATE TABLE logs_p1 PARTITION OF logs FOR VALUES FROM (0) TO (10)")
            .unwrap();
        db.execute("CREATE TABLE logs_def PARTITION OF logs DEFAULT")
            .unwrap();
        db.execute("INSERT INTO logs VALUES (15, 1)").unwrap();

        assert!(
            db.execute("CREATE TABLE logs_p2 PARTITION OF logs FOR VALUES FROM (10) TO (20)")
                .is_err()
        );
        assert!(
            db.execute("CREATE TABLE logs_p3 PARTITION OF logs FOR VALUES FROM (20) TO (30)")
                .is_ok()
        );
        assert!(
            db.execute("CREATE TABLE logs_overlap PARTITION OF logs FOR VALUES FROM (5) TO (15)")
                .is_err()
        );
        assert!(
            db.execute("CREATE TABLE logs_def2 PARTITION OF logs DEFAULT")
                .is_err()
        );
        assert!(
            db.execute("CREATE TABLE logs_p1 (id INT PRIMARY KEY)")
                .is_err()
        );
    }

    #[test]
    fn cross_partition_update_swapped_pk_and_duplicate_rollback() {
        let (_dir, db) = enabled_db();
        db.execute(
            "CREATE TABLE items (bucket INT NOT NULL, id INT NOT NULL, label TEXT NOT NULL, PRIMARY KEY (bucket, id)) PARTITION BY RANGE (bucket)",
        )
        .unwrap();
        db.execute("CREATE TABLE items_low PARTITION OF items FOR VALUES FROM (0) TO (10)")
            .unwrap();
        db.execute("CREATE TABLE items_high PARTITION OF items FOR VALUES FROM (10) TO (20)")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1, 10, 'one'), (2, 20, 'two')")
            .unwrap();

        assert_eq!(
            db.execute("UPDATE items SET bucket = 15 WHERE bucket = 1 AND id = 10")
                .unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("SELECT id, label FROM items_low").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "label".into()],
                rows: vec![vec![SqlValue::Int(20), SqlValue::Text("two".into())]],
            }
        );
        assert_eq!(
            db.execute("SELECT bucket, id, label FROM items_high").unwrap(),
            QueryResult::Rows {
                columns: vec!["bucket".into(), "id".into(), "label".into()],
                rows: vec![vec![
                    SqlValue::Int(15),
                    SqlValue::Int(10),
                    SqlValue::Text("one".into()),
                ]],
            }
        );

        assert!(
            db.execute("INSERT INTO items VALUES (3, 30, 'ok'), (2, 20, 'dup')")
                .is_err()
        );
        assert_eq!(
            db.execute("SELECT id FROM items WHERE bucket = 3").unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into()],
                rows: vec![],
            }
        );

        assert!(db.execute("UPDATE items SET bucket = 15, id = 10").is_err());
        assert_eq!(
            db.execute("SELECT bucket, id, label FROM items ORDER BY id ASC")
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["bucket".into(), "id".into(), "label".into()],
                rows: vec![
                    vec![
                        SqlValue::Int(15),
                        SqlValue::Int(10),
                        SqlValue::Text("one".into()),
                    ],
                    vec![
                        SqlValue::Int(2),
                        SqlValue::Int(20),
                        SqlValue::Text("two".into()),
                    ],
                ],
            }
        );

        db.execute("CREATE TABLE swap_t (id INT PRIMARY KEY, v INT NOT NULL)")
            .unwrap();
        db.execute("INSERT INTO swap_t VALUES (1, 100), (2, 200)")
            .unwrap();
        assert_eq!(
            db.execute("UPDATE swap_t SET id = 3 WHERE id = 1").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("UPDATE swap_t SET id = 1 WHERE id = 2").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("UPDATE swap_t SET id = 2 WHERE id = 3").unwrap(),
            QueryResult::AffectedRows(1)
        );
        assert_eq!(
            db.execute("SELECT id, v FROM swap_t ORDER BY id ASC")
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "v".into()],
                rows: vec![
                    vec![SqlValue::Int(1), SqlValue::Int(200)],
                    vec![SqlValue::Int(2), SqlValue::Int(100)],
                ],
            }
        );
    }

    #[test]
    fn drop_table_cascade_and_physical_file_removal() {
        let (_dir, db) = enabled_db();
        db.execute(
            "CREATE TABLE orders (day INT NOT NULL, id INT NOT NULL, PRIMARY KEY (day, id)) PARTITION BY RANGE (day)",
        )
        .unwrap();
        db.execute("CREATE TABLE orders_d1 PARTITION OF orders FOR VALUES FROM (1) TO (2)")
            .unwrap();
        db.execute("CREATE TABLE orders_d2 PARTITION OF orders FOR VALUES FROM (2) TO (3)")
            .unwrap();
        assert_eq!(db.list_partition_files().unwrap().len(), 2);

        assert!(db.execute("DROP TABLE orders").is_err());
        assert_eq!(db.list_partition_files().unwrap().len(), 2);

        assert_eq!(
            db.execute("DROP TABLE orders_d1").unwrap(),
            QueryResult::DdlOk
        );
        assert_eq!(db.list_partition_files().unwrap().len(), 1);

        assert_eq!(
            db.execute("DROP TABLE orders CASCADE").unwrap(),
            QueryResult::DdlOk
        );
        assert!(db.list_partition_files().unwrap().is_empty());
        assert_eq!(
            db.execute("DROP TABLE IF EXISTS orders").unwrap(),
            QueryResult::DdlOk
        );
        assert!(db.execute("DROP TABLE orders").is_err());
    }

    #[test]
    fn reopen_durability_and_verify_all_trees() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = SqlDatabase::open(dir.path(), SqlConfig::paged_btree()).unwrap();
            db.execute(
                "CREATE TABLE kv (bucket INT NOT NULL, id INT NOT NULL, body TEXT, PRIMARY KEY (bucket, id)) PARTITION BY RANGE (bucket)",
            )
            .unwrap();
            db.execute("CREATE TABLE kv_p0 PARTITION OF kv FOR VALUES FROM (0) TO (100)")
                .unwrap();
            db.execute("INSERT INTO kv VALUES (1, 1, 'hello'), (2, 2, 'world')")
                .unwrap();
            let stats = db.verify_all_trees().unwrap();
            assert!(stats.contains_key(&CATALOG_FILE_ID));
            assert_eq!(stats.len(), 2);
        }

        let reopened = SqlDatabase::open(dir.path(), SqlConfig::paged_btree()).unwrap();
        assert_eq!(
            reopened
                .execute("SELECT id, body FROM kv ORDER BY id ASC")
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "body".into()],
                rows: vec![
                    vec![SqlValue::Int(1), SqlValue::Text("hello".into())],
                    vec![SqlValue::Int(2), SqlValue::Text("world".into())],
                ],
            }
        );
        let stats = reopened.verify_all_trees().unwrap();
        assert_eq!(stats.len(), reopened.live_file_ids().unwrap().len());
        assert_eq!(reopened.list_partition_files().unwrap().len(), 1);
    }

    #[test]
    fn overflow_row_round_trip_through_sql() {
        let dir = tempfile::tempdir().unwrap();
        let big_text = "x".repeat(6000);
        let big_blob = vec![0xABu8; 6100];
        let hex_blob = "AB".repeat(6100);
        {
            let db = SqlDatabase::open(dir.path(), SqlConfig::paged_btree()).unwrap();
            db.execute("CREATE TABLE blobs (id INT PRIMARY KEY, body TEXT NOT NULL, raw BLOB NOT NULL)")
                .unwrap();
            let insert_sql = format!(
                "INSERT INTO blobs VALUES (1, '{big_text}', X'{hex_blob}')"
            );
            assert_eq!(db.execute(&insert_sql).unwrap(), QueryResult::AffectedRows(1));
            let stats = db.verify_all_trees().unwrap();
            let table_file_id = *db
                .live_file_ids()
                .unwrap()
                .iter()
                .find(|&&id| id != CATALOG_FILE_ID)
                .unwrap();
            assert!(stats[&table_file_id].overflow_pages > 0);
        }

        let reopened = SqlDatabase::open(dir.path(), SqlConfig::paged_btree()).unwrap();
        assert_eq!(
            reopened.execute("SELECT body, raw FROM blobs WHERE id = 1").unwrap(),
            QueryResult::Rows {
                columns: vec!["body".into(), "raw".into()],
                rows: vec![vec![SqlValue::Text(big_text), SqlValue::Blob(big_blob)]],
            }
        );
        assert_eq!(
            reopened.execute("DELETE FROM blobs WHERE id = 1").unwrap(),
            QueryResult::AffectedRows(1)
        );
        let stats = reopened.verify_all_trees().unwrap();
        let table_file_id = *reopened
            .live_file_ids()
            .unwrap()
            .iter()
            .find(|&&id| id != CATALOG_FILE_ID)
            .unwrap();
        assert_eq!(stats[&table_file_id].overflow_pages, 0);
    }

    #[test]
    fn create_table_rejects_invalid_keys() {
        let (_dir, db) = enabled_db();
        assert!(db.execute("CREATE TABLE no_pk (id INT)").is_err());
        assert!(db.execute("CREATE TABLE dbl_pk (id DOUBLE PRIMARY KEY)").is_err());
        assert!(
            db.execute(
                "CREATE TABLE nullable_part (id INT PRIMARY KEY, k INT) PARTITION BY RANGE (k)"
            )
            .is_err()
        );
        assert!(
            db.execute(
                "CREATE TABLE part_not_in_pk (id INT PRIMARY KEY, k INT NOT NULL) PARTITION BY RANGE (k)"
            )
            .is_err()
        );
        assert!(
            db.execute(
                "CREATE TABLE dbl_part (id INT NOT NULL, k DOUBLE NOT NULL, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)"
            )
            .is_err()
        );
    }

    #[test]
    fn column_family_lsm_backend_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let lsm = CfLsmConfig {
            memtable_size_threshold: 64,
            max_level0_files: 2,
            target_sstable_bytes: 128,
            level_base_bytes: 256,
            level_size_multiplier: 2,
            wal_segment_size: 256,
            max_retained_wal_segments: 2,
            bloom_false_positive_rate: 0.01,
            ..CfLsmConfig::default()
        };
        {
            let db =
                SqlDatabase::open(dir.path(), SqlConfig::column_family_lsm_with(lsm.clone()))
                    .unwrap();
            assert!(db.verify_all_trees().is_err());
            db.execute(
                "CREATE TABLE orders (id BIGINT NOT NULL, region TEXT NOT NULL, note TEXT, PRIMARY KEY (id, region)) PARTITION BY RANGE (id)",
            )
            .unwrap();
            db.execute("CREATE TABLE orders_low PARTITION OF orders FOR VALUES FROM (0) TO (100)")
                .unwrap();
            db.execute(
                "CREATE TABLE orders_high PARTITION OF orders FOR VALUES FROM (100) TO (200)",
            )
            .unwrap();
            db.execute("INSERT INTO orders VALUES (10, 'us', 'first'), (150, 'eu', 'second')")
                .unwrap();
            db.execute("UPDATE orders SET id = 120 WHERE id = 10")
                .unwrap();
            assert!(matches!(
                db.verify_storage().unwrap(),
                SqlStorageStats::ColumnFamilyLsm(_)
            ));
        }

        let reopened =
            SqlDatabase::open(dir.path(), SqlConfig::column_family_lsm_with(lsm)).unwrap();
        assert_eq!(
            reopened
                .execute("SELECT id, region, note FROM orders ORDER BY id ASC")
                .unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into(), "region".into(), "note".into()],
                rows: vec![
                    vec![
                        SqlValue::BigInt(120),
                        SqlValue::Text("us".into()),
                        SqlValue::Text("first".into()),
                    ],
                    vec![
                        SqlValue::BigInt(150),
                        SqlValue::Text("eu".into()),
                        SqlValue::Text("second".into()),
                    ],
                ],
            }
        );
        assert!(matches!(
            reopened.execute("EXPLAIN SELECT id FROM orders WHERE id = 150").unwrap(),
            QueryResult::Explain(plan) if plan.pruned_partitions == vec!["orders_low".to_string()]
        ));
        assert!(matches!(
            reopened.verify_storage().unwrap(),
            SqlStorageStats::ColumnFamilyLsm(_)
        ));
    }

    #[test]
    fn parse_sql_batch_and_bare_txn_control_rejected() {
        let batch = crate::sql::parser::parse_sql_batch(
            "BEGIN; CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1); COMMIT; ROLLBACK;",
        )
        .unwrap();
        assert_eq!(batch.len(), 5);
        assert_eq!(batch[0], SqlStatement::Begin);
        assert_eq!(batch[3], SqlStatement::Commit);
        assert_eq!(batch[4], SqlStatement::Rollback);

        let (_dir, db) = enabled_db();
        assert!(db.execute("BEGIN").is_err());
        assert!(db.execute("COMMIT").is_err());
        assert!(db.execute("ROLLBACK").is_err());
    }

    #[test]
    fn execute_transaction_atomic_commit_and_rollback_both_backends() {
        for config in [SqlConfig::paged_btree(), SqlConfig::column_family_lsm()] {
            let dir = tempfile::tempdir().unwrap();
            let db = SqlDatabase::open(dir.path(), config).unwrap();

            let results = db
                .execute_transaction(&[
                    "CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL)",
                    "INSERT INTO acct VALUES (1, 100), (2, 200)",
                    "UPDATE acct SET bal = 150 WHERE id = 1",
                    "SELECT id, bal FROM acct ORDER BY id ASC",
                ])
                .unwrap();
            assert_eq!(results.len(), 4);
            assert_eq!(
                results[3],
                QueryResult::Rows {
                    columns: vec!["id".into(), "bal".into()],
                    rows: vec![
                        vec![SqlValue::Int(1), SqlValue::Int(150)],
                        vec![SqlValue::Int(2), SqlValue::Int(200)],
                    ],
                }
            );

            let rollback_err = db.execute_transaction(&[
                "CREATE TABLE ghost (id INT PRIMARY KEY, v INT NOT NULL)",
                "INSERT INTO ghost VALUES (1, 10)",
                "INSERT INTO acct VALUES (3, 300), (1, 999)",
            ]);
            assert!(rollback_err.is_err());
            assert!(db.execute("SELECT * FROM ghost").is_err());
            assert_eq!(
                db.execute("SELECT id, bal FROM acct ORDER BY id ASC")
                    .unwrap(),
                QueryResult::Rows {
                    columns: vec!["id".into(), "bal".into()],
                    rows: vec![
                        vec![SqlValue::Int(1), SqlValue::Int(150)],
                        vec![SqlValue::Int(2), SqlValue::Int(200)],
                    ],
                }
            );
            let _ = db.verify_storage().unwrap();
        }
    }

    #[test]
    fn atomic_and_independent_batches_persist_extra_catalog_meta() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SqlStore::open(
            dir.path(),
            SqlStorageBackend::ColumnFamilyLsm,
            CfLsmConfig::default(),
        )
        .unwrap();

        let ok_stmts = crate::sql::parser::parse_sql_batch(
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL); INSERT INTO items VALUES (1, 'a');",
        )
        .unwrap();
        let _ = execute_atomic_statements(&mut store, ok_stmts, Some((b"raft:state", b"v1")))
            .unwrap();
        assert_eq!(
            store.get_catalog_meta(b"raft:state").unwrap(),
            Some(b"v1".to_vec())
        );

        let fail_stmts = crate::sql::parser::parse_sql_batch(
            "INSERT INTO items VALUES (2, 'b'); INSERT INTO items VALUES (1, 'dup');",
        )
        .unwrap();
        assert!(
            execute_atomic_statements(&mut store, fail_stmts, Some((b"raft:state", b"v2"))).is_err()
        );
        assert_eq!(
            store.get_catalog_meta(b"raft:state").unwrap(),
            Some(b"v1".to_vec())
        );

        let ind_stmts =
            crate::sql::parser::parse_sql_batch("INSERT INTO items VALUES (3, 'c');").unwrap();
        let ind_res = execute_independent_batch(
            &mut store,
            ind_stmts,
            Some((b"raft:state", b"v3")),
            None,
        );
        assert_eq!(ind_res.len(), 1);
        assert!(ind_res[0].is_ok());
        assert_eq!(
            store.get_catalog_meta(b"raft:state").unwrap(),
            Some(b"v3".to_vec())
        );
    }

    #[test]
    fn sql_wire_types_serde_json_roundtrip() {
        let values = vec![
            SqlValue::Null,
            SqlValue::Int(-7),
            SqlValue::BigInt(42),
            SqlValue::Double(3.5),
            SqlValue::Boolean(true),
            SqlValue::Text("hello".to_string()),
            SqlValue::Blob(vec![1, 2, 3]),
            SqlValue::Timestamp(1_700_000_000_000_000),
        ];
        let val_json = serde_json::to_string(&values).unwrap();
        let val_decoded: Vec<SqlValue> = serde_json::from_str(&val_json).unwrap();
        assert_eq!(val_decoded, values);

        let plan = ExplainPlan {
            table: "events".to_string(),
            scanned_partitions: vec![PartitionScanPlan {
                partition_name: "events_p1".to_string(),
                file_id: 2,
                access: ScanAccess::RangeScan {
                    start: Bound::Included(vec![1]),
                    end: Bound::Excluded(vec![9]),
                },
            }],
            pruned_partitions: vec!["events_p2".to_string()],
        };
        let plan_json = serde_json::to_string(&plan).unwrap();
        let plan_decoded: ExplainPlan = serde_json::from_str(&plan_json).unwrap();
        assert_eq!(plan_decoded, plan);

        let result = QueryResult::Rows {
            columns: vec!["id".to_string(), "name".to_string()],
            rows: vec![vec![SqlValue::Int(1), SqlValue::Text("alice".to_string())]],
        };
        let res_json = serde_json::to_string(&result).unwrap();
        let res_decoded: QueryResult = serde_json::from_str(&res_json).unwrap();
        assert_eq!(res_decoded, result);
    }
}
