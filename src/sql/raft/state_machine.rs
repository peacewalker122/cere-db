use std::fs::{self, File, OpenOptions};
use std::io::{Cursor, Write};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, OptionalSend, RaftTypeConfig,
    Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::error::DBError;
use crate::sql::executor::{
    QueryResult, SqlCommitMetrics, execute_atomic_statements_with_options, execute_binary_append,
    execute_independent_batch_with_options, is_ddl_statement,
};
use crate::sql::parser::{SqlStatement, parse_sql};
use crate::sql::raft::types::{
    PersistedRaftMeta, RaftSqlRequest, RaftSqlResponse, SqlRaftTypeConfig,
};
use crate::sql::storage_backend::SqlStore;
use crate::storage::cf_lsm::{AsyncCheckpointConfig, CATALOG_CF_ID, CfLsmSnapshot};
use crate::storage::checksum::{calculate_crc32, verify_crc32};

const RAFT_STATE_META_KEY: &[u8] = b"raft:state";
const SNAPSHOT_FILE: &str = "latest.snap";
const SNAPSHOT_TMP_FILE: &str = "latest.snap.tmp";
const SNAPSHOT_MAGIC: &[u8; 4] = b"RFSN";
const SNAPSHOT_VERSION: u32 = 1;
const SNAPSHOT_HEADER_LEN: usize = 4 + 4 + 4;
const SNAPSHOT_CRC_LEN: usize = 4;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotEnvelope {
    meta: SnapshotMeta<u64, BasicNode>,
    data: CfLsmSnapshot,
}

#[derive(Debug, Clone)]
struct StoredSnapshot {
    meta: SnapshotMeta<u64, BasicNode>,
    data: Vec<u8>,
}

#[derive(Default)]
struct SmState {
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    snapshot_seq: u64,
    current_snapshot: Option<StoredSnapshot>,
}

pub(crate) struct SqlRaftStateMachine<C = SqlRaftTypeConfig> {
    store: Arc<RwLock<SqlStore>>,
    snapshot_dir: PathBuf,
    inner: Arc<Mutex<SmState>>,
    commit_metrics: Arc<SqlCommitMetrics>,
    single_wal_apply: bool,
    async_checkpoint: AsyncCheckpointConfig,
    checkpoint_threshold_bytes: usize,
    secondary_indexes_enabled: bool,
    inline_blocking: bool,
    _marker: PhantomData<fn() -> C>,
}

impl<C> Clone for SqlRaftStateMachine<C> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            snapshot_dir: self.snapshot_dir.clone(),
            inner: Arc::clone(&self.inner),
            commit_metrics: Arc::clone(&self.commit_metrics),
            single_wal_apply: self.single_wal_apply,
            async_checkpoint: self.async_checkpoint,
            checkpoint_threshold_bytes: self.checkpoint_threshold_bytes,
            secondary_indexes_enabled: self.secondary_indexes_enabled,
            inline_blocking: self.inline_blocking,
            _marker: PhantomData,
        }
    }
}

pub(crate) struct SqlRaftSnapshotBuilder<C = SqlRaftTypeConfig> {
    store: Arc<RwLock<SqlStore>>,
    snapshot_dir: PathBuf,
    inner: Arc<Mutex<SmState>>,
    single_wal_apply: bool,
    inline_blocking: bool,
    _marker: PhantomData<fn() -> C>,
}

impl<C> SqlRaftStateMachine<C> {
    pub(crate) fn open(
        store: Arc<RwLock<SqlStore>>,
        snapshot_dir: PathBuf,
        commit_metrics: Arc<SqlCommitMetrics>,
        single_wal_apply: bool,
        async_checkpoint: AsyncCheckpointConfig,
        checkpoint_threshold_bytes: usize,
        secondary_indexes_enabled: bool,
    ) -> Result<Self, DBError> {
        Self::open_with_blocking_mode(
            store,
            snapshot_dir,
            commit_metrics,
            single_wal_apply,
            async_checkpoint,
            checkpoint_threshold_bytes,
            secondary_indexes_enabled,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_blocking_mode(
        store: Arc<RwLock<SqlStore>>,
        snapshot_dir: PathBuf,
        commit_metrics: Arc<SqlCommitMetrics>,
        single_wal_apply: bool,
        async_checkpoint: AsyncCheckpointConfig,
        checkpoint_threshold_bytes: usize,
        secondary_indexes_enabled: bool,
        inline_blocking: bool,
    ) -> Result<Self, DBError> {
        fs::create_dir_all(&snapshot_dir)?;
        let persisted = {
            let guard = store
                .read()
                .map_err(|_| DBError::MutexPoisoned("SQL store read lock poisoned".to_string()))?;
            match guard.get_catalog_meta(RAFT_STATE_META_KEY)? {
                Some(bytes) => serde_json::from_slice::<PersistedRaftMeta>(&bytes)
                    .map_err(|e| DBError::Corrupted(format!("invalid raft:state metadata: {e}")))?,
                None => PersistedRaftMeta::default(),
            }
        };

        let snapshot_path = snapshot_dir.join(SNAPSHOT_FILE);
        let current_snapshot = if snapshot_path.exists() {
            let raw = fs::read(&snapshot_path)?;
            let envelope = decode_snapshot_bytes(&raw)?;
            Some(StoredSnapshot {
                meta: envelope.meta,
                data: raw,
            })
        } else {
            None
        };

        Ok(Self {
            store,
            snapshot_dir,
            inner: Arc::new(Mutex::new(SmState {
                last_applied: persisted.last_applied,
                last_membership: persisted.last_membership,
                snapshot_seq: 0,
                current_snapshot,
            })),
            commit_metrics,
            single_wal_apply,
            async_checkpoint,
            checkpoint_threshold_bytes,
            secondary_indexes_enabled,
            inline_blocking,
            _marker: PhantomData,
        })
    }

    pub(crate) async fn checkpoint_now(&self) -> Result<(), DBError> {
        let store_arc = Arc::clone(&self.store);
        let (last_applied, last_membership) = {
            let guard = self.inner.lock().await;
            (guard.last_applied, guard.last_membership.clone())
        };
        let task = move || -> Result<(), DBError> {
            let mut store = store_arc.write().map_err(|_| {
                DBError::MutexPoisoned("SQL store write lock poisoned".to_string())
            })?;
            let meta_bytes = encode_raft_meta(last_applied, &last_membership)?;
            store.checkpoint_all(Some((RAFT_STATE_META_KEY, &meta_bytes)))
        };
        if self.inline_blocking {
            return task();
        }
        tokio::task::spawn_blocking(task)
            .await
            .map_err(|e| DBError::StorageError(format!("checkpoint task join failed: {e}")))?
    }
}

impl<C> RaftSnapshotBuilder<C> for SqlRaftSnapshotBuilder<C>
where
    C: RaftTypeConfig<
        D = RaftSqlRequest,
        R = RaftSqlResponse,
        NodeId = u64,
        Node = BasicNode,
        SnapshotData = Cursor<Vec<u8>>,
        Entry = Entry<C>,
    >,
{
    async fn build_snapshot(&mut self) -> Result<Snapshot<C>, StorageError<u64>> {
        let store_arc = Arc::clone(&self.store);
        let snapshot_dir = self.snapshot_dir.clone();
        let inner_arc = Arc::clone(&self.inner);
        let single_wal_apply = self.single_wal_apply;

        let (last_applied, last_membership, seq) = {
            let mut guard = inner_arc.lock().await;
            guard.snapshot_seq = guard.snapshot_seq.saturating_add(1);
            (
                guard.last_applied,
                guard.last_membership.clone(),
                guard.snapshot_seq,
            )
        };

        let task = move || -> Result<StoredSnapshot, DBError> {
            let data = if single_wal_apply {
                let mut guard = store_arc.write().map_err(|_| {
                    DBError::MutexPoisoned("SQL store write lock poisoned".to_string())
                })?;
                let meta_bytes = encode_raft_meta(last_applied, &last_membership)?;
                guard.checkpoint_all(Some((RAFT_STATE_META_KEY, &meta_bytes)))?;
                guard.export_snapshot()?
            } else {
                let guard = store_arc.read().map_err(|_| {
                    DBError::MutexPoisoned("SQL store read lock poisoned".to_string())
                })?;
                guard.export_snapshot()?
            };

            let snapshot_id = match last_applied {
                Some(id) => format!("{}-{}-{}", id.leader_id, id.index, seq),
                None => format!("0-0-{seq}"),
            };

            let meta = SnapshotMeta {
                last_log_id: last_applied,
                last_membership,
                snapshot_id,
            };

            let envelope = SnapshotEnvelope {
                meta: meta.clone(),
                data,
            };
            let bytes = encode_snapshot_bytes(&envelope)?;
            write_snapshot_file(&snapshot_dir, &bytes)?;
            Ok(StoredSnapshot { meta, data: bytes })
        };

        let stored = if self.inline_blocking {
            task()
        } else {
            tokio::task::spawn_blocking(task)
                .await
                .map_err(|e| join_err_to_storage_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?
        }
        .map_err(|e| db_err_to_storage_err(ErrorSubject::Snapshot(None), ErrorVerb::Write, e))?;

        let snapshot = Snapshot {
            meta: stored.meta.clone(),
            snapshot: Box::new(Cursor::new(stored.data.clone())),
        };
        let mut guard = inner_arc.lock().await;
        guard.current_snapshot = Some(stored);
        Ok(snapshot)
    }
}

impl<C> RaftStateMachine<C> for SqlRaftStateMachine<C>
where
    C: RaftTypeConfig<
        D = RaftSqlRequest,
        R = RaftSqlResponse,
        NodeId = u64,
        Node = BasicNode,
        SnapshotData = Cursor<Vec<u8>>,
        Entry = Entry<C>,
    >,
{
    type SnapshotBuilder = SqlRaftSnapshotBuilder<C>;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        let guard = self.inner.lock().await;
        Ok((guard.last_applied, guard.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<RaftSqlResponse>, StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<C>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let batch: Vec<Entry<C>> = entries.into_iter().collect();
        let store_arc = Arc::clone(&self.store);
        let commit_metrics = Arc::clone(&self.commit_metrics);
        let single_wal_apply = self.single_wal_apply;
        let async_checkpoint = self.async_checkpoint;
        let checkpoint_threshold_bytes = self.checkpoint_threshold_bytes;
        let secondary_indexes_enabled = self.secondary_indexes_enabled;
        let (mut last_applied, mut last_membership) = {
            let guard = self.inner.lock().await;
            (guard.last_applied, guard.last_membership.clone())
        };

        let task = move || -> Result<
            (Vec<RaftSqlResponse>, Option<LogId<u64>>, StoredMembership<u64, BasicNode>),
            DBError,
        > {
            let mut responses = Vec::with_capacity(batch.len());
            let mut need_backpressure = false;
            {
                let mut store = store_arc.write().map_err(|_| {
                    DBError::MutexPoisoned("SQL store write lock poisoned".to_string())
                })?;
                let mut force_checkpoint = false;

                for entry in batch {
                    last_applied = Some(entry.log_id);
                    match entry.payload {
                        EntryPayload::Blank => {
                            if !single_wal_apply {
                                let meta_bytes =
                                    encode_raft_meta(last_applied, &last_membership)?;
                                store.put_catalog_meta(RAFT_STATE_META_KEY, &meta_bytes)?;
                            }
                            responses.push(RaftSqlResponse::Noop);
                        }
                        EntryPayload::Membership(membership) => {
                            last_membership =
                                StoredMembership::new(Some(entry.log_id), membership);
                            if single_wal_apply {
                                force_checkpoint = true;
                            } else {
                                let meta_bytes =
                                    encode_raft_meta(last_applied, &last_membership)?;
                                store.put_catalog_meta(RAFT_STATE_META_KEY, &meta_bytes)?;
                            }
                            responses.push(RaftSqlResponse::Noop);
                        }
                        EntryPayload::Normal(req) => {
                            let meta_bytes =
                                encode_raft_meta(last_applied, &last_membership)?;
                            let (resp, contains_ddl) = apply_normal_request(
                                &mut store,
                                req,
                                &meta_bytes,
                                &commit_metrics,
                                single_wal_apply,
                                secondary_indexes_enabled,
                            )?;
                            if contains_ddl {
                                force_checkpoint = true;
                            }
                            responses.push(resp);
                        }
                    }
                }

                if single_wal_apply {
                    if force_checkpoint {
                        let meta_bytes =
                            encode_raft_meta(last_applied, &last_membership)?;
                        store.checkpoint_all(Some((RAFT_STATE_META_KEY, &meta_bytes)))?;
                    } else if async_checkpoint.enabled {
                        if store.active_memtable_bytes()? >= checkpoint_threshold_bytes {
                            let meta_bytes =
                                encode_raft_meta(last_applied, &last_membership)?;
                            let pending = store.schedule_async_checkpoint(Some((
                                RAFT_STATE_META_KEY,
                                &meta_bytes,
                            )))?;
                            need_backpressure =
                                pending >= async_checkpoint.max_pending_checkpoints;
                        }
                    } else if store.dirty_memtable_bytes()? >= checkpoint_threshold_bytes {
                        let meta_bytes =
                            encode_raft_meta(last_applied, &last_membership)?;
                        store.checkpoint_all(Some((RAFT_STATE_META_KEY, &meta_bytes)))?;
                    }
                }
            }

            if need_backpressure {
                let store = store_arc.read().map_err(|_| {
                    DBError::MutexPoisoned("SQL store read lock poisoned".to_string())
                })?;
                store.wait_for_pending_checkpoints_below(
                    async_checkpoint.max_pending_checkpoints,
                )?;
            }

            Ok((responses, last_applied, last_membership))
        };

        let (responses, next_last_applied, next_last_membership) = if self.inline_blocking {
            task()
        } else {
            tokio::task::spawn_blocking(task)
                .await
                .map_err(|e| join_err_to_storage_err(ErrorSubject::Apply(LogId::default()), ErrorVerb::Write, e))?
        }
        .map_err(|e| db_err_to_storage_err(ErrorSubject::Apply(LogId::default()), ErrorVerb::Write, e))?;

        let mut guard = self.inner.lock().await;
        guard.last_applied = next_last_applied;
        guard.last_membership = next_last_membership;
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SqlRaftSnapshotBuilder {
            store: Arc::clone(&self.store),
            snapshot_dir: self.snapshot_dir.clone(),
            inner: Arc::clone(&self.inner),
            single_wal_apply: self.single_wal_apply,
            inline_blocking: self.inline_blocking,
            _marker: PhantomData,
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let store_arc = Arc::clone(&self.store);
        let snapshot_dir = self.snapshot_dir.clone();
        let meta = meta.clone();
        let raw_bytes = snapshot.into_inner();
        let subject = ErrorSubject::Snapshot(Some(meta.signature()));

        let task = move || -> Result<StoredSnapshot, DBError> {
            let mut envelope = decode_snapshot_bytes(&raw_bytes)?;
            let meta_bytes = encode_raft_meta(meta.last_log_id, &meta.last_membership)?;
            let catalog_entries = envelope.data.cfs.entry(CATALOG_CF_ID).or_default();
            catalog_entries.retain(|(k, _)| k.as_slice() != RAFT_STATE_META_KEY);
            catalog_entries.push((RAFT_STATE_META_KEY.to_vec(), meta_bytes));

            {
                let mut store = store_arc.write().map_err(|_| {
                    DBError::MutexPoisoned("SQL store write lock poisoned".to_string())
                })?;
                store.install_snapshot(&envelope.data)?;
            }

            let persisted_envelope = SnapshotEnvelope {
                meta: meta.clone(),
                data: envelope.data,
            };
            let persisted_bytes = encode_snapshot_bytes(&persisted_envelope)?;
            write_snapshot_file(&snapshot_dir, &persisted_bytes)?;
            Ok(StoredSnapshot {
                meta,
                data: persisted_bytes,
            })
        };

        let stored = if self.inline_blocking {
            task()
        } else {
            tokio::task::spawn_blocking(task)
                .await
                .map_err(|e| join_err_to_storage_err(subject.clone(), ErrorVerb::Write, e))?
        }
        .map_err(|e| db_err_to_storage_err(subject, ErrorVerb::Write, e))?;

        let mut guard = self.inner.lock().await;
        guard.last_applied = stored.meta.last_log_id;
        guard.last_membership = stored.meta.last_membership.clone();
        guard.current_snapshot = Some(stored);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<C>>, StorageError<u64>> {
        let guard = self.inner.lock().await;
        Ok(guard.current_snapshot.as_ref().map(|snap| Snapshot {
            meta: snap.meta.clone(),
            snapshot: Box::new(Cursor::new(snap.data.clone())),
        }))
    }
}

fn apply_normal_request(
    store: &mut SqlStore,
    req: RaftSqlRequest,
    meta_bytes: &[u8],
    commit_metrics: &SqlCommitMetrics,
    single_wal_apply: bool,
    secondary_indexes_enabled: bool,
) -> Result<(RaftSqlResponse, bool), DBError> {
    let meta_opt = (!single_wal_apply).then_some((RAFT_STATE_META_KEY, meta_bytes));
    match req {
        RaftSqlRequest::AtomicTxn { statements } => {
            let mut parsed = Vec::with_capacity(statements.len());
            for sql in &*statements {
                match parse_sql(sql) {
                    Ok(stmt) => {
                        if matches!(
                            stmt,
                            SqlStatement::Begin | SqlStatement::Commit | SqlStatement::Rollback
                        ) {
                            if !single_wal_apply {
                                store.put_catalog_meta(RAFT_STATE_META_KEY, meta_bytes)?;
                            }
                            return Ok((
                                RaftSqlResponse::TxnErr(
                                    "BEGIN/COMMIT/ROLLBACK are not allowed inside AtomicTxn"
                                        .to_string(),
                                ),
                                false,
                            ));
                        }
                        parsed.push(stmt);
                    }
                    Err(err) => {
                        if !single_wal_apply {
                            store.put_catalog_meta(RAFT_STATE_META_KEY, meta_bytes)?;
                        }
                        return Ok((RaftSqlResponse::TxnErr(err.to_string()), false));
                    }
                }
            }
            if parsed.is_empty() {
                if !single_wal_apply {
                    store.put_catalog_meta(RAFT_STATE_META_KEY, meta_bytes)?;
                }
                return Ok((RaftSqlResponse::TxnOk(Vec::new()), false));
            }
            let contains_ddl = parsed.iter().any(is_ddl_statement);
            match execute_atomic_statements_with_options(
                store,
                parsed,
                meta_opt,
                secondary_indexes_enabled,
            ) {
                Ok(results) => {
                    commit_metrics.record_batch(results.len().max(1));
                    Ok((RaftSqlResponse::TxnOk(results), contains_ddl))
                }
                Err(err) => {
                    if !single_wal_apply {
                        store.put_catalog_meta(RAFT_STATE_META_KEY, meta_bytes)?;
                    }
                    Ok((RaftSqlResponse::TxnErr(err.to_string()), false))
                }
            }
        }
        RaftSqlRequest::IndependentBatch { statements } => {
            let mut slots: Vec<Result<QueryResult, String>> =
                vec![Err("unexecuted statement".to_string()); statements.len()];
            let mut valid_indices = Vec::new();
            let mut valid_stmts = Vec::new();

            for (idx, sql) in statements.iter().enumerate() {
                match parse_sql(sql) {
                    Ok(stmt) => {
                        valid_indices.push(idx);
                        valid_stmts.push(stmt);
                    }
                    Err(err) => {
                        slots[idx] = Err(err.to_string());
                    }
                }
            }

            if valid_stmts.is_empty() {
                if !single_wal_apply {
                    store.put_catalog_meta(RAFT_STATE_META_KEY, meta_bytes)?;
                }
                return Ok((RaftSqlResponse::Batch(slots), false));
            }

            let is_single_ddl = valid_stmts.len() == 1 && is_ddl_statement(&valid_stmts[0]);
            let batch_results = execute_independent_batch_with_options(
                store,
                valid_stmts,
                meta_opt,
                Some(commit_metrics),
                secondary_indexes_enabled,
            );
            let ddl_committed = is_single_ddl && batch_results.first().is_some_and(Result::is_ok);
            let mut needs_meta_fallback =
                is_single_ddl && batch_results.first().is_some_and(Result::is_err);
            let any_ok = batch_results.iter().any(Result::is_ok);
            if !is_single_ddl && !any_ok {
                needs_meta_fallback = true;
            }

            for (idx, res) in valid_indices.into_iter().zip(batch_results) {
                slots[idx] = res.map_err(|e| e.to_string());
            }

            if !single_wal_apply && needs_meta_fallback {
                store.put_catalog_meta(RAFT_STATE_META_KEY, meta_bytes)?;
            }

            Ok((RaftSqlResponse::Batch(slots), ddl_committed))
        }
        RaftSqlRequest::BinaryAppend(batch) => match execute_binary_append(store, &*batch, meta_opt)
        {
            Ok(count) => {
                commit_metrics.record_batch(count.max(1));
                Ok((RaftSqlResponse::BinaryAppendOk(count), false))
            }
            Err(err) => {
                if !single_wal_apply {
                    store.put_catalog_meta(RAFT_STATE_META_KEY, meta_bytes)?;
                }
                Ok((RaftSqlResponse::TxnErr(err.to_string()), false))
            }
        },
    }
}

fn encode_raft_meta(
    last_applied: Option<LogId<u64>>,
    last_membership: &StoredMembership<u64, BasicNode>,
) -> Result<Vec<u8>, DBError> {
    let meta = PersistedRaftMeta {
        last_applied,
        last_membership: last_membership.clone(),
    };
    serde_json::to_vec(&meta)
        .map_err(|e| DBError::StorageError(format!("raft:state serialize failed: {e}")))
}

fn encode_snapshot_bytes(envelope: &SnapshotEnvelope) -> Result<Vec<u8>, DBError> {
    let payload = serde_json::to_vec(envelope)
        .map_err(|e| DBError::StorageError(format!("snapshot serialize failed: {e}")))?;
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| DBError::StorageError("snapshot payload exceeds u32 length".to_string()))?;
    let crc = calculate_crc32(&payload);
    let mut out = Vec::with_capacity(SNAPSHOT_HEADER_LEN + payload.len() + SNAPSHOT_CRC_LEN);
    out.extend_from_slice(SNAPSHOT_MAGIC);
    out.extend_from_slice(&SNAPSHOT_VERSION.to_be_bytes());
    out.extend_from_slice(&payload_len.to_be_bytes());
    out.extend_from_slice(&payload);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

fn decode_snapshot_bytes(bytes: &[u8]) -> Result<SnapshotEnvelope, DBError> {
    if bytes.len() < SNAPSHOT_HEADER_LEN + SNAPSHOT_CRC_LEN {
        return Err(DBError::Corrupted("snapshot data truncated".to_string()));
    }
    if &bytes[..4] != SNAPSHOT_MAGIC {
        return Err(DBError::Corrupted("snapshot magic mismatch".to_string()));
    }
    let version = u32::from_be_bytes(bytes[4..8].try_into()?);
    if version != SNAPSHOT_VERSION {
        return Err(DBError::Corrupted(format!(
            "unsupported snapshot version: {version}"
        )));
    }
    let payload_len = u32::from_be_bytes(bytes[8..12].try_into()?) as usize;
    let expected_total = SNAPSHOT_HEADER_LEN
        .checked_add(payload_len)
        .and_then(|n| n.checked_add(SNAPSHOT_CRC_LEN))
        .ok_or_else(|| DBError::Corrupted("snapshot length overflow".to_string()))?;
    if bytes.len() != expected_total {
        return Err(DBError::Corrupted(format!(
            "snapshot length mismatch: expected {expected_total}, got {}",
            bytes.len()
        )));
    }
    let payload = &bytes[SNAPSHOT_HEADER_LEN..SNAPSHOT_HEADER_LEN + payload_len];
    let expected_crc = u32::from_be_bytes(bytes[SNAPSHOT_HEADER_LEN + payload_len..].try_into()?);
    verify_crc32(payload, expected_crc)?;
    serde_json::from_slice::<SnapshotEnvelope>(payload)
        .map_err(|e| DBError::Corrupted(format!("snapshot decode failed: {e}")))
}

fn write_snapshot_file(dir: &Path, bytes: &[u8]) -> Result<(), DBError> {
    fs::create_dir_all(dir)?;
    let tmp_path = dir.join(SNAPSHOT_TMP_FILE);
    let final_path = dir.join(SNAPSHOT_FILE);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.flush()?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, &final_path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn db_err_to_storage_err(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    err: DBError,
) -> StorageError<u64> {
    StorageError::IO {
        source: StorageIOError::new(
            subject,
            verb,
            openraft::anyerror::AnyError::new(&std::io::Error::other(err.to_string())),
        ),
    }
}

fn join_err_to_storage_err(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    err: tokio::task::JoinError,
) -> StorageError<u64> {
    StorageError::IO {
        source: StorageIOError::new(
            subject,
            verb,
            openraft::anyerror::AnyError::new(&std::io::Error::other(err.to_string())),
        ),
    }
}
