use std::collections::BTreeMap;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use ceredb::api::api::AsyncKVEngine;
use ceredb::error::DBError;
use ceredb::storage::cf_lsm::CfLsmConfig;
use ceredb::{
    BinaryAppendBatch, BinaryIndexFetch, BinaryRow, ClientEntrypoint, DocumentId, FtsIndex, KV2,
    MultiClientServer, QueryResult, RaftSqlConfig, RaftSqlDatabase, ReadConsistency, ServerConfig,
    ServerMetricsSnapshot, SqlDatabase, SqlValue, TcpTransport, TokioSpawner,
};
use hegel::generators as gs;
use hegel::{HealthCheck, Settings, TestCase};
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub const OUTBOX_DDL: &str = "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL)";
pub const OUTBOX_PARTITIONED_DDL: &str = "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL) PARTITION BY RANGE (id)";
pub const OUTBOX_INDEX_DDL: &str = "CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)";
pub const OUTBOX_SELECT_SQL: &str =
    "SELECT id, shard_key, txid, payload FROM outbox ORDER BY id ASC";

pub fn prop_settings(cases: u64) -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(cases),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxRow {
    pub id: i64,
    pub shard_key: i32,
    pub txid: i64,
    pub payload: String,
}

impl OutboxRow {
    pub fn new(id: i64, shard_key: i32, txid: i64, payload: impl Into<String>) -> Self {
        Self {
            id,
            shard_key,
            txid,
            payload: payload.into(),
        }
    }

    pub fn to_binary_row(&self) -> BinaryRow {
        BinaryRow {
            values: self.to_sql_row(),
        }
    }

    pub fn to_sql_row(&self) -> Vec<SqlValue> {
        vec![
            SqlValue::BigInt(self.id),
            SqlValue::Int(self.shard_key),
            SqlValue::BigInt(self.txid),
            SqlValue::Text(self.payload.clone()),
        ]
    }

    pub fn to_poll_sql_row(&self) -> Vec<SqlValue> {
        vec![
            SqlValue::BigInt(self.id),
            SqlValue::BigInt(self.txid),
            SqlValue::Int(self.shard_key),
            SqlValue::Text(self.payload.clone()),
        ]
    }
}

pub fn outbox_batch(rows: &[OutboxRow]) -> BinaryAppendBatch {
    BinaryAppendBatch {
        table: "outbox".to_string(),
        rows: rows.iter().map(OutboxRow::to_binary_row).collect(),
    }
}

pub fn outbox_fetch(
    shard_key: i32,
    after_cursor: Vec<SqlValue>,
    limit: usize,
) -> BinaryIndexFetch {
    BinaryIndexFetch {
        table: "outbox".to_string(),
        index_name: "idx_outbox_poll".to_string(),
        prefix_values: vec![SqlValue::Int(shard_key)],
        after_cursor,
        limit,
    }
}

pub fn outbox_query_result(rows: &[OutboxRow]) -> QueryResult {
    QueryResult::Rows {
        columns: vec![
            "id".to_string(),
            "shard_key".to_string(),
            "txid".to_string(),
            "payload".to_string(),
        ],
        rows: rows.iter().map(OutboxRow::to_sql_row).collect(),
    }
}

pub fn sql_rows_to_map(res: &QueryResult) -> BTreeMap<i64, Vec<SqlValue>> {
    match res {
        QueryResult::Rows { columns, rows } => {
            assert_eq!(
                columns,
                &vec![
                    "id".to_string(),
                    "shard_key".to_string(),
                    "txid".to_string(),
                    "payload".to_string(),
                ]
            );
            let mut map = BTreeMap::new();
            for row in rows {
                let id = match row.first() {
                    Some(SqlValue::BigInt(v)) => *v,
                    other => panic!("expected BigInt id column, got {other:?}"),
                };
                assert!(
                    map.insert(id, row.clone()).is_none(),
                    "duplicate primary key {id} in SQL scan"
                );
            }
            map
        }
        other => panic!("expected QueryResult::Rows, got {other:?}"),
    }
}

pub fn assert_binary_matches_sql(
    sql_map: &BTreeMap<i64, Vec<SqlValue>>,
    shard_rows: &[(i32, Vec<BinaryRow>)],
) {
    let mut from_index = BTreeMap::new();
    for (shard_key, rows) in shard_rows {
        let mut prev_order: Option<(i64, i64)> = None;
        for row in rows {
            assert_eq!(row.values.len(), 4);
            let id = match &row.values[0] {
                SqlValue::BigInt(v) => *v,
                other => panic!("expected BigInt id in binary row, got {other:?}"),
            };
            let sk = match &row.values[1] {
                SqlValue::Int(v) => *v,
                other => panic!("expected Int shard_key in binary row, got {other:?}"),
            };
            let txid = match &row.values[2] {
                SqlValue::BigInt(v) => *v,
                other => panic!("expected BigInt txid in binary row, got {other:?}"),
            };
            assert_eq!(sk, *shard_key);
            if let Some(prev) = prev_order {
                assert!(
                    (txid, id) > prev,
                    "secondary index order violated: {:?} <= {:?}",
                    (txid, id),
                    prev
                );
            }
            prev_order = Some((txid, id));
            assert!(
                from_index.insert(id, row.values.clone()).is_none(),
                "duplicate primary key {id} in binary index fetch"
            );
        }
    }
    assert_eq!(&from_index, sql_map);
}

pub fn tight_lsm_config() -> CfLsmConfig {
    tight_lsm_config_scaled(1)
}

pub fn tight_lsm_config_scaled(scale: u64) -> CfLsmConfig {
    CfLsmConfig {
        memtable_size_threshold: (64 * scale) as usize,
        max_level0_files: 2,
        target_sstable_bytes: 128 * scale,
        level_base_bytes: 256 * scale,
        level_size_multiplier: 2,
        wal_segment_size: 256 * scale,
        max_retained_wal_segments: 2,
        bloom_false_positive_rate: 0.01,
        ..CfLsmConfig::default()
    }
}

pub fn free_addr() -> SocketAddr {
    static NEXT_TEST_PORT: AtomicU16 = AtomicU16::new(22000);
    loop {
        let port = NEXT_TEST_PORT.fetch_add(1, Ordering::Relaxed);
        if port >= 29000 {
            NEXT_TEST_PORT.store(22000, Ordering::Relaxed);
        }
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        if TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
}

pub async fn wait_for_leader_all(nodes: &[RaftSqlDatabase]) -> u64 {
    for node in nodes {
        node.wait_for_leader(Duration::from_secs(5))
            .await
            .expect("wait leader");
    }
    nodes[0].current_leader().await.expect("leader id")
}

pub fn leader_and_follower_idx(nodes: &[RaftSqlDatabase], leader_id: u64) -> (usize, usize) {
    let leader_idx = nodes
        .iter()
        .position(|n| n.node_id() == leader_id)
        .expect("leader node");
    let follower_idx = nodes
        .iter()
        .position(|n| n.node_id() != leader_id)
        .expect("follower node");
    (leader_idx, follower_idx)
}

pub async fn open_raft_cluster<F>(
    count: u64,
    make_cfg: F,
) -> (Vec<TempDir>, Vec<RaftSqlDatabase>, BTreeMap<u64, String>)
where
    F: Fn(u64) -> RaftSqlConfig,
{
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();
    for node_id in 1u64..=count {
        let dir = TempDir::new().expect("node tempdir");
        let node = RaftSqlDatabase::open(dir.path(), make_cfg(node_id))
            .await
            .expect("open raft node");
        members.insert(node_id, node.http_addr().to_string());
        dirs.push(dir);
        nodes.push(node);
    }
    nodes[0]
        .initialize_cluster(members.clone())
        .await
        .expect("init cluster");
    let _ = wait_for_leader_all(&nodes).await;
    (dirs, nodes, members)
}

pub async fn reopen_raft_cluster<F>(dirs: &[TempDir], make_cfg: F) -> Vec<RaftSqlDatabase>
where
    F: Fn(usize) -> RaftSqlConfig,
{
    let mut reopened = Vec::new();
    for (idx, dir) in dirs.iter().enumerate() {
        let node = RaftSqlDatabase::open(dir.path(), make_cfg(idx))
            .await
            .expect("reopen raft node");
        reopened.push(node);
    }
    let _ = wait_for_leader_all(&reopened).await;
    reopened
}

pub async fn wait_for_applied_at_least(node: &RaftSqlDatabase, min_index: u64) {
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

pub async fn shutdown_raft_nodes(nodes: Vec<RaftSqlDatabase>) {
    for node in nodes {
        node.shutdown().await.expect("shutdown raft node");
    }
}

pub fn exec_sql_all(db: &SqlDatabase, stmts: &[&str]) {
    for sql in stmts {
        db.execute(sql).expect("execute sql");
    }
}

pub async fn exec_raft_all(node: &RaftSqlDatabase, stmts: &[&str]) {
    for sql in stmts {
        node.execute_async(sql).await.expect("execute raft sql");
    }
}

pub async fn setup_raft_outbox(leader: &RaftSqlDatabase, partitioned: bool) {
    if partitioned {
        exec_raft_all(
            leader,
            &[
                OUTBOX_PARTITIONED_DDL,
                "CREATE TABLE outbox_p0 PARTITION OF outbox FOR VALUES FROM (0) TO (1000)",
                "CREATE TABLE outbox_p1 PARTITION OF outbox FOR VALUES FROM (1000) TO (2000)",
                OUTBOX_INDEX_DDL,
            ],
        )
        .await;
    } else {
        exec_raft_all(leader, &[OUTBOX_DDL, OUTBOX_INDEX_DDL]).await;
    }
}

pub fn setup_sql_outbox_partitioned(db: &SqlDatabase) {
    exec_sql_all(
        db,
        &[
            OUTBOX_PARTITIONED_DDL,
            "CREATE TABLE outbox_p0 PARTITION OF outbox FOR VALUES FROM (0) TO (1000)",
            "CREATE TABLE outbox_p1 PARTITION OF outbox FOR VALUES FROM (1000) TO (2000)",
            OUTBOX_INDEX_DDL,
        ],
    );
}

pub fn files_under(directory: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![directory.to_path_buf()];
    while let Some(current) = pending.pop() {
        let Ok(entries) = fs::read_dir(&current) else {
            continue;
        };
        for entry in entries {
            let entry = entry.unwrap();
            let file_type = entry.file_type().unwrap();
            if file_type.is_dir() {
                pending.push(entry.path());
            } else if file_type.is_file() {
                files.push(entry.path());
            }
        }
    }
    files.sort();
    files
}

pub fn find_first_file_with_ext(dir: &Path, ext: &str) -> Option<PathBuf> {
    files_under(dir)
        .into_iter()
        .find(|path| path.extension().and_then(|e| e.to_str()) == Some(ext))
}

pub fn list_files_with_ext(dir: &Path, ext: &str) -> Vec<PathBuf> {
    if !dir.exists() {
        return Vec::new();
    }
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .expect("read dir")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().and_then(|e| e.to_str()) == Some(ext))
        .collect();
    paths.sort();
    paths
}

pub fn count_files_with_ext(dir: &Path, ext: &str) -> usize {
    list_files_with_ext(dir, ext).len()
}

pub async fn start_tcp_server<E: ClientEntrypoint>(
    entrypoint: Arc<E>,
) -> (
    SocketAddr,
    CancellationToken,
    JoinHandle<Result<ServerMetricsSnapshot, DBError>>,
    Arc<MultiClientServer<E, TokioSpawner>>,
) {
    let transport = TcpTransport::bind("127.0.0.1:0", 1024 * 1024)
        .await
        .expect("bind tcp");
    let addr = transport.local_addr().expect("local addr");
    let server = Arc::new(
        MultiClientServer::new(
            ServerConfig::enabled(addr.to_string()),
            entrypoint,
            Arc::new(TokioSpawner),
        )
        .expect("create server"),
    );
    let shutdown = CancellationToken::new();
    let server_ref = Arc::clone(&server);
    let cancel = shutdown.clone();
    let task = tokio::spawn(async move { server_ref.serve(transport, cancel).await });
    (addr, shutdown, task, server)
}

pub fn draw_byte_range(
    tc: &TestCase,
    first: Vec<u8>,
    second: Vec<u8>,
) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let (low, high) = if first <= second {
        (first, second)
    } else {
        (second, first)
    };
    if low < high {
        let start = match tc.draw(gs::integers::<u8>().max_value(2)) {
            0 => Bound::Unbounded,
            1 => Bound::Included(low),
            _ => Bound::Excluded(low),
        };
        let end = match tc.draw(gs::integers::<u8>().max_value(2)) {
            0 => Bound::Unbounded,
            1 => Bound::Included(high),
            _ => Bound::Excluded(high),
        };
        (start, end)
    } else {
        match tc.draw(gs::integers::<u8>().max_value(3)) {
            0 => (Bound::Unbounded, Bound::Unbounded),
            1 => (Bound::Included(low), Bound::Unbounded),
            2 => (Bound::Unbounded, Bound::Included(high)),
            _ => (Bound::Included(low), Bound::Included(high)),
        }
    }
}

pub fn draw_wal_fault(tc: &TestCase, bytes: &[u8], truncate_fault: bool) -> Vec<u8> {
    if truncate_fault {
        let cut = tc.draw(gs::integers::<usize>().max_value(bytes.len()));
        bytes[..cut].to_vec()
    } else {
        let pos = tc.draw(gs::integers::<usize>().max_value(bytes.len() - 1));
        let mask = tc.draw(gs::integers::<u8>().min_value(1).max_value(u8::MAX));
        let mut flipped = bytes.to_vec();
        flipped[pos] ^= mask;
        flipped
    }
}

pub fn eval_3vl_and(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

pub fn eval_3vl_or(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

pub async fn open_temp_kv2() -> (KV2, TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let engine = KV2::open_with_defaults(directory.path()).await.unwrap();
    (engine, directory)
}

pub async fn open_temp_fts() -> (FtsIndex<KV2>, TempDir) {
    let (engine, directory) = open_temp_kv2().await;
    (FtsIndex::open(engine).await.unwrap(), directory)
}

pub fn doc_id(value: &str) -> DocumentId {
    DocumentId::new(value).unwrap()
}

pub async fn assert_kv_get<E: AsyncKVEngine>(engine: &E, key: &[u8], expected: Option<&[u8]>) {
    let actual = engine.get(key).await.unwrap();
    assert_eq!(actual.as_deref().map(Vec::as_slice), expected);
}

pub async fn fetch_all_binary_pages_raft(
    node: &RaftSqlDatabase,
    shard_key: i32,
    page_size: usize,
) -> Vec<BinaryRow> {
    let mut paged = Vec::new();
    let mut cursor = Vec::new();
    loop {
        let page = node
            .fetch_binary_indexed_async(
                outbox_fetch(shard_key, cursor.clone(), page_size),
                ReadConsistency::Linearizable,
            )
            .await
            .expect("fetch page");
        if page.is_empty() {
            break;
        }
        let last = page.last().expect("non-empty page");
        cursor = vec![last.values[2].clone(), last.values[0].clone()];
        let len = page.len();
        paged.extend(page);
        if len < page_size {
            break;
        }
    }
    paged
}
