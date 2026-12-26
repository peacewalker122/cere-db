use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::{Arc, Mutex};

use ceredb::error::DBError;
use ceredb::storage::cf_lsm::{BackgroundMaintenanceConfig, CfLsmConfig, WalPreallocateConfig};
use ceredb::storage::config::StorageConfig;
use ceredb::server::StepOutcome;
use ceredb::{
    ClientResponse, CommitDelayConfig, DeterministicSpawner, ExperimentalEngine, FtsIndex,
    GroupCommitConfig, InProcessTransport, KvBackend, KvEntrypoint, MultiClientServer,
    QueryResult, ResponseStatus, ServerConfig, ServerMetricsSnapshot, SqlConfig, SqlDatabase,
    SqlEntrypoint, SqlStorageBackend, SqlValue, TaskSpawner, TcpClient, TcpTransport, TokioSpawner,
};
use hegel::generators as gs;
use hegel::{HealthCheck, Settings, TestCase};
use tokio_util::sync::CancellationToken;

const BACKENDS: [SqlStorageBackend; 2] = [
    SqlStorageBackend::ColumnFamilyLsm,
    SqlStorageBackend::PagedBTree,
];

fn prop_settings(cases: u64) -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(cases),
    }
}

fn tight_lsm_config() -> CfLsmConfig {
    CfLsmConfig {
        memtable_size_threshold: 256,
        max_level0_files: 2,
        target_sstable_bytes: 512,
        level_base_bytes: 1024,
        level_size_multiplier: 2,
        wal_segment_size: 1024,
        max_retained_wal_segments: 2,
        bloom_false_positive_rate: 0.01,
        ..CfLsmConfig::default()
    }
}

fn sql_config_for(backend: SqlStorageBackend, group_commit: bool) -> SqlConfig {
    let base = match backend {
        SqlStorageBackend::ColumnFamilyLsm => SqlConfig::column_family_lsm_with(tight_lsm_config()),
        SqlStorageBackend::PagedBTree => SqlConfig::paged_btree(),
    };
    if group_commit {
        base.with_group_commit(GroupCommitConfig::enabled())
    } else {
        base
    }
}

fn parse_tsv_rows(payload: &str) -> Vec<(i32, i32)> {
    payload
        .lines()
        .skip(1)
        .filter(|line| !line.is_empty())
        .map(|line| {
            let mut parts = line.split('\t');
            let id = parts.next().unwrap().parse::<i32>().unwrap();
            let val = parts.next().unwrap().parse::<i32>().unwrap();
            (id, val)
        })
        .collect()
}

fn select_all_rows(db: &SqlDatabase) -> Vec<(i32, i32)> {
    match db.execute("SELECT id, v FROM t ORDER BY id ASC").unwrap() {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|row| match (row.first(), row.get(1)) {
                (Some(SqlValue::Int(id)), Some(SqlValue::Int(v))) => (*id, *v),
                other => panic!("unexpected row shape: {other:?}"),
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn run_server_task<E>(
    server: MultiClientServer<E, DeterministicSpawner>,
    transport: InProcessTransport,
    spawner: &Arc<DeterministicSpawner>,
) -> Arc<Mutex<Option<Result<ServerMetricsSnapshot, DBError>>>>
where
    E: ceredb::ClientEntrypoint,
{
    let result_slot = Arc::new(Mutex::new(None));
    let slot_clone = Arc::clone(&result_slot);
    spawner.spawn(Box::pin(async move {
        let res = server.serve(transport, CancellationToken::new()).await;
        if let Ok(mut guard) = slot_clone.lock() {
            *guard = Some(res);
        }
    }));
    result_slot
}

fn drive_to_idle(spawner: &Arc<DeterministicSpawner>, schedule: &[usize]) {
    spawner.run_schedule(schedule);
    spawner.run_round_robin(2000);
    assert_eq!(spawner.pending_count(), 0, "deterministic tasks did not drain");
}

async fn drive_to_idle_async(spawner: &Arc<DeterministicSpawner>, schedule: &[usize]) {
    for &idx in schedule {
        if spawner.pending_count() == 0 {
            break;
        }
        spawner.step_one(idx);
        tokio::task::yield_now().await;
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut idle_polls = 0usize;
    while spawner.pending_count() > 0 && std::time::Instant::now() < deadline {
        match spawner.step_one(0) {
            StepOutcome::Ready => idle_polls = 0,
            StepOutcome::Pending => idle_polls += 1,
            StepOutcome::Empty => break,
        }
        tokio::task::yield_now().await;
        if idle_polls >= spawner.pending_count().max(1) * 4 {
            idle_polls = 0;
            tokio::time::sleep(std::time::Duration::from_micros(200)).await;
        }
    }
    assert_eq!(
        spawner.pending_count(),
        0,
        "deterministic tasks did not drain (spawned={}, completed={})",
        spawner.spawned_count(),
        spawner.completed_count()
    );
}

#[test]
fn server_config_default_fails_closed_without_spawning_or_binding() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(SqlDatabase::open(dir.path(), SqlConfig::column_family_lsm()).unwrap());
    let spawner = DeterministicSpawner::new();
    let entrypoint = Arc::new(SqlEntrypoint::new(db));
    let res = MultiClientServer::new(ServerConfig::default(), entrypoint, Arc::clone(&spawner));
    assert!(matches!(res, Err(DBError::StorageError(_))));
    assert_eq!(spawner.spawned_count(), 0);
}

#[test]
fn group_commit_default_disabled_uses_direct_commit_path() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = SqlConfig::column_family_lsm();
    assert!(!cfg.group_commit.enabled);
    let db = SqlDatabase::open(dir.path(), cfg).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    db.execute("INSERT INTO t VALUES (2, 20)").unwrap();
    assert_eq!(db.commit_metrics().committed_batches, 0);
    assert_eq!(db.commit_metrics().committed_writes, 0);
    assert_eq!(select_all_rows(&db), vec![(1, 10), (2, 20)]);
}

#[test]
fn deterministic_spawner_group_commit_coalesces_concurrent_writes_and_isolates_errors() {
    let dir = tempfile::tempdir().unwrap();
    let spawner = DeterministicSpawner::new();
    let db = Arc::new(
        SqlDatabase::open_with_spawner(
            dir.path(),
            sql_config_for(SqlStorageBackend::ColumnFamilyLsm, true),
            Arc::clone(&spawner) as Arc<dyn TaskSpawner>,
        )
        .unwrap(),
    );
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    let before_metrics = db.commit_metrics();

    let (transport, connector) = InProcessTransport::new(8);
    let server = MultiClientServer::new(
        ServerConfig::enabled("in-process"),
        Arc::new(SqlEntrypoint::new(Arc::clone(&db))),
        Arc::clone(&spawner),
    )
    .unwrap();
    let server_out = run_server_task(server, transport, &spawner);

    let statements = [
        "INSERT INTO t VALUES (1, 10)",
        "INSERT INTO t VALUES (2, 20)",
        "INSERT INTO t VALUES (3, 30)",
        "INSERT INTO t VALUES (1, 999)",
    ];
    let mut clients = Vec::new();
    for sql in statements {
        let mut client = connector.connect().unwrap();
        client.send_nonblocking(sql).unwrap();
        client.send_nonblocking("EXIT").unwrap();
        clients.push(client);
    }
    drop(connector);

    drive_to_idle(&spawner, &[]);

    let mut responses = Vec::new();
    for client in &mut clients {
        let first = client.try_recv_response().unwrap().unwrap();
        let bye = client.try_recv_response().unwrap().unwrap();
        assert_eq!(bye.status, ResponseStatus::Bye);
        responses.push(first);
    }
    assert_eq!(responses[0].status, ResponseStatus::Ok);
    assert_eq!(responses[1].status, ResponseStatus::Ok);
    assert_eq!(responses[2].status, ResponseStatus::Ok);
    assert_eq!(responses[3].status, ResponseStatus::Err);

    let after_metrics = db.commit_metrics();
    assert_eq!(after_metrics.committed_batches - before_metrics.committed_batches, 1);
    assert_eq!(after_metrics.committed_writes - before_metrics.committed_writes, 3);
    assert_eq!(after_metrics.max_batch_size, 3);

    let server_metrics = server_out.lock().unwrap().take().unwrap().unwrap();
    assert_eq!(server_metrics.accepted_clients, 4);
    assert_eq!(server_metrics.active_clients, 0);
    assert_eq!(server_metrics.peak_active_clients, 4);
    assert_eq!(server_metrics.total_requests, 8);

    assert_eq!(select_all_rows(&db), vec![(1, 10), (2, 20), (3, 30)]);
    db.verify_storage().unwrap();
    drop(db);

    let reopened =
        SqlDatabase::open(dir.path(), sql_config_for(SqlStorageBackend::ColumnFamilyLsm, true))
            .unwrap();
    assert_eq!(select_all_rows(&reopened), vec![(1, 10), (2, 20), (3, 30)]);
    reopened.verify_storage().unwrap();
}

#[test]
fn group_commit_batch_survives_torn_tail_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let spawner = DeterministicSpawner::new();
    let db = Arc::new(
        SqlDatabase::open_with_spawner(
            dir.path(),
            sql_config_for(SqlStorageBackend::ColumnFamilyLsm, true),
            Arc::clone(&spawner) as Arc<dyn TaskSpawner>,
        )
        .unwrap(),
    );
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    let (transport, connector) = InProcessTransport::new(8);
    let server = MultiClientServer::new(
        ServerConfig::enabled("in-process"),
        Arc::new(SqlEntrypoint::new(Arc::clone(&db))),
        Arc::clone(&spawner),
    )
    .unwrap();
    let _server_out = run_server_task(server, transport, &spawner);

    let mut clients = Vec::new();
    for id in 1..=3 {
        let mut client = connector.connect().unwrap();
        client
            .send_nonblocking(format!("INSERT INTO t VALUES ({id}, {})", id * 100))
            .unwrap();
        client.send_nonblocking("EXIT").unwrap();
        clients.push(client);
    }
    drop(connector);
    drive_to_idle(&spawner, &[]);
    for client in &mut clients {
        assert_eq!(client.try_recv_response().unwrap().unwrap().status, ResponseStatus::Ok);
        assert_eq!(client.try_recv_response().unwrap().unwrap().status, ResponseStatus::Bye);
    }
    drop(db);

    let wal_dir = dir.path().join("wal");
    let mut segments: Vec<_> = fs::read_dir(&wal_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    segments.sort();
    let latest_wal = segments.last().unwrap();
    let mut file = OpenOptions::new().append(true).open(latest_wal).unwrap();
    file.write_all(b"CFWL\x01\x00\x00\x00\x08torn").unwrap();
    file.sync_all().unwrap();

    let reopened =
        SqlDatabase::open(dir.path(), sql_config_for(SqlStorageBackend::ColumnFamilyLsm, true))
            .unwrap();
    assert_eq!(select_all_rows(&reopened), vec![(1, 100), (2, 200), (3, 300)]);
    reopened.verify_storage().unwrap();
}

#[derive(Debug, Clone)]
enum ClientSqlOp {
    Insert { id: i32, val: i32 },
    Update { id: i32, val: i32 },
    Delete { id: i32 },
    SelectAll,
}

impl ClientSqlOp {
    fn to_sql(&self) -> String {
        match self {
            ClientSqlOp::Insert { id, val } => format!("INSERT INTO t VALUES ({id}, {val})"),
            ClientSqlOp::Update { id, val } => format!("UPDATE t SET v = {val} WHERE id = {id}"),
            ClientSqlOp::Delete { id } => format!("DELETE FROM t WHERE id = {id}"),
            ClientSqlOp::SelectAll => "SELECT id, v FROM t ORDER BY id ASC".to_string(),
        }
    }
}

#[hegel::test(prop_settings(20))]
fn deterministic_multi_client_sql_group_commit_is_serializable(tc: TestCase) {
    let backend = tc.draw(gs::sampled_from(&BACKENDS));
    let client_count = tc.draw(gs::integers::<usize>().min_value(2).max_value(4));
    let max_clients = tc.draw(gs::integers::<usize>().min_value(1).max_value(client_count));
    let schedule: Vec<usize> = tc.draw(
        gs::vecs(gs::integers::<usize>().max_value(8))
            .min_size(0)
            .max_size(40),
    );

    let mut client_ops: Vec<Vec<ClientSqlOp>> = Vec::with_capacity(client_count);
    let mut insert_only_ids: BTreeSet<i32> = (1..=6).collect();
    let mut allowed_values: BTreeMap<i32, BTreeSet<i32>> = BTreeMap::new();
    for _ in 0..client_count {
        let op_count = tc.draw(gs::integers::<usize>().min_value(1).max_value(2));
        let mut ops = Vec::with_capacity(op_count);
        for _ in 0..op_count {
            let id = tc.draw(gs::integers::<i32>().min_value(1).max_value(6));
            let val = tc.draw(gs::integers::<i32>().min_value(-20).max_value(20));
            let op = match tc.draw(gs::integers::<u8>().max_value(3)) {
                0 => {
                    allowed_values.entry(id).or_default().insert(val);
                    ClientSqlOp::Insert { id, val }
                }
                1 => {
                    insert_only_ids.remove(&id);
                    allowed_values.entry(id).or_default().insert(val);
                    ClientSqlOp::Update { id, val }
                }
                2 => {
                    insert_only_ids.remove(&id);
                    ClientSqlOp::Delete { id }
                }
                _ => ClientSqlOp::SelectAll,
            };
            ops.push(op);
        }
        client_ops.push(ops);
    }

    let dir = tempfile::tempdir().unwrap();
    let spawner = DeterministicSpawner::new();
    let db = Arc::new(
        SqlDatabase::open_with_spawner(
            dir.path(),
            sql_config_for(backend, true),
            Arc::clone(&spawner) as Arc<dyn TaskSpawner>,
        )
            .unwrap(),
    );
    db.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL) PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute("CREATE TABLE t_low PARTITION OF t FOR VALUES FROM (0) TO (4)")
        .unwrap();
    db.execute("CREATE TABLE t_high PARTITION OF t FOR VALUES FROM (4) TO (10)")
        .unwrap();

    let (transport, connector) = InProcessTransport::new(8);
    let server = MultiClientServer::new(
        ServerConfig {
            enabled: true,
            listen_addr: "in-process".to_string(),
            max_clients,
            max_line_bytes: 1024 * 1024,
        },
        Arc::new(SqlEntrypoint::new(Arc::clone(&db))),
        Arc::clone(&spawner),
    )
    .unwrap();
    let server_out = run_server_task(server, transport, &spawner);

    let mut clients = Vec::new();
    for ops in &client_ops {
        let mut client = connector.connect().unwrap();
        for op in ops {
            client.send_nonblocking(op.to_sql()).unwrap();
        }
        client.send_nonblocking("EXIT").unwrap();
        clients.push(client);
    }
    drop(connector);
    drive_to_idle(&spawner, &schedule);

    let mut insert_ok_counts: BTreeMap<i32, usize> = BTreeMap::new();
    let mut insert_err_counts: BTreeMap<i32, usize> = BTreeMap::new();
    let mut total_sent = 0u64;
    for (client, ops) in clients.iter_mut().zip(&client_ops) {
        for op in ops {
            let resp: ClientResponse = client.try_recv_response().unwrap().unwrap();
            total_sent += 1;
            match op {
                ClientSqlOp::Insert { id, .. } => match resp.status {
                    ResponseStatus::Ok => {
                        *insert_ok_counts.entry(*id).or_default() += 1;
                    }
                    ResponseStatus::Err => {
                        *insert_err_counts.entry(*id).or_default() += 1;
                    }
                    ResponseStatus::Bye => panic!("unexpected bye on insert"),
                },
                ClientSqlOp::SelectAll => {
                    assert_eq!(resp.status, ResponseStatus::Ok);
                    for (id, val) in parse_tsv_rows(&resp.payload) {
                        assert!(allowed_values.get(&id).is_some_and(|set| set.contains(&val)));
                    }
                }
                ClientSqlOp::Update { .. } | ClientSqlOp::Delete { .. } => {
                    assert_eq!(resp.status, ResponseStatus::Ok);
                }
            }
        }
        let bye = client.try_recv_response().unwrap().unwrap();
        assert_eq!(bye.status, ResponseStatus::Bye);
        total_sent += 1;
    }

    for id in insert_only_ids {
        let oks = insert_ok_counts.get(&id).copied().unwrap_or(0);
        let errs = insert_err_counts.get(&id).copied().unwrap_or(0);
        if oks + errs > 0 {
            assert_eq!(oks, 1);
            assert_eq!(errs, oks + errs - 1);
        }
    }

    let metrics = server_out.lock().unwrap().take().unwrap().unwrap();
    assert_eq!(metrics.accepted_clients, client_count as u64);
    assert_eq!(metrics.active_clients, 0);
    assert!(metrics.peak_active_clients <= max_clients);
    assert_eq!(metrics.total_requests, total_sent);

    let final_rows = select_all_rows(&db);
    for (id, val) in &final_rows {
        assert!(allowed_values.get(id).is_some_and(|set| set.contains(val)));
    }
    db.verify_storage().unwrap();
    drop(db);

    let reopened = SqlDatabase::open(dir.path(), sql_config_for(backend, true)).unwrap();
    assert_eq!(select_all_rows(&reopened), final_rows);
    reopened.verify_storage().unwrap();
}

#[tokio::test]
#[hegel::test(prop_settings(15))]
async fn deterministic_multi_client_kv_fts_respects_cap_and_persists(tc: TestCase) {
    let client_count = tc.draw(gs::integers::<usize>().min_value(3).max_value(4));
    let schedule: Vec<usize> = tc.draw(
        gs::vecs(gs::integers::<usize>().max_value(6))
            .min_size(0)
            .max_size(32),
    );
    let mut kv_plans: Vec<(String, String, String)> = Vec::with_capacity(client_count);
    for idx in 0..client_count {
        let val = tc.draw(gs::integers::<u16>().max_value(999)).to_string();
        let word = match tc.draw(gs::integers::<u8>().max_value(2)) {
            0 => "alpha",
            1 => "beta",
            _ => "gamma",
        };
        kv_plans.push((format!("k{idx}"), val, format!("doc{idx} {word}")));
    }

    let dir = tempfile::tempdir().unwrap();
    let engine = ExperimentalEngine::open_with_config(dir.path(), StorageConfig::default())
        .await
        .unwrap();
    let index = FtsIndex::open(engine).await.unwrap();
    let entrypoint = Arc::new(KvEntrypoint::new(KvBackend::Experimental(index)));
    let spawner = DeterministicSpawner::new();
    let (transport, connector) = InProcessTransport::new(8);
    let server = MultiClientServer::new(
        ServerConfig {
            enabled: true,
            listen_addr: "in-process".to_string(),
            max_clients: 2,
            max_line_bytes: 1024 * 1024,
        },
        Arc::clone(&entrypoint),
        Arc::clone(&spawner),
    )
    .unwrap();
    let server_out = run_server_task(server, transport, &spawner);

    let mut clients = Vec::new();
    for (idx, (key, val, text)) in kv_plans.iter().enumerate() {
        let mut client = connector.connect().unwrap();
        client.send_nonblocking(format!("SET {key} {val}")).unwrap();
        client
            .send_nonblocking(format!("DOC PUT d{idx} \"{text}\""))
            .unwrap();
        client.send_nonblocking("FTS AND alpha").unwrap();
        client.send_nonblocking("EXIT").unwrap();
        clients.push(client);
    }
    drop(connector);
    drive_to_idle_async(&spawner, &schedule).await;

    for client in &mut clients {
        assert_eq!(client.try_recv_response().unwrap().unwrap().status, ResponseStatus::Ok);
        assert_eq!(client.try_recv_response().unwrap().unwrap().status, ResponseStatus::Ok);
        assert_eq!(client.try_recv_response().unwrap().unwrap().status, ResponseStatus::Ok);
        assert_eq!(client.try_recv_response().unwrap().unwrap().status, ResponseStatus::Bye);
    }
    let metrics = server_out.lock().unwrap().take().unwrap().unwrap();
    assert_eq!(metrics.accepted_clients, client_count as u64);
    assert_eq!(metrics.active_clients, 0);
    assert!(metrics.peak_active_clients <= 2);

    if let Some(KvBackend::Experimental(index)) = entrypoint.take_backend().await {
        let mut engine = index.into_inner();
        engine.shutdown().await.unwrap();
    }

    let reopened_engine = ExperimentalEngine::open_with_config(dir.path(), StorageConfig::default())
        .await
        .unwrap();
    let reopened = FtsIndex::open(reopened_engine).await.unwrap();
    for (idx, (key, val, text)) in kv_plans.iter().enumerate() {
        let got = reopened.get_document(&ceredb::DocumentId::new(format!("d{idx}")).unwrap()).await.unwrap();
        assert_eq!(got, Some(text.as_bytes().to_vec()));
        let kv_val = ceredb::api::api::AsyncKVEngine::get(&reopened, key.as_bytes())
            .await
            .unwrap();
        assert_eq!(kv_val.as_deref().map(Vec::as_slice), Some(val.as_bytes()));
    }
    let mut engine = reopened.into_inner();
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn tcp_multi_client_server_serves_sql_and_kv_concurrently() {
    let sql_dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        SqlDatabase::open(
            sql_dir.path(),
            sql_config_for(SqlStorageBackend::ColumnFamilyLsm, true),
        )
        .unwrap(),
    );
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    let sql_transport = TcpTransport::bind("127.0.0.1:0", 1024 * 1024).await.unwrap();
    let sql_addr = sql_transport.local_addr().unwrap();
    let sql_server = Arc::new(
        MultiClientServer::new(
            ServerConfig::enabled(sql_addr.to_string()),
            Arc::new(SqlEntrypoint::new(Arc::clone(&db))),
            Arc::new(TokioSpawner),
        )
        .unwrap(),
    );
    let sql_shutdown = CancellationToken::new();
    let sql_task = {
        let server = Arc::clone(&sql_server);
        let cancel = sql_shutdown.clone();
        tokio::spawn(async move { server.serve(sql_transport, cancel).await })
    };

    let mut handles = Vec::new();
    for idx in 0..8i32 {
        handles.push(tokio::spawn(async move {
            let mut client = TcpClient::connect(sql_addr, 1024 * 1024).await.unwrap();
            let resp = client
                .send(&format!("INSERT INTO t VALUES ({idx}, {})", idx * 10))
                .await
                .unwrap();
            assert_eq!(resp.status, ResponseStatus::Ok);
            let dup = client
                .send(&format!("INSERT INTO t VALUES ({idx}, 999)"))
                .await
                .unwrap();
            assert_eq!(dup.status, ResponseStatus::Err);
            let bye = client.send("EXIT").await.unwrap();
            assert_eq!(bye.status, ResponseStatus::Bye);
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let mut reader = TcpClient::connect(sql_addr, 1024 * 1024).await.unwrap();
    let select = reader
        .send("SELECT id, v FROM t ORDER BY id ASC")
        .await
        .unwrap();
    assert_eq!(select.status, ResponseStatus::Ok);
    assert_eq!(
        parse_tsv_rows(&select.payload),
        (0..8i32).map(|i| (i, i * 10)).collect::<Vec<_>>()
    );
    assert_eq!(reader.send("EXIT").await.unwrap().status, ResponseStatus::Bye);

    sql_shutdown.cancel();
    let sql_metrics = sql_task.await.unwrap().unwrap();
    assert_eq!(sql_metrics.accepted_clients, 9);
    assert_eq!(sql_metrics.active_clients, 0);
    db.verify_storage().unwrap();

    let kv_dir = tempfile::tempdir().unwrap();
    let kv_engine = ExperimentalEngine::open_with_config(kv_dir.path(), StorageConfig::default())
        .await
        .unwrap();
    let kv_index = FtsIndex::open(kv_engine).await.unwrap();
    let kv_entrypoint = Arc::new(KvEntrypoint::new(KvBackend::Experimental(kv_index)));
    let kv_transport = TcpTransport::bind("127.0.0.1:0", 1024 * 1024).await.unwrap();
    let kv_addr = kv_transport.local_addr().unwrap();
    let kv_server = Arc::new(
        MultiClientServer::new(
            ServerConfig::enabled(kv_addr.to_string()),
            Arc::clone(&kv_entrypoint),
            Arc::new(TokioSpawner),
        )
        .unwrap(),
    );
    let kv_shutdown = CancellationToken::new();
    let kv_task = {
        let server = Arc::clone(&kv_server);
        let cancel = kv_shutdown.clone();
        tokio::spawn(async move { server.serve(kv_transport, cancel).await })
    };

    let mut kv_client = TcpClient::connect(kv_addr, 1024 * 1024).await.unwrap();
    assert_eq!(kv_client.send("SET greeting hello").await.unwrap().status, ResponseStatus::Ok);
    assert_eq!(kv_client.send("GET greeting").await.unwrap().payload, "hello");
    assert_eq!(
        kv_client.send("DOC PUT d1 \"rust kv server\"").await.unwrap().status,
        ResponseStatus::Ok
    );
    let hits = kv_client.send("FTS AND rust").await.unwrap();
    assert_eq!(hits.status, ResponseStatus::Ok);
    assert!(hits.payload.contains("d1\trust kv server"));
    assert_eq!(kv_client.send("EXIT").await.unwrap().status, ResponseStatus::Bye);

    kv_shutdown.cancel();
    let kv_metrics = kv_task.await.unwrap().unwrap();
    assert_eq!(kv_metrics.accepted_clients, 1);
    assert_eq!(kv_metrics.active_clients, 0);
    if let Some(KvBackend::Experimental(index)) = kv_entrypoint.take_backend().await {
        let mut engine = index.into_inner();
        engine.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn group_commit_delay_fails_closed_and_coalesces_concurrent_writers() {
    let default_delay = CommitDelayConfig::default();
    assert!(!default_delay.enabled);
    assert_eq!(default_delay.delay_us, 0);
    assert!(
        GroupCommitConfig::enabled()
            .with_commit_delay(CommitDelayConfig::enabled(0))
            .validate()
            .is_err()
    );

    let dir = tempfile::tempdir().unwrap();
    let lsm = CfLsmConfig {
        background_maintenance: BackgroundMaintenanceConfig::enabled(),
        wal_preallocate: WalPreallocateConfig::enabled(),
        ..tight_lsm_config()
    };
    let sql_cfg = SqlConfig::column_family_lsm_with(lsm).with_group_commit(
        GroupCommitConfig::enabled().with_commit_delay(CommitDelayConfig::enabled(2000)),
    );
    let db = Arc::new(SqlDatabase::open(dir.path(), sql_cfg.clone()).unwrap());
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    let before = db.commit_metrics();

    let transport = TcpTransport::bind("127.0.0.1:0", 1024 * 1024).await.unwrap();
    let addr = transport.local_addr().unwrap();
    let server = Arc::new(
        MultiClientServer::new(
            ServerConfig::enabled(addr.to_string()),
            Arc::new(SqlEntrypoint::new(Arc::clone(&db))),
            Arc::new(TokioSpawner),
        )
        .unwrap(),
    );
    let shutdown = CancellationToken::new();
    let server_task = {
        let server_ref = Arc::clone(&server);
        let cancel = shutdown.clone();
        tokio::spawn(async move { server_ref.serve(transport, cancel).await })
    };

    let barrier = Arc::new(tokio::sync::Barrier::new(6));
    let mut handles = Vec::new();
    for idx in 0..6i32 {
        let bar = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let mut client = TcpClient::connect(addr, 1024 * 1024).await.unwrap();
            bar.wait().await;
            let ok = client
                .send(&format!("INSERT INTO t VALUES ({idx}, {})", idx * 10))
                .await
                .unwrap();
            assert_eq!(ok.status, ResponseStatus::Ok);
            let dup = client
                .send(&format!("INSERT INTO t VALUES ({idx}, 999)"))
                .await
                .unwrap();
            assert_eq!(dup.status, ResponseStatus::Err);
            assert_eq!(client.send("EXIT").await.unwrap().status, ResponseStatus::Bye);
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let mut ddl_client = TcpClient::connect(addr, 1024 * 1024).await.unwrap();
    assert_eq!(
        ddl_client
            .send("CREATE TABLE extra (k INT PRIMARY KEY)")
            .await
            .unwrap()
            .status,
        ResponseStatus::Ok
    );
    assert_eq!(
        ddl_client.send("EXIT").await.unwrap().status,
        ResponseStatus::Bye
    );

    shutdown.cancel();
    let _ = server_task.await.unwrap().unwrap();

    let after = db.commit_metrics();
    let delta_batches = after.committed_batches - before.committed_batches;
    let delta_writes = after.committed_writes - before.committed_writes;
    assert_eq!(delta_writes, 7);
    assert!(delta_batches < delta_writes);
    assert!(after.max_batch_size >= 2);
    assert_eq!(
        select_all_rows(&db),
        (0..6i32).map(|i| (i, i * 10)).collect::<Vec<_>>()
    );
    db.verify_storage().unwrap();
    drop(server);
    drop(db);

    let reopened = SqlDatabase::open(dir.path(), sql_cfg).unwrap();
    assert_eq!(
        select_all_rows(&reopened),
        (0..6i32).map(|i| (i, i * 10)).collect::<Vec<_>>()
    );
    reopened.verify_storage().unwrap();
}
