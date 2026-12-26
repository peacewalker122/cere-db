use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ceredb::error::DBError;
use ceredb::storage::raft::types::TypeConfig;
use ceredb::storage::raft_wal::{RaftWalConfig, SegmentedRaftLogStore};
use ceredb::{
    MultiClientServer, QueryResult, RaftSqlConfig, RaftSqlDatabase, RaftSqlEntrypoint,
    ReadConsistency, ResponseStatus, ServerConfig, SqlValue, TcpClient, TcpTransport, TokioSpawner,
};
use hegel::generators as gs;
use hegel::{HealthCheck, Settings, TestCase};
use openraft::storage::{RaftLogReader, RaftLogStorage, RaftLogStorageExt};
use openraft::{Entry, EntryPayload, LeaderId, LogId, Vote};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

const SEGMENT_EXT: &str = ".rlog";

fn prop_settings(cases: u64) -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(cases),
    }
}

fn make_entry(term: u64, index: u64, data: Vec<u8>) -> Entry<TypeConfig> {
    Entry {
        log_id: LogId::new(LeaderId::new(term, 1), index),
        payload: EntryPayload::Normal(data),
    }
}

fn list_wal_segments(dir: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .expect("read WAL dir")
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(SEGMENT_EXT))
        })
        .collect();
    paths.sort();
    paths
}

#[derive(Debug, Clone)]
enum WalOp {
    Append { payloads: Vec<Vec<u8>> },
    Truncate { offset: usize },
    Purge { offset: usize },
    SaveVote { term: u64, node_id: u64 },
    Reopen,
}

fn wal_op_gen() -> impl hegel::PrintableGenerator<WalOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(5)) {
            0 | 1 => {
                let count = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
                let mut payloads = Vec::with_capacity(count);
                for _ in 0..count {
                    let len = tc.draw(gs::integers::<usize>().min_value(4).max_value(96));
                    let fill = tc.draw(gs::integers::<u8>());
                    payloads.push(vec![fill; len]);
                }
                WalOp::Append { payloads }
            }
            2 => WalOp::Truncate {
                offset: tc.draw(gs::integers::<usize>().max_value(32)),
            },
            3 => WalOp::Purge {
                offset: tc.draw(gs::integers::<usize>().max_value(32)),
            },
            4 => WalOp::SaveVote {
                term: tc.draw(gs::integers::<u64>().min_value(1).max_value(20)),
                node_id: tc.draw(gs::integers::<u64>().min_value(1).max_value(5)),
            },
            _ => WalOp::Reopen,
        }
    })
}

async fn assert_wal_matches_model(
    store: &mut SegmentedRaftLogStore<TypeConfig>,
    model_entries: &BTreeMap<u64, Entry<TypeConfig>>,
    model_purged: Option<LogId<u64>>,
    model_vote: Option<Vote<u64>>,
) {
    assert_eq!(store.read_vote().await.expect("read_vote"), model_vote);
    let state = store.get_log_state().await.expect("get_log_state");
    let expected_last = model_entries
        .values()
        .next_back()
        .map(|entry| entry.log_id)
        .or(model_purged);
    assert_eq!(state.last_purged_log_id, model_purged);
    assert_eq!(state.last_log_id, expected_last);
    let actual = store
        .try_get_log_entries(..)
        .await
        .expect("try_get_log_entries");
    let expected: Vec<Entry<TypeConfig>> = model_entries.values().cloned().collect();
    assert_eq!(actual, expected);
}

fn make_raft_sql_config(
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
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();

    for node_id in 1u64..=3 {
        let dir = TempDir::new().expect("tempdir");
        let bind = SocketAddr::from(([127, 0, 0, 1], 0));
        let cfg = make_raft_sql_config(node_id, bind, Vec::new(), snapshot_logs_since_last);
        let db = RaftSqlDatabase::open(dir.path(), cfg)
            .await
            .expect("open raft SQL node");
        members.insert(node_id, db.http_addr().to_string());
        dirs.push(dir);
        nodes.push(db);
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

async fn shutdown_all(nodes: Vec<RaftSqlDatabase>) {
    for node in nodes {
        node.shutdown().await.expect("shutdown raft node");
    }
}

fn model_rows_to_query_result(model: &BTreeMap<i64, i64>) -> QueryResult {
    QueryResult::Rows {
        columns: vec!["id".to_string(), "val".to_string()],
        rows: model
            .iter()
            .map(|(id, val)| vec![SqlValue::BigInt(*id), SqlValue::BigInt(*val)])
            .collect(),
    }
}

#[derive(Debug, Clone)]
enum SqlClusterOp {
    Insert { target_idx: usize, id: i64, val: i64 },
    Update { target_idx: usize, id: i64, val: i64 },
    Delete { target_idx: usize, id: i64 },
    AtomicCommit {
        target_idx: usize,
        id1: i64,
        val1: i64,
        id2: i64,
        val2: i64,
    },
    AtomicConflict {
        target_idx: usize,
        fresh_id: i64,
        val: i64,
    },
}

fn sql_cluster_op_gen() -> impl hegel::PrintableGenerator<SqlClusterOp> {
    hegel::compose!(|tc| {
        let target_idx = tc.draw(gs::integers::<usize>().max_value(2));
        match tc.draw(gs::integers::<u8>().max_value(4)) {
            0 => SqlClusterOp::Insert {
                target_idx,
                id: tc.draw(gs::integers::<i64>().min_value(1).max_value(12)),
                val: tc.draw(gs::integers::<i64>().min_value(-1000).max_value(1000)),
            },
            1 => SqlClusterOp::Update {
                target_idx,
                id: tc.draw(gs::integers::<i64>().min_value(1).max_value(12)),
                val: tc.draw(gs::integers::<i64>().min_value(-1000).max_value(1000)),
            },
            2 => SqlClusterOp::Delete {
                target_idx,
                id: tc.draw(gs::integers::<i64>().min_value(1).max_value(12)),
            },
            3 => SqlClusterOp::AtomicCommit {
                target_idx,
                id1: tc.draw(gs::integers::<i64>().min_value(1).max_value(12)),
                val1: tc.draw(gs::integers::<i64>().min_value(-1000).max_value(1000)),
                id2: tc.draw(gs::integers::<i64>().min_value(1).max_value(12)),
                val2: tc.draw(gs::integers::<i64>().min_value(-1000).max_value(1000)),
            },
            _ => SqlClusterOp::AtomicConflict {
                target_idx,
                fresh_id: tc.draw(gs::integers::<i64>().min_value(100).max_value(199)),
                val: tc.draw(gs::integers::<i64>().min_value(-1000).max_value(1000)),
            },
        }
    })
}

#[tokio::test]
async fn raft_sql_config_default_fails_closed_without_creating_files() {
    let parent = TempDir::new().expect("tempdir");
    let target = parent.path().join("must-not-exist");

    let sql_cfg = RaftSqlConfig::default();
    let wal_cfg = RaftWalConfig::default();
    assert!(!sql_cfg.enabled);
    assert!(!wal_cfg.enabled);

    let err = RaftSqlDatabase::open(&target, sql_cfg)
        .await
        .err()
        .expect("default RaftSqlConfig must fail closed");
    assert!(matches!(err, DBError::StorageError(_)));
    assert!(!target.exists());
}

#[hegel::test(prop_settings(25))]
fn segmented_raft_wal_differential_and_crash_properties(tc: TestCase) {
    let ops = tc.draw(gs::vecs(wal_op_gen()).min_size(5).max_size(24));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");

    rt.block_on(async move {
        for preallocate_enabled in [false, true] {
            let temp = TempDir::new().expect("tempdir");
            let cfg = RaftWalConfig {
                enabled: true,
                segment_size: 256,
                preallocate_enabled,
                ..RaftWalConfig::default()
            };
            let mut store =
                SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg).expect("open WAL");
            let mut model_entries: BTreeMap<u64, Entry<TypeConfig>> = BTreeMap::new();
            let mut model_purged: Option<LogId<u64>> = None;
            let mut model_vote: Option<Vote<u64>> = None;
            let mut next_index = 1u64;

            for (step, op) in ops.iter().enumerate() {
                match op {
                    WalOp::Append { payloads } => {
                        let term = (step / 4) as u64 + 1;
                        let mut batch = Vec::with_capacity(payloads.len());
                        for payload in payloads {
                            let entry = make_entry(term, next_index, payload.clone());
                            model_entries.insert(next_index, entry.clone());
                            batch.push(entry);
                            next_index += 1;
                        }
                        store.blocking_append(batch).await.expect("append entries");
                    }
                    WalOp::Truncate { offset } => {
                        if let Some((&first, _)) = model_entries.first_key_value() {
                            let last = *model_entries.last_key_value().expect("last").0;
                            let span = (last - first + 1) as usize;
                            let cut = first + (*offset % span) as u64;
                            let cut_id = model_entries.get(&cut).expect("cut entry").log_id;
                            store.truncate(cut_id).await.expect("truncate");
                            let _ = model_entries.split_off(&cut);
                            next_index = cut;
                        }
                    }
                    WalOp::Purge { offset } => {
                        if let Some((&first, _)) = model_entries.first_key_value() {
                            let last = *model_entries.last_key_value().expect("last").0;
                            let span = (last - first + 1) as usize;
                            let purge_idx = first + (*offset % span) as u64;
                            let purge_id =
                                model_entries.get(&purge_idx).expect("purge entry").log_id;
                            store.purge(purge_id).await.expect("purge");
                            model_purged = Some(purge_id);
                            model_entries = model_entries.split_off(&(purge_idx + 1));
                        }
                    }
                    WalOp::SaveVote { term, node_id } => {
                        let vote = Vote::new(*term, *node_id);
                        store.save_vote(&vote).await.expect("save_vote");
                        model_vote = Some(vote);
                    }
                    WalOp::Reopen => {
                        drop(store);
                        store = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg)
                            .expect("reopen WAL");
                        store.verify_wal().expect("verify WAL after reopen");
                    }
                }
                assert_wal_matches_model(&mut store, &model_entries, model_purged, model_vote)
                    .await;
            }

            let mut crash_batch = Vec::new();
            for _ in 0..8 {
                let entry = make_entry(99, next_index, vec![0x5Au8; 80]);
                model_entries.insert(next_index, entry.clone());
                crash_batch.push(entry);
                next_index += 1;
            }
            store
                .blocking_append(crash_batch)
                .await
                .expect("append crash check batch");
            drop(store);

            let segments = list_wal_segments(temp.path());
            let final_path = segments.last().expect("final WAL segment").clone();
            let mut final_bytes = fs::read(&final_path).expect("read final segment");
            if preallocate_enabled {
                if let Some(last_nonzero) = final_bytes.iter().rposition(|&b| b != 0)
                    && last_nonzero + 1 < final_bytes.len()
                {
                    final_bytes[last_nonzero + 1] = 0xAA;
                } else {
                    final_bytes.extend_from_slice(&[0xDE, 0xAD, 0xBE]);
                }
            } else {
                final_bytes.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01]);
            }
            fs::write(&final_path, &final_bytes).expect("write torn tail");

            let mut recovered = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg)
                .expect("recover past torn tail");
            recovered.verify_wal().expect("verify recovered WAL");
            assert_wal_matches_model(&mut recovered, &model_entries, model_purged, model_vote)
                .await;
            drop(recovered);

            if segments.len() >= 2 {
                let non_final_path = &segments[0];
                let mut corrupted = fs::read(non_final_path).expect("read non-final segment");
                if corrupted.len() > 10 {
                    corrupted[10] ^= 0xFF;
                    fs::write(non_final_path, &corrupted).expect("write mid-log corruption");
                    let before = fs::read(non_final_path).expect("snapshot corrupted bytes");
                    let err = SegmentedRaftLogStore::<TypeConfig>::open(temp.path(), cfg);
                    assert!(matches!(err, Err(DBError::Corrupted(_))));
                    let after = fs::read(non_final_path).expect("re-read corrupted bytes");
                    assert_eq!(after, before);
                }
            }
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_raft_sql_atomic_transactions_rollback_and_forwarding() {
    let (_dirs, nodes, _members) = open_three_node_cluster(1000).await;

    let leader_id = nodes[0]
        .wait_for_leader(Duration::from_secs(5))
        .await
        .expect("leader elected");
    let follower_idx = nodes
        .iter()
        .position(|n| n.node_id() != leader_id)
        .expect("follower node");
    let leader_idx = nodes
        .iter()
        .position(|n| n.node_id() == leader_id)
        .expect("leader node");
    let follower = &nodes[follower_idx];
    let leader = &nodes[leader_idx];

    follower
        .execute_async(
            "CREATE TABLE orders (id BIGINT NOT NULL, amount BIGINT NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        )
        .await
        .expect("follower forwarded parent DDL");
    follower
        .execute_async("CREATE TABLE orders_p0 PARTITION OF orders FOR VALUES FROM (0) TO (100)")
        .await
        .expect("follower forwarded p0 DDL");
    follower
        .execute_async("CREATE TABLE orders_p1 PARTITION OF orders FOR VALUES FROM (100) TO (200)")
        .await
        .expect("follower forwarded p1 DDL");

    let commit_results = follower
        .execute_transaction_async(&[
            "INSERT INTO orders (id, amount) VALUES (1, 50)",
            "INSERT INTO orders (id, amount) VALUES (101, 150)",
            "UPDATE orders SET amount = 75 WHERE id = 1",
        ])
        .await
        .expect("follower forwarded atomic multi-statement commit");
    assert_eq!(commit_results.len(), 3);

    let rollback_err = follower
        .execute_transaction_async(&[
            "INSERT INTO orders (id, amount) VALUES (2, 999)",
            "INSERT INTO orders (id, amount) VALUES (101, 888)",
        ])
        .await
        .expect_err("duplicate PK must roll back entire atomic txn");
    assert!(matches!(rollback_err, DBError::StorageError(_)));

    let target_applied = leader
        .metrics()
        .last_applied
        .map(|id| id.index)
        .expect("leader last_applied");

    let expected = QueryResult::Rows {
        columns: vec!["id".to_string(), "amount".to_string()],
        rows: vec![
            vec![SqlValue::BigInt(1), SqlValue::BigInt(75)],
            vec![SqlValue::BigInt(101), SqlValue::BigInt(150)],
        ],
    };

    for node in &nodes {
        wait_for_applied_at_least(node, target_applied).await;
        let actual = node
            .execute_with_consistency(
                "SELECT id, amount FROM orders ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("linearizable read");
        assert_eq!(actual, expected);
    }

    let stale = follower
        .execute_with_consistency(
            "SELECT id, amount FROM orders ORDER BY id",
            ReadConsistency::LocalStale,
        )
        .await
        .expect("local stale read on follower");
    assert_eq!(stale, expected);

    for node in &nodes {
        node.verify_local_storage()
            .expect("verify node local storage");
    }

    shutdown_all(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_raft_sql_leader_failover_and_snapshot_catchup() {
    let (dirs, mut nodes, members) = open_three_node_cluster(5).await;

    let leader_id = nodes[0]
        .wait_for_leader(Duration::from_secs(5))
        .await
        .expect("leader elected");
    let follower_idx = nodes
        .iter()
        .position(|n| n.node_id() != leader_id)
        .expect("follower node");
    let follower_id = nodes[follower_idx].node_id();
    let follower_addr: SocketAddr = members[&follower_id].parse().expect("follower addr");

    {
        let leader = nodes
            .iter()
            .find(|n| n.node_id() == leader_id)
            .expect("leader");
        leader
            .execute_async(
                "CREATE TABLE kv (id BIGINT NOT NULL, val TEXT NOT NULL, PRIMARY KEY (id))",
            )
            .await
            .expect("create kv table");
        for id in 1..=3i64 {
            leader
                .execute_async(&format!("INSERT INTO kv (id, val) VALUES ({id}, 'seed-{id}')"))
                .await
                .expect("seed row");
        }
        let seed_applied = leader
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("seed applied index");
        for node in &nodes {
            wait_for_applied_at_least(node, seed_applied).await;
        }
    }

    let stopped_follower = nodes.remove(follower_idx);
    stopped_follower
        .shutdown()
        .await
        .expect("shutdown follower");
    drop(stopped_follower);

    let target_applied = {
        let leader = nodes
            .iter()
            .find(|n| n.node_id() == leader_id)
            .expect("leader");
        for id in 4..=14i64 {
            leader
                .execute_async(&format!("INSERT INTO kv (id, val) VALUES ({id}, 'v-{id}')"))
                .await
                .expect("insert pre-snapshot row");
        }
        leader.trigger_snapshot().await.expect("trigger snapshot");
        tokio::time::sleep(Duration::from_millis(150)).await;
        for id in 15..=16i64 {
            leader
                .execute_async(&format!("INSERT INTO kv (id, val) VALUES ({id}, 'v-{id}')"))
                .await
                .expect("insert post-snapshot row");
        }
        leader
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("leader applied index")
    };

    let follower_dir = dirs[(follower_id - 1) as usize].path().to_path_buf();
    let peers_vec: Vec<(u64, String)> = members
        .iter()
        .map(|(id, addr)| (*id, addr.clone()))
        .collect();
    let restarted_cfg = make_raft_sql_config(follower_id, follower_addr, peers_vec, 5);
    let restarted_follower = RaftSqlDatabase::open(&follower_dir, restarted_cfg)
        .await
        .expect("reopen follower");

    wait_for_applied_at_least(&restarted_follower, target_applied).await;
    let caught_up = restarted_follower
        .execute_with_consistency(
            "SELECT id FROM kv ORDER BY id",
            ReadConsistency::Linearizable,
        )
        .await
        .expect("caught up follower read");
    let expected_16 = QueryResult::Rows {
        columns: vec!["id".to_string()],
        rows: (1..=16i64).map(|id| vec![SqlValue::BigInt(id)]).collect(),
    };
    assert_eq!(caught_up, expected_16);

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
            "timed out waiting for leader != {leader_id}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_ne!(new_leader_id, leader_id);

    survivors[0]
        .execute_transaction_async(&[
            "INSERT INTO kv (id, val) VALUES (17, 'post-17')",
            "INSERT INTO kv (id, val) VALUES (18, 'post-18')",
        ])
        .await
        .expect("post-failover atomic commit");

    let final_applied = survivors
        .iter()
        .find(|n| n.node_id() == new_leader_id)
        .expect("new leader")
        .metrics()
        .last_applied
        .map(|id| id.index)
        .expect("final applied index");

    let expected_18 = QueryResult::Rows {
        columns: vec!["id".to_string()],
        rows: (1..=18i64).map(|id| vec![SqlValue::BigInt(id)]).collect(),
    };

    for survivor in &survivors {
        wait_for_applied_at_least(survivor, final_applied).await;
        let actual = survivor
            .execute_with_consistency(
                "SELECT id FROM kv ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("survivor linearizable read");
        assert_eq!(actual, expected_18);
        survivor
            .verify_local_storage()
            .expect("verify survivor storage");
    }

    shutdown_all(survivors).await;
}

#[hegel::test(prop_settings(10))]
fn three_node_raft_sql_converges_to_reference_model(tc: TestCase) {
    let ops = tc.draw(gs::vecs(sql_cluster_op_gen()).min_size(4).max_size(8));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    rt.block_on(async move {
        let (_dirs, nodes, _members) = open_three_node_cluster(1000).await;
        let mut model: BTreeMap<i64, i64> = BTreeMap::new();

        nodes[0]
            .execute_async(
                "CREATE TABLE kv (id BIGINT NOT NULL, val BIGINT NOT NULL, PRIMARY KEY (id))",
            )
            .await
            .expect("create kv table");
        nodes[0]
            .execute_async("INSERT INTO kv (id, val) VALUES (0, 0)")
            .await
            .expect("insert sentinel row");
        model.insert(0, 0);

        for op in ops {
            match op {
                SqlClusterOp::Insert {
                    target_idx,
                    id,
                    val,
                } => {
                    let sql = format!("INSERT INTO kv (id, val) VALUES ({id}, {val})");
                    let res = nodes[target_idx].execute_async(&sql).await;
                    if let std::collections::btree_map::Entry::Vacant(slot) = model.entry(id) {
                        assert!(res.is_ok(), "expected insert ok for id={id}: {res:?}");
                        slot.insert(val);
                    } else {
                        assert!(res.is_err(), "expected duplicate insert err for id={id}");
                    }
                }
                SqlClusterOp::Update {
                    target_idx,
                    id,
                    val,
                } => {
                    let sql = format!("UPDATE kv SET val = {val} WHERE id = {id}");
                    let res = nodes[target_idx].execute_async(&sql).await;
                    let expected_affected = usize::from(model.contains_key(&id));
                    assert_eq!(res.expect("update ok"), QueryResult::AffectedRows(expected_affected));
                    if let Some(entry) = model.get_mut(&id) {
                        *entry = val;
                    }
                }
                SqlClusterOp::Delete { target_idx, id } => {
                    let sql = format!("DELETE FROM kv WHERE id = {id}");
                    let res = nodes[target_idx].execute_async(&sql).await;
                    let expected_affected = usize::from(model.remove(&id).is_some());
                    assert_eq!(res.expect("delete ok"), QueryResult::AffectedRows(expected_affected));
                }
                SqlClusterOp::AtomicCommit {
                    target_idx,
                    id1,
                    val1,
                    id2,
                    val2,
                } => {
                    let stmt1 = format!("INSERT INTO kv (id, val) VALUES ({id1}, {val1})");
                    let stmt2 = format!("INSERT INTO kv (id, val) VALUES ({id2}, {val2})");
                    let res = nodes[target_idx]
                        .execute_transaction_async(&[stmt1.as_str(), stmt2.as_str()])
                        .await;
                    let can_commit =
                        id1 != id2 && !model.contains_key(&id1) && !model.contains_key(&id2);
                    if can_commit {
                        assert!(res.is_ok(), "expected atomic commit ok: {res:?}");
                        model.insert(id1, val1);
                        model.insert(id2, val2);
                    } else {
                        assert!(res.is_err(), "expected atomic commit rollback on conflict");
                    }
                }
                SqlClusterOp::AtomicConflict {
                    target_idx,
                    fresh_id,
                    val,
                } => {
                    let stmt1 = format!("INSERT INTO kv (id, val) VALUES ({fresh_id}, {val})");
                    let stmt2 = "INSERT INTO kv (id, val) VALUES (0, 999)";
                    let res = nodes[target_idx]
                        .execute_transaction_async(&[stmt1.as_str(), stmt2])
                        .await;
                    assert!(res.is_err(), "conflict txn must roll back");
                }
            }
        }

        let leader_id = nodes[0]
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader");
        let target_applied = nodes
            .iter()
            .find(|n| n.node_id() == leader_id)
            .expect("leader node")
            .metrics()
            .last_applied
            .map(|id| id.index)
            .expect("leader last_applied");

        let expected = model_rows_to_query_result(&model);
        for node in &nodes {
            wait_for_applied_at_least(node, target_applied).await;
            let actual = node
                .execute_with_consistency(
                    "SELECT id, val FROM kv ORDER BY id",
                    ReadConsistency::Linearizable,
                )
                .await
                .expect("linearizable read");
            assert_eq!(actual, expected);
            node.verify_local_storage()
                .expect("verify local storage");
        }

        shutdown_all(nodes).await;
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_raft_sql_entrypoint_begin_commit_rollback_and_forwarding() {
    let (_dirs, nodes, _members) = open_three_node_cluster(1000).await;
    let nodes: Vec<Arc<RaftSqlDatabase>> = nodes.into_iter().map(Arc::new).collect();
    let leader_id = nodes[0]
        .wait_for_leader(Duration::from_secs(5))
        .await
        .expect("leader");
    let leader = nodes
        .iter()
        .find(|n| n.node_id() == leader_id)
        .expect("leader node");
    let follower = nodes
        .iter()
        .find(|n| n.node_id() != leader_id)
        .expect("follower node");

    let transport = TcpTransport::bind("127.0.0.1:0", 1024 * 1024)
        .await
        .expect("bind tcp");
    let addr = transport.local_addr().expect("local addr");
    let server = Arc::new(
        MultiClientServer::new(
            ServerConfig::enabled(addr.to_string()),
            Arc::new(RaftSqlEntrypoint::new(Arc::clone(follower))),
            Arc::new(TokioSpawner),
        )
        .expect("create server"),
    );
    let shutdown = CancellationToken::new();
    let server_task = {
        let server_ref = Arc::clone(&server);
        let cancel = shutdown.clone();
        tokio::spawn(async move { server_ref.serve(transport, cancel).await })
    };

    let mut client = TcpClient::connect(addr, 1024 * 1024)
        .await
        .expect("connect");
    assert_eq!(client.send("BEGIN").await.expect("begin").status, ResponseStatus::Ok);
    assert_eq!(
        client
            .send("CREATE TABLE accounts (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL)")
            .await
            .expect("create")
            .status,
        ResponseStatus::Ok
    );
    assert_eq!(
        client
            .send("INSERT INTO accounts VALUES (1, 100), (2, 200)")
            .await
            .expect("insert")
            .status,
        ResponseStatus::Ok
    );
    assert_eq!(
        client.send("COMMIT").await.expect("commit").status,
        ResponseStatus::Ok
    );

    assert_eq!(client.send("BEGIN").await.expect("begin").status, ResponseStatus::Ok);
    assert_eq!(
        client
            .send("INSERT INTO accounts VALUES (3, 300)")
            .await
            .expect("insert")
            .status,
        ResponseStatus::Ok
    );
    assert_eq!(
        client.send("ROLLBACK").await.expect("rollback").status,
        ResponseStatus::Ok
    );

    assert_eq!(client.send("BEGIN").await.expect("begin").status, ResponseStatus::Ok);
    assert_eq!(
        client
            .send("INSERT INTO accounts VALUES (4, 400)")
            .await
            .expect("insert")
            .status,
        ResponseStatus::Ok
    );
    assert_eq!(
        client
            .send("INSERT INTO accounts VALUES (1, 999)")
            .await
            .expect("dup")
            .status,
        ResponseStatus::Ok
    );
    assert_eq!(
        client.send("COMMIT").await.expect("commit err").status,
        ResponseStatus::Err
    );

    assert_eq!(client.send("BEGIN").await.expect("begin").status, ResponseStatus::Ok);
    assert_eq!(
        client
            .send("INSERT INTO accounts VALUES (5, 500)")
            .await
            .expect("insert")
            .status,
        ResponseStatus::Ok
    );
    drop(client);

    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut verify_client = TcpClient::connect(addr, 1024 * 1024)
        .await
        .expect("reconnect");
    let rows = verify_client
        .send("SELECT id, bal FROM accounts ORDER BY id")
        .await
        .expect("select");
    assert_eq!(rows.status, ResponseStatus::Ok);
    assert_eq!(rows.payload, "id\tbal\n1\t100\n2\t200");
    assert_eq!(
        verify_client.send("EXIT").await.expect("exit").status,
        ResponseStatus::Bye
    );

    let leader_rows = leader
        .execute_with_consistency(
            "SELECT id, bal FROM accounts ORDER BY id",
            ReadConsistency::Linearizable,
        )
        .await
        .expect("leader read");
    assert_eq!(
        leader_rows,
        QueryResult::Rows {
            columns: vec!["id".to_string(), "bal".to_string()],
            rows: vec![
                vec![SqlValue::BigInt(1), SqlValue::BigInt(100)],
                vec![SqlValue::BigInt(2), SqlValue::BigInt(200)],
            ],
        }
    );

    shutdown.cancel();
    let _ = server_task.await.expect("join").expect("serve");
    drop(server);
    for node in nodes {
        node.verify_local_storage().expect("verify storage");
        node.shutdown().await.expect("shutdown");
    }
}
