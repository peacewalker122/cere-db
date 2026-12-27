use std::collections::BTreeMap;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use ceredb::sql::ScanAccess;
use ceredb::storage::cf_lsm::{
    AsyncCheckpointConfig, CATALOG_CF_ID, CfLsmConfig, CfLsmStore, ExternalWalConfig,
};
use ceredb::storage::raft_wal::{DurabilityMode, RaftWalConfig};
use ceredb::{
    BinaryAppendBatch, BinaryBatchConfig, BinaryIndexFetch, BinaryRow, QueryResult, RaftSqlConfig,
    RaftSqlDatabase, ReadConsistency, SecondaryIndexConfig, SingleWalApplyConfig, SqlConfig,
    SqlDatabase, SqlValue,
};
use ceredb::error::DBError;
use hegel::generators as gs;
use hegel::{HealthCheck, Settings, TestCase};
use tempfile::TempDir;

fn prop_settings(cases: u64) -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(cases),
    }
}

fn tight_lsm_config() -> CfLsmConfig {
    CfLsmConfig {
        memtable_size_threshold: 64,
        max_level0_files: 2,
        target_sstable_bytes: 128,
        level_base_bytes: 256,
        level_size_multiplier: 2,
        wal_segment_size: 256,
        max_retained_wal_segments: 2,
        bloom_false_positive_rate: 0.01,
        ..CfLsmConfig::default()
    }
}

fn enabled_index_sql_config(lsm: CfLsmConfig, binary_batch: bool) -> SqlConfig {
    SqlConfig {
        enabled: true,
        lsm,
        secondary_indexes: SecondaryIndexConfig::enabled(),
        binary_batch: if binary_batch {
            BinaryBatchConfig::enabled()
        } else {
            BinaryBatchConfig::default()
        },
        ..SqlConfig::default()
    }
}

fn setup_outbox_table(db: &SqlDatabase) {
    db.execute(
        "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL) PARTITION BY RANGE (id)",
    )
    .expect("create outbox");
    db.execute("CREATE TABLE outbox_p0 PARTITION OF outbox FOR VALUES FROM (0) TO (1000)")
        .expect("create outbox_p0");
    db.execute("CREATE TABLE outbox_p1 PARTITION OF outbox FOR VALUES FROM (1000) TO (2000)")
        .expect("create outbox_p1");
    db.execute("CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)")
        .expect("create idx_outbox_poll");
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OutboxRow {
    id: i64,
    shard_key: i32,
    txid: i64,
    payload: String,
}

impl OutboxRow {
    fn to_binary_row(&self) -> BinaryRow {
        BinaryRow {
            values: vec![
                SqlValue::BigInt(self.id),
                SqlValue::Int(self.shard_key),
                SqlValue::BigInt(self.txid),
                SqlValue::Text(self.payload.clone()),
            ],
        }
    }

    fn to_sql_row(&self) -> Vec<SqlValue> {
        vec![
            SqlValue::BigInt(self.id),
            SqlValue::BigInt(self.txid),
            SqlValue::Int(self.shard_key),
            SqlValue::Text(self.payload.clone()),
        ]
    }
}

fn reference_poll(
    model: &BTreeMap<i64, OutboxRow>,
    shard_key: i32,
    after_txid: i64,
    after_id: i64,
    limit: usize,
) -> Vec<OutboxRow> {
    let mut rows: Vec<OutboxRow> = model
        .values()
        .filter(|row| {
            row.shard_key == shard_key
                && (row.txid > after_txid || (row.txid == after_txid && row.id > after_id))
        })
        .cloned()
        .collect();
    rows.sort_by_key(|row| (row.txid, row.id));
    rows.truncate(limit);
    rows
}

fn assert_poll_uses_index_and_matches_model(
    db: &SqlDatabase,
    model: &BTreeMap<i64, OutboxRow>,
    shard_key: i32,
    after_txid: i64,
    after_id: i64,
    limit: usize,
) {
    let query = format!(
        "SELECT id, txid, shard_key, payload FROM outbox WHERE shard_key = {shard_key} AND (txid > {after_txid} OR (txid = {after_txid} AND id > {after_id})) ORDER BY txid ASC, id ASC LIMIT {limit}"
    );
    let explain = db
        .execute(&format!("EXPLAIN {query}"))
        .expect("explain poll query");
    match explain {
        QueryResult::Explain(plan) => {
            assert!(!plan.scanned_partitions.is_empty());
            for part in plan.scanned_partitions {
                match part.access {
                    ScanAccess::IndexScan {
                        index_name,
                        order_matches,
                        ..
                    } => {
                        assert_eq!(index_name, "idx_outbox_poll");
                        assert!(order_matches);
                    }
                    other => panic!("expected IndexScan, got {other:?}"),
                }
            }
        }
        other => panic!("expected Explain result, got {other:?}"),
    }

    let expected = QueryResult::Rows {
        columns: vec![
            "id".to_string(),
            "txid".to_string(),
            "shard_key".to_string(),
            "payload".to_string(),
        ],
        rows: reference_poll(model, shard_key, after_txid, after_id, limit)
            .iter()
            .map(OutboxRow::to_sql_row)
            .collect(),
    };
    let actual = db.execute(&query).expect("execute poll query");
    assert_eq!(actual, expected);
}

#[derive(Debug, Clone)]
enum OutboxOp {
    Insert {
        id: i64,
        shard_key: i32,
        txid: i64,
        payload: String,
    },
    Update {
        id: i64,
        new_id: i64,
        shard_key: i32,
        txid: i64,
        payload: String,
    },
    Delete {
        id: i64,
    },
    ToggleHighPartition,
    Reopen,
}

fn outbox_op_gen() -> impl hegel::PrintableGenerator<OutboxOp> {
    hegel::compose!(|tc| {
        let pick_id = |tc: &TestCase| {
            if tc.draw(gs::booleans()) {
                tc.draw(gs::integers::<i64>().min_value(0).max_value(19))
            } else {
                tc.draw(gs::integers::<i64>().min_value(1000).max_value(1019))
            }
        };
        let pick_payload = |tc: &TestCase| {
            let n = tc.draw(gs::integers::<u16>().max_value(999));
            format!("p{n}")
        };
        match tc.draw(gs::integers::<u8>().max_value(7)) {
            0 | 1 | 2 => OutboxOp::Insert {
                id: pick_id(tc),
                shard_key: tc.draw(gs::integers::<i32>().min_value(0).max_value(2)),
                txid: tc.draw(gs::integers::<i64>().min_value(1).max_value(8)),
                payload: pick_payload(tc),
            },
            3 | 4 => OutboxOp::Update {
                id: pick_id(tc),
                new_id: pick_id(tc),
                shard_key: tc.draw(gs::integers::<i32>().min_value(0).max_value(2)),
                txid: tc.draw(gs::integers::<i64>().min_value(1).max_value(8)),
                payload: pick_payload(tc),
            },
            5 => OutboxOp::Delete { id: pick_id(tc) },
            6 => OutboxOp::ToggleHighPartition,
            _ => OutboxOp::Reopen,
        }
    })
}

fn count_local_wal_segments(state_dir: &Path) -> usize {
    let wal_dir = state_dir.join("wal");
    if !wal_dir.exists() {
        return 0;
    }
    fs::read_dir(&wal_dir)
        .expect("read local wal dir")
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .path()
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext == "wal")
        })
        .count()
}

#[tokio::test]
async fn all_new_streaming_and_index_flags_fail_closed() {
    assert!(!SecondaryIndexConfig::default().enabled);
    assert!(!BinaryBatchConfig::default().enabled);
    assert!(!SingleWalApplyConfig::default().enabled);
    assert!(!ExternalWalConfig::default().enabled);
    assert_eq!(DurabilityMode::default(), DurabilityMode::Fsync);

    let sql_dir = TempDir::new().expect("sql tempdir");
    let sql_db = SqlDatabase::open(sql_dir.path(), SqlConfig::enabled()).expect("open sql db");
    sql_db
        .execute(
            "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL)",
        )
        .expect("create table");
    assert!(
        sql_db
            .execute("CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)")
            .is_err()
    );
    let batch = BinaryAppendBatch {
        table: "outbox".to_string(),
        rows: vec![BinaryRow {
            values: vec![
                SqlValue::BigInt(1),
                SqlValue::Int(0),
                SqlValue::BigInt(1),
                SqlValue::Text("a".to_string()),
            ],
        }],
    };
    assert!(sql_db.append_binary_batch(batch.clone()).is_err());
    let fetch = BinaryIndexFetch {
        table: "outbox".to_string(),
        index_name: "idx_outbox_poll".to_string(),
        prefix_values: vec![SqlValue::Int(0)],
        after_cursor: Vec::new(),
        limit: 10,
    };
    assert!(sql_db.fetch_binary_indexed(fetch.clone()).is_err());
    drop(sql_db);

    let raft_dir = TempDir::new().expect("raft tempdir");
    let raft_cfg = RaftSqlConfig::enabled(1, SocketAddr::from(([127, 0, 0, 1], 0)), Vec::new());
    let raft_db = RaftSqlDatabase::open(raft_dir.path(), raft_cfg)
        .await
        .expect("open raft db");
    let mut members = BTreeMap::new();
    members.insert(1u64, raft_db.http_addr().to_string());
    raft_db
        .initialize_cluster(members)
        .await
        .expect("init single node");
    raft_db
        .wait_for_leader(Duration::from_secs(5))
        .await
        .expect("wait leader");
    raft_db
        .execute_async(
            "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL)",
        )
        .await
        .expect("create raft table");
    assert!(
        raft_db
            .execute_async("CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)")
            .await
            .is_err()
    );
    assert!(raft_db.append_binary_batch_async(batch).await.is_err());
    assert!(
        raft_db
            .fetch_binary_indexed_async(fetch, ReadConsistency::Linearizable)
            .await
            .is_err()
    );
    raft_db.shutdown().await.expect("shutdown raft db");
}

#[hegel::test(prop_settings(25))]
fn composite_secondary_index_matches_full_scan_across_mutations_and_reopens(tc: TestCase) {
    let ops = tc.draw(gs::vecs(outbox_op_gen()).min_size(1).max_size(35));
    let query_shard = tc.draw(gs::integers::<i32>().min_value(0).max_value(2));
    let query_txid = tc.draw(gs::integers::<i64>().min_value(0).max_value(6));
    let query_id = tc.draw(gs::integers::<i64>().min_value(-1).max_value(1020));
    let query_limit = tc.draw(gs::integers::<usize>().min_value(1).max_value(8));

    let dir = TempDir::new().expect("tempdir");
    let mut db = SqlDatabase::open(dir.path(), enabled_index_sql_config(tight_lsm_config(), false))
        .expect("open db");
    setup_outbox_table(&db);

    let mut model: BTreeMap<i64, OutboxRow> = BTreeMap::new();
    let mut has_high_partition = false;

    for op in ops {
        match op {
            OutboxOp::Insert {
                id,
                shard_key,
                txid,
                payload,
            } => {
                let sql = format!(
                    "INSERT INTO outbox (id, shard_key, txid, payload) VALUES ({id}, {shard_key}, {txid}, '{payload}')"
                );
                let actual = db.execute(&sql);
                if model.contains_key(&id) {
                    assert!(actual.is_err());
                } else {
                    assert_eq!(actual.expect("insert ok"), QueryResult::AffectedRows(1));
                    model.insert(
                        id,
                        OutboxRow {
                            id,
                            shard_key,
                            txid,
                            payload,
                        },
                    );
                }
            }
            OutboxOp::Update {
                id,
                new_id,
                shard_key,
                txid,
                payload,
            } => {
                let sql = format!(
                    "UPDATE outbox SET id = {new_id}, shard_key = {shard_key}, txid = {txid}, payload = '{payload}' WHERE id = {id}"
                );
                let actual = db.execute(&sql);
                if !model.contains_key(&id) {
                    assert_eq!(actual.expect("update missing"), QueryResult::AffectedRows(0));
                } else if new_id != id && model.contains_key(&new_id) {
                    assert!(actual.is_err());
                } else {
                    assert_eq!(actual.expect("update ok"), QueryResult::AffectedRows(1));
                    model.remove(&id);
                    model.insert(
                        new_id,
                        OutboxRow {
                            id: new_id,
                            shard_key,
                            txid,
                            payload,
                        },
                    );
                }
            }
            OutboxOp::Delete { id } => {
                let sql = format!("DELETE FROM outbox WHERE id = {id}");
                let actual = db.execute(&sql).expect("delete");
                if model.remove(&id).is_some() {
                    assert_eq!(actual, QueryResult::AffectedRows(1));
                } else {
                    assert_eq!(actual, QueryResult::AffectedRows(0));
                }
            }
            OutboxOp::ToggleHighPartition => {
                if !has_high_partition {
                    db.execute(
                        "CREATE TABLE outbox_p2 PARTITION OF outbox FOR VALUES FROM (2000) TO (3000)",
                    )
                    .expect("create outbox_p2");
                    let row = OutboxRow {
                        id: 2005,
                        shard_key: query_shard,
                        txid: 3,
                        payload: "high".to_string(),
                    };
                    db.execute(&format!(
                        "INSERT INTO outbox (id, shard_key, txid, payload) VALUES ({}, {}, {}, '{}')",
                        row.id, row.shard_key, row.txid, row.payload
                    ))
                    .expect("insert into outbox_p2");
                    model.insert(row.id, row);
                    has_high_partition = true;
                } else {
                    db.execute("DROP TABLE outbox_p2").expect("drop outbox_p2");
                    model.retain(|id, _| !(2000..3000).contains(id));
                    has_high_partition = false;
                }
            }
            OutboxOp::Reopen => {
                db.verify_storage().expect("verify before reopen");
                drop(db);
                db = SqlDatabase::open(
                    dir.path(),
                    enabled_index_sql_config(tight_lsm_config(), false),
                )
                .expect("reopen db");
                db.verify_storage().expect("verify after reopen");
            }
        }
    }

    assert_poll_uses_index_and_matches_model(&db, &model, query_shard, query_txid, query_id, query_limit);
    assert_poll_uses_index_and_matches_model(&db, &model, query_shard, 0, -1, 100);
    db.verify_storage().expect("verify final storage");
}

#[derive(Debug, Clone)]
enum BinaryInterleaveOp {
    SqlInsert { row: OutboxRow },
    BinaryBatch { rows: Vec<OutboxRow> },
    BinaryConflictBatch { fresh_row: OutboxRow, existing_id: i64 },
    SqlDelete { id: i64 },
}

fn binary_interleave_op_gen() -> impl hegel::PrintableGenerator<BinaryInterleaveOp> {
    hegel::compose!(|tc| {
        let make_row = |tc: &TestCase, min_id: i64, max_id: i64| OutboxRow {
            id: if tc.draw(gs::booleans()) {
                tc.draw(gs::integers::<i64>().min_value(min_id).max_value(max_id))
            } else {
                1000 + tc.draw(gs::integers::<i64>().min_value(min_id).max_value(max_id))
            },
            shard_key: tc.draw(gs::integers::<i32>().min_value(0).max_value(2)),
            txid: tc.draw(gs::integers::<i64>().min_value(1).max_value(10)),
            payload: format!("b{}", tc.draw(gs::integers::<u16>().max_value(999))),
        };
        match tc.draw(gs::integers::<u8>().max_value(3)) {
            0 => BinaryInterleaveOp::SqlInsert {
                row: make_row(tc, 0, 24),
            },
            1 => {
                let count = tc.draw(gs::integers::<usize>().min_value(1).max_value(4));
                let mut rows = Vec::with_capacity(count);
                for _ in 0..count {
                    rows.push(make_row(tc, 0, 24));
                }
                BinaryInterleaveOp::BinaryBatch { rows }
            }
            2 => BinaryInterleaveOp::BinaryConflictBatch {
                fresh_row: make_row(tc, 200, 299),
                existing_id: tc.draw(gs::integers::<i64>().min_value(0).max_value(24)),
            },
            _ => BinaryInterleaveOp::SqlDelete {
                id: if tc.draw(gs::booleans()) {
                    tc.draw(gs::integers::<i64>().min_value(0).max_value(24))
                } else {
                    1000 + tc.draw(gs::integers::<i64>().min_value(0).max_value(24))
                },
            },
        }
    })
}

#[hegel::test(prop_settings(20))]
fn binary_batch_api_matches_sql_and_indexed_fetch(tc: TestCase) {
    let ops = tc.draw(gs::vecs(binary_interleave_op_gen()).min_size(1).max_size(30));
    let page_size = tc.draw(gs::integers::<usize>().min_value(1).max_value(5));

    let dir = TempDir::new().expect("tempdir");
    let db = SqlDatabase::open(dir.path(), enabled_index_sql_config(tight_lsm_config(), true))
        .expect("open db");
    setup_outbox_table(&db);

    let mut model: BTreeMap<i64, OutboxRow> = BTreeMap::new();

    for op in ops {
        match op {
            BinaryInterleaveOp::SqlInsert { row } => {
                let sql = format!(
                    "INSERT INTO outbox (id, shard_key, txid, payload) VALUES ({}, {}, {}, '{}')",
                    row.id, row.shard_key, row.txid, row.payload
                );
                let res = db.execute(&sql);
                if model.contains_key(&row.id) {
                    assert!(res.is_err());
                } else {
                    assert_eq!(res.expect("sql insert"), QueryResult::AffectedRows(1));
                    model.insert(row.id, row);
                }
            }
            BinaryInterleaveOp::BinaryBatch { rows } => {
                let mut seen_ids = std::collections::BTreeSet::new();
                let should_conflict = rows
                    .iter()
                    .any(|row| model.contains_key(&row.id) || !seen_ids.insert(row.id));
                let batch = BinaryAppendBatch {
                    table: "outbox".to_string(),
                    rows: rows.iter().map(OutboxRow::to_binary_row).collect(),
                };
                let res = db.append_binary_batch(batch);
                if should_conflict {
                    assert!(res.is_err());
                } else {
                    assert_eq!(res.expect("binary append"), rows.len());
                    for row in rows {
                        model.insert(row.id, row);
                    }
                }
            }
            BinaryInterleaveOp::BinaryConflictBatch {
                fresh_row,
                existing_id,
            } => {
                if let Some(existing) = model.get(&existing_id).cloned() {
                    let batch = BinaryAppendBatch {
                        table: "outbox".to_string(),
                        rows: vec![fresh_row.to_binary_row(), existing.to_binary_row()],
                    };
                    assert!(db.append_binary_batch(batch).is_err());
                }
            }
            BinaryInterleaveOp::SqlDelete { id } => {
                let res = db
                    .execute(&format!("DELETE FROM outbox WHERE id = {id}"))
                    .expect("sql delete");
                if model.remove(&id).is_some() {
                    assert_eq!(res, QueryResult::AffectedRows(1));
                } else {
                    assert_eq!(res, QueryResult::AffectedRows(0));
                }
            }
        }
    }

    for shard_key in 0..=2 {
        let mut fetched = Vec::new();
        let mut cursor = Vec::new();
        loop {
            let page = db
                .fetch_binary_indexed(BinaryIndexFetch {
                    table: "outbox".to_string(),
                    index_name: "idx_outbox_poll".to_string(),
                    prefix_values: vec![SqlValue::Int(shard_key)],
                    after_cursor: cursor.clone(),
                    limit: page_size,
                })
                .expect("fetch_binary_indexed");
            if page.is_empty() {
                break;
            }
            let last = page.last().expect("non-empty page");
            cursor = vec![last.values[2].clone(), last.values[0].clone()];
            let page_len = page.len();
            fetched.extend(page);
            if page_len < page_size {
                break;
            }
        }

        let expected: Vec<BinaryRow> = reference_poll(&model, shard_key, 0, -1, usize::MAX)
            .iter()
            .map(OutboxRow::to_binary_row)
            .collect();
        assert_eq!(fetched, expected);
        assert_poll_uses_index_and_matches_model(&db, &model, shard_key, 0, -1, 100);
    }

    db.verify_storage().expect("verify storage");
}

fn single_wal_raft_config(
    node_id: u64,
    http_bind: SocketAddr,
    durability: DurabilityMode,
) -> RaftSqlConfig {
    RaftSqlConfig {
        enabled: true,
        node_id,
        http_bind,
        peers: Vec::new(),
        lsm: CfLsmConfig {
            memtable_size_threshold: 64 * 1024 * 1024,
            ..CfLsmConfig::default()
        },
        wal: RaftWalConfig::enabled().with_durability(durability),
        single_wal_apply: SingleWalApplyConfig::enabled(),
        secondary_indexes: SecondaryIndexConfig::enabled(),
        binary_batch: BinaryBatchConfig::enabled(),
        election_timeout_min_ms: 120,
        election_timeout_max_ms: 240,
        heartbeat_interval_ms: 40,
        ..RaftSqlConfig::default()
    }
}

fn reserve_test_addr() -> SocketAddr {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_single_wal_crash_recovery_and_quorum_mem_invariants() {
    for durability in [DurabilityMode::Fsync, DurabilityMode::QuorumMemory] {
        let mut dirs = Vec::new();
        let mut nodes = Vec::new();
        let mut members = BTreeMap::new();

        for node_id in 1u64..=3 {
            let dir = TempDir::new().expect("node tempdir");
            let cfg = single_wal_raft_config(node_id, reserve_test_addr(), durability);
            let node = RaftSqlDatabase::open(dir.path(), cfg)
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
        for node in &nodes {
            node.wait_for_leader(Duration::from_secs(5))
                .await
                .expect("wait leader");
        }

        let leader_id = nodes[0].current_leader().await.expect("leader id");
        let leader_idx = (leader_id - 1) as usize;
        let follower_idx = (leader_idx + 1) % nodes.len();

        nodes[leader_idx]
            .execute_async(
                "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL) PARTITION BY RANGE (id)",
            )
            .await
            .expect("create outbox");
        nodes[leader_idx]
            .execute_async(
                "CREATE TABLE outbox_p0 PARTITION OF outbox FOR VALUES FROM (0) TO (1000)",
            )
            .await
            .expect("create outbox_p0");
        nodes[leader_idx]
            .execute_async(
                "CREATE TABLE outbox_p1 PARTITION OF outbox FOR VALUES FROM (1000) TO (2000)",
            )
            .await
            .expect("create outbox_p1");
        nodes[leader_idx]
            .execute_async("CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)")
            .await
            .expect("create idx_outbox_poll");

        let leader_rows = vec![
            OutboxRow {
                id: 1,
                shard_key: 0,
                txid: 10,
                payload: "lead-1".to_string(),
            },
            OutboxRow {
                id: 1001,
                shard_key: 0,
                txid: 11,
                payload: "lead-2".to_string(),
            },
        ];
        let follower_rows = vec![
            OutboxRow {
                id: 2,
                shard_key: 0,
                txid: 12,
                payload: "foll-1".to_string(),
            },
            OutboxRow {
                id: 1002,
                shard_key: 1,
                txid: 13,
                payload: "foll-2".to_string(),
            },
        ];

        assert_eq!(
            nodes[leader_idx]
                .append_binary_batch_async(BinaryAppendBatch {
                    table: "outbox".to_string(),
                    rows: leader_rows.iter().map(OutboxRow::to_binary_row).collect(),
                })
                .await
                .expect("leader binary batch"),
            2
        );
        assert_eq!(
            nodes[follower_idx]
                .append_binary_batch_async(BinaryAppendBatch {
                    table: "outbox".to_string(),
                    rows: follower_rows.iter().map(OutboxRow::to_binary_row).collect(),
                })
                .await
                .expect("follower binary batch"),
            2
        );

        let expected_shard0 = vec![
            leader_rows[0].to_binary_row(),
            leader_rows[1].to_binary_row(),
            follower_rows[0].to_binary_row(),
        ];
        let fetch_shard0 = BinaryIndexFetch {
            table: "outbox".to_string(),
            index_name: "idx_outbox_poll".to_string(),
            prefix_values: vec![SqlValue::Int(0)],
            after_cursor: Vec::new(),
            limit: 10,
        };
        for node in &nodes {
            let actual = node
                .fetch_binary_indexed_async(fetch_shard0.clone(), ReadConsistency::Linearizable)
                .await
                .expect("fetch shard0");
            assert_eq!(actual, expected_shard0);
        }

        let mut addrs = Vec::new();
        for (idx, node) in nodes.iter().enumerate() {
            node.checkpoint_local_state().await.expect("checkpoint");
            node.verify_local_storage().expect("verify before restart");
            assert_eq!(count_local_wal_segments(&dirs[idx].path().join("state")), 0);
            addrs.push(node.http_addr());
        }

        for node in nodes {
            node.shutdown().await.expect("shutdown node");
        }

        let mut reopened = Vec::new();
        for (idx, dir) in dirs.iter().enumerate() {
            let cfg = single_wal_raft_config((idx + 1) as u64, addrs[idx], durability);
            let node = RaftSqlDatabase::open(dir.path(), cfg)
                .await
                .expect("reopen raft node");
            reopened.push(node);
        }

        for node in &reopened {
            node.wait_for_leader(Duration::from_secs(5))
                .await
                .expect("wait leader after reopen");
        }

        for (idx, node) in reopened.iter().enumerate() {
            let actual = node
                .fetch_binary_indexed_async(fetch_shard0.clone(), ReadConsistency::Linearizable)
                .await
                .expect("fetch shard0 after reopen");
            assert_eq!(actual, expected_shard0);
            node.verify_local_storage().expect("verify after reopen");
            assert_eq!(count_local_wal_segments(&dirs[idx].path().join("state")), 0);
        }

        for node in reopened {
            node.shutdown().await.expect("final shutdown");
        }
    }
}

#[test]
fn async_checkpoint_flags_default_fail_closed() {
    assert!(!AsyncCheckpointConfig::default().enabled);
    assert!(!SingleWalApplyConfig::default().async_checkpoint.enabled);
    assert!(!CfLsmConfig::default().async_checkpoint.enabled);

    let bad_single_wal = SingleWalApplyConfig::default()
        .with_async_checkpoint(AsyncCheckpointConfig::enabled());
    assert!(matches!(
        bad_single_wal.validate(),
        Err(DBError::StorageError(_))
    ));

    let bad_lsm = CfLsmConfig {
        async_checkpoint: AsyncCheckpointConfig::enabled(),
        ..CfLsmConfig::default()
    };
    assert!(matches!(bad_lsm.validate(), Err(DBError::StorageError(_))));

    let bad_pending = CfLsmConfig {
        external_wal: ExternalWalConfig::enabled(),
        async_checkpoint: AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(0),
        ..CfLsmConfig::default()
    };
    assert!(matches!(
        bad_pending.validate(),
        Err(DBError::StorageError(_))
    ));
}

#[hegel::test(prop_settings(24))]
fn async_checkpoint_cf_lsm_differential_model(tc: TestCase) {
    let dir = TempDir::new().expect("tempdir");
    let cfg = CfLsmConfig {
        memtable_size_threshold: 64,
        external_wal: ExternalWalConfig::enabled(),
        async_checkpoint: AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(2),
        ..tight_lsm_config()
    };
    let mut store = CfLsmStore::open(dir.path(), cfg.clone()).expect("open store");
    let mut live_model: BTreeMap<u64, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
    live_model.insert(CATALOG_CF_ID, BTreeMap::new());
    let mut persisted_model = live_model.clone();
    let mut last_scheduled_model: Option<BTreeMap<u64, BTreeMap<Vec<u8>, Vec<u8>>>> = None;
    let mut next_cf = 1u64;

    let steps = tc.draw(gs::integers::<usize>().min_value(8).max_value(28));
    for step in 0..steps {
        let op = tc.draw(gs::integers::<u8>().min_value(0).max_value(7));
        match op {
            0 | 1 => {
                let cf_ids: Vec<u64> = live_model.keys().copied().collect();
                let cf_idx = tc.draw(gs::integers::<usize>().max_value(cf_ids.len() - 1));
                let cf_id = cf_ids[cf_idx];
                let key = vec![b'k', tc.draw(gs::integers::<u8>().min_value(0).max_value(12))];
                let val_len = tc.draw(gs::integers::<usize>().min_value(1).max_value(48));
                let fill = tc.draw(gs::integers::<u8>());
                let val = vec![fill; val_len];
                let mut txn = store.begin_txn();
                txn.put(cf_id, key.clone(), val.clone());
                store.commit(txn).expect("put");
                live_model.entry(cf_id).or_default().insert(key, val);
            }
            2 => {
                let cf_ids: Vec<u64> = live_model.keys().copied().collect();
                let cf_idx = tc.draw(gs::integers::<usize>().max_value(cf_ids.len() - 1));
                let cf_id = cf_ids[cf_idx];
                let key = vec![b'k', tc.draw(gs::integers::<u8>().min_value(0).max_value(12))];
                let mut txn = store.begin_txn();
                txn.delete(cf_id, key.clone());
                store.commit(txn).expect("delete");
                if let Some(map) = live_model.get_mut(&cf_id) {
                    map.remove(&key);
                }
            }
            3 => {
                if live_model.len() < 5 {
                    let cf_id = next_cf;
                    next_cf += 1;
                    let mut txn = store.begin_txn();
                    txn.create_cf(cf_id);
                    store.commit(txn).expect("create cf");
                    live_model.insert(cf_id, BTreeMap::new());
                }
            }
            4 => {
                let user_cfs: Vec<u64> = live_model
                    .keys()
                    .copied()
                    .filter(|&id| id != CATALOG_CF_ID)
                    .collect();
                if !user_cfs.is_empty() {
                    let cf_idx = tc.draw(gs::integers::<usize>().max_value(user_cfs.len() - 1));
                    let cf_id = user_cfs[cf_idx];
                    let mut txn = store.begin_txn();
                    txn.drop_cf(cf_id);
                    store.commit(txn).expect("drop cf");
                    live_model.remove(&cf_id);
                }
            }
            5 => {
                let meta_val = format!("step-{step}").into_bytes();
                let pending = store
                    .schedule_async_checkpoint_all_cfs(Some((b"meta", &meta_val)))
                    .expect("schedule async checkpoint");
                live_model
                    .entry(CATALOG_CF_ID)
                    .or_default()
                    .insert(b"meta".to_vec(), meta_val);
                last_scheduled_model = Some(live_model.clone());
                if pending >= 2 {
                    store
                        .wait_for_pending_checkpoints_below(2)
                        .expect("wait pending");
                }
            }
            6 => {
                store.wait_for_background_maintenance().expect("drain");
                store
                    .checkpoint_all_cfs(None)
                    .expect("sync checkpoint");
                persisted_model = live_model.clone();
                last_scheduled_model = None;
            }
            _ => {
                store.wait_for_background_maintenance().expect("drain");
                if let Some(snap) = last_scheduled_model.take() {
                    persisted_model = snap;
                }
                drop(store);
                store = CfLsmStore::open(dir.path(), cfg.clone()).expect("crash reopen");
                live_model = persisted_model.clone();
            }
        }

        let cf_ids: Vec<u64> = live_model.keys().copied().collect();
        for cf_id in cf_ids {
            let expected: Vec<(Vec<u8>, Vec<u8>)> = live_model[&cf_id]
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let actual = store
                .scan_range_limit(
                    None,
                    cf_id,
                    std::ops::Bound::Unbounded,
                    std::ops::Bound::Unbounded,
                    Some(100),
                )
                .expect("scan_range_limit");
            assert_eq!(actual, expected);
            for (k, v) in &expected {
                assert_eq!(store.get(None, cf_id, k).expect("get"), Some(v.clone()));
            }
        }
    }

    store
        .wait_for_background_maintenance()
        .expect("final drain");
    let _ = store.verify_all().expect("verify all");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_async_checkpoint_concurrent_io_and_crash_reopen() {
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();
    let mut addrs = Vec::new();

    for node_id in 1u64..=3 {
        let dir = TempDir::new().expect("tempdir");
        let cfg = RaftSqlConfig {
            enabled: true,
            node_id,
            http_bind: reserve_test_addr(),
            peers: Vec::new(),
            lsm: CfLsmConfig {
                memtable_size_threshold: 1024,
                ..CfLsmConfig::default()
            },
            wal: RaftWalConfig::enabled().with_durability(DurabilityMode::QuorumMemory),
            single_wal_apply: SingleWalApplyConfig::enabled().with_async_checkpoint(
                AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(2),
            ),
            secondary_indexes: SecondaryIndexConfig::enabled(),
            binary_batch: BinaryBatchConfig::enabled(),
            election_timeout_min_ms: 120,
            election_timeout_max_ms: 240,
            heartbeat_interval_ms: 40,
            ..RaftSqlConfig::default()
        };
        let node = RaftSqlDatabase::open(dir.path(), cfg)
            .await
            .expect("open node");
        let addr = node.http_addr();
        members.insert(node_id, addr.to_string());
        addrs.push(addr);
        dirs.push(dir);
        nodes.push(node);
    }

    nodes[0]
        .initialize_cluster(members.clone())
        .await
        .expect("init cluster");
    for node in &nodes {
        node.wait_for_leader(Duration::from_secs(5))
            .await
            .expect("wait leader");
    }

    let leader_id = nodes[0].current_leader().await.expect("leader id");
    let leader_idx = (leader_id - 1) as usize;
    let follower_idx = (leader_idx + 1) % nodes.len();

    nodes[leader_idx]
        .execute_async(
            "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL)",
        )
        .await
        .expect("create outbox");
    nodes[leader_idx]
        .execute_async("CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)")
        .await
        .expect("create index");

    let ddl_applied = nodes[leader_idx]
        .metrics()
        .last_applied
        .map(|id| id.index)
        .expect("ddl applied");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if nodes[follower_idx]
            .metrics()
            .last_applied
            .is_some_and(|id| id.index >= ddl_applied)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "follower timed out applying DDL"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let payload = "z".repeat(128);
    let mut expected_ids = Vec::new();
    for batch in 0..16i64 {
        let mut rows = Vec::new();
        for off in 0..4i64 {
            let id = batch * 4 + off + 1;
            expected_ids.push(id);
            rows.push(BinaryRow {
                values: vec![
                    SqlValue::BigInt(id),
                    SqlValue::Int(0),
                    SqlValue::BigInt(id),
                    SqlValue::Text(payload.clone()),
                ],
            });
        }
        let write_fut = nodes[leader_idx].append_binary_batch_async(BinaryAppendBatch {
            table: "outbox".to_string(),
            rows,
        });
        let read_fut = nodes[follower_idx].fetch_binary_indexed_async(
            BinaryIndexFetch {
                table: "outbox".to_string(),
                index_name: "idx_outbox_poll".to_string(),
                prefix_values: vec![SqlValue::Int(0)],
                after_cursor: Vec::new(),
                limit: 16,
            },
            ReadConsistency::LocalStale,
        );
        let (written, read_rows) = tokio::join!(write_fut, read_fut);
        assert_eq!(written.expect("append"), 4);
        let _ = read_rows.expect("concurrent local fetch");
    }

    assert!(
        nodes[leader_idx]
            .storage_background_metrics()
            .expect("bg metrics")
            .flushes
            > 0
    );

    nodes[leader_idx]
        .execute_async(
            "CREATE TABLE sentinel (id BIGINT PRIMARY KEY, tag TEXT NOT NULL)",
        )
        .await
        .expect("ddl barrier");
    nodes[leader_idx]
        .execute_async("INSERT INTO sentinel (id, tag) VALUES (1, 'ok')")
        .await
        .expect("insert sentinel");

    for node in nodes {
        node.shutdown().await.expect("shutdown");
    }

    let mut reopened = Vec::new();
    for (idx, dir) in dirs.iter().enumerate() {
        let cfg = RaftSqlConfig {
            enabled: true,
            node_id: (idx + 1) as u64,
            http_bind: addrs[idx],
            peers: members.iter().map(|(id, a)| (*id, a.clone())).collect(),
            lsm: CfLsmConfig {
                memtable_size_threshold: 1024,
                ..CfLsmConfig::default()
            },
            wal: RaftWalConfig::enabled().with_durability(DurabilityMode::QuorumMemory),
            single_wal_apply: SingleWalApplyConfig::enabled().with_async_checkpoint(
                AsyncCheckpointConfig::enabled().with_max_pending_checkpoints(2),
            ),
            secondary_indexes: SecondaryIndexConfig::enabled(),
            binary_batch: BinaryBatchConfig::enabled(),
            election_timeout_min_ms: 120,
            election_timeout_max_ms: 240,
            heartbeat_interval_ms: 40,
            ..RaftSqlConfig::default()
        };
        reopened.push(RaftSqlDatabase::open(dir.path(), cfg).await.expect("reopen"));
    }

    for node in &reopened {
        node.wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader after reopen");
    }

    for node in &reopened {
        let fetched = node
            .fetch_binary_indexed_async(
                BinaryIndexFetch {
                    table: "outbox".to_string(),
                    index_name: "idx_outbox_poll".to_string(),
                    prefix_values: vec![SqlValue::Int(0)],
                    after_cursor: Vec::new(),
                    limit: 100,
                },
                ReadConsistency::Linearizable,
            )
            .await
            .expect("fetch all after reopen");
        let got_ids: Vec<i64> = fetched
            .into_iter()
            .filter_map(|r| match r.values.first() {
                Some(SqlValue::BigInt(id)) => Some(*id),
                _ => None,
            })
            .collect();
        assert_eq!(got_ids, expected_ids);
        let sentinel = node
            .execute_with_consistency(
                "SELECT tag FROM sentinel WHERE id = 1",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("sentinel query");
        assert!(matches!(sentinel, QueryResult::Rows { rows, .. } if rows.len() == 1));
        node.verify_local_storage().expect("verify storage");
    }

    for node in reopened {
        node.shutdown().await.expect("final shutdown");
    }
}
