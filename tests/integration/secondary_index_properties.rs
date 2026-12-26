use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use ceredb::sql::ScanAccess;
use ceredb::storage::cf_lsm::{CfLsmConfig, ExternalWalConfig};
use ceredb::storage::raft_wal::{DurabilityMode, RaftWalConfig};
use ceredb::{
    BinaryAppendBatch, BinaryBatchConfig, BinaryIndexFetch, BinaryRow, QueryResult, RaftSqlConfig,
    RaftSqlDatabase, ReadConsistency, SecondaryIndexConfig, SingleWalApplyConfig, SqlConfig,
    SqlDatabase, SqlValue,
};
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_single_wal_crash_recovery_and_quorum_mem_invariants() {
    for durability in [DurabilityMode::Fsync, DurabilityMode::QuorumMemory] {
        let mut dirs = Vec::new();
        let mut nodes = Vec::new();
        let mut members = BTreeMap::new();

        for node_id in 1u64..=3 {
            let dir = TempDir::new().expect("node tempdir");
            let cfg = single_wal_raft_config(
                node_id,
                SocketAddr::from(([127, 0, 0, 1], 0)),
                durability,
            );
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
