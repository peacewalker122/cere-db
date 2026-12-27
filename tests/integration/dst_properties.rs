use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use ceredb::error::DBError;
use ceredb::{
    AsyncCheckpointConfig, BackgroundMaintenanceConfig, BinaryAppendBatch, BinaryIndexFetch,
    BinaryRow, BlockCacheMetrics, CrashFault, QueryResult, RaftWalConfig, ReadConsistency,
    SimCluster, SimClusterConfig, SimConfig, SimFaultConfig, SimWorld, SqlValue,
};
use hegel::generators as gs;
use hegel::{HealthCheck, Settings, TestCase};
use tempfile::TempDir;

const OUTBOX_DDL: &str = "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL)";
const OUTBOX_INDEX_DDL: &str = "CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)";
const OUTBOX_SELECT_SQL: &str =
    "SELECT id, shard_key, txid, payload FROM outbox ORDER BY id ASC";

fn prop_settings(cases: u64) -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(cases),
    }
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
            SqlValue::Int(self.shard_key),
            SqlValue::BigInt(self.txid),
            SqlValue::Text(self.payload.clone()),
        ]
    }
}

fn fetch_all_for_shard(
    cluster: &mut SimCluster,
    node_id: u64,
    shard_key: i32,
    consistency: ReadConsistency,
) -> Result<Vec<BinaryRow>, DBError> {
    cluster.fetch_binary_indexed(
        node_id,
        BinaryIndexFetch {
            table: "outbox".to_string(),
            index_name: "idx_outbox_poll".to_string(),
            prefix_values: vec![SqlValue::Int(shard_key)],
            after_cursor: Vec::new(),
            limit: 10_000,
        },
        consistency,
    )
}

fn sql_rows_to_map(res: &QueryResult) -> BTreeMap<i64, Vec<SqlValue>> {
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

fn assert_binary_matches_sql(sql_map: &BTreeMap<i64, Vec<SqlValue>>, shard_rows: &[(i32, Vec<BinaryRow>)]) {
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

fn has_sstable_files(dir: &Path) -> bool {
    if !dir.exists() {
        return false;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() && has_sstable_files(&path) {
            return true;
        }
        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("dat") {
            return true;
        }
    }
    false
}

fn step_background_until_idle(cluster: &SimCluster, max_rounds: usize) {
    for _ in 0..max_rounds {
        if cluster.step_all_background_once().expect("step bg") == 0 {
            break;
        }
    }
}

fn wait_for_convergence(cluster: &mut SimCluster, max_rounds: usize) -> QueryResult {
    let ids = cluster.node_ids();
    for _ in 0..max_rounds {
        let _ = cluster.step_all_background_once();
        cluster.advance_virtual_ms(50).expect("advance convergence");
        let Some(leader) = cluster.current_leader() else {
            continue;
        };
        let Ok(leader_res) =
            cluster.execute_sql(leader, OUTBOX_SELECT_SQL, ReadConsistency::Linearizable)
        else {
            continue;
        };
        let mut all_match = true;
        for &id in &ids {
            match cluster.execute_sql(id, OUTBOX_SELECT_SQL, ReadConsistency::LocalStale) {
                Ok(res) if res == leader_res => {}
                _ => {
                    all_match = false;
                    break;
                }
            }
        }
        if all_match {
            return leader_res;
        }
    }
    panic!("cluster did not converge across all nodes within {max_rounds} rounds");
}

fn setup_outbox_schema(cluster: &mut SimCluster, leader: u64) {
    cluster
        .execute_sql(leader, OUTBOX_DDL, ReadConsistency::Linearizable)
        .expect("create outbox");
    cluster
        .execute_sql(leader, OUTBOX_INDEX_DDL, ReadConsistency::Linearizable)
        .expect("create outbox index");
}

#[derive(Debug, Clone)]
enum ChaosStep {
    AppendBinary {
        target_idx: usize,
        count: usize,
        shard_seed: u8,
        txid_step: i64,
    },
    SqlInsert {
        target_idx: usize,
        shard_key: i32,
        txid_step: i64,
    },
    SqlUpdate {
        target_idx: usize,
        pick_idx: usize,
        shard_key: i32,
        txid_step: i64,
    },
    SqlDelete {
        target_idx: usize,
        pick_idx: usize,
    },
    StepBackground,
    IsolateNode {
        pick_idx: usize,
    },
    HealNetwork,
    CrashNode {
        pick_idx: usize,
        torn_bytes: Option<usize>,
    },
    RestartAllCrashed,
    FetchRead {
        target_idx: usize,
        shard_key: i32,
        linearizable: bool,
    },
    TriggerSnapshot,
}

fn chaos_step_gen() -> impl hegel::PrintableGenerator<ChaosStep> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(10)) {
            0 | 1 => ChaosStep::AppendBinary {
                target_idx: tc.draw(gs::integers::<usize>().max_value(10)),
                count: tc.draw(gs::integers::<usize>().min_value(1).max_value(3)),
                shard_seed: tc.draw(gs::integers::<u8>().max_value(15)),
                txid_step: tc.draw(gs::integers::<i64>().min_value(1).max_value(4)),
            },
            2 => ChaosStep::SqlInsert {
                target_idx: tc.draw(gs::integers::<usize>().max_value(10)),
                shard_key: tc.draw(gs::integers::<i32>().min_value(0).max_value(1)),
                txid_step: tc.draw(gs::integers::<i64>().min_value(1).max_value(4)),
            },
            3 => ChaosStep::SqlUpdate {
                target_idx: tc.draw(gs::integers::<usize>().max_value(10)),
                pick_idx: tc.draw(gs::integers::<usize>().max_value(64)),
                shard_key: tc.draw(gs::integers::<i32>().min_value(0).max_value(1)),
                txid_step: tc.draw(gs::integers::<i64>().min_value(1).max_value(4)),
            },
            4 => ChaosStep::SqlDelete {
                target_idx: tc.draw(gs::integers::<usize>().max_value(10)),
                pick_idx: tc.draw(gs::integers::<usize>().max_value(64)),
            },
            5 => ChaosStep::StepBackground,
            6 => ChaosStep::IsolateNode {
                pick_idx: tc.draw(gs::integers::<usize>().max_value(2)),
            },
            7 => ChaosStep::HealNetwork,
            8 => {
                let torn = if tc.draw(gs::booleans()) {
                    Some(tc.draw(gs::integers::<usize>().min_value(1).max_value(32)))
                } else {
                    None
                };
                ChaosStep::CrashNode {
                    pick_idx: tc.draw(gs::integers::<usize>().max_value(2)),
                    torn_bytes: torn,
                }
            }
            9 => ChaosStep::RestartAllCrashed,
            _ => {
                if tc.draw(gs::booleans()) {
                    ChaosStep::FetchRead {
                        target_idx: tc.draw(gs::integers::<usize>().max_value(10)),
                        shard_key: tc.draw(gs::integers::<i32>().min_value(0).max_value(1)),
                        linearizable: tc.draw(gs::booleans()),
                    }
                } else {
                    ChaosStep::TriggerSnapshot
                }
            }
        }
    })
}

fn append_with_retry(
    cluster: &mut SimCluster,
    preferred_node: u64,
    fallback_node: u64,
    batch: BinaryAppendBatch,
) {
    let mut nodes = [preferred_node, fallback_node];
    for attempt in 0..20 {
        let target = nodes[attempt % nodes.len()];
        if cluster.append_binary_batch(target, batch.clone()).is_ok() {
            return;
        }
        cluster.advance_virtual_ms(20).expect("advance retry");
        if let Some(leader) = cluster.current_leader() {
            nodes[0] = leader;
        }
    }
    panic!("append_binary_batch failed after retries");
}

fn run_fixed_chaos_scenario(
    seed: u64,
) -> (u64, u64, QueryResult, Vec<BinaryRow>, BlockCacheMetrics) {
    let dir = TempDir::new().expect("tempdir");
    let sim_cfg = SimConfig::enabled(seed)
        .with_max_steps(400_000)
        .with_max_virtual_time_ms(300_000);
    let cluster_cfg = SimClusterConfig {
        node_count: 3,
        faults: SimFaultConfig::reliable(),
        memtable_size_threshold: 256,
        ..SimClusterConfig::default()
    };
    let mut cluster = SimCluster::start(dir.path(), sim_cfg, cluster_cfg).expect("start");
    let leader = cluster.wait_for_leader(2_000).expect("leader");
    setup_outbox_schema(&mut cluster, leader);

    let chaos_faults = SimFaultConfig {
        min_latency_ms: 1,
        max_latency_ms: 12,
        drop_rate_ppm: 40_000,
        corrupt_rate_ppm: 20_000,
        rpc_timeout_ms: 400,
        ..SimFaultConfig::reliable()
    };
    cluster.set_fault_config(chaos_faults);

    let follower = cluster
        .node_ids()
        .into_iter()
        .find(|&id| id != leader)
        .expect("follower");
    let other_follower = cluster
        .node_ids()
        .into_iter()
        .find(|&id| id != leader && id != follower)
        .expect("other follower");

    let mut next_id = 1i64;
    let mut next_txid = 1i64;
    for i in 0..4 {
        let mut rows = Vec::new();
        for _ in 0..2 {
            rows.push(
                OutboxRow {
                    id: next_id,
                    shard_key: (next_id % 2) as i32,
                    txid: next_txid,
                    payload: format!("f{next_id}"),
                }
                .to_binary_row(),
            );
            next_id += 1;
            next_txid += 1;
        }
        let primary = if i % 2 == 0 { leader } else { follower };
        let backup = if i % 2 == 0 { follower } else { leader };
        append_with_retry(
            &mut cluster,
            primary,
            backup,
            BinaryAppendBatch {
                table: "outbox".to_string(),
                rows,
            },
        );
    }

    let _ = cluster.step_all_background_once().expect("step bg");
    cluster.isolate_node(other_follower);

    let quorum_rows = vec![
        OutboxRow {
            id: next_id,
            shard_key: 0,
            txid: next_txid,
            payload: "q1".to_string(),
        }
        .to_binary_row(),
        OutboxRow {
            id: next_id + 1,
            shard_key: 1,
            txid: next_txid + 1,
            payload: "q2".to_string(),
        }
        .to_binary_row(),
    ];
    append_with_retry(
        &mut cluster,
        leader,
        follower,
        BinaryAppendBatch {
            table: "outbox".to_string(),
            rows: quorum_rows,
        },
    );

    cluster
        .crash_node(other_follower, CrashFault::TornRaftWalTail { extra_bytes: 17 })
        .expect("crash");
    cluster.restart_node(other_follower).expect("restart");
    cluster.heal_network();
    cluster.set_fault_config(SimFaultConfig::reliable());
    let _ = cluster.wait_for_leader(2_000).expect("leader after heal");
    let sql_rows = wait_for_convergence(&mut cluster, 40);
    let mut bin_rows = fetch_all_for_shard(&mut cluster, 1, 0, ReadConsistency::Linearizable)
        .expect("fetch shard 0");
    bin_rows.extend(
        fetch_all_for_shard(&mut cluster, 1, 1, ReadConsistency::Linearizable)
            .expect("fetch shard 1"),
    );

    let cache_metrics = cluster.block_cache_metrics(1).expect("cache metrics");
    let trace_hash = cluster.trace_hash();
    let now_ns = cluster.now_ns();
    cluster.shutdown_all().expect("shutdown");
    (trace_hash, now_ns, sql_rows, bin_rows, cache_metrics)
}

#[test]
fn dst_sim_config_and_manual_step_fail_closed() {
    assert!(!SimConfig::default().enabled);
    assert!(matches!(
        SimWorld::new(SimConfig::default()),
        Err(DBError::StorageError(_))
    ));
    assert!(matches!(
        SimConfig::enabled(1).with_max_steps(0).validate(),
        Err(DBError::StorageError(_))
    ));
    assert!(matches!(
        SimConfig::enabled(1)
            .with_max_virtual_time_ms(0)
            .validate(),
        Err(DBError::StorageError(_))
    ));
    assert!(!BackgroundMaintenanceConfig::default().manual_step);
    assert!(!AsyncCheckpointConfig::default().manual_step);
    assert!(!RaftWalConfig::default().inline_blocking);

    let dir = TempDir::new().expect("tempdir");
    assert!(matches!(
        SimCluster::start(dir.path(), SimConfig::default(), SimClusterConfig::default()),
        Err(DBError::StorageError(_))
    ));
}

#[test]
fn dst_same_seed_replays_identical_trace_and_state() {
    let first = run_fixed_chaos_scenario(20261227);
    let second = run_fixed_chaos_scenario(20261227);
    assert_eq!(first.0, second.0);
    assert_eq!(first.1, second.1);
    assert_eq!(first.2, second.2);
    assert_eq!(first.3, second.3);
    assert_eq!(first.4, second.4);
}

#[hegel::test(prop_settings(16))]
fn dst_three_node_chaos_linearizability_and_convergence(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let drop_rate_ppm = tc.draw(gs::integers::<u32>().min_value(0).max_value(50_000));
    let corrupt_rate_ppm = tc.draw(gs::integers::<u32>().min_value(0).max_value(25_000));
    let schedule = tc.draw(gs::vecs(chaos_step_gen()).min_size(10).max_size(24));

    let dir = TempDir::new().expect("tempdir");
    let sim_cfg = SimConfig::enabled(seed)
        .with_max_steps(800_000)
        .with_max_virtual_time_ms(600_000);
    let cluster_cfg = SimClusterConfig {
        node_count: 3,
        faults: SimFaultConfig::reliable(),
        memtable_size_threshold: 256,
        snapshot_logs_since_last: 12,
        op_timeout_ms: 1_000,
        ..SimClusterConfig::default()
    };
    let mut cluster = SimCluster::start(dir.path(), sim_cfg, cluster_cfg).expect("start");
    let leader = cluster.wait_for_leader(3_000).expect("initial leader");
    setup_outbox_schema(&mut cluster, leader);

    cluster.set_fault_config(SimFaultConfig {
        min_latency_ms: 1,
        max_latency_ms: 15,
        drop_rate_ppm,
        corrupt_rate_ppm,
        rpc_timeout_ms: 400,
        ..SimFaultConfig::reliable()
    });

    let all_ids = cluster.node_ids();
    let mut live_nodes: BTreeSet<u64> = all_ids.iter().copied().collect();
    let mut isolated_node: Option<u64> = None;
    let mut confirmed: BTreeMap<i64, OutboxRow> = BTreeMap::new();
    let mut ambiguous_ids: BTreeSet<i64> = BTreeSet::new();
    let mut next_id = 1i64;
    let mut next_txid = 1i64;

    for step in schedule {
        cluster.observe_election_safety().expect("election safety");
        let live_vec: Vec<u64> = live_nodes.iter().copied().collect();

        match step {
            ChaosStep::AppendBinary {
                target_idx,
                count,
                shard_seed,
                txid_step,
            } => {
                let target = live_vec[target_idx % live_vec.len()];
                let mut model_rows = Vec::with_capacity(count);
                let mut bin_rows = Vec::with_capacity(count);
                let mut touched_ids = Vec::with_capacity(count);
                for i in 0..count {
                    let id = next_id;
                    next_id += 1;
                    let txid = next_txid;
                    next_txid += txid_step;
                    let shard_key = ((shard_seed as usize + i) % 2) as i32;
                    let row = OutboxRow {
                        id,
                        shard_key,
                        txid,
                        payload: format!("b{id}"),
                    };
                    touched_ids.push(id);
                    bin_rows.push(row.to_binary_row());
                    model_rows.push(row);
                }
                let batch = BinaryAppendBatch {
                    table: "outbox".to_string(),
                    rows: bin_rows,
                };
                match cluster.append_binary_batch(target, batch) {
                    Ok(_) => {
                        for row in model_rows {
                            confirmed.insert(row.id, row);
                        }
                    }
                    Err(_) => {
                        for id in touched_ids {
                            ambiguous_ids.insert(id);
                        }
                    }
                }
            }
            ChaosStep::SqlInsert {
                target_idx,
                shard_key,
                txid_step,
            } => {
                let target = live_vec[target_idx % live_vec.len()];
                let id = next_id;
                next_id += 1;
                let txid = next_txid;
                next_txid += txid_step;
                let payload = format!("s{id}");
                let sql = format!(
                    "INSERT INTO outbox (id, shard_key, txid, payload) VALUES ({id}, {shard_key}, {txid}, '{payload}')"
                );
                match cluster.execute_sql(target, &sql, ReadConsistency::Linearizable) {
                    Ok(QueryResult::AffectedRows(1)) => {
                        confirmed.insert(
                            id,
                            OutboxRow {
                                id,
                                shard_key,
                                txid,
                                payload,
                            },
                        );
                    }
                    Ok(_) | Err(_) => {
                        ambiguous_ids.insert(id);
                    }
                }
            }
            ChaosStep::SqlUpdate {
                target_idx,
                pick_idx,
                shard_key,
                txid_step,
            } => {
                let candidates: Vec<i64> = confirmed
                    .keys()
                    .copied()
                    .filter(|id| !ambiguous_ids.contains(id))
                    .collect();
                if let Some(&id) = candidates.get(pick_idx % candidates.len().max(1)) {
                    let target = live_vec[target_idx % live_vec.len()];
                    let txid = next_txid;
                    next_txid += txid_step;
                    let payload = format!("u{id}_{txid}");
                    let sql = format!(
                        "UPDATE outbox SET shard_key = {shard_key}, txid = {txid}, payload = '{payload}' WHERE id = {id}"
                    );
                    match cluster.execute_sql(target, &sql, ReadConsistency::Linearizable) {
                        Ok(QueryResult::AffectedRows(1)) => {
                            confirmed.insert(
                                id,
                                OutboxRow {
                                    id,
                                    shard_key,
                                    txid,
                                    payload,
                                },
                            );
                        }
                        Ok(_) | Err(_) => {
                            ambiguous_ids.insert(id);
                        }
                    }
                }
            }
            ChaosStep::SqlDelete {
                target_idx,
                pick_idx,
            } => {
                let candidates: Vec<i64> = confirmed
                    .keys()
                    .copied()
                    .filter(|id| !ambiguous_ids.contains(id))
                    .collect();
                if let Some(&id) = candidates.get(pick_idx % candidates.len().max(1)) {
                    let target = live_vec[target_idx % live_vec.len()];
                    let sql = format!("DELETE FROM outbox WHERE id = {id}");
                    match cluster.execute_sql(target, &sql, ReadConsistency::Linearizable) {
                        Ok(QueryResult::AffectedRows(1)) => {
                            confirmed.remove(&id);
                        }
                        Ok(_) | Err(_) => {
                            ambiguous_ids.insert(id);
                        }
                    }
                }
            }
            ChaosStep::StepBackground => {
                let _ = cluster.step_all_background_once();
            }
            ChaosStep::IsolateNode { pick_idx } => {
                if live_nodes.len() == 3 && isolated_node.is_none() {
                    let victim = all_ids[pick_idx % all_ids.len()];
                    cluster.isolate_node(victim);
                    isolated_node = Some(victim);
                }
            }
            ChaosStep::HealNetwork => {
                cluster.heal_network();
                isolated_node = None;
            }
            ChaosStep::CrashNode {
                pick_idx,
                torn_bytes,
            } => {
                if live_nodes.len() > 2 {
                    let victim = live_vec[pick_idx % live_vec.len()];
                    let fault = match torn_bytes {
                        Some(extra_bytes) => CrashFault::TornRaftWalTail { extra_bytes },
                        None => CrashFault::CleanDrop,
                    };
                    cluster.crash_node(victim, fault).expect("crash node");
                    live_nodes.remove(&victim);
                }
            }
            ChaosStep::RestartAllCrashed => {
                for &id in &all_ids {
                    if !live_nodes.contains(&id) {
                        cluster.restart_node(id).expect("restart node");
                        live_nodes.insert(id);
                    }
                }
            }
            ChaosStep::FetchRead {
                target_idx,
                shard_key,
                linearizable,
            } => {
                let target = live_vec[target_idx % live_vec.len()];
                let consistency = if linearizable {
                    ReadConsistency::Linearizable
                } else {
                    ReadConsistency::LocalStale
                };
                let _ = fetch_all_for_shard(&mut cluster, target, shard_key, consistency);
            }
            ChaosStep::TriggerSnapshot => {
                if let Some(leader_id) = cluster.current_leader()
                    && live_nodes.contains(&leader_id)
                {
                    let _ = cluster.trigger_snapshot(leader_id);
                }
            }
        }

        cluster.advance_virtual_ms(10).expect("advance step");
        cluster.observe_election_safety().expect("election safety");
    }

    for &id in &all_ids {
        if !live_nodes.contains(&id) {
            cluster.restart_node(id).expect("final restart");
            live_nodes.insert(id);
        }
    }
    cluster.heal_network();
    cluster.set_fault_config(SimFaultConfig::reliable());
    step_background_until_idle(&cluster, 8);
    cluster.advance_virtual_ms(500).expect("settle heal");
    let _ = cluster.wait_for_leader(5_000).expect("final leader");
    let canonical_sql = wait_for_convergence(&mut cluster, 80);
    let canonical_map = sql_rows_to_map(&canonical_sql);

    let mut canonical_shards = Vec::new();
    for shard_key in [0i32, 1i32] {
        let rows = fetch_all_for_shard(&mut cluster, 1, shard_key, ReadConsistency::Linearizable)
            .expect("canonical index fetch");
        canonical_shards.push((shard_key, rows));
    }
    assert_binary_matches_sql(&canonical_map, &canonical_shards);

    for &id in &all_ids {
        let sql_res = cluster
            .execute_sql(id, OUTBOX_SELECT_SQL, ReadConsistency::Linearizable)
            .expect("final sql read");
        assert_eq!(sql_res, canonical_sql);

        let mut node_shards = Vec::new();
        for shard_key in [0i32, 1i32] {
            let rows = fetch_all_for_shard(&mut cluster, id, shard_key, ReadConsistency::Linearizable)
                .expect("node index fetch");
            node_shards.push((shard_key, rows));
        }
        assert_eq!(node_shards, canonical_shards);
        assert_binary_matches_sql(&sql_rows_to_map(&sql_res), &node_shards);

        cluster.verify_node_storage(id).expect("verify node storage");
        assert_eq!(cluster.local_wal_segment_count(id).expect("wal count"), 0);
        let cache = cluster.block_cache_metrics(id).expect("cache metrics");
        assert!(cache.bytes_used <= cache.capacity_bytes);
    }

    for id in 1..next_id {
        if ambiguous_ids.contains(&id) {
            continue;
        }
        let expected = confirmed.get(&id).map(OutboxRow::to_sql_row);
        assert_eq!(canonical_map.get(&id), expected.as_ref());
    }

    cluster.shutdown_all().expect("shutdown");
}

#[test]
fn dst_snapshot_catchup_and_corrupt_sstable_fail_closed() {
    {
        let dir = TempDir::new().expect("tempdir snap");
        let sim_cfg = SimConfig::enabled(919_293)
            .with_max_steps(800_000)
            .with_max_virtual_time_ms(300_000);
        let cluster_cfg = SimClusterConfig {
            node_count: 3,
            faults: SimFaultConfig::reliable(),
            snapshot_logs_since_last: 5,
            memtable_size_threshold: 256,
            ..SimClusterConfig::default()
        };
        let mut cluster = SimCluster::start(dir.path(), sim_cfg, cluster_cfg).expect("start");
        let initial_leader = cluster.wait_for_leader(3_000).expect("leader");
        setup_outbox_schema(&mut cluster, initial_leader);

        cluster.isolate_node(3);
        cluster.advance_virtual_ms(500).expect("settle isolation");
        let quorum_leader = {
            let mut found = None;
            for _ in 0..100 {
                if let Some(l) = cluster.current_leader()
                    && l != 3
                {
                    found = Some(l);
                    break;
                }
                cluster.advance_virtual_ms(20).expect("wait quorum leader");
            }
            found.unwrap_or(1)
        };

        for i in 1..=30i64 {
            let row = OutboxRow {
                id: i,
                shard_key: (i % 2) as i32,
                txid: i,
                payload: format!("snap_{i:04}"),
            };
            append_with_retry(
                &mut cluster,
                quorum_leader,
                if quorum_leader == 1 { 2 } else { 1 },
                BinaryAppendBatch {
                    table: "outbox".to_string(),
                    rows: vec![row.to_binary_row()],
                },
            );
        }

        step_background_until_idle(&cluster, 8);
        cluster
            .trigger_snapshot(quorum_leader)
            .expect("trigger snapshot");
        cluster.advance_virtual_ms(500).expect("persist snapshot");
        step_background_until_idle(&cluster, 8);

        cluster.heal_network();
        let converged_sql = wait_for_convergence(&mut cluster, 80);
        let sql_map = sql_rows_to_map(&converged_sql);
        assert_eq!(sql_map.len(), 30);

        let mut canonical_shards = Vec::new();
        for shard_key in [0i32, 1i32] {
            canonical_shards.push((
                shard_key,
                fetch_all_for_shard(&mut cluster, 1, shard_key, ReadConsistency::Linearizable)
                    .expect("fetch shard"),
            ));
        }
        assert_binary_matches_sql(&sql_map, &canonical_shards);

        for id in cluster.node_ids() {
            assert_eq!(
                cluster
                    .execute_sql(id, OUTBOX_SELECT_SQL, ReadConsistency::Linearizable)
                    .expect("sql read"),
                converged_sql
            );
            for (shard_key, expected_rows) in &canonical_shards {
                assert_eq!(
                    fetch_all_for_shard(&mut cluster, id, *shard_key, ReadConsistency::Linearizable)
                        .expect("index read"),
                    *expected_rows
                );
            }
            cluster.verify_node_storage(id).expect("verify storage");
        }
        cluster.shutdown_all().expect("shutdown");
    }

    {
        let dir = TempDir::new().expect("tempdir corrupt");
        let sim_cfg = SimConfig::enabled(777_888)
            .with_max_steps(400_000)
            .with_max_virtual_time_ms(300_000);
        let cluster_cfg = SimClusterConfig {
            node_count: 3,
            faults: SimFaultConfig::reliable(),
            memtable_size_threshold: 256,
            ..SimClusterConfig::default()
        };
        let mut cluster = SimCluster::start(dir.path(), sim_cfg, cluster_cfg).expect("start");
        let leader = cluster.wait_for_leader(3_000).expect("leader");
        cluster
            .execute_sql(leader, OUTBOX_DDL, ReadConsistency::Linearizable)
            .expect("create outbox");

        let payload = "x".repeat(64);
        for i in 1..=30i64 {
            let sql = format!(
                "INSERT INTO outbox (id, shard_key, txid, payload) VALUES ({i}, 0, {i}, '{payload}')"
            );
            cluster
                .execute_sql(leader, &sql, ReadConsistency::Linearizable)
                .expect("insert row");
        }
        cluster.advance_virtual_ms(500).expect("replicate to node 3");
        for _ in 0..10 {
            if !cluster.step_node_background(3).expect("step node 3") {
                break;
            }
        }

        let sst_dir = dir.path().join("node-3").join("state").join("sstable");
        assert!(has_sstable_files(&sst_dir), "expected SSTable files on node 3");

        cluster
            .crash_node(3, CrashFault::CorruptSstableByte)
            .expect("crash with corrupt sstable");
        let err = cluster.restart_node(3);
        assert!(matches!(err, Err(DBError::Corrupted(_))), "got {err:?}");
        cluster.shutdown_all().expect("shutdown");
    }
}
