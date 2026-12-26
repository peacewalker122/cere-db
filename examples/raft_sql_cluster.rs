use std::collections::BTreeMap;
use std::error::Error;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use ceredb::{
    BackgroundMaintenanceConfig, CfLsmConfig, CommitDelayConfig, GroupCommitConfig, QueryResult,
    RaftSqlConfig, RaftSqlDatabase, RaftWalConfig, ReadConsistency, SqlCommitMetricsSnapshot,
    SqlValue, WalPreallocateConfig,
};
use chrono::Utc;
use serde_json::json;
use tempfile::TempDir;

const LARGE_HEX_BYTES: usize = 6400;
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
const PARTITION_SIZE: i64 = 1_000_000;

const CFLSM_OPT_WRITE_TPS: f64 = 794.43;
const CFLSM_OPT_WRITE_SMALL_TPS: f64 = 887.59;
const PG_WRITE_TPS: f64 = 582.18;
const PG_WRITE_SMALL_TPS: f64 = 543.53;

#[derive(Debug, Clone)]
struct CliOptions {
    work_dir: Option<PathBuf>,
    optimized: bool,
    write_tx: usize,
    write_small_tx: usize,
    clients: usize,
    skip_bench: bool,
}

impl Default for CliOptions {
    fn default() -> Self {
        Self {
            work_dir: None,
            optimized: false,
            write_tx: 4000,
            write_small_tx: 4000,
            clients: 8,
            skip_bench: false,
        }
    }
}

fn parse_usize_arg(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> Result<usize, Box<dyn Error>> {
    let raw = args
        .next()
        .ok_or_else(|| format!("missing value for {flag}"))?;
    Ok(raw.parse::<usize>()?)
}

fn parse_args() -> Result<CliOptions, Box<dyn Error>> {
    let mut opts = CliOptions::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--work-dir" => {
                let raw = args.next().ok_or("missing value for --work-dir")?;
                opts.work_dir = Some(PathBuf::from(raw));
            }
            "--optimized" => opts.optimized = true,
            "--write-tx" => opts.write_tx = parse_usize_arg(&mut args, "--write-tx")?,
            "--write-small-tx" => {
                opts.write_small_tx = parse_usize_arg(&mut args, "--write-small-tx")?;
            }
            "--clients" => opts.clients = parse_usize_arg(&mut args, "--clients")?,
            "--smoke" => {
                opts.write_tx = 32;
                opts.write_small_tx = 32;
                opts.clients = 4;
            }
            "--skip-bench" => opts.skip_bench = true,
            "--help" | "-h" => {
                println!(
                    "usage: raft_sql_cluster [--work-dir PATH] [--optimized] [--write-tx N] [--write-small-tx N] [--clients N] [--smoke] [--skip-bench]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown flag: {other}").into()),
        }
    }
    if opts.clients == 0 {
        return Err("--clients must be at least 1".into());
    }
    Ok(opts)
}

struct XorShift64 {
    state: u64,
}

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            },
        }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn fill_json_blob(&mut self, buf: &mut String) {
        buf.clear();
        buf.push_str("{\"blob\":\"");
        let bytes = unsafe { buf.as_mut_vec() };
        for _ in 0..(LARGE_HEX_BYTES / 8) {
            let mut val = self.next_u64();
            for _ in 0..16 {
                bytes.push(HEX_DIGITS[(val & 0x0f) as usize]);
                val >>= 4;
            }
        }
        bytes.extend_from_slice(b"\"}");
    }
}

fn create_temp_dir(work_dir: Option<&Path>) -> Result<TempDir, Box<dyn Error>> {
    match work_dir {
        Some(parent) => {
            std::fs::create_dir_all(parent)?;
            Ok(tempfile::Builder::new()
                .prefix("ceredb-raft-sql-")
                .tempdir_in(parent)?)
        }
        None => Ok(TempDir::new()?),
    }
}

fn make_node_config(
    node_id: u64,
    http_bind: SocketAddr,
    peers: Vec<(u64, String)>,
    optimized: bool,
    snapshot_logs_since_last: u64,
) -> RaftSqlConfig {
    let mut cfg = RaftSqlConfig::enabled(node_id, http_bind, peers);
    cfg.snapshot_logs_since_last = snapshot_logs_since_last;
    cfg.election_timeout_min_ms = 120;
    cfg.election_timeout_max_ms = 240;
    cfg.heartbeat_interval_ms = 40;
    if optimized {
        cfg.lsm = CfLsmConfig {
            memtable_size_threshold: 16 * 1024 * 1024,
            target_sstable_bytes: 16 * 1024 * 1024,
            level_base_bytes: 64 * 1024 * 1024,
            wal_segment_size: 16 * 1024 * 1024,
            background_maintenance: BackgroundMaintenanceConfig::enabled(),
            wal_preallocate: WalPreallocateConfig::enabled(),
            ..CfLsmConfig::default()
        };
        cfg.wal = RaftWalConfig::enabled().with_preallocate(true);
        cfg.group_commit = GroupCommitConfig::enabled()
            .with_commit_delay(CommitDelayConfig::enabled(500));
    }
    cfg
}

async fn open_three_node_cluster(
    work_dir: Option<&Path>,
    optimized: bool,
    snapshot_logs_since_last: u64,
) -> Result<(Vec<TempDir>, Vec<Arc<RaftSqlDatabase>>, BTreeMap<u64, String>), Box<dyn Error>> {
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();

    for node_id in 1u64..=3 {
        let dir = create_temp_dir(work_dir)?;
        let bind = SocketAddr::from(([127, 0, 0, 1], 0));
        let cfg = make_node_config(
            node_id,
            bind,
            Vec::new(),
            optimized,
            snapshot_logs_since_last,
        );
        let db = Arc::new(RaftSqlDatabase::open(dir.path(), cfg).await?);
        members.insert(node_id, db.http_addr().to_string());
        dirs.push(dir);
        nodes.push(db);
    }

    nodes[0].initialize_cluster(members.clone()).await?;
    for node in &nodes {
        node.wait_for_leader(Duration::from_secs(5)).await?;
    }

    Ok((dirs, nodes, members))
}

async fn wait_for_applied_at_least(
    node: &RaftSqlDatabase,
    min_index: u64,
) -> Result<(), Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let applied = node.metrics().last_applied.map(|id| id.index).unwrap_or(0);
        if applied >= min_index {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "node {} stuck at applied={}, expected >= {}",
                node.node_id(),
                applied,
                min_index
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn shutdown_all(nodes: Vec<Arc<RaftSqlDatabase>>) -> Result<(), Box<dyn Error>> {
    for node in nodes {
        node.shutdown().await?;
    }
    Ok(())
}

fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn percentile_ms(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn diff_metrics(
    before: SqlCommitMetricsSnapshot,
    after: SqlCommitMetricsSnapshot,
) -> SqlCommitMetricsSnapshot {
    SqlCommitMetricsSnapshot {
        committed_batches: after
            .committed_batches
            .saturating_sub(before.committed_batches),
        committed_writes: after
            .committed_writes
            .saturating_sub(before.committed_writes),
        max_batch_size: after.max_batch_size,
    }
}

struct BenchStats {
    workload: &'static str,
    total_tx: usize,
    clients: usize,
    tps: f64,
    avg_ms: f64,
    p99_ms: f64,
    wall_secs: f64,
    batches: u64,
    avg_batch: f64,
    max_batch: usize,
}

async fn run_phase_1_walkthrough(opts: &CliOptions) -> Result<(), Box<dyn Error>> {
    println!("=== Phase 1: Live 3-Node Raft SQL Walkthrough ===");
    let (dirs, mut nodes, members) = open_three_node_cluster(opts.work_dir.as_deref(), opts.optimized, 5).await?;

    let leader_id = nodes[0].wait_for_leader(Duration::from_secs(5)).await?;
    let leader_idx = nodes
        .iter()
        .position(|n| n.node_id() == leader_id)
        .ok_or("leader missing")?;
    let follower_idx = nodes
        .iter()
        .position(|n| n.node_id() != leader_id)
        .ok_or("follower missing")?;
    println!(
        "[1/6] Cluster elected leader node={} addr={} (followers={})",
        leader_id,
        nodes[leader_idx].http_addr(),
        nodes
            .iter()
            .filter(|n| n.node_id() != leader_id)
            .map(|n| format!("{}:{}", n.node_id(), n.http_addr()))
            .collect::<Vec<_>>()
            .join(", ")
    );

    let follower = Arc::clone(&nodes[follower_idx]);
    let leader = Arc::clone(&nodes[leader_idx]);

    follower
        .execute_async(
            "CREATE TABLE outbox (id BIGINT NOT NULL, shard_key INT NOT NULL, txid BIGINT NOT NULL, event_type TEXT NOT NULL, record_key TEXT NULL, headers TEXT NULL, payload TEXT NOT NULL, created_at TIMESTAMP NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        )
        .await?;
    follower
        .execute_async("CREATE TABLE outbox_p_0 PARTITION OF outbox FOR VALUES FROM (1) TO (1000001)")
        .await?;
    follower
        .execute_async(
            "CREATE TABLE outbox_p_1 PARTITION OF outbox FOR VALUES FROM (1000001) TO (2000001)",
        )
        .await?;
    follower
        .execute_async(
            "CREATE TABLE outbox_consumer_offsets (consumer_group TEXT NOT NULL, shard_key INT NOT NULL, last_seen_txid BIGINT NOT NULL, last_seen_id BIGINT NOT NULL, updated_at TIMESTAMP NOT NULL, PRIMARY KEY (consumer_group, shard_key))",
        )
        .await?;
    println!(
        "[2/6] Forwarded partitioned DDL through follower node={}",
        follower.node_id()
    );

    let ts = sql_quote(&Utc::now().to_rfc3339());
    let commit_res = follower
        .execute_transaction_async(&[
            &format!("INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES (1, 1, 1, 'created', NULL, NULL, '{{}}', {ts})"),
            &format!("INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES (1000001, 2, 1, 'created', NULL, NULL, '{{}}', {ts})"),
            &format!("INSERT INTO outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id, updated_at) VALUES ('cg-main', 1, 1, 1, {ts})"),
        ])
        .await?;
    let target_applied = leader
        .metrics()
        .last_applied
        .map(|id| id.index)
        .unwrap_or(0);
    for node in &nodes {
        wait_for_applied_at_least(node, target_applied).await?;
        let rows = node
            .execute_with_consistency(
                "SELECT id FROM outbox ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await?;
        let expected = QueryResult::Rows {
            columns: vec!["id".to_string()],
            rows: vec![vec![SqlValue::BigInt(1)], vec![SqlValue::BigInt(1000001)]],
        };
        if rows != expected {
            return Err(format!("node {} diverged after atomic commit", node.node_id()).into());
        }
    }
    println!(
        "[3/6] Forwarded 3-statement atomic txn through follower node={} ({} results); all 3 nodes converged at applied={}",
        follower.node_id(),
        commit_res.len(),
        target_applied
    );

    let rollback_err = leader
        .execute_transaction_async(&[
            &format!("INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES (2, 1, 2, 'ghost', NULL, NULL, '{{}}', {ts})"),
            &format!("INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES (1, 1, 2, 'dup', NULL, NULL, '{{}}', {ts})"),
        ])
        .await;
    if rollback_err.is_ok() {
        return Err("expected duplicate PK atomic txn to fail".into());
    }
    for node in &nodes {
        let rows = node
            .execute_with_consistency(
                "SELECT id FROM outbox ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await?;
        let expected = QueryResult::Rows {
            columns: vec!["id".to_string()],
            rows: vec![vec![SqlValue::BigInt(1)], vec![SqlValue::BigInt(1000001)]],
        };
        if rows != expected {
            return Err(format!("node {} leaked partial row after rollback", node.node_id()).into());
        }
    }
    println!("[4/6] Failing atomic txn rolled back cleanly on leader and both followers");

    let follower_id = follower.node_id();
    let follower_addr: SocketAddr = members[&follower_id].parse()?;
    drop(follower);
    let stopped_follower = nodes.remove(follower_idx);
    stopped_follower.shutdown().await?;
    drop(stopped_follower);

    for id in 3..=12i64 {
        leader
            .execute_async(&format!(
                "INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES ({id}, 1, {id}, 'catchup', NULL, NULL, '{{}}', {ts})"
            ))
            .await?;
    }
    leader.trigger_snapshot().await?;
    tokio::time::sleep(Duration::from_millis(150)).await;
    leader
        .execute_async(&format!(
            "INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES (13, 1, 13, 'after-snap', NULL, NULL, '{{}}', {ts})"
        ))
        .await?;
    let catchup_applied = leader
        .metrics()
        .last_applied
        .map(|id| id.index)
        .unwrap_or(0);

    let follower_dir = dirs[(follower_id - 1) as usize].path().to_path_buf();
    let peers_vec: Vec<(u64, String)> = members
        .iter()
        .map(|(id, addr)| (*id, addr.clone()))
        .collect();
    let restarted_follower = Arc::new(
        RaftSqlDatabase::open(
            &follower_dir,
            make_node_config(follower_id, follower_addr, peers_vec, opts.optimized, 5),
        )
        .await?,
    );
    wait_for_applied_at_least(&restarted_follower, catchup_applied).await?;
    let expected_after_catchup = QueryResult::Rows {
        columns: vec!["id".to_string()],
        rows: [1i64, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 1000001]
            .into_iter()
            .map(|id| vec![SqlValue::BigInt(id)])
            .collect(),
    };
    let caught_up_rows = restarted_follower
        .execute_with_consistency(
            "SELECT id FROM outbox ORDER BY id",
            ReadConsistency::Linearizable,
        )
        .await?;
    if caught_up_rows != expected_after_catchup {
        return Err("restarted follower failed to catch up to leader state".into());
    }
    println!(
        "[5/6] Follower node={follower_id} caught up via snapshot + log replay to applied={catchup_applied} (13 rows)"
    );

    drop(leader);
    let leader_pos = nodes
        .iter()
        .position(|n| n.node_id() == leader_id)
        .ok_or("leader position missing")?;
    let old_leader = nodes.remove(leader_pos);
    old_leader.shutdown().await?;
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
        if tokio::time::Instant::now() >= deadline {
            return Err("timed out waiting for post-kill leader election".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    survivors[0]
        .execute_transaction_async(&[
            &format!("INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES (14, 1, 14, 'failover-a', NULL, NULL, '{{}}', {ts})"),
            &format!("INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES (15, 1, 15, 'failover-b', NULL, NULL, '{{}}', {ts})"),
        ])
        .await?;

    let final_applied = survivors
        .iter()
        .find(|n| n.node_id() == new_leader_id)
        .ok_or("new leader missing")?
        .metrics()
        .last_applied
        .map(|id| id.index)
        .unwrap_or(0);
    let expected_final = QueryResult::Rows {
        columns: vec!["id".to_string()],
        rows: [1i64, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 1000001]
            .into_iter()
            .map(|id| vec![SqlValue::BigInt(id)])
            .collect(),
    };
    for survivor in &survivors {
        wait_for_applied_at_least(survivor, final_applied).await?;
        let rows = survivor
            .execute_with_consistency(
                "SELECT id FROM outbox ORDER BY id",
                ReadConsistency::Linearizable,
            )
            .await?;
        if rows != expected_final {
            return Err(format!("survivor node {} diverged after failover", survivor.node_id()).into());
        }
        survivor.verify_local_storage()?;
    }
    println!(
        "[6/6] Killed leader node={leader_id}; elected new leader node={new_leader_id}; post-failover atomic txn replicated and verified (15 rows)"
    );

    shutdown_all(survivors).await?;
    Ok(())
}

async fn run_write_workload(
    workload: &'static str,
    leader: Arc<RaftSqlDatabase>,
    next_id: Arc<AtomicI64>,
    clients: usize,
    total_tx: usize,
    large_payload: bool,
) -> Result<BenchStats, Box<dyn Error>> {
    let before = leader.commit_metrics();
    let base = total_tx / clients;
    let rem = total_tx % clients;
    let wall_start = Instant::now();
    let mut handles = Vec::with_capacity(clients);

    for client_idx in 0..clients {
        let count = base + usize::from(client_idx < rem);
        let db = Arc::clone(&leader);
        let id_gen = Arc::clone(&next_id);
        let shard = ((client_idx % 8) + 1) as i32;
        handles.push(tokio::spawn(async move {
            let mut rng = XorShift64::new(0xfeed_face_cafe_0000u64 ^ (client_idx as u64 + 1));
            let mut payload = String::with_capacity(if large_payload {
                LARGE_HEX_BYTES * 2 + 16
            } else {
                2
            });
            if !large_payload {
                payload.push_str("{}");
            }
            let mut lats = Vec::with_capacity(count);
            for _ in 0..count {
                if large_payload {
                    rng.fill_json_blob(&mut payload);
                }
                let id = id_gen.fetch_add(1, Ordering::Relaxed);
                let ts = sql_quote(&Utc::now().to_rfc3339());
                let sql = format!(
                    "INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES ({id}, {shard}, {id}, 'bench', NULL, NULL, {}, {ts})",
                    sql_quote(&payload)
                );
                let t0 = Instant::now();
                db.execute_async(&sql)
                    .await
                    .map_err(|e| e.to_string())?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            Ok::<Vec<f64>, String>(lats)
        }));
    }

    let mut all_lats = Vec::with_capacity(total_tx);
    for handle in handles {
        let lats = handle.await??;
        all_lats.extend(lats);
    }
    let wall_secs = wall_start.elapsed().as_secs_f64();
    let after = leader.commit_metrics();
    let diff = diff_metrics(before, after);
    all_lats.sort_by(|a, b| a.total_cmp(b));
    let tps = if wall_secs > 0.0 {
        total_tx as f64 / wall_secs
    } else {
        0.0
    };
    let avg_ms = if all_lats.is_empty() {
        0.0
    } else {
        all_lats.iter().sum::<f64>() / all_lats.len() as f64
    };
    let avg_batch = if diff.committed_batches > 0 {
        diff.committed_writes as f64 / diff.committed_batches as f64
    } else {
        0.0
    };

    Ok(BenchStats {
        workload,
        total_tx,
        clients,
        tps,
        avg_ms,
        p99_ms: percentile_ms(&all_lats, 0.99),
        wall_secs,
        batches: diff.committed_batches,
        avg_batch,
        max_batch: diff.max_batch_size,
    })
}

async fn run_phase_2_bench(opts: &CliOptions) -> Result<(), Box<dyn Error>> {
    println!();
    println!(
        "=== Phase 2: {}-Client Durable Write Benchmark (3-node Raft SQL, routing=leader, optimized={}) ===",
        opts.clients, opts.optimized
    );
    let (_dirs, nodes, _members) =
        open_three_node_cluster(opts.work_dir.as_deref(), opts.optimized, 10_000).await?;
    let leader_id = nodes[0].wait_for_leader(Duration::from_secs(5)).await?;
    let leader = nodes
        .iter()
        .find(|n| n.node_id() == leader_id)
        .cloned()
        .ok_or("leader missing")?;

    leader
        .execute_async(
            "CREATE TABLE outbox (id BIGINT NOT NULL, shard_key INT NOT NULL, txid BIGINT NOT NULL, event_type TEXT NOT NULL, record_key TEXT NULL, headers TEXT NULL, payload TEXT NOT NULL, created_at TIMESTAMP NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        )
        .await?;
    for bucket in 0..4i64 {
        let lo = bucket * PARTITION_SIZE + 1;
        let hi = lo + PARTITION_SIZE;
        leader
            .execute_async(&format!(
                "CREATE TABLE outbox_p_{bucket} PARTITION OF outbox FOR VALUES FROM ({lo}) TO ({hi})"
            ))
            .await?;
    }

    let next_id = Arc::new(AtomicI64::new(1));
    let large = run_write_workload(
        "partitioned_write",
        Arc::clone(&leader),
        Arc::clone(&next_id),
        opts.clients,
        opts.write_tx,
        true,
    )
    .await?;
    let small = run_write_workload(
        "partitioned_write_small",
        Arc::clone(&leader),
        Arc::clone(&next_id),
        opts.clients,
        opts.write_small_tx,
        false,
    )
    .await?;

    println!();
    println!(
        "| Variant | `partitioned_write` ({}c, {}, 12.8 KB) | `partitioned_write_small` ({}c, {}, `{{}}`) |",
        opts.clients, opts.write_tx, opts.clients, opts.write_small_tx
    );
    println!("|---|---:|---:|");
    println!(
        "| 3-node Raft SQL (routing=leader, opt={}) | {:.2} TPS (p99 {:.1} ms, avg_b {:.2}, max_b {}) | {:.2} TPS (p99 {:.1} ms, avg_b {:.2}, max_b {}) |",
        opts.optimized,
        large.tps,
        large.p99_ms,
        large.avg_batch,
        large.max_batch,
        small.tps,
        small.p99_ms,
        small.avg_batch,
        small.max_batch
    );
    println!(
        "| Single-node CF-LSM `--optimized` +TCP (ref) | {:.2} TPS | {:.2} TPS |",
        CFLSM_OPT_WRITE_TPS, CFLSM_OPT_WRITE_SMALL_TPS
    );
    println!(
        "| PostgreSQL 17 Podman `btrfs` (ref) | {:.2} TPS | {:.2} TPS |",
        PG_WRITE_TPS, PG_WRITE_SMALL_TPS
    );

    let json = json!({
        "routing": "leader",
        "optimized": opts.optimized,
        "clients": opts.clients,
        "workloads": [
            {
                "name": large.workload,
                "total_tx": large.total_tx,
                "clients": large.clients,
                "tps": large.tps,
                "avg_ms": large.avg_ms,
                "p99_ms": large.p99_ms,
                "wall_secs": large.wall_secs,
                "committed_batches": large.batches,
                "avg_batch_size": large.avg_batch,
                "max_batch_size": large.max_batch
            },
            {
                "name": small.workload,
                "total_tx": small.total_tx,
                "clients": small.clients,
                "tps": small.tps,
                "avg_ms": small.avg_ms,
                "p99_ms": small.p99_ms,
                "wall_secs": small.wall_secs,
                "committed_batches": small.batches,
                "avg_batch_size": small.avg_batch,
                "max_batch_size": small.max_batch
            }
        ],
        "reference": {
            "cf_lsm_optimized_tcp": {
                "partitioned_write_tps": CFLSM_OPT_WRITE_TPS,
                "partitioned_write_small_tps": CFLSM_OPT_WRITE_SMALL_TPS
            },
            "pg17_podman_btrfs": {
                "partitioned_write_tps": PG_WRITE_TPS,
                "partitioned_write_small_tps": PG_WRITE_SMALL_TPS
            }
        }
    });
    println!("JSON_OUTPUT={json}");

    drop(leader);
    shutdown_all(nodes).await?;
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Box<dyn Error>> {
    let opts = parse_args()?;
    run_phase_1_walkthrough(&opts).await?;
    if !opts.skip_bench {
        run_phase_2_bench(&opts).await?;
    }
    Ok(())
}
