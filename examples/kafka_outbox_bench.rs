#[path = "common/mod.rs"]
mod common;

use std::error::Error;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use ceredb::{
    AsyncCheckpointConfig, BinaryAppendBatch, BinaryBatchConfig, BinaryIndexFetch, BinaryRow,
    BinaryRpcConfig, CfLsmConfig, CommitDelayConfig, DurabilityMode, GroupCommitConfig,
    MultiRaftCluster, MultiRaftConfig, QueryResult, RaftSqlConfig, RaftSqlDatabase, RaftWalConfig,
    SecondaryIndexConfig, SingleWalApplyConfig, SqlConfig, SqlDatabase, SqlValue,
};
use chrono::Utc;
use common::{
    LARGE_HEX_BYTES, OUTBOX_TABLE_DDL, PG_WRITE_SMALL_TPS, PG_WRITE_TPS, XorShift64,
    latency_avg_p99, parse_arg, rate_per_sec, split_work, tuned_lsm_config,
};
use serde::Serialize;
use serde_json::json;
use tempfile::TempDir;
use tokio::task::JoinSet;

const CREATE_PART_SQL: &str = "CREATE TABLE outbox_p_0 PARTITION OF outbox FOR VALUES FROM (0) TO (10000000)";
const CREATE_INDEX_SQL: &str = "CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)";

const CF_LSM_OPT_WRITE_TPS: f64 = 794.43;
const CF_LSM_OPT_WRITE_SMALL_TPS: f64 = 887.59;
const RAFT_SQL_V1_WRITE_TPS: f64 = 507.93;
const RAFT_SQL_V1_WRITE_SMALL_TPS: f64 = 629.07;

#[derive(Debug, Clone)]
struct CliOptions {
    work_dir: Option<PathBuf>,
    poll_rows: usize,
    polls: usize,
    poll_limit: usize,
    write_tx: usize,
    write_small_tx: usize,
    bulk_batch_size: usize,
    bulk_batches: usize,
    clients: usize,
    shards: usize,
    async_checkpoint: bool,
    binary_rpc: bool,
    block_cache_mb: usize,
    skip_poll: bool,
    skip_write: bool,
}

impl Default for CliOptions {
    fn default() -> Self {
        Self {
            work_dir: None,
            poll_rows: 100_000,
            polls: 50,
            poll_limit: 100,
            write_tx: 4000,
            write_small_tx: 4000,
            bulk_batch_size: 64,
            bulk_batches: 640,
            clients: 8,
            shards: 4,
            async_checkpoint: false,
            binary_rpc: false,
            block_cache_mb: 64,
            skip_poll: false,
            skip_write: false,
        }
    }
}

fn parse_args() -> Result<CliOptions, Box<dyn Error>> {
    let mut opts = CliOptions::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--work-dir" => {
                opts.work_dir = Some(PathBuf::from(
                    args.next().ok_or("missing value for --work-dir")?,
                ));
            }
            "--poll-rows" => opts.poll_rows = parse_arg(&mut args, "--poll-rows")?,
            "--polls" => opts.polls = parse_arg(&mut args, "--polls")?,
            "--poll-limit" => opts.poll_limit = parse_arg(&mut args, "--poll-limit")?,
            "--write-tx" => opts.write_tx = parse_arg(&mut args, "--write-tx")?,
            "--write-small-tx" => opts.write_small_tx = parse_arg(&mut args, "--write-small-tx")?,
            "--bulk-batch-size" => {
                opts.bulk_batch_size = parse_arg(&mut args, "--bulk-batch-size")?;
            }
            "--bulk-batches" => opts.bulk_batches = parse_arg(&mut args, "--bulk-batches")?,
            "--clients" => opts.clients = parse_arg(&mut args, "--clients")?,
            "--shards" => opts.shards = parse_arg(&mut args, "--shards")?,
            "--async-checkpoint" => opts.async_checkpoint = true,
            "--binary-rpc" => opts.binary_rpc = true,
            "--block-cache-mb" => opts.block_cache_mb = parse_arg(&mut args, "--block-cache-mb")?,
            "--skip-poll" => opts.skip_poll = true,
            "--skip-write" => opts.skip_write = true,
            "--smoke" => {
                opts.poll_rows = 1000;
                opts.polls = 5;
                opts.poll_limit = 50;
                opts.write_tx = 64;
                opts.write_small_tx = 64;
                opts.bulk_batch_size = 8;
                opts.bulk_batches = 16;
                opts.clients = 4;
                opts.shards = 2;
            }
            "--help" | "-h" => {
                println!(
                    "usage: kafka_outbox_bench [--work-dir PATH] [--poll-rows N] [--polls N] [--poll-limit N] [--write-tx N] [--write-small-tx N] [--bulk-batch-size N] [--bulk-batches N] [--clients N] [--shards N] [--async-checkpoint] [--binary-rpc] [--block-cache-mb N] [--skip-poll] [--skip-write] [--smoke]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown flag: {other}").into()),
        }
    }
    Ok(opts)
}

fn create_temp_dir(work_dir: Option<&Path>) -> Result<TempDir, Box<dyn Error>> {
    common::create_temp_dir(work_dir, None)
}

fn make_row(id: i64, shard_key: i32, payload: &str, created_micros: i64) -> BinaryRow {
    BinaryRow {
        values: vec![
            SqlValue::BigInt(id),
            SqlValue::Int(shard_key),
            SqlValue::BigInt(id),
            SqlValue::Text("bench".to_string()),
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Text(payload.to_string()),
            SqlValue::Timestamp(created_micros),
        ],
    }
}

fn tuned_lsm(block_cache_mb: Option<usize>) -> CfLsmConfig {
    CfLsmConfig {
        max_level0_files: 4,
        level_size_multiplier: 10,
        max_retained_wal_segments: 4,
        bloom_false_positive_rate: 0.01,
        ..tuned_lsm_config(16, 16, true, true, block_cache_mb)
    }
}

fn tuned_raft_cfg(
    node_id: u64,
    durability: DurabilityMode,
    delay_us: u64,
    async_checkpoint: bool,
    binary_rpc: bool,
    block_cache_mb: Option<usize>,
) -> RaftSqlConfig {
    let mut cfg = RaftSqlConfig::enabled(node_id, SocketAddr::from(([127, 0, 0, 1], 0)), Vec::new());
    cfg.lsm = tuned_lsm(block_cache_mb);
    cfg.wal = RaftWalConfig::enabled()
        .with_preallocate(true)
        .with_durability(durability);
    cfg.group_commit = GroupCommitConfig::enabled()
        .with_commit_delay(CommitDelayConfig::enabled(delay_us.max(1)));
    cfg.single_wal_apply = if async_checkpoint {
        SingleWalApplyConfig::enabled().with_async_checkpoint(AsyncCheckpointConfig::enabled())
    } else {
        SingleWalApplyConfig::enabled()
    };
    cfg.secondary_indexes = SecondaryIndexConfig::enabled();
    cfg.binary_batch = BinaryBatchConfig::enabled();
    cfg.binary_rpc = if binary_rpc {
        BinaryRpcConfig::enabled()
    } else {
        BinaryRpcConfig::default()
    };
    cfg.snapshot_logs_since_last = 100_000;
    cfg.election_timeout_min_ms = 120;
    cfg.election_timeout_max_ms = 240;
    cfg.heartbeat_interval_ms = 40;
    cfg
}

#[derive(Debug, Clone, Serialize)]
struct PollStats {
    mode: &'static str,
    polls: usize,
    total_events: usize,
    avg_ms: f64,
    p99_ms: f64,
    events_per_sec: f64,
    cache_hits: u64,
    cache_misses: u64,
    cache_bytes_used: usize,
}

#[derive(Debug, Clone, Serialize)]
struct WriteStats {
    label: String,
    msgs: usize,
    payload_bytes: usize,
    wall_secs: f64,
    msg_per_sec: f64,
    mb_per_sec: f64,
    avg_ms: f64,
    p99_ms: f64,
}

fn open_poll_db(
    dir: &Path,
    lsm: CfLsmConfig,
    with_index: bool,
) -> Result<SqlDatabase, Box<dyn Error>> {
    let mut cfg = SqlConfig::column_family_lsm_with(lsm)
        .with_group_commit(GroupCommitConfig::enabled())
        .with_binary_batch(BinaryBatchConfig::enabled());
    if with_index {
        cfg = cfg.with_secondary_indexes(SecondaryIndexConfig::enabled());
    }
    Ok(SqlDatabase::open(dir, cfg)?)
}

fn finalize_poll_stats(
    db: &SqlDatabase,
    mode: &'static str,
    mut lats: Vec<f64>,
    total_events: usize,
    wall_secs: f64,
) -> Result<PollStats, Box<dyn Error>> {
    let (avg_ms, p99_ms) = latency_avg_p99(&mut lats);
    let cache = db.block_cache_metrics()?;
    Ok(PollStats {
        mode,
        polls: lats.len(),
        total_events,
        avg_ms,
        p99_ms,
        events_per_sec: rate_per_sec(total_events, wall_secs),
        cache_hits: cache.hits,
        cache_misses: cache.misses,
        cache_bytes_used: cache.bytes_used,
    })
}

fn bench_poll_comparison(opts: &CliOptions) -> Result<Vec<PollStats>, Box<dyn Error>> {
    let mut results = Vec::new();
    let created_micros = Utc::now().timestamp_micros();
    let target_shard: i32 = 9;
    let load_chunk = 256usize;

    let full_scan_dir = create_temp_dir(opts.work_dir.as_deref())?;
    let full_db = open_poll_db(full_scan_dir.path(), tuned_lsm(None), false)?;
    full_db.execute(OUTBOX_TABLE_DDL)?;
    full_db.execute(CREATE_PART_SQL)?;
    load_poll_rows(&full_db, opts.poll_rows, load_chunk, target_shard, created_micros)?;
    results.push(run_sql_poll_loop(
        &full_db,
        "sql_full_scan",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?);
    drop(full_db);

    let idx_dir = create_temp_dir(opts.work_dir.as_deref())?;
    let mut flushed_lsm = tuned_lsm(None);
    flushed_lsm.memtable_size_threshold = 1024 * 1024;
    let idx_db = open_poll_db(idx_dir.path(), flushed_lsm, true)?;
    idx_db.execute(OUTBOX_TABLE_DDL)?;
    idx_db.execute(CREATE_PART_SQL)?;
    idx_db.execute(CREATE_INDEX_SQL)?;
    load_poll_rows(&idx_db, opts.poll_rows, load_chunk, target_shard, created_micros)?;

    results.push(run_sql_poll_loop(
        &idx_db,
        "sql_index_scan",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?);
    results.push(run_binary_poll_loop(
        &idx_db,
        "binary_index_fetch",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?);
    drop(idx_db);

    let mut cached_lsm = tuned_lsm(Some(opts.block_cache_mb));
    cached_lsm.memtable_size_threshold = 1024 * 1024;
    let cached_db = open_poll_db(idx_dir.path(), cached_lsm, true)?;

    let _ = run_sql_poll_loop(
        &cached_db,
        "sql_index_scan_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?;
    results.push(run_sql_poll_loop(
        &cached_db,
        "sql_index_scan_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?);
    let _ = run_binary_poll_loop(
        &cached_db,
        "binary_index_fetch_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?;
    results.push(run_binary_poll_loop(
        &cached_db,
        "binary_index_fetch_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?);
    Ok(results)
}

fn run_binary_poll_loop(
    db: &SqlDatabase,
    mode: &'static str,
    target_shard: i32,
    polls: usize,
    limit: usize,
) -> Result<PollStats, Box<dyn Error>> {
    let mut cur_txid = 0i64;
    let mut cur_id = 0i64;
    let mut lats = Vec::with_capacity(polls);
    let mut total_events = 0usize;
    let wall_start = Instant::now();
    for _ in 0..polls {
        let after_cursor = if cur_id == 0 {
            Vec::new()
        } else {
            vec![SqlValue::BigInt(cur_txid), SqlValue::BigInt(cur_id)]
        };
        let t0 = Instant::now();
        let rows = db.fetch_binary_indexed(BinaryIndexFetch {
            table: "outbox".to_string(),
            index_name: "idx_outbox_poll".to_string(),
            prefix_values: vec![SqlValue::Int(target_shard)],
            after_cursor,
            limit,
        })?;
        lats.push(t0.elapsed().as_secs_f64() * 1000.0);
        if rows.is_empty() {
            break;
        }
        total_events += rows.len();
        if let Some(last) = rows.last()
            && let (Some(SqlValue::BigInt(id)), Some(SqlValue::BigInt(txid))) =
                (last.values.first(), last.values.get(2))
        {
            cur_id = *id;
            cur_txid = *txid;
        }
    }
    let wall_secs = wall_start.elapsed().as_secs_f64();
    finalize_poll_stats(db, mode, lats, total_events, wall_secs)
}

fn load_poll_rows(
    db: &SqlDatabase,
    total: usize,
    chunk: usize,
    target_shard: i32,
    created_micros: i64,
) -> Result<(), Box<dyn Error>> {
    let mut id = 1i64;
    let end = total as i64;
    while id <= end {
        let mut rows = Vec::with_capacity(chunk);
        for _ in 0..chunk {
            if id > end {
                break;
            }
            let shard = if id % 10 == 0 { target_shard } else { (id % 9) as i32 };
            rows.push(make_row(id, shard, "{}", created_micros));
            id += 1;
        }
        db.append_binary_batch(BinaryAppendBatch {
            table: "outbox".to_string(),
            rows,
        })?;
    }
    Ok(())
}

fn run_sql_poll_loop(
    db: &SqlDatabase,
    mode: &'static str,
    target_shard: i32,
    polls: usize,
    limit: usize,
) -> Result<PollStats, Box<dyn Error>> {
    let mut cur_txid = 0i64;
    let mut cur_id = 0i64;
    let mut lats = Vec::with_capacity(polls);
    let mut total_events = 0usize;
    let wall_start = Instant::now();
    for _ in 0..polls {
        let sql = format!(
            "SELECT id, txid, shard_key, payload FROM outbox WHERE shard_key = {target_shard} AND (txid > {cur_txid} OR (txid = {cur_txid} AND id > {cur_id})) ORDER BY txid ASC, id ASC LIMIT {limit}"
        );
        let t0 = Instant::now();
        let res = db.execute(&sql)?;
        lats.push(t0.elapsed().as_secs_f64() * 1000.0);
        let QueryResult::Rows { rows, .. } = res else {
            return Err("expected rows from poll query".into());
        };
        if rows.is_empty() {
            break;
        }
        total_events += rows.len();
        if let Some(last) = rows.last()
            && let (Some(SqlValue::BigInt(id)), Some(SqlValue::BigInt(txid))) =
                (last.first(), last.get(1))
        {
            cur_id = *id;
            cur_txid = *txid;
        }
    }
    let wall_secs = wall_start.elapsed().as_secs_f64();
    finalize_poll_stats(db, mode, lats, total_events, wall_secs)
}

struct WriteScenario {
    multi_raft: bool,
    durability: DurabilityMode,
    large_payload: bool,
    async_checkpoint: bool,
    binary_rpc: bool,
    block_cache_mb: Option<usize>,
    batch_rows: usize,
    total_batches: usize,
    label: String,
}

async fn run_write_clients<F, Fut>(
    clients: usize,
    large_payload: bool,
    batch_rows: usize,
    total_batches: usize,
    seed_base: u64,
    label: String,
    shard_fn: impl Fn(usize) -> i32,
    append_fn: F,
) -> Result<WriteStats, Box<dyn Error>>
where
    F: Fn(i32, BinaryAppendBatch) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    let append_fn = Arc::new(append_fn);
    let next_id = Arc::new(AtomicI64::new(1));
    let created_micros = Utc::now().timestamp_micros();
    let payload_len = if large_payload {
        LARGE_HEX_BYTES * 2 + 12
    } else {
        2
    };
    let mut join_set = JoinSet::new();
    let wall_start = Instant::now();
    for client_idx in 0..clients {
        let count = split_work(total_batches, clients, client_idx);
        let id_gen = Arc::clone(&next_id);
        let append = Arc::clone(&append_fn);
        let shard = shard_fn(client_idx);
        join_set.spawn(async move {
            let mut rng = XorShift64::new(seed_base ^ (client_idx as u64 + 1));
            let mut payload = if large_payload {
                String::with_capacity(payload_len)
            } else {
                "{}".to_string()
            };
            let mut lats = Vec::with_capacity(count);
            for _ in 0..count {
                let mut rows = Vec::with_capacity(batch_rows);
                for _ in 0..batch_rows {
                    if large_payload {
                        rng.fill_json_blob(&mut payload);
                    }
                    let id = id_gen.fetch_add(1, Ordering::Relaxed);
                    rows.push(make_row(id, shard, &payload, created_micros));
                }
                let t0 = Instant::now();
                append(
                    shard,
                    BinaryAppendBatch {
                        table: "outbox".to_string(),
                        rows,
                    },
                )
                .await?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            Ok::<Vec<f64>, String>(lats)
        });
    }

    let mut all_lats = Vec::with_capacity(total_batches);
    while let Some(res) = join_set.join_next().await {
        all_lats.extend(res??);
    }
    let wall_secs = wall_start.elapsed().as_secs_f64();
    let (avg_ms, p99_ms) = latency_avg_p99(&mut all_lats);
    let msgs = total_batches * batch_rows;
    let payload_bytes = msgs * payload_len;
    Ok(WriteStats {
        label,
        msgs,
        payload_bytes,
        wall_secs,
        msg_per_sec: rate_per_sec(msgs, wall_secs),
        mb_per_sec: if wall_secs > 0.0 {
            payload_bytes as f64 / (1024.0 * 1024.0) / wall_secs
        } else {
            0.0
        },
        avg_ms,
        p99_ms,
    })
}

async fn run_write_scenario(
    opts: &CliOptions,
    scenario: WriteScenario,
) -> Result<WriteStats, Box<dyn Error>> {
    if !scenario.multi_raft {
        let mut dirs = Vec::new();
        let mut nodes = Vec::new();
        let mut members = std::collections::BTreeMap::new();
        for node_id in 1u64..=3 {
            let dir = create_temp_dir(opts.work_dir.as_deref())?;
            let mut cfg = tuned_raft_cfg(
                node_id,
                scenario.durability,
                500,
                scenario.async_checkpoint,
                scenario.binary_rpc,
                scenario.block_cache_mb,
            );
            cfg.election_timeout_min_ms = if node_id == 1 { 120 } else { 240 };
            cfg.election_timeout_max_ms = if node_id == 1 { 200 } else { 360 };
            let db = Arc::new(RaftSqlDatabase::open(dir.path(), cfg).await?);
            members.insert(node_id, db.http_addr().to_string());
            dirs.push(dir);
            nodes.push(db);
        }
        nodes[0].initialize_cluster(members).await?;
        let leader_id = nodes[0].wait_for_leader(Duration::from_secs(10)).await?;
        for node in &nodes {
            node.wait_for_leader(Duration::from_secs(10)).await?;
        }
        let leader = nodes
            .iter()
            .find(|n| n.node_id() == leader_id)
            .cloned()
            .ok_or("missing leader node")?;
        leader.execute_async(OUTBOX_TABLE_DDL).await?;
        leader.execute_async(CREATE_PART_SQL).await?;
        leader.execute_async(CREATE_INDEX_SQL).await?;
        let leader_ref = Arc::clone(&leader);
        let stats = run_write_clients(
            opts.clients,
            scenario.large_payload,
            scenario.batch_rows,
            scenario.total_batches,
            0xfeed_face_0000_0000u64,
            scenario.label,
            |client_idx| ((client_idx % 8) + 1) as i32,
            move |_shard, batch| {
                let db = Arc::clone(&leader_ref);
                async move {
                    db.append_binary_batch_async(batch)
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                }
            },
        )
        .await?;
        drop(leader);
        for node in nodes {
            node.shutdown().await?;
        }
        drop(dirs);
        Ok(stats)
    } else {
        let dir = create_temp_dir(opts.work_dir.as_deref())?;
        let cfg = MultiRaftConfig::enabled(
            opts.shards,
            3,
            tuned_raft_cfg(
                1,
                scenario.durability,
                500,
                scenario.async_checkpoint,
                scenario.binary_rpc,
                scenario.block_cache_mb,
            ),
        );
        let cluster = Arc::new(MultiRaftCluster::start(dir.path(), cfg).await?);
        cluster.execute_ddl_all_shards(OUTBOX_TABLE_DDL).await?;
        cluster.execute_ddl_all_shards(CREATE_PART_SQL).await?;
        cluster.execute_ddl_all_shards(CREATE_INDEX_SQL).await?;
        let cluster_ref = Arc::clone(&cluster);
        let stats = run_write_clients(
            opts.clients,
            scenario.large_payload,
            scenario.batch_rows,
            scenario.total_batches,
            0xdead_beef_0000_0000u64,
            scenario.label,
            |client_idx| client_idx as i32,
            move |shard, batch| {
                let c = Arc::clone(&cluster_ref);
                async move {
                    c.append_binary_batch(shard as i64, batch)
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                }
            },
        )
        .await?;
        let cluster = Arc::try_unwrap(cluster).map_err(|_| "cluster Arc still shared")?;
        cluster.shutdown().await?;
        Ok(stats)
    }
}

fn write_scenarios(opts: &CliOptions) -> Vec<WriteScenario> {
    let s = opts.shards;
    let b = opts.bulk_batch_size;
    let n = opts.bulk_batches;
    let ac = opts.async_checkpoint;
    let br = opts.binary_rpc;
    let cache = Some(opts.block_cache_mb);
    vec![
        WriteScenario {
            multi_raft: false,
            durability: DurabilityMode::Fsync,
            large_payload: false,
            async_checkpoint: ac,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: 1,
            total_batches: opts.write_small_tx,
            label: "1-raft single-wal fsync small 1r".to_string(),
        },
        WriteScenario {
            multi_raft: false,
            durability: DurabilityMode::QuorumMemory,
            large_payload: false,
            async_checkpoint: ac,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: 1,
            total_batches: opts.write_small_tx,
            label: "1-raft single-wal qmem small 1r".to_string(),
        },
        WriteScenario {
            multi_raft: false,
            durability: DurabilityMode::Fsync,
            large_payload: true,
            async_checkpoint: ac,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: 1,
            total_batches: opts.write_tx,
            label: "1-raft single-wal fsync 12.8k 1r".to_string(),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::Fsync,
            large_payload: false,
            async_checkpoint: ac,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: 1,
            total_batches: opts.write_small_tx,
            label: format!("{s}-raft single-wal fsync small 1r"),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: false,
            async_checkpoint: ac,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: 1,
            total_batches: opts.write_small_tx,
            label: format!("{s}-raft single-wal qmem small 1r"),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: false,
            async_checkpoint: false,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: b,
            total_batches: n,
            label: format!("{s}-raft single-wal qmem small {b}r"),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: true,
            async_checkpoint: false,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: b,
            total_batches: n / 4,
            label: format!("{s}-raft single-wal qmem 12.8k {b}r"),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: false,
            async_checkpoint: true,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: b,
            total_batches: n,
            label: format!("{s}-raft qmem small {b}r async-ckpt"),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: true,
            async_checkpoint: true,
            binary_rpc: br,
            block_cache_mb: None,
            batch_rows: b,
            total_batches: n / 4,
            label: format!("{s}-raft qmem 12.8k {b}r async-ckpt"),
        },
        WriteScenario {
            multi_raft: false,
            durability: DurabilityMode::QuorumMemory,
            large_payload: false,
            async_checkpoint: true,
            binary_rpc: true,
            block_cache_mb: cache,
            batch_rows: 1,
            total_batches: opts.write_small_tx,
            label: "1-raft qmem small 1r bin+cache".to_string(),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: false,
            async_checkpoint: true,
            binary_rpc: true,
            block_cache_mb: cache,
            batch_rows: 1,
            total_batches: opts.write_small_tx,
            label: format!("{s}-raft qmem small 1r bin+cache"),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: false,
            async_checkpoint: true,
            binary_rpc: true,
            block_cache_mb: cache,
            batch_rows: b,
            total_batches: n,
            label: format!("{s}-raft qmem small {b}r bin+cache"),
        },
        WriteScenario {
            multi_raft: true,
            durability: DurabilityMode::QuorumMemory,
            large_payload: true,
            async_checkpoint: true,
            binary_rpc: true,
            block_cache_mb: cache,
            batch_rows: b,
            total_batches: n / 4,
            label: format!("{s}-raft qmem 12.8k {b}r bin+cache"),
        },
    ]
}

fn main() -> Result<(), Box<dyn Error>> {
    let opts = parse_args()?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let mut poll_results = Vec::new();
    if !opts.skip_poll {
        println!(
            "=== Bench A: Consumer Polling ({} rows, {} polls x LIMIT {}) ===",
            opts.poll_rows, opts.polls, opts.poll_limit
        );
        poll_results = bench_poll_comparison(&opts)?;
        for s in &poll_results {
            println!(
                "{:<26} polls={:>3} events={:>5} avg={:>8.3}ms p99={:>8.3}ms eps={:>10.0} cache_hits={:>5} cache_misses={:>5} cache_bytes={:>9}",
                s.mode,
                s.polls,
                s.total_events,
                s.avg_ms,
                s.p99_ms,
                s.events_per_sec,
                s.cache_hits,
                s.cache_misses,
                s.cache_bytes_used
            );
        }
    }

    let mut write_results = Vec::new();
    if !opts.skip_write {
        println!(
            "\n=== Bench B: Replicated Write Throughput ({} clients, {} shards x 3 nodes) ===",
            opts.clients, opts.shards
        );
        rt.block_on(async {
            for scenario in write_scenarios(&opts) {
                write_results.push(run_write_scenario(&opts, scenario).await?);
            }
            Ok::<(), Box<dyn Error>>(())
        })?;

        for s in &write_results {
            println!(
                "{:<36} msgs={:>6} msg/s={:>10.0} MB/s={:>7.2} avg={:>7.2}ms p99={:>7.2}ms",
                s.label, s.msgs, s.msg_per_sec, s.mb_per_sec, s.avg_ms, s.p99_ms
            );
        }
        println!(
            "REF pg17_podman_btrfs small={PG_WRITE_SMALL_TPS:.2}TPS large={PG_WRITE_TPS:.2}TPS"
        );
        println!(
            "REF cf_lsm_opt_tcp small={CF_LSM_OPT_WRITE_SMALL_TPS:.2}TPS large={CF_LSM_OPT_WRITE_TPS:.2}TPS"
        );
        println!(
            "REF raft_sql_v1 small={RAFT_SQL_V1_WRITE_SMALL_TPS:.2}TPS large={RAFT_SQL_V1_WRITE_TPS:.2}TPS"
        );
    }

    println!(
        "JSON_OUTPUT={}",
        json!({
            "poll_results": poll_results,
            "write_results": write_results,
        })
    );
    Ok(())
}
