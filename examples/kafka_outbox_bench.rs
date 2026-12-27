use std::error::Error;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use ceredb::{
    AsyncCheckpointConfig, BackgroundMaintenanceConfig, BinaryAppendBatch, BinaryBatchConfig,
    BinaryIndexFetch, BinaryRow, BinaryRpcConfig, BlockCacheConfig, CfLsmConfig,
    CommitDelayConfig, DurabilityMode, GroupCommitConfig, MultiRaftCluster, MultiRaftConfig,
    QueryResult, RaftSqlConfig, RaftSqlDatabase, RaftWalConfig, SecondaryIndexConfig,
    SingleWalApplyConfig, SqlConfig, SqlDatabase, SqlValue, WalPreallocateConfig,
};
use chrono::Utc;
use serde_json::json;
use tempfile::TempDir;
use tokio::task::JoinSet;

const LARGE_HEX_BYTES: usize = 6400;
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

const CREATE_OUTBOX_SQL: &str = "CREATE TABLE outbox (id BIGINT NOT NULL, shard_key INT NOT NULL, txid BIGINT NOT NULL, event_type TEXT NOT NULL, record_key TEXT NULL, headers TEXT NULL, payload TEXT NOT NULL, created_at TIMESTAMP NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id)";
const CREATE_PART_SQL: &str = "CREATE TABLE outbox_p_0 PARTITION OF outbox FOR VALUES FROM (0) TO (10000000)";
const CREATE_INDEX_SQL: &str = "CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)";

const PG_WRITE_TPS: f64 = 582.18;
const PG_WRITE_SMALL_TPS: f64 = 543.53;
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
            "--poll-rows" => opts.poll_rows = parse_usize(&mut args, "--poll-rows")?,
            "--polls" => opts.polls = parse_usize(&mut args, "--polls")?,
            "--poll-limit" => opts.poll_limit = parse_usize(&mut args, "--poll-limit")?,
            "--write-tx" => opts.write_tx = parse_usize(&mut args, "--write-tx")?,
            "--write-small-tx" => opts.write_small_tx = parse_usize(&mut args, "--write-small-tx")?,
            "--bulk-batch-size" => {
                opts.bulk_batch_size = parse_usize(&mut args, "--bulk-batch-size")?;
            }
            "--bulk-batches" => opts.bulk_batches = parse_usize(&mut args, "--bulk-batches")?,
            "--clients" => opts.clients = parse_usize(&mut args, "--clients")?,
            "--shards" => opts.shards = parse_usize(&mut args, "--shards")?,
            "--async-checkpoint" => opts.async_checkpoint = true,
            "--binary-rpc" => opts.binary_rpc = true,
            "--block-cache-mb" => opts.block_cache_mb = parse_usize(&mut args, "--block-cache-mb")?,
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

fn parse_usize(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<usize, Box<dyn Error>> {
    Ok(args
        .next()
        .ok_or_else(|| format!("missing value for {flag}"))?
        .parse::<usize>()?)
}

fn create_temp_dir(work_dir: Option<&Path>) -> Result<TempDir, Box<dyn Error>> {
    match work_dir {
        Some(dir) => {
            fs::create_dir_all(dir)?;
            Ok(TempDir::new_in(dir)?)
        }
        None => Ok(TempDir::new()?),
    }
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
        let mut raw = Vec::with_capacity(LARGE_HEX_BYTES * 2);
        for _ in 0..(LARGE_HEX_BYTES / 8) {
            let mut val = self.next_u64();
            for _ in 0..16 {
                raw.push(HEX_DIGITS[(val & 0x0f) as usize]);
                val >>= 4;
            }
        }
        if let Ok(text) = std::str::from_utf8(&raw) {
            buf.push_str(text);
        }
        buf.push_str("\"}");
    }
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

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx]
}

fn tuned_lsm(block_cache_mb: Option<usize>) -> CfLsmConfig {
    CfLsmConfig {
        memtable_size_threshold: 16 * 1024 * 1024,
        max_level0_files: 4,
        target_sstable_bytes: 16 * 1024 * 1024,
        level_base_bytes: 64 * 1024 * 1024,
        level_size_multiplier: 10,
        wal_segment_size: 16 * 1024 * 1024,
        max_retained_wal_segments: 4,
        bloom_false_positive_rate: 0.01,
        background_maintenance: BackgroundMaintenanceConfig::enabled(),
        wal_preallocate: WalPreallocateConfig::enabled(),
        block_cache: block_cache_mb
            .map(|mb| BlockCacheConfig::enabled(mb * 1024 * 1024))
            .unwrap_or_default(),
        ..CfLsmConfig::default()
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

#[derive(Debug, Clone)]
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

#[derive(Debug, Clone)]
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

fn bench_poll_comparison(opts: &CliOptions) -> Result<Vec<PollStats>, Box<dyn Error>> {
    let mut results = Vec::new();
    let created_micros = Utc::now().timestamp_micros();
    let target_shard: i32 = 9;
    let load_chunk = 256usize;

    let full_scan_dir = create_temp_dir(opts.work_dir.as_deref())?;
    let full_db = SqlDatabase::open(
        full_scan_dir.path(),
        SqlConfig::column_family_lsm_with(tuned_lsm(None))
            .with_group_commit(GroupCommitConfig::enabled())
            .with_binary_batch(BinaryBatchConfig::enabled()),
    )?;
    full_db.execute(CREATE_OUTBOX_SQL)?;
    full_db.execute(CREATE_PART_SQL)?;
    load_poll_rows(&full_db, opts.poll_rows, load_chunk, target_shard, created_micros)?;
    let full_stats =
        run_sql_poll_loop(&full_db, "sql_full_scan", target_shard, opts.polls, opts.poll_limit)?;
    results.push(full_stats);
    drop(full_db);

    let idx_dir = create_temp_dir(opts.work_dir.as_deref())?;
    let mut flushed_lsm = tuned_lsm(None);
    flushed_lsm.memtable_size_threshold = 1024 * 1024;
    let idx_db = SqlDatabase::open(
        idx_dir.path(),
        SqlConfig::column_family_lsm_with(flushed_lsm)
            .with_group_commit(GroupCommitConfig::enabled())
            .with_secondary_indexes(SecondaryIndexConfig::enabled())
            .with_binary_batch(BinaryBatchConfig::enabled()),
    )?;
    idx_db.execute(CREATE_OUTBOX_SQL)?;
    idx_db.execute(CREATE_PART_SQL)?;
    idx_db.execute(CREATE_INDEX_SQL)?;
    load_poll_rows(&idx_db, opts.poll_rows, load_chunk, target_shard, created_micros)?;

    let sql_idx_stats =
        run_sql_poll_loop(&idx_db, "sql_index_scan", target_shard, opts.polls, opts.poll_limit)?;
    results.push(sql_idx_stats);

    let bin_idx_stats = run_binary_poll_loop(
        &idx_db,
        "binary_index_fetch",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?;
    results.push(bin_idx_stats);
    drop(idx_db);

    let mut cached_lsm = tuned_lsm(Some(opts.block_cache_mb));
    cached_lsm.memtable_size_threshold = 1024 * 1024;
    let cached_db = SqlDatabase::open(
        idx_dir.path(),
        SqlConfig::column_family_lsm_with(cached_lsm)
            .with_group_commit(GroupCommitConfig::enabled())
            .with_secondary_indexes(SecondaryIndexConfig::enabled())
            .with_binary_batch(BinaryBatchConfig::enabled()),
    )?;

    let _ = run_sql_poll_loop(
        &cached_db,
        "sql_index_scan_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?;
    let sql_cached_stats = run_sql_poll_loop(
        &cached_db,
        "sql_index_scan_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?;
    results.push(sql_cached_stats);

    let _ = run_binary_poll_loop(
        &cached_db,
        "binary_index_fetch_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?;
    let bin_cached_stats = run_binary_poll_loop(
        &cached_db,
        "binary_index_fetch_cached",
        target_shard,
        opts.polls,
        opts.poll_limit,
    )?;
    results.push(bin_cached_stats);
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
    lats.sort_by(|a, b| a.total_cmp(b));
    let cache = db.block_cache_metrics()?;
    Ok(PollStats {
        mode,
        polls: lats.len(),
        total_events,
        avg_ms: lats.iter().sum::<f64>() / lats.len().max(1) as f64,
        p99_ms: percentile(&lats, 0.99),
        events_per_sec: if wall_secs > 0.0 {
            total_events as f64 / wall_secs
        } else {
            0.0
        },
        cache_hits: cache.hits,
        cache_misses: cache.misses,
        cache_bytes_used: cache.bytes_used,
    })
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
    lats.sort_by(|a, b| a.total_cmp(b));
    let cache = db.block_cache_metrics()?;
    Ok(PollStats {
        mode,
        polls: lats.len(),
        total_events,
        avg_ms: lats.iter().sum::<f64>() / lats.len().max(1) as f64,
        p99_ms: percentile(&lats, 0.99),
        events_per_sec: if wall_secs > 0.0 {
            total_events as f64 / wall_secs
        } else {
            0.0
        },
        cache_hits: cache.hits,
        cache_misses: cache.misses,
        cache_bytes_used: cache.bytes_used,
    })
}

#[allow(clippy::too_many_arguments)]
async fn bench_single_raft(
    opts: &CliOptions,
    durability: DurabilityMode,
    large_payload: bool,
    async_checkpoint: bool,
    binary_rpc: bool,
    block_cache_mb: Option<usize>,
    batch_rows: usize,
    total_batches: usize,
    label: String,
) -> Result<WriteStats, Box<dyn Error>> {
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    let mut members = std::collections::BTreeMap::new();
    for node_id in 1u64..=3 {
        let dir = create_temp_dir(opts.work_dir.as_deref())?;
        let mut cfg = tuned_raft_cfg(
            node_id,
            durability,
            500,
            async_checkpoint,
            binary_rpc,
            block_cache_mb,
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

    leader.execute_async(CREATE_OUTBOX_SQL).await?;
    leader.execute_async(CREATE_PART_SQL).await?;
    leader.execute_async(CREATE_INDEX_SQL).await?;

    let next_id = Arc::new(AtomicI64::new(1));
    let created_micros = Utc::now().timestamp_micros();
    let payload_len = if large_payload { LARGE_HEX_BYTES * 2 + 12 } else { 2 };
    let base = total_batches / opts.clients;
    let rem = total_batches % opts.clients;
    let mut join_set = JoinSet::new();
    let wall_start = Instant::now();
    for client_idx in 0..opts.clients {
        let count = base + usize::from(client_idx < rem);
        let leader_ref = Arc::clone(&leader);
        let id_gen = Arc::clone(&next_id);
        let shard = ((client_idx % 8) + 1) as i32;
        join_set.spawn(async move {
            let mut rng = XorShift64::new(0xfeed_face_0000_0000u64 ^ (client_idx as u64 + 1));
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
                leader_ref
                    .append_binary_batch_async(BinaryAppendBatch {
                        table: "outbox".to_string(),
                        rows,
                    })
                    .await
                    .map_err(|e| e.to_string())?;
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
    for node in nodes {
        node.shutdown().await?;
    }
    drop(dirs);
    all_lats.sort_by(|a, b| a.total_cmp(b));
    let msgs = total_batches * batch_rows;
    let payload_bytes = msgs * payload_len;
    Ok(WriteStats {
        label,
        msgs,
        payload_bytes,
        wall_secs,
        msg_per_sec: if wall_secs > 0.0 {
            msgs as f64 / wall_secs
        } else {
            0.0
        },
        mb_per_sec: if wall_secs > 0.0 {
            payload_bytes as f64 / (1024.0 * 1024.0) / wall_secs
        } else {
            0.0
        },
        avg_ms: all_lats.iter().sum::<f64>() / all_lats.len().max(1) as f64,
        p99_ms: percentile(&all_lats, 0.99),
    })
}

#[allow(clippy::too_many_arguments)]
async fn bench_multi_raft(
    opts: &CliOptions,
    durability: DurabilityMode,
    large_payload: bool,
    async_checkpoint: bool,
    binary_rpc: bool,
    block_cache_mb: Option<usize>,
    batch_rows: usize,
    total_batches: usize,
    label: String,
) -> Result<WriteStats, Box<dyn Error>> {
    let dir = create_temp_dir(opts.work_dir.as_deref())?;
    let cfg = MultiRaftConfig::enabled(
        opts.shards,
        3,
        tuned_raft_cfg(
            1,
            durability,
            500,
            async_checkpoint,
            binary_rpc,
            block_cache_mb,
        ),
    );
    let cluster = Arc::new(MultiRaftCluster::start(dir.path(), cfg).await?);
    cluster.execute_ddl_all_shards(CREATE_OUTBOX_SQL).await?;
    cluster.execute_ddl_all_shards(CREATE_PART_SQL).await?;
    cluster.execute_ddl_all_shards(CREATE_INDEX_SQL).await?;

    let next_id = Arc::new(AtomicI64::new(1));
    let created_micros = Utc::now().timestamp_micros();
    let payload_len = if large_payload { LARGE_HEX_BYTES * 2 + 12 } else { 2 };
    let base = total_batches / opts.clients;
    let rem = total_batches % opts.clients;
    let mut join_set = JoinSet::new();
    let wall_start = Instant::now();
    for client_idx in 0..opts.clients {
        let count = base + usize::from(client_idx < rem);
        let cluster_ref = Arc::clone(&cluster);
        let id_gen = Arc::clone(&next_id);
        let shard_key = client_idx as i64;
        join_set.spawn(async move {
            let mut rng = XorShift64::new(0xdead_beef_0000_0000u64 ^ (client_idx as u64 + 1));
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
                    rows.push(make_row(id, shard_key as i32, &payload, created_micros));
                }
                let t0 = Instant::now();
                cluster_ref
                    .append_binary_batch(
                        shard_key,
                        BinaryAppendBatch {
                            table: "outbox".to_string(),
                            rows,
                        },
                    )
                    .await
                    .map_err(|e| e.to_string())?;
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
    let cluster = Arc::try_unwrap(cluster).map_err(|_| "cluster Arc still shared")?;
    cluster.shutdown().await?;
    all_lats.sort_by(|a, b| a.total_cmp(b));
    let msgs = total_batches * batch_rows;
    let payload_bytes = msgs * payload_len;
    Ok(WriteStats {
        label,
        msgs,
        payload_bytes,
        wall_secs,
        msg_per_sec: if wall_secs > 0.0 {
            msgs as f64 / wall_secs
        } else {
            0.0
        },
        mb_per_sec: if wall_secs > 0.0 {
            payload_bytes as f64 / (1024.0 * 1024.0) / wall_secs
        } else {
            0.0
        },
        avg_ms: all_lats.iter().sum::<f64>() / all_lats.len().max(1) as f64,
        p99_ms: percentile(&all_lats, 0.99),
    })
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
            write_results.push(
                bench_single_raft(
                    &opts,
                    DurabilityMode::Fsync,
                    false,
                    opts.async_checkpoint,
                    opts.binary_rpc,
                    None,
                    1,
                    opts.write_small_tx,
                    "1-raft single-wal fsync small 1r".to_string(),
                )
                .await?,
            );
            write_results.push(
                bench_single_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    false,
                    opts.async_checkpoint,
                    opts.binary_rpc,
                    None,
                    1,
                    opts.write_small_tx,
                    "1-raft single-wal qmem small 1r".to_string(),
                )
                .await?,
            );
            write_results.push(
                bench_single_raft(
                    &opts,
                    DurabilityMode::Fsync,
                    true,
                    opts.async_checkpoint,
                    opts.binary_rpc,
                    None,
                    1,
                    opts.write_tx,
                    "1-raft single-wal fsync 12.8k 1r".to_string(),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::Fsync,
                    false,
                    opts.async_checkpoint,
                    opts.binary_rpc,
                    None,
                    1,
                    opts.write_small_tx,
                    format!("{}-raft single-wal fsync small 1r", opts.shards),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    false,
                    opts.async_checkpoint,
                    opts.binary_rpc,
                    None,
                    1,
                    opts.write_small_tx,
                    format!("{}-raft single-wal qmem small 1r", opts.shards),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    false,
                    false,
                    opts.binary_rpc,
                    None,
                    opts.bulk_batch_size,
                    opts.bulk_batches,
                    format!(
                        "{}-raft single-wal qmem small {}r",
                        opts.shards, opts.bulk_batch_size
                    ),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    true,
                    false,
                    opts.binary_rpc,
                    None,
                    opts.bulk_batch_size,
                    opts.bulk_batches / 4,
                    format!(
                        "{}-raft single-wal qmem 12.8k {}r",
                        opts.shards, opts.bulk_batch_size
                    ),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    false,
                    true,
                    opts.binary_rpc,
                    None,
                    opts.bulk_batch_size,
                    opts.bulk_batches,
                    format!(
                        "{}-raft qmem small {}r async-ckpt",
                        opts.shards, opts.bulk_batch_size
                    ),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    true,
                    true,
                    opts.binary_rpc,
                    None,
                    opts.bulk_batch_size,
                    opts.bulk_batches / 4,
                    format!(
                        "{}-raft qmem 12.8k {}r async-ckpt",
                        opts.shards, opts.bulk_batch_size
                    ),
                )
                .await?,
            );
            write_results.push(
                bench_single_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    false,
                    true,
                    true,
                    Some(opts.block_cache_mb),
                    1,
                    opts.write_small_tx,
                    "1-raft qmem small 1r bin+cache".to_string(),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    false,
                    true,
                    true,
                    Some(opts.block_cache_mb),
                    1,
                    opts.write_small_tx,
                    format!("{}-raft qmem small 1r bin+cache", opts.shards),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    false,
                    true,
                    true,
                    Some(opts.block_cache_mb),
                    opts.bulk_batch_size,
                    opts.bulk_batches,
                    format!(
                        "{}-raft qmem small {}r bin+cache",
                        opts.shards, opts.bulk_batch_size
                    ),
                )
                .await?,
            );
            write_results.push(
                bench_multi_raft(
                    &opts,
                    DurabilityMode::QuorumMemory,
                    true,
                    true,
                    true,
                    Some(opts.block_cache_mb),
                    opts.bulk_batch_size,
                    opts.bulk_batches / 4,
                    format!(
                        "{}-raft qmem 12.8k {}r bin+cache",
                        opts.shards, opts.bulk_batch_size
                    ),
                )
                .await?,
            );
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
            "poll_results": poll_results.iter().map(|s| json!({
                "mode": s.mode,
                "polls": s.polls,
                "total_events": s.total_events,
                "avg_ms": s.avg_ms,
                "p99_ms": s.p99_ms,
                "events_per_sec": s.events_per_sec,
                "cache_hits": s.cache_hits,
                "cache_misses": s.cache_misses,
                "cache_bytes_used": s.cache_bytes_used,
            })).collect::<Vec<_>>(),
            "write_results": write_results.iter().map(|s| json!({
                "label": s.label,
                "msgs": s.msgs,
                "payload_bytes": s.payload_bytes,
                "wall_secs": s.wall_secs,
                "msg_per_sec": s.msg_per_sec,
                "mb_per_sec": s.mb_per_sec,
                "avg_ms": s.avg_ms,
                "p99_ms": s.p99_ms,
            })).collect::<Vec<_>>(),
        })
    );
    Ok(())
}
