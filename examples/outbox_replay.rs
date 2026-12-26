use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use ceredb::sql::ScanAccess;
use ceredb::{
    BackgroundMaintenanceConfig, CfLsmConfig, CommitDelayConfig, GroupCommitConfig,
    MultiClientServer, QueryResult, ResponseStatus, ServerConfig, SqlCommitMetricsSnapshot,
    SqlConfig, SqlDatabase, SqlEntrypoint, SqlStorageBackend, SqlValue, TcpClient, TcpTransport,
    TokioSpawner, WalPreallocateConfig,
};
use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

const LARGE_HEX_BYTES: usize = 6400;
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

const PG_CYCLE_TPS: f64 = 137.24;
const PG_CYCLE_AVG_MS: f64 = 7.286;
const PG_WRITE_TPS: f64 = 582.18;
const PG_WRITE_AVG_MS: f64 = 13.742;
const PG_WRITE_SMALL_TPS: f64 = 543.53;
const PG_WRITE_SMALL_AVG_MS: f64 = 14.719;
const PG_E2E_RUNS_EPS: [f64; 5] = [27698.0, 25803.0, 29029.0, 26104.0, 27078.0];
const PG_E2E_MEDIAN_EPS: f64 = 27078.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackendArg {
    CfLsm,
    BTree,
    Both,
}

impl BackendArg {
    fn selected(self) -> Vec<SqlStorageBackend> {
        match self {
            BackendArg::CfLsm => vec![SqlStorageBackend::ColumnFamilyLsm],
            BackendArg::BTree => vec![SqlStorageBackend::PagedBTree],
            BackendArg::Both => vec![
                SqlStorageBackend::ColumnFamilyLsm,
                SqlStorageBackend::PagedBTree,
            ],
        }
    }
}

fn backend_label(backend: SqlStorageBackend) -> &'static str {
    match backend {
        SqlStorageBackend::ColumnFamilyLsm => "cf-lsm",
        SqlStorageBackend::PagedBTree => "btree",
    }
}

#[derive(Debug, Clone, Copy)]
struct BenchTuning {
    group_commit: bool,
    bg_maintenance: bool,
    wal_prealloc: bool,
    commit_delay_us: u64,
    memtable_mb: u64,
    wal_mb: u64,
}

impl Default for BenchTuning {
    fn default() -> Self {
        Self {
            group_commit: false,
            bg_maintenance: false,
            wal_prealloc: false,
            commit_delay_us: 0,
            memtable_mb: 16,
            wal_mb: 16,
        }
    }
}

fn sql_config_for(backend: SqlStorageBackend, tuning: BenchTuning) -> SqlConfig {
    let base = match backend {
        SqlStorageBackend::ColumnFamilyLsm => {
            let lsm = CfLsmConfig {
                memtable_size_threshold: (tuning.memtable_mb as usize) * 1024 * 1024,
                target_sstable_bytes: tuning.memtable_mb * 1024 * 1024,
                level_base_bytes: tuning.memtable_mb * 4 * 1024 * 1024,
                wal_segment_size: tuning.wal_mb * 1024 * 1024,
                background_maintenance: if tuning.bg_maintenance {
                    BackgroundMaintenanceConfig::enabled()
                } else {
                    BackgroundMaintenanceConfig::default()
                },
                wal_preallocate: if tuning.wal_prealloc {
                    WalPreallocateConfig::enabled()
                } else {
                    WalPreallocateConfig::default()
                },
                ..CfLsmConfig::default()
            };
            SqlConfig::column_family_lsm_with(lsm)
        }
        SqlStorageBackend::PagedBTree => SqlConfig::paged_btree(),
    };
    if tuning.group_commit {
        let mut gc = GroupCommitConfig::enabled();
        if tuning.commit_delay_us > 0 {
            gc = gc.with_commit_delay(CommitDelayConfig::enabled(tuning.commit_delay_us));
        }
        base.with_group_commit(gc)
    } else {
        base
    }
}

#[derive(Debug, Clone)]
struct CliOptions {
    backend: BackendArg,
    cycle_tx: usize,
    write_tx: usize,
    write_small_tx: usize,
    clients: usize,
    e2e_runs: usize,
    e2e_events: usize,
    e2e_batch: usize,
    skip_replay: bool,
    skip_bench: bool,
    tuning: BenchTuning,
    via_tcp: bool,
    work_dir: Option<PathBuf>,
}

impl Default for CliOptions {
    fn default() -> Self {
        Self {
            backend: BackendArg::Both,
            cycle_tx: 3000,
            write_tx: 16000,
            write_small_tx: 16000,
            clients: 8,
            e2e_runs: 5,
            e2e_events: 500,
            e2e_batch: 100,
            skip_replay: false,
            skip_bench: false,
            tuning: BenchTuning::default(),
            via_tcp: false,
            work_dir: None,
        }
    }
}

fn parse_args() -> Result<CliOptions, Box<dyn Error>> {
    let mut opts = CliOptions::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--backend" => {
                let raw = args.next().ok_or("missing value for --backend")?;
                opts.backend = match raw.as_str() {
                    "cf-lsm" => BackendArg::CfLsm,
                    "btree" => BackendArg::BTree,
                    "both" => BackendArg::Both,
                    other => return Err(format!("invalid --backend value: {other}").into()),
                };
            }
            "--cycle-tx" => opts.cycle_tx = parse_usize_arg(&mut args, "--cycle-tx")?,
            "--write-tx" => opts.write_tx = parse_usize_arg(&mut args, "--write-tx")?,
            "--write-small-tx" => {
                opts.write_small_tx = parse_usize_arg(&mut args, "--write-small-tx")?;
            }
            "--clients" => opts.clients = parse_usize_arg(&mut args, "--clients")?,
            "--e2e-runs" => opts.e2e_runs = parse_usize_arg(&mut args, "--e2e-runs")?,
            "--e2e-events" => opts.e2e_events = parse_usize_arg(&mut args, "--e2e-events")?,
            "--e2e-batch" => opts.e2e_batch = parse_usize_arg(&mut args, "--e2e-batch")?,
            "--skip-replay" => opts.skip_replay = true,
            "--skip-bench" => opts.skip_bench = true,
            "--group-commit" => opts.tuning.group_commit = true,
            "--bg-maintenance" => opts.tuning.bg_maintenance = true,
            "--wal-prealloc" => opts.tuning.wal_prealloc = true,
            "--commit-delay-us" => {
                opts.tuning.commit_delay_us = parse_u64_arg(&mut args, "--commit-delay-us")?;
            }
            "--memtable-mb" => {
                opts.tuning.memtable_mb = parse_u64_arg(&mut args, "--memtable-mb")?;
            }
            "--wal-mb" => {
                opts.tuning.wal_mb = parse_u64_arg(&mut args, "--wal-mb")?;
            }
            "--optimized" => {
                opts.tuning.group_commit = true;
                opts.tuning.bg_maintenance = true;
                opts.tuning.wal_prealloc = true;
                opts.tuning.commit_delay_us = 500;
            }
            "--via-tcp" => opts.via_tcp = true,
            "--work-dir" => {
                let raw = args.next().ok_or("missing value for --work-dir")?;
                opts.work_dir = Some(PathBuf::from(raw));
            }
            "--smoke" => {
                opts.cycle_tx = 20;
                opts.write_tx = 40;
                opts.write_small_tx = 40;
                opts.e2e_runs = 2;
                opts.e2e_events = 50;
                opts.e2e_batch = 10;
            }
            "--help" | "-h" => {
                println!(
                    "usage: outbox_replay [--backend cf-lsm|btree|both] [--work-dir PATH] [--group-commit] [--bg-maintenance] [--wal-prealloc] [--commit-delay-us N] [--memtable-mb N] [--wal-mb N] [--optimized] [--via-tcp] [--cycle-tx N] [--write-tx N] [--write-small-tx N] [--clients N] [--e2e-runs N] [--e2e-events N] [--e2e-batch N] [--skip-replay] [--skip-bench] [--smoke]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown flag: {other}").into()),
        }
    }
    if opts.clients == 0 {
        return Err("--clients must be at least 1".into());
    }
    if opts.e2e_batch == 0 {
        return Err("--e2e-batch must be at least 1".into());
    }
    if opts.e2e_events == 0 {
        return Err("--e2e-events must be at least 1".into());
    }
    if opts.e2e_runs == 0 {
        return Err("--e2e-runs must be at least 1".into());
    }
    if opts.tuning.memtable_mb == 0 || opts.tuning.wal_mb == 0 {
        return Err("--memtable-mb and --wal-mb must be at least 1".into());
    }
    if opts.tuning.commit_delay_us > 0 && !opts.tuning.group_commit {
        return Err("--commit-delay-us requires --group-commit".into());
    }
    Ok(opts)
}

fn parse_usize_arg(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<usize, Box<dyn Error>> {
    let raw = args.next().ok_or_else(|| format!("missing value for {flag}"))?;
    let val = raw.parse::<usize>()?;
    Ok(val)
}

fn parse_u64_arg(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<u64, Box<dyn Error>> {
    let raw = args.next().ok_or_else(|| format!("missing value for {flag}"))?;
    let val = raw.parse::<u64>()?;
    Ok(val)
}

#[derive(Debug)]
enum OutboxError {
    StartPolicyRequired,
    OffsetOutOfRange,
    Backend(String),
}

impl fmt::Display for OutboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OutboxError::StartPolicyRequired => {
                write!(f, "start policy is required (earliest or latest)")
            }
            OutboxError::OffsetOutOfRange => {
                write!(f, "outbox offset out of range: retained partition dropped")
            }
            OutboxError::Backend(msg) => write!(f, "{msg}"),
        }
    }
}

impl Error for OutboxError {}

impl From<ceredb::error::DBError> for OutboxError {
    fn from(err: ceredb::error::DBError) -> Self {
        OutboxError::Backend(err.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Cursor {
    txid: i64,
    id: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartPolicy {
    Earliest,
    Latest,
}

#[derive(Debug, Clone)]
struct PartitionMeta {
    name: String,
    lo: i64,
    hi: i64,
}

#[derive(Debug, Clone)]
struct Event {
    id: i64,
    txid: i64,
    shard_key: i32,
    event_type: String,
    record_key: Option<String>,
    headers: Option<String>,
    payload: String,
}

impl Event {
    fn cursor(&self) -> Cursor {
        Cursor {
            txid: self.txid,
            id: self.id,
        }
    }
}

struct OutboxStore {
    db: Arc<SqlDatabase>,
    next_id: AtomicI64,
    partitions: Mutex<BTreeMap<i64, PartitionMeta>>,
    partition_size: i64,
}

impl OutboxStore {
    fn open(
        root: &Path,
        backend: SqlStorageBackend,
        tuning: BenchTuning,
        partition_size: i64,
    ) -> Result<Self, OutboxError> {
        if partition_size <= 0 {
            return Err(OutboxError::Backend("partition_size must be positive".to_string()));
        }
        let db = Arc::new(SqlDatabase::open(root, sql_config_for(backend, tuning))?);
        db.execute(
            "CREATE TABLE outbox (id BIGINT NOT NULL, shard_key INT NOT NULL, txid BIGINT NOT NULL, event_type TEXT NOT NULL, record_key TEXT NULL, headers TEXT NULL, payload TEXT NOT NULL, created_at TIMESTAMP NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        )?;
        db.execute(
            "CREATE TABLE outbox_consumer_offsets (consumer_group TEXT NOT NULL, shard_key INT NOT NULL, last_seen_txid BIGINT NOT NULL, last_seen_id BIGINT NOT NULL, updated_at TIMESTAMP NOT NULL, PRIMARY KEY (consumer_group, shard_key))",
        )?;
        Ok(Self {
            db,
            next_id: AtomicI64::new(1),
            partitions: Mutex::new(BTreeMap::new()),
            partition_size,
        })
    }

    fn last_id(&self) -> i64 {
        self.next_id.load(Ordering::Relaxed).saturating_sub(1).max(1)
    }

    fn advance_next_id_to(&self, next_val: i64) {
        self.next_id.store(next_val, Ordering::Relaxed);
    }

    fn ensure_partitions(&self, premake: i64) -> Result<usize, OutboxError> {
        let cur_bucket = self.last_id() / self.partition_size;
        let mut parts = self
            .partitions
            .lock()
            .map_err(|_| OutboxError::Backend("partitions mutex poisoned".to_string()))?;
        let mut created = 0usize;
        for bucket in cur_bucket..=cur_bucket + premake {
            if parts.contains_key(&bucket) {
                continue;
            }
            let lo = bucket * self.partition_size + 1;
            let hi = lo + self.partition_size;
            let name = format!("outbox_p_{bucket}");
            let ddl = format!(
                "CREATE TABLE {name} PARTITION OF outbox FOR VALUES FROM ({lo}) TO ({hi})"
            );
            self.db.execute(&ddl)?;
            parts.insert(bucket, PartitionMeta { name, lo, hi });
            created += 1;
        }
        Ok(created)
    }

    fn insert_event(
        &self,
        shard_key: i32,
        event_type: &str,
        record_key: Option<&str>,
        headers: Option<&str>,
        payload: &str,
        created_at: DateTime<Utc>,
    ) -> Result<(i64, i64), OutboxError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let txid = id;
        let sql = format!(
            "INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES ({id}, {shard_key}, {txid}, {}, {}, {}, {}, {})",
            sql_quote(event_type),
            sql_opt_quote(record_key),
            sql_opt_quote(headers),
            sql_quote(payload),
            sql_quote(&created_at.to_rfc3339()),
        );
        self.db.execute(&sql)?;
        Ok((id, txid))
    }

    fn min_retained_id(&self) -> Result<Option<i64>, OutboxError> {
        let parts = self
            .partitions
            .lock()
            .map_err(|_| OutboxError::Backend("partitions mutex poisoned".to_string()))?;
        Ok(parts.values().next().map(|m| m.lo))
    }

    fn offset_out_of_range(&self, last_seen_id: i64) -> Result<bool, OutboxError> {
        let Some(min_lo) = self.min_retained_id()? else {
            return Ok(false);
        };
        Ok(min_lo > 1 && last_seen_id < min_lo - 1)
    }

    fn reap_partitions_retention(
        &self,
        min_retention: Duration,
        max_retention: Duration,
        now: DateTime<Utc>,
    ) -> Result<usize, OutboxError> {
        if max_retention < min_retention {
            return Err(OutboxError::Backend(
                "max_retention must be >= min_retention".to_string(),
            ));
        }
        let seq_last = self.last_id();
        let candidates: Vec<(i64, PartitionMeta)> = {
            let parts = self
                .partitions
                .lock()
                .map_err(|_| OutboxError::Backend("partitions mutex poisoned".to_string()))?;
            parts.iter().map(|(&b, m)| (b, m.clone())).collect()
        };

        let mut dropped = 0usize;
        for (bucket, meta) in candidates {
            if seq_last < meta.hi - 1 {
                continue;
            }
            let query = format!("SELECT created_at, shard_key, txid, id FROM {}", meta.name);
            let rows = expect_rows(self.db.execute(&query)?)?;
            if rows.is_empty() {
                continue;
            }
            let mut max_created_micros: Option<i64> = None;
            let mut part_rows = Vec::with_capacity(rows.len());
            for row in rows {
                let ts = as_timestamp(&row[0])?;
                let shard = as_int(&row[1])?;
                let txid = as_bigint(&row[2])?;
                let id = as_bigint(&row[3])?;
                max_created_micros = Some(max_created_micros.map_or(ts, |prev| prev.max(ts)));
                part_rows.push((shard, Cursor { txid, id }));
            }
            let Some(max_micros) = max_created_micros else {
                continue;
            };
            let max_created = DateTime::<Utc>::from_timestamp_micros(max_micros)
                .ok_or_else(|| OutboxError::Backend("invalid timestamp in partition".to_string()))?;
            let age = now - max_created;
            if age < min_retention {
                continue;
            }
            if age < max_retention && !self.partition_fully_consumed(&part_rows)? {
                continue;
            }
            self.db.execute(&format!("DROP TABLE {}", meta.name))?;
            let mut parts = self
                .partitions
                .lock()
                .map_err(|_| OutboxError::Backend("partitions mutex poisoned".to_string()))?;
            parts.remove(&bucket);
            dropped += 1;
        }
        Ok(dropped)
    }

    fn partition_fully_consumed(&self, part_rows: &[(i32, Cursor)]) -> Result<bool, OutboxError> {
        let offset_rows = expect_rows(self.db.execute(
            "SELECT consumer_group, shard_key, last_seen_txid, last_seen_id FROM outbox_consumer_offsets",
        )?)?;
        let mut groups = HashSet::new();
        let mut offsets: HashMap<(String, i32), Cursor> = HashMap::new();
        for row in offset_rows {
            let group = as_text(&row[0])?;
            let shard = as_int(&row[1])?;
            let txid = as_bigint(&row[2])?;
            let id = as_bigint(&row[3])?;
            groups.insert(group.clone());
            offsets.insert((group, shard), Cursor { txid, id });
        }
        if groups.is_empty() {
            return Ok(false);
        }
        for (shard, cur) in part_rows {
            for group in &groups {
                let Some(off) = offsets.get(&(group.clone(), *shard)) else {
                    return Ok(false);
                };
                if cur > off {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

struct OutboxConsumer {
    store: Arc<OutboxStore>,
    group: String,
    batch_size: usize,
    start_policy: Option<StartPolicy>,
    local_offsets: HashMap<i32, Cursor>,
}

impl OutboxConsumer {
    fn new(
        store: Arc<OutboxStore>,
        group: impl Into<String>,
        batch_size: usize,
        start_policy: Option<StartPolicy>,
        initial_offsets: HashMap<i32, Cursor>,
    ) -> Self {
        Self {
            store,
            group: group.into(),
            batch_size,
            start_policy,
            local_offsets: initial_offsets,
        }
    }

    fn local_offset(&self, shard_key: i32) -> Option<Cursor> {
        self.local_offsets.get(&shard_key).copied()
    }

    fn read_server_offset(&self, shard_key: i32) -> Result<Option<Cursor>, OutboxError> {
        let sql = format!(
            "SELECT last_seen_txid, last_seen_id FROM outbox_consumer_offsets WHERE consumer_group = {} AND shard_key = {shard_key}",
            sql_quote(&self.group),
        );
        let rows = expect_rows(self.store.db.execute(&sql)?)?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        Ok(Some(Cursor {
            txid: as_bigint(&row[0])?,
            id: as_bigint(&row[1])?,
        }))
    }

    fn upsert_offset_raw(&self, shard_key: i32, cur: Cursor) -> Result<(), OutboxError> {
        let ts = Utc::now().to_rfc3339();
        let existing = self.read_server_offset(shard_key)?;
        if existing.is_some() {
            let sql = format!(
                "UPDATE outbox_consumer_offsets SET last_seen_txid = {}, last_seen_id = {}, updated_at = {} WHERE consumer_group = {} AND shard_key = {shard_key}",
                cur.txid,
                cur.id,
                sql_quote(&ts),
                sql_quote(&self.group),
            );
            self.store.db.execute(&sql)?;
        } else {
            let sql = format!(
                "INSERT INTO outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id, updated_at) VALUES ({}, {shard_key}, {}, {}, {})",
                sql_quote(&self.group),
                cur.txid,
                cur.id,
                sql_quote(&ts),
            );
            self.store.db.execute(&sql)?;
        }
        Ok(())
    }

    fn load_offset(&mut self, shard_key: i32) -> Result<Cursor, OutboxError> {
        let mut server_cur = self.read_server_offset(shard_key)?;
        let local_cur = self.local_offsets.get(&shard_key).copied();
        if server_cur.is_none() && local_cur.is_none() {
            let policy = self.start_policy.ok_or(OutboxError::StartPolicyRequired)?;
            let min_lo = self.store.min_retained_id()?.unwrap_or(1);
            let floor_id = min_lo.saturating_sub(1);
            let registered = match policy {
                StartPolicy::Earliest => Cursor {
                    txid: 0,
                    id: floor_id,
                },
                StartPolicy::Latest => {
                    let sql = format!(
                        "SELECT txid, id FROM outbox WHERE shard_key = {shard_key} ORDER BY txid DESC, id DESC LIMIT 1"
                    );
                    let rows = expect_rows(self.store.db.execute(&sql)?)?;
                    if let Some(row) = rows.first() {
                        Cursor {
                            txid: as_bigint(&row[0])?,
                            id: as_bigint(&row[1])?,
                        }
                    } else {
                        Cursor {
                            txid: 0,
                            id: floor_id,
                        }
                    }
                }
            };
            self.upsert_offset_raw(shard_key, registered)?;
            server_cur = Some(registered);
        }
        let effective = match (server_cur, local_cur) {
            (Some(s), Some(l)) => s.max(l),
            (Some(s), None) => s,
            (None, Some(l)) => l,
            (None, None) => return Err(OutboxError::StartPolicyRequired),
        };
        self.local_offsets.insert(shard_key, effective);
        Ok(effective)
    }

    fn poll_batch(&self, shard_key: i32, after: Cursor) -> Result<Vec<Event>, OutboxError> {
        if self.store.offset_out_of_range(after.id)? {
            return Err(OutboxError::OffsetOutOfRange);
        }
        let sql = format!(
            "SELECT id, txid, shard_key, event_type, record_key, headers, payload FROM outbox WHERE shard_key = {shard_key} AND (txid > {} OR (txid = {} AND id > {})) ORDER BY txid ASC, id ASC LIMIT {}",
            after.txid, after.txid, after.id, self.batch_size
        );
        let rows = expect_rows(self.store.db.execute(&sql)?)?;
        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            events.push(Event {
                id: as_bigint(&row[0])?,
                txid: as_bigint(&row[1])?,
                shard_key: as_int(&row[2])?,
                event_type: as_text(&row[3])?,
                record_key: as_opt_text(&row[4])?,
                headers: as_opt_text(&row[5])?,
                payload: as_text(&row[6])?,
            });
        }
        Ok(events)
    }

    fn commit_offset(&mut self, shard_key: i32, cur: Cursor) -> Result<(), OutboxError> {
        let existing = self.read_server_offset(shard_key)?;
        let should_write = match existing {
            Some(prev) => cur > prev,
            None => true,
        };
        if should_write {
            self.upsert_offset_raw(shard_key, cur)?;
        }
        self.local_offsets
            .entry(shard_key)
            .and_modify(|prev| {
                if cur > *prev {
                    *prev = cur;
                }
            })
            .or_insert(cur);
        Ok(())
    }

    fn seek(&mut self, shard_key: i32, target: Cursor) -> Result<(), OutboxError> {
        if self.store.offset_out_of_range(target.id)? {
            return Err(OutboxError::OffsetOutOfRange);
        }
        self.upsert_offset_raw(shard_key, target)?;
        self.local_offsets.insert(shard_key, target);
        Ok(())
    }
}

fn sql_quote(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "''"))
}

fn sql_opt_quote(raw: Option<&str>) -> String {
    match raw {
        Some(v) => sql_quote(v),
        None => "NULL".to_string(),
    }
}

fn expect_rows(result: QueryResult) -> Result<Vec<Vec<SqlValue>>, OutboxError> {
    match result {
        QueryResult::Rows { rows, .. } => Ok(rows),
        other => Err(OutboxError::Backend(format!("expected rows, got {other:?}"))),
    }
}

fn as_int(value: &SqlValue) -> Result<i32, OutboxError> {
    match value {
        SqlValue::Int(v) => Ok(*v),
        other => Err(OutboxError::Backend(format!("expected INT, got {other:?}"))),
    }
}

fn as_bigint(value: &SqlValue) -> Result<i64, OutboxError> {
    match value {
        SqlValue::BigInt(v) => Ok(*v),
        other => Err(OutboxError::Backend(format!("expected BIGINT, got {other:?}"))),
    }
}

fn as_timestamp(value: &SqlValue) -> Result<i64, OutboxError> {
    match value {
        SqlValue::Timestamp(v) => Ok(*v),
        other => Err(OutboxError::Backend(format!("expected TIMESTAMP, got {other:?}"))),
    }
}

fn as_text(value: &SqlValue) -> Result<String, OutboxError> {
    match value {
        SqlValue::Text(v) => Ok(v.clone()),
        other => Err(OutboxError::Backend(format!("expected TEXT, got {other:?}"))),
    }
}

fn as_opt_text(value: &SqlValue) -> Result<Option<String>, OutboxError> {
    match value {
        SqlValue::Null => Ok(None),
        SqlValue::Text(v) => Ok(Some(v.clone())),
        other => Err(OutboxError::Backend(format!("expected nullable TEXT, got {other:?}"))),
    }
}

struct XorShift64 {
    state: u64,
}

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 { 0x9e37_79b9_7f4a_7c15 } else { seed },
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

fn walk_bytes(path: &Path) -> std::io::Result<u64> {
    if !path.exists() {
        return Ok(0);
    }
    let mut total = 0u64;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        if meta.is_dir() {
            total += walk_bytes(&entry.path())?;
        } else {
            total += meta.len();
        }
    }
    Ok(total)
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx]
}

fn median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 0 {
        (sorted[mid - 1] + sorted[mid]) / 2.0
    } else {
        sorted[mid]
    }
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

fn run_replay(
    backend: SqlStorageBackend,
    tuning: BenchTuning,
    work_dir: Option<&Path>,
) -> Result<(), Box<dyn Error>> {
    let disabled_dir = create_temp_dir(work_dir)?;
    let target = disabled_dir.path().join("must-not-exist");
    let disabled_res = SqlDatabase::open(&target, SqlConfig::default());
    if disabled_res.is_ok() || target.exists() {
        return Err("default SqlConfig did not fail closed".into());
    }

    let meta_dir = create_temp_dir(work_dir)?;
    let store = Arc::new(OutboxStore::open(meta_dir.path(), backend, tuning, 1_000_000)?);
    store.ensure_partitions(3)?;
    let (first_id, first_txid) = store.insert_event(
        41,
        "order.created",
        Some("order-99"),
        Some("{\"source\":\"api\"}"),
        "{\"ok\":true}",
        Utc::now(),
    )?;

    let mut no_policy = OutboxConsumer::new(Arc::clone(&store), "nopolicy", 100, None, HashMap::new());
    if !matches!(no_policy.load_offset(41), Err(OutboxError::StartPolicyRequired)) {
        return Err("expected StartPolicyRequired without policy".into());
    }

    let mut earliest = OutboxConsumer::new(
        Arc::clone(&store),
        "earliest",
        100,
        Some(StartPolicy::Earliest),
        HashMap::new(),
    );
    let cur = earliest.load_offset(41)?;
    let events = earliest.poll_batch(41, cur)?;
    let first = events
        .iter()
        .find(|e| e.id == first_id)
        .ok_or("earliest consumer missed first event")?;
    if first.txid != first_txid
        || first.shard_key != 41
        || first.event_type != "order.created"
        || first.record_key.as_deref() != Some("order-99")
        || first.headers.as_deref() != Some("{\"source\":\"api\"}")
        || first.payload != "{\"ok\":true}"
    {
        return Err("kafka metadata round-trip mismatch".into());
    }

    let mut latest = OutboxConsumer::new(
        Arc::clone(&store),
        "latest",
        100,
        Some(StartPolicy::Latest),
        HashMap::new(),
    );
    let latest_cur = latest.load_offset(41)?;
    if latest_cur.id < first_id {
        return Err("StartLatest did not position at first event".into());
    }
    if !latest.poll_batch(41, latest_cur)?.is_empty() {
        return Err("StartLatest unexpectedly returned existing event".into());
    }
    let (second_id, _) = store.insert_event(41, "order.updated", None, None, "{}", Utc::now())?;
    let next_events = latest.poll_batch(41, latest_cur)?;
    if next_events.len() != 1 || next_events[0].id != second_id {
        return Err("StartLatest missed newly appended event".into());
    }

    let mut c1 = OutboxConsumer::new(
        Arc::clone(&store),
        "hybrid",
        100,
        Some(StartPolicy::Earliest),
        HashMap::new(),
    );
    c1.commit_offset(42, Cursor { txid: 50, id: 10 })?;

    let mut init_high = HashMap::new();
    init_high.insert(42, Cursor { txid: 50, id: 20 });
    let mut c_high_client = OutboxConsumer::new(Arc::clone(&store), "hybrid", 100, None, init_high);
    if c_high_client.load_offset(42)? != (Cursor { txid: 50, id: 20 }) {
        return Err("hybrid reconciliation failed when client cursor was higher".into());
    }

    let mut init_low = HashMap::new();
    init_low.insert(42, Cursor { txid: 40, id: 1 });
    let mut c_high_server = OutboxConsumer::new(Arc::clone(&store), "hybrid", 100, None, init_low);
    if c_high_server.load_offset(42)? != (Cursor { txid: 50, id: 10 }) {
        return Err("hybrid reconciliation failed when server cursor was higher".into());
    }

    c_high_server.commit_offset(42, Cursor { txid: 5, id: 1 })?;
    if c_high_server.read_server_offset(42)? != Some(Cursor { txid: 50, id: 10 }) {
        return Err("commit_offset regressed server offset without seek".into());
    }

    c_high_server.seek(42, Cursor { txid: 10, id: 1 })?;
    if c_high_server.local_offset(42) != Some(Cursor { txid: 10, id: 1 })
        || c_high_server.read_server_offset(42)? != Some(Cursor { txid: 10, id: 1 })
    {
        return Err("seek failed to rewind both local and server offsets".into());
    }

    store.db.verify_storage()?;
    drop(c_high_server);
    drop(c_high_client);
    drop(c1);
    drop(latest);
    drop(earliest);
    drop(no_policy);
    drop(store);

    let ret_dir = create_temp_dir(work_dir)?;
    let ret_store = Arc::new(OutboxStore::open(ret_dir.path(), backend, tuning, 10)?);
    ret_store.ensure_partitions(0)?;
    let now = Utc::now();
    let (old_id, _) = ret_store.insert_event(
        1,
        "old",
        None,
        None,
        "{}",
        now - Duration::hours(2),
    )?;
    if old_id != 1 {
        return Err("expected first retention event id to be 1".into());
    }
    ret_store.advance_next_id_to(11);
    ret_store.ensure_partitions(3)?;

    let explain = ret_store
        .db
        .execute("EXPLAIN SELECT txid FROM outbox WHERE id = 1 AND shard_key = 1")?;
    let QueryResult::Explain(plan) = explain else {
        return Err("expected ExplainPlan result".into());
    };
    if plan.scanned_partitions.len() != 1
        || plan.scanned_partitions[0].partition_name != "outbox_p_0"
        || !matches!(plan.scanned_partitions[0].access, ScanAccess::PointLookup(_))
        || plan.pruned_partitions.len() < 3
    {
        return Err(format!("unexpected explain plan: {plan:?}").into());
    }

    let mut stalled = OutboxConsumer::new(
        Arc::clone(&ret_store),
        "stalled",
        100,
        Some(StartPolicy::Earliest),
        HashMap::new(),
    );
    stalled.upsert_offset_raw(1, Cursor { txid: 0, id: 0 })?;
    let files_before = ret_store.db.list_partition_files()?.len();

    if ret_store.reap_partitions_retention(Duration::hours(3), Duration::hours(10), now)? != 0 {
        return Err("reaper violated min_retention floor".into());
    }
    if ret_store.reap_partitions_retention(Duration::hours(1), Duration::hours(10), now)? != 0 {
        return Err("reaper violated consumer gate before max_retention".into());
    }
    if ret_store.reap_partitions_retention(Duration::hours(1), Duration::minutes(90), now)? != 1 {
        return Err("reaper failed to drop partition past max_retention".into());
    }
    let files_after = ret_store.db.list_partition_files()?.len();
    if files_after + 1 != files_before {
        return Err(format!(
            "expected partition file count to shrink by 1, before={files_before}, after={files_after}"
        )
        .into());
    }

    let cur = stalled.load_offset(1)?;
    if !matches!(stalled.poll_batch(1, cur), Err(OutboxError::OffsetOutOfRange)) {
        return Err("expected OffsetOutOfRange on stalled poll_batch".into());
    }
    if !matches!(
        stalled.seek(1, Cursor { txid: 0, id: 0 }),
        Err(OutboxError::OffsetOutOfRange)
    ) {
        return Err("expected OffsetOutOfRange on stalled seek".into());
    }
    let after_floor = stalled.poll_batch(1, Cursor { txid: 0, id: 10 })?;
    if !after_floor.is_empty() {
        return Err("expected empty batch after dropped partition".into());
    }

    ret_store.db.verify_storage()?;
    Ok(())
}

#[derive(Debug, Clone)]
struct E2eResult {
    runs_ms: Vec<f64>,
    runs_eps: Vec<f64>,
    median_eps: f64,
    min_eps: f64,
    max_eps: f64,
    disk_bytes: u64,
}

#[derive(Debug, Clone)]
struct TxBenchResult {
    workload: &'static str,
    clients: usize,
    total_tx: usize,
    wall_secs: f64,
    tps: f64,
    avg_ms: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    disk_bytes: u64,
    commit_metrics: SqlCommitMetricsSnapshot,
}

#[derive(Debug, Clone)]
struct BackendBenchResult {
    backend: &'static str,
    e2e: E2eResult,
    cycle: TxBenchResult,
    write_large: TxBenchResult,
    write_small: TxBenchResult,
}

fn bench_consumer_e2e(
    backend: SqlStorageBackend,
    tuning: BenchTuning,
    via_tcp: bool,
    work_dir: Option<&Path>,
    runs: usize,
    events_per_run: usize,
    batch_size: usize,
) -> Result<E2eResult, Box<dyn Error>> {
    if via_tcp {
        return bench_consumer_e2e_tcp(
            backend,
            tuning,
            work_dir,
            runs,
            events_per_run,
            batch_size,
        );
    }
    let dir = create_temp_dir(work_dir)?;
    let store = Arc::new(OutboxStore::open(dir.path(), backend, tuning, 1_000_000)?);
    store.ensure_partitions(3)?;
    let shard: i32 = 9;
    let group = "bench-e2e";
    let init_sql = format!(
        "INSERT INTO outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id, updated_at) VALUES ({}, {shard}, 0, 0, {})",
        sql_quote(group),
        sql_quote(&Utc::now().to_rfc3339()),
    );
    store.db.execute(&init_sql)?;

    let mut runs_ms = Vec::with_capacity(runs);
    let mut runs_eps = Vec::with_capacity(runs);
    for _ in 0..runs {
        store
            .db
            .execute(&format!("DELETE FROM outbox WHERE shard_key = {shard}"))?;
        let ts = Utc::now();
        for _ in 0..events_per_run {
            store.insert_event(shard, "bench", None, None, "{}", ts)?;
        }
        let reset_sql = format!(
            "UPDATE outbox_consumer_offsets SET last_seen_txid = 0, last_seen_id = 0, updated_at = {} WHERE consumer_group = {} AND shard_key = {shard}",
            sql_quote(&Utc::now().to_rfc3339()),
            sql_quote(group),
        );
        store.db.execute(&reset_sql)?;

        let mut consumer = OutboxConsumer::new(
            Arc::clone(&store),
            group,
            batch_size,
            Some(StartPolicy::Earliest),
            HashMap::new(),
        );
        let mut consumed = 0usize;
        let mut final_cursor: Option<Cursor> = None;
        let started = Instant::now();
        loop {
            let cur = consumer.load_offset(shard)?;
            let batch = consumer.poll_batch(shard, cur)?;
            if batch.is_empty() {
                break;
            }
            consumed += batch.len();
            let last = batch[batch.len() - 1].cursor();
            if consumed >= events_per_run {
                final_cursor = Some(last);
                break;
            }
            consumer.commit_offset(shard, last)?;
        }
        let elapsed = started.elapsed();
        if let Some(last) = final_cursor {
            consumer.commit_offset(shard, last)?;
        }
        if consumed != events_per_run {
            return Err(format!("e2e consumed {consumed}, expected {events_per_run}").into());
        }
        let secs = elapsed.as_secs_f64();
        let ms = secs * 1000.0;
        let eps = if secs > 0.0 {
            events_per_run as f64 / secs
        } else {
            0.0
        };
        runs_ms.push(ms);
        runs_eps.push(eps);
    }

    let disk_bytes = walk_bytes(dir.path())?;
    let min_eps = runs_eps.iter().copied().fold(f64::INFINITY, f64::min);
    let max_eps = runs_eps.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let median_eps = median(&runs_eps);
    Ok(E2eResult {
        runs_ms,
        runs_eps,
        median_eps,
        min_eps,
        max_eps,
        disk_bytes,
    })
}

fn bench_partitioned_cycle(
    backend: SqlStorageBackend,
    tuning: BenchTuning,
    via_tcp: bool,
    work_dir: Option<&Path>,
    total_tx: usize,
) -> Result<TxBenchResult, Box<dyn Error>> {
    if via_tcp {
        return bench_partitioned_cycle_tcp(backend, tuning, work_dir, total_tx);
    }
    let dir = create_temp_dir(work_dir)?;
    let store = Arc::new(OutboxStore::open(dir.path(), backend, tuning, 1_000_000)?);
    store.ensure_partitions(3)?;
    store.db.execute(&format!(
        "INSERT INTO outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id, updated_at) VALUES ('bench', 1, 0, 0, {})",
        sql_quote(&Utc::now().to_rfc3339())
    ))?;
    let before_metrics = store.db.commit_metrics();

    let mut rng = XorShift64::new(0x1234_5678_9abc_def0);
    let mut payload = String::with_capacity(LARGE_HEX_BYTES * 2 + 16);
    let mut latencies_ms = Vec::with_capacity(total_tx);
    let wall_start = Instant::now();
    for _ in 0..total_tx {
        rng.fill_json_blob(&mut payload);
        let now = Utc::now();
        let t0 = Instant::now();
        let (id, _) = store.insert_event(1, "bench", None, None, &payload, now)?;
        let rows = expect_rows(store.db.execute(&format!(
            "SELECT txid FROM outbox WHERE id = {id} AND shard_key = 1"
        ))?)?;
        let txid = as_bigint(&rows[0][0])?;
        store.db.execute(&format!(
            "UPDATE outbox_consumer_offsets SET last_seen_txid = {txid}, last_seen_id = {id}, updated_at = {} WHERE consumer_group = 'bench' AND shard_key = 1",
            sql_quote(&now.to_rfc3339())
        ))?;
        latencies_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    let wall_secs = wall_start.elapsed().as_secs_f64();
    let commit_metrics = diff_metrics(before_metrics, store.db.commit_metrics());
    let disk_bytes = walk_bytes(dir.path())?;
    Ok(build_tx_result(
        "partitioned_cycle",
        1,
        total_tx,
        wall_secs,
        latencies_ms,
        disk_bytes,
        commit_metrics,
    ))
}

fn bench_partitioned_write(
    workload: &'static str,
    backend: SqlStorageBackend,
    tuning: BenchTuning,
    via_tcp: bool,
    work_dir: Option<&Path>,
    clients: usize,
    total_tx: usize,
    large_payload: bool,
) -> Result<TxBenchResult, Box<dyn Error>> {
    if via_tcp {
        return bench_partitioned_write_tcp(
            workload,
            backend,
            tuning,
            work_dir,
            clients,
            total_tx,
            large_payload,
        );
    }
    let dir = create_temp_dir(work_dir)?;
    let store = Arc::new(OutboxStore::open(dir.path(), backend, tuning, 1_000_000)?);
    store.ensure_partitions(3)?;
    let before_metrics = store.db.commit_metrics();

    let base = total_tx / clients;
    let rem = total_tx % clients;
    let wall_start = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    for client_idx in 0..clients {
        let count = base + usize::from(client_idx < rem);
        let store_ref = Arc::clone(&store);
        let shard = ((client_idx % 8) + 1) as i32;
        handles.push(thread::spawn(move || -> Result<Vec<f64>, String> {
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
                let now = Utc::now();
                let t0 = Instant::now();
                store_ref
                    .insert_event(shard, "bench", None, None, &payload, now)
                    .map_err(|e| e.to_string())?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            Ok(lats)
        }));
    }

    let mut all_latencies = Vec::with_capacity(total_tx);
    for handle in handles {
        let lats = handle
            .join()
            .map_err(|_| "worker thread panicked")??;
        all_latencies.extend(lats);
    }
    let wall_secs = wall_start.elapsed().as_secs_f64();
    let commit_metrics = diff_metrics(before_metrics, store.db.commit_metrics());
    let disk_bytes = walk_bytes(dir.path())?;
    Ok(build_tx_result(
        workload,
        clients,
        total_tx,
        wall_secs,
        all_latencies,
        disk_bytes,
        commit_metrics,
    ))
}

fn diff_metrics(
    before: SqlCommitMetricsSnapshot,
    after: SqlCommitMetricsSnapshot,
) -> SqlCommitMetricsSnapshot {
    SqlCommitMetricsSnapshot {
        committed_batches: after.committed_batches.saturating_sub(before.committed_batches),
        committed_writes: after.committed_writes.saturating_sub(before.committed_writes),
        max_batch_size: after.max_batch_size,
    }
}

fn parse_tsv_data_lines(payload: &str) -> Vec<Vec<&str>> {
    payload
        .lines()
        .skip(1)
        .filter(|line| !line.is_empty())
        .map(|line| line.split('\t').collect())
        .collect()
}

async fn tcp_exec_ok(client: &mut TcpClient, sql: &str) -> Result<String, Box<dyn Error>> {
    let resp = client.send(sql).await?;
    if resp.status != ResponseStatus::Ok {
        return Err(format!("TCP SQL error ({:?}): {}", resp.status, resp.payload).into());
    }
    Ok(resp.payload)
}

fn bench_consumer_e2e_tcp(
    backend: SqlStorageBackend,
    tuning: BenchTuning,
    work_dir: Option<&Path>,
    runs: usize,
    events_per_run: usize,
    batch_size: usize,
) -> Result<E2eResult, Box<dyn Error>> {
    let dir = create_temp_dir(work_dir)?;
    let store = Arc::new(OutboxStore::open(dir.path(), backend, tuning, 1_000_000)?);
    store.ensure_partitions(3)?;
    let shard: i32 = 9;
    let group = "bench-e2e";
    store.db.execute(&format!(
        "INSERT INTO outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id, updated_at) VALUES ({}, {shard}, 0, 0, {})",
        sql_quote(group),
        sql_quote(&Utc::now().to_rfc3339()),
    ))?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let mut runs_ms = Vec::with_capacity(runs);
    let mut runs_eps = Vec::with_capacity(runs);
    rt.block_on(async {
        let transport = TcpTransport::bind("127.0.0.1:0", 4 * 1024 * 1024).await?;
        let addr = transport.local_addr()?;
        let server = Arc::new(MultiClientServer::new(
            ServerConfig::enabled(addr.to_string()),
            Arc::new(SqlEntrypoint::new(Arc::clone(&store.db))),
            Arc::new(TokioSpawner),
        )?);
        let shutdown = CancellationToken::new();
        let server_task = {
            let server_ref = Arc::clone(&server);
            let cancel = shutdown.clone();
            tokio::spawn(async move { server_ref.serve(transport, cancel).await })
        };
        let mut client = TcpClient::connect(addr, 16 * 1024 * 1024).await?;

        for _ in 0..runs {
            store
                .db
                .execute(&format!("DELETE FROM outbox WHERE shard_key = {shard}"))?;
            let ts = Utc::now();
            for _ in 0..events_per_run {
                store.insert_event(shard, "bench", None, None, "{}", ts)?;
            }
            store.db.execute(&format!(
                "UPDATE outbox_consumer_offsets SET last_seen_txid = 0, last_seen_id = 0, updated_at = {} WHERE consumer_group = {} AND shard_key = {shard}",
                sql_quote(&Utc::now().to_rfc3339()),
                sql_quote(group),
            ))?;

            let mut local_cursor: Option<Cursor> = None;
            let mut consumed = 0usize;
            let mut final_cursor: Option<Cursor> = None;
            let started = Instant::now();
            loop {
                let off_payload = tcp_exec_ok(
                    &mut client,
                    &format!(
                        "SELECT last_seen_txid, last_seen_id FROM outbox_consumer_offsets WHERE consumer_group = {} AND shard_key = {shard}",
                        sql_quote(group)
                    ),
                )
                .await?;
                let off_rows = parse_tsv_data_lines(&off_payload);
                let server_cur = Cursor {
                    txid: off_rows[0][0].parse::<i64>()?,
                    id: off_rows[0][1].parse::<i64>()?,
                };
                let cur = match local_cursor {
                    Some(l) => server_cur.max(l),
                    None => server_cur,
                };
                if store.offset_out_of_range(cur.id)? {
                    return Err("unexpected OffsetOutOfRange in tcp e2e".into());
                }
                let batch_payload = tcp_exec_ok(
                    &mut client,
                    &format!(
                        "SELECT id, txid, shard_key, event_type, record_key, headers, payload FROM outbox WHERE shard_key = {shard} AND (txid > {} OR (txid = {} AND id > {})) ORDER BY txid ASC, id ASC LIMIT {batch_size}",
                        cur.txid, cur.txid, cur.id
                    ),
                )
                .await?;
                let rows = parse_tsv_data_lines(&batch_payload);
                if rows.is_empty() {
                    break;
                }
                consumed += rows.len();
                let last_row = &rows[rows.len() - 1];
                let last = Cursor {
                    id: last_row[0].parse::<i64>()?,
                    txid: last_row[1].parse::<i64>()?,
                };
                if consumed >= events_per_run {
                    final_cursor = Some(last);
                    break;
                }
                tcp_exec_ok(
                    &mut client,
                    &format!(
                        "UPDATE outbox_consumer_offsets SET last_seen_txid = {}, last_seen_id = {}, updated_at = {} WHERE consumer_group = {} AND shard_key = {shard}",
                        last.txid,
                        last.id,
                        sql_quote(&Utc::now().to_rfc3339()),
                        sql_quote(group)
                    ),
                )
                .await?;
                local_cursor = Some(last);
            }
            let elapsed = started.elapsed();
            if let Some(last) = final_cursor {
                tcp_exec_ok(
                    &mut client,
                    &format!(
                        "UPDATE outbox_consumer_offsets SET last_seen_txid = {}, last_seen_id = {}, updated_at = {} WHERE consumer_group = {} AND shard_key = {shard}",
                        last.txid,
                        last.id,
                        sql_quote(&Utc::now().to_rfc3339()),
                        sql_quote(group)
                    ),
                )
                .await?;
            }
            if consumed != events_per_run {
                return Err(format!("tcp e2e consumed {consumed}, expected {events_per_run}").into());
            }
            let secs = elapsed.as_secs_f64();
            runs_ms.push(secs * 1000.0);
            runs_eps.push(if secs > 0.0 {
                events_per_run as f64 / secs
            } else {
                0.0
            });
        }

        let _ = client.send("EXIT").await?;
        shutdown.cancel();
        let _ = server_task.await??;
        Ok::<(), Box<dyn Error>>(())
    })?;

    let disk_bytes = walk_bytes(dir.path())?;
    let min_eps = runs_eps.iter().copied().fold(f64::INFINITY, f64::min);
    let max_eps = runs_eps.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let median_eps = median(&runs_eps);
    Ok(E2eResult {
        runs_ms,
        runs_eps,
        median_eps,
        min_eps,
        max_eps,
        disk_bytes,
    })
}

fn bench_partitioned_cycle_tcp(
    backend: SqlStorageBackend,
    tuning: BenchTuning,
    work_dir: Option<&Path>,
    total_tx: usize,
) -> Result<TxBenchResult, Box<dyn Error>> {
    let dir = create_temp_dir(work_dir)?;
    let store = Arc::new(OutboxStore::open(dir.path(), backend, tuning, 1_000_000)?);
    store.ensure_partitions(3)?;
    store.db.execute(&format!(
        "INSERT INTO outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id, updated_at) VALUES ('bench', 1, 0, 0, {})",
        sql_quote(&Utc::now().to_rfc3339())
    ))?;
    let before_metrics = store.db.commit_metrics();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let (wall_secs, latencies_ms) = rt.block_on(async {
        let transport = TcpTransport::bind("127.0.0.1:0", 4 * 1024 * 1024).await?;
        let addr = transport.local_addr()?;
        let server = Arc::new(MultiClientServer::new(
            ServerConfig::enabled(addr.to_string()),
            Arc::new(SqlEntrypoint::new(Arc::clone(&store.db))),
            Arc::new(TokioSpawner),
        )?);
        let shutdown = CancellationToken::new();
        let server_task = {
            let server_ref = Arc::clone(&server);
            let cancel = shutdown.clone();
            tokio::spawn(async move { server_ref.serve(transport, cancel).await })
        };
        let mut client = TcpClient::connect(addr, 16 * 1024 * 1024).await?;
        let mut rng = XorShift64::new(0x1234_5678_9abc_def0);
        let mut payload = String::with_capacity(LARGE_HEX_BYTES * 2 + 16);
        let mut lats = Vec::with_capacity(total_tx);
        let wall_start = Instant::now();
        for _ in 0..total_tx {
            rng.fill_json_blob(&mut payload);
            let now = Utc::now();
            let id = store.next_id.fetch_add(1, Ordering::Relaxed);
            let t0 = Instant::now();
            let insert_sql = format!(
                "INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES ({id}, 1, {id}, 'bench', NULL, NULL, {}, {})",
                sql_quote(&payload),
                sql_quote(&now.to_rfc3339()),
            );
            tcp_exec_ok(&mut client, &insert_sql).await?;
            let sel_payload = tcp_exec_ok(
                &mut client,
                &format!("SELECT txid FROM outbox WHERE id = {id} AND shard_key = 1"),
            )
            .await?;
            let rows = parse_tsv_data_lines(&sel_payload);
            let txid = rows[0][0].parse::<i64>()?;
            tcp_exec_ok(
                &mut client,
                &format!(
                    "UPDATE outbox_consumer_offsets SET last_seen_txid = {txid}, last_seen_id = {id}, updated_at = {} WHERE consumer_group = 'bench' AND shard_key = 1",
                    sql_quote(&now.to_rfc3339())
                ),
            )
            .await?;
            lats.push(t0.elapsed().as_secs_f64() * 1000.0);
        }
        let wall_secs = wall_start.elapsed().as_secs_f64();
        let _ = client.send("EXIT").await?;
        shutdown.cancel();
        let _ = server_task.await??;
        Ok::<(f64, Vec<f64>), Box<dyn Error>>((wall_secs, lats))
    })?;

    let commit_metrics = diff_metrics(before_metrics, store.db.commit_metrics());
    let disk_bytes = walk_bytes(dir.path())?;
    Ok(build_tx_result(
        "partitioned_cycle",
        1,
        total_tx,
        wall_secs,
        latencies_ms,
        disk_bytes,
        commit_metrics,
    ))
}

fn bench_partitioned_write_tcp(
    workload: &'static str,
    backend: SqlStorageBackend,
    tuning: BenchTuning,
    work_dir: Option<&Path>,
    clients: usize,
    total_tx: usize,
    large_payload: bool,
) -> Result<TxBenchResult, Box<dyn Error>> {
    let dir = create_temp_dir(work_dir)?;
    let store = Arc::new(OutboxStore::open(dir.path(), backend, tuning, 1_000_000)?);
    store.ensure_partitions(3)?;
    let before_metrics = store.db.commit_metrics();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let (wall_secs, all_latencies) = rt.block_on(async {
        let transport = TcpTransport::bind("127.0.0.1:0", 4 * 1024 * 1024).await?;
        let addr = transport.local_addr()?;
        let server = Arc::new(MultiClientServer::new(
            ServerConfig::enabled(addr.to_string()),
            Arc::new(SqlEntrypoint::new(Arc::clone(&store.db))),
            Arc::new(TokioSpawner),
        )?);
        let shutdown = CancellationToken::new();
        let server_task = {
            let server_ref = Arc::clone(&server);
            let cancel = shutdown.clone();
            tokio::spawn(async move { server_ref.serve(transport, cancel).await })
        };

        let base = total_tx / clients;
        let rem = total_tx % clients;
        let wall_start = Instant::now();
        let mut handles = Vec::with_capacity(clients);
        for client_idx in 0..clients {
            let count = base + usize::from(client_idx < rem);
            let store_ref = Arc::clone(&store);
            let shard = ((client_idx % 8) + 1) as i32;
            handles.push(tokio::spawn(async move {
                let mut client = TcpClient::connect(addr, 16 * 1024 * 1024)
                    .await
                    .map_err(|e| e.to_string())?;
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
                    let now = Utc::now();
                    let id = store_ref.next_id.fetch_add(1, Ordering::Relaxed);
                    let sql = format!(
                        "INSERT INTO outbox (id, shard_key, txid, event_type, record_key, headers, payload, created_at) VALUES ({id}, {shard}, {id}, 'bench', NULL, NULL, {}, {})",
                        sql_quote(&payload),
                        sql_quote(&now.to_rfc3339()),
                    );
                    let t0 = Instant::now();
                    let resp = client.send(&sql).await.map_err(|e| e.to_string())?;
                    if resp.status != ResponseStatus::Ok {
                        return Err(format!("TCP write failed: {}", resp.payload));
                    }
                    lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                }
                let _ = client.send("EXIT").await.map_err(|e| e.to_string())?;
                Ok::<Vec<f64>, String>(lats)
            }));
        }

        let mut all_lats = Vec::with_capacity(total_tx);
        for handle in handles {
            let lats = handle.await.map_err(|e| e.to_string())??;
            all_lats.extend(lats);
        }
        let wall_secs = wall_start.elapsed().as_secs_f64();
        shutdown.cancel();
        let _ = server_task.await??;
        Ok::<(f64, Vec<f64>), Box<dyn Error>>((wall_secs, all_lats))
    })?;

    let commit_metrics = diff_metrics(before_metrics, store.db.commit_metrics());
    let disk_bytes = walk_bytes(dir.path())?;
    Ok(build_tx_result(
        workload,
        clients,
        total_tx,
        wall_secs,
        all_latencies,
        disk_bytes,
        commit_metrics,
    ))
}

fn build_tx_result(
    workload: &'static str,
    clients: usize,
    total_tx: usize,
    wall_secs: f64,
    mut latencies_ms: Vec<f64>,
    disk_bytes: u64,
    commit_metrics: SqlCommitMetricsSnapshot,
) -> TxBenchResult {
    latencies_ms.sort_by(|a, b| a.total_cmp(b));
    let avg_ms = if latencies_ms.is_empty() {
        0.0
    } else {
        latencies_ms.iter().sum::<f64>() / latencies_ms.len() as f64
    };
    let tps = if wall_secs > 0.0 {
        total_tx as f64 / wall_secs
    } else {
        0.0
    };
    TxBenchResult {
        workload,
        clients,
        total_tx,
        wall_secs,
        tps,
        avg_ms,
        p50_ms: percentile(&latencies_ms, 0.50),
        p95_ms: percentile(&latencies_ms, 0.95),
        p99_ms: percentile(&latencies_ms, 0.99),
        disk_bytes,
        commit_metrics,
    }
}

fn print_summary(results: &[BackendBenchResult], opts: &CliOptions) {
    println!();
    println!(
        "=== Outbox Replay Benchmark Summary (gc={}, bg_maint={}, wal_prealloc={}, delay_us={}, memtable_mb={}, wal_mb={}, via_tcp={}) ===",
        opts.tuning.group_commit,
        opts.tuning.bg_maintenance,
        opts.tuning.wal_prealloc,
        opts.tuning.commit_delay_us,
        opts.tuning.memtable_mb,
        opts.tuning.wal_mb,
        opts.via_tcp
    );
    println!(
        "{:<10} {:<24} {:>7} {:>8} {:>10} {:>9} {:>9} {:>9} {:>9} {:>8} {:>6}",
        "backend",
        "workload",
        "clients",
        "total_tx",
        "TPS",
        "avg_ms",
        "p50_ms",
        "p99_ms",
        "disk_mib",
        "batches",
        "max_b"
    );
    println!(
        "{:<10} {:<24} {:>7} {:>8} {:>10.2} {:>9.3} {:>9} {:>9} {:>9} {:>8} {:>6}",
        "pg17", "partitioned_cycle", 1, 3000, PG_CYCLE_TPS, PG_CYCLE_AVG_MS, "-", "-", "-", "-", "-"
    );
    println!(
        "{:<10} {:<24} {:>7} {:>8} {:>10.2} {:>9.3} {:>9} {:>9} {:>9} {:>8} {:>6}",
        "pg17", "partitioned_write", 8, 16000, PG_WRITE_TPS, PG_WRITE_AVG_MS, "-", "-", "-", "-", "-"
    );
    println!(
        "{:<10} {:<24} {:>7} {:>8} {:>10.2} {:>9.3} {:>9} {:>9} {:>9} {:>8} {:>6}",
        "pg17",
        "partitioned_write_small",
        8,
        16000,
        PG_WRITE_SMALL_TPS,
        PG_WRITE_SMALL_AVG_MS,
        "-",
        "-",
        "-",
        "-",
        "-"
    );
    for res in results {
        for tx in [&res.cycle, &res.write_large, &res.write_small] {
            println!(
                "{:<10} {:<24} {:>7} {:>8} {:>10.2} {:>9.3} {:>9.3} {:>9.3} {:>9.2} {:>8} {:>6}",
                res.backend,
                tx.workload,
                tx.clients,
                tx.total_tx,
                tx.tps,
                tx.avg_ms,
                tx.p50_ms,
                tx.p99_ms,
                tx.disk_bytes as f64 / (1024.0 * 1024.0),
                tx.commit_metrics.committed_batches,
                tx.commit_metrics.max_batch_size
            );
        }
    }

    println!();
    println!(
        "=== Consumer End-to-End ({} runs x {} events, batch {}) ===",
        opts.e2e_runs, opts.e2e_events, opts.e2e_batch
    );
    println!(
        "{:<10} {:>12} {:>12} {:>12} {:>10}",
        "backend", "min_eps", "median_eps", "max_eps", "disk_mib"
    );
    println!(
        "{:<10} {:>12.0} {:>12.0} {:>12.0} {:>10}",
        "pg17",
        PG_E2E_RUNS_EPS.iter().copied().fold(f64::INFINITY, f64::min),
        PG_E2E_MEDIAN_EPS,
        PG_E2E_RUNS_EPS
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max),
        "-"
    );
    for res in results {
        println!(
            "{:<10} {:>12.0} {:>12.0} {:>12.0} {:>10.2}",
            res.backend,
            res.e2e.min_eps,
            res.e2e.median_eps,
            res.e2e.max_eps,
            res.e2e.disk_bytes as f64 / (1024.0 * 1024.0)
        );
    }

    let json_results: Vec<_> = results
        .iter()
        .map(|res| {
            json!({
                "backend": res.backend,
                "group_commit": opts.tuning.group_commit,
                "bg_maintenance": opts.tuning.bg_maintenance,
                "wal_prealloc": opts.tuning.wal_prealloc,
                "commit_delay_us": opts.tuning.commit_delay_us,
                "memtable_mb": opts.tuning.memtable_mb,
                "wal_mb": opts.tuning.wal_mb,
                "via_tcp": opts.via_tcp,
                "consumer_end_to_end": {
                    "runs": opts.e2e_runs,
                    "events_per_run": opts.e2e_events,
                    "batch_size": opts.e2e_batch,
                    "runs_ms": res.e2e.runs_ms,
                    "runs_events_per_sec": res.e2e.runs_eps,
                    "min_events_per_sec": res.e2e.min_eps,
                    "median_events_per_sec": res.e2e.median_eps,
                    "max_events_per_sec": res.e2e.max_eps,
                    "disk_bytes": res.e2e.disk_bytes,
                },
                "workloads": [
                    tx_to_json(&res.cycle),
                    tx_to_json(&res.write_large),
                    tx_to_json(&res.write_small),
                ]
            })
        })
        .collect();
    println!();
    println!(
        "JSON_OUTPUT={}",
        json!({
            "postgres17_reference": {
                "consumer_end_to_end_events_per_sec": PG_E2E_RUNS_EPS,
                "consumer_end_to_end_median_events_per_sec": PG_E2E_MEDIAN_EPS,
                "partitioned_cycle_tps": PG_CYCLE_TPS,
                "partitioned_cycle_avg_ms": PG_CYCLE_AVG_MS,
                "partitioned_write_tps": PG_WRITE_TPS,
                "partitioned_write_avg_ms": PG_WRITE_AVG_MS,
                "partitioned_write_small_tps": PG_WRITE_SMALL_TPS,
                "partitioned_write_small_avg_ms": PG_WRITE_SMALL_AVG_MS,
            },
            "ceredb_results": json_results,
        })
    );
}

fn tx_to_json(tx: &TxBenchResult) -> serde_json::Value {
    let avg_batch = if tx.commit_metrics.committed_batches > 0 {
        tx.commit_metrics.committed_writes as f64 / tx.commit_metrics.committed_batches as f64
    } else {
        0.0
    };
    json!({
        "workload": tx.workload,
        "clients": tx.clients,
        "total_tx": tx.total_tx,
        "wall_secs": tx.wall_secs,
        "tps": tx.tps,
        "avg_ms": tx.avg_ms,
        "p50_ms": tx.p50_ms,
        "p95_ms": tx.p95_ms,
        "p99_ms": tx.p99_ms,
        "disk_bytes": tx.disk_bytes,
        "committed_batches": tx.commit_metrics.committed_batches,
        "committed_writes": tx.commit_metrics.committed_writes,
        "avg_batch_size": avg_batch,
        "max_batch_size": tx.commit_metrics.max_batch_size,
    })
}

fn main() -> Result<(), Box<dyn Error>> {
    let opts = parse_args()?;
    let backends = opts.backend.selected();
    let mut bench_results = Vec::new();

    let work_dir = opts.work_dir.as_deref();
    for backend in backends {
        let label = backend_label(backend);
        if !opts.skip_replay {
            run_replay(backend, opts.tuning, work_dir)?;
            println!("[{label}] functional replay passed");
        }
        if !opts.skip_bench {
            let e2e = bench_consumer_e2e(
                backend,
                opts.tuning,
                opts.via_tcp,
                work_dir,
                opts.e2e_runs,
                opts.e2e_events,
                opts.e2e_batch,
            )?;
            eprintln!(
                "[{label}] consumer_end_to_end median={:.0} events/sec",
                e2e.median_eps
            );
            let cycle = bench_partitioned_cycle(
                backend,
                opts.tuning,
                opts.via_tcp,
                work_dir,
                opts.cycle_tx,
            )?;
            eprintln!(
                "[{label}] partitioned_cycle tps={:.2} avg={:.3}ms wall={:.2}s batches={} max_b={}",
                cycle.tps,
                cycle.avg_ms,
                cycle.wall_secs,
                cycle.commit_metrics.committed_batches,
                cycle.commit_metrics.max_batch_size
            );
            let write_large = bench_partitioned_write(
                "partitioned_write",
                backend,
                opts.tuning,
                opts.via_tcp,
                work_dir,
                opts.clients,
                opts.write_tx,
                true,
            )?;
            eprintln!(
                "[{label}] partitioned_write tps={:.2} avg={:.3}ms wall={:.2}s batches={} max_b={}",
                write_large.tps,
                write_large.avg_ms,
                write_large.wall_secs,
                write_large.commit_metrics.committed_batches,
                write_large.commit_metrics.max_batch_size
            );
            let write_small = bench_partitioned_write(
                "partitioned_write_small",
                backend,
                opts.tuning,
                opts.via_tcp,
                work_dir,
                opts.clients,
                opts.write_small_tx,
                false,
            )?;
            eprintln!(
                "[{label}] partitioned_write_small tps={:.2} avg={:.3}ms wall={:.2}s batches={} max_b={}",
                write_small.tps,
                write_small.avg_ms,
                write_small.wall_secs,
                write_small.commit_metrics.committed_batches,
                write_small.commit_metrics.max_batch_size
            );
            bench_results.push(BackendBenchResult {
                backend: label,
                e2e,
                cycle,
                write_large,
                write_small,
            });
        }
    }

    if !bench_results.is_empty() {
        print_summary(&bench_results, &opts);
    }
    Ok(())
}
