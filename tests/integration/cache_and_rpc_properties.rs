use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ceredb::error::DBError;
use ceredb::storage::cf_lsm::{
    AsyncCheckpointConfig, BlockCacheConfig, BlockCacheKey, CfId, CfLsmConfig, CfLsmStore,
    ClockRingBlockCache, FaultInjectingBlockCache, MAX_AUTO_CACHE_BYTES, MIN_AUTO_CACHE_BYTES,
    SstableBlockCache, resolve_auto_cache_bytes_from_meminfo,
};
use ceredb::storage::raft_wal::{DurabilityMode, RaftWalConfig};
use ceredb::storage::record::{MemtableRecord, RecordType};
use ceredb::{
    BinaryAppendBatch, BinaryBatchConfig, BinaryIndexFetch, BinaryRow, BinaryRpcConfig,
    FaultInjectingRaftTransport, QueryResult, RaftRpcTransport, RaftSqlConfig, RaftSqlDatabase,
    ReadConsistency, RpcOp, SecondaryIndexConfig, SingleWalApplyConfig, SqlValue,
    TcpBinaryRaftTransport, decode_frame, encode_frame,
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
        block_cache: BlockCacheConfig::enabled(8192),
        ..CfLsmConfig::default()
    }
}

fn binary_raft_config(
    node_id: u64,
    http_bind: SocketAddr,
    rpc_timeout_ms: u64,
) -> RaftSqlConfig {
    let mut lsm = CfLsmConfig {
        memtable_size_threshold: 64 * 1024 * 1024,
        block_cache: BlockCacheConfig::enabled(4 * 1024 * 1024),
        ..CfLsmConfig::default()
    };
    lsm.wal_segment_size = 16 * 1024 * 1024;
    RaftSqlConfig {
        enabled: true,
        node_id,
        http_bind,
        peers: Vec::new(),
        lsm,
        wal: RaftWalConfig::enabled().with_durability(DurabilityMode::Fsync),
        single_wal_apply: SingleWalApplyConfig::enabled()
            .with_async_checkpoint(AsyncCheckpointConfig::enabled()),
        secondary_indexes: SecondaryIndexConfig::enabled(),
        binary_batch: BinaryBatchConfig::enabled(),
        binary_rpc: BinaryRpcConfig::enabled().with_rpc_timeout_ms(rpc_timeout_ms),
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        heartbeat_interval_ms: 40,
        ..RaftSqlConfig::default()
    }
}

fn make_records(key: &[u8], value: &[u8]) -> Arc<[MemtableRecord]> {
    Arc::from(vec![MemtableRecord {
        record_type: RecordType::Put,
        lsn: 1,
        key: key.to_vec(),
        value: value.to_vec(),
    }])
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

async fn setup_raft_outbox(leader: &RaftSqlDatabase) {
    leader
        .execute_async(
            "CREATE TABLE outbox (id BIGINT PRIMARY KEY, shard_key INT NOT NULL, txid BIGINT NOT NULL, payload TEXT NOT NULL)",
        )
        .await
        .expect("create outbox");
    leader
        .execute_async("CREATE INDEX idx_outbox_poll ON outbox (shard_key, txid, id)")
        .await
        .expect("create idx_outbox_poll");
}

#[test]
fn block_cache_and_binary_rpc_flags_fail_closed() {
    assert!(!BlockCacheConfig::default().enabled);
    assert!(!BinaryRpcConfig::default().enabled);

    assert!(matches!(
        BlockCacheConfig::enabled(0).validate(),
        Err(DBError::StorageError(_))
    ));
    assert!(matches!(
        BinaryRpcConfig::enabled().with_max_frame_bytes(128).validate(),
        Err(DBError::StorageError(_))
    ));
    assert!(matches!(
        BinaryRpcConfig::enabled().with_rpc_timeout_ms(0).validate(),
        Err(DBError::StorageError(_))
    ));

    let normal = resolve_auto_cache_bytes_from_meminfo("MemTotal:       16384000 kB\n")
        .expect("normal meminfo");
    assert_eq!(normal, (16_384_000usize * 1024) / 4);
    assert!(normal >= MIN_AUTO_CACHE_BYTES && normal <= MAX_AUTO_CACHE_BYTES);

    let small = resolve_auto_cache_bytes_from_meminfo("MemTotal:       65536 kB\n")
        .expect("small meminfo");
    assert_eq!(small, MIN_AUTO_CACHE_BYTES);

    let huge = resolve_auto_cache_bytes_from_meminfo("MemTotal:       134217728 kB\n")
        .expect("huge meminfo");
    assert_eq!(huge, MAX_AUTO_CACHE_BYTES);

    assert_eq!(resolve_auto_cache_bytes_from_meminfo(""), None);
    assert_eq!(
        resolve_auto_cache_bytes_from_meminfo("MemFree:       16384000 kB\n"),
        None
    );
    assert_eq!(
        resolve_auto_cache_bytes_from_meminfo("MemTotal:       notanumber kB\n"),
        None
    );
    assert_eq!(
        resolve_auto_cache_bytes_from_meminfo("MemTotal:       16384000 MB\n"),
        None
    );
}

#[derive(Debug, Clone)]
enum CacheOp {
    Insert {
        cf_id: CfId,
        file_id: u64,
        block_offset: u64,
        value: Vec<u8>,
        oversized: bool,
    },
    Get {
        cf_id: CfId,
        file_id: u64,
        block_offset: u64,
        repeats: usize,
    },
    InvalidateSstable {
        cf_id: CfId,
        file_id: u64,
    },
    InvalidateCf {
        cf_id: CfId,
    },
}

fn cache_op_gen() -> impl hegel::PrintableGenerator<CacheOp> {
    hegel::compose!(|tc| {
        let cf_id = tc.draw(gs::integers::<u64>().max_value(2));
        let file_id = tc.draw(gs::integers::<u64>().max_value(3));
        let block_offset = tc.draw(gs::integers::<u64>().max_value(4));
        match tc.draw(gs::integers::<u8>().max_value(9)) {
            0..=4 => {
                let oversized = tc.draw(gs::integers::<u8>().max_value(9)) == 0;
                let value_len = tc.draw(gs::integers::<usize>().min_value(1).max_value(64));
                let value = tc.draw(
                    gs::vecs(gs::integers::<u8>())
                        .min_size(value_len)
                        .max_size(value_len),
                );
                CacheOp::Insert {
                    cf_id,
                    file_id,
                    block_offset,
                    value,
                    oversized,
                }
            }
            5..=7 => CacheOp::Get {
                cf_id,
                file_id,
                block_offset,
                repeats: tc.draw(gs::integers::<usize>().min_value(1).max_value(4)),
            },
            8 => CacheOp::InvalidateSstable { cf_id, file_id },
            _ => CacheOp::InvalidateCf { cf_id },
        }
    })
}

#[hegel::test(prop_settings(24))]
fn clock_ring_block_cache_invariants(tc: TestCase) {
    let capacity_bytes = tc.draw(gs::integers::<usize>().min_value(1024).max_value(4096));
    let ops = tc.draw(gs::vecs(cache_op_gen()).min_size(1).max_size(60));
    let cache = ClockRingBlockCache::new_with_slots(capacity_bytes, 16);
    let mut model: BTreeMap<BlockCacheKey, Vec<u8>> = BTreeMap::new();
    let mut invalidated: BTreeMap<BlockCacheKey, ()> = BTreeMap::new();

    for op in ops {
        match op {
            CacheOp::Insert {
                cf_id,
                file_id,
                block_offset,
                value,
                oversized,
            } => {
                let key = BlockCacheKey {
                    cf_id,
                    file_id,
                    block_offset,
                };
                let estimated_bytes = if oversized {
                    capacity_bytes + 128
                } else {
                    128 + value.len()
                };
                let records = make_records(&block_offset.to_be_bytes(), &value);
                cache.insert_block(key, records, estimated_bytes);
                if oversized {
                    if let Some(hit) = cache.get_block(key) {
                        assert_eq!(Some(hit[0].value.as_slice()), model.get(&key).map(Vec::as_slice));
                    }
                } else {
                    model.insert(key, value);
                    invalidated.remove(&key);
                }
            }
            CacheOp::Get {
                cf_id,
                file_id,
                block_offset,
                repeats,
            } => {
                let key = BlockCacheKey {
                    cf_id,
                    file_id,
                    block_offset,
                };
                for _ in 0..repeats {
                    let actual = cache.get_block(key);
                    if invalidated.contains_key(&key) {
                        assert!(actual.is_none());
                    } else if let Some(records) = actual {
                        let expected = model.get(&key).expect("hit must exist in model");
                        assert_eq!(records[0].value.as_slice(), expected.as_slice());
                    }
                }
            }
            CacheOp::InvalidateSstable { cf_id, file_id } => {
                cache.invalidate_sstable(cf_id, file_id);
                let matching: Vec<BlockCacheKey> = model
                    .keys()
                    .copied()
                    .filter(|k| k.cf_id == cf_id && k.file_id == file_id)
                    .collect();
                for key in matching {
                    model.remove(&key);
                    invalidated.insert(key, ());
                    assert!(cache.get_block(key).is_none());
                }
            }
            CacheOp::InvalidateCf { cf_id } => {
                cache.invalidate_cf(cf_id);
                let matching: Vec<BlockCacheKey> = model
                    .keys()
                    .copied()
                    .filter(|k| k.cf_id == cf_id)
                    .collect();
                for key in matching {
                    model.remove(&key);
                    invalidated.insert(key, ());
                    assert!(cache.get_block(key).is_none());
                }
            }
        }
        let metrics = cache.metrics();
        assert!(metrics.bytes_used <= metrics.capacity_bytes);
    }

    let hot_cache = ClockRingBlockCache::new_with_slots(512, 4);
    let hot_key = BlockCacheKey {
        cf_id: 1,
        file_id: 1,
        block_offset: 0,
    };
    hot_cache.insert_block(hot_key, make_records(b"hot", b"value"), 128);
    for _ in 0..6 {
        assert!(hot_cache.get_block(hot_key).is_some());
    }
    for i in 1u64..=6 {
        let cold_key = BlockCacheKey {
            cf_id: 1,
            file_id: 2,
            block_offset: i,
        };
        hot_cache.insert_block(cold_key, make_records(&i.to_be_bytes(), b"cold"), 128);
    }
    assert!(hot_cache.get_block(hot_key).is_some());
    let hot_metrics = hot_cache.metrics();
    assert!(hot_metrics.evictions > 0);
    assert!(hot_metrics.bytes_used <= hot_metrics.capacity_bytes);
}

#[derive(Debug, Clone)]
enum StoreOp {
    CreateCf { cf_id: CfId },
    DropCf { cf_id: CfId },
    Put { cf_id: CfId, key: Vec<u8>, value: Vec<u8> },
    Delete { cf_id: CfId, key: Vec<u8> },
    FlushCf { cf_id: CfId },
    ToggleForceMiss { enabled: bool },
    ToggleBypassInserts { enabled: bool },
    Get { cf_id: CfId, key: Vec<u8> },
    ScanRangeLimit {
        cf_id: CfId,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: Option<usize>,
    },
    Reopen,
}

fn store_op_gen() -> impl hegel::PrintableGenerator<StoreOp> {
    hegel::compose!(|tc| {
        let cf_id = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));
        let key_byte = || tc.draw(gs::integers::<u8>().max_value(15));
        let make_key = |tc: &TestCase| vec![b'k', tc.draw(gs::integers::<u8>().max_value(15))];
        match tc.draw(gs::integers::<u8>().max_value(15)) {
            0 => StoreOp::CreateCf { cf_id },
            1 => StoreOp::DropCf { cf_id },
            2..=5 => StoreOp::Put {
                cf_id,
                key: make_key(tc),
                value: vec![tc.draw(gs::integers::<u8>()); tc.draw(gs::integers::<usize>().min_value(1).max_value(40))],
            },
            6..=7 => StoreOp::Delete {
                cf_id,
                key: make_key(tc),
            },
            8 => StoreOp::FlushCf { cf_id },
            9 => StoreOp::ToggleForceMiss {
                enabled: tc.draw(gs::booleans()),
            },
            10 => StoreOp::ToggleBypassInserts {
                enabled: tc.draw(gs::booleans()),
            },
            11..=12 => StoreOp::Get {
                cf_id,
                key: make_key(tc),
            },
            13..=14 => {
                let a = key_byte();
                let b = key_byte();
                let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                let limit = if tc.draw(gs::booleans()) {
                    Some(tc.draw(gs::integers::<usize>().max_value(6)))
                } else {
                    None
                };
                StoreOp::ScanRangeLimit {
                    cf_id,
                    start: vec![b'k', lo],
                    end: vec![b'k', hi],
                    limit,
                }
            }
            _ => StoreOp::Reopen,
        }
    })
}

fn find_first_sst_file(dir: &Path) -> Option<std::path::PathBuf> {
    let entries = fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = find_first_sst_file(&path) {
                return Some(found);
            }
        } else if path.extension().and_then(|e| e.to_str()) == Some("dat") {
            return Some(path);
        }
    }
    None
}

#[hegel::test(prop_settings(24))]
fn cf_lsm_block_cache_differential_and_fault_invariants(tc: TestCase) {
    let ops = tc.draw(gs::vecs(store_op_gen()).min_size(1).max_size(45));
    let dir = TempDir::new().expect("tempdir");
    let fault_cache = Arc::new(FaultInjectingBlockCache::new(ClockRingBlockCache::new(8192)));
    let mut store = CfLsmStore::open_with_cache(
        dir.path(),
        tight_lsm_config(),
        Some(Arc::clone(&fault_cache) as Arc<dyn SstableBlockCache>),
    )
    .expect("open store");

    let mut model: BTreeMap<CfId, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
    let mut dropped_cfs: BTreeSet<CfId> = BTreeSet::new();
    let mut dropped_any_cf = false;

    for op in ops {
        match op {
            StoreOp::CreateCf { cf_id } => {
                let mut txn = store.begin_txn();
                txn.create_cf(cf_id);
                let res = store.commit(txn);
                if model.contains_key(&cf_id) {
                    assert!(res.is_ok());
                } else if dropped_cfs.contains(&cf_id) {
                    match res {
                        Ok(()) => {
                            dropped_cfs.remove(&cf_id);
                            model.entry(cf_id).or_default();
                        }
                        Err(DBError::StorageError(_)) => {}
                        Err(err) => panic!("unexpected create cf error: {err:?}"),
                    }
                } else {
                    res.expect("create cf");
                    model.insert(cf_id, BTreeMap::new());
                }
            }
            StoreOp::DropCf { cf_id } => {
                let mut txn = store.begin_txn();
                txn.drop_cf(cf_id);
                let res = store.commit(txn);
                if res.is_ok() {
                    dropped_cfs.insert(cf_id);
                }
                if model.remove(&cf_id).is_some() {
                    res.expect("drop existing cf");
                    dropped_any_cf = true;
                } else {
                    let _ = res;
                }
            }
            StoreOp::Put { cf_id, key, value } => {
                let mut txn = store.begin_txn();
                txn.put(cf_id, key.clone(), value.clone());
                let res = store.commit(txn);
                if let Some(cf) = model.get_mut(&cf_id) {
                    res.expect("put existing cf");
                    cf.insert(key, value);
                } else {
                    assert!(res.is_err());
                }
            }
            StoreOp::Delete { cf_id, key } => {
                let mut txn = store.begin_txn();
                txn.delete(cf_id, key.clone());
                let res = store.commit(txn);
                if let Some(cf) = model.get_mut(&cf_id) {
                    res.expect("delete existing cf");
                    cf.remove(&key);
                } else {
                    assert!(res.is_err());
                }
            }
            StoreOp::FlushCf { cf_id } => {
                let res = store.flush_cf(cf_id);
                if model.contains_key(&cf_id) {
                    res.expect("flush existing cf");
                } else {
                    let _ = res;
                }
            }
            StoreOp::ToggleForceMiss { enabled } => {
                fault_cache.set_force_miss(enabled);
            }
            StoreOp::ToggleBypassInserts { enabled } => {
                fault_cache.set_bypass_inserts(enabled);
            }
            StoreOp::Get { cf_id, key } => {
                let actual = store.get(None, cf_id, &key);
                if let Some(cf) = model.get(&cf_id) {
                    assert_eq!(actual.expect("get existing cf"), cf.get(&key).cloned());
                } else {
                    assert!(actual.is_err());
                }
            }
            StoreOp::ScanRangeLimit {
                cf_id,
                start,
                end,
                limit,
            } => {
                let actual = store.scan_range_limit(
                    None,
                    cf_id,
                    Bound::Included(start.as_slice()),
                    Bound::Included(end.as_slice()),
                    limit,
                );
                if let Some(cf) = model.get(&cf_id) {
                    let mut expected: Vec<(Vec<u8>, Vec<u8>)> = cf
                        .range(start..=end)
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    if let Some(max_rows) = limit {
                        expected.truncate(max_rows);
                    }
                    assert_eq!(actual.expect("scan existing cf"), expected);
                } else if limit == Some(0) {
                    assert_eq!(actual.expect("zero limit scan"), Vec::new());
                } else {
                    assert!(actual.is_err());
                }
            }
            StoreOp::Reopen => {
                drop(store);
                store = CfLsmStore::open_with_cache(
                    dir.path(),
                    tight_lsm_config(),
                    Some(Arc::clone(&fault_cache) as Arc<dyn SstableBlockCache>),
                )
                .expect("reopen store");
            }
        }

        let metrics = fault_cache.metrics();
        assert!(metrics.bytes_used <= metrics.capacity_bytes);
        if dropped_any_cf {
            assert!(fault_cache.invalidated_cfs() > 0);
        }
    }

    for (&cf_id, cf) in &model {
        let all = store
            .scan_range_limit(None, cf_id, Bound::Unbounded, Bound::Unbounded, None)
            .expect("final scan");
        let expected: Vec<(Vec<u8>, Vec<u8>)> = cf
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(all, expected);
    }
    drop(store);

    let corrupt_dir = TempDir::new().expect("corrupt tempdir");
    let corrupt_cache = Arc::new(FaultInjectingBlockCache::new(ClockRingBlockCache::new(8192)));
    let mut corrupt_store = CfLsmStore::open_with_cache(
        corrupt_dir.path(),
        tight_lsm_config(),
        Some(Arc::clone(&corrupt_cache) as Arc<dyn SstableBlockCache>),
    )
    .expect("open corrupt store");
    let mut txn = corrupt_store.begin_txn();
    txn.create_cf(1);
    for i in 0u8..8 {
        txn.put(1, vec![b'a', i], vec![b'v'; 64]);
    }
    corrupt_store.commit(txn).expect("commit corrupt seed");
    corrupt_store.flush_cf(1).expect("flush corrupt seed");

    let sst_path = find_first_sst_file(&corrupt_dir.path().join("sstable"))
        .expect("sstable file must exist after flush");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&sst_path)
        .expect("open sstable");
    let mut buf = [0u8; 1];
    file.seek(SeekFrom::Start(0)).expect("seek sstable");
    file.read_exact(&mut buf).expect("read sstable byte");
    buf[0] ^= 0xFF;
    file.seek(SeekFrom::Start(0)).expect("seek sstable write");
    file.write_all(&buf).expect("write corrupted byte");
    file.sync_all().expect("sync corrupted sstable");
    drop(file);

    corrupt_cache.set_force_miss(true);
    let get_res = corrupt_store.get(None, 1, b"a\x00");
    assert!(matches!(get_res, Err(DBError::Corrupted(_))));
    let scan_res = corrupt_store.scan_range_limit(
        None,
        1,
        Bound::Unbounded,
        Bound::Unbounded,
        Some(4),
    );
    assert!(matches!(scan_res, Err(DBError::Corrupted(_))));
}

#[hegel::test(prop_settings(40))]
fn crft_binary_frame_codec_and_corruption_invariants(tc: TestCase) {
    let req_id = tc.draw(gs::integers::<u64>());
    let op_byte = tc.draw(gs::integers::<u8>().min_value(1).max_value(4));
    let op = RpcOp::try_from(op_byte).expect("valid op");
    let flags = tc.draw(gs::integers::<u8>().max_value(1));
    let payload_len = tc.draw(gs::integers::<usize>().max_value(2048));
    let payload = tc.draw(
        gs::vecs(gs::integers::<u8>())
            .min_size(payload_len)
            .max_size(payload_len),
    );
    let max_frame_bytes = 4096usize;

    let encoded =
        encode_frame(req_id, op, flags, &payload, max_frame_bytes).expect("encode valid frame");
    let decoded = decode_frame(&encoded, max_frame_bytes).expect("decode valid frame");
    assert_eq!(decoded.req_id, req_id);
    assert_eq!(decoded.op, op);
    assert_eq!(decoded.flags, flags);
    assert_eq!(decoded.payload, payload);

    let flip_idx = tc.draw(gs::integers::<usize>().max_value(encoded.len() - 1));
    let mut flipped = encoded.clone();
    flipped[flip_idx] ^= 0x01;
    assert!(matches!(
        decode_frame(&flipped, max_frame_bytes),
        Err(DBError::Corrupted(_))
    ));

    let truncate_by = tc.draw(gs::integers::<usize>().min_value(1).max_value(encoded.len()));
    let truncated = &encoded[..encoded.len() - truncate_by];
    assert!(decode_frame(truncated, max_frame_bytes).is_err());

    let mut extended = encoded.clone();
    extended.push(0xAA);
    assert!(decode_frame(&extended, max_frame_bytes).is_err());

    if !payload.is_empty() {
        assert!(encode_frame(req_id, op, flags, &payload, payload.len() - 1).is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_binary_rpc_deterministic_fault_injection_resilience() {
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    let mut faults = Vec::new();
    let mut members = BTreeMap::new();

    for node_id in 1u64..=3 {
        let dir = TempDir::new().expect("node tempdir");
        let cfg = binary_raft_config(node_id, SocketAddr::from(([127, 0, 0, 1], 0)), 1500);
        let raw_transport: Arc<dyn RaftRpcTransport> =
            Arc::new(TcpBinaryRaftTransport::new(cfg.binary_rpc));
        let fault = Arc::new(FaultInjectingRaftTransport::new(raw_transport));
        let node = RaftSqlDatabase::open_with_transport(
            dir.path(),
            cfg,
            Some(Arc::clone(&fault) as Arc<dyn RaftRpcTransport>),
        )
        .await
        .expect("open raft node");
        members.insert(node_id, node.http_addr().to_string());
        dirs.push(dir);
        nodes.push(node);
        faults.push(fault);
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
    let follower_idx = (leader_idx + 1) % 3;
    let other_follower_idx = (leader_idx + 2) % 3;

    setup_raft_outbox(&nodes[leader_idx]).await;

    let initial_rows = vec![
        OutboxRow {
            id: 1,
            shard_key: 0,
            txid: 1,
            payload: "init-1".to_string(),
        },
        OutboxRow {
            id: 2,
            shard_key: 0,
            txid: 2,
            payload: "init-2".to_string(),
        },
    ];
    assert_eq!(
        nodes[leader_idx]
            .append_binary_batch_async(BinaryAppendBatch {
                table: "outbox".to_string(),
                rows: initial_rows.iter().map(OutboxRow::to_binary_row).collect(),
            })
            .await
            .expect("initial batch"),
        2
    );

    faults[leader_idx].corrupt_response_crc_next(1);
    let mut saw_crc_fault = false;
    for _ in 0..50 {
        if faults[leader_idx].corrupted_frames() > 0 {
            saw_crc_fault = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_crc_fault);
    assert!(faults[leader_idx].corrupted_frames() > 0);

    faults[leader_idx].fail_disconnect_next(2);
    let reconnect_row = OutboxRow {
        id: 3,
        shard_key: 0,
        txid: 3,
        payload: "after-disconnect".to_string(),
    };
    let mut wrote_after_disconnect = false;
    for _ in 0..10 {
        if nodes[leader_idx]
            .append_binary_batch_async(BinaryAppendBatch {
                table: "outbox".to_string(),
                rows: vec![reconnect_row.to_binary_row()],
            })
            .await
            .is_ok()
        {
            wrote_after_disconnect = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(wrote_after_disconnect);

    let partitioned_addr = nodes[other_follower_idx].http_addr().to_string();
    faults[leader_idx].partition_peer(partitioned_addr.clone());
    faults[follower_idx].partition_peer(partitioned_addr);
    faults[other_follower_idx].partition_peer(nodes[leader_idx].http_addr().to_string());
    faults[other_follower_idx].partition_peer(nodes[follower_idx].http_addr().to_string());

    let quorum_rows = vec![
        OutboxRow {
            id: 4,
            shard_key: 0,
            txid: 4,
            payload: "quorum-1".to_string(),
        },
        OutboxRow {
            id: 5,
            shard_key: 0,
            txid: 5,
            payload: "quorum-2".to_string(),
        },
    ];
    assert_eq!(
        nodes[leader_idx]
            .append_binary_batch_async(BinaryAppendBatch {
                table: "outbox".to_string(),
                rows: quorum_rows.iter().map(OutboxRow::to_binary_row).collect(),
            })
            .await
            .expect("quorum batch during partition"),
        2
    );

    for fault in &faults {
        fault.heal_all();
    }

    let mut all_rows = initial_rows;
    all_rows.push(reconnect_row);
    all_rows.extend(quorum_rows);
    let expected_binary: Vec<BinaryRow> = all_rows.iter().map(OutboxRow::to_binary_row).collect();
    let expected_sql = QueryResult::Rows {
        columns: vec![
            "id".to_string(),
            "shard_key".to_string(),
            "txid".to_string(),
            "payload".to_string(),
        ],
        rows: all_rows.iter().map(OutboxRow::to_sql_row).collect(),
    };
    let fetch = BinaryIndexFetch {
        table: "outbox".to_string(),
        index_name: "idx_outbox_poll".to_string(),
        prefix_values: vec![SqlValue::Int(0)],
        after_cursor: Vec::new(),
        limit: 20,
    };

    for node in &nodes {
        node.wait_for_leader(Duration::from_secs(5))
            .await
            .expect("wait leader after heal");
        let mut caught_up = false;
        for _ in 0..60 {
            let bin = node
                .fetch_binary_indexed_async(fetch.clone(), ReadConsistency::Linearizable)
                .await;
            let sql = node
                .execute_with_consistency(
                    "SELECT id, shard_key, txid, payload FROM outbox ORDER BY id ASC",
                    ReadConsistency::Linearizable,
                )
                .await;
            if matches!(bin, Ok(ref rows) if rows == &expected_binary)
                && matches!(sql, Ok(ref res) if res == &expected_sql)
            {
                caught_up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(caught_up);
        node.verify_local_storage().expect("verify local storage");
    }

    for node in nodes {
        node.shutdown().await.expect("shutdown node");
    }
    drop(dirs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_binary_tcp_mux_and_metrics_e2e() {
    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();

    for node_id in 1u64..=3 {
        let dir = TempDir::new().expect("node tempdir");
        let cfg = binary_raft_config(node_id, SocketAddr::from(([127, 0, 0, 1], 0)), 5000);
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
    let follower_idx = (leader_idx + 1) % 3;

    setup_raft_outbox(&nodes[leader_idx]).await;

    let leader_rows: Vec<OutboxRow> = (1i64..=6)
        .map(|i| OutboxRow {
            id: i,
            shard_key: 0,
            txid: i * 10,
            payload: format!("leader-{i}"),
        })
        .collect();
    let follower_rows: Vec<OutboxRow> = (7i64..=12)
        .map(|i| OutboxRow {
            id: i,
            shard_key: 0,
            txid: i * 10,
            payload: format!("follower-{i}"),
        })
        .collect();

    let (lead_res, foll_res) = tokio::join!(
        nodes[leader_idx].append_binary_batch_async(BinaryAppendBatch {
            table: "outbox".to_string(),
            rows: leader_rows.iter().map(OutboxRow::to_binary_row).collect(),
        }),
        nodes[follower_idx].append_binary_batch_async(BinaryAppendBatch {
            table: "outbox".to_string(),
            rows: follower_rows.iter().map(OutboxRow::to_binary_row).collect(),
        }),
    );
    assert_eq!(lead_res.expect("leader concurrent batch"), 6);
    assert_eq!(foll_res.expect("follower concurrent batch"), 6);

    let mut expected_rows = leader_rows;
    expected_rows.extend(follower_rows);
    let expected_binary: Vec<BinaryRow> = expected_rows
        .iter()
        .map(OutboxRow::to_binary_row)
        .collect();
    let expected_sql = QueryResult::Rows {
        columns: vec![
            "id".to_string(),
            "shard_key".to_string(),
            "txid".to_string(),
            "payload".to_string(),
        ],
        rows: expected_rows.iter().map(OutboxRow::to_sql_row).collect(),
    };

    let client = reqwest::Client::new();
    for node in &nodes {
        let mut paged = Vec::new();
        let mut cursor = Vec::new();
        loop {
            let page = node
                .fetch_binary_indexed_async(
                    BinaryIndexFetch {
                        table: "outbox".to_string(),
                        index_name: "idx_outbox_poll".to_string(),
                        prefix_values: vec![SqlValue::Int(0)],
                        after_cursor: cursor.clone(),
                        limit: 4,
                    },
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
            if len < 4 {
                break;
            }
        }
        assert_eq!(paged, expected_binary);

        let sql = node
            .execute_with_consistency(
                "SELECT id, shard_key, txid, payload FROM outbox ORDER BY id ASC",
                ReadConsistency::Linearizable,
            )
            .await
            .expect("sql select");
        assert_eq!(sql, expected_sql);

        let resp = client
            .get(format!("http://{}/raft/metrics", node.http_addr()))
            .send()
            .await
            .expect("get metrics");
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = resp.json().await.expect("parse metrics json");
        assert!(body.get("current_leader").is_some());

        assert!(node.block_cache_metrics().expect("cache metrics").enabled);
        node.verify_local_storage().expect("verify local storage");
    }

    let http_only_dir = TempDir::new().expect("http only tempdir");
    let mut http_only_cfg =
        RaftSqlConfig::enabled(4, SocketAddr::from(([127, 0, 0, 1], 0)), Vec::new());
    http_only_cfg.binary_rpc = BinaryRpcConfig::default();
    let http_only_node = RaftSqlDatabase::open(http_only_dir.path(), http_only_cfg)
        .await
        .expect("open http only node");
    let bin_transport = TcpBinaryRaftTransport::new(BinaryRpcConfig::enabled().with_rpc_timeout_ms(1000));
    let dial_res = bin_transport
        .send_frame(
            &http_only_node.http_addr().to_string(),
            RpcOp::AppendEntries,
            b"{}".to_vec(),
        )
        .await;
    assert!(dial_res.is_err());

    http_only_node.shutdown().await.expect("shutdown http only");
    for node in nodes {
        node.shutdown().await.expect("shutdown node");
    }
    drop(dirs);
}
