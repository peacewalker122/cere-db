use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::ops::Bound;

use ceredb::error::DBError;
use ceredb::storage::cf_lsm::wal::{self, WalOp};
use ceredb::storage::cf_lsm::{
    BackgroundMaintenanceConfig, CATALOG_CF_ID, CfId, CfLsmConfig, CfLsmStore,
    WalPreallocateConfig,
};
use ceredb::storage::experimental::classify_storage_root;
use ceredb::{
    ExperimentalEngine, KV2, QueryResult, SqlConfig, SqlDatabase, SqlStorageStats, SqlValue,
};
use hegel::generators as gs;
use hegel::{HealthCheck, Settings, TestCase};

const INTERESTING_KEYS: [&[u8]; 6] = [b"", &[0x00], &[0x00, 0x01], &[0x80], &[0xff], b"k"];

fn storage_settings() -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(25),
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

fn fill_pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn draw_key(tc: &TestCase) -> Vec<u8> {
    if tc.draw(gs::booleans()) {
        tc.draw(gs::sampled_from(&INTERESTING_KEYS)).to_vec()
    } else {
        tc.draw(gs::binary().max_size(6))
    }
}

fn draw_value(tc: &TestCase) -> Vec<u8> {
    match tc.draw(gs::integers::<u8>().max_value(4)) {
        0 => Vec::new(),
        1 => tc.draw(gs::binary().max_size(12)),
        2 => tc.draw(gs::binary().min_size(40).max_size(96)),
        _ => {
            let len = tc.draw(gs::integers::<usize>().min_value(4200).max_value(5600));
            let seed = tc.draw(gs::integers::<u8>());
            fill_pattern(len, seed)
        }
    }
}

#[derive(Debug, Clone)]
enum CfOp {
    Put { cf_id: CfId, key: Vec<u8>, value: Vec<u8> },
    Delete { cf_id: CfId, key: Vec<u8> },
    MultiPut {
        key1: Vec<u8>,
        val1: Vec<u8>,
        key2: Vec<u8>,
        val2: Vec<u8>,
    },
    CreateAndDropTemp { temp_cf: CfId, key: Vec<u8> },
    Reopen,
}

fn cf_op_gen(next_temp: u64) -> impl hegel::PrintableGenerator<CfOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(4)) {
            0 => CfOp::Put {
                cf_id: tc.draw(gs::integers::<CfId>().min_value(1).max_value(2)),
                key: draw_key(tc),
                value: draw_value(tc),
            },
            1 => CfOp::Delete {
                cf_id: tc.draw(gs::integers::<CfId>().min_value(1).max_value(2)),
                key: draw_key(tc),
            },
            2 => CfOp::MultiPut {
                key1: draw_key(tc),
                val1: draw_value(tc),
                key2: draw_key(tc),
                val2: draw_value(tc),
            },
            3 => CfOp::CreateAndDropTemp {
                temp_cf: next_temp,
                key: draw_key(tc),
            },
            _ => CfOp::Reopen,
        }
    })
}

fn verify_cf_models(
    store: &CfLsmStore,
    models: &BTreeMap<CfId, BTreeMap<Vec<u8>, Vec<u8>>>,
    seen: &BTreeMap<CfId, BTreeSet<Vec<u8>>>,
) {
    for (&cf_id, model) in models {
        if let Some(keys) = seen.get(&cf_id) {
            for key in keys {
                assert_eq!(store.get(None, cf_id, key).unwrap(), model.get(key).cloned());
            }
        }
        let expected: Vec<(Vec<u8>, Vec<u8>)> =
            model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let actual = store
            .scan_range(None, cf_id, Bound::Unbounded, Bound::Unbounded)
            .unwrap();
        assert_eq!(actual, expected);
    }
    let _ = store.verify_all().unwrap();
}

#[hegel::test(storage_settings())]
fn cf_lsm_multi_cf_flushes_compaction_and_reopen_match_model(tc: TestCase) {
    let op_count = tc.draw(gs::integers::<usize>().min_value(1).max_value(14));
    let mut ops = Vec::with_capacity(op_count);
    let mut temp_cf = 100u64;
    for _ in 0..op_count {
        let op = tc.draw(cf_op_gen(temp_cf));
        if matches!(op, CfOp::CreateAndDropTemp { .. }) {
            temp_cf += 1;
        }
        ops.push(op);
    }

    let dir = tempfile::tempdir().unwrap();
    let cfg = tight_lsm_config();
    let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
    let mut init = store.begin_txn();
    init.create_cf(1);
    init.create_cf(2);
    store.commit(init).unwrap();

    let mut models: BTreeMap<CfId, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
    models.insert(1, BTreeMap::new());
    models.insert(2, BTreeMap::new());
    let mut seen: BTreeMap<CfId, BTreeSet<Vec<u8>>> = BTreeMap::new();

    for op in ops {
        match op {
            CfOp::Put { cf_id, key, value } => {
                let mut txn = store.begin_txn();
                txn.put(cf_id, key.clone(), value.clone());
                store.commit(txn).unwrap();
                seen.entry(cf_id).or_default().insert(key.clone());
                models.entry(cf_id).or_default().insert(key, value);
            }
            CfOp::Delete { cf_id, key } => {
                let mut txn = store.begin_txn();
                txn.delete(cf_id, key.clone());
                store.commit(txn).unwrap();
                seen.entry(cf_id).or_default().insert(key.clone());
                models.entry(cf_id).or_default().remove(&key);
            }
            CfOp::MultiPut {
                key1,
                val1,
                key2,
                val2,
            } => {
                let mut txn = store.begin_txn();
                txn.put(1, key1.clone(), val1.clone());
                txn.put(2, key2.clone(), val2.clone());
                store.commit(txn).unwrap();
                seen.entry(1).or_default().insert(key1.clone());
                seen.entry(2).or_default().insert(key2.clone());
                models.entry(1).or_default().insert(key1, val1);
                models.entry(2).or_default().insert(key2, val2);
            }
            CfOp::CreateAndDropTemp { temp_cf, key } => {
                let mut t1 = store.begin_txn();
                t1.create_cf(temp_cf);
                t1.put(temp_cf, key, b"tmp".to_vec());
                store.commit(t1).unwrap();
                let mut t2 = store.begin_txn();
                t2.drop_cf(temp_cf);
                store.commit(t2).unwrap();
                assert!(!store.list_cf_ids().contains(&temp_cf));
            }
            CfOp::Reopen => {
                drop(store);
                store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
            }
        }
    }

    verify_cf_models(&store, &models, &seen);
    drop(store);

    let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
    verify_cf_models(&reopened, &models, &seen);
}

fn snapshot_cf_store(store: &CfLsmStore, cf_ids: &[CfId]) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    cf_ids
        .iter()
        .map(|&cf_id| {
            store
                .scan_range(None, cf_id, Bound::Unbounded, Bound::Unbounded)
                .unwrap()
        })
        .collect()
}

#[hegel::test(storage_settings())]
fn cf_lsm_wal_crash_recovery_is_atomic_across_cfs(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u8>());
    let truncate_fault = tc.draw(gs::booleans());
    let val = fill_pattern(tc.draw(gs::integers::<usize>().min_value(1).max_value(200)), seed);

    let cf_ids = [CATALOG_CF_ID, 1, 2];
    let dir = tempfile::tempdir().unwrap();
    let cfg = CfLsmConfig {
        memtable_size_threshold: 1024 * 1024,
        wal_segment_size: 1024 * 1024,
        ..tight_lsm_config()
    };

    let wal_path;
    let base_wal_bytes;
    let pre_snapshot;
    let post_snapshot;
    let txn_bytes;

    {
        let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        let mut init = store.begin_txn();
        init.create_cf(1);
        init.create_cf(2);
        init.put(CATALOG_CF_ID, b"meta".to_vec(), b"v1".to_vec());
        init.put(1, b"del".to_vec(), b"old".to_vec());
        init.put(1, b"keep1".to_vec(), b"one".to_vec());
        init.put(2, b"keep2".to_vec(), b"two".to_vec());
        store.commit(init).unwrap();

        wal_path = store.active_wal_path();
        base_wal_bytes = fs::read(&wal_path).unwrap();
        pre_snapshot = snapshot_cf_store(&store, &cf_ids);
        let _ = store.verify_all().unwrap();

        let ops = vec![
            WalOp::Put {
                cf_id: CATALOG_CF_ID,
                seq: 5,
                key: b"meta".to_vec(),
                value: b"v2".to_vec(),
            },
            WalOp::Delete {
                cf_id: 1,
                seq: 6,
                key: b"del".to_vec(),
            },
            WalOp::Put {
                cf_id: 2,
                seq: 7,
                key: b"new2".to_vec(),
                value: val.clone(),
            },
        ];
        txn_bytes = wal::encode_transaction(99, &ops).unwrap();

        let mut full_wal = base_wal_bytes.clone();
        full_wal.extend_from_slice(&txn_bytes);
        fs::write(&wal_path, &full_wal).unwrap();
        drop(store);

        let full_reopened = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
        post_snapshot = snapshot_cf_store(&full_reopened, &cf_ids);
        assert_ne!(pre_snapshot, post_snapshot);
        let _ = full_reopened.verify_all().unwrap();
    }

    let faulted_tail = if truncate_fault {
        let cut = tc.draw(gs::integers::<usize>().max_value(txn_bytes.len()));
        txn_bytes[..cut].to_vec()
    } else {
        let pos = tc.draw(gs::integers::<usize>().max_value(txn_bytes.len() - 1));
        let mask = tc.draw(gs::integers::<u8>().min_value(1).max_value(u8::MAX));
        let mut flipped = txn_bytes.clone();
        flipped[pos] ^= mask;
        flipped
    };

    let mut faulted_wal = base_wal_bytes.clone();
    faulted_wal.extend_from_slice(&faulted_tail);
    let faulted_len = faulted_wal.len() as u64;
    fs::write(&wal_path, &faulted_wal).unwrap();

    if truncate_fault {
        let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
        let recovered = snapshot_cf_store(&reopened, &cf_ids);
        assert!(recovered == pre_snapshot || recovered == post_snapshot);
        let _ = reopened.verify_all().unwrap();
    } else {
        match CfLsmStore::open(dir.path(), cfg.clone()) {
            Ok(reopened) => {
                let recovered = snapshot_cf_store(&reopened, &cf_ids);
                assert_eq!(recovered, pre_snapshot);
                let _ = reopened.verify_all().unwrap();
            }
            Err(DBError::Corrupted(_)) => {
                assert_eq!(fs::metadata(&wal_path).unwrap().len(), faulted_len);
                fs::write(&wal_path, &base_wal_bytes).unwrap();
                let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
                let recovered = snapshot_cf_store(&reopened, &cf_ids);
                assert_eq!(recovered, pre_snapshot);
                let _ = reopened.verify_all().unwrap();
            }
            Err(other) => panic!("unexpected CF-LSM recovery error: {other}"),
        }
    }
}

#[derive(Debug, Clone)]
enum TableKind {
    Range,
    List,
    Plain,
}

#[derive(Debug, Clone)]
enum SqlCfOp {
    Insert {
        table: TableKind,
        key_idx: usize,
        note: Option<String>,
        big: bool,
    },
    MoveRangeKey {
        src_idx: usize,
        dst_idx: usize,
        new_note: Option<String>,
    },
    UpdateNote {
        table: TableKind,
        key_idx: usize,
        note: Option<String>,
    },
    Delete {
        table: TableKind,
        key_idx: usize,
    },
    Reopen,
}

const RANGE_KEYS: [i64; 6] = [-20, 0, 42, 100, 150, 999];
const LIST_KEYS: [&str; 5] = ["alpha", "beta", "gamma", "delta", "other"];
const NOTES: [Option<&str>; 4] = [None, Some("a"), Some("m"), Some("z")];

fn table_kind_gen() -> impl hegel::PrintableGenerator<TableKind> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(2)) {
            0 => TableKind::Range,
            1 => TableKind::List,
            _ => TableKind::Plain,
        }
    })
}

fn note_gen() -> impl hegel::PrintableGenerator<Option<String>> {
    hegel::compose!(|tc| {
        tc.draw(gs::sampled_from(&NOTES)).map(str::to_string)
    })
}

fn sql_cf_op_gen() -> impl hegel::PrintableGenerator<SqlCfOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(4)) {
            0 => {
                let table = tc.draw(table_kind_gen());
                let max_key = match table {
                    TableKind::List => LIST_KEYS.len() - 1,
                    _ => RANGE_KEYS.len() - 1,
                };
                SqlCfOp::Insert {
                    table,
                    key_idx: tc.draw(gs::integers::<usize>().max_value(max_key)),
                    note: tc.draw(note_gen()),
                    big: tc.draw(gs::integers::<u8>().max_value(5)) == 0,
                }
            }
            1 => SqlCfOp::MoveRangeKey {
                src_idx: tc.draw(gs::integers::<usize>().max_value(RANGE_KEYS.len() - 1)),
                dst_idx: tc.draw(gs::integers::<usize>().max_value(RANGE_KEYS.len() - 1)),
                new_note: tc.draw(note_gen()),
            },
            2 => {
                let table = tc.draw(table_kind_gen());
                let max_key = match table {
                    TableKind::List => LIST_KEYS.len() - 1,
                    _ => RANGE_KEYS.len() - 1,
                };
                SqlCfOp::UpdateNote {
                    table,
                    key_idx: tc.draw(gs::integers::<usize>().max_value(max_key)),
                    note: tc.draw(note_gen()),
                }
            }
            3 => {
                let table = tc.draw(table_kind_gen());
                let max_key = match table {
                    TableKind::List => LIST_KEYS.len() - 1,
                    _ => RANGE_KEYS.len() - 1,
                };
                SqlCfOp::Delete {
                    table,
                    key_idx: tc.draw(gs::integers::<usize>().max_value(max_key)),
                }
            }
            _ => SqlCfOp::Reopen,
        }
    })
}

fn sql_note_literal(note: &Option<String>, big: bool) -> String {
    match note {
        None => "NULL".to_string(),
        Some(text) if big => format!("'{}'", text.repeat(600)),
        Some(text) => format!("'{text}'"),
    }
}

fn sql_note_value(note: &Option<String>, big: bool) -> SqlValue {
    match note {
        None => SqlValue::Null,
        Some(text) if big => SqlValue::Text(text.repeat(600)),
        Some(text) => SqlValue::Text(text.clone()),
    }
}

fn verify_sql_cf_state(
    db: &SqlDatabase,
    range_model: &BTreeMap<i64, SqlValue>,
    list_model: &BTreeMap<String, SqlValue>,
    plain_model: &BTreeMap<i64, SqlValue>,
) {
    let range_rows: Vec<Vec<SqlValue>> = range_model
        .iter()
        .map(|(&k, v)| vec![SqlValue::BigInt(k), v.clone()])
        .collect();
    assert_eq!(
        db.execute("SELECT id, note FROM range_t ORDER BY id ASC")
            .unwrap(),
        QueryResult::Rows {
            columns: vec!["id".into(), "note".into()],
            rows: range_rows,
        }
    );
    let list_rows: Vec<Vec<SqlValue>> = list_model
        .iter()
        .map(|(k, v)| vec![SqlValue::Text(k.clone()), v.clone()])
        .collect();
    assert_eq!(
        db.execute("SELECT k, note FROM list_t ORDER BY k ASC")
            .unwrap(),
        QueryResult::Rows {
            columns: vec!["k".into(), "note".into()],
            rows: list_rows,
        }
    );
    let plain_rows: Vec<Vec<SqlValue>> = plain_model
        .iter()
        .map(|(&k, v)| vec![SqlValue::BigInt(k), v.clone()])
        .collect();
    assert_eq!(
        db.execute("SELECT id, note FROM plain_t ORDER BY id ASC")
            .unwrap(),
        QueryResult::Rows {
            columns: vec!["id".into(), "note".into()],
            rows: plain_rows,
        }
    );
    let stats = db.verify_storage().unwrap();
    assert!(matches!(stats, SqlStorageStats::ColumnFamilyLsm(_)));
    let live_non_catalog: BTreeSet<u64> = db
        .live_file_ids()
        .unwrap()
        .into_iter()
        .filter(|&id| id != CATALOG_CF_ID)
        .collect();
    let physical: BTreeSet<u64> = db.list_partition_files().unwrap().into_iter().collect();
    assert_eq!(physical, live_non_catalog);
}

#[hegel::test(storage_settings())]
fn sql_cf_lsm_partitioned_tables_match_reference_model(tc: TestCase) {
    let ops = tc.draw(gs::vecs(sql_cf_op_gen()).min_size(1).max_size(14));
    let dir = tempfile::tempdir().unwrap();
    let cfg = SqlConfig::column_family_lsm_with(tight_lsm_config());
    let mut db = SqlDatabase::open(dir.path(), cfg.clone()).unwrap();

    db.execute(
        "CREATE TABLE range_t (id BIGINT NOT NULL, note TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute("CREATE TABLE range_lo PARTITION OF range_t FOR VALUES FROM (0) TO (100)")
        .unwrap();
    db.execute("CREATE TABLE range_hi PARTITION OF range_t FOR VALUES FROM (100) TO (200)")
        .unwrap();
    db.execute("CREATE TABLE range_def PARTITION OF range_t DEFAULT")
        .unwrap();

    db.execute(
        "CREATE TABLE list_t (k TEXT NOT NULL, note TEXT, PRIMARY KEY (k)) PARTITION BY LIST (k)",
    )
    .unwrap();
    db.execute("CREATE TABLE list_ab PARTITION OF list_t FOR VALUES IN ('alpha', 'beta')")
        .unwrap();
    db.execute("CREATE TABLE list_gd PARTITION OF list_t FOR VALUES IN ('gamma', 'delta')")
        .unwrap();
    db.execute("CREATE TABLE list_def PARTITION OF list_t DEFAULT")
        .unwrap();

    db.execute("CREATE TABLE plain_t (id BIGINT NOT NULL, note TEXT, PRIMARY KEY (id))")
        .unwrap();

    let mut range_model: BTreeMap<i64, SqlValue> = BTreeMap::new();
    let mut list_model: BTreeMap<String, SqlValue> = BTreeMap::new();
    let mut plain_model: BTreeMap<i64, SqlValue> = BTreeMap::new();

    for op in ops {
        match op {
            SqlCfOp::Insert {
                table,
                key_idx,
                note,
                big,
            } => {
                let lit = sql_note_literal(&note, big);
                let val = sql_note_value(&note, big);
                match table {
                    TableKind::Range => {
                        let k = RANGE_KEYS[key_idx];
                        let res = db.execute(&format!("INSERT INTO range_t VALUES ({k}, {lit})"));
                        if range_model.contains_key(&k) {
                            assert!(res.is_err());
                        } else {
                            assert_eq!(res.unwrap(), QueryResult::AffectedRows(1));
                            range_model.insert(k, val);
                        }
                    }
                    TableKind::List => {
                        let k = LIST_KEYS[key_idx];
                        let res = db.execute(&format!("INSERT INTO list_t VALUES ('{k}', {lit})"));
                        if list_model.contains_key(k) {
                            assert!(res.is_err());
                        } else {
                            assert_eq!(res.unwrap(), QueryResult::AffectedRows(1));
                            list_model.insert(k.to_string(), val);
                        }
                    }
                    TableKind::Plain => {
                        let k = RANGE_KEYS[key_idx];
                        let res = db.execute(&format!("INSERT INTO plain_t VALUES ({k}, {lit})"));
                        if plain_model.contains_key(&k) {
                            assert!(res.is_err());
                        } else {
                            assert_eq!(res.unwrap(), QueryResult::AffectedRows(1));
                            plain_model.insert(k, val);
                        }
                    }
                }
            }
            SqlCfOp::MoveRangeKey {
                src_idx,
                dst_idx,
                new_note,
            } => {
                let src = RANGE_KEYS[src_idx];
                let dst = RANGE_KEYS[dst_idx];
                let lit = sql_note_literal(&new_note, false);
                let val = sql_note_value(&new_note, false);
                let res = db.execute(&format!(
                    "UPDATE range_t SET id = {dst}, note = {lit} WHERE id = {src}"
                ));
                if !range_model.contains_key(&src) {
                    assert_eq!(res.unwrap(), QueryResult::AffectedRows(0));
                } else if dst != src && range_model.contains_key(&dst) {
                    assert!(res.is_err());
                } else {
                    assert_eq!(res.unwrap(), QueryResult::AffectedRows(1));
                    range_model.remove(&src);
                    range_model.insert(dst, val);
                }
            }
            SqlCfOp::UpdateNote {
                table,
                key_idx,
                note,
            } => {
                let lit = sql_note_literal(&note, false);
                let val = sql_note_value(&note, false);
                match table {
                    TableKind::Range => {
                        let k = RANGE_KEYS[key_idx];
                        let res = db
                            .execute(&format!("UPDATE range_t SET note = {lit} WHERE id = {k}"))
                            .unwrap();
                        if range_model.contains_key(&k) {
                            assert_eq!(res, QueryResult::AffectedRows(1));
                            range_model.insert(k, val);
                        } else {
                            assert_eq!(res, QueryResult::AffectedRows(0));
                        }
                    }
                    TableKind::List => {
                        let k = LIST_KEYS[key_idx];
                        let res = db
                            .execute(&format!("UPDATE list_t SET note = {lit} WHERE k = '{k}'"))
                            .unwrap();
                        if list_model.contains_key(k) {
                            assert_eq!(res, QueryResult::AffectedRows(1));
                            list_model.insert(k.to_string(), val);
                        } else {
                            assert_eq!(res, QueryResult::AffectedRows(0));
                        }
                    }
                    TableKind::Plain => {
                        let k = RANGE_KEYS[key_idx];
                        let res = db
                            .execute(&format!("UPDATE plain_t SET note = {lit} WHERE id = {k}"))
                            .unwrap();
                        if plain_model.contains_key(&k) {
                            assert_eq!(res, QueryResult::AffectedRows(1));
                            plain_model.insert(k, val);
                        } else {
                            assert_eq!(res, QueryResult::AffectedRows(0));
                        }
                    }
                }
            }
            SqlCfOp::Delete { table, key_idx } => match table {
                TableKind::Range => {
                    let k = RANGE_KEYS[key_idx];
                    let expected = usize::from(range_model.remove(&k).is_some());
                    assert_eq!(
                        db.execute(&format!("DELETE FROM range_t WHERE id = {k}"))
                            .unwrap(),
                        QueryResult::AffectedRows(expected)
                    );
                }
                TableKind::List => {
                    let k = LIST_KEYS[key_idx];
                    let expected = usize::from(list_model.remove(k).is_some());
                    assert_eq!(
                        db.execute(&format!("DELETE FROM list_t WHERE k = '{k}'"))
                            .unwrap(),
                        QueryResult::AffectedRows(expected)
                    );
                }
                TableKind::Plain => {
                    let k = RANGE_KEYS[key_idx];
                    let expected = usize::from(plain_model.remove(&k).is_some());
                    assert_eq!(
                        db.execute(&format!("DELETE FROM plain_t WHERE id = {k}"))
                            .unwrap(),
                        QueryResult::AffectedRows(expected)
                    );
                }
            },
            SqlCfOp::Reopen => {
                drop(db);
                db = SqlDatabase::open(dir.path(), cfg.clone()).unwrap();
            }
        }
    }

    verify_sql_cf_state(&db, &range_model, &list_model, &plain_model);
    drop(db);

    let reopened = SqlDatabase::open(dir.path(), cfg).unwrap();
    verify_sql_cf_state(&reopened, &range_model, &list_model, &plain_model);
}

#[derive(Debug, Clone)]
enum RangePred {
    Eq(i64),
    Between(i64, i64),
    Lt(i64),
    Gte(i64),
    ValIsNull,
    And(Box<RangePred>, Box<RangePred>),
    Or(Box<RangePred>, Box<RangePred>),
    Not(Box<RangePred>),
}

impl RangePred {
    fn to_sql(&self) -> String {
        match self {
            Self::Eq(v) => format!("id = {v}"),
            Self::Between(a, b) => format!("id BETWEEN {a} AND {b}"),
            Self::Lt(v) => format!("id < {v}"),
            Self::Gte(v) => format!("id >= {v}"),
            Self::ValIsNull => "note IS NULL".to_string(),
            Self::And(a, b) => format!("({} AND {})", a.to_sql(), b.to_sql()),
            Self::Or(a, b) => format!("({} OR {})", a.to_sql(), b.to_sql()),
            Self::Not(inner) => format!("(NOT {})", inner.to_sql()),
        }
    }

    fn eval_3vl(&self, id: i64, note: Option<&str>) -> Option<bool> {
        match self {
            Self::Eq(v) => Some(id == *v),
            Self::Between(a, b) => Some(id >= *a && id <= *b),
            Self::Lt(v) => Some(id < *v),
            Self::Gte(v) => Some(id >= *v),
            Self::ValIsNull => Some(note.is_none()),
            Self::And(a, b) => match (a.eval_3vl(id, note), b.eval_3vl(id, note)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            Self::Or(a, b) => match (a.eval_3vl(id, note), b.eval_3vl(id, note)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
            Self::Not(inner) => inner.eval_3vl(id, note).map(|v| !v),
        }
    }
}

const PRUNE_BOUNDS: [i64; 6] = [-150, -50, 0, 50, 150, 250];

fn range_atom_gen() -> impl hegel::PrintableGenerator<RangePred> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(4)) {
            0 => RangePred::Eq(tc.draw(gs::sampled_from(&PRUNE_BOUNDS))),
            1 => RangePred::Between(
                tc.draw(gs::sampled_from(&PRUNE_BOUNDS)),
                tc.draw(gs::sampled_from(&PRUNE_BOUNDS)),
            ),
            2 => RangePred::Lt(tc.draw(gs::sampled_from(&PRUNE_BOUNDS))),
            3 => RangePred::Gte(tc.draw(gs::sampled_from(&PRUNE_BOUNDS))),
            _ => RangePred::ValIsNull,
        }
    })
}

fn range_pred_gen() -> impl hegel::PrintableGenerator<RangePred> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(3)) {
            0 => tc.draw(range_atom_gen()),
            1 => RangePred::And(
                Box::new(tc.draw(range_atom_gen())),
                Box::new(tc.draw(range_atom_gen())),
            ),
            2 => RangePred::Or(
                Box::new(tc.draw(range_atom_gen())),
                Box::new(tc.draw(range_atom_gen())),
            ),
            _ => RangePred::Not(Box::new(tc.draw(range_atom_gen()))),
        }
    })
}

#[hegel::test(storage_settings())]
fn sql_cf_lsm_partition_pruning_soundness_and_explain(tc: TestCase) {
    let preds = tc.draw(gs::vecs(range_pred_gen()).min_size(1).max_size(6));
    let dir = tempfile::tempdir().unwrap();
    let db = SqlDatabase::open(
        dir.path(),
        SqlConfig::column_family_lsm_with(tight_lsm_config()),
    )
    .unwrap();
    db.execute(
        "CREATE TABLE rp (id BIGINT NOT NULL, note TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute("CREATE TABLE rp_neg PARTITION OF rp FOR VALUES FROM (-100) TO (0)")
        .unwrap();
    db.execute("CREATE TABLE rp_low PARTITION OF rp FOR VALUES FROM (0) TO (100)")
        .unwrap();
    db.execute("CREATE TABLE rp_high PARTITION OF rp FOR VALUES FROM (100) TO (200)")
        .unwrap();
    db.execute("CREATE TABLE rp_def PARTITION OF rp DEFAULT")
        .unwrap();

    let rows: Vec<(i64, Option<&str>)> = vec![
        (-200, Some("def-lo")),
        (-50, None),
        (0, Some("low0")),
        (50, Some("low50")),
        (100, None),
        (150, Some("hi150")),
        (250, Some("def-hi")),
    ];
    for &(id, note) in &rows {
        let lit = note.map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
        db.execute(&format!("INSERT INTO rp VALUES ({id}, {lit})"))
            .unwrap();
    }

    for pred in preds {
        let sql = format!("SELECT id FROM rp WHERE {} ORDER BY id ASC", pred.to_sql());
        let expected: Vec<Vec<SqlValue>> = rows
            .iter()
            .filter(|&&(id, note)| pred.eval_3vl(id, note) == Some(true))
            .map(|&(id, _)| vec![SqlValue::BigInt(id)])
            .collect();
        assert_eq!(
            db.execute(&sql).unwrap(),
            QueryResult::Rows {
                columns: vec!["id".into()],
                rows: expected,
            }
        );
    }

    assert!(matches!(
        db.execute("EXPLAIN SELECT id FROM rp WHERE id = 50").unwrap(),
        QueryResult::Explain(plan)
            if plan.scanned_partitions.len() == 1
                && plan.scanned_partitions[0].partition_name == "rp_low"
                && plan.pruned_partitions.len() == 3
    ));
    assert!(matches!(
        db.execute("EXPLAIN SELECT id FROM rp WHERE id BETWEEN 0 AND 150").unwrap(),
        QueryResult::Explain(plan)
            if plan.pruned_partitions.contains(&"rp_neg".to_string())
                && plan.pruned_partitions.contains(&"rp_def".to_string())
    ));
    let _ = db.verify_storage().unwrap();
}

#[test]
fn cf_lsm_sql_config_default_fails_closed_without_creating_files() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("cf-lsm-disabled");
    assert!(matches!(
        SqlDatabase::open(&target, SqlConfig::default()),
        Err(DBError::StorageError(_))
    ));
    assert!(!target.exists());
}

#[tokio::test]
async fn four_way_symmetric_root_isolation() {
    let cf_dir = tempfile::tempdir().unwrap();
    let btree_dir = tempfile::tempdir().unwrap();
    let kv2_dir = tempfile::tempdir().unwrap();
    let exp_dir = tempfile::tempdir().unwrap();

    drop(SqlDatabase::open(cf_dir.path(), SqlConfig::column_family_lsm()).unwrap());
    drop(SqlDatabase::open(btree_dir.path(), SqlConfig::paged_btree()).unwrap());
    drop(KV2::open_with_defaults(kv2_dir.path()).await.unwrap());
    drop(ExperimentalEngine::open(exp_dir.path()).await.unwrap());

    assert!(SqlDatabase::open(cf_dir.path(), SqlConfig::paged_btree()).is_err());
    assert!(KV2::open_with_defaults(cf_dir.path()).await.is_err());
    assert!(ExperimentalEngine::open(cf_dir.path()).await.is_err());
    assert!(classify_storage_root(cf_dir.path()).await.is_err());

    assert!(SqlDatabase::open(btree_dir.path(), SqlConfig::column_family_lsm()).is_err());
    assert!(SqlDatabase::open(kv2_dir.path(), SqlConfig::column_family_lsm()).is_err());
    assert!(SqlDatabase::open(exp_dir.path(), SqlConfig::column_family_lsm()).is_err());
}

#[test]
fn cf_lsm_drop_partition_and_cascade_remove_cf_directories() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqlDatabase::open(
        dir.path(),
        SqlConfig::column_family_lsm_with(tight_lsm_config()),
    )
    .unwrap();
    db.execute(
        "CREATE TABLE ev (id BIGINT NOT NULL, body TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
    )
    .unwrap();
    db.execute("CREATE TABLE ev_a PARTITION OF ev FOR VALUES FROM (0) TO (100)")
        .unwrap();
    db.execute("CREATE TABLE ev_b PARTITION OF ev FOR VALUES FROM (100) TO (200)")
        .unwrap();
    db.execute(&format!(
        "INSERT INTO ev VALUES (1, '{}'), (150, '{}')",
        "a".repeat(200),
        "b".repeat(200)
    ))
    .unwrap();
    assert_eq!(db.list_partition_files().unwrap().len(), 2);
    assert!(db.execute("DROP TABLE ev").is_err());

    db.execute("DROP TABLE ev_a").unwrap();
    assert_eq!(db.list_partition_files().unwrap().len(), 1);
    db.execute("DROP TABLE ev CASCADE").unwrap();
    assert!(db.list_partition_files().unwrap().is_empty());

    let sstable_entries: Vec<_> = fs::read_dir(dir.path().join("sstable"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        sstable_entries
            .iter()
            .all(|e| e.file_name().to_string_lossy() == format!("cf-{CATALOG_CF_ID:020}"))
    );
    let _ = db.verify_storage().unwrap();
}

#[test]
fn cf_lsm_cold_cf_wal_reclamation_bounds_segments() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = CfLsmConfig {
        memtable_size_threshold: 4096,
        wal_segment_size: 200,
        max_retained_wal_segments: 2,
        ..tight_lsm_config()
    };
    let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
    let mut init = store.begin_txn();
    init.create_cf(1);
    init.create_cf(2);
    init.put(1, b"cold".to_vec(), b"stay".to_vec());
    store.commit(init).unwrap();

    for i in 0..8u8 {
        let mut txn = store.begin_txn();
        txn.put(2, vec![i], fill_pattern(180, i));
        store.commit(txn).unwrap();
    }

    assert!(store.wal_segment_count().unwrap() <= 2);
    let _ = store.verify_all().unwrap();
    drop(store);

    let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
    assert_eq!(reopened.get(None, 1, b"cold").unwrap(), Some(b"stay".to_vec()));
    assert!(reopened.wal_segment_count().unwrap() <= 2);
    let _ = reopened.verify_all().unwrap();
}

#[test]
fn cf_lsm_new_feature_flags_default_fail_closed() {
    let default_cfg = CfLsmConfig::default();
    assert!(!default_cfg.background_maintenance.enabled);
    assert!(!default_cfg.wal_preallocate.enabled);
    assert_eq!(default_cfg.memtable_size_threshold, 16 * 1024 * 1024);
    assert_eq!(default_cfg.wal_segment_size, 16 * 1024 * 1024);

    let invalid_cfg = CfLsmConfig {
        background_maintenance: BackgroundMaintenanceConfig {
            enabled: true,
            max_frozen_memtables: 0,
            ..BackgroundMaintenanceConfig::default()
        },
        ..CfLsmConfig::default()
    };
    assert!(matches!(invalid_cfg.validate(), Err(DBError::StorageError(_))));

    let dir = tempfile::tempdir().unwrap();
    let store = CfLsmStore::open(dir.path(), default_cfg).unwrap();
    assert!(!store.background_maintenance_metrics().worker_active);
    assert_eq!(store.background_maintenance_metrics().flushes, 0);
}

#[hegel::test(storage_settings())]
fn cf_lsm_preallocated_wal_recovery_and_corruption_invariants(tc: TestCase) {
    let extra_writes = tc.draw(gs::integers::<usize>().min_value(1).max_value(5));
    let seed = tc.draw(gs::integers::<u8>());
    let oversized = tc.draw(gs::booleans());

    let dir = tempfile::tempdir().unwrap();
    let prealloc_cfg = CfLsmConfig {
        memtable_size_threshold: 4096,
        wal_segment_size: 512,
        max_retained_wal_segments: 4,
        wal_preallocate: WalPreallocateConfig::enabled(),
        ..tight_lsm_config()
    };
    let non_prealloc_cfg = CfLsmConfig {
        wal_preallocate: WalPreallocateConfig::default(),
        ..prealloc_cfg.clone()
    };

    let mut expected = BTreeMap::new();
    let active_wal_path;
    {
        let mut store = CfLsmStore::open(dir.path(), prealloc_cfg.clone()).unwrap();
        let mut init = store.begin_txn();
        init.create_cf(1);
        init.create_cf(2);
        init.put(1, b"seed".to_vec(), fill_pattern(24, seed));
        store.commit(init).unwrap();
        expected.insert((1u64, b"seed".to_vec()), fill_pattern(24, seed));

        assert_eq!(fs::metadata(store.active_wal_path()).unwrap().len(), 512);

        for i in 0..extra_writes {
            let len = if oversized && i == 0 { 620 } else { 32 };
            let val = fill_pattern(len, seed.wrapping_add(i as u8));
            let key = format!("k{i}").into_bytes();
            let cf_id = if i % 2 == 0 { 1 } else { 2 };
            let mut txn = store.begin_txn();
            txn.put(cf_id, key.clone(), val.clone());
            store.commit(txn).unwrap();
            expected.insert((cf_id, key), val);
        }
        active_wal_path = store.active_wal_path();
        drop(store);
    }

    {
        let mut reopened = CfLsmStore::open(dir.path(), prealloc_cfg.clone()).unwrap();
        for ((cf_id, key), val) in &expected {
            assert_eq!(reopened.get(None, *cf_id, key).unwrap(), Some(val.clone()));
        }
        let mut txn = reopened.begin_txn();
        txn.put(1, b"after-reopen".to_vec(), b"ok".to_vec());
        reopened.commit(txn).unwrap();
        expected.insert((1, b"after-reopen".to_vec()), b"ok".to_vec());
        let _ = reopened.verify_all().unwrap();
        drop(reopened);
    }

    {
        let mut switched = CfLsmStore::open(dir.path(), non_prealloc_cfg.clone()).unwrap();
        let mut txn = switched.begin_txn();
        txn.put(2, b"switched".to_vec(), b"plain".to_vec());
        switched.commit(txn).unwrap();
        expected.insert((2, b"switched".to_vec()), b"plain".to_vec());
        let _ = switched.verify_all().unwrap();
        drop(switched);
    }

    let wal_path_for_tail = {
        let mut store = CfLsmStore::open(dir.path(), prealloc_cfg.clone()).unwrap();
        let mut txn = store.begin_txn();
        txn.put(1, b"tail-base".to_vec(), b"ok".to_vec());
        store.commit(txn).unwrap();
        expected.insert((1, b"tail-base".to_vec()), b"ok".to_vec());
        if !store.active_wal_path().exists() {
            let mut txn2 = store.begin_txn();
            txn2.put(1, b"tail-base-2".to_vec(), b"ok".to_vec());
            store.commit(txn2).unwrap();
            expected.insert((1, b"tail-base-2".to_vec()), b"ok".to_vec());
        }
        let p = store.active_wal_path();
        drop(store);
        p
    };
    let clean_bytes = fs::read(&wal_path_for_tail).unwrap();
    let uncommitted = wal::encode_transaction(
        777,
        &[WalOp::Put {
            cf_id: 1,
            seq: 9999,
            key: b"ghost".to_vec(),
            value: b"nope".to_vec(),
        }],
    )
    .unwrap();
    let partial_end = uncommitted.len() - 12;
    let mut padded = clean_bytes.clone();
    padded.extend_from_slice(&uncommitted[..partial_end]);
    padded.resize(padded.len() + 256, 0);
    fs::write(&wal_path_for_tail, &padded).unwrap();

    {
        let mut recovered = CfLsmStore::open(dir.path(), prealloc_cfg.clone()).unwrap();
        assert_eq!(recovered.get(None, 1, b"ghost").unwrap(), None);
        let mut txn = recovered.begin_txn();
        txn.put(1, b"post-uncommitted".to_vec(), b"yes".to_vec());
        recovered.commit(txn).unwrap();
        expected.insert((1, b"post-uncommitted".to_vec()), b"yes".to_vec());
        let _ = recovered.verify_all().unwrap();
        drop(recovered);
    }

    let final_reopen = CfLsmStore::open(dir.path(), prealloc_cfg.clone()).unwrap();
    for ((cf_id, key), val) in &expected {
        assert_eq!(final_reopen.get(None, *cf_id, key).unwrap(), Some(val.clone()));
    }
    drop(final_reopen);

    let corrupt_dir = tempfile::tempdir().unwrap();
    let corrupt_wal_path;
    {
        let mut store = CfLsmStore::open(corrupt_dir.path(), prealloc_cfg.clone()).unwrap();
        let mut t1 = store.begin_txn();
        t1.create_cf(1);
        t1.put(1, b"a".to_vec(), b"1".to_vec());
        store.commit(t1).unwrap();
        let mut t2 = store.begin_txn();
        t2.put(1, b"b".to_vec(), b"2".to_vec());
        store.commit(t2).unwrap();
        corrupt_wal_path = store.active_wal_path();
        drop(store);
    }
    let mut corrupted = fs::read(&corrupt_wal_path).unwrap();
    corrupted[0] ^= 0xff;
    let corrupt_len = corrupted.len() as u64;
    fs::write(&corrupt_wal_path, &corrupted).unwrap();
    assert!(matches!(
        CfLsmStore::open(corrupt_dir.path(), prealloc_cfg),
        Err(DBError::Corrupted(_))
    ));
    assert_eq!(fs::metadata(&corrupt_wal_path).unwrap().len(), corrupt_len);
    assert_eq!(fs::read(&corrupt_wal_path).unwrap(), corrupted);
    assert!(active_wal_path.as_os_str().len() > 0);
}

#[hegel::test(storage_settings())]
fn cf_lsm_background_maintenance_matches_model_with_concurrent_reads_and_drops(tc: TestCase) {
    let op_count = tc.draw(gs::integers::<usize>().min_value(2).max_value(16));
    let mut ops = Vec::with_capacity(op_count);
    let mut temp_cf = 200u64;
    for _ in 0..op_count {
        let op = tc.draw(cf_op_gen(temp_cf));
        if matches!(op, CfOp::CreateAndDropTemp { .. }) {
            temp_cf += 1;
        }
        ops.push(op);
    }

    let dir = tempfile::tempdir().unwrap();
    let cfg = CfLsmConfig {
        background_maintenance: BackgroundMaintenanceConfig::enabled(),
        wal_preallocate: WalPreallocateConfig::enabled(),
        ..tight_lsm_config()
    };
    let mut store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
    assert!(store.background_maintenance_metrics().worker_active);

    let mut init = store.begin_txn();
    init.create_cf(1);
    init.create_cf(2);
    init.put(1, b"seed".to_vec(), vec![1u8; 128]);
    store.commit(init).unwrap();
    store.wait_for_background_maintenance().unwrap();

    let mut models: BTreeMap<CfId, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
    models.insert(1, BTreeMap::from([(b"seed".to_vec(), vec![1u8; 128])]));
    models.insert(2, BTreeMap::new());
    let mut seen: BTreeMap<CfId, BTreeSet<Vec<u8>>> = BTreeMap::new();
    seen.insert(1, BTreeSet::from([b"seed".to_vec()]));

    let mut total_flushes = 0u64;
    for op in ops {
        match op {
            CfOp::Put { cf_id, key, value } => {
                let mut txn = store.begin_txn();
                txn.put(cf_id, key.clone(), value.clone());
                store.commit(txn).unwrap();
                seen.entry(cf_id).or_default().insert(key.clone());
                models.entry(cf_id).or_default().insert(key.clone(), value.clone());
                assert_eq!(store.get(None, cf_id, &key).unwrap(), Some(value));
            }
            CfOp::Delete { cf_id, key } => {
                let mut txn = store.begin_txn();
                txn.delete(cf_id, key.clone());
                store.commit(txn).unwrap();
                seen.entry(cf_id).or_default().insert(key.clone());
                models.entry(cf_id).or_default().remove(&key);
                assert_eq!(store.get(None, cf_id, &key).unwrap(), None);
            }
            CfOp::MultiPut {
                key1,
                val1,
                key2,
                val2,
            } => {
                let mut txn = store.begin_txn();
                txn.put(1, key1.clone(), val1.clone());
                txn.put(2, key2.clone(), val2.clone());
                store.commit(txn).unwrap();
                seen.entry(1).or_default().insert(key1.clone());
                seen.entry(2).or_default().insert(key2.clone());
                models.entry(1).or_default().insert(key1.clone(), val1.clone());
                models.entry(2).or_default().insert(key2.clone(), val2.clone());
                assert_eq!(store.get(None, 1, &key1).unwrap(), Some(val1));
                assert_eq!(store.get(None, 2, &key2).unwrap(), Some(val2));
            }
            CfOp::CreateAndDropTemp { temp_cf, key } => {
                let mut t1 = store.begin_txn();
                t1.create_cf(temp_cf);
                t1.put(temp_cf, key, vec![5u8; 160]);
                store.commit(t1).unwrap();
                let mut t2 = store.begin_txn();
                t2.drop_cf(temp_cf);
                store.commit(t2).unwrap();
                assert!(!store.list_cf_ids().contains(&temp_cf));
            }
            CfOp::Reopen => {
                total_flushes += store.background_maintenance_metrics().flushes;
                drop(store);
                store = CfLsmStore::open(dir.path(), cfg.clone()).unwrap();
                assert!(store.background_maintenance_metrics().worker_active);
            }
        }
    }

    verify_cf_models(&store, &models, &seen);
    total_flushes += store.background_maintenance_metrics().flushes;
    assert!(total_flushes > 0);
    drop(store);

    let reopened = CfLsmStore::open(dir.path(), cfg).unwrap();
    verify_cf_models(&reopened, &models, &seen);
}
