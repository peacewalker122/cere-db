use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::ops::Bound;
use std::path::Path;

use ceredb::error::DBError;
use ceredb::storage::btree::{
    CATALOG_FILE_ID, FileId, PAGE_SIZE, PagedBTree, PagerStore, SQL_ROOT_MARKER, wal,
};
use ceredb::storage::experimental::classify_storage_root;
use ceredb::{ExperimentalEngine, KV2, QueryResult, SqlConfig, SqlDatabase, SqlValue};
use hegel::generators as gs;
use hegel::{HealthCheck, PrintableGenerator, Settings, TestCase};

const INTERESTING_BTREE_KEYS: [&[u8]; 8] = [
    b"",
    &[0x00],
    &[0x00, 0x01],
    &[0x80],
    &[0xff],
    &[0xff, 0xfe],
    b"a",
    b"b",
];

const RANGE_KEYS: [i64; 10] = [-150, -101, -100, -1, 0, 99, 100, 199, 200, 250];
const LIST_KEYS: [&str; 6] = ["alpha", "beta", "gamma", "delta", "epsilon", "omega"];
const NOTE_VALUES: [&str; 5] = ["a", "b", "c", "hello", "z"];
const RANGE_PARTITIONS: [&str; 4] = ["range_neg", "range_zero", "range_pos", "range_def"];
const LIST_PARTITIONS: [&str; 3] = ["list_a", "list_b", "list_def"];

fn storage_settings() -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(25),
    }
}

fn fill_pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i as u8).wrapping_mul(31)))
        .collect()
}

fn draw_btree_key(tc: &TestCase) -> Vec<u8> {
    if tc.draw(gs::booleans()) {
        tc.draw(gs::sampled_from(&INTERESTING_BTREE_KEYS)).to_vec()
    } else {
        tc.draw(gs::binary().max_size(12))
    }
}

fn draw_btree_value(tc: &TestCase) -> Vec<u8> {
    let seed = tc.draw(gs::integers::<u8>());
    match tc.draw(gs::integers::<u8>().max_value(5)) {
        0 => Vec::new(),
        1 => tc.draw(gs::binary().min_size(1).max_size(64)),
        2 => fill_pattern(tc.draw(gs::integers::<usize>().min_value(820).max_value(920)), seed),
        3 => fill_pattern(tc.draw(gs::integers::<usize>().min_value(4100).max_value(4500)), seed),
        4 => fill_pattern(tc.draw(gs::integers::<usize>().min_value(9200).max_value(10_500)), seed),
        _ => fill_pattern(tc.draw(gs::integers::<usize>().min_value(65).max_value(300)), seed),
    }
}

#[derive(Debug, Clone)]
enum BTreeOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Reopen,
}

#[derive(Debug, Clone)]
struct ByteRange {
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
}

impl ByteRange {
    fn as_slice_bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        (
            self.start.as_ref().map(Vec::as_slice),
            self.end.as_ref().map(Vec::as_slice),
        )
    }

    fn as_owned_bounds(&self) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        (self.start.clone(), self.end.clone())
    }
}

fn btree_op_gen() -> impl PrintableGenerator<BTreeOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(5)) {
            0..=2 => BTreeOp::Put {
                key: draw_btree_key(tc),
                value: draw_btree_value(tc),
            },
            3..=4 => BTreeOp::Delete {
                key: draw_btree_key(tc),
            },
            _ => BTreeOp::Reopen,
        }
    })
}

fn byte_range_gen() -> impl PrintableGenerator<ByteRange> {
    hegel::compose!(|tc| {
        let first = draw_btree_key(tc);
        let second = draw_btree_key(tc);
        let (low, high) = if first <= second {
            (first, second)
        } else {
            (second, first)
        };
        if low < high {
            let start = match tc.draw(gs::integers::<u8>().max_value(2)) {
                0 => Bound::Unbounded,
                1 => Bound::Included(low),
                _ => Bound::Excluded(low),
            };
            let end = match tc.draw(gs::integers::<u8>().max_value(2)) {
                0 => Bound::Unbounded,
                1 => Bound::Included(high),
                _ => Bound::Excluded(high),
            };
            ByteRange { start, end }
        } else {
            match tc.draw(gs::integers::<u8>().max_value(3)) {
                0 => ByteRange {
                    start: Bound::Unbounded,
                    end: Bound::Unbounded,
                },
                1 => ByteRange {
                    start: Bound::Included(low),
                    end: Bound::Unbounded,
                },
                2 => ByteRange {
                    start: Bound::Unbounded,
                    end: Bound::Included(high),
                },
                _ => ByteRange {
                    start: Bound::Included(low),
                    end: Bound::Included(high),
                },
            }
        }
    })
}

fn verify_btree_against_model(
    store: &PagerStore,
    file_id: FileId,
    model: &BTreeMap<Vec<u8>, Vec<u8>>,
    seen_keys: &BTreeSet<Vec<u8>>,
    ranges: &[ByteRange],
) {
    for key in seen_keys {
        let actual = PagedBTree::get(store, None, file_id, key).unwrap();
        assert_eq!(actual.as_deref(), model.get(key).map(Vec::as_slice));
    }
    let expected_all: Vec<(Vec<u8>, Vec<u8>)> =
        model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(
        PagedBTree::scan_range(store, None, file_id, Bound::Unbounded, Bound::Unbounded).unwrap(),
        expected_all
    );
    for range in ranges {
        let (start, end) = range.as_slice_bounds();
        let expected_range: Vec<(Vec<u8>, Vec<u8>)> = model
            .range(range.as_owned_bounds())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(
            PagedBTree::scan_range(store, None, file_id, start, end).unwrap(),
            expected_range
        );
    }
    PagedBTree::verify(store, file_id).unwrap();
}

#[hegel::test(storage_settings())]
fn btree_overflow_freelist_matches_model_and_invariants(tc: TestCase) {
    let ops = tc.draw(gs::vecs(btree_op_gen()).min_size(1).max_size(18));
    let ranges = tc.draw(gs::vecs(byte_range_gen()).min_size(1).max_size(4));
    let dir = tempfile::tempdir().unwrap();
    let file_id: FileId = 1;

    let mut store = PagerStore::open(dir.path()).unwrap();
    let mut init_txn = store.begin_txn();
    init_txn.create_file(file_id);
    PagedBTree::init_file(&mut init_txn, file_id, 1).unwrap();
    store.commit(init_txn).unwrap();

    let mut model = BTreeMap::new();
    let mut seen_keys = BTreeSet::new();

    for op in ops {
        match op {
            BTreeOp::Put { key, value } => {
                let mut txn = store.begin_txn();
                let prev = PagedBTree::put(&store, &mut txn, file_id, &key, &value).unwrap();
                store.commit(txn).unwrap();
                let expected_prev = model.insert(key.clone(), value);
                assert_eq!(prev, expected_prev);
                seen_keys.insert(key);
            }
            BTreeOp::Delete { key } => {
                let mut txn = store.begin_txn();
                let prev = PagedBTree::delete(&store, &mut txn, file_id, &key).unwrap();
                store.commit(txn).unwrap();
                let expected_prev = model.remove(&key);
                assert_eq!(prev, expected_prev);
                seen_keys.insert(key);
            }
            BTreeOp::Reopen => {
                drop(store);
                store = PagerStore::open(dir.path()).unwrap();
            }
        }
    }

    verify_btree_against_model(&store, file_id, &model, &seen_keys, &ranges);
    drop(store);

    let reopened = PagerStore::open(dir.path()).unwrap();
    verify_btree_against_model(&reopened, file_id, &model, &seen_keys, &ranges);
}

fn copy_store_data(src: &Path, dst: &Path) {
    fs::create_dir_all(dst.join("wal")).unwrap();
    fs::create_dir_all(dst.join("partitions")).unwrap();
    fs::copy(src.join(SQL_ROOT_MARKER), dst.join(SQL_ROOT_MARKER)).unwrap();
    fs::copy(src.join("catalog.db"), dst.join("catalog.db")).unwrap();
    for entry in fs::read_dir(src.join("partitions")).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dst.join("partitions").join(entry.file_name())).unwrap();
    }
}

fn snapshot_store(store: &PagerStore, file_ids: &[FileId]) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    file_ids
        .iter()
        .map(|&fid| {
            let entries =
                PagedBTree::scan_range(store, None, fid, Bound::Unbounded, Bound::Unbounded)
                    .unwrap();
            PagedBTree::verify(store, fid).unwrap();
            entries
        })
        .collect()
}

fn diff_page_images(
    pre_dir: &Path,
    post_dir: &Path,
    store_ref: &PagerStore,
    file_ids: &[FileId],
) -> Vec<(FileId, u64, [u8; PAGE_SIZE])> {
    let mut images = Vec::new();
    for &fid in file_ids {
        let rel = store_ref
            .partition_path(fid)
            .strip_prefix(store_ref.root())
            .unwrap()
            .to_path_buf();
        let pre_bytes = fs::read(pre_dir.join(&rel)).unwrap();
        let post_bytes = fs::read(post_dir.join(&rel)).unwrap();
        assert_eq!(post_bytes.len() % PAGE_SIZE, 0);
        let page_count = post_bytes.len() / PAGE_SIZE;
        for page_id in 0..page_count {
            let start = page_id * PAGE_SIZE;
            let end = start + PAGE_SIZE;
            let post_page = &post_bytes[start..end];
            let unchanged = end <= pre_bytes.len() && &pre_bytes[start..end] == post_page;
            if !unchanged {
                let page: [u8; PAGE_SIZE] = post_page.try_into().unwrap();
                images.push((fid, page_id as u64, page));
            }
        }
    }
    images
}

#[hegel::test(storage_settings())]
fn fpi_wal_crash_recovery_is_atomic_across_partitions(tc: TestCase) {
    let use_overflow = tc.draw(gs::booleans());
    let seed = tc.draw(gs::integers::<u8>());
    let value_len = if use_overflow {
        tc.draw(gs::integers::<usize>().min_value(4200).max_value(9500))
    } else {
        tc.draw(gs::integers::<usize>().min_value(1).max_value(200))
    };
    let new_value = fill_pattern(value_len, seed);
    let updated_meta = fill_pattern(tc.draw(gs::integers::<usize>().min_value(1).max_value(40)), seed.wrapping_add(3));
    let truncate_fault = tc.draw(gs::booleans());

    let file_ids = [CATALOG_FILE_ID, 1, 2];
    let dir_pre = tempfile::tempdir().unwrap();
    let dir_post = tempfile::tempdir().unwrap();

    let wal_path;
    let pre_snapshot;
    let post_snapshot;
    let wal_bytes;

    {
        let mut store = PagerStore::open(dir_pre.path()).unwrap();
        wal_path = store.wal_path();
        let mut init_txn = store.begin_txn();
        init_txn.create_file(1);
        PagedBTree::init_file(&mut init_txn, 1, 1).unwrap();
        init_txn.create_file(2);
        PagedBTree::init_file(&mut init_txn, 2, 1).unwrap();
        PagedBTree::put(&store, &mut init_txn, CATALOG_FILE_ID, b"meta", b"v1").unwrap();
        PagedBTree::put(&store, &mut init_txn, 1, b"del", &fill_pattern(64, seed.wrapping_add(1)))
            .unwrap();
        PagedBTree::put(&store, &mut init_txn, 1, b"keep1", b"one").unwrap();
        PagedBTree::put(&store, &mut init_txn, 2, b"keep2", b"two").unwrap();
        store.commit(init_txn).unwrap();
        pre_snapshot = snapshot_store(&store, &file_ids);
        drop(store);

        copy_store_data(dir_pre.path(), dir_post.path());

        let mut store_post = PagerStore::open(dir_post.path()).unwrap();
        let mut txn = store_post.begin_txn();
        PagedBTree::put(&store_post, &mut txn, CATALOG_FILE_ID, b"meta", &updated_meta).unwrap();
        PagedBTree::put(&store_post, &mut txn, CATALOG_FILE_ID, b"added0", b"ok").unwrap();
        let removed = PagedBTree::delete(&store_post, &mut txn, 1, b"del").unwrap();
        assert!(removed.is_some());
        PagedBTree::put(&store_post, &mut txn, 2, b"new2", &new_value).unwrap();
        store_post.commit(txn).unwrap();

        post_snapshot = snapshot_store(&store_post, &file_ids);
        assert_ne!(pre_snapshot, post_snapshot);
        let page_images = diff_page_images(dir_pre.path(), dir_post.path(), &store_post, &file_ids);
        assert!(page_images.len() >= 3);
        wal_bytes = wal::encode_transaction(10, &[], &page_images).unwrap();
    }

    let faulted = if truncate_fault {
        let cut = tc.draw(gs::integers::<usize>().max_value(wal_bytes.len()));
        wal_bytes[..cut].to_vec()
    } else {
        let pos = tc.draw(gs::integers::<usize>().max_value(wal_bytes.len() - 1));
        let mask = tc.draw(gs::integers::<u8>().min_value(1).max_value(u8::MAX));
        let mut corrupted = wal_bytes.clone();
        corrupted[pos] ^= mask;
        corrupted
    };

    let faulted_len = faulted.len() as u64;
    fs::write(&wal_path, faulted).unwrap();

    if truncate_fault {
        let reopened = PagerStore::open(dir_pre.path()).unwrap();
        let recovered = snapshot_store(&reopened, &file_ids);
        assert!(
            recovered == pre_snapshot || recovered == post_snapshot,
            "recovered state was neither exact pre-txn nor exact post-txn snapshot"
        );
    } else {
        match PagerStore::open(dir_pre.path()) {
            Ok(reopened) => {
                let recovered = snapshot_store(&reopened, &file_ids);
                assert_eq!(recovered, pre_snapshot);
            }
            Err(ceredb::error::DBError::Corrupted(_)) => {
                assert_eq!(fs::metadata(&wal_path).unwrap().len(), faulted_len);
                fs::remove_file(&wal_path).unwrap();
                let reopened = PagerStore::open(dir_pre.path()).unwrap();
                let recovered = snapshot_store(&reopened, &file_ids);
                assert_eq!(recovered, pre_snapshot);
            }
            Err(other) => panic!("unexpected WAL recovery error: {other}"),
        }
    }
}

#[derive(Debug, Clone)]
enum RangeOrListTable {
    Range,
    List,
    Plain,
}

#[derive(Debug, Clone)]
enum SqlModelOp {
    Insert {
        table: RangeOrListTable,
        key_idx: usize,
        id: i32,
        val: Option<i32>,
        note: Option<String>,
        large_note: bool,
    },
    Update {
        table: RangeOrListTable,
        target_id: i32,
        new_key_idx: usize,
        new_val: Option<i32>,
        new_note: Option<String>,
    },
    Delete {
        table: RangeOrListTable,
        target_id: i32,
    },
    CreateDynamicMm,
    DropDynamicMm,
    Reopen,
}

fn draw_table_kind(tc: &TestCase) -> RangeOrListTable {
    match tc.draw(gs::integers::<u8>().max_value(2)) {
        0 => RangeOrListTable::Range,
        1 => RangeOrListTable::List,
        _ => RangeOrListTable::Plain,
    }
}

fn draw_opt_i32(tc: &TestCase) -> Option<i32> {
    if tc.draw(gs::booleans()) {
        Some(tc.draw(gs::integers::<i32>().min_value(-20).max_value(20)))
    } else {
        None
    }
}

fn draw_opt_note(tc: &TestCase) -> Option<String> {
    if tc.draw(gs::booleans()) {
        Some(tc.draw(gs::sampled_from(&NOTE_VALUES)).to_string())
    } else {
        None
    }
}

fn sql_model_op_gen() -> impl PrintableGenerator<SqlModelOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(9)) {
            0..=3 => SqlModelOp::Insert {
                table: draw_table_kind(tc),
                key_idx: tc.draw(gs::integers::<usize>().max_value(9)),
                id: tc.draw(gs::integers::<i32>().min_value(0).max_value(6)),
                val: draw_opt_i32(tc),
                note: draw_opt_note(tc),
                large_note: tc.draw(gs::integers::<u8>().max_value(9)) == 0,
            },
            4..=5 => SqlModelOp::Update {
                table: draw_table_kind(tc),
                target_id: tc.draw(gs::integers::<i32>().min_value(0).max_value(6)),
                new_key_idx: tc.draw(gs::integers::<usize>().max_value(9)),
                new_val: draw_opt_i32(tc),
                new_note: draw_opt_note(tc),
            },
            6 => SqlModelOp::Delete {
                table: draw_table_kind(tc),
                target_id: tc.draw(gs::integers::<i32>().min_value(0).max_value(6)),
            },
            7 => SqlModelOp::CreateDynamicMm,
            8 => SqlModelOp::DropDynamicMm,
            _ => SqlModelOp::Reopen,
        }
    })
}

#[derive(Debug, Clone, PartialEq)]
struct ModelRow {
    key: SqlValue,
    id: i32,
    val: SqlValue,
    note: SqlValue,
}

impl ModelRow {
    fn to_vec(&self) -> Vec<SqlValue> {
        vec![self.key.clone(), SqlValue::Int(self.id), self.val.clone(), self.note.clone()]
    }

    fn pk_tuple(&self) -> (&SqlValue, i32) {
        (&self.key, self.id)
    }
}

fn fmt_sql_value(value: &SqlValue) -> String {
    match value {
        SqlValue::Null => "NULL".to_string(),
        SqlValue::Int(v) => v.to_string(),
        SqlValue::BigInt(v) => v.to_string(),
        SqlValue::Text(s) => format!("'{}'", s.replace('\'', "''")),
        SqlValue::Boolean(b) => b.to_string(),
        other => panic!("unexpected sql value in test: {other:?}"),
    }
}

fn cmp_sql_non_null(a: &SqlValue, b: &SqlValue) -> Ordering {
    match (a, b) {
        (SqlValue::Int(x), SqlValue::Int(y)) => x.cmp(y),
        (SqlValue::BigInt(x), SqlValue::BigInt(y)) => x.cmp(y),
        (SqlValue::Text(x), SqlValue::Text(y)) => x.cmp(y),
        (SqlValue::Boolean(x), SqlValue::Boolean(y)) => x.cmp(y),
        _ => panic!("mismatched types in comparison: {a:?} vs {b:?}"),
    }
}

fn cmp_order(a: &SqlValue, b: &SqlValue, asc: bool, nulls_first: bool) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = cmp_sql_non_null(a, b);
            if asc { ord } else { ord.reverse() }
        }
    }
}

fn row_key_eq(a: &SqlValue, b: &SqlValue) -> bool {
    !a.is_null() && !b.is_null() && cmp_sql_non_null(a, b) == Ordering::Equal
}

fn verify_table_file_invariants(db: &SqlDatabase) {
    let stats = db.verify_all_trees().unwrap();
    let live = db.live_file_ids().unwrap();
    assert!(live.contains(&CATALOG_FILE_ID));
    let stat_ids: BTreeSet<FileId> = stats.keys().copied().collect();
    assert_eq!(stat_ids, live);
    let expected_partitions: Vec<FileId> = live
        .into_iter()
        .filter(|&id| id != CATALOG_FILE_ID)
        .collect();
    assert_eq!(db.list_partition_files().unwrap(), expected_partitions);
}

fn verify_sql_table_query(
    db: &SqlDatabase,
    table_name: &str,
    key_col: &str,
    rows: &[ModelRow],
    asc: bool,
    nulls_first: bool,
    limit: usize,
    offset: usize,
) {
    let dir_kw = if asc { "ASC" } else { "DESC" };
    let nulls_kw = if nulls_first { "NULLS FIRST" } else { "NULLS LAST" };
    let sql = format!(
        "SELECT {key_col}, id, val, note FROM {table_name} ORDER BY val {dir_kw} {nulls_kw}, id ASC LIMIT {limit} OFFSET {offset}"
    );
    let mut expected = rows.to_vec();
    expected.sort_by(|a, b| {
        cmp_order(&a.val, &b.val, asc, nulls_first)
            .then_with(|| a.id.cmp(&b.id))
            .then_with(|| cmp_sql_non_null(&a.key, &b.key))
    });
    let expected_rows: Vec<Vec<SqlValue>> = expected
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|row| row.to_vec())
        .collect();
    assert_eq!(
        db.execute(&sql).unwrap(),
        QueryResult::Rows {
            columns: vec![
                key_col.to_string(),
                "id".to_string(),
                "val".to_string(),
                "note".to_string(),
            ],
            rows: expected_rows,
        }
    );
}

fn setup_model_tables(db: &SqlDatabase) {
    db.execute(
        "CREATE TABLE range_t (k BIGINT NOT NULL, id INT NOT NULL, val INT, note TEXT, PRIMARY KEY (k, id)) PARTITION BY RANGE (k)",
    )
    .unwrap();
    db.execute("CREATE TABLE range_t_neg PARTITION OF range_t FOR VALUES FROM (-50) TO (0)")
        .unwrap();
    db.execute("CREATE TABLE range_t_pos PARTITION OF range_t FOR VALUES FROM (0) TO (50)")
        .unwrap();
    db.execute("CREATE TABLE range_t_def PARTITION OF range_t DEFAULT")
        .unwrap();

    db.execute(
        "CREATE TABLE list_t (region TEXT NOT NULL, id INT NOT NULL, val INT, note TEXT, PRIMARY KEY (region, id)) PARTITION BY LIST (region)",
    )
    .unwrap();
    db.execute("CREATE TABLE list_t_a PARTITION OF list_t FOR VALUES IN ('alpha', 'beta')")
        .unwrap();
    db.execute("CREATE TABLE list_t_b PARTITION OF list_t FOR VALUES IN ('gamma')")
        .unwrap();
    db.execute("CREATE TABLE list_t_def PARTITION OF list_t DEFAULT")
        .unwrap();

    db.execute(
        "CREATE TABLE plain_t (k BIGINT NOT NULL, id INT NOT NULL, val INT, note TEXT, PRIMARY KEY (k, id))",
    )
    .unwrap();
}

#[hegel::test(storage_settings())]
fn sql_partitioned_tables_match_reference_model(tc: TestCase) {
    let ops = tc.draw(gs::vecs(sql_model_op_gen()).min_size(1).max_size(20));
    let asc = tc.draw(gs::booleans());
    let nulls_first = tc.draw(gs::booleans());
    let limit = tc.draw(gs::integers::<usize>().min_value(1).max_value(12));
    let offset = tc.draw(gs::integers::<usize>().max_value(4));

    let dir = tempfile::tempdir().unwrap();
    let mut db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
    setup_model_tables(&db);

    let mut tables: BTreeMap<&'static str, Vec<ModelRow>> = BTreeMap::new();
    tables.insert("range_t", Vec::new());
    tables.insert("list_t", Vec::new());
    tables.insert("plain_t", Vec::new());
    let mut dynamic_mm_exists = false;

    for op in ops {
        match op {
            SqlModelOp::Insert {
                table,
                key_idx,
                id,
                val,
                note,
                large_note,
            } => {
                let (name, key) = match table {
                    RangeOrListTable::Range => ("range_t", SqlValue::BigInt(RANGE_KEYS[key_idx])),
                    RangeOrListTable::List => (
                        "list_t",
                        SqlValue::Text(LIST_KEYS[key_idx % LIST_KEYS.len()].to_string()),
                    ),
                    RangeOrListTable::Plain => ("plain_t", SqlValue::BigInt(RANGE_KEYS[key_idx])),
                };
                let val_sql = val.map_or(SqlValue::Null, SqlValue::Int);
                let note_sql = if large_note {
                    SqlValue::Text("m".repeat(4200))
                } else {
                    note.map_or(SqlValue::Null, SqlValue::Text)
                };
                let sql = format!(
                    "INSERT INTO {name} VALUES ({}, {id}, {}, {})",
                    fmt_sql_value(&key),
                    fmt_sql_value(&val_sql),
                    fmt_sql_value(&note_sql),
                );
                let rows = tables.get_mut(name).unwrap();
                let duplicate = rows
                    .iter()
                    .any(|row| row.id == id && row_key_eq(&row.key, &key));
                if duplicate {
                    assert!(db.execute(&sql).is_err());
                } else {
                    assert_eq!(db.execute(&sql).unwrap(), QueryResult::AffectedRows(1));
                    rows.push(ModelRow {
                        key,
                        id,
                        val: val_sql,
                        note: note_sql,
                    });
                }
            }
            SqlModelOp::Update {
                table,
                target_id,
                new_key_idx,
                new_val,
                new_note,
            } => {
                let (name, key_col, new_key) = match table {
                    RangeOrListTable::Range => {
                        ("range_t", "k", SqlValue::BigInt(RANGE_KEYS[new_key_idx]))
                    }
                    RangeOrListTable::List => (
                        "list_t",
                        "region",
                        SqlValue::Text(LIST_KEYS[new_key_idx % LIST_KEYS.len()].to_string()),
                    ),
                    RangeOrListTable::Plain => {
                        ("plain_t", "k", SqlValue::BigInt(RANGE_KEYS[new_key_idx]))
                    }
                };
                let new_val_sql = new_val.map_or(SqlValue::Null, SqlValue::Int);
                let new_note_sql = new_note.map_or(SqlValue::Null, SqlValue::Text);
                let sql = format!(
                    "UPDATE {name} SET {key_col} = {}, val = {}, note = {} WHERE id = {target_id}",
                    fmt_sql_value(&new_key),
                    fmt_sql_value(&new_val_sql),
                    fmt_sql_value(&new_note_sql),
                );
                let rows = tables.get_mut(name).unwrap();
                let mut candidate = rows.clone();
                let mut matched = 0usize;
                for row in &mut candidate {
                    if row.id == target_id {
                        row.key = new_key.clone();
                        row.val = new_val_sql.clone();
                        row.note = new_note_sql.clone();
                        matched += 1;
                    }
                }
                let mut has_dup = false;
                for i in 0..candidate.len() {
                    for j in (i + 1)..candidate.len() {
                        if candidate[i].pk_tuple() == candidate[j].pk_tuple() {
                            has_dup = true;
                        }
                    }
                }
                if matched > 0 && has_dup {
                    assert!(db.execute(&sql).is_err());
                } else {
                    assert_eq!(db.execute(&sql).unwrap(), QueryResult::AffectedRows(matched));
                    *rows = candidate;
                }
            }
            SqlModelOp::Delete { table, target_id } => {
                let name = match table {
                    RangeOrListTable::Range => "range_t",
                    RangeOrListTable::List => "list_t",
                    RangeOrListTable::Plain => "plain_t",
                };
                let sql = format!("DELETE FROM {name} WHERE id = {target_id}");
                let rows = tables.get_mut(name).unwrap();
                let before = rows.len();
                rows.retain(|row| row.id != target_id);
                let removed = before - rows.len();
                assert_eq!(db.execute(&sql).unwrap(), QueryResult::AffectedRows(removed));
            }
            SqlModelOp::CreateDynamicMm => {
                if !dynamic_mm_exists {
                    db.execute(
                        "CREATE TABLE range_mm (k BIGINT NOT NULL, id INT NOT NULL, PRIMARY KEY (k, id)) PARTITION BY RANGE (k)",
                    )
                    .unwrap();
                    db.execute(
                        "CREATE TABLE range_mm_lo PARTITION OF range_mm FOR VALUES FROM (MINVALUE) TO (0)",
                    )
                    .unwrap();
                    db.execute(
                        "CREATE TABLE range_mm_hi PARTITION OF range_mm FOR VALUES FROM (0) TO (MAXVALUE)",
                    )
                    .unwrap();
                    db.execute("INSERT INTO range_mm VALUES (-5, 1), (5, 2)")
                        .unwrap();
                    dynamic_mm_exists = true;
                }
            }
            SqlModelOp::DropDynamicMm => {
                if dynamic_mm_exists {
                    assert!(db.execute("DROP TABLE range_mm").is_err());
                    assert_eq!(
                        db.execute("DROP TABLE range_mm CASCADE").unwrap(),
                        QueryResult::DdlOk
                    );
                    dynamic_mm_exists = false;
                }
            }
            SqlModelOp::Reopen => {
                drop(db);
                db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
            }
        }
    }

    verify_sql_table_query(&db, "range_t", "k", &tables["range_t"], asc, nulls_first, limit, offset);
    verify_sql_table_query(&db, "list_t", "region", &tables["list_t"], asc, nulls_first, limit, offset);
    verify_sql_table_query(&db, "plain_t", "k", &tables["plain_t"], asc, nulls_first, limit, offset);
    if dynamic_mm_exists {
        assert_eq!(
            db.execute("SELECT k, id FROM range_mm ORDER BY k ASC").unwrap(),
            QueryResult::Rows {
                columns: vec!["k".to_string(), "id".to_string()],
                rows: vec![
                    vec![SqlValue::BigInt(-5), SqlValue::Int(1)],
                    vec![SqlValue::BigInt(5), SqlValue::Int(2)],
                ],
            }
        );
    }
    verify_table_file_invariants(&db);

    drop(db);
    let reopened = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();
    verify_sql_table_query(
        &reopened,
        "range_t",
        "k",
        &tables["range_t"],
        asc,
        nulls_first,
        limit,
        offset,
    );
    verify_sql_table_query(
        &reopened,
        "list_t",
        "region",
        &tables["list_t"],
        asc,
        nulls_first,
        limit,
        offset,
    );
    verify_sql_table_query(
        &reopened,
        "plain_t",
        "k",
        &tables["plain_t"],
        asc,
        nulls_first,
        limit,
        offset,
    );
    verify_table_file_invariants(&reopened);
}

#[derive(Debug, Clone, Copy)]
enum PredOp {
    Eq,
    NotEqBang,
    NotEqDiamond,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl PredOp {
    fn to_sql(self) -> &'static str {
        match self {
            PredOp::Eq => "=",
            PredOp::NotEqBang => "!=",
            PredOp::NotEqDiamond => "<>",
            PredOp::Lt => "<",
            PredOp::LtEq => "<=",
            PredOp::Gt => ">",
            PredOp::GtEq => ">=",
        }
    }

    fn eval(self, lhs: &SqlValue, rhs: &SqlValue) -> Option<bool> {
        if lhs.is_null() || rhs.is_null() {
            return None;
        }
        let ord = cmp_sql_non_null(lhs, rhs);
        Some(match self {
            PredOp::Eq => ord == Ordering::Equal,
            PredOp::NotEqBang | PredOp::NotEqDiamond => ord != Ordering::Equal,
            PredOp::Lt => ord == Ordering::Less,
            PredOp::LtEq => ord != Ordering::Greater,
            PredOp::Gt => ord == Ordering::Greater,
            PredOp::GtEq => ord != Ordering::Less,
        })
    }
}

#[derive(Debug, Clone)]
enum PredNode {
    Compare {
        col: usize,
        op: PredOp,
        value: SqlValue,
    },
    Between {
        col: usize,
        low: SqlValue,
        high: SqlValue,
        negated: bool,
    },
    InList {
        col: usize,
        values: Vec<SqlValue>,
        negated: bool,
    },
    IsNull {
        col: usize,
        negated: bool,
    },
    And(Box<PredNode>, Box<PredNode>),
    Or(Box<PredNode>, Box<PredNode>),
    Not(Box<PredNode>),
}

fn eval_pred_3vl(node: &PredNode, row: &[SqlValue]) -> Option<bool> {
    match node {
        PredNode::Compare { col, op, value } => op.eval(&row[*col], value),
        PredNode::Between {
            col,
            low,
            high,
            negated,
        } => {
            let ge = PredOp::GtEq.eval(&row[*col], low);
            let le = PredOp::LtEq.eval(&row[*col], high);
            let inside = match (ge, le) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
            if *negated {
                inside.map(|v| !v)
            } else {
                inside
            }
        }
        PredNode::InList {
            col,
            values,
            negated,
        } => {
            let mut acc = Some(false);
            for value in values {
                let eq = PredOp::Eq.eval(&row[*col], value);
                acc = match (acc, eq) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                };
            }
            if *negated { acc.map(|v| !v) } else { acc }
        }
        PredNode::IsNull { col, negated } => {
            let is_null = row[*col].is_null();
            Some(if *negated { !is_null } else { is_null })
        }
        PredNode::And(left, right) => match (eval_pred_3vl(left, row), eval_pred_3vl(right, row)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        PredNode::Or(left, right) => match (eval_pred_3vl(left, row), eval_pred_3vl(right, row)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
        PredNode::Not(inner) => eval_pred_3vl(inner, row).map(|v| !v),
    }
}

fn pred_to_sql(node: &PredNode, col_names: &[&str; 4]) -> String {
    match node {
        PredNode::Compare { col, op, value } => {
            format!("({} {} {})", col_names[*col], op.to_sql(), fmt_sql_value(value))
        }
        PredNode::Between {
            col,
            low,
            high,
            negated,
        } => {
            let kw = if *negated { "NOT BETWEEN" } else { "BETWEEN" };
            format!(
                "({} {kw} {} AND {})",
                col_names[*col],
                fmt_sql_value(low),
                fmt_sql_value(high)
            )
        }
        PredNode::InList {
            col,
            values,
            negated,
        } => {
            let kw = if *negated { "NOT IN" } else { "IN" };
            let items: Vec<String> = values.iter().map(fmt_sql_value).collect();
            format!("({} {kw} ({}))", col_names[*col], items.join(", "))
        }
        PredNode::IsNull { col, negated } => {
            if *negated {
                format!("({} IS NOT NULL)", col_names[*col])
            } else {
                format!("({} IS NULL)", col_names[*col])
            }
        }
        PredNode::And(left, right) => format!(
            "({} AND {})",
            pred_to_sql(left, col_names),
            pred_to_sql(right, col_names)
        ),
        PredNode::Or(left, right) => format!(
            "({} OR {})",
            pred_to_sql(left, col_names),
            pred_to_sql(right, col_names)
        ),
        PredNode::Not(inner) => format!("(NOT {})", pred_to_sql(inner, col_names)),
    }
}

fn draw_pred_op(tc: &TestCase) -> PredOp {
    match tc.draw(gs::integers::<u8>().max_value(6)) {
        0 => PredOp::Eq,
        1 => PredOp::NotEqBang,
        2 => PredOp::NotEqDiamond,
        3 => PredOp::Lt,
        4 => PredOp::LtEq,
        5 => PredOp::Gt,
        _ => PredOp::GtEq,
    }
}

fn draw_col_literal(tc: &TestCase, is_range_table: bool, col: usize, allow_null: bool) -> SqlValue {
    if allow_null && tc.draw(gs::integers::<u8>().max_value(5)) == 0 {
        return SqlValue::Null;
    }
    match col {
        0 if is_range_table => SqlValue::BigInt(tc.draw(gs::sampled_from(&RANGE_KEYS))),
        0 => SqlValue::Text(tc.draw(gs::sampled_from(&LIST_KEYS)).to_string()),
        1 => SqlValue::Int(tc.draw(gs::integers::<i32>().min_value(0).max_value(3))),
        2 => SqlValue::BigInt(tc.draw(gs::integers::<i64>().min_value(-5).max_value(5))),
        _ => SqlValue::Text(tc.draw(gs::sampled_from(&NOTE_VALUES)).to_string()),
    }
}

fn draw_pred_leaf(tc: &TestCase, is_range_table: bool) -> PredNode {
    let col = tc.draw(gs::integers::<usize>().max_value(3));
    match tc.draw(gs::integers::<u8>().max_value(3)) {
        0 => PredNode::Compare {
            col,
            op: draw_pred_op(tc),
            value: draw_col_literal(tc, is_range_table, col, true),
        },
        1 => PredNode::Between {
            col,
            low: draw_col_literal(tc, is_range_table, col, true),
            high: draw_col_literal(tc, is_range_table, col, true),
            negated: tc.draw(gs::booleans()),
        },
        2 => {
            let count = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
            let values = (0..count)
                .map(|_| draw_col_literal(tc, is_range_table, col, true))
                .collect();
            PredNode::InList {
                col,
                values,
                negated: tc.draw(gs::booleans()),
            }
        }
        _ => PredNode::IsNull {
            col,
            negated: tc.draw(gs::booleans()),
        },
    }
}

fn draw_pred(tc: &TestCase, is_range_table: bool, depth: u8) -> PredNode {
    if depth == 0 {
        return draw_pred_leaf(tc, is_range_table);
    }
    match tc.draw(gs::integers::<u8>().max_value(4)) {
        0 => draw_pred_leaf(tc, is_range_table),
        1 => PredNode::And(
            Box::new(draw_pred(tc, is_range_table, depth - 1)),
            Box::new(draw_pred(tc, is_range_table, depth - 1)),
        ),
        2 => PredNode::Or(
            Box::new(draw_pred(tc, is_range_table, depth - 1)),
            Box::new(draw_pred(tc, is_range_table, depth - 1)),
        ),
        _ => PredNode::Not(Box::new(draw_pred(tc, is_range_table, depth - 1))),
    }
}

fn assert_explain_partition_cover(
    db: &SqlDatabase,
    select_sql: &str,
    expected_all: &[&str],
) -> (BTreeSet<String>, BTreeSet<String>) {
    let explain = db.execute(&format!("EXPLAIN {select_sql}")).unwrap();
    let QueryResult::Explain(plan) = explain else {
        panic!("expected explain plan, got {explain:?}");
    };
    let scanned: BTreeSet<String> = plan
        .scanned_partitions
        .iter()
        .map(|p| p.partition_name.clone())
        .collect();
    let pruned: BTreeSet<String> = plan.pruned_partitions.iter().cloned().collect();
    assert_eq!(scanned.len(), plan.scanned_partitions.len());
    assert_eq!(pruned.len(), plan.pruned_partitions.len());
    assert!(scanned.is_disjoint(&pruned));
    let union: BTreeSet<String> = scanned.union(&pruned).cloned().collect();
    let expected: BTreeSet<String> = expected_all.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(union, expected);
    (scanned, pruned)
}

fn verify_pruned_query(
    db: &SqlDatabase,
    table: &str,
    col_names: &[&str; 4],
    all_partitions: &[&str],
    rows: &[Vec<SqlValue>],
    pred: &PredNode,
) {
    let where_sql = pred_to_sql(pred, col_names);
    let sql = format!(
        "SELECT {}, {}, {}, {} FROM {table} WHERE {where_sql} ORDER BY {} ASC, id ASC",
        col_names[0], col_names[1], col_names[2], col_names[3], col_names[0]
    );
    let _ = assert_explain_partition_cover(db, &sql, all_partitions);

    let mut expected: Vec<Vec<SqlValue>> = rows
        .iter()
        .filter(|row| matches!(eval_pred_3vl(pred, row), Some(true)))
        .cloned()
        .collect();
    expected.sort_by(|a, b| {
        cmp_sql_non_null(&a[0], &b[0]).then_with(|| cmp_sql_non_null(&a[1], &b[1]))
    });
    assert_eq!(
        db.execute(&sql).unwrap(),
        QueryResult::Rows {
            columns: col_names.iter().map(|c| (*c).to_string()).collect(),
            rows: expected,
        }
    );
}

#[hegel::test(storage_settings())]
fn sql_partition_pruning_soundness_and_explain(tc: TestCase) {
    let range_pred_count = tc.draw(gs::integers::<usize>().min_value(3).max_value(6));
    let list_pred_count = tc.draw(gs::integers::<usize>().min_value(3).max_value(6));
    let range_preds: Vec<PredNode> = (0..range_pred_count)
        .map(|_| draw_pred(&tc, true, 2))
        .collect();
    let list_preds: Vec<PredNode> = (0..list_pred_count)
        .map(|_| draw_pred(&tc, false, 2))
        .collect();

    let dir = tempfile::tempdir().unwrap();
    let db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();

    db.execute(
        "CREATE TABLE range_p (k BIGINT NOT NULL, id INT NOT NULL, val BIGINT, note TEXT, PRIMARY KEY (k, id)) PARTITION BY RANGE (k)",
    )
    .unwrap();
    db.execute("CREATE TABLE range_neg PARTITION OF range_p FOR VALUES FROM (-100) TO (0)")
        .unwrap();
    db.execute("CREATE TABLE range_zero PARTITION OF range_p FOR VALUES FROM (0) TO (100)")
        .unwrap();
    db.execute("CREATE TABLE range_pos PARTITION OF range_p FOR VALUES FROM (100) TO (200)")
        .unwrap();
    db.execute("CREATE TABLE range_def PARTITION OF range_p DEFAULT")
        .unwrap();

    db.execute(
        "CREATE TABLE list_p (region TEXT NOT NULL, id INT NOT NULL, val BIGINT, note TEXT, PRIMARY KEY (region, id)) PARTITION BY LIST (region)",
    )
    .unwrap();
    db.execute("CREATE TABLE list_a PARTITION OF list_p FOR VALUES IN ('alpha', 'beta')")
        .unwrap();
    db.execute("CREATE TABLE list_b PARTITION OF list_p FOR VALUES IN ('gamma', 'delta')")
        .unwrap();
    db.execute("CREATE TABLE list_def PARTITION OF list_p DEFAULT")
        .unwrap();

    let mut range_rows = Vec::new();
    for (idx, &k) in RANGE_KEYS.iter().enumerate() {
        let val = if idx % 3 == 0 {
            SqlValue::Null
        } else {
            SqlValue::BigInt((idx as i64) - 4)
        };
        let note = if idx % 2 == 0 {
            SqlValue::Null
        } else {
            SqlValue::Text(NOTE_VALUES[idx % NOTE_VALUES.len()].to_string())
        };
        let id = (idx % 3) as i32;
        db.execute(&format!(
            "INSERT INTO range_p VALUES ({k}, {id}, {}, {})",
            fmt_sql_value(&val),
            fmt_sql_value(&note)
        ))
        .unwrap();
        range_rows.push(vec![SqlValue::BigInt(k), SqlValue::Int(id), val, note]);
    }

    let mut list_rows = Vec::new();
    for (idx, &region) in LIST_KEYS.iter().enumerate() {
        let val = if idx % 2 == 0 {
            SqlValue::Null
        } else {
            SqlValue::BigInt((idx as i64) - 2)
        };
        let note = if idx % 3 == 0 {
            SqlValue::Null
        } else {
            SqlValue::Text(NOTE_VALUES[idx % NOTE_VALUES.len()].to_string())
        };
        let id = (idx % 2) as i32;
        db.execute(&format!(
            "INSERT INTO list_p VALUES ('{region}', {id}, {}, {})",
            fmt_sql_value(&val),
            fmt_sql_value(&note)
        ))
        .unwrap();
        list_rows.push(vec![
            SqlValue::Text(region.to_string()),
            SqlValue::Int(id),
            val,
            note,
        ]);
    }

    let range_cols = ["k", "id", "val", "note"];
    let list_cols = ["region", "id", "val", "note"];

    for pred in &range_preds {
        verify_pruned_query(
            &db,
            "range_p",
            &range_cols,
            &RANGE_PARTITIONS,
            &range_rows,
            pred,
        );
    }
    for pred in &list_preds {
        verify_pruned_query(
            &db,
            "list_p",
            &list_cols,
            &LIST_PARTITIONS,
            &list_rows,
            pred,
        );
    }

    let (scanned_eq, pruned_eq) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM range_p WHERE k = 50",
        &RANGE_PARTITIONS,
    );
    assert_eq!(scanned_eq, BTreeSet::from(["range_zero".to_string()]));
    assert!(pruned_eq.contains("range_neg"));
    assert!(pruned_eq.contains("range_pos"));
    assert!(pruned_eq.contains("range_def"));

    let (scanned_btw, pruned_btw) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM range_p WHERE k BETWEEN -50 AND 50",
        &RANGE_PARTITIONS,
    );
    assert_eq!(
        scanned_btw,
        BTreeSet::from(["range_neg".to_string(), "range_zero".to_string()])
    );
    assert_eq!(
        pruned_btw,
        BTreeSet::from(["range_pos".to_string(), "range_def".to_string()])
    );

    let (scanned_in, pruned_in) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM range_p WHERE k IN (-10, 150)",
        &RANGE_PARTITIONS,
    );
    assert_eq!(
        scanned_in,
        BTreeSet::from(["range_neg".to_string(), "range_pos".to_string()])
    );
    assert_eq!(
        pruned_in,
        BTreeSet::from(["range_zero".to_string(), "range_def".to_string()])
    );

    let (scanned_lt, pruned_lt) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM range_p WHERE k < 0",
        &RANGE_PARTITIONS,
    );
    assert_eq!(
        scanned_lt,
        BTreeSet::from(["range_neg".to_string(), "range_def".to_string()])
    );
    assert_eq!(
        pruned_lt,
        BTreeSet::from(["range_zero".to_string(), "range_pos".to_string()])
    );

    let (scanned_ge, pruned_ge) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM range_p WHERE k >= 100",
        &RANGE_PARTITIONS,
    );
    assert_eq!(
        scanned_ge,
        BTreeSet::from(["range_pos".to_string(), "range_def".to_string()])
    );
    assert_eq!(
        pruned_ge,
        BTreeSet::from(["range_neg".to_string(), "range_zero".to_string()])
    );

    let (scanned_list_eq, pruned_list_eq) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM list_p WHERE region = 'alpha'",
        &LIST_PARTITIONS,
    );
    assert_eq!(scanned_list_eq, BTreeSet::from(["list_a".to_string()]));
    assert_eq!(
        pruned_list_eq,
        BTreeSet::from(["list_b".to_string(), "list_def".to_string()])
    );

    let (scanned_list_in, pruned_list_in) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM list_p WHERE region IN ('alpha', 'gamma')",
        &LIST_PARTITIONS,
    );
    assert_eq!(
        scanned_list_in,
        BTreeSet::from(["list_a".to_string(), "list_b".to_string()])
    );
    assert_eq!(pruned_list_in, BTreeSet::from(["list_def".to_string()]));

    let (scanned_list_def, pruned_list_def) = assert_explain_partition_cover(
        &db,
        "SELECT * FROM list_p WHERE region = 'omega'",
        &LIST_PARTITIONS,
    );
    assert_eq!(scanned_list_def, BTreeSet::from(["list_def".to_string()]));
    assert_eq!(
        pruned_list_def,
        BTreeSet::from(["list_a".to_string(), "list_b".to_string()])
    );
}

#[test]
fn sql_config_default_fails_closed_without_creating_files() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("sql-disabled");
    let result = SqlDatabase::open(&target, SqlConfig::default());
    assert!(matches!(result, Err(DBError::StorageError(_))));
    assert!(!target.exists());
}

#[tokio::test]
async fn symmetric_root_isolation_sql_kv2_and_experimental() {
    let sql_dir = tempfile::tempdir().unwrap();
    {
        let db = SqlDatabase::open(sql_dir.path(), SqlConfig { enabled: true }).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    }
    assert!(KV2::open_with_defaults(sql_dir.path()).await.is_err());
    assert!(ExperimentalEngine::open(sql_dir.path()).await.is_err());
    assert!(classify_storage_root(sql_dir.path()).await.is_err());

    let kv2_dir = tempfile::tempdir().unwrap();
    {
        use ceredb::api::api::AsyncKVEngine;
        let mut kv2 = KV2::open_with_defaults(kv2_dir.path()).await.unwrap();
        kv2.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        kv2.shutdown().await.unwrap();
    }
    assert!(SqlDatabase::open(kv2_dir.path(), SqlConfig { enabled: true }).is_err());

    let exp_dir = tempfile::tempdir().unwrap();
    {
        use ceredb::api::api::AsyncKVEngine;
        let mut exp = ExperimentalEngine::open(exp_dir.path()).await.unwrap();
        exp.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        exp.shutdown().await.unwrap();
    }
    assert!(SqlDatabase::open(exp_dir.path(), SqlConfig { enabled: true }).is_err());
}

#[test]
fn default_partition_conflict_rejects_new_overlapping_partition() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();

    db.execute(
        "CREATE TABLE r (k BIGINT NOT NULL, id INT NOT NULL, PRIMARY KEY (k, id)) PARTITION BY RANGE (k)",
    )
    .unwrap();
    db.execute("CREATE TABLE r_0 PARTITION OF r FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE r_def PARTITION OF r DEFAULT")
        .unwrap();
    db.execute("INSERT INTO r VALUES (15, 1)").unwrap();

    assert!(
        db.execute("CREATE TABLE r_conflict PARTITION OF r FOR VALUES FROM (10) TO (20)")
            .is_err()
    );
    assert!(
        db.execute("CREATE TABLE r_ok PARTITION OF r FOR VALUES FROM (20) TO (30)")
            .is_ok()
    );
    assert!(
        db.execute("CREATE TABLE r_overlap PARTITION OF r FOR VALUES FROM (5) TO (15)")
            .is_err()
    );
    assert!(
        db.execute("CREATE TABLE r_def2 PARTITION OF r DEFAULT")
            .is_err()
    );

    db.execute(
        "CREATE TABLE l (code TEXT NOT NULL, id INT NOT NULL, PRIMARY KEY (code, id)) PARTITION BY LIST (code)",
    )
    .unwrap();
    db.execute("CREATE TABLE l_a PARTITION OF l FOR VALUES IN ('a')")
        .unwrap();
    db.execute("CREATE TABLE l_def PARTITION OF l DEFAULT")
        .unwrap();
    db.execute("INSERT INTO l VALUES ('b', 1)").unwrap();

    assert!(
        db.execute("CREATE TABLE l_conflict PARTITION OF l FOR VALUES IN ('b', 'c')")
            .is_err()
    );
    assert!(
        db.execute("CREATE TABLE l_ok PARTITION OF l FOR VALUES IN ('d')")
            .is_ok()
    );
    verify_table_file_invariants(&db);
}

#[test]
fn drop_table_requires_cascade_and_removes_partition_files() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqlDatabase::open(dir.path(), SqlConfig { enabled: true }).unwrap();

    db.execute(
        "CREATE TABLE orders (day INT NOT NULL, id INT NOT NULL, PRIMARY KEY (day, id)) PARTITION BY RANGE (day)",
    )
    .unwrap();
    db.execute("CREATE TABLE orders_d1 PARTITION OF orders FOR VALUES FROM (1) TO (2)")
        .unwrap();
    db.execute("CREATE TABLE orders_d2 PARTITION OF orders FOR VALUES FROM (2) TO (3)")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, 10), (2, 20)")
        .unwrap();

    let partition_ids = db.list_partition_files().unwrap();
    assert_eq!(partition_ids.len(), 2);
    for fid in &partition_ids {
        assert!(
            dir.path()
                .join("partitions")
                .join(format!("{fid:020}.db"))
                .is_file()
        );
    }

    assert!(db.execute("DROP TABLE orders").is_err());
    assert_eq!(db.list_partition_files().unwrap(), partition_ids);
    assert_eq!(
        db.execute("SELECT id FROM orders ORDER BY id ASC").unwrap(),
        QueryResult::Rows {
            columns: vec!["id".to_string()],
            rows: vec![vec![SqlValue::Int(10)], vec![SqlValue::Int(20)]],
        }
    );

    assert_eq!(
        db.execute("DROP TABLE orders CASCADE").unwrap(),
        QueryResult::DdlOk
    );
    assert!(db.list_partition_files().unwrap().is_empty());
    assert_eq!(db.live_file_ids().unwrap(), BTreeSet::from([CATALOG_FILE_ID]));
    for fid in &partition_ids {
        assert!(
            !dir.path()
                .join("partitions")
                .join(format!("{fid:020}.db"))
                .exists()
        );
    }
    verify_table_file_invariants(&db);
}
