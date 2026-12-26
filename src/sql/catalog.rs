use std::collections::BTreeSet;
use std::ops::Bound;

use crate::error::DBError;
use crate::sql::pruner::{bind_partition_bound, bounds_overlap, value_matches_bound};
use crate::sql::parser::RawPartitionBound;
use crate::sql::types::{KeyCodec, PartitionBound, RowCodec, TableSchema};
use crate::storage::btree::{CATALOG_FILE_ID, FileId, PageTxn, PagedBTree, PagerStore};

const NEXT_FILE_ID_KEY: &[u8] = b"meta:next_file_id";
const TABLE_PREFIX: &[u8] = b"table:";
const CHILD_PREFIX: &[u8] = b"child:";

pub struct Catalog;

impl Catalog {
    pub fn load_table(
        store: &PagerStore,
        txn: Option<&PageTxn>,
        name: &str,
    ) -> Result<Option<TableSchema>, DBError> {
        let key = prefixed_key(TABLE_PREFIX, name);
        let Some(bytes) = PagedBTree::get(store, txn, CATALOG_FILE_ID, &key)? else {
            return Ok(None);
        };
        let schema = TableSchema::decode(&bytes)?;
        if schema.name != name {
            return Err(DBError::Corrupted(format!(
                "catalog table key mismatch: expected {name}, got {}",
                schema.name
            )));
        }
        Ok(Some(schema))
    }

    pub fn load_target(
        store: &PagerStore,
        txn: Option<&PageTxn>,
        name: &str,
    ) -> Result<Option<(TableSchema, Option<String>)>, DBError> {
        if let Some(schema) = Self::load_table(store, txn, name)? {
            return Ok(Some((schema, None)));
        }
        let child_key = prefixed_key(CHILD_PREFIX, name);
        let Some(parent_bytes) = PagedBTree::get(store, txn, CATALOG_FILE_ID, &child_key)? else {
            return Ok(None);
        };
        let parent_name = String::from_utf8(parent_bytes).map_err(|err| {
            DBError::Corrupted(format!(
                "invalid UTF-8 parent name for child partition {name}: {err}"
            ))
        })?;
        let parent = Self::load_table(store, txn, &parent_name)?.ok_or_else(|| {
            DBError::Corrupted(format!(
                "child partition {name} references missing parent table {parent_name}"
            ))
        })?;
        if !parent.partitions.iter().any(|part| part.name == name) {
            return Err(DBError::Corrupted(format!(
                "parent table {parent_name} is missing partition entry for child {name}"
            )));
        }
        Ok(Some((parent, Some(name.to_string()))))
    }

    pub fn name_exists(
        store: &PagerStore,
        txn: Option<&PageTxn>,
        name: &str,
    ) -> Result<bool, DBError> {
        let table_key = prefixed_key(TABLE_PREFIX, name);
        if PagedBTree::get(store, txn, CATALOG_FILE_ID, &table_key)?.is_some() {
            return Ok(true);
        }
        let child_key = prefixed_key(CHILD_PREFIX, name);
        Ok(PagedBTree::get(store, txn, CATALOG_FILE_ID, &child_key)?.is_some())
    }

    pub fn allocate_file_id(store: &PagerStore, txn: &mut PageTxn) -> Result<FileId, DBError> {
        let current = match PagedBTree::get(store, Some(txn), CATALOG_FILE_ID, NEXT_FILE_ID_KEY)? {
            Some(bytes) => {
                let raw: [u8; 8] = bytes.as_slice().try_into().map_err(|_| {
                    DBError::Corrupted(format!(
                        "invalid meta:next_file_id byte length: {}",
                        bytes.len()
                    ))
                })?;
                let id = u64::from_be_bytes(raw);
                if id == CATALOG_FILE_ID {
                    return Err(DBError::Corrupted(
                        "meta:next_file_id cannot equal catalog file id".to_string(),
                    ));
                }
                id
            }
            None => 1,
        };
        let next = current
            .checked_add(1)
            .ok_or_else(|| DBError::StorageError("file_id counter overflow".to_string()))?;
        PagedBTree::put(
            store,
            txn,
            CATALOG_FILE_ID,
            NEXT_FILE_ID_KEY,
            &next.to_be_bytes(),
        )?;
        Ok(current)
    }

    pub fn list_tables(
        store: &PagerStore,
        txn: Option<&PageTxn>,
    ) -> Result<Vec<TableSchema>, DBError> {
        let upper = KeyCodec::encode_prefix_upper_bound(TABLE_PREFIX);
        let end = match upper.as_deref() {
            Some(bytes) => Bound::Excluded(bytes),
            None => Bound::Unbounded,
        };
        let entries = PagedBTree::scan_range(
            store,
            txn,
            CATALOG_FILE_ID,
            Bound::Included(TABLE_PREFIX),
            end,
        )?;
        let mut tables = Vec::with_capacity(entries.len());
        for (key, value) in entries {
            let suffix = key
                .strip_prefix(TABLE_PREFIX)
                .ok_or_else(|| DBError::Corrupted("catalog scan returned non-table key".into()))?;
            let expected_name = std::str::from_utf8(suffix).map_err(|err| {
                DBError::Corrupted(format!("invalid UTF-8 catalog table key: {err}"))
            })?;
            let schema = TableSchema::decode(&value)?;
            if schema.name != expected_name {
                return Err(DBError::Corrupted(format!(
                    "catalog table key mismatch: expected {expected_name}, got {}",
                    schema.name
                )));
            }
            tables.push(schema);
        }
        Ok(tables)
    }

    pub fn all_live_file_ids(store: &PagerStore) -> Result<BTreeSet<FileId>, DBError> {
        let mut ids = BTreeSet::new();
        ids.insert(CATALOG_FILE_ID);
        for schema in Self::list_tables(store, None)? {
            if let Some(file_id) = schema.unpartitioned_file_id {
                ids.insert(file_id);
            }
            for part in schema.partitions {
                ids.insert(part.file_id);
            }
        }
        Ok(ids)
    }

    pub fn put_table(
        store: &PagerStore,
        txn: &mut PageTxn,
        schema: &TableSchema,
    ) -> Result<(), DBError> {
        let key = prefixed_key(TABLE_PREFIX, &schema.name);
        let encoded = schema.encode()?;
        PagedBTree::put(store, txn, CATALOG_FILE_ID, &key, &encoded)?;
        Ok(())
    }

    pub fn delete_table(
        store: &PagerStore,
        txn: &mut PageTxn,
        name: &str,
    ) -> Result<(), DBError> {
        let key = prefixed_key(TABLE_PREFIX, name);
        PagedBTree::delete(store, txn, CATALOG_FILE_ID, &key)?;
        Ok(())
    }

    pub fn put_child_mapping(
        store: &PagerStore,
        txn: &mut PageTxn,
        child_name: &str,
        parent_name: &str,
    ) -> Result<(), DBError> {
        let key = prefixed_key(CHILD_PREFIX, child_name);
        PagedBTree::put(store, txn, CATALOG_FILE_ID, &key, parent_name.as_bytes())?;
        Ok(())
    }

    pub fn delete_child_mapping(
        store: &PagerStore,
        txn: &mut PageTxn,
        child_name: &str,
    ) -> Result<(), DBError> {
        let key = prefixed_key(CHILD_PREFIX, child_name);
        PagedBTree::delete(store, txn, CATALOG_FILE_ID, &key)?;
        Ok(())
    }

    pub fn validate_new_partition(
        store: &PagerStore,
        txn: Option<&PageTxn>,
        parent_name: &str,
        child_name: &str,
        raw_bound: &RawPartitionBound,
    ) -> Result<(TableSchema, PartitionBound), DBError> {
        let parent = Self::load_table(store, txn, parent_name)?.ok_or_else(|| {
            DBError::StorageError(format!("parent table does not exist: {parent_name}"))
        })?;
        let strategy = parent.partition_strategy.clone().ok_or_else(|| {
            DBError::StorageError(format!("table {parent_name} is not partitioned"))
        })?;
        if Self::name_exists(store, txn, child_name)? {
            return Err(DBError::StorageError(format!(
                "table or partition already exists: {child_name}"
            )));
        }
        let part_col_name = parent
            .partition_column()
            .ok_or_else(|| DBError::Corrupted("partitioned table missing partition column".into()))?;
        let part_col_idx = parent
            .column_index(part_col_name)
            .ok_or_else(|| DBError::Corrupted(format!("missing partition column {part_col_name}")))?;
        let part_col_type = parent.columns[part_col_idx].data_type;
        let new_bound = bind_partition_bound(&strategy, part_col_type, raw_bound)?;

        for existing in &parent.partitions {
            if bounds_overlap(&strategy, &existing.bound, &new_bound) {
                return Err(DBError::StorageError(format!(
                    "partition {child_name} overlaps with existing partition {}",
                    existing.name
                )));
            }
        }

        if !matches!(new_bound, PartitionBound::Default)
            && let Some(default_part) = parent
                .partitions
                .iter()
                .find(|part| matches!(part.bound, PartitionBound::Default))
        {
            let rows = PagedBTree::scan_range(
                store,
                txn,
                default_part.file_id,
                Bound::Unbounded,
                Bound::Unbounded,
            )?;
            for (_, value_bytes) in rows {
                let row = RowCodec::decode_row(&parent, &value_bytes)?;
                if value_matches_bound(&new_bound, &row[part_col_idx]) {
                    return Err(DBError::StorageError(format!(
                        "updated partition constraint for {child_name} is violated by existing row in DEFAULT partition {}",
                        default_part.name
                    )));
                }
            }
        }

        Ok((parent, new_bound))
    }
}

fn prefixed_key(prefix: &[u8], name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + name.len());
    key.extend_from_slice(prefix);
    key.extend_from_slice(name.as_bytes());
    key
}
