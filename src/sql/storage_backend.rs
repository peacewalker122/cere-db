use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::Path;

use crate::error::DBError;
use crate::storage::btree::{
    BTreeStats, CATALOG_FILE_ID, FileId, PageTxn, PagedBTree, PagerStore,
};
use crate::storage::cf_lsm::{
    BackgroundMaintenanceMetrics, BlockCacheMetrics, CATALOG_CF_ID, CfLsmConfig, CfLsmSnapshot,
    CfLsmStats, CfLsmStore, CfLsmTxn,
};

const _: () = assert!(CATALOG_FILE_ID == CATALOG_CF_ID);

pub(crate) const CATALOG_ID: u64 = CATALOG_FILE_ID;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlStorageBackend {
    PagedBTree,
    ColumnFamilyLsm,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlStorageStats {
    PagedBTree(BTreeMap<FileId, BTreeStats>),
    ColumnFamilyLsm(CfLsmStats),
}

pub(crate) enum SqlStore {
    PagedBTree(PagerStore),
    ColumnFamilyLsm(CfLsmStore),
}

pub(crate) enum SqlTxn {
    PagedBTree(PageTxn),
    ColumnFamilyLsm(CfLsmTxn),
}

impl SqlTxn {
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::PagedBTree(txn) => txn.is_empty(),
            Self::ColumnFamilyLsm(txn) => txn.is_empty(),
        }
    }
}

impl SqlStore {
    pub(crate) fn open(
        root: impl AsRef<Path>,
        backend: SqlStorageBackend,
        lsm_config: CfLsmConfig,
    ) -> Result<Self, DBError> {
        match backend {
            SqlStorageBackend::PagedBTree => Ok(Self::PagedBTree(PagerStore::open(root)?)),
            SqlStorageBackend::ColumnFamilyLsm => {
                Ok(Self::ColumnFamilyLsm(CfLsmStore::open(root, lsm_config)?))
            }
        }
    }

    pub(crate) fn begin_txn(&self) -> SqlTxn {
        match self {
            Self::PagedBTree(store) => SqlTxn::PagedBTree(store.begin_txn()),
            Self::ColumnFamilyLsm(store) => SqlTxn::ColumnFamilyLsm(store.begin_txn()),
        }
    }

    pub(crate) fn commit(&mut self, txn: SqlTxn) -> Result<(), DBError> {
        match (self, txn) {
            (Self::PagedBTree(store), SqlTxn::PagedBTree(txn)) => store.commit(txn),
            (Self::ColumnFamilyLsm(store), SqlTxn::ColumnFamilyLsm(txn)) => store.commit(txn),
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn init_partition(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
        schema_version: u32,
    ) -> Result<(), DBError> {
        match (self, txn) {
            (Self::PagedBTree(_), SqlTxn::PagedBTree(txn)) => {
                txn.create_file(partition_id);
                PagedBTree::init_file(txn, partition_id, schema_version)
            }
            (Self::ColumnFamilyLsm(_), SqlTxn::ColumnFamilyLsm(txn)) => {
                txn.create_cf(partition_id);
                Ok(())
            }
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn drop_partition(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
    ) -> Result<(), DBError> {
        match (self, txn) {
            (Self::PagedBTree(_), SqlTxn::PagedBTree(txn)) => {
                txn.schedule_delete_file(partition_id);
                Ok(())
            }
            (Self::ColumnFamilyLsm(_), SqlTxn::ColumnFamilyLsm(txn)) => {
                txn.drop_cf(partition_id);
                Ok(())
            }
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn get(
        &self,
        txn: Option<&SqlTxn>,
        partition_id: u64,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DBError> {
        match (self, txn) {
            (Self::PagedBTree(store), None) => PagedBTree::get(store, None, partition_id, key),
            (Self::PagedBTree(store), Some(SqlTxn::PagedBTree(txn))) => {
                PagedBTree::get(store, Some(txn), partition_id, key)
            }
            (Self::ColumnFamilyLsm(store), None) => store.get(None, partition_id, key),
            (Self::ColumnFamilyLsm(store), Some(SqlTxn::ColumnFamilyLsm(txn))) => {
                store.get(Some(txn), partition_id, key)
            }
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn put(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), DBError> {
        match (self, txn) {
            (Self::PagedBTree(store), SqlTxn::PagedBTree(txn)) => {
                PagedBTree::put(store, txn, partition_id, key, value)?;
                Ok(())
            }
            (Self::ColumnFamilyLsm(_), SqlTxn::ColumnFamilyLsm(txn)) => {
                txn.put(partition_id, key.to_vec(), value.to_vec());
                Ok(())
            }
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn delete(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
        key: &[u8],
    ) -> Result<(), DBError> {
        match (self, txn) {
            (Self::PagedBTree(store), SqlTxn::PagedBTree(txn)) => {
                PagedBTree::delete(store, txn, partition_id, key)?;
                Ok(())
            }
            (Self::ColumnFamilyLsm(_), SqlTxn::ColumnFamilyLsm(txn)) => {
                txn.delete(partition_id, key.to_vec());
                Ok(())
            }
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn scan_range(
        &self,
        txn: Option<&SqlTxn>,
        partition_id: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        match (self, txn) {
            (Self::PagedBTree(store), None) => {
                PagedBTree::scan_range(store, None, partition_id, start, end)
            }
            (Self::PagedBTree(store), Some(SqlTxn::PagedBTree(txn))) => {
                PagedBTree::scan_range(store, Some(txn), partition_id, start, end)
            }
            (Self::ColumnFamilyLsm(store), None) => {
                store.scan_range(None, partition_id, start, end)
            }
            (Self::ColumnFamilyLsm(store), Some(SqlTxn::ColumnFamilyLsm(txn))) => {
                store.scan_range(Some(txn), partition_id, start, end)
            }
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn scan_range_limit(
        &self,
        txn: Option<&SqlTxn>,
        partition_id: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        match (self, txn) {
            (Self::PagedBTree(store), None) => {
                let mut entries = PagedBTree::scan_range(store, None, partition_id, start, end)?;
                if let Some(max_rows) = limit {
                    entries.truncate(max_rows);
                }
                Ok(entries)
            }
            (Self::PagedBTree(store), Some(SqlTxn::PagedBTree(txn))) => {
                let mut entries =
                    PagedBTree::scan_range(store, Some(txn), partition_id, start, end)?;
                if let Some(max_rows) = limit {
                    entries.truncate(max_rows);
                }
                Ok(entries)
            }
            (Self::ColumnFamilyLsm(store), None) => {
                store.scan_range_limit(None, partition_id, start, end, limit)
            }
            (Self::ColumnFamilyLsm(store), Some(SqlTxn::ColumnFamilyLsm(txn))) => {
                store.scan_range_limit(Some(txn), partition_id, start, end, limit)
            }
            _ => Err(DBError::StorageError(
                "mismatched SQL storage transaction backend".to_string(),
            )),
        }
    }

    pub(crate) fn gc_unreferenced(&mut self, live_ids: &BTreeSet<u64>) -> Result<usize, DBError> {
        match self {
            Self::PagedBTree(store) => store.gc_unreferenced_partitions(live_ids),
            Self::ColumnFamilyLsm(store) => store.gc_unreferenced_cfs(live_ids),
        }
    }

    pub(crate) fn list_partition_files(&self) -> Result<Vec<u64>, DBError> {
        match self {
            Self::PagedBTree(store) => store.list_partition_files(),
            Self::ColumnFamilyLsm(store) => Ok(store.list_cf_ids()),
        }
    }

    pub(crate) fn verify_all_trees(
        &self,
        live_ids: &BTreeSet<u64>,
    ) -> Result<BTreeMap<FileId, BTreeStats>, DBError> {
        match self {
            Self::PagedBTree(store) => {
                let mut stats = BTreeMap::new();
                for &file_id in live_ids {
                    stats.insert(file_id, PagedBTree::verify(store, file_id)?);
                }
                Ok(stats)
            }
            Self::ColumnFamilyLsm(_) => Err(DBError::StorageError(
                "verify_all_trees is only available for the PagedBTree backend; use verify_storage"
                    .to_string(),
            )),
        }
    }

    pub(crate) fn is_column_family_lsm(&self) -> bool {
        matches!(self, Self::ColumnFamilyLsm(_))
    }

    pub(crate) fn dirty_memtable_bytes(&self) -> Result<usize, DBError> {
        match self {
            Self::PagedBTree(_) => Ok(0),
            Self::ColumnFamilyLsm(store) => store.dirty_memtable_bytes(),
        }
    }

    pub(crate) fn active_memtable_bytes(&self) -> Result<usize, DBError> {
        match self {
            Self::PagedBTree(_) => Ok(0),
            Self::ColumnFamilyLsm(store) => store.active_memtable_bytes(),
        }
    }

    pub(crate) fn schedule_async_checkpoint(
        &mut self,
        catalog_meta: Option<(&[u8], &[u8])>,
    ) -> Result<usize, DBError> {
        match self {
            Self::PagedBTree(_) => Err(DBError::StorageError(
                "schedule_async_checkpoint is only supported on the ColumnFamilyLsm backend"
                    .to_string(),
            )),
            Self::ColumnFamilyLsm(store) => store.schedule_async_checkpoint_all_cfs(catalog_meta),
        }
    }

    pub(crate) fn wait_for_pending_checkpoints_below(
        &self,
        max_pending: usize,
    ) -> Result<(), DBError> {
        match self {
            Self::PagedBTree(_) => Ok(()),
            Self::ColumnFamilyLsm(store) => store.wait_for_pending_checkpoints_below(max_pending),
        }
    }

    pub(crate) fn background_maintenance_metrics(&self) -> BackgroundMaintenanceMetrics {
        match self {
            Self::PagedBTree(_) => BackgroundMaintenanceMetrics::default(),
            Self::ColumnFamilyLsm(store) => store.background_maintenance_metrics(),
        }
    }

    pub(crate) fn step_background_once(&self) -> Result<bool, DBError> {
        match self {
            Self::PagedBTree(_) => Ok(false),
            Self::ColumnFamilyLsm(store) => store.step_background_once(),
        }
    }

    pub(crate) fn block_cache_metrics(&self) -> BlockCacheMetrics {
        match self {
            Self::PagedBTree(_) => BlockCacheMetrics::default(),
            Self::ColumnFamilyLsm(store) => store.block_cache_metrics(),
        }
    }

    pub(crate) fn checkpoint_all(
        &mut self,
        catalog_meta: Option<(&[u8], &[u8])>,
    ) -> Result<(), DBError> {
        match self {
            Self::PagedBTree(_) => match catalog_meta {
                Some((key, value)) => self.put_catalog_meta(key, value),
                None => Ok(()),
            },
            Self::ColumnFamilyLsm(store) => store.checkpoint_all_cfs(catalog_meta),
        }
    }

    pub(crate) fn export_snapshot(&self) -> Result<CfLsmSnapshot, DBError> {
        match self {
            Self::PagedBTree(_) => Err(DBError::StorageError(
                "export_snapshot is only supported on the ColumnFamilyLsm backend".to_string(),
            )),
            Self::ColumnFamilyLsm(store) => store.export_full_snapshot(),
        }
    }

    pub(crate) fn install_snapshot(&mut self, snapshot: &CfLsmSnapshot) -> Result<(), DBError> {
        match self {
            Self::PagedBTree(_) => Err(DBError::StorageError(
                "install_snapshot is only supported on the ColumnFamilyLsm backend".to_string(),
            )),
            Self::ColumnFamilyLsm(store) => store.replace_all_from_snapshot(snapshot),
        }
    }

    pub(crate) fn get_catalog_meta(&self, key: &[u8]) -> Result<Option<Vec<u8>>, DBError> {
        self.get(None, CATALOG_ID, key)
    }

    pub(crate) fn put_catalog_meta(&mut self, key: &[u8], value: &[u8]) -> Result<(), DBError> {
        let mut txn = self.begin_txn();
        self.put(&mut txn, CATALOG_ID, key, value)?;
        self.commit(txn)
    }

    pub(crate) fn verify_storage(
        &self,
        live_ids: &BTreeSet<u64>,
    ) -> Result<SqlStorageStats, DBError> {
        match self {
            Self::PagedBTree(store) => {
                let mut stats = BTreeMap::new();
                for &file_id in live_ids {
                    stats.insert(file_id, PagedBTree::verify(store, file_id)?);
                }
                Ok(SqlStorageStats::PagedBTree(stats))
            }
            Self::ColumnFamilyLsm(store) => Ok(SqlStorageStats::ColumnFamilyLsm(store.verify_all()?)),
        }
    }
}
