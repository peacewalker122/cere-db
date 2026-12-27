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

fn mismatched_backend_err() -> DBError {
    DBError::StorageError("mismatched SQL storage transaction backend".to_string())
}

fn lsm_only_err(op: &str) -> DBError {
    DBError::StorageError(format!(
        "{op} is only supported on the ColumnFamilyLsm backend"
    ))
}

fn verify_btree_files(
    store: &PagerStore,
    live_ids: &BTreeSet<u64>,
) -> Result<BTreeMap<FileId, BTreeStats>, DBError> {
    let mut stats = BTreeMap::new();
    for &file_id in live_ids {
        stats.insert(file_id, PagedBTree::verify(store, file_id)?);
    }
    Ok(stats)
}

macro_rules! dispatch_store {
    (paired $self:expr, $txn:expr, |$bs:ident, $bt:ident| $btree:expr, |$ls:ident, $lt:ident| $lsm:expr) => {
        match ($self, $txn) {
            (Self::PagedBTree($bs), SqlTxn::PagedBTree($bt)) => $btree,
            (Self::ColumnFamilyLsm($ls), SqlTxn::ColumnFamilyLsm($lt)) => $lsm,
            _ => Err(mismatched_backend_err()),
        }
    };
    (opt $self:expr, $txn:expr, |$bs:ident, $bt:ident| $btree:expr, |$ls:ident, $lt:ident| $lsm:expr) => {
        match ($self, $txn) {
            (Self::PagedBTree($bs), None) => {
                let $bt: Option<&PageTxn> = None;
                $btree
            }
            (Self::PagedBTree($bs), Some(SqlTxn::PagedBTree($bt))) => {
                let $bt: Option<&PageTxn> = Some($bt);
                $btree
            }
            (Self::ColumnFamilyLsm($ls), None) => {
                let $lt: Option<&CfLsmTxn> = None;
                $lsm
            }
            (Self::ColumnFamilyLsm($ls), Some(SqlTxn::ColumnFamilyLsm($lt))) => {
                let $lt: Option<&CfLsmTxn> = Some($lt);
                $lsm
            }
            _ => Err(mismatched_backend_err()),
        }
    };
    (lsm_or_default $self:expr, $default:expr, |$ls:ident| $lsm:expr) => {
        match $self {
            Self::PagedBTree(_) => $default,
            Self::ColumnFamilyLsm($ls) => $lsm,
        }
    };
    (lsm_only $self:expr, $op:expr, |$ls:ident| $lsm:expr) => {
        match $self {
            Self::PagedBTree(_) => Err(lsm_only_err($op)),
            Self::ColumnFamilyLsm($ls) => $lsm,
        }
    };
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
        dispatch_store!(paired self, txn, |s, t| s.commit(t), |s, t| s.commit(t))
    }

    pub(crate) fn init_partition(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
        schema_version: u32,
    ) -> Result<(), DBError> {
        dispatch_store!(paired self, txn, |_s, t| {
            t.create_file(partition_id);
            PagedBTree::init_file(t, partition_id, schema_version)
        }, |_s, t| {
            t.create_cf(partition_id);
            Ok(())
        })
    }

    pub(crate) fn drop_partition(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
    ) -> Result<(), DBError> {
        dispatch_store!(paired self, txn, |_s, t| {
            t.schedule_delete_file(partition_id);
            Ok(())
        }, |_s, t| {
            t.drop_cf(partition_id);
            Ok(())
        })
    }

    pub(crate) fn get(
        &self,
        txn: Option<&SqlTxn>,
        partition_id: u64,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DBError> {
        dispatch_store!(opt self, txn, |s, t| PagedBTree::get(s, t, partition_id, key), |s, t| s.get(t, partition_id, key))
    }

    pub(crate) fn put(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), DBError> {
        dispatch_store!(paired self, txn, |s, t| {
            PagedBTree::put(s, t, partition_id, key, value)?;
            Ok(())
        }, |_s, t| {
            t.put(partition_id, key.to_vec(), value.to_vec());
            Ok(())
        })
    }

    pub(crate) fn delete(
        &self,
        txn: &mut SqlTxn,
        partition_id: u64,
        key: &[u8],
    ) -> Result<(), DBError> {
        dispatch_store!(paired self, txn, |s, t| {
            PagedBTree::delete(s, t, partition_id, key)?;
            Ok(())
        }, |_s, t| {
            t.delete(partition_id, key.to_vec());
            Ok(())
        })
    }

    pub(crate) fn scan_range(
        &self,
        txn: Option<&SqlTxn>,
        partition_id: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        dispatch_store!(opt self, txn, |s, t| PagedBTree::scan_range(s, t, partition_id, start, end), |s, t| s.scan_range(t, partition_id, start, end))
    }

    pub(crate) fn scan_range_limit(
        &self,
        txn: Option<&SqlTxn>,
        partition_id: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        dispatch_store!(opt self, txn, |s, t| {
            let mut entries = PagedBTree::scan_range(s, t, partition_id, start, end)?;
            if let Some(max_rows) = limit {
                entries.truncate(max_rows);
            }
            Ok(entries)
        }, |s, t| s.scan_range_limit(t, partition_id, start, end, limit))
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
            Self::PagedBTree(store) => verify_btree_files(store, live_ids),
            Self::ColumnFamilyLsm(_) => Err(DBError::StorageError(
                "verify_all_trees is only available for the PagedBTree backend; use verify_storage"
                    .to_string(),
            )),
        }
    }

    pub(crate) fn dirty_memtable_bytes(&self) -> Result<usize, DBError> {
        dispatch_store!(lsm_or_default self, Ok(0), |s| s.dirty_memtable_bytes())
    }

    pub(crate) fn active_memtable_bytes(&self) -> Result<usize, DBError> {
        dispatch_store!(lsm_or_default self, Ok(0), |s| s.active_memtable_bytes())
    }

    pub(crate) fn schedule_async_checkpoint(
        &mut self,
        catalog_meta: Option<(&[u8], &[u8])>,
    ) -> Result<usize, DBError> {
        dispatch_store!(lsm_only self, "schedule_async_checkpoint", |s| s.schedule_async_checkpoint_all_cfs(catalog_meta))
    }

    pub(crate) fn wait_for_pending_checkpoints_below(
        &self,
        max_pending: usize,
    ) -> Result<(), DBError> {
        dispatch_store!(lsm_or_default self, Ok(()), |s| s.wait_for_pending_checkpoints_below(max_pending))
    }

    pub(crate) fn background_maintenance_metrics(&self) -> BackgroundMaintenanceMetrics {
        dispatch_store!(lsm_or_default self, BackgroundMaintenanceMetrics::default(), |s| s.background_maintenance_metrics())
    }

    pub(crate) fn step_background_once(&self) -> Result<bool, DBError> {
        dispatch_store!(lsm_or_default self, Ok(false), |s| s.step_background_once())
    }

    pub(crate) fn block_cache_metrics(&self) -> BlockCacheMetrics {
        dispatch_store!(lsm_or_default self, BlockCacheMetrics::default(), |s| s.block_cache_metrics())
    }

    pub(crate) fn checkpoint_all(
        &mut self,
        catalog_meta: Option<(&[u8], &[u8])>,
    ) -> Result<(), DBError> {
        match self {
            Self::PagedBTree(_) => catalog_meta.map_or(Ok(()), |(k, v)| self.put_catalog_meta(k, v)),
            Self::ColumnFamilyLsm(store) => store.checkpoint_all_cfs(catalog_meta),
        }
    }

    pub(crate) fn export_snapshot(&self) -> Result<CfLsmSnapshot, DBError> {
        dispatch_store!(lsm_only self, "export_snapshot", |s| s.export_full_snapshot())
    }

    pub(crate) fn install_snapshot(&mut self, snapshot: &CfLsmSnapshot) -> Result<(), DBError> {
        dispatch_store!(lsm_only self, "install_snapshot", |s| s.replace_all_from_snapshot(snapshot))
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
                Ok(SqlStorageStats::PagedBTree(verify_btree_files(store, live_ids)?))
            }
            Self::ColumnFamilyLsm(store) => Ok(SqlStorageStats::ColumnFamilyLsm(store.verify_all()?)),
        }
    }
}
