use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::DBError;
use crate::storage::btree::page::verify_page_crc;
use crate::storage::btree::tree::PagedBTree;
use crate::storage::btree::wal;
use crate::storage::btree::{CATALOG_FILE_ID, FileId, PAGE_SIZE, PageId, SQL_ROOT_MARKER};
use crate::storage::wal_framing::{
    self, SEGMENT_DIGITS, parse_fixed_digit_id, sync_dir, sync_parent_dir,
};

const WAL_DIR: &str = "wal";
const WAL_FILE: &str = "sql.wal";
const PARTITIONS_DIR: &str = "partitions";
const CATALOG_FILE: &str = "catalog.db";
const LOCK_FILE: &str = "LOCK";

const FOREIGN_ARTIFACTS: [&str; 7] = [
    "CEREDB-CF-LSM-V1",
    "MANIFEST",
    "sstable",
    "EXPERIMENTAL-WAL-VALUES",
    "CURRENT",
    "NEXT-GENERATION",
    "generations",
];

#[derive(Debug, Default)]
pub struct PageTxn {
    created_files: BTreeSet<FileId>,
    dirty_pages: BTreeMap<(FileId, PageId), [u8; PAGE_SIZE]>,
    deleted_files: BTreeSet<FileId>,
}

impl PageTxn {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create_file(&mut self, file_id: FileId) {
        self.deleted_files.remove(&file_id);
        self.created_files.insert(file_id);
    }

    pub fn write_page(&mut self, file_id: FileId, page_id: PageId, page: [u8; PAGE_SIZE]) {
        self.dirty_pages.insert((file_id, page_id), page);
    }

    pub fn read_page(
        &self,
        store: &PagerStore,
        file_id: FileId,
        page_id: PageId,
    ) -> Result<[u8; PAGE_SIZE], DBError> {
        if self.deleted_files.contains(&file_id) {
            return Err(DBError::NotFound);
        }
        if let Some(page) = self.dirty_pages.get(&(file_id, page_id)) {
            return Ok(*page);
        }
        store.read_page(file_id, page_id)
    }

    pub fn schedule_delete_file(&mut self, file_id: FileId) {
        self.created_files.remove(&file_id);
        self.dirty_pages.retain(|(fid, _), _| *fid != file_id);
        self.deleted_files.insert(file_id);
    }

    pub fn is_empty(&self) -> bool {
        self.created_files.is_empty()
            && self.dirty_pages.is_empty()
            && self.deleted_files.is_empty()
    }
}

pub struct PagerStore {
    root: PathBuf,
    wal_path: PathBuf,
    next_txn_id: u64,
    _lock_file: File,
}

fn ensure_valid_marker(marker_path: &Path) -> Result<(), DBError> {
    if fs::read(marker_path)? != SQL_ROOT_MARKER.as_bytes() {
        return Err(DBError::Corrupted(format!(
            "invalid SQL root marker in {}",
            marker_path.display()
        )));
    }
    Ok(())
}

fn page_offset(page_id: PageId) -> Result<u64, DBError> {
    page_id
        .checked_mul(PAGE_SIZE as u64)
        .ok_or_else(|| DBError::StorageError(format!("page offset overflow for page {page_id}")))
}

fn parse_partition_file_id(name: &str) -> Option<FileId> {
    parse_fixed_digit_id(name, "", ".db", SEGMENT_DIGITS).filter(|&id| id != CATALOG_FILE_ID)
}

fn remove_file_if_exists(path: &Path) -> Result<bool, DBError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(DBError::IO(err)),
    }
}

impl PagerStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, DBError> {
        let root = root.as_ref().to_path_buf();
        let existed = root.exists();
        let marker_path = root.join(SQL_ROOT_MARKER);

        if existed {
            if !fs::metadata(&root)?.is_dir() {
                return Err(DBError::StorageError(format!(
                    "storage root {} is not a directory",
                    root.display()
                )));
            }
            for artifact in FOREIGN_ARTIFACTS {
                if root.join(artifact).exists() {
                    return Err(DBError::StorageError(format!(
                        "refusing to open {} containing non-SQL artifact {artifact}",
                        root.display()
                    )));
                }
            }
            if marker_path.exists() {
                ensure_valid_marker(&marker_path)?;
            } else if fs::read_dir(&root)?.next().transpose()?.is_some() {
                return Err(DBError::StorageError(format!(
                    "refusing to initialize unknown non-empty directory {}",
                    root.display()
                )));
            }
        }

        let wal_dir = root.join(WAL_DIR);
        let partitions_dir = root.join(PARTITIONS_DIR);
        fs::create_dir_all(&wal_dir)?;
        fs::create_dir_all(&partitions_dir)?;

        let lock_file = wal_framing::acquire_lock_file(
            &root.join(LOCK_FILE),
            &format!("SQL storage root {} is locked by another process", root.display()),
        )?;

        if marker_path.exists() {
            ensure_valid_marker(&marker_path)?;
        } else {
            let tmp_name = format!("{SQL_ROOT_MARKER}.tmp");
            wal_framing::atomic_write_file(
                &root,
                &tmp_name,
                SQL_ROOT_MARKER,
                SQL_ROOT_MARKER.as_bytes(),
            )?;
            sync_dir(&wal_dir)?;
            sync_dir(&partitions_dir)?;
            if !existed {
                sync_parent_dir(&root)?;
            }
        }

        let mut store = Self {
            root,
            wal_path: wal_dir.join(WAL_FILE),
            next_txn_id: 1,
            _lock_file: lock_file,
        };

        store.replay_wal()?;

        if !store.file_exists(CATALOG_FILE_ID) {
            let mut txn = store.begin_txn();
            PagedBTree::init_file(&mut txn, CATALOG_FILE_ID, 1)?;
            store.commit(txn)?;
        }

        Ok(store)
    }

    fn apply_wal_batches<'a>(
        &self,
        batches: impl IntoIterator<Item = (&'a [FileId], &'a [(FileId, PageId, [u8; PAGE_SIZE])])>,
        verify_crc: bool,
    ) -> Result<(), DBError> {
        let mut open_files: BTreeMap<FileId, File> = BTreeMap::new();
        let mut sync_root_dir = false;
        let mut sync_partitions_dir = false;

        let mark_dir = |file_id: FileId, sync_root: &mut bool, sync_parts: &mut bool| {
            if file_id == CATALOG_FILE_ID {
                *sync_root = true;
            } else {
                *sync_parts = true;
            }
        };

        for (created_files, page_images) in batches {
            for &file_id in created_files {
                let path = self.partition_path(file_id);
                let file = OpenOptions::new().create(true).write(true).open(&path)?;
                mark_dir(file_id, &mut sync_root_dir, &mut sync_partitions_dir);
                open_files.entry(file_id).or_insert(file);
            }
            for &(file_id, page_id, ref data) in page_images {
                if verify_crc {
                    verify_page_crc(data)?;
                }
                let file = match open_files.entry(file_id) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let path = self.partition_path(file_id);
                        let existed = path.exists();
                        let file = OpenOptions::new().create(true).write(true).open(&path)?;
                        if !existed {
                            mark_dir(file_id, &mut sync_root_dir, &mut sync_partitions_dir);
                        }
                        entry.insert(file)
                    }
                };
                file.seek(SeekFrom::Start(page_offset(page_id)?))?;
                file.write_all(data)?;
            }
        }

        for file in open_files.values() {
            file.sync_all()?;
        }
        if sync_root_dir {
            sync_dir(&self.root)?;
        }
        if sync_partitions_dir {
            sync_dir(&self.root.join(PARTITIONS_DIR))?;
        }
        wal::truncate_and_sync(&self.wal_path)
    }

    fn replay_wal(&mut self) -> Result<(), DBError> {
        let txns = wal::recover_committed_transactions(&self.wal_path)?;
        if txns.is_empty() {
            return wal::truncate_and_sync(&self.wal_path);
        }

        let max_txn_id = txns.iter().map(|t| t.txn_id).max().unwrap_or(0);
        self.apply_wal_batches(
            txns.iter()
                .map(|t| (t.created_files.as_slice(), t.page_images.as_slice())),
            true,
        )?;
        self.next_txn_id = max_txn_id
            .checked_add(1)
            .ok_or_else(|| DBError::StorageError("wal txn_id overflow".into()))?;
        Ok(())
    }

    pub fn begin_txn(&self) -> PageTxn {
        PageTxn::new()
    }

    pub fn commit(&mut self, txn: PageTxn) -> Result<(), DBError> {
        if txn.is_empty() {
            return Ok(());
        }
        if txn.deleted_files.contains(&CATALOG_FILE_ID) {
            return Err(DBError::StorageError("cannot delete catalog file".into()));
        }

        let created_files: Vec<FileId> = txn
            .created_files
            .into_iter()
            .filter(|fid| !txn.deleted_files.contains(fid))
            .collect();

        let mut page_images = Vec::with_capacity(txn.dirty_pages.len());
        for ((file_id, page_id), data) in txn.dirty_pages {
            if txn.deleted_files.contains(&file_id) {
                continue;
            }
            verify_page_crc(&data)?;
            page_images.push((file_id, page_id, data));
        }

        if !created_files.is_empty() || !page_images.is_empty() {
            let txn_id = self.next_txn_id;
            self.next_txn_id = self
                .next_txn_id
                .checked_add(1)
                .ok_or_else(|| DBError::StorageError("wal txn_id overflow".into()))?;

            wal::append_transaction(&self.wal_path, txn_id, &created_files, &page_images)?;
            self.apply_wal_batches(
                std::iter::once((created_files.as_slice(), page_images.as_slice())),
                false,
            )?;
        }

        if !txn.deleted_files.is_empty() {
            let mut removed_any = false;
            for file_id in txn.deleted_files {
                removed_any |= remove_file_if_exists(&self.partition_path(file_id))?;
            }
            if removed_any {
                sync_dir(&self.root.join(PARTITIONS_DIR))?;
            }
        }

        Ok(())
    }

    pub fn read_page(&self, file_id: FileId, page_id: PageId) -> Result<[u8; PAGE_SIZE], DBError> {
        let mut file = File::open(self.partition_path(file_id))?;
        file.seek(SeekFrom::Start(page_offset(page_id)?))?;
        let mut buf = [0u8; PAGE_SIZE];
        match file.read_exact(&mut buf) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                return Err(DBError::Corrupted(format!(
                    "truncated page {page_id} in file {file_id}"
                )));
            }
            Err(err) => return Err(DBError::IO(err)),
        }
        verify_page_crc(&buf)?;
        Ok(buf)
    }

    pub fn file_exists(&self, file_id: FileId) -> bool {
        self.partition_path(file_id).is_file()
    }

    pub fn partition_path(&self, file_id: FileId) -> PathBuf {
        if file_id == CATALOG_FILE_ID {
            self.root.join(CATALOG_FILE)
        } else {
            self.root
                .join(PARTITIONS_DIR)
                .join(format!("{file_id:0SEGMENT_DIGITS$}.db"))
        }
    }

    pub fn wal_path(&self) -> PathBuf {
        self.wal_path.clone()
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn list_partition_files(&self) -> Result<Vec<FileId>, DBError> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(self.root.join(PARTITIONS_DIR))? {
            if let Some(file_id) = entry?.file_name().to_str().and_then(parse_partition_file_id) {
                ids.push(file_id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    pub fn gc_unreferenced_partitions(
        &mut self,
        live_file_ids: &BTreeSet<FileId>,
    ) -> Result<usize, DBError> {
        let mut removed = 0usize;
        for file_id in self.list_partition_files()? {
            if !live_file_ids.contains(&file_id)
                && remove_file_if_exists(&self.partition_path(file_id))?
            {
                removed += 1;
            }
        }
        if removed > 0 {
            sync_dir(&self.root.join(PARTITIONS_DIR))?;
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_refuses_foreign_artifacts_and_non_empty_unknown_root() {
        for artifact in FOREIGN_ARTIFACTS {
            let dir = tempfile::tempdir().unwrap();
            if artifact == "sstable" || artifact == "generations" {
                fs::create_dir(dir.path().join(artifact)).unwrap();
            } else {
                fs::write(dir.path().join(artifact), b"x").unwrap();
            }
            assert!(PagerStore::open(dir.path()).is_err());
        }

        let unknown = tempfile::tempdir().unwrap();
        fs::write(unknown.path().join("random.txt"), b"x").unwrap();
        assert!(PagerStore::open(unknown.path()).is_err());
    }

    #[test]
    fn open_replays_committed_wal_and_ignores_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let store = PagerStore::open(dir.path()).unwrap();
        assert!(store.file_exists(CATALOG_FILE_ID));
        let wal_path = store.wal_path();
        drop(store);

        let mut txn = PageTxn::new();
        PagedBTree::init_file(&mut txn, 9, 1).unwrap();
        let page0 = txn.dirty_pages[&(9, 0)];
        let page1 = txn.dirty_pages[&(9, 1)];
        let committed = wal::encode_transaction(10, &[9], &[(9, 0, page0), (9, 1, page1)]).unwrap();
        let uncommitted = wal::encode_transaction(11, &[10], &[(10, 0, page0)]).unwrap();
        let mut raw = committed;
        raw.extend_from_slice(&uncommitted[..uncommitted.len() - 5]);
        fs::write(&wal_path, raw).unwrap();

        let mut reopened = PagerStore::open(dir.path()).unwrap();
        assert!(reopened.file_exists(9));
        assert!(!reopened.file_exists(10));
        assert_eq!(reopened.list_partition_files().unwrap(), vec![9]);
        assert!(wal::recover_committed_transactions(&wal_path).unwrap().is_empty());
        assert_eq!(reopened.next_txn_id, 11);

        assert_eq!(reopened.gc_unreferenced_partitions(&BTreeSet::new()).unwrap(), 1);
        assert!(!reopened.file_exists(9));
    }

    #[test]
    fn exclusive_lock_rejects_second_open() {
        let dir = tempfile::tempdir().unwrap();
        let _first = PagerStore::open(dir.path()).unwrap();
        assert!(matches!(
            PagerStore::open(dir.path()),
            Err(DBError::StorageError(_))
        ));
    }
}
