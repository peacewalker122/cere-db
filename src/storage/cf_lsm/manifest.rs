use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::DBError;
use crate::storage::cf_lsm::CfId;
use crate::storage::cf_lsm::sstable::CfSSTableMeta;
use crate::storage::checksum::{calculate_crc32, verify_crc32};

const MANIFEST_MAGIC: &[u8; 8] = b"CERECFMA";
const MANIFEST_VERSION: u32 = 1;
const MANIFEST_FILE: &str = "MANIFEST";
const MANIFEST_TEMP_FILE: &str = "MANIFEST.tmp";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CfManifest {
    pub cf_id: CfId,
    pub flushed_seq: u64,
    pub levels: BTreeMap<u32, Vec<CfSSTableMeta>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestData {
    pub version: u32,
    pub next_sstable_file_id: u64,
    pub committed_sequence: u64,
    pub replay_start_segment: u64,
    pub active_wal_segment: u64,
    pub dropped_cfs: BTreeMap<CfId, u64>,
    pub column_families: BTreeMap<CfId, CfManifest>,
}

impl ManifestData {
    pub fn new(initial_cf_id: CfId) -> Self {
        let mut column_families = BTreeMap::new();
        column_families.insert(
            initial_cf_id,
            CfManifest {
                cf_id: initial_cf_id,
                flushed_seq: 0,
                levels: BTreeMap::new(),
            },
        );
        Self {
            version: MANIFEST_VERSION,
            next_sstable_file_id: 1,
            committed_sequence: 0,
            replay_start_segment: 0,
            active_wal_segment: 0,
            dropped_cfs: BTreeMap::new(),
            column_families,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, DBError> {
        let mut out = Vec::new();
        out.extend_from_slice(MANIFEST_MAGIC);
        out.extend_from_slice(&self.version.to_be_bytes());
        out.extend_from_slice(&self.next_sstable_file_id.to_be_bytes());
        out.extend_from_slice(&self.committed_sequence.to_be_bytes());
        out.extend_from_slice(&self.replay_start_segment.to_be_bytes());
        out.extend_from_slice(&self.active_wal_segment.to_be_bytes());

        let dropped_count = u32::try_from(self.dropped_cfs.len())
            .map_err(|_| DBError::StorageError("dropped CF count overflow".to_string()))?;
        out.extend_from_slice(&dropped_count.to_be_bytes());
        for (cf_id, drop_seg) in &self.dropped_cfs {
            out.extend_from_slice(&cf_id.to_be_bytes());
            out.extend_from_slice(&drop_seg.to_be_bytes());
        }

        let cf_count = u32::try_from(self.column_families.len())
            .map_err(|_| DBError::StorageError("CF count overflow".to_string()))?;
        out.extend_from_slice(&cf_count.to_be_bytes());
        for cf in self.column_families.values() {
            out.extend_from_slice(&cf.cf_id.to_be_bytes());
            out.extend_from_slice(&cf.flushed_seq.to_be_bytes());
            let level_count = u32::try_from(cf.levels.len())
                .map_err(|_| DBError::StorageError("level count overflow".to_string()))?;
            out.extend_from_slice(&level_count.to_be_bytes());
            for (level, files) in &cf.levels {
                out.extend_from_slice(&level.to_be_bytes());
                let file_count = u32::try_from(files.len())
                    .map_err(|_| DBError::StorageError("SSTable count overflow".to_string()))?;
                out.extend_from_slice(&file_count.to_be_bytes());
                for meta in files {
                    out.extend_from_slice(&meta.file_id.to_be_bytes());
                    out.extend_from_slice(&meta.level.to_be_bytes());
                    out.extend_from_slice(&(meta.record_count as u64).to_be_bytes());
                    push_bytes(&mut out, &meta.smallest_key)?;
                    push_bytes(&mut out, &meta.largest_key)?;
                }
            }
        }

        let checksum = calculate_crc32(&out);
        out.extend_from_slice(&checksum.to_be_bytes());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DBError> {
        if bytes.len() < 4 {
            return Err(DBError::Corrupted("CF-LSM manifest truncated".to_string()));
        }
        let body = &bytes[..bytes.len() - 4];
        let crc_bytes: [u8; 4] = bytes[bytes.len() - 4..].try_into()?;
        verify_crc32(body, u32::from_be_bytes(crc_bytes))?;

        let mut reader = ByteReader::new(body);
        let magic = reader.read_exact(8)?;
        if magic != MANIFEST_MAGIC {
            return Err(DBError::Corrupted("invalid CF-LSM manifest magic".to_string()));
        }
        let version = reader.read_u32()?;
        if version != MANIFEST_VERSION {
            return Err(DBError::Corrupted(format!(
                "unsupported CF-LSM manifest version {version}"
            )));
        }
        let next_sstable_file_id = reader.read_u64()?;
        let committed_sequence = reader.read_u64()?;
        let replay_start_segment = reader.read_u64()?;
        let active_wal_segment = reader.read_u64()?;

        let dropped_count = reader.read_u32()? as usize;
        let mut dropped_cfs = BTreeMap::new();
        for _ in 0..dropped_count {
            let cf_id = reader.read_u64()?;
            let drop_seg = reader.read_u64()?;
            dropped_cfs.insert(cf_id, drop_seg);
        }

        let cf_count = reader.read_u32()? as usize;
        let mut column_families = BTreeMap::new();
        for _ in 0..cf_count {
            let cf_id = reader.read_u64()?;
            let flushed_seq = reader.read_u64()?;
            let level_count = reader.read_u32()? as usize;
            let mut levels = BTreeMap::new();
            for _ in 0..level_count {
                let level = reader.read_u32()?;
                let file_count = reader.read_u32()? as usize;
                let mut files = Vec::with_capacity(file_count.min(1024));
                for _ in 0..file_count {
                    let file_id = reader.read_u64()?;
                    let meta_level = reader.read_u32()?;
                    if meta_level != level {
                        return Err(DBError::Corrupted(
                            "CF-LSM manifest SSTable level mismatch".to_string(),
                        ));
                    }
                    let record_count = usize::try_from(reader.read_u64()?).map_err(|_| {
                        DBError::Corrupted("SSTable record_count exceeds usize".to_string())
                    })?;
                    let smallest_key = reader.read_bytes()?;
                    let largest_key = reader.read_bytes()?;
                    files.push(CfSSTableMeta {
                        file_id,
                        level: meta_level,
                        record_count,
                        smallest_key,
                        largest_key,
                    });
                }
                if !files.is_empty() {
                    levels.insert(level, files);
                }
            }
            if column_families
                .insert(
                    cf_id,
                    CfManifest {
                        cf_id,
                        flushed_seq,
                        levels,
                    },
                )
                .is_some()
            {
                return Err(DBError::Corrupted(format!(
                    "duplicate CF {cf_id} in manifest"
                )));
            }
        }

        if !reader.is_eof() {
            return Err(DBError::Corrupted(
                "trailing bytes in CF-LSM manifest".to_string(),
            ));
        }

        Ok(Self {
            version,
            next_sstable_file_id,
            committed_sequence,
            replay_start_segment,
            active_wal_segment,
            dropped_cfs,
            column_families,
        })
    }
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), DBError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| DBError::StorageError("manifest byte field overflow".to_string()))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

struct ByteReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> ByteReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], DBError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| DBError::Corrupted("manifest offset overflow".to_string()))?;
        let slice = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| DBError::Corrupted("CF-LSM manifest truncated".to_string()))?;
        self.offset = end;
        Ok(slice)
    }

    fn read_u32(&mut self) -> Result<u32, DBError> {
        let raw: [u8; 4] = self.read_exact(4)?.try_into()?;
        Ok(u32::from_be_bytes(raw))
    }

    fn read_u64(&mut self) -> Result<u64, DBError> {
        let raw: [u8; 8] = self.read_exact(8)?.try_into()?;
        Ok(u64::from_be_bytes(raw))
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, DBError> {
        let len = self.read_u32()? as usize;
        Ok(self.read_exact(len)?.to_vec())
    }

    fn is_eof(&self) -> bool {
        self.offset == self.bytes.len()
    }
}

pub fn manifest_path(root: &Path) -> PathBuf {
    root.join(MANIFEST_FILE)
}

pub fn manifest_temp_path(root: &Path) -> PathBuf {
    root.join(MANIFEST_TEMP_FILE)
}

pub fn save_manifest_atomic(root: &Path, data: &ManifestData) -> Result<(), DBError> {
    let encoded = data.encode()?;
    let tmp = manifest_temp_path(root);
    let target = manifest_path(root);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(&encoded)?;
        file.flush()?;
        file.sync_all()?;
    }
    fs::rename(&tmp, &target)?;
    File::open(root)?.sync_all()?;
    Ok(())
}

pub fn load_manifest(root: &Path) -> Result<Option<ManifestData>, DBError> {
    let path = manifest_path(root);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    ManifestData::decode(&bytes).map(Some)
}
