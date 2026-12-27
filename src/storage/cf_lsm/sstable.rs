use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Bound;
use std::path::Path;

use std::sync::Arc;

use crate::error::DBError;
use crate::storage::bloom::BloomFilterWrapper;
use crate::storage::cf_lsm::CfId;
use crate::storage::cf_lsm::cache::{
    BlockCacheKey, CachedSstableMeta, NoopBlockCache, SstableBlockCache, estimate_meta_bytes,
    estimate_records_bytes,
};
use crate::storage::checksum::verify_crc32;
use crate::storage::footer::{FOOTER_SIZE, SSTableFooter};
use crate::storage::index::SparseIndexEntry;
use crate::storage::record::MemtableRecord;
use crate::storage::sstable_codec::SSTableCodec;
use crate::storage::writemanager::block::{Block, BlockBuilder, BlockBuilderState};

pub type WrittenCachePayload = (Arc<CachedSstableMeta>, Vec<(u64, Arc<[MemtableRecord]>)>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CfSSTableMeta {
    pub file_id: u64,
    pub level: u32,
    pub record_count: usize,
    pub smallest_key: Vec<u8>,
    pub largest_key: Vec<u8>,
}

fn sync_parent_dir(path: &Path) -> Result<(), DBError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()?;
    Ok(())
}

pub fn write_sstable(
    path: &Path,
    file_id: u64,
    level: u32,
    records: &[(Vec<u8>, MemtableRecord)],
    bloom_fp_rate: f64,
) -> Result<CfSSTableMeta, DBError> {
    let (meta, _) = write_sstable_with_cache(path, file_id, level, records, bloom_fp_rate, false)?;
    Ok(meta)
}

pub fn write_sstable_with_cache(
    path: &Path,
    file_id: u64,
    level: u32,
    records: &[(Vec<u8>, MemtableRecord)],
    bloom_fp_rate: f64,
    capture_cache: bool,
) -> Result<(CfSSTableMeta, Option<WrittenCachePayload>), DBError> {
    if records.is_empty() {
        return Err(DBError::StorageError(
            "cannot write empty CF SSTable".to_string(),
        ));
    }
    for pair in records.windows(2) {
        if pair[0].0 >= pair[1].0 {
            return Err(DBError::StorageError(
                "CF SSTable records must be strictly sorted by key".to_string(),
            ));
        }
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }

    let mut builder = BlockBuilder::new(0);
    let mut blocks = Vec::new();
    let mut bloom = BloomFilterWrapper::with_rate(records.len().max(1), bloom_fp_rate);

    for (key, record) in records {
        bloom.insert(key);
        let owned = MemtableRecord {
            record_type: record.record_type,
            lsn: record.lsn,
            key: key.clone(),
            value: record.value.clone(),
        };
        match builder.add_record(key, &owned) {
            BlockBuilderState::EnoughSpace => {}
            BlockBuilderState::Full(block, _) => {
                blocks.push(block);
                if matches!(builder.add_record(key, &owned), BlockBuilderState::Full(_, _)) {
                    return Err(DBError::StorageError(
                        "single record could not be placed in empty block".to_string(),
                    ));
                }
            }
        }
    }
    if let Some((block, _)) = builder.build() {
        blocks.push(block);
    }

    let codec = SSTableCodec::new(blocks, Vec::new(), bloom);
    let (bytes, footer) = codec.serialize();

    let mut file = File::create(path)?;
    file.write_all(&bytes)?;
    file.flush()?;
    file.sync_all()?;
    sync_parent_dir(path)?;

    let meta = CfSSTableMeta {
        file_id,
        level,
        record_count: records.len(),
        smallest_key: records[0].0.clone(),
        largest_key: records[records.len() - 1].0.clone(),
    };

    if !capture_cache {
        return Ok((meta, None));
    }

    let index_start = usize::try_from(footer.index_block_start)
        .map_err(|_| DBError::Corrupted("SSTable index offset exceeds usize".to_string()))?;
    let index_end = usize::try_from(footer.index_block_end)
        .map_err(|_| DBError::Corrupted("SSTable index offset exceeds usize".to_string()))?;
    let index = decode_index_section(&bytes[index_start..index_end], &path.display().to_string())?;
    let mut cached_blocks = Vec::with_capacity(codec.blocks.len().min(index.len()));
    for (block, entry) in codec.blocks.into_iter().zip(index.iter()) {
        if let Some(block_records) = block.data {
            cached_blocks.push((entry.block_offset, Arc::from(block_records)));
        }
    }
    let read_file = Arc::new(File::open(path)?);
    let index_arc: Arc<[SparseIndexEntry]> = Arc::from(index);
    let bloom_arc = Arc::new(codec.bloom);
    let estimated_bytes = estimate_meta_bytes(&index_arc, &bloom_arc);
    let cached_meta = Arc::new(CachedSstableMeta {
        footer,
        index: index_arc,
        bloom: bloom_arc,
        file: read_file,
        estimated_bytes,
    });
    Ok((meta, Some((cached_meta, cached_blocks))))
}

fn decode_index_section(
    index_bytes: &[u8],
    path_display: &str,
) -> Result<Vec<SparseIndexEntry>, DBError> {
    let mut index_cursor = Cursor::new(index_bytes);
    let mut count_buf = [0u8; 8];
    index_cursor.read_exact(&mut count_buf)?;
    let entry_count = usize::try_from(u64::from_be_bytes(count_buf))
        .map_err(|_| DBError::Corrupted("SSTable index count exceeds usize".to_string()))?;
    let mut index = Vec::with_capacity(entry_count.min(4096));
    for _ in 0..entry_count {
        index.push(SparseIndexEntry::decode(&mut index_cursor)?);
    }
    if index_cursor.position() != index_bytes.len() as u64 {
        return Err(DBError::Corrupted(format!(
            "SSTable index trailing bytes: {path_display}"
        )));
    }
    Ok(index)
}

fn read_sections_from_file(
    file: &mut File,
    path_display: &str,
) -> Result<(SSTableFooter, Vec<SparseIndexEntry>, BloomFilterWrapper), DBError> {
    let file_len = file.metadata()?.len();
    if file_len < FOOTER_SIZE {
        return Err(DBError::Corrupted(format!(
            "SSTable too short: {path_display}"
        )));
    }
    let footer_start = file_len - FOOTER_SIZE;
    file.seek(SeekFrom::Start(footer_start))?;
    let footer = SSTableFooter::decode(&mut *file)?;

    if footer.data_block_start != 0
        || footer.data_block_end != footer.index_block_start
        || footer.index_block_start > footer.index_block_end
        || footer.index_block_end != footer.bloom_block_start
        || footer.bloom_block_start > footer.bloom_block_end
        || footer.bloom_block_end != footer_start
    {
        return Err(DBError::Corrupted(format!(
            "invalid SSTable section layout: {path_display}"
        )));
    }

    let index_len = usize::try_from(footer.index_block_end - footer.index_block_start)
        .map_err(|_| DBError::Corrupted("SSTable index section exceeds usize".to_string()))?;
    let mut index_bytes = vec![0u8; index_len];
    file.seek(SeekFrom::Start(footer.index_block_start))?;
    file.read_exact(&mut index_bytes)?;
    if crc32fast::hash(&index_bytes) != footer.index_checksum {
        return Err(DBError::Corrupted(format!(
            "SSTable index checksum mismatch: {path_display}"
        )));
    }
    let index = decode_index_section(&index_bytes, path_display)?;

    let bloom_len = usize::try_from(footer.bloom_block_end - footer.bloom_block_start)
        .map_err(|_| DBError::Corrupted("SSTable bloom section exceeds usize".to_string()))?;
    let mut bloom_bytes = vec![0u8; bloom_len];
    file.seek(SeekFrom::Start(footer.bloom_block_start))?;
    file.read_exact(&mut bloom_bytes)?;
    if crc32fast::hash(&bloom_bytes) != footer.bloom_checksum {
        return Err(DBError::Corrupted(format!(
            "SSTable bloom checksum mismatch: {path_display}"
        )));
    }

    let mut bloom_cursor = Cursor::new(bloom_bytes.as_slice());
    let bloom = BloomFilterWrapper::decode(&mut bloom_cursor)?;
    if bloom_cursor.position() != bloom_bytes.len() as u64 {
        return Err(DBError::Corrupted(format!(
            "SSTable bloom trailing bytes: {path_display}"
        )));
    }

    Ok((footer, index, bloom))
}

pub fn read_sections(
    path: &Path,
) -> Result<(SSTableFooter, Vec<SparseIndexEntry>, BloomFilterWrapper), DBError> {
    let mut file = File::open(path)?;
    let path_display = path.display().to_string();
    read_sections_from_file(&mut file, &path_display)
}

#[cfg(unix)]
fn read_exact_at_checked(
    file: &File,
    buf: &mut [u8],
    offset: &mut u64,
    limit: u64,
    path_display: &str,
) -> Result<(), DBError> {
    use std::os::unix::fs::FileExt;

    let end = offset
        .checked_add(buf.len() as u64)
        .ok_or_else(|| DBError::Corrupted(format!("SSTable block offset overflow: {path_display}")))?;
    if end > limit {
        return Err(DBError::Corrupted(format!(
            "SSTable block extends past data section: {path_display}"
        )));
    }
    file.read_exact_at(buf, *offset)?;
    *offset = end;
    Ok(())
}

#[cfg(unix)]
pub fn decode_block_at(
    file: &File,
    offset: u64,
    data_block_end: u64,
    path_display: &str,
) -> Result<Vec<MemtableRecord>, DBError> {
    if offset >= data_block_end {
        return Err(DBError::Corrupted(format!(
            "SSTable block offset out of range: {path_display}"
        )));
    }
    let mut pos = offset;
    let mut len_buf = [0u8; 4];

    read_exact_at_checked(file, &mut len_buf, &mut pos, data_block_end, path_display)?;
    let first_key_len = u32::from_be_bytes(len_buf) as usize;
    let mut first_key = vec![0u8; first_key_len];
    read_exact_at_checked(file, &mut first_key, &mut pos, data_block_end, path_display)?;

    read_exact_at_checked(file, &mut len_buf, &mut pos, data_block_end, path_display)?;
    let last_key_len = u32::from_be_bytes(len_buf) as usize;
    let mut last_key = vec![0u8; last_key_len];
    read_exact_at_checked(file, &mut last_key, &mut pos, data_block_end, path_display)?;

    read_exact_at_checked(file, &mut len_buf, &mut pos, data_block_end, path_display)?;
    let record_count = u32::from_be_bytes(len_buf);

    read_exact_at_checked(file, &mut len_buf, &mut pos, data_block_end, path_display)?;
    let data_size = u32::from_be_bytes(len_buf) as usize;

    let mut record_bytes = vec![0u8; data_size];
    read_exact_at_checked(file, &mut record_bytes, &mut pos, data_block_end, path_display)?;

    let mut checksum_buf = [0u8; 4];
    read_exact_at_checked(file, &mut checksum_buf, &mut pos, data_block_end, path_display)?;
    let stored_checksum = u32::from_be_bytes(checksum_buf);

    let mut block_data = Vec::with_capacity(16 + first_key.len() + last_key.len() + record_bytes.len());
    block_data.extend_from_slice(&(first_key_len as u32).to_be_bytes());
    block_data.extend_from_slice(&first_key);
    block_data.extend_from_slice(&(last_key_len as u32).to_be_bytes());
    block_data.extend_from_slice(&last_key);
    block_data.extend_from_slice(&record_count.to_be_bytes());
    block_data.extend_from_slice(&(data_size as u32).to_be_bytes());
    block_data.extend_from_slice(&record_bytes);

    verify_crc32(&block_data, stored_checksum)?;

    let mut cursor = Cursor::new(record_bytes);
    let mut records = Vec::with_capacity((record_count as usize).min(4096));
    for _ in 0..record_count {
        records.push(MemtableRecord::decode(&mut cursor)?);
    }
    Ok(records)
}

#[cfg(not(unix))]
pub fn decode_block_at(
    file: &File,
    offset: u64,
    data_block_end: u64,
    path_display: &str,
) -> Result<Vec<MemtableRecord>, DBError> {
    if offset >= data_block_end {
        return Err(DBError::Corrupted(format!(
            "SSTable block offset out of range: {path_display}"
        )));
    }
    let mut cloned = file.try_clone()?;
    let block = Block::decode(&mut cloned, offset)?;
    Ok(block.data.unwrap_or_default())
}

pub fn read_meta_cached(
    path: &Path,
    cf_id: CfId,
    file_id: u64,
    cache: &dyn SstableBlockCache,
) -> Result<Arc<CachedSstableMeta>, DBError> {
    if let Some(meta) = cache.get_meta(cf_id, file_id) {
        return Ok(meta);
    }
    let mut file = File::open(path)?;
    let path_display = path.display().to_string();
    let (footer, index, bloom) = read_sections_from_file(&mut file, &path_display)?;
    let index_arc: Arc<[SparseIndexEntry]> = Arc::from(index);
    let bloom_arc = Arc::new(bloom);
    let estimated_bytes = estimate_meta_bytes(&index_arc, &bloom_arc);
    let meta = Arc::new(CachedSstableMeta {
        footer,
        index: index_arc,
        bloom: bloom_arc,
        file: Arc::new(file),
        estimated_bytes,
    });
    cache.insert_meta(cf_id, file_id, Arc::clone(&meta));
    Ok(meta)
}

pub fn read_block_cached(
    path: &Path,
    cf_id: CfId,
    file_id: u64,
    block_offset: u64,
    meta: &CachedSstableMeta,
    cache: &dyn SstableBlockCache,
) -> Result<Arc<[MemtableRecord]>, DBError> {
    let key = BlockCacheKey {
        cf_id,
        file_id,
        block_offset,
    };
    if let Some(records) = cache.get_block(key) {
        return Ok(records);
    }
    let path_display = path.display().to_string();
    let decoded = decode_block_at(&meta.file, block_offset, meta.footer.data_block_end, &path_display)?;
    let records: Arc<[MemtableRecord]> = Arc::from(decoded);
    let estimated_bytes = estimate_records_bytes(&records);
    cache.insert_block(key, Arc::clone(&records), estimated_bytes);
    Ok(records)
}

fn ranges_overlap(
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    first: &[u8],
    last: &[u8],
) -> bool {
    match start {
        Bound::Included(s) if last < s => return false,
        Bound::Excluded(s) if last <= s => return false,
        _ => {}
    }
    match end {
        Bound::Included(e) if first > e => return false,
        Bound::Excluded(e) if first >= e => return false,
        _ => {}
    }
    true
}

fn key_in_bounds(key: &[u8], start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
    let start_ok = match start {
        Bound::Included(s) => key >= s,
        Bound::Excluded(s) => key > s,
        Bound::Unbounded => true,
    };
    let end_ok = match end {
        Bound::Included(e) => key <= e,
        Bound::Excluded(e) => key < e,
        Bound::Unbounded => true,
    };
    start_ok && end_ok
}

pub fn get_from_sstable(
    path: &Path,
    meta: &CfSSTableMeta,
    key: &[u8],
) -> Result<Option<MemtableRecord>, DBError> {
    get_from_sstable_cached(path, 0, meta, key, &NoopBlockCache)
}

pub fn get_from_sstable_cached(
    path: &Path,
    cf_id: CfId,
    meta: &CfSSTableMeta,
    key: &[u8],
    cache: &dyn SstableBlockCache,
) -> Result<Option<MemtableRecord>, DBError> {
    if key < meta.smallest_key.as_slice() || key > meta.largest_key.as_slice() {
        return Ok(None);
    }
    let cached_meta = read_meta_cached(path, cf_id, meta.file_id, cache)?;
    if !cached_meta.bloom.contains(key) {
        return Ok(None);
    }
    let mut best: Option<MemtableRecord> = None;
    for entry in cached_meta.index.iter() {
        if key < entry.first_key.as_slice() || key > entry.last_key.as_slice() {
            continue;
        }
        let records = read_block_cached(
            path,
            cf_id,
            meta.file_id,
            entry.block_offset,
            &cached_meta,
            cache,
        )?;
        for record in records.iter() {
            if record.key.as_slice() == key
                && best.as_ref().is_none_or(|cur| record.lsn >= cur.lsn)
            {
                best = Some(record.clone());
            }
        }
    }
    Ok(best)
}

pub struct SstableRangeIter {
    path: std::path::PathBuf,
    cf_id: CfId,
    file_id: u64,
    cache: Arc<dyn SstableBlockCache>,
    meta: Option<Arc<CachedSstableMeta>>,
    next_block: usize,
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
    records: Arc<[MemtableRecord]>,
    record_idx: usize,
    done: bool,
}

impl SstableRangeIter {
    pub fn open(
        path: &Path,
        meta: &CfSSTableMeta,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Self, DBError> {
        Self::open_cached(path, 0, meta, start, end, Arc::new(NoopBlockCache))
    }

    pub fn open_cached(
        path: &Path,
        cf_id: CfId,
        meta: &CfSSTableMeta,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        cache: Arc<dyn SstableBlockCache>,
    ) -> Result<Self, DBError> {
        let owned_start = start.map(|b| b.to_vec());
        let owned_end = end.map(|b| b.to_vec());
        if !ranges_overlap(start, end, &meta.smallest_key, &meta.largest_key) {
            return Ok(Self {
                path: path.to_path_buf(),
                cf_id,
                file_id: meta.file_id,
                cache,
                meta: None,
                next_block: 0,
                start: owned_start,
                end: owned_end,
                records: Arc::from([]),
                record_idx: 0,
                done: true,
            });
        }
        let cached_meta = read_meta_cached(path, cf_id, meta.file_id, cache.as_ref())?;
        let start_block = match start {
            Bound::Unbounded => 0,
            Bound::Included(s) => cached_meta.index.partition_point(|e| e.last_key.as_slice() < s),
            Bound::Excluded(s) => cached_meta.index.partition_point(|e| e.last_key.as_slice() <= s),
        };
        let done = start_block >= cached_meta.index.len();
        Ok(Self {
            path: path.to_path_buf(),
            cf_id,
            file_id: meta.file_id,
            cache,
            meta: if done { None } else { Some(cached_meta) },
            next_block: start_block,
            start: owned_start,
            end: owned_end,
            records: Arc::from([]),
            record_idx: 0,
            done,
        })
    }

    pub fn next_entry(&mut self) -> Result<Option<(Vec<u8>, MemtableRecord)>, DBError> {
        let start_ref = self.start.as_ref().map(|v| v.as_slice());
        let end_ref = self.end.as_ref().map(|v| v.as_slice());
        loop {
            while self.record_idx < self.records.len() {
                let record = &self.records[self.record_idx];
                self.record_idx += 1;
                match end_ref {
                    Bound::Included(e) if record.key.as_slice() > e => {
                        self.done = true;
                        return Ok(None);
                    }
                    Bound::Excluded(e) if record.key.as_slice() >= e => {
                        self.done = true;
                        return Ok(None);
                    }
                    _ => {}
                }
                if key_in_bounds(&record.key, start_ref, end_ref) {
                    return Ok(Some((record.key.clone(), record.clone())));
                }
            }
            let Some(meta) = self.meta.as_ref() else {
                self.done = true;
                return Ok(None);
            };
            if self.done || self.next_block >= meta.index.len() {
                self.done = true;
                return Ok(None);
            }
            let entry = &meta.index[self.next_block];
            match end_ref {
                Bound::Included(e) if entry.first_key.as_slice() > e => {
                    self.done = true;
                    return Ok(None);
                }
                Bound::Excluded(e) if entry.first_key.as_slice() >= e => {
                    self.done = true;
                    return Ok(None);
                }
                _ => {}
            }
            let records = read_block_cached(
                &self.path,
                self.cf_id,
                self.file_id,
                entry.block_offset,
                meta,
                self.cache.as_ref(),
            )?;
            self.next_block += 1;
            self.records = records;
            self.record_idx = 0;
        }
    }
}

pub fn scan_sstable(
    path: &Path,
    meta: &CfSSTableMeta,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
) -> Result<Vec<(Vec<u8>, MemtableRecord)>, DBError> {
    scan_sstable_cached(path, 0, meta, start, end, &NoopBlockCache)
}

pub fn scan_sstable_cached(
    path: &Path,
    cf_id: CfId,
    meta: &CfSSTableMeta,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    cache: &dyn SstableBlockCache,
) -> Result<Vec<(Vec<u8>, MemtableRecord)>, DBError> {
    if !ranges_overlap(start, end, &meta.smallest_key, &meta.largest_key) {
        return Ok(Vec::new());
    }
    let cached_meta = read_meta_cached(path, cf_id, meta.file_id, cache)?;
    let mut out = Vec::new();
    for entry in cached_meta.index.iter() {
        if !ranges_overlap(start, end, &entry.first_key, &entry.last_key) {
            continue;
        }
        let records = read_block_cached(
            path,
            cf_id,
            meta.file_id,
            entry.block_offset,
            &cached_meta,
            cache,
        )?;
        for record in records.iter() {
            if key_in_bounds(&record.key, start, end) {
                out.push((record.key.clone(), record.clone()));
            }
        }
    }
    Ok(out)
}

pub fn read_all_records(path: &Path) -> Result<Vec<(Vec<u8>, MemtableRecord)>, DBError> {
    let (footer, index, _) = read_sections(path)?;
    let mut file = File::open(path)?;
    let mut out = Vec::new();
    for entry in &index {
        if entry.block_offset >= footer.data_block_end {
            return Err(DBError::Corrupted(format!(
                "SSTable block offset out of range: {}",
                path.display()
            )));
        }
        let block = Block::decode(&mut file, entry.block_offset)?;
        if let Some(records) = block.data {
            for record in records {
                let key = record.key.clone();
                out.push((key, record));
            }
        }
    }
    Ok(out)
}

pub fn verify_sstable(path: &Path, meta: &CfSSTableMeta) -> Result<(), DBError> {
    let (footer, index, bloom) = read_sections(path)?;
    if index.is_empty() {
        return Err(DBError::Corrupted(format!(
            "SSTable has empty sparse index: {}",
            path.display()
        )));
    }
    let mut file = File::open(path)?;
    let mut total_records = 0usize;
    let mut prev_key: Option<Vec<u8>> = None;
    let mut first_key: Option<Vec<u8>> = None;
    let mut last_key: Option<Vec<u8>> = None;

    for entry in &index {
        if entry.block_offset >= footer.data_block_end {
            return Err(DBError::Corrupted(format!(
                "SSTable block offset out of range: {}",
                path.display()
            )));
        }
        let block = Block::decode(&mut file, entry.block_offset)?;
        let records = block.data.ok_or_else(|| {
            DBError::Corrupted(format!("SSTable block missing records: {}", path.display()))
        })?;
        if records.is_empty()
            || records.len() != entry.record_count as usize
            || block.first_key != entry.first_key
            || block.last_key != entry.last_key
        {
            return Err(DBError::Corrupted(format!(
                "SSTable block metadata mismatch: {}",
                path.display()
            )));
        }
        if records[0].key != entry.first_key || records[records.len() - 1].key != entry.last_key {
            return Err(DBError::Corrupted(format!(
                "SSTable block boundary mismatch: {}",
                path.display()
            )));
        }
        for record in records {
            if let Some(prev) = &prev_key
                && prev >= &record.key
            {
                return Err(DBError::Corrupted(format!(
                    "SSTable keys not strictly sorted: {}",
                    path.display()
                )));
            }
            if !bloom.contains(&record.key) {
                return Err(DBError::Corrupted(format!(
                    "SSTable bloom filter missing key: {}",
                    path.display()
                )));
            }
            if first_key.is_none() {
                first_key = Some(record.key.clone());
            }
            last_key = Some(record.key.clone());
            prev_key = Some(record.key);
            total_records = total_records.checked_add(1).ok_or_else(|| {
                DBError::Corrupted("SSTable record count overflow".to_string())
            })?;
        }
    }

    if total_records != meta.record_count
        || first_key.as_deref() != Some(meta.smallest_key.as_slice())
        || last_key.as_deref() != Some(meta.largest_key.as_slice())
    {
        return Err(DBError::Corrupted(format!(
            "SSTable manifest metadata mismatch: {}",
            path.display()
        )));
    }
    Ok(())
}

pub fn merge_records_newest(
    inputs: Vec<(Vec<u8>, MemtableRecord)>,
) -> Vec<(Vec<u8>, MemtableRecord)> {
    let mut merged: BTreeMap<Vec<u8>, MemtableRecord> = BTreeMap::new();
    for (key, record) in inputs {
        match merged.get(&key) {
            Some(existing) if existing.lsn > record.lsn => {}
            _ => {
                merged.insert(key, record);
            }
        }
    }
    merged.into_iter().collect()
}
