use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Bound;
use std::path::Path;

use crate::error::DBError;
use crate::storage::bloom::BloomFilterWrapper;
use crate::storage::footer::{FOOTER_SIZE, SSTableFooter};
use crate::storage::index::SparseIndexEntry;
use crate::storage::record::MemtableRecord;
use crate::storage::sstable_codec::SSTableCodec;
use crate::storage::writemanager::block::{Block, BlockBuilder, BlockBuilderState};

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
    let (bytes, _) = codec.serialize();

    let mut file = File::create(path)?;
    file.write_all(&bytes)?;
    file.flush()?;
    file.sync_all()?;
    sync_parent_dir(path)?;

    Ok(CfSSTableMeta {
        file_id,
        level,
        record_count: records.len(),
        smallest_key: records[0].0.clone(),
        largest_key: records[records.len() - 1].0.clone(),
    })
}

pub fn read_sections(
    path: &Path,
) -> Result<(SSTableFooter, Vec<SparseIndexEntry>, BloomFilterWrapper), DBError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len < FOOTER_SIZE {
        return Err(DBError::Corrupted(format!(
            "SSTable too short: {}",
            path.display()
        )));
    }
    let footer_start = file_len - FOOTER_SIZE;
    file.seek(SeekFrom::Start(footer_start))?;
    let footer = SSTableFooter::decode(&mut file)?;

    if footer.data_block_start != 0
        || footer.data_block_end != footer.index_block_start
        || footer.index_block_start > footer.index_block_end
        || footer.index_block_end != footer.bloom_block_start
        || footer.bloom_block_start > footer.bloom_block_end
        || footer.bloom_block_end != footer_start
    {
        return Err(DBError::Corrupted(format!(
            "invalid SSTable section layout: {}",
            path.display()
        )));
    }

    let index_len = usize::try_from(footer.index_block_end - footer.index_block_start)
        .map_err(|_| DBError::Corrupted("SSTable index section exceeds usize".to_string()))?;
    let mut index_bytes = vec![0u8; index_len];
    file.seek(SeekFrom::Start(footer.index_block_start))?;
    file.read_exact(&mut index_bytes)?;
    if crc32fast::hash(&index_bytes) != footer.index_checksum {
        return Err(DBError::Corrupted(format!(
            "SSTable index checksum mismatch: {}",
            path.display()
        )));
    }

    let mut index_cursor = Cursor::new(index_bytes.as_slice());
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
            "SSTable index trailing bytes: {}",
            path.display()
        )));
    }

    let bloom_len = usize::try_from(footer.bloom_block_end - footer.bloom_block_start)
        .map_err(|_| DBError::Corrupted("SSTable bloom section exceeds usize".to_string()))?;
    let mut bloom_bytes = vec![0u8; bloom_len];
    file.seek(SeekFrom::Start(footer.bloom_block_start))?;
    file.read_exact(&mut bloom_bytes)?;
    if crc32fast::hash(&bloom_bytes) != footer.bloom_checksum {
        return Err(DBError::Corrupted(format!(
            "SSTable bloom checksum mismatch: {}",
            path.display()
        )));
    }

    let mut bloom_cursor = Cursor::new(bloom_bytes.as_slice());
    let bloom = BloomFilterWrapper::decode(&mut bloom_cursor)?;
    if bloom_cursor.position() != bloom_bytes.len() as u64 {
        return Err(DBError::Corrupted(format!(
            "SSTable bloom trailing bytes: {}",
            path.display()
        )));
    }

    Ok((footer, index, bloom))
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
    if key < meta.smallest_key.as_slice() || key > meta.largest_key.as_slice() {
        return Ok(None);
    }
    let (footer, index, bloom) = read_sections(path)?;
    if !bloom.contains(key) {
        return Ok(None);
    }
    let mut file = File::open(path)?;
    let mut best: Option<MemtableRecord> = None;
    for entry in &index {
        if key < entry.first_key.as_slice() || key > entry.last_key.as_slice() {
            continue;
        }
        if entry.block_offset >= footer.data_block_end {
            return Err(DBError::Corrupted(format!(
                "SSTable block offset out of range: {}",
                path.display()
            )));
        }
        let block = Block::decode(&mut file, entry.block_offset)?;
        if let Some(records) = block.data {
            for record in records {
                if record.key.as_slice() == key
                    && best.as_ref().is_none_or(|cur| record.lsn >= cur.lsn)
                {
                    best = Some(record);
                }
            }
        }
    }
    Ok(best)
}

pub struct SstableRangeIter {
    file: Option<File>,
    data_block_end: u64,
    index: Vec<SparseIndexEntry>,
    next_block: usize,
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
    current_records: std::vec::IntoIter<MemtableRecord>,
    done: bool,
    path_display: String,
}

impl SstableRangeIter {
    pub fn open(
        path: &Path,
        meta: &CfSSTableMeta,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Self, DBError> {
        let owned_start = start.map(|b| b.to_vec());
        let owned_end = end.map(|b| b.to_vec());
        let path_display = path.display().to_string();
        if !ranges_overlap(start, end, &meta.smallest_key, &meta.largest_key) {
            return Ok(Self {
                file: None,
                data_block_end: 0,
                index: Vec::new(),
                next_block: 0,
                start: owned_start,
                end: owned_end,
                current_records: Vec::new().into_iter(),
                done: true,
                path_display,
            });
        }
        let (footer, index, _) = read_sections(path)?;
        let start_block = match start {
            Bound::Unbounded => 0,
            Bound::Included(s) => index.partition_point(|e| e.last_key.as_slice() < s),
            Bound::Excluded(s) => index.partition_point(|e| e.last_key.as_slice() <= s),
        };
        let done = start_block >= index.len();
        let file = if done { None } else { Some(File::open(path)?) };
        Ok(Self {
            file,
            data_block_end: footer.data_block_end,
            index,
            next_block: start_block,
            start: owned_start,
            end: owned_end,
            current_records: Vec::new().into_iter(),
            done,
            path_display,
        })
    }

    pub fn next_entry(&mut self) -> Result<Option<(Vec<u8>, MemtableRecord)>, DBError> {
        let start_ref = self.start.as_ref().map(|v| v.as_slice());
        let end_ref = self.end.as_ref().map(|v| v.as_slice());
        loop {
            while let Some(record) = self.current_records.next() {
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
                    let key = record.key.clone();
                    return Ok(Some((key, record)));
                }
            }
            if self.done || self.next_block >= self.index.len() {
                self.done = true;
                return Ok(None);
            }
            let entry = &self.index[self.next_block];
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
            if entry.block_offset >= self.data_block_end {
                return Err(DBError::Corrupted(format!(
                    "SSTable block offset out of range: {}",
                    self.path_display
                )));
            }
            let Some(file) = self.file.as_mut() else {
                self.done = true;
                return Ok(None);
            };
            let block = Block::decode(file, entry.block_offset)?;
            self.next_block += 1;
            if let Some(records) = block.data {
                self.current_records = records.into_iter();
            }
        }
    }
}

pub fn scan_sstable(
    path: &Path,
    meta: &CfSSTableMeta,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
) -> Result<Vec<(Vec<u8>, MemtableRecord)>, DBError> {
    if !ranges_overlap(start, end, &meta.smallest_key, &meta.largest_key) {
        return Ok(Vec::new());
    }
    let (footer, index, _) = read_sections(path)?;
    let mut file = File::open(path)?;
    let mut out = Vec::new();
    for entry in &index {
        if !ranges_overlap(start, end, &entry.first_key, &entry.last_key) {
            continue;
        }
        if entry.block_offset >= footer.data_block_end {
            return Err(DBError::Corrupted(format!(
                "SSTable block offset out of range: {}",
                path.display()
            )));
        }
        let block = Block::decode(&mut file, entry.block_offset)?;
        if let Some(records) = block.data {
            for record in records {
                if key_in_bounds(&record.key, start, end) {
                    let key = record.key.clone();
                    out.push((key, record));
                }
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
