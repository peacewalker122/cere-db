use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::DBError;
use crate::storage::checksum::{calculate_crc32, verify_crc32};

pub(crate) const FRAME_HEADER_SIZE: usize = 9;
pub(crate) const FRAME_CRC_SIZE: usize = 4;
pub(crate) const SEGMENT_DIGITS: usize = 20;
pub(crate) const ZERO_FILL_CHUNK: usize = 65536;

pub(crate) fn sync_dir(path: &Path) -> Result<(), DBError> {
    File::open(path)?.sync_all()?;
    Ok(())
}

pub(crate) fn sync_dir_if_exists(path: &Path) -> Result<(), DBError> {
    if path.exists() {
        sync_dir(path)?;
    }
    Ok(())
}

pub(crate) fn sync_parent_dir(path: &Path) -> Result<(), DBError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    sync_dir(parent)
}

pub(crate) fn atomic_write_file(
    dir: &Path,
    tmp_name: &str,
    target_name: &str,
    bytes: &[u8],
) -> Result<(), DBError> {
    let tmp_path = dir.join(tmp_name);
    let target_path = dir.join(target_name);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.flush()?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, &target_path)?;
    sync_dir(dir)
}

pub(crate) fn acquire_lock_file(path: &Path, locked_msg: &str) -> Result<File, DBError> {
    let lock_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)?;
    match lock_file.try_lock() {
        Ok(()) => Ok(lock_file),
        Err(fs::TryLockError::WouldBlock) => Err(DBError::StorageError(locked_msg.to_string())),
        Err(fs::TryLockError::Error(err)) => Err(DBError::IO(err)),
    }
}

pub(crate) fn write_zero_range(file: &mut File, start: u64, len: u64) -> std::io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    let zeros = vec![0u8; ZERO_FILL_CHUNK.min(len as usize)];
    file.seek(SeekFrom::Start(start))?;
    let mut remaining = len;
    while remaining > 0 {
        let chunk = (zeros.len() as u64).min(remaining) as usize;
        file.write_all(&zeros[..chunk])?;
        remaining -= chunk as u64;
    }
    Ok(())
}

pub(crate) fn sanitize_tail(
    wal_path: &Path,
    valid_end: u64,
    preallocate_enabled: bool,
) -> Result<(), DBError> {
    if !wal_path.exists() {
        return Ok(());
    }
    let file_len = fs::metadata(wal_path)?.len();
    if file_len <= valid_end {
        return Ok(());
    }
    if !preallocate_enabled {
        let file = OpenOptions::new().write(true).open(wal_path)?;
        file.set_len(valid_end)?;
        file.sync_all()?;
        return Ok(());
    }
    let mut has_nonzero = false;
    {
        let mut reader = File::open(wal_path)?;
        reader.seek(SeekFrom::Start(valid_end))?;
        let mut buf = vec![0u8; ZERO_FILL_CHUNK.min((file_len - valid_end) as usize)];
        loop {
            let read = reader.read(&mut buf)?;
            if read == 0 {
                break;
            }
            if buf[..read].iter().any(|&b| b != 0) {
                has_nonzero = true;
                break;
            }
        }
    }
    if has_nonzero {
        let mut writer = OpenOptions::new().write(true).open(wal_path)?;
        write_zero_range(&mut writer, valid_end, file_len - valid_end)?;
        writer.flush()?;
        writer.sync_all()?;
    }
    Ok(())
}

pub(crate) fn append_durable_bytes(
    wal_path: &Path,
    bytes: &[u8],
    overflow_msg: &str,
) -> Result<u64, DBError> {
    let existed = wal_path.exists();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .write(true)
        .open(wal_path)?;
    let prev_len = file.metadata()?.len();
    let write_result = (|| -> std::io::Result<()> {
        file.write_all(bytes)?;
        file.flush()?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_result {
        let _ = file.set_len(prev_len);
        let _ = file.sync_all();
        return Err(err.into());
    }
    if !existed {
        if let Some(parent) = wal_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_dir(parent)?;
        }
    }
    prev_len
        .checked_add(bytes.len() as u64)
        .ok_or_else(|| DBError::StorageError(overflow_msg.to_string()))
}

pub(crate) fn segment_path(dir: &Path, segment_id: u64, ext: &str) -> PathBuf {
    dir.join(format!("{segment_id:0SEGMENT_DIGITS$}{ext}"))
}

pub(crate) fn parse_fixed_digit_id(
    name: &str,
    prefix: &str,
    suffix: &str,
    digits: usize,
) -> Option<u64> {
    let stem = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
    if stem.len() != digits || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u64>().ok()
}

pub(crate) fn list_segments(
    dir: &Path,
    ext: &str,
    ignore: &[&str],
    label: &str,
) -> Result<Vec<u64>, DBError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            return Err(DBError::StorageError(format!(
                "non-UTF-8 entry in {label} directory: {}",
                entry.path().display()
            )));
        };
        if ignore.contains(&name_str) {
            continue;
        }
        let Some(id) = parse_fixed_digit_id(name_str, "", ext, SEGMENT_DIGITS) else {
            return Err(DBError::StorageError(format!(
                "unexpected file in {label} directory: {name_str}"
            )));
        };
        if !entry.file_type()?.is_file() {
            return Err(DBError::StorageError(format!(
                "{label} entry is not a regular file: {name_str}"
            )));
        }
        ids.push(id);
    }
    ids.sort_unstable();
    Ok(ids)
}

pub(crate) fn delete_segments_below(
    dir: &Path,
    ext: &str,
    ignore: &[&str],
    min_segment: u64,
    label: &str,
) -> Result<(), DBError> {
    let mut removed = false;
    for seg_id in list_segments(dir, ext, ignore, label)? {
        if seg_id < min_segment {
            let path = segment_path(dir, seg_id, ext);
            if path.exists() {
                fs::remove_file(path)?;
                removed = true;
            }
        }
    }
    if removed {
        sync_dir(dir)?;
    }
    Ok(())
}

pub(crate) struct WalSegmentWriter {
    segment_id: u64,
    file: File,
    write_offset: u64,
    allocated_len: u64,
    preallocate_enabled: bool,
    fsync_enabled: bool,
}

impl WalSegmentWriter {
    pub(crate) fn open(
        dir: &Path,
        segment_id: u64,
        ext: &str,
        write_offset: u64,
        segment_size: u64,
        preallocate_enabled: bool,
        fsync_enabled: bool,
    ) -> Result<Self, DBError> {
        let path = segment_path(dir, segment_id, ext);
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let current_len = file.metadata()?.len();
        let mut allocated_len = current_len;
        if preallocate_enabled && current_len < segment_size {
            write_zero_range(&mut file, current_len, segment_size - current_len)?;
            file.flush()?;
            file.sync_all()?;
            allocated_len = current_len.max(segment_size);
        }
        if !existed {
            sync_dir(dir)?;
        }
        file.seek(SeekFrom::Start(write_offset))?;
        Ok(Self {
            segment_id,
            file,
            write_offset,
            allocated_len,
            preallocate_enabled,
            fsync_enabled,
        })
    }

    pub(crate) fn segment_id(&self) -> u64 {
        self.segment_id
    }

    pub(crate) fn write_offset(&self) -> u64 {
        self.write_offset
    }

    pub(crate) fn sync_all(&self) -> Result<(), DBError> {
        self.file.sync_all()?;
        Ok(())
    }

    pub(crate) fn append_bytes(&mut self, bytes: &[u8], overflow_msg: &str) -> Result<u64, DBError> {
        let prev_offset = self.write_offset;
        let prev_allocated = self.allocated_len;
        let new_offset = prev_offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| DBError::StorageError(overflow_msg.to_string()))?;
        let extends_file = new_offset > prev_allocated;
        let write_result = (|| -> std::io::Result<()> {
            self.file.seek(SeekFrom::Start(prev_offset))?;
            self.file.write_all(bytes)?;
            if self.fsync_enabled {
                if self.preallocate_enabled && !extends_file {
                    self.file.sync_data()?;
                } else {
                    self.file.sync_all()?;
                }
            }
            Ok(())
        })();
        if let Err(err) = write_result {
            if self.preallocate_enabled {
                let zero_len = (bytes.len() as u64).min(prev_allocated.saturating_sub(prev_offset));
                let _ = write_zero_range(&mut self.file, prev_offset, zero_len);
                if extends_file {
                    let _ = self.file.set_len(prev_allocated);
                }
            } else {
                let _ = self.file.set_len(prev_offset);
            }
            let _ = self.file.sync_all();
            let _ = self.file.seek(SeekFrom::Start(prev_offset));
            return Err(err.into());
        }
        self.write_offset = new_offset;
        if extends_file {
            self.allocated_len = new_offset;
        }
        Ok(new_offset)
    }
}

pub(crate) fn encode_frame_with(
    out: &mut Vec<u8>,
    magic: &[u8; 4],
    kind: u8,
    payload_len: usize,
    overflow_msg: &str,
    write_payload: impl FnOnce(&mut Vec<u8>),
) -> Result<(), DBError> {
    let len_u32 = u32::try_from(payload_len)
        .map_err(|_| DBError::StorageError(overflow_msg.to_string()))?;
    let start = out.len();
    out.reserve(FRAME_HEADER_SIZE + payload_len + FRAME_CRC_SIZE);
    out.extend_from_slice(magic);
    out.push(kind);
    out.extend_from_slice(&len_u32.to_be_bytes());
    write_payload(out);
    let crc = calculate_crc32(&out[start..]);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(())
}

pub(crate) fn encode_frame(
    magic: &[u8; 4],
    kind: u8,
    payload: &[u8],
    overflow_msg: &str,
) -> Result<Vec<u8>, DBError> {
    let mut out = Vec::with_capacity(FRAME_HEADER_SIZE + payload.len() + FRAME_CRC_SIZE);
    encode_frame_with(&mut out, magic, kind, payload.len(), overflow_msg, |buf| {
        buf.extend_from_slice(payload);
    })?;
    Ok(out)
}

pub(crate) fn has_valid_frame_after(
    tail: &[u8],
    magic: &[u8; 4],
    accept: impl Fn(u8, usize) -> bool,
) -> bool {
    let min_frame_size = FRAME_HEADER_SIZE + FRAME_CRC_SIZE;
    if tail.len() < min_frame_size {
        return false;
    }
    for pos in 0..=tail.len() - min_frame_size {
        if &tail[pos..pos + 4] != magic {
            continue;
        }
        let kind = tail[pos + 4];
        let Ok(len_bytes) = tail[pos + 5..pos + 9].try_into() else {
            continue;
        };
        let payload_len = u32::from_be_bytes(len_bytes) as usize;
        if !accept(kind, payload_len) {
            continue;
        }
        let Some(body_end) = pos
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|v| v.checked_add(payload_len))
        else {
            continue;
        };
        let Some(frame_end) = body_end.checked_add(FRAME_CRC_SIZE) else {
            continue;
        };
        if frame_end > tail.len() {
            continue;
        }
        let Ok(crc_bytes) = tail[body_end..frame_end].try_into() else {
            continue;
        };
        if verify_crc32(&tail[pos..body_end], u32::from_be_bytes(crc_bytes)).is_ok() {
            return true;
        }
    }
    false
}

pub(crate) fn be_u32(bytes: &[u8], offset: usize) -> Result<u32, DBError> {
    Ok(u32::from_be_bytes(bytes[offset..offset + 4].try_into()?))
}

pub(crate) fn be_u64(bytes: &[u8], offset: usize) -> Result<u64, DBError> {
    Ok(u64::from_be_bytes(bytes[offset..offset + 8].try_into()?))
}

pub(crate) fn recover_segment_files<T>(
    dir: &Path,
    ext: &str,
    ignore: &[&str],
    min_segment: u64,
    label: &str,
    mut decode_segment: impl FnMut(u64, &[u8], bool) -> Result<(Vec<T>, u64), DBError>,
) -> Result<(Vec<T>, Option<u64>, u64), DBError> {
    let segments: Vec<u64> = list_segments(dir, ext, ignore, label)?
        .into_iter()
        .filter(|id| *id >= min_segment)
        .collect();
    let Some(&highest) = segments.last() else {
        return Ok((Vec::new(), None, 0));
    };
    let mut items = Vec::new();
    let mut highest_valid_end = 0u64;
    for (idx, seg_id) in segments.iter().copied().enumerate() {
        let is_final = idx + 1 == segments.len();
        let bytes = fs::read(segment_path(dir, seg_id, ext))?;
        let (mut recovered, valid_end) = decode_segment(seg_id, &bytes, is_final)?;
        if is_final {
            highest_valid_end = valid_end;
        }
        items.append(&mut recovered);
    }
    Ok((items, Some(highest), highest_valid_end))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_frames(
    bytes: &[u8],
    magic: &[u8; 4],
    allow_torn_tail: bool,
    skip_zero_tail: bool,
    label: &str,
    valid_header: impl Fn(u8, usize) -> bool,
    valid_later_frame: impl Fn(u8, usize) -> bool,
    mut on_frame: impl FnMut(u8, &[u8], usize) -> Result<(), DBError>,
) -> Result<usize, DBError> {
    let is_torn_tail = |off: usize| {
        allow_torn_tail && !has_valid_frame_after(&bytes[off..], magic, &valid_later_frame)
    };
    let mut offset = 0usize;
    while offset < bytes.len() {
        if skip_zero_tail && bytes[offset] == 0 && bytes[offset..].iter().all(|&b| b == 0) {
            break;
        }
        if bytes.len() - offset < FRAME_HEADER_SIZE {
            if allow_torn_tail {
                break;
            }
            return Err(DBError::Corrupted(format!(
                "truncated {label} header at offset {offset}"
            )));
        }
        let kind = bytes[offset + 4];
        let payload_len = usize::try_from(be_u32(bytes, offset + 5)?)
            .map_err(|_| DBError::Corrupted(format!("{label} frame length exceeds usize")))?;
        let bad_header = &bytes[offset..offset + 4] != magic || !valid_header(kind, payload_len);
        let body_end = offset
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|v| v.checked_add(payload_len));
        let frame_end = body_end.and_then(|v| v.checked_add(FRAME_CRC_SIZE));
        let (body_end, frame_end) = match (bad_header, body_end, frame_end) {
            (false, Some(b), Some(e)) if e <= bytes.len() => (b, e),
            _ if is_torn_tail(offset) => break,
            _ => {
                return Err(DBError::Corrupted(format!(
                    "corrupt {label} frame at offset {offset}"
                )));
            }
        };
        let expected_crc = be_u32(bytes, body_end)?;
        if verify_crc32(&bytes[offset..body_end], expected_crc).is_err() {
            if is_torn_tail(offset) {
                break;
            }
            return Err(DBError::Corrupted(format!(
                "{label} CRC mismatch at offset {offset}"
            )));
        }
        on_frame(kind, &bytes[offset + FRAME_HEADER_SIZE..body_end], frame_end)?;
        offset = frame_end;
    }
    Ok(offset)
}
