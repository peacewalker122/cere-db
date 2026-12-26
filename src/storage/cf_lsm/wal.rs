use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::DBError;
use crate::storage::cf_lsm::CfId;
use crate::storage::checksum::{calculate_crc32, verify_crc32};

const WAL_MAGIC: &[u8; 4] = b"CFWL";
const FRAME_HEADER_SIZE: usize = 4 + 1 + 4;
const FRAME_CRC_SIZE: usize = 4;
const SEGMENT_DIGITS: usize = 20;

const KIND_TXN_BEGIN: u8 = 1;
const KIND_CREATE_CF: u8 = 2;
const KIND_DROP_CF: u8 = 3;
const KIND_PUT: u8 = 4;
const KIND_DELETE: u8 = 5;
const KIND_TXN_COMMIT: u8 = 6;

const TXN_BEGIN_PAYLOAD_LEN: usize = 8;
const CF_OP_PAYLOAD_LEN: usize = 16;
const TXN_COMMIT_PAYLOAD_LEN: usize = 12;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    CreateCf {
        cf_id: CfId,
    },
    DropCf {
        cf_id: CfId,
    },
    Put {
        cf_id: CfId,
        seq: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        cf_id: CfId,
        seq: u64,
        key: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedCfWalTxn {
    pub segment_id: u64,
    pub txn_id: u64,
    pub ops: Vec<WalOp>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredWal {
    pub txns: Vec<CommittedCfWalTxn>,
    pub highest_segment: u64,
    pub highest_segment_valid_end: u64,
}

const ZERO_FILL_CHUNK: usize = 65536;

pub struct ActiveWalFile {
    segment_id: u64,
    file: File,
    write_offset: u64,
    allocated_len: u64,
}

fn write_zero_range(file: &mut File, start: u64, len: u64) -> std::io::Result<()> {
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

impl ActiveWalFile {
    pub fn open_preallocated(
        wal_dir: &Path,
        segment_id: u64,
        write_offset: u64,
        segment_size: u64,
    ) -> Result<Self, DBError> {
        let path = segment_path(wal_dir, segment_id);
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let current_len = file.metadata()?.len();
        if current_len < segment_size {
            write_zero_range(&mut file, current_len, segment_size - current_len)?;
            file.flush()?;
            file.sync_all()?;
        }
        if !existed {
            File::open(wal_dir)?.sync_all()?;
        }
        file.seek(SeekFrom::Start(write_offset))?;
        Ok(Self {
            segment_id,
            file,
            write_offset,
            allocated_len: current_len.max(segment_size),
        })
    }

    pub fn segment_id(&self) -> u64 {
        self.segment_id
    }

    pub fn append_transaction(&mut self, txn_id: u64, ops: &[WalOp]) -> Result<u64, DBError> {
        let bytes = encode_transaction(txn_id, ops)?;
        let prev_offset = self.write_offset;
        let prev_allocated = self.allocated_len;
        let new_offset = prev_offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| DBError::StorageError("CF-LSM WAL file size overflow".to_string()))?;
        let extends_file = new_offset > prev_allocated;
        let write_result = (|| -> std::io::Result<()> {
            self.file.seek(SeekFrom::Start(prev_offset))?;
            self.file.write_all(&bytes)?;
            if extends_file {
                self.file.sync_all()?;
            } else {
                self.file.sync_data()?;
            }
            Ok(())
        })();
        if let Err(err) = write_result {
            let zero_len = (bytes.len() as u64).min(prev_allocated.saturating_sub(prev_offset));
            let _ = write_zero_range(&mut self.file, prev_offset, zero_len);
            if extends_file {
                let _ = self.file.set_len(prev_allocated);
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

pub fn sanitize_tail(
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

enum DecodedFrame {
    TxnBegin { txn_id: u64 },
    Op { txn_id: u64, op: WalOp },
    TxnCommit { txn_id: u64, record_count: u32 },
}

struct PendingTxn {
    txn_id: u64,
    ops: Vec<WalOp>,
}

pub fn segment_path(wal_dir: &Path, segment_id: u64) -> PathBuf {
    wal_dir.join(format!("{segment_id:0SEGMENT_DIGITS$}.log"))
}

pub fn parse_segment_id(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".log")?;
    if stem.len() != SEGMENT_DIGITS || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u64>().ok()
}

pub fn list_wal_segments(wal_dir: &Path) -> Result<Vec<u64>, DBError> {
    if !wal_dir.exists() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in fs::read_dir(wal_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            return Err(DBError::StorageError(format!(
                "non-UTF-8 entry in WAL directory: {}",
                entry.path().display()
            )));
        };
        let Some(id) = parse_segment_id(name_str) else {
            return Err(DBError::StorageError(format!(
                "unexpected file in WAL directory: {name_str}"
            )));
        };
        if !entry.file_type()?.is_file() {
            return Err(DBError::StorageError(format!(
                "WAL entry is not a regular file: {name_str}"
            )));
        }
        ids.push(id);
    }
    ids.sort_unstable();
    Ok(ids)
}

fn encode_raw_frame(kind: u8, payload: &[u8]) -> Result<Vec<u8>, DBError> {
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| DBError::StorageError("CF-LSM WAL frame payload overflow".to_string()))?;
    let mut out = Vec::with_capacity(FRAME_HEADER_SIZE + payload.len() + FRAME_CRC_SIZE);
    out.extend_from_slice(WAL_MAGIC);
    out.push(kind);
    out.extend_from_slice(&payload_len.to_be_bytes());
    out.extend_from_slice(payload);
    let crc = calculate_crc32(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

pub fn encode_transaction(txn_id: u64, ops: &[WalOp]) -> Result<Vec<u8>, DBError> {
    let record_count = u32::try_from(ops.len())
        .map_err(|_| DBError::StorageError("CF-LSM WAL record count overflow".to_string()))?;
    let mut out = Vec::new();
    out.extend_from_slice(&encode_raw_frame(KIND_TXN_BEGIN, &txn_id.to_be_bytes())?);
    for op in ops {
        match op {
            WalOp::CreateCf { cf_id } => {
                let mut payload = Vec::with_capacity(CF_OP_PAYLOAD_LEN);
                payload.extend_from_slice(&txn_id.to_be_bytes());
                payload.extend_from_slice(&cf_id.to_be_bytes());
                out.extend_from_slice(&encode_raw_frame(KIND_CREATE_CF, &payload)?);
            }
            WalOp::DropCf { cf_id } => {
                let mut payload = Vec::with_capacity(CF_OP_PAYLOAD_LEN);
                payload.extend_from_slice(&txn_id.to_be_bytes());
                payload.extend_from_slice(&cf_id.to_be_bytes());
                out.extend_from_slice(&encode_raw_frame(KIND_DROP_CF, &payload)?);
            }
            WalOp::Put {
                cf_id,
                seq,
                key,
                value,
            } => {
                let key_len = u32::try_from(key.len()).map_err(|_| {
                    DBError::StorageError("CF-LSM WAL key length overflow".to_string())
                })?;
                let value_len = u32::try_from(value.len()).map_err(|_| {
                    DBError::StorageError("CF-LSM WAL value length overflow".to_string())
                })?;
                let mut payload = Vec::with_capacity(32 + key.len() + value.len());
                payload.extend_from_slice(&txn_id.to_be_bytes());
                payload.extend_from_slice(&cf_id.to_be_bytes());
                payload.extend_from_slice(&seq.to_be_bytes());
                payload.extend_from_slice(&key_len.to_be_bytes());
                payload.extend_from_slice(&value_len.to_be_bytes());
                payload.extend_from_slice(key);
                payload.extend_from_slice(value);
                out.extend_from_slice(&encode_raw_frame(KIND_PUT, &payload)?);
            }
            WalOp::Delete { cf_id, seq, key } => {
                let key_len = u32::try_from(key.len()).map_err(|_| {
                    DBError::StorageError("CF-LSM WAL key length overflow".to_string())
                })?;
                let mut payload = Vec::with_capacity(28 + key.len());
                payload.extend_from_slice(&txn_id.to_be_bytes());
                payload.extend_from_slice(&cf_id.to_be_bytes());
                payload.extend_from_slice(&seq.to_be_bytes());
                payload.extend_from_slice(&key_len.to_be_bytes());
                payload.extend_from_slice(key);
                out.extend_from_slice(&encode_raw_frame(KIND_DELETE, &payload)?);
            }
        }
    }
    let mut commit_payload = Vec::with_capacity(TXN_COMMIT_PAYLOAD_LEN);
    commit_payload.extend_from_slice(&txn_id.to_be_bytes());
    commit_payload.extend_from_slice(&record_count.to_be_bytes());
    out.extend_from_slice(&encode_raw_frame(KIND_TXN_COMMIT, &commit_payload)?);
    Ok(out)
}

pub fn append_transaction(
    wal_path: &Path,
    txn_id: u64,
    ops: &[WalOp],
) -> Result<u64, DBError> {
    let existed = wal_path.exists();
    let bytes = encode_transaction(txn_id, ops)?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .write(true)
        .open(wal_path)?;
    let prev_len = file.metadata()?.len();
    let write_result = (|| -> std::io::Result<()> {
        file.write_all(&bytes)?;
        file.flush()?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_result {
        let _ = file.set_len(prev_len);
        let _ = file.sync_all();
        return Err(err.into());
    }
    if !existed
        && let Some(parent) = wal_path.parent().filter(|p| !p.as_os_str().is_empty())
    {
        File::open(parent)?.sync_all()?;
    }
    prev_len
        .checked_add(bytes.len() as u64)
        .ok_or_else(|| DBError::StorageError("CF-LSM WAL file size overflow".to_string()))
}

fn has_valid_commit_after(tail: &[u8]) -> bool {
    let commit_frame_size = FRAME_HEADER_SIZE + TXN_COMMIT_PAYLOAD_LEN + FRAME_CRC_SIZE;
    let body_len = FRAME_HEADER_SIZE + TXN_COMMIT_PAYLOAD_LEN;
    if tail.len() < commit_frame_size {
        return false;
    }
    for pos in 0..=tail.len() - commit_frame_size {
        if &tail[pos..pos + 4] != WAL_MAGIC || tail[pos + 4] != KIND_TXN_COMMIT {
            continue;
        }
        let Ok(len_bytes) = tail[pos + 5..pos + 9].try_into() else {
            continue;
        };
        if u32::from_be_bytes(len_bytes) as usize != TXN_COMMIT_PAYLOAD_LEN {
            continue;
        }
        let Ok(crc_bytes) = tail[pos + body_len..pos + commit_frame_size].try_into() else {
            continue;
        };
        if verify_crc32(&tail[pos..pos + body_len], u32::from_be_bytes(crc_bytes)).is_ok() {
            return true;
        }
    }
    false
}

fn decode_frame(kind: u8, payload: &[u8]) -> Result<DecodedFrame, DBError> {
    match kind {
        KIND_TXN_BEGIN => {
            if payload.len() != TXN_BEGIN_PAYLOAD_LEN {
                return Err(DBError::Corrupted("invalid TXN_BEGIN length".to_string()));
            }
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            Ok(DecodedFrame::TxnBegin { txn_id })
        }
        KIND_CREATE_CF => {
            if payload.len() != CF_OP_PAYLOAD_LEN {
                return Err(DBError::Corrupted("invalid CREATE_CF length".to_string()));
            }
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let cf_id = u64::from_be_bytes(payload[8..16].try_into()?);
            Ok(DecodedFrame::Op {
                txn_id,
                op: WalOp::CreateCf { cf_id },
            })
        }
        KIND_DROP_CF => {
            if payload.len() != CF_OP_PAYLOAD_LEN {
                return Err(DBError::Corrupted("invalid DROP_CF length".to_string()));
            }
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let cf_id = u64::from_be_bytes(payload[8..16].try_into()?);
            Ok(DecodedFrame::Op {
                txn_id,
                op: WalOp::DropCf { cf_id },
            })
        }
        KIND_PUT => {
            if payload.len() < 32 {
                return Err(DBError::Corrupted("truncated PUT frame".to_string()));
            }
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let cf_id = u64::from_be_bytes(payload[8..16].try_into()?);
            let seq = u64::from_be_bytes(payload[16..24].try_into()?);
            let key_len = u32::from_be_bytes(payload[24..28].try_into()?) as usize;
            let value_len = u32::from_be_bytes(payload[28..32].try_into()?) as usize;
            let expected = 32usize
                .checked_add(key_len)
                .and_then(|v| v.checked_add(value_len))
                .ok_or_else(|| DBError::Corrupted("PUT frame size overflow".to_string()))?;
            if payload.len() != expected {
                return Err(DBError::Corrupted("PUT frame length mismatch".to_string()));
            }
            let key = payload[32..32 + key_len].to_vec();
            let value = payload[32 + key_len..expected].to_vec();
            Ok(DecodedFrame::Op {
                txn_id,
                op: WalOp::Put {
                    cf_id,
                    seq,
                    key,
                    value,
                },
            })
        }
        KIND_DELETE => {
            if payload.len() < 28 {
                return Err(DBError::Corrupted("truncated DELETE frame".to_string()));
            }
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let cf_id = u64::from_be_bytes(payload[8..16].try_into()?);
            let seq = u64::from_be_bytes(payload[16..24].try_into()?);
            let key_len = u32::from_be_bytes(payload[24..28].try_into()?) as usize;
            let expected = 28usize
                .checked_add(key_len)
                .ok_or_else(|| DBError::Corrupted("DELETE frame size overflow".to_string()))?;
            if payload.len() != expected {
                return Err(DBError::Corrupted("DELETE frame length mismatch".to_string()));
            }
            let key = payload[28..expected].to_vec();
            Ok(DecodedFrame::Op {
                txn_id,
                op: WalOp::Delete { cf_id, seq, key },
            })
        }
        KIND_TXN_COMMIT => {
            if payload.len() != TXN_COMMIT_PAYLOAD_LEN {
                return Err(DBError::Corrupted("invalid TXN_COMMIT length".to_string()));
            }
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let record_count = u32::from_be_bytes(payload[8..12].try_into()?);
            Ok(DecodedFrame::TxnCommit {
                txn_id,
                record_count,
            })
        }
        other => Err(DBError::Corrupted(format!(
            "unknown CF-LSM WAL frame kind {other}"
        ))),
    }
}

fn recover_segment_bytes(
    segment_id: u64,
    bytes: &[u8],
    allow_torn_tail: bool,
) -> Result<(Vec<CommittedCfWalTxn>, u64), DBError> {
    let mut committed = Vec::new();
    let mut pending: Option<PendingTxn> = None;
    let mut offset = 0usize;
    let mut last_committed_offset = 0usize;

    while offset < bytes.len() {
        if bytes[offset] == 0 && bytes[offset..].iter().all(|&b| b == 0) {
            break;
        }
        let remaining = bytes.len() - offset;
        if remaining < FRAME_HEADER_SIZE {
            if allow_torn_tail {
                break;
            }
            return Err(DBError::Corrupted(format!(
                "truncated WAL header in segment {segment_id}"
            )));
        }
        let magic = &bytes[offset..offset + 4];
        let kind = bytes[offset + 4];
        let payload_len = usize::try_from(u32::from_be_bytes(
            bytes[offset + 5..offset + 9].try_into()?,
        ))
        .map_err(|_| DBError::Corrupted("WAL frame length exceeds usize".to_string()))?;
        let bad_header = magic != WAL_MAGIC || !(1..=6).contains(&kind);
        let body_end = offset
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|v| v.checked_add(payload_len));
        let frame_end = body_end.and_then(|v| v.checked_add(FRAME_CRC_SIZE));
        let (body_end, frame_end) = match (bad_header, body_end, frame_end) {
            (false, Some(b), Some(e)) if e <= bytes.len() => (b, e),
            _ => {
                if allow_torn_tail && !has_valid_commit_after(&bytes[offset..]) {
                    break;
                }
                return Err(DBError::Corrupted(format!(
                    "corrupt WAL frame in segment {segment_id} at offset {offset}"
                )));
            }
        };
        let expected_crc = u32::from_be_bytes(bytes[body_end..frame_end].try_into()?);
        if verify_crc32(&bytes[offset..body_end], expected_crc).is_err() {
            if allow_torn_tail && !has_valid_commit_after(&bytes[offset..]) {
                break;
            }
            return Err(DBError::Corrupted(format!(
                "WAL CRC mismatch in segment {segment_id} at offset {offset}"
            )));
        }
        let frame = decode_frame(kind, &bytes[offset + FRAME_HEADER_SIZE..body_end])?;
        offset = frame_end;

        match frame {
            DecodedFrame::TxnBegin { txn_id } => {
                if pending.is_some() {
                    return Err(DBError::Corrupted(format!(
                        "nested WAL TxnBegin for txn_id {txn_id}"
                    )));
                }
                pending = Some(PendingTxn {
                    txn_id,
                    ops: Vec::new(),
                });
            }
            DecodedFrame::Op { txn_id, op } => {
                let active = pending.as_mut().ok_or_else(|| {
                    DBError::Corrupted(format!("WAL op without TxnBegin for txn_id {txn_id}"))
                })?;
                if active.txn_id != txn_id {
                    return Err(DBError::Corrupted(format!(
                        "WAL op txn_id mismatch: expected {}, got {txn_id}",
                        active.txn_id
                    )));
                }
                active.ops.push(op);
            }
            DecodedFrame::TxnCommit {
                txn_id,
                record_count,
            } => {
                let active = pending.take().ok_or_else(|| {
                    DBError::Corrupted(format!("WAL TxnCommit without TxnBegin for txn_id {txn_id}"))
                })?;
                if active.txn_id != txn_id {
                    return Err(DBError::Corrupted(format!(
                        "WAL TxnCommit txn_id mismatch: expected {}, got {txn_id}",
                        active.txn_id
                    )));
                }
                if usize::try_from(record_count).ok() != Some(active.ops.len()) {
                    return Err(DBError::Corrupted(format!(
                        "WAL txn {txn_id} record_count mismatch: expected {record_count}, got {}",
                        active.ops.len()
                    )));
                }
                committed.push(CommittedCfWalTxn {
                    segment_id,
                    txn_id: active.txn_id,
                    ops: active.ops,
                });
                last_committed_offset = offset;
            }
        }
    }

    if !allow_torn_tail && pending.is_some() {
        return Err(DBError::Corrupted(format!(
            "uncommitted WAL transaction in non-final segment {segment_id}"
        )));
    }

    Ok((committed, last_committed_offset as u64))
}

pub fn recover_segments(
    wal_dir: &Path,
    replay_start_segment: u64,
) -> Result<RecoveredWal, DBError> {
    let segments: Vec<u64> = list_wal_segments(wal_dir)?
        .into_iter()
        .filter(|id| *id >= replay_start_segment)
        .collect();
    let Some(&highest) = segments.last() else {
        return Ok(RecoveredWal {
            txns: Vec::new(),
            highest_segment: replay_start_segment,
            highest_segment_valid_end: 0,
        });
    };
    let mut txns = Vec::new();
    let mut highest_segment_valid_end = 0u64;
    for (idx, seg_id) in segments.iter().copied().enumerate() {
        let is_final = idx + 1 == segments.len();
        let bytes = fs::read(segment_path(wal_dir, seg_id))?;
        let (mut recovered, valid_end) = recover_segment_bytes(seg_id, &bytes, is_final)?;
        if is_final {
            highest_segment_valid_end = valid_end;
        }
        txns.append(&mut recovered);
    }
    Ok(RecoveredWal {
        txns,
        highest_segment: highest,
        highest_segment_valid_end,
    })
}
