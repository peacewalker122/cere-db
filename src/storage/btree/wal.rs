use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::error::DBError;
use crate::storage::btree::{FileId, PAGE_SIZE, PageId};
use crate::storage::checksum::{calculate_crc32, verify_crc32};

const WAL_MAGIC: &[u8; 4] = b"CWAL";
const FRAME_HEADER_SIZE: usize = 4 + 1 + 4;
const FRAME_CRC_SIZE: usize = 4;

const KIND_TXN_BEGIN: u8 = 1;
const KIND_FILE_CREATE: u8 = 2;
const KIND_PAGE_IMAGE: u8 = 3;
const KIND_TXN_COMMIT: u8 = 4;

const TXN_BEGIN_PAYLOAD_LEN: usize = 8;
const FILE_CREATE_PAYLOAD_LEN: usize = 16;
const PAGE_IMAGE_PAYLOAD_LEN: usize = 24 + PAGE_SIZE;
const TXN_COMMIT_PAYLOAD_LEN: usize = 12;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalFrame {
    TxnBegin {
        txn_id: u64,
    },
    FileCreate {
        txn_id: u64,
        file_id: FileId,
    },
    PageImage {
        txn_id: u64,
        file_id: FileId,
        page_id: PageId,
        data: [u8; PAGE_SIZE],
    },
    TxnCommit {
        txn_id: u64,
        record_count: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedWalTxn {
    pub txn_id: u64,
    pub created_files: Vec<FileId>,
    pub page_images: Vec<(FileId, PageId, [u8; PAGE_SIZE])>,
}

struct PendingWalTxn {
    txn_id: u64,
    created_files: Vec<FileId>,
    page_images: Vec<(FileId, PageId, [u8; PAGE_SIZE])>,
}

fn expected_payload_len(kind: u8) -> Option<usize> {
    match kind {
        KIND_TXN_BEGIN => Some(TXN_BEGIN_PAYLOAD_LEN),
        KIND_FILE_CREATE => Some(FILE_CREATE_PAYLOAD_LEN),
        KIND_PAGE_IMAGE => Some(PAGE_IMAGE_PAYLOAD_LEN),
        KIND_TXN_COMMIT => Some(TXN_COMMIT_PAYLOAD_LEN),
        _ => None,
    }
}

pub fn encode_frame(frame: &WalFrame) -> Result<Vec<u8>, DBError> {
    let (kind, payload_len) = match frame {
        WalFrame::TxnBegin { .. } => (KIND_TXN_BEGIN, TXN_BEGIN_PAYLOAD_LEN),
        WalFrame::FileCreate { .. } => (KIND_FILE_CREATE, FILE_CREATE_PAYLOAD_LEN),
        WalFrame::PageImage { .. } => (KIND_PAGE_IMAGE, PAGE_IMAGE_PAYLOAD_LEN),
        WalFrame::TxnCommit { .. } => (KIND_TXN_COMMIT, TXN_COMMIT_PAYLOAD_LEN),
    };
    let mut out = Vec::with_capacity(FRAME_HEADER_SIZE + payload_len + FRAME_CRC_SIZE);
    out.extend_from_slice(WAL_MAGIC);
    out.push(kind);
    let len_u32 = u32::try_from(payload_len)
        .map_err(|_| DBError::StorageError("wal payload length overflow".into()))?;
    out.extend_from_slice(&len_u32.to_be_bytes());
    match frame {
        WalFrame::TxnBegin { txn_id } => {
            out.extend_from_slice(&txn_id.to_be_bytes());
        }
        WalFrame::FileCreate { txn_id, file_id } => {
            out.extend_from_slice(&txn_id.to_be_bytes());
            out.extend_from_slice(&file_id.to_be_bytes());
        }
        WalFrame::PageImage {
            txn_id,
            file_id,
            page_id,
            data,
        } => {
            out.extend_from_slice(&txn_id.to_be_bytes());
            out.extend_from_slice(&file_id.to_be_bytes());
            out.extend_from_slice(&page_id.to_be_bytes());
            out.extend_from_slice(data);
        }
        WalFrame::TxnCommit {
            txn_id,
            record_count,
        } => {
            out.extend_from_slice(&txn_id.to_be_bytes());
            out.extend_from_slice(&record_count.to_be_bytes());
        }
    }
    let crc = calculate_crc32(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

pub fn encode_transaction(
    txn_id: u64,
    created_files: &[FileId],
    page_images: &[(FileId, PageId, [u8; PAGE_SIZE])],
) -> Result<Vec<u8>, DBError> {
    let record_count = created_files
        .len()
        .checked_add(page_images.len())
        .ok_or_else(|| DBError::StorageError("wal record count overflow".into()))?;
    let record_count_u32 = u32::try_from(record_count)
        .map_err(|_| DBError::StorageError("wal record count exceeds u32".into()))?;
    let estimated = created_files.len() * (FRAME_HEADER_SIZE + FILE_CREATE_PAYLOAD_LEN + FRAME_CRC_SIZE)
        + page_images.len() * (FRAME_HEADER_SIZE + PAGE_IMAGE_PAYLOAD_LEN + FRAME_CRC_SIZE)
        + 64;
    let mut bytes = Vec::with_capacity(estimated);
    bytes.extend_from_slice(&encode_frame(&WalFrame::TxnBegin { txn_id })?);
    for &file_id in created_files {
        bytes.extend_from_slice(&encode_frame(&WalFrame::FileCreate { txn_id, file_id })?);
    }
    for &(file_id, page_id, data) in page_images {
        bytes.extend_from_slice(&encode_frame(&WalFrame::PageImage {
            txn_id,
            file_id,
            page_id,
            data,
        })?);
    }
    bytes.extend_from_slice(&encode_frame(&WalFrame::TxnCommit {
        txn_id,
        record_count: record_count_u32,
    })?);
    Ok(bytes)
}

pub fn append_transaction(
    wal_path: &Path,
    txn_id: u64,
    created_files: &[FileId],
    page_images: &[(FileId, PageId, [u8; PAGE_SIZE])],
) -> Result<(), DBError> {
    let existed = wal_path.exists();
    let bytes = encode_transaction(txn_id, created_files, page_images)?;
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
    if !existed {
        if let Some(parent) = wal_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            File::open(parent)?.sync_all()?;
        }
    }
    Ok(())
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
        let expected_crc = u32::from_be_bytes(crc_bytes);
        if verify_crc32(&tail[pos..pos + body_len], expected_crc).is_ok() {
            return true;
        }
    }
    false
}

fn decode_frame(kind: u8, payload: &[u8]) -> Result<WalFrame, DBError> {
    match kind {
        KIND_TXN_BEGIN => {
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            Ok(WalFrame::TxnBegin { txn_id })
        }
        KIND_FILE_CREATE => {
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let file_id = u64::from_be_bytes(payload[8..16].try_into()?);
            Ok(WalFrame::FileCreate { txn_id, file_id })
        }
        KIND_PAGE_IMAGE => {
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let file_id = u64::from_be_bytes(payload[8..16].try_into()?);
            let page_id = u64::from_be_bytes(payload[16..24].try_into()?);
            let data: [u8; PAGE_SIZE] = payload[24..24 + PAGE_SIZE].try_into()?;
            Ok(WalFrame::PageImage {
                txn_id,
                file_id,
                page_id,
                data,
            })
        }
        KIND_TXN_COMMIT => {
            let txn_id = u64::from_be_bytes(payload[0..8].try_into()?);
            let record_count = u32::from_be_bytes(payload[8..12].try_into()?);
            Ok(WalFrame::TxnCommit {
                txn_id,
                record_count,
            })
        }
        other => Err(DBError::Corrupted(format!("unknown wal frame kind {other}"))),
    }
}

pub fn recover_committed_transactions(wal_path: &Path) -> Result<Vec<CommittedWalTxn>, DBError> {
    if !wal_path.exists() {
        return Ok(Vec::new());
    }
    let bytes = std::fs::read(wal_path)?;
    let mut committed = Vec::new();
    let mut pending: Option<PendingWalTxn> = None;
    let mut offset = 0usize;

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        if remaining < FRAME_HEADER_SIZE {
            break;
        }
        let magic = &bytes[offset..offset + 4];
        let kind = bytes[offset + 4];
        let payload_len = usize::try_from(u32::from_be_bytes(
            bytes[offset + 5..offset + 9].try_into()?,
        ))
        .map_err(|_| DBError::Corrupted("wal frame length exceeds usize".into()))?;
        if magic != WAL_MAGIC || expected_payload_len(kind) != Some(payload_len) {
            if has_valid_commit_after(&bytes[offset..]) {
                return Err(DBError::Corrupted(
                    "corrupt wal frame precedes committed transaction".into(),
                ));
            }
            break;
        }
        let frame_body_end = match offset
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|v| v.checked_add(payload_len))
        {
            Some(end) => end,
            None => {
                if has_valid_commit_after(&bytes[offset..]) {
                    return Err(DBError::Corrupted(
                        "corrupt wal frame precedes committed transaction".into(),
                    ));
                }
                break;
            }
        };
        let frame_end = match frame_body_end.checked_add(FRAME_CRC_SIZE) {
            Some(end) if end <= bytes.len() => end,
            _ => {
                if has_valid_commit_after(&bytes[offset..]) {
                    return Err(DBError::Corrupted(
                        "corrupt wal frame precedes committed transaction".into(),
                    ));
                }
                break;
            }
        };
        let expected_crc = u32::from_be_bytes(bytes[frame_body_end..frame_end].try_into()?);
        if verify_crc32(&bytes[offset..frame_body_end], expected_crc).is_err() {
            if has_valid_commit_after(&bytes[offset..]) {
                return Err(DBError::Corrupted(
                    "corrupt wal frame precedes committed transaction".into(),
                ));
            }
            break;
        }
        let frame = decode_frame(kind, &bytes[offset + FRAME_HEADER_SIZE..frame_body_end])?;
        offset = frame_end;

        match frame {
            WalFrame::TxnBegin { txn_id } => {
                if pending.is_some() {
                    return Err(DBError::Corrupted(format!(
                        "nested txn begin for txn_id {txn_id}"
                    )));
                }
                pending = Some(PendingWalTxn {
                    txn_id,
                    created_files: Vec::new(),
                    page_images: Vec::new(),
                });
            }
            WalFrame::FileCreate { txn_id, file_id } => {
                let active = pending.as_mut().ok_or_else(|| {
                    DBError::Corrupted(format!("file create without txn begin for txn_id {txn_id}"))
                })?;
                if active.txn_id != txn_id {
                    return Err(DBError::Corrupted(format!(
                        "file create txn_id mismatch: expected {}, got {txn_id}",
                        active.txn_id
                    )));
                }
                active.created_files.push(file_id);
            }
            WalFrame::PageImage {
                txn_id,
                file_id,
                page_id,
                data,
            } => {
                let active = pending.as_mut().ok_or_else(|| {
                    DBError::Corrupted(format!("page image without txn begin for txn_id {txn_id}"))
                })?;
                if active.txn_id != txn_id {
                    return Err(DBError::Corrupted(format!(
                        "page image txn_id mismatch: expected {}, got {txn_id}",
                        active.txn_id
                    )));
                }
                active.page_images.push((file_id, page_id, data));
            }
            WalFrame::TxnCommit {
                txn_id,
                record_count,
            } => {
                let active = pending.take().ok_or_else(|| {
                    DBError::Corrupted(format!("txn commit without txn begin for txn_id {txn_id}"))
                })?;
                if active.txn_id != txn_id {
                    return Err(DBError::Corrupted(format!(
                        "txn commit txn_id mismatch: expected {}, got {txn_id}",
                        active.txn_id
                    )));
                }
                let actual_count = active
                    .created_files
                    .len()
                    .checked_add(active.page_images.len())
                    .ok_or_else(|| DBError::Corrupted("wal record count overflow".into()))?;
                if usize::try_from(record_count).ok() != Some(actual_count) {
                    return Err(DBError::Corrupted(format!(
                        "txn {txn_id} record_count mismatch: expected {record_count}, got {actual_count}"
                    )));
                }
                committed.push(CommittedWalTxn {
                    txn_id: active.txn_id,
                    created_files: active.created_files,
                    page_images: active.page_images,
                });
            }
        }
    }

    Ok(committed)
}

pub fn truncate_and_sync(wal_path: &Path) -> Result<(), DBError> {
    let existed = wal_path.exists();
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(wal_path)?;
    file.sync_all()?;
    if !existed {
        if let Some(parent) = wal_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            File::open(parent)?.sync_all()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_multiple_committed_txns() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("sql.wal");
        let page_a = [0x11u8; PAGE_SIZE];
        let page_b = [0x22u8; PAGE_SIZE];
        append_transaction(&wal_path, 1, &[1], &[(1, 0, page_a)]).unwrap();
        append_transaction(&wal_path, 2, &[], &[(1, 1, page_b)]).unwrap();

        let recovered = recover_committed_transactions(&wal_path).unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].txn_id, 1);
        assert_eq!(recovered[0].created_files, vec![1]);
        assert_eq!(recovered[0].page_images, vec![(1, 0, page_a)]);
        assert_eq!(recovered[1].txn_id, 2);
        assert!(recovered[1].created_files.is_empty());
        assert_eq!(recovered[1].page_images, vec![(1, 1, page_b)]);

        truncate_and_sync(&wal_path).unwrap();
        assert!(recover_committed_transactions(&wal_path).unwrap().is_empty());
    }

    #[test]
    fn torn_tail_and_single_byte_flip_drop_only_uncommitted_txn() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("sql.wal");
        let txn1 = encode_transaction(1, &[1], &[(1, 0, [0xaa; PAGE_SIZE])]).unwrap();
        let txn2 = encode_transaction(2, &[2], &[(2, 0, [0xbb; PAGE_SIZE])]).unwrap();
        let mut combined = Vec::new();
        combined.extend_from_slice(&txn1);
        combined.extend_from_slice(&txn2);

        for cut in (txn1.len() + 1)..combined.len() {
            std::fs::write(&wal_path, &combined[..cut]).unwrap();
            let recovered = recover_committed_transactions(&wal_path).unwrap();
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].txn_id, 1);
        }

        for pos in [
            txn1.len(),
            txn1.len() + 4,
            txn1.len() + 10,
            txn1.len() + 40,
            txn1.len() + 2000,
        ] {
            let mut flipped = combined.clone();
            flipped[pos] ^= 0x40;
            std::fs::write(&wal_path, &flipped).unwrap();
            assert!(matches!(
                recover_committed_transactions(&wal_path),
                Err(DBError::Corrupted(_))
            ));
        }

        for pos in [combined.len() - 10, combined.len() - 1] {
            let mut flipped = combined.clone();
            flipped[pos] ^= 0x40;
            std::fs::write(&wal_path, &flipped).unwrap();
            let recovered = recover_committed_transactions(&wal_path).unwrap();
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].txn_id, 1);
        }
    }

    #[test]
    fn mid_wal_corruption_before_later_commit_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("sql.wal");
        let txn1 = encode_transaction(1, &[1], &[(1, 0, [0xaa; PAGE_SIZE])]).unwrap();
        let txn2 = encode_transaction(2, &[2], &[(2, 0, [0xbb; PAGE_SIZE])]).unwrap();
        let mut combined = Vec::new();
        combined.extend_from_slice(&txn1);
        combined.extend_from_slice(&txn2);
        combined[0] ^= 0xff;
        std::fs::write(&wal_path, &combined).unwrap();
        assert!(matches!(
            recover_committed_transactions(&wal_path),
            Err(DBError::Corrupted(_))
        ));
    }

    #[test]
    fn structural_mismatch_with_valid_crc_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("sql.wal");
        let mut bad = Vec::new();
        bad.extend_from_slice(&encode_frame(&WalFrame::TxnBegin { txn_id: 5 }).unwrap());
        bad.extend_from_slice(
            &encode_frame(&WalFrame::TxnCommit {
                txn_id: 5,
                record_count: 1,
            })
            .unwrap(),
        );
        std::fs::write(&wal_path, &bad).unwrap();
        assert!(matches!(
            recover_committed_transactions(&wal_path),
            Err(DBError::Corrupted(_))
        ));
    }
}
