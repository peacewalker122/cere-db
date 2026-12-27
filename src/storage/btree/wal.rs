use std::fs::OpenOptions;
use std::path::Path;

use crate::error::DBError;
use crate::storage::btree::{FileId, PAGE_SIZE, PageId};
use crate::storage::wal_framing::{self, FRAME_CRC_SIZE, FRAME_HEADER_SIZE, be_u32, be_u64};

const WAL_MAGIC: &[u8; 4] = b"CWAL";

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

fn encode_frame_into(out: &mut Vec<u8>, frame: &WalFrame) -> Result<(), DBError> {
    let (kind, payload_len) = match frame {
        WalFrame::TxnBegin { .. } => (KIND_TXN_BEGIN, TXN_BEGIN_PAYLOAD_LEN),
        WalFrame::FileCreate { .. } => (KIND_FILE_CREATE, FILE_CREATE_PAYLOAD_LEN),
        WalFrame::PageImage { .. } => (KIND_PAGE_IMAGE, PAGE_IMAGE_PAYLOAD_LEN),
        WalFrame::TxnCommit { .. } => (KIND_TXN_COMMIT, TXN_COMMIT_PAYLOAD_LEN),
    };
    wal_framing::encode_frame_with(
        out,
        WAL_MAGIC,
        kind,
        payload_len,
        "wal payload length overflow",
        |buf| match frame {
            WalFrame::TxnBegin { txn_id } => buf.extend_from_slice(&txn_id.to_be_bytes()),
            WalFrame::FileCreate { txn_id, file_id } => {
                buf.extend_from_slice(&txn_id.to_be_bytes());
                buf.extend_from_slice(&file_id.to_be_bytes());
            }
            WalFrame::PageImage {
                txn_id,
                file_id,
                page_id,
                data,
            } => {
                buf.extend_from_slice(&txn_id.to_be_bytes());
                buf.extend_from_slice(&file_id.to_be_bytes());
                buf.extend_from_slice(&page_id.to_be_bytes());
                buf.extend_from_slice(data);
            }
            WalFrame::TxnCommit {
                txn_id,
                record_count,
            } => {
                buf.extend_from_slice(&txn_id.to_be_bytes());
                buf.extend_from_slice(&record_count.to_be_bytes());
            }
        },
    )
}

pub fn encode_frame(frame: &WalFrame) -> Result<Vec<u8>, DBError> {
    let mut out = Vec::new();
    encode_frame_into(&mut out, frame)?;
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
    let frame_overhead = FRAME_HEADER_SIZE + FRAME_CRC_SIZE;
    let estimated = created_files.len() * (frame_overhead + FILE_CREATE_PAYLOAD_LEN)
        + page_images.len() * (frame_overhead + PAGE_IMAGE_PAYLOAD_LEN)
        + 64;
    let mut bytes = Vec::with_capacity(estimated);
    encode_frame_into(&mut bytes, &WalFrame::TxnBegin { txn_id })?;
    for &file_id in created_files {
        encode_frame_into(&mut bytes, &WalFrame::FileCreate { txn_id, file_id })?;
    }
    for &(file_id, page_id, data) in page_images {
        encode_frame_into(
            &mut bytes,
            &WalFrame::PageImage {
                txn_id,
                file_id,
                page_id,
                data,
            },
        )?;
    }
    encode_frame_into(
        &mut bytes,
        &WalFrame::TxnCommit {
            txn_id,
            record_count: record_count_u32,
        },
    )?;
    Ok(bytes)
}

pub fn append_transaction(
    wal_path: &Path,
    txn_id: u64,
    created_files: &[FileId],
    page_images: &[(FileId, PageId, [u8; PAGE_SIZE])],
) -> Result<(), DBError> {
    let bytes = encode_transaction(txn_id, created_files, page_images)?;
    wal_framing::append_durable_bytes(wal_path, &bytes, "wal file size overflow")?;
    Ok(())
}

fn decode_frame(kind: u8, payload: &[u8]) -> Result<WalFrame, DBError> {
    let txn_id = be_u64(payload, 0)?;
    match kind {
        KIND_TXN_BEGIN => Ok(WalFrame::TxnBegin { txn_id }),
        KIND_FILE_CREATE => Ok(WalFrame::FileCreate {
            txn_id,
            file_id: be_u64(payload, 8)?,
        }),
        KIND_PAGE_IMAGE => Ok(WalFrame::PageImage {
            txn_id,
            file_id: be_u64(payload, 8)?,
            page_id: be_u64(payload, 16)?,
            data: payload[24..24 + PAGE_SIZE].try_into()?,
        }),
        KIND_TXN_COMMIT => Ok(WalFrame::TxnCommit {
            txn_id,
            record_count: be_u32(payload, 8)?,
        }),
        other => Err(DBError::Corrupted(format!("unknown wal frame kind {other}"))),
    }
}

fn check_active_id(active_id: u64, txn_id: u64, label: &str) -> Result<(), DBError> {
    if active_id != txn_id {
        return Err(DBError::Corrupted(format!(
            "{label} txn_id mismatch: expected {active_id}, got {txn_id}"
        )));
    }
    Ok(())
}

fn active_txn_mut<'a>(
    pending: &'a mut Option<PendingWalTxn>,
    txn_id: u64,
    label: &str,
) -> Result<&'a mut PendingWalTxn, DBError> {
    let active = pending
        .as_mut()
        .ok_or_else(|| DBError::Corrupted(format!("{label} without txn begin for txn_id {txn_id}")))?;
    check_active_id(active.txn_id, txn_id, label)?;
    Ok(active)
}

fn take_active_txn(pending: &mut Option<PendingWalTxn>, txn_id: u64) -> Result<PendingWalTxn, DBError> {
    let active = pending
        .take()
        .ok_or_else(|| DBError::Corrupted(format!("txn commit without txn begin for txn_id {txn_id}")))?;
    check_active_id(active.txn_id, txn_id, "txn commit")?;
    Ok(active)
}

pub fn recover_committed_transactions(wal_path: &Path) -> Result<Vec<CommittedWalTxn>, DBError> {
    if !wal_path.exists() {
        return Ok(Vec::new());
    }
    let bytes = std::fs::read(wal_path)?;
    let mut committed = Vec::new();
    let mut pending: Option<PendingWalTxn> = None;

    wal_framing::scan_frames(
        &bytes,
        WAL_MAGIC,
        true,
        false,
        "wal",
        |kind, len| expected_payload_len(kind) == Some(len),
        |kind, len| kind == KIND_TXN_COMMIT && len == TXN_COMMIT_PAYLOAD_LEN,
        |kind, payload, _| {
            match decode_frame(kind, payload)? {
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
                    active_txn_mut(&mut pending, txn_id, "file create")?
                        .created_files
                        .push(file_id);
                }
                WalFrame::PageImage {
                    txn_id,
                    file_id,
                    page_id,
                    data,
                } => {
                    active_txn_mut(&mut pending, txn_id, "page image")?
                        .page_images
                        .push((file_id, page_id, data));
                }
                WalFrame::TxnCommit {
                    txn_id,
                    record_count,
                } => {
                    let active = take_active_txn(&mut pending, txn_id)?;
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
            Ok(())
        },
    )?;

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
        wal_framing::sync_parent_dir(wal_path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn two_txns() -> (Vec<u8>, Vec<u8>) {
        let txn1 = encode_transaction(1, &[1], &[(1, 0, [0xaa; PAGE_SIZE])]).unwrap();
        let txn2 = encode_transaction(2, &[2], &[(2, 0, [0xbb; PAGE_SIZE])]).unwrap();
        let mut combined = Vec::with_capacity(txn1.len() + txn2.len());
        combined.extend_from_slice(&txn1);
        combined.extend_from_slice(&txn2);
        (txn1, combined)
    }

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
        let (txn1, combined) = two_txns();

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
        let (_, mut combined) = two_txns();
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
