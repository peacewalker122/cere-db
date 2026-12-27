use std::path::{Path, PathBuf};

use crate::error::DBError;
use crate::storage::cf_lsm::CfId;
use crate::storage::wal_framing::{self, SEGMENT_DIGITS, WalSegmentWriter, be_u32, be_u64};

const WAL_MAGIC: &[u8; 4] = b"CFWL";
const SEGMENT_EXT: &str = ".log";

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

pub struct ActiveWalFile(WalSegmentWriter);

impl ActiveWalFile {
    pub fn open_preallocated(
        wal_dir: &Path,
        segment_id: u64,
        write_offset: u64,
        segment_size: u64,
    ) -> Result<Self, DBError> {
        Ok(Self(WalSegmentWriter::open(
            wal_dir,
            segment_id,
            SEGMENT_EXT,
            write_offset,
            segment_size,
            true,
            true,
        )?))
    }

    pub fn segment_id(&self) -> u64 {
        self.0.segment_id()
    }

    pub fn append_transaction(&mut self, txn_id: u64, ops: &[WalOp]) -> Result<u64, DBError> {
        let bytes = encode_transaction(txn_id, ops)?;
        self.0.append_bytes(&bytes, "CF-LSM WAL file size overflow")
    }
}

pub fn sanitize_tail(
    wal_path: &Path,
    valid_end: u64,
    preallocate_enabled: bool,
) -> Result<(), DBError> {
    wal_framing::sanitize_tail(wal_path, valid_end, preallocate_enabled)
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
    wal_framing::segment_path(wal_dir, segment_id, SEGMENT_EXT)
}

pub fn parse_segment_id(name: &str) -> Option<u64> {
    wal_framing::parse_fixed_digit_id(name, "", SEGMENT_EXT, SEGMENT_DIGITS)
}

pub fn list_wal_segments(wal_dir: &Path) -> Result<Vec<u64>, DBError> {
    wal_framing::list_segments(wal_dir, SEGMENT_EXT, &[], "WAL")
}

fn push_u32_field(len: usize, label: &str) -> Result<u32, DBError> {
    u32::try_from(len).map_err(|_| DBError::StorageError(format!("CF-LSM WAL {label} overflow")))
}

fn encode_frame(
    out: &mut Vec<u8>,
    kind: u8,
    payload_len: usize,
    write_payload: impl FnOnce(&mut Vec<u8>),
) -> Result<(), DBError> {
    wal_framing::encode_frame_with(
        out,
        WAL_MAGIC,
        kind,
        payload_len,
        "CF-LSM WAL frame payload overflow",
        write_payload,
    )
}

pub fn encode_transaction(txn_id: u64, ops: &[WalOp]) -> Result<Vec<u8>, DBError> {
    let record_count = push_u32_field(ops.len(), "record count")?;
    let mut out = Vec::new();
    encode_frame(&mut out, KIND_TXN_BEGIN, TXN_BEGIN_PAYLOAD_LEN, |buf| {
        buf.extend_from_slice(&txn_id.to_be_bytes());
    })?;
    for op in ops {
        match op {
            WalOp::CreateCf { cf_id } | WalOp::DropCf { cf_id } => {
                let kind = if matches!(op, WalOp::CreateCf { .. }) {
                    KIND_CREATE_CF
                } else {
                    KIND_DROP_CF
                };
                encode_frame(&mut out, kind, CF_OP_PAYLOAD_LEN, |buf| {
                    buf.extend_from_slice(&txn_id.to_be_bytes());
                    buf.extend_from_slice(&cf_id.to_be_bytes());
                })?;
            }
            WalOp::Put {
                cf_id,
                seq,
                key,
                value,
            } => {
                let key_len = push_u32_field(key.len(), "key length")?;
                let value_len = push_u32_field(value.len(), "value length")?;
                encode_frame(&mut out, KIND_PUT, 32 + key.len() + value.len(), |buf| {
                    buf.extend_from_slice(&txn_id.to_be_bytes());
                    buf.extend_from_slice(&cf_id.to_be_bytes());
                    buf.extend_from_slice(&seq.to_be_bytes());
                    buf.extend_from_slice(&key_len.to_be_bytes());
                    buf.extend_from_slice(&value_len.to_be_bytes());
                    buf.extend_from_slice(key);
                    buf.extend_from_slice(value);
                })?;
            }
            WalOp::Delete { cf_id, seq, key } => {
                let key_len = push_u32_field(key.len(), "key length")?;
                encode_frame(&mut out, KIND_DELETE, 28 + key.len(), |buf| {
                    buf.extend_from_slice(&txn_id.to_be_bytes());
                    buf.extend_from_slice(&cf_id.to_be_bytes());
                    buf.extend_from_slice(&seq.to_be_bytes());
                    buf.extend_from_slice(&key_len.to_be_bytes());
                    buf.extend_from_slice(key);
                })?;
            }
        }
    }
    encode_frame(&mut out, KIND_TXN_COMMIT, TXN_COMMIT_PAYLOAD_LEN, |buf| {
        buf.extend_from_slice(&txn_id.to_be_bytes());
        buf.extend_from_slice(&record_count.to_be_bytes());
    })?;
    Ok(out)
}

pub fn append_transaction(
    wal_path: &Path,
    txn_id: u64,
    ops: &[WalOp],
) -> Result<u64, DBError> {
    let bytes = encode_transaction(txn_id, ops)?;
    wal_framing::append_durable_bytes(wal_path, &bytes, "CF-LSM WAL file size overflow")
}

fn decode_frame(kind: u8, payload: &[u8]) -> Result<DecodedFrame, DBError> {
    match kind {
        KIND_TXN_BEGIN => {
            if payload.len() != TXN_BEGIN_PAYLOAD_LEN {
                return Err(DBError::Corrupted("invalid TXN_BEGIN length".to_string()));
            }
            Ok(DecodedFrame::TxnBegin {
                txn_id: be_u64(payload, 0)?,
            })
        }
        KIND_CREATE_CF | KIND_DROP_CF => {
            if payload.len() != CF_OP_PAYLOAD_LEN {
                let name = if kind == KIND_CREATE_CF {
                    "CREATE_CF"
                } else {
                    "DROP_CF"
                };
                return Err(DBError::Corrupted(format!("invalid {name} length")));
            }
            let cf_id = be_u64(payload, 8)?;
            let op = if kind == KIND_CREATE_CF {
                WalOp::CreateCf { cf_id }
            } else {
                WalOp::DropCf { cf_id }
            };
            Ok(DecodedFrame::Op {
                txn_id: be_u64(payload, 0)?,
                op,
            })
        }
        KIND_PUT => {
            if payload.len() < 32 {
                return Err(DBError::Corrupted("truncated PUT frame".to_string()));
            }
            let key_len = be_u32(payload, 24)? as usize;
            let value_len = be_u32(payload, 28)? as usize;
            let expected = 32usize
                .checked_add(key_len)
                .and_then(|v| v.checked_add(value_len))
                .ok_or_else(|| DBError::Corrupted("PUT frame size overflow".to_string()))?;
            if payload.len() != expected {
                return Err(DBError::Corrupted("PUT frame length mismatch".to_string()));
            }
            Ok(DecodedFrame::Op {
                txn_id: be_u64(payload, 0)?,
                op: WalOp::Put {
                    cf_id: be_u64(payload, 8)?,
                    seq: be_u64(payload, 16)?,
                    key: payload[32..32 + key_len].to_vec(),
                    value: payload[32 + key_len..expected].to_vec(),
                },
            })
        }
        KIND_DELETE => {
            if payload.len() < 28 {
                return Err(DBError::Corrupted("truncated DELETE frame".to_string()));
            }
            let key_len = be_u32(payload, 24)? as usize;
            let expected = 28usize
                .checked_add(key_len)
                .ok_or_else(|| DBError::Corrupted("DELETE frame size overflow".to_string()))?;
            if payload.len() != expected {
                return Err(DBError::Corrupted("DELETE frame length mismatch".to_string()));
            }
            Ok(DecodedFrame::Op {
                txn_id: be_u64(payload, 0)?,
                op: WalOp::Delete {
                    cf_id: be_u64(payload, 8)?,
                    seq: be_u64(payload, 16)?,
                    key: payload[28..expected].to_vec(),
                },
            })
        }
        KIND_TXN_COMMIT => {
            if payload.len() != TXN_COMMIT_PAYLOAD_LEN {
                return Err(DBError::Corrupted("invalid TXN_COMMIT length".to_string()));
            }
            Ok(DecodedFrame::TxnCommit {
                txn_id: be_u64(payload, 0)?,
                record_count: be_u32(payload, 8)?,
            })
        }
        other => Err(DBError::Corrupted(format!(
            "unknown CF-LSM WAL frame kind {other}"
        ))),
    }
}

fn check_active_txn(active_id: u64, txn_id: u64, label: &str) -> Result<(), DBError> {
    if active_id != txn_id {
        return Err(DBError::Corrupted(format!(
            "{label} txn_id mismatch: expected {active_id}, got {txn_id}"
        )));
    }
    Ok(())
}

fn recover_segment_bytes(
    segment_id: u64,
    bytes: &[u8],
    allow_torn_tail: bool,
) -> Result<(Vec<CommittedCfWalTxn>, u64), DBError> {
    let mut committed = Vec::new();
    let mut pending: Option<PendingTxn> = None;
    let mut last_committed_offset = 0usize;
    let label = format!("WAL segment {segment_id}");

    wal_framing::scan_frames(
        bytes,
        WAL_MAGIC,
        allow_torn_tail,
        true,
        &label,
        |kind, _| (1..=6).contains(&kind),
        |kind, len| kind == KIND_TXN_COMMIT && len == TXN_COMMIT_PAYLOAD_LEN,
        |kind, payload, frame_end| {
            match decode_frame(kind, payload)? {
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
                    check_active_txn(active.txn_id, txn_id, "WAL op")?;
                    active.ops.push(op);
                }
                DecodedFrame::TxnCommit {
                    txn_id,
                    record_count,
                } => {
                    let active = pending.take().ok_or_else(|| {
                        DBError::Corrupted(format!(
                            "WAL TxnCommit without TxnBegin for txn_id {txn_id}"
                        ))
                    })?;
                    check_active_txn(active.txn_id, txn_id, "WAL TxnCommit")?;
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
                    last_committed_offset = frame_end;
                }
            }
            Ok(())
        },
    )?;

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
    let (txns, highest, highest_segment_valid_end) = wal_framing::recover_segment_files(
        wal_dir,
        SEGMENT_EXT,
        &[],
        replay_start_segment,
        "WAL",
        recover_segment_bytes,
    )?;
    Ok(RecoveredWal {
        txns,
        highest_segment: highest.unwrap_or(replay_start_segment),
        highest_segment_valid_end,
    })
}
