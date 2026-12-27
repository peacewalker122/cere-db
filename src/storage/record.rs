use std::io::{Read, Seek, SeekFrom};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek};

use crate::error::DBError;

fn parse_record_type(byte: u8) -> Result<RecordType, DBError> {
    match byte {
        1 => Ok(RecordType::Put),
        2 => Ok(RecordType::Delete),
        _ => Err(DBError::Corrupted("Invalid record type".to_string())),
    }
}

fn read_u8<R: Read>(reader: &mut R) -> Result<u8, DBError> {
    let mut buf = [0u8; 1];
    reader.read_exact(&mut buf)?;
    Ok(buf[0])
}

fn read_u64_be<R: Read>(reader: &mut R) -> Result<u64, DBError> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf)?;
    Ok(u64::from_be_bytes(buf))
}

fn read_u32_be<R: Read>(reader: &mut R) -> Result<u32, DBError> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf)?;
    Ok(u32::from_be_bytes(buf))
}

fn read_u32_le<R: Read>(reader: &mut R) -> Result<u32, DBError> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf)?;
    Ok(u32::from_le_bytes(buf))
}

fn read_u64_le<R: Read>(reader: &mut R) -> Result<u64, DBError> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

fn read_bytes<R: Read>(reader: &mut R, len: usize) -> Result<Vec<u8>, DBError> {
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf)?;
    Ok(buf)
}

async fn async_read_u32_le<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u32, DBError> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf).await?;
    Ok(u32::from_le_bytes(buf))
}

async fn async_read_u64_le<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u64, DBError> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf).await?;
    Ok(u64::from_le_bytes(buf))
}

async fn async_read_bytes<R: AsyncRead + Unpin>(
    reader: &mut R,
    len: usize,
) -> Result<Vec<u8>, DBError> {
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

/// Get current Unix timestamp in milliseconds
pub fn current_timestamp_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis() as u64
}

#[repr(u8)]
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum RecordType {
    Put = 1,
    Delete = 2,
}

/// Represents a key-value record with metadata
#[derive(Debug, Clone)]
pub struct Record {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub record_type: RecordType,
    pub timestamp: u64, // Unix timestamp in milliseconds
    pub offset: u64,
}

impl Record {
    pub fn new(key: Vec<u8>, value: Vec<u8>, record_type: RecordType, timestamp: u64) -> Self {
        Self {
            key,
            value,
            record_type,
            timestamp,
            offset: 0,
        }
    }

    /// Create a tombstone record (delete marker)
    pub fn tombstone(key: Vec<u8>, timestamp: u64) -> Self {
        Self {
            key,
            value: Vec::new(),
            record_type: RecordType::Delete,
            timestamp,
            offset: 0,
        }
    }

    /// Encode the record to bytes
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(1 + 8 + 8 + 8 + self.key.len() + self.value.len() + 4);

        let checksum = crc32fast::hash(&self.value);

        buf.extend_from_slice(&(self.record_type as u8).to_be_bytes());
        buf.extend_from_slice(&self.timestamp.to_be_bytes());
        buf.extend_from_slice(&(self.key.len() as u64).to_be_bytes());
        buf.extend_from_slice(&(self.value.len() as u64).to_be_bytes());
        buf.extend_from_slice(&self.key);
        buf.extend_from_slice(&self.value);
        buf.extend_from_slice(&checksum.to_be_bytes());

        buf
    }

    pub fn decode<T: Read + Seek>(reader: &mut T) -> Result<Record, DBError> {
        let record_type_byte = read_u8(reader)?;
        let timestamp = read_u64_be(reader)?;
        let key_len = read_u64_be(reader)? as usize;
        let value_len = read_u64_be(reader)? as usize;
        let key = read_bytes(reader, key_len)?;
        let value = read_bytes(reader, value_len)?;
        let checksum = read_u32_be(reader)?;

        if crc32fast::hash(&value) != checksum {
            return Err(DBError::Corrupted("Checksum mismatch".to_string()));
        }

        let record_type = parse_record_type(record_type_byte)?;
        let next_offset = (1 + 8 + 8 + 8 + key_len + value_len + 4) as u64;

        Ok(Self {
            key,
            value,
            record_type,
            timestamp,
            offset: next_offset,
        })
    }
}

// Trait implementations for Record ordering and equality
// Note: Ord/PartialOrd compare by key first, then timestamp (descending - newer first)
// This is the typical LSM-tree pattern where we want the latest version of a key
// PartialEq/Eq compare all fields for strict equality

impl PartialEq for Record {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.value == other.value
            && self.record_type == other.record_type
            && self.timestamp == other.timestamp
    }
}

impl Eq for Record {}

impl PartialOrd for Record {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Record {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| other.timestamp.cmp(&self.timestamp))
    }
}

// ============================================================================
// Backward Compatibility Layer for WAL operations
// ============================================================================

/// Result structure for decode_record function (backward compatibility)
/// This represents a decoded WAL record with LSN
#[derive(Debug)]
pub struct DecodeRecordResult {
    pub key: Vec<u8>,
    pub val: Vec<u8>,
    pub record_type: RecordType,
    pub lsn: u64,
    pub offset: u64,
}

/// Decode a WAL record from a reader at a specific offset (backward compatibility)
/// This function reads WAL format records which include LSN
pub fn decode_record<R: Read + Seek>(
    mut reader: R,
    offset: u64,
) -> Result<DecodeRecordResult, DBError> {
    reader.seek(SeekFrom::Start(offset))?;
    let record_type = parse_record_type(read_u8(&mut reader)?)?;
    let lsn = read_u64_be(&mut reader)?;
    let _timestamp = read_u64_be(&mut reader)?;
    let key_len = read_u64_be(&mut reader)? as usize;
    let value_len = read_u64_be(&mut reader)? as usize;
    let key = read_bytes(&mut reader, key_len)?;
    let value = read_bytes(&mut reader, value_len)?;
    let checksum = read_u32_be(&mut reader)?;

    if crc32fast::hash(&value) != checksum {
        return Err(DBError::Corrupted("Checksum mismatch".to_string()));
    }

    let next_offset = offset + 1 + 8 + 8 + 8 + key_len as u64 + value_len as u64 + 4;

    Ok(DecodeRecordResult {
        key,
        val: value,
        record_type,
        lsn,
        offset: next_offset,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct MemtableRecord {
    pub record_type: RecordType,
    pub lsn: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

impl MemtableRecord {
    pub fn new(value: Vec<u8>, record_type: RecordType, lsn: u64) -> Self {
        Self {
            key: vec![],
            value,
            record_type,
            lsn,
        }
    }

    // only use this when storing the record in sstable.
    pub fn with_key(mut self, key: Vec<u8>) -> Self {
        self.key = key;
        self
    }

    pub fn encode(&self, key: &Vec<u8>) -> Vec<u8> {
        let mut encoded = Vec::new();
        encoded.extend_from_slice(&(key.len() as u32).to_le_bytes());
        encoded.extend_from_slice(&key);
        encoded.extend_from_slice(&(self.value.len() as u32).to_le_bytes());
        encoded.extend_from_slice(&self.value);
        encoded.push(self.record_type as u8);
        encoded.extend_from_slice(&self.lsn.to_le_bytes());

        encoded
    }

    pub fn record_length(&self, key: &Vec<u8>) -> usize {
        4 + key.len() + 4 + self.value.len() + 1 + 8
    }

    pub fn decode<T: Read + Seek>(encoded: T) -> Result<Self, DBError> {
        let mut reader = encoded;
        let key_len = read_u32_le(&mut reader)? as usize;
        let key = read_bytes(&mut reader, key_len)?;
        let value_len = read_u32_le(&mut reader)? as usize;
        let value = read_bytes(&mut reader, value_len)?;
        let record_type = parse_record_type(read_u8(&mut reader)?)?;
        let lsn = read_u64_le(&mut reader)?;

        Ok(Self {
            key,
            value,
            record_type,
            lsn,
        })
    }

    pub async fn async_decode<T: AsyncRead + AsyncSeek + Unpin>(
        mut reader: T,
    ) -> Result<Self, DBError> {
        let key_len = async_read_u32_le(&mut reader).await? as usize;
        let key = async_read_bytes(&mut reader, key_len).await?;
        let value_len = async_read_u32_le(&mut reader).await? as usize;
        let value = async_read_bytes(&mut reader, value_len).await?;
        let mut record_type_buf = [0u8; 1];
        reader.read_exact(&mut record_type_buf).await?;
        let record_type = parse_record_type(record_type_buf[0])?;
        let lsn = async_read_u64_le(&mut reader).await?;

        log::info!(
            "Decoded MemtableRecord: key_len={}, value_len={}, record_type={:?}, lsn={}",
            key_len,
            value_len,
            record_type,
            lsn
        );

        Ok(Self {
            key,
            value,
            record_type,
            lsn,
        })
    }
}

impl Ord for MemtableRecord {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| other.lsn.cmp(&self.lsn))
    }
}

impl PartialOrd for MemtableRecord {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for MemtableRecord {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn put_record(key: &[u8], value: &[u8], timestamp: u64) -> Record {
        Record::new(key.to_vec(), value.to_vec(), RecordType::Put, timestamp)
    }

    fn roundtrip(record: &Record) -> Record {
        Record::decode(&mut Cursor::new(record.encode())).unwrap()
    }

    #[test]
    fn test_record_roundtrip_and_offset() {
        let deleted = roundtrip(&Record::tombstone(b"deleted_key".to_vec(), 1234567890123));
        assert_eq!(deleted.key, b"deleted_key");
        assert_eq!(deleted.value, b"");
        assert_eq!(deleted.record_type, RecordType::Delete);

        let sized = roundtrip(&put_record(b"test", b"data", 1234567890123));
        assert_eq!(sized.offset, 37);

        for timestamp in [1234567890123_u64, 0, u64::MAX] {
            let decoded = roundtrip(&put_record(b"ts_key", b"ts_value", timestamp));
            assert_eq!(decoded.timestamp, timestamp);
            assert_eq!(decoded.key, b"ts_key");
            assert_eq!(decoded.value, b"ts_value");
        }
    }

    #[test]
    fn test_record_checksum_validation() {
        let mut encoded = put_record(b"key", b"value", 1234567890123).encode();
        encoded[1 + 8 + 8 + 8 + 3] ^= 0xFF;
        let result = Record::decode(&mut Cursor::new(encoded));
        assert!(matches!(result, Err(DBError::Corrupted(_))));
    }

    #[test]
    fn test_record_ordering_and_equality() {
        let a = put_record(b"apple", b"value1", 1234567890123);
        let b = put_record(b"banana", b"value2", 1234567890123);
        let c = put_record(b"cherry", b"value3", 1234567890123);
        assert!(a < b && b < c && a < c);

        let old = put_record(b"same_key", b"old_value", 1000);
        let mid = put_record(b"same_key", b"mid_value", 2000);
        let new = put_record(b"same_key", b"new_value", 3000);
        assert!(new < mid && mid < old && new < old);

        assert_eq!(
            put_record(b"eq_key", b"eq_value", 1234567890123),
            put_record(b"eq_key", b"eq_value", 1234567890123)
        );
        assert_ne!(
            put_record(b"eq_key", b"eq_value", 1000),
            put_record(b"eq_key", b"eq_value", 2000)
        );
    }
}
