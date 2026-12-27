use std::io::{Cursor, Read, Seek, SeekFrom};

use tokio::io::{AsyncRead, AsyncReadExt};

use crate::{error::DBError, storage::record::Record};

use super::checksum::{calculate_crc32, verify_crc32};
use super::constant::SSTABLE_BLOCK_SIZE;

/// A fixed-size block (4KB) containing sorted key-value records
/// Each block has a header with metadata and contains multiple records
#[derive(Debug, Clone)]
pub struct Block {
    /// Offset of this block in the SSTable file
    pub offset: u64,
    /// First key in this block (for sparse index)
    pub first_key: Vec<u8>,
    /// Last key in this block (for range checks)
    pub last_key: Vec<u8>,
    /// Number of records in this block
    pub record_count: u32,
    /// Actual size of data in this block (may be less than SSTABLE_BLOCK_SIZE)
    pub data_size: u32,

    /// Add this when decode the data / load the data
    pub data: Option<Vec<Record>>,
}

/// Builder for creating fixed-size blocks
/// Tracks size and manages the 4KB limit
pub struct BlockBuilder {
    /// Current block data
    data: Vec<u8>,
    /// First key in current block (empty if no records yet)
    first_key: Option<Vec<u8>>,
    /// Last key added to current block
    last_key: Option<Vec<u8>>,
    /// Number of records in current block
    record_count: u32,
    /// Starting offset for current block
    block_offset: u64,
}

impl BlockBuilder {
    pub fn new(block_offset: u64) -> Self {
        BlockBuilder {
            data: Vec::new(),
            first_key: None,
            last_key: None,
            record_count: 0,
            block_offset,
        }
    }

    /// Try to add a record to the current block
    /// Returns Ok(()) if added successfully
    /// Returns Err(record_bytes) if block is full and record couldn't be added
    pub fn add_record(&mut self, record: &Record) -> Result<(), Vec<u8>> {
        // Check if adding this record would exceed block size
        if self.data.len() + record.value.len() > SSTABLE_BLOCK_SIZE {
            return Err("Record too large to fit in block".as_bytes().to_vec());
        }

        // Track first key
        if self.first_key.is_none() {
            self.first_key = Some(record.key.to_vec());
        }

        // Update last key
        self.last_key = Some(record.key.to_vec());

        // Add record to block
        self.data.extend_from_slice(&record.encode());
        self.record_count += 1;

        Ok(())
    }

    /// Finalize the current block and return its metadata and data
    /// The returned block_data has format: [header][record_data][4-byte-crc32]
    pub fn build(self) -> Option<(Block, Vec<u8>)> {
        if self.data.is_empty() {
            return None;
        }

        let block = Block {
            offset: self.block_offset,
            first_key: self.first_key.unwrap(),
            last_key: self.last_key.unwrap(),
            record_count: self.record_count,
            data_size: self.data.len() as u32,
            data: None,
        };

        let mut block_data = block.encode();
        block_data.extend_from_slice(&self.data);
        append_crc32(&mut block_data);

        Some((block, block_data))
    }

    /// Check if block is empty
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Get current size of block
    pub fn size(&self) -> usize {
        self.data.len()
    }
}

pub(crate) struct RawBlock {
    pub(crate) first_key: Vec<u8>,
    pub(crate) last_key: Vec<u8>,
    pub(crate) record_count: u32,
    pub(crate) data_size: u32,
    pub(crate) record_data: Vec<u8>,
}

pub(crate) fn encode_block_header(
    first_key: &[u8],
    last_key: &[u8],
    record_count: u32,
    data_size: u32,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16 + first_key.len() + last_key.len());
    buf.extend_from_slice(&(first_key.len() as u32).to_be_bytes());
    buf.extend_from_slice(first_key);
    buf.extend_from_slice(&(last_key.len() as u32).to_be_bytes());
    buf.extend_from_slice(last_key);
    buf.extend_from_slice(&record_count.to_be_bytes());
    buf.extend_from_slice(&data_size.to_be_bytes());
    buf
}

pub(crate) fn append_crc32(buf: &mut Vec<u8>) {
    let checksum = calculate_crc32(buf);
    buf.extend_from_slice(&checksum.to_be_bytes());
}

fn verify_raw_block(raw: &RawBlock, stored_checksum: u32) -> Result<(), DBError> {
    let mut buf = encode_block_header(
        &raw.first_key,
        &raw.last_key,
        raw.record_count,
        raw.data_size,
    );
    buf.extend_from_slice(&raw.record_data);
    verify_crc32(&buf, stored_checksum)
}

fn read_u32_be<T: Read>(data: &mut T) -> Result<u32, DBError> {
    let mut buf = [0u8; 4];
    data.read_exact(&mut buf)?;
    Ok(u32::from_be_bytes(buf))
}

async fn async_read_u32_be<T: AsyncRead + Unpin>(data: &mut T) -> Result<u32, DBError> {
    let mut buf = [0u8; 4];
    data.read_exact(&mut buf).await?;
    Ok(u32::from_be_bytes(buf))
}

fn read_bytes<T: Read>(data: &mut T, len: usize) -> Result<Vec<u8>, DBError> {
    let mut buf = vec![0u8; len];
    data.read_exact(&mut buf)?;
    Ok(buf)
}

async fn async_read_bytes<T: AsyncRead + Unpin>(data: &mut T, len: usize) -> Result<Vec<u8>, DBError> {
    let mut buf = vec![0u8; len];
    data.read_exact(&mut buf).await?;
    Ok(buf)
}

pub(crate) fn decode_raw_block<T: Read + Seek>(data: &mut T, offset: u64) -> Result<RawBlock, DBError> {
    data.seek(SeekFrom::Start(offset))?;
    let first_key_len = read_u32_be(data)? as usize;
    let first_key = read_bytes(data, first_key_len)?;
    let last_key_len = read_u32_be(data)? as usize;
    let last_key = read_bytes(data, last_key_len)?;
    let record_count = read_u32_be(data)?;
    let data_size = read_u32_be(data)?;
    let record_data = read_bytes(data, data_size as usize)?;
    let stored_checksum = read_u32_be(data)?;
    let raw = RawBlock {
        first_key,
        last_key,
        record_count,
        data_size,
        record_data,
    };
    verify_raw_block(&raw, stored_checksum)?;
    Ok(raw)
}

pub(crate) async fn async_decode_raw_block<T: AsyncRead + Unpin>(
    data: &mut T,
) -> Result<RawBlock, DBError> {
    let first_key_len = async_read_u32_be(data).await? as usize;
    let first_key = async_read_bytes(data, first_key_len).await?;
    let last_key_len = async_read_u32_be(data).await? as usize;
    let last_key = async_read_bytes(data, last_key_len).await?;
    let record_count = async_read_u32_be(data).await?;
    let data_size = async_read_u32_be(data).await?;
    let record_data = async_read_bytes(data, data_size as usize).await?;
    let stored_checksum = async_read_u32_be(data).await?;
    let raw = RawBlock {
        first_key,
        last_key,
        record_count,
        data_size,
        record_data,
    };
    verify_raw_block(&raw, stored_checksum)?;
    Ok(raw)
}

impl Block {
    pub fn encode(&self) -> Vec<u8> {
        encode_block_header(
            &self.first_key,
            &self.last_key,
            self.record_count,
            self.data_size,
        )
    }

    pub fn decode<T: Read + Seek>(data: &mut T, offset: u64) -> Result<Self, DBError> {
        let raw = decode_raw_block(data, offset)?;
        let mut cursor = Cursor::new(raw.record_data);
        let mut records = Vec::with_capacity(raw.record_count as usize);
        for _ in 0..raw.record_count {
            records.push(Record::decode(&mut cursor)?);
        }
        records.sort_by(|left, right| left.key.cmp(&right.key));

        Ok(Block {
            offset,
            first_key: raw.first_key,
            last_key: raw.last_key,
            record_count: raw.record_count,
            data_size: raw.data_size,
            data: Some(records),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::record::{Record, RecordType};

    fn find_record<'a>(records: &'a [Record], key: &[u8]) -> &'a Record {
        records
            .iter()
            .find(|record| record.key.as_slice() == key)
            .unwrap_or_else(|| panic!("Key {:?} should exist", key))
    }

    fn build_block(records: &[Record]) -> (Block, Vec<u8>) {
        let mut builder = BlockBuilder::new(0);
        for record in records {
            builder.add_record(record).unwrap();
        }
        builder.build().unwrap()
    }

    fn decode_block(data: Vec<u8>) -> Result<Block, DBError> {
        let mut cursor = Cursor::new(data);
        Block::decode(&mut cursor, 0)
    }

    fn stored_crc32(block_data: &[u8]) -> u32 {
        let bytes: [u8; 4] = block_data[block_data.len() - 4..].try_into().unwrap();
        u32::from_be_bytes(bytes)
    }

    #[test]
    fn test_block_builder() {
        let mut builder = BlockBuilder::new(0);
        assert!(builder.is_empty());
        assert_eq!(builder.size(), 0);

        let record = Record::new(b"key1".to_vec(), b"value1".to_vec(), RecordType::Put, 1000);
        let record_bytes = record.encode();
        assert!(builder.add_record(&record).is_ok());
        assert!(!builder.is_empty());
        assert_eq!(builder.size(), record_bytes.len());

        let large_record = Record::new(
            b"key2".to_vec(),
            vec![0u8; SSTABLE_BLOCK_SIZE],
            RecordType::Put,
            2000,
        );
        assert!(builder.add_record(&large_record).is_err());

        let (parent_block, data) = builder.build().unwrap();
        let block = decode_block(data).unwrap();
        assert_eq!(block.record_count, 1);
        assert_eq!(block.first_key, parent_block.first_key);
        assert_eq!(block.last_key, parent_block.last_key);
        let records = block.data.as_ref().unwrap();
        assert_eq!(records.len(), 1);
        let decoded = find_record(records, b"key1");
        assert_eq!(decoded.key, b"key1");
        assert_eq!(decoded.value, b"value1");
        assert_eq!(decoded.record_type, RecordType::Put);
    }

    #[test]
    fn test_block_decode_roundtrip_variants() {
        let medium_key = b"medium_key_with_exactly_50_bytes_in_total_here!!!!";
        assert_eq!(medium_key.len(), 50);
        let long_key = vec![b'x'; 200];

        let cases = vec![
            vec![Record::new(
                b"test_key".to_vec(),
                b"test_value".to_vec(),
                RecordType::Put,
                1000,
            )],
            vec![
                Record::new(b"key1".to_vec(), b"value1".to_vec(), RecordType::Put, 1000),
                Record::new(b"key2".to_vec(), b"value2".to_vec(), RecordType::Put, 1000),
                Record::new(b"key3".to_vec(), b"value3".to_vec(), RecordType::Put, 1000),
                Record::new(b"key4".to_vec(), b"value4".to_vec(), RecordType::Put, 1000),
            ],
            vec![
                Record::new(b"key1".to_vec(), b"value1".to_vec(), RecordType::Put, 1000),
                Record::new(b"key2".to_vec(), b"value2".to_vec(), RecordType::Put, 2000),
                Record::tombstone(b"key3".to_vec(), 3000),
                Record::tombstone(b"key4".to_vec(), 4000),
            ],
            vec![
                Record::new(b"key1".to_vec(), b"value1".to_vec(), RecordType::Put, 1000),
                Record::new(
                    medium_key.to_vec(),
                    b"value2".to_vec(),
                    RecordType::Put,
                    2000,
                ),
                Record::new(long_key, b"value3".to_vec(), RecordType::Put, 3000),
            ],
            vec![
                Record::new(b"apple".to_vec(), b"fruit1".to_vec(), RecordType::Put, 1000),
                Record::new(
                    b"banana".to_vec(),
                    b"fruit2".to_vec(),
                    RecordType::Put,
                    1001,
                ),
                Record::new(
                    b"cherry".to_vec(),
                    b"fruit3".to_vec(),
                    RecordType::Put,
                    1002,
                ),
            ],
        ];

        for inputs in cases {
            let (_, data) = build_block(&inputs);
            let block = decode_block(data).unwrap();
            assert_eq!(block.record_count as usize, inputs.len());
            let decoded = block.data.as_ref().unwrap();
            assert_eq!(decoded.len(), inputs.len());
            for expected in &inputs {
                let actual = find_record(decoded, &expected.key);
                assert_eq!(actual.key, expected.key);
                assert_eq!(actual.value, expected.value);
                assert_eq!(actual.record_type, expected.record_type);
            }
            if inputs.len() == 3 && inputs[0].key == b"apple" {
                assert_eq!(decoded[0].key, b"apple");
                assert_eq!(decoded[1].key, b"banana");
                assert_eq!(decoded[2].key, b"cherry");
            }
        }
    }

    #[test]
    fn test_block_decode_cursor_position_advances() {
        let (meta, data) = build_block(&[
            Record::new(b"key1".to_vec(), b"value1".to_vec(), RecordType::Put, 1000),
            Record::new(b"key2".to_vec(), b"value2".to_vec(), RecordType::Put, 2000),
        ]);
        let mut cursor = Cursor::new(data);
        assert_eq!(cursor.position(), 0);
        let block = Block::decode(&mut cursor, 0).unwrap();
        let expected_pos = meta.encode().len() + meta.data_size as usize + 4;
        assert_eq!(cursor.position() as usize, expected_pos);
        assert_eq!(block.data.as_ref().unwrap().len(), 2);
    }

    #[test]
    fn test_block_checksum_and_corruption_detection() {
        let records = [
            Record::new(
                b"test_key".to_vec(),
                b"test_value".to_vec(),
                RecordType::Put,
                1000,
            ),
            Record::new(b"key2".to_vec(), b"value2".to_vec(), RecordType::Put, 1001),
        ];
        let (meta, valid_data) = build_block(&records);
        assert!(valid_data.len() >= 8);
        let checksum = stored_crc32(&valid_data);
        assert_ne!(checksum, 0);
        assert_eq!(
            checksum,
            calculate_crc32(&valid_data[..valid_data.len() - 4])
        );

        let decoded = decode_block(valid_data.clone()).unwrap();
        assert_eq!(decoded.record_count, 2);
        assert!(decoded.data.is_some());

        let header_size = meta.encode().len();
        let mut bad_record = valid_data.clone();
        bad_record[header_size + 1 + 8 + 8 + 8 + 8] ^= 0xFF;
        assert!(decode_block(bad_record).is_err());

        let mut bad_middle = valid_data.clone();
        bad_middle[10] ^= 0xFF;
        let err = decode_block(bad_middle).unwrap_err();
        assert!(matches!(err, DBError::Corrupted(ref msg) if msg.contains("CRC32 mismatch")));

        let mut bad_bit = valid_data.clone();
        bad_bit[5] ^= 0x01;
        assert_ne!(calculate_crc32(&bad_bit[..bad_bit.len() - 4]), checksum);

        let mut bad_checksum = valid_data.clone();
        let checksum_offset = bad_checksum.len() - 4;
        bad_checksum[checksum_offset] ^= 0xFF;
        assert!(decode_block(bad_checksum).is_err());

        let (mut bad_meta, single_data) = build_block(&records[..1]);
        let orig_header_size = bad_meta.encode().len();
        bad_meta.record_count = 10;
        let mut inflated = bad_meta.encode();
        inflated.extend_from_slice(&single_data[orig_header_size..]);
        assert!(decode_block(inflated).is_err());
    }
}
