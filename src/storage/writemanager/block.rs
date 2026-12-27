use std::io::{Cursor, Read, Seek};

use tokio::io::{AsyncRead, AsyncSeek};

use crate::{
    error::DBError,
    storage::{
        block::{
            RawBlock, append_crc32, async_decode_raw_block, decode_raw_block, encode_block_header,
        },
        constant::SSTABLE_BLOCK_SIZE,
        record::MemtableRecord,
    },
};

pub enum BlockBuilderState {
    EnoughSpace,
    Full(Block, Vec<u8>),
}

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
    pub data: Option<Vec<MemtableRecord>>,
}

/// Builder for creating fixed-size blocks
/// Tracks size and manages the 4KB limit
pub struct BlockBuilder {
    /// Current block data
    data: Vec<MemtableRecord>,
    data_size: usize,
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
            data_size: 0,
            first_key: None,
            last_key: None,
            record_count: 0,
            block_offset,
        }
    }

    /// Try to add a record to the current block
    /// The consumer need the offset of the block to know where to write the block in the SSTable file, so we need to pass the offset when create the BlockBuilder
    pub fn add_record(&mut self, key: &Vec<u8>, record: &MemtableRecord) -> BlockBuilderState {
        // Check if adding this record would exceed block size
        if !self.data.is_empty() && self.data_size + record.record_length(key) > SSTABLE_BLOCK_SIZE
        {
            let records = std::mem::take(&mut self.data);

            let block = Block {
                offset: self.block_offset,
                first_key: self.first_key.clone().unwrap_or_default(),
                last_key: self.last_key.clone().unwrap_or_default(),
                record_count: self.record_count,
                data_size: self.data_size as u32,
                data: Some(records),
            };

            // finalize
            self.first_key = None;
            self.last_key = None;
            self.record_count = 0;
            self.data_size = 0;

            let mut block_data = Vec::new();
            block_data.extend_from_slice(&block.encode());

            self.block_offset = self
                .block_offset
                .checked_add(block_data.len() as u64)
                .expect("block offset overflow");

            return BlockBuilderState::Full(block, block_data);
        }

        // first_key need to be the smallest key in the block.
        if self.first_key.as_ref().is_none_or(|first| key < first) {
            self.first_key = Some(key.clone());
        }

        // last_key need to be the largest key in the block.
        if self.last_key.as_ref().is_none_or(|last| key > last) {
            self.last_key = Some(key.clone());
        }

        // Add record to block
        self.data.push(MemtableRecord {
            value: record.value.clone(),
            record_type: record.record_type,
            key: key.clone(),
            lsn: record.lsn,
        });
        self.record_count += 1;
        self.data_size += record.record_length(key);

        BlockBuilderState::EnoughSpace
    }

    /// Finalize the current block and return its metadata and data
    pub fn build(self) -> Option<(Block, Vec<u8>)> {
        if self.data.is_empty() {
            return None;
        }

        let block = Block {
            offset: self.block_offset,
            first_key: self.first_key.unwrap(),
            last_key: self.last_key.unwrap(),
            record_count: self.record_count,
            data_size: self.data_size as u32,
            data: Some(self.data),
        };

        Some((block, vec![]))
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

impl Block {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = encode_block_header(
            &self.first_key,
            &self.last_key,
            self.record_count,
            self.data_size,
        );
        if let Some(records) = &self.data {
            for record in records {
                buf.extend_from_slice(&record.encode(&record.key));
            }
        }
        append_crc32(&mut buf);
        buf
    }

    pub fn decode<T: Read + Seek>(data: &mut T, offset: u64) -> Result<Self, DBError> {
        decode_memtable_block(decode_raw_block(data, offset)?, offset)
    }

    pub async fn async_decode<T: AsyncRead + AsyncSeek + Unpin>(
        data: &mut T,
    ) -> Result<Self, DBError> {
        decode_memtable_block(async_decode_raw_block(data).await?, 0)
    }
}

fn decode_memtable_block(raw: RawBlock, offset: u64) -> Result<Block, DBError> {
    let mut cursor = Cursor::new(raw.record_data);
    let mut records = Vec::with_capacity(raw.record_count as usize);
    for _ in 0..raw.record_count {
        records.push(MemtableRecord::decode(&mut cursor)?);
    }
    Ok(Block {
        offset,
        first_key: raw.first_key,
        last_key: raw.last_key,
        record_count: raw.record_count,
        data_size: raw.data_size,
        data: Some(records),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::record::RecordType;

    fn put_rec(value: &[u8], lsn: u64) -> MemtableRecord {
        MemtableRecord::new(value.to_vec(), RecordType::Put, lsn)
    }

    fn add_records(builder: &mut BlockBuilder, records: &[(&[u8], MemtableRecord)]) {
        for (key, record) in records {
            assert!(matches!(
                builder.add_record(&key.to_vec(), record),
                BlockBuilderState::EnoughSpace
            ));
        }
    }

    #[test]
    fn test_block_builder_initial_and_empty_states() {
        for offset in [0u64, 8192u64] {
            let builder = BlockBuilder::new(offset);
            assert!(builder.is_empty());
            assert_eq!(builder.size(), 0);
            assert!(builder.build().is_none());
        }
    }

    #[test]
    fn test_block_builder_add_and_build() {
        let mut builder = BlockBuilder::new(0);
        let r1 = put_rec(b"value1", 1000);
        let r2 = put_rec(b"value2", 2000);
        add_records(&mut builder, &[(b"key1", r1.clone()), (b"key2", r2.clone())]);

        assert!(!builder.is_empty());
        assert_eq!(builder.size(), 2);
        let expected_bytes = r1.record_length(&b"key1".to_vec()) + r2.record_length(&b"key2".to_vec());
        assert_eq!(builder.data_size, expected_bytes);

        let (block, data) = builder.build().unwrap();
        assert_eq!(block.offset, 0);
        assert_eq!(block.first_key, b"key1".to_vec());
        assert_eq!(block.last_key, b"key2".to_vec());
        assert_eq!(block.record_count, 2);
        assert!(data.is_empty());
    }

    #[test]
    fn test_block_builder_block_full() {
        let mut builder = BlockBuilder::new(0);
        add_records(&mut builder, &[(b"key1", put_rec(b"value1", 1000))]);

        let large = MemtableRecord::new(vec![0u8; SSTABLE_BLOCK_SIZE], RecordType::Put, 2000);
        match builder.add_record(&b"key2".to_vec(), &large) {
            BlockBuilderState::Full(block, block_data) => {
                assert_eq!(block.offset, 0);
                assert_eq!(block.first_key, b"key1".to_vec());
                assert_eq!(block.last_key, b"key1".to_vec());
                assert_eq!(block.record_count, 1);
                assert!(!block_data.is_empty());
            }
            BlockBuilderState::EnoughSpace => panic!("expected Full state"),
        }
    }

    #[test]
    fn test_block_builder_keys_and_delete_records() {
        let mut builder = BlockBuilder::new(0);
        add_records(
            &mut builder,
            &[
                (b"aaa", put_rec(b"value1", 1000)),
                (b"mmm", put_rec(b"value2", 2000)),
                (b"zzz", put_rec(b"value3", 3000)),
            ],
        );
        let (block, _) = builder.build().unwrap();
        assert_eq!(block.first_key, b"aaa".to_vec());
        assert_eq!(block.last_key, b"zzz".to_vec());
        assert_eq!(block.record_count, 3);

        let mut delete_builder = BlockBuilder::new(0);
        add_records(
            &mut delete_builder,
            &[
                (b"key1", put_rec(b"value1", 1000)),
                (b"key2", MemtableRecord::new(Vec::new(), RecordType::Delete, 2000)),
            ],
        );
        let (delete_block, _) = delete_builder.build().unwrap();
        assert_eq!(delete_block.record_count, 2);

        let mut empty_key_builder = BlockBuilder::new(0);
        add_records(&mut empty_key_builder, &[(b"", put_rec(b"", 1))]);
        let (empty_key_block, _) = empty_key_builder
            .build()
            .expect("single empty key block should build");
        assert!(empty_key_block.first_key.is_empty());
        assert!(empty_key_block.last_key.is_empty());
        assert_eq!(empty_key_block.record_count, 1);
    }

    #[test]
    fn test_block_encode_header_and_key_lengths() {
        let block = Block {
            offset: 0,
            first_key: b"first".to_vec(),
            last_key: b"last".to_vec(),
            record_count: 5,
            data_size: 100,
            data: None,
        };
        let encoded = block.encode();
        assert_eq!(encoded.len(), 4 + 5 + 4 + 4 + 4 + 4 + 4);
        assert_eq!(u32::from_be_bytes(encoded[0..4].try_into().unwrap()), 5);
        assert_eq!(u32::from_be_bytes(encoded[9..13].try_into().unwrap()), 4);
        assert_eq!(u32::from_be_bytes(encoded[17..21].try_into().unwrap()), 5);
        assert_eq!(u32::from_be_bytes(encoded[21..25].try_into().unwrap()), 100);
        assert_ne!(
            u32::from_be_bytes(encoded[encoded.len() - 4..].try_into().unwrap()),
            0
        );

        for (first_key, key_len) in [
            (b"k".to_vec(), 1u32),
            (b"short".to_vec(), 5),
            (vec![b'x'; 100], 100),
        ] {
            let block = Block {
                offset: 0,
                first_key,
                last_key: b"key".to_vec(),
                record_count: 1,
                data_size: 50,
                data: None,
            };
            let encoded = block.encode();
            assert!(!encoded.is_empty());
            assert_eq!(
                u32::from_be_bytes(encoded[0..4].try_into().unwrap()),
                key_len
            );
        }
    }
}
