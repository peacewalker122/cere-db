use fastbloom::BloomFilter;
use std::io::Read;

use crate::error::DBError;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;

// Wrapper around fastbloom's BloomFilter for efficient membership testing in SSTable blocks

const DEFAULT_BLOOM_SEED: u128 = 0;

#[derive(Clone, PartialEq, Eq)]
pub struct BloomFilterWrapper {
    filter: BloomFilter,
    seed: u128,
}

impl std::fmt::Debug for BloomFilterWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BloomFilterWrapper")
            .field("num_bits", &self.filter.num_bits())
            .field("num_hashes", &self.filter.num_hashes())
            .field("seed", &self.seed)
            .finish()
    }
}

impl BloomFilterWrapper {
    /// Create a new Bloom filter with specified number of bits and expected items
    pub fn new(num_bits: usize, expected_items: usize) -> Self {
        let seed = DEFAULT_BLOOM_SEED;
        BloomFilterWrapper {
            filter: BloomFilter::with_num_bits(num_bits)
                .seed(&seed)
                .expected_items(expected_items),
            seed,
        }
    }

    /// Create a Bloom filter optimized for expected number of items
    pub fn with_rate(expected_items: usize, false_positive_rate: f64) -> Self {
        let seed = DEFAULT_BLOOM_SEED;
        BloomFilterWrapper {
            filter: BloomFilter::with_false_pos(false_positive_rate)
                .seed(&seed)
                .expected_items(expected_items),
            seed,
        }
    }

    /// Insert a key into the Bloom filter
    pub fn insert(&mut self, key: &[u8]) {
        self.filter.insert(key);
    }

    /// Check if a key might be in the set
    pub fn contains(&self, key: &[u8]) -> bool {
        self.filter.contains(key)
    }

    /// Encode the Bloom filter to bytes
    /// Stores:
    /// [seed: u128][num_bits: u64][num_hashes: u32][bitmap_u64_words: u64][bitmap_words: ...]
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();

        // Write seed
        buf.extend_from_slice(&self.seed.to_be_bytes());

        // Write num_bits
        let num_bits = self.filter.num_bits() as u64;
        buf.extend_from_slice(&num_bits.to_be_bytes());

        // Write num_hashes
        let num_hashes = self.filter.num_hashes();
        buf.extend_from_slice(&num_hashes.to_be_bytes());

        // Write bitmap as u64 words (fastbloom uses u64 internally)
        let bitmap_slice = self.filter.as_slice();
        let num_words = bitmap_slice.len() as u64;
        buf.extend_from_slice(&num_words.to_be_bytes());
        log::debug!(
            "Encoding BloomFilter: seed={}, num_bits={}, num_hashes={}, num_words={}",
            self.seed,
            num_bits,
            num_hashes,
            num_words
        );

        // Write each u64 word as bytes
        for &word in bitmap_slice {
            buf.extend_from_slice(&word.to_be_bytes());
        }

        buf
    }

    pub fn decode<R: Read>(mut reader: R) -> Result<Self, DBError> {
        let mut header = [0u8; 36];
        reader.read_exact(&mut header)?;
        let (seed, _num_bits, num_hashes, num_words) = parse_header(&header);

        let mut buf = [0u8; 8];
        let mut bitmap_words = Vec::with_capacity(num_words);
        for _ in 0..num_words {
            reader.read_exact(&mut buf)?;
            bitmap_words.push(u64::from_be_bytes(buf));
        }

        Ok(from_words(seed, num_hashes, bitmap_words))
    }

    pub async fn async_decode<R: AsyncRead + Unpin>(async_reader: &mut R) -> Result<Self, DBError> {
        let mut header = [0u8; 36];
        async_reader.read_exact(&mut header).await?;
        let (seed, num_bits, num_hashes, num_words) = parse_header(&header);
        log::debug!(
            "Decoding BloomFilter: seed={}, num_bits={}, num_hashes={}, num_words={}",
            seed,
            num_bits,
            num_hashes,
            num_words
        );

        let mut buf = [0u8; 8];
        let mut bitmap_words = Vec::with_capacity(num_words);
        for _ in 0..num_words {
            async_reader.read_exact(&mut buf).await?;
            bitmap_words.push(u64::from_be_bytes(buf));
        }

        Ok(from_words(seed, num_hashes, bitmap_words))
    }

    pub fn clear(&mut self) {
        self.filter.clear();
    }
}

fn parse_header(header: &[u8; 36]) -> (u128, usize, u32, usize) {
    let seed = u128::from_be_bytes(header[0..16].try_into().unwrap());
    let num_bits = u64::from_be_bytes(header[16..24].try_into().unwrap()) as usize;
    let num_hashes = u32::from_be_bytes(header[24..28].try_into().unwrap());
    let num_words = u64::from_be_bytes(header[28..36].try_into().unwrap()) as usize;
    (seed, num_bits, num_hashes, num_words)
}

fn from_words(seed: u128, num_hashes: u32, bitmap_words: Vec<u64>) -> BloomFilterWrapper {
    let filter = BloomFilter::from_vec(bitmap_words)
        .seed(&seed)
        .hashes(num_hashes);
    BloomFilterWrapper { filter, seed }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn filter_with_keys(expected: usize, rate: f64, keys: &[&[u8]]) -> BloomFilterWrapper {
        let mut filter = BloomFilterWrapper::with_rate(expected, rate);
        for key in keys {
            filter.insert(key);
        }
        filter
    }

    fn assert_fruit_filter(filter: &BloomFilterWrapper) {
        for key in [b"apple".as_slice(), b"banana", b"cherry"] {
            assert!(filter.contains(key));
        }
        assert!(!filter.contains(b"dragonfruit"));
    }

    #[test]
    fn test_bloom_filter_basic() {
        let mut filter = filter_with_keys(100, 0.01, &[b"key1", b"key2", b"key3"]);
        for key in [b"key1".as_slice(), b"key2", b"key3"] {
            assert!(filter.contains(key));
        }
        assert!(!filter.contains(b"key4"));
        assert!(!filter.contains(b"nonexistent"));

        filter.clear();
        assert!(!filter.contains(b"key1"));
        assert!(!filter.contains(b"key2"));
    }

    #[test]
    fn test_bloom_filter_encode_decode() {
        let _ = env_logger::builder().is_test(true).try_init();
        let filter = filter_with_keys(100, 0.01, &[b"apple", b"banana", b"cherry"]);
        let encoded = filter.encode();
        log::info!("Encoded size: {} bytes", encoded.len());
        let decoded = BloomFilterWrapper::decode(Cursor::new(&encoded)).unwrap();
        assert_fruit_filter(&decoded);
    }

    #[tokio::test]
    async fn test_bloom_filter_encode_async_decode() {
        let filter = filter_with_keys(10000, 0.0001, &[b"apple", b"banana", b"cherry"]);
        let encoded = filter.encode();
        log::info!("Encoded size: {} bytes", encoded.len());
        let decoded = BloomFilterWrapper::async_decode(&mut Cursor::new(&encoded))
            .await
            .unwrap();
        assert_fruit_filter(&decoded);
    }

    #[test]
    fn test_bloom_filter_false_positive_rate() {
        let mut filter = BloomFilterWrapper::with_rate(1000, 0.01);
        for i in 0..1000 {
            filter.insert(format!("key{i}").as_bytes());
        }
        let test_count = 10000;
        let false_positives = (1000..1000 + test_count)
            .filter(|i| filter.contains(format!("key{i}").as_bytes()))
            .count();
        let fpr = false_positives as f64 / test_count as f64;
        log::info!("False positive rate: {:.4} (expected ~0.01)", fpr);
        assert!(fpr < 0.03, "False positive rate {} too high", fpr);
    }

    #[test]
    fn test_bloom_filter_no_false_negatives() {
        let keys: [&[u8]; 5] = [b"test1", b"test2", b"test3", b"test4", b"test5"];
        let filter = filter_with_keys(100, 0.01, &keys);
        for key in keys {
            assert!(
                filter.contains(key),
                "False negative for key: {:?}",
                String::from_utf8_lossy(key)
            );
        }
    }
}
