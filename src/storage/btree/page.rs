use crate::error::DBError;
use crate::storage::btree::{FileId, PAGE_SIZE, PageId};
use crate::storage::checksum::{calculate_crc32, verify_crc32};

pub const CRC_SIZE: usize = 4;
pub const CRC_OFFSET: usize = PAGE_SIZE - CRC_SIZE;
pub const HEADER_MAGIC: &[u8; 8] = b"CEREDBPG";
pub const FORMAT_VERSION: u32 = 1;
pub const MAX_KEY_LEN: usize = 1024;
pub const MAX_INLINE_TOTAL_LEN: usize = 900;

pub const HEADER_SIZE: usize = 49;
pub const INTERNAL_HEADER_SIZE: usize = 16;
pub const LEAF_HEADER_SIZE: usize = 24;
pub const OVERFLOW_HEADER_SIZE: usize = 12;
pub const FREE_HEADER_SIZE: usize = 12;
pub const SLOT_SIZE: usize = 2;

pub const INTERNAL_USABLE_BYTES: usize = CRC_OFFSET - INTERNAL_HEADER_SIZE;
pub const LEAF_USABLE_BYTES: usize = CRC_OFFSET - LEAF_HEADER_SIZE;
pub const OVERFLOW_DATA_CAPACITY: usize = CRC_OFFSET - OVERFLOW_HEADER_SIZE;

const INLINE_PAYLOAD_FLAG: u8 = 0;
const OVERFLOW_PAYLOAD_FLAG: u8 = 1;
const LEAF_INLINE_OVERHEAD: usize = 5;
const LEAF_OVERFLOW_OVERHEAD: usize = 19;
const INTERNAL_CELL_OVERHEAD: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PageKind {
    Header = 1,
    Internal = 2,
    Leaf = 3,
    Overflow = 4,
    Free = 5,
}

impl PageKind {
    pub fn from_u8(raw: u8) -> Result<Self, DBError> {
        match raw {
            1 => Ok(Self::Header),
            2 => Ok(Self::Internal),
            3 => Ok(Self::Leaf),
            4 => Ok(Self::Overflow),
            5 => Ok(Self::Free),
            other => Err(DBError::Corrupted(format!("unknown btree page kind {other}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderPage {
    pub format_version: u32,
    pub file_id: FileId,
    pub schema_version: u32,
    pub root_page_id: PageId,
    pub free_list_head: PageId,
    pub page_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalEntry {
    pub key: Vec<u8>,
    pub right_child: PageId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalPage {
    pub first_child: PageId,
    pub entries: Vec<InternalEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeafPayload {
    Inline(Vec<u8>),
    Overflow { total_len: u64, first_page: PageId },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafEntry {
    pub key: Vec<u8>,
    pub payload: LeafPayload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafPage {
    pub prev_leaf: PageId,
    pub next_leaf: PageId,
    pub entries: Vec<LeafEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverflowPage {
    pub next_page: PageId,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreePage {
    pub next_free: PageId,
}

pub fn validate_key(key: &[u8]) -> Result<(), DBError> {
    if key.len() > MAX_KEY_LEN {
        return Err(DBError::StorageError(format!(
            "key length {} exceeds maximum {MAX_KEY_LEN}",
            key.len()
        )));
    }
    Ok(())
}

pub fn should_overflow(key_len: usize, value_len: usize) -> bool {
    value_len > 0 && key_len.saturating_add(value_len) > MAX_INLINE_TOTAL_LEN
}

pub fn seal_page(page: &mut [u8; PAGE_SIZE]) {
    let checksum = calculate_crc32(&page[..CRC_OFFSET]);
    page[CRC_OFFSET..PAGE_SIZE].copy_from_slice(&checksum.to_be_bytes());
}

pub fn verify_page_crc(page: &[u8; PAGE_SIZE]) -> Result<(), DBError> {
    let expected = u32::from_be_bytes(page[CRC_OFFSET..PAGE_SIZE].try_into()?);
    verify_crc32(&page[..CRC_OFFSET], expected)
}

pub fn peek_page_kind(page: &[u8; PAGE_SIZE]) -> Result<PageKind, DBError> {
    verify_page_crc(page)?;
    PageKind::from_u8(page[0])
}

pub fn leaf_entry_bytes(entry: &LeafEntry) -> usize {
    let cell_size = match &entry.payload {
        LeafPayload::Inline(value) => LEAF_INLINE_OVERHEAD + entry.key.len() + value.len(),
        LeafPayload::Overflow { .. } => LEAF_OVERFLOW_OVERHEAD + entry.key.len(),
    };
    SLOT_SIZE + cell_size
}

pub fn internal_entry_bytes(entry: &InternalEntry) -> usize {
    SLOT_SIZE + INTERNAL_CELL_OVERHEAD + entry.key.len()
}

fn read_bytes<const N: usize>(slice: &[u8], offset: usize, label: &str) -> Result<[u8; N], DBError> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| DBError::Corrupted(format!("{label} offset overflow")))?;
    let bytes = slice
        .get(offset..end)
        .ok_or_else(|| DBError::Corrupted(format!("truncated {label} field")))?;
    Ok(bytes.try_into()?)
}

fn write_bytes<const N: usize>(
    buf: &mut [u8],
    offset: usize,
    value: [u8; N],
    label: &str,
) -> Result<(), DBError> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| DBError::StorageError(format!("{label} write offset overflow")))?;
    let dest = buf
        .get_mut(offset..end)
        .ok_or_else(|| DBError::StorageError(format!("{label} write out of bounds")))?;
    dest.copy_from_slice(&value);
    Ok(())
}

fn read_u16(slice: &[u8], offset: usize) -> Result<u16, DBError> {
    Ok(u16::from_be_bytes(read_bytes(slice, offset, "u16")?))
}

fn read_u32(slice: &[u8], offset: usize) -> Result<u32, DBError> {
    Ok(u32::from_be_bytes(read_bytes(slice, offset, "u32")?))
}

fn read_u64(slice: &[u8], offset: usize) -> Result<u64, DBError> {
    Ok(u64::from_be_bytes(read_bytes(slice, offset, "u64")?))
}

fn write_u16(buf: &mut [u8], offset: usize, value: u16) -> Result<(), DBError> {
    write_bytes(buf, offset, value.to_be_bytes(), "u16")
}

fn write_u32(buf: &mut [u8], offset: usize, value: u32) -> Result<(), DBError> {
    write_bytes(buf, offset, value.to_be_bytes(), "u32")
}

fn write_u64(buf: &mut [u8], offset: usize, value: u64) -> Result<(), DBError> {
    write_bytes(buf, offset, value.to_be_bytes(), "u64")
}

fn expect_page_kind(page: &[u8; PAGE_SIZE], expected: PageKind, label: &str) -> Result<(), DBError> {
    if peek_page_kind(page)? != expected {
        return Err(DBError::Corrupted(format!("expected {label} page")));
    }
    Ok(())
}

fn decode_slotted_header(
    page: &[u8; PAGE_SIZE],
    expected: PageKind,
    header_size: usize,
    label: &str,
) -> Result<(usize, usize), DBError> {
    expect_page_kind(page, expected, label)?;
    let entry_count = usize::from(read_u16(page, 2)?);
    let free_end = usize::from(read_u16(page, 4)?);
    let slots_end = header_size
        .checked_add(entry_count.saturating_mul(SLOT_SIZE))
        .ok_or_else(|| DBError::Corrupted(format!("{label} slot area overflow")))?;
    if free_end > CRC_OFFSET || slots_end > free_end {
        return Err(DBError::Corrupted(format!("{label} page layout bounds invalid")));
    }
    Ok((entry_count, free_end))
}

fn check_sorted_key(
    prev: Option<&[u8]>,
    key: &[u8],
    as_storage_err: bool,
    label: &str,
) -> Result<(), DBError> {
    if prev.is_some_and(|p| p >= key) {
        let msg = if as_storage_err {
            format!("{label} keys must be strictly sorted")
        } else {
            format!("{label} keys are not strictly sorted")
        };
        return Err(if as_storage_err {
            DBError::StorageError(msg)
        } else {
            DBError::Corrupted(msg)
        });
    }
    Ok(())
}

fn alloc_slotted_cell(
    page: &mut [u8; PAGE_SIZE],
    header_size: usize,
    idx: usize,
    slots_end: usize,
    free_end: &mut usize,
    cell_size: usize,
    label: &str,
) -> Result<usize, DBError> {
    if *free_end < slots_end.saturating_add(cell_size) {
        return Err(DBError::StorageError(format!("{label} page overflow")));
    }
    *free_end -= cell_size;
    write_u16(page, header_size + idx * SLOT_SIZE, *free_end as u16)?;
    Ok(*free_end)
}

fn decode_slot_offset(
    page: &[u8; PAGE_SIZE],
    header_size: usize,
    idx: usize,
    free_end: usize,
    min_cell: usize,
    label: &str,
) -> Result<usize, DBError> {
    let slot_offset = usize::from(read_u16(page, header_size + idx * SLOT_SIZE)?);
    if slot_offset < free_end || slot_offset.saturating_add(min_cell) > CRC_OFFSET {
        return Err(DBError::Corrupted(format!("{label} slot offset out of range")));
    }
    Ok(slot_offset)
}

impl HeaderPage {
    pub fn encode(&self) -> Result<[u8; PAGE_SIZE], DBError> {
        if self.format_version != FORMAT_VERSION {
            return Err(DBError::StorageError(format!(
                "unsupported header format version {}",
                self.format_version
            )));
        }
        let mut page = [0u8; PAGE_SIZE];
        page[0] = PageKind::Header as u8;
        page[1..9].copy_from_slice(HEADER_MAGIC);
        write_u32(&mut page, 9, self.format_version)?;
        write_u64(&mut page, 13, self.file_id)?;
        write_u32(&mut page, 21, self.schema_version)?;
        write_u64(&mut page, 25, self.root_page_id)?;
        write_u64(&mut page, 33, self.free_list_head)?;
        write_u64(&mut page, 41, self.page_count)?;
        seal_page(&mut page);
        Ok(page)
    }

    pub fn decode(page: &[u8; PAGE_SIZE]) -> Result<Self, DBError> {
        expect_page_kind(page, PageKind::Header, "header")?;
        if &page[1..9] != HEADER_MAGIC {
            return Err(DBError::Corrupted("invalid btree header magic".into()));
        }
        let format_version = read_u32(page, 9)?;
        if format_version != FORMAT_VERSION {
            return Err(DBError::Corrupted(format!(
                "unsupported btree format version {format_version}"
            )));
        }
        let file_id = read_u64(page, 13)?;
        let schema_version = read_u32(page, 21)?;
        let root_page_id = read_u64(page, 25)?;
        let free_list_head = read_u64(page, 33)?;
        let page_count = read_u64(page, 41)?;
        if page_count < 2 {
            return Err(DBError::Corrupted(format!(
                "invalid page_count {page_count} in header"
            )));
        }
        if root_page_id == 0 || root_page_id >= page_count {
            return Err(DBError::Corrupted(format!(
                "invalid root_page_id {root_page_id} for page_count {page_count}"
            )));
        }
        if free_list_head >= page_count {
            return Err(DBError::Corrupted(format!(
                "invalid free_list_head {free_list_head} for page_count {page_count}"
            )));
        }
        Ok(Self {
            format_version,
            file_id,
            schema_version,
            root_page_id,
            free_list_head,
            page_count,
        })
    }
}

impl InternalPage {
    pub fn used_bytes(&self) -> usize {
        self.entries
            .iter()
            .fold(0usize, |acc, entry| acc.saturating_add(internal_entry_bytes(entry)))
    }

    pub fn fits(&self) -> bool {
        self.used_bytes() <= INTERNAL_USABLE_BYTES
    }

    pub fn encode(&self) -> Result<[u8; PAGE_SIZE], DBError> {
        if self.first_child == 0 {
            return Err(DBError::StorageError("internal first_child cannot be 0".into()));
        }
        let entry_count = u16::try_from(self.entries.len())
            .map_err(|_| DBError::StorageError("internal entry count overflow".into()))?;
        let mut page = [0u8; PAGE_SIZE];
        page[0] = PageKind::Internal as u8;
        write_u16(&mut page, 2, entry_count)?;
        write_u64(&mut page, 6, self.first_child)?;

        let slots_end = INTERNAL_HEADER_SIZE + self.entries.len() * SLOT_SIZE;
        let mut free_end = CRC_OFFSET;
        for (idx, entry) in self.entries.iter().enumerate() {
            validate_key(&entry.key)?;
            if entry.right_child == 0 {
                return Err(DBError::StorageError("internal right_child cannot be 0".into()));
            }
            check_sorted_key(
                idx.checked_sub(1).map(|i| self.entries[i].key.as_slice()),
                &entry.key,
                true,
                "internal",
            )?;
            let cell_size = INTERNAL_CELL_OVERHEAD + entry.key.len();
            let pos = alloc_slotted_cell(
                &mut page,
                INTERNAL_HEADER_SIZE,
                idx,
                slots_end,
                &mut free_end,
                cell_size,
                "internal",
            )?;
            let key_len = u16::try_from(entry.key.len())
                .map_err(|_| DBError::StorageError("internal key length overflow".into()))?;
            write_u16(&mut page, pos, key_len)?;
            write_u64(&mut page, pos + 2, entry.right_child)?;
            page[pos + 10..pos + 10 + entry.key.len()].copy_from_slice(&entry.key);
        }
        write_u16(&mut page, 4, free_end as u16)?;
        seal_page(&mut page);
        Ok(page)
    }

    pub fn decode(page: &[u8; PAGE_SIZE]) -> Result<Self, DBError> {
        let (entry_count, free_end) =
            decode_slotted_header(page, PageKind::Internal, INTERNAL_HEADER_SIZE, "internal")?;
        let first_child = read_u64(page, 6)?;
        if first_child == 0 {
            return Err(DBError::Corrupted("internal first_child is 0".into()));
        }

        let mut entries: Vec<InternalEntry> = Vec::with_capacity(entry_count);
        for idx in 0..entry_count {
            let slot_offset = decode_slot_offset(
                page,
                INTERNAL_HEADER_SIZE,
                idx,
                free_end,
                INTERNAL_CELL_OVERHEAD,
                "internal",
            )?;
            let key_len = usize::from(read_u16(page, slot_offset)?);
            if key_len > MAX_KEY_LEN {
                return Err(DBError::Corrupted("internal key exceeds maximum length".into()));
            }
            let right_child = read_u64(page, slot_offset + 2)?;
            if right_child == 0 {
                return Err(DBError::Corrupted("internal right_child is 0".into()));
            }
            let key_start = slot_offset + INTERNAL_CELL_OVERHEAD;
            let key_end = key_start
                .checked_add(key_len)
                .ok_or_else(|| DBError::Corrupted("internal key end overflow".into()))?;
            let key = page
                .get(key_start..key_end)
                .filter(|_| key_end <= CRC_OFFSET)
                .ok_or_else(|| DBError::Corrupted("internal key slice out of bounds".into()))?
                .to_vec();
            check_sorted_key(
                entries.last().map(|e| e.key.as_slice()),
                &key,
                false,
                "internal",
            )?;
            entries.push(InternalEntry { key, right_child });
        }
        Ok(Self {
            first_child,
            entries,
        })
    }
}

impl LeafPage {
    pub fn used_bytes(&self) -> usize {
        self.entries
            .iter()
            .fold(0usize, |acc, entry| acc.saturating_add(leaf_entry_bytes(entry)))
    }

    pub fn fits(&self) -> bool {
        self.used_bytes() <= LEAF_USABLE_BYTES
    }

    pub fn encode(&self) -> Result<[u8; PAGE_SIZE], DBError> {
        let entry_count = u16::try_from(self.entries.len())
            .map_err(|_| DBError::StorageError("leaf entry count overflow".into()))?;
        let mut page = [0u8; PAGE_SIZE];
        page[0] = PageKind::Leaf as u8;
        write_u16(&mut page, 2, entry_count)?;
        write_u64(&mut page, 6, self.prev_leaf)?;
        write_u64(&mut page, 14, self.next_leaf)?;

        let slots_end = LEAF_HEADER_SIZE + self.entries.len() * SLOT_SIZE;
        let mut free_end = CRC_OFFSET;
        for (idx, entry) in self.entries.iter().enumerate() {
            validate_key(&entry.key)?;
            check_sorted_key(
                idx.checked_sub(1).map(|i| self.entries[i].key.as_slice()),
                &entry.key,
                true,
                "leaf",
            )?;
            let key_len = u16::try_from(entry.key.len())
                .map_err(|_| DBError::StorageError("leaf key length overflow".into()))?;
            let cell_size = match &entry.payload {
                LeafPayload::Inline(value) => LEAF_INLINE_OVERHEAD + entry.key.len() + value.len(),
                LeafPayload::Overflow { first_page, .. } => {
                    if *first_page == 0 {
                        return Err(DBError::StorageError(
                            "leaf overflow first_page cannot be 0".into(),
                        ));
                    }
                    LEAF_OVERFLOW_OVERHEAD + entry.key.len()
                }
            };
            let pos = alloc_slotted_cell(
                &mut page,
                LEAF_HEADER_SIZE,
                idx,
                slots_end,
                &mut free_end,
                cell_size,
                "leaf",
            )?;
            write_u16(&mut page, pos, key_len)?;
            match &entry.payload {
                LeafPayload::Inline(value) => {
                    let val_len = u16::try_from(value.len()).map_err(|_| {
                        DBError::StorageError("leaf inline value length overflow".into())
                    })?;
                    page[pos + 2] = INLINE_PAYLOAD_FLAG;
                    write_u16(&mut page, pos + 3, val_len)?;
                    let key_start = pos + LEAF_INLINE_OVERHEAD;
                    let key_end = key_start + entry.key.len();
                    page[key_start..key_end].copy_from_slice(&entry.key);
                    page[key_end..key_end + value.len()].copy_from_slice(value);
                }
                LeafPayload::Overflow {
                    total_len,
                    first_page,
                } => {
                    page[pos + 2] = OVERFLOW_PAYLOAD_FLAG;
                    write_u64(&mut page, pos + 3, *total_len)?;
                    write_u64(&mut page, pos + 11, *first_page)?;
                    let key_start = pos + LEAF_OVERFLOW_OVERHEAD;
                    page[key_start..key_start + entry.key.len()].copy_from_slice(&entry.key);
                }
            }
        }
        write_u16(&mut page, 4, free_end as u16)?;
        seal_page(&mut page);
        Ok(page)
    }

    pub fn decode(page: &[u8; PAGE_SIZE]) -> Result<Self, DBError> {
        let (entry_count, free_end) =
            decode_slotted_header(page, PageKind::Leaf, LEAF_HEADER_SIZE, "leaf")?;
        let prev_leaf = read_u64(page, 6)?;
        let next_leaf = read_u64(page, 14)?;

        let mut entries: Vec<LeafEntry> = Vec::with_capacity(entry_count);
        for idx in 0..entry_count {
            let slot_offset = decode_slot_offset(page, LEAF_HEADER_SIZE, idx, free_end, 3, "leaf")?;
            let key_len = usize::from(read_u16(page, slot_offset)?);
            if key_len > MAX_KEY_LEN {
                return Err(DBError::Corrupted("leaf key exceeds maximum length".into()));
            }
            let (key, payload) = match page[slot_offset + 2] {
                INLINE_PAYLOAD_FLAG => {
                    let val_len = usize::from(read_u16(page, slot_offset + 3)?);
                    let key_start = slot_offset + LEAF_INLINE_OVERHEAD;
                    let key_end = key_start
                        .checked_add(key_len)
                        .ok_or_else(|| DBError::Corrupted("leaf key end overflow".into()))?;
                    let val_end = key_end
                        .checked_add(val_len)
                        .ok_or_else(|| DBError::Corrupted("leaf value end overflow".into()))?;
                    if val_end > CRC_OFFSET {
                        return Err(DBError::Corrupted("leaf inline cell out of bounds".into()));
                    }
                    (
                        page[key_start..key_end].to_vec(),
                        LeafPayload::Inline(page[key_end..val_end].to_vec()),
                    )
                }
                OVERFLOW_PAYLOAD_FLAG => {
                    if slot_offset.saturating_add(LEAF_OVERFLOW_OVERHEAD) > CRC_OFFSET {
                        return Err(DBError::Corrupted("leaf overflow header truncated".into()));
                    }
                    let total_len = read_u64(page, slot_offset + 3)?;
                    let first_page = read_u64(page, slot_offset + 11)?;
                    if first_page == 0 {
                        return Err(DBError::Corrupted("leaf overflow first_page is 0".into()));
                    }
                    let key_start = slot_offset + LEAF_OVERFLOW_OVERHEAD;
                    let key_end = key_start
                        .checked_add(key_len)
                        .ok_or_else(|| DBError::Corrupted("leaf overflow key end overflow".into()))?;
                    if key_end > CRC_OFFSET {
                        return Err(DBError::Corrupted("leaf overflow key out of bounds".into()));
                    }
                    (
                        page[key_start..key_end].to_vec(),
                        LeafPayload::Overflow {
                            total_len,
                            first_page,
                        },
                    )
                }
                other => {
                    return Err(DBError::Corrupted(format!(
                        "invalid leaf payload flag {other}"
                    )));
                }
            };
            check_sorted_key(entries.last().map(|e| e.key.as_slice()), &key, false, "leaf")?;
            entries.push(LeafEntry { key, payload });
        }
        Ok(Self {
            prev_leaf,
            next_leaf,
            entries,
        })
    }
}

impl OverflowPage {
    pub fn encode(&self) -> Result<[u8; PAGE_SIZE], DBError> {
        if self.data.len() > OVERFLOW_DATA_CAPACITY {
            return Err(DBError::StorageError(format!(
                "overflow page payload {} exceeds capacity {OVERFLOW_DATA_CAPACITY}",
                self.data.len()
            )));
        }
        let mut page = [0u8; PAGE_SIZE];
        page[0] = PageKind::Overflow as u8;
        let data_len = u16::try_from(self.data.len())
            .map_err(|_| DBError::StorageError("overflow data length overflow".into()))?;
        write_u16(&mut page, 2, data_len)?;
        write_u64(&mut page, 4, self.next_page)?;
        page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + self.data.len()]
            .copy_from_slice(&self.data);
        seal_page(&mut page);
        Ok(page)
    }

    pub fn decode(page: &[u8; PAGE_SIZE]) -> Result<Self, DBError> {
        expect_page_kind(page, PageKind::Overflow, "overflow")?;
        let data_len = usize::from(read_u16(page, 2)?);
        if data_len > OVERFLOW_DATA_CAPACITY {
            return Err(DBError::Corrupted(format!(
                "overflow data_len {data_len} exceeds capacity {OVERFLOW_DATA_CAPACITY}"
            )));
        }
        let next_page = read_u64(page, 4)?;
        let data = page[OVERFLOW_HEADER_SIZE..OVERFLOW_HEADER_SIZE + data_len].to_vec();
        Ok(Self { next_page, data })
    }
}

impl FreePage {
    pub fn encode(&self) -> Result<[u8; PAGE_SIZE], DBError> {
        let mut page = [0u8; PAGE_SIZE];
        page[0] = PageKind::Free as u8;
        write_u64(&mut page, 4, self.next_free)?;
        seal_page(&mut page);
        Ok(page)
    }

    pub fn decode(page: &[u8; PAGE_SIZE]) -> Result<Self, DBError> {
        expect_page_kind(page, PageKind::Free, "free")?;
        Ok(Self {
            next_free: read_u64(page, 4)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_round_trip_and_crc_failure() {
        let header = HeaderPage {
            format_version: FORMAT_VERSION,
            file_id: 7,
            schema_version: 3,
            root_page_id: 1,
            free_list_head: 2,
            page_count: 5,
        };
        let mut encoded = header.encode().unwrap();
        assert_eq!(HeaderPage::decode(&encoded).unwrap(), header);
        encoded[15] ^= 0x01;
        assert!(matches!(HeaderPage::decode(&encoded), Err(DBError::Corrupted(_))));
    }

    #[test]
    fn leaf_fits_two_max_keys_with_overflow_and_four_max_inline_entries() {
        let leaf_overflow = LeafPage {
            prev_leaf: 1,
            next_leaf: 3,
            entries: vec![
                LeafEntry {
                    key: vec![b'a'; MAX_KEY_LEN],
                    payload: LeafPayload::Overflow {
                        total_len: 20_000,
                        first_page: 10,
                    },
                },
                LeafEntry {
                    key: vec![b'b'; MAX_KEY_LEN],
                    payload: LeafPayload::Overflow {
                        total_len: 30_000,
                        first_page: 20,
                    },
                },
            ],
        };
        assert!(leaf_overflow.fits());
        assert_eq!(LeafPage::decode(&leaf_overflow.encode().unwrap()).unwrap(), leaf_overflow);

        let leaf_inline = LeafPage {
            prev_leaf: 0,
            next_leaf: 0,
            entries: (0..4u8)
                .map(|idx| LeafEntry {
                    key: vec![idx; 100],
                    payload: LeafPayload::Inline(vec![idx; 800]),
                })
                .collect(),
        };
        assert!(leaf_inline.fits());
        assert_eq!(LeafPage::decode(&leaf_inline.encode().unwrap()).unwrap(), leaf_inline);
    }

    #[test]
    fn internal_overflow_and_free_round_trips() {
        let internal = InternalPage {
            first_child: 2,
            entries: (0..3u8)
                .map(|idx| InternalEntry {
                    key: vec![idx; MAX_KEY_LEN],
                    right_child: u64::from(idx) + 3,
                })
                .collect(),
        };
        assert!(internal.fits());
        assert_eq!(InternalPage::decode(&internal.encode().unwrap()).unwrap(), internal);

        let overflow = OverflowPage {
            next_page: 9,
            data: vec![0x5a; OVERFLOW_DATA_CAPACITY],
        };
        assert_eq!(OverflowPage::decode(&overflow.encode().unwrap()).unwrap(), overflow);

        let free = FreePage { next_free: 4 };
        assert_eq!(FreePage::decode(&free.encode().unwrap()).unwrap(), free);
    }

    #[test]
    fn rejects_oversized_key() {
        assert!(matches!(
            validate_key(&vec![0u8; MAX_KEY_LEN + 1]),
            Err(DBError::StorageError(_))
        ));
    }
}
