pub mod page;
pub mod store;
pub mod tree;
pub mod wal;

pub const PAGE_SIZE: usize = 4096;
pub const CATALOG_FILE_ID: FileId = 0;
pub const SQL_ROOT_MARKER: &str = "CEREDB-SQL-V1";

pub type PageId = u64;
pub type FileId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BTreeStats {
    pub page_count: u64,
    pub live_pages: u64,
    pub free_pages: u64,
    pub leaf_pages: u64,
    pub internal_pages: u64,
    pub overflow_pages: u64,
    pub height: u32,
}

pub use store::{PageTxn, PagerStore};
pub use tree::PagedBTree;
