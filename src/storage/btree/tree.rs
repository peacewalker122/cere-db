use std::collections::BTreeSet;
use std::ops::Bound;

use crate::error::DBError;
use crate::storage::btree::page::{
    FORMAT_VERSION, FreePage, HeaderPage, INTERNAL_USABLE_BYTES, InternalEntry, InternalPage,
    LEAF_USABLE_BYTES, LeafEntry, LeafPage, LeafPayload, OVERFLOW_DATA_CAPACITY, OverflowPage,
    PageKind, internal_entry_bytes, leaf_entry_bytes, peek_page_kind, should_overflow,
    validate_key,
};
use crate::storage::btree::store::{PageTxn, PagerStore};
use crate::storage::btree::{BTreeStats, FileId, PAGE_SIZE, PageId};

pub struct PagedBTree;

enum NodePage {
    Internal(InternalPage),
    Leaf(LeafPage),
}

fn read_raw_page(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    page_id: PageId,
) -> Result<[u8; PAGE_SIZE], DBError> {
    match txn {
        Some(active) => active.read_page(store, file_id, page_id),
        None => store.read_page(file_id, page_id),
    }
}

fn read_checked_page(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    page_id: PageId,
    page_count: u64,
    label: &str,
) -> Result<[u8; PAGE_SIZE], DBError> {
    if page_id == 0 || page_id >= page_count {
        return Err(DBError::Corrupted(format!(
            "{label} page_id {page_id} out of range for page_count {page_count}"
        )));
    }
    read_raw_page(store, txn, file_id, page_id)
}

fn read_header(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
) -> Result<HeaderPage, DBError> {
    let raw = read_raw_page(store, txn, file_id, 0)?;
    let header = HeaderPage::decode(&raw)?;
    if header.file_id != file_id {
        return Err(DBError::Corrupted(format!(
            "header file_id mismatch: expected {file_id}, got {}",
            header.file_id
        )));
    }
    Ok(header)
}

fn write_header(txn: &mut PageTxn, file_id: FileId, header: &HeaderPage) -> Result<(), DBError> {
    txn.write_page(file_id, 0, header.encode()?);
    Ok(())
}

fn read_node(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    page_id: PageId,
    page_count: u64,
) -> Result<NodePage, DBError> {
    let raw = read_checked_page(store, txn, file_id, page_id, page_count, "node")?;
    match peek_page_kind(&raw)? {
        PageKind::Internal => Ok(NodePage::Internal(InternalPage::decode(&raw)?)),
        PageKind::Leaf => Ok(NodePage::Leaf(LeafPage::decode(&raw)?)),
        other => Err(DBError::Corrupted(format!(
            "unexpected page kind {other:?} at node page {page_id}"
        ))),
    }
}

fn read_leaf(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    page_id: PageId,
    page_count: u64,
) -> Result<LeafPage, DBError> {
    let raw = read_checked_page(store, txn, file_id, page_id, page_count, "leaf")?;
    LeafPage::decode(&raw)
}

fn read_internal(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    page_id: PageId,
    page_count: u64,
) -> Result<InternalPage, DBError> {
    let raw = read_checked_page(store, txn, file_id, page_id, page_count, "internal")?;
    InternalPage::decode(&raw)
}

fn find_child_idx(entries: &[InternalEntry], key: &[u8]) -> usize {
    entries.partition_point(|entry| entry.key.as_slice() <= key)
}

fn child_at(page: &InternalPage, child_idx: usize) -> Result<PageId, DBError> {
    if child_idx == 0 {
        Ok(page.first_child)
    } else {
        page.entries
            .get(child_idx - 1)
            .map(|entry| entry.right_child)
            .ok_or_else(|| DBError::Corrupted(format!("internal child index {child_idx} invalid")))
    }
}

fn alloc_page(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
) -> Result<PageId, DBError> {
    if header.free_list_head != 0 {
        let page_id = header.free_list_head;
        if page_id >= header.page_count {
            return Err(DBError::Corrupted(format!(
                "freelist head {page_id} out of range for page_count {}",
                header.page_count
            )));
        }
        let free = FreePage::decode(&txn.read_page(store, file_id, page_id)?)?;
        if free.next_free >= header.page_count {
            return Err(DBError::Corrupted(format!(
                "freelist next_free {} out of range",
                free.next_free
            )));
        }
        header.free_list_head = free.next_free;
        Ok(page_id)
    } else {
        let page_id = header.page_count;
        header.page_count = header
            .page_count
            .checked_add(1)
            .ok_or_else(|| DBError::StorageError("page_count overflow".into()))?;
        Ok(page_id)
    }
}

fn free_page(
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    page_id: PageId,
) -> Result<(), DBError> {
    if page_id == 0 || page_id >= header.page_count {
        return Err(DBError::Corrupted(format!(
            "cannot free invalid page_id {page_id} for page_count {}",
            header.page_count
        )));
    }
    txn.write_page(
        file_id,
        page_id,
        FreePage {
            next_free: header.free_list_head,
        }
        .encode()?,
    );
    header.free_list_head = page_id;
    Ok(())
}

fn walk_overflow_chain(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    first_page: PageId,
    page_count: u64,
    visited: &mut BTreeSet<PageId>,
    mut on_page: impl FnMut(PageId, OverflowPage) -> Result<(), DBError>,
) -> Result<(), DBError> {
    let mut current = first_page;
    while current != 0 {
        if current >= page_count || !visited.insert(current) {
            return Err(DBError::Corrupted(format!(
                "corrupt overflow chain link {current}"
            )));
        }
        let overflow = OverflowPage::decode(&read_raw_page(store, txn, file_id, current)?)?;
        let next = overflow.next_page;
        on_page(current, overflow)?;
        current = next;
    }
    Ok(())
}

fn write_overflow_chain(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    data: &[u8],
) -> Result<PageId, DBError> {
    if data.is_empty() {
        return Err(DBError::StorageError(
            "cannot write empty overflow chain".into(),
        ));
    }
    let chunks: Vec<&[u8]> = data.chunks(OVERFLOW_DATA_CAPACITY).collect();
    let mut page_ids = Vec::with_capacity(chunks.len());
    for _ in 0..chunks.len() {
        page_ids.push(alloc_page(store, txn, file_id, header)?);
    }
    for (idx, chunk) in chunks.into_iter().enumerate() {
        let next_page = page_ids.get(idx + 1).copied().unwrap_or(0);
        txn.write_page(
            file_id,
            page_ids[idx],
            OverflowPage {
                next_page,
                data: chunk.to_vec(),
            }
            .encode()?,
        );
    }
    Ok(page_ids[0])
}

fn read_overflow_chain(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    first_page: PageId,
    total_len: u64,
    page_count: u64,
) -> Result<Vec<u8>, DBError> {
    let max_possible = page_count
        .saturating_sub(1)
        .saturating_mul(OVERFLOW_DATA_CAPACITY as u64);
    if total_len > max_possible {
        return Err(DBError::Corrupted(format!(
            "overflow total_len {total_len} exceeds file capacity {max_possible}"
        )));
    }
    let capacity = usize::try_from(total_len)
        .map_err(|_| DBError::Corrupted("overflow total_len exceeds usize".into()))?;
    let mut out = Vec::with_capacity(capacity.min(64 * 1024));
    let mut visited = BTreeSet::new();
    walk_overflow_chain(
        store,
        txn,
        file_id,
        first_page,
        page_count,
        &mut visited,
        |_, overflow| {
            let next_len = (out.len() as u64)
                .checked_add(overflow.data.len() as u64)
                .ok_or_else(|| DBError::Corrupted("overflow size sum overflow".into()))?;
            if next_len > total_len {
                return Err(DBError::Corrupted(format!(
                    "overflow chain exceeds declared length {total_len}"
                )));
            }
            out.extend_from_slice(&overflow.data);
            Ok(())
        },
    )?;
    if out.len() as u64 != total_len {
        return Err(DBError::Corrupted(format!(
            "overflow chain length mismatch: expected {total_len}, got {}",
            out.len()
        )));
    }
    Ok(out)
}

fn free_overflow_chain(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    first_page: PageId,
) -> Result<(), DBError> {
    let mut visited = BTreeSet::new();
    let mut to_free = Vec::new();
    walk_overflow_chain(
        store,
        Some(txn),
        file_id,
        first_page,
        header.page_count,
        &mut visited,
        |page_id, _| {
            to_free.push(page_id);
            Ok(())
        },
    )?;
    for page_id in to_free {
        free_page(txn, file_id, header, page_id)?;
    }
    Ok(())
}

fn encode_payload(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    key: &[u8],
    value: &[u8],
) -> Result<LeafPayload, DBError> {
    if should_overflow(key.len(), value.len()) {
        Ok(LeafPayload::Overflow {
            total_len: value.len() as u64,
            first_page: write_overflow_chain(store, txn, file_id, header, value)?,
        })
    } else {
        Ok(LeafPayload::Inline(value.to_vec()))
    }
}

fn resolve_payload(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    page_count: u64,
    payload: &LeafPayload,
) -> Result<Vec<u8>, DBError> {
    match payload {
        LeafPayload::Inline(value) => Ok(value.clone()),
        LeafPayload::Overflow {
            total_len,
            first_page,
        } => read_overflow_chain(store, txn, file_id, *first_page, *total_len, page_count),
    }
}

fn descend_with_path(
    store: &PagerStore,
    txn: &PageTxn,
    file_id: FileId,
    header: &HeaderPage,
    key: &[u8],
) -> Result<(Vec<(PageId, InternalPage, usize)>, PageId, LeafPage), DBError> {
    let mut path = Vec::new();
    let mut current = header.root_page_id;
    let mut depth = 0u64;
    loop {
        depth += 1;
        if depth > header.page_count {
            return Err(DBError::Corrupted("cycle detected while descending btree".into()));
        }
        match read_node(store, Some(txn), file_id, current, header.page_count)? {
            NodePage::Internal(internal) => {
                let child_idx = find_child_idx(&internal.entries, key);
                let next_page = child_at(&internal, child_idx)?;
                path.push((current, internal, child_idx));
                current = next_page;
            }
            NodePage::Leaf(leaf) => return Ok((path, current, leaf)),
        }
    }
}

fn descend_leaf(
    store: &PagerStore,
    txn: Option<&PageTxn>,
    file_id: FileId,
    header: &HeaderPage,
    key: Option<&[u8]>,
) -> Result<(PageId, LeafPage), DBError> {
    let mut current = header.root_page_id;
    let mut depth = 0u64;
    loop {
        depth += 1;
        if depth > header.page_count {
            return Err(DBError::Corrupted("cycle detected while searching btree".into()));
        }
        match read_node(store, txn, file_id, current, header.page_count)? {
            NodePage::Internal(internal) => {
                current = match key {
                    Some(k) => child_at(&internal, find_child_idx(&internal.entries, k))?,
                    None => internal.first_child,
                };
            }
            NodePage::Leaf(leaf) => return Ok((current, leaf)),
        }
    }
}

fn update_best_split(
    best: &mut Option<(usize, usize)>,
    split_at: usize,
    left_bytes: usize,
    right_bytes: usize,
    usable: usize,
) {
    if left_bytes <= usable && right_bytes <= usable {
        let diff = left_bytes.abs_diff(right_bytes);
        if best.is_none_or(|(_, best_diff)| diff < best_diff) {
            *best = Some((split_at, diff));
        }
    }
}

fn choose_leaf_split(entries: &[LeafEntry]) -> Result<usize, DBError> {
    if entries.len() < 2 {
        return Err(DBError::StorageError("cannot split leaf with fewer than 2 entries".into()));
    }
    let total: usize = entries.iter().map(leaf_entry_bytes).sum();
    let mut left_bytes = 0usize;
    let mut best = None;
    for (idx, entry) in entries.iter().enumerate() {
        left_bytes += leaf_entry_bytes(entry);
        let split_at = idx + 1;
        if split_at >= entries.len() {
            break;
        }
        update_best_split(&mut best, split_at, left_bytes, total - left_bytes, LEAF_USABLE_BYTES);
    }
    best.map(|(idx, _)| idx)
        .ok_or_else(|| DBError::StorageError("unable to find valid leaf split point".into()))
}

fn choose_internal_split(entries: &[InternalEntry]) -> Result<usize, DBError> {
    if entries.len() < 3 {
        return Err(DBError::StorageError(
            "cannot split internal page with fewer than 3 entries".into(),
        ));
    }
    let total: usize = entries.iter().map(internal_entry_bytes).sum();
    let mut left_bytes = 0usize;
    let mut best = None;
    for split_at in 1..entries.len() - 1 {
        left_bytes += internal_entry_bytes(&entries[split_at - 1]);
        let right_bytes = total - left_bytes - internal_entry_bytes(&entries[split_at]);
        update_best_split(&mut best, split_at, left_bytes, right_bytes, INTERNAL_USABLE_BYTES);
    }
    best.map(|(idx, _)| idx)
        .ok_or_else(|| DBError::StorageError("unable to find valid internal split point".into()))
}

fn write_new_root(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    first_child: PageId,
    key: Vec<u8>,
    right_child: PageId,
) -> Result<(), DBError> {
    let new_root_id = alloc_page(store, txn, file_id, header)?;
    let new_root = InternalPage {
        first_child,
        entries: vec![InternalEntry { key, right_child }],
    };
    txn.write_page(file_id, new_root_id, new_root.encode()?);
    header.root_page_id = new_root_id;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert_into_parent(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    path: &mut Vec<(PageId, InternalPage, usize)>,
    left_id: PageId,
    promoted_key: Vec<u8>,
    right_id: PageId,
) -> Result<(), DBError> {
    if let Some((parent_id, mut parent, child_idx)) = path.pop() {
        parent.entries.insert(
            child_idx,
            InternalEntry {
                key: promoted_key,
                right_child: right_id,
            },
        );
        propagate_internal_split(store, txn, file_id, header, path, parent_id, parent)
    } else {
        write_new_root(store, txn, file_id, header, left_id, promoted_key, right_id)
    }
}

fn propagate_internal_split(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    path: &mut Vec<(PageId, InternalPage, usize)>,
    mut current_id: PageId,
    mut current: InternalPage,
) -> Result<(), DBError> {
    loop {
        if current.fits() {
            txn.write_page(file_id, current_id, current.encode()?);
            return Ok(());
        }
        let split_at = choose_internal_split(&current.entries)?;
        let mut right_entries = current.entries.split_off(split_at);
        let promoted = right_entries.remove(0);
        let right_id = alloc_page(store, txn, file_id, header)?;
        let right_page = InternalPage {
            first_child: promoted.right_child,
            entries: right_entries,
        };
        txn.write_page(file_id, current_id, current.encode()?);
        txn.write_page(file_id, right_id, right_page.encode()?);

        if let Some((parent_id, mut parent, child_idx)) = path.pop() {
            parent.entries.insert(
                child_idx,
                InternalEntry {
                    key: promoted.key,
                    right_child: right_id,
                },
            );
            current_id = parent_id;
            current = parent;
        } else {
            return write_new_root(store, txn, file_id, header, current_id, promoted.key, right_id);
        }
    }
}

fn can_borrow_from(
    donor_len: usize,
    donor_bytes: usize,
    receiver_empty: bool,
    receiver_bytes: usize,
    added_bytes: usize,
    usable: usize,
) -> bool {
    donor_len >= 2
        && (receiver_empty || (donor_bytes > receiver_bytes && receiver_bytes + added_bytes <= usable))
}

fn merged_leaf_fits(left: &[LeafEntry], right: &[LeafEntry]) -> bool {
    left.iter()
        .chain(right.iter())
        .map(leaf_entry_bytes)
        .sum::<usize>()
        <= LEAF_USABLE_BYTES
}

fn merged_internal_fits(
    left: &[InternalEntry],
    sep_key: &[u8],
    right: &[InternalEntry],
) -> bool {
    let sep_size = internal_entry_bytes(&InternalEntry {
        key: sep_key.to_vec(),
        right_child: 1,
    });
    left.iter()
        .chain(right.iter())
        .map(internal_entry_bytes)
        .sum::<usize>()
        .saturating_add(sep_size)
        <= INTERNAL_USABLE_BYTES
}

#[allow(clippy::too_many_arguments)]
fn merge_leaves(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    path: &mut Vec<(PageId, InternalPage, usize)>,
    parent_id: PageId,
    mut parent: InternalPage,
    sep_idx: usize,
    left_id: PageId,
    mut left: LeafPage,
    right_id: PageId,
    right: LeafPage,
) -> Result<(), DBError> {
    let after_id = right.next_leaf;
    left.entries.extend(right.entries);
    left.next_leaf = after_id;
    txn.write_page(file_id, left_id, left.encode()?);
    if after_id != 0 {
        let mut after = read_leaf(store, Some(txn), file_id, after_id, header.page_count)?;
        after.prev_leaf = left_id;
        txn.write_page(file_id, after_id, after.encode()?);
    }
    free_page(txn, file_id, header, right_id)?;
    parent.entries.remove(sep_idx);
    rebalance_internal(store, txn, file_id, header, path, parent_id, parent)
}

#[allow(clippy::too_many_arguments)]
fn merge_internals(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    path: &mut Vec<(PageId, InternalPage, usize)>,
    parent_id: PageId,
    mut parent: InternalPage,
    sep_idx: usize,
    left_id: PageId,
    mut left: InternalPage,
    right_id: PageId,
    right: InternalPage,
) -> Result<(), DBError> {
    let sep = parent.entries.remove(sep_idx);
    left.entries.push(InternalEntry {
        key: sep.key,
        right_child: right.first_child,
    });
    left.entries.extend(right.entries);
    txn.write_page(file_id, left_id, left.encode()?);
    free_page(txn, file_id, header, right_id)?;
    rebalance_internal(store, txn, file_id, header, path, parent_id, parent)
}

fn rebalance_leaf(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    path: &mut Vec<(PageId, InternalPage, usize)>,
    leaf_id: PageId,
    mut leaf: LeafPage,
) -> Result<(), DBError> {
    if (!leaf.entries.is_empty() && leaf.used_bytes() >= LEAF_USABLE_BYTES / 2)
        || path.is_empty()
    {
        txn.write_page(file_id, leaf_id, leaf.encode()?);
        return Ok(());
    }
    let (parent_id, mut parent, child_idx) = path.pop().unwrap();

    if child_idx > 0 {
        let left_id = child_at(&parent, child_idx - 1)?;
        let mut left = read_leaf(store, Some(txn), file_id, left_id, header.page_count)?;
        if merged_leaf_fits(&left.entries, &leaf.entries) {
            return merge_leaves(
                store, txn, file_id, header, path, parent_id, parent, child_idx - 1, left_id, left,
                leaf_id, leaf,
            );
        }
        let added = leaf_entry_bytes(&left.entries[left.entries.len() - 1]);
        if can_borrow_from(
            left.entries.len(),
            left.used_bytes(),
            leaf.entries.is_empty(),
            leaf.used_bytes(),
            added,
            LEAF_USABLE_BYTES,
        ) && let Some(moved) = left.entries.pop()
        {
            parent.entries[child_idx - 1].key = moved.key.clone();
            leaf.entries.insert(0, moved);
            txn.write_page(file_id, left_id, left.encode()?);
            txn.write_page(file_id, leaf_id, leaf.encode()?);
            return propagate_internal_split(store, txn, file_id, header, path, parent_id, parent);
        }
    }

    if child_idx < parent.entries.len() {
        let right_id = child_at(&parent, child_idx + 1)?;
        let mut right = read_leaf(store, Some(txn), file_id, right_id, header.page_count)?;
        if merged_leaf_fits(&leaf.entries, &right.entries) {
            return merge_leaves(
                store, txn, file_id, header, path, parent_id, parent, child_idx, leaf_id, leaf,
                right_id, right,
            );
        }
        if can_borrow_from(
            right.entries.len(),
            right.used_bytes(),
            leaf.entries.is_empty(),
            leaf.used_bytes(),
            leaf_entry_bytes(&right.entries[0]),
            LEAF_USABLE_BYTES,
        ) {
            let moved = right.entries.remove(0);
            parent.entries[child_idx].key = right.entries[0].key.clone();
            leaf.entries.push(moved);
            txn.write_page(file_id, leaf_id, leaf.encode()?);
            txn.write_page(file_id, right_id, right.encode()?);
            return propagate_internal_split(store, txn, file_id, header, path, parent_id, parent);
        }
    }

    txn.write_page(file_id, leaf_id, leaf.encode()?);
    txn.write_page(file_id, parent_id, parent.encode()?);
    Ok(())
}

fn rebalance_internal(
    store: &PagerStore,
    txn: &mut PageTxn,
    file_id: FileId,
    header: &mut HeaderPage,
    path: &mut Vec<(PageId, InternalPage, usize)>,
    node_id: PageId,
    mut node: InternalPage,
) -> Result<(), DBError> {
    let Some((parent_id, mut parent, child_idx)) = path.pop() else {
        if node.entries.is_empty() {
            header.root_page_id = node.first_child;
            free_page(txn, file_id, header, node_id)?;
        } else {
            txn.write_page(file_id, node_id, node.encode()?);
        }
        return Ok(());
    };
    if !node.entries.is_empty() && node.used_bytes() >= INTERNAL_USABLE_BYTES / 2 {
        path.push((parent_id, parent, child_idx));
        txn.write_page(file_id, node_id, node.encode()?);
        return Ok(());
    }

    if child_idx > 0 {
        let left_id = child_at(&parent, child_idx - 1)?;
        let mut left = read_internal(store, Some(txn), file_id, left_id, header.page_count)?;
        if merged_internal_fits(&left.entries, &parent.entries[child_idx - 1].key, &node.entries) {
            return merge_internals(
                store, txn, file_id, header, path, parent_id, parent, child_idx - 1, left_id, left,
                node_id, node,
            );
        }
        let down_entry = InternalEntry {
            key: parent.entries[child_idx - 1].key.clone(),
            right_child: node.first_child,
        };
        if can_borrow_from(
            left.entries.len(),
            left.used_bytes(),
            node.entries.is_empty(),
            node.used_bytes(),
            internal_entry_bytes(&down_entry),
            INTERNAL_USABLE_BYTES,
        ) && let Some(moved) = left.entries.pop()
        {
            node.first_child = moved.right_child;
            node.entries.insert(0, down_entry);
            parent.entries[child_idx - 1].key = moved.key;
            txn.write_page(file_id, left_id, left.encode()?);
            txn.write_page(file_id, node_id, node.encode()?);
            return propagate_internal_split(store, txn, file_id, header, path, parent_id, parent);
        }
    }

    if child_idx < parent.entries.len() {
        let right_id = child_at(&parent, child_idx + 1)?;
        let mut right = read_internal(store, Some(txn), file_id, right_id, header.page_count)?;
        if merged_internal_fits(&node.entries, &parent.entries[child_idx].key, &right.entries) {
            return merge_internals(
                store, txn, file_id, header, path, parent_id, parent, child_idx, node_id, node,
                right_id, right,
            );
        }
        let down_entry = InternalEntry {
            key: parent.entries[child_idx].key.clone(),
            right_child: right.first_child,
        };
        if can_borrow_from(
            right.entries.len(),
            right.used_bytes(),
            node.entries.is_empty(),
            node.used_bytes(),
            internal_entry_bytes(&down_entry),
            INTERNAL_USABLE_BYTES,
        ) {
            let moved = right.entries.remove(0);
            right.first_child = moved.right_child;
            node.entries.push(down_entry);
            parent.entries[child_idx].key = moved.key;
            txn.write_page(file_id, node_id, node.encode()?);
            txn.write_page(file_id, right_id, right.encode()?);
            return propagate_internal_split(store, txn, file_id, header, path, parent_id, parent);
        }
    }

    txn.write_page(file_id, node_id, node.encode()?);
    txn.write_page(file_id, parent_id, parent.encode()?);
    Ok(())
}

fn verify_leaf_links(leaf_links: &[(PageId, PageId, PageId)]) -> Result<(), DBError> {
    if leaf_links.is_empty() {
        return Err(DBError::Corrupted("tree contains no leaf pages".into()));
    }
    if leaf_links[0].1 != 0 {
        return Err(DBError::Corrupted("leftmost leaf prev_leaf is non-zero".into()));
    }
    if leaf_links[leaf_links.len() - 1].2 != 0 {
        return Err(DBError::Corrupted("rightmost leaf next_leaf is non-zero".into()));
    }
    for pair in leaf_links.windows(2) {
        if pair[0].2 != pair[1].0 || pair[1].1 != pair[0].0 {
            return Err(DBError::Corrupted(format!(
                "broken leaf doubly-linked list between {} and {}",
                pair[0].0, pair[1].0
            )));
        }
    }
    Ok(())
}

fn verify_freelist(
    store: &PagerStore,
    file_id: FileId,
    header: &HeaderPage,
    seen_pages: &mut BTreeSet<PageId>,
) -> Result<u64, DBError> {
    let mut free_pages = 0u64;
    let mut free_cursor = header.free_list_head;
    while free_cursor != 0 {
        if free_cursor >= header.page_count || !seen_pages.insert(free_cursor) {
            return Err(DBError::Corrupted(format!(
                "cycle or overlap in freelist at page {free_cursor}"
            )));
        }
        free_cursor = FreePage::decode(&store.read_page(file_id, free_cursor)?)?.next_free;
        free_pages += 1;
    }
    Ok(free_pages)
}

fn check_bounds(
    key: &[u8],
    min_bound: Option<&[u8]>,
    max_bound: Option<&[u8]>,
    strict_min: bool,
    page_id: PageId,
    label: &str,
) -> Result<(), DBError> {
    if let Some(lo) = min_bound
        && (if strict_min { key <= lo } else { key < lo })
    {
        return Err(DBError::Corrupted(format!(
            "{label} violates lower bound on page {page_id}"
        )));
    }
    if let Some(hi) = max_bound
        && key >= hi
    {
        return Err(DBError::Corrupted(format!(
            "{label} violates upper bound on page {page_id}"
        )));
    }
    Ok(())
}

impl PagedBTree {
    pub fn init_file(
        txn: &mut PageTxn,
        file_id: FileId,
        schema_version: u32,
    ) -> Result<(), DBError> {
        txn.create_file(file_id);
        let header = HeaderPage {
            format_version: FORMAT_VERSION,
            file_id,
            schema_version,
            root_page_id: 1,
            free_list_head: 0,
            page_count: 2,
        };
        let empty_leaf = LeafPage {
            prev_leaf: 0,
            next_leaf: 0,
            entries: Vec::new(),
        };
        txn.write_page(file_id, 0, header.encode()?);
        txn.write_page(file_id, 1, empty_leaf.encode()?);
        Ok(())
    }

    pub fn get(
        store: &PagerStore,
        txn: Option<&PageTxn>,
        file_id: FileId,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DBError> {
        validate_key(key)?;
        let header = read_header(store, txn, file_id)?;
        let (_, leaf) = descend_leaf(store, txn, file_id, &header, Some(key))?;
        match leaf.entries.binary_search_by(|entry| entry.key.as_slice().cmp(key)) {
            Ok(idx) => Ok(Some(resolve_payload(
                store,
                txn,
                file_id,
                header.page_count,
                &leaf.entries[idx].payload,
            )?)),
            Err(_) => Ok(None),
        }
    }

    pub fn put(
        store: &PagerStore,
        txn: &mut PageTxn,
        file_id: FileId,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>, DBError> {
        validate_key(key)?;
        let mut header = read_header(store, Some(txn), file_id)?;
        let (mut path, leaf_id, mut leaf) = descend_with_path(store, txn, file_id, &header, key)?;

        let old_value = match leaf.entries.binary_search_by(|entry| entry.key.as_slice().cmp(key)) {
            Ok(idx) => {
                let existing_payload = leaf.entries[idx].payload.clone();
                let previous = resolve_payload(
                    store,
                    Some(txn),
                    file_id,
                    header.page_count,
                    &existing_payload,
                )?;
                if let LeafPayload::Overflow { first_page, .. } = existing_payload {
                    free_overflow_chain(store, txn, file_id, &mut header, first_page)?;
                }
                leaf.entries[idx].payload =
                    encode_payload(store, txn, file_id, &mut header, key, value)?;
                Some(previous)
            }
            Err(idx) => {
                let payload = encode_payload(store, txn, file_id, &mut header, key, value)?;
                leaf.entries.insert(
                    idx,
                    LeafEntry {
                        key: key.to_vec(),
                        payload,
                    },
                );
                None
            }
        };

        if leaf.fits() {
            txn.write_page(file_id, leaf_id, leaf.encode()?);
            write_header(txn, file_id, &header)?;
            return Ok(old_value);
        }

        let split_at = choose_leaf_split(&leaf.entries)?;
        let right_entries = leaf.entries.split_off(split_at);
        let promoted_key = right_entries[0].key.clone();
        let right_id = alloc_page(store, txn, file_id, &mut header)?;
        let old_next = leaf.next_leaf;
        let right_leaf = LeafPage {
            prev_leaf: leaf_id,
            next_leaf: old_next,
            entries: right_entries,
        };
        leaf.next_leaf = right_id;

        if old_next != 0 {
            let mut next_leaf = read_leaf(store, Some(txn), file_id, old_next, header.page_count)?;
            next_leaf.prev_leaf = right_id;
            txn.write_page(file_id, old_next, next_leaf.encode()?);
        }
        txn.write_page(file_id, leaf_id, leaf.encode()?);
        txn.write_page(file_id, right_id, right_leaf.encode()?);
        insert_into_parent(
            store,
            txn,
            file_id,
            &mut header,
            &mut path,
            leaf_id,
            promoted_key,
            right_id,
        )?;
        write_header(txn, file_id, &header)?;
        Ok(old_value)
    }

    pub fn delete(
        store: &PagerStore,
        txn: &mut PageTxn,
        file_id: FileId,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DBError> {
        validate_key(key)?;
        let mut header = read_header(store, Some(txn), file_id)?;
        let (mut path, leaf_id, mut leaf) = descend_with_path(store, txn, file_id, &header, key)?;

        let Ok(idx) = leaf.entries.binary_search_by(|entry| entry.key.as_slice().cmp(key)) else {
            return Ok(None);
        };
        let removed = leaf.entries.remove(idx);
        let old_value = resolve_payload(
            store,
            Some(txn),
            file_id,
            header.page_count,
            &removed.payload,
        )?;
        if let LeafPayload::Overflow { first_page, .. } = removed.payload {
            free_overflow_chain(store, txn, file_id, &mut header, first_page)?;
        }

        rebalance_leaf(store, txn, file_id, &mut header, &mut path, leaf_id, leaf)?;
        write_header(txn, file_id, &header)?;
        Ok(Some(old_value))
    }

    pub fn scan_range(
        store: &PagerStore,
        txn: Option<&PageTxn>,
        file_id: FileId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
        let header = read_header(store, txn, file_id)?;
        let start_key = match start {
            Bound::Unbounded => None,
            Bound::Included(key) | Bound::Excluded(key) => Some(key),
        };
        let (mut leaf_id, mut leaf) = descend_leaf(store, txn, file_id, &header, start_key)?;

        let mut results = Vec::new();
        let mut visited = BTreeSet::new();
        loop {
            if !visited.insert(leaf_id) {
                return Err(DBError::Corrupted(format!(
                    "cycle in leaf next_leaf chain at page {leaf_id}"
                )));
            }
            for entry in &leaf.entries {
                let key = entry.key.as_slice();
                if match start {
                    Bound::Unbounded => false,
                    Bound::Included(s) => key < s,
                    Bound::Excluded(s) => key <= s,
                } {
                    continue;
                }
                if match end {
                    Bound::Unbounded => false,
                    Bound::Included(e) => key > e,
                    Bound::Excluded(e) => key >= e,
                } {
                    return Ok(results);
                }
                let value =
                    resolve_payload(store, txn, file_id, header.page_count, &entry.payload)?;
                results.push((entry.key.clone(), value));
            }
            if leaf.next_leaf == 0 {
                break;
            }
            leaf_id = leaf.next_leaf;
            leaf = read_leaf(store, txn, file_id, leaf_id, header.page_count)?;
        }
        Ok(results)
    }

    pub fn verify(store: &PagerStore, file_id: FileId) -> Result<BTreeStats, DBError> {
        let header = read_header(store, None, file_id)?;
        let file_len = std::fs::metadata(store.partition_path(file_id))?.len();
        let expected_len = header
            .page_count
            .checked_mul(PAGE_SIZE as u64)
            .ok_or_else(|| DBError::Corrupted("expected file length overflow".into()))?;
        if file_len != expected_len {
            return Err(DBError::Corrupted(format!(
                "file {file_id} length mismatch: expected {expected_len}, got {file_len}"
            )));
        }

        let mut seen_pages = BTreeSet::new();
        let mut leaf_links = Vec::new();
        let mut leaf_pages = 0u64;
        let mut internal_pages = 0u64;
        let mut overflow_pages = 0u64;
        let mut leaf_height: Option<u32> = None;

        struct Frame {
            page_id: PageId,
            depth: u32,
            min_bound: Option<Vec<u8>>,
            max_bound: Option<Vec<u8>>,
        }

        let mut stack = vec![Frame {
            page_id: header.root_page_id,
            depth: 1,
            min_bound: None,
            max_bound: None,
        }];

        while let Some(frame) = stack.pop() {
            if frame.page_id == 0 || frame.page_id >= header.page_count {
                return Err(DBError::Corrupted(format!(
                    "page_id {} out of range in verify",
                    frame.page_id
                )));
            }
            if !seen_pages.insert(frame.page_id) {
                return Err(DBError::Corrupted(format!(
                    "page {} referenced more than once",
                    frame.page_id
                )));
            }

            match read_node(store, None, file_id, frame.page_id, header.page_count)? {
                NodePage::Internal(internal) => {
                    if internal.entries.is_empty() {
                        return Err(DBError::Corrupted(format!(
                            "internal page {} has no entries",
                            frame.page_id
                        )));
                    }
                    internal_pages += 1;
                    for entry in &internal.entries {
                        check_bounds(
                            &entry.key,
                            frame.min_bound.as_deref(),
                            frame.max_bound.as_deref(),
                            true,
                            frame.page_id,
                            "internal separator",
                        )?;
                    }
                    for idx in (0..internal.entries.len()).rev() {
                        let hi = internal
                            .entries
                            .get(idx + 1)
                            .map(|entry| entry.key.clone())
                            .or_else(|| frame.max_bound.clone());
                        stack.push(Frame {
                            page_id: internal.entries[idx].right_child,
                            depth: frame.depth + 1,
                            min_bound: Some(internal.entries[idx].key.clone()),
                            max_bound: hi,
                        });
                    }
                    stack.push(Frame {
                        page_id: internal.first_child,
                        depth: frame.depth + 1,
                        min_bound: frame.min_bound,
                        max_bound: Some(internal.entries[0].key.clone()),
                    });
                }
                NodePage::Leaf(leaf) => {
                    if frame.page_id != header.root_page_id && leaf.entries.is_empty() {
                        return Err(DBError::Corrupted(format!(
                            "non-root leaf page {} is empty",
                            frame.page_id
                        )));
                    }
                    match leaf_height {
                        None => leaf_height = Some(frame.depth),
                        Some(expected) if expected != frame.depth => {
                            return Err(DBError::Corrupted(format!(
                                "non-uniform leaf height: expected {expected}, got {}",
                                frame.depth
                            )));
                        }
                        Some(_) => {}
                    }
                    leaf_pages += 1;
                    leaf_links.push((frame.page_id, leaf.prev_leaf, leaf.next_leaf));

                    for entry in &leaf.entries {
                        check_bounds(
                            &entry.key,
                            frame.min_bound.as_deref(),
                            frame.max_bound.as_deref(),
                            false,
                            frame.page_id,
                            "leaf key",
                        )?;
                        if let LeafPayload::Overflow {
                            total_len,
                            first_page,
                        } = &entry.payload
                        {
                            let mut accumulated = 0u64;
                            walk_overflow_chain(
                                store,
                                None,
                                file_id,
                                *first_page,
                                header.page_count,
                                &mut seen_pages,
                                |_, overflow| {
                                    accumulated = accumulated
                                        .checked_add(overflow.data.len() as u64)
                                        .ok_or_else(|| {
                                            DBError::Corrupted(
                                                "overflow total size overflow".into(),
                                            )
                                        })?;
                                    overflow_pages += 1;
                                    Ok(())
                                },
                            )?;
                            if accumulated != *total_len {
                                return Err(DBError::Corrupted(format!(
                                    "overflow length mismatch: expected {total_len}, got {accumulated}"
                                )));
                            }
                        }
                    }
                }
            }
        }

        verify_leaf_links(&leaf_links)?;
        let free_pages = verify_freelist(store, file_id, &header, &mut seen_pages)?;

        let live_pages = leaf_pages + internal_pages + overflow_pages;
        if 1 + live_pages + free_pages != header.page_count {
            return Err(DBError::Corrupted(format!(
                "page leak detected: 1 + {live_pages} + {free_pages} != {}",
                header.page_count
            )));
        }

        Ok(BTreeStats {
            page_count: header.page_count,
            live_pages,
            free_pages,
            leaf_pages,
            internal_pages,
            overflow_pages,
            height: leaf_height.unwrap_or(0),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ops::Bound;

    use super::*;
    use crate::storage::btree::CATALOG_FILE_ID;

    fn open_store() -> (tempfile::TempDir, PagerStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = PagerStore::open(dir.path()).unwrap();
        (dir, store)
    }

    fn commit_put(store: &mut PagerStore, key: &[u8], value: &[u8]) -> Option<Vec<u8>> {
        let mut txn = store.begin_txn();
        let prev = PagedBTree::put(store, &mut txn, CATALOG_FILE_ID, key, value).unwrap();
        store.commit(txn).unwrap();
        prev
    }

    fn get_val(store: &PagerStore, key: &[u8]) -> Option<Vec<u8>> {
        PagedBTree::get(store, None, CATALOG_FILE_ID, key).unwrap()
    }

    fn verify_catalog(store: &PagerStore) -> BTreeStats {
        PagedBTree::verify(store, CATALOG_FILE_ID).unwrap()
    }

    fn scan_all(store: &PagerStore) -> Vec<(Vec<u8>, Vec<u8>)> {
        PagedBTree::scan_range(store, None, CATALOG_FILE_ID, Bound::Unbounded, Bound::Unbounded)
            .unwrap()
    }

    #[test]
    fn empty_key_empty_value_overwrite_and_delete() {
        let (_dir, mut store) = open_store();
        let mut txn = store.begin_txn();
        assert_eq!(PagedBTree::put(&store, &mut txn, CATALOG_FILE_ID, b"", b"").unwrap(), None);
        assert_eq!(PagedBTree::get(&store, Some(&txn), CATALOG_FILE_ID, b"").unwrap(), Some(vec![]));
        assert_eq!(
            PagedBTree::put(&store, &mut txn, CATALOG_FILE_ID, b"", b"non-empty").unwrap(),
            Some(vec![])
        );
        store.commit(txn).unwrap();

        assert_eq!(get_val(&store, b""), Some(b"non-empty".to_vec()));
        assert_eq!(verify_catalog(&store).height, 1);

        let mut txn = store.begin_txn();
        assert_eq!(
            PagedBTree::delete(&store, &mut txn, CATALOG_FILE_ID, b"").unwrap(),
            Some(b"non-empty".to_vec())
        );
        assert_eq!(PagedBTree::delete(&store, &mut txn, CATALOG_FILE_ID, b"").unwrap(), None);
        store.commit(txn).unwrap();

        assert_eq!(get_val(&store, b""), None);
        verify_catalog(&store);
    }

    #[test]
    fn multi_level_splits_scans_merges_and_root_collapse() {
        let (_dir, mut store) = open_store();
        let mut model = BTreeMap::new();
        let count = 1200usize;

        let mut txn = store.begin_txn();
        for i in 0..count {
            let key = format!("key-{i:06}").into_bytes();
            let val = vec![(i % 251) as u8; 40];
            assert_eq!(
                PagedBTree::put(&store, &mut txn, CATALOG_FILE_ID, &key, &val).unwrap(),
                None
            );
            model.insert(key, val);
        }
        store.commit(txn).unwrap();

        let stats_full = verify_catalog(&store);
        assert!(stats_full.height >= 2);
        assert!(stats_full.internal_pages >= 1);
        assert!(stats_full.leaf_pages > 10);

        let start = b"key-000100".as_slice();
        let end = b"key-000250".as_slice();
        let scanned = PagedBTree::scan_range(
            &store,
            None,
            CATALOG_FILE_ID,
            Bound::Included(start),
            Bound::Excluded(end),
        )
        .unwrap();
        let expected: Vec<_> = model
            .range(start.to_vec()..end.to_vec())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(scanned, expected);

        let mut txn = store.begin_txn();
        for i in 0..count {
            let key = format!("key-{i:06}").into_bytes();
            let prev = model.remove(&key);
            assert_eq!(
                PagedBTree::delete(&store, &mut txn, CATALOG_FILE_ID, &key).unwrap(),
                prev
            );
            if i % 200 == 0 {
                store.commit(txn).unwrap();
                verify_catalog(&store);
                txn = store.begin_txn();
            }
        }
        store.commit(txn).unwrap();

        let stats_empty = verify_catalog(&store);
        assert_eq!(stats_empty.height, 1);
        assert_eq!(stats_empty.leaf_pages, 1);
        assert_eq!(stats_empty.internal_pages, 0);
        assert!(stats_empty.free_pages > 0);
        assert!(scan_all(&store).is_empty());
    }

    #[test]
    fn overflow_values_overwrite_and_freelist_reuse() {
        let (_dir, mut store) = open_store();
        let big_v1: Vec<u8> = (0..15_000usize).map(|i| (i % 253) as u8).collect();
        let big_v2: Vec<u8> = (0..18_000usize).map(|i| ((i * 7) % 251) as u8).collect();

        commit_put(&mut store, b"big", &big_v1);
        let s1 = verify_catalog(&store);
        assert_eq!(s1.overflow_pages, 4);
        assert_eq!(get_val(&store, b"big"), Some(big_v1.clone()));

        assert_eq!(commit_put(&mut store, b"big", &big_v2), Some(big_v1));
        let s2 = verify_catalog(&store);
        assert_eq!(s2.overflow_pages, 5);
        assert_eq!(s2.page_count, s1.page_count + 1);
        assert_eq!(get_val(&store, b"big"), Some(big_v2.clone()));

        assert_eq!(commit_put(&mut store, b"big", b"tiny"), Some(big_v2));
        let s3 = verify_catalog(&store);
        assert_eq!(s3.overflow_pages, 0);
        assert_eq!(s3.free_pages, 5);

        let big_v3 = vec![0x77u8; 16_000];
        commit_put(&mut store, b"reused", &big_v3);
        let s4 = verify_catalog(&store);
        assert_eq!(s4.page_count, s3.page_count);
        assert_eq!(s4.free_pages, 1);
        assert_eq!(get_val(&store, b"reused"), Some(big_v3));
    }

    #[test]
    fn max_key_sizes_and_separator_growth_splits_stay_valid() {
        let (_dir, mut store) = open_store();
        let mut model = BTreeMap::new();
        let mut txn = store.begin_txn();
        for i in 0..80u8 {
            let mut key = vec![i; 1024];
            key[0] = i;
            let val = vec![i; if i % 3 == 0 { 5000 } else { 200 }];
            PagedBTree::put(&store, &mut txn, CATALOG_FILE_ID, &key, &val).unwrap();
            model.insert(key, val);
        }
        store.commit(txn).unwrap();
        assert!(verify_catalog(&store).height >= 3);

        let mut txn = store.begin_txn();
        for (i, (key, val)) in model.iter().enumerate() {
            if i % 2 == 0 {
                assert_eq!(
                    PagedBTree::delete(&store, &mut txn, CATALOG_FILE_ID, key).unwrap(),
                    Some(val.clone())
                );
            }
        }
        store.commit(txn).unwrap();
        verify_catalog(&store);

        for (i, (key, val)) in model.iter().enumerate() {
            let expected = if i % 2 == 0 { None } else { Some(val.clone()) };
            assert_eq!(get_val(&store, key), expected);
        }
    }

    #[test]
    fn deterministic_differential_workload_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = PagerStore::open(dir.path()).unwrap();
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let next = |state: &mut u64| -> u64 {
            let mut x = *state;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *state = x;
            x
        };

        let mut txn = store.begin_txn();
        for step in 0..800usize {
            let op = next(&mut seed) % 10;
            let key_idx = next(&mut seed) % 180;
            let key_len = match next(&mut seed) % 6 {
                0 => 0,
                1 => 1024,
                _ => 4 + (next(&mut seed) as usize % 64),
            };
            let mut key = if key_len == 0 {
                Vec::new()
            } else {
                let mut buf = format!("k{key_idx:04}").into_bytes();
                buf.resize(key_len.max(buf.len()), b'x');
                buf.truncate(key_len);
                buf[0] = (key_idx & 0xff) as u8;
                if key_len > 1 {
                    buf[1] = ((key_idx >> 8) & 0xff) as u8;
                }
                buf
            };
            if key_len == 1024 {
                key[1023] = (key_idx % 251) as u8;
            }

            if op < 7 {
                let val_len = match next(&mut seed) % 8 {
                    0 => 0,
                    1 => 5000 + (next(&mut seed) as usize % 6000),
                    2 => 850,
                    _ => next(&mut seed) as usize % 180,
                };
                let val = vec![(next(&mut seed) % 255) as u8; val_len];
                let expected = model.insert(key.clone(), val.clone());
                let actual = PagedBTree::put(&store, &mut txn, CATALOG_FILE_ID, &key, &val).unwrap();
                assert_eq!(actual, expected, "put mismatch at step {step}");
            } else {
                let expected = model.remove(&key);
                let actual = PagedBTree::delete(&store, &mut txn, CATALOG_FILE_ID, &key).unwrap();
                assert_eq!(actual, expected, "delete mismatch at step {step}");
            }

            if step % 50 == 49 {
                store.commit(txn).unwrap();
                verify_catalog(&store);
                let expected: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                assert_eq!(scan_all(&store), expected, "scan mismatch at step {step}");
                txn = store.begin_txn();
            }
        }
        store.commit(txn).unwrap();
        drop(store);

        let reopened = PagerStore::open(dir.path()).unwrap();
        verify_catalog(&reopened);
        let expected: Vec<_> = model.into_iter().collect();
        assert_eq!(scan_all(&reopened), expected);
    }
}
