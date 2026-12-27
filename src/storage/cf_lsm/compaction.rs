use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use crate::error::DBError;
use crate::storage::cf_lsm::cache::{NoopBlockCache, SstableBlockCache};
use crate::storage::cf_lsm::manifest::{ManifestData, save_manifest_atomic};
use crate::storage::cf_lsm::sstable::{
    CfSSTableMeta, merge_records_newest, read_all_records, write_sstable,
};
use crate::storage::cf_lsm::{CfId, CfLsmConfig};
use crate::storage::record::{MemtableRecord, RecordType};

const SSTABLE_DIR: &str = "sstable";
const CF_DIGITS: usize = 20;
const FILE_DIGITS: usize = 20;

pub fn cf_dir(root: &Path, cf_id: CfId) -> PathBuf {
    root.join(SSTABLE_DIR).join(format!("cf-{cf_id:0CF_DIGITS$}"))
}

pub fn level_dir(root: &Path, cf_id: CfId, level: u32) -> PathBuf {
    cf_dir(root, cf_id).join(format!("level-{level}"))
}

pub fn sstable_path(root: &Path, cf_id: CfId, level: u32, file_id: u64) -> PathBuf {
    level_dir(root, cf_id, level).join(format!("sstable-{file_id:0FILE_DIGITS$}.dat"))
}

fn sync_dir_if_exists(path: &Path) -> Result<(), DBError> {
    if path.exists() {
        File::open(path)?.sync_all()?;
    }
    Ok(())
}

fn ranges_overlap(a_min: &[u8], a_max: &[u8], b_min: &[u8], b_max: &[u8]) -> bool {
    a_min <= b_max && b_min <= a_max
}

fn pick_compaction_level(
    root: &Path,
    cf_id: CfId,
    manifest: &ManifestData,
    config: &CfLsmConfig,
) -> Result<Option<u32>, DBError> {
    let Some(cf) = manifest.column_families.get(&cf_id) else {
        return Ok(None);
    };
    let mut deeper_levels: Vec<u32> = cf
        .levels
        .keys()
        .copied()
        .filter(|level| *level > 0)
        .collect();
    deeper_levels.sort_unstable_by(|a, b| b.cmp(a));
    for level in deeper_levels {
        let Some(files) = cf.levels.get(&level) else {
            continue;
        };
        if files.is_empty() {
            continue;
        }
        let target = config
            .level_base_bytes
            .saturating_mul(config.level_size_multiplier.saturating_pow(level - 1));
        let mut total_bytes = 0u64;
        for meta in files {
            let path = sstable_path(root, cf_id, level, meta.file_id);
            total_bytes = total_bytes.saturating_add(fs::metadata(path)?.len());
        }
        if total_bytes > target {
            return Ok(Some(level));
        }
    }
    if cf
        .levels
        .get(&0)
        .is_some_and(|files| files.len() >= config.max_level0_files)
    {
        return Ok(Some(0));
    }
    Ok(None)
}

fn key_overlaps_deeper_levels(
    manifest: &ManifestData,
    cf_id: CfId,
    target_level: u32,
    key: &[u8],
) -> bool {
    let Some(cf) = manifest.column_families.get(&cf_id) else {
        return false;
    };
    for (&level, files) in &cf.levels {
        if level <= target_level {
            continue;
        }
        for meta in files {
            if meta.smallest_key.as_slice() <= key && key <= meta.largest_key.as_slice() {
                return true;
            }
        }
    }
    false
}

fn partition_records(
    records: Vec<(Vec<u8>, MemtableRecord)>,
    target_bytes: u64,
) -> Vec<Vec<(Vec<u8>, MemtableRecord)>> {
    let mut chunks = Vec::new();
    let mut current = Vec::new();
    let mut current_bytes = 0u64;

    for (key, record) in records {
        let rec_bytes = record.record_length(&key) as u64;
        if !current.is_empty() && current_bytes.saturating_add(rec_bytes) > target_bytes {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current_bytes = current_bytes.saturating_add(rec_bytes);
        current.push((key, record));
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

#[derive(Debug, Clone)]
pub struct CompactionPlan {
    pub cf_id: CfId,
    pub source_level: u32,
    pub target_level: u32,
    pub selected_current: Vec<CfSSTableMeta>,
    pub selected_next: Vec<CfSSTableMeta>,
}

pub fn plan_next_compaction(
    root: &Path,
    cf_id: CfId,
    manifest: &ManifestData,
    config: &CfLsmConfig,
) -> Result<Option<CompactionPlan>, DBError> {
    let Some(level) = pick_compaction_level(root, cf_id, manifest, config)? else {
        return Ok(None);
    };
    let target_level = level
        .checked_add(1)
        .ok_or_else(|| DBError::StorageError("compaction level overflow".to_string()))?;
    let cf = manifest
        .column_families
        .get(&cf_id)
        .ok_or_else(|| DBError::Corrupted(format!("missing CF {cf_id} during compaction")))?;
    let current_files = cf.levels.get(&level).cloned().unwrap_or_default();
    if current_files.is_empty() {
        return Ok(None);
    }
    let selected_current: Vec<CfSSTableMeta> = if level == 0 {
        current_files
    } else {
        vec![current_files[0].clone()]
    };
    let mut min_key = selected_current[0].smallest_key.clone();
    let mut max_key = selected_current[0].largest_key.clone();
    for meta in &selected_current[1..] {
        if meta.smallest_key < min_key {
            min_key = meta.smallest_key.clone();
        }
        if meta.largest_key > max_key {
            max_key = meta.largest_key.clone();
        }
    }
    let next_files = cf.levels.get(&target_level).cloned().unwrap_or_default();
    let selected_next: Vec<CfSSTableMeta> = next_files
        .into_iter()
        .filter(|meta| ranges_overlap(&min_key, &max_key, &meta.smallest_key, &meta.largest_key))
        .collect();
    Ok(Some(CompactionPlan {
        cf_id,
        source_level: level,
        target_level,
        selected_current,
        selected_next,
    }))
}

pub fn execute_compaction_io(
    root: &Path,
    plan: &CompactionPlan,
    manifest_snapshot: &ManifestData,
    config: &CfLsmConfig,
    alloc_file_id: &mut impl FnMut() -> Result<u64, DBError>,
) -> Result<Vec<CfSSTableMeta>, DBError> {
    let mut combined = Vec::new();
    for meta in &plan.selected_current {
        let path = sstable_path(root, plan.cf_id, plan.source_level, meta.file_id);
        combined.append(&mut read_all_records(&path)?);
    }
    for meta in &plan.selected_next {
        let path = sstable_path(root, plan.cf_id, plan.target_level, meta.file_id);
        combined.append(&mut read_all_records(&path)?);
    }

    let merged = merge_records_newest(combined);
    let surviving: Vec<(Vec<u8>, MemtableRecord)> = merged
        .into_iter()
        .filter(|(key, record)| {
            record.record_type != RecordType::Delete
                || key_overlaps_deeper_levels(manifest_snapshot, plan.cf_id, plan.target_level, key)
        })
        .collect();

    let chunks = partition_records(surviving, config.target_sstable_bytes);
    let mut new_outputs = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let file_id = alloc_file_id()?;
        let path = sstable_path(root, plan.cf_id, plan.target_level, file_id);
        let meta = write_sstable(
            &path,
            file_id,
            plan.target_level,
            &chunk,
            config.bloom_false_positive_rate,
        )?;
        new_outputs.push(meta);
    }
    Ok(new_outputs)
}

pub fn apply_compaction_to_manifest(
    plan: &CompactionPlan,
    new_outputs: Vec<CfSSTableMeta>,
    manifest: &mut ManifestData,
) {
    let current_ids: BTreeSet<u64> = plan.selected_current.iter().map(|m| m.file_id).collect();
    let next_ids: BTreeSet<u64> = plan.selected_next.iter().map(|m| m.file_id).collect();
    if let Some(cf) = manifest.column_families.get_mut(&plan.cf_id) {
        if let Some(files) = cf.levels.get_mut(&plan.source_level) {
            files.retain(|m| !current_ids.contains(&m.file_id));
            if files.is_empty() {
                cf.levels.remove(&plan.source_level);
            }
        }
        let target_files = cf.levels.entry(plan.target_level).or_default();
        target_files.retain(|m| !next_ids.contains(&m.file_id));
        target_files.extend(new_outputs);
        target_files.sort_by(|a, b| {
            a.smallest_key
                .cmp(&b.smallest_key)
                .then_with(|| a.file_id.cmp(&b.file_id))
        });
        if target_files.is_empty() {
            cf.levels.remove(&plan.target_level);
        }
    }
}

pub fn cleanup_compaction_inputs(root: &Path, plan: &CompactionPlan) -> Result<(), DBError> {
    for meta in &plan.selected_current {
        let path = sstable_path(root, plan.cf_id, plan.source_level, meta.file_id);
        if path.exists() {
            fs::remove_file(path)?;
        }
    }
    for meta in &plan.selected_next {
        let path = sstable_path(root, plan.cf_id, plan.target_level, meta.file_id);
        if path.exists() {
            fs::remove_file(path)?;
        }
    }
    sync_dir_if_exists(&level_dir(root, plan.cf_id, plan.source_level))?;
    sync_dir_if_exists(&level_dir(root, plan.cf_id, plan.target_level))?;
    Ok(())
}

pub fn invalidate_compaction_inputs(cache: &dyn SstableBlockCache, plan: &CompactionPlan) {
    for meta in &plan.selected_current {
        cache.invalidate_sstable(plan.cf_id, meta.file_id);
    }
    for meta in &plan.selected_next {
        cache.invalidate_sstable(plan.cf_id, meta.file_id);
    }
}

pub fn compact_cf_if_needed(
    root: &Path,
    cf_id: CfId,
    manifest: &mut ManifestData,
    config: &CfLsmConfig,
) -> Result<(), DBError> {
    compact_cf_if_needed_with_cache(root, cf_id, manifest, config, &NoopBlockCache)
}

pub fn compact_cf_if_needed_with_cache(
    root: &Path,
    cf_id: CfId,
    manifest: &mut ManifestData,
    config: &CfLsmConfig,
    cache: &dyn SstableBlockCache,
) -> Result<(), DBError> {
    while let Some(plan) = plan_next_compaction(root, cf_id, manifest, config)? {
        let mut next_id = manifest.next_sstable_file_id;
        let new_outputs = execute_compaction_io(root, &plan, manifest, config, &mut || {
            let id = next_id;
            next_id = next_id
                .checked_add(1)
                .ok_or_else(|| DBError::StorageError("SSTable file_id overflow".to_string()))?;
            Ok(id)
        })?;
        manifest.next_sstable_file_id = next_id;
        apply_compaction_to_manifest(&plan, new_outputs, manifest);
        save_manifest_atomic(root, manifest)?;
        cleanup_compaction_inputs(root, &plan)?;
        invalidate_compaction_inputs(cache, &plan);
    }
    Ok(())
}
