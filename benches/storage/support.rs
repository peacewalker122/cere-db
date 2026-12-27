use std::{
    error::Error,
    hint::black_box,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use ceredb::{
    Bm25Config, DocumentId, FtsIndex, FtsQuery, RankedSearchHit, SearchHit,
    api::api::AsyncKVEngine,
};
use clap::{Parser, ValueEnum};

pub type BenchResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Suite {
    All,
    Modules,
    E2e,
}

#[derive(Debug, Parser)]
pub struct BenchConfig {
    #[arg(long)]
    pub run: bool,
    #[arg(long, hide = true)]
    pub bench: bool,
    #[arg(long, hide = true)]
    pub test: bool,
    #[arg(long, value_enum, default_value_t = Suite::All)]
    pub suite: Suite,
    #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u64).range(1..))]
    pub records: u64,
    #[arg(long, default_value_t = 256, value_parser = clap::value_parser!(u64).range(1..=1048576))]
    pub value_bytes: u64,
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
    pub repetitions: u32,
    #[arg(long, default_value_t = 1)]
    pub warmup_runs: u32,
    #[arg(long, default_value_t = 65536, value_parser = clap::value_parser!(u64).range(1..))]
    pub flush_bytes: u64,
    #[arg(long, default_value_t = 1048576, value_parser = clap::value_parser!(u64).range(1..))]
    pub wal_segment_bytes: u64,
    #[arg(long, default_value = "target/benchmark-data")]
    pub data_dir: PathBuf,
    #[arg(long)]
    pub output: Option<PathBuf>,
    #[arg(long)]
    pub filter: Option<String>,
}

impl BenchConfig {
    pub fn includes(&self, name: &str) -> bool {
        self.filter.as_ref().is_none_or(|filter| {
            if filter.contains('/') {
                name == filter
            } else {
                name.contains(filter)
            }
        })
    }

    pub fn includes_any(&self, names: &[&str]) -> bool {
        names.iter().any(|name| self.includes(name))
    }

    pub fn temporary_directory(&self) -> BenchResult<tempfile::TempDir> {
        Ok(tempfile::Builder::new()
            .prefix("ceredb-bench-")
            .tempdir_in(&self.data_dir)?)
    }

    pub fn key(&self, index: u64) -> Vec<u8> {
        format!("key-{index:016x}").into_bytes()
    }

    pub fn value(&self, index: u64) -> Vec<u8> {
        vec![(index % 251) as u8; self.value_bytes as usize]
    }

    pub fn logical_bytes(&self) -> u64 {
        self.records.saturating_mul(20 + self.value_bytes)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DiskUsage {
    pub wal_bytes: u64,
    pub sstable_bytes: u64,
    pub manifest_bytes: u64,
}

impl DiskUsage {
    pub fn inspect(base: &Path) -> BenchResult<Self> {
        Ok(Self {
            wal_bytes: directory_bytes(&base.join("wal"))?,
            sstable_bytes: directory_bytes(&base.join("sstable"))?,
            manifest_bytes: file_bytes(&base.join("MANIFEST"))?,
        })
    }
}

fn file_bytes(path: &Path) -> BenchResult<u64> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error.into()),
    }
}

fn directory_bytes(path: &Path) -> BenchResult<u64> {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = 0;
    for entry in entries {
        let entry = entry?;
        let metadata = entry.metadata()?;
        bytes += if metadata.is_dir() {
            directory_bytes(&entry.path())?
        } else {
            metadata.len()
        };
    }
    Ok(bytes)
}

#[derive(Debug)]
pub struct Measurement {
    pub scenario: &'static str,
    pub sample: usize,
    pub operations: u64,
    pub logical_bytes: u64,
    pub elapsed: Duration,
    pub disk: Option<DiskUsage>,
    pub registered_sstable_count: Option<usize>,
}

impl Measurement {
    pub fn new(
        scenario: &'static str,
        sample: usize,
        operations: u64,
        logical_bytes: u64,
        elapsed: Duration,
    ) -> Self {
        Self {
            scenario,
            sample,
            operations,
            logical_bytes,
            elapsed,
            disk: None,
            registered_sstable_count: None,
        }
    }

    pub fn with_disk(mut self, disk: DiskUsage) -> Self {
        self.disk = Some(disk);
        self
    }

    pub fn with_registered_sstable_count(mut self, count: usize) -> Self {
        self.registered_sstable_count = Some(count);
        self
    }
}

pub fn require(valid: bool, message: &str) -> BenchResult<()> {
    if !valid {
        return Err(message.into());
    }
    Ok(())
}

pub fn record_with_disk(
    config: &BenchConfig,
    measurements: &mut Vec<Measurement>,
    measurement: Measurement,
    path: &Path,
) -> BenchResult<()> {
    if config.includes(measurement.scenario) {
        measurements.push(measurement.with_disk(DiskUsage::inspect(path)?));
    }
    Ok(())
}

pub fn fts_documents(
    config: &BenchConfig,
    include_delete_term: bool,
) -> BenchResult<Vec<(DocumentId, Vec<u8>)>> {
    Ok((0..config.records)
        .map(|number| {
            let id = DocumentId::new(format!("doc-{number:016x}"))?;
            let text = if number == 0 {
                format!("common shared rareterm payload-{number}")
            } else if include_delete_term && number + 1 == config.records && config.records > 1 {
                format!("common shared deleteterm payload-{number}")
            } else {
                format!("common shared payload-{number}")
            };
            Ok((id, text.into_bytes()))
        })
        .collect::<Result<_, ceredb::error::DBError>>()?)
}

pub struct FtsCorpus {
    pub documents: Vec<(DocumentId, Vec<u8>)>,
    pub replacement: Option<(DocumentId, Vec<u8>)>,
    pub deleted: Option<DocumentId>,
    pub live_documents: Vec<(DocumentId, Vec<u8>)>,
}

impl FtsCorpus {
    pub fn build(config: &BenchConfig) -> BenchResult<Self> {
        let documents = fts_documents(config, true)?;
        let replacement = (config.records > 2)
            .then(|| (documents[1].0.clone(), b"common revised payload-1".to_vec()));
        let deleted = (config.records > 1).then(|| documents.last().unwrap().0.clone());
        let live_documents = documents
            .iter()
            .filter(|(id, _)| deleted.as_ref() != Some(id))
            .map(|(id, text)| {
                replacement
                    .as_ref()
                    .filter(|(replace_id, _)| replace_id == id)
                    .cloned()
                    .unwrap_or_else(|| (id.clone(), text.clone()))
            })
            .collect();
        Ok(Self {
            documents,
            replacement,
            deleted,
            live_documents,
        })
    }

    pub async fn apply_to<E: AsyncKVEngine>(&self, index: &mut FtsIndex<E>) -> BenchResult<(u64, u64)> {
        for (id, document) in &self.documents {
            index.put_document(id.clone(), document.clone()).await?;
        }
        if let Some((id, document)) = &self.replacement {
            index.put_document(id.clone(), document.clone()).await?;
        }
        if let Some(id) = &self.deleted {
            index.delete_document(id).await?;
        }
        let mutations = self.documents.len() as u64
            + u64::from(self.replacement.is_some())
            + u64::from(self.deleted.is_some());
        let bytes = self
            .documents
            .iter()
            .map(|(_, document)| document.len() as u64)
            .sum::<u64>()
            + self
                .replacement
                .as_ref()
                .map_or(0, |(_, document)| document.len() as u64);
        Ok((mutations, bytes))
    }
}

pub async fn verify_fts_documents<E: AsyncKVEngine>(
    index: &FtsIndex<E>,
    expected: &[(DocumentId, Vec<u8>)],
) -> BenchResult<()> {
    for (id, document) in expected {
        if index.get_document(id).await?.as_ref() != Some(document) {
            return Err(format!("FTS document mismatch for {}", id.as_str()).into());
        }
    }
    Ok(())
}

pub async fn verify_fts_postings<E: AsyncKVEngine>(index: &FtsIndex<E>) -> BenchResult<()> {
    require(
        index
            .search(FtsQuery::And(vec!["revised".into(), "rareterm".into()]), 10)
            .await?
            .is_empty(),
        "FTS overwrite retained a stale posting",
    )?;
    require(
        index
            .search(FtsQuery::And(vec!["deleteterm".into()]), 10)
            .await?
            .is_empty(),
        "FTS delete retained a posting",
    )
}

pub fn verify_fts_search_hits(
    hits: &[SearchHit],
    expected_count: usize,
    require_first_doc: bool,
    message: &str,
) -> BenchResult<()> {
    let first_ok = if require_first_doc {
        hits.first()
            .is_none_or(|hit| hit.id.as_str() == "doc-0000000000000000")
    } else {
        true
    };
    require(
        hits.len() == expected_count
            && hits
                .windows(2)
                .all(|pair| pair[0].id.as_str() < pair[1].id.as_str())
            && first_ok,
        message,
    )
}

pub fn verify_fts_ranked_hits(
    hits: &[RankedSearchHit],
    expected_count: usize,
    message: &str,
) -> BenchResult<()> {
    require(
        hits.len() == expected_count
            && hits
                .iter()
                .all(|hit| hit.score.is_finite() && hit.score > 0.0)
            && hits.windows(2).all(|pair| {
                pair[0].score > pair[1].score
                    || (pair[0].score == pair[1].score && pair[0].id.as_str() < pair[1].id.as_str())
            }),
        message,
    )
}

pub async fn bench_fts_query_suite<E: AsyncKVEngine>(
    index: &FtsIndex<E>,
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
    limit: usize,
    search_scenarios: [&'static str; 5],
    ranked_scenarios: [&'static str; 5],
    use_expected_search_limit: bool,
    fixed_ranked_limit: Option<usize>,
) -> BenchResult<()> {
    let query_specs = [
        (FtsQuery::And(vec!["common".into()]), limit),
        (FtsQuery::And(vec!["rareterm".into()]), 1),
        (FtsQuery::And(vec!["notindexed".into()]), 0),
        (FtsQuery::And(vec!["common".into(), "rareterm".into()]), 1),
        (FtsQuery::Or(vec!["common".into(), "rareterm".into()]), limit),
    ];
    for (scenario, (query, expected_count)) in search_scenarios.into_iter().zip(query_specs.iter()) {
        if !config.includes(scenario) {
            continue;
        }
        let req_limit = if use_expected_search_limit {
            *expected_count
        } else {
            limit.max(1)
        };
        let started = Instant::now();
        let hits = black_box(index.search(query.clone(), req_limit).await?);
        let elapsed = started.elapsed();
        verify_fts_search_hits(
            &hits,
            *expected_count,
            true,
            &format!("{scenario} returned incorrect hit count or ordering"),
        )?;
        measurements.push(Measurement::new(scenario, sample, 1, 0, elapsed));
    }
    for (scenario, (query, expected_count)) in ranked_scenarios.into_iter().zip(query_specs.into_iter()) {
        if !config.includes(scenario) {
            continue;
        }
        let req_limit = fixed_ranked_limit.unwrap_or_else(|| limit.max(1));
        let started = Instant::now();
        let hits = black_box(
            index
                .search_ranked(query, req_limit, Bm25Config::default())
                .await?,
        );
        let elapsed = started.elapsed();
        verify_fts_ranked_hits(
            &hits,
            expected_count,
            &format!("{scenario} returned incorrect ranked results"),
        )?;
        measurements.push(Measurement::new(scenario, sample, 1, 0, elapsed));
    }
    Ok(())
}
