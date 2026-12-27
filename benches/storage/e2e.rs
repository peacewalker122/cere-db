use std::{hint::black_box, path::Path, time::Instant};

use ceredb::{
    Bm25Config, DocumentId, FtsIndex, FtsQuery, KV2, StorageConfig,
    api::api::{AsyncKVEngine, BatchOperation},
    command::{Response, execute_command_async, parse_command},
    storage::manifest_codec::ManifestManager,
};

use crate::support::{
    BenchConfig, BenchResult, DiskUsage, FtsCorpus, Measurement, bench_fts_query_suite,
    fts_documents, record_with_disk, require, verify_fts_documents, verify_fts_postings,
    verify_fts_ranked_hits, verify_fts_search_hits,
};

const BASELINE_SCENARIOS: &[&str] = &[
    "e2e/open_empty",
    "e2e/put_sequential_durable",
    "e2e/get_present_single_pass",
    "e2e/get_missing_single_pass",
    "e2e/overwrite_durable",
    "e2e/delete_durable",
    "e2e/range_scan",
    "e2e/reopen_before_flush",
];
const CHECKPOINT_SCENARIOS: &[&str] = &[
    "e2e/put_automatic_checkpoint",
    "e2e/get_after_flush",
    "e2e/reopen_after_flush",
    "e2e/range_scan_after_flush",
];
const CHECKPOINT_MUTATION_SCENARIOS: &[&str] = &[
    "e2e/range_scan_after_flush_delete",
    "e2e/range_scan_after_flush_reinsert",
    "app/sequential_set_checkpoint",
];
const FTS_LIFECYCLE_SCENARIOS: &[&str] = &[
    "e2e/fts_index_put",
    "e2e/fts_reopen_before_flush",
    "e2e/fts_reopen_after_flush",
    "e2e/fts_search_after_flush",
    "e2e/fts_search_common",
    "e2e/fts_search_rare",
    "e2e/fts_search_missing",
    "e2e/fts_search_and",
    "e2e/fts_search_or",
    "e2e/fts_search_ranked_common",
    "e2e/fts_search_ranked_rare",
    "e2e/fts_search_ranked_missing",
    "e2e/fts_search_ranked_and",
    "e2e/fts_search_ranked_or",
    "e2e/fts_ranked_after_flush",
];
const APP_FTS_SCENARIOS: &[&str] = &[
    "app/doc_put_documents",
    "app/fts_and_search",
    "app/fts_or_search",
    "app/fts_ranked_and_search",
    "app/fts_ranked_or_search",
];
const BATCH_SCENARIOS: &[(u64, &str, &str, &str)] = &[
    (1, "app/batch_1", "e2e/batch_put_1", "e2e/batch_mixed_1"),
    (16, "app/batch_16", "e2e/batch_put_16", "e2e/batch_mixed_16"),
    (64, "app/batch_64", "e2e/batch_put_64", "e2e/batch_mixed_64"),
    (256, "app/batch_256", "e2e/batch_put_256", "e2e/batch_mixed_256"),
];

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

pub async fn run(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    if config.includes_any(BASELINE_SCENARIOS) {
        baseline(config, sample, measurements).await?;
    }
    if config.includes_any(CHECKPOINT_SCENARIOS) {
        checkpoints(config, sample, measurements).await?;
    }
    if config.includes("e2e/wal_checkpoint_reclamation") {
        wal_checkpoint_reclamation(config, sample, measurements).await?;
    }
    if config.includes_any(CHECKPOINT_MUTATION_SCENARIOS) {
        checkpoint_mutations(config, sample, measurements).await?;
    }
    if config.includes_any(FTS_LIFECYCLE_SCENARIOS) {
        fts_lifecycle(config, sample, measurements).await?;
    }
    if config.includes_any(APP_FTS_SCENARIOS) {
        app_fts_workloads(config, sample, measurements).await?;
    }
    if BATCH_SCENARIOS
        .iter()
        .any(|(_, app, put, mixed)| config.includes_any(&[app, put, mixed]))
        || config.includes("e2e/batch_sequential_checkpoint")
        || config.includes("app/sequential_set_checkpoint")
    {
        batch_workloads(config, sample, measurements).await?;
    }
    Ok(())
}

async fn fts_lifecycle(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    let directory = config.temporary_directory()?;
    let mut settings = storage_config(config, u64::MAX);
    settings.max_level0_files = 1;
    let engine = KV2::open(directory.path(), settings.clone()).await?;
    let mut index = FtsIndex::open(engine).await?;
    let corpus = FtsCorpus::build(config)?;

    let started = Instant::now();
    let (mutations, bytes) = corpus.apply_to(&mut index).await?;
    let elapsed = started.elapsed();
    if config.includes("e2e/fts_index_put") {
        verify_fts_documents(&index, &corpus.live_documents).await?;
        verify_deleted_absent(&index, &corpus.deleted, "FTS delete left the document readable")
            .await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new("e2e/fts_index_put", sample, mutations, bytes, elapsed),
            directory.path(),
        )?;
    }

    drop(index.into_inner());
    let started = Instant::now();
    let engine = KV2::open(directory.path(), settings.clone()).await?;
    let elapsed = started.elapsed();
    let index = FtsIndex::open(engine).await?;
    verify_fts_documents(&index, &corpus.live_documents).await?;
    verify_deleted_absent(
        &index,
        &corpus.deleted,
        "reopened FTS index retained a deleted document",
    )
    .await?;
    verify_fts_postings(&index).await?;
    record_with_disk(
        config,
        measurements,
        Measurement::new("e2e/fts_reopen_before_flush", sample, 1, 0, elapsed),
        directory.path(),
    )?;
    let limit = (config.records.saturating_sub(u64::from(config.records > 1)) as usize).min(1000);
    bench_fts_query_suite(
        &index,
        config,
        sample,
        measurements,
        limit,
        [
            "e2e/fts_search_common",
            "e2e/fts_search_rare",
            "e2e/fts_search_missing",
            "e2e/fts_search_and",
            "e2e/fts_search_or",
        ],
        [
            "e2e/fts_search_ranked_common",
            "e2e/fts_search_ranked_rare",
            "e2e/fts_search_ranked_missing",
            "e2e/fts_search_ranked_and",
            "e2e/fts_search_ranked_or",
        ],
        false,
        None,
    )
    .await?;

    if config.includes_any(&[
        "e2e/fts_reopen_after_flush",
        "e2e/fts_search_after_flush",
        "e2e/fts_ranked_after_flush",
    ]) {
        let mut checkpoint_settings = storage_config(config, config.flush_bytes);
        checkpoint_settings.max_level0_files = 1;
        drop(index.into_inner());
        let mut engine = KV2::open(directory.path(), checkpoint_settings.clone()).await?;
        for (id, document) in &corpus.documents {
            engine
                .put(
                    format!("fts-bench-padding-{}", id.as_str()).into_bytes(),
                    document.clone(),
                )
                .await?;
        }
        engine.shutdown().await?;
        let registered_sstable_count = registered_sstable_count(directory.path()).await?;
        require(
            registered_sstable_count > 0,
            "FTS checkpoint workload produced no manifest-registered SSTable; increase --records or lower --flush-bytes",
        )?;
        drop(engine);
        let started = Instant::now();
        let engine = KV2::open(directory.path(), checkpoint_settings).await?;
        let elapsed = started.elapsed();
        let index = FtsIndex::open(engine).await?;
        verify_fts_documents(&index, &corpus.live_documents).await?;
        verify_deleted_absent(
            &index,
            &corpus.deleted,
            "reopened FTS index retained a deleted document",
        )
        .await?;
        verify_fts_postings(&index).await?;
        verify_fts_queries(&index, limit).await?;
        if config.includes("e2e/fts_search_after_flush") {
            let started = Instant::now();
            let hits = index
                .search(
                    FtsQuery::Or(vec!["common".into(), "rareterm".into()]),
                    limit,
                )
                .await?;
            let search_elapsed = started.elapsed();
            verify_fts_search_hits(
                &hits,
                limit,
                true,
                "FTS OR search after flush returned incorrect results",
            )?;
            record_with_disk(
                config,
                measurements,
                Measurement::new("e2e/fts_search_after_flush", sample, 1, 0, search_elapsed)
                    .with_registered_sstable_count(registered_sstable_count),
                directory.path(),
            )?;
        }
        if config.includes("e2e/fts_ranked_after_flush") {
            let started = Instant::now();
            let hits = index
                .search_ranked(
                    FtsQuery::Or(vec!["common".into(), "rareterm".into()]),
                    100,
                    Bm25Config::default(),
                )
                .await?;
            let ranked_elapsed = started.elapsed();
            verify_fts_ranked_hits(
                &hits,
                corpus.live_documents.len().min(100),
                "ranked FTS search after flush returned incorrect results",
            )?;
            require(
                hits.first()
                    .is_some_and(|hit| hit.id.as_str() == "doc-0000000000000000"),
                "ranked FTS search after flush returned incorrect results",
            )?;
            record_with_disk(
                config,
                measurements,
                Measurement::new("e2e/fts_ranked_after_flush", sample, 1, 0, ranked_elapsed)
                    .with_registered_sstable_count(registered_sstable_count),
                directory.path(),
            )?;
        }
        record_with_disk(
            config,
            measurements,
            Measurement::new("e2e/fts_reopen_after_flush", sample, 1, 0, elapsed)
                .with_registered_sstable_count(registered_sstable_count),
            directory.path(),
        )?;
    }
    Ok(())
}

async fn verify_deleted_absent<E: AsyncKVEngine>(
    index: &FtsIndex<E>,
    deleted: &Option<DocumentId>,
    message: &str,
) -> BenchResult<()> {
    if let Some(id) = deleted {
        require(index.get_document(id).await?.is_none(), message)?;
    }
    Ok(())
}

async fn registered_sstable_count(directory: &Path) -> BenchResult<usize> {
    let manifest = ManifestManager::load_or_create(directory.join("MANIFEST")).await?;
    let snapshot = manifest.snapshot().await;
    let tables: Vec<_> = snapshot.levels.values().flatten().collect();
    if tables
        .iter()
        .any(|table| match std::fs::metadata(&table.path) {
            Ok(metadata) => metadata.len() == 0,
            Err(_) => true,
        })
    {
        return Err("manifest references a missing or empty SSTable".into());
    }
    Ok(tables.len())
}

async fn app_fts_workloads(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    let directory = config.temporary_directory()?;
    let engine = KV2::open(directory.path(), storage_config(config, u64::MAX)).await?;
    let mut index = FtsIndex::open(engine).await?;
    let documents = fts_documents(config, true)?;
    let mut seeded = config.includes("app/doc_put_documents");

    if seeded {
        let started = Instant::now();
        for (id, document) in &documents {
            let command = format!(
                "DOC PUT {} \"{}\"",
                id.as_str(),
                String::from_utf8_lossy(document)
            );
            let parsed = parse_bench_command(&command, "DOC PUT")?;
            require(
                execute_command_async(&mut index, parsed).await? == Response::Ok,
                "DOC PUT returned a non-OK response",
            )?;
        }
        let elapsed = started.elapsed();
        verify_fts_documents(&index, &documents).await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "app/doc_put_documents",
                sample,
                config.records,
                documents
                    .iter()
                    .map(|(_, document)| document.len() as u64)
                    .sum(),
                elapsed,
            ),
            directory.path(),
        )?;
    }

    for (scenario, command_text, expected_count) in [
        ("app/fts_and_search", "FTS AND common rareterm", 1),
        (
            "app/fts_or_search",
            "FTS OR common rareterm",
            (config.records as usize).min(100),
        ),
    ] {
        if !config.includes(scenario) {
            continue;
        }
        ensure_docs_seeded(&mut index, &documents, &mut seeded).await?;
        let started = Instant::now();
        let command = parse_bench_command(command_text, "FTS command")?;
        let response = execute_command_async(&mut index, command).await?;
        let elapsed = started.elapsed();
        let Response::SearchResults(hits) = response else {
            return Err(format!("{scenario} returned a non-search response").into());
        };
        verify_fts_search_hits(
            &hits,
            expected_count,
            true,
            &format!("{scenario} returned incorrect results"),
        )?;
        measurements.push(Measurement::new(scenario, sample, 1, 0, elapsed));
    }
    for (scenario, command_text, expected_count) in [
        (
            "app/fts_ranked_and_search",
            "FTS RANK AND \"common rareterm\"",
            1,
        ),
        (
            "app/fts_ranked_or_search",
            "FTS RANK OR \"common rareterm\"",
            (config.records as usize).min(100),
        ),
    ] {
        if !config.includes(scenario) {
            continue;
        }
        ensure_docs_seeded(&mut index, &documents, &mut seeded).await?;
        let started = Instant::now();
        let command = parse_bench_command(command_text, "ranked FTS command")?;
        let response = execute_command_async(&mut index, command).await?;
        let elapsed = started.elapsed();
        let Response::RankedSearchResults(hits) = response else {
            return Err(format!("{scenario} returned a non-ranked-search response").into());
        };
        verify_fts_ranked_hits(
            &hits,
            expected_count,
            &format!("{scenario} returned incorrect ranked results"),
        )?;
        let repeat_command = parse_bench_command(command_text, "ranked FTS command")?;
        let Response::RankedSearchResults(repeated) =
            execute_command_async(&mut index, repeat_command).await?
        else {
            return Err(format!("{scenario} repeat returned a non-ranked response").into());
        };
        require(
            hits == repeated,
            &format!("{scenario} returned nondeterministic ranked results"),
        )?;
        measurements.push(Measurement::new(scenario, sample, 1, 0, elapsed));
    }
    Ok(())
}

async fn ensure_docs_seeded<E: AsyncKVEngine>(
    index: &mut FtsIndex<E>,
    documents: &[(DocumentId, Vec<u8>)],
    seeded: &mut bool,
) -> BenchResult<()> {
    if !*seeded {
        for (id, document) in documents {
            index.put_document(id.clone(), document.clone()).await?;
        }
        *seeded = true;
    }
    Ok(())
}

async fn verify_fts_queries<E: AsyncKVEngine>(
    index: &FtsIndex<E>,
    result_limit: usize,
) -> BenchResult<()> {
    for (query, limit, expected_count, require_first, message) in [
        (
            FtsQuery::And(vec!["common".into()]),
            result_limit,
            result_limit,
            true,
            "FTS common-term search returned incorrect count or ordering",
        ),
        (
            FtsQuery::And(vec!["rareterm".into()]),
            10,
            1,
            true,
            "FTS rare-term search returned incorrect hits",
        ),
        (
            FtsQuery::And(vec!["notindexed".into()]),
            10,
            0,
            false,
            "FTS missing-term search returned hits",
        ),
        (
            FtsQuery::And(vec!["common".into(), "rareterm".into()]),
            10,
            1,
            true,
            "FTS AND search returned incorrect hits",
        ),
        (
            FtsQuery::Or(vec!["common".into(), "rareterm".into()]),
            result_limit,
            result_limit,
            true,
            "FTS OR search returned incorrect count or ordering",
        ),
    ] {
        let hits = index.search(query, limit).await?;
        verify_fts_search_hits(&hits, expected_count, require_first, message)?;
    }
    verify_fts_postings(index).await
}

async fn batch_workloads(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    if config.includes("e2e/batch_sequential_checkpoint") {
        let directory = config.temporary_directory()?;
        let settings = storage_config(config, config.flush_bytes);
        let mut engine = KV2::open(directory.path(), settings.clone()).await?;
        let expected = entries(config, false);
        let inputs = expected.clone();
        let started = Instant::now();
        for (key, value) in inputs {
            engine.put(key, value).await?;
        }
        let elapsed = started.elapsed();
        require_sstable_bytes(
            directory.path(),
            "sequential batch baseline produced no automatic checkpoint; increase --records or lower --flush-bytes",
        )?;
        verify_and_reopen(&mut engine, directory.path(), &settings, &expected).await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/batch_sequential_checkpoint",
                sample,
                config.records,
                config.logical_bytes(),
                elapsed,
            ),
            directory.path(),
        )?;
    }
    for &(batch_size, app_scenario, put_scenario, mixed_scenario) in BATCH_SCENARIOS {
        if config.includes(app_scenario) {
            let directory = config.temporary_directory()?;
            let settings = storage_config(config, config.flush_bytes);
            let mut engine = KV2::open(directory.path(), settings.clone()).await?;
            let expected = app_sequential_entries(config.records);
            let lines: Vec<String> = (0..config.records)
                .step_by(batch_size as usize)
                .map(|start| {
                    let end = (start + batch_size).min(config.records);
                    let mut line = String::from("BATCH");
                    for index in start..end {
                        line.push_str(&format!(" SET key-{index:016x} value-{index}"));
                    }
                    line
                })
                .collect();
            let started = Instant::now();
            for line in lines {
                let command = parse_bench_command(&line, "batch command")?;
                execute_command_async(&mut engine, command).await?;
            }
            let elapsed = started.elapsed();
            require_sstable_bytes(
                directory.path(),
                "batch workload produced no automatic checkpoint; increase --records or lower --flush-bytes",
            )?;
            verify_and_reopen(&mut engine, directory.path(), &settings, &expected).await?;
            record_with_disk(
                config,
                measurements,
                Measurement::new(
                    app_scenario,
                    sample,
                    config.records,
                    entries_bytes(&expected),
                    elapsed,
                ),
                directory.path(),
            )?;
        }
        for (mixed, scenario) in [(false, put_scenario), (true, mixed_scenario)] {
            if !config.includes(scenario) {
                continue;
            }
            let directory = config.temporary_directory()?;
            let settings = storage_config(config, config.flush_bytes);
            let mut engine = KV2::open(directory.path(), settings.clone()).await?;
            let expected = entries(config, false);
            let mut operations = Vec::new();
            for index in 0..config.records {
                if mixed && index % 2 == 0 {
                    operations.push(BatchOperation::Put {
                        key: config.key(index),
                        value: config.value(index + 1),
                    });
                    operations.push(BatchOperation::Delete {
                        key: config.key(index),
                    });
                }
                operations.push(BatchOperation::Put {
                    key: config.key(index),
                    value: config.value(index),
                });
            }
            let batches: Vec<Vec<BatchOperation>> = operations
                .chunks(batch_size as usize)
                .map(<[BatchOperation]>::to_vec)
                .collect();
            let started = Instant::now();
            for operations in batches {
                engine.write_batch(operations).await?;
            }
            let elapsed = started.elapsed();
            require_sstable_bytes(
                directory.path(),
                "batch workload produced no automatic checkpoint; increase --records or lower --flush-bytes",
            )?;
            verify_and_reopen(&mut engine, directory.path(), &settings, &expected).await?;
            let even_count = config.records / 2 + config.records % 2;
            let mutations = config.records + if mixed { 2 * even_count } else { 0 };
            let logical_bytes = config.logical_bytes()
                + if mixed {
                    even_count * (40 + config.value_bytes)
                } else {
                    0
                };
            record_with_disk(
                config,
                measurements,
                Measurement::new(scenario, sample, mutations, logical_bytes, elapsed),
                directory.path(),
            )?;
        }
    }
    Ok(())
}

fn parse_bench_command(
    line: &str,
    label: &str,
) -> BenchResult<ceredb::command::Command> {
    parse_command(line).map_err(|error| format!("benchmark generated invalid {label}: {error:?}").into())
}

fn require_sstable_bytes(path: &Path, message: &str) -> BenchResult<()> {
    require(DiskUsage::inspect(path)?.sstable_bytes > 0, message)
}

fn app_sequential_entries(records: u64) -> Entries {
    (0..records)
        .map(|index| {
            (
                format!("key-{index:016x}").into_bytes(),
                format!("value-{index}").into_bytes(),
            )
        })
        .collect()
}

fn entries_bytes(entries: &Entries) -> u64 {
    entries
        .iter()
        .map(|(key, value)| (key.len() + value.len()) as u64)
        .sum()
}

async fn verify_and_reopen(
    engine: &mut KV2,
    path: &Path,
    settings: &StorageConfig,
    expected: &Entries,
) -> BenchResult<()> {
    verify(engine, expected, false).await?;
    let reopened = KV2::open(path, settings.clone()).await?;
    verify(&reopened, expected, false).await
}

fn storage_config(config: &BenchConfig, threshold: u64) -> StorageConfig {
    StorageConfig {
        memtable_size_threshold: threshold,
        wal_segment_size: config.wal_segment_bytes,
        max_level0_files: usize::MAX,
        ..StorageConfig::default()
    }
}

fn entries(config: &BenchConfig, overwrite: bool) -> Entries {
    (0..config.records)
        .map(|index| {
            let value_index = if overwrite { index + 1 } else { index };
            (config.key(index), config.value(value_index))
        })
        .collect()
}

async fn verify(engine: &KV2, expected: &Entries, deleted: bool) -> BenchResult<()> {
    for (index, (key, value)) in expected.iter().enumerate() {
        let actual = engine.get(key).await?;
        let expected_value = if deleted && index % 2 == 0 {
            None
        } else {
            Some(value)
        };
        if actual.as_deref() != expected_value {
            return Err(format!("e2e get verification failed for key index {index}").into());
        }
    }
    Ok(())
}

async fn baseline(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    let directory = config.temporary_directory()?;
    let settings = storage_config(config, u64::MAX);
    let started = Instant::now();
    let mut engine = KV2::open(directory.path(), settings.clone()).await?;
    let elapsed = started.elapsed();
    if engine.get(&config.key(0)).await?.is_some() {
        return Err("fresh e2e database was not empty".into());
    }
    record_with_disk(
        config,
        measurements,
        Measurement::new("e2e/open_empty", sample, 1, 0, elapsed),
        directory.path(),
    )?;

    let expected = entries(config, false);
    let inputs = expected.clone();
    let started = Instant::now();
    for (key, value) in inputs {
        engine.put(key, value).await?;
    }
    let elapsed = started.elapsed();
    verify(&engine, &expected, false).await?;
    record_with_disk(
        config,
        measurements,
        Measurement::new(
            "e2e/put_sequential_durable",
            sample,
            config.records,
            config.logical_bytes(),
            elapsed,
        ),
        directory.path(),
    )?;

    if config.includes("e2e/reopen_before_flush") {
        drop(engine);
        let started = Instant::now();
        engine = KV2::open(directory.path(), settings).await?;
        let elapsed = started.elapsed();
        verify(&engine, &expected, false).await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/reopen_before_flush",
                sample,
                1,
                config.logical_bytes(),
                elapsed,
            ),
            directory.path(),
        )?;
    }

    if config.includes("e2e/get_present_single_pass") {
        let elapsed = timed_get_present(&engine, &expected, "e2e present read mismatch").await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/get_present_single_pass",
                sample,
                config.records,
                config.logical_bytes(),
                elapsed,
            ),
            directory.path(),
        )?;
    }
    if config.includes("e2e/get_missing_single_pass") {
        let keys: Vec<_> = (config.records
            ..config
                .records
                .checked_mul(2)
                .ok_or("record count overflow")?)
            .map(|index| config.key(index))
            .collect();
        let mut results = Vec::with_capacity(keys.len());
        let started = Instant::now();
        for key in &keys {
            results.push(black_box(engine.get(key).await?));
        }
        let elapsed = started.elapsed();
        require(
            results.iter().all(Option::is_none),
            "e2e missing key unexpectedly present",
        )?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/get_missing_single_pass",
                sample,
                config.records,
                config.records * 20,
                elapsed,
            ),
            directory.path(),
        )?;
    }

    if !config.includes_any(&[
        "e2e/overwrite_durable",
        "e2e/delete_durable",
        "e2e/range_scan",
    ]) {
        return Ok(());
    }
    let expected = entries(config, true);
    let inputs = expected.clone();
    let started = Instant::now();
    for (key, value) in inputs {
        engine.put(key, value).await?;
    }
    let elapsed = started.elapsed();
    verify(&engine, &expected, false).await?;
    record_with_disk(
        config,
        measurements,
        Measurement::new(
            "e2e/overwrite_durable",
            sample,
            config.records,
            config.logical_bytes(),
            elapsed,
        ),
        directory.path(),
    )?;

    if config.includes("e2e/delete_durable") || config.includes("e2e/range_scan") {
        let keys: Vec<_> = expected
            .iter()
            .step_by(2)
            .map(|(key, _)| key.clone())
            .collect();
        let operations = keys.len() as u64;
        let started = Instant::now();
        for key in keys {
            engine.delete(key).await?;
        }
        let elapsed = started.elapsed();
        verify(&engine, &expected, true).await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/delete_durable",
                sample,
                operations,
                operations * 20,
                elapsed,
            ),
            directory.path(),
        )?;
    }
    if config.includes("e2e/range_scan") {
        let lower = config.records / 4;
        let upper = config.records - config.records / 4;
        let range = config.key(lower)..config.key(upper);
        let wanted: Entries = expected
            .into_iter()
            .enumerate()
            .filter(|(index, _)| {
                *index as u64 >= lower && (*index as u64) < upper && index % 2 != 0
            })
            .map(|(_, entry)| entry)
            .collect();
        let logical_bytes = wanted.len() as u64 * (20 + config.value_bytes);
        let started = Instant::now();
        let actual = black_box(engine.scan(range).await?);
        let elapsed = started.elapsed();
        require(
            actual == wanted,
            &format!("e2e range scan mismatch after overwrite/delete: range {lower}..{upper}, expected {} live entries, got {} entries", wanted.len(), actual.len()),
        )?;
        record_with_disk(
            config,
            measurements,
            Measurement::new("e2e/range_scan", sample, 1, logical_bytes, elapsed),
            directory.path(),
        )?;
    }
    Ok(())
}

async fn timed_get_present(
    engine: &KV2,
    expected: &Entries,
    label: &str,
) -> BenchResult<std::time::Duration> {
    let mut results = Vec::with_capacity(expected.len());
    let started = Instant::now();
    for (key, _) in expected {
        results.push(black_box(engine.get(key).await?));
    }
    let elapsed = started.elapsed();
    for (index, (actual, (_, value))) in results.iter().zip(expected).enumerate() {
        require(
            actual.as_deref() == Some(value),
            &format!("{label} at {index}"),
        )?;
    }
    Ok(elapsed)
}

async fn checkpoints(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    let directory = config.temporary_directory()?;
    let settings = storage_config(config, config.flush_bytes);
    let mut engine = KV2::open(directory.path(), settings.clone()).await?;
    let before = DiskUsage::inspect(directory.path())?;
    let expected = entries(config, false);
    let inputs = expected.clone();
    let started = Instant::now();
    for (key, value) in inputs {
        engine.put(key, value).await?;
    }
    let elapsed = started.elapsed();
    verify(&engine, &expected, false).await?;
    let after = DiskUsage::inspect(directory.path())?;
    require(
        after.sstable_bytes > before.sstable_bytes,
        "automatic checkpoint produced no SSTable; increase --records or lower --flush-bytes",
    )?;
    require(
        after.wal_bytes > 0,
        "automatic checkpoint unexpectedly retained no WAL bytes",
    )?;
    eprintln!(
        "e2e checkpoint sample={sample}: before={before:?}, after={after:?}; compaction disabled; page cache uncontrolled"
    );
    record_with_disk(
        config,
        measurements,
        Measurement::new(
            "e2e/put_automatic_checkpoint",
            sample,
            config.records,
            config.logical_bytes(),
            elapsed,
        ),
        directory.path(),
    )?;
    if config.includes("e2e/get_after_flush") {
        let elapsed =
            timed_get_present(&engine, &expected, "e2e post-flush get verification failed").await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/get_after_flush",
                sample,
                config.records,
                config.logical_bytes(),
                elapsed,
            ),
            directory.path(),
        )?;
    }
    if config.includes("e2e/range_scan_after_flush") {
        let range = config.key(0)..config.key(config.records);
        let started = Instant::now();
        let actual = black_box(engine.scan(range).await?);
        let elapsed = started.elapsed();
        require(
            actual == expected,
            &format!(
                "e2e range scan after flush mismatch: expected {} entries, got {} entries",
                expected.len(),
                actual.len()
            ),
        )?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/range_scan_after_flush",
                sample,
                1,
                config.logical_bytes(),
                elapsed,
            ),
            directory.path(),
        )?;
    }
    if config.includes("e2e/reopen_after_flush") {
        drop(engine);
        let started = Instant::now();
        engine = KV2::open(directory.path(), settings).await?;
        let elapsed = started.elapsed();
        verify(&engine, &expected, false).await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/reopen_after_flush",
                sample,
                1,
                config.logical_bytes(),
                elapsed,
            ),
            directory.path(),
        )?;
    }
    Ok(())
}

async fn wal_checkpoint_reclamation(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    let directory = config.temporary_directory()?;
    let settings = storage_config(config, config.flush_bytes);
    let mut engine = KV2::open(directory.path(), settings.clone()).await?;
    let records_per_cycle = 8_u64;
    let cycles = config.records.div_ceil(records_per_cycle);
    let started = Instant::now();
    let mut expected = Vec::new();

    for cycle in 0..cycles {
        let first = cycle * records_per_cycle;
        let end = (first + records_per_cycle).min(config.records);
        for index in first..end {
            let key = config.key(index);
            let value = config.value(index);
            let before_put = DiskUsage::inspect(directory.path())?;
            let before_segments = wal_segment_ids(&directory.path().join("wal"))?;
            engine.put(key.clone(), value.clone()).await?;
            let after_put = DiskUsage::inspect(directory.path())?;
            let after_segments = wal_segment_ids(&directory.path().join("wal"))?;
            if after_put.sstable_bytes > before_put.sstable_bytes {
                eprintln!(
                    "e2e WAL checkpoint sample={sample} record={} before_segment_ids={before_segments:?} before_wal_bytes={} after_segment_ids={after_segments:?} after_wal_bytes={}",
                    index + 1,
                    before_put.wal_bytes,
                    after_put.wal_bytes,
                );
            }
            expected.push((key, value));
        }
        verify(&engine, &expected, false).await?;
        let before_reopen = DiskUsage::inspect(directory.path())?;
        let before_segments = wal_segment_ids(&directory.path().join("wal"))?;
        drop(engine);
        engine = KV2::open(directory.path(), settings.clone()).await?;
        verify(&engine, &expected, false).await?;
        let after_reopen = DiskUsage::inspect(directory.path())?;
        let after_segments = wal_segment_ids(&directory.path().join("wal"))?;
        eprintln!(
            "e2e WAL reclamation sample={sample} cycle={}/{} records={} before_segment_ids={before_segments:?} before_wal_bytes={} after_segment_ids={after_segments:?} after_wal_bytes={}",
            cycle + 1,
            cycles,
            expected.len(),
            before_reopen.wal_bytes,
            after_reopen.wal_bytes,
        );
    }

    let elapsed = started.elapsed();
    for index in 0..2 {
        let key = config.key(config.records + index);
        let value = config.value(config.records + index);
        engine.put(key.clone(), value.clone()).await?;
        expected.push((key, value));
    }
    verify(&engine, &expected, false).await?;
    drop(engine);
    let mut engine = KV2::open(directory.path(), settings).await?;
    verify(&engine, &expected, false).await?;
    engine
        .put(
            config.key(config.records + 2),
            config.value(config.records + 2),
        )
        .await?;
    measurements.push(Measurement::new(
        "e2e/wal_checkpoint_reclamation",
        sample,
        config.records,
        config.logical_bytes(),
        elapsed,
    ));
    Ok(())
}

fn wal_segment_ids(directory: &Path) -> BenchResult<Vec<u64>> {
    let mut ids: Vec<_> = std::fs::read_dir(directory)?
        .filter_map(Result::ok)
        .filter_map(|entry| {
            entry
                .path()
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.parse().ok())
        })
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

async fn checkpoint_mutations(
    config: &BenchConfig,
    sample: usize,
    measurements: &mut Vec<Measurement>,
) -> BenchResult<()> {
    if config.includes("app/sequential_set_checkpoint") {
        let directory = config.temporary_directory()?;
        let settings = storage_config(config, config.flush_bytes);
        let mut engine = KV2::open(directory.path(), settings.clone()).await?;
        let expected = app_sequential_entries(config.records);
        let commands: Vec<String> = expected
            .iter()
            .map(|(key, value)| {
                format!(
                    "SET {} {}",
                    String::from_utf8_lossy(key),
                    String::from_utf8_lossy(value)
                )
            })
            .collect();
        let started = Instant::now();
        for line in commands {
            let command = parse_bench_command(&line, "SET command")?;
            execute_command_async(&mut engine, command).await?;
        }
        let elapsed = started.elapsed();
        require_sstable_bytes(
            directory.path(),
            "app sequential workload produced no automatic checkpoint; increase --records or lower --flush-bytes",
        )?;
        verify_and_reopen(&mut engine, directory.path(), &settings, &expected).await?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "app/sequential_set_checkpoint",
                sample,
                config.records,
                entries_bytes(&expected),
                elapsed,
            ),
            directory.path(),
        )?;
    }
    let directory = config.temporary_directory()?;
    let settings = storage_config(config, config.flush_bytes);
    let mut engine = KV2::open(directory.path(), settings.clone()).await?;
    let mut expected = entries(config, false);
    for (key, value) in expected.clone() {
        engine.put(key, value).await?;
    }
    require_sstable_bytes(
        directory.path(),
        "mutation checkpoint produced no SSTable; increase --records or lower --flush-bytes",
    )?;
    for index in (0..expected.len()).step_by(2) {
        engine.delete(expected[index].0.clone()).await?;
    }
    verify(&engine, &expected, true).await?;
    let surviving: Entries = expected
        .iter()
        .enumerate()
        .filter(|(index, _)| index % 2 != 0)
        .map(|(_, entry)| entry.clone())
        .collect();
    if config.includes("e2e/range_scan_after_flush_delete") {
        let range = config.key(0)..config.key(config.records);
        let started = Instant::now();
        let actual = black_box(engine.scan(range).await?);
        let elapsed = started.elapsed();
        require(
            actual == surviving,
            "post-flush scan resurrected deleted entries or lost surviving values",
        )?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/range_scan_after_flush_delete",
                sample,
                1,
                surviving.len() as u64 * (20 + config.value_bytes),
                elapsed,
            ),
            directory.path(),
        )?;
    }
    if config.includes("e2e/range_scan_after_flush_reinsert") {
        for index in (0..expected.len()).step_by(2) {
            let value = config.value(index as u64 + 2);
            engine.put(expected[index].0.clone(), value.clone()).await?;
            expected[index].1 = value;
        }
        verify(&engine, &expected, false).await?;
        let range = config.key(0)..config.key(config.records);
        let started = Instant::now();
        let actual = black_box(engine.scan(range).await?);
        let elapsed = started.elapsed();
        require(
            actual == expected,
            "post-flush scan lost reinserted values or returned older versions",
        )?;
        record_with_disk(
            config,
            measurements,
            Measurement::new(
                "e2e/range_scan_after_flush_reinsert",
                sample,
                1,
                config.logical_bytes(),
                elapsed,
            ),
            directory.path(),
        )?;
        drop(engine);
        let engine = KV2::open(directory.path(), settings).await?;
        verify(&engine, &expected, false).await?;
        require(
            engine
                .scan(config.key(0)..config.key(config.records))
                .await?
                == expected,
            "reopened mutation workload returned inconsistent scan results",
        )?;
    }
    Ok(())
}
