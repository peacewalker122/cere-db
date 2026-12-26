use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use ceredb::command::{Command, parse_command};
use ceredb::{
    BatchOperation, Bm25Config, DocumentId, ExperimentalEngine, FtsIndex, FtsQuery, KV2,
    StorageConfig, api::api::AsyncKVEngine,
};
use hegel::generators as gs;
use hegel::{HealthCheck, Settings, TestCase};

const INTERESTING_KEYS: [&[u8]; 8] = [
    b"",
    &[0x00],
    &[0x00, 0x01],
    &[0x80],
    &[0xff],
    &[0xff, 0xfe],
    b"a",
    b"b",
];

const FTS_VOCAB: [&str; 8] = [
    "rust", "wal", "lsm", "sstable", "raft", "Café", "東京", "alpha123",
];

const FTS_DOC_IDS: [&str; 5] = ["doc-1", "doc-2", "doc-3", "doc-4", "doc-5"];

const FTS_SEPARATORS: [&str; 5] = [" ", ", ", "---", "\n", " / "];

fn storage_settings() -> Settings {
    let settings = Settings::new().suppress_health_check([HealthCheck::TooSlow]);
    match std::env::var("HEGEL_TEST_CASES") {
        Ok(value) if !value.trim().is_empty() => settings,
        _ => settings.test_cases(25),
    }
}

#[derive(Debug, Clone)]
enum BatchOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl BatchOp {
    fn to_engine_op(&self) -> BatchOperation {
        match self {
            Self::Put { key, value } => BatchOperation::Put {
                key: key.clone(),
                value: value.clone(),
            },
            Self::Delete { key } => BatchOperation::Delete { key: key.clone() },
        }
    }

    fn apply_to_model(&self, model: &mut BTreeMap<Vec<u8>, Vec<u8>>, seen: &mut BTreeSet<Vec<u8>>) {
        match self {
            Self::Put { key, value } => {
                seen.insert(key.clone());
                model.insert(key.clone(), value.clone());
            }
            Self::Delete { key } => {
                seen.insert(key.clone());
                model.remove(key);
            }
        }
    }
}

#[derive(Debug, Clone)]
enum KvOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Batch(Vec<BatchOp>),
    Reopen,
}

#[derive(Debug, Clone)]
enum ExperimentalOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Batch(Vec<BatchOp>),
    Clean,
    Reopen,
}

#[derive(Debug, Clone)]
struct KeyRange {
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
}

impl KeyRange {
    fn bounds(&self) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        (self.start.clone(), self.end.clone())
    }
}

#[derive(Debug, Clone)]
enum FtsOp {
    PutDocument { id: String, text: String },
    PutDocuments(Vec<(String, String)>),
    DeleteDocument { id: String },
    PutKv { key: Vec<u8>, value: Vec<u8> },
    Reopen,
}

#[derive(Debug, Clone)]
struct FtsQuerySpec {
    is_and: bool,
    terms: Vec<String>,
    limit: usize,
}

impl FtsQuerySpec {
    fn to_query(&self) -> FtsQuery {
        if self.is_and {
            FtsQuery::And(self.terms.clone())
        } else {
            FtsQuery::Or(self.terms.clone())
        }
    }
}

fn draw_key(tc: &TestCase) -> Vec<u8> {
    if tc.draw(gs::booleans()) {
        tc.draw(gs::sampled_from(&INTERESTING_KEYS)).to_vec()
    } else {
        tc.draw(gs::binary().max_size(4))
    }
}

fn draw_value(tc: &TestCase) -> Vec<u8> {
    tc.draw(gs::binary().max_size(48))
}

fn draw_batch_op(tc: &TestCase) -> BatchOp {
    if tc.draw(gs::booleans()) {
        BatchOp::Put {
            key: draw_key(tc),
            value: draw_value(tc),
        }
    } else {
        BatchOp::Delete { key: draw_key(tc) }
    }
}

fn batch_op_gen() -> impl hegel::PrintableGenerator<BatchOp> {
    hegel::compose!(|tc| { draw_batch_op(tc) })
}

fn kv_op_gen() -> impl hegel::PrintableGenerator<KvOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(3)) {
            0 => KvOp::Put {
                key: draw_key(tc),
                value: draw_value(tc),
            },
            1 => KvOp::Delete { key: draw_key(tc) },
            2 => KvOp::Batch(tc.draw(gs::vecs(batch_op_gen()).max_size(6))),
            _ => KvOp::Reopen,
        }
    })
}

fn experimental_op_gen() -> impl hegel::PrintableGenerator<ExperimentalOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(4)) {
            0 => ExperimentalOp::Put {
                key: draw_key(tc),
                value: draw_value(tc),
            },
            1 => ExperimentalOp::Delete { key: draw_key(tc) },
            2 => ExperimentalOp::Batch(tc.draw(gs::vecs(batch_op_gen()).max_size(6))),
            3 => ExperimentalOp::Clean,
            _ => ExperimentalOp::Reopen,
        }
    })
}

fn key_range_gen() -> impl hegel::PrintableGenerator<KeyRange> {
    hegel::compose!(|tc| {
        let first = draw_key(tc);
        let second = draw_key(tc);
        let (low, high) = if first <= second {
            (first, second)
        } else {
            (second, first)
        };
        if low < high {
            let start = match tc.draw(gs::integers::<u8>().max_value(2)) {
                0 => Bound::Unbounded,
                1 => Bound::Included(low),
                _ => Bound::Excluded(low),
            };
            let end = match tc.draw(gs::integers::<u8>().max_value(2)) {
                0 => Bound::Unbounded,
                1 => Bound::Included(high),
                _ => Bound::Excluded(high),
            };
            KeyRange { start, end }
        } else {
            match tc.draw(gs::integers::<u8>().max_value(3)) {
                0 => KeyRange {
                    start: Bound::Unbounded,
                    end: Bound::Unbounded,
                },
                1 => KeyRange {
                    start: Bound::Included(low),
                    end: Bound::Unbounded,
                },
                2 => KeyRange {
                    start: Bound::Unbounded,
                    end: Bound::Included(high),
                },
                _ => KeyRange {
                    start: Bound::Included(low),
                    end: Bound::Included(high),
                },
            }
        }
    })
}

async fn verify_kv_state<E: AsyncKVEngine>(
    engine: &E,
    model: &BTreeMap<Vec<u8>, Vec<u8>>,
    seen_keys: &BTreeSet<Vec<u8>>,
    ranges: &[KeyRange],
) {
    for key in seen_keys {
        let actual = engine.get(key).await.unwrap().map(|v| v.into_owned());
        assert_eq!(actual.as_deref(), model.get(key).map(Vec::as_slice));
    }
    let expected_all: Vec<(Vec<u8>, Vec<u8>)> =
        model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(engine.scan(..).await.unwrap(), expected_all);
    for range in ranges {
        let expected_range: Vec<(Vec<u8>, Vec<u8>)> = model
            .range(range.bounds())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(engine.scan(range.bounds()).await.unwrap(), expected_range);
    }
}

#[tokio::test]
#[hegel::test(storage_settings())]
async fn kv2_matches_model_across_batches_scans_and_reopens(tc: TestCase) {
    let ops = tc.draw(gs::vecs(kv_op_gen()).min_size(1).max_size(14));
    let ranges = tc.draw(gs::vecs(key_range_gen()).min_size(1).max_size(6));
    let dir = tempfile::tempdir().unwrap();
    let config = StorageConfig {
        memtable_size_threshold: 64,
        wal_segment_size: 256,
        max_level0_files: 2,
        ..StorageConfig::default()
    };
    let mut engine = KV2::open(dir.path(), config.clone()).await.unwrap();
    let mut model = BTreeMap::new();
    let mut seen_keys = BTreeSet::new();

    for op in ops {
        match op {
            KvOp::Put { key, value } => {
                engine.put(key.clone(), value.clone()).await.unwrap();
                seen_keys.insert(key.clone());
                model.insert(key, value);
            }
            KvOp::Delete { key } => {
                engine.delete(key.clone()).await.unwrap();
                seen_keys.insert(key.clone());
                model.remove(&key);
            }
            KvOp::Batch(batch_ops) => {
                let engine_ops = batch_ops.iter().map(BatchOp::to_engine_op).collect();
                engine.write_batch(engine_ops).await.unwrap();
                for inner in &batch_ops {
                    inner.apply_to_model(&mut model, &mut seen_keys);
                }
            }
            KvOp::Reopen => {
                engine.shutdown().await.unwrap();
                drop(engine);
                engine = KV2::open(dir.path(), config.clone()).await.unwrap();
            }
        }
    }

    verify_kv_state(&engine, &model, &seen_keys, &ranges).await;
    engine.shutdown().await.unwrap();
    drop(engine);

    let mut reopened = KV2::open(dir.path(), config.clone()).await.unwrap();
    verify_kv_state(&reopened, &model, &seen_keys, &ranges).await;
    reopened.shutdown().await.unwrap();
    drop(reopened);

    let mut reopened_again = KV2::open(dir.path(), config).await.unwrap();
    verify_kv_state(&reopened_again, &model, &seen_keys, &ranges).await;
    reopened_again.shutdown().await.unwrap();
}

#[tokio::test]
#[hegel::test(storage_settings())]
async fn experimental_matches_model_across_clean_and_reopens(tc: TestCase) {
    let ops = tc.draw(gs::vecs(experimental_op_gen()).min_size(1).max_size(12));
    let ranges = tc.draw(gs::vecs(key_range_gen()).min_size(1).max_size(4));
    let dir = tempfile::tempdir().unwrap();
    let mut engine = ExperimentalEngine::open(dir.path()).await.unwrap();
    let mut model = BTreeMap::new();
    let mut seen_keys = BTreeSet::new();

    for op in ops {
        match op {
            ExperimentalOp::Put { key, value } => {
                engine.put(key.clone(), value.clone()).await.unwrap();
                seen_keys.insert(key.clone());
                model.insert(key, value);
            }
            ExperimentalOp::Delete { key } => {
                engine.delete(key.clone()).await.unwrap();
                seen_keys.insert(key.clone());
                model.remove(&key);
            }
            ExperimentalOp::Batch(batch_ops) => {
                let engine_ops = batch_ops.iter().map(BatchOp::to_engine_op).collect();
                engine.write_batch(engine_ops).await.unwrap();
                for inner in &batch_ops {
                    inner.apply_to_model(&mut model, &mut seen_keys);
                }
            }
            ExperimentalOp::Clean => {
                engine.clean().await.unwrap();
            }
            ExperimentalOp::Reopen => {
                engine.shutdown().await.unwrap();
                drop(engine);
                engine = ExperimentalEngine::open(dir.path()).await.unwrap();
            }
        }
    }

    verify_kv_state(&engine, &model, &seen_keys, &ranges).await;
    engine.shutdown().await.unwrap();
    drop(engine);

    let mut reopened = ExperimentalEngine::open(dir.path()).await.unwrap();
    verify_kv_state(&reopened, &model, &seen_keys, &ranges).await;
    reopened.shutdown().await.unwrap();
    drop(reopened);

    let mut reopened_again = ExperimentalEngine::open(dir.path()).await.unwrap();
    verify_kv_state(&reopened_again, &model, &seen_keys, &ranges).await;
    reopened_again.shutdown().await.unwrap();
}

fn tokenize_reference(text: &str) -> BTreeMap<String, u64> {
    let mut terms = BTreeMap::new();
    let mut current = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() {
            current.extend(ch.to_lowercase());
        } else if !current.is_empty() {
            *terms.entry(std::mem::take(&mut current)).or_insert(0) += 1;
        }
    }
    if !current.is_empty() {
        *terms.entry(current).or_insert(0) += 1;
    }
    terms
}

fn draw_vocab_term(tc: &TestCase) -> String {
    let raw = tc.draw(gs::sampled_from(&FTS_VOCAB));
    match tc.draw(gs::integers::<u8>().max_value(2)) {
        0 => raw.to_string(),
        1 => raw.to_lowercase(),
        _ => raw.to_uppercase(),
    }
}

fn draw_doc_text(tc: &TestCase) -> String {
    match tc.draw(gs::integers::<u8>().max_value(9)) {
        0 => String::new(),
        1 => "---".to_string(),
        _ => {
            let count = tc.draw(gs::integers::<usize>().min_value(1).max_value(8));
            let mut text = draw_vocab_term(tc);
            for _ in 1..count {
                text.push_str(tc.draw(gs::sampled_from(&FTS_SEPARATORS)));
                text.push_str(&draw_vocab_term(tc));
            }
            text
        }
    }
}

fn fts_doc_pair_gen() -> impl hegel::PrintableGenerator<(String, String)> {
    hegel::compose!(|tc| {
        let id = tc.draw(gs::sampled_from(&FTS_DOC_IDS)).to_string();
        let text = draw_doc_text(tc);
        (id, text)
    })
}

fn fts_op_gen() -> impl hegel::PrintableGenerator<FtsOp> {
    hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(4)) {
            0 => FtsOp::PutDocument {
                id: tc.draw(gs::sampled_from(&FTS_DOC_IDS)).to_string(),
                text: draw_doc_text(tc),
            },
            1 => FtsOp::PutDocuments(tc.draw(gs::vecs(fts_doc_pair_gen()).max_size(6))),
            2 => FtsOp::DeleteDocument {
                id: tc.draw(gs::sampled_from(&FTS_DOC_IDS)).to_string(),
            },
            3 => {
                let mut key = b"user:".to_vec();
                key.extend_from_slice(&draw_key(tc));
                FtsOp::PutKv {
                    key,
                    value: draw_value(tc),
                }
            }
            _ => FtsOp::Reopen,
        }
    })
}

fn fts_query_gen() -> impl hegel::PrintableGenerator<FtsQuerySpec> {
    hegel::compose!(|tc| {
        let is_and = tc.draw(gs::booleans());
        let term_count = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
        let mut terms = Vec::with_capacity(term_count);
        for _ in 0..term_count {
            terms.push(draw_vocab_term(tc));
        }
        let limit = tc.draw(gs::integers::<usize>().max_value(6));
        FtsQuerySpec {
            is_and,
            terms,
            limit,
        }
    })
}

async fn verify_fts_state(
    index: &FtsIndex<KV2>,
    doc_model: &BTreeMap<String, String>,
    kv_model: &BTreeMap<Vec<u8>, Vec<u8>>,
    queries: &[FtsQuerySpec],
) {
    for raw_id in FTS_DOC_IDS {
        let doc_id = DocumentId::new(raw_id).unwrap();
        let actual = index.get_document(&doc_id).await.unwrap();
        let expected = doc_model.get(raw_id).map(|text| text.as_bytes().to_vec());
        assert_eq!(actual, expected);
    }

    for spec in queries {
        let query_terms: BTreeSet<String> = spec
            .terms
            .iter()
            .flat_map(|term| tokenize_reference(term).into_keys())
            .collect();
        let mut expected_ids = Vec::new();
        for (id, text) in doc_model {
            let doc_terms = tokenize_reference(text);
            let matched = if spec.is_and {
                query_terms.iter().all(|term| doc_terms.contains_key(term))
            } else {
                query_terms.iter().any(|term| doc_terms.contains_key(term))
            };
            if matched {
                expected_ids.push(id.clone());
            }
        }
        let query = spec.to_query();
        let limited_hits = index.search(query.clone(), spec.limit).await.unwrap();
        let expected_limited: Vec<(String, Vec<u8>)> = expected_ids
            .iter()
            .take(spec.limit)
            .map(|id| (id.clone(), doc_model[id].as_bytes().to_vec()))
            .collect();
        let actual_limited: Vec<(String, Vec<u8>)> = limited_hits
            .into_iter()
            .map(|hit| (hit.id.as_str().to_string(), hit.document))
            .collect();
        assert_eq!(actual_limited, expected_limited);

        let full_hits = index.search(query.clone(), 1000).await.unwrap();
        let full_hit_ids: BTreeSet<String> = full_hits
            .into_iter()
            .map(|hit| hit.id.as_str().to_string())
            .collect();
        let full_ranked = index
            .search_ranked(query.clone(), 1000, Bm25Config::default())
            .await
            .unwrap();
        let ranked_ids: BTreeSet<String> = full_ranked
            .iter()
            .map(|hit| hit.id.as_str().to_string())
            .collect();
        assert_eq!(ranked_ids, full_hit_ids);
        for hit in &full_ranked {
            assert!(hit.score.is_finite() && hit.score > 0.0);
        }
        for pair in full_ranked.windows(2) {
            let ordering = pair[1]
                .score
                .total_cmp(&pair[0].score)
                .then_with(|| pair[0].id.cmp(&pair[1].id));
            assert!(ordering.is_le());
        }
        let limited_ranked = index
            .search_ranked(query, spec.limit, Bm25Config::default())
            .await
            .unwrap();
        assert_eq!(
            limited_ranked,
            full_ranked.into_iter().take(spec.limit).collect::<Vec<_>>()
        );
    }

    let expected_kv: Vec<(Vec<u8>, Vec<u8>)> = kv_model
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(index.scan(..).await.unwrap(), expected_kv);
}

#[tokio::test]
#[hegel::test(storage_settings())]
async fn fts_matches_model_across_batches_queries_and_reopens(tc: TestCase) {
    let ops = tc.draw(gs::vecs(fts_op_gen()).min_size(1).max_size(12));
    let queries = tc.draw(gs::vecs(fts_query_gen()).min_size(1).max_size(5));
    let dir = tempfile::tempdir().unwrap();
    let mut index = FtsIndex::open(KV2::open_with_defaults(dir.path()).await.unwrap())
        .await
        .unwrap();
    let mut doc_model = BTreeMap::new();
    let mut kv_model = BTreeMap::new();

    for op in ops {
        match op {
            FtsOp::PutDocument { id, text } => {
                let doc_id = DocumentId::new(id.clone()).unwrap();
                index
                    .put_document(doc_id, text.as_bytes().to_vec())
                    .await
                    .unwrap();
                doc_model.insert(id, text);
            }
            FtsOp::PutDocuments(docs) => {
                let payload = docs
                    .iter()
                    .map(|(id, text)| (DocumentId::new(id.clone()).unwrap(), text.as_bytes().to_vec()))
                    .collect();
                index.put_documents(payload).await.unwrap();
                for (id, text) in docs {
                    doc_model.insert(id, text);
                }
            }
            FtsOp::DeleteDocument { id } => {
                let doc_id = DocumentId::new(id.clone()).unwrap();
                let deleted = index.delete_document(&doc_id).await.unwrap();
                assert_eq!(deleted, doc_model.remove(&id).is_some());
            }
            FtsOp::PutKv { key, value } => {
                index.put(key.clone(), value.clone()).await.unwrap();
                kv_model.insert(key, value);
            }
            FtsOp::Reopen => {
                let mut kv = index.into_inner();
                kv.shutdown().await.unwrap();
                drop(kv);
                index = FtsIndex::open(KV2::open_with_defaults(dir.path()).await.unwrap())
                    .await
                    .unwrap();
            }
        }
    }

    verify_fts_state(&index, &doc_model, &kv_model, &queries).await;
    let mut kv = index.into_inner();
    kv.shutdown().await.unwrap();
    drop(kv);

    let reopened = FtsIndex::open(KV2::open_with_defaults(dir.path()).await.unwrap())
        .await
        .unwrap();
    verify_fts_state(&reopened, &doc_model, &kv_model, &queries).await;
    let mut kv = reopened.into_inner();
    kv.shutdown().await.unwrap();
}

fn quote_arg(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        if ch == '\\' || ch == '"' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

fn draw_cmd_text(tc: &TestCase) -> String {
    tc.draw(gs::text().max_size(32))
}

#[hegel::test]
fn parse_command_roundtrips_quoted_commands(tc: TestCase) {
    let (input, expected) = match tc.draw(gs::integers::<u8>().max_value(8)) {
        0 => {
            let key = draw_cmd_text(&tc);
            let value = draw_cmd_text(&tc);
            (
                format!("SET {} {}", quote_arg(&key), quote_arg(&value)),
                Command::Set { key, value },
            )
        }
        1 => {
            let key = draw_cmd_text(&tc);
            (format!("GET {}", quote_arg(&key)), Command::Get { key })
        }
        2 => {
            let key = draw_cmd_text(&tc);
            (
                format!("DELETE {}", quote_arg(&key)),
                Command::Delete { key },
            )
        }
        3 => {
            let count = tc.draw(gs::integers::<usize>().min_value(1).max_value(6));
            let mut input = String::from("BATCH");
            let mut operations = Vec::with_capacity(count);
            for _ in 0..count {
                if tc.draw(gs::booleans()) {
                    let key = draw_cmd_text(&tc);
                    let value = draw_cmd_text(&tc);
                    input.push_str(&format!(" SET {} {}", quote_arg(&key), quote_arg(&value)));
                    operations.push(BatchOperation::Put {
                        key: key.into_bytes(),
                        value: value.into_bytes(),
                    });
                } else {
                    let key = draw_cmd_text(&tc);
                    input.push_str(&format!(" DELETE {}", quote_arg(&key)));
                    operations.push(BatchOperation::Delete {
                        key: key.into_bytes(),
                    });
                }
            }
            (input, Command::Batch { operations })
        }
        4 => {
            let id = draw_cmd_text(&tc);
            let text = draw_cmd_text(&tc);
            (
                format!("DOC PUT {} {}", quote_arg(&id), quote_arg(&text)),
                Command::DocumentPut { id, text },
            )
        }
        5 => {
            let id = draw_cmd_text(&tc);
            (
                format!("DOC GET {}", quote_arg(&id)),
                Command::DocumentGet { id },
            )
        }
        6 => {
            let id = draw_cmd_text(&tc);
            (
                format!("DOC DELETE {}", quote_arg(&id)),
                Command::DocumentDelete { id },
            )
        }
        7 => {
            let is_and = tc.draw(gs::booleans());
            let query_text = draw_cmd_text(&tc);
            let mode = if is_and { "AND" } else { "OR" };
            let query = if is_and {
                FtsQuery::And(vec![query_text.clone()])
            } else {
                FtsQuery::Or(vec![query_text.clone()])
            };
            (
                format!("FTS {} {}", mode, quote_arg(&query_text)),
                Command::Search { query },
            )
        }
        _ => {
            let is_and = tc.draw(gs::booleans());
            let query_text = draw_cmd_text(&tc);
            let mode = if is_and { "AND" } else { "OR" };
            let query = if is_and {
                FtsQuery::And(vec![query_text.clone()])
            } else {
                FtsQuery::Or(vec![query_text.clone()])
            };
            (
                format!("FTS RANK {} {}", mode, quote_arg(&query_text)),
                Command::RankedSearch { query },
            )
        }
    };

    assert_eq!(parse_command(&input), Ok(expected));
}

#[hegel::test]
fn parse_command_never_panics_on_arbitrary_text(tc: TestCase) {
    let input = tc.draw(gs::text().max_size(128));
    let _ = parse_command(&input);
}
