use crate::{
    api::api::{AsyncKVEngine, BatchOperation, KVEngine},
    error::DBError,
    fts::{Bm25Config, DocumentId, FtsIndex, FtsQuery, RankedSearchHit, SearchHit},
};

pub trait FtsCommandEngine: AsyncKVEngine {
    async fn put_document(&mut self, _id: DocumentId, _document: Vec<u8>) -> Result<(), DBError> {
        Err(unsupported_fts())
    }

    async fn get_document(&self, _id: &DocumentId) -> Result<Option<Vec<u8>>, DBError> {
        Err(unsupported_fts())
    }

    async fn delete_document(&mut self, _id: &DocumentId) -> Result<bool, DBError> {
        Err(unsupported_fts())
    }

    async fn search(&self, _query: FtsQuery, _limit: usize) -> Result<Vec<SearchHit>, DBError> {
        Err(unsupported_fts())
    }

    async fn search_ranked(
        &self,
        _query: FtsQuery,
        _limit: usize,
        _config: Bm25Config,
    ) -> Result<Vec<RankedSearchHit>, DBError> {
        Err(unsupported_fts())
    }
}

impl<E: AsyncKVEngine> FtsCommandEngine for FtsIndex<E> {
    async fn put_document(&mut self, id: DocumentId, document: Vec<u8>) -> Result<(), DBError> {
        FtsIndex::put_document(self, id, document).await
    }

    async fn get_document(&self, id: &DocumentId) -> Result<Option<Vec<u8>>, DBError> {
        FtsIndex::get_document(self, id).await
    }

    async fn delete_document(&mut self, id: &DocumentId) -> Result<bool, DBError> {
        FtsIndex::delete_document(self, id).await
    }

    async fn search(&self, query: FtsQuery, limit: usize) -> Result<Vec<SearchHit>, DBError> {
        FtsIndex::search(self, query, limit).await
    }

    async fn search_ranked(
        &self,
        query: FtsQuery,
        limit: usize,
        config: Bm25Config,
    ) -> Result<Vec<RankedSearchHit>, DBError> {
        FtsIndex::search_ranked(self, query, limit, config).await
    }
}

impl FtsCommandEngine for crate::storage::kv2::KV2 {}
impl FtsCommandEngine for crate::storage::kv2::RaftKV2 {}

fn unsupported_fts() -> DBError {
    DBError::StorageError(
        "document and full-text search commands are unsupported by this engine".into(),
    )
}

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Set { key: String, value: String },
    Get { key: String },
    Delete { key: String },
    Batch { operations: Vec<BatchOperation> },
    DocumentPut { id: String, text: String },
    DocumentGet { id: String },
    DocumentDelete { id: String },
    Search { query: FtsQuery },
    RankedSearch { query: FtsQuery },
    Exit,
}

#[derive(Debug, PartialEq)]
pub enum Response {
    Ok,
    Value(String),
    Nil,
    Document(Option<Vec<u8>>),
    SearchResults(Vec<SearchHit>),
    RankedSearchResults(Vec<RankedSearchHit>),
    Bye,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    UnterminatedQuotedValue,
    UnknownCommand(String),
    InvalidArity {
        command: String,
        expected: &'static str,
    },
}

fn invalid_arity(command: impl Into<String>, expected: &'static str) -> ParseError {
    ParseError::InvalidArity {
        command: command.into(),
        expected,
    }
}

fn fts_query(mode: &str, text: String) -> Option<FtsQuery> {
    match mode.to_uppercase().as_str() {
        "AND" => Some(FtsQuery::And(vec![text])),
        "OR" => Some(FtsQuery::Or(vec![text])),
        _ => None,
    }
}

fn get_response(value: Option<std::borrow::Cow<'_, Vec<u8>>>) -> Response {
    match value {
        Some(value) => Response::Value(String::from_utf8_lossy(&value).to_string()),
        None => Response::Nil,
    }
}

pub(crate) fn format_parse_error(err: &ParseError) -> Option<String> {
    match err {
        ParseError::Empty => None,
        ParseError::UnknownCommand(cmd) => Some(format!("unknown command: {cmd}")),
        ParseError::InvalidArity { expected, .. } => Some(format!("usage: {expected}")),
        ParseError::UnterminatedQuotedValue => Some("unterminated quoted value".to_string()),
    }
}

pub fn parse_command(input: &str) -> Result<Command, ParseError> {
    let tokens = tokenize(input)?;
    let Some(first) = tokens.first() else {
        return Err(ParseError::Empty);
    };

    let keyword = first.to_uppercase();
    let args = &tokens[1..];
    match keyword.as_str() {
        "SET" => match args {
            [key, value] => Ok(Command::Set {
                key: key.clone(),
                value: value.clone(),
            }),
            _ => Err(invalid_arity("SET", "SET <key> <value>")),
        },
        "GET" => match args {
            [key] => Ok(Command::Get { key: key.clone() }),
            _ => Err(invalid_arity("GET", "GET <key>")),
        },
        "DELETE" | "DEL" => match args {
            [key] => Ok(Command::Delete { key: key.clone() }),
            _ => Err(invalid_arity(keyword, "DELETE <key> (or DEL <key>)")),
        },
        "BATCH" => {
            const EXPECTED: &str = "BATCH SET <key> <value> [DELETE <key> ...]";
            let mut operations = Vec::new();
            let mut rest = args;
            while !rest.is_empty() {
                let op = rest[0].to_uppercase();
                match (op.as_str(), rest) {
                    ("SET", [_, key, value, tail @ ..]) => {
                        operations.push(BatchOperation::Put {
                            key: key.as_bytes().to_vec(),
                            value: value.as_bytes().to_vec(),
                        });
                        rest = tail;
                    }
                    ("DELETE", [_, key, tail @ ..]) => {
                        operations.push(BatchOperation::Delete {
                            key: key.as_bytes().to_vec(),
                        });
                        rest = tail;
                    }
                    _ => return Err(invalid_arity("BATCH", EXPECTED)),
                }
            }
            if operations.is_empty() {
                return Err(invalid_arity("BATCH", EXPECTED));
            }
            Ok(Command::Batch { operations })
        }
        "DOC" => match args {
            [sub, id, text] if sub.eq_ignore_ascii_case("PUT") => Ok(Command::DocumentPut {
                id: id.clone(),
                text: text.clone(),
            }),
            [sub, id] if sub.eq_ignore_ascii_case("GET") => {
                Ok(Command::DocumentGet { id: id.clone() })
            }
            [sub, id] if sub.eq_ignore_ascii_case("DELETE") => {
                Ok(Command::DocumentDelete { id: id.clone() })
            }
            [sub, ..] if sub.eq_ignore_ascii_case("PUT") => {
                Err(invalid_arity("DOC PUT", "DOC PUT <id> <text>"))
            }
            [sub, ..] if sub.eq_ignore_ascii_case("GET") => {
                Err(invalid_arity("DOC GET", "DOC GET <id>"))
            }
            [sub, ..] if sub.eq_ignore_ascii_case("DELETE") => {
                Err(invalid_arity("DOC DELETE", "DOC DELETE <id>"))
            }
            _ => Err(invalid_arity(
                "DOC",
                "DOC PUT <id> <text>, DOC GET <id>, or DOC DELETE <id>",
            )),
        },
        "FTS" => match args {
            [sub, mode, query] if sub.eq_ignore_ascii_case("RANK") => {
                fts_query(mode, query.clone())
                    .map(|query| Command::RankedSearch { query })
                    .ok_or_else(|| {
                        invalid_arity("FTS RANK", "FTS RANK AND <query> or FTS RANK OR <query>")
                    })
            }
            [sub, ..] if sub.eq_ignore_ascii_case("RANK") => Err(invalid_arity(
                "FTS RANK",
                "FTS RANK AND <query> or FTS RANK OR <query>",
            )),
            [mode, rest @ ..] if !rest.is_empty() => fts_query(mode, rest.join(" "))
                .map(|query| Command::Search { query })
                .ok_or_else(|| invalid_arity("FTS", "FTS AND <query> or FTS OR <query>")),
            _ => Err(invalid_arity("FTS", "FTS AND <query> or FTS OR <query>")),
        },
        "EXIT" | "QUIT" => Ok(Command::Exit),
        _ => Err(ParseError::UnknownCommand(first.clone())),
    }
}

pub fn execute_command<E: KVEngine>(engine: &mut E, command: Command) -> Result<Response, DBError> {
    match command {
        Command::Set { key, value } => {
            engine.put(key.into_bytes(), value.into_bytes())?;
            Ok(Response::Ok)
        }
        Command::Get { key } => Ok(get_response(engine.get(key.as_bytes())?)),
        Command::Delete { key } => {
            engine.delete(key.into_bytes())?;
            Ok(Response::Ok)
        }
        Command::Batch { operations } => {
            engine.write_batch(operations)?;
            Ok(Response::Ok)
        }
        Command::DocumentPut { .. }
        | Command::DocumentGet { .. }
        | Command::DocumentDelete { .. }
        | Command::Search { .. }
        | Command::RankedSearch { .. } => Err(unsupported_fts()),
        Command::Exit => Ok(Response::Bye),
    }
}

pub async fn execute_command_async<E: FtsCommandEngine>(
    engine: &mut E,
    command: Command,
) -> Result<Response, DBError> {
    match command {
        Command::Set { key, value } => {
            engine.put(key.into_bytes(), value.into_bytes()).await?;
            Ok(Response::Ok)
        }
        Command::Get { key } => Ok(get_response(engine.get(key.as_bytes()).await?)),
        Command::Delete { key } => {
            engine.delete(key.into_bytes()).await?;
            Ok(Response::Ok)
        }
        Command::Batch { operations } => {
            engine.write_batch(operations).await?;
            Ok(Response::Ok)
        }
        Command::DocumentPut { id, text } => {
            engine
                .put_document(DocumentId::new(id)?, text.into_bytes())
                .await?;
            Ok(Response::Ok)
        }
        Command::DocumentGet { id } => Ok(Response::Document(
            engine.get_document(&DocumentId::new(id)?).await?,
        )),
        Command::DocumentDelete { id } => {
            engine.delete_document(&DocumentId::new(id)?).await?;
            Ok(Response::Ok)
        }
        Command::Search { query } => Ok(Response::SearchResults(engine.search(query, 100).await?)),
        Command::RankedSearch { query } => Ok(Response::RankedSearchResults(
            engine
                .search_ranked(query, 100, Bm25Config::default())
                .await?,
        )),
        Command::Exit => Ok(Response::Bye),
    }
}

fn tokenize(input: &str) -> Result<Vec<String>, ParseError> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote_char: Option<char> = None;
    let mut escape = false;

    for ch in input.trim().chars() {
        if let Some(active_quote) = quote_char {
            if escape {
                current.push(ch);
                escape = false;
                continue;
            }
            match ch {
                '\\' => escape = true,
                c if c == active_quote => {
                    quote_char = None;
                    tokens.push(std::mem::take(&mut current));
                }
                _ => current.push(ch),
            }
            continue;
        }

        match ch {
            '"' | '\'' => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
                quote_char = Some(ch);
            }
            c if c.is_whitespace() => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
            }
            _ => current.push(ch),
        }
    }

    if quote_char.is_some() || escape {
        return Err(ParseError::UnterminatedQuotedValue);
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::DBError;
    use std::{borrow::Cow, cell::RefCell, collections::HashMap, ops::RangeBounds};

    #[derive(Default)]
    struct MockKV {
        data: HashMap<Vec<u8>, Vec<u8>>,
        puts: usize,
        deletes: usize,
        batches: Vec<Vec<BatchOperation>>,
        ranked_searches: RefCell<Vec<(FtsQuery, usize, Bm25Config)>>,
        fail_batch: bool,
    }

    impl KVEngine for MockKV {
        fn get(&self, key: &[u8]) -> Result<Option<Cow<'_, Vec<u8>>>, DBError> {
            Ok(self.data.get(key).map(Cow::Borrowed))
        }

        fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), DBError> {
            self.puts += 1;
            self.data.insert(key, value);
            Ok(())
        }

        fn delete(&mut self, key: Vec<u8>) -> Result<(), DBError> {
            self.deletes += 1;
            self.data.remove(&key);
            Ok(())
        }

        fn write_batch(&mut self, operations: Vec<BatchOperation>) -> Result<(), DBError> {
            if self.fail_batch {
                return Err(DBError::StorageError("batch failed".into()));
            }
            self.batches.push(operations);
            Ok(())
        }
    }

    impl AsyncKVEngine for MockKV {
        async fn get(&self, key: &[u8]) -> Result<Option<Cow<'_, Vec<u8>>>, DBError> {
            KVEngine::get(self, key)
        }

        async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), DBError> {
            KVEngine::put(self, key, value)
        }

        async fn delete(&mut self, key: Vec<u8>) -> Result<(), DBError> {
            KVEngine::delete(self, key)
        }

        async fn write_batch(&mut self, operations: Vec<BatchOperation>) -> Result<(), DBError> {
            KVEngine::write_batch(self, operations)
        }

        async fn scan(
            &self,
            _range: impl RangeBounds<Vec<u8>> + Send,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
            Ok(Vec::new())
        }
    }

    impl FtsCommandEngine for MockKV {
        async fn search_ranked(
            &self,
            query: FtsQuery,
            limit: usize,
            config: Bm25Config,
        ) -> Result<Vec<RankedSearchHit>, DBError> {
            self.ranked_searches
                .borrow_mut()
                .push((query, limit, config));
            Ok(Vec::new())
        }
    }

    struct DefaultBatchKV;

    impl KVEngine for DefaultBatchKV {
        fn get(&self, _key: &[u8]) -> Result<Option<Cow<'_, Vec<u8>>>, DBError> {
            Ok(None)
        }

        fn put(&mut self, _key: Vec<u8>, _value: Vec<u8>) -> Result<(), DBError> {
            Ok(())
        }

        fn delete(&mut self, _key: Vec<u8>) -> Result<(), DBError> {
            Ok(())
        }
    }

    impl AsyncKVEngine for DefaultBatchKV {
        async fn get(&self, key: &[u8]) -> Result<Option<Cow<'_, Vec<u8>>>, DBError> {
            KVEngine::get(self, key)
        }

        async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), DBError> {
            KVEngine::put(self, key, value)
        }

        async fn delete(&mut self, key: Vec<u8>) -> Result<(), DBError> {
            KVEngine::delete(self, key)
        }

        async fn scan(
            &self,
            _range: impl RangeBounds<Vec<u8>> + Send,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DBError> {
            Ok(Vec::new())
        }
    }

    impl FtsCommandEngine for DefaultBatchKV {}

    fn sample_batch_operations() -> Vec<BatchOperation> {
        vec![
            BatchOperation::Put {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            },
            BatchOperation::Delete { key: b"b".to_vec() },
            BatchOperation::Put {
                key: b"a".to_vec(),
                value: b"2".to_vec(),
            },
        ]
    }

    fn set_cmd(key: &str, value: &str) -> Command {
        Command::Set {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    fn get_cmd(key: &str) -> Command {
        Command::Get {
            key: key.to_string(),
        }
    }

    fn delete_cmd(key: &str) -> Command {
        Command::Delete {
            key: key.to_string(),
        }
    }

    fn assert_unsupported_batch(result: Result<Response, DBError>) {
        assert!(matches!(
            result,
            Err(DBError::StorageError(message)) if message == "atomic batches are unsupported by this engine"
        ));
    }

    fn assert_batch_dispatch_state(kv: &MockKV, expected: Vec<BatchOperation>) {
        assert_eq!(kv.batches, vec![expected]);
        assert_eq!((kv.puts, kv.deletes), (0, 0));
    }

    #[test]
    fn parse_kv_and_batch_commands() {
        let cases = [
            ("SET key value", set_cmd("key", "value")),
            (
                "SET key \"value with spaces\"",
                set_cmd("key", "value with spaces"),
            ),
            (
                "SET key 'value with spaces'",
                set_cmd("key", "value with spaces"),
            ),
            ("SET key \"\"", set_cmd("key", "")),
            (
                "SET key \"value \\\"quoted\\\"\"",
                set_cmd("key", "value \"quoted\""),
            ),
            ("GET key", get_cmd("key")),
            ("DELETE key", delete_cmd("key")),
            ("del key", delete_cmd("key")),
            ("set key value", set_cmd("key", "value")),
            ("get key", get_cmd("key")),
            ("delete key", delete_cmd("key")),
            (
                "BATCH SET \"key one\" \"value one\" DELETE old SET x y",
                Command::Batch {
                    operations: vec![
                        BatchOperation::Put {
                            key: b"key one".to_vec(),
                            value: b"value one".to_vec(),
                        },
                        BatchOperation::Delete {
                            key: b"old".to_vec(),
                        },
                        BatchOperation::Put {
                            key: b"x".to_vec(),
                            value: b"y".to_vec(),
                        },
                    ],
                },
            ),
            (
                "BATCH DELETE old",
                Command::Batch {
                    operations: vec![BatchOperation::Delete {
                        key: b"old".to_vec(),
                    }],
                },
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(parse_command(input), Ok(expected), "input: {input}");
        }
    }

    #[test]
    fn parse_doc_and_fts_commands() {
        let cases = [
            (
                "DOC PUT doc-1 \"a text document\"",
                Command::DocumentPut {
                    id: "doc-1".into(),
                    text: "a text document".into(),
                },
            ),
            (
                "DOC GET doc-1",
                Command::DocumentGet { id: "doc-1".into() },
            ),
            (
                "DOC DELETE doc-1",
                Command::DocumentDelete { id: "doc-1".into() },
            ),
            (
                "FTS AND \"a text\"",
                Command::Search {
                    query: FtsQuery::And(vec!["a text".into()]),
                },
            ),
            (
                "FTS OR word another",
                Command::Search {
                    query: FtsQuery::Or(vec!["word another".into()]),
                },
            ),
            (
                "FTS RANK AND \"café 東京\"",
                Command::RankedSearch {
                    query: FtsQuery::And(vec!["café 東京".into()]),
                },
            ),
            (
                "FTS RANK OR \"café 東京\"",
                Command::RankedSearch {
                    query: FtsQuery::Or(vec!["café 東京".into()]),
                },
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(parse_command(input), Ok(expected), "input: {input}");
        }
    }

    #[test]
    fn parse_errors_and_malformed_inputs() {
        assert_eq!(
            parse_command("SET key \"unterminated"),
            Err(ParseError::UnterminatedQuotedValue)
        );
        assert_eq!(
            parse_command("SET only_key"),
            Err(invalid_arity("SET", "SET <key> <value>"))
        );
        let kv = MockKV::default();
        assert!(matches!(
            parse_command("BATCH SET valid value DELETE"),
            Err(ParseError::InvalidArity { command, .. }) if command == "BATCH"
        ));
        assert!(kv.batches.is_empty());
        assert!(kv.data.is_empty());
        assert_eq!((kv.puts, kv.deletes), (0, 0));

        for malformed in [
            "DOC PUT only-id",
            "FTS XOR term",
            "FTS RANK",
            "FTS RANK XOR x",
            "FTS RANK AND",
        ] {
            assert!(
                matches!(parse_command(malformed), Err(ParseError::InvalidArity { .. })),
                "input: {malformed}"
            );
        }
    }

    #[tokio::test]
    async fn unsupported_fts_command_does_not_mutate_raw_engine() {
        let mut kv = MockKV::default();
        let result = execute_command_async(
            &mut kv,
            Command::DocumentPut {
                id: "doc".into(),
                text: "text".into(),
            },
        )
        .await;
        assert!(
            matches!(result, Err(DBError::StorageError(message)) if message.contains("unsupported"))
        );
        assert!(kv.data.is_empty());
        assert_eq!((kv.puts, kv.deletes), (0, 0));
        assert!(kv.batches.is_empty());
    }

    #[tokio::test]
    async fn ranked_command_uses_default_config_and_cli_limit_once() {
        let mut kv = MockKV::default();
        let query = FtsQuery::Or(vec!["rust text".into()]);
        let response = execute_command_async(
            &mut kv,
            Command::RankedSearch {
                query: query.clone(),
            },
        )
        .await
        .unwrap();
        assert_eq!(response, Response::RankedSearchResults(Vec::new()));
        assert_eq!(
            kv.ranked_searches.borrow().as_slice(),
            &[(query, 100, Bm25Config::default())]
        );
    }

    #[test]
    fn execute_set_get_delete_flow() {
        let mut kv = MockKV::default();
        assert!(matches!(
            execute_command(&mut kv, set_cmd("k", "v with spaces")),
            Ok(Response::Ok)
        ));
        assert!(matches!(
            execute_command(&mut kv, get_cmd("k")),
            Ok(Response::Value(ref v)) if v == "v with spaces"
        ));
        assert!(matches!(
            execute_command(&mut kv, delete_cmd("k")),
            Ok(Response::Ok)
        ));
        assert!(matches!(
            execute_command(&mut kv, get_cmd("k")),
            Ok(Response::Nil)
        ));
    }

    #[tokio::test]
    async fn execute_set_get_delete_flow_async() {
        let mut kv = MockKV::default();
        assert!(matches!(
            execute_command_async(&mut kv, set_cmd("k", "v with spaces")).await,
            Ok(Response::Ok)
        ));
        assert!(matches!(
            execute_command_async(&mut kv, get_cmd("k")).await,
            Ok(Response::Value(ref v)) if v == "v with spaces"
        ));
        assert!(matches!(
            execute_command_async(&mut kv, delete_cmd("k")).await,
            Ok(Response::Ok)
        ));
        assert!(matches!(
            execute_command_async(&mut kv, get_cmd("k")).await,
            Ok(Response::Nil)
        ));
    }

    #[test]
    fn execute_batch_dispatches_once_in_order_and_propagates_error() {
        let operations = sample_batch_operations();
        let mut kv = MockKV::default();
        assert!(matches!(
            execute_command(
                &mut kv,
                Command::Batch {
                    operations: operations.clone()
                }
            ),
            Ok(Response::Ok)
        ));
        assert_batch_dispatch_state(&kv, operations);

        kv.fail_batch = true;
        assert!(matches!(
            execute_command(&mut kv, Command::Batch { operations: vec![] }),
            Err(DBError::StorageError(message)) if message == "batch failed"
        ));
    }

    #[test]
    fn batch_default_is_explicitly_unsupported() {
        let mut engine = DefaultBatchKV;
        assert_unsupported_batch(execute_command(
            &mut engine,
            Command::Batch {
                operations: vec![BatchOperation::Delete { key: b"key".to_vec() }],
            },
        ));
    }

    #[tokio::test]
    async fn async_batch_default_is_explicitly_unsupported() {
        let mut engine = DefaultBatchKV;
        assert_unsupported_batch(
            execute_command_async(
                &mut engine,
                Command::Batch {
                    operations: vec![BatchOperation::Delete { key: b"key".to_vec() }],
                },
            )
            .await,
        );
    }

    #[tokio::test]
    async fn execute_batch_dispatches_once_in_order_and_propagates_error_async() {
        let operations = sample_batch_operations();
        let mut kv = MockKV::default();
        assert!(matches!(
            execute_command_async(
                &mut kv,
                Command::Batch {
                    operations: operations.clone()
                }
            )
            .await,
            Ok(Response::Ok)
        ));
        assert_batch_dispatch_state(&kv, operations);

        kv.fail_batch = true;
        assert!(matches!(
            execute_command_async(&mut kv, Command::Batch { operations: vec![] }).await,
            Err(DBError::StorageError(message)) if message == "batch failed"
        ));
    }
}
