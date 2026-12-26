use std::sync::Arc;

use tokio::sync::Mutex;

use crate::command::{ParseError, Response, execute_command_async, parse_command};
use crate::fts::FtsIndex;
use crate::repl::{format_command_response, format_sql_result};
use crate::server::spawner::BoxFuture;
use crate::server::transport::ClientId;
use crate::sql::SqlDatabase;
use crate::storage::experimental::ExperimentalEngine;
use crate::storage::kv2::{KV2, RaftKV2};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientContext {
    pub client_id: ClientId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntrypointReply {
    Continue(String),
    Err(String),
    Close(String),
}

pub trait ClientEntrypoint: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn handle(&self, ctx: ClientContext, request: String) -> BoxFuture<EntrypointReply>;
}

pub struct SqlEntrypoint {
    db: Arc<SqlDatabase>,
}

impl SqlEntrypoint {
    pub fn new(db: Arc<SqlDatabase>) -> Self {
        Self { db }
    }
}

impl ClientEntrypoint for SqlEntrypoint {
    fn name(&self) -> &'static str {
        "sql"
    }

    fn handle(&self, _ctx: ClientContext, request: String) -> BoxFuture<EntrypointReply> {
        let db = Arc::clone(&self.db);
        Box::pin(async move {
            let trimmed = request.trim().trim_end_matches(';').trim();
            if trimmed.is_empty() {
                return EntrypointReply::Continue(String::new());
            }
            if trimmed.eq_ignore_ascii_case("exit") || trimmed.eq_ignore_ascii_case("quit") {
                return EntrypointReply::Close("bye".to_string());
            }
            match db.execute_async(trimmed).await {
                Ok(result) => EntrypointReply::Continue(format_sql_result(result)),
                Err(err) => EntrypointReply::Err(err.to_string()),
            }
        })
    }
}

pub enum KvBackend {
    Experimental(FtsIndex<ExperimentalEngine>),
    Kv2(FtsIndex<KV2>),
    Raft(RaftKV2),
}

pub struct KvEntrypoint {
    backend: Arc<Mutex<Option<KvBackend>>>,
}

impl KvEntrypoint {
    pub fn new(backend: KvBackend) -> Self {
        Self {
            backend: Arc::new(Mutex::new(Some(backend))),
        }
    }

    pub async fn take_backend(&self) -> Option<KvBackend> {
        let mut guard = self.backend.lock().await;
        guard.take()
    }
}

impl ClientEntrypoint for KvEntrypoint {
    fn name(&self) -> &'static str {
        "kv"
    }

    fn handle(&self, _ctx: ClientContext, request: String) -> BoxFuture<EntrypointReply> {
        let backend = Arc::clone(&self.backend);
        Box::pin(async move {
            let command = match parse_command(&request) {
                Ok(cmd) => cmd,
                Err(ParseError::Empty) => return EntrypointReply::Continue(String::new()),
                Err(ParseError::UnknownCommand(cmd)) => {
                    return EntrypointReply::Err(format!("unknown command: {cmd}"));
                }
                Err(ParseError::InvalidArity { expected, .. }) => {
                    return EntrypointReply::Err(format!("usage: {expected}"));
                }
                Err(ParseError::UnterminatedQuotedValue) => {
                    return EntrypointReply::Err("unterminated quoted value".to_string());
                }
            };
            let mut guard = backend.lock().await;
            let Some(engine) = guard.as_mut() else {
                return EntrypointReply::Err("storage backend is shutting down".to_string());
            };
            let result = match engine {
                KvBackend::Experimental(index) => execute_command_async(index, command).await,
                KvBackend::Kv2(index) => execute_command_async(index, command).await,
                KvBackend::Raft(raft) => execute_command_async(raft, command).await,
            };
            match result {
                Ok(Response::Bye) => EntrypointReply::Close("bye".to_string()),
                Ok(response) => EntrypointReply::Continue(format_command_response(&response)),
                Err(err) => EntrypointReply::Err(err.to_string()),
            }
        })
    }
}
