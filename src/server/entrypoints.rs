use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use tokio::sync::Mutex;

use crate::command::{ParseError, Response, execute_command_async, parse_command};
use crate::fts::FtsIndex;
use crate::repl::{format_command_response, format_sql_result, format_sql_results};
use crate::server::spawner::BoxFuture;
use crate::server::transport::ClientId;
use crate::sql::{RaftSqlDatabase, SqlDatabase, parser::{SqlStatement, parse_sql_batch}};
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

    fn on_disconnect(&self, _ctx: ClientContext) {}
}

type SessionBuffers = Arc<StdMutex<HashMap<ClientId, Vec<String>>>>;

enum SessionAction {
    Reply(EntrypointReply),
    ExecuteSingle,
    ExecuteCommit(Vec<String>),
}

fn clear_session(sessions: &SessionBuffers, client_id: ClientId) {
    if let Ok(mut guard) = sessions.lock() {
        guard.remove(&client_id);
    }
}

fn classify_tx_control(trimmed: &str) -> Option<SqlStatement> {
    match parse_sql_batch(trimmed) {
        Ok(stmts) if stmts.len() == 1 => match stmts[0] {
            SqlStatement::Begin => Some(SqlStatement::Begin),
            SqlStatement::Commit => Some(SqlStatement::Commit),
            SqlStatement::Rollback => Some(SqlStatement::Rollback),
            _ => None,
        },
        _ => None,
    }
}

fn apply_session_step(
    sessions: &SessionBuffers,
    client_id: ClientId,
    trimmed: &str,
) -> SessionAction {
    if trimmed.is_empty() {
        return SessionAction::Reply(EntrypointReply::Continue(String::new()));
    }
    if trimmed.eq_ignore_ascii_case("exit") || trimmed.eq_ignore_ascii_case("quit") {
        clear_session(sessions, client_id);
        return SessionAction::Reply(EntrypointReply::Close("bye".to_string()));
    }

    let mut guard = match sessions.lock() {
        Ok(guard) => guard,
        Err(_) => {
            return SessionAction::Reply(EntrypointReply::Err("session lock poisoned".to_string()));
        }
    };

    match classify_tx_control(trimmed) {
        Some(SqlStatement::Begin) => {
            if guard.contains_key(&client_id) {
                SessionAction::Reply(EntrypointReply::Err(
                    "transaction already in progress".to_string(),
                ))
            } else {
                guard.insert(client_id, Vec::new());
                SessionAction::Reply(EntrypointReply::Continue("OK (BEGIN)".to_string()))
            }
        }
        Some(SqlStatement::Rollback) => {
            if guard.remove(&client_id).is_some() {
                SessionAction::Reply(EntrypointReply::Continue("OK (ROLLBACK)".to_string()))
            } else {
                SessionAction::Reply(EntrypointReply::Err("no transaction in progress".to_string()))
            }
        }
        Some(SqlStatement::Commit) => match guard.remove(&client_id) {
            None => {
                SessionAction::Reply(EntrypointReply::Err("no transaction in progress".to_string()))
            }
            Some(stmts) if stmts.is_empty() => {
                SessionAction::Reply(EntrypointReply::Continue("OK (COMMIT)".to_string()))
            }
            Some(stmts) => SessionAction::ExecuteCommit(stmts),
        },
        _ => {
            if let Some(buffer) = guard.get_mut(&client_id) {
                buffer.push(trimmed.to_string());
                SessionAction::Reply(EntrypointReply::Continue("QUEUED".to_string()))
            } else {
                SessionAction::ExecuteSingle
            }
        }
    }
}

pub struct SqlEntrypoint {
    db: Arc<SqlDatabase>,
    sessions: SessionBuffers,
}

impl SqlEntrypoint {
    pub fn new(db: Arc<SqlDatabase>) -> Self {
        Self {
            db,
            sessions: Arc::new(StdMutex::new(HashMap::new())),
        }
    }
}

impl ClientEntrypoint for SqlEntrypoint {
    fn name(&self) -> &'static str {
        "sql"
    }

    fn handle(&self, ctx: ClientContext, request: String) -> BoxFuture<EntrypointReply> {
        let db = Arc::clone(&self.db);
        let sessions = Arc::clone(&self.sessions);
        Box::pin(async move {
            let trimmed = request.trim().trim_end_matches(';').trim();
            match apply_session_step(&sessions, ctx.client_id, trimmed) {
                SessionAction::Reply(reply) => reply,
                SessionAction::ExecuteCommit(stmts) => {
                    let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
                    match db.execute_transaction(&refs) {
                        Ok(results) => EntrypointReply::Continue(format_sql_results(results)),
                        Err(err) => EntrypointReply::Err(err.to_string()),
                    }
                }
                SessionAction::ExecuteSingle => match db.execute_async(trimmed).await {
                    Ok(result) => EntrypointReply::Continue(format_sql_result(result)),
                    Err(err) => EntrypointReply::Err(err.to_string()),
                },
            }
        })
    }

    fn on_disconnect(&self, ctx: ClientContext) {
        clear_session(&self.sessions, ctx.client_id);
    }
}

pub struct RaftSqlEntrypoint {
    db: Arc<RaftSqlDatabase>,
    sessions: SessionBuffers,
}

impl RaftSqlEntrypoint {
    pub fn new(db: Arc<RaftSqlDatabase>) -> Self {
        Self {
            db,
            sessions: Arc::new(StdMutex::new(HashMap::new())),
        }
    }
}

impl ClientEntrypoint for RaftSqlEntrypoint {
    fn name(&self) -> &'static str {
        "raft-sql"
    }

    fn handle(&self, ctx: ClientContext, request: String) -> BoxFuture<EntrypointReply> {
        let db = Arc::clone(&self.db);
        let sessions = Arc::clone(&self.sessions);
        Box::pin(async move {
            let trimmed = request.trim().trim_end_matches(';').trim();
            match apply_session_step(&sessions, ctx.client_id, trimmed) {
                SessionAction::Reply(reply) => reply,
                SessionAction::ExecuteCommit(stmts) => {
                    let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
                    match db.execute_transaction_async(&refs).await {
                        Ok(results) => EntrypointReply::Continue(format_sql_results(results)),
                        Err(err) => EntrypointReply::Err(err.to_string()),
                    }
                }
                SessionAction::ExecuteSingle => match db.execute_async(trimmed).await {
                    Ok(result) => EntrypointReply::Continue(format_sql_result(result)),
                    Err(err) => EntrypointReply::Err(err.to_string()),
                },
            }
        })
    }

    fn on_disconnect(&self, ctx: ClientContext) {
        clear_session(&self.sessions, ctx.client_id);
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::time::Duration;

    use crate::sql::{RaftSqlConfig, SqlConfig};
    use tempfile::TempDir;

    #[tokio::test]
    async fn sql_entrypoint_session_begin_commit_rollback_and_disconnect() {
        let dir = TempDir::new().unwrap();
        let db = Arc::new(SqlDatabase::open(dir.path(), SqlConfig::column_family_lsm()).unwrap());
        let ep = SqlEntrypoint::new(Arc::clone(&db));
        let c1 = ClientContext { client_id: 1 };
        let c2 = ClientContext { client_id: 2 };

        assert_eq!(
            ep.handle(c1, "CREATE TABLE t (id INT PRIMARY KEY, v INT)".to_string())
                .await,
            EntrypointReply::Continue("OK".to_string())
        );

        assert!(matches!(
            ep.handle(c1, "COMMIT".to_string()).await,
            EntrypointReply::Err(_)
        ));
        assert!(matches!(
            ep.handle(c1, "ROLLBACK".to_string()).await,
            EntrypointReply::Err(_)
        ));

        assert_eq!(
            ep.handle(c1, "BEGIN".to_string()).await,
            EntrypointReply::Continue("OK (BEGIN)".to_string())
        );
        assert!(matches!(
            ep.handle(c1, "BEGIN".to_string()).await,
            EntrypointReply::Err(_)
        ));
        assert_eq!(
            ep.handle(c1, "INSERT INTO t VALUES (1, 10)".to_string())
                .await,
            EntrypointReply::Continue("QUEUED".to_string())
        );
        assert_eq!(
            ep.handle(c1, "INSERT INTO t VALUES (2, 20)".to_string())
                .await,
            EntrypointReply::Continue("QUEUED".to_string())
        );

        assert_eq!(
            ep.handle(c2, "SELECT id, v FROM t".to_string()).await,
            EntrypointReply::Continue("id\tv".to_string())
        );

        assert_eq!(
            ep.handle(c1, "COMMIT".to_string()).await,
            EntrypointReply::Continue("OK (1 rows)\n---\nOK (1 rows)".to_string())
        );

        assert_eq!(
            ep.handle(c2, "SELECT id, v FROM t ORDER BY id ASC".to_string())
                .await,
            EntrypointReply::Continue("id\tv\n1\t10\n2\t20".to_string())
        );

        assert_eq!(
            ep.handle(c1, "BEGIN".to_string()).await,
            EntrypointReply::Continue("OK (BEGIN)".to_string())
        );
        assert_eq!(
            ep.handle(c1, "INSERT INTO t VALUES (3, 30)".to_string())
                .await,
            EntrypointReply::Continue("QUEUED".to_string())
        );
        assert_eq!(
            ep.handle(c1, "ROLLBACK".to_string()).await,
            EntrypointReply::Continue("OK (ROLLBACK)".to_string())
        );

        assert_eq!(
            ep.handle(c1, "BEGIN".to_string()).await,
            EntrypointReply::Continue("OK (BEGIN)".to_string())
        );
        assert_eq!(
            ep.handle(c1, "INSERT INTO t VALUES (4, 40)".to_string())
                .await,
            EntrypointReply::Continue("QUEUED".to_string())
        );
        ep.on_disconnect(c1);

        assert_eq!(
            ep.handle(c1, "COMMIT".to_string()).await,
            EntrypointReply::Err("no transaction in progress".to_string())
        );
        assert_eq!(
            ep.handle(c2, "SELECT id, v FROM t ORDER BY id ASC".to_string())
                .await,
            EntrypointReply::Continue("id\tv\n1\t10\n2\t20".to_string())
        );

        assert_eq!(
            ep.handle(c1, "BEGIN".to_string()).await,
            EntrypointReply::Continue("OK (BEGIN)".to_string())
        );
        assert_eq!(
            ep.handle(c1, "COMMIT".to_string()).await,
            EntrypointReply::Continue("OK (COMMIT)".to_string())
        );
    }

    #[tokio::test]
    async fn raft_sql_entrypoint_session_begin_commit_rollback_and_disconnect() {
        let dir = TempDir::new().unwrap();
        let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = RaftSqlConfig::enabled(1, bind, Vec::new());
        let db = Arc::new(RaftSqlDatabase::open(dir.path(), cfg).await.unwrap());
        let mut members = BTreeMap::new();
        members.insert(1, db.http_addr().to_string());
        db.initialize_cluster(members).await.unwrap();
        db.wait_for_leader(Duration::from_secs(5)).await.unwrap();

        let ep = RaftSqlEntrypoint::new(Arc::clone(&db));
        assert_eq!(ep.name(), "raft-sql");
        let c1 = ClientContext { client_id: 10 };
        let c2 = ClientContext { client_id: 20 };

        assert_eq!(
            ep.handle(c1, "CREATE TABLE rt (id INT PRIMARY KEY, v INT)".to_string())
                .await,
            EntrypointReply::Continue("OK".to_string())
        );
        assert_eq!(
            ep.handle(c1, "BEGIN".to_string()).await,
            EntrypointReply::Continue("OK (BEGIN)".to_string())
        );
        assert_eq!(
            ep.handle(c1, "INSERT INTO rt VALUES (1, 100)".to_string())
                .await,
            EntrypointReply::Continue("QUEUED".to_string())
        );
        assert_eq!(
            ep.handle(c1, "INSERT INTO rt VALUES (2, 200)".to_string())
                .await,
            EntrypointReply::Continue("QUEUED".to_string())
        );
        assert_eq!(
            ep.handle(c1, "COMMIT".to_string()).await,
            EntrypointReply::Continue("OK (1 rows)\n---\nOK (1 rows)".to_string())
        );

        assert_eq!(
            ep.handle(c2, "SELECT id, v FROM rt ORDER BY id ASC".to_string())
                .await,
            EntrypointReply::Continue("id\tv\n1\t100\n2\t200".to_string())
        );

        assert_eq!(
            ep.handle(c1, "BEGIN".to_string()).await,
            EntrypointReply::Continue("OK (BEGIN)".to_string())
        );
        assert_eq!(
            ep.handle(c1, "INSERT INTO rt VALUES (3, 300)".to_string())
                .await,
            EntrypointReply::Continue("QUEUED".to_string())
        );
        ep.on_disconnect(c1);
        assert_eq!(
            ep.handle(c1, "COMMIT".to_string()).await,
            EntrypointReply::Err("no transaction in progress".to_string())
        );
        assert_eq!(
            ep.handle(c2, "SELECT id, v FROM rt ORDER BY id ASC".to_string())
                .await,
            EntrypointReply::Continue("id\tv\n1\t100\n2\t200".to_string())
        );

        db.shutdown().await.unwrap();
    }
}
