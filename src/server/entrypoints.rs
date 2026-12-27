use std::collections::HashMap;
use std::fmt::Display;
use std::sync::{Arc, Mutex as StdMutex};

use tokio::sync::Mutex;

use crate::command::{Response, execute_command_async, format_parse_error, parse_command};
use crate::error::DBError;
use crate::fts::FtsIndex;
use crate::repl::{
    SqlTxStep, format_command_response, format_sql_result, format_sql_results, is_exit_command,
    step_sql_tx, trim_sql_line,
};
use crate::server::spawner::BoxFuture;
use crate::server::transport::ClientId;
use crate::sql::{QueryResult, RaftSqlDatabase, SqlDatabase};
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

trait SqlSessionBackend: Send + Sync + 'static {
    fn execute_commit(
        self: Arc<Self>,
        stmts: Vec<String>,
    ) -> BoxFuture<Result<Vec<QueryResult>, DBError>>;
    fn execute_single(self: Arc<Self>, sql: String) -> BoxFuture<Result<QueryResult, DBError>>;
}

impl SqlSessionBackend for SqlDatabase {
    fn execute_commit(
        self: Arc<Self>,
        stmts: Vec<String>,
    ) -> BoxFuture<Result<Vec<QueryResult>, DBError>> {
        Box::pin(async move {
            let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
            self.execute_transaction(&refs)
        })
    }

    fn execute_single(self: Arc<Self>, sql: String) -> BoxFuture<Result<QueryResult, DBError>> {
        Box::pin(async move { self.execute_async(&sql).await })
    }
}

impl SqlSessionBackend for RaftSqlDatabase {
    fn execute_commit(
        self: Arc<Self>,
        stmts: Vec<String>,
    ) -> BoxFuture<Result<Vec<QueryResult>, DBError>> {
        Box::pin(async move {
            let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
            self.execute_transaction_async(&refs).await
        })
    }

    fn execute_single(self: Arc<Self>, sql: String) -> BoxFuture<Result<QueryResult, DBError>> {
        Box::pin(async move { self.execute_async(&sql).await })
    }
}

fn dispatch_sql_request<B: SqlSessionBackend>(
    db: &Arc<B>,
    sessions: &SessionBuffers,
    ctx: ClientContext,
    request: String,
) -> BoxFuture<EntrypointReply> {
    let db = Arc::clone(db);
    let sessions = Arc::clone(sessions);
    Box::pin(async move {
        let trimmed = trim_sql_line(&request);
        match apply_session_step(&sessions, ctx.client_id, trimmed) {
            SessionAction::Reply(reply) => reply,
            SessionAction::ExecuteCommit(stmts) => {
                format_reply(db.execute_commit(stmts).await, format_sql_results)
            }
            SessionAction::ExecuteSingle => format_reply(
                db.execute_single(trimmed.to_string()).await,
                format_sql_result,
            ),
        }
    })
}

fn format_reply<T, E: Display>(
    result: Result<T, E>,
    on_ok: impl FnOnce(T) -> String,
) -> EntrypointReply {
    match result {
        Ok(value) => EntrypointReply::Continue(on_ok(value)),
        Err(err) => EntrypointReply::Err(err.to_string()),
    }
}

fn clear_session(sessions: &SessionBuffers, client_id: ClientId) {
    if let Ok(mut guard) = sessions.lock() {
        guard.remove(&client_id);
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
    if is_exit_command(trimmed) {
        clear_session(sessions, client_id);
        return SessionAction::Reply(EntrypointReply::Close("bye".to_string()));
    }

    let mut guard = match sessions.lock() {
        Ok(guard) => guard,
        Err(_) => {
            return SessionAction::Reply(EntrypointReply::Err("session lock poisoned".to_string()));
        }
    };
    let mut tx_buffer = guard.remove(&client_id);
    let action = match step_sql_tx(&mut tx_buffer, trimmed) {
        SqlTxStep::Ok(message) => SessionAction::Reply(EntrypointReply::Continue(message.to_string())),
        SqlTxStep::Err(message) => SessionAction::Reply(EntrypointReply::Err(message.to_string())),
        SqlTxStep::ExecuteCommit(stmts) => SessionAction::ExecuteCommit(stmts),
        SqlTxStep::ExecuteSingle => SessionAction::ExecuteSingle,
    };
    if let Some(buffer) = tx_buffer {
        guard.insert(client_id, buffer);
    }
    action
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
        dispatch_sql_request(&self.db, &self.sessions, ctx, request)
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
        dispatch_sql_request(&self.db, &self.sessions, ctx, request)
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
                Err(err) => {
                    return match format_parse_error(&err) {
                        None => EntrypointReply::Continue(String::new()),
                        Some(msg) => EntrypointReply::Err(msg),
                    };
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
                other => format_reply(other, |response| format_command_response(&response)),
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

    fn ok(s: &str) -> EntrypointReply {
        EntrypointReply::Continue(s.to_string())
    }

    fn err(s: &str) -> EntrypointReply {
        EntrypointReply::Err(s.to_string())
    }

    async fn assert_steps<E: ClientEntrypoint>(
        ep: &E,
        steps: &[(ClientContext, &str, EntrypointReply)],
    ) {
        for (ctx, req, expected) in steps {
            assert_eq!(ep.handle(*ctx, (*req).to_string()).await, *expected, "req: {req}");
        }
    }

    #[tokio::test]
    async fn sql_entrypoint_session_begin_commit_rollback_and_disconnect() {
        let dir = TempDir::new().unwrap();
        let db = Arc::new(SqlDatabase::open(dir.path(), SqlConfig::column_family_lsm()).unwrap());
        let ep = SqlEntrypoint::new(Arc::clone(&db));
        let c1 = ClientContext { client_id: 1 };
        let c2 = ClientContext { client_id: 2 };

        assert_steps(
            &ep,
            &[(c1, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", ok("OK"))],
        )
        .await;
        assert!(matches!(ep.handle(c1, "COMMIT".to_string()).await, EntrypointReply::Err(_)));
        assert!(matches!(ep.handle(c1, "ROLLBACK".to_string()).await, EntrypointReply::Err(_)));
        assert_steps(&ep, &[(c1, "BEGIN", ok("OK (BEGIN)"))]).await;
        assert!(matches!(ep.handle(c1, "BEGIN".to_string()).await, EntrypointReply::Err(_)));
        assert_steps(
            &ep,
            &[
                (c1, "INSERT INTO t VALUES (1, 10)", ok("QUEUED")),
                (c1, "INSERT INTO t VALUES (2, 20)", ok("QUEUED")),
                (c2, "SELECT id, v FROM t", ok("id\tv")),
                (c1, "COMMIT", ok("OK (1 rows)\n---\nOK (1 rows)")),
                (c2, "SELECT id, v FROM t ORDER BY id ASC", ok("id\tv\n1\t10\n2\t20")),
                (c1, "BEGIN", ok("OK (BEGIN)")),
                (c1, "INSERT INTO t VALUES (3, 30)", ok("QUEUED")),
                (c1, "ROLLBACK", ok("OK (ROLLBACK)")),
                (c1, "BEGIN", ok("OK (BEGIN)")),
                (c1, "INSERT INTO t VALUES (4, 40)", ok("QUEUED")),
            ],
        )
        .await;
        ep.on_disconnect(c1);
        assert_steps(
            &ep,
            &[
                (c1, "COMMIT", err("no transaction in progress")),
                (c2, "SELECT id, v FROM t ORDER BY id ASC", ok("id\tv\n1\t10\n2\t20")),
                (c1, "BEGIN", ok("OK (BEGIN)")),
                (c1, "COMMIT", ok("OK (COMMIT)")),
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn raft_sql_entrypoint_session_begin_commit_rollback_and_disconnect() {
        let dir = TempDir::new().unwrap();
        let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = RaftSqlConfig::enabled(1, bind, Vec::new());
        let db = Arc::new(RaftSqlDatabase::open(dir.path(), cfg).await.unwrap());
        let members = BTreeMap::from([(1, db.http_addr().to_string())]);
        db.initialize_cluster(members).await.unwrap();
        db.wait_for_leader(Duration::from_secs(5)).await.unwrap();

        let ep = RaftSqlEntrypoint::new(Arc::clone(&db));
        assert_eq!(ep.name(), "raft-sql");
        let c1 = ClientContext { client_id: 10 };
        let c2 = ClientContext { client_id: 20 };

        assert_steps(
            &ep,
            &[
                (c1, "CREATE TABLE rt (id INT PRIMARY KEY, v INT)", ok("OK")),
                (c1, "BEGIN", ok("OK (BEGIN)")),
                (c1, "INSERT INTO rt VALUES (1, 100)", ok("QUEUED")),
                (c1, "INSERT INTO rt VALUES (2, 200)", ok("QUEUED")),
                (c1, "COMMIT", ok("OK (1 rows)\n---\nOK (1 rows)")),
                (c2, "SELECT id, v FROM rt ORDER BY id ASC", ok("id\tv\n1\t100\n2\t200")),
                (c1, "BEGIN", ok("OK (BEGIN)")),
                (c1, "INSERT INTO rt VALUES (3, 300)", ok("QUEUED")),
            ],
        )
        .await;
        ep.on_disconnect(c1);
        assert_steps(
            &ep,
            &[
                (c1, "COMMIT", err("no transaction in progress")),
                (c2, "SELECT id, v FROM rt ORDER BY id ASC", ok("id\tv\n1\t100\n2\t200")),
            ],
        )
        .await;

        db.shutdown().await.unwrap();
    }
}
