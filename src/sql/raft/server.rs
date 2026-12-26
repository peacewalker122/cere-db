use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use openraft::Raft;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::DBError;
use crate::sql::raft::types::{ForwardRequest, ForwardResponse, SqlRaftTypeConfig};

const MAX_HTTP_BODY_BYTES: usize = 64 * 1024 * 1024;

pub(crate) type ForwardHandler = Arc<
    dyn Fn(ForwardRequest) -> Pin<Box<dyn Future<Output = ForwardResponse> + Send>> + Send + Sync,
>;

#[derive(Clone)]
struct ServerState {
    raft: Raft<SqlRaftTypeConfig>,
    forward_handler: ForwardHandler,
}

pub(crate) async fn start_sql_raft_http_server(
    raft: Raft<SqlRaftTypeConfig>,
    forward_handler: ForwardHandler,
    bind_addr: SocketAddr,
) -> Result<(SocketAddr, CancellationToken, JoinHandle<()>), DBError> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let state = ServerState {
        raft,
        forward_handler,
    };

    let app = Router::new()
        .route("/raft/append_entries", post(handle_append_entries))
        .route("/raft/vote", post(handle_vote))
        .route("/raft/install_snapshot", post(handle_install_snapshot))
        .route("/raft/metrics", get(handle_metrics))
        .route("/raft/sql/forward", post(handle_forward))
        .layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES))
        .with_state(state);

    let cancel = CancellationToken::new();
    let shutdown_token = cancel.clone();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_token.cancelled_owned())
            .await;
    });

    Ok((local_addr, cancel, handle))
}

async fn handle_append_entries(
    State(state): State<ServerState>,
    Json(req): Json<AppendEntriesRequest<SqlRaftTypeConfig>>,
) -> impl IntoResponse {
    match state.raft.append_entries(req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

async fn handle_vote(
    State(state): State<ServerState>,
    Json(req): Json<VoteRequest<u64>>,
) -> impl IntoResponse {
    match state.raft.vote(req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

async fn handle_install_snapshot(
    State(state): State<ServerState>,
    Json(req): Json<InstallSnapshotRequest<SqlRaftTypeConfig>>,
) -> impl IntoResponse {
    match state.raft.install_snapshot(req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

async fn handle_metrics(State(state): State<ServerState>) -> impl IntoResponse {
    let metrics = state.raft.metrics().borrow().clone();
    (StatusCode::OK, Json(metrics))
}

async fn handle_forward(
    State(state): State<ServerState>,
    Json(req): Json<ForwardRequest>,
) -> impl IntoResponse {
    let resp = (state.forward_handler)(req).await;
    (StatusCode::OK, Json(resp))
}
