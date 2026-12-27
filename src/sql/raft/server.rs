use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::serve::Listener;
use axum::{Json, Router};
use openraft::Raft;
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::DBError;
use crate::sql::raft::transport::{
    BinaryRpcConfig, DecodedFrame, FLAG_ERR, FLAG_OK, FRAME_MAGIC, FRAME_VERSION, RpcOp,
    encode_frame, read_frame,
};
use crate::sql::raft::types::{ForwardRequest, ForwardResponse, SqlRaftTypeConfig};

const MAX_HTTP_BODY_BYTES: usize = 64 * 1024 * 1024;
const PREFIX_READ_TIMEOUT: Duration = Duration::from_secs(2);
const CHANNEL_CAPACITY: usize = 256;

pub(crate) type ForwardHandler = Arc<
    dyn Fn(ForwardRequest) -> Pin<Box<dyn Future<Output = ForwardResponse> + Send>> + Send + Sync,
>;

#[derive(Clone)]
struct ServerState {
    raft: Raft<SqlRaftTypeConfig>,
    forward_handler: ForwardHandler,
}

struct PrefixedTcpStream {
    prefix: [u8; 4],
    pos: usize,
    inner: TcpStream,
}

impl AsyncRead for PrefixedTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.prefix.len() {
            let remaining = &self.prefix[self.pos..];
            let to_copy = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..to_copy]);
            self.pos += to_copy;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for PrefixedTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct ChannelHttpListener {
    rx: mpsc::Receiver<(PrefixedTcpStream, SocketAddr)>,
    local_addr: SocketAddr,
}

impl Listener for ChannelHttpListener {
    type Io = PrefixedTcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some(conn) => conn,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

pub(crate) async fn start_sql_raft_http_server(
    raft: Raft<SqlRaftTypeConfig>,
    forward_handler: ForwardHandler,
    bind_addr: SocketAddr,
) -> Result<(SocketAddr, CancellationToken, JoinHandle<()>), DBError> {
    start_sql_raft_server(raft, forward_handler, bind_addr, BinaryRpcConfig::default()).await
}

pub(crate) async fn start_sql_raft_server(
    raft: Raft<SqlRaftTypeConfig>,
    forward_handler: ForwardHandler,
    bind_addr: SocketAddr,
    binary_rpc: BinaryRpcConfig,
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
        .with_state(state.clone());

    let (http_tx, http_rx) = mpsc::channel::<(PrefixedTcpStream, SocketAddr)>(CHANNEL_CAPACITY);
    let http_listener = ChannelHttpListener {
        rx: http_rx,
        local_addr,
    };

    let cancel = CancellationToken::new();
    let http_shutdown = cancel.clone();
    let http_handle = tokio::spawn(async move {
        let _ = axum::serve(http_listener, app)
            .with_graceful_shutdown(http_shutdown.cancelled_owned())
            .await;
    });

    let accept_cancel = cancel.clone();
    let handle = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = accept_cancel.cancelled() => break,
                res = listener.accept() => res,
            };
            let Ok((mut stream, peer_addr)) = accepted else {
                continue;
            };
            let _ = stream.set_nodelay(true);
            let conn_state = state.clone();
            let conn_http_tx = http_tx.clone();
            tokio::spawn(async move {
                let mut prefix = [0u8; 4];
                if tokio::time::timeout(PREFIX_READ_TIMEOUT, stream.read_exact(&mut prefix))
                    .await
                    .is_err()
                {
                    return;
                }
                if &prefix == FRAME_MAGIC {
                    if !binary_rpc.enabled {
                        return;
                    }
                    let mut version = [0u8; 1];
                    match tokio::time::timeout(
                        PREFIX_READ_TIMEOUT,
                        stream.read_exact(&mut version),
                    )
                    .await
                    {
                        Ok(Ok(_)) if version[0] == FRAME_VERSION => {
                            handle_binary_connection(stream, conn_state, binary_rpc).await;
                        }
                        _ => {}
                    }
                } else {
                    let prefixed = PrefixedTcpStream {
                        prefix,
                        pos: 0,
                        inner: stream,
                    };
                    let _ = conn_http_tx.send((prefixed, peer_addr)).await;
                }
            });
        }
        drop(listener);
        drop(http_tx);
        let _ = http_handle.await;
    });

    Ok((local_addr, cancel, handle))
}

async fn handle_binary_connection(
    stream: TcpStream,
    state: ServerState,
    binary_rpc: BinaryRpcConfig,
) {
    let (mut read_half, mut write_half) = stream.into_split();
    let (resp_tx, mut resp_rx) = mpsc::channel::<Vec<u8>>(CHANNEL_CAPACITY);
    let writer_handle = tokio::spawn(async move {
        while let Some(frame) = resp_rx.recv().await {
            if write_half.write_all(&frame).await.is_err() {
                break;
            }
            if write_half.flush().await.is_err() {
                break;
            }
        }
    });

    loop {
        let frame = match read_frame(&mut read_half, binary_rpc.max_frame_bytes).await {
            Ok(frame) => frame,
            Err(_) => break,
        };
        let frame_state = state.clone();
        let frame_tx = resp_tx.clone();
        tokio::spawn(async move {
            let encoded = dispatch_binary_frame(&frame_state, frame, binary_rpc.max_frame_bytes).await;
            if let Ok(bytes) = encoded {
                let _ = frame_tx.send(bytes).await;
            }
        });
    }

    drop(resp_tx);
    let _ = writer_handle.await;
}

async fn dispatch_binary_frame(
    state: &ServerState,
    frame: DecodedFrame,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, DBError> {
    let result: Result<Vec<u8>, String> = match frame.op {
        RpcOp::AppendEntries => {
            match bincode::deserialize::<AppendEntriesRequest<SqlRaftTypeConfig>>(&frame.payload) {
                Ok(req) => match state.raft.append_entries(req).await {
                    Ok(resp) => bincode::serialize(&resp).map_err(|e| e.to_string()),
                    Err(err) => Err(err.to_string()),
                },
                Err(err) => Err(err.to_string()),
            }
        }
        RpcOp::Vote => match bincode::deserialize::<VoteRequest<u64>>(&frame.payload) {
            Ok(req) => match state.raft.vote(req).await {
                Ok(resp) => bincode::serialize(&resp).map_err(|e| e.to_string()),
                Err(err) => Err(err.to_string()),
            },
            Err(err) => Err(err.to_string()),
        },
        RpcOp::InstallSnapshot => {
            match bincode::deserialize::<InstallSnapshotRequest<SqlRaftTypeConfig>>(&frame.payload)
            {
                Ok(req) => match state.raft.install_snapshot(req).await {
                    Ok(resp) => bincode::serialize(&resp).map_err(|e| e.to_string()),
                    Err(err) => Err(err.to_string()),
                },
                Err(err) => Err(err.to_string()),
            }
        }
        RpcOp::Forward => match bincode::deserialize::<ForwardRequest>(&frame.payload) {
            Ok(req) => {
                let resp = (state.forward_handler)(req).await;
                bincode::serialize(&resp).map_err(|e| e.to_string())
            }
            Err(err) => Err(err.to_string()),
        },
    };

    match result {
        Ok(bytes) => encode_frame(frame.req_id, frame.op, FLAG_OK, &bytes, max_frame_bytes),
        Err(msg) => encode_frame(frame.req_id, frame.op, FLAG_ERR, msg.as_bytes(), max_frame_bytes),
    }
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
