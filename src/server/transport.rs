use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::error::DBError;

pub type ClientId = u64;

const MAX_RESPONSE_HEADER_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseStatus {
    Ok,
    Err,
    Bye,
}

impl ResponseStatus {
    fn as_str(self) -> &'static str {
        match self {
            ResponseStatus::Ok => "OK",
            ResponseStatus::Err => "ERR",
            ResponseStatus::Bye => "BYE",
        }
    }

    fn parse(raw: &str) -> Result<Self, DBError> {
        match raw {
            "OK" => Ok(ResponseStatus::Ok),
            "ERR" => Ok(ResponseStatus::Err),
            "BYE" => Ok(ResponseStatus::Bye),
            other => Err(DBError::Corrupted(format!(
                "invalid response status token: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientResponse {
    pub status: ResponseStatus,
    pub payload: String,
}

pub trait ClientTransport: Send + 'static {
    fn accept<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ClientChannel>, DBError>> + Send + 'a>>;
}

pub struct ClientChannel {
    client_id: ClientId,
    inner: ClientChannelInner,
}

enum ClientChannelInner {
    Tcp {
        reader: BufReader<OwnedReadHalf>,
        writer: OwnedWriteHalf,
        max_line_bytes: usize,
    },
    InProcess {
        req_rx: mpsc::Receiver<String>,
        resp_tx: mpsc::Sender<ClientResponse>,
    },
}

impl ClientChannel {
    pub fn client_id(&self) -> ClientId {
        self.client_id
    }

    pub async fn recv_request(&mut self) -> Result<Option<String>, DBError> {
        match &mut self.inner {
            ClientChannelInner::Tcp {
                reader,
                max_line_bytes,
                ..
            } => read_bounded_line(reader, *max_line_bytes).await,
            ClientChannelInner::InProcess { req_rx, .. } => Ok(req_rx.recv().await),
        }
    }

    pub async fn send_response(&mut self, response: ClientResponse) -> Result<(), DBError> {
        match &mut self.inner {
            ClientChannelInner::Tcp { writer, .. } => {
                let header = format!(
                    "{} {}\n",
                    response.status.as_str(),
                    response.payload.len()
                );
                writer.write_all(header.as_bytes()).await?;
                writer.write_all(response.payload.as_bytes()).await?;
                writer.write_all(b"\n").await?;
                writer.flush().await?;
                Ok(())
            }
            ClientChannelInner::InProcess { resp_tx, .. } => resp_tx
                .send(response)
                .await
                .map_err(|_| DBError::StorageError("in-process client disconnected".to_string())),
        }
    }
}

async fn read_bounded_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, DBError> {
    let mut buf = Vec::new();
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(pos) > max_bytes {
                return Err(DBError::StorageError(format!(
                    "request line exceeds max_line_bytes ({max_bytes})"
                )));
            }
            buf.extend_from_slice(&chunk[..pos]);
            reader.consume(pos + 1);
            break;
        }
        let len = chunk.len();
        if buf.len().saturating_add(len) > max_bytes {
            return Err(DBError::StorageError(format!(
                "request line exceeds max_line_bytes ({max_bytes})"
            )));
        }
        buf.extend_from_slice(chunk);
        reader.consume(len);
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|err| DBError::StorageError(format!("request is not valid UTF-8: {err}")))
}

pub struct TcpTransport {
    listener: TcpListener,
    max_line_bytes: usize,
    next_client_id: u64,
}

impl TcpTransport {
    pub async fn bind(addr: &str, max_line_bytes: usize) -> Result<Self, DBError> {
        if max_line_bytes == 0 {
            return Err(DBError::StorageError(
                "max_line_bytes must be positive".to_string(),
            ));
        }
        let listener = TcpListener::bind(addr).await?;
        Ok(Self {
            listener,
            max_line_bytes,
            next_client_id: 1,
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, DBError> {
        Ok(self.listener.local_addr()?)
    }
}

impl ClientTransport for TcpTransport {
    fn accept<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ClientChannel>, DBError>> + Send + 'a>> {
        Box::pin(async move {
            let (stream, _) = self.listener.accept().await?;
            let _ = stream.set_nodelay(true);
            let client_id = self.next_client_id;
            self.next_client_id = self.next_client_id.saturating_add(1);
            let (read_half, write_half) = stream.into_split();
            Ok(Some(ClientChannel {
                client_id,
                inner: ClientChannelInner::Tcp {
                    reader: BufReader::new(read_half),
                    writer: write_half,
                    max_line_bytes: self.max_line_bytes,
                },
            }))
        })
    }
}

pub struct TcpClient {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    max_response_bytes: usize,
}

impl TcpClient {
    pub async fn connect(addr: SocketAddr, max_response_bytes: usize) -> Result<Self, DBError> {
        let stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        let (read_half, write_half) = stream.into_split();
        Ok(Self {
            reader: BufReader::new(read_half),
            writer: write_half,
            max_response_bytes,
        })
    }

    pub async fn send(&mut self, request: &str) -> Result<ClientResponse, DBError> {
        if request.contains('\n') || request.contains('\r') {
            return Err(DBError::StorageError(
                "TCP line request must not contain newline characters".to_string(),
            ));
        }
        self.writer.write_all(request.as_bytes()).await?;
        self.writer.write_all(b"\n").await?;
        self.writer.flush().await?;

        let Some(header) =
            read_bounded_line(&mut self.reader, MAX_RESPONSE_HEADER_BYTES).await?
        else {
            return Err(DBError::StorageError(
                "server closed connection before responding".to_string(),
            ));
        };
        let Some((status_raw, len_raw)) = header.split_once(' ') else {
            return Err(DBError::Corrupted(format!(
                "malformed response header: {header}"
            )));
        };
        let status = ResponseStatus::parse(status_raw)?;
        let byte_len = len_raw.parse::<usize>().map_err(|_| {
            DBError::Corrupted(format!("invalid response byte length: {len_raw}"))
        })?;
        if byte_len > self.max_response_bytes {
            return Err(DBError::StorageError(format!(
                "response exceeds max_response_bytes ({})",
                self.max_response_bytes
            )));
        }
        let mut payload = vec![0u8; byte_len];
        self.reader.read_exact(&mut payload).await?;
        let mut trailing = [0u8; 1];
        self.reader.read_exact(&mut trailing).await?;
        if trailing[0] != b'\n' {
            return Err(DBError::Corrupted(
                "missing trailing newline after response payload".to_string(),
            ));
        }
        let payload = String::from_utf8(payload)
            .map_err(|err| DBError::Corrupted(format!("invalid UTF-8 response payload: {err}")))?;
        Ok(ClientResponse { status, payload })
    }
}

pub struct InProcessTransport {
    conn_rx: mpsc::UnboundedReceiver<ClientChannel>,
}

#[derive(Clone)]
pub struct InProcessConnector {
    conn_tx: mpsc::UnboundedSender<ClientChannel>,
    channel_capacity: usize,
    next_client_id: Arc<AtomicU64>,
}

pub struct InProcessClient {
    client_id: ClientId,
    req_tx: mpsc::Sender<String>,
    resp_rx: mpsc::Receiver<ClientResponse>,
}

impl InProcessTransport {
    pub fn new(channel_capacity: usize) -> (Self, InProcessConnector) {
        let cap = channel_capacity.max(1);
        let (conn_tx, conn_rx) = mpsc::unbounded_channel();
        (
            Self { conn_rx },
            InProcessConnector {
                conn_tx,
                channel_capacity: cap,
                next_client_id: Arc::new(AtomicU64::new(1)),
            },
        )
    }
}

impl InProcessConnector {
    pub fn connect(&self) -> Result<InProcessClient, DBError> {
        let client_id = self.next_client_id.fetch_add(1, Ordering::Relaxed);
        let (req_tx, req_rx) = mpsc::channel(self.channel_capacity);
        let (resp_tx, resp_rx) = mpsc::channel(self.channel_capacity);
        let channel = ClientChannel {
            client_id,
            inner: ClientChannelInner::InProcess { req_rx, resp_tx },
        };
        self.conn_tx
            .send(channel)
            .map_err(|_| DBError::StorageError("in-process transport is closed".to_string()))?;
        Ok(InProcessClient {
            client_id,
            req_tx,
            resp_rx,
        })
    }
}

impl InProcessClient {
    pub fn client_id(&self) -> ClientId {
        self.client_id
    }

    pub fn send_nonblocking(&mut self, request: impl Into<String>) -> Result<(), DBError> {
        self.req_tx
            .try_send(request.into())
            .map_err(|_| DBError::StorageError("in-process request channel full or closed".to_string()))
    }

    pub fn try_recv_response(&mut self) -> Result<Option<ClientResponse>, DBError> {
        match self.resp_rx.try_recv() {
            Ok(resp) => Ok(Some(resp)),
            Err(mpsc::error::TryRecvError::Empty) => Ok(None),
            Err(mpsc::error::TryRecvError::Disconnected) => Err(DBError::StorageError(
                "in-process server closed client channel".to_string(),
            )),
        }
    }

    pub async fn send(&mut self, request: impl Into<String>) -> Result<ClientResponse, DBError> {
        self.req_tx
            .send(request.into())
            .await
            .map_err(|_| DBError::StorageError("in-process server closed connection".to_string()))?;
        self.resp_rx.recv().await.ok_or_else(|| {
            DBError::StorageError("in-process server closed connection before responding".to_string())
        })
    }
}

impl ClientTransport for InProcessTransport {
    fn accept<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ClientChannel>, DBError>> + Send + 'a>> {
        Box::pin(async move { Ok(self.conn_rx.recv().await) })
    }
}
