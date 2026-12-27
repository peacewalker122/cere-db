use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

use crate::error::DBError;

pub const FRAME_MAGIC: &[u8; 4] = b"CRFT";
pub const FRAME_VERSION: u8 = 1;
pub const HEADER_LEN: usize = 8 + 1 + 1 + 4;
pub const CRC_LEN: usize = 4;
pub const DEFAULT_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_RPC_TIMEOUT_MS: u64 = 10_000;
pub const FLAG_OK: u8 = 0;
pub const FLAG_ERR: u8 = 1;

const CHANNEL_CAPACITY: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinaryRpcConfig {
    pub enabled: bool,
    pub max_frame_bytes: usize,
    pub rpc_timeout_ms: u64,
}

impl Default for BinaryRpcConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            rpc_timeout_ms: DEFAULT_RPC_TIMEOUT_MS,
        }
    }
}

impl BinaryRpcConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }

    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes;
        self
    }

    pub fn with_rpc_timeout_ms(mut self, rpc_timeout_ms: u64) -> Self {
        self.rpc_timeout_ms = rpc_timeout_ms;
        self
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if self.enabled && (self.max_frame_bytes < 1024 || self.rpc_timeout_ms == 0) {
            return Err(DBError::StorageError(
                "binary RPC requires max_frame_bytes >= 1024 and rpc_timeout_ms > 0".to_string(),
            ));
        }
        Ok(())
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcOp {
    AppendEntries = 1,
    Vote = 2,
    InstallSnapshot = 3,
    Forward = 4,
}

impl TryFrom<u8> for RpcOp {
    type Error = DBError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::AppendEntries),
            2 => Ok(Self::Vote),
            3 => Ok(Self::InstallSnapshot),
            4 => Ok(Self::Forward),
            other => Err(DBError::Corrupted(format!("unknown raft RPC op: {other}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedFrame {
    pub req_id: u64,
    pub op: RpcOp,
    pub flags: u8,
    pub payload: Vec<u8>,
}

pub fn encode_frame(
    req_id: u64,
    op: RpcOp,
    flags: u8,
    payload: &[u8],
    max_frame_bytes: usize,
) -> Result<Vec<u8>, DBError> {
    if payload.len() > max_frame_bytes {
        return Err(DBError::StorageError(format!(
            "frame payload {} exceeds max_frame_bytes {}",
            payload.len(),
            max_frame_bytes
        )));
    }
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| DBError::StorageError("frame payload exceeds u32 length".to_string()))?;
    let total_len = HEADER_LEN
        .checked_add(payload.len())
        .and_then(|n| n.checked_add(CRC_LEN))
        .ok_or_else(|| DBError::StorageError("frame length overflow".to_string()))?;
    let mut buf = Vec::with_capacity(total_len);
    buf.extend_from_slice(&req_id.to_be_bytes());
    buf.push(op as u8);
    buf.push(flags);
    buf.extend_from_slice(&payload_len.to_be_bytes());
    buf.extend_from_slice(payload);
    let crc = crc32fast::hash(&buf[..HEADER_LEN + payload.len()]);
    buf.extend_from_slice(&crc.to_be_bytes());
    Ok(buf)
}

pub fn decode_frame(bytes: &[u8], max_frame_bytes: usize) -> Result<DecodedFrame, DBError> {
    if bytes.len() < HEADER_LEN + CRC_LEN {
        return Err(DBError::Corrupted("raft frame truncated".to_string()));
    }
    let req_id_bytes: [u8; 8] = bytes[0..8].try_into()?;
    let req_id = u64::from_be_bytes(req_id_bytes);
    let op = RpcOp::try_from(bytes[8])?;
    let flags = bytes[9];
    let len_bytes: [u8; 4] = bytes[10..14].try_into()?;
    let payload_len = u32::from_be_bytes(len_bytes) as usize;
    if payload_len > max_frame_bytes {
        return Err(DBError::Corrupted(format!(
            "raft frame payload {payload_len} exceeds max_frame_bytes {max_frame_bytes}"
        )));
    }
    let expected_len = HEADER_LEN
        .checked_add(payload_len)
        .and_then(|n| n.checked_add(CRC_LEN))
        .ok_or_else(|| DBError::Corrupted("raft frame length overflow".to_string()))?;
    if bytes.len() != expected_len {
        return Err(DBError::Corrupted(format!(
            "raft frame length mismatch: expected {expected_len}, got {}",
            bytes.len()
        )));
    }
    let crc_offset = HEADER_LEN + payload_len;
    let crc_bytes: [u8; 4] = bytes[crc_offset..].try_into()?;
    let expected_crc = u32::from_be_bytes(crc_bytes);
    let actual_crc = crc32fast::hash(&bytes[..crc_offset]);
    if actual_crc != expected_crc {
        return Err(DBError::Corrupted(format!(
            "raft frame CRC mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
        )));
    }
    Ok(DecodedFrame {
        req_id,
        op,
        flags,
        payload: bytes[HEADER_LEN..crc_offset].to_vec(),
    })
}

pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_bytes: usize,
) -> Result<DecodedFrame, DBError> {
    let mut header = [0u8; HEADER_LEN];
    reader.read_exact(&mut header).await?;
    let _op = RpcOp::try_from(header[8])?;
    let len_bytes: [u8; 4] = header[10..14].try_into()?;
    let payload_len = u32::from_be_bytes(len_bytes) as usize;
    if payload_len > max_frame_bytes {
        return Err(DBError::Corrupted(format!(
            "raft frame payload {payload_len} exceeds max_frame_bytes {max_frame_bytes}"
        )));
    }
    let total_len = HEADER_LEN
        .checked_add(payload_len)
        .and_then(|n| n.checked_add(CRC_LEN))
        .ok_or_else(|| DBError::Corrupted("raft frame length overflow".to_string()))?;
    let mut buf = vec![0u8; total_len];
    buf[..HEADER_LEN].copy_from_slice(&header);
    reader.read_exact(&mut buf[HEADER_LEN..]).await?;
    decode_frame(&buf, max_frame_bytes)
}

pub type RpcFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait RaftRpcTransport: Send + Sync {
    fn send_frame<'a>(
        &'a self,
        addr: &'a str,
        op: RpcOp,
        payload: Vec<u8>,
    ) -> RpcFuture<'a, Result<Vec<u8>, DBError>>;
}

pub fn normalize_tcp_addr(addr: &str) -> String {
    let trimmed = addr.trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("http://") {
        rest.to_string()
    } else if let Some(rest) = trimmed.strip_prefix("https://") {
        rest.to_string()
    } else {
        trimmed.to_string()
    }
}

type PendingMap = BTreeMap<u64, oneshot::Sender<Result<DecodedFrame, DBError>>>;

struct PeerConn {
    tx: mpsc::Sender<Vec<u8>>,
    next_req_id: AtomicU64,
    pending: Arc<Mutex<PendingMap>>,
    dead: Arc<AtomicBool>,
}

impl PeerConn {
    fn is_alive(&self) -> bool {
        !self.dead.load(Ordering::Acquire) && !self.tx.is_closed()
    }
}

fn fail_all_pending(pending: &Arc<Mutex<PendingMap>>, dead: &Arc<AtomicBool>, message: &str) {
    dead.store(true, Ordering::Release);
    let drained: Vec<_> = match pending.lock() {
        Ok(mut guard) => {
            let keys: Vec<u64> = guard.keys().copied().collect();
            keys.into_iter().filter_map(|k| guard.remove(&k)).collect()
        }
        Err(_) => Vec::new(),
    };
    for sender in drained {
        let _ = sender.send(Err(DBError::StorageError(message.to_string())));
    }
}

pub struct TcpBinaryRaftTransport {
    config: BinaryRpcConfig,
    conns: tokio::sync::Mutex<BTreeMap<String, Arc<PeerConn>>>,
}

impl TcpBinaryRaftTransport {
    pub fn new(config: BinaryRpcConfig) -> Self {
        Self {
            config,
            conns: tokio::sync::Mutex::new(BTreeMap::new()),
        }
    }

    async fn get_or_connect(&self, addr: &str) -> Result<Arc<PeerConn>, DBError> {
        let normalized = normalize_tcp_addr(addr);
        let mut guard = self.conns.lock().await;
        if let Some(existing) = guard.get(&normalized)
            && existing.is_alive()
        {
            return Ok(Arc::clone(existing));
        }

        let timeout = Duration::from_millis(self.config.rpc_timeout_ms);
        let mut stream = tokio::time::timeout(timeout, TcpStream::connect(&normalized))
            .await
            .map_err(|_| {
                DBError::StorageError(format!("binary RPC connect timeout to {normalized}"))
            })?
            .map_err(|e| {
                DBError::StorageError(format!("binary RPC connect failed to {normalized}: {e}"))
            })?;
        stream.set_nodelay(true)?;

        let mut handshake = [0u8; 5];
        handshake[..4].copy_from_slice(FRAME_MAGIC);
        handshake[4] = FRAME_VERSION;
        tokio::time::timeout(timeout, async {
            stream.write_all(&handshake).await?;
            stream.flush().await
        })
        .await
        .map_err(|_| {
            DBError::StorageError(format!("binary RPC handshake timeout to {normalized}"))
        })?
        .map_err(|e| {
            DBError::StorageError(format!("binary RPC handshake failed to {normalized}: {e}"))
        })?;

        let (mut read_half, mut write_half) = stream.into_split();
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(CHANNEL_CAPACITY);
        let pending = Arc::new(Mutex::new(BTreeMap::new()));
        let dead = Arc::new(AtomicBool::new(false));

        let writer_pending = Arc::clone(&pending);
        let writer_dead = Arc::clone(&dead);
        let writer_addr = normalized.clone();
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if let Err(err) = write_half.write_all(&frame).await {
                    fail_all_pending(
                        &writer_pending,
                        &writer_dead,
                        &format!("binary RPC write error to {writer_addr}: {err}"),
                    );
                    return;
                }
                if let Err(err) = write_half.flush().await {
                    fail_all_pending(
                        &writer_pending,
                        &writer_dead,
                        &format!("binary RPC flush error to {writer_addr}: {err}"),
                    );
                    return;
                }
            }
            fail_all_pending(
                &writer_pending,
                &writer_dead,
                &format!("binary RPC writer closed for {writer_addr}"),
            );
        });

        let reader_pending = Arc::clone(&pending);
        let reader_dead = Arc::clone(&dead);
        let reader_addr = normalized.clone();
        let max_frame_bytes = self.config.max_frame_bytes;
        tokio::spawn(async move {
            loop {
                match read_frame(&mut read_half, max_frame_bytes).await {
                    Ok(frame) => {
                        let sender = match reader_pending.lock() {
                            Ok(mut map) => map.remove(&frame.req_id),
                            Err(_) => {
                                fail_all_pending(
                                    &reader_pending,
                                    &reader_dead,
                                    "binary RPC pending map poisoned",
                                );
                                return;
                            }
                        };
                        if let Some(tx) = sender {
                            let _ = tx.send(Ok(frame));
                        }
                    }
                    Err(err) => {
                        fail_all_pending(
                            &reader_pending,
                            &reader_dead,
                            &format!("binary RPC read error from {reader_addr}: {err}"),
                        );
                        return;
                    }
                }
            }
        });

        let conn = Arc::new(PeerConn {
            tx,
            next_req_id: AtomicU64::new(1),
            pending,
            dead,
        });
        guard.insert(normalized, Arc::clone(&conn));
        Ok(conn)
    }
}

impl RaftRpcTransport for TcpBinaryRaftTransport {
    fn send_frame<'a>(
        &'a self,
        addr: &'a str,
        op: RpcOp,
        payload: Vec<u8>,
    ) -> RpcFuture<'a, Result<Vec<u8>, DBError>> {
        Box::pin(async move {
            if !self.config.enabled {
                return Err(DBError::StorageError("binary RPC transport is disabled".to_string()));
            }
            let conn = self.get_or_connect(addr).await?;
            let req_id = conn.next_req_id.fetch_add(1, Ordering::Relaxed);
            let encoded = encode_frame(req_id, op, FLAG_OK, &payload, self.config.max_frame_bytes)?;

            let (resp_tx, resp_rx) = oneshot::channel();
            {
                let mut map = conn
                    .pending
                    .lock()
                    .map_err(|_| DBError::MutexPoisoned("binary RPC pending map poisoned".to_string()))?;
                map.insert(req_id, resp_tx);
            }

            if conn.tx.send(encoded).await.is_err() {
                if let Ok(mut map) = conn.pending.lock() {
                    map.remove(&req_id);
                }
                conn.dead.store(true, Ordering::Release);
                return Err(DBError::StorageError(format!(
                    "binary RPC connection closed before send to {addr}"
                )));
            }

            let timeout = Duration::from_millis(self.config.rpc_timeout_ms);
            let frame = match tokio::time::timeout(timeout, resp_rx).await {
                Ok(Ok(Ok(frame))) => frame,
                Ok(Ok(Err(err))) => return Err(err),
                Ok(Err(_)) => {
                    return Err(DBError::StorageError(format!(
                        "binary RPC response channel dropped for {addr}"
                    )));
                }
                Err(_) => {
                    if let Ok(mut map) = conn.pending.lock() {
                        map.remove(&req_id);
                    }
                    return Err(DBError::StorageError(format!(
                        "binary RPC request timeout to {addr}"
                    )));
                }
            };

            if frame.flags == FLAG_ERR {
                return Err(DBError::StorageError(
                    String::from_utf8_lossy(&frame.payload).into_owned(),
                ));
            }
            Ok(frame.payload)
        })
    }
}

#[derive(Default)]
struct FaultState {
    drop_next: usize,
    fail_disconnect_next: usize,
    corrupt_request_crc_next: usize,
    corrupt_response_crc_next: usize,
    partitioned: BTreeSet<String>,
    delay: Duration,
}

pub struct FaultInjectingRaftTransport {
    inner: Arc<dyn RaftRpcTransport>,
    max_frame_bytes: usize,
    state: Mutex<FaultState>,
    sent_frames: AtomicU64,
    failed_frames: AtomicU64,
    corrupted_frames: AtomicU64,
}

impl FaultInjectingRaftTransport {
    pub fn new(inner: Arc<dyn RaftRpcTransport>) -> Self {
        Self {
            inner,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            state: Mutex::new(FaultState::default()),
            sent_frames: AtomicU64::new(0),
            failed_frames: AtomicU64::new(0),
            corrupted_frames: AtomicU64::new(0),
        }
    }

    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes;
        self
    }

    pub fn drop_next(&self, count: usize) {
        if let Ok(mut state) = self.state.lock() {
            state.drop_next = state.drop_next.saturating_add(count);
        }
    }

    pub fn fail_disconnect_next(&self, count: usize) {
        if let Ok(mut state) = self.state.lock() {
            state.fail_disconnect_next = state.fail_disconnect_next.saturating_add(count);
        }
    }

    pub fn corrupt_request_crc_next(&self, count: usize) {
        if let Ok(mut state) = self.state.lock() {
            state.corrupt_request_crc_next = state.corrupt_request_crc_next.saturating_add(count);
        }
    }

    pub fn corrupt_response_crc_next(&self, count: usize) {
        if let Ok(mut state) = self.state.lock() {
            state.corrupt_response_crc_next = state.corrupt_response_crc_next.saturating_add(count);
        }
    }

    pub fn partition_peer(&self, addr: impl Into<String>) {
        if let Ok(mut state) = self.state.lock() {
            state.partitioned.insert(normalize_tcp_addr(&addr.into()));
        }
    }

    pub fn heal_peer(&self, addr: &str) {
        if let Ok(mut state) = self.state.lock() {
            state.partitioned.remove(&normalize_tcp_addr(addr));
        }
    }

    pub fn heal_all(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.partitioned.clear();
        }
    }

    pub fn set_delay(&self, delay: Duration) {
        if let Ok(mut state) = self.state.lock() {
            state.delay = delay;
        }
    }

    pub fn sent_frames(&self) -> u64 {
        self.sent_frames.load(Ordering::Acquire)
    }

    pub fn failed_frames(&self) -> u64 {
        self.failed_frames.load(Ordering::Acquire)
    }

    pub fn corrupted_frames(&self) -> u64 {
        self.corrupted_frames.load(Ordering::Acquire)
    }

    fn corrupt_and_verify(&self, op: RpcOp, payload: &[u8]) -> DBError {
        self.corrupted_frames.fetch_add(1, Ordering::Release);
        self.failed_frames.fetch_add(1, Ordering::Release);
        let mut frame = match encode_frame(1, op, FLAG_OK, payload, self.max_frame_bytes) {
            Ok(encoded) => encoded,
            Err(err) => return err,
        };
        if !payload.is_empty() {
            frame[HEADER_LEN] ^= 0x5A;
        } else {
            frame[9] ^= 0x01;
        }
        match decode_frame(&frame, self.max_frame_bytes) {
            Ok(_) => DBError::Corrupted("injected CRC fault failed to trigger".to_string()),
            Err(err) => err,
        }
    }
}

impl RaftRpcTransport for FaultInjectingRaftTransport {
    fn send_frame<'a>(
        &'a self,
        addr: &'a str,
        op: RpcOp,
        payload: Vec<u8>,
    ) -> RpcFuture<'a, Result<Vec<u8>, DBError>> {
        Box::pin(async move {
            self.sent_frames.fetch_add(1, Ordering::Release);
            let normalized = normalize_tcp_addr(addr);
            let (delay, partitioned, drop_frame, disconnect, corrupt_req, corrupt_resp) = {
                let Ok(mut state) = self.state.lock() else {
                    self.failed_frames.fetch_add(1, Ordering::Release);
                    return Err(DBError::MutexPoisoned("fault state lock poisoned".to_string()));
                };
                let partitioned = state.partitioned.contains(&normalized);
                let drop_frame = if state.drop_next > 0 {
                    state.drop_next -= 1;
                    true
                } else {
                    false
                };
                let disconnect = if !drop_frame && state.fail_disconnect_next > 0 {
                    state.fail_disconnect_next -= 1;
                    true
                } else {
                    false
                };
                let corrupt_req =
                    if !drop_frame && !disconnect && state.corrupt_request_crc_next > 0 {
                        state.corrupt_request_crc_next -= 1;
                        true
                    } else {
                        false
                    };
                let corrupt_resp = if !drop_frame
                    && !disconnect
                    && !corrupt_req
                    && state.corrupt_response_crc_next > 0
                {
                    state.corrupt_response_crc_next -= 1;
                    true
                } else {
                    false
                };
                (
                    state.delay,
                    partitioned,
                    drop_frame,
                    disconnect,
                    corrupt_req,
                    corrupt_resp,
                )
            };

            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if partitioned {
                self.failed_frames.fetch_add(1, Ordering::Release);
                return Err(DBError::StorageError(format!(
                    "injected partition to peer {normalized}"
                )));
            }
            if drop_frame {
                self.failed_frames.fetch_add(1, Ordering::Release);
                return Err(DBError::StorageError(format!(
                    "injected frame drop to peer {normalized}"
                )));
            }
            if disconnect {
                self.failed_frames.fetch_add(1, Ordering::Release);
                return Err(DBError::StorageError(format!(
                    "injected disconnect to peer {normalized}"
                )));
            }
            if corrupt_req {
                return Err(self.corrupt_and_verify(op, &payload));
            }

            let resp = match self.inner.send_frame(addr, op, payload).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    self.failed_frames.fetch_add(1, Ordering::Release);
                    return Err(err);
                }
            };
            if corrupt_resp {
                return Err(self.corrupt_and_verify(op, &resp));
            }
            Ok(resp)
        })
    }
}
