pub mod entrypoints;
pub mod spawner;
pub mod transport;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::error::DBError;

pub use entrypoints::{
    ClientContext, ClientEntrypoint, EntrypointReply, KvBackend, KvEntrypoint, RaftSqlEntrypoint,
    SqlEntrypoint,
};
pub use spawner::{BoxFuture, DeterministicSpawner, StepOutcome, TaskSpawner, TokioSpawner};
pub use transport::{
    ClientChannel, ClientId, ClientResponse, ClientTransport, InProcessClient, InProcessConnector,
    InProcessTransport, ResponseStatus, TcpClient, TcpTransport,
};

const DEFAULT_LISTEN_ADDR: &str = "127.0.0.1:6380";
const DEFAULT_MAX_CLIENTS: usize = 128;
const DEFAULT_MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
const MIN_LINE_BYTES: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    pub enabled: bool,
    pub listen_addr: String,
    pub max_clients: usize,
    pub max_line_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_addr: DEFAULT_LISTEN_ADDR.to_string(),
            max_clients: DEFAULT_MAX_CLIENTS,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }
}

impl ServerConfig {
    pub fn enabled(listen_addr: impl Into<String>) -> Self {
        Self {
            enabled: true,
            listen_addr: listen_addr.into(),
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), DBError> {
        if !self.enabled {
            return Err(DBError::StorageError(
                "multi-client server is disabled".to_string(),
            ));
        }
        if self.max_clients == 0 {
            return Err(DBError::StorageError(
                "server max_clients must be at least 1".to_string(),
            ));
        }
        if self.max_line_bytes < MIN_LINE_BYTES {
            return Err(DBError::StorageError(format!(
                "server max_line_bytes must be at least {MIN_LINE_BYTES}"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ServerMetricsSnapshot {
    pub accepted_clients: u64,
    pub active_clients: usize,
    pub peak_active_clients: usize,
    pub total_requests: u64,
}

#[derive(Default)]
struct ServerMetrics {
    accepted_clients: AtomicU64,
    active_clients: AtomicUsize,
    peak_active_clients: AtomicUsize,
    total_requests: AtomicU64,
}

impl ServerMetrics {
    fn on_client_open(&self) {
        self.accepted_clients.fetch_add(1, Ordering::SeqCst);
        let active = self.active_clients.fetch_add(1, Ordering::SeqCst) + 1;
        let mut peak = self.peak_active_clients.load(Ordering::SeqCst);
        while active > peak {
            match self.peak_active_clients.compare_exchange_weak(
                peak,
                active,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
    }

    fn on_client_close(&self) {
        self.active_clients.fetch_sub(1, Ordering::SeqCst);
    }

    fn on_request(&self) {
        self.total_requests.fetch_add(1, Ordering::SeqCst);
    }

    fn snapshot(&self) -> ServerMetricsSnapshot {
        ServerMetricsSnapshot {
            accepted_clients: self.accepted_clients.load(Ordering::SeqCst),
            active_clients: self.active_clients.load(Ordering::SeqCst),
            peak_active_clients: self.peak_active_clients.load(Ordering::SeqCst),
            total_requests: self.total_requests.load(Ordering::SeqCst),
        }
    }
}

struct SessionGuard {
    metrics: Arc<ServerMetrics>,
    done_notify: Arc<Notify>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.metrics.on_client_close();
        self.done_notify.notify_waiters();
    }
}

pub struct MultiClientServer<E, S> {
    config: ServerConfig,
    entrypoint: Arc<E>,
    spawner: Arc<S>,
    metrics: Arc<ServerMetrics>,
}

impl<E, S> MultiClientServer<E, S>
where
    E: ClientEntrypoint,
    S: TaskSpawner,
{
    pub fn new(config: ServerConfig, entrypoint: Arc<E>, spawner: Arc<S>) -> Result<Self, DBError> {
        config.validate()?;
        Ok(Self {
            config,
            entrypoint,
            spawner,
            metrics: Arc::new(ServerMetrics::default()),
        })
    }

    pub fn metrics(&self) -> ServerMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub async fn serve<T: ClientTransport>(
        &self,
        mut transport: T,
        shutdown: CancellationToken,
    ) -> Result<ServerMetricsSnapshot, DBError> {
        self.config.validate()?;
        let semaphore = Arc::new(Semaphore::new(self.config.max_clients));
        let done_notify = Arc::new(Notify::new());
        let session_shutdown = CancellationToken::new();
        let mut accept_error: Option<DBError> = None;

        loop {
            if shutdown.is_cancelled() {
                session_shutdown.cancel();
                break;
            }
            let permit = tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    session_shutdown.cancel();
                    break;
                }
                res = Arc::clone(&semaphore).acquire_owned() => match res {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };
            let accepted = tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    drop(permit);
                    session_shutdown.cancel();
                    break;
                }
                res = transport.accept() => res,
            };
            let mut channel = match accepted {
                Ok(Some(channel)) => channel,
                Ok(None) => {
                    drop(permit);
                    break;
                }
                Err(err) => {
                    drop(permit);
                    session_shutdown.cancel();
                    accept_error = Some(err);
                    break;
                }
            };
            self.metrics.on_client_open();
            let guard = SessionGuard {
                metrics: Arc::clone(&self.metrics),
                done_notify: Arc::clone(&done_notify),
                _permit: permit,
            };
            let entrypoint = Arc::clone(&self.entrypoint);
            let metrics = Arc::clone(&self.metrics);
            let client_cancel = session_shutdown.clone();
            self.spawner.spawn(Box::pin(async move {
                let _guard = guard;
                let ctx = ClientContext {
                    client_id: channel.client_id(),
                };
                loop {
                    let req = tokio::select! {
                        biased;
                        _ = client_cancel.cancelled() => break,
                        res = channel.recv_request() => res,
                    };
                    let line = match req {
                        Ok(Some(line)) => line,
                        Ok(None) => break,
                        Err(err) => {
                            let _ = channel
                                .send_response(ClientResponse {
                                    status: ResponseStatus::Err,
                                    payload: err.to_string(),
                                })
                                .await;
                            break;
                        }
                    };
                    metrics.on_request();
                    match entrypoint.handle(ctx, line).await {
                        EntrypointReply::Continue(payload) => {
                            if channel
                                .send_response(ClientResponse {
                                    status: ResponseStatus::Ok,
                                    payload,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        EntrypointReply::Err(payload) => {
                            if channel
                                .send_response(ClientResponse {
                                    status: ResponseStatus::Err,
                                    payload,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        EntrypointReply::Close(payload) => {
                            let _ = channel
                                .send_response(ClientResponse {
                                    status: ResponseStatus::Bye,
                                    payload,
                                })
                                .await;
                            break;
                        }
                    }
                }
                entrypoint.on_disconnect(ctx);
            }));
        }

        loop {
            let notified = done_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.metrics.active_clients.load(Ordering::SeqCst) == 0 {
                break;
            }
            tokio::select! {
                biased;
                _ = shutdown.cancelled(), if !session_shutdown.is_cancelled() => {
                    session_shutdown.cancel();
                }
                _ = &mut notified => {}
            }
        }

        if let Some(err) = accept_error {
            return Err(err);
        }
        Ok(self.metrics.snapshot())
    }
}
