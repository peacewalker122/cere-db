use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use openraft::BasicNode;
use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::DBError;
use crate::sql::raft::transport::{RaftRpcTransport, RpcOp};
use crate::sql::raft::types::{ForwardRequest, ForwardResponse, SqlRaftTypeConfig};

const RPC_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct SqlRaftNetwork {
    client: reqwest::Client,
    transport: Option<Arc<dyn RaftRpcTransport>>,
    peer_addrs: Arc<RwLock<BTreeMap<u64, String>>>,
}

impl SqlRaftNetwork {
    pub fn new(peer_addrs: Arc<RwLock<BTreeMap<u64, String>>>) -> Result<Self, DBError> {
        Self::with_transport(peer_addrs, None)
    }

    pub fn with_transport(
        peer_addrs: Arc<RwLock<BTreeMap<u64, String>>>,
        transport: Option<Arc<dyn RaftRpcTransport>>,
    ) -> Result<Self, DBError> {
        let client = reqwest::Client::builder()
            .timeout(RPC_TIMEOUT)
            .pool_max_idle_per_host(8)
            .build()
            .map_err(|e| DBError::StorageError(format!("failed to build HTTP client: {e}")))?;
        Ok(Self {
            client,
            transport,
            peer_addrs,
        })
    }

    pub fn resolve_addr(&self, target: u64, node: &BasicNode) -> Result<String, DBError> {
        if !node.addr.is_empty() {
            return Ok(node.addr.clone());
        }
        let guard = self
            .peer_addrs
            .read()
            .map_err(|_| DBError::MutexPoisoned("peer_addrs lock poisoned".to_string()))?;
        guard
            .get(&target)
            .cloned()
            .ok_or_else(|| DBError::StorageError(format!("unknown raft node address for {target}")))
    }

    pub fn lookup_peer_addr(&self, target: u64) -> Option<String> {
        self.peer_addrs.read().ok()?.get(&target).cloned()
    }

    pub async fn forward_to_leader(
        &self,
        addr: &str,
        req: &ForwardRequest,
    ) -> Result<ForwardResponse, DBError> {
        if let Some(transport) = &self.transport {
            let payload = bincode::serialize(req)
                .map_err(|e| DBError::StorageError(format!("leader forward encode failed: {e}")))?;
            let resp_bytes = transport.send_frame(addr, RpcOp::Forward, payload).await?;
            return bincode::deserialize::<ForwardResponse>(&resp_bytes)
                .map_err(|e| DBError::StorageError(format!("leader forward decode failed: {e}")));
        }

        let url = format!("{}/raft/sql/forward", normalize_base_url(addr));
        let resp = self
            .client
            .post(&url)
            .json(req)
            .send()
            .await
            .map_err(|e| DBError::StorageError(format!("leader forward request failed: {e}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(DBError::StorageError(format!(
                "leader forward HTTP {status}: {body}"
            )));
        }
        resp.json::<ForwardResponse>()
            .await
            .map_err(|e| DBError::StorageError(format!("leader forward decode failed: {e}")))
    }

    async fn send_rpc<Req, Resp, E>(
        &self,
        addr: &str,
        op: RpcOp,
        path: &str,
        req: &Req,
    ) -> Result<Resp, RPCError<u64, BasicNode, RaftError<u64, E>>>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
        E: std::error::Error + DeserializeOwned,
    {
        if let Some(transport) = &self.transport {
            let payload =
                bincode::serialize(req).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
            let resp_bytes = transport.send_frame(addr, op, payload).await.map_err(|e| {
                RPCError::Network(NetworkError::new(&std::io::Error::other(e.to_string())))
            })?;
            return bincode::deserialize::<Resp>(&resp_bytes)
                .map_err(|e| RPCError::Network(NetworkError::new(&e)));
        }

        let url = format!("{}{}", normalize_base_url(addr), path);
        let resp = self
            .client
            .post(&url)
            .json(req)
            .send()
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                format!("HTTP {status} from {url}: {body}"),
            ))));
        }
        resp.json::<Resp>()
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))
    }
}

pub struct SqlRaftNetworkClient {
    network: SqlRaftNetwork,
    target_addr: String,
}

impl RaftNetworkFactory<SqlRaftTypeConfig> for SqlRaftNetwork {
    type Network = SqlRaftNetworkClient;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        let target_addr = self
            .resolve_addr(target, node)
            .unwrap_or_else(|_| node.addr.clone());
        SqlRaftNetworkClient {
            network: self.clone(),
            target_addr,
        }
    }
}

impl RaftNetwork<SqlRaftTypeConfig> for SqlRaftNetworkClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<SqlRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if self.target_addr.is_empty() {
            return Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                "missing target address for append_entries",
            ))));
        }
        self.network
            .send_rpc(
                &self.target_addr,
                RpcOp::AppendEntries,
                "/raft/append_entries",
                &rpc,
            )
            .await
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<SqlRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        if self.target_addr.is_empty() {
            return Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                "missing target address for install_snapshot",
            ))));
        }
        self.network
            .send_rpc(
                &self.target_addr,
                RpcOp::InstallSnapshot,
                "/raft/install_snapshot",
                &rpc,
            )
            .await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if self.target_addr.is_empty() {
            return Err(RPCError::Network(NetworkError::new(&std::io::Error::other(
                "missing target address for vote",
            ))));
        }
        self.network
            .send_rpc(&self.target_addr, RpcOp::Vote, "/raft/vote", &rpc)
            .await
    }
}

fn normalize_base_url(addr: &str) -> String {
    let trimmed = addr.trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}
