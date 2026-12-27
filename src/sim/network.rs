use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{AsyncRuntime, BasicNode, Raft};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::DBError;
use crate::sim::runtime::{SimCore, SimRuntime, TRACE_NET};
use crate::sql::raft::transport::{
    DEFAULT_MAX_FRAME_BYTES, FLAG_ERR, FLAG_OK, HEADER_LEN, RaftRpcTransport, RpcFuture, RpcOp,
    decode_frame, encode_frame,
};
use crate::sql::raft::types::{ForwardRequest, ForwardResponse, RaftSqlRequest, RaftSqlResponse};

const SIM_ADDR_PREFIX: &str = "sim://";

openraft::declare_raft_types!(
    pub SimRaftTypeConfig:
        D = RaftSqlRequest,
        R = RaftSqlResponse,
        NodeId = u64,
        Node = BasicNode,
        SnapshotData = Cursor<Vec<u8>>,
        AsyncRuntime = SimRuntime,
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimFaultConfig {
    pub min_latency_ms: u64,
    pub max_latency_ms: u64,
    pub drop_rate_ppm: u32,
    pub corrupt_rate_ppm: u32,
    pub rpc_timeout_ms: u64,
    pub max_frame_bytes: usize,
}

impl Default for SimFaultConfig {
    fn default() -> Self {
        Self {
            min_latency_ms: 1,
            max_latency_ms: 10,
            drop_rate_ppm: 0,
            corrupt_rate_ppm: 0,
            rpc_timeout_ms: 1000,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
        }
    }
}

impl SimFaultConfig {
    pub fn reliable() -> Self {
        Self {
            min_latency_ms: 1,
            max_latency_ms: 2,
            drop_rate_ppm: 0,
            corrupt_rate_ppm: 0,
            rpc_timeout_ms: 1000,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SimNetworkMetrics {
    pub sent: u64,
    pub delivered: u64,
    pub dropped: u64,
    pub corrupted: u64,
    pub partition_blocked: u64,
}

pub type SimForwardHandler =
    Arc<dyn Fn(ForwardRequest) -> RpcFuture<'static, ForwardResponse> + Send + Sync>;

pub fn sim_node_addr(node_id: u64) -> String {
    format!("{SIM_ADDR_PREFIX}{node_id}")
}

pub fn parse_sim_node_addr(addr: &str) -> Option<u64> {
    addr.strip_prefix(SIM_ADDR_PREFIX)?.parse::<u64>().ok()
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|err| err.into_inner())
}

#[derive(Clone)]
struct SimEndpoint {
    raft: Raft<SimRaftTypeConfig>,
    forward_handler: SimForwardHandler,
}

struct NetworkState {
    faults: SimFaultConfig,
    known_nodes: BTreeSet<u64>,
    endpoints: BTreeMap<u64, SimEndpoint>,
    blocked_links: BTreeSet<(u64, u64)>,
    metrics: SimNetworkMetrics,
}

struct SimNetworkInner {
    core: Arc<SimCore>,
    next_req_id: AtomicU64,
    state: Mutex<NetworkState>,
}

#[derive(Clone)]
pub struct SimNetwork {
    inner: Arc<SimNetworkInner>,
}

impl SimNetwork {
    pub fn new(core: Arc<SimCore>, faults: SimFaultConfig) -> Self {
        Self {
            inner: Arc::new(SimNetworkInner {
                core,
                next_req_id: AtomicU64::new(1),
                state: Mutex::new(NetworkState {
                    faults,
                    known_nodes: BTreeSet::new(),
                    endpoints: BTreeMap::new(),
                    blocked_links: BTreeSet::new(),
                    metrics: SimNetworkMetrics::default(),
                }),
            }),
        }
    }

    pub fn factory_for_node(&self, node_id: u64) -> SimNodeNetworkFactory {
        SimNodeNetworkFactory {
            network: self.clone(),
            from_node: node_id,
        }
    }

    pub fn register_node(
        &self,
        node_id: u64,
        raft: Raft<SimRaftTypeConfig>,
        forward_handler: SimForwardHandler,
    ) {
        let mut state = lock_unpoisoned(&self.inner.state);
        state.known_nodes.insert(node_id);
        state.endpoints.insert(
            node_id,
            SimEndpoint {
                raft,
                forward_handler,
            },
        );
    }

    pub fn unregister_node(&self, node_id: u64) {
        let mut state = lock_unpoisoned(&self.inner.state);
        state.endpoints.remove(&node_id);
    }

    pub fn partition_link(&self, from: u64, to: u64) {
        let mut state = lock_unpoisoned(&self.inner.state);
        state.known_nodes.insert(from);
        state.known_nodes.insert(to);
        state.blocked_links.insert((from, to));
    }

    pub fn heal_link(&self, from: u64, to: u64) {
        let mut state = lock_unpoisoned(&self.inner.state);
        state.blocked_links.remove(&(from, to));
    }

    pub fn isolate_node(&self, node_id: u64) {
        let mut state = lock_unpoisoned(&self.inner.state);
        state.known_nodes.insert(node_id);
        let peers: Vec<u64> = state
            .known_nodes
            .iter()
            .copied()
            .filter(|&id| id != node_id)
            .collect();
        for peer in peers {
            state.blocked_links.insert((node_id, peer));
            state.blocked_links.insert((peer, node_id));
        }
    }

    pub fn split_network(&self, group_a: &[u64], group_b: &[u64]) {
        let mut state = lock_unpoisoned(&self.inner.state);
        for &a in group_a {
            state.known_nodes.insert(a);
            for &b in group_b {
                state.known_nodes.insert(b);
                if a != b {
                    state.blocked_links.insert((a, b));
                    state.blocked_links.insert((b, a));
                }
            }
        }
    }

    pub fn heal_all(&self) {
        let mut state = lock_unpoisoned(&self.inner.state);
        state.blocked_links.clear();
    }

    pub fn set_fault_config(&self, faults: SimFaultConfig) {
        let mut state = lock_unpoisoned(&self.inner.state);
        state.faults = faults;
    }

    pub fn metrics(&self) -> SimNetworkMetrics {
        lock_unpoisoned(&self.inner.state).metrics
    }

    fn current_faults(&self) -> SimFaultConfig {
        lock_unpoisoned(&self.inner.state).faults
    }

    fn is_blocked(&self, from: u64, to: u64) -> bool {
        lock_unpoisoned(&self.inner.state)
            .blocked_links
            .contains(&(from, to))
    }

    fn lookup_endpoint(&self, node_id: u64) -> Option<SimEndpoint> {
        lock_unpoisoned(&self.inner.state)
            .endpoints
            .get(&node_id)
            .cloned()
    }

    fn should_inject(&self, rate_ppm: u32) -> bool {
        rate_ppm > 0 && self.inner.core.gen_range_u64(0, 999_999) < u64::from(rate_ppm)
    }

    fn corrupt_and_decode(&self, encoded: &mut [u8], max_frame_bytes: usize) -> DBError {
        if encoded.len() > HEADER_LEN + 4 {
            encoded[HEADER_LEN] ^= 0x5A;
        } else if encoded.len() > 9 {
            encoded[9] ^= 0x01;
        }
        {
            let mut state = lock_unpoisoned(&self.inner.state);
            state.metrics.corrupted = state.metrics.corrupted.saturating_add(1);
        }
        match decode_frame(encoded, max_frame_bytes) {
            Ok(_) => DBError::Corrupted("sim CRC corruption did not trigger".to_string()),
            Err(err) => err,
        }
    }

    pub async fn send_rpc_frame(
        &self,
        from_node: u64,
        to_node: u64,
        op: RpcOp,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, DBError> {
        let req_id = self.inner.next_req_id.fetch_add(1, Ordering::Relaxed);
        let faults = {
            let mut state = lock_unpoisoned(&self.inner.state);
            state.metrics.sent = state.metrics.sent.saturating_add(1);
            state.faults
        };
        self.inner
            .core
            .record_trace(TRACE_NET, from_node, (to_node << 8) | (op as u64));

        let mut encoded_req =
            encode_frame(req_id, op, FLAG_OK, &payload, faults.max_frame_bytes)?;

        if self.is_blocked(from_node, to_node) {
            {
                let mut state = lock_unpoisoned(&self.inner.state);
                state.metrics.partition_blocked =
                    state.metrics.partition_blocked.saturating_add(1);
            }
            SimRuntime::sleep(Duration::from_millis(faults.min_latency_ms)).await;
            return Err(DBError::StorageError(
                "sim network partition blocked link".to_string(),
            ));
        }

        let req_delay = self
            .inner
            .core
            .gen_range_u64(faults.min_latency_ms, faults.max_latency_ms);
        SimRuntime::sleep(Duration::from_millis(req_delay)).await;

        let req_faults = self.current_faults();
        if self.should_inject(req_faults.drop_rate_ppm) {
            let mut state = lock_unpoisoned(&self.inner.state);
            state.metrics.dropped = state.metrics.dropped.saturating_add(1);
            return Err(DBError::StorageError(
                "sim network dropped request".to_string(),
            ));
        }
        if self.should_inject(req_faults.corrupt_rate_ppm) {
            return Err(self.corrupt_and_decode(&mut encoded_req, req_faults.max_frame_bytes));
        }

        let decoded_req = decode_frame(&encoded_req, req_faults.max_frame_bytes)?;
        let Some(endpoint) = self.lookup_endpoint(to_node) else {
            return Err(DBError::StorageError(
                "sim target node offline".to_string(),
            ));
        };

        let (resp_flags, resp_payload) = dispatch_frame(&endpoint, decoded_req.op, &decoded_req.payload).await;

        let resp_faults = self.current_faults();
        let mut encoded_resp = encode_frame(
            decoded_req.req_id,
            decoded_req.op,
            resp_flags,
            &resp_payload,
            resp_faults.max_frame_bytes,
        )?;

        if self.is_blocked(to_node, from_node) {
            {
                let mut state = lock_unpoisoned(&self.inner.state);
                state.metrics.partition_blocked =
                    state.metrics.partition_blocked.saturating_add(1);
            }
            SimRuntime::sleep(Duration::from_millis(resp_faults.min_latency_ms)).await;
            return Err(DBError::StorageError(
                "sim network partition blocked link".to_string(),
            ));
        }

        let resp_delay = self
            .inner
            .core
            .gen_range_u64(resp_faults.min_latency_ms, resp_faults.max_latency_ms);
        SimRuntime::sleep(Duration::from_millis(resp_delay)).await;

        let post_faults = self.current_faults();
        if self.should_inject(post_faults.drop_rate_ppm) {
            let mut state = lock_unpoisoned(&self.inner.state);
            state.metrics.dropped = state.metrics.dropped.saturating_add(1);
            return Err(DBError::StorageError(
                "sim network dropped response".to_string(),
            ));
        }
        if self.should_inject(post_faults.corrupt_rate_ppm) {
            return Err(self.corrupt_and_decode(&mut encoded_resp, post_faults.max_frame_bytes));
        }

        let decoded_resp = decode_frame(&encoded_resp, post_faults.max_frame_bytes)?;
        if decoded_resp.flags == FLAG_ERR {
            return Err(DBError::StorageError(
                String::from_utf8_lossy(&decoded_resp.payload).into_owned(),
            ));
        }

        {
            let mut state = lock_unpoisoned(&self.inner.state);
            state.metrics.delivered = state.metrics.delivered.saturating_add(1);
        }
        Ok(decoded_resp.payload)
    }

    pub async fn forward_to_leader(
        &self,
        from_node: u64,
        to_node: u64,
        req: &ForwardRequest,
    ) -> Result<ForwardResponse, DBError> {
        let payload = bincode::serialize(req)
            .map_err(|e| DBError::StorageError(format!("sim forward encode failed: {e}")))?;
        let resp_bytes = self
            .send_rpc_frame(from_node, to_node, RpcOp::Forward, payload)
            .await?;
        bincode::deserialize::<ForwardResponse>(&resp_bytes)
            .map_err(|e| DBError::StorageError(format!("sim forward decode failed: {e}")))
    }

    async fn send_typed_rpc<Req, Resp, E>(
        &self,
        from_node: u64,
        to_node: u64,
        op: RpcOp,
        rpc: &Req,
    ) -> Result<Resp, RPCError<u64, BasicNode, RaftError<u64, E>>>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
        E: std::error::Error + DeserializeOwned,
    {
        let payload =
            bincode::serialize(rpc).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let resp_bytes = self
            .send_rpc_frame(from_node, to_node, op, payload)
            .await
            .map_err(|e| {
                RPCError::Network(NetworkError::new(&std::io::Error::other(e.to_string())))
            })?;
        bincode::deserialize::<Resp>(&resp_bytes)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))
    }
}

async fn dispatch_frame(endpoint: &SimEndpoint, op: RpcOp, payload: &[u8]) -> (u8, Vec<u8>) {
    match op {
        RpcOp::AppendEntries => {
            let req = match bincode::deserialize::<AppendEntriesRequest<SimRaftTypeConfig>>(payload)
            {
                Ok(req) => req,
                Err(err) => return (FLAG_ERR, err.to_string().into_bytes()),
            };
            encode_bincode_result(endpoint.raft.append_entries(req).await)
        }
        RpcOp::Vote => {
            let req = match bincode::deserialize::<VoteRequest<u64>>(payload) {
                Ok(req) => req,
                Err(err) => return (FLAG_ERR, err.to_string().into_bytes()),
            };
            encode_bincode_result(endpoint.raft.vote(req).await)
        }
        RpcOp::InstallSnapshot => {
            let req =
                match bincode::deserialize::<InstallSnapshotRequest<SimRaftTypeConfig>>(payload) {
                    Ok(req) => req,
                    Err(err) => return (FLAG_ERR, err.to_string().into_bytes()),
                };
            encode_bincode_result(endpoint.raft.install_snapshot(req).await)
        }
        RpcOp::Forward => {
            let req = match bincode::deserialize::<ForwardRequest>(payload) {
                Ok(req) => req,
                Err(err) => return (FLAG_ERR, err.to_string().into_bytes()),
            };
            let resp = (endpoint.forward_handler)(req).await;
            match bincode::serialize(&resp) {
                Ok(bytes) => (FLAG_OK, bytes),
                Err(err) => (FLAG_ERR, err.to_string().into_bytes()),
            }
        }
    }
}

fn encode_bincode_result<T, E>(result: Result<T, E>) -> (u8, Vec<u8>)
where
    T: Serialize,
    E: std::fmt::Display,
{
    match result {
        Ok(value) => match bincode::serialize(&value) {
            Ok(bytes) => (FLAG_OK, bytes),
            Err(err) => (FLAG_ERR, err.to_string().into_bytes()),
        },
        Err(err) => (FLAG_ERR, err.to_string().into_bytes()),
    }
}

#[derive(Clone)]
pub struct SimNodeNetworkFactory {
    network: SimNetwork,
    from_node: u64,
}

impl RaftNetworkFactory<SimRaftTypeConfig> for SimNodeNetworkFactory {
    type Network = SimNetworkClient;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        SimNetworkClient {
            network: self.network.clone(),
            from_node: self.from_node,
            target,
        }
    }
}

impl RaftNetworkFactory<SimRaftTypeConfig> for SimNetwork {
    type Network = SimNetworkClient;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        SimNetworkClient {
            network: self.clone(),
            from_node: 0,
            target,
        }
    }
}

pub struct SimNetworkClient {
    network: SimNetwork,
    from_node: u64,
    target: u64,
}

impl RaftNetwork<SimRaftTypeConfig> for SimNetworkClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<SimRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.network
            .send_typed_rpc(self.from_node, self.target, RpcOp::AppendEntries, &rpc)
            .await
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<SimRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        self.network
            .send_typed_rpc(self.from_node, self.target, RpcOp::InstallSnapshot, &rpc)
            .await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.network
            .send_typed_rpc(self.from_node, self.target, RpcOp::Vote, &rpc)
            .await
    }
}

impl RaftRpcTransport for SimNetwork {
    fn send_frame<'a>(
        &'a self,
        addr: &'a str,
        op: RpcOp,
        payload: Vec<u8>,
    ) -> RpcFuture<'a, Result<Vec<u8>, DBError>> {
        Box::pin(async move {
            let to_node = parse_sim_node_addr(addr).ok_or_else(|| {
                DBError::StorageError(format!("invalid sim node address: {addr}"))
            })?;
            self.send_rpc_frame(0, to_node, op, payload).await
        })
    }
}
