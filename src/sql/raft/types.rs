use std::io::Cursor;
use std::sync::Arc;

use openraft::{BasicNode, LogId, StoredMembership};
use serde::{Deserialize, Serialize};

use crate::sql::executor::QueryResult;
use crate::sql::types::{BinaryAppendBatch, BinaryIndexFetch, BinaryRow};

mod serde_arc {
    use std::sync::Arc;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<T: Serialize, S: Serializer>(val: &Arc<T>, s: S) -> Result<S::Ok, S::Error> {
        T::serialize(val.as_ref(), s)
    }

    pub fn deserialize<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Arc<T>, D::Error> {
        T::deserialize(d).map(Arc::new)
    }
}

openraft::declare_raft_types!(
    pub SqlRaftTypeConfig:
        D = RaftSqlRequest,
        R = RaftSqlResponse,
        NodeId = u64,
        Node = BasicNode,
        SnapshotData = Cursor<Vec<u8>>,
);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RaftSqlRequest {
    AtomicTxn {
        #[serde(with = "serde_arc")]
        statements: Arc<Vec<String>>,
    },
    IndependentBatch {
        #[serde(with = "serde_arc")]
        statements: Arc<Vec<String>>,
    },
    BinaryAppend(#[serde(with = "serde_arc")] Arc<BinaryAppendBatch>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RaftSqlResponse {
    TxnOk(Vec<QueryResult>),
    TxnErr(String),
    Batch(Vec<Result<QueryResult, String>>),
    BinaryAppendOk(usize),
    Noop,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadConsistency {
    #[default]
    Linearizable,
    LocalStale,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForwardRequest {
    pub hops: u8,
    pub payload: ForwardPayload,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ForwardPayload {
    Write(RaftSqlRequest),
    LinearizableRead { sql: String },
    BinaryFetch(BinaryIndexFetch),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ForwardResponse {
    WriteOk(RaftSqlResponse),
    ReadOk(QueryResult),
    BinaryFetchOk(Vec<BinaryRow>),
    Err(String),
    NotLeader {
        leader_id: Option<u64>,
        leader_addr: Option<String>,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedRaftMeta {
    pub last_applied: Option<LogId<u64>>,
    pub last_membership: StoredMembership<u64, BasicNode>,
}
