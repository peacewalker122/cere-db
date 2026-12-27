use std::io::Cursor;
use std::sync::Arc;

use openraft::{BasicNode, LogId, StoredMembership};
use serde::{Deserialize, Serialize};

use crate::error::DBError;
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

impl RaftSqlResponse {
    pub(crate) fn into_single_batch_result(self, op: &str) -> Result<QueryResult, DBError> {
        match self {
            Self::Batch(mut results) => results
                .pop()
                .unwrap_or_else(|| Err(format!("{op} execution returned no result")))
                .map_err(DBError::StorageError),
            other => Err(DBError::StorageError(format!(
                "unexpected raft response for {op}: {other:?}"
            ))),
        }
    }

    pub(crate) fn into_txn_results(self) -> Result<Vec<QueryResult>, DBError> {
        match self {
            Self::TxnOk(results) => Ok(results),
            Self::TxnErr(msg) => Err(DBError::StorageError(msg)),
            other => Err(DBError::StorageError(format!(
                "unexpected raft response for AtomicTxn: {other:?}"
            ))),
        }
    }

    pub(crate) fn into_binary_append_count(self) -> Result<usize, DBError> {
        match self {
            Self::BinaryAppendOk(count) => Ok(count),
            Self::TxnErr(msg) => Err(DBError::StorageError(msg)),
            other => Err(DBError::StorageError(format!(
                "unexpected raft response for BinaryAppend: {other:?}"
            ))),
        }
    }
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

impl ForwardResponse {
    pub(crate) fn into_write_response(self, op: &str) -> Result<RaftSqlResponse, DBError> {
        match self {
            Self::WriteOk(resp) => Ok(resp),
            Self::Err(msg) => Err(DBError::StorageError(msg)),
            Self::NotLeader { leader_id, .. } => Err(DBError::StorageError(format!(
                "forwarded {op} reached non-leader; leader={leader_id:?}"
            ))),
            other => Err(DBError::StorageError(format!(
                "unexpected response for forwarded {op}: {other:?}"
            ))),
        }
    }

    pub(crate) fn into_read_result(self) -> Result<QueryResult, DBError> {
        match self {
            Self::ReadOk(qr) => Ok(qr),
            Self::Err(msg) => Err(DBError::StorageError(msg)),
            Self::NotLeader { leader_id, .. } => Err(DBError::StorageError(format!(
                "forwarded read reached non-leader; leader={leader_id:?}"
            ))),
            other => Err(DBError::StorageError(format!(
                "unexpected response for forwarded read: {other:?}"
            ))),
        }
    }

    pub(crate) fn into_binary_fetch(self) -> Result<Vec<BinaryRow>, DBError> {
        match self {
            Self::BinaryFetchOk(rows) => Ok(rows),
            Self::Err(msg) => Err(DBError::StorageError(msg)),
            Self::NotLeader { leader_id, .. } => Err(DBError::StorageError(format!(
                "forwarded binary fetch reached non-leader; leader={leader_id:?}"
            ))),
            other => Err(DBError::StorageError(format!(
                "unexpected response for forwarded binary fetch: {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedRaftMeta {
    pub last_applied: Option<LogId<u64>>,
    pub last_membership: StoredMembership<u64, BasicNode>,
}
