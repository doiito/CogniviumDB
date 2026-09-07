#![forbid(unsafe_code)]

use cognivium_common::Result;
use cognivium_types::{CommitSeq, ResourceId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mutation {
    pub resource_id: ResourceId,
    pub type_url: String,
    pub schema_version: u32,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MutationBatch {
    pub mutations: Vec<Mutation>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct CommitReceipt {
    pub commit_seq: CommitSeq,
    pub durable_lsn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub commit_seq: CommitSeq,
    pub manifest_digest: cognivium_common::Digest,
}

pub trait SnapshotReader: Send + Sync {
    fn get(&self, id: &ResourceId) -> Result<Option<Vec<u8>>>;
    fn scan_type(&self, type_url: &str) -> Result<Vec<(ResourceId, Vec<u8>)>>;
}

pub trait PreparedWrite: Send {
    fn mutation_count(&self) -> usize;
}

pub trait StorageEngine: Send + Sync {
    fn snapshot(&self, seq: CommitSeq) -> Result<Box<dyn SnapshotReader>>;
    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>>;
    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()>;
    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint>;
}
