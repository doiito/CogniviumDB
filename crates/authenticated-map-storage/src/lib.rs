#![forbid(unsafe_code)]

//! Content-addressed node points and prepared mutations. This adapter neither
//! selects a current security root nor commits a transaction. The caller owns
//! the WAL coordinator, root activation and authentication of request context.

use cognivium_authenticated_map::{
    BatchNodeVisitor, MAXIMUM_BATCH_KEYS, MAXIMUM_NODE_BYTES, MapError, NodeDigest, NodeSource,
    NodeVisitor, PreparedUpdate,
};
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{Deadline, MemoryReservation, ResourceBudget, SharedMemoryBudget};
use cognivium_storage_api::{
    Mutation, MutationBatch, MutationOperation, PointBatchOptions, SnapshotReader,
};
use cognivium_types::{CommitSeq, ResourceId};

pub const NODE_TYPE_URL: &str = "cognivium.security.authenticated-node.v1";
pub const MUTATION_SHAPE_BYTES: usize = 256 * 1024;

pub fn node_id(digest: &NodeDigest) -> ResourceId {
    let mut id = String::with_capacity(90);
    id.push_str("system:security-node:1:");
    for byte in digest {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        id.push(char::from(HEX[usize::from(byte >> 4)]));
        id.push(char::from(HEX[usize::from(byte & 15)]));
    }
    ResourceId::parse(id).expect("fixed-size content-addressed system key")
}

/// The host supplies the observed head of this pinned snapshot. Hash and path
/// authentication are performed by the kernel before decoding/following links.
pub struct SnapshotNodeSource<'a> {
    snapshot: &'a dyn SnapshotReader,
    head: CommitSeq,
    observer: Option<ReadOperationObserver>,
}

impl std::fmt::Debug for SnapshotNodeSource<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotNodeSource")
            .field("head", &self.head)
            .finish_non_exhaustive()
    }
}

impl<'a> SnapshotNodeSource<'a> {
    pub fn new(
        snapshot: &'a dyn SnapshotReader,
        head: CommitSeq,
        observer: Option<ReadOperationObserver>,
    ) -> Self {
        Self {
            snapshot,
            head,
            observer,
        }
    }
}

impl NodeSource for SnapshotNodeSource<'_> {
    fn visit_node(
        &self,
        digest: &NodeDigest,
        maximum_bytes: usize,
        deadline: Deadline,
        visitor: &mut NodeVisitor<'_>,
    ) -> Result<(), MapError> {
        deadline.check().map_err(storage_error)?;
        if self.head.0 == 0 || maximum_bytes == 0 || maximum_bytes > MAXIMUM_NODE_BYTES {
            return Err(MapError::BoundaryExceeded);
        }
        let id = node_id(digest);
        let row = self
            .snapshot
            .get_row_with_payload_limit(
                &id,
                maximum_bytes,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: self.observer.clone(),
                },
            )
            .map_err(storage_error)?
            .ok_or(MapError::SourceUnavailable)?;
        if row.resource_id != id
            || row.type_url != NODE_TYPE_URL
            || row.schema_version != 1
            || row.commit_seq.0 == 0
            || row.commit_seq > self.head
            || row.payload.len() > maximum_bytes
        {
            return Err(MapError::InvalidNode);
        }
        deadline.check().map_err(storage_error)?;
        visitor(&row.payload)?;
        deadline.check().map_err(storage_error)
    }

    fn visit_nodes(
        &self,
        digests: &[NodeDigest],
        maximum_node_bytes: usize,
        maximum_total_bytes: usize,
        deadline: Deadline,
        visitor: &mut BatchNodeVisitor<'_>,
    ) -> Result<(), MapError> {
        if digests.is_empty()
            || digests.len() > MAXIMUM_BATCH_KEYS
            || maximum_node_bytes == 0
            || maximum_node_bytes > MAXIMUM_NODE_BYTES
            || maximum_total_bytes == 0
        {
            return Err(MapError::BoundaryExceeded);
        }
        deadline.check().map_err(storage_error)?;
        let mut ids = Vec::new();
        ids.try_reserve_exact(digests.len())
            .map_err(|_| MapError::MemoryBudgetExceeded)?;
        ids.extend(digests.iter().map(node_id));
        let rows = self
            .snapshot
            .get_rows_with_payload_limits(
                &ids,
                maximum_node_bytes,
                maximum_total_bytes,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: self.observer.clone(),
                },
            )
            .map_err(storage_error)?;
        if rows.len() != ids.len() {
            return Err(MapError::SourceUnavailable);
        }
        let mut total = 0_usize;
        for (row, id) in rows.iter().zip(&ids) {
            let row = row.as_ref().ok_or(MapError::SourceUnavailable)?;
            total = total
                .checked_add(row.payload.len())
                .ok_or(MapError::BoundaryExceeded)?;
            if row.resource_id != *id
                || row.type_url != NODE_TYPE_URL
                || row.schema_version != 1
                || row.commit_seq.0 == 0
                || row.commit_seq > self.head
                || row.payload.len() > maximum_node_bytes
                || total > maximum_total_bytes
            {
                return Err(MapError::InvalidNode);
            }
        }
        deadline.check().map_err(storage_error)?;
        for (index, row) in rows.iter().enumerate() {
            visitor(index, &row.as_ref().expect("validated batch row").payload)?;
        }
        deadline.check().map_err(storage_error)
    }
}

/// Holds the allocations for node MutationBatch until Storage has prepared
/// its own publication capability. Never use a cloned batch without a new
/// owner; a combined native batch must account for its additional allocations.
pub struct PreparedNodeBatch {
    batch: MutationBatch,
    _ownership: MemoryReservation,
}

impl std::fmt::Debug for PreparedNodeBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedNodeBatch")
            .field("nodes", &self.batch.mutations.len())
            .finish_non_exhaustive()
    }
}

impl PreparedNodeBatch {
    pub fn new(
        update: &PreparedUpdate,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<Self, MapError> {
        work.check_deadline().map_err(storage_error)?;
        let ownership = memory
            .reserve(MUTATION_SHAPE_BYTES)
            .map_err(|_| MapError::MemoryBudgetExceeded)?;
        let mut batch = MutationBatch::default();
        batch
            .mutations
            .try_reserve_exact(update.nodes().len())
            .map_err(|_| MapError::MemoryBudgetExceeded)?;
        for node in update.nodes() {
            work.consume_candidates(1).map_err(storage_error)?;
            batch.mutations.push(Mutation {
                resource_id: node_id(&node.digest()),
                type_url: NODE_TYPE_URL.into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: node.bytes().to_vec(),
            });
        }
        work.check_deadline().map_err(storage_error)?;
        Ok(Self {
            batch,
            _ownership: ownership,
        })
    }

    pub fn batch(&self) -> &MutationBatch {
        &self.batch
    }
}

fn storage_error(error: cognivium_common::StableError) -> MapError {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" | "IO_OPERATION_DEADLINE" | "IO_ADMISSION_TIMEOUT" => {
            MapError::DeadlineExceeded
        }
        "UNSUPPORTED_STORAGE_OPERATION" => MapError::Unsupported,
        "MEMORY_BUDGET_EXCEEDED" => MapError::MemoryBudgetExceeded,
        "BUDGET_EXCEEDED"
        | "IO_OPERATION_LIMIT"
        | "IO_REQUEST_LIMIT"
        | "IO_QUEUE_FULL"
        | "IO_TICKET_EXHAUSTED"
        | "IO_OPERATION_BUSY" => MapError::WorkBudgetExceeded,
        "STORAGE_LIMIT" => MapError::BoundaryExceeded,
        _ if error.retryable => MapError::WorkBudgetExceeded,
        _ => MapError::SourceUnavailable,
    }
}

#[cfg(test)]
mod tests;
