#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

//! Immutable authenticated values under a caller-supplied trusted root. This
//! kernel does not authenticate users or establish which root is current.
//! A security adapter must obtain and fence the current independent authority.

use cognivium_common::{Deadline, SharedMemoryBudget};

mod batch;
mod format;
mod proof;
mod traverse;
mod update;
pub use batch::AuthenticatedValues;
pub use traverse::{LeafVisitor, visit_tree};

pub use proof::AuthenticatedProof;
pub use update::{EncodedNode, PreparedUpdate};

pub type NodeDigest = [u8; 32];
pub type MapKey = [u8; 32];
pub const MAXIMUM_VALUE_BYTES: usize = 16 * 1024;
pub const MAXIMUM_NODE_BYTES: usize = 43 + MAXIMUM_VALUE_BYTES;
pub const MAXIMUM_PROOF_NODES: usize = 257;
pub const MAXIMUM_PROOF_BYTES: usize = 256 * 75 + MAXIMUM_NODE_BYTES;
pub const MAXIMUM_BATCH_KEYS: usize = 4096;
pub const OWNED_SHAPE_BYTES: usize = 128 * 1024;

pub fn empty_root() -> NodeDigest {
    *blake3::hash(b"cognivium.authenticated-map.empty.v1\0").as_bytes()
}

/// Validates one complete canonical encoding before hashing it.
pub fn encoded_node_digest(bytes: &[u8]) -> Result<NodeDigest, MapError> {
    format::decode(bytes)?;
    Ok(format::hash(bytes))
}

pub type NodeVisitor<'a> = dyn FnMut(&[u8]) -> Result<(), MapError> + 'a;
pub type BatchNodeVisitor<'a> = dyn FnMut(usize, &[u8]) -> Result<(), MapError> + 'a;

/// One bounded borrowed node. Implementations must enforce maximum before
/// materialization, honor the same deadline and invoke the visitor once.
/// No implicit fallback to an unbounded storage read is permitted.
pub trait NodeSource: Send + Sync {
    fn visit_node(
        &self,
        _digest: &NodeDigest,
        _maximum_bytes: usize,
        _deadline: Deadline,
        _visitor: &mut NodeVisitor<'_>,
    ) -> Result<(), MapError> {
        Err(MapError::Unsupported)
    }

    /// Visits one bounded node for every digest, in exact input order.
    /// Implementations must reject a per-node or cumulative byte boundary
    /// before owned payload materialization. There is deliberately no
    /// single-point fallback because that would preserve physical I/O
    /// amplification while pretending to provide batch admission.
    fn visit_nodes(
        &self,
        _digests: &[NodeDigest],
        _maximum_node_bytes: usize,
        _maximum_total_bytes: usize,
        _deadline: Deadline,
        _visitor: &mut BatchNodeVisitor<'_>,
    ) -> Result<(), MapError> {
        Err(MapError::Unsupported)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MapError {
    InvalidNode,
    InvalidProof,
    BoundaryExceeded,
    MemoryBudgetExceeded,
    WorkBudgetExceeded,
    DeadlineExceeded,
    SourceUnavailable,
    Unsupported,
}

impl std::fmt::Display for MapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidNode => "authenticated map node is invalid",
            Self::InvalidProof => "authenticated map proof does not match its root or path",
            Self::BoundaryExceeded => "authenticated map byte or node boundary exceeded",
            Self::MemoryBudgetExceeded => "authenticated map shared memory budget exhausted",
            Self::WorkBudgetExceeded => "authenticated map shared work or read budget exhausted",
            Self::DeadlineExceeded => "authenticated map absolute deadline exceeded",
            Self::SourceUnavailable => "authenticated map node source is unavailable",
            Self::Unsupported => "authenticated map source lacks bounded node reads",
        })
    }
}

impl std::error::Error for MapError {}

fn budget_error(error: cognivium_common::StableError) -> MapError {
    if error.code == "DEADLINE_EXCEEDED" {
        MapError::DeadlineExceeded
    } else {
        MapError::WorkBudgetExceeded
    }
}

fn ownership(memory: &SharedMemoryBudget) -> Result<cognivium_common::MemoryReservation, MapError> {
    memory
        .reserve(OWNED_SHAPE_BYTES)
        .map_err(|_| MapError::MemoryBudgetExceeded)
}

#[cfg(test)]
mod tests;
