use crate::{
    format::{self, Branch, Node},
    *,
};
use cognivium_common::{MemoryReservation, ResourceBudget, SharedMemoryBudget};

pub struct EncodedNode {
    digest: NodeDigest,
    bytes: Vec<u8>,
}

impl EncodedNode {
    pub fn digest(&self) -> NodeDigest {
        self.digest
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl std::fmt::Debug for EncodedNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodedNode")
            .field("bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

/// New content-addressed nodes in child-before-parent order. Publication is
/// the outer transaction coordinator's responsibility, never this kernel's.
pub struct PreparedUpdate {
    previous_root: NodeDigest,
    key: MapKey,
    root: NodeDigest,
    nodes: Vec<EncodedNode>,
    _ownership: MemoryReservation,
}

impl std::fmt::Debug for PreparedUpdate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedUpdate")
            .field("nodes", &self.nodes.len())
            .finish_non_exhaustive()
    }
}

impl PreparedUpdate {
    pub fn root(&self) -> NodeDigest {
        self.root
    }
    pub fn previous_root(&self) -> NodeDigest {
        self.previous_root
    }
    pub fn key(&self) -> MapKey {
        self.key
    }
    pub fn nodes(&self) -> &[EncodedNode] {
        &self.nodes
    }

    fn append(&mut self, bytes: Vec<u8>) -> Result<NodeDigest, MapError> {
        let digest = encoded_node_digest(&bytes)?;
        if !format::valid_child(&digest) {
            return Err(MapError::InvalidNode);
        }
        self.nodes.push(EncodedNode { digest, bytes });
        Ok(digest)
    }
}

impl AuthenticatedProof {
    pub fn prepare_update(
        &self,
        value: &[u8],
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<PreparedUpdate, MapError> {
        if value.len() > MAXIMUM_VALUE_BYTES {
            return Err(MapError::BoundaryExceeded);
        }
        work.consume_candidates(1).map_err(budget_error)?;
        let ownership = ownership(memory)?;
        let mut update = PreparedUpdate {
            previous_root: self.root,
            key: self.key,
            root: self.root,
            nodes: Vec::new(),
            _ownership: ownership,
        };
        if self.value() == Some(value) {
            work.check_deadline().map_err(budget_error)?;
            return Ok(update);
        }
        let mut next = update.append(format::leaf(&self.key, value))?;
        let mut ancestors = self.nodes.len().saturating_sub(1);
        if let Some(raw) = self.nodes.last() {
            let Node::Leaf { key: old_key, .. } = format::decode(raw)? else {
                return Err(MapError::InvalidProof);
            };
            if let Some(bit) = format::first_difference(&old_key, &self.key) {
                ancestors = self.nodes[..ancestors].iter().position(|raw| {
                    matches!(format::decode(raw), Ok(Node::Branch(branch)) if branch.bit > bit)
                }).unwrap_or(ancestors);
                let old_subtree = format::hash(&self.nodes[ancestors]);
                let (left, right) = if format::bit_is_set(&self.key, bit) {
                    (old_subtree, next)
                } else {
                    (next, old_subtree)
                };
                work.consume_candidates(1).map_err(budget_error)?;
                next = update.append(format::branch(Branch { bit, left, right }))?;
            }
        }
        for raw in self.nodes[..ancestors].iter().rev() {
            let Node::Branch(branch) = format::decode(raw)? else {
                return Err(MapError::InvalidProof);
            };
            work.consume_candidates(1).map_err(budget_error)?;
            next = update.append(format::branch(branch.replace(&self.key, next)))?;
        }
        if update.nodes.len() > MAXIMUM_PROOF_NODES
            || update.nodes.iter().map(|n| n.bytes.len()).sum::<usize>() > MAXIMUM_PROOF_BYTES
        {
            return Err(MapError::BoundaryExceeded);
        }
        work.check_deadline().map_err(budget_error)?;
        update.root = next;
        Ok(update)
    }
}
