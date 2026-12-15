use cognivium_common::{MemoryReservation, ResourceBudget, SharedMemoryBudget};

use crate::{
    format::{self, Node},
    *,
};

/// Immutable, authenticated membership/absence proof. The allocation token
/// survives every borrowed value. Root freshness belongs to the outer caller.
pub struct AuthenticatedProof {
    pub(super) root: NodeDigest,
    pub(super) key: MapKey,
    pub(super) nodes: Vec<Vec<u8>>,
    _ownership: MemoryReservation,
}

impl std::fmt::Debug for AuthenticatedProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthenticatedProof")
            .field("nodes", &self.nodes.len())
            .finish_non_exhaustive()
    }
}

struct Path {
    expected: NodeDigest,
    previous_bit: Option<u16>,
    terminal: bool,
    bytes: usize,
}

impl Path {
    fn append(&mut self, raw: &[u8], key: &MapKey) -> Result<(), MapError> {
        self.bytes = self
            .bytes
            .checked_add(raw.len())
            .ok_or(MapError::BoundaryExceeded)?;
        if self.terminal || self.bytes > MAXIMUM_PROOF_BYTES {
            return Err(MapError::InvalidProof);
        }
        if format::hash(raw) != self.expected {
            return Err(MapError::InvalidProof);
        }
        match format::decode(raw)? {
            Node::Branch(branch) => {
                if self.previous_bit.is_some_and(|bit| branch.bit <= bit) {
                    return Err(MapError::InvalidProof);
                }
                self.previous_bit = Some(branch.bit);
                self.expected = branch.child(key);
            }
            Node::Leaf { .. } => self.terminal = true,
        }
        Ok(())
    }
}

impl AuthenticatedProof {
    pub fn from_nodes(
        root: NodeDigest,
        key: MapKey,
        nodes: &[Vec<u8>],
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<Self, MapError> {
        work.check_deadline().map_err(budget_error)?;
        if nodes.len() > MAXIMUM_PROOF_NODES {
            return Err(MapError::BoundaryExceeded);
        }
        let ownership = ownership(memory)?;
        let mut proof = Self {
            root,
            key,
            nodes: Vec::new(),
            _ownership: ownership,
        };
        if root == empty_root() {
            if !nodes.is_empty() {
                return Err(MapError::InvalidProof);
            }
            work.check_deadline().map_err(budget_error)?;
            return Ok(proof);
        }
        let mut path = Path {
            expected: root,
            previous_bit: None,
            terminal: false,
            bytes: 0,
        };
        for raw in nodes {
            if raw.len() > MAXIMUM_NODE_BYTES {
                return Err(MapError::BoundaryExceeded);
            }
            work.consume_candidates(1).map_err(budget_error)?;
            path.append(raw, &key)?;
            proof.nodes.push(raw.clone());
        }
        proof.finish(path, work)?;
        Ok(proof)
    }

    pub fn load(
        root: NodeDigest,
        key: MapKey,
        source: &dyn NodeSource,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<Self, MapError> {
        work.check_deadline().map_err(budget_error)?;
        let ownership = ownership(memory)?;
        let mut proof = Self {
            root,
            key,
            nodes: Vec::new(),
            _ownership: ownership,
        };
        if root == empty_root() {
            work.check_deadline().map_err(budget_error)?;
            return Ok(proof);
        }
        let mut path = Path {
            expected: root,
            previous_bit: None,
            terminal: false,
            bytes: 0,
        };
        while !path.terminal {
            if proof.nodes.len() >= MAXIMUM_PROOF_NODES {
                return Err(MapError::BoundaryExceeded);
            }
            work.consume_candidates(1).map_err(budget_error)?;
            work.ensure_io(43).map_err(budget_error)?;
            let maximum = MAXIMUM_NODE_BYTES
                .min(usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX));
            let expected = path.expected;
            let mut visits = 0_u32;
            let mut callback_error = None;
            source.visit_node(&expected, maximum, work.deadline(), &mut |raw| {
                visits = visits.saturating_add(1);
                let result = (|| {
                    if visits != 1 {
                        return Err(MapError::InvalidProof);
                    }
                    if raw.len() > maximum {
                        return Err(MapError::BoundaryExceeded);
                    }
                    work.consume_io(raw.len() as u64).map_err(budget_error)?;
                    path.append(raw, &key)?;
                    proof.nodes.push(raw.to_vec());
                    Ok(())
                })();
                if let Err(error) = result {
                    callback_error = Some(error);
                }
                result
            })?;
            if let Some(error) = callback_error {
                return Err(error);
            }
            if visits == 0 {
                return Err(MapError::SourceUnavailable);
            }
            work.check_deadline().map_err(budget_error)?;
        }
        proof.finish(path, work)?;
        Ok(proof)
    }

    fn finish(&self, path: Path, work: &ResourceBudget) -> Result<(), MapError> {
        if !path.terminal {
            return Err(MapError::InvalidProof);
        }
        let Some(raw) = self.nodes.last() else {
            return Err(MapError::InvalidProof);
        };
        let Node::Leaf { key: leaf, .. } = format::decode(raw)? else {
            return Err(MapError::InvalidProof);
        };
        for raw in &self.nodes[..self.nodes.len() - 1] {
            let Node::Branch(branch) = format::decode(raw)? else {
                return Err(MapError::InvalidProof);
            };
            if format::bit_is_set(&leaf, branch.bit) != format::bit_is_set(&self.key, branch.bit) {
                return Err(MapError::InvalidProof);
            }
        }
        work.check_deadline().map_err(budget_error)
    }

    pub fn root(&self) -> NodeDigest {
        self.root
    }
    pub fn key(&self) -> MapKey {
        self.key
    }
    pub fn nodes(&self) -> &[Vec<u8>] {
        &self.nodes
    }
    pub fn value(&self) -> Option<&[u8]> {
        match self.nodes.last().and_then(|raw| format::decode(raw).ok()) {
            Some(Node::Leaf { key, value }) if key == self.key => Some(value),
            _ => None,
        }
    }
}
