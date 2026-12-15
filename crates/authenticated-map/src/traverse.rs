//! Streaming authenticated tree traversal for maintenance. No visited-node or
//! per-object RAM map: strictly increasing radix bits bound the DFS stack.
use crate::{
    format::{self, Node},
    *,
};
use cognivium_common::ResourceBudget;

pub type LeafVisitor<'a> = dyn FnMut(&MapKey, &[u8]) -> Result<(), MapError> + 'a;

#[derive(Clone, Copy)]
struct Frame {
    digest: NodeDigest,
    last_bit: Option<u16>,
    mask: MapKey,
    bits: MapKey,
}

/// Checks every reachable hash, encoding, depth and leaf route before exposing
/// its borrowed value. Root freshness and the total maintenance budget belong
/// to the host; a completed traversal does not establish any user permission.
pub fn visit_tree(
    root: NodeDigest,
    source: &dyn NodeSource,
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
    visitor: &mut LeafVisitor<'_>,
) -> Result<u64, MapError> {
    work.check_deadline().map_err(budget_error)?;
    let _ownership = ownership(memory)?;
    if root == empty_root() {
        return Ok(0);
    }
    let mut stack = Vec::new();
    stack
        .try_reserve_exact(MAXIMUM_PROOF_NODES)
        .map_err(|_| MapError::MemoryBudgetExceeded)?;
    stack.push(Frame {
        digest: root,
        last_bit: None,
        mask: [0; 32],
        bits: [0; 32],
    });
    let mut leaves = 0_u64;
    while let Some(frame) = stack.pop() {
        work.consume_candidates(1).map_err(budget_error)?;
        work.ensure_io(43).map_err(budget_error)?;
        let maximum = MAXIMUM_NODE_BYTES
            .min(usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX));
        let mut visits = 0_u32;
        let mut callback_error = None;
        source.visit_node(&frame.digest, maximum, work.deadline(), &mut |raw| {
            visits = visits.saturating_add(1);
            let result = (|| {
                if visits != 1 || raw.len() > maximum {
                    return Err(MapError::BoundaryExceeded);
                }
                work.consume_io(raw.len() as u64).map_err(budget_error)?;
                if format::hash(raw) != frame.digest {
                    return Err(MapError::InvalidNode);
                }
                match format::decode(raw)? {
                    Node::Branch(branch) => {
                        if frame.last_bit.is_some_and(|old| branch.bit <= old)
                            || stack.len() + 2 > MAXIMUM_PROOF_NODES
                        {
                            return Err(MapError::InvalidProof);
                        }
                        let index = usize::from(branch.bit / 8);
                        let bit = 0x80 >> (branch.bit % 8);
                        let mut left = Frame {
                            digest: branch.left,
                            last_bit: Some(branch.bit),
                            ..frame
                        };
                        left.mask[index] |= bit;
                        left.bits[index] &= !bit;
                        let mut right = Frame {
                            digest: branch.right,
                            ..left
                        };
                        right.bits[index] |= bit;
                        stack.push(right);
                        stack.push(left);
                    }
                    Node::Leaf { key, value } => {
                        if (0..32).any(|i| key[i] & frame.mask[i] != frame.bits[i]) {
                            return Err(MapError::InvalidProof);
                        }
                        visitor(&key, value)?;
                        leaves = leaves.checked_add(1).ok_or(MapError::BoundaryExceeded)?;
                    }
                }
                work.check_deadline().map_err(budget_error)
            })();
            if let Err(error) = result {
                callback_error = Some(error);
            }
            result
        })?;
        if let Some(error) = callback_error {
            return Err(error);
        }
        if visits != 1 {
            return Err(MapError::SourceUnavailable);
        }
        work.check_deadline().map_err(budget_error)?;
    }
    Ok(leaves)
}
