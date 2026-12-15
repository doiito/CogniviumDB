use super::super::{
    PointRouteChild, PointRouteKey, PointRouteNode, PointRouteNodeEntry, PointRouteNodeKind,
    corrupt, limit,
};
use cognivium_common::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct NodeLocator {
    pub(super) offset: u64,
    pub(super) bytes: u32,
    pub(super) level: u16,
    pub(super) crc32: u32,
}

#[derive(Debug)]
pub(super) struct NodeTask {
    pub(super) locator: NodeLocator,
    pub(super) candidate_range: Range<usize>,
    pub(super) fence: Option<NodeFence>,
}

pub(super) const TASK_INLINE_BYTES: u64 = 192;
const _: () = assert!(std::mem::size_of::<NodeTask>() <= TASK_INLINE_BYTES as usize);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NodeFence {
    first_key: PointRouteKey,
    last_key: PointRouteKey,
    entry_count: u32,
}

pub(super) fn enqueue_children(
    node: &PointRouteNode,
    parent: NodeLocator,
    keys: &[PointRouteKey],
    range: Range<usize>,
    pending: &mut BTreeMap<u64, NodeTask>,
    visited: &BTreeSet<u64>,
    maximum_frontier: u64,
) -> Result<()> {
    visit_child_runs(node, parent, keys, range, |run| {
        if visited.contains(&run.locator.offset) || pending.contains_key(&run.locator.offset) {
            return Err(corrupt("point-route child is referenced more than once"));
        }
        if pending.len() as u64 >= maximum_frontier {
            return Err(corrupt(
                "point-route frontier exceeds its declared leaf count",
            ));
        }
        pending.insert(
            run.locator.offset,
            NodeTask {
                locator: run.locator,
                candidate_range: run.candidate_range,
                fence: Some(NodeFence {
                    first_key: run.child.first_key.clone(),
                    last_key: run.child.last_key.clone(),
                    entry_count: run.child.entry_count,
                }),
            },
        );
        Ok(())
    })
}

#[derive(Debug)]
struct BorrowedTask<'a> {
    locator: NodeLocator,
    candidate_range: Range<usize>,
    child: &'a PointRouteChild,
}

fn visit_child_runs<'a>(
    node: &'a PointRouteNode,
    parent: NodeLocator,
    keys: &[PointRouteKey],
    range: Range<usize>,
    mut visitor: impl FnMut(BorrowedTask<'a>) -> Result<()>,
) -> Result<()> {
    let mut active = None::<BorrowedTask<'a>>;
    for index in range {
        let next = match node.route(&keys[index]) {
            Some(PointRouteNodeEntry::Internal(child)) => {
                let locator = NodeLocator {
                    offset: child.child_offset,
                    bytes: child.child_bytes,
                    level: child.child_level,
                    crc32: child.child_crc32,
                };
                let end = locator
                    .offset
                    .checked_add(u64::from(locator.bytes))
                    .ok_or_else(|| corrupt("point-route child range overflows"))?;
                if end > parent.offset || locator.level.checked_add(1) != Some(parent.level) {
                    return Err(corrupt(
                        "point-route child is not before its declared parent",
                    ));
                }
                Some(BorrowedTask {
                    locator,
                    candidate_range: index..index + 1,
                    child,
                })
            }
            Some(PointRouteNodeEntry::Leaf(_)) => {
                return Err(corrupt("point-route internal node contains a leaf record"));
            }
            None => None,
        };
        match (active.take(), next) {
            (Some(mut current), Some(next))
                if current.locator == next.locator
                    && (std::ptr::eq(current.child, next.child) || current.child == next.child) =>
            {
                current.candidate_range.end = index + 1;
                active = Some(current);
            }
            (Some(current), Some(next)) => {
                visitor(current)?;
                active = Some(next);
            }
            (None, Some(next)) => active = Some(next),
            (Some(current), None) => visitor(current)?,
            (None, None) => {}
        }
    }
    if let Some(active) = active {
        visitor(active)?;
    }
    Ok(())
}

pub(super) fn validate_node_fence(
    node: &PointRouteNode,
    expected: Option<&NodeFence>,
    root_entry_count: u64,
) -> Result<()> {
    let entry_count = match node.kind {
        PointRouteNodeKind::Leaf => u64::try_from(node.entries.len())
            .map_err(|_| limit("point-route leaf entry count exceeds u64"))?,
        PointRouteNodeKind::Internal => node.entries.iter().try_fold(0_u64, |total, entry| {
            let PointRouteNodeEntry::Internal(child) = entry else {
                return Err(corrupt("point-route internal node contains a leaf record"));
            };
            total
                .checked_add(u64::from(child.entry_count))
                .ok_or_else(|| corrupt("point-route subtree entry count overflows"))
        })?,
    };
    if let Some(expected) = expected {
        if node.first_key != expected.first_key
            || node.last_key != expected.last_key
            || entry_count != u64::from(expected.entry_count)
        {
            return Err(corrupt("point-route child disagrees with its parent fence"));
        }
    } else if entry_count != root_entry_count {
        return Err(corrupt(
            "point-route root entry count disagrees with its header",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
