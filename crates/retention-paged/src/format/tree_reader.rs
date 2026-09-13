use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;

use super::{
    DataPageLocator, NodeLimits, RouteEntry, TreeConfig, TreeHeader, TreeNode, corrupt,
    decode_tree_node, inspect_tree_header, limit,
};

const HEADER_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TreeReadLimits {
    pub maximum_read_calls: u64,
    pub maximum_read_bytes: u64,
}

impl TreeReadLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_read_calls == 0 || self.maximum_read_bytes < HEADER_BYTES as u64 {
            return Err(limit("retention tree read limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeReadReceipt {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub branch_nodes: u64,
    pub leaf_nodes: u64,
}

#[derive(Debug)]
pub struct TreeReadSession {
    limits: TreeReadLimits,
    receipt: TreeReadReceipt,
}

impl TreeReadSession {
    pub fn new(limits: TreeReadLimits) -> Result<Self> {
        limits.validate()?;
        Ok(Self {
            limits,
            receipt: TreeReadReceipt::default(),
        })
    }

    pub const fn receipt(&self) -> TreeReadReceipt {
        self.receipt
    }

    pub(super) fn admit(&mut self, bytes: u64, budget: &mut ResourceBudget) -> Result<()> {
        budget.ensure_io(bytes)?;
        let calls = self
            .receipt
            .read_calls
            .checked_add(1)
            .ok_or_else(|| limit("retention tree read call count overflow"))?;
        let total = self
            .receipt
            .read_bytes
            .checked_add(bytes)
            .ok_or_else(|| limit("retention tree read byte count overflow"))?;
        if calls > self.limits.maximum_read_calls || total > self.limits.maximum_read_bytes {
            return Err(StableError::new(
                "PAGED_RETENTION_READ_LIMIT",
                "retention tree provider read budget exceeded",
            ));
        }
        budget.consume_io(bytes)?;
        self.receipt.read_calls = calls;
        self.receipt.read_bytes = total;
        Ok(())
    }

    fn record_node(&mut self, level: u8) -> Result<()> {
        let target = if level == 0 {
            &mut self.receipt.leaf_nodes
        } else {
            &mut self.receipt.branch_nodes
        };
        *target = target
            .checked_add(1)
            .ok_or_else(|| limit("retention tree verified node count overflow"))?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct TreeIndex {
    source: Arc<dyn ArtifactByteSource>,
    header: TreeHeader,
    limits: NodeLimits,
    root: Option<TreeNode>,
}

impl TreeIndex {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        expected: TreeConfig,
        budget: &mut ResourceBudget,
        reads: &mut TreeReadSession,
    ) -> Result<Self> {
        expected.validate()?;
        let header_bytes = read_range(source.as_ref(), 0, HEADER_BYTES, budget, reads)?;
        let header = inspect_tree_header(&header_bytes)?;
        if header.table != expected.table
            || header.generation != expected.generation
            || header.base_seq != expected.base_seq
            || header.delta_seq != expected.delta_seq
            || header.maximum_node_bytes as usize != expected.node_limits.maximum_node_bytes
            || header.node_count > expected.maximum_nodes
            || header.file_bytes > expected.maximum_file_bytes
            || header.file_bytes != source.len()
            || (header.node_count != 0 && header.root_level >= expected.maximum_levels)
        {
            return Err(corrupt(
                "retention tree source disagrees with its expected identity",
            ));
        }
        let root = if header.node_count == 0 {
            None
        } else {
            let bytes = read_range(
                source.as_ref(),
                header.root_offset,
                header.root_bytes as usize,
                budget,
                reads,
            )?;
            let node = decode_tree_node(&bytes, expected.table, expected.node_limits)?;
            if node.level != header.root_level || node.ordinal != header.node_count {
                return Err(corrupt("retention tree root does not match its header"));
            }
            reads.record_node(node.level)?;
            Some(node)
        };
        Ok(Self {
            source,
            header,
            limits: expected.node_limits,
            root,
        })
    }

    pub const fn header(&self) -> &TreeHeader {
        &self.header
    }

    pub fn lower_bound(
        &self,
        target: &[u8],
        budget: &mut ResourceBudget,
        reads: &mut TreeReadSession,
    ) -> Result<Option<DataPageLocator>> {
        if target.is_empty() {
            return Err(corrupt("retention tree lookup key is empty"));
        }
        let Some(root) = self.root.as_ref() else {
            return Ok(None);
        };
        self.descend(root, target, budget, reads)
    }

    fn descend(
        &self,
        node: &TreeNode,
        target: &[u8],
        budget: &mut ResourceBudget,
        reads: &mut TreeReadSession,
    ) -> Result<Option<DataPageLocator>> {
        let Some(entry) = route(node, target) else {
            return Ok(None);
        };
        if node.level == 0 {
            let record_count = u32::try_from(entry.record_count)
                .map_err(|_| corrupt("retention leaf record count exceeds u32"))?;
            return Ok(Some(DataPageLocator {
                first_key: entry.first_key.clone(),
                last_key: entry.last_key.clone(),
                offset: entry.offset,
                bytes: entry.bytes,
                ordinal: entry.ordinal,
                record_count,
                page_crc: entry.child_crc,
            }));
        }
        let child = self.load_child(entry, node.level - 1, budget, reads)?;
        self.descend(&child, target, budget, reads)
    }

    fn load_child(
        &self,
        route: &RouteEntry,
        expected_level: u8,
        budget: &mut ResourceBudget,
        reads: &mut TreeReadSession,
    ) -> Result<TreeNode> {
        let bytes = read_range(
            self.source.as_ref(),
            route.offset,
            route.bytes as usize,
            budget,
            reads,
        )?;
        if checksum::hash(&bytes) != route.child_crc {
            return Err(corrupt("retention tree child CRC mismatch"));
        }
        let node = decode_tree_node(&bytes, self.header.table, self.limits)?;
        let first = node
            .entries
            .first()
            .ok_or_else(|| corrupt("retention tree child has no first fence"))?;
        let last = node
            .entries
            .last()
            .ok_or_else(|| corrupt("retention tree child has no last fence"))?;
        let records = node.entries.iter().try_fold(0_u64, |total, entry| {
            total
                .checked_add(entry.record_count)
                .ok_or_else(|| corrupt("retention tree child record count overflow"))
        })?;
        if node.level != expected_level
            || node.ordinal != route.ordinal
            || first.first_key != route.first_key
            || last.last_key != route.last_key
            || records != route.record_count
        {
            return Err(corrupt(
                "retention tree parent route does not bind its child",
            ));
        }
        reads.record_node(node.level)?;
        Ok(node)
    }
}

fn route<'a>(node: &'a TreeNode, target: &[u8]) -> Option<&'a RouteEntry> {
    let index = node
        .entries
        .partition_point(|entry| entry.last_key.as_slice() < target);
    let entry = node.entries.get(index)?;
    (entry.first_key.as_slice() <= target).then_some(entry)
}

pub(super) fn read_range(
    source: &dyn ArtifactByteSource,
    offset: u64,
    bytes: usize,
    budget: &mut ResourceBudget,
    reads: &mut TreeReadSession,
) -> Result<Vec<u8>> {
    let bytes_u64 = u64::try_from(bytes).map_err(|_| limit("retention tree read exceeds u64"))?;
    let end = offset
        .checked_add(bytes_u64)
        .ok_or_else(|| corrupt("retention tree read range overflow"))?;
    if bytes == 0 || offset < HEADER_BYTES as u64 && offset != 0 || end > source.len() {
        return Err(corrupt("retention tree read range is invalid"));
    }
    reads.admit(bytes_u64, budget)?;
    let mut output = vec![0; bytes];
    source
        .read_exact_at(offset, &mut output)
        .map_err(|error| StableError::new("ARTIFACT_RANGE_IO", error.to_string()))?;
    Ok(output)
}
