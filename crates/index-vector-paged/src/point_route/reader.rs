use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::memory::{
    BTREE_ENTRY_OVERHEAD_V1, IndexMemoryEstimate, checked_add, checked_mul,
};
use serde::Serialize;

use super::{
    POINT_ROUTE_FILE_HEADER_BYTES, PointLocator, PointRouteFileIdentity, PointRouteFileSummary,
    PointRouteKey, PointRouteNodeEntry, PointRouteNodeKind, corrupt,
    decode_point_route_file_header, decode_point_route_node, inspect_point_route_file_header,
    limit,
};

#[derive(Debug, Default)]
struct MetricsInner {
    read_calls: AtomicU64,
    read_bytes: AtomicU64,
    root_read_calls: AtomicU64,
    read_failures: AtomicU64,
    nodes_verified: AtomicU64,
    batches: AtomicU64,
    candidates: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    shared_node_candidates: AtomicU64,
    checksum_failures: AtomicU64,
    budget_rejections: AtomicU64,
    deadline_rejections: AtomicU64,
    maximum_level_tasks: AtomicU64,
    scrub_read_calls: AtomicU64,
    scrub_read_bytes: AtomicU64,
    scrub_nodes_verified: AtomicU64,
    digest_failures: AtomicU64,
}

#[derive(Debug, Clone, Default)]
pub struct PointRouteMetrics {
    inner: Arc<MetricsInner>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PointRouteMetricsSnapshot {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub root_read_calls: u64,
    pub read_failures: u64,
    pub nodes_verified: u64,
    pub batches: u64,
    pub candidates: u64,
    pub hits: u64,
    pub misses: u64,
    pub shared_node_candidates: u64,
    pub checksum_failures: u64,
    pub budget_rejections: u64,
    pub deadline_rejections: u64,
    pub maximum_level_tasks: u64,
    pub scrub_read_calls: u64,
    pub scrub_read_bytes: u64,
    pub scrub_nodes_verified: u64,
    pub digest_failures: u64,
}

impl PointRouteMetrics {
    pub fn snapshot(&self) -> PointRouteMetricsSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        PointRouteMetricsSnapshot {
            read_calls: load(&self.inner.read_calls),
            read_bytes: load(&self.inner.read_bytes),
            root_read_calls: load(&self.inner.root_read_calls),
            read_failures: load(&self.inner.read_failures),
            nodes_verified: load(&self.inner.nodes_verified),
            batches: load(&self.inner.batches),
            candidates: load(&self.inner.candidates),
            hits: load(&self.inner.hits),
            misses: load(&self.inner.misses),
            shared_node_candidates: load(&self.inner.shared_node_candidates),
            checksum_failures: load(&self.inner.checksum_failures),
            budget_rejections: load(&self.inner.budget_rejections),
            deadline_rejections: load(&self.inner.deadline_rejections),
            maximum_level_tasks: load(&self.inner.maximum_level_tasks),
            scrub_read_calls: load(&self.inner.scrub_read_calls),
            scrub_read_bytes: load(&self.inner.scrub_read_bytes),
            scrub_nodes_verified: load(&self.inner.scrub_nodes_verified),
            digest_failures: load(&self.inner.digest_failures),
        }
    }

    pub(super) fn record_rejection(&self, error: &StableError) {
        match error.code.as_str() {
            "BUDGET_EXCEEDED" => add(&self.inner.budget_rejections, 1),
            "DEADLINE_EXCEEDED" => add(&self.inner.deadline_rejections, 1),
            _ => {}
        }
    }

    pub(super) fn record_scrub_read(&self, bytes: usize) {
        add(&self.inner.scrub_read_calls, 1);
        add(&self.inner.scrub_read_bytes, bytes as u64);
    }

    pub(super) fn record_scrub_node(&self) {
        add(&self.inner.scrub_nodes_verified, 1);
    }

    pub(super) fn record_read_failure(&self) {
        add(&self.inner.read_failures, 1);
    }

    pub(super) fn record_digest_failure(&self) {
        add(&self.inner.digest_failures, 1);
    }
}

#[derive(Debug)]
pub struct PointRouteIndex {
    source: Arc<dyn ArtifactByteSource>,
    maximum_node_bytes: usize,
    identity: PointRouteFileIdentity,
    summary: PointRouteFileSummary,
    metrics: PointRouteMetrics,
}

impl PointRouteIndex {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        maximum_node_bytes: usize,
        identity: PointRouteFileIdentity,
        metrics: PointRouteMetrics,
    ) -> Result<Self> {
        if source.len() < POINT_ROUTE_FILE_HEADER_BYTES as u64 {
            return Err(corrupt("point-route file is shorter than its header"));
        }
        let mut header = [0_u8; POINT_ROUTE_FILE_HEADER_BYTES];
        source.read_exact_at(0, &mut header).map_err(source_io)?;
        let summary = inspect_point_route_file_header(&header, maximum_node_bytes, identity)?;
        if source.len() != summary.file_bytes {
            return Err(corrupt(
                "point-route source length disagrees with its header",
            ));
        }
        Ok(Self {
            source,
            maximum_node_bytes,
            identity,
            summary,
            metrics,
        })
    }

    pub fn open_self_describing(
        source: Arc<dyn ArtifactByteSource>,
        metrics: PointRouteMetrics,
    ) -> Result<Self> {
        if source.len() < POINT_ROUTE_FILE_HEADER_BYTES as u64 {
            return Err(corrupt("point-route file is shorter than its header"));
        }
        let mut header = [0_u8; POINT_ROUTE_FILE_HEADER_BYTES];
        source.read_exact_at(0, &mut header).map_err(source_io)?;
        let decoded = decode_point_route_file_header(&header)?;
        if source.len() != decoded.summary.file_bytes {
            return Err(corrupt(
                "point-route source length disagrees with its header",
            ));
        }
        Ok(Self {
            source,
            maximum_node_bytes: decoded.maximum_node_bytes,
            identity: decoded.identity,
            summary: decoded.summary,
            metrics,
        })
    }

    pub const fn summary(&self) -> PointRouteFileSummary {
        self.summary
    }

    pub const fn identity(&self) -> PointRouteFileIdentity {
        self.identity
    }

    pub const fn maximum_node_bytes(&self) -> usize {
        self.maximum_node_bytes
    }

    pub fn batch_memory(&self, candidate_count: usize) -> Result<IndexMemoryEstimate> {
        let candidates = u64::try_from(candidate_count)
            .map_err(|_| limit("point-route candidate count exceeds u64"))?;
        let height = u64::from(self.summary.maximum_height.max(1));
        // `Option<PointLocator>` plus allocator slack. The task term covers the
        // accumulated visited set and both level frontiers using the shared,
        // architecture-stable B-tree ownership constant. A decoded node may
        // expand prefix-compressed keys by up to one restart interval per key
        // component, so the node workspace deliberately uses a 48x ceiling.
        let output = checked_mul(candidates, 64)?;
        let task_levels = checked_add(height, 2)?;
        let task_bytes = checked_add(BTREE_ENTRY_OVERHEAD_V1, 64)?;
        let tasks = checked_mul(checked_mul(candidates, task_levels)?, task_bytes)?;
        let node_work = checked_mul(self.maximum_node_bytes as u64, 48)?;
        IndexMemoryEstimate::new(checked_add(checked_add(output, tasks)?, node_work)?, 0)
    }

    pub fn structural_scrub_memory(&self) -> Result<IndexMemoryEstimate> {
        super::scrub::structural_scrub_memory(self.maximum_node_bytes, self.summary)
    }

    pub fn scrub_structural(
        &self,
        budget: &mut ResourceBudget,
        visitor: impl FnMut(&super::PointRouteRecord, &mut ResourceBudget) -> Result<()>,
    ) -> Result<super::PointRouteStructuralScrubReport> {
        super::scrub::scrub_point_route(
            self.source.as_ref(),
            self.maximum_node_bytes,
            self.identity,
            self.summary,
            budget,
            &self.metrics,
            visitor,
        )
    }

    pub fn locate(
        &self,
        keys: &[PointRouteKey],
        budget: &mut ResourceBudget,
    ) -> Result<Vec<Option<PointLocator>>> {
        if keys.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(corrupt("point-route query keys are not strictly ordered"));
        }
        for key in keys {
            key.validate()?;
        }
        // Complete candidate preflight precedes allocations and the first node read.
        if let Err(error) = budget.consume_candidates(keys.len()) {
            self.metrics.record_rejection(&error);
            return Err(error);
        }
        self.batch_memory(keys.len())?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(keys.len())
            .map_err(|_| limit("point-route output allocation failed"))?;
        output.resize(keys.len(), None);
        if keys.is_empty() || self.summary.entry_count == 0 {
            self.record_batch(keys.len(), 0);
            return Ok(output);
        }

        let root = NodeLocator {
            offset: self.summary.root_offset,
            bytes: self.summary.root_bytes,
            level: self.summary.maximum_height - 1,
            crc32: self.summary.root_crc32,
        };
        let mut level_tasks = BTreeMap::new();
        level_tasks.insert(
            root.offset,
            NodeTask {
                locator: root,
                candidate_range: 0..keys.len(),
                fence: None,
            },
        );
        let mut visited = BTreeSet::new();
        let mut hits = 0_usize;
        while !level_tasks.is_empty() {
            atomic_max(
                &self.metrics.inner.maximum_level_tasks,
                level_tasks.len() as u64,
            );
            let mut child_tasks = BTreeMap::new();
            while let Some((offset, task)) = level_tasks.pop_first() {
                if offset != task.locator.offset || !visited.insert(offset) {
                    return Err(corrupt("point-route tree aliases or cycles through a node"));
                }
                let node = self.load_node(task.locator, budget, task.locator == root)?;
                validate_node_fence(&node, task.fence.as_ref(), self.summary.entry_count)?;
                add(
                    &self.metrics.inner.shared_node_candidates,
                    task.candidate_range.len().saturating_sub(1) as u64,
                );
                match node.kind {
                    PointRouteNodeKind::Leaf => {
                        for index in task.candidate_range {
                            match node.route(&keys[index]) {
                                Some(PointRouteNodeEntry::Leaf(record)) => {
                                    if record.key != keys[index] {
                                        return Err(corrupt(
                                            "point-route exact leaf lookup returned another key",
                                        ));
                                    }
                                    record.locator.validate(
                                        crate::partition_data::PARTITION_DATA_FILE_HEADER_BYTES
                                            as u64,
                                        self.identity.fp32_data_file_bytes,
                                    )?;
                                    output[index] = Some(record.locator);
                                    hits = hits
                                        .checked_add(1)
                                        .ok_or_else(|| limit("point-route hit count overflows"))?;
                                }
                                Some(PointRouteNodeEntry::Internal(_)) => {
                                    return Err(corrupt(
                                        "point-route leaf contains an internal child",
                                    ));
                                }
                                None => {}
                            }
                        }
                    }
                    PointRouteNodeKind::Internal => {
                        enqueue_children(
                            &node,
                            task.locator,
                            keys,
                            task.candidate_range,
                            &mut child_tasks,
                            &visited,
                        )?;
                    }
                }
            }
            level_tasks = child_tasks;
        }
        self.record_batch(keys.len(), hits);
        Ok(output)
    }

    fn load_node(
        &self,
        locator: NodeLocator,
        budget: &mut ResourceBudget,
        is_root: bool,
    ) -> Result<super::PointRouteNode> {
        validate_locator(locator, self.summary, self.maximum_node_bytes)?;
        if let Err(error) = budget.consume_io(u64::from(locator.bytes)) {
            self.metrics.record_rejection(&error);
            return Err(error);
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(locator.bytes as usize)
            .map_err(|_| limit("point-route node allocation failed"))?;
        bytes.resize(locator.bytes as usize, 0);
        if let Err(error) = self.source.read_exact_at(locator.offset, &mut bytes) {
            self.metrics.record_read_failure();
            return Err(source_io(error));
        }
        add(&self.metrics.inner.read_calls, 1);
        add(&self.metrics.inner.read_bytes, u64::from(locator.bytes));
        if is_root {
            add(&self.metrics.inner.root_read_calls, 1);
        }
        if checksum::hash(&bytes) != locator.crc32 {
            add(&self.metrics.inner.checksum_failures, 1);
            return Err(corrupt("point-route child checksum is invalid"));
        }
        let node = decode_point_route_node(&bytes, self.maximum_node_bytes)?;
        if node.level != locator.level {
            return Err(corrupt("point-route node level disagrees with its locator"));
        }
        add(&self.metrics.inner.nodes_verified, 1);
        Ok(node)
    }

    fn record_batch(&self, candidates: usize, hits: usize) {
        add(&self.metrics.inner.batches, 1);
        add(&self.metrics.inner.candidates, candidates as u64);
        add(&self.metrics.inner.hits, hits as u64);
        add(
            &self.metrics.inner.misses,
            candidates.saturating_sub(hits) as u64,
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct NodeLocator {
    offset: u64,
    bytes: u32,
    level: u16,
    crc32: u32,
}

#[derive(Debug)]
struct NodeTask {
    locator: NodeLocator,
    candidate_range: Range<usize>,
    fence: Option<NodeFence>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NodeFence {
    first_key: PointRouteKey,
    last_key: PointRouteKey,
    entry_count: u32,
}

fn enqueue_children(
    node: &super::PointRouteNode,
    parent: NodeLocator,
    keys: &[PointRouteKey],
    range: Range<usize>,
    pending: &mut BTreeMap<u64, NodeTask>,
    visited: &BTreeSet<u64>,
) -> Result<()> {
    let mut active = None::<NodeTask>;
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
                Some(NodeTask {
                    locator,
                    candidate_range: index..index + 1,
                    fence: Some(NodeFence {
                        first_key: child.first_key.clone(),
                        last_key: child.last_key.clone(),
                        entry_count: child.entry_count,
                    }),
                })
            }
            Some(PointRouteNodeEntry::Leaf(_)) => {
                return Err(corrupt("point-route internal node contains a leaf record"));
            }
            None => None,
        };
        match (active.take(), next) {
            (Some(mut current), Some(next))
                if current.locator == next.locator && current.fence == next.fence =>
            {
                current.candidate_range.end = index + 1;
                active = Some(current);
            }
            (Some(current), Some(next)) => {
                insert_task(pending, visited, current)?;
                active = Some(next);
            }
            (None, Some(next)) => active = Some(next),
            (Some(current), None) => insert_task(pending, visited, current)?,
            (None, None) => {}
        }
    }
    if let Some(active) = active {
        insert_task(pending, visited, active)?;
    }
    Ok(())
}

fn insert_task(
    pending: &mut BTreeMap<u64, NodeTask>,
    visited: &BTreeSet<u64>,
    task: NodeTask,
) -> Result<()> {
    if visited.contains(&task.locator.offset) || pending.insert(task.locator.offset, task).is_some()
    {
        return Err(corrupt("point-route child is referenced more than once"));
    }
    Ok(())
}

fn validate_node_fence(
    node: &super::PointRouteNode,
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

fn validate_locator(
    locator: NodeLocator,
    summary: PointRouteFileSummary,
    maximum_node_bytes: usize,
) -> Result<()> {
    let end = locator
        .offset
        .checked_add(u64::from(locator.bytes))
        .ok_or_else(|| corrupt("point-route node locator overflows"))?;
    if locator.offset < POINT_ROUTE_FILE_HEADER_BYTES as u64
        || end > summary.file_bytes
        || locator.bytes == 0
        || locator.bytes as usize > maximum_node_bytes
        || locator.level >= summary.maximum_height
    {
        return Err(corrupt("point-route node locator is outside its file"));
    }
    Ok(())
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new("ARTIFACT_RANGE_IO", error.to_string())
}

fn add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn atomic_max(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_max(value, Ordering::Relaxed);
}
