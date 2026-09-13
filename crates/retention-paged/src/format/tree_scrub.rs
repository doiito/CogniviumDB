use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::PageCodecRuntime;

use super::tree_reader::read_range;
use super::{
    DataConfig, DataIndex, DataPageLocator, DataReadLimits, DataReadSession, NodeLimits,
    RouteEntry, TreeConfig, TreeIndex, TreeNode, TreeReadLimits, TreeReadSession, corrupt,
    decode_tree_node, limit,
};

const TREE_HEADER_BYTES: u64 = 128;
const NODE_HEADER_BYTES: usize = 96;
const NODE_BYTES_OFFSET: usize = 60;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionFilePairScrubReport {
    pub checked_nodes: u64,
    pub checked_leaves: u64,
    pub checked_pages: u64,
    pub checked_records: u64,
    pub tree_passes: u64,
    pub tree_read_bytes: u64,
    pub data_read_bytes: u64,
    pub full_file_pair: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionScrubConfig {
    pub tree: TreeConfig,
    pub data: DataConfig,
    pub tree_reads: TreeReadLimits,
    pub data_reads: DataReadLimits,
}

impl RetentionScrubConfig {
    pub fn validate(self) -> Result<()> {
        self.tree.validate()?;
        self.data.validate()?;
        self.tree_reads.validate()?;
        if self.tree.table != self.data.table
            || self.tree.generation != self.data.generation
            || self.tree.base_seq != self.data.base_seq
            || self.tree.delta_seq != self.data.delta_seq
        {
            return Err(corrupt("retention tree and data configurations disagree"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LevelSummary {
    level: u8,
    start: u64,
    end: u64,
    nodes: u64,
    records: u64,
    first_key: Vec<u8>,
    last_key: Vec<u8>,
}

#[derive(Debug)]
struct NodeProof {
    offset: u64,
    bytes: u32,
    crc: u32,
    node: TreeNode,
    records: u64,
    encoded: Vec<u8>,
}

pub fn scrub_retention_files(
    tree_source: Arc<dyn ArtifactByteSource>,
    data_source: Arc<dyn ArtifactByteSource>,
    codecs: PageCodecRuntime,
    config: RetentionScrubConfig,
    budget: &mut ResourceBudget,
) -> Result<RetentionFilePairScrubReport> {
    scrub_retention_files_with_visitor(
        tree_source,
        data_source,
        codecs,
        config,
        budget,
        &mut |_| Ok(()),
    )
}

pub fn scrub_retention_files_with_visitor(
    tree_source: Arc<dyn ArtifactByteSource>,
    data_source: Arc<dyn ArtifactByteSource>,
    codecs: PageCodecRuntime,
    config: RetentionScrubConfig,
    budget: &mut ResourceBudget,
    visitor: &mut dyn FnMut(&super::RetentionRecord) -> Result<()>,
) -> Result<RetentionFilePairScrubReport> {
    config.validate()?;
    let mut tree_reads = TreeReadSession::new(config.tree_reads)?;
    let tree = TreeIndex::open(tree_source.clone(), config.tree, budget, &mut tree_reads)?;
    let mut data_reads = DataReadSession::new(config.data_reads, codecs, config.data)?;
    let data = DataIndex::open(data_source, config.data, budget, &mut data_reads)?;
    if tree.header().data_page_count != data.header().page_count {
        return Err(corrupt("retention tree and data page counts disagree"));
    }
    let mut data_digest = blake3::Hasher::new();
    let discovery = discover(
        tree_source.as_ref(),
        tree.header().file_bytes,
        config.tree.node_limits,
        config.tree.table,
        data.header().record_count,
        &data,
        budget,
        &mut tree_reads,
        &mut data_reads,
        &mut data_digest,
        visitor,
    )?;
    validate_discovery(&discovery, tree.header(), data.header(), &data_digest)?;
    for pair in discovery.levels.windows(2) {
        prove_level_pair(
            tree_source.as_ref(),
            config.tree.node_limits,
            config.tree.table,
            &pair[0],
            &pair[1],
            budget,
            &mut tree_reads,
        )?;
    }
    let tree_receipt = tree_reads.receipt();
    let data_receipt = data_reads.receipt();
    Ok(RetentionFilePairScrubReport {
        checked_nodes: tree.header().node_count,
        checked_leaves: tree.header().leaf_count,
        checked_pages: data.header().page_count,
        checked_records: data.header().record_count,
        tree_passes: 1_u64
            .checked_add(discovery.levels.len().saturating_sub(1) as u64)
            .ok_or_else(|| limit("retention scrub pass count overflow"))?,
        tree_read_bytes: tree_receipt.read_bytes,
        data_read_bytes: data_receipt.read_bytes,
        full_file_pair: true,
    })
}

struct Discovery {
    levels: Vec<LevelSummary>,
    nodes: u64,
    leaves: u64,
    pages: u64,
    records: u64,
    root: Option<(u64, u32, u8, u64)>,
    tree_digest: [u8; 32],
}

#[allow(clippy::too_many_arguments)]
fn discover(
    tree_source: &dyn ArtifactByteSource,
    file_bytes: u64,
    limits: NodeLimits,
    table: super::RetentionTable,
    expected_records: u64,
    data: &DataIndex,
    budget: &mut ResourceBudget,
    tree_reads: &mut TreeReadSession,
    data_reads: &mut DataReadSession,
    data_digest: &mut blake3::Hasher,
    visitor: &mut dyn FnMut(&super::RetentionRecord) -> Result<()>,
) -> Result<Discovery> {
    let mut levels = Vec::<LevelSummary>::new();
    let mut offset = TREE_HEADER_BYTES;
    let mut ordinal = 0_u64;
    let mut nodes = 0_u64;
    let mut leaves = 0_u64;
    let mut pages = 0_u64;
    let mut records = 0_u64;
    let mut tree_digest = blake3::Hasher::new();
    let mut previous_leaf: Option<(u64, u32, Vec<u8>)> = None;
    let mut previous_page: Option<(u64, u64, Vec<u8>)> = None;
    let mut root = None;
    while offset < file_bytes {
        let proof = read_node(tree_source, offset, limits, table, budget, tree_reads)?;
        ordinal = ordinal
            .checked_add(1)
            .ok_or_else(|| limit("retention scrub node ordinal overflow"))?;
        if proof.node.ordinal != ordinal {
            return Err(corrupt("retention scrub node ordinal is not continuous"));
        }
        tree_digest.update(&proof.encoded);
        let first = proof.node.entries[0].first_key.clone();
        let last = proof.node.entries[proof.node.entries.len() - 1]
            .last_key
            .clone();
        update_level(&mut levels, &proof, &first, &last, expected_records)?;
        if proof.node.level == 0 {
            validate_leaf_link(&previous_leaf, &proof, &first)?;
            for entry in &proof.node.entries {
                validate_page_sequence(&previous_page, entry)?;
                let locator = page_locator(entry)?;
                let page = data.read_page_for_scrub(&locator, budget, data_reads, |bytes| {
                    data_digest.update(bytes);
                })?;
                for record in &page.records {
                    visitor(record)?;
                }
                let count = u64::try_from(page.records.len())
                    .map_err(|_| limit("retention scrub page record count exceeds u64"))?;
                records = records
                    .checked_add(count)
                    .ok_or_else(|| limit("retention scrub record count overflow"))?;
                pages = pages
                    .checked_add(1)
                    .ok_or_else(|| limit("retention scrub page count overflow"))?;
                previous_page = Some((
                    entry.ordinal,
                    entry.offset + u64::from(entry.bytes),
                    entry.last_key.clone(),
                ));
            }
            previous_leaf = Some((
                proof.node.next_leaf_offset,
                proof.node.next_leaf_bytes,
                last.clone(),
            ));
            leaves = leaves
                .checked_add(1)
                .ok_or_else(|| limit("retention scrub leaf count overflow"))?;
        } else if previous_leaf
            .as_ref()
            .is_some_and(|value| value.0 != 0 || value.1 != 0)
        {
            return Err(corrupt("retention scrub last leaf has a successor"));
        }
        nodes = nodes
            .checked_add(1)
            .ok_or_else(|| limit("retention scrub node count overflow"))?;
        root = Some((
            proof.offset,
            proof.bytes,
            proof.node.level,
            proof.node.ordinal,
        ));
        offset = offset
            .checked_add(u64::from(proof.bytes))
            .ok_or_else(|| corrupt("retention scrub node range overflow"))?;
    }
    if previous_leaf
        .as_ref()
        .is_some_and(|value| value.0 != 0 || value.1 != 0)
    {
        return Err(corrupt("retention scrub final leaf has a successor"));
    }
    Ok(Discovery {
        levels,
        nodes,
        leaves,
        pages,
        records,
        root,
        tree_digest: *tree_digest.finalize().as_bytes(),
    })
}

fn update_level(
    levels: &mut Vec<LevelSummary>,
    proof: &NodeProof,
    first: &[u8],
    last: &[u8],
    expected_records: u64,
) -> Result<()> {
    if let Some(current) = levels
        .last_mut()
        .filter(|value| value.level == proof.node.level)
    {
        if current.last_key.as_slice() >= first || current.end != proof.offset {
            return Err(corrupt(
                "retention scrub level is unordered or discontinuous",
            ));
        }
        current.end = proof.offset + u64::from(proof.bytes);
        current.nodes = current
            .nodes
            .checked_add(1)
            .ok_or_else(|| limit("retention scrub level node count overflow"))?;
        current.records = current
            .records
            .checked_add(proof.records)
            .ok_or_else(|| limit("retention scrub level record count overflow"))?;
        current.last_key = last.to_vec();
    } else {
        let expected_level = u8::try_from(levels.len())
            .map_err(|_| limit("retention scrub level count exceeds u8"))?;
        if proof.node.level != expected_level
            || levels
                .last()
                .is_some_and(|value| value.records != expected_records)
        {
            return Err(corrupt("retention scrub level transition is invalid"));
        }
        levels.push(LevelSummary {
            level: proof.node.level,
            start: proof.offset,
            end: proof.offset + u64::from(proof.bytes),
            nodes: 1,
            records: proof.records,
            first_key: first.to_vec(),
            last_key: last.to_vec(),
        });
    }
    Ok(())
}

fn validate_leaf_link(
    previous: &Option<(u64, u32, Vec<u8>)>,
    current: &NodeProof,
    first: &[u8],
) -> Result<()> {
    if let Some((next_offset, next_bytes, last_key)) = previous
        && (*next_offset != current.offset
            || *next_bytes != current.bytes
            || last_key.as_slice() >= first)
    {
        return Err(corrupt("retention scrub leaf chain is invalid"));
    }
    Ok(())
}

fn validate_page_sequence(
    previous: &Option<(u64, u64, Vec<u8>)>,
    entry: &RouteEntry,
) -> Result<()> {
    if let Some((ordinal, end, last_key)) = previous {
        if *end != entry.offset
            || ordinal.checked_add(1) != Some(entry.ordinal)
            || last_key >= &entry.first_key
        {
            return Err(corrupt("retention scrub data page sequence is invalid"));
        }
    } else if entry.offset != 128 || entry.ordinal != 1 {
        return Err(corrupt(
            "retention scrub first data page locator is invalid",
        ));
    }
    Ok(())
}

fn page_locator(entry: &RouteEntry) -> Result<DataPageLocator> {
    Ok(DataPageLocator {
        first_key: entry.first_key.clone(),
        last_key: entry.last_key.clone(),
        offset: entry.offset,
        bytes: entry.bytes,
        ordinal: entry.ordinal,
        record_count: u32::try_from(entry.record_count)
            .map_err(|_| corrupt("retention leaf record count exceeds u32"))?,
        page_crc: entry.child_crc,
    })
}

fn validate_discovery(
    value: &Discovery,
    tree: &super::TreeHeader,
    data: &super::DataHeader,
    data_digest: &blake3::Hasher,
) -> Result<()> {
    let root = value.root.unwrap_or((0, 0, 0, 0));
    if value.nodes != tree.node_count
        || value.leaves != tree.leaf_count
        || value.pages != tree.data_page_count
        || value.pages != data.page_count
        || value.records != data.record_count
        || value.tree_digest != tree.payload_digest
        || *data_digest.clone().finalize().as_bytes() != data.payload_digest
        || root
            != (
                tree.root_offset,
                tree.root_bytes,
                tree.root_level,
                tree.node_count,
            )
        || value.levels.last().is_some_and(|level| level.nodes != 1)
        || value
            .levels
            .iter()
            .any(|level| level.records != data.record_count)
        || (tree.node_count == 0) != value.levels.is_empty()
    {
        return Err(corrupt("retention full scrub totals or digests disagree"));
    }
    Ok(())
}

fn prove_level_pair(
    source: &dyn ArtifactByteSource,
    limits: NodeLimits,
    table: super::RetentionTable,
    child_level: &LevelSummary,
    parent_level: &LevelSummary,
    budget: &mut ResourceBudget,
    reads: &mut TreeReadSession,
) -> Result<()> {
    let mut children = LevelCursor::new(child_level);
    let mut parents = LevelCursor::new(parent_level);
    while let Some(parent) = parents.next(source, limits, table, budget, reads)? {
        for route in &parent.node.entries {
            let child = children
                .next(source, limits, table, budget, reads)?
                .ok_or_else(|| corrupt("retention parent has an unproven child"))?;
            prove_child(route, &child, parent.node.level)?;
        }
    }
    if children
        .next(source, limits, table, budget, reads)?
        .is_some()
    {
        return Err(corrupt("retention tree contains an orphaned child"));
    }
    Ok(())
}

struct LevelCursor {
    next: u64,
    end: u64,
    level: u8,
}

impl LevelCursor {
    fn new(level: &LevelSummary) -> Self {
        Self {
            next: level.start,
            end: level.end,
            level: level.level,
        }
    }

    fn next(
        &mut self,
        source: &dyn ArtifactByteSource,
        limits: NodeLimits,
        table: super::RetentionTable,
        budget: &mut ResourceBudget,
        reads: &mut TreeReadSession,
    ) -> Result<Option<NodeProof>> {
        if self.next == self.end {
            return Ok(None);
        }
        let proof = read_node(source, self.next, limits, table, budget, reads)?;
        if proof.node.level != self.level {
            return Err(corrupt("retention level cursor observed the wrong level"));
        }
        self.next = self
            .next
            .checked_add(u64::from(proof.bytes))
            .ok_or_else(|| corrupt("retention level cursor overflow"))?;
        if self.next > self.end {
            return Err(corrupt("retention level cursor exceeded its range"));
        }
        Ok(Some(proof))
    }
}

fn prove_child(route: &RouteEntry, child: &NodeProof, parent_level: u8) -> Result<()> {
    let first = &child.node.entries[0].first_key;
    let last = &child.node.entries[child.node.entries.len() - 1].last_key;
    if child.node.level.checked_add(1) != Some(parent_level)
        || route.offset != child.offset
        || route.bytes != child.bytes
        || route.ordinal != child.node.ordinal
        || route.record_count != child.records
        || route.child_crc != child.crc
        || route.first_key != *first
        || route.last_key != *last
    {
        return Err(corrupt("retention parent route does not prove its child"));
    }
    Ok(())
}

fn read_node(
    source: &dyn ArtifactByteSource,
    offset: u64,
    limits: NodeLimits,
    table: super::RetentionTable,
    budget: &mut ResourceBudget,
    reads: &mut TreeReadSession,
) -> Result<NodeProof> {
    let prefix = read_range(source, offset, NODE_HEADER_BYTES, budget, reads)?;
    let bytes = u32::from_be_bytes(
        prefix[NODE_BYTES_OFFSET..NODE_BYTES_OFFSET + 4]
            .try_into()
            .map_err(|_| corrupt("retention node length prefix is invalid"))?,
    );
    if bytes as usize > limits.maximum_node_bytes || (bytes as usize) < NODE_HEADER_BYTES {
        return Err(corrupt("retention node length exceeds scrub bounds"));
    }
    let mut complete = prefix;
    let remaining = bytes as usize - NODE_HEADER_BYTES;
    if remaining != 0 {
        let suffix = read_range(
            source,
            offset + NODE_HEADER_BYTES as u64,
            remaining,
            budget,
            reads,
        )?;
        complete.extend_from_slice(&suffix);
    }
    let crc = checksum::hash(&complete);
    let node = decode_tree_node(&complete, table, limits)?;
    let records = node.entries.iter().try_fold(0_u64, |total, entry| {
        total
            .checked_add(entry.record_count)
            .ok_or_else(|| limit("retention node record count overflow"))
    })?;
    Ok(NodeProof {
        offset,
        bytes,
        crc,
        node,
        records,
        encoded: complete,
    })
}
