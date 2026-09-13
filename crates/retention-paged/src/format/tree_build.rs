use cognivium_common::{Result, checksum};

use crate::DataPageLocatorSource;

use super::tree_node::HEADER_BYTES;
use super::{
    DataPlan, NodeLimits, RetentionTable, RouteEntry, TreeNode, corrupt, encode_tree_node, limit,
};

const DATA_HEADER_BYTES: u64 = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BuiltNode {
    pub(super) route: RouteEntry,
    pub(super) bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LevelScan {
    pub(super) node_count: u64,
    pub(super) node_bytes: u64,
    pub(super) record_count: u64,
    pub(super) first_key: Option<Vec<u8>>,
    pub(super) last_key: Option<Vec<u8>>,
    pub(super) root: Option<RouteEntry>,
    pub(super) locator_digest: [u8; 32],
}

impl LevelScan {
    fn empty() -> Self {
        Self {
            node_count: 0,
            node_bytes: 0,
            record_count: 0,
            first_key: None,
            last_key: None,
            root: None,
            locator_digest: [0; 32],
        }
    }
}

pub(super) struct LevelContext<'a> {
    pub(super) source: &'a dyn DataPageLocatorSource,
    pub(super) data_plan: &'a DataPlan,
    pub(super) table: RetentionTable,
    pub(super) limits: NodeLimits,
    pub(super) level_starts: &'a [u64],
    pub(super) ordinal_starts: &'a [u64],
}

pub(super) fn scan_level(
    context: &LevelContext<'_>,
    target_level: u8,
    visitor: &mut dyn FnMut(BuiltNode) -> Result<()>,
) -> Result<LevelScan> {
    let index = usize::from(target_level);
    let start = *context
        .level_starts
        .get(index)
        .ok_or_else(|| corrupt("retention tree level start is missing"))?;
    let ordinal_start = *context
        .ordinal_starts
        .get(index)
        .ok_or_else(|| corrupt("retention tree ordinal start is missing"))?;
    let mut packer = NodePacker::new(
        context.table,
        target_level,
        start,
        ordinal_start,
        context.limits,
    )?;
    if target_level == 0 {
        let mut input = DataInput::new(context.data_plan);
        let mut cursor = context.source.open()?;
        while let Some(locator) = cursor.next_locator()? {
            let entry = input.accept(locator)?;
            packer.push(entry, visitor)?;
        }
        packer.scan.locator_digest = input.finish()?;
    } else {
        let mut child_visitor = |node: BuiltNode| packer.push(node.route, visitor);
        let child = scan_level(context, target_level - 1, &mut child_visitor)?;
        if child.node_count == 0 {
            return Err(corrupt("non-leaf retention tree level has no children"));
        }
        packer.scan.locator_digest = child.locator_digest;
    }
    packer.finish(visitor)
}

struct DataInput<'a> {
    plan: &'a DataPlan,
    next_offset: u64,
    page_count: u64,
    record_count: u64,
    previous_last_key: Option<Vec<u8>>,
    digest: blake3::Hasher,
}

impl<'a> DataInput<'a> {
    fn new(plan: &'a DataPlan) -> Self {
        let mut digest = blake3::Hasher::new();
        digest.update(b"cognivium.retention.data-locator-stream.v1");
        Self {
            plan,
            next_offset: DATA_HEADER_BYTES,
            page_count: 0,
            record_count: 0,
            previous_last_key: None,
            digest,
        }
    }

    fn accept(&mut self, locator: super::DataPageLocator) -> Result<RouteEntry> {
        let ordinal = self
            .page_count
            .checked_add(1)
            .ok_or_else(|| limit("retention data page count overflow"))?;
        if locator.ordinal != ordinal
            || locator.offset != self.next_offset
            || locator.first_key.is_empty()
            || locator.last_key.is_empty()
            || locator.first_key > locator.last_key
            || self
                .previous_last_key
                .as_ref()
                .is_some_and(|key| *key >= locator.first_key)
            || locator.bytes == 0
            || locator.record_count == 0
        {
            return Err(corrupt("retention data locator stream is not canonical"));
        }
        let next_offset = locator
            .offset
            .checked_add(u64::from(locator.bytes))
            .ok_or_else(|| limit("retention data locator offset overflow"))?;
        let record_count = self
            .record_count
            .checked_add(u64::from(locator.record_count))
            .ok_or_else(|| limit("retention data locator record count overflow"))?;
        if ordinal > self.plan.page_count
            || record_count > self.plan.record_count
            || next_offset > self.plan.file_bytes
        {
            return Err(corrupt(
                "retention data locator stream exceeds its data plan",
            ));
        }
        let entry = RouteEntry {
            first_key: locator.first_key,
            last_key: locator.last_key,
            offset: locator.offset,
            bytes: locator.bytes,
            ordinal: locator.ordinal,
            record_count: u64::from(locator.record_count),
            child_crc: locator.page_crc,
        };
        entry.validate()?;
        self.digest
            .update(&(entry.first_key.len() as u64).to_be_bytes());
        self.digest.update(&entry.first_key);
        self.digest
            .update(&(entry.last_key.len() as u64).to_be_bytes());
        self.digest.update(&entry.last_key);
        self.digest.update(&entry.offset.to_be_bytes());
        self.digest.update(&entry.bytes.to_be_bytes());
        self.digest.update(&entry.ordinal.to_be_bytes());
        self.digest.update(&entry.record_count.to_be_bytes());
        self.digest.update(&entry.child_crc.to_be_bytes());
        self.previous_last_key = Some(entry.last_key.clone());
        self.next_offset = next_offset;
        self.page_count = ordinal;
        self.record_count = record_count;
        Ok(entry)
    }

    fn finish(mut self) -> Result<[u8; 32]> {
        if self.page_count != self.plan.page_count
            || self.record_count != self.plan.record_count
            || self.next_offset != self.plan.file_bytes
            || (self.page_count == 0) != self.previous_last_key.is_none()
        {
            return Err(corrupt(
                "retention data locator totals disagree with the data plan",
            ));
        }
        self.digest.update(&self.page_count.to_be_bytes());
        self.digest.update(&self.record_count.to_be_bytes());
        self.digest.update(&self.next_offset.to_be_bytes());
        Ok(*self.digest.finalize().as_bytes())
    }
}

struct FrozenNode {
    offset: u64,
    ordinal: u64,
    entries: Vec<RouteEntry>,
    node_bytes: u32,
}

struct NodePacker {
    table: RetentionTable,
    level: u8,
    limits: NodeLimits,
    next_offset: u64,
    next_ordinal: u64,
    entries: Vec<RouteEntry>,
    payload_bytes: usize,
    pending_leaf: Option<FrozenNode>,
    scan: LevelScan,
}

impl NodePacker {
    fn new(
        table: RetentionTable,
        level: u8,
        start: u64,
        ordinal_start: u64,
        limits: NodeLimits,
    ) -> Result<Self> {
        if start < DATA_HEADER_BYTES || ordinal_start == 0 {
            return Err(corrupt("retention tree level geometry is invalid"));
        }
        Ok(Self {
            table,
            level,
            limits,
            next_offset: start,
            next_ordinal: ordinal_start,
            entries: Vec::new(),
            payload_bytes: 0,
            pending_leaf: None,
            scan: LevelScan::empty(),
        })
    }

    fn push(
        &mut self,
        entry: RouteEntry,
        visitor: &mut dyn FnMut(BuiltNode) -> Result<()>,
    ) -> Result<()> {
        entry.validate()?;
        let entry_bytes = entry.encoded_bytes()?;
        let next_payload = self
            .payload_bytes
            .checked_add(entry_bytes)
            .ok_or_else(|| limit("retention tree node payload overflow"))?;
        let fits = self.entries.len() < self.limits.maximum_entries
            && HEADER_BYTES
                .checked_add(next_payload)
                .is_some_and(|bytes| bytes <= self.limits.maximum_node_bytes);
        if !fits && !self.entries.is_empty() {
            self.freeze(visitor)?;
        }
        if HEADER_BYTES
            .checked_add(entry_bytes)
            .is_none_or(|bytes| bytes > self.limits.maximum_node_bytes)
        {
            return Err(limit(
                "one retention tree route entry exceeds the node limit",
            ));
        }
        self.payload_bytes = self
            .payload_bytes
            .checked_add(entry_bytes)
            .ok_or_else(|| limit("retention tree node payload overflow"))?;
        self.entries.push(entry);
        Ok(())
    }

    fn finish(mut self, visitor: &mut dyn FnMut(BuiltNode) -> Result<()>) -> Result<LevelScan> {
        self.freeze(visitor)?;
        if let Some(last) = self.pending_leaf.take() {
            self.emit(last, 0, 0, visitor)?;
        }
        if self.scan.node_count == 0 {
            if self.next_offset != self.scan_start()? {
                return Err(corrupt("empty retention tree level changed its offset"));
            }
        } else if self.scan.root.as_ref().is_none_or(|root| {
            root.offset.checked_add(u64::from(root.bytes)) != Some(self.next_offset)
        }) {
            return Err(corrupt("retention tree level physical coverage is invalid"));
        }
        Ok(self.scan)
    }

    fn scan_start(&self) -> Result<u64> {
        self.next_offset
            .checked_sub(self.scan.node_bytes)
            .ok_or_else(|| corrupt("retention tree level start underflow"))
    }

    fn freeze(&mut self, visitor: &mut dyn FnMut(BuiltNode) -> Result<()>) -> Result<()> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let node_bytes = HEADER_BYTES
            .checked_add(self.payload_bytes)
            .and_then(|bytes| u32::try_from(bytes).ok())
            .ok_or_else(|| limit("retention tree node bytes exceed u32"))?;
        let frozen = FrozenNode {
            offset: self.next_offset,
            ordinal: self.next_ordinal,
            entries: std::mem::take(&mut self.entries),
            node_bytes,
        };
        self.payload_bytes = 0;
        self.next_offset = self
            .next_offset
            .checked_add(u64::from(node_bytes))
            .ok_or_else(|| limit("retention tree level offset overflow"))?;
        self.next_ordinal = self
            .next_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("retention tree node ordinal overflow"))?;
        if self.level == 0 {
            if let Some(previous) = self.pending_leaf.replace(frozen) {
                let next = self
                    .pending_leaf
                    .as_ref()
                    .ok_or_else(|| corrupt("retention leaf look-ahead disappeared"))?;
                self.emit(previous, next.offset, next.node_bytes, visitor)?;
            }
        } else {
            self.emit(frozen, 0, 0, visitor)?;
        }
        Ok(())
    }

    fn emit(
        &mut self,
        frozen: FrozenNode,
        next_leaf_offset: u64,
        next_leaf_bytes: u32,
        visitor: &mut dyn FnMut(BuiltNode) -> Result<()>,
    ) -> Result<()> {
        let node = TreeNode {
            table: self.table,
            level: self.level,
            ordinal: frozen.ordinal,
            next_leaf_offset,
            next_leaf_bytes,
            entries: frozen.entries,
        };
        let bytes = encode_tree_node(&node, self.limits)?;
        if bytes.len() != frozen.node_bytes as usize {
            return Err(corrupt("retention tree node size changed after planning"));
        }
        let record_count = node.entries.iter().try_fold(0_u64, |total, entry| {
            total
                .checked_add(entry.record_count)
                .ok_or_else(|| limit("retention tree subtree record count overflow"))
        })?;
        let first_key = node
            .entries
            .first()
            .ok_or_else(|| corrupt("retention tree node lost its first route"))?
            .first_key
            .clone();
        let last_key = node
            .entries
            .last()
            .ok_or_else(|| corrupt("retention tree node lost its last route"))?
            .last_key
            .clone();
        let route = RouteEntry {
            first_key: first_key.clone(),
            last_key: last_key.clone(),
            offset: frozen.offset,
            bytes: frozen.node_bytes,
            ordinal: frozen.ordinal,
            record_count,
            child_crc: checksum::hash(&bytes),
        };
        route.validate()?;
        self.scan.node_count = self
            .scan
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("retention tree level node count overflow"))?;
        self.scan.node_bytes = self
            .scan
            .node_bytes
            .checked_add(u64::from(frozen.node_bytes))
            .ok_or_else(|| limit("retention tree level byte count overflow"))?;
        self.scan.record_count = self
            .scan
            .record_count
            .checked_add(record_count)
            .ok_or_else(|| limit("retention tree level record count overflow"))?;
        if self.scan.first_key.is_none() {
            self.scan.first_key = Some(first_key);
        }
        self.scan.last_key = Some(last_key);
        self.scan.root = Some(route.clone());
        visitor(BuiltNode { route, bytes })
    }
}
