use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, checksum};
use cognivium_index_api::ArtifactFileEmitter;
use serde::{Deserialize, Serialize};

use crate::DataPageLocatorSource;

use super::bytes::{Reader, overwrite_u32, put_u16, put_u32, put_u64};
use super::tree_build::{BuiltNode, LevelContext, scan_level};
use super::{DataPlan, NodeLimits, RetentionTable, RouteEntry, corrupt, limit};

const MAGIC: &[u8; 8] = b"CGRTRE01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_BYTES: usize = 128;
const HEADER_CRC_OFFSET: usize = 124;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TreeConfig {
    pub table: RetentionTable,
    pub generation: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub node_limits: NodeLimits,
    pub maximum_levels: u8,
    pub maximum_nodes: u64,
    pub maximum_file_bytes: u64,
}

impl TreeConfig {
    pub(crate) fn file_bound_for_pages(self, pages: u64) -> u64 {
        // Each leaf has at least one page. Higher levels strictly reduce the
        // node count until the root, so there are at most `pages` levels.
        let levels = pages.min(u64::from(self.maximum_levels));
        let nodes = pages.saturating_mul(levels).min(self.maximum_nodes);
        (HEADER_BYTES as u64)
            .saturating_add(nodes.saturating_mul(self.node_limits.maximum_node_bytes as u64))
            .min(self.maximum_file_bytes)
    }

    pub fn validate(self) -> Result<()> {
        self.node_limits.validate()?;
        if self.generation == 0
            || self.base_seq > self.delta_seq
            || self.node_limits.maximum_entries < 2
            || self.maximum_levels == 0
            || self.maximum_nodes == 0
            || self.maximum_file_bytes < HEADER_BYTES as u64
        {
            return Err(limit("retention tree configuration is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreePlan {
    pub node_count: u64,
    pub leaf_count: u64,
    pub data_page_count: u64,
    pub root_offset: u64,
    pub root_bytes: u32,
    pub root_level: u8,
    pub root_crc: u32,
    pub file_bytes: u64,
    pub payload_digest: [u8; 32],
    locator_digest: [u8; 32],
    levels: Vec<TreeLevelPlan>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TreeLevelPlan {
    level: u8,
    start: u64,
    ordinal_start: u64,
    node_count: u64,
    node_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeHeader {
    pub table: RetentionTable,
    pub generation: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub node_count: u64,
    pub leaf_count: u64,
    pub data_page_count: u64,
    pub root_offset: u64,
    pub root_bytes: u32,
    pub root_level: u8,
    pub maximum_node_bytes: u32,
    pub file_bytes: u64,
    pub payload_digest: [u8; 32],
}

pub fn plan_tree(
    source: &dyn DataPageLocatorSource,
    data_plan: &DataPlan,
    config: TreeConfig,
) -> Result<TreePlan> {
    config.validate()?;
    validate_data_plan(data_plan)?;
    let mut levels: Vec<TreeLevelPlan> = Vec::new();
    levels
        .try_reserve_exact(usize::from(config.maximum_levels))
        .map_err(|_| limit("retention tree level plan allocation failed"))?;
    let mut level_starts = vec![HEADER_BYTES as u64];
    let mut ordinal_starts = vec![1_u64];
    let mut total_nodes = 0_u64;
    let mut file_bytes = HEADER_BYTES as u64;
    let mut level = 0_u8;
    let mut locator_digest = None;
    loop {
        let context = LevelContext {
            source,
            data_plan,
            table: config.table,
            limits: config.node_limits,
            level_starts: &level_starts,
            ordinal_starts: &ordinal_starts,
        };
        let scan = scan_level(&context, level, &mut |_| Ok(()))?;
        if scan.record_count != data_plan.record_count
            || (level == 0 && scan.node_count == 0) != (data_plan.page_count == 0)
        {
            return Err(corrupt("retention tree level disagrees with the data plan"));
        }
        if locator_digest.is_some_and(|digest| digest != scan.locator_digest) {
            return Err(corrupt(
                "retention data locator source changed between tree layout passes",
            ));
        }
        locator_digest = Some(scan.locator_digest);
        if level != 0 {
            let previous = levels
                .last()
                .ok_or_else(|| corrupt("retention tree previous level is missing"))?;
            if scan.node_count == 0 || scan.node_count >= previous.node_count {
                return Err(limit("retention tree level cannot reduce to one root"));
            }
        }
        total_nodes = total_nodes
            .checked_add(scan.node_count)
            .ok_or_else(|| limit("retention tree node count overflow"))?;
        file_bytes = file_bytes
            .checked_add(scan.node_bytes)
            .ok_or_else(|| limit("retention tree file length overflow"))?;
        if total_nodes > config.maximum_nodes || file_bytes > config.maximum_file_bytes {
            return Err(limit("retention tree output exceeds configured shape"));
        }
        levels.push(TreeLevelPlan {
            level,
            start: level_starts[usize::from(level)],
            ordinal_start: ordinal_starts[usize::from(level)],
            node_count: scan.node_count,
            node_bytes: scan.node_bytes,
        });
        if scan.node_count <= 1 {
            break;
        }
        level = level
            .checked_add(1)
            .filter(|next| *next < config.maximum_levels)
            .ok_or_else(|| limit("retention tree exceeds its maximum level count"))?;
        level_starts.push(file_bytes);
        ordinal_starts.push(
            total_nodes
                .checked_add(1)
                .ok_or_else(|| limit("retention tree ordinal start overflow"))?,
        );
    }
    let replay = replay_tree(source, data_plan, config, &levels, None)?;
    let leaf_count = levels.first().map_or(0, |value| value.node_count);
    let plan = TreePlan {
        node_count: total_nodes,
        leaf_count,
        data_page_count: data_plan.page_count,
        root_offset: replay.root.as_ref().map_or(0, |value| value.offset),
        root_bytes: replay.root.as_ref().map_or(0, |value| value.bytes),
        root_level: replay.root.as_ref().map_or(0, |_| level),
        root_crc: replay.root.as_ref().map_or(0, |value| value.child_crc),
        file_bytes,
        payload_digest: replay.payload_digest,
        locator_digest: replay.locator_digest,
        levels,
    };
    validate_plan(&plan, data_plan, config)?;
    Ok(plan)
}

#[derive(Debug)]
pub struct TreeStreamEmitter {
    source: Arc<dyn DataPageLocatorSource>,
    data_plan: DataPlan,
    config: TreeConfig,
    plan: TreePlan,
    emitted: bool,
}

impl TreeStreamEmitter {
    pub fn new(
        source: Arc<dyn DataPageLocatorSource>,
        data_plan: DataPlan,
        config: TreeConfig,
        plan: TreePlan,
    ) -> Result<Self> {
        config.validate()?;
        validate_data_plan(&data_plan)?;
        validate_plan(&plan, &data_plan, config)?;
        Ok(Self {
            source,
            data_plan,
            config,
            plan,
            emitted: false,
        })
    }
}

impl ArtifactFileEmitter for TreeStreamEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted {
            return Err(corrupt("retention tree emitter cannot be consumed twice"));
        }
        self.emitted = true;
        write_all(output, &encode_header(self.config, &self.plan)?)?;
        let replay = replay_tree(
            self.source.as_ref(),
            &self.data_plan,
            self.config,
            &self.plan.levels,
            Some(output),
        )?;
        if replay.payload_digest != self.plan.payload_digest
            || replay.locator_digest != self.plan.locator_digest
            || replay.root.as_ref().map_or(0, |value| value.offset) != self.plan.root_offset
            || replay.root.as_ref().map_or(0, |value| value.bytes) != self.plan.root_bytes
            || replay.root.as_ref().map_or(0, |value| value.child_crc) != self.plan.root_crc
        {
            return Err(corrupt(
                "retention tree source changed after its layout pass",
            ));
        }
        Ok(())
    }
}

pub fn inspect_tree_header(bytes: &[u8]) -> Result<TreeHeader> {
    if bytes.len() != HEADER_BYTES {
        return Err(corrupt("retention tree header width is invalid"));
    }
    let mut canonical = bytes.to_vec();
    let stored_crc = u32::from_be_bytes(
        bytes[HEADER_CRC_OFFSET..]
            .try_into()
            .map_err(|_| corrupt("retention tree header CRC width is invalid"))?,
    );
    overwrite_u32(&mut canonical, HEADER_CRC_OFFSET, 0)?;
    if checksum::hash(&canonical) != stored_crc {
        return Err(corrupt("retention tree header CRC mismatch"));
    }
    let mut reader = Reader::new(bytes);
    if reader.take(8)? != MAGIC || reader.u16()? != MAJOR || reader.u16()? != MINOR {
        return Err(corrupt("retention tree header identity is invalid"));
    }
    let table = RetentionTable::decode(reader.u8()?)?;
    if reader.take(3)? != [0; 3] {
        return Err(corrupt("retention tree header flags are non-zero"));
    }
    let generation = reader.u64()?;
    let base_seq = reader.u64()?;
    let delta_seq = reader.u64()?;
    let node_count = reader.u64()?;
    let leaf_count = reader.u64()?;
    let data_page_count = reader.u64()?;
    let root_offset = reader.u64()?;
    let root_bytes = reader.u32()?;
    let root_level = reader.u8()?;
    if reader.take(3)? != [0; 3] {
        return Err(corrupt("retention tree root flags are non-zero"));
    }
    let maximum_node_bytes = reader.u32()?;
    let file_bytes = reader.u64()?;
    let payload_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("retention tree digest width is invalid"))?;
    if reader.u32()? != stored_crc {
        return Err(corrupt("retention tree header trailer is invalid"));
    }
    reader.finish()?;
    let empty = node_count == 0;
    if generation == 0
        || base_seq > delta_seq
        || maximum_node_bytes < 128
        || file_bytes < HEADER_BYTES as u64
        || (empty
            && (leaf_count != 0
                || data_page_count != 0
                || root_offset != 0
                || root_bytes != 0
                || root_level != 0
                || file_bytes != HEADER_BYTES as u64
                || payload_digest != *blake3::hash(&[]).as_bytes()))
        || (!empty
            && (leaf_count == 0
                || leaf_count > node_count
                || data_page_count == 0
                || root_offset < HEADER_BYTES as u64
                || root_bytes == 0
                || root_bytes > maximum_node_bytes
                || root_offset.checked_add(u64::from(root_bytes)) != Some(file_bytes)))
    {
        return Err(corrupt("retention tree header contract is invalid"));
    }
    Ok(TreeHeader {
        table,
        generation,
        base_seq,
        delta_seq,
        node_count,
        leaf_count,
        data_page_count,
        root_offset,
        root_bytes,
        root_level,
        maximum_node_bytes,
        file_bytes,
        payload_digest,
    })
}

struct ReplaySummary {
    root: Option<RouteEntry>,
    payload_digest: [u8; 32],
    locator_digest: [u8; 32],
}

fn replay_tree(
    source: &dyn DataPageLocatorSource,
    data_plan: &DataPlan,
    config: TreeConfig,
    levels: &[TreeLevelPlan],
    mut output: Option<&mut dyn Write>,
) -> Result<ReplaySummary> {
    let level_starts: Vec<_> = levels.iter().map(|value| value.start).collect();
    let ordinal_starts: Vec<_> = levels.iter().map(|value| value.ordinal_start).collect();
    let context = LevelContext {
        source,
        data_plan,
        table: config.table,
        limits: config.node_limits,
        level_starts: &level_starts,
        ordinal_starts: &ordinal_starts,
    };
    let mut digest = blake3::Hasher::new();
    let mut root = None;
    let mut locator_digest = None;
    for expected in levels {
        let mut observed_nodes = 0_u64;
        let mut observed_bytes = 0_u64;
        let mut visitor = |node: BuiltNode| {
            observed_nodes = observed_nodes
                .checked_add(1)
                .ok_or_else(|| limit("retention tree replay node count overflow"))?;
            observed_bytes = observed_bytes
                .checked_add(node.bytes.len() as u64)
                .ok_or_else(|| limit("retention tree replay byte count overflow"))?;
            digest.update(&node.bytes);
            if let Some(writer) = output.as_deref_mut() {
                write_all(writer, &node.bytes)?;
            }
            root = Some(node.route);
            Ok(())
        };
        let scan = scan_level(&context, expected.level, &mut visitor)?;
        if scan.node_count != expected.node_count
            || scan.node_bytes != expected.node_bytes
            || observed_nodes != expected.node_count
            || observed_bytes != expected.node_bytes
            || scan.record_count != data_plan.record_count
        {
            return Err(corrupt(
                "retention tree replay disagrees with its level plan",
            ));
        }
        if locator_digest.is_some_and(|digest| digest != scan.locator_digest) {
            return Err(corrupt(
                "retention data locator source changed between tree replay passes",
            ));
        }
        locator_digest = Some(scan.locator_digest);
    }
    Ok(ReplaySummary {
        root,
        payload_digest: *digest.finalize().as_bytes(),
        locator_digest: locator_digest
            .ok_or_else(|| corrupt("retention tree replay has no level"))?,
    })
}

fn encode_header(config: TreeConfig, plan: &TreePlan) -> Result<[u8; HEADER_BYTES]> {
    validate_plan_shape(plan, config)?;
    let mut output = Vec::with_capacity(HEADER_BYTES);
    output.extend_from_slice(MAGIC);
    put_u16(&mut output, MAJOR);
    put_u16(&mut output, MINOR);
    output.push(config.table as u8);
    output.extend_from_slice(&[0; 3]);
    put_u64(&mut output, config.generation);
    put_u64(&mut output, config.base_seq);
    put_u64(&mut output, config.delta_seq);
    put_u64(&mut output, plan.node_count);
    put_u64(&mut output, plan.leaf_count);
    put_u64(&mut output, plan.data_page_count);
    put_u64(&mut output, plan.root_offset);
    put_u32(&mut output, plan.root_bytes);
    output.push(plan.root_level);
    output.extend_from_slice(&[0; 3]);
    put_u32(
        &mut output,
        u32::try_from(config.node_limits.maximum_node_bytes)
            .map_err(|_| limit("retention tree node limit exceeds u32"))?,
    );
    put_u64(&mut output, plan.file_bytes);
    output.extend_from_slice(&plan.payload_digest);
    put_u32(&mut output, 0);
    if output.len() != HEADER_BYTES {
        return Err(corrupt("retention tree header width is inconsistent"));
    }
    let crc = checksum::hash(&output);
    overwrite_u32(&mut output, HEADER_CRC_OFFSET, crc)?;
    output
        .try_into()
        .map_err(|_| corrupt("retention tree header array width is inconsistent"))
}

fn validate_data_plan(plan: &DataPlan) -> Result<()> {
    if (plan.page_count == 0) != (plan.record_count == 0)
        || plan.file_bytes < HEADER_BYTES as u64
        || (plan.page_count == 0 && plan.file_bytes != HEADER_BYTES as u64)
    {
        return Err(limit("retention tree data plan is invalid"));
    }
    Ok(())
}

fn validate_plan(plan: &TreePlan, data_plan: &DataPlan, config: TreeConfig) -> Result<()> {
    validate_plan_shape(plan, config)?;
    if plan.data_page_count != data_plan.page_count
        || (plan.node_count == 0) != (data_plan.record_count == 0)
    {
        return Err(limit("retention tree plan disagrees with its data plan"));
    }
    Ok(())
}

fn validate_plan_shape(plan: &TreePlan, config: TreeConfig) -> Result<()> {
    let empty = plan.node_count == 0;
    if plan.node_count > config.maximum_nodes
        || plan.file_bytes > config.maximum_file_bytes
        || plan.levels.len() > usize::from(config.maximum_levels)
        || (empty
            && (plan.leaf_count != 0
                || plan.data_page_count != 0
                || plan.root_offset != 0
                || plan.root_bytes != 0
                || plan.root_level != 0
                || plan.root_crc != 0
                || plan.file_bytes != HEADER_BYTES as u64
                || plan.payload_digest != *blake3::hash(&[]).as_bytes()))
        || (!empty
            && (plan.leaf_count == 0
                || plan.data_page_count == 0
                || plan.root_offset < HEADER_BYTES as u64
                || plan.root_bytes == 0
                || plan.root_bytes as usize > config.node_limits.maximum_node_bytes
                || plan.root_offset.checked_add(u64::from(plan.root_bytes))
                    != Some(plan.file_bytes)
                || usize::from(plan.root_level) + 1 != plan.levels.len()))
    {
        return Err(limit("retention tree plan shape is invalid"));
    }
    Ok(())
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(|error| {
        cognivium_common::io_errors::stable_io_error("PAGED_RETENTION_STREAM_IO", error)
    })
}

#[cfg(test)]
mod io_error_tests {
    #[test]
    fn preserves_typed_io_errors() {
        crate::test_io_errors::assert_write_failures("PAGED_RETENTION_STREAM_IO", |output| {
            super::write_all(output, b"abcd")
        });
    }
}
