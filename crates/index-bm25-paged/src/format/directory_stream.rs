use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};

use crate::PagedFullTextConfig;
use crate::build::external::record::RunValue;
use crate::build::external::run::{RunReader, RunSpec};
use crate::config::MAX_TOP_BYTES;

use super::directory::{
    BRANCH_MAGIC, DirectoryEntry, EncodedNode, HEADER_BYTES, NODE_HEADER_BYTES, ROUTE_BYTES,
    encode_header, encode_leaf, encode_route, encode_route_node, entry_bytes, route_for,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DirectoryStreamPlan {
    pub(crate) entry_count: u64,
    pub(crate) leaf_count: u64,
    pub(crate) branch_count: u64,
    pub(crate) top_bytes: u64,
    pub(crate) branch_bytes: u64,
    pub(crate) leaf_bytes: u64,
    pub(crate) file_bytes: u64,
    pub(crate) leaf_digest: [u8; 32],
}

pub(crate) fn empty_directory_plan() -> DirectoryStreamPlan {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.fulltext.directory-leaves.v1\0");
    DirectoryStreamPlan {
        file_bytes: HEADER_BYTES as u64,
        leaf_digest: *digest.finalize().as_bytes(),
        ..DirectoryStreamPlan::default()
    }
}

pub(crate) fn plan_directory(
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    config: &PagedFullTextConfig,
) -> Result<DirectoryStreamPlan> {
    let mut leaves = LeafCursor::new(source, spec, config.directory_leaf_bytes)?;
    let mut leaf_count = 0_u64;
    let mut entry_count = 0_u64;
    let mut leaf_bytes = 0_u64;
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium.fulltext.directory-leaves.v1\0");
    while let Some(leaf) = leaves.next_leaf()? {
        leaf_count = checked_add(leaf_count, 1, "directory leaf count")?;
        entry_count = checked_add(entry_count, u64::from(leaf.count), "directory entry count")?;
        leaf_bytes = checked_add(leaf_bytes, leaf.bytes.len() as u64, "directory leaf bytes")?;
        update_node_digest(&mut digest, &leaf)?;
    }
    if entry_count == 0 {
        if leaf_count != 0 || leaf_bytes != 0 {
            return Err(corrupt("empty directory has leaf state"));
        }
        return Ok(empty_directory_plan());
    }
    let leaves_per_branch = leaves_per_branch(config)?;
    let branch_count = leaf_count.div_ceil(leaves_per_branch as u64);
    let top_bytes = branch_count
        .checked_mul(ROUTE_BYTES as u64)
        .ok_or_else(|| limit("directory top bytes overflow"))?;
    if top_bytes > MAX_TOP_BYTES as u64 {
        return Err(limit("directory top exceeds its resident hard limit"));
    }
    let branch_bytes = branch_count
        .checked_mul(NODE_HEADER_BYTES as u64)
        .and_then(|value| value.checked_add(leaf_count.saturating_mul(ROUTE_BYTES as u64)))
        .ok_or_else(|| limit("directory branch bytes overflow"))?;
    let file_bytes = (HEADER_BYTES as u64)
        .checked_add(top_bytes)
        .and_then(|value| value.checked_add(branch_bytes))
        .and_then(|value| value.checked_add(leaf_bytes))
        .ok_or_else(|| limit("directory file bytes overflow"))?;
    Ok(DirectoryStreamPlan {
        entry_count,
        leaf_count,
        branch_count,
        top_bytes,
        branch_bytes,
        leaf_bytes,
        file_bytes,
        leaf_digest: *digest.finalize().as_bytes(),
    })
}

#[derive(Debug)]
pub(crate) struct DirectoryStreamEmitter {
    source: Option<Arc<dyn ArtifactByteSource>>,
    spec: RunSpec,
    config: PagedFullTextConfig,
    plan: DirectoryStreamPlan,
    emitted: bool,
}

impl DirectoryStreamEmitter {
    pub(crate) fn new(
        source: Option<Arc<dyn ArtifactByteSource>>,
        spec: RunSpec,
        config: PagedFullTextConfig,
        plan: DirectoryStreamPlan,
    ) -> Self {
        Self {
            source,
            spec,
            config,
            plan,
            emitted: false,
        }
    }
}

impl ArtifactFileEmitter for DirectoryStreamEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted {
            return Err(corrupt("stream directory emitter cannot be consumed twice"));
        }
        self.emitted = true;
        if self.plan.entry_count == 0 {
            if self.source.is_some() || self.plan.file_bytes != HEADER_BYTES as u64 {
                return Err(corrupt("empty stream directory plan is inconsistent"));
            }
            let header = encode_header(
                0,
                0,
                0,
                0,
                0,
                0,
                HEADER_BYTES as u64,
                self.config.directory_leaf_bytes,
                checksum::hash(&[]),
            )?;
            return write_all(output, &header);
        }
        let source = self
            .source
            .as_ref()
            .ok_or_else(|| corrupt("stream directory source is missing"))?;
        let leaf_start = (HEADER_BYTES as u64)
            .checked_add(self.plan.top_bytes)
            .and_then(|value| value.checked_add(self.plan.branch_bytes))
            .ok_or_else(|| limit("directory leaf start overflow"))?;
        let branch_start = (HEADER_BYTES as u64)
            .checked_add(self.plan.top_bytes)
            .ok_or_else(|| limit("directory branch start overflow"))?;

        let mut top = Vec::new();
        top.try_reserve_exact(self.plan.top_bytes as usize)
            .map_err(|_| limit("directory top allocation failed"))?;
        let mut branches = BranchCursor::new(
            LeafCursor::new(source.clone(), self.spec, self.config.directory_leaf_bytes)?,
            leaves_per_branch(&self.config)?,
            leaf_start,
        );
        let mut branch_offset = branch_start;
        let mut branch_count = 0_u64;
        let mut branch_bytes = 0_u64;
        let mut branch_digest = blake3::Hasher::new();
        branch_digest.update(b"cognivium.fulltext.directory-branches.v1\0");
        while let Some(branch) = branches.next_branch()? {
            encode_route(&mut top, route_for(&branch, branch_offset)?)?;
            branch_offset = checked_add(
                branch_offset,
                branch.bytes.len() as u64,
                "directory branch offset",
            )?;
            branch_bytes = checked_add(
                branch_bytes,
                branch.bytes.len() as u64,
                "directory branch bytes",
            )?;
            branch_count = checked_add(branch_count, 1, "directory branch count")?;
            update_node_digest(&mut branch_digest, &branch)?;
        }
        if top.len() as u64 != self.plan.top_bytes
            || branch_count != self.plan.branch_count
            || branch_bytes != self.plan.branch_bytes
            || branch_offset != leaf_start
        {
            return Err(corrupt("directory top pass disagrees with its plan"));
        }
        let expected_branch_digest = *branch_digest.finalize().as_bytes();
        let header = encode_header(
            self.plan.entry_count,
            self.plan.leaf_count,
            self.plan.branch_count,
            self.plan.top_bytes,
            self.plan.branch_bytes,
            self.plan.leaf_bytes,
            self.plan.file_bytes,
            self.config.directory_leaf_bytes,
            checksum::hash(&top),
        )?;
        write_all(output, &header)?;
        write_all(output, &top)?;

        let mut branches = BranchCursor::new(
            LeafCursor::new(source.clone(), self.spec, self.config.directory_leaf_bytes)?,
            leaves_per_branch(&self.config)?,
            leaf_start,
        );
        let mut emitted_branches = 0_u64;
        let mut emitted_branch_bytes = 0_u64;
        let mut emitted_branch_digest = blake3::Hasher::new();
        emitted_branch_digest.update(b"cognivium.fulltext.directory-branches.v1\0");
        while let Some(branch) = branches.next_branch()? {
            write_all(output, &branch.bytes)?;
            emitted_branches = checked_add(emitted_branches, 1, "emitted branch count")?;
            emitted_branch_bytes = checked_add(
                emitted_branch_bytes,
                branch.bytes.len() as u64,
                "emitted branch bytes",
            )?;
            update_node_digest(&mut emitted_branch_digest, &branch)?;
        }
        if emitted_branches != self.plan.branch_count
            || emitted_branch_bytes != self.plan.branch_bytes
            || *emitted_branch_digest.finalize().as_bytes() != expected_branch_digest
        {
            return Err(corrupt("directory branch emission changed after top pass"));
        }

        let mut leaves =
            LeafCursor::new(source.clone(), self.spec, self.config.directory_leaf_bytes)?;
        let mut leaf_count = 0_u64;
        let mut entry_count = 0_u64;
        let mut leaf_bytes = 0_u64;
        let mut leaf_digest = blake3::Hasher::new();
        leaf_digest.update(b"cognivium.fulltext.directory-leaves.v1\0");
        while let Some(leaf) = leaves.next_leaf()? {
            write_all(output, &leaf.bytes)?;
            leaf_count = checked_add(leaf_count, 1, "emitted leaf count")?;
            entry_count = checked_add(entry_count, u64::from(leaf.count), "emitted entry count")?;
            leaf_bytes = checked_add(leaf_bytes, leaf.bytes.len() as u64, "emitted leaf bytes")?;
            update_node_digest(&mut leaf_digest, &leaf)?;
        }
        if leaf_count != self.plan.leaf_count
            || entry_count != self.plan.entry_count
            || leaf_bytes != self.plan.leaf_bytes
            || *leaf_digest.finalize().as_bytes() != self.plan.leaf_digest
        {
            return Err(corrupt("directory leaf emission changed after layout pass"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct LeafCursor {
    reader: RunReader,
    target: usize,
    pending: Option<DirectoryEntry>,
    exhausted: bool,
}

impl LeafCursor {
    fn new(source: Arc<dyn ArtifactByteSource>, spec: RunSpec, target: usize) -> Result<Self> {
        if target <= NODE_HEADER_BYTES {
            return Err(limit("directory leaf cannot hold a payload"));
        }
        Ok(Self {
            reader: RunReader::open(source, spec)?,
            target,
            pending: None,
            exhausted: false,
        })
    }

    fn next_leaf(&mut self) -> Result<Option<EncodedNode>> {
        if self.exhausted {
            return Ok(None);
        }
        let mut entries = Vec::new();
        let mut payload_bytes = 0_usize;
        loop {
            let next = match self.pending.take() {
                Some(entry) => Some(entry),
                None => self.next_entry()?,
            };
            let Some(entry) = next else {
                self.exhausted = true;
                return if entries.is_empty() {
                    Ok(None)
                } else {
                    encode_leaf(&entries).map(Some)
                };
            };
            let bytes = entry_bytes(&entry)?;
            if NODE_HEADER_BYTES
                .checked_add(bytes)
                .is_none_or(|value| value > self.target)
            {
                return Err(limit("single directory entry exceeds leaf byte limit"));
            }
            let would_overflow = !entries.is_empty()
                && NODE_HEADER_BYTES
                    .checked_add(payload_bytes)
                    .and_then(|value| value.checked_add(bytes))
                    .is_none_or(|value| value > self.target);
            let digest_changes = entries.last().is_some_and(|previous: &DirectoryEntry| {
                previous.key.digest() != entry.key.digest()
            });
            if would_overflow && digest_changes {
                self.pending = Some(entry);
                return encode_leaf(&entries).map(Some);
            }
            payload_bytes = payload_bytes
                .checked_add(bytes)
                .ok_or_else(|| limit("directory leaf payload overflow"))?;
            if NODE_HEADER_BYTES + payload_bytes > self.target {
                return Err(limit("directory digest collision group exceeds leaf limit"));
            }
            entries.push(entry);
        }
    }

    fn next_entry(&mut self) -> Result<Option<DirectoryEntry>> {
        let Some(record) = self.reader.next_record()? else {
            return Ok(None);
        };
        match record.value {
            RunValue::Directory(entry) => Ok(Some(entry)),
            _ => Err(corrupt("directory run contains a non-directory record")),
        }
    }
}

#[derive(Debug)]
struct BranchCursor {
    leaves: LeafCursor,
    maximum_leaves: usize,
    next_leaf_offset: u64,
}

impl BranchCursor {
    fn new(leaves: LeafCursor, maximum_leaves: usize, leaf_start: u64) -> Self {
        Self {
            leaves,
            maximum_leaves,
            next_leaf_offset: leaf_start,
        }
    }

    fn next_branch(&mut self) -> Result<Option<EncodedNode>> {
        let mut routes = Vec::new();
        routes
            .try_reserve_exact(self.maximum_leaves)
            .map_err(|_| limit("directory branch route allocation failed"))?;
        for _ in 0..self.maximum_leaves {
            let Some(leaf) = self.leaves.next_leaf()? else {
                break;
            };
            routes.push(route_for(&leaf, self.next_leaf_offset)?);
            self.next_leaf_offset = checked_add(
                self.next_leaf_offset,
                leaf.bytes.len() as u64,
                "directory leaf offset",
            )?;
        }
        if routes.is_empty() {
            Ok(None)
        } else {
            encode_route_node(BRANCH_MAGIC, &routes).map(Some)
        }
    }
}

fn leaves_per_branch(config: &PagedFullTextConfig) -> Result<usize> {
    config
        .directory_leaf_bytes
        .saturating_sub(NODE_HEADER_BYTES)
        .checked_div(ROUTE_BYTES)
        .filter(|value| *value != 0)
        .ok_or_else(|| limit("directory branch cannot hold a route"))
}

fn update_node_digest(hasher: &mut blake3::Hasher, node: &EncodedNode) -> Result<()> {
    let bytes = u32::try_from(node.bytes.len())
        .map_err(|_| limit("directory node exceeds digest format"))?;
    hasher.update(&node.first);
    hasher.update(&node.last);
    hasher.update(&node.count.to_le_bytes());
    hasher.update(&bytes.to_le_bytes());
    hasher.update(&node.bytes);
    Ok(())
}

fn checked_add(left: u64, right: u64, label: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit(format!("{label} overflow")))
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| StableError::new("PAGED_FULLTEXT_STREAM_IO", error.to_string()))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}
