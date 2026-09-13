use std::cmp::Ordering;

use cognivium_common::{Result, StableError};

use crate::model::TenantLocation;

use super::bytes::tenant_digest;
use super::directory::{
    BRANCH_HEADER_BYTES, EncodedDirectoryBranch, EncodedDirectoryLeaf, HEADER_BYTES,
    LEAF_HEADER_BYTES, ROOT_ENTRY_BYTES, encode_direct_header, encode_hierarchical_header,
    encode_leaf_entry, encode_route, finish_branch, finish_leaf, validate_encoded_directory_branch,
    validate_encoded_directory_leaf, write_all,
};

/// Incrementally creates the exact canonical directory leaf bytes while
/// retaining no more than one bounded leaf payload and one tenant key.
#[derive(Debug)]
pub(crate) struct DirectoryLeafEncoder {
    maximum_leaf_bytes: usize,
    payload: Vec<u8>,
    first_digest: Option<[u8; 32]>,
    last_digest: [u8; 32],
    entry_count: u32,
    previous: Option<([u8; 32], String)>,
    routed: bool,
}

impl DirectoryLeafEncoder {
    pub(crate) fn new(maximum_leaf_bytes: usize) -> Result<Self> {
        Self::new_versioned(maximum_leaf_bytes, false)
    }

    pub(crate) fn new_routed(maximum_leaf_bytes: usize) -> Result<Self> {
        Self::new_versioned(maximum_leaf_bytes, true)
    }

    fn new_versioned(maximum_leaf_bytes: usize, routed: bool) -> Result<Self> {
        if maximum_leaf_bytes <= LEAF_HEADER_BYTES {
            return Err(limit("directory leaf limit cannot hold a payload"));
        }
        Ok(Self {
            maximum_leaf_bytes,
            payload: Vec::new(),
            first_digest: None,
            last_digest: [0; 32],
            entry_count: 0,
            previous: None,
            routed,
        })
    }

    pub(crate) fn push(
        &mut self,
        tenant: &str,
        location: TenantLocation,
    ) -> Result<Option<EncodedDirectoryLeaf>> {
        let digest = tenant_digest(tenant);
        if self.previous.as_ref().is_some_and(|previous| {
            previous
                .0
                .cmp(&digest)
                .then_with(|| previous.1.as_str().cmp(tenant))
                != Ordering::Less
        }) {
            return Err(corrupt(
                "streamed tenant locations are not strictly ordered",
            ));
        }
        let entry = encode_leaf_entry(digest, tenant, location, self.routed)?;
        if LEAF_HEADER_BYTES
            .checked_add(entry.len())
            .is_none_or(|bytes| bytes > self.maximum_leaf_bytes)
        {
            return Err(limit("tenant directory entry exceeds leaf byte limit"));
        }
        let completed = if !self.payload.is_empty()
            && LEAF_HEADER_BYTES
                .checked_add(self.payload.len())
                .and_then(|bytes| bytes.checked_add(entry.len()))
                .is_none_or(|bytes| bytes > self.maximum_leaf_bytes)
        {
            self.take_leaf()?
        } else {
            None
        };
        self.first_digest.get_or_insert(digest);
        self.last_digest = digest;
        self.entry_count = self
            .entry_count
            .checked_add(1)
            .ok_or_else(|| limit("directory leaf entry count overflow"))?;
        self.payload.extend_from_slice(&entry);
        self.previous = Some((digest, tenant.to_owned()));
        Ok(completed)
    }

    pub(crate) fn finish(mut self) -> Result<Option<EncodedDirectoryLeaf>> {
        self.take_leaf()
    }

    fn take_leaf(&mut self) -> Result<Option<EncodedDirectoryLeaf>> {
        if self.payload.is_empty() {
            return Ok(None);
        }
        let payload = std::mem::take(&mut self.payload);
        let first_digest = self
            .first_digest
            .take()
            .ok_or_else(|| corrupt("streamed directory leaf has no first digest"))?;
        let entry_count = std::mem::take(&mut self.entry_count);
        let leaf = finish_leaf(
            payload,
            first_digest,
            self.last_digest,
            entry_count,
            u16::from(self.routed),
        )?;
        if leaf.bytes.len() > self.maximum_leaf_bytes {
            return Err(corrupt("streamed directory leaf exceeded its limit"));
        }
        Ok(Some(leaf))
    }
}

/// Converts a leaf descriptor stream into exact hierarchical branch bytes.
/// Memory is bounded by one configured branch page.
#[derive(Debug)]
pub(crate) struct DirectoryBranchEncoder {
    maximum_branch_bytes: usize,
    next_leaf_offset: u64,
    payload: Vec<u8>,
    first_digest: Option<[u8; 32]>,
    last_digest: [u8; 32],
    entry_count: u32,
}

impl DirectoryBranchEncoder {
    pub(crate) fn new(maximum_branch_bytes: usize, leaf_start: u64) -> Result<Self> {
        if maximum_branch_bytes < BRANCH_HEADER_BYTES + ROOT_ENTRY_BYTES {
            return Err(limit("directory branch cannot hold a route entry"));
        }
        Ok(Self {
            maximum_branch_bytes,
            next_leaf_offset: leaf_start,
            payload: Vec::new(),
            first_digest: None,
            last_digest: [0; 32],
            entry_count: 0,
        })
    }

    pub(crate) fn push(
        &mut self,
        leaf: &EncodedDirectoryLeaf,
    ) -> Result<Option<EncodedDirectoryBranch>> {
        validate_encoded_directory_leaf(leaf)?;
        let completed = if !self.payload.is_empty()
            && BRANCH_HEADER_BYTES
                .checked_add(self.payload.len())
                .and_then(|bytes| bytes.checked_add(ROOT_ENTRY_BYTES))
                .is_none_or(|bytes| bytes > self.maximum_branch_bytes)
        {
            self.take_branch()?
        } else {
            None
        };
        self.first_digest.get_or_insert(leaf.first_digest);
        self.last_digest = leaf.last_digest;
        self.entry_count = self
            .entry_count
            .checked_add(1)
            .ok_or_else(|| limit("directory branch entry count overflow"))?;
        encode_route(
            &mut self.payload,
            leaf.first_digest,
            leaf.last_digest,
            self.next_leaf_offset,
            leaf.bytes.len(),
            leaf.entry_count,
            cognivium_common::checksum::hash(&leaf.bytes),
        )?;
        self.next_leaf_offset = self
            .next_leaf_offset
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("directory leaf offset overflow"))?;
        Ok(completed)
    }

    pub(crate) fn finish(mut self) -> Result<Option<EncodedDirectoryBranch>> {
        self.take_branch()
    }

    pub(crate) fn leaf_end(&self) -> u64 {
        self.next_leaf_offset
    }

    fn take_branch(&mut self) -> Result<Option<EncodedDirectoryBranch>> {
        if self.payload.is_empty() {
            return Ok(None);
        }
        let payload = std::mem::take(&mut self.payload);
        let first_digest = self
            .first_digest
            .take()
            .ok_or_else(|| corrupt("streamed directory branch has no first digest"))?;
        let entry_count = std::mem::take(&mut self.entry_count);
        let branch = finish_branch(payload, first_digest, self.last_digest, entry_count)?;
        if branch.bytes.len() > self.maximum_branch_bytes {
            return Err(corrupt("streamed directory branch exceeded its limit"));
        }
        Ok(Some(branch))
    }
}

pub(crate) trait EncodedLeafCursor {
    fn next_leaf(&mut self) -> Result<Option<EncodedDirectoryLeaf>>;
}

pub(crate) trait EncodedBranchCursor {
    fn next_branch(&mut self) -> Result<Option<EncodedDirectoryBranch>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectoryStreamSummary {
    pub(crate) leaf_count: u64,
    pub(crate) tenant_count: u64,
    pub(crate) record_count: u64,
    pub(crate) file_bytes: u64,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_direct_directory_cursor(
    root_source: &mut dyn EncodedLeafCursor,
    leaf_source: &mut dyn EncodedLeafCursor,
    leaf_count: u64,
    leaf_bytes: u64,
    tenant_count: u64,
    record_count: u64,
    config: &crate::PagedVectorConfig,
    routed: bool,
    output: &mut dyn std::io::Write,
) -> Result<DirectoryStreamSummary> {
    let root_bytes = leaf_count
        .checked_mul(ROOT_ENTRY_BYTES as u64)
        .ok_or_else(|| limit("directory root byte count overflow"))?;
    if root_bytes > crate::config::DIRECT_ROOT_TARGET_BYTES as u64 {
        return Err(limit("directory requires hierarchical streaming layout"));
    }
    let root_capacity =
        usize::try_from(root_bytes).map_err(|_| limit("directory root exceeds address space"))?;
    let mut root = Vec::with_capacity(root_capacity);
    let mut next_leaf_offset = (HEADER_BYTES as u64)
        .checked_add(root_bytes)
        .ok_or_else(|| limit("directory leaf start overflow"))?;
    let mut observed_leaves = 0_u64;
    let mut observed_tenants = 0_u64;
    let mut observed_leaf_bytes = 0_u64;
    let mut previous_last = None::<[u8; 32]>;
    let mut first_pass = blake3::Hasher::new();
    first_pass.update(b"cognivium.vector.directory-leaves.v1");
    while let Some(leaf) = root_source.next_leaf()? {
        validate_encoded_directory_leaf(&leaf)?;
        if previous_last.is_some_and(|previous| previous > leaf.first_digest) {
            return Err(corrupt("directory leaf ranges are not ordered"));
        }
        encode_route(
            &mut root,
            leaf.first_digest,
            leaf.last_digest,
            next_leaf_offset,
            leaf.bytes.len(),
            leaf.entry_count,
            cognivium_common::checksum::hash(&leaf.bytes),
        )?;
        update_leaf_digest(&mut first_pass, &leaf)?;
        observed_leaves = observed_leaves
            .checked_add(1)
            .ok_or_else(|| limit("directory leaf count overflow"))?;
        observed_tenants = observed_tenants
            .checked_add(u64::from(leaf.entry_count))
            .ok_or_else(|| limit("directory tenant count overflow"))?;
        observed_leaf_bytes = observed_leaf_bytes
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("directory leaf bytes overflow"))?;
        next_leaf_offset = next_leaf_offset
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("directory leaf offset overflow"))?;
        previous_last = Some(leaf.last_digest);
    }
    if observed_leaves != leaf_count
        || observed_tenants != tenant_count
        || observed_leaf_bytes != leaf_bytes
        || root.len() != root_capacity
    {
        return Err(corrupt("directory root pass disagrees with layout summary"));
    }
    let header = encode_direct_header(
        leaf_count,
        tenant_count,
        record_count,
        &root,
        leaf_bytes,
        config,
        routed,
    )?;
    write_all(output, &header)?;
    write_all(output, &root)?;

    let expected_digest = *first_pass.finalize().as_bytes();
    let mut second_pass = blake3::Hasher::new();
    second_pass.update(b"cognivium.vector.directory-leaves.v1");
    let mut emitted_leaves = 0_u64;
    let mut emitted_leaf_bytes = 0_u64;
    while let Some(leaf) = leaf_source.next_leaf()? {
        validate_encoded_directory_leaf(&leaf)?;
        update_leaf_digest(&mut second_pass, &leaf)?;
        write_all(output, &leaf.bytes)?;
        emitted_leaves = emitted_leaves
            .checked_add(1)
            .ok_or_else(|| limit("emitted directory leaf count overflow"))?;
        emitted_leaf_bytes = emitted_leaf_bytes
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("emitted directory leaf bytes overflow"))?;
    }
    if emitted_leaves != leaf_count
        || emitted_leaf_bytes != leaf_bytes
        || *second_pass.finalize().as_bytes() != expected_digest
    {
        return Err(corrupt(
            "directory leaf emission changed after its root pass",
        ));
    }
    let file_bytes = (HEADER_BYTES as u64)
        .checked_add(root_bytes)
        .and_then(|bytes| bytes.checked_add(leaf_bytes))
        .ok_or_else(|| limit("directory file byte count overflow"))?;
    Ok(DirectoryStreamSummary {
        leaf_count,
        tenant_count,
        record_count,
        file_bytes,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_hierarchical_directory_cursor(
    root_source: &mut dyn EncodedBranchCursor,
    branch_source: &mut dyn EncodedBranchCursor,
    leaf_source: &mut dyn EncodedLeafCursor,
    branch_count: u64,
    branch_bytes: u64,
    leaf_count: u64,
    leaf_bytes: u64,
    tenant_count: u64,
    record_count: u64,
    config: &crate::PagedVectorConfig,
    routed: bool,
    output: &mut dyn std::io::Write,
) -> Result<DirectoryStreamSummary> {
    let root_bytes = branch_count
        .checked_mul(ROOT_ENTRY_BYTES as u64)
        .ok_or_else(|| limit("directory top root byte count overflow"))?;
    let root_capacity = usize::try_from(root_bytes)
        .map_err(|_| limit("directory top root exceeds address space"))?;
    if root_capacity > crate::config::MAX_ROOT_BYTES {
        return Err(limit("directory top root exceeds resident byte limit"));
    }
    let mut root = Vec::with_capacity(root_capacity);
    let mut branch_offset = (HEADER_BYTES as u64)
        .checked_add(root_bytes)
        .ok_or_else(|| limit("directory branch offset overflow"))?;
    let mut observed_branches = 0_u64;
    let mut observed_branch_bytes = 0_u64;
    let mut observed_leaves = 0_u64;
    let mut previous_last = None::<[u8; 32]>;
    let mut first_pass = blake3::Hasher::new();
    first_pass.update(b"cognivium.vector.directory-branches.v1");
    while let Some(branch) = root_source.next_branch()? {
        validate_encoded_directory_branch(&branch, config.directory_leaf_bytes)?;
        if previous_last.is_some_and(|previous| previous > branch.first_digest) {
            return Err(corrupt("directory branch ranges are not ordered"));
        }
        encode_route(
            &mut root,
            branch.first_digest,
            branch.last_digest,
            branch_offset,
            branch.bytes.len(),
            branch.entry_count,
            cognivium_common::checksum::hash(&branch.bytes),
        )?;
        update_branch_digest(&mut first_pass, &branch)?;
        observed_branches = observed_branches
            .checked_add(1)
            .ok_or_else(|| limit("directory branch count overflow"))?;
        observed_branch_bytes = observed_branch_bytes
            .checked_add(branch.bytes.len() as u64)
            .ok_or_else(|| limit("directory branch bytes overflow"))?;
        observed_leaves = observed_leaves
            .checked_add(u64::from(branch.entry_count))
            .ok_or_else(|| limit("directory branch leaf count overflow"))?;
        branch_offset = branch_offset
            .checked_add(branch.bytes.len() as u64)
            .ok_or_else(|| limit("directory branch range overflow"))?;
        previous_last = Some(branch.last_digest);
    }
    if observed_branches != branch_count
        || observed_branch_bytes != branch_bytes
        || observed_leaves != leaf_count
        || root.len() != root_capacity
    {
        return Err(corrupt(
            "directory top root pass disagrees with branch summary",
        ));
    }
    let header = encode_hierarchical_header(
        branch_count,
        leaf_count,
        tenant_count,
        record_count,
        &root,
        branch_bytes,
        leaf_bytes,
        config,
        routed,
    )?;
    write_all(output, &header)?;
    write_all(output, &root)?;

    let expected_branch_digest = *first_pass.finalize().as_bytes();
    let mut second_pass = blake3::Hasher::new();
    second_pass.update(b"cognivium.vector.directory-branches.v1");
    let mut emitted_branches = 0_u64;
    let mut emitted_branch_bytes = 0_u64;
    while let Some(branch) = branch_source.next_branch()? {
        validate_encoded_directory_branch(&branch, config.directory_leaf_bytes)?;
        update_branch_digest(&mut second_pass, &branch)?;
        write_all(output, &branch.bytes)?;
        emitted_branches = emitted_branches
            .checked_add(1)
            .ok_or_else(|| limit("emitted directory branch count overflow"))?;
        emitted_branch_bytes = emitted_branch_bytes
            .checked_add(branch.bytes.len() as u64)
            .ok_or_else(|| limit("emitted directory branch bytes overflow"))?;
    }
    if emitted_branches != branch_count
        || emitted_branch_bytes != branch_bytes
        || *second_pass.finalize().as_bytes() != expected_branch_digest
    {
        return Err(corrupt("directory branches changed after top root pass"));
    }

    let mut emitted_leaves = 0_u64;
    let mut emitted_tenants = 0_u64;
    let mut emitted_leaf_bytes = 0_u64;
    while let Some(leaf) = leaf_source.next_leaf()? {
        validate_encoded_directory_leaf(&leaf)?;
        write_all(output, &leaf.bytes)?;
        emitted_leaves = emitted_leaves
            .checked_add(1)
            .ok_or_else(|| limit("emitted directory leaf count overflow"))?;
        emitted_tenants = emitted_tenants
            .checked_add(u64::from(leaf.entry_count))
            .ok_or_else(|| limit("emitted tenant count overflow"))?;
        emitted_leaf_bytes = emitted_leaf_bytes
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("emitted directory leaf bytes overflow"))?;
    }
    if emitted_leaves != leaf_count
        || emitted_tenants != tenant_count
        || emitted_leaf_bytes != leaf_bytes
    {
        return Err(corrupt(
            "directory leaf emission disagrees with layout summary",
        ));
    }
    let file_bytes = (HEADER_BYTES as u64)
        .checked_add(root_bytes)
        .and_then(|bytes| bytes.checked_add(branch_bytes))
        .and_then(|bytes| bytes.checked_add(leaf_bytes))
        .ok_or_else(|| limit("hierarchical directory file bytes overflow"))?;
    Ok(DirectoryStreamSummary {
        leaf_count,
        tenant_count,
        record_count,
        file_bytes,
    })
}

fn update_leaf_digest(digest: &mut blake3::Hasher, leaf: &EncodedDirectoryLeaf) -> Result<()> {
    let bytes = u32::try_from(leaf.bytes.len())
        .map_err(|_| limit("directory leaf exceeds digest format"))?;
    digest.update(&leaf.first_digest);
    digest.update(&leaf.last_digest);
    digest.update(&leaf.entry_count.to_le_bytes());
    digest.update(&bytes.to_le_bytes());
    digest.update(&leaf.bytes);
    Ok(())
}

fn update_branch_digest(
    digest: &mut blake3::Hasher,
    branch: &EncodedDirectoryBranch,
) -> Result<()> {
    let bytes = u32::try_from(branch.bytes.len())
        .map_err(|_| limit("directory branch exceeds digest format"))?;
    digest.update(&branch.first_digest);
    digest.update(&branch.last_digest);
    digest.update(&branch.entry_count.to_le_bytes());
    digest.update(&bytes.to_le_bytes());
    digest.update(&branch.bytes);
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
