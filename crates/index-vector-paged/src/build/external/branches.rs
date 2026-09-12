use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};

use crate::PagedVectorConfig;
use crate::build::external::layout::{LayoutReader, LayoutSummary};
use crate::build::external::run::RunSpec;
use crate::format::bytes::{SliceReader, overwrite_u32, put_u16, put_u32, put_u64};
use crate::format::{
    DataPlan, DirectoryBranchEncoder, EncodedBranchCursor, EncodedDirectoryBranch,
    validate_encoded_directory_branch,
};

const FILE_MAGIC: &[u8; 8] = b"CVPVBRN1";
const FRAME_MAGIC: &[u8; 8] = b"CVPVBPG1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const FILE_HEADER_BYTES: usize = 96;
const FRAME_HEADER_BYTES: usize = 96;
const DIRECTORY_HEADER_BYTES: u64 = 96;
const ROUTE_BYTES: u64 = 88;
const BRANCH_HEADER_BYTES: u64 = 96;
const HEADER_CRC_OFFSET: usize = 92;
const FRAME_CRC_OFFSET: usize = 92;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BranchSummary {
    pub(crate) leaf_count: u64,
    pub(crate) branch_count: u64,
    pub(crate) branch_bytes: u64,
    pub(crate) leaf_start: u64,
    pub(crate) file_bytes: u64,
}

impl BranchSummary {
    pub(crate) fn for_layout(layout: LayoutSummary, config: &PagedVectorConfig) -> Result<Self> {
        if layout.leaf_count == 0 {
            return Err(contract("empty layout cannot use hierarchical branches"));
        }
        let entries = config
            .directory_leaf_bytes
            .checked_sub(BRANCH_HEADER_BYTES as usize)
            .map(|bytes| bytes / ROUTE_BYTES as usize)
            .filter(|entries| *entries != 0)
            .ok_or_else(|| limit("directory branch cannot hold a route entry"))?
            as u64;
        let branch_count = layout.leaf_count.div_ceil(entries);
        let top_bytes = branch_count
            .checked_mul(ROUTE_BYTES)
            .ok_or_else(|| limit("directory top root bytes overflow"))?;
        if top_bytes > crate::config::MAX_ROOT_BYTES as u64 {
            return Err(limit("directory top root exceeds resident byte limit"));
        }
        let branch_bytes = layout
            .leaf_count
            .checked_mul(ROUTE_BYTES)
            .and_then(|bytes| bytes.checked_add(branch_count.checked_mul(BRANCH_HEADER_BYTES)?))
            .ok_or_else(|| limit("directory branch bytes overflow"))?;
        let leaf_start = DIRECTORY_HEADER_BYTES
            .checked_add(top_bytes)
            .and_then(|bytes| bytes.checked_add(branch_bytes))
            .ok_or_else(|| limit("directory leaf offset overflow"))?;
        let file_bytes = (FILE_HEADER_BYTES as u64)
            .checked_add(
                branch_count
                    .checked_mul(FRAME_HEADER_BYTES as u64)
                    .ok_or_else(|| limit("branch scratch frame bytes overflow"))?,
            )
            .and_then(|bytes| bytes.checked_add(branch_bytes))
            .ok_or_else(|| limit("branch scratch bytes overflow"))?;
        Ok(Self {
            leaf_count: layout.leaf_count,
            branch_count,
            branch_bytes,
            leaf_start,
            file_bytes,
        })
    }
}

#[derive(Debug)]
pub(crate) struct BranchEmitter {
    layout_source: Arc<dyn ArtifactByteSource>,
    layout: LayoutSummary,
    spec: RunSpec,
    plan: DataPlan,
    config: PagedVectorConfig,
    expected: BranchSummary,
    complete: bool,
}

impl BranchEmitter {
    pub(crate) fn new(
        layout_source: Arc<dyn ArtifactByteSource>,
        layout: LayoutSummary,
        spec: RunSpec,
        plan: DataPlan,
        config: &PagedVectorConfig,
    ) -> Result<Self> {
        let expected = BranchSummary::for_layout(layout, config)?;
        Ok(Self {
            layout_source,
            layout,
            spec,
            plan,
            config: config.clone(),
            expected,
            complete: false,
        })
    }

    pub(crate) fn summary(&self) -> Option<BranchSummary> {
        self.complete.then_some(self.expected)
    }
}

impl ArtifactFileEmitter for BranchEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.expected.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.complete {
            return Err(corrupt("branch emitter cannot be consumed twice"));
        }
        write_all(
            output,
            &encode_header(self.spec, self.expected, &self.config)?,
        )?;
        let mut layout = LayoutReader::open(
            self.layout_source.clone(),
            self.spec,
            self.plan,
            &self.config,
        )?;
        if layout.summary() != self.layout {
            return Err(corrupt("branch input layout changed before emission"));
        }
        let mut encoder = DirectoryBranchEncoder::new(
            self.config.directory_leaf_bytes,
            self.expected.leaf_start,
        )?;
        let mut branches = 0_u64;
        let mut bytes = 0_u64;
        while let Some(leaf) = layout.next_leaf()? {
            if let Some(branch) = encoder.push(&leaf)? {
                write_branch(output, branch, &mut branches, &mut bytes)?;
            }
        }
        if encoder.leaf_end()
            != self
                .expected
                .leaf_start
                .checked_add(self.layout.leaf_bytes)
                .ok_or_else(|| limit("directory leaf end overflow"))?
        {
            return Err(corrupt("branch leaf coverage disagrees with layout"));
        }
        if let Some(branch) = encoder.finish()? {
            write_branch(output, branch, &mut branches, &mut bytes)?;
        }
        if branches != self.expected.branch_count || bytes != self.expected.branch_bytes {
            return Err(corrupt("branch output disagrees with frozen geometry"));
        }
        self.complete = true;
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct BranchReader {
    source: Arc<dyn ArtifactByteSource>,
    expected: BranchSummary,
    next_offset: u64,
    branches: u64,
    bytes: u64,
    maximum_leaf_bytes: usize,
    maximum_branch_bytes: usize,
    exhausted: bool,
}

impl BranchReader {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        expected: BranchSummary,
        config: &PagedVectorConfig,
    ) -> Result<Self> {
        if source.len() != expected.file_bytes {
            return Err(corrupt("branch scratch length changed"));
        }
        let header = read_exact(&source, 0, FILE_HEADER_BYTES)?;
        parse_header(&header, spec, expected, config)?;
        Ok(Self {
            source,
            expected,
            next_offset: FILE_HEADER_BYTES as u64,
            branches: 0,
            bytes: 0,
            maximum_leaf_bytes: config.directory_leaf_bytes,
            maximum_branch_bytes: config.directory_leaf_bytes,
            exhausted: false,
        })
    }

    pub(crate) fn next_branch(&mut self) -> Result<Option<EncodedDirectoryBranch>> {
        if self.exhausted {
            return Ok(None);
        }
        if self.next_offset == self.source.len() {
            if self.branches != self.expected.branch_count
                || self.bytes != self.expected.branch_bytes
            {
                return Err(corrupt("branch scratch totals disagree with header"));
            }
            self.exhausted = true;
            return Ok(None);
        }
        let header = read_exact(&self.source, self.next_offset, FRAME_HEADER_BYTES)?;
        let shape = parse_frame(&header)?;
        let start = self
            .next_offset
            .checked_add(FRAME_HEADER_BYTES as u64)
            .ok_or_else(|| corrupt("branch frame offset overflow"))?;
        let end = start
            .checked_add(u64::from(shape.bytes))
            .ok_or_else(|| corrupt("branch frame range overflow"))?;
        if end > self.source.len() || shape.bytes as usize > self.maximum_branch_bytes {
            return Err(corrupt("branch frame exceeds scratch bounds"));
        }
        let bytes = read_exact(&self.source, start, shape.bytes as usize)?;
        if checksum::hash(&bytes) != shape.crc32 {
            return Err(corrupt("branch scratch payload checksum is invalid"));
        }
        self.next_offset = end;
        self.branches = self
            .branches
            .checked_add(1)
            .ok_or_else(|| corrupt("branch scratch count overflow"))?;
        self.bytes = self
            .bytes
            .checked_add(u64::from(shape.bytes))
            .ok_or_else(|| corrupt("branch scratch byte count overflow"))?;
        let branch = EncodedDirectoryBranch {
            bytes,
            first_digest: shape.first_digest,
            last_digest: shape.last_digest,
            entry_count: shape.entry_count,
        };
        validate_encoded_directory_branch(&branch, self.maximum_leaf_bytes)?;
        Ok(Some(branch))
    }
}

impl EncodedBranchCursor for BranchReader {
    fn next_branch(&mut self) -> Result<Option<EncodedDirectoryBranch>> {
        BranchReader::next_branch(self)
    }
}

#[derive(Debug, Clone, Copy)]
struct FrameShape {
    bytes: u32,
    entry_count: u32,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    crc32: u32,
}

fn write_branch(
    output: &mut dyn Write,
    branch: EncodedDirectoryBranch,
    count: &mut u64,
    total: &mut u64,
) -> Result<()> {
    let branch_bytes =
        u32::try_from(branch.bytes.len()).map_err(|_| limit("directory branch exceeds u32"))?;
    let mut header = Vec::with_capacity(FRAME_HEADER_BYTES);
    header.extend_from_slice(FRAME_MAGIC);
    put_u16(&mut header, MAJOR);
    put_u16(&mut header, MINOR);
    put_u32(&mut header, FRAME_HEADER_BYTES as u32);
    put_u32(&mut header, branch_bytes);
    put_u32(&mut header, branch.entry_count);
    header.extend_from_slice(&branch.first_digest);
    header.extend_from_slice(&branch.last_digest);
    put_u32(&mut header, checksum::hash(&branch.bytes));
    put_u32(&mut header, 0);
    let crc = checksum::hash(&header[..FRAME_CRC_OFFSET]);
    overwrite_u32(&mut header, FRAME_CRC_OFFSET, crc)?;
    write_all(output, &header)?;
    write_all(output, &branch.bytes)?;
    *count = count
        .checked_add(1)
        .ok_or_else(|| limit("branch count overflow"))?;
    *total = total
        .checked_add(u64::from(branch_bytes))
        .ok_or_else(|| limit("branch bytes overflow"))?;
    Ok(())
}

fn encode_header(
    spec: RunSpec,
    summary: BranchSummary,
    config: &PagedVectorConfig,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(FILE_HEADER_BYTES);
    bytes.extend_from_slice(FILE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, FILE_HEADER_BYTES as u32);
    bytes.extend_from_slice(&spec.config_digest);
    put_u64(&mut bytes, summary.leaf_count);
    put_u64(&mut bytes, summary.branch_count);
    put_u64(&mut bytes, summary.branch_bytes);
    put_u64(&mut bytes, summary.file_bytes);
    put_u64(&mut bytes, summary.leaf_start);
    put_u32(
        &mut bytes,
        u32::try_from(config.directory_leaf_bytes)
            .map_err(|_| limit("branch byte limit exceeds u32"))?,
    );
    put_u32(&mut bytes, 0);
    let crc = checksum::hash(&bytes[..HEADER_CRC_OFFSET]);
    overwrite_u32(&mut bytes, HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_header(
    bytes: &[u8],
    spec: RunSpec,
    expected: BranchSummary,
    config: &PagedVectorConfig,
) -> Result<()> {
    if bytes.len() != FILE_HEADER_BYTES || bytes[..8] != FILE_MAGIC[..] {
        return Err(corrupt("branch scratch header is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let digest = reader.take(32)?;
    let actual = BranchSummary {
        leaf_count: reader.u64()?,
        branch_count: reader.u64()?,
        branch_bytes: reader.u64()?,
        file_bytes: reader.u64()?,
        leaf_start: reader.u64()?,
    };
    let limit = reader.u32()? as usize;
    let crc = reader.u32()?;
    reader.finish()?;
    if major != MAJOR
        || minor != MINOR
        || header_bytes as usize != FILE_HEADER_BYTES
        || digest != spec.config_digest
        || actual != expected
        || limit != config.directory_leaf_bytes
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != crc
    {
        return Err(corrupt("branch scratch header binding is invalid"));
    }
    Ok(())
}

fn parse_frame(bytes: &[u8]) -> Result<FrameShape> {
    if bytes.len() != FRAME_HEADER_BYTES || bytes[..8] != FRAME_MAGIC[..] {
        return Err(corrupt("branch scratch frame is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let branch_bytes = reader.u32()?;
    let entry_count = reader.u32()?;
    let first_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("branch first digest"))?;
    let last_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("branch last digest"))?;
    let crc32 = reader.u32()?;
    let frame_crc = reader.u32()?;
    reader.finish()?;
    if major != MAJOR
        || minor != MINOR
        || header_bytes as usize != FRAME_HEADER_BYTES
        || branch_bytes == 0
        || entry_count == 0
        || first_digest > last_digest
        || checksum::hash(&bytes[..FRAME_CRC_OFFSET]) != frame_crc
    {
        return Err(corrupt("branch scratch frame binding is invalid"));
    }
    Ok(FrameShape {
        bytes: branch_bytes,
        entry_count,
        first_digest,
        last_digest,
        crc32,
    })
}

fn read_exact(source: &Arc<dyn ArtifactByteSource>, offset: u64, bytes: usize) -> Result<Vec<u8>> {
    let mut output = vec![0; bytes];
    source
        .read_exact_at(offset, &mut output)
        .map_err(|value| StableError::new("ARTIFACT_RANGE_IO", value.to_string()))?;
    Ok(output)
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|value| StableError::new("ARTIFACT_STREAM_IO", value.to_string()))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
