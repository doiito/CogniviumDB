use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::PageCodecRuntime;

use crate::PagedVectorConfig;
use crate::build::external::final_data::{FinalDataLayout, plan_final_data};
use crate::build::external::run::RunSpec;
use crate::config::MAX_STRING_BYTES;
use crate::format::bytes::{SliceReader, overwrite_u32, put_u16, put_u32, put_u64};
use crate::format::{
    DataPlan, DirectoryLeafEncoder, EncodedDirectoryLeaf, EncodedLeafCursor,
    validate_encoded_directory_leaf,
};

const FILE_MAGIC: &[u8; 8] = b"CVPVLAY1";
const LEAF_MAGIC: &[u8; 8] = b"CVPVLLF1";
const FOOTER_MAGIC: &[u8; 8] = b"CVPVLND1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const FILE_HEADER_BYTES: usize = 96;
const LEAF_FRAME_BYTES: usize = 96;
const FILE_FOOTER_BYTES: usize = 160;
const HEADER_CRC_OFFSET: usize = 92;
const FRAME_CRC_OFFSET: usize = 92;
const FOOTER_CRC_OFFSET: usize = 136;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LayoutSummary {
    pub(crate) data: FinalDataLayout,
    pub(crate) leaf_count: u64,
    pub(crate) leaf_bytes: u64,
    pub(crate) file_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct LayoutEmitter {
    run: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: PagedVectorConfig,
    codecs: PageCodecRuntime,
    maximum_bytes: u64,
    summary: Option<LayoutSummary>,
}

impl LayoutEmitter {
    pub(crate) fn new(
        run: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        plan: DataPlan,
        config: &PagedVectorConfig,
        codecs: &PageCodecRuntime,
    ) -> Result<Self> {
        let maximum_bytes = maximum_layout_bytes(plan.tenant_count)?;
        Ok(Self {
            run,
            spec,
            plan,
            config: config.clone(),
            codecs: codecs.clone(),
            maximum_bytes,
            summary: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<LayoutSummary> {
        self.summary
    }
}

impl ArtifactFileEmitter for LayoutEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("layout emitter cannot be consumed twice"));
        }
        let header = encode_header(self.spec, self.plan, &self.config)?;
        write_all(output, &header)?;
        let mut file_bytes = FILE_HEADER_BYTES as u64;
        let mut leaf_count = 0_u64;
        let mut leaf_bytes = 0_u64;
        let mut leaf_encoder = DirectoryLeafEncoder::new(self.config.directory_leaf_bytes)?;
        let data = plan_final_data(
            self.run.clone(),
            self.spec,
            self.plan,
            &self.config,
            &self.codecs,
            &mut |tenant, location| {
                if let Some(leaf) = leaf_encoder.push(tenant, location)? {
                    write_leaf(
                        output,
                        leaf,
                        &mut file_bytes,
                        &mut leaf_count,
                        &mut leaf_bytes,
                    )?;
                }
                Ok(())
            },
        )?;
        if let Some(leaf) = leaf_encoder.finish()? {
            write_leaf(
                output,
                leaf,
                &mut file_bytes,
                &mut leaf_count,
                &mut leaf_bytes,
            )?;
        }
        let final_bytes = file_bytes
            .checked_add(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| limit("layout file byte count overflow"))?;
        let summary = LayoutSummary {
            data,
            leaf_count,
            leaf_bytes,
            file_bytes: final_bytes,
        };
        let footer = encode_footer(summary)?;
        write_all(output, &footer)?;
        if final_bytes > self.maximum_bytes {
            return Err(contract("layout emitter exceeded its declared byte bound"));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct LayoutReader {
    source: Arc<dyn ArtifactByteSource>,
    expected: LayoutSummary,
    footer_offset: u64,
    next_offset: u64,
    leaf_count: u64,
    leaf_bytes: u64,
    tenant_count: u64,
    previous_last: Option<[u8; 32]>,
    maximum_leaf_bytes: usize,
    exhausted: bool,
}

impl LayoutReader {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        plan: DataPlan,
        config: &PagedVectorConfig,
    ) -> Result<Self> {
        let minimum = (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64;
        if source.len() < minimum {
            return Err(corrupt("layout scratch is truncated"));
        }
        let header = read_exact(&source, 0, FILE_HEADER_BYTES)?;
        parse_header(&header, spec, plan, config)?;
        let footer_offset = source
            .len()
            .checked_sub(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("layout footer offset is invalid"))?;
        let footer = read_exact(&source, footer_offset, FILE_FOOTER_BYTES)?;
        let expected = parse_footer(&footer, plan, source.len())?;
        Ok(Self {
            source,
            expected,
            footer_offset,
            next_offset: FILE_HEADER_BYTES as u64,
            leaf_count: 0,
            leaf_bytes: 0,
            tenant_count: 0,
            previous_last: None,
            maximum_leaf_bytes: config.directory_leaf_bytes,
            exhausted: false,
        })
    }

    pub(crate) fn summary(&self) -> LayoutSummary {
        self.expected
    }

    pub(crate) fn next_leaf(&mut self) -> Result<Option<EncodedDirectoryLeaf>> {
        if self.exhausted {
            return Ok(None);
        }
        if self.next_offset == self.footer_offset {
            if self.leaf_count != self.expected.leaf_count
                || self.leaf_bytes != self.expected.leaf_bytes
                || self.tenant_count != self.expected.data.plan.tenant_count
            {
                return Err(corrupt("layout leaf totals disagree with footer"));
            }
            self.exhausted = true;
            return Ok(None);
        }
        if self.next_offset > self.footer_offset {
            return Err(corrupt("layout leaf frame crosses footer"));
        }
        let frame = read_exact(&self.source, self.next_offset, LEAF_FRAME_BYTES)?;
        let shape = parse_leaf_frame(&frame, self.maximum_leaf_bytes)?;
        if self
            .previous_last
            .is_some_and(|previous| previous > shape.first_digest)
        {
            return Err(corrupt("layout leaf ranges are not ordered"));
        }
        let bytes_offset = self
            .next_offset
            .checked_add(LEAF_FRAME_BYTES as u64)
            .ok_or_else(|| corrupt("layout leaf offset overflow"))?;
        let next_offset = bytes_offset
            .checked_add(u64::from(shape.bytes))
            .ok_or_else(|| corrupt("layout leaf range overflow"))?;
        if next_offset > self.footer_offset {
            return Err(corrupt("layout leaf payload crosses footer"));
        }
        let bytes = read_exact(&self.source, bytes_offset, shape.bytes as usize)?;
        if checksum::hash(&bytes) != shape.crc32 {
            return Err(corrupt("layout leaf checksum is invalid"));
        }
        self.next_offset = next_offset;
        self.leaf_count = self
            .leaf_count
            .checked_add(1)
            .ok_or_else(|| corrupt("layout leaf count overflow"))?;
        self.leaf_bytes = self
            .leaf_bytes
            .checked_add(u64::from(shape.bytes))
            .ok_or_else(|| corrupt("layout leaf byte count overflow"))?;
        self.tenant_count = self
            .tenant_count
            .checked_add(u64::from(shape.entry_count))
            .ok_or_else(|| corrupt("layout tenant count overflow"))?;
        self.previous_last = Some(shape.last_digest);
        let leaf = EncodedDirectoryLeaf {
            bytes,
            first_digest: shape.first_digest,
            last_digest: shape.last_digest,
            entry_count: shape.entry_count,
            minor: 0,
        };
        validate_encoded_directory_leaf(&leaf)?;
        Ok(Some(leaf))
    }
}

impl EncodedLeafCursor for LayoutReader {
    fn next_leaf(&mut self) -> Result<Option<EncodedDirectoryLeaf>> {
        LayoutReader::next_leaf(self)
    }
}

#[derive(Debug, Clone, Copy)]
struct LeafFrameShape {
    bytes: u32,
    entry_count: u32,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    crc32: u32,
}

fn write_leaf(
    output: &mut dyn Write,
    leaf: EncodedDirectoryLeaf,
    file_bytes: &mut u64,
    leaf_count: &mut u64,
    leaf_bytes: &mut u64,
) -> Result<()> {
    let bytes = u32::try_from(leaf.bytes.len()).map_err(|_| limit("layout leaf exceeds u32"))?;
    let crc32 = checksum::hash(&leaf.bytes);
    let mut frame = Vec::with_capacity(LEAF_FRAME_BYTES);
    frame.extend_from_slice(LEAF_MAGIC);
    put_u16(&mut frame, MAJOR);
    put_u16(&mut frame, MINOR);
    put_u32(&mut frame, LEAF_FRAME_BYTES as u32);
    put_u32(&mut frame, bytes);
    put_u32(&mut frame, leaf.entry_count);
    frame.extend_from_slice(&leaf.first_digest);
    frame.extend_from_slice(&leaf.last_digest);
    put_u32(&mut frame, crc32);
    put_u32(&mut frame, 0);
    let frame_crc = checksum::hash(&frame[..FRAME_CRC_OFFSET]);
    overwrite_u32(&mut frame, FRAME_CRC_OFFSET, frame_crc)?;
    write_all(output, &frame)?;
    write_all(output, &leaf.bytes)?;
    *file_bytes = file_bytes
        .checked_add(LEAF_FRAME_BYTES as u64)
        .and_then(|value| value.checked_add(u64::from(bytes)))
        .ok_or_else(|| limit("layout file byte count overflow"))?;
    *leaf_count = leaf_count
        .checked_add(1)
        .ok_or_else(|| limit("layout leaf count overflow"))?;
    *leaf_bytes = leaf_bytes
        .checked_add(u64::from(bytes))
        .ok_or_else(|| limit("layout leaf bytes overflow"))?;
    Ok(())
}

fn encode_header(spec: RunSpec, plan: DataPlan, config: &PagedVectorConfig) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(FILE_HEADER_BYTES);
    bytes.extend_from_slice(FILE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, FILE_HEADER_BYTES as u32);
    bytes.extend_from_slice(&spec.config_digest);
    put_u64(&mut bytes, plan.record_count);
    put_u64(&mut bytes, plan.tenant_count);
    put_u64(&mut bytes, plan.page_count);
    put_u64(&mut bytes, plan.payload_bytes);
    put_u64(&mut bytes, plan.page_header_bytes);
    put_u32(
        &mut bytes,
        u32::try_from(config.directory_leaf_bytes)
            .map_err(|_| limit("directory leaf limit exceeds u32"))?,
    );
    put_u32(&mut bytes, 0);
    let crc = checksum::hash(&bytes[..HEADER_CRC_OFFSET]);
    overwrite_u32(&mut bytes, HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_header(
    bytes: &[u8],
    spec: RunSpec,
    plan: DataPlan,
    config: &PagedVectorConfig,
) -> Result<()> {
    if bytes.len() != FILE_HEADER_BYTES || bytes[..8] != FILE_MAGIC[..] {
        return Err(corrupt("layout header is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let config_digest: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("layout config digest is invalid"))?;
    let actual = DataPlan {
        record_count: reader.u64()?,
        tenant_count: reader.u64()?,
        page_count: reader.u64()?,
        payload_bytes: reader.u64()?,
        page_header_bytes: reader.u64()?,
    };
    let leaf_bytes = reader.u32()? as usize;
    let crc = reader.u32()?;
    reader.finish()?;
    if major != MAJOR
        || minor != MINOR
        || header_bytes as usize != FILE_HEADER_BYTES
        || config_digest != spec.config_digest
        || actual != plan
        || leaf_bytes != config.directory_leaf_bytes
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != crc
    {
        return Err(corrupt("layout header binding is invalid"));
    }
    Ok(())
}

fn encode_footer(summary: LayoutSummary) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(FILE_FOOTER_BYTES);
    bytes.extend_from_slice(FOOTER_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, FILE_FOOTER_BYTES as u32);
    put_u64(&mut bytes, summary.leaf_count);
    put_u64(&mut bytes, summary.data.plan.tenant_count);
    put_u64(&mut bytes, summary.leaf_bytes);
    put_u64(&mut bytes, summary.file_bytes);
    put_u64(&mut bytes, summary.data.summary.raw_pages);
    put_u64(&mut bytes, summary.data.summary.compressed_pages);
    put_u64(&mut bytes, summary.data.summary.file_bytes);
    bytes.extend_from_slice(&summary.data.data_digest);
    bytes.extend_from_slice(&summary.data.location_digest);
    bytes.resize(FILE_FOOTER_BYTES, 0);
    let crc = checksum::hash(&bytes[..FOOTER_CRC_OFFSET]);
    overwrite_u32(&mut bytes, FOOTER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_footer(bytes: &[u8], plan: DataPlan, source_len: u64) -> Result<LayoutSummary> {
    if bytes.len() != FILE_FOOTER_BYTES || bytes[..8] != FOOTER_MAGIC[..] {
        return Err(corrupt("layout footer is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let footer_bytes = reader.u32()?;
    let leaf_count = reader.u64()?;
    let tenant_count = reader.u64()?;
    let leaf_bytes = reader.u64()?;
    let file_bytes = reader.u64()?;
    let raw_pages = reader.u64()?;
    let compressed_pages = reader.u64()?;
    let data_file_bytes = reader.u64()?;
    let data_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("layout data digest is invalid"))?;
    let location_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("layout location digest is invalid"))?;
    let crc = reader.u32()?;
    if reader
        .take(reader.remaining())?
        .iter()
        .any(|byte| *byte != 0)
    {
        return Err(corrupt("layout footer reserved bytes are non-zero"));
    }
    let expected_file_bytes = (FILE_HEADER_BYTES as u64)
        .checked_add(
            leaf_count
                .checked_mul(LEAF_FRAME_BYTES as u64)
                .ok_or_else(|| corrupt("layout frame byte count overflow"))?,
        )
        .and_then(|value| value.checked_add(leaf_bytes))
        .and_then(|value| value.checked_add(FILE_FOOTER_BYTES as u64))
        .ok_or_else(|| corrupt("layout declared byte count overflow"))?;
    let maximum_data_bytes = 96_u64
        .checked_add(plan.payload_bytes)
        .and_then(|value| value.checked_add(plan.page_header_bytes))
        .ok_or_else(|| corrupt("layout data byte bound overflow"))?;
    if major != MAJOR
        || minor != MINOR
        || footer_bytes as usize != FILE_FOOTER_BYTES
        || tenant_count != plan.tenant_count
        || file_bytes != source_len
        || file_bytes != expected_file_bytes
        || leaf_count > tenant_count
        || data_file_bytes < 96
        || data_file_bytes > maximum_data_bytes
        || raw_pages.checked_add(compressed_pages) != Some(plan.page_count)
        || (tenant_count == 0) != (leaf_count == 0 && leaf_bytes == 0)
        || checksum::hash(&bytes[..FOOTER_CRC_OFFSET]) != crc
    {
        return Err(corrupt("layout footer binding is invalid"));
    }
    Ok(LayoutSummary {
        data: FinalDataLayout {
            plan,
            summary: crate::format::DataStreamSummary {
                tenant_count,
                page_count: plan.page_count,
                raw_pages,
                compressed_pages,
                file_bytes: data_file_bytes,
            },
            data_digest,
            location_digest,
        },
        leaf_count,
        leaf_bytes,
        file_bytes,
    })
}

fn parse_leaf_frame(bytes: &[u8], maximum_leaf_bytes: usize) -> Result<LeafFrameShape> {
    if bytes.len() != LEAF_FRAME_BYTES || bytes[..8] != LEAF_MAGIC[..] {
        return Err(corrupt("layout leaf frame is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let leaf_bytes = reader.u32()?;
    let entry_count = reader.u32()?;
    let first_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("layout first digest is invalid"))?;
    let last_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("layout last digest is invalid"))?;
    let crc32 = reader.u32()?;
    let frame_crc = reader.u32()?;
    reader.finish()?;
    if major != MAJOR
        || minor != MINOR
        || header_bytes as usize != LEAF_FRAME_BYTES
        || leaf_bytes as usize > maximum_leaf_bytes
        || leaf_bytes == 0
        || entry_count == 0
        || first_digest > last_digest
        || checksum::hash(&bytes[..FRAME_CRC_OFFSET]) != frame_crc
    {
        return Err(corrupt("layout leaf frame binding is invalid"));
    }
    Ok(LeafFrameShape {
        bytes: leaf_bytes,
        entry_count,
        first_digest,
        last_digest,
        crc32,
    })
}

fn maximum_layout_bytes(tenant_count: u64) -> Result<u64> {
    let maximum_leaf = (68 + MAX_STRING_BYTES) as u64 + LEAF_FRAME_BYTES as u64 + 32;
    tenant_count
        .checked_mul(maximum_leaf)
        .and_then(|bytes| bytes.checked_add((FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64))
        .ok_or_else(|| limit("layout maximum byte count overflow"))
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
