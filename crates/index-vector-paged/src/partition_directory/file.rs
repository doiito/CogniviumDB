use cognivium_common::{Result, StableError, checksum};

use super::{corrupt, limit};

const MAGIC: &[u8; 8] = b"CGVPDIR1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub const PARTITION_DIRECTORY_FILE_HEADER_BYTES: usize = 256;
const HEADER_CRC_OFFSET: usize = 248;
pub(crate) const MAX_PARTITION_DIRECTORY_HEIGHT: u16 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDirectoryFileIdentity {
    pub partition_count: u32,
    pub fp32_data_header_bytes: u32,
    pub quant_data_header_bytes: u32,
    pub fp32_data_file_bytes: u64,
    pub quant_data_file_bytes: u64,
    pub partition_model_digest: [u8; 32],
    pub quantization_model_digest: [u8; 32],
    pub locality_layout_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDirectoryFileSummary {
    pub entry_count: u64,
    pub node_count: u64,
    pub leaf_count: u64,
    pub tenant_count: u64,
    pub total_record_count: u64,
    pub maximum_height: u16,
    pub file_bytes: u64,
    pub root_offset: u64,
    pub root_bytes: u32,
    pub root_crc32: u32,
    pub nodes_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDirectoryFileHeader {
    pub maximum_node_bytes: usize,
    pub identity: PartitionDirectoryFileIdentity,
    pub summary: PartitionDirectoryFileSummary,
}

pub fn build_empty_partition_directory_file(
    maximum_node_bytes: usize,
    identity: PartitionDirectoryFileIdentity,
) -> Result<Vec<u8>> {
    encode_partition_directory_file_header(
        maximum_node_bytes,
        identity,
        PartitionDirectoryFileSummary {
            entry_count: 0,
            node_count: 0,
            leaf_count: 0,
            tenant_count: 0,
            total_record_count: 0,
            maximum_height: 0,
            file_bytes: PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
            root_offset: 0,
            root_bytes: 0,
            root_crc32: 0,
            nodes_digest: *blake3::hash(&[]).as_bytes(),
        },
    )
}

pub fn encode_partition_directory_file_header(
    maximum_node_bytes: usize,
    identity: PartitionDirectoryFileIdentity,
    summary: PartitionDirectoryFileSummary,
) -> Result<Vec<u8>> {
    validate_node_limit(maximum_node_bytes)?;
    validate_identity(identity)?;
    validate_summary(summary)?;
    let mut output = Vec::with_capacity(PARTITION_DIRECTORY_FILE_HEADER_BYTES);
    output.extend_from_slice(MAGIC);
    put_u16(&mut output, MAJOR);
    put_u16(&mut output, MINOR);
    put_u32(&mut output, PARTITION_DIRECTORY_FILE_HEADER_BYTES as u32);
    put_u32(&mut output, checked_u32(maximum_node_bytes)?);
    put_u16(&mut output, summary.maximum_height);
    put_u16(&mut output, 0);
    put_u32(&mut output, identity.partition_count);
    put_u32(&mut output, identity.fp32_data_header_bytes);
    put_u32(&mut output, identity.quant_data_header_bytes);
    put_u32(&mut output, 0);
    put_u64(&mut output, summary.entry_count);
    put_u64(&mut output, summary.node_count);
    put_u64(&mut output, summary.leaf_count);
    put_u64(&mut output, summary.tenant_count);
    put_u64(&mut output, summary.total_record_count);
    put_u64(&mut output, summary.file_bytes);
    put_u64(&mut output, identity.fp32_data_file_bytes);
    put_u64(&mut output, identity.quant_data_file_bytes);
    put_u64(&mut output, summary.root_offset);
    put_u32(&mut output, summary.root_bytes);
    put_u32(&mut output, summary.root_crc32);
    output.extend_from_slice(&identity.partition_model_digest);
    output.extend_from_slice(&identity.quantization_model_digest);
    output.extend_from_slice(&identity.locality_layout_digest);
    output.extend_from_slice(&summary.nodes_digest);
    put_u32(&mut output, 0);
    output.resize(PARTITION_DIRECTORY_FILE_HEADER_BYTES, 0);
    let crc = header_crc(&output)?;
    output[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(output)
}

pub fn inspect_partition_directory_file_header(
    bytes: &[u8],
    maximum_node_bytes: usize,
    expected_identity: PartitionDirectoryFileIdentity,
) -> Result<PartitionDirectoryFileSummary> {
    validate_node_limit(maximum_node_bytes)?;
    validate_identity(expected_identity)?;
    let decoded = decode_partition_directory_file_header(bytes)?;
    if decoded.maximum_node_bytes != maximum_node_bytes || decoded.identity != expected_identity {
        return Err(corrupt(
            "partition-directory file header identity or checksum is invalid",
        ));
    }
    Ok(decoded.summary)
}

pub fn decode_partition_directory_file_header(
    bytes: &[u8],
) -> Result<PartitionDirectoryFileHeader> {
    if bytes.len() != PARTITION_DIRECTORY_FILE_HEADER_BYTES || bytes[..8] != MAGIC[..] {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition-directory file header is unsupported",
        ));
    }
    let mut reader = Reader::new(&bytes[8..]);
    if reader.u16()? != MAJOR || reader.u16()? != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition-directory file version is unsupported",
        ));
    }
    let header_bytes = reader.u32()? as usize;
    let encoded_node_bytes = reader.u32()? as usize;
    let maximum_height = reader.u16()?;
    let reserved = reader.u16()?;
    let partition_count = reader.u32()?;
    let fp32_data_header_bytes = reader.u32()?;
    let quant_data_header_bytes = reader.u32()?;
    let reserved2 = reader.u32()?;
    let entry_count = reader.u64()?;
    let node_count = reader.u64()?;
    let leaf_count = reader.u64()?;
    let tenant_count = reader.u64()?;
    let total_record_count = reader.u64()?;
    let file_bytes = reader.u64()?;
    let fp32_data_file_bytes = reader.u64()?;
    let quant_data_file_bytes = reader.u64()?;
    let root_offset = reader.u64()?;
    let root_bytes = reader.u32()?;
    let root_crc32 = reader.u32()?;
    let partition_model_digest = reader.array::<32>()?;
    let quantization_model_digest = reader.array::<32>()?;
    let locality_layout_digest = reader.array::<32>()?;
    let nodes_digest = reader.array::<32>()?;
    let stored_header_crc = reader.u32()?;
    if reserved != 0 || reserved2 != 0 || reader.remaining().iter().any(|byte| *byte != 0) {
        return Err(corrupt(
            "partition-directory file reserved fields are nonzero",
        ));
    }
    let actual_identity = PartitionDirectoryFileIdentity {
        partition_count,
        fp32_data_header_bytes,
        quant_data_header_bytes,
        fp32_data_file_bytes,
        quant_data_file_bytes,
        partition_model_digest,
        quantization_model_digest,
        locality_layout_digest,
    };
    if header_bytes != PARTITION_DIRECTORY_FILE_HEADER_BYTES
        || stored_header_crc != header_crc(bytes)?
    {
        return Err(corrupt(
            "partition-directory file header identity or checksum is invalid",
        ));
    }
    validate_node_limit(encoded_node_bytes)?;
    validate_identity(actual_identity)?;
    let summary = PartitionDirectoryFileSummary {
        entry_count,
        node_count,
        leaf_count,
        tenant_count,
        total_record_count,
        maximum_height,
        file_bytes,
        root_offset,
        root_bytes,
        root_crc32,
        nodes_digest,
    };
    validate_summary(summary)?;
    Ok(PartitionDirectoryFileHeader {
        maximum_node_bytes: encoded_node_bytes,
        identity: actual_identity,
        summary,
    })
}

fn validate_identity(identity: PartitionDirectoryFileIdentity) -> Result<()> {
    if identity.partition_count == 0
        || identity.fp32_data_header_bytes == 0
        || identity.quant_data_header_bytes == 0
        || identity.fp32_data_file_bytes < u64::from(identity.fp32_data_header_bytes)
        || identity.quant_data_file_bytes < u64::from(identity.quant_data_header_bytes)
    {
        return Err(corrupt("partition-directory file identity is invalid"));
    }
    Ok(())
}

fn validate_summary(summary: PartitionDirectoryFileSummary) -> Result<()> {
    if summary.maximum_height > MAX_PARTITION_DIRECTORY_HEIGHT {
        return Err(corrupt("partition-directory file height exceeds its limit"));
    }
    if summary.entry_count == 0 {
        if summary.node_count != 0
            || summary.leaf_count != 0
            || summary.tenant_count != 0
            || summary.total_record_count != 0
            || summary.maximum_height != 0
            || summary.file_bytes != PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64
            || summary.root_offset != 0
            || summary.root_bytes != 0
            || summary.root_crc32 != 0
            || summary.nodes_digest != *blake3::hash(&[]).as_bytes()
        {
            return Err(corrupt("empty partition-directory file is not canonical"));
        }
        return Ok(());
    }
    let root_end = summary
        .root_offset
        .checked_add(u64::from(summary.root_bytes))
        .ok_or_else(|| corrupt("partition-directory root range overflows"))?;
    if summary.node_count < summary.leaf_count
        || summary.leaf_count == 0
        || summary.tenant_count == 0
        || summary.tenant_count > summary.entry_count
        || summary.total_record_count < summary.entry_count
        || !(1..=MAX_PARTITION_DIRECTORY_HEIGHT).contains(&summary.maximum_height)
        || summary.file_bytes <= PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64
        || summary.root_offset < PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64
        || summary.root_bytes == 0
        || root_end != summary.file_bytes
    {
        return Err(corrupt("partition-directory file summary is invalid"));
    }
    Ok(())
}

fn validate_node_limit(maximum_node_bytes: usize) -> Result<()> {
    if !(16 * 1024..=4 * 1024 * 1024).contains(&maximum_node_bytes) {
        return Err(limit(
            "partition-directory node byte limit is outside the supported range",
        ));
    }
    Ok(())
}

fn header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() != PARTITION_DIRECTORY_FILE_HEADER_BYTES {
        return Err(corrupt("partition-directory file header length is invalid"));
    }
    let mut copy = bytes.to_vec();
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    Ok(checksum::hash(&copy))
}

fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("partition-directory value exceeds u32"))
}

fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}
fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}
fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }
    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(count)
            .ok_or_else(|| corrupt("partition-directory file header offset overflows"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("partition-directory file header is truncated"))?;
        self.position = end;
        Ok(value)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?
            .try_into()
            .map_err(|_| corrupt("partition-directory file header array is truncated"))
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }
    fn remaining(&self) -> &'a [u8] {
        &self.bytes[self.position..]
    }
}
