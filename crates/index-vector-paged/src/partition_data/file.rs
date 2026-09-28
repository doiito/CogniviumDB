use cognivium_common::{Result, StableError, checksum};
use cognivium_page_codec::PageCodecKey;

use super::{PartitionDataPageIdentity, PartitionDataRepresentation, corrupt, limit};

const MAGIC: &[u8; 8] = b"CGVPDAT1";
const MAJOR: u16 = 1;
const MINOR: u16 = 1;
pub const PARTITION_DATA_FILE_HEADER_BYTES: usize = 256;
const HEADER_CRC_OFFSET: usize = 248;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataFileIdentity {
    pub page: PartitionDataPageIdentity,
    pub target_decoded_payload_bytes: u32,
    pub requested_codec: PageCodecKey,
    pub partition_model_digest: [u8; 32],
    pub representation_model_digest: [u8; 32],
    pub locality_layout_digest: [u8; 32],
}

impl PartitionDataFileIdentity {
    pub fn validate(self) -> Result<Self> {
        self.page.validate()?;
        if !(16 * 1024..=self.page.maximum_decoded_payload_bytes)
            .contains(&self.target_decoded_payload_bytes)
            || self.requested_codec.id == 0
            || self.requested_codec.version == 0
        {
            return Err(limit("partition data file identity is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataFileSummary {
    pub record_count: u64,
    pub page_count: u64,
    pub tenant_count: u64,
    pub nonempty_partition_count: u64,
    pub file_bytes: u64,
    pub page_region_bytes: u64,
    pub pages_digest: [u8; 32],
    pub maximum_records_per_page: u32,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataFileHeader {
    pub identity: PartitionDataFileIdentity,
    pub summary: PartitionDataFileSummary,
}

pub fn encode_partition_data_file_header(
    identity: PartitionDataFileIdentity,
    summary: PartitionDataFileSummary,
) -> Result<[u8; PARTITION_DATA_FILE_HEADER_BYTES]> {
    let identity = identity.validate()?;
    validate_summary(identity, summary)?;
    let mut output = [0_u8; PARTITION_DATA_FILE_HEADER_BYTES];
    output[..8].copy_from_slice(MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, PARTITION_DATA_FILE_HEADER_BYTES as u32);
    output[16] = identity.page.representation as u8;
    put_u32(&mut output, 20, identity.page.dimension);
    put_u32(&mut output, 24, identity.page.representation_bytes);
    put_u32(&mut output, 28, identity.page.partition_count);
    put_u32(&mut output, 32, identity.target_decoded_payload_bytes);
    put_u32(&mut output, 36, identity.page.maximum_decoded_payload_bytes);
    put_u32(&mut output, 40, identity.page.maximum_page_bytes);
    put_u32(&mut output, 44, identity.page.maximum_expansion_ratio);
    put_u16(&mut output, 48, identity.requested_codec.id);
    put_u16(&mut output, 50, identity.requested_codec.version);
    put_u64(&mut output, 52, summary.record_count);
    put_u64(&mut output, 60, summary.page_count);
    put_u64(&mut output, 68, summary.tenant_count);
    put_u64(&mut output, 76, summary.nonempty_partition_count);
    put_u64(&mut output, 84, summary.file_bytes);
    put_u64(&mut output, 92, summary.page_region_bytes);
    output[100..132].copy_from_slice(&identity.partition_model_digest);
    output[132..164].copy_from_slice(&identity.representation_model_digest);
    output[164..196].copy_from_slice(&identity.locality_layout_digest);
    output[196..228].copy_from_slice(&summary.pages_digest);
    put_u32(&mut output, 228, summary.maximum_records_per_page);
    put_u32(&mut output, 232, summary.maximum_tenant_bytes);
    put_u32(&mut output, 236, summary.maximum_resource_id_bytes);
    let crc = header_crc(&output)?;
    put_u32(&mut output, HEADER_CRC_OFFSET, crc);
    Ok(output)
}

pub fn inspect_partition_data_file_header(
    bytes: &[u8],
    expected_identity: PartitionDataFileIdentity,
) -> Result<PartitionDataFileSummary> {
    let expected_identity = expected_identity.validate()?;
    let decoded = decode_partition_data_file_header(bytes)?;
    if decoded.identity != expected_identity {
        return Err(corrupt(
            "partition data file header identity or checksum is invalid",
        ));
    }
    Ok(decoded.summary)
}

pub fn decode_partition_data_file_header(bytes: &[u8]) -> Result<PartitionDataFileHeader> {
    if bytes.len() != PARTITION_DATA_FILE_HEADER_BYTES || bytes[..8] != MAGIC[..] {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition data file header is unsupported",
        ));
    }
    if u16_at(bytes, 8)? != MAJOR || u16_at(bytes, 10)? != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition data file version is unsupported",
        ));
    }
    let representation = PartitionDataRepresentation::decode(bytes[16])?;
    let actual_identity = PartitionDataFileIdentity {
        page: PartitionDataPageIdentity {
            representation,
            dimension: u32_at(bytes, 20)?,
            representation_bytes: u32_at(bytes, 24)?,
            partition_count: u32_at(bytes, 28)?,
            maximum_decoded_payload_bytes: u32_at(bytes, 36)?,
            maximum_page_bytes: u32_at(bytes, 40)?,
            maximum_expansion_ratio: u32_at(bytes, 44)?,
        },
        target_decoded_payload_bytes: u32_at(bytes, 32)?,
        requested_codec: PageCodecKey::new(u16_at(bytes, 48)?, u16_at(bytes, 50)?),
        partition_model_digest: array_at(bytes, 100)?,
        representation_model_digest: array_at(bytes, 132)?,
        locality_layout_digest: array_at(bytes, 164)?,
    };
    let summary = PartitionDataFileSummary {
        record_count: u64_at(bytes, 52)?,
        page_count: u64_at(bytes, 60)?,
        tenant_count: u64_at(bytes, 68)?,
        nonempty_partition_count: u64_at(bytes, 76)?,
        file_bytes: u64_at(bytes, 84)?,
        page_region_bytes: u64_at(bytes, 92)?,
        pages_digest: array_at(bytes, 196)?,
        maximum_records_per_page: u32_at(bytes, 228)?,
        maximum_tenant_bytes: u32_at(bytes, 232)?,
        maximum_resource_id_bytes: u32_at(bytes, 236)?,
    };
    if u32_at(bytes, 12)? as usize != PARTITION_DATA_FILE_HEADER_BYTES
        || bytes[17..20].iter().any(|byte| *byte != 0)
        || bytes[240..248]
            .iter()
            .chain(bytes[252..].iter())
            .any(|byte| *byte != 0)
        || u32_at(bytes, HEADER_CRC_OFFSET)? != header_crc(bytes)?
    {
        return Err(corrupt(
            "partition data file header identity or checksum is invalid",
        ));
    }
    actual_identity.validate()?;
    validate_summary(actual_identity, summary)?;
    Ok(PartitionDataFileHeader {
        identity: actual_identity,
        summary,
    })
}

fn validate_summary(
    identity: PartitionDataFileIdentity,
    summary: PartitionDataFileSummary,
) -> Result<()> {
    let expected_file_bytes = (PARTITION_DATA_FILE_HEADER_BYTES as u64)
        .checked_add(summary.page_region_bytes)
        .ok_or_else(|| corrupt("partition data file length overflows"))?;
    if summary.file_bytes != expected_file_bytes {
        return Err(corrupt("partition data file length is inconsistent"));
    }
    if summary.record_count == 0 {
        if summary.page_count != 0
            || summary.tenant_count != 0
            || summary.nonempty_partition_count != 0
            || summary.page_region_bytes != 0
            || summary.pages_digest != *blake3::hash(&[]).as_bytes()
            || summary.maximum_records_per_page != 0
            || summary.maximum_tenant_bytes != 0
            || summary.maximum_resource_id_bytes != 0
            || identity.locality_layout_digest != *blake3::hash(&[]).as_bytes()
        {
            return Err(corrupt("empty partition data file is not canonical"));
        }
        return Ok(());
    }
    if summary.page_count == 0
        || summary.page_count > summary.record_count
        || summary.tenant_count == 0
        || summary.tenant_count > summary.nonempty_partition_count
        || summary.nonempty_partition_count > summary.record_count
        || summary.page_region_bytes == 0
        || summary.maximum_records_per_page == 0
        || u64::from(summary.maximum_records_per_page) > summary.record_count
        || summary.maximum_tenant_bytes == 0
        || summary.maximum_tenant_bytes as usize > crate::config::MAX_STRING_BYTES
        || summary.maximum_resource_id_bytes == 0
        || summary.maximum_resource_id_bytes as usize > crate::config::MAX_STRING_BYTES
    {
        return Err(corrupt("partition data file summary is invalid"));
    }
    Ok(())
}

fn header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() != PARTITION_DATA_FILE_HEADER_BYTES {
        return Err(corrupt("partition data file header length is invalid"));
    }
    let mut copy = bytes.to_vec();
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    Ok(checksum::hash(&copy))
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("partition data file header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("partition data file header field is invalid"))
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(array_at(bytes, offset)?))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(array_at(bytes, offset)?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(array_at(bytes, offset)?))
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}
