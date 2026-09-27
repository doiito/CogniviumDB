use cognivium_common::{Result, checksum};
use cognivium_index_api::partitioning::LocalityKey;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use super::{
    PartitionDataKey, PartitionDataPageIdentity, PartitionDataRecord, PartitionDataRepresentation,
    contract, corrupt, limit,
};

const MAGIC: &[u8; 8] = b"CGVPPD01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub const PARTITION_DATA_PAGE_FIXED_HEADER_BYTES: usize = 128;
const HEADER_CRC_OFFSET: usize = 88;
const RECORD_FIXED_BYTES: usize = LocalityKey::BYTES + 4 + 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataPagePosition {
    pub page_offset: u64,
    pub first_record_ordinal: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataPageSummary {
    pub page_offset: u64,
    pub page_bytes: u32,
    pub header_bytes: u32,
    pub record_count: u32,
    pub first_record_ordinal: u64,
    pub next_page_offset: u64,
    pub decoded_payload_bytes: u32,
    pub encoded_payload_bytes: u32,
    pub header_crc32: u32,
    pub decoded_crc32: u32,
    pub encoded_crc32: u32,
    pub codec: PageCodecKey,
}

#[derive(Debug)]
pub struct PartitionDataDecodedPage {
    pub records: Vec<PartitionDataRecord>,
    pub summary: PartitionDataPageSummary,
}

pub fn encode_partition_data_page(
    records: &[PartitionDataRecord],
    identity: PartitionDataPageIdentity,
    position: PartitionDataPagePosition,
    requested_codec: PageCodecKey,
    encoders: &mut PageCodecEncoderPool,
) -> Result<(Vec<u8>, PartitionDataPageSummary)> {
    let identity = identity.validate()?;
    validate_records(records, identity)?;
    let first = records
        .first()
        .ok_or_else(|| contract("partition data page cannot be empty"))?;
    let last = records.last().expect("nonempty page was checked");
    let tenant = first.key.tenant.as_str().as_bytes();
    let first_id = first.key.resource_id.as_str().as_bytes();
    let last_id = last.key.resource_id.as_str().as_bytes();
    let header_bytes = PARTITION_DATA_PAGE_FIXED_HEADER_BYTES
        .checked_add(tenant.len())
        .and_then(|value| value.checked_add(first_id.len()))
        .and_then(|value| value.checked_add(last_id.len()))
        .ok_or_else(|| limit("partition data page header length overflows"))?;
    let decoded = encode_payload(records, identity)?;
    if decoded.len() > identity.maximum_decoded_payload_bytes as usize {
        return Err(limit(
            "partition data decoded payload exceeds its page limit",
        ));
    }
    let (codec, encoded) = if requested_codec == PageCodecKey::raw() {
        (PageCodecKey::raw(), decoded.clone())
    } else {
        let codec = encoders
            .runtime()
            .codec(requested_codec)
            .cloned()
            .ok_or_else(|| contract("partition data page codec is unavailable"))?;
        let maximum_encoded = codec.maximum_encoded_bytes(decoded.len())?;
        if header_bytes
            .checked_add(maximum_encoded)
            .is_none_or(|value| value > identity.maximum_page_bytes as usize)
        {
            return Err(limit(
                "partition data codec worst-case output exceeds page limit",
            ));
        }
        let candidate = encoders.encode(
            requested_codec,
            &decoded,
            identity.maximum_decoded_payload_bytes as usize,
            maximum_encoded,
        )?;
        if candidate.len() < decoded.len() {
            (requested_codec, candidate)
        } else {
            (PageCodecKey::raw(), decoded.clone())
        }
    };
    let page_bytes = header_bytes
        .checked_add(encoded.len())
        .ok_or_else(|| limit("partition data page bytes overflow"))?;
    if page_bytes > identity.maximum_page_bytes as usize {
        return Err(limit("partition data page exceeds its byte limit"));
    }
    let page_bytes_u32 =
        u32::try_from(page_bytes).map_err(|_| limit("partition data page bytes exceed u32"))?;
    let header_bytes_u32 =
        u32::try_from(header_bytes).map_err(|_| limit("partition data header bytes exceed u32"))?;
    let decoded_bytes = u32::try_from(decoded.len())
        .map_err(|_| limit("partition data decoded bytes exceed u32"))?;
    let encoded_bytes = u32::try_from(encoded.len())
        .map_err(|_| limit("partition data encoded bytes exceed u32"))?;
    let record_count = u32::try_from(records.len())
        .map_err(|_| limit("partition data record count exceeds u32"))?;
    let next_page_offset = position
        .page_offset
        .checked_add(u64::from(page_bytes_u32))
        .ok_or_else(|| limit("partition data next page offset overflows"))?;
    let decoded_crc32 = checksum::hash(&decoded);
    let encoded_crc32 = checksum::hash(&encoded);
    let mut page = vec![0_u8; header_bytes];
    page[..8].copy_from_slice(MAGIC);
    put_u16(&mut page, 8, MAJOR);
    put_u16(&mut page, 10, MINOR);
    put_u32(&mut page, 12, header_bytes_u32);
    put_u32(&mut page, 16, page_bytes_u32);
    put_u16(&mut page, 20, codec.id);
    put_u16(&mut page, 22, codec.version);
    page[24] = identity.representation as u8;
    put_u32(&mut page, 28, identity.dimension);
    put_u32(&mut page, 32, identity.representation_bytes);
    put_u32(&mut page, 36, first.key.partition_ordinal);
    put_u32(&mut page, 40, record_count);
    put_u32(&mut page, 44, tenant.len() as u32);
    put_u32(&mut page, 48, first_id.len() as u32);
    put_u32(&mut page, 52, last_id.len() as u32);
    put_u64(&mut page, 56, position.first_record_ordinal);
    put_u64(&mut page, 64, next_page_offset);
    put_u32(&mut page, 72, decoded_bytes);
    put_u32(&mut page, 76, encoded_bytes);
    put_u32(&mut page, 80, decoded_crc32);
    put_u32(&mut page, 84, encoded_crc32);
    page[96..112].copy_from_slice(&first.key.locality_key.0);
    page[112..128].copy_from_slice(&last.key.locality_key.0);
    let mut variable = PARTITION_DATA_PAGE_FIXED_HEADER_BYTES;
    for value in [tenant, first_id, last_id] {
        page[variable..variable + value.len()].copy_from_slice(value);
        variable += value.len();
    }
    let header_crc32 = header_crc(&page)?;
    put_u32(&mut page, HEADER_CRC_OFFSET, header_crc32);
    page.extend_from_slice(&encoded);
    Ok((
        page,
        PartitionDataPageSummary {
            page_offset: position.page_offset,
            page_bytes: page_bytes_u32,
            header_bytes: header_bytes_u32,
            record_count,
            first_record_ordinal: position.first_record_ordinal,
            next_page_offset,
            decoded_payload_bytes: decoded_bytes,
            encoded_payload_bytes: encoded_bytes,
            header_crc32,
            decoded_crc32,
            encoded_crc32,
            codec,
        },
    ))
}

pub fn decode_partition_data_page(
    page: &[u8],
    identity: PartitionDataPageIdentity,
    expected_position: PartitionDataPagePosition,
    decoders: &mut PageCodecDecoderPool,
) -> Result<PartitionDataDecodedPage> {
    let identity = identity.validate()?;
    if page.len() < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES || page[..8] != MAGIC[..] {
        return Err(corrupt("partition data page magic or length is invalid"));
    }
    if u16_at(page, 8)? != MAJOR || u16_at(page, 10)? != MINOR {
        return Err(corrupt("partition data page version is unsupported"));
    }
    let header_bytes = u32_at(page, 12)? as usize;
    let page_bytes = u32_at(page, 16)? as usize;
    let codec = PageCodecKey::new(u16_at(page, 20)?, u16_at(page, 22)?);
    let representation = PartitionDataRepresentation::decode(page[24])?;
    let dimension = u32_at(page, 28)?;
    let representation_bytes = u32_at(page, 32)?;
    let partition_ordinal = u32_at(page, 36)?;
    let record_count = u32_at(page, 40)?;
    let tenant_bytes = u32_at(page, 44)? as usize;
    let first_id_bytes = u32_at(page, 48)? as usize;
    let last_id_bytes = u32_at(page, 52)? as usize;
    let first_record_ordinal = u64_at(page, 56)?;
    let next_page_offset = u64_at(page, 64)?;
    let decoded_bytes = u32_at(page, 72)? as usize;
    let encoded_bytes = u32_at(page, 76)? as usize;
    let decoded_crc32 = u32_at(page, 80)?;
    let encoded_crc32 = u32_at(page, 84)?;
    let stored_header_crc = u32_at(page, HEADER_CRC_OFFSET)?;
    let first_locality = LocalityKey(array_at(page, 96)?);
    let last_locality = LocalityKey(array_at(page, 112)?);
    let variable_bytes = tenant_bytes
        .checked_add(first_id_bytes)
        .and_then(|value| value.checked_add(last_id_bytes))
        .ok_or_else(|| corrupt("partition data page fence lengths overflow"))?;
    // Reject forged counts before reserving the decoded record vector. Every
    // record has at least one resource-ID byte in addition to its fixed body.
    let minimum_record_bytes = RECORD_FIXED_BYTES
        .checked_add(identity.representation_bytes as usize)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| corrupt("partition data minimum record bytes overflow"))?;
    let minimum_payload_bytes = (record_count as usize)
        .checked_mul(minimum_record_bytes)
        .ok_or_else(|| corrupt("partition data minimum payload bytes overflow"))?;
    if page[25..28]
        .iter()
        .chain(page[92..96].iter())
        .any(|v| *v != 0)
        || representation != identity.representation
        || dimension != identity.dimension
        || representation_bytes != identity.representation_bytes
        || partition_ordinal >= identity.partition_count
        || record_count == 0
        || first_record_ordinal != expected_position.first_record_ordinal
        || header_bytes
            != PARTITION_DATA_PAGE_FIXED_HEADER_BYTES
                .checked_add(variable_bytes)
                .ok_or_else(|| corrupt("partition data page header length overflows"))?
        || page_bytes != page.len()
        || page_bytes > identity.maximum_page_bytes as usize
        || header_bytes > page_bytes
        || encoded_bytes != page_bytes - header_bytes
        || decoded_bytes > identity.maximum_decoded_payload_bytes as usize
        || decoded_bytes < minimum_payload_bytes
        || (codec != PageCodecKey::raw() && encoded_bytes >= decoded_bytes)
        || next_page_offset
            != expected_position
                .page_offset
                .checked_add(page.len() as u64)
                .ok_or_else(|| corrupt("partition data expected page end overflows"))?
        || stored_header_crc != header_crc(&page[..header_bytes])?
    {
        return Err(corrupt("partition data page header is inconsistent"));
    }
    let mut offset = PARTITION_DATA_PAGE_FIXED_HEADER_BYTES;
    let tenant = read_utf8(page, &mut offset, tenant_bytes, "tenant")?;
    let first_id = read_utf8(page, &mut offset, first_id_bytes, "first resource ID")?;
    let last_id = read_utf8(page, &mut offset, last_id_bytes, "last resource ID")?;
    if offset != header_bytes {
        return Err(corrupt("partition data page fences are not canonical"));
    }
    let encoded = &page[header_bytes..];
    if checksum::hash(encoded) != encoded_crc32 {
        return Err(corrupt(
            "partition data encoded payload checksum is invalid",
        ));
    }
    let decoded = if codec == PageCodecKey::raw() {
        if encoded_bytes != decoded_bytes {
            return Err(corrupt("partition data Raw payload length changed"));
        }
        encoded.to_vec()
    } else {
        decoders.decode(
            codec,
            encoded,
            decoded_bytes,
            identity.maximum_decoded_payload_bytes as usize,
            identity.maximum_expansion_ratio as usize,
        )?
    };
    if decoded.len() != decoded_bytes || checksum::hash(&decoded) != decoded_crc32 {
        return Err(corrupt(
            "partition data decoded payload checksum is invalid",
        ));
    }
    let tenant =
        TenantId::parse(tenant).map_err(|_| corrupt("partition data tenant fence is invalid"))?;
    let first_id = ResourceId::parse(first_id)
        .map_err(|_| corrupt("partition data first resource fence is invalid"))?;
    let last_id = ResourceId::parse(last_id)
        .map_err(|_| corrupt("partition data last resource fence is invalid"))?;
    let records = decode_payload(&decoded, identity, tenant, partition_ordinal, record_count)?;
    let first = records.first().expect("nonempty record count was checked");
    let last = records.last().expect("nonempty record count was checked");
    if first.key.locality_key != first_locality
        || first.key.resource_id != first_id
        || last.key.locality_key != last_locality
        || last.key.resource_id != last_id
    {
        return Err(corrupt("partition data page fences disagree with payload"));
    }
    Ok(PartitionDataDecodedPage {
        records,
        summary: PartitionDataPageSummary {
            page_offset: expected_position.page_offset,
            page_bytes: page.len() as u32,
            header_bytes: header_bytes as u32,
            record_count,
            first_record_ordinal,
            next_page_offset,
            decoded_payload_bytes: decoded_bytes as u32,
            encoded_payload_bytes: encoded_bytes as u32,
            header_crc32: stored_header_crc,
            decoded_crc32,
            encoded_crc32,
            codec,
        },
    })
}

fn validate_records(
    records: &[PartitionDataRecord],
    identity: PartitionDataPageIdentity,
) -> Result<()> {
    let Some(first) = records.first() else {
        return Err(contract("partition data page cannot be empty"));
    };
    first.validate(identity)?;
    for record in records.iter().skip(1) {
        record.validate(identity)?;
        if record.key.tenant != first.key.tenant
            || record.key.partition_ordinal != first.key.partition_ordinal
        {
            return Err(corrupt("partition data page crosses a partition boundary"));
        }
    }
    if records.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err(corrupt(
            "partition data page records are not strictly ordered",
        ));
    }
    Ok(())
}

fn encode_payload(
    records: &[PartitionDataRecord],
    identity: PartitionDataPageIdentity,
) -> Result<Vec<u8>> {
    let capacity = records.iter().try_fold(0_usize, |total, record| {
        total
            .checked_add(RECORD_FIXED_BYTES)
            .and_then(|value| value.checked_add(identity.representation_bytes as usize))
            .and_then(|value| value.checked_add(record.key.resource_id.as_str().len()))
            .ok_or_else(|| limit("partition data decoded payload length overflows"))
    })?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(capacity)
        .map_err(|_| limit("partition data decoded payload allocation failed"))?;
    for record in records {
        output.extend_from_slice(&record.key.locality_key.0);
        output.extend_from_slice(&(record.key.resource_id.as_str().len() as u32).to_le_bytes());
        output.extend_from_slice(&record.source_commit.0.to_le_bytes());
        output.extend_from_slice(&record.representation);
        output.extend_from_slice(record.key.resource_id.as_str().as_bytes());
    }
    Ok(output)
}

fn decode_payload(
    bytes: &[u8],
    identity: PartitionDataPageIdentity,
    tenant: TenantId,
    partition_ordinal: u32,
    record_count: u32,
) -> Result<Vec<PartitionDataRecord>> {
    let mut records = Vec::new();
    records
        .try_reserve_exact(record_count as usize)
        .map_err(|_| limit("partition data record allocation failed"))?;
    let mut offset = 0_usize;
    for _ in 0..record_count {
        let locality_key = LocalityKey(read_array::<16>(bytes, &mut offset)?);
        let id_bytes = u32::from_le_bytes(read_array(bytes, &mut offset)?) as usize;
        let source_commit = CommitSeq(u64::from_le_bytes(read_array(bytes, &mut offset)?));
        if id_bytes == 0 || id_bytes > crate::config::MAX_STRING_BYTES {
            return Err(corrupt("partition data resource ID length is invalid"));
        }
        let representation =
            read_slice(bytes, &mut offset, identity.representation_bytes as usize)?.to_vec();
        let resource = read_slice(bytes, &mut offset, id_bytes)?;
        let resource = std::str::from_utf8(resource)
            .map_err(|_| corrupt("partition data resource ID is not UTF-8"))?;
        let record = PartitionDataRecord {
            key: PartitionDataKey::new(
                tenant.clone(),
                partition_ordinal,
                locality_key,
                ResourceId::parse(resource)
                    .map_err(|_| corrupt("partition data resource ID is invalid"))?,
            ),
            source_commit,
            representation,
        };
        record.validate(identity)?;
        records.push(record);
    }
    if offset != bytes.len() || records.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err(corrupt(
            "partition data decoded payload order or length is invalid",
        ));
    }
    Ok(records)
}

fn header_crc(header: &[u8]) -> Result<u32> {
    if header.len() < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES {
        return Err(corrupt("partition data page header is truncated"));
    }
    let mut copy = header.to_vec();
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    Ok(checksum::hash(&copy))
}

fn read_utf8<'a>(
    bytes: &'a [u8],
    offset: &mut usize,
    length: usize,
    field: &str,
) -> Result<&'a str> {
    if length == 0 || length > crate::config::MAX_STRING_BYTES {
        return Err(corrupt(format!("partition data {field} length is invalid")));
    }
    std::str::from_utf8(read_slice(bytes, offset, length)?)
        .map_err(|_| corrupt(format!("partition data {field} is not UTF-8")))
}

fn read_slice<'a>(bytes: &'a [u8], offset: &mut usize, length: usize) -> Result<&'a [u8]> {
    let end = offset
        .checked_add(length)
        .ok_or_else(|| corrupt("partition data page offset overflows"))?;
    let value = bytes
        .get(*offset..end)
        .ok_or_else(|| corrupt("partition data page field is truncated"))?;
    *offset = end;
    Ok(value)
}

fn read_array<const N: usize>(bytes: &[u8], offset: &mut usize) -> Result<[u8; N]> {
    read_slice(bytes, offset, N)?
        .try_into()
        .map_err(|_| corrupt("partition data page field width is invalid"))
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("partition data page header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("partition data page header field is invalid"))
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
