use cognivium_common::{Result, checksum};

use super::{
    FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES, FP32_ROUTE_COMPOSITE_FOOTER_BYTES,
    FP32_ROUTE_COMPOSITE_HEADER_BYTES, Fp32RouteCompositePlan, PointRouteSpoolSummary, corrupt,
    encode_partition_data_file_header, limit,
};

const HEADER_MAGIC: &[u8; 8] = b"CGVFRC01";
const BLOCK_MAGIC: &[u8; 8] = b"CGVFRB01";
const FOOTER_MAGIC: &[u8; 8] = b"CGVFRF01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_CRC_OFFSET: usize = 208;
const BLOCK_CRC_OFFSET: usize = 52;
const FOOTER_CRC_OFFSET: usize = 200;
const IDENTITY_DOMAIN: &[u8] = b"cognivium.fp32-route-composite.identity.v1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fp32RouteCompositeBlockSummary {
    pub block_ordinal: u64,
    pub block_bytes: u32,
    pub page_bytes: u32,
    pub route_bytes: u32,
    pub route_count: u32,
    pub page_offset: u64,
    pub first_record_ordinal: u64,
    pub page_header_crc32: u32,
    pub page_crc32: u32,
    pub route_crc32: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fp32RouteCompositeSummary {
    pub composite_bytes: u64,
    pub block_count: u64,
    pub fp32_file_digest: [u8; 32],
    pub pages_digest: [u8; 32],
    pub route: PointRouteSpoolSummary,
    pub blocks_digest: [u8; 32],
}

pub(super) fn encode_composite_header(
    plan: &Fp32RouteCompositePlan,
) -> Result<[u8; FP32_ROUTE_COMPOSITE_HEADER_BYTES as usize]> {
    plan.validate()?;
    let fp32_header = encode_partition_data_file_header(plan.fp32.identity, plan.fp32.summary)?;
    let mut header = [0_u8; FP32_ROUTE_COMPOSITE_HEADER_BYTES as usize];
    header[..8].copy_from_slice(HEADER_MAGIC);
    put_u16(&mut header, 8, MAJOR);
    put_u16(&mut header, 10, MINOR);
    put_u32(&mut header, 12, FP32_ROUTE_COMPOSITE_HEADER_BYTES as u32);
    put_u64(&mut header, 16, plan.composite_bytes);
    put_u64(&mut header, 24, plan.fp32.final_bytes);
    put_u64(&mut header, 32, plan.route_shape.record_count);
    put_u64(&mut header, 40, plan.block_count);
    put_u64(&mut header, 48, plan.route_body_bytes);
    put_u32(&mut header, 56, plan.maximum_route_frame_bytes);
    put_u32(&mut header, 60, plan.fp32.shape.maximum_page_bytes);
    put_u32(
        &mut header,
        64,
        super::PARTITION_DATA_FILE_HEADER_BYTES as u32,
    );
    put_u32(
        &mut header,
        68,
        FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as u32,
    );
    put_u32(&mut header, 72, FP32_ROUTE_COMPOSITE_FOOTER_BYTES as u32);
    put_u32(&mut header, 76, plan.maximum_route_key_bytes);
    header[80..112].copy_from_slice(&plan.fp32.config.partition_model_digest);
    header[112..144].copy_from_slice(&plan.fp32.identity.locality_layout_digest);
    header[144..176].copy_from_slice(blake3::hash(&fp32_header).as_bytes());
    header[176..208].copy_from_slice(&composite_identity_digest(plan));
    let crc = checksum::hash(&header);
    put_u32(&mut header, HEADER_CRC_OFFSET, crc);
    Ok(header)
}

pub(super) fn inspect_composite_header(bytes: &[u8], plan: &Fp32RouteCompositePlan) -> Result<()> {
    let expected = encode_composite_header(plan)?;
    if bytes != expected {
        return Err(corrupt(
            "FP32/route composite header disagrees with its frozen plan",
        ));
    }
    Ok(())
}

pub(super) fn encode_composite_block_header(
    summary: Fp32RouteCompositeBlockSummary,
) -> Result<[u8; FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize]> {
    let expected = (FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as u32)
        .checked_add(summary.page_bytes)
        .and_then(|bytes| bytes.checked_add(summary.route_bytes))
        .ok_or_else(|| limit("FP32/route composite block bytes overflow"))?;
    if summary.block_bytes != expected
        || summary.page_bytes == 0
        || summary.route_bytes == 0
        || summary.route_count == 0
    {
        return Err(corrupt("FP32/route composite block summary is invalid"));
    }
    let mut header = [0_u8; FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize];
    header[..8].copy_from_slice(BLOCK_MAGIC);
    put_u32(&mut header, 8, summary.block_bytes);
    put_u32(&mut header, 12, summary.page_bytes);
    put_u32(&mut header, 16, summary.route_bytes);
    put_u32(&mut header, 20, summary.route_count);
    put_u64(&mut header, 24, summary.page_offset);
    put_u64(&mut header, 32, summary.first_record_ordinal);
    put_u32(&mut header, 40, summary.page_header_crc32);
    put_u32(&mut header, 44, summary.page_crc32);
    put_u32(&mut header, 48, summary.route_crc32);
    put_u64(&mut header, 56, summary.block_ordinal);
    let crc = checksum::hash(&header);
    put_u32(&mut header, BLOCK_CRC_OFFSET, crc);
    Ok(header)
}

pub(super) fn inspect_composite_block_header(
    bytes: &[u8],
) -> Result<Fp32RouteCompositeBlockSummary> {
    if bytes.len() != FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize
        || bytes[..8] != BLOCK_MAGIC[..]
    {
        return Err(corrupt("FP32/route composite block header is invalid"));
    }
    let stored_crc = u32_at(bytes, BLOCK_CRC_OFFSET)?;
    let mut protected = [0_u8; FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize];
    protected.copy_from_slice(bytes);
    put_u32(&mut protected, BLOCK_CRC_OFFSET, 0);
    if stored_crc != checksum::hash(&protected) {
        return Err(corrupt(
            "FP32/route composite block header checksum is invalid",
        ));
    }
    let summary = Fp32RouteCompositeBlockSummary {
        block_ordinal: u64_at(bytes, 56)?,
        block_bytes: u32_at(bytes, 8)?,
        page_bytes: u32_at(bytes, 12)?,
        route_bytes: u32_at(bytes, 16)?,
        route_count: u32_at(bytes, 20)?,
        page_offset: u64_at(bytes, 24)?,
        first_record_ordinal: u64_at(bytes, 32)?,
        page_header_crc32: u32_at(bytes, 40)?,
        page_crc32: u32_at(bytes, 44)?,
        route_crc32: u32_at(bytes, 48)?,
    };
    if encode_composite_block_header(summary)? != bytes {
        return Err(corrupt(
            "FP32/route composite block header is not canonical",
        ));
    }
    Ok(summary)
}

pub(super) fn encode_composite_footer(
    plan: &Fp32RouteCompositePlan,
    summary: Fp32RouteCompositeSummary,
) -> Result<[u8; FP32_ROUTE_COMPOSITE_FOOTER_BYTES as usize]> {
    plan.validate()?;
    summary.route.validate()?;
    if summary.composite_bytes != plan.composite_bytes
        || summary.block_count != plan.block_count
        || summary.pages_digest != plan.fp32.summary.pages_digest
        || summary.route.record_count != plan.route_shape.record_count
        || summary.route.body_bytes != plan.route_body_bytes
        || summary.route.maximum_key_bytes != plan.maximum_route_key_bytes
        || summary.route.maximum_frame_bytes != plan.maximum_route_frame_bytes
    {
        return Err(corrupt(
            "FP32/route composite footer disagrees with its frozen plan",
        ));
    }
    let mut footer = [0_u8; FP32_ROUTE_COMPOSITE_FOOTER_BYTES as usize];
    footer[..8].copy_from_slice(FOOTER_MAGIC);
    put_u16(&mut footer, 8, MAJOR);
    put_u16(&mut footer, 10, MINOR);
    put_u32(&mut footer, 12, FP32_ROUTE_COMPOSITE_FOOTER_BYTES as u32);
    put_u64(&mut footer, 16, summary.composite_bytes);
    put_u64(&mut footer, 24, summary.block_count);
    put_u64(&mut footer, 32, summary.route.record_count);
    put_u64(&mut footer, 40, plan.fp32.shape.page_region_bytes);
    put_u64(&mut footer, 48, summary.route.body_bytes);
    put_u32(&mut footer, 56, summary.route.maximum_key_bytes);
    put_u32(&mut footer, 60, summary.route.maximum_value_bytes);
    put_u32(&mut footer, 64, summary.route.maximum_frame_bytes);
    footer[72..104].copy_from_slice(&summary.fp32_file_digest);
    footer[104..136].copy_from_slice(&summary.pages_digest);
    footer[136..168].copy_from_slice(&summary.route.body_digest);
    footer[168..200].copy_from_slice(&summary.blocks_digest);
    let crc = checksum::hash(&footer);
    put_u32(&mut footer, FOOTER_CRC_OFFSET, crc);
    Ok(footer)
}

pub(super) fn inspect_composite_footer(
    bytes: &[u8],
    plan: &Fp32RouteCompositePlan,
) -> Result<Fp32RouteCompositeSummary> {
    if bytes.len() != FP32_ROUTE_COMPOSITE_FOOTER_BYTES as usize
        || bytes[..8] != FOOTER_MAGIC[..]
        || u16_at(bytes, 8)? != MAJOR
        || u16_at(bytes, 10)? != MINOR
        || u32_at(bytes, 12)? != FP32_ROUTE_COMPOSITE_FOOTER_BYTES as u32
        || bytes[68..72]
            .iter()
            .chain(bytes[204..].iter())
            .any(|byte| *byte != 0)
    {
        return Err(corrupt("FP32/route composite footer is invalid"));
    }
    let stored_crc = u32_at(bytes, FOOTER_CRC_OFFSET)?;
    let mut protected = [0_u8; FP32_ROUTE_COMPOSITE_FOOTER_BYTES as usize];
    protected.copy_from_slice(bytes);
    put_u32(&mut protected, FOOTER_CRC_OFFSET, 0);
    if stored_crc != checksum::hash(&protected)
        || u64_at(bytes, 32)? != plan.route_shape.record_count
        || u64_at(bytes, 40)? != plan.fp32.shape.page_region_bytes
    {
        return Err(corrupt(
            "FP32/route composite footer checksum or shape is invalid",
        ));
    }
    let route_body_bytes = u64_at(bytes, 48)?;
    let route_file_bytes = (super::POINT_ROUTE_SPOOL_HEADER_BYTES as u64)
        .checked_add(route_body_bytes)
        .ok_or_else(|| corrupt("FP32/route footer spool bytes overflow"))?;
    let route = PointRouteSpoolSummary {
        record_count: u64_at(bytes, 32)?,
        body_bytes: route_body_bytes,
        file_bytes: route_file_bytes,
        maximum_key_bytes: u32_at(bytes, 56)?,
        maximum_value_bytes: u32_at(bytes, 60)?,
        maximum_frame_bytes: u32_at(bytes, 64)?,
        body_digest: array_at(bytes, 136)?,
    }
    .validate()?;
    let summary = Fp32RouteCompositeSummary {
        composite_bytes: u64_at(bytes, 16)?,
        block_count: u64_at(bytes, 24)?,
        fp32_file_digest: array_at(bytes, 72)?,
        pages_digest: array_at(bytes, 104)?,
        route,
        blocks_digest: array_at(bytes, 168)?,
    };
    if encode_composite_footer(plan, summary)? != bytes {
        return Err(corrupt("FP32/route composite footer is not canonical"));
    }
    Ok(summary)
}

fn composite_identity_digest(plan: &Fp32RouteCompositePlan) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(IDENTITY_DOMAIN);
    hasher.update(&plan.point_route_identity.fp32_data_file_bytes.to_le_bytes());
    hasher.update(&plan.point_route_identity.partition_model_digest);
    hasher.update(&plan.point_route_identity.locality_layout_digest);
    hasher.update(&plan.route_shape.record_count.to_le_bytes());
    hasher.update(&plan.route_shape.tenant_bytes.to_le_bytes());
    hasher.update(&plan.route_shape.resource_id_bytes.to_le_bytes());
    hasher.update(&plan.route_shape.maximum_tuple_bytes.to_le_bytes());
    *hasher.finalize().as_bytes()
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

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(array_at(bytes, offset)?))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(array_at(bytes, offset)?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(array_at(bytes, offset)?))
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("FP32/route composite field is truncated"))
}
