use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Digest, ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::segmented_quantization::{
    PreparedSegmentedQuantizedQuery, SegmentedVectorQuantizationModel,
};
use cognivium_types::{ResourceId, TenantId};

use crate::config::{MAX_STRING_BYTES, PagedVectorConfig};
use crate::format::bytes::{
    SliceReader, overwrite_u32, put_u16, put_u32, put_u64, read_source, read_source_vec,
    resource_digest, tenant_digest,
};
use crate::format::{DataPlan, OrderedRecordCursor, PageFence, encoded_record_bytes};
use crate::model::DocumentKey;

use super::{corrupt, incompatible, limit};

const FILE_MAGIC: &[u8; 8] = b"CGVQDAT1";
const PAGE_MAGIC: &[u8; 8] = b"CGVQPAG1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(crate) const QUANTIZED_DATA_HEADER_BYTES: usize = 160;
const FILE_HEADER_CRC_OFFSET: usize = 72;
const PAGE_FIXED_HEADER_BYTES: usize = 160;
const PAGE_HEADER_CRC_OFFSET: usize = 148;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QuantizedDataSummary {
    pub(crate) tenant_count: u64,
    pub(crate) page_count: u64,
    pub(crate) record_count: u64,
    pub(crate) file_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
struct DataShape {
    dimension: u32,
    record_count: u64,
    page_count: u64,
    file_bytes: u64,
    model_digest: [u8; 32],
}

#[derive(Debug)]
pub(crate) struct QuantizedDataIndex {
    source: Arc<dyn ArtifactByteSource>,
    shape: DataShape,
}

#[derive(Debug)]
struct PageHeader<'a> {
    header_bytes: usize,
    record_count: u32,
    ids_bytes: usize,
    artifact_bytes: usize,
    tenant_digest: [u8; 32],
    first_resource: &'a str,
    last_resource: &'a str,
    next_offset: u64,
    ids_crc32: u32,
    artifact_crc32: u32,
    header_crc32: u32,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_quantized_data_cursor(
    cursor: &mut dyn OrderedRecordCursor,
    plan: DataPlan,
    config: &PagedVectorConfig,
    model: &dyn SegmentedVectorQuantizationModel,
    output: &mut dyn Write,
    tenant_sink: &mut dyn FnMut(&str, u64, u32) -> Result<()>,
    page_sink: &mut dyn FnMut(&str, PageFence) -> Result<()>,
) -> Result<QuantizedDataSummary> {
    if model.spec().dimension != config.dimension
        || model.spec().metric != config.metric
        || model.shape().model_digest.algorithm != "blake3"
    {
        return Err(corrupt(
            "quantized data model does not match the vector configuration",
        ));
    }
    let model_digest = digest_bytes(&model.shape().model_digest)?;
    let header = encode_file_header(config, plan, model_digest)?;
    write_all(output, &header)?;
    let mut output_offset = QUANTIZED_DATA_HEADER_BYTES as u64;
    let mut current_tenant = None::<String>;
    let mut tenant_records = 0_u64;
    let mut tenant_pages = 0_u32;
    let mut records = 0_u64;
    let mut pages = 0_u64;
    let mut tenants = 0_u64;
    let mut exact_page_bytes = 0_usize;
    let mut ids = Vec::<String>::new();
    let mut vectors = Vec::<Vec<f32>>::new();
    let mut previous = None::<DocumentKey>;

    while cursor.advance()? {
        let (key, record) = cursor.current()?;
        validate_order(key, previous.as_ref())?;
        let tenant_changed = current_tenant.as_deref() != Some(key.tenant.as_str());
        let exact_record_bytes = encoded_record_bytes(config, key)?;
        let page_full = !tenant_changed
            && exact_page_bytes != 0
            && exact_page_bytes
                .checked_add(exact_record_bytes)
                .is_none_or(|bytes| bytes > config.data_page_bytes);
        if (tenant_changed || page_full) && !ids.is_empty() {
            let tenant = current_tenant
                .as_deref()
                .ok_or_else(|| corrupt("quantized page has no tenant"))?;
            flush_page(
                output,
                &mut output_offset,
                tenant,
                &mut ids,
                &mut vectors,
                model,
                &mut pages,
                &mut tenant_pages,
                page_sink,
            )?;
            exact_page_bytes = 0;
        }
        if tenant_changed {
            if let Some(tenant) = current_tenant.as_deref() {
                tenant_sink(tenant, tenant_records, tenant_pages)?;
                tenants = tenants
                    .checked_add(1)
                    .ok_or_else(|| limit("quantized tenant count overflows"))?;
            }
            current_tenant = Some(key.tenant.clone());
            tenant_records = 0;
            tenant_pages = 0;
        }
        exact_page_bytes = exact_page_bytes
            .checked_add(exact_record_bytes)
            .ok_or_else(|| limit("quantized page planning bytes overflow"))?;
        ids.try_reserve(1)
            .map_err(|_| limit("quantized page IDs exceed address space"))?;
        vectors
            .try_reserve(1)
            .map_err(|_| limit("quantized page vectors exceed address space"))?;
        ids.push(key.id.clone());
        vectors.push(record.vector.clone());
        tenant_records = tenant_records
            .checked_add(1)
            .ok_or_else(|| limit("quantized tenant record count overflows"))?;
        records = records
            .checked_add(1)
            .ok_or_else(|| limit("quantized record count overflows"))?;
        previous = Some(key.clone());
    }
    if let Some(tenant) = current_tenant.as_deref() {
        flush_page(
            output,
            &mut output_offset,
            tenant,
            &mut ids,
            &mut vectors,
            model,
            &mut pages,
            &mut tenant_pages,
            page_sink,
        )?;
        tenant_sink(tenant, tenant_records, tenant_pages)?;
        tenants = tenants
            .checked_add(1)
            .ok_or_else(|| limit("quantized tenant count overflows"))?;
    }
    if records != plan.record_count || pages != plan.page_count || tenants != plan.tenant_count {
        return Err(corrupt(
            "quantized data disagrees with the frozen exact page plan",
        ));
    }
    Ok(QuantizedDataSummary {
        tenant_count: tenants,
        page_count: pages,
        record_count: records,
        file_bytes: output_offset,
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_page(
    output: &mut dyn Write,
    output_offset: &mut u64,
    tenant: &str,
    ids: &mut Vec<String>,
    vectors: &mut Vec<Vec<f32>>,
    model: &dyn SegmentedVectorQuantizationModel,
    pages: &mut u64,
    tenant_pages: &mut u32,
    page_sink: &mut dyn FnMut(&str, PageFence) -> Result<()>,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    if ids.len() != vectors.len() {
        return Err(corrupt("quantized page ID/vector counts disagree"));
    }
    let first = ids
        .first()
        .ok_or_else(|| corrupt("quantized page first ID is missing"))?;
    let last = ids
        .last()
        .ok_or_else(|| corrupt("quantized page last ID is missing"))?;
    let ids_payload = encode_ids(ids)?;
    let artifact = model.encode_page(vectors)?;
    let shape = model.inspect_page(&artifact)?;
    if shape.vector_count != ids.len() as u64 {
        return Err(corrupt("quantized model page count disagrees with IDs"));
    }
    let next_offset = (*output_offset)
        .checked_add(page_header_bytes(first, last)? as u64)
        .and_then(|value| value.checked_add(ids_payload.len() as u64))
        .and_then(|value| value.checked_add(artifact.len() as u64))
        .ok_or_else(|| limit("quantized page offset overflows"))?;
    let header = encode_page_header(
        tenant,
        first,
        last,
        u32::try_from(ids.len()).map_err(|_| limit("quantized page count exceeds u32"))?,
        &ids_payload,
        &artifact,
        next_offset,
    )?;
    let span = next_offset
        .checked_sub(*output_offset)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| limit("quantized page span exceeds u32"))?;
    let header_crc32 = u32_at(&header, PAGE_HEADER_CRC_OFFSET)?;
    write_all(output, &header)?;
    write_all(output, &ids_payload)?;
    write_all(output, &artifact)?;
    page_sink(
        tenant,
        PageFence {
            tenant_digest: tenant_digest(tenant),
            first_resource: first.clone(),
            last_resource: last.clone(),
            data_offset: *output_offset,
            data_bytes: span,
            record_count: u32::try_from(ids.len())
                .map_err(|_| limit("quantized page count exceeds u32"))?,
            data_header_crc32: header_crc32,
        },
    )?;
    *output_offset = next_offset;
    *pages = pages
        .checked_add(1)
        .ok_or_else(|| limit("quantized page count overflows"))?;
    *tenant_pages = tenant_pages
        .checked_add(1)
        .ok_or_else(|| limit("quantized tenant page count overflows"))?;
    ids.clear();
    vectors.clear();
    Ok(())
}

impl QuantizedDataIndex {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        config: &PagedVectorConfig,
        model_digest: &Digest,
    ) -> Result<Self> {
        let header = read_source::<QUANTIZED_DATA_HEADER_BYTES>(source.as_ref(), 0)?;
        let shape = parse_file_header(&header, source.len(), config, model_digest)?;
        Ok(Self { source, shape })
    }

    pub(crate) fn record_count(&self) -> u64 {
        self.shape.record_count
    }

    pub(crate) fn page_count(&self) -> u64 {
        self.shape.page_count
    }

    pub(crate) fn file_bytes(&self) -> u64 {
        self.shape.file_bytes
    }

    pub(crate) fn read_extent(
        &self,
        tenant: &TenantId,
        fences: &[PageFence],
        model: &dyn SegmentedVectorQuantizationModel,
        query: &PreparedSegmentedQuantizedQuery,
        budget: &mut ResourceBudget,
        mut visitor: impl FnMut(ResourceId, f32) -> Result<()>,
    ) -> Result<u64> {
        let first = fences
            .first()
            .ok_or_else(|| corrupt("quantized extent has no fences"))?;
        let last = fences
            .last()
            .ok_or_else(|| corrupt("quantized extent has no fences"))?;
        let end = last
            .data_offset
            .checked_add(u64::from(last.data_bytes))
            .ok_or_else(|| corrupt("quantized extent end overflows"))?;
        let length = end
            .checked_sub(first.data_offset)
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| limit("quantized extent exceeds address space"))?;
        budget.consume_io(length as u64)?;
        let bytes = read_source_vec(self.source.as_ref(), first.data_offset, length)?;
        let mut cursor = 0_usize;
        let mut records = 0_u64;
        let mut expected_offset = first.data_offset;
        for fence in fences {
            if fence.data_offset != expected_offset {
                return Err(corrupt("quantized extent fences are not contiguous"));
            }
            let page_bytes = fence.data_bytes as usize;
            let page = bytes
                .get(
                    cursor
                        ..cursor
                            .checked_add(page_bytes)
                            .ok_or_else(|| corrupt("quantized extent page offset overflows"))?,
                )
                .ok_or_else(|| corrupt("quantized extent page is truncated"))?;
            let count = parse_page(
                page,
                fence,
                tenant,
                self.shape,
                model,
                query,
                budget,
                &mut visitor,
            )?;
            records = records
                .checked_add(count)
                .ok_or_else(|| corrupt("quantized extent record count overflows"))?;
            cursor += page_bytes;
            expected_offset = expected_offset
                .checked_add(u64::from(fence.data_bytes))
                .ok_or_else(|| corrupt("quantized extent offset overflows"))?;
        }
        if cursor != bytes.len() || expected_offset != end {
            return Err(corrupt("quantized extent bytes are not fully consumed"));
        }
        Ok(records)
    }
}

#[allow(clippy::too_many_arguments)]
fn parse_page(
    bytes: &[u8],
    fence: &PageFence,
    tenant: &TenantId,
    shape: DataShape,
    model: &dyn SegmentedVectorQuantizationModel,
    query: &PreparedSegmentedQuantizedQuery,
    budget: &mut ResourceBudget,
    visitor: &mut dyn FnMut(ResourceId, f32) -> Result<()>,
) -> Result<u64> {
    let fixed = bytes
        .get(..PAGE_FIXED_HEADER_BYTES)
        .ok_or_else(|| corrupt("quantized page fixed header is truncated"))?;
    let first_len = u16_at(fixed, 144)? as usize;
    let last_len = u16_at(fixed, 146)? as usize;
    let header_bytes = PAGE_FIXED_HEADER_BYTES
        .checked_add(first_len)
        .and_then(|value| value.checked_add(last_len))
        .ok_or_else(|| corrupt("quantized page header bytes overflow"))?;
    let header = bytes
        .get(..header_bytes)
        .ok_or_else(|| corrupt("quantized page header is truncated"))?;
    let parsed = parse_page_header(header)?;
    let expected_end = fence
        .data_offset
        .checked_add(u64::from(fence.data_bytes))
        .ok_or_else(|| corrupt("quantized page fence overflows"))?;
    if parsed.tenant_digest != tenant_digest(tenant.as_str())
        || parsed.record_count != fence.record_count
        || parsed.first_resource != fence.first_resource
        || parsed.last_resource != fence.last_resource
        || parsed.next_offset != expected_end
        || parsed.header_crc32 != fence.data_header_crc32
        || bytes.len() != fence.data_bytes as usize
    {
        return Err(corrupt("quantized page does not bind its route fence"));
    }
    let ids_start = parsed.header_bytes;
    let artifact_start = ids_start
        .checked_add(parsed.ids_bytes)
        .ok_or_else(|| corrupt("quantized ID section overflows"))?;
    let end = artifact_start
        .checked_add(parsed.artifact_bytes)
        .ok_or_else(|| corrupt("quantized artifact section overflows"))?;
    if end != bytes.len() {
        return Err(corrupt("quantized page sections do not fill the page"));
    }
    let ids_payload = &bytes[ids_start..artifact_start];
    let artifact = &bytes[artifact_start..end];
    if checksum::hash(ids_payload) != parsed.ids_crc32
        || checksum::hash(artifact) != parsed.artifact_crc32
    {
        return Err(corrupt("quantized page section checksum is invalid"));
    }
    let ids = decode_ids(ids_payload, parsed.record_count as usize)?;
    let page = model.open_page(artifact)?;
    if page.shape().vector_count != u64::from(parsed.record_count)
        || page.shape().dimension != shape.dimension
        || digest_bytes(&page.shape().model_digest)? != shape.model_digest
    {
        return Err(corrupt("quantized provider page shape is inconsistent"));
    }
    for (ordinal, id) in ids.into_iter().enumerate() {
        let estimate = page.estimate(query, ordinal as u64, budget)?;
        visitor(id, -estimate.estimate)?;
    }
    Ok(u64::from(parsed.record_count))
}

pub(crate) fn maximum_quantized_data_bytes(
    plan: DataPlan,
    config: &PagedVectorConfig,
    bits_per_dimension: u8,
) -> Result<u64> {
    let padded = u64::from(config.dimension).div_ceil(64) * 64;
    let record = padded
        .checked_div(8)
        .and_then(|value| value.checked_mul(u64::from(bits_per_dimension)))
        .and_then(|value| value.checked_add(12))
        .ok_or_else(|| limit("quantized code record bound overflows"))?;
    let page_artifacts = plan
        .record_count
        .checked_mul(record)
        .and_then(|value| value.checked_add(plan.page_count.checked_mul(144)?))
        .ok_or_else(|| limit("quantized page artifact bound overflows"))?;
    let ids = plan
        .record_count
        .checked_mul((MAX_STRING_BYTES + 2) as u64)
        .ok_or_else(|| limit("quantized ID bound overflows"))?;
    let headers = plan
        .page_count
        .checked_mul((PAGE_FIXED_HEADER_BYTES + MAX_STRING_BYTES * 2) as u64)
        .ok_or_else(|| limit("quantized page header bound overflows"))?;
    (QUANTIZED_DATA_HEADER_BYTES as u64)
        .checked_add(page_artifacts)
        .and_then(|value| value.checked_add(ids))
        .and_then(|value| value.checked_add(headers))
        .ok_or_else(|| limit("quantized data file bound overflows"))
}

fn encode_file_header(
    config: &PagedVectorConfig,
    plan: DataPlan,
    model_digest: [u8; 32],
) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(QUANTIZED_DATA_HEADER_BYTES);
    bytes.extend_from_slice(FILE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, QUANTIZED_DATA_HEADER_BYTES as u32);
    put_u32(&mut bytes, config.dimension);
    put_u32(&mut bytes, 0);
    put_u64(&mut bytes, plan.record_count);
    put_u64(&mut bytes, plan.page_count);
    bytes.extend_from_slice(&model_digest);
    put_u32(&mut bytes, 0);
    bytes.resize(QUANTIZED_DATA_HEADER_BYTES, 0);
    let crc = checksum::hash(&bytes[..FILE_HEADER_CRC_OFFSET]);
    overwrite_u32(&mut bytes, FILE_HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_file_header(
    bytes: &[u8],
    file_bytes: u64,
    config: &PagedVectorConfig,
    model_digest: &Digest,
) -> Result<DataShape> {
    if bytes.len() != QUANTIZED_DATA_HEADER_BYTES || &bytes[..8] != FILE_MAGIC {
        return Err(incompatible("quantized data header is unsupported"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()? as usize;
    let dimension = reader.u32()?;
    let reserved = reader.u32()?;
    let record_count = reader.u64()?;
    let page_count = reader.u64()?;
    let encoded_digest: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("quantized model digest is truncated"))?;
    let header_crc = reader.u32()?;
    if reader
        .take(reader.remaining())?
        .iter()
        .any(|byte| *byte != 0)
        || major != MAJOR
        || minor != MINOR
        || header_bytes != QUANTIZED_DATA_HEADER_BYTES
        || dimension != config.dimension
        || reserved != 0
        || encoded_digest != digest_bytes(model_digest)?
        || checksum::hash(&bytes[..FILE_HEADER_CRC_OFFSET]) != header_crc
        || (record_count == 0)
            != (page_count == 0 && file_bytes == QUANTIZED_DATA_HEADER_BYTES as u64)
        || (record_count != 0 && (page_count == 0 || file_bytes <= bytes.len() as u64))
    {
        return Err(corrupt("quantized data header shape is invalid"));
    }
    Ok(DataShape {
        dimension,
        record_count,
        page_count,
        file_bytes,
        model_digest: encoded_digest,
    })
}

fn encode_page_header(
    tenant: &str,
    first: &str,
    last: &str,
    record_count: u32,
    ids: &[u8],
    artifact: &[u8],
    next_offset: u64,
) -> Result<Vec<u8>> {
    let header_bytes = page_header_bytes(first, last)?;
    let mut bytes = Vec::with_capacity(header_bytes);
    bytes.extend_from_slice(PAGE_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(
        &mut bytes,
        u32::try_from(header_bytes).map_err(|_| limit("quantized header exceeds u32"))?,
    );
    put_u32(&mut bytes, record_count);
    put_u32(
        &mut bytes,
        u32::try_from(ids.len()).map_err(|_| limit("quantized IDs exceed u32"))?,
    );
    put_u32(
        &mut bytes,
        u32::try_from(artifact.len()).map_err(|_| limit("quantized artifact exceeds u32"))?,
    );
    put_u32(&mut bytes, 0);
    bytes.extend_from_slice(&tenant_digest(tenant));
    bytes.extend_from_slice(&resource_digest(first));
    bytes.extend_from_slice(&resource_digest(last));
    put_u64(&mut bytes, next_offset);
    put_u32(&mut bytes, checksum::hash(ids));
    put_u32(&mut bytes, checksum::hash(artifact));
    put_u16(
        &mut bytes,
        u16::try_from(first.len()).map_err(|_| limit("quantized first ID exceeds u16"))?,
    );
    put_u16(
        &mut bytes,
        u16::try_from(last.len()).map_err(|_| limit("quantized last ID exceeds u16"))?,
    );
    put_u32(&mut bytes, 0);
    bytes.resize(PAGE_FIXED_HEADER_BYTES, 0);
    bytes.extend_from_slice(first.as_bytes());
    bytes.extend_from_slice(last.as_bytes());
    let crc = page_header_crc(&bytes)?;
    overwrite_u32(&mut bytes, PAGE_HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

fn parse_page_header(bytes: &[u8]) -> Result<PageHeader<'_>> {
    if bytes.len() < PAGE_FIXED_HEADER_BYTES || &bytes[..8] != PAGE_MAGIC {
        return Err(corrupt("quantized page header is unsupported"));
    }
    let mut reader = SliceReader::new(&bytes[8..PAGE_FIXED_HEADER_BYTES]);
    if reader.u16()? != MAJOR || reader.u16()? != MINOR {
        return Err(incompatible("quantized page version is unsupported"));
    }
    let header_bytes = reader.u32()? as usize;
    let record_count = reader.u32()?;
    let ids_bytes = reader.u32()? as usize;
    let artifact_bytes = reader.u32()? as usize;
    let reserved = reader.u32()?;
    let tenant_digest: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("quantized tenant digest is truncated"))?;
    let first_digest: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("quantized first digest is truncated"))?;
    let last_digest: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("quantized last digest is truncated"))?;
    let next_offset = reader.u64()?;
    let ids_crc32 = reader.u32()?;
    let artifact_crc32 = reader.u32()?;
    let first_len = reader.u16()? as usize;
    let last_len = reader.u16()? as usize;
    let header_crc32 = reader.u32()?;
    if reader
        .take(reader.remaining())?
        .iter()
        .any(|byte| *byte != 0)
        || header_bytes != bytes.len()
        || record_count == 0
        || ids_bytes == 0
        || artifact_bytes == 0
        || reserved != 0
        || first_len == 0
        || last_len == 0
        || first_len > MAX_STRING_BYTES
        || last_len > MAX_STRING_BYTES
        || PAGE_FIXED_HEADER_BYTES
            .checked_add(first_len)
            .and_then(|value| value.checked_add(last_len))
            != Some(header_bytes)
        || page_header_crc(bytes)? != header_crc32
    {
        return Err(corrupt("quantized page header shape is invalid"));
    }
    let first = decode_resource(&bytes[PAGE_FIXED_HEADER_BYTES..][..first_len])?;
    let last_start = PAGE_FIXED_HEADER_BYTES + first_len;
    let last = decode_resource(&bytes[last_start..][..last_len])?;
    if first > last
        || resource_digest(first) != first_digest
        || resource_digest(last) != last_digest
    {
        return Err(corrupt("quantized page resource fence is invalid"));
    }
    Ok(PageHeader {
        header_bytes,
        record_count,
        ids_bytes,
        artifact_bytes,
        tenant_digest,
        first_resource: first,
        last_resource: last,
        next_offset,
        ids_crc32,
        artifact_crc32,
        header_crc32,
    })
}

fn encode_ids(ids: &[String]) -> Result<Vec<u8>> {
    let capacity = ids.iter().try_fold(0_usize, |total, id| {
        total
            .checked_add(2)
            .and_then(|value| value.checked_add(id.len()))
            .ok_or_else(|| limit("quantized ID payload overflows"))
    })?;
    let mut output = Vec::with_capacity(capacity);
    let mut previous = None::<&str>;
    for id in ids {
        ResourceId::parse(id.clone()).map_err(|_| corrupt("quantized ID is invalid"))?;
        if previous.is_some_and(|value| value >= id.as_str()) || id.len() > MAX_STRING_BYTES {
            return Err(corrupt("quantized IDs are not strictly ordered"));
        }
        put_u16(
            &mut output,
            u16::try_from(id.len()).map_err(|_| limit("quantized ID exceeds u16"))?,
        );
        output.extend_from_slice(id.as_bytes());
        previous = Some(id);
    }
    Ok(output)
}

fn decode_ids(bytes: &[u8], count: usize) -> Result<Vec<ResourceId>> {
    let mut reader = SliceReader::new(bytes);
    let mut output = Vec::new();
    output
        .try_reserve_exact(count)
        .map_err(|_| limit("quantized decoded IDs exceed address space"))?;
    for _ in 0..count {
        let length = reader.u16()? as usize;
        if length == 0 || length > MAX_STRING_BYTES {
            return Err(corrupt("quantized decoded ID length is invalid"));
        }
        let id = std::str::from_utf8(reader.take(length)?)
            .map_err(|_| corrupt("quantized decoded ID is not UTF-8"))?;
        let id = ResourceId::parse(id.to_owned())
            .map_err(|_| corrupt("quantized decoded ID is invalid"))?;
        if output
            .last()
            .is_some_and(|previous: &ResourceId| previous >= &id)
        {
            return Err(corrupt("quantized decoded IDs are not ordered"));
        }
        output.push(id);
    }
    reader.finish()?;
    Ok(output)
}

fn page_header_bytes(first: &str, last: &str) -> Result<usize> {
    if first.is_empty()
        || last.is_empty()
        || first.len() > MAX_STRING_BYTES
        || last.len() > MAX_STRING_BYTES
    {
        return Err(corrupt("quantized page fence length is invalid"));
    }
    PAGE_FIXED_HEADER_BYTES
        .checked_add(first.len())
        .and_then(|value| value.checked_add(last.len()))
        .ok_or_else(|| limit("quantized page header length overflows"))
}

fn page_header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() < PAGE_HEADER_CRC_OFFSET + 4 {
        return Err(corrupt("quantized page header CRC range is invalid"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..PAGE_HEADER_CRC_OFFSET]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[PAGE_HEADER_CRC_OFFSET + 4..]);
    Ok(hasher.finalize())
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt("quantized model digest is invalid"));
    }
    let mut output = [0_u8; 32];
    for (index, byte) in output.iter_mut().enumerate() {
        let offset = index * 2;
        *byte = u8::from_str_radix(&digest.value[offset..offset + 2], 16)
            .map_err(|_| corrupt("quantized model digest is invalid"))?;
    }
    Ok(output)
}

fn validate_order(key: &DocumentKey, previous: Option<&DocumentKey>) -> Result<()> {
    if key.tenant.is_empty()
        || key.id.is_empty()
        || key.tenant.len() > MAX_STRING_BYTES
        || key.id.len() > MAX_STRING_BYTES
        || previous.is_some_and(|value| value >= key)
    {
        return Err(corrupt("quantized cursor order or key is invalid"));
    }
    Ok(())
}

fn decode_resource(bytes: &[u8]) -> Result<&str> {
    let value =
        std::str::from_utf8(bytes).map_err(|_| corrupt("quantized resource fence is not UTF-8"))?;
    ResourceId::parse(value.to_owned())
        .map_err(|_| corrupt("quantized resource fence is invalid"))?;
    Ok(value)
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(
        bytes
            .get(offset..offset + 2)
            .ok_or_else(|| corrupt("quantized u16 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("quantized u16 is truncated"))?,
    ))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or_else(|| corrupt("quantized u32 is truncated"))?
            .try_into()
            .map_err(|_| corrupt("quantized u32 is truncated"))?,
    ))
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|value| StableError::new("ARTIFACT_STREAM_IO", value.to_string()))
}
