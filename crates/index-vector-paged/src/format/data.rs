use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{ArtifactByteSource, VectorMetric};
use cognivium_page_codec::{
    CompressionProbeKey, PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::config::{MAX_STRING_BYTES, PagedVectorConfig};
use crate::metrics::PagedVectorMetrics;
use crate::model::{DocumentKey, TenantLocation, VectorRecord};

use super::bytes::{
    SliceReader, overwrite_u32, put_u16, put_u32, put_u64, read_source, resource_digest,
    tenant_digest,
};
use super::data_stream::{MapRecordCursor, OrderedRecordCursor};
use super::{corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGVPDAT1";
const PAGE_MAGIC: &[u8; 8] = b"CGVPPAG1";
const MAJOR: u16 = 1;
const LEGACY_MINOR: u16 = 0;
const FENCED_MINOR: u16 = 1;
const CURRENT_MINOR: u16 = FENCED_MINOR;
pub(crate) const DATA_HEADER_BYTES: usize = 96;
const HEADER_BYTES: usize = DATA_HEADER_BYTES;
const LEGACY_PAGE_HEADER_BYTES: usize = 128;
const FENCED_PAGE_PREFIX_BYTES: usize = 160;
pub(crate) const MAX_PAGE_HEADER_BYTES: usize = FENCED_PAGE_PREFIX_BYTES + 2 * MAX_STRING_BYTES;
const FENCED_HEADER_CRC_OFFSET: usize = 156;
const RAW_FLAGS: u32 = 0;
const COMPRESSED_FLAGS: u32 = 1;

#[derive(Debug)]
pub(crate) struct DataBuildSummary {
    pub(crate) locations: Vec<(String, TenantLocation)>,
    pub(crate) page_fences: Vec<(String, PageFence)>,
    pub(crate) page_count: u64,
    pub(crate) raw_pages: u64,
    pub(crate) compressed_pages: u64,
    pub(crate) file_bytes: u64,
}

/// Canonical physical identity emitted when one immutable data page closes.
/// The complete resource fences remain the ordering authority; digests in the
/// page header are only integrity accelerators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PageFence {
    pub(crate) tenant_digest: [u8; 32],
    pub(crate) first_resource: String,
    pub(crate) last_resource: String,
    pub(crate) data_offset: u64,
    pub(crate) data_bytes: u32,
    pub(crate) record_count: u32,
    pub(crate) data_header_crc32: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ScanStats {
    pub page_count: u64,
    pub record_count: u64,
    pub physical_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TenantScanContext<'a> {
    pub(crate) base_watermark: CommitSeq,
    pub(crate) config: &'a PagedVectorConfig,
    pub(crate) codecs: &'a PageCodecRuntime,
    pub(crate) metrics: &'a PagedVectorMetrics,
}

#[derive(Debug, Clone, Copy)]
struct DataShape {
    minor: u16,
    dimension: u32,
    record_count: u64,
    page_count: u64,
    file_bytes: u64,
    maximum_page_bytes: usize,
    minimum_page_header_bytes: usize,
    maximum_page_header_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct DataIndex {
    source: Arc<dyn ArtifactByteSource>,
    shape: DataShape,
}

#[derive(Debug)]
struct PageHeader<'a> {
    codec: PageCodecKey,
    flags: u32,
    decoded_bytes: usize,
    encoded_bytes: usize,
    record_count: u32,
    tenant_digest: [u8; 32],
    first_resource_digest: [u8; 32],
    last_resource_digest: Option<[u8; 32]>,
    first_resource: Option<&'a str>,
    last_resource: Option<&'a str>,
    next_offset: u64,
    encoded_crc32: u32,
    decoded_crc32: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DataPlan {
    pub(crate) record_count: u64,
    pub(crate) tenant_count: u64,
    pub(crate) page_count: u64,
    pub(crate) payload_bytes: u64,
    pub(crate) page_header_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct DataPlanAccumulator {
    config: PagedVectorConfig,
    plan: DataPlan,
    current_tenant: Option<String>,
    page_payload_bytes: usize,
    first_resource: Option<String>,
    last_resource: Option<String>,
    previous: Option<DocumentKey>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DataStreamSummary {
    pub(crate) tenant_count: u64,
    pub(crate) page_count: u64,
    pub(crate) raw_pages: u64,
    pub(crate) compressed_pages: u64,
    pub(crate) file_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
struct PageEnvelopeShape {
    header_bytes: usize,
    encoded_bytes: usize,
}

pub(crate) fn write_data(
    records: &BTreeMap<DocumentKey, VectorRecord>,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    output: &mut dyn Write,
) -> Result<DataBuildSummary> {
    let mut planning = MapRecordCursor::new(records);
    let plan = plan_data_cursor(&mut planning, config)?;
    let mut cursor = MapRecordCursor::new(records);
    let mut locations = Vec::new();
    let mut page_fences = Vec::new();
    let summary = write_data_cursor_observed(
        &mut cursor,
        plan,
        config,
        codecs,
        output,
        &mut |tenant, location| {
            locations.push((tenant.to_owned(), location));
            Ok(())
        },
        &mut |tenant, fence| {
            page_fences.push((tenant.to_owned(), fence));
            Ok(())
        },
    )?;
    Ok(DataBuildSummary {
        locations,
        page_fences,
        page_count: summary.page_count,
        raw_pages: summary.raw_pages,
        compressed_pages: summary.compressed_pages,
        file_bytes: summary.file_bytes,
    })
}

pub(crate) fn write_data_cursor(
    cursor: &mut dyn OrderedRecordCursor,
    plan: DataPlan,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    output: &mut dyn Write,
    tenant_sink: &mut dyn FnMut(&str, TenantLocation) -> Result<()>,
) -> Result<DataStreamSummary> {
    write_data_cursor_observed(
        cursor,
        plan,
        config,
        codecs,
        output,
        tenant_sink,
        &mut |_, _| Ok(()),
    )
}

pub(crate) fn write_data_cursor_observed(
    cursor: &mut dyn OrderedRecordCursor,
    plan: DataPlan,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    output: &mut dyn Write,
    tenant_sink: &mut dyn FnMut(&str, TenantLocation) -> Result<()>,
    page_sink: &mut dyn FnMut(&str, PageFence) -> Result<()>,
) -> Result<DataStreamSummary> {
    let mut header = vec![0_u8; HEADER_BYTES];
    encode_data_header(&mut header, config, plan.record_count, plan.page_count, 0)?;
    write_all(output, &header)?;
    let mut output_offset = HEADER_BYTES as u64;
    let mut tenant_count = 0_u64;
    let mut record_count = 0_u64;
    let mut page_count = 0_u64;
    let mut raw_pages = 0_u64;
    let mut compressed_pages = 0_u64;
    let mut encoders = PageCodecEncoderPool::with_runtime(codecs.clone());
    let mut current_tenant = None::<String>;
    let mut current_digest = [0_u8; 32];
    let mut tenant_data_start = output_offset;
    let mut tenant_pages = 0_u32;
    let mut tenant_records = 0_u64;
    let mut page_payload = Vec::new();
    let mut page_records = 0_u32;
    let mut page_first_id = String::new();
    let mut page_last_id = String::new();
    let mut previous = None::<DocumentKey>;

    while cursor.advance()? {
        let (key, record) = cursor.current()?;
        validate_cursor_order(key, previous.as_ref())?;
        if current_tenant.as_deref() != Some(key.tenant.as_str()) {
            if let Some(tenant) = current_tenant.as_deref() {
                flush_data_page(
                    output,
                    &mut output_offset,
                    config,
                    &mut encoders,
                    &mut page_payload,
                    &mut page_records,
                    current_digest,
                    &page_first_id,
                    &page_last_id,
                    &mut page_count,
                    &mut tenant_pages,
                    &mut raw_pages,
                    &mut compressed_pages,
                    tenant,
                    page_sink,
                )?;
                tenant_sink(
                    tenant,
                    TenantLocation {
                        data_start: tenant_data_start,
                        data_end: output_offset,
                        page_count: tenant_pages,
                        record_count: tenant_records,
                        route: None,
                    },
                )?;
                tenant_count = tenant_count
                    .checked_add(1)
                    .ok_or_else(|| limit("tenant count overflow"))?;
            }
            current_tenant = Some(key.tenant.clone());
            current_digest = tenant_digest(&key.tenant);
            tenant_data_start = output_offset;
            tenant_pages = 0;
            tenant_records = 0;
        }

        let record_bytes = encoded_record_bytes(config, key)?;
        if !page_payload.is_empty()
            && page_payload
                .len()
                .checked_add(record_bytes)
                .is_none_or(|bytes| bytes > config.data_page_bytes)
        {
            flush_data_page(
                output,
                &mut output_offset,
                config,
                &mut encoders,
                &mut page_payload,
                &mut page_records,
                current_digest,
                &page_first_id,
                &page_last_id,
                &mut page_count,
                &mut tenant_pages,
                &mut raw_pages,
                &mut compressed_pages,
                current_tenant
                    .as_deref()
                    .ok_or_else(|| corrupt("data page has no current tenant"))?,
                page_sink,
            )?;
        }
        if page_payload.is_empty() {
            page_first_id.clone_from(&key.id);
        }
        page_last_id.clone_from(&key.id);
        encode_record(&mut page_payload, key, record, config)?;
        if page_payload.len() > config.data_page_bytes {
            return Err(limit("single vector record exceeds data page limit"));
        }
        page_records = page_records
            .checked_add(1)
            .ok_or_else(|| limit("page record count overflow"))?;
        tenant_records = tenant_records
            .checked_add(1)
            .ok_or_else(|| limit("tenant record count overflow"))?;
        record_count = record_count
            .checked_add(1)
            .ok_or_else(|| limit("data record count overflow"))?;
        previous = Some(key.clone());
    }

    if let Some(tenant) = current_tenant.as_deref() {
        flush_data_page(
            output,
            &mut output_offset,
            config,
            &mut encoders,
            &mut page_payload,
            &mut page_records,
            current_digest,
            &page_first_id,
            &page_last_id,
            &mut page_count,
            &mut tenant_pages,
            &mut raw_pages,
            &mut compressed_pages,
            tenant,
            page_sink,
        )?;
        tenant_sink(
            tenant,
            TenantLocation {
                data_start: tenant_data_start,
                data_end: output_offset,
                page_count: tenant_pages,
                record_count: tenant_records,
                route: None,
            },
        )?;
        tenant_count = tenant_count
            .checked_add(1)
            .ok_or_else(|| limit("tenant count overflow"))?;
    }
    if record_count != plan.record_count
        || tenant_count != plan.tenant_count
        || page_count != plan.page_count
    {
        return Err(corrupt(
            "planned and emitted data record, tenant, or page counts disagree",
        ));
    }
    if tenant_count > config.max_tenants {
        return Err(limit("data tenant count exceeds configured limit"));
    }
    Ok(DataStreamSummary {
        tenant_count,
        page_count,
        raw_pages,
        compressed_pages,
        file_bytes: output_offset,
    })
}

pub(crate) fn maximum_data_bytes(
    records: &BTreeMap<DocumentKey, VectorRecord>,
    config: &PagedVectorConfig,
) -> Result<u64> {
    let mut cursor = MapRecordCursor::new(records);
    let plan = plan_data_cursor(&mut cursor, config)?;
    (HEADER_BYTES as u64)
        .checked_add(plan.payload_bytes)
        .and_then(|bytes| bytes.checked_add(plan.page_header_bytes))
        .ok_or_else(|| limit("maximum data file bytes overflow"))
}

/// Plans only route-visible page fences. Synthetic one-byte contiguous spans
/// preserve the exact route-node size because physical locators are fixed
/// width, while avoiding vector encoding and codec work during capacity
/// admission.
pub(crate) fn plan_page_fences(
    records: &BTreeMap<DocumentKey, VectorRecord>,
    config: &PagedVectorConfig,
) -> Result<Vec<(String, PageFence)>> {
    let mut output = Vec::new();
    let mut current_tenant = None::<&str>;
    let mut page_bytes = 0_usize;
    let mut page_records = 0_u32;
    let mut first = "";
    let mut last = "";
    let mut offset = HEADER_BYTES as u64;
    let mut previous = None::<&DocumentKey>;
    for key in records.keys() {
        validate_cursor_order(key, previous)?;
        let record_bytes = encoded_record_bytes(config, key)?;
        let tenant_changed = current_tenant != Some(key.tenant.as_str());
        let page_full = !tenant_changed
            && page_bytes != 0
            && page_bytes
                .checked_add(record_bytes)
                .is_none_or(|bytes| bytes > config.data_page_bytes);
        if (tenant_changed || page_full) && page_bytes != 0 {
            push_planned_fence(
                &mut output,
                current_tenant.ok_or_else(|| corrupt("planned page has no tenant"))?,
                first,
                last,
                offset,
                page_records,
            )?;
            offset = offset
                .checked_add(1)
                .ok_or_else(|| limit("planned route offset overflow"))?;
            page_bytes = 0;
            page_records = 0;
        }
        if tenant_changed {
            current_tenant = Some(&key.tenant);
        }
        if page_bytes == 0 {
            first = &key.id;
        }
        last = &key.id;
        page_bytes = page_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| limit("planned page bytes overflow"))?;
        page_records = page_records
            .checked_add(1)
            .ok_or_else(|| limit("planned page records overflow"))?;
        previous = Some(key);
    }
    if page_bytes != 0 {
        push_planned_fence(
            &mut output,
            current_tenant.ok_or_else(|| corrupt("planned page has no tenant"))?,
            first,
            last,
            offset,
            page_records,
        )?;
    }
    if output.len() as u64 > config.max_pages {
        return Err(limit("planned route page count exceeds configured limit"));
    }
    Ok(output)
}

fn push_planned_fence(
    output: &mut Vec<(String, PageFence)>,
    tenant: &str,
    first: &str,
    last: &str,
    offset: u64,
    record_count: u32,
) -> Result<()> {
    output
        .try_reserve(1)
        .map_err(|_| limit("planned page fences exceed address space"))?;
    output.push((
        tenant.to_owned(),
        PageFence {
            tenant_digest: tenant_digest(tenant),
            first_resource: first.to_owned(),
            last_resource: last.to_owned(),
            data_offset: offset,
            data_bytes: 1,
            record_count,
            data_header_crc32: 0,
        },
    ));
    Ok(())
}

impl DataIndex {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        config: &PagedVectorConfig,
    ) -> Result<Self> {
        let header = read_source::<HEADER_BYTES>(source.as_ref(), 0)?;
        let shape = parse_data_header(&header, source.len(), config)?;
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

    pub(crate) fn scan_tenant(
        &self,
        tenant: &TenantId,
        location: TenantLocation,
        context: TenantScanContext<'_>,
        visitor: impl FnMut(&ResourceId, CommitSeq, &[u8]) -> Result<()>,
    ) -> Result<ScanStats> {
        self.scan_tenant_observed(tenant, location, context, |_| Ok(()), visitor)
    }

    pub(crate) fn scan_tenant_observed(
        &self,
        tenant: &TenantId,
        location: TenantLocation,
        context: TenantScanContext<'_>,
        mut page_visitor: impl FnMut(&PageFence) -> Result<()>,
        mut visitor: impl FnMut(&ResourceId, CommitSeq, &[u8]) -> Result<()>,
    ) -> Result<ScanStats> {
        let TenantScanContext {
            base_watermark,
            config,
            codecs,
            metrics,
        } = context;
        validate_location(location, self.shape.file_bytes)?;
        let expected_tenant = tenant_digest(tenant.as_str());
        let vector_bytes = usize::try_from(self.shape.dimension)
            .map_err(|_| limit("vector dimension exceeds address space"))?
            .checked_mul(4)
            .ok_or_else(|| limit("vector byte count overflow"))?;
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs.clone());
        let mut source = SequentialRangeReader::new(
            self.source.as_ref(),
            location.data_start,
            location.data_end,
            config.scan_extent_bytes(),
            metrics,
        )?;
        let mut offset = location.data_start;
        let mut page_count = 0_u64;
        let mut record_count = 0_u64;
        let mut previous_id: Option<String> = None;
        while offset < location.data_end {
            let prefix = source.read(offset, self.shape.minimum_page_header_bytes)?;
            let envelope = inspect_page_envelope(prefix, offset, location.data_end, self.shape)?;
            let span_bytes = envelope
                .header_bytes
                .checked_add(envelope.encoded_bytes)
                .ok_or_else(|| corrupt("vector page span overflow"))?;
            let span = source.read(offset, span_bytes)?;
            let (header, encoded) = span.split_at(envelope.header_bytes);
            let page = parse_page_header(
                header,
                offset,
                location.data_end,
                self.shape,
                expected_tenant,
                metrics,
            )?;
            metrics.record_page_read(page.encoded_bytes, page.flags != RAW_FLAGS);
            metrics.record_checksum(encoded.len());
            if checksum::hash(encoded) != page.encoded_crc32 {
                metrics.record_checksum_failure();
                return Err(corrupt("vector data page encoded checksum is invalid"));
            }
            let decoded = decode_page(encoded, &page, config, &mut decoders, metrics)?;
            metrics.record_page_decoded(decoded.len());
            parse_page_records(
                &decoded,
                &page,
                vector_bytes,
                base_watermark,
                &mut previous_id,
                &mut visitor,
            )?;
            if let (Some(first_resource), Some(last_resource)) =
                (page.first_resource, page.last_resource)
            {
                page_visitor(&PageFence {
                    tenant_digest: page.tenant_digest,
                    first_resource: first_resource.to_owned(),
                    last_resource: last_resource.to_owned(),
                    data_offset: offset,
                    data_bytes: u32::try_from(span_bytes)
                        .map_err(|_| limit("observed data page bytes exceed u32"))?,
                    record_count: page.record_count,
                    data_header_crc32: fenced_header_crc(header)?,
                })?;
            }
            metrics.record_page_verified();
            page_count += 1;
            record_count = record_count
                .checked_add(u64::from(page.record_count))
                .ok_or_else(|| corrupt("tenant record count overflow"))?;
            offset = page.next_offset;
        }
        if offset != location.data_end
            || page_count != u64::from(location.page_count)
            || record_count != location.record_count
        {
            return Err(corrupt(
                "tenant data range counts do not match its directory",
            ));
        }
        metrics.record_tenant_records(record_count);
        Ok(ScanStats {
            page_count,
            record_count,
            physical_bytes: location.data_end - location.data_start,
        })
    }

    /// Reads physically adjacent routed pages with one positioned source call,
    /// while preserving each page as an independent integrity and codec unit.
    pub(crate) fn read_routed_extent(
        &self,
        tenant: &TenantId,
        fences: &[PageFence],
        context: TenantScanContext<'_>,
        mut visitor: impl FnMut(&PageFence, &ResourceId, CommitSeq, &[u8]) -> Result<()>,
    ) -> Result<ScanStats> {
        let first = fences
            .first()
            .ok_or_else(|| corrupt("routed data extent has no pages"))?;
        let expected_tenant = tenant_digest(tenant.as_str());
        let extent_start = first.data_offset;
        let mut extent_end = extent_start;
        for fence in fences {
            let page_end = self.validate_routed_fence(fence, expected_tenant)?;
            if fence.data_offset != extent_end {
                return Err(corrupt("routed data extent pages are not adjacent"));
            }
            extent_end = page_end;
        }
        let extent_bytes = extent_end
            .checked_sub(extent_start)
            .and_then(|bytes| usize::try_from(bytes).ok())
            .ok_or_else(|| limit("routed data extent exceeds address space"))?;
        let extent_limit = context
            .config
            .scan_extent_bytes()
            .checked_add(MAX_PAGE_HEADER_BYTES)
            .ok_or_else(|| limit("routed data extent limit overflows"))?;
        if extent_bytes > extent_limit {
            return Err(limit("routed data extent exceeds configured limit"));
        }
        let mut bytes = vec![0; extent_bytes];
        self.source
            .read_exact_at(extent_start, &mut bytes)
            .map_err(|value| StableError::new("ARTIFACT_RANGE_IO", value.to_string()))?;
        context.metrics.record_data_source_read(extent_bytes);

        let mut stats = ScanStats {
            physical_bytes: extent_bytes as u64,
            ..ScanStats::default()
        };
        let mut decoders = PageCodecDecoderPool::with_runtime(context.codecs.clone());
        for fence in fences {
            let relative = fence
                .data_offset
                .checked_sub(extent_start)
                .and_then(|offset| usize::try_from(offset).ok())
                .ok_or_else(|| corrupt("routed data page relative offset is invalid"))?;
            let end = relative
                .checked_add(fence.data_bytes as usize)
                .ok_or_else(|| corrupt("routed data page slice overflows"))?;
            let page_bytes = bytes
                .get(relative..end)
                .ok_or_else(|| corrupt("routed data page exceeds its extent"))?;
            self.parse_routed_page_bytes(
                fence,
                expected_tenant,
                page_bytes,
                context,
                &mut decoders,
                &mut visitor,
            )?;
            stats.page_count = stats
                .page_count
                .checked_add(1)
                .ok_or_else(|| corrupt("routed data page count overflows"))?;
            stats.record_count = stats
                .record_count
                .checked_add(u64::from(fence.record_count))
                .ok_or_else(|| corrupt("routed data record count overflows"))?;
        }
        Ok(stats)
    }

    fn validate_routed_fence(&self, fence: &PageFence, expected_tenant: [u8; 32]) -> Result<u64> {
        let page_end = fence
            .data_offset
            .checked_add(u64::from(fence.data_bytes))
            .ok_or_else(|| corrupt("routed data page range overflows"))?;
        if fence.tenant_digest != expected_tenant
            || fence.data_bytes == 0
            || fence.record_count == 0
            || fence.data_offset < HEADER_BYTES as u64
            || page_end > self.shape.file_bytes
            || self.shape.minor != FENCED_MINOR
        {
            return Err(corrupt("routed data page locator is invalid"));
        }
        Ok(page_end)
    }

    fn parse_routed_page_bytes(
        &self,
        fence: &PageFence,
        expected_tenant: [u8; 32],
        bytes: &[u8],
        context: TenantScanContext<'_>,
        decoders: &mut PageCodecDecoderPool,
        visitor: &mut impl FnMut(&PageFence, &ResourceId, CommitSeq, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let page_end = fence
            .data_offset
            .checked_add(u64::from(fence.data_bytes))
            .ok_or_else(|| corrupt("routed data page range overflows"))?;
        let bytes_len = bytes.len();
        let prefix = bytes
            .get(..self.shape.minimum_page_header_bytes)
            .ok_or_else(|| corrupt("routed data page prefix is truncated"))?;
        let envelope = inspect_page_envelope(prefix, fence.data_offset, page_end, self.shape)?;
        if envelope.header_bytes.checked_add(envelope.encoded_bytes) != Some(bytes_len) {
            return Err(corrupt("routed data page span disagrees with its locator"));
        }
        let (header, encoded) = bytes.split_at(envelope.header_bytes);
        let page = parse_page_header(
            header,
            fence.data_offset,
            page_end,
            self.shape,
            expected_tenant,
            context.metrics,
        )?;
        if page.next_offset != page_end
            || page.record_count != fence.record_count
            || page.first_resource != Some(fence.first_resource.as_str())
            || page.last_resource != Some(fence.last_resource.as_str())
            || fenced_header_crc(header)? != fence.data_header_crc32
        {
            return Err(corrupt("routed data page does not bind its route fence"));
        }
        context
            .metrics
            .record_page_read(page.encoded_bytes, page.flags != RAW_FLAGS);
        context.metrics.record_checksum(encoded.len());
        if checksum::hash(encoded) != page.encoded_crc32 {
            context.metrics.record_checksum_failure();
            return Err(corrupt("vector data page encoded checksum is invalid"));
        }
        let decoded = decode_page(encoded, &page, context.config, decoders, context.metrics)?;
        context.metrics.record_page_decoded(decoded.len());
        let vector_bytes = usize::try_from(self.shape.dimension)
            .map_err(|_| limit("vector dimension exceeds address space"))?
            .checked_mul(4)
            .ok_or_else(|| limit("vector byte count overflow"))?;
        let mut previous = None;
        let mut routed_visitor =
            |resource: &ResourceId, commit, vector: &[u8]| visitor(fence, resource, commit, vector);
        parse_page_records(
            &decoded,
            &page,
            vector_bytes,
            context.base_watermark,
            &mut previous,
            &mut routed_visitor,
        )?;
        context.metrics.record_page_verified();
        context
            .metrics
            .record_tenant_records(u64::from(page.record_count));
        Ok(())
    }
}

struct SequentialRangeReader<'a> {
    source: &'a dyn ArtifactByteSource,
    range_start: u64,
    range_end: u64,
    extent_bytes: usize,
    buffer_start: u64,
    buffer: Vec<u8>,
    metrics: &'a PagedVectorMetrics,
}

impl<'a> SequentialRangeReader<'a> {
    fn new(
        source: &'a dyn ArtifactByteSource,
        range_start: u64,
        range_end: u64,
        extent_bytes: usize,
        metrics: &'a PagedVectorMetrics,
    ) -> Result<Self> {
        if range_start >= range_end || extent_bytes == 0 {
            return Err(corrupt("vector scan range or extent is invalid"));
        }
        Ok(Self {
            source,
            range_start,
            range_end,
            extent_bytes,
            buffer_start: range_start,
            buffer: Vec::new(),
            metrics,
        })
    }

    fn read(&mut self, offset: u64, bytes: usize) -> Result<&[u8]> {
        let end = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("vector scan range overflow"))?;
        if offset < self.range_start || end > self.range_end {
            return Err(corrupt("vector scan read exceeds tenant range"));
        }
        let buffered_end = self
            .buffer_start
            .checked_add(self.buffer.len() as u64)
            .ok_or_else(|| corrupt("vector scan buffer range overflow"))?;
        if self.buffer.is_empty() || offset < self.buffer_start || end > buffered_end {
            let remaining = usize::try_from(self.range_end - offset)
                .map_err(|_| limit("vector scan range exceeds address space"))?;
            let read_bytes = self.extent_bytes.max(bytes).min(remaining);
            let retained = if !self.buffer.is_empty()
                && offset >= self.buffer_start
                && offset < buffered_end
            {
                let start = usize::try_from(offset - self.buffer_start)
                    .map_err(|_| corrupt("vector scan retained offset exceeds address space"))?;
                let retained = self.buffer.len() - start;
                self.buffer.copy_within(start.., 0);
                retained
            } else {
                0
            };
            self.buffer.resize(read_bytes, 0);
            let read_offset = offset
                .checked_add(retained as u64)
                .ok_or_else(|| corrupt("vector scan refill offset overflow"))?;
            if retained < read_bytes {
                self.source
                    .read_exact_at(read_offset, &mut self.buffer[retained..])
                    .map_err(|value| StableError::new("ARTIFACT_RANGE_IO", value.to_string()))?;
                self.metrics
                    .record_data_source_read(self.buffer.len() - retained);
            }
            self.buffer_start = offset;
        }
        let start = usize::try_from(offset - self.buffer_start)
            .map_err(|_| corrupt("vector scan buffer offset exceeds address space"))?;
        let end = start
            .checked_add(bytes)
            .ok_or_else(|| corrupt("vector scan buffer slice overflow"))?;
        self.buffer
            .get(start..end)
            .ok_or_else(|| corrupt("vector scan buffer is truncated"))
    }
}

fn encoded_record_bytes(config: &PagedVectorConfig, key: &DocumentKey) -> Result<usize> {
    if key.id.is_empty() || key.id.len() > MAX_STRING_BYTES {
        return Err(limit("resource ID exceeds vector format limit"));
    }
    usize::try_from(config.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(4))
        .and_then(|bytes| bytes.checked_add(2 + key.id.len() + 8))
        .ok_or_else(|| limit("encoded vector record byte count overflow"))
}

fn encode_record(
    output: &mut Vec<u8>,
    key: &DocumentKey,
    record: &VectorRecord,
    config: &PagedVectorConfig,
) -> Result<()> {
    validate_vector(config, &record.vector)?;
    put_u16(
        output,
        u16::try_from(key.id.len()).map_err(|_| limit("resource ID exceeds u16"))?,
    );
    output.extend_from_slice(key.id.as_bytes());
    put_u64(output, record.source_commit.0);
    for value in &record.vector {
        put_u32(output, value.to_bits());
    }
    Ok(())
}

struct DataPageWriter<'a> {
    output: &'a mut dyn Write,
    output_offset: &'a mut u64,
    config: &'a PagedVectorConfig,
    encoders: &'a mut PageCodecEncoderPool,
}

#[derive(Debug)]
struct WrittenDataPage {
    compressed: bool,
    fence: PageFence,
}

impl DataPageWriter<'_> {
    fn write(
        &mut self,
        decoded: &[u8],
        record_count: u32,
        tenant: [u8; 32],
        first_resource: &str,
        last_resource: &str,
    ) -> Result<WrittenDataPage> {
        let (encoded, codec, compressed) =
            encode_page_payload(decoded, self.config, self.encoders)?;
        let header_bytes = fenced_page_header_bytes(first_resource, last_resource)?;
        let data_offset = *self.output_offset;
        let next_offset = self
            .output_offset
            .checked_add(header_bytes as u64)
            .and_then(|bytes| bytes.checked_add(encoded.len() as u64))
            .ok_or_else(|| limit("vector page offset overflow"))?;
        let mut header = Vec::with_capacity(header_bytes);
        header.extend_from_slice(PAGE_MAGIC);
        put_u16(&mut header, MAJOR);
        put_u16(&mut header, CURRENT_MINOR);
        put_u32(
            &mut header,
            u32::try_from(header_bytes).map_err(|_| limit("page header exceeds u32"))?,
        );
        put_u16(&mut header, codec.id);
        put_u16(&mut header, codec.version);
        put_u32(
            &mut header,
            if compressed {
                COMPRESSED_FLAGS
            } else {
                RAW_FLAGS
            },
        );
        put_u32(
            &mut header,
            u32::try_from(decoded.len()).map_err(|_| limit("decoded page exceeds u32"))?,
        );
        put_u32(
            &mut header,
            u32::try_from(encoded.len()).map_err(|_| limit("encoded page exceeds u32"))?,
        );
        put_u32(&mut header, record_count);
        put_u32(&mut header, 0);
        header.extend_from_slice(&tenant);
        header.extend_from_slice(&resource_digest(first_resource));
        header.extend_from_slice(&resource_digest(last_resource));
        put_u64(&mut header, next_offset);
        let encoded_crc = checksum::hash(&encoded);
        let decoded_crc = if compressed {
            checksum::hash(decoded)
        } else {
            encoded_crc
        };
        put_u32(&mut header, encoded_crc);
        put_u32(&mut header, decoded_crc);
        put_u16(
            &mut header,
            u16::try_from(first_resource.len())
                .map_err(|_| limit("first resource ID exceeds u16"))?,
        );
        put_u16(
            &mut header,
            u16::try_from(last_resource.len())
                .map_err(|_| limit("last resource ID exceeds u16"))?,
        );
        put_u32(&mut header, 0);
        header.extend_from_slice(first_resource.as_bytes());
        header.extend_from_slice(last_resource.as_bytes());
        if header.len() != header_bytes {
            return Err(corrupt("vector page header encoder length is invalid"));
        }
        let header_crc = fenced_header_crc(&header)?;
        overwrite_u32(&mut header, FENCED_HEADER_CRC_OFFSET, header_crc)?;
        write_all(self.output, &header)?;
        write_all(self.output, &encoded)?;
        *self.output_offset = next_offset;
        let data_bytes = u32::try_from(next_offset - data_offset)
            .map_err(|_| limit("vector data page span exceeds u32"))?;
        Ok(WrittenDataPage {
            compressed,
            fence: PageFence {
                tenant_digest: tenant,
                first_resource: first_resource.to_owned(),
                last_resource: last_resource.to_owned(),
                data_offset,
                data_bytes,
                record_count,
                data_header_crc32: header_crc,
            },
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn flush_data_page(
    output: &mut dyn Write,
    output_offset: &mut u64,
    config: &PagedVectorConfig,
    encoders: &mut PageCodecEncoderPool,
    page_payload: &mut Vec<u8>,
    page_records: &mut u32,
    tenant_digest: [u8; 32],
    first_resource: &str,
    last_resource: &str,
    page_count: &mut u64,
    tenant_pages: &mut u32,
    raw_pages: &mut u64,
    compressed_pages: &mut u64,
    tenant: &str,
    page_sink: &mut dyn FnMut(&str, PageFence) -> Result<()>,
) -> Result<()> {
    if page_payload.is_empty() {
        return Ok(());
    }
    let written = DataPageWriter {
        output,
        output_offset,
        config,
        encoders,
    }
    .write(
        page_payload,
        *page_records,
        tenant_digest,
        first_resource,
        last_resource,
    )?;
    page_sink(tenant, written.fence)?;
    *page_count = page_count
        .checked_add(1)
        .ok_or_else(|| limit("data page count overflow"))?;
    *tenant_pages = tenant_pages
        .checked_add(1)
        .ok_or_else(|| limit("tenant page count overflow"))?;
    if written.compressed {
        *compressed_pages = compressed_pages
            .checked_add(1)
            .ok_or_else(|| limit("compressed page count overflow"))?;
    } else {
        *raw_pages = raw_pages
            .checked_add(1)
            .ok_or_else(|| limit("raw page count overflow"))?;
    }
    page_payload.clear();
    *page_records = 0;
    Ok(())
}

pub(crate) fn plan_data_cursor(
    cursor: &mut dyn OrderedRecordCursor,
    config: &PagedVectorConfig,
) -> Result<DataPlan> {
    let mut accumulator = DataPlanAccumulator::new(config);
    while cursor.advance()? {
        let (key, _) = cursor.current()?;
        accumulator.push(key)?;
    }
    accumulator.finish()
}

impl DataPlanAccumulator {
    pub(crate) fn new(config: &PagedVectorConfig) -> Self {
        Self {
            config: config.clone(),
            plan: DataPlan::default(),
            current_tenant: None,
            page_payload_bytes: 0,
            first_resource: None,
            last_resource: None,
            previous: None,
        }
    }

    pub(crate) fn push(&mut self, key: &DocumentKey) -> Result<()> {
        validate_cursor_order(key, self.previous.as_ref())?;
        let record_bytes = encoded_record_bytes(&self.config, key)?;
        self.plan.payload_bytes = self
            .plan
            .payload_bytes
            .checked_add(record_bytes as u64)
            .ok_or_else(|| limit("maximum data payload bytes overflow"))?;
        self.plan.record_count = self
            .plan
            .record_count
            .checked_add(1)
            .ok_or_else(|| limit("planned record count overflow"))?;
        if self.current_tenant.as_deref() != Some(key.tenant.as_str()) {
            self.finish_page()?;
            self.plan.tenant_count = self
                .plan
                .tenant_count
                .checked_add(1)
                .ok_or_else(|| limit("planned tenant count overflow"))?;
            self.current_tenant = Some(key.tenant.clone());
        }
        if self.page_payload_bytes != 0
            && self
                .page_payload_bytes
                .checked_add(record_bytes)
                .is_none_or(|bytes| bytes > self.config.data_page_bytes)
        {
            self.finish_page()?;
        }
        self.first_resource.get_or_insert_with(|| key.id.clone());
        self.last_resource = Some(key.id.clone());
        self.page_payload_bytes = self
            .page_payload_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| limit("planned page payload overflow"))?;
        self.previous = Some(key.clone());
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<DataPlan> {
        self.finish_page()?;
        if self.plan.record_count > self.config.max_documents {
            return Err(limit("planned record count exceeds configured limit"));
        }
        if self.plan.tenant_count > self.config.max_tenants {
            return Err(limit("planned tenant count exceeds configured limit"));
        }
        if self.plan.page_count > self.config.max_pages {
            return Err(limit("planned page count exceeds configured limit"));
        }
        Ok(self.plan)
    }

    fn finish_page(&mut self) -> Result<()> {
        if self.page_payload_bytes == 0 {
            return Ok(());
        }
        let first_resource = self
            .first_resource
            .as_deref()
            .ok_or_else(|| corrupt("non-empty planned page has no first resource ID"))?;
        let last_resource = self
            .last_resource
            .as_deref()
            .ok_or_else(|| corrupt("non-empty planned page has no last resource ID"))?;
        self.plan.page_count = self
            .plan
            .page_count
            .checked_add(1)
            .ok_or_else(|| limit("planned page count overflow"))?;
        self.plan.page_header_bytes = self
            .plan
            .page_header_bytes
            .checked_add(fenced_page_header_bytes(first_resource, last_resource)? as u64)
            .ok_or_else(|| limit("planned page header bytes overflow"))?;
        self.page_payload_bytes = 0;
        self.first_resource = None;
        self.last_resource = None;
        Ok(())
    }
}

fn validate_cursor_order(key: &DocumentKey, previous: Option<&DocumentKey>) -> Result<()> {
    if key.tenant_digest != tenant_digest(&key.tenant) {
        return Err(corrupt("ordered record tenant digest is invalid"));
    }
    if previous.is_some_and(|previous| previous >= key) {
        return Err(corrupt("ordered record cursor is not strictly ordered"));
    }
    Ok(())
}

fn fenced_page_header_bytes(first_resource: &str, last_resource: &str) -> Result<usize> {
    if first_resource.is_empty()
        || last_resource.is_empty()
        || first_resource.len() > MAX_STRING_BYTES
        || last_resource.len() > MAX_STRING_BYTES
    {
        return Err(limit("resource ID exceeds vector page fence limit"));
    }
    FENCED_PAGE_PREFIX_BYTES
        .checked_add(first_resource.len())
        .and_then(|bytes| bytes.checked_add(last_resource.len()))
        .filter(|bytes| *bytes <= MAX_PAGE_HEADER_BYTES)
        .ok_or_else(|| limit("vector page header bytes overflow"))
}

fn fenced_header_crc(header: &[u8]) -> Result<u32> {
    if header.len() < FENCED_PAGE_PREFIX_BYTES {
        return Err(corrupt("vector fenced page header is truncated"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&header[..FENCED_HEADER_CRC_OFFSET]);
    hasher.update(&[0; 4]);
    hasher.update(&header[FENCED_HEADER_CRC_OFFSET + 4..]);
    Ok(hasher.finalize())
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|value| StableError::new("ARTIFACT_STREAM_IO", value.to_string()))
}

fn encode_page_payload(
    decoded: &[u8],
    config: &PagedVectorConfig,
    encoders: &mut PageCodecEncoderPool,
) -> Result<(Vec<u8>, PageCodecKey, bool)> {
    let Some(key) = config.compression.codec() else {
        return Ok((decoded.to_vec(), PageCodecKey::raw(), false));
    };
    let probe = encoders
        .runtime()
        .compression_probe(CompressionProbeKey::sampled_correlation())
        .ok_or_else(|| {
            StableError::new(
                "COMPRESSION_PROBE_UNAVAILABLE",
                "built-in compression probe is missing",
            )
        })?;
    if !probe.should_attempt(decoded) {
        return Ok((decoded.to_vec(), PageCodecKey::raw(), false));
    }
    let maximum = encoders
        .runtime()
        .registry()
        .require(key)?
        .maximum_encoded_bytes(decoded.len())?;
    let encoded = encoders.encode(key, decoded, config.data_page_bytes, maximum)?;
    let minimum_saving = decoded.len().div_ceil(8);
    if encoded
        .len()
        .checked_add(minimum_saving)
        .is_some_and(|bytes| bytes <= decoded.len())
    {
        Ok((encoded, key, true))
    } else {
        Ok((decoded.to_vec(), PageCodecKey::raw(), false))
    }
}

fn encode_data_header(
    header: &mut [u8],
    config: &PagedVectorConfig,
    record_count: u64,
    page_count: u64,
    file_bytes: u64,
) -> Result<()> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES);
    bytes.extend_from_slice(MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, CURRENT_MINOR);
    put_u32(&mut bytes, HEADER_BYTES as u32);
    put_u32(&mut bytes, config.dimension);
    put_u16(&mut bytes, encode_metric(config.metric));
    put_u16(&mut bytes, 0);
    put_u64(&mut bytes, record_count);
    put_u64(&mut bytes, page_count);
    put_u64(&mut bytes, HEADER_BYTES as u64);
    put_u64(&mut bytes, file_bytes);
    put_u32(
        &mut bytes,
        u32::try_from(config.data_page_bytes).map_err(|_| limit("page bytes exceed u32"))?,
    );
    put_u32(
        &mut bytes,
        u32::try_from(config.data_page_bytes).map_err(|_| limit("page bytes exceed u32"))?,
    );
    put_u32(
        &mut bytes,
        u32::try_from(MAX_PAGE_HEADER_BYTES)
            .map_err(|_| limit("maximum page header bytes exceed u32"))?,
    );
    put_u32(&mut bytes, 0);
    bytes.resize(HEADER_BYTES, 0);
    let crc = checksum::hash(&bytes[..68]);
    overwrite_u32(&mut bytes, 68, crc)?;
    header.copy_from_slice(&bytes);
    Ok(())
}

fn parse_data_header(
    header: &[u8; HEADER_BYTES],
    source_len: u64,
    config: &PagedVectorConfig,
) -> Result<DataShape> {
    if header[..8] != MAGIC[..] {
        return Err(incompatible("paged vector data magic is unsupported"));
    }
    let mut reader = SliceReader::new(&header[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let dimension = reader.u32()?;
    let metric = decode_metric(reader.u16()?)?;
    let reserved = reader.u16()?;
    let record_count = reader.u64()?;
    let page_count = reader.u64()?;
    let first_page = reader.u64()?;
    let file_bytes = reader.u64()?;
    let maximum_page_bytes = reader.u32()? as usize;
    let maximum_encoded_bytes = reader.u32()? as usize;
    let value_at_64 = reader.u32()?;
    let value_at_68 = reader.u32()?;
    if major != MAJOR || minor > CURRENT_MINOR {
        return Err(incompatible("paged vector data version is unsupported"));
    }
    let (minimum_page_header_bytes, maximum_page_header_bytes, checksum_valid, reserved_valid) =
        match minor {
            LEGACY_MINOR => (
                LEGACY_PAGE_HEADER_BYTES,
                LEGACY_PAGE_HEADER_BYTES,
                checksum::hash(&header[..64]) == value_at_64,
                value_at_68 == 0 && header[72..].iter().all(|byte| *byte == 0),
            ),
            FENCED_MINOR => (
                FENCED_PAGE_PREFIX_BYTES,
                value_at_64 as usize,
                checksum::hash(&header[..68]) == value_at_68,
                header[72..].iter().all(|byte| *byte == 0),
            ),
            _ => unreachable!("version was checked above"),
        };
    if header_bytes as usize != HEADER_BYTES
        || dimension != config.dimension
        || metric != config.metric
        || reserved != 0
        || record_count > config.max_documents
        || page_count > config.max_pages
        || (record_count == 0) != (page_count == 0)
        || first_page != HEADER_BYTES as u64
        || (file_bytes != 0 && file_bytes != source_len)
        || maximum_page_bytes != config.data_page_bytes
        || maximum_encoded_bytes != config.data_page_bytes
        || maximum_page_header_bytes < minimum_page_header_bytes
        || maximum_page_header_bytes > MAX_PAGE_HEADER_BYTES
        || !checksum_valid
        || !reserved_valid
    {
        return Err(corrupt("paged vector data header is invalid"));
    }
    Ok(DataShape {
        minor,
        dimension,
        record_count,
        page_count,
        file_bytes: source_len,
        maximum_page_bytes,
        minimum_page_header_bytes,
        maximum_page_header_bytes,
    })
}

fn inspect_page_envelope(
    bytes: &[u8],
    offset: u64,
    tenant_end: u64,
    shape: DataShape,
) -> Result<PageEnvelopeShape> {
    if bytes.len() != shape.minimum_page_header_bytes || bytes[..8] != PAGE_MAGIC[..] {
        return Err(corrupt("vector data page prefix is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()? as usize;
    let _codec_id = reader.u16()?;
    let _codec_version = reader.u16()?;
    let _flags = reader.u32()?;
    let _decoded_bytes = reader.u32()?;
    let encoded_bytes = reader.u32()? as usize;
    let span_bytes = header_bytes
        .checked_add(encoded_bytes)
        .ok_or_else(|| corrupt("vector page span overflow"))?;
    let expected_next = offset
        .checked_add(span_bytes as u64)
        .ok_or_else(|| corrupt("vector page range overflow"))?;
    if major != MAJOR
        || minor != shape.minor
        || header_bytes < shape.minimum_page_header_bytes
        || header_bytes > shape.maximum_page_header_bytes
        || encoded_bytes == 0
        || encoded_bytes > shape.maximum_page_bytes
        || expected_next > tenant_end
    {
        return Err(corrupt("vector data page envelope is invalid"));
    }
    Ok(PageEnvelopeShape {
        header_bytes,
        encoded_bytes,
    })
}

fn parse_page_header<'a>(
    bytes: &'a [u8],
    offset: u64,
    tenant_end: u64,
    shape: DataShape,
    expected_tenant: [u8; 32],
    metrics: &PagedVectorMetrics,
) -> Result<PageHeader<'a>> {
    if bytes[..8] != PAGE_MAGIC[..] {
        return Err(corrupt("vector data page magic is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let codec = PageCodecKey::new(reader.u16()?, reader.u16()?);
    let flags = reader.u32()?;
    let decoded_bytes = reader.u32()? as usize;
    let encoded_bytes = reader.u32()? as usize;
    let record_count = reader.u32()?;
    let reserved = reader.u32()?;
    let tenant: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("page tenant digest is invalid"))?;
    let first_resource_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("page first resource digest is invalid"))?;
    let (
        last_resource_digest,
        next_offset,
        encoded_crc32,
        decoded_crc32,
        first_resource,
        last_resource,
        header_checksum_valid,
        version_fields_valid,
    ) = match minor {
        LEGACY_MINOR => {
            let next_offset = reader.u64()?;
            let encoded_crc32 = reader.u32()?;
            let decoded_crc32 = reader.u32()?;
            let header_crc32 = reader.u32()?;
            let trailer = reader.u32()?;
            reader.finish()?;
            metrics.record_checksum(120);
            (
                None,
                next_offset,
                encoded_crc32,
                decoded_crc32,
                None,
                None,
                checksum::hash(&bytes[..120]) == header_crc32,
                header_bytes as usize == LEGACY_PAGE_HEADER_BYTES && trailer == 0,
            )
        }
        FENCED_MINOR => {
            let last_digest = reader
                .take(32)?
                .try_into()
                .map_err(|_| corrupt("page last resource digest is invalid"))?;
            let next_offset = reader.u64()?;
            let encoded_crc32 = reader.u32()?;
            let decoded_crc32 = reader.u32()?;
            let first_bytes = usize::from(reader.u16()?);
            let last_bytes = usize::from(reader.u16()?);
            let header_crc32 = reader.u32()?;
            let first = std::str::from_utf8(reader.take(first_bytes)?)
                .map_err(|_| corrupt("page first resource ID is not UTF-8"))?;
            let last = std::str::from_utf8(reader.take(last_bytes)?)
                .map_err(|_| corrupt("page last resource ID is not UTF-8"))?;
            reader.finish()?;
            let identity_valid = first_bytes != 0
                && first_bytes <= MAX_STRING_BYTES
                && last_bytes != 0
                && last_bytes <= MAX_STRING_BYTES
                && ResourceId::parse(first).is_ok()
                && ResourceId::parse(last).is_ok()
                && resource_digest(first) == first_resource_digest
                && resource_digest(last) == last_digest
                && first <= last
                && (record_count != 1 || first == last);
            metrics.record_checksum(bytes.len());
            (
                Some(last_digest),
                next_offset,
                encoded_crc32,
                decoded_crc32,
                Some(first),
                Some(last),
                fenced_header_crc(bytes)? == header_crc32,
                header_bytes as usize == bytes.len()
                    && bytes.len() == FENCED_PAGE_PREFIX_BYTES + first_bytes + last_bytes
                    && identity_valid,
            )
        }
        _ => return Err(incompatible("vector data page version is unsupported")),
    };
    let expected_next = offset
        .checked_add(bytes.len() as u64)
        .and_then(|value| value.checked_add(encoded_bytes as u64))
        .ok_or_else(|| corrupt("vector page range overflow"))?;
    if !header_checksum_valid {
        metrics.record_checksum_failure();
        return Err(corrupt("vector data page header checksum is invalid"));
    }
    let raw = codec == PageCodecKey::raw();
    if major != MAJOR
        || minor != shape.minor
        || bytes.len() < shape.minimum_page_header_bytes
        || bytes.len() > shape.maximum_page_header_bytes
        || !version_fields_valid
        || !matches!(flags, RAW_FLAGS | COMPRESSED_FLAGS)
        || raw != (flags == RAW_FLAGS)
        || decoded_bytes == 0
        || decoded_bytes > shape.maximum_page_bytes
        || encoded_bytes == 0
        || encoded_bytes > shape.maximum_page_bytes
        || (raw && decoded_bytes != encoded_bytes)
        || (!raw && decoded_bytes > encoded_bytes.saturating_mul(4_096))
        || record_count == 0
        || reserved != 0
        || tenant != expected_tenant
        || next_offset != expected_next
        || next_offset > tenant_end
    {
        return Err(corrupt("vector data page header is invalid"));
    }
    Ok(PageHeader {
        codec,
        flags,
        decoded_bytes,
        encoded_bytes,
        record_count,
        tenant_digest: tenant,
        first_resource_digest,
        last_resource_digest,
        first_resource,
        last_resource,
        next_offset,
        encoded_crc32,
        decoded_crc32,
    })
}

fn decode_page(
    encoded: &[u8],
    page: &PageHeader<'_>,
    config: &PagedVectorConfig,
    decoders: &mut PageCodecDecoderPool,
    metrics: &PagedVectorMetrics,
) -> Result<Vec<u8>> {
    if page.flags == RAW_FLAGS {
        if page.encoded_crc32 != page.decoded_crc32 {
            return Err(corrupt("raw vector page checksums disagree"));
        }
        return Ok(encoded.to_vec());
    }
    let decoded = decoders
        .decode(
            page.codec,
            encoded,
            page.decoded_bytes,
            config.data_page_bytes,
            config.max_page_expansion_ratio,
        )
        .map_err(codec_error)?;
    metrics.record_checksum(decoded.len());
    if checksum::hash(&decoded) != page.decoded_crc32 {
        metrics.record_checksum_failure();
        return Err(corrupt("vector data page decoded checksum is invalid"));
    }
    Ok(decoded)
}

fn parse_page_records(
    bytes: &[u8],
    page: &PageHeader<'_>,
    vector_bytes: usize,
    base_watermark: CommitSeq,
    previous_id: &mut Option<String>,
    visitor: &mut impl FnMut(&ResourceId, CommitSeq, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut reader = SliceReader::new(bytes);
    let mut first = None::<&str>;
    let mut last = None::<&str>;
    for _ in 0..page.record_count {
        let id_bytes = usize::from(reader.u16()?);
        if id_bytes == 0 || id_bytes > MAX_STRING_BYTES {
            return Err(corrupt("vector record resource ID length is invalid"));
        }
        let id = std::str::from_utf8(reader.take(id_bytes)?)
            .map_err(|_| corrupt("vector record resource ID is not UTF-8"))?;
        let resource =
            ResourceId::parse(id).map_err(|_| corrupt("vector record resource ID is invalid"))?;
        if previous_id
            .as_ref()
            .is_some_and(|previous| previous.as_str() >= id)
        {
            return Err(corrupt("vector records are not strictly ordered"));
        }
        let source_commit = CommitSeq(reader.u64()?);
        if source_commit > base_watermark {
            return Err(corrupt("vector record commit exceeds the base watermark"));
        }
        let vector = reader.take(vector_bytes)?;
        validate_vector_bytes(vector)?;
        first.get_or_insert(id);
        last = Some(id);
        visitor(&resource, source_commit, vector)?;
        *previous_id = Some(id.to_owned());
    }
    reader.finish()?;
    let legacy_identity_valid = first.map(resource_digest) == Some(page.first_resource_digest);
    let fenced_identity_valid = match (page.first_resource, page.last_resource) {
        (Some(expected_first), Some(expected_last)) => {
            first == Some(expected_first)
                && last == Some(expected_last)
                && last.map(resource_digest) == page.last_resource_digest
        }
        (None, None) => true,
        _ => false,
    };
    if !legacy_identity_valid || !fenced_identity_valid || page.tenant_digest == [0; 32] {
        return Err(corrupt("vector page identity binding is invalid"));
    }
    Ok(())
}

fn validate_vector_bytes(bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() || bytes.len() % 4 != 0 {
        return Err(corrupt("vector record byte shape is invalid"));
    }
    for chunk in bytes.chunks_exact(4) {
        let value = f32::from_bits(u32::from_le_bytes(
            chunk
                .try_into()
                .map_err(|_| corrupt("vector element bytes are invalid"))?,
        ));
        if !value.is_finite() {
            return Err(corrupt("vector record contains a non-finite value"));
        }
    }
    Ok(())
}

pub(crate) fn validate_vector(config: &PagedVectorConfig, vector: &[f32]) -> Result<()> {
    if vector.len() != usize::try_from(config.dimension).unwrap_or(usize::MAX)
        || vector.iter().any(|value| !value.is_finite())
    {
        return Err(StableError::new(
            "INVALID_VECTOR",
            "vector dimension or element is invalid",
        ));
    }
    if config.metric == VectorMetric::Cosine {
        let norm = vector
            .iter()
            .fold(0.0_f32, |sum, value| sum + value * value);
        if !norm.is_finite() || norm.sqrt() <= f32::EPSILON {
            return Err(StableError::new(
                "INVALID_VECTOR",
                "cosine vector must have a finite non-zero norm",
            ));
        }
    }
    Ok(())
}

fn validate_location(location: TenantLocation, file_bytes: u64) -> Result<()> {
    if location.data_start < HEADER_BYTES as u64
        || location.data_start >= location.data_end
        || location.data_end > file_bytes
        || location.page_count == 0
        || location.record_count == 0
    {
        return Err(corrupt("tenant data range is invalid"));
    }
    Ok(())
}

fn encode_metric(metric: VectorMetric) -> u16 {
    match metric {
        VectorMetric::Cosine => 1,
        VectorMetric::L2 => 2,
    }
}

fn decode_metric(value: u16) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::Cosine),
        2 => Ok(VectorMetric::L2),
        _ => Err(incompatible("paged vector metric is unsupported")),
    }
}

fn codec_error(error: StableError) -> StableError {
    match error.code.as_str() {
        "PAGE_CODEC_UNAVAILABLE" => incompatible(error.message),
        "PAGE_CODEC_LIMIT" => limit(error.message),
        "PAGE_CODEC_MEMORY_LIMIT" => StableError {
            code: "INDEX_QUERY_MEMORY".into(),
            message: error.message,
            retryable: error.retryable,
        },
        "PAGE_CODEC_MEMORY_CONTRACT" => {
            StableError::new("PAGED_VECTOR_CODEC_CONTRACT", error.message)
        }
        _ => corrupt(error.message),
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::config::PagedVectorCompression;

    #[derive(Debug)]
    struct CountingSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
        read_bytes: AtomicU64,
    }

    impl ArtifactByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.read_bytes
                .fetch_add(output.len() as u64, Ordering::Relaxed);
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    fn test_config() -> PagedVectorConfig {
        PagedVectorConfig {
            dimension: 2,
            metric: VectorMetric::L2,
            data_page_bytes: 16 * 1024,
            directory_leaf_bytes: 16 * 1024,
            compression: PagedVectorCompression::Raw,
            max_page_expansion_ratio: 128,
            max_documents: 100,
            max_tenants: 10,
            max_pages: 100,
            max_overlay_documents: 10,
            max_query_k: 10,
            max_rerank_candidates: 100,
        }
    }

    fn records(ids: &[&str]) -> BTreeMap<DocumentKey, VectorRecord> {
        ids.iter()
            .enumerate()
            .map(|(ordinal, id)| {
                (
                    DocumentKey::new("tenant-a", *id),
                    VectorRecord {
                        vector: vec![ordinal as f32 + 1.0, ordinal as f32 + 2.0],
                        source_commit: CommitSeq(ordinal as u64 + 1),
                    },
                )
            })
            .collect()
    }

    #[derive(Debug)]
    struct OwnedCursor {
        records: Vec<(DocumentKey, VectorRecord)>,
        next: usize,
        current: Option<usize>,
    }

    impl OwnedCursor {
        fn new(records: &BTreeMap<DocumentKey, VectorRecord>) -> Self {
            Self {
                records: records
                    .iter()
                    .map(|(key, record)| (key.clone(), record.clone()))
                    .collect(),
                next: 0,
                current: None,
            }
        }
    }

    impl OrderedRecordCursor for OwnedCursor {
        fn advance(&mut self) -> Result<bool> {
            if self.next == self.records.len() {
                self.current = None;
                return Ok(false);
            }
            self.current = Some(self.next);
            self.next += 1;
            Ok(true)
        }

        fn current(&self) -> Result<(&DocumentKey, &VectorRecord)> {
            let (key, record) = self
                .current
                .and_then(|index| self.records.get(index))
                .ok_or_else(|| corrupt("test cursor has no current record"))?;
            Ok((key, record))
        }
    }

    #[test]
    fn ordered_cursor_and_map_wrapper_emit_identical_artifacts_for_every_codec() {
        let mut input = BTreeMap::new();
        for tenant in ["tenant-a", "tenant-b", "tenant-c"] {
            for ordinal in 0..37_u64 {
                input.insert(
                    DocumentKey::new(tenant, format!("resource-{ordinal:04}")),
                    VectorRecord {
                        vector: vec![ordinal as f32 + 1.0, ordinal as f32 + 2.0],
                        source_commit: CommitSeq(ordinal + 1),
                    },
                );
            }
        }

        for compression in [
            PagedVectorCompression::Raw,
            PagedVectorCompression::AdaptiveLz4Fast,
            PagedVectorCompression::AdaptiveZstdLevel1,
        ] {
            let mut config = test_config();
            config.compression = compression;
            config.max_documents = 1_000;
            let codecs = PageCodecRuntime::isolated_with_builtins();
            let mut expected = Vec::new();
            let expected_summary = write_data(&input, &config, &codecs, &mut expected).unwrap();

            let mut planning = OwnedCursor::new(&input);
            let plan = plan_data_cursor(&mut planning, &config).unwrap();
            let mut emitting = OwnedCursor::new(&input);
            let mut actual = Vec::new();
            let mut locations = Vec::new();
            let actual_summary = write_data_cursor(
                &mut emitting,
                plan,
                &config,
                &codecs,
                &mut actual,
                &mut |tenant, location| {
                    locations.push((tenant.to_owned(), location));
                    Ok(())
                },
            )
            .unwrap();

            assert_eq!(actual, expected, "codec {compression:?}");
            assert_eq!(locations, expected_summary.locations);
            assert_eq!(actual_summary.page_count, expected_summary.page_count);
            assert_eq!(actual_summary.raw_pages, expected_summary.raw_pages);
            assert_eq!(
                actual_summary.compressed_pages,
                expected_summary.compressed_pages
            );
            assert_eq!(actual_summary.file_bytes, expected_summary.file_bytes);
            assert_eq!(actual_summary.tenant_count, locations.len() as u64);
        }
    }

    #[test]
    fn page_fence_observer_matches_canonical_data_page_headers() {
        let mut config = test_config();
        config.data_page_bytes = crate::config::MIN_PAGE_BYTES;
        config.compression = PagedVectorCompression::Raw;
        config.max_documents = 3_000;
        let mut input = BTreeMap::new();
        for tenant in ["tenant-a", "tenant-b"] {
            for ordinal in 0..1_000_u64 {
                input.insert(
                    DocumentKey::new(tenant, format!("resource-{ordinal:04}")),
                    VectorRecord {
                        vector: vec![ordinal as f32 + 1.0, ordinal as f32 + 2.0],
                        source_commit: CommitSeq(ordinal + 1),
                    },
                );
            }
        }
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let mut planning = OwnedCursor::new(&input);
        let plan = plan_data_cursor(&mut planning, &config).unwrap();
        assert!(plan.page_count > 2);
        let mut cursor = OwnedCursor::new(&input);
        let mut bytes = Vec::new();
        let mut locations = Vec::new();
        let mut fences = Vec::new();
        let summary = write_data_cursor_observed(
            &mut cursor,
            plan,
            &config,
            &codecs,
            &mut bytes,
            &mut |tenant, location| {
                locations.push((tenant.to_owned(), location));
                Ok(())
            },
            &mut |tenant, fence| {
                fences.push((tenant.to_owned(), fence));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(fences.len() as u64, summary.page_count);
        for (tenant, fence) in &fences {
            assert_eq!(fence.tenant_digest, tenant_digest(tenant));
            let start = fence.data_offset as usize;
            let end = start + fence.data_bytes as usize;
            assert!(end <= bytes.len());
            let header_bytes =
                u32::from_le_bytes(bytes[start + 12..start + 16].try_into().unwrap()) as usize;
            let header = &bytes[start..start + header_bytes];
            assert_eq!(
                fence.data_header_crc32,
                u32::from_le_bytes(
                    header[FENCED_HEADER_CRC_OFFSET..FENCED_HEADER_CRC_OFFSET + 4]
                        .try_into()
                        .unwrap()
                )
            );
            assert_eq!(fenced_header_crc(header).unwrap(), fence.data_header_crc32);
            assert_eq!(
                u64::from_le_bytes(header[136..144].try_into().unwrap()),
                end as u64
            );
        }
        for (tenant, location) in locations {
            let tenant_fences: Vec<_> = fences
                .iter()
                .filter(|(owner, _)| owner == &tenant)
                .map(|(_, fence)| fence)
                .collect();
            assert_eq!(tenant_fences.len(), location.page_count as usize);
            assert_eq!(tenant_fences[0].data_offset, location.data_start);
            let last = tenant_fences.last().unwrap();
            assert_eq!(
                last.data_offset + u64::from(last.data_bytes),
                location.data_end
            );
        }
    }

    fn scan(
        bytes: Vec<u8>,
        location: TenantLocation,
        config: &PagedVectorConfig,
    ) -> Result<(Vec<String>, PagedVectorMetrics)> {
        let source = Arc::new(CountingSource {
            bytes,
            calls: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
        });
        let index = DataIndex::open(source, config)?;
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let metrics = PagedVectorMetrics::default();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let mut visited = Vec::new();
        index.scan_tenant(
            &tenant,
            location,
            TenantScanContext {
                base_watermark: CommitSeq(100),
                config,
                codecs: &codecs,
                metrics: &metrics,
            },
            |resource, _, _| {
                visited.push(resource.as_str().to_owned());
                Ok(())
            },
        )?;
        Ok((visited, metrics))
    }

    fn legacy_fixture(config: &PagedVectorConfig) -> (Vec<u8>, TenantLocation) {
        let records = records(&["legacy-first", "legacy-last"]);
        let mut payload = Vec::new();
        for (key, record) in &records {
            encode_record(&mut payload, key, record, config).unwrap();
        }
        let tenant = tenant_digest("tenant-a");
        let next_offset = (HEADER_BYTES + LEGACY_PAGE_HEADER_BYTES + payload.len()) as u64;
        let payload_crc = checksum::hash(&payload);
        let mut page = Vec::with_capacity(LEGACY_PAGE_HEADER_BYTES);
        page.extend_from_slice(PAGE_MAGIC);
        put_u16(&mut page, MAJOR);
        put_u16(&mut page, LEGACY_MINOR);
        put_u32(&mut page, LEGACY_PAGE_HEADER_BYTES as u32);
        put_u16(&mut page, PageCodecKey::raw().id);
        put_u16(&mut page, PageCodecKey::raw().version);
        put_u32(&mut page, RAW_FLAGS);
        put_u32(&mut page, payload.len() as u32);
        put_u32(&mut page, payload.len() as u32);
        put_u32(&mut page, records.len() as u32);
        put_u32(&mut page, 0);
        page.extend_from_slice(&tenant);
        page.extend_from_slice(&resource_digest("legacy-first"));
        put_u64(&mut page, next_offset);
        put_u32(&mut page, payload_crc);
        put_u32(&mut page, payload_crc);
        put_u32(&mut page, 0);
        put_u32(&mut page, 0);
        let page_crc = checksum::hash(&page[..120]);
        overwrite_u32(&mut page, 120, page_crc).unwrap();

        let mut header = Vec::with_capacity(HEADER_BYTES);
        header.extend_from_slice(MAGIC);
        put_u16(&mut header, MAJOR);
        put_u16(&mut header, LEGACY_MINOR);
        put_u32(&mut header, HEADER_BYTES as u32);
        put_u32(&mut header, config.dimension);
        put_u16(&mut header, encode_metric(config.metric));
        put_u16(&mut header, 0);
        put_u64(&mut header, records.len() as u64);
        put_u64(&mut header, 1);
        put_u64(&mut header, HEADER_BYTES as u64);
        put_u64(&mut header, next_offset);
        put_u32(&mut header, config.data_page_bytes as u32);
        put_u32(&mut header, config.data_page_bytes as u32);
        put_u32(&mut header, 0);
        header.resize(HEADER_BYTES, 0);
        let header_crc = checksum::hash(&header[..64]);
        overwrite_u32(&mut header, 64, header_crc).unwrap();
        header.extend_from_slice(&page);
        header.extend_from_slice(&payload);
        (
            header,
            TenantLocation {
                data_start: HEADER_BYTES as u64,
                data_end: next_offset,
                page_count: 1,
                record_count: records.len() as u64,
                route: None,
            },
        )
    }

    #[test]
    fn sequential_reader_coalesces_reads_without_crossing_tenant_range() {
        let source = CountingSource {
            bytes: (0..=255).cycle().take(2_048).collect(),
            calls: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
        };
        let metrics = PagedVectorMetrics::default();
        let mut reader = SequentialRangeReader::new(&source, 100, 1_100, 256, &metrics).unwrap();
        assert_eq!(reader.read(100, 16).unwrap(), &source.bytes[100..116]);
        assert_eq!(reader.read(240, 32).unwrap(), &source.bytes[240..272]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(reader.read(350, 16).unwrap(), &source.bytes[350..366]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 2);
        assert_eq!(reader.read(1_090, 10).unwrap(), &source.bytes[1_090..1_100]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 3);
        assert_eq!(source.read_bytes.load(Ordering::Relaxed), 516);
        assert_eq!(metrics.snapshot().data_source_read_calls, 3);
        assert_eq!(metrics.snapshot().data_source_read_bytes, 516);
        assert_eq!(
            reader.read(1_099, 2).unwrap_err().code,
            "PAGED_VECTOR_CORRUPT"
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn legacy_minor_zero_fixture_remains_readable_with_one_scan_extent() {
        let config = test_config();
        let (bytes, location) = legacy_fixture(&config);
        let (visited, metrics) = scan(bytes, location, &config).unwrap();
        assert_eq!(visited, ["legacy-first", "legacy-last"]);
        let metrics = metrics.snapshot();
        assert_eq!(metrics.data_source_read_calls, 1);
        assert_eq!(metrics.pages_read, 1);
        assert_eq!(metrics.pages_verified, 1);
    }

    #[test]
    fn fenced_minor_one_binds_exact_first_and_last_keys_without_extra_io() {
        let config = test_config();
        let input = records(&["alpha", "middle", "omega"]);
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let mut bytes = Vec::new();
        let summary = write_data(&input, &config, &codecs, &mut bytes).unwrap();
        assert_eq!(
            maximum_data_bytes(&input, &config).unwrap(),
            bytes.len() as u64
        );
        assert_eq!(
            u16::from_le_bytes(bytes[10..12].try_into().unwrap()),
            FENCED_MINOR
        );
        let page = HEADER_BYTES;
        let header_bytes =
            u32::from_le_bytes(bytes[page + 12..page + 16].try_into().unwrap()) as usize;
        assert_eq!(
            header_bytes,
            FENCED_PAGE_PREFIX_BYTES + "alpha".len() + "omega".len()
        );
        assert_eq!(
            &bytes[page + FENCED_PAGE_PREFIX_BYTES..page + header_bytes],
            b"alphaomega"
        );
        let location = summary.locations[0].1;
        let (visited, metrics) = scan(bytes, location, &config).unwrap();
        assert_eq!(visited, ["alpha", "middle", "omega"]);
        assert_eq!(metrics.snapshot().data_source_read_calls, 1);
    }

    #[test]
    fn fenced_last_key_and_next_offset_forgery_fail_closed() {
        let config = test_config();
        let input = records(&["alpha", "middle", "omega"]);
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let mut canonical = Vec::new();
        let summary = write_data(&input, &config, &codecs, &mut canonical).unwrap();
        let location = summary.locations[0].1;
        let page = HEADER_BYTES;
        let header_bytes =
            u32::from_le_bytes(canonical[page + 12..page + 16].try_into().unwrap()) as usize;

        let mut rebound_last = canonical.clone();
        let replacement = "zebra";
        let last_offset = page + FENCED_PAGE_PREFIX_BYTES + "alpha".len();
        rebound_last[last_offset..last_offset + replacement.len()]
            .copy_from_slice(replacement.as_bytes());
        rebound_last[page + 104..page + 136].copy_from_slice(&resource_digest(replacement));
        overwrite_u32(
            &mut rebound_last[page..page + header_bytes],
            FENCED_HEADER_CRC_OFFSET,
            0,
        )
        .unwrap();
        let crc = fenced_header_crc(&rebound_last[page..page + header_bytes]).unwrap();
        overwrite_u32(
            &mut rebound_last[page..page + header_bytes],
            FENCED_HEADER_CRC_OFFSET,
            crc,
        )
        .unwrap();
        let error = scan(rebound_last, location, &config).unwrap_err();
        assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
        assert!(error.message.contains("identity binding"));

        let mut bad_next = canonical;
        let next = u64::from_le_bytes(bad_next[page + 136..page + 144].try_into().unwrap());
        bad_next[page + 136..page + 144].copy_from_slice(&(next - 1).to_le_bytes());
        overwrite_u32(
            &mut bad_next[page..page + header_bytes],
            FENCED_HEADER_CRC_OFFSET,
            0,
        )
        .unwrap();
        let crc = fenced_header_crc(&bad_next[page..page + header_bytes]).unwrap();
        overwrite_u32(
            &mut bad_next[page..page + header_bytes],
            FENCED_HEADER_CRC_OFFSET,
            crc,
        )
        .unwrap();
        let error = scan(bad_next, location, &config).unwrap_err();
        assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
        assert!(error.message.contains("header is invalid"));
    }

    #[test]
    fn fenced_maximum_ids_cover_single_record_pages_and_exact_producer_bound() {
        let mut config = test_config();
        config.dimension = 3_000;
        let mut input = BTreeMap::new();
        let mut expected = Vec::new();
        for (ordinal, prefix) in ["a", "b", "c"].into_iter().enumerate() {
            let id = format!("{prefix}{}", "x".repeat(MAX_STRING_BYTES - prefix.len()));
            expected.push(id.clone());
            input.insert(
                DocumentKey::new("tenant-a", id),
                VectorRecord {
                    vector: vec![ordinal as f32 + 1.0; config.dimension as usize],
                    source_commit: CommitSeq(ordinal as u64 + 1),
                },
            );
        }
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let mut bytes = Vec::new();
        let summary = write_data(&input, &config, &codecs, &mut bytes).unwrap();
        assert_eq!(summary.page_count, 3);
        assert_eq!(
            maximum_data_bytes(&input, &config).unwrap(),
            bytes.len() as u64
        );
        let mut offset = HEADER_BYTES;
        for expected_id in &expected {
            let header_bytes =
                u32::from_le_bytes(bytes[offset + 12..offset + 16].try_into().unwrap()) as usize;
            assert_eq!(header_bytes, MAX_PAGE_HEADER_BYTES);
            assert_eq!(
                &bytes[offset + FENCED_PAGE_PREFIX_BYTES..offset + header_bytes],
                [expected_id.as_bytes(), expected_id.as_bytes()].concat()
            );
            offset =
                u64::from_le_bytes(bytes[offset + 136..offset + 144].try_into().unwrap()) as usize;
        }
        assert_eq!(offset, bytes.len());
        let (visited, metrics) = scan(bytes, summary.locations[0].1, &config).unwrap();
        assert_eq!(visited, expected);
        assert_eq!(metrics.snapshot().pages_verified, 3);
    }
}
