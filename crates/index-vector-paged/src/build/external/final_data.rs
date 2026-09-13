use std::sync::Arc;

use cognivium_common::stream_io::{DigestWriter, DigestingWriter};
use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::PageCodecRuntime;

use crate::PagedVectorConfig;
use crate::build::external::run::{RunReader, RunSpec};
use crate::format::{
    DataPlan, DataStreamSummary, OrderedRecordCursor, PageRouteSummary, RouteStreamWriter,
    route_location_digest, update_route_location_digest, write_data_cursor,
    write_data_cursor_observed,
};
use crate::model::{DocumentKey, TenantLocation, VectorRecord};

const DATA_HEADER_BYTES: u64 = 96;
const LOCATION_DIGEST_DOMAIN: &[u8] = b"cognivium.vector.data-layout.locations.v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FinalDataLayout {
    pub(crate) plan: DataPlan,
    pub(crate) summary: DataStreamSummary,
    pub(crate) data_digest: [u8; 32],
    pub(crate) location_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FinalRouteLayout {
    pub(crate) summary: PageRouteSummary,
    pub(crate) node_digest: [u8; 32],
    pub(crate) location_digest: [u8; 32],
}

/// Adapts the verified final merge run to the canonical data-format cursor.
/// It owns only the run reader's bounded page and the current decoded record.
#[derive(Debug)]
pub(crate) struct FinalRunCursor {
    reader: RunReader,
    current: Option<(DocumentKey, VectorRecord)>,
}

impl FinalRunCursor {
    pub(crate) fn open(source: Arc<dyn ArtifactByteSource>, spec: RunSpec) -> Result<Self> {
        Ok(Self {
            reader: RunReader::open(source, spec)?,
            current: None,
        })
    }
}

impl OrderedRecordCursor for FinalRunCursor {
    fn advance(&mut self) -> Result<bool> {
        self.current = match self.reader.next_record()? {
            Some(record) => {
                let vector = record
                    .vector
                    .ok_or_else(|| corrupt("final merge run contains a tombstone record"))?;
                Some((
                    record.key,
                    VectorRecord {
                        vector,
                        source_commit: record.commit,
                    },
                ))
            }
            None => None,
        };
        Ok(self.current.is_some())
    }

    fn current(&self) -> Result<(&DocumentKey, &VectorRecord)> {
        let (key, record) = self
            .current
            .as_ref()
            .ok_or_else(|| corrupt("final run cursor has no current record"))?;
        Ok((key, record))
    }
}

pub(crate) fn write_final_data(
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    output: &mut dyn std::io::Write,
    tenant_sink: &mut dyn FnMut(&str, TenantLocation) -> Result<()>,
) -> Result<DataStreamSummary> {
    let mut cursor = FinalRunCursor::open(source, spec)?;
    write_data_cursor(&mut cursor, plan, config, codecs, output, tenant_sink)
}

pub(crate) fn plan_final_data(
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    tenant_sink: &mut dyn FnMut(&str, TenantLocation) -> Result<()>,
) -> Result<FinalDataLayout> {
    let mut output = DigestWriter::default();
    let mut locations = blake3::Hasher::new();
    locations.update(LOCATION_DIGEST_DOMAIN);
    let summary = write_final_data(
        source,
        spec,
        plan,
        config,
        codecs,
        &mut output,
        &mut |tenant, location| {
            update_location_digest(&mut locations, tenant, location)?;
            tenant_sink(tenant, location)
        },
    )?;
    let (data_digest, bytes) = output.finish();
    if bytes != summary.file_bytes {
        return Err(corrupt(
            "data layout digest byte count disagrees with data summary",
        ));
    }
    Ok(FinalDataLayout {
        plan,
        summary,
        data_digest,
        location_digest: *locations.finalize().as_bytes(),
    })
}

pub(crate) fn plan_final_data_routed(
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    tenant_sink: &mut dyn FnMut(&str, TenantLocation) -> Result<()>,
) -> Result<(FinalDataLayout, FinalRouteLayout)> {
    let mut data_output = DigestWriter::default();
    let mut route_output = DigestWriter::default();
    let (summary, route_summary, data_locations, route_locations) = write_final_data_routed(
        source,
        spec,
        plan,
        config,
        codecs,
        &mut data_output,
        &mut route_output,
        tenant_sink,
    )?;
    let (data_digest, data_bytes) = data_output.finish();
    let (node_digest, node_bytes) = route_output.finish();
    if data_bytes != summary.file_bytes
        || node_bytes.checked_add(128) != Some(route_summary.file_bytes)
    {
        return Err(corrupt(
            "routed layout digest bytes disagree with final summaries",
        ));
    }
    Ok((
        FinalDataLayout {
            plan,
            summary,
            data_digest,
            location_digest: data_locations,
        },
        FinalRouteLayout {
            summary: route_summary,
            node_digest,
            location_digest: route_locations,
        },
    ))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_final_data_routed(
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    plan: DataPlan,
    config: &PagedVectorConfig,
    codecs: &PageCodecRuntime,
    data_output: &mut dyn std::io::Write,
    route_output: &mut dyn std::io::Write,
    tenant_sink: &mut dyn FnMut(&str, TenantLocation) -> Result<()>,
) -> Result<(DataStreamSummary, PageRouteSummary, [u8; 32], [u8; 32])> {
    let route = std::cell::RefCell::new(RouteStreamWriter::new(
        route_output,
        config.directory_leaf_bytes,
    )?);
    let mut data_locations = blake3::Hasher::new();
    data_locations.update(LOCATION_DIGEST_DOMAIN);
    let mut route_locations = route_location_digest();
    let mut cursor = FinalRunCursor::open(source, spec)?;
    let summary = write_data_cursor_observed(
        &mut cursor,
        plan,
        config,
        codecs,
        data_output,
        &mut |tenant, mut location| {
            let route_location = route.borrow_mut().finish_tenant(tenant)?;
            update_location_digest(&mut data_locations, tenant, location)?;
            update_route_location_digest(&mut route_locations, tenant, route_location)?;
            location.route = Some(route_location);
            tenant_sink(tenant, location)
        },
        &mut |tenant, fence| route.borrow_mut().push(tenant, fence),
    )?;
    let route_summary = route.into_inner().finish()?;
    if route_summary.entry_count != summary.page_count
        || route_summary.tenant_count != summary.tenant_count
    {
        return Err(corrupt("route and data layout counts disagree"));
    }
    Ok((
        summary,
        route_summary,
        *data_locations.finalize().as_bytes(),
        *route_locations.finalize().as_bytes(),
    ))
}

#[derive(Debug)]
pub(crate) struct VerifiedFinalDataEmitter {
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    config: PagedVectorConfig,
    codecs: PageCodecRuntime,
    expected: FinalDataLayout,
    maximum_bytes: u64,
    summary: Option<DataStreamSummary>,
}

impl VerifiedFinalDataEmitter {
    pub(crate) fn new(
        source: Arc<dyn ArtifactByteSource>,
        spec: RunSpec,
        config: &PagedVectorConfig,
        codecs: &PageCodecRuntime,
        expected: FinalDataLayout,
    ) -> Result<Self> {
        let maximum_bytes = DATA_HEADER_BYTES
            .checked_add(expected.plan.payload_bytes)
            .and_then(|bytes| bytes.checked_add(expected.plan.page_header_bytes))
            .ok_or_else(|| limit("final data maximum byte count overflow"))?;
        if expected.summary.file_bytes > maximum_bytes {
            return Err(corrupt("planned final data exceeds its raw byte bound"));
        }
        Ok(Self {
            source,
            spec,
            config: config.clone(),
            codecs: codecs.clone(),
            expected,
            maximum_bytes,
            summary: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<DataStreamSummary> {
        self.summary
    }
}

impl ArtifactFileEmitter for VerifiedFinalDataEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn std::io::Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(corrupt("final data emitter cannot be consumed twice"));
        }
        let mut output = DigestingWriter::new(output);
        let mut locations = blake3::Hasher::new();
        locations.update(LOCATION_DIGEST_DOMAIN);
        let summary = write_final_data(
            self.source.clone(),
            self.spec,
            self.expected.plan,
            &self.config,
            &self.codecs,
            &mut output,
            &mut |tenant, location| update_location_digest(&mut locations, tenant, location),
        )?;
        let (_, data_digest, bytes) = output.finish();
        let location_digest = *locations.finalize().as_bytes();
        if bytes != summary.file_bytes
            || summary != self.expected.summary
            || data_digest != self.expected.data_digest
            || location_digest != self.expected.location_digest
        {
            return Err(corrupt(
                "final data emission disagrees with its frozen layout pass",
            ));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

fn update_location_digest(
    digest: &mut blake3::Hasher,
    tenant: &str,
    location: TenantLocation,
) -> Result<()> {
    let tenant_bytes = u32::try_from(tenant.len())
        .map_err(|_| limit("tenant length exceeds layout digest format"))?;
    digest.update(&tenant_bytes.to_le_bytes());
    digest.update(tenant.as_bytes());
    digest.update(&location.data_start.to_le_bytes());
    digest.update(&location.data_end.to_le_bytes());
    digest.update(&location.page_count.to_le_bytes());
    digest.update(&location.record_count.to_le_bytes());
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
