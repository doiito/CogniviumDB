use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::{Index, IndexIntegrityDepth, IndexScrubReport, scrub_range_artifact};
use cognivium_types::TenantId;

use crate::format::{
    DATA_HEADER_BYTES, PAGE_ROUTE_HEADER_BYTES, PageFence, QUANTIZED_DATA_HEADER_BYTES,
    TenantScanContext,
};
use crate::{BaseStorage, PagedVectorIndex, corrupt, memory};

const HASH_BUFFER_BYTES: usize = 256 * 1024;
const FENCE_DIGEST_DOMAIN: &[u8] = b"cognivium.vector.page-fences.v1";

pub(crate) fn scrub(
    index: &PagedVectorIndex,
    budget: &mut ResourceBudget,
) -> Result<IndexScrubReport> {
    index.verify()?;
    if let BaseStorage::Partitioned(base) = &index.base {
        let scratch = usize::try_from(base.scrub_memory(&index.resources)?)
            .map_err(|_| corrupt("partition scrub memory exceeds address space"))?;
        let _memory = index.resources.query_memory.reserve(scratch)?;
        let report = base.scrub(&index.resources, budget)?;
        return Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::FullArtifact,
            checked_files: report.artifact.checked_files,
            checked_entries: report.data.record_count,
            checked_pages: report
                .data
                .fp32
                .checked_pages
                .checked_add(report.data.quantized.checked_pages)
                .ok_or_else(|| corrupt("partition scrub page count overflows"))?,
            checked_bytes: report.checked_bytes,
        });
    }
    let BaseStorage::Paged {
        directory,
        data,
        routes,
        quantized,
        artifact,
    } = &index.base
    else {
        let statistics = index.statistics()?;
        return Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::Structural,
            checked_files: 0,
            checked_entries: statistics.entries,
            checked_pages: 0,
            checked_bytes: 0,
        });
    };

    let _memory = index
        .resources
        .query_memory
        .reserve(memory::scrub_scratch_bytes(&index.config)?)?;
    let artifact_report =
        scrub_range_artifact(artifact, budget, HASH_BUFFER_BYTES).map_err(map_artifact_error)?;
    let mut checked_bytes = artifact_report.checked_bytes;
    let mut expected_data_offset = DATA_HEADER_BYTES as u64;
    let mut expected_route_offset = PAGE_ROUTE_HEADER_BYTES as u64;
    let mut checked_entries = 0_u64;
    let mut checked_pages = 0_u64;
    let mut route_nodes = 0_u64;
    let mut route_leaves = 0_u64;
    let mut route_tenants = 0_u64;

    let directory_summary = directory.visit_tenants(
        budget,
        &index.resources.metrics,
        |_digest, tenant_name, location, budget| {
            if location.data_start != expected_data_offset {
                return Err(corrupt("vector data tenant ranges are not contiguous"));
            }
            let tenant = TenantId::parse(tenant_name.to_owned())
                .map_err(|_| corrupt("vector directory tenant ID is invalid"))?;
            let mut route_digest = blake3::Hasher::new();
            route_digest.update(FENCE_DIGEST_DOMAIN);

            if let Some(routes) = routes {
                let route = location
                    .route
                    .ok_or_else(|| corrupt("routed vector tenant has no route location"))?;
                if route.route_start != expected_route_offset {
                    return Err(corrupt("vector route tenant ranges are not contiguous"));
                }
                let route_summary = routes.scrub_tenant(
                    tenant_name,
                    route,
                    budget,
                    &index.resources.metrics,
                    |fence, _budget| {
                        update_fence_digest(&mut route_digest, fence)?;
                        Ok(())
                    },
                )?;
                if route_summary.data_start != location.data_start
                    || route_summary.data_end != location.data_end
                    || route_summary.page_count != u64::from(location.page_count)
                {
                    return Err(corrupt(
                        "vector route proof does not cover its directory data range",
                    ));
                }
                expected_route_offset = route.route_end;
                route_nodes = checked_add(route_nodes, route_summary.node_count, "route nodes")?;
                route_leaves = checked_add(route_leaves, route_summary.leaf_count, "route leaves")?;
                route_tenants = checked_add(route_tenants, 1, "route tenants")?;
                checked_bytes =
                    checked_add(checked_bytes, route_summary.checked_bytes, "checked bytes")?;
            } else if location.route.is_some() {
                return Err(corrupt("legacy vector tenant unexpectedly has a route"));
            }

            budget.consume_io(location.data_end - location.data_start)?;
            let mut data_digest = blake3::Hasher::new();
            data_digest.update(FENCE_DIGEST_DOMAIN);
            let stats = if routes.is_some() {
                data.scan_tenant_observed(
                    &tenant,
                    location,
                    scan_context(index),
                    |fence| update_fence_digest(&mut data_digest, fence),
                    |_resource, _commit, _vector| Ok(()),
                )?
            } else {
                data.scan_tenant(
                    &tenant,
                    location,
                    scan_context(index),
                    |_resource, _commit, _vector| Ok(()),
                )?
            };
            if routes.is_some() && route_digest.finalize() != data_digest.finalize() {
                return Err(corrupt(
                    "vector route fences do not bind the scanned data pages",
                ));
            }
            expected_data_offset = location.data_end;
            checked_pages = checked_add(checked_pages, stats.page_count, "checked pages")?;
            checked_entries = checked_add(checked_entries, stats.record_count, "checked entries")?;
            checked_bytes = checked_add(checked_bytes, stats.physical_bytes, "checked bytes")?;
            Ok(())
        },
    )?;
    checked_bytes = checked_add(
        checked_bytes,
        directory_summary.checked_bytes,
        "checked bytes",
    )?;

    if expected_data_offset != data.file_bytes()
        || checked_entries != data.record_count()
        || checked_entries != index.base_count
        || checked_pages != data.page_count()
        || directory_summary.tenant_count != directory.tenant_count
    {
        return Err(corrupt(
            "vector scrub totals do not match directory and data headers",
        ));
    }
    if let Some(routes) = routes {
        let route_summary = routes.summary();
        if expected_route_offset != route_summary.file_bytes
            || route_tenants != route_summary.tenant_count
            || route_nodes != route_summary.node_count
            || route_leaves != route_summary.leaf_count
            || checked_pages != route_summary.entry_count
        {
            return Err(corrupt("vector scrub totals do not match the route header"));
        }
    }
    if let Some(quantized) = quantized {
        let mut probe = vec![0.0_f32; index.config.dimension as usize];
        if let Some(first) = probe.first_mut() {
            *first = 1.0;
        }
        let prepared = quantized.model.prepare_query(&probe, budget)?;
        let mut quantized_data_offset = QUANTIZED_DATA_HEADER_BYTES as u64;
        let mut quantized_route_offset = PAGE_ROUTE_HEADER_BYTES as u64;
        let mut quantized_records = 0_u64;
        let mut quantized_pages = 0_u64;
        let mut quantized_nodes = 0_u64;
        let mut quantized_leaves = 0_u64;
        let mut quantized_tenants = 0_u64;
        let directory_summary = quantized.directory.visit_tenants(
            budget,
            &index.resources.metrics,
            |_digest, tenant_name, location, budget| {
                let tenant = TenantId::parse(tenant_name.to_owned())
                    .map_err(|_| corrupt("quantized directory tenant ID is invalid"))?;
                let route = location
                    .route
                    .ok_or_else(|| corrupt("quantized tenant has no route location"))?;
                if route.route_start != quantized_route_offset {
                    return Err(corrupt("quantized route ranges are not contiguous"));
                }
                let mut tenant_records = 0_u64;
                let route_summary = quantized.routes.scrub_tenant(
                    tenant_name,
                    route,
                    budget,
                    &index.resources.metrics,
                    |fence, budget| {
                        if fence.data_offset != quantized_data_offset {
                            return Err(corrupt("quantized data pages are not contiguous"));
                        }
                        tenant_records = checked_add(
                            tenant_records,
                            quantized.data.read_extent(
                                &tenant,
                                std::slice::from_ref(fence),
                                quantized.model.as_ref(),
                                &prepared,
                                budget,
                                |_resource, _score| Ok(()),
                            )?,
                            "quantized tenant records",
                        )?;
                        quantized_data_offset = fence
                            .data_offset
                            .checked_add(u64::from(fence.data_bytes))
                            .ok_or_else(|| corrupt("quantized data offset overflows"))?;
                        checked_bytes = checked_add(
                            checked_bytes,
                            u64::from(fence.data_bytes),
                            "checked bytes",
                        )?;
                        Ok(())
                    },
                )?;
                if tenant_records != location.record_count
                    || route_summary.page_count != u64::from(location.page_count)
                {
                    return Err(corrupt(
                        "quantized route does not cover its directory counts",
                    ));
                }
                quantized_route_offset = route.route_end;
                quantized_records =
                    checked_add(quantized_records, tenant_records, "quantized records")?;
                quantized_pages =
                    checked_add(quantized_pages, route_summary.page_count, "quantized pages")?;
                quantized_nodes = checked_add(
                    quantized_nodes,
                    route_summary.node_count,
                    "quantized route nodes",
                )?;
                quantized_leaves = checked_add(
                    quantized_leaves,
                    route_summary.leaf_count,
                    "quantized route leaves",
                )?;
                quantized_tenants = checked_add(quantized_tenants, 1, "quantized tenants")?;
                checked_bytes =
                    checked_add(checked_bytes, route_summary.checked_bytes, "checked bytes")?;
                Ok(())
            },
        )?;
        checked_bytes = checked_add(
            checked_bytes,
            directory_summary.checked_bytes,
            "checked bytes",
        )?;
        let route_summary = quantized.routes.summary();
        if quantized_records != index.base_count
            || quantized_pages != quantized.data.page_count()
            || quantized_data_offset != quantized.data.file_bytes()
            || quantized_route_offset != route_summary.file_bytes
            || quantized_nodes != route_summary.node_count
            || quantized_leaves != route_summary.leaf_count
            || quantized_tenants != route_summary.tenant_count
            || directory_summary.tenant_count != quantized.directory.tenant_count
        {
            return Err(corrupt(
                "quantized scrub totals disagree with artifact headers",
            ));
        }
        checked_pages = checked_add(checked_pages, quantized_pages, "checked pages")?;
    }

    Ok(IndexScrubReport {
        depth: IndexIntegrityDepth::FullArtifact,
        checked_files: artifact_report.checked_files,
        checked_entries,
        checked_pages,
        checked_bytes,
    })
}

fn scan_context(index: &PagedVectorIndex) -> TenantScanContext<'_> {
    TenantScanContext {
        base_watermark: index.base_watermark.base_seq,
        config: &index.config,
        codecs: &index.resources.page_codecs,
        metrics: &index.resources.metrics,
    }
}

fn update_fence_digest(hasher: &mut blake3::Hasher, fence: &PageFence) -> Result<()> {
    let first_bytes = u32::try_from(fence.first_resource.len())
        .map_err(|_| corrupt("vector fence first resource exceeds u32"))?;
    let last_bytes = u32::try_from(fence.last_resource.len())
        .map_err(|_| corrupt("vector fence last resource exceeds u32"))?;
    hasher.update(&fence.tenant_digest);
    hasher.update(&first_bytes.to_le_bytes());
    hasher.update(fence.first_resource.as_bytes());
    hasher.update(&last_bytes.to_le_bytes());
    hasher.update(fence.last_resource.as_bytes());
    hasher.update(&fence.data_offset.to_le_bytes());
    hasher.update(&fence.data_bytes.to_le_bytes());
    hasher.update(&fence.record_count.to_le_bytes());
    hasher.update(&fence.data_header_crc32.to_le_bytes());
    Ok(())
}

fn checked_add(left: u64, right: u64, field: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| corrupt(format!("vector scrub {field} overflow")))
}

fn map_artifact_error(error: cognivium_common::StableError) -> cognivium_common::StableError {
    if error.code == "ARTIFACT_SCRUB_CORRUPT" {
        corrupt(error.message)
    } else {
        error
    }
}
