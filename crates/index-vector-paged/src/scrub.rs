use std::io;

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::{
    ArtifactByteSource, ArtifactRangeSnapshot, Index, IndexIntegrityDepth, IndexScrubReport,
};
use cognivium_types::TenantId;

use crate::format::{DATA_HEADER_BYTES, PAGE_ROUTE_HEADER_BYTES, PageFence, TenantScanContext};
use crate::{BaseStorage, PagedVectorIndex, corrupt, memory};

const HASH_BUFFER_BYTES: usize = 256 * 1024;
const FENCE_DIGEST_DOMAIN: &[u8] = b"cognivium.vector.page-fences.v1";

pub(crate) fn scrub(
    index: &PagedVectorIndex,
    budget: &mut ResourceBudget,
) -> Result<IndexScrubReport> {
    index.verify()?;
    let BaseStorage::Paged {
        directory,
        data,
        routes,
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
    let mut checked_bytes = hash_artifacts(artifact, budget)?;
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

    Ok(IndexScrubReport {
        depth: IndexIntegrityDepth::FullArtifact,
        checked_files: u32::try_from(artifact.files.len())
            .map_err(|_| corrupt("vector artifact file count exceeds u32"))?,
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

fn hash_artifacts(artifact: &ArtifactRangeSnapshot, budget: &mut ResourceBudget) -> Result<u64> {
    if artifact.files.len() != artifact.manifest.body.files.len() {
        return Err(corrupt("vector artifact and manifest file sets disagree"));
    }
    let body = serde_json::to_vec(&artifact.manifest.body)
        .map_err(|error| corrupt(format!("vector manifest body is invalid: {error}")))?;
    if Digest::blake3(&body) != artifact.manifest.manifest_digest {
        return Err(corrupt("vector manifest digest is invalid"));
    }
    let mut total = 0_u64;
    for (name, file) in &artifact.files {
        let manifest_file = artifact
            .manifest
            .body
            .files
            .get(name)
            .ok_or_else(|| corrupt("vector artifact file is absent from its manifest"))?;
        if manifest_file != &file.metadata || file.source.len() != file.metadata.bytes {
            return Err(corrupt("vector artifact file metadata is inconsistent"));
        }
        let (digest, bytes) = hash_source(file.source.as_ref(), budget)?;
        if digest != file.metadata.digest {
            return Err(corrupt("vector artifact file digest is invalid"));
        }
        total = checked_add(total, bytes, "checked bytes")?;
    }
    if artifact.manifest.body.total_bytes
        != artifact
            .manifest
            .body
            .files
            .values()
            .try_fold(0_u64, |total, file| {
                total
                    .checked_add(file.bytes)
                    .ok_or_else(|| corrupt("vector manifest total bytes overflow"))
            })?
    {
        return Err(corrupt("vector manifest total byte count is invalid"));
    }
    Ok(total)
}

fn hash_source(
    source: &dyn ArtifactByteSource,
    budget: &mut ResourceBudget,
) -> Result<(Digest, u64)> {
    let mut offset = 0_u64;
    let mut buffer = vec![0_u8; HASH_BUFFER_BYTES.min(source.len() as usize)];
    let mut hasher = blake3::Hasher::new();
    while offset < source.len() {
        let bytes = usize::try_from((source.len() - offset).min(HASH_BUFFER_BYTES as u64))
            .map_err(|_| corrupt("vector artifact hash span exceeds address space"))?;
        budget.consume_io(bytes as u64)?;
        source
            .read_exact_at(offset, &mut buffer[..bytes])
            .map_err(map_io)?;
        hasher.update(&buffer[..bytes]);
        offset = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("vector artifact hash offset overflows"))?;
    }
    Ok((
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
        offset,
    ))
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

fn map_io(error: io::Error) -> StableError {
    StableError::new("ARTIFACT_RANGE_IO", error.to_string())
}
