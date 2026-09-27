use cognivium_common::Result;
use cognivium_index_api::ArtifactManifestSeed;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_page_codec::PageCodecRuntime;

use crate::partition_data::PARTITION_DATA_PAGE_FIXED_HEADER_BYTES;
use crate::partition_directory::partition_directory_scrub_memory_upper_bound;
use crate::point_route::point_route_scrub_memory_upper_bound;

use super::{PartitionedGenerationPlan, limit};

const ROUTE_RECORD_OWNER_BYTES: u64 = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionedFullScrubPlan {
    pub generation: PartitionedGenerationPlan,
    pub expected_manifest_seed: ArtifactManifestSeed,
    pub hash_buffer_bytes: u32,
    pub route_batch_records: u32,
    pub maximum_model_resident_bytes: u64,
    pub data_read_bytes: u64,
    pub model_read_bytes: u64,
    pub memory: IndexMemoryEstimate,
}

impl PartitionedFullScrubPlan {
    pub fn new(
        generation: PartitionedGenerationPlan,
        expected_manifest_seed: ArtifactManifestSeed,
        hash_buffer_bytes: usize,
        route_batch_records: usize,
        maximum_model_resident_bytes: u64,
        codecs: &PageCodecRuntime,
    ) -> Result<Self> {
        generation.validate_with_runtime(codecs)?;
        if !(4 * 1024..=4 * 1024 * 1024).contains(&hash_buffer_bytes)
            || !(1..=65_536).contains(&route_batch_records)
            || maximum_model_resident_bytes == 0
        {
            return Err(limit("partitioned full scrub limits are invalid"));
        }
        let fp32 = &generation.fp32_route.composite.fp32;
        let quantized = &generation.quantized;
        let data_read_bytes = checked_add(
            checked_add(
                fp32.final_bytes,
                checked_mul(
                    fp32.shape.page_count,
                    PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64,
                )?,
            )?,
            checked_add(
                quantized.final_bytes,
                checked_mul(
                    quantized.shape.page_count,
                    PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64,
                )?,
            )?,
        )?;
        let model_read_bytes = checked_add(
            checked_add(
                generation.model.summary.file_bytes,
                generation.model.summary.artifact_bytes,
            )?,
            generation.quantization_model.file.bytes,
        )?;
        let route_record_bytes = checked_add(
            ROUTE_RECORD_OWNER_BYTES,
            checked_add(
                generation
                    .fp32_route
                    .point_route
                    .tree
                    .shape
                    .maximum_tenant_bytes as u64,
                generation
                    .fp32_route
                    .point_route
                    .tree
                    .shape
                    .maximum_resource_id_bytes as u64,
            )?,
        )?;
        let route_batch_memory = checked_add(
            checked_mul(route_batch_records as u64, route_record_bytes)?,
            fp32.memory.peak_bytes,
        )?;
        let model_open_memory = checked_add(
            generation.model.summary.artifact_bytes,
            maximum_model_resident_bytes,
        )?;
        let quantization_model_open_memory = checked_add(
            generation.quantization_model.file.bytes,
            generation.quantization_model.maximum_model_resident_bytes,
        )?;
        let directory_scrub_memory = partition_directory_scrub_memory_upper_bound(
            generation.directory.maximum_node_bytes as usize,
            generation.directory.maximum_height,
        )?;
        let data_directory_memory = checked_add(
            maximum_model_resident_bytes,
            checked_add(
                checked_add(fp32.memory.peak_bytes, quantized.memory.peak_bytes)?,
                directory_scrub_memory.peak_bytes,
            )?,
        )?;
        let point_route_scrub_memory = point_route_scrub_memory_upper_bound(
            generation.fp32_route.point_route.tree.maximum_node_bytes as usize,
            generation.fp32_route.point_route.tree.maximum_height,
        )?;
        let route_memory = checked_add(point_route_scrub_memory.peak_bytes, route_batch_memory)?;
        let memory = IndexMemoryEstimate::new(
            (hash_buffer_bytes as u64)
                .max(model_open_memory)
                .max(quantization_model_open_memory)
                .max(data_directory_memory)
                .max(route_memory),
            0,
        )?;
        Ok(Self {
            generation,
            expected_manifest_seed,
            hash_buffer_bytes: hash_buffer_bytes as u32,
            route_batch_records: route_batch_records as u32,
            maximum_model_resident_bytes,
            data_read_bytes,
            model_read_bytes,
            memory,
        })
    }

    pub fn validate_with_runtime(&self, codecs: &PageCodecRuntime) -> Result<()> {
        let rebuilt = Self::new(
            self.generation.clone(),
            self.expected_manifest_seed.clone(),
            self.hash_buffer_bytes as usize,
            self.route_batch_records as usize,
            self.maximum_model_resident_bytes,
            codecs,
        )?;
        if *self != rebuilt {
            return Err(limit("partitioned full scrub plan is not canonical"));
        }
        Ok(())
    }
}
