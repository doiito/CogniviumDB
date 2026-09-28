use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, index_delta_memory_bytes};
use cognivium_index_api::{
    DeltaOperation, ExternalBuildProfiler, ExternalBuildProjection, ExternalBuildSourceShape,
    IndexDelta,
};
use cognivium_types::ProviderId;

use crate::PagedVectorConfig;

const PROJECTION_DOMAIN: &[u8] = b"cognivium.vector.external-projection.v1\0";
const RUN_RECORD_PREFIX_BYTES: u64 = 28;
const RUN_RECORD_OWNER_BYTES: u64 = 168;
const PROFILER_FIXED_BYTES: u64 = 32 * 1024;

#[derive(Debug)]
pub(crate) struct PagedVectorProfiler {
    provider: ProviderId,
    config_digest: Digest,
    config: PagedVectorConfig,
    source_records: u64,
    source_bytes: u64,
    source_tenant_bytes: u64,
    source_resource_id_bytes: u64,
    maximum_tenant_bytes: u32,
    maximum_resource_id_bytes: u32,
    primary_records: u64,
    primary_payload_bytes: u64,
    primary_record_bytes: u64,
    primary_batch_memory_bytes: u64,
    digest: blake3::Hasher,
}

impl PagedVectorProfiler {
    pub(crate) fn new(
        provider: ProviderId,
        config_digest: Digest,
        config: PagedVectorConfig,
    ) -> Self {
        let mut digest = blake3::Hasher::new();
        digest.update(PROJECTION_DOMAIN);
        update_text(&mut digest, provider.as_str());
        update_text(&mut digest, &config_digest.algorithm);
        update_text(&mut digest, &config_digest.value);
        Self {
            provider,
            config_digest,
            config,
            source_records: 0,
            source_bytes: 0,
            source_tenant_bytes: 0,
            source_resource_id_bytes: 0,
            maximum_tenant_bytes: 0,
            maximum_resource_id_bytes: 0,
            primary_records: 0,
            primary_payload_bytes: 0,
            primary_record_bytes: 0,
            primary_batch_memory_bytes: 0,
            digest,
        }
    }

    fn observe_key(&mut self, delta: &IndexDelta) -> Result<(u64, u64)> {
        let tenant = u32::try_from(delta.tenant.as_str().len())
            .map_err(|_| limit("external tenant length exceeds u32"))?;
        let resource = u32::try_from(delta.resource_id.as_str().len())
            .map_err(|_| limit("external resource ID length exceeds u32"))?;
        self.source_tenant_bytes = add(self.source_tenant_bytes, u64::from(tenant))?;
        self.source_resource_id_bytes = add(self.source_resource_id_bytes, u64::from(resource))?;
        self.maximum_tenant_bytes = self.maximum_tenant_bytes.max(tenant);
        self.maximum_resource_id_bytes = self.maximum_resource_id_bytes.max(resource);
        update_text(&mut self.digest, delta.tenant.as_str());
        update_text(&mut self.digest, delta.resource_id.as_str());
        Ok((u64::from(tenant), u64::from(resource)))
    }

    fn observe_primary(
        &mut self,
        delta: &IndexDelta,
        tenant_bytes: u64,
        resource_bytes: u64,
        delta_bytes: u64,
    ) -> Result<()> {
        let vector_bytes = match delta.operation {
            DeltaOperation::Upsert => {
                let vector = delta
                    .vector
                    .as_deref()
                    .ok_or_else(|| contract("vector upsert has no vector"))?;
                let stored = self.config.prepare_stored_vector(vector)?;
                self.digest.update(&[1]);
                self.digest.update(&(stored.len() as u64).to_le_bytes());
                for value in stored.iter() {
                    self.digest.update(&value.to_bits().to_le_bytes());
                }
                u64::from(self.config.dimension)
                    .checked_mul(4)
                    .ok_or_else(|| limit("profiled vector bytes overflow"))?
            }
            DeltaOperation::Delete => {
                self.digest.update(&[0]);
                0
            }
            DeltaOperation::Noop => return Ok(()),
        };
        let record_bytes = add(
            RUN_RECORD_PREFIX_BYTES,
            add(add(tenant_bytes, resource_bytes)?, vector_bytes)?,
        )?;
        self.primary_records = add(self.primary_records, 1)?;
        self.primary_payload_bytes = add(self.primary_payload_bytes, record_bytes)?;
        self.primary_record_bytes = self.primary_record_bytes.max(record_bytes);
        let batch = add(
            add(delta_bytes, mul(record_bytes, 2)?)?,
            RUN_RECORD_OWNER_BYTES,
        )?;
        self.primary_batch_memory_bytes = self.primary_batch_memory_bytes.max(batch);
        Ok(())
    }
}

impl ExternalBuildProfiler for PagedVectorProfiler {
    fn memory_bound(&self) -> Result<IndexMemoryEstimate> {
        let vector_bytes = u64::from(self.config.dimension)
            .checked_mul(4)
            .ok_or_else(|| limit("profile vector memory overflows"))?;
        IndexMemoryEstimate::new(add(PROFILER_FIXED_BYTES, mul(vector_bytes, 2)?)?, 0)
    }

    fn observe(&mut self, delta: &IndexDelta) -> Result<()> {
        self.source_records = add(self.source_records, 1)?;
        let delta_bytes = index_delta_memory_bytes(delta)?;
        self.source_bytes = add(self.source_bytes, delta_bytes)?;
        self.digest.update(&delta.commit_seq.0.to_le_bytes());
        let (tenant_bytes, resource_bytes) = self.observe_key(delta)?;
        self.digest.update(&[match delta.operation {
            DeltaOperation::Upsert => 1,
            DeltaOperation::Delete => 2,
            DeltaOperation::Noop => 3,
        }]);
        self.observe_primary(delta, tenant_bytes, resource_bytes, delta_bytes)
    }

    fn finish(
        self: Box<Self>,
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildProjection> {
        if self.source_records != source.maximum_records
            || self.source_bytes != source.maximum_input_bytes
        {
            return Err(contract(
                "profiled source shape changed during vector authority scan",
            ));
        }
        let projection = ExternalBuildProjection {
            provider: self.provider,
            config_digest: self.config_digest,
            source_snapshot: source.snapshot,
            source_records: self.source_records,
            source_bytes: self.source_bytes,
            source_tenant_bytes: self.source_tenant_bytes,
            source_resource_id_bytes: self.source_resource_id_bytes,
            maximum_tenant_bytes: self.maximum_tenant_bytes,
            maximum_resource_id_bytes: self.maximum_resource_id_bytes,
            maximum_primary_records: self.primary_records,
            maximum_primary_payload_bytes: self.primary_payload_bytes,
            maximum_primary_record_bytes: self.primary_record_bytes,
            maximum_primary_batch_memory_bytes: self.primary_batch_memory_bytes,
            maximum_auxiliary_records: 0,
            maximum_auxiliary_payload_bytes: 0,
            maximum_auxiliary_record_bytes: 0,
            projection_digest: Digest::from_blake3_bytes(*self.digest.finalize().as_bytes()),
        };
        projection.validate(source)?;
        Ok(projection)
    }
}

fn update_text(digest: &mut blake3::Hasher, value: &str) {
    digest.update(&(value.len() as u64).to_le_bytes());
    digest.update(value.as_bytes());
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("external projection byte count overflow"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("external projection byte count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
