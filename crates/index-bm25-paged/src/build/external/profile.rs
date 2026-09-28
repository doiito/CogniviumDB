use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    Analyzer, DeltaOperation, ExternalBuildProfiler, ExternalBuildProjection,
    ExternalBuildSourceShape, IndexDelta,
};
use cognivium_types::ProviderId;

use crate::PagedFullTextConfig;

const PROJECTION_DOMAIN: &[u8] = b"cognivium.fulltext.external-projection.v1\0";
const RECORD_PREFIX_BYTES: u64 = 32;
const DIRECTORY_VALUE_BYTES: u64 = 48;
const MAX_POSITION_VARINT_BYTES: u64 = 5;

#[derive(Debug)]
pub(crate) struct PagedFullTextProfiler {
    provider: ProviderId,
    config_digest: Digest,
    analyzer: Arc<dyn Analyzer>,
    max_positions: u32,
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
    auxiliary_records: u64,
    auxiliary_payload_bytes: u64,
    auxiliary_record_bytes: u64,
    digest: blake3::Hasher,
}

impl PagedFullTextProfiler {
    pub(crate) fn new(
        provider: ProviderId,
        config_digest: Digest,
        analyzer: Arc<dyn Analyzer>,
        config: &PagedFullTextConfig,
    ) -> Self {
        let mut digest = blake3::Hasher::new();
        digest.update(PROJECTION_DOMAIN);
        update_text(&mut digest, provider.as_str());
        update_text(&mut digest, &config_digest.algorithm);
        update_text(&mut digest, &config_digest.value);
        Self {
            provider,
            config_digest,
            analyzer,
            max_positions: config.bm25.max_positions_per_document,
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
            auxiliary_records: 0,
            auxiliary_payload_bytes: 0,
            auxiliary_record_bytes: 0,
            digest,
        }
    }

    fn observe_upsert(&mut self, delta: &IndexDelta) -> Result<()> {
        let shape = self
            .analyzer
            .analyze_output_shape(delta.text.as_deref().unwrap_or_default())?
            .validate()?;
        if shape.token_count > u64::from(self.max_positions) {
            return Err(limit("document positions exceed configured limit"));
        }
        let tenant = delta.tenant.as_str().len() as u64;
        let document = delta.resource_id.as_str().len() as u64;
        let posting_fixed = checked_add(RECORD_PREFIX_BYTES, checked_add(tenant, document)?)?;
        let posting_bytes = checked_add(
            checked_add(
                checked_mul(shape.distinct_term_count_upper_bound, posting_fixed)?,
                shape.distinct_term_bytes_upper_bound,
            )?,
            checked_mul(shape.token_count, MAX_POSITION_VARINT_BYTES)?,
        )?;
        let document_fixed = checked_add(RECORD_PREFIX_BYTES, checked_add(tenant, document)?)?;
        let document_bytes = checked_add(
            document_fixed,
            checked_add(
                checked_mul(shape.distinct_term_count_upper_bound, 2)?,
                shape.distinct_term_bytes_upper_bound,
            )?,
        )?;
        self.primary_records = checked_add(
            self.primary_records,
            checked_add(shape.distinct_term_count_upper_bound, 1)?,
        )?;
        self.primary_payload_bytes = checked_add(
            self.primary_payload_bytes,
            checked_add(posting_bytes, document_bytes)?,
        )?;
        let maximum_posting = checked_add(
            checked_add(posting_fixed, shape.maximum_term_bytes)?,
            checked_mul(shape.token_count, MAX_POSITION_VARINT_BYTES)?,
        )?;
        self.primary_record_bytes = self
            .primary_record_bytes
            .max(maximum_posting.max(document_bytes));
        let delta_bytes = index_delta_memory_bytes(delta)?;
        let batch_records = checked_add(shape.distinct_term_count_upper_bound, 1)?;
        let batch_payload = checked_add(posting_bytes, document_bytes)?;
        let batch_memory = checked_add(
            checked_add(checked_mul(batch_payload, 2)?, delta_bytes)?,
            checked_mul(batch_records, 200)?,
        )?;
        self.primary_batch_memory_bytes = self.primary_batch_memory_bytes.max(batch_memory);

        let directory_fixed = checked_add(RECORD_PREFIX_BYTES, DIRECTORY_VALUE_BYTES)?;
        let term_directory_bytes = checked_add(
            checked_mul(
                shape.distinct_term_count_upper_bound,
                checked_add(directory_fixed, tenant)?,
            )?,
            shape.distinct_term_bytes_upper_bound,
        )?;
        let document_directory = checked_add(directory_fixed, checked_add(tenant, document)?)?;
        let tenant_directory = checked_add(directory_fixed, tenant)?;
        self.auxiliary_records = checked_add(
            self.auxiliary_records,
            checked_add(shape.distinct_term_count_upper_bound, 2)?,
        )?;
        self.auxiliary_payload_bytes = checked_add(
            self.auxiliary_payload_bytes,
            checked_add(
                term_directory_bytes,
                checked_add(document_directory, tenant_directory)?,
            )?,
        )?;
        self.auxiliary_record_bytes = self.auxiliary_record_bytes.max(checked_add(
            directory_fixed,
            checked_add(tenant, shape.maximum_term_bytes.max(document))?,
        )?);
        Ok(())
    }
}

impl ExternalBuildProfiler for PagedFullTextProfiler {
    fn memory_bound(&self) -> Result<cognivium_index_api::memory::IndexMemoryEstimate> {
        self.analyzer.output_shape_memory_bound()
    }

    fn observe(&mut self, delta: &IndexDelta) -> Result<()> {
        self.source_records = checked_add(self.source_records, 1)?;
        self.source_bytes = checked_add(self.source_bytes, index_delta_memory_bytes(delta)?)?;
        let tenant_bytes = u32::try_from(delta.tenant.as_str().len())
            .map_err(|_| limit("external tenant length exceeds u32"))?;
        let resource_id_bytes = u32::try_from(delta.resource_id.as_str().len())
            .map_err(|_| limit("external resource ID length exceeds u32"))?;
        self.source_tenant_bytes = checked_add(self.source_tenant_bytes, u64::from(tenant_bytes))?;
        self.source_resource_id_bytes =
            checked_add(self.source_resource_id_bytes, u64::from(resource_id_bytes))?;
        self.maximum_tenant_bytes = self.maximum_tenant_bytes.max(tenant_bytes);
        self.maximum_resource_id_bytes = self.maximum_resource_id_bytes.max(resource_id_bytes);
        update_delta_digest(&mut self.digest, delta);
        match delta.operation {
            DeltaOperation::Upsert => self.observe_upsert(delta),
            DeltaOperation::Delete => {
                let bytes = checked_add(
                    RECORD_PREFIX_BYTES,
                    checked_add(
                        delta.tenant.as_str().len() as u64,
                        delta.resource_id.as_str().len() as u64,
                    )?,
                )?;
                self.primary_records = checked_add(self.primary_records, 1)?;
                self.primary_payload_bytes = checked_add(self.primary_payload_bytes, bytes)?;
                self.primary_record_bytes = self.primary_record_bytes.max(bytes);
                let batch_memory = checked_add(
                    checked_add(checked_mul(bytes, 2)?, index_delta_memory_bytes(delta)?)?,
                    200,
                )?;
                self.primary_batch_memory_bytes = self.primary_batch_memory_bytes.max(batch_memory);
                Ok(())
            }
            DeltaOperation::Noop => Ok(()),
        }
    }

    fn finish(
        self: Box<Self>,
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildProjection> {
        if self.source_records != source.maximum_records
            || self.source_bytes != source.maximum_input_bytes
        {
            return Err(contract(
                "profiled source shape changed during authority scan",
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
            maximum_auxiliary_records: self.auxiliary_records,
            maximum_auxiliary_payload_bytes: self.auxiliary_payload_bytes,
            maximum_auxiliary_record_bytes: self.auxiliary_record_bytes,
            projection_digest: Digest::from_blake3_bytes(*self.digest.finalize().as_bytes()),
        };
        projection.validate(source)?;
        Ok(projection)
    }
}

pub(crate) struct ProjectionDigest(blake3::Hasher);

impl ProjectionDigest {
    pub(crate) fn new(provider: &ProviderId, config_digest: &Digest) -> Self {
        let mut digest = blake3::Hasher::new();
        digest.update(PROJECTION_DOMAIN);
        update_text(&mut digest, provider.as_str());
        update_text(&mut digest, &config_digest.algorithm);
        update_text(&mut digest, &config_digest.value);
        Self(digest)
    }

    pub(crate) fn update(&mut self, delta: &IndexDelta) {
        update_delta_digest(&mut self.0, delta);
    }

    pub(crate) fn finish(self) -> Digest {
        Digest::from_blake3_bytes(*self.0.finalize().as_bytes())
    }
}

pub(crate) fn update_delta_digest(digest: &mut blake3::Hasher, delta: &IndexDelta) {
    digest.update(&delta.commit_seq.0.to_le_bytes());
    update_text(digest, delta.tenant.as_str());
    update_text(digest, delta.resource_id.as_str());
    digest.update(&[match delta.operation {
        DeltaOperation::Upsert => 1,
        DeltaOperation::Delete => 2,
        DeltaOperation::Noop => 3,
    }]);
    match &delta.text {
        Some(text) => {
            digest.update(&[1]);
            update_text(digest, text);
        }
        None => {
            digest.update(&[0]);
        }
    }
}

fn update_text(digest: &mut blake3::Hasher, value: &str) {
    digest.update(&(value.len() as u64).to_le_bytes());
    digest.update(value.as_bytes());
}

fn checked_add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("external projection byte count overflow"))
}

fn checked_mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("external projection byte count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}
