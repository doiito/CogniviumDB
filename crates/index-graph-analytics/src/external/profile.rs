use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{
    ALLOCATION_OVERHEAD_V1, BTREE_ENTRY_OVERHEAD_V1, IndexMemoryEstimate, index_delta_memory_bytes,
};
use cognivium_index_api::{
    DeltaOperation, ExternalBuildProfiler, ExternalBuildProjection, ExternalBuildSourceShape,
    IndexDelta,
};
use cognivium_types::ProviderId;

use crate::config::AnalyticsConfig;
use crate::model::prepare;

const PROJECTION_DOMAIN: &[u8] = b"cognivium.graph-analytics.external-projection.v2\0";
const RUN_RECORD_OVERHEAD: u64 = 96;
const ORDINAL_RECORD_BYTES: u64 = 64;
const MAX_ID_BYTES: u64 = 4_096;
const MAX_RELATIONSHIP_BYTES: u64 = 4_096;
const PROFILER_FIXED_BYTES: u64 = 32 * 1024;
const PRIMARY_RECORD_OWNERSHIP_BYTES: u64 = 200;

/// Constant-retained-space proof pass. It deliberately does not count
/// distinct vertices: two endpoints per accepted source record is the safe
/// upper bound used by planning.
#[derive(Debug)]
pub(crate) struct GraphAnalyticsProfiler {
    provider: ProviderId,
    config_digest: Digest,
    valid_at: i64,
    relationship_types: std::collections::BTreeSet<String>,
    max_edges: u64,
    source_records: u64,
    source_bytes: u64,
    source_tenant_bytes: u64,
    source_resource_id_bytes: u64,
    maximum_tenant_bytes: u32,
    maximum_resource_id_bytes: u32,
    accepted_records: u64,
    endpoint_records: u64,
    primary_payload_bytes: u64,
    primary_record_bytes: u64,
    primary_batch_memory_bytes: u64,
    auxiliary_records: u64,
    auxiliary_payload_bytes: u64,
    auxiliary_record_bytes: u64,
    digest: ProjectionDigest,
}

impl GraphAnalyticsProfiler {
    pub(crate) fn new(
        provider: ProviderId,
        config_digest: Digest,
        config: AnalyticsConfig,
    ) -> Self {
        let digest = ProjectionDigest::new(&provider, &config_digest);
        Self {
            provider,
            config_digest,
            valid_at: config.valid_at,
            relationship_types: config.relationship_types,
            max_edges: config.max_edges,
            source_records: 0,
            source_bytes: 0,
            source_tenant_bytes: 0,
            source_resource_id_bytes: 0,
            maximum_tenant_bytes: 0,
            maximum_resource_id_bytes: 0,
            accepted_records: 0,
            endpoint_records: 0,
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
        let Some(document) = prepare(delta)? else {
            return Ok(());
        };
        if document.valid_from > self.valid_at
            || document
                .valid_to
                .is_some_and(|valid_to| self.valid_at >= valid_to)
            || (!self.relationship_types.is_empty()
                && !self
                    .relationship_types
                    .contains(&document.relationship_type))
        {
            return Ok(());
        }
        self.accepted_records = add(self.accepted_records, 1)?;
        if self.accepted_records > self.max_edges {
            return Err(limit("eligible edge count exceeds max_edges"));
        }

        let tenant = to_u64(document.tenant.len())?;
        let source = to_u64(document.source.len())?;
        let claim = to_u64(delta.resource_id.as_str().len())?;
        let relationship = to_u64(document.relationship_type.len())?;
        let destination = document
            .destination
            .as_deref()
            .map(str::len)
            .map(to_u64)
            .transpose()?
            .unwrap_or(0);
        let endpoint_count = if destination == 0 { 1 } else { 2 };
        self.endpoint_records = add(self.endpoint_records, endpoint_count)?;

        let endpoint_source = record_bytes(&[tenant, source])?;
        let endpoint_destination = if destination == 0 {
            0
        } else {
            record_bytes(&[tenant, destination])?
        };
        let edge = record_bytes(&[tenant, source, destination, claim, relationship])?;
        let primary_batch = add(add(endpoint_source, endpoint_destination)?, edge)?;
        let primary_records = add(endpoint_count, 1)?;
        self.primary_payload_bytes = add(self.primary_payload_bytes, primary_batch)?;
        self.primary_record_bytes = self
            .primary_record_bytes
            .max(endpoint_source.max(endpoint_destination).max(edge));
        let delta_bytes = index_delta_memory_bytes(delta)?;
        let owned_copy = mul(primary_batch, 2)?;
        self.primary_batch_memory_bytes = self.primary_batch_memory_bytes.max(add(
            add(owned_copy, delta_bytes)?,
            mul(primary_records, PRIMARY_RECORD_OWNERSHIP_BYTES)?,
        )?);

        // Four derived stream slots per accepted source preserve an explicit
        // accepted-record upper bound in the provider-neutral projection.
        // Destination-less records consume only the vertex branch at build
        // time, but reserving their unused slots keeps planning conservative.
        let edge_streams = 4;
        self.auxiliary_records = add(self.auxiliary_records, edge_streams)?;
        let joined = add(edge, ORDINAL_RECORD_BYTES)?;
        self.auxiliary_payload_bytes =
            add(self.auxiliary_payload_bytes, mul(joined, edge_streams)?)?;
        self.auxiliary_record_bytes = self.auxiliary_record_bytes.max(joined);
        self.digest.update_expansion(primary_records, edge_streams);
        Ok(())
    }
}

#[derive(Debug)]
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

    pub(crate) fn update_delta(&mut self, delta: &IndexDelta) {
        update_delta_digest(&mut self.0, delta);
    }

    pub(crate) fn update_expansion(&mut self, primary_records: u64, auxiliary_records: u64) {
        update_u64(&mut self.0, primary_records);
        update_u64(&mut self.0, auxiliary_records);
    }

    pub(crate) fn finish(self) -> Digest {
        Digest::from_blake3_bytes(*self.0.finalize().as_bytes())
    }
}

impl ExternalBuildProfiler for GraphAnalyticsProfiler {
    fn memory_bound(&self) -> Result<IndexMemoryEstimate> {
        let maximum_edge = record_bytes(&[
            MAX_ID_BYTES,
            MAX_ID_BYTES,
            MAX_ID_BYTES,
            MAX_ID_BYTES,
            MAX_RELATIONSHIP_BYTES,
        ])?;
        let filter_memory = self
            .relationship_types
            .iter()
            .try_fold(0_u64, |total, value| {
                add(
                    total,
                    add(
                        add(value.len() as u64, ALLOCATION_OVERHEAD_V1)?,
                        BTREE_ENTRY_OVERHEAD_V1,
                    )?,
                )
            })?;
        IndexMemoryEstimate::new(
            add(
                add(PROFILER_FIXED_BYTES, mul(maximum_edge, 3)?)?,
                filter_memory,
            )?,
            0,
        )
    }

    fn observe(&mut self, delta: &IndexDelta) -> Result<()> {
        self.source_records = add(self.source_records, 1)?;
        let delta_bytes = index_delta_memory_bytes(delta)?;
        self.source_bytes = add(self.source_bytes, delta_bytes)?;
        let tenant_bytes = u32::try_from(delta.tenant.as_str().len())
            .map_err(|_| limit("external tenant length exceeds u32"))?;
        let resource_id_bytes = u32::try_from(delta.resource_id.as_str().len())
            .map_err(|_| limit("external resource ID length exceeds u32"))?;
        self.source_tenant_bytes = add(self.source_tenant_bytes, u64::from(tenant_bytes))?;
        self.source_resource_id_bytes =
            add(self.source_resource_id_bytes, u64::from(resource_id_bytes))?;
        self.maximum_tenant_bytes = self.maximum_tenant_bytes.max(tenant_bytes);
        self.maximum_resource_id_bytes = self.maximum_resource_id_bytes.max(resource_id_bytes);
        self.digest.update_delta(delta);
        if delta.operation == DeltaOperation::Upsert {
            self.observe_upsert(delta)?;
        }
        Ok(())
    }

    fn finish(
        self: Box<Self>,
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildProjection> {
        if self.source_records != source.maximum_records
            || self.source_bytes != source.maximum_input_bytes
        {
            return Err(contract("authority source changed during graph profile"));
        }
        let maximum_primary_records = add(self.endpoint_records, self.accepted_records)?;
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
            maximum_primary_records,
            maximum_primary_payload_bytes: self.primary_payload_bytes,
            maximum_primary_record_bytes: self.primary_record_bytes,
            maximum_primary_batch_memory_bytes: self.primary_batch_memory_bytes,
            maximum_auxiliary_records: self.auxiliary_records,
            maximum_auxiliary_payload_bytes: self.auxiliary_payload_bytes,
            maximum_auxiliary_record_bytes: self.auxiliary_record_bytes,
            projection_digest: self.digest.finish(),
        };
        projection.validate(source)?;
        Ok(projection)
    }
}

fn record_bytes(fields: &[u64]) -> Result<u64> {
    fields.iter().copied().try_fold(RUN_RECORD_OVERHEAD, add)
}

fn update_delta_digest(digest: &mut blake3::Hasher, delta: &IndexDelta) {
    update_u64(digest, delta.commit_seq.0);
    update_text(digest, delta.tenant.as_str());
    update_text(digest, delta.resource_id.as_str());
    digest.update(&[match delta.operation {
        DeltaOperation::Upsert => 1,
        DeltaOperation::Delete => 2,
        DeltaOperation::Noop => 3,
    }]);
    if let Some(graph) = &delta.graph {
        digest.update(&[1]);
        update_text(digest, graph.source.as_str());
        match &graph.destination {
            Some(destination) => {
                digest.update(&[1]);
                update_text(digest, destination.as_str());
            }
            None => {
                digest.update(&[0]);
            }
        }
        update_text(digest, &graph.relationship_type);
        digest.update(&graph.valid_from.to_le_bytes());
        match graph.valid_to {
            Some(valid_to) => {
                digest.update(&[1]);
                digest.update(&valid_to.to_le_bytes());
            }
            None => {
                digest.update(&[0]);
            }
        }
    } else {
        digest.update(&[0]);
    }
}

fn update_text(digest: &mut blake3::Hasher, value: &str) {
    update_u64(digest, value.len() as u64);
    digest.update(value.as_bytes());
}

fn update_u64(digest: &mut blake3::Hasher, value: u64) {
    digest.update(&value.to_le_bytes());
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("graph record length exceeds u64"))
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph external profile byte count overflow"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph external profile byte count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cognivium_index_api::{GraphEdgeDelta, IndexDelta};
    use cognivium_types::{CommitSeq, ResourceId, TenantId};

    use super::*;

    fn edge(destination: Option<&str>) -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(7),
            tenant: TenantId::parse("tenant-a").unwrap(),
            resource_id: ResourceId::parse("claim-1").unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: Some(GraphEdgeDelta {
                source: ResourceId::parse("source").unwrap(),
                destination: destination.map(|value| ResourceId::parse(value).unwrap()),
                relationship_type: "rel".into(),
                valid_from: 0,
                valid_to: None,
            }),
        }
    }

    fn finish(values: &[IndexDelta]) -> ExternalBuildProjection {
        let provider = ProviderId::parse("builtin.graph.analytics.paged").unwrap();
        let digest = Digest::blake3(b"config");
        let mut profiler =
            GraphAnalyticsProfiler::new(provider, digest, AnalyticsConfig::default());
        let mut source_bytes = 0;
        let mut maximum_record_bytes = 0;
        for value in values {
            let bytes = index_delta_memory_bytes(value).unwrap();
            source_bytes += bytes;
            maximum_record_bytes = maximum_record_bytes.max(bytes);
            profiler.observe(value).unwrap();
        }
        Box::new(profiler)
            .finish(ExternalBuildSourceShape {
                snapshot: CommitSeq(7),
                maximum_records: values.len() as u64,
                maximum_input_bytes: source_bytes,
                maximum_record_bytes,
                maximum_text_bytes: 0,
            })
            .unwrap()
    }

    #[test]
    fn profile_uses_endpoint_upper_bounds_without_distinct_state() {
        let projection = finish(&[edge(Some("destination")), edge(None)]);
        assert_eq!(projection.maximum_primary_records, 5);
        assert_eq!(projection.maximum_auxiliary_records, 8);
        assert!(projection.maximum_primary_payload_bytes > 0);
        assert!(projection.maximum_primary_batch_memory_bytes > 0);
    }

    #[test]
    fn profile_is_source_order_and_content_bound() {
        let first = finish(&[edge(Some("destination")), edge(None)]);
        let second = finish(&[edge(None), edge(Some("destination"))]);
        assert_ne!(first.projection_digest, second.projection_digest);
    }

    #[test]
    fn empty_profile_is_valid_and_constant_space() {
        let projection = finish(&[]);
        assert_eq!(projection.maximum_primary_records, 0);
        assert_eq!(projection.maximum_auxiliary_records, 0);
        let profiler = GraphAnalyticsProfiler::new(
            ProviderId::parse("builtin.graph.analytics.paged").unwrap(),
            Digest::blake3(b"config"),
            AnalyticsConfig::default(),
        );
        assert!(profiler.memory_bound().unwrap().peak_bytes < 128 * 1024);
    }
}
