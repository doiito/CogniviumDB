use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactBuildWorkspace, DeltaOperation, ExternalBuildPlan, IndexDelta, IndexDeltaSource,
    ScratchArtifact, TrackedArtifactBuildWorkspace,
};

use super::profile::ProjectionDigest;
use super::record::{RecordKind, RunRecord};
use super::run::{RunEmitter, RunSpec, RunSummary};
use crate::model::prepare;
use crate::paged::PagedAnalyticsConfig;

const RECORD_OWNER_AND_SORT_BYTES: u64 = 200;

#[derive(Debug, Clone)]
pub(crate) struct SpillRun {
    pub(crate) artifact: ScratchArtifact,
    pub(crate) summary: RunSummary,
}

#[derive(Debug)]
pub(crate) struct SpillResult {
    pub(crate) runs: Vec<SpillRun>,
    pub(crate) source_records: u64,
    pub(crate) source_bytes: u64,
    pub(crate) accepted_source_records: u64,
    pub(crate) primary_records: u64,
    pub(crate) primary_payload_bytes: u64,
    pub(crate) projection_digest: Option<Digest>,
}

pub(crate) fn spill_chunks(
    source: &mut dyn IndexDeltaSource,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    config: &PagedAnalyticsConfig,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    deadline: Option<Deadline>,
) -> Result<SpillResult> {
    let shape = source.shape().validate()?;
    let plan = plan.validate(shape)?;
    let spec = spec.validate()?;
    if spec.snapshot != shape.snapshot {
        return Err(contract("graph source and run snapshot differ"));
    }
    let projection = source.projection().cloned();
    if let Some(projection) = &projection {
        projection.validate(shape)?;
    }
    let mut digest = projection
        .as_ref()
        .map(|value| ProjectionDigest::new(&value.provider, &value.config_digest));
    let mut chunk = Vec::new();
    let mut chunk_bytes = 0_u64;
    let mut runs = Vec::new();
    let mut source_records = 0_u64;
    let mut source_bytes = 0_u64;
    let mut accepted_source_records = 0_u64;
    let mut primary_records = 0_u64;
    let mut primary_payload_bytes = 0_u64;
    let mut previous_commit = None;

    loop {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let Some(delta) = source.next()? else {
            break;
        };
        if delta.commit_seq > shape.snapshot
            || previous_commit.is_some_and(|previous| delta.commit_seq < previous)
        {
            return Err(corrupt("graph external source watermark is invalid"));
        }
        let delta_bytes = index_delta_memory_bytes(&delta)?;
        source_records = add(source_records, 1)?;
        source_bytes = add(source_bytes, delta_bytes)?;
        if source_records > shape.maximum_records
            || source_bytes > shape.maximum_input_bytes
            || delta_bytes > shape.maximum_record_bytes
        {
            return Err(limit("graph external source exceeds frozen shape"));
        }
        previous_commit = Some(delta.commit_seq);
        if let Some(digest) = &mut digest {
            digest.update_delta(&delta);
        }
        let expanded = expand(&delta, config)?;
        if expanded.accepted {
            accepted_source_records = add(accepted_source_records, 1)?;
            if accepted_source_records > config.analytics.max_edges {
                return Err(limit("eligible graph records exceed max_edges"));
            }
            if let Some(digest) = &mut digest {
                digest.update_expansion(expanded.profile_primary_records, 4);
            }
        }
        if expanded.records.is_empty() {
            continue;
        }
        let encoded = expanded.records.iter().try_fold(0_u64, |total, record| {
            add(total, record.encoded_bytes()? as u64)
        })?;
        let records = expanded.records.len() as u64;
        let charge = add(
            add(mul(encoded, 2)?, delta_bytes)?,
            mul(records, RECORD_OWNER_AND_SORT_BYTES)?,
        )?;
        if charge > plan.run_memory_bytes {
            return Err(limit("one graph source expansion exceeds run memory"));
        }
        if !chunk.is_empty()
            && chunk_bytes
                .checked_add(charge)
                .is_none_or(|value| value > plan.run_memory_bytes)
        {
            spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
            chunk_bytes = 0;
        }
        chunk_bytes = add(chunk_bytes, charge)?;
        primary_records = add(primary_records, records)?;
        primary_payload_bytes = add(primary_payload_bytes, encoded)?;
        chunk.extend(expanded.records);
    }
    if !chunk.is_empty() {
        spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
    }
    if let Some(deadline) = deadline {
        deadline.check()?;
    }
    if source_records != shape.maximum_records || source_bytes != shape.maximum_input_bytes {
        return Err(contract("graph source ended before its frozen shape"));
    }
    let projection_digest = digest.map(ProjectionDigest::finish);
    if let Some(projection) = &projection
        && (projection_digest.as_ref() != Some(&projection.projection_digest)
            || primary_records > projection.maximum_primary_records
            || primary_payload_bytes > projection.maximum_primary_payload_bytes)
    {
        return Err(contract("graph expansion changed after authority profile"));
    }
    Ok(SpillResult {
        runs,
        source_records,
        source_bytes,
        accepted_source_records,
        primary_records,
        primary_payload_bytes,
        projection_digest,
    })
}

struct ExpandedRecords {
    accepted: bool,
    profile_primary_records: u64,
    records: Vec<RunRecord>,
}

fn expand(delta: &IndexDelta, config: &PagedAnalyticsConfig) -> Result<ExpandedRecords> {
    if delta.operation != DeltaOperation::Upsert {
        return Ok(ExpandedRecords {
            accepted: false,
            profile_primary_records: 0,
            records: Vec::new(),
        });
    }
    let document = prepare(delta)?
        .ok_or_else(|| contract("graph upsert unexpectedly produced no validated document"))?;
    if document.valid_from > config.analytics.valid_at
        || document
            .valid_to
            .is_some_and(|valid_to| config.analytics.valid_at >= valid_to)
        || (!config.analytics.relationship_types.is_empty()
            && !config
                .analytics
                .relationship_types
                .contains(&document.relationship_type))
    {
        return Ok(ExpandedRecords {
            accepted: false,
            profile_primary_records: 0,
            records: Vec::new(),
        });
    }
    let mut records = Vec::with_capacity(3);
    records.push(RunRecord::endpoint(&document.tenant, &document.source)?);
    if let Some(destination) = &document.destination {
        records.push(RunRecord::endpoint(&document.tenant, destination)?);
        records.push(RunRecord::edge(
            RecordKind::EdgeBySource,
            &document.tenant,
            &document.source,
            destination,
            delta.resource_id.as_str(),
            &document.relationship_type,
        )?);
    }
    Ok(ExpandedRecords {
        accepted: true,
        profile_primary_records: if document.destination.is_some() { 3 } else { 2 },
        records,
    })
}

pub(crate) fn spill_chunk(
    chunk: &mut Vec<RunRecord>,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    runs: &mut Vec<SpillRun>,
) -> Result<()> {
    if runs.len() >= plan.maximum_runs as usize {
        return Err(limit("graph external build exceeds initial run count"));
    }
    chunk.sort_unstable();
    for pair in chunk.windows(2) {
        if pair[0] == pair[1] && pair[0].kind() != RecordKind::Endpoint {
            return Err(corrupt("graph source contains duplicate claim identity"));
        }
    }
    // A single spill run may bypass merge_runs, so endpoint set semantics
    // must already hold at the chunk boundary. Non-endpoint duplicates were
    // rejected above and therefore cannot be silently collapsed here.
    chunk.dedup();
    let records = std::mem::take(chunk);
    let mut emitter = RunEmitter::from_records(spec, records)?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| contract("graph run emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes {
        return Err(contract("graph run bytes differ from workspace receipt"));
    }
    runs.push(SpillRun { artifact, summary });
    Ok(())
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph external chunk byte count overflow"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph external chunk byte count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

    use cognivium_index_api::memory::IndexMemoryEstimate;
    use cognivium_index_api::{
        ArtifactFile, ArtifactFileEmitter, ExternalBuildProfiler, ExternalBuildProjection,
        ExternalBuildSourceShape, GraphEdgeDelta, ScratchId,
    };
    use cognivium_types::{CommitSeq, ProviderId, ResourceId, TenantId};
    use std::time::Duration;

    use super::super::profile::GraphAnalyticsProfiler;
    use super::super::run::RunReader;
    use super::*;

    #[derive(Debug)]
    struct VecSource {
        shape: ExternalBuildSourceShape,
        projection: Option<ExternalBuildProjection>,
        values: std::vec::IntoIter<IndexDelta>,
    }

    impl IndexDeltaSource for VecSource {
        fn shape(&self) -> ExternalBuildSourceShape {
            self.shape
        }

        fn projection(&self) -> Option<&ExternalBuildProjection> {
            self.projection.as_ref()
        }

        fn next(&mut self) -> Result<Option<IndexDelta>> {
            Ok(self.values.next())
        }
    }

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl cognivium_index_api::ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct MemoryWorkspace {
        next: u64,
        scratch: BTreeMap<ScratchId, Vec<u8>>,
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            self.next += 1;
            let id = ScratchId::from_workspace(self.next);
            self.scratch.insert(id, bytes.clone());
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(Bytes(bytes)),
            })
        }

        fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
            let bytes = self
                .scratch
                .get(&id)
                .ok_or_else(|| contract("missing test scratch"))?;
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(bytes),
                source: Arc::new(Bytes(bytes.clone())),
            })
        }

        fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
            self.scratch
                .remove(&id)
                .map(|_| ())
                .ok_or_else(|| contract("missing test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside chunk test"))
        }
    }

    fn delta(index: u64, source: &str, destination: Option<&str>) -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(9),
            tenant: TenantId::parse("tenant").unwrap(),
            resource_id: ResourceId::parse(format!("claim-{index:04}")).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: Some(GraphEdgeDelta {
                source: ResourceId::parse(source).unwrap(),
                destination: destination.map(|value| ResourceId::parse(value).unwrap()),
                relationship_type: "rel".into(),
                valid_from: 0,
                valid_to: None,
            }),
        }
    }

    fn shape(values: &[IndexDelta]) -> ExternalBuildSourceShape {
        let bytes = values
            .iter()
            .map(index_delta_memory_bytes)
            .collect::<Result<Vec<_>>>()
            .unwrap();
        ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: values.len() as u64,
            maximum_input_bytes: bytes.iter().sum(),
            maximum_record_bytes: bytes.into_iter().max().unwrap_or(0),
            maximum_text_bytes: 0,
        }
    }

    fn plan(shape: ExternalBuildSourceShape, run_memory_bytes: u64) -> ExternalBuildPlan {
        ExternalBuildPlan {
            memory: IndexMemoryEstimate::new(run_memory_bytes * 3, 0).unwrap(),
            run_memory_bytes,
            maximum_scratch_bytes: 64 * 1024 * 1024,
            maximum_workspace_bytes: 96 * 1024 * 1024,
            maximum_scratch_entries: 64,
            maximum_final_bytes: 32 * 1024 * 1024,
            final_file_count: 6,
            fan_in: 2,
            maximum_runs: 32,
            maximum_merge_passes: 16,
        }
        .validate(shape)
        .unwrap()
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(9), b"config").unwrap()
    }

    #[test]
    fn chunks_are_bounded_sorted_and_reopenable() {
        let values = (0..100)
            .rev()
            .map(|index| delta(index, &format!("v-{index:04}"), Some("shared")))
            .collect::<Vec<_>>();
        let source_shape = shape(&values);
        let plan = plan(source_shape, 8 * 1024);
        let mut source = VecSource {
            shape: source_shape,
            projection: None,
            values: values.into_iter(),
        };
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let spilled = spill_chunks(
            &mut source,
            &mut workspace,
            &PagedAnalyticsConfig::default(),
            spec(),
            plan,
            None,
        )
        .unwrap();
        assert!(spilled.runs.len() > 1);
        assert_eq!(spilled.source_records, 100);
        assert_eq!(spilled.source_bytes, source_shape.maximum_input_bytes);
        assert_eq!(spilled.accepted_source_records, 100);
        assert_eq!(spilled.primary_records, 300);
        assert!(spilled.primary_payload_bytes > 0);
        assert!(spilled.projection_digest.is_none());
        for run in spilled.runs {
            let artifact = workspace.open_scratch(run.artifact.id).unwrap();
            let mut reader = RunReader::open(artifact.source, spec(), &run.summary).unwrap();
            let mut previous = None;
            while let Some(record) = reader.next_record().unwrap() {
                if let Some(previous) = previous {
                    assert!(previous <= record);
                }
                previous = Some(record);
            }
        }
    }

    #[test]
    fn profiled_digest_matches_but_source_mutation_fails() {
        let values = vec![delta(1, "a", Some("b")), delta(2, "b", None)];
        let source_shape = shape(&values);
        let provider = ProviderId::parse("builtin.graph.analytics.paged").unwrap();
        let config_digest = Digest::blake3(b"config");
        let mut profiler = GraphAnalyticsProfiler::new(
            provider,
            config_digest,
            crate::config::AnalyticsConfig::default(),
        );
        for value in &values {
            profiler.observe(value).unwrap();
        }
        let projection = Box::new(profiler).finish(source_shape).unwrap();
        let plan = plan(source_shape, 8 * 1024);
        let mut source = VecSource {
            shape: source_shape,
            projection: Some(projection.clone()),
            values: values.clone().into_iter(),
        };
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let spilled = spill_chunks(
            &mut source,
            &mut workspace,
            &PagedAnalyticsConfig::default(),
            spec(),
            plan,
            None,
        )
        .unwrap();
        assert_eq!(
            spilled.projection_digest,
            Some(projection.projection_digest.clone())
        );

        let mut changed = values;
        changed[0].graph.as_mut().unwrap().relationship_type = "changed".into();
        let mut source = VecSource {
            shape: source_shape,
            projection: Some(projection),
            values: changed.into_iter(),
        };
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        assert!(
            spill_chunks(
                &mut source,
                &mut workspace,
                &PagedAnalyticsConfig::default(),
                spec(),
                plan,
                None,
            )
            .is_err()
        );
    }

    #[test]
    fn expired_deadline_rejects_before_reading_the_source() {
        let values = vec![delta(1, "a", Some("b"))];
        let source_shape = shape(&values);
        let plan = plan(source_shape, 8 * 1024);
        let mut source = VecSource {
            shape: source_shape,
            projection: None,
            values: values.into_iter(),
        };
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let error = spill_chunks(
            &mut source,
            &mut workspace,
            &PagedAnalyticsConfig::default(),
            spec(),
            plan,
            Some(Deadline::after(Duration::ZERO)),
        )
        .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert_eq!(source.values.len(), 1);
        assert!(!workspace.has_scratch());
    }
}
