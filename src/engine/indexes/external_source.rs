use std::collections::hash_map;

use cognivium_common::{Result as CommonResult, StableError};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    DeltaOperation, ExternalBuildProfiler, ExternalBuildProjection, ExternalBuildSourceShape,
    IndexDelta, IndexDeltaSource,
};
use cognivium_types::{CommitSeq, IndexId};

use super::{
    Claim, ClaimStatus, MemoryRecord, ResourceObject, State, claim_index_delta, memory_index_delta,
    resource_index_delta,
};

#[derive(Debug)]
enum SourceCursor<'a> {
    Claims(hash_map::Values<'a, String, Claim>),
    Resources(hash_map::Values<'a, String, ResourceObject>),
    Memories(hash_map::Values<'a, String, MemoryRecord>),
}

/// A read-lock-bound, one-record-at-a-time projection of the authoritative
/// Engine state. `new` performs the shape pass without retaining deltas; the
/// `IndexDeltaSource` implementation is the independent emission pass.
#[derive(Debug)]
pub(in crate::engine) struct EngineExternalDeltaSource<'a> {
    snapshot: CommitSeq,
    shape: ExternalBuildSourceShape,
    projection: Option<ExternalBuildProjection>,
    cursor: SourceCursor<'a>,
}

impl<'a> EngineExternalDeltaSource<'a> {
    pub(in crate::engine) fn new(
        state: &'a State,
        index_id: &IndexId,
        mut profiler: Option<Box<dyn ExternalBuildProfiler>>,
    ) -> CommonResult<Self> {
        let snapshot = CommitSeq(state.commit_seq);
        let (shape, cursor) = match index_id.as_str() {
            "claim-current"
            | "claim-fulltext"
            | "claim-vector"
            | "claim-graph"
            | "claim-graph-analytics" => (
                claim_shape(state, snapshot, profiler.as_deref_mut())?,
                SourceCursor::Claims(state.knowledge.claims.values()),
            ),
            "resource-current" => (
                resource_shape(state, snapshot, profiler.as_deref_mut())?,
                SourceCursor::Resources(state.resource.resources.values()),
            ),
            "memory-fulltext" | "memory-temporal" => (
                memory_shape(state, snapshot, profiler.as_deref_mut())?,
                SourceCursor::Memories(state.resource.memories.values()),
            ),
            _ => {
                return Err(contract(
                    "logical index has no authoritative external projection",
                ));
            }
        };
        let projection = profiler
            .map(|profiler| profiler.finish(shape))
            .transpose()?;
        Ok(Self {
            snapshot,
            shape,
            projection,
            cursor,
        })
    }
}

impl IndexDeltaSource for EngineExternalDeltaSource<'_> {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.projection.as_ref()
    }

    fn next(&mut self) -> CommonResult<Option<IndexDelta>> {
        match &mut self.cursor {
            SourceCursor::Claims(claims) => {
                for claim in claims {
                    if live_claim(claim) {
                        return claim_index_delta(claim, self.snapshot.0, DeltaOperation::Upsert)
                            .map(Some)
                            .map_err(engine_error);
                    }
                }
                Ok(None)
            }
            SourceCursor::Resources(resources) => {
                for resource in resources {
                    if !resource.deleted {
                        return resource_index_delta(
                            resource,
                            self.snapshot.0,
                            DeltaOperation::Upsert,
                        )
                        .map(Some)
                        .map_err(engine_error);
                    }
                }
                Ok(None)
            }
            SourceCursor::Memories(memories) => {
                for memory in memories {
                    if !memory.deleted {
                        return memory_index_delta(memory, self.snapshot.0, DeltaOperation::Upsert)
                            .map(Some)
                            .map_err(engine_error);
                    }
                }
                Ok(None)
            }
        }
    }
}

fn claim_shape(
    state: &State,
    snapshot: CommitSeq,
    profiler: Option<&mut (dyn ExternalBuildProfiler + '_)>,
) -> CommonResult<ExternalBuildSourceShape> {
    shape(
        snapshot,
        state
            .knowledge
            .claims
            .values()
            .filter(|claim| live_claim(claim))
            .map(|claim| {
                claim_index_delta(claim, snapshot.0, DeltaOperation::Upsert).map_err(engine_error)
            }),
        profiler,
    )
}

fn resource_shape(
    state: &State,
    snapshot: CommitSeq,
    profiler: Option<&mut (dyn ExternalBuildProfiler + '_)>,
) -> CommonResult<ExternalBuildSourceShape> {
    shape(
        snapshot,
        state
            .resource
            .resources
            .values()
            .filter(|resource| !resource.deleted)
            .map(|resource| {
                resource_index_delta(resource, snapshot.0, DeltaOperation::Upsert)
                    .map_err(engine_error)
            }),
        profiler,
    )
}

fn memory_shape(
    state: &State,
    snapshot: CommitSeq,
    profiler: Option<&mut (dyn ExternalBuildProfiler + '_)>,
) -> CommonResult<ExternalBuildSourceShape> {
    shape(
        snapshot,
        state
            .resource
            .memories
            .values()
            .filter(|memory| !memory.deleted)
            .map(|memory| {
                memory_index_delta(memory, snapshot.0, DeltaOperation::Upsert).map_err(engine_error)
            }),
        profiler,
    )
}

fn shape(
    snapshot: CommitSeq,
    deltas: impl Iterator<Item = CommonResult<IndexDelta>>,
    mut profiler: Option<&mut (dyn ExternalBuildProfiler + '_)>,
) -> CommonResult<ExternalBuildSourceShape> {
    let mut maximum_records = 0_u64;
    let mut maximum_input_bytes = 0_u64;
    let mut maximum_record_bytes = 0_u64;
    let mut maximum_text_bytes = 0_u64;
    for delta in deltas {
        let delta = delta?;
        if let Some(profiler) = profiler.as_deref_mut() {
            profiler.observe(&delta)?;
        }
        maximum_records = maximum_records
            .checked_add(1)
            .ok_or_else(|| limit("external source record count overflow"))?;
        let record_bytes = index_delta_memory_bytes(&delta)?;
        maximum_record_bytes = maximum_record_bytes.max(record_bytes);
        maximum_text_bytes = maximum_text_bytes.max(
            delta
                .text
                .as_ref()
                .map_or(0, |text| u64::try_from(text.len()).unwrap_or(u64::MAX)),
        );
        maximum_input_bytes = maximum_input_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| limit("external source byte count overflow"))?;
    }
    ExternalBuildSourceShape {
        snapshot,
        maximum_records,
        maximum_input_bytes,
        maximum_record_bytes,
        maximum_text_bytes,
    }
    .validate()
}

fn live_claim(claim: &Claim) -> bool {
    matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested)
}

fn engine_error(error: crate::Error) -> StableError {
    StableError::new("INDEX_EXTERNAL_SOURCE", error.to_string())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_EXTERNAL_SOURCE_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_EXTERNAL_SOURCE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_index_api::IndexDeltaSource;
    use cognivium_types::IndexId;

    use super::*;

    #[test]
    fn empty_state_has_exact_zero_shape_and_no_synthetic_noop() {
        let state = State {
            commit_seq: 17,
            ..State::default()
        };
        let mut source =
            EngineExternalDeltaSource::new(&state, &IndexId::parse("claim-vector").unwrap(), None)
                .unwrap();
        assert_eq!(source.shape().snapshot, CommitSeq(17));
        assert_eq!(source.shape().maximum_records, 0);
        assert_eq!(source.shape().maximum_input_bytes, 0);
        assert!(source.next().unwrap().is_none());
    }
}
