use super::*;

#[derive(Debug)]
pub(super) struct IndexSyncFailure {
    pub(super) index_id: IndexId,
    pub(super) generation: Generation,
    pub(super) trigger_seq: u64,
    pub(super) reason_code: String,
}

struct IndexCommitProjection {
    claims: Vec<IndexDelta>,
    resources: Vec<IndexDelta>,
    memories: Vec<IndexDelta>,
    sparse: Option<Result<sparse_generation::OnlineSparseBatch>>,
}

pub(super) fn sync_indexes(
    indexes: &Mutex<RetainedIndexHandles>,
    state: &State,
    seq: u64,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> Result<Vec<IndexSyncFailure>> {
    let has_sparse = indexes
        .lock()
        .map_err(lock_error)?
        .keys()
        .any(|(index_id, _)| index_id.as_str() == "claim-sparse");
    let projection =
        prepare_index_commit_projection(state, seq, learned_sparse_runtime, has_sparse)?;
    let indexes = indexes.lock().map_err(lock_error)?;
    apply_index_commit_projection(
        &projection,
        seq,
        learned_sparse_runtime,
        indexes
            .iter()
            .map(|((index_id, generation), index)| (index_id, *generation, index)),
    )
}

pub(in crate::engine::indexes) fn sync_index_handles<'a>(
    state: &State,
    seq: u64,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
    has_sparse: bool,
    indexes: impl IntoIterator<
        Item = (
            &'a IndexId,
            Generation,
            &'a Arc<dyn cognivium_index_api::MutableIndex>,
        ),
    >,
) -> Result<Vec<IndexSyncFailure>> {
    let projection =
        prepare_index_commit_projection(state, seq, learned_sparse_runtime, has_sparse)?;
    apply_index_commit_projection(&projection, seq, learned_sparse_runtime, indexes)
}

fn prepare_index_commit_projection(
    state: &State,
    seq: u64,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
    has_sparse: bool,
) -> Result<IndexCommitProjection> {
    let claims = claim_deltas(state, seq)?;
    let resources = resource_deltas(state, seq)?;
    let memories = memory_deltas(state, seq)?;
    let sparse = has_sparse.then(|| {
        learned_sparse_runtime
            .ok_or_else(|| {
                Error::Conflict("claim-sparse synchronization requires its model runtime".into())
            })
            .and_then(|runtime| {
                sparse_generation::project_online_commit(state, CommitSeq(seq), runtime)
            })
    });
    Ok(IndexCommitProjection {
        claims,
        resources,
        memories,
        sparse,
    })
}

fn apply_index_commit_projection<'a>(
    projection: &IndexCommitProjection,
    seq: u64,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
    indexes: impl IntoIterator<
        Item = (
            &'a IndexId,
            Generation,
            &'a Arc<dyn cognivium_index_api::MutableIndex>,
        ),
    >,
) -> Result<Vec<IndexSyncFailure>> {
    let mut failures = Vec::new();
    for (index_id, generation, index) in indexes {
        let watermark = index.watermark().delta_seq;
        if watermark == CommitSeq(seq) {
            continue;
        }
        if watermark.0.checked_add(1) != Some(seq) {
            failures.push(IndexSyncFailure {
                index_id: index_id.clone(),
                generation,
                trigger_seq: seq,
                reason_code: "INDEX_SYNC_WATERMARK_GAP".into(),
            });
            continue;
        }
        if index_id.as_str() == "claim-sparse" {
            let (batch, runtime) = match (projection.sparse.as_ref(), learned_sparse_runtime) {
                (Some(Ok(batch)), Some(runtime)) => (batch, runtime),
                (Some(Err(error)), _) => {
                    failures.push(IndexSyncFailure {
                        index_id: index_id.clone(),
                        generation,
                        trigger_seq: seq,
                        reason_code: sync_error_code(error),
                    });
                    continue;
                }
                _ => {
                    failures.push(IndexSyncFailure {
                        index_id: index_id.clone(),
                        generation,
                        trigger_seq: seq,
                        reason_code: "SPARSE_RUNTIME_UNAVAILABLE".into(),
                    });
                    continue;
                }
            };
            if let Err(error) = batch.apply(index.as_ref(), CommitSeq(seq), runtime) {
                failures.push(IndexSyncFailure {
                    index_id: index_id.clone(),
                    generation,
                    trigger_seq: seq,
                    reason_code: sync_error_code(&error),
                });
            }
            continue;
        }
        let deltas = match index_id.as_str() {
            "claim-current"
            | "claim-fulltext"
            | "claim-vector"
            | "claim-graph"
            | "claim-graph-analytics" => &projection.claims,
            "resource-current" => &projection.resources,
            "memory-fulltext" | "memory-temporal" => &projection.memories,
            other => {
                return Err(Error::Conflict(format!(
                    "index coordinator does not support logical index {other}"
                )));
            }
        };
        if let Err(error) = index.apply(deltas) {
            failures.push(IndexSyncFailure {
                index_id: index_id.clone(),
                generation,
                trigger_seq: seq,
                reason_code: error.code,
            });
        } else if let Some(stale_since) = index.stale_since() {
            failures.push(IndexSyncFailure {
                index_id: index_id.clone(),
                generation,
                trigger_seq: stale_since.0,
                reason_code: format!("GRAPH_ANALYTICS_STALE_AT_{}", stale_since.0),
            });
        }
    }
    Ok(failures)
}

fn sync_error_code(error: &Error) -> String {
    match error {
        Error::Backpressure { code, .. } | Error::CodedConflict { code, .. } => code.clone(),
        Error::DeadlineExceeded => "DEADLINE_EXCEEDED".into(),
        _ => "LEARNED_SPARSE_SYNC_FAILED".into(),
    }
}

fn claim_deltas(state: &State, seq: u64) -> Result<Vec<IndexDelta>> {
    let mut claims: Vec<_> = state
        .knowledge
        .claim_head_candidates_from(seq)
        .filter(|claim| claim.system_from == seq)
        .collect();
    claims.sort_by(|left, right| (&left.tenant_id, &left.id).cmp(&(&right.tenant_id, &right.id)));
    if claims.is_empty() {
        return Ok(vec![noop_index_delta(seq)?]);
    }
    claims
        .into_iter()
        .map(|claim| {
            let operation =
                if matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested) {
                    DeltaOperation::Upsert
                } else {
                    DeltaOperation::Delete
                };
            let mut delta = claim_index_delta(claim, seq, operation)?;
            delta.prior_vector_presence = Some(claim_vector_presence_at(
                state,
                claim,
                seq.saturating_sub(1),
            )?);
            Ok(delta)
        })
        .collect()
}

fn resource_deltas(state: &State, seq: u64) -> Result<Vec<IndexDelta>> {
    let mut resources: Vec<_> = state
        .resource
        .resources
        .values()
        .filter(|object| object.system_from == seq)
        .collect();
    resources
        .sort_by(|left, right| (&left.tenant_id, &left.id).cmp(&(&right.tenant_id, &right.id)));
    if resources.is_empty() {
        return Ok(vec![noop_index_delta(seq)?]);
    }
    resources
        .into_iter()
        .map(|object| {
            resource_index_delta(
                object,
                seq,
                if object.deleted {
                    DeltaOperation::Delete
                } else {
                    DeltaOperation::Upsert
                },
            )
        })
        .collect()
}

fn memory_deltas(state: &State, seq: u64) -> Result<Vec<IndexDelta>> {
    let mut memories: Vec<_> = state
        .resource
        .memories
        .values()
        .filter(|memory| memory.system_from == seq)
        .collect();
    memories.sort_by(|left, right| (&left.tenant_id, &left.id).cmp(&(&right.tenant_id, &right.id)));
    if memories.is_empty() {
        return Ok(vec![noop_index_delta(seq)?]);
    }
    memories
        .into_iter()
        .map(|memory| {
            memory_index_delta(
                memory,
                seq,
                if memory.deleted {
                    DeltaOperation::Delete
                } else {
                    DeltaOperation::Upsert
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use cognivium_common::{Digest, StableError};
    use cognivium_index_api::{
        CapabilitySet, ConsistencyCapability, FormatVersion, Index, IndexDescriptor, IndexQuery,
        IndexStatistics, IndexWatermark, QueryCapability,
    };
    use cognivium_types::{CandidateSet, Domain, ProviderId};

    use super::*;

    #[derive(Debug)]
    struct WatermarkIndex {
        descriptor: IndexDescriptor,
        watermark: AtomicU64,
        applies: AtomicU64,
    }

    impl WatermarkIndex {
        fn new(watermark: u64) -> Self {
            Self {
                descriptor: IndexDescriptor {
                    id: IndexId::parse("claim-current").unwrap(),
                    provider: ProviderId::parse("fixture.index").unwrap(),
                    domain: Domain::Claim,
                    capabilities: CapabilitySet {
                        queries: BTreeSet::from([QueryCapability::Exact]),
                        consistency: ConsistencyCapability::DeltaAware,
                        supports_pre_filter: false,
                        supports_delete: true,
                    },
                    format: FormatVersion { major: 1, minor: 0 },
                    generation: Generation(2),
                    config_digest: Digest::blake3(b"{}"),
                },
                watermark: AtomicU64::new(watermark),
                applies: AtomicU64::new(0),
            }
        }
    }

    impl Index for WatermarkIndex {
        fn descriptor(&self) -> &IndexDescriptor {
            &self.descriptor
        }

        fn watermark(&self) -> IndexWatermark {
            let value = CommitSeq(self.watermark.load(Ordering::Relaxed));
            IndexWatermark {
                base_seq: value,
                delta_seq: value,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            }
        }

        fn search(
            &self,
            _query: &IndexQuery,
            _budget: &mut ResourceBudget,
        ) -> cognivium_common::Result<CandidateSet> {
            Err(StableError::new("UNUSED", "fixture search is unused"))
        }

        fn statistics(&self) -> cognivium_common::Result<IndexStatistics> {
            Ok(IndexStatistics {
                entries: 0,
                bytes: 0,
                watermark: self.watermark(),
            })
        }

        fn verify(&self) -> cognivium_common::Result<()> {
            Ok(())
        }

        fn resident_memory_bytes(&self) -> cognivium_common::Result<u64> {
            Ok(0)
        }
    }

    impl MutableIndex for WatermarkIndex {
        fn apply(&self, deltas: &[IndexDelta]) -> cognivium_common::Result<IndexWatermark> {
            self.applies.fetch_add(1, Ordering::Relaxed);
            if let Some(delta) = deltas.last() {
                self.watermark.store(delta.commit_seq.0, Ordering::Relaxed);
            }
            Ok(self.watermark())
        }

        fn flush(&self) -> cognivium_common::Result<IndexWatermark> {
            Ok(self.watermark())
        }
    }

    #[test]
    fn batches_every_resource_from_one_commit_in_stable_order() {
        let mut state = State::default();
        for id in ["resource:b", "resource:a"] {
            let object = ResourceObject {
                id: id.into(),
                tenant_id: "tenant-a".into(),
                payload: ResourcePayload::Resource {
                    iri: format!("urn:{id}"),
                    types: Vec::new(),
                    scope: "test".into(),
                },
                attributes: BTreeMap::new(),
                version: 2,
                system_from: 9,
                system_to: None,
                deleted: true,
            };
            state.resource.resources.insert(id.into(), object);
        }
        let deltas = resource_deltas(&state, 9).expect("resource batch");
        assert_eq!(deltas.len(), 2);
        assert_eq!(deltas[0].resource_id.as_str(), "resource:a");
        assert_eq!(deltas[1].resource_id.as_str(), "resource:b");
        assert!(
            deltas.iter().all(|delta| delta.commit_seq == CommitSeq(9)
                && delta.operation == DeltaOperation::Delete)
        );
    }

    #[test]
    fn preadvanced_commit_is_not_applied_twice_and_gaps_fail_closed() {
        let current = Arc::new(WatermarkIndex::new(9));
        let mut handles = RetainedIndexHandles::new();
        handles.insert(
            (
                current.descriptor().id.clone(),
                current.descriptor().generation,
            ),
            current.clone(),
        );
        let failures = sync_indexes(&Mutex::new(handles), &State::default(), 9, None).unwrap();
        assert!(failures.is_empty());
        assert_eq!(current.applies.load(Ordering::Relaxed), 0);

        let gap = Arc::new(WatermarkIndex::new(7));
        let mut handles = RetainedIndexHandles::new();
        handles.insert(
            (gap.descriptor().id.clone(), gap.descriptor().generation),
            gap.clone(),
        );
        let failures = sync_indexes(&Mutex::new(handles), &State::default(), 9, None).unwrap();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].reason_code, "INDEX_SYNC_WATERMARK_GAP");
        assert_eq!(gap.applies.load(Ordering::Relaxed), 0);
    }
}
