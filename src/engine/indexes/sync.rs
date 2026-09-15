use super::*;

#[derive(Debug)]
pub(super) struct IndexSyncFailure {
    pub(super) index_id: IndexId,
    pub(super) generation: Generation,
    pub(super) reason_code: String,
}

pub(super) fn sync_indexes(
    indexes: &Mutex<RetainedIndexHandles>,
    state: &State,
    seq: u64,
) -> Result<Vec<IndexSyncFailure>> {
    let claims = claim_deltas(state, seq)?;
    let resources = resource_deltas(state, seq)?;
    let memories = memory_deltas(state, seq)?;
    let indexes = indexes.lock().map_err(lock_error)?;
    let mut failures = Vec::new();
    for ((index_id, generation), index) in indexes.iter() {
        let deltas = match index_id.as_str() {
            "claim-current"
            | "claim-fulltext"
            | "claim-vector"
            | "claim-graph"
            | "claim-graph-analytics" => &claims,
            "resource-current" => &resources,
            "memory-fulltext" | "memory-temporal" => &memories,
            other => {
                return Err(Error::Conflict(format!(
                    "index coordinator does not support logical index {other}"
                )));
            }
        };
        if let Err(error) = index.apply(deltas) {
            failures.push(IndexSyncFailure {
                index_id: index_id.clone(),
                generation: *generation,
                reason_code: error.code,
            });
        } else if let Some(stale_since) = index.stale_since() {
            failures.push(IndexSyncFailure {
                index_id: index_id.clone(),
                generation: *generation,
                reason_code: format!("GRAPH_ANALYTICS_STALE_AT_{}", stale_since.0),
            });
        }
    }
    Ok(failures)
}

fn claim_deltas(state: &State, seq: u64) -> Result<Vec<IndexDelta>> {
    let mut claims: Vec<_> = state
        .knowledge
        .claims
        .values()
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
                &claim.id,
                seq.saturating_sub(1),
            ));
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
    use super::*;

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
}
