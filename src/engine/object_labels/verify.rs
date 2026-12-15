//! Full reachable current roots, streamed with fixed DFS ownership. Historical
//! roots need not remain materialized after a future governed node GC.
use super::*;

pub(in crate::engine) fn verify_roots(
    storage: &LocalStorage,
    state: &State,
    memory: &SharedMemoryBudget,
    deadline: Option<Deadline>,
) -> Result<u64> {
    if !state.object_policies.has_labels() {
        return Ok(0);
    }
    let _ownership = reserve(memory)?;
    let snapshot = storage
        .snapshot(CommitSeq(state.commit_seq))
        .map_err(storage_error)?;
    let source = cognivium_authenticated_map_storage::SnapshotNodeSource::new(
        snapshot.as_ref(),
        CommitSeq(state.commit_seq),
        None,
    );
    // One label transaction inserts at most one leaf and advances the tenant
    // security generation once. These bounds follow verified durable history;
    // no legitimate large tree is rejected by an arbitrary small sample cap.
    let nodes = state
        .commit_seq
        .checked_mul(2)
        .ok_or_else(|| corrupt_message("security verification work bound overflows"))?;
    let bytes = nodes
        .checked_mul(cognivium_authenticated_map::MAXIMUM_NODE_BYTES as u64)
        .ok_or_else(|| corrupt_message("security verification I/O bound overflows"))?;
    let mut work = ResourceBudget::new(
        usize::try_from(nodes)
            .map_err(|_| corrupt_message("security verification work exceeds address space"))?,
        bytes,
        deadline.unwrap_or(Deadline::unbounded()),
    );
    let mut leaves = 0_u64;
    state
        .object_policies
        .visit_security(&mut |tenant, security| {
            let mut error = None;
            let result = cognivium_authenticated_map::visit_tree(
                security.labels_root(),
                &source,
                memory,
                &mut work,
                &mut |key, raw| {
                    let result = (|| {
                        let json = cognivium_strict_json::parse_strict_json(
                            raw,
                            cognivium_authenticated_map::MAXIMUM_VALUE_BYTES,
                            4,
                            128,
                        )
                        .map_err(|_| corrupt_message("security label leaf JSON is invalid"))?;
                        let value: StoredObjectLabels =
                            serde_json::from_value(json).map_err(|_| {
                                corrupt_message("security label leaf fields are invalid")
                            })?;
                        if value.tenant != tenant
                            || label_key(tenant, &value.target)? != *key
                            || if value.object_commit == value.commit_seq {
                                body::canonical_created(&value)? != raw
                            } else {
                                body::canonical(&value)? != raw
                            }
                            || value.commit_seq > security.commit_seq()
                        {
                            return Err(corrupt_message(
                                "security label leaf does not match its current tenant root",
                            ));
                        }
                        Ok(())
                    })();
                    if let Err(problem) = result {
                        error = Some(problem);
                        return Err(cognivium_authenticated_map::MapError::InvalidNode);
                    }
                    Ok(())
                },
            );
            if let Some(error) = error {
                return Err(error);
            }
            leaves = leaves
                .checked_add(result.map_err(map_error)?)
                .ok_or_else(|| corrupt_message("security label count overflows"))?;
            Ok(())
        })?;
    Ok(leaves)
}
