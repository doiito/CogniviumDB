use super::*;

const PAGE_ROWS: usize = 256;

pub(super) fn request(
    snapshot: &LocalTypedSnapshot,
    config: &LocalStorageConfig,
    selection: cognivium_storage_columnar::TypedColumnSelection,
    tenant: &str,
    candidates: usize,
    deadline: Deadline,
) -> Result<Option<TypedSnapshotScanRequest>> {
    let memory = snapshot.scan_memory_limit_bytes();
    let page_rows = candidates.min(config.max_point_batch_rows).min(PAGE_ROWS);
    let window_rows = page_rows.checked_add(1).ok_or_else(query_budget_exceeded)?;
    let Some(key_space) =
        authority_candidate_key_space(selection.schema_id, selection.schema_version)
    else {
        return Ok(None);
    };
    if key_space.max_resource_id_bytes == 0
        || key_space.max_resource_id_bytes > config.columnar.max_resource_id_bytes
    {
        return Ok(None);
    }
    let candidate_id_bytes = window_rows
        .checked_mul(key_space.max_resource_id_bytes)
        .ok_or_else(query_budget_exceeded)?;
    let point_batch_rows = page_rows.max(1);
    let result_slots = page_rows
        .checked_mul(std::mem::size_of::<cognivium_storage_api::SnapshotRow>())
        .ok_or_else(query_budget_exceeded)?;
    let authority_bytes = (memory / 3).min(config.max_point_batch_materialized_bytes);
    let result_bytes = authority_bytes;
    let projector_bytes = memory / 6;
    let candidate_admission = snapshot
        .page_candidate_admission_bytes(page_rows, candidate_id_bytes, point_batch_rows)
        .map_err(typed_error)?;
    let resolve_admission = authority_bytes
        .checked_add(result_bytes)
        .and_then(|bytes| bytes.checked_add(projector_bytes))
        .ok_or_else(query_budget_exceeded)?;
    if page_rows == 0
        || candidate_id_bytes == 0
        || result_slots > result_bytes
        || authority_bytes == 0
        || projector_bytes == 0
        || candidate_admission
            .checked_add(resolve_admission)
            .is_none_or(|total| total > memory)
    {
        return Ok(None);
    }
    Ok(Some(TypedSnapshotScanRequest {
        selection,
        predicate: TypedPredicate::equal(
            TypedPredicateAlgorithmKey::scalar_v1(),
            TypedColumnValue::Utf8String(tenant.to_owned()),
        )
        .map_err(typed_error)?,
        max_physical_candidates: candidates,
        max_candidate_id_bytes: candidate_id_bytes,
        max_unique_candidates: page_rows,
        point_batch_rows,
        max_authority_materialized_bytes: authority_bytes,
        max_projector_memory_bytes: projector_bytes,
        max_result_rows: page_rows,
        max_result_bytes: result_bytes,
        deadline: Some(deadline),
        observer: None,
    }))
}
