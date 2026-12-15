use std::collections::BTreeMap;
use std::mem::size_of;
use std::time::Duration;

use cognivium_common::{Deadline, SharedMemoryBudget, StableError};

use super::*;

pub(crate) const SCHEMA_LIST_DEADLINE: Duration = Duration::from_millis(1_000);
const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;
pub(crate) const MAX_SCHEMA_LIST_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn deadline() -> Deadline {
    Deadline::after(SCHEMA_LIST_DEADLINE)
}

pub(super) fn contexts(
    state: &State,
    tenant: &str,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<SchemaListResponse<ContextRecord>> {
    let records = tenant_records(
        &state.semantic.contexts,
        tenant,
        memory,
        deadline,
        |owner| (owner, String::new()),
        |key| &key.0,
    )?
    .filter(|record| record.tenant_id == tenant);
    collect(
        records,
        deadline,
        memory,
        context_registration_memory::context_record_clone_bytes,
        |left, right| {
            (&left.context_id, left.generation, &left.content_hash).cmp(&(
                &right.context_id,
                right.generation,
                &right.content_hash,
            ))
        },
    )
}

pub(super) fn shape_sets(
    state: &State,
    tenant: &str,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<SchemaListResponse<ShapeSetRecord>> {
    let records = tenant_records(
        &state.semantic.shape_sets,
        tenant,
        memory,
        deadline,
        |owner| (owner, String::new(), 0),
        |key| &key.0,
    )?
    .filter(|record| record.tenant_id == tenant);
    collect(
        records,
        deadline,
        memory,
        shape_set_registration_memory::shape_set_record_clone_bytes,
        |left, right| {
            (&left.shape_set_id, left.generation).cmp(&(&right.shape_set_id, right.generation))
        },
    )
}

pub(super) fn ontologies(
    state: &State,
    tenant: &str,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<SchemaListResponse<OntologyRecord>> {
    let records = tenant_records(
        &state.semantic.ontologies,
        tenant,
        memory,
        deadline,
        |owner| (owner, String::new(), 0),
        |key| &key.0,
    )?
    .filter(|record| record.tenant_id == tenant);
    collect(
        records,
        deadline,
        memory,
        ontology_registration_memory::ontology_record_clone_bytes,
        |left, right| {
            (&left.ontology_id, left.generation).cmp(&(&right.ontology_id, right.generation))
        },
    )
}

pub(super) fn projection_sets(
    state: &State,
    tenant: &str,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<SchemaListResponse<ProjectionSetRecord>> {
    let records = tenant_records(
        &state.semantic.projection_sets,
        tenant,
        memory,
        deadline,
        |owner| (owner, String::new(), 0),
        |key| &key.0,
    )?
    .filter(|record| record.tenant_id == tenant);
    collect(
        records,
        deadline,
        memory,
        projection_set_registration_memory::projection_set_record_clone_bytes,
        |left, right| {
            (&left.projection_set_id, left.generation)
                .cmp(&(&right.projection_set_id, right.generation))
        },
    )
}

// Use one seek for both passes. A fully occupied parent still permits an
// empty response: find a borrowed lower bound when scratch cannot be admitted.
fn tenant_records<'a, K: Ord, T>(
    catalog: &'a BTreeMap<K, T>,
    tenant: &'a str,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
    lower: impl FnOnce(String) -> K,
    owner: fn(&K) -> &str,
) -> Result<impl Iterator<Item = &'a T> + Clone> {
    deadline.check().map_err(semantic_error)?;
    let range = if let Ok(_scratch) = memory.reserve(tenant.len()) {
        Some(catalog.range(lower(tenant.to_owned())..))
    } else {
        let mut range = None;
        for key in catalog.keys() {
            deadline.check().map_err(semantic_error)?;
            if owner(key) >= tenant {
                range =
                    Some(catalog.range::<K, _>((
                        std::ops::Bound::Included(key),
                        std::ops::Bound::Unbounded,
                    )));
                break;
            }
        }
        range
    };
    Ok(range
        .into_iter()
        .flatten()
        .take_while(move |(key, _)| owner(key) == tenant)
        .map(|(_, record)| record))
}

fn collect<'a, T, R, C, S>(
    records: R,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    clone_bytes: C,
    sort: S,
) -> Result<SchemaListResponse<T>>
where
    T: Clone + 'a,
    R: Iterator<Item = &'a T> + Clone,
    C: Fn(&T) -> Result<usize>,
    S: Fn(&T, &T) -> std::cmp::Ordering,
{
    let mut count = 0_usize;
    let mut bytes = 0_usize;
    for record in records.clone() {
        deadline.check().map_err(semantic_error)?;
        count = count.checked_add(1).ok_or_else(memory_size_error)?;
        bytes = bytes
            .checked_add(clone_bytes(record)?)
            .ok_or_else(memory_size_error)?;
        if bytes > MAX_SCHEMA_LIST_RESPONSE_BYTES {
            return Err(response_limit_error());
        }
    }
    let container_bytes = container_upper_bytes::<T>(count)?;
    bytes = bytes
        .checked_add(container_bytes)
        .ok_or_else(memory_size_error)?;
    if bytes > MAX_SCHEMA_LIST_RESPONSE_BYTES {
        return Err(response_limit_error());
    }
    deadline.check().map_err(semantic_error)?;
    let request = memory.child(MAX_SCHEMA_LIST_RESPONSE_BYTES);
    let owner = request.reserve(bytes).map_err(memory_error)?;
    let mut response = Vec::new();
    if response.try_reserve_exact(count).is_err() {
        return Err(allocation_error());
    }
    if container_retained_bytes::<T>(response.capacity())? > container_bytes {
        return Err(memory_contract_error());
    }
    for record in records {
        deadline.check().map_err(semantic_error)?;
        response.push(record.clone());
    }
    if response.len() != count {
        return Err(corrupt_message(
            "schema list changed while its response was being cloned",
        ));
    }
    deadline.check().map_err(semantic_error)?;
    response.sort_unstable_by(sort);
    deadline.check().map_err(semantic_error)?;
    Ok(SchemaListResponse::new(response, owner))
}

fn container_upper_bytes<T>(count: usize) -> Result<usize> {
    let slots = count
        .checked_mul(size_of::<T>())
        .and_then(|bytes| bytes.checked_mul(CONTAINER_SLOT_MULTIPLIER))
        .ok_or_else(memory_size_error)?;
    allocation_bytes(slots)
}

fn container_retained_bytes<T>(capacity: usize) -> Result<usize> {
    allocation_bytes(
        capacity
            .checked_mul(size_of::<T>())
            .ok_or_else(memory_size_error)?,
    )
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        bytes
            .checked_add(ALLOCATION_OVERHEAD_BYTES)
            .ok_or_else(memory_size_error)
    }
}

fn memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "SCHEMA_RESPONSE_MEMORY".into(),
        message: format!(
            "schema list response memory is exhausted: {}",
            error.message
        ),
    }
}

fn response_limit_error() -> Error {
    Error::Backpressure {
        code: "SCHEMA_RESPONSE_MEMORY".into(),
        message: "schema list response exceeds the 64 MiB operation limit".into(),
    }
}

fn allocation_error() -> Error {
    Error::Backpressure {
        code: "SCHEMA_RESPONSE_MEMORY".into(),
        message: "schema list response allocation failed".into(),
    }
}

fn memory_contract_error() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "schema list response allocation exceeded its admitted upper bound".into(),
    }
}

fn memory_size_error() -> Error {
    Error::Backpressure {
        code: "SCHEMA_RESPONSE_MEMORY".into(),
        message: "schema list response memory size exceeds address space".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(label: &str) -> serde_json::Value {
        serde_json::json!({
            "@context": {"name": "https://schema.example/name"},
            "label": label,
            "nested": [{"value": label}, {"value": 2}]
        })
    }

    fn context(tenant: &str, id: &str, generation: u64) -> ContextRecord {
        ContextRecord {
            context_id: id.into(),
            tenant_id: tenant.into(),
            content_hash: format!("blake3:{id}-{generation}"),
            document: document(id),
            compiled_digest: format!("blake3:{id}-{generation}"),
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation,
            registered_at: i64::try_from(generation).unwrap(),
            active: true,
        }
    }

    fn shape(tenant: &str, id: &str, generation: u64) -> ShapeSetRecord {
        ShapeSetRecord {
            shape_set_id: id.into(),
            tenant_id: tenant.into(),
            document: document(id),
            content_hash: format!("blake3:{id}-{generation}"),
            compiled_digest: format!("blake3:{id}-{generation}"),
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation,
            registered_at: i64::try_from(generation).unwrap(),
            active: generation == 2,
        }
    }

    fn ontology(tenant: &str, id: &str, generation: u64) -> OntologyRecord {
        OntologyRecord {
            ontology_id: id.into(),
            tenant_id: tenant.into(),
            document: document(id),
            content_hash: format!("blake3:{id}-{generation}"),
            compiled_digest: format!("blake3:{id}-{generation}"),
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation,
            registered_at: i64::try_from(generation).unwrap(),
            active: generation == 2,
        }
    }

    fn projection(tenant: &str, id: &str, generation: u64) -> ProjectionSetRecord {
        ProjectionSetRecord {
            projection_set_id: id.into(),
            tenant_id: tenant.into(),
            document: document(id),
            content_hash: format!("blake3:{id}-{generation}"),
            compiled_digest: format!("blake3:{id}-{generation}"),
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation,
            registered_at: i64::try_from(generation).unwrap(),
            status: ProjectionGenerationStatus::Ready,
            build_snapshot: Some(generation),
            row_count: usize::try_from(generation).unwrap(),
            failure_count: 0,
            result_digest: Some(format!("blake3:{id}-{generation}")),
        }
    }

    fn state() -> State {
        let mut state = State::default();
        for record in [
            context("tenant-a", "z-context", 2),
            context("tenant-a", "a-context", 1),
            context("tenant-b", "foreign-context", 1),
        ] {
            state.semantic.contexts.insert(
                (record.tenant_id.clone(), record.content_hash.clone()),
                record,
            );
        }
        for record in [
            shape("tenant-a", "z-shape", 2),
            shape("tenant-a", "a-shape", 1),
            shape("tenant-b", "foreign-shape", 1),
        ] {
            state.semantic.shape_sets.insert(
                (
                    record.tenant_id.clone(),
                    record.shape_set_id.clone(),
                    record.generation,
                ),
                record,
            );
        }
        for record in [
            ontology("tenant-a", "z-ontology", 2),
            ontology("tenant-a", "a-ontology", 1),
            ontology("tenant-b", "foreign-ontology", 1),
        ] {
            state.semantic.ontologies.insert(
                (
                    record.tenant_id.clone(),
                    record.ontology_id.clone(),
                    record.generation,
                ),
                record,
            );
        }
        for record in [
            projection("tenant-a", "z-projection", 2),
            projection("tenant-a", "a-projection", 1),
            projection("tenant-b", "foreign-projection", 1),
        ] {
            state.semantic.projection_sets.insert(
                (
                    record.tenant_id.clone(),
                    record.projection_set_id.clone(),
                    record.generation,
                ),
                record,
            );
        }
        state
    }

    #[test]
    fn all_schema_lists_are_tenant_scoped_ordered_transparent_owned_and_released() {
        let state = state();
        let parent = SharedMemoryBudget::new(MAX_SCHEMA_LIST_RESPONSE_BYTES * 4);

        let context_response = contexts(&state, "tenant-a", &parent, deadline()).unwrap();
        assert_eq!(context_response.len(), 2);
        assert_eq!(context_response[0].context_id, "a-context");
        assert_eq!(context_response[1].context_id, "z-context");
        assert_eq!(
            serde_json::to_vec(&context_response).unwrap(),
            serde_json::to_vec(context_response.records()).unwrap()
        );
        assert!(context_response.memory_bytes() > 0);

        let shapes = shape_sets(&state, "tenant-a", &parent, deadline()).unwrap();
        assert_eq!(shapes.len(), 2);
        assert_eq!(shapes[0].shape_set_id, "a-shape");
        assert_eq!(shapes[1].shape_set_id, "z-shape");
        assert!(shapes.memory_bytes() > 0);

        let ontologies = ontologies(&state, "tenant-a", &parent, deadline()).unwrap();
        assert_eq!(ontologies.len(), 2);
        assert_eq!(ontologies[0].ontology_id, "a-ontology");
        assert_eq!(ontologies[1].ontology_id, "z-ontology");
        assert!(ontologies.memory_bytes() > 0);

        let projections = projection_sets(&state, "tenant-a", &parent, deadline()).unwrap();
        assert_eq!(projections.len(), 2);
        assert_eq!(projections[0].projection_set_id, "a-projection");
        assert_eq!(projections[1].projection_set_id, "z-projection");
        assert!(projections.memory_bytes() > 0);

        let owned = context_response.memory_bytes()
            + shapes.memory_bytes()
            + ontologies.memory_bytes()
            + projections.memory_bytes();
        assert_eq!(parent.usage().used, owned);
        drop(context_response);
        drop(shapes);
        drop(ontologies);
        drop(projections);
        assert_eq!(parent.usage().used, 0);

        let empty = contexts(&state, "tenant-c", &parent, deadline()).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.memory_bytes(), 0);
        assert_eq!(serde_json::to_vec(&empty).unwrap(), b"[]");
        drop(empty);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn empty_tenant_keeps_zero_budget_contract_with_occupied_neighbors() {
        let state = state();
        let memory = SharedMemoryBudget::new(0);
        for tenant in ["tenant-0", "tenant-ab", "tenant-z"] {
            assert!(
                contexts(&state, tenant, &memory, deadline())
                    .unwrap()
                    .is_empty()
            );
            assert!(
                projection_sets(&state, tenant, &memory, deadline())
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(
            matches!(contexts(&state, "tenant-a", &memory, deadline()), Err(Error::Backpressure { ref code, .. }) if code == "SCHEMA_RESPONSE_MEMORY")
        );
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn schema_list_rejects_one_byte_short_expired_and_operation_limit_without_leaks() {
        let state = state();
        let calibration_parent = SharedMemoryBudget::new(MAX_SCHEMA_LIST_RESPONSE_BYTES);
        let calibration = shape_sets(&state, "tenant-a", &calibration_parent, deadline()).unwrap();
        let required = calibration.memory_bytes();
        assert!(required > 1);
        drop(calibration);
        assert_eq!(calibration_parent.usage().used, 0);

        let short = SharedMemoryBudget::new(required - 1);
        assert!(matches!(
            shape_sets(&state, "tenant-a", &short, deadline()),
            Err(Error::Backpressure { ref code, .. }) if code == "SCHEMA_RESPONSE_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let value = [1_u8];
        let deadline_parent = SharedMemoryBudget::new(1024);
        assert!(matches!(
            collect(
                value.iter(),
                Deadline::after(Duration::ZERO),
                &deadline_parent,
                |_| Ok(1),
                u8::cmp,
            ),
            Err(Error::DeadlineExceeded)
        ));
        assert_eq!(deadline_parent.usage().used, 0);

        let limit_parent = SharedMemoryBudget::new(MAX_SCHEMA_LIST_RESPONSE_BYTES * 2);
        assert!(matches!(
            collect(
                value.iter(),
                Deadline::after(Duration::from_secs(1)),
                &limit_parent,
                |_| Ok(MAX_SCHEMA_LIST_RESPONSE_BYTES + 1),
                u8::cmp,
            ),
            Err(Error::Backpressure { ref code, .. }) if code == "SCHEMA_RESPONSE_MEMORY"
        ));
        assert_eq!(limit_parent.usage().used, 0);
    }
}
