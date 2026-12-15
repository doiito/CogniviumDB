use std::mem::size_of;
use std::time::Duration;

use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget, StableError};

use super::*;

pub(crate) const SEMANTIC_READ_DEADLINE: Duration = Duration::from_millis(1_000);
const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;
pub(crate) const MAX_SEMANTIC_READ_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn deadline() -> Deadline {
    Deadline::after(SEMANTIC_READ_DEADLINE)
}

pub(super) fn visible_document<'a>(
    state: &'a State,
    tenant: &str,
    id: &str,
    snapshot_seq: Option<u64>,
    deadline: Deadline,
) -> Result<&'a SemanticDocumentRecord> {
    check_deadline(deadline)?;
    let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
    if snapshot > state.commit_seq {
        return Err(Error::InvalidInput(
            "snapshot is newer than durable head".into(),
        ));
    }
    // The authoritative current map and the version vector are installed
    // together by replay. Earlier intervals are closed when the successor lands.
    let current = state
        .semantic
        .semantic_documents
        .get(id)
        .ok_or(Error::NotFound)?;
    let visible = |row: &SemanticDocumentRecord| row.tenant_id == tenant && !row.deleted;
    if current.system_from <= snapshot {
        return if visible(current) && current.system_to.is_none_or(|end| snapshot < end) {
            Ok(current)
        } else {
            Err(Error::NotFound)
        };
    }
    for row in state.semantic.semantic_document_versions.iter().rev() {
        check_deadline(deadline)?;
        if row.id == id
            && visible(row)
            && row.system_from <= snapshot
            && row.system_to.is_none_or(|end| snapshot < end)
        {
            return Ok(row);
        }
    }
    Err(Error::NotFound)
}

pub(super) fn copy_document(
    state: &State,
    tenant: &str,
    id: &str,
    snapshot_seq: Option<u64>,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<(SemanticDocumentRecord, MemoryReservation)> {
    let record = visible_document(state, tenant, id, snapshot_seq, deadline)?;
    let bytes = semantic_state_memory::document_clone_bytes(record)?;
    enforce_response_limit(bytes)?;
    check_deadline(deadline)?;
    let owner = memory.reserve(bytes).map_err(response_memory_error)?;
    let copy = record.clone();
    check_deadline(deadline)?;
    Ok((copy, owner))
}

struct ResponseAllocation<T> {
    records: Vec<T>,
    owner: MemoryReservation,
}

impl<T> ResponseAllocation<T> {
    fn finish(
        self,
        expected_count: usize,
        deadline: Deadline,
        changed_reason: &str,
    ) -> Result<SemanticReadResponse<T>> {
        if self.records.len() != expected_count {
            return Err(corrupt_message(changed_reason));
        }
        check_deadline(deadline)?;
        Ok(SemanticReadResponse::new(self.records, self.owner))
    }
}

impl Database {
    pub fn semantic_derived(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<SemanticReadResponse<DerivedSemanticRecord>> {
        self.semantic_derived_with_deadline(tenant, id, snapshot_seq, deadline())
    }

    pub(crate) fn semantic_derived_with_deadline(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
        deadline: Deadline,
    ) -> Result<SemanticReadResponse<DerivedSemanticRecord>> {
        check_deadline(deadline)?;
        let state = self.state.read().map_err(lock_error)?;
        check_deadline(deadline)?;
        derived(
            &state,
            tenant,
            id,
            snapshot_seq,
            self.resource_governor.retained_memory(),
            deadline,
        )
    }

    pub fn projection_rows(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: Option<u64>,
    ) -> Result<SemanticReadResponse<TypedProjectionRecord>> {
        self.projection_rows_with_deadline(tenant, projection_set_id, generation, deadline())
    }

    pub(crate) fn projection_rows_with_deadline(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: Option<u64>,
        deadline: Deadline,
    ) -> Result<SemanticReadResponse<TypedProjectionRecord>> {
        check_deadline(deadline)?;
        let state = self.state.read().map_err(lock_error)?;
        check_deadline(deadline)?;
        projection_rows_from_state(
            &state,
            tenant,
            projection_set_id,
            generation,
            self.resource_governor.retained_memory(),
            deadline,
        )
    }
}

pub(super) fn derived(
    state: &State,
    tenant: &str,
    id: &str,
    snapshot_seq: Option<u64>,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<SemanticReadResponse<DerivedSemanticRecord>> {
    let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
    if snapshot > state.commit_seq {
        return Err(Error::InvalidInput(
            "snapshot is newer than durable head".into(),
        ));
    }

    let mut document_is_visible = false;
    for record in &state.semantic.semantic_document_versions {
        check_deadline(deadline)?;
        if record.tenant_id == tenant
            && record.id == id
            && record.system_from <= snapshot
            && record.system_to.is_none_or(|end| snapshot < end)
            && !record.deleted
        {
            document_is_visible = true;
            break;
        }
    }
    if !document_is_visible {
        return Err(Error::NotFound);
    }

    let mut count = 0_usize;
    let mut planned_bytes = 0_usize;
    for record in &state.semantic.derived_semantics {
        check_deadline(deadline)?;
        if visible_derived(record, tenant, id, snapshot) {
            count = count.checked_add(1).ok_or_else(memory_size_error)?;
            planned_bytes = planned_bytes
                .checked_add(
                    semantic_state_memory::derived_record_clone_bytes(record)
                        .map_err(|_| memory_size_error())?,
                )
                .ok_or_else(memory_size_error)?;
            enforce_response_limit(planned_bytes)?;
        }
    }
    let mut allocation =
        allocate_response::<DerivedSemanticRecord>(count, planned_bytes, memory, deadline)?;
    for record in &state.semantic.derived_semantics {
        check_deadline(deadline)?;
        if visible_derived(record, tenant, id, snapshot) {
            allocation.records.push(record.clone());
        }
    }
    allocation.finish(
        count,
        deadline,
        "semantic derived records changed while their response was being cloned",
    )
}

pub(super) fn projection_rows_from_state(
    state: &State,
    tenant: &str,
    projection_set_id: &str,
    generation: Option<u64>,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<SemanticReadResponse<TypedProjectionRecord>> {
    let generation = generation.or_else(|| {
        state
            .semantic
            .active_projection_sets
            .get(&(tenant.to_owned(), projection_set_id.to_owned()))
            .copied()
    });
    let generation = generation.ok_or(Error::NotFound)?;
    check_deadline(deadline)?;
    if !state.semantic.projection_sets.contains_key(&(
        tenant.to_owned(),
        projection_set_id.to_owned(),
        generation,
    )) {
        return Err(Error::NotFound);
    }

    let mut count = 0_usize;
    let mut planned_bytes = 0_usize;
    for record in &state.semantic.projection_rows {
        check_deadline(deadline)?;
        if visible_projection_row(record, tenant, projection_set_id, generation) {
            count = count.checked_add(1).ok_or_else(memory_size_error)?;
            planned_bytes = planned_bytes
                .checked_add(
                    semantic_projection_build::typed_projection_record_clone_bytes(record)
                        .map_err(|_| memory_size_error())?,
                )
                .ok_or_else(memory_size_error)?;
            enforce_response_limit(planned_bytes)?;
        }
    }
    let mut allocation =
        allocate_response::<TypedProjectionRecord>(count, planned_bytes, memory, deadline)?;
    for record in &state.semantic.projection_rows {
        check_deadline(deadline)?;
        if visible_projection_row(record, tenant, projection_set_id, generation) {
            allocation.records.push(record.clone());
        }
    }
    allocation.finish(
        count,
        deadline,
        "semantic projection rows changed while their response was being cloned",
    )
}

fn visible_derived(record: &DerivedSemanticRecord, tenant: &str, id: &str, snapshot: u64) -> bool {
    record.tenant_id == tenant
        && record.semantic_document_id == id
        && record.system_from <= snapshot
        && record.system_to.is_none_or(|end| snapshot < end)
}

fn visible_projection_row(
    record: &TypedProjectionRecord,
    tenant: &str,
    projection_set_id: &str,
    generation: u64,
) -> bool {
    record.tenant_id == tenant
        && record.projection_set_id == projection_set_id
        && record.projection_generation == generation
        && record.system_to.is_none()
}

fn allocate_response<T>(
    count: usize,
    clone_bytes: usize,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<ResponseAllocation<T>> {
    let container_bytes = container_upper_bytes::<T>(count)?;
    let planned_bytes = clone_bytes
        .checked_add(container_bytes)
        .ok_or_else(memory_size_error)?;
    enforce_response_limit(planned_bytes)?;
    check_deadline(deadline)?;
    let request_memory = memory.child(MAX_SEMANTIC_READ_RESPONSE_BYTES);
    let owner = request_memory
        .reserve(planned_bytes)
        .map_err(response_memory_error)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(count)
        .map_err(|_| allocation_error())?;
    if container_retained_bytes::<T>(records.capacity())? > container_bytes {
        return Err(memory_contract_error());
    }
    Ok(ResponseAllocation { records, owner })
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

fn enforce_response_limit(bytes: usize) -> Result<()> {
    if bytes > MAX_SEMANTIC_READ_RESPONSE_BYTES {
        Err(response_limit_error())
    } else {
        Ok(())
    }
}

fn check_deadline(deadline: Deadline) -> Result<()> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}

fn response_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "SEMANTIC_RESPONSE_MEMORY".into(),
        message: format!(
            "semantic read response memory is exhausted: {}",
            error.message
        ),
    }
}

fn response_limit_error() -> Error {
    Error::Backpressure {
        code: "SEMANTIC_RESPONSE_MEMORY".into(),
        message: "semantic read response exceeds the 64 MiB operation limit".into(),
    }
}

fn allocation_error() -> Error {
    Error::Backpressure {
        code: "SEMANTIC_RESPONSE_MEMORY".into(),
        message: "semantic read response allocation failed".into(),
    }
}

fn memory_size_error() -> Error {
    Error::Backpressure {
        code: "SEMANTIC_RESPONSE_MEMORY".into(),
        message: "semantic read response memory size exceeds address space".into(),
    }
}

fn memory_contract_error() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "semantic read response allocation exceeded its admitted upper bound".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(
        tenant: &str,
        id: &str,
        version: u64,
        system_from: u64,
        system_to: Option<u64>,
        deleted: bool,
    ) -> SemanticDocumentRecord {
        let node = serde_json::json!({"@id": format!("urn:{tenant}:{id}:{version}")});
        SemanticDocumentRecord {
            id: id.into(),
            tenant_id: tenant.into(),
            source_document: node.clone(),
            context_hash: "context-hash".into(),
            context_generation: 1,
            processed: cognivium_semantic::ProcessedDocument {
                profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
                context_digest: Digest::blake3(b"context"),
                expanded: node.clone(),
                flattened: vec![node],
                canonical_json: "canonical".into(),
                dataset_digest: Digest::blake3(b"dataset"),
            },
            shape_generations: BTreeMap::new(),
            ontology_id: Some("people".into()),
            ontology_generation: Some(1),
            ontology_digest: Some("ontology-digest".into()),
            projection_set_id: None,
            projection_generation: None,
            projection_digest: None,
            projection_status: SemanticProjectionStatus::NotRequested,
            projection_error_code: None,
            version,
            system_from,
            system_to,
            deleted,
        }
    }

    #[test]
    fn point_read_tombstone_closes_the_last_live_interval() {
        let mut state = State {
            commit_seq: 5,
            ..Default::default()
        };
        let live = document("tenant-a", "item", 1, 2, Some(4), false);
        let deleted = document("tenant-a", "item", 2, 4, None, true);
        state
            .semantic
            .semantic_documents
            .insert("item".into(), deleted.clone());
        state
            .semantic
            .semantic_document_versions
            .extend([live, deleted]);
        let at = |snapshot| {
            visible_document(&state, "tenant-a", "item", snapshot, Deadline::unbounded())
        };
        assert_eq!(at(Some(3)).unwrap().version, 1);
        for snapshot in [Some(1), Some(4), None] {
            assert!(matches!(at(snapshot), Err(Error::NotFound)));
        }
        assert!(matches!(
            visible_document(
                &state,
                "tenant-a",
                "item",
                Some(3),
                Deadline::after(Duration::ZERO)
            ),
            Err(Error::DeadlineExceeded)
        ));
    }

    fn derived_record(
        tenant: &str,
        id: &str,
        label: &str,
        system_from: u64,
        system_to: Option<u64>,
    ) -> DerivedSemanticRecord {
        DerivedSemanticRecord {
            tenant_id: tenant.into(),
            semantic_document_id: id.into(),
            semantic_document_version: system_from,
            ontology_id: "people".into(),
            ontology_generation: 1,
            statement: cognivium_semantic::DerivedStatement {
                statement_id: label.into(),
                subject: format!("urn:{tenant}:{id}"),
                predicate: "@type".into(),
                object: serde_json::json!(format!("urn:type:{label}")),
                rule: "subclass".into(),
                premises: vec![format!("premise-{label}")],
                ontology_digest: Digest::blake3(b"ontology"),
            },
            system_from,
            system_to,
        }
    }

    fn projection_set(tenant: &str, id: &str, generation: u64) -> ProjectionSetRecord {
        ProjectionSetRecord {
            projection_set_id: id.into(),
            tenant_id: tenant.into(),
            document: serde_json::json!({"rules": []}),
            content_hash: format!("content-{tenant}-{id}-{generation}"),
            compiled_digest: format!("compiled-{tenant}-{id}-{generation}"),
            processing_profile: cognivium_semantic::PROJECTION_PROFILE.into(),
            generation,
            registered_at: i64::try_from(generation).unwrap(),
            status: ProjectionGenerationStatus::Ready,
            build_snapshot: Some(generation),
            row_count: 0,
            failure_count: 0,
            result_digest: Some(format!("result-{tenant}-{id}-{generation}")),
        }
    }

    fn projection_row(
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
        row_id: &str,
        system_to: Option<u64>,
    ) -> TypedProjectionRecord {
        TypedProjectionRecord {
            tenant_id: tenant.into(),
            semantic_document_id: format!("document-{row_id}"),
            semantic_document_version: 1,
            projection_set_id: projection_set_id.into(),
            projection_generation: generation,
            row: cognivium_semantic::ProjectedRow {
                row_id: row_id.into(),
                canonical_node_id: format!("urn:node:{row_id}"),
                rule_id: "rule-1".into(),
                target_kind: "entity".into(),
                fields: BTreeMap::from([("name".into(), serde_json::json!(row_id))]),
                canonical_dataset_digest: Digest::blake3(b"dataset"),
                ontology_digest: Some(Digest::blake3(b"ontology")),
                projection_digest: Digest::blake3(b"projection"),
            },
            system_from: generation,
            system_to,
        }
    }

    fn state() -> State {
        let mut state = State {
            commit_seq: 9,
            ..State::default()
        };
        state.semantic.semantic_document_versions = vec![
            document("tenant-a", "employee", 1, 1, Some(5), false),
            document("tenant-a", "employee", 2, 5, None, false),
            document("tenant-a", "empty", 1, 2, None, false),
            document("tenant-a", "deleted", 1, 4, None, true),
            document("tenant-b", "employee", 1, 3, None, false),
        ];
        state.semantic.derived_semantics = vec![
            derived_record("tenant-b", "employee", "foreign", 3, None),
            derived_record("tenant-a", "employee", "current-second", 5, None),
            derived_record("tenant-a", "employee", "historical", 1, Some(5)),
            derived_record("tenant-a", "other", "other-document", 1, None),
            derived_record("tenant-a", "employee", "current-first", 5, None),
            derived_record("tenant-a", "deleted", "deleted", 4, None),
        ];
        state
    }

    fn projection_state() -> State {
        let mut state = State::default();
        for record in [
            projection_set("tenant-a", "people", 1),
            projection_set("tenant-a", "people", 2),
            projection_set("tenant-a", "people", 3),
            projection_set("tenant-b", "people", 1),
            projection_set("tenant-a", "other", 1),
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
            .semantic
            .active_projection_sets
            .insert(("tenant-a".into(), "people".into()), 2);
        state
            .semantic
            .active_projection_sets
            .insert(("tenant-b".into(), "people".into()), 1);
        state.semantic.projection_rows = vec![
            projection_row("tenant-b", "people", 1, "foreign", None),
            projection_row("tenant-a", "people", 2, "current-second", None),
            projection_row("tenant-a", "people", 2, "closed", Some(9)),
            projection_row("tenant-a", "people", 1, "generation-one", None),
            projection_row("tenant-a", "other", 1, "other-set", None),
            projection_row("tenant-a", "people", 2, "current-first", None),
        ];
        state
    }

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(1))
    }

    #[test]
    fn derived_read_is_snapshot_scoped_transparent_owned_and_released() {
        let state = state();
        let memory = SharedMemoryBudget::new(MAX_SEMANTIC_READ_RESPONSE_BYTES * 2);
        let baseline = memory.usage().used;

        let current = derived(&state, "tenant-a", "employee", None, &memory, deadline()).unwrap();
        assert_eq!(current.len(), 2);
        assert_eq!(current[0].statement.statement_id, "current-second");
        assert_eq!(current[1].statement.statement_id, "current-first");
        assert_eq!(
            serde_json::to_vec(&current).unwrap(),
            serde_json::to_vec(current.records()).unwrap()
        );
        assert!(current.memory_bytes() > 0);
        assert_eq!(memory.usage().used, baseline + current.memory_bytes());
        drop(current);
        assert_eq!(memory.usage().used, baseline);

        let historical =
            derived(&state, "tenant-a", "employee", Some(3), &memory, deadline()).unwrap();
        assert_eq!(historical.len(), 1);
        assert_eq!(historical[0].statement.statement_id, "historical");
        drop(historical);

        let foreign = derived(&state, "tenant-b", "employee", None, &memory, deadline()).unwrap();
        assert_eq!(foreign.len(), 1);
        assert_eq!(foreign[0].statement.statement_id, "foreign");
        drop(foreign);

        let empty = derived(&state, "tenant-a", "empty", None, &memory, deadline()).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.memory_bytes(), 0);
        assert_eq!(serde_json::to_vec(&empty).unwrap(), b"[]");
        drop(empty);
        assert_eq!(memory.usage().used, baseline);

        assert!(matches!(
            derived(&state, "tenant-c", "employee", None, &memory, deadline()),
            Err(Error::NotFound)
        ));
        assert!(matches!(
            derived(&state, "tenant-a", "deleted", None, &memory, deadline()),
            Err(Error::NotFound)
        ));
        assert!(matches!(
            derived(&state, "tenant-a", "employee", Some(10), &memory, deadline()),
            Err(Error::InvalidInput(ref message)) if message == "snapshot is newer than durable head"
        ));
        assert_eq!(memory.usage().used, baseline);
    }

    #[test]
    fn derived_read_rejects_one_byte_short_expired_and_operation_limit_without_leaks() {
        let state = state();
        let calibration_memory = SharedMemoryBudget::new(MAX_SEMANTIC_READ_RESPONSE_BYTES);
        let calibration = derived(
            &state,
            "tenant-a",
            "employee",
            None,
            &calibration_memory,
            deadline(),
        )
        .unwrap();
        let required = calibration.memory_bytes();
        assert!(required > 1);
        drop(calibration);
        assert_eq!(calibration_memory.usage().used, 0);

        let short = SharedMemoryBudget::new(required - 1);
        assert!(matches!(
            derived(&state, "tenant-a", "employee", None, &short, deadline()),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_RESPONSE_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let expired = SharedMemoryBudget::new(MAX_SEMANTIC_READ_RESPONSE_BYTES);
        assert!(matches!(
            derived(
                &state,
                "tenant-a",
                "employee",
                None,
                &expired,
                Deadline::after(Duration::ZERO),
            ),
            Err(Error::DeadlineExceeded)
        ));
        assert_eq!(expired.usage().used, 0);

        assert!(matches!(
            enforce_response_limit(MAX_SEMANTIC_READ_RESPONSE_BYTES + 1),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_RESPONSE_MEMORY"
        ));
    }

    #[test]
    fn projection_read_is_generation_tenant_current_ordered_owned_and_transparent() {
        let state = projection_state();
        let memory = SharedMemoryBudget::new(MAX_SEMANTIC_READ_RESPONSE_BYTES * 2);

        let active =
            projection_rows_from_state(&state, "tenant-a", "people", None, &memory, deadline())
                .unwrap();
        assert_eq!(active.len(), 2);
        assert_eq!(active[0].row.row_id, "current-second");
        assert_eq!(active[1].row.row_id, "current-first");
        assert_eq!(
            serde_json::to_vec(&active).unwrap(),
            serde_json::to_vec(active.records()).unwrap()
        );
        assert!(active.memory_bytes() > 0);
        assert_eq!(memory.usage().used, active.memory_bytes());
        drop(active);
        assert_eq!(memory.usage().used, 0);

        let explicit =
            projection_rows_from_state(&state, "tenant-a", "people", Some(1), &memory, deadline())
                .unwrap();
        assert_eq!(explicit.len(), 1);
        assert_eq!(explicit[0].row.row_id, "generation-one");
        drop(explicit);

        let foreign =
            projection_rows_from_state(&state, "tenant-b", "people", None, &memory, deadline())
                .unwrap();
        assert_eq!(foreign.len(), 1);
        assert_eq!(foreign[0].row.row_id, "foreign");
        drop(foreign);

        let empty =
            projection_rows_from_state(&state, "tenant-a", "people", Some(3), &memory, deadline())
                .unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.memory_bytes(), 0);
        assert_eq!(serde_json::to_vec(&empty).unwrap(), b"[]");
        drop(empty);

        assert!(matches!(
            projection_rows_from_state(&state, "tenant-c", "people", None, &memory, deadline(),),
            Err(Error::NotFound)
        ));
        assert!(matches!(
            projection_rows_from_state(&state, "tenant-a", "people", Some(9), &memory, deadline(),),
            Err(Error::NotFound)
        ));
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn projection_read_rejects_one_byte_short_and_expired_without_leaks() {
        let state = projection_state();
        let calibration_memory = SharedMemoryBudget::new(MAX_SEMANTIC_READ_RESPONSE_BYTES);
        let calibration = projection_rows_from_state(
            &state,
            "tenant-a",
            "people",
            None,
            &calibration_memory,
            deadline(),
        )
        .unwrap();
        let required = calibration.memory_bytes();
        assert!(required > 1);
        drop(calibration);
        assert_eq!(calibration_memory.usage().used, 0);

        let short = SharedMemoryBudget::new(required - 1);
        assert!(matches!(
            projection_rows_from_state(
                &state,
                "tenant-a",
                "people",
                None,
                &short,
                deadline(),
            ),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_RESPONSE_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let expired = SharedMemoryBudget::new(MAX_SEMANTIC_READ_RESPONSE_BYTES);
        assert!(matches!(
            projection_rows_from_state(
                &state,
                "tenant-a",
                "people",
                None,
                &expired,
                Deadline::after(Duration::ZERO),
            ),
            Err(Error::DeadlineExceeded)
        ));
        assert_eq!(expired.usage().used, 0);
    }
}
