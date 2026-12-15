use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::{FullTextMode, IndexQuery};
use cognivium_index_catalog::Activation;
use cognivium_types::{CommitSeq, TenantId};

use crate::model::{
    AuditEvent, ContextRegistrationRequest, DurableRecord, IndexBuildRequest, IntegrationOperation,
    IntegrationRecord, ManagementResponse, OntologyActivationRequest, OntologyRegistrationRequest,
    ProjectionGenerationStatus, ProjectionSetActivationRequest, ProjectionSetRegistrationRequest,
    ShapeSetActivationRequest, ShapeSetRegistrationRequest,
};

use super::*;
use crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime;

pub(super) fn reserve_all_but_one(
    memory: &cognivium_common::SharedMemoryBudget,
) -> cognivium_common::MemoryReservation {
    let usage = memory.usage();
    memory.reserve(usage.limit - usage.used - 1).unwrap()
}

pub(super) fn paged_request() -> IndexBuildRequest {
    IndexBuildRequest {
        index_id: "claim-fulltext".into(),
        provider: "builtin.bm25.paged".into(),
        config: super::index_live::paged_fulltext_config(),
    }
}

pub(super) fn encrypted_semantic_schema_requests() -> (
    ContextRegistrationRequest,
    ShapeSetRegistrationRequest,
    OntologyRegistrationRequest,
    ProjectionSetRegistrationRequest,
) {
    (
        ContextRegistrationRequest {
            context_id: "urn:cognivium:context:encrypted:v1".into(),
            document: serde_json::json!({"@context": {
                "@vocab": "urn:type:",
                "name": "urn:name",
                "state": "urn:state"
            }}),
            actor: "encrypted-schema-admin".into(),
            deadline_ms: 1_000,
        },
        ShapeSetRegistrationRequest {
            shape_set_id: "encrypted-service-contract".into(),
            document: serde_json::json!({
                "shapes": [{
                    "shape_id": "encrypted-service-shape",
                    "target": "entity",
                    "properties": [{
                        "path": "urn:state",
                        "min_count": 1,
                        "max_count": 1,
                        "datatype": "string"
                    }]
                }]
            }),
            actor: "encrypted-schema-admin".into(),
            deadline_ms: 1_000,
        },
        OntologyRegistrationRequest {
            ontology_id: "encrypted-people".into(),
            document: serde_json::json!({"axioms": [
                {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
                {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Employee"}
            ]}),
            actor: "encrypted-schema-admin".into(),
            deadline_ms: 1_000,
        },
        ProjectionSetRegistrationRequest {
            projection_set_id: "encrypted-people-view".into(),
            document: serde_json::json!({"rules": [{
                "rule_id": "person-v1",
                "target_type": "urn:type:Person",
                "target_kind": "entity",
                "fields": [
                    {
                        "source": "@id",
                        "target": "id",
                        "datatype": "iri",
                        "cardinality": "one",
                        "required": true
                    },
                    {
                        "source": "urn:name",
                        "target": "name",
                        "datatype": "string",
                        "cardinality": "one",
                        "required": true
                    }
                ]
            }]}),
            actor: "encrypted-schema-admin".into(),
            deadline_ms: 1_000,
        },
    )
}

pub(super) fn key_activity(provider: &FakeProvider) -> (usize, usize) {
    (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    )
}

pub(super) fn register_shape_set_with_catalog_boundaries(
    runtime: &EncryptedDatabaseRuntime,
    provider: &FakeProvider,
    catalog_memory: &cognivium_common::SharedMemoryBudget,
    transaction_memory: &cognivium_common::SharedMemoryBudget,
    request: &ShapeSetRegistrationRequest,
) -> (ManagementResponse, usize) {
    let catalog_pressure = reserve_all_but_one(catalog_memory);
    let before_rejection = key_activity(provider);
    let error = runtime
        .register_shape_set("tenant-build", "encrypted-shape-register", request)
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "SEMANTIC_CATALOG_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), (24, 24, 24));
    assert_eq!(key_activity(provider), before_rejection);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(catalog_pressure);

    let registered = runtime
        .register_shape_set("tenant-build", "encrypted-shape-register", request)
        .unwrap();
    assert_eq!(registered.commit_seq, 25);
    assert_eq!(registered.resource_id, request.shape_set_id);
    let state_memory = runtime
        .shape_set_state_memory("tenant-build", &request.shape_set_id, 1)
        .unwrap();
    assert!(state_memory > 0);

    let before_replay = key_activity(provider);
    let replay_pressure = reserve_all_but_one(transaction_memory);
    let replay = runtime
        .register_shape_set("tenant-build", "encrypted-shape-register", request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.resource_id, registered.resource_id);
    assert_eq!(replay.trace_id, registered.trace_id);
    assert_eq!(key_activity(provider), before_replay);
    drop(replay_pressure);
    assert_eq!(transaction_memory.usage().used, 0);
    (registered, state_memory)
}

pub(super) fn register_ontology_with_catalog_boundaries(
    runtime: &EncryptedDatabaseRuntime,
    provider: &FakeProvider,
    catalog_memory: &cognivium_common::SharedMemoryBudget,
    transaction_memory: &cognivium_common::SharedMemoryBudget,
    request: &OntologyRegistrationRequest,
) -> (ManagementResponse, usize) {
    let initial_heads = runtime.heads().unwrap();
    let catalog_pressure = reserve_all_but_one(catalog_memory);
    let before_rejection = key_activity(provider);
    let error = runtime
        .register_ontology("tenant-build", "encrypted-ontology-register", request)
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "SEMANTIC_CATALOG_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_rejection);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(catalog_pressure);

    let registered = runtime
        .register_ontology("tenant-build", "encrypted-ontology-register", request)
        .unwrap();
    assert_eq!(registered.commit_seq, initial_heads.0 + 1);
    assert_eq!(registered.resource_id, request.ontology_id);
    let state_memory = runtime
        .ontology_state_memory("tenant-build", &request.ontology_id, 1)
        .unwrap();
    assert!(state_memory > 0);

    let before_replay = key_activity(provider);
    let replay_pressure = reserve_all_but_one(transaction_memory);
    let replay = runtime
        .register_ontology("tenant-build", "encrypted-ontology-register", request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.resource_id, registered.resource_id);
    assert_eq!(replay.trace_id, registered.trace_id);
    assert_eq!(key_activity(provider), before_replay);
    drop(replay_pressure);
    assert_eq!(transaction_memory.usage().used, 0);
    (registered, state_memory)
}

pub(super) fn register_projection_set_with_catalog_boundaries(
    runtime: &EncryptedDatabaseRuntime,
    provider: &FakeProvider,
    catalog_memory: &cognivium_common::SharedMemoryBudget,
    transaction_memory: &cognivium_common::SharedMemoryBudget,
    request: &ProjectionSetRegistrationRequest,
) -> (ManagementResponse, usize) {
    let initial_heads = runtime.heads().unwrap();
    let catalog_pressure = reserve_all_but_one(catalog_memory);
    let before_rejection = key_activity(provider);
    let error = runtime
        .register_projection_set("tenant-build", "encrypted-projection-register", request)
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "SEMANTIC_CATALOG_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_rejection);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(catalog_pressure);

    let registered = runtime
        .register_projection_set("tenant-build", "encrypted-projection-register", request)
        .unwrap();
    assert_eq!(registered.commit_seq, initial_heads.0 + 1);
    assert_eq!(registered.resource_id, request.projection_set_id);
    let state_memory = runtime
        .projection_set_state_memory("tenant-build", &request.projection_set_id, 1)
        .unwrap();
    assert!(state_memory > 0);

    let before_replay = key_activity(provider);
    let replay_pressure = reserve_all_but_one(transaction_memory);
    let replay = runtime
        .register_projection_set("tenant-build", "encrypted-projection-register", request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.resource_id, registered.resource_id);
    assert_eq!(replay.trace_id, registered.trace_id);
    assert_eq!(key_activity(provider), before_replay);
    drop(replay_pressure);
    assert_eq!(transaction_memory.usage().used, 0);
    (registered, state_memory)
}

pub(super) fn activate_shape_set_with_catalog_boundaries(
    runtime: &EncryptedDatabaseRuntime,
    provider: &FakeProvider,
    catalog_memory: &cognivium_common::SharedMemoryBudget,
    transaction_memory: &cognivium_common::SharedMemoryBudget,
    shape_set_id: &str,
) -> (ShapeSetActivationRequest, ManagementResponse, usize) {
    let initial_heads = runtime.heads().unwrap();
    let missing = ShapeSetActivationRequest {
        generation: 2,
        expected_active_generation: None,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .activate_shape_set(
                "tenant-build",
                shape_set_id,
                "encrypted-shape-activate-missing",
                &missing,
            )
            .is_err()
    );
    let stale = ShapeSetActivationRequest {
        generation: 1,
        expected_active_generation: Some(99),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .activate_shape_set(
                "tenant-build",
                shape_set_id,
                "encrypted-shape-activate-stale",
                &stale,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), initial_heads);

    let request = ShapeSetActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    let catalog_pressure = reserve_all_but_one(catalog_memory);
    let before_catalog_rejection = key_activity(provider);
    let error = runtime
        .activate_shape_set(
            "tenant-build",
            shape_set_id,
            "encrypted-shape-activate",
            &request,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "SEMANTIC_CATALOG_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_catalog_rejection);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(catalog_pressure);

    let transaction_pressure = reserve_all_but_one(transaction_memory);
    let before_transaction_rejection = key_activity(provider);
    let error = runtime
        .activate_shape_set(
            "tenant-build",
            shape_set_id,
            "encrypted-shape-activate",
            &request,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "SHAPE_ACTIVATION_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_transaction_rejection);
    drop(transaction_pressure);
    assert_eq!(transaction_memory.usage().used, 0);

    let activated = runtime
        .activate_shape_set(
            "tenant-build",
            shape_set_id,
            "encrypted-shape-activate",
            &request,
        )
        .unwrap();
    assert_eq!(activated.commit_seq, initial_heads.0 + 1);
    let active_state_memory = runtime
        .shape_set_active_state_memory("tenant-build", shape_set_id)
        .unwrap();
    assert!(active_state_memory > 0);

    let before_replay = key_activity(provider);
    let replay_pressure = reserve_all_but_one(transaction_memory);
    let replay = runtime
        .activate_shape_set(
            "tenant-build",
            shape_set_id,
            "encrypted-shape-activate",
            &request,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.resource_id, activated.resource_id);
    assert_eq!(replay.trace_id, activated.trace_id);
    assert_eq!(key_activity(provider), before_replay);
    drop(replay_pressure);
    assert_eq!(transaction_memory.usage().used, 0);
    (request, activated, active_state_memory)
}

pub(super) fn activate_ontology_with_catalog_boundaries(
    runtime: &EncryptedDatabaseRuntime,
    provider: &FakeProvider,
    catalog_memory: &cognivium_common::SharedMemoryBudget,
    transaction_memory: &cognivium_common::SharedMemoryBudget,
    ontology_id: &str,
) -> (OntologyActivationRequest, ManagementResponse, usize) {
    let initial_heads = runtime.heads().unwrap();
    let missing = OntologyActivationRequest {
        generation: 2,
        expected_active_generation: None,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .activate_ontology(
                "tenant-build",
                ontology_id,
                "encrypted-ontology-activate-missing",
                &missing,
            )
            .is_err()
    );
    let stale = OntologyActivationRequest {
        generation: 1,
        expected_active_generation: Some(99),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .activate_ontology(
                "tenant-build",
                ontology_id,
                "encrypted-ontology-activate-stale",
                &stale,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), initial_heads);

    let request = OntologyActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    let catalog_pressure = reserve_all_but_one(catalog_memory);
    let before_catalog_rejection = key_activity(provider);
    let error = runtime
        .activate_ontology(
            "tenant-build",
            ontology_id,
            "encrypted-ontology-activate",
            &request,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "SEMANTIC_CATALOG_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_catalog_rejection);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(catalog_pressure);

    let transaction_pressure = reserve_all_but_one(transaction_memory);
    let before_transaction_rejection = key_activity(provider);
    let error = runtime
        .activate_ontology(
            "tenant-build",
            ontology_id,
            "encrypted-ontology-activate",
            &request,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "ONTOLOGY_ACTIVATION_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_transaction_rejection);
    drop(transaction_pressure);
    assert_eq!(transaction_memory.usage().used, 0);

    let activated = runtime
        .activate_ontology(
            "tenant-build",
            ontology_id,
            "encrypted-ontology-activate",
            &request,
        )
        .unwrap();
    assert_eq!(activated.commit_seq, initial_heads.0 + 1);
    let active_state_memory = runtime
        .ontology_active_state_memory("tenant-build", ontology_id)
        .unwrap();
    assert!(active_state_memory > 0);

    let before_replay = key_activity(provider);
    let replay_pressure = reserve_all_but_one(transaction_memory);
    let replay = runtime
        .activate_ontology(
            "tenant-build",
            ontology_id,
            "encrypted-ontology-activate",
            &request,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.resource_id, activated.resource_id);
    assert_eq!(replay.trace_id, activated.trace_id);
    assert_eq!(key_activity(provider), before_replay);
    drop(replay_pressure);
    assert_eq!(transaction_memory.usage().used, 0);
    (request, activated, active_state_memory)
}

pub(super) fn assert_query_hit(
    index: &Arc<dyn cognivium_index_api::MutableIndex>,
    snapshot: u64,
    term: &str,
    expected_claim: &str,
) {
    let mut budget = ResourceBudget::new(
        100_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-build").unwrap(),
                terms: vec![term.into()],
                mode: FullTextMode::Any,
                limit: 10,
                snapshot: CommitSeq(snapshot),
            },
            &mut budget,
        )
        .unwrap();
    assert!(
        result
            .ids
            .iter()
            .any(|candidate| candidate.as_str() == expected_claim)
    );
}

pub(super) fn assert_query_miss(
    index: &Arc<dyn cognivium_index_api::MutableIndex>,
    snapshot: u64,
    term: &str,
    expected_claim: &str,
) {
    let mut budget = ResourceBudget::new(
        100_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-build").unwrap(),
                terms: vec![term.into()],
                mode: FullTextMode::Any,
                limit: 10,
                snapshot: CommitSeq(snapshot),
            },
            &mut budget,
        )
        .unwrap();
    assert!(
        result
            .ids
            .iter()
            .all(|candidate| candidate.as_str() != expected_claim)
    );
}

pub(super) fn assert_heads(replayed: &EncryptedReplayedBootstrap, expected: u64) {
    assert_eq!(replayed.wal.head(), expected);
    assert_eq!(replayed.storage.head().unwrap(), CommitSeq(expected));
    assert_eq!(replayed.state.commit_seq, expected);
}

pub(super) fn activate_projection_set_and_assert_replay(
    runtime: &EncryptedDatabaseRuntime,
    provider: &FakeProvider,
    catalog_memory: &cognivium_common::SharedMemoryBudget,
    transaction_memory: &cognivium_common::SharedMemoryBudget,
    projection_set_id: &str,
) -> (ProjectionSetActivationRequest, ManagementResponse, usize) {
    let initial_heads = runtime.heads().unwrap();
    let missing = ProjectionSetActivationRequest {
        generation: 2,
        expected_active_generation: None,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .activate_projection_set(
                "tenant-build",
                projection_set_id,
                "encrypted-projection-activate-missing",
                &missing,
            )
            .is_err()
    );
    let wrong_cas = ProjectionSetActivationRequest {
        generation: 1,
        expected_active_generation: Some(99),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .activate_projection_set(
                "tenant-build",
                projection_set_id,
                "encrypted-projection-activate-cas",
                &wrong_cas,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    let request = ProjectionSetActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    let catalog_pressure = reserve_all_but_one(catalog_memory);
    let before_catalog_rejection = key_activity(provider);
    let error = runtime
        .activate_projection_set(
            "tenant-build",
            projection_set_id,
            "encrypted-projection-activate",
            &request,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "SEMANTIC_CATALOG_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_catalog_rejection);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(catalog_pressure);

    let transaction_pressure = reserve_all_but_one(transaction_memory);
    let before_transaction_rejection = key_activity(provider);
    let error = runtime
        .activate_projection_set(
            "tenant-build",
            projection_set_id,
            "encrypted-projection-activate",
            &request,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "PROJECTION_SET_ACTIVATION_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), initial_heads);
    assert_eq!(key_activity(provider), before_transaction_rejection);
    drop(transaction_pressure);
    assert_eq!(transaction_memory.usage().used, 0);

    let activated = runtime
        .activate_projection_set(
            "tenant-build",
            projection_set_id,
            "encrypted-projection-activate",
            &request,
        )
        .unwrap();
    assert_eq!(activated.commit_seq, initial_heads.0 + 1);
    assert_eq!(runtime.heads().unwrap(), (31, 31, 31));
    let active_state_memory = runtime
        .projection_set_active_state_memory("tenant-build", projection_set_id)
        .unwrap();
    assert!(active_state_memory > 0);
    assert_eq!(
        runtime
            .projection_set_snapshot("tenant-build", projection_set_id, 1)
            .unwrap()
            .status,
        ProjectionGenerationStatus::Active
    );
    assert_eq!(
        runtime
            .active_projection_set_generation("tenant-build", projection_set_id)
            .unwrap(),
        Some(1)
    );
    let before_replay = key_activity(provider);
    let replay = runtime
        .activate_projection_set(
            "tenant-build",
            projection_set_id,
            "encrypted-projection-activate",
            &request,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, activated.trace_id);
    assert_eq!(key_activity(provider), before_replay);
    assert_eq!(transaction_memory.usage().used, 0);
    (request, activated, active_state_memory)
}

pub(super) fn assert_reopened_projection_activation(
    runtime: &EncryptedDatabaseRuntime,
    provider: &FakeProvider,
    projection_set_id: &str,
    request: &ProjectionSetActivationRequest,
    activated: &ManagementResponse,
    expected_active_state_memory: usize,
) {
    assert_eq!(
        runtime
            .active_projection_set_generation("tenant-build", projection_set_id)
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        runtime
            .projection_set_active_state_memory("tenant-build", projection_set_id)
            .unwrap(),
        expected_active_state_memory
    );
    let before_replay = key_activity(provider);
    let replay = runtime
        .activate_projection_set(
            "tenant-build",
            projection_set_id,
            "encrypted-projection-activate",
            request,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, activated.trace_id);
    assert_eq!(key_activity(provider), before_replay);
}

pub(super) fn activation_record(activation: Activation) -> DurableRecord {
    let seq = activation.commit_seq.0;
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: seq,
        committed_at: i64::try_from(seq).unwrap(),
        tenant_id: "system".into(),
        idempotency_key: "encrypted-build-first-activation".into(),
        request_digest: Some("a".repeat(64)),
        hook_stamp: None,
        operation: IntegrationOperation::ActivateIndexGeneration {
            activation: activation.clone(),
        },
        audit: AuditEvent {
            id: "audit:encrypted-build-first-activation".into(),
            tenant_id: "system".into(),
            action: "index.generation.activate".into(),
            subject: "system".into(),
            object_ids: vec![activation.index_id.as_str().to_owned()],
            outcome: "committed".into(),
            timestamp: i64::try_from(seq).unwrap(),
            commit_seq: seq,
            hook: None,
        },
        outbox: None,
    }))
}

pub(super) fn generation_count(database_dir: &std::path::Path) -> usize {
    std::fs::read_dir(database_dir.join("index-artifacts/generations"))
        .unwrap()
        .count()
}

pub(super) fn assert_reclamation_metrics(runtime: &EncryptedDatabaseRuntime, expected: [u64; 7]) {
    let actual = runtime.reclamation_metrics();
    assert_eq!(
        [
            actual.index_generations_reclaimed_total,
            actual.index_reclaim_lease_skips_total,
            actual.index_artifact_quarantines_total,
            actual.index_artifact_quarantined_bytes_total,
            actual.index_artifact_physical_pending_total,
            actual.index_quarantine_purged_total,
            actual.index_quarantine_purged_bytes_total,
        ],
        expected
    );
}

pub(super) fn quarantine_count(database_dir: &std::path::Path) -> usize {
    std::fs::read_dir(database_dir.join("index-artifacts/quarantine"))
        .unwrap()
        .count()
}
