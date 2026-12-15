use std::collections::BTreeMap;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, SharedMemoryBudget, StableError};
use cognivium_retention_paged::build::RetentionExternalTableSource;
use cognivium_retention_paged::delta::{
    RetentionDeltaConfig, RetentionDeltaMutation, RetentionDeltaStore,
};
use cognivium_retention_paged::format::{RetentionKey, RetentionRecord};
use cognivium_retention_paged::publication::RetentionAuthorityBinding;
use cognivium_types::CommitSeq;

use super::catch_up::{RetentionCatchUpConfig, catch_up_retention_delta};
use super::delta::project_delta_batch;

#[test]
fn retention_projection_work_plan_is_shared_checked_and_parent_governed() {
    let bytes = super::delta::projection_scratch_bytes(32).unwrap();
    assert_eq!(
        bytes,
        2 * cognivium_retention_api::delta::retention_delta_preparation_bytes(32).unwrap()
    );
    assert!(super::delta::projection_scratch_bytes(usize::MAX).is_err());
    let parent = SharedMemoryBudget::new(bytes - 1);
    assert!(parent.reserve(bytes).is_err());
    assert_eq!(parent.usage().used, 0);
}
use super::capture::capture_authority_retention_source;
use super::source::{project_claim, project_resource};
mod source_work;
use crate::engine::authority::AuthorityRepository;
use crate::engine::{Database, DatabaseConfig};
use crate::model::{
    Claim, ClaimBatchTransitionItem, ClaimBatchTransitionRequest, ClaimStatus,
    ClaimTransitionRequest, ObservationInput, ResourceObject, ResourcePayload,
    ResourceWriteRequest, TypedValue,
};

#[test]
fn batch_transition_projects_one_bounded_delta_against_after_authority() {
    let root = persistent_directory();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let mut items = Vec::new();
    for ordinal in 0..2 {
        let mut input: ObservationInput = crate::engine::tests::input();
        input.subject = format!("batch-subject-{ordinal}");
        input.evidence.artifact_uri = format!("urn:batch-retention:{ordinal}");
        input.evidence.content_hash = format!("sha256:batch-retention-{ordinal}");
        let response = db
            .ingest("tenant", &format!("batch-create-{ordinal}"), input)
            .unwrap();
        items.push(ClaimBatchTransitionItem {
            claim_id: response.claim_ids[0].clone(),
            expected_system_from: response.commit_seq,
        });
    }
    let transitioned = db
        .transition_claims_batch(
            "tenant",
            "batch-retention-transition",
            &ClaimBatchTransitionRequest {
                items,
                new_status: ClaimStatus::Rejected,
                actor: "retention-test".into(),
                reason: "verify batch delta".into(),
            },
        )
        .unwrap();
    let head = CommitSeq(transitioned.commit_seq);
    let authority = AuthorityRepository::capture_authority(&db.storage, head.0, head.0).unwrap();
    let mut projected = None;
    let deadline = Deadline::after(Duration::from_secs(5));
    let mut evidence_work = ResourceBudget::new(1, 1024 * 1024, deadline);
    authority
        .visit_durable_records(
            CommitSeq(head.0 - 1),
            head,
            1,
            db.resource_governor.retained_memory(),
            deadline,
            &mut |record| {
                let before = AuthorityRepository::capture_authority(
                    &db.storage,
                    head.0,
                    record.commit_seq() - 1,
                )?;
                let after = AuthorityRepository::capture_authority(
                    &db.storage,
                    head.0,
                    record.commit_seq(),
                )?;
                projected = Some(project_delta_batch(
                    record,
                    before.as_ref(),
                    after.as_ref(),
                    2,
                    &mut crate::engine::authority::EvidencePointRead {
                        memory: db.resource_governor.retained_memory(),
                        maximum_payload_bytes: db
                            .resource_governor
                            .retained_memory()
                            .available_bytes(),
                        deadline: Some(deadline),
                        work: &mut evidence_work,
                    },
                )?);
                Ok(())
            },
        )
        .unwrap();
    let projected = projected.unwrap();
    assert_eq!(projected.commit_seq, head);
    assert_eq!(projected.mutations.len(), 2);
    assert!(projected.mutations.iter().all(|mutation| matches!(
        mutation,
        RetentionDeltaMutation::Put(RetentionRecord::Claim { value, .. })
            if !value.eligible_for_expiry && value.claim_system_from == head.0
    )));
}

fn persistent_directory() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("cognivium-retention-projection-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap()
}

fn artifact_request(id: &str, deadline: Option<i64>) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Artifact {
            uri: format!("urn:{id}"),
            content_digest: format!("sha256:{id}00000000"),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: deadline,
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}

fn collect(source: &RetentionExternalTableSource) -> Vec<RetentionRecord> {
    let mut output = Vec::new();
    source
        .records()
        .scan(Deadline::after(Duration::from_secs(5)), &mut |record| {
            output.push(record);
            Ok(true)
        })
        .unwrap();
    output
}

#[test]
fn profiled_sources_are_pinned_to_disk_authority_and_ignore_engine_mirrors() {
    let root = persistent_directory();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let artifact = db
        .upsert_resource(
            "tenant",
            "artifact-a",
            &artifact_request("artifact-a", Some(5_000)),
        )
        .unwrap();
    let chunk = db
        .upsert_resource(
            "tenant",
            "chunk-a",
            &ResourceWriteRequest {
                id: Some("chunk-a".into()),
                payload: ResourcePayload::Chunk {
                    artifact_id: artifact.id.clone(),
                    locator: "line:1".into(),
                    text: "durable evidence".into(),
                    content_digest: Some("sha256:chunk00000000".into()),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
    let mut input: ObservationInput = crate::engine::tests::input();
    input.evidence.artifact_id = Some(artifact.id.clone());
    input.evidence.artifact_uri = "urn:artifact-a".into();
    input.evidence.content_hash = "sha256:artifact-a00000000".into();
    let ingest = db.ingest("tenant", "bound-evidence", input).unwrap();
    let (evidence_id, claim_id) = {
        let state = db.state.read().unwrap();
        (
            state.knowledge.evidence.values().next().unwrap().id.clone(),
            state.knowledge.claims.values().next().unwrap().id.clone(),
        )
    };

    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(5));
    let source = capture_authority_retention_source(
        &db.storage,
        ingest.commit_seq,
        &memory,
        deadline,
        super::capture::test_source_work(&memory, deadline),
    )
    .unwrap();
    let profiled = cognivium_retention_paged::build::profile_retention_generation_source(
        source, &memory, deadline,
    )
    .unwrap();
    assert_eq!(profiled.authority.head, ingest.commit_seq);
    assert_ne!(
        profiled.authority.source_digest,
        Digest::from_blake3_bytes([0; 32])
    );
    assert_eq!(profiled.tables.schedule.shape().records, 1);
    assert_eq!(profiled.tables.chunk.shape().records, 1);
    assert_eq!(profiled.tables.evidence.shape().records, 1);
    assert_eq!(profiled.tables.claim.shape().records, 1);

    db.upsert_resource(
        "tenant",
        "artifact-after-capture",
        &artifact_request("artifact-after-capture", Some(6_000)),
    )
    .unwrap();
    {
        let mut state = db.state.write().unwrap();
        state.resource.resources.clear();
        state.resource.resource_versions.clear();
        state.knowledge.evidence.clear();
        state.knowledge.claims.clear();
        state.knowledge.claim_versions.clear();
    }

    let schedule = collect(&profiled.tables.schedule);
    let chunks = collect(&profiled.tables.chunk);
    let evidence = collect(&profiled.tables.evidence);
    let claims = collect(&profiled.tables.claim);
    // Capturing the same target after later writes must still select its
    // durable storage snapshot, not the new head or emptied Engine mirrors.
    let historical = capture_authority_retention_source(
        &db.storage,
        ingest.commit_seq,
        &memory,
        Deadline::unbounded(),
        super::capture::test_source_work(&memory, Deadline::unbounded()),
    )
    .unwrap();
    let historical = cognivium_retention_paged::build::profile_retention_generation_source(
        historical,
        &memory,
        Deadline::unbounded(),
    )
    .unwrap();
    assert_eq!(historical.authority, profiled.authority);
    assert_eq!(collect(&historical.tables.schedule), schedule);
    assert_eq!(collect(&historical.tables.chunk), chunks);
    assert_eq!(collect(&historical.tables.evidence), evidence);
    assert_eq!(collect(&historical.tables.claim), claims);
    assert!(matches!(
        &schedule[0],
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant,
                retention_until: 5_000,
                artifact_id,
            },
            value,
        } if tenant == "tenant"
            && artifact_id == &artifact.id
            && value.artifact_version == artifact.version
            && value.artifact_system_from == artifact.commit_seq
    ));
    assert!(matches!(
        &chunks[0],
        RetentionRecord::Chunk {
            key: RetentionKey::Chunk { artifact_id, chunk_id, .. },
            value,
        } if artifact_id == &artifact.id
            && chunk_id == &chunk.id
            && value.chunk_system_from == chunk.commit_seq
    ));
    assert!(matches!(
        &evidence[0],
        RetentionRecord::Evidence {
            key: RetentionKey::Evidence { artifact_id, evidence_id: id, .. },
            value,
        } if artifact_id == &artifact.id
            && id == &evidence_id
            && value.artifact_version == artifact.version
            && value.artifact_system_from == artifact.commit_seq
            && value.evidence_system_from == ingest.commit_seq
    ));
    assert!(matches!(
        &claims[0],
        RetentionRecord::Claim {
            key: RetentionKey::Claim { evidence_id: id, claim_id: claim, .. },
            value,
        } if id == &evidence_id
            && claim == &claim_id
            && value.claim_system_from == ingest.commit_seq
            && value.eligible_for_expiry
    ));
}

#[test]
fn legacy_schedule_and_claim_expansion_follow_the_frozen_projection_rules() {
    let legacy = ResourceObject {
        id: "legacy".into(),
        tenant_id: "tenant".into(),
        payload: ResourcePayload::Artifact {
            uri: "urn:legacy".into(),
            content_digest: "sha256:legacy00000000".into(),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("legacy".into()),
            retention_until: None,
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        version: 1,
        system_from: 3,
        system_to: None,
        deleted: false,
    };
    assert!(
        project_resource(
            cognivium_retention_paged::format::RetentionTable::Schedule,
            3,
            &legacy,
        )
        .unwrap()
        .is_none()
    );

    let claim = Claim {
        id: "claim".into(),
        tenant_id: "tenant".into(),
        subject: "s".into(),
        predicate: "p".into(),
        object: TypedValue::String("o".into()),
        status: ClaimStatus::Rejected,
        valid_from: 0,
        valid_to: None,
        system_from: 4,
        system_to: None,
        evidence_ids: vec!["e2".into(), "e1".into()],
        confidence: 1.0,
        text: String::new(),
        embedding: Vec::new(),
        observation_id: "observation".into(),
        attributes: BTreeMap::new(),
        superseded_by: None,
    };
    let mut records = Vec::new();
    assert!(
        project_claim(4, &claim, &mut |record| {
            records.push(record);
            Ok(true)
        })
        .unwrap()
    );
    assert_eq!(records.len(), 2);
    assert!(records.iter().all(|record| matches!(
        record,
        RetentionRecord::Claim { value, .. } if !value.eligible_for_expiry
    )));
}

#[test]
fn historical_authority_stream_and_downstream_failure_fail_closed() {
    let root = persistent_directory();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let first = db
        .upsert_resource(
            "tenant",
            "artifact",
            &artifact_request("artifact", Some(5_000)),
        )
        .unwrap();
    db.upsert_resource(
        "tenant",
        "artifact-two",
        &artifact_request("artifact-two", Some(6_000)),
    )
    .unwrap();
    let historical = AuthorityRepository::capture_authority(&db.storage, 2, 1).unwrap();
    let error = historical
        .visit_current_resources(Deadline::after(Duration::from_secs(5)), &mut |_| Ok(true))
        .unwrap_err();
    assert!(matches!(error, crate::Error::Conflict(_)));
    let error = historical
        .visit_durable_records(
            CommitSeq(0),
            CommitSeq(1),
            1,
            db.resource_governor.retained_memory(),
            Deadline::after(Duration::from_secs(5)),
            &mut |_| Ok(()),
        )
        .unwrap_err();
    assert!(matches!(error, crate::Error::Conflict(_)));

    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(5));
    let source = capture_authority_retention_source(
        &db.storage,
        2,
        &memory,
        deadline,
        super::capture::test_source_work(&memory, deadline),
    )
    .unwrap();
    let profiled = cognivium_retention_paged::build::profile_retention_generation_source(
        source, &memory, deadline,
    )
    .unwrap();
    let error = profiled
        .tables
        .schedule
        .records()
        .scan(Deadline::after(Duration::from_secs(5)), &mut |_| {
            Err(StableError::new("TEST_RETENTION_SINK", "stop"))
        })
        .unwrap_err();
    assert_eq!(error.code, "TEST_RETENTION_SINK");
    assert_eq!(profiled.authority.head, 2);
    assert_eq!(first.commit_seq, 1);
}

#[test]
fn durable_delta_projection_is_exact_and_prefix_retry_is_lineage_checked() {
    let root = persistent_directory();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let artifact = db
        .upsert_resource(
            "tenant",
            "artifact-base",
            &artifact_request("artifact-a", Some(5_000)),
        )
        .unwrap();
    db.upsert_resource(
        "tenant",
        "chunk-base",
        &ResourceWriteRequest {
            id: Some("chunk-a".into()),
            payload: ResourcePayload::Chunk {
                artifact_id: artifact.id.clone(),
                locator: "line:1".into(),
                text: "retention evidence".into(),
                content_digest: Some("sha256:chunk00000000".into()),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let mut input: ObservationInput = crate::engine::tests::input();
    input.evidence.artifact_id = Some(artifact.id.clone());
    input.evidence.artifact_uri = "urn:artifact-a".into();
    input.evidence.content_hash = "sha256:artifact-a00000000".into();
    let ingest = db.ingest("tenant", "retention-evidence", input).unwrap();
    assert_eq!(ingest.commit_seq, 3);
    let claim_id = ingest.claim_ids[0].clone();

    let base_snapshot = AuthorityRepository::capture_authority(&db.storage, 3, 3).unwrap();
    let base_source = base_snapshot.projection_source().unwrap();
    let base_authority = RetentionAuthorityBinding {
        head: base_source.head(),
        source_digest: Digest::from_blake3_bytes(base_source.digest()),
    };

    let mut update = artifact_request("artifact-a", Some(6_000));
    update.expected_version = Some(artifact.version);
    let updated = db
        .upsert_resource("tenant", "artifact-move", &update)
        .unwrap();
    assert_eq!(updated.commit_seq, 4);
    db.upsert_resource(
        "tenant",
        "unrelated-entity",
        &ResourceWriteRequest {
            id: Some("entity-a".into()),
            payload: ResourcePayload::Entity {
                canonical_id: "entity-a".into(),
                entity_type: "test".into(),
                state: "active".into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let claim_system_from = db
        .state
        .read()
        .unwrap()
        .knowledge
        .claims
        .get(&claim_id)
        .unwrap()
        .system_from;
    let transitioned = db
        .transition_claim(
            "tenant",
            &claim_id,
            "retention-claim-reject",
            &ClaimTransitionRequest {
                expected_system_from: claim_system_from,
                new_status: ClaimStatus::Rejected,
                superseded_by: None,
                actor: "retention-test".into(),
                reason: "verify delta projection".into(),
            },
        )
        .unwrap();
    assert_eq!(transitioned.commit_seq, 6);

    let head = CommitSeq(6);
    let fixed = AuthorityRepository::capture_authority(&db.storage, head.0, head.0).unwrap();
    let mut batches = Vec::new();
    let deadline = Deadline::after(Duration::from_secs(5));
    let mut evidence_work = ResourceBudget::new(3, 1024 * 1024, deadline);
    fixed
        .visit_durable_records(
            CommitSeq(3),
            head,
            2,
            db.resource_governor.retained_memory(),
            deadline,
            &mut |record| {
                let before = AuthorityRepository::capture_authority(
                    &db.storage,
                    head.0,
                    record.commit_seq() - 1,
                )?;
                let after = AuthorityRepository::capture_authority(
                    &db.storage,
                    head.0,
                    record.commit_seq(),
                )?;
                batches.push(project_delta_batch(
                    record,
                    before.as_ref(),
                    after.as_ref(),
                    32,
                    &mut crate::engine::authority::EvidencePointRead {
                        memory: db.resource_governor.retained_memory(),
                        maximum_payload_bytes: db
                            .resource_governor
                            .retained_memory()
                            .available_bytes(),
                        deadline: Some(deadline),
                        work: &mut evidence_work,
                    },
                )?);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(batches.len(), 3);
    assert_eq!(batches[0].mutations.len(), 2);
    assert!(batches[0].mutations.iter().any(|mutation| matches!(
        mutation,
        RetentionDeltaMutation::Delete(RetentionKey::Schedule {
            retention_until: 5_000,
            artifact_id,
            ..
        }) if artifact_id == "artifact-a"
    )));
    assert!(batches[0].mutations.iter().any(|mutation| matches!(
        mutation,
        RetentionDeltaMutation::Put(RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                retention_until: 6_000,
                artifact_id,
                ..
            },
            ..
        }) if artifact_id == "artifact-a"
    )));
    assert!(batches[1].mutations.is_empty());
    assert!(matches!(
        batches[2].mutations.as_slice(),
        [RetentionDeltaMutation::Put(RetentionRecord::Claim { value, .. })]
            if !value.eligible_for_expiry && value.claim_system_from == 6
    ));

    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let delta_config = RetentionDeltaConfig {
        maximum_entries: 128,
        maximum_batch_mutations: 32,
        maximum_overlay_bytes: 32 * 1024 * 1024,
    };
    let catch_up_config = RetentionCatchUpConfig {
        maximum_commits: 16,
        maximum_mutations_per_commit: 32,
        durable_record_batch_rows: 2,
    };
    let store = RetentionDeltaStore::new(CommitSeq(3), delta_config, &memory).unwrap();
    let mut short_budget = ResourceBudget::new(3, 0, Deadline::after(Duration::from_secs(5)));
    let error = catch_up_retention_delta(
        &db.storage,
        &store,
        &memory,
        &base_authority,
        head,
        catch_up_config,
        Deadline::after(Duration::from_secs(5)),
        &mut short_budget,
    )
    .unwrap_err();
    assert!(matches!(error, crate::Error::Backpressure { .. }));
    assert_eq!(store.watermark(), CommitSeq(4));

    let mut retry_budget = ResourceBudget::new(1_000, 0, Deadline::after(Duration::from_secs(5)));
    let report = catch_up_retention_delta(
        &db.storage,
        &store,
        &memory,
        &base_authority,
        head,
        catch_up_config,
        Deadline::after(Duration::from_secs(5)),
        &mut retry_budget,
    )
    .unwrap();
    assert_eq!(report.previous_delta_seq, CommitSeq(4));
    assert_eq!(report.delta_seq, head);
    assert_eq!(report.examined_commits, 3);
    assert_eq!(report.applied_commits, 2);
    assert_eq!(report.applied_mutations, 1);
    assert_eq!(
        report.delta_lineage_digest,
        store.lineage().unwrap().digest()
    );

    let rebuilt = RetentionDeltaStore::new(CommitSeq(3), delta_config, &memory).unwrap();
    let mut rebuild_budget = ResourceBudget::new(1_000, 0, Deadline::after(Duration::from_secs(5)));
    let rebuilt_report = catch_up_retention_delta(
        &db.storage,
        &rebuilt,
        &memory,
        &base_authority,
        head,
        catch_up_config,
        Deadline::after(Duration::from_secs(5)),
        &mut rebuild_budget,
    )
    .unwrap();
    assert_eq!(rebuilt_report.applied_commits, 3);
    assert_eq!(rebuilt_report.applied_mutations, 3);
    assert_eq!(rebuilt.lineage().unwrap(), store.lineage().unwrap());
    assert_eq!(
        rebuilt.snapshot().unwrap().len(),
        store.snapshot().unwrap().len()
    );

    let wrong = RetentionDeltaStore::new(CommitSeq(3), delta_config, &memory).unwrap();
    let wrong_binding = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"wrong-authority-prefix"),
    };
    let mut wrong_budget = ResourceBudget::new(1_000, 0, Deadline::after(Duration::from_secs(5)));
    assert!(matches!(
        catch_up_retention_delta(
            &db.storage,
            &wrong,
            &memory,
            &wrong_binding,
            head,
            catch_up_config,
            Deadline::after(Duration::from_secs(5)),
            &mut wrong_budget,
        ),
        Err(crate::Error::Corruption { .. })
    ));
    assert_eq!(wrong.watermark(), CommitSeq(3));

    let tiny_memory = SharedMemoryBudget::new(1);
    // The publication coordinator is now paid before allocating its Arc.
    // Preserve the original one-byte cap: refusal precedes catch-up itself.
    assert_eq!(
        RetentionDeltaStore::new(CommitSeq(3), delta_config, &tiny_memory)
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(tiny_memory.usage().used, 0);
    // Keep the original catch-up pressure boundary as well: a fully paid store
    // with just one byte left must reject scratch before advancing its root.
    let pressured = RetentionDeltaStore::new(CommitSeq(3), delta_config, &memory).unwrap();
    let baseline = memory.usage().used;
    let pressure = memory.reserve(memory.available_bytes() - 1).unwrap();
    let mut tiny_budget = ResourceBudget::new(1_000, 0, Deadline::after(Duration::from_secs(5)));
    assert!(matches!(
        catch_up_retention_delta(
            &db.storage,
            &pressured,
            &memory,
            &base_authority,
            head,
            catch_up_config,
            Deadline::after(Duration::from_secs(5)),
            &mut tiny_budget,
        ),
        Err(crate::Error::Backpressure { .. })
    ));
    assert_eq!(pressured.watermark(), CommitSeq(3));
    drop(pressure);
    assert_eq!(memory.usage().used, baseline);
}
