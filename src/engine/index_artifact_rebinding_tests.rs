use std::collections::BTreeSet;

use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, FormatVersion, IndexVerificationReport, IndexWatermark,
    QueryCapability,
};
use cognivium_index_catalog::{GenerationArtifactEncryption, IndexGenerationArtifactRebinding};

use super::*;

fn binding(format_version: u16, label: &[u8]) -> GenerationArtifactEncryption {
    GenerationArtifactEncryption {
        format_version,
        encrypted_manifest_digest: Digest::blake3(label),
    }
}

fn generation() -> GenerationRecord {
    let watermark = IndexWatermark {
        base_seq: CommitSeq(0),
        delta_seq: CommitSeq(0),
        schema_generation: Generation(1),
        policy_generation: Generation(1),
    };
    GenerationRecord {
        descriptor: IndexDescriptor {
            id: IndexId::parse("claim-current").unwrap(),
            provider: ProviderId::parse("builtin.memory.hybrid").unwrap(),
            domain: Domain::Claim,
            capabilities: CapabilitySet {
                queries: BTreeSet::from([QueryCapability::Exact]),
                consistency: ConsistencyCapability::Synchronous,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(7),
            config_digest: Digest::blake3(b"config"),
        },
        provider_config: b"{\"private\":true}".to_vec(),
        state: LifecycleState::Ready,
        target_seq: CommitSeq(0),
        watermark,
        artifact: Some(GenerationArtifact {
            manifest_digest: Digest::blake3(b"logical"),
            encryption: Some(Box::new(binding(1, b"old"))),
            watermark,
            total_bytes: 4096,
            verification: IndexVerificationReport {
                checked_files: 2,
                ..IndexVerificationReport::default()
            },
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    }
}

fn rebinding(commit_seq: u64) -> IndexGenerationArtifactRebinding {
    IndexGenerationArtifactRebinding {
        index_id: IndexId::parse("claim-current").unwrap(),
        generation: Generation(7),
        logical_manifest_digest: Digest::blake3(b"logical"),
        expected_encryption: binding(1, b"old"),
        replacement_encryption: binding(2, b"new"),
        commit_seq: CommitSeq(commit_seq),
    }
}

fn durable_record(commit_seq: u64) -> IntegrationRecord {
    IntegrationRecord {
        decoded_memory: None,
        format_version: 5,
        commit_seq,
        committed_at: 1_000,
        tenant_id: "system".into(),
        idempotency_key: format!("index-rebind-{commit_seq}"),
        request_digest: Some(Digest::blake3(b"request").value),
        hook_stamp: None,
        operation: IntegrationOperation::RebindIndexGenerationArtifact {
            rebinding: rebinding(commit_seq),
        },
        audit: AuditEvent {
            id: format!("audit-{commit_seq}"),
            tenant_id: "system".into(),
            action: "index.artifact.rebind".into(),
            subject: "system".into(),
            object_ids: vec!["claim-current".into()],
            outcome: "committed".into(),
            timestamp: 1_000,
            commit_seq,
            hook: None,
        },
        outbox: None,
    }
}

fn seeded_state() -> State {
    let state = State::default();
    state
        .catalog
        .index_catalog
        .publish_ready(generation())
        .unwrap();
    state
}

fn catalog_bytes(state: &State) -> Vec<u8> {
    serde_json::to_vec(&state.catalog.index_catalog.all_records().unwrap()).unwrap()
}

#[test]
fn index_artifact_rebinding_v5_wire_and_state_replay_are_deterministic() {
    let record = durable_record(1);
    assert!(record.supported_format_pair());
    let wire = serde_json::to_vec(&record).unwrap();
    let decoded: IntegrationRecord = serde_json::from_slice(&wire).unwrap();
    assert!(decoded.supported_format_pair());
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), wire);
    let durable = DurableRecord::Integration(Box::new(record.clone()));
    let durable_wire = serde_json::to_vec(&durable).unwrap();
    let decoder_memory = cognivium_common::SharedMemoryBudget::new(128 * 1024);
    let decoded_durable =
        crate::security_wire::decode_with(&durable_wire, |bytes| decoder_memory.reserve(bytes))
            .unwrap();
    assert_eq!(serde_json::to_vec(&decoded_durable).unwrap(), durable_wire);

    let mut first = seeded_state();
    let before = first
        .catalog
        .index_catalog
        .get(&IndexId::parse("claim-current").unwrap(), Generation(7))
        .unwrap()
        .unwrap();
    persistence::apply_integration_record(&mut first, decoded).unwrap();
    let after = first
        .catalog
        .index_catalog
        .get(&IndexId::parse("claim-current").unwrap(), Generation(7))
        .unwrap()
        .unwrap();
    let mut expected = before;
    **expected
        .artifact
        .as_mut()
        .unwrap()
        .encryption
        .as_mut()
        .unwrap() = binding(2, b"new");
    assert_eq!(
        serde_json::to_vec(&after).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
    assert_eq!(after.watermark.delta_seq, CommitSeq(0));
    assert_eq!(first.commit_seq, 1);
    first.catalog.index_catalog.verify(None).unwrap();

    let rebound_catalog = catalog_bytes(&first);
    persistence::apply_integration_record(&mut first, durable_record(2)).unwrap();
    assert_eq!(catalog_bytes(&first), rebound_catalog);
    assert_eq!(first.commit_seq, 2);

    let mut second = seeded_state();
    persistence::apply_integration_record(&mut second, serde_json::from_slice(&wire).unwrap())
        .unwrap();
    persistence::apply_integration_record(&mut second, durable_record(2)).unwrap();
    assert_eq!(catalog_bytes(&first), catalog_bytes(&second));
    assert_eq!(second.commit_seq, first.commit_seq);
}

#[test]
fn index_artifact_rebinding_rejects_wrong_wire_pairs_and_unknown_fields() {
    let mut wrong_rebinding_format = durable_record(1);
    wrong_rebinding_format.format_version = 1;
    assert!(!wrong_rebinding_format.supported_format_pair());
    let mut state = seeded_state();
    let before = catalog_bytes(&state);
    assert!(persistence::apply_integration_record(&mut state, wrong_rebinding_format).is_err());
    assert_eq!(catalog_bytes(&state), before);
    assert_eq!(state.commit_seq, 0);

    let mut wrong_operation = durable_record(1);
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "consumer".into(),
        acknowledged_seq: 0,
    };
    assert!(!wrong_operation.supported_format_pair());
    let wrong_wire =
        serde_json::to_vec(&DurableRecord::Integration(Box::new(wrong_operation))).unwrap();
    assert!(crate::security_wire::preflight(&wrong_wire).is_err());

    let mut value = serde_json::to_value(durable_record(1)).unwrap();
    value["operation"]["rebinding"]["unknown"] = serde_json::json!(true);
    assert!(serde_json::from_value::<IntegrationRecord>(value).is_err());
}

#[test]
fn index_artifact_rebinding_sequence_and_cas_conflicts_are_zero_mutation() {
    for mutate in [
        |record: &mut IntegrationRecord| {
            let IntegrationOperation::RebindIndexGenerationArtifact { rebinding } =
                &mut record.operation
            else {
                unreachable!()
            };
            rebinding.commit_seq = CommitSeq(2);
        },
        |record: &mut IntegrationRecord| {
            let IntegrationOperation::RebindIndexGenerationArtifact { rebinding } =
                &mut record.operation
            else {
                unreachable!()
            };
            rebinding.expected_encryption = binding(1, b"third");
        },
    ] {
        let mut state = seeded_state();
        let before = catalog_bytes(&state);
        let mut record = durable_record(1);
        mutate(&mut record);
        assert!(persistence::apply_integration_record(&mut state, record).is_err());
        assert_eq!(catalog_bytes(&state), before);
        assert_eq!(state.commit_seq, 0);
    }
}
