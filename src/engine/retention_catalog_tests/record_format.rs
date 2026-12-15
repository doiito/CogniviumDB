//! Pure persistent-wire contracts; no filesystem or provider work.
use super::*;
use cognivium_common::SharedMemoryBudget;

fn record(publish: bool, encrypted: bool, version: u16) -> IntegrationRecord {
    let mut generation = if publish {
        ready(1, 1, 1)
    } else {
        building(1, 1)
    };
    if encrypted {
        generation.artifact = ready(1, 1, 1).artifact;
        generation.artifact.as_mut().unwrap().encryption = Some(Box::new(
            cognivium_retention_catalog::RetentionArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: Digest::blake3(b"outer"),
            },
        ));
    }
    IntegrationRecord {
        decoded_memory: None,
        format_version: version,
        commit_seq: 2,
        committed_at: 7,
        tenant_id: "tenant".into(),
        idempotency_key: "format".into(),
        request_digest: None,
        hook_stamp: None,
        operation: if publish {
            IntegrationOperation::PublishRetentionGeneration { generation }
        } else {
            IntegrationOperation::RegisterRetentionGeneration { generation }
        },
        audit: AuditEvent {
            id: "audit".into(),
            tenant_id: "tenant".into(),
            action: "retention.format".into(),
            subject: "system".into(),
            object_ids: vec![],
            outcome: "success".into(),
            timestamp: 7,
            commit_seq: 2,
            hook: None,
        },
        outbox: None,
    }
}

#[test]
fn encrypted_selection_requires_its_authenticated_record_version() {
    for publish in [false, true] {
        for encrypted in [false, true] {
            for version in 0..=16 {
                assert_eq!(
                    record(publish, encrypted, version).supported_format_pair(),
                    version == if encrypted { 15 } else { 1 },
                    "publish={publish} encrypted={encrypted} version={version}"
                );
            }
        }
    }
}

#[test]
fn none_record_wire_and_legacy_roundtrip_are_unchanged() {
    for publish in [false, true] {
        let original = record(publish, false, 1);
        let bytes = serde_json::to_vec(&original).unwrap();
        let legacy_hash = if publish {
            "cef7ec304929cdd6fa3b7bf92139df0dd670521374636b2701df2b7b3dde7986"
        } else {
            "20e8a708c0a828d7168f0cf9fdc8522f7cd2af0b347da6ac195803915328237b"
        };
        assert_eq!(Digest::blake3(&bytes).value, legacy_hash);
        assert!(!String::from_utf8_lossy(&bytes).contains("encryption"));
        let recovered: IntegrationRecord = serde_json::from_slice(&bytes).unwrap();
        assert!(recovered.supported_format_pair());
        assert_eq!(serde_json::to_vec(&recovered).unwrap(), bytes);
        eprintln!(
            "RETENTION_LEGACY_RECORD_WIRE publish={publish} blake3={}",
            Digest::blake3(&bytes).value
        );
    }
}

#[test]
fn unrelated_operations_cannot_claim_the_encrypted_retention_version() {
    let mut other = record(true, false, 15);
    other.operation = IntegrationOperation::FailRetentionGeneration {
        generation: 1,
        failure_code: "failure".into(),
    };
    assert!(!other.supported_format_pair());
    other.format_version = 1;
    assert!(other.supported_format_pair());
}

#[test]
fn authenticated_decoder_keeps_the_original_parent_until_record_drop() {
    let bytes = serde_json::to_vec(&record(true, true, 15)).unwrap();
    let required = crate::security_wire::preflight(&bytes)
        .unwrap()
        .owned_bytes
        .expect("encrypted Retention has an admitted concrete decoder");
    let exact = SharedMemoryBudget::new(required);
    let decoded = crate::security_wire::decode_with(&bytes, |n| exact.reserve(n)).unwrap();
    assert!(decoded.supported_format_pair());
    assert_eq!(exact.usage().used, required);
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
    drop(decoded);
    assert_eq!(exact.usage().used, 0);
    let short = SharedMemoryBudget::new(required - 1);
    assert!(matches!(
        crate::security_wire::decode_with(&bytes, |n| short.reserve(n)),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(short.usage().peak, crate::security_wire::HEADER_OWNER_BYTES);
    assert_eq!(short.usage().used, 0);
}

#[test]
fn encrypted_decoder_rejects_wrong_pairs_and_refunds_every_owner() {
    let bytes = serde_json::to_vec(&record(true, false, 15)).unwrap();
    let required = crate::security_wire::preflight(&bytes)
        .unwrap()
        .owned_bytes
        .unwrap();
    let memory = SharedMemoryBudget::new(required);
    assert!(matches!(
        crate::security_wire::decode_with(&bytes, |n| memory.reserve(n)),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(memory.usage().used, 0);
    let mut other = record(true, false, 15);
    other.operation = IntegrationOperation::FailRetentionGeneration {
        generation: 1,
        failure_code: "failure".into(),
    };
    let bytes = serde_json::to_vec(&other).unwrap();
    assert!(crate::security_wire::preflight(&bytes).is_err());
}

#[test]
fn header_ignores_business_hook_allocations_before_retention_admission() {
    let mut value = serde_json::to_value(record(true, true, 15)).unwrap();
    value["knowledge_promotion_hook"] = serde_json::json!({"large":"x".repeat(128 * 1024)});
    let bytes = serde_json::to_vec(&value).unwrap();
    let tiny = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(matches!(
        crate::security_wire::decode_with(&bytes, |n| tiny.reserve(n)),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(tiny.usage().peak, crate::security_wire::HEADER_OWNER_BYTES);
    assert_eq!(tiny.usage().used, 0);
}
