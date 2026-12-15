use super::*;
use cognivium_common::{Deadline, ResourceBudget};
use std::mem::size_of;

#[test]
fn encrypted_physical_selection_survives_record_roundtrip() {
    let mut encoded = serde_json::to_value(ready(1, 10, 10)).unwrap();
    let physical = serde_json::json!({
        "format_version": 2,
        "encrypted_manifest_digest": Digest::blake3(b"encrypted-retention-manifest"),
    });
    encoded["artifact"]["encryption"] = physical.clone();
    let record: RetentionGenerationRecord = serde_json::from_value(encoded).unwrap();
    let actual = serde_json::to_value(record).unwrap();
    assert_eq!(actual["artifact"]["encryption"], physical);
}

fn encrypted(generation: u64, version: u16) -> RetentionGenerationRecord {
    let mut record = ready(generation, 10, 10);
    record.artifact.as_mut().unwrap().encryption = Some(Box::new(RetentionArtifactEncryption {
        format_version: version,
        encrypted_manifest_digest: Digest::blake3(b"encrypted-retention-manifest"),
    }));
    record
}

#[test]
fn exact_encrypted_ownership_borrows_both_digests_and_ends_on_reclamation() {
    for version in [1, 2] {
        let parent = SharedMemoryBudget::new(1024 * 1024);
        let catalog = RetentionCatalog::with_memory(&parent).unwrap();
        let record = encrypted(1, version);
        let binding = record.artifact.as_ref().unwrap();
        let physical = &binding
            .encryption
            .as_ref()
            .unwrap()
            .encrypted_manifest_digest;
        catalog.publish_ready(record.clone()).unwrap();
        let used = parent.usage().used;
        let held = parent.reserve(parent.available_bytes()).unwrap();
        assert!(
            catalog
                .owns_encrypted_artifact(Generation(1), &binding.manifest_digest, physical)
                .unwrap()
        );
        assert!(
            !catalog
                .owns_encrypted_artifact(Generation(2), &binding.manifest_digest, physical)
                .unwrap()
        );
        assert!(
            !catalog
                .owns_encrypted_artifact(Generation(1), &Digest::blake3(b"foreign"), physical)
                .unwrap()
        );
        assert!(
            !catalog
                .owns_encrypted_artifact(
                    Generation(1),
                    &binding.manifest_digest,
                    &Digest::blake3(b"foreign")
                )
                .unwrap()
        );
        assert_eq!(parent.available_bytes(), 0);
        drop(held);
        assert_eq!(parent.usage().used, used);
        catalog
            .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
            .unwrap();
        catalog.publish_ready(ready(2, 10, 10)).unwrap();
        catalog
            .activate(
                Generation(2),
                Some(Generation(1)),
                CommitSeq(12),
                CommitSeq(12),
            )
            .unwrap();
        assert!(
            catalog
                .owns_encrypted_artifact(Generation(1), &binding.manifest_digest, physical)
                .unwrap()
        );
        catalog.reclaim(&[Generation(1)], CommitSeq(13)).unwrap();
        assert!(
            !catalog
                .owns_encrypted_artifact(Generation(1), &binding.manifest_digest, physical)
                .unwrap()
        );
    }
}

#[test]
fn plaintext_binding_keeps_legacy_wire_fields_and_bytes() {
    let record = ready(1, 10, 10);
    let artifact = record.artifact.as_ref().unwrap();
    let encoded = serde_json::to_vec(artifact).unwrap();
    // These are the complete original fields, in their original wire order.
    let expected = format!(
        "{{\"manifest_digest\":{},\"total_bytes\":{},\"verification\":{},\"authority\":{},\"publication_digest\":{}}}",
        serde_json::to_string(&artifact.manifest_digest).unwrap(),
        artifact.total_bytes,
        serde_json::to_string(&artifact.verification).unwrap(),
        serde_json::to_string(&artifact.authority).unwrap(),
        serde_json::to_string(&artifact.publication_digest).unwrap(),
    );
    assert_eq!(encoded, expected.as_bytes());
    let restored: RetentionArtifactBinding = serde_json::from_slice(&encoded).unwrap();
    assert!(restored.encryption.is_none());
    restored.require_plaintext().unwrap();
    assert_eq!(serde_json::to_vec(&restored).unwrap(), encoded);
}

#[test]
fn both_physical_formats_survive_catalog_lifecycle_and_prepared_identity() {
    for version in [1, 2] {
        let catalog = RetentionCatalog::default();
        let record = encrypted(1, version);
        let original = record.artifact.clone();
        let prepared = catalog.prepare_ready(&record).unwrap();
        let mut foreign = record.clone();
        foreign
            .artifact
            .as_mut()
            .unwrap()
            .encryption
            .as_mut()
            .unwrap()
            .encrypted_manifest_digest = Digest::blake3(b"foreign-physical-selection");
        assert!(prepared.matches_ready(&record));
        assert!(!prepared.matches_ready(&foreign));
        catalog.apply_prepared(prepared).unwrap();
        catalog
            .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
            .unwrap();
        catalog.publish_ready(ready(2, 10, 10)).unwrap();
        catalog
            .activate(
                Generation(2),
                Some(Generation(1)),
                CommitSeq(12),
                CommitSeq(12),
            )
            .unwrap();
        catalog.reclaim(&[Generation(1)], CommitSeq(13)).unwrap();
        let stored = catalog.get(Generation(1)).unwrap().unwrap();
        assert_eq!(stored.artifact, original);
        assert_eq!(stored.state, RetentionLifecycleState::Reclaimed);
        let bytes = serde_json::to_vec(&stored).unwrap();
        assert_eq!(
            serde_json::from_slice::<RetentionGenerationRecord>(&bytes).unwrap(),
            stored
        );
    }
}

#[test]
fn malformed_physical_bindings_are_rejected_without_catalog_or_fee_changes() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    let baseline = parent.usage().used;
    for case in 0..9 {
        let mut record = encrypted(1, 2);
        let binding = record
            .artifact
            .as_mut()
            .unwrap()
            .encryption
            .as_mut()
            .unwrap();
        match case {
            0 => binding.format_version = 0,
            1 => binding.format_version = 3,
            2 => binding.format_version = u16::MAX,
            3 => binding.encrypted_manifest_digest.algorithm = "sha256".into(),
            4 => binding.encrypted_manifest_digest.value.clear(),
            5 => binding.encrypted_manifest_digest.value.truncate(63),
            6 => binding.encrypted_manifest_digest.value.push('0'),
            7 => binding.encrypted_manifest_digest.value = "A".repeat(64),
            _ => binding.encrypted_manifest_digest.value = "g".repeat(64),
        }
        assert_eq!(
            catalog.prepare_ready(&record).unwrap_err().code,
            "INVALID_RETENTION_GENERATION"
        );
        assert_eq!(parent.usage().used, baseline);
        assert_eq!(catalog.summary().unwrap().revision, 0);
        assert!(catalog.get(Generation(1)).unwrap().is_none());
    }
}

#[test]
fn nested_physical_binding_rejects_unknown_or_missing_wire_fields() {
    let value = serde_json::to_value(encrypted(1, 2)).unwrap();
    for field in ["format_version", "encrypted_manifest_digest"] {
        let mut changed = value.clone();
        changed["artifact"]["encryption"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(serde_json::from_value::<RetentionGenerationRecord>(changed).is_err());
    }
    let mut changed = value;
    changed["artifact"]["encryption"]["physical_path"] = "untrusted-selection".into();
    assert!(serde_json::from_value::<RetentionGenerationRecord>(changed).is_err());
}

#[test]
fn encrypted_box_and_digest_capacity_are_paid_before_copy_and_fully_refunded() {
    let plain = ready(1, 10, 10);
    let mut record = encrypted(1, 2);
    let binding = record
        .artifact
        .as_mut()
        .unwrap()
        .encryption
        .as_mut()
        .unwrap();
    binding.encrypted_manifest_digest.value.reserve_exact(4096);
    let charge = memory::record_bytes(&record).unwrap();
    assert!(
        charge
            >= memory::record_bytes(&plain).unwrap()
                + 4096
                + size_of::<RetentionArtifactEncryption>()
    );
    let sizing_parent = SharedMemoryBudget::new(1024 * 1024);
    let sizing = RetentionCatalog::with_memory(&sizing_parent).unwrap();
    let base = sizing_parent.usage().used;
    drop(sizing);
    for short in [0, 1] {
        let parent = SharedMemoryBudget::new(base + charge - short);
        let catalog = RetentionCatalog::with_memory(&parent).unwrap();
        let result = catalog.prepare_ready(&record);
        if short == 1 {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(parent.usage().used, base);
            assert_eq!(catalog.summary().unwrap().revision, 0);
        } else {
            let prepared = result.unwrap();
            assert_eq!(parent.usage().used, base + charge);
            // The original account is now full: apply must not readmit.
            catalog.apply_prepared(prepared).unwrap();
            assert_eq!(
                catalog.get(Generation(1)).unwrap().unwrap().artifact,
                record.artifact
            );
        }
        drop(catalog);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn plaintext_inventory_rejects_later_encrypted_binding_before_any_callback() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    catalog.publish_ready(encrypted(2, 2)).unwrap();
    let mut visits = 0;
    let error = catalog
        .visit_bound_artifacts(|_, _| {
            visits += 1;
            Ok::<_, ()>(())
        })
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_ENCRYPTED_ARTIFACT_REQUIRED");
    assert_eq!(visits, 0);
    for nonblocking in [false, true] {
        let mut visitor = |_, _: Option<&Digest>| {
            visits += 1;
            Ok::<_, ()>(())
        };
        let selection = &[Generation(1), Generation(2)];
        let error = if nonblocking {
            catalog.try_visit_selected_bindings(selection, &mut visitor)
        } else {
            catalog.visit_selected_bindings(selection, &mut visitor)
        }
        .unwrap_err();
        assert_eq!(error.code, "RETENTION_ENCRYPTED_ARTIFACT_REQUIRED");
        assert_eq!(visits, 0);
    }
}

#[test]
fn plaintext_reclamation_cannot_emit_an_encrypted_physical_selection() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(encrypted(1, 2)).unwrap();
    catalog.mark_failed(Generation(1), "BUILD_FAILED").unwrap();
    catalog
        .discard_failed(&[Generation(1)], CommitSeq(11))
        .unwrap();
    let mut visits = 0;
    let mut work = ResourceBudget::new(4, 4096, Deadline::unbounded());
    let error = catalog
        .visit_reclamation_page(
            RetentionReclamationPageRequest {
                after: None,
                filter: &RetentionReclamationFilter {
                    reclaimed_through: CommitSeq(11),
                    excluded_commit: None,
                },
                maximum_examined: 4,
            },
            &SharedMemoryBudget::new(64 * 1024),
            &mut work,
            |_, _| {
                visits += 1;
                Ok(())
            },
        )
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_ENCRYPTED_ARTIFACT_REQUIRED");
    assert_eq!(visits, 0);
}

#[test]
fn debug_omits_encrypted_physical_digest() {
    let record = encrypted(1, 2);
    let binding = record.artifact.unwrap().encryption.unwrap();
    assert!(!format!("{binding:?}").contains(&binding.encrypted_manifest_digest.value));
}
