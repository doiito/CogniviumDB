use super::*;

fn real_states() -> (RetentionCatalog, [RetentionGenerationRecord; 3]) {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    let ready = catalog.get(Generation(1)).unwrap().unwrap();
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    let active = catalog.get(Generation(1)).unwrap().unwrap();
    catalog.publish_ready(super::ready(2, 12, 12)).unwrap();
    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(13),
            CommitSeq(13),
        )
        .unwrap();
    let retired = catalog.get(Generation(1)).unwrap().unwrap();
    (catalog, [ready, active, retired])
}

#[test]
fn exact_catalog_roles_and_rollback_validate_without_record_or_summary_mutation() {
    let (catalog, records) = real_states();
    let before = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    let roles = [
        RetentionOpenState::Ready,
        RetentionOpenState::Active,
        RetentionOpenState::Retired,
    ];
    for (record, expected) in records.iter().zip(roles) {
        let unchanged = record.clone();
        record.validate_for_open(expected, CommitSeq(13)).unwrap();
        for other in roles {
            if other != expected {
                assert!(record.validate_for_open(other, CommitSeq(13)).is_err());
            }
        }
        assert_eq!(*record, unchanged);
    }
    assert_eq!(catalog.records().unwrap(), before);
    assert_eq!(catalog.summary().unwrap(), summary);
    catalog
        .rollback(Generation(1), Generation(2), CommitSeq(14), CommitSeq(14))
        .unwrap();
    let rolled_back = catalog.get(Generation(1)).unwrap().unwrap();
    rolled_back
        .validate_for_open(RetentionOpenState::Active, CommitSeq(14))
        .unwrap();
    assert_eq!(rolled_back.activated_at, Some(CommitSeq(14)));
    assert!(rolled_back.retired_at.is_none());
}

#[test]
fn non_openable_states_and_prefixes_fail_closed() {
    let (catalog, [ready, active, retired]) = real_states();
    for record in [ready, active, retired] {
        for state in [
            RetentionLifecycleState::Building,
            RetentionLifecycleState::Failed,
            RetentionLifecycleState::Reclaimed,
        ] {
            let mut invalid = record.clone();
            invalid.state = state;
            for role in [
                RetentionOpenState::Ready,
                RetentionOpenState::Active,
                RetentionOpenState::Retired,
            ] {
                assert!(invalid.validate_for_open(role, CommitSeq(13)).is_err());
            }
        }
    }
    let record = catalog.get(Generation(2)).unwrap().unwrap();
    assert!(
        record
            .validate_for_open(RetentionOpenState::Active, CommitSeq(12))
            .is_err()
    );
    assert!(
        record
            .validate_for_open(RetentionOpenState::Active, CommitSeq(0))
            .is_err()
    );
}

#[test]
fn every_role_rejects_corrupt_artifact_identity_and_binding() {
    let (_, records) = real_states();
    let mutations: &[fn(&mut RetentionGenerationRecord)] = &[
        |r| r.descriptor.generation = Generation(0),
        |r| r.descriptor.format.major = 0,
        |r| r.provider_config.push(b' '),
        |r| r.descriptor.capabilities.capabilities.clear(),
        |r| r.target_seq = CommitSeq(0),
        |r| r.target_seq = CommitSeq(9),
        |r| r.watermark.base_seq = CommitSeq(9),
        |r| r.watermark.delta_seq = CommitSeq(9),
        |r| r.watermark.delta_seq = CommitSeq(14),
        |r| r.artifact = None,
        |r| r.artifact.as_mut().unwrap().authority.head = 9,
        |r| r.artifact.as_mut().unwrap().authority.source_digest.value = "A".repeat(64),
        |r| r.artifact.as_mut().unwrap().total_bytes = 0,
        |r| r.artifact.as_mut().unwrap().verification.full_artifact = false,
        |r| r.artifact.as_mut().unwrap().manifest_digest.value = "A".repeat(64),
        |r| r.artifact.as_mut().unwrap().publication_digest.algorithm = "sha256".into(),
        |r| r.reclaimed_at = Some(CommitSeq(13)),
        |r| r.failure_code = Some("FAILED".into()),
    ];
    for (record, role) in records.iter().zip([
        RetentionOpenState::Ready,
        RetentionOpenState::Active,
        RetentionOpenState::Retired,
    ]) {
        for (case, mutation) in mutations.iter().enumerate() {
            let mut invalid = record.clone();
            mutation(&mut invalid);
            assert!(
                invalid.validate_for_open(role, CommitSeq(13)).is_err(),
                "role={role:?}, mutation={case}"
            );
        }
    }
}

#[test]
fn activation_and_retirement_times_cannot_be_forged_to_open() {
    let (_, [ready, active, retired]) = real_states();
    let mut invalid = ready;
    invalid.activated_at = Some(CommitSeq(10));
    assert!(
        invalid
            .validate_for_open(RetentionOpenState::Ready, CommitSeq(13))
            .is_err()
    );
    for activation in [None, Some(CommitSeq(9)), Some(CommitSeq(12))] {
        for (record, role) in [
            (&active, RetentionOpenState::Active),
            (&retired, RetentionOpenState::Retired),
        ] {
            let mut invalid = record.clone();
            invalid.activated_at = activation;
            assert!(invalid.validate_for_open(role, CommitSeq(13)).is_err());
        }
    }
    let mut invalid = active;
    invalid.retired_at = Some(CommitSeq(13));
    assert!(
        invalid
            .validate_for_open(RetentionOpenState::Active, CommitSeq(13))
            .is_err()
    );
    for retirement in [
        None,
        Some(CommitSeq(10)),
        Some(CommitSeq(11)),
        Some(CommitSeq(14)),
    ] {
        let mut invalid = retired.clone();
        invalid.retired_at = retirement;
        assert!(
            invalid
                .validate_for_open(RetentionOpenState::Retired, CommitSeq(13))
                .is_err()
        );
    }
}
