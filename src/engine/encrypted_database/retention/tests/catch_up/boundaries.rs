use super::*;
use cognivium_common::ResourceBudget;
use cognivium_retention_control_api::MAX_RETENTION_CATCH_UP_RESPONSE_BYTES;

#[test]
fn actual_original_response_and_ancestor_capture_exact_short_boundaries_refund_without_artifact_io()
{
    let _physical = physical();
    let f = Fixture::new(true, None, false);
    prepare(&f);
    let retained = f.db.resources.resource_governor.retained_memory().clone();
    let response = f.db.resources.retention_control_memory.clone();
    let baseline = retained.usage().used;
    let mut limited = request();
    limited.limits.maximum_device_io_bytes = 1;
    // No provider/KMS work may precede the original metadata/declared byte checks.
    f.provider.set(|context, generate| {
        assert!(generate || context[64] != cognivium_envelope_crypto::ObjectKind::Index as u8);
    });
    let capture_bytes = 3 * 64 * 1024
        + 16 * 1024
        + std::mem::size_of::<crate::engine::initialization::EncryptedRetentionCandidate<'_>>();
    for short in [false, true] {
        let leave = capture_bytes + MAX_RETENTION_CATCH_UP_RESPONSE_BYTES - usize::from(short);
        let held = retained
            .reserve(retained.available_bytes() - leave)
            .unwrap();
        let error =
            f.db.catch_up_retention_generation("system", &limited, &scope(), Deadline::unbounded())
                .unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. }
            if code == if short { "MEMORY_BUDGET_EXCEEDED" } else { "RETENTION_CATCH_UP_LIMIT" }),
            "{error:?}; short={short}"
        );
        assert_eq!(response.usage().used, 0);
        drop(held);
        assert_eq!(retained.usage().used, baseline);
    }
    for short in [false, true] {
        let leave = MAX_RETENTION_CATCH_UP_RESPONSE_BYTES - usize::from(short);
        let held = response
            .reserve(response.available_bytes() - leave)
            .unwrap();
        let error =
            f.db.catch_up_retention_generation("system", &limited, &scope(), Deadline::unbounded())
                .unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. }
            if code == if short { "RETENTION_READ_MEMORY" } else { "RETENTION_CATCH_UP_LIMIT" }),
            "{error:?}; short={short}"
        );
        drop(held);
        assert_eq!(response.usage().used, 0);
        assert_eq!(retained.usage().used, baseline);
    }
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 2);
    f.db.ready().unwrap();
}

#[test]
fn actual_physical_lease_original_expiration_and_cumulative_suffix_limit_are_not_replenished() {
    let _physical = physical();
    let f = Fixture::new(true, None, false);
    prepare(&f);
    let actual = f.db.runtime.test_integration_record(f.head + 2).unwrap();
    let crate::model::IntegrationOperation::PublishRetentionGeneration { generation } =
        actual.operation
    else {
        panic!("actual physical Some Ready");
    };
    let binding = generation.artifact.unwrap();
    let encryption = binding.encryption.unwrap();
    let physical = cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding::new(
        encryption.format_version,
        encryption.encrypted_manifest_digest,
    )
    .unwrap();
    let store = f.db.runtime.test_retention_artifact_store().unwrap();
    let key = cognivium_index_api::ArtifactKey {
        index_id: cognivium_types::IndexId::parse("retention").unwrap(),
        generation: generation.descriptor.generation,
    };
    let claim = || {
        store.prepare_reclamation_bound(
            &key,
            &binding.manifest_digest,
            &physical,
            &mut ResourceBudget::new(
                100,
                64 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
    };
    drop(claim().unwrap());
    let retained = f.db.resources.resource_governor.retained_memory().clone();
    let baseline = retained.usage().used;
    let endpoint = Deadline::after(Duration::from_secs(5));
    let caught =
        f.db.catch_up_retention_generation("system", &request(), &scope(), endpoint)
            .unwrap();
    let before = caught.response().unwrap();
    assert_eq!(claim().unwrap_err().code, "ARTIFACT_GENERATION_BUSY");
    std::thread::sleep(endpoint.remaining() + Duration::from_millis(1));
    assert!(matches!(caught.response(), Err(Error::DeadlineExceeded)));
    assert!(matches!(caught.advance(), Err(Error::DeadlineExceeded)));
    assert_eq!(retained.usage().used, baseline);
    assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
    drop(claim().unwrap());
    let mut bounded = request();
    bounded.limits.maximum_tail_commits = usize::try_from(before.examined_commits).unwrap();
    let caught =
        f.db.catch_up_retention_generation("system", &bounded, &scope(), Deadline::unbounded())
            .unwrap();
    assert_eq!(
        caught.response().unwrap().examined_commits,
        before.examined_commits
    );
    f.db.ingest(
        "tenant",
        "exceed-original-total-suffix",
        crate::engine::tests::input(),
    )
    .unwrap();
    assert!(
        matches!(caught.advance(), Err(Error::Backpressure {code, ..}) if code == "RETENTION_CATCH_UP_LIMIT")
    );
    assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
    drop(claim().unwrap());
    let retry =
        f.db.catch_up_retention_generation("system", &request(), &scope(), Deadline::unbounded())
            .unwrap();
    assert_eq!(
        retry.response().unwrap().observed_head,
        before.observed_head + 1
    );
    drop((retry, store));
    f.reopen(before.observed_head + 1);
}
