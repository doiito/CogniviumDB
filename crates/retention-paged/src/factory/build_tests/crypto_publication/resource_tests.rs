use super::*;
use cognivium_index_artifact_local::{
    EncryptedWorkspacePublicationPlan, EncryptedWorkspaceResourceLimits,
};

fn physical<'a>(
    case: &'a EncryptedFixture,
    prepared: &PreparedRetentionBuild,
    participants: Option<usize>,
) -> EncryptedWorkspacePublicationPlan<'a> {
    let plan = prepared.plan().workspace;
    case.store
        .prepare_workspace_publication(
            &prepared.plan().seed,
            plan,
            EncryptedWorkspaceResourceLimits {
                maximum_live_readers: plan.final_file_count as usize
                    + plan.maximum_scratch_entries as usize,
                maximum_rewrite_lag_bytes: 0,
                maximum_pinned_scratch_bytes: 0,
            },
            participants.map(|n| (&case.fixture.memory, n)),
            case.fixture.deadline,
        )
        .unwrap()
}
fn prices(plan: &EncryptedWorkspacePublicationPlan<'_>) -> RetentionPublicationResources {
    RetentionPublicationResources {
        maximum_workspace_bytes: plan.quote().maximum_workspace_bytes(),
        additional_memory_bytes: plan.quote().maximum_additional_memory_bytes(),
    }
}

#[test]
fn unpadded_physical_quote_accepts_exact_caps_and_rejects_each_one_byte_short() {
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        run_fixture(EncryptedFixture::with_source_mode(0, empty), |case| {
            let f = &case.fixture;
            let baseline = f.memory.usage().used;
            let before_io = f.governor.snapshot().unwrap();
            let reference = case
                .registry
                .prepare_build(f.request(), f.verification.clone())
                .unwrap();
            let physical = physical(case, &reference, participants);
            let price = prices(&physical);
            let ticket = reference
                .admit_publication_resources(price, || physical.preflight())
                .unwrap();
            let exact = RetentionBuildLimits {
                maximum_operation_memory_bytes: ticket.maximum_operation_memory_bytes(),
                maximum_workspace_bytes: price.maximum_workspace_bytes,
                maximum_combined_device_bytes: ticket.maximum_combined_device_bytes(),
                ..f.request().limits
            };
            let static_layout = crate::build::plan_retention_generation(
                generation_config(),
                f.factory.resources.codecs(),
            )
            .unwrap();
            assert!(exact.maximum_workspace_bytes < static_layout.maximum_workspace_bytes);
            for field in 0..3 {
                let mut request = f.request();
                request.limits = exact;
                match field {
                    0 => request.limits.maximum_operation_memory_bytes -= 1,
                    1 => request.limits.maximum_workspace_bytes -= 1,
                    _ => request.limits.maximum_combined_device_bytes -= 1,
                }
                let prepared = case
                    .registry
                    .prepare_build(request, f.verification.clone())
                    .unwrap();
                let error = prepared
                    .admit_publication_resources(price, || panic!("cap before physical IO"))
                    .unwrap_err();
                assert_eq!(error.code, "RETENTION_OPEN_LIMIT");
                assert!(error.retryable);
            }
            let mut request = f.request();
            request.limits = exact;
            let prepared = case
                .registry
                .prepare_build(request, f.verification.clone())
                .unwrap();
            let admitted = prepared
                .admit_publication_resources(price, || physical.preflight())
                .unwrap();
            assert_eq!(
                admitted.maximum_operation_memory_bytes(),
                exact.maximum_operation_memory_bytes
            );
            assert_eq!(
                admitted.maximum_combined_device_bytes(),
                exact.maximum_combined_device_bytes
            );
            assert_eq!(f.governor.snapshot().unwrap(), before_io);
            assert_eq!(case.keys.generates.load(Ordering::Relaxed), 0);
            assert_eq!(case.generations(), 0);
            drop((admitted, prepared, ticket, physical, reference));
            assert_eq!(f.memory.usage().used, baseline);
        });
    }
}

#[test]
fn quoted_four_table_publication_admits_real_physical_memory_and_final_loader_before_kms() {
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        run_fixture(EncryptedFixture::with_source_mode(0, empty), |case| {
            let f = &case.fixture;
            let baseline = f.memory.usage().used;
            let prepared = case
                .registry
                .prepare_build(f.request(), f.verification.clone())
                .unwrap();
            let physical = physical(case, &prepared, participants);
            let quote = physical.quote();
            let before_io = f.governor.snapshot().unwrap();
            let admission = prepared
                .admit_publication_resources(prices(&physical), || physical.preflight())
                .unwrap();
            assert_eq!(f.governor.snapshot().unwrap(), before_io);
            assert_eq!(case.keys.generates.load(Ordering::Relaxed), 0);
            let io = f
                .governor
                .observe_scoped_operation(
                    &f.memory,
                    cognivium_resource_governor::DeviceIoOperationLimits {
                        maximum_admitted_data_bytes: 512 * 1024 * 1024,
                        maximum_metadata_operations: 100_000,
                    },
                    f.deadline,
                )
                .unwrap();
            let mut owner = None;
            let verified = io
                .run(|| {
                    prepared.publish_and_open_with_resource_admission(
                        &admission,
                        || physical.preflight(),
                        &mut owner,
                        |seed, producer| {
                            assert_eq!(seed, physical.seed());
                            let publication = physical.publish_for_catalog(producer)?;
                            let (publication, output, workspace) = publication.into_catalog_parts();
                            let artifacts = ArtifactWorkspacePublishedArtifacts {
                                manifest: ArtifactManifest {
                                    body: publication.receipt().logical_body().clone(),
                                    manifest_digest: publication
                                        .receipt()
                                        .logical_manifest_digest()
                                        .clone(),
                                },
                                output,
                                workspace,
                            };
                            Ok(RetentionWorkspacePublication::new(publication, artifacts))
                        },
                        |publication, key, digest, work| {
                            physical.open_range(publication, key, digest, work.deadline())
                        },
                    )
                })
                .unwrap();
            assert!(verified.opened().verification.full_artifact);
            assert_eq!(verified.manifest().body.files.len(), 8);
            case.audit.inspect();
            if empty {
                assert_eq!(case.audit.sort.load(Ordering::Relaxed), 0);
            } else {
                assert!(case.audit.sort.load(Ordering::Relaxed) > 0);
            }
            // Even an empty table creates an authenticated locator header.
            assert!(case.audit.locator.load(Ordering::Relaxed) > 0);
            assert!(quote.maximum_workspace_bytes() <= admission.maximum_combined_device_bytes());
            eprintln!(
                "RETENTION_PHYSICAL_ADMISSION quote={quote:?} total_memory={} total_device={} io={:?}",
                admission.maximum_operation_memory_bytes(),
                admission.maximum_combined_device_bytes(),
                io.receipt()
            );
            drop(verified);
            let (publication, planning) = owner.take().unwrap().into_parts();
            publication
                .quarantine("quoted Paged native control")
                .unwrap();
            drop((planning, admission, physical, io));
            case.assert_staging_clean();
            assert_eq!(f.memory.usage().used, baseline);
        });
    }
}

#[test]
fn quoted_resource_short_caps_foreign_ticket_and_post_prepare_competition_refuse_before_io() {
    with_fixture(0, |case| {
        let f = &case.fixture;
        let reference = case
            .registry
            .prepare_build(f.request(), f.verification.clone())
            .unwrap();
        // A declared pinned-scratch allowance must itself fit the original
        // request. Make it exceed the static layout floor so a one-byte-short
        // physical workspace cap reaches the physical admission boundary.
        let static_layout = crate::build::plan_retention_generation(
            generation_config(),
            f.factory.resources.codecs(),
        )
        .unwrap();
        let physical = case
            .store
            .prepare_workspace_publication(
                &reference.plan().seed,
                reference.plan().workspace,
                EncryptedWorkspaceResourceLimits {
                    maximum_live_readers: 9,
                    maximum_rewrite_lag_bytes: 0,
                    maximum_pinned_scratch_bytes: static_layout.maximum_workspace_bytes,
                },
                Some((&f.memory, 4)),
                f.deadline,
            )
            .unwrap();
        let q = prices(&physical);
        let reference_ticket = reference
            .admit_publication_resources(q, || physical.preflight())
            .unwrap();
        let total_memory = reference_ticket.maximum_operation_memory_bytes();
        let total_device = reference_ticket.maximum_combined_device_bytes();
        let base_memory = total_memory as usize - q.additional_memory_bytes;
        for mode in 0..3 {
            let mut request = f.request();
            match mode {
                0 => request.limits.maximum_workspace_bytes = q.maximum_workspace_bytes - 1,
                1 => request.limits.maximum_combined_device_bytes = total_device - 1,
                _ => request.limits.maximum_operation_memory_bytes = total_memory - 1,
            }
            let prepared = case
                .registry
                .prepare_build(request, f.verification.clone())
                .unwrap();
            assert_eq!(
                prepared
                    .admit_publication_resources(q, || panic!(
                        "cap must reject before physical probes"
                    ))
                    .unwrap_err()
                    .code,
                "RETENTION_OPEN_LIMIT"
            );
        }
        let other = case
            .registry
            .prepare_build(f.request(), f.verification.clone())
            .unwrap();
        let mut owner: Option<RetentionPublicationOwner<()>> = None;
        assert_eq!(
            other
                .publish_and_open_with_resource_admission(
                    &reference_ticket,
                    || panic!("foreign ticket must reject before physical admission"),
                    &mut owner,
                    |_, _| panic!("foreign ticket must reject before publication"),
                    |_, _, _, _| panic!("foreign ticket must reject before load"),
                )
                .unwrap_err()
                .code,
            "RETENTION_OPEN_CONTRACT"
        );
        let before_io = f.governor.snapshot().unwrap();
        let keep_free = base_memory.max(q.additional_memory_bytes);
        let pressure = f
            .memory
            .reserve(f.memory.available_bytes() - keep_free)
            .unwrap();
        // Each isolated probe fits. Their simultaneous actual account charges
        // do not; checking the three original pools sequentially is incorrect.
        drop(f.memory.reserve(base_memory).unwrap());
        physical.preflight().unwrap();
        assert_eq!(
            reference
                .admit_publication_resources(q, || physical.preflight())
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(
            reference
                .publish_and_open_with_resource_admission(
                    &reference_ticket,
                    || physical.preflight(),
                    &mut owner,
                    |_, _| panic!("new competition must refuse before KMS"),
                    |_, _, _, _| panic!("new competition must refuse before load"),
                )
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert!(owner.is_none());
        assert_eq!(f.governor.snapshot().unwrap(), before_io);
        assert_eq!(case.keys.generates.load(Ordering::Relaxed), 0);
        drop(pressure);
    });
}
