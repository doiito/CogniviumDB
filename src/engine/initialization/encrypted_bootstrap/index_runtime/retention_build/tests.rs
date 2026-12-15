use super::*;
use crate::engine::initialization::encrypted_bootstrap::{
    EncryptedBootstrap,
    tests::{FakeProvider, governor, replay_resources, resources},
};
use crate::engine::memory_consolidation_memory::MemoryConsolidationMemory;
use crate::engine::test_tempdir as tempfile;
use crate::model::{ObservationInput, ResourcePayload, ResourceWriteRequest};
use cognivium_common::Digest;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectKind,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_api::StorageEngine;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};
use zeroize::Zeroizing;

mod fixture;
use fixture::Fixture;

fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}
fn limits() -> RetentionBuildRequest {
    RetentionBuildRequest {
        deadline_ms: 30_000,
        ..Default::default()
    }
}
fn digest() -> String {
    Digest::blake3(b"actual-storage-encrypted-build-v1").value
}
fn request<'a>(digest: &'a str) -> BuildRequest<'a> {
    BuildRequest {
        authorization: None,
        subject: "system",
        generation: 1,
        key: "actual-built-ready",
        digest,
        limits: limits(),
        deadline: Deadline::unbounded(),
    }
}
fn audit(path: &Path, counts: &AtomicUsize) {
    if !path.exists() {
        return;
    }
    for entry in std::fs::read_dir(path).unwrap() {
        let p = entry.unwrap().path();
        if p.is_dir() {
            audit(&p, counts);
            continue;
        }
        let bytes = std::fs::read(&p).unwrap();
        assert!(
            !bytes
                .windows(b"secret-retention".len())
                .any(|w| w == b"secret-retention"),
            "clear payload in {p:?}"
        );
        let name = p.file_name().unwrap().to_str().unwrap();
        if [".cgs", ".run.enc", ".data", ".tree"]
            .iter()
            .any(|suffix| name.ends_with(suffix))
            && !bytes.is_empty()
        {
            assert!(bytes.starts_with(b"CGVIMM01"), "clear container in {p:?}");
            counts.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[test]
fn real_storage_four_tables_and_empty_build_commit_some_ready_and_reopen_without_clear_scratch() {
    let _physical = physical();
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        let f = Fixture::new(empty, participants);
        let runtime = Arc::downgrade(&f.runtime);
        let root = f.config.data_dir.clone();
        let audited = Arc::new(AtomicUsize::new(0));
        let observations = audited.clone();
        f.provider.set(move |context, _generate| {
            if [ObjectKind::Scratch as u8, ObjectKind::Index as u8].contains(&context[64]) {
                if let Some(runtime) = runtime.upgrade() {
                    drop(
                        runtime
                            .root_upgrade_guard()
                            .expect("KMS stays outside Engine"),
                    );
                }
                audit(&root.join("projection-scratch"), &observations);
                audit(&root.join("index-artifacts"), &observations);
            }
            Ok(())
        });
        let digest = digest();
        let concurrent_write = !empty && participants == Some(4);
        let receipt = if concurrent_write {
            let runtime = f.runtime.clone();
            test_probe::with(
                Box::new(move |_, _, _| {
                    runtime
                        .ingest(
                            "tenant",
                            "during-retention-build",
                            crate::engine::tests::input(),
                        )
                        .unwrap();
                }),
                || {
                    f.runtime
                        .build_ready_retention_generation(request(&digest), BuildFault::None)
                },
            )
            .unwrap()
        } else {
            f.runtime
                .build_ready_retention_generation(request(&digest), BuildFault::None)
                .unwrap()
        };
        let final_head = f.head + 1 + u64::from(concurrent_write);
        assert_eq!(receipt.response.commit_seq, final_head);
        assert!(!receipt.response.idempotent_replay);
        assert!(receipt.progress.io.unwrap().completed_write_bytes > 0);
        assert!(receipt.progress.physical_observation.is_some());
        assert!(audited.load(Ordering::Relaxed) > 0);
        let generation = f.generation();
        assert_eq!(generation.state, RetentionLifecycleState::Ready);
        assert_eq!(generation.target_seq.0, f.target);
        assert_eq!(
            generation.artifact.as_ref().unwrap().authority.head,
            f.target
        );
        assert!(
            generation
                .artifact
                .as_ref()
                .unwrap()
                .verification
                .full_artifact
        );
        assert_eq!(
            f.runtime
                .test_integration_record(final_head)
                .unwrap()
                .format_version,
            15
        );
        f.assert_clean_scratch();
        let before = f.provider.outputs.load(Ordering::Relaxed);
        let parent = f.parent.reserve(f.parent.available_bytes()).unwrap();
        let permit = f.runtime.retention_operations.try_acquire().unwrap();
        let replay = f
            .runtime
            .build_ready_retention_generation(
                BuildRequest {
                    deadline: Deadline::after(Duration::ZERO),
                    ..request(&digest)
                },
                BuildFault::None,
            )
            .unwrap();
        assert!(replay.response.idempotent_replay);
        assert_eq!(replay.response.trace_id, receipt.response.trace_id);
        assert_eq!(replay.progress, Default::default());
        assert_eq!(f.provider.outputs.load(Ordering::Relaxed), before);
        drop((permit, parent));
        f.assert_reopen(final_head);
    }
}

#[test]
fn actual_build_rejects_original_caps_expiry_and_busy_before_new_output_keys_or_ready() {
    let _physical = physical();
    let f = Fixture::new(false, None);
    let digest = digest();
    let before = f.provider.outputs.load(Ordering::Relaxed);
    let snapshot = f.io.snapshot().unwrap();
    let permit = f.runtime.retention_operations.try_acquire().unwrap();
    assert!(
        f.runtime
            .build_ready_retention_generation(request(&digest), BuildFault::None)
            .is_err_and(|error| matches!(error, Error::Backpressure { code, message } if code == "RETENTION_OPERATION_BUSY" && message == "encrypted Retention build is busy"))
    );
    drop(permit);
    assert!(
        f.runtime
            .build_ready_retention_generation(
                BuildRequest {
                    deadline: Deadline::after(Duration::ZERO),
                    ..request(&digest)
                },
                BuildFault::None
            )
            .is_err()
    );
    let mut invalid = limits();
    invalid.maximum_device_io_bytes = 0;
    assert!(
        f.runtime
            .build_ready_retention_generation(
                BuildRequest {
                    limits: invalid,
                    ..request(&digest)
                },
                BuildFault::None
            )
            .is_err()
    );
    assert_eq!(f.io.snapshot().unwrap(), snapshot);
    let mut short = limits();
    short.maximum_operation_memory_bytes = 1;
    assert!(
        f.runtime
            .build_ready_retention_generation(
                BuildRequest {
                    limits: short,
                    ..request(&digest)
                },
                BuildFault::None
            )
            .is_err()
    );
    assert_eq!(f.provider.outputs.load(Ordering::Relaxed), before);
    assert_eq!(f.generation().state, RetentionLifecycleState::Building);
    assert_eq!(f.runtime.heads().unwrap(), (f.head, f.head, f.head));
    f.assert_clean_scratch();
}

#[test]
fn real_output_key_refusal_unwind_and_post_publish_errors_compensate_before_same_key_retry() {
    let _physical = physical();
    for mode in 0..6 {
        let f = Fixture::new(false, Some(4));
        let baseline = f.parent.usage().used;
        let kind = if mode < 2 {
            ObjectKind::Scratch
        } else {
            ObjectKind::Index
        };
        if mode < 4 {
            let runtime = Arc::downgrade(&f.runtime);
            f.provider.set(move |context, generate| {
                if generate && context[64] == kind as u8 {
                    drop(
                        runtime
                            .upgrade()
                            .unwrap()
                            .root_upgrade_guard()
                            .expect("KMS refusal outside Engine"),
                    );
                    if mode % 2 == 1 {
                        panic!("actual output KMS unwind");
                    }
                    return Err(KeyProviderError::AccessDenied);
                }
                Ok(())
            });
        }
        let digest = digest();
        let fault = match mode {
            4 => BuildFault::AfterPublish,
            5 => BuildFault::BeforeReady,
            _ => BuildFault::None,
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            f.runtime
                .build_ready_retention_generation(request(&digest), fault)
        }));
        if mode < 4 && mode % 2 == 1 {
            assert!(outcome.is_err());
        } else {
            assert!(outcome.unwrap().is_err());
        }
        assert_eq!(f.parent.usage().used, baseline);
        assert_eq!(f.generation().state, RetentionLifecycleState::Building);
        assert_eq!(f.runtime.heads().unwrap(), (f.head, f.head, f.head));
        f.assert_clean_scratch();
        f.provider.set(|_, _| Ok(()));
        let retry = f
            .runtime
            .build_ready_retention_generation(request(&digest), BuildFault::None)
            .unwrap();
        assert_eq!(retry.response.commit_seq, f.head + 1);
        let final_head = f.head + 1;
        f.assert_reopen(final_head);
    }
}

#[test]
fn real_escaped_reader_blocks_compensation_fences_and_authenticated_restart_rebuilds_original_target()
 {
    let _physical = physical();
    let f = Fixture::new(false, None);
    let pin = Arc::new(std::sync::Mutex::new(None));
    let escaped = pin.clone();
    let digest = digest();
    let outcome = test_probe::with(
        Box::new(move |context, receipt, _| {
            let binding = cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding::new(
                receipt.format_version(),
                receipt.encrypted_manifest_digest().clone(),
            )
            .unwrap();
            *escaped.lock().unwrap() = Some(
                context
                    .store
                    .open_range_bound_until(
                        &receipt.logical_body().seed.key,
                        &binding,
                        context.deadline,
                    )
                    .unwrap(),
            );
        }),
        || {
            f.runtime
                .build_ready_retention_generation(request(&digest), BuildFault::AfterPublish)
        },
    );
    assert!(
        matches!(outcome, Err(Error::RecoveryRequired { ref code, .. }) if code=="ENCRYPTED_RETENTION_BUILD_PENDING")
    );
    assert!(f.runtime.inner.lock().unwrap().coordinator.is_fenced());
    assert_eq!(f.generation().state, RetentionLifecycleState::Building);
    drop(pin.lock().unwrap().take());
    let f = f.reopen_building();
    let result = f
        .runtime
        .build_ready_retention_generation(request(&digest), BuildFault::None)
        .unwrap();
    assert_eq!(result.response.commit_seq, f.head + 1);
    assert_eq!(f.generation().target_seq.0, f.target);
    let final_head = f.head + 1;
    f.assert_reopen(final_head);
}

#[test]
fn real_final_ready_validation_spends_the_original_build_ledger_without_refilling() {
    let _physical = physical();
    let f = Fixture::new(false, Some(4));
    let budget = Arc::new(std::sync::Mutex::new(None));
    let saved = budget.clone();
    let digest = digest();
    let result = test_probe::with(
        Box::new(move |_, _, work| {
            work.with_budget(|budget| budget.consume_candidates(budget.remaining_candidates() - 1))
                .unwrap();
            *saved.lock().unwrap() = Some(work.clone());
        }),
        || {
            f.runtime
                .build_ready_retention_generation(request(&digest), BuildFault::None)
        },
    );
    assert!(
        result.is_err(),
        "final validation must not receive a new allowance"
    );
    let work = budget.lock().unwrap().take().unwrap();
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
    drop(work);
    assert_eq!(f.generation().state, RetentionLifecycleState::Building);
    assert_eq!(f.runtime.heads().unwrap(), (f.head, f.head, f.head));
    f.assert_clean_scratch();
    let response = f
        .runtime
        .build_ready_retention_generation(request(&digest), BuildFault::None)
        .unwrap();
    assert_eq!(response.response.commit_seq, f.head + 1);
    let head = f.head + 1;
    f.assert_reopen(head);
}
