use super::*;
use crate::engine::test_tempdir as tempfile;
use crate::engine::{Database, DatabaseConfig, DatabaseEncryptionConfig, DatabaseRuntime};
use crate::model::{ResourcePayload, ResourceWriteRequest};
use cognivium_retention_control_api::RetentionRegisterRequest;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
#[cfg(unix)]
mod aggregate;
mod backup;
mod catch_up;
mod continuations;
mod existing_switch;
mod first_activation;
mod fixture;
mod http;
mod key_audit;
mod native_switch;
mod recovery;
pub(in crate::engine) mod switch_visibility;
use fixture::Fixture;
fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}
fn scope() -> RetentionManageScope {
    RetentionManageScope::new("retention-admin-\"审计\"", 7, [5; 32]).unwrap()
}
fn register() -> RetentionRegisterRequest {
    serde_json::from_str(
        r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
    )
    .unwrap()
}
fn build() -> RetentionBuildRequest {
    RetentionBuildRequest {
        deadline_ms: 30_000,
        ..Default::default()
    }
}
fn actual_subject(db: &EncryptedDatabase, seq: u64) -> String {
    db.runtime
        .test_integration_record(seq)
        .unwrap()
        .audit
        .subject
}

#[test]
fn public_registration_and_real_build_use_original_scope_digest_audit_and_authenticated_reopen() {
    let _physical = physical();
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        let f = Fixture::new(empty, participants, false);
        let scope = scope();
        let weak = Arc::downgrade(&f.db);
        let callbacks = Arc::new(AtomicUsize::new(0));
        let observed = callbacks.clone();
        f.provider.set(move |context, generate| {
            if let Some(db) = weak.upgrade() {
                assert!(
                    db.runtime.test_retention_engine_available(),
                    "provider must be outside Engine: kind={} generate={generate}",
                    context[64]
                );
                observed.fetch_add(1, Ordering::Relaxed);
            }
        });
        let registered =
            f.db.register_retention_generation(
                "system",
                "registered-public",
                &register(),
                &scope,
                Deadline::unbounded(),
            )
            .unwrap();
        assert_eq!(
            (registered.view().generation, registered.view().commit_seq),
            (1, f.head + 1)
        );
        assert_eq!(actual_subject(&f.db, f.head + 1), scope.subject());
        let registration = f.db.runtime.test_integration_record(f.head + 1).unwrap();
        assert_eq!(registration.format_version, 1);
        let first =
            f.db.build_retention_generation(
                "system",
                1,
                "built-public",
                &build(),
                &scope,
                Deadline::unbounded(),
            )
            .unwrap();
        assert_eq!(first.view().commit_seq, f.head + 2);
        assert_eq!(first.view().state, RetentionLifecycleState::Ready);
        assert!(first.progress().io.unwrap().completed_write_bytes > 0);
        assert!(first.progress().physical_observation.is_some());
        assert_eq!(actual_subject(&f.db, f.head + 2), scope.subject());
        assert_eq!(
            f.db.runtime
                .test_integration_record(f.head + 2)
                .unwrap()
                .format_version,
            15
        );
        let outputs = f.provider.outputs.load(Ordering::Relaxed);
        let replay =
            f.db.build_retention_generation(
                "system",
                1,
                "built-public",
                &build(),
                &scope,
                Deadline::after(std::time::Duration::ZERO),
            )
            .unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().trace_id, first.view().trace_id);
        assert_eq!(replay.progress(), Default::default());
        assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
        assert!(callbacks.load(Ordering::Relaxed) > 0);
        for other in [
            RetentionManageScope::new("other-admin", 7, [5; 32]).unwrap(),
            RetentionManageScope::new(scope.subject(), 8, [5; 32]).unwrap(),
            RetentionManageScope::new(scope.subject(), 7, [6; 32]).unwrap(),
        ] {
            assert!(
                f.db.register_retention_generation(
                    "system",
                    "registered-public",
                    &register(),
                    &other,
                    Deadline::unbounded()
                )
                .is_err()
            );
            assert!(
                f.db.build_retention_generation(
                    "system",
                    1,
                    "built-public",
                    &build(),
                    &other,
                    Deadline::unbounded()
                )
                .is_err()
            );
        }
        for field in 0..9 {
            let mut changed = build();
            match field {
                0 => changed.maximum_workspace_bytes -= 1,
                1 => changed.maximum_external_scratch_bytes -= 1,
                2 => changed.maximum_combined_device_bytes -= 1,
                3 => changed.maximum_operation_memory_bytes -= 1,
                4 => changed.maximum_candidates -= 1,
                5 => changed.maximum_logical_io_bytes -= 1,
                6 => changed.maximum_device_io_bytes -= 1,
                7 => changed.maximum_metadata_operations -= 1,
                _ => changed.deadline_ms -= 1,
            }
            assert!(
                f.db.build_retention_generation(
                    "system",
                    1,
                    "built-public",
                    &changed,
                    &scope,
                    Deadline::unbounded()
                )
                .is_err()
            );
        }
        let expanded = serde_json::to_string(
            &cognivium_retention_paged::factory::PagedRetentionOptions::default(),
        )
        .unwrap();
        let equivalent = RetentionRegisterRequest {
            options: serde_json::value::RawValue::from_string(expanded).unwrap(),
            ..register()
        };
        assert!(
            f.db.register_retention_generation(
                "system",
                "registered-public",
                &equivalent,
                &scope,
                Deadline::unbounded()
            )
            .unwrap()
            .view()
            .idempotent_replay
        );
        let head = f.head + 2;
        drop((registered, first, replay));
        f.reopen(head);
    }
}

#[test]
fn public_control_refusals_preserve_heads_and_failures_retain_actual_progress_and_response_fees() {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    let scope = scope();
    let memory = f.db.resources.retention_control_memory.clone();
    let initial = memory.usage().used;
    assert!(matches!(
        f.db.register_retention_generation(
            "tenant",
            "invalid",
            &register(),
            &scope,
            Deadline::unbounded()
        ),
        Err(Error::Forbidden)
    ));
    assert!(
        f.db.build_retention_generation(
            "tenant",
            1,
            "invalid",
            &build(),
            &scope,
            Deadline::unbounded()
        )
        .is_err()
    );
    assert_eq!(memory.usage().used, initial);
    assert_eq!(f.db.commit_seq().unwrap(), f.head);
    assert!(
        f.db.register_retention_generation(
            "system",
            " ",
            &register(),
            &scope,
            Deadline::unbounded()
        )
        .is_err()
    );
    assert!(matches!(
        f.db.register_retention_generation(
            "system",
            "expired",
            &register(),
            &scope,
            Deadline::after(std::time::Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    let held = memory.reserve(memory.available_bytes()).unwrap();
    let outputs = f.provider.outputs.load(Ordering::Relaxed);
    assert!(
        f.db.register_retention_generation(
            "system",
            "memory-full",
            &register(),
            &scope,
            Deadline::unbounded()
        )
        .is_err()
    );
    let failure =
        f.db.build_retention_generation(
            "system",
            1,
            "memory-full",
            &build(),
            &scope,
            Deadline::unbounded(),
        )
        .unwrap_err();
    assert_eq!(failure.progress(), RetentionBuildProgress::default());
    assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
    assert_eq!(f.db.commit_seq().unwrap(), f.head);
    drop((failure, held));
    assert_eq!(memory.usage().used, initial);
    let registered =
        f.db.register_retention_generation(
            "system",
            "registered-public",
            &register(),
            &scope,
            Deadline::unbounded(),
        )
        .unwrap();
    let mut short = build();
    short.maximum_metadata_operations = 1;
    let failure =
        f.db.build_retention_generation(
            "system",
            1,
            "built-public",
            &short,
            &scope,
            Deadline::unbounded(),
        )
        .unwrap_err();
    assert!(failure.progress().io.is_some());
    assert!(failure.progress().remaining_candidates.is_some());
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 1);
    let built =
        f.db.build_retention_generation(
            "system",
            1,
            "built-public",
            &build(),
            &scope,
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(memory.usage().used, initial + 3 * 1024);
    drop(f.db);
    assert_eq!(memory.usage().used, initial + 3 * 1024);
    drop(failure);
    assert_eq!(memory.usage().used, initial + 2 * 1024);
    drop(registered);
    assert_eq!(memory.usage().used, initial + 1024);
    drop(built);
    assert_eq!(memory.usage().used, initial);
}

#[test]
fn public_registration_real_wal_rotation_denial_keeps_none_catalog_and_same_key_retryable() {
    let _physical = physical();
    let f = Fixture::new(false, None, true);
    let scope = scope();
    // Replay owns a fresh writer: fill it before requiring a real rotation.
    f.db.ingest(
        "tenant",
        "registration-wal-warmup",
        crate::engine::tests::input(),
    )
    .unwrap();
    let head = f.db.commit_seq().unwrap();
    let wal = f.provider.wal.load(Ordering::Relaxed);
    let weak = Arc::downgrade(&f.db);
    f.provider.set(move |_, _| {
        if let Some(db) = weak.upgrade() {
            assert!(db.runtime.test_retention_engine_available());
        }
    });
    f.provider.deny_wal.store(true, Ordering::Relaxed);
    assert!(
        f.db.register_retention_generation(
            "system",
            "registered-public",
            &register(),
            &scope,
            Deadline::unbounded()
        )
        .is_err()
    );
    assert!(f.provider.wal.load(Ordering::Relaxed) > wal);
    assert_eq!(f.db.commit_seq().unwrap(), head);
    f.db.ready().unwrap();
    f.provider.deny_wal.store(false, Ordering::Relaxed);
    let registered =
        f.db.register_retention_generation(
            "system",
            "registered-public",
            &register(),
            &scope,
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(
        (registered.view().generation, registered.view().commit_seq),
        (1, head + 1)
    );
    let record = f.db.runtime.test_integration_record(head + 1).unwrap();
    assert_eq!(record.format_version, 1);
    assert_eq!(record.audit.subject, scope.subject());
    drop(registered);
    f.reopen(head + 1);
}
