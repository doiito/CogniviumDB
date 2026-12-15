//! Slot basis only. Writing below is an explicit S0 phase injection, not WAL evidence.
use super::*;
use crate::engine::encrypted_index_commit::EncryptedCommitCoordinator;
use crate::engine::projection_sync::tests::boundaries::{active_fixture, next_record};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_catalog::RetentionActivation;
use std::time::Duration;

#[test]
fn original_slot_exact_short_last_owner_foreign_root_nonce_cancel_and_uncertain_epoch_basis() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    active_fixture(|db, _| {
        let memory = db.resource_governor.retained_memory().clone();
        let runtime = crate::engine::retention_runtime::with_paged_defaults(
            db.config.retention_runtime,
            memory.clone(),
            PageCodecRuntime::with_builtins(memory.clone()).unwrap(),
            None,
        )
        .unwrap()
        .into_shared()
        .unwrap();
        let state = db.state.read().unwrap();
        let head = CommitSeq(state.commit_seq);
        runtime
            .restore_active(
                &state.catalog.retention_catalog,
                head,
                &db.artifact_store,
                &db.storage,
            )
            .unwrap();
        drop(state);
        let ordinary = next_record(&db, "slot-ordinary");
        let mut control = ordinary.clone();
        let DurableRecord::Integration(input) = &mut control else {
            unreachable!()
        };
        input.operation = IntegrationOperation::ActivateRetentionGeneration {
            activation: RetentionActivation {
                previous: Some(Generation(1)),
                current: Generation(2),
                commit_seq: CommitSeq(input.commit_seq),
                verified_through: CommitSeq(input.commit_seq),
            },
        };
        // No WAL consumer accepts this basis record; full canonical admission is
        // independently exercised by the actual encrypted two-generation tests.
        let visibility = RetentionSwitchVisibility::new_shared(&memory).unwrap();
        let coordinator = EncryptedCommitCoordinator::default()
            .with_retention_switch_visibility(visibility.clone());
        let foreign_visibility = RetentionSwitchVisibility::new_shared(&memory).unwrap();
        let foreign = EncryptedCommitCoordinator::default()
            .with_retention_switch_visibility(foreign_visibility);
        let admit = || {
            let state = db.state.read().unwrap();
            runtime.prepare_owned_switch(
                &state.catalog.retention_catalog,
                &control,
                visibility.clone(),
                &memory,
                Deadline::after(Duration::from_secs(5)),
            )
        };
        let baseline = memory.usage().used;
        let (owner, ticket) = admit().unwrap();
        let charge = memory.usage().used - baseline;
        assert!(charge > 0);
        drop(owner);
        assert!(runtime.test_switch_slot().is_none());
        assert_eq!(
            memory.usage().used,
            baseline + charge,
            "last real ticket still sponsors its identity"
        );
        drop(ticket);
        assert_eq!(memory.usage().used, baseline);
        let short = memory
            .reserve(memory.available_bytes() - charge + 1)
            .unwrap();
        let refused = admit();
        assert!(
            matches!(refused, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED")
        );
        assert!(runtime.test_switch_slot().is_none());
        drop(short);
        assert_eq!(memory.usage().used, baseline);
        let exact = memory.reserve(memory.available_bytes() - charge).unwrap();
        let (owner, ticket) = admit().unwrap();
        assert_eq!(memory.available_bytes(), 0);
        drop(owner);
        drop(ticket);
        drop(exact);
        assert_eq!(memory.usage().used, baseline);

        let (owner, ticket) = admit().unwrap();
        let old_nonce = owner.nonce;
        let old_identity = owner.identity.clone();
        let wrong = foreign.begin_retention_switch_visibility().unwrap();
        assert!(owner.bind_original_epoch(&wrong).is_err());
        drop(wrong);
        foreign.require_healthy().unwrap();
        let permit = coordinator.begin_retention_switch_visibility().unwrap();
        owner.bind_original_epoch(&permit).unwrap();
        ticket
            .require_current(
                &runtime,
                &db.state.read().unwrap().catalog.retention_catalog,
                head,
                &control,
            )
            .unwrap();
        assert!(
            matches!(runtime.prepare_owned_commit(&ordinary, db.storage.capture_authority(head.0, head.0).unwrap(), || 1024, None), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_COMMIT_BUSY")
        );
        drop(permit);
        drop(owner);
        coordinator.require_healthy().unwrap();
        assert!(runtime.test_switch_slot().is_none());
        assert!(
            ticket
                .require_current(
                    &runtime,
                    &db.state.read().unwrap().catalog.retention_catalog,
                    head,
                    &control
                )
                .is_err()
        );
        let (next, next_ticket) = admit().unwrap();
        assert_ne!(old_nonce, next.nonce);
        drop(OwnedRetentionSwitchAdmission {
            runtime: runtime.clone(),
            identity: old_identity,
            nonce: old_nonce,
            transferred: false,
        });
        assert_eq!(runtime.test_switch_slot(), Some((next.nonce, false)));
        drop((ticket, next, next_ticket));
        assert_eq!(memory.usage().used, baseline);
        assert_eq!(
            runtime.snapshot().unwrap().phase,
            crate::engine::retention_runtime::RetentionRuntimePhase::Active
        );

        let (owner, ticket) = admit().unwrap();
        let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
        owner.bind_original_epoch(&permit).unwrap();
        permit.mark_writing().unwrap(); // foundation phase injection only
        drop(owner);
        assert!(runtime.test_switch_slot().is_none());
        assert_eq!(
            runtime.snapshot().unwrap().phase,
            crate::engine::retention_runtime::RetentionRuntimePhase::Fenced
        );
        drop((permit, ticket));
        assert_eq!(memory.usage().used, baseline);
        assert_eq!(
            db.storage.head().unwrap(),
            head,
            "this basis test performs no WAL append"
        );
    });
}
