use super::super::root_retention::tests::fixture::Fixture;
use super::*;
use crate::engine::initialization::encrypted_bootstrap::{
    EncryptedBootstrap,
    root_upgrade_fixture::DATABASE_ID,
    tests::{replay_resources, resources},
};
use crate::engine::memory_consolidation_memory::MemoryConsolidationMemory;
use crate::engine::retention_runtime::encrypted_publication::{PublicationIdentity, admit};
use cognivium_common::Digest;
use cognivium_index_api::ArtifactKey;
use cognivium_types::{Generation, IndexId};
use std::time::Duration;

mod continuations;

fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}
fn digest() -> String {
    Digest::blake3(b"actual-retention-ready-request").value
}
fn source(f: &Fixture) -> Arc<EncryptedLocalArtifactStore> {
    f.runtime.lock().unwrap().replayed.artifact_store.clone()
}
fn key() -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: Generation(7),
    }
}
fn request<'a>(
    f: &'a Fixture,
    store: &'a Arc<EncryptedLocalArtifactStore>,
    digest: &'a str,
    deadline: Deadline,
) -> ReadyRetentionRequest<'a> {
    ReadyRetentionRequest {
        authorization: None,
        subject: "system",
        source: store,
        generation: f.generation(),
        key: "typed-ready",
        digest,
        deadline,
    }
}

#[test]
fn actual_ready_publication_commits_native_some15_shared_tail_and_reopens() {
    let _physical = physical();
    for legacy in [true, false] {
        let mut f = Fixture::unpublished(legacy);
        let store = source(&f);
        let publication = f.prepare_publication(&store);
        let root = f.fence();
        let digest = digest();
        let response = f
            .runtime
            .publish_ready_retention_generation(
                request(&f, &store, &digest, Deadline::unbounded()),
                Some(publication),
                Some(root),
                RetentionPublicationFault::None,
            )
            .unwrap();
        assert_eq!(
            (
                response.commit_seq,
                response.version,
                response.idempotent_replay
            ),
            (2, 7, false)
        );
        assert_eq!(f.runtime.heads().unwrap(), (2, 2, 2));
        let tx = f.runtime.lock().unwrap().transaction_memory.clone();
        assert_eq!(tx.usage().used, 0);
        // Same actual committed request wins expiry and original full-account pressure.
        let held = tx.reserve(tx.available_bytes()).unwrap();
        let replay = f
            .runtime
            .publish_ready_retention_generation(
                request(&f, &store, &digest, Deadline::after(Duration::ZERO)),
                None,
                None,
                RetentionPublicationFault::None,
            )
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(
            (replay.commit_seq, replay.version, replay.trace_id),
            (2, 7, response.trace_id)
        );
        drop(held);
        assert_eq!(tx.usage().used, 0);
        drop(tx);
        drop(store);
        f.assert_authenticated_reopen();
    }
}

#[test]
fn missing_root_none_and_mismatched_receipts_refuse_before_original_wal() {
    let _physical = physical();
    for case in 0..4 {
        let mut f = Fixture::unpublished(true);
        let store = source(&f);
        let publication = f.prepare_publication(&store);
        let root = if case == 0 { None } else { Some(f.fence()) };
        let mut generation = f.generation().clone();
        if case == 1 {
            generation.artifact.as_mut().unwrap().encryption = None;
        }
        if case == 2 {
            generation
                .artifact
                .as_mut()
                .unwrap()
                .encryption
                .as_mut()
                .unwrap()
                .encrypted_manifest_digest = Digest::blake3(b"foreign-physical-receipt");
        }
        let keys = f.keys();
        let digest = digest();
        let deadline = if case == 3 {
            Deadline::after(Duration::ZERO)
        } else {
            Deadline::unbounded()
        };
        let request = ReadyRetentionRequest {
            generation: &generation,
            ..request(&f, &store, &digest, deadline)
        };
        let result = f.runtime.publish_ready_retention_generation(
            request,
            Some(publication),
            root,
            RetentionPublicationFault::None,
        );
        assert!(result.is_err(), "case={case}: {result:?}");
        if case == 3 {
            assert!(matches!(result, Err(Error::DeadlineExceeded)), "{result:?}");
        }
        assert!(
            !matches!(result, Err(Error::RecoveryRequired { .. })),
            "{result:?}"
        );
        assert_eq!(f.keys(), keys);
        assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
        assert_eq!(f.runtime.lock().unwrap().transaction_memory.usage().used, 0);
    }
}

#[test]
fn foreign_publication_store_and_root_refuse_without_advancing_either_owner() {
    let _physical = physical();
    for foreign_root in [false, true] {
        let mut f = Fixture::unpublished(true);
        let mut foreign = Fixture::unpublished(true);
        let store = source(&f);
        let other = source(&foreign);
        let publication = if foreign_root {
            f.prepare_publication(&store)
        } else {
            foreign.prepare_publication(&other)
        };
        let root = if foreign_root {
            foreign.fence()
        } else {
            f.fence()
        };
        let keys = (f.keys(), foreign.keys());
        let digest = digest();
        let generation = if foreign_root {
            f.generation()
        } else {
            foreign.generation()
        };
        let result = f.runtime.publish_ready_retention_generation(
            ReadyRetentionRequest {
                generation,
                ..request(&f, &store, &digest, Deadline::unbounded())
            },
            Some(publication),
            Some(root),
            RetentionPublicationFault::None,
        );
        assert!(result.is_err(), "{result:?}");
        assert_eq!((f.keys(), foreign.keys()), keys);
        assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
        assert_eq!(foreign.runtime.heads().unwrap(), (1, 1, 1));
    }
}

#[test]
fn prepared_and_missing_prepaid_catalog_refusals_compensate_before_handoff() {
    let _physical = physical();
    for fault in [
        RetentionPublicationFault::AfterPrepared,
        RetentionPublicationFault::MissingCatalog,
        RetentionPublicationFault::ForeignCatalog,
    ] {
        let mut f = Fixture::unpublished(true);
        let store = source(&f);
        let publication = f.prepare_publication(&store);
        let outer = publication.receipt().encrypted_manifest_digest().clone();
        let root = f.fence();
        let digest = digest();
        let result = f.runtime.publish_ready_retention_generation(
            request(&f, &store, &digest, Deadline::unbounded()),
            Some(publication),
            Some(root),
            fault,
        );
        assert!(result.is_err(), "{result:?}");
        assert!(
            !matches!(result, Err(Error::RecoveryRequired { .. })),
            "{result:?}"
        );
        assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
        assert_eq!(f.runtime.lock().unwrap().transaction_memory.usage().used, 0);
        assert!(store.open_range(&key(), &outer).is_err());
    }
}

#[test]
fn handoff_failures_and_unwind_retain_real_artifact_and_authenticate_recovery() {
    let _physical = physical();
    for fault in [
        RetentionPublicationFault::AfterArtifactHandoff,
        RetentionPublicationFault::UnwindAfterArtifactHandoff,
        RetentionPublicationFault::AfterWalAppend,
        RetentionPublicationFault::AfterStateApply,
    ] {
        let mut f = Fixture::unpublished(true);
        let store = source(&f);
        let publication = f.prepare_publication(&store);
        let outer = publication.receipt().encrypted_manifest_digest().clone();
        let root = f.fence();
        let digest = digest();
        let result = catch_unwind(AssertUnwindSafe(|| {
            f.runtime.publish_ready_retention_generation(
                request(&f, &store, &digest, Deadline::unbounded()),
                Some(publication),
                Some(root),
                fault,
            )
        }));
        if fault == RetentionPublicationFault::UnwindAfterArtifactHandoff {
            assert!(result.is_err());
        } else {
            assert!(
                matches!(result, Ok(Err(Error::RecoveryRequired { .. }))),
                "{result:?}"
            );
        }
        assert!(
            f.runtime
                .inner
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .coordinator
                .is_fenced()
        );
        store.open_range(&key(), &outer).unwrap();
        let expected = if matches!(
            fault,
            RetentionPublicationFault::AfterWalAppend | RetentionPublicationFault::AfterStateApply
        ) {
            2
        } else {
            1
        };
        drop(store);
        drop(f.runtime);
        let memory = MemoryConsolidationMemory::new_replay(f.parent.clone());
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &f.config,
            resources(f.io.clone(), f.provider.clone(), DATABASE_ID),
            replay_resources(&f.config, &f.parent, &memory),
        )
        .unwrap();
        assert_eq!(replayed.state.commit_seq, expected);
        let generation = replayed
            .state
            .catalog
            .retention_catalog
            .get(Generation(7))
            .unwrap();
        assert_eq!(generation.is_some(), expected == 2);
        if let Some(generation) = generation {
            assert!(generation.artifact.unwrap().encryption.is_some());
        }
        drop(replayed);
        assert_eq!(f.parent.usage().used, 0);
    }
}

#[test]
fn durable_original_five_second_deadline_completes_same_prepaid_tail() {
    let _physical = physical();
    let mut f = Fixture::unpublished(true);
    let store = source(&f);
    let publication = f.prepare_publication(&store);
    let deadline = Deadline::after(Duration::from_secs(5));
    let root = f.fence_at(deadline);
    let digest = digest();
    let response = f
        .runtime
        .publish_ready_retention_generation(
            request(&f, &store, &digest, deadline),
            Some(publication),
            Some(root),
            RetentionPublicationFault::ExpireAfterDurable,
        )
        .unwrap();
    assert!(deadline.check().is_err());
    assert_eq!((response.commit_seq, response.version), (2, 7));
    assert_eq!(f.runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(f.runtime.lock().unwrap().transaction_memory.usage().used, 0);
    drop(store);
    f.assert_authenticated_reopen();
}

#[test]
fn metadata_exact_short_ancestor_and_unwind_keep_both_original_plan_consumers() {
    let _physical = physical();
    let mut f = Fixture::unpublished(true);
    let store = source(&f);
    let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
    let digest = digest();
    let make_identity = || PublicationIdentity {
        subject: "system",
        tenant: "system",
        key: "typed-ready",
        digest: &digest,
        source_head: 1,
        deadline: Deadline::unbounded(),
    };
    let mut artifact = Some(f.prepare_publication(&store));
    let (owned, mut planned) = admit(
        &store,
        &mut artifact,
        f.generation(),
        &parent,
        make_identity(),
    )
    .unwrap();
    let charge = parent.usage().used;
    assert!(charge > f.generation().provider_config.len());
    assert!(artifact.is_none());
    planned.validate_original(&owned.planning, &store).unwrap();
    drop(owned);
    assert_eq!(parent.usage().used, charge);
    planned.quarantine().unwrap();
    assert_eq!(parent.usage().used, charge);
    drop(planned);
    assert_eq!(parent.usage().used, 0);
    for short in [false, true] {
        let account = parent.child(charge - usize::from(short));
        let mut artifact = Some(f.prepare_publication(&store));
        let before = (f.io.snapshot().unwrap(), f.keys());
        let result = admit(
            &store,
            &mut artifact,
            f.generation(),
            &account,
            make_identity(),
        );
        assert_eq!(result.is_err(), short);
        assert_eq!((f.io.snapshot().unwrap(), f.keys()), before);
        if let Ok((owned, planned)) = result {
            assert_eq!(account.usage().used, charge);
            drop(planned);
            assert_eq!(account.usage().used, charge);
            drop(owned);
        }
        drop(artifact);
        assert_eq!(parent.usage().used, 0);
    }
    let account = parent.child(charge);
    let mut artifact = Some(f.prepare_publication(&store));
    let pressure = parent
        .reserve(parent.available_bytes() - charge + 1)
        .unwrap();
    assert!(
        admit(
            &store,
            &mut artifact,
            f.generation(),
            &account,
            make_identity()
        )
        .is_err()
    );
    assert_eq!(account.usage().used, 0);
    drop(pressure);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let (_owned, _planned) = admit(
                &store,
                &mut artifact,
                f.generation(),
                &account,
                make_identity(),
            )
            .unwrap();
            panic!("actual Retention metadata plan and cleanup unwind");
        }))
        .is_err()
    );
    assert_eq!(parent.usage().used, 0);
}
