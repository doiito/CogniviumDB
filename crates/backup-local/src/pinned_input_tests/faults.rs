use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;

fn plan(
    root: &std::path::Path,
    output: &std::path::Path,
    memory: &SharedMemoryBudget,
    calls: &Arc<Calls>,
) -> BackupPlan {
    let mut plan = owned_plan(memory);
    for name in ["nested/a", "nested/deep/b"] {
        let source = root.join(name.replace('/', "-"));
        fs::write(&source, name).unwrap();
        plan.add_pinned(
            name.into(),
            descriptor(&source, name.as_bytes()),
            traced(&source, output, calls),
            BackupSourceExtent::Complete,
        )
        .unwrap();
        fs::remove_file(source).unwrap();
    }
    plan
}

#[test]
fn pinned_owners_and_original_parent_survive_validation_until_durable_marker() {
    let root = FailureRoot::new();
    let output = root.path().join("backup");
    let memory = SharedMemoryBudget::new(64 * 1024);
    let calls = Arc::new(Calls::default());
    crate::publish(
        plan(root.path(), &output, &memory, &calls),
        &output,
        7,
        1,
        |_| {
            assert_eq!(calls.dropped.load(Ordering::SeqCst), 0);
            assert!(memory.usage().used > 0);
            assert!(!output.join(crate::MANIFEST).exists());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(calls.dropped.load(Ordering::SeqCst), 2);
    assert!(calls.marker_seen_at_drop.load(Ordering::SeqCst));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn every_original_publication_error_and_unwind_releases_pins_with_exact_marker_semantics() {
    for (point, occurrence) in crate::FaultPoint::ALL
        .into_iter()
        .map(|p| (p, 1))
        .chain(crate::FaultPoint::REPEATABLE.into_iter().map(|p| (p, 2)))
    {
        for action in [crate::FaultAction::Error, crate::FaultAction::Panic] {
            let root = FailureRoot::new();
            let output = root.path().join("backup");
            let memory = SharedMemoryBudget::new(64 * 1024);
            let calls = Arc::new(Calls::default());
            let plan = plan(root.path(), &output, &memory, &calls);
            let controller = crate::FaultController::default();
            controller.arm(point, occurrence, action).unwrap();
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                crate::publish_with_faults(
                    plan,
                    &output,
                    7,
                    1,
                    |_| {
                        assert_eq!(calls.dropped.load(Ordering::SeqCst), 0);
                        Ok(())
                    },
                    controller.clone(),
                )
            }));
            assert!(outcome.is_err() || outcome.unwrap().is_err());
            assert!(
                controller.was_triggered(),
                "{point:?}/{occurrence}/{action:?}"
            );
            let published = matches!(
                point,
                crate::FaultPoint::ManifestRenamed
                    | crate::FaultPoint::RootSynced
                    | crate::FaultPoint::ParentSynced
            );
            assert_eq!(
                crate::verify(&output, &BackupLimits::default()).is_ok(),
                published
            );
            assert_eq!(calls.dropped.load(Ordering::SeqCst), 2);
            assert_eq!(calls.marker_seen_at_drop.load(Ordering::SeqCst), published);
            assert_eq!(memory.usage().used, 0);
        }
    }
}

#[test]
fn cancelled_plan_and_semantic_error_or_unwind_release_every_retained_owner() {
    for mode in 0..3 {
        let root = FailureRoot::new();
        let output = root.path().join("backup");
        let memory = SharedMemoryBudget::new(64 * 1024);
        let calls = Arc::new(Calls::default());
        let plan = plan(root.path(), &output, &memory, &calls);
        if mode == 0 {
            drop(plan);
        } else {
            let result = catch_unwind(AssertUnwindSafe(|| {
                crate::publish(plan, &output, 7, 1, |_| {
                    assert_eq!(calls.dropped.load(Ordering::SeqCst), 0);
                    assert!(memory.usage().used > 0);
                    if mode == 2 {
                        panic!("intentional semantic verifier unwind");
                    }
                    Err(cognivium_common::StableError::new(
                        "VERIFY_REFUSED",
                        "intentional semantic refusal",
                    ))
                })
            }));
            if mode == 2 {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().unwrap_err().code, "VERIFY_REFUSED");
            }
        }
        assert!(!output.join(crate::MANIFEST).exists());
        assert_eq!(calls.dropped.load(Ordering::SeqCst), 2);
        assert_eq!(memory.usage().used, 0);
    }
}
