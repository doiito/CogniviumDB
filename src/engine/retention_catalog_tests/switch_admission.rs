//! Exact engine record/admission bindings; no filesystem or provider callbacks.
use super::*;
use cognivium_retention_catalog::RetentionCatalog;

fn operation(
    previous: Option<u64>,
    current: u64,
    seq: u64,
    rollback: bool,
) -> IntegrationOperation {
    let activation = RetentionActivation {
        previous: previous.map(Generation),
        current: Generation(current),
        commit_seq: CommitSeq(seq),
        verified_through: CommitSeq(seq),
    };
    if rollback {
        IntegrationOperation::RollbackRetentionGeneration { activation }
    } else {
        IntegrationOperation::ActivateRetentionGeneration { activation }
    }
}

#[test]
fn exact_control_record_kind_and_all_fields_are_required_before_apply() {
    let parent = cognivium_common::SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    catalog.publish_ready(ready(1, 1, 1)).unwrap();
    catalog.publish_ready(ready(2, 1, 1)).unwrap();
    for (original, seq) in [
        (operation(None, 1, 3, false), 3),
        (operation(Some(1), 2, 4, false), 4),
        (operation(Some(2), 1, 5, true), 5),
    ] {
        let admission = retention_catalog_admission::prepare(&catalog, &original, seq)
            .unwrap()
            .unwrap();
        let records = catalog.records().unwrap();
        let summary = catalog.summary().unwrap();
        let held = parent.reserve(parent.available_bytes()).unwrap();
        admission
            .validate_current(&catalog, &original, seq)
            .unwrap();
        for field in 0..6 {
            let mut changed = original.clone();
            let activation = match &mut changed {
                IntegrationOperation::ActivateRetentionGeneration { activation }
                | IntegrationOperation::RollbackRetentionGeneration { activation } => activation,
                _ => unreachable!(),
            };
            match field {
                0 => activation.previous = Some(Generation(99)),
                1 => activation.current = Generation(99),
                2 => activation.commit_seq = CommitSeq(seq + 1),
                3 => activation.verified_through = CommitSeq(seq + 1),
                4 => {
                    changed = match &original {
                        IntegrationOperation::ActivateRetentionGeneration { activation } => {
                            IntegrationOperation::RollbackRetentionGeneration {
                                activation: activation.clone(),
                            }
                        }
                        IntegrationOperation::RollbackRetentionGeneration { activation } => {
                            IntegrationOperation::ActivateRetentionGeneration {
                                activation: activation.clone(),
                            }
                        }
                        _ => unreachable!(),
                    }
                }
                _ => {}
            }
            assert!(
                admission
                    .validate(&changed, seq + u64::from(field == 5))
                    .is_err(),
                "field {field}"
            );
            assert_eq!(catalog.records().unwrap(), records);
            assert_eq!(catalog.summary().unwrap(), summary);
            assert_eq!(parent.available_bytes(), 0);
        }
        let expected_generation = match &original {
            IntegrationOperation::ActivateRetentionGeneration { activation }
            | IntegrationOperation::RollbackRetentionGeneration { activation } => {
                activation.current.0
            }
            _ => unreachable!(),
        };
        assert_eq!(
            admission.apply(&catalog, &original, seq).unwrap(),
            (
                format!("retention-generation:{expected_generation}"),
                expected_generation
            )
        );
        assert_eq!(catalog.summary().unwrap().revision, summary.revision + 1);
        drop(held);
    }
}

#[test]
fn record_sequence_and_verified_through_drift_are_refused_before_any_catalog_charge() {
    let parent = cognivium_common::SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    catalog.publish_ready(ready(1, 1, 1)).unwrap();
    let before = parent.usage().used;
    let records = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    for field in 0..4 {
        let mut changed = operation(None, 1, 2, false);
        let IntegrationOperation::ActivateRetentionGeneration { activation } = &mut changed else {
            unreachable!()
        };
        match field {
            0 => activation.commit_seq = CommitSeq(3),
            1 => activation.verified_through = CommitSeq(3),
            2 => activation.previous = Some(Generation(1)),
            _ => activation.current = Generation(2),
        }
        assert!(retention_catalog_admission::prepare(&catalog, &changed, 2).is_err());
        assert_eq!(parent.usage().used, before);
        assert_eq!(catalog.records().unwrap(), records);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
}
