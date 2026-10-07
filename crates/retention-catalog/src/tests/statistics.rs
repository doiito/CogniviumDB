use super::*;

fn check(catalog: &RetentionCatalog, revision: u64) {
    let records = catalog.records().unwrap();
    let mut oracle = RetentionCatalogSummary {
        revision,
        ..Default::default()
    };
    for record in records {
        oracle.total += 1;
        oracle.provider_config_bytes += record.provider_config.len() as u64;
        match record.state {
            RetentionLifecycleState::Building => oracle.counts.building += 1,
            RetentionLifecycleState::Ready => oracle.counts.ready += 1,
            RetentionLifecycleState::Active => oracle.counts.active += 1,
            RetentionLifecycleState::Retired => oracle.counts.retired += 1,
            RetentionLifecycleState::Reclaimed => oracle.counts.reclaimed += 1,
            RetentionLifecycleState::Failed => oracle.counts.failed += 1,
        }
        if record.state != RetentionLifecycleState::Reclaimed {
            oracle.referenced_artifact_bytes += record
                .artifact
                .as_ref()
                .map_or(0, |artifact| artifact.total_bytes);
        }
    }
    assert_eq!(catalog.summary().unwrap(), oracle);
}

#[test]
fn all_transitions_match_independent_full_inventory() {
    let catalog = RetentionCatalog::default();
    check(&catalog, 0);
    catalog.register(building(1, 10)).unwrap();
    check(&catalog, 1);
    let completed = ready(1, 10, 10);
    catalog
        .mark_ready(
            Generation(1),
            completed.watermark,
            completed.artifact.unwrap(),
        )
        .unwrap();
    check(&catalog, 2);
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    check(&catalog, 3);
    catalog.publish_ready(ready(2, 12, 12)).unwrap();
    check(&catalog, 4);
    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(13),
            CommitSeq(13),
        )
        .unwrap();
    check(&catalog, 5);
    catalog.publish_ready(ready(3, 14, 14)).unwrap();
    check(&catalog, 6);
    catalog.mark_failed(Generation(3), "OPEN_FAILED").unwrap();
    check(&catalog, 7);
    catalog.register(building(4, 15)).unwrap();
    check(&catalog, 8);
    catalog.mark_failed(Generation(4), "BUILD_FAILED").unwrap();
    check(&catalog, 9);
    catalog
        .rollback(Generation(1), Generation(2), CommitSeq(16), CommitSeq(16))
        .unwrap();
    check(&catalog, 10);
    catalog.reclaim(&[Generation(2)], CommitSeq(17)).unwrap();
    check(&catalog, 11);
    assert_eq!(catalog.summary().unwrap().counts.failed, 2);
    assert_eq!(catalog.summary().unwrap().referenced_artifact_bytes, 8_192);
    catalog.get(Generation(1)).unwrap();
    catalog.active().unwrap();
    catalog.next_generation().unwrap();
    check(&catalog, 11);
}

#[test]
fn multi_generation_reclaim_changes_revision_once() {
    let catalog = RetentionCatalog::default();
    for generation in 1..=3 {
        let target = 10 + generation * 2;
        catalog
            .publish_ready(ready(generation, target, target))
            .unwrap();
        catalog
            .activate(
                Generation(generation),
                (generation > 1).then(|| Generation(generation - 1)),
                CommitSeq(target + 1),
                CommitSeq(target + 1),
            )
            .unwrap();
    }
    check(&catalog, 6);
    let before = catalog.summary().unwrap();
    let records = catalog.records().unwrap();
    // The first target is eligible, the second still active: no partial update.
    assert!(
        catalog
            .reclaim(&[Generation(1), Generation(3)], CommitSeq(20))
            .is_err()
    );
    assert_eq!(catalog.summary().unwrap(), before);
    assert_eq!(catalog.records().unwrap(), records);
    catalog
        .reclaim(&[Generation(2), Generation(1)], CommitSeq(20))
        .unwrap();
    check(&catalog, 7);
    let summary = catalog.summary().unwrap();
    assert_eq!(summary.counts.reclaimed, 2);
    assert_eq!(summary.referenced_artifact_bytes, 4_096);
}

#[test]
fn rejected_mutations_leave_revision_and_inventory_unchanged() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    let before = catalog.summary().unwrap();
    let records = catalog.records().unwrap();
    assert!(catalog.register(building(1, 10)).is_err());
    assert!(catalog.mark_failed(Generation(1), "bad\ncode").is_err());
    assert!(
        catalog
            .activate(
                Generation(1),
                Some(Generation(2)),
                CommitSeq(11),
                CommitSeq(11)
            )
            .is_err()
    );
    assert!(
        catalog
            .rollback(Generation(1), Generation(2), CommitSeq(11), CommitSeq(11))
            .is_err()
    );
    assert!(catalog.reclaim(&[Generation(1)], CommitSeq(11)).is_err());
    assert_eq!(catalog.summary().unwrap(), before);
    assert_eq!(catalog.records().unwrap(), records);
}

#[test]
fn revision_overflow_is_detected_before_any_record_change() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    catalog.state.write().unwrap().summary.revision = u64::MAX;
    let before = catalog.summary().unwrap();
    let records = catalog.records().unwrap();
    assert_eq!(
        catalog
            .mark_failed(Generation(1), "FAILED")
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_STATISTICS"
    );
    assert_eq!(
        catalog.register(building(2, 10)).unwrap_err().code,
        "RETENTION_CATALOG_STATISTICS"
    );
    assert_eq!(
        catalog
            .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_STATISTICS"
    );
    assert_eq!(catalog.summary().unwrap(), before);
    assert_eq!(catalog.records().unwrap(), records);
    assert_eq!(catalog.active().unwrap(), None);
}

#[test]
fn byte_overflow_does_not_publish_or_register() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    catalog
        .state
        .write()
        .unwrap()
        .summary
        .referenced_artifact_bytes = u64::MAX;
    let before = catalog.summary().unwrap();
    let completed = ready(1, 10, 10);
    assert_eq!(
        catalog
            .mark_ready(
                Generation(1),
                completed.watermark,
                completed.artifact.unwrap()
            )
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_STATISTICS"
    );
    assert_eq!(catalog.summary().unwrap(), before);
    assert_eq!(
        catalog.get(Generation(1)).unwrap().unwrap().state,
        RetentionLifecycleState::Building
    );
    catalog.state.write().unwrap().summary.provider_config_bytes = u64::MAX;
    let before = catalog.summary().unwrap();
    assert_eq!(
        catalog.register(building(2, 10)).unwrap_err().code,
        "RETENTION_CATALOG_STATISTICS"
    );
    assert_eq!(catalog.summary().unwrap(), before);
    assert!(catalog.get(Generation(2)).unwrap().is_none());
}

#[test]
fn statistics_underflow_cannot_partially_switch_lifecycle_state() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    catalog.state.write().unwrap().summary.counts.ready = 0;
    let before = catalog.summary().unwrap();
    assert_eq!(
        catalog
            .mark_failed(Generation(1), "FAILED")
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_STATISTICS"
    );
    assert_eq!(catalog.summary().unwrap(), before);
    assert_eq!(
        catalog.get(Generation(1)).unwrap().unwrap().state,
        RetentionLifecycleState::Ready
    );
}
